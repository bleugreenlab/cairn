use std::collections::BTreeMap;
use std::fmt::Write as _;

use super::dispatch::validate_weight_pins;
use super::fetch::{cache_dir, cache_prelude, events_prelude, fetch_pinned, fetch_plan};
use super::placement::{
    container_name, fill, listening, no_newline, quote, values, MachineAt, Ranks,
};
use crate::control::Refusal;
use crate::deployment::Deployment;
use crate::inventory::ValidationError;
use crate::machine::MachineName;
use crate::profile::{
    is_commit_sha, secret_references, AcceleratorFamily, AcceleratorRuntime, Container, Engine,
    InferenceProfile, MountSource, Server,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DedicatedContainerRuntime {
    Docker {
        uid: std::num::NonZeroU32,
        gid: std::num::NonZeroU32,
    },
    RootlessPodman,
}

impl DedicatedContainerRuntime {
    pub(super) fn command(self) -> &'static str {
        match self {
            Self::Docker { .. } => "docker",
            Self::RootlessPodman => "podman",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenderedRank {
    pub machine: MachineName,
    pub start: String,
    pub stop: String,
}

pub const API_KEY_ENV: &str = "CAIRN_INFERENCE_API_KEY";

pub(super) const REQUIRE_KEY: &str = ": \"${CAIRN_INFERENCE_API_KEY:?this start was given no API key; the executor that ran it is older than the runner}\"\n";

// WHY: the key travels through a file descriptor because a process's argv is visible to
// every local user through `ps`.
pub(super) const KEY_HEADER: &str =
    "-H @<(printf 'Authorization: Bearer %s\\n' \"$CAIRN_INFERENCE_API_KEY\")";

pub(super) const COORDINATED_SOURCES: &str =
    "${CAIRN_INFERENCE_DIR:-$HOME/.cairn/inference}/sources/coordinated";

pub(super) const SOURCE_RETENTION_LOCK: &str = ".retention.lock";
pub(super) const SOURCE_REFS: &str = ".refs";

pub fn render_dedicated_ranks(
    profile: &InferenceProfile,
    deployment: &Deployment,
    machines: &[MachineAt],
    runtimes: &BTreeMap<MachineName, DedicatedContainerRuntime>,
) -> Result<Vec<RenderedRank>, Refusal> {
    let Engine::Container(container) = &profile.engine else {
        return Err(Refusal(
            "dedicated Linux deployment requires a container profile".into(),
        ));
    };
    if container.server.is_mlx()
        || (container.server == Server::Vllm
            && mounts_cache(container)
            && profile.model.config_files.is_empty())
    {
        return Err(Refusal(
            "dedicated Linux deployment requires a supported pinned container profile".into(),
        ));
    }
    validate_weight_pins(profile)?;
    let ranks = Ranks::of(profile, deployment, machines)?;
    ranks
        .machines
        .iter()
        .enumerate()
        .map(|(rank, machine)| {
            let runtime = *runtimes.get(&machine.name).ok_or_else(|| {
                Refusal(format!(
                    "{} has no dedicated container runtime",
                    machine.name
                ))
            })?;
            let mut start = String::from("#!/usr/bin/env bash\nset -euo pipefail\n");
            if rank == 0 {
                start.push_str(REQUIRE_KEY);
            }
            if mounts_cache(container) {
                fetch_plan(&mut start, profile, rank);
            }
            start.push_str(&rank_script(
                profile,
                container,
                deployment,
                &ranks,
                rank,
                Some(runtime),
            )?);
            let stop = dedicated_rank_stop(deployment, rank);
            Ok(RenderedRank {
                machine: machine.name.clone(),
                start,
                stop,
            })
        })
        .collect()
}

pub fn dedicated_rank_stop(deployment: &Deployment, rank: usize) -> String {
    let name = quote(&container_name(deployment.id.as_str(), rank));
    let mut out = format!(
        r#"#!/usr/bin/env bash
set -euo pipefail
case "$CAIRN_DEDICATED_INFERENCE_RUNTIME" in
    docker) rt=docker ;;
    rootless-podman) rt=podman ;;
    *) exit 1 ;;
esac
name={name}
"#
    );
    source_coordination(&mut out);
    out.push_str(
        r#"cairn_remove_source_refs || true
names=$("$rt" ps -a --format '{{.Names}}')
if grep -Fxq -- "$name" <<<"$names"; then
    "$rt" rm -f "$name"
fi
"#,
    );
    out
}

fn container_cache(container: &Container) -> Option<&str> {
    container
        .mounts
        .iter()
        .find(|mount| matches!(mount.from, MountSource::HfCache))
        .map(|mount| mount.to.as_str())
}

pub(super) fn mounts_cache(container: &Container) -> bool {
    container
        .mounts
        .iter()
        .any(|mount| mount.from == MountSource::HfCache)
}

const RUNTIME: &str = r#"if command -v docker >/dev/null 2>&1; then rt=docker; elif command -v podman >/dev/null 2>&1; then rt=podman; else echo "neither docker nor podman is installed on $(hostname)" >&2; exit 1; fi"#;

#[derive(Clone, Copy)]
pub enum ContainerWitnessEngine {
    Vllm,
    LlamaCpp,
}

pub const CONTAINER_WITNESS_ARGV_MARKER: &str = "cairn.inference.credential-witness=true";
pub const CONTAINER_WITNESS_READY_MARKER: &str = "cairn-credential-witness-ready";

pub struct ContainerCredentialWitness {
    pub name: String,
    pub start: String,
}

pub fn render_container_credential_witness(
    runtime: DedicatedContainerRuntime,
    engine: ContainerWitnessEngine,
    trusted_local_image_id: [u8; 32],
    name: &str,
    ownership_label: &str,
) -> ContainerCredentialWitness {
    let server = match engine {
        ContainerWitnessEngine::Vllm => Server::Vllm,
        ContainerWitnessEngine::LlamaCpp => Server::LlamaCpp,
    };
    let mut image = String::from("sha256:");
    for byte in trusted_local_image_id {
        let _ = write!(image, "{byte:02x}");
    }
    let identity = match runtime {
        DedicatedContainerRuntime::Docker { uid, gid } => format!("{uid}:{gid}"),
        DedicatedContainerRuntime::RootlessPodman => String::from("65534:65534"),
    };
    let mut flags = vec![
        format!(
            "--pull=never --network=none --read-only --cap-drop=ALL --security-opt=no-new-privileges --memory=64m --pids-limit=16 --user={identity}"
        ),
        format!(
            "--name {} --label {CONTAINER_WITNESS_ARGV_MARKER} --label {} --entrypoint /cairn-credential-witness",
            quote(name),
            quote(ownership_label)
        ),
    ];
    let carrier = ContainerKeyCarrier::for_rank(server, 0);
    carrier.append_env_flag(&mut flags);
    let mut start = format!("set -euo pipefail\n{REQUIRE_KEY}rt={}\n", runtime.command());
    let key_name = server
        .api_key_env()
        .expect("credential witness engine API key");
    carrier.write_launch(&mut start, "run", true, &flags, &image, &[key_name.into()]);
    ContainerCredentialWitness {
        name: name.into(),
        start,
    }
}

struct ContainerKeyCarrier(Option<&'static str>);

impl ContainerKeyCarrier {
    fn for_rank(server: Server, rank: usize) -> Self {
        Self(server.api_key_env().filter(|_| rank == 0))
    }

    fn append_env_flag(&self, flags: &mut Vec<String>) {
        if let Some(name) = self.0 {
            flags.extend(["-e".into(), name.into()]);
        }
    }

    fn write_launch(
        &self,
        out: &mut String,
        verb: &str,
        foreground_exec: bool,
        flags: &[String],
        image: &str,
        command: &[String],
    ) {
        if let Some(name) = self.0 {
            let _ = write!(out, "{name}=\"${API_KEY_ENV}\" ");
        }
        if foreground_exec {
            out.push_str("exec ");
        }
        let _ = write!(out, "\"$rt\" {verb} {} {}", flags.join(" "), quote(image));
        for part in command {
            let _ = write!(out, " {part}");
        }
        out.push('\n');
    }
}

fn source_coordination(out: &mut String) {
    let _ = writeln!(
        out,
        r#"source_root="{COORDINATED_SOURCES}"
source_refs="$source_root/{SOURCE_REFS}"
source_locked=0
cairn_lock_sources() {{
  [[ -d "$source_root" && ! -L "$source_root" && ! -L "$source_root/{SOURCE_RETENTION_LOCK}" ]] || return 1
  exec 9>>"$source_root/{SOURCE_RETENTION_LOCK}" || return 1
  flock -x 9 || return 1
  source_locked=1
}}
cairn_remove_source_refs() {{
  [[ "$(uname -s)" == Linux && -d "$source_root" && ! -L "$source_root" && -d "$source_refs" && ! -L "$source_refs" ]] || return 0
  local dir ref id inspected removed
  for dir in "$source_refs"/*; do
    [[ -d "$dir" && ! -L "$dir" && "${{dir##*/}}" =~ ^[0-9a-f]{{40}}$ ]] || continue
    for ref in "$dir/$rt-"*; do
      [[ -f "$ref" && ! -L "$ref" ]] || continue
      id="${{ref##*/}}"
      id="${{id#"$rt-"}}"
      [[ "$id" =~ ^[0-9a-f]{{64}}$ ]] || continue
      cmp -s -- "$ref" <(printf '%s\n' "$name") || continue
      inspected=$("$rt" container inspect --format '{{{{.Id}}}}' -- "$id" 2>/dev/null) || continue
      [[ "$inspected" == "$id" ]] || continue
      removed=$("$rt" rm -f -- "$id" 2>/dev/null) || continue
      [[ "$removed" == "$id" ]] || continue
      rm -- "$ref" || return 1
    done
  done
}}
cairn_resolve_source_bind() {{
  if [[ "$source_locked" != 1 ]]; then
    printf '%s\n' "$1"
    return
  fi
  local resolved
  resolved=$(realpath -m -- "$1") || return 1
  case "$resolved" in
    *:*) printf 'invalid source bind path: %s\n' "$resolved" >&2; return 1 ;;
    "$source_checkout"|"$source_checkout"/*) printf '%s\n' "$resolved" ;;
    *) printf 'source bind escapes checkout: %s\n' "$1" >&2; return 1 ;;
  esac
}}
cairn_unlock_sources() {{
  if [[ "$source_locked" == 1 ]]; then
    exec 9>&-
    source_locked=0
  fi
}}"#,
    );
}

pub(super) fn rank_script(
    profile: &InferenceProfile,
    container: &Container,
    deployment: &Deployment,
    ranks: &Ranks<'_>,
    rank: usize,
    runtime: Option<DedicatedContainerRuntime>,
) -> Result<String, Refusal> {
    let values = values(profile, container_cache(container), deployment, ranks, rank);
    let fill = |text: &str| fill(profile, text, &values, ranks, rank);
    let name = container_name(deployment.id.as_str(), rank);
    let mut out = String::new();
    out.push_str("set -euo pipefail\n");
    if let Some(runtime) = runtime {
        let _ = writeln!(out, "rt={}", runtime.command());
    } else {
        out.push_str(RUNTIME);
        out.push('\n');
    }
    events_prelude(&mut out);
    let cache = mounts_cache(container);
    if cache {
        cache_prelude(&mut out);
    }

    if cache {
        fetch_pinned(&mut out, profile, rank)?;
    }

    no_newline(profile, &container.image)?;
    let image = quote(&container.image);
    let _ = writeln!(
        out,
        "cairn_begin {rank} image\nif \"$rt\" image inspect {image} >/dev/null 2>&1; then cairn_end {rank} image true; else \"$rt\" pull {image}; cairn_end {rank} image false; fi"
    );

    source_coordination(&mut out);
    let _ = writeln!(out, "name={}", quote(&name));
    let source_backed = container.files.is_some();
    if let Some(files) = &container.files {
        no_newline(profile, &files.url)?;
        if !is_commit_sha(&files.commit) {
            return Err(Refusal(
                ValidationError::BadSourceCommit {
                    profile: profile.id.clone(),
                    commit: files.commit.clone(),
                }
                .to_string(),
            ));
        }
        let _ = writeln!(
            out,
            r#"src="$source_root/{commit}"
source_commit_refs="$source_refs/{commit}"
if [[ "$(uname -s)" == Linux ]]; then
  mkdir -p "$source_root"
  cairn_lock_sources
  [[ ! -L "$src" ]]
  mkdir -p "$source_refs"
  [[ -d "$source_refs" && ! -L "$source_refs" ]]
  if [[ ! -e "$source_commit_refs" && ! -L "$source_commit_refs" ]]; then
    if [[ -e "$src" || -L "$src" ]]; then
      untracked=$(mktemp -d "$source_refs/.untracked-XXXXXXXXXX")
      touch "$untracked/.unknown"
      sync -f "$untracked"
      mv -T -- "$untracked" "$source_commit_refs"
    else
      mkdir "$source_commit_refs"
    fi
  fi
  [[ -d "$source_commit_refs" && ! -L "$source_commit_refs" && ! -L "$src" ]]
fi"#,
            commit = files.commit,
        );
        let _ = writeln!(
            out,
            "cairn_begin {rank} source\nif [ ! -d \"$src/.git\" ]; then rm -rf \"$src.part\"; mkdir -p \"$src.part\"; git -C \"$src.part\" init -q; git -C \"$src.part\" fetch -q --depth 1 {} {}; git -C \"$src.part\" checkout -q FETCH_HEAD; mv \"$src.part\" \"$src\"; cairn_end {rank} source false; else cairn_end {rank} source true; fi",
            quote(&files.url),
            quote(&files.commit)
        );
        out.push_str(
            r#"touch -- "$src"
if [[ "$source_locked" == 1 ]]; then
  source_checkout=$(realpath -e -- "$src")
fi
"#,
        );
    }

    let mut flags = Vec::new();
    if !source_backed {
        flags.push("-d".into());
    }
    flags.extend([
        "--restart".into(),
        "no".into(),
        "--name".into(),
        quote(&name),
    ]);
    if let Some(runtime) = runtime {
        let ram = container.host.startup_host_ram_bytes.ok_or_else(|| {
            Refusal("dedicated inference requires explicit startup host RAM bytes".into())
        })?;
        flags.extend(["--memory".into(), ram.to_string()]);
        flags.extend([
            "--cap-drop".into(),
            "ALL".into(),
            "--security-opt".into(),
            "no-new-privileges".into(),
            "--read-only".into(),
            "--env".into(),
            "HOME=/tmp".into(),
        ]);
        match runtime {
            DedicatedContainerRuntime::Docker { uid, gid } => {
                flags.extend([
                    "--user".into(),
                    format!("{uid}:{gid}"),
                    "--tmpfs".into(),
                    quote(&format!("/tmp:uid={uid},gid={gid},mode=0700")),
                ]);
            }
            DedicatedContainerRuntime::RootlessPodman => {
                flags.extend(["--tmpfs".into(), "'/tmp:mode=1777'".into()]);
            }
        }
    }
    let host = &container.host;
    if host.ipc_host {
        flags.extend(["--ipc".into(), "host".into()]);
    }
    if !host.network_host {
        return Err(Refusal(format!(
            "profile {} runs its container on the runtime's bridge network: its server listens on the machine's own address, which only a container sharing the host's network has (host.networkHost), and a port published from the bridge listens on every interface. Import or generate the profile again, which shares the host's network",
            profile.id
        )));
    }
    flags.extend(["--network".into(), "host".into()]);
    if let Some(size) = &host.shm_size {
        no_newline(profile, size)?;
        flags.extend(["--shm-size".into(), quote(size)]);
    }
    let mut runtime_flags = String::new();
    if host.gpus {
        let accelerator = profile.requirements.accelerator.ok_or_else(|| {
            Refusal(format!(
                "profile {} gives its container the GPUs but states no accelerator, so Cairn cannot tell how",
                profile.id
            ))
        })?;
        match accelerator.family {
            AcceleratorFamily::Nvidia => {
                runtime_flags.push_str(
                    "if [ \"$rt\" = docker ]; then gpu=(--gpus all); else gpu=(--device nvidia.com/gpu=all); fi\n",
                );
                flags.push("\"${gpu[@]}\"".into());
            }
            AcceleratorFamily::Amd => {
                flags.extend(["--device".into(), "/dev/dri".into()]);
                if accelerator.runtime == AcceleratorRuntime::Rocm {
                    // WHY: the default seccomp profiles refuse the HSA runtime's `mbind` and
                    // `set_mempolicy`, and podman refuses any group beside keep-groups.
                    flags.extend([
                        "--device".into(),
                        "/dev/kfd".into(),
                        "--security-opt".into(),
                        "seccomp=unconfined".into(),
                    ]);
                    runtime_flags.push_str(
                        "if [ \"$rt\" = docker ]; then gpu=(--group-add video); else gpu=(); fi\n",
                    );
                    flags.push("\"${gpu[@]}\"".into());
                }
            }
            AcceleratorFamily::Apple => {
                return Err(Refusal(format!(
                    "profile {} runs a container on Apple hardware, which has no GPU passthrough",
                    profile.id
                )));
            }
        }
    }
    for device in &host.devices {
        no_newline(profile, device)?;
        if runtime.is_some()
            && !matches!(device.as_str(), "/dev/infiniband" | "/dev/dri" | "/dev/kfd")
        {
            return Err(Refusal(format!(
                "{} is not an allowed accelerator device",
                device
            )));
        }
        flags.extend(["--device".into(), quote(device)]);
    }
    for (name, limit) in &host.ulimits {
        no_newline(profile, name)?;
        no_newline(profile, limit)?;
        flags.extend(["--ulimit".into(), quote(&format!("{name}={limit}"))]);
    }
    runtime_flags.push_str(
        "if [ \"$rt\" = podman ]; then extra=(--security-opt label=disable --group-add keep-groups); else extra=(); fi\n",
    );
    flags.push("\"${extra[@]}\"".into());
    for (mount_index, mount) in container.mounts.iter().enumerate() {
        no_newline(profile, &mount.to)?;
        if runtime.is_some() && !mount.read_only {
            return Err(Refusal("dedicated inference mounts are read-only".into()));
        }
        let host_side = match &mount.from {
            MountSource::HfCache => {
                // WHY: only each repository's directory is mounted, because the cache root
                // holds the Hugging Face token.
                for repo in profile.model.repos() {
                    let dir = cache_dir(repo);
                    flags.extend([
                        "-v".into(),
                        format!(
                            "\"$hf\"/{}:{}",
                            quote(&dir),
                            quote(&format!("{}/{dir}:ro", mount.to.trim_end_matches('/')))
                        ),
                    ]);
                }
                continue;
            }
            MountSource::Source { path } => {
                if !source_backed {
                    return Err(Refusal(
                        ValidationError::UnpinnedSourceMount {
                            profile: profile.id.clone(),
                            path: path.clone(),
                        }
                        .to_string(),
                    ));
                }
                no_newline(profile, path)?;
                let path = path.trim_start_matches("./");
                let host_path = if path.is_empty() || path == "." {
                    "\"$src\"".to_string()
                } else {
                    format!("\"$src\"/{}", quote(path))
                };
                let var = format!("source_bind_{mount_index}");
                let _ = writeln!(out, "{var}=$(cairn_resolve_source_bind {host_path})");
                format!("\"${{{var}}}\"")
            }
        };
        let ro = if mount.read_only { ":ro" } else { "" };
        flags.extend([
            "-v".into(),
            format!("{host_side}:{}", quote(&format!("{}{ro}", mount.to))),
        ]);
    }
    let mut env = container.env.clone();
    if let Some(rank_env) = container.ranks.get(rank) {
        env.extend(rank_env.clone());
    }
    for (key, value) in &env {
        no_newline(profile, key)?;
        // WHY: validation refuses this too, but a record stored before it did must still not
        // start with a reference as its credential.
        if let Some(reference) = secret_references(value).first() {
            let from_rank = container
                .ranks
                .get(rank)
                .is_some_and(|env| env.contains_key(key));
            return Err(Refusal(
                ValidationError::UnresolvedSecret {
                    profile: profile.id.clone(),
                    key: key.clone(),
                    rank: from_rank.then_some(rank),
                    reference: reference.to_string(),
                }
                .to_string(),
            ));
        }
        flags.extend(["-e".into(), quote(&format!("{key}={}", fill(value)?))]);
    }
    // WHY: placed after the profile's env so it cannot override the key, offline mode or the
    // read-only cache.
    let carrier = ContainerKeyCarrier::for_rank(container.server, rank);
    carrier.append_env_flag(&mut flags);
    if cache {
        flags.extend(["-e".into(), quote("HF_HUB_OFFLINE=1")]);
    }
    let mut command: Vec<String> = Vec::new();
    match &container.entrypoint {
        None => {}
        Some(entrypoint) => match entrypoint.split_first() {
            None => flags.extend(["--entrypoint".into(), "''".into()]),
            Some((first, rest)) => {
                no_newline(profile, first)?;
                flags.extend(["--entrypoint".into(), quote(first)]);
                for part in rest {
                    command.push(quote(&fill(part)?));
                }
            }
        },
    }
    for arg in &container.args {
        command.push(quote(&fill(arg)?));
    }
    out.push_str(
        "cairn_remove_source_refs || true\n\"$rt\" rm -f \"$name\" >/dev/null 2>&1 || true\n",
    );
    out.push_str(&runtime_flags);
    if source_backed {
        // WHY: a cancelled client can leave a created container that can be started later.
        out.push_str(
            r#"if [[ "$source_locked" == 1 ]]; then
  source_pending=$(mktemp "$source_commit_refs/.pending-XXXXXXXXXX")
  sync -f "$source_pending"
fi
"#,
        );
        out.push_str("container_id=$(");
        carrier.write_launch(
            &mut out,
            "create",
            false,
            &flags,
            &container.image,
            &command,
        );
        out.push_str(
            r#")
if [[ "$source_locked" == 1 ]]; then
  [[ "$rt" == docker || "$rt" == podman ]]
  [[ "$container_id" =~ ^[0-9a-f]{64}$ ]]
  (set -o noclobber; printf '%s\n' "$name" >"$source_commit_refs/$rt-$container_id")
  sync -f "$source_commit_refs"
  rm -- "$source_pending"
  cairn_unlock_sources
fi
"#,
        );
    }
    let _ = writeln!(out, "cairn_event engineStart {rank}");
    if source_backed {
        out.push_str("\"$rt\" start \"$container_id\"\n");
    } else {
        carrier.write_launch(&mut out, "run", false, &flags, &container.image, &command);
    }
    Ok(out)
}

pub(super) const HEALTH_POLL_SECS: u32 = 5;

pub(super) fn start_script(
    profile: &InferenceProfile,
    container: &Container,
    deployment: &Deployment,
    ranks: &Ranks<'_>,
) -> Result<String, Refusal> {
    let mut out = format!(
        "#!/usr/bin/env bash\n# Rendered by Cairn from profile {} for deployment {}.\nset -euo pipefail\n{REQUIRE_KEY}",
        profile.id, deployment.id
    );
    if mounts_cache(container) {
        for rank in 0..ranks.machines.len() {
            fetch_plan(&mut out, profile, rank);
        }
    }
    for (rank, peer) in ranks.machines.iter().enumerate().skip(1) {
        let script = rank_script(profile, container, deployment, ranks, rank, None)?;
        let address = peer.address.as_deref().expect("checked by Ranks::of");
        no_newline(profile, address)?;
        let mut delimiter = format!("CAIRN_RANK_{rank}");
        while script.lines().any(|line| line == delimiter) {
            delimiter.push('_');
        }
        let _ = writeln!(
            out,
            "# rank {rank} on {}\nssh -o BatchMode=yes {} 'bash -ls' <<'{delimiter}'\n{script}{delimiter}",
            peer.name,
            quote(address)
        );
    }
    let _ = writeln!(out, "# rank 0 on {}", ranks.machines[0].name);
    out.push_str(&rank_script(
        profile, container, deployment, ranks, 0, None,
    )?);
    let name = quote(&container_name(deployment.id.as_str(), 0));
    no_newline(profile, &deployment.health_path)?;
    let health = quote(&deployment.health_url(listening(ranks, 0)?));
    let _ = writeln!(
        out,
        "while true; do\n  if curl -fsS -o /dev/null --max-time 5 {KEY_HEADER} {health}; then exit 0; fi\n  if [ \"$(\"$rt\" inspect -f '{{{{.State.Running}}}}' {name} 2>/dev/null)\" != true ]; then\n    echo \"container {} exited before it was healthy; its last errors:\"\n    \"$rt\" logs --tail 400 {name} 2>&1 | grep -E 'Error|error|Exception' | tail -n 6 || \"$rt\" logs --tail 10 {name} 2>&1\n    exit 1\n  fi\n  sleep {HEALTH_POLL_SECS}\ndone",
        container_name(deployment.id.as_str(), 0)
    );
    Ok(out)
}

fn write_rank_stop(out: &mut String, deployment: &Deployment, rank: usize) {
    let _ = writeln!(out, "{RUNTIME}");
    source_coordination(out);
    let _ = writeln!(
        out,
        "name={}\ncairn_remove_source_refs || true",
        quote(&container_name(deployment.id.as_str(), rank))
    );
    out.push_str(
        r#"cairn_remove_container() {
  local names
  names=$("$rt" ps -a --format '{{.Names}}') || return 1
  if grep -Fxq -- "$name" <<<"$names"; then
    "$rt" rm -f "$name" >/dev/null || return 1
  fi
}
cairn_remove_container || exit 1
"#,
    );
}

pub(super) fn stop_script(ranks: &Ranks<'_>, deployment: &Deployment) -> String {
    let mut out = format!(
        "#!/usr/bin/env bash\n# Rendered by Cairn for deployment {}: remove every rank's container.\nset -uo pipefail\nfailed=0\n(\n",
        deployment.id
    );
    write_rank_stop(&mut out, deployment, 0);
    out.push_str(") || failed=1\n");
    for (rank, peer) in ranks.machines.iter().enumerate().skip(1) {
        let address = peer.address.as_deref().unwrap_or_default();
        let mut remote = String::new();
        write_rank_stop(&mut remote, deployment, rank);
        // WHY: ssh exits 255 when it cannot reach the host, and otherwise with the remote status.
        let _ = writeln!(
            out,
            "ssh -o BatchMode=yes {} {}\ncase $? in\n  0) ;;\n  255) echo {} ;;\n  *) echo {} >&2; failed=1 ;;\nesac",
            quote(address),
            quote(&format!("bash -lc {}", quote(&remote))),
            quote(&format!(
                "could not reach {} to remove rank {rank}",
                peer.name
            )),
            quote(&format!("{} could not remove rank {rank}", peer.name))
        );
    }
    out.push_str("exit \"$failed\"\n");
    out
}
