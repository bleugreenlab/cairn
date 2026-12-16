//! Rendering a profile into the scripts its head runs.
//!
//! The executor never sees an engine: it runs a start script, polls a health
//! URL, and runs a stop script (`DeploymentOperation::{Start, Stop}`). So a
//! container profile is rendered here, orch-side, into those scripts, and the
//! wire is unchanged.
//!
//! Only the head acts. For a profile spanning machines the head's start script
//! reaches each peer over `ssh -o BatchMode=yes` and starts its rank there,
//! peers first and the head (rank 0) last, so the head's rendezvous finds its
//! peers waiting. On every machine it checks out the profile's pinned source
//! files, fetches and verifies pinned GGUF weights where the server cannot pin
//! a revision itself, removes any stale container of the same name, and runs
//! `cairn-<deployment>-r<rank>` detached with `--restart no`: what runs after
//! a reboot is placement's decision, not the container runtime's. The head then
//! waits for its own health URL, and if its container exits first it prints
//! the engine's error lines and fails, so the executor's report quotes them.
//!
//! Stop and the failed-start cleanup remove every rank's container, which is
//! idempotent.
//!
//! Every start reports what it does on stderr in cairn-common's versioned
//! `inference_start_events` vocabulary (`events_prelude`, `CAIRN_FETCH`):
//! the head first announces every rank's pinned files, then each rank says
//! when each file is cached, transferring (sampled as it grows), verified or
//! failed, when its source checkout, image pull or runtime install begins and
//! ends, and when it launches its engine. A peer's stderr reaches the head's
//! log over ssh, so the head's executor clocks the whole start from one log
//! and splits its time into download, preparation and engine load.
//!
//! A native profile runs on its one machine as a process of the executor's
//! account: the only way to Apple silicon's GPU. Its start fetches and
//! verifies the pinned files as a container's does, into the machine's own
//! Hugging Face cache, which `{cache}`, `{snapshot}` and `{weights}` name.
//! It fetches the pinned artifact into `<inference>/artifacts/<sha256>`,
//! checks it against its hash and
//! makes it runnable there once: an archive unpacked whole, a wheel installed
//! with its dependencies into an environment of its own by the `uv` Cairn
//! provisions, resolving them only to releases published before the pin's
//! cutoff. It then stops any server left under the deployment's name, starts
//! the server detached with its pid, start time and artifact directory in
//! `<inference>/run/<name>.pid`, and waits for health, failing with
//! the server's error lines if it exits first. Stop sends that pid TERM, only
//! while it is still the process that start launched, and waits for it to
//! exit; it never kills it (see [`STOP_GRACE_SECS`]). The server runs offline
//! (`HF_HUB_OFFLINE=1`). Unlike a
//! container it can read whatever its account can, the machine's Hugging Face
//! token included, which is why its artifact is pinned by hash and its
//! runnable surface approved before a generated profile runs. The scripts
//! use nothing beyond what macOS's bash 3.2 has.
//!
//! `<inference>` is the directory the head's executor names in
//! [`INFERENCE_DIR_ENV`] for every script it runs, on its build root, where
//! it also prunes what stopped servers leave there. A peer reached over ssh
//! is not given the variable and uses its account's `~/.cairn/inference`.
//!
//! A deployment's API key never appears in a script. The head runs every
//! script with it in [`API_KEY_ENV`], and the scripts only name that
//! variable: the head's own health poll sends it as a bearer, and a server
//! that takes a key ([`Server::api_key_env`]) is handed it in the variable it
//! reads (a container through `-e NAME`, which copies the value from the
//! runtime's own environment). A start given no key fails at once rather than
//! run a server anyone on the network could use.
//!
//! A server listens on its machine's own address, the one the orch reaches
//! it at (`{host}`, [`MachineAt::listen`]), never on every interface: on Linux
//! before the fix for CVE-2026-143532 a local process, an agent's batch among
//! them, can take a port bound to `0.0.0.0` over through IPv6
//! `SO_REUSEPORT`. A profile written before `{host}` names `0.0.0.0`, and so
//! does an operator's command start; the renderer reads that wildcard as the
//! machine's address ([`EVERY_INTERFACE`]), so the profile, and the digest its
//! verifications are bound to, stay as they are. A start polls its server's
//! health at that address too, since nothing listens on the machine's
//! loopback. A container shares the host's network to bind it.
//!
//! Every value placed in a script is single-quoted by [`quote`], so no profile
//! field reaches the shell as syntax. An argument or env value may span lines
//! (a published compose command often does); a peer's script travels in a
//! heredoc whose delimiter is lengthened until no line of the script equals
//! it. Names, paths, images and addresses may not hold a newline.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use crate::control::Refusal;
use crate::deployment::Deployment;
use crate::inventory::ValidationError;
use crate::machine::MachineName;
use crate::profile::{
    is_folder_name, placeholders, secret_references, AcceleratorFamily, AcceleratorRuntime,
    Container, Engine, InferenceProfile, MountSource, Native, Packaging, Server, WeightFile,
    OMLX_DISK_CACHE_BYTES,
};

/// What the head runs for one deployment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rendered {
    pub start: String,
    /// `None` for a command profile that names no stop command.
    pub stop: Option<String>,
    /// What runs after a failed start, on the head.
    pub cleanup: Option<String>,
}

/// One machine of a deployment, as the renderer reaches it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MachineAt {
    pub name: MachineName,
    /// Where the head reaches it over ssh. Needed for every peer; the head's
    /// own is used only for its health URL.
    pub address: Option<String>,
    /// The address a server on it listens on, which `{host}` fills in:
    /// [`crate::machine::Addresses::listen_on`].
    pub listen: Option<String>,
    /// Its address on the pool's fast link, which `{head.link}` and
    /// `{self.link}` fill in.
    pub link: Option<String>,
}

/// The wildcard address a profile written before `{host}`, or an operator's
/// command start, names for its server to listen on. The renderer reads it
/// as the machine's own address ([`listen_where`]).
pub const EVERY_INTERFACE: &str = "0.0.0.0";

/// `text` with every [`EVERY_INTERFACE`] in it replaced by `address`: the
/// whole dotted quad only, never part of a longer address (`10.0.0.0.1`).
fn listen_where(text: &str, address: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    let part_of_address = |c: char| c.is_ascii_digit() || c == '.';
    while let Some(at) = rest.find(EVERY_INTERFACE) {
        let end = at + EVERY_INTERFACE.len();
        let whole = !out
            .chars()
            .chain(rest[..at].chars())
            .next_back()
            .is_some_and(part_of_address)
            && !rest[end..].chars().next().is_some_and(part_of_address);
        out.push_str(&rest[..at]);
        out.push_str(if whole { address } else { EVERY_INTERFACE });
        rest = &rest[end..];
    }
    out.push_str(rest);
    out
}

/// Why `machine` has no address for a server to listen on.
fn no_listen_address(machine: &MachineName) -> String {
    format!(
        "machine {machine} has no address for its server to listen on: a server listens on the IP address the orch reaches its machine at, its machine record's or else the one its executor connects from, never on every interface, and {machine} has neither (a record naming a host rather than an IP address does not count); add a machine record with its IP address"
    )
}

/// The variable a deployment's head sets, in every script it runs for the
/// deployment, to the deployment's API key.
pub const API_KEY_ENV: &str = "CAIRN_INFERENCE_API_KEY";

/// A start's first line after `set -euo pipefail`: no key, no start.
const REQUIRE_KEY: &str = ": \"${CAIRN_INFERENCE_API_KEY:?this start was given no API key; the executor that ran it is older than the runner}\"\n";

/// The header a curl in a script sends the key in, through a file descriptor
/// rather than its argv.
const KEY_HEADER: &str = "-H @<(printf 'Authorization: Bearer %s\\n' \"$CAIRN_INFERENCE_API_KEY\")";

/// Single-quote `value` for a POSIX shell.
pub fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', r"'\''"))
}

/// A container's name for one rank of a deployment: what docker and podman
/// accept, the deployment id with anything else made a dash.
pub fn container_name(deployment: &str, rank: usize) -> String {
    let id: String = deployment
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-') {
                c
            } else {
                '-'
            }
        })
        .collect();
    format!("cairn-{id}-r{rank}")
}

/// A deployment's machines in rank order: the head first, then the rest in
/// the deployment's order. Rank `r` runs on the machine at position `r`, under
/// [`container_name`]`(deployment, r)`.
pub fn rank_order(deployment: &Deployment) -> Vec<&MachineName> {
    std::iter::once(&deployment.head)
        .chain(
            deployment
                .machines
                .iter()
                .filter(|machine| **machine != deployment.head),
        )
        .collect()
}

/// The engine names `machine` runs for `deployment`: one per rank placed
/// there, in rank order.
pub fn engine_names_on(deployment: &Deployment, machine: &str) -> Vec<String> {
    rank_order(deployment)
        .into_iter()
        .enumerate()
        .filter(|(_, at)| at.as_str() == machine)
        .map(|(rank, _)| container_name(deployment.id.as_str(), rank))
        .collect()
}

/// The variable the head's executor runs every script of a deployment with,
/// naming the directory the deployment's state goes in: cairn-common's
/// `executor_paths::INFERENCE_DIR_ENV`, which this facet cannot depend on.
pub const INFERENCE_DIR_ENV: &str = "CAIRN_INFERENCE_DIR";

/// Where the renderer checks out a profile's pinned source files: under the
/// executor's inference directory, or, on a peer, the account's
/// `~/.cairn/inference` (cairn-common's `executor_paths::INFERENCE_SOURCES_DIR`).
const SOURCES: &str = "${CAIRN_INFERENCE_DIR:-$HOME/.cairn/inference}/sources";

/// Where a native profile's artifacts are made runnable, one directory per
/// artifact hash (`executor_paths::INFERENCE_ARTIFACTS_DIR`).
const ARTIFACTS: &str = "${CAIRN_INFERENCE_DIR:-$HOME/.cairn/inference}/artifacts";

/// Where a native server's pid file, output and own state are kept, by its
/// name (`executor_paths::INFERENCE_RUN_DIR`).
const RUN: &str = "${CAIRN_INFERENCE_DIR:-$HOME/.cairn/inference}/run";

/// What `{cache}` fills in for a native engine before quoting: a mark that
/// [`native_word`] turns into the script's `"$hf"`, the machine's Hugging
/// Face cache, which only the running script knows.
const CACHE_MARK: &str = "\u{1}hf\u{1}";

/// A repository's directory within a Hugging Face cache: everything the hub
/// library keeps of it (`blobs/`, `refs/`, `snapshots/`), and all a container
/// is given of the cache.
pub fn cache_dir(repo: &str) -> String {
    format!("hub/models--{}", repo.replace('/', "--"))
}

fn cached_path(cache: &str, repo: &str, revision: &str, path: &str) -> String {
    format!(
        "{}/{}/snapshots/{revision}/{path}",
        cache.trim_end_matches('/'),
        cache_dir(repo)
    )
}

/// The in-container path of a weight file, in a Hugging Face cache mounted at
/// `cache`.
pub fn cached_weight_path(cache: &str, weight: &WeightFile) -> String {
    cached_path(cache, &weight.repo, &weight.revision, &weight.path)
}

/// Render `profile` placed as `deployment`, its machines given in the
/// deployment's order.
pub fn render(
    profile: &InferenceProfile,
    deployment: &Deployment,
    machines: &[MachineAt],
) -> Result<Rendered, Refusal> {
    for (index, weight) in profile.model.weights.iter().enumerate() {
        if let Some(problem) = weight.problem() {
            return Err(Refusal(format!(
                "profile {} weight file {index}: {problem}",
                profile.id
            )));
        }
    }
    for (index, file) in profile.model.config_files.iter().enumerate() {
        if let Some(problem) = file.problem() {
            return Err(Refusal(format!(
                "profile {} config file {index}: {problem}",
                profile.id
            )));
        }
    }
    match &profile.engine {
        Engine::Command { start, stop, .. } => {
            // An operator's own command is run as written, except that it
            // too listens on its head's address, not every interface. What
            // a script it calls binds is outside Cairn's sight.
            let start = if listen_where(start, "") == *start {
                start.clone()
            } else {
                let head = machines
                    .iter()
                    .find(|machine| machine.name == deployment.head)
                    .ok_or_else(|| {
                        Refusal(format!(
                            "machine {} of deployment {} was not given to the renderer",
                            deployment.head, deployment.id
                        ))
                    })?;
                let address = head
                    .listen
                    .as_deref()
                    .ok_or_else(|| Refusal(no_listen_address(&head.name)))?;
                listen_where(start, address)
            };
            Ok(Rendered {
                start,
                stop: stop.clone(),
                cleanup: stop.clone(),
            })
        }
        Engine::Native(native) => {
            if profile.requirements.machines != 1 {
                return Err(Refusal(format!(
                    "profile {} runs a native engine on {} machines; a native engine runs on one machine",
                    profile.id, profile.requirements.machines
                )));
            }
            if let Some(problem) = native
                .artifact
                .problem()
                .or_else(|| native.program_problem())
            {
                return Err(Refusal(format!(
                    "profile {} native artifact: {problem}",
                    profile.id
                )));
            }
            if native.server.is_mlx() && profile.model.config_files.is_empty() {
                return Err(Refusal(format!(
                    "profile {} runs {label} on the pinned weights alone: it pins none of its repository's configuration, tokenizer and chat-template files (model.configFiles), and {label} loads the snapshot directory they belong in. Generate the profile again, which pins them",
                    profile.id,
                    label = native.server.label(),
                )));
            }
            if native.server == Server::Omlx {
                if !is_folder_name(&profile.served_name) {
                    return Err(Refusal(
                        ValidationError::ServedNameNotAFolder {
                            profile: profile.id.clone(),
                            served_name: profile.served_name.clone(),
                        }
                        .to_string(),
                    ));
                }
                if deployment.health_path != Server::Omlx.health_path() {
                    return Err(Refusal(
                        ValidationError::HealthBeforeLoad {
                            deployment: deployment.id.clone(),
                            server: Server::Omlx.label(),
                            path: deployment.health_path.clone(),
                            expected: Server::Omlx.health_path(),
                        }
                        .to_string(),
                    ));
                }
            }
            let ranks = Ranks::of(profile, deployment, machines)?;
            let start = native_start_script(profile, native, deployment, &ranks)?;
            let stop = native_stop_script(native, deployment);
            Ok(Rendered {
                start,
                stop: Some(stop.clone()),
                cleanup: Some(stop),
            })
        }
        Engine::Container(container) => {
            if container.server.is_mlx() {
                return Err(Refusal(format!(
                    "profile {} runs {} in a container; MLX runs natively, on Apple silicon",
                    profile.id,
                    container.server.label()
                )));
            }
            if container.server == Server::Vllm
                && mounts_cache(container)
                && profile.model.config_files.is_empty()
            {
                return Err(Refusal(format!(
                    "profile {} runs vLLM on the pinned weights alone: it pins none of its repository's configuration, tokenizer and chat-template files (model.configFiles), and its container reaches only the pinned files, read-only, so vLLM could not load it. Generate or import the profile again, which pins them",
                    profile.id
                )));
            }
            let ranks = Ranks::of(profile, deployment, machines)?;
            let start = start_script(profile, container, deployment, &ranks)?;
            let stop = stop_script(&ranks, deployment);
            Ok(Rendered {
                start,
                stop: Some(stop.clone()),
                cleanup: Some(stop),
            })
        }
    }
}

/// The deployment's machines in rank order: the head first, then the rest in
/// the deployment's order.
struct Ranks<'a> {
    machines: Vec<&'a MachineAt>,
}

impl<'a> Ranks<'a> {
    fn of(
        profile: &InferenceProfile,
        deployment: &Deployment,
        machines: &'a [MachineAt],
    ) -> Result<Self, Refusal> {
        let find = |name: &MachineName| {
            machines.iter().find(|m| &m.name == name).ok_or_else(|| {
                Refusal(format!(
                    "machine {name} of deployment {} was not given to the renderer",
                    deployment.id
                ))
            })
        };
        let ordered = rank_order(deployment)
            .into_iter()
            .map(find)
            .collect::<Result<Vec<_>, _>>()?;
        if ordered.len() != profile.requirements.machines as usize {
            return Err(Refusal(format!(
                "profile {} runs on {} machines but deployment {} places it on {}",
                profile.id,
                profile.requirements.machines,
                deployment.id,
                ordered.len()
            )));
        }
        for peer in &ordered[1..] {
            if peer.address.is_none() {
                return Err(Refusal(format!(
                    "machine {}'s address is unknown, so the head cannot reach it over ssh: it has no address on the pool's link, no attached executor of that name and no machine record",
                    peer.name
                )));
            }
        }
        Ok(Self { machines: ordered })
    }
}

/// Where a container reads the Hugging Face cache: its cache mount's path.
fn container_cache(container: &Container) -> Option<&str> {
    container
        .mounts
        .iter()
        .find(|mount| matches!(mount.from, MountSource::HfCache))
        .map(|mount| mount.to.as_str())
}

/// The values placeholders fill in for one rank, with the Hugging Face cache
/// at `cache` as the server reads it.
fn values(
    profile: &InferenceProfile,
    cache: Option<&str>,
    deployment: &Deployment,
    ranks: &Ranks<'_>,
    rank: usize,
) -> BTreeMap<&'static str, Option<String>> {
    let (model, revision) = profile.model.weights_source();
    let first = cache.zip(profile.model.weights.first());
    let weights = first.map(|(cache, weight)| cached_weight_path(cache, weight));
    let snapshot = first.map(|(cache, weight)| {
        format!(
            "{}/{}/snapshots/{}",
            cache.trim_end_matches('/'),
            cache_dir(&weight.repo),
            weight.revision
        )
    });
    BTreeMap::from([
        ("host", ranks.machines[rank].listen.clone()),
        ("cache", cache.map(str::to_string)),
        ("snapshot", snapshot),
        ("port", Some(deployment.api_port.to_string())),
        ("servedName", Some(profile.served_name.clone())),
        ("model", Some(model.to_string())),
        ("revision", revision.map(str::to_string)),
        ("rank", Some(rank.to_string())),
        ("machines", Some(ranks.machines.len().to_string())),
        ("head.link", ranks.machines[0].link.clone()),
        ("self.link", ranks.machines[rank].link.clone()),
        ("weights", weights),
    ])
}

fn why_unfilled(name: &str, ranks: &Ranks<'_>, rank: usize) -> String {
    match name {
        "host" => no_listen_address(&ranks.machines[rank].name),
        "revision" => "the profile pins no weight file".into(),
        "head.link" => format!(
            "the head {} has no link address: it reports no fast link joining it to a pool",
            ranks.machines[0].name
        ),
        "self.link" => format!(
            "machine {} has no link address: it reports no fast link joining it to a pool",
            ranks.machines[rank].name
        ),
        "weights" | "snapshot" => {
            "the profile mounts no Hugging Face cache or pins no weight file".into()
        }
        "cache" => "the profile mounts no Hugging Face cache".into(),
        _ => "it has no value".into(),
    }
}

/// `text` with every placeholder filled in, and [`EVERY_INTERFACE`] read as
/// `{host}`.
fn fill(
    profile: &InferenceProfile,
    text: &str,
    values: &BTreeMap<&'static str, Option<String>>,
    ranks: &Ranks<'_>,
    rank: usize,
) -> Result<String, Refusal> {
    let text = listen_where(text, "{host}");
    let mut out = text.clone();
    for name in placeholders(&text) {
        let value = match values.get(name) {
            Some(Some(value)) => value,
            Some(None) => {
                return Err(Refusal(format!(
                    "profile {} uses {{{name}}}, which cannot be filled in: {}",
                    profile.id,
                    why_unfilled(name, ranks, rank)
                )))
            }
            None => {
                return Err(Refusal(format!(
                    "profile {} uses unknown placeholder {{{name}}}",
                    profile.id
                )))
            }
        };
        out = out.replace(&format!("{{{name}}}"), value);
    }
    Ok(out)
}

/// The address rank `rank`'s server listens on, where its start polls it.
fn listening<'a>(ranks: &Ranks<'a>, rank: usize) -> Result<&'a str, Refusal> {
    let machine = ranks.machines[rank];
    machine
        .listen
        .as_deref()
        .ok_or_else(|| Refusal(no_listen_address(&machine.name)))
}

fn no_newline(profile: &InferenceProfile, value: &str) -> Result<(), Refusal> {
    if value.contains('\n') {
        return Err(Refusal(format!(
            "profile {} has a value holding a newline, which Cairn does not put in a script: {value:?}",
            profile.id
        )));
    }
    Ok(())
}

fn mounts_cache(container: &Container) -> bool {
    container
        .mounts
        .iter()
        .any(|mount| mount.from == MountSource::HfCache)
}

/// `hf_get <url> <file>`: download from Hugging Face on the host, with the
/// machine's token when it has one (`$HF_TOKEN`, else the cache's `token`
/// file), so a gated repository's files arrive without the container ever
/// seeing the token. The header travels through a file descriptor, never
/// argv, and curl drops it on a redirect to another host. It resumes a partial
/// file another source left (`-C -`): the bytes are the same file's by
/// construction, and the pin is checked over the whole.
const HF_GET: &str = r#"hf_get() { if [ -z "${HF_TOKEN:-}" ] && [ -s "$hf/token" ]; then HF_TOKEN="$(cat "$hf/token")"; fi; if [ -n "${HF_TOKEN:-}" ]; then curl -fsSL --retry 3 -C - -H @<(printf 'Authorization: Bearer %s\n' "$HF_TOKEN") -o "$2" "$1"; else curl -fsSL --retry 3 -C - -o "$2" "$1"; fi; }"#;

const RUNTIME: &str = r#"if command -v docker >/dev/null 2>&1; then rt=docker; elif command -v podman >/dev/null 2>&1; then rt=podman; else echo "neither docker nor podman is installed on $(hostname)" >&2; exit 1; fi"#;

/// What begins every event line a start prints: cairn-common's
/// `inference_start_events::START_EVENT_MARKER`, which this facet cannot
/// name, held equal to it by a test.
const EVENT_MARKER: &str = "cairn-inference-event/1 ";

/// The helpers a start reports itself with, on stderr, so a peer's events
/// reach the head's log over ssh like the head's own (see cairn-common's
/// `inference_start_events`): `cairn_event <event> <rank> [<more JSON>]`,
/// `cairn_begin`/`cairn_end` around a preparation step, and `cairn_size`, a
/// file's size on GNU and BSD alike.
fn events_prelude(out: &mut String) {
    let _ = write!(
        out,
        r#"cairn_event() {{ printf '{EVENT_MARKER}{{"event":"%s","rank":%s%s}}\n' "$1" "$2" "${{3:-}}" >&2; }}
cairn_begin() {{ cairn_event prepareBegin "$1" ",\"step\":\"$2\""; }}
cairn_end() {{ cairn_event prepareEnd "$1" ",\"step\":\"$2\",\"cached\":$3"; }}
cairn_size() {{ stat -c %s "$1" 2>/dev/null || stat -f %z "$1" 2>/dev/null || echo 0; }}
"#
    );
}

/// `cairn_verify <file> <sha256|blob> <pin>`, whether a file matches its
/// pin, and `cairn_learn <sha256|blob> <hash> <file>`, which tells the
/// executor a file's verified hash at its current size and time through
/// `$CAIRN_LOCAL_LEARNED`, when that is set.
const CAIRN_VERIFY: &str = r#"cairn_progress_every=10
cairn_verify() {
  case "$2" in
    sha256) echo "$3  $1" | sha256sum -c --quiet - ;;
    blob) [ "$({ printf 'blob %d\0' "$(wc -c <"$1")"; cat "$1"; } | sha1sum | cut -d ' ' -f 1)" = "$3" ] ;;
    *) return 1 ;;
  esac
}
cairn_learn() {
  if [ -n "${CAIRN_LOCAL_LEARNED:-}" ]; then
    printf '%s %s %s %s %s\n' "$1" "$2" "$(cairn_size "$3")" "$(cairn_mtime "$3")" "$3" >>"$CAIRN_LOCAL_LEARNED" || true
  fi
}"#;

/// `cairn_local <rank> <file> <expected> <dest> <sha256|blob> <pin>`: place
/// a file found elsewhere on the head's machine at `dest`, without a
/// transfer, when one matches the pin. `$CAIRN_LOCAL_SOURCES` names the
/// executor's private list of candidate files, one per line as
/// `<size> <mtime> <sha256|-> <blob|-> <hint|-> <path>`, where `sha256` and
/// `blob` are hashes Cairn verified for exactly that size and modification
/// time, `hint` one the file's download metadata claims, and `#` lines
/// roots the executor's account could not read. Only a file of the pinned
/// size is a candidate; one whose verified hash differs is skipped unread,
/// and the rest are tried verified first, then hinted, then unknown. A
/// verified hash is trusted only while the file still has that size and
/// time; any other candidate is hashed now, and every hash computed goes to
/// `$CAIRN_LOCAL_LEARNED` for the executor to remember. A match is placed
/// beside `dest` as an APFS clone on macOS or a reflink elsewhere, else a
/// hardlink, else a copy, and kept only if the source was not modified
/// meanwhile. The source itself is never moved or written.
const CAIRN_LOCAL: &str = r#"cairn_mtime() { stat -c %Y "$1" 2>/dev/null || stat -f %m "$1" 2>/dev/null || echo 0; }
cairn_hash() {
  case "$2" in
    sha256) sha256sum "$1" | cut -d ' ' -f 1 ;;
    blob) { printf 'blob %d\0' "$(wc -c <"$1")"; cat "$1"; } | sha1sum | cut -d ' ' -f 1 ;;
  esac
}
cairn_place() {
  rm -f "$2"
  if [ "$(uname)" = Darwin ]; then
    if cp -c "$1" "$2" 2>/dev/null; then echo clone; return 0; fi
  elif cp --reflink=always "$1" "$2" 2>/dev/null; then
    echo clone; return 0
  fi
  rm -f "$2"
  if ln "$1" "$2" 2>/dev/null; then echo link; return 0; fi
  if cp "$1" "$2" 2>/dev/null; then echo copy; return 0; fi
  rm -f "$2"
  return 1
}
cairn_local() {
  local rank="$1" id="$2" expected="$3" f="$4" kind="$5" pin="$6"
  local column=3 lines size mtime sha blob hint src known hash how
  if [ "$expected" = - ] || [ -z "${CAIRN_LOCAL_SOURCES:-}" ] || [ ! -r "$CAIRN_LOCAL_SOURCES" ]; then
    return 1
  fi
  if [ "$kind" = blob ]; then column=4; fi
  lines="$(awk -v s="$expected" -v k="$column" -v p="$pin" '$1 == s && ($k == "-" || $k == p) { print (($k == p) ? 0 : (($5 == p) ? 1 : 2)) " " $0 }' "$CAIRN_LOCAL_SOURCES" | sort -s -n -k 1,1 | cut -d ' ' -f 2-)"
  if [ -z "$lines" ]; then
    return 1
  fi
  cairn_event localBegin "$rank" ",\"file\":\"$id\""
  while read -r size mtime sha blob hint src <&4; do
    if [ ! -f "$src" ] || [ ! -r "$src" ] || [ "$(cairn_size "$src")" != "$size" ] || [ "$(cairn_mtime "$src")" != "$mtime" ]; then
      continue
    fi
    if [ "$kind" = sha256 ]; then known="$sha"; else known="$blob"; fi
    if [ "$known" != "$pin" ]; then
      hash="$(cairn_hash "$src" "$kind" || true)"
      if [ -n "$hash" ] && [ -n "${CAIRN_LOCAL_LEARNED:-}" ]; then
        printf '%s %s %s %s %s\n' "$kind" "$hash" "$size" "$mtime" "$src" >>"$CAIRN_LOCAL_LEARNED" || true
      fi
      if [ "$hash" != "$pin" ]; then
        continue
      fi
    fi
    if ! how="$(cairn_place "$src" "$f.local")"; then
      continue
    fi
    if [ "$(cairn_size "$src")" != "$size" ] || [ "$(cairn_mtime "$src")" != "$mtime" ] || [ "$(cairn_size "$f.local")" != "$size" ]; then
      rm -f "$f.local"
      continue
    fi
    mv "$f.local" "$f"
    echo "$id: reused $src ($how), no transfer" >&2
    cairn_event found "$rank" ",\"file\":\"$id\",\"bytes\":$size,\"from\":\"$src\""
    return 0
  done 4<<<"$lines"
  return 1
}
if [ -n "${CAIRN_LOCAL_SOURCES:-}" ] && [ -r "$CAIRN_LOCAL_SOURCES" ]; then
  sed -n 's/^# //p' "$CAIRN_LOCAL_SOURCES" >&2
fi"#;

/// `cairn_fetch <rank> <file> <expected|-> <url> <dest> <sha256|blob> <pin>`:
/// fetch one pinned file into `dest` unless it is there, verified against its
/// pin and landing whole or not at all, saying so as it goes. While a
/// transfer runs it samples the partial file's size every
/// `cairn_progress_every` ticks of 0.2s.
///
/// On the head (rank 0) a file of the pinned size elsewhere on the machine
/// that matches the pin is placed first, with no transfer ([`CAIRN_LOCAL`]).
/// Then, when its executor was granted LAN peers that hold some of the
/// start's files, `$CAIRN_BLOB_SOURCES` names a private file of lines
/// `<sha256> <label> <url> <spki-pin|-> <token|->`, in preference order. A
/// file pinned by sha256 is tried from each of its peer lines before Hugging
/// Face, each attempt resuming the partial file the last one left; a peer
/// that is unreachable, busy, stalls, fails or serves bytes that miss the pin
/// is given up on with a `fetchFallback` event naming why. A peer's token
/// reaches curl through a file descriptor, never argv, and never the Hugging
/// Face request; a peer request never carries the Hugging Face token and
/// follows no redirect. Peer ranks reach their machines over ssh without
/// either file, so they fetch from Hugging Face. `source` rides on the fetch
/// events only when the peer file is set, so an executor that predates peer
/// sources reads the events it always read. A file that lands is reported to
/// the executor with its pin ([`CAIRN_VERIFY`]'s `cairn_learn`).
///
/// A Hugging Face transfer or verification that fails says why, removes the
/// partial file and ends the start; a checksum miss on bytes resumed from a
/// peer's partial file is retried once from scratch first.
const CAIRN_FETCH: &str = r#"cairn_watch() {
  local rank="$1" id="$2" f="$3" pid="$4" ticks=0
  while kill -0 "$pid" 2>/dev/null; do
    sleep 0.2
    ticks=$((ticks + 1))
    if [ $((ticks % cairn_progress_every)) -eq 0 ] && [ -f "$f.part" ]; then
      cairn_event fetchProgress "$rank" ",\"file\":\"$id\",\"bytes\":$(cairn_size "$f.part")"
    fi
  done
  wait "$pid"
}
cairn_fresh_part() {
  if [ "$2" = - ]; then
    rm -f "$1.part"
  elif [ -f "$1.part" ] && [ "$(cairn_size "$1.part")" -ge "$2" ]; then
    rm -f "$1.part"
  fi
}
cairn_peer_get() {
  local url="$1" pin="$2" token="$3" out="$4"
  set -- -fsS --connect-timeout 5 --speed-limit 5000000 --speed-time 20 -C - -o "$out" -w '%{http_code}'
  if [ "$pin" != - ]; then
    set -- "$@" -k --pinnedpubkey "sha256//$pin"
  fi
  if [ "$token" != - ]; then
    curl "$@" -H @<(printf 'Authorization: Bearer %s\n' "$token") "$url"
  else
    curl "$@" "$url"
  fi
}
cairn_fetch() {
  local rank="$1" id="$2" expected="$3" url="$4" f="$5" kind="$6" pin="$7"
  local tagged=0 sources="" first=hf by="" rc code codes reason retried s label purl ppin ptoken
  if [ -f "$f" ]; then
    cairn_event cached "$rank" ",\"file\":\"$id\",\"bytes\":$(cairn_size "$f")"
    return 0
  fi
  mkdir -p "$(dirname "$f")"
  if [ "$rank" = 0 ] && cairn_local "$rank" "$id" "$expected" "$f" "$kind" "$pin"; then
    return 0
  fi
  if [ "$rank" = 0 ] && [ -n "${CAIRN_BLOB_SOURCES:-}" ] && [ -r "$CAIRN_BLOB_SOURCES" ]; then
    tagged=1
    if [ "$kind" = sha256 ]; then
      sources="$(grep -F "$pin " "$CAIRN_BLOB_SOURCES" || true)"
    fi
    if [ -n "$sources" ]; then
      first="$(printf '%s\n' "$sources" | head -n 1 | cut -d ' ' -f 2)"
    fi
  fi
  local more=""
  if [ "$expected" != - ]; then
    more=",\"expected\":$expected"
  fi
  if [ "$tagged" = 1 ]; then
    more="$more,\"source\":\"$first\""
  fi
  cairn_event fetchBegin "$rank" ",\"file\":\"$id\"$more"
  if [ -n "$sources" ]; then
    while read -r s label purl ppin ptoken <&3; do
      [ "$s" = "$pin" ] || continue
      retried=0
      while :; do
        cairn_fresh_part "$f" "$expected"
        codes="$(mktemp "${TMPDIR:-/tmp}/cairn-fetch.XXXXXX")"
        cairn_peer_get "$purl" "$ppin" "$ptoken" "$f.part" >"$codes" &
        if cairn_watch "$rank" "$id" "$f" $!; then rc=0; else rc=$?; fi
        code="$(cat "$codes" 2>/dev/null || true)"
        rm -f "$codes"
        if [ "$rc" != 0 ] && [ "$code" = 416 ] && [ "$retried" = 0 ]; then
          rm -f "$f.part"
          retried=1
          continue
        fi
        break
      done
      ptoken=""
      if [ "$rc" = 0 ]; then
        if cairn_verify "$f.part" "$kind" "$pin"; then
          by="$label"
          break
        fi
        reason=checksum
        rm -f "$f.part"
      elif [ "$code" = 503 ]; then
        reason=busy
      elif [ "$rc" = 6 ] || [ "$rc" = 7 ] || { [ "$rc" = 28 ] && [ "$code" = 000 ]; }; then
        reason=unreachable
      else
        reason=transfer
      fi
      cairn_event fetchFallback "$rank" ",\"file\":\"$id\",\"from\":\"$label\",\"reason\":\"$reason\""
    done 3<<<"$sources"
  fi
  if [ -z "$by" ]; then
    retried=0
    while :; do
      cairn_fresh_part "$f" "$expected"
      local resumed=0
      if [ -s "$f.part" ]; then resumed=1; fi
      hf_get "$url" "$f.part" &
      if ! cairn_watch "$rank" "$id" "$f" $!; then
        cairn_event fetchFailed "$rank" ",\"file\":\"$id\",\"reason\":\"transfer\""
        rm -f "$f.part"
        exit 1
      fi
      if cairn_verify "$f.part" "$kind" "$pin"; then
        break
      fi
      rm -f "$f.part"
      if [ "$resumed" = 1 ] && [ "$retried" = 0 ]; then
        retried=1
        continue
      fi
      echo "$id does not match its pinned $kind" >&2
      cairn_event fetchFailed "$rank" ",\"file\":\"$id\",\"reason\":\"checksum\""
      exit 1
    done
    by=hf
  fi
  mv "$f.part" "$f"
  cairn_learn "$kind" "$pin" "$f"
  more=""
  if [ "$tagged" = 1 ]; then
    more=",\"source\":\"$by\""
  fi
  cairn_event fetchEnd "$rank" ",\"file\":\"$id\",\"bytes\":$(cairn_size "$f")$more"
}
"#;

/// `$hf`, the machine's Hugging Face cache, [`HF_GET`] and [`CAIRN_FETCH`].
/// Needs [`events_prelude`] before it.
fn cache_prelude(out: &mut String) {
    out.push_str("hf=\"${HF_HOME:-$HOME/.cache/huggingface}\"\n");
    out.push_str(HF_GET);
    out.push('\n');
    out.push_str(CAIRN_VERIFY);
    out.push('\n');
    out.push_str(CAIRN_LOCAL);
    out.push('\n');
    out.push_str(CAIRN_FETCH);
}

/// The event and fetch helpers exactly as a start renders them, for tests
/// that run `cairn_fetch` against real servers.
#[cfg(any(test, feature = "test-utils"))]
pub fn fetch_helpers() -> String {
    let mut out = String::new();
    events_prelude(&mut out);
    cache_prelude(&mut out);
    out
}

/// A pinned file as its events name it, `repo@revision/path`. It is printed
/// inside a JSON string by the shell, unescaped, so it may hold nothing JSON
/// would need escaped; the location checks already keep every real name
/// within that, and this holds it for the events.
fn file_id(
    profile: &InferenceProfile,
    repo: &str,
    revision: &str,
    path: &str,
) -> Result<String, Refusal> {
    let id = format!("{repo}@{revision}/{path}");
    if id
        .chars()
        .any(|c| !c.is_ascii_graphic() || matches!(c, '"' | '\\' | '\''))
    {
        return Err(Refusal(format!(
            "profile {} pins {id:?}, whose name a start could not report",
            profile.id
        )));
    }
    Ok(id)
}

/// The `fetchPlan` event of rank `rank`, printed literally so it can lead the
/// head's script before any rank's helpers are defined: every pinned file,
/// and their bytes when each pins its size.
fn fetch_plan(out: &mut String, profile: &InferenceProfile, rank: usize) {
    let sizes: Vec<Option<u64>> = profile
        .model
        .config_files
        .iter()
        .map(|file| file.size)
        .chain(profile.model.weights.iter().map(|weight| weight.size))
        .collect();
    let bytes = sizes
        .iter()
        .copied()
        .sum::<Option<u64>>()
        .map_or(String::new(), |bytes| format!(",\"bytes\":{bytes}"));
    let line = format!(
        "{EVENT_MARKER}{{\"event\":\"fetchPlan\",\"rank\":{rank},\"files\":{}{bytes}}}",
        sizes.len()
    );
    let _ = writeln!(out, "printf '%s\\n' {} >&2", quote(&line));
}

/// Fetch every pinned file into `$hf` before the server starts, as rank
/// `rank`, and make each pinned repository's directory there.
fn fetch_pinned(out: &mut String, profile: &InferenceProfile, rank: usize) -> Result<(), Refusal> {
    let mut fetch = |repo: &str,
                     revision: &str,
                     path: &str,
                     size: Option<u64>,
                     kind: &str,
                     pin: &str|
     -> Result<(), Refusal> {
        let url = format!("https://huggingface.co/{repo}/resolve/{revision}/{path}");
        let _ = writeln!(
            out,
            "cairn_fetch {rank} {} {} {} \"$hf\"/{} {kind} {}",
            quote(&file_id(profile, repo, revision, path)?),
            size.map_or("-".to_string(), |size| size.to_string()),
            quote(&url),
            quote(cached_path("", repo, revision, path).trim_start_matches('/')),
            quote(pin),
        );
        Ok(())
    };
    for file in &profile.model.config_files {
        let (kind, pin) = match (&file.sha256, &file.git_blob) {
            (Some(sha256), _) => ("sha256", sha256),
            (None, Some(blob)) => ("blob", blob),
            (None, None) => unreachable!("checked by ConfigFile::problem"),
        };
        fetch(&file.repo, &file.revision, &file.path, file.size, kind, pin)?;
    }
    for weight in &profile.model.weights {
        fetch(
            &weight.repo,
            &weight.revision,
            &weight.path,
            weight.size,
            "sha256",
            &weight.sha256,
        )?;
    }
    for repo in profile.model.repos() {
        let _ = writeln!(out, "mkdir -p \"$hf\"/{}", quote(&cache_dir(repo)));
    }
    Ok(())
}

/// The script one rank runs on its own machine.
fn rank_script(
    profile: &InferenceProfile,
    container: &Container,
    deployment: &Deployment,
    ranks: &Ranks<'_>,
    rank: usize,
) -> Result<String, Refusal> {
    let values = values(profile, container_cache(container), deployment, ranks, rank);
    let fill = |text: &str| fill(profile, text, &values, ranks, rank);
    let name = container_name(deployment.id.as_str(), rank);
    let mut out = String::new();
    out.push_str("set -euo pipefail\n");
    out.push_str(RUNTIME);
    out.push('\n');
    events_prelude(&mut out);
    let cache = mounts_cache(container);
    if cache {
        cache_prelude(&mut out);
    }

    if let Some(files) = &container.files {
        no_newline(profile, &files.url)?;
        let _ = writeln!(out, "src=\"{SOURCES}/{}\"", files.commit);
        let _ = writeln!(
            out,
            "cairn_begin {rank} source\nif [ ! -d \"$src/.git\" ]; then rm -rf \"$src.part\"; mkdir -p \"$src.part\"; git -C \"$src.part\" init -q; git -C \"$src.part\" fetch -q --depth 1 {} {}; git -C \"$src.part\" checkout -q FETCH_HEAD; mv \"$src.part\" \"$src\"; cairn_end {rank} source false; else cairn_end {rank} source true; fi",
            quote(&files.url),
            quote(&files.commit)
        );
    }

    // Cairn fetches every pinned file before the container starts, since
    // the container reaches the cache only read-only.
    if cache {
        fetch_pinned(&mut out, profile, rank)?;
    }

    // The image is pulled as a step of its own, so its time is not taken
    // for the engine's load.
    no_newline(profile, &container.image)?;
    let image = quote(&container.image);
    let _ = writeln!(
        out,
        "cairn_begin {rank} image\nif \"$rt\" image inspect {image} >/dev/null 2>&1; then cairn_end {rank} image true; else \"$rt\" pull {image}; cairn_end {rank} image false; fi"
    );

    let _ = writeln!(
        out,
        "\"$rt\" rm -f {} >/dev/null 2>&1 || true",
        quote(&name)
    );

    let mut flags: Vec<String> = vec![
        "-d".into(),
        "--restart".into(),
        "no".into(),
        "--name".into(),
        quote(&name),
    ];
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
                    // ROCm's documented container surface: the compute
                    // interface beside the render nodes, the video group, and
                    // no seccomp filter, since the default profiles refuse the
                    // NUMA memory-policy calls (mbind, set_mempolicy) the HSA
                    // runtime makes. Podman refuses any group beside
                    // keep-groups, which already carries the account's own
                    // video and render membership into a rootless container.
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
                )))
            }
        }
    }
    for device in &host.devices {
        no_newline(profile, device)?;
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
    for mount in &container.mounts {
        no_newline(profile, &mount.to)?;
        let host_side = match &mount.from {
            // Each pinned repository's own directory, read-only, at its
            // place under `to`: never the cache itself, which holds the
            // token and every other model's weights.
            MountSource::HfCache => {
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
                no_newline(profile, path)?;
                let path = path.trim_start_matches("./");
                if path.is_empty() || path == "." {
                    "\"$src\"".to_string()
                } else {
                    format!("\"$src\"/{}", quote(path))
                }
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
        // Validation refuses this too; a record written before it did must
        // still not start a container holding a reference as its credential.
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
    // Only the head serves the API. After the profile's env, so the key the
    // head was given is the one the server takes.
    let key_env = container.server.api_key_env().filter(|_| rank == 0);
    if let Some(name) = key_env {
        flags.extend(["-e".into(), name.into()]);
    }
    if cache {
        // Every file is already there and the mount is read-only: the
        // server must not try to fetch or write anything into it. Last, so
        // the profile's env cannot undo it.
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
    out.push_str(&runtime_flags);
    let _ = writeln!(out, "cairn_event engineStart {rank}");
    let _ = writeln!(
        out,
        "{}\"$rt\" run {} {}{}",
        key_env.map_or(String::new(), |name| format!("{name}=\"${API_KEY_ENV}\" ")),
        flags.join(" "),
        quote(&container.image),
        command
            .iter()
            .map(|part| format!(" {part}"))
            .collect::<String>()
    );
    Ok(out)
}

/// How many seconds the head's start waits between health checks.
const HEALTH_POLL_SECS: u32 = 5;

fn start_script(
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
        let script = rank_script(profile, container, deployment, ranks, rank)?;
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
    out.push_str(&rank_script(profile, container, deployment, ranks, 0)?);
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

/// How an MLX server is started: `mlx_lm.server` itself, changed in two ways
/// before it listens. It loads its model first, since otherwise it listens at
/// once and loads in the background while its health already answers, so a
/// start would be reported healthy, and its load timed, before the model is
/// in memory. And it answers to the profile's served name as the model it
/// loaded, since otherwise it takes a request's model as one to go and
/// fetch. Both reach into `mlx_lm.server`'s module as the pinned mlx-lm
/// 0.32.2 has it, so a profile pinning another release is verified before it
/// is trusted, like any change. The served name is its first argument.
const MLX_LAUNCHER: &str = "import sys
import mlx_lm.server as server
served = sys.argv.pop(1)
serve = server.run

def run(host, port, provider, *rest, **named):
    for table in (provider._model_map, provider._adapter_map, provider._draft_model_map):
        table[served] = table['default_model']
    provider.load_default()
    return serve(host, port, provider, *rest, **named)

server.run = run
sys.argv[0] = 'mlx_lm.server'
server.main()
";

/// `uv`: the one Cairn provisions in its home, else one on the PATH.
const UV: &str = r#"if [ -x "${CAIRN_HOME:-$HOME/.cairn}/bin/uv" ]; then uv="${CAIRN_HOME:-$HOME/.cairn}/bin/uv"; elif command -v uv >/dev/null 2>&1; then uv=uv; else echo "uv is not installed on $(hostname): Cairn provisions it with the executor, so update the executor" >&2; exit 1; fi"#;

/// `value` single-quoted, with a filled-in `{cache}` turned into the script's
/// `"$hf"`.
fn native_word(value: &str) -> String {
    let word = quote(value).replace(CACHE_MARK, "'\"$hf\"'");
    match word.strip_prefix("''\"") {
        Some(rest) => format!("\"{rest}"),
        None => word,
    }
}

/// How long a native stop waits for its server to exit after TERM before it
/// gives up, leaves the server running and fails. It never sends KILL: a
/// process killed while it holds a large wired Metal allocation can leave
/// that memory wired in the kernel until a reboot (oMLX issue 2184: 414 GiB
/// stayed wired with no process left, where a TERM of the same healthy
/// server released 424 GiB within seconds). Exit itself is quick: a process
/// holding 2, 4 and 8 GiB of wired MLX arrays exited 0.06, 0.07 and 0.08 s
/// after TERM on an M4 Pro. What takes long is the server's own graceful
/// shutdown, which oMLX 0.8.4 (through uvicorn, with no shutdown timeout)
/// holds open until its in-flight requests finish. Cairn cuts its own calls
/// off before it sends the stop (`inference_control`'s stop order), so what
/// can still hold it is a client outside Cairn. So the grace is as long
/// as the executor lets a stop run ([`crate::control::STOP_TIMEOUT_SECS`]),
/// less a minute for the rest of the script, and a stop that runs out
/// fails rather than reporting a server stopped that still holds its
/// memory, which a new server started beside it would find taken.
pub const STOP_GRACE_SECS: u64 = 540;
const _: () = assert!(STOP_GRACE_SECS + 60 <= crate::control::STOP_TIMEOUT_SECS);

/// `$art`, `$run` and `$name`, which a native start and stop share;
/// `launched_at`, a process's start time; and `stop_server`, which stops what
/// runs under `$name` if it is still the process start launched: a pid whose
/// process has since exited may have been reused by something else of the
/// account's. Start records the process's start time beside its pid, since a
/// server may retitle itself (oMLX's shows as `omlx-server`) so its command
/// line no longer names the artifact. A pid file with no start time is
/// matched by that command line. Where `ps` is refused (a sandboxed
/// account), there is nothing to compare, and the pid is taken as the
/// server's.
fn native_prelude(out: &mut String, native: &Native, deployment: &Deployment) {
    let _ = writeln!(
        out,
        "art=\"{ARTIFACTS}\"/{}\nrun=\"{RUN}\"\nname={}",
        quote(&native.artifact.sha256),
        quote(&container_name(deployment.id.as_str(), 0)),
    );
    let _ = write!(
        out,
        r#"launched_at() {{ LC_ALL=C ps -p "$1" -o lstart= 2>/dev/null | tr -s ' ' || true; }}
stop_server() {{
  if [ ! -f "$run/$name.pid" ]; then return 0; fi
  pid="$(sed -n 1p "$run/$name.pid")"
  launched="$(sed -n 2p "$run/$name.pid")"
  if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
    if [ -n "$launched" ]; then
      case "$(launched_at "$pid")" in ""|"$launched") ours=yes ;; *) ours=no ;; esac
    else
      case "$(ps -p "$pid" -o command= 2>/dev/null || true)" in ""|*"$art"*) ours=yes ;; *) ours=no ;; esac
    fi
    if [ "$ours" = no ]; then
      echo "pid $pid is no longer $name, so it was left running"
    else
      kill -TERM "$pid" 2>/dev/null || true
      waited=0
      while kill -0 "$pid" 2>/dev/null; do
        if [ "$waited" -ge {STOP_GRACE_SECS} ]; then
          echo "server $name (pid $pid) had not exited {STOP_GRACE_SECS}s after TERM, so it was left running, still holding its memory, rather than killed: killing a process that holds a large wired model can strand that memory until a reboot. Stop it once its requests finish" >&2
          return 1
        fi
        sleep 1
        waited=$((waited + 1))
      done
    fi
  fi
  rm -f "$run/$name.pid"
}}
"#,
    );
}

/// Fetch the artifact into `$art`, check its hash and make it runnable, once:
/// `$art/.complete` marks one that was. Reported as the `runtime` step.
fn install_artifact(out: &mut String, native: &Native) {
    let artifact = &native.artifact;
    let file = format!("\"$art\"/{}", quote(artifact.file_name()));
    let _ = writeln!(
        out,
        "cairn_begin 0 runtime\nif [ ! -f \"$art/.complete\" ]; then\n  rm -rf \"$art\"\n  mkdir -p \"$art\"\n  curl -fsSL --retry 3 -o {file} {url}\n  echo {sha}\"  \"{file} | sha256sum -c --quiet -",
        url = quote(&artifact.url),
        sha = quote(&artifact.sha256),
    );
    match &artifact.packaging {
        Packaging::Archive => {
            let _ = writeln!(out, "  tar -xzf {file} -C \"$art\"\n  rm -f {file}");
        }
        Packaging::Wheel {
            python,
            resolved_before,
        } => {
            let _ = writeln!(
                out,
                "  {UV}\n  \"$uv\" venv -q --python {} \"$art/env\"\n  VIRTUAL_ENV=\"$art/env\" \"$uv\" pip install -q --exclude-newer {} {file}",
                quote(python),
                quote(resolved_before),
            );
        }
    }
    out.push_str(
        "  touch \"$art/.complete\"\n  cairn_end 0 runtime false\nelse\n  cairn_end 0 runtime true\nfi\n",
    );
}

fn native_start_script(
    profile: &InferenceProfile,
    native: &Native,
    deployment: &Deployment,
    ranks: &Ranks<'_>,
) -> Result<String, Refusal> {
    let values = values(profile, Some(CACHE_MARK), deployment, ranks, 0);
    let fill = |text: &str| fill(profile, text, &values, ranks, 0);
    let mut out = format!(
        "#!/usr/bin/env bash\n# Rendered by Cairn from profile {} for deployment {}: {} {}, run natively.\nset -euo pipefail\n{REQUIRE_KEY}",
        profile.id,
        deployment.id,
        native.server.label(),
        native.artifact.version.replace(['\n', '\r'], " "),
    );
    events_prelude(&mut out);
    cache_prelude(&mut out);
    fetch_plan(&mut out, profile, 0);
    fetch_pinned(&mut out, profile, 0)?;
    native_prelude(&mut out, native, deployment);
    install_artifact(&mut out, native);

    // The server starts from an empty environment, never the executor's: that
    // carries the Hugging Face token `hf_get` reads, provider keys and the
    // executor's own settings, none of which a server is given in a container.
    let mut command: Vec<String> = [
        "nohup",
        "env",
        "-i",
        "'HOME='\"$HOME\"",
        "'PATH=/usr/bin:/bin:/usr/sbin:/sbin'",
        "'TMPDIR='\"${TMPDIR:-/tmp}\"",
    ]
    .map(String::from)
    .to_vec();
    for (key, value) in &native.env {
        no_newline(profile, key)?;
        // Validation refuses this too; a record written before it did must
        // still not start a server holding a reference as its credential.
        if let Some(reference) = secret_references(value).first() {
            return Err(Refusal(
                ValidationError::UnresolvedSecret {
                    profile: profile.id.clone(),
                    key: key.clone(),
                    rank: None,
                    reference: reference.to_string(),
                }
                .to_string(),
            ));
        }
        command.push(native_word(&format!("{key}={}", fill(value)?)));
    }
    // Last, so the profile's env cannot undo them: the server takes the key
    // the head was given, every pinned file is already in the cache, and the
    // server fetches nothing.
    if let Some(name) = native.server.api_key_env() {
        command.push(format!("'{name}='\"${API_KEY_ENV}\""));
    }
    command.push("'HF_HOME='\"$hf\"".to_string());
    command.push(quote("HF_HUB_OFFLINE=1"));
    match (&native.artifact.packaging, native.server) {
        (Packaging::Wheel { .. }, Server::MlxLm) => {
            command.push("\"$art/env/bin/python\"".into());
            command.push("-c".into());
            command.push(quote(MLX_LAUNCHER));
            command.push(quote(&profile.served_name));
        }
        (Packaging::Wheel { .. }, _) => {
            command.push(format!("\"$art/env/bin\"/{}", quote(&native.program)));
        }
        (Packaging::Archive, _) => {
            command.push(format!("\"$art\"/{}", quote(&native.program)));
        }
    }
    for arg in &native.args {
        command.push(native_word(&fill(arg)?));
    }
    let mut setup = String::new();
    if native.server == Server::Omlx {
        omlx_setup(
            &mut setup,
            &profile.served_name,
            &fill("{snapshot}")?,
            native.context,
        );
        // Without --no-hf-cache oMLX also offers, and loads on request,
        // every model in the machine's Hugging Face cache. Without a
        // --paged-ssd-cache-max-size its SSD prefix cache in `$base/cache`
        // is `auto`, half the free disk.
        let disk_cache = native.disk_cache_bytes.unwrap_or(OMLX_DISK_CACHE_BYTES);
        command.extend([
            "'--model-dir'".into(),
            "\"$models\"".into(),
            "'--base-path'".into(),
            "\"$base\"".into(),
            "'--paged-ssd-cache-max-size'".into(),
            quote(&disk_cache.to_string()),
            "'--no-hf-cache'".into(),
        ]);
    }
    no_newline(profile, &deployment.health_path)?;
    let address = listening(ranks, 0)?;
    let health = quote(&deployment.health_url(address));
    let _ = writeln!(
        out,
        "stop_server\nmkdir -p \"$run\"\ncd \"$run\"\n{setup}cairn_event engineStart 0\n{} >\"$run/$name.log\" 2>&1 </dev/null &\npid=$!\n{RECORD_PID}",
        command.join(" "),
    );
    let answered = match native.server {
        // oMLX's health answers once its startup load has finished, whether
        // or not the model loaded (a 507 when it does not fit is logged, not
        // fatal), so the answer must count the model in. And it must be this
        // server's: its status, asked with this deployment's key, lists the
        // served name, which another deployment's server on the port does not.
        Server::Omlx => {
            let status = quote(&deployment.url(address, "/v1/models/status"));
            let listed = quote(&format!(
                "\"id\": *\"{}\"",
                regex_literal(&profile.served_name)
            ));
            format!(
                "if health=\"$(curl -fsS --max-time 5 {KEY_HEADER} {health})\" && curl -fsS --max-time 5 {KEY_HEADER} {status} | grep -Eq {listed}; then\n    if printf '%s' \"$health\" | grep -Eq '\"loaded_count\": *[1-9]'; then exit 0; fi\n    echo \"server $name answers its health check with no model loaded, so its load failed; its last errors:\"\n    {ERROR_LINES}\n    stop_server || true\n    exit 1\n  fi"
            )
        }
        _ => {
            format!("if curl -fsS -o /dev/null --max-time 5 {KEY_HEADER} {health}; then exit 0; fi")
        }
    };
    let _ = writeln!(
        out,
        "while true; do\n  if ! kill -0 \"$pid\" 2>/dev/null; then\n    echo \"server $name exited before it was healthy; its last errors:\"\n    {ERROR_LINES}\n    rm -f \"$run/$name.pid\"\n    exit 1\n  fi\n  {answered}\n  sleep {HEALTH_POLL_SECS}\ndone"
    );
    Ok(out)
}

/// What start records of the server it launched, in `$run/$name.pid`: its
/// pid, its start time, and the artifact directory it runs from. The executor
/// reads all three (`cairn-exec`'s `inference_engines::PidFile`): the first
/// two identify the live process, and the third keeps its runtime from being
/// pruned while it runs.
const RECORD_PID: &str =
    r#"printf '%s\n%s\n%s\n' "$pid" "$(launched_at "$pid")" "$art" >"$run/$name.pid""#;

/// The server's last error lines from its log, else its last lines.
/// `text` as an extended regular expression matching it literally.
fn regex_literal(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        if "\\.^$|?*+()[]{}".contains(c) {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

const ERROR_LINES: &str = r#"grep -E 'Error|error|ERROR|Exception' "$run/$name.log" | tail -n 6 || tail -n 10 "$run/$name.log""#;

/// What an oMLX start makes before the server starts: `$models`, the folder
/// given as `--model-dir`, whose one entry is the served name linked to the
/// pinned snapshot (oMLX names a model by its folder), and `$base`, the
/// deployment's own `--base-path` (oMLX keeps its settings, logs and caches
/// there, never in the account's `~/.omlx`), whose model settings pin that
/// model. A pinned model is loaded at startup and `/health` answers 503
/// until the load has finished, so the executor, which polls health while
/// start runs, cannot see the server healthy before its model is in memory,
/// as it would one loaded through `POST /v1/models/{id}/load` after the
/// server answers. A profile's [`Native::context`] is the model's
/// `max_context_window` there: oMLX has no context flag, and that per-model
/// setting is the limit it enforces on every prompt and reports as its
/// `/v1/models` `max_model_len`. The settings file is the pinned release's
/// (`version` 3 is oMLX 0.8.4's), so a profile pinning another release is
/// verified before it is trusted, like any change.
///
/// The server's own settings (`$base/settings.json`) are oMLX's to write:
/// the start passes the SSD cache bound as `--paged-ssd-cache-max-size`,
/// which outranks the file and the environment and which oMLX 0.8.4 and
/// 0.8.5 persist into the file at startup, so the file states the bound
/// too. The same release caution holds for the flag.
fn omlx_setup(out: &mut String, served: &str, snapshot: &str, context: Option<u64>) {
    let context = context
        .map(|tokens| format!(r#","max_context_window":{tokens}"#))
        .unwrap_or_default();
    let settings = format!(
        r#"{{"version":3,"models":{{"{served}":{{"is_pinned":true,"is_default":true{context}}}}}}}"#
    );
    let _ = writeln!(
        out,
        "models=\"$run/$name.models\"\nbase=\"$run/$name.omlx\"\nrm -rf \"$models\"\nmkdir -p \"$models\" \"$base\"\nln -s {} \"$models\"/{}\nprintf '%s\\n' {} >\"$base/model_settings.json\"",
        native_word(snapshot),
        quote(served),
        quote(&settings),
    );
}

fn native_stop_script(native: &Native, deployment: &Deployment) -> String {
    let mut out = format!(
        "#!/usr/bin/env bash\n# Rendered by Cairn for deployment {}: stop its native server.\nset -uo pipefail\n",
        deployment.id
    );
    native_prelude(&mut out, native, deployment);
    out.push_str("stop_server || exit 1\nexit 0\n");
    out
}

fn stop_script(ranks: &Ranks<'_>, deployment: &Deployment) -> String {
    let mut out = format!(
        "#!/usr/bin/env bash\n# Rendered by Cairn for deployment {}: remove every rank's container.\nset -uo pipefail\n{RUNTIME}\n",
        deployment.id
    );
    let _ = writeln!(
        out,
        "\"$rt\" rm -f {} >/dev/null 2>&1 || true",
        quote(&container_name(deployment.id.as_str(), 0))
    );
    for (rank, peer) in ranks.machines.iter().enumerate().skip(1) {
        let address = peer.address.as_deref().unwrap_or_default();
        let remote = format!(
            "{RUNTIME}; \"$rt\" rm -f {} >/dev/null 2>&1 || true",
            quote(&container_name(deployment.id.as_str(), rank))
        );
        let _ = writeln!(
            out,
            "ssh -o BatchMode=yes {} {} || echo {}",
            quote(address),
            quote(&format!("bash -lc {}", quote(&remote))),
            quote(&format!(
                "could not reach {} to remove rank {rank}",
                peer.name
            ))
        );
    }
    out.push_str("exit 0\n");
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::profile::{
        Accelerator, Artifact, ConfigFile, HostOptions, ModelRef, Mount, ProfileOrigin,
        Requirements, SourcePin, MLX_PROGRAM, OMLX_PROGRAM,
    };
    use crate::record::RecordSource;

    const SHA: &str = "a83948492cf13df455170fb42885f5ef4db54fefe0feff0f841ecbff464ac9d8";

    fn weight(repo: &str, path: &str) -> WeightFile {
        WeightFile {
            repo: repo.into(),
            revision: "6821d6ad3681a4b137b066b76094fa82ebd0a380".into(),
            path: path.into(),
            sha256: "0".repeat(64),
            size: Some(1 << 30),
        }
    }

    fn deployment(id: &str, machines: &[&str], port: u16) -> Deployment {
        Deployment {
            id: id.into(),
            source: RecordSource::Cairn,
            profile: id.into(),
            machines: machines.iter().map(|m| (*m).into()).collect(),
            head: machines[0].into(),
            api_port: port,
            api_path: "/v1".into(),
            health_path: "/v1/models".into(),
            standby: false,
        }
    }

    /// The head is rank 0 wherever the deployment lists it, and each other
    /// machine keeps its place: what the start script's ssh loop runs.
    #[test]
    fn engine_names_follow_the_head_first_rank_order() {
        let mut spread = deployment("papr/embed", &["bginf-sp1", "bginf-sp2", "bbs"], 8000);
        spread.head = "bginf-sp2".into();
        assert_eq!(
            rank_order(&spread)
                .iter()
                .map(|m| m.as_str())
                .collect::<Vec<_>>(),
            vec!["bginf-sp2", "bginf-sp1", "bbs"]
        );
        assert_eq!(
            engine_names_on(&spread, "bginf-sp2"),
            vec!["cairn-papr-embed-r0".to_string()]
        );
        assert_eq!(
            engine_names_on(&spread, "bginf-sp1"),
            vec!["cairn-papr-embed-r1".to_string()]
        );
        assert_eq!(
            engine_names_on(&spread, "bbs"),
            vec!["cairn-papr-embed-r2".to_string()]
        );
        assert!(engine_names_on(&spread, "fedora").is_empty());
    }

    fn sparks() -> Vec<MachineAt> {
        vec![
            MachineAt {
                name: "bginf-sp1".into(),
                address: Some("10.20.20.40".into()),
                listen: Some("10.20.20.40".into()),
                link: Some("10.0.1.1".into()),
            },
            MachineAt {
                name: "bginf-sp2".into(),
                address: Some("10.20.20.41".into()),
                listen: Some("10.20.20.41".into()),
                link: Some("10.0.1.2".into()),
            },
        ]
    }

    pub(crate) fn dspark() -> InferenceProfile {
        let rank = |pairs: &[(&str, &str)]| {
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect::<BTreeMap<_, _>>()
        };
        InferenceProfile {
            decide_wire: None,
            decide_measured_by: None,
            decide_supports_segments: None,
            decide_supports_images: None,
            decide_supports_post_context_adapters: None,
            id: "deepseek-v4-flash-vision-exp-dspark-x2".into(),
            source: RecordSource::Cairn,
            model: ModelRef {
                name: "deepseek-ai/DeepSeek-V4-Flash-Vision-Exp".into(),
                weights: vec![weight(
                    "deepseek-ai/DeepSeek-V4-Flash-Vision-Exp",
                    "model-00001-of-00049.safetensors",
                )],
                config_files: vec![
                    ConfigFile {
                        repo: "deepseek-ai/DeepSeek-V4-Flash-Vision-Exp".into(),
                        revision: "6821d6ad3681a4b137b066b76094fa82ebd0a380".into(),
                        path: "config.json".into(),
                        sha256: None,
                        git_blob: Some("8b4b87fc69023e7a224eb6563753aaf3223d8b98".into()),
                        size: Some(727),
                    },
                    ConfigFile {
                        repo: "deepseek-ai/DeepSeek-V4-Flash-Vision-Exp".into(),
                        revision: "6821d6ad3681a4b137b066b76094fa82ebd0a380".into(),
                        path: "tokenizer.json".into(),
                        sha256: Some(SHA.into()),
                        git_blob: None,
                        size: Some(11_422_947),
                    },
                ],
            },
            served_name: "deepseek-ai/DeepSeek-V4-Flash-Vision-Exp".into(),
            upstream_id: None,
            verbs: None,
            modalities: None,
            quantization: Some("fp8".into()),
            origin: ProfileOrigin::Authored,
            engine: Engine::Container(Container {
                image: format!("ghcr.io/anemll/dspark-vllm-gx10@sha256:{SHA}"),
                server: Server::Vllm,
                entrypoint: Some(vec![]),
                args: vec![
                    "bash".into(),
                    "-c".into(),
                    "/opt/patches/apply.sh && exec vllm serve {model} --revision {revision} --served-model-name {servedName} --port {port} --tensor-parallel-size 2 --nnodes {machines} --node-rank {rank} --master-addr {head.link} --speculative-config '{\"method\":\"dspark\",\"num_speculative_tokens\":5}'".into(),
                ],
                env: rank(&[("NCCL_CUMEM_ENABLE", "0"), ("VLLM_HOST_IP", "{self.link}")]),
                mounts: vec![
                    Mount {
                        from: MountSource::Source {
                            path: "./patches".into(),
                        },
                        to: "/opt/patches".into(),
                        read_only: true,
                    },
                    Mount {
                        from: MountSource::HfCache,
                        to: "/root/.cache/huggingface".into(),
                        read_only: false,
                    },
                ],
                host: HostOptions {
                    ipc_host: true,
                    network_host: true,
                    shm_size: Some("64gb".into()),
                    gpus: true,
                    devices: vec![],
                    ulimits: BTreeMap::from([("memlock".to_string(), "-1:-1".to_string())]),
                },
                files: Some(SourcePin {
                    url: "https://github.com/MiaAI-Lab/DeepSeek-v4-Flash-DSpark-2x-DGX-Spark".into(),
                    commit: "f3d76450f3d76450f3d76450f3d76450f3d76450".into(),
                }),
                ranks: vec![rank(&[]), rank(&[("HEADLESS", "1")])],
            }),
            requirements: Requirements {
                machines: 2,
                accelerator: Some(Accelerator {
                    family: AcceleratorFamily::Nvidia,
                    runtime: AcceleratorRuntime::Cuda,
                }),
                interconnect: None,
                memory: None,
            },
            notes: None,
        }
    }

    fn embedder() -> InferenceProfile {
        let mut profile = dspark();
        profile.id = "qwen3-embedding-4b-q8_0-llamacpp-x1".into();
        profile.model = ModelRef {
            name: "Qwen/Qwen3-Embedding-4B".into(),
            weights: vec![weight(
                "Qwen/Qwen3-Embedding-4B-GGUF",
                "Qwen3-Embedding-4B-Q8_0.gguf",
            )],
            config_files: vec![],
        };
        profile.served_name = "Qwen/Qwen3-Embedding-4B".into();
        profile.requirements.machines = 1;
        profile.requirements.accelerator = Some(Accelerator {
            family: AcceleratorFamily::Amd,
            runtime: AcceleratorRuntime::Vulkan,
        });
        profile.engine = Engine::Container(Container {
            image: format!("ghcr.io/ggml-org/llama.cpp@sha256:{SHA}"),
            server: Server::LlamaCpp,
            entrypoint: None,
            args: vec![
                "-m".into(),
                "{weights}".into(),
                "--alias".into(),
                "{servedName}".into(),
                "--host".into(),
                "0.0.0.0".into(),
                "--port".into(),
                "{port}".into(),
                "--embeddings".into(),
                "--pooling".into(),
                "last".into(),
            ],
            env: BTreeMap::new(),
            mounts: vec![Mount {
                from: MountSource::HfCache,
                to: "/models".into(),
                read_only: true,
            }],
            host: HostOptions {
                gpus: true,
                network_host: true,
                ..HostOptions::default()
            },
            files: None,
            ranks: vec![],
        });
        profile
    }

    /// Compare against a stored rendering; `CAIRN_UPDATE_SNAPSHOTS=1`
    /// rewrites it.
    fn snapshot(name: &str, actual: &str) {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/render")
            .join(name);
        if std::env::var_os("CAIRN_UPDATE_SNAPSHOTS").is_some() {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, actual).unwrap();
            return;
        }
        let expected = std::fs::read_to_string(&path).unwrap_or_else(|_| {
            panic!(
                "no snapshot at {}; run with CAIRN_UPDATE_SNAPSHOTS=1",
                path.display()
            )
        });
        assert_eq!(actual, expected, "rendering of {name} changed");
    }

    #[test]
    fn the_dspark_gang_renders_peers_first_and_the_head_last() {
        let profile = dspark();
        let rendered = render(
            &profile,
            &deployment("dsv4f", &["bginf-sp1", "bginf-sp2"], 8888),
            &sparks(),
        )
        .unwrap();
        snapshot("dspark-start.sh", &rendered.start);
        snapshot("dspark-stop.sh", rendered.stop.as_ref().unwrap());
        assert_eq!(rendered.cleanup, rendered.stop);

        let start = &rendered.start;
        let peer = start.find("# rank 1 on bginf-sp2").unwrap();
        let head = start.find("# rank 0 on bginf-sp1").unwrap();
        assert!(peer < head, "the peer starts before the head");
        assert!(start.contains("ssh -o BatchMode=yes '10.20.20.41' 'bash -ls' <<'CAIRN_RANK_1'"));
        assert!(
            start.contains("'VLLM_HOST_IP=10.0.1.2'"),
            "the peer's own link"
        );
        assert!(
            start.contains("'VLLM_HOST_IP=10.0.1.1'"),
            "the head's own link"
        );
        assert!(start.contains("'HEADLESS=1'"));
        assert!(start.contains("--node-rank 1 --master-addr 10.0.1.1"));
        assert!(start.contains("--restart no"));
        assert!(!start.contains("unless-stopped"));
        let stop = rendered.stop.unwrap();
        assert!(stop.contains("'cairn-dsv4f-r0'") && stop.contains("cairn-dsv4f-r1"));
    }

    #[test]
    fn hostile_weight_locations_are_refused_by_inventory_and_render() {
        use crate::inventory::{Inventory, ValidationError, YamlError};

        for (field, value) in [
            ("repo", "../model"),
            ("repo", "owner/../model"),
            ("repo", "/owner/model"),
            ("repo", "owner\\model"),
            ("revision", ".."),
            ("revision", "refs/pr/1"),
            ("path", "../../../../../../tmp/cairn-hostile.gguf"),
            ("path", "model%2f..%2fother.gguf"),
            ("path", "model.gguf?download=1"),
            ("path", "model.gguf#fragment"),
            ("path", "C:/tmp/model.gguf"),
            ("path", "/tmp/cairn-hostile.gguf"),
            ("path", "C:\\tmp\\model.gguf"),
            ("path", "model\u{0000}.gguf"),
        ] {
            let mut profile = embedder();
            let weight = &mut profile.model.weights[0];
            match field {
                "repo" => weight.repo = value.into(),
                "revision" => weight.revision = value.into(),
                "path" => weight.path = value.into(),
                _ => unreachable!(),
            }
            let mut inventory = Inventory::default();
            inventory.insert_model(crate::model::Model::named(&profile.model.name));
            inventory
                .profiles
                .insert(profile.id.clone(), profile.clone());
            let errors = inventory
                .validate()
                .expect_err("unsafe inventory must be refused");
            assert!(
                errors.iter().any(|error| matches!(
                    error, ValidationError::BadWeightFile { index: 0, problem, .. }
                        if problem.contains(field)
                )),
                "{field}={value:?}: {errors:?}"
            );
            assert!(matches!(
                Inventory::from_yaml(&inventory.to_yaml()),
                Err(YamlError::Invalid(errors)) if errors.iter().any(|error|
                    matches!(error, ValidationError::BadWeightFile { .. }))
            ));
            let rendered = render(
                &profile,
                &deployment("embed", &["fedora"], 8090),
                &[MachineAt {
                    name: "fedora".into(),
                    address: None,
                    listen: Some("10.20.20.43".into()),
                    link: None,
                }],
            );
            assert!(
                rendered.is_err(),
                "no script may be produced for {field}={value:?}"
            );
            assert!(rendered.unwrap_err().0.contains(field));
        }
    }

    #[test]
    fn real_weight_names_and_nested_gguf_shards_validate_and_render() {
        for (repo, revision, path) in [
            (
                "Qwen/Qwen3-Embedding-4B",
                "5cf2132abc99cad020ac570b19d031efec650f2b",
                "model-00001-of-00002.safetensors",
            ),
            (
                "unsloth/DeepSeek-R1-GGUF",
                "main",
                "DeepSeek-R1-Q4_K_M/DeepSeek-R1-Q4_K_M-00001-of-00009.gguf",
            ),
            ("owner_1/Model.v2", "v1.2-rc_1", "nested/model..v2.gguf"),
        ] {
            let mut profile = embedder();
            let weight = &mut profile.model.weights[0];
            weight.repo = repo.into();
            weight.revision = revision.into();
            weight.path = path.into();
            let mut inventory = crate::inventory::Inventory::default();
            inventory.insert_model(crate::model::Model::named(&profile.model.name));
            inventory.insert_profile(profile.clone());
            assert_eq!(inventory.validate(), Ok(()));
            assert!(crate::inventory::Inventory::from_yaml(&inventory.to_yaml()).is_ok());
            let rendered = render(
                &profile,
                &deployment("embed", &["fedora"], 8090),
                &[MachineAt {
                    name: "fedora".into(),
                    address: None,
                    listen: Some("10.20.20.43".into()),
                    link: None,
                }],
            )
            .unwrap();
            assert!(rendered.start.contains(&format!(
                "https://huggingface.co/{repo}/resolve/{revision}/{path}"
            )));
            assert!(rendered
                .start
                .contains(&cached_weight_path("/models", &profile.model.weights[0])));
        }
    }

    #[test]
    fn a_single_machine_llama_cpp_fetches_and_verifies_its_gguf() {
        let profile = embedder();
        let rendered = render(
            &profile,
            &deployment("embed", &["fedora"], 8090),
            &[MachineAt {
                name: "fedora".into(),
                address: Some("10.20.20.43".into()),
                listen: Some("10.20.20.43".into()),
                link: None,
            }],
        )
        .unwrap();
        let start = &rendered.start;
        assert!(!start.contains("ssh "));
        assert!(start.contains("sha256sum -c"));
        assert!(start.contains("'/models/hub/models--Qwen--Qwen3-Embedding-4B-GGUF/snapshots/6821d6ad3681a4b137b066b76094fa82ebd0a380/Qwen3-Embedding-4B-Q8_0.gguf'"));
        // The embedder names 0.0.0.0, as every profile written before
        // `{host}` does: it listens on the machine's address all the same.
        assert!(
            start.contains("--network host")
                && start.contains("'--host' '10.20.20.43' '--port' '8090'")
                && start.contains("'http://10.20.20.43:8090/v1/models'"),
            "it listens, and is polled, on its machine's address: {start}"
        );
        assert!(!start.contains(EVERY_INTERFACE) && !start.contains("127.0.0.1"));
    }

    #[test]
    fn a_server_never_listens_on_every_interface() {
        assert_eq!(
            listen_where("--host 0.0.0.0 --bind=0.0.0.0:80 '0.0.0.0'", "{host}"),
            "--host {host} --bind={host}:80 '{host}'"
        );
        assert_eq!(
            listen_where("10.0.0.0.1 0.0.0.01 1.0.0.0.0", "x"),
            "10.0.0.0.1 0.0.0.01 1.0.0.0.0",
            "only the whole address"
        );

        // A container on the bridge network cannot bind the machine's
        // address, and a port published from it listens everywhere.
        let mut bridged = embedder();
        let Engine::Container(container) = &mut bridged.engine else {
            unreachable!()
        };
        container.host.network_host = false;
        let why = render(&bridged, &deployment("embed", &["fedora"], 8090), &fedora())
            .unwrap_err()
            .0;
        assert!(why.contains("bridge network"), "{why}");

        // A machine with no address of its own renders no server.
        let mut unknown = fedora();
        unknown[0].listen = None;
        let why = render(
            &embedder(),
            &deployment("embed", &["fedora"], 8090),
            &unknown,
        )
        .unwrap_err()
        .0;
        assert!(
            why.contains("no address for its server to listen on"),
            "{why}"
        );

        // An operator's command start listens on its head's address too.
        let mut command = embedder();
        command.engine = Engine::Command {
            start: "podman run --network host x --host 0.0.0.0 --port 8090".into(),
            stop: None,
            description: None,
        };
        let rendered = render(&command, &deployment("embed", &["fedora"], 8090), &fedora());
        assert_eq!(
            rendered.unwrap().start,
            "podman run --network host x --host 10.20.20.43 --port 8090"
        );
        render(&command, &deployment("embed", &["fedora"], 8090), &unknown).unwrap_err();
    }

    /// Every `-v` a script's container runs pass, as `(host side, container
    /// side)`.
    fn volumes(script: &str) -> Vec<(String, String)> {
        script
            .lines()
            .filter(|line| line.contains("\"$rt\" run "))
            .flat_map(|line| {
                let words: Vec<&str> = line.split(' ').collect();
                words
                    .windows(2)
                    .filter(|pair| pair[0] == "-v")
                    .map(|pair| {
                        let (host, container) = pair[1].split_once(":'").unwrap();
                        (
                            host.to_string(),
                            container.trim_end_matches('\'').to_string(),
                        )
                    })
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    fn fedora() -> Vec<MachineAt> {
        vec![MachineAt {
            name: "fedora".into(),
            address: None,
            listen: Some("10.20.20.43".into()),
            link: None,
        }]
    }

    #[test]
    fn a_container_reaches_only_its_pinned_repositories_read_only() {
        let gang = render(
            &dspark(),
            &deployment("d", &["bginf-sp1", "bginf-sp2"], 8888),
            &sparks(),
        )
        .unwrap()
        .start;
        let embed = render(
            &embedder(),
            &deployment("embed", &["fedora"], 8090),
            &fedora(),
        )
        .unwrap()
        .start;
        for (script, repo, to) in [
            (
                &gang,
                "deepseek-ai--DeepSeek-V4-Flash-Vision-Exp",
                "/root/.cache/huggingface",
            ),
            (&embed, "Qwen--Qwen3-Embedding-4B-GGUF", "/models"),
        ] {
            let cache: Vec<(String, String)> = volumes(script)
                .into_iter()
                .filter(|(host, _)| host.starts_with("\"$hf\""))
                .collect();
            assert!(!cache.is_empty(), "{script}");
            for (host, container) in &cache {
                assert_eq!(host, &format!("\"$hf\"/'hub/models--{repo}'"), "{script}");
                assert_eq!(container, &format!("{to}/hub/models--{repo}:ro"));
            }
            assert!(
                !script.contains("-v \"$hf\":"),
                "the cache itself, and its token, is never mounted"
            );
            assert!(
                script.contains("'HF_HUB_OFFLINE=1' "),
                "the server fetches nothing into a read-only mount"
            );
        }
        assert!(
            gang.contains("cairn_fetch 1 'deepseek-ai/DeepSeek-V4-Flash-Vision-Exp@6821d6ad3681a4b137b066b76094fa82ebd0a380/config.json' 727 'https://huggingface.co/deepseek-ai/DeepSeek-V4-Flash-Vision-Exp/resolve/6821d6ad3681a4b137b066b76094fa82ebd0a380/config.json'"),
            "vLLM's config files are fetched before it starts, on every rank"
        );
        assert!(gang.contains("cairn_fetch 0 'deepseek-ai/DeepSeek-V4-Flash-Vision-Exp@6821d6ad3681a4b137b066b76094fa82ebd0a380/config.json'"));
        assert!(gang.contains(" blob '8b4b87fc69023e7a224eb6563753aaf3223d8b98'\n"));
        assert!(
            gang.contains("1073741824 'https://huggingface.co/deepseek-ai/DeepSeek-V4-Flash-Vision-Exp/resolve/6821d6ad3681a4b137b066b76094fa82ebd0a380/model-00001-of-00049.safetensors'"),
            "and so are its weights, with their pinned size"
        );
    }

    #[test]
    fn a_projector_from_another_repository_is_mounted_beside_the_weights() {
        let mut profile = embedder();
        profile.model.weights.push(weight(
            "ggml-org/Qwen3-Embedding-4B-mmproj",
            "mmproj-f16.gguf",
        ));
        let start = render(&profile, &deployment("embed", &["fedora"], 8090), &fedora())
            .unwrap()
            .start;
        let containers: Vec<String> = volumes(&start).into_iter().map(|(_, to)| to).collect();
        assert_eq!(
            containers,
            vec![
                "/models/hub/models--Qwen--Qwen3-Embedding-4B-GGUF:ro",
                "/models/hub/models--ggml-org--Qwen3-Embedding-4B-mmproj:ro",
            ]
        );
        assert!(
            start.contains("mkdir -p \"$hf\"/'hub/models--ggml-org--Qwen3-Embedding-4B-mmproj'")
        );
    }

    #[test]
    fn vllm_without_its_config_files_is_refused() {
        let mut profile = dspark();
        profile.model.config_files.clear();
        render(
            &profile,
            &deployment("d", &["bginf-sp1", "bginf-sp2"], 8888),
            &sparks(),
        )
        .unwrap_err();

        profile = dspark();
        profile.model.config_files[0].git_blob = Some("not-a-sha".into());
        render(
            &profile,
            &deployment("d", &["bginf-sp1", "bginf-sp2"], 8888),
            &sparks(),
        )
        .unwrap_err();
    }

    #[test]
    fn docker_and_podman_get_their_own_gpu_flags() {
        let rendered = render(
            &dspark(),
            &deployment("d", &["bginf-sp1", "bginf-sp2"], 8888),
            &sparks(),
        )
        .unwrap();
        assert!(rendered.start.contains(
            "if [ \"$rt\" = docker ]; then gpu=(--gpus all); else gpu=(--device nvidia.com/gpu=all); fi"
        ));
        assert!(rendered.start.contains("--security-opt label=disable"));
    }

    #[test]
    fn an_env_reading_a_secret_nothing_fills_is_refused_not_passed_as_a_credential() {
        let fedora = [MachineAt {
            name: "fedora".into(),
            address: None,
            listen: Some("10.20.20.43".into()),
            link: None,
        }];
        let mut profile = embedder();
        if let Engine::Container(container) = &mut profile.engine {
            container
                .env
                .insert("HF_TOKEN".into(), "${HF_TOKEN}".into());
        }
        let refusal = render(&profile, &deployment("embed", &["fedora"], 8090), &fedora)
            .unwrap_err()
            .0;
        assert!(
            refusal.contains("env HF_TOKEN reads ${HF_TOKEN}"),
            "{refusal}"
        );

        let mut gang = dspark();
        if let Engine::Container(container) = &mut gang.engine {
            container.ranks[1].insert("PEER_TOKEN".into(), "$PEER_TOKEN".into());
        }
        let refusal = render(
            &gang,
            &deployment("d", &["bginf-sp1", "bginf-sp2"], 8888),
            &sparks(),
        )
        .unwrap_err()
        .0;
        assert!(
            refusal.contains("rank 1 env PEER_TOKEN reads ${PEER_TOKEN}"),
            "{refusal}"
        );

        // Escaped and non-secret dollar text still renders, as written.
        let mut literal = embedder();
        if let Engine::Container(container) = &mut literal.engine {
            container
                .env
                .insert("BANNER".into(), "$${HF_TOKEN} costs $5".into());
            container.env.insert("HF_HOME".into(), "${HF_HOME}".into());
        }
        let start = render(&literal, &deployment("embed", &["fedora"], 8090), &fedora)
            .unwrap()
            .start;
        assert!(start.contains("'BANNER=$${HF_TOKEN} costs $5'"), "{start}");
    }

    #[test]
    fn hostile_values_stay_quoted_and_newlines_are_refused() {
        let mut profile = embedder();
        profile.served_name = "x'; rm -rf / #".into();
        let rendered = render(
            &profile,
            &deployment("embed", &["fedora"], 8090),
            &[MachineAt {
                name: "fedora".into(),
                address: None,
                listen: Some("10.20.20.43".into()),
                link: None,
            }],
        )
        .unwrap();
        assert!(rendered.start.contains(r#"'x'\''; rm -rf / #'"#));

        let mut gang = dspark();
        gang.served_name = "x\nCAIRN_RANK_1\ny".into();
        let start = render(
            &gang,
            &deployment("d", &["bginf-sp1", "bginf-sp2"], 8888),
            &sparks(),
        )
        .unwrap()
        .start;
        assert!(
            start.contains("<<'CAIRN_RANK_1_'\n"),
            "the delimiter grew past the value's line"
        );
        assert!(start.contains("\nCAIRN_RANK_1_\n"));

        let mut pathy = embedder();
        if let Engine::Container(container) = &mut pathy.engine {
            container.mounts[0].to = "/models\nrm -rf /".into();
        }
        render(
            &pathy,
            &deployment("embed", &["fedora"], 8090),
            &[MachineAt {
                name: "fedora".into(),
                address: None,
                listen: Some("10.20.20.43".into()),
                link: None,
            }],
        )
        .unwrap_err();
    }

    #[test]
    fn an_unfillable_placeholder_or_an_unreachable_peer_is_refused() {
        let mut machines = sparks();
        machines[1].link = None;
        render(
            &dspark(),
            &deployment("d", &["bginf-sp1", "bginf-sp2"], 8888),
            &machines,
        )
        .unwrap_err();
        machines[1].address = None;
        render(
            &dspark(),
            &deployment("d", &["bginf-sp1", "bginf-sp2"], 8888),
            &machines,
        )
        .unwrap_err();
    }

    fn apple_metal() -> Option<Accelerator> {
        Some(Accelerator {
            family: AcceleratorFamily::Apple,
            runtime: AcceleratorRuntime::Metal,
        })
    }

    /// The embedder on a Mac: llama.cpp's own macOS build, run natively.
    fn metal_embedder() -> InferenceProfile {
        let mut profile = embedder();
        profile.id = "qwen3-embedding-4b-q8_0-llamacpp-metal-x1".into();
        profile.requirements.accelerator = apple_metal();
        profile.engine = Engine::Native(Native {
            server: Server::LlamaCpp,
            artifact: Artifact {
                url: "https://github.com/ggml-org/llama.cpp/releases/download/b12283/llama-b12283-bin-macos-arm64.tar.gz".into(),
                version: "b12283".into(),
                sha256: SHA.into(),
                packaging: Packaging::Archive,
            },
            program: "llama-b12283/llama-server".into(),
            args: [
                "-m",
                "{weights}",
                "--alias",
                "{servedName}",
                "--host",
                "0.0.0.0",
                "--port",
                "{port}",
                "--embeddings",
                "--pooling",
                "last",
            ]
            .map(String::from)
            .to_vec(),
            env: BTreeMap::new(),
            context: None,
            disk_cache_bytes: None,
        });
        profile
    }

    /// Qwen3.6 from mlx-community's 4-bit quantization, served by MLX.
    fn mlx_chat() -> InferenceProfile {
        let mut profile = metal_embedder();
        profile.id = "qwen3.6-35b-a3b-4bit-mlxlm-metal-x1".into();
        let repo = "mlx-community/Qwen3.6-35B-A3B-4bit";
        profile.model = ModelRef {
            name: "Qwen/Qwen3.6-35B-A3B".into(),
            weights: vec![
                weight(repo, "model-00001-of-00004.safetensors"),
                weight(repo, "model-00002-of-00004.safetensors"),
            ],
            config_files: vec![ConfigFile {
                repo: repo.into(),
                revision: "6821d6ad3681a4b137b066b76094fa82ebd0a380".into(),
                path: "config.json".into(),
                sha256: None,
                git_blob: Some("8b4b87fc69023e7a224eb6563753aaf3223d8b98".into()),
                size: Some(23_591),
            }],
        };
        profile.served_name = "Qwen/Qwen3.6-35B-A3B".into();
        profile.engine = Engine::Native(Native {
            server: Server::MlxLm,
            artifact: Artifact {
                url: "https://files.pythonhosted.org/packages/d1/4f/000eefdeb41388782b47e7f39904cf2d9e7e49a60df5e172097c358dba8e/mlx_lm-0.32.2-py3-none-any.whl".into(),
                version: "0.32.2".into(),
                sha256: SHA.into(),
                packaging: Packaging::Wheel {
                    python: "3.12".into(),
                    resolved_before: "2026-10-17T00:00:00Z".into(),
                },
            },
            program: MLX_PROGRAM.into(),
            args: ["--model", "{snapshot}", "--host", "{host}", "--port", "{port}"]
                .map(String::from)
                .to_vec(),
            env: BTreeMap::new(),
            context: None,
            disk_cache_bytes: None,
        });
        profile
    }

    fn studio() -> Vec<MachineAt> {
        vec![MachineAt {
            name: "studio".into(),
            address: Some("10.20.20.60".into()),
            listen: Some("10.20.20.60".into()),
            link: None,
        }]
    }

    /// `bash -n` of each script: it parses as the shell that runs it will.
    #[cfg(unix)]
    fn parses(scripts: &[&str]) {
        for script in scripts {
            let output = std::process::Command::new("bash")
                .arg("-n")
                .arg("-c")
                .arg(script)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}\n{script}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }

    #[test]
    fn a_native_llama_cpp_fetches_its_build_and_runs_detached_under_its_name() {
        let rendered = render(
            &metal_embedder(),
            &deployment("embed", &["studio"], 8090),
            &studio(),
        )
        .unwrap();
        let (start, stop) = (&rendered.start, rendered.stop.as_deref().unwrap());
        assert_eq!(rendered.cleanup.as_deref(), Some(stop));
        #[cfg(unix)]
        parses(&[start, stop]);

        assert!(
            !start.contains("$rt") && !start.contains("ssh "),
            "no container runtime and no peers"
        );
        assert!(start.contains("art=\"${CAIRN_INFERENCE_DIR:-$HOME/.cairn/inference}/artifacts\"/'a83948492cf13df455170fb42885f5ef4db54fefe0feff0f841ecbff464ac9d8'"));
        assert!(start.contains("run=\"${CAIRN_INFERENCE_DIR:-$HOME/.cairn/inference}/run\""));
        assert!(start.contains("| sha256sum -c --quiet -"));
        assert!(
            start.contains("cairn_fetch 0 'Qwen/Qwen3-Embedding-4B-GGUF@6821d6ad3681a4b137b066b76094fa82ebd0a380/Qwen3-Embedding-4B-Q8_0.gguf' 1073741824 'https://huggingface.co/Qwen/Qwen3-Embedding-4B-GGUF/resolve/6821d6ad3681a4b137b066b76094fa82ebd0a380/Qwen3-Embedding-4B-Q8_0.gguf'"),
            "the weights are fetched and verified as a container's are"
        );
        assert!(start.contains("cairn_begin 0 runtime\nif [ ! -f \"$art/.complete\" ]; then"));
        assert!(
            start.find("cairn_event engineStart 0\nnohup env").unwrap()
                > start.find("stop_server\n").unwrap(),
            "the engine's load is timed from its launch"
        );
        assert!(
            start.contains("\"$art\"/'llama-b12283/llama-server' '-m' \"$hf\"'/hub/models--Qwen--Qwen3-Embedding-4B-GGUF/snapshots/6821d6ad3681a4b137b066b76094fa82ebd0a380/Qwen3-Embedding-4B-Q8_0.gguf' '--alias' 'Qwen/Qwen3-Embedding-4B'"),
            "{start}"
        );
        assert!(start.contains("'HF_HOME='\"$hf\" 'HF_HUB_OFFLINE=1'"));
        assert!(
            start.contains("nohup env -i 'HOME='\"$HOME\" 'PATH=/usr/bin:/bin:/usr/sbin:/sbin' 'TMPDIR='\"${TMPDIR:-/tmp}\" 'LLAMA_API_KEY='\"$CAIRN_INFERENCE_API_KEY\" 'HF_HOME='"),
            "the server inherits nothing of the executor's environment, its token included"
        );
        assert!(start.contains("name='cairn-embed-r0'"));
        assert!(start.contains(
            "printf '%s\\n%s\\n%s\\n' \"$pid\" \"$(launched_at \"$pid\")\" \"$art\" >\"$run/$name.pid\""
        ));
        assert!(
            start.contains("--max-time 5 -H @<(printf 'Authorization: Bearer %s\\n' \"$CAIRN_INFERENCE_API_KEY\") 'http://10.20.20.60:8090/v1/models'")
        );
        assert!(
            start.find("stop_server\n").unwrap() < start.find("nohup env").unwrap(),
            "a server left under the name is stopped first"
        );
        assert!(stop.contains("kill -TERM \"$pid\"") && stop.contains("*\"$art\"*)"));
        assert!(
            !stop.contains("KILL"),
            "a server holding a wired model is never killed"
        );
        assert!(stop.contains("stop_server || exit 1\n"));
        assert!(
            !start.contains("[@]"),
            "no arrays: macOS's bash 3.2 refuses an empty one under set -u"
        );
    }

    #[test]
    fn an_mlx_server_is_installed_by_uv_and_starts_loaded_under_its_served_name() {
        let rendered = render(
            &mlx_chat(),
            &deployment("chat", &["studio"], 8080),
            &studio(),
        )
        .unwrap();
        let start = &rendered.start;
        #[cfg(unix)]
        parses(&[start, rendered.stop.as_deref().unwrap()]);
        assert!(start.contains("pip install -q --exclude-newer '2026-10-17T00:00:00Z' \"$art\"/'mlx_lm-0.32.2-py3-none-any.whl'"));
        assert!(start.contains("\"$art/env/bin/python\" -c 'import sys"));
        assert!(start.contains("provider.load_default()"));
        assert!(
            start.contains("server.main()\n' 'Qwen/Qwen3.6-35B-A3B' '--model' \"$hf\"'/hub/models--mlx-community--Qwen3.6-35B-A3B-4bit/snapshots/6821d6ad3681a4b137b066b76094fa82ebd0a380' '--host'"),
            "{start}"
        );
    }

    /// DeepSeek V4.1 Flash from mlx-community's oQ2e build, served by oMLX.
    fn omlx_chat() -> InferenceProfile {
        let mut profile = mlx_chat();
        profile.id = "deepseek-v4.1-flash-1017-oq2e-mtp-omlx-metal-x1".into();
        let repo = "mlx-community/DeepSeek-V4.1-Flash-1017-oQ2e-mtp";
        profile.model.name = "deepseek-ai/DeepSeek-V4.1-Flash-1017".into();
        profile.model.weights = vec![weight(repo, "model-00001-of-00002.safetensors")];
        profile.model.config_files[0].repo = repo.into();
        profile.served_name = "DeepSeek-V4.1-Flash-1017".into();
        profile.engine = Engine::Native(Native {
            server: Server::Omlx,
            artifact: Artifact {
                url: "https://github.com/jundot/omlx/releases/download/v0.8.4/omlx-0.8.4-cp312-cp312-macosx_15_0_universal2.whl".into(),
                version: "0.8.4".into(),
                sha256: SHA.into(),
                packaging: Packaging::Wheel {
                    python: "3.12".into(),
                    resolved_before: "2026-11-23T00:00:00Z".into(),
                },
            },
            program: OMLX_PROGRAM.into(),
            args: ["serve", "--host", "{host}", "--port", "{port}", "--headless"]
                .map(String::from)
                .to_vec(),
            env: BTreeMap::new(),
            context: None,
            disk_cache_bytes: None,
        });
        profile
    }

    fn omlx_deployment() -> Deployment {
        let mut deployment = deployment("chat", &["studio"], 8000);
        deployment.health_path = "/health".into();
        deployment
    }

    #[test]
    fn an_omlx_server_serves_its_pinned_snapshot_by_its_served_name_and_is_healthy_once_loaded() {
        let rendered = render(&omlx_chat(), &omlx_deployment(), &studio()).unwrap();
        let start = &rendered.start;
        #[cfg(unix)]
        parses(&[start, rendered.stop.as_deref().unwrap()]);
        assert!(start.contains("curl -fsSL --retry 3 -o \"$art\"/'omlx-0.8.4-cp312-cp312-macosx_15_0_universal2.whl' 'https://github.com/jundot/omlx/releases/download/v0.8.4/omlx-0.8.4-cp312-cp312-macosx_15_0_universal2.whl'"));
        assert!(start.contains("\"$uv\" venv -q --python '3.12' \"$art/env\""));
        assert!(
            start.contains("ln -s \"$hf\"'/hub/models--mlx-community--DeepSeek-V4.1-Flash-1017-oQ2e-mtp/snapshots/6821d6ad3681a4b137b066b76094fa82ebd0a380' \"$models\"/'DeepSeek-V4.1-Flash-1017'"),
            "the served name is the model folder oMLX serves: {start}"
        );
        assert!(
            start.contains(r#"'{"version":3,"models":{"DeepSeek-V4.1-Flash-1017":{"is_pinned":true,"is_default":true}}}' >"$base/model_settings.json""#),
            "the model is pinned, so oMLX loads it before /health answers: {start}"
        );
        assert!(
            start.contains("\"$art/env/bin\"/'omlx' 'serve' '--host' '10.20.20.60' '--port' '8000' '--headless' '--model-dir' \"$models\" '--base-path' \"$base\" '--paged-ssd-cache-max-size' '8589934592' '--no-hf-cache' >\"$run/$name.log\""),
            "{start}"
        );
        assert!(
            start.contains(
                "if health=\"$(curl -fsS --max-time 5 -H @<(printf 'Authorization: Bearer %s\\n' \"$CAIRN_INFERENCE_API_KEY\") 'http://10.20.20.60:8000/health')\" && curl -fsS --max-time 5 -H @<(printf 'Authorization: Bearer %s\\n' \"$CAIRN_INFERENCE_API_KEY\") 'http://10.20.20.60:8000/v1/models/status' | grep -Eq '\"id\": *\"DeepSeek-V4\\.1-Flash-1017\"'; then"
            ),
            "the answer is this deployment's own server, asked with its key: {start}"
        );
        assert!(
            start.find("if ! kill -0 \"$pid\"").unwrap() < start.find("if health=").unwrap(),
            "a server that lost its port exits; it is caught before another's answer is read: {start}"
        );
        assert!(
            start.contains("grep -Eq '\"loaded_count\": *[1-9]'"),
            "a health answer with nothing loaded is a failed load"
        );
        assert!(start.find("ln -s").unwrap() < start.find("nohup env").unwrap());
        // The server is exec'd, never wrapped, so `$!` is the engine itself,
        // and its start time is recorded beside it: the executor attributes
        // memory to the process this pid file names.
        assert!(
            start.contains("'--no-hf-cache' >\"$run/$name.log\" 2>&1 </dev/null &\npid=$!\nprintf '%s\\n%s\\n%s\\n' \"$pid\" \"$(launched_at \"$pid\")\" \"$art\" >\"$run/$name.pid\""),
            "{start}"
        );
        assert!(start.contains("nohup env -i "), "nohup and env both exec");
        assert!(start.contains(
            "launched_at() { LC_ALL=C ps -p \"$1\" -o lstart= 2>/dev/null | tr -s ' ' || true; }"
        ));
    }

    /// oMLX 0.8.4 takes no context flag (`omlx serve`'s parser has none).
    /// Its per-model `max_context_window` in the model settings (settings
    /// `version` 3, `omlx/model_settings.py`) is the context: oMLX rejects a
    /// longer prompt with a 400 (`omlx/server.py`, `validate_context_length`)
    /// and reports it as `/v1/models` `max_model_len`.
    #[test]
    fn an_omlx_context_is_its_models_max_context_window() {
        let mut profile = omlx_chat();
        let Engine::Native(native) = &mut profile.engine else {
            unreachable!()
        };
        native.context = Some(131_072);
        let start = render(&profile, &omlx_deployment(), &studio())
            .unwrap()
            .start;
        assert!(
            start.contains(r#"'{"version":3,"models":{"DeepSeek-V4.1-Flash-1017":{"is_pinned":true,"is_default":true,"max_context_window":131072}}}' >"$base/model_settings.json""#),
            "{start}"
        );
        assert!(!start.contains("131072'"), "no flag carries it: {start}");
    }

    /// oMLX's SSD prefix cache defaults to `auto`, half the free disk
    /// (`omlx/settings.py` `CacheSettings.ssd_cache_max_size`), and holds
    /// the GDN sidecars on the same budget (`omlx/cache/paged_ssd_cache.py`
    /// `_tracked_ssd_size`). Every rendered start bounds it, by the
    /// profile's `diskCacheBytes` or the default, and no profile can put
    /// `auto` or another bound back.
    #[test]
    fn an_omlx_ssd_cache_is_always_a_finite_bound() {
        let bound = |start: &str| -> u64 {
            let flag = "'--paged-ssd-cache-max-size' '";
            assert_eq!(
                start.matches("--paged-ssd-cache-max-size").count(),
                1,
                "{start}"
            );
            let at = start.find(flag).unwrap() + flag.len();
            let bytes = &start[at..at + start[at..].find('\'').unwrap()];
            bytes.parse().unwrap()
        };
        let with = |set: &dyn Fn(&mut Native)| {
            let mut profile = omlx_chat();
            let Engine::Native(native) = &mut profile.engine else {
                unreachable!()
            };
            set(native);
            render(&profile, &omlx_deployment(), &studio()).map(|rendered| rendered.start)
        };
        assert_eq!(bound(&with(&|_| {}).unwrap()), OMLX_DISK_CACHE_BYTES);
        assert_eq!(
            bound(&with(&|native| native.disk_cache_bytes = Some(20 << 30)).unwrap()),
            20 << 30
        );
        for refused in [
            with(&|native| native.disk_cache_bytes = Some(0)),
            with(&|native| {
                native
                    .args
                    .extend(["--paged-ssd-cache-max-size".into(), "auto".into()])
            }),
            with(&|native| native.args.push("--paged-ssd-cache-max-size=auto".into())),
            with(&|native| {
                native
                    .args
                    .extend(["--paged-ssd-cache-dir".into(), "/tmp".into()])
            }),
            with(&|native| {
                native
                    .env
                    .insert("OMLX_SSD_CACHE_MAX_SIZE".into(), "auto".into());
            }),
            with(&|native| {
                native
                    .env
                    .insert("OMLX_SSD_CACHE_DIR".into(), "/tmp".into());
            }),
        ] {
            let refusal = refused.unwrap_err();
            assert!(refusal.0.contains("diskCacheBytes"), "{refusal:?}");
        }
        let mut mlx = mlx_chat();
        let Engine::Native(native) = &mut mlx.engine else {
            unreachable!()
        };
        native.disk_cache_bytes = Some(8 << 30);
        let refusal = render(&mlx, &deployment("chat", &["studio"], 8000), &studio()).unwrap_err();
        assert!(
            refusal
                .0
                .contains("only an omlx server takes diskCacheBytes"),
            "{refusal:?}"
        );
    }

    #[test]
    fn omlx_refuses_a_served_name_that_is_no_folder_and_a_health_check_before_load() {
        let mut owned = omlx_chat();
        owned.served_name = "deepseek-ai/DeepSeek-V4.1-Flash-1017".into();
        render(&owned, &omlx_deployment(), &studio()).unwrap_err();

        let early = deployment("chat", &["studio"], 8000);
        render(&omlx_chat(), &early, &studio()).unwrap_err();
        let mut inventory = crate::inventory::Inventory::default();
        inventory.insert_profile(omlx_chat());
        let mut placed = early.clone();
        placed.profile = omlx_chat().id;
        inventory.insert_deployment(placed);
        assert!(inventory.problems().iter().any(|problem| matches!(
            problem,
            ValidationError::HealthBeforeLoad {
                expected: "/health",
                ..
            }
        )));
    }

    /// The rendered stop against a real process: it sends the server start
    /// recorded TERM and returns only once that process has exited.
    #[cfg(unix)]
    #[test]
    fn a_native_stop_returns_once_its_server_has_exited() {
        let home = std::env::temp_dir().join(format!("cairn-native-stop-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&home);
        std::fs::create_dir_all(&home).unwrap();
        let stop = render(&omlx_chat(), &omlx_deployment(), &studio())
            .unwrap()
            .stop
            .unwrap();
        // The server stands in as an orphaned sleep, as start's nohup leaves
        // it, recorded the way start records it.
        let script = stop.replace(
            "stop_server || exit 1\n",
            "mkdir -p \"$run\"\n( sleep 300 </dev/null >/dev/null 2>&1 & echo $! >\"$run/sleeper\" )\npid=\"$(cat \"$run/sleeper\")\"\nprintf '%s\\n%s\\n' \"$pid\" \"$(launched_at \"$pid\")\" >\"$run/$name.pid\"\nstop_server || exit 1\nif kill -0 \"$pid\" 2>/dev/null; then echo still running; fi\nif [ -f \"$run/$name.pid\" ]; then echo pid file left; fi\n",
        );
        let output = std::process::Command::new("bash")
            .arg("-c")
            .arg(&script)
            .env("HOME", &home)
            .output()
            .unwrap();
        let _ = std::fs::remove_dir_all(&home);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(String::from_utf8_lossy(&output.stdout), "");
    }

    /// The renderer spells the executor's inference layout itself, since this
    /// facet cannot depend on cairn-common; the two must agree.
    #[test]
    fn the_scripts_keep_their_state_where_the_executor_says() {
        use cairn_common::executor_paths as executor;
        assert_eq!(INFERENCE_DIR_ENV, executor::INFERENCE_DIR_ENV);
        let inference = format!(
            "${{{}:-$HOME/.cairn/{}}}",
            executor::INFERENCE_DIR_ENV,
            executor::INFERENCE_DIR
        );
        assert_eq!(
            SOURCES,
            format!("{inference}/{}", executor::INFERENCE_SOURCES_DIR)
        );
        assert_eq!(
            ARTIFACTS,
            format!("{inference}/{}", executor::INFERENCE_ARTIFACTS_DIR)
        );
        assert_eq!(RUN, format!("{inference}/{}", executor::INFERENCE_RUN_DIR));
        assert_eq!(
            executor::user_inference_dir(std::path::Path::new("/u")),
            std::path::Path::new("/u/.cairn/inference")
        );
    }

    #[test]
    fn every_rank_pulls_its_image_and_reports_its_launch() {
        let start = render(
            &dspark(),
            &deployment("d", &["bginf-sp1", "bginf-sp2"], 8888),
            &sparks(),
        )
        .unwrap()
        .start;
        let image = format!("'ghcr.io/anemll/dspark-vllm-gx10@sha256:{SHA}'");
        for rank in [1, 0] {
            let pull = start
                .find(&format!("cairn_begin {rank} image\nif \"$rt\" image inspect {image} >/dev/null 2>&1; then cairn_end {rank} image true; else \"$rt\" pull {image}; cairn_end {rank} image false; fi"))
                .unwrap_or_else(|| panic!("rank {rank} pulls its image: {start}"));
            let launch = start
                .find(&format!("cairn_event engineStart {rank}\n"))
                .unwrap();
            assert!(pull < launch);
            assert!(start[launch..]
                .lines()
                .nth(1)
                .unwrap()
                .contains("\"$rt\" run -d"));
            assert!(start.contains(&format!(
                "cairn_begin {rank} source\nif [ ! -d \"$src/.git\" ]"
            )));
        }
    }

    #[test]
    fn the_event_marker_is_the_one_the_executor_reads() {
        assert_eq!(
            EVENT_MARKER,
            cairn_common::inference_start_events::START_EVENT_MARKER
        );
    }

    /// The head announces every rank's fetch before any rank runs, as the
    /// shell prints it.
    #[cfg(unix)]
    #[test]
    fn the_head_announces_every_ranks_fetch_first() {
        use cairn_common::inference_start_events::StartEvent;

        let start = render(
            &dspark(),
            &deployment("d", &["bginf-sp1", "bginf-sp2"], 8888),
            &sparks(),
        )
        .unwrap()
        .start;
        let head: String = start
            .lines()
            .take_while(|line| !line.starts_with("# rank"))
            .filter(|line| line.starts_with("printf"))
            .map(|line| format!("{line}\n"))
            .collect();
        let output = std::process::Command::new("bash")
            .arg("-c")
            .arg(&head)
            .output()
            .unwrap();
        let plans: Vec<StartEvent> = String::from_utf8_lossy(&output.stderr)
            .lines()
            .filter_map(StartEvent::from_line)
            .collect();
        let plan = |rank| StartEvent::FetchPlan {
            rank,
            files: 3,
            bytes: Some(727 + 11_422_947 + (1 << 30)),
        };
        assert_eq!(plans, [plan(0), plan(1)]);

        let mut unsized_profile = dspark();
        unsized_profile.model.weights[0].size = None;
        let start = render(
            &unsized_profile,
            &deployment("d", &["bginf-sp1", "bginf-sp2"], 8888),
            &sparks(),
        )
        .unwrap()
        .start;
        assert!(start.contains(r#"{"event":"fetchPlan","rank":0,"files":3}'"#));
    }

    #[test]
    fn a_file_name_an_event_could_not_carry_is_refused() {
        let mut profile = embedder();
        profile.model.weights[0].path = "model\"x.gguf".into();
        render(&profile, &deployment("embed", &["fedora"], 8090), &fedora()).unwrap_err();
    }

    /// What the rendered fetch helper does in bash, and what it says on
    /// stderr, parsed as the executor parses it.
    #[cfg(unix)]
    mod fetch_helper {
        use super::*;
        use cairn_common::inference_start_events::{FetchFailure, StartEvent};

        struct Ran {
            ok: bool,
            events: Vec<StartEvent>,
            stdout: String,
        }

        /// Run `body` after the rendered preludes, in a scratch directory
        /// `$d` holding `$src`, 5000 zero bytes, whose sha256 is `$pin`.
        fn run(dir: &std::path::Path, body: &str) -> Ran {
            let mut script = String::from("set -euo pipefail\n");
            events_prelude(&mut script);
            cache_prelude(&mut script);
            script.push_str("cairn_progress_every=1\n");
            script.push_str("src=\"$d/src\"; head -c 5000 /dev/zero >\"$src\"; pin=\"$(sha256sum \"$src\" | cut -d ' ' -f 1)\"\n");
            script.push_str(body);
            let output = std::process::Command::new("bash")
                .arg("-c")
                .arg(&script)
                .env("d", dir)
                .env("HF_HOME", dir.join("hf"))
                .env_remove("HF_TOKEN")
                .output()
                .unwrap();
            let stderr = String::from_utf8_lossy(&output.stderr);
            Ran {
                ok: output.status.success(),
                events: stderr.lines().filter_map(StartEvent::from_line).collect(),
                stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
            }
        }

        fn samples(events: &[StartEvent]) -> Vec<u64> {
            events
                .iter()
                .filter_map(|event| match event {
                    StartEvent::FetchProgress { bytes, .. } => Some(*bytes),
                    _ => None,
                })
                .collect()
        }

        #[test]
        fn a_growing_transfer_is_sampled_and_an_unknown_size_is_not_invented() {
            let dir = tempfile::tempdir().unwrap();
            let ran = run(
                dir.path(),
                "hf_get() { for i in 1 2 3 4 5; do head -c 1000 /dev/zero >>\"$2\"; sleep 0.3; done; }\ncairn_fetch 2 'o/m@r/w.gguf' - unused \"$d/hf/w.gguf\" sha256 \"$pin\"\n",
            );
            assert!(ran.ok, "{:?}", ran.events);
            let file = || "o/m@r/w.gguf".to_string();
            assert_eq!(
                ran.events.first(),
                Some(&StartEvent::FetchBegin {
                    rank: 2,
                    file: file(),
                    expected: None,
                    source: None,
                })
            );
            assert_eq!(
                ran.events.last(),
                Some(&StartEvent::FetchEnd {
                    rank: 2,
                    file: file(),
                    bytes: 5000,
                    source: None,
                })
            );
            let samples = samples(&ran.events);
            assert!(samples.windows(2).all(|w| w[0] <= w[1]), "{samples:?}");
            assert!(
                samples.first() < samples.last() && samples.len() >= 3,
                "{samples:?}"
            );
            assert!(dir.path().join("hf/w.gguf").exists());
            assert!(!dir.path().join("hf/w.gguf.part").exists());
        }

        #[test]
        fn a_fetched_file_is_cached_the_next_time_and_transfers_nothing() {
            let dir = tempfile::tempdir().unwrap();
            let ran = run(
                dir.path(),
                "cairn_fetch 0 'o/m@r/a' 5000 \"file://$src\" \"$d/hf/a\" sha256 \"$pin\"\nhf_get() { echo transferred; }\ncairn_fetch 0 'o/m@r/a' 5000 \"file://$src\" \"$d/hf/a\" sha256 \"$pin\"\n",
            );
            assert!(ran.ok, "{:?}", ran.events);
            assert_eq!(
                ran.events.first(),
                Some(&StartEvent::FetchBegin {
                    rank: 0,
                    file: "o/m@r/a".into(),
                    expected: Some(5000),
                    source: None,
                })
            );
            let begins = ran
                .events
                .iter()
                .filter(|event| matches!(event, StartEvent::FetchBegin { .. }))
                .count();
            assert_eq!(begins, 1);
            assert_eq!(
                &ran.events[ran.events.len() - 2..],
                [
                    StartEvent::FetchEnd {
                        rank: 0,
                        file: "o/m@r/a".into(),
                        bytes: 5000,
                        source: None,
                    },
                    StartEvent::Cached {
                        rank: 0,
                        file: "o/m@r/a".into(),
                        bytes: 5000
                    }
                ]
            );
            assert!(!ran.stdout.contains("transferred"));
        }

        #[test]
        fn a_checksum_or_transfer_failure_leaves_nothing_and_ends_the_start() {
            let dir = tempfile::tempdir().unwrap();
            let wrong = "0".repeat(64);
            let ran = run(
                dir.path(),
                &format!("cairn_fetch 0 'o/m@r/b' - \"file://$src\" \"$d/hf/b\" sha256 {wrong}\necho unreachable\n"),
            );
            assert!(!ran.ok);
            assert_eq!(
                ran.events.last(),
                Some(&StartEvent::FetchFailed {
                    rank: 0,
                    file: "o/m@r/b".into(),
                    reason: FetchFailure::Checksum
                })
            );
            assert!(!ran.stdout.contains("unreachable"));
            assert!(!dir.path().join("hf/b").exists());
            assert!(!dir.path().join("hf/b.part").exists());

            let ran = run(
                dir.path(),
                "hf_get() { head -c 10 /dev/zero >\"$2\"; return 22; }\ncairn_fetch 0 'o/m@r/c' - unused \"$d/hf/c\" sha256 \"$pin\"\necho unreachable\n",
            );
            assert!(!ran.ok);
            assert!(matches!(
                ran.events.last(),
                Some(StartEvent::FetchFailed {
                    reason: FetchFailure::Transfer,
                    ..
                })
            ));
            assert!(!ran.stdout.contains("unreachable"));
            assert!(!dir.path().join("hf/c.part").exists());
        }

        #[test]
        fn a_transfer_that_restarts_samples_a_smaller_size() {
            let dir = tempfile::tempdir().unwrap();
            let ran = run(
                dir.path(),
                "hf_get() { head -c 3000 /dev/zero >\"$2\"; sleep 0.5; head -c 500 /dev/zero >\"$2\"; sleep 0.5; head -c 4500 /dev/zero >>\"$2\"; sleep 0.3; }\ncairn_fetch 0 'o/m@r/d' 5000 unused \"$d/hf/d\" sha256 \"$pin\"\n",
            );
            assert!(ran.ok, "{:?}", ran.events);
            let samples = samples(&ran.events);
            assert!(
                samples.windows(2).any(|w| w[1] < w[0]),
                "the restart shows as a smaller sample: {samples:?}"
            );
            assert!(matches!(
                ran.events.last(),
                Some(StartEvent::FetchEnd { bytes: 5000, .. })
            ));
        }

        /// A stub peer per URL: `busy` answers 503, `dead` never connects,
        /// `good` serves `$src`, `bad` serves the wrong bytes, `cut` serves
        /// 2000 bytes then fails, `range` answers 416 once and then serves.
        /// Each call records the partial file's size when it began, and
        /// whether it saw the Hugging Face token, in `$d/calls`.
        const PEERS: &str = r#"
cairn_peer_get() {
  echo "$1 $(cairn_size "$4" 2>/dev/null || echo 0) token=$3 hf=${HF_TOKEN:-none}" >>"$d/calls"
  case "$1" in
    busy) printf 503; return 22 ;;
    dead) printf 000; return 7 ;;
    good) cat "$src" >"$4"; printf 200 ;;
    bad) head -c 5000 /dev/urandom >"$4"; printf 200 ;;
    cut) head -c 2000 /dev/zero >"$4"; printf 200; return 18 ;;
    range) if [ -e "$d/ranged" ]; then cat "$src" >"$4"; printf 206; else touch "$d/ranged"; printf 416; return 22; fi ;;
  esac
}
hf_get() { echo "hf $(cairn_size "$2" 2>/dev/null || echo 0)" >>"$d/calls"; size=$(cairn_size "$2" 2>/dev/null || echo 0); head -c $((5000 - size)) /dev/zero >>"$2"; }
export CAIRN_BLOB_SOURCES="$d/sources"
"#;

        fn sources(dir: &std::path::Path, peers: &[&str]) -> String {
            let lines: String = peers
                .iter()
                .map(|peer| format!("$pin peer:{peer} {peer} pinpin tok-{peer}\\n"))
                .collect();
            let _ = dir;
            format!("printf \"{lines}\" >\"$d/sources\"\n")
        }

        fn calls(dir: &std::path::Path) -> Vec<String> {
            std::fs::read_to_string(dir.join("calls"))
                .unwrap_or_default()
                .lines()
                .map(str::to_string)
                .collect()
        }

        fn fallbacks(events: &[StartEvent]) -> Vec<(String, PeerSourceFailure)> {
            events
                .iter()
                .filter_map(|event| match event {
                    StartEvent::FetchFallback { from, reason, .. } => Some((from.clone(), *reason)),
                    _ => None,
                })
                .collect()
        }

        fn ended_by(events: &[StartEvent]) -> Option<String> {
            events.iter().find_map(|event| match event {
                StartEvent::FetchEnd { source, .. } => source.clone(),
                _ => None,
            })
        }

        use cairn_common::inference_start_events::FallbackReason as PeerSourceFailure;

        #[test]
        fn peers_are_tried_in_order_and_each_given_up_on_says_why() {
            let dir = tempfile::tempdir().unwrap();
            let body = format!(
                "{PEERS}{}cairn_fetch 0 'o/m@r/w' 5000 unused \"$d/hf/w\" sha256 \"$pin\"\n",
                sources(dir.path(), &["busy", "dead", "good"])
            );
            let ran = run(dir.path(), &body);
            assert!(ran.ok, "{:?}", ran.events);
            assert!(matches!(
                ran.events.first(),
                Some(StartEvent::FetchBegin { source: Some(source), .. }) if source == "peer:busy"
            ));
            assert_eq!(
                fallbacks(&ran.events),
                [
                    ("peer:busy".to_string(), PeerSourceFailure::Busy),
                    ("peer:dead".to_string(), PeerSourceFailure::Unreachable),
                ]
            );
            assert_eq!(ended_by(&ran.events).as_deref(), Some("peer:good"));
            let calls = calls(dir.path());
            assert!(
                calls.iter().all(|call| !call.starts_with("hf ")),
                "{calls:?}"
            );
            assert!(dir.path().join("hf/w").exists());
        }

        #[test]
        fn a_peer_that_dies_mid_body_is_resumed_from_hugging_face() {
            let dir = tempfile::tempdir().unwrap();
            let body = format!(
                "{PEERS}{}cairn_fetch 0 'o/m@r/w' 5000 unused \"$d/hf/w\" sha256 \"$pin\"\n",
                sources(dir.path(), &["cut"])
            );
            let ran = run(dir.path(), &body);
            assert!(ran.ok, "{:?}", ran.events);
            assert_eq!(
                fallbacks(&ran.events),
                [("peer:cut".to_string(), PeerSourceFailure::Transfer)]
            );
            assert_eq!(ended_by(&ran.events).as_deref(), Some("hf"));
            assert!(calls(dir.path()).contains(&"hf 2000".to_string()));
        }

        #[test]
        fn wrong_bytes_from_a_peer_fall_back_to_hugging_face_from_scratch() {
            let dir = tempfile::tempdir().unwrap();
            let body = format!(
                "{PEERS}{}cairn_fetch 0 'o/m@r/w' 5000 unused \"$d/hf/w\" sha256 \"$pin\"\n",
                sources(dir.path(), &["bad"])
            );
            let ran = run(dir.path(), &body);
            assert!(ran.ok, "{:?}", ran.events);
            assert_eq!(
                fallbacks(&ran.events),
                [("peer:bad".to_string(), PeerSourceFailure::Checksum)]
            );
            assert!(calls(dir.path()).contains(&"hf 0".to_string()));
            assert_eq!(ended_by(&ran.events).as_deref(), Some("hf"));
        }

        #[test]
        fn a_stale_whole_part_is_refetched_from_zero_and_a_416_is_retried_once() {
            let dir = tempfile::tempdir().unwrap();
            let body = format!(
                "{PEERS}{}mkdir -p \"$d/hf\"; head -c 6000 /dev/zero >\"$d/hf/w.part\"\ncairn_fetch 0 'o/m@r/w' 5000 unused \"$d/hf/w\" sha256 \"$pin\"\n",
                sources(dir.path(), &["range"])
            );
            let ran = run(dir.path(), &body);
            assert!(ran.ok, "{:?}", ran.events);
            let calls = calls(dir.path());
            assert_eq!(calls.len(), 2, "{calls:?}");
            assert!(
                calls.iter().all(|call| call.starts_with("range 0 ")),
                "{calls:?}"
            );
            assert!(fallbacks(&ran.events).is_empty());
            assert_eq!(ended_by(&ran.events).as_deref(), Some("peer:range"));
        }

        #[test]
        fn tokens_stay_with_their_own_source() {
            let dir = tempfile::tempdir().unwrap();
            let body = format!(
                "{PEERS}{}export HF_TOKEN=hf-secret\nhf_get() {{ echo \"hf peer=${{ptoken:-none}}\" >>\"$d/calls\"; cat \"$src\" >\"$2\"; }}\ncairn_fetch 0 'o/m@r/w' 5000 unused \"$d/hf/w\" sha256 \"$pin\"\n",
                sources(dir.path(), &["busy"])
            );
            let ran = run(dir.path(), &body);
            assert!(ran.ok, "{:?}", ran.events);
            let calls = calls(dir.path());
            assert_eq!(
                calls,
                ["busy 0 token=tok-busy hf=hf-secret", "hf peer=none"],
                "the stub peer sees the variable, which the real request never sends"
            );
        }

        #[test]
        fn without_a_sources_file_or_off_the_head_events_keep_their_old_shape() {
            let dir = tempfile::tempdir().unwrap();
            let body = format!(
                "{PEERS}{}cairn_fetch 1 'o/m@r/x' 5000 unused \"$d/hf/x\" sha256 \"$pin\"\nunset CAIRN_BLOB_SOURCES\ncairn_fetch 0 'o/m@r/y' 5000 unused \"$d/hf/y\" sha256 \"$pin\"\n",
                sources(dir.path(), &["good"])
            );
            let ran = run(dir.path(), &body);
            assert!(ran.ok, "{:?}", ran.events);
            assert!(ran.events.iter().all(|event| !matches!(
                event,
                StartEvent::FetchBegin {
                    source: Some(_),
                    ..
                } | StartEvent::FetchEnd {
                    source: Some(_),
                    ..
                }
            )));
            assert!(calls(dir.path()).iter().all(|call| call.starts_with("hf ")));
        }

        /// Local sources as the executor writes them: `local_line <path>
        /// [verified sha256] [hint]` lists a file at its size and time. Hugging
        /// Face serves `$src` and records each call in `$d/calls`.
        const LOCAL: &str = r#"
hf_get() { echo hf >>"$d/calls"; cat "$src" >"$2"; }
export CAIRN_LOCAL_SOURCES="$d/local" CAIRN_LOCAL_LEARNED="$d/learned"
mkdir -p "$d/elsewhere"
local_line() { printf '%s %s %s - %s %s\n' "$(cairn_size "$1")" "$(cairn_mtime "$1")" "${2:--}" "${3:--}" "$1" >>"$d/local"; }
"#;

        fn learned(dir: &std::path::Path) -> Vec<String> {
            std::fs::read_to_string(dir.join("learned"))
                .unwrap_or_default()
                .lines()
                .map(str::to_string)
                .collect()
        }

        #[test]
        fn a_matching_file_elsewhere_on_the_machine_is_placed_not_downloaded() {
            let dir = tempfile::tempdir().unwrap();
            let body = format!(
                "{LOCAL}cp \"$src\" \"$d/elsewhere/other rev.bin\"; head -c 5000 /dev/urandom >\"$d/elsewhere/decoy\"\nlocal_line \"$d/elsewhere/decoy\"; local_line \"$d/elsewhere/other rev.bin\"\ncairn_fetch 0 'o/m@r/w' 5000 unused \"$d/hf/w\" sha256 \"$pin\"\n"
            );
            let ran = run(dir.path(), &body);
            assert!(ran.ok, "{:?}", ran.events);
            let from = dir.path().join("elsewhere/other rev.bin");
            assert_eq!(
                ran.events,
                [
                    StartEvent::LocalBegin {
                        rank: 0,
                        file: "o/m@r/w".into(),
                    },
                    StartEvent::Found {
                        rank: 0,
                        file: "o/m@r/w".into(),
                        bytes: 5000,
                        from: from.display().to_string(),
                    },
                ]
            );
            assert!(calls(dir.path()).is_empty(), "nothing was downloaded");
            assert_eq!(
                std::fs::read(dir.path().join("hf/w")).unwrap(),
                vec![0u8; 5000]
            );
            assert_eq!(
                std::fs::read(&from).unwrap(),
                vec![0u8; 5000],
                "the source is left as it was"
            );
            let learned = learned(dir.path());
            assert_eq!(learned.len(), 2, "{learned:?}");
            assert!(learned[0].ends_with("/elsewhere/decoy"), "{learned:?}");
            assert!(
                learned[1].starts_with("sha256 ")
                    && learned[1].ends_with("/elsewhere/other rev.bin"),
                "{learned:?}"
            );
        }

        #[test]
        fn a_file_of_the_pinned_size_that_misses_the_pin_is_downloaded() {
            let dir = tempfile::tempdir().unwrap();
            let body = format!(
                "{LOCAL}head -c 5000 /dev/urandom >\"$d/elsewhere/decoy\"; local_line \"$d/elsewhere/decoy\"\ncairn_fetch 0 'o/m@r/w' 5000 unused \"$d/hf/w\" sha256 \"$pin\"\n"
            );
            let ran = run(dir.path(), &body);
            assert!(ran.ok, "{:?}", ran.events);
            assert!(matches!(
                ran.events.first(),
                Some(StartEvent::LocalBegin { .. })
            ));
            assert!(matches!(
                ran.events.last(),
                Some(StartEvent::FetchEnd { bytes: 5000, .. })
            ));
            assert!(!ran
                .events
                .iter()
                .any(|event| matches!(event, StartEvent::Found { .. })));
            assert_eq!(calls(dir.path()), ["hf"]);
            let learned = learned(dir.path());
            assert_eq!(learned.len(), 2, "{learned:?}");
            assert!(learned[0].ends_with("/elsewhere/decoy"), "{learned:?}");
            assert!(
                learned[1].ends_with(&format!("{}", dir.path().join("hf/w").display())),
                "a file that lands is remembered with its pin: {learned:?}"
            );
        }

        #[test]
        fn a_remembered_hash_is_trusted_only_at_its_size_and_time_and_a_different_one_is_not_read()
        {
            let dir = tempfile::tempdir().unwrap();
            let other = "0".repeat(64);
            let body = format!(
                "{LOCAL}cp \"$src\" \"$d/elsewhere/known\"; local_line \"$d/elsewhere/known\" \"$pin\"\n\
                 cairn_fetch 0 'o/m@r/a' 5000 unused \"$d/hf/a\" sha256 \"$pin\"\n\
                 : >\"$d/local\"; head -c 5000 /dev/urandom >\"$d/elsewhere/liar\"; local_line \"$d/elsewhere/liar\" \"$pin\"; touch -m -t 202001010000 \"$d/elsewhere/liar\"\n\
                 cp \"$src\" \"$d/elsewhere/differs\"; local_line \"$d/elsewhere/differs\" {other}\n\
                 cairn_fetch 0 'o/m@r/b' 5000 unused \"$d/hf/b\" sha256 \"$pin\"\n"
            );
            let ran = run(dir.path(), &body);
            assert!(ran.ok, "{:?}", ran.events);
            assert!(ran.events.iter().any(|event| matches!(
                event,
                StartEvent::Found { file, .. } if file == "o/m@r/a"
            )));
            assert!(matches!(
                ran.events.last(),
                Some(StartEvent::FetchEnd { file, .. }) if file == "o/m@r/b"
            ));
            assert_eq!(
                calls(dir.path()),
                ["hf"],
                "only the second file was downloaded"
            );
            let learned = learned(dir.path());
            assert!(
                learned
                    .iter()
                    .all(|line| !line.contains("/elsewhere/")),
                "no candidate was hashed: the first was trusted, the liar had moved, the third's hash differs: {learned:?}"
            );
        }
    }

    #[test]
    fn mlx_in_a_container_and_a_native_gang_are_refused() {
        let mut gang = metal_embedder();
        gang.requirements.machines = 2;
        render(
            &gang,
            &deployment("embed", &["studio", "studio2"], 8090),
            &studio(),
        )
        .unwrap_err();

        let mut contained = embedder();
        if let Engine::Container(container) = &mut contained.engine {
            container.server = Server::MlxLm;
        }
        render(
            &contained,
            &deployment("embed", &["fedora"], 8090),
            &fedora(),
        )
        .unwrap_err();

        let mut bare = mlx_chat();
        bare.model.config_files.clear();
        render(&bare, &deployment("chat", &["studio"], 8080), &studio()).unwrap_err();

        let mut unpinned = metal_embedder();
        if let Engine::Native(native) = &mut unpinned.engine {
            native.artifact.sha256 = "latest".into();
        }
        render(
            &unpinned,
            &deployment("embed", &["studio"], 8090),
            &studio(),
        )
        .unwrap_err();
    }
}
