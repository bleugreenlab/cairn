use std::fmt::Write as _;

use super::container::{API_KEY_ENV, HEALTH_POLL_SECS, KEY_HEADER, REQUIRE_KEY};
use super::fetch::{
    cache_prelude, cached_snapshot, events_prelude, fetch_pinned, fetch_plan, CACHE_MARK,
};
use super::placement::{container_name, fill, listening, no_newline, quote, values, Ranks};
use crate::control::Refusal;
use crate::deployment::Deployment;
use crate::inventory::ValidationError;
use crate::model::ModelFacts;
use crate::profile::{secret_references, DraftModel, InferenceProfile, Native, Packaging, Server};

pub(super) const ARTIFACTS: &str = "${CAIRN_INFERENCE_DIR:-$HOME/.cairn/inference}/artifacts";

pub(super) const RUN: &str = "${CAIRN_INFERENCE_DIR:-$HOME/.cairn/inference}/run";

pub(super) const ADAPTERS: &str = "${CAIRN_INFERENCE_DIR:-$HOME/.cairn/inference}/adapters";

// WHY: reaches into `mlx_lm.server` internals as the pinned mlx-lm 0.32.2 has them.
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

const UV: &str = r#"if [ -x "${CAIRN_HOME:-$HOME/.cairn}/bin/uv" ]; then uv="${CAIRN_HOME:-$HOME/.cairn}/bin/uv"; elif command -v uv >/dev/null 2>&1; then uv=uv; else echo "uv is not installed on $(hostname): Cairn provisions it with the executor, so update the executor" >&2; exit 1; fi"#;

fn native_word(value: &str) -> String {
    let word = quote(value).replace(CACHE_MARK, "'\"$hf\"'");
    match word.strip_prefix("''\"") {
        Some(rest) => format!("\"{rest}"),
        None => word,
    }
}

// WHY: a stop sends TERM and never KILL, because a process killed while it holds wired Metal
// memory can leave that memory wired until a reboot.
pub const STOP_GRACE_SECS: u64 = 540;
const _: () = assert!(STOP_GRACE_SECS + 60 <= crate::control::STOP_TIMEOUT_SECS);

// WHY: the start time identifies the pid across pid reuse and a server retitling itself;
// where `ps` is refused, the pid is taken as the server's.
pub(super) fn native_prelude(out: &mut String, native: &Native, deployment: &Deployment) {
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

pub(super) fn install_artifact(out: &mut String, native: &Native) {
    let artifact = &native.artifact;
    let file = format!("\"$art\"/{}", quote(artifact.file_name()));
    out.push_str(
        r#"cairn_begin 0 runtime
cached=true
if [ ! -f "$art/.complete" ]; then
  artifact_lock="${art%/*}/.${art##*/}.lock"
  mkdir -p "$artifact_lock"
  owner_started="$(launched_at "$$")"
  locked=no
  generation=0
  announced_wait=no
  trap 'exit 129' HUP
  trap 'exit 130' INT
  trap 'exit 143' TERM
  while [ ! -f "$art/.complete" ]; do
    claim="$artifact_lock/$generation"
    if incumbent="$(readlink "$claim")"; then
      incumbent="${incumbent#/dev/null/}"
      owner_pid="${incumbent%%:*}"
      case "$owner_pid" in
        ''|*[!0-9]*|0) echo "invalid artifact preparation owner in $claim" >&2; exit 1 ;;
      esac
      if ! kill -0 "$owner_pid" 2>/dev/null; then
        generation=$((generation + 1))
        continue
      fi
      incumbent_started="${incumbent#*:}"
      live_started="$(launched_at "$owner_pid")"
      if [ -n "$incumbent_started" ] && [ -n "$live_started" ] &&
         [ "$incumbent_started" != "$live_started" ]; then
        generation=$((generation + 1))
        continue
      fi
      if [ "$announced_wait" = no ]; then
        echo "waiting for native artifact preparation at $art (pid $owner_pid)" >&2
        announced_wait=yes
      fi
      sleep 1
    elif ln -s "/dev/null/$$:$owner_started" "$claim" 2>/dev/null; then
      locked=yes
      break
    elif [ ! -L "$claim" ] && [ ! -f "$art/.complete" ]; then
      echo "cannot claim native artifact preparation at $claim" >&2
      exit 1
    fi
  done
  if [ "$locked" = yes ] && [ ! -f "$art/.complete" ]; then
    rm -rf "$art"
    mkdir -p "$art"
"#,
    );
    let _ = writeln!(
        out,
        "    curl -fsSL --retry 3 -o {file} {url}\n    echo {sha}\"  \"{file} | sha256sum -c --quiet -",
        url = quote(&artifact.url),
        sha = quote(&artifact.sha256),
    );
    match &artifact.packaging {
        Packaging::Archive => {
            let _ = writeln!(out, "    tar -xzf {file} -C \"$art\"\n    rm -f {file}");
        }
        Packaging::Wheel {
            python,
            resolved_before,
        } => {
            let _ = writeln!(
                out,
                "    {UV}\n    \"$uv\" venv -q --python {} \"$art/env\"\n    VIRTUAL_ENV=\"$art/env\" \"$uv\" pip install -q --exclude-newer {} {file}",
                quote(python),
                quote(resolved_before),
            );
        }
    }
    out.push_str(
        r#"    touch "$art/.complete"
    cached=false
    rm -rf "$artifact_lock"
  fi
  trap - HUP INT TERM
fi
cairn_end 0 runtime "$cached"
"#,
    );
}

pub(super) fn native_start_script(
    profile: &InferenceProfile,
    native: &Native,
    facts: Option<&ModelFacts>,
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

    let mut environment: Vec<String> = [
        "'HOME='\"$HOME\"",
        "'PATH=/usr/bin:/bin:/usr/sbin:/sbin'",
        "'TMPDIR='\"${TMPDIR:-/tmp}\"",
    ]
    .map(String::from)
    .to_vec();
    for (key, value) in &native.env {
        no_newline(profile, key)?;
        // WHY: validation refuses this too, but a record stored before it did must still not
        // start with a reference as its credential.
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
        environment.push(native_word(&format!("{key}={}", fill(value)?)));
    }
    // WHY: placed after the profile's env so it cannot override the key, offline mode or the
    // read-only cache.
    if let Some(name) = native.server.api_key_env() {
        environment.push(format!("'{name}='\"${API_KEY_ENV}\""));
    }
    environment.push("'HF_HOME='\"$hf\"".to_string());
    environment.push(quote("HF_HUB_OFFLINE=1"));
    let mut command = Vec::new();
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
            profile.model.draft.as_ref(),
            profile.decide_supports_post_context_adapters == Some(true),
        );
        let disk_cache = crate::fit::omlx_disk_cache_bytes(native, facts);
        command.extend([
            "'--model-dir'".into(),
            "\"$models\"".into(),
            "'--base-path'".into(),
            "\"$base\"".into(),
            "'--paged-ssd-cache-max-size'".into(),
            quote(&disk_cache.to_string()),
            "'--no-hf-cache'".into(),
        ]);
        let packers = profile.segment_packer_origins();
        if !packers.is_empty() {
            command.push(quote(crate::profile::SEGMENT_UPSTREAM_FLAG));
            command.push(quote(&packers.join(",")));
        }
    }
    no_newline(profile, &deployment.health_path)?;
    let address = listening(ranks, 0)?;
    let health = quote(&deployment.health_url(address));
    let _ = writeln!(
        out,
        "stop_server\nmkdir -p \"$run\"\ncd \"$run\"\n{setup}cairn_event engineStart 0\n(\n  set +x\n  trap '' HUP\n  while IFS= read -r variable; do export -n -- \"$variable\"; done < <(compgen -e)\n  export {}\n  exec {}\n) >\"$run/$name.log\" 2>&1 </dev/null &\npid=$!\n{RECORD_PID}",
        environment.join(" "),
        command.join(" "),
    );
    let answered = match native.server {
        Server::Omlx => {
            // WHY: oMLX's health answers before a failed load is known, and another
            // deployment's server may hold the port, so the status must list the served name.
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

// WHY: the pid file's three lines are cairn-exec's `PidFile` contract.
const RECORD_PID: &str =
    r#"printf '%s\n%s\n%s\n' "$pid" "$(launched_at "$pid")" "$art" >"$run/$name.pid""#;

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

const HF_JSON: &str = r#"hf_json="$(printf '%s' "$hf" | sed 's/[\\"]/\\&/g')""#;

const ERROR_LINES: &str = r#"grep -E 'Error|error|ERROR|Exception' "$run/$name.log" | tail -n 6 || tail -n 10 "$run/$name.log""#;

// WHY: the draft is named by its path, never linked into `--model-dir`: oMLX lists every
// model there in `/v1/models/status`, hidden or not.
fn dflash_settings(draft: &DraftModel) -> String {
    let mut settings = String::from(r#","dflash_enabled":true"#);
    if let Some((repo, revision)) = draft.source() {
        let _ = write!(
            settings,
            r#","dflash_draft_model":"{}""#,
            cached_snapshot(CACHE_MARK, repo, revision)
        );
    }
    if let Some(enabled) = draft.draft_quant_enabled {
        let _ = write!(settings, r#","dflash_draft_quant_enabled":{enabled}"#);
    }
    if let Some(tokens) = draft.block_size {
        let _ = write!(settings, r#","dflash_block_size":{tokens}"#);
    }
    if let Some(mode) = draft.verify_mode {
        let _ = write!(settings, r#","dflash_verify_mode":"{}""#, mode.as_str());
    }
    if let Some(tokens) = draft.draft_window_size {
        let _ = write!(settings, r#","dflash_draft_window_size":{tokens}"#);
    }
    settings
}

fn omlx_setup(
    out: &mut String,
    served: &str,
    snapshot: &str,
    context: Option<u64>,
    draft: Option<&DraftModel>,
    adapters: bool,
) {
    let context = context
        .map(|tokens| format!(r#","max_context_window":{tokens}"#))
        .unwrap_or_default();
    let dflash = draft.map(dflash_settings).unwrap_or_default();
    if draft.is_some() {
        out.push_str(HF_JSON);
        out.push('\n');
    }
    // WHY: oMLX drops dflash_draft_quant_enabled: false and the other DFlash values from a
    // settings file older than version 4.
    let settings = format!(
        r#"{{"version":4,"models":{{"{served}":{{"is_pinned":true,"is_default":true{context}{dflash}}}}}}}"#
    );
    let _ = writeln!(
        out,
        "models=\"$run/$name.models\"\nbase=\"$run/$name.omlx\"\nrm -rf \"$models\"\nrm -f \"$base/settings.json\"\nmkdir -p \"$models\" \"$base\"\nln -s {} \"$models\"/{}\nprintf '%s\\n' {} >\"$base/model_settings.json\"",
        native_word(snapshot),
        quote(served),
        quote(&settings).replace(CACHE_MARK, "'\"$hf_json\"'"),
    );
    if adapters {
        let _ = writeln!(
            out,
            "adapters=\"{ADAPTERS}\"\nmkdir -p \"$adapters\"\nln -sfn \"$adapters\" \"$models/adapters\""
        );
    }
}

pub(super) fn native_stop_script(native: &Native, deployment: &Deployment) -> String {
    let mut out = format!(
        "#!/usr/bin/env bash\n# Rendered by Cairn for deployment {}: stop its native server.\nset -uo pipefail\n",
        deployment.id
    );
    native_prelude(&mut out, native, deployment);
    out.push_str("stop_server || exit 1\nexit 0\n");
    out
}
