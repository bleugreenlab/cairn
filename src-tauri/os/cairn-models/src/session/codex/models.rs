use crate::discovery::{Deadline, DiscoveryFailure};
use crate::interface::session::Secret;
use crate::types::catalog::{DiscoveredModel, DiscoveredReasoningEffort};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender};
use std::time::Duration;

struct DiscoveryHome(std::path::PathBuf);

impl Drop for DiscoveryHome {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct DiscoveryChild(std::process::Child);

const STDERR_TAIL_LINES: usize = 20;

const SESSION_DISCOVERY_LIMIT: Duration = Duration::from_secs(60);

const STDERR_DRAIN_LIMIT: Duration = Duration::from_secs(2);

// WHY: an undrained stderr pipe (16 KB on macOS) blocks the app-server's logging and stalls
// discovery before its first answer.
struct StderrTail(
    std::sync::Arc<std::sync::Mutex<std::collections::VecDeque<String>>>,
    Option<Receiver<()>>,
);

impl StderrTail {
    fn drain(stderr: Option<std::process::ChildStderr>) -> Self {
        let lines = std::sync::Arc::new(std::sync::Mutex::new(
            std::collections::VecDeque::with_capacity(STDERR_TAIL_LINES),
        ));
        let kept = lines.clone();
        let reader = stderr.map(|stderr| {
            let (reading, ended) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                let _reading: Sender<()> = reading;
                for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                    let Ok(mut kept) = kept.lock() else { return };
                    if kept.len() == STDERR_TAIL_LINES {
                        kept.pop_front();
                    }
                    kept.push_back(line);
                }
            });
            ended
        });
        Self(lines, reader)
    }

    // WHY: a process the app-server left behind can hold this pipe open after it is killed.
    fn finish(mut self, deadline: Deadline) -> String {
        if let Some(ended) = self.1.take() {
            let _ = ended.recv_timeout(deadline.remaining().min(STDERR_DRAIN_LIMIT));
        }
        self.0
            .lock()
            .map(|lines| lines.iter().cloned().collect::<Vec<_>>().join("\n"))
            .unwrap_or_default()
    }
}

impl Drop for DiscoveryChild {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CodexModelListResult {
    data: Vec<CodexModelListEntry>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CodexModelListEntry {
    id: String,
    model: String,
    #[serde(default)]
    display_name: String,
    description: Option<String>,
    #[serde(default)]
    hidden: bool,
    #[serde(default)]
    is_default: bool,
    default_reasoning_effort: Option<String>,
    #[serde(default)]
    supported_reasoning_efforts: Vec<CodexReasoningEffortEntry>,
    #[serde(default, alias = "modelContextWindow")]
    context_window: Option<i64>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CodexReasoningEffortEntry {
    reasoning_effort: String,
    description: Option<String>,
}

// WHY: discovery and the retention pass spawn Codex outside LocalSessionHost, which otherwise
// strips FORBIDDEN_LAUNCH_ENV at spawn.
pub(super) fn without_launch_credentials(mut command: Command) -> Command {
    for name in cairn_common::auth::FORBIDDEN_LAUNCH_ENV {
        command.env_remove(name);
    }
    command
}

#[derive(Debug)]
pub struct CodexDiscovery {
    pub models: Vec<DiscoveredModel>,
    pub cache: Option<CodexModelsCache>,
}

#[derive(Debug)]
pub struct CodexModelsCache(Vec<u8>);

impl CodexModelsCache {
    pub fn publish(&self, codex_home: &Path) -> Result<(), String> {
        std::fs::create_dir_all(codex_home)
            .map_err(|error| format!("Failed to create Cairn Codex home: {error}"))?;
        let failed =
            |error: &dyn std::fmt::Display| format!("Failed to publish Codex model cache: {error}");
        let mut staged =
            tempfile::NamedTempFile::new_in(codex_home).map_err(|error| failed(&error))?;
        staged.write_all(&self.0).map_err(|error| failed(&error))?;
        staged
            .persist(codex_home.join("models_cache.json"))
            .map_err(|error| failed(&error))?;
        Ok(())
    }
}

pub fn discover_codex_models(
    codex_path: &str,
    login: Option<&Secret<Value>>,
    extra_env: &HashMap<String, String>,
    deadline: Deadline,
) -> Result<CodexDiscovery, DiscoveryFailure> {
    let secrets: Vec<&str> = login
        .and_then(|login| login.expose().as_object())
        .into_iter()
        .flat_map(|fields| fields.values().filter_map(Value::as_str))
        .collect();
    list_models(codex_path, login, extra_env, deadline)
        .map_err(|failure| failure.redacting(secrets))
}

fn list_models(
    codex_path: &str,
    login: Option<&Secret<Value>>,
    extra_env: &HashMap<String, String>,
    deadline: Deadline,
) -> Result<CodexDiscovery, DiscoveryFailure> {
    let discovery_home = DiscoveryHome(std::env::temp_dir().join(format!(
        "cairn-codex-model-discovery-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    )));
    std::fs::create_dir_all(&discovery_home.0).map_err(|error| {
        DiscoveryFailure::settled(format!("Failed to create Codex discovery home: {error}"))
    })?;
    std::fs::write(
        discovery_home.0.join("config.toml"),
        "[features]\napps = false\nshell_tool = false\nunified_exec = false\nmulti_agent = false\ncollab = false\nmulti_agent_v2 = false\n",
    )
    .map_err(|error| {
        DiscoveryFailure::settled(format!("Failed to write Codex discovery config: {error}"))
    })?;
    let mut child = DiscoveryChild(
        without_launch_credentials(cairn_common::spawn::command(codex_path))
            .arg("app-server")
            .env("CODEX_HOME", &discovery_home.0)
            .envs(extra_env)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| {
                DiscoveryFailure::settled(format!("Failed to start Codex app-server: {e}"))
            })?,
    );

    let stdin = child
        .0
        .stdin
        .take()
        .ok_or_else(|| DiscoveryFailure::settled("Failed to capture Codex app-server stdin"))?;
    let stdout =
        child.0.stdout.take().ok_or_else(|| {
            DiscoveryFailure::settled("Failed to capture Codex app-server stdout")
        })?;
    let lines = stdout_lines(stdout);
    let requests = stdin_writer(stdin);
    let mut stderr = Some(StderrTail::drain(child.0.stderr.take()));

    let _ = requests.send(json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "clientInfo": {
                "name": "cairn",
                "title": "Cairn",
                "version": env!("CARGO_PKG_VERSION"),
            },
            "capabilities": {
                "experimentalApi": true,
            }
        }
    }));
    let _ = requests.send(json!({
        "jsonrpc": "2.0",
        "method": "initialized",
        "params": {}
    }));
    if let Some(login) = login {
        let _ = requests.send(json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "account/login/start",
            "params": login.expose()
        }));
        let Some(response) = read_response(&lines, 3, deadline)? else {
            return Err(exited_before(
                &mut child,
                &mut stderr,
                "account/login/start",
                deadline,
            ));
        };
        if let Some(error) = response.get("error") {
            return Err(DiscoveryFailure::settled(format!(
                "Codex rejected the discovery login: {error}"
            )));
        }
    }
    let _ = requests.send(json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "model/list",
        "params": {}
    }));

    let Some(response) = read_response(&lines, 2, deadline)? else {
        return Err(exited_before(
            &mut child,
            &mut stderr,
            "model/list",
            deadline,
        ));
    };
    let result: CodexModelListResult =
        serde_json::from_value(response.get("result").cloned().ok_or_else(|| {
            DiscoveryFailure::transient(match response.get("error") {
                Some(error) => format!("Codex model/list failed: {error}"),
                None => "Codex model/list response missing result".to_string(),
            })
        })?)
        .map_err(|e| {
            DiscoveryFailure::settled(format!("Failed to decode Codex model/list result: {e}"))
        })?;
    let _ = child.0.kill();
    let _ = child.0.wait();
    finish_model_discovery(result, &discovery_home.0).map_err(DiscoveryFailure::settled)
}

// WHY: an app-server that stops reading blocks a write once its pipe fills, so the writes
// happen off the thread that watches the deadline.
fn stdin_writer(mut stdin: std::process::ChildStdin) -> Sender<Value> {
    let (send, requests) = std::sync::mpsc::channel::<Value>();
    std::thread::spawn(move || {
        for request in requests {
            if writeln!(stdin, "{request}")
                .and_then(|()| stdin.flush())
                .is_err()
            {
                return;
            }
        }
    });
    send
}

fn stdout_lines(stdout: std::process::ChildStdout) -> Receiver<std::io::Result<String>> {
    let (sent, lines) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            let failed = line.is_err();
            if sent.send(line).is_err() || failed {
                return;
            }
        }
    });
    lines
}

fn read_response(
    lines: &Receiver<std::io::Result<String>>,
    id: i64,
    deadline: Deadline,
) -> Result<Option<Value>, DiscoveryFailure> {
    loop {
        let received = match deadline.remaining() {
            Duration::ZERO => Err(RecvTimeoutError::Timeout),
            remaining => lines.recv_timeout(remaining),
        };
        let line = match received {
            Ok(line) => line.map_err(|e| {
                DiscoveryFailure::transient(format!("Failed reading Codex app-server output: {e}"))
            })?,
            Err(RecvTimeoutError::Disconnected) => return Ok(None),
            Err(RecvTimeoutError::Timeout) => {
                return Err(DiscoveryFailure::transient(
                    "Codex app-server did not answer in time",
                ))
            }
        };
        if line.trim().is_empty() {
            continue;
        }
        let value: Value = serde_json::from_str(line.trim()).map_err(|e| {
            DiscoveryFailure::settled(format!("Failed to parse Codex app-server output: {e}"))
        })?;
        if value.get("id").and_then(Value::as_i64) == Some(id) {
            return Ok(Some(value));
        }
    }
}

fn exited_before(
    child: &mut DiscoveryChild,
    stderr: &mut Option<StderrTail>,
    awaiting: &str,
    deadline: Deadline,
) -> DiscoveryFailure {
    let _ = child.0.kill();
    let _ = child.0.wait();
    let stderr = stderr
        .take()
        .map(|stderr| stderr.finish(deadline))
        .unwrap_or_default();
    DiscoveryFailure::transient(if stderr.trim().is_empty() {
        format!("Codex app-server exited before answering {awaiting}")
    } else {
        format!(
            "Codex app-server exited before answering {awaiting}: {}",
            crate::discovery::shown_body(&stderr)
        )
    })
}

fn finish_model_discovery(
    result: CodexModelListResult,
    discovery_home: &Path,
) -> Result<CodexDiscovery, String> {
    let cache = match std::fs::read(discovery_home.join("models_cache.json")) {
        Ok(cache) => Some(CodexModelsCache(cache)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(format!("Failed to read Codex model cache: {error}")),
    };
    let models = result
        .data
        .into_iter()
        .map(|model| DiscoveredModel {
            maker: None,
            id: model.id,
            display_name: if model.display_name.trim().is_empty() {
                model.model.clone()
            } else {
                model.display_name
            },
            model: model.model,
            description: model.description,
            hidden: model.hidden,
            is_default: model.is_default,
            default_reasoning_effort: model.default_reasoning_effort,
            supported_reasoning_efforts: model
                .supported_reasoning_efforts
                .into_iter()
                .map(|effort| DiscoveredReasoningEffort {
                    reasoning_effort: effort.reasoning_effort,
                    description: effort.description,
                })
                .collect(),
            context_window: model.context_window,
            canonical_slug: None,
            serving_account_ids: Vec::new(),
            pricing: None,
            supported_parameters: Vec::new(),
            router: false,
            modalities: None,
            serves: None,
            availability: None,
            availability_by_verb: Default::default(),
            tokenizer: None,
        })
        .collect();
    Ok(CodexDiscovery { models, cache })
}

pub fn refresh_codex_model_cache(
    codex_path: &str,
    codex_home: &Path,
    login: Option<&Secret<Value>>,
    extra_env: &HashMap<String, String>,
) -> Result<(), String> {
    let discovery = discover_codex_models(
        codex_path,
        login,
        extra_env,
        Deadline::after(SESSION_DISCOVERY_LIMIT),
    )
    .map_err(|failure| failure.message)
    .and_then(|found| {
        if let Some(cache) = &found.cache {
            cache.publish(codex_home)?;
        }
        Ok(found.models)
    });
    let published_cache_exists = codex_home.join("models_cache.json").exists();
    resolve_cache_refresh(discovery, published_cache_exists)
}

fn resolve_cache_refresh(
    discovery: Result<Vec<DiscoveredModel>, String>,
    published_cache_exists: bool,
) -> Result<(), String> {
    match discovery {
        Ok(_) if published_cache_exists => Ok(()),
        Ok(_) => Err("Codex model/list did not produce models_cache.json and no published session catalog exists".to_string()),
        Err(error) if published_cache_exists => {
            log::warn!(
                "Codex model discovery failed ({error}); reusing the previously published \
                 models_cache.json for this session"
            );
            Ok(())
        }
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn finished(
        result: CodexModelListResult,
        discovery_home: &Path,
        codex_home: &Path,
    ) -> Vec<DiscoveredModel> {
        let found = finish_model_discovery(result, discovery_home).unwrap();
        if let Some(cache) = &found.cache {
            cache.publish(codex_home).unwrap();
        }
        found.models
    }

    #[test]
    fn cacheless_model_list_publishes_no_session_catalog() {
        let home = tempfile::tempdir().unwrap();
        let published = home.path().join("published");
        let result = serde_json::from_value(json!({"data": [{
            "id": "gpt-6-astra", "model": "gpt-6-astra", "displayName": "GPT-6-Astra"
        }]}))
        .unwrap();
        let models = finished(result, home.path(), &published);
        assert_eq!(models.len(), 1);
        assert!(!published.join("models_cache.json").exists());
        let error = resolve_cache_refresh(Ok(models), false).unwrap_err();
        assert!(error.contains("no published session catalog exists"));
    }

    #[test]
    fn discovery_carries_the_cli_display_name() {
        let home = tempfile::tempdir().unwrap();
        let result = serde_json::from_value(json!({"data": [
            {"id": "gpt-6-astra", "model": "gpt-6-astra", "displayName": "GPT-6-Astra"},
            {"id": "gpt-5.5", "model": "gpt-5.5", "displayName": ""},
            {"id": "gpt-6-luna", "model": "gpt-6-luna"}
        ]}))
        .unwrap();
        let models = finished(result, home.path(), home.path());
        assert_eq!(
            models
                .iter()
                .map(|model| (model.model.as_str(), model.display_name.as_str()))
                .collect::<Vec<_>>(),
            [
                ("gpt-6-astra", "GPT-6-Astra"),
                ("gpt-5.5", "gpt-5.5"),
                ("gpt-6-luna", "gpt-6-luna")
            ]
        );
    }

    #[test]
    fn cacheless_model_list_keeps_native_metadata_and_published_session_catalog() {
        let home = tempfile::tempdir().unwrap();
        let published = tempfile::tempdir().unwrap();
        let cache = published.path().join("models_cache.json");
        let retained = r#"{"models":[{"slug":"gpt-5.5"}]}"#;
        std::fs::write(&cache, retained).unwrap();
        let result = serde_json::from_value(json!({"data": [{
            "id": "gpt-6-astra", "model": "gpt-6-astra", "displayName": "GPT-6 Astra",
            "isDefault": true, "defaultReasoningEffort": "high", "contextWindow": 1_050_000,
            "supportedReasoningEfforts": [{"reasoningEffort": "high"}]
        }]}))
        .unwrap();
        let models = finished(result, home.path(), published.path());
        let astra: Vec<_> = models
            .iter()
            .filter(|model| model.model == "gpt-6-astra")
            .collect();
        assert_eq!(astra.len(), 1);
        assert!(astra[0].is_default);
        assert_eq!(astra[0].default_reasoning_effort.as_deref(), Some("high"));
        assert_eq!(astra[0].context_window, Some(1_050_000));
        assert_eq!(std::fs::read_to_string(cache).unwrap(), retained);
        assert!(resolve_cache_refresh(Ok(models), true).is_ok());
    }

    #[test]
    fn model_list_publishes_a_cache_when_codex_writes_one() {
        let home = tempfile::tempdir().unwrap();
        let published = home.path().join("published");
        let cache = r#"{"models":[{"slug":"gpt-6-astra"}]}"#;
        std::fs::write(home.path().join("models_cache.json"), cache).unwrap();
        let models = finished(
            serde_json::from_value(json!({"data": []})).unwrap(),
            home.path(),
            &published,
        );
        assert_eq!(
            std::fs::read_to_string(published.join("models_cache.json")).unwrap(),
            cache
        );
        assert!(resolve_cache_refresh(Ok(models), true).is_ok());
    }

    #[cfg(unix)]
    fn scripted_app_server(dir: &Path) -> String {
        use std::os::unix::fs::PermissionsExt;
        let script = dir.join("codex");
        std::fs::write(&script, format!("#!/bin/sh\n{SCRIPTED_APP_SERVER}")).unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        script.to_string_lossy().into_owned()
    }

    #[cfg(unix)]
    const SCRIPTED_APP_SERVER: &str = r#"if [ "$1" = --version ]; then echo 'codex-cli 0.153.3'; exit 0; fi
if [ "$FAKE_STDERR" = flood ]; then
  i=0; while [ $i -lt 1024 ]; do
    printf '%s\n' 'WARN codex: a log line long enough to fill a pipe quickly...........' >&2
    i=$((i + 1)); done
fi
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*) printf '%s\n' '{"id":1,"result":{}}' ;;
    *'"method":"account/login/start"'*)
      if [ "$FAKE_LOGIN" = reject ]; then
        printf '%s\n' '{"id":3,"error":{"code":-32600,"message":"invalid tokens"}}'
      else
        ( sleep 0.3
          printf '%s' '{"models":[{"slug":"gpt-6-astra"}]}' > "$CODEX_HOME/models_cache.json"
          printf '%s\n' '{"method":"account/updated","params":{}}' '{"id":3,"result":{}}' ) &
      fi ;;
    *'"method":"model/list"'*) printf '%s\n' '{"id":2,"result":{"data":[]}}' ;;
  esac
done
"#;

    #[cfg(unix)]
    #[test]
    fn a_codex_that_floods_its_stderr_still_answers_discovery() {
        let bin = tempfile::tempdir().unwrap();
        let codex = scripted_app_server(bin.path());
        let home = tempfile::tempdir().unwrap();
        let env = HashMap::from([("FAKE_STDERR".to_string(), "flood".to_string())]);
        let (done, finished) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let login = Secret::new(json!({"type": "scriptedLogin"}));
            let _ = done.send(refresh_codex_model_cache(
                &codex,
                home.path(),
                Some(&login),
                &env,
            ));
        });
        finished
            .recv_timeout(std::time::Duration::from_secs(20))
            .expect("discovery deadlocked on a full stderr pipe")
            .unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn fresh_home_gets_a_session_catalog_from_a_login_message() {
        use crate::interface::session::{CodexModels, Secret, SessionHost};
        use crate::managed::tests::installed_script;
        use crate::managed::{ManagedTool, ManagedTools};
        use crate::session::local::LocalSessionHost;
        use std::sync::Arc;

        let tools = tempfile::tempdir().unwrap();
        let codex = installed_script(tools.path(), "0.153.3", SCRIPTED_APP_SERVER);
        let home = tempfile::tempdir().unwrap();
        let host = LocalSessionHost::new(
            Arc::new(cairn_platform::services::process::RealProcessSpawner),
            home.path(),
            ManagedTools {
                codex: Arc::new(codex),
                claude: Arc::new(ManagedTool::for_host(&crate::managed::claude::CLAUDE)),
                agy: Arc::new(ManagedTool::for_host(&crate::managed::agy::AGY)),
            },
        );
        let login = Secret::new(json!({"type": "scriptedLogin"}));
        host.prepare_codex_home(CodexModels::Refresh {
            login: Some(&login),
        })
        .unwrap();
        assert_eq!(
            std::fs::read_to_string(home.path().join("models_cache.json")).unwrap(),
            r#"{"models":[{"slug":"gpt-6-astra"}]}"#
        );
    }

    #[cfg(unix)]
    #[test]
    fn rejected_discovery_login_fails_discovery() {
        let bin = tempfile::tempdir().unwrap();
        let codex = scripted_app_server(bin.path());
        let env = HashMap::from([("FAKE_LOGIN".to_string(), "reject".to_string())]);
        let login = Secret::new(json!({}));
        let error = discover_codex_models(
            &codex,
            Some(&login),
            &env,
            Deadline::after(Duration::from_secs(20)),
        )
        .unwrap_err();
        assert!(error.message.contains("invalid tokens"), "{error}");
        assert!(!error.transient, "a refused login is not retried");
    }

    #[cfg(unix)]
    #[test]
    fn a_codex_that_stops_reading_or_leaves_a_pipe_open_is_ended_at_the_deadline() {
        use std::os::unix::fs::PermissionsExt;
        let login = Secret::new(json!({"apiKey": "k".repeat(1 << 20)}));
        for (script, expected) in [
            ("exec sleep 30", "did not answer in time"),
            (
                "sleep 30 </dev/null >/dev/null &",
                "exited before answering",
            ),
            (
                "while :; do echo '{\"method\":\"noise\"}'; done",
                "did not answer in time",
            ),
        ] {
            let bin = tempfile::tempdir().unwrap();
            let codex = bin.path().join("codex");
            std::fs::write(&codex, format!("#!/bin/sh\n{script}\n")).unwrap();
            std::fs::set_permissions(&codex, std::fs::Permissions::from_mode(0o755)).unwrap();
            let started = std::time::Instant::now();
            let error = discover_codex_models(
                &codex.to_string_lossy(),
                Some(&login),
                &HashMap::new(),
                Deadline::after(Duration::from_secs(1)),
            )
            .unwrap_err();
            assert!(
                error.transient && error.message.contains(expected),
                "{script}: {error}"
            );
            assert!(started.elapsed() < Duration::from_secs(15), "{script}");
        }
    }

    #[test]
    fn discovery_home_guard_removes_the_home_on_error() {
        let path = std::env::temp_dir().join(format!(
            "cairn-codex-discovery-cleanup-test-{}",
            uuid::Uuid::new_v4()
        ));
        let forced_error = (|| -> Result<(), String> {
            let home = DiscoveryHome(path.clone());
            std::fs::create_dir_all(&home.0).map_err(|error| error.to_string())?;
            std::fs::write(home.0.join("config.toml"), "[features]\n")
                .map_err(|error| error.to_string())?;
            Err("forced discovery failure".to_string())
        })();
        assert!(forced_error.is_err());
        assert!(!path.exists(), "the discovery home survived an error");
    }

    #[test]
    fn cache_refresh_falls_back_to_published_cache_on_transient_failure() {
        let result = resolve_cache_refresh(
            Err("Codex model/list did not produce models_cache.json".to_string()),
            true,
        );
        assert!(
            result.is_ok(),
            "a transient discovery failure must not fail closed when a published cache exists"
        );
    }

    #[test]
    fn cache_refresh_fails_closed_when_no_cache_was_ever_published() {
        let result = resolve_cache_refresh(Err("model/list unavailable".to_string()), false);
        assert_eq!(result, Err("model/list unavailable".to_string()));
    }
}
