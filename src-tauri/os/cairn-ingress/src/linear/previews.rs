use std::collections::BTreeSet;

use cairn_common::executor_protocol::CellCommandClass;
use cairn_common::security::sanitize::RedactionPolicy;
use cairn_common::security::Sanitizer;
use cairn_common::shell_words::{is_assignment, is_reserved_prefix, simple_commands, Piece};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::ledger;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::storage::tool_calls::{self, CallStatus, StoredPayload, ToolCall, Verb};
use cairn_uri::CairnResource;
use serde_json::{json, Value};

use super::store::{self, now};

const EVERY_SECS: i64 = 15;
const SETTLED_MAX_AGE_MS: i64 = 120_000;
const CALLS_READ: usize = 5;
const NAMED_FILES: usize = 3;
const MAX_NAME_CHARS: usize = 80;

const RECORDS: &str = "project records";
const CHECKS: &str = "checks";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Preview {
    action: &'static str,
    parameter: String,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Derived {
    Say(Preview),
    LookOlder,
    Quiet,
}

fn say(action: &'static str, parameter: impl Into<String>) -> Derived {
    Derived::Say(Preview {
        action,
        parameter: parameter.into(),
    })
}

impl Preview {
    fn content(&self) -> Option<Value> {
        let policy = RedactionPolicy::default();
        let clean = Sanitizer::structural(&policy).text(&self.parameter) == self.parameter;
        clean.then(
            || json!({ "type": "action", "action": self.action, "parameter": self.parameter }),
        )
    }
}

#[derive(Default)]
struct Places {
    files: BTreeSet<String>,
    unnamed: usize,
    others: BTreeSet<&'static str>,
}

// WHY: Linear's audience is wider than Cairn's. A file's own name is the only text a payload
// contributes to a preview; every other word is fixed here.
fn file_name(path: &str) -> Option<String> {
    let plain = |c: char| c.is_ascii_alphanumeric() || "._-".contains(c);
    let relative = !path.starts_with(['/', '~', '\\']) && !path.split('/').any(|part| part == "..");
    let name = path.trim_end_matches('/').rsplit('/').next()?;
    (relative
        && !matches!(name, "" | ".")
        && name.len() <= MAX_NAME_CHARS
        && name.chars().all(plain))
    .then(|| name.to_string())
}

fn record_name(identity: &str) -> &'static str {
    let named = match identity.strip_prefix("cairn:~/") {
        Some(name) => Some(name.to_string()),
        None => match cairn_uri::parse_uri(identity) {
            Some(
                CairnResource::NodeArtifact { name, .. } | CairnResource::TaskArtifact { name, .. },
            ) => name,
            Some(CairnResource::JobTodos { .. }) => Some("todos".into()),
            _ => None,
        },
    };
    match named.as_deref() {
        Some("plan") => "plan",
        Some("report") => "report",
        Some("create-pr") => "pull request",
        Some("todos") => "todos",
        _ => RECORDS,
    }
}

fn identity(target: &str) -> &str {
    target.split(['?', '#']).next().unwrap_or_default()
}

fn speaks_in_linear(target: &str) -> bool {
    let path = format!("{}/", identity(target).to_ascii_lowercase());
    path.starts_with("cairn:") && path.contains("/channels/linear/")
}

impl Places {
    fn add(&mut self, target: &str) {
        let identity = identity(target.trim());
        if let Some(path) = identity.strip_prefix("file:") {
            match file_name(path) {
                Some(name) => {
                    self.files.insert(name);
                }
                None => self.unnamed += 1,
            }
        } else if identity.starts_with("http://") || identity.starts_with("https://") {
            self.others.insert("web");
        } else {
            self.others.insert(record_name(identity));
        }
    }

    fn phrase(self) -> Option<String> {
        let count = self.files.len() + self.unnamed;
        let mut parts: Vec<String> = match count {
            0 => Vec::new(),
            _ if self.unnamed == 0 && count <= NAMED_FILES => self.files.into_iter().collect(),
            1 => vec!["a file".into()],
            _ => vec![format!("{count} files")],
        };
        parts.extend(self.others.into_iter().map(str::to_string));
        (!parts.is_empty()).then(|| parts.join(", "))
    }
}

fn placed<'a>(action: &'static str, targets: impl Iterator<Item = &'a str>) -> Derived {
    let mut places = Places::default();
    targets.for_each(|target| places.add(target));
    places
        .phrase()
        .map_or(Derived::LookOlder, |phrase| say(action, phrase))
}

fn search_scope(item: &Value) -> &'static str {
    if item["scope"].as_str() == Some("web") {
        "web"
    } else if ["pattern", "ast", "glob"]
        .iter()
        .any(|key| item[*key].is_string())
        || item["scope"].as_str() == Some("files")
    {
        "codebase"
    } else {
        RECORDS
    }
}

fn program_class(words: &[&str]) -> Option<&'static str> {
    let program = words.first()?.rsplit('/').next()?;
    let script = match (program, words.get(1).copied()) {
        ("git" | "jj", _) => return Some("git"),
        ("eslint" | "oxlint" | "biome" | "ruff" | "prettier" | "rustfmt", _)
        | ("cargo", Some("fmt")) => return Some("lint"),
        ("pytest", _) | ("go", Some("test")) => return Some("tests"),
        ("make" | "swift" | "xcodebuild", Some(script)) => script,
        ("bun" | "npm" | "pnpm" | "yarn", Some("run")) => words.get(2).copied()?,
        ("bun" | "npm" | "pnpm" | "yarn", Some(script)) => script,
        _ => return None,
    };
    match script.trim_start_matches("check:").split(':').next()? {
        "test" => Some("tests"),
        "build" => Some("build"),
        "lint" | "fmt" | "format" => Some("lint"),
        "typecheck" => Some("typecheck"),
        _ => None,
    }
}

fn command_class(command: &str) -> &'static str {
    match CellCommandClass::classify(command) {
        CellCommandClass::ReleaseBuild | CellCommandClass::Build => "build",
        CellCommandClass::CargoClippy => "lint",
        CellCommandClass::CargoTest if command.contains("test") => "tests",
        CellCommandClass::CargoTest => "build",
        CellCommandClass::CargoCheck | CellCommandClass::Typecheck => "typecheck",
        CellCommandClass::Vitest => "tests",
        CellCommandClass::Other => simple_commands(command)
            .into_iter()
            .flatten()
            .find_map(|piece| {
                let Piece::Command(words) = piece else {
                    return None;
                };
                let words: Vec<&str> = words
                    .iter()
                    .skip_while(|word| is_assignment(word) || is_reserved_prefix(word))
                    .map(|word| word.text.as_str())
                    .collect();
                program_class(&words)
            })
            .unwrap_or("command"),
    }
}

fn run_class(item: &Value) -> Option<&'static str> {
    if !item["waitFor"].is_null() {
        return None;
    }
    Some(item["command"].as_str().map_or("command", command_class))
}

pub(super) fn derive(verb: Verb, payload: &Value) -> Derived {
    if payload["js"].is_string() {
        return match verb {
            Verb::Read => say("Reading", RECORDS),
            _ => say("Running", "command"),
        };
    }
    let items = payload[verb.items_key()]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    let classes = |classes: BTreeSet<&'static str>, action| {
        if classes.is_empty() {
            Derived::LookOlder
        } else {
            say(action, Vec::from_iter(classes).join(", "))
        }
    };
    match verb {
        Verb::Read => placed("Reading", items.iter().filter_map(Value::as_str)),
        Verb::Write => {
            let targets: Vec<&str> = items
                .iter()
                .filter_map(|item| item["target"].as_str())
                .collect();
            if targets.iter().any(|target| speaks_in_linear(target)) {
                return Derived::Quiet;
            }
            placed("Editing", targets.into_iter())
        }
        Verb::Search => classes(items.iter().map(search_scope).collect(), "Searching"),
        Verb::Run if items.iter().any(|item| item["waitFor"]["kind"] == "checks") => {
            say("Waiting on", CHECKS)
        }
        Verb::Run => classes(items.iter().filter_map(run_class).collect(), "Running"),
    }
}

async fn derive_call(db: &LocalDb, call: &ToolCall) -> Result<Derived, String> {
    let Some(verb) = Verb::of_tool(&call.verb).filter(|_| call.status != CallStatus::Refused)
    else {
        return Ok(Derived::LookOlder);
    };
    Ok(match &call.payload {
        StoredPayload::Stored(payload) => derive(verb, payload),
        StoredPayload::OnBatch(request_id) => match ledger::load_payload(db, request_id).await? {
            ledger::StoredPayload::Stored { payload, .. } => {
                let payload = serde_json::to_value(payload).map_err(|error| error.to_string())?;
                derive(verb, &payload)
            }
            _ => Derived::LookOlder,
        },
        StoredPayload::OverCap
        | StoredPayload::CarriedCredential
        | StoredPayload::Quarantined(_) => Derived::LookOlder,
    })
}

async fn current(db: &LocalDb, issue_id: &str) -> Result<Option<Preview>, String> {
    let jobs = db
        .query_all(
            "SELECT id, open_cairn_waits > 0 OR head_turn = 'running' FROM jobs
              WHERE issue_id = ?1 AND status NOT IN ('complete', 'failed', 'cancelled')
                AND (head_turn = 'running' OR open_cairn_waits > 0 OR open_check_requests > 0)",
            (issue_id.to_string(),),
            |row| Ok((row.text(0)?, row.i64(1)? != 0)),
        )
        .await
        .map_err(|error| error.to_string())?;
    let (working, on_checks): (Vec<_>, Vec<_>) =
        jobs.into_iter().partition(|(_, working)| *working);
    if working.is_empty() {
        return Ok((!on_checks.is_empty()).then(|| Preview {
            action: "Waiting on",
            parameter: CHECKS.into(),
        }));
    }
    let mut calls = Vec::new();
    for (job_id, _) in &working {
        let recent = tool_calls::recent(db, job_id, CALLS_READ).await;
        calls.extend(recent.map_err(|error| error.to_string())?);
    }
    calls.sort_by_key(|call| std::cmp::Reverse((call.received_ms, call.number)));
    let oldest = now() * 1000 - SETTLED_MAX_AGE_MS;
    for call in calls
        .iter()
        .filter(|call| call.status == CallStatus::Open || call.received_ms >= oldest)
    {
        match derive_call(db, call).await? {
            Derived::Say(preview) => return Ok(Some(preview)),
            Derived::Quiet => return Ok(None),
            Derived::LookOlder => {}
        }
    }
    Ok(None)
}

pub(super) async fn still_current(
    db: &LocalDb,
    session_id: &str,
    queued: &str,
) -> Result<bool, String> {
    let Some(issue_id) = store::previewed_issue(db, session_id).await? else {
        return Ok(false);
    };
    let content = current(db, &issue_id)
        .await?
        .and_then(|preview| preview.content());
    Ok(content.is_some() && content == serde_json::from_str(queued).ok())
}

pub(super) async fn too_soon(db: &LocalDb, session_id: &str) -> Result<bool, String> {
    let sent = store::preview_sent_at(db, session_id).await?;
    Ok(sent.is_some_and(|at| (0..EVERY_SECS).contains(&(now() - at))))
}

pub async fn reconcile(orch: &Orchestrator) -> Result<(), String> {
    let db = &orch.db.local;
    let due = db
        .query_all(
            "SELECT s.id, s.project_id, s.issue_id
               FROM linear_sessions s
               JOIN project_linear_connections c ON c.project_id = s.project_id AND c.status = 'connected'
               JOIN issues i ON i.id = s.issue_id
              WHERE s.stopped_at IS NULL AND i.status NOT IN ('merged', 'closed', 'done', 'failed')
                AND NOT EXISTS (SELECT 1 FROM linear_outbound o
                                 WHERE o.session_id = s.id AND o.created_at > ?1)",
            (now() - EVERY_SECS,),
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
        )
        .await
        .map_err(|error| error.to_string())?;
    let mut queued = false;
    for (session_id, project_id, issue_id) in due {
        let content = current(db, &issue_id)
            .await?
            .and_then(|preview| preview.content());
        if let Some(content) = content {
            queued |=
                store::replace_preview(db, &project_id, &session_id, &issue_id, &content).await?;
        }
    }
    if queued {
        orch.linear.notify_outbound();
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn phrase(verb: Verb, payload: Value) -> String {
        match derive(verb, &payload) {
            Derived::Say(preview) => format!("{} {}", preview.action, preview.parameter),
            other => format!("{other:?}"),
        }
    }

    #[test]
    fn reads_and_writes_name_files_or_coarse_records_only() {
        for (targets, expected) in [
            (json!(["file:src/lib.rs?grep=hunter2"]), "lib.rs"),
            (json!(["file:src/lib.rs", "cairn:~/plan"]), "lib.rs, plan"),
            (json!(["file:a", "file:b", "file:c", "file:d"]), "4 files"),
            (json!(["file:/Users/ada/acme-merger.txt"]), "a file"),
            (json!(["file:~/acme-merger.txt"]), "a file"),
            (json!(["file:../acme-merger.txt"]), "a file"),
            (json!(["file:C:\\acme-merger.txt"]), "a file"),
            (json!(["file:notes/for acme.txt"]), "a file"),
            (json!(["file:src/a.rs", "file:/etc/passwd"]), "2 files"),
            (json!(["https://intranet.acme.test/?token=x"]), "web"),
            (json!(["cairn://p/acme/7/1/builder/report"]), "report"),
            (json!(["cairn://p/acme/7/1/builder/todos"]), "todos"),
            (json!(["cairn:~/create-pr"]), "pull request"),
            (json!(["cairn://p/acme/t/plan"]), RECORDS),
            (json!(["cairn://db?sql=SELECT secret FROM users"]), RECORDS),
            (json!(["hunter2"]), RECORDS),
        ] {
            assert_eq!(
                phrase(Verb::Read, json!({ "paths": targets.clone() })),
                format!("Reading {expected}"),
                "{targets}"
            );
            let changes: Vec<Value> = targets
                .as_array()
                .unwrap()
                .iter()
                .map(|target| json!({ "target": target, "mode": "patch", "payload": { "content": "hunter2" } }))
                .collect();
            assert_eq!(
                phrase(
                    Verb::Write,
                    json!({ "changes": changes, "commit_msg": "hunter2" })
                ),
                format!("Editing {expected}")
            );
        }
    }

    #[test]
    fn searches_name_their_scope_and_never_their_words() {
        for (item, expected) in [
            (
                json!({ "pattern": "hunter2", "path": "/srv/acme" }),
                "codebase",
            ),
            (json!({ "glob": "acme/**" }), "codebase"),
            (json!({ "query": "acme merger", "scope": "web" }), "web"),
            (json!({ "query": "acme merger" }), RECORDS),
        ] {
            assert_eq!(
                phrase(Verb::Search, json!({ "items": [item] })),
                format!("Searching {expected}")
            );
        }
    }

    #[test]
    fn commands_are_named_by_class_and_never_quoted() {
        for (command, expected) in [
            ("cargo nextest run -p acme", "tests"),
            ("cargo build", "build"),
            ("cd /srv/acme && bun run test:api", "tests"),
            ("bun test hunter2.test.ts", "tests"),
            ("bun run check:lint", "lint"),
            ("cargo clippy", "lint"),
            ("cargo fmt", "lint"),
            ("bun run typecheck", "typecheck"),
            (
                "TOKEN=hunter2 git push https://ada:hunter2@acme.test",
                "git",
            ),
            (
                "curl -H 'Authorization: Bearer hunter2' acme.test",
                "command",
            ),
            ("echo 'unterminated hunter2", "command"),
        ] {
            assert_eq!(
                phrase(
                    Verb::Run,
                    json!({ "commands": [{ "command": command, "description": "hunter2" }] })
                ),
                format!("Running {expected}"),
                "{command}"
            );
        }
        let run = |commands: Value| phrase(Verb::Run, json!({ "commands": commands }));
        assert_eq!(
            run(
                json!([{ "waitFor": { "kind": "checks", "ref": "cairn:~/checks/1", "on": "verdict" } }])
            ),
            "Waiting on checks"
        );
        assert_eq!(
            run(json!([{ "waitFor": { "duration": "5m" } }])),
            "LookOlder"
        );
        assert_eq!(
            run(
                json!([{ "code": "print('hunter2')", "interpreter": "python" }, { "command": "git status" }])
            ),
            "Running command, git"
        );
        assert_eq!(
            phrase(Verb::Run, json!({ "js": "cairn.read('hunter2')" })),
            "Running command"
        );
    }

    #[test]
    fn a_write_to_linear_is_not_described_in_linear() {
        for target in [
            "cairn:@/channels/linear/sessions/3",
            "cairn://p/acme/channels/linear/sessions/3?x=1",
            "cairn://p/acme/channels/linear",
        ] {
            let payload =
                json!({ "changes": [{ "target": "file:src/lib.rs" }, { "target": target }] });
            assert_eq!(derive(Verb::Write, &payload), Derived::Quiet, "{target}");
        }
    }

    #[test]
    fn a_preview_the_sanitizer_would_change_is_not_sent() {
        let preview = |parameter: &str| Preview {
            action: "Reading",
            parameter: parameter.into(),
        };
        assert!(preview("lib.rs").content().is_some());
        assert!(preview("password=hunter2hunter2").content().is_none());
    }
}
