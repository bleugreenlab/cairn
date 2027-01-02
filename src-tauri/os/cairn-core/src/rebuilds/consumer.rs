use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use cairn_common::executor_protocol::{
    AdoptedTreeMeasurement, CellCommandClass, CommandResourceIdentity, ProcessTreeAdoption,
    ProcessTreeAdoptionChange, ProcessTreeAdoptionOutcome, ResourceReservation,
    COMMAND_RESOURCE_IDENTITY_VERSION,
};
use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use cairn_common::requests::{
    RequestAcceptance, RequestAttemptOutcome, RequestFilter, RequestKind, RequestState,
};
use cairn_db::storage::rebuilds::{
    self as ledger, ActorUnload, FrozenReport, LaunchIntent, MigrationRef, RebuildRecord,
    UpdateLaunch, UpdateSettlement,
};
use cairn_db::storage::requests as request_store;
use cairn_platform::stack::BoxFuture;
use serde_json::{json, Value};

use super::{ActorJob, ActorState, RebuildIngest};
use crate::operator_requests::registry::{
    ActorFacts, ConsumerReport, ExecutorTarget, RequestConsumer,
};
use crate::operator_requests::{recover_claimed_request, AcceptedRequestContext};
use crate::orchestrator::Orchestrator;
use crate::updates::UpdateInstall;
use cairn_core_base::storage::RowExt;
use cairn_domain::commit_refusal::CommitRefusal;

#[doc(hidden)]
pub const ACTOR_LABEL: &str = "computer.cairn.rebuild";
// WHY: The script argument identifies the attempt in launchd; every attempt shares the same Bun path.
#[doc(hidden)]
pub const ACTOR_SCRIPT: &str = "rebuild.js";
#[doc(hidden)]
pub const KIND: &str = "rebuild";
const ACTOR: &str = "devops.rebuild";
#[doc(hidden)]
pub const COMPILE_CHECK: &str = "rust-tests";
const VERIFY_TIMEOUT_SECONDS: u64 = 600;
// WHY: polling rather than a filesystem watch: a watch would follow an unchecked pathname, and
// actor death leaves no final filesystem event.
const RECONCILE_INTERVAL: Duration = Duration::from_secs(2);
const SNAPSHOT_EXPIRY_INTERVAL: Duration = Duration::from_secs(60 * 60);
const DATABASE_BACKUP_TTL: Duration = Duration::from_secs(5 * 60);
#[doc(hidden)]
pub const INCOMING: &str = "incoming";
#[doc(hidden)]
pub const UPDATE_PAYLOAD: &str = "update.app.tar.gz";

static INSTALLED: std::sync::OnceLock<Arc<RebuildConsumer>> = std::sync::OnceLock::new();

pub(crate) fn installed() -> Option<Arc<RebuildConsumer>> {
    INSTALLED.get().cloned()
}

// WHY: Dispatch depends on live proof that nested Seatbelt protects the rebuild write floor.
#[doc(hidden)]
pub const MACOS_FLOOR_PROVEN: bool = true;
pub(crate) const FLOOR_REFUSAL: &str = "rebuild dispatch is held: the protected ~/.cairn/rebuilds write floor (cairn/6384) has no live proof yet. `rebuild_floor_refuses_child_writes_even_after_an_approved_crossing_live` and `rebuild_floor_protects_relocated_roots_and_their_ancestors_live` must pass from an unconfined macOS terminal, with the summary posted on cairn/6384, before a request can launch the rebuild actor";

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

#[doc(hidden)]
pub fn rebuild_id(attempt_id: &str) -> String {
    format!("req-{attempt_id}")
}

fn receipt_id(attempt_id: &str) -> String {
    format!("rebuild:{attempt_id}")
}

fn full_commit(value: &str) -> bool {
    value.len() == 40
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

#[doc(hidden)]
pub trait Launchd: Send + Sync {
    fn state<'a>(&'a self) -> BoxFuture<'a, ActorJob>;
    fn bootstrap<'a>(&'a self, plist: &'a Path) -> BoxFuture<'a, Result<(), String>>;
    fn bootout<'a>(&'a self) -> BoxFuture<'a, Result<(), String>>;
}

#[cfg(target_os = "macos")]
struct GuiDomain;

#[cfg(target_os = "macos")]
fn gui_domain() -> String {
    // SAFETY: getuid has no preconditions.
    format!("gui/{}", unsafe { libc::getuid() })
}

#[cfg(target_os = "macos")]
async fn launchctl(verb: &str, args: &[std::ffi::OsString]) -> Result<(), String> {
    let mut command = cairn_common::spawn::tokio_command("/bin/launchctl");
    command.arg(verb).args(args).kill_on_drop(true);
    match tokio::time::timeout(Duration::from_secs(30), command.output()).await {
        Ok(Ok(output)) if output.status.success() => Ok(()),
        Ok(Ok(output)) => Err(format!(
            "launchctl {verb} exited {:?}: {}",
            output.status.code(),
            String::from_utf8_lossy(&output.stderr).trim()
        )),
        Ok(Err(error)) => Err(format!("launchctl {verb} could not run: {error}")),
        Err(_) => Err(format!("launchctl {verb} did not answer within 30 seconds")),
    }
}

#[cfg(target_os = "macos")]
impl Launchd for GuiDomain {
    fn state<'a>(&'a self) -> BoxFuture<'a, ActorJob> {
        Box::pin(super::actor_state())
    }

    fn bootstrap<'a>(&'a self, plist: &'a Path) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move { launchctl("bootstrap", &[gui_domain().into(), plist.into()]).await })
    }

    fn bootout<'a>(&'a self) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            launchctl(
                "bootout",
                &[format!("{}/{ACTOR_LABEL}", gui_domain()).into()],
            )
            .await
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct Source {
    pub project_id: String,
    pub project_key: String,
    pub checkout: PathBuf,
    pub main_commit: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[doc(hidden)]
pub struct CommitsSince {
    pub count: usize,
    pub capped: bool,
    pub recent: Vec<(String, String)>,
}

#[doc(hidden)]
pub trait SourceStore: Send + Sync {
    fn resolve<'a>(&'a self, orch: &'a Orchestrator) -> BoxFuture<'a, Result<Source, String>>;
    fn resolve_commit<'a>(
        &'a self,
        orch: &'a Orchestrator,
        source: &'a Source,
        revision: &'a str,
    ) -> BoxFuture<'a, Result<String, CommitRefusal>>;
    fn contains<'a>(
        &'a self,
        orch: &'a Orchestrator,
        source: &'a Source,
        ancestor: &'a str,
        descendant: &'a str,
    ) -> BoxFuture<'a, Result<bool, String>>;
    fn commits_since<'a>(
        &'a self,
        orch: &'a Orchestrator,
        source: &'a Source,
        running: &'a str,
    ) -> BoxFuture<'a, Result<CommitsSince, String>>;
    fn signing_identity<'a>(
        &'a self,
        orch: &'a Orchestrator,
        source: &'a Source,
        commit: &'a str,
    ) -> BoxFuture<'a, Result<String, String>>;
    fn object_repository<'a>(
        &'a self,
        orch: &'a Orchestrator,
        source: &'a Source,
    ) -> BoxFuture<'a, Result<PathBuf, String>>;
}

struct ProjectStores;

#[doc(hidden)]
pub fn signing_identity_at(object_repository: &Path, commit: &str) -> Result<String, String> {
    const TAURI_CONF: &str = "src-tauri/tauri.conf.json";
    let bytes = cairn_core_base::git::file_at_commit(
        object_repository.to_path_buf(),
        commit.to_string(),
        TAURI_CONF,
    )?
    .ok_or_else(|| format!("{TAURI_CONF} is absent at {commit}"))?;
    let text = String::from_utf8(bytes)
        .map_err(|error| format!("{TAURI_CONF} at {commit} is not UTF-8: {error}"))?;
    signing_identity_of(&text)
}

#[doc(hidden)]
pub fn signing_identity_of(tauri_conf: &str) -> Result<String, String> {
    let value: Value = serde_json::from_str(tauri_conf)
        .map_err(|error| format!("tauri.conf.json is unreadable: {error}"))?;
    match value["bundle"]["macOS"]["signingIdentity"].as_str() {
        Some(identity) if !identity.trim().is_empty() && identity != "-" => Ok(identity.into()),
        _ => Err("tauri.conf.json names no Developer ID signing identity".into()),
    }
}

pub(crate) const CAIRN_BUNDLE_IDENTIFIER: &str = "com.cairn.desktop";

#[doc(hidden)]
pub fn builds_cairn(tauri_conf: &str) -> bool {
    serde_json::from_str::<Value>(tauri_conf)
        .is_ok_and(|value| value["identifier"].as_str() == Some(CAIRN_BUNDLE_IDENTIFIER))
}

impl SourceStore for ProjectStores {
    fn resolve<'a>(&'a self, orch: &'a Orchestrator) -> BoxFuture<'a, Result<Source, String>> {
        Box::pin(async move {
            let projects = orch
                .db
                .local
                .query_all(
                    "SELECT id,key,repo_path FROM projects WHERE is_workspace=0 ORDER BY key"
                        .to_string(),
                    (),
                    |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
                )
                .await
                .map_err(|error| format!("projects are unreadable: {error}"))?;
            let mut found = Vec::new();
            for (id, key, repo) in projects {
                let conf = Path::new(&repo).join("src-tauri").join("tauri.conf.json");
                let Ok(text) = tokio::fs::read_to_string(&conf).await else {
                    continue;
                };
                if builds_cairn(&text) {
                    found.push((id, key, PathBuf::from(repo)));
                }
            }
            let (project_id, project_key, checkout) = match found.len() {
                1 => found.remove(0),
                0 => return Err(format!("no project on this install builds Cairn (no checkout's src-tauri/tauri.conf.json has identifier {CAIRN_BUNDLE_IDENTIFIER:?})")),
                _ => return Err(format!(
                    "several projects build Cairn ({}); the rebuild source is ambiguous",
                    found.iter().map(|(_, key, _)| key.as_str()).collect::<Vec<_>>().join(", ")
                )),
            };
            let main =
                crate::runs::branch::resolve_for_project_read(orch, &project_id, "main").await?;
            Ok(Source {
                project_id,
                project_key,
                checkout,
                main_commit: main.commit_id,
            })
        })
    }

    fn resolve_commit<'a>(
        &'a self,
        orch: &'a Orchestrator,
        source: &'a Source,
        revision: &'a str,
    ) -> BoxFuture<'a, Result<String, CommitRefusal>> {
        Box::pin(async move {
            crate::runs::branch::resolve_project_commit(orch, &source.project_id, revision).await
        })
    }

    fn contains<'a>(
        &'a self,
        orch: &'a Orchestrator,
        source: &'a Source,
        ancestor: &'a str,
        descendant: &'a str,
    ) -> BoxFuture<'a, Result<bool, String>> {
        Box::pin(async move {
            let store =
                crate::runs::branch::resolve_for_project_read(orch, &source.project_id, "main")
                    .await?;
            cairn_vcs::history::contains(&store.repository_path, ancestor, descendant)
                .await
                .map_err(|error| error.to_string())
        })
    }

    fn commits_since<'a>(
        &'a self,
        orch: &'a Orchestrator,
        source: &'a Source,
        running: &'a str,
    ) -> BoxFuture<'a, Result<CommitsSince, String>> {
        Box::pin(async move {
            let store =
                crate::runs::branch::resolve_for_project_read(orch, &source.project_id, "main")
                    .await?;
            let limit = Duration::from_secs(5);
            let ancestry = cairn_vcs::history::ancestry(
                &store.repository_path,
                running,
                &source.main_commit,
                500,
                limit,
            )
            .await
            .map_err(|error| error.to_string())?;
            let page = cairn_vcs::history::log(
                &store.repository_path,
                cairn_vcs::history::LogQuery {
                    to: source.main_commit.clone(),
                    from: Some(running.to_string()),
                    path: None,
                    limit: 20,
                    offset: 0,
                },
                limit,
            )
            .await
            .map_err(|error| error.to_string())?;
            Ok(CommitsSince {
                count: ancestry.ahead.count,
                capped: ancestry.ahead.capped,
                recent: page
                    .entries
                    .iter()
                    .map(|entry| (entry.commit_id.clone(), entry.subject().to_string()))
                    .collect(),
            })
        })
    }

    fn signing_identity<'a>(
        &'a self,
        orch: &'a Orchestrator,
        source: &'a Source,
        commit: &'a str,
    ) -> BoxFuture<'a, Result<String, String>> {
        Box::pin(async move {
            let store =
                crate::runs::branch::resolve_for_project_read(orch, &source.project_id, "main")
                    .await?;
            let commit = commit.to_string();
            tokio::task::spawn_blocking(move || {
                signing_identity_at(&store.object_repository_path, &commit)
            })
            .await
            .map_err(|error| format!("reading tauri.conf.json did not finish: {error}"))?
        })
    }

    fn object_repository<'a>(
        &'a self,
        orch: &'a Orchestrator,
        source: &'a Source,
    ) -> BoxFuture<'a, Result<PathBuf, String>> {
        Box::pin(async move {
            let store =
                crate::runs::branch::resolve_for_project_read(orch, &source.project_id, "main")
                    .await?;
            Ok(store.object_repository_path)
        })
    }
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct RebuildHost {
    pub home: PathBuf,
    pub rebuilds: PathBuf,
    pub launch_agents: PathBuf,
    pub app: Option<PathBuf>,
}

impl RebuildHost {
    fn bundled_actor(&self) -> Result<(PathBuf, PathBuf, PathBuf), String> {
        let app = self.app.clone().ok_or(
            "rebuild is unavailable: this runner is not running from an installed Cairn.app, so there is no bundled actor to stage",
        )?;
        let bun = app.join("Contents/MacOS/bun");
        let script = app.join("Contents/Resources/runtime/rebuild/rebuild.js");
        for path in [&bun, &script] {
            if !path.is_file() {
                return Err(format!(
                    "rebuild is unavailable: {} carries no {}",
                    app.display(),
                    path.strip_prefix(&app).unwrap_or(path).display()
                ));
            }
        }
        Ok((app, bun, script))
    }
}

#[doc(hidden)]
pub fn installed_bundle(exe: &Path) -> Option<PathBuf> {
    let macos = exe.parent()?;
    let contents = macos.parent()?;
    let bundle = contents.parent()?;
    (macos.file_name()? == "MacOS"
        && contents.file_name()? == "Contents"
        && bundle.extension()? == "app")
        .then(|| bundle.to_path_buf())
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct FactsInputs {
    pub source: Source,
    pub running_version: String,
    pub running_build_id: Option<String>,
    pub running_source_commit: Option<String>,
    pub running_booted_at: Option<i64>,
    pub commits_since: Result<CommitsSince, String>,
    pub checks: Vec<CheckResult>,
    pub build_seconds: Vec<i64>,
    pub signing_identity: Result<String, String>,
    pub database_backup: Value,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct CheckResult {
    pub check: String,
    pub platform: Option<String>,
    pub verdict: String,
    pub complete: bool,
    pub failure_kind: Option<String>,
    pub tests_ran: bool,
    pub commit: String,
    pub ran_at_ms: i64,
}

fn median(values: &[i64]) -> Option<i64> {
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    match sorted.len() {
        0 => None,
        n if n % 2 == 1 => Some(sorted[n / 2]),
        n => Some((sorted[n / 2 - 1] + sorted[n / 2]) / 2),
    }
}

#[doc(hidden)]
pub fn assemble_facts(inputs: FactsInputs, now: i64) -> ActorFacts {
    let checks: Vec<Value> = inputs
        .checks
        .iter()
        .map(|check| {
            json!({
                "check": check.check, "platform": check.platform, "verdict": check.verdict,
                "commit": check.commit, "ranAt": check.ran_at_ms / 1000,
            })
        })
        .collect();
    let compile = inputs
        .checks
        .iter()
        .zip(&checks)
        .filter(|(check, _)| {
            check.check == COMPILE_CHECK && check.platform.as_deref() == Some("linux")
        })
        .map(|(check, document)| {
            let mut document = document.clone();
            document["verdict"] = json!(if !check.complete || check.failure_kind.is_some() {
                "unknown"
            } else if check.tests_ran {
                "passed"
            } else if check.verdict == "failed" {
                "failed"
            } else {
                "unknown"
            });
            document
        })
        .collect::<Vec<_>>();
    let commits_since = match (&inputs.running_source_commit, &inputs.commits_since) {
        (None, _) => {
            json!({"unknown": "the running build carries no source commit (an unstamped build)"})
        }
        (Some(_), Ok(since)) => json!({
            "count": since.count, "capped": since.capped,
            "recent": since.recent.iter().map(|(commit, subject)| json!({"commit": commit, "subject": subject})).collect::<Vec<_>>(),
        }),
        (Some(_), Err(error)) => json!({"unknown": error}),
    };
    let expected = match median(&inputs.build_seconds) {
        Some(seconds) => {
            json!({"medianBuildSeconds": seconds, "samples": inputs.build_seconds.len()})
        }
        None => {
            json!({"unknown": "no rebuild has completed a build in the shared release tree yet"})
        }
    };
    let document = json!({
        "observedAt": now,
        "readiness": "builds only: check results and compile status are reported, never gated",
        "running": {
            "version": inputs.running_version, "buildId": inputs.running_build_id,
            "sourceCommit": inputs.running_source_commit, "bootedAt": inputs.running_booted_at,
        },
        "source": {"project": inputs.source.project_key, "projectId": inputs.source.project_id},
        "candidate": {"branch": "main", "commit": inputs.source.main_commit},
        "commitsSinceRunning": commits_since,
        "checks": checks,
        "compile": if compile.is_empty() { json!({"unknown": format!("no {COMPILE_CHECK} result on main")}) } else { Value::Array(compile) },
        "expectedDuration": expected,
        "signingIdentity": match &inputs.signing_identity { Ok(identity) => json!(identity), Err(error) => json!({"unknown": error}) },
        "databaseBackup": inputs.database_backup,
    });
    ActorFacts {
        upstream_contribution: None,
        upstream_contribution_open: None,
        document,
        running_version: Some(inputs.running_version),
        main_commit: Some(inputs.source.main_commit.clone()),
        candidate_commit: Some(inputs.source.main_commit),
        base_commit: None,
        policy_project_id: Some(inputs.source.project_id),
        drain: None,
        fenced_command: None,
    }
}

#[doc(hidden)]
pub fn decide_report(
    row: &RebuildRecord,
    launch: &LaunchIntent,
    actor: ActorState,
    at: i64,
) -> Option<FrozenReport> {
    let launched = launch.bootstrap_requested_at.is_some();
    if launched && !actor.actor_gone() {
        return None;
    }
    let last_phase = row.phases.last().map(|phase| phase.name.clone());
    let (outcome, detail) = match row.outcome.as_deref() {
        Some("done") if row.commit_built.as_deref() == Some(launch.commit.as_str()) => {
            (RequestAttemptOutcome::Done, None)
        }
        Some("done") => (
            RequestAttemptOutcome::Inconclusive,
            Some(format!(
                "the ledger reports done, but built {}, not the accepted {}",
                row.commit_built.as_deref().unwrap_or("no recorded commit"),
                launch.commit
            )),
        ),
        Some("failed") => (RequestAttemptOutcome::Failed, None),
        Some("rolled_back") => (RequestAttemptOutcome::RolledBack, None),
        Some("inconclusive") => (RequestAttemptOutcome::Inconclusive, None),
        Some("cancelled") => (RequestAttemptOutcome::Cancelled, None),
        Some(other) => (
            RequestAttemptOutcome::Failed,
            Some(format!("the ledger holds an unknown outcome {other}")),
        ),
        None if launched => (
            RequestAttemptOutcome::Failed,
            Some(format!(
                "the actor exited without an outcome during {}",
                last_phase.as_deref().unwrap_or("launch")
            )),
        ),
        None => (
            RequestAttemptOutcome::Failed,
            Some("the runner stopped before launching the actor".into()),
        ),
    };
    let built_commit = (outcome == RequestAttemptOutcome::Done).then(|| launch.commit.clone());
    let mut document = json!({
        "rebuild": format!("cairn://rebuilds/{}", row.id),
        "outcome": row.outcome, "summary": row.summary, "detail": detail,
        "lastPhase": last_phase, "launched": launched,
    });
    if !row.actor_unloads.is_empty() {
        document["removedDefinitions"] = json!(row
            .actor_unloads
            .iter()
            .map(describe_unload)
            .collect::<Vec<_>>());
    }
    Some(FrozenReport {
        receipt_id: receipt_id(&launch.attempt_id),
        document,
        outcome,
        settled: true,
        built_commit,
        frozen_at: at,
        acknowledged_at: None,
    })
}

fn describe_unload(unload: &ActorUnload) -> String {
    let owner = match &unload.owner {
        Some(owner) => format!("the actor of cairn://rebuilds/{owner}"),
        None => "a definition no request launched".into(),
    };
    let done = if unload.removed {
        "booted out".to_string()
    } else {
        format!(
            "could not be booted out: {}",
            unload.detail.as_deref().unwrap_or("no answer")
        )
    };
    format!(
        "the exited launchd job {} ({owner}; program {}; {}) {done}",
        unload.label,
        unload.program.as_deref().unwrap_or("not printed"),
        unload
            .last_exit
            .as_deref()
            .unwrap_or("no last exit printed"),
    )
}

fn escape_xml(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

#[doc(hidden)]
pub fn actor_plist(argv: &[String], env: &[(String, String)], log: &Path) -> String {
    let strings = argv
        .iter()
        .map(|value| format!("<string>{}</string>", escape_xml(value)))
        .collect::<String>();
    let environment = env
        .iter()
        .map(|(key, value)| {
            format!(
                "<key>{}</key><string>{}</string>",
                escape_xml(key),
                escape_xml(value)
            )
        })
        .collect::<String>();
    let log = escape_xml(&log.display().to_string());
    let exit_timeout = VERIFY_TIMEOUT_SECONDS + 5 * 60;
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?><!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd"><plist version="1.0"><dict><key>Label</key><string>{ACTOR_LABEL}</string><key>ProgramArguments</key><array>{strings}</array><key>EnvironmentVariables</key><dict>{environment}</dict><key>RunAtLoad</key><true/><key>ExitTimeOut</key><integer>{exit_timeout}</integer><key>StandardOutPath</key><string>{log}</string><key>StandardErrorPath</key><string>{log}</string></dict></plist>"#
    )
}

fn actor_env(home: &Path) -> Vec<(String, String)> {
    let mut env = vec![
        (
            "PATH".to_string(),
            cairn_common::toolchain_path::agent_shell_path(),
        ),
        ("CAIRN_HOME".to_string(), home.display().to_string()),
    ];
    for key in [
        "HOME",
        "USER",
        "LOGNAME",
        "SHELL",
        "TMPDIR",
        "LANG",
        "CAIRN_RUNNER_PORT",
    ] {
        if let Ok(value) = std::env::var(key) {
            env.push((key.to_string(), value));
        }
    }
    env
}

#[doc(hidden)]
pub fn create_private_dir(path: &Path) -> Result<(), String> {
    fs::create_dir_all(path)
        .map_err(|error| format!("could not create {}: {error}", path.display()))?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))
        .map_err(|error| format!("could not restrict {}: {error}", path.display()))
}

#[doc(hidden)]
pub fn write_private(path: &Path, bytes: &[u8], mode: u32) -> Result<(), String> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(mode)
        .open(path)
        .map_err(|error| format!("could not create {}: {error}", path.display()))?;
    file.write_all(bytes)
        .map_err(|error| format!("could not write {}: {error}", path.display()))
}

fn journal_refusal(root: &Path, id: &str, summary: &str) -> Result<(), String> {
    create_private_dir(root)?;
    let event = json!({
        "event": uuid::Uuid::new_v4().to_string(), "rebuild": id,
        "at": chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        "type": "outcome", "outcome": "failed", "summary": summary,
    });
    let path = root.join(format!("{id}.jsonl"));
    let mut file = OpenOptions::new()
        .append(true)
        .create(true)
        .mode(0o600)
        .open(&path)
        .map_err(|error| format!("could not open {}: {error}", path.display()))?;
    writeln!(file, "{event}")
        .map_err(|error| format!("could not write {}: {error}", path.display()))
}

#[doc(hidden)]
pub const CARGO_PHASES: [(&str, &str); 2] = [
    ("build", "bun run tauri build --bundles app"),
    (
        "voice-engine",
        "cargo build --locked --release -p cairn-voice",
    ),
];

fn is_cargo_phase(phase: &str) -> bool {
    CARGO_PHASES.iter().any(|(name, _)| *name == phase)
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct RebuildPhase {
    pub name: String,
    pub command: String,
    pub cargo: bool,
}

impl RebuildPhase {
    #[doc(hidden)]
    pub fn named(name: &str) -> Self {
        match CARGO_PHASES.iter().find(|(cargo, _)| *cargo == name) {
            Some((_, command)) => Self {
                name: name.into(),
                command: format!("rebuild {name}: {command}"),
                cargo: true,
            },
            None => Self {
                name: name.into(),
                command: format!("rebuild: {name}"),
                cargo: false,
            },
        }
    }

    #[doc(hidden)]
    pub fn class(&self) -> CellCommandClass {
        if self.cargo {
            CellCommandClass::ReleaseBuild
        } else {
            CellCommandClass::Other
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct DesiredAdoption {
    pub key: String,
    pub rebuild_id: String,
    pub attempt_id: String,
    pub phase: RebuildPhase,
    pub leader_pid: u32,
}

fn open_phase(row: &RebuildRecord) -> Option<RebuildPhase> {
    row.phases
        .iter()
        .rev()
        .find(|phase| phase.ended.is_none())
        .map(|open| RebuildPhase::named(&open.name))
}

#[doc(hidden)]
pub fn desired_adoption(job: &ActorJob, rows: &[RebuildRecord]) -> Option<DesiredAdoption> {
    if job.state != ActorState::Running {
        return None;
    }
    let leader_pid = job.pid?;
    rows.iter()
        .filter(|row| row.outcome.is_none())
        .filter_map(|row| {
            let (recorded_at, attempt_id) = match (&row.launch, &row.update) {
                (Some(launch), _) => (launch.recorded_at, launch.attempt_id.clone()),
                (None, Some(update)) => (update.recorded_at, row.id.clone()),
                (None, None) => return None,
            };
            let phase = open_phase(row)?;
            Some((
                recorded_at,
                DesiredAdoption {
                    key: format!("rebuild:{attempt_id}:{}", phase.name),
                    rebuild_id: row.id.clone(),
                    attempt_id,
                    phase,
                    leader_pid,
                },
            ))
        })
        .max_by_key(|(recorded_at, _)| *recorded_at)
        .map(|(_, desired)| desired)
}

fn phase_succeeded(rows: &[RebuildRecord], rebuild_id: &str, phase: &str) -> bool {
    rows.iter()
        .find(|row| row.id == rebuild_id)
        .and_then(|row| {
            row.phases
                .iter()
                .rev()
                .find(|candidate| candidate.name == phase && candidate.ended.is_some())
        })
        .is_some_and(|ended| ended.outcome.as_deref() == Some("ok"))
}

#[doc(hidden)]
pub fn release_build_identity() -> CommandResourceIdentity {
    CommandResourceIdentity {
        version: COMMAND_RESOURCE_IDENTITY_VERSION,
        key: format!("{ACTOR_LABEL}:release-build"),
        suite: None,
    }
}

#[doc(hidden)]
pub trait TreeAdopter: Send + Sync {
    fn generation(&self, orch: &Orchestrator) -> Option<u64>;
    fn adopted_keys(&self, orch: &Orchestrator) -> Vec<String>;
    fn reservation<'a>(
        &'a self,
        orch: &'a Orchestrator,
        identity: &'a CommandResourceIdentity,
    ) -> BoxFuture<'a, Option<ResourceReservation>>;
    fn change<'a>(
        &'a self,
        orch: &'a Orchestrator,
        generation: u64,
        change: ProcessTreeAdoptionChange,
    ) -> BoxFuture<'a, Result<ProcessTreeAdoptionOutcome, String>>;
    fn observe<'a>(
        &'a self,
        orch: &'a Orchestrator,
        identity: &'a CommandResourceIdentity,
        measured: &'a AdoptedTreeMeasurement,
        succeeded: bool,
    ) -> BoxFuture<'a, ()>;
}

struct ColocatedExecutor;

impl TreeAdopter for ColocatedExecutor {
    fn generation(&self, orch: &Orchestrator) -> Option<u64> {
        orch.fleet.colocated_generation()
    }
    fn adopted_keys(&self, orch: &Orchestrator) -> Vec<String> {
        orch.fleet.colocated_adopted_keys(ACTOR_LABEL)
    }
    fn reservation<'a>(
        &'a self,
        orch: &'a Orchestrator,
        identity: &'a CommandResourceIdentity,
    ) -> BoxFuture<'a, Option<ResourceReservation>> {
        Box::pin(async move {
            orch.fleet
                .colocated_release_build_reservation(orch.db.local.clone(), identity)
                .await
        })
    }
    fn change<'a>(
        &'a self,
        orch: &'a Orchestrator,
        generation: u64,
        change: ProcessTreeAdoptionChange,
    ) -> BoxFuture<'a, Result<ProcessTreeAdoptionOutcome, String>> {
        Box::pin(async move {
            orch.fleet
                .change_process_tree_adoption(generation, change)
                .await
        })
    }
    fn observe<'a>(
        &'a self,
        orch: &'a Orchestrator,
        identity: &'a CommandResourceIdentity,
        measured: &'a AdoptedTreeMeasurement,
        succeeded: bool,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            orch.fleet
                .observe_adopted_release(orch.db.local.clone(), identity, measured, succeeded)
                .await;
        })
    }
}

#[derive(Default)]
struct AdoptionAsks {
    asked: Option<String>,
    last_ask: Option<(u64, i64, u32)>,
}

#[doc(hidden)]
pub const ADOPT_RETRY_MS: i64 = 30_000;
const ADOPT_RETRY_MAX_MS: i64 = 600_000;

fn adoption_key_parts(key: &str) -> Option<(&str, &str)> {
    key.strip_prefix("rebuild:")?.rsplit_once(':')
}

#[doc(hidden)]
pub struct RebuildConsumer {
    pub host: RebuildHost,
    pub ingest: RebuildIngest,
    concluded: tokio::sync::Mutex<std::collections::HashSet<String>>,
    launchd: Arc<dyn Launchd>,
    source: Arc<dyn SourceStore>,
    pub adopter: Arc<dyn TreeAdopter>,
    dispatch_enabled: bool,
    // WHY: Dispatch and reconciliation share this lock across the claim so a rowless in-flight claim is not recovered as abandoned.
    serial: Arc<tokio::sync::Mutex<()>>,
    adoption: tokio::sync::Mutex<AdoptionAsks>,
    adopt_retry_ms: i64,
    snapshots_expired_at: std::sync::Mutex<Option<std::time::Instant>>,
    database_backup: tokio::sync::Mutex<
        Option<(
            std::time::Instant,
            Vec<cairn_config::storage::BackupDestination>,
            Value,
        )>,
    >,
}

impl RebuildConsumer {
    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn for_test(
        host: RebuildHost,
        launchd: Arc<dyn Launchd>,
        source: Arc<dyn SourceStore>,
    ) -> Self {
        Self::new(host, launchd, source)
    }

    pub(crate) fn new(
        host: RebuildHost,
        launchd: Arc<dyn Launchd>,
        source: Arc<dyn SourceStore>,
    ) -> Self {
        Self {
            ingest: RebuildIngest::new(host.rebuilds.clone()),
            concluded: tokio::sync::Mutex::default(),
            host,
            launchd,
            source,
            adopter: Arc::new(ColocatedExecutor),
            dispatch_enabled: MACOS_FLOOR_PROVEN,
            serial: Arc::new(tokio::sync::Mutex::new(())),
            adoption: tokio::sync::Mutex::new(AdoptionAsks::default()),
            adopt_retry_ms: ADOPT_RETRY_MS,
            snapshots_expired_at: std::sync::Mutex::new(None),
            database_backup: tokio::sync::Mutex::new(None),
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn with_adopter(mut self, adopter: Arc<dyn TreeAdopter>, adopt_retry_ms: i64) -> Self {
        self.adopter = adopter;
        self.adopt_retry_ms = adopt_retry_ms;
        self
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn with_gate_closed_for_test(mut self) -> Self {
        self.dispatch_enabled = false;
        self
    }

    fn gate(&self) -> Result<(), String> {
        if self.dispatch_enabled {
            Ok(())
        } else {
            Err(FLOOR_REFUSAL.into())
        }
    }

    #[cfg(target_os = "macos")]
    fn production(orch: &Orchestrator) -> Self {
        let app = std::env::current_exe()
            .ok()
            .and_then(|exe| exe.canonicalize().ok())
            .and_then(|exe| installed_bundle(&exe));
        let host = RebuildHost {
            home: orch.config_dir.clone(),
            rebuilds: orch.config_dir.join("rebuilds"),
            launch_agents: dirs::home_dir()
                .unwrap_or_default()
                .join("Library/LaunchAgents"),
            app,
        };
        Self::new(host, Arc::new(GuiDomain), Arc::new(ProjectStores))
    }

    // WHY: confirming a backup asks its destination, and an open card recomputes its facts often.
    async fn database_backup(&self, orch: &Orchestrator) -> Value {
        let destinations = match cairn_core_base::backup::in_force(&orch.db, &orch.config_dir) {
            Ok(in_force) => in_force.destinations,
            Err(error) => return json!({"unknown": error}),
        };
        let mut held = self.database_backup.lock().await;
        if let Some((at, asked, value)) = held.as_ref() {
            if at.elapsed() < DATABASE_BACKUP_TTL && *asked == destinations {
                return value.clone();
            }
        }
        let value =
            crate::backup_coordination::freshness::database_backup(orch, &destinations).await;
        *held = Some((std::time::Instant::now(), destinations, value.clone()));
        value
    }

    async fn gather(&self, orch: &Orchestrator) -> Result<FactsInputs, String> {
        let source = self.source.resolve(orch).await?;
        let boot = cairn_attention::wakes::rebuild::current_boot();
        let running_source_commit = boot.and_then(|boot| boot.source_commit.clone());
        let commits_since = match &running_source_commit {
            Some(running) => self.source.commits_since(orch, &source, running).await,
            None => Err("unstamped build".into()),
        };
        let signing_identity = self
            .source
            .signing_identity(orch, &source, &source.main_commit)
            .await;
        let checks = latest_main_checks(orch, &source.project_id).await;
        let build_seconds = ledger::build_durations(&orch.db.local, 50)
            .await
            .unwrap_or_default();
        Ok(FactsInputs {
            running_version: boot
                .map(|boot| boot.version.clone())
                .unwrap_or_else(|| env!("CARGO_PKG_VERSION").to_string()),
            running_build_id: boot.map(|boot| boot.build_id.clone()),
            running_booted_at: boot.map(|boot| boot.booted_at),
            running_source_commit,
            source,
            commits_since,
            checks,
            build_seconds,
            signing_identity,
            database_backup: self.database_backup(orch).await,
        })
    }

    #[doc(hidden)]
    pub async fn launch(
        &self,
        orch: &Orchestrator,
        context: &AcceptedRequestContext,
        id: &str,
    ) -> Result<(), String> {
        let acceptance = context.acceptance().clone();
        self.gate()?;
        self.fence(orch, id).await?;
        let (app, bun, script) = self.host.bundled_actor()?;
        let source = self.source.resolve(orch).await?;
        if acceptance.policy_project_id.as_deref() != Some(source.project_id.as_str()) {
            return Err(format!(
                "the accepted source project {:?} is not the project that builds Cairn now ({})",
                acceptance.policy_project_id, source.project_key
            ));
        }
        let commit = acceptance
            .candidate_commit
            .clone()
            .ok_or("the acceptance froze no commit")?;
        let origin = self.source.object_repository(orch, &source).await?;
        let plist = self.stage(
            id,
            &acceptance,
            context.authorization_event_id(),
            &commit,
            &origin,
            &source,
            &app,
            &bun,
            &script,
            self.database_backup(orch).await,
        )?;
        context
            .recheck_for(orch, &acceptance)
            .await
            .map_err(|error| format!("refused at launch: {error}"))?;
        self.fence(orch, id).await?;
        ledger::mark_bootstrap_requested(&orch.db.local, id, now())
            .await
            .map_err(|error| error.to_string())?;
        if let Err(error) = self.launchd.bootstrap(&plist).await {
            // WHY: A failed bootstrap reply can follow a successful load; reconcile against launchd rather than settling a refusal here.
            tracing::warn!(rebuild = id, %error, "rebuild actor bootstrap reported an error");
        }
        Ok(())
    }

    // WHY: An unreadable label cannot prove the actor absent; settle an exited attempt before unloading its surviving one-shot definition.
    #[doc(hidden)]
    pub async fn fence(&self, orch: &Orchestrator, id: &str) -> Result<(), String> {
        let job = self.launchd.state().await;
        match job.state {
            ActorState::Absent => Ok(()),
            ActorState::Running => Err(format!("refused: the launchd job {ACTOR_LABEL} is already loaded, whoever loaded it; a second rebuild actor is never started")),
            ActorState::Unknown => Err(format!("refused: launchctl could not say whether {ACTOR_LABEL} is loaded; an unknown actor is never duplicated")),
            ActorState::Exited => {
                let owner = self.launched_owner(orch, &job).await?;
                if let Some(owner) = owner.as_ref().filter(|row| !row_settled(row)) {
                    self.ingest.pass(&orch.db.local, job.state).await?;
                    let row = ledger::get(&orch.db.local, &owner.id)
                        .await
                        .map_err(|error| error.to_string())?
                        .ok_or("the exited actor's ledger row vanished")?;
                    if let Err(error) = self.settle_any(orch, &row, job.state).await {
                        tracing::warn!(rebuild = %row.id, %error, "rebuild request report deferred");
                    }
                    let frozen = ledger::get(&orch.db.local, &owner.id)
                        .await
                        .map_err(|error| error.to_string())?
                        .is_some_and(|row| row_settled(&row));
                    if !frozen {
                        return Err(format!("refused: the exited actor of cairn://rebuilds/{} still holds {ACTOR_LABEL} and its report could not be frozen; its outcome is never lost to a new launch", owner.id));
                    }
                }
                let unload = self
                    .unload(orch, &job, "fence", owner.as_ref().map(|row| row.id.clone()), id)
                    .await?;
                if unload.removed {
                    tracing::info!(rebuild = id, removed = %describe_unload(&unload), "rebuild fence cleared an exited actor definition");
                    Ok(())
                } else {
                    Err(format!("refused: {}; a second rebuild actor is never started beside it", describe_unload(&unload)))
                }
            }
        }
    }

    async fn launched_owner(
        &self,
        orch: &Orchestrator,
        job: &ActorJob,
    ) -> Result<Option<RebuildRecord>, String> {
        let Some(dir) = job
            .arguments
            .iter()
            .map(Path::new)
            .find(|argument| argument.file_name() == Some(std::ffi::OsStr::new(ACTOR_SCRIPT)))
            .and_then(Path::parent)
            .filter(|dir| dir.parent() == Some(self.host.rebuilds.as_path()))
        else {
            return Ok(None);
        };
        let Some(id) = dir.file_name().and_then(|name| name.to_str()) else {
            return Ok(None);
        };
        Ok(ledger::get(&orch.db.local, id)
            .await
            .map_err(|error| error.to_string())?
            .filter(RebuildRecord::bootstrap_requested))
    }

    async fn unload(
        &self,
        orch: &Orchestrator,
        job: &ActorJob,
        reason: &str,
        owner: Option<String>,
        record_on: &str,
    ) -> Result<ActorUnload, String> {
        let detail = match self.launchd.bootout().await {
            Err(error) => Some(error),
            Ok(()) => match self.launchd.state().await.state {
                ActorState::Absent => None,
                other => Some(format!(
                    "launchctl bootout returned, but launchd still shows {ACTOR_LABEL} {other:?}"
                )),
            },
        };
        let unload = ActorUnload {
            label: ACTOR_LABEL.into(),
            reason: reason.into(),
            program: job.program.clone(),
            last_exit: job.last_exit.clone(),
            owner,
            removed: detail.is_none(),
            detail,
            at: now(),
        };
        ledger::record_actor_unload(&orch.db.local, record_on, unload.clone())
            .await
            .map_err(|error| error.to_string())?;
        Ok(unload)
    }

    async fn unload_settled(&self, orch: &Orchestrator, job: &ActorJob) -> Result<(), String> {
        let Some(owner) = self.launched_owner(orch, job).await? else {
            return Ok(());
        };
        let tried = owner
            .actor_unloads
            .iter()
            .any(|unload| unload.reason == "settled");
        if !row_settled(&owner) || tried {
            return Ok(());
        }
        let unload = self
            .unload(orch, job, "settled", Some(owner.id.clone()), &owner.id)
            .await?;
        if unload.removed {
            Ok(())
        } else {
            Err(describe_unload(&unload))
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn stage(
        &self,
        id: &str,
        acceptance: &RequestAcceptance,
        authorization_event_id: &str,
        commit: &str,
        origin: &Path,
        source: &Source,
        app: &Path,
        bun: &Path,
        script: &Path,
        database_backup: Value,
    ) -> Result<PathBuf, String> {
        let dir = self.stage_dir(id)?;
        let env_file = source.checkout.join(".env");
        // WHY: The protected floor authenticates this staged attempt reference without giving the actor a bearer credential.
        let spec = json!({
            "id": id,
            "home": self.host.home,
            "app": app,
            "origin": origin,
            "commit": commit,
            "envFile": env_file.is_file().then_some(env_file),
            "checkoutTarget": source.checkout.join("src-tauri/target"),
            "skipBuild": false,
            "sabotage": false,
            "allowStranding": false,
            "verifyTimeoutSeconds": VERIFY_TIMEOUT_SECONDS,
            "databaseBackup": database_backup,
            "request": {
                "requestIds": acceptance.request_ids,
                "attemptId": acceptance.attempt_id,
                "authorizationEventId": authorization_event_id,
                "rebuildId": id,
                "kind": acceptance.kind.as_str(),
                "target": acceptance.target,
                "commit": commit,
                "factsVersion": acceptance.facts_version,
            },
        });
        self.stage_actor(id, &dir, &spec, bun, script)
    }

    fn stage_dir(&self, id: &str) -> Result<PathBuf, String> {
        let root = &self.host.rebuilds;
        create_private_dir(root)?;
        let dir = root.join(id);
        fs::create_dir(&dir).map_err(|error| {
            format!(
                "could not create {}: {error}; a launch is never repeated",
                dir.display()
            )
        })?;
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))
            .map_err(|error| error.to_string())?;
        Ok(dir)
    }

    fn stage_actor(
        &self,
        id: &str,
        dir: &Path,
        spec: &Value,
        bun: &Path,
        script: &Path,
    ) -> Result<PathBuf, String> {
        let root = &self.host.rebuilds;
        // WHY: A stable Bun path preserves the operator's macOS grants across rebuilds.
        let staged_bun = super::stage_actor_runtime(root, bun)?;
        let staged_script = dir.join(ACTOR_SCRIPT);
        fs::copy(script, &staged_script)
            .map_err(|error| format!("could not stage the actor: {error}"))?;
        let spec_path = dir.join("spec.json");
        write_private(
            &spec_path,
            format!("{}\n", serde_json::to_string_pretty(spec).unwrap()).as_bytes(),
            0o600,
        )?;
        write_private(&root.join(format!("{id}.jsonl")), b"", 0o600)?;
        fs::create_dir_all(&self.host.launch_agents).map_err(|error| error.to_string())?;
        let plist = self.host.launch_agents.join(format!("{ACTOR_LABEL}.plist"));
        let argv = [
            staged_bun.display().to_string(),
            staged_script.display().to_string(),
            "--actor".to_string(),
            spec_path.display().to_string(),
        ];
        fs::write(
            &plist,
            actor_plist(&argv, &actor_env(&self.host.home), &dir.join("actor.log")),
        )
        .map_err(|error| format!("could not write {}: {error}", plist.display()))?;
        Ok(plist)
    }

    #[doc(hidden)]
    pub async fn launch_update(
        &self,
        orch: &Orchestrator,
        request: UpdateInstall,
    ) -> Result<String, String> {
        crate::updates::validate_update_install(&request)?;
        let _serial = self.serial.lock().await;
        self.gate()?;
        let payload = self.incoming_payload(&request.payload)?;
        let id = format!("update-{}", uuid::Uuid::new_v4());
        let from_version = cairn_attention::wakes::rebuild::current_boot()
            .map(|boot| boot.version.clone())
            .unwrap_or_else(|| env!("CARGO_PKG_VERSION").to_string());
        ledger::record_update_launch(
            &orch.db.local,
            &id,
            UpdateLaunch {
                version: request.version.clone(),
                channel: request.channel.clone(),
                from_version,
                expected_migrations: request.migrations.clone(),
                shown_pending: request.shown_pending.clone(),
                recorded_at: now(),
                bootstrap_requested_at: None,
                settled: None,
            },
        )
        .await
        .map_err(|error| error.to_string())?;
        if let Err(refusal) = self.bootstrap_update(orch, &id, &request, &payload).await {
            journal_refusal(&self.host.rebuilds, &id, &refusal)?;
            if let Err(error) = self.reconcile_locked(orch).await {
                tracing::warn!(update = %id, %error, "refused update left to the next reconcile");
            }
            return Err(refusal);
        }
        Ok(id)
    }

    async fn bootstrap_update(
        &self,
        orch: &Orchestrator,
        id: &str,
        request: &UpdateInstall,
        payload: &Path,
    ) -> Result<(), String> {
        self.fence(orch, id).await?;
        let (app, bun, script) = self.host.bundled_actor()?;
        let dir = self.stage_dir(id)?;
        let staged_payload = dir.join(UPDATE_PAYLOAD);
        fs::rename(payload, &staged_payload)
            .map_err(|error| format!("could not take the update payload: {error}"))?;
        let spec = json!({
            "id": id,
            "mode": "install",
            "home": self.host.home,
            "app": app,
            "payload": staged_payload,
            "version": request.version,
            "channel": request.channel,
            "expectedMigrations": request.migrations,
            "shownPending": request.shown_pending,
            "skipBuild": false,
            "sabotage": false,
            "allowStranding": false,
            "verifyTimeoutSeconds": VERIFY_TIMEOUT_SECONDS,
            "databaseBackup": self.database_backup(orch).await,
        });
        let plist = self.stage_actor(id, &dir, &spec, &bun, &script)?;
        self.fence(orch, id).await?;
        ledger::mark_update_bootstrap_requested(&orch.db.local, id, now())
            .await
            .map_err(|error| error.to_string())?;
        if let Err(error) = self.launchd.bootstrap(&plist).await {
            tracing::warn!(update = id, %error, "update actor bootstrap reported an error");
        }
        Ok(())
    }

    fn incoming_payload(&self, payload: &Path) -> Result<PathBuf, String> {
        use std::os::unix::fs::MetadataExt;
        let incoming = self.host.rebuilds.join(INCOMING);
        let refuse = |why: String| Err(format!("refused: the update payload {why}"));
        if payload.parent() != Some(incoming.as_path()) {
            return refuse(format!(
                "{} is not directly inside {}",
                payload.display(),
                incoming.display()
            ));
        }
        if !payload
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.ends_with(".app.tar.gz") && !name.starts_with('.'))
        {
            return refuse(format!("{} is not an .app.tar.gz", payload.display()));
        }
        // SAFETY: geteuid has no preconditions.
        let uid = unsafe { libc::geteuid() };
        for (path, directory) in [(&incoming, true), (&payload.to_path_buf(), false)] {
            let metadata = fs::symlink_metadata(path).map_err(|error| {
                format!("refused: the update payload: {}: {error}", path.display())
            })?;
            let mode = metadata.mode() & 0o777;
            let fault = if metadata.file_type().is_symlink() {
                Some("is a symlink".to_string())
            } else if metadata.uid() != uid {
                Some(format!("is owned by uid {}", metadata.uid()))
            } else if directory && (!metadata.is_dir() || mode & 0o022 != 0) {
                Some(format!("is not a private directory (mode {mode:03o})"))
            } else if !directory && !metadata.is_file() {
                Some("is not a regular file".to_string())
            } else if !directory && mode & 0o077 != 0 {
                Some(format!("is readable by others (mode {mode:03o})"))
            } else if !directory && metadata.nlink() != 1 {
                Some(format!("has {} links", metadata.nlink()))
            } else {
                None
            };
            if let Some(fault) = fault {
                return refuse(format!("path {} {fault}", path.display()));
            }
        }
        Ok(payload.to_path_buf())
    }

    async fn settle_any(
        &self,
        orch: &Orchestrator,
        row: &RebuildRecord,
        actor: ActorState,
    ) -> Result<bool, String> {
        if row.update.is_some() {
            self.settle_update(orch, row, actor).await
        } else {
            self.settle(orch, row, actor).await
        }
    }

    async fn settle_update(
        &self,
        orch: &Orchestrator,
        row: &RebuildRecord,
        actor: ActorState,
    ) -> Result<bool, String> {
        let update = row.update.as_ref().ok_or("not an update install")?;
        if update.settled.is_some() {
            return Ok(false);
        }
        let launched = update.bootstrap_requested_at.is_some();
        if launched && !actor.actor_gone() {
            return Ok(false);
        }
        let last_phase = row.phases.last().map(|phase| phase.name.clone());
        let (outcome, summary) = match &row.outcome {
            Some(outcome) => (outcome.clone(), row.summary.clone()),
            None if launched => (
                "failed".to_string(),
                Some(format!(
                    "the actor exited without an outcome during {}",
                    last_phase.as_deref().unwrap_or("launch")
                )),
            ),
            None => (
                "failed".to_string(),
                Some("the runner stopped before launching the update's actor".to_string()),
            ),
        };
        ledger::settle_update(
            &orch.db.local,
            &row.id,
            UpdateSettlement {
                outcome: outcome.clone(),
                summary,
                last_phase,
                at: now(),
            },
        )
        .await
        .map_err(|error| error.to_string())?;
        self.record_version_change(
            orch,
            &row.id,
            "update",
            &update.shown_pending,
            update.recorded_at,
            Some(update.from_version.clone()),
            Some(update.version.clone()),
            &outcome,
        )
        .await;
        Ok(true)
    }

    #[allow(clippy::too_many_arguments)]
    async fn record_version_change(
        &self,
        orch: &Orchestrator,
        id: &str,
        via: &str,
        shown: &[MigrationRef],
        since: i64,
        from: Option<String>,
        to: Option<String>,
        outcome: &str,
    ) {
        let applied = match ledger::migrations_applied_since(&orch.db.local, since).await {
            Ok(applied) => applied,
            Err(error) => {
                tracing::warn!(rebuild = id, %error, "could not read the migrations an act applied");
                return;
            }
        };
        let unshown = unshown_migrations(applied, shown);
        match ledger::record_unshown_migrations(&orch.db.local, id, unshown.clone()).await {
            Ok(true) => {
                use cairn_fleet::runner_events::{RunnerEvent, RunnerEventKind};
                orch.fleet.runner_events().record(
                    RunnerEvent::new(RunnerEventKind::AppVersionChanged).detail(json!({
                        "rebuild": id,
                        "via": via,
                        "from": from,
                        "to": to,
                        "outcome": outcome,
                        "unshown_migrations": unshown,
                    })),
                );
            }
            Ok(false) => {}
            Err(error) => {
                tracing::warn!(rebuild = id, %error, "could not record the migrations an act applied")
            }
        }
    }

    async fn adopt_abandoned_claims(&self, orch: &Orchestrator) -> Result<(), String> {
        let requests = request_store::list_requests(
            &orch.db.local,
            crate::authorization::WORKSPACE_ID,
            &RequestFilter {
                status: Some(RequestState::Acting),
                kind: Some(RequestKind::Rebuild),
                ..Default::default()
            },
            Some(199),
        )
        .await
        .map_err(|error| error.to_string())?;
        for request in requests {
            for attempt in &request.attempts {
                if attempt.state != RequestState::Acting || attempt.claim_id.is_none() {
                    continue;
                }
                let id = rebuild_id(&attempt.acceptance.attempt_id);
                if ledger::get(&orch.db.local, &id)
                    .await
                    .map_err(|error| error.to_string())?
                    .is_some()
                {
                    continue;
                }
                if crate::operator_requests::carry::evaluate_gated(orch, attempt)
                    .await
                    .is_ok()
                {
                    continue;
                }
                ledger::record_launch_intent(
                    &orch.db.local,
                    &id,
                    intent(&attempt.acceptance, &attempt.authorization_event_id),
                )
                .await
                .map_err(|error| error.to_string())?;
                journal_refusal(
                    &self.host.rebuilds,
                    &id,
                    "the runner stopped after claiming this attempt and before launching its actor",
                )?;
            }
        }
        Ok(())
    }

    // WHY: Read launchd before ingesting, so an observed exit is paired with the actor's final journal.
    async fn reconcile_locked(&self, orch: &Orchestrator) -> Result<usize, String> {
        if let Err(error) = self.adopt_abandoned_claims(orch).await {
            tracing::warn!(%error, "abandoned rebuild claims left to the next reconcile");
        }
        let job = self.launchd.state().await;
        let actor = job.state;
        self.ingest.pass(&orch.db.local, actor).await?;
        let rows = ledger::unreported(&orch.db.local, &mut *self.concluded.lock().await)
            .await
            .map_err(|error| error.to_string())?;
        self.sync_adoption(orch, &job, &rows).await;
        self.sync_relaunch_hold(orch, &rows).await;
        let mut reported = 0;
        for row in &rows {
            match self.settle_any(orch, row, actor).await {
                Ok(true) => reported += 1,
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(rebuild = %row.id, %error, "rebuild request report deferred")
                }
            }
        }
        if actor == ActorState::Exited {
            if let Err(error) = self.unload_settled(orch, &job).await {
                tracing::warn!(%error, "rebuild actor definition left loaded");
            }
        }
        if actor.actor_gone() {
            self.expire_database_snapshots().await;
        }
        Ok(reported)
    }

    async fn expire_database_snapshots(&self) {
        {
            let mut last = self.snapshots_expired_at.lock().unwrap();
            if last.is_some_and(|at| at.elapsed() < SNAPSHOT_EXPIRY_INTERVAL) {
                return;
            }
            *last = Some(std::time::Instant::now());
        }
        let backups = self.host.home.join("backups");
        let expired = tokio::task::spawn_blocking(move || {
            super::database_snapshots::expire(&backups, std::time::SystemTime::now())
        })
        .await;
        match expired {
            Ok(Ok(removed)) if removed.is_empty() => {}
            Ok(Ok(removed)) => tracing::info!(?removed, "expired update database snapshots"),
            Ok(Err(error)) => {
                tracing::warn!(%error, "update database snapshots left to the next pass")
            }
            Err(error) => tracing::warn!(%error, "update database snapshot expiry stopped"),
        }
    }

    async fn sync_relaunch_hold(&self, orch: &Orchestrator, rows: &[RebuildRecord]) {
        let (held, waiting) = relaunch_hold(rows);
        orch.fleet.set_relaunch_hold(held);
        let Some(row) = waiting else {
            return;
        };
        let running = match orch.fleet.relaunch_held_acts(&orch.db.local).await {
            Ok(running) => running,
            Err(error) => {
                tracing::warn!(rebuild = %row.id, %error, "could not list the operator acts a relaunch waits for");
                return;
            }
        };
        let document = relaunch_document(&running, chrono::Utc::now().timestamp_millis());
        let path = self.host.rebuilds.join(&row.id).join("relaunch.json");
        if let Err(error) = replace_private(&path, format!("{document}\n").as_bytes()) {
            tracing::warn!(rebuild = %row.id, %error, "could not answer the relaunch wait");
        }
    }

    #[doc(hidden)]
    pub async fn reconcile(&self, orch: &Orchestrator) -> Result<usize, String> {
        let _serial = self.serial.lock().await;
        self.reconcile_locked(orch).await
    }

    async fn sync_adoption(&self, orch: &Orchestrator, job: &ActorJob, rows: &[RebuildRecord]) {
        let desired = desired_adoption(job, rows);
        let Some(generation) = self.adopter.generation(orch) else {
            return;
        };
        let reported = self.adopter.adopted_keys(orch);
        let desired_key = desired.as_ref().map(|desired| desired.key.as_str());
        let mut asks = self.adoption.lock().await;
        let mut obsolete: std::collections::BTreeSet<String> = reported
            .iter()
            .filter(|key| Some(key.as_str()) != desired_key)
            .cloned()
            .collect();
        if let Some(asked) = asks.asked.as_deref() {
            if Some(asked) != desired_key {
                obsolete.insert(asked.to_string());
                asks.asked = None;
                asks.last_ask = None;
            }
        }
        for key in obsolete {
            self.release_adoption(orch, generation, &key, rows).await;
        }
        let Some(desired) = desired else {
            return;
        };
        if reported.contains(&desired.key) {
            asks.asked = Some(desired.key);
            asks.last_ask = None;
            return;
        }
        let now_ms = chrono::Utc::now().timestamp_millis();
        let unconfirmed = match asks.last_ask {
            Some((asked_on, at, unconfirmed)) if asked_on == generation => {
                let wait = self
                    .adopt_retry_ms
                    .saturating_mul(1_i64 << unconfirmed.min(5))
                    .min(ADOPT_RETRY_MAX_MS);
                if now_ms.saturating_sub(at) < wait {
                    return;
                }
                unconfirmed.saturating_add(1)
            }
            _ => 0,
        };
        asks.asked = Some(desired.key.clone());
        asks.last_ask = Some((generation, now_ms, unconfirmed));
        let unreserved = ResourceReservation {
            concurrency_units: 0,
            ..ResourceReservation::default()
        };
        let (resource_reservation, identity) = if desired.phase.cargo {
            let identity = release_build_identity();
            let reservation = self
                .adopter
                .reservation(orch, &identity)
                .await
                .unwrap_or(unreserved);
            (reservation, Some(identity))
        } else {
            (unreserved, None)
        };
        let adoption = ProcessTreeAdoption {
            key: desired.key.clone(),
            attempt_id: desired.attempt_id.clone(),
            leader_pid: desired.leader_pid,
            label: ACTOR_LABEL.into(),
            command: desired.phase.command.clone(),
            command_class: desired.phase.class(),
            started_at_unix_ms: u64::try_from(chrono::Utc::now().timestamp_millis()).unwrap_or(0),
            resource_reservation,
            command_resource_identity: identity,
        };
        // WHY: A timed-out adoption can still take effect; the executor's report, not the reply, settles it.
        match self
            .adopter
            .change(
                orch,
                generation,
                ProcessTreeAdoptionChange::Adopt {
                    adoption: Box::new(adoption),
                },
            )
            .await
        {
            Ok(ProcessTreeAdoptionOutcome::Adopted { .. }) => asks.last_ask = None,
            Ok(other) => {
                tracing::warn!(key = %desired.key, ?other, "rebuild phase adoption answered something else")
            }
            Err(error) => {
                tracing::warn!(key = %desired.key, %error, "rebuild phase not yet accounted on the colocated executor; asking again later")
            }
        }
    }

    async fn release_adoption(
        &self,
        orch: &Orchestrator,
        generation: u64,
        key: &str,
        rows: &[RebuildRecord],
    ) {
        let released = self
            .adopter
            .change(
                orch,
                generation,
                ProcessTreeAdoptionChange::Release { key: key.into() },
            )
            .await;
        match released {
            Ok(ProcessTreeAdoptionOutcome::Released {
                measured: Some(measured),
            }) => {
                let Some((attempt, phase)) =
                    adoption_key_parts(key).filter(|(_, phase)| is_cargo_phase(phase))
                else {
                    return;
                };
                let succeeded = phase_succeeded(rows, &rebuild_id(attempt), phase);
                self.adopter
                    .observe(orch, &release_build_identity(), &measured, succeeded)
                    .await;
            }
            Ok(_) => {}
            Err(error) => {
                tracing::warn!(%key, %error, "rebuild phase release went unanswered; its report settles it")
            }
        }
    }

    async fn settle(
        &self,
        orch: &Orchestrator,
        row: &RebuildRecord,
        actor: ActorState,
    ) -> Result<bool, String> {
        let launch = row.launch.as_ref().ok_or("no launch intent")?;
        let attempt =
            request_store::get_attempt_by_event(&orch.db.local, &launch.authorization_event_id)
                .await
                .map_err(|error| error.to_string())?
                .ok_or("the launch names no accepted attempt")?;
        if attempt.acceptance.attempt_id != launch.attempt_id {
            return Err("the launch intent names a different attempt".into());
        }
        let adapter = orch.operator_requests.consumer(KIND)?;
        let context = recover_claimed_request(
            orch,
            &launch.authorization_event_id,
            &attempt.acceptance,
            adapter,
        )
        .await?;
        let frozen = match &row.consumer_report {
            Some(frozen) => frozen.clone(),
            None => {
                let Some(report) = decide_report(row, launch, actor, now()) else {
                    return Ok(false);
                };
                ledger::freeze_report(&orch.db.local, &row.id, report)
                    .await
                    .map_err(|error| error.to_string())?
            }
        };
        let from = cairn_attention::wakes::rebuild::current_boot()
            .and_then(|boot| boot.build_change.as_ref())
            .map(|change| change.from_version.clone());
        self.record_version_change(
            orch,
            &row.id,
            "rebuild",
            &[],
            launch.recorded_at,
            from,
            row.version.clone(),
            row.outcome.as_deref().unwrap_or("failed"),
        )
        .await;
        // WHY: Replay after a lost acknowledgment must use the frozen bytes and receipt.
        context
            .report(
                orch,
                &frozen.receipt_id,
                ConsumerReport {
                    outcome: frozen.outcome.clone(),
                    document: frozen.document.clone(),
                    settled: frozen.settled,
                    built_commit: frozen.built_commit.clone(),
                },
            )
            .await?;
        ledger::acknowledge_report(&orch.db.local, &row.id, &frozen.receipt_id, now())
            .await
            .map_err(|error| error.to_string())?;
        Ok(true)
    }
}

fn row_settled(row: &RebuildRecord) -> bool {
    row.consumer_report.is_some()
        || row
            .update
            .as_ref()
            .is_some_and(|update| update.settled.is_some())
}

pub(crate) fn unshown_migrations(
    applied: Vec<MigrationRef>,
    shown: &[MigrationRef],
) -> Vec<MigrationRef> {
    applied
        .into_iter()
        .filter(|migration| !shown.contains(migration))
        .collect()
}

#[doc(hidden)]
pub fn intent(acceptance: &RequestAcceptance, authorization_event_id: &str) -> LaunchIntent {
    LaunchIntent {
        request_ids: acceptance.request_ids.clone(),
        attempt_id: acceptance.attempt_id.clone(),
        authorization_event_id: authorization_event_id.to_string(),
        kind: acceptance.kind.as_str().to_string(),
        target: acceptance.target.clone(),
        commit: acceptance.candidate_commit.clone().unwrap_or_default(),
        facts_version: acceptance.facts_version,
        recorded_at: now(),
        bootstrap_requested_at: None,
    }
}

async fn latest_main_checks(orch: &Orchestrator, project_id: &str) -> Vec<CheckResult> {
    let Ok(db) = cairn_core_base::routing::routing_db_for_id(&orch.db, project_id).await else {
        return vec![];
    };
    let since_ms = (now() - 14 * 86_400) * 1000;
    let map = |row: &cairn_db::turso::Row| {
        Ok(CheckResult {
            check: row.text(0)?,
            platform: row.opt_text(1)?,
            verdict: row.text(2)?,
            commit: row.text(3)?,
            ran_at_ms: row.i64(4)?,
            complete: row.i64(5)? != 0,
            failure_kind: row.opt_text(6)?,
            tests_ran: row.i64(7)? != 0,
        })
    };
    let promoted = db
        .query_all(
            "SELECT pm.check_name,pm.verdict_platform,o.verdict,pm.landed_commit_sha,o.ran_at,o.complete,o.failure_kind,EXISTS(SELECT 1 FROM check_test_results t WHERE t.observation_id=o.id AND t.status IN ('passed','failed')) FROM check_main_promotions pm INDEXED BY idx_check_main_promotions_recent JOIN check_result_observations o ON o.id=pm.source_observation_id WHERE pm.project_id=?1 AND pm.promoted_at>?2 ORDER BY pm.promoted_at DESC LIMIT 2000".to_string(),
            (project_id.to_string(), since_ms),
            map,
        )
        .await
        .unwrap_or_default();
    let rows = db
        .query_all(
            "SELECT check_name,verdict_platform,verdict,commit_sha,ran_at,complete,failure_kind,EXISTS(SELECT 1 FROM check_test_results t WHERE t.observation_id=check_result_observations.id AND t.status IN ('passed','failed')) FROM check_result_observations WHERE project_id=?1 AND cadence='main' AND ran_at>?2 ORDER BY ran_at DESC LIMIT 2000".to_string(),
            (project_id.to_string(), since_ms),
            map,
        )
        .await
        .unwrap_or_default();
    let mut rows: Vec<CheckResult> = rows.into_iter().chain(promoted).collect();
    rows.sort_by_key(|row| std::cmp::Reverse(row.ran_at_ms));
    let mut seen = std::collections::BTreeSet::new();
    let mut latest: Vec<CheckResult> = rows
        .into_iter()
        .filter(|row| seen.insert((row.check.clone(), row.platform.clone())))
        .collect();
    latest.sort_by(|a, b| a.check.cmp(&b.check).then(a.platform.cmp(&b.platform)));
    latest
}

#[async_trait]
impl RequestConsumer for RebuildConsumer {
    fn kind(&self) -> &'static str {
        KIND
    }

    fn actor(&self) -> &'static str {
        ACTOR
    }

    async fn availability(&self, _: &Orchestrator) -> Result<(), String> {
        self.gate()?;
        self.host.bundled_actor().map(|_| ())
    }

    async fn exclusion(&self) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        Some(self.serial.clone().lock_owned().await)
    }

    async fn facts(
        &self,
        orch: &Orchestrator,
        _: Option<&str>,
        _: Option<&str>,
    ) -> Result<ActorFacts, String> {
        Ok(assemble_facts(self.gather(orch).await?, now()))
    }

    async fn validate_snapshot(
        &self,
        orch: &Orchestrator,
        acceptance: &RequestAcceptance,
    ) -> Result<(), String> {
        if acceptance.kind != RequestKind::Rebuild
            || acceptance.actor_id != ACTOR
            || acceptance.target.is_some()
            || acceptance.drain.is_some()
            || acceptance.base_commit.is_some()
        {
            return Err(
                "a rebuild acceptance names only the frozen candidate commit and source project"
                    .into(),
            );
        }
        let candidate = acceptance
            .candidate_commit
            .as_deref()
            .filter(|commit| full_commit(commit))
            .ok_or("a rebuild acceptance must freeze a full candidate commit")?;
        self.gate()?;
        let source = self.source.resolve(orch).await?;
        if acceptance.policy_project_id.as_deref() != Some(source.project_id.as_str()) {
            return Err(format!(
                "the accepted source project is not the project that builds Cairn ({})",
                source.project_key
            ));
        }
        if !self
            .source
            .contains(orch, &source, candidate, &source.main_commit)
            .await?
        {
            return Err(format!(
                "the accepted commit {candidate} is not on {}'s main",
                source.project_key
            ));
        }
        Ok(())
    }

    async fn contains_commits(
        &self,
        orch: &Orchestrator,
        candidate: &str,
        required: &[String],
    ) -> Result<(), String> {
        let source = self.source.resolve(orch).await?;
        for commit in required {
            if !self
                .source
                .contains(orch, &source, commit, candidate)
                .await?
            {
                return Err(format!("{candidate} does not contain {commit}"));
            }
        }
        Ok(())
    }

    async fn resolve_commit(
        &self,
        orch: &Orchestrator,
        revision: &str,
    ) -> Result<String, CommitRefusal> {
        let source = self
            .source
            .resolve(orch)
            .await
            .map_err(CommitRefusal::Unresolvable)?;
        self.source.resolve_commit(orch, &source, revision).await
    }

    async fn executor_target(&self, _: &Orchestrator, _: &str) -> Result<ExecutorTarget, String> {
        Err("rebuild has no executor target".into())
    }

    async fn verify_report(
        &self,
        orch: &Orchestrator,
        context: &AcceptedRequestContext,
        report: ConsumerReport,
    ) -> Result<ConsumerReport, String> {
        let attempt = &context.acceptance().attempt_id;
        let row = ledger::get(&orch.db.local, &rebuild_id(attempt))
            .await
            .map_err(|error| error.to_string())?
            .ok_or("the attempt has no rebuilds ledger row")?;
        let frozen = row
            .consumer_report
            .as_ref()
            .ok_or("the ledger row froze no report")?;
        let matches = row
            .launch
            .as_ref()
            .is_some_and(|launch| &launch.attempt_id == attempt)
            && frozen.outcome == report.outcome
            && frozen.document == report.document
            && frozen.settled == report.settled
            && frozen.built_commit == report.built_commit;
        if !matches {
            return Err("the report differs from the one frozen on the rebuilds ledger row".into());
        }
        Ok(report)
    }

    async fn dispatch(
        &self,
        orch: &Orchestrator,
        context: &AcceptedRequestContext,
    ) -> Result<(), String> {
        let acceptance = context.acceptance().clone();
        let id = rebuild_id(&acceptance.attempt_id);
        let event = context.authorization_event_id();
        if let Err(error) =
            ledger::record_launch_intent(&orch.db.local, &id, intent(&acceptance, event)).await
        {
            let document = json!({"rebuild": format!("cairn://rebuilds/{id}"), "detail": format!("the launch intent could not be recorded: {error}"), "launched": false});
            return context
                .report(
                    orch,
                    &receipt_id(&acceptance.attempt_id),
                    ConsumerReport {
                        outcome: RequestAttemptOutcome::Failed,
                        document,
                        settled: true,
                        built_commit: None,
                    },
                )
                .await;
        }
        if let Err(refusal) = self.launch(orch, context, &id).await {
            journal_refusal(&self.host.rebuilds, &id, &refusal)?;
        }
        self.reconcile_locked(orch).await.map(|_| ())
    }

    async fn cancel(
        &self,
        orch: &Orchestrator,
        context: &AcceptedRequestContext,
        appearance: &AppearanceSnapshot,
    ) -> Result<(), String> {
        let id = rebuild_id(&context.acceptance().attempt_id);
        self.ingest
            .pass(&orch.db.local, self.launchd.state().await.state)
            .await?;
        let row = ledger::get(&orch.db.local, &id)
            .await
            .map_err(|error| error.to_string())?
            .ok_or("this attempt has not launched a rebuild actor")?;
        if row.outcome.is_some() {
            return Err("the rebuild already has an outcome".into());
        }
        if row
            .launch
            .as_ref()
            .and_then(|launch| launch.bootstrap_requested_at)
            .is_none()
        {
            return Err("this attempt has not launched a rebuild actor".into());
        }
        if row.phases.iter().any(|phase| phase.name == "stop-runner") {
            let phase = row
                .phases
                .last()
                .map(|phase| phase.name.as_str())
                .unwrap_or("stop-runner");
            return Err(format!("cancellation refused during {phase}: the rebuild has passed stop-runner and will finish or roll back by itself"));
        }
        // WHY: The actor owns the stop fence; only it can say whether a racing cancellation marker arrived in time.
        write_marker(
            &self.host.rebuilds.join(&id).join("cancel"),
            appearance.principal(),
            Some(appearance),
        )
    }

    async fn proceed(
        &self,
        orch: &Orchestrator,
        context: &AcceptedRequestContext,
        operator: &PrincipalRef,
    ) -> Result<(), String> {
        let id = rebuild_id(&context.acceptance().attempt_id);
        self.ingest
            .pass(&orch.db.local, self.launchd.state().await.state)
            .await?;
        let row = ledger::get(&orch.db.local, &id)
            .await
            .map_err(|error| error.to_string())?
            .ok_or("this attempt has not launched a rebuild actor")?;
        if row.outcome.is_some() || open_phase_name(&row) != Some(RELAUNCH_WAIT) {
            return Err("the rebuild is not waiting to relaunch".into());
        }
        write_marker(
            &self.host.rebuilds.join(&id).join("proceed"),
            operator,
            None,
        )
    }
}

fn write_marker(
    marker: &Path,
    operator: &PrincipalRef,
    appearance: Option<&AppearanceSnapshot>,
) -> Result<(), String> {
    let mut content = json!({"requestedAt": chrono::Utc::now().to_rfc3339(), "operator": operator});
    if let Some(appearance) = appearance {
        content["appearance"] = json!(appearance);
    }
    match write_private(marker, format!("{content}\n").as_bytes(), 0o600) {
        Ok(()) => Ok(()),
        Err(_) if marker.is_file() => Ok(()),
        Err(error) => Err(error),
    }
}

// WHY: Match `awaitRelaunchClearance` in `scripts/rebuild-lib.ts`.
const RELAUNCH_WAIT: &str = "relaunch-wait";

fn open_phase_name(row: &RebuildRecord) -> Option<&str> {
    row.phases
        .iter()
        .rev()
        .find(|phase| phase.ended.is_none())
        .map(|phase| phase.name.as_str())
}

fn relaunch_hold(rows: &[RebuildRecord]) -> (bool, Option<&RebuildRecord>) {
    let mut held = false;
    let mut waiting = None;
    for row in rows.iter().filter(|row| row.outcome.is_none()) {
        let latest =
            open_phase_name(row).or_else(|| row.phases.last().map(|phase| phase.name.as_str()));
        let open = open_phase_name(row).is_some();
        match latest {
            Some(RELAUNCH_WAIT) if open => {
                held = true;
                waiting = Some(row);
            }
            Some(RELAUNCH_WAIT | "stop-runner") => held = true,
            _ => {}
        }
    }
    (held, waiting)
}

fn relaunch_document(holding: &[impl serde::Serialize], written_at_unix_ms: i64) -> Value {
    json!({
        "writtenAt": written_at_unix_ms,
        "holding": holding,
        "clear": holding.is_empty(),
    })
}

fn replace_private(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let staged = path.with_extension(format!("{}.tmp", uuid::Uuid::new_v4()));
    write_private(&staged, bytes, 0o600)?;
    fs::rename(&staged, path).map_err(|error| {
        let _ = fs::remove_file(&staged);
        format!("could not replace {}: {error}", path.display())
    })
}

// WHY: Register before starting request delivery so an accepted dispatch always finds its consumer.
#[cfg(target_os = "macos")]
pub(crate) fn install(orch: &Orchestrator) -> Result<(), String> {
    let consumer = Arc::new(RebuildConsumer::production(orch));
    orch.operator_requests.register(consumer.clone())?;
    let _ = INSTALLED.set(consumer.clone());
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        let mut ticks = tokio::time::interval(RECONCILE_INTERVAL);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticks.tick().await;
            if let Err(error) = consumer.reconcile(&orch).await {
                tracing::warn!(%error, "rebuild request reconciliation failed");
            }
        }
    });
    Ok(())
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    use super::*;
    use std::sync::Mutex;

    pub fn commit(letter: char) -> String {
        letter.to_string().repeat(40)
    }

    #[derive(Clone)]
    pub enum Bootout {
        Removes,
        Fails(String),
        LeavesLoaded,
    }

    pub struct FakeLaunchd {
        pub job: Mutex<ActorJob>,
        pub bootstraps: Mutex<Vec<PathBuf>>,
        pub bootouts: Mutex<usize>,
        pub bootout: Mutex<Bootout>,
    }

    impl FakeLaunchd {
        pub fn new(state: ActorState) -> Arc<Self> {
            Arc::new(Self {
                job: Mutex::new(state.into()),
                bootstraps: Mutex::new(vec![]),
                bootouts: Mutex::new(0),
                bootout: Mutex::new(Bootout::Removes),
            })
        }
        pub fn set(&self, state: ActorState) {
            *self.job.lock().unwrap() = state.into();
        }
    }

    impl Launchd for FakeLaunchd {
        fn state<'a>(&'a self) -> BoxFuture<'a, ActorJob> {
            Box::pin(async move { self.job.lock().unwrap().clone() })
        }
        fn bootstrap<'a>(&'a self, plist: &'a Path) -> BoxFuture<'a, Result<(), String>> {
            Box::pin(async move {
                self.bootstraps.lock().unwrap().push(plist.to_path_buf());
                self.set(ActorState::Running);
                Ok(())
            })
        }
        fn bootout<'a>(&'a self) -> BoxFuture<'a, Result<(), String>> {
            Box::pin(async move {
                *self.bootouts.lock().unwrap() += 1;
                let answer = self.bootout.lock().unwrap().clone();
                match answer {
                    Bootout::Removes => {
                        self.set(ActorState::Absent);
                        Ok(())
                    }
                    Bootout::Fails(text) => Err(text),
                    Bootout::LeavesLoaded => Ok(()),
                }
            })
        }
    }

    pub struct FixedSource;

    impl SourceStore for FixedSource {
        fn resolve<'a>(&'a self, _: &'a Orchestrator) -> BoxFuture<'a, Result<Source, String>> {
            Box::pin(async move {
                Ok(Source {
                    project_id: "project".into(),
                    project_key: "project".into(),
                    checkout: PathBuf::from("/nonexistent/checkout"),
                    main_commit: commit('b'),
                })
            })
        }
        fn resolve_commit<'a>(
            &'a self,
            _: &'a Orchestrator,
            _: &'a Source,
            revision: &'a str,
        ) -> BoxFuture<'a, Result<String, CommitRefusal>> {
            Box::pin(async move {
                [commit('a'), commit('b'), commit('c')]
                    .into_iter()
                    .find(|known| known.starts_with(revision))
                    .ok_or_else(|| {
                        CommitRefusal::Unresolvable(format!("unknown commit {revision}"))
                    })
            })
        }
        fn contains<'a>(
            &'a self,
            _: &'a Orchestrator,
            _: &'a Source,
            ancestor: &'a str,
            descendant: &'a str,
        ) -> BoxFuture<'a, Result<bool, String>> {
            Box::pin(async move {
                let history = [commit('a'), commit('b'), commit('c')];
                let position = |c: &str| history.iter().position(|h| h == c);
                match (position(ancestor), position(descendant)) {
                    (Some(a), Some(d)) => Ok(a <= d),
                    _ => Err("unknown commit".into()),
                }
            })
        }
        fn commits_since<'a>(
            &'a self,
            _: &'a Orchestrator,
            _: &'a Source,
            _: &'a str,
        ) -> BoxFuture<'a, Result<CommitsSince, String>> {
            Box::pin(async move { Ok(CommitsSince::default()) })
        }
        fn signing_identity<'a>(
            &'a self,
            _: &'a Orchestrator,
            _: &'a Source,
            _: &'a str,
        ) -> BoxFuture<'a, Result<String, String>> {
            Box::pin(async move { Ok("Developer ID Application: Test".into()) })
        }
        fn object_repository<'a>(
            &'a self,
            _: &'a Orchestrator,
            _: &'a Source,
        ) -> BoxFuture<'a, Result<PathBuf, String>> {
            Box::pin(async move { Ok(PathBuf::from("/nonexistent/store")) })
        }
    }

    pub struct Fixture {
        pub orch: Orchestrator,
        pub root: PathBuf,
        pub launchd: Arc<FakeLaunchd>,
        pub consumer: Arc<RebuildConsumer>,
    }

    impl Fixture {
        pub fn host(&self) -> &RebuildHost {
            &self.consumer.host
        }
        pub fn journal(&self, id: &str) -> PathBuf {
            self.host().rebuilds.join(format!("{id}.jsonl"))
        }
        pub fn append(&self, id: &str, body: Value) {
            let mut event = json!({"event": uuid::Uuid::new_v4().to_string(), "rebuild": id, "at": "2026-11-08T15:00:00Z"});
            event
                .as_object_mut()
                .unwrap()
                .extend(body.as_object().unwrap().clone());
            let mut file = OpenOptions::new()
                .append(true)
                .open(self.journal(id))
                .unwrap();
            writeln!(file, "{event}").unwrap();
        }
    }

    pub fn host(root: &Path) -> RebuildHost {
        let app = root.join("Cairn.app");
        fs::create_dir_all(app.join("Contents/MacOS")).unwrap();
        fs::create_dir_all(app.join("Contents/Resources/runtime/rebuild")).unwrap();
        fs::write(app.join("Contents/MacOS/bun"), "bun").unwrap();
        fs::write(
            app.join("Contents/Resources/runtime/rebuild/rebuild.js"),
            "actor",
        )
        .unwrap();
        RebuildHost {
            home: root.join("home"),
            rebuilds: root.join("home/rebuilds"),
            launch_agents: root.join("LaunchAgents"),
            app: Some(app),
        }
    }

    pub fn fixture_on(orch: Orchestrator) -> Fixture {
        let root = tempfile::tempdir().unwrap().keep();
        let launchd = FakeLaunchd::new(ActorState::Absent);
        let consumer = Arc::new(RebuildConsumer::new(
            host(&root),
            launchd.clone(),
            Arc::new(FixedSource),
        ));
        orch.operator_requests.register(consumer.clone()).unwrap();
        Fixture {
            orch,
            root,
            launchd,
            consumer,
        }
    }
}
