#[doc(hidden)]
pub mod desktop;
pub mod plan;
mod progress;

use crate::fleet::SelectionFleetInternal as _;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use cairn_common::executor_protocol::{CellOwnerRef, ExecutorSelector, PublicationCustody};
use cairn_db::storage::publications::{self as ledger, LegAsset, LegUpdate, NewPublication};
use serde_json::Value;

use crate::config::project_settings::CheckResourceClass;
use crate::execution::cache::InfraScopes;
use crate::execution::checks::{
    seal_workspace_command, submit_planned_check, CheckExecutionFailure, PlannedCheckBatchItem,
    PlannedCheckBatchOutcome, PlannedCheckRequest,
};
use crate::execution::wire::CheckResourceIdentityInput;
use crate::fleet::{CellPriority, KnownMachinePlatform};
use crate::orchestrator::Orchestrator;
use crate::runs::batches::checks::CheckExecResult;
use crate::security::RedactionPolicy;
use cairn_core_base::storage::{LocalDb, RowExt};
use plan::{LegVerdict, TargetSpec, ALL_TARGETS};

pub use cairn_db::storage::publications::{
    platform_status, Publication, PublicationLeg, Started, TargetState, RELEASE_PLATFORMS,
};

// WHY: The combine leg's in-flight publication window shares this heartbeat.
static HEARTBEAT: LazyLock<Duration> = LazyLock::new(|| {
    let config: Value =
        serde_json::from_str(include_str!("heartbeat.json")).expect("valid publication heartbeat");
    let seconds = config["seconds"]
        .as_u64()
        .filter(|seconds| *seconds > 0)
        .expect("positive publication heartbeat seconds");
    Duration::from_secs(seconds)
});
const BUILD_TIMEOUT_MS: u64 = 4 * 60 * 60 * 1000;
const SHORT_TIMEOUT_MS: u64 = 30 * 60 * 1000;
const LEG_SCRIPT: &str = "scripts/publish-leg.ts";
const PINNED_TOOLS: &[&str] = &["codex", "claude"];

#[derive(Debug, Clone, Default)]
pub struct StartRequest {
    pub kind: Option<String>,
    pub commit: Option<String>,
    pub force: Vec<String>,
    pub tool: Option<String>,
    pub requested_by: Option<String>,
    pub trigger: String,
    pub version: Option<String>,
    pub act_id: Option<String>,
    pub rehearsal: bool,
    pub start_key: Option<String>,
    pub channel: Option<String>,
}

pub fn dev_version(base: &str, first_parent_count: u64) -> Result<String, String> {
    if !is_release_version(base) {
        return Err(format!("the base version must be X.Y.Z, not `{base}`"));
    }
    let mut parts = base.split('.').map(|part| part.parse::<u64>());
    let (Some(Ok(major)), Some(Ok(minor)), Some(Ok(patch))) =
        (parts.next(), parts.next(), parts.next())
    else {
        return Err(format!("the base version `{base}` does not parse"));
    };
    Ok(format!(
        "{major}.{minor}.{}-dev.{first_parent_count}",
        patch + 1
    ))
}

pub fn is_dev_version(version: &str) -> bool {
    version.split_once("-dev.").is_some_and(|(core, number)| {
        is_release_version(core)
            && !number.is_empty()
            && number.bytes().all(|b| b.is_ascii_digit())
            && (number.len() == 1 || !number.starts_with('0'))
    })
}

pub(crate) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn new_id() -> String {
    let at = chrono::Utc::now().format("%Y%m%dT%H%M%SZ");
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    format!("pub-{at}-{}", &suffix[..8])
}

pub fn validate(request: &StartRequest) -> Result<(), String> {
    let kind = request.kind.as_deref().unwrap_or("executor");
    if kind != DESKTOP_RELEASE
        && (request.version.is_some()
            || request.act_id.is_some()
            || request.rehearsal
            || request.start_key.is_some())
    {
        return Err(
            "`version`, `act_id`, `rehearsal` and `start_key` apply only to kind desktopRelease"
                .into(),
        );
    }
    match kind {
        "executor" => {
            if request.tool.is_some() {
                return Err("`tool` applies only to kind toolPin".into());
            }
        }
        DESKTOP_RELEASE => validate_desktop_release(request)?,
        "toolPin" => {
            let tool = request.tool.as_deref().ok_or("kind toolPin needs `tool`")?;
            if !PINNED_TOOLS.contains(&tool) {
                return Err(format!(
                    "`tool` must be one of {}, not `{tool}`",
                    PINNED_TOOLS.join(", ")
                ));
            }
            if !request.force.is_empty() {
                return Err("`force` applies only to kind executor".into());
            }
        }
        other => {
            return Err(format!(
                "`kind` must be executor, toolPin or desktopRelease, not `{other}`"
            ));
        }
    }
    if let Some(commit) = &request.commit {
        if commit.len() != 40
            || !commit
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        {
            return Err(format!(
                "`commit` must be a full lowercase sha, not `{commit}`"
            ));
        }
    }
    for target in &request.force {
        if plan::target_spec(target).is_none() {
            return Err(format!(
                "`force` names unknown target `{target}`; expected {}",
                plan::EXECUTOR_TARGETS.map(|spec| spec.triple).join(", ")
            ));
        }
    }
    Ok(())
}

pub const DESKTOP_RELEASE: &str = "desktopRelease";

#[doc(hidden)]
pub fn validate_desktop_release(request: &StartRequest) -> Result<(), String> {
    if request.trigger != "accepted" {
        return Err(
            "a desktop release starts only from the operator's accepted bump or release".into(),
        );
    }
    if request.commit.is_none() {
        return Err("a desktop release needs the accepted `commit`".into());
    }
    if request.act_id.is_none() {
        return Err("a desktop release needs the accepting `act_id`".into());
    }
    let version = request
        .version
        .as_deref()
        .ok_or("a desktop release needs `version`")?;
    match request.channel.as_deref().unwrap_or("stable") {
        "stable" if !is_release_version(version) => {
            return Err(format!(
                "`version` must be X.Y.Z (digits only), not `{version}`"
            ));
        }
        "dev" if !is_dev_version(version) => {
            return Err(format!(
                "a dev release's `version` must be X.Y.Z-dev.N, not `{version}`"
            ));
        }
        "stable" | "dev" => {}
        other => return Err(format!("`channel` must be stable or dev, not `{other}`")),
    }
    if request.tool.is_some() || !request.force.is_empty() {
        return Err("`tool` and `force` do not apply to kind desktopRelease".into());
    }
    Ok(())
}

pub fn is_release_version(version: &str) -> bool {
    let parts: Vec<&str> = version.split('.').collect();
    parts.len() == 3
        && parts.iter().all(|part| {
            !part.is_empty()
                && part.bytes().all(|b| b.is_ascii_digit())
                && (part.len() == 1 || !part.starts_with('0'))
        })
}

pub async fn start(
    orch: &Orchestrator,
    project_id: &str,
    request: StartRequest,
) -> Result<Started, String> {
    validate(&request)?;
    if let Some(key) = &request.start_key {
        if let Some(started) = started_by(orch, key).await? {
            return Ok(started);
        }
    }
    let (commit, live_targets) = resolve_start(orch, project_id, &request).await?;
    record_start(orch, project_id, request, commit, live_targets).await
}

async fn resolve_start(
    orch: &Orchestrator,
    project_id: &str,
    request: &StartRequest,
) -> Result<(String, Vec<String>), String> {
    let context = project_context(orch, project_id).await?;
    let commit = resolve_commit(&context, request.commit.as_deref()).await?;
    let live_targets = match request.kind.as_deref().unwrap_or("executor") {
        "executor" => {
            live_targets_at(
                config_source(orch, project_id).await?,
                &context.store_dir,
                &commit,
            )
            .await?
        }
        DESKTOP_RELEASE if request.rehearsal => Vec::new(),
        DESKTOP_RELEASE => {
            let publish = publish_settings_at(
                config_source(orch, project_id).await?,
                &context.store_dir,
                &commit,
            )
            .await?;
            desktop::validate_settings_for(
                publish.and_then(|publish| publish.desktop).as_ref(),
                request.channel.as_deref().unwrap_or("stable"),
            )?;
            Vec::new()
        }
        _ => Vec::new(),
    };
    Ok((commit, live_targets))
}

#[doc(hidden)]
pub fn new_publication(
    project_id: &str,
    request: &StartRequest,
    commit: String,
    live_targets: Vec<String>,
) -> NewPublication {
    let kind = request.kind.clone().unwrap_or_else(|| "executor".into());
    let live = if kind == DESKTOP_RELEASE {
        !request.rehearsal
    } else {
        !live_targets.is_empty()
    };
    NewPublication {
        id: new_id(),
        project_id: project_id.to_string(),
        kind,
        commit: Some(commit),
        trigger: request.trigger.clone(),
        requested_by: request.requested_by.clone(),
        force_targets: request.force.clone(),
        tool: request.tool.clone(),
        mode: if live { "live" } else { "shadow" }.into(),
        live_targets,
        created_at: now_ms(),
        act_id: request.act_id.clone(),
        version: request.version.clone(),
        start_key: request.start_key.clone(),
        channel: request.channel.clone().unwrap_or_else(|| "stable".into()),
    }
}

pub async fn started_by(orch: &Orchestrator, start_key: &str) -> Result<Option<Started>, String> {
    Ok(ledger::by_start_key(&orch.db.local, start_key)
        .await
        .map_err(|error| error.to_string())?
        .map(|publication| Started {
            publication,
            replaced: None,
        }))
}

async fn record_start(
    orch: &Orchestrator,
    project_id: &str,
    request: StartRequest,
    commit: String,
    live_targets: Vec<String>,
) -> Result<Started, String> {
    let started = ledger::start(
        &orch.db.local,
        new_publication(project_id, &request, commit, live_targets),
        &format!("a newer {} start", request.trigger),
    )
    .await
    .map_err(|error| format!("could not record the publication: {error}"))?;
    if started.replaced.is_some() {
        announce_settled(&started.publication.kind, project_id);
    }
    spawn_drive(orch, project_id, &started.publication.kind);
    Ok(started)
}

fn announce_settled(kind: &str, project_id: &str) {
    if kind == DESKTOP_RELEASE {
        crate::orchestrator::stored_status_announcements::announce(
            crate::notifications::PROJECTION,
            project_id,
        );
    }
}

async fn requeue(orch: &Orchestrator, row: &Publication) -> Result<Option<Started>, String> {
    let request = requeue_request(row);
    let (commit, live_targets) = resolve_start(orch, &row.project_id, &request).await?;
    ledger::requeue_interrupted(
        &orch.db.local,
        &row.id,
        new_publication(&row.project_id, &request, commit, live_targets),
        now_ms(),
    )
    .await
    .map_err(|error| format!("could not re-queue the publication: {error}"))
}

#[doc(hidden)]
pub fn requeue_request(row: &Publication) -> StartRequest {
    let request = StartRequest {
        kind: Some(row.kind.clone()),
        commit: None,
        force: row.force_targets.clone(),
        tool: row.tool.clone(),
        requested_by: row.requested_by.clone(),
        trigger: row.trigger.clone(),
        ..StartRequest::default()
    };
    if row.kind != DESKTOP_RELEASE {
        return request;
    }
    StartRequest {
        commit: row.commit.clone(),
        act_id: row.act_id.clone(),
        version: row.version.clone(),
        rehearsal: row.mode == "shadow",
        ..request
    }
}

// WHY: Publisher accounts hold release secrets and run the selected commit's own scripts; only default-branch ancestry is trusted.
async fn resolve_commit(context: &ProjectContext, asked: Option<&str>) -> Result<String, String> {
    let head = cairn_vcs::resolve_coordinate(&context.store_dir, &context.default_branch)
        .await
        .map_err(|error| format!("{} is unresolvable: {error}", context.default_branch))?;
    let Some(commit) = asked else {
        return Ok(head);
    };
    let store_dir = context.store_dir.clone();
    let on_branch = cairn_vcs::history::contains(&store_dir, commit, &head)
        .await
        .map_err(|error| error.to_string());
    require_on_default_branch(commit, &context.default_branch, on_branch)?;
    Ok(commit.to_string())
}

#[doc(hidden)]
pub fn require_on_default_branch(
    commit: &str,
    branch: &str,
    on_branch: Result<bool, String>,
) -> Result<(), String> {
    match on_branch {
        Ok(true) => Ok(()),
        Ok(false) => Err(format!(
            "a publication builds only commits on {branch}, and {commit} is not on it: its scripts would run in the publisher's account, which holds the release secret. Merge it first."
        )),
        Err(error) => Err(format!(
            "a publication builds only commits on {branch}, and whether {commit} is on it could not be read: {error}"
        )),
    }
}

async fn config_source(
    orch: &Orchestrator,
    project_id: &str,
) -> Result<crate::config::project_source_context::ProjectSourceContext, String> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    crate::config::project_source_context::ProjectSourceContext::load_in(
        &db,
        &orch.config_dir,
        project_id,
    )
    .await
    .map_err(|error| format!("the project's config source could not be selected: {error}"))
}

#[doc(hidden)]
pub async fn live_targets_at(
    config: crate::config::project_source_context::ProjectSourceContext,
    store_dir: &std::path::Path,
    commit: &str,
) -> Result<Vec<String>, String> {
    plan::validate_live_targets(
        &publish_settings_at(config, store_dir, commit)
            .await?
            .map(|publish| publish.live_targets)
            .unwrap_or_default(),
    )
}

async fn publish_settings_at(
    config: crate::config::project_source_context::ProjectSourceContext,
    store_dir: &std::path::Path,
    commit: &str,
) -> Result<Option<crate::config::project_settings::PublishSettings>, String> {
    let (store_dir, commit) = (store_dir.to_path_buf(), commit.to_string());
    let bytes = tokio::task::spawn_blocking(move || {
        crate::config::project_source::resolve(
            &config.source(),
            crate::config::project_source::Revision::At {
                commit: &commit,
                reader: &crate::config::tree_readers::ObjectRepoTree {
                    repo: store_dir.clone(),
                },
            },
        )
        .map(|resolved| resolved.bytes)
        .map_err(|error| error.to_string())
    })
    .await
    .map_err(|error| format!("reading the commit's config failed: {error}"))??;
    let Some(bytes) = bytes else {
        return Ok(None);
    };
    let content = String::from_utf8(bytes)
        .map_err(|error| format!("the commit's .cairn/config.yaml is not UTF-8: {error}"))?;
    let (settings, _) = crate::config::project_settings::parse_project_settings(&content)
        .map_err(|error| format!("the commit's .cairn/config.yaml does not load: {error}"))?;
    Ok(settings.publish)
}

pub(crate) fn note_base_advance(orch: &Orchestrator, project_id: &str) {
    let orch = orch.clone();
    let project_id = project_id.to_string();
    cairn_common::task::spawn(async move {
        if let Err(error) = start_on_merge(&orch, &project_id).await {
            log::warn!("publications: the merge trigger for project {project_id}: {error}");
        }
    });
}

async fn start_on_merge(orch: &Orchestrator, project_id: &str) -> Result<(), String> {
    let context = project_context(orch, project_id).await?;
    if !std::path::Path::new(&context.repository)
        .join(LEG_SCRIPT)
        .exists()
    {
        return Ok(());
    }
    let config = config_source(orch, project_id).await?;
    if crate::config::project_settings::untrusted_checkout(&config.source()).is_some() {
        return Ok(());
    }
    let commit = resolve_commit(&context, None).await?;
    let live_targets = live_targets_at(config, &context.store_dir, &commit).await?;
    if !merge_starts_a_publication(&live_targets) {
        return Ok(());
    }
    let request = StartRequest {
        trigger: "merge".into(),
        ..StartRequest::default()
    };
    record_start(orch, project_id, request, commit, live_targets).await?;
    Ok(())
}

#[doc(hidden)]
pub fn merge_starts_a_publication(live_targets: &[String]) -> bool {
    !live_targets.is_empty()
}

pub(crate) fn spawn_drive(orch: &Orchestrator, project_id: &str, kind: &str) {
    let orch = orch.clone();
    let (project_id, kind) = (project_id.to_string(), kind.to_string());
    cairn_common::task::spawn(async move {
        loop {
            let claimed = match ledger::claim_next(&orch.db.local, &project_id, &kind).await {
                Ok(Some(publication)) => publication,
                Ok(None) => return,
                Err(error) => {
                    log::warn!(
                        "publications for project {project_id} ({kind}): claim failed: {error}"
                    );
                    return;
                }
            };
            let id = claimed.id.clone();
            let run = cairn_common::task::spawn({
                let orch = orch.clone();
                async move { run_publication(&orch, &claimed).await }
            })
            .await;
            let fault = match run {
                Ok(Ok(())) => None,
                Ok(Err(error)) => Some(error),
                Err(join) => Some(format!("the publication actor panicked: {join}")),
            };
            if let Some(fault) = fault {
                log::warn!("publication {id}: {fault}");
                if let Err(error) = ledger::abandon(&orch.db.local, &id, &fault, now_ms()).await {
                    log::warn!("publication {id}: could not settle after `{fault}`: {error}");
                }
            }
            announce_settled(&kind, &project_id);
        }
    });
}

pub(crate) async fn boot(orch: &Orchestrator) {
    let interrupted = match ledger::interrupted(&orch.db.local).await {
        Ok(rows) => rows,
        Err(error) => {
            log::warn!("publications: could not read interrupted publications: {error}");
            Vec::new()
        }
    };
    for row in interrupted {
        match requeue(orch, &row).await {
            Ok(Some(started)) => log::info!(
                "publications: the restart interrupted {}; re-queued as {}",
                row.id,
                started.publication.id
            ),
            Ok(None) => {}
            Err(error) => {
                log::warn!(
                    "publications: {} was interrupted and could not be re-queued, so it settles as `{}`: {error}",
                    row.id,
                    ledger::RESTARTED_MID_LEG
                );
                if let Err(error) =
                    ledger::settle_interrupted(&orch.db.local, &row.id, now_ms()).await
                {
                    log::warn!("publications: could not settle {}: {error}", row.id);
                }
            }
        }
        announce_settled(&row.kind, &row.project_id);
    }
    match ledger::queued_lanes(&orch.db.local).await {
        Ok(lanes) => {
            for (project_id, kind) in lanes {
                spawn_drive(orch, &project_id, &kind);
            }
        }
        Err(error) => log::warn!("publications: could not read queued publications: {error}"),
    }
    spawn_heartbeat(orch);
    spawn_release_lag_watch(orch);
}

fn spawn_release_lag_watch(orch: &Orchestrator) {
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        let mut ticks = tokio::time::interval(Duration::from_secs(60 * 60));
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticks.tick().await;
            for project_id in publishing_projects(&orch).await {
                if let Err(error) = watch_release_lag(&orch, &project_id).await {
                    log::warn!("desktop release lag for project {project_id}: {error}");
                }
            }
        }
    });
}

async fn watch_release_lag(orch: &Orchestrator, project_id: &str) -> Result<(), String> {
    let context = project_context(orch, project_id).await?;
    let tip = resolve_commit(&context, None).await?;
    let Some(desktop) = publish_settings_at(
        config_source(orch, project_id).await?,
        &context.store_dir,
        &tip,
    )
    .await?
    .and_then(|publish| publish.desktop) else {
        return Ok(());
    };
    let (version, landed_ms) =
        crate::operator_requests::fenced_command::declared::default_version_landed(
            orch, project_id,
        )
        .await?;
    let (released, in_flight) = ledger::version_release_state(&orch.db.local, project_id, &version)
        .await
        .map_err(|error| error.to_string())?;
    let Some(notice) = desktop::release_lag(&version, landed_ms, released, in_flight, now_ms())
    else {
        return Ok(());
    };
    let Some(thread) = desktop.notify else {
        log::warn!("desktop release lag (no publish.desktop.notify thread): {notice}");
        return Ok(());
    };
    desktop::deliver_notice(
        orch,
        project_id,
        &thread,
        &notice,
        crate::messages::queued::DeliveryUrgency::Queue,
        &format!("desktop-release-lag:{project_id}:{version}"),
    )
    .await
}

fn spawn_heartbeat(orch: &Orchestrator) {
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        let mut ticks =
            tokio::time::interval_at(tokio::time::Instant::now() + *HEARTBEAT, *HEARTBEAT);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticks.tick().await;
            for project_id in publishing_projects(&orch).await {
                let request = StartRequest {
                    trigger: "heartbeat".into(),
                    ..StartRequest::default()
                };
                if let Err(error) = start(&orch, &project_id, request).await {
                    log::warn!("publications heartbeat for project {project_id}: {error}");
                }
            }
        }
    });
}

async fn publishing_projects(orch: &Orchestrator) -> Vec<String> {
    let mut projects = Vec::new();
    for db in orch.db.all_dbs().await {
        let rows = db
            .query_all(
                "SELECT id, repo_path FROM projects WHERE repo_path != '' AND default_branch IS NOT NULL",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await;
        match rows {
            Ok(rows) => projects.extend(
                rows.into_iter()
                    .filter(|(_, repo)| std::path::Path::new(repo).join(LEG_SCRIPT).exists())
                    .map(|(id, _)| id),
            ),
            Err(error) => log::warn!("publications heartbeat: project scan failed: {error}"),
        }
    }
    projects
}

pub async fn target_state(
    db: &LocalDb,
    protocol: i64,
    target: &str,
) -> Result<TargetState, String> {
    ledger::target_state(db, protocol, target)
        .await
        .map_err(|error| error.to_string())
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PublicationView {
    pub publication: Publication,
    pub project_key: String,
    pub uri: String,
    pub legs: Vec<PublicationLeg>,
}

pub async fn recent(orch: &Orchestrator, limit: usize) -> Result<Vec<PublicationView>, String> {
    let rows = ledger::list_recent(&orch.db.local, limit)
        .await
        .map_err(|error| error.to_string())?;
    let mut views = Vec::with_capacity(rows.len());
    for publication in rows {
        let legs = ledger::legs(&orch.db.local, &publication.id)
            .await
            .map_err(|error| error.to_string())?;
        let project_key = publication_project_key(orch, &publication).await;
        views.push(PublicationView {
            uri: cairn_uri::build_project_publication_uri(&project_key, &publication.id),
            publication,
            project_key,
            legs,
        });
    }
    Ok(views)
}

pub async fn leg_log_tail(
    orch: &Orchestrator,
    publication: &str,
    target: &str,
    leg: &str,
    lines: usize,
) -> Result<Vec<String>, String> {
    for segment in [publication, target, leg] {
        if segment.is_empty()
            || !segment
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
            || segment.starts_with('.')
        {
            return Err(format!("`{segment}` is not a publication, target or leg"));
        }
    }
    let path = leg_log_path(&orch.config_dir, publication, target, leg);
    match tokio::fs::read_to_string(&path).await {
        Ok(text) => {
            let all: Vec<&str> = text.lines().collect();
            let from = all.len().saturating_sub(lines.min(500));
            Ok(all[from..].iter().map(|line| line.to_string()).collect())
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(error) => Err(error.to_string()),
    }
}

pub fn leg_log_path(
    config_dir: &std::path::Path,
    publication: &str,
    target: &str,
    leg: &str,
) -> std::path::PathBuf {
    config_dir
        .join("publications")
        .join(publication)
        .join(format!("{target}.{leg}.log"))
}

struct ProjectContext {
    project_id: String,
    project_key: String,
    repository: String,
    store_dir: std::path::PathBuf,
    default_branch: String,
}

async fn project_context(orch: &Orchestrator, project_id: &str) -> Result<ProjectContext, String> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    let (project_key, repository, default_branch) = db
        .query_opt(
            "SELECT key, repo_path, default_branch FROM projects WHERE id = ?1",
            (project_id.to_string(),),
            |row| Ok((row.text(0)?, row.text(1)?, row.opt_text(2)?)),
        )
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("project {project_id} does not exist"))?;
    let default_branch =
        default_branch.ok_or_else(|| format!("project {project_key} has no default branch"))?;
    let store_dir = {
        let jj_binary_path = orch.jj_binary_path.clone();
        let config_dir = orch.config_dir.clone();
        let project_repo = std::path::PathBuf::from(&repository);
        tokio::task::spawn_blocking(move || {
            let jj = cairn_core_base::jj::environment(&jj_binary_path, &config_dir);
            cairn_core_base::jj::coordinate_repository(&jj, &config_dir, &project_repo)
        })
        .await
        .map_err(|error| format!("coordinate repository task failed: {error}"))??
    };
    Ok(ProjectContext {
        project_id: project_id.to_string(),
        project_key,
        repository,
        store_dir,
        default_branch,
    })
}

pub(crate) trait LegPlacer: Send + Sync {
    fn place(
        &self,
        request: PlannedCheckRequest,
    ) -> futures_util::future::BoxFuture<'_, Result<PlannedCheckBatchOutcome, String>>;
}

struct FleetPlacer(Orchestrator);

impl LegPlacer for FleetPlacer {
    fn place(
        &self,
        mut request: PlannedCheckRequest,
    ) -> futures_util::future::BoxFuture<'_, Result<PlannedCheckBatchOutcome, String>> {
        Box::pin(async move {
            // WHY: Dispatch requires a sealed configuration snapshot on Workspace check-class cells.
            let db =
                cairn_core_base::routing::owning_db_for_project(&self.0.db, &request.project_id)
                    .await
                    .map_err(|error| error.to_string())?;
            request.item.sealed_workspace_check = seal_workspace_command(
                &self.0,
                &db,
                &request.project_id,
                &request.store_dir,
                &request.sealed_commit,
            )
            .await?;
            submit_planned_check(&self.0, request).await
        })
    }
}

// WHY: Allow roughly 30 seconds for publisher reattachment plus the isolation probe's 60-second budget.
const PUBLISHER_SETTLE: Duration = Duration::from_secs(90);

// WHY: Subscribe before reading fleet state to avoid losing a publisher change between observation and wait.
trait SettleWatch: Send {
    fn next(&mut self, within: Duration) -> futures_util::future::BoxFuture<'_, ()>;
}

struct FleetSettleWatch(tokio::sync::watch::Receiver<u64>);

impl SettleWatch for FleetSettleWatch {
    fn next(&mut self, within: Duration) -> futures_util::future::BoxFuture<'_, ()> {
        Box::pin(async move {
            let until = tokio::time::Instant::now() + within;
            if let Ok(Err(_)) = tokio::time::timeout(within, self.0.changed()).await {
                tokio::time::sleep_until(until).await;
            }
        })
    }
}

struct Actor {
    db: Arc<LocalDb>,
    config_dir: PathBuf,
    policy: Arc<RedactionPolicy>,
    placer: Arc<dyn LegPlacer>,
    name_of: Arc<dyn Fn(&str) -> String + Send + Sync>,
    machines: Arc<dyn Fn() -> Vec<KnownMachinePlatform> + Send + Sync>,
    now: Arc<dyn Fn() -> u64 + Send + Sync>,
    elapsed: Arc<dyn Fn() -> Duration + Send + Sync>,
    publisher_changes: Arc<dyn Fn() -> Box<dyn SettleWatch> + Send + Sync>,
    project_key: String,
    interrupted: AtomicBool,
}

impl Actor {
    async fn of(orch: &Orchestrator, publication: &Publication) -> Self {
        let fleet = orch.clone();
        let machines = orch.clone();
        let changes = orch.clone();
        Self {
            db: orch.db.local.clone(),
            config_dir: orch.config_dir.clone(),
            policy: cairn_core_base::security::sanitize::redaction_policy(&orch.config_dir),
            placer: Arc::new(FleetPlacer(orch.clone())),
            name_of: Arc::new(move |executor: &str| fleet.fleet.executor_name_for_text(executor)),
            machines: Arc::new(move || machines.fleet.known_machine_platforms()),
            now: Arc::new(now_unix_ms),
            elapsed: {
                let origin = tokio::time::Instant::now();
                Arc::new(move || origin.elapsed())
            },
            publisher_changes: Arc::new(move || {
                Box::new(FleetSettleWatch(changes.fleet.publisher_changes()))
                    as Box<dyn SettleWatch>
            }),
            project_key: publication_project_key(orch, publication).await,
            interrupted: AtomicBool::new(false),
        }
    }

    async fn builders(
        &self,
        publication: &str,
        spec: TargetSpec,
        custody: PublicationCustody,
    ) -> plan::Builders {
        self.settle(publication, &[(spec, custody)]).await;
        plan::builders_for(spec, &(self.machines)(), custody, (self.now)())
    }

    async fn eligible_targets_csv(&self, publication: &str, live_targets: &[String]) -> String {
        let wanted: Vec<(TargetSpec, PublicationCustody)> = plan::EXECUTOR_TARGETS
            .iter()
            .filter(|spec| spec.os != "windows")
            .map(|spec| {
                let live = live_targets.iter().any(|live| live == spec.triple);
                (*spec, plan::custody_for(live))
            })
            .collect();
        self.settle(publication, &wanted).await;
        plan::eligible_targets_csv(&(self.machines)(), live_targets, (self.now)())
    }

    async fn settle(&self, publication: &str, wanted: &[(TargetSpec, PublicationCustody)]) {
        let mut changes = (self.publisher_changes)();
        // WHY: Wall time can step; it is only for isolation freshness, not for timing the wait.
        let started = (self.elapsed)();
        let mut logged = false;
        loop {
            let machines = (self.machines)();
            let now = (self.now)();
            let mut settling: Vec<String> = wanted
                .iter()
                .filter(|(spec, custody)| {
                    plan::builders_for(*spec, &machines, *custody, now)
                        .eligible
                        .is_empty()
                })
                .flat_map(|(spec, custody)| plan::settling_publishers(*spec, &machines, *custody))
                .collect();
            let waited = (self.elapsed)().saturating_sub(started);
            if settling.is_empty() || waited >= PUBLISHER_SETTLE {
                return;
            }
            if !logged {
                settling.sort();
                settling.dedup();
                log::info!(
                    "publication {publication}: waiting up to {}s for {} to attach and measure isolation",
                    PUBLISHER_SETTLE.as_secs(),
                    settling.join(", ")
                );
                logged = true;
            }
            changes.next(PUBLISHER_SETTLE - waited).await;
        }
    }
}

fn now_unix_ms() -> u64 {
    now_ms().max(0) as u64
}

struct LegSpec {
    target: String,
    leg: &'static str,
    command: String,
    priority: CellPriority,
    env: Vec<(String, String)>,
    os: &'static str,
    required_toolchains: Vec<String>,
    avoid: Vec<String>,
    timeout_ms: u64,
    custody: Option<PublicationCustody>,
    then: Option<&'static str>,
    phases: &'static [&'static str],
    poll: bool,
}

struct LegEnding {
    verdict: LegVerdict,
    build: Option<LegVerdict>,
    phases: Vec<LegVerdict>,
}

async fn run_publication(orch: &Orchestrator, publication: &Publication) -> Result<(), String> {
    let context = project_context(orch, &publication.project_id).await?;
    let commit = match &publication.commit {
        Some(commit) => commit.clone(),
        None => resolve_commit(&context, None).await?,
    };
    ledger::record_plan(&orch.db.local, &publication.id, Some(&commit), None, None)
        .await
        .map_err(|error| error.to_string())?;
    let actor = Actor::of(orch, publication).await;
    let summary = match publication.kind.as_str() {
        "toolPin" => run_tool_pin(&actor, &context, publication, &commit).await?,
        DESKTOP_RELEASE => {
            let desktop = publish_settings_at(
                config_source(orch, &publication.project_id).await?,
                &context.store_dir,
                &commit,
            )
            .await?
            .and_then(|publish| publish.desktop);
            if publication.mode != "shadow" {
                desktop::validate_settings_for(desktop.as_ref(), &publication.channel)?;
            }
            let effects = desktop::FleetEffects {
                orch: orch.clone(),
                project_id: publication.project_id.clone(),
                store: context.store_dir.clone(),
                notify: desktop::notify_of(desktop.as_ref()),
            };
            desktop::Release {
                actor: &actor,
                context: &context,
                publication,
                commit: &commit,
                effects: &effects,
                windows_poll: desktop::WINDOWS_POLL,
                windows_bound: desktop::WINDOWS_BOUND,
            }
            .run()
            .await?
        }
        _ => run_executor(&actor, &context, publication, &commit).await?,
    };
    finish(&actor, publication, &summary).await
}

// WHY: Leave interrupted rows running so boot can settle and link the retry without starting work during shutdown.
async fn finish(actor: &Actor, publication: &Publication, summary: &str) -> Result<(), String> {
    if actor.interrupted.load(Ordering::SeqCst) {
        log::info!(
            "publication {}: a runner stop interrupted it ({summary}); the next boot re-queues it",
            publication.id
        );
        return Ok(());
    }
    ledger::settle(&actor.db, &publication.id, summary, now_ms())
        .await
        .map_err(|error| error.to_string())
}

fn stopped_by_the_runner(result: &Result<CheckExecResult, CheckExecutionFailure>) -> bool {
    matches!(
        result,
        Err(CheckExecutionFailure::Cancelled(
            cairn_fleet::execution_lifetime::CancelCause::RunnerStopping
        ) | CheckExecutionFailure::LeftRunning(_))
    )
}

async fn run_tool_pin(
    actor: &Actor,
    context: &ProjectContext,
    publication: &Publication,
    commit: &str,
) -> Result<String, String> {
    let tool = publication
        .tool
        .clone()
        .ok_or("a toolPin publication names no tool")?;
    add_leg(actor, publication, &tool, "verify", 0, false).await?;
    let spec = TargetSpec {
        triple: "x86_64-unknown-linux-gnu",
        os: "linux",
        builder_arch: "x86_64",
    };
    let custody = PublicationCustody {
        publisher_required: false,
        kind: cairn_common::executor_protocol::PublicationKind::ToolPin,
    };
    let builders = actor.builders(&publication.id, spec, custody).await;
    if builders.eligible.is_empty() {
        settle_leg(
            actor,
            publication,
            &tool,
            "verify",
            &plan_deferral(&tool, spec, &builders),
        )
        .await?;
        return Ok(format!("{tool} pin verify deferred: no eligible builder"));
    }
    let ending = place_leg(
        actor,
        context,
        publication,
        commit,
        LegSpec {
            target: tool.clone(),
            leg: "verify",
            command: plan::tool_verify_command(&tool),
            priority: CellPriority::ReviewCheck,
            env: Vec::new(),
            os: "linux",
            required_toolchains: Vec::new(),
            avoid: builders.avoid,
            timeout_ms: SHORT_TIMEOUT_MS,
            custody: Some(custody),
            then: None,
            phases: &[],
            poll: false,
        },
    )
    .await?;
    Ok(format!("{tool} pin verify {}", ending.0.verdict.state()))
}

fn plan_deferral(target: &str, spec: TargetSpec, builders: &plan::Builders) -> LegVerdict {
    let reason = plan::no_builder_reason(spec, builders);
    LegVerdict::Deferred(reason.replacen(spec.triple, target, 1))
}

const COMBINE_MACHINE: TargetSpec = TargetSpec {
    triple: "x86_64-unknown-linux-gnu",
    os: "linux",
    builder_arch: "x86_64",
};

async fn run_executor(
    actor: &Actor,
    context: &ProjectContext,
    publication: &Publication,
    commit: &str,
) -> Result<String, String> {
    let live_targets = &publication.live_targets;
    add_leg(actor, publication, ALL_TARGETS, "plan", 0, false).await?;
    let eligible = actor
        .eligible_targets_csv(&publication.id, live_targets)
        .await;
    let plan_ending = place_leg(
        actor,
        context,
        publication,
        commit,
        LegSpec {
            target: ALL_TARGETS.into(),
            leg: "plan",
            command: plan::plan_command(&publication.id, &eligible, &publication.force_targets),
            priority: CellPriority::ReviewCheck,
            env: Vec::new(),
            os: "linux",
            required_toolchains: Vec::new(),
            avoid: Vec::new(),
            timeout_ms: SHORT_TIMEOUT_MS,
            custody: Some(plan::custody_for(false)),
            then: None,
            phases: &[],
            poll: false,
        },
    )
    .await?;
    let (verdict, documents) = plan_ending;
    if verdict.verdict != LegVerdict::Succeeded {
        return Ok(format!(
            "plan {}: {}",
            verdict.verdict.state(),
            verdict.verdict.reason().unwrap_or_default()
        ));
    }
    let Some(plan_document) = documents.last().cloned() else {
        return Ok("plan succeeded but printed no plan document".into());
    };
    ledger::record_plan(
        &actor.db,
        &publication.id,
        None,
        plan_document["protocolVersion"].as_i64(),
        Some(&plan_document),
    )
    .await
    .map_err(|error| error.to_string())?;
    let merge = publication.trigger == "merge";
    let targets: Vec<(plan::PlannedTarget, bool)> = plan::planned_targets(&plan_document)
        .into_iter()
        .map(|target| {
            let live = live_targets.contains(&target.triple);
            (target, live)
        })
        .filter(|(_, live)| *live || !merge)
        .collect();
    let stale_combined = plan::combined_live(&plan_document) == Some(false);
    if targets.is_empty() && !(stale_combined && !live_targets.is_empty()) {
        return Ok("the live release already serves every target at this commit".into());
    }
    for (index, (target, live)) in targets.iter().enumerate() {
        let seq = 1 + index as i64 * 3;
        add_leg(actor, publication, &target.triple, "build", seq, *live).await?;
        if *live {
            add_leg(actor, publication, &target.triple, "publish", seq + 1, true).await?;
        }
        add_leg(actor, publication, &target.triple, "verify", seq + 2, *live).await?;
    }
    let plan_text = plan_document.to_string();
    let runs = targets.iter().map(|(target, live)| {
        run_target(
            actor,
            context,
            publication,
            commit,
            target,
            *live,
            &plan_text,
        )
    });
    let endings = futures_util::future::join_all(runs).await;
    let mut counts = BTreeMap::<&'static str, usize>::new();
    let mut published = false;
    for ending in endings {
        let ending = ending?;
        published |= ending.published;
        for state in ending.states {
            *counts.entry(state).or_default() += 1;
        }
    }
    if !live_targets.is_empty() && (published || stale_combined) {
        let seq = 1 + targets.len() as i64 * 3;
        for state in run_combine(actor, context, publication, commit, seq).await? {
            *counts.entry(state).or_default() += 1;
        }
    }
    let mode = if live_targets.is_empty() {
        "shadow".to_string()
    } else {
        format!("live ({})", live_targets.join(", "))
    };
    Ok(format!(
        "{mode} publication of {} target(s) at protocol v{}: {}",
        targets.len(),
        plan_document["protocolVersion"],
        counts
            .iter()
            .map(|(state, count)| format!("{count} {state}"))
            .collect::<Vec<_>>()
            .join(", ")
    ))
}

struct TargetEnding {
    states: Vec<&'static str>,
    published: bool,
}

const PUBLISH_DID_NOT_SUCCEED: &str = "deferred: publish did not succeed";
const BUILD_DID_NOT_SUCCEED: &str = "deferred: build did not succeed";
const PUBLISH_RECORDED_NO_DIGEST: &str = "deferred: publish succeeded but recorded no manifest digest, so which manifest to verify is unknown";

#[allow(clippy::too_many_arguments)]
async fn run_target(
    actor: &Actor,
    context: &ProjectContext,
    publication: &Publication,
    commit: &str,
    target: &plan::PlannedTarget,
    live: bool,
    plan_text: &str,
) -> Result<TargetEnding, String> {
    let triple = target.triple.as_str();
    let legs: &[&str] = if live {
        &["build", "publish", "verify"]
    } else {
        &["build", "verify"]
    };
    let Some(spec) = plan::target_spec(triple) else {
        let refused = LegVerdict::Refused(format!(
            "the plan names a target this runner does not know: {triple}"
        ));
        for leg in legs {
            settle_leg(actor, publication, triple, leg, &refused).await?;
        }
        return Ok(TargetEnding {
            states: legs.iter().map(|_| "refused").collect(),
            published: false,
        });
    };
    let custody = plan::custody_for(live);
    let builders = actor.builders(&publication.id, spec, custody).await;
    let unplaced = if spec.os == "windows" {
        Some(LegVerdict::Refused(plan::WINDOWS_SIGNING_REFUSAL.into()))
    } else if builders.eligible.is_empty() {
        Some(LegVerdict::Deferred(plan::no_builder_reason(
            spec, &builders,
        )))
    } else if target.deferred {
        Some(LegVerdict::Deferred(plan_deferred_reason(target)))
    } else {
        None
    };
    let build_spec = LegSpec {
        target: triple.into(),
        leg: "build",
        command: if live {
            plan::live_build_command(&publication.id, triple, commit)
        } else {
            plan::build_command(&publication.id, triple, commit)
        },
        priority: CellPriority::ReviewCheck,
        env: vec![(plan::PLAN_ENV.into(), plan_text.into())],
        os: spec.os,
        required_toolchains: vec!["rust".into()],
        avoid: builders.avoid.clone(),
        timeout_ms: BUILD_TIMEOUT_MS,
        custody: Some(custody),
        then: live.then_some("publish"),
        phases: &[],
        poll: false,
    };
    let verify_spec = |published_sha256: Option<&str>| LegSpec {
        target: triple.into(),
        leg: "verify",
        command: plan::verify_command(&publication.id, triple, commit, published_sha256),
        priority: CellPriority::ReviewCheck,
        env: vec![(plan::PLAN_ENV.into(), plan_text.into())],
        os: "linux",
        required_toolchains: Vec::new(),
        avoid: Vec::new(),
        timeout_ms: SHORT_TIMEOUT_MS,
        custody: Some(plan::custody_for(false)),
        then: None,
        phases: &[],
        poll: false,
    };
    if !live {
        let build = match unplaced {
            Some(verdict) => {
                settle_leg(actor, publication, triple, "build", &verdict).await?;
                verdict
            }
            None => {
                place_leg(actor, context, publication, commit, build_spec)
                    .await?
                    .0
                    .verdict
            }
        };
        // WHY: Shadow verification checks the live release independently of whether this build succeeded.
        let verify = place_leg(actor, context, publication, commit, verify_spec(None))
            .await?
            .0
            .verdict;
        return Ok(TargetEnding {
            states: vec![build.state(), verify.state()],
            published: false,
        });
    }
    let (build, publish, manifest_sha256) = match unplaced {
        Some(verdict) => {
            settle_leg(actor, publication, triple, "build", &verdict).await?;
            settle_leg(actor, publication, triple, "publish", &verdict).await?;
            (verdict.clone(), verdict, None)
        }
        None => {
            let (ending, documents) =
                place_leg(actor, context, publication, commit, build_spec).await?;
            (
                ending.build.unwrap_or(LegVerdict::Succeeded),
                ending.verdict,
                published_manifest_sha256(&documents),
            )
        }
    };
    let verify = if publish != LegVerdict::Succeeded {
        let deferred = LegVerdict::Deferred(PUBLISH_DID_NOT_SUCCEED.into());
        settle_leg(actor, publication, triple, "verify", &deferred).await?;
        deferred
    } else if let Some(sha256) = manifest_sha256 {
        place_leg(
            actor,
            context,
            publication,
            commit,
            verify_spec(Some(&sha256)),
        )
        .await?
        .0
        .verdict
    } else {
        let deferred = LegVerdict::Deferred(PUBLISH_RECORDED_NO_DIGEST.into());
        settle_leg(actor, publication, triple, "verify", &deferred).await?;
        deferred
    };
    Ok(TargetEnding {
        states: vec![build.state(), publish.state(), verify.state()],
        published: publish == LegVerdict::Succeeded,
    })
}

fn plan_deferred_reason(target: &plan::PlannedTarget) -> String {
    let reason = target.reason.trim();
    if reason.starts_with("deferred:") {
        reason.to_string()
    } else if reason.is_empty() {
        plan::deferred_no_builder(&target.triple, "the plan found no eligible builder")
    } else {
        plan::deferred_no_builder(&target.triple, reason)
    }
}

async fn run_combine(
    actor: &Actor,
    context: &ProjectContext,
    publication: &Publication,
    commit: &str,
    seq: i64,
) -> Result<Vec<&'static str>, String> {
    add_leg(actor, publication, ALL_TARGETS, "combine", seq, true).await?;
    add_leg(actor, publication, ALL_TARGETS, "verify", seq + 1, true).await?;
    let custody = plan::custody_for(true);
    let builders = actor
        .builders(&publication.id, COMBINE_MACHINE, custody)
        .await;
    let (combine, combined_sha256) = if builders.eligible.is_empty() {
        let verdict = plan_deferral(ALL_TARGETS, COMBINE_MACHINE, &builders);
        settle_leg(actor, publication, ALL_TARGETS, "combine", &verdict).await?;
        (verdict, None)
    } else {
        let (ending, documents) = place_leg(
            actor,
            context,
            publication,
            commit,
            LegSpec {
                target: ALL_TARGETS.into(),
                leg: "combine",
                command: plan::combine_command(&publication.id, commit),
                priority: CellPriority::ReviewCheck,
                env: Vec::new(),
                os: COMBINE_MACHINE.os,
                required_toolchains: Vec::new(),
                avoid: builders.avoid,
                timeout_ms: SHORT_TIMEOUT_MS,
                custody: Some(custody),
                then: None,
                phases: &[],
                poll: false,
            },
        )
        .await?;
        let sha256 = assets_of(&documents)
            .and_then(|assets| assets.into_iter().next())
            .map(|asset| asset.sha256);
        (ending.verdict, sha256)
    };
    let verify = if combine != LegVerdict::Succeeded {
        let deferred = LegVerdict::Deferred("deferred: combine did not succeed".into());
        settle_leg(actor, publication, ALL_TARGETS, "verify", &deferred).await?;
        deferred
    } else if let Some(sha256) = combined_sha256 {
        place_leg(
            actor,
            context,
            publication,
            commit,
            LegSpec {
                target: ALL_TARGETS.into(),
                leg: "verify",
                command: plan::combined_verify_command(&publication.id, commit, &sha256),
                priority: CellPriority::ReviewCheck,
                env: Vec::new(),
                os: "linux",
                required_toolchains: Vec::new(),
                avoid: Vec::new(),
                timeout_ms: SHORT_TIMEOUT_MS,
                custody: Some(plan::custody_for(false)),
                then: None,
                phases: &[],
                poll: false,
            },
        )
        .await?
        .0
        .verdict
    } else {
        let deferred = LegVerdict::Deferred(
            "deferred: combine succeeded but recorded no digest, so which combined manifest to verify is unknown"
                .into(),
        );
        settle_leg(actor, publication, ALL_TARGETS, "verify", &deferred).await?;
        deferred
    };
    Ok(vec![combine.state(), verify.state()])
}

async fn add_leg(
    actor: &Actor,
    publication: &Publication,
    target: &str,
    leg: &str,
    seq: i64,
    live: bool,
) -> Result<(), String> {
    let mode = if live { "live" } else { "shadow" };
    ledger::add_leg(&actor.db, &publication.id, target, leg, seq, mode)
        .await
        .map_err(|error| error.to_string())
}

async fn settle_leg(
    actor: &Actor,
    publication: &Publication,
    target: &str,
    leg: &str,
    verdict: &LegVerdict,
) -> Result<(), String> {
    ledger::update_leg(
        &actor.db,
        &publication.id,
        target,
        leg,
        LegUpdate {
            state: Some(verdict.state().into()),
            reason: verdict.reason().map(str::to_string),
            ended_at: Some(now_ms()),
            ..LegUpdate::default()
        },
    )
    .await
    .map_err(|error| error.to_string())
}

pub(crate) fn assets_of(documents: &[Value]) -> Option<Vec<LegAsset>> {
    documents
        .iter()
        .rev()
        .find_map(|document| {
            document["assets"]
                .as_array()
                .filter(|assets| !assets.is_empty())
                .cloned()
        })
        .and_then(|assets| serde_json::from_value(Value::Array(assets)).ok())
}

fn last_field(documents: &[Value], key: &str) -> Option<Value> {
    documents
        .iter()
        .rev()
        .map(|document| &document[key])
        .find(|value| !value.is_null())
        .cloned()
}

fn published_manifest_sha256(documents: &[Value]) -> Option<String> {
    last_field(&documents_of(documents, &["publish"]), "manifestSha256")?
        .as_str()
        .filter(|sha256| sha256.len() == 64 && sha256.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .map(str::to_string)
}

fn documents_of(documents: &[Value], legs: &[&str]) -> Vec<Value> {
    documents
        .iter()
        .filter(|document| {
            document["leg"]
                .as_str()
                .is_some_and(|leg| legs.contains(&leg))
        })
        .cloned()
        .collect::<Vec<_>>()
}

fn split_verdicts(
    result: &Result<CheckExecResult, CheckExecutionFailure>,
    target: &str,
    documents: &[Value],
    streamed_build: bool,
) -> (LegVerdict, LegVerdict) {
    let build_documents = documents_of(documents, &["build", "manifest"]);
    let publish_documents = documents_of(documents, &["publish"]);
    let manifest_succeeded = documents_of(documents, &["manifest"])
        .iter()
        .any(|document| {
            ["error", "deferred", "refused"]
                .iter()
                .all(|key| document[*key].is_null())
        });
    let build = if streamed_build || manifest_succeeded || !publish_documents.is_empty() {
        LegVerdict::Succeeded
    } else {
        match result {
            Ok(ran) => match plan::completed_verdict(ran, &build_documents) {
                LegVerdict::Succeeded => {
                    LegVerdict::Failed("the batch ended without its manifest's result".into())
                }
                verdict => verdict,
            },
            Err(failure) => plan::failure_verdict(target, failure),
        }
    };
    let publish = if build != LegVerdict::Succeeded {
        LegVerdict::Deferred(BUILD_DID_NOT_SUCCEED.into())
    } else {
        match result {
            Ok(ran) => match plan::completed_verdict(ran, &publish_documents) {
                LegVerdict::Succeeded if publish_documents.is_empty() => {
                    LegVerdict::Failed("the batch ended without the publish leg's result".into())
                }
                verdict => verdict,
            },
            Err(failure) => plan::failure_verdict(target, failure),
        }
    };
    (build, publish)
}

async fn place_leg(
    actor: &Actor,
    context: &ProjectContext,
    publication: &Publication,
    commit: &str,
    spec: LegSpec,
) -> Result<(LegEnding, Vec<Value>), String> {
    let started_at = now_ms();
    let log_path = leg_log_path(&actor.config_dir, &publication.id, &spec.target, spec.leg);
    let log_ref = cairn_uri::build_project_publication_leg_log_uri(
        &actor.project_key,
        &publication.id,
        &spec.target,
        spec.leg,
    );
    ledger::update_leg(
        &actor.db,
        &publication.id,
        &spec.target,
        spec.leg,
        LegUpdate {
            state: Some("running".into()),
            started_at: Some(started_at),
            log_ref: Some(log_ref.clone()),
            ..LegUpdate::default()
        },
    )
    .await
    .map_err(|error| error.to_string())?;
    let name = format!("publish {} {}", spec.target, spec.leg);
    let split_done = Arc::new(AtomicBool::new(false));
    let (events, received) = tokio::sync::mpsc::unbounded_channel();
    let (finished, done) = tokio::sync::oneshot::channel();
    let recorder = cairn_common::task::spawn(progress::record(
        actor.db.clone(),
        progress::LegLog {
            publication: publication.id.clone(),
            target: spec.target.clone(),
            leg: spec.leg.to_string(),
            path: log_path.clone(),
            split: spec.then.map(|next_leg| progress::PhaseSplit {
                next_leg,
                log_ref: log_ref.clone(),
                done: split_done.clone(),
            }),
        },
        actor.policy.clone(),
        {
            let name_of = actor.name_of.clone();
            move |executor: &str| name_of(executor)
        },
        received,
        done,
    ));
    let board = crate::execution::checks::CheckStatusBoard::observed(
        &name,
        Arc::new(move |event| {
            let _ = events.send(event);
        }),
    );
    let owner_key = format!("publication:{}", publication.id);
    let outcome = actor
        .placer
        .place(PlannedCheckRequest {
            producer: crate::execution::checks::CheckProducer::new(
                crate::execution::checks::CheckConsumer::Requested,
                &owner_key,
            ),
            project_id: context.project_id.clone(),
            repository: context.repository.clone(),
            store_dir: context.store_dir.clone(),
            sealed_commit: commit.to_string(),
            requesting_job_id: owner_key.clone(),
            owner: CellOwnerRef {
                project_id: context.project_id.clone(),
                project_key: Some(context.project_key.clone()),
                issue_number: None,
                job_id: None,
                execution_seq: None,
                node_kind: Some(name.clone()),
            },
            priority: spec.priority,
            env: Vec::new(),
            item: PlannedCheckBatchItem {
                explicit_executor_name: None,
                recording_plan: None,
                sealed_workspace_check: None,
                index: 0,
                name: name.clone(),
                input_hash: format!("{}:{}:{}:{commit}", publication.id, spec.target, spec.leg),
                resource_identity: CheckResourceIdentityInput::Checkpoint {
                    name: format!("publish {} {} {}", publication.kind, spec.target, spec.leg),
                    command: spec.command.clone(),
                },
                command: spec.command.clone(),
                stream_id: format!(
                    "publication:{}:{}:{}",
                    publication.id, spec.target, spec.leg
                ),
                env: spec.env,
                transport: Default::default(),
                verdict_environment_names: Vec::new(),
                timeout_ms: spec.timeout_ms,
                executor: Some(ExecutorSelector {
                    os: Some(spec.os.into()),
                    required_toolchains: spec.required_toolchains,
                    ..ExecutorSelector::default()
                }),
                verdict_platforms: vec![spec.os.into()],
                resource_class: CheckResourceClass::Shared,
                infra_scopes: InfraScopes::head_only(&owner_key, commit),
                avoid_executor_ids: spec.avoid,
            },
            run_context: None,
            status_board: Some(board),
            on_complete: None,
            seat: cairn_fleet::seat::CheckSeat::Ordinary,
            publication: spec.custody,
        })
        .await;
    let _ = finished.send(());
    let progress_lines = recorder.await.unwrap_or_default();
    let request_id = outcome
        .as_ref()
        .ok()
        .and_then(|outcome| outcome.request.as_ref())
        .map(|request| request.request_id.clone());
    let result = match outcome {
        Ok(mut outcome) => outcome.results.remove(&0).unwrap_or_else(|| {
            Err(CheckExecutionFailure::Process(
                "placement returned no result for the leg".into(),
            ))
        }),
        Err(error) => Err(CheckExecutionFailure::Process(format!(
            "submission failed: {error}"
        ))),
    };
    if stopped_by_the_runner(&result) {
        actor.interrupted.store(true, Ordering::SeqCst);
    }
    let marker = if spec.leg == "plan" {
        plan::PLAN_RESULT_MARKER
    } else {
        plan::LEG_RESULT_MARKER
    };
    let (documents, builder, output) = match &result {
        Ok(ran) => (
            plan::marked_documents(&ran.output, marker),
            builder_name(actor, ran),
            ran.output.clone(),
        ),
        Err(_) => (Vec::new(), None, String::new()),
    };
    let phase_legs: Vec<&'static str> = std::iter::once(spec.leg)
        .chain(spec.phases.iter().copied())
        .collect();
    let phase_verdicts = (!spec.phases.is_empty())
        .then(|| desktop::phase_verdicts(&result, &spec.target, &documents, &phase_legs));
    let (build, verdict) = match spec.then {
        _ if phase_verdicts.is_some() => (
            None,
            phase_verdicts
                .as_ref()
                .and_then(|verdicts| verdicts.last().cloned())
                .unwrap_or(LegVerdict::Succeeded),
        ),
        Some(_) => {
            let (build, publish) = split_verdicts(
                &result,
                &spec.target,
                &documents,
                split_done.load(Ordering::SeqCst),
            );
            (Some(build), publish)
        }
        None => (
            None,
            match &result {
                Ok(ran) => plan::completed_verdict(ran, &documents),
                Err(failure) => plan::failure_verdict(&spec.target, failure),
            },
        ),
    };
    let output = if output.is_empty() {
        verdict.reason().unwrap_or_default().to_string()
    } else {
        output
    };
    let mut text = progress_lines.join("\n");
    if !text.is_empty() {
        text.push('\n');
    }
    let mut body = output;
    crate::security::Sanitizer::structural(&actor.policy).text_in_place(&mut body);
    text.push_str(&body);
    if !text.ends_with('\n') {
        text.push('\n');
    }
    if let Some(build) = &build {
        text.push_str(&ending_line("build", build));
    }
    match &phase_verdicts {
        Some(verdicts) => {
            for (leg, verdict) in phase_legs.iter().zip(verdicts) {
                text.push_str(&ending_line(leg, verdict));
            }
        }
        None => text.push_str(&ending_line(spec.then.unwrap_or(spec.leg), &verdict)),
    }
    if let Err(error) = tokio::fs::write(&log_path, text).await {
        log::warn!(
            "publication {}: could not write the {} {} log at {}: {error}",
            publication.id,
            spec.target,
            spec.leg,
            log_path.display()
        );
    }
    let ended_at = now_ms();
    match (spec.then, &build) {
        _ if phase_verdicts.is_some() => {
            let verdicts = phase_verdicts.as_deref().unwrap_or_default();
            let mut ran = true;
            for (leg, verdict) in phase_legs.iter().zip(verdicts) {
                let first = *leg == spec.leg;
                let succeeded = *verdict == LegVerdict::Succeeded;
                let leg_documents = documents
                    .iter()
                    .filter(|document| {
                        document["leg"] == *leg && document["target"] == spec.target.as_str()
                    })
                    .cloned()
                    .collect::<Vec<_>>();
                ledger::update_leg(
                    &actor.db,
                    &publication.id,
                    &spec.target,
                    leg,
                    LegUpdate {
                        state: Some(verdict.state().into()),
                        reason: verdict.reason().map(str::to_string),
                        builder: builder.clone().filter(|_| ran),
                        started_at: (!first && ran).then_some(started_at),
                        ended_at: Some(ended_at),
                        assets: assets_of(&leg_documents).filter(|_| succeeded),
                        artifact_location: last_field(&leg_documents, "artifactLocation")
                            .and_then(|value| value.as_str().map(str::to_string))
                            .filter(|_| succeeded && publication.mode == "live"),
                        verifier: last_field(&leg_documents, "verifier"),
                        log_ref: Some(log_ref.clone()),
                        request_id: request_id.clone().filter(|_| first),
                        ..LegUpdate::default()
                    },
                )
                .await
                .map_err(|error| error.to_string())?;
                ran = succeeded;
            }
        }
        (Some(next_leg), Some(build)) => {
            let build_documents = documents_of(&documents, &["build", "manifest"]);
            let publish_documents = documents_of(&documents, &[next_leg]);
            if !split_done.load(Ordering::SeqCst) {
                ledger::update_leg(
                    &actor.db,
                    &publication.id,
                    &spec.target,
                    spec.leg,
                    LegUpdate {
                        state: Some(build.state().into()),
                        reason: build.reason().map(str::to_string),
                        builder: builder.clone(),
                        ended_at: Some(ended_at),
                        assets: assets_of(&documents_of(&documents, &["build"])),
                        verifier: last_field(&documents_of(&documents, &["manifest"]), "verifier"),
                        build_jobs: last_field(&build_documents, "buildJobs"),
                        ..LegUpdate::default()
                    },
                )
                .await
                .map_err(|error| error.to_string())?;
            }
            let succeeded = verdict == LegVerdict::Succeeded;
            ledger::update_leg(
                &actor.db,
                &publication.id,
                &spec.target,
                next_leg,
                LegUpdate {
                    state: Some(verdict.state().into()),
                    reason: verdict.reason().map(str::to_string),
                    builder: builder.filter(|_| *build == LegVerdict::Succeeded),
                    started_at: (*build == LegVerdict::Succeeded
                        && !split_done.load(Ordering::SeqCst))
                    .then_some(ended_at),
                    ended_at: Some(ended_at),
                    assets: assets_of(&publish_documents).filter(|_| succeeded),
                    artifact_location: last_field(&publish_documents, "artifactLocation")
                        .and_then(|value| value.as_str().map(str::to_string))
                        .filter(|_| succeeded),
                    log_ref: Some(log_ref),
                    request_id: request_id.filter(|_| *build == LegVerdict::Succeeded),
                    ..LegUpdate::default()
                },
            )
            .await
            .map_err(|error| error.to_string())?;
        }
        _ if spec.poll && matches!(verdict, LegVerdict::Deferred(_)) && !documents.is_empty() => {}
        _ => {
            let verifier = last_field(&documents, "verifier").filter(|_| spec.leg != "plan");
            ledger::update_leg(
                &actor.db,
                &publication.id,
                &spec.target,
                spec.leg,
                LegUpdate {
                    state: Some(verdict.state().into()),
                    reason: verdict.reason().map(str::to_string),
                    builder,
                    ended_at: Some(ended_at),
                    assets: assets_of(&documents),
                    verifier,
                    build_jobs: last_field(&documents, "buildJobs"),
                    ..LegUpdate::default()
                },
            )
            .await
            .map_err(|error| error.to_string())?;
        }
    }
    Ok((
        LegEnding {
            verdict,
            build,
            phases: phase_verdicts.unwrap_or_default(),
        },
        documents,
    ))
}

fn ending_line(leg: &str, verdict: &LegVerdict) -> String {
    format!(
        "{}{leg} ended {}{}\n",
        progress::CAIRN_LINE,
        verdict.state(),
        verdict
            .reason()
            .map(|reason| format!(": {reason}"))
            .unwrap_or_default()
    )
}

fn builder_name(actor: &Actor, ran: &CheckExecResult) -> Option<String> {
    ran.provenance
        .as_ref()
        .map(|meta| meta.executor_id.as_str())
        .filter(|id| !id.is_empty())
        .map(|id| (actor.name_of)(id))
}

async fn publication_project_key(orch: &Orchestrator, publication: &Publication) -> String {
    let id = publication.project_id.clone();
    match cairn_core_base::routing::owning_db_for_project(&orch.db, &id).await {
        Ok(db) => db
            .query_opt(
                "SELECT key FROM projects WHERE id = ?1",
                (id.clone(),),
                |row| row.text(0),
            )
            .await
            .ok()
            .flatten()
            .unwrap_or(id),
        Err(_) => id,
    }
}

#[cfg(test)]
mod tests {
    mod actor {
        use super::super::*;
        use cairn_common::executor_protocol::{
            CellCommandClass, PublishIsolationEvidence, PublishIsolationVerdict,
        };
        use serde_json::json;
        use std::sync::atomic::AtomicU64;
        use std::sync::Mutex;

        const LINUX: &str = "x86_64-unknown-linux-gnu";
        const MAC: &str = "aarch64-apple-darwin";

        #[derive(Debug, Clone)]
        struct Placed {
            name: String,
            checkpoint_name: String,
            command: String,
            custody: Option<PublicationCustody>,
            env: Vec<(String, String)>,
        }

        type Script = Box<dyn Fn(&str) -> (i32, String) + Send + Sync>;

        struct FakePlacer {
            script: Script,
            placed: Mutex<Vec<Placed>>,
            requests: Mutex<Vec<PlannedCheckRequest>>,
            stopped: Mutex<Vec<String>>,
            held: Mutex<BTreeMap<String, String>>,
        }

        impl LegPlacer for FakePlacer {
            fn place(
                &self,
                request: PlannedCheckRequest,
            ) -> futures_util::future::BoxFuture<'_, Result<PlannedCheckBatchOutcome, String>>
            {
                self.requests.lock().unwrap().push(request.clone());
                let item = &request.item;
                let CheckResourceIdentityInput::Checkpoint { name, .. } = &item.resource_identity
                else {
                    panic!("publication placement must use a checkpoint identity");
                };
                self.placed.lock().unwrap().push(Placed {
                    name: item.name.clone(),
                    checkpoint_name: name.clone(),
                    command: item.command.clone(),
                    custody: request.publication,
                    env: item.env.clone(),
                });
                if self.stopped.lock().unwrap().contains(&item.name) {
                    return Box::pin(async move {
                        Ok(PlannedCheckBatchOutcome {
                            results: std::collections::HashMap::from([(
                                0,
                                Err(CheckExecutionFailure::Cancelled(
                                    cairn_fleet::execution_lifetime::CancelCause::RunnerStopping,
                                )),
                            )]),
                            request: None,
                            delta: None,
                            store_dir: None,
                        })
                    });
                }
                let (exit, output) = (self.script)(&item.name);
                let until = self.held.lock().unwrap().get(&item.name).cloned();
                Box::pin(async move {
                    while let Some(until) = &until {
                        if self
                            .placed
                            .lock()
                            .unwrap()
                            .iter()
                            .any(|leg| leg.name == *until)
                        {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    Ok(PlannedCheckBatchOutcome {
                        results: std::collections::HashMap::from([(
                            0,
                            Ok(CheckExecResult {
                                exit_code: Some(exit),
                                output,
                                timed_out: false,
                                duration_ms: None,
                                provenance: None,
                                publication: None,
                                unapplied_changes: Vec::new(),
                            }),
                        )]),
                        request: None,
                        delta: None,
                        store_dir: None,
                    })
                })
            }
        }

        fn machine(name: &str, os: &str, role: crate::fleet::MachineRole) -> KnownMachinePlatform {
            KnownMachinePlatform {
                executor_id: name.into(),
                name: name.into(),
                os: os.into(),
                arch: if os == "macos" { "aarch64" } else { "x86_64" }.into(),
                toolchains: Some(vec!["rust".into(), "bun".into()]),
                role,
                publish_isolation: (role == crate::fleet::MachineRole::PublishOnly).then(|| {
                    PublishIsolationEvidence {
                        verdict: PublishIsolationVerdict::Pass,
                        measured_at_unix_ms: now_unix_ms(),
                        windows_owner_gap: None,
                        lines: Vec::new(),
                    }
                }),
                effective_isolation: None,
                publish_kinds: cairn_common::executor_protocol::PublicationKind::PUBLISHER_DEFAULT
                    .to_vec(),
            }
        }

        fn result(document: Value) -> String {
            format!("{}{document}\n", plan::LEG_RESULT_MARKER)
        }

        const COMBINED_SHA: &str =
            "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";

        const MANIFEST_SHA: &str =
            "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";

        fn combined_output() -> String {
            result(json!({"leg": "combine", "target": "all", "assets": [
                {"name": "executor-manifest-v171.json", "sha256": COMBINED_SHA, "size": 9}
            ]}))
        }

        fn asset() -> Value {
            json!([{"name": "cairn-exec-v171-x", "sha256": "a".repeat(64), "size": 3}])
        }

        fn plan_output(targets: &[(&str, bool)], combined_live: bool) -> String {
            let plans: Vec<Value> = targets
                .iter()
                .map(|(target, publish)| {
                    json!({"target": target, "publish": publish, "deferred": false, "reason": "changed"})
                })
                .collect();
            format!(
                "{}{}\n",
                plan::PLAN_RESULT_MARKER,
                json!({"protocolVersion": 171, "plans": plans, "combinedLive": combined_live})
            )
        }

        fn publisher_output(publish_ok: bool) -> (i32, String) {
            let mut out = result(json!({"leg": "build", "target": LINUX, "assets": asset()}));
            out.push_str(&result(json!({"leg": "manifest", "target": LINUX, "verifier": {"check": "manifest-shape", "result": "pass"}})));
            if publish_ok {
                out.push_str(&result(json!({"leg": "publish", "target": LINUX, "assets": asset(), "manifestSha256": MANIFEST_SHA, "artifactLocation": "https://github.com/bleugreenlab/cairn/releases/tag/executor-protocol-v171"})));
                (0, out)
            } else {
                out.push_str(&result(
                    json!({"leg": "publish", "target": LINUX, "error": "upload refused: 403"}),
                ));
                (1, out)
            }
        }

        struct Harness {
            _dir: tempfile::TempDir,
            db: Arc<LocalDb>,
            actor: Actor,
            placer: Arc<FakePlacer>,
            context: ProjectContext,
            settle: FakeSettle,
        }

        type Step = Box<dyn FnOnce(&mut Vec<KnownMachinePlatform>, u64) + Send>;

        #[derive(Clone)]
        struct FakeSettle {
            fleet: Fleet,
            clock: Arc<AtomicU64>,
            monotonic_ms: Arc<AtomicU64>,
            steps: Arc<Mutex<std::collections::VecDeque<Step>>>,
            asked: Arc<Mutex<Vec<Duration>>>,
            forbidden: Arc<AtomicBool>,
        }

        impl FakeSettle {
            fn then(
                &self,
                step: impl FnOnce(&mut Vec<KnownMachinePlatform>, u64) + Send + 'static,
            ) {
                self.steps.lock().unwrap().push_back(Box::new(step));
            }

            fn asked(&self) -> Vec<Duration> {
                self.asked.lock().unwrap().clone()
            }

            fn forbid(&self) {
                self.forbidden.store(true, Ordering::SeqCst);
            }
        }

        impl SettleWatch for FakeSettle {
            fn next(&mut self, within: Duration) -> futures_util::future::BoxFuture<'_, ()> {
                assert!(
                    !self.forbidden.load(Ordering::SeqCst),
                    "a leg waited for a publisher ({within:?})"
                );
                self.asked.lock().unwrap().push(within);
                let step = self.steps.lock().unwrap().pop_front();
                match step {
                    Some(step) => {
                        self.monotonic_ms.fetch_add(5_000, Ordering::SeqCst);
                        let now = self.clock.fetch_add(5_000, Ordering::SeqCst) + 5_000;
                        step(&mut self.fleet.lock().unwrap(), now);
                    }
                    None => {
                        let within = within.as_millis() as u64;
                        self.monotonic_ms.fetch_add(within, Ordering::SeqCst);
                        self.clock.fetch_add(within, Ordering::SeqCst);
                    }
                }
                Box::pin(async {})
            }
        }

        fn unattached(mut machine: KnownMachinePlatform) -> KnownMachinePlatform {
            machine.toolchains = None;
            machine.publish_isolation = None;
            machine
        }

        fn attach(
            machines: &mut [KnownMachinePlatform],
            name: &str,
            verdict: PublishIsolationVerdict,
            at: u64,
        ) {
            let machine = machines
                .iter_mut()
                .find(|machine| machine.name == name)
                .unwrap_or_else(|| panic!("no {name} in the fleet"));
            machine.toolchains = Some(vec!["rust".into(), "bun".into()]);
            machine.publish_isolation = Some(PublishIsolationEvidence {
                verdict,
                measured_at_unix_ms: at,
                windows_owner_gap: None,
                lines: Vec::new(),
            });
        }

        type Fleet = Arc<Mutex<Vec<KnownMachinePlatform>>>;

        async fn harness(machines: Vec<KnownMachinePlatform>, script: Script) -> Harness {
            harness_with(
                Arc::new(Mutex::new(machines)),
                Arc::new(AtomicU64::new(now_unix_ms())),
                script,
            )
            .await
        }

        async fn harness_with(fleet: Fleet, clock: Arc<AtomicU64>, script: Script) -> Harness {
            let dir = tempfile::tempdir().unwrap();
            let db = Arc::new(
                LocalDb::open_migrated_for_test(dir.path().join("ledger.db"))
                    .await
                    .unwrap(),
            );
            let placer = Arc::new(FakePlacer {
                script,
                placed: Mutex::new(Vec::new()),
                requests: Mutex::new(Vec::new()),
                stopped: Mutex::new(Vec::new()),
                held: Mutex::default(),
            });
            let settle = FakeSettle {
                fleet: fleet.clone(),
                clock: clock.clone(),
                monotonic_ms: Arc::default(),
                steps: Arc::default(),
                asked: Arc::default(),
                forbidden: Arc::default(),
            };
            let watch = settle.clone();
            let monotonic = settle.monotonic_ms.clone();
            let actor = Actor {
                db: db.clone(),
                config_dir: dir.path().to_path_buf(),
                policy: cairn_core_base::security::sanitize::redaction_policy(dir.path()),
                placer: placer.clone(),
                name_of: Arc::new(|id: &str| id.to_string()),
                machines: Arc::new(move || fleet.lock().unwrap().clone()),
                now: Arc::new(move || clock.load(Ordering::SeqCst)),
                elapsed: Arc::new(move || Duration::from_millis(monotonic.load(Ordering::SeqCst))),
                publisher_changes: Arc::new(move || {
                    Box::new(watch.clone()) as Box<dyn SettleWatch>
                }),
                project_key: "cairn".into(),
                interrupted: AtomicBool::new(false),
            };
            let context = ProjectContext {
                project_id: "p".into(),
                project_key: "cairn".into(),
                repository: dir.path().display().to_string(),
                store_dir: dir.path().to_path_buf(),
                default_branch: "main".into(),
            };
            Harness {
                _dir: dir,
                db,
                actor,
                placer,
                context,
                settle,
            }
        }

        impl Harness {
            async fn run(
                &self,
                trigger: &str,
                live_targets: &[&str],
            ) -> (String, Vec<PublicationLeg>) {
                let publication = self.claim(trigger, live_targets, &[]).await;
                let summary =
                    run_executor(&self.actor, &self.context, &publication, &"c".repeat(40))
                        .await
                        .unwrap();
                (summary, ledger::legs(&self.db, "pub-1").await.unwrap())
            }

            async fn claim(
                &self,
                trigger: &str,
                live_targets: &[&str],
                force: &[&str],
            ) -> Publication {
                ledger::start(
                    &self.db,
                    NewPublication {
                        id: "pub-1".into(),
                        project_id: "p".into(),
                        kind: "executor".into(),
                        commit: Some("c".repeat(40)),
                        trigger: trigger.into(),
                        requested_by: None,
                        force_targets: force.iter().map(|t| t.to_string()).collect(),
                        tool: None,
                        mode: if live_targets.is_empty() {
                            "shadow"
                        } else {
                            "live"
                        }
                        .into(),
                        live_targets: live_targets.iter().map(|t| t.to_string()).collect(),
                        created_at: 1,
                        act_id: None,
                        version: None,
                        start_key: None,
                        channel: "stable".into(),
                    },
                    "",
                )
                .await
                .unwrap();
                ledger::claim_next(&self.db, "p", "executor")
                    .await
                    .unwrap()
                    .unwrap()
            }

            fn placed(&self) -> Vec<Placed> {
                self.placer.placed.lock().unwrap().clone()
            }

            fn requests(&self) -> Vec<PlannedCheckRequest> {
                self.placer.requests.lock().unwrap().clone()
            }

            fn interactive_legs(&self) -> Vec<String> {
                self.requests()
                    .into_iter()
                    .filter(|request| request.priority != CellPriority::ReviewCheck)
                    .map(|request| {
                        assert_eq!(request.priority, CellPriority::AgentInteractive);
                        request.item.name
                    })
                    .collect()
            }
        }

        fn row<'a>(legs: &'a [PublicationLeg], target: &str, leg: &str) -> &'a PublicationLeg {
            legs.iter()
                .find(|row| row.target == target && row.leg == leg)
                .unwrap_or_else(|| panic!("no {target} {leg} row in {legs:#?}"))
        }

        fn states(legs: &[PublicationLeg]) -> Vec<(String, String, String, String)> {
            legs.iter()
                .map(|row| {
                    (
                        row.target.clone(),
                        row.leg.clone(),
                        row.mode.clone(),
                        row.state.clone(),
                    )
                })
                .collect()
        }

        fn fleet() -> Vec<KnownMachinePlatform> {
            use crate::fleet::MachineRole;
            vec![
                machine("fedora", "linux", MachineRole::General),
                machine("cairn-publish", "linux", MachineRole::PublishOnly),
                machine("mac", "macos", MachineRole::General),
            ]
        }

        fn measure(fleet: &Fleet, name: &str, verdict: PublishIsolationVerdict, at: u64) {
            let mut machines = fleet.lock().unwrap();
            let machine = machines
                .iter_mut()
                .find(|machine| machine.name == name)
                .unwrap_or_else(|| panic!("no {name} in the fleet"));
            machine.publish_isolation = Some(PublishIsolationEvidence {
                verdict,
                measured_at_unix_ms: at,
                windows_owner_gap: None,
                lines: Vec::new(),
            });
        }

        const MINUTE_MS: u64 = 60_000;

        #[tokio::test]
        async fn combine_reads_the_fleet_when_it_is_laid_out() {
            let fleet: Fleet = Arc::new(Mutex::new(fleet()));
            let changes = fleet.clone();
            let h = harness_with(
                fleet,
                Arc::new(AtomicU64::new(now_unix_ms())),
                Box::new(move |name: &str| match name {
                    "publish all plan" => (0, plan_output(&[(LINUX, true)], true)),
                    "publish x86_64-unknown-linux-gnu build" => {
                        measure(
                            &changes,
                            "cairn-publish",
                            PublishIsolationVerdict::Fail {
                                reason: "the runner's credentials are readable".into(),
                            },
                            now_unix_ms(),
                        );
                        publisher_output(true)
                    }
                    "publish x86_64-unknown-linux-gnu verify" => {
                        (0, result(json!({"leg": "verify"})))
                    }
                    other => panic!("{other} must not be placed"),
                }),
            )
            .await;
            let (_, legs) = h.run("manual", &[LINUX]).await;
            for leg in ["build", "publish", "verify"] {
                assert_eq!(row(&legs, LINUX, leg).state, "succeeded", "{leg}");
            }
            let combine = row(&legs, "all", "combine");
            assert_eq!(combine.state, "deferred");
            let reason = combine.reason.as_deref().unwrap();
            assert!(
                reason.contains("cairn-publish") && reason.contains("isolation FAIL"),
                "{reason}"
            );
            assert_eq!(row(&legs, "all", "verify").state, "deferred");
            assert!(h
                .placed()
                .iter()
                .all(|placed| !placed.name.starts_with("publish all ")
                    || placed.name == "publish all plan"));
        }

        #[tokio::test]
        async fn a_target_the_plan_deferred_keeps_the_plans_reason_when_a_builder_appears() {
            use crate::fleet::MachineRole;
            let plan_reason =
                "deferred: no eligible builder for x86_64-unknown-linux-gnu: placement found none";
            let fleet: Fleet = Arc::new(Mutex::new(vec![
                machine("fedora", "linux", MachineRole::General),
                machine("mac", "macos", MachineRole::General),
            ]));
            let changes = fleet.clone();
            let h = harness_with(
                fleet,
                Arc::new(AtomicU64::new(now_unix_ms())),
                Box::new(move |name: &str| match name {
                    "publish all plan" => {
                        changes.lock().unwrap().push(machine(
                            "cairn-publish",
                            "linux",
                            MachineRole::PublishOnly,
                        ));
                        (
                            0,
                            format!(
                                "{}{}\n",
                                plan::PLAN_RESULT_MARKER,
                                json!({"protocolVersion": 171, "combinedLive": true, "plans": [
                                    {"target": LINUX, "publish": false, "deferred": true, "reason": plan_reason}
                                ]})
                            ),
                        )
                    }
                    other => panic!("{other} must not be placed"),
                }),
            )
            .await;
            let (_, legs) = h.run("manual", &[LINUX]).await;
            for leg in ["build", "publish"] {
                let row = row(&legs, LINUX, leg);
                assert_eq!(
                    (row.state.as_str(), row.reason.as_deref()),
                    ("deferred", Some(plan_reason)),
                    "{leg}"
                );
            }
            assert_eq!(row(&legs, LINUX, "verify").state, "deferred");
            let placed = h.placed();
            assert_eq!(placed.len(), 1, "only the plan was placed");
            let eligible = placed[0]
                .command
                .split("--eligible-targets=")
                .nth(1)
                .and_then(|rest| rest.split_whitespace().next())
                .unwrap();
            assert!(
                !eligible.split(',').any(|target| target == LINUX),
                "{eligible}"
            );
        }

        #[tokio::test]
        async fn a_live_targets_publisher_that_attaches_after_claim_is_offered_to_the_plan() {
            use crate::fleet::MachineRole;
            let fleet: Fleet = Arc::new(Mutex::new(vec![
                machine("fedora", "linux", MachineRole::General),
                unattached(machine("cairn-publish", "linux", MachineRole::PublishOnly)),
                machine("mac", "macos", MachineRole::General),
            ]));
            let h = harness_with(
                fleet,
                Arc::new(AtomicU64::new(now_unix_ms())),
                Box::new(|name: &str| match name {
                    "publish all plan" => (
                        0,
                        format!(
                            "{}{}\n",
                            plan::PLAN_RESULT_MARKER,
                            json!({"protocolVersion": 171, "combinedLive": true, "plans": []})
                        ),
                    ),
                    other => panic!("{other} must not be placed"),
                }),
            )
            .await;
            h.settle.then(|machines, now| {
                attach(
                    machines,
                    "cairn-publish",
                    PublishIsolationVerdict::Pass,
                    now,
                )
            });
            h.run("manual", &[LINUX]).await;
            let placed = h.placed();
            let eligible = placed[0]
                .command
                .split("--eligible-targets=")
                .nth(1)
                .and_then(|rest| rest.split_whitespace().next())
                .unwrap();
            assert!(
                eligible.split(',').any(|target| target == LINUX),
                "{eligible}"
            );
            assert_eq!(h.settle.asked().len(), 1);
        }

        #[tokio::test]
        async fn a_live_target_publishes_then_verifies_then_combines_in_order() {
            let h = harness(
                fleet(),
                Box::new(|name: &str| match name {
                    "publish all plan" => (0, plan_output(&[(LINUX, true), (MAC, true)], true)),
                    "publish x86_64-unknown-linux-gnu build" => publisher_output(true),
                    "publish aarch64-apple-darwin build" => (
                        0,
                        result(json!({"leg": "manifest", "target": MAC, "assets": asset()})),
                    ),
                    "publish all combine" => (0, combined_output()),
                    _ => (0, result(json!({"leg": "verify"}))),
                }),
            )
            .await;
            let (_, legs) = h.run("manual", &[LINUX]).await;
            let mut got = states(&legs);
            got.sort();
            let ok = |target: &str, leg: &str, mode: &str| {
                (target.into(), leg.into(), mode.into(), "succeeded".into())
            };
            let mut expected = vec![
                ok("all", "plan", "shadow"),
                ok(LINUX, "build", "live"),
                ok(LINUX, "publish", "live"),
                ok(LINUX, "verify", "live"),
                ok(MAC, "build", "shadow"),
                ok(MAC, "verify", "shadow"),
                ok("all", "combine", "live"),
                ok("all", "verify", "live"),
            ];
            expected.sort();
            assert_eq!(got, expected);
            let publish = row(&legs, LINUX, "publish");
            assert_eq!(
                publish.artifact_location.as_deref(),
                Some("https://github.com/bleugreenlab/cairn/releases/tag/executor-protocol-v171")
            );
            assert_eq!(publish.assets.len(), 1);
            assert_eq!(row(&legs, LINUX, "build").assets.len(), 1);
            assert!(row(&legs, MAC, "build").artifact_location.is_none());
            let placed = h.placed();
            let order: Vec<&str> = placed
                .iter()
                .map(|placed| placed.name.as_str())
                .filter(|name| !name.contains(MAC))
                .collect();
            assert_eq!(
                order,
                [
                    "publish all plan",
                    "publish x86_64-unknown-linux-gnu build",
                    "publish x86_64-unknown-linux-gnu verify",
                    "publish all combine",
                    "publish all verify",
                ]
            );
            let custody = |name: &str| {
                placed
                    .iter()
                    .find(|placed| placed.name == name)
                    .unwrap()
                    .custody
                    .map(|custody| custody.publisher_required)
            };
            assert_eq!(
                custody("publish x86_64-unknown-linux-gnu build"),
                Some(true)
            );
            assert_eq!(custody("publish all combine"), Some(true));
            assert_eq!(custody("publish aarch64-apple-darwin build"), Some(false));
            assert_eq!(
                custody("publish x86_64-unknown-linux-gnu verify"),
                Some(false)
            );
            let live_build = placed
                .iter()
                .find(|placed| placed.name == "publish x86_64-unknown-linux-gnu build")
                .unwrap();
            assert_eq!(
                CellCommandClass::classify(&live_build.command),
                CellCommandClass::ReleaseBuild
            );
            assert!(live_build.command.contains("publish-leg.ts publish"));
            assert!(h.interactive_legs().is_empty());
            assert_eq!(
                live_build.checkpoint_name,
                "publish executor x86_64-unknown-linux-gnu build"
            );
            let command = |name: &str| {
                &placed
                    .iter()
                    .find(|placed| placed.name == name)
                    .unwrap()
                    .command
            };
            let target_verify = command("publish x86_64-unknown-linux-gnu verify");
            assert!(
                target_verify.ends_with(&format!("--after-publish --expect-sha256 {MANIFEST_SHA}")),
                "the target's verify waits for the manifest its publish uploaded: {target_verify}"
            );
            let shadow_verify = command("publish aarch64-apple-darwin verify");
            assert!(
                !shadow_verify.contains("--after-publish")
                    && !shadow_verify.contains("--expect-sha256"),
                "{shadow_verify}"
            );
            let combined_verify = placed
                .iter()
                .find(|placed| placed.name == "publish all verify")
                .unwrap();
            assert!(
                combined_verify
                    .command
                    .ends_with(&format!("--after-publish --expect-sha256 {}", COMBINED_SHA)),
                "the combined verify waits for the bytes its combine uploaded: {}",
                combined_verify.command
            );
        }

        #[tokio::test]
        async fn tool_pin_verify_uses_its_own_placement_suite() {
            let h = harness(
                fleet(),
                Box::new(|name| {
                    assert_eq!(name, "publish codex verify");
                    (0, result(json!({"leg": "verify", "target": "codex"})))
                }),
            )
            .await;
            let commit = "c".repeat(40);
            let request = StartRequest {
                kind: Some("toolPin".into()),
                tool: Some("codex".into()),
                trigger: "manual".into(),
                ..Default::default()
            };
            let queued = new_publication("p", &request, commit.clone(), Vec::new());
            ledger::start(&h.db, queued, "").await.unwrap();
            let publication = ledger::claim_next(&h.db, "p", "toolPin")
                .await
                .unwrap()
                .unwrap();

            run_tool_pin(&h.actor, &h.context, &publication, &commit)
                .await
                .unwrap();

            let placed = h.placed();
            assert_eq!(placed.len(), 1);
            assert_eq!(placed[0].checkpoint_name, "publish toolPin codex verify");
            assert!(h.interactive_legs().is_empty());
        }

        #[tokio::test]
        async fn a_merge_publishes_both_linux_targets_in_publisher_batches() {
            const ARM: &str = "aarch64-unknown-linux-gnu";
            let h = harness(
                fleet(),
                Box::new(|name: &str| match name {
                    "publish all plan" => (
                        0,
                        plan_output(&[(LINUX, true), (ARM, true), (MAC, true)], true),
                    ),
                    "publish x86_64-unknown-linux-gnu build" => publisher_output(true),
                    "publish aarch64-unknown-linux-gnu build" => {
                        let (exit, output) = publisher_output(true);
                        (exit, output.replace(LINUX, ARM))
                    }
                    "publish all combine" => (0, combined_output()),
                    _ => (0, result(json!({"leg": "verify"}))),
                }),
            )
            .await;
            let (_, legs) = h.run("merge", &[LINUX, ARM]).await;
            assert!(legs.iter().all(|row| row.target != MAC));
            let placed = h.placed();
            for target in [LINUX, ARM] {
                for leg in ["build", "publish", "verify"] {
                    assert_eq!(row(&legs, target, leg).state, "succeeded");
                }
                let batch = placed
                    .iter()
                    .find(|batch| batch.name == format!("publish {target} build"))
                    .unwrap();
                assert_eq!(batch.custody, Some(plan::custody_for(true)));
                assert!(batch
                    .command
                    .contains(&format!("publish-leg.ts publish --target {target}")));
                let builders = h
                    .actor
                    .builders(
                        "pub-1",
                        plan::target_spec(target).unwrap(),
                        batch.custody.unwrap(),
                    )
                    .await;
                assert_eq!(builders.eligible, ["cairn-publish"]);
                assert_eq!(row(&legs, target, "publish").assets.len(), 1);
            }
        }

        #[tokio::test]
        async fn a_runner_stop_leaves_its_publication_for_boot_to_requeue() {
            const ARM: &str = "aarch64-unknown-linux-gnu";
            let h = harness(
                fleet(),
                Box::new(|name: &str| match name {
                    "publish all plan" => (0, plan_output(&[(LINUX, true)], true)),
                    other => panic!("{other} must not be placed"),
                }),
            )
            .await;
            h.placer
                .stopped
                .lock()
                .unwrap()
                .push("publish all plan".into());
            let publication = h.claim("manual", &[LINUX], &[LINUX, ARM]).await;
            let summary = run_executor(&h.actor, &h.context, &publication, &"c".repeat(40))
                .await
                .unwrap();
            assert_eq!(summary, "plan failed: cancelled: RunnerStopping");
            finish(&h.actor, &publication, &summary).await.unwrap();
            let interrupted = ledger::interrupted(&h.db).await.unwrap();
            assert_eq!(interrupted.len(), 1, "left running for boot");
            let request = requeue_request(&interrupted[0]);
            assert_eq!(
                (request.kind.as_deref(), request.commit.as_deref()),
                (Some("executor"), None),
                "re-queued at the default branch's tip"
            );
            let mut again = new_publication("p", &request, "d".repeat(40), vec![LINUX.into()]);
            again.id = "pub-2".into();
            let requeued = ledger::requeue_interrupted(&h.db, "pub-1", again, now_ms())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(requeued.publication.force_targets, [LINUX, ARM]);
            assert_eq!(requeued.publication.trigger, "manual");
            let cut = ledger::get(&h.db, "pub-1").await.unwrap().unwrap();
            assert_eq!(
                cut.summary.as_deref(),
                Some("runner restarted mid-leg; re-queued as pub-2")
            );

            let h = harness(
                fleet(),
                Box::new(|name: &str| match name {
                    "publish all plan" => (0, plan_output(&[(LINUX, false)], true)),
                    other => panic!("{other} must not be placed"),
                }),
            )
            .await;
            let publication = h.claim("manual", &[LINUX], &[LINUX]).await;
            let summary = run_executor(&h.actor, &h.context, &publication, &"c".repeat(40))
                .await
                .unwrap();
            finish(&h.actor, &publication, &summary).await.unwrap();
            assert!(ledger::interrupted(&h.db).await.unwrap().is_empty());
            let row = ledger::get(&h.db, "pub-1").await.unwrap().unwrap();
            assert_eq!(row.state, "settled", "{summary}");
        }

        #[tokio::test]
        async fn a_publish_without_a_manifest_digest_defers_its_verify() {
            let h = harness(
                fleet(),
                Box::new(|name: &str| match name {
                    "publish all plan" => (0, plan_output(&[(LINUX, true)], true)),
                    "publish x86_64-unknown-linux-gnu build" => {
                        let (exit, output) = publisher_output(true);
                        (exit, output.replace(MANIFEST_SHA, ""))
                    }
                    "publish all combine" => (0, combined_output()),
                    "publish all verify" => (0, result(json!({"leg": "verify"}))),
                    other => panic!("{other} must not be placed"),
                }),
            )
            .await;
            let (_, legs) = h.run("manual", &[LINUX]).await;
            assert_eq!(row(&legs, LINUX, "publish").state, "succeeded");
            let verify = row(&legs, LINUX, "verify");
            assert_eq!(
                (verify.state.as_str(), verify.reason.as_deref()),
                ("deferred", Some(PUBLISH_RECORDED_NO_DIGEST))
            );
        }

        #[tokio::test]
        async fn a_failed_publish_defers_its_verify() {
            let h = harness(
                fleet(),
                Box::new(|name: &str| match name {
                    "publish all plan" => (0, plan_output(&[(LINUX, true)], true)),
                    _ => publisher_output(false),
                }),
            )
            .await;
            let (_, legs) = h.run("manual", &[LINUX]).await;
            assert_eq!(row(&legs, LINUX, "build").state, "succeeded");
            let publish = row(&legs, LINUX, "publish");
            assert_eq!(publish.state, "failed");
            assert!(publish
                .reason
                .as_deref()
                .unwrap()
                .contains("upload refused: 403"));
            assert!(publish.artifact_location.is_none());
            let verify = row(&legs, LINUX, "verify");
            assert_eq!(
                (verify.state.as_str(), verify.reason.as_deref()),
                ("deferred", Some(PUBLISH_DID_NOT_SUCCEED))
            );
            assert!(legs.iter().all(|row| row.leg != "combine"));
            assert_eq!(h.placed().len(), 2, "plan and the publisher batch only");
        }

        #[tokio::test]
        async fn without_a_publisher_live_rows_defer_with_nothing_queued() {
            use crate::fleet::MachineRole;
            const ARM: &str = "aarch64-unknown-linux-gnu";
            let h = harness(
                vec![
                    machine("fedora", "linux", MachineRole::General),
                    machine("mac", "macos", MachineRole::General),
                ],
                Box::new(|name: &str| match name {
                    "publish all plan" => (
                        0,
                        plan_output(&[(LINUX, true), (ARM, true), (MAC, true)], false),
                    ),
                    other => panic!("{other} must not be placed"),
                }),
            )
            .await;
            let (_, legs) = h.run("merge", &[LINUX, ARM]).await;
            assert!(
                legs.iter().all(|row| row.target != MAC),
                "a merge lays out no shadow rows"
            );
            assert!(legs.iter().all(PublicationLeg::is_terminal), "{legs:#?}");
            for target in [LINUX, ARM] {
                for leg in ["build", "publish"] {
                    let row = row(&legs, target, leg);
                    assert_eq!(row.state, "deferred", "{target} {leg}");
                    row.reason.as_deref().unwrap();
                }
                assert_eq!(row(&legs, target, "verify").state, "deferred");
            }
            assert_eq!(row(&legs, "all", "combine").state, "deferred");
            assert_eq!(row(&legs, "all", "verify").state, "deferred");
            assert_eq!(h.placed().len(), 1, "only the plan was placed");
        }

        #[tokio::test]
        async fn a_stale_combined_manifest_is_combined_with_no_target_to_publish() {
            let h = harness(
                fleet(),
                Box::new(|name: &str| match name {
                    "publish all plan" => (0, plan_output(&[(LINUX, false)], false)),
                    "publish all combine" => (0, combined_output()),
                    _ => (0, result(json!({"leg": "verify"}))),
                }),
            )
            .await;
            let (_, legs) = h.run("heartbeat", &[LINUX]).await;
            let mut got = states(&legs);
            got.sort();
            assert_eq!(
                got.iter()
                    .map(|(t, l, _, s)| format!("{t} {l} {s}"))
                    .collect::<Vec<_>>(),
                [
                    "all combine succeeded",
                    "all plan succeeded",
                    "all verify succeeded"
                ]
            );
        }

        #[tokio::test]
        async fn a_heartbeat_records_a_deferred_combine_with_no_target_to_publish() {
            let reason = "publication in flight: per-target manifests disagree";
            let h = harness(
                fleet(),
                Box::new(move |name: &str| match name {
                    "publish all plan" => (0, plan_output(&[(LINUX, false)], false)),
                    "publish all combine" => (
                        plan::EXIT_DEFERRED,
                        result(json!({"leg": "combine", "target": "all", "deferred": reason})),
                    ),
                    other => panic!("{other} must not be placed"),
                }),
            )
            .await;
            let (_, legs) = h.run("heartbeat", &[LINUX]).await;
            assert_eq!(legs.len(), 3, "{legs:#?}");
            assert_eq!(row(&legs, "all", "plan").state, "succeeded");
            let combine = row(&legs, "all", "combine");
            assert_eq!(combine.state, "deferred");
            assert_eq!(combine.reason.as_deref(), Some(reason));
            let verify = row(&legs, "all", "verify");
            assert_eq!(verify.state, "deferred");
            assert_eq!(h.placed().len(), 2, "only plan and combine are placed");
        }

        #[tokio::test]
        async fn with_no_live_targets_the_publication_is_phase_a_shadow() {
            let h = harness(
                fleet(),
                Box::new(|name: &str| match name {
                    "publish all plan" => (0, plan_output(&[(LINUX, true)], false)),
                    _ => (0, result(json!({"leg": "manifest"}))),
                }),
            )
            .await;
            let (_, legs) = h.run("manual", &[]).await;
            assert!(legs
                .iter()
                .all(|row| row.mode == "shadow" && row.leg != "publish" && row.leg != "combine"));
        }

        mod desktop_release {
            use super::*;
            use crate::messages::queued::DeliveryUrgency;
            use cairn_common::executor_protocol::PublicationKind;
            use cairn_core_base::jj::ReleaseTag;
            use std::sync::atomic::AtomicUsize;

            const WIN: &str = desktop::WINDOWS;

            struct FakeEffects {
                tag: Result<ReleaseTag, String>,
                tags: AtomicUsize,
                notes: Mutex<Vec<(String, DeliveryUrgency)>>,
            }

            impl FakeEffects {
                fn tagging(tag: Result<ReleaseTag, String>) -> Self {
                    Self {
                        tag,
                        tags: AtomicUsize::new(0),
                        notes: Mutex::new(Vec::new()),
                    }
                }

                fn notes(&self) -> Vec<(String, DeliveryUrgency)> {
                    self.notes.lock().unwrap().clone()
                }
            }

            impl desktop::ReleaseEffects for FakeEffects {
                fn tag(
                    &self,
                    _tag: String,
                    _commit: String,
                    _for_mirror: bool,
                ) -> futures_util::future::BoxFuture<'_, Result<(ReleaseTag, Vec<u8>), String>>
                {
                    self.tags.fetch_add(1, Ordering::SeqCst);
                    let tag = self.tag.clone();
                    Box::pin(async move {
                        tag.map(|outcome| (outcome, b"annotated tag fixture\n".to_vec()))
                    })
                }

                fn notify(
                    &self,
                    content: String,
                    urgency: DeliveryUrgency,
                    key: String,
                ) -> futures_util::future::BoxFuture<'_, ()> {
                    assert!(key.starts_with("desktop-release:act-1:"), "{key}");
                    self.notes.lock().unwrap().push((content, urgency));
                    Box::pin(async {})
                }
            }

            fn release_fleet() -> Vec<KnownMachinePlatform> {
                use crate::fleet::MachineRole;
                let publisher = |name: &str, os: &str| {
                    let mut machine = machine(name, os, MachineRole::PublishOnly);
                    machine.publish_kinds = vec![PublicationKind::DesktopRelease];
                    machine
                };
                vec![
                    publisher("cairn-release", "linux"),
                    publisher("cairn-release-mac", "macos"),
                    machine("cairn-publish", "linux", MachineRole::PublishOnly),
                ]
            }

            fn assets(name: &str) -> Value {
                json!([{"name": name, "sha256": "d".repeat(64), "size": 7}])
            }

            fn ok(leg: &str, target: &str, with: Option<Value>) -> String {
                let mut document = json!({"leg": leg, "target": target});
                if let Some(assets) = with {
                    document["assets"] = assets;
                }
                result(document)
            }

            fn releasing(probes: Arc<AtomicUsize>) -> Script {
                Box::new(move |name: &str| match name {
                    "publish all plan" => (
                        0,
                        format!(
                            "{}{}\n",
                            plan::PLAN_RESULT_MARKER,
                            json!({"version": "1.2.3"})
                        ),
                    ),
                    "publish aarch64-apple-darwin build" => (
                        0,
                        [
                            ok("build", MAC, None),
                            ok("sign", MAC, None),
                            ok("publish", MAC, Some(assets("cairn_1.2.3_aarch64.dmg"))),
                        ]
                        .concat(),
                    ),
                    "publish x86_64-unknown-linux-gnu build" => (
                        0,
                        [
                            ok("build", LINUX, None),
                            ok("publish", LINUX, Some(assets("cairn_1.2.3_amd64.deb"))),
                        ]
                        .concat(),
                    ),
                    "publish x86_64-pc-windows-msvc build" => {
                        if probes.fetch_add(1, Ordering::SeqCst) == 0 {
                            (
                                plan::EXIT_DEFERRED,
                                result(
                                    json!({"leg": "build", "target": WIN, "deferred": "waiting for cairn_1.2.3_x64_en-US.msi"}),
                                ),
                            )
                        } else {
                            (
                                0,
                                ok("build", WIN, Some(assets("cairn_1.2.3_x64_en-US.msi"))),
                            )
                        }
                    }
                    "publish all mirror" => (0, ok("mirror", "all", None)),
                    other => match other.split(' ').collect::<Vec<_>>()[..] {
                        ["publish", pass, "combine"] => (
                            0,
                            [
                                ok("combine", pass, Some(assets("latest.json"))),
                                ok("publish", pass, None),
                            ]
                            .concat(),
                        ),
                        ["publish", pass, "verify"] => (0, ok("verify", pass, None)),
                        _ => panic!("unexpected leg {other}"),
                    },
                })
            }

            fn measured_at(at: u64) -> (Fleet, Arc<AtomicU64>) {
                let fleet: Fleet = Arc::new(Mutex::new(release_fleet()));
                for publisher in ["cairn-release", "cairn-release-mac"] {
                    measure(&fleet, publisher, PublishIsolationVerdict::Pass, at);
                }
                (fleet, Arc::new(AtomicU64::new(at)))
            }

            fn after_the_first_windows_probe(
                probes: Arc<AtomicUsize>,
                change: impl Fn() + Send + Sync + 'static,
            ) -> Script {
                let releasing = releasing(probes);
                let seen = AtomicUsize::new(0);
                Box::new(move |name: &str| {
                    let answer = releasing(name);
                    if name == "publish x86_64-pc-windows-msvc build"
                        && seen.fetch_add(1, Ordering::SeqCst) == 0
                    {
                        change();
                    }
                    answer
                })
            }

            #[tokio::test]
            async fn a_publisher_that_keeps_measuring_stays_eligible_past_its_first_measurements_horizon(
            ) {
                let t0 = now_unix_ms();
                let (fleet, clock) = measured_at(t0);
                let probes = Arc::new(AtomicUsize::new(0));
                let (changes, ticks) = (fleet.clone(), clock.clone());
                let script = after_the_first_windows_probe(probes.clone(), move || {
                    ticks.store(t0 + 100 * MINUTE_MS, Ordering::SeqCst);
                    for publisher in ["cairn-release", "cairn-release-mac"] {
                        measure(
                            &changes,
                            publisher,
                            PublishIsolationVerdict::Pass,
                            t0 + 95 * MINUTE_MS,
                        );
                    }
                });
                let h = harness_with(fleet, clock, script).await;
                let publication = claim(&h, "rel-1", "live").await;
                let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
                let (summary, legs) =
                    release(&h, &publication, &effects, Duration::from_secs(60)).await;
                assert!(summary.contains("succeeded"), "{summary}");
                assert_eq!(row(&legs, WIN, "build").state, "succeeded");
                assert_eq!(probes.load(Ordering::SeqCst), 2);
                let names = names(&h);
                for leg in ["mirror", "combine", "verify"] {
                    assert!(
                        names.contains(&format!("publish all {leg}")),
                        "{leg}: {names:?}"
                    );
                }
            }

            #[tokio::test]
            async fn a_publisher_that_stops_measuring_mid_release_is_refused_on_the_next_poll() {
                let t0 = now_unix_ms();
                let (fleet, clock) = measured_at(t0);
                let probes = Arc::new(AtomicUsize::new(0));
                let ticks = clock.clone();
                let script = after_the_first_windows_probe(probes.clone(), move || {
                    ticks.store(t0 + 91 * MINUTE_MS, Ordering::SeqCst);
                });
                let h = harness_with(fleet, clock, script).await;
                assert_refused_on_the_next_poll(&h, &probes, "stale").await;
            }

            #[tokio::test]
            async fn a_publisher_whose_isolation_fails_mid_release_is_refused_on_the_next_poll() {
                let t0 = now_unix_ms();
                let (fleet, clock) = measured_at(t0);
                let probes = Arc::new(AtomicUsize::new(0));
                let changes = fleet.clone();
                let script = after_the_first_windows_probe(probes.clone(), move || {
                    measure(
                        &changes,
                        "cairn-release",
                        PublishIsolationVerdict::Fail {
                            reason: "the runner's credentials are readable".into(),
                        },
                        t0,
                    );
                });
                let h = harness_with(fleet, clock, script).await;
                assert_refused_on_the_next_poll(&h, &probes, "isolation FAIL").await;
            }

            async fn assert_refused_on_the_next_poll(h: &Harness, probes: &AtomicUsize, why: &str) {
                let publication = claim(h, "rel-1", "live").await;
                let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
                let (summary, legs) =
                    release(h, &publication, &effects, Duration::from_secs(60)).await;
                assert!(
                    summary.contains("Windows") && summary.contains("did not publish"),
                    "{summary}"
                );
                let windows = row(&legs, WIN, "build");
                assert_eq!(windows.state, "deferred");
                let reason = windows.reason.as_deref().unwrap();
                assert!(
                    reason.contains("cairn-release") && reason.contains(why),
                    "{reason}"
                );
                assert_eq!(probes.load(Ordering::SeqCst), 1);
                assert!(!legs_named(h, "combine").contains(&"all".to_string()));
                assert_eq!(row(&legs, "all", "verify").state, "deferred");
            }

            async fn claim(h: &Harness, id: &str, mode: &str) -> Publication {
                claim_on(h, id, mode, "stable", "1.2.3").await
            }

            async fn claim_on(
                h: &Harness,
                id: &str,
                mode: &str,
                channel: &str,
                version: &str,
            ) -> Publication {
                ledger::start(
                    &h.db,
                    NewPublication {
                        id: id.into(),
                        project_id: "p".into(),
                        kind: DESKTOP_RELEASE.into(),
                        commit: Some("c".repeat(40)),
                        trigger: "accepted".into(),
                        requested_by: Some("operator".into()),
                        force_targets: Vec::new(),
                        tool: None,
                        mode: mode.into(),
                        live_targets: Vec::new(),
                        created_at: now_ms(),
                        act_id: Some("act-1".into()),
                        version: Some(version.into()),
                        start_key: Some(format!("chain:{id}:1")),
                        channel: channel.into(),
                    },
                    "",
                )
                .await
                .unwrap();
                ledger::claim_next(&h.db, "p", DESKTOP_RELEASE)
                    .await
                    .unwrap()
                    .unwrap()
            }

            async fn release(
                h: &Harness,
                publication: &Publication,
                effects: &FakeEffects,
                windows_bound: Duration,
            ) -> (String, Vec<PublicationLeg>) {
                let commit = "c".repeat(40);
                let summary = desktop::Release {
                    actor: &h.actor,
                    context: &h.context,
                    publication,
                    commit: &commit,
                    effects,
                    windows_poll: Duration::ZERO,
                    windows_bound,
                }
                .run()
                .await
                .unwrap();
                (summary, ledger::legs(&h.db, &publication.id).await.unwrap())
            }

            fn hold(h: &Harness, leg: &str, until: &str) {
                h.placer
                    .held
                    .lock()
                    .unwrap()
                    .insert(format!("publish {leg}"), format!("publish {until}"));
            }

            fn legs_named(h: &Harness, leg: &str) -> Vec<String> {
                names(h)
                    .iter()
                    .filter_map(|name| name.strip_prefix("publish ")?.strip_suffix(leg))
                    .map(|pass| pass.trim_end().to_string())
                    .collect()
            }

            fn queued_notes(effects: &FakeEffects) -> Vec<String> {
                effects
                    .notes()
                    .into_iter()
                    .filter(|(_, urgency)| *urgency == DeliveryUrgency::Queue)
                    .map(|(content, _)| content)
                    .collect()
            }

            fn names(h: &Harness) -> Vec<String> {
                h.placed().into_iter().map(|placed| placed.name).collect()
            }

            fn booting_fleet(publishers: &[&str]) -> Fleet {
                let machines = release_fleet()
                    .into_iter()
                    .map(|machine| {
                        if publishers.contains(&machine.name.as_str()) {
                            unattached(machine)
                        } else {
                            machine
                        }
                    })
                    .collect();
                Arc::new(Mutex::new(machines))
            }

            #[tokio::test]
            async fn a_release_claimed_before_its_publishers_attach_waits_for_them_and_runs() {
                let t0 = now_unix_ms();
                let clock = Arc::new(AtomicU64::new(t0));
                let probes = Arc::new(AtomicUsize::new(0));
                let h = harness_with(
                    booting_fleet(&["cairn-release", "cairn-release-mac"]),
                    clock.clone(),
                    releasing(probes),
                )
                .await;
                h.settle.then(|machines, now| {
                    for publisher in ["cairn-release", "cairn-release-mac"] {
                        let pending = PublishIsolationVerdict::Unmeasured {
                            reason: "probe pending".into(),
                        };
                        attach(machines, publisher, pending, now);
                    }
                });
                h.settle.then(|machines, now| {
                    for publisher in ["cairn-release", "cairn-release-mac"] {
                        attach(machines, publisher, PublishIsolationVerdict::Pass, now);
                    }
                });
                let publication = claim(&h, "rel-1", "live").await;
                let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
                let (summary, legs) =
                    release(&h, &publication, &effects, Duration::from_secs(60)).await;
                assert!(summary.contains("succeeded"), "{summary}");
                assert!(
                    legs.iter().all(|row| row.state == "succeeded"),
                    "{:#?}",
                    states(&legs)
                );
                assert_eq!(names(&h)[0], "publish all plan");
                assert_eq!(h.settle.asked().len(), 2);
                assert!(clock.load(Ordering::SeqCst) - t0 < PUBLISHER_SETTLE.as_millis() as u64);
            }

            #[tokio::test]
            async fn a_publisher_that_measures_fail_defers_the_plan_without_waiting_out_the_bound()
            {
                let h = harness_with(
                    booting_fleet(&["cairn-release", "cairn-release-mac"]),
                    Arc::new(AtomicU64::new(now_unix_ms())),
                    releasing(Arc::new(AtomicUsize::new(0))),
                )
                .await;
                h.settle.then(|machines, now| {
                    let fail = PublishIsolationVerdict::Fail {
                        reason: "the runner's credentials are readable".into(),
                    };
                    attach(machines, "cairn-release", fail, now);
                    attach(
                        machines,
                        "cairn-release-mac",
                        PublishIsolationVerdict::Pass,
                        now,
                    );
                });
                let publication = claim(&h, "rel-1", "live").await;
                let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
                let (summary, legs) =
                    release(&h, &publication, &effects, Duration::from_secs(60)).await;
                assert!(!summary.contains("succeeded"), "{summary}");
                let plan = row(&legs, "all", "plan");
                assert_eq!(plan.state, "deferred");
                let reason = plan.reason.as_deref().unwrap();
                assert!(
                    reason.contains("cairn-release") && reason.contains("isolation FAIL"),
                    "{reason}"
                );
                assert!(names(&h).is_empty(), "{:?}", names(&h));
                assert_eq!(h.settle.asked().len(), 1);
            }

            #[tokio::test]
            async fn a_publisher_that_never_attaches_defers_the_plan_at_the_bound() {
                let h = harness_with(
                    booting_fleet(&["cairn-release"]),
                    Arc::new(AtomicU64::new(now_unix_ms())),
                    releasing(Arc::new(AtomicUsize::new(0))),
                )
                .await;
                let publication = claim(&h, "rel-1", "live").await;
                let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
                let (_, legs) = release(&h, &publication, &effects, Duration::from_secs(60)).await;
                let plan = row(&legs, "all", "plan");
                assert_eq!(plan.state, "deferred");
                let reason = plan.reason.as_deref().unwrap();
                assert!(
                    reason.contains("cairn-release")
                        && reason
                            .contains("isolation unmeasured: executor not started as a publisher"),
                    "{reason}"
                );
                assert!(names(&h).is_empty(), "{:?}", names(&h));
                assert_eq!(h.settle.asked(), [PUBLISHER_SETTLE]);
            }

            #[tokio::test]
            async fn a_wall_clock_stepped_back_mid_wait_does_not_extend_it() {
                let t0 = now_unix_ms();
                let clock = Arc::new(AtomicU64::new(t0));
                let h = harness_with(
                    booting_fleet(&["cairn-release"]),
                    clock.clone(),
                    releasing(Arc::new(AtomicUsize::new(0))),
                )
                .await;
                let ticks = clock.clone();
                h.settle.then(move |_, _| {
                    ticks.store(t0 - 60 * MINUTE_MS, Ordering::SeqCst);
                });
                let publication = claim(&h, "rel-1", "live").await;
                let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
                let (_, legs) = release(&h, &publication, &effects, Duration::from_secs(60)).await;
                assert_eq!(row(&legs, "all", "plan").state, "deferred");
                assert_eq!(
                    h.settle.asked(),
                    [PUBLISHER_SETTLE, PUBLISHER_SETTLE - Duration::from_secs(5)]
                );
            }

            #[tokio::test]
            async fn a_release_whose_publishers_are_measured_does_not_wait() {
                let h = harness(release_fleet(), releasing(Arc::new(AtomicUsize::new(0)))).await;
                h.settle.forbid();
                let publication = claim(&h, "rel-1", "live").await;
                let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
                let (summary, _) =
                    release(&h, &publication, &effects, Duration::from_secs(60)).await;
                assert!(summary.contains("succeeded"), "{summary}");
            }

            #[tokio::test]
            async fn a_release_publishes_each_platform_as_it_finishes_and_ends_complete() {
                let probes = Arc::new(AtomicUsize::new(0));
                let h = harness(release_fleet(), releasing(probes.clone())).await;
                hold(&h, &format!("{MAC} build"), "linux verify");
                hold(&h, &format!("{WIN} build"), "macos-linux verify");
                let publication = claim(&h, "rel-1", "live").await;
                let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
                let (summary, legs) =
                    release(&h, &publication, &effects, Duration::from_secs(60)).await;
                assert!(summary.contains("succeeded"), "{summary}");
                assert!(
                    legs.iter()
                        .all(|row| row.state == "succeeded" && row.mode == "live"),
                    "{:#?}",
                    states(&legs)
                );
                let order: Vec<(String, String)> = legs
                    .iter()
                    .map(|row| (row.target.clone(), row.leg.clone()))
                    .collect();
                let expected: Vec<(String, String)> = [
                    ("all", "plan"),
                    ("all", "tag"),
                    (MAC, "build"),
                    (MAC, "sign"),
                    (MAC, "publish"),
                    (LINUX, "build"),
                    (LINUX, "publish"),
                    (WIN, "build"),
                    ("all", "mirror"),
                    ("linux", "combine"),
                    ("linux", "publish"),
                    ("linux", "verify"),
                    ("macos-linux", "combine"),
                    ("macos-linux", "publish"),
                    ("macos-linux", "verify"),
                    ("all", "combine"),
                    ("all", "publish"),
                    ("all", "verify"),
                ]
                .into_iter()
                .map(|(target, leg)| (target.to_string(), leg.to_string()))
                .collect();
                assert_eq!(order, expected);
                assert_eq!(
                    row(&legs, WIN, "build").log_ref.as_deref(),
                    Some("cairn://p/cairn/publish/rel-1/x86_64-pc-windows-msvc/build/log")
                );
                assert_eq!(
                    row(&legs, MAC, "publish").assets[0].name,
                    "cairn_1.2.3_aarch64.dmg"
                );
                assert_eq!(probes.load(Ordering::SeqCst), 2);
                assert_eq!(effects.tags.load(Ordering::SeqCst), 1);
                let placed = h.placed();
                assert!(placed.iter().all(|placed| placed.custody
                    == Some(PublicationCustody {
                        publisher_required: true,
                        kind: PublicationKind::DesktopRelease,
                    })));
                let names = names(&h);
                let at = |name: &str| names.iter().position(|placed| placed == name).unwrap();
                let windows: Vec<_> = placed
                    .iter()
                    .filter(|leg| leg.name == "publish x86_64-pc-windows-msvc build")
                    .collect();
                assert_eq!(windows.len(), 2);
                for poll in windows {
                    assert!(poll
                        .command
                        .contains("desktop-release-leg.ts windows-status "));
                    assert_eq!(
                        poll.checkpoint_name,
                        "publish desktopRelease x86_64-pc-windows-msvc build"
                    );
                }
                assert_eq!(
                    placed[at("publish x86_64-unknown-linux-gnu build")].checkpoint_name,
                    "publish desktopRelease x86_64-unknown-linux-gnu build"
                );
                assert_eq!(
                    placed[at("publish aarch64-apple-darwin build")].checkpoint_name,
                    "publish desktopRelease aarch64-apple-darwin build"
                );
                assert_eq!(names[0], "publish all plan");
                assert_eq!(legs_named(&h, "combine"), ["linux", "macos-linux", "all"]);
                assert_eq!(legs_named(&h, "verify"), ["linux", "macos-linux", "all"]);
                assert_eq!(legs_named(&h, "mirror"), ["all"]);
                assert!(at("publish linux combine") > at("publish all mirror"));
                for leg in placed
                    .iter()
                    .filter(|leg| leg.name.ends_with("combine") || leg.name.ends_with("verify"))
                {
                    let pass = leg.name.split(' ').nth(1).unwrap();
                    let asked = leg.command.split_once(" --pass ").map(|(_, asked)| asked);
                    assert_eq!(asked.unwrap_or("all"), pass, "{}", leg.command);
                }
                assert_eq!(names.last().unwrap(), "publish all verify");
                let mirror = &placed[at("publish all mirror")];
                let mirror_env = "CAIRN_RELEASE_TAG_B64";
                assert_eq!(
                    mirror
                        .env
                        .iter()
                        .find(|(key, _)| key == mirror_env)
                        .unwrap()
                        .1,
                    "YW5ub3RhdGVkIHRhZyBmaXh0dXJlCg==",
                );
                assert!(placed
                    .iter()
                    .filter(|leg| leg.name != mirror.name)
                    .all(|leg| leg.env.iter().all(|(key, _)| key != mirror_env)));
                let (prefix, script) = mirror
                    .command
                    .split_once("\nbun scripts/desktop-release-leg.ts mirror ")
                    .unwrap();
                assert!(prefix.contains("git update-ref 'refs/tags/v1.2.3'"));
                assert!(script.contains(&format!("--commit {}", "c".repeat(40))));
                let combine = placed
                    .iter()
                    .find(|placed| placed.name == "publish all combine")
                    .unwrap();
                let expect: Value = serde_json::from_str(
                    &combine
                        .env
                        .iter()
                        .find(|(key, _)| key == "CAIRN_DESKTOP_EXPECT")
                        .unwrap()
                        .1,
                )
                .unwrap();
                for target in desktop::DESKTOP_TARGETS {
                    assert_eq!(expect[target].as_array().unwrap().len(), 1, "{expect}");
                }
                let expected_by = |pass: &str| -> Vec<String> {
                    let name = format!("publish {pass} combine");
                    let combine = placed.iter().find(|leg| leg.name == name).unwrap();
                    let expect: BTreeMap<String, Value> =
                        serde_json::from_str(&combine.env[0].1).unwrap();
                    expect.into_keys().collect()
                };
                assert_eq!(expected_by("linux"), [LINUX]);
                assert_eq!(expected_by("macos-linux"), [MAC, LINUX]);
                let notes = effects.notes();
                assert_eq!(notes.len(), 2, "{notes:?}");
                assert!(notes
                    .iter()
                    .all(|(_, urgency)| *urgency == DeliveryUrgency::Passive));
                assert!(notes[0].0.contains("Linux live and verified"), "{notes:?}");
                assert!(notes[0].0.contains("Windows building"), "{notes:?}");
                assert!(notes[1].0.contains("Cairn 1.2.3 is published"));
                let progress = ledger::get(&h.db, "rel-1").await.unwrap().unwrap().summary;
                assert!(progress.unwrap().starts_with(
                    "Cairn 1.2.3 so far: macOS live and verified; Linux live and verified; Windows"
                ));
            }

            #[tokio::test]
            async fn targets_that_finish_during_a_pass_wait_for_the_next_one() {
                let h = harness(release_fleet(), releasing(Arc::new(AtomicUsize::new(1)))).await;
                hold(&h, &format!("{MAC} build"), "linux combine");
                hold(&h, &format!("{WIN} build"), "linux combine");
                let publication = claim(&h, "rel-1", "live").await;
                let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
                let (summary, _) =
                    release(&h, &publication, &effects, Duration::from_secs(60)).await;
                assert!(summary.contains("succeeded"), "{summary}");
                let names = names(&h);
                let mut open = 0;
                for name in &names {
                    open += i32::from(name.ends_with("combine"));
                    assert!(open <= 1, "two passes at once: {names:?}");
                    open -= i32::from(name.ends_with("verify"));
                }
                assert_eq!(legs_named(&h, "combine").last().unwrap(), "all");
            }

            #[tokio::test]
            async fn a_failed_windows_job_leaves_a_release_reported_as_partial() {
                let releasing = releasing(Arc::new(AtomicUsize::new(0)));
                let h = harness(
                    release_fleet(),
                    Box::new(move |name: &str| match name {
                        "publish x86_64-pc-windows-msvc build" => (
                            1,
                            result(json!({"leg": "build", "target": WIN, "error": "the Windows GitHub job failed: run 7"})),
                        ),
                        other => releasing(other),
                    }),
                )
                .await;
                hold(&h, &format!("{WIN} build"), "macos-linux verify");
                hold(&h, &format!("{MAC} build"), "linux verify");
                let publication = claim(&h, "rel-1", "live").await;
                let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
                let (summary, legs) =
                    release(&h, &publication, &effects, Duration::from_secs(60)).await;
                assert_eq!(
                    summary,
                    "Cairn 1.2.3 partially released: macOS live and verified; Linux live and verified; Windows not released: exit 1: the Windows GitHub job failed: run 7 (Windows did not publish)"
                );
                for leg in ["combine", "publish", "verify"] {
                    assert_eq!(row(&legs, "all", leg).state, "deferred", "{leg}");
                }
                assert_eq!(
                    ledger::version_release_state(&h.db, "p", "1.2.3")
                        .await
                        .unwrap(),
                    (false, true)
                );
                let notes = queued_notes(&effects);
                assert_eq!(notes.len(), 1, "{notes:?}");
                assert!(
                    notes[0].contains("rerun the Windows GitHub job"),
                    "{notes:?}"
                );
            }

            #[tokio::test]
            async fn a_partial_release_resumes_with_only_its_missing_platform() {
                let releasing = releasing(Arc::new(AtomicUsize::new(1)));
                let h = harness(
                    release_fleet(),
                    Box::new(move |name: &str| match name {
                        "publish all plan" => (
                            0,
                            format!(
                                "{}{}\n",
                                plan::PLAN_RESULT_MARKER,
                                json!({"version": "1.2.3", "published": true, "releaseUrl": "https://example.test/v1.2.3", "targets": [
                                    {"target": MAC, "published": {"live": true, "assets": assets("cairn_1.2.3_aarch64.dmg")}},
                                    {"target": LINUX, "published": {"live": true, "assets": assets("cairn_1.2.3_amd64.deb")}},
                                    {"target": WIN},
                                ]})
                            ),
                        ),
                        other => releasing(other),
                    }),
                )
                .await;
                let publication = claim(&h, "rel-1", "live").await;
                let effects = FakeEffects::tagging(Ok(ReleaseTag::AlreadyThere));
                let (summary, legs) =
                    release(&h, &publication, &effects, Duration::from_secs(60)).await;
                assert!(summary.contains("succeeded"), "{summary}");
                assert_eq!(legs_named(&h, "build"), [WIN]);
                assert_eq!(legs_named(&h, "verify"), ["macos-linux", "all"]);
                assert_eq!(legs_named(&h, "combine"), ["all"]);
                assert!(legs_named(&h, "mirror").is_empty());
                assert!(!legs.iter().any(|row| row.leg == "mirror"));
                assert_eq!(row(&legs, MAC, "publish").state, "succeeded");
                let combine = h
                    .placed()
                    .into_iter()
                    .find(|leg| leg.name == "publish all combine")
                    .unwrap();
                for target in desktop::DESKTOP_TARGETS {
                    assert!(combine.env[0].1.contains(target), "{:?}", combine.env);
                }
            }

            #[tokio::test]
            async fn a_failed_mirror_publishes_nothing_and_stops_waiting_for_windows() {
                let waiting = releasing(Arc::new(AtomicUsize::new(1)));
                let h = harness(
                    release_fleet(),
                    Box::new(move |name: &str| match name {
                        "publish all mirror" => (
                            1,
                            result(json!({"leg": "mirror", "target": "all", "error": "push refused"})),
                        ),
                        "publish x86_64-pc-windows-msvc build" => (
                            plan::EXIT_DEFERRED,
                            result(json!({"leg": "build", "target": WIN, "deferred": "waiting for the msi"})),
                        ),
                        other => waiting(other),
                    }),
                )
                .await;
                let publication = claim(&h, "rel-1", "live").await;
                let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
                let (summary, legs) =
                    release(&h, &publication, &effects, Duration::from_secs(600)).await;
                assert!(summary.contains("release stopped:"), "{summary}");
                assert!(summary.contains("mirror did not succeed"), "{summary}");
                assert!(legs_named(&h, "combine").is_empty());
                assert_eq!(row(&legs, MAC, "publish").state, "succeeded");
                assert!(row(&legs, WIN, "build")
                    .reason
                    .as_deref()
                    .unwrap()
                    .contains("the release stopped before Windows finished"));
                assert!(legs.iter().all(|row| row.state != "queued"), "{legs:?}");
            }

            #[tokio::test]
            async fn a_target_that_does_not_sign_never_holds_back_the_others() {
                let probes = Arc::new(AtomicUsize::new(0));
                let releasing = releasing(probes);
                let h = harness(
                    release_fleet(),
                    Box::new(move |name: &str| match name {
                        "publish aarch64-apple-darwin build" => (
                            1,
                            [
                                ok("build", MAC, None),
                                result(json!({"leg": "sign", "target": MAC, "error": "codesign: the leaf authority is not the signing identity"})),
                            ]
                            .concat(),
                        ),
                        other => releasing(other),
                    }),
                )
                .await;
                let publication = claim(&h, "rel-1", "live").await;
                let effects = FakeEffects::tagging(Ok(ReleaseTag::AlreadyThere));
                let (summary, legs) =
                    release(&h, &publication, &effects, Duration::from_secs(60)).await;
                assert!(
                    summary.starts_with(
                        "Cairn 1.2.3 partially released: macOS not released: codesign"
                    ),
                    "{summary}"
                );
                assert!(summary.ends_with("(macOS did not publish)"), "{summary}");
                assert_eq!(row(&legs, MAC, "build").state, "succeeded");
                assert_eq!(row(&legs, MAC, "sign").state, "failed");
                let publish = row(&legs, MAC, "publish");
                assert_eq!(publish.state, "deferred");
                assert!(publish
                    .reason
                    .as_deref()
                    .unwrap()
                    .contains("sign did not succeed"));
                assert_eq!(row(&legs, LINUX, "publish").state, "succeeded");
                for leg in ["combine", "publish", "verify"] {
                    let row = row(&legs, "all", leg);
                    assert_eq!(row.state, "deferred", "{leg}");
                    assert!(row
                        .reason
                        .as_deref()
                        .unwrap()
                        .contains("macOS did not publish"));
                }
                assert_eq!(legs_named(&h, "verify").last().unwrap(), "linux-windows");
                let notes = queued_notes(&effects);
                assert_eq!(notes.len(), 1, "{notes:?}");
                assert!(
                    notes[0].contains("aarch64-apple-darwin sign failed"),
                    "{}",
                    notes[0]
                );
                assert!(notes[0].contains("Log: cairn://"));
            }

            #[tokio::test]
            async fn a_retry_carries_the_targets_an_earlier_attempt_published() {
                let probes = Arc::new(AtomicUsize::new(1));
                let h = harness(release_fleet(), releasing(probes)).await;
                let earlier = claim(&h, "rel-0", "live").await;
                ledger::add_leg(&h.db, &earlier.id, MAC, "publish", 4, "live")
                    .await
                    .unwrap();
                let carried: Vec<LegAsset> =
                    serde_json::from_value(assets("cairn_1.2.3_aarch64.dmg")).unwrap();
                ledger::update_leg(
                    &h.db,
                    &earlier.id,
                    MAC,
                    "publish",
                    LegUpdate {
                        state: Some("succeeded".into()),
                        ended_at: Some(1),
                        assets: Some(carried.clone()),
                        ..LegUpdate::default()
                    },
                )
                .await
                .unwrap();
                ledger::settle(&h.db, &earlier.id, "a target did not publish", 2)
                    .await
                    .unwrap();
                let publication = claim(&h, "rel-1", "live").await;
                let effects = FakeEffects::tagging(Ok(ReleaseTag::AlreadyThere));
                let (summary, legs) =
                    release(&h, &publication, &effects, Duration::from_secs(60)).await;
                assert!(summary.contains("succeeded"), "{summary}");
                assert!(!names(&h).contains(&"publish aarch64-apple-darwin build".to_string()));
                assert!(!legs
                    .iter()
                    .any(|row| row.target == MAC && row.leg != "publish"));
                let publish = row(&legs, MAC, "publish");
                assert_eq!(
                    (publish.state.as_str(), &publish.assets),
                    ("succeeded", &carried)
                );
            }

            #[tokio::test]
            async fn a_tag_at_another_commit_stops_the_release() {
                let h = harness(release_fleet(), releasing(Arc::new(AtomicUsize::new(0)))).await;
                let publication = claim(&h, "rel-1", "live").await;
                let effects = FakeEffects::tagging(Err(
                    "origin's v1.2.3 names dddd, not cccc: a release tag never moves".into(),
                ));
                let (summary, legs) =
                    release(&h, &publication, &effects, Duration::from_secs(60)).await;
                assert!(
                    summary.contains("the release tag was not ready for mirroring"),
                    "{summary}"
                );
                assert_eq!(row(&legs, "all", "tag").state, "failed");
                assert_eq!(names(&h), ["publish all plan"]);
                assert!(legs
                    .iter()
                    .filter(|row| row.leg != "plan" && row.leg != "tag")
                    .all(|row| row.state == "deferred"));
                assert_eq!(effects.notes().len(), 1);
            }

            #[tokio::test]
            async fn windows_that_never_finishes_is_deferred_at_the_bound() {
                let probes = Arc::new(AtomicUsize::new(0));
                let releasing = releasing(Arc::new(AtomicUsize::new(0)));
                let counted = probes.clone();
                let h = harness(
                    release_fleet(),
                    Box::new(move |name: &str| {
                        if name == "publish x86_64-pc-windows-msvc build" {
                            counted.fetch_add(1, Ordering::SeqCst);
                        }
                        releasing(name)
                    }),
                )
                .await;
                let publication = claim(&h, "rel-1", "live").await;
                let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
                let (summary, legs) = release(&h, &publication, &effects, Duration::ZERO).await;
                assert_eq!(probes.load(Ordering::SeqCst), 1);
                assert!(summary.contains("Windows did not publish"), "{summary}");
                let windows = row(&legs, WIN, "build");
                assert_eq!(windows.state, "deferred");
                assert!(windows
                    .reason
                    .as_deref()
                    .unwrap()
                    .contains("did not finish within"));
            }

            #[tokio::test]
            async fn a_release_already_published_by_this_pipeline_resumes_at_verify() {
                let releasing = releasing(Arc::new(AtomicUsize::new(1)));
                let h = harness(
                    release_fleet(),
                    Box::new(move |name: &str| match name {
                        "publish all plan" => (
                            0,
                            format!(
                                "{}{}\n",
                                plan::PLAN_RESULT_MARKER,
                                json!({"version": "1.2.3", "published": true, "releaseUrl": "https://github.com/bleugreenlab/cairn/releases/tag/v1.2.3"})
                            ),
                        ),
                        other => releasing(other),
                    }),
                )
                .await;
                let publication = claim(&h, "rel-1", "live").await;
                let effects = FakeEffects::tagging(Ok(ReleaseTag::AlreadyThere));
                let (summary, legs) =
                    release(&h, &publication, &effects, Duration::from_secs(60)).await;
                assert!(summary.contains("succeeded"), "{summary}");
                let rows: Vec<(String, String, String)> = legs
                    .iter()
                    .map(|row| (row.target.clone(), row.leg.clone(), row.state.clone()))
                    .collect();
                let succeeded =
                    |leg: &str| ("all".to_string(), leg.to_string(), "succeeded".to_string());
                assert_eq!(
                    rows,
                    [succeeded("plan"), succeeded("tag"), succeeded("verify")]
                );
                assert_eq!(names(&h), ["publish all plan", "publish all verify"]);
                assert_eq!(effects.tags.load(Ordering::SeqCst), 1);
            }

            #[tokio::test]
            async fn a_verify_that_fails_after_the_publish_is_news() {
                let releasing = releasing(Arc::new(AtomicUsize::new(1)));
                let h = harness(
                    release_fleet(),
                    Box::new(move |name: &str| match name {
                        "publish all verify" => (
                            1,
                            result(json!({"leg": "verify", "target": "all", "error": "releases/latest is v1.2.2"})),
                        ),
                        other => releasing(other),
                    }),
                )
                .await;
                let publication = claim(&h, "rel-1", "live").await;
                let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
                let (summary, legs) =
                    release(&h, &publication, &effects, Duration::from_secs(60)).await;
                assert!(summary.contains("did not verify"), "{summary}");
                assert_eq!(row(&legs, "all", "publish").state, "succeeded");
                assert_eq!(row(&legs, "all", "verify").state, "failed");
                let notes = queued_notes(&effects);
                assert_eq!(notes.len(), 1, "{notes:?}");
                assert!(notes[0].contains("all verify failed"), "{}", notes[0]);
            }

            #[tokio::test]
            async fn accepted_desktop_releases_queue_and_never_replace_each_other() {
                let h = harness(release_fleet(), releasing(Arc::new(AtomicUsize::new(0)))).await;
                let running = claim(&h, "rel-a", "live").await;
                assert_eq!(running.state, "running");
                let accepted = |id: &str, mode: &str, key: &str| NewPublication {
                    id: id.into(),
                    project_id: "p".into(),
                    kind: DESKTOP_RELEASE.into(),
                    commit: Some("c".repeat(40)),
                    trigger: "accepted".into(),
                    requested_by: None,
                    force_targets: Vec::new(),
                    tool: None,
                    mode: mode.into(),
                    live_targets: Vec::new(),
                    created_at: now_ms(),
                    act_id: Some(format!("act-{key}")),
                    version: Some("1.2.4".into()),
                    start_key: Some(format!("action:{key}")),
                    channel: "stable".into(),
                };
                for (id, mode) in [
                    ("rel-b", "live"),
                    ("rel-c", "live"),
                    ("rel-shadow", "shadow"),
                ] {
                    let started =
                        ledger::start(&h.db, accepted(id, mode, id), "a newer accepted start")
                            .await
                            .unwrap();
                    assert_eq!(started.replaced, None, "{id}");
                }
                let all = ledger::list(&h.db, "p", None, 0).await.unwrap();
                let states: BTreeMap<&str, &str> = all
                    .iter()
                    .map(|row| (row.id.as_str(), row.state.as_str()))
                    .collect();
                assert_eq!(
                    states,
                    BTreeMap::from([
                        ("rel-a", "running"),
                        ("rel-b", "queued"),
                        ("rel-c", "queued"),
                        ("rel-shadow", "queued"),
                    ])
                );
                let replayed = ledger::start(&h.db, accepted("rel-b-again", "live", "rel-b"), "")
                    .await
                    .unwrap();
                assert_eq!(replayed.publication.id, "rel-b");
                assert_eq!(ledger::list(&h.db, "p", None, 0).await.unwrap().len(), 4);
            }

            #[tokio::test]
            async fn a_failed_rehearsal_is_news() {
                let releasing = releasing(Arc::new(AtomicUsize::new(0)));
                let h = harness(
                    release_fleet(),
                    Box::new(move |name: &str| match name {
                        "publish aarch64-apple-darwin build" => (
                            plan::EXIT_REFUSED,
                            result(json!({"leg": "build", "target": MAC, "refused": "APPLE_API_KEY_ID is not provisioned; nothing is built unsigned"})),
                        ),
                        other => releasing(other),
                    }),
                )
                .await;
                let publication = claim(&h, "rel-1", "shadow").await;
                let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
                let (summary, legs) =
                    release(&h, &publication, &effects, Duration::from_secs(60)).await;
                assert!(summary.contains("rehearsal stopped"), "{summary}");
                assert_eq!(row(&legs, MAC, "build").state, "refused");
                assert_eq!(row(&legs, MAC, "sign").state, "deferred");
                let notes = effects.notes();
                assert_eq!(notes.len(), 1, "{notes:?}");
                assert!(
                    notes[0]
                        .0
                        .contains("rehearsal: aarch64-apple-darwin build refused"),
                    "{}",
                    notes[0].0
                );
                assert_eq!(effects.tags.load(Ordering::SeqCst), 0);
            }

            #[tokio::test]
            async fn a_rehearsal_builds_and_signs_and_touches_nothing_public() {
                let h = harness(release_fleet(), releasing(Arc::new(AtomicUsize::new(0)))).await;
                let publication = claim(&h, "rel-1", "shadow").await;
                let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
                let (summary, legs) =
                    release(&h, &publication, &effects, Duration::from_secs(60)).await;
                assert!(summary.contains("rehearsal succeeded"), "{summary}");
                let mut got = states(&legs);
                got.sort();
                let shadow = |target: &str, leg: &str| {
                    (
                        target.into(),
                        leg.into(),
                        "shadow".into(),
                        "succeeded".into(),
                    )
                };
                let mut expected = vec![
                    shadow("all", "plan"),
                    shadow(MAC, "build"),
                    shadow(MAC, "sign"),
                    shadow(LINUX, "build"),
                ];
                expected.sort();
                assert_eq!(got, expected);
                assert!(h
                    .placed()
                    .iter()
                    .all(|placed| placed.command.ends_with(" --shadow")));
                assert_eq!(effects.tags.load(Ordering::SeqCst), 0);
                assert!(effects.notes().is_empty());
                assert!(h.interactive_legs().is_empty());
            }

            #[tokio::test]
            async fn a_live_release_places_every_leg_but_its_fleet_builds_as_interactive() {
                for (channel, version) in [("stable", "1.2.3"), ("dev", "1.2.4-dev.5")] {
                    let h =
                        harness(release_fleet(), releasing(Arc::new(AtomicUsize::new(0)))).await;
                    let publication = claim_on(&h, "rel-1", "live", channel, version).await;
                    let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
                    let (summary, _) =
                        release(&h, &publication, &effects, Duration::from_secs(60)).await;
                    assert!(summary.contains("succeeded"), "{summary}");
                    let light: Vec<String> = names(&h)
                        .into_iter()
                        .filter(|name| ![MAC, LINUX].contains(&name.split(' ').nth(1).unwrap()))
                        .collect();
                    assert!(light.contains(&"publish all verify".to_string()));
                    assert_eq!(h.interactive_legs(), light, "{channel}");
                    let build = h
                        .requests()
                        .into_iter()
                        .find(|request| request.item.name == "publish aarch64-apple-darwin build")
                        .unwrap();
                    assert_eq!(build.priority, CellPriority::ReviewCheck);
                    assert_eq!(
                        CellCommandClass::classify(&build.item.command),
                        CellCommandClass::Other,
                        "a classified build is fitted on memory even when interactive"
                    );
                }
            }

            mod admission {
                use super::*;
                use cairn_common::executor_protocol::{
                    fits, Allowance, AnnouncedRoom, CompileSlots, DeclineReason, DiskRoom,
                    HostPressureCondition, MemoryRoom, Need, RoomClosure, RoomScope, RoomShort,
                };

                const GIB: u64 = 1 << 30;

                fn cpu_braked_room() -> AnnouncedRoom {
                    AnnouncedRoom {
                        slots: CompileSlots::of(32),
                        compiling: 0,
                        test_cores: 0,
                        standing: Default::default(),
                        cores: Allowance {
                            limit: 32,
                            committed: 0,
                        },
                        memory: Some(MemoryRoom {
                            available_bytes: 80 * GIB,
                            owed_bytes: 0,
                            total_bytes: 125 * GIB,
                        }),
                        memory_budget: None,
                        disk: Some(DiskRoom {
                            free_bytes: 500 * GIB,
                            watermark_bytes: 2 * GIB,
                            reserved_bytes: 0,
                            inodes: None,
                        }),
                        disk_budget: None,
                        reclaimable_memory_bytes: 0,
                        alone: None,
                        cell_room: None,
                        provisioning: Vec::new(),
                        holds: Vec::new(),
                        closures: vec![RoomClosure {
                            scope: RoomScope::NonInteractive,
                            reason: DeclineReason::Pressure,
                            detail: None,
                            disk: None,
                            conditions: vec![HostPressureCondition::CpuUtilization {
                                utilization: 0.83,
                                entry_utilization: 0.90,
                                clear_utilization: 0.75,
                                state_since_unix_ms: 1_000,
                                measured_at_unix_ms: 2_000,
                                attribution: None,
                            }],
                        }],
                        transient_work: None,
                    }
                }

                fn need_of(planned: PlannedCheckRequest, room: &AnnouncedRoom) -> Need {
                    let batch = planned.into_batch(crate::fleet::MutationPolicy::PureVerdict);
                    let request = crate::execution::wire::build_check_batch_wire(
                        &batch,
                        "request".into(),
                        "attempt".into(),
                        batch.items[0].executor.clone(),
                        batch.items[0].verdict_platforms.clone(),
                        Vec::new(),
                    )
                    .request;
                    Need::of(
                        &request.resource_reservation,
                        request.command_class,
                        cairn_fleet::eligibility::admission_kind(&request),
                        request.priority == CellPriority::AgentInteractive,
                        cairn_fleet::eligibility::pipe_floor_work(&request),
                        true,
                        None,
                        room.slots,
                    )
                }

                async fn placed_by(mode: &str, leg: &str) -> PlannedCheckRequest {
                    let h =
                        harness(release_fleet(), releasing(Arc::new(AtomicUsize::new(0)))).await;
                    let publication = claim(&h, "rel-1", mode).await;
                    let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
                    release(&h, &publication, &effects, Duration::from_secs(60)).await;
                    h.requests()
                        .into_iter()
                        .find(|request| request.item.name == leg)
                        .unwrap()
                }

                #[tokio::test]
                async fn a_cpu_braked_publisher_admits_the_light_legs_and_holds_the_rest() {
                    let room = cpu_braked_room();
                    for leg in [
                        "publish all plan",
                        "publish x86_64-pc-windows-msvc build",
                        "publish all combine",
                    ] {
                        let need = need_of(placed_by("live", leg).await, &room);
                        assert_eq!(fits(&room, &need), Ok(()), "{leg}");
                    }
                    for (mode, leg) in [
                        ("shadow", "publish all plan"),
                        ("live", "publish x86_64-unknown-linux-gnu build"),
                    ] {
                        let need = need_of(placed_by(mode, leg).await, &room);
                        assert!(
                            matches!(fits(&room, &need), Err(RoomShort::Pressure(_))),
                            "{mode} {leg}"
                        );
                    }
                }

                #[tokio::test]
                async fn a_light_leg_is_still_held_by_a_full_disk_and_a_closed_machine() {
                    let mut full = cpu_braked_room();
                    let need = need_of(
                        placed_by("live", "publish x86_64-pc-windows-msvc build").await,
                        &full,
                    );
                    full.disk.as_mut().unwrap().free_bytes = GIB;
                    assert!(matches!(fits(&full, &need), Err(RoomShort::Disk(_))));

                    let mut closed = cpu_braked_room();
                    closed.closures.push(RoomClosure {
                        scope: RoomScope::Everything,
                        reason: DeclineReason::Disk,
                        detail: Some("standing storage stop".into()),
                        disk: None,
                        conditions: Vec::new(),
                    });
                    assert!(matches!(fits(&closed, &need), Err(RoomShort::Closed(_))));
                }
            }
        }
    }
}
