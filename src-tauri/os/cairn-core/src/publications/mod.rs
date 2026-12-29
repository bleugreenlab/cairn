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

#[doc(hidden)]
pub fn now_ms() -> i64 {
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

#[doc(hidden)]
pub struct ProjectContext {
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

#[doc(hidden)]
pub trait LegPlacer: Send + Sync {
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
#[doc(hidden)]
pub const PUBLISHER_SETTLE: Duration = Duration::from_secs(90);

// WHY: Subscribe before reading fleet state to avoid losing a publisher change between observation and wait.
#[doc(hidden)]
pub trait SettleWatch: Send {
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

#[doc(hidden)]
pub struct Actor {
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

#[doc(hidden)]
pub fn now_unix_ms() -> u64 {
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

#[doc(hidden)]
pub const PUBLISH_DID_NOT_SUCCEED: &str = "deferred: publish did not succeed";
const BUILD_DID_NOT_SUCCEED: &str = "deferred: build did not succeed";
#[doc(hidden)]
pub const PUBLISH_RECORDED_NO_DIGEST: &str = "deferred: publish succeeded but recorded no manifest digest, so which manifest to verify is unknown";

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

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    use super::*;

    pub async fn finish(
        actor: &Actor,
        publication: &Publication,
        summary: &str,
    ) -> Result<(), String> {
        super::finish(actor, publication, summary).await
    }

    pub async fn run_tool_pin(
        actor: &Actor,
        context: &ProjectContext,
        publication: &Publication,
        commit: &str,
    ) -> Result<String, String> {
        super::run_tool_pin(actor, context, publication, commit).await
    }

    pub async fn run_executor(
        actor: &Actor,
        context: &ProjectContext,
        publication: &Publication,
        commit: &str,
    ) -> Result<String, String> {
        super::run_executor(actor, context, publication, commit).await
    }

    pub mod plan {
        use super::super::plan as inner;
        use cairn_common::executor_protocol::PublicationCustody;

        pub const LEG_RESULT_MARKER: &str = inner::LEG_RESULT_MARKER;
        pub const PLAN_RESULT_MARKER: &str = inner::PLAN_RESULT_MARKER;
        pub const EXIT_DEFERRED: i32 = inner::EXIT_DEFERRED;
        pub const EXIT_REFUSED: i32 = inner::EXIT_REFUSED;

        pub fn custody_for(live: bool) -> PublicationCustody {
            inner::custody_for(live)
        }
    }

    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    pub fn actor(
        db: Arc<LocalDb>,
        config_dir: PathBuf,
        placer: Arc<dyn LegPlacer>,
        machines: Arc<dyn Fn() -> Vec<KnownMachinePlatform> + Send + Sync>,
        now: Arc<dyn Fn() -> u64 + Send + Sync>,
        elapsed: Arc<dyn Fn() -> Duration + Send + Sync>,
        publisher_changes: Arc<dyn Fn() -> Box<dyn SettleWatch> + Send + Sync>,
    ) -> Actor {
        Actor {
            db,
            policy: cairn_core_base::security::sanitize::redaction_policy(&config_dir),
            config_dir,
            placer,
            name_of: Arc::new(|id: &str| id.to_string()),
            machines,
            now,
            elapsed,
            publisher_changes,
            project_key: "cairn".into(),
            interrupted: AtomicBool::new(false),
        }
    }

    pub fn context(repository: &std::path::Path) -> ProjectContext {
        ProjectContext {
            project_id: "p".into(),
            project_key: "cairn".into(),
            repository: repository.display().to_string(),
            store_dir: repository.to_path_buf(),
            default_branch: "main".into(),
        }
    }

    pub async fn eligible_builders(
        actor: &Actor,
        publication: &str,
        target: &str,
        custody: PublicationCustody,
    ) -> Vec<String> {
        let spec = super::plan::target_spec(target).unwrap();
        actor.builders(publication, spec, custody).await.eligible
    }

    pub async fn run_release(
        actor: &Actor,
        context: &ProjectContext,
        publication: &Publication,
        commit: &str,
        effects: &dyn desktop::ReleaseEffects,
        windows_poll: Duration,
        windows_bound: Duration,
    ) -> Result<String, String> {
        desktop::Release {
            actor,
            context,
            publication,
            commit,
            effects,
            windows_poll,
            windows_bound,
        }
        .run()
        .await
    }
}
