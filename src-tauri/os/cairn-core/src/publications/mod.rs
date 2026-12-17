//! Publish as placement (cairn/5962): one publish action, one publication
//! ledger, and legs placed on fleet builders as ordinary counted batches.
//!
//! A publication is started by its action (`cairn://p/{project}/publish`,
//! append `{action:"start"}`) or by the heartbeat. The driver claims the
//! oldest queued publication of a project once none is running there, runs
//! its plan leg, lays out a row per (target, leg) the plan has work for, runs
//! each target's build then verify in parallel across targets, and settles the
//! publication. Every leg is a one-item check batch with a free-form command,
//! owned by no job, so placement, admission and capacity waiting are the same
//! as for any other cell. A leg no builder can ever take is deferred with the
//! fleet's own reason and the publication ends with nothing queued (tenet 953).
//!
//! A deferred row is final, like every settled row. A verify leg defers until
//! the live per-target manifest names its commit, and nothing revisits it:
//! once the live release serves the commit, a later plan has no work for that
//! target and places no row. In this phase a Cairn verify runs by starting with
//! `force` against a commit the live release already names; in Phase B the
//! verify follows Cairn's own publish leg and meets its fact at once.
//!
//! The ledger is the actor's only state. A runner stop or restart never loses
//! a publication: a leg the stop cancelled leaves its publication `running`,
//! and boot settles every publication still running and re-queues what it
//! asked for (kind, tool, forced targets) through the same start as any other,
//! at the default branch's tip. Nothing is resumed: the re-queued publication
//! re-plans from the live release, because the plan is a pure function of the
//! release and the commit. A leg that finds no eligible publisher while one
//! enrolled for its kind is still attaching or measuring its isolation waits
//! up to 90 s for it, which is what lets a re-queued publication outlast its
//! publishers' re-attach after a restart.
//!
//! A target is live when the publication's commit lists it in
//! `publish.liveTargets` (snapshotted at start). A live target's build,
//! manifest and publish run as ONE batch on a `publishOnly` executor whose
//! isolation measured PASS: the release secret is in that account's home, so
//! the bytes are built, re-hashed and uploaded without leaving it. The batch
//! is still two ledger rows, `build` and `publish`, split at the manifest's
//! result line (`progress`). Its verify follows only a publish that
//! succeeded. After every target, when a live publish succeeded or the plan
//! read the combined manifest as stale, `combine` runs on a publisher too
//! (whichever system finishes last makes the combined manifest current) and
//! a combined verify follows it. Order: plan < build < publish(target) <
//! verify(target), and every publish < combine < verify(all).
//!
//! Every other target is a shadow, as in Phase A: its build leg produces
//! evidence (asset hashes and a manifest-shape comparison against the live
//! per-target manifest) and uploads nothing, which the schema enforces per
//! leg. Shadow rows are laid out for manual and heartbeat starts only; a
//! merge starts a publication only when the merged commit lists a live
//! target, and lays out rows for its live targets alone, so a merge adds no
//! shadow release-compile load on the hosts GitHub Actions' builds need.
//! Windows stays refused: its signing is GitHub's (cairn/7055).
mod desktop;
pub mod plan;
mod progress;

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

pub use cairn_db::storage::publications::{Publication, PublicationLeg, Started, TargetState};

/// Shared with the combine leg's bounded in-flight publication window.
static HEARTBEAT: LazyLock<Duration> = LazyLock::new(|| {
    let config: Value =
        serde_json::from_str(include_str!("heartbeat.json")).expect("valid publication heartbeat");
    let seconds = config["seconds"]
        .as_u64()
        .filter(|seconds| *seconds > 0)
        .expect("positive publication heartbeat seconds");
    Duration::from_secs(seconds)
});
/// A build leg compiles release binaries; past this it is not progressing.
/// Phase A's bound, which a live build-and-publish batch keeps: the upload is
/// minutes beside the compile, and this is no new kill rule (tenet 292).
const BUILD_TIMEOUT_MS: u64 = 4 * 60 * 60 * 1000;
/// Every other leg reads, plans or verifies.
const SHORT_TIMEOUT_MS: u64 = 30 * 60 * 1000;
/// The script whose presence on a project's checkout marks it as one that
/// publishes an executor (only Cairn's own repository).
const LEG_SCRIPT: &str = "scripts/publish-leg.ts";
/// Tools a `toolPin` publication may verify (`scripts/tool-pin.ts`).
const PINNED_TOOLS: &[&str] = &["codex", "claude"];

/// What a start asks for.
#[derive(Debug, Clone, Default)]
pub struct StartRequest {
    /// `executor` (the default), `toolPin` or `desktopRelease`.
    pub kind: Option<String>,
    pub commit: Option<String>,
    pub force: Vec<String>,
    pub tool: Option<String>,
    pub requested_by: Option<String>,
    /// `manual`, `heartbeat`, `merge`, or `accepted` (a desktop release the
    /// operator accepted).
    pub trigger: String,
    /// The release version (`X.Y.Z`) a desktop release publishes.
    pub version: Option<String>,
    /// The accepted operator request attempt that started a desktop release:
    /// its human approval, bound to `commit`.
    pub act_id: Option<String>,
    /// A desktop release rehearsal: every leg runs in shadow mode on the real
    /// publishers and touches nothing public.
    pub rehearsal: bool,
    /// The accepted effect starting a desktop release (a request attempt's
    /// chain slot or declared action). A start whose key already started a
    /// publication returns that one and starts nothing (`started_by`).
    pub start_key: Option<String>,
    /// A desktop release's channel: `stable` (the default) or `dev`, an
    /// accepted release of main at [`dev_version`] to the rolling dev
    /// prerelease.
    pub channel: Option<String>,
}

/// The dev channel's version for a commit of main: the next patch above the
/// `X.Y.Z` its `package.json` names, with main's first-parent commit count as
/// the prerelease number. The count strictly increases along main, is
/// reproducible from history alone, and needs no stored counter, and semver
/// orders it `X.Y.Z < X.Y.(Z+1)-dev.N < X.Y.(Z+1)`.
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

/// `X.Y.Z-dev.N`, what the dev channel publishes.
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

/// Validate what a start asks for, before anything is written.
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
            ))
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

/// The `desktopRelease` publication kind.
pub const DESKTOP_RELEASE: &str = "desktopRelease";

/// A desktop release is bound to the one commit and version a person
/// accepted: it never resolves a branch tip, and never starts without the
/// acceptance that approved it.
fn validate_desktop_release(request: &StartRequest) -> Result<(), String> {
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

/// `X.Y.Z`, each part decimal digits with no leading zero unless it is `0`.
pub fn is_release_version(version: &str) -> bool {
    let parts: Vec<&str> = version.split('.').collect();
    parts.len() == 3
        && parts.iter().all(|part| {
            !part.is_empty()
                && part.bytes().all(|b| b.is_ascii_digit())
                && (part.len() == 1 || !part.starts_with('0'))
        })
}

/// Record a start and wake the project's driver. One pending publication per
/// project and kind (tenet 653): a start replaces one of its kind still
/// queued, carrying that one's forced targets into its own, and queues behind
/// one running.
///
/// The commit is resolved here (the one asked for, else the default branch's
/// head), and its `publish.liveTargets` snapshotted with it, so the targets a
/// publication may upload are the ones its own commit declared. A list that
/// does not validate refuses the start.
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

/// The commit a start builds and the live targets that commit declares.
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
        // A rehearsal builds the fleet targets alone and publishes nothing, so
        // it runs before `publish.desktop` is declared: that is when it is
        // needed, to prove the publishers before the cutover.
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

fn new_publication(
    project_id: &str,
    request: &StartRequest,
    commit: String,
    live_targets: Vec<String>,
) -> NewPublication {
    let kind = request.kind.clone().unwrap_or_else(|| "executor".into());
    // A desktop release is live unless it is a rehearsal; the other kinds are
    // live once their commit lists a live target.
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

/// The publication the accepted effect `start_key` started, if it started
/// one: a replayed chain or action reports this rather than starting again.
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

/// A desktop release settled: the operator's notifications derive from the
/// ledger on read, so the mounted view is told to read again.
fn announce_settled(kind: &str, project_id: &str) {
    if kind == DESKTOP_RELEASE {
        crate::orchestrator::stored_status_announcements::announce(
            crate::notifications::PROJECTION,
            project_id,
        );
    }
}

/// Re-queue a publication a runner stop or restart interrupted: the same
/// kind, tool, forced targets, trigger and requester, started afresh (at the
/// default branch's tip, except a desktop release, which keeps its accepted
/// commit), settling the interrupted row with the new id in one transaction.
/// `None` when the row was no longer running.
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

/// What an interrupted publication asked for, as a start with no commit, so
/// it builds the default branch's tip like any other start. A desktop release
/// is the exception: a person accepted one commit and version, so its
/// re-queue keeps that commit, act, version and rehearsal mode, and never
/// moves to a newer tip.
fn requeue_request(row: &Publication) -> StartRequest {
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

/// The commit a publication builds: the one asked for, else the default
/// branch's head. A commit asked for must already be on the default branch.
///
/// Every leg of a publication runs that commit's own scripts, and any leg may
/// land on a publisher (a secret-bearing one only there), whose account holds
/// the release secret. So the trusted-source boundary is the default branch:
/// what reaches it went through review and merge, and nothing else is ever
/// built here, live or shadow. An agent that may start a publication can
/// therefore choose only among merged commits, never run an unmerged one in
/// the publisher's account.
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

/// Refuse a commit that is not on the default branch, or whose ancestry could
/// not be read: an unknown answer is a refusal, never a pass.
fn require_on_default_branch(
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

/// The project's selected config source. One that cannot be selected is an
/// error, never a read of the built commit's tree in its place.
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

/// The live targets (`publish.liveTargets`, validated) that `config` governs
/// for `commit`: that commit's tree for an in-tree project, the config store's
/// pinned HEAD for a workspace-held one. No config, or no `publish` section,
/// declares none.
async fn live_targets_at(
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

/// The `publish` section `config` governs for `commit`, as
/// [`live_targets_at`] reads it. No config, or no section, is `None`.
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

/// A merge advanced the project's default branch. Live mode brings the merge
/// trigger: when the merged commit lists live targets, start a `merge`
/// publication of it through the one-pending rule. Its plan leg is the path
/// filter: a merge that changed no publication input plans every target as
/// carried and places nothing more. With no live targets a merge starts
/// nothing, as in Phase A.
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
    // The live targets that make a merge run the commit's scripts are the
    // config source's declaration: an untrusted in-tree project declares none
    // in force, while a Workspace store's are trusted by construction.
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

/// Whether a merge's commit is published: only once it lists a live target.
fn merge_starts_a_publication(live_targets: &[String]) -> bool {
    !live_targets.is_empty()
}

/// Run one lane's queued publications (`kind`'s lane, `ledger::lane_of`) one
/// at a time until none is left. Safe to call whenever: the ledger's claim
/// admits one running publication per lane, so a second driver of a busy lane
/// claims nothing and ends. Executor publications and tool pins share a lane;
/// desktop releases have their own, which drives beside it, so an hours-long
/// release never holds back the other two.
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
            // Supervised, so a panicking run still settles its publication
            // rather than holding its lane's one running slot forever.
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

/// Boot: settle and re-queue what a restart interrupted, drive whatever is
/// queued, and start the heartbeat.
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

/// Every hour, for every project whose default branch declares
/// `publish.desktop`: tell its notify thread, once per version, when main's
/// version has gone unreleased for [`desktop::RELEASE_LAG`] after its bump.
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

/// Start a publication for every project that publishes an executor, every
/// [`HEARTBEAT`]. It closes whatever a merge left undone, the combined
/// manifest included. The first tick waits a full interval.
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

/// The ledger's answer for one target's executor at one protocol, for the
/// rebuild gate (cairn/6236).
pub async fn target_state(
    db: &LocalDb,
    protocol: i64,
    target: &str,
) -> Result<TargetState, String> {
    ledger::target_state(db, protocol, target)
        .await
        .map_err(|error| error.to_string())
}

/// A publication as the build center shows it: its row, its project's key,
/// and its legs.
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PublicationView {
    pub publication: Publication,
    pub project_key: String,
    pub uri: String,
    pub legs: Vec<PublicationLeg>,
}

/// The newest publications on this install, each with its legs.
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

/// The last `lines` lines of one leg's log, or none before it has one.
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

/// Where a leg's log lives on this install.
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

/// The project a publication runs in, resolved once.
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

/// Places one leg's request: production submits it to the fleet, a test
/// answers it from a script.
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
            // A Workspace project's leg runs under one sealed store snapshot,
            // as its checks do; dispatch refuses a Workspace check-class cell
            // without one.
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

/// How long a leg with no eligible builder waits for a settling publisher
/// (`plan::settling_publishers`) before deferring. Remote executors re-attach
/// within about 30 s of a runner boot, and a publisher's first isolation
/// probe is bounded at 60 s.
const PUBLISHER_SETTLE: Duration = Duration::from_secs(90);

/// Changes to the fleet's publisher evidence, opened before the fleet is read
/// so no change between the read and the wait is missed.
trait SettleWatch: Send {
    /// Resolve at the next change, or once `within` has passed.
    fn next(&mut self, within: Duration) -> futures_util::future::BoxFuture<'_, ()>;
}

/// [`SettleWatch`] over [`crate::fleet::Fleet::publisher_changes`].
struct FleetSettleWatch(tokio::sync::watch::Receiver<u64>);

impl SettleWatch for FleetSettleWatch {
    fn next(&mut self, within: Duration) -> futures_util::future::BoxFuture<'_, ()> {
        Box::pin(async move {
            let until = tokio::time::Instant::now() + within;
            if let Ok(Err(_)) = tokio::time::timeout(within, self.0.changed()).await {
                // The fleet is gone and nothing will change: wait out the
                // bound rather than spin.
                tokio::time::sleep_until(until).await;
            }
        })
    }
}

/// What a running publication reads and writes beyond its own row: the
/// ledger, where logs go, how legs are placed, and where it reads the fleet,
/// the clock, and changes to the fleet's publishers. The fleet and clock are
/// read each time a leg is placed, never kept from the claim: a publication
/// can run for hours, and a publisher's isolation evidence ages and refreshes
/// while it does. A leg that finds no eligible builder while a publisher for
/// it is still settling waits for it first ([`Actor::settle`]).
struct Actor {
    db: Arc<LocalDb>,
    config_dir: PathBuf,
    policy: Arc<RedactionPolicy>,
    placer: Arc<dyn LegPlacer>,
    name_of: Arc<dyn Fn(&str) -> String + Send + Sync>,
    machines: Arc<dyn Fn() -> Vec<KnownMachinePlatform> + Send + Sync>,
    now: Arc<dyn Fn() -> u64 + Send + Sync>,
    /// Monotonic time since an arbitrary origin, which bounds the settle wait.
    elapsed: Arc<dyn Fn() -> Duration + Send + Sync>,
    publisher_changes: Arc<dyn Fn() -> Box<dyn SettleWatch> + Send + Sync>,
    project_key: String,
    /// Set once a leg ends because the runner is stopping.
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

    /// Which machines could take a leg for `spec`: the fleet and its
    /// publish-isolation evidence as they stand once any publisher still
    /// settling for it has settled or the wait is spent.
    async fn builders(
        &self,
        publication: &str,
        spec: TargetSpec,
        custody: PublicationCustody,
    ) -> plan::Builders {
        self.settle(publication, &[(spec, custody)]).await;
        plan::builders_for(spec, &(self.machines)(), custody, (self.now)())
    }

    /// The plan leg's `--eligible-targets`, from the fleet as it stands once
    /// any publisher still settling for a target has settled, under one
    /// shared bound.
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

    /// Wait, up to [`PUBLISHER_SETTLE`], while any of `wanted` has no
    /// eligible builder but a publisher for it is still settling, waking on
    /// each change to the fleet's publishers. Placement's own rule decides
    /// afterwards; this only delays a deferral.
    async fn settle(&self, publication: &str, wanted: &[(TargetSpec, PublicationCustody)]) {
        let mut changes = (self.publisher_changes)();
        // The budget is measured on the monotonic clock: the wall clock
        // (`now`) judges isolation freshness only, and may step either way.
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

/// One leg to place: what it runs, where it may go, and how long it may take.
struct LegSpec {
    target: String,
    leg: &'static str,
    command: String,
    env: Vec<(String, String)>,
    os: &'static str,
    required_toolchains: Vec<String>,
    avoid: Vec<String>,
    timeout_ms: u64,
    custody: Option<PublicationCustody>,
    /// Set for the publisher's build-and-publish batch: the row it opens when
    /// its build settles.
    then: Option<&'static str>,
    /// The rows after `leg` a desktop release batch also settles, in order,
    /// each from its own result line once the batch ends.
    phases: &'static [&'static str],
    /// One probe of a fact the caller polls for: a probe that ran and
    /// reported it is still waiting leaves the row running, because a settled
    /// row is final and the caller probes again. The caller settles it.
    poll: bool,
}

/// What one placed leg came back with. For a build-and-publish batch,
/// `verdict` is the publish row's and `build` the build row's.
struct LegEnding {
    verdict: LegVerdict,
    build: Option<LegVerdict>,
    /// With [`LegSpec::phases`]: every row's verdict, `leg` first.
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

/// Settle a publication that ran to its end, unless a runner stop cut one of
/// its legs short. That one stays `running`, so the next boot settles it and
/// re-queues what it asked for (`boot`): a settled row could no longer name
/// the id it was re-queued as, and the stopping runner must not start work.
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

/// Whether a leg ended because the runner was stopping, rather than for
/// anything about the leg: cancelled for the stop, or left running on its
/// builder when the runner stopped waiting.
fn stopped_by_the_runner(result: &Result<CheckExecResult, CheckExecutionFailure>) -> bool {
    matches!(
        result,
        Err(
            CheckExecutionFailure::Cancelled(crate::fleet::CancelCause::RunnerStopping)
                | CheckExecutionFailure::LeftRunning(_)
        )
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

/// The machine a combine runs on: a Linux publisher, as for the Linux
/// targets' publishes.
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
    // A merge lays out its live targets alone: shadow evidence is gathered on
    // the action and the heartbeat, never on every merge.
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

/// What one target's legs ended in, and whether its publish succeeded.
struct TargetEnding {
    states: Vec<&'static str>,
    published: bool,
}

const PUBLISH_DID_NOT_SUCCEED: &str = "deferred: publish did not succeed";
const BUILD_DID_NOT_SUCCEED: &str = "deferred: build did not succeed";

/// One target's legs. A shadow target builds then verifies, the verify
/// waiting on the live release whether or not the build succeeded. A live
/// target builds and publishes in one publisher batch, and verifies only
/// what it published.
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
        // The fleet's own account, in placement's words for a publisher it
        // refused: whether or not the plan found a builder, none is here now.
        Some(LegVerdict::Deferred(plan::no_builder_reason(
            spec, &builders,
        )))
    } else if target.deferred {
        // The plan found no builder and one has appeared since. The plan
        // already decided this target's rows, so its deferral stands, in its
        // own words.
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
    let verify_spec = LegSpec {
        target: triple.into(),
        leg: "verify",
        command: plan::verify_command(&publication.id, triple, commit, live),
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
        // Verify reads the live release anonymously and waits on the fact that
        // it names this commit, so it runs whether or not this shadow build did.
        let verify = place_leg(actor, context, publication, commit, verify_spec)
            .await?
            .0
            .verdict;
        return Ok(TargetEnding {
            states: vec![build.state(), verify.state()],
            published: false,
        });
    }
    let (build, publish) = match unplaced {
        Some(verdict) => {
            settle_leg(actor, publication, triple, "build", &verdict).await?;
            settle_leg(actor, publication, triple, "publish", &verdict).await?;
            (verdict.clone(), verdict)
        }
        None => {
            let ending = place_leg(actor, context, publication, commit, build_spec)
                .await?
                .0;
            (
                ending.build.unwrap_or(LegVerdict::Succeeded),
                ending.verdict,
            )
        }
    };
    let verify = if publish == LegVerdict::Succeeded {
        place_leg(actor, context, publication, commit, verify_spec)
            .await?
            .0
            .verdict
    } else {
        let deferred = LegVerdict::Deferred(PUBLISH_DID_NOT_SUCCEED.into());
        settle_leg(actor, publication, triple, "verify", &deferred).await?;
        deferred
    };
    Ok(TargetEnding {
        states: vec![build.state(), publish.state(), verify.state()],
        published: publish == LegVerdict::Succeeded,
    })
}

/// The deferral a target the plan deferred keeps: the plan's own reason, which
/// already reads `deferred: …`, or the plan's finding in tenet 953's words.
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

/// Combine, then the combined verify. Combine needs the release secret, so a
/// fleet with no measured Linux publisher when combine is laid out defers
/// both with nothing queued.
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
        // The bytes combine uploaded (or found already live), which the
        // combined verify waits for at the public URL.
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

/// The assets a leg's result documents record, from the last one naming any.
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

/// The two rows of a build-and-publish batch, from how it ended. The build
/// succeeded once its manifest did, which a publish record also proves; a
/// build that did not succeed leaves its publish deferred. A publish that
/// exited 0 without printing its record is not taken as one.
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

/// Place one leg as a one-item check batch owned by no job, record what it
/// came back with, and write its log. Returns the ending and the result
/// documents it printed.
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
    // Progress lands in the row and the log as it happens; see `progress`.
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
            priority: CellPriority::ReviewCheck,
            env: Vec::new(),
            item: PlannedCheckBatchItem {
                recording_plan: None,
                sealed_workspace_check: None,
                index: 0,
                name: name.clone(),
                input_hash: format!("{}:{}:{}:{commit}", publication.id, spec.target, spec.leg),
                resource_identity: CheckResourceIdentityInput::Checkpoint {
                    name: format!("publish {}", spec.leg),
                    command: spec.command.clone(),
                },
                command: spec.command.clone(),
                stream_id: format!(
                    "publication:{}:{}:{}",
                    publication.id, spec.target, spec.leg
                ),
                env: spec.env,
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
            seat: crate::fleet::seat::CheckSeat::Ordinary,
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
    // The complete record replaces what streamed: Cairn's own lines, then the
    // whole output, including any tail withheld until the batch settled.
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
                    // The stream opened it at the manifest; otherwise it opens
                    // and closes here.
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
    use super::*;

    #[test]
    fn a_start_is_validated_before_anything_is_written() {
        let ok = StartRequest {
            trigger: "manual".into(),
            ..StartRequest::default()
        };
        assert!(validate(&ok).is_ok());
        let cases = [
            (
                StartRequest {
                    kind: Some("docker".into()),
                    ..ok.clone()
                },
                "kind",
            ),
            (
                StartRequest {
                    commit: Some("abc".into()),
                    ..ok.clone()
                },
                "commit",
            ),
            (
                StartRequest {
                    force: vec!["mips".into()],
                    ..ok.clone()
                },
                "force",
            ),
            (
                StartRequest {
                    tool: Some("codex".into()),
                    ..ok.clone()
                },
                "tool",
            ),
            (
                StartRequest {
                    kind: Some("toolPin".into()),
                    ..ok.clone()
                },
                "tool",
            ),
            (
                StartRequest {
                    kind: Some("toolPin".into()),
                    tool: Some("rm".into()),
                    ..ok.clone()
                },
                "tool",
            ),
        ];
        for (request, key) in cases {
            let error = validate(&request).unwrap_err();
            assert!(error.contains(key), "{error}");
        }
        assert!(validate(&StartRequest {
            kind: Some("toolPin".into()),
            tool: Some("codex".into()),
            ..ok
        })
        .is_ok());
    }

    #[tokio::test]
    async fn live_targets_read_external_git_targets_at_commit() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("repository");
        std::fs::create_dir(&repo).unwrap();
        let git = |args: &[&str]| {
            let out = crate::env::git()
                .current_dir(&repo)
                .args(args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "{}",
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8(out.stdout).unwrap().trim().to_string()
        };
        git(&["init", "--initial-branch=main"]);
        std::fs::create_dir(repo.join(".cairn")).unwrap();
        let config = repo.join(".cairn/config.yaml");
        std::fs::write(
            &config,
            "publish:\n  liveTargets:\n    - x86_64-unknown-linux-gnu\n",
        )
        .unwrap();
        git(&["add", "."]);
        git(&[
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
            "commit",
            "-m",
            "config",
        ]);
        let commit = git(&["rev-parse", "HEAD"]);
        // The publication must read the pinned commit, not the working copy.
        std::fs::write(&config, "publish:\n  liveTargets: []\n").unwrap();
        let store = dir.path().join("store");
        let backend = store.join(".jj/repo/store");
        std::fs::create_dir_all(&backend).unwrap();
        for target in [
            repo.join(".git"),
            std::path::PathBuf::from("../../../../repository/.git"),
        ] {
            std::fs::write(backend.join("git_target"), target.to_str().unwrap()).unwrap();
            let in_tree = crate::config::project_source_context::ProjectSourceContext {
                project_id: "project-1".into(),
                project_key: "P".into(),
                checkout: repo.clone(),
                workspace: None,
            };
            assert_eq!(
                live_targets_at(in_tree, &store, &commit).await.unwrap(),
                ["x86_64-unknown-linux-gnu"]
            );
        }
    }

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

        /// What one placed batch asked for.
        #[derive(Debug, Clone)]
        struct Placed {
            name: String,
            command: String,
            custody: Option<PublicationCustody>,
            env: Vec<(String, String)>,
        }

        type Script = Box<dyn Fn(&str) -> (i32, String) + Send + Sync>;

        /// Answers each leg by its name (`publish <target> <leg>`) from a
        /// script, and records the order and custody it was placed with.
        struct FakePlacer {
            script: Script,
            placed: Mutex<Vec<Placed>>,
            /// Legs the runner's stop cancels instead of the script answering.
            stopped: Mutex<Vec<String>>,
        }

        impl LegPlacer for FakePlacer {
            fn place(
                &self,
                request: PlannedCheckRequest,
            ) -> futures_util::future::BoxFuture<'_, Result<PlannedCheckBatchOutcome, String>>
            {
                let item = &request.item;
                self.placed.lock().unwrap().push(Placed {
                    name: item.name.clone(),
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
                                    crate::fleet::CancelCause::RunnerStopping,
                                )),
                            )]),
                            request: None,
                            delta: None,
                            store_dir: None,
                        })
                    });
                }
                let (exit, output) = (self.script)(&item.name);
                Box::pin(async move {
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
                        lines: Vec::new(),
                    }
                }),
                publish_kinds: cairn_common::executor_protocol::PublicationKind::PUBLISHER_DEFAULT
                    .to_vec(),
            }
        }

        fn result(document: Value) -> String {
            format!("{}{document}\n", plan::LEG_RESULT_MARKER)
        }

        const COMBINED_SHA: &str =
            "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";

        /// A combine leg's result: the combined manifest it uploaded.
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

        /// A build-and-publish batch's output: build, manifest, then publish
        /// (succeeding or not).
        fn publisher_output(publish_ok: bool) -> (i32, String) {
            let mut out = result(json!({"leg": "build", "target": LINUX, "assets": asset()}));
            out.push_str(&result(json!({"leg": "manifest", "target": LINUX, "verifier": {"check": "manifest-shape", "result": "pass"}})));
            if publish_ok {
                out.push_str(&result(json!({"leg": "publish", "target": LINUX, "assets": asset(), "artifactLocation": "https://github.com/bleugreenlab/cairn/releases/tag/executor-protocol-v171"})));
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

        /// One change to the fleet a settle wait wakes to, given the clock.
        type Step = Box<dyn FnOnce(&mut Vec<KnownMachinePlatform>, u64) + Send>;

        /// The publisher-change seam, driven by the test: each wait applies
        /// the next queued step to the fleet 5 s later, or lets its whole
        /// bound pass when none is queued. Both the wall clock and the
        /// monotonic clock advance by that much; a step may then move the
        /// wall clock as it likes. No real time passes.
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

            /// Every bound a wait was asked for, in order.
            fn asked(&self) -> Vec<Duration> {
                self.asked.lock().unwrap().clone()
            }

            /// Make any wait a test failure.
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

        /// `machine` as it is enrolled but before it attaches: nothing
        /// advertised, so no toolchains and no isolation evidence.
        fn unattached(mut machine: KnownMachinePlatform) -> KnownMachinePlatform {
            machine.toolchains = None;
            machine.publish_isolation = None;
            machine
        }

        /// `name` attaches with its usual toolchains and reports `verdict`
        /// measured at `at`.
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
                lines: Vec::new(),
            });
        }

        /// The fleet an actor reads, which a test's script may change between
        /// legs.
        type Fleet = Arc<Mutex<Vec<KnownMachinePlatform>>>;

        async fn harness(machines: Vec<KnownMachinePlatform>, script: Script) -> Harness {
            harness_with(
                Arc::new(Mutex::new(machines)),
                Arc::new(AtomicU64::new(now_unix_ms())),
                script,
            )
            .await
        }

        /// A harness whose actor reads `fleet` and `clock` each time it asks.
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
                stopped: Mutex::new(Vec::new()),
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

        /// Record a new publish-isolation measurement for `name`.
        fn measure(fleet: &Fleet, name: &str, verdict: PublishIsolationVerdict, at: u64) {
            let mut machines = fleet.lock().unwrap();
            let machine = machines
                .iter_mut()
                .find(|machine| machine.name == name)
                .unwrap_or_else(|| panic!("no {name} in the fleet"));
            machine.publish_isolation = Some(PublishIsolationEvidence {
                verdict,
                measured_at_unix_ms: at,
                lines: Vec::new(),
            });
        }

        const MINUTE_MS: u64 = 60_000;

        /// Combine reads the fleet when it is laid out, after every target: a
        /// publisher whose isolation failed while the targets ran is refused
        /// there, in placement's words, and combine is never queued.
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

        /// The plan decides a target's rows: one it deferred for want of a
        /// builder stays deferred, in the plan's words, when a publisher
        /// attaches after the plan ran.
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

        /// A live target's publisher that attaches and measures PASS after the
        /// claim is offered to the plan, rather than the target deferring.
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

        /// A live target builds and publishes in one publisher batch carrying
        /// the release secret's custody, verifies what it published, and the
        /// publication ends with combine and the combined verify, in order. A
        /// shadow target beside it keeps Phase A's shape and uploads nothing.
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

        /// A leg the runner's stop cancelled leaves its publication running,
        /// so boot finds it interrupted and re-queues its kind and forced
        /// targets; a publication that ran to its end settles and is not
        /// interrupted.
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

        /// A publish that fails leaves its build succeeded and defers its
        /// verify; with nothing published and the combined manifest current,
        /// no combine is laid out.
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

        /// A fleet with no measured publisher defers every live row in
        /// placement's words and queues nothing; a merge lays out no shadow
        /// rows; a stale combined manifest still asks for combine, which
        /// defers for the same reason.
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

        /// The heartbeat closes a combined manifest a run left stale even
        /// when no target has anything to publish.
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

        /// With no live targets nothing here changes: no publish rows, no
        /// combine, whatever the combined manifest reads.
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

        /// The trusted-source boundary: an agent may name a commit, but only
        /// one already on the default branch; an unmerged one, or one whose
        /// ancestry cannot be read, is refused before anything is recorded,
        /// so no leg (live or shadow, which may land on a publisher too) ever
        /// runs it.
        #[test]
        fn only_a_commit_on_the_default_branch_is_ever_published() {
            let sha = "d".repeat(40);
            assert_eq!(require_on_default_branch(&sha, "main", Ok(true)), Ok(()));
            require_on_default_branch(&sha, "main", Ok(false)).unwrap_err();
            require_on_default_branch(&sha, "main", Err("unknown commit".into())).unwrap_err();
        }

        /// An interrupted desktop release re-queues the commit, act and
        /// version a person accepted (and its rehearsal mode), never the
        /// default branch's newer tip.
        #[test]
        fn a_requeued_desktop_release_keeps_its_accepted_commit_act_and_version() {
            let accepted = "a".repeat(40);
            let row = |mode: &str| Publication {
                id: "pub-d".into(),
                project_id: "p".into(),
                kind: DESKTOP_RELEASE.into(),
                commit: Some(accepted.clone()),
                protocol: None,
                trigger: "accepted".into(),
                requested_by: Some("operator".into()),
                force_targets: vec![],
                tool: None,
                plan: None,
                mode: mode.into(),
                state: "running".into(),
                summary: None,
                created_at: 1,
                ended_at: None,
                live_targets: vec![],
                act_id: Some("act-1".into()),
                version: Some("1.2.3".into()),
                start_key: None,
                channel: "stable".into(),
            };
            let request = requeue_request(&row("live"));
            assert_eq!(
                (
                    request.kind.as_deref(),
                    request.commit.as_deref(),
                    request.act_id.as_deref(),
                    request.version.as_deref(),
                    request.trigger.as_str(),
                    request.rehearsal,
                ),
                (
                    Some(DESKTOP_RELEASE),
                    Some(accepted.as_str()),
                    Some("act-1"),
                    Some("1.2.3"),
                    "accepted",
                    false
                )
            );
            validate(&request).unwrap();
            let again = new_publication("p", &request, accepted.clone(), vec![]);
            assert_eq!(
                (
                    again.mode.as_str(),
                    again.act_id.as_deref(),
                    again.version.as_deref()
                ),
                ("live", Some("act-1"), Some("1.2.3"))
            );
            let rehearsal = requeue_request(&row("shadow"));
            assert!(rehearsal.rehearsal);
            assert_eq!(
                new_publication("p", &rehearsal, accepted, vec![]).mode,
                "shadow"
            );
        }

        #[test]
        fn a_merge_starts_a_publication_only_when_its_commit_lists_live_targets() {
            assert!(!merge_starts_a_publication(&[]));
            assert!(merge_starts_a_publication(&[LINUX.to_string()]));
        }

        mod desktop_release {
            use super::*;
            use crate::messages::queued::DeliveryUrgency;
            use cairn_common::executor_protocol::PublicationKind;
            use cairn_core_base::jj::ReleaseTag;
            use std::sync::atomic::AtomicUsize;

            const WIN: &str = desktop::WINDOWS;

            /// Records what the release told its thread and how often it tagged.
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
                    // The executor publisher never takes a desktop leg.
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

            /// Every leg succeeds; the Windows job's assets show up on the
            /// second probe.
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
                    "publish all combine" => (
                        0,
                        [
                            ok("combine", "all", Some(assets("latest.json"))),
                            ok("publish", "all", None),
                        ]
                        .concat(),
                    ),
                    "publish all mirror" => (0, ok("mirror", "all", None)),
                    "publish all verify" => (0, ok("verify", "all", None)),
                    other => panic!("unexpected leg {other}"),
                })
            }

            /// The release fleet, both desktop publishers measured PASS at
            /// `at`, and a clock reading `at`.
            fn measured_at(at: u64) -> (Fleet, Arc<AtomicU64>) {
                let fleet: Fleet = Arc::new(Mutex::new(release_fleet()));
                for publisher in ["cairn-release", "cairn-release-mac"] {
                    measure(&fleet, publisher, PublishIsolationVerdict::Pass, at);
                }
                (fleet, Arc::new(AtomicU64::new(at)))
            }

            /// `releasing`, with `change` run once as the first Windows probe
            /// is answered, so the next probe sees what it changed.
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

            /// A Windows poll that outlasts the publishers' first
            /// measurements' horizon keeps placing while they keep measuring:
            /// eligibility is read at each probe, not from the claim.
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

            /// A publisher that stops measuring mid-release goes stale on the
            /// live clock, and the next Windows probe is refused for it.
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

            /// A publisher whose isolation fails mid-release is refused on
            /// the next Windows probe, though the claim saw it PASS.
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

            /// Windows' `build` is deferred in placement's words for
            /// `cairn-release` after one probe, and nothing after the targets
            /// is placed. Linux and macOS ran beside the poll, so whether they
            /// were placed before the change is not asserted.
            async fn assert_refused_on_the_next_poll(h: &Harness, probes: &AtomicUsize, why: &str) {
                let publication = claim(h, "rel-1", "live").await;
                let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
                let (summary, legs) =
                    release(h, &publication, &effects, Duration::from_secs(60)).await;
                assert!(summary.contains("a target did not publish"), "{summary}");
                let windows = row(&legs, WIN, "build");
                assert_eq!(windows.state, "deferred");
                let reason = windows.reason.as_deref().unwrap();
                assert!(
                    reason.contains("cairn-release") && reason.contains(why),
                    "{reason}"
                );
                assert_eq!(probes.load(Ordering::SeqCst), 1);
                let names = names(h);
                assert!(
                    !names.iter().any(|name| name.ends_with("mirror")
                        || name.ends_with("combine")
                        || name.ends_with("verify")),
                    "{names:?}"
                );
            }

            async fn claim(h: &Harness, id: &str, mode: &str) -> Publication {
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
                        version: Some("1.2.3".into()),
                        start_key: Some(format!("chain:{id}:1")),
                        channel: "stable".into(),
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

            fn names(h: &Harness) -> Vec<String> {
                h.placed().into_iter().map(|placed| placed.name).collect()
            }

            /// The release fleet with both desktop publishers enrolled but
            /// not yet attached, as a runner sees it just after it boots.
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

            /// A release claimed before its publishers re-attach waits for
            /// them to attach and measure, then runs every leg.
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

            /// A publisher that measures FAIL ends the wait at once: the plan
            /// defers in placement's words and nothing is placed.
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

            /// A publisher that never attaches defers the plan with today's
            /// reason once the bound has passed.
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

            /// The settle budget is monotonic: a wall clock stepped back an
            /// hour mid-wait neither extends the wait nor starts another.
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

            /// Measured publishers are taken at once, with no wait.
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

            /// Plan, tag, every target's phases, then mirror, combine and
            /// publish, and verify last, each on a desktopRelease publisher;
            /// combine is told every target's published assets, and the thread
            /// hears one passive message.
            #[tokio::test]
            async fn a_release_runs_every_leg_in_order_once_every_target_published() {
                let probes = Arc::new(AtomicUsize::new(0));
                let h = harness(release_fleet(), releasing(probes.clone())).await;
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
                    ("all", "combine"),
                    ("all", "publish"),
                    ("all", "verify"),
                ]
                .into_iter()
                .map(|(target, leg)| (target.to_string(), leg.to_string()))
                .collect();
                assert_eq!(order, expected);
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
                assert_eq!(names[0], "publish all plan");
                assert!(at("publish all mirror") > at("publish aarch64-apple-darwin build"));
                assert!(at("publish all mirror") > at("publish x86_64-unknown-linux-gnu build"));
                assert!(at("publish all combine") > at("publish all mirror"));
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
                let notes = effects.notes();
                assert_eq!(notes.len(), 1, "{notes:?}");
                assert_eq!(notes[0].1, DeliveryUrgency::Passive);
                assert!(notes[0].0.contains("Cairn 1.2.3 is published"));
            }

            /// A target that does not sign defers its own publish and every
            /// leg after the targets: nothing is mirrored, combined or
            /// published. The thread hears about the one leg that failed.
            #[tokio::test]
            async fn a_target_that_does_not_sign_stops_the_release_before_anything_public() {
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
                assert!(summary.contains("a target did not publish"), "{summary}");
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
                for leg in ["mirror", "combine", "publish", "verify"] {
                    let row = row(&legs, "all", leg);
                    assert_eq!(row.state, "deferred", "{leg}");
                    assert!(row
                        .reason
                        .as_deref()
                        .unwrap()
                        .contains("a target did not publish"));
                }
                let names = names(&h);
                assert!(!names.iter().any(|name| name.ends_with("mirror")
                    || name.ends_with("combine")
                    || name.ends_with("verify")));
                let notes = effects.notes();
                assert_eq!(notes.len(), 1, "{notes:?}");
                assert_eq!(notes[0].1, DeliveryUrgency::Queue);
                assert!(
                    notes[0].0.contains("aarch64-apple-darwin sign failed"),
                    "{}",
                    notes[0].0
                );
                assert!(notes[0].0.contains("/legs/") || notes[0].0.contains("Log: cairn://"));
            }

            /// A retry at the same version and commit carries the target an
            /// earlier attempt published, and builds only the others.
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

            /// A tag origin holds at another commit stops the release before
            /// any target builds.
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

            /// A Windows job that never finishes is deferred at the bound, by
            /// name, and the release stops.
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
                assert!(summary.contains("a target did not publish"), "{summary}");
                let windows = row(&legs, WIN, "build");
                assert_eq!(windows.state, "deferred");
                assert!(windows
                    .reason
                    .as_deref()
                    .unwrap()
                    .contains("did not finish within"));
            }

            /// A version this pipeline already published at this commit, whose
            /// verify never finished, is not rebuilt or re-uploaded: plan finds
            /// it, the tag is confirmed, and only verify runs again.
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

            /// A verify that fails after the publish stops the release and
            /// tells the thread: the release is public but not proven.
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
                let notes = effects.notes();
                assert_eq!(notes.len(), 1, "{notes:?}");
                assert!(notes[0].0.contains("all verify failed"), "{}", notes[0].0);
            }

            /// Each accepted desktop release is its own effect: with one
            /// running, later versions and a rehearsal all queue, in order,
            /// and none replaces another. Executor publications keep the
            /// one-pending rule.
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
                // A replayed start key finds its row and inserts nothing.
                let replayed = ledger::start(&h.db, accepted("rel-b-again", "live", "rel-b"), "")
                    .await
                    .unwrap();
                assert_eq!(replayed.publication.id, "rel-b");
                assert_eq!(ledger::list(&h.db, "p", None, 0).await.unwrap().len(), 4);
            }

            /// The lag backstop is the clock's: it fires once 48 hours pass
            /// after the bump with no new commit, and never while a release
            /// of the version is in flight or verified.
            #[test]
            fn the_release_lag_fires_when_the_clock_crosses_48_hours() {
                let hour = 60 * 60 * 1000;
                let landed = Some(1_000 * hour);
                let at = |hours: i64| 1_000 * hour + hours * hour;
                assert_eq!(
                    desktop::release_lag("1.2.3", landed, false, false, at(47)),
                    None
                );
                let notice = desktop::release_lag("1.2.3", landed, false, false, at(49)).unwrap();
                assert!(notice.contains("Cairn 1.2.3 for 49 hours"), "{notice}");
                assert_eq!(
                    desktop::release_lag("1.2.3", landed, true, false, at(49)),
                    None
                );
                assert_eq!(
                    desktop::release_lag("1.2.3", landed, false, true, at(49)),
                    None
                );
                assert_eq!(
                    desktop::release_lag("1.2.3", None, false, false, at(500)),
                    None
                );
            }

            /// A rehearsal that fails tells the notify thread, as a release
            /// would: the pre-cutover failure drill has a recipient.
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

            /// A rehearsal builds and signs every fleet target with --shadow,
            /// and never tags, polls Windows, or publishes.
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
            }
        }
    }
}

#[cfg(test)]
mod dev_channel_tests {
    use super::*;

    #[test]
    fn the_dev_version_is_the_next_patch_numbered_by_first_parent_count() {
        assert_eq!(dev_version("0.14.0", 4123).unwrap(), "0.14.1-dev.4123");
        assert_eq!(dev_version("1.9.9", 0).unwrap(), "1.9.10-dev.0");
        assert!(dev_version("0.14.0-dev.3", 1).is_err());
        assert!(dev_version("0.14", 1).is_err());
        // A later main commit is a later dev release, and every dev release of
        // a base sorts between it and the next stable release.
        let parse = |v: &str| semver_like(v);
        assert!(
            parse(&dev_version("0.14.0", 5).unwrap()) < parse(&dev_version("0.14.0", 12).unwrap())
        );
        assert!(parse("0.14.0") < parse(&dev_version("0.14.0", 5).unwrap()));
        assert!(parse(&dev_version("0.14.0", 12).unwrap()) < parse("0.14.1"));
    }

    /// Semver precedence for the two shapes the channels publish: a release
    /// sorts after every prerelease of its own version.
    fn semver_like(version: &str) -> (u64, u64, u64, u8, u64) {
        let (core, dev) = match version.split_once("-dev.") {
            Some((core, n)) => (core, Some(n.parse::<u64>().unwrap())),
            None => (version, None),
        };
        let parts: Vec<u64> = core.split('.').map(|p| p.parse().unwrap()).collect();
        (
            parts[0],
            parts[1],
            parts[2],
            u8::from(dev.is_none()),
            dev.unwrap_or(0),
        )
    }

    #[test]
    fn each_channel_takes_only_its_own_versions() {
        let request = |channel: Option<&str>, version: &str| StartRequest {
            kind: Some(DESKTOP_RELEASE.into()),
            commit: Some("a".repeat(40)),
            trigger: "accepted".into(),
            version: Some(version.into()),
            act_id: Some("act".into()),
            channel: channel.map(str::to_string),
            ..Default::default()
        };
        assert!(validate_desktop_release(&request(None, "0.14.1")).is_ok());
        assert!(validate_desktop_release(&request(Some("dev"), "0.14.1-dev.4")).is_ok());
        assert!(validate_desktop_release(&request(None, "0.14.1-dev.4")).is_err());
        assert!(validate_desktop_release(&request(Some("stable"), "0.14.1-dev.4")).is_err());
        assert!(validate_desktop_release(&request(Some("dev"), "0.14.1")).is_err());
        assert!(validate_desktop_release(&request(Some("dev"), "0.14.1-dev.04")).is_err());
        assert!(validate_desktop_release(&request(Some("nightly"), "0.14.1")).is_err());
    }
}
