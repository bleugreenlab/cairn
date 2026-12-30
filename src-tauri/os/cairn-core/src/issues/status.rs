use crate::issues::crud;
use crate::orchestrator::Orchestrator;
use crate::transitions::Resolution;
use cairn_checks::lane_snapshot::LaneSnapshot;
use cairn_common::identity::AppearanceSnapshot;
use cairn_core_base::issues::queries::direct_children_conn;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolutionActor {
    User,
    Agent,
    System,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveJob {
    pub id: String,
    pub name: String,
    pub status: String,
    pub holds_process: bool,
    pub from_dependent_issue: bool,
}

impl LiveJob {
    pub fn is_started(&self) -> bool {
        self.holds_process || matches!(self.status.as_str(), "running" | "idle")
    }

    pub fn summary(&self) -> String {
        let state = match self.status.as_str() {
            "complete" | "failed" | "cancelled" => "finished, its session still open",
            "idle" => "open between turns",
            "running" => "running now",
            _ if self.holds_process => "running now",
            "blocked" => "waiting for an approval",
            "pending" => "queued, never started",
            other => other,
        };
        if self.from_dependent_issue {
            format!("{} ({state}, on a branch off this issue)", self.name)
        } else {
            format!("{} ({state})", self.name)
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StatusUpdate {
    pub settled: Vec<LiveJob>,
    pub retiring_branches: Vec<String>,
    pub branches_unlisted: Option<String>,
}

impl StatusUpdate {
    pub fn stopped(&self) -> impl Iterator<Item = &LiveJob> {
        self.settled.iter().filter(|job| job.is_started())
    }

    pub fn cancelled(&self) -> impl Iterator<Item = &LiveJob> {
        self.settled.iter().filter(|job| !job.is_started())
    }

    pub fn report_lines(&self) -> Vec<String> {
        fn listed<'a>(jobs: impl Iterator<Item = &'a LiveJob>) -> String {
            jobs.map(LiveJob::summary).collect::<Vec<_>>().join(", ")
        }
        let mut lines = Vec::new();
        let stopped = listed(self.stopped());
        if !stopped.is_empty() {
            lines.push(format!("Stopped: {stopped}."));
        }
        let cancelled = listed(self.cancelled());
        if !cancelled.is_empty() {
            lines.push(format!("Cancelled: {cancelled}."));
        }
        if !self.retiring_branches.is_empty() {
            let branches: Vec<String> = self
                .retiring_branches
                .iter()
                .map(|branch| format!("`{branch}`"))
                .collect();
            lines.push(format!(
                "Retiring in the background: {}. A branch other work still uses, or whose commits have not landed on a merged or done resolution, is kept.",
                branches.join(", ")
            ));
        }
        if let Some(error) = &self.branches_unlisted {
            lines.push(format!(
                "Branches: could not be listed ({error}); teardown still retires them."
            ));
        }
        lines
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolutionRefusal {
    Rejected(String),
    UnresolvedChildren(Vec<String>),
}

impl std::fmt::Display for ResolutionRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Rejected(message) => write!(f, "{message}"),
            Self::UnresolvedChildren(children) => write!(
                f,
                "Refusing to mark this issue done: these direct child issues are unresolved:\n  {}",
                children.join("\n  ")
            ),
        }
    }
}

impl From<String> for ResolutionRefusal {
    fn from(message: String) -> Self {
        Self::Rejected(message)
    }
}

pub(crate) async fn unresolved_direct_children(
    db: &LocalDb,
    issue_id: &str,
) -> Result<Vec<String>, String> {
    let id = issue_id.to_owned();
    db.read(move |conn| {
        let id = id.clone();
        Box::pin(async move {
            let mut children = direct_children_conn(conn, std::slice::from_ref(&id)).await?;
            Ok(children
                .remove(&id)
                .into_iter()
                .flatten()
                .filter(|child| !child.status.is_finished())
                .map(|child| {
                    format!(
                        "cairn://p/{}/{}: {} ({})",
                        child.project_key, child.number, child.title, child.status
                    )
                })
                .collect())
        })
    })
    .await
    .map_err(|error| format!("Failed to check direct child issues: {error}"))
}

pub(crate) async fn check_done_children(
    db: &LocalDb,
    issue_id: &str,
) -> Result<(), ResolutionRefusal> {
    let children = unresolved_direct_children(db, issue_id).await?;
    if children.is_empty() {
        Ok(())
    } else {
        Err(ResolutionRefusal::UnresolvedChildren(children))
    }
}

pub async fn check_resolution(
    orch: &Orchestrator,
    id: &str,
    status: &str,
    duplicate_of: Option<&str>,
    actor: ResolutionActor,
) -> Result<(), ResolutionRefusal> {
    if let Some(owner_id) = duplicate_of {
        if status != "closed" {
            return Err(ResolutionRefusal::Rejected(format!(
                "duplicate_of closes the issue as a duplicate, so it goes with status \"closed\" (or no status), not \"{status}\"."
            )));
        }
        let db = cairn_core_base::issues::queries::owning_db_for_issue(&orch.db, id)
            .await
            .map_err(|error| error.to_string())?;
        let (id, owner_id) = (id.to_string(), owner_id.to_string());
        db.read(move |conn| {
            Box::pin(async move { super::duplicates::check_conn(conn, &id, &owner_id).await })
        })
        .await
        .map_err(|error| error.to_string())?
        .map_err(ResolutionRefusal::Rejected)?;
    }
    match status {
        "merged" | "closed" | "done" => {}
        "backlog" => return Ok(()),
        _ => return Err(unsettable_status_refusal(status)),
    }

    if status == "merged" && matches!(actor, ResolutionActor::Agent) {
        if let Some((project_key, number)) = open_merge_request_for_issue(orch, id).await? {
            return Err(ResolutionRefusal::Rejected(format!(
                "Refusing to mark {project_key}/{number} merged: it still has an OPEN pull request. Setting status=merged records a resolution WITHOUT merging the PR — it strands the branch's commits and auto-closes the PR unmerged. Merge through the PR instead:\n  write({{changes:[{{target:\"cairn://p/{project_key}/{number}/1/builder/create-pr\",mode:\"patch\",payload:{{action:\"merge\"}}}}]}})\nThat merge resolves this issue for you. If the PR was already merged on GitHub, refresh it instead with payload:{{action:\"refresh\"}}: a refresh that finds GitHub's merge records it and resolves this issue as merged."
            )));
        }
    }

    if status == "done" {
        if let Some((project_key, number)) = open_merge_request_for_issue(orch, id).await? {
            return Err(ResolutionRefusal::Rejected(format!(
                "Refusing to mark {project_key}/{number} done: it has an OPEN pull request, and `done` means the work succeeded without landing code. Merge the PR (which resolves the issue merged) or close it first."
            )));
        }
        let db = cairn_core_base::issues::queries::owning_db_for_issue(&orch.db, id)
            .await
            .map_err(|error| error.to_string())?;
        check_done_children(&db, id).await?;
        if let Some(report) = crate::execution::report_resolution::pending_report(&db, id).await? {
            return Err(ResolutionRefusal::Rejected(format!(
                "Refusing to mark this issue done: its report {} ({}) is waiting for confirmation. Confirm the artifact instead, and the confirmation resolves the issue done:\n  write({{changes:[{{target:\"{}\",mode:\"patch\",payload:{{confirmed:true}}}}]}})",
                report.title, report.artifact_uri, report.artifact_uri
            )));
        }
    }

    Ok(())
}

pub async fn update_status(
    orch: &Orchestrator,
    id: &str,
    status: &str,
    actor: ResolutionActor,
) -> Result<StatusUpdate, ResolutionRefusal> {
    let requested_at_ms = chrono::Utc::now().timestamp_millis();
    update_status_under(orch, id, status, actor, None, None, requested_at_ms, None).await
}

pub async fn update_status_from_remote(
    orch: &Orchestrator,
    id: &str,
    status: &str,
    appearance: &AppearanceSnapshot,
) -> Result<StatusUpdate, ResolutionRefusal> {
    let requested_at_ms = chrono::Utc::now().timestamp_millis();
    update_status_under(
        orch,
        id,
        status,
        ResolutionActor::User,
        None,
        None,
        requested_at_ms,
        Some(appearance),
    )
    .await
}

pub async fn close_as_duplicate(
    orch: &Orchestrator,
    id: &str,
    owner_id: &str,
    actor: ResolutionActor,
) -> Result<StatusUpdate, ResolutionRefusal> {
    let requested_at_ms = chrono::Utc::now().timestamp_millis();
    update_status_under(
        orch,
        id,
        "closed",
        actor,
        None,
        Some(owner_id),
        requested_at_ms,
        None,
    )
    .await
}

pub async fn resolve_status_held(
    orch: &Orchestrator,
    id: &str,
    status: &str,
    actor: ResolutionActor,
    guard: &crud::IssueResolutionGuard,
) -> Result<StatusUpdate, ResolutionRefusal> {
    let requested_at_ms = chrono::Utc::now().timestamp_millis();
    resolve_status_held_requested_at(orch, id, status, actor, guard, requested_at_ms).await
}

pub(crate) async fn resolve_status_held_requested_at(
    orch: &Orchestrator,
    id: &str,
    status: &str,
    actor: ResolutionActor,
    guard: &crud::IssueResolutionGuard,
    requested_at_ms: i64,
) -> Result<StatusUpdate, ResolutionRefusal> {
    if !matches!(status, "merged" | "closed" | "done") {
        return Err(unsettable_status_refusal(status));
    }
    update_status_under(
        orch,
        id,
        status,
        actor,
        Some(guard),
        None,
        requested_at_ms,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn update_status_under(
    orch: &Orchestrator,
    id: &str,
    status: &str,
    actor: ResolutionActor,
    held: Option<&crud::IssueResolutionGuard>,
    duplicate_of: Option<&str>,
    requested_at_ms: i64,
    appearance: Option<&AppearanceSnapshot>,
) -> Result<StatusUpdate, ResolutionRefusal> {
    let is_terminal_state = matches!(status, "merged" | "closed" | "done");

    let _duplicate_graph = match duplicate_of {
        Some(_) => Some(super::duplicates::GRAPH.lock().await),
        None => None,
    };
    check_resolution(orch, id, status, duplicate_of, actor).await?;

    let owning_db = cairn_core_base::issues::queries::owning_db_for_issue(&orch.db, id)
        .await
        .map_err(|e| e.to_string())?;

    let mut update = StatusUpdate::default();
    let mut resolved_generation = None;
    match status {
        "merged" | "closed" | "done" => {
            let resolution = match status {
                "merged" => Resolution::Merged,
                "closed" => Resolution::Closed,
                _ => Resolution::Done,
            };
            let report = match held {
                Some(guard) => {
                    if !guard.covers(&owning_db, id) {
                        return Err(format!(
                            "the resolution hold held for {id} is not the hold of its owning \
                             database; nothing was resolved"
                        )
                        .into());
                    }
                    let response_run =
                        cairn_core_base::merge_requests::resolution::merge_response_run();
                    resolve_terminal_locked(
                        orch,
                        &owning_db,
                        id,
                        resolution,
                        duplicate_of,
                        StopFailure::Refuses,
                        response_run.as_deref(),
                        None,
                        requested_at_ms,
                        guard,
                    )
                    .await?
                }
                None if duplicate_of.is_some() => {
                    let guard = crud::lock_resolution(&owning_db, id).await;
                    let response_run =
                        cairn_core_base::merge_requests::resolution::merge_response_run();
                    resolve_terminal_locked(
                        orch,
                        &owning_db,
                        id,
                        resolution,
                        duplicate_of,
                        StopFailure::Refuses,
                        response_run.as_deref(),
                        None,
                        requested_at_ms,
                        &guard,
                    )
                    .await?
                }
                None => {
                    let guard = crud::lock_resolution(&owning_db, id).await;
                    let response_run =
                        cairn_core_base::merge_requests::resolution::merge_response_run();
                    resolve_terminal_locked_recording(
                        orch,
                        &owning_db,
                        id,
                        resolution,
                        None,
                        StopFailure::Refuses,
                        response_run.as_deref(),
                        None,
                        requested_at_ms,
                        &guard,
                        appearance,
                    )
                    .await?
                }
            };
            if report.repeat {
                return Ok(update);
            }
            resolved_generation = report.generation;
            update.settled = report.settled;
        }
        "backlog" => {
            crud::unresolve_recording(&owning_db, &*orch.services.clock, id, appearance)
                .await
                .map_err(|e| e.to_string())?;
            let mut changes =
                crate::notify::job_db_changes_for_issue(&owning_db, id, "update").await;
            changes.extend(
                crate::notify::execution_db_changes_for_issue(&owning_db, id, "update").await,
            );
            for change in changes {
                let _ = orch.services.emitter.emit("db-change", change);
            }
        }
        _ => return Err(unsettable_status_refusal(status)),
    }

    let issue = crud::get(&owning_db, id)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("Issue not found after status update: {id}"))?;
    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::issue_db_change(&issue, "update"),
    );
    orch.invalidate_sidebar_active_issues();

    if !is_terminal_state {
        orch.wake_for_issue(id).await;
    }

    if let (true, Some(generation)) = (is_terminal_state, resolved_generation) {
        let orch_clone = orch.clone();
        let issue_id = id.to_string();
        let status_label = status.to_string();
        let reason = match status {
            "merged" => crate::execution::teardown::TeardownReason::Merged,
            "done" => crate::execution::teardown::TeardownReason::Done,
            _ => crate::execution::teardown::TeardownReason::Discarded,
        };
        match crate::execution::teardown::issue_branches(&owning_db, id).await {
            Ok(branches) => update.retiring_branches = branches,
            Err(error) => {
                log::warn!("Could not list the branches of resolved issue {id}: {error}");
                update.branches_unlisted = Some(error);
            }
        }

        cairn_common::task::spawn(async move {
            log::info!(
                "Starting background worktree teardown for issue {} (status: {})",
                issue_id,
                status_label
            );

            if let Err(error) = crate::execution::teardown::cleanup_issue_jobs(
                &orch_clone,
                crate::execution::teardown::TeardownScope::Issue {
                    issue_id,
                    generation,
                },
                reason,
            )
            .await
            {
                log::warn!("Worktree teardown for issue failed: {}", error);
            }
        });
    }

    Ok(update)
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SettlementOutcome {
    Stopped,
    Cancelled,
    AlreadySettled,
    CleanupPending,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SettlementResource {
    pub uri: String,
    pub outcome: SettlementOutcome,
    pub diagnostic: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SettlementReport {
    pub resolution: Resolution,
    pub resources: Vec<SettlementResource>,
    #[serde(skip)]
    pub settled: Vec<LiveJob>,
    #[serde(skip)]
    pub lanes: Option<LaneSnapshot>,
    #[serde(skip)]
    pub repeat: bool,
    #[serde(skip)]
    pub generation: Option<i64>,
}

impl SettlementReport {
    pub fn new(resolution: Resolution) -> Self {
        Self {
            resolution,
            resources: Vec::new(),
            settled: Vec::new(),
            lanes: None,
            repeat: false,
            generation: None,
        }
    }

    pub fn pending(
        uri: impl Into<String>,
        resolution: Resolution,
        diagnostic: impl Into<String>,
    ) -> Self {
        Self {
            resolution,
            resources: vec![SettlementResource {
                uri: uri.into(),
                outcome: SettlementOutcome::CleanupPending,
                diagnostic: Some(diagnostic.into()),
            }],
            settled: Vec::new(),
            lanes: None,
            repeat: false,
            generation: None,
        }
    }

    pub fn has_pending(&self) -> bool {
        self.resources
            .iter()
            .any(|resource| resource.outcome == SettlementOutcome::CleanupPending)
    }

    fn refusal(&self) -> ResolutionRefusal {
        ResolutionRefusal::Rejected(format!(
            "This issue was left unresolved because its live work could not be stopped: {self}. Nothing was resolved; work that stopped successfully may already be archived. Send the same write again once the remaining work can stop."
        ))
    }
}

impl std::fmt::Display for SettlementReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.resources.is_empty() {
            return write!(f, "No live work required settlement.");
        }
        writeln!(f, "Resolution settlement:")?;
        for resource in &self.resources {
            let outcome = match resource.outcome {
                SettlementOutcome::Stopped => "stopped",
                SettlementOutcome::Cancelled => "cancelled",
                SettlementOutcome::AlreadySettled => "already settled",
                SettlementOutcome::CleanupPending => "cleanup pending",
            };
            write!(f, "- {}: {outcome}", resource.uri)?;
            if let Some(diagnostic) = &resource.diagnostic {
                write!(f, " ({diagnostic})")?;
            }
            writeln!(f)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopFailure {
    Refuses,
    Escalates,
}

pub async fn resolve_terminal(
    orch: &Orchestrator,
    owning_db: &LocalDb,
    issue_id: &str,
    resolution: Resolution,
    on_stop_failure: StopFailure,
) -> Result<SettlementReport, ResolutionRefusal> {
    let requested_at_ms = chrono::Utc::now().timestamp_millis();
    resolve_terminal_requested_at(
        orch,
        owning_db,
        issue_id,
        resolution,
        on_stop_failure,
        requested_at_ms,
    )
    .await
}

pub(crate) async fn resolve_terminal_requested_at(
    orch: &Orchestrator,
    owning_db: &LocalDb,
    issue_id: &str,
    resolution: Resolution,
    on_stop_failure: StopFailure,
    requested_at_ms: i64,
) -> Result<SettlementReport, ResolutionRefusal> {
    let response_run = cairn_core_base::merge_requests::resolution::merge_response_run();
    resolve_terminal_preserving_run(
        orch,
        owning_db,
        issue_id,
        resolution,
        on_stop_failure,
        response_run.as_deref(),
        requested_at_ms,
    )
    .await
}

// WHY: PR refresh can reach this cascade; erase the future so PR readers do not embed its cleanup state.
pub(crate) fn resolve_terminal_preserving_run<'a>(
    orch: &'a Orchestrator,
    owning_db: &'a LocalDb,
    issue_id: &'a str,
    resolution: Resolution,
    on_stop_failure: StopFailure,
    response_run_id: Option<&'a str>,
    requested_at_ms: i64,
) -> std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<SettlementReport, ResolutionRefusal>> + Send + 'a>,
> {
    Box::pin(async move {
        let guard = crud::lock_resolution(owning_db, issue_id).await;
        resolve_terminal_locked(
            orch,
            owning_db,
            issue_id,
            resolution,
            None,
            on_stop_failure,
            response_run_id,
            None,
            requested_at_ms,
            &guard,
        )
        .await
    })
}

#[allow(clippy::too_many_arguments)]
pub fn resolve_terminal_locked<'a>(
    orch: &'a Orchestrator,
    owning_db: &'a LocalDb,
    issue_id: &'a str,
    resolution: Resolution,
    duplicate_of: Option<&'a str>,
    on_stop_failure: StopFailure,
    response_run_id: Option<&'a str>,
    expected_generation: Option<i64>,
    requested_at_ms: i64,
    guard: &'a crud::IssueResolutionGuard,
) -> std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<SettlementReport, ResolutionRefusal>> + Send + 'a>,
> {
    resolve_terminal_locked_recording(
        orch,
        owning_db,
        issue_id,
        resolution,
        duplicate_of,
        on_stop_failure,
        response_run_id,
        expected_generation,
        requested_at_ms,
        guard,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn resolve_terminal_locked_recording<'a>(
    orch: &'a Orchestrator,
    owning_db: &'a LocalDb,
    issue_id: &'a str,
    resolution: Resolution,
    duplicate_of: Option<&'a str>,
    on_stop_failure: StopFailure,
    response_run_id: Option<&'a str>,
    expected_generation: Option<i64>,
    requested_at_ms: i64,
    guard: &'a crud::IssueResolutionGuard,
    appearance: Option<&'a AppearanceSnapshot>,
) -> std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<SettlementReport, ResolutionRefusal>> + Send + 'a>,
> {
    Box::pin(async move {
        assert!(guard.covers(owning_db, issue_id));
        if let Some(expected) = expected_generation {
            let current = owning_db
                .query_opt_i64(
                    "SELECT resolution_generation FROM issues WHERE id = ?1",
                    params![issue_id],
                )
                .await
                .map_err(|error| error.to_string())?;
            if current != Some(expected) {
                return Ok(SettlementReport::new(resolution));
            }
        }
        if let Some(owner_id) = duplicate_of {
            let (id, owner) = (issue_id.to_string(), owner_id.to_string());
            let checked = owning_db
                .read(move |conn| {
                    let (id, owner) = (id.clone(), owner.clone());
                    Box::pin(async move { super::duplicates::check_conn(conn, &id, &owner).await })
                })
                .await
                .map_err(|error| error.to_string())?;
            if let Err(refusal) = checked {
                return Err(ResolutionRefusal::Rejected(refusal));
            }
        }
        if duplicate_of.is_none() {
            let status = owning_db
                .query_opt_text("SELECT status FROM issues WHERE id = ?1", params![issue_id])
                .await
                .map_err(|error| error.to_string())?;
            if status.as_deref() == Some(resolution.status()) {
                return Ok(settle_repeat(orch, owning_db, issue_id, resolution, guard).await);
            }
        }
        let issue_uri = issue_uri_of(owning_db, issue_id).await;
        let mut report = SettlementReport::new(resolution);
        let mut steps = SettlementTimings::default();
        let live_work = match steps
            .time(
                "census",
                settlement_step(issue_id, "live-work census", || {
                    live_work_for_issue(orch, issue_id)
                }),
            )
            .await
        {
            Ok(live_work) => live_work,
            Err(error) => {
                report.resources.extend(
                    SettlementReport::pending(
                        issue_uri.clone(),
                        resolution,
                        format!("Live-work census failed: {error}"),
                    )
                    .resources,
                );
                if on_stop_failure == StopFailure::Refuses {
                    return Err(report.refusal());
                }
                Vec::new()
            }
        };
        let before_row = steps
            .time(
                "end live work before the row",
                settlement_step(issue_id, "end live work before the row", || {
                    settle_live_work_before_row(
                        orch,
                        owning_db,
                        issue_id,
                        &issue_uri,
                        &live_work,
                        resolution,
                        response_run_id,
                    )
                }),
            )
            .await;
        report.resources.extend(before_row.pending);
        if report.has_pending() && on_stop_failure == StopFailure::Refuses {
            return Err(report.refusal());
        }
        let in_flight_jobs = before_row.in_flight_jobs;
        let live_jobs = live_work.len();
        report.settled = live_work;

        if let Err(error) = steps
            .time(
                "release dev instances",
                settlement_step(issue_id, "release dev instances", || {
                    crate::execution::teardown::release_issue_dev_instances(orch, issue_id)
                }),
            )
            .await
        {
            report.resources.extend(
                SettlementReport::pending(
                    issue_uri.clone(),
                    resolution,
                    format!("Dev-instance teardown was not verified: {error}"),
                )
                .resources,
            );
            if on_stop_failure == StopFailure::Refuses {
                return Err(report.refusal());
            }
        }

        // WHY: Publishers check authority under this same lock. Lock the row write, not process stops or teardown.
        let revocation = match steps
            .time(
                "publication revocation store lock",
                settlement_step(issue_id, "publication revocation store lock", || {
                    revocation_store_lock(orch, owning_db, issue_id)
                }),
            )
            .await
        {
            Ok(revocation) => revocation,
            Err(error) => {
                report.resources.extend(SettlementReport::pending(
                issue_uri.clone(), resolution,
                format!("Resolution recording pending: could not order publication revocation: {error}"),
            ).resources);
                return if on_stop_failure == StopFailure::Refuses {
                    Err(report.refusal())
                } else {
                    Ok(report)
                };
            }
        };
        let device_id = orch.anon_device_manager.device_id();
        let resolved = steps
            .time(
                "record resolution",
                settlement_step(issue_id, "record resolution", || {
                    crud::resolve_recording_appearance(
                        owning_db,
                        &*orch.services.clock,
                        issue_id,
                        resolution,
                        duplicate_of,
                        &device_id,
                        appearance,
                    )
                }),
            )
            .await;
        let row_recorded_at_ms = chrono::Utc::now().timestamp_millis();
        drop(revocation);
        let crud::ResolveOutcome {
            closed_sessions,
            became_terminal,
            criteria_nudges,
        } = match resolved {
            Ok(outcome) => outcome,
            Err(error) => {
                report.resources.extend(
                    SettlementReport::pending(
                        issue_uri.clone(),
                        resolution,
                        format!("Resolution recording pending: {error}"),
                    )
                    .resources,
                );
                return if on_stop_failure == StopFailure::Refuses {
                    Err(report.refusal())
                } else {
                    Ok(report)
                };
            }
        };
        #[cfg(any(test, feature = "test-utils"))]
        if tail_cut::take(owning_db, issue_id) {
            return Ok(report);
        }

        let run_requests = settle_run_requests(orch, owning_db, issue_id, &issue_uri).await;
        if let Err(error) = &run_requests {
            report.resources.extend(
                SettlementReport::pending(
                    issue_uri.clone(),
                    resolution,
                    format!("Run request reconciliation pending: {error}"),
                )
                .resources,
            );
        }

        if let Ok(Some(issue)) = crud::get(owning_db, issue_id).await {
            let _ = orch.services.emitter.emit(
                "db-change",
                crate::notify::issue_db_change(&issue, "update"),
            );
        }
        orch.invalidate_sidebar_active_issues();
        if !criteria_nudges.is_empty() {
            cairn_attention::wakes::metrics::nudge_all(
                &crate::attention_host::measurements(orch),
                criteria_nudges,
            );
        }
        match crate::orchestrator::wakes::hand_off_child_attention(owning_db, issue_id).await {
            Ok(handoff) => {
                cairn_attention::wakes::metrics::nudge_all(
                    &crate::attention_host::measurements(orch),
                    handoff
                        .woken
                        .into_iter()
                        .map(|owner| (owner, crate::messages::queued::DeliveryUrgency::Queue))
                        .collect(),
                );
                for child in handoff.reviews_owed {
                    crate::orchestrator::lifecycle::evaluate_review_readiness(orch, &child).await;
                }
            }
            Err(error) => log::warn!("{issue_uri}: child attention was not handed off: {error}"),
        }
        crate::execution::gates::sweep::notify_gate_evidence_changed();
        settle_measures(orch, resolution, &issue_uri).await;
        let mut teardown = before_row.teardown;
        for session in &closed_sessions {
            if let Some(run) = orch.process_state.find_process_by_session(session) {
                if response_run_id != Some(run.as_str())
                    && !orch.resolution_responses.lock().unwrap().contains_key(&run)
                    && !teardown.contains(&run)
                {
                    teardown.push(run);
                }
            }
        }
        let failures = steps
            .time(
                "end finished work after the row",
                settlement_step(issue_id, "end finished work after the row", || {
                    end_runs_off_the_runtime(orch, teardown, resolution)
                }),
            )
            .await;
        for (run, error) in failures {
            report.resources.extend(
                SettlementReport::pending(
                    issue_uri.clone(),
                    resolution,
                    format!("Process cleanup pending for run {run}: {error}"),
                )
                .resources,
            );
        }
        for job in &before_row.archived {
            report.resources.push(SettlementResource {
                uri: settlement_uri_for_job(owning_db, job).await,
                outcome: SettlementOutcome::Cancelled,
                diagnostic: None,
            });
        }

        let check_followups = cancel_resolved_checks(orch, owning_db, issue_id, resolution).await;

        let left_on_closed_sessions =
            settlement_step(issue_id, "work left on closed sessions", || {
                settle_work_left_on_closed_sessions(
                    orch,
                    owning_db,
                    &closed_sessions,
                    &issue_uri,
                    resolution,
                    response_run_id,
                )
            })
            .await;
        let closed_sessions_settled =
            still_pending(&left_on_closed_sessions, "work left on closed sessions");
        report.resources.extend(left_on_closed_sessions);

        let projected = steps
            .time(
                "job projection",
                settlement_step(issue_id, "job projection", || {
                    settle_job_projection_for_issue(orch, owning_db, issue_id)
                }),
            )
            .await;
        let generations_ended = end_profile_generations(orch, issue_id).await;

        let resources = steps
            .time(
                "issue resources",
                settlement_step(issue_id, "issue resources", || {
                    crate::execution::teardown::settle_issue_resources_timed(
                        orch, owning_db, issue_id, resolution,
                    )
                }),
            )
            .await;
        for (step, ms) in resources.steps {
            steps.steps.push((format!("issue resources: {step}"), ms));
        }
        report.resources.extend(resources.resources);
        let announced = if became_terminal {
            announce_resolution(orch, owning_db, issue_id, &report).await
        } else {
            Ok(())
        };
        nudge_after_settlement(orch, issue_id).await;
        let followed_up = check_followups.finish().await;
        report.generation = current_generation(owning_db, issue_id).await;
        match (
            all_settled([
                run_requests,
                closed_sessions_settled,
                projected,
                generations_ended,
                announced,
                followed_up,
            ]),
            report.generation,
        ) {
            (Ok(()), Some(generation)) => mark_tail_settled(owning_db, issue_id, generation).await,
            (Ok(()), None) => {}
            (Err(error), _) => log::warn!(
                "The settlement tail of issue {issue_id} is left to the reconcile pass: {error}"
            ),
        }

        record_resolution_settled(
            orch,
            issue_id,
            resolution,
            ResolutionLatency {
                requested_at_ms,
                row_recorded_at_ms,
                live_jobs,
                in_flight_jobs,
            },
            steps,
        );
        Ok(report)
    })
}

async fn settle_repeat(
    orch: &Orchestrator,
    db: &LocalDb,
    issue_id: &str,
    resolution: Resolution,
    guard: &crud::IssueResolutionGuard,
) -> SettlementReport {
    let now_ms = chrono::Utc::now().timestamp_millis();
    let owed = crate::execution::teardown::settle_owed(orch, db, issue_id, now_ms, guard).await;
    log::debug!(
        "repeat resolution of issue {issue_id} ({}) owed={} pending={:?}",
        resolution.status(),
        owed.owed,
        owed.pending
    );
    let mut report = SettlementReport::new(resolution);
    report.resources = owed.resources;
    if !owed.unsettled.is_empty() {
        report.resources.extend(
            SettlementReport::pending(
                issue_uri_of(db, issue_id).await,
                resolution,
                owed.unsettled.join("; "),
            )
            .resources,
        );
    }
    report.repeat = true;
    report.generation = current_generation(db, issue_id).await;
    report
}

async fn current_generation(db: &LocalDb, issue_id: &str) -> Option<i64> {
    db.query_opt_i64(
        "SELECT resolution_generation FROM issues WHERE id = ?1",
        params![issue_id],
    )
    .await
    .ok()
    .flatten()
}

async fn issue_uri_of(db: &LocalDb, issue_id: &str) -> String {
    db.query_opt_text(
        "SELECT 'cairn://p/' || p.key || '/' || i.number FROM issues i
         JOIN projects p ON p.id = i.project_id WHERE i.id = ?1",
        params![issue_id],
    )
    .await
    .ok()
    .flatten()
    .unwrap_or_else(|| "cairn://".to_string())
}

async fn settle_measures(orch: &Orchestrator, resolution: Resolution, issue_uri: &str) {
    cairn_attention::wakes::metrics::wake_scheduler();
    if resolution != Resolution::Merged {
        if let Err(error) = cairn_attention::wakes::measures::settle_closed_issue(
            &crate::attention_host::measurements(orch),
            issue_uri,
        )
        .await
        {
            log::warn!("Could not settle pending measurements for {issue_uri}: {error}");
        }
    }
}

struct CheckFollowups {
    failed: Vec<String>,
    running: Vec<tokio::task::JoinHandle<Result<(), String>>>,
}

impl CheckFollowups {
    async fn finish(self) -> Result<(), String> {
        let mut failed = self.failed;
        for handle in self.running {
            match handle.await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => failed.push(error),
                Err(error) => failed.push(format!("a check follow-up did not finish: {error}")),
            }
        }
        if failed.is_empty() {
            Ok(())
        } else {
            Err(failed.join("; "))
        }
    }
}

async fn cancel_resolved_checks(
    orch: &Orchestrator,
    db: &LocalDb,
    issue_id: &str,
    resolution: Resolution,
) -> CheckFollowups {
    let mut followups = Vec::new();
    let mut failed = Vec::new();
    if let Err(error) = settlement_step(issue_id, "cancel turn-end checks", || {
        crate::execution::checks_turn_end::cancel_turn_end_checks_for_issue(orch, db, issue_id)
    })
    .await
    {
        failed.push(error);
    }
    if let Err(error) = settlement_step(issue_id, "cancel handoff checks", || {
        crate::execution::checks::handoff::cancel_for_issue(orch, db, issue_id, resolution)
    })
    .await
    {
        failed.push(error);
    }
    match db
        .query_opt_text(
            "SELECT project_id FROM main_incidents WHERE issue_id=?1 LIMIT 1",
            (issue_id.to_string(),),
        )
        .await
    {
        Ok(Some(project)) => {
            let orch = orch.clone();
            followups.push(cairn_common::task::spawn(async move {
                crate::execution::checks_base_compile::recheck_compile_holds(
                    &orch,
                    Some(&project),
                    None,
                )
                .await
            }));
        }
        Ok(None) => {}
        Err(error) => {
            failed.push(format!(
                "the issue's main incidents are unreadable, so its compile holds were not rechecked: {error}"
            ));
        }
    }
    let edge_orch = orch.clone();
    let issue_id = issue_id.to_string();
    followups.push(cairn_common::task::spawn(async move {
        crate::orchestrator::wakes::route_checks_settled_edges_for_issue(&edge_orch, &issue_id)
            .await
    }));
    CheckFollowups {
        failed,
        running: followups,
    }
}

async fn end_profile_generations(orch: &Orchestrator, issue_id: &str) -> Result<(), String> {
    settlement_step(issue_id, "profile generations", || {
        crate::orchestrator::inference_generate::issue_resolved(orch, issue_id)
    })
    .await
    .map(|_| ())
    .map_err(|error| {
        log::warn!("Ending the profile generations of resolved issue {issue_id} failed: {error}");
        format!("the profile generations did not end: {error}")
    })
}

fn all_settled<const N: usize>(steps: [Result<(), String>; N]) -> Result<(), String> {
    let failed: Vec<String> = steps.into_iter().filter_map(Result::err).collect();
    if failed.is_empty() {
        Ok(())
    } else {
        Err(failed.join("; "))
    }
}

async fn nudge_after_settlement(orch: &Orchestrator, issue_id: &str) {
    crate::execution::gates::sweep::notify_gate_evidence_changed();
    if let Err(error) = settlement_step(issue_id, "queue settlement", || {
        crate::execution::queue::settle(orch)
    })
    .await
    {
        log::warn!("Queue settlement after issue resolution failed: {error}");
    }
    orch.notify_tenet_evidence();
}

async fn mark_tail_settled(db: &LocalDb, issue_id: &str, generation: i64) {
    if let Err(error) =
        crate::execution::resolution_cleanups::mark_tail_settled(db, issue_id, generation).await
    {
        log::warn!(
            "Could not mark the settlement tail of issue {issue_id} settled; the reconcile pass \
             runs it again: {error}"
        );
    }
}

pub(crate) async fn finish_owed_tail(
    orch: &Orchestrator,
    db: &LocalDb,
    issue_id: &str,
    resolution: Resolution,
) -> Result<(), String> {
    let issue_uri = issue_uri_of(db, issue_id).await;
    let run_requests = settle_run_requests(orch, db, issue_id, &issue_uri).await;
    crate::execution::gates::sweep::notify_gate_evidence_changed();
    settle_measures(orch, resolution, &issue_uri).await;
    let check_followups = cancel_resolved_checks(orch, db, issue_id, resolution).await;
    let closed_sessions = match jobs_left_on_closed_sessions(db, issue_id).await {
        Ok(jobs) => {
            let stopped = stop_jobs_left_on_closed_sessions(orch, db, jobs, resolution, None).await;
            still_pending(&stopped, "work left on closed sessions")
        }
        Err(error) => {
            log::warn!(
                "Closed-session live-work census of resolved issue {issue_id} failed: {error}"
            );
            Err(format!("the closed-session census failed: {error}"))
        }
    };
    let projected = settle_job_projection_for_issue(orch, db, issue_id).await;
    let generations_ended = end_profile_generations(orch, issue_id).await;
    let announced = if resolution_announced(db, issue_id, &issue_uri, resolution).await {
        Ok(())
    } else {
        announce_resolution(orch, db, issue_id, &SettlementReport::new(resolution)).await
    };
    nudge_after_settlement(orch, issue_id).await;
    let followed_up = check_followups.finish().await;
    all_settled([
        run_requests,
        closed_sessions,
        projected,
        generations_ended,
        announced,
        followed_up,
    ])
}

async fn settle_run_requests(
    orch: &Orchestrator,
    db: &LocalDb,
    issue_id: &str,
    issue_uri: &str,
) -> Result<(), String> {
    crate::operator_requests::resolution::reconcile(orch, db, issue_id, issue_uri)
        .await
        .map(|_| ())
}

fn still_pending(resources: &[SettlementResource], what: &str) -> Result<(), String> {
    let pending: Vec<String> = resources
        .iter()
        .filter(|resource| resource.outcome == SettlementOutcome::CleanupPending)
        .map(|resource| match &resource.diagnostic {
            Some(diagnostic) => format!("{}: {diagnostic}", resource.uri),
            None => resource.uri.clone(),
        })
        .collect();
    if pending.is_empty() {
        Ok(())
    } else {
        Err(format!("{what} is still pending: {}", pending.join(", ")))
    }
}

async fn resolution_announced(
    db: &LocalDb,
    issue_id: &str,
    issue_uri: &str,
    resolution: Resolution,
) -> bool {
    let Ok(Some(generation)) = db
        .query_opt_i64(
            "SELECT resolution_generation FROM issues WHERE id = ?1",
            params![issue_id],
        )
        .await
    else {
        return false;
    };
    db.query_opt_i64(
        "SELECT 1 FROM attention_pushes WHERE \"key\" = ?1 AND fingerprint LIKE ?2 LIMIT 1",
        params![
            format!("resolved:{issue_uri}"),
            format!("status:{}:%:{generation}", resolution.status())
        ],
    )
    .await
    .ok()
    .flatten()
    .is_some()
}

#[doc(hidden)]
pub async fn jobs_left_on_closed_sessions(
    db: &LocalDb,
    issue_id: &str,
) -> Result<Vec<String>, String> {
    let job_ids = crate::execution::teardown::issue_resource_jobs(db, issue_id).await?;
    crate::execution::teardown::rows_for_jobs(
        db,
        concat!(
            "SELECT DISTINCT t.job_id FROM turns t JOIN sessions s ON s.id = t.session_id
          WHERE t.job_id IN ({jobs}) AND s.status = 'closed'
            AND ",
            cairn_db::live_turn_sql!("t"),
            ""
        ),
        &job_ids,
        |row| row.text(0),
    )
    .await
}

#[derive(Default)]
struct SettlementTimings {
    steps: Vec<(String, u64)>,
}

impl SettlementTimings {
    async fn time<T>(
        &mut self,
        step: &'static str,
        work: impl std::future::Future<Output = T>,
    ) -> T {
        let started = std::time::Instant::now();
        let output = work.await;
        self.steps
            .push((step.to_string(), started.elapsed().as_millis() as u64));
        output
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod tail_cut {
    use cairn_core_base::storage::LocalDb;
    use std::path::PathBuf;
    use std::sync::Mutex;

    static ARMED: Mutex<Vec<(PathBuf, String)>> = Mutex::new(Vec::new());

    pub fn arm(db: &LocalDb, issue_id: &str) {
        ARMED
            .lock()
            .unwrap()
            .push((db.path().to_path_buf(), issue_id.to_string()));
    }

    pub(super) fn take(db: &LocalDb, issue_id: &str) -> bool {
        let mut armed = ARMED.lock().unwrap();
        match armed
            .iter()
            .position(|(path, issue)| path == db.path() && issue == issue_id)
        {
            Some(at) => {
                armed.remove(at);
                true
            }
            None => false,
        }
    }
}

struct ResolutionLatency {
    requested_at_ms: i64,
    row_recorded_at_ms: i64,
    live_jobs: usize,
    in_flight_jobs: usize,
}

fn record_resolution_settled(
    orch: &Orchestrator,
    issue_id: &str,
    resolution: Resolution,
    latency: ResolutionLatency,
    timings: SettlementTimings,
) {
    use cairn_fleet::runner_events::{RunnerEvent, RunnerEventKind};
    let steps: Vec<serde_json::Value> = timings
        .steps
        .iter()
        .map(|(step, ms)| serde_json::json!({"step": step, "ms": ms}))
        .collect();
    orch.fleet.runner_events().record(
        RunnerEvent::new(RunnerEventKind::IssueResolutionSettled).detail(serde_json::json!({
            "issue_id": issue_id,
            "resolution": resolution.status(),
            "requested_at_ms": latency.requested_at_ms,
            "row_recorded_at_ms": latency.row_recorded_at_ms,
            "settled_at_ms": chrono::Utc::now().timestamp_millis(),
            "live_jobs": latency.live_jobs,
            "in_flight_jobs": latency.in_flight_jobs,
            "steps": steps,
        })),
    );
}

#[derive(Default)]
struct BeforeRow {
    pending: Vec<SettlementResource>,
    teardown: Vec<String>,
    archived: Vec<String>,
    in_flight_jobs: usize,
}

async fn settle_live_work_before_row(
    orch: &Orchestrator,
    db: &LocalDb,
    issue_id: &str,
    issue_uri: &str,
    live_work: &[LiveJob],
    resolution: Resolution,
    response_run_id: Option<&str>,
) -> BeforeRow {
    use crate::orchestrator::lifecycle::{
        retain_resolution_responses, revoke_for_resolution, settle_revoked_calls, RevokeRoots,
    };
    let mut outcome = BeforeRow::default();
    if live_work.is_empty() {
        return outcome;
    }
    let roots: Vec<String> = live_work.iter().map(|job| job.id.clone()).collect();
    let revocation = match settlement_step(issue_id, "revoke live work", || {
        revoke_for_resolution(
            orch,
            db,
            &roots,
            RevokeRoots::Archive,
            resolution,
            response_run_id,
        )
    })
    .await
    {
        Ok(revocation) => revocation,
        Err(error) => {
            outcome.pending.push(SettlementResource {
                uri: issue_uri.to_string(),
                outcome: SettlementOutcome::CleanupPending,
                diagnostic: Some(format!("Live work could not be revoked: {error}")),
            });
            return outcome;
        }
    };
    for job in live_work {
        if revocation.not_cancelled.contains(&job.id) {
            outcome.pending.push(SettlementResource {
                uri: settlement_uri_for_job(db, &job.id).await,
                outcome: SettlementOutcome::CleanupPending,
                diagnostic: Some(format!("{} did not reach a cancelled state", job.name)),
            });
        } else {
            outcome.archived.push(job.id.clone());
        }
    }

    let mut ending = Vec::new();
    let mut in_flight_jobs: Vec<String> = Vec::new();
    let response_run = response_run_id.map(str::to_string);
    let settled = {
        let orch = orch.clone();
        let revocation = revocation.clone();
        tokio::task::spawn_blocking(move || {
            let errors =
                settle_revoked_calls(&orch, &revocation, resolution, response_run.as_deref());
            let runs = retain_resolution_responses(
                &orch,
                &revocation,
                resolution,
                response_run.as_deref(),
            );
            (errors, runs)
        })
        .await
    };
    let (call_errors, runs) = match settled {
        Ok(settled) => settled,
        Err(error) => (
            vec![format!("call settlement panicked: {error}")],
            Vec::new(),
        ),
    };
    for error in call_errors {
        outcome.pending.push(SettlementResource {
            uri: issue_uri.to_string(),
            outcome: SettlementOutcome::CleanupPending,
            diagnostic: Some(error),
        });
    }
    for revoked in runs {
        let busy = orch
            .process_state
            .get_occupancy(&revoked.run)
            .is_some_and(|occupancy| {
                !matches!(occupancy, crate::agent_process::process::RunOccupancy::Idle)
            });
        if revoked.in_flight || busy {
            if !in_flight_jobs.contains(&revoked.job) {
                in_flight_jobs.push(revoked.job.clone());
            }
            ending.push(revoked.run);
        } else {
            outcome.teardown.push(revoked.run);
        }
    }
    outcome.in_flight_jobs = in_flight_jobs.len();
    let failures = settlement_step(issue_id, "end in-flight runs", || {
        end_runs_off_the_runtime(orch, ending, resolution)
    })
    .await;
    for (run, error) in failures {
        let job = revocation
            .runs
            .iter()
            .find(|revoked| revoked.run == run)
            .map(|revoked| revoked.job.clone());
        let uri = match &job {
            Some(job) => settlement_uri_for_job(db, job).await,
            None => issue_uri.to_string(),
        };
        let name = job
            .and_then(|job| live_work.iter().find(|live| live.id == job))
            .map_or("agent work", |live| live.name.as_str());
        outcome.pending.push(SettlementResource {
            uri,
            outcome: SettlementOutcome::CleanupPending,
            diagnostic: Some(format!("{name} could not be stopped: {error}")),
        });
    }
    outcome
}

async fn end_runs_off_the_runtime(
    orch: &Orchestrator,
    runs: Vec<String>,
    resolution: Resolution,
) -> Vec<(String, String)> {
    if runs.is_empty() {
        return Vec::new();
    }
    let orch = orch.clone();
    let pending = runs.clone();
    tokio::task::spawn_blocking(move || {
        crate::orchestrator::lifecycle::end_resolution_runs(&orch, &runs, resolution)
    })
    .await
    .unwrap_or_else(|error| {
        pending
            .into_iter()
            .map(|run| (run, format!("process end panicked: {error}")))
            .collect()
    })
}

pub(crate) const SETTLEMENT_STEP_SLOW: std::time::Duration = std::time::Duration::from_secs(5);

pub(crate) const SETTLEMENT_STEP_STUCK: std::time::Duration = std::time::Duration::from_secs(30);

// WHY: Inline step futures and their timers can overflow the Tokio worker stack on the merge path.
pub async fn settlement_step<T, F: std::future::Future<Output = T> + Send>(
    subject: &str,
    step: &str,
    make: impl FnOnce() -> F,
) -> T {
    let started = std::time::Instant::now();
    let mut work = cairn_platform::stack::off_frame(make);
    let output = tokio::select! {
        output = &mut work => output,
        _ = tokio::time::sleep(SETTLEMENT_STEP_STUCK) => {
            log::warn!(
                "settlement_step subject={subject} step={step} still running after {}s",
                SETTLEMENT_STEP_STUCK.as_secs()
            );
            work.await
        }
    };
    let elapsed = started.elapsed();
    if elapsed >= SETTLEMENT_STEP_SLOW {
        log::info!(
            "settlement_step subject={subject} step={step} duration_ms={}",
            elapsed.as_millis()
        );
    } else {
        log::debug!(
            "settlement_step subject={subject} step={step} duration_ms={}",
            elapsed.as_millis()
        );
    }
    output
}

const REVOCATION_LOOKUP_ATTEMPTS: u32 = 3;

async fn revocation_store_lock(
    orch: &Orchestrator,
    db: &LocalDb,
    issue_id: &str,
) -> Result<Option<crate::orchestrator::EdgeHold>, String> {
    revocation_store_lock_with(orch, issue_id, move || async move {
        db.query_opt_text(
            "SELECT p.repo_path FROM issues i JOIN projects p ON p.id = i.project_id
              WHERE i.id = ?1",
            params![issue_id],
        )
        .await
        .map_err(|error| error.to_string())
    })
    .await
}

#[doc(hidden)]
pub async fn revocation_store_lock_with<F, Fut>(
    orch: &Orchestrator,
    issue_id: &str,
    lookup: F,
) -> Result<Option<crate::orchestrator::EdgeHold>, String>
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = Result<Option<String>, String>>,
{
    let mut attempt = 1;
    let repo_path = loop {
        match lookup().await {
            Ok(path) => break path,
            Err(error) if attempt >= REVOCATION_LOOKUP_ATTEMPTS => {
                return Err(format!(
                    "looking up the project of issue {issue_id}: {error}"
                ))
            }
            Err(error) => {
                log::warn!(
                    "Terminal resolution of issue {issue_id}: project lookup failed (attempt \
                     {attempt}), retrying: {error}"
                );
                tokio::time::sleep(std::time::Duration::from_millis(50 * u64::from(attempt))).await;
                attempt += 1;
            }
        }
    };
    let Some(repo_path) = repo_path.filter(|path| !path.trim().is_empty()) else {
        return Ok(None);
    };
    let store =
        cairn_core_base::jj::project_store_dir(&orch.config_dir, std::path::Path::new(&repo_path));
    Ok(Some(
        orch.acquire_jj_store_lock_for_edge(
            &store,
            format!("terminal resolution of issue {issue_id}"),
        )
        .await,
    ))
}

async fn announce_resolution(
    orch: &Orchestrator,
    db: &LocalDb,
    issue_id: &str,
    report: &SettlementReport,
) -> Result<(), String> {
    let ctx = match crate::orchestrator::attention::read_issue_for_attention(db, issue_id).await {
        Ok(ctx) => ctx,
        Err(error) => {
            log::warn!("Could not announce the resolution of issue {issue_id}: {error}");
            return Err(format!("the announcement: {error}"));
        }
    };
    if !ctx.status.is_terminal() {
        return Ok(());
    }
    let mut settlement = report.to_string();
    if ctx.status == crate::models::IssueStatus::Done {
        if let Ok(Some(issue)) = crud::get(db, issue_id).await {
            let line = match (issue.done_title, issue.done_artifact_uri) {
                (Some(title), Some(uri)) => format!("done: {title} ({uri})"),
                (None, Some(uri)) => format!("done: {uri}"),
                _ => "done: no confirmed report".to_string(),
            };
            settlement = if settlement.is_empty() {
                line
            } else {
                format!("{line}\n{settlement}")
            };
        }
    }
    orch.emit_attention_event_recorded(crate::orchestrator::AttentionEvent {
        issue_id: issue_id.to_string(),
        issue_uri: ctx.issue_uri(),
        fact: crate::orchestrator::AttentionFact::Resolved {
            final_status: ctx.status.clone(),
            settlement: Some(settlement),
        },
        attention: ctx.attention,
        status: ctx.status,
        updated_at: ctx.updated_at,
        route_provenance: None,
    })
    .map(|_| ())
    .map_err(|error| format!("the announcement's push: {error}"))
}

async fn settle_job_projection_for_issue(
    orch: &Orchestrator,
    db: &LocalDb,
    issue_id: &str,
) -> Result<(), String> {
    let found = db
        .read(|conn| {
            let issue_id = issue_id.to_string();
            Box::pin(async move {
                let mut executions = Vec::new();
                let mut rows = conn
                    .query(
                        "SELECT id FROM executions WHERE issue_id = ?1",
                        params![issue_id.as_str()],
                    )
                    .await?;
                while let Some(row) = rows.next().await? {
                    executions.push(row.text(0)?);
                }
                drop(rows);
                let mut execution_less = Vec::new();
                let mut rows = conn
                    .query(
                        "SELECT id FROM jobs
                         WHERE issue_id = ?1 AND execution_id IS NULL AND thread_id IS NULL",
                        params![issue_id.as_str()],
                    )
                    .await?;
                while let Some(row) = rows.next().await? {
                    execution_less.push(row.text(0)?);
                }
                Ok((executions, execution_less))
            })
        })
        .await;
    let (executions, execution_less) = match found {
        Ok(found) => found,
        Err(error) => {
            log::warn!("Failed to list jobs to settle on resolved issue {issue_id}: {error}");
            return Err(format!("the job projection's census failed: {error}"));
        }
    };
    let mut failed = Vec::new();
    for execution_id in &executions {
        if let Err(error) =
            crate::execution::advancement::recompute_execution_jobs(orch, execution_id)
        {
            log::warn!(
                "Failed to settle jobs of execution {execution_id} on resolved issue {issue_id}: {error}"
            );
            failed.push(format!("execution {execution_id}: {error}"));
        }
    }
    for job_id in &execution_less {
        if let Err(error) = crate::execution::advancement::recompute_job(orch, job_id) {
            log::warn!("Failed to settle job {job_id} on resolved issue {issue_id}: {error}");
            failed.push(format!("job {job_id}: {error}"));
        }
    }
    if failed.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "the job projection did not settle: {}",
            failed.join(", ")
        ))
    }
}

#[doc(hidden)]
pub async fn settle_work_left_on_closed_sessions(
    orch: &Orchestrator,
    db: &LocalDb,
    closed_sessions: &[String],
    issue_uri: &str,
    resolution: Resolution,
    response_run_id: Option<&str>,
) -> Vec<SettlementResource> {
    let mut resources = Vec::new();
    let mut jobs = Vec::new();
    for session in closed_sessions {
        match jobs_with_live_turns(db, std::slice::from_ref(session)).await {
            Ok(found) => {
                for job in found {
                    if !jobs.contains(&job) {
                        jobs.push(job);
                    }
                }
            }
            Err(error) => resources.push(SettlementResource {
                uri: issue_uri.to_string(),
                outcome: SettlementOutcome::CleanupPending,
                diagnostic: Some(format!("Closed-session live-work census failed: {error}")),
            }),
        }
    }
    resources.extend(
        stop_jobs_left_on_closed_sessions(orch, db, jobs, resolution, response_run_id).await,
    );
    resources
}

async fn stop_jobs_left_on_closed_sessions(
    orch: &Orchestrator,
    db: &LocalDb,
    jobs: Vec<String>,
    resolution: Resolution,
    response_run_id: Option<&str>,
) -> Vec<SettlementResource> {
    let mut resources = Vec::new();
    for job_id in jobs {
        log::warn!(
            "Job {job_id} still held a turn in flight after a terminal resolution closed its session; stopping it now"
        );
        let diagnostic = crate::orchestrator::lifecycle::stop_job_for_resolution_preserving_run(
            orch,
            &job_id,
            resolution,
            response_run_id,
        )
        .err();
        resources.push(SettlementResource {
            uri: settlement_uri_for_job(db, &job_id).await,
            outcome: if diagnostic.is_some() {
                SettlementOutcome::CleanupPending
            } else {
                SettlementOutcome::Cancelled
            },
            diagnostic,
        });
        // WHY: The no-live-run stop path does not cancel routed batches.
        let cancelled = orch
            .fleet
            .cancel_job_requests(&job_id, crate::fleet::resolution_cancel_cause(resolution));
        if cancelled > 0 {
            log::info!(
                "Cancelled {cancelled} in-flight batch(es) for job {job_id} after its session closed"
            );
        }
    }
    resources
}

#[doc(hidden)]
pub async fn jobs_with_live_turns(
    db: &LocalDb,
    session_ids: &[String],
) -> Result<Vec<String>, String> {
    let mut job_ids: Vec<String> = Vec::new();
    for session_id in session_ids {
        let found = db
            .read(|conn| {
                let session_id = session_id.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            concat!(
                                "SELECT DISTINCT job_id
                             FROM turns
                             WHERE session_id = ?1
                               AND job_id IS NOT NULL
                               AND ",
                                cairn_db::live_turn_sql!("turns"),
                                ""
                            ),
                            params![session_id.as_str()],
                        )
                        .await?;
                    let mut ids = Vec::new();
                    while let Some(row) = rows.next().await? {
                        ids.push(row.text(0)?);
                    }
                    Ok(ids)
                })
            })
            .await;
        match found {
            Ok(ids) => {
                for id in ids {
                    if !job_ids.contains(&id) {
                        job_ids.push(id);
                    }
                }
            }
            Err(error) => return Err(format!("session {session_id}: {error}")),
        }
    }
    Ok(job_ids)
}

async fn open_merge_request_for_issue(
    orch: &Orchestrator,
    issue_id: &str,
) -> Result<Option<(String, i32)>, String> {
    let issue_id = issue_id.to_string();
    orch.db
        .local
        .read(|conn| {
            let issue_id = issue_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT p.key, i.number
                         FROM merge_requests mr
                         JOIN issues i ON mr.issue_id = i.id
                         JOIN projects p ON i.project_id = p.id
                         WHERE mr.issue_id = ?1
                           AND mr.status NOT IN ('merged', 'closed')
                         LIMIT 1",
                        params![issue_id.as_str()],
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Ok(Some((row.text(0)?, row.i64(1)? as i32))),
                    None => Ok(None),
                }
            })
        })
        .await
        .map_err(|e| format!("Failed to check for an open merge request: {e}"))
}

#[cfg(test)]
async fn stop_live_work(
    orch: &Orchestrator,
    issue_id: &str,
    live_work: &[LiveJob],
    resolution: Resolution,
) -> Result<(), ResolutionRefusal> {
    let db = cairn_core_base::issues::queries::owning_db_for_issue(&orch.db, issue_id)
        .await
        .map_err(|error| ResolutionRefusal::Rejected(error.to_string()))?;
    let before =
        settle_live_work_before_row(orch, &db, issue_id, "cairn://", live_work, resolution, None)
            .await;
    let mut report = SettlementReport::new(resolution);
    report.resources = before.pending;
    if report.has_pending() {
        Err(report.refusal())
    } else {
        Ok(())
    }
}

pub async fn settlement_uri_for_job(db: &LocalDb, job_id: &str) -> String {
    match cairn_core_base::jobs::queries::home_uri_for_job(db, job_id).await {
        Ok(Some(uri)) => uri,
        _ => issue_uri_for_job(db, job_id).await,
    }
}

pub async fn pending_for_job(
    orch: &Orchestrator,
    job_id: &str,
    resolution: Resolution,
    error: String,
) -> SettlementReport {
    let uri = match cairn_core_base::routing::routing_db_for_id(&orch.db, job_id).await {
        Ok(db) => settlement_uri_for_job(&db, job_id).await,
        Err(_) => "cairn://".to_string(),
    };
    SettlementReport::pending(uri, resolution, error)
}

async fn issue_uri_for_job(db: &LocalDb, job_id: &str) -> String {
    db.query_opt_text(
        "SELECT 'cairn://p/' || p.key || '/' || i.number
         FROM jobs j JOIN issues i ON i.id = j.issue_id
         JOIN projects p ON p.id = i.project_id WHERE j.id = ?1",
        params![job_id],
    )
    .await
    .ok()
    .flatten()
    .unwrap_or_else(|| "cairn://".to_string())
}

fn unsettable_status_refusal(status: &str) -> ResolutionRefusal {
    ResolutionRefusal::Rejected(format!(
        "Cannot manually set status to '{status}' because it is derived from execution state"
    ))
}

pub async fn live_work_for_issue(
    orch: &Orchestrator,
    issue_id: &str,
) -> Result<Vec<LiveJob>, String> {
    let owning_db = cairn_core_base::issues::queries::owning_db_for_issue(&orch.db, issue_id)
        .await
        .map_err(|error| error.to_string())?;
    let issue_id = issue_id.to_string();
    let retained_runs =
        serde_json::to_string(&orch.process_state.run_ids()).map_err(|error| error.to_string())?;
    let sql = live_work_census_sql();
    owning_db
        .read(|conn| {
            let issue_id = issue_id.clone();
            let retained_runs = retained_runs.clone();
            let sql = sql.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(&sql, params![issue_id.as_str(), retained_runs.as_str()])
                    .await?;
                let mut live_work = Vec::new();
                while let Some(row) = rows.next().await? {
                    live_work.push(LiveJob {
                        id: row.text(0)?,
                        name: row.text(1)?,
                        status: row.text(2)?,
                        holds_process: row.i64(3)? != 0,
                        from_dependent_issue: row.i64(4)? == 1,
                    });
                }
                Ok(live_work)
            })
        })
        .await
        .map_err(|e| format!("Failed to check live work for issue: {e}"))
}

fn live_work_census_sql() -> String {
    String::from(
                        "WITH RECURSIVE related(id) AS (
                            SELECT j.id FROM jobs j WHERE j.issue_id = ?1 OR (
                                j.issue_id IS NOT NULL AND EXISTS (
                                    SELECT 1 FROM jobs source WHERE source.issue_id = ?1
                                        AND source.project_id = j.project_id
                                        AND source.branch = j.base_branch
                                )
                            )
                            UNION
                            SELECT child.id FROM jobs child JOIN related parent ON child.parent_job_id = parent.id
                         ), census AS (
                            SELECT j.*,
                                EXISTS(SELECT 1 FROM runs r WHERE r.job_id = j.id AND (
                                    r.status IN ('starting', 'live') OR r.id IN (SELECT value FROM json_each(?2))
                                )) AS has_process_work
                            FROM jobs j JOIN related ON related.id = j.id
                         )
                         SELECT j.id,
                                COALESCE(NULLIF(j.node_name, ''), NULLIF(j.agent_config_id, ''), 'agent work'),
                                j.status,
                                has_process_work,
                                CASE WHEN j.issue_id = ?1 THEN 0 ELSE 1 END AS from_dependent
                         FROM census j
                         WHERE j.status NOT IN ('complete', 'failed', 'cancelled') OR has_process_work
                         ORDER BY from_dependent, j.created_at",
    )
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub async fn orch_with_queued_job() -> Orchestrator {
    use crate::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use std::sync::Arc;

    let db = cairn_core_base::storage::migrated_test_db("issue-status-stop.db").await;
    db.execute_script(
        "
        INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
        INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
         VALUES('p-1', 'w', 'Proj', 'proj', '/tmp/proj', 1, 1);
        INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
         VALUES('issue-1', 'p-1', 1, 'Issue', 'active', 'idle', 'none', 1, 1);
        INSERT INTO jobs(id, project_id, issue_id, node_name, status, created_at, updated_at)
         VALUES('job-queued', 'p-1', 'issue-1', 'reviewer', 'pending', 1, 1);
        ",
    )
    .await
    .unwrap();

    let search =
        Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
    OrchestratorBuilder::new(
        Arc::new(DbState::new(Arc::new(db), search)),
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        crate::surface_testing::surface_ports(),
    )
    .build()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::issues::resolution_tests::{self as fixture, OnTerm};
    use crate::orchestrator::lifecycle::resolution_kill_gate;
    use std::time::Duration;

    #[tokio::test]
    async fn a_stop_failure_leaves_the_issue_unresolved() {
        let orch = orch_with_queued_job().await;
        let live_work = live_work_for_issue(&orch, "issue-1").await.unwrap();
        assert_eq!(live_work.len(), 1);
        orch.db
            .local
            .execute("DELETE FROM jobs WHERE id = 'job-queued'", ())
            .await
            .unwrap();

        let refusal = stop_live_work(&orch, "issue-1", &live_work, Resolution::Closed)
            .await
            .expect_err("a vanished job cannot be confirmed stopped");
        assert!(matches!(refusal, ResolutionRefusal::Rejected(_)));

        let status = orch
            .db
            .local
            .query_opt_text(
                "SELECT status FROM issues WHERE id = ?1",
                params!["issue-1"],
            )
            .await
            .unwrap();
        assert_eq!(
            status.as_deref(),
            Some("active"),
            "the issue stays open when its work could not be stopped"
        );
    }

    fn resolve_in_background(
        orch: &Orchestrator,
        resolution: Resolution,
    ) -> tokio::task::JoinHandle<Result<SettlementReport, String>> {
        let resolver = orch.clone();
        cairn_common::task::spawn(async move {
            let db = resolver.db.local.clone();
            resolve_terminal(&resolver, &db, "issue-1", resolution, StopFailure::Refuses)
                .await
                .map_err(|refusal| refusal.to_string())
        })
    }

    async fn issue_status(orch: &Orchestrator) -> Option<String> {
        orch.db
            .local
            .query_opt_text("SELECT status FROM issues WHERE id = 'issue-1'", ())
            .await
            .unwrap()
    }

    async fn running_job(job: &str) -> fixture::FanOut {
        let sql = format!(
            "{}\n{}\n
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, started_at, updated_at)
              VALUES('t-{job}', 's-{job}', 'r-{job}', '{job}', 1, 'running', 'initial', 1, 1, 1);
             UPDATE jobs SET current_turn_id = 't-{job}', current_session_id = 's-{job}' WHERE id = '{job}';",
            fixture::BASE_SQL,
            fixture::job_sql(job, None, "running", 1),
        );
        let orch = fixture::orchestrator_over(&format!("{job}.db"), &sql).await;
        let run = format!("r-{job}");
        let pid = fixture::register(
            &orch,
            &run,
            &format!("s-{job}"),
            job,
            Some(&format!("t-{job}")),
            OnTerm::Exit,
        );
        fixture::FanOut::new(orch, vec![run], vec![pid])
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_resolution_of_150_finished_jobs_records_its_row_before_any_teardown() {
        let fan_out = fixture::finished_fan_out("row-first", 150, OnTerm::Exit).await;
        let orch = fan_out.orch.clone();
        let gate = resolution_kill_gate::hold(fan_out.runs.clone());
        let resolving = resolve_in_background(&orch, Resolution::Done);
        assert!(
            fixture::wait_for_issue_status(&orch, "done", Duration::from_secs(5)).await,
            "the row records within 5 s while every process's end is held"
        );
        assert_eq!(fan_out.registered(), 151, "no process ended before the row");
        gate.release();
        let report = resolving.await.unwrap().unwrap();
        assert!(!report.has_pending(), "{report}");
        assert_eq!(fan_out.registered(), 0, "every process ended after the row");
        assert_eq!(
            orch.db
                .local
                .query_opt(
                    "SELECT COUNT(*) FROM sessions WHERE status = 'open'",
                    (),
                    |row| row.i64(0)
                )
                .await
                .unwrap(),
            Some(0)
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_running_job_is_stopped_before_the_row() {
        let fan_out = running_job("running-before-row").await;
        let orch = fan_out.orch.clone();
        let gate = resolution_kill_gate::hold(fan_out.runs.clone());
        let resolving = resolve_in_background(&orch, Resolution::Closed);
        assert!(gate.wait_reached(1, Duration::from_secs(30)));
        assert_eq!(
            issue_status(&orch).await.as_deref(),
            Some("active"),
            "nothing records while a running job's process is still ending"
        );
        gate.release();
        resolving.await.unwrap().unwrap();
        assert_eq!(fan_out.registered(), 0);
        assert_eq!(issue_status(&orch).await.as_deref(), Some("closed"));
        assert_eq!(
            orch.db
                .local
                .query_opt_text(
                    "SELECT state FROM turns WHERE id = 't-running-before-row'",
                    (),
                )
                .await
                .unwrap()
                .as_deref(),
            Some("cancelled")
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_in_flight_stop_failure_leaves_the_issue_unresolved_and_a_retry_resolves_it() {
        let fan_out = running_job("running-stop-fails").await;
        let orch = fan_out.orch.clone();
        let gate = resolution_kill_gate::hold(fan_out.runs.clone());
        gate.fail("process exit not confirmed");
        resolve_in_background(&orch, Resolution::Closed)
            .await
            .unwrap()
            .expect_err("a process that may still write refuses the resolution");
        assert_eq!(issue_status(&orch).await.as_deref(), Some("active"));
        let db = &orch.db.local;
        assert_eq!(
            db.query_opt_text(
                "SELECT status FROM jobs WHERE id = 'running-stop-fails'",
                ()
            )
            .await
            .unwrap()
            .as_deref(),
            Some("cancelled")
        );
        assert_eq!(
            db.query_opt_text(
                "SELECT status FROM sessions WHERE id = 's-running-stop-fails'",
                ()
            )
            .await
            .unwrap()
            .as_deref(),
            Some("closed")
        );
        assert_eq!(fan_out.registered(), 1, "the process is still registered");

        let retry = resolution_kill_gate::hold(fan_out.runs.clone());
        retry.release();
        resolve_in_background(&orch, Resolution::Closed)
            .await
            .unwrap()
            .expect("the retry ends the process and records the resolution");
        assert_eq!(issue_status(&orch).await.as_deref(), Some("closed"));
        assert_eq!(fan_out.registered(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn work_admitted_after_the_census_is_ended_before_the_row() {
        let sql = format!(
            "{}\n{}\n{}\n
             UPDATE runs SET status = 'starting' WHERE id = 'r-late-launch';",
            fixture::BASE_SQL,
            fixture::job_sql("late-delivery", None, "complete", 1),
            fixture::job_sql("late-launch", None, "pending", 2),
        );
        let orch = fixture::orchestrator_over("late-work.db", &sql).await;
        let pid = fixture::register(
            &orch,
            "r-late-delivery",
            "s-late-delivery",
            "late-delivery",
            None,
            OnTerm::Exit,
        );
        let runs = vec!["r-late-delivery".to_string(), "r-late-launch".to_string()];
        let _fan_out = fixture::FanOut::new(orch.clone(), runs.clone(), vec![pid]);
        orch.db
            .local
            .execute(
                "UPDATE runs SET status = 'live' WHERE id = 'r-late-launch'",
                (),
            )
            .await
            .unwrap();
        let census = live_work_for_issue(&orch, "issue-1").await.unwrap();
        assert_eq!(census.len(), 2, "{census:?}");
        orch.db
            .local
            .execute_script(
                "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
                  VALUES('t-late', 's-late-delivery', 'r-late-delivery', 'late-delivery', 2, 'pending', 'follow_up', 3, 3);
                 UPDATE runs SET status = 'starting' WHERE id = 'r-late-launch';",
            )
            .await
            .unwrap();
        let gate = resolution_kill_gate::hold(runs);
        gate.fail("held for the test");
        let before = settle_live_work_before_row(
            &orch,
            &orch.db.local,
            "issue-1",
            "cairn://p/proj/1",
            &census,
            Resolution::Done,
            None,
        )
        .await;
        assert!(before.teardown.is_empty(), "{:?}", before.teardown);
        assert_eq!(before.pending.len(), 2, "{:?}", before.pending);
        assert_eq!(
            before.in_flight_jobs, 2,
            "the event counts what the row waited on"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_direct_resolution_times_its_latency_from_the_call() {
        let orch = orch_with_queued_job().await;
        let db = orch.db.local.clone();
        let held = crud::lock_resolution(&db, "issue-1").await;
        let called_at = chrono::Utc::now().timestamp_millis();
        let resolver = orch.clone();
        let resolving = cairn_common::task::spawn(async move {
            update_status(&resolver, "issue-1", "closed", ResolutionActor::User).await
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        drop(held);
        resolving.await.unwrap().unwrap();
        let settled = fixture::settled_event(&orch, "issue-1", Duration::from_secs(5))
            .await
            .expect("the settlement records its event");
        let requested = settled["requested_at_ms"].as_i64().unwrap();
        let row = settled["row_recorded_at_ms"].as_i64().unwrap();
        assert!(
            requested >= called_at && requested < called_at + 300,
            "{settled}"
        );
        assert!(row - requested >= 300, "the guard wait counts: {settled}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_reopen_waits_for_the_post_row_teardown() {
        let fan_out = fixture::finished_fan_out("reopen-waits", 1, OnTerm::Exit).await;
        let orch = fan_out.orch.clone();
        let gate = resolution_kill_gate::hold(fan_out.runs.clone());
        let resolving = resolve_in_background(&orch, Resolution::Done);
        assert!(fixture::wait_for_issue_status(&orch, "done", Duration::from_secs(30)).await);
        assert!(gate.wait_reached(1, Duration::from_secs(30)));
        let db = orch.db.local.clone();
        let reopen = crud::unresolve(&db, &*orch.services.clock, "issue-1");
        tokio::pin!(reopen);
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(reopen.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        gate.release();
        resolving.await.unwrap().unwrap();
        assert_eq!(fan_out.registered(), 0);
        reopen.await.unwrap();
        assert_ne!(issue_status(&orch).await.as_deref(), Some("done"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_failed_teardown_after_the_row_is_left_to_resolution_cleanups() {
        let fan_out = fixture::finished_fan_out("cleanup-left", 1, OnTerm::Exit).await;
        let orch = fan_out.orch.clone();
        let gate = resolution_kill_gate::hold(fan_out.runs.clone());
        gate.fail("process exit not confirmed");
        let report = resolve_in_background(&orch, Resolution::Done)
            .await
            .unwrap()
            .expect("a finished job's failed teardown does not refuse");
        assert!(report.has_pending(), "{report}");
        assert_eq!(issue_status(&orch).await.as_deref(), Some("done"));
        assert_eq!(
            orch.db
                .local
                .query_opt(
                    "SELECT COUNT(*) FROM resolution_cleanups WHERE kind = 'issue' AND subject_id = 'issue-1'",
                    (),
                    |row| row.i64(0)
                )
                .await
                .unwrap(),
            Some(1)
        );
    }
}
