use crate::issues::crud;
use crate::merge_requests::lane_snapshot::LaneSnapshot;
use crate::orchestrator::Orchestrator;
use crate::transitions::Resolution;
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
}

impl std::fmt::Display for ResolutionRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Rejected(message) => write!(f, "{message}"),
        }
    }
}

impl From<String> for ResolutionRefusal {
    fn from(message: String) -> Self {
        Self::Rejected(message)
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
    update_status_under(orch, id, status, actor, None, None, requested_at_ms).await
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
    )
    .await
}

pub(crate) async fn resolve_status_held(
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
    update_status_under(orch, id, status, actor, Some(guard), None, requested_at_ms).await
}

async fn update_status_under(
    orch: &Orchestrator,
    id: &str,
    status: &str,
    actor: ResolutionActor,
    held: Option<&crud::IssueResolutionGuard>,
    duplicate_of: Option<&str>,
    requested_at_ms: i64,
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
                    let response_run = crate::merge_requests::resolution::merge_response_run();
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
                    let response_run = crate::merge_requests::resolution::merge_response_run();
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
                    resolve_terminal_requested_at(
                        orch,
                        &owning_db,
                        id,
                        resolution,
                        StopFailure::Refuses,
                        requested_at_ms,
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
            crud::unresolve(&owning_db, &*orch.services.clock, id)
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
    if is_terminal_state {
        let discord = crate::config::settings::load_settings(&orch.config_dir)
            .channels
            .discord;
        if discord.enabled {
            let guild_id = discord
                .guild_id
                .parse::<u64>()
                .map_err(|_| "Discord guild ID must be an unsigned integer".to_string())?;
            let project = cairn_core_base::projects::crud::get_db(&owning_db, &issue.project_id)
                .await
                .map_err(|error| error.to_string())?
                .ok_or_else(|| {
                    format!("Project not found for terminal issue: {}", issue.project_id)
                })?;
            let target = format!("cairn://p/{}/{}", project.key, issue.number);
            if crate::channels::discord_intent::request_issue_lock(
                &owning_db,
                guild_id,
                &target,
                chrono::Utc::now().timestamp(),
            )
            .await?
            {
                crate::channels::wake_discord_surfaces();
            }
        }
    }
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
    let response_run = crate::merge_requests::resolution::merge_response_run();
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
        if !matches!(resolution, Resolution::Merged) {
            crate::orchestrator::merge_queue::ingress::withdraw_closed_issue(
                orch, owning_db, issue_id,
            )
            .await;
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
                    crud::resolve_recording(
                        owning_db,
                        &*orch.services.clock,
                        issue_id,
                        resolution,
                        duplicate_of,
                        &device_id,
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
        if tail_cut::take(issue_id) {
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
            crate::orchestrator::wakes::metrics::nudge_all(orch, criteria_nudges);
        }
        match crate::orchestrator::wakes::hand_off_child_attention(owning_db, issue_id).await {
            Ok(handoff) => {
                crate::orchestrator::wakes::metrics::nudge_all(
                    orch,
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

        let check_followups = cancel_resolved_checks(orch, owning_db, issue_id).await;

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
    if resolution == Resolution::Merged {
        crate::orchestrator::wakes::metrics::wake_scheduler();
    } else if let Err(error) =
        crate::orchestrator::wakes::measures::settle_closed_issue(orch, issue_uri).await
    {
        log::warn!("Could not settle pending measurements for {issue_uri}: {error}");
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
        crate::execution::checks::handoff::cancel_for_issue(orch, db, issue_id)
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
    let check_followups = cancel_resolved_checks(orch, db, issue_id).await;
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

async fn jobs_left_on_closed_sessions(db: &LocalDb, issue_id: &str) -> Result<Vec<String>, String> {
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
    static ARMED: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

    pub fn arm(issue_id: &str) {
        ARMED.lock().unwrap().push(issue_id.to_string());
    }

    pub(super) fn take(issue_id: &str) -> bool {
        let mut armed = ARMED.lock().unwrap();
        match armed.iter().position(|armed| armed == issue_id) {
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

async fn revocation_store_lock_with<F, Fut>(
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

async fn settle_work_left_on_closed_sessions(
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
        let cancelled = orch.fleet.cancel_job_requests(
            &job_id,
            match resolution {
                Resolution::Merged => cairn_fleet::execution_lifetime::CancelCause::IssueMerged,
                Resolution::Closed => cairn_fleet::execution_lifetime::CancelCause::IssueClosed,
                Resolution::Done => cairn_fleet::execution_lifetime::CancelCause::IssueDone,
            },
        );
        if cancelled > 0 {
            log::info!(
                "Cancelled {cancelled} in-flight batch(es) for job {job_id} after its session closed"
            );
        }
    }
    resources
}

async fn jobs_with_live_turns(db: &LocalDb, session_ids: &[String]) -> Result<Vec<String>, String> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::issues::resolution_tests::{self as fixture, OnTerm};
    use crate::orchestrator::lifecycle::resolution_kill_gate;
    use crate::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use std::sync::Arc;
    use std::time::Duration;

    async fn orch_with_queued_job() -> Orchestrator {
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn racing_duplicate_closures_refuse_the_loser_before_stopping_its_work() {
        let orch = orch_with_queued_job().await;
        let db = orch.db.local.clone();
        db.execute_script(
            "INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
              VALUES('issue-2', 'p-1', 2, 'Other', 'active', 'idle', 'none', 1, 1);
             INSERT INTO jobs(id, project_id, issue_id, node_name, status, created_at, updated_at)
              VALUES('job-2', 'p-1', 'issue-2', 'reviewer', 'pending', 1, 1);",
        )
        .await
        .unwrap();
        let (one, two) = tokio::join!(
            close_as_duplicate(&orch, "issue-1", "issue-2", ResolutionActor::Agent),
            close_as_duplicate(&orch, "issue-2", "issue-1", ResolutionActor::Agent),
        );
        assert!(one.is_ok() != two.is_ok(), "{one:?} {two:?}");
        let (loser, job) = if one.is_ok() {
            ("issue-2", "job-2")
        } else {
            ("issue-1", "job-queued")
        };
        let text = |sql: &'static str, id: &'static str| {
            let db = db.clone();
            async move { db.query_opt_text(sql, (id,)).await.unwrap().unwrap() }
        };
        assert_eq!(
            text("SELECT status FROM issues WHERE id = ?1", loser).await,
            "active"
        );
        assert_eq!(
            text("SELECT status FROM jobs WHERE id = ?1", job).await,
            "pending",
            "the refused closure left its issue's work alone"
        );
    }

    #[tokio::test]
    async fn a_duplicate_closure_is_a_fact_of_the_resolution_that_made_it() {
        use crate::issues::duplicates::of_issue;
        let orch = orch_with_queued_job().await;
        let db = orch.db.local.clone();
        db.execute_script(
            "INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
              VALUES('issue-2', 'p-1', 2, 'Owner', 'backlog', 'backlog', 'none', 1, 1),
                    ('issue-3', 'p-1', 3, 'Other', 'backlog', 'backlog', 'none', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('p-2', 'w', 'Elsewhere', 'else', '/tmp/else', 1, 1);
             INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
              VALUES('issue-x', 'p-2', 1, 'Foreign', 'backlog', 'backlog', 'none', 1, 1);",
        )
        .await
        .unwrap();
        let status = |id: &'static str| {
            let db = db.clone();
            async move {
                db.query_opt_text("SELECT status FROM issues WHERE id = ?1", (id,))
                    .await
                    .unwrap()
                    .unwrap()
            }
        };
        let recorded = || {
            let db = db.clone();
            async move {
                db.query_opt_i64("SELECT COUNT(*) FROM issue_duplicate_resolutions", ())
                    .await
                    .unwrap()
                    .unwrap()
            }
        };

        for owner in ["issue-1", "issue-x", "missing"] {
            close_as_duplicate(&orch, "issue-1", owner, ResolutionActor::Agent)
                .await
                .expect_err(owner);
            assert_eq!(status("issue-1").await, "active", "{owner} left it open");
        }
        assert_eq!(recorded().await, 0);

        close_as_duplicate(&orch, "issue-1", "issue-2", ResolutionActor::Agent)
            .await
            .unwrap();
        assert_eq!(status("issue-1").await, "closed");
        let duplicate = of_issue(&db, "issue-1").await.unwrap();
        assert_eq!(duplicate.duplicate_of.as_deref(), Some("cairn://p/proj/2"));
        let owner = of_issue(&db, "issue-2").await.unwrap();
        assert_eq!(owner.duplicates, vec!["cairn://p/proj/1".to_string()]);

        close_as_duplicate(&orch, "issue-1", "issue-2", ResolutionActor::Agent)
            .await
            .expect("the same owner again is a retry");
        assert_eq!(recorded().await, 1);
        close_as_duplicate(&orch, "issue-1", "issue-3", ResolutionActor::Agent)
            .await
            .expect_err("a different owner");
        close_as_duplicate(&orch, "issue-2", "issue-1", ResolutionActor::Agent)
            .await
            .expect_err("a cycle");
        assert_eq!(status("issue-2").await, "backlog");
        close_as_duplicate(&orch, "issue-2", "issue-3", ResolutionActor::Agent)
            .await
            .unwrap();
        close_as_duplicate(&orch, "issue-3", "issue-1", ResolutionActor::Agent)
            .await
            .expect_err("a three-issue cycle");
        assert_eq!(status("issue-3").await, "backlog");
        update_status(&orch, "issue-2", "backlog", ResolutionActor::Agent)
            .await
            .unwrap();

        update_status(&orch, "issue-1", "backlog", ResolutionActor::Agent)
            .await
            .unwrap();
        assert_eq!(of_issue(&db, "issue-1").await.unwrap(), Default::default());
        assert!(of_issue(&db, "issue-2")
            .await
            .unwrap()
            .duplicates
            .is_empty());
        update_status(&orch, "issue-1", "closed", ResolutionActor::Agent)
            .await
            .unwrap();
        assert_eq!(of_issue(&db, "issue-1").await.unwrap().duplicate_of, None);
        assert_eq!(recorded().await, 2, "reopened closures stay as history");
    }

    #[tokio::test]
    async fn status_resolutions_release_endorsements_without_revival() {
        use crate::issues::crud::endorsement_lifecycle_tests::{assert_released, seed};
        for status in ["merged", "closed", "done"] {
            let orch = orch_with_queued_job().await;
            let db = &orch.db.local;
            seed(db, "issue-1").await;
            db.execute("UPDATE issues SET status='failed' WHERE id='issue-1'", ())
                .await
                .unwrap();
            assert_eq!(
                db.query_one(
                    "SELECT COUNT(*) FROM issue_endorsements WHERE ended_at IS NULL",
                    (),
                    |row| row.i64(0)
                )
                .await
                .unwrap(),
                2
            );
            update_status(&orch, "issue-1", status, ResolutionActor::User)
                .await
                .unwrap();
            assert_released(db, "issue-1", status).await;
            update_status(&orch, "issue-1", status, ResolutionActor::User)
                .await
                .unwrap();
            crud::unresolve(db, &*orch.services.clock, "issue-1")
                .await
                .unwrap();
            assert_released(db, "issue-1", status).await;
        }
    }

    #[tokio::test]
    async fn a_failed_project_lookup_never_lets_a_resolution_through_unordered() {
        let orch = orch_with_queued_job().await;
        let counter = std::sync::atomic::AtomicU32::new(0);
        let calls = &counter;
        let flaky = move || async move {
            if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                Err("database is busy".to_string())
            } else {
                Ok(Some("/tmp/proj".to_string()))
            }
        };
        let hold = revocation_store_lock_with(&orch, "issue-1", flaky)
            .await
            .expect("the retry reads the project");
        assert!(matches!(
            hold,
            Some(crate::orchestrator::EdgeHold::Acquired(_))
        ));
        drop(hold);
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);

        let failing = || async { Err::<Option<String>, _>("database is busy".to_string()) };
        let error = revocation_store_lock_with(&orch, "issue-1", failing)
            .await
            .err()
            .expect("a lookup that keeps failing is an error, not 'no store'");
        assert!(error.contains("database is busy"), "{error}");

        let absent = || async { Ok::<_, String>(None) };
        assert!(revocation_store_lock_with(&orch, "issue-1", absent)
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn a_reopen_does_not_reauthorize_the_session_the_resolution_closed() {
        use crate::runs::branch::{
            publication_authority_in, PublicationAuthority, RetirementCause,
        };
        let orch = orch_with_queued_job().await;
        let db = orch.db.local.clone();
        db.execute_script(
            "
            INSERT INTO jobs(id, project_id, issue_id, node_name, status, branch, current_session_id, created_at, updated_at)
             VALUES('job-live', 'p-1', 'issue-1', 'builder', 'complete', 'agent/proj-1-builder-0', 's-old', 1, 1);
            INSERT INTO sessions(id, job_id, backend, status, created_at, updated_at)
             VALUES('s-old', 'job-live', 'claude', 'open', 1, 1);
            INSERT INTO runs(id, issue_id, project_id, job_id, status, session_id, created_at, updated_at)
             VALUES('r-old', 'issue-1', 'p-1', 'job-live', 'live', 's-old', 1, 1);
            ",
        )
        .await
        .unwrap();

        crud::resolve(
            &db,
            &*orch.services.clock,
            "issue-1",
            Resolution::Merged,
            "device",
        )
        .await
        .unwrap();
        crud::unresolve(&db, &*orch.services.clock, "issue-1")
            .await
            .unwrap();

        let PublicationAuthority::Retired(retired) =
            publication_authority_in(&db, "job-live", Some("r-old"), None).await
        else {
            panic!("the session the resolution closed is still refused after the reopen");
        };
        assert_eq!(retired.cause, RetirementCause::SessionClosed);
        assert_eq!(retired.branch, "agent/proj-1-builder-0");

        let successor = db
            .query_opt_text(
                "SELECT current_session_id FROM jobs WHERE id = 'job-live'",
                (),
            )
            .await
            .unwrap()
            .expect("the reopen continues the job in a session");
        assert_ne!(successor, "s-old");
        db.execute(
            "INSERT INTO runs(id, issue_id, project_id, job_id, status, session_id, created_at, updated_at)
             VALUES('r-new', 'issue-1', 'p-1', 'job-live', 'live', ?1, 2, 2)",
            (successor.as_str(),),
        )
        .await
        .unwrap();
        assert_eq!(
            publication_authority_in(&db, "job-live", Some("r-new"), None).await,
            PublicationAuthority::Authorized,
            "the reopened issue's own work publishes"
        );
    }

    #[test]
    fn a_failed_branch_listing_is_reported_in_the_reply() {
        let update = StatusUpdate {
            branches_unlisted: Some("database is locked".to_string()),
            ..StatusUpdate::default()
        };
        assert_eq!(
            update.report_lines(),
            vec![
                "Branches: could not be listed (database is locked); teardown still retires them."
                    .to_string()
            ]
        );
    }

    #[tokio::test]
    async fn an_unsettable_status_is_refused_by_the_preflight() {
        let orch = orch_with_queued_job().await;

        for status in ["active", "waiting", "frobnicate"] {
            check_resolution(&orch, "issue-1", status, None, ResolutionActor::Agent)
                .await
                .expect_err("a derived status is not settable");
        }

        check_resolution(&orch, "issue-1", "backlog", None, ResolutionActor::Agent)
            .await
            .expect("backlog is settable");
    }

    async fn postcondition_fixture() -> Orchestrator {
        let orch = orch_with_queued_job().await;
        orch.db.local.execute_script(
            "UPDATE jobs SET status='complete' WHERE id='job-queued';
             INSERT INTO sessions(id,job_id,backend,status,created_at,updated_at)
               VALUES('s-post','job-queued','claude','closed',1,1);
             INSERT INTO runs(id,job_id,session_id,project_id,issue_id,status,created_at,updated_at)
               VALUES('r-post','job-queued','s-post','p-1','issue-1','live',1,1);
             INSERT INTO turns(id,session_id,job_id,run_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('t-post','s-post','job-queued','r-post',1,'running','initial',1,1);"
        ).await.unwrap();
        orch
    }

    #[tokio::test]
    async fn closed_session_censuses_ignore_yields_superseded_in_another_session() {
        let orch = postcondition_fixture().await;
        let db = &orch.db.local;
        db.execute_script(
            "UPDATE turns SET state = 'yielded' WHERE id = 't-post';
             INSERT INTO sessions(id,job_id,backend,status,created_at,updated_at)
               VALUES('s-new','job-queued','claude','open',2,2);
             INSERT INTO turns(id,session_id,job_id,sequence,state,start_reason,predecessor_id,created_at,updated_at)
               VALUES('t-new','s-new','job-queued',2,'pending','follow_up','t-post',2,2);",
        )
        .await
        .unwrap();
        let sessions = ["s-post".to_string()];
        for head_update in [
            "UPDATE jobs SET current_turn_id = 't-post' WHERE id = 'job-queued';",
            "UPDATE jobs SET current_turn_id = 't-new' WHERE id = 'job-queued';
             UPDATE turns SET predecessor_id = NULL WHERE id = 't-new';",
        ] {
            db.execute_script(head_update).await.unwrap();
            assert!(jobs_left_on_closed_sessions(db, "issue-1")
                .await
                .unwrap()
                .is_empty());
            assert!(jobs_with_live_turns(db, &sessions)
                .await
                .unwrap()
                .is_empty());
        }

        db.execute_script("UPDATE jobs SET current_turn_id = 't-post' WHERE id = 'job-queued';")
            .await
            .unwrap();
        assert_eq!(
            jobs_left_on_closed_sessions(db, "issue-1").await.unwrap(),
            ["job-queued"]
        );
        assert_eq!(
            jobs_with_live_turns(db, &sessions).await.unwrap(),
            ["job-queued"]
        );
    }

    #[tokio::test]
    async fn postcondition_only_cancellation_reports_success_and_census_failure() {
        let orch = postcondition_fixture().await;
        let resources = settle_work_left_on_closed_sessions(
            &orch,
            &orch.db.local,
            &["s-post".into()],
            "cairn://p/proj/1",
            Resolution::Merged,
            None,
        )
        .await;
        assert_eq!(resources.len(), 1);
        assert_eq!(resources[0].outcome, SettlementOutcome::Cancelled);
        assert!(resources[0].diagnostic.is_none());

        let broken = cairn_core_base::storage::migrated_test_db("postcondition-census.db").await;
        broken
            .execute_script("ALTER TABLE turns RENAME TO unavailable_turns;")
            .await
            .unwrap();
        let resources = settle_work_left_on_closed_sessions(
            &orch,
            &broken,
            &["s-post".into()],
            "cairn://p/proj/1",
            Resolution::Merged,
            None,
        )
        .await;
        assert_eq!(resources.len(), 1);
        assert_eq!(resources[0].outcome, SettlementOutcome::CleanupPending);
    }

    #[tokio::test]
    async fn postcondition_only_call_failure_survives_finalization_and_retries_after_reopen() {
        let orch = postcondition_fixture().await;
        let db = &orch.db.local;
        db.execute(
            "INSERT INTO events(id,run_id,turn_id,sequence,timestamp,event_type,data,created_at)
               VALUES('call-post','r-post','t-post',1,1,'assistant',?1,1)",
            (serde_json::json!({
                "eventType":"assistant", "sessionId":"s-post", "isError":false,
                "toolUses":[{"id":"read-post","name":"read","input":{"paths":["file:a"]}}]
            })
            .to_string(),),
        )
        .await
        .unwrap();
        assert_eq!(
            crate::orchestrator::lifecycle::open_call_names(db, "r-post", "t-post")
                .await
                .unwrap()
                .len(),
            1
        );
        db.execute_script(
            "CREATE TRIGGER fail_post_result BEFORE INSERT ON events
             WHEN NEW.event_type='tool_result'
             BEGIN SELECT RAISE(ABORT,'postcondition persistence unavailable'); END;",
        )
        .await
        .unwrap();
        let resources = settle_work_left_on_closed_sessions(
            &orch,
            db,
            &["s-post".into()],
            "cairn://p/proj/1",
            Resolution::Merged,
            None,
        )
        .await;
        assert_eq!(resources.len(), 1);
        assert_eq!(resources[0].outcome, SettlementOutcome::CleanupPending);
        assert!(resources[0]
            .diagnostic
            .as_deref()
            .unwrap()
            .contains("postcondition persistence unavailable"));
        assert!(orch.process_state.run_ids().is_empty());
        assert_eq!(
            db.query_opt_text("SELECT status FROM runs WHERE id='r-post'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("exited")
        );
        let pending = crate::execution::teardown::settle_issue_resources(
            &orch,
            db,
            "issue-1",
            Resolution::Merged,
        )
        .await;
        assert!(pending.iter().any(|resource| resource.outcome
            == SettlementOutcome::CleanupPending
            && resource
                .diagnostic
                .as_deref()
                .is_some_and(|reason| reason.contains("tool-call settlement"))));
        assert_eq!(
            db.query_opt_text("SELECT state FROM turns WHERE id='t-post'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("cancelled")
        );
        crate::execution::teardown::reconcile_resolved_resources(&orch).await;
        assert_eq!(
            crate::orchestrator::lifecycle::open_call_names(db, "r-post", "t-post")
                .await
                .unwrap()
                .len(),
            1
        );
        db.execute_script(
            "DROP TRIGGER fail_post_result;
             UPDATE issues SET status='active',resolution_generation=resolution_generation+1 WHERE id='issue-1';
             INSERT INTO sessions(id,job_id,backend,status,created_at,updated_at)
               VALUES('s-new','job-queued','claude','open',2,2);
             INSERT INTO turns(id,session_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('t-new','s-new','job-queued',1,'pending','initial',2,2);"
        ).await.unwrap();
        let retry_due = chrono::Utc::now().timestamp_millis()
            + crate::execution::resolution_cleanups::RETRY_CAP_MS;
        crate::execution::teardown::reconcile_resolved_resources_at(&orch, retry_due).await;
        assert!(
            crate::orchestrator::lifecycle::open_call_names(db, "r-post", "t-post")
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            db.query_opt_text("SELECT state FROM turns WHERE id='t-new'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("pending")
        );
        crate::execution::teardown::reconcile_resolved_resources(&orch).await;
        assert_eq!(
            db.query_opt(
                "SELECT COUNT(*) FROM events WHERE run_id='r-post' AND event_type='tool_result'",
                (),
                |row| row.i64(0)
            )
            .await
            .unwrap(),
            Some(1)
        );
    }

    #[test]
    fn a_finished_job_holding_its_session_is_stopped_but_not_called_running() {
        let job = |status: &str, holds_process: bool| LiveJob {
            id: "j".into(),
            name: "classify-batch-1".into(),
            status: status.into(),
            holds_process,
            from_dependent_issue: false,
        };
        let finished = job("complete", true);
        assert!(finished.is_started());
        assert_eq!(
            finished.summary(),
            "classify-batch-1 (finished, its session still open)"
        );
        assert_eq!(
            job("running", true).summary(),
            "classify-batch-1 (running now)"
        );
        assert_eq!(
            job("pending", false).summary(),
            "classify-batch-1 (queued, never started)"
        );
        assert!(!job("pending", false).is_started());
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

    #[tokio::test]
    async fn explicit_reopen_and_generation_pinned_cascade_share_one_order() {
        let orch = orch_with_queued_job().await;
        let db = orch.db.local.clone();
        let hold = crud::lock_resolution(&db, "issue-1").await;
        let reopen = crud::unresolve(&db, &*orch.services.clock, "issue-1");
        tokio::pin!(reopen);
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(reopen.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        resolve_terminal_locked(
            &orch,
            &db,
            "issue-1",
            Resolution::Merged,
            None,
            StopFailure::Escalates,
            None,
            Some(0),
            0,
            &hold,
        )
        .await
        .unwrap();
        assert_eq!(
            db.query_opt_text("SELECT status FROM issues WHERE id = 'issue-1'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("merged"),
        );
        drop(hold);
        reopen.await.unwrap();

        let hold = crud::lock_resolution(&db, "issue-1").await;
        let before = db
            .query_opt_text("SELECT status FROM jobs WHERE id = 'job-queued'", ())
            .await
            .unwrap();
        let report = resolve_terminal_locked(
            &orch,
            &db,
            "issue-1",
            Resolution::Merged,
            None,
            StopFailure::Escalates,
            None,
            Some(0),
            0,
            &hold,
        )
        .await
        .unwrap();
        assert!(report.resources.is_empty());
        assert_eq!(
            db.query_opt_text("SELECT status FROM jobs WHERE id = 'job-queued'", ())
                .await
                .unwrap(),
            before,
        );
        assert_ne!(
            db.query_opt_text("SELECT status FROM issues WHERE id = 'issue-1'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("merged"),
        );
    }

    #[tokio::test]
    async fn a_resolution_waits_for_a_publication_holding_the_store_lock() {
        use crate::runs::branch::{publication_authority_in, PublicationAuthority};
        let orch = orch_with_queued_job().await;
        let store = cairn_core_base::jj::project_store_dir(
            &orch.config_dir,
            std::path::Path::new("/tmp/proj"),
        );
        let publisher = orch
            .acquire_jj_store_lock(
                &store,
                crate::orchestrator::StoreLockClass::Foreground,
                "publisher past its authority check",
            )
            .await;
        assert_eq!(
            publication_authority_in(&orch.db.local, "job-queued", None, None).await,
            PublicationAuthority::Authorized
        );

        let resolver = orch.clone();
        let mut resolving = cairn_common::task::spawn(async move {
            let db = resolver.db.local.clone();
            resolve_terminal(
                &resolver,
                &db,
                "issue-1",
                Resolution::Merged,
                StopFailure::Escalates,
            )
            .await
        });
        let within = std::time::Duration::from_secs(30);
        tokio::select! {
            queued = orch.wait_for_store_lock_waiter(&store, "terminal resolution", within) => {
                assert!(
                    queued,
                    "the resolution queues on the store lock within {within:?}; queued instead: {:?}",
                    orch.jj_store_lock_waiters_for_test(&store)
                );
            }
            finished = &mut resolving => {
                panic!("the resolution finished without queueing behind the publisher: {finished:?}");
            }
        }
        let status = orch
            .db
            .local
            .query_opt_text("SELECT status FROM issues WHERE id = 'issue-1'", ())
            .await
            .unwrap();
        assert_ne!(
            status.as_deref(),
            Some("merged"),
            "nothing is recorded while the publication holds the lock"
        );
        assert!(!resolving.is_finished());

        drop(publisher);
        resolving.await.unwrap().unwrap();
        assert!(matches!(
            publication_authority_in(&orch.db.local, "job-queued", None, None).await,
            PublicationAuthority::Retired(_)
        ));
    }
}

#[cfg(test)]
mod projection_tests {
    use super::*;
    use crate::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use std::sync::Arc;

    fn snapshot_json() -> String {
        serde_json::json!({
            "recipe": {
                "id": "r", "name": "R", "description": null, "trigger": "manual",
                "nodes": [
                    {"id": "builder", "nodeType": "agent", "name": "Builder", "position": {"x": 0.0, "y": 0.0}},
                    {"id": "planner", "nodeType": "agent", "name": "Planner", "position": {"x": 0.0, "y": 0.0}},
                    {"id": "coordinator", "nodeType": "agent", "name": "Coordinator", "position": {"x": 0.0, "y": 0.0}},
                    {"id": "followup", "nodeType": "agent", "name": "Followup", "position": {"x": 0.0, "y": 0.0}},
                    {"id": "qa", "nodeType": "agent", "name": "QA", "position": {"x": 0.0, "y": 0.0}},
                    {"id": "reviewed", "nodeType": "agent", "name": "Reviewed", "position": {"x": 0.0, "y": 0.0}},
                    {"id": "pr", "nodeType": "pr", "name": "PR", "position": {"x": 1.0, "y": 0.0}}
                ],
                "edges": []
            },
            "agents": {}, "skills": {},
            "triggerContext": {"issueId": "issue-t", "projectId": "p-t", "triggerType": "manual"},
            "delegatedPackets": [], "createdAt": 1
        })
        .to_string()
    }

    async fn orch_with_execution() -> Orchestrator {
        let db = cairn_core_base::storage::migrated_test_db("issue-status-projection.db").await;
        db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES('p-t', 'w', 'Proj', 'projt', '/tmp/projt', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
             VALUES('issue-t', 'p-t', 1, 'Issue', 'active', 'active', 'none', 1, 1);
            ",
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle, snapshot)
             VALUES ('e-old', 'r', 'issue-t', 'p-t', 'cancelled', 1, 1, 'superseded', ?1),
                    ('e-t', 'r', 'issue-t', 'p-t', 'running', 2, 2, 'canonical', ?1)",
            params![snapshot_json()],
        )
        .await
        .unwrap();
        db.execute_script(
            "
            INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment, status, current_session_id, created_at, updated_at)
             VALUES('builder', 'e-t', 'builder', 'issue-t', 'p-t', 'builder', 'builder', 'running', 's-builder', 1, 1),
                   ('planner', 'e-t', 'planner', 'issue-t', 'p-t', 'planner', 'planner', 'complete', 's-planner', 1, 1),
                   ('coordinator', 'e-t', 'coordinator', 'issue-t', 'p-t', 'coordinator', 'coordinator', 'idle', 's-coordinator', 1, 1),
                   ('followup', 'e-t', 'followup', 'issue-t', 'p-t', 'followup', 'followup', 'running', 's-followup', 1, 1),
                   ('builder-attempt-1', 'e-t', 'builder', 'issue-t', 'p-t', 'builder', 'builder-1', 'cancelled', 's-attempt-1', 0, 0),
                   ('archived', 'e-t', 'removed', 'issue-t', 'p-t', 'removed', 'removed', 'cancelled', NULL, 1, 1),
                   ('old-builder', 'e-old', 'builder', 'issue-t', 'p-t', 'builder', 'builder', 'cancelled', NULL, 1, 1),
                   ('qa', 'e-t', 'qa', 'issue-t', 'p-t', 'qa', 'qa', 'failed', 's-qa', 1, 1),
                   ('reviewed', 'e-t', 'reviewed', 'issue-t', 'p-t', 'reviewed', 'reviewed', 'complete', 's-reviewed', 1, 1);
            INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
             VALUES('s-builder', 'builder', 'claude', 'open', 1, 1, 1),
                   ('s-planner', 'planner', 'claude', 'open', 1, 1, 1),
                   ('s-coordinator', 'coordinator', 'claude', 'open', 1, 1, 1),
                   ('s-followup', 'followup', 'claude', 'open', 1, 1, 1),
                   ('s-attempt-1', 'builder-attempt-1', 'claude', 'closed', 1, 0, 0),
                   ('s-qa', 'qa', 'claude', 'open', 1, 1, 1),
                   ('s-reviewed', 'reviewed', 'claude', 'open', 1, 1, 1);
            INSERT INTO turns(id, session_id, job_id, sequence, state, start_reason, created_at, ended_at, updated_at)
             VALUES('t-builder', 's-builder', 'builder', 1, 'interrupted', 'initial', 1, 2, 2),
                   ('t-planner', 's-planner', 'planner', 1, 'complete', 'initial', 1, 2, 2),
                   ('t-coordinator', 's-coordinator', 'coordinator', 1, 'complete', 'initial', 1, 2, 2),
                   ('t-followup-1', 's-followup', 'followup', 1, 'complete', 'initial', 1, 2, 2),
                   ('t-attempt-1', 's-attempt-1', 'builder-attempt-1', 1, 'complete', 'initial', 0, 0, 0),
                   ('t-qa', 's-qa', 'qa', 1, 'failed', 'initial', 1, 2, 2),
                   ('t-reviewed', 's-reviewed', 'reviewed', 1, 'complete', 'initial', 1, 2, 2);
            INSERT INTO turns(id, session_id, job_id, sequence, state, start_reason, created_at, updated_at)
             VALUES('t-followup-2', 's-followup', 'followup', 2, 'running', 'follow_up', 3, 3);
            ",
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE sessions SET backend_id = 'native-builder' WHERE id = 's-builder'",
            (),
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

    async fn text(orch: &Orchestrator, sql: &str, id: &str) -> Option<String> {
        orch.db
            .local
            .query_opt_text(sql, params![id])
            .await
            .unwrap()
    }

    async fn unsettled_jobs(orch: &Orchestrator) -> i64 {
        orch.db
            .local
            .query_opt_i64(
                "SELECT COUNT(*) FROM jobs WHERE issue_id = 'issue-t'
                   AND status IN ('running', 'pending', 'idle', 'blocked')",
                (),
            )
            .await
            .unwrap()
            .unwrap_or(0)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_terminal_resolution_settles_every_job() {
        for resolution in [Resolution::Merged, Resolution::Closed] {
            let orch = orch_with_execution().await;
            let db = orch.db.local.clone();
            resolve_terminal(&orch, &db, "issue-t", resolution, StopFailure::Refuses)
                .await
                .expect("the resolution lands");

            assert_eq!(
                text(&orch, "SELECT status FROM jobs WHERE id = ?1", "builder")
                    .await
                    .as_deref(),
                Some("cancelled"),
                "{resolution:?}"
            );
            assert_eq!(
                text(&orch, "SELECT status FROM jobs WHERE id = ?1", "planner")
                    .await
                    .as_deref(),
                Some("complete"),
                "{resolution:?}"
            );
            for (job, expected, why) in [
                ("coordinator", "complete", "an idle coordinator whose work completed settles Complete, not the stop's archive"),
                ("followup", "complete", "a follow-up interrupted by the stop leaves the earlier completion standing"),
                ("builder-attempt-1", "cancelled", "a restart archive is never re-derived"),
            ] {
                assert_eq!(
                    text(&orch, "SELECT status FROM jobs WHERE id = ?1", job)
                        .await
                        .as_deref(),
                    Some(expected),
                    "{resolution:?}: {why}"
                );
            }
            for session in ["s-builder", "s-planner"] {
                assert_eq!(
                    text(&orch, "SELECT status FROM sessions WHERE id = ?1", session)
                        .await
                        .as_deref(),
                    Some("closed"),
                    "{resolution:?} {session}"
                );
            }
            let reason = match resolution {
                Resolution::Merged => "issue_merged",
                Resolution::Closed => "issue_closed",
                Resolution::Done => "issue_done",
            };
            for session in [
                "s-builder",
                "s-coordinator",
                "s-followup",
                "s-planner",
                "s-qa",
                "s-reviewed",
            ] {
                assert_eq!(
                    text(
                        &orch,
                        "SELECT terminal_reason FROM sessions WHERE id = ?1",
                        session
                    )
                    .await
                    .as_deref(),
                    Some(reason),
                    "{resolution:?} {session}"
                );
                assert!(
                    orch.db
                        .local
                        .query_opt_i64(
                            "SELECT closed_at FROM sessions WHERE id = ?1",
                            params![session],
                        )
                        .await
                        .unwrap()
                        .is_some(),
                    "{resolution:?} {session} records when it closed"
                );
            }
            assert_eq!(unsettled_jobs(&orch).await, 0, "{resolution:?}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reopening_lifts_only_what_the_resolution_cancelled() {
        let orch = orch_with_execution().await;
        let db = orch.db.local.clone();
        resolve_terminal(
            &orch,
            &db,
            "issue-t",
            Resolution::Merged,
            StopFailure::Refuses,
        )
        .await
        .expect("the resolution lands");
        assert_eq!(
            text(&orch, "SELECT status FROM jobs WHERE id = ?1", "builder")
                .await
                .as_deref(),
            Some("cancelled")
        );

        update_status(&orch, "issue-t", "backlog", ResolutionActor::User)
            .await
            .expect("reopening is always allowed");

        assert_eq!(
            text(&orch, "SELECT status FROM jobs WHERE id = ?1", "builder")
                .await
                .as_deref(),
            Some("pending"),
            "an interrupted builder rests resumable again, exactly as on an active issue"
        );
        assert_eq!(
            text(
                &orch,
                "SELECT completed_at FROM jobs WHERE id = ?1",
                "builder"
            )
            .await,
            None,
            "a lifted job is no longer completed"
        );
        assert_eq!(
            text(&orch, "SELECT status FROM jobs WHERE id = ?1", "planner")
                .await
                .as_deref(),
            Some("complete")
        );
        assert_eq!(
            text(&orch, "SELECT status FROM jobs WHERE id = ?1", "archived")
                .await
                .as_deref(),
            Some("cancelled"),
            "a job archived by node removal stays archived"
        );
        assert_eq!(
            text(
                &orch,
                "SELECT status FROM jobs WHERE id = ?1",
                "old-builder"
            )
            .await
            .as_deref(),
            Some("cancelled"),
            "a superseded execution's job stays frozen"
        );
        assert_eq!(
            text(
                &orch,
                "SELECT status FROM jobs WHERE id = ?1",
                "builder-attempt-1"
            )
            .await
            .as_deref(),
            Some("cancelled"),
            "a restart archive stays archived"
        );

        for (job, closed) in [
            ("builder", "s-builder"),
            ("planner", "s-planner"),
            ("qa", "s-qa"),
            ("reviewed", "s-reviewed"),
        ] {
            let current = text(
                &orch,
                "SELECT current_session_id FROM jobs WHERE id = ?1",
                job,
            )
            .await
            .expect("the job points at a session");
            assert_ne!(current, closed, "{job} moved off its closed session");
            assert_eq!(
                text(
                    &orch,
                    "SELECT status || ':' || parent_session_id FROM sessions WHERE id = ?1",
                    &current
                )
                .await
                .as_deref(),
                Some(format!("open:{closed}").as_str()),
                "{job}'s successor is open and descends from the closed session"
            );
            assert_eq!(
                text(
                    &orch,
                    "SELECT status || ':' || terminal_reason || ':' || replaced_by_id
                       FROM sessions WHERE id = ?1",
                    closed
                )
                .await
                .as_deref(),
                Some(format!("closed:issue_merged:{current}").as_str()),
                "{job}'s closed session keeps its reason"
            );
        }
        for (job, session) in [
            ("archived", None),
            ("old-builder", None),
            ("builder-attempt-1", Some("s-attempt-1")),
        ] {
            assert_eq!(
                text(
                    &orch,
                    "SELECT current_session_id FROM jobs WHERE id = ?1",
                    job
                )
                .await
                .as_deref(),
                session,
                "{job} is not continued"
            );
        }

        let builder_session = text(
            &orch,
            "SELECT current_session_id FROM jobs WHERE id = ?1",
            "builder",
        )
        .await
        .unwrap();
        let (prepared, start, _) =
            crate::execution::jobs::prepare_session_for_test(db.clone(), "builder", 10)
                .await
                .expect("the builder's session prepares");
        assert_eq!(prepared, builder_session);
        assert!(
            matches!(
                &start,
                crate::backends::SessionStart::Fork { session_id, source_backend_id }
                    if session_id == &builder_session && source_backend_id == "native-builder"
            ),
            "{start:?}"
        );
        for job in ["planner", "qa", "reviewed"] {
            assert!(
                !crate::execution::jobs::current_session_refuses_turns(&db, job).await,
                "{job}'s current session takes a turn"
            );
        }
    }

    #[tokio::test]
    async fn the_migration_closes_the_sessions_of_cancelled_jobs() {
        use cairn_core_base::storage::{MigrationRunner, TURSO_MIGRATIONS};
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(dir.path().join("cancelled-sessions.db"))
            .await
            .unwrap();
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != "close_sessions_of_cancelled_jobs")
            .copied()
            .collect::<Vec<_>>();
        assert!(
            before.len() < TURSO_MIGRATIONS.len(),
            "the migration must be in the lineage"
        );
        MigrationRunner::new(before).run(&db).await.unwrap();
        db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES('p', 'w', 'P', 'p', '/tmp/p', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
             VALUES('merged', 'p', 1, 'M', 'merged', 'merged', 'none', 1, 1),
                   ('closed', 'p', 2, 'C', 'closed', 'closed', 'none', 1, 1),
                   ('open', 'p', 3, 'O', 'active', 'active', 'none', 1, 1);
            INSERT INTO jobs(id, project_id, issue_id, status, completed_at, created_at, updated_at)
             VALUES('on-merged', 'p', 'merged', 'cancelled', 50, 1, 1),
                   ('on-closed', 'p', 'closed', 'cancelled', 60, 1, 1),
                   ('no-issue', 'p', NULL, 'cancelled', NULL, 1, 1),
                   ('two-open', 'p', 'merged', 'cancelled', 70, 1, 1),
                   ('live', 'p', 'open', 'running', NULL, 1, 1),
                   ('done', 'p', 'merged', 'complete', 80, 1, 1);
            INSERT INTO sessions(id, job_id, backend, status, terminal_reason, sequence, created_at, updated_at)
             VALUES('s-merged', 'on-merged', 'claude', 'open', NULL, 1, 1, 1),
                   ('s-closed', 'on-closed', 'claude', 'open', NULL, 1, 1, 1),
                   ('s-no-issue', 'no-issue', 'claude', 'open', NULL, 1, 1, 1),
                   ('s-two-a', 'two-open', 'claude', 'open', NULL, 1, 1, 1),
                   ('s-two-b', 'two-open', 'claude', 'open', NULL, 2, 1, 1),
                   ('s-earlier', 'on-merged', 'claude', 'closed', 'rotated_reseed', 1, 1, 1),
                   ('s-live', 'live', 'claude', 'open', NULL, 1, 1, 1),
                   ('s-done', 'done', 'claude', 'open', NULL, 1, 1, 1);
            ",
        )
        .await
        .unwrap();

        MigrationRunner::new(
            TURSO_MIGRATIONS
                .iter()
                .take_while(|migration| migration.name() != "close_sessions_on_resolved_issues")
                .copied()
                .collect::<Vec<_>>(),
        )
        .run(&db)
        .await
        .unwrap();

        for (session, expected) in [
            ("s-merged", "closed:issue_merged:50"),
            ("s-closed", "closed:issue_closed:60"),
            ("s-two-a", "closed:issue_merged:70"),
            ("s-two-b", "closed:issue_merged:70"),
            ("s-earlier", "closed:rotated_reseed:"),
            ("s-live", "open::"),
            ("s-done", "open::"),
        ] {
            assert_eq!(
                db.query_opt_text(
                    "SELECT status || ':' || COALESCE(terminal_reason, '') || ':' || COALESCE(closed_at, '')
                       FROM sessions WHERE id = ?1",
                    params![session],
                )
                .await
                .unwrap()
                .as_deref(),
                Some(expected),
                "{session}"
            );
        }
        assert_eq!(
            db.query_opt_text(
                "SELECT status || ':' || terminal_reason || ':' || (closed_at IS NOT NULL)
                   FROM sessions WHERE id = 's-no-issue'",
                (),
            )
            .await
            .unwrap()
            .as_deref(),
            Some("closed:job_cancelled:1"),
            "a job with no issue closes as job_cancelled, stamped with the migration's time"
        );
    }

    #[tokio::test]
    async fn the_migration_closes_the_sessions_of_resolved_issues() {
        use cairn_core_base::storage::{MigrationRunner, TURSO_MIGRATIONS};
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(dir.path().join("resolved-sessions.db"))
            .await
            .unwrap();
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != "close_sessions_on_resolved_issues")
            .copied()
            .collect::<Vec<_>>();
        assert!(
            before.len() < TURSO_MIGRATIONS.len(),
            "the migration must be in the lineage"
        );
        MigrationRunner::new(before).run(&db).await.unwrap();
        db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES('p', 'w', 'P', 'p', '/tmp/p', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, merged_at, closed_at, completed_at, created_at, updated_at)
             VALUES('merged', 'p', 1, 'M', 'merged', 'merged', 'none', 100, NULL, 101, 1, 1),
                   ('closed', 'p', 2, 'C', 'closed', 'closed', 'none', NULL, 200, 201, 1, 1),
                   ('merged-bare', 'p', 3, 'MB', 'merged', 'merged', 'none', NULL, NULL, 300, 1, 1),
                   ('closed-unstamped', 'p', 4, 'CU', 'closed', 'closed', 'none', NULL, NULL, NULL, 1, 1),
                   ('open', 'p', 5, 'O', 'active', 'active', 'none', NULL, NULL, NULL, 1, 1);
            INSERT INTO jobs(id, project_id, issue_id, status, created_at, updated_at)
             VALUES('complete', 'p', 'merged', 'complete', 1, 1),
                   ('failed', 'p', 'closed', 'failed', 1, 1),
                   ('pending', 'p', 'merged', 'pending', 1, 1),
                   ('bare', 'p', 'merged-bare', 'complete', 1, 1),
                   ('unstamped', 'p', 'closed-unstamped', 'failed', 1, 1),
                   ('live', 'p', 'open', 'running', 1, 1);
            INSERT INTO sessions(id, job_id, backend, status, terminal_reason, closed_at, sequence, created_at, updated_at)
             VALUES('s-complete', 'complete', 'claude', 'open', NULL, NULL, 1, 1, 1),
                   ('s-failed', 'failed', 'claude', 'open', NULL, NULL, 1, 1, 1),
                   ('s-pending', 'pending', 'claude', 'open', NULL, NULL, 1, 1, 1),
                   ('s-bare', 'bare', 'claude', 'open', NULL, NULL, 1, 1, 1),
                   ('s-unstamped', 'unstamped', 'claude', 'open', NULL, NULL, 1, 1, 1),
                   ('s-earlier', 'complete', 'claude', 'closed', 'rotated_reseed', 5, 0, 1, 1),
                   ('s-live', 'live', 'claude', 'open', NULL, NULL, 1, 1, 1);
            ",
        )
        .await
        .unwrap();

        MigrationRunner::new(TURSO_MIGRATIONS.to_vec())
            .run(&db)
            .await
            .unwrap();

        for (session, expected, why) in [
            ("s-complete", "closed:issue_merged:100", "a complete job"),
            ("s-failed", "closed:issue_closed:200", "a failed job"),
            ("s-pending", "closed:issue_merged:100", "a pending stray"),
            (
                "s-bare",
                "closed:issue_merged:300",
                "falls back to the issue's completion time",
            ),
            ("s-earlier", "closed:rotated_reseed:5", "already closed"),
            ("s-live", "open::", "an active issue's work"),
        ] {
            assert_eq!(
                db.query_opt_text(
                    "SELECT status || ':' || COALESCE(terminal_reason, '') || ':' || COALESCE(closed_at, '')
                       FROM sessions WHERE id = ?1",
                    params![session],
                )
                .await
                .unwrap()
                .as_deref(),
                Some(expected),
                "{session}: {why}"
            );
        }
        assert_eq!(
            db.query_opt_text(
                "SELECT status || ':' || terminal_reason || ':' || (closed_at IS NOT NULL)
                   FROM sessions WHERE id = 's-unstamped'",
                (),
            )
            .await
            .unwrap()
            .as_deref(),
            Some("closed:issue_closed:1"),
            "an issue with no resolution time closes stamped with the migration's time"
        );
    }

    struct FixedClock(i64);

    impl cairn_core_base::services::Clock for FixedClock {
        fn now(&self) -> i64 {
            self.0
        }
        fn now_u64(&self) -> u64 {
            self.0 as u64
        }
    }

    async fn push_state(db: &LocalDb, id: &str) -> String {
        db.query_opt_text(
            "SELECT COALESCE(delivered_event_id, '') || ':' || COALESCE(retired_at, '') || ':'
                    || COALESCE(retirement_reason, '')
               FROM attention_pushes WHERE id = ?1",
            params![id.to_string()],
        )
        .await
        .unwrap()
        .unwrap_or_else(|| panic!("push {id} is missing"))
    }

    async fn ids(db: &LocalDb, sql: &str) -> Vec<String> {
        let sql = sql.to_string();
        db.read(move |conn| {
            let sql = sql.clone();
            Box::pin(async move {
                let mut rows = conn.query(&sql, ()).await?;
                let mut out = Vec::new();
                while let Some(row) = rows.next().await? {
                    out.push(row.text(0)?);
                }
                Ok(out)
            })
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_resolution_retires_its_issues_review_pushes() {
        use cairn_attention::push::{push, Boundary, Wake};
        let db = cairn_core_base::storage::migrated_test_db("resolution-retires-reviews.db").await;
        db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES('p', 'w', 'P', 'Proj', '/tmp/p', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
             VALUES('one', 'p', 1, 'One', 'active', 'active', 'none', 1, 1),
                   ('two', 'p', 2, 'Two', 'active', 'active', 'none', 1, 1);
            INSERT INTO jobs(id, project_id, status, created_at, updated_at)
             VALUES('watcher', 'p', 'running', 1, 1),
                   ('other', 'p', 'running', 1, 1);
            INSERT INTO attention_pushes(id, recipient, content_ref, wake, boundary, key, created_at, delivered_event_id)
             VALUES('pending', 'watcher', 'cairn://p/proj/1/1/builder/create-pr', 'wake', 'event', 'review:cairn://p/proj/1', 1, NULL),
                   ('delivered', 'other', 'cairn://p/proj/1/1/builder/create-pr', 'wake', 'event', 'review:cairn://p/proj/1', 1, 'ev-1'),
                   ('sibling', 'watcher', 'cairn://p/proj/2/1/builder/create-pr', 'wake', 'event', 'review:cairn://p/proj/2', 1, NULL),
                   ('question', 'watcher', 'cairn://p/proj/1/1/builder/questions/q', 'wake', 'event', 'question:cairn://p/proj/1/1/builder/questions/q', 1, NULL);
            ",
        )
        .await
        .unwrap();

        crud::resolve(&db, &FixedClock(500), "one", Resolution::Merged, "device")
            .await
            .unwrap();

        for (id, expected, why) in [
            (
                "pending",
                ":500:review_resolved",
                "the resolved issue's pending review",
            ),
            (
                "delivered",
                "ev-1:500:review_resolved",
                "a delivered review is still an obligation the channel router \
                 carries until it is retired, so resolution retires it too",
            ),
            ("sibling", "::", "another issue's review"),
            (
                "question",
                "::",
                "an ask on a resolved issue is suspended, not retired",
            ),
        ] {
            assert_eq!(push_state(&db, id).await, expected, "{id}: {why}");
        }

        crud::unresolve(&db, &FixedClock(600), "one").await.unwrap();
        assert_eq!(
            push_state(&db, "pending").await,
            ":500:review_resolved",
            "a reopen does not resurrect the retired push"
        );

        let (fresh, _) = push(
            &db,
            "watcher",
            "cairn://p/Proj/1/1/builder/create-pr",
            Wake::Wake,
            Boundary::Event,
            "review:cairn://p/Proj/1",
        )
        .await
        .unwrap();
        assert_ne!(fresh, "pending", "the next review is a new row");
        assert_eq!(push_state(&db, &fresh).await, "::");
        assert_eq!(push_state(&db, "pending").await, ":500:review_resolved");
    }

    #[tokio::test]
    async fn the_migration_retires_review_pushes_of_resolved_issues() {
        use cairn_core_base::storage::{MigrationRunner, TURSO_MIGRATIONS};
        for name in [
            "retire_review_pushes_of_resolved_issues",
            "retire_late_reviews_of_resolved_issues",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let db = LocalDb::open_unsynced_for_test(dir.path().join("resolved-review-pushes.db"))
                .await
                .unwrap();
            let before = TURSO_MIGRATIONS
                .iter()
                .take_while(|migration| migration.name() != name)
                .copied()
                .collect::<Vec<_>>();
            assert!(
                before.len() < TURSO_MIGRATIONS.len(),
                "the migration must be in the lineage"
            );
            MigrationRunner::new(before).run(&db).await.unwrap();
            db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES('p', 'w', 'P', 'p', '/tmp/p', 1, 1),
                   ('q', 'w', 'Q', 'q', '/tmp/q', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
             VALUES('merged', 'p', 1, 'M', 'merged', 'merged', 'none', 1, 1),
                   ('closed', 'p', 2, 'C', 'closed', 'closed', 'none', 1, 1),
                   ('active', 'p', 3, 'A', 'active', 'active', 'none', 1, 1),
                   ('failed', 'p', 4, 'F', 'failed', 'failed', 'none', 1, 1),
                   ('other-project', 'q', 1, 'Q', 'active', 'active', 'none', 1, 1);
            INSERT INTO jobs(id, project_id, status, created_at, updated_at)
             VALUES('watcher', 'p', 'running', 1, 1),
                   ('other', 'p', 'running', 1, 1);
            INSERT INTO attention_pushes(id, recipient, content_ref, wake, boundary, key, created_at, delivered_event_id, retired_at, retirement_reason)
             VALUES('r-merged', 'watcher', 'cairn://p/p/1', 'wake', 'event', 'review:cairn://p/p/1', 1, NULL, NULL, NULL),
                   ('r-closed', 'watcher', 'cairn://p/p/2', 'wake', 'event', 'review:cairn://p/p/2', 1, NULL, NULL, NULL),
                   ('r-active', 'watcher', 'cairn://p/p/3', 'wake', 'event', 'review:cairn://p/p/3', 1, NULL, NULL, NULL),
                   ('r-failed', 'watcher', 'cairn://p/p/4', 'wake', 'event', 'review:cairn://p/p/4', 1, NULL, NULL, NULL),
                   ('r-other-project', 'watcher', 'cairn://p/q/1', 'wake', 'event', 'review:cairn://p/q/1', 1, NULL, NULL, NULL),
                   ('r-delivered', 'other', 'cairn://p/p/1', 'wake', 'event', 'review:cairn://p/p/1', 1, 'ev-1', NULL, NULL),
                   ('r-retired', 'other', 'cairn://p/p/2', 'wake', 'event', 'review:cairn://p/p/2', 1, NULL, 5, 'review_resolved'),
                   ('q-merged', 'watcher', 'cairn://p/p/1/1/builder/questions/q', 'wake', 'event', 'question:cairn://p/p/1/1/builder/questions/q', 1, NULL, NULL, NULL),
                   ('resolved-merged', 'watcher', 'cairn://p/p/1', 'wake', 'event', 'resolved:cairn://p/p/1', 1, NULL, NULL, NULL);
            ",
        )
        .await
        .unwrap();

            const AUDIT: &str = concat!("SELECT p.id FROM attention_pushes p
            JOIN issues i ON p.key = 'review:cairn://p/' || (SELECT key FROM projects WHERE id = i.project_id) || '/' || i.number
           WHERE p.delivered_event_id IS NULL AND p.retired_at IS NULL AND i.status IN (", cairn_db::resolved_issue_statuses_sql!(), ")
           ORDER BY p.id");
            let selected = ids(&db, AUDIT).await;
            assert_eq!(selected, vec!["r-closed", "r-merged"]);

            MigrationRunner::new(TURSO_MIGRATIONS.to_vec())
                .run(&db)
                .await
                .unwrap();

            assert_eq!(
                ids(
                    &db,
                    "SELECT id FROM attention_pushes
                  WHERE retirement_reason = 'review_resolved' AND retired_at IS NOT NULL
                    AND id <> 'r-retired' ORDER BY id"
                )
                .await,
                selected,
                "exactly the audited rows retire"
            );
            assert!(ids(&db, AUDIT).await.is_empty());
            for (id, expected) in [
                ("r-active", "::"),
                ("r-failed", "::"),
                ("r-other-project", "::"),
                ("r-delivered", "ev-1::"),
                ("r-retired", ":5:review_resolved"),
                ("q-merged", "::"),
                ("resolved-merged", "::"),
            ] {
                assert_eq!(push_state(&db, id).await, expected, "{id}");
            }
            assert_eq!(
                ids(&db, "SELECT id FROM attention_pushes").await.len(),
                9,
                "nothing is deleted"
            );
        }
    }
}
