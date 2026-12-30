use super::attempts::{place_and_run_batch, BatchAttempts, PlacedBatch};
use super::budget::{room_wait_horizon, CallDeadlines, RUN_BATCH_CEILING};
use super::capture;
use super::serve::settle_joined_batch;
use cairn_common::executor_protocol::{CellRequest, ExecutorSelector, MutationPolicy, PinBasis};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::fleet::ResidencyRoutesFleetExt as _;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::control::{Background, BatchFacts};
use cairn_core::internal::runs::batches::output::run_envelope;
use cairn_core::internal::runs::batches::records::{BatchResidence, RunBatchSettlement};
use cairn_core::internal::runs::batches::residence::{
    home_facts, pin_basis, update_gap, CannotPlace, HomeConstraints, OutdatedHome, UpdateGap,
};
use cairn_core::internal::runs::batches::settlement::{
    settled_envelope, RunFailure, SettledRunBatch,
};
use cairn_core::internal::runs::batches::types::ResolvedRunBatch;
use cairn_core::internal::runs::batches::{occupancy, BatchControl};
use cairn_fleet::placement_record::WaitHorizon;
use cairn_platform::stack::off_frame;
use uuid::Uuid;

const RUN_CEILING_DETAIL: &str = "it exceeded the 6-hour ceiling for a single `run` batch and was killed. A process meant to keep running belongs in a terminal: `write cairn:~/terminal/<slug>`.";

pub(super) struct JobEnvironment {
    pub(super) db: std::sync::Arc<cairn_core_base::storage::LocalDb>,
    pub(super) job_id: String,
    pub(super) base_commit: String,
}

pub struct BatchPlacement {
    pub(super) template: CellRequest,
    pub(super) environment: Option<JobEnvironment>,
    pub(super) residence: BatchResidence,
    pub(super) commit_present: bool,
    pub(super) capacity_wait_budget: Option<std::time::Duration>,
    pub(super) ceiling_horizon_unix_ms: u64,
    pub(super) node_default: bool,
    pub(super) home_selector: Option<ExecutorSelector>,
    pub(super) hermetic_pin: Option<String>,
    pub(super) hosted_work: cairn_fleet::candidate::HostedWork,
}

impl BatchPlacement {
    pub(super) fn begin_waiting_for_room(&mut self) -> (CapacityWait, Option<WaitHorizon>) {
        let (deadline, horizon) = room_wait_horizon(
            cairn_fleet::unix_time_ms(),
            self.capacity_wait_budget,
            self.ceiling_horizon_unix_ms,
        );
        self.template.wait_horizon_unix_ms = deadline;
        (CapacityWait::new(self.capacity_wait_budget), horizon)
    }

    pub(super) fn attempt(
        &self,
        home: Option<&HomeExecutor>,
        fenced: bool,
        residence: BatchResidence,
        basis: PinBasis,
    ) -> CellRequest {
        let mut request = self.template.clone();
        request.attempt_id = Uuid::new_v4().to_string();
        // WHY: a shared home cannot restore its whole tree, so a commitless batch is decided PureVerdict
        // before it runs and the executor undoes only the paths it changed.
        if !self.commit_present && (fenced || residence == BatchResidence::Detached) {
            request.mutation_policy = MutationPolicy::PureVerdict;
        }
        let (pin, basis) = match residence {
            BatchResidence::Home => (home_bound_pin(home), basis),
            BatchResidence::Detached => (self.hermetic_pin.clone(), PinBasis::Warmth),
        };
        request.pin_basis = pin.as_ref().map(|_| basis);
        request.pinned_executor_id = pin;
        let named = request
            .executor
            .as_ref()
            .is_some_and(|selector| selector.name.is_some());
        if residence == BatchResidence::Detached && request.pinned_executor_id.is_none() && !named {
            request.placement_mobility =
                cairn_common::executor_protocol::PlacementMobility::SpillEligible;
        }
        request
    }

    pub(super) fn attempt_with_home_exclusion(
        &self,
        home: Option<&HomeExecutor>,
        fenced: bool,
        residence: BatchResidence,
        basis: PinBasis,
        excluded_home: Option<&str>,
    ) -> CellRequest {
        let mut request = self.attempt(home, fenced, residence, basis);
        if let Some(id) = excluded_home.filter(|id| {
            residence == BatchResidence::Detached
                && !request.avoided_executor_ids.iter().any(|avoid| avoid == id)
        }) {
            request.avoided_executor_ids.push(id.to_owned());
        }
        request
    }

    pub(super) fn go_hermetic(
        &mut self,
        occupant: &occupancy::Occupant,
        home_machine: Option<String>,
        home_name: Option<&str>,
    ) -> String {
        self.environment = None;
        self.residence = BatchResidence::Detached;
        let named = self
            .template
            .executor
            .as_ref()
            .is_some_and(|selector| !selector.is_empty());
        if !named {
            self.hermetic_pin = home_machine;
        }
        hermetic_note(occupant, home_name)
    }
}

fn hermetic_note(occupant: &occupancy::Occupant, home_machine: Option<&str>) -> String {
    if occupant.request_id.starts_with("terminal-refresh:") {
        return "It ran on a cell of its own at the branch's committed tip; its edits were discarded. The job's working tree was reconciling its terminal checkout.".into();
    }
    let on = home_machine
        .map(|machine| format!(" on {machine}"))
        .unwrap_or_default();
    format!(
        "It ran on a cell of its own at the branch's committed tip; its edits were discarded. The job's working tree{on} was running batch `{}`.",
        occupant.handle
    )
}

pub fn home_wait_sentence(occupant: &occupancy::Occupant, home_machine: Option<&str>) -> String {
    if occupant.request_id.starts_with("terminal-refresh:") {
        return "waiting for the job's residency: reconciling its terminal checkout".into();
    }
    if occupant.executor_id.is_none() {
        return format!(
            "waiting for the job's residency: `{}` holds it and has not started, still acquiring the job's execution environment",
            occupant.handle
        );
    }
    let on = home_machine
        .map(|machine| format!(" on {machine}"))
        .unwrap_or_default();
    format!(
        "waiting for the job's residency{on}: running `{}`",
        occupant.handle
    )
}

pub(super) const HOME_WAIT_POLL: std::time::Duration = std::time::Duration::from_secs(1);

const HOME_ACQUISITION_WATCH: std::time::Duration = std::time::Duration::from_secs(2);

#[derive(Debug, PartialEq, Eq)]
pub(super) struct HomeReattachmentWait {
    pub(super) waiting: String,
    pub(super) refusal: Option<String>,
}

pub(super) fn home_reattachment_wait(
    reattachment: &cairn_fleet::residency_store::HomeReattachment,
    budget: Option<std::time::Duration>,
    now_unix_ms: u64,
) -> HomeReattachmentWait {
    let machine = &reattachment.executor_name;
    let doing = reattachment
        .phase
        .clone()
        .unwrap_or_else(|| format!("{machine} has not answered yet"));
    let since = chrono::DateTime::from_timestamp_millis(reattachment.since_unix_ms as i64)
        .map(|at| format!(" (since {})", at.format("%H:%M:%SZ")))
        .unwrap_or_default();
    let waited_ms = now_unix_ms.saturating_sub(reattachment.since_unix_ms);
    let refusal = budget
        .filter(|budget| u128::from(waited_ms) > budget.as_millis())
        .map(|budget| {
            format!(
                "its job's execution environment already exists on {machine}, but {machine} did not hand it over within this batch's declared {} timeout: {doing}. Nothing was being built for it, so the batch is answered now rather than held to the batch ceiling; run it again, or declare a longer timeout to wait longer",
                describe_budget(budget)
            )
        });
    HomeReattachmentWait {
        waiting: format!("acquiring the job's execution environment on {machine}: {doing}{since}"),
        refusal,
    }
}

fn describe_budget(budget: std::time::Duration) -> String {
    let seconds = budget.as_secs();
    if seconds >= 60 && seconds.is_multiple_of(60) {
        format!("{}m", seconds / 60)
    } else {
        format!("{seconds}s")
    }
}

pub(super) async fn acquire_home_reporting(
    orch: &Orchestrator,
    control: &BatchControl,
    request_id: &str,
    job_id: &str,
    budget: Option<std::time::Duration>,
    acquisition: impl std::future::Future<
        Output = Result<
            cairn_common::executor_protocol::ResidencyFence,
            cairn_fleet::placement::PlacementRefusal,
        >,
    >,
) -> Result<cairn_common::executor_protocol::ResidencyFence, cairn_fleet::placement::PlacementRefusal>
{
    let holder = cairn_common::executor_protocol::ResidencyHolder::Job {
        job_id: job_id.to_owned(),
    };
    let mut acquisition = std::pin::pin!(acquisition);
    let mut said: Option<String> = None;
    loop {
        tokio::select! {
            acquired = &mut acquisition => return acquired,
            () = tokio::time::sleep(HOME_ACQUISITION_WATCH) => {}
        }
        let Some(reattachment) = orch.fleet.home_reattachment(&holder) else {
            if said.take().is_some() {
                control
                    .set_waiting("acquiring the job's execution environment".to_string())
                    .await;
            }
            continue;
        };
        let wait = home_reattachment_wait(&reattachment, budget, cairn_fleet::unix_time_ms());
        if said.as_deref() != Some(wait.waiting.as_str()) {
            log::info!("run batch {request_id} is {}", wait.waiting);
            control.set_waiting(wait.waiting.clone()).await;
            said = Some(wait.waiting);
        }
        if let Some(refusal) = wait.refusal {
            log::warn!(
                "run batch {request_id} stops acquiring its job's execution environment: {refusal}"
            );
            return Err(cairn_fleet::placement::PlacementRefusal::structural(
                refusal,
            ));
        }
    }
}

impl BatchPlacement {
    pub(super) async fn unavailable_home(&self, orch: &Orchestrator) -> Option<(String, String)> {
        let environment = self.environment.as_ref()?;
        let holder = cairn_common::executor_protocol::ResidencyHolder::Job {
            job_id: environment.job_id.clone(),
        };
        let (home, sentence) = orch
            .fleet
            .home_unavailable_for_rejoin(&holder, &environment.job_id)?;
        orch.fleet.update_alternative(&home, &self.template)?;
        let selector = self
            .template
            .executor
            .as_ref()
            .filter(|selector| !selector.is_empty());
        let facts = home_facts(
            orch,
            Some(&environment.db),
            &environment.job_id,
            Some((home.as_str(), true)),
            HomeConstraints {
                selector,
                commit_present: self.commit_present,
                ..HomeConstraints::default()
            },
        )
        .await;
        matches!(
            pin_basis(selector, facts.as_ref(), self.commit_present),
            PinBasis::Warmth
        )
        .then_some((home, sentence))
    }

    pub(super) async fn alternative_appears(&self, orch: &Orchestrator) {
        loop {
            tokio::time::sleep(HOME_ACQUISITION_WATCH).await;
            if self.unavailable_home(orch).await.is_some() {
                return;
            }
        }
    }

    pub(super) async fn residence_for(
        &self,
        orch: &Orchestrator,
        home: Option<&HomeExecutor>,
        cannot_place: Option<&CannotPlace>,
    ) -> Result<(BatchResidence, Option<UpdateGap>, PinBasis), String> {
        let selector = self
            .template
            .executor
            .as_ref()
            .filter(|selector| !selector.is_empty());
        let Some(environment) = self.environment.as_ref() else {
            return Ok((self.residence, None, PinBasis::Warmth));
        };
        let outdated_protocol = home.and_then(|home| {
            let detail = orch
                .fleet
                .home_protocol_refusal(&home.executor_id, &self.template)?;
            Some(OutdatedHome {
                detail,
                alternative_executor_id: orch
                    .fleet
                    .update_alternative(&home.executor_id, &self.template),
            })
        });
        let facts = home_facts(
            orch,
            Some(&environment.db),
            &environment.job_id,
            home.map(|home| (home.executor_id.as_str(), true)),
            HomeConstraints {
                selector,
                commit_present: self.commit_present,
                cannot_place: cannot_place.cloned(),
                outdated_protocol,
            },
        )
        .await;
        let residence = BatchResidence::decide(selector, facts.as_ref(), self.commit_present)?;
        let gap = facts
            .as_ref()
            .and_then(|home| update_gap(selector, home, residence, self.commit_present));
        let basis = pin_basis(selector, facts.as_ref(), self.commit_present);
        Ok((residence, gap, basis))
    }
}

pub(super) struct HomeExecutor {
    pub(super) executor_id: String,
}

pub(super) fn resolve_home_executor(
    orch: &Orchestrator,
    fence: Option<&cairn_common::executor_protocol::ResidencyFence>,
) -> Option<HomeExecutor> {
    let executor_id = orch.fleet.residency_route_executor(&fence?.holder)?;
    Some(HomeExecutor { executor_id })
}

pub(super) fn home_bound_pin(home: Option<&HomeExecutor>) -> Option<String> {
    home.map(|home| home.executor_id.clone())
}

pub(super) async fn prepare_bucket_projection(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    request_id: &str,
    mut buckets: Vec<cairn_buckets::RunBucketProjection>,
    expires_at: u64,
) -> Result<cairn_common::executor_protocol::ProcessBucketProjection, String> {
    use cairn_common::executor_protocol::{ProcessBucketProjection, ProcessBucketProjectionFile};
    for bucket in &mut buckets {
        bucket.uri =
            cairn_core::internal::resource_support::home::resolve_home_relative_resource_uri(
                &orch.db,
                request,
                &bucket.uri,
            )
            .await?;
    }
    let actor = cairn_buckets::BucketActor::from_request(orch, request)
        .await
        .map_err(|error| error.to_string())?;
    let snapshot = orch
        .buckets()
        .map_err(|error| error.to_string())?
        .snapshot_projection(&actor, request_id, &buckets, expires_at as i64)
        .await
        .map_err(|error| error.to_string())?;
    Ok(ProcessBucketProjection {
        token: snapshot.id,
        aliases: snapshot.aliases,
        files: snapshot
            .files
            .into_iter()
            .map(|file| ProcessBucketProjectionFile {
                alias: file.alias,
                path: file.path,
                sha256: file.sha256,
                size: file.size,
            })
            .collect(),
    })
}

async fn release_bucket_projection(orch: &Orchestrator, projection: Option<&str>) {
    if let (Some(projection), Ok(service)) = (projection, orch.buckets()) {
        if let Err(error) = service.release_projection(projection).await {
            tracing::warn!(%error, "could not release bucket projection pins");
        }
    }
}

pub(super) async fn run_routed_batch(
    orch: &Orchestrator,
    mut settlement: RunBatchSettlement,
    placement: BatchPlacement,
    batch: ResolvedRunBatch,
    control: &std::sync::Arc<BatchControl>,
    deadlines: CallDeadlines,
) -> String {
    let projection = batch
        .bucket_projection
        .as_ref()
        .map(|projection| projection.token.clone());
    let output_owners = batch.output_owners.clone();
    control.set_facts(BatchFacts {
        store_lock: settlement.store_lock.clone(),
        host: false,
        may_park: true,
        verdict_only: settlement.verdict_only,
        background: Background::Never,
    });
    control.set_persisted(settlement.persist(placement.residence));
    if let Err(error) = control.persist_recorded_settlement(&orch.fleet).await {
        release_bucket_projection(orch, projection.as_deref()).await;
        capture::finish_pending(orch, &output_owners).await;
        return run_envelope(error, Vec::new());
    }
    control.begin_placement("waiting to be placed".to_string());
    control.prepared_for_steering.notify_one();
    if control.facts().background == Background::Now {
        control.backgrounded.notify_one();
    }
    control.phase_done("prepare");
    let task_orch = orch.clone();
    let task_control = control.clone();
    let mut handle = cairn_common::task::spawn(async move {
        let result = place_and_run_batch(&task_orch, placement, batch, task_control).await;
        release_bucket_projection(&task_orch, projection.as_deref()).await;
        result
    });
    let ceiling = deadlines.arrival + RUN_BATCH_CEILING;
    let (joined, ceiling_detail) = match tokio::time::timeout_at(ceiling, &mut handle).await {
        Ok(joined) => (joined, routed_cancel_detail(control, false)),
        Err(_) => {
            control.stop(orch);
            (handle.await, routed_cancel_detail(control, true))
        }
    };
    capture::finish_pending(orch, &output_owners).await;
    control.phase_done("place+run");
    if !control.begin_settling() {
        return run_envelope(abandoned_batch_text(), Vec::new());
    }
    if let Ok(BatchAttempts {
        placed:
            PlacedBatch::Refused(detail)
            | PlacedBatch::NoEnvironment(detail)
            | PlacedBatch::NoRoom(detail),
        ..
    }) = &joined
    {
        control.ledger.note_refusal(detail);
    }
    let mut settled =
        settle_bound_joined_batch(orch, &mut settlement, control, joined, ceiling_detail).await;
    if let Some(note) = control.late_cancel_note() {
        settled.text.push_str(&format!("\n\nNote: {note}."));
    }
    control.phase_done("settle");
    control.set_verdict(settled.verdict.clone());
    settled_envelope(settled)
}

pub(super) async fn settle_bound_joined_batch(
    orch: &Orchestrator,
    settlement: &mut RunBatchSettlement,
    control: &BatchControl,
    joined: Result<BatchAttempts, tokio::task::JoinError>,
    ceiling_detail: Option<String>,
) -> SettledRunBatch {
    settlement.apply_compile_binding(control);
    if let Some(bound) = control.bound.get() {
        settlement.logical_resolution = Some(bound.clone());
        if let Some(request) = settlement.routed_request.as_mut() {
            request.base_commit = bound.commit_id.clone();
        }
    }
    let handle = control.handle();
    off_frame(|| settle_joined_batch(orch, &handle, settlement, control, joined, ceiling_detail))
        .await
}

pub(super) fn routed_cancel_detail(control: &BatchControl, hit_ceiling: bool) -> Option<String> {
    if hit_ceiling {
        return Some(RUN_CEILING_DETAIL.to_string());
    }
    control.cancelled_detail()
}

pub(super) fn abandoned_batch_text() -> String {
    RunFailure::Cancelled(Some(
        "its call could not be parked, so the batch was cancelled before it published anything."
            .to_string(),
    ))
    .text()
}

const CAPACITY_RETRY_INITIAL: std::time::Duration = std::time::Duration::from_secs(1);

const CAPACITY_RETRY_MAX: std::time::Duration = std::time::Duration::from_secs(5);

fn jittered(backoff: std::time::Duration) -> std::time::Duration {
    let span = backoff.as_millis().max(1) as u64;
    let offset = cairn_fleet::unix_time_ms() % span;
    backoff + std::time::Duration::from_millis(offset)
}

pub(super) struct CapacityWait {
    pub(super) started: std::time::Instant,
    backoff: std::time::Duration,
    pub(super) budget: Option<std::time::Duration>,
}

impl CapacityWait {
    pub(super) fn new(budget: Option<std::time::Duration>) -> Self {
        Self {
            started: std::time::Instant::now(),
            backoff: CAPACITY_RETRY_INITIAL,
            budget,
        }
    }

    pub(super) async fn hold(&mut self, handle: &str, diagnostic: &str) -> Result<(), String> {
        self.hold_for(handle, diagnostic, "the machine had no room to run it")
            .await
    }

    pub(super) async fn hold_binding(
        &mut self,
        handle: &str,
        diagnostic: &str,
    ) -> Result<(), String> {
        self.hold_for(handle, diagnostic, "the branch could not be bound at grant")
            .await
    }

    async fn hold_for(
        &mut self,
        handle: &str,
        diagnostic: &str,
        reason: &str,
    ) -> Result<(), String> {
        self.check_budget(handle, diagnostic, reason)?;
        log::info!("run batch {handle} is waiting rather than refusing ({reason}): {diagnostic}");
        tokio::time::sleep(jittered(self.backoff)).await;
        self.backoff = (self.backoff * 2).min(CAPACITY_RETRY_MAX);
        Ok(())
    }

    pub(super) fn check_budget(
        &self,
        handle: &str,
        diagnostic: &str,
        reason: &str,
    ) -> Result<(), String> {
        if let Some(budget) = self.budget {
            let elapsed = self.started.elapsed();
            if elapsed >= budget {
                let horizon = WaitHorizon::DeclaredTimeout(budget.as_millis() as u64).describe();
                return Err(format!(
                    "{reason}, and the wait budget ({horizon}) elapsed while the batch queued: {diagnostic}

Lifecycle: `{handle}`.",
                ));
            }
        }
        Ok(())
    }
}
