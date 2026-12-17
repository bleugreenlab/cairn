//! Whole-machine executor leases (docs/executor.md, "Machine leases").
//!
//! A lease holds one executor for one holder: the acquiring job, its
//! descendant task jobs, the `fenced_command` acts they request, and their
//! terminals and REPLs. While a lease stands, runner placement refuses every
//! other caller's new work on the machine with
//! [`PlacementRejectionReason::Leased`], a wait rather than a refusal, and no
//! resident environment is exempt. The holder's own check lanes are not its
//! work: they never ride the lease. Inference placement evicts the machine's
//! unpinned models at once and places none there until the lease ends.
//!
//! The durable record is `executor_leases`, written only through
//! `cairn_db::storage::executor_leases`; every change writes the database
//! first and then this module's projection, which lives inside the drain
//! projection so attach, drain publication and the admission send read leases
//! under the one ordering boundary they already share.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use cairn_common::executor_protocol::{
    CellRequest, ExecutingCellRequest, PlacementRejectionReason, PlacementWorkClass,
};
use cairn_db::storage::executor_leases::{
    self as store, ExecutorLease, Inserted, LeaseState, ReleaseCause,
};
use serde_json::json;

use super::runner_events::{RunnerEvent, RunnerEventKind};
use super::{unix_time_ms, ExecutorConnectionState, Fleet};
use crate::messages::queued::DeliveryUrgency;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;

/// How long a lease stands without renewal unless its acquire asks otherwise.
pub const DEFAULT_TTL_MINUTES: u64 = 30;
/// The longest a lease may stand without renewal.
pub const MAX_TTL_MINUTES: u64 = 240;
/// The least a lease rehydrated across a restart has left, so its holder has
/// time to notice the restart and renew.
const RESTART_GRACE_MS: u64 = 10 * 60_000;
/// How long before expiry the holder is warned.
const EXPIRY_WARNING_MS: u64 = 5 * 60_000;
/// How often a lease's holder activity renews it, at most.
const ACTIVITY_RENEWAL_MS: u64 = 60_000;
/// How often the lease tick runs.
pub const TICK: Duration = Duration::from_secs(3);
/// How long an acquire waits for the lease to turn active before it answers
/// `quiescing`.
pub const ACQUIRE_HOLD: Duration = Duration::from_secs(110);
/// The deepest task nesting the holder family follows.
const MAX_FAMILY_DEPTH: usize = 64;

/// One active lease as placement reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseView {
    pub lease: ExecutorLease,
    /// The holder job and every descendant task job, as last refreshed. A task
    /// spawned since waits on the lease (as `Leased`) until the next tick.
    pub family: HashSet<String>,
    /// Whether the holder has been warned that the lease is about to expire.
    pub warned: bool,
    /// The machine's link generation and report count when the hold took
    /// effect; quiet is judged only on reports made after it.
    pub baseline: Option<super::health::SnapshotReceipt>,
}

impl LeaseView {
    pub fn id(&self) -> &str {
        &self.lease.id
    }

    pub fn state(&self) -> LeaseState {
        self.lease.state
    }

    pub fn expires_at_ms(&self) -> u64 {
        u64::try_from(self.lease.expires_at_ms).unwrap_or(0)
    }
}

/// Whether `class` is a check lane. A check lane is never the holder's work:
/// the holder's own write and review checks route elsewhere, or wait.
/// The jobs a request is attributed to: its requesting job and its owner's
/// job, both stamped by the runner from the caller, never from a payload.
pub(crate) fn request_jobs(request: &CellRequest) -> [Option<&str>; 2] {
    [
        request.requesting_job_id.as_deref(),
        request
            .owner
            .as_ref()
            .and_then(|owner| owner.job_id.as_deref()),
    ]
}

/// Whether work of `class` attributed to `jobs` is the lease holder's own.
pub(crate) fn admits(view: &LeaseView, class: PlacementWorkClass, jobs: [Option<&str>; 2]) -> bool {
    !class.is_check_lane() && jobs.iter().flatten().any(|job| view.family.contains(*job))
}

pub(crate) fn rejection(view: &LeaseView) -> PlacementRejectionReason {
    PlacementRejectionReason::Leased {
        lease_id: view.lease.id.clone(),
        holder_node_uri: view.lease.holder_node_uri.clone(),
        expires_at_unix_ms: view.expires_at_ms(),
    }
}

/// Why this machine's lease keeps the work off it, or `None`.
pub(super) fn entry_rejection(
    entry: &ExecutorConnectionState,
    class: PlacementWorkClass,
    jobs: [Option<&str>; 2],
) -> Option<PlacementRejectionReason> {
    let view = entry.lease.as_ref()?;
    (!admits(view, class, jobs)).then(|| rejection(view))
}

impl Fleet {
    /// The machine's active lease, if one stands.
    pub fn active_lease(&self, executor_id: &str) -> Option<Arc<LeaseView>> {
        self.drain_projection
            .lock()
            .unwrap()
            .leases
            .get(executor_id)
            .cloned()
    }

    /// Every active lease.
    pub fn active_leases(&self) -> Vec<Arc<LeaseView>> {
        self.drain_projection
            .lock()
            .unwrap()
            .leases
            .values()
            .cloned()
            .collect()
    }

    /// Whether the runner is still reading leases back after a restart, during
    /// which admission stays closed.
    pub fn leases_loading(&self) -> bool {
        self.drain_projection.lock().unwrap().leases_loading
    }

    pub(crate) fn begin_lease_rehydration(&self) {
        let mut projection = self.drain_projection.lock().unwrap();
        projection.leases_loading = true;
        self.stamp_drain_projection(&projection);
    }

    pub(crate) fn finish_lease_rehydration(&self) {
        let mut projection = self.drain_projection.lock().unwrap();
        projection.leases_loading = false;
        self.stamp_drain_projection(&projection);
    }

    /// Publish `view` as the machine's lease and restamp every connection;
    /// waiting work is figured again, as for a drain.
    pub(crate) fn publish_lease(&self, view: LeaseView) {
        let mut projection = self.drain_projection.lock().unwrap();
        projection
            .leases
            .insert(view.lease.executor_id.clone(), Arc::new(view));
        self.stamp_drain_projection(&projection);
    }

    /// Remove the machine's lease if it is `lease_id`, waking the work it held.
    pub(crate) fn withdraw_lease(&self, executor_id: &str, lease_id: &str) -> bool {
        let mut projection = self.drain_projection.lock().unwrap();
        if projection
            .leases
            .get(executor_id)
            .is_none_or(|view| view.lease.id != lease_id)
        {
            return false;
        }
        projection.leases.remove(executor_id);
        projection.lease_admissions.remove(lease_id);
        self.stamp_drain_projection(&projection);
        true
    }

    /// The batches executing on the machine now.
    pub(crate) fn executing_on(&self, executor_id: &str) -> Vec<ExecutingCellRequest> {
        self.lock_connections()
            .get(executor_id)
            .map(|entry| entry.occupancy().executing_requests)
            .unwrap_or_default()
    }

    /// How many waiting requests the lease keeps off the machine.
    pub fn waiting_on_lease(&self, executor_id: &str) -> usize {
        self.parked_against(executor_id)
            .iter()
            .filter(|parked| {
                parked
                    .waits_for
                    .as_deref()
                    .is_some_and(|wait| wait.contains("leased to"))
            })
            .count()
    }

    #[cfg(test)]
    pub(crate) fn publish_lease_for_test(&self, lease: ExecutorLease, family: &[&str]) {
        self.publish_lease(LeaseView {
            lease,
            family: family.iter().map(|job| job.to_string()).collect(),
            warned: false,
            baseline: None,
        });
    }
}

/// Who holds a lease, derived from the acquiring job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Holder {
    pub job_id: String,
    pub node_uri: String,
    pub project_id: String,
    pub issue_number: Option<i64>,
    pub thread_id: Option<String>,
}

/// The holder facts of `job_id`, read from its row.
pub async fn holder_of_job(db: &LocalDb, job_id: &str) -> Result<Holder, String> {
    let row = db
        .query_opt(
            "SELECT j.project_id, i.number, j.thread_id FROM jobs j
               LEFT JOIN issues i ON i.id = j.issue_id
              WHERE j.id = ?1",
            (job_id.to_string(),),
            |row| {
                use cairn_db::storage::RowExt;
                Ok((row.text(0)?, row.opt_i64(1)?, row.opt_text(2)?))
            },
        )
        .await
        .map_err(|error| format!("read the holder job: {error}"))?
        .ok_or_else(|| format!("job {job_id} does not exist"))?;
    let node_uri = cairn_db::lineage::home_uri_for_job(db, job_id)
        .await
        .map_err(|error| format!("resolve the holder node: {error}"))?
        .ok_or_else(|| format!("job {job_id} has no node address"))?;
    Ok(Holder {
        job_id: job_id.to_string(),
        node_uri,
        project_id: row.0,
        issue_number: row.1,
        thread_id: row.2,
    })
}

/// Whether `job_id` is still live: it exists and has not completed, failed or
/// been cancelled.
pub async fn holder_live(db: &LocalDb, job_id: &str) -> Result<bool, String> {
    let status = db
        .query_opt(
            "SELECT status FROM jobs WHERE id = ?1",
            (job_id.to_string(),),
            |row| {
                use cairn_db::storage::RowExt;
                row.text(0)
            },
        )
        .await
        .map_err(|error| format!("read the holder job's status: {error}"))?;
    Ok(status
        .and_then(|status| status.parse::<crate::models::JobStatus>().ok())
        .is_some_and(|status| !status.is_terminal()))
}

/// The holder facts of the run asking, read from its own job: never from
/// anything the run wrote.
pub async fn asker_of_run(db: &LocalDb, run_id: &str) -> Result<Holder, String> {
    let job_id = crate::messages::side_channel::job_id_for_run(db, run_id)
        .await
        .ok_or_else(|| format!("run {run_id} has no job; a lease is held by a node's work"))?;
    holder_of_job(db, &job_id).await
}

/// The machine a lease address names: its stable id and public name.
pub fn machine_of(orch: &Orchestrator, reference: &str) -> Result<(String, String), String> {
    let executor_id = super::management::resolve_executor_reference(orch, reference)?;
    let machine = super::management::public_name(orch, &executor_id);
    Ok((executor_id, machine))
}

/// The authority request a lease acquire raises: `Executor + Lease` at the
/// machine, bound to its exact act (the machine, the asking node and the
/// reason) for a `Once` approval, and carrying the asking run's holder facts
/// for a standing one to bind.
pub fn lease_request(
    orch: &Orchestrator,
    executor_id: &str,
    machine: &str,
    asker: &Holder,
    run_id: &str,
    reason: &str,
) -> cairn_common::authorization::AuthorityRequest {
    use cairn_common::authorization::{
        ActDigest, AuthorityAction, AuthorityMutation, AuthorityPlace, AuthorityRequest,
        AuthorityScope,
    };
    let runner = orch.anon_device_manager.device_id();
    let device = super::management::executor_device_id(orch, executor_id);
    let act = ActDigest::of("executor.lease", |encoder| {
        encoder.field("runner", &runner);
        encoder.field("executor", executor_id);
        encoder.field("device", &device);
        encoder.field("node", &asker.node_uri);
        encoder.field("reason", reason);
    });
    let project = asker
        .node_uri
        .strip_prefix("cairn://p/")
        .and_then(|rest| rest.split('/').next())
        .unwrap_or(&asker.project_id)
        .to_string();
    AuthorityRequest::new(
        AuthorityScope::new(
            AuthorityPlace::Executor {
                runner_device_id: runner,
                executor_id: executor_id.to_string(),
                device_id: device,
            },
            AuthorityAction::Lease,
        ),
        AuthorityMutation::Create,
        format!(
            "{project} wants {machine} to itself: {reason} (asked by {})",
            asker.node_uri
        ),
    )
    .with_act(act)
    .with_holder(cairn_common::standing_grant::HolderFacts {
        project_id: asker.project_id.clone(),
        run_id: run_id.to_string(),
        thread_id: asker.thread_id.clone(),
        issue: None,
    })
}

/// The job named by a node or task URI, if any.
pub async fn job_for_node_uri(db: &LocalDb, uri: &str) -> Option<String> {
    use cairn_uri::CairnResource;
    let (project, number, exec_seq, node_id, task) = match cairn_uri::parse_uri(uri)? {
        CairnResource::Node {
            project,
            number,
            exec_seq,
            node_id,
        } => (project, number, exec_seq, node_id, None),
        CairnResource::Task {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        } => (project, number, exec_seq, node_id, Some(task_name)),
        _ => return None,
    };
    cairn_core_base::jobs::queries::job_id_for_node_coordinate(
        db,
        &cairn_uri::canonical_project(&project),
        number,
        exec_seq,
        &node_id,
        task.as_deref(),
    )
    .await
    .ok()
    .flatten()
}

/// The holder job and every job descended from it through `parent_job_id`.
pub async fn family_of(db: &LocalDb, holder_job_id: &str) -> Result<HashSet<String>, String> {
    let mut family = HashSet::from([holder_job_id.to_string()]);
    let mut frontier = vec![holder_job_id.to_string()];
    for _ in 0..MAX_FAMILY_DEPTH {
        if frontier.is_empty() {
            break;
        }
        let mut next = Vec::new();
        for parent in frontier {
            let children = db
                .query_all(
                    "SELECT id FROM jobs WHERE parent_job_id = ?1",
                    (parent,),
                    |row| {
                        use cairn_db::storage::RowExt;
                        row.text(0)
                    },
                )
                .await
                .map_err(|error| format!("read the holder's tasks: {error}"))?;
            for child in children {
                if family.insert(child.clone()) {
                    next.push(child);
                }
            }
        }
        frontier = next;
    }
    Ok(family)
}

fn ttl_ms(minutes: Option<u64>) -> Result<u64, String> {
    let minutes = minutes.unwrap_or(DEFAULT_TTL_MINUTES);
    if minutes == 0 || minutes > MAX_TTL_MINUTES {
        return Err(format!(
            "ttlMinutes must be between 1 and {MAX_TTL_MINUTES}; it was {minutes}"
        ));
    }
    Ok(minutes * 60_000)
}

/// What an acquire asks for. Every holder fact is derived from `holder_job_id`.
#[derive(Debug, Clone)]
pub struct AcquireRequest {
    pub executor_id: String,
    pub executor_name: String,
    pub holder_job_id: String,
    pub reason: String,
    pub ttl_minutes: Option<u64>,
    pub principal: String,
    pub grant_id: Option<String>,
}

/// What an acquire came to.
#[derive(Debug, Clone)]
pub enum Acquired {
    New(Arc<LeaseView>),
    /// The caller's family already holds the machine; nothing changed.
    Already(Arc<LeaseView>),
}

impl Acquired {
    pub fn view(&self) -> &Arc<LeaseView> {
        match self {
            Self::New(view) | Self::Already(view) => view,
        }
    }
}

fn held_by_another(view: &LeaseView) -> String {
    format!(
        "{} is leased to {} until {} ({}); a second holder is refused and retries once the lease ends",
        view.lease.executor_name,
        view.lease.holder_node_uri,
        cairn_common::executor_protocol::describe_clock(view.expires_at_ms()),
        cairn_common::executor_protocol::describe_remaining(view.expires_at_ms()),
    )
}

/// Acquire a lease on one machine. The authority gate has already passed.
/// Inference placement's hold is taken before the row is written, so a pin or
/// a running verification refuses the acquire with nothing written. The
/// lease starts `quiescing`: its placement hold stands at once, and the tick
/// moves it to `active` once nothing but the holder runs there.
pub async fn acquire(orch: &Orchestrator, request: AcquireRequest) -> Result<Acquired, String> {
    let ttl = ttl_ms(request.ttl_minutes)?;
    let db = &orch.db.local;
    let _transition = TRANSITIONS.lock().await;
    // Removal holds this lock from its lease check to its commit, so a machine
    // still enrolled here stays enrolled until this lease is published.
    let enrolled = crate::config::settings::load_fleet(&orch.config_dir)
        .remote_executors
        .contains_key(&request.executor_id)
        || orch.fleet.has_attached_executor(&request.executor_id);
    if !enrolled {
        return Err(format!(
            "{} is no longer enrolled; nothing was leased",
            request.executor_name
        ));
    }
    if let Some(view) = orch.fleet.active_lease(&request.executor_id) {
        if view.family.contains(&request.holder_job_id) {
            return Ok(Acquired::Already(view));
        }
        return Err(held_by_another(&view));
    }
    let blockers = orch.fleet.drain_blockers(&request.executor_id);
    if !blockers.is_empty() {
        return Err(format!(
            "{} is drained, and a drain refuses a lease's holder too: {}",
            request.executor_name,
            blockers
                .iter()
                .map(|blocker| blocker.describe())
                .collect::<Vec<_>>()
                .join("; ")
        ));
    }
    let holder = holder_of_job(db, &request.holder_job_id).await?;
    if !holder_live(db, &holder.job_id).await? {
        return Err(format!(
            "{} has ended; a lease is held by live work only",
            holder.node_uri
        ));
    }
    let family = family_of(db, &holder.job_id).await?;
    let now = unix_time_ms();
    let lease = ExecutorLease {
        id: uuid::Uuid::new_v4().to_string(),
        executor_id: request.executor_id.clone(),
        executor_name: request.executor_name.clone(),
        holder_job_id: holder.job_id.clone(),
        holder_node_uri: holder.node_uri.clone(),
        holder_project_id: holder.project_id.clone(),
        holder_issue_number: holder.issue_number,
        holder_thread_id: holder.thread_id.clone(),
        reason: request.reason.clone(),
        state: LeaseState::Quiescing,
        authorized_by_grant_id: request.grant_id.clone(),
        acquired_by_principal: request.principal.clone(),
        acquired_at_ms: now as i64,
        quiesced_at_ms: None,
        renewed_at_ms: now as i64,
        expires_at_ms: (now + ttl) as i64,
        released_at_ms: None,
        release_cause: None,
        released_by_principal: None,
    };
    // A verification claim holds this lock across its lease check and its
    // running row's insert; holding it here across the hold and the insert
    // makes the two exclude each other.
    let inventory = crate::orchestrator::inference::INVENTORY.lock().await;
    super::models::hold_machine(
        db,
        orch.fleet.as_ref(),
        &lease.executor_name,
        &lease.id,
        &lease.holder_node_uri,
        now as i64,
    )
    .await
    .map_err(|why| format!("{} cannot be leased: {why}", lease.executor_name))?;
    let inserted = store::insert_quiescing(db, &lease).await;
    drop(inventory);
    match inserted {
        Ok(Inserted::Inserted) => {}
        Ok(Inserted::Held(other)) => {
            super::models::release_machine(orch.fleet.as_ref(), &lease.executor_name, &lease.id)
                .await;
            return Err(format!(
                "{} is leased to {} until {}; a second holder is refused and retries once the lease ends",
                other.executor_name,
                other.holder_node_uri,
                cairn_common::executor_protocol::describe_clock(
                    u64::try_from(other.expires_at_ms).unwrap_or(0)
                ),
            ));
        }
        Err(error) => {
            super::models::release_machine(orch.fleet.as_ref(), &lease.executor_name, &lease.id)
                .await;
            return Err(format!("write the lease: {error}"));
        }
    }
    record(orch, &lease, "acquired", Some(&request.principal));
    // Published with the machine's current report count: quiet is judged only
    // on reports made after the hold took effect.
    orch.fleet.publish_lease(LeaseView {
        baseline: orch.fleet.snapshot_receipt(&lease.executor_id),
        lease,
        family,
        warned: false,
    });
    let view = orch
        .fleet
        .active_lease(&request.executor_id)
        .ok_or_else(|| "the lease was released as it was acquired".to_string())?;
    Ok(Acquired::New(view))
}

/// What became of a lease while its acquire waited for it to turn active.
#[derive(Debug, Clone)]
pub enum Awaited {
    /// The lease stands, active or still quiescing at the end of the wait.
    Standing(Arc<LeaseView>),
    /// The lease ended during the wait, with the cause its record names.
    Ended(Option<ReleaseCause>),
    /// The lease ended during the wait and another took the machine.
    Replaced(Arc<LeaseView>),
}

/// Wait up to `hold` for lease `lease_id` on the machine to turn active,
/// ticking it meanwhile so the answer does not wait on the next tick.
pub async fn await_active(
    orch: &Orchestrator,
    executor_id: &str,
    lease_id: &str,
    hold: Duration,
) -> Awaited {
    let deadline = tokio::time::Instant::now() + hold;
    loop {
        let Some(view) = orch.fleet.active_lease(executor_id) else {
            let cause = store::by_id(&orch.db.local, lease_id)
                .await
                .ok()
                .flatten()
                .and_then(|lease| lease.release_cause);
            return Awaited::Ended(cause);
        };
        if view.lease.id != lease_id {
            return Awaited::Replaced(view);
        }
        if view.lease.state == LeaseState::Active || tokio::time::Instant::now() >= deadline {
            return Awaited::Standing(view);
        }
        if let Err(error) = tick_one(orch, executor_id, unix_time_ms()).await {
            log::debug!("machine lease {lease_id}: {error}");
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// Extend lease `lease_id` to now plus `ttl_minutes` (or the TTL it was last
/// renewed with).
pub async fn renew(
    orch: &Orchestrator,
    executor_id: &str,
    lease_id: &str,
    ttl_minutes: Option<u64>,
) -> Result<Arc<LeaseView>, String> {
    let _transition = TRANSITIONS.lock().await;
    let view = orch
        .fleet
        .active_lease(executor_id)
        .filter(|view| view.lease.id == lease_id)
        .ok_or_else(|| format!("lease {lease_id} is not active"))?;
    let ttl = match ttl_minutes {
        Some(minutes) => ttl_ms(Some(minutes))?,
        None => last_ttl_ms(&view.lease),
    };
    let now = unix_time_ms();
    let expires = now + ttl;
    if !store::renew(&orch.db.local, lease_id, now as i64, expires as i64)
        .await
        .map_err(|error| format!("renew the lease: {error}"))?
    {
        return Err(format!("lease {lease_id} has been released"));
    }
    let mut renewed = (*view).clone();
    renewed.lease.renewed_at_ms = now as i64;
    renewed.lease.expires_at_ms = expires as i64;
    renewed.warned = false;
    orch.fleet.publish_lease(renewed);
    orch.fleet
        .active_lease(executor_id)
        .ok_or_else(|| "the lease was released as it was renewed".to_string())
}

fn last_ttl_ms(lease: &ExecutorLease) -> u64 {
    u64::try_from(lease.expires_at_ms - lease.renewed_at_ms)
        .unwrap_or(DEFAULT_TTL_MINUTES * 60_000)
        .max(60_000)
}

/// End lease `lease_id`. `None` when it was already released: exactly one
/// release wins. Every release updates the row, then the projection, lifts
/// inference placement's hold, wakes the work it held, journals a runner
/// event and, unless the holder released it, tells the holder.
pub async fn release(
    orch: &Orchestrator,
    lease_id: &str,
    cause: ReleaseCause,
    principal: Option<&str>,
    reason: Option<&str>,
) -> Result<Option<ExecutorLease>, String> {
    let _transition = TRANSITIONS.lock().await;
    let released = store::release(
        &orch.db.local,
        lease_id,
        cause,
        principal,
        unix_time_ms() as i64,
    )
    .await
    .map_err(|error| format!("release the lease: {error}"))?;
    if let Some(released) = &released {
        finish_release(orch, released, cause, principal, reason).await;
    }
    Ok(released)
}

/// Everything a release owes after its row changed, under [`TRANSITIONS`].
async fn finish_release(
    orch: &Orchestrator,
    released: &ExecutorLease,
    cause: ReleaseCause,
    principal: Option<&str>,
    reason: Option<&str>,
) {
    orch.fleet
        .withdraw_lease(&released.executor_id, &released.id);
    super::models::release_machine(orch.fleet.as_ref(), &released.executor_name, &released.id)
        .await;
    record(orch, released, cause.as_str(), principal);
    let said = match cause {
        ReleaseCause::HolderRelease | ReleaseCause::HolderEnded | ReleaseCause::RestartOrphan => {
            None
        }
        ReleaseCause::OperatorRevoke => Some(format!(
            "Your lease on {} was ended by the operator{}. Placement admits other work there again.",
            released.executor_name,
            reason.map(|why| format!(": {why}")).unwrap_or_default()
        )),
        ReleaseCause::Expired => Some(format!(
            "Your lease on {} expired without renewal and was released. Acquire it again to take the machine back.",
            released.executor_name
        )),
    };
    if let Some(said) = said {
        tell(orch, released, &format!("released:{}", released.id), &said).await;
    }
}

/// Release every lease `job_id` holds, as its holder ended. Called at the
/// job's settlement; the tick catches any terminal status it misses.
pub async fn release_for_holder(orch: &Orchestrator, job_id: &str) {
    for view in orch.fleet.active_leases() {
        if view.lease.holder_job_id == job_id {
            if let Err(error) =
                release(orch, &view.lease.id, ReleaseCause::HolderEnded, None, None).await
            {
                log::warn!("machine lease {}: {error}", view.lease.id);
            }
        }
    }
}

fn record(orch: &Orchestrator, lease: &ExecutorLease, change: &str, principal: Option<&str>) {
    orch.fleet.runner_events.record(
        RunnerEvent::new(RunnerEventKind::ExecutorLeaseChanged)
            .executor(lease.executor_id.clone())
            .cause(format!(
                "machine lease {} on {} for {}: {change}",
                lease.id, lease.executor_name, lease.holder_node_uri
            ))
            .detail(json!({
                "leaseId": lease.id,
                "change": change,
                "holder": lease.holder_node_uri,
                "holderJobId": lease.holder_job_id,
                "principal": principal,
                "authorizedByGrantId": lease.authorized_by_grant_id,
                "expiresAtMs": lease.expires_at_ms,
            })),
    );
}

/// Tell the holder something once per key.
async fn tell(orch: &Orchestrator, lease: &ExecutorLease, key: &str, said: &str) {
    let job = lease.holder_job_id.clone();
    let key = format!("machine-lease:{key}");
    let said = said.to_string();
    let written = orch
        .db
        .local
        .write(move |conn| {
            let (job, key, said) = (job.clone(), key.clone(), said.clone());
            Box::pin(async move {
                crate::messages::delivery::insert_system_direct_push_once_conn(
                    conn,
                    &job,
                    None,
                    &said,
                    DeliveryUrgency::Queue,
                    &key,
                )
                .await
            })
        })
        .await;
    if let Err(error) = written {
        log::warn!(
            "machine lease {}: could not tell its holder: {error}",
            lease.id
        );
    }
}

/// What keeps a lease from being quiet: the other callers' work that runs
/// there or may (an offer not yet reported, a machine not reporting), and the
/// inference deployments still stopping.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Unquiet {
    pub batches: Vec<String>,
    pub inference: Vec<String>,
}

impl Unquiet {
    pub fn is_empty(&self) -> bool {
        self.batches.is_empty() && self.inference.is_empty()
    }
}

/// The batches on the machine that are not the holder's, in words.
fn foreign_batches(
    executing: &[ExecutingCellRequest],
    now: u64,
    holder_runs: impl Fn(&ExecutingCellRequest) -> bool,
) -> Vec<String> {
    executing
        .iter()
        .filter(|request| !holder_runs(request))
        .map(|request| {
            let owner = request
                .owner
                .as_ref()
                .map(|owner| match (&owner.project_key, owner.issue_number) {
                    (Some(project), Some(number)) => format!("{project}/{number}"),
                    _ => owner.project_id.clone(),
                })
                .unwrap_or_else(|| "unattributed work".to_string());
            format!(
                "{} ({owner}, {:?}, running {}s)",
                request.request_id,
                request.command_class,
                now.saturating_sub(request.started_at_unix_ms) / 1_000
            )
        })
        .collect()
}

impl Fleet {
    /// The machine's current link generation and how many reports it has
    /// delivered on it, or `None` while it is not attached.
    pub(crate) fn snapshot_receipt(
        &self,
        executor_id: &str,
    ) -> Option<super::health::SnapshotReceipt> {
        self.lock_connections()
            .get(executor_id)
            .map(|entry| super::health::SnapshotReceipt {
                generation: entry.generation,
                received: entry.snapshots_received,
            })
    }

    /// Why the other callers' work on the lease's machine cannot be shown
    /// finished: the machine is not attached, it has not reported twice since
    /// the hold took effect (an admission sent just before it may not be in
    /// the last report yet), it reports another caller's batch executing, or
    /// an offer of another caller's work there is still out.
    pub(crate) fn foreign_work(&self, view: &LeaseView, now: u64) -> Vec<String> {
        let mut still = Vec::new();
        let executing = {
            let connections = self.lock_connections();
            let Some(entry) = connections.get(&view.lease.executor_id) else {
                return vec![
                    "the machine is not attached, so what still runs there is unknown".to_string(),
                ];
            };
            let reported = match view.baseline {
                Some(baseline) if baseline.generation == entry.generation => {
                    entry.snapshots_received >= baseline.received + 2
                }
                // A link that came up since the hold reports from scratch.
                _ => entry.snapshots_received >= 1,
            };
            if !reported {
                still.push(
                    "waiting for the machine to report what runs there since the lease began"
                        .to_string(),
                );
            }
            entry.occupancy().executing_requests
        };
        still.extend(foreign_batches(&executing, now, |request| {
            self.holder_runs(view, request)
        }));
        for request in self.offered_requests_on(&view.lease.executor_id) {
            if !admits(view, request.placement_work_class, request_jobs(&request)) {
                still.push(format!(
                    "{} (offered before the lease, not yet reported)",
                    request.request_id
                ));
            }
        }
        still
    }

    /// Whether running work is the holder's own: attributed to its family and
    /// not a check lane. A check lane never rides the lease, even one a holder
    /// job started before it acquired, so it is judged here as placement
    /// judges it: by its cell's check priority, or by the class its queue
    /// entry was placed under.
    pub(crate) fn holder_runs(&self, view: &LeaseView, request: &ExecutingCellRequest) -> bool {
        use cairn_common::wire_vocabulary::CellPriority;
        let attributed = request
            .owner
            .as_ref()
            .and_then(|owner| owner.job_id.as_deref())
            .is_some_and(|job| view.family.contains(job));
        if !attributed {
            return false;
        }
        let check_priority = matches!(
            request.priority,
            Some(CellPriority::ReviewCheck | CellPriority::WriteCheck)
        );
        let check_class = self
            .queue
            .work_class_of(&request.request_id)
            .is_some_and(PlacementWorkClass::is_check_lane);
        !check_priority && !check_class
    }

    /// When the lease last admitted its holder's work, if since the projection
    /// last held it.
    pub(crate) fn lease_admitted_at(&self, lease_id: &str) -> Option<u64> {
        self.drain_projection
            .lock()
            .unwrap()
            .lease_admissions
            .get(lease_id)
            .copied()
    }
}

/// What keeps the lease from quiet now.
pub async fn unquiet(orch: &Orchestrator, view: &LeaseView) -> Result<Unquiet, String> {
    Ok(Unquiet {
        batches: orch.fleet.foreign_work(view, unix_time_ms()),
        inference: super::models::machine_unquiet(
            &orch.db.local,
            orch.fleet.as_ref(),
            &view.lease.executor_name,
        )
        .await?,
    })
}

/// Every lease transition, durable and projected, happens under this lock:
/// a renewal, a release, an acquire and a tick never interleave, and each
/// reads the lease as the last transition left it. Taken before the inference
/// `INVENTORY` lock and the models book, never after.
static TRANSITIONS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Hold every lease transition off while a machine is removed: from the check
/// that it is not leased until its enrollment is revoked, no acquire commits.
pub(crate) async fn hold_transitions() -> tokio::sync::MutexGuard<'static, ()> {
    TRANSITIONS.lock().await
}

/// What a tick does about a lease's expiry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExpiryStep {
    Renew,
    Expire,
    Keep,
}

/// Activity is credited before expiry is decided: holder work admitted or
/// running before the deadline renews the lease even when the first tick to
/// see it comes after the deadline. Otherwise activity renews at most once
/// per [`ACTIVITY_RENEWAL_MS`].
pub(crate) fn expiry_step(holder_active: bool, now: u64, lease: &ExecutorLease) -> ExpiryStep {
    let expires_ms = u64::try_from(lease.expires_at_ms).unwrap_or(0);
    let renewed_ms = u64::try_from(lease.renewed_at_ms).unwrap_or(0);
    let expired = now >= expires_ms;
    if holder_active && (expired || now.saturating_sub(renewed_ms) >= ACTIVITY_RENEWAL_MS) {
        ExpiryStep::Renew
    } else if expired {
        ExpiryStep::Expire
    } else {
        ExpiryStep::Keep
    }
}

impl Fleet {
    /// Whether the holder's own work reached the machine after the lease was
    /// last renewed and before its deadline, or runs there having started
    /// before the deadline.
    pub(crate) fn holder_active_before_deadline(&self, view: &LeaseView) -> bool {
        let expires_ms = view.expires_at_ms();
        let renewed_ms = u64::try_from(view.lease.renewed_at_ms).unwrap_or(0);
        self.executing_on(&view.lease.executor_id)
            .iter()
            .any(|request| {
                request.started_at_unix_ms < expires_ms && self.holder_runs(view, request)
            })
            || self
                .lease_admitted_at(&view.lease.id)
                .is_some_and(|at| at > renewed_ms && at < expires_ms)
    }
}

/// One lease's tick, on the machine's lease as it stands: release it if its
/// holder ended or it expired, refresh its family, renew it for holder
/// activity, warn before expiry, and keep its state matched to whether the
/// machine is quiet.
async fn tick_one(orch: &Orchestrator, executor_id: &str, now: u64) -> Result<(), String> {
    let _transition = TRANSITIONS.lock().await;
    let Some(view) = orch.fleet.active_lease(executor_id) else {
        return Ok(());
    };
    let view = (*view).clone();
    let db = &orch.db.local;
    if !holder_live(db, &view.lease.holder_job_id).await? {
        if let Some(released) = store::release(
            db,
            &view.lease.id,
            ReleaseCause::HolderEnded,
            None,
            now as i64,
        )
        .await
        .map_err(|error| format!("release the lease: {error}"))?
        {
            finish_release(orch, &released, ReleaseCause::HolderEnded, None, None).await;
        }
        return Ok(());
    }
    let mut next = view.clone();
    next.family = family_of(db, &view.lease.holder_job_id).await?;
    let step = expiry_step(
        orch.fleet.holder_active_before_deadline(&next),
        now,
        &view.lease,
    );
    if step == ExpiryStep::Renew {
        let ttl = last_ttl_ms(&view.lease);
        if !store::renew(db, &view.lease.id, now as i64, (now + ttl) as i64)
            .await
            .map_err(|error| format!("renew the lease: {error}"))?
        {
            // Released meanwhile; its release published its own withdrawal.
            return Ok(());
        }
        next.lease.renewed_at_ms = now as i64;
        next.lease.expires_at_ms = (now + ttl) as i64;
        next.warned = false;
    } else if step == ExpiryStep::Expire {
        // Conditional on the expiry still having passed: a renewal that
        // committed first wins.
        if let Some(released) = store::expire(db, &view.lease.id, now as i64)
            .await
            .map_err(|error| format!("expire the lease: {error}"))?
        {
            finish_release(orch, &released, ReleaseCause::Expired, None, None).await;
        }
        return Ok(());
    }
    if !next.warned && next.expires_at_ms().saturating_sub(now) <= EXPIRY_WARNING_MS {
        next.warned = true;
        tell(
            orch,
            &next.lease,
            &format!("expiring:{}:{}", next.lease.id, next.lease.expires_at_ms),
            &format!(
                "Your lease on {} expires {} unless it is renewed: write({{changes:[{{target:\"cairn://executors/{}/lease\",mode:\"patch\",payload:{{action:\"renew\"}}}}]}}). Running work of yours on the machine renews it too.",
                next.lease.executor_name,
                cairn_common::executor_protocol::describe_remaining(next.expires_at_ms()),
                next.lease.executor_name
            ),
        )
        .await;
    }
    let mut still = orch.fleet.foreign_work(&next, now);
    still.extend(
        super::models::machine_unquiet(db, orch.fleet.as_ref(), &next.lease.executor_name).await?,
    );
    match (next.lease.state, still.is_empty()) {
        (LeaseState::Quiescing, true)
            if store::mark_active(db, &next.lease.id, now as i64)
                .await
                .map_err(|error| format!("mark the lease active: {error}"))? =>
        {
            next.lease.state = LeaseState::Active;
            next.lease.quiesced_at_ms = Some(now as i64);
            record(orch, &next.lease, "active", None);
            tell(
                    orch,
                    &next.lease,
                    &format!("active:{}", next.lease.id),
                    &format!(
                        "Your lease on {} is active (quiet): no other caller's work or inference model runs there now.",
                        next.lease.executor_name
                    ),
                )
                .await;
        }
        // Quiet is not assumed to last: a machine that stops showing it,
        // or a link that drops, is quiescing again until it shows it anew.
        (LeaseState::Active, false)
            if store::mark_quiescing(db, &next.lease.id)
                .await
                .map_err(|error| format!("mark the lease quiescing: {error}"))? =>
        {
            next.lease.state = LeaseState::Quiescing;
            next.lease.quiesced_at_ms = None;
            next.baseline = orch.fleet.snapshot_receipt(&next.lease.executor_id);
            record(orch, &next.lease, "quiescing", None);
        }
        _ => {}
    }
    if next != view {
        orch.fleet.publish_lease(next);
    }
    Ok(())
}

/// Tick every active lease once.
pub async fn tick(orch: &Orchestrator) {
    let now = unix_time_ms();
    for view in orch.fleet.active_leases() {
        if let Err(error) = tick_one(orch, &view.lease.executor_id, now).await {
            log::warn!(
                "machine lease {}: {error}; retried next tick",
                view.lease.id
            );
        }
    }
}

/// Read every unreleased lease back after a restart, before admission opens
/// and before the first inference pass: a lease whose holder has ended is
/// released as an orphan, and the rest stand with at least
/// [`RESTART_GRACE_MS`] left, quiescing until the machine shows it is quiet.
pub async fn rehydrate(orch: &Orchestrator) -> Result<(), String> {
    let _transition = TRANSITIONS.lock().await;
    let db = &orch.db.local;
    let now = unix_time_ms();
    for lease in store::active_all(db)
        .await
        .map_err(|error| format!("read machine leases: {error}"))?
    {
        if !holder_live(db, &lease.holder_job_id).await? {
            store::release(db, &lease.id, ReleaseCause::RestartOrphan, None, now as i64)
                .await
                .map_err(|error| format!("release an orphaned lease: {error}"))?;
            record(orch, &lease, ReleaseCause::RestartOrphan.as_str(), None);
            continue;
        }
        let mut lease = lease;
        let floor = (now + RESTART_GRACE_MS) as i64;
        if lease.expires_at_ms < floor {
            store::renew(db, &lease.id, lease.renewed_at_ms, floor)
                .await
                .map_err(|error| format!("extend a rehydrated lease: {error}"))?;
            lease.expires_at_ms = floor;
        }
        if lease.state == LeaseState::Active
            && store::mark_quiescing(db, &lease.id)
                .await
                .map_err(|error| format!("mark a rehydrated lease quiescing: {error}"))?
        {
            lease.state = LeaseState::Quiescing;
            lease.quiesced_at_ms = None;
        }
        super::models::rehydrate_hold(
            orch.fleet.as_ref(),
            &lease.executor_name,
            &lease.id,
            &lease.holder_node_uri,
        )
        .await;
        let family = family_of(db, &lease.holder_job_id).await?;
        record(orch, &lease, "rehydrated", None);
        orch.fleet.publish_lease(LeaseView {
            baseline: None,
            lease,
            family,
            warned: false,
        });
    }
    Ok(())
}

/// Rehydrate, retrying until it succeeds, then open admission and keep
/// ticking. Admission stays closed while the leases are unread.
pub fn spawn(orch: &Orchestrator) {
    orch.fleet.begin_lease_rehydration();
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        loop {
            match rehydrate(&orch).await {
                Ok(()) => break,
                Err(error) => {
                    log::warn!("machine leases could not be read back: {error}; retrying");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            }
        }
        orch.fleet.finish_lease_rehydration();
        let mut ticks = tokio::time::interval(TICK);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticks.tick().await;
            tick(&orch).await;
        }
    });
}

tokio::task_local! {
    /// The job a resident process start is made for, as its caller's own
    /// authenticated run names it ([`Fleet::operate_residency_as`]).
    pub(crate) static CALLER_JOB: Option<String>;
}

/// The job the residency operation in progress is made for, if its caller
/// named one.
pub(crate) fn current_caller() -> Option<String> {
    CALLER_JOB.try_with(Clone::clone).ok().flatten()
}

impl Fleet {
    /// [`Fleet::operate_residency`] for `caller_job`: a process it starts is
    /// judged at placement as that job's work, whoever holds the residency it
    /// starts in. A start with no caller is no one's work, so a lease admits
    /// it only if nothing leases the machine.
    pub async fn operate_residency_as(
        &self,
        orch: &Orchestrator,
        operation: cairn_common::executor_protocol::ResidencyOperation,
        caller_job: Option<String>,
    ) -> cairn_common::executor_protocol::ResidencyResult {
        CALLER_JOB
            .scope(caller_job, self.operate_residency(orch, operation))
            .await
    }
}
