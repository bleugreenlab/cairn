use crate::drain_projection::{LeaseView, SnapshotReceipt};
use cairn_common::executor_protocol::{DrainBlocker, ExecutingCellRequest, PlacementWorkClass};
use cairn_core_base::storage::LocalDb;
use cairn_db::storage::executor_leases::{
    self as store, CapacityReservation, ExecutorLease, Inserted, LeaseScope, LeaseState,
    ReleaseCause,
};
use std::{collections::HashSet, sync::Arc, time::Duration};

/// How long a lease stands without renewal unless its acquire asks otherwise.
pub const DEFAULT_TTL_MINUTES: u64 = 30;
/// The longest a lease may stand without renewal.
pub const MAX_TTL_MINUTES: u64 = 240;
/// The least a lease rehydrated across a restart has left, so its holder has
/// time to notice the restart and renew.
pub const RESTART_GRACE_MS: u64 = 10 * 60_000;
/// How long before expiry the holder is warned.
pub const EXPIRY_WARNING_MS: u64 = 5 * 60_000;
/// How often a lease's holder activity renews it, at most.
pub const ACTIVITY_RENEWAL_MS: u64 = 60_000;
/// How often the lease tick runs.
pub const TICK: Duration = Duration::from_secs(3);
/// How long an acquire waits for the lease to turn active before it answers
/// `quiescing`.
pub const ACQUIRE_HOLD: Duration = Duration::from_secs(110);

pub fn ttl_ms(minutes: Option<u64>) -> Result<u64, String> {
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

pub fn held_by_another(view: &LeaseView) -> String {
    format!(
        "{} is leased to {} until {} ({}); a second holder is refused and retries once the lease ends",
        view.lease.executor_name,
        view.lease.holder_node_uri,
        cairn_common::executor_protocol::describe_clock(view.expires_at_ms()),
        cairn_common::executor_protocol::describe_remaining(view.expires_at_ms()),
    )
}

pub fn last_ttl_ms(lease: &ExecutorLease) -> u64 {
    u64::try_from(lease.expires_at_ms - lease.renewed_at_ms)
        .unwrap_or(DEFAULT_TTL_MINUTES * 60_000)
        .max(60_000)
}

/// Every lease transition, durable and projected, happens under this lock:
/// a renewal, a release, an acquire and a tick never interleave, and each
/// reads the lease as the last transition left it. Taken before the inference
/// `INVENTORY` lock and the models book, never after.
static TRANSITIONS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Hold every lease transition off while a machine is removed: from the check
/// that it is not leased until its enrollment is revoked, no acquire commits.
pub async fn hold_transitions() -> tokio::sync::MutexGuard<'static, ()> {
    TRANSITIONS.lock().await
}

/// What a tick does about a lease's expiry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpiryStep {
    Renew,
    Expire,
    Keep,
}

/// Activity is credited before expiry is decided: holder work admitted or
/// running before the deadline renews the lease even when the first tick to
/// see it comes after the deadline. Otherwise activity renews at most once
/// per [`ACTIVITY_RENEWAL_MS`].
pub fn expiry_step(holder_active: bool, now: u64, lease: &ExecutorLease) -> ExpiryStep {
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

// WHY: An offer not yet reported or an inference deployment still stopping keeps the lease unquiet.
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
pub fn foreign_batches(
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

pub fn reports_after_hold(baseline: Option<SnapshotReceipt>, current: SnapshotReceipt) -> bool {
    match baseline {
        Some(baseline) if baseline.generation == current.generation => {
            current.received >= baseline.received + 2
        }
        // A link that came up since the hold reports from scratch.
        _ => current.received >= 1,
    }
}

/// Whether running work is the holder's own: attributed to its family and
/// not a check lane. A check lane never rides the lease, even one a holder
/// job started before it acquired, so it is judged here as placement
/// judges it: by its cell's check priority, or by the class its queue
/// entry was placed under.
pub fn holder_runs(
    view: &LeaseView,
    request: &ExecutingCellRequest,
    work_class: impl FnOnce() -> Option<PlacementWorkClass>,
) -> bool {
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
    let check_class = work_class().is_some_and(PlacementWorkClass::is_check_lane);
    !check_priority && !check_class
}

/// The deepest task nesting the holder family follows.
const MAX_FAMILY_DEPTH: usize = 64;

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
        .and_then(|status| status.parse::<cairn_domain::JobStatus>().ok())
        .is_some_and(|status| !status.is_terminal()))
}

/// The holder facts of the run asking, read from its own job: never from
/// anything the run wrote.
pub async fn asker_of_run(db: &LocalDb, run_id: &str) -> Result<Holder, String> {
    let job_id = cairn_core_base::jobs::queries::job_id_for_run(db, run_id)
        .await
        .ok_or_else(|| format!("run {run_id} has no job; a lease is held by a node's work"))?;
    holder_of_job(db, &job_id).await
}

pub async fn job_for_node_uri(db: &LocalDb, uri: &str) -> Option<String> {
    use cairn_uri::CairnResource;
    let resource = cairn_uri::delegate_thread_descendant(cairn_uri::parse_uri(uri)?).ok()?;
    let (project, number, exec_seq, node_id, task) = match resource {
        thread @ CairnResource::Thread { .. } => {
            let (project, home) = cairn_uri::thread_root(&thread)?;
            (project, 0, 0, home.session_coordinate(), None)
        }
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

#[async_trait::async_trait]
pub trait LeaseMaintenance: Sync {
    fn db(&self) -> &LocalDb;
    fn active_lease(&self, executor_id: &str) -> Option<Arc<LeaseView>>;
    fn active_leases(&self) -> Vec<Arc<LeaseView>>;
    fn publish_lease(&self, view: LeaseView);
    fn holder_active_before_deadline(&self, view: &LeaseView) -> bool;
    fn snapshot_receipt(&self, executor_id: &str) -> Option<SnapshotReceipt>;
    fn foreign_work(&self, view: &LeaseView, now: u64) -> Vec<String>;
    fn record_transition(&self, lease: &ExecutorLease, change: &str, principal: Option<&str>);
    fn withdraw_lease(&self, executor_id: &str, lease_id: &str);
    fn is_enrolled(&self, executor_id: &str) -> bool;
    fn drain_blockers(&self, executor_id: &str) -> Vec<DrainBlocker>;
    async fn lock_inference_inventory(&self) -> tokio::sync::MutexGuard<'static, ()>;
    async fn hold_inference(&self, lease: &ExecutorLease, now: i64) -> Result<(), String>;
    async fn release_inference(&self, lease: &ExecutorLease);
    async fn notify_holder(&self, lease: &ExecutorLease, key: &str, said: &str);
    async fn inference_unquiet(&self, executor_name: &str) -> Result<Vec<String>, String>;
    async fn restore_inference_hold(&self, lease: &ExecutorLease);
}

/// One lease's tick, on the machine's lease as it stands: release it if its
/// holder ended or it expired, refresh its family, renew it for holder
/// activity, warn before expiry, and keep its state matched to whether the
/// machine is quiet.
async fn tick_one(host: &impl LeaseMaintenance, executor_id: &str, now: u64) -> Result<(), String> {
    let _transition = hold_transitions().await;
    let Some(view) = host.active_lease(executor_id) else {
        return Ok(());
    };
    let view = (*view).clone();
    let db = host.db();
    if matches!(view.lease.scope, LeaseScope::Capacity { .. }) {
        if view.expires_at_ms() <= now {
            if let Some(released) = store::expire(db, &view.lease.id, now as i64)
                .await
                .map_err(|error| format!("expire the capacity lease: {error}"))?
            {
                finish_release(host, &released, ReleaseCause::Expired, None, None).await;
            }
        } else if !view.warned && view.expires_at_ms() - now <= EXPIRY_WARNING_MS {
            host.notify_holder(
                &view.lease,
                &format!("expiring:{}:{}", view.lease.id, view.lease.expires_at_ms),
                &format!(
                    "Your capacity lease {} on {} expires {}. Renew it explicitly with its lease ID.",
                    view.lease.id,
                    view.lease.executor_name,
                    cairn_common::executor_protocol::describe_remaining(view.expires_at_ms()),
                ),
            ).await;
            host.publish_lease(LeaseView {
                warned: true,
                ..view
            });
        }
        return Ok(());
    }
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
            finish_release(host, &released, ReleaseCause::HolderEnded, None, None).await;
        }
        return Ok(());
    }
    let mut next = view.clone();
    next.family = family_of(db, &view.lease.holder_job_id).await?;
    let step = expiry_step(host.holder_active_before_deadline(&next), now, &view.lease);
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
            finish_release(host, &released, ReleaseCause::Expired, None, None).await;
        }
        return Ok(());
    }
    if !next.warned && next.expires_at_ms().saturating_sub(now) <= EXPIRY_WARNING_MS {
        next.warned = true;
        host.notify_holder(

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
    let mut still = host.foreign_work(&next, now);
    still.extend(host.inference_unquiet(&next.lease.executor_name).await?);
    match (next.lease.state, still.is_empty()) {
        (LeaseState::Quiescing, true)
            if store::mark_active(db, &next.lease.id, now as i64)
                .await
                .map_err(|error| format!("mark the lease active: {error}"))? =>
        {
            next.lease.state = LeaseState::Active;
            next.lease.quiesced_at_ms = Some(now as i64);
            host.record_transition(&next.lease, "active", None);
            host.notify_holder(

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
            next.baseline = host.snapshot_receipt(&next.lease.executor_id);
            host.record_transition(&next.lease, "quiescing", None);
        }
        _ => {}
    }
    if next != view {
        host.publish_lease(next);
    }
    Ok(())
}

/// Tick every active lease once.
pub async fn tick(host: &impl LeaseMaintenance) {
    let now = crate::unix_time_ms();
    for view in host.active_leases() {
        if let Err(error) = tick_one(host, &view.lease.executor_id, now).await {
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
pub async fn rehydrate(host: &impl LeaseMaintenance) -> Result<(), String> {
    let _transition = hold_transitions().await;
    let db = host.db();
    let now = crate::unix_time_ms();
    for lease in store::active_all(db)
        .await
        .map_err(|error| format!("read machine leases: {error}"))?
    {
        if matches!(lease.scope, LeaseScope::Capacity { .. }) {
            if lease.expires_at_ms <= now as i64 {
                if let Some(released) = store::expire(db, &lease.id, now as i64)
                    .await
                    .map_err(|error| format!("expire a rehydrated capacity lease: {error}"))?
                {
                    finish_release(host, &released, ReleaseCause::Expired, None, None).await;
                }
            } else {
                host.publish_lease(LeaseView {
                    lease,
                    family: HashSet::new(),
                    baseline: None,
                    warned: false,
                });
            }
            continue;
        }
        if !holder_live(db, &lease.holder_job_id).await? {
            store::release(db, &lease.id, ReleaseCause::RestartOrphan, None, now as i64)
                .await
                .map_err(|error| format!("release an orphaned lease: {error}"))?;
            host.record_transition(&lease, ReleaseCause::RestartOrphan.as_str(), None);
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
        host.restore_inference_hold(&lease).await;
        let family = family_of(db, &lease.holder_job_id).await?;
        host.record_transition(&lease, "rehydrated", None);
        host.publish_lease(LeaseView {
            baseline: None,
            lease,
            family,
            warned: false,
        });
    }
    Ok(())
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
    host: &impl LeaseMaintenance,
    executor_id: &str,
    lease_id: &str,
    hold: Duration,
) -> Awaited {
    let deadline = tokio::time::Instant::now() + hold;
    loop {
        let Some(view) = host.active_lease(executor_id) else {
            let cause = store::by_id(host.db(), lease_id)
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
        if let Err(error) = tick_one(host, executor_id, crate::unix_time_ms()).await {
            log::debug!("machine lease {lease_id}: {error}");
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// Extend lease `lease_id` to now plus `ttl_minutes` (or the TTL it was last
/// renewed with).
pub async fn renew(
    host: &impl LeaseMaintenance,
    executor_id: &str,
    lease_id: &str,
    ttl_minutes: Option<u64>,
) -> Result<Arc<LeaseView>, String> {
    let _transition = hold_transitions().await;
    let view = host
        .active_lease(executor_id)
        .filter(|view| view.lease.id == lease_id)
        .ok_or_else(|| format!("lease {lease_id} is not active"))?;
    if !matches!(view.lease.scope, LeaseScope::Whole) {
        return Err("capacity renewal requires capacity authority".into());
    }
    let ttl = match ttl_minutes {
        Some(minutes) => ttl_ms(Some(minutes))?,
        None => last_ttl_ms(&view.lease),
    };
    let now = crate::unix_time_ms();
    let expires = now + ttl;
    if !store::renew(host.db(), lease_id, now as i64, expires as i64)
        .await
        .map_err(|error| format!("renew the lease: {error}"))?
    {
        return Err(format!("lease {lease_id} has been released"));
    }
    let mut renewed = (*view).clone();
    renewed.lease.renewed_at_ms = now as i64;
    renewed.lease.expires_at_ms = expires as i64;
    renewed.warned = false;
    host.publish_lease(renewed);
    host.active_lease(executor_id)
        .ok_or_else(|| "the lease was released as it was renewed".to_string())
}

/// End lease `lease_id`. `None` when it was already released: exactly one
/// release wins. Every release updates the row, then the projection, lifts
/// inference placement's hold, wakes the work it held, journals a runner
/// event and, unless the holder released it, tells the holder.
pub async fn release(
    host: &impl LeaseMaintenance,
    lease_id: &str,
    cause: ReleaseCause,
    principal: Option<&str>,
    reason: Option<&str>,
) -> Result<Option<ExecutorLease>, String> {
    let transition = hold_transitions().await;
    release_locked(&transition, host, lease_id, cause, principal, reason, None).await
}

async fn release_locked(
    _transition: &tokio::sync::MutexGuard<'static, ()>,
    host: &impl LeaseMaintenance,
    lease_id: &str,
    cause: ReleaseCause,
    principal: Option<&str>,
    reason: Option<&str>,
    appearance: Option<&cairn_common::identity::AppearanceSnapshot>,
) -> Result<Option<ExecutorLease>, String> {
    let released = store::release_with_appearance(
        host.db(),
        lease_id,
        cause,
        principal,
        crate::unix_time_ms() as i64,
        appearance,
    )
    .await
    .map_err(|error| format!("release the lease: {error}"))?;
    if let Some(released) = &released {
        finish_release(host, released, cause, principal, reason).await;
    }
    Ok(released)
}

pub async fn release_for_workspace_teardown(
    host: &impl LeaseMaintenance,
    executor_id: &str,
) -> Result<(), String> {
    if let Some(lease) = store::active_for_executor(host.db(), executor_id)
        .await
        .map_err(|error| format!("read active executor lease: {error}"))?
    {
        release(
            host,
            &lease.id,
            ReleaseCause::OperatorRevoke,
            None,
            Some("workspace teardown"),
        )
        .await?;
    }
    Ok(())
}

/// Everything a release owes after its row changed, under [`TRANSITIONS`].
async fn finish_release(
    host: &impl LeaseMaintenance,
    released: &ExecutorLease,
    cause: ReleaseCause,
    principal: Option<&str>,
    reason: Option<&str>,
) {
    host.withdraw_lease(&released.executor_id, &released.id);
    if matches!(released.scope, LeaseScope::Whole) {
        host.release_inference(released).await;
    }
    host.record_transition(released, cause.as_str(), principal);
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
        host.notify_holder(released, &format!("released:{}", released.id), &said)
            .await;
    }
}

/// Release every lease `job_id` holds, as its holder ended. Called at the
/// job's settlement; the tick catches any terminal status it misses.
pub async fn release_for_holder(host: &impl LeaseMaintenance, job_id: &str) {
    for view in host.active_leases() {
        if matches!(view.lease.scope, LeaseScope::Whole) && view.lease.holder_job_id == job_id {
            if let Err(error) =
                release(host, &view.lease.id, ReleaseCause::HolderEnded, None, None).await
            {
                log::warn!("machine lease {}: {error}", view.lease.id);
            }
        }
    }
}

/// Acquire a lease on one machine. The authority gate has already passed.
/// Inference placement's hold is taken before the row is written, so a pin or
/// a running verification refuses the acquire with nothing written. The
/// lease starts `quiescing`: its placement hold stands at once, and the tick
/// moves it to `active` once nothing but the holder runs there.
pub async fn acquire(
    host: &impl LeaseMaintenance,
    request: AcquireRequest,
) -> Result<Acquired, String> {
    let ttl = ttl_ms(request.ttl_minutes)?;
    let db = host.db();
    let _transition = hold_transitions().await;
    // Removal holds this lock from its lease check to its commit, so a machine
    // still enrolled here stays enrolled until this lease is published.
    if !host.is_enrolled(&request.executor_id) {
        return Err(format!(
            "{} is no longer enrolled; nothing was leased",
            request.executor_name
        ));
    }
    let blockers = host.drain_blockers(&request.executor_id);
    require_workspace_lease_admission(&blockers)?;
    if let Some(view) = host.active_lease(&request.executor_id) {
        if view.family.contains(&request.holder_job_id) {
            return Ok(Acquired::Already(view));
        }
        return Err(held_by_another(&view));
    }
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
    let now = crate::unix_time_ms();
    let lease = ExecutorLease {
        scope: cairn_db::storage::executor_leases::LeaseScope::Whole,
        capacity_appearance: None,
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
    let inventory = host.lock_inference_inventory().await;
    host.hold_inference(&lease, now as i64)
        .await
        .map_err(|why| format!("{} cannot be leased: {why}", lease.executor_name))?;
    let inserted = store::insert_quiescing(db, &lease).await;
    drop(inventory);
    match inserted {
        Ok(Inserted::Inserted) => {}
        Ok(Inserted::Held(other)) => {
            host.release_inference(&lease).await;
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
            host.release_inference(&lease).await;
            return Err(format!("write the lease: {error}"));
        }
    }
    host.record_transition(&lease, "acquired", Some(&request.principal));
    // Published with the machine's current report count: quiet is judged only
    // on reports made after the hold took effect.
    host.publish_lease(LeaseView {
        baseline: host.snapshot_receipt(&lease.executor_id),
        lease,
        family,
        warned: false,
    });
    let view = host
        .active_lease(&request.executor_id)
        .ok_or_else(|| "the lease was released as it was acquired".to_string())?;
    Ok(Acquired::New(view))
}

fn require_workspace_lease_admission(blockers: &[DrainBlocker]) -> Result<(), String> {
    if blockers.iter().any(|blocker| {
        blocker.owner == cairn_common::workspace_teardown::WORKSPACE_TEARDOWN_FENCE_OWNER
    }) {
        return Err("executor lease admission is sealed for workspace teardown".into());
    }
    Ok(())
}

pub enum CapacityReleaseActor<'a> {
    Owner(&'a str),
    Operator,
}

pub async fn release_capacity(
    transition: &tokio::sync::MutexGuard<'static, ()>,
    host: &impl LeaseMaintenance,
    executor_id: &str,
    lease_id: &str,
    actor: CapacityReleaseActor<'_>,
    reason: Option<&str>,
    appearance: Option<&cairn_common::identity::AppearanceSnapshot>,
) -> Result<Option<ExecutorLease>, String> {
    let view = host
        .active_lease(executor_id)
        .filter(|view| view.id() == lease_id)
        .ok_or_else(|| format!("capacity lease {lease_id} no longer stands"))?;
    let LeaseScope::Capacity {
        owner_principal, ..
    } = &view.lease.scope
    else {
        return Err("expected a capacity lease".into());
    };
    let (cause, owner) = match actor {
        CapacityReleaseActor::Owner(owner) if owner_principal == owner => {
            (ReleaseCause::HolderRelease, owner)
        }
        CapacityReleaseActor::Owner(_) => {
            return Err("only the capacity lease owner may release it".into())
        }
        CapacityReleaseActor::Operator => (ReleaseCause::OperatorRevoke, "operator"),
    };
    if view.expires_at_ms() <= crate::unix_time_ms() {
        return Err("the capacity lease has expired".into());
    }
    release_locked(
        transition,
        host,
        lease_id,
        cause,
        Some(owner),
        reason,
        appearance,
    )
    .await
}

pub async fn publish_capacity_acquire(
    _transition: &tokio::sync::MutexGuard<'static, ()>,
    host: &impl LeaseMaintenance,
    lease: ExecutorLease,
    grant: &cairn_db::storage::authority::CapacityGrantUse,
) -> Result<Arc<LeaseView>, String> {
    if !host.is_enrolled(&lease.executor_id) {
        return Err(format!("{} is no longer enrolled", lease.executor_name));
    }
    require_workspace_lease_admission(&host.drain_blockers(&lease.executor_id))?;
    if let Some(view) = host.active_lease(&lease.executor_id) {
        return Err(held_by_another(&view));
    }
    match store::insert_capacity(host.db(), &lease, grant)
        .await
        .map_err(|error| format!("write the capacity lease: {error}"))?
    {
        Inserted::Inserted => {}
        Inserted::Held(other) => {
            return Err(format!(
                "{} already has lease {}",
                other.executor_name, other.id
            ));
        }
    }
    host.record_transition(&lease, "acquired", Some(&lease.acquired_by_principal));
    let view = LeaseView {
        lease,
        baseline: None,
        family: HashSet::new(),
        warned: false,
    };
    host.publish_lease(view.clone());
    Ok(Arc::new(view))
}

pub struct CapacityChange {
    pub resize: Option<CapacityReservation>,
    pub ttl_minutes: Option<u64>,
}

pub async fn publish_capacity_update(
    _transition: &tokio::sync::MutexGuard<'static, ()>,
    host: &impl LeaseMaintenance,
    view: &LeaseView,
    owner: &str,
    CapacityChange {
        resize,
        ttl_minutes,
    }: CapacityChange,
    grant: Option<&cairn_db::storage::authority::CapacityGrantUse>,
    appearance: Option<&cairn_common::identity::AppearanceSnapshot>,
) -> Result<Arc<LeaseView>, String> {
    let LeaseScope::Capacity {
        reservation,
        owner_principal,
    } = &view.lease.scope
    else {
        return Err("expected a capacity lease".into());
    };
    if owner_principal != owner {
        return Err("only the capacity lease owner may update it".into());
    }
    let shrinks = ttl_minutes.is_none()
        && resize.is_some_and(|next| {
            next != *reservation
                && next.cores <= reservation.cores
                && next.memory_bytes <= reservation.memory_bytes
        });
    if !shrinks {
        require_workspace_lease_admission(&host.drain_blockers(&view.lease.executor_id))?;
    }
    if let Some(grant) = grant {
        use cairn_common::authorization::LeaseOperation;
        let expected_operation = if resize.is_some() {
            LeaseOperation::Resize
        } else {
            LeaseOperation::Renew
        };
        if grant.request.facts.lease_operation != Some(expected_operation) {
            return Err("the approval does not cover this lease operation".into());
        }
    }
    let now = crate::unix_time_ms();
    let reservation = resize.unwrap_or(*reservation);
    let ttl = match (resize, ttl_minutes) {
        (_, Some(minutes)) => Some(ttl_ms(Some(minutes))?),
        (None, None) => Some(last_ttl_ms(&view.lease)),
        (Some(_), None) => None,
    };
    let renewed = ttl.map_or(view.lease.renewed_at_ms, |_| now as i64);
    let expires = ttl.map_or(view.lease.expires_at_ms, |ttl| (now + ttl) as i64);
    if !store::update_capacity(
        host.db(),
        &view.lease,
        reservation,
        now as i64,
        store::CapacityDeadline {
            renewed_at_ms: renewed,
            expires_at_ms: expires,
        },
        grant,
        appearance,
    )
    .await
    .map_err(|error| format!("write the capacity lease update: {error}"))?
    {
        return Err("capacity lease expired or changed before the update committed".into());
    }
    let mut next = view.clone();
    next.lease.scope = LeaseScope::Capacity {
        reservation,
        owner_principal: owner.to_owned(),
    };
    next.lease.renewed_at_ms = renewed;
    if let Some(appearance) = appearance {
        next.lease.capacity_appearance = Some(appearance.clone());
    }
    if let Some(grant) = grant {
        next.lease.authorized_by_grant_id = Some(grant.grant_id.clone());
    }
    next.lease.expires_at_ms = expires;
    next.warned = ttl.is_none() && view.warned;
    host.record_transition(
        &next.lease,
        if resize.is_some() {
            "resized"
        } else {
            "renewed"
        },
        Some(owner),
    );
    host.publish_lease(next.clone());
    Ok(Arc::new(next))
}

#[cfg(test)]
mod tests {
    use super::job_for_node_uri;

    #[tokio::test]
    async fn lease_requester_resolves_only_the_addressed_job() {
        let db = cairn_core_base::storage::migrated_test_db("lease-requester.db").await;
        db.execute_script(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','default','P','proj','/tmp/p',1,1);
             INSERT INTO threads(id,project_id,name,parent_thread_id,created_at,updated_at)
               VALUES('top','p','roadmap',NULL,1,1), ('child','p','probe','top',1,1),
                     ('idle','p','unstarted',NULL,1,1);
             INSERT INTO jobs(id,thread_id,project_id,parent_job_id,status,uri_segment,node_name,created_at,updated_at)
               VALUES('top-job','top','p',NULL,'idle','thread','thread',1,1),
                     ('child-job','child','p',NULL,'idle','thread','thread',1,1),
                     ('top-task','top','p','top-job','idle','scan','scan',1,1),
                     ('child-task','child','p','child-job','idle','scan','scan',1,1),
                     ('top-nested','top','p','top-task','idle','deep','deep',1,1),
                     ('child-nested','child','p','child-task','idle','deep','deep',1,1);
             UPDATE threads SET session_job_id = 'top-job' WHERE id = 'top';
             UPDATE threads SET session_job_id = 'child-job' WHERE id = 'child';
             INSERT INTO issues(id,project_id,number,title,created_at,updated_at)
               VALUES('i','p',7,'Issue',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,lifecycle)
               VALUES('e','r','i','p','complete',1,1,'canonical');
             INSERT INTO jobs(id,execution_id,issue_id,project_id,parent_job_id,status,uri_segment,node_name,created_at,updated_at)
               VALUES('issue-job','e','i','p',NULL,'complete','builder','builder',1,1),
                     ('issue-task','e','i','p','issue-job','complete','scan','scan',1,1);",
        )
        .await
        .unwrap();

        for (path, expected) in [
            ("7/1/builder", Some("issue-job")),
            ("7/1/builder/task/scan", Some("issue-task")),
            ("roadmap", Some("top-job")),
            ("roadmap/task/scan", Some("top-task")),
            ("roadmap/task/scan/task/deep", Some("top-nested")),
            ("roadmap/probe", Some("child-job")),
            ("roadmap/probe/task/scan", Some("child-task")),
            ("roadmap/probe/task/scan/task/deep", Some("child-nested")),
            ("roadmap/chat", None),
            ("roadmap/probe/task/scan/chat", None),
            ("7/1/builder/task/scan/chat", None),
            ("roadmap/probe/task/scan/task/missing", None),
            ("missing", None),
            ("unstarted", None),
            ("issues", None),
        ] {
            let uri = format!("cairn://p/PROJ/{path}");
            assert_eq!(
                job_for_node_uri(&db, &uri).await.as_deref(),
                expected,
                "{uri}"
            );
        }
        assert_eq!(job_for_node_uri(&db, "not a URI").await, None);
        let jobs = db
            .query_all("SELECT id FROM jobs WHERE thread_id = 'idle'", (), |row| {
                use cairn_db::storage::RowExt;
                row.text(0)
            })
            .await
            .unwrap();
        assert!(jobs.is_empty());
    }
}
