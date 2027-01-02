use super::facts::{epoch, needs_nesting, pinned_interactive_compile, placement_facts};
use super::figure::Figured;
use super::horizon::entry_holds;
use crate::eligibility::OfferSilence;
use crate::runtime::FleetRuntime;
use crate::unix_time_ms;
use cairn_common::executor_protocol::{AnnouncedRoom, CellRequest};
use std::collections::HashSet;
use std::sync::Arc;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RefigureScope {
    pub(super) machines: HashSet<String>,
    dependents: bool,
}

impl RefigureScope {
    pub fn machine(executor_id: &str) -> Self {
        Self::machines(HashSet::from([executor_id.to_owned()]))
    }

    pub fn machines(machines: HashSet<String>) -> Self {
        Self {
            machines,
            dependents: false,
        }
    }

    // WHY: Restart and nested-sandbox preferences compare every machine, so losing one
    // re-prices those entries everywhere and leaves the others alone.
    pub fn dependents() -> Self {
        Self {
            machines: HashSet::new(),
            dependents: true,
        }
    }

    pub(super) fn merge(&mut self, other: Self) {
        self.machines.extend(other.machines);
        self.dependents |= other.dependents;
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refigure {
    Learned,
    Changed(RefigureScope),
}

pub(crate) struct RefigureQueue<H> {
    pub(super) running: bool,
    pub(super) active: Option<(RefigureScope, SnapshotCallback<H>)>,
    pub(super) wanted: Option<(RefigureScope, SnapshotCallback<H>)>,
}

impl<H> Default for RefigureQueue<H> {
    fn default() -> Self {
        Self {
            running: false,
            active: None,
            wanted: None,
        }
    }
}

impl<H> RefigureQueue<H> {
    pub(super) fn want(&mut self, mut scope: RefigureScope, after_snapshot: SnapshotCallback<H>) {
        if let Some((held, _)) = self.wanted.take() {
            scope.merge(held);
        }
        self.wanted = Some((scope, after_snapshot));
    }

    pub(super) fn claim(&mut self) -> bool {
        self.wanted.is_some() && !std::mem::replace(&mut self.running, true)
    }

    fn next(&mut self) -> Option<(RefigureScope, SnapshotCallback<H>)> {
        self.active = self.wanted.take();
        self.running = self.active.is_some();
        self.active.clone()
    }

    // WHY: The posted fingerprints are already stored, so an identical heartbeat asks for no
    // re-figure; work a pass did not finish must be wanted again here or it is lost.
    fn interrupted(&mut self) {
        if let Some((scope, after_snapshot)) = self.active.take() {
            self.want(scope, after_snapshot);
        }
    }
}

pub(super) struct RefigureRunner<H> {
    pub(super) fleet: Arc<FleetRuntime<H>>,
    pub(super) finished: bool,
}

impl<H> Drop for RefigureRunner<H> {
    fn drop(&mut self) {
        if !self.finished {
            let mut queue = self.fleet.refigures();
            queue.interrupted();
            queue.running = false;
        }
    }
}

impl<H: Send + 'static> RefigureRunner<H> {
    pub(super) async fn run(mut self) {
        use futures_util::FutureExt;
        loop {
            let Some((scope, after_snapshot)) = self.fleet.refigures().next() else {
                self.finished = true;
                return;
            };
            let pass = self
                .fleet
                .refigure_with_host(Refigure::Changed(scope), after_snapshot);
            if let Err(panic) = std::panic::AssertUnwindSafe(pass).catch_unwind().await {
                log::error!(
                    "a placement re-figure panicked ({}); starting it again",
                    panic_message(panic)
                );
                self.fleet.refigures().interrupted();
                tokio::select! {
                    _ = self.fleet.runner_stop.stopped() => return,
                    () = tokio::time::sleep(std::time::Duration::from_secs(1)) => {}
                }
            }
        }
    }
}

fn panic_message(panic: Box<dyn std::any::Any + Send>) -> String {
    panic
        .downcast_ref::<&str>()
        .map(|said| (*said).to_string())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "no message".into())
}

pub(crate) type SnapshotCallback<H> =
    fn(&Arc<FleetRuntime<H>>) -> Option<futures_util::future::BoxFuture<'static, ()>>;

impl<H: Send + 'static> FleetRuntime<H> {
    pub fn ensure_placing_task(self: &Arc<Self>, after_snapshot: SnapshotCallback<H>) {
        if self
            .placing_task
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            return;
        }
        self.supervise("placement deadline", move |fleet| async move {
            fleet
                .run_placing_deadlines(
                    unix_time_ms,
                    || fleet.shared_memory_history_tick(after_snapshot),
                    |rooms| fleet.note_dispatch_room_refusals(rooms),
                )
                .await;
        });
        self.supervise("learned needs re-figure", move |fleet| {
            fleet.run_learned_refigures(after_snapshot)
        });
    }

    pub fn refigure_after_memory_facts(
        self: &Arc<Self>,
        executor_id: &str,
        after_snapshot: SnapshotCallback<H>,
    ) {
        let members = self
            .host_memory_history
            .lock()
            .unwrap()
            .projection(executor_id, crate::host_memory::elapsed_ms())
            .map(|p| p.member_ids)
            .unwrap_or_else(|| vec![executor_id.to_owned()]);
        if members.len() > 1 {
            self.rewalk_shared_memory_members(&members, |rooms| {
                self.note_dispatch_room_refusals(rooms)
            });
        }
        self.refigure_after_facts_of(members, after_snapshot);
    }

    pub fn schedule_offer_cooldown(
        self: &Arc<Self>,
        executor_id: &str,
        generation: u64,
        silence: OfferSilence,
        after_snapshot: SnapshotCallback<H>,
    ) {
        let fleet = self.clone();
        let executor_id = executor_id.to_owned();
        let wait =
            std::time::Duration::from_millis(silence.until_unix_ms.saturating_sub(unix_time_ms()));
        self.spawn_placement_task(async move {
            tokio::time::sleep(wait).await;
            if fleet.offer_cooldown_is_current(&executor_id, generation, silence.until_unix_ms) {
                fleet.refigure_after_facts(&executor_id, after_snapshot);
            }
        });
    }

    pub fn placement_room_posted(
        self: &Arc<Self>,
        executor_id: &str,
        generation: u64,
        seq: u64,
        room: AnnouncedRoom,
        after_snapshot: SnapshotCallback<H>,
    ) {
        if self.post_placement_room(executor_id, generation, seq, room, |machines| {
            self.note_dispatch_room_refusals(machines)
        }) {
            self.spawn_refigure(RefigureScope::machine(executor_id), after_snapshot);
        }
    }

    pub fn placement_link_attached(
        self: &Arc<Self>,
        executor_id: &str,
        generation: u64,
        after_snapshot: SnapshotCallback<H>,
    ) {
        self.observe_facts_change(crate::host::FleetFactsChange::Executor(executor_id));
        if self.dispatcher_attached(executor_id, generation, placement_facts, |rooms| {
            self.note_dispatch_room_refusals(rooms)
        }) {
            self.spawn_refigure(RefigureScope::machine(executor_id), after_snapshot);
        }
    }

    pub fn placement_link_detached(
        self: &Arc<Self>,
        executor_id: &str,
        generation: u64,
        released_offers: &[String],
        after_snapshot: SnapshotCallback<H>,
    ) {
        self.observe_facts_change(crate::host::FleetFactsChange::Executor(executor_id));
        let dependent =
            self.dispatcher_detached(executor_id, generation, released_offers, |rooms| {
                self.note_dispatch_room_refusals(rooms)
            });
        if dependent {
            self.spawn_refigure(RefigureScope::dependents(), after_snapshot);
        }
    }

    fn shared_memory_history_tick(self: &Arc<Self>, after_snapshot: SnapshotCallback<H>) {
        let members: HashSet<_> = self
            .host_memory_history
            .lock()
            .unwrap()
            .projections(crate::host_memory::elapsed_ms())
            .into_iter()
            .flat_map(|projection| projection.member_ids)
            .collect();
        self.refigure_after_facts_of(members, after_snapshot);
        self.ensure_refigure_runner();
    }

    pub fn refigure_after_all_facts(self: &Arc<Self>, after_snapshot: SnapshotCallback<H>) {
        let machines: Vec<_> = self.connections.lock().keys().cloned().collect();
        self.refigure_after_facts_of(machines, after_snapshot);
    }

    pub fn refigure_after_facts(
        self: &Arc<Self>,
        executor_id: &str,
        after_snapshot: SnapshotCallback<H>,
    ) {
        self.refigure_after_facts_of([executor_id.to_owned()], after_snapshot);
    }

    fn refigure_after_facts_of(
        self: &Arc<Self>,
        executor_ids: impl IntoIterator<Item = String>,
        after_snapshot: SnapshotCallback<H>,
    ) {
        let changed: HashSet<String> = executor_ids
            .into_iter()
            .filter(|executor_id| {
                self.machine_facts_posted(executor_id, |rooms| {
                    self.note_dispatch_room_refusals(rooms)
                })
            })
            .collect();
        if !changed.is_empty() {
            self.spawn_refigure(RefigureScope::machines(changed), after_snapshot);
        }
    }

    pub fn spawn_refigure(
        self: &Arc<Self>,
        scope: RefigureScope,
        after_snapshot: SnapshotCallback<H>,
    ) {
        self.refigures().want(scope, after_snapshot);
        self.ensure_refigure_runner();
    }

    fn ensure_refigure_runner(self: &Arc<Self>) {
        if !self.refigures().claim() {
            return;
        }
        let runner = RefigureRunner {
            fleet: self.clone(),
            finished: false,
        };
        self.spawn_placement_task(runner.run());
    }

    async fn refigure_with_host(
        self: &Arc<Self>,
        work: Refigure,
        after_snapshot: SnapshotCallback<H>,
    ) {
        self.refigure(
            &work,
            |identity| self.purposes.lock().unwrap().cadence_lane(identity),
            || after_snapshot(self),
            |rooms| self.note_dispatch_room_refusals(rooms),
        )
        .await;
    }

    fn supervise<Task, Run>(self: &Arc<Self>, name: &'static str, task: Task)
    where
        Task: Fn(Arc<Self>) -> Run + Send + 'static,
        Run: std::future::Future<Output = ()> + Send + 'static,
    {
        let fleet = self.clone();
        let supervisor = async move {
            loop {
                match cairn_common::task::spawn(task(fleet.clone())).await {
                    Ok(()) => return,
                    Err(error) if error.is_panic() => {
                        let said = panic_message(error.into_panic());
                        log::error!("the {name} task panicked ({said}); starting it again");
                    }
                    Err(_) => return,
                }
                tokio::select! {
                    _ = fleet.runner_stop.stopped() => return,
                    () = tokio::time::sleep(std::time::Duration::from_secs(1)) => {}
                }
            }
        };
        self.spawn_placement_task(supervisor);
    }

    pub(crate) fn spawn_placement_task(
        &self,
        work: impl std::future::Future<Output = ()> + Send + 'static,
    ) {
        match &self.host_runtime {
            Some(runtime) => {
                cairn_common::task::spawn_on(runtime, work);
            }
            None => {
                cairn_common::task::spawn(work);
            }
        }
    }

    async fn run_learned_refigures(self: Arc<Self>, after_snapshot: SnapshotCallback<H>) {
        let mut learned = crate::profile_reads::needs_moved();
        learned.borrow_and_update();
        self.refigure_with_host(Refigure::Learned, after_snapshot)
            .await;
        loop {
            tokio::select! {
                biased;
                _ = self.runner_stop.stopped() => return,
                changed = learned.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    self.refigure_with_host(Refigure::Learned, after_snapshot).await;
                }
            }
        }
    }
}

pub type RefigureWork = (
    String,
    Arc<CellRequest>,
    Option<Arc<crate::reservation_plan::ReservationPlan>>,
    bool,
    Option<cairn_common::executor_protocol::ResidencyFence>,
    Option<crate::candidate::HostedWork>,
    bool,
);

impl<H> FleetRuntime<H> {
    pub(crate) fn refigures(&self) -> std::sync::MutexGuard<'_, RefigureQueue<H>> {
        self.refigure_queue
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(super) fn snapshot_refigure_work(&self, work: &Refigure) -> Vec<RefigureWork> {
        self.lock_placing()
            .pending
            .iter()
            .filter_map(|(entry_id, pending)| {
                let nesting = needs_nesting(&pending.request);
                let every_machine = match work {
                    Refigure::Learned => {
                        let plan = pending.plan.as_ref()?;
                        if Some(plan.needs_stamp()) == pending.stamp {
                            return None;
                        }
                        true
                    }
                    Refigure::Changed(scope) => {
                        let compared = scope.dependents && (pending.restart_dependent || nesting);
                        if !compared && scope.machines.is_empty() {
                            return None;
                        }
                        // WHY: Nested sandbox eligibility on one Mac can depend on every other Mac.
                        compared || nesting
                    }
                };
                Some((entry_id, pending, every_machine))
            })
            .map(|(entry_id, pending, every_machine)| {
                (
                    entry_id.clone(),
                    pending.request.clone(),
                    pending.plan.clone(),
                    pending.interactive,
                    pending.execution_residency.clone(),
                    pending.hosted_work.clone(),
                    every_machine,
                )
            })
            .collect()
    }

    pub(super) fn commit_refigured(
        &self,
        entry_id: &str,
        figured: Figured,
        learned: bool,
        stamp: Option<crate::profile_reads::NeedsStamp>,
        refused: impl FnOnce(Vec<String>),
    ) {
        let request = {
            let placing = self.lock_placing();
            placing
                .pending
                .get(entry_id)
                .map(|pending| pending.request.clone())
        };
        let Some(request) = request else {
            return;
        };
        let pin = pinned_interactive_compile(&request, |name| self.executor_ids_named(name));
        let connections = self.connections.lock();
        let mut placing = self.lock_placing();
        let Some(current) = placing.core.candidates(entry_id).cloned() else {
            return;
        };
        // WHY: Each machine epoch protects its newer placement figures from an older snapshot.
        let fresh: std::collections::HashSet<&String> = figured
            .seen
            .iter()
            .filter(|(id, at)| epoch(&connections, &placing.facts, id) == Some(**at))
            .map(|(id, _)| id)
            .collect();
        if figured.restart_dependent
            && (fresh.len() != figured.seen.len() || connections.len() != figured.seen.len())
        {
            drop(placing);
            drop(connections);
            // WHY: Restart preference spans machines, so a stale epoch invalidates the whole comparison.
            return;
        }
        if placing
            .detached_homes
            .get(entry_id)
            .is_some_and(|home| fresh.contains(home))
        {
            placing.return_candidates.remove(entry_id);
            if let Some((home, priced_at, candidate)) = figured
                .return_candidate
                .filter(|(home, _, _)| fresh.contains(home))
            {
                if placing.detached_homes.get(entry_id) == Some(&home) {
                    placing
                        .return_candidates
                        .insert(entry_id.to_string(), (priced_at, candidate));
                }
            }
        }
        let Some(pending) = placing.pending.get_mut(entry_id) else {
            return;
        };
        pending.restart_dependent = figured.restart_dependent;
        pending.restart = figured.restart;
        if learned {
            pending.stamp = stamp;
        }
        pending.resolved.retain(|id, _| !fresh.contains(id));
        pending.resolved.extend(
            figured
                .resolved
                .into_iter()
                .filter(|(id, _)| fresh.contains(id)),
        );
        pending
            .excluded
            .retain(|rejection| !fresh.contains(&rejection.executor_id));
        pending.excluded.extend(
            figured
                .excluded
                .into_iter()
                .filter(|rejection| fresh.contains(&rejection.executor_id)),
        );
        let mut next = current.clone();
        next.retain(|id, _| !fresh.contains(id));
        next.extend(
            figured
                .candidates
                .into_iter()
                .filter(|(id, _)| fresh.contains(id)),
        );
        self.queue.record_memory_charges(
            entry_id,
            figured
                .memory_charges
                .into_iter()
                .filter(|(id, _)| fresh.contains(id)),
            unix_time_ms(),
        );
        let pin_changed = placing.core.update_compile_pin(entry_id, pin);
        if next == current && !pin_changed {
            self.reconsider_exhausted_peers(&connections, &mut placing, entry_id);
            return;
        }
        refused(
            self.dispatch_locked(&connections, &mut placing, |core, mut admit, now| {
                core.set_candidates(entry_id, next, now, &mut admit)
            }),
        );
        self.reconsider_exhausted_peers(&connections, &mut placing, entry_id);
        let holds = entry_holds(&placing.core, entry_id);
        drop(placing);
        drop(connections);
        self.queue.journal_room_closures(&holds, unix_time_ms());
    }
}
