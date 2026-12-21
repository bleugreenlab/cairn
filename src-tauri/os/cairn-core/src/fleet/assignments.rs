// WHY: lock order is `connections`, then `placing`, then the queue; nothing takes the queue's lock
// while holding `placing`.

#[cfg(test)]
use super::dispatcher::{Candidate, HardKey};
use super::dispatcher::{Dispatcher, Effects};
#[cfg(test)]
use super::placement_facts::candidate_hard_key;
#[cfg(test)]
use super::placement_facts::{HardKeyInputs, ProcessFit};
use super::seat::Seat;
use super::selection::policy_evidence;
use super::*;
use cairn_common::executor_protocol::AnnouncedRoom;
#[cfg(test)]
use cairn_common::executor_protocol::{CellCommandClass, CompileSlots, Need};
#[cfg(test)]
use cairn_fleet::candidate::{assemble_candidate, CandidateInputs};
#[path = "preference_inputs.rs"]
mod preference_inputs;

use cairn_fleet::placement_state::Delivery;
#[cfg(test)]
use cairn_fleet::placement_state::Pending;
use cairn_fleet::placement_state::PlacementState;

pub(super) type Placing = PlacementState<SnapshotHook>;

#[cfg(not(test))]
pub(super) type SnapshotHook = ();

#[cfg(test)]
pub(super) type SnapshotHook = Box<
    dyn FnOnce(Fleet) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + Send,
>;

#[cfg(test)]
use cairn_fleet::placement_dispatch::room_short_reason;
use cairn_fleet::placement_dispatch::{account_rows, standing_shortfall, standing_words};

use cairn_fleet::placement_dispatch::{placement_facts, FigureRequest, Figured, PlacementJoinHost};

use cairn_fleet::placement_dispatch::describe_room_short;
use cairn_fleet::placement_dispatch::Admit;

pub(super) struct JoinedDispatcher {
    pub(super) pool: Fleet,
    pub(super) entry_id: String,
}

impl Drop for JoinedDispatcher {
    fn drop(&mut self) {
        self.pool.leave_dispatcher(&self.entry_id);
    }
}

impl Fleet {
    pub(super) fn seat_of(&self, identity: &RequestIdentity) -> Seat {
        self.in_flight
            .lock()
            .unwrap()
            .leader_seat(identity)
            .unwrap_or(Seat::Ordinary)
    }

    #[cfg(test)]
    pub(super) fn on_reseat_waiting_for_test(&self, arrived: std::sync::mpsc::Sender<()>) {
        *self.reseat_waiting_probe.lock().unwrap() = Some(arrived);
    }

    pub(super) fn reseat_leader(&self, leader: &RequestIdentity) {
        let Some(entry_id) = self
            .queue
            .with_entry_by_identity(leader, |entry| entry.id.clone())
        else {
            return;
        };
        #[cfg(test)]
        if let Some(arrived) = self.reseat_waiting_probe.lock().unwrap().take() {
            let _ = arrived.send(());
        }
        let connections = self.lock_connections();
        let mut placing = self.lock_placing();
        if !placing.core.contains(&entry_id) {
            return;
        }
        let seat = self.seat_of(leader);
        placing.seat_reads += 1;
        let read = placing.seat_reads;
        self.dispatch_locked(&connections, &mut placing, |core, mut admit, now| {
            core.set_seat(&entry_id, seat, now, &mut admit)
        });
        drop(placing);
        drop(connections);
        self.queue.set_seat(leader, seat, read);
    }

    fn dispatch_locked(
        &self,
        connections: &HashMap<String, ExecutorConnectionState>,
        placing: &mut Placing,
        act: impl FnOnce(&mut Dispatcher, Admit<'_>, u64) -> Effects,
    ) {
        let room_refusals = self.runtime.dispatch_locked(connections, placing, act);
        if !room_refusals.is_empty() {
            self.note_room_refusal(room_refusals);
        }
    }

    fn ensure_placing_task(&self) {
        if self
            .placing_task
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            return;
        }
        self.supervise("placement deadline", Self::run_placing_deadlines);
        self.supervise("learned needs re-figure", Self::run_learned_refigures);
    }

    fn supervise<Task, Run>(&self, name: &'static str, task: Task)
    where
        Task: Fn(Fleet) -> Run + Send + 'static,
        Run: std::future::Future<Output = ()> + Send + 'static,
    {
        let fleet = self.clone();
        let supervisor = async move {
            loop {
                match cairn_common::task::spawn(task(fleet.clone())).await {
                    Ok(()) => return,
                    Err(error) if error.is_panic() => {
                        let panic = error.into_panic();
                        let said = panic
                            .downcast_ref::<&str>()
                            .map(|said| (*said).to_string())
                            .or_else(|| panic.downcast_ref::<String>().cloned())
                            .unwrap_or_else(|| "no message".into());
                        log::error!("the {name} task panicked ({said}); starting it again");
                    }
                    Err(_) => return,
                }
                tokio::select! {
                    _ = fleet.runner_stop.stopped() => return,
                    () = tokio::time::sleep(Duration::from_secs(1)) => {}
                }
            }
        };
        match &self.host_runtime {
            Some(runtime) => {
                cairn_common::task::spawn_on(runtime, supervisor);
            }
            None => {
                cairn_common::task::spawn(supervisor);
            }
        }
    }

    async fn run_learned_refigures(self) {
        let mut learned = profile_reads::needs_moved();
        learned.borrow_and_update();
        self.refigure_learned().await;
        loop {
            tokio::select! {
                biased;
                _ = self.runner_stop.stopped() => return,
                changed = learned.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    self.refigure_learned().await;
                }
            }
        }
    }

    async fn run_placing_deadlines(self) {
        self.runtime
            .run_placing_deadlines(
                || self.shared_memory_history_tick(),
                |now| self.expire_placing(now),
            )
            .await;
    }

    pub(super) fn expire_placing(&self, now: u64) {
        let unattached = self.unattached_enrolled_remotes();
        self.runtime.expire_placing(
            now,
            |connections, placing, entry_id, declines, offered_to| {
                account_rows(
                    connections,
                    &unattached,
                    placing,
                    entry_id,
                    declines,
                    offered_to,
                    now,
                )
                .map(|account| account.rows)
                .unwrap_or_default()
                .into_iter()
                .map(|row| row.recorded(now))
                .collect()
            },
            |rooms| {
                if !rooms.is_empty() {
                    self.note_room_refusal(rooms);
                }
            },
        );
    }

    pub(super) async fn figure(
        &self,
        request: &CellRequest,
        plan: Option<&ReservationPlan>,
        interactive: bool,
        execution_residency: Option<&ResidencyFence>,
        hosted_work: Option<&HostedWork>,
        only: Option<&str>,
    ) -> Figured {
        self.runtime
            .figure(
                FigureRequest {
                    request,
                    plan,
                    interactive,
                    execution_residency,
                    hosted_work,
                    only,
                },
                |identity| self.cadence_lane(identity),
                || self.after_placement_snapshot(),
            )
            .await
    }

    #[cfg(test)]
    #[allow(clippy::result_large_err)]
    pub(super) async fn join_dispatcher(
        &self,
        entry_id: &str,
        request: &CellRequest,
        plan: Option<Arc<ReservationPlan>>,
        policy: &ActivePlacementPolicy,
    ) -> Result<mpsc::UnboundedReceiver<Delivery>, CellOutcome> {
        self.runtime
            .join_dispatcher(
                entry_id,
                request,
                plan,
                &JoinHost {
                    fleet: self,
                    policy,
                },
            )
            .await
    }

    #[allow(clippy::result_large_err)]
    pub(super) async fn await_assignment(
        &self,
        entry_id: &str,
        request: &CellRequest,
        plan: Option<&Arc<ReservationPlan>>,
        policy: &ActivePlacementPolicy,
        deliveries: &mut Option<mpsc::UnboundedReceiver<Delivery>>,
    ) -> Result<Placement, CellOutcome> {
        self.runtime
            .await_assignment(
                entry_id,
                request,
                plan,
                deliveries,
                &JoinHost {
                    fleet: self,
                    policy,
                },
            )
            .await
    }

    #[cfg(test)]
    pub(super) fn assignment_timeout_delivery(
        &self,
        entry_id: &str,
        receiver: &mut mpsc::UnboundedReceiver<Delivery>,
    ) -> Delivery {
        self.runtime.assignment_timeout_delivery(entry_id, receiver)
    }

    pub(super) fn leave_dispatcher(&self, entry_id: &str) {
        self.runtime.leave_dispatcher(entry_id, |machines| {
            self.note_dispatch_room_refusals(machines)
        });
    }
    #[cfg(test)]
    pub(super) fn dispatcher_declined(&self, entry_id: &str, executor_id: &str) {
        self.runtime
            .dispatcher_declined(entry_id, executor_id, |machines| {
                self.note_dispatch_room_refusals(machines)
            });
    }

    pub fn parked_against(&self, executor_id: &str) -> Vec<ParkedRequest> {
        let now = unix_time_ms();
        let placing = self.lock_placing();
        let waiting: Vec<_> = placing
            .core
            .waiting_on(executor_id)
            .into_iter()
            .map(|(id, since)| {
                let holds = placing.core.holds_on(&id, executor_id);
                let kept = kept_off(&placing.core, &id, executor_id, now);
                (id, since, holds, kept)
            })
            .collect();
        drop(placing);
        waiting
            .into_iter()
            .filter_map(|(id, since, holds, kept)| {
                let waits_for = kept.map(|kept| match kept {
                    KeptOff::Short(short) => short,
                    KeptOff::Behind(better) => format!(
                        "{}, which it may run on and is kept for",
                        self.executor_name_for_text(&better)
                    ),
                });
                self.queue.with_entry(&id, |entry| ParkedRequest {
                    request_id: entry.request.request_id.clone(),
                    project_id: entry.request.project_id.clone(),
                    since_unix_ms: since,
                    holds,
                    waits_for,
                })
            })
            .collect()
    }

    pub(super) fn note_dispatch_room_refusals(&self, machines: Vec<String>) {
        if !machines.is_empty() {
            self.note_room_refusal(machines);
        }
    }

    pub(super) fn dispatcher_room(
        &self,
        connections: &HashMap<String, ExecutorConnectionState>,
        executor_id: &str,
        generation: u64,
        seq: u64,
        room: AnnouncedRoom,
    ) {
        if self.runtime.dispatcher_room(
            connections,
            executor_id,
            generation,
            (seq, room),
            |machines| self.note_dispatch_room_refusals(machines),
            || self.note_merge_queue_room_changed(),
        ) {
            self.spawn_refigure(Some(executor_id.to_string()));
        }
    }

    pub(super) fn dispatcher_attached(&self, executor_id: &str, generation: u64) {
        crate::operator_requests::republish::signal(
            crate::operator_requests::republish::FactsInput::Executor(executor_id.to_string()),
        );
        if self.runtime.dispatcher_attached(
            executor_id,
            generation,
            placement_facts,
            |machines| self.note_dispatch_room_refusals(machines),
            || self.note_merge_queue_room_changed(),
        ) {
            self.spawn_refigure(Some(executor_id.to_string()));
        }
    }

    pub(super) fn dispatcher_detached(
        &self,
        executor_id: &str,
        generation: u64,
        released_offers: &[String],
    ) {
        crate::operator_requests::republish::signal(
            crate::operator_requests::republish::FactsInput::Executor(executor_id.to_string()),
        );
        let dependent = self.runtime.dispatcher_detached(
            executor_id,
            generation,
            released_offers,
            |machines| self.note_dispatch_room_refusals(machines),
        );
        self.note_merge_queue_room_changed();
        if dependent {
            self.spawn_dependent_refigure();
        }
    }

    pub(super) fn machine_facts_posted(&self, executor_id: &str) {
        if self.runtime.machine_facts_posted(executor_id, |rooms| {
            self.note_dispatch_room_refusals(rooms);
        }) {
            self.spawn_refigure(Some(executor_id.to_string()));
        }
    }

    pub(super) fn rewalk_shared_memory_members(&self, members: &[String]) {
        self.runtime.rewalk_shared_memory_members(members, |rooms| {
            self.note_dispatch_room_refusals(rooms);
        });
    }

    pub(super) fn machine_facts_posted_all(&self) {
        let machines: Vec<String> = self.lock_connections().keys().cloned().collect();
        for executor_id in machines {
            self.machine_facts_posted(&executor_id);
        }
    }

    fn spawn_dependent_refigure(&self) {
        let fleet = self.clone();
        let refigure = async move { fleet.refigure(None, false, true).await };
        match &self.host_runtime {
            Some(runtime) => {
                cairn_common::task::spawn_on(runtime, refigure);
            }
            None => {
                cairn_common::task::spawn(refigure);
            }
        }
    }

    fn spawn_refigure(&self, only: Option<String>) {
        let fleet = self.clone();
        let refigure = async move { fleet.refigure(only.as_deref(), false, false).await };
        match &self.host_runtime {
            Some(runtime) => {
                cairn_common::task::spawn_on(runtime, refigure);
            }
            None => {
                cairn_common::task::spawn(refigure);
            }
        }
    }

    async fn refigure_learned(&self) {
        self.refigure(None, true, false).await;
    }

    async fn refigure(&self, only: Option<&str>, learned: bool, dependent_only: bool) {
        self.runtime
            .refigure(
                only,
                learned,
                dependent_only,
                |identity| self.cadence_lane(identity),
                || self.after_placement_snapshot(),
                |rooms| self.note_dispatch_room_refusals(rooms),
            )
            .await;
    }

    fn cadence_lane(&self, identity: &RequestIdentity) -> Option<(String, String)> {
        preference_inputs::cadence_lane(&self.purposes.lock().unwrap(), identity)
    }

    fn after_placement_snapshot(&self) -> Option<futures_util::future::BoxFuture<'static, ()>> {
        #[cfg(test)]
        {
            let hook = self.lock_placing().after_snapshot.take();
            hook.map(|hook| hook(self.clone()))
        }
        #[cfg(not(test))]
        None
    }
}

pub struct ParkedRequest {
    pub request_id: String,
    pub project_id: String,
    pub since_unix_ms: u64,
    pub holds: Vec<cairn_common::executor_protocol::RoomClosure>,
    pub waits_for: Option<String>,
}

enum KeptOff {
    Short(String),
    Behind(String),
}

fn kept_off(core: &Dispatcher, entry_id: &str, executor_id: &str, now: u64) -> Option<KeptOff> {
    let candidate = core.candidates(entry_id)?.get(executor_id)?;
    if candidate.away {
        return Some(KeptOff::Short(
            "the machine to return from its drain or update".into(),
        ));
    }
    let (_, room, left) = core.room(executor_id)?;
    if core.refusal_stands(entry_id, executor_id) {
        return Some(KeptOff::Short(
            "room the machine has not announced since it refused this request".into(),
        ));
    }
    if core.turned_away_stands(entry_id, executor_id) {
        return Some(KeptOff::Short(
            "the runner's last look to pass (a stale link or model residents' room)".into(),
        ));
    }
    if let Some(Err(short)) = core.shortfall(entry_id, executor_id, now) {
        if candidate.hosted.is_some() {
            let capacity = room.capacity();
            if let Some((never, judged)) = standing_shortfall(candidate, &capacity) {
                return Some(KeptOff::Short(standing_words(&never, judged, &capacity)));
            }
        }
        return Some(KeptOff::Short(describe_room_short(
            &short,
            &candidate.need,
            left,
        )));
    }
    core.held_off_by(entry_id, executor_id, now)
        .map(|better| KeptOff::Behind(better.to_string()))
}

#[cfg(any(test, feature = "test-utils"))]
impl Fleet {
    pub fn waiting_entries_for_test(&self, request_id: &str) -> Vec<String> {
        let placing = self.lock_placing();
        placing
            .pending
            .iter()
            .filter(|(_, pending)| pending.request.request_id == request_id)
            .map(|(entry_id, pending)| {
                let mut candidates: Vec<&String> = placing
                    .core
                    .candidates(entry_id)
                    .map(|candidates| candidates.keys().collect())
                    .unwrap_or_default();
                candidates.sort();
                format!(
                    "pinned {:?} warm home {:?} candidates {candidates:?} in core {}",
                    pending.request.pinned_executor_id,
                    pending.warm_home,
                    placing.core.contains(entry_id)
                )
            })
            .collect()
    }

    pub fn waiting_entry_is_deferred_for_test(&self, entry_id: &str) -> Option<bool> {
        self.lock_placing()
            .core
            .seat_of(entry_id)
            .map(|(seat, _)| seat == Seat::Deferred)
    }

    pub fn capture_placement_candidates_for_test(&self) -> Arc<Mutex<Vec<String>>> {
        let capture = Arc::new(Mutex::new(Vec::new()));
        self.lock_placing().candidate_capture = Some(capture.clone());
        capture
    }
}

#[cfg(test)]
impl Fleet {
    pub(super) fn after_figure_snapshot_for_test(&self, hook: SnapshotHook) {
        self.lock_placing().after_snapshot = Some(hook);
    }

    pub(super) fn with_dispatcher_for_test<T>(&self, act: impl FnOnce(&mut Dispatcher) -> T) -> T {
        act(&mut self.lock_placing().core)
    }

    pub(super) fn with_placement_held_for_test<T>(&self, act: impl FnOnce() -> T) -> T {
        let _connections = self.lock_connections();
        let _placing = self.lock_placing();
        act()
    }

    pub(super) fn panic_at_next_deadline_for_test(&self) {
        self.lock_placing().panic_at_deadline = true;
    }

    pub(super) fn hold_pending_for_test(&self, request: CellRequest) {
        let (deliveries, _) = mpsc::unbounded_channel();
        self.lock_placing().pending.insert(
            request.request_id.clone(),
            Pending {
                restart_dependent: false,
                restart: None,
                request: Arc::new(request),
                plan: None,
                interactive: false,
                execution_residency: None,
                hosted_work: None,
                resolved: HashMap::new(),
                stamp: None,
                excluded: Vec::new(),
                warm_home: None,
                deliveries,
            },
        );
    }

    pub(super) fn mark_admit_refused_for_test(&self, executor_id: &str) {
        self.lock_placing()
            .admit_refused
            .insert(executor_id.to_owned());
    }

    pub(super) fn admit_refused_for_test(&self, executor_id: &str) -> bool {
        self.lock_placing().admit_refused.contains(executor_id)
    }

    pub(super) fn placement_facts_recorded_for_test(&self, executor_id: &str) -> bool {
        self.lock_placing().facts.contains_key(executor_id)
    }

    pub(super) fn dispatcher_candidates_for_test(&self, entry_id: &str) -> Vec<String> {
        let mut machines: Vec<String> = self
            .lock_placing()
            .core
            .candidates(entry_id)
            .map(|candidates| candidates.keys().cloned().collect())
            .unwrap_or_default();
        machines.sort();
        machines
    }
}

#[cfg(test)]
mod shared_grant_tests {
    use super::super::dispatcher::shared_room::SharedBudget;
    use super::*;
    use std::collections::{BTreeMap, BTreeSet};

    fn charged_retry() -> (Fleet, u64, u64) {
        let fleet = Fleet::default();
        let (older, current) = {
            let mut placing = fleet.lock_placing();
            let ledger = &mut placing.core.shared_memory;
            ledger
                .configure(BTreeMap::from([(
                    "host".into(),
                    BTreeSet::from(["a".into(), "b".into()]),
                )]))
                .unwrap();
            ledger.recover("host");
            ledger.refresh(
                "host",
                SharedBudget {
                    ceiling_bytes: 100,
                    unmatched_owned_bytes: 0,
                    sampled_owned_floor_bytes: 0,
                    valid_until_unix_ms: 1000,
                },
            );
            let older = ledger
                .charge_offer("entry", "a", 1, 20, 20, false, false, 0)
                .unwrap()
                .unwrap();
            ledger.mark_granted("entry", "a", 1);
            let current = ledger
                .charge_offer("entry", "a", 1, 20, 20, false, false, 0)
                .unwrap()
                .unwrap();
            (older, current)
        };
        (fleet, older, current)
    }

    fn ids(fleet: &Fleet) -> Vec<u64> {
        fleet
            .lock_placing()
            .core
            .shared_memory
            .obligations()
            .map(|o| o.id)
            .collect()
    }

    #[test]
    fn cancellation_before_grant_releases_only_the_current_exact_token() {
        let (fleet, older, current) = charged_retry();
        let pending = fleet.hold_shared_grant(Some(current));
        drop(pending);
        assert_eq!(ids(&fleet), [older]);
    }

    #[test]
    fn rejected_send_releases_current_but_queued_grant_retains_debt() {
        for reject in [true, false] {
            let (fleet, older, current) = charged_retry();
            let (sender, receiver) = mpsc::unbounded_channel::<()>();
            let receiver = (!reject).then_some(receiver);
            let mut pending = fleet.hold_shared_grant(Some(current));
            let sent = sender.send(()).is_ok();
            assert_eq!(sent, !reject);
            if sent {
                pending.delivered();
            }
            drop(pending);
            assert_eq!(
                ids(&fleet),
                if reject {
                    vec![older]
                } else {
                    vec![older, current]
                }
            );
            drop(receiver);
        }
    }

    #[test]
    fn requeued_designated_headroom_charge_is_not_released_by_grant_guard() {
        let (fleet, older, current) = charged_retry();
        fleet
            .lock_placing()
            .core
            .shared_memory
            .set_headroom(current, true);
        drop(fleet.hold_shared_grant(Some(current)));
        assert_eq!(ids(&fleet), [older, current]);
    }
}

#[cfg(test)]
mod room_short_tests {
    use super::describe_room_short;
    use cairn_common::executor_protocol::{
        fits, Allowance, AloneHold, AloneReason, AloneRoom, AnnouncedRoom, CompileSlots,
        MemoryRoom, Need, RoomShort,
    };
    use cairn_common::pipe_health::PipeFloorWork;

    const GIB: u64 = 1 << 30;

    fn room() -> AnnouncedRoom {
        AnnouncedRoom {
            standing: Default::default(),
            slots: CompileSlots { slots: 1, width: 8 },
            compiling: 0,
            test_cores: 0,
            cores: Allowance {
                limit: 14,
                committed: 6,
            },
            memory: Some(MemoryRoom {
                available_bytes: 40 * GIB,
                owed_bytes: 0,
                total_bytes: 48 * GIB,
            }),
            memory_budget: Some(Allowance {
                limit: 40 * GIB,
                committed: 0,
            }),
            disk: None,
            disk_budget: None,
            reclaimable_memory_bytes: 0,
            alone: None,
            cell_room: None,
            provisioning: Vec::new(),
            holds: Vec::new(),
            closures: Vec::new(),
            transient_work: None,
        }
    }

    fn compile() -> Need {
        Need {
            exclusive: false,
            stated: false,
            memory_bytes: 4 * GIB,
            budget_memory_bytes: 4 * GIB,
            cores: 8,
            charged_cores: 8,
            disk_bytes: 0,
            compile: true,
            unclassified: false,
            interactive: false,
            work: PipeFloorWork::Process,
            needs_build_volume: false,
            provisions: None,
            warm_repository_key: None,
            companion_group: None,
            admission: Default::default(),
        }
    }

    fn describe(room: &AnnouncedRoom, need: &Need) -> String {
        let short = fits(room, need).unwrap_err();
        assert_eq!(short, RoomShort::Capacity);
        describe_room_short(&short, need, room)
    }

    #[test]
    fn exhausted_compile_slot_is_named_not_units() {
        let mut room = room();
        room.compiling = 1;
        assert_eq!(describe(&room, &compile()), "1 compile slot, 0 of 1 free");
    }

    #[test]
    fn short_memory_budget_alone_names_only_the_budget() {
        let mut room = room();
        room.memory_budget = Some(Allowance {
            limit: 40 * GIB,
            committed: 38 * GIB,
        });
        assert_eq!(
            describe(&room, &compile()),
            "4.0 GiB of memory budget, 2.0 GiB free"
        );
    }

    #[test]
    fn short_units_are_counted_net_of_test_cores() {
        let mut room = room();
        room.cores.committed = 12;
        room.test_cores = 3;
        assert_eq!(describe(&room, &compile()), "8 unit(s), 5 of 14 free");
    }

    #[test]
    fn a_lane_running_alone_is_named_not_a_memory_shortfall() {
        let mut room = room();
        room.alone = Some(AloneRoom {
            hold: AloneHold {
                request_id: "ab9af0a3".into(),
                reason: AloneReason::CommandSetsJobs,
                group: None,
            },
            charge_bytes: 0,
        });
        let need = compile();
        let short = fits(&room, &need).unwrap_err();
        assert!(matches!(short, RoomShort::Memory(_)));
        let words = describe_room_short(&short, &need, &room);
        assert_eq!(
            words,
            "its alone hold to clear (request ab9af0a3 runs alone: it sets its own build jobs, \
             which nothing priced; outside compiles, exclusive work, and background unclassified work wait; \
             interactive non-compile work can run when memory fits)"
        );
        assert!(!words.contains("of memory"));
    }
}

#[cfg(test)]
mod candidate_assembly_tests {
    use super::super::dispatcher::Preference;
    use super::super::resource_profiles::{
        stamp_measured_reservation, ProcessDemand, ProcessEvidence, SlotTree,
    };
    use super::*;
    use cairn_common::executor_protocol::ProcessDemandBasis;

    #[test]
    fn raw_memory_clamp_matches_previous_resolution_cases() {
        use super::super::placement_facts::{memory_fit_clamped, MemoryFit};
        const GIB: u64 = 1 << 30;
        for budget in [None, Some(16 * GIB)] {
            for (demand, floor) in [
                (Some(4 * GIB), None),
                (Some(32 * GIB), None),
                (None, Some(4 * GIB)),
                (None, Some(32 * GIB)),
                (Some(4 * GIB), Some(32 * GIB)),
                (Some(32 * GIB), Some(4 * GIB)),
                (None, None),
            ] {
                let mut old = MemoryFit::of(demand, budget);
                if let Some(floor) = floor {
                    if let MemoryFit::Exceeds(ceiling) = MemoryFit::of(Some(floor), budget) {
                        if !matches!(old, MemoryFit::Exceeds(held) if held.estimate_bytes > floor) {
                            old = MemoryFit::Exceeds(ceiling);
                        }
                    }
                }
                assert_eq!(
                    memory_fit_clamped(demand, floor, budget),
                    old.ceiling().is_some(),
                    "demand={demand:?}, floor={floor:?}, budget={budget:?}",
                );
            }
        }
    }

    #[test]
    fn hard_ordering_uses_resolved_evidence_and_machine_capacity() {
        const GIB: u64 = 1 << 30;
        for total in [None, Some(8 * GIB), Some(64 * GIB)] {
            for standing in [None, Some(2 * GIB)] {
                for bound in [None, Some(4 * GIB)] {
                    for kernel_kills in [false, true] {
                        for clamped in [false, true] {
                            let evidence = ProcessEvidence {
                                demand: Some(ProcessDemand {
                                    peak_bytes: 12 * GIB,
                                    name: Some("rustc".into()),
                                    suite: None,
                                    measured_on: None,
                                    kills_here: None,
                                    basis: ProcessDemandBasis::ClassPrior {
                                        platform: None,
                                        compiles: None,
                                    },
                                }),
                                unmeasured_compile: true,
                                ..ProcessEvidence::default()
                            };
                            let inputs = || HardKeyInputs {
                                total_bytes: total,
                                standing_bytes: standing,
                                memory_budget_bytes: Some(16 * GIB),
                                bound_bytes: bound,
                                context: "device:executor",
                                kernel_kills,
                                memory_fit_demand_bytes: clamped.then_some(32 * GIB),
                                memory_fit_floor_bytes: None,
                            };
                            let key = candidate_hard_key(Some(&evidence), inputs());
                            let expected_fit = total.and_then(|total| {
                                super::super::placement_facts::judge_process_evidence(
                                    &evidence,
                                    total,
                                    standing,
                                    Some(16 * GIB),
                                    bound,
                                    "device:executor",
                                    kernel_kills,
                                )
                            });
                            assert_eq!(
                                key,
                                HardKey {
                                    deferred: matches!(expected_fit, Some(ProcessFit::Deferred(_))),
                                    unmeasured_capacity: Some(total.map(|total| {
                                        super::super::placement_facts::single_process_capacity(
                                            total,
                                            standing,
                                            Some(16 * GIB),
                                            bound,
                                        )
                                    })),
                                    clamped,
                                }
                            );
                            assert_eq!(candidate_hard_key(None, inputs()), HardKey::default());
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn shared_candidate_preserves_resolved_charge_and_unclassified_admission() {
        use cairn_common::executor_protocol::{
            fits, Allowance, AnnouncedRoom, MemoryRoom, RoomShort, StandingRoom,
        };

        const GIB: u64 = 1 << 30;
        let slots = CompileSlots { slots: 1, width: 8 };
        let mut room = AnnouncedRoom {
            standing: StandingRoom::default(),
            slots,
            compiling: 0,
            test_cores: 0,
            cores: Allowance {
                limit: 8,
                committed: 8,
            },
            memory: Some(MemoryRoom {
                available_bytes: GIB,
                owed_bytes: 0,
                total_bytes: 32 * GIB,
            }),
            memory_budget: None,
            disk: None,
            disk_budget: None,
            reclaimable_memory_bytes: 0,
            alone: None,
            cell_room: None,
            provisioning: vec![],
            holds: vec![],
            closures: vec![],
            transient_work: None,
        };
        for (charge, kind) in [2 * GIB, 10 * GIB].into_iter().flat_map(|charge| {
            [CellAdmissionKind::Command, CellAdmissionKind::Residency].map(|kind| (charge, kind))
        }) {
            let reservation = ResourceReservation {
                memory_bytes: charge,
                concurrency_units: 2,
                source: ResourceReservationSource::Unmeasured,
                ..ResourceReservation::default()
            };
            for class in [CellCommandClass::Other, CellCommandClass::CargoTest] {
                let candidate = assemble_candidate(CandidateInputs {
                    reservation: &reservation,
                    command_class: class,
                    admission_kind: kind,
                    interactive: true,
                    work: PipeFloorWork::Process,
                    needs_build_volume: true,
                    provisions: None,
                    slots,
                    warm: false,
                    key: HardKey::default(),
                    away: false,
                    executor_id: "machine",
                    scratch_holder_executor_id: None,
                    publication: false,
                    work_class: PlacementWorkClass::ReviewChecks,
                    machine_role: MachineRole::General,
                    idle_fallback: Default::default(),
                    hosted: None,
                });
                let expected = Need::of(
                    &reservation,
                    class,
                    kind,
                    true,
                    PipeFloorWork::Process,
                    true,
                    None,
                    slots,
                );
                assert_eq!(candidate.need, expected);
                assert_eq!(candidate.need.budget_memory_bytes, charge);
                assert_eq!(
                    candidate.need.unclassified,
                    class == CellCommandClass::Other && kind == CellAdmissionKind::Command
                );
                if candidate.need.unclassified {
                    room.compiling = 0;
                    assert_eq!(fits(&room, &candidate.need), Ok(()));
                    room.compiling = 1;
                    assert!(matches!(
                        fits(&room, &candidate.need),
                        Err(RoomShort::Memory(_))
                    ));
                }
            }
        }
    }

    #[test]
    fn shared_candidate_matches_production_fields_after_measured_stamp() {
        const GIB: u64 = 1 << 30;
        for (budget, width, expected_peak) in [
            (Some(24 * GIB), 8, 24 * GIB),
            (Some(100 * GIB), 10, 30 * GIB),
        ] {
            let evidence = ProcessEvidence {
                demand: Some(ProcessDemand {
                    peak_bytes: 23 * GIB,
                    name: Some("rustc".into()),
                    suite: None,
                    measured_on: None,
                    kills_here: None,
                    basis: ProcessDemandBasis::ThisPlatform,
                }),
                slot_tree: Some(SlotTree {
                    jobs: 10,
                    tree_bytes: 30 * GIB,
                }),
                ..ProcessEvidence::default()
            };
            let encoded = serde_json::to_vec(&evidence).unwrap();
            let decoded: ProcessEvidence = serde_json::from_slice(&encoded).unwrap();
            assert_eq!(decoded, evidence);
            let mut reservation = ResourceReservation {
                memory_bytes: 4 * GIB,
                disk_growth_bytes: GIB,
                concurrency_units: 2,
                source: ResourceReservationSource::Declared,
                ..ResourceReservation::default()
            };
            stamp_measured_reservation(&mut reservation, &decoded, budget, width);
            assert_eq!(reservation.measured_peak_bytes, Some(expected_peak));
            let slots = CompileSlots { slots: 1, width };
            for (publication, class, role, role_affinity) in [
                (
                    true,
                    PlacementWorkClass::Services,
                    MachineRole::PublishOnly,
                    true,
                ),
                (
                    true,
                    PlacementWorkClass::Services,
                    MachineRole::ServicesOnly,
                    false,
                ),
                (
                    false,
                    PlacementWorkClass::Services,
                    MachineRole::ServicesOnly,
                    true,
                ),
            ] {
                for (warm, away, holder) in [
                    (false, false, None),
                    (true, true, Some("machine")),
                    (true, false, Some("other")),
                ] {
                    let key = HardKey {
                        deferred: away,
                        unmeasured_capacity: Some(budget),
                        clamped: !warm,
                    };
                    let actual = assemble_candidate(CandidateInputs {
                        reservation: &reservation,
                        command_class: CellCommandClass::CargoTest,
                        admission_kind: CellAdmissionKind::Command,
                        interactive: true,
                        work: PipeFloorWork::Process,
                        needs_build_volume: true,
                        provisions: Some("project"),
                        slots,
                        warm,
                        key,
                        away,
                        executor_id: "machine",
                        scratch_holder_executor_id: holder,
                        publication,
                        work_class: class,
                        machine_role: role,
                        idle_fallback: Default::default(),
                        hosted: None,
                    });
                    let expected = Candidate {
                        need: Need::of(
                            &reservation,
                            CellCommandClass::CargoTest,
                            CellAdmissionKind::Command,
                            true,
                            PipeFloorWork::Process,
                            true,
                            Some("project"),
                            slots,
                        ),
                        warm,
                        preference: Preference {
                            restart_demoted: false,
                            role_affinity,
                            scratch_holder: holder == Some("machine"),
                        },
                        key,
                        away,
                        idle_fallback: Default::default(),
                        hosted: None,
                    };
                    let Candidate {
                        need,
                        warm,
                        preference,
                        key,
                        away,
                        idle_fallback,
                        hosted,
                    } = actual;
                    assert_eq!(idle_fallback, expected.idle_fallback);
                    assert_eq!(hosted, expected.hosted);
                    assert_eq!(need, expected.need);
                    assert_eq!(warm, expected.warm);
                    assert_eq!(preference, expected.preference);
                    assert_eq!(key, expected.key);
                    assert_eq!(away, expected.away);
                    assert_eq!(need.budget_memory_bytes, expected_peak);
                }
            }
        }
    }
}

#[cfg(test)]
mod parked_tests {
    use super::*;
    use cairn_common::executor_protocol::{
        Allowance, AloneHold, AloneReason, AloneRoom, CellCommandClass, ExecutorSelector,
        MemoryRoom, OwnerDeathPolicy, ResidencyAcquireRequest, ResidencyFootprint, ResidencyHolder,
        ResourceReservation,
    };
    use cairn_common::pipe_health::PipeFloorWork;
    use cairn_common::wire_vocabulary::{CellAdmissionKind, CellPriority};
    use cairn_fleet::dispatcher::{Candidate, Dispatcher, Waiting};
    use cairn_fleet::eligibility::{admission_kind, pipe_floor_work};

    const GIB: u64 = 1 << 30;
    const MIB: u64 = 1 << 20;
    const NOW: u64 = 1_000;
    const SLOTS: CompileSlots = CompileSlots { slots: 4, width: 8 };

    fn bbs() -> AnnouncedRoom {
        AnnouncedRoom {
            standing: Default::default(),
            slots: SLOTS,
            compiling: 1,
            test_cores: 0,
            cores: Allowance {
                limit: 32,
                committed: 10,
            },
            memory: Some(MemoryRoom {
                available_bytes: 31 * GIB,
                owed_bytes: 19 * GIB,
                total_bytes: 62 * GIB,
            }),
            memory_budget: None,
            disk: None,
            disk_budget: None,
            reclaimable_memory_bytes: 0,
            alone: Some(AloneRoom {
                hold: AloneHold {
                    request_id: "slot-872".into(),
                    reason: AloneReason::CallerStated,
                    group: None,
                },
                charge_bytes: 31 * GIB,
            }),
            cell_room: None,
            provisioning: Vec::new(),
            holds: Vec::new(),
            closures: Vec::new(),
            transient_work: None,
        }
    }

    fn acquisition() -> CellRequest {
        crate::fleet::residency_placement_request_for_test(&ResidencyAcquireRequest {
            dev_setup_memory_bytes: 0,
            dev_home_actor: None,
            explicit_executor_name: None,
            holder: ResidencyHolder::Job {
                job_id: "a00cc6c2".into(),
            },
            repository: RepositoryLocator::ManagedObjects {
                project_id: "p".into(),
                repository_id: "p".into(),
                object_format: cairn_common::executor_protocol::GitObjectFormat::Sha1,
            },
            executor: Some(ExecutorSelector {
                name: Some("bbs".into()),
                ..ExecutorSelector::default()
            }),
            owner_ref: None,
            selector: None,
            initial_base_commit: "abc".into(),
            footprint: ResidencyFootprint {
                memory_bytes: 64 * MIB,
                disk_growth_bytes: GIB,
            },
            death_policy: OwnerDeathPolicy {
                heartbeat_timeout_ms: 30_000,
                reclaim_grace_ms: 30_000,
            },
            priority: CellPriority::AgentInteractive,
            wait_horizon_unix_ms: NOW + 600_000,
            waiting_since_unix_ms: NOW,
        })
    }

    fn need_of(request: &CellRequest, kind: CellAdmissionKind) -> Need {
        Need::of(
            &request.resource_reservation,
            request.command_class,
            kind,
            true,
            pipe_floor_work(request),
            false,
            None,
            SLOTS,
        )
    }

    fn waiting(entry_id: &str, need: Need, priority: CellPriority, sequence: u64) -> Waiting {
        Waiting {
            entry_id: entry_id.into(),
            seat: Seat::Ordinary,
            priority,
            queued_at_unix_ms: NOW,
            sequence,
            horizon_unix_ms: NOW + 600_000,
            reserve_from_unix_ms: NOW + 600_000,
            pinned_interactive_compile: None,
            candidates: [(
                "bbs".to_string(),
                Candidate {
                    need,
                    warm: false,
                    preference: Default::default(),
                    key: Default::default(),
                    away: false,
                    idle_fallback: Default::default(),
                    hosted: None,
                },
            )]
            .into(),
            warm_home: None,
            may_spill: false,
        }
    }

    fn offered(effects: &Effects) -> Vec<&str> {
        effects
            .assigned
            .iter()
            .map(|assignment| assignment.entry_id.as_str())
            .collect()
    }

    #[test]
    fn a_job_acquisition_named_onto_a_machine_is_offered_beside_a_lane_running_alone() {
        let mut yes = |_: &str, _: &str| true;
        let mut d = Dispatcher::default();
        d.attach("bbs", 1);
        d.set_room("bbs", 1, 1, bbs(), NOW, &mut yes);

        let other = Need::of(
            &ResourceReservation {
                concurrency_units: 1,
                memory_bytes: GIB,
                ..ResourceReservation::default()
            },
            CellCommandClass::Vitest,
            CellAdmissionKind::Command,
            false,
            PipeFloorWork::Process,
            false,
            None,
            SLOTS,
        );
        let placed = d.enqueue(
            waiting("other", other, CellPriority::ReviewCheck, 0),
            NOW,
            &mut yes,
        );
        assert_eq!(offered(&placed), ["other"], "other work keeps placing");

        let request = acquisition();
        assert_eq!(request.resource_reservation.concurrency_units, 0);
        assert_eq!(
            request.executor.as_ref().and_then(|s| s.name.as_deref()),
            Some("bbs")
        );

        let unclassified = need_of(&request, CellAdmissionKind::Command);
        assert!(unclassified.unclassified);
        let held = d.enqueue(
            waiting(
                "older",
                unclassified.clone(),
                CellPriority::AgentInteractive,
                1,
            ),
            NOW,
            &mut yes,
        );
        assert!(offered(&held).is_empty());
        match kept_off(&d, "older", "bbs", NOW) {
            Some(KeptOff::Short(words)) => {
                assert!(words.starts_with("its alone hold to clear"), "{words}")
            }
            _ => panic!("the parked list must name what holds it"),
        }
        let Some(Err(short)) = d.shortfall("older", "bbs", NOW) else {
            panic!("the lone lane holds it");
        };
        assert_eq!(
            room_short_reason(&short, &unclassified),
            None,
            "no memory inequality is recorded for a hold"
        );

        let need = need_of(&request, admission_kind(&request));
        assert!(!need.unclassified, "an acquisition runs no command");
        let joined = d.enqueue(
            waiting("acquire", need, CellPriority::AgentInteractive, 2),
            NOW,
            &mut yes,
        );
        assert_eq!(offered(&joined), ["acquire"], "offered at once");
        assert!(d.stranded(NOW).is_empty());
    }
}

pub(super) struct JoinHost<'a> {
    pub(super) fleet: &'a Fleet,
    pub(super) policy: &'a ActivePlacementPolicy,
}

impl PlacementJoinHost for JoinHost<'_> {
    fn ensure_placing_task(&self) {
        self.fleet.ensure_placing_task();
    }

    fn cadence_lane(&self, identity: &RequestIdentity) -> Option<(String, String)> {
        self.fleet.cadence_lane(identity)
    }

    fn after_snapshot(&self) -> Option<futures_util::future::BoxFuture<'static, ()>> {
        self.fleet.after_placement_snapshot()
    }

    fn refusal_policy(&self, request: &CellRequest) -> PlacementPolicyEvidence {
        policy_evidence(request, self.policy, false)
    }

    fn pipe_floor_refuses(&self, request: &CellRequest, now: u64) -> bool {
        self.fleet
            .colocated_pipe_floor_refuses(pipe_floor_work(request), now)
    }

    fn seat(&self, identity: &RequestIdentity) -> Seat {
        self.fleet.seat_of(identity)
    }

    fn room_refused(&self, rooms: Vec<String>) {
        self.fleet.note_dispatch_room_refusals(rooms);
    }
}
