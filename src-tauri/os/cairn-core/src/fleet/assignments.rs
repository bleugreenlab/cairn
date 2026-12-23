// WHY: lock order is `connections`, then `placing`, then the queue; nothing takes the queue's lock
// while holding `placing`.

#[cfg(test)]
use super::dispatcher::Dispatcher;
use super::*;

use cairn_fleet::placement_state::Delivery;
use cairn_fleet::placement_state::PlacementState;

pub(super) type Placing = PlacementState<()>;

use cairn_fleet::placement_dispatch::{FigureRequest, Figured};

pub(crate) trait AssignmentsFleetInternal {
    fn reseat_leader(&self, leader: &RequestIdentity);
    fn figure(
        &self,
        request: &CellRequest,
        plan: Option<&ReservationPlan>,
        interactive: bool,
        execution_residency: Option<&ResidencyFence>,
        hosted_work: Option<&HostedWork>,
        only: Option<&str>,
    ) -> impl std::future::Future<Output = Figured> + Send;
    #[cfg(test)]
    #[allow(clippy::result_large_err)]
    fn join_dispatcher(
        &self,
        entry_id: &str,
        request: &CellRequest,
        plan: Option<Arc<ReservationPlan>>,
        policy: &ActivePlacementPolicy,
    ) -> impl std::future::Future<Output = Result<mpsc::UnboundedReceiver<Delivery>, CellOutcome>> + Send;
    #[allow(clippy::result_large_err)]
    fn await_assignment(
        &self,
        entry_id: &str,
        request: &CellRequest,
        plan: Option<&Arc<ReservationPlan>>,
        policy: &ActivePlacementPolicy,
        deliveries: &mut Option<mpsc::UnboundedReceiver<Delivery>>,
    ) -> impl std::future::Future<Output = Result<Placement, CellOutcome>> + Send;
    fn leave_dispatcher(&self, entry_id: &str);
    #[cfg(test)]
    fn dispatcher_declined(&self, entry_id: &str, executor_id: &str);
    fn dispatcher_attached(&self, executor_id: &str, generation: u64);
    fn machine_facts_posted(&self, executor_id: &str);
    fn machine_facts_posted_all(&self);
    fn spawn_refigure(&self, only: Option<String>);
    fn cadence_lane(&self, identity: &RequestIdentity) -> Option<(String, String)>;
    fn after_placement_snapshot(&self) -> Option<futures_util::future::BoxFuture<'static, ()>>;
}

impl AssignmentsFleetInternal for Fleet {
    fn reseat_leader(&self, leader: &RequestIdentity) {
        self.as_ref()
            .reseat_leader(leader, |rooms| self.note_room_refusal(rooms));
    }

    async fn figure(
        &self,
        request: &CellRequest,
        plan: Option<&ReservationPlan>,
        interactive: bool,
        execution_residency: Option<&ResidencyFence>,
        hosted_work: Option<&HostedWork>,
        only: Option<&str>,
    ) -> Figured {
        self.as_ref()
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
    async fn join_dispatcher(
        &self,
        entry_id: &str,
        request: &CellRequest,
        plan: Option<Arc<ReservationPlan>>,
        policy: &ActivePlacementPolicy,
    ) -> Result<mpsc::UnboundedReceiver<Delivery>, CellOutcome> {
        self.as_ref()
            .join_dispatcher(
                entry_id,
                request,
                plan,
                &self.placement_join_scope(policy, Self::after_placement_snapshot),
            )
            .await
    }

    #[allow(clippy::result_large_err)]
    async fn await_assignment(
        &self,
        entry_id: &str,
        request: &CellRequest,
        plan: Option<&Arc<ReservationPlan>>,
        policy: &ActivePlacementPolicy,
        deliveries: &mut Option<mpsc::UnboundedReceiver<Delivery>>,
    ) -> Result<Placement, CellOutcome> {
        self.as_ref()
            .await_assignment(
                entry_id,
                request,
                plan,
                deliveries,
                &self.placement_join_scope(policy, Self::after_placement_snapshot),
            )
            .await
    }

    fn leave_dispatcher(&self, entry_id: &str) {
        self.as_ref().leave_dispatcher(entry_id, |machines| {
            self.note_dispatch_room_refusals(machines)
        });
    }
    #[cfg(test)]
    fn dispatcher_declined(&self, entry_id: &str, executor_id: &str) {
        self.as_ref()
            .dispatcher_declined(entry_id, executor_id, |machines| {
                self.note_dispatch_room_refusals(machines)
            });
    }

    fn dispatcher_attached(&self, executor_id: &str, generation: u64) {
        self.placement_link_attached(executor_id, generation, Self::after_placement_snapshot);
    }

    fn machine_facts_posted(&self, executor_id: &str) {
        self.refigure_after_facts(executor_id, Self::after_placement_snapshot);
    }

    fn machine_facts_posted_all(&self) {
        self.refigure_after_all_facts(Self::after_placement_snapshot);
    }

    fn spawn_refigure(&self, only: Option<String>) {
        cairn_fleet::runtime::FleetRuntime::spawn_refigure(
            self,
            only,
            false,
            Self::after_placement_snapshot,
        );
    }

    fn cadence_lane(&self, identity: &RequestIdentity) -> Option<(String, String)> {
        self.purposes.lock().unwrap().cadence_lane(identity)
    }

    fn after_placement_snapshot(&self) -> Option<futures_util::future::BoxFuture<'static, ()>> {
        None
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub trait AssignmentsFleetExt {
    fn waiting_entries_for_test(&self, request_id: &str) -> Vec<String>;
    fn waiting_entry_is_deferred_for_test(&self, entry_id: &str) -> Option<bool>;
    fn capture_placement_candidates_for_test(&self) -> Arc<Mutex<Vec<String>>>;
}

#[cfg(any(test, feature = "test-utils"))]
impl AssignmentsFleetExt for Fleet {
    fn waiting_entries_for_test(&self, request_id: &str) -> Vec<String> {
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

    fn waiting_entry_is_deferred_for_test(&self, entry_id: &str) -> Option<bool> {
        self.lock_placing()
            .core
            .seat_of(entry_id)
            .map(|(seat, _)| seat == cairn_fleet::seat::Seat::Deferred)
    }

    fn capture_placement_candidates_for_test(&self) -> Arc<Mutex<Vec<String>>> {
        let capture = Arc::new(Mutex::new(Vec::new()));
        self.lock_placing().candidate_capture = Some(capture.clone());
        capture
    }
}

#[cfg(test)]
pub(crate) trait AssignmentsFleetInternal2 {
    fn with_dispatcher_for_test<T>(&self, act: impl FnOnce(&mut Dispatcher) -> T) -> T;
    fn with_placement_held_for_test<T>(&self, act: impl FnOnce() -> T) -> T;
}

#[cfg(test)]
impl AssignmentsFleetInternal2 for Fleet {
    fn with_dispatcher_for_test<T>(&self, act: impl FnOnce(&mut Dispatcher) -> T) -> T {
        act(&mut self.lock_placing().core)
    }

    fn with_placement_held_for_test<T>(&self, act: impl FnOnce() -> T) -> T {
        let _connections = self.lock_connections();
        let _placing = self.lock_placing();
        act()
    }
}
