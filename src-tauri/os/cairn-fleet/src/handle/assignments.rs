// WHY: lock order is `connections`, then `placing`, then the queue; nothing takes the queue's lock
// while holding `placing`.

#[cfg(any(test, feature = "test-utils"))]
use super::dispatcher::Dispatcher;
use super::*;

use crate::placement_state::Delivery;

#[must_use]
pub struct RequestedSeatGuard {
    pool: Fleet,
    request_id: String,
}

impl Drop for RequestedSeatGuard {
    fn drop(&mut self) {
        self.pool
            .in_flight
            .lock()
            .unwrap()
            .requested_seats
            .remove(&self.request_id);
    }
}

#[doc(hidden)]
pub trait AssignmentsFleetInternal {
    fn reseat_leader(&self, leader: &RequestIdentity);
    fn seat_check_request(
        &self,
        request_id: &str,
        seat: crate::seat::CheckSeat,
    ) -> RequestedSeatGuard;
    fn check_request_awaits_room(&self, request_id: &str) -> bool;
    fn reseat_check_request(&self, request_id: &str, seat: &crate::seat::CheckSeat) -> bool;
    #[cfg(any(test, feature = "test-utils"))]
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
    #[cfg(any(test, feature = "test-utils"))]
    fn dispatcher_declined(&self, entry_id: &str, executor_id: &str);
    fn dispatcher_attached(&self, executor_id: &str, generation: u64);
    fn machine_facts_posted(&self, executor_id: &str);
    fn machine_facts_posted_all(&self);
    fn after_placement_snapshot(&self) -> Option<futures_util::future::BoxFuture<'static, ()>>;
}

impl AssignmentsFleetInternal for Fleet {
    fn reseat_leader(&self, leader: &RequestIdentity) {
        self.as_ref()
            .reseat_leader(leader, |rooms| self.note_room_refusal(rooms));
    }

    fn seat_check_request(
        &self,
        request_id: &str,
        seat: crate::seat::CheckSeat,
    ) -> RequestedSeatGuard {
        self.in_flight.lock().unwrap().requested_seats.insert(
            request_id.to_string(),
            crate::coalescing::RequestedSeat {
                seat,
                claimed_in: None,
            },
        );
        RequestedSeatGuard {
            pool: self.clone(),
            request_id: request_id.to_string(),
        }
    }

    fn check_request_awaits_room(&self, request_id: &str) -> bool {
        let leaders = {
            let registry = self.in_flight.lock().unwrap();
            if !registry.requested_seats.contains_key(request_id) {
                return false;
            }
            registry.leaders_answering(request_id)
        };
        !leaders.iter().any(|leader| {
            self.queue
                .with_entry_by_identity(leader, |entry| entry.is_claimed())
                .unwrap_or(false)
        })
    }

    fn reseat_check_request(&self, request_id: &str, seat: &crate::seat::CheckSeat) -> bool {
        let (previous, leaders) = {
            let mut registry = self.in_flight.lock().unwrap();
            let Some(requested) = registry.requested_seats.get(request_id) else {
                return false;
            };
            let previous = requested.seat.clone();
            registry.set_requested_seat(request_id, seat);
            (previous, registry.leaders_answering(request_id))
        };
        for leader in &leaders {
            self.reseat_leader(leader);
        }
        #[cfg(any(test, feature = "test-utils"))]
        if let Some((arrived, released)) = self.reseat_decision_probe.lock().unwrap().take() {
            let _ = arrived.send(());
            let _ = released.recv();
        }
        let leaders = {
            let mut registry = self.in_flight.lock().unwrap();
            let leaders = registry.leaders_answering(request_id);
            let entry = leaders.iter().find_map(|leader| {
                self.queue.with_entry_by_identity(leader, |entry| {
                    entry
                        .is_claimed()
                        .then(|| entry.seat_of_request(request_id))
                })
            });
            let Some(requested) = registry.requested_seats.get(request_id) else {
                return false;
            };
            // WHY: The request can be queued and claimed while this runs, so that it was claimed does
            // not say in which seat. A claimed entry keeps the seat it was claimed in; without an entry
            // the last claim's is remembered, and an unclaimed request can only start in the new one.
            let changed = match entry {
                Some(None) => true,
                Some(Some(claimed_in)) => {
                    claimed_in.as_ref().or(requested.claimed_in.as_ref()) == Some(seat)
                }
                None => requested
                    .claimed_in
                    .as_ref()
                    .is_none_or(|claimed_in| claimed_in == seat),
            };
            if changed {
                return true;
            }
            registry.set_requested_seat(request_id, &previous);
            leaders
        };
        for leader in &leaders {
            self.reseat_leader(leader);
        }
        false
    }

    #[cfg(any(test, feature = "test-utils"))]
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

    #[cfg(any(test, feature = "test-utils"))]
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
            .map(|(seat, _)| seat == crate::seat::Seat::Deferred)
    }

    fn capture_placement_candidates_for_test(&self) -> Arc<Mutex<Vec<String>>> {
        let capture = Arc::new(Mutex::new(Vec::new()));
        self.lock_placing().candidate_capture = Some(capture.clone());
        capture
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub trait AssignmentsFleetInternal2 {
    fn with_dispatcher_for_test<T>(&self, act: impl FnOnce(&mut Dispatcher) -> T) -> T;
    fn with_placement_held_for_test<T>(&self, act: impl FnOnce() -> T) -> T;
}

#[cfg(any(test, feature = "test-utils"))]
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
