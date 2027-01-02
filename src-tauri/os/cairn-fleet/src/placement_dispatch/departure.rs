use super::dispatch::abandon_shared_assignment;
use crate::connection::ExecutorConnectionState;
use crate::placement_state::PlacementState;
use crate::queue;
use crate::runtime::FleetRuntime;
use cairn_common::executor_protocol::CellRequest;
use std::collections::HashMap;
use std::sync::Arc;

pub struct HomeReturn<'a, H> {
    fleet: &'a FleetRuntime<H>,
    identity: crate::RequestIdentity,
    returning: Arc<std::sync::atomic::AtomicBool>,
}

impl<H> HomeReturn<'_, H> {
    pub fn requested(&self) -> bool {
        self.returning.load(std::sync::atomic::Ordering::Relaxed)
    }
}

impl<H> Drop for HomeReturn<'_, H> {
    fn drop(&mut self) {
        self.fleet
            .lock_placing()
            .home_returns
            .remove(&self.identity);
    }
}

impl<H> FleetRuntime<H> {
    pub fn watch_home_return(&self, request: &CellRequest, home: &str) -> HomeReturn<'_, H> {
        let identity = (request.request_id.clone(), request.attempt_id.clone());
        let returning = Arc::new(std::sync::atomic::AtomicBool::new(false));
        self.lock_placing()
            .home_returns
            .insert(identity.clone(), (home.to_owned(), returning.clone()));
        HomeReturn {
            fleet: self,
            identity,
            returning,
        }
    }
}

pub struct JoinedDispatcher<'a, H> {
    fleet: &'a FleetRuntime<H>,
    pub entry_id: String,
}

impl<'a, H> JoinedDispatcher<'a, H> {
    pub fn new(fleet: &'a FleetRuntime<H>, entry_id: String) -> Self {
        Self { fleet, entry_id }
    }
}

impl<H> Drop for JoinedDispatcher<'_, H> {
    fn drop(&mut self) {
        self.fleet.leave_dispatcher(&self.entry_id, |rooms| {
            self.fleet.note_dispatch_room_refusals(rooms)
        });
    }
}

pub struct PendingSharedGrant<'a, H> {
    runtime: &'a FleetRuntime<H>,
    charge_id: Option<u64>,
}

impl<H> FleetRuntime<H> {
    pub fn hold_shared_grant(&self, charge_id: Option<u64>) -> PendingSharedGrant<'_, H> {
        PendingSharedGrant {
            runtime: self,
            charge_id,
        }
    }

    pub fn abandon_pending_shared_grant(&self, id: u64) {
        abandon_shared_assignment(&mut self.lock_placing().core, id);
    }
}

impl<H> PendingSharedGrant<'_, H> {
    pub fn delivered(&mut self) {
        self.charge_id = None;
    }
}

impl<H> Drop for PendingSharedGrant<'_, H> {
    fn drop(&mut self) {
        if let Some(id) = self.charge_id {
            self.runtime.abandon_pending_shared_grant(id);
        }
    }
}

impl<H> FleetRuntime<H> {
    pub(super) fn withdraw_warm_handoff(
        &self,
        connections: &HashMap<String, ExecutorConnectionState>,
        placing: &mut PlacementState<H>,
        request_id: &str,
    ) -> Vec<String> {
        let Some(stale) = placing.warm_handoffs.remove(request_id) else {
            return Vec::new();
        };
        placing.remove_pending(&stale);
        self.dispatch_locked(connections, placing, |core, mut admit, now| {
            core.withdraw(&stale, now, &mut admit)
        })
    }

    pub(crate) fn hold_warm_handoff(&self, request_id: &str, entry_id: &str) -> Vec<String> {
        let connections = self.connections.lock();
        let mut placing = self.lock_placing();
        if !placing.pending.contains_key(entry_id)
            || placing
                .warm_handoffs
                .get(request_id)
                .is_some_and(|held| held == entry_id)
        {
            return Vec::new();
        }
        let room_refusals = self.withdraw_warm_handoff(&connections, &mut placing, request_id);
        placing
            .warm_handoffs
            .insert(request_id.to_owned(), entry_id.to_owned());
        room_refusals
    }

    pub fn leave_dispatcher(&self, entry_id: &str, refused: impl FnOnce(Vec<String>)) {
        self.leave_dispatcher_with_handoff(entry_id, true, refused);
    }

    pub(crate) fn withdraw_dispatcher(&self, entry_id: &str, refused: impl FnOnce(Vec<String>)) {
        self.leave_dispatcher_with_handoff(entry_id, false, refused);
    }

    fn leave_dispatcher_with_handoff(
        &self,
        entry_id: &str,
        preserve_handoff: bool,
        refused: impl FnOnce(Vec<String>),
    ) {
        let connections = self.connections.lock();
        let mut placing = self.lock_placing();
        if preserve_handoff
            && placing
                .pending
                .get(entry_id)
                .and_then(|pending| placing.warm_handoffs.get(&pending.request.request_id))
                .is_some_and(|handoff| handoff == entry_id)
        {
            return;
        }
        placing.remove_pending(entry_id);
        // WHY: A claimed offer keeps its charge; the queue is read after locking placement.
        let claimed_by = match self.queue.state_of(entry_id) {
            Some(queue::EntryState::Claimed { executor_id, .. }) => Some(executor_id),
            _ => None,
        };
        refused(
            self.dispatch_locked(&connections, &mut placing, |core, mut admit, now| {
                match &claimed_by {
                    Some(executor_id) => core.claimed(entry_id, executor_id, now, &mut admit),
                    None => core.withdraw(entry_id, now, &mut admit),
                }
            }),
        );
    }
}
