//! Runner-local ownership of remote configured checks across a runner restart.
//! A terminal durable decision precedes cancellation or acknowledgement.
use super::*;
use crate::execution::cache::ObservationWriteError;
use cairn_core_base::storage::{check_lane_adoptions as store, LocalDb};
use cairn_fleet::execution_lifetime::{
    CellPlacement, ExecutedRequest, LeftRunningAttempt, UnboundResult,
};
use std::sync::atomic::{AtomicBool, Ordering};

/// How long a retained remote check result waits before retrying a durable
/// write the store did not commit for a transient reason. The result stays
/// held (no acknowledgement, no cancellation) until the same write commits; a
/// write refused outright settles the claim `lost` instead. Test builds keep the interval
/// short so a recovered store is observed promptly rather than waited out.
#[cfg(not(test))]
pub(crate) const RETAINED_RESULT_RETRY: Duration = Duration::from_secs(5);
#[cfg(test)]
pub(crate) const RETAINED_RESULT_RETRY: Duration = Duration::from_millis(20);

#[derive(Default)]
pub(super) struct CheckAdoptions {
    pub(super) db: Option<Arc<LocalDb>>,
    pub(super) templates: HashMap<RequestIdentity, store::Claim>,
    pub(super) mutation: Arc<tokio::sync::Mutex<()>>,
    consumers: HashMap<RequestIdentity, Vec<store::Waiter>>,
    subscriber_consumers: HashMap<RequestIdentity, CheckConsumerIdentity>,
    consumer_guards: HashMap<CheckConsumerIdentity, std::sync::Weak<CheckConsumerGuard>>,
    pub(super) claims: HashMap<RequestIdentity, store::Claim>,
    held: HashMap<RequestIdentity, UnboundResult>,
    received: HashSet<RequestIdentity>,
    /// Current-incarnation non-coalesced writes have no leader publication task.
    direct: HashMap<RequestIdentity, Option<u64>>,
    terminal: HashSet<RequestIdentity>,
    settling: HashSet<RequestIdentity>,
    waiters: HashMap<RequestIdentity, Vec<oneshot::Sender<CellOutcome>>>,
    accounted: HashSet<RequestIdentity>,
    reloaded: HashSet<RequestIdentity>,
    losing: HashSet<RequestIdentity>,
    release_authorized: HashSet<RequestIdentity>,
    #[cfg(test)]
    settlement_retry_probe: Option<mpsc::UnboundedSender<(RequestIdentity, String)>>,
}

struct CheckSettlementWorker {
    fleet: Fleet,
    identity: RequestIdentity,
}

impl Drop for CheckSettlementWorker {
    fn drop(&mut self) {
        lock_through_poison(&self.fleet.check_adoptions)
            .settling
            .remove(&self.identity);
    }
}

impl CheckAdoptions {
    fn forget_consumers(&mut self, identity: &RequestIdentity) {
        self.templates.remove(identity);
        self.direct.remove(identity);
        self.consumers.remove(identity);
        self.consumer_guards
            .retain(|consumer, _| &consumer.physical != identity);
        self.subscriber_consumers
            .retain(|_, consumer| &consumer.physical != identity);
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct CheckConsumerIdentity {
    physical: RequestIdentity,
    check_name: String,
    consumer: String,
    consumer_ref: String,
}

/// Follows one live consumer from its result through projection and delivery.
/// The physical publication state is shared; this lifetime is not.
pub(crate) struct CheckConsumerGuard {
    fleet: Fleet,
    identity: CheckConsumerIdentity,
    settled: AtomicBool,
}

impl CheckConsumerGuard {
    /// The durable request driver now owns delivery, even if its current task is dropped.
    /// This transfers custody without delivering or authorizing an acknowledgement.
    pub(crate) fn transfer_to_durable_driver(&self) {
        self.settled.store(true, Ordering::Release);
    }

    pub(crate) async fn deliver(
        &self,
        observation_id: &str,
    ) -> Result<(), crate::execution::cache::ObservationWriteError> {
        self.fleet
            .deliver_check_consumer(
                &self.identity.physical,
                &self.identity.check_name,
                &self.identity.consumer,
                &self.identity.consumer_ref,
                observation_id,
            )
            .await?;
        self.settled.store(true, Ordering::Release);
        Ok(())
    }
}

impl std::fmt::Debug for CheckConsumerGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("CheckConsumerGuard")
            .field(&self.identity)
            .finish()
    }
}

impl Drop for CheckConsumerGuard {
    fn drop(&mut self) {
        if self.settled.load(Ordering::Acquire) {
            return;
        }
        if lock_through_poison(&self.fleet.check_adoptions)
            .subscriber_consumers
            .values()
            .any(|identity| identity == &self.identity)
        {
            return;
        }
        if self.fleet.runner_stop.at().is_some()
            && self.fleet.adoption_owner(&self.identity.physical).is_some()
        {
            return;
        }
        let fleet = self.fleet.clone();
        let identity = self.identity.clone();
        let runtime = fleet
            .host_runtime
            .clone()
            .or_else(|| tokio::runtime::Handle::try_current().ok());
        cairn_common::task::spawn_onto(
            runtime.as_ref(),
            async move {
                loop {
                    if fleet.runner_stop.at().is_some()
                        && fleet.adoption_owner(&identity.physical).is_some()
                    {
                        return;
                    }
                    match fleet
                        .withdraw_check_consumer(
                            &identity.physical,
                            &identity.check_name,
                            &identity.consumer,
                            &identity.consumer_ref,
                            "live consumer dropped before its projection and delivery completed",
                        )
                        .await
                    {
                        Ok(()) => return,
                        Err(error) => log::error!(
                            "check_lane_adoption_waiters exact consumer withdrawal failed: {error}; no acknowledgement is authorized; retrying"
                        ),
                    }
                    tokio::time::sleep(RETAINED_RESULT_RETRY).await;
                }
            },
            || {
                log::error!(
                    "check consumer withdrawal retry could not start; its durable row remains unacknowledged"
                )
            },
        );
    }
}

impl Fleet {
    pub(super) fn track_check_consumer(
        &self,
        subscriber: RequestIdentity,
        physical: RequestIdentity,
        check_name: &str,
        source: &store::Claim,
    ) {
        self.bind_check_subscriber(
            subscriber,
            physical,
            check_name,
            &source.consumer,
            &source.consumer_ref,
        );
    }

    pub(super) fn bind_check_subscriber(
        &self,
        subscriber: RequestIdentity,
        physical: RequestIdentity,
        check_name: &str,
        consumer: &str,
        consumer_ref: &str,
    ) {
        self.check_adoptions
            .lock()
            .unwrap()
            .subscriber_consumers
            .insert(
                subscriber,
                CheckConsumerIdentity {
                    physical,
                    check_name: check_name.into(),
                    consumer: consumer.into(),
                    consumer_ref: consumer_ref.into(),
                },
            );
    }

    /// The adoption mutation gate orders this lookup with registration.
    pub(super) fn requested_subscribers(&self, row_id: &str) -> Vec<RequestIdentity> {
        self.check_adoptions
            .lock()
            .unwrap()
            .subscriber_consumers
            .iter()
            .filter(|(_, binding)| {
                binding.consumer == "requested" && binding.consumer_ref == row_id
            })
            .map(|(subscriber, _)| subscriber.clone())
            .collect()
    }

    /// A queued withdrawal already holds the adoption mutation gate and
    /// has durably recorded the cancellation. Mark that exact pending
    /// waiter before a shared grant can copy it into the durable ledger.
    pub(super) fn retire_queued_adoption_consumer(&self, subscriber: &RequestIdentity) {
        let mut state = self.check_adoptions.lock().unwrap();
        let Some(consumer) = state.subscriber_consumers.get(subscriber).cloned() else {
            return;
        };
        if let Some(waiters) = state.consumers.get_mut(&consumer.physical) {
            for waiter in waiters.iter_mut().filter(|waiter| {
                waiter.check_name == consumer.check_name
                    && waiter.consumer == consumer.consumer
                    && waiter.consumer_ref == consumer.consumer_ref
            }) {
                waiter.state = "cancelled".into();
                waiter.evidence = Some("superseded before any machine claimed it".into());
            }
        }
    }

    pub(super) fn take_check_consumer_guard(
        &self,
        subscriber: &RequestIdentity,
    ) -> Option<Arc<CheckConsumerGuard>> {
        let mut state = lock_through_poison(&self.check_adoptions);
        let identity = state.subscriber_consumers.remove(subscriber)?;
        if let Some(guard) = state
            .consumer_guards
            .get(&identity)
            .and_then(std::sync::Weak::upgrade)
        {
            return Some(guard);
        }
        let guard = Arc::new(CheckConsumerGuard {
            fleet: self.clone(),
            identity: identity.clone(),
            settled: AtomicBool::new(false),
        });
        state
            .consumer_guards
            .insert(identity, Arc::downgrade(&guard));
        Some(guard)
    }

    pub(crate) fn check_consumer_guard_for(
        &self,
        identity: &RequestIdentity,
        check_name: &str,
        source: &store::Claim,
    ) -> Arc<CheckConsumerGuard> {
        let consumer = CheckConsumerIdentity {
            physical: identity.clone(),
            check_name: check_name.into(),
            consumer: source.consumer.clone(),
            consumer_ref: source.consumer_ref.clone(),
        };
        let mut state = self.check_adoptions.lock().unwrap();
        if let Some(guard) = state
            .consumer_guards
            .get(&consumer)
            .and_then(std::sync::Weak::upgrade)
        {
            return guard;
        }
        if state.templates.contains_key(identity) && !state.claims.contains_key(identity) {
            let consumers = state.consumers.entry(identity.clone()).or_default();
            if !consumers.iter().any(|waiter| {
                waiter.check_name == check_name
                    && waiter.consumer == source.consumer
                    && waiter.consumer_ref == source.consumer_ref
            }) {
                consumers.push(store::Waiter {
                    request_id: identity.0.clone(),
                    attempt_id: identity.1.clone(),
                    check_name: check_name.into(),
                    item_index: source
                        .check_names
                        .iter()
                        .position(|name| name == check_name)
                        .unwrap_or(0),
                    consumer: source.consumer.clone(),
                    consumer_ref: source.consumer_ref.clone(),
                    state: "running".into(),
                    evidence: None,
                    observation_id: None,
                    updated_ms: unix_time_ms() as i64,
                });
            }
        }
        let guard = Arc::new(CheckConsumerGuard {
            fleet: self.clone(),
            identity: consumer.clone(),
            settled: AtomicBool::new(false),
        });
        state
            .consumer_guards
            .insert(consumer, Arc::downgrade(&guard));
        guard
    }

    pub(crate) async fn withdraw_check_consumer(
        &self,
        identity: &RequestIdentity,
        check_name: &str,
        consumer: &str,
        consumer_ref: &str,
        evidence: &str,
    ) -> Result<(), String> {
        let (gate, db) = {
            let state = self.check_adoptions.lock().unwrap();
            (state.mutation.clone(), state.db.clone())
        };
        let Some(db) = db else {
            return Ok(());
        };
        let _mutation = gate.lock().await;
        let logical = CheckConsumerIdentity {
            physical: identity.clone(),
            check_name: check_name.into(),
            consumer: consumer.into(),
            consumer_ref: consumer_ref.into(),
        };
        let (registered, active) = {
            let state = self.check_adoptions.lock().unwrap();
            (
                state
                    .subscriber_consumers
                    .values()
                    .any(|candidate| candidate == &logical),
                state
                    .consumer_guards
                    .get(&logical)
                    .and_then(std::sync::Weak::upgrade),
            )
        };
        if registered || active.is_some() {
            return Ok(());
        }
        self.withdraw_check_consumer_locked(
            db,
            identity,
            check_name,
            consumer,
            consumer_ref,
            evidence,
        )
        .await
    }

    /// The caller owns the mutation gate and decides whether this is lifetime
    /// cleanup or an authoritative withdrawal of a superseded purpose.
    async fn withdraw_check_consumer_locked(
        &self,
        db: Arc<LocalDb>,
        identity: &RequestIdentity,
        check_name: &str,
        consumer: &str,
        consumer_ref: &str,
        evidence: &str,
    ) -> Result<(), String> {
        {
            let mut state = self.check_adoptions.lock().unwrap();
            if state.templates.contains_key(identity) && !state.claims.contains_key(identity) {
                if let Some(consumers) = state.consumers.get_mut(identity) {
                    for waiter in consumers.iter_mut().filter(|waiter| {
                        waiter.check_name == check_name
                            && waiter.consumer == consumer
                            && waiter.consumer_ref == consumer_ref
                    }) {
                        waiter.state = "cancelled".into();
                        waiter.evidence = Some(evidence.into());
                    }
                }
                return Ok(());
            }
        }
        let consumers = store::waiters(&db, &identity.0, &identity.1)
            .await
            .map_err(|error| error.to_string())?;
        let Some(waiter) = consumers.into_iter().find(|waiter| {
            waiter.check_name == check_name
                && waiter.consumer == consumer
                && waiter.consumer_ref == consumer_ref
        }) else {
            return Ok(());
        };
        let terminal = match waiter.state.as_str() {
            "recorded" => Some("recorded_undelivered"),
            "running" | "awaiting_adoption" | "joined" => Some("cancelled"),
            _ => None,
        };
        if let Some(terminal) = terminal {
            store::transition_waiter(&db, &waiter, terminal, Some(evidence), None)
                .await
                .map_err(|error| error.to_string())?;
        }
        let consumers = store::waiters(&db, &identity.0, &identity.1)
            .await
            .map_err(|error| error.to_string())?;
        self.check_adoptions
            .lock()
            .unwrap()
            .consumers
            .insert(identity.clone(), consumers);
        if let Some(claim) = store::lookup(&db, &identity.0, &identity.1)
            .await
            .map_err(|error| error.to_string())?
        {
            self.maybe_finish_check_locked(&db, &claim).await?;
        }
        self.reoffer_unowned_held_result(identity);
        Ok(())
    }

    /// A result held for an adopter waits for that adopter to bind it. Once
    /// the last adopter has withdrawn, nothing ever will, and the machine keeps
    /// the result (and blocks its own update) until it is acknowledged. The
    /// result goes back to the adoption queue, which records it from the
    /// claim's own contract or settles the claim, and acknowledges it either way.
    fn reoffer_unowned_held_result(&self, identity: &RequestIdentity) {
        if self.adoption_owner(identity).is_some() {
            return;
        }
        let held = {
            let mut state = self.check_adoptions.lock().unwrap();
            let bound = state
                .waiters
                .get(identity)
                .is_some_and(|binders| binders.iter().any(|binder| !binder.is_closed()));
            if bound || !state.claims.contains_key(identity) {
                return;
            }
            state.held.remove(identity)
        };
        if let Some(result) = held {
            log::info!(
                "request {} attempt {} has no adopter left; its held result is offered for unowned recording",
                identity.0,
                identity.1
            );
            self.offer_unbound_result(result);
        }
    }

    /// Every check-request consumer that still owns a claim reloaded at boot:
    /// the ones whose request must still be open for anything to adopt them.
    pub(crate) fn reloaded_request_adopters(&self) -> Vec<store::Waiter> {
        let state = self.check_adoptions.lock().unwrap();
        state
            .reloaded
            .iter()
            .filter_map(|key| state.consumers.get(key))
            .flatten()
            .filter(|waiter| waiter.is_request_adopter())
            .cloned()
            .collect()
    }

    pub(crate) fn register_check_claim(&self, identity: RequestIdentity, claim: store::Claim) {
        self.check_adoptions
            .lock()
            .unwrap()
            .templates
            .insert(identity, claim);
    }

    pub(super) fn register_direct_check(&self, identity: RequestIdentity) {
        let mut state = self.check_adoptions.lock().unwrap();
        if state.templates.contains_key(&identity) {
            state.direct.insert(identity, None);
        }
    }

    pub(super) fn is_direct_check_result(
        &self,
        identity: &RequestIdentity,
        executor: &str,
    ) -> bool {
        let state = self.check_adoptions.lock().unwrap();
        state.direct.contains_key(identity)
            && state
                .claims
                .get(identity)
                .is_some_and(|claim| claim.executor_id == executor)
    }

    /// Receipt proves physical completion, not publication or consumer delivery.
    /// Queue the durable writer independently of the submitting future's lifetime.
    pub(super) fn receive_direct_check_result(&self, identity: &RequestIdentity, executor: &str) {
        self.acknowledge_settled_result(executor, identity);
        let first = {
            let mut state = self.check_adoptions.lock().unwrap();
            state.claims.contains_key(identity) && state.received.insert(identity.clone())
        };
        if first {
            self.retry_check_settlement(identity);
        }
    }

    #[cfg(test)]
    pub(crate) fn assert_check_settlement_drained_for_test(&self, identity: &RequestIdentity) {
        let state = self.check_adoptions.lock().unwrap();
        assert!(!state.claims.contains_key(identity));
        assert!(!state.direct.contains_key(identity));
        assert!(!state.received.contains(identity));
        assert!(!state.held.contains_key(identity));
        assert!(!state.templates.contains_key(identity));
        assert!(!state.consumers.contains_key(identity));
        drop(state);
        assert!(!self.deferred_acks.lock().unwrap().contains_key(&identity.0));
        assert!(self
            .purpose_debts()
            .iter()
            .all(|debt| &debt.request != identity));
    }

    #[cfg(test)]
    pub(crate) fn direct_settlement_retries_for_test(
        &self,
    ) -> mpsc::UnboundedReceiver<(RequestIdentity, String)> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.check_adoptions.lock().unwrap().settlement_retry_probe = Some(tx);
        rx
    }

    #[cfg(test)]
    pub(crate) fn remove_machine_for_check_adoption_test(&self, executor_id: &str, evidence: &str) {
        self.settle_purpose_debts_for_lost_machine(executor_id, evidence);
    }

    #[cfg(test)]
    pub(crate) fn has_pending_adopted_binder(&self, identity: &RequestIdentity) -> bool {
        self.check_adoptions
            .lock()
            .unwrap()
            .waiters
            .get(identity)
            .is_some_and(|waiters| waiters.iter().any(|waiter| !waiter.is_closed()))
    }

    pub(crate) fn is_check_adoption_reloaded(&self, identity: &RequestIdentity) -> bool {
        self.check_adoptions
            .lock()
            .unwrap()
            .reloaded
            .contains(identity)
    }

    pub fn check_claim(&self, identity: &RequestIdentity) -> Option<store::Claim> {
        self.check_adoptions
            .lock()
            .unwrap()
            .claims
            .get(identity)
            .cloned()
    }

    pub(crate) fn check_left_running(&self, identity: &RequestIdentity) -> Option<store::Claim> {
        self.runner_stop.at()?;
        self.adoption_owner(identity)?;
        self.check_claim(identity)
    }

    pub(crate) fn adoption_owner(&self, identity: &RequestIdentity) -> Option<AdoptionOwner> {
        if self.owns_operator_act(identity) {
            return Some(AdoptionOwner::OperatorAct);
        }
        let state = self.check_adoptions.lock().unwrap();
        let claim = state.claims.get(identity)?;
        if !can_adopt_claim(claim) {
            return None;
        }
        let waiters = state.consumers.get(identity)?;
        if waiters.iter().any(|waiter| waiter.is_cadence_adopter()) {
            Some(AdoptionOwner::MainCadence)
        } else if waiters.iter().any(|waiter| waiter.is_request_adopter()) {
            Some(AdoptionOwner::CheckRequest)
        } else {
            None
        }
    }

    pub(super) fn left_running_attempt(
        &self,
        identity: &RequestIdentity,
    ) -> Option<LeftRunningAttempt> {
        let stopped_at_ms = self.runner_stop.at()?;
        if let Some(executor_id) = self.operator_act_executor(identity) {
            return Some(LeftRunningAttempt {
                machine: self.executor_name_for_text(&executor_id),
                request_id: identity.0.clone(),
                attempt_id: identity.1.clone(),
                executor_id,
                stopped_at_ms,
            });
        }
        let claim = self.check_left_running(identity)?;
        Some(LeftRunningAttempt {
            machine: claim.machine,
            request_id: claim.request_id,
            attempt_id: claim.attempt_id,
            executor_id: claim.executor_id,
            stopped_at_ms,
        })
    }

    /// Production links wait here before attach/Ready, so ownership is known
    /// before any resent result or opening account can be ingested.
    pub async fn await_restart_adoptions_loaded(&self) {
        self.await_purpose_debts_loaded().await;
    }

    pub(super) async fn claim_check_at_grant(
        &self,
        identity: &RequestIdentity,
        selected: &SelectedExecutor,
        at: u64,
    ) {
        let gate = self.check_adoptions.lock().unwrap().mutation.clone();
        let _mutation = gate.lock().await;
        let (db, template) = {
            let mut state = self.check_adoptions.lock().unwrap();
            (state.db.clone(), state.templates.remove(identity))
        };
        if selected.colocated {
            return;
        }
        let (Some(db), Some(mut claim)) = (db, template) else {
            return;
        };
        claim.request_id = identity.0.clone();
        claim.attempt_id = identity.1.clone();
        claim.executor_id = selected.executor_id.clone();
        claim.machine = self.executor_name_for_text(&selected.executor_id);
        claim.platform = selected.capabilities.os.clone();
        claim.executor_protocol_version = Some(selected.peer_protocol.version());
        claim.granted_at_ms = at as i64;
        claim.updated_ms = at as i64;
        claim.state = "running".into();
        claim.stopped_at_ms = None;
        if serde_json::to_vec(&claim.recording_plans).map_or(true, |plans| plans.len() > 256 * 1024)
        {
            claim.recording_plans.clear();
            claim.evidence = Some("not adoptable: recording plans exceed 256 KiB".into());
        } else if claim.recording_plans.len() != claim.check_names.len()
            || claim.recording_plans.iter().any(serde_json::Value::is_null)
        {
            claim.evidence = Some("not adoptable: recording plans are incomplete".into());
        }
        claim.observation_id = None;
        let pending = self
            .check_adoptions
            .lock()
            .unwrap()
            .consumers
            .remove(identity)
            .unwrap_or_default();
        let mut consumers: Vec<_> = claim
            .check_names
            .iter()
            .enumerate()
            .filter(|(_, check_name)| {
                !pending.iter().any(|waiter| {
                    &waiter.check_name == *check_name && waiter.consumer == claim.consumer
                })
            })
            .map(|(item_index, check_name)| store::Waiter {
                request_id: identity.0.clone(),
                attempt_id: identity.1.clone(),
                check_name: check_name.clone(),
                item_index,
                consumer: claim.consumer.clone(),
                consumer_ref: claim.consumer_ref.clone(),
                state: "running".into(),
                observation_id: None,
                evidence: None,
                updated_ms: at as i64,
            })
            .collect();
        for mut waiter in pending {
            if let Some(index) = claim
                .check_names
                .iter()
                .position(|name| name == &waiter.check_name)
            {
                waiter.item_index = index;
                if !consumers
                    .iter()
                    .any(|existing| same_waiter(existing, &waiter))
                {
                    consumers.push(waiter);
                }
            }
        }
        match store::insert_grant(&db, &claim, &consumers).await {
            Ok(()) => {
                self.deferred_acks
                    .lock()
                    .unwrap()
                    .entry(identity.0.clone())
                    .or_default();
                let mut state = self.check_adoptions.lock().unwrap();
                state.consumers.insert(identity.clone(), consumers);
                state.claims.insert(identity.clone(), claim);
                if let Some(generation) = state.direct.get_mut(identity) {
                    *generation = Some(selected.generation);
                }
            }
            Err(error) => log::error!(
                "check_lane_adoptions grant write failed for request {} attempt {}: {error}; this lane is not adoptable",
                identity.0,
                identity.1
            ),
        }
    }

    /// Called synchronously from result ingest as well as the durable adoption
    /// router. Holding here is essential: resends precede the opening snapshot,
    /// but the asynchronous router need not have read its store by that snapshot.
    pub(crate) fn hold_check_adoption(&self, mut result: UnboundResult) {
        let key = (result.request_id.clone(), result.attempt_id.clone());
        // The link delivering an adopted result may be newer than the one the
        // work was granted on, and may speak a newer protocol after an update;
        // the work ran at the version its grant recorded.
        let granted_protocol = self
            .check_adoptions
            .lock()
            .unwrap()
            .claims
            .get(&key)
            .and_then(|claim| claim.executor_protocol_version);
        if let CellOutcome::Completed { metadata, .. } = &mut result.outcome {
            let connections = self.lock_connections();
            let Some(connection) = connections.get(&result.executor_id) else {
                return;
            };
            metadata.executor_id = connection.identity.executor_id.clone();
            metadata.executor_device_id = connection.identity.device_id.clone();
            metadata.executor_connection_generation = connection.generation;
            metadata.executor_protocol_version = granted_protocol;
        }
        let delivered = {
            let mut state = self.check_adoptions.lock().unwrap();
            if state
                .claims
                .get(&key)
                .is_none_or(|claim| claim.executor_id != result.executor_id)
            {
                return;
            }
            state.received.insert(key.clone());
            let mut delivered = false;
            for waiter in state.waiters.remove(&key).unwrap_or_default() {
                delivered |= waiter.send(result.outcome.clone()).is_ok();
            }
            let executor_id = result.executor_id.clone();
            state.held.insert(key.clone(), result);
            delivered.then_some(executor_id)
        };
        if let Some(executor_id) = delivered {
            self.acknowledge_settled_result(&executor_id, &key);
        }
    }

    /// Bind a previous runner's granted execution, without Offer or Granted.
    /// The caller installs its deferred acknowledgement before entering and
    /// keeps it until the observation and claim have both committed.
    pub(crate) async fn bind_adopted(
        &self,
        identity: RequestIdentity,
        executor_id: &str,
    ) -> ExecutedRequest {
        self.deferred_acks
            .lock()
            .unwrap()
            .entry(identity.0.clone())
            .or_default();
        let (tx, rx) = oneshot::channel();
        let held = {
            let mut state = self.check_adoptions.lock().unwrap();
            let Some(claim) = state.claims.get(&identity) else {
                return executor_unavailable("adopted check claim is no longer open".into()).into();
            };
            if claim.executor_id != executor_id {
                return executor_unavailable(
                    "adopted check claim names a different executor".into(),
                )
                .into();
            }
            state.waiters.entry(identity.clone()).or_default().push(tx);
            state.held.get(&identity).cloned()
        };
        if let Some(result) = held {
            self.hold_check_adoption(result);
        }
        let outcome = tokio::select! {
            biased;
            result = rx => result.unwrap_or_else(|_| executor_unavailable("adopted check binding was released".into())),
            at = self.runner_stop.stopped() => self.stopped_outcome(at, &identity, Some(executor_id)),
        };
        let mut executed: ExecutedRequest = outcome.into();
        executed.account.placement = Some(CellPlacement {
            executor_id: executor_id.into(),
            generation: self.link_generation(executor_id).unwrap_or(0),
            name: self.executor_name_for_text(executor_id),
            platform: self.executor_platform(executor_id),
        });
        if matches!(
            &executed.outcome,
            CellOutcome::Unavailable {
                reason: CellUnavailableReason::RunnerStopping { .. },
                ..
            }
        ) {
            executed.account.left_running = self.left_running_attempt(&identity);
        }
        executed
    }

    /// The caller holds the claim-state lock, after committing this exact
    /// attempt's disposition. Sibling claims keep their request-level fence.
    fn take_settled_check_acks(
        &self,
        state: &CheckAdoptions,
        identity: &RequestIdentity,
    ) -> HashSet<(String, String)> {
        let mut deferred = self.deferred_acks.lock().unwrap();
        let mut delivered = HashSet::new();
        if let Some(pending) = deferred.get_mut(&identity.0) {
            pending.retain(|(attempt, executor)| {
                if attempt == &identity.1 {
                    delivered.insert((attempt.clone(), executor.clone()));
                    false
                } else {
                    true
                }
            });
        }
        if state.claims.keys().any(|key| key.0 == identity.0) {
            deferred.entry(identity.0.clone()).or_default();
        } else if let Some(pending) = deferred.remove(&identity.0) {
            // A failed grant can leave a sibling receipt without a claim. Once
            // the last claim settles, no durable check debt fences that receipt.
            delivered.extend(pending);
        }
        delivered
    }

    /// The caller has already durably recorded loss. End any remaining work
    /// and release any retained result, then let the cadence's one waiter settle.
    pub(crate) fn cancel_adopted(&self, request_id: &str, attempt_id: &str, executor_id: &str) {
        let key = (request_id.to_owned(), attempt_id.to_owned());
        let (held, waiter, ended, mut delivered) = {
            let mut state = self.check_adoptions.lock().unwrap();
            let ended = state.received.contains(&key) || state.release_authorized.remove(&key);
            state.claims.remove(&key);
            state.forget_consumers(&key);
            state.reloaded.remove(&key);
            state.received.remove(&key);
            state.terminal.remove(&key);
            state.accounted.remove(&key);
            state.losing.remove(&key);
            let delivered = self.take_settled_check_acks(&state, &key);
            (
                state.held.remove(&key),
                state.waiters.remove(&key),
                ended,
                delivered,
            )
        };
        if let Some(generation) = self.link_generation(executor_id) {
            let _ = self.send_to(
                executor_id,
                generation,
                ExecutorMessage::Cancel {
                    request_id: request_id.into(),
                    attempt_id: attempt_id.into(),
                },
            );
        }
        if let Some(result) = held {
            delivered.insert((attempt_id.into(), result.executor_id));
        }
        for (attempt, executor) in delivered {
            self.send_result_ack(&executor, request_id, &attempt);
        }
        for waiter in waiter.unwrap_or_default() {
            let _ = waiter.send(executor_unavailable(
                "remote check adoption ended; see durable check_lane_adoptions evidence".into(),
            ));
        }
        if ended {
            self.purposes.lock().unwrap().finish(&key);
        } else {
            self.purposes.lock().unwrap().end_unconfirmed(
                &key,
                purpose::UnconfirmedReason::GrantAbandoned {
                    detail: "adoption ended; cancellation still awaits the machine's confirmation"
                        .into(),
                },
                unix_time_ms(),
            );
        }
        self.purpose_quiesced.notify_waiters();
    }

    pub(super) fn withdraw_check_purpose(
        &self,
        key: &cairn_fleet::purpose::PurposeKey,
        physical: &RequestIdentity,
    ) {
        if self.runner_stop.at().is_some() {
            return;
        }
        let consumers = self
            .check_adoptions
            .lock()
            .unwrap()
            .consumers
            .get(physical)
            .cloned()
            .unwrap_or_default();
        for waiter in consumers.into_iter().filter(|waiter| {
            waiter.consumer == "main_cadence"
                && waiter.consumer_ref == key.as_str()
                && matches!(
                    waiter.state.as_str(),
                    "running" | "awaiting_adoption" | "joined" | "recorded"
                )
        }) {
            let fleet = self.clone();
            let runtime = fleet
                .host_runtime
                .clone()
                .or_else(|| tokio::runtime::Handle::try_current().ok());
            cairn_common::task::spawn_onto(
                runtime.as_ref(),
                async move {
                    loop {
                        match fleet.withdraw_purpose_consumer_once(&waiter).await {
                            Ok(()) => return,
                            Err(error) => log::error!(
                                "cadence purpose consumer withdrawal failed: {error}; no acknowledgement is authorized; retrying"
                            ),
                        }
                        tokio::time::sleep(RETAINED_RESULT_RETRY).await;
                    }
                },
                || {
                    log::error!(
                        "cadence purpose withdrawal retry could not start; its durable row remains unacknowledged"
                    )
                },
            );
        }
    }

    async fn withdraw_purpose_consumer_once(&self, waiter: &store::Waiter) -> Result<(), String> {
        let (gate, db) = {
            let state = self.check_adoptions.lock().unwrap();
            (state.mutation.clone(), state.db.clone())
        };
        let Some(db) = db else {
            return Ok(());
        };
        let _mutation = gate.lock().await;
        let physical = (waiter.request_id.clone(), waiter.attempt_id.clone());
        let alias_interests: Vec<_> = self
            .purpose_joiners
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, (key, _))| key.as_str() == waiter.consumer_ref)
            .map(|(alias, (_, subscribers))| (alias.clone(), subscribers.clone()))
            .collect();
        for (alias, subscribers) in alias_interests {
            let shares = {
                let registry = self.in_flight.lock().unwrap();
                subscribers.iter().any(|subscriber| {
                    registry
                        .subscriber_keys
                        .get(subscriber)
                        .is_some_and(|shared| shared.leader == physical)
                })
            };
            if shares
                && self.purposes.lock().unwrap().is_live_holder(
                    &cairn_fleet::purpose::PurposeKey::from_persisted(waiter.consumer_ref.clone()),
                    &alias,
                )
            {
                return Ok(());
            }
        }
        self.withdraw_check_consumer_locked(
            db,
            &physical,
            &waiter.check_name,
            &waiter.consumer,
            &waiter.consumer_ref,
            "cadence requester withdrew or was superseded",
        )
        .await
    }

    pub(super) fn withdraw_joiner_check_consumers(&self, request: &RequestIdentity) {
        let joining = self.purpose_joiners.lock().unwrap().get(request).cloned();
        if let Some((key, subscribers)) = joining {
            let physical: HashSet<_> = {
                let registry = self.in_flight.lock().unwrap();
                subscribers
                    .iter()
                    .filter_map(|subscriber| {
                        registry
                            .subscriber_keys
                            .get(subscriber)
                            .map(|shared| shared.leader.clone())
                    })
                    .collect()
            };
            for physical in physical {
                self.withdraw_check_purpose(&key, &physical);
            }
        }
    }

    pub(super) fn authorize_check_release(&self, identity: &RequestIdentity) {
        self.check_adoptions
            .lock()
            .unwrap()
            .release_authorized
            .insert(identity.clone());
    }

    pub(super) fn settle_check_claim(
        &self,
        key: &RequestIdentity,
        state_name: &'static str,
        evidence: String,
        release: bool,
    ) {
        let (db, claim) = {
            let mut state = self.check_adoptions.lock().unwrap();
            let Some(claim) = state.claims.get(key).cloned() else {
                return;
            };
            if release && !state.losing.insert(key.clone()) {
                return;
            }
            (state.db.clone(), claim)
        };
        let Some(db) = db else {
            return;
        };
        let fleet = self.clone();
        let key = key.clone();
        // Freeze the authoritative account/removal/overlap evidence once.
        // Retry only its persistence; elapsed time never becomes death evidence.
        let runtime = fleet
            .host_runtime
            .clone()
            .or_else(|| tokio::runtime::Handle::try_current().ok());
        cairn_common::task::spawn_onto(
            runtime.as_ref(),
            async move {
                let gate = fleet.check_adoptions.lock().unwrap().mutation.clone();
                loop {
                    let result = {
                        let _mutation = gate.lock().await;
                        let result = async {
                            if state_name == "lost" {
                                let consumers = store::waiters(&db, &key.0, &key.1)
                                    .await
                                    .map_err(|error| error.to_string())?;
                                let checks: Vec<_> = claim
                                    .check_names
                                    .iter()
                                    .filter(|name| {
                                        consumers.iter().any(|waiter| {
                                            waiter.check_name == **name
                                                && waiter.is_cadence_adopter()
                                        })
                                    })
                                    .cloned()
                                    .collect();
                                // A lost row can disappear from boot's open-claim
                                // scan. Its repair citation must already be durable.
                                crate::execution::checks_main::record_adoption_interruptions(
                                    &db, &claim, &checks,
                                )
                                .await?;
                            }
                            if release {
                                store::settle_failure(&db, &key.0, &key.1, state_name, &evidence)
                                    .await
                                    .map_err(|error| error.to_string())
                            } else {
                                store::transition(
                                    &db,
                                    &key.0,
                                    &key.1,
                                    state_name,
                                    Some(&evidence),
                                    None,
                                    None,
                                )
                                .await
                                .map_err(|error| error.to_string())
                            }
                        }
                        .await;
                        if result.is_ok() && release {
                            fleet.cancel_adopted(&key.0, &key.1, &claim.executor_id);
                        }
                        result
                    };
                    match result {
                        Ok(()) => return,
                        Err(error) => {
                            log::error!(
                                "check_lane_adoptions {state_name} write failed for request {}: {error}; no cancellation or acknowledgement is authorized; retrying the original evidence",
                                key.0
                            );
                            #[cfg(test)]
                            if let Some(probe) = fleet
                                .check_adoptions
                                .lock()
                                .unwrap()
                                .settlement_retry_probe
                                .clone()
                            {
                                let _ = probe.send((key.clone(), evidence.clone()));
                            }
                        }
                    }
                    tokio::time::sleep(RETAINED_RESULT_RETRY).await;
                }
            },
            || {
                log::error!(
                    "check adoption evidence settlement could not start; no cancellation or acknowledgement is authorized"
                )
            },
        );
    }

    /// Caller holds the mutation gate from before coalescing admission, so a
    /// recorder cannot acknowledge an execution while its new join is persisting.
    pub(super) async fn register_check_join_locked(
        &self,
        physical: &RequestIdentity,
        check_name: &str,
        source: &store::Claim,
    ) -> Result<(), String> {
        let (db, granted, template) = {
            let state = self.check_adoptions.lock().unwrap();
            (
                state.db.clone(),
                state.claims.get(physical).cloned(),
                state.templates.get(physical).cloned(),
            )
        };
        let durable = granted.is_some();
        let claim = match granted.or(template) {
            Some(claim) => Some(claim),
            None => match &db {
                Some(db) => store::lookup(db, &physical.0, &physical.1)
                    .await
                    .map_err(|e| e.to_string())?,
                None => None,
            },
        };
        let Some(claim) = claim else {
            return Ok(());
        };
        let Some(item_index) = claim.check_names.iter().position(|name| name == check_name) else {
            return Err(format!(
                "joined check {check_name} is absent from physical grant {}",
                physical.0
            ));
        };
        let waiter = store::Waiter {
            request_id: physical.0.clone(),
            attempt_id: physical.1.clone(),
            check_name: check_name.into(),
            item_index,
            consumer: source.consumer.clone(),
            consumer_ref: source.consumer_ref.clone(),
            state: "running".into(),
            observation_id: None,
            evidence: None,
            updated_ms: unix_time_ms() as i64,
        };
        let physically_persisted = durable || !matches!(claim.state.as_str(), "" | "template");
        // A template is held in memory only; its grant commits all pending
        // joins atomically with the physical row before sending Granted.
        let pending_template = self
            .check_adoptions
            .lock()
            .unwrap()
            .templates
            .contains_key(physical);
        if physically_persisted && !pending_template {
            let db = db
                .as_ref()
                .ok_or_else(|| "check adoption store is not attached".to_string())?;
            store::insert_waiter(db, &waiter)
                .await
                .map_err(|e| e.to_string())?;
        }
        let mut state = self.check_adoptions.lock().unwrap();
        let consumers = state.consumers.entry(physical.clone()).or_default();
        if !consumers
            .iter()
            .any(|existing| same_waiter(existing, &waiter))
        {
            consumers.push(waiter);
        }
        Ok(())
    }

    pub(crate) async fn record_check_claim_observation(
        &self,
        identity: &RequestIdentity,
        check_name: &str,
        observation_id: &str,
    ) -> Result<(), ObservationWriteError> {
        let (gate, db) = {
            let state = self.check_adoptions.lock().unwrap();
            (state.mutation.clone(), state.db.clone())
        };
        let Some(db) = db else {
            return Ok(());
        };
        let _mutation = gate.lock().await;
        let Some(claim) = store::lookup(&db, &identity.0, &identity.1).await? else {
            return Ok(());
        };
        if !claim.check_names.iter().any(|name| name == check_name) {
            return Err(ObservationWriteError::Refused(format!(
                "check {check_name} is not in remote grant {}",
                identity.0
            )));
        }
        let consumers = store::waiters(&db, &identity.0, &identity.1).await?;
        for waiter in consumers
            .iter()
            .filter(|waiter| waiter.check_name == check_name)
        {
            if waiter.state == "cancelled" {
                store::record_cancelled_waiter_observation(&db, waiter, observation_id).await?;
                continue;
            }
            store::transition_waiter(&db, waiter, "recorded", None, Some(observation_id)).await?;
        }
        self.maybe_finish_check_locked(&db, &claim).await
    }

    /// The durable state of one consumer of a physical lane, or `None` when the
    /// store is not attached or holds no such consumer.
    pub(crate) async fn check_consumer_state(
        &self,
        identity: &RequestIdentity,
        check_name: &str,
        consumer: &str,
        consumer_ref: &str,
    ) -> Result<Option<String>, ObservationWriteError> {
        let db = self.check_adoptions.lock().unwrap().db.clone();
        let Some(db) = db else {
            return Ok(None);
        };
        Ok(store::waiters(&db, &identity.0, &identity.1)
            .await?
            .into_iter()
            .find(|waiter| {
                waiter.check_name == check_name
                    && waiter.consumer == consumer
                    && waiter.consumer_ref == consumer_ref
            })
            .map(|waiter| waiter.state))
    }

    pub(crate) async fn deliver_check_consumer(
        &self,
        identity: &RequestIdentity,
        check_name: &str,
        consumer: &str,
        consumer_ref: &str,
        observation_id: &str,
    ) -> Result<(), ObservationWriteError> {
        let db = self.check_adoptions.lock().unwrap().db.clone();
        let Some(db) = db else {
            return Ok(());
        };
        let Some(waiter) = store::waiters(&db, &identity.0, &identity.1)
            .await?
            .into_iter()
            .find(|waiter| {
                waiter.check_name == check_name
                    && waiter.consumer == consumer
                    && waiter.consumer_ref == consumer_ref
            })
        else {
            if store::lookup(&db, &identity.0, &identity.1)
                .await?
                .is_none()
            {
                return Ok(());
            }
            return Err(ObservationWriteError::Refused(format!(
                "no durable {consumer} consumer {consumer_ref} for {check_name} on request {}",
                identity.0
            )));
        };
        self.deliver_check_waiter(&waiter, observation_id).await
    }

    pub(crate) async fn deliver_check_waiter(
        &self,
        waiter: &store::Waiter,
        observation_id: &str,
    ) -> Result<(), ObservationWriteError> {
        let (gate, db) = {
            let state = self.check_adoptions.lock().unwrap();
            (state.mutation.clone(), state.db.clone())
        };
        let db = db.ok_or_else(|| {
            ObservationWriteError::Transient("check adoption store is not attached".to_string())
        })?;
        let _mutation = gate.lock().await;
        let current = store::waiters(&db, &waiter.request_id, &waiter.attempt_id)
            .await?
            .into_iter()
            .find(|candidate| same_waiter(candidate, waiter))
            .ok_or_else(|| {
                ObservationWriteError::Refused("check consumer no longer exists".to_string())
            })?;
        if current.observation_id.as_deref() != Some(observation_id)
            || !matches!(current.state.as_str(), "recorded" | "delivered")
        {
            return Err(ObservationWriteError::Refused(
                "check consumer must have a committed observation before delivery".into(),
            ));
        }
        store::transition_waiter(&db, waiter, "delivered", None, Some(observation_id)).await?;
        if let Some(claim) = store::lookup(&db, &waiter.request_id, &waiter.attempt_id).await? {
            self.maybe_finish_check_locked(&db, &claim).await?;
        }
        Ok(())
    }

    async fn maybe_finish_check_locked(
        &self,
        db: &LocalDb,
        claim: &store::Claim,
    ) -> Result<(), ObservationWriteError> {
        let consumers = store::waiters(db, &claim.request_id, &claim.attempt_id).await?;
        let complete = claim.check_names.iter().all(|name| {
            consumers
                .iter()
                .any(|w| &w.check_name == name && w.observation_id.is_some())
        });
        let delivered = consumers.iter().all(|w| {
            matches!(
                w.state.as_str(),
                "delivered" | "recorded_undelivered" | "cancelled" | "lost"
            )
        });
        if !delivered {
            return Ok(());
        }
        let key = (claim.request_id.clone(), claim.attempt_id.clone());
        if !complete {
            // An empty coalescing tombstone remains joinable until its leader
            // publishes. Consumer withdrawal alone cannot end its physical claim.
            let ready = {
                let state = self.check_adoptions.lock().unwrap();
                state.terminal.contains(&key)
                    || (state.direct.contains_key(&key) && state.received.contains(&key))
            };
            if ready {
                store::settle_failure(
                    db,
                    &key.0,
                    &key.1,
                    "cancelled",
                    "physical check completed but no live consumer remained to record it",
                )
                .await?;
                self.authorize_check_release(&key);
                self.cancel_adopted(&key.0, &key.1, &claim.executor_id);
            }
            return Ok(());
        }
        let observation = consumers.iter().find_map(|w| w.observation_id.as_deref());
        store::transition(
            db,
            &claim.request_id,
            &claim.attempt_id,
            "recorded",
            None,
            observation,
            None,
        )
        .await?;
        let key = (claim.request_id.clone(), claim.attempt_id.clone());
        self.finish_check_claim(&key);
        let delivered = {
            let state = self.check_adoptions.lock().unwrap();
            self.take_settled_check_acks(&state, &key)
        };
        for (attempt, executor) in delivered {
            self.send_result_ack(&executor, &key.0, &attempt);
        }
        Ok(())
    }

    pub(super) fn check_leader_completed(&self, identity: &RequestIdentity) {
        {
            let mut state = self.check_adoptions.lock().unwrap();
            if !state.claims.contains_key(identity) {
                state.forget_consumers(identity);
                return;
            }
            if !state.terminal.insert(identity.clone()) {
                return;
            }
        }
        self.retry_check_settlement(identity);
    }

    fn retry_check_settlement(&self, identity: &RequestIdentity) {
        let (gate, db) = {
            let mut state = self.check_adoptions.lock().unwrap();
            let Some(db) = state.db.clone() else {
                return;
            };
            if !state.claims.contains_key(identity) || !state.settling.insert(identity.clone()) {
                return;
            }
            (state.mutation.clone(), db)
        };
        let worker = CheckSettlementWorker {
            fleet: self.clone(),
            identity: identity.clone(),
        };
        let fleet = self.clone();
        let identity = identity.clone();
        let runtime = fleet
            .host_runtime
            .clone()
            .or_else(|| tokio::runtime::Handle::try_current().ok());
        cairn_common::task::spawn_onto(
            runtime.as_ref(),
            async move {
                let _worker = worker;
                loop {
                    let result = async {
                        let _mutation = gate.lock().await;
                        if !fleet
                            .check_adoptions
                            .lock()
                            .unwrap()
                            .claims
                            .contains_key(&identity)
                        {
                            return Ok(());
                        }
                        if let Some(claim) = store::lookup(&db, &identity.0, &identity.1)
                            .await
                            .map_err(|error| error.to_string())?
                        {
                            fleet.maybe_finish_check_locked(&db, &claim).await?;
                        }
                        Ok::<_, String>(())
                    }
                    .await;
                    match result {
                        Ok(()) => return,
                        Err(error) => {
                            log::error!(
                                "terminal check consumer settlement failed: {error}; no acknowledgement is authorized; retrying the original completion evidence"
                            );
                            #[cfg(test)]
                            if let Some(probe) = fleet
                                .check_adoptions
                                .lock()
                                .unwrap()
                                .settlement_retry_probe
                                .clone()
                            {
                                let _ = probe.send((identity.clone(), "physical check completed but no live consumer remained to record it".into()));
                            }
                        }
                    }
                    tokio::time::sleep(RETAINED_RESULT_RETRY).await;
                }
            },
            || {
                log::error!(
                    "terminal check settlement retry could not start; its result remains unacknowledged"
                )
            },
        );
    }

    pub(crate) fn finish_check_claim(&self, identity: &RequestIdentity) {
        {
            let mut state = self.check_adoptions.lock().unwrap();
            state.claims.remove(identity);
            state.templates.remove(identity);
            state.held.remove(identity);
            state.received.remove(identity);
            state.direct.remove(identity);
            state.terminal.remove(identity);
            state.reloaded.remove(identity);
            state.accounted.remove(identity);
            state.losing.remove(identity);
            state.consumers.remove(identity);
            state
                .consumer_guards
                .retain(|consumer, _| &consumer.physical != identity);
            state
                .subscriber_consumers
                .retain(|_, consumer| &consumer.physical != identity);
            state.waiters.remove(identity);
        }
        self.purposes.lock().unwrap().finish(identity);
        self.purpose_quiesced.notify_waiters();
    }

    /// Prior-runner claims remain debt until their recorder commits or loss is
    /// durable; an account alone cannot release that gate ahead of its write.
    pub(super) fn protected_check_claims(&self, executor_id: &str) -> HashSet<RequestIdentity> {
        self.check_claims_for_machine(executor_id)
            .into_iter()
            .filter(|(key, _)| {
                self.adoption_owner(key).is_some()
                    || self
                        .check_adoptions
                        .lock()
                        .unwrap()
                        .direct
                        .contains_key(key)
            })
            .map(|(key, _)| key)
            .collect()
    }

    pub(super) fn account_witnessed_check_absence(
        &self,
        executor_id: &str,
        generation: u64,
        key: &RequestIdentity,
    ) {
        if !self
            .check_claim(key)
            .is_some_and(|claim| claim.executor_id == executor_id)
        {
            return;
        }
        let received = self.check_adoptions.lock().unwrap().received.contains(key);
        if received {
            self.retry_check_settlement(key);
        } else {
            self.authorize_check_release(key);
            self.settle_check_claim(key, "lost", format!(
                "executor {executor_id}'s ordered report at connection generation {generation} omits request {} attempt {} after reporting its grant; no result was received",
                key.0, key.1
            ), true);
        }
    }

    pub(super) fn account_check_claims(
        &self,
        executor_id: &str,
        generation: u64,
        first_of_connection: bool,
        listed: &HashSet<RequestIdentity>,
        completed: &HashSet<RequestIdentity>,
    ) {
        for (key, claim) in self.check_claims_for_machine(executor_id) {
            let direct = {
                let state = self.check_adoptions.lock().unwrap();
                state
                    .direct
                    .get(&key)
                    .copied()
                    .flatten()
                    .map(|granted_generation| (granted_generation, state.received.contains(&key)))
            };
            if let Some((granted_generation, received)) = direct {
                if received {
                    self.retry_check_settlement(&key);
                } else if first_of_connection
                    && generation > granted_generation
                    && !listed.contains(&key)
                {
                    self.authorize_check_release(&key);
                    self.settle_check_claim(&key, "lost", format!(
                        "{}'s first report at newer connection generation {generation} omits direct request {} attempt {} granted at generation {granted_generation}, and it resent no result",
                        claim.machine, key.0, key.1
                    ), true);
                }
                continue;
            }
            let received = {
                let state = self.check_adoptions.lock().unwrap();
                if !state.reloaded.contains(&key) || state.accounted.contains(&key) {
                    continue;
                }
                state.received.contains(&key)
            };
            if self.adoption_owner(&key).is_none() {
                self.settle_check_claim(
                    &key,
                    "cancelled",
                    format!(
                        "cancelled by restart: no adopter for {} lanes yet",
                        claim.consumer
                    ),
                    true,
                );
                continue;
            }
            if received || (listed.contains(&key) && !completed.contains(&key)) {
                let purposes = self
                    .check_adoptions
                    .lock()
                    .unwrap()
                    .consumers
                    .get(&key)
                    .cloned()
                    .unwrap_or_default();
                let mut registry = self.purposes.lock().unwrap();
                for waiter in purposes.iter().filter(|w| w.is_cadence_adopter()) {
                    let purpose = cairn_fleet::purpose::PurposeKey::from_persisted(
                        waiter.consumer_ref.clone(),
                    );
                    let _ = registry.readopt(&purpose, &key);
                }
                drop(registry);
                self.check_adoptions
                    .lock()
                    .unwrap()
                    .accounted
                    .insert(key.clone());
                self.settle_check_claim(&key, "joined", format!("adopted on {} from the previous runner at connection generation {generation}", claim.machine), false);
                log::info!(
                    "adopted remote check request {} attempt {} on {} generation {generation}",
                    key.0,
                    key.1,
                    claim.machine
                );
            } else {
                self.authorize_check_release(&key);
                self.settle_check_claim(&key, "lost", format!("{}'s first report since this runner started (generation {generation}) does not list request {} attempt {} and it resent no result", claim.machine, key.0, key.1), true);
            }
        }
    }

    pub(super) fn check_claims_for_machine(
        &self,
        executor_id: &str,
    ) -> Vec<(RequestIdentity, store::Claim)> {
        self.check_adoptions
            .lock()
            .unwrap()
            .claims
            .iter()
            .filter(|(_, claim)| claim.executor_id == executor_id)
            .map(|(key, claim)| (key.clone(), claim.clone()))
            .collect()
    }

    pub(super) fn check_machine_lost(&self, executor_id: &str, evidence: &str) {
        for (key, claim) in self.check_claims_for_machine(executor_id) {
            self.authorize_check_release(&key);
            self.settle_check_claim(
                &key,
                "lost",
                format!(
                    "{} was removed at {}: {evidence}",
                    claim.machine,
                    cairn_fleet::purpose::stamp(unix_time_ms())
                ),
                true,
            );
        }
    }

    pub(super) fn check_shutdown(&self, key: &RequestIdentity, stopped_at: u64) -> bool {
        if self.owns_operator_act(key) {
            return true;
        }
        let Some(claim) = self.check_claim(key) else {
            return false;
        };
        if self.adoption_owner(key).is_some() {
            let db = self.check_adoptions.lock().unwrap().db.clone();
            if let Some(db) = db {
                let key = key.clone();
                let runtime = self
                    .host_runtime
                    .clone()
                    .or_else(|| tokio::runtime::Handle::try_current().ok());
                cairn_common::task::spawn_onto(
                    runtime.as_ref(),
                    async move {
                        if let Err(error) = store::transition(
                            &db,
                            &key.0,
                            &key.1,
                            "awaiting_adoption",
                            None,
                            None,
                            Some(stopped_at as i64),
                        )
                        .await
                        {
                            log::warn!(
                                "check_lane_adoptions shutdown write failed for request {}: {error}; its running claim remains adoptable",
                                key.0
                            );
                        }
                    },
                    || {
                        log::warn!(
                            "check shutdown write could not start; its running claim remains adoptable"
                        )
                    },
                );
            }
            true
        } else {
            self.settle_check_claim(
                key,
                "cancelled",
                format!(
                    "cancelled by restart: no adopter for {} lanes yet",
                    claim.consumer
                ),
                true,
            );
            false
        }
    }
}

pub(super) async fn preload(state: &Arc<Mutex<CheckAdoptions>>, db: &Arc<LocalDb>) {
    let loaded = async {
        let claims = store::open(db).await?;
        let mut loaded = Vec::new();
        for claim in claims {
            let consumers = store::waiters(db, &claim.request_id, &claim.attempt_id).await?;
            loaded.push((claim, consumers));
        }
        Ok::<_, cairn_core_base::storage::DbError>(loaded)
    }
    .await;
    match loaded {
        Ok(loaded) => {
            let mut state = state.lock().unwrap();
            for (claim, consumers) in loaded {
                let key = (claim.request_id.clone(), claim.attempt_id.clone());
                state.reloaded.insert(key.clone());
                state.consumers.insert(key.clone(), consumers);
                state.claims.insert(key, claim);
            }
        }
        Err(error) => log::error!(
            "check_lane_adoptions boot preload failed: {error}; post-boot accounts use the existing Cancel path"
        ),
    }
}

/// A grant is authoritative even if the asynchronous purpose journal had not
/// flushed before the previous runner stopped.
pub(super) fn purpose_rows(state: &Arc<Mutex<CheckAdoptions>>) -> Vec<purpose::PurposeDebtRow> {
    let state = state.lock().unwrap();
    state
        .claims
        .iter()
        .filter(|(_, claim)| can_adopt_claim(claim))
        .flat_map(|(key, claim)| {
            state
                .consumers
                .get(key)
                .into_iter()
                .flatten()
                .filter_map(move |waiter| {
                    let purpose_key =
                        if waiter.is_request_adopter() && waiter.consumer_ref.starts_with("mq:") {
                            purpose::merge_queue_lane_purpose(&waiter.consumer_ref)
                        } else if waiter.is_cadence_adopter() {
                            cairn_fleet::purpose::PurposeKey::from_persisted(
                                waiter.consumer_ref.clone(),
                            )
                        } else {
                            return None;
                        };
                    Some(purpose::PurposeDebtRow {
                        key: purpose_key,
                        request: key.clone(),
                        state: purpose::DebtRowState::Live,
                        phase: purpose::ItemPhase::Dispatched,
                        placement: purpose::DebtPlacement {
                            executor_id: claim.executor_id.clone(),
                            generation: 0,
                            dispatched_at_unix_ms: claim.granted_at_ms as u64,
                            awaiting_post_boot_account: true,
                        },
                        cause: None,
                        confirmation: None,
                        retired_at_unix_ms: None,
                    })
                })
        })
        .collect()
}

fn same_waiter(left: &store::Waiter, right: &store::Waiter) -> bool {
    left.request_id == right.request_id
        && left.attempt_id == right.attempt_id
        && left.check_name == right.check_name
        && left.consumer == right.consumer
        && left.consumer_ref == right.consumer_ref
}

fn can_adopt_claim(claim: &store::Claim) -> bool {
    !claim.check_names.is_empty()
        && claim.recording_plans.len() == claim.check_names.len()
        && claim.recording_plans.iter().all(|plan| !plan.is_null())
        && !claim
            .evidence
            .as_deref()
            .is_some_and(|evidence| evidence.starts_with("not adoptable:"))
        && serde_json::to_vec(&claim.recording_plans).is_ok_and(|plans| plans.len() <= 256 * 1024)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn claim(consumer: &str, state: &str) -> store::Claim {
        store::Claim {
            executor_protocol_version: None,
            request_id: "remote-request".into(),
            attempt_id: "remote-attempt".into(),
            project_id: "project".into(),
            check_names: vec!["rust-tests".into()],
            platform: "linux".into(),
            commit_sha: "original-commit".into(),
            input_hashes: vec!["original-input".into()],
            recording_plans: vec![serde_json::json!({"fixture": true})],
            consumer: consumer.into(),
            consumer_ref: cairn_fleet::purpose::PurposeKey::main_cadence(
                "project",
                "rust-tests",
                "linux",
            )
            .to_string(),
            executor_id: "remote-check".into(),
            machine: "remote-check".into(),
            granted_at_ms: 10,
            state: state.into(),
            stopped_at_ms: (state == "awaiting_adoption").then_some(20),
            evidence: None,
            observation_id: None,
            updated_ms: 10,
        }
    }

    #[tokio::test]
    async fn restart_adoptions_load_without_pruning_terminal_claims() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("fleet-preload-no-prune").await);
        let live = claim("main_cadence", "running");
        let mut old = claim("main_cadence", "cancelled");
        old.attempt_id = "old-terminal-attempt".into();
        store::insert_grant(&db, &live, &[]).await.unwrap();
        store::insert_grant(&db, &old, &[]).await.unwrap();

        let fleet = Fleet::default();
        let writes = db.write_transaction_count();
        fleet.attach_purpose_debt_journal(db.clone());
        fleet.await_restart_adoptions_loaded().await;

        assert!(fleet.is_check_adoption_reloaded(&identity(&live)));
        assert_eq!(db.write_transaction_count(), writes);
        assert!(store::lookup(&db, &old.request_id, &old.attempt_id)
            .await
            .unwrap()
            .is_some());
    }

    fn identity(claim: &store::Claim) -> RequestIdentity {
        (claim.request_id.clone(), claim.attempt_id.clone())
    }

    async fn fixture(
        claim: store::Claim,
    ) -> (
        Fleet,
        Arc<LocalDb>,
        mpsc::UnboundedReceiver<ExecutorMessage>,
    ) {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("fleet-check-adoption").await);
        let consumers: Vec<_> = claim
            .check_names
            .iter()
            .enumerate()
            .map(|(item_index, check_name)| store::Waiter {
                request_id: claim.request_id.clone(),
                attempt_id: claim.attempt_id.clone(),
                check_name: check_name.clone(),
                item_index,
                consumer: claim.consumer.clone(),
                consumer_ref: claim.consumer_ref.clone(),
                state: "running".into(),
                observation_id: None,
                evidence: None,
                updated_ms: 10,
            })
            .collect();
        store::insert_grant(&db, &claim, &consumers).await.unwrap();
        let fleet = Fleet::default();
        fleet.check_adoptions.lock().unwrap().db = Some(db.clone());
        preload(&fleet.check_adoptions, &db).await;
        fleet
            .purposes
            .lock()
            .unwrap()
            .reload(purpose_rows(&fleet.check_adoptions), 30);
        let remote = fleet.attach_unreported_machine_for_test(&claim.executor_id);
        (fleet, db, remote)
    }

    fn outcome(claim: &store::Claim) -> CellOutcome {
        CellOutcome::Cancelled {
            request_id: claim.request_id.clone(),
            attempt_id: claim.attempt_id.clone(),
        }
    }

    fn send_result(fleet: &Fleet, claim: &store::Claim) {
        fleet.handle_executor_message(
            &claim.executor_id,
            fleet.link_generation(&claim.executor_id).unwrap(),
            ExecutorMessage::Result {
                request_id: claim.request_id.clone(),
                attempt_id: claim.attempt_id.clone(),
                outcome: outcome(claim),
            },
        );
    }

    fn account(fleet: &Fleet, claim: &store::Claim, listed: bool) {
        let mut snapshot = FleetSnapshot::default();
        if listed {
            snapshot
                .granted_attempts
                .push(cairn_common::executor_protocol::GrantedAttempt {
                    request_id: claim.request_id.clone(),
                    attempt_id: claim.attempt_id.clone(),
                });
        }
        fleet.settle_purpose_debts_from_account(
            &claim.executor_id,
            fleet.link_generation(&claim.executor_id).unwrap(),
            true,
            &snapshot,
        );
    }

    fn take_frames(remote: &mut mpsc::UnboundedReceiver<ExecutorMessage>) -> Vec<ExecutorMessage> {
        let mut frames = Vec::new();
        while let Ok(frame) = remote.try_recv() {
            frames.push(frame);
        }
        frames
    }

    async fn record_and_deliver(fleet: &Fleet, db: &LocalDb, claim: &store::Claim) {
        let key = identity(claim);
        fleet
            .record_check_claim_observation(&key, "rust-tests", "observation")
            .await
            .unwrap();
        let waiter = store::waiters(db, &key.0, &key.1).await.unwrap().remove(0);
        assert_eq!(waiter.state, "recorded");
        fleet
            .deliver_check_waiter(&waiter, "observation")
            .await
            .unwrap();
    }

    /// An adopted result arrives on whatever link the machine holds now,
    /// which after an update speaks a newer protocol than the grant's. The
    /// result records the grant's version, which only the grant kept.
    #[tokio::test]
    async fn an_adopted_result_records_the_protocol_its_grant_was_placed_at() {
        let mut claim = claim("main_cadence", "running");
        claim.executor_protocol_version = Some(185);
        let (fleet, db, _remote) = fixture(claim.clone()).await;
        let stored = store::open(&db).await.unwrap();
        assert_eq!(stored[0].executor_protocol_version, Some(185));

        let key = identity(&claim);
        fleet.hold_check_adoption(UnboundResult {
            executor_id: claim.executor_id.clone(),
            machine: claim.machine.clone(),
            request_id: key.0.clone(),
            attempt_id: key.1.clone(),
            outcome: CellOutcome::Completed {
                request_id: key.0.clone(),
                attempt_id: key.1.clone(),
                exit_code: Some(0),
                output: "ran".into(),
                timed_out: false,
                metadata: fleet.execution_meta_for_test(),
                mutation_delta: None,
                sandbox_denials: Vec::new(),
                tracked_modifications: None,
                node_scratch: None,
            },
        });
        let state = fleet.check_adoptions.lock().unwrap();
        let Some(UnboundResult {
            outcome: CellOutcome::Completed { metadata, .. },
            ..
        }) = state.held.get(&key)
        else {
            panic!("the adopted result is held");
        };
        assert_eq!(
            metadata.executor_connection_generation,
            fleet.link_generation(&claim.executor_id).unwrap()
        );
        assert_eq!(metadata.executor_protocol_version, Some(185));
    }

    #[tokio::test]
    async fn remote_check_adoption_running_and_abrupt_claims_readopt_without_cancel() {
        for state in ["running", "awaiting_adoption"] {
            let claim = claim("main_cadence", state);
            let (fleet, db, mut remote) = fixture(claim.clone()).await;
            let key = identity(&claim);
            account(&fleet, &claim, true);
            assert!(fleet.purposes.lock().unwrap().is_live_holder(
                &cairn_fleet::purpose::PurposeKey::from_persisted(claim.consumer_ref.clone()),
                &key
            ));
            assert!(!take_frames(&mut remote)
                .iter()
                .any(|f| matches!(f, ExecutorMessage::Cancel { .. })));
            let mut binding = Box::pin(fleet.bind_adopted(key.clone(), &claim.executor_id));
            tokio::select! { biased; _ = &mut binding => panic!("the request is still running"), _ = std::future::ready(()) => {} }
            send_result(&fleet, &claim);
            assert_eq!(binding.await.outcome, outcome(&claim));
            assert!(!take_frames(&mut remote)
                .iter()
                .any(|f| matches!(f, ExecutorMessage::ResultAck { .. })));
            record_and_deliver(&fleet, &db, &claim).await;
            assert_eq!(
                store::lookup(&db, &key.0, &key.1)
                    .await
                    .unwrap()
                    .unwrap()
                    .state,
                "recorded"
            );
            assert_eq!(
                take_frames(&mut remote)
                    .iter()
                    .filter(|f| matches!(f, ExecutorMessage::ResultAck { .. }))
                    .count(),
                1
            );
        }
    }

    /// A requested lane left running across a runner restart keeps printing
    /// under the callback context the previous runner process issued. This
    /// runner takes that output rather than refusing it, since a refusal is
    /// what ends the command on the executor, and the lane's own exit then
    /// reaches the request through its adoption.
    #[tokio::test]
    async fn a_requested_lane_printing_under_the_previous_runners_context_records_its_verdict() {
        use cairn_common::executor_protocol::{RunnerCallback, RunnerCallbackResult};
        let temp = tempfile::tempdir().unwrap();
        let orch = super::super::tests::test_orchestrator(temp.path()).await;
        let claim = claim("requested", "running");
        let (fleet, db, mut remote) = fixture(claim.clone()).await;
        let key = identity(&claim);
        assert_eq!(
            fleet.adoption_owner(&key),
            Some(AdoptionOwner::CheckRequest)
        );
        account(&fleet, &claim, true);

        assert_eq!(
            fleet
                .handle_runner_callback(
                    &orch,
                    RunnerCallback::ProcessEvent {
                        runner_context_id: "issued-by-the-previous-runner".into(),
                        stream_id: "rust-tests".into(),
                        payload: "test result: ok. 412 passed".into(),
                        frame: None,
                    },
                )
                .await,
            RunnerCallbackResult::Completed,
            "output under a context this runner never issued is taken, not refused"
        );

        let mut binding = Box::pin(fleet.bind_adopted(key.clone(), &claim.executor_id));
        tokio::select! { biased; _ = &mut binding => panic!("the lane is still running"), _ = std::future::ready(()) => {} }
        let verdict = CellOutcome::Completed {
            request_id: key.0.clone(),
            attempt_id: key.1.clone(),
            exit_code: Some(0),
            output: "test result: ok. 412 passed".into(),
            timed_out: false,
            metadata: fleet.execution_meta_for_test(),
            mutation_delta: None,
            sandbox_denials: Vec::new(),
            tracked_modifications: None,
            node_scratch: None,
        };
        fleet.handle_executor_message(
            &claim.executor_id,
            fleet.link_generation(&claim.executor_id).unwrap(),
            ExecutorMessage::Result {
                request_id: key.0.clone(),
                attempt_id: key.1.clone(),
                outcome: verdict,
            },
        );
        let CellOutcome::Completed { exit_code, .. } = binding.await.outcome else {
            panic!("the adopted lane reports its own exit");
        };
        assert_eq!(exit_code, Some(0));
        assert!(!take_frames(&mut remote)
            .iter()
            .any(|f| matches!(f, ExecutorMessage::Cancel { .. })));

        record_and_deliver(&fleet, &db, &claim).await;
        assert_eq!(
            store::lookup(&db, &key.0, &key.1)
                .await
                .unwrap()
                .unwrap()
                .state,
            "recorded"
        );
    }

    #[tokio::test]
    async fn remote_check_adoption_result_precedes_account_or_binding_without_loss_or_ack() {
        for bind_first in [false, true] {
            let claim = claim("main_cadence", "running");
            let (fleet, db, mut remote) = fixture(claim.clone()).await;
            let key = identity(&claim);
            let mut binding = Box::pin(fleet.bind_adopted(key.clone(), &claim.executor_id));
            if bind_first {
                tokio::select! { biased; _ = &mut binding => panic!("no result yet"), _ = std::future::ready(()) => {} }
            }
            send_result(&fleet, &claim);
            account(&fleet, &claim, false);
            assert_eq!(binding.await.outcome, outcome(&claim));
            assert!(!take_frames(&mut remote).iter().any(|f| matches!(
                f,
                ExecutorMessage::Cancel { .. } | ExecutorMessage::ResultAck { .. }
            )));
            fleet
                .record_check_claim_observation(&key, "rust-tests", "observation")
                .await
                .unwrap();
            assert!(!take_frames(&mut remote)
                .iter()
                .any(|f| matches!(f, ExecutorMessage::ResultAck { .. })));
            let waiter = store::waiters(&db, &key.0, &key.1).await.unwrap().remove(0);
            fleet
                .deliver_check_waiter(&waiter, "observation")
                .await
                .unwrap();
            assert!(take_frames(&mut remote)
                .iter()
                .any(|f| matches!(f, ExecutorMessage::ResultAck { .. })));
        }
    }

    #[tokio::test]
    async fn remote_check_adoption_unknown_commits_loss_before_releasing_waiter() {
        let claim = claim("main_cadence", "running");
        let (fleet, db, mut remote) = fixture(claim.clone()).await;
        let key = identity(&claim);
        let mut binding = Box::pin(fleet.bind_adopted(key.clone(), &claim.executor_id));
        tokio::select! { biased; _ = &mut binding => panic!("no evidence yet"), _ = std::future::ready(()) => {} }
        account(&fleet, &claim, false);
        assert!(fleet.check_claim(&key).is_some());
        assert!(matches!(
            binding.await.outcome,
            CellOutcome::Unavailable { .. }
        ));
        let row = store::lookup(&db, &key.0, &key.1).await.unwrap().unwrap();
        assert_eq!(row.state, "lost");
        row.evidence.unwrap();
        assert!(fleet.purpose_debts().is_empty());
        assert!(take_frames(&mut remote)
            .iter()
            .any(|f| matches!(f, ExecutorMessage::Cancel { .. })));
    }

    #[tokio::test]
    async fn remote_check_adoption_failure_without_machine_evidence_preserves_debt() {
        let claim = claim("main_cadence", "running");
        let (fleet, db, _remote) = fixture(claim.clone()).await;
        let key = identity(&claim);
        fleet.lock_connections().remove(&claim.executor_id);
        store::settle_failure(
            &db,
            &key.0,
            &key.1,
            "lost",
            "reconstruction failed while offline",
        )
        .await
        .unwrap();
        fleet.cancel_adopted(&key.0, &key.1, &claim.executor_id);
        assert_eq!(
            fleet.purpose_debts().len(),
            1,
            "a lost adoption is not a confirmed process death"
        );
        fleet.settle_purpose_debts_from_account(
            &claim.executor_id,
            1,
            true,
            &FleetSnapshot::default(),
        );
        assert!(
            fleet.purpose_debts().is_empty(),
            "the machine's omitted account is evidence"
        );
    }

    #[tokio::test]
    async fn remote_check_adoption_retained_guard_keeps_delivered_ack_until_durable_failure() {
        let claim = claim("main_cadence", "running");
        let (fleet, db, mut remote) = fixture(claim.clone()).await;
        let key = identity(&claim);
        let guard = fleet.defer_result_ack(&key.0);
        send_result(&fleet, &claim);
        let _ = fleet.bind_adopted(key.clone(), &claim.executor_id).await;
        guard.retain();
        assert!(!take_frames(&mut remote)
            .iter()
            .any(|f| matches!(f, ExecutorMessage::ResultAck { .. })));
        store::settle_failure(&db, &key.0, &key.1, "lost", "recorder failed")
            .await
            .unwrap();
        fleet.cancel_adopted(&key.0, &key.1, &claim.executor_id);
        assert!(take_frames(&mut remote)
            .iter()
            .any(|f| matches!(f, ExecutorMessage::ResultAck { .. })));
        assert!(
            fleet.purpose_debts().is_empty(),
            "the received result proves work ended"
        );
    }

    #[tokio::test]
    async fn remote_check_adoption_late_cadence_join_preserves_entire_manual_batch() {
        let mut physical = claim("requested", "running");
        physical.check_names = vec!["a".into(), "b".into(), "c".into()];
        physical.input_hashes = vec!["ha".into(), "hb".into(), "hc".into()];
        physical.recording_plans = vec![serde_json::json!({"fixture": true}); 3];
        let (fleet, db, mut remote) = fixture(physical.clone()).await;
        let key = identity(&physical);
        // A check request owns its lane across a restart on its own.
        assert_eq!(
            fleet.adoption_owner(&key),
            Some(AdoptionOwner::CheckRequest)
        );
        let source = claim("main_cadence", "running");
        let gate = fleet.check_adoptions.lock().unwrap().mutation.clone();
        {
            let _mutation = gate.lock().await;
            fleet
                .register_check_join_locked(&key, "a", &source)
                .await
                .unwrap();
        }
        assert_eq!(fleet.adoption_owner(&key), Some(AdoptionOwner::MainCadence));
        send_result(&fleet, &physical);
        let first = fleet.bind_adopted(key.clone(), &physical.executor_id).await;
        let second = fleet.bind_adopted(key.clone(), &physical.executor_id).await;
        assert_eq!(
            first.outcome, second.outcome,
            "all item recorders share one raw result"
        );
        for name in ["a", "b", "c"] {
            fleet
                .record_check_claim_observation(&key, name, &format!("observation-{name}"))
                .await
                .unwrap();
        }
        assert!(!take_frames(&mut remote)
            .iter()
            .any(|f| matches!(f, ExecutorMessage::ResultAck { .. })));
        let consumers = store::waiters(&db, &key.0, &key.1).await.unwrap();
        assert_eq!(
            consumers
                .iter()
                .filter(|w| w.consumer == "requested" && w.state == "recorded")
                .count(),
            3,
            "a reloaded request's waiter is recorded for its driver to deliver"
        );
        let cadence = consumers
            .iter()
            .find(|w| w.consumer == "main_cadence")
            .unwrap();
        fleet
            .deliver_check_waiter(cadence, "observation-a")
            .await
            .unwrap();
        for waiter in consumers.iter().filter(|w| w.consumer == "requested") {
            fleet
                .deliver_check_waiter(waiter, &format!("observation-{}", waiter.check_name))
                .await
                .unwrap();
        }
        assert_eq!(
            store::lookup(&db, &key.0, &key.1)
                .await
                .unwrap()
                .unwrap()
                .state,
            "recorded"
        );
        assert_eq!(
            take_frames(&mut remote)
                .iter()
                .filter(|f| matches!(f, ExecutorMessage::ResultAck { .. }))
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn remote_check_adoption_shutdown_guard_preserves_only_adoptable_remote_work() {
        // A merge-queue lane survives an orderly stop like a cadence lane:
        // its request's driver adopts it after the restart.
        for consumer in ["main_cadence", "turn_end", "merge_queue"] {
            let preserved = consumer != "turn_end";
            let claim = claim(consumer, "running");
            let (fleet, _db, mut remote) = fixture(claim.clone()).await;
            let key = identity(&claim);
            let generation = fleet.link_generation(&claim.executor_id).unwrap();
            let mut request = fleet.cell_request_for_test(&claim.request_id);
            request.attempt_id = claim.attempt_id.clone();
            request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
            let (entry_id, _receiver) = fleet
                .queue
                .enqueue(
                    queue::NewEntry {
                        request,
                        admission_kind: CellAdmissionKind::Command,
                        interactive: false,
                        execution_residency: None,
                        hosted_work: None,
                        seat: cairn_fleet::seat::Seat::Ordinary,
                    },
                    unix_time_ms(),
                )
                .unwrap();
            assert!(fleet.queue.offer(
                &entry_id,
                &claim.executor_id,
                &claim.machine,
                generation,
                unix_time_ms()
            ));
            assert_eq!(
                fleet
                    .queue
                    .claim(&entry_id, &claim.executor_id, generation, unix_time_ms()),
                queue::ClaimVerdict::Granted
            );
            fleet.runner_stop.begin(50);
            drop(EntryDropGuard {
                runtime: &fleet.runtime,
                host: &fleet,
                request_id: key.0.clone(),
                attempt_id: key.1.clone(),
                entry_id,
                granted_to: Some(claim.executor_id.clone()),
                cause: Some(WithdrawalCause::RunnerStopped(50)),
                armed: true,
            });
            assert_eq!(
                take_frames(&mut remote)
                    .iter()
                    .any(|f| matches!(f, ExecutorMessage::Cancel { .. })),
                !preserved,
                "{consumer}"
            );
            assert_eq!(
                fleet.left_running_attempt(&key).is_some(),
                preserved,
                "{consumer}"
            );
        }
    }

    #[tokio::test]
    async fn remote_check_adoption_superseded_waiter_does_not_withdraw_new_physical_grant() {
        let old = claim("requested", "running");
        let (fleet, db, _remote) = fixture(old.clone()).await;
        let old_key = identity(&old);
        let source = claim("main_cadence", "running");
        {
            let gate = fleet.check_adoptions.lock().unwrap().mutation.clone();
            let _mutation = gate.lock().await;
            fleet
                .register_check_join_locked(&old_key, "rust-tests", &source)
                .await
                .unwrap();
        }
        let mut newer = source.clone();
        newer.request_id = "new-request".into();
        newer.attempt_id = "new-attempt".into();
        let newest_waiter = store::Waiter {
            request_id: newer.request_id.clone(),
            attempt_id: newer.attempt_id.clone(),
            check_name: "rust-tests".into(),
            item_index: 0,
            consumer: "main_cadence".into(),
            consumer_ref: newer.consumer_ref.clone(),
            state: "running".into(),
            observation_id: None,
            evidence: None,
            updated_ms: 20,
        };
        store::insert_grant(&db, &newer, &[newest_waiter])
            .await
            .unwrap();
        preload(&fleet.check_adoptions, &db).await;
        fleet.withdraw_check_purpose(
            &cairn_fleet::purpose::PurposeKey::from_persisted(source.consumer_ref),
            &old_key,
        );
        // The withdrawn cadence waiter no longer owns the old grant; the
        // check request still waiting on it does.
        tokio::time::timeout(Duration::from_secs(10), async {
            while fleet.adoption_owner(&old_key) != Some(AdoptionOwner::CheckRequest) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            fleet.adoption_owner(&identity(&newer)),
            Some(AdoptionOwner::MainCadence)
        );
        let waiters = store::waiters(&db, &old_key.0, &old_key.1).await.unwrap();
        assert!(waiters
            .iter()
            .any(|w| w.consumer == "main_cadence" && w.state == "cancelled"));
        assert!(waiters
            .iter()
            .any(|w| w.consumer == "requested" && w.state == "running"));
    }

    #[tokio::test]
    async fn remote_check_live_alias_delivery_does_not_ack_another_consumers_projection() {
        let mut physical = claim("requested", "running");
        physical.consumer_ref = "caller-a".into();
        let (fleet, db, mut remote) = fixture(physical.clone()).await;
        let key = identity(&physical);
        let mut sibling = physical.clone();
        sibling.consumer_ref = "caller-b".into();
        {
            let gate = fleet.check_adoptions.lock().unwrap().mutation.clone();
            let _mutation = gate.lock().await;
            fleet
                .register_check_join_locked(&key, "rust-tests", &sibling)
                .await
                .unwrap();
        }
        fleet.check_adoptions.lock().unwrap().reloaded.remove(&key);
        fleet.hold_check_adoption(UnboundResult {
            executor_id: physical.executor_id.clone(),
            machine: physical.machine.clone(),
            request_id: key.0.clone(),
            attempt_id: key.1.clone(),
            outcome: outcome(&physical),
        });
        let _ = fleet.bind_adopted(key.clone(), &physical.executor_id).await;
        fleet
            .record_check_claim_observation(&key, "rust-tests", "observation")
            .await
            .unwrap();
        fleet
            .deliver_check_consumer(&key, "rust-tests", "requested", "caller-a", "observation")
            .await
            .unwrap();
        assert!(!take_frames(&mut remote)
            .iter()
            .any(|frame| matches!(frame, ExecutorMessage::ResultAck { .. })));
        let consumers = store::waiters(&db, &key.0, &key.1).await.unwrap();
        assert_eq!(
            consumers
                .iter()
                .find(|waiter| waiter.consumer_ref == "caller-b")
                .unwrap()
                .state,
            "recorded"
        );
        fleet
            .deliver_check_consumer(&key, "rust-tests", "requested", "caller-b", "observation")
            .await
            .unwrap();
        assert_eq!(
            take_frames(&mut remote)
                .iter()
                .filter(|frame| matches!(frame, ExecutorMessage::ResultAck { .. }))
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn live_consumer_guard_withdraws_before_result_and_after_recording_without_pinning_siblings(
    ) {
        for before_result in [true, false] {
            let mut physical = claim("requested", "running");
            physical.consumer_ref = "caller-a".into();
            let (fleet, db, mut remote) = fixture(physical.clone()).await;
            let key = identity(&physical);
            let mut sibling = physical.clone();
            sibling.consumer_ref = "caller-b".into();
            {
                let gate = fleet.check_adoptions.lock().unwrap().mutation.clone();
                let _mutation = gate.lock().await;
                fleet
                    .register_check_join_locked(&key, "rust-tests", &sibling)
                    .await
                    .unwrap();
            }
            fleet.check_adoptions.lock().unwrap().reloaded.remove(&key);
            let a = ("subscriber-a".into(), "attempt-a".into());
            let b = ("subscriber-b".into(), "attempt-b".into());
            fleet.track_check_consumer(a.clone(), key.clone(), "rust-tests", &physical);
            fleet.track_check_consumer(b.clone(), key.clone(), "rust-tests", &sibling);
            let (a_tx, a_rx) = oneshot::channel();
            let (b_tx, b_rx) = oneshot::channel();
            let coalescing = CoalescingKey::new(
                CheckResultIdentity {
                    project_id: physical.project_id.clone(),
                    check_name: "rust-tests".into(),
                    input_hash: "original-input".into(),
                },
                key.clone(),
            );
            fleet.in_flight.lock().unwrap().open(
                coalescing.clone(),
                PlacementDemand::default(),
                HashMap::from([
                    (
                        a.clone(),
                        CoalescedSubscriber {
                            waiter: a_tx,
                            priority: CellPriority::ReviewCheck,
                            requesting_job_id: None,
                            seat: cairn_fleet::seat::Seat::Ordinary,
                        },
                    ),
                    (
                        b.clone(),
                        CoalescedSubscriber {
                            waiter: b_tx,
                            priority: CellPriority::ReviewCheck,
                            requesting_job_id: None,
                            seat: cairn_fleet::seat::Seat::Ordinary,
                        },
                    ),
                ]),
            );
            fleet
                .deferred_acks
                .lock()
                .unwrap()
                .entry(key.0.clone())
                .or_default();
            fleet.acknowledge_settled_result(&physical.executor_id, &key);
            if before_result {
                fleet.detach_coalesced_subscriber(&b, None);
                tokio::time::timeout(Duration::from_secs(10), async {
                    loop {
                        let consumers = store::waiters(&db, &key.0, &key.1).await.unwrap();
                        if consumers.iter().any(|waiter| {
                            waiter.consumer_ref == "caller-b" && waiter.state == "cancelled"
                        }) {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
            }
            fleet.complete_coalesced_for_leader(&coalescing, outcome(&physical));
            let a_delivery = a_rx.await.unwrap().unwrap();
            let b_delivery = if before_result {
                None
            } else {
                Some(b_rx.await.unwrap().unwrap())
            };
            let a_guard = a_delivery.publication.consumer_guard().unwrap();
            fleet
                .record_check_claim_observation(&key, "rust-tests", "observation")
                .await
                .unwrap();
            a_guard.deliver("observation").await.unwrap();
            if !before_result {
                assert!(!take_frames(&mut remote)
                    .iter()
                    .any(|frame| matches!(frame, ExecutorMessage::ResultAck { .. })));
                drop(b_delivery);
            }
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let row = store::lookup(&db, &key.0, &key.1).await.unwrap().unwrap();
                    if row.state == "recorded" {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            let consumers = store::waiters(&db, &key.0, &key.1).await.unwrap();
            let b = consumers
                .iter()
                .find(|waiter| waiter.consumer_ref == "caller-b")
                .unwrap();
            assert_eq!(
                b.state,
                if before_result {
                    "cancelled"
                } else {
                    "recorded_undelivered"
                }
            );
            if !before_result {
                assert_eq!(b.observation_id.as_deref(), Some("observation"));
            }
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if let Some(frame @ ExecutorMessage::ResultAck { .. }) = remote.recv().await {
                        break frame;
                    }
                }
            })
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    async fn duplicate_logical_consumers_share_one_delivery_lifetime() {
        let physical = claim("requested", "running");
        let (fleet, db, _remote) = fixture(physical.clone()).await;
        let key = identity(&physical);
        let a = ("a".into(), "a".into());
        let b = ("b".into(), "b".into());
        fleet.track_check_consumer(a.clone(), key.clone(), "rust-tests", &physical);
        fleet.track_check_consumer(b.clone(), key.clone(), "rust-tests", &physical);
        let a_guard = fleet.take_check_consumer_guard(&a).unwrap();
        let b_guard = fleet.take_check_consumer_guard(&b).unwrap();
        drop(a_guard);
        fleet.check_adoptions.lock().unwrap().reloaded.remove(&key);
        fleet
            .record_check_claim_observation(&key, "rust-tests", "observation")
            .await
            .unwrap();
        assert_eq!(
            store::waiters(&db, &key.0, &key.1).await.unwrap()[0].state,
            "recorded"
        );
        b_guard.deliver("observation").await.unwrap();
        assert_eq!(
            store::waiters(&db, &key.0, &key.1).await.unwrap()[0].state,
            "delivered"
        );
    }

    #[tokio::test]
    async fn direct_guard_abort_before_grant_does_not_resurrect_cancelled_consumer() {
        let source = claim("requested", "running");
        let key = identity(&source);
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("direct-check-guard").await);
        let fleet = Fleet::default();
        fleet.check_adoptions.lock().unwrap().db = Some(db.clone());
        let _remote = fleet.attach_unreported_machine_for_test(&source.executor_id);
        fleet.register_check_claim(key.clone(), source.clone());
        let guard = fleet.check_consumer_guard_for(&key, "rust-tests", &source);
        drop(guard);
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let cancelled = fleet
                    .check_adoptions
                    .lock()
                    .unwrap()
                    .consumers
                    .get(&key)
                    .is_some_and(|waiters| {
                        waiters.iter().any(|waiter| waiter.state == "cancelled")
                    });
                if cancelled {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let selected = {
            let connections = fleet.lock_connections();
            let connection = &connections[&source.executor_id];
            SelectedExecutor {
                executor_id: source.executor_id.clone(),
                device_id: connection.identity.device_id.clone(),
                generation: connection.generation,
                capacity_revision: connection.capacity_revision,
                sender: connection.sender.clone(),
                colocated: false,
                capabilities: connection.advertisement.capabilities.clone(),
                peer_protocol: connection.peer_protocol,
            }
        };
        fleet.claim_check_at_grant(&key, &selected, 40).await;
        let consumers = store::waiters(&db, &key.0, &key.1).await.unwrap();
        assert_eq!(consumers.len(), 1);
        assert_eq!(consumers[0].state, "cancelled");
        assert_eq!(fleet.adoption_owner(&key), None);
    }

    #[tokio::test]
    async fn direct_guard_drop_preserves_durable_custody_or_settles_an_abandoned_observation() {
        for durable in [false, true] {
            let source = claim(if durable { "write" } else { "requested" }, "running");
            let key = identity(&source);
            let (fleet, db, mut remote) = fixture(source.clone()).await;
            fleet.check_adoptions.lock().unwrap().reloaded.remove(&key);
            let guard = fleet.check_consumer_guard_for(&key, "rust-tests", &source);
            if durable {
                guard.transfer_to_durable_driver();
            }
            let publication =
                PublicationCoordination::for_request(key.clone()).with_consumer_guard(guard);
            fleet.hold_check_adoption(UnboundResult {
                executor_id: source.executor_id.clone(),
                machine: source.machine.clone(),
                request_id: key.0.clone(),
                attempt_id: key.1.clone(),
                outcome: outcome(&source),
            });
            let _ = fleet.bind_adopted(key.clone(), &source.executor_id).await;
            if durable {
                // Drop before any returned-result checkpoint or observation. Let any
                // withdrawal task queue behind the gate, then cross that same gate.
                let gate = fleet.check_adoptions.lock().unwrap().mutation.clone();
                let held = gate.lock().await;
                drop(publication);
                tokio::task::yield_now().await;
                drop(held);
                let barrier = gate.lock().await;
                assert_eq!(
                    store::waiters(&db, &key.0, &key.1).await.unwrap()[0].state,
                    "running"
                );
                assert_eq!(
                    store::lookup(&db, &key.0, &key.1)
                        .await
                        .unwrap()
                        .unwrap()
                        .state,
                    "running"
                );
                assert!(fleet
                    .check_adoptions
                    .lock()
                    .unwrap()
                    .held
                    .contains_key(&key));
                assert!(!take_frames(&mut remote)
                    .iter()
                    .any(|frame| matches!(frame, ExecutorMessage::ResultAck { .. })));
                drop(barrier);
                // Only the durable driver's explicit completion may release custody.
                fleet
                    .record_check_claim_observation(&key, "rust-tests", "observation")
                    .await
                    .unwrap();
                assert!(!take_frames(&mut remote)
                    .iter()
                    .any(|frame| matches!(frame, ExecutorMessage::ResultAck { .. })));
                fleet
                    .deliver_check_consumer(
                        &key,
                        "rust-tests",
                        "write",
                        &source.consumer_ref,
                        "observation",
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    take_frames(&mut remote)
                        .iter()
                        .filter(|frame| matches!(frame, ExecutorMessage::ResultAck { .. }))
                        .count(),
                    1
                );
                assert_eq!(
                    store::waiters(&db, &key.0, &key.1).await.unwrap()[0].state,
                    "delivered"
                );
            } else {
                fleet
                    .record_check_claim_observation(&key, "rust-tests", "observation")
                    .await
                    .unwrap();
                assert!(!take_frames(&mut remote)
                    .iter()
                    .any(|frame| matches!(frame, ExecutorMessage::ResultAck { .. })));
                drop(publication);
                tokio::time::timeout(Duration::from_secs(10), async {
                    loop {
                        if store::lookup(&db, &key.0, &key.1)
                            .await
                            .unwrap()
                            .unwrap()
                            .state
                            == "recorded"
                        {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
                assert_eq!(
                    store::waiters(&db, &key.0, &key.1).await.unwrap()[0].state,
                    "recorded_undelivered"
                );
            }
        }
    }

    #[tokio::test]
    async fn withdrawal_retry_finishes_physical_after_terminal_waiter_commit() {
        let source = claim("main_cadence", "running");
        let key = identity(&source);
        let (fleet, db, _remote) = fixture(source.clone()).await;
        fleet
            .record_check_claim_observation(&key, "rust-tests", "observation")
            .await
            .unwrap();
        db.execute_script("CREATE TRIGGER reject_physical_record BEFORE UPDATE OF state ON check_lane_adoptions WHEN NEW.state='recorded' BEGIN SELECT RAISE(ABORT,'reject physical record'); END;").await.unwrap();
        assert!(fleet
            .withdraw_check_consumer(
                &key,
                "rust-tests",
                "main_cadence",
                &source.consumer_ref,
                "caller ended"
            )
            .await
            .is_err());
        assert_eq!(
            store::waiters(&db, &key.0, &key.1).await.unwrap()[0].state,
            "recorded_undelivered"
        );
        db.execute_script("DROP TRIGGER reject_physical_record;")
            .await
            .unwrap();
        fleet
            .withdraw_check_consumer(
                &key,
                "rust-tests",
                "main_cadence",
                &source.consumer_ref,
                "caller ended",
            )
            .await
            .unwrap();
        assert_eq!(
            store::lookup(&db, &key.0, &key.1)
                .await
                .unwrap()
                .unwrap()
                .state,
            "recorded"
        );
    }

    #[tokio::test]
    async fn stale_withdrawal_waiting_on_gate_does_not_cancel_new_logical_lifetime() {
        let source = claim("main_cadence", "running");
        let key = identity(&source);
        let (fleet, db, _remote) = fixture(source.clone()).await;
        fleet.check_adoptions.lock().unwrap().reloaded.remove(&key);
        let old = fleet.check_consumer_guard_for(&key, "rust-tests", &source);
        let gate = fleet.check_adoptions.lock().unwrap().mutation.clone();
        let lock = gate.lock().await;
        drop(old);
        tokio::task::yield_now().await;
        let newer = fleet.check_consumer_guard_for(&key, "rust-tests", &source);
        drop(lock);
        {
            let _completed_cleanup = gate.lock().await;
        }
        assert_eq!(
            store::waiters(&db, &key.0, &key.1).await.unwrap()[0].state,
            "running"
        );
        fleet
            .record_check_claim_observation(&key, "rust-tests", "observation")
            .await
            .unwrap();
        newer.deliver("observation").await.unwrap();
        assert_eq!(
            store::lookup(&db, &key.0, &key.1)
                .await
                .unwrap()
                .unwrap()
                .state,
            "recorded"
        );
    }

    #[tokio::test]
    async fn superseded_last_recorded_purpose_finishes_physical_and_acknowledges() {
        let source = claim("main_cadence", "running");
        let key = identity(&source);
        let (fleet, db, mut remote) = fixture(source.clone()).await;
        send_result(&fleet, &source);
        let _ = fleet.bind_adopted(key.clone(), &source.executor_id).await;
        fleet
            .record_check_claim_observation(&key, "rust-tests", "observation")
            .await
            .unwrap();
        fleet.withdraw_check_purpose(
            &cairn_fleet::purpose::PurposeKey::from_persisted(source.consumer_ref.clone()),
            &key,
        );
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(frame @ ExecutorMessage::ResultAck { .. }) = remote.recv().await {
                    break frame;
                }
            }
        })
        .await
        .unwrap();
        let row = store::lookup(&db, &key.0, &key.1).await.unwrap().unwrap();
        assert_eq!(row.state, "recorded");
        let consumers = store::waiters(&db, &key.0, &key.1).await.unwrap();
        assert_eq!(consumers[0].state, "recorded_undelivered");
        assert_eq!(consumers[0].observation_id.as_deref(), Some("observation"));
    }

    #[tokio::test]
    async fn authoritative_removal_and_overlap_loss_retry_after_store_recovery_without_a_second_action(
    ) {
        for operator in [false, true] {
            let source = claim("main_cadence", "running");
            let key = identity(&source);
            let (fleet, db, mut remote) = fixture(source.clone()).await;
            let (probe, mut retries) = mpsc::unbounded_channel();
            fleet.check_adoptions.lock().unwrap().settlement_retry_probe = Some(probe);
            db.execute_script("CREATE TRIGGER reject_authoritative_loss BEFORE UPDATE OF state ON check_lane_adoptions WHEN NEW.state='lost' BEGIN SELECT RAISE(ABORT,'reject authoritative loss'); END;").await.unwrap();
            let mut binding = Box::pin(fleet.bind_adopted(key.clone(), &source.executor_id));
            tokio::select! { biased; _ = &mut binding => panic!("no loss evidence yet"), _ = std::future::ready(()) => {} }
            if operator {
                fleet
                    .authorize_purpose_overlap(
                        &cairn_fleet::purpose::PurposeKey::from_persisted(
                            source.consumer_ref.clone(),
                        ),
                        &key,
                        Some(&source.executor_id),
                        "operator",
                    )
                    .unwrap();
            } else {
                fleet.settle_purpose_debts_for_lost_machine(
                    &source.executor_id,
                    "enrollment removed",
                );
            }
            let (retried, original_evidence) =
                tokio::time::timeout(Duration::from_secs(10), retries.recv())
                    .await
                    .unwrap()
                    .unwrap();
            assert_eq!(retried, key);
            assert_eq!(
                store::lookup(&db, &key.0, &key.1)
                    .await
                    .unwrap()
                    .unwrap()
                    .state,
                "running"
            );
            assert_eq!(
                store::waiters(&db, &key.0, &key.1).await.unwrap()[0].state,
                "running",
                "failed settlement rolls every waiter back"
            );
            assert!(
                fleet.check_adoptions.lock().unwrap().losing.contains(&key),
                "the original retry retains ownership"
            );
            assert_eq!(fleet.purpose_debts().len(), 1);
            assert!(!take_frames(&mut remote).iter().any(|frame| matches!(
                frame,
                ExecutorMessage::Cancel { .. } | ExecutorMessage::ResultAck { .. }
            )));
            tokio::select! { biased; _ = &mut binding => panic!("failed persistence must not release its waiter"), _ = std::future::ready(()) => {} }
            db.execute_script("DROP TRIGGER reject_authoritative_loss;")
                .await
                .unwrap();
            let executed = tokio::time::timeout(Duration::from_secs(15), binding)
                .await
                .unwrap();
            assert!(matches!(executed.outcome, CellOutcome::Unavailable { .. }));
            let row = store::lookup(&db, &key.0, &key.1).await.unwrap().unwrap();
            assert_eq!(row.state, "lost");
            assert_eq!(
                row.evidence.as_deref(),
                Some(original_evidence.as_str()),
                "retry does not regenerate evidence or its timestamp"
            );
            assert_eq!(
                store::waiters(&db, &key.0, &key.1).await.unwrap()[0].state,
                "lost"
            );
            assert!(
                fleet.purpose_debts().is_empty(),
                "committed authoritative evidence releases the successor gate"
            );
        }
    }

    #[tokio::test]
    async fn fleet_loss_requires_durable_cadence_interruption_before_release_and_retries_original_evidence(
    ) {
        use cairn_core_base::storage::RowExt;
        for cause in ["omitted", "removed", "overlap"] {
            let mut source = claim("main_cadence", "running");
            source.updated_ms = 17;
            source.stopped_at_ms = (cause != "removed").then_some(13);
            let key = identity(&source);
            let (fleet, db, mut remote) = fixture(source.clone()).await;
            let (probe, mut retries) = mpsc::unbounded_channel();
            fleet.check_adoptions.lock().unwrap().settlement_retry_probe = Some(probe);
            db.execute_script(
                "CREATE TRIGGER reject_fleet_interruption BEFORE INSERT ON main_cadence_interruptions
                 BEGIN SELECT RAISE(ABORT,'reject fleet interruption'); END;
                 CREATE TRIGGER require_fleet_interruption BEFORE UPDATE OF state ON check_lane_adoptions
                 WHEN NEW.state='lost' BEGIN
                   SELECT RAISE(ABORT,'lost before interruption') WHERE NOT EXISTS
                     (SELECT 1 FROM main_cadence_interruptions WHERE project_id=NEW.project_id
                      AND check_name='rust-tests' AND platform=NEW.platform AND commit_sha=NEW.commit_sha
                      AND stopped_at=COALESCE(NEW.stopped_at_ms,17));
                 END;"
            ).await.unwrap();
            let mut binding = Box::pin(fleet.bind_adopted(key.clone(), &source.executor_id));
            tokio::select! { biased; _ = &mut binding => panic!("no loss evidence yet"), _ = std::future::ready(()) => {} }
            assert!(fleet.has_pending_adopted_binder(&key));
            match cause {
                "omitted" => account(&fleet, &source, false),
                "removed" => fleet.settle_purpose_debts_for_lost_machine(
                    &source.executor_id,
                    "enrollment removed",
                ),
                "overlap" => {
                    fleet
                        .authorize_purpose_overlap(
                            &cairn_fleet::purpose::PurposeKey::from_persisted(
                                source.consumer_ref.clone(),
                            ),
                            &key,
                            Some(&source.executor_id),
                            "operator",
                        )
                        .unwrap();
                }
                _ => unreachable!(),
            }
            let (retried, original_evidence) =
                tokio::time::timeout(Duration::from_secs(10), retries.recv())
                    .await
                    .unwrap()
                    .unwrap();
            assert_eq!(retried, key);
            assert_eq!(
                store::lookup(&db, &key.0, &key.1)
                    .await
                    .unwrap()
                    .unwrap()
                    .state,
                "running"
            );
            assert_eq!(
                store::waiters(&db, &key.0, &key.1).await.unwrap()[0].state,
                "running"
            );
            assert!(fleet.check_claim(&key).is_some());
            assert!(fleet.has_pending_adopted_binder(&key));
            assert_eq!(fleet.purpose_debts().len(), 1);
            assert!(!take_frames(&mut remote).iter().any(|frame| matches!(
                frame,
                ExecutorMessage::Cancel { .. } | ExecutorMessage::ResultAck { .. }
            )));
            tokio::select! { biased; _ = &mut binding => panic!("failed interruption must not release the binder"), _ = std::future::ready(()) => {} }
            db.execute_script("DROP TRIGGER reject_fleet_interruption;")
                .await
                .unwrap();
            let executed = tokio::time::timeout(Duration::from_secs(15), binding)
                .await
                .unwrap();
            assert!(matches!(executed.outcome, CellOutcome::Unavailable { .. }));
            let lost = store::lookup(&db, &key.0, &key.1).await.unwrap().unwrap();
            assert_eq!(lost.state, "lost");
            assert_eq!(lost.evidence.as_deref(), Some(original_evidence.as_str()));
            assert!(fleet.purpose_debts().is_empty());
            assert!(fleet.check_claim(&key).is_none());
            let interruptions = db.query_all(
                "SELECT project_id,check_name,platform,commit_sha,stopped_at FROM main_cadence_interruptions",
                (), |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.text(3)?, row.i64(4)?)),
            ).await.unwrap();
            assert_eq!(
                interruptions,
                vec![(
                    source.project_id,
                    "rust-tests".into(),
                    source.platform,
                    source.commit_sha,
                    source.stopped_at_ms.unwrap_or(source.updated_ms)
                )],
                "loss before the boot scan must leave one canonical durable repair citation"
            );
            assert_eq!(
                store::waiters(&db, &key.0, &key.1).await.unwrap()[0].state,
                "lost"
            );
        }
    }

    #[tokio::test]
    async fn sole_manual_consumer_abort_before_result_settles_before_exactly_one_ack() {
        sole_manual_abandonment(false, false, false).await;
    }

    #[tokio::test]
    async fn sole_manual_consumer_abort_after_result_settles_before_exactly_one_ack() {
        sole_manual_abandonment(true, false, false).await;
    }

    #[tokio::test]
    async fn sole_manual_consumer_terminal_settlement_retries_store_failure() {
        sole_manual_abandonment(false, true, false).await;
    }

    #[tokio::test]
    async fn late_consumer_can_record_a_tombstoned_execution_before_terminal() {
        sole_manual_abandonment(false, false, true).await;
    }

    async fn sole_manual_abandonment(result_first: bool, reject_settlement: bool, late_join: bool) {
        use cairn_common::executor_protocol::{ProcessBatchExecution, ProcessBatchItem};
        use cairn_core_base::storage::SearchIndex;
        use std::sync::atomic::AtomicUsize;
        let home = tempfile::tempdir().unwrap();
        let db = Arc::new(
            LocalDb::open_migrated_for_test(home.path().join("runner.db"))
                .await
                .unwrap(),
        );
        let search = Arc::new(SearchIndex::open_or_create(home.path().join("search")).unwrap());
        let orch = Orchestrator::builder(
            Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
            home.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        orch.fleet.await_restart_adoptions_loaded().await;
        let mut physical = claim("requested", "template");
        physical.project_id = "p".into();
        physical.consumer_ref = "sole-manual".into();
        let key = identity(&physical);
        let mut remote = orch
            .fleet
            .attach_reported_machine_for_test(&physical.executor_id, &[]);
        orch.fleet
            .register_check_claim(key.clone(), physical.clone());
        let mut request = orch.fleet.cell_request_for_test(&key.0);
        request.attempt_id = key.1.clone();
        request.project_id = physical.project_id.clone();
        request.base_commit = physical.commit_sha.clone();
        request.repository = RepositoryLocator::ScratchOnly {
            owner_id: physical.project_id.clone(),
        };
        request.pinned_executor_id = Some(physical.executor_id.clone());
        request.placement_work_class = PlacementWorkClass::ReviewChecks;
        request.wait_horizon_unix_ms = u64::MAX;
        let item = PureVerdictBatchItem {
            manual_request_id: None,
            result_identity: CheckResultIdentity {
                project_id: physical.project_id.clone(),
                check_name: "rust-tests".into(),
                input_hash: "original-input".into(),
            },
            process: ProcessBatchItem {
                files: Vec::new(),
                stop_grace_ms: None,
                stated_admission: None,
                header: "rust-tests".into(),
                stream_id: "sole-manual:0".into(),
                execution: ProcessBatchExecution::NativeShell,
                program: String::new(),
                args: vec!["echo check".into()],
                env: vec![],
                stdin: None,
                timeout_ms: 1000,
                command_resource_identity: None,
                verdict_environment_names: vec![],
                silence_bound_ms: 0,
                sandbox_mode: None,
                environment: Default::default(),
            },
        };
        let follower_request = request.clone();
        let follower_item = PureVerdictBatchItem {
            manual_request_id: None,
            result_identity: item.result_identity.clone(),
            process: item.process.clone(),
        };
        let (delivered, mut delivery_seen) = oneshot::channel();
        let submitting = orch.clone();
        let caller = cairn_common::task::spawn(async move {
            let delivery = submitting
                .fleet
                .submit_pure_verdict_check(
                    &submitting,
                    request,
                    item,
                    None,
                    None,
                    cairn_fleet::seat::CheckSeat::Ordinary,
                )
                .await;
            let outcomes = format!("{:?}", delivery.as_ref().map(|delivery| &delivery.outcome));
            let _ = delivered.send(outcomes.clone());
            assert!(delivery.is_ok(), "submission outcome: {outcomes}");
            std::future::pending::<()>().await;
            drop(delivery);
        });
        let entry_id = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                tokio::select! {
                    frame = remote.recv() => if let Some(ExecutorMessage::Offer { entry_id, .. }) = frame { break entry_id; },
                    outcomes = &mut delivery_seen => panic!("submission ended before Offer: {outcomes:?}"),
                }
            }
        }).await.unwrap();
        let generation = orch.fleet.link_generation(&physical.executor_id).unwrap();
        orch.fleet.handle_executor_message(
            &physical.executor_id,
            generation,
            ExecutorMessage::Claim { entry_id },
        );
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if let Some(ExecutorMessage::Granted {
                    request,
                    batch: Some(batch),
                    ..
                }) = remote.recv().await
                {
                    assert_eq!((request.request_id, request.attempt_id), key);
                    assert_eq!(batch.items.len(), 1);
                    break;
                }
            }
        })
        .await
        .unwrap();
        let initial = store::waiters(&db, &key.0, &key.1).await.unwrap();
        assert_eq!(
            initial.len(),
            1,
            "no other recorder may mask the sole-consumer case"
        );
        assert_eq!(initial[0].consumer, "requested");
        let ack_count = Arc::new(AtomicUsize::new(0));
        let probe_count = ack_count.clone();
        let probe_db = db.clone();
        let probe_key = key.clone();
        orch.fleet
            .set_result_ack_probe_for_test(Arc::new(move |request, attempt| {
                assert_eq!(
                    (request, attempt),
                    (probe_key.0.as_str(), probe_key.1.as_str())
                );
                cairn_core_base::storage::run_db_blocking(|| async {
                    let claim = store::lookup(&probe_db, request, attempt)
                        .await
                        .map_err(|e| e.to_string())?
                        .unwrap();
                    assert_eq!(
                        claim.state,
                        if late_join { "recorded" } else { "cancelled" }
                    );
                    let consumers = store::waiters(&probe_db, request, attempt)
                        .await
                        .map_err(|e| e.to_string())?;
                    assert_eq!(consumers.len(), if late_join { 2 } else { 1 });
                    assert!(consumers
                        .iter()
                        .all(|w| matches!(w.state.as_str(), "cancelled" | "delivered")));
                    if !late_join {
                        assert!(consumers.iter().all(|w| w.observation_id.is_none()));
                    }
                    Ok(())
                })
                .unwrap();
                probe_count.fetch_add(1, Ordering::SeqCst);
            }));
        if result_first {
            send_result(&orch.fleet, &physical);
            tokio::time::timeout(Duration::from_secs(10), &mut delivery_seen)
                .await
                .unwrap()
                .unwrap();
        }
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if store::waiters(&db, &key.0, &key.1).await.unwrap()[0].state == "cancelled" {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let follower = if late_join {
            assert_eq!(
                store::lookup(&db, &key.0, &key.1)
                    .await
                    .unwrap()
                    .unwrap()
                    .state,
                "running",
                "withdrawal cannot settle a joinable physical tombstone"
            );
            let mut source = physical.clone();
            source.request_id = "late-request".into();
            source.attempt_id = "late-attempt".into();
            source.consumer_ref = "late-manual".into();
            orch.fleet
                .register_check_claim(identity(&source), source.clone());
            let mut request = follower_request;
            request.request_id = source.request_id;
            request.attempt_id = source.attempt_id;
            let joining = orch.clone();
            let task = cairn_common::task::spawn(async move {
                joining
                    .fleet
                    .submit_pure_verdict_check(
                        &joining,
                        request,
                        follower_item,
                        None,
                        None,
                        cairn_fleet::seat::CheckSeat::Ordinary,
                    )
                    .await
            });
            tokio::time::timeout(Duration::from_secs(10), async {
                while store::waiters(&db, &key.0, &key.1).await.unwrap().len() != 2 {
                    assert!(
                        !task.is_finished(),
                        "late join must wait on the original physical execution"
                    );
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            Some(task)
        } else {
            None
        };
        let (probe, mut retries) = mpsc::unbounded_channel();
        if reject_settlement {
            orch.fleet
                .check_adoptions
                .lock()
                .unwrap()
                .settlement_retry_probe = Some(probe);
            db.execute_script("CREATE TRIGGER reject_abandoned_terminal BEFORE UPDATE OF state ON check_lane_adoptions WHEN NEW.state='cancelled' BEGIN SELECT RAISE(ABORT,'reject abandoned terminal'); END;").await.unwrap();
        }
        if !result_first {
            send_result(&orch.fleet, &physical);
        }
        if reject_settlement {
            let (retried, evidence) = tokio::time::timeout(Duration::from_secs(10), retries.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(retried, key);
            assert!(evidence.contains("no live consumer"));
            assert_eq!(ack_count.load(Ordering::SeqCst), 0);
            assert_eq!(
                store::lookup(&db, &key.0, &key.1)
                    .await
                    .unwrap()
                    .unwrap()
                    .state,
                "running"
            );
            db.execute_script("DROP TRIGGER reject_abandoned_terminal;")
                .await
                .unwrap();
        }
        if let Some(follower) = follower {
            let delivery = tokio::time::timeout(Duration::from_secs(10), follower)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            orch.fleet
                .record_check_claim_observation(&key, "rust-tests", "late-observation")
                .await
                .unwrap();
            delivery
                .publication
                .consumer_guard()
                .unwrap()
                .deliver("late-observation")
                .await
                .unwrap();
        }
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if let Some(ExecutorMessage::ResultAck {
                    request_id,
                    attempt_id,
                }) = remote.recv().await
                {
                    assert_eq!((request_id, attempt_id), key);
                    break;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(ack_count.load(Ordering::SeqCst), 1);
        assert!(!take_frames(&mut remote).iter().any(|f| matches!(
            f,
            ExecutorMessage::ResultAck { .. }
                | ExecutorMessage::Granted { .. }
                | ExecutorMessage::Offer { .. }
        )));
        assert!(orch.fleet.check_claim(&key).is_none());
    }

    #[tokio::test]
    async fn retained_check_result_releases_update_only_after_durable_settlement_and_ack() {
        let source = claim("write", "running");
        let key = identity(&source);
        let (fleet, db, mut remote) = fixture(source.clone()).await;
        let now = super::super::unix_time_ms() - super::super::rollout::UNMEASURED_HOLD_MS;
        {
            let mut connections = fleet.lock_connections();
            let entry = connections.get_mut(&source.executor_id).unwrap();
            entry.peer_protocol = cairn_common::executor_protocol::PeerProtocol::CURRENT;
            entry.executor_build_id = Some("old".into());
            entry.snapshots_received = 2;
            fleet.executor_artifact_builds.lock().unwrap().insert(
                super::super::executor_artifact_target(entry)
                    .unwrap()
                    .into(),
                super::super::rollout::ArtifactBuild::Resolved("new".into()),
            );
        }
        let advance = |at| fleet.advance_self_update_rollout(at, |_| Ok(())).unwrap();
        let generation = fleet.link_generation(&source.executor_id).unwrap();
        {
            let mut state = fleet.check_adoptions.lock().unwrap();
            state.reloaded.remove(&key);
            state.direct.insert(key.clone(), Some(generation));
        }
        fleet.apply_executor_snapshot(
            &source.executor_id,
            generation,
            FleetSnapshot {
                granted_attempts: vec![cairn_common::executor_protocol::GrantedAttempt {
                    request_id: key.0.clone(),
                    attempt_id: key.1.clone(),
                }],
                ..FleetSnapshot::default()
            },
            Default::default(),
        );
        advance(now);
        {
            let entry = fleet.lock_connections()[&source.executor_id].clone();
            let candidate = super::super::rollout_candidate(&entry, now);
            let status = fleet
                .self_update
                .lock()
                .unwrap()
                .status(&candidate, &fleet.executor_artifact_builds.lock().unwrap())
                .unwrap();
            assert!(matches!(
                status.phase,
                cairn_common::executor_protocol::SelfUpdatePhase::Draining { .. }
            ));
        }
        send_result(&fleet, &source);
        // Even witnessed disappearance cannot discard a received result's
        // durable settlement debt or authorize its acknowledgement.
        fleet.apply_executor_snapshot(
            &source.executor_id,
            generation,
            FleetSnapshot::default(),
            Default::default(),
        );
        assert!(fleet.check_claim(&key).is_some());
        assert!(take_frames(&mut remote).is_empty());
        advance(now + super::super::rollout::UNMEASURED_HOLD_MS);
        {
            let rollout = fleet.self_update.lock().unwrap();
            let entry = fleet
                .lock_connections()
                .get(&source.executor_id)
                .unwrap()
                .clone();
            let candidate = super::super::rollout_candidate(&entry, now);
            let status = rollout
                .status(&candidate, &fleet.executor_artifact_builds.lock().unwrap())
                .unwrap();
            assert!(matches!(
                status.phase,
                cairn_common::executor_protocol::SelfUpdatePhase::WaitingForSettlement {
                    ref blockers, ..
                } if blockers.len() == 1
            ));
        }
        assert!(take_frames(&mut remote).is_empty());
        record_and_deliver(&fleet, &db, &source).await;
        assert_eq!(
            store::lookup(&db, &key.0, &key.1)
                .await
                .unwrap()
                .unwrap()
                .state,
            "recorded"
        );
        assert!(matches!(take_frames(&mut remote).as_slice(),
            [ExecutorMessage::ResultAck { request_id, attempt_id }]
                if (request_id, attempt_id) == (&key.0, &key.1)));
        assert!(fleet.check_claim(&key).is_none());
        for tick in 1..=4 {
            fleet.apply_executor_snapshot(
                &source.executor_id,
                fleet.link_generation(&source.executor_id).unwrap(),
                FleetSnapshot::default(),
                Default::default(),
            );
            advance(now + super::super::rollout::UNMEASURED_HOLD_MS + tick);
        }
        assert!(take_frames(&mut remote).iter().any(|frame|
            matches!(frame, ExecutorMessage::UpdateDirected { build_id, .. } if build_id == "new")));
    }

    #[tokio::test]
    async fn authoritative_same_generation_absence_releases_update_but_prestart_and_stale_do_not() {
        let source = claim("write", "running");
        let key = identity(&source);
        let (fleet, db, mut remote) = fixture(source.clone()).await;
        let generation = fleet.link_generation(&source.executor_id).unwrap();
        {
            let mut state = fleet.check_adoptions.lock().unwrap();
            state.reloaded.remove(&key);
            state.direct.insert(key.clone(), Some(generation));
        }
        let now = unix_time_ms() - super::super::rollout::UNMEASURED_HOLD_MS;
        {
            let mut connections = fleet.lock_connections();
            let entry = connections.get_mut(&source.executor_id).unwrap();
            entry.peer_protocol = cairn_common::executor_protocol::PeerProtocol::CURRENT;
            entry.executor_build_id = Some("old".into());
            entry.snapshots_received = 2;
            fleet.executor_artifact_builds.lock().unwrap().insert(
                super::super::executor_artifact_target(entry)
                    .unwrap()
                    .into(),
                super::super::rollout::ArtifactBuild::Resolved("new".into()),
            );
        }
        let advance = |at| fleet.advance_self_update_rollout(at, |_| Ok(())).unwrap();
        let apply = |generation, snapshot| {
            fleet.apply_executor_snapshot(
                &source.executor_id,
                generation,
                snapshot,
                ExecutorSubstrateReport::default(),
            );
        };
        advance(now);
        // A grant can still be in flight: repeated empty accounts are not death.
        apply(generation, FleetSnapshot::default());
        apply(generation, FleetSnapshot::default());
        advance(now + super::super::rollout::UNMEASURED_HOLD_MS);
        assert!(fleet.check_claim(&key).is_some());
        assert!(take_frames(&mut remote).is_empty());
        apply(
            generation,
            FleetSnapshot {
                granted_attempts: vec![cairn_common::executor_protocol::GrantedAttempt {
                    request_id: key.0.clone(),
                    attempt_id: key.1.clone(),
                }],
                ..FleetSnapshot::default()
            },
        );
        // A solicited response was not composed by the ordered publisher and
        // cannot overwrite the witness or establish absence.
        fleet.handle_executor_message(
            &source.executor_id,
            generation,
            ExecutorMessage::SnapshotResponse {
                correlation_id: "stale-response".into(),
                snapshot: FleetSnapshot::default(),
                health: ExecutorSubstrateReport::default(),
            },
        );
        assert!(fleet.check_claim(&key).is_some());
        // A dead link's late account cannot erase the current grant witness.
        apply(generation.saturating_sub(1), FleetSnapshot::default());
        assert!(fleet.check_claim(&key).is_some());
        assert!(take_frames(&mut remote).is_empty());
        // Bounded display history may outlive a vanished grant. It must not
        // erase the causal witness when that history subsequently ages out.
        apply(
            generation,
            FleetSnapshot {
                recent_completions: vec![super::super::tests::completion_of(&key)],
                ..FleetSnapshot::default()
            },
        );
        assert!(fleet.check_claim(&key).is_some());
        assert!(take_frames(&mut remote).is_empty());
        apply(generation, FleetSnapshot::default());
        tokio::time::timeout(Duration::from_secs(5), async {
            while fleet.check_claim(&key).is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("authoritative disappearance must settle without a reconnect");
        assert_eq!(
            store::lookup(&db, &key.0, &key.1)
                .await
                .unwrap()
                .unwrap()
                .state,
            "lost"
        );
        for tick in 1..=4 {
            apply(generation, FleetSnapshot::default());
            advance(now + super::super::rollout::UNMEASURED_HOLD_MS + tick);
        }
        assert!(take_frames(&mut remote).iter().any(|frame|
            matches!(frame, ExecutorMessage::UpdateDirected { build_id, .. } if build_id == "new")));
    }

    #[tokio::test]
    async fn direct_first_account_requires_newer_omission_without_received_result() {
        for received in [false, true] {
            let source = claim("write", "running");
            let key = identity(&source);
            let (fleet, db, mut remote) = fixture(source.clone()).await;
            let generation = fleet.link_generation(&source.executor_id).unwrap();
            {
                let mut state = fleet.check_adoptions.lock().unwrap();
                state.reloaded.remove(&key);
                state.direct.insert(key.clone(), Some(generation));
            }
            let empty = HashSet::new();
            let listed = HashSet::from([key.clone()]);
            assert!(fleet
                .protected_check_claims(&source.executor_id)
                .contains(&key));
            fleet.account_check_claims(
                &source.executor_id,
                generation.saturating_sub(1),
                true,
                &empty,
                &empty,
            );
            fleet.account_check_claims(&source.executor_id, generation, true, &empty, &empty);
            fleet.account_check_claims(&source.executor_id, generation + 1, false, &empty, &empty);
            // A retained/listed grant is protected even if completion also appears.
            fleet.account_check_claims(&source.executor_id, generation + 1, true, &listed, &listed);
            assert!(fleet.check_claim(&key).is_some());
            assert!(take_frames(&mut remote).is_empty());
            if received {
                let mut sibling = source.clone();
                sibling.attempt_id = "fresh-attempt".into();
                let sibling_key = identity(&sibling);
                let mut consumers = store::waiters(&db, &key.0, &key.1).await.unwrap();
                for waiter in &mut consumers {
                    waiter.attempt_id = sibling.attempt_id.clone();
                }
                store::insert_grant(&db, &sibling, &consumers)
                    .await
                    .unwrap();
                {
                    let mut state = fleet.check_adoptions.lock().unwrap();
                    state.claims.insert(sibling_key.clone(), sibling.clone());
                    state.consumers.insert(sibling_key.clone(), consumers);
                    state.direct.insert(sibling_key.clone(), Some(generation));
                }
                let mut newest = source.clone();
                newest.attempt_id = "newest-attempt".into();
                let newest_key = identity(&newest);
                let mut consumers = store::waiters(&db, &key.0, &key.1).await.unwrap();
                for waiter in &mut consumers {
                    waiter.attempt_id = newest.attempt_id.clone();
                }
                store::insert_grant(&db, &newest, &consumers).await.unwrap();
                {
                    let mut state = fleet.check_adoptions.lock().unwrap();
                    state.claims.insert(newest_key.clone(), newest.clone());
                    state.consumers.insert(newest_key.clone(), consumers);
                    state.direct.insert(newest_key.clone(), Some(generation));
                }
                let gate = fleet.check_adoptions.lock().unwrap().mutation.clone();
                let mutation = gate.lock().await;
                // No request marker exists here: the exact live claims must
                // restore it before either retained Result can be released.
                assert!(!fleet.deferred_acks.lock().unwrap().contains_key(&key.0));
                send_result(&fleet, &source);
                send_result(&fleet, &sibling);
                send_result(&fleet, &newest);
                for _ in 0..32 {
                    fleet.account_check_claims(
                        &source.executor_id,
                        generation + 1,
                        true,
                        &empty,
                        &empty,
                    );
                }
                assert_eq!(fleet.check_adoptions.lock().unwrap().settling.len(), 3);
                assert!(!fleet.check_adoptions.lock().unwrap().losing.contains(&key));
                assert!(take_frames(&mut remote).is_empty());
                drop(mutation);
                fleet
                    .withdraw_check_consumer(
                        &key,
                        "rust-tests",
                        &source.consumer,
                        &source.consumer_ref,
                        "caller ended",
                    )
                    .await
                    .unwrap();
                let frames = take_frames(&mut remote);
                let acknowledgements: Vec<_> = frames
                    .iter()
                    .filter_map(|frame| match frame {
                        ExecutorMessage::ResultAck {
                            request_id,
                            attempt_id,
                        } => Some((request_id.clone(), attempt_id.clone())),
                        _ => None,
                    })
                    .collect();
                assert_eq!(acknowledgements, vec![key.clone()]);
                assert_eq!(
                    store::lookup(&db, &key.0, &key.1)
                        .await
                        .unwrap()
                        .unwrap()
                        .state,
                    "cancelled"
                );
                assert_eq!(
                    store::lookup(&db, &sibling_key.0, &sibling_key.1)
                        .await
                        .unwrap()
                        .unwrap()
                        .state,
                    "running"
                );
                assert_eq!(
                    fleet
                        .deferred_acks
                        .lock()
                        .unwrap()
                        .get(&key.0)
                        .unwrap()
                        .len(),
                    2
                );
                // Recorded completion releases only its own attempt too, rather
                // than stranding it behind a sibling's still-live receipt.
                record_and_deliver(&fleet, &db, &sibling).await;
                let acknowledgements: Vec<_> = take_frames(&mut remote)
                    .into_iter()
                    .filter_map(|frame| match frame {
                        ExecutorMessage::ResultAck {
                            request_id,
                            attempt_id,
                        } => Some((request_id, attempt_id)),
                        _ => None,
                    })
                    .collect();
                assert_eq!(acknowledgements, vec![sibling_key.clone()]);
                assert_eq!(
                    store::lookup(&db, &sibling_key.0, &sibling_key.1)
                        .await
                        .unwrap()
                        .unwrap()
                        .state,
                    "recorded"
                );
                // Even a missing marker cannot bypass the remaining live claim.
                fleet.deferred_acks.lock().unwrap().remove(&key.0);
                send_result(&fleet, &newest);
                let unclaimed_key = (key.0.clone(), "unpersisted-grant".to_owned());
                fleet.acknowledge_settled_result(&source.executor_id, &unclaimed_key);
                assert!(take_frames(&mut remote).is_empty());
                fleet
                    .withdraw_check_consumer(
                        &newest_key,
                        "rust-tests",
                        &newest.consumer,
                        &newest.consumer_ref,
                        "newest caller ended",
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    store::lookup(&db, &newest_key.0, &newest_key.1)
                        .await
                        .unwrap()
                        .unwrap()
                        .state,
                    "cancelled"
                );
                let acknowledgements: Vec<_> = take_frames(&mut remote)
                    .into_iter()
                    .filter_map(|frame| match frame {
                        ExecutorMessage::ResultAck {
                            request_id,
                            attempt_id,
                        } => Some((request_id, attempt_id)),
                        _ => None,
                    })
                    .collect();
                assert_eq!(
                    acknowledgements.into_iter().collect::<HashSet<_>>(),
                    HashSet::from([newest_key.clone(), unclaimed_key])
                );
                fleet.assert_check_settlement_drained_for_test(&key);
                fleet.assert_check_settlement_drained_for_test(&sibling_key);
                fleet.assert_check_settlement_drained_for_test(&newest_key);
                tokio::time::timeout(Duration::from_secs(10), async {
                    while !fleet.check_adoptions.lock().unwrap().settling.is_empty() {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
            } else {
                fleet.account_check_claims(
                    &source.executor_id,
                    generation + 1,
                    true,
                    &empty,
                    &empty,
                );
                tokio::time::timeout(Duration::from_secs(10), async {
                    while fleet.check_claim(&key).is_some() {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
                let settled = store::lookup(&db, &key.0, &key.1).await.unwrap().unwrap();
                assert_eq!(settled.state, "lost");
                assert!(store::open(&db).await.unwrap().is_empty());
            }
        }
    }

    #[test]
    fn terminal_undurable_check_attempts_do_not_accumulate_consumer_metadata() {
        let fleet = Fleet::default();
        for index in 0..64 {
            let mut source = claim("requested", "template");
            source.request_id = format!("undurable-{index}");
            let key = identity(&source);
            fleet.register_check_claim(key.clone(), source.clone());
            fleet.register_direct_check(key.clone());
            let guard = fleet.check_consumer_guard_for(&key, "rust-tests", &source);
            fleet.track_check_consumer(
                ("subscriber".into(), index.to_string()),
                key.clone(),
                "rust-tests",
                &source,
            );
            fleet.check_leader_completed(&key);
            // Settled only to keep this synchronous map-lifetime pin independent
            // of the asynchronous withdrawal behavior covered above.
            guard.settled.store(true, Ordering::Release);
        }
        let state = fleet.check_adoptions.lock().unwrap();
        assert!(state.templates.is_empty());
        assert!(state.consumers.is_empty());
        assert!(state.consumer_guards.is_empty());
        assert!(state.subscriber_consumers.is_empty());
        assert!(state.terminal.is_empty());
        assert!(state.direct.is_empty());
    }

    #[test]
    fn remote_check_adoption_requires_complete_bounded_plans() {
        let mut claim = claim("main_cadence", "running");
        assert!(can_adopt_claim(&claim));
        claim.recording_plans.clear();
        assert!(!can_adopt_claim(&claim));
        claim.recording_plans = vec![serde_json::Value::Null];
        assert!(!can_adopt_claim(&claim));
        claim.recording_plans = vec![serde_json::Value::String("x".repeat(256 * 1024))];
        assert!(!can_adopt_claim(&claim));
    }
}
