use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cairn_common::executor_protocol::{
    CellOutcome, CellUnavailableReason, ExecutorMessage, FleetSnapshot,
};
use cairn_core_base::storage::check_lane_adoptions::{self as store, ObservationWriteError};
use cairn_core_base::storage::LocalDb;
#[cfg(any(test, feature = "test-utils"))]
use tokio::sync::mpsc;

use crate::callback_sink::lock_through_poison;
use crate::check_recovery::{AdoptionOwner, DurableCheckAdoptions};
use crate::connection::SelectedExecutor;
use crate::execution_lifetime::{
    CellPlacement, ExecutedRequest, LeftRunningAttempt, UnboundResult,
};
use crate::placement_record::executor_unavailable;
use crate::purpose::{self, PurposeDebtView};
use crate::runtime::FleetRuntime;
use crate::{unix_time_ms, RequestIdentity};
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::oneshot;

#[cfg(not(any(test, feature = "test-utils")))]
pub const RETAINED_RESULT_RETRY: Duration = Duration::from_secs(5);
#[cfg(any(test, feature = "test-utils"))]
pub const RETAINED_RESULT_RETRY: Duration = Duration::from_millis(20);

pub(crate) struct CheckAdoptions<H> {
    durable: DurableCheckAdoptions,
    db: Option<Arc<LocalDb>>,
    record_interruptions: Option<crate::host::RecordCheckInterruptions>,
    templates: HashMap<RequestIdentity, store::Claim>,
    mutation: Arc<tokio::sync::Mutex<()>>,
    subscriber_consumers: HashMap<RequestIdentity, CheckConsumerIdentity>,
    consumer_guards: HashMap<CheckConsumerIdentity, std::sync::Weak<CheckConsumerGuard<H>>>,
    held: HashMap<RequestIdentity, UnboundResult>,
    received: HashSet<RequestIdentity>,
    direct: HashMap<RequestIdentity, Option<u64>>,
    terminal: HashSet<RequestIdentity>,
    settling: HashSet<RequestIdentity>,
    waiters: HashMap<RequestIdentity, Vec<oneshot::Sender<CellOutcome>>>,
    accounted: HashSet<RequestIdentity>,
    losing: HashSet<RequestIdentity>,
    release_authorized: HashSet<RequestIdentity>,
    #[cfg(any(test, feature = "test-utils"))]
    settlement_retry_probe: Option<mpsc::UnboundedSender<(RequestIdentity, String)>>,
}

impl<H> Default for CheckAdoptions<H> {
    fn default() -> Self {
        Self {
            durable: Default::default(),
            db: Default::default(),
            record_interruptions: Default::default(),
            templates: Default::default(),
            mutation: Default::default(),
            subscriber_consumers: Default::default(),
            consumer_guards: Default::default(),
            held: Default::default(),
            received: Default::default(),
            direct: Default::default(),
            terminal: Default::default(),
            settling: Default::default(),
            waiters: Default::default(),
            accounted: Default::default(),
            losing: Default::default(),
            release_authorized: Default::default(),
            #[cfg(any(test, feature = "test-utils"))]
            settlement_retry_probe: Default::default(),
        }
    }
}

struct CheckSettlementWorker<H> {
    state: Arc<Mutex<CheckAdoptions<H>>>,
    identity: RequestIdentity,
}

impl<H> Drop for CheckSettlementWorker<H> {
    fn drop(&mut self) {
        lock_through_poison(&self.state)
            .settling
            .remove(&self.identity);
    }
}

impl<H> CheckAdoptions<H> {
    fn attach(
        &mut self,
        db: Arc<LocalDb>,
        record_interruptions: crate::host::RecordCheckInterruptions,
    ) {
        self.db = Some(db);
        self.record_interruptions = Some(record_interruptions);
    }

    fn forget_consumers(&mut self, identity: &RequestIdentity) {
        self.templates.remove(identity);
        self.direct.remove(identity);
        self.durable.consumers.remove(identity);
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

pub struct CheckConsumerGuard<H> {
    fleet: Arc<FleetRuntime<H>>,
    on_drop: fn(&Self),
    identity: CheckConsumerIdentity,
    settled: AtomicBool,
}

impl<H: Send + 'static> CheckConsumerGuard<H> {
    pub fn transfer_to_durable_driver(&self) {
        self.settled.store(true, Ordering::Release);
    }

    pub async fn deliver(&self, observation_id: &str) -> Result<(), ObservationWriteError> {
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

impl<H> std::fmt::Debug for CheckConsumerGuard<H> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("CheckConsumerGuard")
            .field(&self.identity)
            .finish()
    }
}

impl<H> Drop for CheckConsumerGuard<H> {
    fn drop(&mut self) {
        (self.on_drop)(self);
    }
}

impl<H: Send + 'static> CheckConsumerGuard<H> {
    fn withdraw_on_drop(&self) {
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

pub struct DeferredResultAck<H> {
    fleet: Arc<FleetRuntime<H>>,
    request_id: String,
    retain: bool,
}

impl<H> DeferredResultAck<H> {
    pub fn retain(mut self) {
        self.retain = true;
    }
}

impl<H> Drop for DeferredResultAck<H> {
    fn drop(&mut self) {
        if self.retain || std::thread::panicking() {
            return;
        }
        if self
            .fleet
            .check_adoptions
            .lock()
            .unwrap()
            .durable
            .claims
            .keys()
            .any(|identity| identity.0 == self.request_id)
        {
            return;
        }
        let delivered = self
            .fleet
            .take_deferred_result_acknowledgements(&self.request_id);
        if delivered.is_empty() {
            self.fleet.settle_request_publication(&self.request_id);
        }
        for (attempt_id, executor_id) in delivered {
            self.fleet
                .send_result_ack(&executor_id, &self.request_id, &attempt_id);
        }
    }
}

impl<H> FleetRuntime<H> {
    pub fn check_claims_for_machine(
        &self,
        executor_id: &str,
    ) -> Vec<(RequestIdentity, store::Claim)> {
        self.check_adoptions
            .lock()
            .unwrap()
            .durable
            .claims
            .iter()
            .filter(|(_, claim)| claim.executor_id == executor_id)
            .map(|(key, claim)| (key.clone(), claim.clone()))
            .collect()
    }

    pub fn check_adoption_mutation(&self) -> Arc<tokio::sync::Mutex<()>> {
        self.check_adoptions.lock().unwrap().mutation.clone()
    }

    pub fn check_adoption_template_and_gate(
        &self,
        identity: &RequestIdentity,
    ) -> (Arc<tokio::sync::Mutex<()>>, Option<store::Claim>) {
        let state = self.check_adoptions.lock().unwrap();
        (
            state.mutation.clone(),
            state.templates.get(identity).cloned(),
        )
    }

    pub fn select_check_adoption_template(
        &self,
        identity: &RequestIdentity,
        item: Option<(&str, &str)>,
    ) {
        let mut state = self.check_adoptions.lock().unwrap();
        let Some((name, hash)) = item else {
            state.templates.remove(identity);
            return;
        };
        if let Some(template) = state.templates.get_mut(identity) {
            let position = template
                .check_names
                .iter()
                .zip(&template.input_hashes)
                .position(|(check_name, input_hash)| check_name == name && input_hash == hash);
            template.recording_plans = position
                .and_then(|index| template.recording_plans.get(index).cloned())
                .into_iter()
                .collect();
            template.check_names = vec![name.into()];
            template.input_hashes = vec![hash.into()];
        }
    }

    pub async fn record_merge_queue_grant(
        &self,
        request: &RequestIdentity,
        selected: &SelectedExecutor,
        at: u64,
    ) -> Result<(), String> {
        let key = {
            let registry = self.purposes.lock().unwrap();
            registry
                .live_key_of(request)
                .cloned()
                .or_else(|| {
                    registry
                        .debts()
                        .into_iter()
                        .find(|debt| &debt.request == request)
                        .map(|debt| debt.key)
                })
                .filter(|key| key.is_merge_queue_lane())
        };
        let Some(key) = key else {
            return Ok(());
        };
        let db = self
            .check_adoptions
            .lock()
            .unwrap()
            .db
            .clone()
            .ok_or("merge-queue grant has no durable fleet journal")?;
        // WHY: A runner can die after the executor starts fetching but before it journals the send.
        purpose::apply_changes(
            &db,
            vec![purpose::DebtChange::Upsert(purpose::PurposeDebtRow {
                key,
                request: request.clone(),
                state: purpose::DebtRowState::Live,
                phase: purpose::ItemPhase::Dispatched,
                placement: purpose::DebtPlacement {
                    executor_id: selected.executor_id.clone(),
                    generation: selected.generation,
                    dispatched_at_unix_ms: at,
                    awaiting_post_boot_account: false,
                },
                cause: None,
                confirmation: None,
                retired_at_unix_ms: None,
            })],
            at,
        )
        .await?;
        if !self.purposes.lock().unwrap().dispatched(
            request,
            &selected.executor_id,
            selected.generation,
            at,
        ) {
            return Err("merge-queue lane lost fleet ownership before grant".into());
        }
        Ok(())
    }

    fn attach_check_adoption_storage(
        &self,
        db: Arc<LocalDb>,
        record: crate::host::RecordCheckInterruptions,
    ) {
        self.check_adoptions.lock().unwrap().attach(db, record);
    }

    pub fn start_check_adoption_journal(
        &self,
        db: Arc<LocalDb>,
        record: crate::host::RecordCheckInterruptions,
    ) where
        H: Send + 'static,
    {
        self.start_purpose_debt_journal(db, |db| {
            self.attach_check_adoption_storage(db.clone(), record);
            let check_adoptions = self.check_adoptions.clone();
            let operator_preload = self.preload_operator_adoptions(db.clone());
            async move {
                operator_preload.await;
                preload(&check_adoptions, &db).await;
                purpose_rows(&check_adoptions)
            }
        });
    }
}

impl<H: Send + 'static> FleetRuntime<H> {
    pub fn defer_result_ack(self: &Arc<Self>, request_id: &str) -> DeferredResultAck<H> {
        self.defer_result_acknowledgements(request_id);
        DeferredResultAck {
            fleet: self.clone(),
            request_id: request_id.to_string(),
            retain: false,
        }
    }

    pub fn note_purpose_settlements(&self, settled: &[PurposeDebtView], evidence: &str) {
        if settled.is_empty() {
            return;
        }
        for debt in settled {
            log::info!(
                "purpose {} debt for request {} attempt {} {} settled: {evidence}",
                debt.key,
                debt.request.0,
                debt.request.1,
                self.purpose_debt_machine(debt),
            );
        }
        self.purpose_quiesced.notify_waiters();
    }

    pub fn settle_purpose_debts_for_lost_machine(
        self: &Arc<Self>,
        executor_id: &str,
        evidence: &str,
    ) {
        let protected = self
            .check_claims_for_machine(executor_id)
            .into_iter()
            .map(|(key, _)| key)
            .collect::<HashSet<_>>();
        self.operator_machine_lost(executor_id, evidence);
        self.check_machine_lost(executor_id, evidence);
        let settled = if protected.is_empty() {
            self.purposes.lock().unwrap().machine_lost(executor_id)
        } else {
            let mut registry = self.purposes.lock().unwrap();
            let merge_queue = registry.merge_queue_attempts();
            registry.settle_on_machine(executor_id, |key, _| {
                !protected.contains(key) && !merge_queue.contains(key)
            })
        };
        self.note_purpose_settlements(&settled, evidence);
    }

    pub fn settle_purpose_debts_from_account(
        self: &Arc<Self>,
        executor_id: &str,
        generation: u64,
        first_of_connection: bool,
        snapshot: &FleetSnapshot,
    ) {
        let identify =
            |request_id: &String, attempt_id: &String| (request_id.clone(), attempt_id.clone());
        let listed: HashSet<RequestIdentity> = snapshot
            .granted_attempts
            .iter()
            .map(|attempt| identify(&attempt.request_id, &attempt.attempt_id))
            .chain(
                snapshot
                    .executing_requests
                    .iter()
                    .map(|request| identify(&request.request_id, &request.attempt_id)),
            )
            .chain(
                snapshot
                    .queued_requests
                    .iter()
                    .map(|request| identify(&request.request_id, &request.attempt_id)),
            )
            .collect();
        let completed: HashSet<RequestIdentity> = snapshot
            .recent_completions
            .iter()
            .map(|completion| identify(&completion.request_id, &completion.attempt_id))
            .collect();
        self.account_operator_acts(
            executor_id,
            generation,
            first_of_connection,
            &listed,
            &snapshot.recent_completions,
            |key| {
                snapshot
                    .executing_requests
                    .iter()
                    .any(|cell| cell.request_id == key.0 && cell.attempt_id == key.1)
                    || snapshot
                        .preparing_requests
                        .iter()
                        .any(|cell| cell.request_id == key.0 && cell.attempt_id == key.1)
            },
        );
        let mut protected_checks = self.protected_check_claims(executor_id);
        let (post_boot, completions, superseded) = {
            let mut registry = self.purposes.lock().unwrap();
            let merge_queue = registry.merge_queue_attempts();
            protected_checks.retain(|request| !merge_queue.contains(request));
            let post_boot = registry.post_boot_account(executor_id, generation, |request| {
                protected_checks.contains(request)
                    || (listed.contains(request) && !completed.contains(request))
            });
            let completions = registry.settle_on_machine(executor_id, |request, _| {
                !protected_checks.contains(request) && completed.contains(request)
            });
            let superseded = if first_of_connection {
                registry.settle_on_machine(executor_id, |request, placement| {
                    !protected_checks.contains(request)
                        && !placement.awaiting_post_boot_account
                        && placement.generation < generation
                        && !listed.contains(request)
                })
            } else {
                Vec::new()
            };
            (post_boot, completions, superseded)
        };
        self.note_purpose_settlements(
            &post_boot.settled,
            &format!(
                "the machine's first report since this runner started (connection generation {generation}) does not list it"
            ),
        );
        self.note_purpose_settlements(&completions, "the machine reported the attempt ended");
        self.note_purpose_settlements(
            &superseded,
            &format!(
                "the first report of the machine's newer connection (generation {generation}) does not list it"
            ),
        );
        self.account_check_claims(
            executor_id,
            generation,
            first_of_connection,
            &listed,
            &completed,
        );
        for request in post_boot.still_running {
            if protected_checks.contains(&request) || self.check_claim(&request).is_some() {
                continue;
            }
            log::warn!(
                "request {} attempt {} is still running on {} although the runner that granted it restarted; cancelling it, and its question stays owed until the machine reports it ended",
                request.0,
                request.1,
                self.executor_name_for_text(executor_id),
            );
            let _ = self.send_to(
                executor_id,
                generation,
                ExecutorMessage::Cancel {
                    request_id: request.0,
                    attempt_id: request.1,
                },
            );
        }
    }

    pub fn purpose_debt_machine(&self, debt: &PurposeDebtView) -> String {
        match &debt.placement {
            None => "never placed on a machine".to_string(),
            Some(placement) if placement.awaiting_post_boot_account => format!(
                "on {} (granted on connection generation {} of the runner process before the restart)",
                self.executor_name_for_text(&placement.executor_id),
                placement.generation
            ),
            Some(placement) => format!(
                "on {} (connection generation {})",
                self.executor_name_for_text(&placement.executor_id),
                placement.generation
            ),
        }
    }

    pub fn authorize_purpose_overlap(
        self: &Arc<Self>,
        key: &purpose::PurposeKey,
        request: &RequestIdentity,
        executor_id: Option<&str>,
        operator: &str,
    ) -> Result<PurposeDebtView, String> {
        if key.is_merge_queue_lane() {
            return Err("merge-queue candidate cleanup requires executor evidence".into());
        }
        if self.adoption_owner(request).is_some() {
            let debt = self
                .purposes
                .lock()
                .unwrap()
                .debts_for(key)
                .into_iter()
                .find(|debt| {
                    &debt.request == request
                        && debt.placement.as_ref().map(|p| p.executor_id.as_str()) == executor_id
                })
                .ok_or_else(|| "the named adoption debt is no longer outstanding".to_string())?;
            self.authorize_check_release(request);
            self.settle_check_claim(
                request,
                "lost",
                format!(
                    "operator {operator} authorized the overlap at {}",
                    purpose::stamp(unix_time_ms())
                ),
                true,
            );
            return Ok(debt);
        }
        let settled = self
            .purposes
            .lock()
            .unwrap()
            .authorize_overlap(key, request, executor_id)?;
        log::warn!(
            "operator {operator} authorized an overlap on purpose {key}: a second answer may run beside request {} attempt {} {}",
            request.0,
            request.1,
            self.purpose_debt_machine(&settled),
        );
        self.purpose_quiesced.notify_waiters();
        Ok(settled)
    }

    pub fn acknowledge_settled_result(&self, executor_id: &str, key: &RequestIdentity) {
        if self.owns_operator_act(key) {
            return;
        }
        let deferred = {
            let state = self.check_adoptions.lock().unwrap();
            self.defer_acknowledgement_if_pending(
                executor_id,
                key,
                state.durable.claims.contains_key(key),
            )
        };
        if !deferred {
            self.send_result_ack(executor_id, &key.0, &key.1);
        }
    }

    pub fn track_check_consumer(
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

    pub fn bind_check_subscriber(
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

    pub fn requested_subscribers(&self, row_id: &str) -> Vec<RequestIdentity> {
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

    pub fn retire_queued_adoption_consumer(&self, subscriber: &RequestIdentity) {
        let mut state = self.check_adoptions.lock().unwrap();
        let Some(consumer) = state.subscriber_consumers.get(subscriber).cloned() else {
            return;
        };
        if let Some(waiters) = state.durable.consumers.get_mut(&consumer.physical) {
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

    pub fn take_check_consumer_guard(
        self: &Arc<Self>,
        subscriber: &RequestIdentity,
    ) -> Option<Arc<CheckConsumerGuard<H>>> {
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
            on_drop: CheckConsumerGuard::withdraw_on_drop,
            fleet: self.clone(),
            identity: identity.clone(),
            settled: AtomicBool::new(false),
        });
        state
            .consumer_guards
            .insert(identity, Arc::downgrade(&guard));
        Some(guard)
    }

    pub fn check_consumer_guard_for(
        self: &Arc<Self>,
        identity: &RequestIdentity,
        check_name: &str,
        source: &store::Claim,
    ) -> Arc<CheckConsumerGuard<H>> {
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
        if state.templates.contains_key(identity) && !state.durable.claims.contains_key(identity) {
            let consumers = state.durable.consumers.entry(identity.clone()).or_default();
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
            on_drop: CheckConsumerGuard::withdraw_on_drop,
            fleet: self.clone(),
            identity: consumer.clone(),
            settled: AtomicBool::new(false),
        });
        state
            .consumer_guards
            .insert(consumer, Arc::downgrade(&guard));
        guard
    }

    pub async fn withdraw_check_consumer(
        self: &Arc<Self>,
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

    async fn withdraw_check_consumer_locked(
        self: &Arc<Self>,
        db: Arc<LocalDb>,
        identity: &RequestIdentity,
        check_name: &str,
        consumer: &str,
        consumer_ref: &str,
        evidence: &str,
    ) -> Result<(), String> {
        {
            let mut state = self.check_adoptions.lock().unwrap();
            if state.templates.contains_key(identity)
                && !state.durable.claims.contains_key(identity)
            {
                if let Some(consumers) = state.durable.consumers.get_mut(identity) {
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
            .durable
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
            if bound || !state.durable.claims.contains_key(identity) {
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

    pub fn reloaded_request_adopters(&self) -> Vec<store::Waiter> {
        self.check_adoptions
            .lock()
            .unwrap()
            .durable
            .reloaded_request_adopters()
    }

    pub fn register_check_claim(&self, identity: RequestIdentity, claim: store::Claim) {
        self.check_adoptions
            .lock()
            .unwrap()
            .templates
            .insert(identity, claim);
    }

    pub fn register_direct_check(&self, identity: RequestIdentity) {
        let mut state = self.check_adoptions.lock().unwrap();
        if state.templates.contains_key(&identity) {
            state.direct.insert(identity, None);
        }
    }

    pub fn is_direct_check_result(&self, identity: &RequestIdentity, executor: &str) -> bool {
        let state = self.check_adoptions.lock().unwrap();
        state.direct.contains_key(identity)
            && state
                .durable
                .claims
                .get(identity)
                .is_some_and(|claim| claim.executor_id == executor)
    }

    pub fn receive_direct_check_result(
        self: &Arc<Self>,
        identity: &RequestIdentity,
        executor: &str,
    ) {
        self.acknowledge_settled_result(executor, identity);
        let first = {
            let mut state = self.check_adoptions.lock().unwrap();
            state.durable.claims.contains_key(identity) && state.received.insert(identity.clone())
        };
        if first {
            self.retry_check_settlement(identity);
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn assert_check_settlement_drained_for_test(&self, identity: &RequestIdentity) {
        let state = self.check_adoptions.lock().unwrap();
        assert!(!state.durable.claims.contains_key(identity));
        assert!(!state.direct.contains_key(identity));
        assert!(!state.received.contains(identity));
        assert!(!state.held.contains_key(identity));
        assert!(!state.templates.contains_key(identity));
        assert!(!state.durable.consumers.contains_key(identity));
        drop(state);
        assert!(!self.has_deferred_result_acknowledgements(&identity.0));
        assert!(self
            .purpose_debts()
            .iter()
            .all(|debt| &debt.request != identity));
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn direct_settlement_retries_for_test(
        &self,
    ) -> mpsc::UnboundedReceiver<(RequestIdentity, String)> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.check_adoptions.lock().unwrap().settlement_retry_probe = Some(tx);
        rx
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn has_pending_adopted_binder(&self, identity: &RequestIdentity) -> bool {
        self.check_adoptions
            .lock()
            .unwrap()
            .waiters
            .get(identity)
            .is_some_and(|waiters| waiters.iter().any(|waiter| !waiter.is_closed()))
    }

    pub fn is_check_adoption_reloaded(&self, identity: &RequestIdentity) -> bool {
        self.check_adoptions
            .lock()
            .unwrap()
            .durable
            .reloaded
            .contains(identity)
    }

    pub fn check_claim(&self, identity: &RequestIdentity) -> Option<store::Claim> {
        self.check_adoptions
            .lock()
            .unwrap()
            .durable
            .claims
            .get(identity)
            .cloned()
    }

    pub fn check_left_running(&self, identity: &RequestIdentity) -> Option<store::Claim> {
        self.runner_stop.at()?;
        self.adoption_owner(identity)?;
        self.check_claim(identity)
    }

    pub fn adoption_owner(&self, identity: &RequestIdentity) -> Option<AdoptionOwner> {
        if self.owns_operator_act(identity) {
            return Some(AdoptionOwner::OperatorAct);
        }
        self.check_adoptions.lock().unwrap().durable.owner(identity)
    }

    pub fn left_running_attempt(&self, identity: &RequestIdentity) -> Option<LeftRunningAttempt> {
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

    pub async fn await_restart_adoptions_loaded(&self) {
        self.await_purpose_debts_loaded().await;
    }

    pub async fn claim_check_at_grant(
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
            .durable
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
                self.defer_result_acknowledgements(&identity.0);
                let mut state = self.check_adoptions.lock().unwrap();
                state.durable.consumers.insert(identity.clone(), consumers);
                state.durable.claims.insert(identity.clone(), claim);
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

    pub fn hold_check_adoption(&self, mut result: UnboundResult) {
        let key = (result.request_id.clone(), result.attempt_id.clone());
        // WHY: the delivering link may be newer than the one the work was granted on and speak a
        // newer protocol after an update; the work ran at the version its grant recorded.
        let granted_protocol = self
            .check_adoptions
            .lock()
            .unwrap()
            .durable
            .claims
            .get(&key)
            .and_then(|claim| claim.executor_protocol_version);
        if let CellOutcome::Completed { metadata, .. } = &mut result.outcome {
            let connections = self.connections.lock();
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
                .durable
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

    pub async fn bind_adopted(
        &self,
        identity: RequestIdentity,
        executor_id: &str,
    ) -> ExecutedRequest {
        self.defer_result_acknowledgements(&identity.0);
        let (tx, rx) = oneshot::channel();
        let held = {
            let mut state = self.check_adoptions.lock().unwrap();
            let Some(claim) = state.durable.claims.get(&identity) else {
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
            verdict_target: None,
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

    fn take_settled_check_acks(
        &self,
        state: &CheckAdoptions<H>,
        identity: &RequestIdentity,
    ) -> HashSet<(String, String)> {
        self.take_settled_check_acknowledgements(
            identity,
            state.durable.claims.keys().any(|key| key.0 == identity.0),
        )
    }

    pub fn cancel_adopted(&self, request_id: &str, attempt_id: &str, executor_id: &str) {
        let key = (request_id.to_owned(), attempt_id.to_owned());
        let (held, waiter, ended, mut delivered) = {
            let mut state = self.check_adoptions.lock().unwrap();
            let ended = state.received.contains(&key) || state.release_authorized.remove(&key);
            state.durable.claims.remove(&key);
            state.forget_consumers(&key);
            state.durable.reloaded.remove(&key);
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

    pub(crate) fn withdraw_check_purpose(
        self: &Arc<Self>,
        key: &crate::purpose::PurposeKey,
        physical: &RequestIdentity,
    ) {
        if self.runner_stop.at().is_some() {
            return;
        }
        let consumers = self
            .check_adoptions
            .lock()
            .unwrap()
            .durable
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
            let key = key.clone();
            let fleet = self.clone();
            let runtime = fleet
                .host_runtime
                .clone()
                .or_else(|| tokio::runtime::Handle::try_current().ok());
            cairn_common::task::spawn_onto(
                runtime.as_ref(),
                async move {
                    loop {
                        match fleet.withdraw_purpose_consumer_once(&waiter, &key).await {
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

    async fn withdraw_purpose_consumer_once(
        self: &Arc<Self>,
        waiter: &store::Waiter,
        key: &crate::purpose::PurposeKey,
    ) -> Result<(), String> {
        let (gate, db) = {
            let state = self.check_adoptions.lock().unwrap();
            (state.mutation.clone(), state.db.clone())
        };
        let Some(db) = db else {
            return Ok(());
        };
        let _mutation = gate.lock().await;
        let physical = (waiter.request_id.clone(), waiter.attempt_id.clone());
        if self.has_live_purpose_alias(key, &physical) {
            return Ok(());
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

    pub fn authorize_check_release(&self, identity: &RequestIdentity) {
        self.check_adoptions
            .lock()
            .unwrap()
            .release_authorized
            .insert(identity.clone());
    }

    pub fn settle_check_claim(
        self: &Arc<Self>,
        key: &RequestIdentity,
        state_name: &'static str,
        evidence: String,
        release: bool,
    ) {
        let (db, claim) = {
            let mut state = self.check_adoptions.lock().unwrap();
            let Some(claim) = state.durable.claims.get(key).cloned() else {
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
        let runtime = fleet
            .host_runtime
            .clone()
            .or_else(|| tokio::runtime::Handle::try_current().ok());
        cairn_common::task::spawn_onto(
            runtime.as_ref(),
            async move {
                let (gate, record_interruptions) = {
                    let state = fleet.check_adoptions.lock().unwrap();
                    (state.mutation.clone(), state.record_interruptions)
                };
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
                                if !checks.is_empty() {
                                    let record = record_interruptions.ok_or_else(|| {
                                        "check interruption recorder is not attached".to_string()
                                    })?;
                                    record(&db, &claim, &checks).await?;
                                }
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
                            #[cfg(any(test, feature = "test-utils"))]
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

    pub async fn register_check_join_locked(
        &self,
        physical: &RequestIdentity,
        check_name: &str,
        source: &store::Claim,
    ) -> Result<(), String> {
        let (db, granted, template) = {
            let state = self.check_adoptions.lock().unwrap();
            (
                state.db.clone(),
                state.durable.claims.get(physical).cloned(),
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
        let consumers = state.durable.consumers.entry(physical.clone()).or_default();
        if !consumers
            .iter()
            .any(|existing| same_waiter(existing, &waiter))
        {
            consumers.push(waiter);
        }
        Ok(())
    }

    pub async fn record_check_claim_observation(
        self: &Arc<Self>,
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

    pub async fn check_consumer_state(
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

    pub async fn deliver_check_consumer(
        self: &Arc<Self>,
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

    pub async fn deliver_check_waiter(
        self: &Arc<Self>,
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
        self: &Arc<Self>,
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

    pub fn check_leader_completed(self: &Arc<Self>, identity: &RequestIdentity) {
        {
            let mut state = self.check_adoptions.lock().unwrap();
            if !state.durable.claims.contains_key(identity) {
                state.forget_consumers(identity);
                return;
            }
            if !state.terminal.insert(identity.clone()) {
                return;
            }
        }
        self.retry_check_settlement(identity);
    }

    fn retry_check_settlement(self: &Arc<Self>, identity: &RequestIdentity) {
        let (gate, db) = {
            let mut state = self.check_adoptions.lock().unwrap();
            let Some(db) = state.db.clone() else {
                return;
            };
            if !state.durable.claims.contains_key(identity)
                || !state.settling.insert(identity.clone())
            {
                return;
            }
            (state.mutation.clone(), db)
        };
        let worker = CheckSettlementWorker {
            state: self.check_adoptions.clone(),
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
                            .durable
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
                            #[cfg(any(test, feature = "test-utils"))]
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

    pub fn finish_check_claim(&self, identity: &RequestIdentity) {
        {
            let mut state = self.check_adoptions.lock().unwrap();
            state.durable.claims.remove(identity);
            state.templates.remove(identity);
            state.held.remove(identity);
            state.received.remove(identity);
            state.direct.remove(identity);
            state.terminal.remove(identity);
            state.durable.reloaded.remove(identity);
            state.accounted.remove(identity);
            state.losing.remove(identity);
            state.durable.consumers.remove(identity);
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

    pub fn protected_check_claims(&self, executor_id: &str) -> HashSet<RequestIdentity> {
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

    pub fn account_witnessed_check_absence(
        self: &Arc<Self>,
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

    pub fn account_check_claims(
        self: &Arc<Self>,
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
                if !state.durable.reloaded.contains(&key) || state.accounted.contains(&key) {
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
                    .durable
                    .consumers
                    .get(&key)
                    .cloned()
                    .unwrap_or_default();
                let mut registry = self.purposes.lock().unwrap();
                for waiter in purposes.iter().filter(|w| w.is_cadence_adopter()) {
                    let purpose =
                        crate::purpose::PurposeKey::from_persisted(waiter.consumer_ref.clone());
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

    pub fn check_machine_lost(self: &Arc<Self>, executor_id: &str, evidence: &str) {
        for (key, claim) in self.check_claims_for_machine(executor_id) {
            self.authorize_check_release(&key);
            self.settle_check_claim(
                &key,
                "lost",
                format!(
                    "{} was removed at {}: {evidence}",
                    claim.machine,
                    crate::purpose::stamp(unix_time_ms())
                ),
                true,
            );
        }
    }

    pub fn check_shutdown(self: &Arc<Self>, key: &RequestIdentity, stopped_at: u64) -> bool {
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

async fn preload<H>(state: &Arc<Mutex<CheckAdoptions<H>>>, db: &Arc<LocalDb>) {
    let loaded = crate::check_recovery::load_check_adoptions(db).await;
    state.lock().unwrap().durable.install_reload(loaded);
}

fn purpose_rows<H>(state: &Arc<Mutex<CheckAdoptions<H>>>) -> Vec<purpose::PurposeDebtRow> {
    state.lock().unwrap().durable.purpose_rows()
}

fn same_waiter(left: &store::Waiter, right: &store::Waiter) -> bool {
    left.request_id == right.request_id
        && left.attempt_id == right.attempt_id
        && left.check_name == right.check_name
        && left.consumer == right.consumer
        && left.consumer_ref == right.consumer_ref
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coalescing::PublicationCoordination;

    fn attach_unreported_machine(
        fleet: &FleetRuntime<()>,
        id: &str,
    ) -> mpsc::UnboundedReceiver<ExecutorMessage> {
        let (id, mut connection) = crate::testing::fleet_entry(id, "linux", 0, &[]);
        let (sender, receiver) = mpsc::unbounded_channel();
        connection.sender = sender;
        connection.snapshots_received = 0;
        fleet.connections.lock().insert(id, connection);
        receiver
    }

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
            consumer_ref: crate::purpose::PurposeKey::main_cadence(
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

    fn identity(claim: &store::Claim) -> RequestIdentity {
        (claim.request_id.clone(), claim.attempt_id.clone())
    }

    async fn fixture(
        claim: store::Claim,
    ) -> (
        Arc<FleetRuntime<()>>,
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
        let fleet = Arc::new(FleetRuntime::<()>::default());
        fleet.attach_check_adoption_storage(db.clone(), |_, _, _| Box::pin(async { Ok(()) }));
        preload(&fleet.check_adoptions, &db).await;
        fleet
            .purposes
            .lock()
            .unwrap()
            .reload(purpose_rows(&fleet.check_adoptions), 30);
        let remote = attach_unreported_machine(&fleet, &claim.executor_id);
        (fleet, db, remote)
    }

    fn outcome(claim: &store::Claim) -> CellOutcome {
        CellOutcome::Cancelled {
            request_id: claim.request_id.clone(),
            attempt_id: claim.attempt_id.clone(),
        }
    }

    fn send_result(fleet: &Arc<FleetRuntime<()>>, claim: &store::Claim) {
        let key = identity(claim);
        if fleet.is_direct_check_result(&key, &claim.executor_id) {
            fleet.receive_direct_check_result(&key, &claim.executor_id);
            return;
        }
        fleet.hold_check_adoption(UnboundResult {
            executor_id: claim.executor_id.clone(),
            machine: claim.machine.clone(),
            request_id: claim.request_id.clone(),
            attempt_id: claim.attempt_id.clone(),
            outcome: outcome(claim),
        });
    }

    fn account(fleet: &Arc<FleetRuntime<()>>, claim: &store::Claim, listed: bool) {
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

    async fn record_and_deliver(fleet: &Arc<FleetRuntime<()>>, db: &LocalDb, claim: &store::Claim) {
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
                metadata: cairn_common::executor_protocol::CellExecutionMeta {
                    stop: None,
                    ..crate::resource_profiles::oom_killed_for_test(0, None, 0, 1)
                },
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
                &crate::purpose::PurposeKey::from_persisted(claim.consumer_ref.clone()),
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
        fleet.connections.lock().remove(&claim.executor_id);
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
            &crate::purpose::PurposeKey::from_persisted(source.consumer_ref),
            &old_key,
        );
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
        fleet
            .check_adoptions
            .lock()
            .unwrap()
            .durable
            .reloaded
            .remove(&key);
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
        fleet
            .check_adoptions
            .lock()
            .unwrap()
            .durable
            .reloaded
            .remove(&key);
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
        let fleet = Arc::new(FleetRuntime::<()>::default());
        fleet.attach_check_adoption_storage(db.clone(), |_, _, _| Box::pin(async { Ok(()) }));
        let _remote = attach_unreported_machine(&fleet, &source.executor_id);
        fleet.register_check_claim(key.clone(), source.clone());
        let guard = fleet.check_consumer_guard_for(&key, "rust-tests", &source);
        drop(guard);
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let cancelled = fleet
                    .check_adoptions
                    .lock()
                    .unwrap()
                    .durable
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
            let connections = fleet.connections.lock();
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
            fleet
                .check_adoptions
                .lock()
                .unwrap()
                .durable
                .reloaded
                .remove(&key);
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
        fleet
            .check_adoptions
            .lock()
            .unwrap()
            .durable
            .reloaded
            .remove(&key);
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
            &crate::purpose::PurposeKey::from_persisted(source.consumer_ref.clone()),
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
                        &crate::purpose::PurposeKey::from_persisted(source.consumer_ref.clone()),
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
    async fn direct_first_account_requires_newer_omission_without_received_result() {
        for received in [false, true] {
            let source = claim("write", "running");
            let key = identity(&source);
            let (fleet, db, mut remote) = fixture(source.clone()).await;
            let generation = fleet.link_generation(&source.executor_id).unwrap();
            {
                let mut state = fleet.check_adoptions.lock().unwrap();
                state.durable.reloaded.remove(&key);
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
                    state
                        .durable
                        .claims
                        .insert(sibling_key.clone(), sibling.clone());
                    state
                        .durable
                        .consumers
                        .insert(sibling_key.clone(), consumers);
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
                    state
                        .durable
                        .claims
                        .insert(newest_key.clone(), newest.clone());
                    state
                        .durable
                        .consumers
                        .insert(newest_key.clone(), consumers);
                    state.direct.insert(newest_key.clone(), Some(generation));
                }
                let gate = fleet.check_adoptions.lock().unwrap().mutation.clone();
                let mutation = gate.lock().await;
                assert!(!fleet.has_deferred_result_acknowledgements(&key.0));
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
                assert!(fleet.has_deferred_result_acknowledgements(&key.0));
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
                assert_eq!(
                    fleet.take_deferred_result_acknowledgements(&key.0),
                    vec![(newest_key.1.clone(), source.executor_id.clone())]
                );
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
        let fleet = Arc::new(FleetRuntime::<()>::default());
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
            guard.settled.store(true, Ordering::Release);
        }
        let state = fleet.check_adoptions.lock().unwrap();
        assert!(state.templates.is_empty());
        assert!(state.durable.consumers.is_empty());
        assert!(state.consumer_guards.is_empty());
        assert!(state.subscriber_consumers.is_empty());
        assert!(state.terminal.is_empty());
        assert!(state.direct.is_empty());
    }
}
