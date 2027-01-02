use super::refigure::RefigureScope;
use super::wording::describe_bound;
use super::SnapshotCallback;
use crate::connection::{judge_link, ExecutorConnectionState, SelectedExecutor};
use crate::eligibility::{OfferSilence, OFFER_COOLDOWN_BASE_MS};
use crate::runtime::FleetRuntime;
use crate::{link_clock, queue, unix_time_ms};
use cairn_common::executor_protocol::{
    CellOutcome, CellRequest, DeclineReason, ExecutorMessage, HeadroomAuthorization,
    PlacementDecision, PlacementOutcome, PlacementRejection, PlacementRejectionReason,
    EXECUTOR_PROGRESS_FRESHNESS_MS,
};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

impl<H: Send + 'static> FleetRuntime<H> {
    pub fn placement_ingress_scope(
        self: &Arc<Self>,
        after_snapshot: SnapshotCallback<H>,
        scrub_outcome: fn(&mut CellOutcome),
        publisher_facts_posted: fn(&Arc<Self>, &str),
    ) -> PlacementIngressScope<'_, H> {
        PlacementIngressScope {
            fleet: self,
            after_snapshot,
            scrub_outcome,
            publisher_facts_posted,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OfferAnswer {
    Claimed,
    Requeued,
    Expired,
    Gone,
}

impl<H> FleetRuntime<H> {
    pub fn take_offer_probe<F: FnOnce(&str)>(
        &self,
        executor_id: &str,
        generation: u64,
        entry_id: &str,
        pinned: bool,
        now_unix_ms: u64,
        released: F,
    ) -> Result<Option<OfferProbe<'_, H, F>>, OfferProbeBlocked> {
        if pinned {
            return Ok(None);
        }
        let mut connections = self.connections.lock();
        let Some(entry) = connections
            .get_mut(executor_id)
            .filter(|entry| entry.generation == generation)
        else {
            return Ok(None);
        };
        let Some(silence) = entry.offer_silence else {
            return Ok(None);
        };
        if silence.holds_at(now_unix_ms) {
            return Err(OfferProbeBlocked);
        }
        match &entry.offer_probe {
            Some(held) if held != entry_id => Err(OfferProbeBlocked),
            _ => {
                entry.offer_probe = Some(entry_id.to_string());
                Ok(Some(OfferProbe {
                    runtime: self,
                    executor_id: executor_id.to_owned(),
                    generation,
                    entry_id: entry_id.to_owned(),
                    released: Some(released),
                }))
            }
        }
    }

    fn release_offer_probe(&self, executor_id: &str, generation: u64, entry_id: &str) -> bool {
        self.connections
            .lock()
            .get_mut(executor_id)
            .filter(|entry| entry.generation == generation)
            .is_some_and(|entry| {
                if entry.offer_probe.as_deref() == Some(entry_id) {
                    entry.offer_probe = None;
                    true
                } else {
                    false
                }
            })
    }

    pub fn unanswered_offer_rejection(
        &self,
        executor_id: &str,
        entry_id: &str,
        horizon_unix_ms: u64,
    ) -> PlacementRejection {
        let offered_at = match self.queue.state_of(entry_id) {
            Some(queue::EntryState::Offered { at_unix_ms, .. }) => Some(at_unix_ms),
            _ => None,
        };
        let account = match offered_at {
            Some(at) => format!(
                "offered to this machine {}s before the wait horizon; no answer had arrived when the horizon came",
                horizon_unix_ms.saturating_sub(at) / 1_000
            ),
            None => "offered to this machine; no answer had arrived when the wait horizon came"
                .to_string(),
        };
        PlacementRejection {
            unreadable_memory: Vec::new(),
            drain_blockers: Vec::new(),
            prediction: None,
            executor_id: executor_id.into(),
            executor_name: self
                .executor_public_name(executor_id)
                .unwrap_or_else(|| executor_id.into()),
            reason: PlacementRejectionReason::WaitingForRoom { account },
        }
    }

    pub fn offer_answers(&self, executor_id: &str, generation: u64) -> Option<u64> {
        self.connections
            .lock()
            .get(executor_id)
            .filter(|entry| entry.generation == generation)
            .map(|entry| entry.offer_answers)
    }

    pub async fn await_offer_answer(
        &self,
        entry_id: &str,
        horizon_unix_ms: u64,
        schedule_cooldown: impl FnOnce(&str, u64, OfferSilence),
        refused: impl FnOnce(Vec<String>),
    ) -> OfferAnswer {
        let Some(wake) = self.queue.wake_of(entry_id) else {
            return OfferAnswer::Gone;
        };
        loop {
            let notified = wake.notified();
            let Some((state, claim_deferred)) = self.queue.offer_wait_state(entry_id) else {
                return OfferAnswer::Gone;
            };
            if claim_deferred {
                notified.await;
                continue;
            }
            let now = unix_time_ms();
            match state {
                queue::EntryState::Claimed { .. } => return OfferAnswer::Claimed,
                queue::EntryState::Queued => return OfferAnswer::Requeued,
                queue::EntryState::Offered {
                    executor_id,
                    generation,
                    at_unix_ms,
                } => {
                    if now >= horizon_unix_ms {
                        return OfferAnswer::Expired;
                    }
                    let answer_timeout_ms = self.offer_answer_timeout_ms();
                    let unanswered_at = at_unix_ms.saturating_add(answer_timeout_ms);
                    if now >= unanswered_at {
                        // WHY: A claim racing the expiry wins; a later answer must not charge the link.
                        let answers_seen = self.offer_answers(&executor_id, generation);
                        let recorded = self.queue.expire_offer(
                            entry_id,
                            &executor_id,
                            generation,
                            at_unix_ms,
                            format!(
                                "the machine did not answer the offer within {}",
                                describe_bound(answer_timeout_ms)
                            ),
                            now,
                        );
                        if matches!(recorded, queue::DeclineRecord::Recorded { .. }) {
                            if let Some(silence) = answers_seen.and_then(|answers_seen| {
                                self.offer_went_unanswered(
                                    &executor_id,
                                    generation,
                                    answers_seen,
                                    now,
                                )
                            }) {
                                schedule_cooldown(&executor_id, generation, silence);
                            }
                            self.dispatcher_declined(entry_id, &executor_id, refused);
                            return OfferAnswer::Requeued;
                        }
                        continue;
                    }
                    let until = unanswered_at.min(horizon_unix_ms);
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_millis(until.saturating_sub(now).max(1)),
                        notified,
                    )
                    .await;
                }
            }
        }
    }
}

pub const OFFER_ANSWER_TIMEOUT_MS: u64 = 10_000;

const INGEST_BACKLOG_EXCUSE_MS: u64 = 2_000;

#[derive(Debug, Default)]
pub(crate) struct OfferTimings {
    answer_timeout_ms: AtomicU64,
    cooldown_base_ms: AtomicU64,
}

fn offer_miss_is_the_peers(entry: &ExecutorConnectionState, now_unix_ms: u64) -> bool {
    let (phase, phase_age_ms) = entry
        .link_clock
        .ingest_state(link_clock::monotonic_now_ns());
    matches!(
        judge_link(entry, now_unix_ms, EXECUTOR_PROGRESS_FRESHNESS_MS),
        link_clock::LinkJudgement::Fresh
    ) && !entry.link_clock.heartbeat_pending()
        && (phase == link_clock::IngestPhase::Idle || phase_age_ms < INGEST_BACKLOG_EXCUSE_MS)
}

impl<H> FleetRuntime<H> {
    fn offer_answer_timeout_ms(&self) -> u64 {
        match self.offer_timings.answer_timeout_ms.load(Ordering::Relaxed) {
            0 => OFFER_ANSWER_TIMEOUT_MS,
            ms => ms,
        }
    }

    fn offer_cooldown_base_ms(&self) -> u64 {
        match self.offer_timings.cooldown_base_ms.load(Ordering::Relaxed) {
            0 => OFFER_COOLDOWN_BASE_MS,
            ms => ms,
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn shorten_offer_timings_for_test(
        &self,
        answer: std::time::Duration,
        cooldown_base: std::time::Duration,
    ) {
        self.offer_timings
            .answer_timeout_ms
            .store(answer.as_millis() as u64, Ordering::Relaxed);
        self.offer_timings
            .cooldown_base_ms
            .store(cooldown_base.as_millis() as u64, Ordering::Relaxed);
    }

    pub fn offer_went_unanswered(
        &self,
        executor_id: &str,
        generation: u64,
        answers_seen: u64,
        now_unix_ms: u64,
    ) -> Option<OfferSilence> {
        let answer_timeout_ms = self.offer_answer_timeout_ms();
        let base_ms = self.offer_cooldown_base_ms();
        let silence = {
            let mut connections = self.connections.lock();
            let entry = connections
                .get_mut(executor_id)
                .filter(|entry| entry.generation == generation)?;
            if entry.offer_answers != answers_seen {
                log::info!(
                    "executor_id={executor_id} generation={generation} answered an offer after the runner gave up on one; no cooldown charged"
                );
                return None;
            }
            if !offer_miss_is_the_peers(entry, now_unix_ms) {
                log::info!(
                    "executor_id={executor_id} generation={generation} left an offer unanswered while the runner's side of its link was behind; no cooldown charged"
                );
                return None;
            }
            let silence =
                OfferSilence::after(entry.offer_silence, now_unix_ms, answer_timeout_ms, base_ms);
            entry.offer_silence = Some(silence);
            silence
        };
        log::warn!(
            "executor_id={executor_id} generation={generation} {}",
            silence.rejection().describe()
        );
        Some(silence)
    }

    pub fn offer_cooldown_is_current(
        &self,
        executor_id: &str,
        generation: u64,
        until_unix_ms: u64,
    ) -> bool {
        self.connections
            .lock()
            .get(executor_id)
            .filter(|entry| entry.generation == generation)
            .and_then(|entry| entry.offer_silence)
            .is_some_and(|silence| silence.until_unix_ms == until_unix_ms)
    }
}

pub struct PlacementOffer<'a> {
    pub entry_id: &'a str,
    pub request: &'a CellRequest,
    pub selected: &'a SelectedExecutor,
    pub headroom: Option<HeadroomAuthorization>,
    pub shared_charge_id: Option<u64>,
}

pub(super) enum OfferSend {
    Skipped(OfferAnswer),
    Failed,
    Sent,
}

impl<H> FleetRuntime<H> {
    pub(super) fn send_placement_offer(
        &self,
        offer: PlacementOffer<'_>,
        decision: &mut PlacementDecision,
        room_refused: impl Fn(Vec<String>),
    ) -> OfferSend {
        let PlacementOffer {
            entry_id,
            request: attempt_request,
            selected,
            headroom,
            shared_charge_id,
        } = offer;
        let executor_name = self
            .executor_public_name(&selected.executor_id)
            .unwrap_or_else(|| selected.executor_id.clone());
        if !self.queue.offer_with_charge(
            entry_id,
            &selected.executor_id,
            &executor_name,
            selected.generation,
            unix_time_ms(),
            Some(attempt_request.resource_reservation.memory_charge_bytes()),
        ) {
            return if matches!(
                self.queue.state_of(entry_id),
                Some(queue::EntryState::Queued)
            ) {
                self.dispatcher_requeued(entry_id, &room_refused);
                OfferSend::Skipped(OfferAnswer::Requeued)
            } else {
                OfferSend::Skipped(OfferAnswer::Gone)
            };
        }
        let summary = self.queue.with_entry(entry_id, |entry| {
            entry.summary(
                attempt_request,
                attempt_request
                    .learned_estimate
                    .as_ref()
                    .and_then(|estimate| estimate.upper_duration_ms),
            )
        });
        let grant_id = shared_charge_id.and_then(|id| {
            self.shared_memory_grant_id(id, entry_id, &selected.executor_id, selected.generation)
        });
        let summary = summary.and_then(|mut summary| {
            if shared_charge_id.is_some() && grant_id.is_none() {
                return None;
            }
            summary.headroom = headroom;
            summary.shared_memory_grant_id = grant_id;
            Some(summary)
        });
        let reserving = summary
            .as_ref()
            .is_some_and(|summary| summary.headroom.is_some());
        let reached = summary.is_some_and(|summary| {
            match self.send_new_admission(
                selected,
                attempt_request,
                crate::admission_policy::resident_work(attempt_request, &selected.executor_id),
                ExecutorMessage::Offer {
                    entry_id: entry_id.to_owned(),
                    summary,
                },
            ) {
                Ok(()) => true,
                Err(error) => {
                    if error.no_room
                        || !error.blockers.is_empty()
                        || matches!(
                            &error.reason,
                            PlacementRejectionReason::NotPublishEligible { .. }
                        )
                    {
                        decision.outcome = PlacementOutcome::Refused {
                            diagnostic: error.diagnostic,
                        };
                        decision.rejected.push(PlacementRejection {
                            unreadable_memory: Vec::new(),
                            executor_name: executor_name.clone(),
                            executor_id: selected.executor_id.clone(),
                            reason: error.reason,
                            prediction: None,
                            drain_blockers: error.blockers,
                        });
                    }
                    false
                }
            }
        });
        if reached {
            self.counters.offer(reserving);
        }
        if !reached {
            if let PlacementOutcome::Refused { diagnostic } = &decision.outcome {
                self.queue.retract_unsent_offer(
                    entry_id,
                    &selected.executor_id,
                    selected.generation,
                    diagnostic,
                    unix_time_ms(),
                );
                self.dispatcher_requeued(entry_id, &room_refused);
                return OfferSend::Failed;
            }
            let recorded = self.queue.decline(
                entry_id,
                &selected.executor_id,
                selected.generation,
                DeclineReason::Unknown,
                Some("the link closed before the offer reached the machine".into()),
                None,
                unix_time_ms(),
            );
            if matches!(recorded, queue::DeclineRecord::Recorded { .. }) {
                self.dispatcher_declined(entry_id, &selected.executor_id, &room_refused);
            }
            return OfferSend::Failed;
        }
        OfferSend::Sent
    }
}

#[derive(Debug)]
pub struct OfferProbeBlocked;

pub struct OfferProbe<'a, H, F: FnOnce(&str)> {
    runtime: &'a FleetRuntime<H>,
    executor_id: String,
    generation: u64,
    entry_id: String,
    released: Option<F>,
}

impl<H, F: FnOnce(&str)> Drop for OfferProbe<'_, H, F> {
    fn drop(&mut self) {
        if self
            .runtime
            .release_offer_probe(&self.executor_id, self.generation, &self.entry_id)
        {
            if let Some(released) = self.released.take() {
                released(&self.executor_id);
            }
        }
    }
}

pub trait PlacementOfferObserver: Sync {
    fn probe_released(&self, executor: &str);
    fn schedule_cooldown(&self, executor: &str, generation: u64, silence: OfferSilence);
    fn room_refused(&self, machines: Vec<String>);
}

pub struct PlacementIngressScope<'a, H> {
    fleet: &'a Arc<FleetRuntime<H>>,
    after_snapshot: SnapshotCallback<H>,
    scrub_outcome: fn(&mut CellOutcome),
    publisher_facts_posted: fn(&Arc<FleetRuntime<H>>, &str),
}

impl<H: Send + 'static> crate::execution_lifetime::ExecutorIngressHost
    for PlacementIngressScope<'_, H>
{
    fn scrub_outcome(&self, outcome: &mut CellOutcome) {
        (self.scrub_outcome)(outcome);
    }

    fn machine_facts_posted(&self, executor_id: &str) {
        self.fleet
            .refigure_after_facts(executor_id, self.after_snapshot);
    }

    fn publisher_facts_posted(&self, executor_id: &str) {
        (self.publisher_facts_posted)(self.fleet, executor_id);
    }

    fn memory_facts_posted(&self, executor_id: &str) {
        self.fleet
            .refigure_after_memory_facts(executor_id, self.after_snapshot);
    }

    fn placement_room_changed(&self, executor_id: &str) {
        self.fleet
            .spawn_refigure(RefigureScope::machine(executor_id), self.after_snapshot);
    }

    fn dispatch_room_refusals(&self, machines: Vec<String>) {
        self.fleet.note_dispatch_room_refusals(machines);
    }
}

pub struct PlacementOfferScope<'a, H> {
    fleet: &'a Arc<FleetRuntime<H>>,
    after_snapshot: SnapshotCallback<H>,
}

impl<H: Send + 'static> FleetRuntime<H> {
    pub fn placement_offer_scope(
        self: &Arc<Self>,
        after_snapshot: SnapshotCallback<H>,
    ) -> PlacementOfferScope<'_, H> {
        PlacementOfferScope {
            fleet: self,
            after_snapshot,
        }
    }
}

impl<H: Send + 'static> PlacementOfferObserver for PlacementOfferScope<'_, H> {
    fn probe_released(&self, executor: &str) {
        self.fleet
            .refigure_after_facts(executor, self.after_snapshot);
    }

    fn schedule_cooldown(&self, executor: &str, generation: u64, silence: OfferSilence) {
        self.fleet
            .schedule_offer_cooldown(executor, generation, silence, self.after_snapshot);
    }

    fn room_refused(&self, machines: Vec<String>) {
        self.fleet.note_dispatch_room_refusals(machines);
    }
}

impl<H> FleetRuntime<H> {
    pub async fn offer_once(
        &self,
        offer: PlacementOffer<'_>,
        decision: &mut PlacementDecision,
        observer: &impl PlacementOfferObserver,
    ) -> OfferAnswer {
        let PlacementOffer {
            entry_id,
            request,
            selected,
            ..
        } = offer;
        let pinned = request.pinned_executor_id.as_deref() == Some(selected.executor_id.as_str());
        let _probe = match self.take_offer_probe(
            &selected.executor_id,
            selected.generation,
            entry_id,
            pinned,
            unix_time_ms(),
            |executor| observer.probe_released(executor),
        ) {
            Ok(probe) => probe,
            Err(_) => {
                self.dispatcher_requeued(entry_id, |machines| observer.room_refused(machines));
                return OfferAnswer::Requeued;
            }
        };
        match self.send_placement_offer(offer, decision, |machines| observer.room_refused(machines))
        {
            OfferSend::Skipped(answer) => return answer,
            OfferSend::Failed => {
                self.record_binding_chain(decision, entry_id);
                self.record_placement_decision(decision.clone());
                return OfferAnswer::Requeued;
            }
            OfferSend::Sent => {}
        }
        let answer = self
            .await_offer_answer(
                entry_id,
                request.wait_horizon_unix_ms,
                |executor, generation, silence| {
                    observer.schedule_cooldown(executor, generation, silence)
                },
                |machines| observer.room_refused(machines),
            )
            .await;
        self.record_binding_chain(decision, entry_id);
        self.record_placement_decision(decision.clone());
        answer
    }
}
