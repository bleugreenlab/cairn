use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use cairn_common::executor_protocol::{
    queue_rank, BindingEvent, CellOutcome, CellRequest, DeclineReason, DiskDecline,
    DiskReliefOutlook, OfferSummary, QueueRank, QueuedCellRequest, ResidencyFence,
};
use cairn_common::executor_protocol::{PlacementDecision, PlacementOutcome};
use cairn_common::wire_vocabulary::{CellAdmissionKind, CellPriority};
use tokio::sync::mpsc;
use tokio::sync::oneshot;

use super::seat::Seat;
use crate::candidate::HostedWork;
use crate::RequestIdentity;

const DECLINE_RECHECK_MS: u64 = 120_000;
const PROVISIONING_TURN_GRACE_MS: u64 = 10_000;

#[derive(Debug, Clone)]
pub struct HeadroomPlan {
    pub reserve_from_unix_ms: u64,
}

impl HeadroomPlan {
    const MAX_WAIT_MS: u64 = 15 * 60_000;

    pub fn new(waiting_since_unix_ms: u64) -> Self {
        Self {
            reserve_from_unix_ms: waiting_since_unix_ms.saturating_add(Self::MAX_WAIT_MS),
        }
    }
}

// WHY: not the request identity: a residency acquisition re-issues the same
// request and attempt, and journal rows are keyed across incarnations.
pub type EntryId = String;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeldClaim {
    pub claimed_at_unix_ms: u64,
    pub lost_generation: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EntryState {
    Queued,
    Offered {
        executor_id: String,
        generation: u64,
        at_unix_ms: u64,
    },
    Claimed {
        executor_id: String,
        generation: u64,
        at_unix_ms: u64,
    },
}

impl EntryState {
    pub fn executor_id(&self) -> Option<&str> {
        match self {
            Self::Queued => None,
            Self::Offered { executor_id, .. } | Self::Claimed { executor_id, .. } => {
                Some(executor_id)
            }
        }
    }

    pub fn generation(&self) -> Option<u64> {
        match self {
            Self::Queued => None,
            Self::Offered { generation, .. } | Self::Claimed { generation, .. } => {
                Some(*generation)
            }
        }
    }

    fn name(&self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Offered { .. } => "offered",
            Self::Claimed { .. } => "claimed",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminalState {
    Completed,
    Cancelled,
    Expired,
}

impl TerminalState {
    fn name(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Cancelled => "cancelled",
            Self::Expired => "expired",
        }
    }
}

pub struct QueueEntry {
    pub id: EntryId,
    pub request: CellRequest,
    pub admission_kind: CellAdmissionKind,
    pub interactive: bool,
    pub execution_residency: Option<ResidencyFence>,
    pub hosted_work: Option<HostedWork>,
    pub requesting_job_id: Option<String>,
    pub horizon_unix_ms: u64,
    pub(crate) wait_horizon: Option<crate::placement_record::WaitHorizon>,
    queued_at_unix_ms: u64,
    sequence: u64,
    seat: Seat,
    seat_read: u64,
    seat_subscribers: Vec<crate::coalescing::SeatSubscriber>,
    memory_charges: std::collections::BTreeMap<String, u64>,
    bound_memory_charge: Option<(String, u64, u64)>,
    process_evidence_by_executor:
        std::collections::BTreeMap<String, crate::placement_record::PlacementReplayInputs>,
    pub state: EntryState,
    pub declined: HashMap<String, EntryDecline>,
    pub chain: Vec<BindingEvent>,
    chain_elided: u64,
    declined_reasons: Vec<(String, DeclineReason)>,
    connection_drops_since_claim: Option<usize>,
    placed_protocol: Option<u32>,
    latest_placement: Option<PlacementDecision>,
    journaled_signatures: VecDeque<String>,
    unchanged_evaluations: u64,
    headroom: HeadroomPlan,
    reoffer: Option<PendingReoffer>,
    // WHY: not chain.len(): a terminal row would reuse a sequence, and
    // UNIQUE (entry_id, sequence) under INSERT OR IGNORE drops it silently.
    journaled_rows: u64,
    waiter: Option<oneshot::Sender<CellOutcome>>,
    wake: Arc<tokio::sync::Notify>,
}

impl QueueEntry {
    fn is_unclaimed(&self) -> bool {
        matches!(self.state, EntryState::Queued | EntryState::Offered { .. })
            && self.connection_drops_since_claim.is_none()
    }

    pub fn identity(&self) -> RequestIdentity {
        (
            self.request.request_id.clone(),
            self.request.attempt_id.clone(),
        )
    }

    pub fn queued_at_unix_ms(&self) -> u64 {
        self.queued_at_unix_ms
    }

    pub fn sequence(&self) -> u64 {
        self.sequence
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn seat(&self) -> Seat {
        self.seat
    }

    pub(crate) fn is_claimed(&self) -> bool {
        matches!(self.state, EntryState::Claimed { .. })
    }

    pub(crate) fn seat_of_request(
        &self,
        manual_request_id: &str,
    ) -> Option<crate::seat::CheckSeat> {
        self.seat_subscribers
            .iter()
            .find_map(|subscriber| subscriber.seat_of_request(manual_request_id))
    }

    pub fn chain_elided(&self) -> u64 {
        self.chain_elided
    }

    pub fn connection_drops_since_claim(&self) -> Option<usize> {
        self.connection_drops_since_claim
    }

    fn push_binding(&mut self, event: BindingEvent) {
        match &event {
            BindingEvent::Claimed { .. } => self.connection_drops_since_claim = Some(0),
            BindingEvent::GenerationEnded { .. } => {
                if let Some(drops) = self.connection_drops_since_claim.as_mut() {
                    *drops += 1;
                }
            }
            BindingEvent::Declined {
                executor_id,
                reason,
                ..
            } => {
                if !self
                    .declined_reasons
                    .iter()
                    .any(|(decliner, earlier)| decliner == executor_id && earlier == reason)
                {
                    self.declined_reasons.push((executor_id.clone(), *reason));
                }
            }
            BindingEvent::Offered { .. } | BindingEvent::Lost { .. } => {}
        }
        if self.chain.len() >= BINDING_TAIL {
            let excess = self.chain.len() + 1 - BINDING_TAIL;
            self.chain.drain(..excess);
            self.chain_elided += excess as u64;
        }
        self.chain.push(event);
    }

    fn flush_placement(&mut self, rows: &mut Vec<QueueJournalRow>) {
        if self.unchanged_evaluations == 0 {
            return;
        }
        if let Some(decision) = self.latest_placement.clone() {
            rows.push(placement_row(self, &decision));
        }
    }

    fn line_rank(&self, now_unix_ms: u64) -> (u8, QueueRank) {
        (
            self.seat.tier(now_unix_ms),
            queue_rank(
                self.request.priority,
                self.queued_at_unix_ms,
                self.sequence,
                now_unix_ms,
            ),
        )
    }

    fn in_room_line(&self, executor_id: &str, generation: u64, now_unix_ms: u64) -> bool {
        self.in_line(executor_id, generation, now_unix_ms, waits_for_room)
    }

    fn in_line(
        &self,
        executor_id: &str,
        generation: u64,
        now_unix_ms: u64,
        waits_for: impl Fn(DeclineReason) -> bool,
    ) -> bool {
        let Some(decline) = self
            .declined
            .get(executor_id)
            .filter(|decline| decline.generation == generation && waits_for(decline.reason))
        else {
            return false;
        };
        match &self.state {
            EntryState::Queued => decline.keeps_place_in_line(now_unix_ms),
            EntryState::Offered {
                executor_id: offered,
                generation: offered_generation,
                ..
            } => offered == executor_id && *offered_generation == generation,
            EntryState::Claimed { .. } => false,
        }
    }

    pub fn summary(&self, attempt: &CellRequest, predicted_cost_ms: Option<u64>) -> OfferSummary {
        debug_assert_eq!(
            (&attempt.request_id, &attempt.attempt_id),
            (&self.request.request_id, &self.request.attempt_id),
            "an offer describes an attempt of this entry"
        );
        OfferSummary {
            shared_memory_grant_id: None,
            affinity_key: attempt.affinity_key.clone(),
            request_id: attempt.request_id.clone(),
            attempt_id: attempt.attempt_id.clone(),
            project_id: attempt.project_id.clone(),
            repository: attempt.repository.clone(),
            base_commit: attempt.base_commit.clone(),
            reservation: attempt.resource_reservation.clone(),
            admission_kind: self.admission_kind,
            interactive: self.interactive,
            priority: attempt.priority,
            waiting_since_unix_ms: self.queued_at_unix_ms,
            wait_horizon_unix_ms: attempt.wait_horizon_unix_ms,
            predicted_cost_ms,
            execution_residency: self.execution_residency.clone(),
            command_class: attempt.command_class,
            headroom: None,
        }
    }

    fn answer(&mut self, outcome: CellOutcome) {
        if let Some(waiter) = self.waiter.take() {
            let _ = waiter.send(outcome);
        }
    }

    fn flush_reoffer(&mut self, rows: &mut Vec<QueueJournalRow>) {
        if let Some(reoffer) = self.reoffer.take() {
            rows.push(journal_row(
                self,
                "offered",
                Some((reoffer.executor_id.as_str(), reoffer.generation)),
                None,
                reoffer.at_unix_ms,
            ));
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryDecline {
    pub generation: u64,
    pub reason: DeclineReason,
    pub detail: Option<String>,
    pub disk: Option<DiskDecline>,
    pub at_unix_ms: u64,
    pub room_seq: Option<u64>,
}

impl EntryDecline {
    fn keeps_place_in_line(&self, now_unix_ms: u64) -> bool {
        let offerable_from = self.at_unix_ms.saturating_add(DECLINE_RECHECK_MS);
        now_unix_ms < offerable_from.saturating_add(PROVISIONING_TURN_GRACE_MS)
    }
}

pub fn waits_for_room(reason: DeclineReason) -> bool {
    matches!(reason, DeclineReason::Capacity | DeclineReason::Pressure)
}

pub type CadencePrecedence = HashMap<RequestIdentity, crate::purpose::PurposeKey>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CadenceAhead {
    pub request_id: String,
    pub waiting_since_unix_ms: u64,
    pub key: crate::purpose::PurposeKey,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RoomLine {
    pub holders: Vec<CadenceAhead>,
    pub behind: usize,
}

struct PendingReoffer {
    executor_id: String,
    generation: u64,
    at_unix_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeclineRecord {
    Stale,
    Recorded { repeat: bool },
}

impl DeclineRecord {
    #[cfg(any(test, feature = "test-utils"))]
    pub fn applied(self) -> bool {
        matches!(self, Self::Recorded { .. })
    }
}

#[derive(Debug, Clone)]
pub struct QueueJournalRow {
    pub entry_id: EntryId,
    pub sequence: u64,
    pub request_id: String,
    pub attempt_id: String,
    pub project_id: String,
    pub state: String,
    pub executor_id: Option<String>,
    pub generation: Option<u64>,
    pub decline_reason: Option<String>,
    pub detail: Option<String>,
    pub constraints_json: String,
    pub scoring_json: String,
    pub horizon_unix_ms: u64,
    pub created_at: u64,
}

pub type QueueJournalBatch = Vec<QueueJournalRow>;
pub type QueueJournalSender = mpsc::UnboundedSender<QueueJournalBatch>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaimVerdict {
    Granted,
    Lost,
    Deferred,
}

#[derive(Debug, Default)]
pub struct GenerationEndSweep {
    pub released_offers: Vec<EntryId>,
    pub held_claims: Vec<RequestIdentity>,
    pub requeued_claims: Vec<EntryId>,
    pub failed_claims: Vec<RequestIdentity>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GenerationEndCause {
    LinkGap,
    MachineGone,
    RunnerStopping { stopped_at_unix_ms: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DuplicateLiveEntry;

// WHY: lock order is connections, then queue, never the reverse.
pub struct ExecutionQueue {
    entries: Mutex<QueueState>,
    journal: Mutex<Option<QueueJournalSender>>,
    pub journal_error: Mutex<Option<String>>,
}

#[derive(Default)]
struct QueueState {
    entries: HashMap<EntryId, QueueEntry>,
    by_identity: HashMap<RequestIdentity, EntryId>,
    queued_withdrawals: HashMap<EntryId, Option<EntryState>>,
    next_sequence: u64,
    settled: SettledBindings,
}

impl QueueState {
    fn has_deferred_claim(&self, id: &str, entry: &QueueEntry) -> bool {
        self.queued_withdrawals.get(id).and_then(Option::as_ref) == Some(&entry.state)
    }
}

const SETTLED_BINDINGS: usize = 256;

const BINDING_TAIL: usize = 16;

const JOURNALED_SIGNATURES: usize = 8;

const PLACEMENT_REPLAY_SCHEMA_VERSION: u32 = 3;

#[derive(Default)]
struct SettledBindings {
    order: VecDeque<RequestIdentity>,
    bindings: HashMap<RequestIdentity, (String, u64)>,
}

impl SettledBindings {
    fn record(&mut self, identity: RequestIdentity, binding: (String, u64)) {
        if self.bindings.insert(identity.clone(), binding).is_some() {
            return;
        }
        if self.order.len() >= SETTLED_BINDINGS {
            if let Some(evicted) = self.order.pop_front() {
                self.bindings.remove(&evicted);
            }
        }
        self.order.push_back(identity);
    }

    fn take(&mut self, identity: &RequestIdentity) -> Option<(String, u64)> {
        let binding = self.bindings.remove(identity)?;
        self.order.retain(|recorded| recorded != identity);
        Some(binding)
    }
}

impl Default for ExecutionQueue {
    fn default() -> Self {
        Self {
            entries: Mutex::new(QueueState::default()),
            journal: Mutex::new(None),
            journal_error: Mutex::new(None),
        }
    }
}

pub struct NewEntry {
    pub request: CellRequest,
    pub admission_kind: CellAdmissionKind,
    pub interactive: bool,
    pub execution_residency: Option<ResidencyFence>,
    pub hosted_work: Option<HostedWork>,
    pub seat: Seat,
}

impl ExecutionQueue {
    pub fn attach_journal(&self, sender: QueueJournalSender) {
        *self.journal.lock().unwrap() = Some(sender);
    }

    pub fn live_placements(&self) -> Vec<PlacementDecision> {
        self.entries
            .lock()
            .unwrap()
            .entries
            .values()
            .filter_map(|entry| entry.latest_placement.clone())
            .collect()
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn record_placement(&self, decision: &PlacementDecision) {
        self.record_placement_signed(
            decision,
            crate::placement_record::decision_signature(decision, &[]),
        );
    }

    pub fn record_placement_signed(&self, decision: &PlacementDecision, signature: String) {
        let mut state = self.entries.lock().unwrap();
        let identity = (decision.request_id.clone(), decision.attempt_id.clone());
        let Some(id) = state.by_identity.get(&identity).cloned() else {
            return;
        };
        let Some(entry) = state.entries.get_mut(&id) else {
            return;
        };
        entry.latest_placement = Some(decision.clone());
        if entry.journaled_signatures.contains(&signature) {
            entry.unchanged_evaluations += 1;
            return;
        }
        if entry.journaled_signatures.len() >= JOURNALED_SIGNATURES {
            entry.journaled_signatures.pop_front();
        }
        entry.journaled_signatures.push_back(signature);
        let row = placement_row(entry, decision);
        drop(state);
        self.journal(vec![row]);
    }

    pub fn journal_room_closures(
        &self,
        holds: &[(
            EntryId,
            String,
            u64,
            Vec<cairn_common::executor_protocol::RoomClosure>,
        )],
        now_unix_ms: u64,
    ) {
        let mut rows = Vec::new();
        let mut state = self.entries.lock().unwrap();
        for (id, executor_id, generation, closures) in holds {
            let (executor_id, generation) = (executor_id.as_str(), *generation);
            let prefix = format!("closure:{executor_id}:");
            let Some(entry) = state.entries.get_mut(id) else {
                continue;
            };
            if closures.is_empty() {
                entry
                    .journaled_signatures
                    .retain(|signature| !signature.starts_with(&prefix));
                continue;
            }
            for closure in closures {
                let signature = format!(
                    "{prefix}{:?}:{:?}:{}",
                    closure.scope,
                    closure.reason,
                    closure.conditions.len()
                );
                if entry.journaled_signatures.contains(&signature) {
                    continue;
                }
                if entry.journaled_signatures.len() >= JOURNALED_SIGNATURES {
                    entry.journaled_signatures.pop_front();
                }
                entry.journaled_signatures.push_back(signature);
                rows.push(journal_row(
                    entry,
                    EntryState::Queued.name(),
                    Some((executor_id, generation)),
                    Some((closure.reason, Some(closure_detail(closure)))),
                    now_unix_ms,
                ));
            }
        }
        drop(state);
        self.journal(rows);
    }

    pub fn retract_unsent_offer(
        &self,
        id: &str,
        executor_id: &str,
        generation: u64,
        diagnostic: &str,
        now_unix_ms: u64,
    ) {
        let mut state = self.entries.lock().unwrap();
        let Some(entry) = state.entries.get_mut(id) else {
            return;
        };
        if !matches!(&entry.state, EntryState::Offered { executor_id: held, generation: held_generation, .. }
            if held == executor_id && *held_generation == generation)
        {
            return;
        }
        entry.state = EntryState::Queued;
        entry.reoffer = None;
        entry.wake.notify_waiters();
        let mut row = journal_row(entry, EntryState::Queued.name(), None, None, now_unix_ms);
        row.detail = Some(diagnostic.into());
        drop(state);
        self.journal(vec![row]);
    }

    pub fn record_unqueued_refusal(&self, request: &CellRequest, decision: &PlacementDecision) {
        let PlacementOutcome::Refused { diagnostic } = &decision.outcome else {
            return;
        };
        let identity = (request.request_id.clone(), request.attempt_id.clone());
        if self
            .entries
            .lock()
            .unwrap()
            .by_identity
            .contains_key(&identity)
        {
            return;
        }
        self.journal(vec![QueueJournalRow {
            entry_id: format!("admission-refusal:{}", uuid::Uuid::new_v4()),
            sequence: 0,
            request_id: request.request_id.clone(),
            attempt_id: request.attempt_id.clone(),
            project_id: request.project_id.clone(),
            state: TerminalState::Completed.name().into(),
            executor_id: decision.rejected.first().map(|row| row.executor_id.clone()),
            generation: None,
            decline_reason: None,
            detail: Some(diagnostic.clone()),
            constraints_json: serde_json::json!({
                "selector": request.executor, "pinnedExecutorId": request.pinned_executor_id,
                "projectId": request.project_id, "repository": request.repository.identity(),
            })
            .to_string(),
            scoring_json: serde_json::json!({
                "placementDecision": decision,
                "placement_replay_schema_version": PLACEMENT_REPLAY_SCHEMA_VERSION,
                "peer_protocol_basis": cairn_common::executor_protocol::EXECUTOR_PROTOCOL_VERSION,
            })
            .to_string(),
            horizon_unix_ms: request.wait_horizon_unix_ms,
            created_at: decision.decided_at_unix_ms,
        }]);
    }

    pub fn journal_error(&self) -> Option<String> {
        self.journal_error.lock().unwrap().clone()
    }

    pub fn enqueue(
        &self,
        new: NewEntry,
        now_unix_ms: u64,
    ) -> Result<(EntryId, oneshot::Receiver<CellOutcome>), DuplicateLiveEntry> {
        self.enqueue_with_horizon(new, now_unix_ms, None, Vec::new())
    }

    pub(crate) fn enqueue_with_horizon(
        &self,
        new: NewEntry,
        now_unix_ms: u64,
        wait_horizon: Option<crate::placement_record::WaitHorizon>,
        seat_subscribers: Vec<crate::coalescing::SeatSubscriber>,
    ) -> Result<(EntryId, oneshot::Receiver<CellOutcome>), DuplicateLiveEntry> {
        let identity = (
            new.request.request_id.clone(),
            new.request.attempt_id.clone(),
        );
        let (waiter, receiver) = oneshot::channel();
        let mut state = self.entries.lock().unwrap();
        if state.by_identity.contains_key(&identity) {
            return Err(DuplicateLiveEntry);
        }
        let sequence = state.next_sequence;
        state.next_sequence += 1;
        let id = format!("{}-{}-{}", identity.0, identity.1, uuid::Uuid::now_v7());
        let mut entry = QueueEntry {
            id: id.clone(),
            horizon_unix_ms: new.request.wait_horizon_unix_ms,
            wait_horizon,
            queued_at_unix_ms: match new.request.waiting_since_unix_ms {
                0 => now_unix_ms,
                stated => stated.min(now_unix_ms),
            },
            sequence,
            seat: new.seat,
            seat_read: 0,
            seat_subscribers,
            memory_charges: Default::default(),
            bound_memory_charge: None,
            process_evidence_by_executor: Default::default(),
            requesting_job_id: new.request.requesting_job_id.clone(),
            headroom: HeadroomPlan::new(match new.request.waiting_since_unix_ms {
                0 => now_unix_ms,
                stated => stated.min(now_unix_ms),
            }),
            request: new.request,
            admission_kind: new.admission_kind,
            interactive: new.interactive,
            execution_residency: new.execution_residency,
            hosted_work: new.hosted_work,
            state: EntryState::Queued,
            declined: HashMap::new(),
            chain: Vec::new(),
            chain_elided: 0,
            declined_reasons: Vec::new(),
            connection_drops_since_claim: None,
            placed_protocol: None,
            latest_placement: None,
            journaled_signatures: VecDeque::new(),
            unchanged_evaluations: 0,
            reoffer: None,
            journaled_rows: 0,
            waiter: Some(waiter),
            wake: Arc::default(),
        };
        let row = journal_row(
            &mut entry,
            EntryState::Queued.name(),
            None,
            None,
            now_unix_ms,
        );
        state.by_identity.insert(identity, id.clone());
        state.entries.insert(id.clone(), entry);
        drop(state);
        self.journal(vec![row]);
        Ok((id, receiver))
    }

    pub(crate) fn record_memory_charges(
        &self,
        id: &str,
        charges: impl IntoIterator<Item = (String, u64)>,
        now_unix_ms: u64,
    ) {
        let mut state = self.entries.lock().unwrap();
        let Some(entry) = state
            .entries
            .get_mut(id)
            .filter(|entry| !matches!(entry.state, EntryState::Claimed { .. }))
        else {
            return;
        };
        let mut changed = std::collections::BTreeMap::new();
        for (executor_id, bytes) in charges {
            if entry.memory_charges.get(&executor_id) != Some(&bytes) {
                entry.memory_charges.insert(executor_id.clone(), bytes);
                changed.insert(executor_id, bytes);
            }
        }
        if changed.is_empty() {
            return;
        }
        let mut rows = Vec::new();
        entry.flush_reoffer(&mut rows);
        let mut row = current_state_row(entry, now_unix_ms);
        let mut scoring: serde_json::Value =
            serde_json::from_str(&row.scoring_json).expect("journal scoring is JSON");
        scoring["memoryChargeBytesByExecutor"] = serde_json::json!(changed);
        scoring["journalEvent"] = "memoryChargesResolved".into();
        row.scoring_json = scoring.to_string();
        rows.push(row);
        self.journal(rows);
    }

    pub fn record_process_evidence(
        &self,
        request: &CellRequest,
        evidence_by_executor: &std::collections::BTreeMap<
            String,
            crate::placement_record::PlacementReplayInputs,
        >,
        now_unix_ms: u64,
    ) {
        let identity = (request.request_id.clone(), request.attempt_id.clone());
        let mut state = self.entries.lock().unwrap();
        let Some(id) = state.by_identity.get(&identity).cloned() else {
            return;
        };
        let Some(entry) = state.entries.get_mut(&id) else {
            return;
        };
        if entry.state != EntryState::Queued {
            return;
        }
        let mut newly_seen = std::collections::BTreeMap::new();
        for (executor_id, evidence) in evidence_by_executor {
            if !entry.process_evidence_by_executor.contains_key(executor_id) {
                entry
                    .process_evidence_by_executor
                    .insert(executor_id.clone(), evidence.clone());
                newly_seen.insert(executor_id.clone(), evidence.clone());
            }
        }
        if newly_seen.is_empty() {
            return;
        }
        let mut row = journal_row(entry, EntryState::Queued.name(), None, None, now_unix_ms);
        let mut scoring: serde_json::Value =
            serde_json::from_str(&row.scoring_json).expect("journal scoring is JSON");
        scoring["processEvidenceByExecutor"] = serde_json::to_value(
            newly_seen
                .iter()
                .map(|(id, input)| (id, &input.process_evidence))
                .collect::<std::collections::BTreeMap<_, _>>(),
        )
        .expect("process evidence is JSON");
        scoring["hardKeyFactsByExecutor"] = serde_json::to_value(
            newly_seen
                .iter()
                .map(|(id, input)| (id, &input.hard_key))
                .collect::<std::collections::BTreeMap<_, _>>(),
        )
        .expect("hard-key facts are JSON");
        row.scoring_json = scoring.to_string();
        drop(state);
        self.journal(vec![row]);
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn holds(&self, identity: &RequestIdentity) -> bool {
        self.entries
            .lock()
            .unwrap()
            .by_identity
            .contains_key(identity)
    }

    pub fn with_entry<T>(&self, id: &str, read: impl FnOnce(&QueueEntry) -> T) -> Option<T> {
        let state = self.entries.lock().unwrap();
        state.entries.get(id).map(read)
    }

    pub fn with_entry_by_identity<T>(
        &self,
        identity: &RequestIdentity,
        read: impl FnOnce(&QueueEntry) -> T,
    ) -> Option<T> {
        let state = self.entries.lock().unwrap();
        let id = state.by_identity.get(identity)?;
        state.entries.get(id).map(read)
    }

    pub fn set_seat(
        &self,
        id: &str,
        snapshot: crate::coalescing::SeatSnapshot,
        read: u64,
        now_unix_ms: u64,
    ) -> bool {
        let mut state = self.entries.lock().unwrap();
        // WHY: A claim is granted under this lock, so the seat an entry was claimed in is final here.
        let Some(entry) = state
            .entries
            .get_mut(id)
            .filter(|entry| !matches!(entry.state, EntryState::Claimed { .. }))
        else {
            return false;
        };
        if read <= entry.seat_read {
            return true;
        }
        entry.seat_read = read;
        if entry.seat == snapshot.seat && entry.seat_subscribers == snapshot.subscribers {
            return true;
        }
        let mut rows = Vec::new();
        entry.flush_reoffer(&mut rows);
        entry.flush_placement(&mut rows);
        entry.seat = snapshot.seat;
        entry.seat_subscribers = snapshot.subscribers;
        let mut row = current_state_row(entry, now_unix_ms);
        let mut scoring: serde_json::Value =
            serde_json::from_str(&row.scoring_json).expect("journal scoring is JSON");
        scoring["journalEvent"] = "seatChanged".into();
        row.scoring_json = scoring.to_string();
        rows.push(row);
        self.journal(rows);
        true
    }

    pub fn headroom_plan(&self, id: &str, now_unix_ms: u64) -> Option<HeadroomPlan> {
        self.with_entry(id, |entry| {
            (!matches!(entry.state, EntryState::Claimed { .. })
                && now_unix_ms < entry.horizon_unix_ms
                && entry
                    .waiter
                    .as_ref()
                    .is_some_and(|waiter| !waiter.is_closed()))
            .then(|| entry.headroom.clone())
        })
        .flatten()
    }

    pub fn state_of(&self, id: &str) -> Option<EntryState> {
        self.with_entry(id, |entry| entry.state.clone())
    }

    pub fn offer_wait_state(&self, id: &str) -> Option<(EntryState, bool)> {
        let state = self.entries.lock().unwrap();
        let entry = state.entries.get(id)?;
        Some((entry.state.clone(), state.has_deferred_claim(id, entry)))
    }

    pub fn wake_of(&self, id: &str) -> Option<Arc<tokio::sync::Notify>> {
        self.with_entry(id, |entry| entry.wake.clone())
    }

    pub fn wake_by_identity(
        &self,
        identity: &RequestIdentity,
    ) -> Option<(EntryId, EntryState, Arc<tokio::sync::Notify>)> {
        self.with_entry_by_identity(identity, |entry| {
            (entry.id.clone(), entry.state.clone(), entry.wake.clone())
        })
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn offer(
        &self,
        id: &str,
        executor_id: &str,
        executor_name: &str,
        generation: u64,
        now_unix_ms: u64,
    ) -> bool {
        self.offer_with_charge(
            id,
            executor_id,
            executor_name,
            generation,
            now_unix_ms,
            None,
        )
    }

    pub(crate) fn offer_with_charge(
        &self,
        id: &str,
        executor_id: &str,
        executor_name: &str,
        generation: u64,
        now_unix_ms: u64,
        memory_charge_bytes: Option<u64>,
    ) -> bool {
        let mut state = self.entries.lock().unwrap();
        let Some(entry) = state.entries.get_mut(id) else {
            return false;
        };
        if entry.state != EntryState::Queued {
            return false;
        }
        let reasks_last_decliner = matches!(
            entry.chain.last(),
            Some(BindingEvent::Declined { executor_id: decliner, .. }) if decliner == executor_id
        );
        entry.bound_memory_charge =
            memory_charge_bytes.map(|bytes| (executor_id.to_owned(), generation, bytes));
        entry.state = EntryState::Offered {
            executor_id: executor_id.to_string(),
            generation,
            at_unix_ms: now_unix_ms,
        };
        entry.push_binding(BindingEvent::Offered {
            executor_id: executor_id.to_string(),
            executor_name: executor_name.to_string(),
            generation,
            at_unix_ms: now_unix_ms,
        });
        if reasks_last_decliner {
            entry.reoffer = Some(PendingReoffer {
                executor_id: executor_id.to_string(),
                generation,
                at_unix_ms: now_unix_ms,
            });
            return true;
        }
        let row = journal_row(
            entry,
            "offered",
            Some((executor_id, generation)),
            None,
            now_unix_ms,
        );
        drop(state);
        self.journal(vec![row]);
        true
    }

    pub(crate) fn is_unclaimed(&self, identity: &RequestIdentity) -> bool {
        self.with_entry_by_identity(identity, QueueEntry::is_unclaimed)
            .unwrap_or_default()
    }

    pub fn reserve_queued_withdrawal(&self, identity: &RequestIdentity) -> Option<EntryId> {
        let mut state = self.entries.lock().unwrap();
        let id = state.by_identity.get(identity)?.clone();
        let entry = state.entries.get(&id)?;
        if !entry.is_unclaimed() || state.queued_withdrawals.contains_key(&id) {
            return None;
        }
        state.queued_withdrawals.insert(id.clone(), None);
        Some(id)
    }

    pub fn finish_queued_withdrawal(
        &self,
        id: &str,
        now_unix_ms: u64,
    ) -> Option<(String, u64, ClaimVerdict)> {
        let mut state = self.entries.lock().unwrap();
        let offered = state.queued_withdrawals.remove(id)??;
        let EntryState::Offered {
            ref executor_id,
            generation,
            ..
        } = offered
        else {
            unreachable!("only a matching offer can defer a claim");
        };
        let (verdict, rows) = match state.entries.get_mut(id) {
            Some(entry) if entry.state == offered => (
                ClaimVerdict::Granted,
                Self::accept_claim(entry, executor_id, generation, now_unix_ms),
            ),
            _ => (ClaimVerdict::Lost, Vec::new()),
        };
        drop(state);
        self.journal(rows);
        Some((executor_id.clone(), generation, verdict))
    }

    pub fn claim(
        &self,
        id: &str,
        executor_id: &str,
        generation: u64,
        now_unix_ms: u64,
    ) -> ClaimVerdict {
        let mut state = self.entries.lock().unwrap();
        let Some(entry) = state.entries.get_mut(id) else {
            return ClaimVerdict::Lost;
        };
        let offered_here = matches!(
            &entry.state,
            EntryState::Offered { executor_id: offered, generation: offered_generation, .. }
                if offered == executor_id && *offered_generation == generation
        );
        if !offered_here {
            return ClaimVerdict::Lost;
        }
        let offered = entry.state.clone();
        let wake = entry.wake.clone();
        if let Some(pending) = state.queued_withdrawals.get_mut(id) {
            *pending = Some(offered);
            wake.notify_waiters();
            return ClaimVerdict::Deferred;
        }
        let entry = state
            .entries
            .get_mut(id)
            .expect("matched offer is still live");
        let rows = Self::accept_claim(entry, executor_id, generation, now_unix_ms);
        drop(state);
        self.journal(rows);
        ClaimVerdict::Granted
    }

    fn accept_claim(
        entry: &mut QueueEntry,
        executor_id: &str,
        generation: u64,
        now_unix_ms: u64,
    ) -> Vec<QueueJournalRow> {
        entry.state = EntryState::Claimed {
            executor_id: executor_id.to_string(),
            generation,
            at_unix_ms: now_unix_ms,
        };
        entry.wake.notify_waiters();
        entry.push_binding(BindingEvent::Claimed {
            executor_id: executor_id.to_string(),
            generation,
            at_unix_ms: now_unix_ms,
        });
        let mut rows = Vec::new();
        entry.flush_reoffer(&mut rows);
        rows.push(journal_row(
            entry,
            "claimed",
            Some((executor_id, generation)),
            None,
            now_unix_ms,
        ));
        rows
    }

    #[allow(clippy::too_many_arguments)]
    pub fn decline(
        &self,
        id: &str,
        executor_id: &str,
        generation: u64,
        reason: DeclineReason,
        detail: Option<String>,
        disk: Option<DiskDecline>,
        now_unix_ms: u64,
    ) -> DeclineRecord {
        self.decline_matching(
            id,
            executor_id,
            generation,
            None,
            reason,
            detail,
            disk,
            now_unix_ms,
        )
    }

    pub fn expire_offer(
        &self,
        id: &str,
        executor_id: &str,
        generation: u64,
        offered_at_unix_ms: u64,
        detail: String,
        now_unix_ms: u64,
    ) -> DeclineRecord {
        self.decline_matching(
            id,
            executor_id,
            generation,
            Some(offered_at_unix_ms),
            DeclineReason::Unknown,
            Some(detail),
            None,
            now_unix_ms,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn decline_matching(
        &self,
        id: &str,
        executor_id: &str,
        generation: u64,
        offered_at_unix_ms: Option<u64>,
        reason: DeclineReason,
        detail: Option<String>,
        disk: Option<DiskDecline>,
        now_unix_ms: u64,
    ) -> DeclineRecord {
        let mut state = self.entries.lock().unwrap();
        let Some(entry) = state.entries.get(id) else {
            return DeclineRecord::Stale;
        };
        if state.has_deferred_claim(id, entry) {
            return DeclineRecord::Stale;
        }
        let entry = state.entries.get_mut(id).expect("offer is still live");
        if !matches!(
            &entry.state,
            EntryState::Offered {
                executor_id: offered,
                generation: offered_generation,
                at_unix_ms,
            } if offered == executor_id
                && *offered_generation == generation
                && offered_at_unix_ms.is_none_or(|offered_at| *at_unix_ms == offered_at)
        ) {
            return DeclineRecord::Stale;
        }
        let repeat = entry
            .declined_reasons
            .iter()
            .any(|(decliner, earlier)| decliner == executor_id && *earlier == reason);
        entry.state = EntryState::Queued;
        entry.wake.notify_waiters();
        entry.declined.insert(
            executor_id.to_string(),
            EntryDecline {
                generation,
                reason,
                detail: detail.clone(),
                disk,
                at_unix_ms: now_unix_ms,
                room_seq: None,
            },
        );
        let tail = entry.chain.len().saturating_sub(2);
        let folds = entry.reoffer.is_some()
            && matches!(
                &entry.chain[tail..],
                [BindingEvent::Declined { reason: previous, .. }, BindingEvent::Offered { .. }]
                    if *previous == reason
            );
        if folds {
            entry.chain.pop();
            entry.reoffer = None;
            if let Some(BindingEvent::Declined {
                detail: previous_detail,
                disk: previous_disk,
                at_unix_ms: previous_at,
                ..
            }) = entry.chain.last_mut()
            {
                *previous_detail = detail;
                *previous_disk = disk;
                *previous_at = now_unix_ms;
            }
            return DeclineRecord::Recorded { repeat: true };
        }
        entry.push_binding(BindingEvent::Declined {
            executor_id: executor_id.to_string(),
            reason,
            detail: detail.clone(),
            disk,
            at_unix_ms: now_unix_ms,
        });
        let detail = match (detail, disk.as_ref()) {
            (detail, Some(disk)) => Some(format!(
                "{}{}",
                detail
                    .map(|detail| format!("{detail}; "))
                    .unwrap_or_default(),
                disk_decline_summary(disk)
            )),
            (detail, None) => detail,
        };
        let mut rows = Vec::new();
        entry.flush_reoffer(&mut rows);
        rows.push(journal_row(
            entry,
            "queued",
            Some((executor_id, generation)),
            Some((reason, detail)),
            now_unix_ms,
        ));
        drop(state);
        self.journal(rows);
        DeclineRecord::Recorded { repeat }
    }

    pub fn room_taken_first_on(
        &self,
        identity: &RequestIdentity,
        generations: &HashMap<String, u64>,
        now_unix_ms: u64,
        precedence: &CadencePrecedence,
    ) -> Vec<String> {
        if !precedence.contains_key(identity) {
            return Vec::new();
        }
        let state = self.entries.lock().unwrap();
        let Some(entry) = state
            .by_identity
            .get(identity)
            .and_then(|id| state.entries.get(id))
        else {
            return Vec::new();
        };
        if !entry.seat.stands(now_unix_ms) {
            return Vec::new();
        }
        let mut machines: Vec<String> = generations
            .iter()
            .filter(|(executor_id, generation)| {
                entry.in_room_line(executor_id, **generation, now_unix_ms)
            })
            .map(|(executor_id, _)| executor_id.clone())
            .collect();
        machines.sort();
        machines
    }

    pub fn room_line(
        &self,
        executor_id: &str,
        generation: u64,
        now_unix_ms: u64,
        precedence: &CadencePrecedence,
    ) -> RoomLine {
        let state = self.entries.lock().unwrap();
        let holders = Self::room_holders(&state, executor_id, generation, now_unix_ms, precedence);
        if holders.is_empty() {
            return RoomLine::default();
        }
        let behind = state
            .entries
            .values()
            .filter(|entry| !matches!(entry.state, EntryState::Claimed { .. }))
            .filter(|entry| {
                entry.latest_placement.as_ref().is_some_and(|decision| {
                    matches!(decision.outcome, PlacementOutcome::Waiting { .. })
                        && decision.rejected.iter().any(|row| {
                            row.executor_id == executor_id
                                && matches!(
                                    row.reason,
                                    cairn_common::executor_protocol::PlacementRejectionReason::CadenceTurn { .. }
                                )
                        })
                })
            })
            .count();
        RoomLine { holders, behind }
    }

    fn room_holders(
        state: &QueueState,
        executor_id: &str,
        generation: u64,
        now_unix_ms: u64,
        precedence: &CadencePrecedence,
    ) -> Vec<CadenceAhead> {
        let mut holders: Vec<_> = state
            .entries
            .values()
            .filter_map(|entry| {
                let key = precedence.get(&entry.identity())?;
                (entry.seat.stands(now_unix_ms)
                    && entry.in_room_line(executor_id, generation, now_unix_ms))
                .then(|| (entry.line_rank(now_unix_ms), entry, key))
            })
            .collect();
        holders.sort_by(|(left, _, _), (right, _, _)| right.cmp(left));
        holders
            .into_iter()
            .map(|(_, entry, key)| CadenceAhead {
                request_id: entry.request.request_id.clone(),
                waiting_since_unix_ms: entry.queued_at_unix_ms,
                key: key.clone(),
            })
            .collect()
    }
}

impl ExecutionQueue {
    pub fn settle(
        &self,
        identity: &RequestIdentity,
        bound_to: Option<(&str, u64)>,
        terminal: TerminalState,
        outcome: CellOutcome,
        now_unix_ms: u64,
    ) -> bool {
        let mut state = self.entries.lock().unwrap();
        let Some(id) = state.by_identity.get(identity).cloned() else {
            return false;
        };
        if let Some((executor_id, generation)) = bound_to {
            let entry = &state.entries[&id];
            if entry.state.executor_id() != Some(executor_id)
                || entry.state.generation() != Some(generation)
            {
                return false;
            }
        }
        state.by_identity.remove(identity);
        let Some(mut entry) = state.entries.remove(&id) else {
            return false;
        };
        let bound = entry.state.executor_id().map(|executor| {
            (
                executor.to_string(),
                entry.state.generation().unwrap_or_default(),
            )
        });
        let mut rows = Vec::new();
        entry.flush_reoffer(&mut rows);
        entry.flush_placement(&mut rows);
        rows.push(journal_row(
            &mut entry,
            terminal.name(),
            bound
                .as_ref()
                .map(|(executor, generation)| (executor.as_str(), *generation)),
            None,
            now_unix_ms,
        ));
        if let Some(bound) = bound {
            state.settled.record(identity.clone(), bound);
        }
        drop(state);
        entry.wake.notify_waiters();
        entry.answer(outcome);
        self.journal(rows);
        true
    }

    pub fn take(
        &self,
        identity: &RequestIdentity,
        terminal: TerminalState,
        now_unix_ms: u64,
    ) -> Option<QueueEntry> {
        self.take_with_detail(identity, terminal, None, now_unix_ms)
    }

    pub fn withdraw(
        &self,
        identity: &RequestIdentity,
        cause: String,
        now_unix_ms: u64,
    ) -> Option<QueueEntry> {
        self.take_with_detail(identity, TerminalState::Cancelled, Some(cause), now_unix_ms)
    }

    fn take_with_detail(
        &self,
        identity: &RequestIdentity,
        terminal: TerminalState,
        detail: Option<String>,
        now_unix_ms: u64,
    ) -> Option<QueueEntry> {
        let mut state = self.entries.lock().unwrap();
        let id = state.by_identity.remove(identity)?;
        let mut entry = state.entries.remove(&id)?;
        let bound = entry.state.executor_id().map(|executor| {
            (
                executor.to_string(),
                entry.state.generation().unwrap_or_default(),
            )
        });
        let mut rows = Vec::new();
        entry.flush_reoffer(&mut rows);
        entry.flush_placement(&mut rows);
        let mut row = journal_row(
            &mut entry,
            terminal.name(),
            bound
                .as_ref()
                .map(|(executor, generation)| (executor.as_str(), *generation)),
            None,
            now_unix_ms,
        );
        row.detail = detail;
        rows.push(row);
        drop(state);
        entry.wake.notify_waiters();
        self.journal(rows);
        Some(entry)
    }

    pub fn end_generation(
        &self,
        executor_id: &str,
        generation: u64,
        cause: GenerationEndCause,
        diagnostic: &str,
        now_unix_ms: u64,
    ) -> GenerationEndSweep {
        let mut sweep = GenerationEndSweep::default();
        let mut rows = Vec::new();
        let mut answered: Vec<RequestIdentity> = Vec::new();
        let mut state = self.entries.lock().unwrap();
        let ids: Vec<EntryId> = state
            .entries
            .values()
            .filter(|entry| {
                entry.state.executor_id() == Some(executor_id)
                    && entry.state.generation() == Some(generation)
            })
            .map(|entry| entry.id.clone())
            .collect();
        for id in ids {
            let entry = state.entries.get_mut(&id).expect("entry just listed");
            entry.flush_reoffer(&mut rows);
            entry.push_binding(BindingEvent::GenerationEnded {
                executor_id: executor_id.to_string(),
                generation,
                at_unix_ms: now_unix_ms,
            });
            entry.wake.notify_waiters();
            let claimed = matches!(entry.state, EntryState::Claimed { .. });
            if !claimed {
                entry.state = EntryState::Queued;
                rows.push(journal_row(
                    entry,
                    "queued",
                    Some((executor_id, generation)),
                    None,
                    now_unix_ms,
                ));
                sweep.released_offers.push(id);
                continue;
            }
            match cause {
                GenerationEndCause::LinkGap => sweep.held_claims.push(entry.identity()),
                GenerationEndCause::MachineGone if entry.request.placement_mobility.may_spill() => {
                    entry.state = EntryState::Queued;
                    entry.declined.insert(
                        executor_id.to_string(),
                        EntryDecline {
                            generation,
                            reason: DeclineReason::Unknown,
                            detail: Some(format!(
                                "the link to {executor_id} ended while this work was claimed there: {diagnostic}"
                            )),
                            disk: None,
                            at_unix_ms: now_unix_ms,
                            room_seq: None,
                        },
                    );
                    rows.push(journal_row(
                        entry,
                        "queued",
                        Some((executor_id, generation)),
                        None,
                        now_unix_ms,
                    ));
                    sweep.requeued_claims.push(id);
                }
                GenerationEndCause::MachineGone | GenerationEndCause::RunnerStopping { .. } => {
                    let terminal = match cause {
                        GenerationEndCause::RunnerStopping { .. } => TerminalState::Cancelled,
                        _ => TerminalState::Completed,
                    };
                    entry.flush_placement(&mut rows);
                    let mut row = journal_row(
                        entry,
                        terminal.name(),
                        Some((executor_id, generation)),
                        None,
                        now_unix_ms,
                    );
                    row.detail = Some(diagnostic.to_string());
                    rows.push(row);
                    answered.push(entry.identity());
                }
            }
        }
        for identity in answered {
            state
                .settled
                .record(identity.clone(), (executor_id.to_string(), generation));
            if let Some(id) = state.by_identity.remove(&identity) {
                if let Some(mut entry) = state.entries.remove(&id) {
                    entry.answer(match cause {
                        GenerationEndCause::RunnerStopping { stopped_at_unix_ms } => {
                            crate::placement_record::runner_stopping(
                                stopped_at_unix_ms,
                                diagnostic.to_string(),
                            )
                        }
                        _ => crate::placement_record::executor_unavailable(format!(
                            "executor {executor_id} (generation {generation}): {diagnostic}"
                        )),
                    });
                }
            }
            sweep.failed_claims.push(identity);
        }
        drop(state);
        self.journal(rows);
        sweep
    }

    pub fn rebind(
        &self,
        executor_id: &str,
        generation: u64,
    ) -> HashMap<RequestIdentity, HeldClaim> {
        let mut state = self.entries.lock().unwrap();
        let mut carried = HashMap::new();
        for entry in state.entries.values_mut() {
            let EntryState::Claimed {
                executor_id: bound,
                generation: bound_generation,
                at_unix_ms,
            } = entry.state.clone()
            else {
                continue;
            };
            if bound != executor_id || bound_generation == generation {
                continue;
            }
            entry.state = EntryState::Claimed {
                executor_id: bound,
                generation,
                at_unix_ms,
            };
            entry.wake.notify_waiters();
            carried.insert(
                entry.identity(),
                HeldClaim {
                    claimed_at_unix_ms: at_unix_ms,
                    lost_generation: bound_generation,
                },
            );
        }
        carried
    }

    pub fn identities_bound_to(&self, executor_id: &str) -> Vec<RequestIdentity> {
        let state = self.entries.lock().unwrap();
        state
            .entries
            .values()
            .filter(|entry| entry.state.executor_id() == Some(executor_id))
            .map(QueueEntry::identity)
            .collect()
    }

    pub fn fail_claims_for(&self, executor_id: &str, diagnostic: &str, now_unix_ms: u64) {
        for identity in self.identities_bound_to(executor_id) {
            let named = match self.binding_of(&identity) {
                Some((_, generation)) => {
                    format!("executor {executor_id} (generation {generation}): {diagnostic}")
                }
                None => format!("executor {executor_id}: {diagnostic}"),
            };
            self.settle(
                &identity,
                None,
                TerminalState::Completed,
                crate::placement_record::executor_unavailable(named),
                now_unix_ms,
            );
        }
    }

    fn journal(&self, rows: QueueJournalBatch) {
        if rows.is_empty() {
            return;
        }
        let sender = self.journal.lock().unwrap().clone();
        let Some(sender) = sender else { return };
        if let Err(error) = sender.send(rows) {
            *self.journal_error.lock().unwrap() = Some(format!(
                "execution queue journal is not being drained: {error}"
            ));
        }
    }
}

pub fn closure_detail(closure: &cairn_common::executor_protocol::RoomClosure) -> String {
    match &closure.detail {
        Some(detail) => format!("{:?} room closed: {detail}", closure.scope),
        None => format!(
            "{:?} room closed: {}",
            closure.scope,
            serde_json::to_string(&closure.conditions).unwrap_or_default()
        ),
    }
}

fn current_state_row(entry: &mut QueueEntry, now_unix_ms: u64) -> QueueJournalRow {
    let phase = entry.state.name();
    let binding = entry
        .state
        .executor_id()
        .map(str::to_owned)
        .zip(entry.state.generation());
    journal_row(
        entry,
        phase,
        binding
            .as_ref()
            .map(|(id, generation)| (id.as_str(), *generation)),
        None,
        now_unix_ms,
    )
}

fn journal_row(
    entry: &mut QueueEntry,
    state: &str,
    bound_to: Option<(&str, u64)>,
    decline: Option<(DeclineReason, Option<String>)>,
    now_unix_ms: u64,
) -> QueueJournalRow {
    let sequence = entry.journaled_rows;
    entry.journaled_rows += 1;
    QueueJournalRow {
        entry_id: entry.id.clone(),
        sequence,
        request_id: entry.request.request_id.clone(),
        attempt_id: entry.request.attempt_id.clone(),
        project_id: entry.request.project_id.clone(),
        state: state.to_string(),
        executor_id: bound_to.map(|(executor, _)| executor.to_string()),
        generation: bound_to.map(|(_, generation)| generation),
        decline_reason: decline
            .as_ref()
            .map(|(reason, _)| decline_reason_key(*reason)),
        detail: decline.and_then(|(_, detail)| detail),
        constraints_json: serde_json::json!({
            "selector": entry.request.executor,
            "projectId": entry.request.project_id,
            "repository": entry.request.repository.identity(),
            "pinnedExecutorId": entry.request.pinned_executor_id,
            "verdictPlatforms": entry.request.verdict_platforms,
            "mobility": entry.request.placement_mobility,
            "requiredPeerFeatures": entry.request.required_peer_features.iter().map(|feature| feature.name()).collect::<Vec<_>>(),
            "homeAffinity": entry.request.home_affinity.as_ref().map(|affinity| serde_json::json!({
                "previousExecutorId": affinity.previous_executor_id,
            })),
        })
        .to_string(),
        scoring_json: serde_json::json!({
            "placement_replay_schema_version": PLACEMENT_REPLAY_SCHEMA_VERSION,
            "peer_protocol_basis": cairn_common::executor_protocol::EXECUTOR_PROTOCOL_VERSION,
            "affinityKey": entry.request.affinity_key,
            "priority": entry.request.priority,
            "seat": entry.seat.describe(now_unix_ms),
            "structuredSeat": entry.seat,
            "seatSubscribers": entry.seat_subscribers,
            "reservation": entry.request.resource_reservation,
            "boundMemoryChargeBytes": bound_to.and_then(|(id, generation)| {
                entry.bound_memory_charge.as_ref()
                    .filter(|(bound, link, _)| id == bound && generation == *link)
                    .map(|(_, _, bytes)| *bytes)
            }),
            "workClass": entry.request.placement_work_class,
            "commandClass": entry.request.command_class,
            "waitingSinceUnixMs": entry.queued_at_unix_ms,
            "learnedEstimate": entry.request.learned_estimate,
            "standing": entry.seat.stands(now_unix_ms),
        })
        .to_string(),
        horizon_unix_ms: entry.horizon_unix_ms,
        created_at: now_unix_ms,
    }
}

// WHY: `placementDecision` stays the first key; the journal's reader selects
// decision rows by that prefix.
fn placement_row(entry: &mut QueueEntry, decision: &PlacementDecision) -> QueueJournalRow {
    let phase = entry.state.name();
    let binding = entry.state.executor_id().map(|executor_id| {
        (
            executor_id.to_string(),
            entry.state.generation().unwrap_or_default(),
        )
    });
    let mut row = journal_row(
        entry,
        phase,
        binding
            .as_ref()
            .map(|(id, generation)| (id.as_str(), *generation)),
        None,
        decision.decided_at_unix_ms,
    );
    #[derive(serde::Serialize)]
    #[serde(rename_all = "camelCase")]
    struct DecisionScoring<'a> {
        placement_decision: &'a PlacementDecision,
        #[serde(flatten)]
        entry_scoring: serde_json::Map<String, serde_json::Value>,
    }

    let mut entry_scoring: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(&row.scoring_json).expect("journal scoring is JSON");
    if entry.unchanged_evaluations > 0 {
        entry_scoring.insert(
            "unchangedEvaluations".into(),
            entry.unchanged_evaluations.into(),
        );
    }
    entry.unchanged_evaluations = 0;
    row.scoring_json = serde_json::to_string(&DecisionScoring {
        placement_decision: decision,
        entry_scoring,
    })
    .expect("journal scoring is JSON");
    row.detail = Some(match &decision.outcome {
        PlacementOutcome::Refused { diagnostic } | PlacementOutcome::Waiting { diagnostic } => {
            diagnostic.clone()
        }
        _ => "placement decision".into(),
    });
    row
}

pub fn disk_decline_summary(disk: &DiskDecline) -> String {
    let outlook = match disk.outlook {
        DiskReliefOutlook::InFlight => "a storage sweep is running and may relieve it".to_string(),
        DiskReliefOutlook::Relieved => {
            "the last pressure pass relieved the volume; this is new growth".to_string()
        }
        DiskReliefOutlook::Unrelieved { held_bytes } => format!(
            "the last pressure pass ran every permitted rung and fell short ({held_bytes} bytes held by policy); waiting here will not help"
        ),
        DiskReliefOutlook::CleanupFailed => {
            "the storage sweep failed and admission is latched".to_string()
        }
        DiskReliefOutlook::NotAttempted => "no pressure pass has run yet".to_string(),
        DiskReliefOutlook::Deferred => {
            "the last pressure pass yielded to arriving work; the next one continues it".to_string()
        }
    };
    format!(
        "disk {} bytes free against a {}-byte floor: {outlook}",
        disk.free_bytes, disk.floor_bytes
    )
}

// WHY: these spellings are the set the execution_queue CHECK constraint accepts.
fn decline_reason_key(reason: DeclineReason) -> String {
    match reason {
        DeclineReason::Capacity => "capacity",
        DeclineReason::Pressure => "pressure",
        DeclineReason::Disk => "disk",
        DeclineReason::Constraint => "constraint",
        DeclineReason::Unknown => "unknown",
        DeclineReason::ProjectProvisioning => "project_provisioning",
        DeclineReason::BuildVolumeAbsent => "build_volume_absent",
    }
    .to_string()
}

impl ExecutionQueue {
    pub fn take_settled_binding(&self, identity: &RequestIdentity) -> Option<(String, u64)> {
        self.entries.lock().unwrap().settled.take(identity)
    }

    pub fn record_placed_protocol(&self, identity: &RequestIdentity, protocol: u32) {
        let mut state = self.entries.lock().unwrap();
        let Some(id) = state.by_identity.get(identity).cloned() else {
            return;
        };
        if let Some(entry) = state.entries.get_mut(&id) {
            entry.placed_protocol = Some(protocol);
        }
    }

    pub fn placed_protocol_of(&self, identity: &RequestIdentity) -> Option<u32> {
        self.with_entry_by_identity(identity, |entry| entry.placed_protocol)
            .flatten()
    }

    pub fn binding_of(&self, identity: &RequestIdentity) -> Option<(String, u64)> {
        self.with_entry_by_identity(identity, |entry| {
            Some((
                entry.state.executor_id()?.to_string(),
                entry.state.generation()?,
            ))
        })
        .flatten()
    }

    pub fn claim_binding_of(&self, identity: &RequestIdentity) -> Option<(String, u64)> {
        self.with_entry_by_identity(identity, |entry| match &entry.state {
            EntryState::Claimed {
                executor_id,
                generation,
                ..
            } => Some((executor_id.clone(), *generation)),
            _ => None,
        })
        .flatten()
    }

    pub fn bindings_for_job(
        &self,
        job_id: &str,
        ends: impl Fn(CellPriority) -> bool,
    ) -> Vec<(RequestIdentity, String, u64)> {
        let state = self.entries.lock().unwrap();
        state
            .entries
            .values()
            .filter(|entry| entry.requesting_job_id.as_deref() == Some(job_id))
            .filter(|entry| ends(entry.request.priority))
            .filter_map(|entry| {
                Some((
                    entry.identity(),
                    entry.state.executor_id()?.to_string(),
                    entry.state.generation()?,
                ))
            })
            .collect()
    }

    pub fn claimed_binding_of(&self, identity: &RequestIdentity) -> Option<(String, u64)> {
        self.with_entry_by_identity(identity, |entry| match &entry.state {
            EntryState::Claimed {
                executor_id,
                generation,
                ..
            } => Some((executor_id.clone(), *generation)),
            _ => None,
        })
        .flatten()
    }

    pub fn identities_on_generation(
        &self,
        executor_id: &str,
        generation: u64,
    ) -> Vec<RequestIdentity> {
        let state = self.entries.lock().unwrap();
        state
            .entries
            .values()
            .filter(|entry| {
                entry.state.executor_id() == Some(executor_id)
                    && entry.state.generation() == Some(generation)
            })
            .map(QueueEntry::identity)
            .collect()
    }

    pub fn waiting_request_ids(
        &self,
        executor_id: &str,
        generation: u64,
        reserved: &[EntryId],
    ) -> Vec<String> {
        let state = self.entries.lock().unwrap();
        state
            .entries
            .values()
            .filter(|entry| {
                let bound = entry.state.executor_id() == Some(executor_id)
                    && entry.state.generation() == Some(generation);
                let held = entry.state == EntryState::Queued && reserved.contains(&entry.id);
                (bound || held)
                    && entry
                        .waiter
                        .as_ref()
                        .is_some_and(|waiter| !waiter.is_closed())
            })
            .map(|entry| entry.request.request_id.clone())
            .collect()
    }

    pub fn waiting_rows(&self) -> Vec<QueuedCellRequest> {
        let state = self.entries.lock().unwrap();
        state
            .entries
            .values()
            .filter(|entry| !matches!(entry.state, EntryState::Claimed { .. }))
            .map(|entry| {
                let request = &entry.request;
                QueuedCellRequest {
                    admission_kind: entry.admission_kind,
                    executor_id: entry.state.executor_id().unwrap_or_default().to_string(),
                    request_id: request.request_id.clone(),
                    attempt_id: request.attempt_id.clone(),
                    project_id: request.project_id.clone(),
                    command: request.command.clone(),
                    command_class: request.command_class,
                    owner: request.owner.clone(),
                    priority: request.priority,
                    effective_priority: None,
                    requesting_job_id: entry.requesting_job_id.clone(),
                    affinity_key: request.affinity_key.clone(),
                    command_resource_identity: request.command_resource_identity.clone(),
                    queued_at_unix_ms: entry.queued_at_unix_ms,
                    resource_reservation: request.resource_reservation.clone(),
                    learned_estimate: request.learned_estimate.clone(),
                    subscriber_count: 1,
                    substrate_hold: None,
                    placement: entry
                        .latest_placement
                        .as_ref()
                        .map(crate::placement_record::queued_placement_evidence),
                }
            })
            .collect()
    }

    pub fn note_decline_room(&self, id: &str, executor_id: &str, room_seq: u64) {
        let mut state = self.entries.lock().unwrap();
        if let Some(decline) = state
            .entries
            .get_mut(id)
            .and_then(|entry| entry.declined.get_mut(executor_id))
        {
            decline.room_seq = Some(room_seq);
        }
    }

    pub fn attempt_identity_of(&self, request_id: &str) -> Option<RequestIdentity> {
        self.entries
            .lock()
            .unwrap()
            .entries
            .values()
            .find(|entry| entry.request.request_id == request_id)
            .map(QueueEntry::identity)
    }

    pub fn attempt_binding_of(&self, request_id: &str) -> Option<(String, String, u64)> {
        let state = self.entries.lock().unwrap();
        state.entries.values().find_map(|entry| {
            (entry.request.request_id == request_id).then(|| {
                Some((
                    entry.request.attempt_id.clone(),
                    entry.state.executor_id()?.to_string(),
                    entry.state.generation()?,
                ))
            })?
        })
    }

    pub fn work_class_of(
        &self,
        request_id: &str,
    ) -> Option<cairn_common::executor_protocol::PlacementWorkClass> {
        let state = self.entries.lock().unwrap();
        state
            .entries
            .values()
            .find(|entry| entry.request.request_id == request_id)
            .map(|entry| entry.request.placement_work_class)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn len(&self) -> usize {
        self.entries.lock().unwrap().entries.len()
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn is_empty(&self) -> bool {
        self.entries.lock().unwrap().entries.is_empty()
    }
}

pub fn spawn_queue_journal(
    db: std::sync::Arc<cairn_core_base::storage::LocalDb>,
    runner_incarnation: String,
    queue: std::sync::Arc<ExecutionQueue>,
) {
    let (sender, mut receiver) = mpsc::unbounded_channel::<QueueJournalBatch>();
    queue.attach_journal(sender);
    // WHY: a strong ref would keep the sender alive, so dropping the fleet
    // could never close the channel and release the database.
    let queue = std::sync::Arc::downgrade(&queue);
    let on_spawn_failure = queue.clone();
    cairn_common::task::spawn_onto(
        tokio::runtime::Handle::try_current().ok().as_ref(),
        async move {
            let started = std::time::Instant::now();
            match expire_previous_incarnations(&db, &runner_incarnation).await {
                Ok(sweep) => log::info!(
                    "execution queue: closed {} previous runner incarnation(s), \
                     {} entr(ies) expired, in {} ms",
                    sweep.incarnations_closed,
                    sweep.entries_expired,
                    started.elapsed().as_millis()
                ),
                Err(error) => log::warn!("{error}"),
            }
            let mut ignored_total: u64 = 0;
            while let Some(batch) = receiver.recv().await {
                let incarnation = runner_incarnation.clone();
                let written = db
                .write(move |conn| {
                    let batch = batch.clone();
                    let incarnation = incarnation.clone();
                    Box::pin(async move {
                        let mut ignored = Vec::new();
                        for row in &batch {
                            let inserted = conn.execute(
                                "INSERT OR IGNORE INTO execution_queue(
                                     event_id, entry_id, sequence, runner_incarnation,
                                     request_id, attempt_id, project_id, state,
                                     executor_id, generation, decline_reason, detail,
                                     constraints_json, scoring_json, horizon_unix_ms, created_at)
                                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)",
                                (
                                    format!("{}:{}:{}", row.entry_id, row.state, row.sequence),
                                    row.entry_id.as_str(),
                                    row.sequence as i64,
                                    incarnation.as_str(),
                                    row.request_id.as_str(),
                                    row.attempt_id.as_str(),
                                    row.project_id.as_str(),
                                    row.state.as_str(),
                                    row.executor_id.as_deref(),
                                    row.generation.map(|generation| generation as i64),
                                    row.decline_reason.as_deref(),
                                    row.detail.as_deref(),
                                    row.constraints_json.as_str(),
                                    row.scoring_json.as_str(),
                                    row.horizon_unix_ms as i64,
                                    row.created_at as i64,
                                ),
                            )
                            .await?;
                            if inserted == 0 {
                                ignored.push(format!(
                                    "{}:{}:{}",
                                    row.entry_id, row.state, row.sequence
                                ));
                            }
                        }
                        Ok(ignored)
                    })
                })
                .await;
                let error = match written {
                    Ok(ignored) if ignored.is_empty() => None,
                    Ok(ignored) => {
                        ignored_total += ignored.len() as u64;
                        let error = format!(
                            "execution queue journal ignored {} row(s) already journaled \
                             under the same entry and sequence ({ignored_total} since start), \
                             first {}",
                            ignored.len(),
                            ignored[0]
                        );
                        log::warn!("{error}");
                        Some(error)
                    }
                    Err(error) => Some(format!("execution queue journal write failed: {error}")),
                };
                if let (Some(error), Some(queue)) = (error, queue.upgrade()) {
                    *queue.journal_error.lock().unwrap() = Some(error);
                }
            }
        },
        move || {
            if let Some(queue) = on_spawn_failure.upgrade() {
                *queue.journal_error.lock().unwrap() =
                    Some("execution queue journal runtime could not start".into());
            }
        },
    );
}

const NEXT_INCARNATION: &str = "SELECT runner_incarnation FROM execution_queue
     WHERE runner_incarnation > ?1
     ORDER BY runner_incarnation
     LIMIT 1";

const OPEN_ENTRIES_OF_INCARNATION: &str = "SELECT live.entry_id, live.sequence
     FROM execution_queue live
     WHERE live.runner_incarnation = ?1
       AND live.state IN ('queued', 'offered', 'claimed')
       AND NOT EXISTS (
           SELECT 1 FROM execution_queue newer
           WHERE newer.entry_id = live.entry_id AND newer.sequence > live.sequence)";

// WHY: examples/explain_queue_expiry.rs mirrors this statement.
const EXPIRE_ENTRY: &str = "INSERT OR IGNORE INTO execution_queue(
         event_id, entry_id, sequence, runner_incarnation,
         request_id, attempt_id, project_id, state,
         constraints_json, scoring_json, horizon_unix_ms, created_at, detail)
     SELECT
         live.entry_id || ':expired:restart',
         live.entry_id,
         live.sequence + 1,
         ?1,
         live.request_id,
         live.attempt_id,
         live.project_id,
         'expired',
         live.constraints_json,
         CASE WHEN (CASE WHEN json_valid(live.scoring_json)
                         THEN json_extract(live.scoring_json, '$.placement_replay_schema_version') END) = 3
              THEN json_remove(live.scoring_json, '$.placementDecision', '$.unchangedEvaluations',
                               '$.journalEvent', '$.memoryChargeBytesByExecutor', '$.boundMemoryChargeBytes')
              WHEN live.scoring_json LIKE '{\"placementDecision\":%' THEN '{}'
              ELSE live.scoring_json END,
         live.horizon_unix_ms,
         unixepoch() * 1000,
         'runner restarted'
     FROM execution_queue live
     WHERE live.entry_id = ?2
       AND live.sequence = ?3
       AND live.runner_incarnation != ?1
       AND live.state IN ('queued', 'offered', 'claimed')
       AND NOT EXISTS (
           SELECT 1 FROM execution_queue newer
           WHERE newer.entry_id = live.entry_id AND newer.sequence > live.sequence)";

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct IncarnationSweep {
    pub incarnations_closed: usize,
    pub entries_expired: u64,
}

pub async fn expire_previous_incarnations(
    db: &cairn_core_base::storage::LocalDb,
    runner_incarnation: &str,
) -> Result<IncarnationSweep, String> {
    use cairn_core_base::storage::RowExt;

    fn failed(error: impl std::fmt::Display) -> String {
        format!("closing a previous runner's queue entries failed: {error}")
    }

    let closed: std::collections::HashSet<String> = db
        .query_all(
            "SELECT runner_incarnation FROM execution_queue_closed_incarnations",
            (),
            |row| row.text(0),
        )
        .await
        .map_err(failed)?
        .into_iter()
        .collect();
    let mut sweep = IncarnationSweep::default();
    let mut after = String::new();
    while let Some(incarnation) = db
        .query_opt(NEXT_INCARNATION, (after.clone(),), |row| row.text(0))
        .await
        .map_err(failed)?
    {
        after.clone_from(&incarnation);
        if incarnation == runner_incarnation || closed.contains(&incarnation) {
            continue;
        }
        let open: Vec<(String, i64)> = db
            .query_all(OPEN_ENTRIES_OF_INCARNATION, (incarnation.clone(),), |row| {
                Ok((row.text(0)?, row.i64(1)?))
            })
            .await
            .map_err(failed)?;
        let closer = runner_incarnation.to_string();
        let expired = db
            .write(move |conn| {
                let open = open.clone();
                let incarnation = incarnation.clone();
                let closer = closer.clone();
                Box::pin(async move {
                    let mut expired = 0;
                    for (entry_id, sequence) in &open {
                        expired += conn
                            .execute(
                                EXPIRE_ENTRY,
                                (closer.as_str(), entry_id.as_str(), *sequence),
                            )
                            .await?;
                    }
                    conn.execute(
                        "INSERT OR IGNORE INTO execution_queue_closed_incarnations(
                             runner_incarnation, closed_by, expired_entries, closed_at)
                         VALUES (?1, ?2, ?3, unixepoch() * 1000)",
                        (incarnation.as_str(), closer.as_str(), expired as i64),
                    )
                    .await?;
                    Ok(expired)
                })
            })
            .await
            .map_err(failed)?;
        sweep.incarnations_closed += 1;
        sweep.entries_expired += expired;
    }
    let receipt_only: Vec<String> = db
        .query_all(
            "SELECT DISTINCT r.incarnation FROM execution_outputs o
              JOIN run_batch_requests r ON r.request_id = o.request_id
             WHERE o.request_id IS NOT NULL AND o.capture = 'capturing' AND o.pinned = 0
               AND o.writer_attempt IS NULL AND r.attempt_id IS NULL
               AND r.first_process_dispatch_ms IS NULL AND r.ended_ms IS NULL
               AND r.incarnation <> ?1
               AND NOT EXISTS (
                   SELECT 1 FROM execution_queue_closed_incarnations c
                    WHERE c.runner_incarnation = r.incarnation
               )",
            [runner_incarnation.to_string()],
            |row| row.text(0),
        )
        .await
        .map_err(failed)?;
    for previous in receipt_only {
        sweep.incarnations_closed += db
            .execute(
                "INSERT OR IGNORE INTO execution_queue_closed_incarnations(
                     runner_incarnation, closed_by, expired_entries, closed_at)
                 VALUES (?1, ?2, 0, unixepoch() * 1000)",
                (previous, runner_incarnation.to_string()),
            )
            .await
            .map_err(failed)? as usize;
    }
    Ok(sweep)
}

#[cfg(any(test, feature = "test-utils"))]
pub mod tests {
    use super::*;
    use cairn_common::executor_protocol::{
        CellCommandClass, MutationPolicy, PlacementMobility, PlacementWorkClass, RepositoryLocator,
    };
    use cairn_common::wire_vocabulary::CellPriority;
    #[cfg(test)]
    use cairn_core_base::storage::RowExt;

    #[cfg(test)]
    async fn seed_incarnation(
        db: &cairn_core_base::storage::LocalDb,
        incarnation: &str,
        entries: usize,
        open_every: usize,
    ) {
        let mut rows = Vec::with_capacity(entries * 3);
        for entry in 0..entries {
            let entry_id = format!("{incarnation}-entry-{entry}");
            let last = if entry % open_every == 0 {
                "claimed"
            } else {
                "completed"
            };
            for (sequence, state) in ["queued", "offered", last].into_iter().enumerate() {
                rows.push(format!(
                    "('{entry_id}:{state}:{sequence}', '{entry_id}', {sequence}, \
                     '{incarnation}', 'request-{entry}', 'attempt', 'p', '{state}', \
                     '{{}}', '{{}}', 0, {sequence})"
                ));
            }
        }
        for chunk in rows.chunks(500) {
            db.execute(
                format!(
                    "INSERT INTO execution_queue(
                         event_id, entry_id, sequence, runner_incarnation, request_id,
                         attempt_id, project_id, state, constraints_json, scoring_json,
                         horizon_unix_ms, created_at)
                     VALUES {}",
                    chunk.join(", ")
                ),
                (),
            )
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    async fn a_start_closes_exactly_the_entries_earlier_incarnations_left_open() {
        let db = cairn_core_base::storage::migrated_test_db("queue_expiry_semantics.db").await;
        seed_incarnation(&db, "runner-1", 4, 2).await;
        seed_incarnation(&db, "runner-2", 3, 3).await;
        seed_incarnation(&db, "runner-3", 2, 1).await;

        db.execute(
            "INSERT INTO execution_queue(
                 event_id, entry_id, sequence, runner_incarnation, request_id, attempt_id,
                 project_id, state, constraints_json, scoring_json, horizon_unix_ms,
                 created_at, detail)
             VALUES ('runner-1-entry-2:expired:restart', 'runner-1-entry-2', 3, 'runner-2',
                     'request-2', 'attempt', 'p', 'expired', '{}', '{}', 0, 3,
                     'runner restarted')",
            (),
        )
        .await
        .unwrap();

        let sweep = expire_previous_incarnations(&db, "runner-3").await.unwrap();
        assert_eq!(
            sweep,
            IncarnationSweep {
                incarnations_closed: 2,
                entries_expired: 2,
            }
        );
        let expired_by_this_start = db
            .query_all(
                "SELECT event_id, entry_id, sequence, request_id, detail
                 FROM execution_queue
                 WHERE state = 'expired' AND runner_incarnation = 'runner-3'
                 ORDER BY entry_id",
                (),
                |row| {
                    Ok((
                        row.text(0)?,
                        row.text(1)?,
                        row.i64(2)?,
                        row.text(3)?,
                        row.text(4)?,
                    ))
                },
            )
            .await
            .unwrap();
        let expiry = |entry: &str, request: &str| {
            (
                format!("{entry}:expired:restart"),
                entry.to_string(),
                3,
                request.to_string(),
                "runner restarted".to_string(),
            )
        };
        assert_eq!(
            expired_by_this_start,
            vec![
                expiry("runner-1-entry-0", "request-0"),
                expiry("runner-2-entry-0", "request-0"),
            ]
        );
        let closed = || async {
            db.query_all(
                "SELECT runner_incarnation, closed_by, expired_entries
                 FROM execution_queue_closed_incarnations ORDER BY runner_incarnation",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?)),
            )
            .await
            .unwrap()
        };
        let marker = |of: &str, by: &str, expired: i64| (of.to_string(), by.to_string(), expired);
        assert_eq!(
            closed().await,
            vec![
                marker("runner-1", "runner-3", 1),
                marker("runner-2", "runner-3", 1),
            ]
        );

        assert_eq!(
            expire_previous_incarnations(&db, "runner-3").await.unwrap(),
            IncarnationSweep::default()
        );
        assert_eq!(
            expire_previous_incarnations(&db, "runner-4").await.unwrap(),
            IncarnationSweep {
                incarnations_closed: 1,
                entries_expired: 2,
            }
        );
        assert_eq!(
            closed().await.last(),
            Some(&marker("runner-3", "runner-4", 2))
        );
    }

    #[tokio::test]
    async fn restart_expiry_keeps_entry_inputs_without_copying_the_decision() {
        let db = cairn_core_base::storage::migrated_test_db("queue_expiry_snapshot.db").await;
        db.execute(
            "INSERT INTO execution_queue(
                 event_id, entry_id, sequence, runner_incarnation, request_id, attempt_id,
                 project_id, state, constraints_json, scoring_json, horizon_unix_ms, created_at)
             VALUES ('decided:0', 'decided', 0, 'runner-1', 'request-d', 'attempt', 'p',
                     'queued', '{}', '{\"placementDecision\":{\"requestId\":\"request-d\"}}', 0, 1),
                    ('stated:0', 'stated', 0, 'runner-1', 'request-s', 'attempt', 'p',
                     'offered', '{}', '{\"priority\":\"reviewCheck\"}', 0, 1),
                    ('v3:0', 'v3', 0, 'runner-1', 'request-v3', 'attempt', 'p',
                     'claimed', '{}', '{\"placementDecision\":{},\"placement_replay_schema_version\":3,\"waitingSinceUnixMs\":1,\"structuredSeat\":{\"variant\":\"Ordinary\"}}', 0, 2)",
            (),
        )
        .await
        .unwrap();
        let sweep = expire_previous_incarnations(&db, "runner-2").await.unwrap();
        assert_eq!(sweep.entries_expired, 3);
        let expired = db
            .query_all(
                "SELECT entry_id, scoring_json FROM execution_queue
                 WHERE state = 'expired' ORDER BY entry_id",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(
            expired,
            vec![
                ("decided".to_string(), "{}".to_string()),
                (
                    "stated".to_string(),
                    "{\"priority\":\"reviewCheck\"}".to_string()
                ),
                (
                    "v3".to_string(),
                    "{\"placement_replay_schema_version\":3,\"waitingSinceUnixMs\":1,\"structuredSeat\":{\"variant\":\"Ordinary\"}}".to_string()
                ),
            ]
        );
    }

    #[tokio::test]
    async fn a_sweep_finds_outside_any_write_and_writes_once_per_incarnation() {
        let db = cairn_core_base::storage::migrated_test_db("queue_expiry_writes.db").await;
        seed_incarnation(&db, "runner-1", 20, 5).await;
        seed_incarnation(&db, "runner-2", 10, 5).await;
        seed_incarnation(&db, "runner-3", 10, 100).await;

        let before = db.write_transaction_count();
        let sweep = expire_previous_incarnations(&db, "runner-4").await.unwrap();
        assert_eq!(
            sweep,
            IncarnationSweep {
                incarnations_closed: 3,
                entries_expired: 7,
            }
        );
        assert_eq!(db.write_transaction_count() - before, 3);
        assert_eq!(db.live_connections(), 0);

        let before = db.write_transaction_count();
        assert_eq!(
            expire_previous_incarnations(&db, "runner-4").await.unwrap(),
            IncarnationSweep::default()
        );
        assert_eq!(db.write_transaction_count(), before);
    }

    #[test]
    fn retracting_a_runner_vetoed_offer_does_not_invent_a_machine_decline() {
        let queue = ExecutionQueue::default();
        let (id, _waiter) = enqueue(&queue, "batch", PlacementMobility::SpillEligible);
        assert!(queue.offer(&id, "machine", "name", 1, 2));
        queue.retract_unsent_offer(&id, "machine", 1, "runtime drain", 3);
        queue
            .with_entry(&id, |entry| {
                assert_eq!(entry.state, EntryState::Queued);
                assert!(entry.declined.is_empty());
            })
            .unwrap();
        assert!(queue.offer(&id, "machine", "name", 1, 4));
    }

    #[test]
    fn admission_decision_roundtrips_through_existing_journal_with_stable_identities() {
        use cairn_common::executor_protocol::{
            DrainBlocker, PlacementRejection, PlacementRejectionReason,
        };
        let queue = ExecutionQueue::default();
        let (sender, mut receiver) = mpsc::unbounded_channel();
        queue.attach_journal(sender);
        let mut rich_request = request("stable-batch", PlacementMobility::SpillEligible);
        rich_request.home_affinity = Some(cairn_common::executor_protocol::HomeAffinity {
            runner_os: "linux".into(),
            previous_executor_id: Some("previous-machine".into()),
        });
        rich_request.learned_estimate =
            Some(cairn_common::executor_protocol::LearnedResourceEstimate {
                sample_count: 7,
                upper_duration_ms: Some(123),
                ..Default::default()
            });
        rich_request.waiting_since_unix_ms = 500;
        let (_entry, _waiter) = queue
            .enqueue(
                NewEntry {
                    request: rich_request.clone(),
                    admission_kind: CellAdmissionKind::Command,
                    interactive: false,
                    execution_residency: None,
                    hosted_work: None,
                    seat: Seat::cadence(0),
                },
                100,
            )
            .unwrap();
        let queued = receiver.try_recv().unwrap();
        let constraints: serde_json::Value =
            serde_json::from_str(&queued[0].constraints_json).unwrap();
        let scoring: serde_json::Value = serde_json::from_str(&queued[0].scoring_json).unwrap();
        assert_eq!(constraints["requiredPeerFeatures"], serde_json::json!([]));
        assert_eq!(
            constraints["homeAffinity"]["previousExecutorId"],
            "previous-machine"
        );
        assert_eq!(
            scoring["workClass"],
            serde_json::to_value(rich_request.placement_work_class).unwrap()
        );
        assert_eq!(
            scoring["commandClass"],
            serde_json::to_value(rich_request.command_class).unwrap()
        );
        assert_eq!(scoring["waitingSinceUnixMs"], 100);
        assert_eq!(scoring["learnedEstimate"]["sampleCount"], 7);
        assert_eq!(scoring["learnedEstimate"]["upperDurationMs"], 123);
        assert_eq!(scoring["standing"], true);
        assert_eq!(scoring["placement_replay_schema_version"], 3);
        assert!(scoring.get("processEvidenceByExecutor").is_none());
        assert!(scoring.get("hardKeyFactsByExecutor").is_none());
        let evidence = crate::process_evidence::ProcessEvidence {
            unmeasured_compile: true,
            slot_tree: Some(crate::process_evidence::SlotTree {
                jobs: 8,
                tree_bytes: 1234,
            }),
            ..Default::default()
        };
        let replay_input = |process_evidence| crate::placement_record::PlacementReplayInputs {
            process_evidence,
            hard_key: crate::placement_facts::HardKeyFacts {
                total_bytes: Some(64 << 30),
                standing_bytes: Some(8 << 30),
                memory_budget_bytes: Some(48 << 30),
                bound_bytes: None,
                context: "device:machine".into(),
                kernel_kills: true,
                cargo_jobs: None,
                memory_brake: None,
                memory_fit_demand_bytes: Some(1234),
                memory_fit_floor_bytes: None,
            },
        };
        let mut survey = std::collections::BTreeMap::from([
            ("machine-a".to_string(), replay_input(evidence.clone())),
            ("machine-b".to_string(), replay_input(Default::default())),
        ]);
        for index in 2..12 {
            survey.insert(
                format!("machine-{index:02}"),
                replay_input(evidence.clone()),
            );
        }
        queue.record_process_evidence(&rich_request, &survey, 101);
        let captured = receiver.try_recv().unwrap();
        assert_eq!(captured[0].entry_id, queued[0].entry_id);
        assert_eq!(captured[0].sequence, queued[0].sequence + 1);
        assert_eq!(captured[0].created_at, 101);
        let scoring: serde_json::Value = serde_json::from_str(&captured[0].scoring_json).unwrap();
        let recorded: crate::process_evidence::ProcessEvidence =
            serde_json::from_value(scoring["processEvidenceByExecutor"]["machine-a"].clone())
                .unwrap();
        assert_eq!(recorded, evidence);
        assert_eq!(
            scoring["reservation"],
            serde_json::to_value(&rich_request.resource_reservation).unwrap()
        );
        assert_eq!(captured.len(), 1, "one row covers the whole survey");
        assert_eq!(
            scoring["processEvidenceByExecutor"]
                .as_object()
                .unwrap()
                .len(),
            12
        );
        assert_eq!(
            scoring["hardKeyFactsByExecutor"].as_object().unwrap().len(),
            12
        );
        assert_eq!(
            scoring["hardKeyFactsByExecutor"]["machine-a"]["total_bytes"],
            64u64 << 30
        );
        let payload_bytes = captured[0].constraints_json.len() + captured[0].scoring_json.len();
        eprintln!(
            "12-machine survey: 1 supplemental row, {payload_bytes} constraints+scoring JSON bytes"
        );
        assert!(receiver.try_recv().is_err());
        let mut refreshed = replay_input(Default::default());
        refreshed.hard_key.memory_fit_demand_bytes = Some(9999);
        survey.insert("machine-a".to_string(), refreshed);
        queue.record_process_evidence(&rich_request, &survey, 102);
        assert!(receiver.try_recv().is_err(), "seen pairs emit no row");
        survey.insert("machine-c".to_string(), replay_input(Default::default()));
        queue.record_process_evidence(&rich_request, &survey, 103);
        let captured = receiver.try_recv().unwrap();
        assert_eq!(captured.len(), 1);
        let scoring: serde_json::Value = serde_json::from_str(&captured[0].scoring_json).unwrap();
        assert_eq!(
            scoring["processEvidenceByExecutor"]
                .as_object()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            scoring["hardKeyFactsByExecutor"].as_object().unwrap().len(),
            1
        );
        assert!(scoring["hardKeyFactsByExecutor"]["machine-a"].is_null());
        assert!(scoring["processEvidenceByExecutor"]["machine-a"].is_null());
        assert!(scoring["processEvidenceByExecutor"]["machine-c"].is_object());
        let rich_id = queued[0].entry_id.clone();
        queue
            .with_entry(&rich_id, |entry| {
                assert_eq!(
                    entry.process_evidence_by_executor["machine-a"]
                        .hard_key
                        .memory_fit_demand_bytes,
                    Some(1234)
                );
                assert_eq!(
                    entry.process_evidence_by_executor["machine-a"].process_evidence,
                    evidence
                );
            })
            .unwrap();
        assert!(queue.offer(&rich_id, "machine-a", "machine-a", 1, 104));
        let offered = receiver.try_recv().unwrap();
        let scoring: serde_json::Value = serde_json::from_str(&offered[0].scoring_json).unwrap();
        assert!(scoring.get("processEvidenceByExecutor").is_none());
        assert!(scoring.get("hardKeyFactsByExecutor").is_none());
        survey.insert("machine-d".to_string(), replay_input(Default::default()));
        queue.record_process_evidence(&rich_request, &survey, 105);
        assert!(
            receiver.try_recv().is_err(),
            "offered entries emit no evidence row"
        );
        assert_eq!(
            queue.claim(&rich_id, "machine-a", 1, 106),
            ClaimVerdict::Granted
        );
        let claimed = receiver.try_recv().unwrap();
        let scoring: serde_json::Value = serde_json::from_str(&claimed[0].scoring_json).unwrap();
        assert!(scoring.get("processEvidenceByExecutor").is_none());
        assert!(scoring.get("hardKeyFactsByExecutor").is_none());
        queue.record_process_evidence(&rich_request, &survey, 107);
        assert!(
            receiver.try_recv().is_err(),
            "claimed entries emit no evidence row"
        );
        let request = request("stable-batch", PlacementMobility::SpillEligible);
        for outcome in [
            PlacementOutcome::Waiting {
                diagnostic: "waiting on drain".into(),
            },
            PlacementOutcome::Refused {
                diagnostic: "drain refuses".into(),
            },
        ] {
            let decision = crate::placement_record::placement_decision(
                &request,
                42,
                None,
                None,
                outcome,
                vec![PlacementRejection {
                    unreadable_memory: Vec::new(),
                    executor_id: "stable-machine".into(),
                    executor_name: "mutable-name".into(),
                    reason: PlacementRejectionReason::Drained,
                    prediction: None,
                    drain_blockers: vec![DrainBlocker {
                        refs: Vec::new(),
                        owner: "thread:owner".into(),
                        reason: "maintenance".into(),
                        generation: 7,
                        incarnation: Some("fence-token".into()),
                        estimate: Some("unknown".into()),
                        admission_effect: Default::default(),
                    }],
                }],
            );
            queue.record_placement(&decision);
            let rows = receiver.try_recv().unwrap();
            assert_eq!(rows[0].request_id, "stable-batch");
            assert_eq!(rows[0].attempt_id, "attempt");
            assert_eq!(rows[0].state, "claimed");
            let json: serde_json::Value = serde_json::from_str(&rows[0].scoring_json).unwrap();
            assert_eq!(json["placement_replay_schema_version"], 3);
            let restored: PlacementDecision =
                serde_json::from_value(json["placementDecision"].clone()).unwrap();
            assert_eq!(restored, decision);
        }
    }

    #[test]
    fn aging_offer_carries_the_same_normalized_wait_as_its_entitlement() {
        let queue = ExecutionQueue::default();
        let (id, _waiter) = enqueue(&queue, "fresh", PlacementMobility::SpillEligible);
        queue
            .with_entry(&id, |entry| {
                assert_eq!(entry.summary(&entry.request, None).waiting_since_unix_ms, 1);
            })
            .unwrap();
        let (id, _waiter) = queue
            .enqueue(
                NewEntry {
                    request: CellRequest {
                        waiting_since_unix_ms: 500,
                        ..request("skewed", PlacementMobility::SpillEligible)
                    },
                    admission_kind: CellAdmissionKind::Command,
                    interactive: false,
                    execution_residency: None,
                    hosted_work: None,
                    seat: crate::seat::Seat::Ordinary,
                },
                100,
            )
            .unwrap();
        queue
            .with_entry(&id, |entry| {
                assert_eq!(
                    entry.summary(&entry.request, None).waiting_since_unix_ms,
                    100
                );
            })
            .unwrap();
    }

    #[test]
    fn headroom_plans_include_interactive_but_exclude_expired_and_withdrawn_requests() {
        let queue = ExecutionQueue::default();
        let (id, waiter) = enqueue(&queue, "senior", PlacementMobility::SpillEligible);
        assert!(queue.headroom_plan(&id, 2).is_some());
        assert!(queue.headroom_plan(&id, 10_000).is_none());
        drop(waiter);
        assert!(queue.headroom_plan(&id, 2).is_none());
        let (interactive, _interactive_waiter) =
            enqueue(&queue, "interactive", PlacementMobility::SpillEligible);
        queue
            .entries
            .lock()
            .unwrap()
            .entries
            .get_mut(&interactive)
            .unwrap()
            .interactive = true;
        assert_eq!(
            queue
                .headroom_plan(&interactive, 2)
                .unwrap()
                .reserve_from_unix_ms,
            1 + 15 * 60_000
        );
    }

    pub fn request(request_id: &str, mobility: PlacementMobility) -> CellRequest {
        CellRequest {
            cross_verdict_targets: Vec::new(),
            request_id: request_id.into(),
            attempt_id: "attempt".into(),
            project_id: "p".into(),
            repository: RepositoryLocator::ColocatedPath {
                project_id: "p".into(),
                repository_id: "p".into(),
                absolute_path: "/repo".into(),
            },
            base_commit: "base".into(),
            command: "cargo test".into(),
            command_class: CellCommandClass::CargoTest,
            placement_work_class: PlacementWorkClass::AgentSessions,
            owner: None,
            cwd: String::new(),
            env: Vec::new(),
            priority: CellPriority::ReviewCheck,
            wait_horizon_unix_ms: 10_000,
            waiting_since_unix_ms: 0,
            timeout_ms: 1_000,
            mutation_policy: MutationPolicy::PureVerdict,
            requesting_job_id: None,
            affinity_key: None,
            executor: None,
            pinned_executor_id: None,
            placement_mobility: mobility,
            verdict_platforms: Vec::new(),
            avoided_executor_ids: Vec::new(),
            project_requirements: Default::default(),
            sealed_workspace_check: None,
            command_resource_identity: None,
            resource_reservation: Default::default(),
            learned_estimate: None,
            scratch_sync: None,
            pin_basis: None,
            explicit_executor_name: None,
            resident_executor_id: None,
            home_affinity: None,
            publication: None,
            project_caches: None,
            required_peer_features: Vec::new(),
            fenced_spawn: false,
        }
    }

    pub fn enqueue(
        queue: &ExecutionQueue,
        request_id: &str,
        mobility: PlacementMobility,
    ) -> (EntryId, oneshot::Receiver<CellOutcome>) {
        queue
            .enqueue(
                NewEntry {
                    request: request(request_id, mobility),
                    admission_kind: CellAdmissionKind::Command,
                    interactive: false,
                    execution_residency: None,
                    hosted_work: None,
                    seat: crate::seat::Seat::Ordinary,
                },
                1,
            )
            .expect("a fresh identity enqueues")
    }

    #[test]
    fn unclaimed_entries_are_the_waiting_rows_and_keep_the_wait_they_state() {
        let queue = ExecutionQueue::default();
        let stated = |request_id: &str, waiting_since_unix_ms: u64| NewEntry {
            request: CellRequest {
                waiting_since_unix_ms,
                ..request(request_id, PlacementMobility::SpillEligible)
            },
            admission_kind: CellAdmissionKind::Command,
            interactive: false,
            execution_residency: None,
            hosted_work: None,
            seat: crate::seat::Seat::Ordinary,
        };
        let _re_presented = queue.enqueue(stated("re-presented", 40), 100).unwrap();
        let _skewed = queue.enqueue(stated("skewed", 500), 100).unwrap();
        let (_fresh, _fresh_waiter) = enqueue(&queue, "fresh", PlacementMobility::SpillEligible);
        let (offered, _offered_waiter) =
            enqueue(&queue, "offered", PlacementMobility::SpillEligible);
        assert!(queue.offer(&offered, "machine", "machine", 7, 2));
        let (claimed, _claimed_waiter) =
            enqueue(&queue, "claimed", PlacementMobility::SpillEligible);
        assert!(queue.offer(&claimed, "machine", "machine", 7, 2));
        assert_eq!(
            queue.claim(&claimed, "machine", 7, 3),
            ClaimVerdict::Granted
        );

        let rows: HashMap<String, (u64, String)> = queue
            .waiting_rows()
            .into_iter()
            .map(|row| (row.request_id, (row.queued_at_unix_ms, row.executor_id)))
            .collect();

        assert_eq!(rows["re-presented"], (40, String::new()));
        assert_eq!(
            rows["skewed"].0, 100,
            "a wait cannot begin after its arrival"
        );
        assert_eq!(rows["fresh"].0, 1, "no stated wait begins at the arrival");
        assert_eq!(
            rows["offered"].1, "machine",
            "an offer nobody has answered is still waiting, at the machine asked"
        );
        assert!(
            !rows.contains_key("claimed"),
            "claimed work is the executor's to report, as executing"
        );
    }

    #[test]
    fn a_generation_ending_leaves_a_claim_bound_rather_than_re_offering_it() {
        let queue = ExecutionQueue::default();
        let (entry, _waiter) = enqueue(&queue, "r", PlacementMobility::SpillEligible);
        assert!(queue.offer(&entry, "machine", "machine", 7, 2));
        assert_eq!(queue.claim(&entry, "machine", 7, 3), ClaimVerdict::Granted);

        let sweep = queue.end_generation("machine", 7, GenerationEndCause::LinkGap, "gone", 4);

        assert!(
            sweep.released_offers.is_empty(),
            "a claim is not an offer and must never be released as one"
        );
        assert_eq!(sweep.held_claims.len(), 1);
        assert!(
            matches!(queue.state_of(&entry), Some(EntryState::Claimed { .. })),
            "the work is still running on the machine that took it"
        );

        let carried = queue.rebind("machine", 8);
        assert_eq!(carried.len(), 1);
        assert_eq!(
            queue.state_of(&entry),
            Some(EntryState::Claimed {
                executor_id: "machine".into(),
                generation: 8,
                at_unix_ms: 3,
            })
        );
    }

    #[tokio::test]
    async fn a_machine_declared_gone_requeues_what_can_move_and_fails_what_cannot() {
        let queue = ExecutionQueue::default();
        let (mobile, _mobile_waiter) = enqueue(&queue, "mobile", PlacementMobility::SpillEligible);
        let (pinned, pinned_waiter) =
            enqueue(&queue, "pinned", PlacementMobility::PinnedOrColocated);
        for entry in [&mobile, &pinned] {
            assert!(queue.offer(entry, "machine", "machine", 1, 2));
            assert_eq!(queue.claim(entry, "machine", 1, 3), ClaimVerdict::Granted);
        }

        let sweep = queue.end_generation(
            "machine",
            1,
            GenerationEndCause::MachineGone,
            "executor connection closed before returning a result",
            4,
        );

        assert_eq!(sweep.requeued_claims, vec![mobile.clone()]);
        assert_eq!(queue.state_of(&mobile), Some(EntryState::Queued));
        assert_eq!(sweep.failed_claims.len(), 1);
        assert!(queue.state_of(&pinned).is_none());
        assert!(matches!(
            pinned_waiter.await.unwrap(),
            CellOutcome::Unavailable { ref diagnostic, .. }
                if diagnostic.contains("connection closed")
        ));
    }

    #[test]
    fn a_claim_from_a_link_that_has_moved_on_is_lost() {
        let queue = ExecutionQueue::default();
        let (entry, _waiter) = enqueue(&queue, "r", PlacementMobility::SpillEligible);
        assert!(queue.offer(&entry, "machine", "machine", 1, 2));
        queue.end_generation("machine", 1, GenerationEndCause::LinkGap, "gone", 3);

        assert_eq!(queue.claim(&entry, "machine", 1, 4), ClaimVerdict::Lost);
        assert_eq!(
            queue.claim("no-such-entry", "machine", 1, 4),
            ClaimVerdict::Lost
        );
    }

    #[test]
    fn an_expired_entry_leaves_the_queue_and_frees_its_identity() {
        let queue = ExecutionQueue::default();
        let (entry, _waiter) = enqueue(&queue, "r", PlacementMobility::SpillEligible);
        assert!(queue.offer(&entry, "machine", "machine", 1, 2));

        queue.take(
            &("r".to_string(), "attempt".to_string()),
            TerminalState::Expired,
            10_000,
        );

        assert_eq!(queue.state_of(&entry), None);
        let (second, _second_waiter) = enqueue(&queue, "r", PlacementMobility::SpillEligible);
        assert_ne!(second, entry);
    }

    #[test]
    fn one_identity_holds_at_most_one_live_entry() {
        let queue = ExecutionQueue::default();
        let (_entry, _waiter) = enqueue(&queue, "r", PlacementMobility::SpillEligible);

        assert!(queue
            .enqueue(
                NewEntry {
                    request: request("r", PlacementMobility::SpillEligible),
                    admission_kind: CellAdmissionKind::Command,
                    interactive: false,
                    execution_residency: None,
                    hosted_work: None,
                    seat: crate::seat::Seat::Ordinary,
                },
                1,
            )
            .is_err());

        queue.settle(
            &("r".to_string(), "attempt".to_string()),
            None,
            TerminalState::Completed,
            crate::placement_record::executor_unavailable("done".into()),
            2,
        );
        assert!(queue
            .enqueue(
                NewEntry {
                    request: request("r", PlacementMobility::SpillEligible),
                    admission_kind: CellAdmissionKind::Command,
                    interactive: false,
                    execution_residency: None,
                    hosted_work: None,
                    seat: crate::seat::Seat::Ordinary,
                },
                3,
            )
            .is_ok());
    }

    #[test]
    fn only_a_claimed_entry_names_a_machine_to_cancel() {
        let queue = ExecutionQueue::default();
        let identity = ("r".to_string(), "attempt".to_string());
        let (entry, _waiter) = enqueue(&queue, "r", PlacementMobility::SpillEligible);
        assert!(queue.offer(&entry, "machine", "machine", 1, 2));

        assert_eq!(queue.claimed_binding_of(&identity), None);

        assert_eq!(queue.claim(&entry, "machine", 1, 3), ClaimVerdict::Granted);
        assert_eq!(
            queue.claimed_binding_of(&identity),
            Some(("machine".to_string(), 1))
        );
    }

    #[test]
    fn work_offered_to_a_machine_that_dies_lands_on_the_next_one() {
        let queue = ExecutionQueue::default();
        let (entry, _waiter) = enqueue(&queue, "r", PlacementMobility::SpillEligible);
        assert!(queue.offer(&entry, "first", "first", 3, 2));

        let sweep = queue.end_generation("first", 3, GenerationEndCause::LinkGap, "gone", 3);
        assert_eq!(sweep.released_offers, vec![entry.clone()]);

        assert!(queue.offer(&entry, "second", "second", 1, 4));
        assert_eq!(queue.claim(&entry, "second", 1, 5), ClaimVerdict::Granted);
        assert!(matches!(
            queue.state_of(&entry),
            Some(EntryState::Claimed { ref executor_id, .. }) if executor_id == "second"
        ));

        assert_eq!(queue.claim(&entry, "first", 3, 6), ClaimVerdict::Lost);

        let chain = queue.with_entry(&entry, |held| held.chain.clone()).unwrap();
        assert_eq!(chain.len(), 4);
        assert!(matches!(chain[1], BindingEvent::GenerationEnded { .. }));
    }

    #[test]
    fn a_machine_declining_for_pressure_routes_the_work_elsewhere_at_once() {
        let queue = ExecutionQueue::default();
        let (entry, _waiter) = enqueue(&queue, "r", PlacementMobility::SpillEligible);
        assert!(queue.offer(&entry, "saturated", "saturated", 1, 2));

        assert!(queue
            .decline(
                &entry,
                "saturated",
                1,
                DeclineReason::Pressure,
                Some("needs 2147483648 bytes of memory, has 943718400".into()),
                None,
                3
            )
            .applied());

        assert_eq!(queue.state_of(&entry), Some(EntryState::Queued));
        assert!(queue.offer(&entry, "roomy", "roomy", 1, 3));
        assert_eq!(queue.claim(&entry, "roomy", 1, 3), ClaimVerdict::Granted);

        let chain = queue.with_entry(&entry, |held| held.chain.clone()).unwrap();
        let BindingEvent::Declined { detail, .. } = &chain[1] else {
            panic!("the refusal is recorded as a decline");
        };
        assert!(
            detail
                .as_deref()
                .is_some_and(|detail| detail.contains("943718400")),
            "an operator is owed which floor was crossed by how much, not a bare reason"
        );
    }

    #[test]
    fn machines_freeing_together_yield_exactly_one_grant() {
        let queue = ExecutionQueue::default();
        let (entry, _waiter) = enqueue(&queue, "r", PlacementMobility::SpillEligible);
        assert!(queue.offer(&entry, "a", "a", 1, 2));
        assert!(queue
            .decline(&entry, "a", 1, DeclineReason::Pressure, None, None, 3)
            .applied());

        assert!(queue.offer(&entry, "b", "b", 1, 4));
        assert!(
            !queue.offer(&entry, "a", "a", 1, 4),
            "an offered entry is offered to no second machine"
        );
        assert_eq!(
            queue.claim(&entry, "a", 1, 5),
            ClaimVerdict::Lost,
            "the decliner's late claim cannot win after the entry moved to B"
        );
        assert_eq!(queue.claim(&entry, "b", 1, 5), ClaimVerdict::Granted);
        assert_eq!(queue.claim(&entry, "b", 1, 6), ClaimVerdict::Lost);
        assert_eq!(queue.claim(&entry, "a", 1, 6), ClaimVerdict::Lost);
        assert!(!queue.offer(&entry, "a", "a", 1, 2_000));
        let grants = queue
            .with_entry(&entry, |held| {
                held.chain
                    .iter()
                    .filter(|event| matches!(event, BindingEvent::Claimed { .. }))
                    .count()
            })
            .unwrap();
        assert_eq!(grants, 1);
    }

    #[cfg(test)]
    fn waiting_on(
        request_id: &str,
        at: u64,
        rejected: Vec<(
            &str,
            cairn_common::executor_protocol::PlacementRejectionReason,
        )>,
    ) -> PlacementDecision {
        crate::placement_record::placement_decision(
            &request(request_id, PlacementMobility::SpillEligible),
            at,
            None,
            None,
            PlacementOutcome::Waiting {
                diagnostic: format!("waiting at {at}"),
            },
            rejected
                .into_iter()
                .map(
                    |(executor_id, reason)| cairn_common::executor_protocol::PlacementRejection {
                        unreadable_memory: Vec::new(),
                        executor_id: executor_id.into(),
                        executor_name: executor_id.into(),
                        reason,
                        prediction: None,
                        drain_blockers: Vec::new(),
                    },
                )
                .collect(),
        )
    }

    #[cfg(test)]
    fn drain_rows(
        receiver: &mut mpsc::UnboundedReceiver<QueueJournalBatch>,
    ) -> Vec<QueueJournalRow> {
        let mut rows = Vec::new();
        while let Ok(batch) = receiver.try_recv() {
            rows.extend(batch);
        }
        rows
    }

    #[cfg(test)]
    fn is_decision_row(row: &QueueJournalRow) -> bool {
        row.scoring_json.starts_with("{\"placementDecision\":")
    }

    #[test]
    fn an_offer_expiry_or_decline_never_undoes_a_claim() {
        let queue = ExecutionQueue::default();
        let (sender, mut journal) = mpsc::unbounded_channel();
        queue.attach_journal(sender);
        let (entry, _waiter) = enqueue(&queue, "raced", PlacementMobility::SpillEligible);
        let duplicate_decline = |at| {
            queue.decline(
                &entry,
                "m",
                1,
                DeclineReason::Capacity,
                Some("this machine already holds a claim for that entry".into()),
                None,
                at,
            )
        };

        assert!(queue.offer(&entry, "m", "m", 1, 1_000));
        assert_eq!(
            queue.expire_offer(&entry, "m", 1, 1_000, "timed out".into(), 11_000),
            DeclineRecord::Recorded { repeat: false }
        );
        while journal.try_recv().is_ok() {}
        assert_eq!(duplicate_decline(12_000), DeclineRecord::Stale);
        assert_eq!(queue.state_of(&entry), Some(EntryState::Queued));
        assert!(journal.try_recv().is_err());

        assert!(queue.offer(&entry, "m", "m", 1, 13_000));
        assert_eq!(
            queue.expire_offer(&entry, "m", 1, 1_000, "timed out".into(), 14_000),
            DeclineRecord::Stale,
            "a timer for an earlier offer"
        );
        assert_eq!(queue.claim(&entry, "m", 1, 18_000), ClaimVerdict::Granted);
        let claimed = Some(EntryState::Claimed {
            executor_id: "m".into(),
            generation: 1,
            at_unix_ms: 18_000,
        });
        assert_eq!(queue.state_of(&entry), claimed);
        while journal.try_recv().is_ok() {}
        assert_eq!(duplicate_decline(20_000), DeclineRecord::Stale);
        assert_eq!(
            queue.expire_offer(&entry, "m", 1, 13_000, "timed out".into(), 23_000),
            DeclineRecord::Stale
        );
        assert_eq!(queue.state_of(&entry), claimed);
        assert!(journal.try_recv().is_err());
    }

    #[test]
    fn n_unchanged_re_evaluations_of_a_parked_entry_write_one_snapshot() {
        use cairn_common::executor_protocol::PlacementRejectionReason;
        const EVALUATIONS: u64 = 1_000;
        let queue = ExecutionQueue::default();
        let (sender, mut receiver) = mpsc::unbounded_channel();
        queue.attach_journal(sender);
        let (entry, _waiter) = enqueue(&queue, "parked", PlacementMobility::SpillEligible);
        let declined = |at| PlacementRejectionReason::Declined {
            reason: DeclineReason::Pressure,
            detail: Some(format!("memory short at {at}: {}", "x".repeat(300))),
            declined_at_unix_ms: at,
        };
        let mut newest = None;
        for evaluation in 0..EVALUATIONS {
            let at = 1_000 + evaluation * 200_000;
            let (asked, other) = if evaluation % 2 == 0 {
                ("bginf-sp1", "bginf-sp2")
            } else {
                ("bginf-sp2", "bginf-sp1")
            };
            assert!(queue.offer(&entry, asked, asked, 1, at));
            let record = queue.decline(
                &entry,
                asked,
                1,
                DeclineReason::Pressure,
                Some(format!(
                    "needs 40 GiB, has {} MiB; {}",
                    at % 997,
                    "y".repeat(300)
                )),
                None,
                at + 1,
            );
            assert_eq!(
                record,
                DeclineRecord::Recorded {
                    repeat: evaluation >= 2
                }
            );
            let mut decision = waiting_on(
                "parked",
                at + 2,
                vec![
                    (asked, declined(at + 1)),
                    (other, PlacementRejectionReason::Drained),
                ],
            );
            (decision.binding, decision.binding_elided) = queue
                .with_entry(&entry, |held| (held.chain.clone(), held.chain_elided()))
                .unwrap();
            queue.record_placement(&decision);
            newest = Some(decision);
        }
        let newest = newest.unwrap();
        assert_eq!(
            queue
                .with_entry(&entry, |held| held.latest_placement.clone())
                .unwrap()
                .as_ref(),
            Some(&newest),
            "the live views read the newest decision, journaled or not"
        );
        assert!(queue.settle(
            &("parked".into(), "attempt".into()),
            None,
            TerminalState::Cancelled,
            crate::placement_record::executor_unavailable("gone".into()),
            EVALUATIONS * 200_000,
        ));

        let rows = drain_rows(&mut receiver);
        let (decisions, states): (Vec<_>, Vec<_>) =
            rows.iter().partition(|row| is_decision_row(row));
        assert_eq!(decisions.len(), 3, "one per situation, then the last");
        let decision_bytes: usize = decisions.iter().map(|row| row.scoring_json.len()).sum();
        assert!(
            decision_bytes < 64 * 1024,
            "{decision_bytes} bytes of decisions"
        );
        let last: serde_json::Value = serde_json::from_str(&decisions[2].scoring_json).unwrap();
        assert_eq!(last["unchangedEvaluations"], EVALUATIONS - 2);
        let restored: PlacementDecision =
            serde_json::from_value(last["placementDecision"].clone()).unwrap();
        assert_eq!(restored, newest);
        assert_eq!(restored.binding.len(), BINDING_TAIL);
        assert_eq!(
            restored.binding_elided,
            2 * EVALUATIONS - BINDING_TAIL as u64
        );
        assert_eq!(
            decisions[2].sequence + 1,
            states.last().unwrap().sequence,
            "the flushed decision sits just ahead of the terminal row"
        );

        assert_eq!(states.len() as u64, 2 + 2 * EVALUATIONS);
        assert_eq!(
            states
                .iter()
                .filter(|row| row.decline_reason.is_some() && row.detail.is_some())
                .count() as u64,
            EVALUATIONS
        );
        assert!(states.iter().all(|row| row.scoring_json.len() < 1_024));
    }

    #[test]
    fn a_material_change_writes_a_snapshot() {
        use cairn_common::executor_protocol::PlacementRejectionReason;
        let queue = ExecutionQueue::default();
        let (sender, mut receiver) = mpsc::unbounded_channel();
        queue.attach_journal(sender);
        let (_entry, _waiter) = enqueue(&queue, "r", PlacementMobility::SpillEligible);
        receiver.try_recv().unwrap();
        let reconnecting =
            |returns_by_unix_ms| PlacementRejectionReason::Reconnecting { returns_by_unix_ms };
        let mut journaled = |decision: PlacementDecision| {
            queue.record_placement(&decision);
            drain_rows(&mut receiver).len()
        };

        assert_eq!(
            journaled(waiting_on(
                "r",
                1,
                vec![("m", PlacementRejectionReason::Drained)]
            )),
            1
        );
        assert_eq!(
            journaled(waiting_on(
                "r",
                2,
                vec![("m", PlacementRejectionReason::Drained)]
            )),
            0
        );
        assert_eq!(
            journaled(waiting_on("r", 3, vec![("m", reconnecting(60_000))])),
            1
        );
        assert_eq!(
            journaled(waiting_on("r", 4, vec![("m", reconnecting(119_999))])),
            0
        );
        assert_eq!(
            journaled(waiting_on("r", 5, vec![("m", reconnecting(120_000))])),
            1
        );
        let mut refused = waiting_on("r", 6, vec![("m", reconnecting(120_000))]);
        refused.outcome = PlacementOutcome::Refused {
            diagnostic: "at the horizon".into(),
        };
        assert_eq!(journaled(refused), 1);
    }

    #[test]
    fn the_binding_chain_is_capped_and_counts_what_it_dropped() {
        const CYCLES: u64 = 10_000;
        let queue = ExecutionQueue::default();
        let (entry, _waiter) = enqueue(&queue, "r", PlacementMobility::SpillEligible);
        let cycle = |machine: &str, at: u64| {
            assert!(queue.offer(&entry, machine, machine, 1, at));
            queue.decline(
                &entry,
                machine,
                1,
                DeclineReason::Pressure,
                Some(format!("at {at}")),
                None,
                at + 1,
            )
        };
        assert_eq!(cycle("c", 0), DeclineRecord::Recorded { repeat: false });
        for n in 0..CYCLES {
            let machine = if n % 2 == 0 { "a" } else { "b" };
            assert_eq!(
                cycle(machine, (n + 1) * 200_000),
                DeclineRecord::Recorded { repeat: n >= 2 }
            );
        }
        let (chain, elided) = queue
            .with_entry(&entry, |held| (held.chain.clone(), held.chain_elided()))
            .unwrap();
        assert_eq!(chain.len(), BINDING_TAIL);
        assert_eq!(elided, 2 * (CYCLES + 1) - BINDING_TAIL as u64);
        assert!(chain.iter().all(|event| event.executor_id() != "c"));
        assert_eq!(
            cycle("c", (CYCLES + 2) * 200_000),
            DeclineRecord::Recorded { repeat: true }
        );
    }

    #[test]
    fn connection_drops_count_only_what_ended_under_the_latest_claim() {
        let queue = ExecutionQueue::default();
        let (entry, _waiter) = enqueue(&queue, "r", PlacementMobility::SpillEligible);
        let drops = || {
            queue
                .with_entry(&entry, QueueEntry::connection_drops_since_claim)
                .unwrap()
        };
        assert_eq!(drops(), None);
        assert!(queue.offer(&entry, "m", "m", 1, 2));
        queue.end_generation("m", 1, GenerationEndCause::LinkGap, "gap", 3);
        assert_eq!(drops(), None, "an offer's lost link is not a claim's");
        assert!(queue.offer(&entry, "m", "m", 2, 4));
        assert_eq!(queue.claim(&entry, "m", 2, 5), ClaimVerdict::Granted);
        assert_eq!(drops(), Some(0));
        for generation in 2..(2 + 2 * BINDING_TAIL as u64) {
            queue.end_generation("m", generation, GenerationEndCause::LinkGap, "gap", 6);
            queue.rebind("m", generation + 1);
        }
        assert!(queue
            .with_entry(&entry, |held| held
                .chain
                .iter()
                .all(|event| !matches!(event, BindingEvent::Claimed { .. })))
            .unwrap());
        assert_eq!(drops(), Some(2 * BINDING_TAIL));
    }

    #[test]
    fn a_decline_keeps_the_machines_detail_and_time() {
        let queue = ExecutionQueue::default();
        let (entry, _waiter) = enqueue(&queue, "r", PlacementMobility::SpillEligible);
        assert!(queue.offer(&entry, "machine", "machine", 1, 2));
        assert!(queue
            .decline(
                &entry,
                "machine",
                1,
                DeclineReason::ProjectProvisioning,
                Some("project p is provisioning for request other".into()),
                None,
                3
            )
            .applied());

        let recorded = |queue: &ExecutionQueue| {
            queue
                .with_entry(&entry, |held| held.declined.get("machine").cloned())
                .unwrap()
                .unwrap()
        };
        let standing = recorded(&queue);
        assert_eq!(standing.reason, DeclineReason::ProjectProvisioning);
        assert_eq!(
            standing.detail.as_deref(),
            Some("project p is provisioning for request other")
        );
        assert_eq!(standing.at_unix_ms, 3);
    }

    #[test]
    fn a_brake_closing_a_machines_room_is_journaled_against_what_waits_there() {
        use cairn_common::executor_protocol::{RoomClosure, RoomScope};
        let queue = ExecutionQueue::default();
        let (sender, mut journal) = mpsc::unbounded_channel();
        queue.attach_journal(sender);
        let (entry, _waiter) = enqueue(&queue, "r", PlacementMobility::SpillEligible);
        while journal.try_recv().is_ok() {}
        let brake = RoomClosure {
            scope: RoomScope::NonInteractive,
            reason: DeclineReason::Pressure,
            detail: Some("measured CPU 94% is over its brake".into()),
            disk: None,
            conditions: Vec::new(),
        };
        let rows = |journal: &mut mpsc::UnboundedReceiver<QueueJournalBatch>| {
            let mut rows = Vec::new();
            while let Ok(batch) = journal.try_recv() {
                rows.extend(batch);
            }
            rows
        };

        let holds =
            |closures: Vec<RoomClosure>| vec![(entry.clone(), "sp1".to_string(), 3, closures)];
        queue.journal_room_closures(&holds(vec![brake.clone()]), 100);
        let held = rows(&mut journal);
        assert_eq!(held.len(), 1);
        assert_eq!(held[0].state, "queued");
        assert_eq!(held[0].executor_id.as_deref(), Some("sp1"));
        assert_eq!(held[0].generation, Some(3));
        assert_eq!(held[0].decline_reason.as_deref(), Some("pressure"));
        assert_eq!(
            held[0].detail.as_deref(),
            Some("NonInteractive room closed: measured CPU 94% is over its brake")
        );

        queue.journal_room_closures(&holds(vec![brake.clone()]), 200);
        assert!(
            rows(&mut journal).is_empty(),
            "a standing brake is journaled once"
        );

        queue.journal_room_closures(&holds(Vec::new()), 300);
        queue.journal_room_closures(&holds(vec![brake]), 400);
        assert_eq!(
            rows(&mut journal).len(),
            1,
            "a returning brake is journaled again"
        );
    }

    #[cfg(test)]
    fn journaled_states(receiver: &mut mpsc::UnboundedReceiver<QueueJournalBatch>) -> Vec<String> {
        let mut states = Vec::new();
        while let Ok(batch) = receiver.try_recv() {
            states.extend(batch.into_iter().map(|row| row.state));
        }
        states
    }

    #[test]
    fn repricing_an_offered_retry_journals_the_offer_before_the_new_charge() {
        let queue = ExecutionQueue::default();
        let (sender, mut journal) = mpsc::unbounded_channel();
        queue.attach_journal(sender);
        let (entry, _waiter) = enqueue(&queue, "r", PlacementMobility::SpillEligible);
        assert!(queue.offer(&entry, "machine", "machine", 1, 2));
        queue.decline(&entry, "machine", 1, DeclineReason::Pressure, None, None, 3);
        assert_eq!(
            journaled_states(&mut journal),
            ["queued", "offered", "queued"]
        );

        assert!(queue.offer_with_charge(&entry, "machine", "machine", 1, 4, Some(50)));
        assert!(journal.try_recv().is_err());
        queue.record_memory_charges(&entry, [("machine".into(), 70)], 5);
        assert_eq!(queue.claim(&entry, "machine", 1, 6), ClaimVerdict::Granted);

        let rows: Vec<_> = std::iter::from_fn(|| journal.try_recv().ok())
            .flatten()
            .collect();
        let phases: Vec<_> = rows
            .iter()
            .map(|row| (row.sequence, row.created_at, row.state.as_str()))
            .collect();
        assert_eq!(
            phases,
            [(3, 4, "offered"), (4, 5, "offered"), (5, 6, "claimed")]
        );
        let scoring: serde_json::Value = serde_json::from_str(&rows[1].scoring_json).unwrap();
        assert_eq!(scoring["memoryChargeBytesByExecutor"]["machine"], 70);
        let scoring: serde_json::Value = serde_json::from_str(&rows[2].scoring_json).unwrap();
        assert_eq!(scoring["boundMemoryChargeBytes"], 50);
    }

    #[test]
    fn an_identical_re_decline_folds_into_the_decline_already_recorded() {
        let queue = ExecutionQueue::default();
        let (sender, mut journal) = mpsc::unbounded_channel();
        queue.attach_journal(sender);
        let (entry, _waiter) = enqueue(&queue, "r", PlacementMobility::SpillEligible);
        assert!(queue.offer(&entry, "machine", "machine", 1, 2));
        assert_eq!(
            queue.decline(
                &entry,
                "machine",
                1,
                DeclineReason::Pressure,
                Some("cpu 99%".into()),
                None,
                3
            ),
            DeclineRecord::Recorded { repeat: false }
        );
        assert_eq!(
            journaled_states(&mut journal),
            vec!["queued", "offered", "queued"]
        );

        for at in [10_000, 20_000, 30_000] {
            assert!(queue.offer(&entry, "machine", "machine", 1, at));
            assert_eq!(
                queue.decline(
                    &entry,
                    "machine",
                    1,
                    DeclineReason::Pressure,
                    Some(format!("cpu at {at}")),
                    None,
                    at + 1
                ),
                DeclineRecord::Recorded { repeat: true }
            );
        }
        assert!(
            journaled_states(&mut journal).is_empty(),
            "nothing new to journal"
        );
        let chain = queue.with_entry(&entry, |held| held.chain.clone()).unwrap();
        assert_eq!(chain.len(), 2, "{chain:?}");
        assert!(matches!(
            &chain[1],
            BindingEvent::Declined { detail: Some(detail), at_unix_ms: 30_001, .. } if detail == "cpu at 30000"
        ));

        assert!(queue.offer(&entry, "machine", "machine", 1, 40_000));
        assert_eq!(
            queue.decline(
                &entry,
                "machine",
                1,
                DeclineReason::ProjectProvisioning,
                None,
                None,
                40_001
            ),
            DeclineRecord::Recorded { repeat: false }
        );
        assert_eq!(journaled_states(&mut journal), vec!["offered", "queued"]);
        assert_eq!(
            queue.with_entry(&entry, |held| held.chain.len()).unwrap(),
            4
        );

        assert!(queue.offer(&entry, "machine", "machine", 1, 50_000));
        assert_eq!(
            queue.claim(&entry, "machine", 1, 50_001),
            ClaimVerdict::Granted
        );
        assert_eq!(journaled_states(&mut journal), vec!["offered", "claimed"]);
    }

    #[test]
    fn a_request_enqueued_again_after_a_restart_keeps_its_own_journal() {
        use cairn_db::storage::retention::{run_rules, Eviction, EvictorBudget, EvictorState};
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let db = std::sync::Arc::new(runtime.block_on(cairn_core_base::storage::migrated_test_db(
            "queue_restart_identity.db",
        )));
        let landed = |request: &str, incarnation: &str| {
            runtime.block_on(async {
                tokio::time::timeout(std::time::Duration::from_secs(10), async {
                    while db
                        .query_opt(
                            "SELECT 1 FROM execution_queue
                             WHERE request_id = ?1 AND runner_incarnation = ?2",
                            (request.to_string(), incarnation.to_string()),
                            |row| row.i64(0),
                        )
                        .await
                        .unwrap()
                        .is_none()
                    {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap_or_else(|_| panic!("no {request} row from {incarnation}"))
            })
        };

        let first = std::sync::Arc::new(ExecutionQueue::default());
        spawn_queue_journal(db.clone(), "runner-1".into(), first.clone());
        let (first_id, _first_waiter) =
            enqueue(&first, "residency", PlacementMobility::SpillEligible);
        landed("residency", "runner-1");
        drop(first);

        let second = std::sync::Arc::new(ExecutionQueue::default());
        spawn_queue_journal(db.clone(), "runner-2".into(), second.clone());
        let (second_id, _second_waiter) =
            enqueue(&second, "residency", PlacementMobility::SpillEligible);
        let (_marker, _marker_waiter) =
            enqueue(&second, "marker", PlacementMobility::SpillEligible);
        landed("marker", "runner-2");
        assert_ne!(first_id, second_id);
        let rows = |db: &cairn_core_base::storage::LocalDb| {
            runtime
                .block_on(db.query_all(
                    "SELECT entry_id, state, runner_incarnation FROM execution_queue
                 WHERE request_id = 'residency' ORDER BY rowid",
                    (),
                    |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
                ))
                .unwrap()
        };
        let owned = |id: &str, state: &str, incarnation: &str| {
            (id.to_string(), state.to_string(), incarnation.to_string())
        };
        assert_eq!(
            rows(&db),
            vec![
                owned(&first_id, "queued", "runner-1"),
                owned(&first_id, "expired", "runner-2"),
                owned(&second_id, "queued", "runner-2"),
            ]
        );
        assert_eq!(second.journal_error(), None);

        let mut repeated = journal_row_for_test(&second_id);
        repeated.sequence = 0;
        second.journal(vec![repeated]);
        let (_marker, _again) = enqueue(&second, "marker-2", PlacementMobility::SpillEligible);
        landed("marker-2", "runner-2");
        second.journal_error().expect("the ignored row is reported");

        let later = chrono::Utc::now().timestamp() + 8 * 86_400;
        let report = runtime.block_on(run_rules(
            &db,
            later,
            EvictorBudget::PRODUCTION,
            &mut EvictorState::default(),
            &[Eviction::SettledQueueEntries],
        ));
        assert!(report.rules[0].error.is_none(), "{report}");
        assert_eq!(rows(&db), vec![owned(&second_id, "queued", "runner-2")]);
    }

    #[cfg(test)]
    fn journal_row_for_test(entry_id: &str) -> QueueJournalRow {
        QueueJournalRow {
            entry_id: entry_id.to_string(),
            sequence: 0,
            request_id: "residency".into(),
            attempt_id: "attempt".into(),
            project_id: "p".into(),
            state: "queued".into(),
            executor_id: None,
            generation: None,
            decline_reason: None,
            detail: None,
            constraints_json: "{}".into(),
            scoring_json: "{}".into(),
            horizon_unix_ms: 0,
            created_at: 1,
        }
    }

    #[test]
    fn a_synchronous_host_journals_and_releases_the_database_when_its_queue_drops() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let db = std::sync::Arc::new(runtime.block_on(cairn_core_base::storage::migrated_test_db(
            "sync_queue_journal.db",
        )));
        let db_lifetime = std::sync::Arc::downgrade(&db);
        let queue = std::sync::Arc::new(ExecutionQueue::default());
        assert!(tokio::runtime::Handle::try_current().is_err());
        spawn_queue_journal(db.clone(), "sync-runner".into(), queue.clone());
        let (_entry, _waiter) = enqueue(&queue, "sync-request", PlacementMobility::SpillEligible);
        runtime.block_on(async {
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                loop {
                    let row = db
                        .query_opt(
                            "SELECT state FROM execution_queue WHERE request_id = ?1",
                            ["sync-request"],
                            |row| row.text(0),
                        )
                        .await
                        .unwrap();
                    if row == Some("queued".to_string()) {
                        break;
                    }
                    assert_eq!(queue.journal_error(), None);
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("a synchronous host must drain queue journal events");
        });
        drop(queue);
        drop(db);
        runtime.block_on(async {
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                while db_lifetime.upgrade().is_some() {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("dropping the queue must stop its journal consumer");
        });
    }
}
