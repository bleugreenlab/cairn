//! The runner's execution queue: where work waits, and where it binds.
//!
//! Before this existed, placement chose a machine from a cached snapshot and
//! sent it the work. The machine parked that work in a queue of its own until
//! capacity appeared. Every part of that was a bet on stale central state, and
//! the machinery built to compensate was large: parked-placement journaling,
//! hub-side occupancy forecasts computed from what the machine said it was
//! running, and a silence watchdog whose budget had to absorb an unknown queue
//! wait on the far side.
//!
//! Now an entry is *offered* to one machine, and that machine *claims* or
//! declines it immediately from its own admission -- the only place with live
//! facts. Work binds at the claim, and the distinction between an offer and a
//! claim is what makes the central invariant expressible:
//!
//! - An [`EntryState::Offered`] entry has been accepted by nobody. Nothing is
//!   running. When the link that carried the offer ends, the entry returns to
//!   [`EntryState::Queued`] and is immediately re-offerable, so a binding that
//!   outlived its generation cannot exist.
//! - An [`EntryState::Claimed`] entry was accepted and may be running right now.
//!   A generation ending is *not* evidence that it stopped: a machine whose link
//!   drops keeps working and delivers on the next one. Such an entry is handed
//!   to the hold-and-rebind path instead of being re-offered, because
//!   re-offering it would run the same work on two machines at once.
//!
//! # Authority and durability
//!
//! The live queue is this in-memory structure under one mutex, and it is
//! authoritative. Routing has to be instant, an entry's waiter is an in-process
//! future that a durable queue outliving the runner would resurrect with nobody
//! listening, and generations are an in-memory registry that no SQL transaction
//! can arbitrate. What SQL holds is a journal: an append-only account of every
//! transition, written so an operator can explain a binding after the fact.
//! Nothing is ever read back out of it to reconstruct a queue. Entries left
//! non-terminal by a previous runner incarnation are closed as expired at start.
//!
//! # Lock order
//!
//! **connections, then queue, never the reverse.** The generation-end sweep is
//! the only place that holds both, and it holds them in that order because the
//! sweep must happen in the same critical section that removes the connection.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use cairn_common::executor_protocol::{
    queue_rank, BindingEvent, CellOutcome, CellRequest, DeclineReason, DiskDecline,
    DiskReliefOutlook, OfferSummary, QueueRank, QueuedCellRequest, ResidencyFence,
};
use cairn_common::wire_vocabulary::CellAdmissionKind;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

use super::seat::Seat;
use super::HostedWork;
use super::RequestIdentity;

/// How long a refusal keeps the entry's place in a line for the machine that
/// gave it (see [`EntryDecline::keeps_place_in_line`]).
const DECLINE_RECHECK_MS: u64 = 120_000;
/// How long an entry keeps its place at the front of a machine's line for a
/// provisioning hold once it may be offered that machine again. Its placement
/// pass re-reads the fleet at least every quarter second, so an entry that has
/// had this long and still has not been offered the machine is going somewhere
/// else, or cannot go there now, and the next one in line goes instead. Long
/// against a placement pass, short against a provisioning.
const PROVISIONING_TURN_GRACE_MS: u64 = 10_000;

/// When a waiting entry becomes entitled to have room held for it: a fixed
/// wait after it was queued. Which machine holds it is the dispatcher's
/// (`Dispatcher::reserved_on`).
#[derive(Debug, Clone)]
pub(crate) struct HeadroomPlan {
    pub(crate) reserve_from_unix_ms: u64,
}

impl HeadroomPlan {
    const MAX_WAIT_MS: u64 = 15 * 60_000;

    pub(crate) fn new(waiting_since_unix_ms: u64) -> Self {
        Self {
            reserve_from_unix_ms: waiting_since_unix_ms.saturating_add(Self::MAX_WAIT_MS),
        }
    }
}

/// A queue entry's own identity, minted fresh per entry and unique for the
/// life of the store.
///
/// Deliberately not the request identity. One request may be enqueued, expire,
/// and be enqueued again, and the journal has to tell those apart; the
/// at-most-one-live-entry rule for a request identity is a separate index.
/// The journal keys rows by `(entry_id, sequence)` across every runner
/// incarnation, so a process-local ordinal is not enough: it restarts at zero
/// with each start, and a residency acquisition re-issues the same request and
/// attempt for the same holder, so an id built from the three collided with an
/// earlier process's entry and its rows were dropped (cairn/7261).
pub(crate) type EntryId = String;

/// A claim carried across a link gap onto the connection that came back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HeldClaim {
    pub(crate) claimed_at_unix_ms: u64,
    /// The generation the claim was bound to when the link went: the process
    /// that was running it, and so the one that lost it if the new connection
    /// does not account for it.
    pub(crate) lost_generation: u64,
}

/// Where a live entry stands.
///
/// Terminal states are not represented here because a terminal entry is not
/// live: it leaves the map and its terminal row goes to the journal. Keeping
/// finished entries in memory is what let a map of in-flight work accumulate
/// rows nobody was waiting for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum EntryState {
    /// Waiting for a machine to be chosen. Re-offerable now.
    Queued,
    /// Offered to exactly one machine, which has not answered. Nothing runs.
    Offered {
        executor_id: String,
        generation: u64,
        at_unix_ms: u64,
    },
    /// A machine took responsibility. Work may be running.
    Claimed {
        executor_id: String,
        generation: u64,
        at_unix_ms: u64,
    },
}

impl EntryState {
    pub(crate) fn executor_id(&self) -> Option<&str> {
        match self {
            Self::Queued => None,
            Self::Offered { executor_id, .. } | Self::Claimed { executor_id, .. } => {
                Some(executor_id)
            }
        }
    }

    pub(crate) fn generation(&self) -> Option<u64> {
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

/// How an entry left the queue, for the journal and for the caller that has to
/// answer its waiter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TerminalState {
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

/// One entry: the work, what it needs, where it stands, and who is waiting.
///
/// The placement constraints and the scoring inputs are not copied out of the
/// request into fields of their own. The request already states the platform,
/// the toolchains, the project, the repository, the selector, the pin, the
/// affinity key, the priority, and the mobility, and `choose_executor` reads
/// them from there. A second copy here would be a second home for the same
/// facts, free to drift from the one dispatch actually uses.
pub(crate) struct QueueEntry {
    pub(crate) id: EntryId,
    pub(crate) request: CellRequest,
    pub(crate) admission_kind: CellAdmissionKind,
    /// Whether someone is blocked on this, which admission weighs differently.
    pub(crate) interactive: bool,
    /// The residency the work runs inside, which every offer names and the
    /// machine checks against its own cells to decide whether the work
    /// provisions. `None` for an acquisition, which is what provisions one.
    pub(crate) execution_residency: Option<ResidencyFence>,
    /// What a fresh spill-eligible home acquired by this entry will host,
    /// which the machines it may take must fit after their standing
    /// residents. `None` for anything else.
    pub(crate) hosted_work: Option<HostedWork>,
    pub(crate) requesting_job_id: Option<String>,
    /// The requester's own instant past which this result is not wanted. Taken
    /// from the request and never refreshed, so a re-presentation cannot extend
    /// what the caller said it would wait.
    pub(crate) horizon_unix_ms: u64,
    /// When the request began waiting: the `waiting_since` it states, so a
    /// re-presented request keeps the wait it already did, or its arrival here
    /// when it states none. Clamped to the arrival, so a clock skewed into the
    /// future cannot report a wait that has not happened. The same rule the
    /// executor's own queue applies, so a row reads the same wherever it waits.
    queued_at_unix_ms: u64,
    /// This entry's place in arrival order, the last tiebreak of
    /// [`queue_rank`].
    sequence: u64,
    /// Where this work sits among kinds of waiting work (tenet 1502), the same
    /// seat the dispatcher ranks it by, so a machine's provisioning line and
    /// the dispatcher always agree. A main-cadence attestation of a project's
    /// default branch yields to branch review until its freshness ceiling,
    /// then goes ahead of all of it: the base branch's own observation is what
    /// every branch verdict is compared against, so a burst of branch lanes
    /// may delay it, never keep it unobserved. A deliberate one-off run waits
    /// behind every other kind of work.
    seat: Seat,
    /// The placement read `seat` was last set from; see
    /// [`ExecutionQueue::set_seat`]. Zero for the seat it was queued with.
    seat_read: u64,
    /// First resolution per arrival and candidate, before later profile learning.
    process_evidence_by_executor:
        std::collections::BTreeMap<String, super::assignments::PlacementReplayInputs>,
    pub(crate) state: EntryState,
    /// The latest answer each machine that declined gave, keyed by executor id.
    ///
    /// This is the account of why the entry waits, not what paces it: whether
    /// the machine is asked again is the dispatcher's, by the room figures the
    /// refusal came under ([`super::dispatcher::Dispatcher::decline`]). A
    /// superseded decline is kept rather than erased, so a request that
    /// reaches its horizon can still say who refused it and why.
    pub(crate) declined: HashMap<String, EntryDecline>,
    /// The newest [`BINDING_TAIL`] offer, claim and decline steps, in order,
    /// for the placement record. Pushed only through
    /// [`QueueEntry::push_binding`], which keeps the cap.
    ///
    /// The full history is the entry's own journal rows: every step that is
    /// not folded writes its own `offered`, `queued` (with the decline's
    /// reason and words) or `claimed` row. The chain is the short context a
    /// decision carries, not a second home for that history.
    pub(crate) chain: Vec<BindingEvent>,
    /// How many steps have been dropped from the front of `chain`.
    chain_elided: u64,
    /// Every (machine, reason) this entry has been declined with, for
    /// [`DeclineRecord::Recorded::repeat`], which must not forget a decline
    /// that has scrolled out of the tail.
    declined_reasons: Vec<(String, DeclineReason)>,
    /// Generations of the claiming machine that ended after the latest claim;
    /// `None` before any claim. Counted as steps are pushed, so the answer
    /// does not depend on the claim still being in the tail.
    connection_drops_since_claim: Option<usize>,
    /// The executor protocol the claim's link negotiated. A claim carried
    /// across a reconnect keeps it: the work runs at the version it was placed
    /// at, whatever the link that later answers for it speaks.
    placed_protocol: Option<u32>,
    /// The latest decision placement made for this entry, journaled or not.
    /// Stays with live work, independent of the bounded historical window on
    /// the fleet.
    latest_placement: Option<super::PlacementDecision>,
    /// Signatures (see [`super::selection::decision_signature`]) of the decisions this
    /// entry has journaled, newest last, at most [`JOURNALED_SIGNATURES`].
    /// A set rather than the last one alone: a request parked between two
    /// pressured machines alternates which one is chosen, so consecutive
    /// decisions differ while the entry's situation does not.
    journaled_signatures: VecDeque<String>,
    /// Decisions recorded since the last journaled one without being written,
    /// because their signature was already journaled for this entry.
    unchanged_evaluations: u64,
    headroom: HeadroomPlan,
    /// A re-offer to the machine whose decline is this entry's latest binding
    /// step, not yet journaled. It is journaled when it resolves into anything
    /// other than the same decline again; an identical re-decline folds into
    /// the decline already recorded. Without this, a request parked behind a
    /// pressured machine that posts state every few seconds would append an
    /// offer and a decline to the chain and to the journal on every post for as
    /// long as the pressure lasts.
    reoffer: Option<PendingReoffer>,
    /// How many journal rows this entry has emitted, which is the next row's
    /// `sequence`.
    ///
    /// Not `chain.len()`: settling or taking an entry appends no binding event,
    /// so a terminal row numbered by the chain reuses its last transition's
    /// sequence, and `UNIQUE (entry_id, sequence)` under `INSERT OR IGNORE`
    /// discards it without a word. That is how the journal came to record no
    /// terminal state at all.
    journaled_rows: u64,
    waiter: Option<oneshot::Sender<CellOutcome>>,
    /// Woken whenever this entry's state changes or it leaves the queue, for
    /// the one task waiting on its offer's answer. Per entry, so a claim or a
    /// refusal wakes the task that asked and no other.
    wake: Arc<tokio::sync::Notify>,
}

impl QueueEntry {
    pub(crate) fn identity(&self) -> RequestIdentity {
        (
            self.request.request_id.clone(),
            self.request.attempt_id.clone(),
        )
    }

    /// When this entry's request began waiting; see the field.
    pub(crate) fn queued_at_unix_ms(&self) -> u64 {
        self.queued_at_unix_ms
    }

    /// This entry's place in arrival order; see the field.
    pub(crate) fn sequence(&self) -> u64 {
        self.sequence
    }

    /// Where this entry sits among kinds of waiting work; see the field.
    #[cfg(test)]
    pub(crate) fn seat(&self) -> Seat {
        self.seat
    }

    /// How many binding steps have scrolled out of [`Self::chain`].
    pub(crate) fn chain_elided(&self) -> u64 {
        self.chain_elided
    }

    /// How many of the claiming machine's connections ended after the latest
    /// claim. A claim survives a link gap (it is held and rebound to the next
    /// connection), and every generation that ends under it is one
    /// replacement; generations that ended before the latest claim belong to
    /// an earlier binding. `None` when the entry was never claimed.
    pub(crate) fn connection_drops_since_claim(&self) -> Option<usize> {
        self.connection_drops_since_claim
    }

    /// Append one binding step, keeping the chain to its newest
    /// [`BINDING_TAIL`] steps and every fact read across the whole history.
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

    /// Journal the latest decision if later evaluations were folded after the
    /// last one written, so an entry's journal ends on the decision it
    /// actually last had. Called on every path that takes an entry out.
    fn flush_placement(&mut self, rows: &mut Vec<QueueJournalRow>) {
        if self.unchanged_evaluations == 0 {
            return;
        }
        if let Some(decision) = self.latest_placement.clone() {
            rows.push(placement_row(self, &decision));
        }
    }

    /// Where this entry stands in a line for something one machine does for
    /// one request at a time. Larger is earlier: the seat's tier, then the
    /// executor's own admission order, exactly as the dispatcher ranks it.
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

    /// Whether this entry is waiting for `executor_id`, on `generation`, to
    /// free room: the machine refused it for room, and it is still waiting for
    /// that machine rather than gone elsewhere. See
    /// [`ExecutionQueue::ahead_for_room`].
    fn in_room_line(&self, executor_id: &str, generation: u64, now_unix_ms: u64) -> bool {
        self.in_line(executor_id, generation, now_unix_ms, waits_for_room)
    }

    /// Whether this entry holds a place in a line on `executor_id` resting on
    /// that machine's own refusal of it, on `generation`, for a reason
    /// `waits_for` accepts: offered there now, or queued without having let
    /// its turn pass (see [`EntryDecline::keeps_place_in_line`]).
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

    /// What this entry tells a machine it is being offered.
    ///
    /// Built from `attempt`, the request as placement resolved it for this one
    /// machine, never from the entry's submitted request. The machine charges
    /// exactly what the offer names and later runs, and releases, what the
    /// grant names; the two must be the same request or the claim admits one
    /// reservation (the submitted default, or an unclamped whole-machine
    /// declaration) while the work consumes another.
    ///
    /// `execution_residency` is the entry's own: the fence of the batch the
    /// grant will carry, when that batch runs inside an existing residency.
    pub(crate) fn summary(
        &self,
        attempt: &CellRequest,
        predicted_cost_ms: Option<u64>,
    ) -> OfferSummary {
        debug_assert_eq!(
            (&attempt.request_id, &attempt.attempt_id),
            (&self.request.request_id, &self.request.attempt_id),
            "an offer describes an attempt of this entry"
        );
        OfferSummary {
            shared_memory_grant_id: None,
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

    /// Journal a deferred re-offer ahead of whatever it resolved into.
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

/// What one machine said when it declined one entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EntryDecline {
    /// The connection generation the machine answered on. A decline from an
    /// older link says nothing about the process behind the current one.
    pub(crate) generation: u64,
    pub(crate) reason: DeclineReason,
    /// The machine's own sentence, verbatim.
    pub(crate) detail: Option<String>,
    /// For a disk refusal, the floor it hit and whether reclamation can still
    /// relieve it.
    pub(crate) disk: Option<DiskDecline>,
    pub(crate) at_unix_ms: u64,
    /// The sequence of the room the machine had last announced when it
    /// declined (cairn/7303): a refusal under one room is told apart from one
    /// under the next. `None` from a machine that had announced none.
    pub(crate) room_seq: Option<u64>,
}

impl EntryDecline {
    /// Whether a queued entry refused for something one machine frees (room)
    /// is still waiting for it at `now_unix_ms`: within [`DECLINE_RECHECK_MS`]
    /// of the refusal, and then [`PROVISIONING_TURN_GRACE_MS`] more to take the
    /// machine.
    fn keeps_place_in_line(&self, now_unix_ms: u64) -> bool {
        let offerable_from = self.at_unix_ms.saturating_add(DECLINE_RECHECK_MS);
        now_unix_ms < offerable_from.saturating_add(PROVISIONING_TURN_GRACE_MS)
    }
}

/// Whether a machine's refusal for `reason` says it has no room for the work
/// now: its budget is spent, or a host-pressure floor (memory above all) would
/// be crossed. Both clear as the work running there finishes, which is the
/// room a main-cadence lane takes first.
pub(crate) fn waits_for_room(reason: DeclineReason) -> bool {
    matches!(reason, DeclineReason::Capacity | DeclineReason::Pressure)
}

/// The main-cadence lanes that hold precedence for freed room, keyed by
/// request identity: [`super::purpose::PurposeRegistry::main_cadence_holders`].
pub(crate) type CadencePrecedence = HashMap<RequestIdentity, super::purpose::PurposeKey>;

/// The main-cadence lane a request waits behind for one machine's freed room.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CadenceAhead {
    pub request_id: String,
    pub waiting_since_unix_ms: u64,
    pub key: super::purpose::PurposeKey,
}

/// One machine's room line: the main-cadence lanes waiting for its freed
/// room, front first, and how many other requests' latest placement passed
/// the machine over behind one of them.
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

/// What recording a decline did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeclineRecord {
    /// The entry was not offered to this machine on this generation; nothing
    /// changed.
    Stale,
    /// Recorded. `repeat` says this machine already gave this entry the same
    /// reason before, which is what lets the caller log the first answer of a
    /// kind loudly and the rest quietly.
    Recorded { repeat: bool },
}

impl DeclineRecord {
    #[cfg(test)]
    pub(crate) fn applied(self) -> bool {
        matches!(self, Self::Recorded { .. })
    }
}

/// One recorded transition, appended to `execution_queue`.
///
/// The batch and the request are deliberately absent. They can be large, and
/// the journal exists to explain a binding rather than to reconstruct one --
/// nothing is ever resurrected from it.
#[derive(Debug, Clone)]
pub(crate) struct QueueJournalRow {
    pub(crate) entry_id: EntryId,
    pub(crate) sequence: u64,
    pub(crate) request_id: String,
    pub(crate) attempt_id: String,
    pub(crate) project_id: String,
    pub(crate) state: String,
    pub(crate) executor_id: Option<String>,
    pub(crate) generation: Option<u64>,
    pub(crate) decline_reason: Option<String>,
    pub(crate) detail: Option<String>,
    pub(crate) constraints_json: String,
    pub(crate) scoring_json: String,
    pub(crate) horizon_unix_ms: u64,
    pub(crate) created_at: u64,
}

/// A batch of transitions that must reach the journal as one SQL transaction.
///
/// A generation ending emits its own row and every requeue it caused together,
/// which is what makes "in the same transaction that records the generation
/// end" true rather than merely usual.
pub(crate) type QueueJournalBatch = Vec<QueueJournalRow>;
pub(crate) type QueueJournalSender = mpsc::UnboundedSender<QueueJournalBatch>;

/// What a claim was answered with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ClaimVerdict {
    /// The claim won. The caller sends `Granted` with the work.
    Granted,
    /// The entry had moved on. The caller answers `Lost`; nothing was started.
    Lost,
    /// A queued consumer withdrawal is persisting. Its completion answers
    /// this claim; no second message from the executor is needed.
    Deferred,
}

/// What a generation ending did to the entries bound to it.
///
/// The two halves are deliberately different, and the difference is the whole
/// safety argument: offers are released because nothing was running behind
/// them, and claims are not because something may be.
#[derive(Debug, Default)]
pub(crate) struct GenerationEndSweep {
    /// Offers released back to `Queued`, immediately re-offerable.
    pub(crate) released_offers: Vec<EntryId>,
    /// Claims left bound, for the reattach path to account for.
    pub(crate) held_claims: Vec<RequestIdentity>,
    /// Claims that could not be held because the runner ended this link on
    /// purpose, and that may move: returned to `Queued`.
    pub(crate) requeued_claims: Vec<EntryId>,
    /// Claims that could not be held and could not move. Already answered.
    pub(crate) failed_claims: Vec<RequestIdentity>,
}

/// Why a generation ended, which decides what happens to claimed work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GenerationEndCause {
    /// The link dropped for peer or I/O reasons. The machine is still running
    /// and reconnects on its own, so claimed work is held for it to deliver.
    LinkGap,
    /// The runner ended this link on purpose, or its supervisor declared the
    /// process gone. Claimed work is not coming back on this machine.
    MachineGone,
    /// The runner itself is shutting down. Claimed work is answered as
    /// withdrawn and never requeued: there is no machine to move it to that
    /// this runner will still be here to wait on.
    RunnerStopping { stopped_at_unix_ms: u64 },
}

pub(crate) struct ExecutionQueue {
    entries: Mutex<QueueState>,
    /// Where transitions go to be made durable. Absent means this queue
    /// journals nothing, which is what `Fleet::default()` gives every test:
    /// the queue is always authoritative, and the journal is an optional sink
    /// on top of it rather than a dependency underneath it.
    journal: Mutex<Option<QueueJournalSender>>,
    /// The last journal write that failed, kept rather than thrown so a
    /// synchronous mutation path never has to decide what to do about SQL.
    pub(crate) journal_error: Mutex<Option<String>>,
}

#[derive(Default)]
struct QueueState {
    entries: HashMap<EntryId, QueueEntry>,
    /// At most one live entry per request identity, which is what preserves the
    /// duplicate-submission refusal the pending map used to give.
    by_identity: HashMap<RequestIdentity, EntryId>,
    // Kept even if the entry goes away while cancellation is persisting,
    // so a deferred claim can still be answered Lost.
    queued_withdrawals: HashMap<EntryId, Option<EntryState>>,
    next_sequence: u64,
    /// The binding each answered entry held when it was answered. A claim can
    /// be carried across a reconnect onto a new generation, so the generation
    /// that answers for the work is known only here, at settlement, and is
    /// kept for the awaiting caller to collect.
    settled: SettledBindings,
}

impl QueueState {
    fn has_deferred_claim(&self, id: &str, entry: &QueueEntry) -> bool {
        self.queued_withdrawals.get(id).and_then(Option::as_ref) == Some(&entry.state)
    }
}

/// How many answered entries' bindings the queue keeps for collection. Bounded
/// because a caller that stopped awaiting never collects its own.
const SETTLED_BINDINGS: usize = 256;

/// How many binding steps an entry keeps, and so how many a placement
/// decision carries. Enough to show the current back-and-forth between a few
/// machines; the entry's journal rows hold every step. Unbounded, a request
/// parked for hours between two pressured machines carried thousands of steps
/// into every decision it journaled, so its bytes grew with the square of its
/// wait.
const BINDING_TAIL: usize = 16;

/// How many distinct decision signatures an entry remembers as journaled.
/// Covers the few situations a parked entry cycles between (each machine
/// chosen in turn, all of them declined); a signature that falls out is
/// journaled again when it recurs.
const JOURNALED_SIGNATURES: usize = 8;

/// Identifies the journal release that captures machine-specific replay inputs.
const PLACEMENT_REPLAY_SCHEMA_VERSION: u32 = 2;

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

/// What a caller hands the queue to create an entry.
///
/// The request and nothing more. The queue routes from what the request says;
/// the process batch and the runtime configuration are what a *grant* carries,
/// and the dispatch that sends the grant owns them for as long as the entry
/// lives. A second copy of a batch held under this mutex would cost real memory
/// for a reader that does not exist.
pub(crate) struct NewEntry {
    pub(crate) request: CellRequest,
    pub(crate) admission_kind: CellAdmissionKind,
    pub(crate) interactive: bool,
    pub(crate) execution_residency: Option<ResidencyFence>,
    /// See [`QueueEntry::hosted_work`].
    pub(crate) hosted_work: Option<HostedWork>,
    /// Where the work sits among kinds of waiting work; see
    /// [`QueueEntry::seat`].
    pub(crate) seat: Seat,
}

impl ExecutionQueue {
    /// Install the durable sink. Called once, when the runner has a database.
    pub(crate) fn attach_journal(&self, sender: QueueJournalSender) {
        *self.journal.lock().unwrap() = Some(sender);
    }

    pub(crate) fn live_placements(&self) -> Vec<super::PlacementDecision> {
        self.entries
            .lock()
            .unwrap()
            .entries
            .values()
            .filter_map(|entry| entry.latest_placement.clone())
            .collect()
    }

    /// [`Self::record_placement_signed`] under the decision's own signature,
    /// for tests that have no material facts beyond the decision.
    #[cfg(test)]
    pub(crate) fn record_placement(&self, decision: &super::PlacementDecision) {
        self.record_placement_signed(
            decision,
            super::selection::decision_signature(decision, &[]),
        );
    }

    /// Retain admission evidence in the existing transition journal without
    /// inventing a second queue state or a second persistence stream, under
    /// a signature the caller computed so material facts the decision does
    /// not carry can count as a change.
    ///
    /// The entry's latest decision is always replaced, so the live views stay
    /// current. A row is written only for a signature this entry has not
    /// journaled: a parked request is re-evaluated on every post of every
    /// machine, and writing each pass journaled the same situation thousands
    /// of times. What it skipped is counted on the next row it writes, and
    /// the newest decision is written when the entry leaves (see
    /// [`QueueEntry::flush_placement`]), so an entry's journal holds its first
    /// decision, each material change, and its last.
    pub(crate) fn record_placement_signed(
        &self,
        decision: &super::PlacementDecision,
        signature: String,
    ) {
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

    /// Journal that a machine's own room is closed to the entries waiting on
    /// it (a CPU or memory brake, a provisioning hold, a disk floor). Such an
    /// entry is never offered there, so no decline would ever name the
    /// closure; without this row a request parked behind a brake left no
    /// trace of why. One row per entry, machine and kind of closure (its
    /// scope, reason and number of conditions, never a reading, which moves
    /// every sample), carrying the closure's own detail or its measured
    /// conditions. A room announced with no closure re-arms them, so a brake
    /// that returns is journaled again.
    ///
    /// `holds` is, per waiting entry, the machine, its link generation and
    /// the closures that hold that entry there (filtered by the caller to
    /// those whose scope covers the entry's need; none re-arms).
    pub(crate) fn journal_room_closures(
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

    /// Retract an offer refused by the runner before any frame reached the
    /// machine. This is not evidence of an executor declining the work.
    pub(crate) fn retract_unsent_offer(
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

    /// Resident operations need no capacity entry, but a refused start still
    /// owes the same durable admission evidence as queued work.
    pub(crate) fn record_unqueued_refusal(
        &self,
        request: &CellRequest,
        decision: &super::PlacementDecision,
    ) {
        let super::PlacementOutcome::Refused { diagnostic } = &decision.outcome else {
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
            })
            .to_string(),
            horizon_unix_ms: request.wait_horizon_unix_ms,
            created_at: decision.decided_at_unix_ms,
        }]);
    }

    pub(crate) fn journal_error(&self) -> Option<String> {
        self.journal_error.lock().unwrap().clone()
    }

    /// Admit a new entry, or refuse it because its identity is already live.
    pub(crate) fn enqueue(
        &self,
        new: NewEntry,
        now_unix_ms: u64,
    ) -> Result<(EntryId, oneshot::Receiver<CellOutcome>), ()> {
        let identity = (
            new.request.request_id.clone(),
            new.request.attempt_id.clone(),
        );
        let (waiter, receiver) = oneshot::channel();
        let mut state = self.entries.lock().unwrap();
        if state.by_identity.contains_key(&identity) {
            return Err(());
        }
        let sequence = state.next_sequence;
        state.next_sequence += 1;
        let id = format!("{}-{}-{}", identity.0, identity.1, uuid::Uuid::now_v7());
        let mut entry = QueueEntry {
            id: id.clone(),
            horizon_unix_ms: new.request.wait_horizon_unix_ms,
            queued_at_unix_ms: match new.request.waiting_since_unix_ms {
                0 => now_unix_ms,
                stated => stated.min(now_unix_ms),
            },
            sequence,
            seat: new.seat,
            seat_read: 0,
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

    /// Retain first resolved inputs, including candidates that process fit refuses.
    /// Only new pairs are journaled, once per survey while the arrival is queued.
    pub(super) fn record_process_evidence(
        &self,
        request: &CellRequest,
        evidence_by_executor: &std::collections::BTreeMap<
            String,
            super::assignments::PlacementReplayInputs,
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

    /// Whether this identity is live in the queue at all.
    ///
    /// Nothing in the runner asks this: production paths address an entry by
    /// its id or act on its binding. It exists so a test can state "this work
    /// is still outstanding" without reaching into the queue's internals.
    #[cfg(test)]
    pub(crate) fn holds(&self, identity: &RequestIdentity) -> bool {
        self.entries
            .lock()
            .unwrap()
            .by_identity
            .contains_key(identity)
    }

    pub(crate) fn with_entry<T>(&self, id: &str, read: impl FnOnce(&QueueEntry) -> T) -> Option<T> {
        let state = self.entries.lock().unwrap();
        state.entries.get(id).map(read)
    }

    pub(crate) fn with_entry_by_identity<T>(
        &self,
        identity: &RequestIdentity,
        read: impl FnOnce(&QueueEntry) -> T,
    ) -> Option<T> {
        let state = self.entries.lock().unwrap();
        let id = state.by_identity.get(identity)?;
        state.entries.get(id).map(read)
    }

    /// The entry `identity` names now waits in `seat`, as placement read it
    /// under its lock in read order `read`: another request coalesced onto
    /// its execution ([`super::seat::Seat::of_all`]). Published after that
    /// lock is dropped, so a read older than the one already applied is
    /// ignored rather than undoing it.
    pub(crate) fn set_seat(&self, identity: &RequestIdentity, seat: Seat, read: u64) {
        let mut state = self.entries.lock().unwrap();
        let Some(id) = state.by_identity.get(identity).cloned() else {
            return;
        };
        if let Some(entry) = state.entries.get_mut(&id) {
            if read > entry.seat_read {
                entry.seat = seat;
                entry.seat_read = read;
            }
        }
    }

    pub(crate) fn headroom_plan(&self, id: &str, now_unix_ms: u64) -> Option<HeadroomPlan> {
        self.with_entry(id, |entry| {
            (!entry.interactive
                && !matches!(entry.state, EntryState::Claimed { .. })
                && now_unix_ms < entry.horizon_unix_ms
                && entry
                    .waiter
                    .as_ref()
                    .is_some_and(|waiter| !waiter.is_closed()))
            .then(|| entry.headroom.clone())
        })
        .flatten()
    }

    pub(crate) fn state_of(&self, id: &str) -> Option<EntryState> {
        self.with_entry(id, |entry| entry.state.clone())
    }

    /// An offer with a deferred claim already has an answer from its machine.
    pub(super) fn offer_wait_state(&self, id: &str) -> Option<(EntryState, bool)> {
        let state = self.entries.lock().unwrap();
        let entry = state.entries.get(id)?;
        Some((entry.state.clone(), state.has_deferred_claim(id, entry)))
    }

    /// What wakes when this entry's state changes or it leaves; see the
    /// field.
    pub(crate) fn wake_of(&self, id: &str) -> Option<Arc<tokio::sync::Notify>> {
        self.with_entry(id, |entry| entry.wake.clone())
    }

    /// [`Self::wake_of`] by request identity, with the entry's id and state.
    pub(crate) fn wake_by_identity(
        &self,
        identity: &RequestIdentity,
    ) -> Option<(EntryId, EntryState, Arc<tokio::sync::Notify>)> {
        self.with_entry_by_identity(identity, |entry| {
            (entry.id.clone(), entry.state.clone(), entry.wake.clone())
        })
    }

    /// Record that this entry has been offered to this machine.
    ///
    /// Refuses an entry that is not `Queued`, so two concurrent placement passes
    /// cannot offer the same entry to two machines.
    pub(crate) fn offer(
        &self,
        id: &str,
        executor_id: &str,
        executor_name: &str,
        generation: u64,
        now_unix_ms: u64,
    ) -> bool {
        let mut state = self.entries.lock().unwrap();
        let Some(entry) = state.entries.get_mut(id) else {
            return false;
        };
        // Whether a machine that refused may be asked again is the
        // dispatcher's rule, paced by the room the refusal came under, and
        // only its assignments reach here.
        if entry.state != EntryState::Queued {
            return false;
        }
        let reasks_last_decliner = matches!(
            entry.chain.last(),
            Some(BindingEvent::Declined { executor_id: decliner, .. }) if decliner == executor_id
        );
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

    /// Reserve an actual queue entry against claim, not merely against the
    /// asynchronously reported progress. A requeued claim has already won.
    pub(super) fn reserve_queued_withdrawal(&self, identity: &RequestIdentity) -> Option<EntryId> {
        let mut state = self.entries.lock().unwrap();
        let id = state.by_identity.get(identity)?.clone();
        if state
            .entries
            .get(&id)?
            .connection_drops_since_claim
            .is_some()
            || state.queued_withdrawals.contains_key(&id)
        {
            return None;
        }
        state.queued_withdrawals.insert(id.clone(), None);
        Some(id)
    }

    /// Resume the exact offer that received a claim during persistence.
    /// Removal and claim are one queue transition, so another reservation
    /// cannot take precedence over the already waiting claim.
    pub(super) fn finish_queued_withdrawal(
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

    /// A machine claims an entry it was offered.
    ///
    /// The generation must be the one the offer went out on. Anything else is a
    /// claim from a link that has already ended, and the entry has moved on.
    pub(crate) fn claim(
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

    /// A machine refuses an entry it was offered, and says why.
    ///
    /// The entry returns to `Queued` and the decliner is recorded against this
    /// generation: the machine's last answer to it, which the request's wait
    /// and its refusal at the horizon name.
    ///
    /// A machine that is re-asked and gives the same reason again is one
    /// continuing refusal, not a new step: its decline is refreshed in place
    /// (newest detail, newest time) and nothing is appended to the chain or
    /// the journal.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn decline(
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

    /// The runner gives up on the offer it made at `offered_at_unix_ms`: the
    /// entry returns to the queue exactly as a decline would, but only while
    /// that offer is still the entry's state. A machine's own decline may
    /// follow a claim, so [`Self::decline`] accepts a claimed entry; the
    /// runner's timeout must not, or a claim committed after the waiter last
    /// read the entry would be undone and the work offered twice.
    pub(crate) fn expire_offer(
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
        if entry.state.executor_id() != Some(executor_id)
            || entry.state.generation() != Some(generation)
            || offered_at_unix_ms.is_some_and(|offered_at| {
                !matches!(
                    entry.state,
                    EntryState::Offered { at_unix_ms, .. } if at_unix_ms == offered_at
                )
            })
        {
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
                // The outlook is the part of a continuing disk refusal most
                // likely to change: a sweep finishes, a pass yields.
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
        // The journal's detail carries the typed disk outlook in words, so a
        // hold read from the journal says whether waiting on this machine can
        // help, not only that its disk refused.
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

    /// The machines, among `generations` (executor id to its current link
    /// generation), whose freed room the precedence lane queued as `identity`
    /// takes first. Empty for any other request, and for a main-cadence lane
    /// still yielding before its freshness ceiling.
    pub(crate) fn room_taken_first_on(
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

    /// `executor_id`'s room line on `generation`: see [`RoomLine`].
    pub(crate) fn room_line(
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
                    matches!(decision.outcome, super::PlacementOutcome::Waiting { .. })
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

    /// Every precedence lane waiting for `executor_id`'s freed room on
    /// `generation`, front first: main-cadence lanes past their freshness
    /// ceiling. One still yielding takes no room ahead of anyone.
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
    /// Settle an entry and answer its waiter.
    ///
    /// `bound_to` is checked when given, which is what keeps a result from a
    /// link that has already ended out of a waiter that has moved on.
    pub(crate) fn settle(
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

    /// Take an entry out without answering it, for a caller that owns the
    /// outcome itself.
    pub(crate) fn take(
        &self,
        identity: &RequestIdentity,
        terminal: TerminalState,
        now_unix_ms: u64,
    ) -> Option<QueueEntry> {
        self.take_with_detail(identity, terminal, None, now_unix_ms)
    }

    /// Take an entry out as cancelled, recording why on its terminal row.
    ///
    /// A withdrawal with no stated cause is indistinguishable in the journal
    /// from every other cancellation, which is how a caller that went away
    /// came to be mistaken for work that was never ended.
    pub(crate) fn withdraw(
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

    /// End a generation, in the same critical section that removes its
    /// connection.
    ///
    /// Offers go back to `Queued` unconditionally: nothing was running behind
    /// them, so nothing can be run twice by re-offering them, and an offer that
    /// survived its link is exactly the stuck placement this design exists to
    /// make impossible.
    ///
    /// Claims do not, and that asymmetry is the safety argument. A claimed entry
    /// may be executing on a machine whose link merely dropped; the machine
    /// keeps working and delivers on its next connection. Re-offering it would
    /// dispatch the same work a second time. So a claim is held for the reattach
    /// to account for, and only a runner-initiated close -- where the process is
    /// known to be going away -- moves it, and then only if the work may move at
    /// all.
    ///
    /// `diagnostic` is what a claim that can neither be held nor moved is
    /// answered with. It comes from the caller because only the caller knows why
    /// the link ended, and that sentence is what tells an operator whether to
    /// wait: a connection the runner closed on purpose reads differently from a
    /// machine that was declared gone.
    pub(crate) fn end_generation(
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
                            super::runner_stopping(stopped_at_unix_ms, diagnostic.to_string())
                        }
                        _ => super::executor_unavailable(format!(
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

    /// Re-stamp held work onto the connection that came back.
    ///
    /// What identifies an execution is what it is on the machine, not the link
    /// that carried the order, so a result computed during the gap arrives on
    /// the new generation and has to be accepted there.
    pub(crate) fn rebind(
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

    /// Every identity this machine is bound to, offered or claimed.
    pub(crate) fn identities_bound_to(&self, executor_id: &str) -> Vec<RequestIdentity> {
        let state = self.entries.lock().unwrap();
        state
            .entries
            .values()
            .filter(|entry| entry.state.executor_id() == Some(executor_id))
            .map(QueueEntry::identity)
            .collect()
    }

    /// Answer everything bound to this machine, because none of it is coming.
    ///
    /// Each answer names the machine and the generation the work was bound to,
    /// so a reader of a lost result can tell which link ended.
    pub(crate) fn fail_claims_for(&self, executor_id: &str, diagnostic: &str, now_unix_ms: u64) {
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
                super::executor_unavailable(named),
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

/// A room closure in its own words, or its measured conditions when it
/// states none.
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
            "affinityKey": entry.request.affinity_key,
            "priority": entry.request.priority,
            "seat": entry.seat.describe(now_unix_ms),
            "reservation": entry.request.resource_reservation,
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

/// One decision's journal row: the entry's state row with the decision as its
/// scoring, and the count of evaluations folded since the entry's previous
/// decision row.
///
/// `placementDecision` stays the first key: the journal's reader selects
/// decision rows by that prefix.
fn placement_row(entry: &mut QueueEntry, decision: &super::PlacementDecision) -> QueueJournalRow {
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
    let mut scoring = serde_json::json!({
        "placementDecision": decision,
        "placement_replay_schema_version": PLACEMENT_REPLAY_SCHEMA_VERSION,
    });
    if entry.unchanged_evaluations > 0 {
        scoring["unchangedEvaluations"] = entry.unchanged_evaluations.into();
    }
    entry.unchanged_evaluations = 0;
    row.scoring_json = scoring.to_string();
    row.detail = Some(match &decision.outcome {
        super::PlacementOutcome::Refused { diagnostic }
        | super::PlacementOutcome::Waiting { diagnostic } => diagnostic.clone(),
        _ => "placement decision".into(),
    });
    row
}

pub(crate) fn disk_decline_summary(disk: &DiskDecline) -> String {
    let outlook = match disk.outlook {
        DiskReliefOutlook::InFlight => "a storage sweep is running and may relieve it".to_string(),
        DiskReliefOutlook::Relieved => {
            "the last pressure pass relieved the volume; this is new growth".to_string()
        }
        DiskReliefOutlook::Unrelieved { held_bytes } => format!(
            "the last pressure pass ran every permitted rung and fell short ({held_bytes} bytes held by policy); waiting here will not help"
        ),
        DiskReliefOutlook::CleanupFailed => "the storage sweep failed and admission is latched".to_string(),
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

/// The journal's spelling of a decline reason, which is also the set the table's
/// CHECK constraint accepts.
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
    /// The binding an answered entry held when it was answered, collected once
    /// by the caller that awaited it.
    pub(crate) fn take_settled_binding(&self, identity: &RequestIdentity) -> Option<(String, u64)> {
        self.entries.lock().unwrap().settled.take(identity)
    }

    /// Record the protocol the link that claimed `identity` negotiated.
    pub(crate) fn record_placed_protocol(&self, identity: &RequestIdentity, protocol: u32) {
        let mut state = self.entries.lock().unwrap();
        let Some(id) = state.by_identity.get(identity).cloned() else {
            return;
        };
        if let Some(entry) = state.entries.get_mut(&id) {
            entry.placed_protocol = Some(protocol);
        }
    }

    /// The protocol the claim on `identity` was placed at, if it was recorded.
    pub(crate) fn placed_protocol_of(&self, identity: &RequestIdentity) -> Option<u32> {
        self.with_entry_by_identity(identity, |entry| entry.placed_protocol)
            .flatten()
    }

    /// Which machine and generation an identity is bound to, if any.
    pub(crate) fn binding_of(&self, identity: &RequestIdentity) -> Option<(String, u64)> {
        self.with_entry_by_identity(identity, |entry| {
            Some((
                entry.state.executor_id()?.to_string(),
                entry.state.generation()?,
            ))
        })
        .flatten()
    }

    /// The machine and link generation a claim on `identity` is bound to now;
    /// `None` while it is only offered, or once it has settled.
    pub(crate) fn claim_binding_of(&self, identity: &RequestIdentity) -> Option<(String, u64)> {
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

    /// Every bound entry a job owns at a priority `ends` selects, for
    /// cancelling that job's work.
    pub(crate) fn bindings_for_job(
        &self,
        job_id: &str,
        ends: impl Fn(super::CellPriority) -> bool,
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

    /// Which machine has *claimed* this identity, if any.
    ///
    /// Distinct from [`Self::binding_of`], which also answers for a mere offer.
    /// Only a claim means something may be running, and only something that may
    /// be running is worth sending a `Cancel` about.
    pub(crate) fn claimed_binding_of(&self, identity: &RequestIdentity) -> Option<(String, u64)> {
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

    /// Every identity bound to exactly this link, offered or claimed.
    pub(crate) fn identities_on_generation(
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

    /// The request ids somebody is still waiting for that this link holds:
    /// those bound to it, offered or claimed, and those of `reserved` (the
    /// entries it was asked to hold room for) still queued. One read under
    /// the queue's lock, so an entry moving between queued and offered to
    /// this link is named in either state and never missed between two.
    pub(crate) fn waiting_request_ids(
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

    /// Every entry no machine has claimed, as a row of the fleet's waiting room.
    ///
    /// Work waits for room here, not on a machine: an executor holds only what
    /// it claimed, and reports claimed work as executing. So this queue is the
    /// only place a request waiting for capacity can be seen, by the operator's
    /// panel and by anything else that asks what a job still has in flight.
    pub(crate) fn waiting_rows(&self) -> Vec<QueuedCellRequest> {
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
                        .map(super::queued_placement_evidence),
                }
            })
            .collect()
    }

    /// Stamp `executor_id`'s latest refusal of entry `id` with the sequence of
    /// the room that machine had last announced (cairn/7303), so the account of
    /// a queued request says which room it was refused under.
    pub(crate) fn note_decline_room(&self, id: &str, executor_id: &str, room_seq: u64) {
        let mut state = self.entries.lock().unwrap();
        if let Some(decline) = state
            .entries
            .get_mut(id)
            .and_then(|entry| entry.declined.get_mut(executor_id))
        {
            decline.room_seq = Some(room_seq);
        }
    }

    /// The live identity, including an entry no machine has been offered yet.
    pub(crate) fn attempt_identity_of(&self, request_id: &str) -> Option<RequestIdentity> {
        self.entries
            .lock()
            .unwrap()
            .entries
            .values()
            .find(|entry| entry.request.request_id == request_id)
            .map(QueueEntry::identity)
    }

    /// The live attempt of a request id, and where it is bound.
    ///
    /// A request id addresses at most one live attempt, which is what lets a
    /// caller that knows only the request name cancel the right work.
    pub(crate) fn attempt_binding_of(&self, request_id: &str) -> Option<(String, String, u64)> {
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

    /// The placement class the live attempt of a request id was queued under.
    pub(crate) fn work_class_of(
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

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.entries.lock().unwrap().entries.len()
    }
}

/// Drain queue transitions into the durable journal.
///
/// The channel IS the append and this task IS the consumer, so ordering is the
/// channel's and no mutation path ever awaits SQL: `Fleet`'s queue transitions
/// are synchronous and hold a `std::sync::Mutex`, and a journal write in front
/// of one would put a database round trip inside the dispatch path.
///
/// Each batch becomes one transaction. That is what makes the generation-end
/// sweep's promise true rather than merely usual: the row recording the
/// generation end and every requeue it caused land together or not at all.
pub(crate) fn spawn_queue_journal(
    db: std::sync::Arc<cairn_core_base::storage::LocalDb>,
    runner_incarnation: String,
    queue: std::sync::Arc<ExecutionQueue>,
) {
    let (sender, mut receiver) = mpsc::unbounded_channel::<QueueJournalBatch>();
    queue.attach_journal(sender);
    // The consumer must not retain the queue that owns its sender. Otherwise
    // dropping the fleet can never close the channel and release the database.
    let queue = std::sync::Arc::downgrade(&queue);
    let on_spawn_failure = queue.clone();
    // The consumer spawns nothing, so a runtime of its own is enough when the
    // caller has none.
    crate::orchestrator::spawn_onto(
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
            // Rows the insert ignored because their `(entry_id, sequence)` was
            // already journaled. Each one is a transition the journal does
            // not record, so it is counted and said, never swallowed.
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
                // Recorded rather than thrown. The queue is authoritative and
                // keeps working; what is lost is explanation, not correctness.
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

/// The journal's next runner incarnation after `?1` in index order: one seek
/// into `idx_execution_queue_live`, so listing every incarnation costs one
/// seek per incarnation rather than a pass over the journal.
const NEXT_INCARNATION: &str = "SELECT runner_incarnation FROM execution_queue
     WHERE runner_incarnation > ?1
     ORDER BY runner_incarnation
     LIMIT 1";

/// The entries of ONE incarnation whose latest row is still non-terminal.
///
/// Bounding the question to one incarnation is the whole point. Asked of the
/// whole journal, "is this the entry's latest row" visits every row: most rows
/// are in an open state (each finished entry leaves its queued, offered and
/// claimed rows behind), so filtering on state selects nearly everything.
/// Asked of one incarnation it is a range of `idx_execution_queue_live` plus one
/// probe of the `(entry_id, sequence)` index per row in it.
const OPEN_ENTRIES_OF_INCARNATION: &str = "SELECT live.entry_id, live.sequence
     FROM execution_queue live
     WHERE live.runner_incarnation = ?1
       AND live.state IN ('queued', 'offered', 'claimed')
       AND NOT EXISTS (
           SELECT 1 FROM execution_queue newer
           WHERE newer.entry_id = live.entry_id AND newer.sequence > live.sequence)";

/// One entry's expiry row, rechecked against the journal as it is written: a
/// point lookup and one index probe, so a row that stopped being the latest
/// between the read that found it and this write is skipped, not expired.
///
/// The expiry is not a placement decision, so it never copies one: when the
/// latest row carried a decision, the expiry's scoring is empty and a reader
/// of decisions falls through to that row.
/// `examples/explain_queue_expiry.rs` mirrors this statement.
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
         CASE WHEN live.scoring_json LIKE '{\"placementDecision\":%' THEN '{}'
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

/// What one start's sweep closed.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct IncarnationSweep {
    pub(crate) incarnations_closed: usize,
    pub(crate) entries_expired: u64,
}

/// Close entries previous runner incarnations left open.
///
/// Nothing is resurrected. The waiters those entries answered were in-process
/// futures of a process that has ended, so the only honest thing to record is
/// that they expired with it.
///
/// Incarnation by incarnation, skipping every one an earlier start already
/// closed (`execution_queue_closed_incarnations`), so a start pays for the
/// processes since the last sweep and not for the journal's whole history. For
/// each, finding its open entries is a pooled read, so the engine's read bound
/// interrupts a runaway one and nothing it held needs rolling back; the write
/// that follows is one point insert per open entry, which a dead process's
/// in-memory queue bounds, plus the incarnation's closed marker in the same
/// transaction. A sweep that fails part-way keeps what it closed, and the next
/// start resumes at the first incarnation it did not.
pub(crate) async fn expire_previous_incarnations(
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
    // A runner can die after registering capture rows but before making its
    // first queue entry. Its receipt still names the runner that owned admission.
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

/// Test seams on the fleet that drive this queue's own transitions. Kept here,
/// off the executor wire path, because they change nothing a peer receives.
#[cfg(any(test, feature = "test-utils"))]
impl super::Fleet {
    /// Put one command batch for `job_id` in the queue exactly as a real
    /// dispatch leaves it: offered to the colocated executor attached at
    /// `generation`, then claimed by it. For tests outside this crate that
    /// need a running batch a job-level cancel must reach.
    pub fn claim_job_command_for_test(
        &self,
        request_id: &str,
        job_id: &str,
        generation: u64,
    ) -> tokio::sync::oneshot::Receiver<super::CellOutcome> {
        // An agent's run batch, as `mcp::handlers::run` submits one.
        self.claim_job_work_for_test(
            request_id,
            job_id,
            generation,
            super::CellPriority::AgentInteractive,
        )
    }

    /// [`Self::claim_job_command_for_test`] at `priority`: a check lane of the
    /// job at `ReviewCheck` or `WriteCheck`.
    pub fn claim_job_work_for_test(
        &self,
        request_id: &str,
        job_id: &str,
        generation: u64,
        priority: super::CellPriority,
    ) -> tokio::sync::oneshot::Receiver<super::CellOutcome> {
        let now = super::unix_time_ms();
        let request = super::CellRequest {
            request_id: request_id.into(),
            attempt_id: format!("{request_id}-attempt"),
            project_id: "p".into(),
            repository: super::RepositoryLocator::ColocatedPath {
                project_id: "p".into(),
                repository_id: "p".into(),
                absolute_path: "/repo".into(),
            },
            base_commit: "base".into(),
            command: "cargo test --workspace".into(),
            command_class: cairn_common::executor_protocol::CellCommandClass::CargoTest,
            placement_work_class: super::PlacementWorkClass::AgentSessions,
            owner: None,
            cwd: String::new(),
            env: Vec::new(),
            priority,
            wait_horizon_unix_ms: now + 60_000,
            waiting_since_unix_ms: 0,
            timeout_ms: 60_000,
            mutation_policy: super::MutationPolicy::PureVerdict,
            requesting_job_id: Some(job_id.into()),
            affinity_key: None,
            executor: None,
            pinned_executor_id: None,
            placement_mobility: Default::default(),
            verdict_platforms: Vec::new(),
            avoided_executor_ids: Vec::new(),
            project_requirements: Default::default(),
            sealed_workspace_check: None,
            command_resource_identity: None,
            resource_reservation: Default::default(),
            learned_estimate: None,
            scratch_sync: None,
            pin_basis: None,
            home_affinity: None,
            publication: None,
            required_peer_features: Vec::new(),
            fenced_spawn: false,
        };
        let (entry_id, receiver) = self
            .queue
            .enqueue(
                NewEntry {
                    request,
                    admission_kind: super::CellAdmissionKind::Command,
                    interactive: false,
                    execution_residency: None,
                    hosted_work: None,
                    seat: crate::fleet::seat::Seat::Ordinary,
                },
                now,
            )
            .expect("a fresh request identity enqueues");
        assert!(self.queue.offer(
            &entry_id,
            super::COLOCATED_EXECUTOR_ID,
            super::COLOCATED_EXECUTOR_ID,
            generation,
            now
        ));
        assert_eq!(
            self.queue
                .claim(&entry_id, super::COLOCATED_EXECUTOR_ID, generation, now),
            ClaimVerdict::Granted
        );
        receiver
    }

    /// Put one command batch in the queue as a request the colocated machine
    /// refused for its project's provisioning hold, `holder` having taken it:
    /// queued, claimed by nobody.
    pub fn decline_for_provisioning_for_test(
        &self,
        request_id: &str,
        holder: &str,
        generation: u64,
    ) -> tokio::sync::oneshot::Receiver<super::CellOutcome> {
        let now = super::unix_time_ms();
        let (entry_id, receiver) = self
            .queue
            .enqueue(
                NewEntry {
                    request: super::CellRequest {
                        request_id: request_id.into(),
                        attempt_id: format!("{request_id}-attempt"),
                        project_id: "p".into(),
                        repository: super::RepositoryLocator::ColocatedPath {
                            project_id: "p".into(),
                            repository_id: "p".into(),
                            absolute_path: "/repo".into(),
                        },
                        base_commit: "base".into(),
                        command: "bun run codex:pin status".into(),
                        command_class: cairn_common::executor_protocol::CellCommandClass::Other,
                        placement_work_class: super::PlacementWorkClass::AgentSessions,
                        owner: None,
                        cwd: String::new(),
                        env: Vec::new(),
                        priority: super::CellPriority::AgentInteractive,
                        wait_horizon_unix_ms: now + 60_000,
                        waiting_since_unix_ms: 0,
                        timeout_ms: 60_000,
                        mutation_policy: super::MutationPolicy::PureVerdict,
                        requesting_job_id: None,
                        affinity_key: None,
                        executor: None,
                        pinned_executor_id: None,
                        placement_mobility: Default::default(),
                        verdict_platforms: Vec::new(),
                        avoided_executor_ids: Vec::new(),
                        project_requirements: Default::default(),
                        sealed_workspace_check: None,
                        command_resource_identity: None,
                        resource_reservation: Default::default(),
                        learned_estimate: None,
                        scratch_sync: None,
                        pin_basis: None,
                        home_affinity: None,
                        publication: None,
                        required_peer_features: Vec::new(),
                        fenced_spawn: false,
                    },
                    admission_kind: super::CellAdmissionKind::Command,
                    interactive: true,
                    execution_residency: None,
                    hosted_work: None,
                    seat: crate::fleet::seat::Seat::Ordinary,
                },
                now,
            )
            .expect("a fresh request identity enqueues");
        assert!(self.queue.offer(
            &entry_id,
            super::COLOCATED_EXECUTOR_ID,
            super::COLOCATED_EXECUTOR_ID,
            generation,
            now
        ));
        let recorded = self.queue.decline(&entry_id, super::COLOCATED_EXECUTOR_ID, generation, super::DeclineReason::ProjectProvisioning, Some(format!(
                "project p is provisioning for request {holder}; a project provisions one cell at a time"
            )), None, now);
        assert!(matches!(recorded, DeclineRecord::Recorded { .. }));
        receiver
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use cairn_common::executor_protocol::{
        CellCommandClass, MutationPolicy, PlacementMobility, PlacementWorkClass, RepositoryLocator,
    };
    use cairn_common::wire_vocabulary::CellPriority;
    use cairn_core_base::storage::RowExt;

    /// Journal rows for `entries` entries of `incarnation`, each queued then
    /// offered, then completed, except every `open_every`th entry (counting
    /// from the first), which stops at claimed and so is left open.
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

    /// A start writes one expiry row for each entry an earlier incarnation left
    /// open and for nothing else: not a finished entry, not one an earlier
    /// sweep already closed, not its own. Each incarnation it sweeps is marked
    /// closed, so the next start sweeps only what came after.
    #[tokio::test]
    async fn a_start_closes_exactly_the_entries_earlier_incarnations_left_open() {
        let db = cairn_core_base::storage::migrated_test_db("queue_expiry_semantics.db").await;
        seed_incarnation(&db, "runner-1", 4, 2).await; // entries 0 and 2 open
        seed_incarnation(&db, "runner-2", 3, 3).await; // entry 0 open
        seed_incarnation(&db, "runner-3", 2, 1).await; // this start's own

        // A journal from before closed incarnations were recorded: the sweep
        // then already expired runner-1's entry 2 under runner-2.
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

        // The same start again finds nothing to do.
        assert_eq!(
            expire_previous_incarnations(&db, "runner-3").await.unwrap(),
            IncarnationSweep::default()
        );
        // The next start closes runner-3's own two open entries and skips the
        // incarnations runner-3 closed; the expiry rows runner-3 wrote are
        // terminal and are not mistaken for open entries of its own.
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

    /// The sweep's expensive half, finding open entries, never runs inside a
    /// write transaction: it is pooled reads, which the read bound covers and
    /// the engine can interrupt with nothing to roll back. What it writes is one
    /// short transaction per incarnation it closes, and nothing at all when
    /// there is nothing left to close. (A write held for hours by the
    /// whole-journal statement this replaced is what blocked every checkpoint.)
    /// An expiry is not a decision. When the entry's latest row carried one,
    /// the expiry does not copy it (a parked entry's decision was the largest
    /// thing in the journal); a state row's small scoring is kept.
    #[tokio::test]
    async fn restart_expiry_does_not_copy_the_snapshot() {
        let db = cairn_core_base::storage::migrated_test_db("queue_expiry_snapshot.db").await;
        db.execute(
            "INSERT INTO execution_queue(
                 event_id, entry_id, sequence, runner_incarnation, request_id, attempt_id,
                 project_id, state, constraints_json, scoring_json, horizon_unix_ms, created_at)
             VALUES ('decided:0', 'decided', 0, 'runner-1', 'request-d', 'attempt', 'p',
                     'queued', '{}', '{\"placementDecision\":{\"requestId\":\"request-d\"}}', 0, 1),
                    ('stated:0', 'stated', 0, 'runner-1', 'request-s', 'attempt', 'p',
                     'offered', '{}', '{\"priority\":\"reviewCheck\"}', 0, 1)",
            (),
        )
        .await
        .unwrap();
        let sweep = expire_previous_incarnations(&db, "runner-2").await.unwrap();
        assert_eq!(sweep.entries_expired, 2);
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
        let feature = cairn_common::executor_protocol::PeerFeature::ALL[0];
        rich_request.required_peer_features = vec![feature];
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
        assert_eq!(
            constraints["requiredPeerFeatures"],
            serde_json::json!([feature.name()])
        );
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
        assert_eq!(scoring["placement_replay_schema_version"], 2);
        assert!(scoring.get("processEvidenceByExecutor").is_none());
        assert!(scoring.get("hardKeyFactsByExecutor").is_none());
        let evidence = super::super::resource_profiles::ProcessEvidence {
            unmeasured_compile: true,
            slot_tree: Some(super::super::resource_profiles::SlotTree {
                jobs: 8,
                tree_bytes: 1234,
            }),
            ..Default::default()
        };
        let replay_input = |process_evidence| super::super::assignments::PlacementReplayInputs {
            process_evidence,
            hard_key: super::super::placement_facts::HardKeyFacts {
                total_bytes: Some(64 << 30),
                standing_bytes: Some(8 << 30),
                memory_budget_bytes: Some(48 << 30),
                bound_bytes: None,
                context: "device:machine".into(),
                kernel_kills: true,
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
        let recorded: super::super::resource_profiles::ProcessEvidence =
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
            super::super::PlacementOutcome::Waiting {
                diagnostic: "waiting on drain".into(),
            },
            super::super::PlacementOutcome::Refused {
                diagnostic: "drain refuses".into(),
            },
        ] {
            let decision = super::super::placement_decision(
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
            assert_eq!(json["placement_replay_schema_version"], 2);
            let restored: super::super::PlacementDecision =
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
                    seat: crate::fleet::seat::Seat::Ordinary,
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
    fn aging_entitlement_excludes_interactive_expired_and_withdrawn_requests() {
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
        assert!(queue.headroom_plan(&interactive, 2).is_none());
    }

    pub(crate) fn request(request_id: &str, mobility: PlacementMobility) -> CellRequest {
        CellRequest {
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
            home_affinity: None,
            publication: None,
            required_peer_features: Vec::new(),
            fenced_spawn: false,
        }
    }

    pub(in crate::fleet) fn enqueue(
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
                    seat: crate::fleet::seat::Seat::Ordinary,
                },
                1,
            )
            .expect("a fresh identity enqueues")
    }

    /// The waiting room is this queue, so its rows come from here: an entry is
    /// waiting until a machine claims it, and it reports the wait its requester
    /// says it already did rather than the age of this enqueue.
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
            seat: crate::fleet::seat::Seat::Ordinary,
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

    /// The regression guard for the double-run this design avoids.
    ///
    /// A claim means a machine took responsibility and may be executing. A link
    /// dropping is not evidence that it stopped -- the machine keeps working and
    /// delivers on its next connection -- so requeueing here would dispatch the
    /// same work to a second machine while the first still runs it.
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

        // The machine comes back and the entry re-stamps onto the new link, so
        // the result it computed across the gap is accepted there.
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

    /// A runner-initiated close is different: the process behind the link is
    /// being recycled, so work that may move goes back to the queue and work
    /// that cannot is answered.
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

    /// A claim that arrives after its entry moved on is answered rather than
    /// honoured, which is what keeps a stale link from binding work twice.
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

    /// An entry whose requester stopped waiting leaves the queue, and leaves it
    /// completely: the identity is free, so a genuine retry is not refused as a
    /// duplicate of work nobody is waiting for any more.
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

    /// One live entry per request identity, which is what preserves the
    /// duplicate-submission refusal.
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
                    seat: crate::fleet::seat::Seat::Ordinary,
                },
                1,
            )
            .is_err());

        // Settling it frees the identity for a genuine second attempt.
        queue.settle(
            &("r".to_string(), "attempt".to_string()),
            None,
            TerminalState::Completed,
            super::super::executor_unavailable("done".into()),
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
                    seat: crate::fleet::seat::Seat::Ordinary,
                },
                3,
            )
            .is_ok());
    }

    /// Cancelling an entry that was only ever offered leaves nothing to stop,
    /// because an offer starts nothing. Only a claim names a machine worth
    /// sending a Cancel to.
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

    /// The chaos case this design exists to close (cairn/4380): a machine that
    /// is killed between being offered work and answering. Nothing was running
    /// behind the offer, so the entry is simply free again and the next machine
    /// takes it — with no parked state anywhere, and nothing waiting out a
    /// timer.
    #[test]
    fn work_offered_to_a_machine_that_dies_lands_on_the_next_one() {
        let queue = ExecutionQueue::default();
        let (entry, _waiter) = enqueue(&queue, "r", PlacementMobility::SpillEligible);
        assert!(queue.offer(&entry, "first", "first", 3, 2));

        // The link dies before the claim arrives.
        let sweep = queue.end_generation("first", 3, GenerationEndCause::LinkGap, "gone", 3);
        assert_eq!(sweep.released_offers, vec![entry.clone()]);

        // The second machine is offered it and takes it.
        assert!(queue.offer(&entry, "second", "second", 1, 4));
        assert_eq!(queue.claim(&entry, "second", 1, 5), ClaimVerdict::Granted);
        assert!(matches!(
            queue.state_of(&entry),
            Some(EntryState::Claimed { ref executor_id, .. }) if executor_id == "second"
        ));

        // A claim from the dead link cannot bind the work a second time.
        assert_eq!(queue.claim(&entry, "first", 3, 6), ClaimVerdict::Lost);

        // The whole account of what happened is the chain, and nothing in it is
        // a park.
        let chain = queue.with_entry(&entry, |held| held.chain.clone()).unwrap();
        assert_eq!(chain.len(), 4);
        assert!(matches!(chain[1], BindingEvent::GenerationEnded { .. }));
    }

    /// A machine that refuses for want of memory does not hold the work while it
    /// waits for room: the entry is on another machine immediately, without any
    /// timer between the refusal and the next offer.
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

    /// cairn/7189: one entry, one offer, one claim. While the entry is offered
    /// to the machine that freed first, a second machine freeing at the same
    /// moment is refused an offer; a late claim from the machine that declined
    /// on the same link is lost; and once one claim is granted no other claim,
    /// repeated or stale, binds the work again.
    #[test]
    fn machines_freeing_together_yield_exactly_one_grant() {
        let queue = ExecutionQueue::default();
        let (entry, _waiter) = enqueue(&queue, "r", PlacementMobility::SpillEligible);
        assert!(queue.offer(&entry, "a", "a", 1, 2));
        assert!(queue
            .decline(&entry, "a", 1, DeclineReason::Pressure, None, None, 3)
            .applied());

        // A and B both post room in the same instant.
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

    /// A decision whose only rejections are `rejected`, waiting.
    fn waiting_on(
        request_id: &str,
        at: u64,
        rejected: Vec<(
            &str,
            cairn_common::executor_protocol::PlacementRejectionReason,
        )>,
    ) -> super::super::PlacementDecision {
        super::super::placement_decision(
            &request(request_id, PlacementMobility::SpillEligible),
            at,
            None,
            None,
            super::super::PlacementOutcome::Waiting {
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

    fn drain_rows(
        receiver: &mut mpsc::UnboundedReceiver<QueueJournalBatch>,
    ) -> Vec<QueueJournalRow> {
        let mut rows = Vec::new();
        while let Ok(batch) = receiver.try_recv() {
            rows.extend(batch);
        }
        rows
    }

    fn is_decision_row(row: &QueueJournalRow) -> bool {
        row.scoring_json.starts_with("{\"placementDecision\":")
    }

    /// The runner's offer timeout reads the entry as offered, and the
    /// machine's claim commits before the timeout acts. The expiry matches
    /// only the offer still outstanding, so the claim stands; a later offer of
    /// the same entry is not expired by a timer set for an earlier one.
    #[test]
    fn an_offer_expiry_never_undoes_a_claim_or_a_later_offer() {
        let queue = ExecutionQueue::default();
        let (entry, _waiter) = enqueue(&queue, "raced", PlacementMobility::SpillEligible);
        assert!(queue.offer(&entry, "m", "m", 1, 1_000));
        assert_eq!(queue.claim(&entry, "m", 1, 1_500), ClaimVerdict::Granted);
        assert_eq!(
            queue.expire_offer(&entry, "m", 1, 1_000, "timed out".into(), 11_000),
            DeclineRecord::Stale
        );
        assert!(matches!(
            queue.state_of(&entry),
            Some(EntryState::Claimed { .. })
        ));
        // The generic decline, a machine's own answer, still applies.
        assert!(matches!(
            queue.decline(&entry, "m", 1, DeclineReason::Pressure, None, None, 12_000),
            DeclineRecord::Recorded { .. }
        ));

        assert!(queue.offer(&entry, "m", "m", 1, 13_000));
        assert_eq!(
            queue.expire_offer(&entry, "m", 1, 1_000, "timed out".into(), 14_000),
            DeclineRecord::Stale,
            "a timer for an earlier offer"
        );
        assert!(matches!(
            queue.expire_offer(&entry, "m", 1, 13_000, "timed out".into(), 23_000),
            DeclineRecord::Recorded { .. }
        ));
        assert_eq!(queue.state_of(&entry), Some(EntryState::Queued));
    }

    /// The measured shape of the growth: a request parked for hours between
    /// two machines that take turns refusing it for memory, each refusal in
    /// fresh words, and placement re-evaluating it after every answer. Its
    /// situation never changes, so its journal holds a decision for each of
    /// the two situations and the last one, not one per evaluation, and no
    /// decision carries more than the binding tail. Every offer and decline
    /// still writes its own small state row, which is the decline time series
    /// the forensics read.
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
            super::super::executor_unavailable("gone".into()),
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
        let restored: super::super::PlacementDecision =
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

        // queued, then an offer and a decline row per evaluation, then the
        // terminal row: the decline time series, each row small.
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

    /// What changes the situation journals it: a new kind of rejection, a
    /// different outcome, a reconnect bound that moves to another minute. The
    /// same bound within its minute does not.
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
        let mut journaled = |decision: super::super::PlacementDecision| {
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
        refused.outcome = super::super::PlacementOutcome::Refused {
            diagnostic: "at the horizon".into(),
        };
        assert_eq!(journaled(refused), 1);
    }

    /// The tail keeps the newest steps and counts the rest, and nothing read
    /// across the whole history forgets what scrolled out: a machine whose
    /// first refusal is long gone still refuses as a repeat.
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

    /// A claim is carried across every link gap of the machine holding it, and
    /// each generation that ends under it is one replacement. Generations that
    /// ended before the latest claim belong to an earlier binding and do not
    /// count against this one, and the count survives the claim scrolling out
    /// of the binding tail.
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

    /// A machine posting new state makes it offerable again, but what it said
    /// stays on the entry: a request that runs out its horizon in the instant
    /// between that post and the next answer must still be able to say who
    /// refused it and why.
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

    /// A request parked behind a machine's brake is never offered there, so
    /// no decline names the brake. The closure itself is journaled against
    /// it: once, naming the machine, the hold class and the measured detail;
    /// not again while the brake stands; and again when it returns after the
    /// room reopened (cairn/6227's parked specimen).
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

    fn journaled_states(receiver: &mut mpsc::UnboundedReceiver<QueueJournalBatch>) -> Vec<String> {
        let mut states = Vec::new();
        while let Ok(batch) = receiver.try_recv() {
            states.extend(batch.into_iter().map(|row| row.state));
        }
        states
    }

    /// A request parked behind a pressured machine is re-asked every time the
    /// machine posts state, which is every few seconds. The same answer again
    /// is one continuing refusal: it refreshes the recorded decline rather than
    /// growing the chain and the journal by two rows per post for as long as
    /// the pressure lasts.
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

        // A different answer is a new step, and the re-offer that produced it
        // is journaled ahead of it.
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

        // And a re-offer that is finally claimed is journaled before the claim.
        assert!(queue.offer(&entry, "machine", "machine", 1, 50_000));
        assert_eq!(
            queue.claim(&entry, "machine", 1, 50_001),
            ClaimVerdict::Granted
        );
        assert_eq!(journaled_states(&mut journal), vec!["offered", "claimed"]);
    }

    /// A residency acquisition re-issues the same request and attempt for the
    /// same holder, and a new process's ordinal starts at zero again. The
    /// second lifecycle keeps its own journal, a row the journal already holds
    /// is said rather than dropped silently, and retention a week later takes
    /// only the lifecycle that ended.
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

        // The next process: its sweep expires the first entry, and its
        // ordinal is back at zero when the same request and attempt arrive.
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

        // A row whose entry and sequence are already journaled is ignored by
        // the insert, and that is said.
        let mut repeated = journal_row_for_test(&second_id);
        repeated.sequence = 0;
        second.journal(vec![repeated]);
        let (_marker, _again) = enqueue(&second, "marker-2", PlacementMobility::SpillEligible);
        landed("marker-2", "runner-2");
        second.journal_error().expect("the ignored row is reported");

        // A week after the first lifecycle ended, retention takes it and
        // leaves the live one.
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
