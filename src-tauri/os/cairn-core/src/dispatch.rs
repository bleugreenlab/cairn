//! Shared tool dispatch for first-party MCP callback hosts.
//!
//! Two of the four typed secret crossings live here (CAIRN-3822). Inbound,
//! [`crate::security::CheckedInvocation`] stands between a parsed request and
//! every handler, so a model-originated call carrying a registered credential is
//! refused before it can produce a side effect. Outbound, every result leaves as
//! an [`crate::security::ObservedSafe`], so no return branch — success, handler
//! error, refusal, reminder — can skip sanitization.

use crate::security::{CheckedInvocation, Crossing, ObservedSafe, Sanitize};
use cairn_platform::stack::off_frame;

/// A dispatched tool call's result: the handler's `content` plus any
/// system-reminder bodies the augmentation layer collected for this run.
///
/// Augmentation is data-only — it never splices reminder text into `content`,
/// so a handler that returns structured JSON (the read-batch envelope, a change
/// report) stays parseable end-to-end. The CLI assembles the model-visible text
/// at the transport edge: `content` first, then each reminder wrapped in a
/// `<system-reminder>` block, in delivery order.
#[derive(Debug, Clone, Default)]
pub struct DispatchOutput {
    pub content: String,
    pub reminders: Vec<String>,
    /// Set when a fence refused the call before any handler ran, so nothing
    /// it asked for was done; `content` is then the refusal's sentence. It
    /// rides to the client as
    /// [`cairn_common::protocol::CallbackResponse::refusal`].
    pub refusal: Option<cairn_common::protocol::RefusalClass>,
}

impl DispatchOutput {
    /// A refusal no handler produced: the sentence, and its class.
    pub(crate) fn refused(content: String, class: cairn_common::protocol::RefusalClass) -> Self {
        Self {
            content,
            reminders: Vec::new(),
            refusal: Some(class),
        }
    }
}

/// One delivery of a tool call, shared by the transport waiting on its answer
/// and the handler serving it.
///
/// It decides what a transport that gives up on the call (its connection
/// closed, its relay revoked) may do to the work. A handler that has taken no
/// effect yet can be aborted: nothing of it lands. One that has begun an effect
/// must not be cut off mid-way, because a commit published with no ledger row
/// is an outcome no reader can decide. It is asked to stop at its next
/// boundary and left to finish, so it records what it did.
///
/// Only a `write` marks its first effect today; every other tool's delivery
/// stays preparing and is aborted as before.
///
/// It also decides who owns the answer ([`ReplyOwner`]): the transport, if the
/// work hands its result over before the transport gives up, or the work
/// itself, which then reports late through a notice. And it holds the one
/// in-memory picture of what a write has done so far ([`WriteSnapshot`]).
#[derive(Debug, Default)]
pub struct Delivery {
    phase: std::sync::atomic::AtomicU8,
    stop: std::sync::atomic::AtomicBool,
    reply: std::sync::atomic::AtomicU8,
    started: std::sync::OnceLock<std::time::Instant>,
    /// When the host answers this delivery at its own deadline, once the
    /// transport has raced it ([`answer_deadline`]).
    deadline: std::sync::OnceLock<std::time::Instant>,
    /// Copied under the lock and never held across an await, a database
    /// call or formatting.
    snapshot: std::sync::Mutex<WriteSnapshot>,
}

const DELIVERY_PREPARING: u8 = 0;
const DELIVERY_EFFECTFUL: u8 = 1;
const DELIVERY_ABANDONED: u8 = 2;

const REPLY_PENDING: u8 = 0;
const REPLY_INLINE: u8 = 1;
const REPLY_DISCONNECTED: u8 = 2;
const REPLY_TIMED_OUT: u8 = 3;

/// Who answers a delivery's caller. Exactly one transition leaves `Pending`,
/// so a result is either handed to the waiting transport or reported late,
/// never both and never neither.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplyOwner {
    /// Nobody has claimed the answer yet.
    Pending,
    /// The finished work handed its result to the transport still waiting.
    InlineClaimed,
    /// The transport gave up first (its connection closed, the sender's own
    /// timeout fired): the work owns its late outcome and its one notice.
    Disconnected,
    /// The host's own answer bound passed first: the transport answered from
    /// the snapshot ([`answer_deadline`]), and the work owns its late outcome
    /// and its one notice, exactly as when disconnected.
    TimedOut,
}

/// What one item of a write has done, as the snapshot knows it. Waiting for
/// bookkeeping is not an effect state: an item whose effect landed is
/// `Applied` even while its record is still being written, and stays
/// `Applied` whatever its handler or a stop reports after that.
///
/// Where each kind of item becomes `Applied`:
///
/// | Item | `Running` from | `Applied` at |
/// |---|---|---|
/// | Plain resource item | `ResourceWriteProgress::begin` | its handler returning success (`settled`) |
/// | File item | its commit starting (`committing`) | commit acceptance (`resolved`, or the file-only acceptance in `write/mod.rs`), with the commit noted |
/// | PR merge | dispatch | the landing postcondition in `pr_data/actions/merge.rs` (origin accepted, or the target bookmark holds the source tip), before allocations, catch-up and resolution settlement; an unknown publication (`default_landing`, `human_approval`) is `Unconfirmed`, never `Failed` |
/// | Question append | the blocking group starting | the prompt row committing in `planning::ask_questions_owned`, before the answer wait |
/// | Operator request filing | the blocking group starting | `operator_requests::wait::file_and_wait` filing it, before the outcome wait |
/// | Task append (own node) | the blocking group starting | `spawn_task_packets_within` materializing each child, before the inline wait or suspend; a refused task is not marked |
/// | Call append | the blocking group starting | `spawn_call_packets` persisting and starting every call, before the inline wait or suspend |
///
/// Every other compound handler (issue lifecycle, message dispatch,
/// `create-pr`, terminal start) stays `Running` until it returns: see the
/// audit notes beside [`note_effect_landed`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemState {
    /// Not reached yet.
    NotStarted,
    /// Dispatched (or, for a file item, being committed) and not returned.
    Running,
    /// Took effect: a resource item that returned success, or a file item
    /// whose commit was accepted.
    Applied,
    /// Prepared (a file item interpreted) but stopped before it took effect.
    NotApplied,
    /// Its effect cannot be vouched for either way.
    Unconfirmed,
    /// Its handler reported a real failure.
    Failed,
}

/// The one in-memory picture of a write's progress, fed at its handler
/// boundaries ([`Delivery::note_items`] and friends).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WriteSnapshot {
    pub items: Vec<ItemState>,
    /// Beside each item, one short line saying what its effect was (a
    /// resource item's summary, a created task's address), once known.
    pub details: Vec<Option<String>>,
    /// The commit its file items were accepted in, once accepted.
    pub commit: Option<String>,
    /// The ledger key whose row is known durable, once its insert returned.
    /// Only then may an answer name `writes/<id>` as a confirmed record.
    pub recorded_key: Option<String>,
    /// The items now dispatched, by index in dispatch order: one resource
    /// item, or a blocking group's appends. A handler beneath them names its
    /// effect by position here ([`note_effect_landed`]), never by index.
    pub in_flight: Vec<usize>,
    /// This delivery is a retransmission: it found the row an earlier
    /// delivery of the same call holds (`recorded_key`) and waits on that
    /// delivery instead of applying anything itself. Its own item states say
    /// nothing about the call's effect.
    pub retransmission: bool,
}

/// What a transport does with a delivery it dropped before the answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropAction {
    /// Nothing has taken effect: cancel the handler.
    Abort,
    /// An effect is under way: let the handler reach its boundary and record it.
    Finish,
}

impl DropAction {
    pub fn word(self) -> &'static str {
        match self {
            Self::Abort => "abort",
            Self::Finish => "finish",
        }
    }
}

impl Delivery {
    pub fn new() -> std::sync::Arc<Self> {
        let delivery = Self::default();
        let _ = delivery.started.set(std::time::Instant::now());
        std::sync::Arc::new(delivery)
    }

    /// A delivery its transport started `ago`, so a test can reach a long
    /// answer bound without waiting it out.
    #[cfg(test)]
    pub(crate) fn started_ago(ago: std::time::Duration) -> std::sync::Arc<Self> {
        let delivery = Self::default();
        let started = std::time::Instant::now()
            .checked_sub(ago)
            .expect("the monotonic clock reaches that far back");
        let _ = delivery.started.set(started);
        std::sync::Arc::new(delivery)
    }

    /// How long this delivery has been served, if its transport started it.
    pub(crate) fn elapsed(&self) -> Option<std::time::Duration> {
        self.started.get().map(std::time::Instant::elapsed)
    }

    /// When its transport started this delivery: the instant its answer
    /// bound counts from.
    pub(crate) fn started_at(&self) -> Option<std::time::Instant> {
        self.started.get().copied()
    }

    /// The transport will answer this delivery itself at `at`.
    pub(crate) fn note_deadline(&self, at: std::time::Instant) {
        let _ = self.deadline.set(at);
    }

    /// Who owns the answer now.
    pub fn reply_owner(&self) -> ReplyOwner {
        match self.reply.load(std::sync::atomic::Ordering::Acquire) {
            REPLY_INLINE => ReplyOwner::InlineClaimed,
            REPLY_DISCONNECTED => ReplyOwner::Disconnected,
            REPLY_TIMED_OUT => ReplyOwner::TimedOut,
            _ => ReplyOwner::Pending,
        }
    }

    /// The finished work hands its result to the waiting transport. `false`
    /// when the transport already gave up: the work owns its late outcome.
    /// Called at response handoff, after formatting, never at handler return.
    pub fn claim_inline(&self) -> bool {
        use std::sync::atomic::Ordering;
        matches!(
            self.reply.compare_exchange(
                REPLY_PENDING,
                REPLY_INLINE,
                Ordering::AcqRel,
                Ordering::Acquire
            ),
            Ok(_) | Err(REPLY_INLINE)
        )
    }

    /// A copy of the progress snapshot.
    pub fn snapshot(&self) -> WriteSnapshot {
        self.snapshot_lock().clone()
    }

    fn snapshot_lock(&self) -> std::sync::MutexGuard<'_, WriteSnapshot> {
        self.snapshot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The write has `count` items, none reached yet. A second call (a
    /// carrier re-entering) keeps what is already known.
    pub(crate) fn note_items(&self, count: usize) {
        let mut snapshot = self.snapshot_lock();
        if snapshot.items.len() != count {
            snapshot.items = vec![ItemState::NotStarted; count];
            snapshot.details = vec![None; count];
        }
    }

    /// What item `index`'s effect was, in one short line. The first line
    /// noted is kept.
    pub(crate) fn note_detail(&self, index: usize, detail: &str) {
        if let Some(slot) = self.snapshot_lock().details.get_mut(index) {
            if slot.is_none() {
                *slot = Some(short_detail(detail));
            }
        }
    }

    /// Admit `indices` as the write's next effect. Under the snapshot's lock
    /// it refuses when a stop was raised or the delivery was abandoned, and
    /// otherwise marks the delivery effectful and the items `Running`.
    ///
    /// The deadline raises its stop and copies the snapshot under the same
    /// lock ([`Self::on_deadline`]), so an item a deadline answer called not
    /// started can never be admitted after it: checking the stop and marking
    /// the item are one step, not two with a gap between.
    pub(crate) fn admit(&self, indices: &[usize]) -> bool {
        let mut snapshot = self.snapshot_lock();
        if self.stop_requested() || !self.begin_effect() {
            return false;
        }
        for &index in indices {
            if let Some(item) = snapshot.items.get_mut(index) {
                if matches!(item, ItemState::NotStarted | ItemState::NotApplied) {
                    *item = ItemState::Running;
                }
            }
        }
        true
    }

    /// Item `index` is now in `state`. An `Applied` item stays applied: a
    /// later failure of its bookkeeping, or a stop, does not undo its effect.
    /// An item its handler called `Unconfirmed` is not made `Failed` by the
    /// error that handler returns: whether it took effect is still unknown.
    pub(crate) fn note_item(&self, index: usize, state: ItemState) {
        if let Some(item) = self.snapshot_lock().items.get_mut(index) {
            match (*item, state) {
                (ItemState::Applied, _) | (ItemState::Unconfirmed, ItemState::Failed) => {}
                _ => *item = state,
            }
        }
    }

    /// Every item still `from` is now `to`.
    pub(crate) fn note_remaining(&self, from: ItemState, to: ItemState) {
        for item in self.snapshot_lock().items.iter_mut() {
            if *item == from {
                *item = to;
            }
        }
    }

    /// `indices` are dispatched: each is `Running` (unless already applied),
    /// and they are the items a handler's [`note_effect_landed`] names.
    pub(crate) fn note_dispatched(&self, indices: &[usize]) {
        let mut snapshot = self.snapshot_lock();
        for &index in indices {
            if let Some(item) = snapshot.items.get_mut(index) {
                if *item != ItemState::Applied {
                    *item = ItemState::Running;
                }
            }
        }
        snapshot.in_flight = indices.to_vec();
    }

    /// Nothing is dispatched any more.
    pub(crate) fn note_returned(&self) {
        self.snapshot_lock().in_flight.clear();
    }

    /// The in-flight items at `positions` (every one, for `None`) took
    /// effect; `commit` is the commit it landed as, kept unless the snapshot
    /// already names one.
    fn note_landed(&self, positions: Option<&[usize]>, commit: Option<&str>) {
        let mut snapshot = self.snapshot_lock();
        let landed: Vec<usize> = match positions {
            None => snapshot.in_flight.clone(),
            Some(positions) => positions
                .iter()
                .filter_map(|&position| snapshot.in_flight.get(position).copied())
                .collect(),
        };
        for index in landed {
            if let Some(item) = snapshot.items.get_mut(index) {
                *item = ItemState::Applied;
            }
        }
        if let (None, Some(commit)) = (snapshot.commit.as_ref(), commit) {
            snapshot.commit = Some(commit.to_string());
        }
    }

    /// Every in-flight item not already applied may or may not have taken
    /// effect.
    fn note_unconfirmed(&self) {
        let mut snapshot = self.snapshot_lock();
        let in_flight = snapshot.in_flight.clone();
        for index in in_flight {
            if let Some(item) = snapshot.items.get_mut(index) {
                if *item != ItemState::Applied {
                    *item = ItemState::Unconfirmed;
                }
            }
        }
    }

    /// The file items' commit was accepted.
    pub(crate) fn note_commit(&self, commit: &str) {
        self.snapshot_lock().commit = Some(commit.to_string());
    }

    /// The ledger row under `key` is known durable.
    pub(crate) fn note_recorded(&self, key: &str) {
        self.snapshot_lock().recorded_key = Some(key.to_string());
    }

    /// This delivery collided with the durable row an earlier delivery of
    /// the same call holds under `key`.
    pub(crate) fn note_retransmission(&self, key: &str) {
        let mut snapshot = self.snapshot_lock();
        snapshot.recorded_key = Some(key.to_string());
        snapshot.retransmission = true;
    }

    /// The transport dropped this delivery unanswered. A delivery still
    /// preparing becomes abandoned, so it can never begin an effect; one that
    /// already began is asked to stop at its next boundary. Either way the
    /// answer, if the work is left to finish, is no longer the transport's.
    pub fn on_unanswered_drop(&self) -> DropAction {
        use std::sync::atomic::Ordering;
        let _ = self.reply.compare_exchange(
            REPLY_PENDING,
            REPLY_DISCONNECTED,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
        self.release_work()
    }

    /// The host's answer bound passed with the answer still pending. Under
    /// the snapshot's lock it takes the answer (`TimedOut`), revokes a
    /// preparing delivery's admission or asks an effectful one to stop before
    /// its next item, and copies the snapshot the answer is composed from.
    /// `None` when the work already claimed the answer at handoff: its result
    /// is on its way and the transport should wait for it.
    ///
    /// It awaits nothing and touches no database: the deadline answer must
    /// arrive even while a store or database lock is held.
    pub fn on_deadline(&self) -> Option<(DropAction, WriteSnapshot)> {
        use std::sync::atomic::Ordering;
        let snapshot = self.snapshot_lock();
        self.reply
            .compare_exchange(
                REPLY_PENDING,
                REPLY_TIMED_OUT,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .ok()?;
        let action = self.release_work();
        Some((action, snapshot.clone()))
    }

    /// The answer is no longer the transport's: a delivery still preparing
    /// becomes abandoned, so it can never begin an effect, and one already
    /// effectful is asked to stop at its next boundary.
    fn release_work(&self) -> DropAction {
        use std::sync::atomic::Ordering;
        match self.phase.compare_exchange(
            DELIVERY_PREPARING,
            DELIVERY_ABANDONED,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) | Err(DELIVERY_ABANDONED) => DropAction::Abort,
            Err(_) => {
                self.raise_stop();
                DropAction::Finish
            }
        }
    }

    /// The handler is about to take its first effect. `false` when the
    /// transport already abandoned the delivery: the handler must take none.
    pub(crate) fn begin_effect(&self) -> bool {
        use std::sync::atomic::Ordering;
        matches!(
            self.phase.compare_exchange(
                DELIVERY_PREPARING,
                DELIVERY_EFFECTFUL,
                Ordering::AcqRel,
                Ordering::Acquire,
            ),
            Ok(_) | Err(DELIVERY_EFFECTFUL)
        )
    }

    /// Ask the handler to stop before its next item or commit.
    pub(crate) fn raise_stop(&self) {
        self.stop.store(true, std::sync::atomic::Ordering::Release);
    }

    pub(crate) fn stop_requested(&self) -> bool {
        self.stop.load(std::sync::atomic::Ordering::Acquire)
    }
}

tokio::task_local! {
    static DELIVERY: std::sync::Arc<Delivery>;
}

/// The most of one item's detail line a snapshot keeps.
const DETAIL_CHARS: usize = 160;

fn short_detail(detail: &str) -> String {
    let line = detail.lines().next().unwrap_or_default().trim();
    if line.chars().count() <= DETAIL_CHARS {
        return line.to_string();
    }
    let mut cut: String = line.chars().take(DETAIL_CHARS).collect();
    cut.push('…');
    cut
}

mod answer_deadline;
pub use answer_deadline::{answer_deadline, race_answer, DeadlineAnswer, Raced};

/// Serve `future` as `delivery`, so the handler beneath it marks its effects
/// on the delivery its transport holds.
pub fn serve_delivery<F: std::future::Future>(
    delivery: std::sync::Arc<Delivery>,
    future: F,
) -> impl std::future::Future<Output = F::Output> {
    DELIVERY.scope(delivery, future)
}

/// The delivery the current task serves, if a transport scoped one.
pub(crate) fn current_delivery() -> Option<std::sync::Arc<Delivery>> {
    DELIVERY.try_with(std::sync::Arc::clone).ok()
}

/// A compound handler's durable effect has landed, ahead of the bookkeeping
/// or waiting it still has to do: mark the write items it serves `Applied`
/// in the current delivery's snapshot. `positions` picks items by their place
/// among the dispatched ones (a task group's spawned children); `None` marks
/// every dispatched item. `commit` is the commit the effect landed as, if
/// any. Outside a write delivery, or with nothing dispatched, it does nothing,
/// so a handler reached another way (an operator merge, a recipe action)
/// calls it unconditionally.
///
/// Audited and left `Running` until the handler returns: issue lifecycle
/// transitions and message dispatch commit inside functions many other
/// handlers also call for their own bookkeeping (`issues::status`,
/// `messages::delivery::append_thread_message`), where a hook would mark
/// whichever item happened to be in flight; `create-pr` lands across an
/// artifact store, a branch push and a GitHub edit; a terminal's row can be
/// rolled back until its process starts on the executor.
pub(crate) fn note_effect_landed(positions: Option<&[usize]>, commit: Option<&str>) {
    if let Some(delivery) = current_delivery() {
        delivery.note_landed(positions, commit);
    }
}

/// A handler cannot tell whether its effect landed (a publication with no
/// known outcome): mark the dispatched items `Unconfirmed`, so the error it
/// goes on to return reads as unknown rather than failed. A no-op outside a
/// write delivery.
pub(crate) fn note_effect_unconfirmed() {
    if let Some(delivery) = current_delivery() {
        delivery.note_unconfirmed();
    }
}

/// What the dispatched item at `position` created (a child task's address),
/// beside [`note_effect_landed`]. A no-op outside a write delivery.
pub(crate) fn note_effect_detail(position: usize, detail: &str) {
    if let Some(delivery) = current_delivery() {
        let index = delivery.snapshot_lock().in_flight.get(position).copied();
        if let Some(index) = index {
            delivery.note_detail(index, detail);
        }
    }
}

/// The least of a write's report kept beside its reminders: its failure line,
/// the head of the report, and the `continue:` to the rest.
const WRITE_STRUCTURE_BYTES: usize = 2048;

/// One model-facing call's final delivery: the declared limit its final text
/// is held to ([`crate::backends::tool_result_delivery_bytes_for_run`]) and
/// the reminders claimed for it. The final text is ordered mandatory
/// structure, then reminders, then water-filled content: a composer claims the
/// reminders once, just before it composes, naming the structure its result
/// cannot do without, and composes under what they leave
/// ([`claimed_final_framing`]). A call whose handler composed nothing claims
/// them after it, beside the content it returned.
pub(crate) struct FinalDelivery {
    limit: usize,
    request: crate::mcp::types::McpCallbackRequest,
    reminders: tokio::sync::Mutex<Option<Vec<String>>>,
    framing: std::sync::atomic::AtomicUsize,
}

tokio::task_local! {
    static FINAL_DELIVERY: std::sync::Arc<FinalDelivery>;
}

impl FinalDelivery {
    fn new(limit: usize, request: crate::mcp::types::McpCallbackRequest) -> Self {
        Self {
            limit,
            request,
            reminders: tokio::sync::Mutex::new(None),
            framing: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// Claim this call's reminders, once: those waiting at this tool boundary
    /// in delivery order while they fit beside `structure_bytes`, then the poll
    /// nudges the same way. Returns the bytes they add to the final text.
    async fn claim(
        &self,
        orch: &crate::orchestrator::Orchestrator,
        structure_bytes: usize,
    ) -> usize {
        use std::sync::atomic::Ordering;
        let mut slot = self.reminders.lock().await;
        // A call whose transport already answered without it (its deadline
        // passed, its connection closed) has no result left to carry
        // reminders: claiming them now would mark them delivered and lose
        // them. They wait for the next boundary instead.
        let answered_elsewhere = current_delivery()
            .is_some_and(|delivery| delivery.reply_owner() != ReplyOwner::Pending);
        if slot.is_none() && answered_elsewhere {
            *slot = Some(Vec::new());
        }
        if slot.is_none() {
            let mut budget = ReminderBudget {
                available: self.limit.saturating_sub(structure_bytes),
                limit: self.limit,
                // Only a reminder that cannot fit the limit even alone goes by
                // reference; one this call's structure crowds out waits for a
                // lighter boundary or the turn end.
                inline_ceiling: self.limit,
            };
            let mut reminders = Vec::new();
            augment_with_queued_dms(orch, &self.request, &mut reminders, &mut budget).await;
            let mut nudges = Vec::new();
            augment_with_poll_nudge(orch, &self.request, &mut nudges).await;
            for nudge in nudges {
                let bytes = cairn_common::delivery::framed_reminder_bytes(&nudge);
                if bytes > budget.available {
                    break;
                }
                budget.available -= bytes;
                reminders.push(nudge);
            }
            self.framing.store(
                cairn_common::delivery::reminder_framing_bytes(&reminders),
                Ordering::Release,
            );
            *slot = Some(reminders);
        }
        self.framing.load(Ordering::Acquire)
    }

    async fn take_reminders(&self) -> Vec<String> {
        self.reminders.lock().await.take().unwrap_or_default()
    }
}

/// Claim the reminders of the model-facing call this task serves, reserving
/// `structure_bytes` for what its result cannot do without, and return the
/// bytes they add to its final text. Idempotent: a later call returns the
/// first claim's framing. Outside a model-facing call there is nothing to
/// claim and this returns 0.
pub(crate) async fn claim_final_reminders(
    orch: &crate::orchestrator::Orchestrator,
    structure_bytes: usize,
) -> usize {
    let Ok(slot) = FINAL_DELIVERY.try_with(std::sync::Arc::clone) else {
        return 0;
    };
    slot.claim(orch, structure_bytes).await
}

/// The bytes the reminders already claimed for this task's call add to its
/// final text: what a composer keeps under the declared limit for them.
pub(crate) fn claimed_final_framing() -> usize {
    FINAL_DELIVERY
        .try_with(|slot| slot.framing.load(std::sync::atomic::Ordering::Acquire))
        .unwrap_or(0)
}

/// The text a transport edge renders from `content` for `tool`, before
/// reminders: a read or run envelope's text and images, a write's report led
/// by its failure line, anything else as it is.
fn result_text(tool: &str, content: &str) -> (String, Vec<cairn_common::read::ImageBlock>) {
    match tool {
        "read_batch" => {
            if let Ok(envelope) =
                serde_json::from_str::<cairn_common::read::ReadBatchEnvelope>(content)
            {
                return (envelope.text, envelope.images);
            }
        }
        "run" => {
            if let Ok(envelope) =
                serde_json::from_str::<cairn_common::read::RunBatchEnvelope>(content)
            {
                return (envelope.text, envelope.images);
            }
        }
        tool if crate::mcp::handlers::write::is_change_tool_name(tool) => {
            return (
                cairn_common::delivery::change_result_text(content).text,
                Vec::new(),
            );
        }
        _ => {}
    }
    (content.to_string(), Vec::new())
}

/// The structure a call's result keeps when no composer claimed its reminders:
/// a write's report can be cut to [`WRITE_STRUCTURE_BYTES`], anything else is
/// already composed and keeps all of itself.
fn final_structure_bytes(tool: &str, content: &str) -> usize {
    let (text, images) = result_text(tool, content);
    let bytes = cairn_common::delivery::delivered_text_bytes(&text, &images);
    if crate::mcp::handlers::write::is_change_tool_name(tool) {
        bytes.min(WRITE_STRUCTURE_BYTES)
    } else {
        bytes
    }
}

/// `output` with its final text, measured after sanitization as the transport
/// edge renders it, held to `limit`. Reminders are never cut: the content
/// yields. A write's report keeps what fits and continues at its recorded
/// transcript event. A run batch can arrive here past the limit through the
/// notes it adds after composing, and is elided tail-biased, its images kept.
/// A read cannot: it composes under exactly what its reminders leave, and the
/// final crossing's exact scrub never lengthens text (a registered secret is
/// longer than its replacement), so a read is never sliced here, where a cut
/// would drop its frames and `continue:` footers.
async fn hold_to_limit(
    orch: &crate::orchestrator::Orchestrator,
    request: &crate::mcp::types::McpCallbackRequest,
    limit: usize,
    output: ObservedSafe<DispatchOutput>,
) -> ObservedSafe<DispatchOutput> {
    let (text, images) = result_text(&request.tool, &output.content);
    let bytes = cairn_common::delivery::final_text_bytes(&text, &images, &output.reminders);
    if bytes <= limit {
        return output;
    }
    let framing = cairn_common::delivery::reminder_framing_bytes(&output.reminders);
    let mut inner = output.into_inner();
    // Each image split may cost one joining newline.
    let room = limit.saturating_sub(framing).saturating_sub(images.len());
    inner.content = if crate::mcp::handlers::write::is_change_tool_name(&request.tool) {
        crate::mcp::handlers::write::fit_report_to_delivery(orch, request, inner.content, room)
            .await
    } else if request.tool == "read_batch" {
        log::error!(
            "a composed read's final text was {bytes} bytes against its {limit}-byte limit"
        );
        inner.content
    } else {
        log::warn!(
            "final text of a `{}` result was {bytes} bytes against a {limit}-byte limit after composition; eliding it",
            request.tool
        );
        elide_result_text(&request.tool, inner.content, room)
    };
    ObservedSafe::observe(inner, Crossing::FinalResponse)
}

/// `content`'s rendered text elided tail-biased to `budget`, inside its
/// envelope when it has one so its images and structured fields survive.
fn elide_result_text(tool: &str, content: String, budget: usize) -> String {
    fn elide(
        text: String,
        images: Vec<cairn_common::read::ImageBlock>,
        budget: usize,
    ) -> (String, Vec<cairn_common::read::ImageBlock>) {
        let mut anchored = cairn_common::read::AnchoredText::new(text, images);
        anchored.elide_tail_biased(budget);
        anchored.into_parts()
    }
    if tool == "run" {
        if let Ok(mut envelope) =
            serde_json::from_str::<cairn_common::read::RunBatchEnvelope>(&content)
        {
            (envelope.text, envelope.images) = elide(envelope.text, envelope.images, budget);
            return serde_json::to_string(&envelope).unwrap_or(envelope.text);
        }
    }
    cairn_common::read::elide_tail_biased(&content, budget)
}

/// Hand a finished call's result to its transport, or, when the transport gave
/// up first, report it late. Called by the task that served the call, at
/// response handoff (after formatting), so a drop during formatting still
/// leaves the result with an owner. Only a write reports late: its effect may
/// have outlived its answer. Another tool's late result is simply dropped, as
/// before.
pub async fn finish_delivery(
    orch: &crate::orchestrator::Orchestrator,
    request: &crate::mcp::types::McpCallbackRequest,
    delivery: &Delivery,
    output: &ObservedSafe<DispatchOutput>,
) {
    if delivery.claim_inline() {
        return;
    }
    if crate::mcp::handlers::write::is_change_tool_name(&request.tool) {
        crate::mcp::handlers::write::outcome::finish_late(orch, request, delivery, &output.content)
            .await;
    }
}

/// [`Delivery::begin_effect`] on the current delivery. With none scoped there
/// is no transport that could abandon the call, so the effect may proceed.
pub(crate) fn begin_delivery_effect() -> bool {
    current_delivery().is_none_or(|delivery| delivery.begin_effect())
}

/// How long an inline wait on the operator (a permission or fence prompt) may
/// hold before it parks durably: `budget`, but never so long that the host's
/// own deadline for the current delivery could answer first. The wait keeps
/// `ANSWER_RESERVE` before that deadline to park and reply, so a prompt is
/// never left open behind a deadline answer that called the write unapplied.
/// With no raced delivery, `budget` unchanged.
pub(crate) fn inline_wait_budget(budget: std::time::Duration) -> std::time::Duration {
    let Some(deadline) = current_delivery().and_then(|delivery| delivery.deadline.get().copied())
    else {
        return budget;
    };
    let room = deadline
        .saturating_duration_since(std::time::Instant::now())
        .saturating_sub(cairn_common::callback_contract::ANSWER_RESERVE);
    budget.min(room)
}

/// Whether the current call was already answered without this task (its
/// deadline passed, its connection closed): a read should then record
/// nothing as seen, since nobody will see it.
pub fn answered_elsewhere() -> bool {
    current_delivery().is_some_and(|delivery| {
        !matches!(
            delivery.reply_owner(),
            ReplyOwner::Pending | ReplyOwner::InlineClaimed
        )
    })
}

/// At an item boundary: [`Delivery::admit`] `indices` on the current
/// delivery. `false` when it was asked to stop or was abandoned; with none
/// scoped the effect may proceed.
pub(crate) fn admit_effect(indices: &[usize]) -> bool {
    current_delivery().is_none_or(|delivery| delivery.admit(indices))
}

impl Sanitize for DispatchOutput {
    fn sanitize_observed(&mut self, sanitizer: &mut crate::security::Sanitizer<'_>) {
        sanitize_content(&mut self.content, sanitizer);
        for reminder in &mut self.reminders {
            sanitizer.text_in_place(reminder);
        }
    }
}

/// Sanitize a handler's `content` in place.
///
/// A `read` or `run` result is an envelope whose images sit at byte offsets
/// into its `text` (`ImageBlock::at`). A redaction shortens or lengthens that
/// text, so for an envelope with placed images the text is redacted through
/// `AnchoredText::sanitize`, which moves the offsets with it. Every other
/// string in the envelope is sanitized as a JSON value. Anything else is
/// sanitized as plain text. The first pass over the raw content records what
/// matched and is the only cost when nothing does.
fn sanitize_content(content: &mut String, sanitizer: &mut crate::security::Sanitizer<'_>) {
    let std::borrow::Cow::Owned(redacted) = sanitizer.text(content) else {
        return;
    };
    *content = resanitize_placed_envelope(content, sanitizer).unwrap_or(redacted);
}

/// `content` re-sanitized with its images' places in view, or `None` when it
/// is not an envelope with placed images.
fn resanitize_placed_envelope(
    content: &str,
    sanitizer: &crate::security::Sanitizer<'_>,
) -> Option<String> {
    use cairn_common::read::{AnchoredText, ImageBlock};
    let mut value: serde_json::Value = serde_json::from_str(content).ok()?;
    let envelope = value.as_object_mut()?;
    let text = envelope.get("text")?.as_str()?.to_string();
    let images: Vec<ImageBlock> = serde_json::from_value(envelope.get("images")?.clone()).ok()?;
    if images.iter().all(|image| image.at.is_none()) {
        return None;
    }
    // The pass over the raw content already recorded every match.
    let mut shadow = sanitizer.shadow();
    let mut placed = AnchoredText::new(text, images);
    placed.sanitize(&mut shadow);
    let (text, images) = placed.into_parts();
    envelope.insert("text".into(), serde_json::Value::String(text));
    envelope.insert("images".into(), serde_json::to_value(images).ok()?);
    shadow.json(&mut value);
    serde_json::to_string(&value).ok()
}

/// `process_info` response when the windowless runner has no desktop connected.
/// This must never fall back to the runner's own pid: callers use the value to
/// target the native GUI, and the daemon cannot own that window.
pub const NO_ATTACHED_UI_PID: &str = "No desktop UI is attached";

/// Record authenticated runner ingress, not the later start of the handler.
pub fn observe_callback_arrival(
    orch: &crate::orchestrator::Orchestrator,
    request: &crate::mcp::types::McpCallbackRequest,
) {
    if !request.is_model_facing() || request.relayed_job_process().is_some() {
        return;
    }
    let resolved = resolve_pooled_thread_request(orch, request);
    if request.thread_id.is_some() && resolved.is_none() {
        return;
    }
    let request = resolved.as_ref().unwrap_or(request);
    let tool = match request.tool.as_str() {
        "read" | "read_batch" => "read",
        "write" => "write",
        "run" => "run",
        _ => return,
    };
    if let Some(run_id) = request.run_id.as_deref() {
        orch.process_state
            .record_callback_arrival(run_id, tool, request.tool_use_id.as_deref());
        if let Some(id) = request.tool_use_id.as_deref().filter(|id| !id.is_empty()) {
            let (run_id, id) = (run_id.to_owned(), id.to_owned());
            let arrived_at = chrono::Utc::now().timestamp();
            let dbs = orch.db.clone();
            cairn_common::task::spawn(async move {
                if let Ok(db) = crate::execution::routing::owning_db_for_run(&dbs, &run_id).await {
                    if let Err(error) = crate::orchestrator::lifecycle::record_late_callback(
                        &db, &run_id, tool, &id, arrived_at,
                    )
                    .await
                    {
                        log::warn!("Late callback telemetry for {run_id}: {error}");
                    }
                }
            });
        }
    }
}

/// Dispatch a tool call to the appropriate cairn-core handler.
///
/// On the way out, queued user follow-ups, child side-channel notices, and this
/// busy agent's rousing attention pushes (direct messages now ride the push
/// queue — CAIRN-1900) plus the dirty-worktree notice are collected into
/// [`DispatchOutput::reminders`] for the calling run. This is the Codex-side
/// delivery path (Codex has no Claude-CLI hook surface) and a redundant
/// belt-and-suspenders path for Claude. Push delivery is stamped atomically with
/// its carrying event, so neither boundary double-delivers. Delivery applies
/// only to a model-facing call (see [`MODEL_FACING_ORIGIN`]); a program's call
/// under the same run claims nothing.
///
/// [`MODEL_FACING_ORIGIN`]: cairn_common::protocol::MODEL_FACING_ORIGIN
pub async fn dispatch_tool(
    orch: &crate::orchestrator::Orchestrator,
    request: &crate::mcp::types::McpCallbackRequest,
) -> ObservedSafe<DispatchOutput> {
    // A task-local scope holds its child by value; keep the served call out
    // of both this poll frame and the scope's frame in unoptimized builds.
    let future = off_frame(|| serve_tool(orch, request));
    let output = if crate::mcp::handlers::write::is_change_tool_name(&request.tool) {
        crate::mcp::handlers::write::replay::scope_delivery(future).await
    } else {
        future.await
    };
    if output.refusal.is_none() || !request.is_model_facing() {
        return output;
    }
    // A refusal answers before any handler ran and claims no reminders: its
    // sentence is the whole result, held to the limit like any other.
    let limit =
        crate::backends::tool_result_delivery_bytes_for_run(orch, request.run_id.as_deref());
    if output.content.len() <= limit {
        return output;
    }
    let mut inner = output.into_inner();
    inner.content = cairn_common::read::elide_tail_biased(&inner.content, limit);
    ObservedSafe::observe(inner, Crossing::FinalResponse)
}

/// [`dispatch_tool`] up to its final crossing: every fence, the handler, and
/// the reminders, with a handler's result held to its client's limit.
async fn serve_tool(
    orch: &crate::orchestrator::Orchestrator,
    request: &crate::mcp::types::McpCallbackRequest,
) -> ObservedSafe<DispatchOutput> {
    // An enrolled outside agent is judged first, before anything reads a run
    // or a thread it may have claimed: a refusal here costs no side effects
    // and answers both endpoints alike.
    if let Some(refusal) = crate::mcp::api_client::refuse_call(orch, request).await {
        return ObservedSafe::observe(
            DispatchOutput::refused(refusal, cairn_common::protocol::RefusalClass::OutOfScope),
            Crossing::FinalResponse,
        );
    }

    // Pooled Codex call (CAIRN-2549): one app-server hosts N call threads sharing
    // ONE `cairn-cmd` MCP subprocess, so the process-global `CAIRN_RUN_ID`
    // cannot attribute a tool call to the right run. Codex injects the
    // originating thread as `_meta.threadId`, which `cairn-cmd` forwards as
    // `thread_id`. Resolve it back to the owning run before any handler reads
    // `run_id`, so persistence and logical project operations use the correct
    // authenticated coordinate. Absent `thread_id` (every non-pooled caller)
    // leaves the request untouched.
    let resolved = resolve_pooled_thread_request(orch, request);
    let request = resolved.as_ref().unwrap_or(request);

    // A job's terminal or REPL speaks for its job, and its relay set no run:
    // the job's own rows decide which run it is dispatched as. Resolved before
    // anything reads the run, the fences included, so each fence judges the
    // run the call will act as. A relayed call carries no thread (its relay
    // cleared it), so pooled resolution above never applies to one.
    let job_resolved = match resolve_job_process_request(orch, request).await {
        Ok(resolved) => resolved,
        Err(refusal) => return ObservedSafe::observe(refusal, Crossing::FinalResponse),
    };
    let request = job_resolved.as_ref().unwrap_or(request);

    // The provider is waiting on this call whether or not its own event stream
    // announced one (a Codex functions.exec cell does not), so the run's
    // supervisor hears from the host itself, on the pool-resolved run, until
    // this function returns or its future is dropped. A job's terminal or REPL
    // is not the provider: its call is no tool call of whichever turn is live.
    let _serving = request
        .run_id
        .as_deref()
        .filter(|_| request.relayed_job_process().is_none())
        .and_then(|run_id| {
            orch.process_state
                .host_calls
                .serve(run_id, request.tool_use_id.as_deref())
        });

    // Ownership fence (CAIRN-3287). Fenced AFTER pooled resolution so a pooled
    // Codex call is judged on the run it actually belongs to, and BEFORE any
    // handler runs so a refusal costs no side effects.
    if let Some(refusal) = refuse_disowned_run(orch, request).await {
        return ObservedSafe::observe(refusal, Crossing::FinalResponse);
    }

    // Canonical fence (CAIRN-4665). Every file write, artifact publication, PR
    // open, check trigger, and terminal launch is a tool call, and every tool
    // call passes through here — so this one check is the whole of "a superseded
    // execution cannot produce effects".
    //
    // A SEPARATE refusal rather than another arm of `disowned_reason`: the
    // run-ownership fence deliberately requires two independent signals to avoid
    // false positives, whereas the durable lifecycle column IS the authority and
    // one signal is correct.
    if let Some(refusal) = refuse_superseded_execution(orch, request).await {
        return ObservedSafe::observe(refusal, Crossing::FinalResponse);
    }

    // A project service's runs carry a fixed scope: its own home outside a
    // call, the service-and-caller intersection inside one. Asked here, before
    // any handler, for the same reason as the fences above.
    if let Some(refusal) = crate::project_services::authority::refuse(orch, request).await {
        return ObservedSafe::observe(
            DispatchOutput::refused(refusal, cairn_common::protocol::RefusalClass::OutOfScope),
            Crossing::FinalResponse,
        );
    }

    // An inference profile generation's agent is held to its own work by the
    // same reasoning: judged on the pool-resolved run, from this host's own
    // records of that run and its generation, before any handler.
    if let Some(refusal) =
        crate::orchestrator::inference_generate::scope::refuse(orch, request).await
    {
        return ObservedSafe::observe(
            DispatchOutput::refused(refusal, cairn_common::protocol::RefusalClass::OutOfScope),
            Crossing::FinalResponse,
        );
    }

    // Inbound crossing (CAIRN-3822). Placed after ownership fencing, which costs
    // no side effects either, and before continuation restoration and every handler. Every authenticated dispatch
    // entry reaches handlers through this one function, and the functions below
    // it take only `CheckedInvocation`, so there is no second door.
    let checked = match CheckedInvocation::from_model(request) {
        Ok(checked) => checked,
        Err(rejected) => {
            return ObservedSafe::observe(
                DispatchOutput::refused(
                    rejected.refusal(),
                    cairn_common::protocol::RefusalClass::InvalidRequest,
                ),
                Crossing::FinalResponse,
            )
        }
    };

    // A run-less write whose receipt could not fit its client is refused
    // before any effect (no transcript could hold the rest).
    let runless_limit =
        crate::backends::tool_result_delivery_bytes_for_run(orch, request.run_id.as_deref());
    if let Some(refusal) = crate::mcp::handlers::write::runless_preflight(request, runless_limit) {
        return ObservedSafe::observe(
            DispatchOutput::refused(
                refusal,
                cairn_common::protocol::RefusalClass::InvalidRequest,
            ),
            Crossing::FinalResponse,
        );
    }

    // Only a model-facing call is handed reminders, and only its final text is
    // held to a client's declared limit. A program's call under the same run
    // claims nothing and earns no nudge; what it reads is parsed by code.
    let final_delivery = request.is_model_facing().then(|| {
        std::sync::Arc::new(FinalDelivery::new(
            crate::backends::tool_result_delivery_bytes_for_run(orch, request.run_id.as_deref()),
            request.clone(),
        ))
    });
    let (content, reminders) = match &final_delivery {
        Some(slot) => {
            let content = FINAL_DELIVERY
                .scope(std::sync::Arc::clone(slot), execute_tool(orch, &checked))
                .await;
            slot.claim(orch, final_structure_bytes(&request.tool, &content))
                .await;
            (content, slot.take_reminders().await)
        }
        None => (execute_tool(orch, &checked).await, Vec::new()),
    };

    // Final-response crossing. One construction point for every branch above, so
    // a new return path cannot forget it: the signature will not allow a bare
    // `DispatchOutput` out of this function.
    let output = ObservedSafe::observe(
        DispatchOutput {
            content,
            reminders,
            refusal: None,
        },
        Crossing::FinalResponse,
    );
    for report in output.reports(request.run_id.as_deref(), Some(&request.tool)) {
        report.log();
    }
    let output = match &final_delivery {
        Some(slot) => hold_to_limit(orch, request, slot.limit, output).await,
        None => output,
    };
    if request.tool == "read_batch" && request.is_model_facing() {
        if let (Some(run_id), Some(tool_use_id), Ok(envelope)) = (
            request.run_id.as_deref(),
            request.tool_use_id.as_deref(),
            serde_json::from_str::<cairn_common::read::ReadBatchEnvelope>(&output.content),
        ) {
            let sections: Vec<_> = envelope
                .segments
                .into_iter()
                .map(|segment| cairn_common::read::ReadSectionFormat {
                    uri: segment.uri,
                    body_format: segment.body_format,
                    frame_lines: segment.frame_lines,
                })
                .collect();
            if !sections.is_empty() {
                orch.process_state
                    .remember_read_sections(run_id, tool_use_id, sections);
            }
        }
    }
    output
}

/// Override a pooled Codex call's `run_id` from its `thread_id` (CAIRN-2549).
///
/// Returns an owned request with `run_id` set to the pool-resolved run when the
/// request carries a `thread_id` that maps to a live pooled call; returns `None`
/// otherwise (the caller keeps the borrowed request unchanged). Fail-loud by
/// design: a `thread_id` that resolves REPLACES any stale env `run_id`; a
/// `thread_id` with no mapping is left as-is so the run lookup errors visibly
/// rather than silently attributing to the pool-spawner's run.
fn resolve_pooled_thread_request(
    orch: &crate::orchestrator::Orchestrator,
    request: &crate::mcp::types::McpCallbackRequest,
) -> Option<crate::mcp::types::McpCallbackRequest> {
    let thread_id = request.thread_id.as_deref()?;
    let binding = orch.codex_pool.binding_for_thread(thread_id)?;
    let mut resolved = request.clone();
    resolved.run_id = Some(binding.run_id);
    Some(resolved)
}

/// Resolve a job's terminal or REPL call to the run it is dispatched as.
///
/// The relay verified which process called and that it was started for
/// `job_id`, and set no run. The job's own rows decide: its live run, the head
/// turn's first and then one this host holds a process for; between turns,
/// when it has none, the head turn's run; failing that, its newest run. So a
/// terminal that outlives the turn that created it keeps acting as its job,
/// as the current turn while one runs and as the last one between turns.
///
/// A run the request claims (the terminal's `CAIRN_RUN_ID`, the run current
/// when it was started) must be one of the job's own, so a terminal never
/// speaks for another job. A superseded execution's terminal therefore
/// resolves only within its own job, whose run the canonical fence refuses.
///
/// Refused once the job has ended or has no run at all; a record that cannot
/// be read refuses only this call, as retryable. `Ok(None)` for any request
/// that is not a job process's.
async fn resolve_job_process_request(
    orch: &crate::orchestrator::Orchestrator,
    request: &crate::mcp::types::McpCallbackRequest,
) -> Result<Option<crate::mcp::types::McpCallbackRequest>, DispatchOutput> {
    use cairn_common::protocol::RefusalClass;
    let Some(process) = request.relayed_job_process() else {
        return Ok(None);
    };
    let job_id = process.job_id.as_str();
    let claimed = request.run_id.as_deref().filter(|run| !run.is_empty());
    let runs = match read_job_runs(orch, job_id, claimed).await {
        Ok(runs) => runs,
        Err(unreadable) => return Err(unreadable.refuse("job_process", request, job_id)),
    };
    let Some(runs) = runs else {
        log::warn!(
            "job_process: refused tool={} job={job_id} — the job no longer exists",
            request.tool
        );
        return Err(DispatchOutput::refused(
            job_ended_refusal(None),
            RefusalClass::JobEnded,
        ));
    };
    if let Some(status) = runs.ended() {
        log::warn!(
            "job_process: refused tool={} job={job_id} — the job has ended ({status})",
            request.tool
        );
        return Err(DispatchOutput::refused(
            job_ended_refusal(Some(status)),
            RefusalClass::JobEnded,
        ));
    }
    if let Some(claimed) = claimed.filter(|_| !runs.claimed_in_job) {
        log::warn!(
            "job_process: refused tool={} job={job_id} — it claims run {claimed}, which is not the job's",
            request.tool
        );
        return Err(DispatchOutput::refused(
            format!(
                "This call came from a terminal or REPL, which speaks for its own job, and it \
                 claims run {claimed}, which is not one of that job's runs. Nothing this call \
                 asked for was done. Leave CAIRN_RUN_ID as the terminal was started with, or \
                 unset it."
            ),
            RefusalClass::OutOfScope,
        ));
    }
    let Some(run_id) = runs.dispatch_run(|run| orch.process_state.has_process(run) == Some(true))
    else {
        log::warn!(
            "job_process: refused tool={} job={job_id} — the job has no run",
            request.tool
        );
        return Err(DispatchOutput::refused(
            "This call came from a terminal or REPL whose job has never run, so there is no \
             run for it to act as. Nothing this call asked for was done. Make the call from \
             an agent turn."
                .to_string(),
            RefusalClass::RunNotServed,
        ));
    };
    let mut resolved = request.clone();
    resolved.run_id = Some(run_id);
    Ok(Some(resolved))
}

/// The rows that decide which run a job's terminal or REPL acts as.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct JobRuns {
    status: Option<String>,
    /// `starting` or `live` runs, newest first.
    live: Vec<String>,
    /// The run of the job's head turn (`jobs.current_turn_id`).
    head: Option<String>,
    /// The job's newest run, whatever its status.
    newest: Option<String>,
    /// Whether the run the request claimed, if any, is one of the job's.
    claimed_in_job: bool,
}

impl JobRuns {
    /// The job's status, when it is terminal. An absent or unparseable status
    /// says nothing about the job and does not refuse; the fences that follow
    /// still judge the run.
    fn ended(&self) -> Option<crate::models::JobStatus> {
        self.status
            .as_deref()
            .and_then(|status| status.parse::<crate::models::JobStatus>().ok())
            .filter(crate::models::JobStatus::is_terminal)
    }

    /// The run to dispatch as, preferring what is serving the job now: the
    /// head turn's run when it is live or has a process here, then a live run
    /// with a process here, then any live run; between turns the head turn's
    /// run, then the newest.
    fn dispatch_run(&self, has_process: impl Fn(&str) -> bool) -> Option<String> {
        if let Some(head) = &self.head {
            if self.live.contains(head) || has_process(head) {
                return Some(head.clone());
            }
        }
        self.live
            .iter()
            .find(|run| has_process(run))
            .or(self.live.first())
            .or(self.head.as_ref())
            .or(self.newest.as_ref())
            .cloned()
    }
}

/// Read [`JobRuns`] from the job's routed database: `Ok(None)` when that
/// database answered and holds no row for the job.
async fn read_job_runs(
    orch: &crate::orchestrator::Orchestrator,
    job_id: &str,
    claimed: Option<&str>,
) -> Result<Option<JobRuns>, UnreadableRunRecord> {
    use crate::storage::RowExt;
    let db = crate::execution::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(UnreadableRunRecord::new)?;
    let job_id = job_id.to_string();
    let claimed = claimed.map(str::to_string);
    db.read(|conn| {
        let job_id = job_id.clone();
        let claimed = claimed.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT status, current_turn_id FROM jobs WHERE id = ?1 LIMIT 1",
                    cairn_db::turso::params![job_id.as_str()],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            let status = row.opt_text(0)?;
            let head_turn = row.opt_text(1)?;
            drop(rows);
            let mut runs = JobRuns {
                status,
                ..JobRuns::default()
            };
            if let Some(turn) = head_turn {
                let mut rows = conn
                    .query(
                        "SELECT run_id FROM turns WHERE id = ?1 LIMIT 1",
                        cairn_db::turso::params![turn.as_str()],
                    )
                    .await?;
                if let Some(row) = rows.next().await? {
                    runs.head = row.opt_text(0)?;
                }
            }
            let mut rows = conn
                .query(
                    "SELECT id FROM runs WHERE job_id = ?1 AND status IN ('starting', 'live')
                     ORDER BY created_at DESC",
                    cairn_db::turso::params![job_id.as_str()],
                )
                .await?;
            while let Some(row) = rows.next().await? {
                runs.live.push(row.text(0)?);
            }
            drop(rows);
            let mut rows = conn
                .query(
                    "SELECT id FROM runs WHERE job_id = ?1 ORDER BY created_at DESC LIMIT 1",
                    cairn_db::turso::params![job_id.as_str()],
                )
                .await?;
            if let Some(row) = rows.next().await? {
                runs.newest = Some(row.text(0)?);
            }
            drop(rows);
            if let Some(claimed) = claimed {
                let mut rows = conn
                    .query(
                        "SELECT 1 FROM runs WHERE id = ?1 AND job_id = ?2 LIMIT 1",
                        cairn_db::turso::params![claimed.as_str(), job_id.as_str()],
                    )
                    .await?;
                runs.claimed_in_job = rows.next().await?.is_some();
            }
            Ok(Some(runs))
        })
    })
    .await
    .map_err(UnreadableRunRecord::new)
}

/// What a job's terminal or REPL reads once its job has ended, or when the job
/// no longer exists (`None`).
fn job_ended_refusal(status: Option<crate::models::JobStatus>) -> String {
    match status {
        Some(status) => format!(
            "This call came from a terminal or REPL whose job has ended ({status}), so it no \
             longer speaks for anyone in Cairn. Nothing this call asked for was done. If the \
             job is resumed, this terminal's calls are served again; until then, make the \
             call from a live agent turn."
        ),
        None => "This call came from a terminal or REPL whose job no longer exists, so it no \
                 longer speaks for anyone in Cairn. Nothing this call asked for was done. Stop \
                 the terminal."
            .to_string(),
    }
}

/// Refuse a tool call whose run this runner process does not own, before any
/// handler can produce a side effect (CAIRN-3287).
///
/// An agent process outlives the runner that spawned it: the child handle's drop
/// does not signal the OS process, so a runner that exits leaves its agents
/// reparented and running. Their tool calls keep arriving here with a bearer
/// token that is machine-global and stable across restarts, and the successor
/// runner used to serve them — for 38 minutes in the specimen incident, changing
/// files the whole time. Nothing recorded any of it, because transcript
/// ingestion is an in-process reader thread over the agent's stdout that died
/// with its runner. Serving such a call is therefore strictly worse than
/// refusing it: the work happens and leaves no record that it happened.
///
/// The run's row is read first, on every call, because its absence is decisive
/// on its own. Run rows are deleted only when their issue or thread is erased
/// (`jobs::cleanup::delete_owned_jobs`), and every launch path commits the row
/// before the process can call, so a routed database that answers with no row
/// means the run was erased or its id is stale or forged: [`Disowned::Erased`].
/// A process this runner spawned is no exception — its job can be erased while
/// it runs, and then nothing records what it does.
///
/// A row that is present disowns its run only on two independent signals, both
/// required, so a false positive (which would block every tool call of a
/// genuinely live agent) needs both to be wrong at once:
///
/// 1. The run has no handle in this runner's process registry. That registry is
///    in-memory and starts empty at boot, so a run it holds was spawned here by
///    definition — and every serving run reaches the registry at spawn.
/// 2. The run's own row disowns it — see [`disowned_reason`].
///
/// A routing failure or a read error is not absence: it refuses only the call it
/// hit, as an [`UnreadableRunRecord`], and the next call reads again. A request
/// with no run id (the CLI, the operator) is not fenced.
///
/// A job's terminal or REPL ([`resolve_job_process_request`]) is exempt from
/// [`Disowned::Finalized`] alone. It outlives turns by design, so between turns
/// it acts as its job's finished head run, and that is no zombie: its relay
/// context exists only in this runner's memory, only while its process lives,
/// and only for the holder, process, generation and capability it was started
/// with. That is a stronger proof that this runner serves the caller than
/// signal 1 above, and the incident this fence was built for (a process from a
/// predecessor runner) cannot present one. [`Disowned::PredatesBoot`] and
/// [`Disowned::Erased`] still refuse it, as does the canonical fence after this.
async fn refuse_disowned_run(
    orch: &crate::orchestrator::Orchestrator,
    request: &crate::mcp::types::McpCallbackRequest,
) -> Option<DispatchOutput> {
    let run_id = request
        .run_id
        .as_deref()
        .filter(|run_id| !run_id.is_empty())?;

    let reason = match read_run_ownership(orch, run_id).await {
        Ok(None) => Disowned::Erased,
        Ok(Some(ownership)) => {
            if orch
                .process_state
                .processes
                .lock()
                .is_ok_and(|processes| processes.contains_key(run_id))
            {
                return None;
            }
            let relayed_job_process = request.relayed_job_process().is_some();
            disowned_reason(&ownership, orch.boot_at)
                .filter(|reason| !(relayed_job_process && *reason == Disowned::Finalized))?
        }
        Err(unreadable) => return Some(unreadable.refuse("run_ownership_fence", request, run_id)),
    };

    // An operator seeing this line is seeing a zombie run — the signal that was
    // entirely absent from the incident's logs.
    log::warn!(
        "run_ownership_fence: refused tool={} run={run_id} reason={reason:?} boot_at={}",
        request.tool,
        orch.boot_at
    );
    let content = if request.relayed_job_process().is_some() {
        reason.relayed_refusal()
    } else {
        reason.refusal()
    };
    Some(DispatchOutput::refused(
        content,
        cairn_common::protocol::RefusalClass::RunNotServed,
    ))
}

/// A fence could not read the run's record for this call: the id did not route
/// (a closed team replica, an unparseable id) or the database read failed.
///
/// Deliberately not a [`Disowned`] reason. Nothing is known about the run, so
/// only this call is refused, as retryable, and nothing is latched: the next
/// call reads again and is served if the record is there.
#[derive(Debug, Clone, PartialEq, Eq)]
struct UnreadableRunRecord {
    error: String,
}

impl UnreadableRunRecord {
    fn new(error: impl std::fmt::Display) -> Self {
        Self {
            error: error.to_string(),
        }
    }

    /// What the agent reads instead of a tool result. Phrased as the opposite of
    /// the disowned refusals: transient, nothing done, retry.
    fn refusal(&self) -> String {
        format!(
            "This tool call was not served: Cairn could not read this run's record just now \
             ({}), so it could not confirm the run is still recorded. Nothing this call asked \
             for was done. This is transient and says nothing about the run itself. Retry the \
             call; if it keeps failing, report the error above.",
            self.error
        )
    }

    fn refuse(
        &self,
        fence: &str,
        request: &crate::mcp::types::McpCallbackRequest,
        run_id: &str,
    ) -> DispatchOutput {
        log::warn!(
            "{fence}: refused tool={} run={run_id} reason=unreadable_record (retryable) error={}",
            request.tool,
            self.error
        );
        DispatchOutput::refused(
            self.refusal(),
            cairn_common::protocol::RefusalClass::Transient,
        )
    }
}

/// The run's ownership columns from its routed database: `Ok(None)` when that
/// database answered and holds no row for it.
///
/// Routed the way every other run-scoped read routes it: a team replica's run
/// resolves against that replica, never the private database.
async fn read_run_ownership(
    orch: &crate::orchestrator::Orchestrator,
    run_id: &str,
) -> Result<Option<RunOwnership>, UnreadableRunRecord> {
    let db = crate::execution::routing::routing_db_for_id(&orch.db, run_id)
        .await
        .map_err(UnreadableRunRecord::new)?;
    load_run_ownership(&db, run_id)
        .await
        .map_err(UnreadableRunRecord::new)
}

/// Refuse a tool call from a run whose execution no longer owns its issue's
/// attempt (CAIRN-4665).
///
/// On cairn/4658 a superseded execution's builder ran five more turns against
/// the same files its successor was editing, and every one of those edits
/// arrived as an ordinary tool call. This is the seam that refuses them.
///
/// Proceeds only where there is genuinely nothing to judge: a request with no
/// run id, or a run with no job or no execution (thread runs, chat runs). A run
/// with no row at all never reaches here; [`refuse_disowned_run`] refused it. A
/// run whose lineage says superseded, or whose admission generation no longer
/// matches its execution's, is refused, and a lineage that cannot be read
/// refuses this call as an [`UnreadableRunRecord`].
async fn refuse_superseded_execution(
    orch: &crate::orchestrator::Orchestrator,
    request: &crate::mcp::types::McpCallbackRequest,
) -> Option<DispatchOutput> {
    let run_id = request
        .run_id
        .as_deref()
        .filter(|run_id| !run_id.is_empty())?;
    let fence = match crate::execution::routing::routing_db_for_id(&orch.db, run_id).await {
        Ok(db) => crate::execution::canonical::fence_for_run(&db, run_id)
            .await
            .map_err(UnreadableRunRecord::new),
        Err(error) => Err(UnreadableRunRecord::new(error)),
    };
    let fence = match fence {
        Ok(fence) => fence,
        Err(unreadable) => return Some(unreadable.refuse("canonical_fence", request, run_id)),
    };
    let refusal = fence.refusal()?;
    log::warn!(
        "canonical_fence: refused tool={} run={run_id} — its execution was superseded",
        request.tool
    );
    Some(DispatchOutput::refused(
        refusal,
        cairn_common::protocol::RefusalClass::Superseded,
    ))
}

/// The `runs` columns that decide whether this runner owns a run.
#[derive(Debug, Clone)]
struct RunOwnership {
    started_at: Option<i64>,
    created_at: i64,
    status: Option<String>,
}

/// Why a run is not this runner process's to serve.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Disowned {
    /// Spawned before this runner booted, so its owner was a predecessor process
    /// — which took the transcript reader with it when it exited.
    PredatesBoot,
    /// Already finalized: whatever is still calling tools for it has outlived
    /// the bookkeeping that would record what it does.
    Finalized,
    /// Its routed database holds no row for it: the issue or thread that owned
    /// it was erased, or the id is stale or forged.
    Erased,
}

impl Disowned {
    /// What the agent reads instead of a tool result.
    ///
    /// [`DispatchOutput`] has no error channel by design, so a refusal is
    /// content. Phrased to make a model stop rather than retry: it names the
    /// terminal fact (nothing is recording this run), rules out retrying, and
    /// names what would work instead. Modelled on the closed-session refusal in
    /// `execution::jobs::lifecycle`.
    fn refusal(self) -> String {
        let cause = match self {
            Disowned::PredatesBoot => {
                "The Cairn runner process that started this session has exited"
            }
            Disowned::Finalized => "This run has already been finalized",
            // No successor execution to point at: the issue itself may be gone.
            Disowned::Erased => {
                return "This run is no longer served. Its record no longer exists: the issue \
                        or thread it belonged to was erased, or this run id is not one Cairn \
                        issued. Nothing records this session, so anything this call did would \
                        happen with no record that it happened. Stop here. Retrying will not \
                        help and no further tool call for this run will be served."
                    .to_string()
            }
        };
        format!(
            "This run is no longer served. {cause}, so nothing is recording this session's \
             transcript: any file this call changed would be changed with no record that it \
             happened. Stop here. Retrying will not help and no further tool call for this run \
             will be served. The work carries forward in a new execution on the issue, which \
             starts a fresh session whose transcript is intact."
        )
    }

    /// What a job's terminal or REPL reads instead. Its run was resolved from
    /// its job, so the remedy is the job's next turn, not a new execution, and
    /// the same terminal is served again once that turn runs.
    fn relayed_refusal(self) -> String {
        let cause = match self {
            Disowned::PredatesBoot => {
                "its job last ran under an earlier Cairn runner process, so nothing records \
                 that run now"
            }
            Disowned::Finalized => "its job's run has ended",
            Disowned::Erased => "its job's run record no longer exists",
        };
        format!(
            "This call came from a terminal or REPL, and {cause}. Nothing this call asked for \
             was done. Make the call from your current turn; this terminal's calls are served \
             again while its job runs a turn under this runner."
        )
    }
}

/// Whether a run's own row disowns it, given the host's boot time.
///
/// The pre-boot test is [`crate::runs::ownership::predates_host_boot`], the single
/// definition of that boundary — startup reconciliation selects its candidates
/// with the same predicate, so the fence and the sweep cannot disagree about which
/// runs a predecessor left behind.
fn disowned_reason(ownership: &RunOwnership, boot_at: i64) -> Option<Disowned> {
    if crate::runs::ownership::predates_host_boot(
        ownership.started_at,
        ownership.created_at,
        boot_at,
    ) {
        return Some(Disowned::PredatesBoot);
    }
    // Defense in depth for the window before startup reconciliation has swept —
    // it took 15s in the specimen incident while the callback was already being
    // served. Every path that marks a run terminal either kills its process
    // first (`lifecycle::kill_session_with_reason`, `finalize_run` on exit) or is
    // reconciling a run whose process is already unregistered, so an agent
    // process still calling tools for a terminal run is an anomaly by
    // construction. A job's terminal or REPL is not an agent process: it
    // outlives turns by design, and `refuse_disowned_run` exempts it from this
    // arm alone. An absent or unparseable status is not terminal, and fails
    // open.
    ownership
        .status
        .as_deref()
        .and_then(|status| status.parse::<crate::models::RunStatus>().ok())
        .filter(|status| status.is_terminal())
        .map(|_| Disowned::Finalized)
}

/// Read one run's ownership columns. `Ok(None)` when the row is absent.
async fn load_run_ownership(
    db: &crate::storage::LocalDb,
    run_id: &str,
) -> crate::storage::DbResult<Option<RunOwnership>> {
    use crate::storage::RowExt;
    let run_id = run_id.to_string();
    db.read(|conn| {
        let run_id = run_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT started_at, created_at, status FROM runs WHERE id = ?1 LIMIT 1",
                    cairn_db::turso::params![run_id.as_str()],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            Ok(Some(RunOwnership {
                started_at: row.opt_i64(0)?,
                created_at: row.i64(1)?,
                status: row.opt_text(2)?,
            }))
        })
    })
    .await
}

/// Dispatch a tool call to the appropriate cairn-core handler.
///
/// Takes a [`CheckedInvocation`] rather than a request: this is the function that
/// hands input to handlers, and the parameter type is what makes "was this input
/// checked?" a compile-time question.
async fn execute_tool(
    orch: &crate::orchestrator::Orchestrator,
    checked: &CheckedInvocation<'_, crate::mcp::types::McpCallbackRequest>,
) -> String {
    let request = checked.request();
    match request.tool.as_str() {
        // File and resource mutation tool
        // Type-erased, not just boxed: the transport requires the whole
        // tool-dispatch future to be `Send`, and proving that walks every
        // concrete future nested inside it. Every resource-write arm nests
        // beneath `handle_write`, so its concrete type is the deepest; on
        // Windows (deeper `mio` types) it overflowed the trait solver's
        // recursion limit. A `dyn Future + Send` here proves the write subtree
        // once, from this shallower root.
        // An enrolled outside agent's write is judged item by item; each item
        // it may make is then served alone by the ordinary write.
        "write" if request.api_client().is_some() => {
            let write: std::pin::Pin<Box<dyn std::future::Future<Output = String> + Send + '_>> =
                Box::pin(crate::mcp::handlers::write::serve_client_write(
                    orch, request,
                ));
            write.await
        }
        "write" => {
            let write: std::pin::Pin<Box<dyn std::future::Future<Output = String> + Send + '_>> =
                off_frame(|| crate::mcp::handlers::write::handle_write(orch, request));
            write.await
        }
        "read" => off_frame(|| crate::mcp::handlers::read::handle_read_file(orch, request)).await,
        "read_batch" => {
            off_frame(|| crate::mcp::handlers::read::handle_read_batch(orch, request)).await
        }

        // Host process introspection for `cairn://dev/pid`, which relays this to
        // a dev instance so an external tool (e.g. Axon accessibility) can target
        // the instance's window. Since the runner-daemon split the callback is
        // served by the windowless `cairn-runner`, so return the desktop UI pid
        // it registered over `/ws` when a window is attached. A runner pid is
        // never a valid substitute because the daemon owns no native window.
        "process_info" => orch
            .attached_ui_pid()
            .map(|pid| pid.to_string())
            .unwrap_or_else(|| NO_ATTACHED_UI_PID.to_string()),

        "run" => off_frame(|| crate::mcp::handlers::run::handle_run(orch, request)).await,

        // Externally-driven attention long-poll (no polling)
        "watch" => off_frame(|| crate::mcp::handlers::watch::handle_watch(orch, request)).await,

        // Web + local-PDF reads (routed from `read` to the active web-fetch
        // provider and PDF service)
        "read_web" => off_frame(|| crate::mcp::handlers::web::handle_read_web(orch, request)).await,

        // Resource tools
        "read_resource" => {
            off_frame(|| crate::mcp::handlers::resources::handle_read_resource(orch, request)).await
        }
        "read_issue_resource" => {
            off_frame(|| {
                crate::mcp::handlers::issue_resources::handle_read_issue_resource(orch, request)
            })
            .await
        }

        _ => format!("Unknown tool: {}", request.tool),
    }
}

/// Hash an affordance block for session-scoped collapse.
pub(crate) fn hash_content(content: &str) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    content.hash(&mut hasher);
    hasher.finish()
}

/// Reads of the same terminal within one turn before nudging the agent to set a
/// wake instead of polling. Re-fires every multiple thereafter (the 3rd, 6th,
/// 9th… read). Conservative to start; tune from the `terminal_poll_nudge`
/// telemetry.
const TERMINAL_POLL_NUDGE_COUNT: u32 = 3;

/// Nudge an agent that is busy-polling a still-moving resource -- a running
/// terminal, or a node's unsettled check lanes -- toward waiting on it instead.
///
/// Busy-poll detection uses a content-independent call count per target and
/// turn, tracked via [`crate::agent_process::process::ProcessState::record_repeat`].
///
/// A poll loop is a single turn (an agent that reads a still-running terminal and
/// *ends* its turn goes idle, and with no wake nothing resumes it), so the
/// per-turn grain is exactly right. The nudge rides [`DispatchOutput::reminders`]
/// as a `<system-reminder>`, leaving the structured read envelope untouched, and
/// never blocks the read: the agent always gets the live terminal output plus the
/// reminder, so a single confirming read is never penalized.
async fn augment_with_poll_nudge(
    orch: &crate::orchestrator::Orchestrator,
    request: &crate::mcp::types::McpCallbackRequest,
    reminders: &mut Vec<String>,
) {
    // Advice for the model doing the polling: a program's read neither earns a
    // nudge nor counts toward the model's.
    if !request.is_model_facing() {
        return;
    }
    let Some(run_id) = request.run_id.as_deref() else {
        return;
    };
    // Collect targets from the read-batch (`paths`) and single-read
    // (`uri`/`path`) payload shapes; a call naming neither kind costs two
    // prefix scans and nothing else.
    let targets = collect_terminal_targets(&request.payload);
    augment_with_checks_poll_nudge(orch, run_id, &request.payload, reminders).await;

    for (identity, slug) in targets {
        // Content-independent: key on the query-stripped identity so `?new=true`
        // and a plain read of the same terminal count as one target.
        let fingerprint = format!("terminal_poll\u{1}{identity}");
        let count = orch.process_state.record_repeat(run_id, &fingerprint);
        // Fire on the Nth read and every multiple thereafter (3rd, 6th, 9th…),
        // not on every read past the threshold.
        if count < TERMINAL_POLL_NUDGE_COUNT || !count.is_multiple_of(TERMINAL_POLL_NUDGE_COUNT) {
            continue;
        }
        // The agent that already subscribed a wake on this terminal is doing the
        // right thing (a single confirming read) -> do not nudge.
        if terminal_wake_active(orch, run_id, &slug).await {
            continue;
        }
        log::info!("terminal_poll_nudge: run={run_id} slug={slug} count={count}");
        reminders.push(build_terminal_poll_nudge(&identity, count));
    }
}

/// Nudge an agent that is busy-polling a node's check lanes toward waiting on
/// them instead.
///
/// Uses the same per-target, per-turn call count as the terminal nudge.
async fn augment_with_checks_poll_nudge(
    orch: &crate::orchestrator::Orchestrator,
    run_id: &str,
    payload: &serde_json::Value,
    reminders: &mut Vec<String>,
) {
    let targets = collect_checks_targets(payload);
    if targets.is_empty() {
        return;
    }
    let Some(job_id) = crate::messages::side_channel::job_id_for_run(&orch.db.local, run_id).await
    else {
        return;
    };
    let home = crate::jobs::queries::home_uri_for_job(&orch.db.local, &job_id)
        .await
        .ok()
        .flatten();
    for identity in targets {
        let fingerprint = format!("checks_poll\u{1}{identity}");
        let count = orch.process_state.record_repeat(run_id, &fingerprint);
        if count < TERMINAL_POLL_NUDGE_COUNT || !count.is_multiple_of(TERMINAL_POLL_NUDGE_COUNT) {
            continue;
        }
        let Ok(coords) =
            crate::execution::checks_settlement::checks_coords(&identity, home.as_deref())
        else {
            continue;
        };
        // Already waiting on this node the right way -> a confirming read is
        // not a poll loop.
        if checks_wake_active(orch, &job_id, &coords.canonical).await {
            continue;
        }
        // A node reading its OWN lanes cannot wait on them inline: the wave is
        // armed by its turn ENDING. The wake is the only shape that serves it,
        // so that is the only one offered.
        let own = home
            .as_deref()
            .is_some_and(|home| coords.canonical == format!("{home}/checks"));
        log::info!(
            "checks_poll_nudge: run={run_id} checks={} count={count}",
            coords.canonical
        );
        reminders.push(build_checks_poll_nudge(&coords.canonical, own, count));
    }
}

/// Whether the agent's job already holds an active settled-checks subscription
/// on this node. Fail-open, like [`terminal_wake_active`]: the only failure
/// direction is a nudge that fires when it need not have.
async fn checks_wake_active(
    orch: &crate::orchestrator::Orchestrator,
    job_id: &str,
    checks_uri: &str,
) -> bool {
    let (job_id, checks_uri) = (job_id.to_string(), checks_uri.to_string());
    orch.db
        .local
        .read(move |conn| {
            let (job_id, checks_uri) = (job_id.clone(), checks_uri.clone());
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT 1 FROM wake_subscriptions
                         WHERE job_id = ?1 AND state = 'active'
                           AND source_kind = 'condition' AND source_ref = ?2
                         LIMIT 1",
                        cairn_db::turso::params![job_id.as_str(), checks_uri.as_str()],
                    )
                    .await?;
                Ok(rows.next().await?.is_some())
            })
        })
        .await
        .unwrap_or(false)
}

/// Build the checks-poll nudge: name the node and the poll count, then give the
/// copy-pasteable call that actually waits.
fn build_checks_poll_nudge(checks_uri: &str, own: bool, count: u32) -> String {
    let head = format!(
        "You've read `{checks_uri}` {count} times this turn and its lanes haven't settled. Polling spends the current turn waiting."
    );
    if own {
        return format!(
            "{head}\n\nThese are your OWN lanes, and your turn-end wave is armed by this turn ENDING \u{2014} so no inline wait can ever see it settle. Subscribe and end your turn:\n  write({{changes:[{{target:\"cairn:~/wakes\",mode:\"append\",payload:{{subscribe:{{kind:\"checks\"}}}}}}]}})"
        );
    }
    format!(
        "{head}\n\nWait for every lane to settle:\n  run({{commands:[{{waitFor:{{kind:\"checks\",ref:\"{checks_uri}\",on:\"settled\"}}}}]}})\n\nWait for one suite:\n  run({{commands:[{{waitFor:{{kind:\"checks\",ref:\"{checks_uri}\",on:\"verdict\",suite:\"<name>\"}}}}]}})\n\nUse `cairn:~/wakes` ({{subscribe:{{kind:\"checks\",ref:\"{checks_uri}\"}}}}) only if your turn is otherwise complete and you want a later notification. Do not keep reading the checks resource."
    )
}

/// Every read target named by a tool payload, across the read-batch (`paths`)
/// and single-read (`uri`/`path`) shapes.
fn read_targets(payload: &serde_json::Value) -> Vec<String> {
    let mut raw: Vec<String> = Vec::new();
    if let Some(paths) = payload.get("paths").and_then(|value| value.as_array()) {
        raw.extend(
            paths
                .iter()
                .filter_map(|entry| entry.as_str().map(str::to_string)),
        );
    }
    for key in ["uri", "path"] {
        if let Some(target) = payload.get(key).and_then(|value| value.as_str()) {
            raw.push(target.to_string());
        }
    }
    raw
}

/// Collect distinct checks read targets from a tool payload, query-stripped.
///
/// Deliberately syntactic: the coordinates are only resolved once a target has
/// actually crossed the poll threshold, so the hot path costs a prefix test.
fn collect_checks_targets(payload: &serde_json::Value) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for target in read_targets(payload) {
        let identity = target.split('?').next().unwrap_or(&target).trim();
        let names_checks = identity == "cairn:~/checks"
            || matches!(
                cairn_uri::parse_uri(identity),
                Some(
                    cairn_uri::CairnResource::NodeChecks { .. }
                        | cairn_uri::CairnResource::TaskChecks { .. }
                )
            );
        if names_checks && !out.iter().any(|existing| existing == identity) {
            out.push(identity.to_string());
        }
    }
    out
}

/// Collect distinct terminal read targets from a tool payload as
/// `(query-stripped identity, slug)` pairs. Any non-terminal target is skipped.
fn collect_terminal_targets(payload: &serde_json::Value) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    for target in read_targets(payload) {
        if let Some((identity, slug)) = terminal_identity_and_slug(&target) {
            // The same terminal listed twice in one call is one read of it.
            if !out.iter().any(|(existing, _)| existing == &identity) {
                out.push((identity, slug));
            }
        }
    }
    out
}

/// Resolve a read target to its `(query-stripped identity, terminal slug)` when
/// it names a terminal, else `None`.
///
/// Handles both the agent-facing home-relative `cairn:~/terminal/<slug>` form —
/// which `parse_uri` does **not** resolve, yet is exactly what agents type — and
/// a canonical `.../terminal/<slug>` URI (node, task, or project terminal).
fn terminal_identity_and_slug(target: &str) -> Option<(String, String)> {
    let identity = target.split('?').next().unwrap_or(target).trim();
    if identity.is_empty() {
        return None;
    }
    // Home-relative `cairn:~/terminal/<slug>` (exactly one trailing segment).
    if let Some(rest) = identity.strip_prefix("cairn:~/terminal/") {
        if rest.is_empty() || rest.contains('/') {
            return None;
        }
        return Some((identity.to_string(), rest.to_string()));
    }
    // Canonical node/task/project terminal URIs.
    match cairn_uri::parse_uri(identity) {
        Some(
            cairn_uri::CairnResource::NodeTerminal { slug, .. }
            | cairn_uri::CairnResource::TaskTerminal { slug, .. }
            | cairn_uri::CairnResource::ProjectTerminal { slug, .. },
        ) => Some((identity.to_string(), slug)),
        _ => None,
    }
}

/// Whether the agent's job already holds an active wake subscription on this
/// terminal. A best-effort, fail-open check: a slug-suffix match against the
/// `process`-kind subscriptions avoids re-deriving the full canonical URI while
/// staying specific (subscriptions store the canonical `.../terminal/<slug>` URI
/// as `source_ref`). Any query error or unresolved job returns `false` so the
/// nudge still fires rather than being silently swallowed.
async fn terminal_wake_active(
    orch: &crate::orchestrator::Orchestrator,
    run_id: &str,
    slug: &str,
) -> bool {
    let Some(job_id) = crate::messages::side_channel::job_id_for_run(&orch.db.local, run_id).await
    else {
        return false;
    };
    // Escape LIKE metacharacters in the slug so a slug containing `_` or `%`
    // (e.g. `my_dev`) matches literally rather than as a wildcard — a raw slug
    // here could otherwise suppress the nudge for a *different* terminal whose
    // slug differs only at that position. (Two same-slug terminals across nodes
    // in one job still cross-suppress via this suffix match; that is acceptable:
    // the only failure direction is a missed nudge, never a wrong one, and it
    // avoids re-deriving the full canonical URI here.)
    let escaped = slug
        .replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_");
    let pattern = format!("%/terminal/{escaped}");
    orch.db
        .local
        .read(move |conn| {
            let job_id = job_id.clone();
            let pattern = pattern.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT 1 FROM wake_subscriptions
                         WHERE job_id = ?1 AND state = 'active'
                           AND source_kind = 'process'
                           AND source_ref LIKE ?2 ESCAPE '\\'
                         LIMIT 1",
                        cairn_db::turso::params![job_id.as_str(), pattern.as_str()],
                    )
                    .await?;
                Ok(rows.next().await?.is_some())
            })
        })
        .await
        .unwrap_or(false)
}

/// Build the terminal-poll nudge: name the terminal and the poll count, then give
/// copy-pasteable subscribe calls for both the finishing-command (exit) and
/// never-exiting-process (output phrase) cases. Repeats the ref exactly as the
/// agent read it: a terminal ref resolves only in the scope it names, so
/// rewriting a project terminal's URI as `cairn:~/terminal/<slug>` would point
/// the suggested wait at the agent's own same-slug terminal.
fn build_terminal_poll_nudge(reference: &str, count: u32) -> String {
    format!(
        "You've read `{reference}` {count} times this turn and it hasn't finished. Polling spends the current turn waiting.\n\nWait for exit:\n  run({{commands:[{{waitFor:{{kind:\"terminal\",ref:\"{reference}\",on:\"exit\"}}}}]}})\n\nWait for readiness output:\n  run({{commands:[{{waitFor:{{kind:\"terminal\",ref:\"{reference}\",on:\"output\",phrase:\"<ready line>\"}}}}]}})\n\nUse `cairn:~/wakes` only if your turn is otherwise complete and you want a later notification. Do not keep reading the terminal."
    )
}

/// The framed reminder bytes one tool result may still claim at its boundary.
///
/// Reminders are claimed in delivery order while each fits `available`; the
/// first that does not, and every one after it, stays unclaimed for a later
/// boundary or the turn end. An item whose framed size exceeds
/// `inline_ceiling` could never fit any boundary of this run, so it is claimed
/// and delivered as a reference to its durable original, naming `limit`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReminderBudget {
    /// Framed bytes still claimable; each claim subtracts its framed size.
    pub available: usize,
    /// The declared delivery limit, named in a reference.
    pub limit: usize,
    /// The framed size above which an item is delivered by reference.
    pub inline_ceiling: usize,
}

/// How a reminder that fits its budget is claimed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReminderFit {
    /// Whole, as rendered.
    Inline,
    /// As a reference to its durable original, which no boundary of this run
    /// could carry whole.
    Reference,
}

impl ReminderBudget {
    pub const UNBOUNDED: Self = Self {
        available: usize::MAX,
        limit: usize::MAX,
        inline_ceiling: usize::MAX,
    };

    /// How `body` can be claimed from what remains, or `None` when it must
    /// wait. An oversized body is claimable only by reference: `reference_bound`
    /// is the longest address its original could be recorded at, and without
    /// one it has no durable home to point to.
    pub(crate) fn fit(&self, body: &str, reference_bound: Option<&str>) -> Option<ReminderFit> {
        if !self.is_oversized(body) {
            return (cairn_common::delivery::framed_reminder_bytes(body) <= self.available)
                .then_some(ReminderFit::Inline);
        }
        let reference = self.reference(body, reference_bound?);
        (cairn_common::delivery::framed_reminder_bytes(&reference) <= self.available)
            .then_some(ReminderFit::Reference)
    }

    /// Whether `body` is larger than any boundary of this run could carry.
    pub(crate) fn is_oversized(&self, body: &str) -> bool {
        cairn_common::delivery::framed_reminder_bytes(body) > self.inline_ceiling
    }

    /// The reminder delivered in place of oversized `body`, recorded whole at
    /// `uri`.
    fn reference(&self, body: &str, uri: &str) -> String {
        cairn_common::delivery::oversized_reminder_reference(body.len(), self.limit, uri)
    }

    /// Subtract a claimed reminder's framed size.
    pub(crate) fn spend(&mut self, body: &str) {
        self.available = self
            .available
            .saturating_sub(cairn_common::delivery::framed_reminder_bytes(body));
    }
}

/// Where this run's transcript events are addressed, `{home}/chat/{run_seq}/`,
/// looked up once and only when an oversized reminder needs a reference.
struct EventHome<'a> {
    orch: &'a crate::orchestrator::Orchestrator,
    run_id: &'a str,
    prefix: Option<Option<String>>,
}

impl EventHome<'_> {
    async fn prefix(&mut self) -> Option<&str> {
        if self.prefix.is_none() {
            let uri = crate::mcp::handlers::write::build_current_event_uri(
                &self.orch.db.local,
                self.run_id,
                0,
            )
            .await;
            self.prefix = Some(uri.and_then(|uri| uri.strip_suffix('0').map(str::to_string)));
        }
        self.prefix.as_ref().and_then(|prefix| prefix.as_deref())
    }

    /// For an oversized `body`, the longest address an event of this run could
    /// have, which sizes its reference before the event exists.
    async fn reference_bound(&mut self, budget: &ReminderBudget, body: &str) -> Option<String> {
        if !budget.is_oversized(body) {
            return None;
        }
        let prefix = self.prefix().await?;
        Some(format!("{prefix}{}", i32::MAX))
    }

    fn at(&self, sequence: i32) -> Option<String> {
        let prefix = self.prefix.as_ref()?.as_deref()?;
        Some(format!("{prefix}{sequence}"))
    }
}

/// The reminder for an item claimed with `fit` whose delivery was recorded as
/// `event`, spent from `budget`. `None` when it goes by reference and there is
/// no recorded event to point to.
fn claimed_reminder(
    budget: &mut ReminderBudget,
    home: &EventHome<'_>,
    fit: ReminderFit,
    body: String,
    event: Option<&crate::messages::transcript::RecordedEvent>,
) -> Option<String> {
    let reminder = match fit {
        ReminderFit::Inline => body,
        ReminderFit::Reference => budget.reference(&body, &home.at(event?.sequence)?),
    };
    budget.spend(&reminder);
    Some(reminder)
}

/// Deliver what waits for this agent into a tool result: the user's `steer`
/// follow-ups, child side-channel notices, and live attention pushes, one
/// reminder body per item, claimed only while they fit `budget`. Each pushed
/// entry is the inner reminder text; the CLI wraps it in the
/// `<system-reminder>` envelope.
async fn augment_with_queued_dms(
    orch: &crate::orchestrator::Orchestrator,
    request: &crate::mcp::types::McpCallbackRequest,
    reminders: &mut Vec<String>,
    budget: &mut ReminderBudget,
) {
    // Claiming stamps an item delivered, and only a model-facing call hands its
    // reminders to a model. A program's call under the same run (the SDK,
    // inline code, a service, the CLI) would claim and then drop them, so it
    // leaves them pending for the enclosing turn's next model-facing boundary
    // or for the turn end.
    if !request.is_model_facing() {
        return;
    }
    let Some(run_id) = request.run_id.as_deref() else {
        return;
    };
    let Some(job_id) = crate::messages::side_channel::job_id_for_run(&orch.db.local, run_id).await
    else {
        return;
    };
    crate::orchestrator::lifecycle::displace_at_tool_boundary(orch, run_id, &job_id).await;
    if !tool_boundary_has_pending(orch, &job_id).await {
        return;
    }
    reminders.extend(deliver_at_tool_boundary(orch, run_id, &job_id, budget));
}

/// Whether anything waits for `job_id` at a tool boundary. Usually nothing
/// does, and finding that out costs three reads and no lock. A read that fails
/// answers yes, so the delivery itself runs and reports the failure.
async fn tool_boundary_has_pending(orch: &crate::orchestrator::Orchestrator, job_id: &str) -> bool {
    let db = &orch.db.local;
    let steers = crate::messages::queued::peek_tool_boundary_pending_async(db, job_id).await;
    let notices =
        crate::messages::side_channel::peek_pending_side_channel_for_job_async(db, job_id).await;
    let pushes = crate::orchestrator::attention_push::pending_deliverable_live(
        db,
        job_id,
        crate::orchestrator::attention_push::Boundary::Event,
    )
    .await;
    !matches!(steers, Ok(false))
        || !notices.is_ok_and(|notices| notices.is_empty())
        || !pushes.is_ok_and(|pushes| pushes.is_empty())
}

/// Deliver at a tool boundary of `run_id`, fenced against the job's launch.
///
/// Claiming stamps an item delivered, so it must reach a live turn of this run
/// or not be claimed at all. Two things hold for the whole claim-and-record:
///
/// - The job's launch lock. A launch claims every pending item for the turn it
///   starts, and an operator Compact holds the lock from its first teardown
///   step through its successor's launch. When either holds it, nothing is
///   claimed here and the items stay pending for that launch.
/// - A running turn on `run_id`. A Compact settles every turn of the session it
///   tears down, so a tool call that outlives the Compact (its boundary
///   arriving after the lock is released) finds no running turn and claims
///   nothing.
///
/// Neither fence drops anything: a deferred item is delivered at a later
/// boundary or turn end. Nor does `budget`: what does not fit stays pending
/// the same way. The lock is a std mutex, so the guarded work runs to
/// completion on a database runtime rather than across an `.await`.
pub fn deliver_at_tool_boundary(
    orch: &crate::orchestrator::Orchestrator,
    run_id: &str,
    job_id: &str,
    budget: &mut ReminderBudget,
) -> Vec<String> {
    let lock = orch.job_launch_lock(job_id);
    let _launch = match lock.try_lock() {
        Ok(guard) => guard,
        Err(std::sync::TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
        Err(std::sync::TryLockError::WouldBlock) => return Vec::new(),
    };
    crate::storage::run_db_blocking(|| async move {
        if !run_has_running_turn(orch, run_id).await? {
            return Ok(Vec::new());
        }
        Ok(drain_tool_boundary(orch, run_id, job_id, budget).await)
    })
    .unwrap_or_else(|error| {
        log::warn!("Tool-boundary delivery for run {run_id} was skipped: {error}");
        Vec::new()
    })
}

async fn run_has_running_turn(
    orch: &crate::orchestrator::Orchestrator,
    run_id: &str,
) -> Result<bool, String> {
    use crate::storage::RowExt;
    let db = crate::execution::routing::owning_db_for_run(&orch.db, run_id)
        .await
        .map_err(|error| error.to_string())?;
    db.query_one(
        "SELECT EXISTS(SELECT 1 FROM turns WHERE run_id = ?1 AND state = 'running')",
        cairn_db::turso::params![run_id.to_string()],
        |row| row.i64(0),
    )
    .await
    .map(|running| running != 0)
    .map_err(|error| error.to_string())
}

/// Claim, record, and render what is pending at this boundary, in delivery
/// order (the user's follow-ups, then side-channel notices, then attention
/// pushes) and only as far as each fits `budget`. The first item that does not
/// fit, and everything after it, stays pending with no stamp and no transcript
/// event. Each item is peeked and rendered, then claimed by id, atomically, so
/// the Claude hook path can't double-deliver it; an item another claim took
/// first is skipped.
async fn drain_tool_boundary(
    orch: &crate::orchestrator::Orchestrator,
    run_id: &str,
    job_id: &str,
    budget: &mut ReminderBudget,
) -> Vec<String> {
    let short_job = &job_id[..job_id.len().min(8)];
    let db = &orch.db.local;
    // CAIRN-1309: the user's `steer` follow-ups are delivered at the tool
    // boundary, mid-turn. `queue` rows are intentionally left pending for the
    // turn-end/resume sweep in `continue_job_impl`.
    let steers = crate::messages::queued::peek_tool_boundary_for_job_async(db, job_id)
        .await
        .unwrap_or_else(|e| {
            log::warn!("Failed to read steer queued messages for job {short_job}: {e}");
            Vec::new()
        });
    let notices =
        crate::messages::side_channel::peek_pending_side_channel_for_job_async(db, job_id)
            .await
            .unwrap_or_else(|e| {
                log::warn!("Failed to read pending side-channel notices for job {short_job}: {e}");
                Vec::new()
            });
    // Every live push for this busy agent rides the event boundary, regardless
    // of wake level. The running job is the recipient. Wake level governs whether
    // an *idle* agent is roused, not whether an active one sees a push: `passive`
    // pushes never *woke* this agent (it is already running), but they ride along
    // at the next tool-call return just like rousing pushes. Lazy-resolved so a
    // push whose referent already resolved is skipped.
    let pushes = crate::orchestrator::attention_push::pending_deliverable_live(
        db,
        job_id,
        crate::orchestrator::attention_push::Boundary::Event,
    )
    .await
    .unwrap_or_else(|e| {
        log::warn!("Failed to read attention pushes for job {short_job}: {e}");
        Vec::new()
    });

    let mut reminders = Vec::new();
    if steers.is_empty() && notices.is_empty() && pushes.is_empty() {
        return reminders;
    }

    // Each claimed item records the same transcript event the Claude hook
    // writes when it claims, so cross-agent communication shows up in the
    // transcript view whichever boundary delivered it. The CLI wraps each
    // reminder body in a `<system-reminder>` envelope.
    let session_id =
        crate::messages::transcript::run_session_for_event(&orch.db.local, run_id).await;
    let mut home = EventHome {
        orch,
        run_id,
        prefix: None,
    };
    let mut steered = false;
    'claims: {
        for msg in &steers {
            let body = msg.render();
            let bound = home.reference_bound(budget, &body).await;
            let Some(fit) = budget.fit(&body, bound.as_deref()) else {
                break 'claims;
            };
            match crate::messages::queued::claim_tool_boundary_by_id_async(db, msg).await {
                Ok(true) => {}
                Ok(false) => continue,
                Err(e) => {
                    log::warn!("Failed to claim steer {} for job {short_job}: {e}", msg.id);
                    break 'claims;
                }
            }
            steered = true;
            let event = crate::messages::transcript::insert_queued_user_event(
                orch,
                run_id,
                session_id.as_deref(),
                msg,
                fit == ReminderFit::Reference,
            )
            .await;
            let Some(reminder) = claimed_reminder(budget, &home, fit, body, event.as_ref()) else {
                // Unrecorded, a reference would point at nothing: hand it back.
                if let Err(e) = crate::messages::queued::restore_claimed_async(
                    db,
                    std::slice::from_ref(&msg.id),
                )
                .await
                {
                    log::warn!("Failed to return steer {} to pending: {e}", msg.id);
                }
                break 'claims;
            };
            reminders.push(reminder);
        }

        for notice in &notices {
            let body = notice.render();
            let bound = home.reference_bound(budget, &body).await;
            let Some(fit) = budget.fit(&body, bound.as_deref()) else {
                break 'claims;
            };
            match crate::messages::side_channel::claim_pending_side_channel_by_id_async(db, notice)
                .await
            {
                Ok(true) => {}
                Ok(false) => continue,
                Err(e) => {
                    log::warn!(
                        "Failed to claim notice {} for job {short_job}: {e}",
                        notice.id
                    );
                    break 'claims;
                }
            }
            let event = crate::messages::transcript::insert_side_channel_event(
                orch,
                run_id,
                session_id.as_deref(),
                notice,
                fit == ReminderFit::Reference,
            )
            .await;
            let Some(reminder) = claimed_reminder(budget, &home, fit, body, event.as_ref()) else {
                if let Err(e) = crate::orchestrator::wakes::unclaim_live_side_channel_by_id_async(
                    db, &notice.id,
                )
                .await
                {
                    log::warn!("Failed to return notice {} to pending: {e}", notice.id);
                }
                break 'claims;
            };
            reminders.push(reminder);
        }

        claim_pushes(
            orch,
            run_id,
            job_id,
            session_id.as_deref(),
            &pushes,
            budget,
            &mut home,
            &mut reminders,
        )
        .await;
    }

    if steered {
        let _ = orch.services.emitter.emit(
            "db-change",
            serde_json::json!({"table": "queued_messages", "action": "update"}),
        );
    }
    reminders
}

/// Claim the leading `pushes` that fit `budget` under one carrying event that
/// holds only them, stamped delivered by it atomically (CAIRN-1881).
///
/// CAIRN-1891: the reminder carries the push's referent content resolved inline
/// (the PR summary/diff, plan, question, or permission) so the agent acts
/// without a round-trip read, and the carrying event keeps that same resolved
/// text beside the lean card for the detail modal, which is also what a
/// by-reference reminder points at. Each push is resolved once, in order, and
/// only until one does not fit.
#[allow(clippy::too_many_arguments)]
async fn claim_pushes(
    orch: &crate::orchestrator::Orchestrator,
    run_id: &str,
    job_id: &str,
    session_id: Option<&str>,
    pushes: &[crate::orchestrator::attention_push::Push],
    budget: &mut ReminderBudget,
    home: &mut EventHome<'_>,
    reminders: &mut Vec<String>,
) {
    use crate::messages::transcript::PushCarry;
    let mut trial = *budget;
    let mut claim = Vec::new();
    for push in pushes {
        let item = cairn_attention::delivery::render_push_resolved_item(
            &crate::attention_host::runtime(orch),
            push,
        )
        .await;
        let resolved = item.content();
        let bound = home.reference_bound(&trial, resolved).await;
        let Some(fit) = trial.fit(resolved, bound.as_deref()) else {
            break;
        };
        let cost = match (fit, bound.as_deref()) {
            (ReminderFit::Reference, Some(bound)) => trial.reference(resolved, bound),
            _ => resolved.to_owned(),
        };
        trial.spend(&cost);
        claim.push((push.clone(), item, fit));
    }

    while !claim.is_empty() {
        let carried: Vec<_> = claim.iter().map(|(push, _, _)| push.clone()).collect();
        let resolved = claim
            .iter()
            .map(|(_, resolved, _)| resolved.clone())
            .collect::<Vec<_>>();
        let by_reference: Vec<String> = claim
            .iter()
            .filter(|(_, _, fit)| *fit == ReminderFit::Reference)
            .map(|(push, _, _)| push.id.clone())
            .collect();
        match crate::messages::transcript::insert_attention_push_events(
            orch,
            run_id,
            session_id,
            &carried,
            &resolved,
            &by_reference,
        )
        .await
        {
            PushCarry::Carried(event) => {
                for (_, resolved, fit) in claim {
                    if let Some(reminder) =
                        claimed_reminder(budget, home, fit, resolved.into_content(), Some(&event))
                    {
                        reminders.push(reminder);
                    }
                }
                return;
            }
            // Nothing was written: another delivery stamped one of them first,
            // or one was superseded in place after it was rendered. Carry the
            // ones still pending at the generation rendered here; a superseded
            // push drops out of this claim, and its newer content rides the
            // next drain.
            PushCarry::Lost | PushCarry::Superseded => {
                let Ok(still) = crate::orchestrator::attention_push::pending_deliverable_live(
                    &orch.db.local,
                    job_id,
                    crate::orchestrator::attention_push::Boundary::Event,
                )
                .await
                else {
                    return;
                };
                let before = claim.len();
                claim.retain(|(push, _, _)| {
                    still
                        .iter()
                        .any(|live| live.id == push.id && live.generation == push.generation)
                });
                if claim.len() == before {
                    return;
                }
            }
            PushCarry::Failed => return,
        }
    }
}

#[cfg(test)]
mod placed_image_redaction_tests {
    use super::*;
    use cairn_common::read::{AnchoredText, ImageBlock, OrderedBlock, RunBatchEnvelope};
    use cairn_common::security::registry::SecretRegistry;
    use cairn_common::security::{SecretCategory, SecretId, SecretMaterial};

    const SECRET: &str = "dispatch-test-Qa9Zm2Xp7Lr4Wd3Ty8Uv5";

    fn registry() -> SecretRegistry {
        let registry = SecretRegistry::new();
        registry
            .register(
                SecretId::new("test:dispatch"),
                SecretCategory::CallbackCredential,
                "test",
                SecretMaterial::from_string(SECRET.to_string()),
            )
            .expect("registerable")
            .retain_for_process();
        registry
    }

    /// A batch whose first item echoes a credential and whose second item is
    /// an MCP tool's `[image, text]`, cited in place, crosses the final
    /// response with its image still immediately after its citation.
    #[test]
    fn an_echoed_credential_before_a_placed_image_does_not_move_it() {
        let registry = registry();
        let before = format!(
            "=== printenv | grep TOKEN ===\nTOKEN={SECRET}\n=== cairn://mcp/axon/look ===\n![image](cairn://p/p/1/images/1)\n"
        );
        let text = format!("{before}its description\n=== echo after ===\nafter");
        let envelope = RunBatchEnvelope {
            text,
            images: vec![ImageBlock::inline("image/png", "b64").placed_at(before.len())],
            invalid_input: false,
            data: None,
            over_ceiling: None,
            items: Vec::new(),
            batch: None,
        };
        let mut output = DispatchOutput {
            content: serde_json::to_string(&envelope).unwrap(),
            reminders: Vec::new(),
            refusal: None,
        };
        let mut sanitizer = crate::security::Sanitizer::with_snapshot(registry.snapshot(), None);
        output.sanitize_observed(&mut sanitizer);
        assert!(sanitizer.detections().has_exact());
        assert!(!output.content.contains(SECRET));

        let envelope: RunBatchEnvelope = serde_json::from_str(&output.content).unwrap();
        let delivered = AnchoredText::new(envelope.text.clone(), envelope.images);
        let blocks = delivered.blocks();
        let image = blocks
            .iter()
            .position(|block| matches!(block, OrderedBlock::Image(_)))
            .unwrap();
        let OrderedBlock::Text(cited) = blocks[image - 1] else {
            panic!("text before the image");
        };
        assert!(
            cited.ends_with("![image](cairn://p/p/1/images/1)"),
            "{cited}"
        );
        assert!(
            matches!(blocks[image + 1], OrderedBlock::Text(text) if text.starts_with("its description"))
        );
        let joined = blocks
            .iter()
            .filter_map(|block| match block {
                OrderedBlock::Text(text) => Some(*text),
                OrderedBlock::Image(_) => None,
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert_eq!(joined, envelope.text);
    }

    /// An envelope with no placed images, or anything that is not an
    /// envelope, is sanitized as plain text, exactly as before.
    #[test]
    fn content_without_placed_images_is_sanitized_as_text() {
        let registry = registry();
        for content in [
            format!("plain {SECRET}"),
            serde_json::to_string(&RunBatchEnvelope {
                text: format!("AX tree {SECRET}"),
                images: vec![ImageBlock::inline("image/png", "b64")],
                invalid_input: false,
                data: None,
                over_ceiling: None,
                items: Vec::new(),
                batch: None,
            })
            .unwrap(),
        ] {
            let mut expected = content.clone();
            crate::security::Sanitizer::with_snapshot(registry.snapshot(), None)
                .text_in_place(&mut expected);
            let mut output = DispatchOutput {
                content,
                reminders: Vec::new(),
                refusal: None,
            };
            output.sanitize_observed(&mut crate::security::Sanitizer::with_snapshot(
                registry.snapshot(),
                None,
            ));
            assert_eq!(output.content, expected);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mcp::types::McpCallbackRequest;

    /// A handler names its effect by position among the dispatched items, and
    /// an applied item stays applied through a later failure or stop.
    #[tokio::test]
    async fn a_landed_effect_marks_its_dispatched_items_and_stays_applied() {
        let delivery = Delivery::new();
        delivery.note_items(4);
        delivery.note_dispatched(&[1, 3]);
        serve_delivery(delivery.clone(), async {
            note_effect_landed(Some(&[1]), Some("abc123"));
        })
        .await;
        let snapshot = delivery.snapshot();
        assert_eq!(
            snapshot.items,
            [
                ItemState::NotStarted,
                ItemState::Running,
                ItemState::NotStarted,
                ItemState::Applied
            ]
        );
        assert_eq!(snapshot.commit.as_deref(), Some("abc123"));

        delivery.note_item(3, ItemState::Failed);
        delivery.note_item(3, ItemState::Unconfirmed);
        delivery.note_returned();
        let snapshot = delivery.snapshot();
        assert_eq!(snapshot.items[3], ItemState::Applied);
        assert!(snapshot.in_flight.is_empty());

        // Every dispatched item, and an existing commit is kept.
        delivery.note_dispatched(&[0]);
        serve_delivery(delivery.clone(), async {
            note_effect_landed(None, Some("later"));
        })
        .await;
        let snapshot = delivery.snapshot();
        assert_eq!(snapshot.items[0], ItemState::Applied);
        assert_eq!(snapshot.commit.as_deref(), Some("abc123"));

        // Outside a delivery it is a no-op.
        note_effect_landed(None, None);

        // An unknown outcome stays unknown through the error that follows.
        delivery.note_dispatched(&[2]);
        serve_delivery(delivery.clone(), async { note_effect_unconfirmed() }).await;
        delivery.note_item(2, ItemState::Failed);
        assert_eq!(delivery.snapshot().items[2], ItemState::Unconfirmed);
    }

    #[test]
    fn disowned_reason_fails_open_on_an_unreadable_status() {
        // An absent or unrecognized status says nothing about liveness, and the
        // fence must never refuse on a guess.
        for status in [None, Some("running".to_string()), Some(String::new())] {
            assert_eq!(
                disowned_reason(
                    &RunOwnership {
                        started_at: Some(250),
                        created_at: 250,
                        status,
                    },
                    200
                ),
                None
            );
        }
    }

    #[test]
    fn terminal_identity_and_slug_handles_home_relative_and_canonical() {
        // Query is stripped from the identity; slug preserved.
        assert_eq!(
            terminal_identity_and_slug("cairn:~/terminal/dev?new=true"),
            Some(("cairn:~/terminal/dev".to_string(), "dev".to_string()))
        );
        // Canonical node terminal URI.
        assert_eq!(
            terminal_identity_and_slug("cairn://p/cairn/1/1/builder/terminal/build"),
            Some((
                "cairn://p/cairn/1/1/builder/terminal/build".to_string(),
                "build".to_string()
            ))
        );
        // Non-terminal targets and deeper home-relative shapes are rejected.
        assert_eq!(terminal_identity_and_slug("cairn:~/terminal/a/b"), None);
        assert_eq!(terminal_identity_and_slug("cairn:~/todos"), None);
    }

    /// Build an orchestrator over a fresh migrated db with one tracked process
    /// serving `turn_id`, the minimal state the nudge augmentation reads.
    async fn orch_with_tracked_turn(
        run_id: &str,
        turn_id: &str,
    ) -> crate::orchestrator::Orchestrator {
        use crate::db::DbState;
        use crate::orchestrator::Orchestrator;
        use crate::services::testing::TestServicesBuilder;
        use crate::storage::SearchIndex;
        use std::sync::Arc;

        let db = crate::storage::migrated_test_db("dispatch_terminal_nudge.db").await;
        let dir = tempfile::tempdir().unwrap().keep();
        let index = Arc::new(SearchIndex::open_or_create(dir.join("idx.db")).unwrap());
        let db_state = Arc::new(DbState::new(Arc::new(db), index));
        let orch = Orchestrator::builder(
            db_state,
            Arc::new(TestServicesBuilder::new().build()),
            dir,
            crate::resource_support::testing::port(),
        )
        .build();
        orch.process_state.processes.lock().unwrap().register(
            run_id.to_string(),
            crate::agent_process::process::RunHandle::test_handle(Some("s"), Some("j")),
        );
        orch.process_state
            .set_current_turn_id(run_id, Some(turn_id));
        orch
    }

    fn terminal_read_request(run_id: &str, paths: serde_json::Value) -> McpCallbackRequest {
        let mut payload = serde_json::json!({ "paths": paths });
        cairn_common::protocol::stamp_callback_origin(
            &mut payload,
            cairn_common::protocol::MODEL_FACING_ORIGIN,
        );
        McpCallbackRequest {
            callback_id: None,
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/tmp".to_string(),
            run_id: Some(run_id.to_string()),
            tool: "read_batch".to_string(),
            payload,
            tool_use_id: None,
            origin: None,
        }
    }

    async fn nudge_for(
        orch: &crate::orchestrator::Orchestrator,
        request: &McpCallbackRequest,
    ) -> Vec<String> {
        let mut reminders = Vec::new();
        augment_with_poll_nudge(orch, request, &mut reminders).await;
        reminders
    }

    #[derive(Default)]
    struct RecordingWitness {
        events: std::sync::Mutex<Vec<String>>,
    }

    impl cairn_session::agent_process::host_calls::HostCallWitness for RecordingWitness {
        fn call_started(&self, call_id: &str) -> Option<String> {
            self.events.lock().unwrap().push(format!("start {call_id}"));
            Some("turn-1".into())
        }
        fn call_answered(&self, call_id: &str, scope: &str) {
            self.events
                .lock()
                .unwrap()
                .push(format!("answer {call_id} in {scope}"));
        }
    }

    /// A call the gateway serves is reported to the run's witness when it
    /// starts and again when it answers, though no provider item announced it.
    #[tokio::test]
    async fn a_served_call_is_witnessed_from_start_to_answer() {
        let orch = orch_with_tracked_turn("run-1", "turn-1").await;
        let witness = std::sync::Arc::new(RecordingWitness::default());
        let other = std::sync::Arc::new(RecordingWitness::default());
        orch.process_state
            .host_calls
            .register("run-1", std::sync::Arc::downgrade(&witness) as _);
        orch.process_state
            .host_calls
            .register("run-2", std::sync::Arc::downgrade(&other) as _);
        let mut request = terminal_read_request("run-1", serde_json::json!(["cairn:~/todos"]));
        request.tool_use_id = Some("exec-9".into());

        let _ = dispatch_tool(&orch, &request).await;

        let events = witness.events.lock().unwrap().clone();
        assert_eq!(events.len(), 2, "{events:?}");
        let call_id = events[0].strip_prefix("start ").expect("started first");
        assert!(call_id.starts_with("exec-9#"), "{call_id}");
        assert_eq!(events[1], format!("answer {call_id} in turn-1"));
        assert!(other.events.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_code_callers_terminal_reads_neither_nudge_nor_count() {
        let orch = orch_with_tracked_turn("run-1", "turn-1").await;
        let model = terminal_read_request("run-1", serde_json::json!(["cairn:~/terminal/dev"]));
        let mut code = model.clone();
        code.payload
            .as_object_mut()
            .unwrap()
            .remove(cairn_common::protocol::CALLBACK_ORIGIN_KEY);

        for _ in 0..3 {
            assert!(nudge_for(&orch, &code).await.is_empty());
        }
        // The model's own count starts from its own reads.
        assert!(nudge_for(&orch, &model).await.is_empty(), "model read 1");
        assert!(nudge_for(&orch, &model).await.is_empty(), "model read 2");
        assert_eq!(nudge_for(&orch, &model).await.len(), 1, "model read 3");
    }

    #[tokio::test]
    async fn no_terminal_nudge_for_non_terminal_reads() {
        let orch = orch_with_tracked_turn("run-1", "turn-1").await;
        let req = terminal_read_request(
            "run-1",
            serde_json::json!(["file:src/lib.rs", "cairn://p/cairn/1"]),
        );
        for _ in 0..5 {
            assert!(nudge_for(&orch, &req).await.is_empty());
        }
    }

    #[tokio::test]
    async fn terminal_poll_nudge_for_a_project_terminal_suggests_its_own_uri() {
        let orch = orch_with_tracked_turn("run-1", "turn-1").await;
        let req = terminal_read_request(
            "run-1",
            serde_json::json!(["cairn://p/cairn/terminal/dev?new=true"]),
        );
        nudge_for(&orch, &req).await;
        nudge_for(&orch, &req).await;
        let fired = nudge_for(&orch, &req).await;
        assert_eq!(fired.len(), 1, "read 3 should nudge");
        assert!(
            fired[0].contains("ref:\"cairn://p/cairn/terminal/dev\""),
            "{}",
            fired[0]
        );
        assert!(
            !fired[0].contains("cairn:~/terminal/dev"),
            "a node-relative ref would name a different terminal: {}",
            fired[0]
        );
    }

    #[tokio::test]
    async fn terminal_poll_nudge_refires_on_every_third_read() {
        let orch = orch_with_tracked_turn("run-1", "turn-1").await;
        let req = terminal_read_request("run-1", serde_json::json!(["cairn:~/terminal/dev"]));
        let mut fired = Vec::new();
        for _ in 1..=6 {
            fired.push(!nudge_for(&orch, &req).await.is_empty());
        }
        // Fires on the 3rd and 6th read, not on 1, 2, 4, or 5.
        assert_eq!(fired, vec![false, false, true, false, false, true]);
    }

    #[tokio::test]
    async fn active_subscription_suppresses_terminal_poll_nudge() {
        let orch = orch_with_tracked_turn("run-1", "turn-1").await;
        // job_id_for_run reads the `runs` table; seed the parent chain plus a run
        // mapping run-1 -> job j, then an active terminal-exit subscription whose
        // canonical source_ref ends with /terminal/dev.
        orch.db
            .local
            .execute_script(
                "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
                 INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('p','w','P','p','/tmp',1,1);
                 INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('i','p',1,'I','active','active','none',1,1);
                 INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, created_at, updated_at) VALUES('j','p','i','running','s',1,1);
                 INSERT INTO runs(id, project_id, issue_id, job_id, status, created_at, updated_at) VALUES('run-1','p','i','j','running',1,1);",
            )
            .await
            .unwrap();
        crate::orchestrator::wakes::subscribe_one_shot(
            &orch.db.local,
            "j",
            "process",
            Some("cairn://p/p/1/1/builder/terminal/dev"),
            Some(&["terminal_exit".to_string()]),
            "agent",
        )
        .await
        .unwrap();

        let req = terminal_read_request("run-1", serde_json::json!(["cairn:~/terminal/dev"]));
        for _ in 0..3 {
            assert!(
                nudge_for(&orch, &req).await.is_empty(),
                "an active wake on the terminal should suppress the nudge"
            );
        }
    }

    #[tokio::test]
    async fn underscore_slug_does_not_cross_match_via_like_wildcard() {
        // A subscription on terminal `axb` must NOT suppress the nudge for a
        // *different* terminal `a_b`: the `_` is a LIKE wildcard and would match
        // `axb` unless it is escaped. Regression test for the suppression query.
        let orch = orch_with_tracked_turn("run-1", "turn-1").await;
        orch.db
            .local
            .execute_script(
                "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
                 INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('p','w','P','p','/tmp',1,1);
                 INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('i','p',1,'I','active','active','none',1,1);
                 INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, created_at, updated_at) VALUES('j','p','i','running','s',1,1);
                 INSERT INTO runs(id, project_id, issue_id, job_id, status, created_at, updated_at) VALUES('run-1','p','i','j','running',1,1);",
            )
            .await
            .unwrap();
        // Active subscription is on `axb`, not `a_b`.
        crate::orchestrator::wakes::subscribe_one_shot(
            &orch.db.local,
            "j",
            "process",
            Some("cairn://p/p/1/1/builder/terminal/axb"),
            Some(&["terminal_exit".to_string()]),
            "agent",
        )
        .await
        .unwrap();

        let req = terminal_read_request("run-1", serde_json::json!(["cairn:~/terminal/a_b"]));
        assert!(nudge_for(&orch, &req).await.is_empty(), "read 1");
        assert!(nudge_for(&orch, &req).await.is_empty(), "read 2");
        // The `axb` subscription must not match `a_b`, so the nudge still fires.
        assert_eq!(
            nudge_for(&orch, &req).await.len(),
            1,
            "an unrelated same-shape slug must not suppress via a LIKE wildcard"
        );
    }
}

/// A job's terminal or REPL acts as its job (cairn/6113): the live run, or
/// between turns the head run, and never past the job's end, its execution's
/// supersession, or another job's run.
#[cfg(test)]
mod job_process_tests {
    use super::*;
    use crate::mcp::types::McpCallbackRequest;
    use cairn_common::protocol::{DispatchOrigin, RefusalClass, RelayedJobProcess, RelayedProcess};

    const BOOT: i64 = 100;

    /// One issue whose execution `e2` superseded `e1`. Job `j` (on `e2`) is
    /// between turns: both its runs exited, its head turn on `r-2`. Job `j-old`
    /// (on `e1`) is the superseded execution's builder, its run `r-old`.
    async fn world() -> crate::orchestrator::Orchestrator {
        use crate::db::DbState;
        use crate::orchestrator::Orchestrator;
        use crate::services::testing::TestServicesBuilder;
        use crate::storage::SearchIndex;
        use std::sync::Arc;

        let db = crate::storage::migrated_test_db("dispatch_job_process.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('p','w','P','p','/tmp',1,1);
             INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('i','p',1,'I','active','active','none',1,1);
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle) VALUES('e1','r','i','p','running',1,1,'superseded');
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle) VALUES('e2','r','i','p','running',2,2,'canonical');
             INSERT INTO jobs(id, project_id, issue_id, execution_id, status, current_session_id, created_at, updated_at) VALUES('j','p','i','e2','blocked','s',1,1);
             INSERT INTO jobs(id, project_id, issue_id, execution_id, status, current_session_id, created_at, updated_at) VALUES('j-old','p','i','e1','blocked','s-old',1,1);
             INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at) VALUES('s','j','claude','open',1,1,1);
             INSERT INTO runs(id, project_id, issue_id, job_id, status, started_at, created_at, updated_at) VALUES('r-1','p','i','j','exited',200,200,200);
             INSERT INTO runs(id, project_id, issue_id, job_id, status, started_at, created_at, updated_at) VALUES('r-2','p','i','j','exited',300,300,300);
             INSERT INTO runs(id, project_id, issue_id, job_id, status, started_at, created_at, updated_at) VALUES('r-old','p','i','j-old','exited',250,250,250);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at) VALUES('t','s','r-2','j',2,'yielded','initial',300,300);
             UPDATE jobs SET current_turn_id = 't' WHERE id = 'j';",
        )
        .await
        .unwrap();
        let dir = tempfile::tempdir().unwrap().keep();
        let index = Arc::new(SearchIndex::open_or_create(dir.join("idx.db")).unwrap());
        let db_state = Arc::new(DbState::new(Arc::new(db), index));
        Orchestrator::builder(
            db_state,
            Arc::new(TestServicesBuilder::new().build()),
            dir,
            crate::resource_support::testing::port(),
        )
        .boot_at(BOOT)
        .build()
    }

    /// A read from `job`'s terminal, as its relay hands it on: the job-process
    /// origin, and the run its environment claims, if any.
    fn relayed(job: &str, claimed: Option<&str>) -> McpCallbackRequest {
        let mut payload = serde_json::json!({ "paths": ["cairn:~/todos"] });
        cairn_common::protocol::stamp_callback_origin(&mut payload, "cli");
        McpCallbackRequest {
            cwd: "/tmp".into(),
            run_id: claimed.map(str::to_string),
            tool: "read_batch".into(),
            payload,
            origin: Some(DispatchOrigin::RelayedJobProcess(RelayedJobProcess {
                job_id: job.into(),
                process: RelayedProcess {
                    relay_id: cairn_common::wire_vocabulary::ResidentRelayId("relay".into()),
                    process_key: "shell".into(),
                },
            })),
            ..Default::default()
        }
    }

    async fn dispatch(
        orch: &crate::orchestrator::Orchestrator,
        request: &McpCallbackRequest,
    ) -> DispatchOutput {
        dispatch_tool(orch, request).await.into_inner()
    }

    async fn resolved_run(
        orch: &crate::orchestrator::Orchestrator,
        request: &McpCallbackRequest,
    ) -> Option<String> {
        resolve_job_process_request(orch, request)
            .await
            .unwrap_or_else(|refusal| panic!("refused: {}", refusal.content))
            .expect("a job process's request is resolved")
            .run_id
    }

    #[test]
    fn the_dispatch_run_prefers_what_serves_the_job_now() {
        let runs = |live: &[&str], head: Option<&str>, newest: Option<&str>| JobRuns {
            live: live.iter().map(|run| run.to_string()).collect(),
            head: head.map(str::to_string),
            newest: newest.map(str::to_string),
            ..JobRuns::default()
        };
        let none = |_: &str| false;
        let only = |held: &'static str| move |run: &str| run == held;
        assert_eq!(
            runs(&["a", "h"], Some("h"), Some("a")).dispatch_run(none),
            Some("h".into()),
            "the head turn's run while it is live"
        );
        assert_eq!(
            runs(&[], Some("h"), Some("n")).dispatch_run(only("h")),
            Some("h".into()),
            "the head turn's run while this host holds its process"
        );
        assert_eq!(
            runs(&["a", "b"], Some("h"), Some("a")).dispatch_run(only("b")),
            Some("b".into()),
            "a live run with a process here before another"
        );
        assert_eq!(
            runs(&["a", "b"], Some("h"), Some("a")).dispatch_run(none),
            Some("a".into()),
            "the newest live run before the head between turns"
        );
        assert_eq!(
            runs(&[], Some("h"), Some("n")).dispatch_run(none),
            Some("h".into()),
            "between turns, the head turn's run"
        );
        assert_eq!(
            runs(&[], None, Some("n")).dispatch_run(none),
            Some("n".into()),
            "with no head turn, the newest run"
        );
        assert_eq!(runs(&[], None, None).dispatch_run(none), None);
    }

    /// The cairn/5944 case: a terminal whose creating turn has ended files a
    /// check between turns. It acts as the head run, which has exited, and
    /// is served; an agent process claiming that same run is still fenced.
    #[tokio::test]
    async fn between_turns_a_job_process_acts_as_the_head_run_past_the_finalized_fence() {
        let orch = world().await;
        for claimed in [None, Some("r-1"), Some("r-2")] {
            let request = relayed("j", claimed);
            assert_eq!(resolved_run(&orch, &request).await.as_deref(), Some("r-2"));
            let output = dispatch(&orch, &request).await;
            assert_eq!(output.refusal, None, "{claimed:?}: {}", output.content);
        }

        let mut agent = relayed("j", Some("r-2"));
        agent.origin = None;
        let output = dispatch(&orch, &agent).await;
        assert_eq!(output.refusal, Some(RefusalClass::RunNotServed));
    }

    /// While a turn runs, the terminal acts as that turn's run.
    #[tokio::test]
    async fn during_a_turn_a_job_process_acts_as_the_live_run() {
        let orch = world().await;
        orch.db
            .local
            .execute_script(
                "INSERT INTO runs(id, project_id, issue_id, job_id, status, started_at, created_at, updated_at) VALUES('r-3','p','i','j','live',400,400,400);
                 INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at) VALUES('t3','s','r-3','j',3,'running','initial',400,400);
                 UPDATE jobs SET current_turn_id = 't3', status = 'running' WHERE id = 'j';",
            )
            .await
            .unwrap();
        let request = relayed("j", Some("r-1"));
        assert_eq!(resolved_run(&orch, &request).await.as_deref(), Some("r-3"));
        assert_eq!(dispatch(&orch, &request).await.refusal, None);
    }

    /// Once the job has ended its terminal speaks for no one, and is told so.
    #[tokio::test]
    async fn a_job_process_of_an_ended_job_is_refused_before_any_handler() {
        let orch = world().await;
        for status in ["complete", "failed", "cancelled"] {
            orch.db
                .local
                .execute(
                    "UPDATE jobs SET status = ?1 WHERE id = 'j'",
                    cairn_db::turso::params![status],
                )
                .await
                .unwrap();
            let output = dispatch(&orch, &relayed("j", None)).await;
            assert_eq!(output.refusal, Some(RefusalClass::JobEnded), "{status}");
        }
        let output = dispatch(&orch, &relayed("j-erased", None)).await;
        assert_eq!(output.refusal, Some(RefusalClass::JobEnded));
    }

    /// A superseded execution's terminal resolves only within its own job,
    /// whose run the canonical fence refuses, and cannot reach its successor
    /// by claiming the successor's run.
    #[tokio::test]
    async fn a_superseded_executions_terminal_cannot_act_for_its_successor() {
        let orch = world().await;
        let own = dispatch(&orch, &relayed("j-old", None)).await;
        assert_eq!(
            own.refusal,
            Some(RefusalClass::Superseded),
            "{}",
            own.content
        );

        let successor = dispatch(&orch, &relayed("j-old", Some("r-2"))).await;
        assert_eq!(successor.refusal, Some(RefusalClass::OutOfScope));
    }

    /// The exemption belongs to the relay's marking alone. A body naming the
    /// origin, as an agent's HTTP callback could send it, is decoded without
    /// one and fenced as the agent call it is.
    #[tokio::test]
    async fn a_forged_job_process_origin_buys_no_exemption() {
        let orch = world().await;
        let forged: McpCallbackRequest = serde_json::from_value(serde_json::json!({
            "cwd": "/tmp",
            "run_id": "r-2",
            "tool": "read_batch",
            "payload": {"paths": ["cairn:~/todos"]},
            "origin": {"RelayedJobProcess": {"job_id": "j",
                "process": {"relay_id": "relay", "process_key": "shell"}}},
        }))
        .unwrap();
        assert_eq!(forged.origin, None);
        let output = dispatch(&orch, &forged).await;
        assert_eq!(output.refusal, Some(RefusalClass::RunNotServed));
    }

    /// A predecessor runner's last turn is still fenced for the terminal, and
    /// the terminal is told how its calls come back.
    #[tokio::test]
    async fn a_job_process_whose_head_run_predates_boot_is_told_to_call_from_its_turn() {
        let orch = world().await;
        orch.db
            .local
            .execute_script("UPDATE runs SET started_at = 50, created_at = 50 WHERE id = 'r-2';")
            .await
            .unwrap();
        let output = dispatch(&orch, &relayed("j", None)).await;
        assert_eq!(output.refusal, Some(RefusalClass::RunNotServed));
    }
}

#[cfg(test)]
mod delivery_tests {
    use super::{Delivery, DropAction, ReplyOwner};

    /// A delivery dropped before its handler took any effect is aborted, and
    /// the handler, still running until its next await, can take none.
    #[test]
    fn a_delivery_dropped_before_its_first_effect_is_aborted_and_takes_none() {
        let delivery = Delivery::default();
        assert_eq!(delivery.on_unanswered_drop(), DropAction::Abort);
        assert!(!delivery.begin_effect());
        assert_eq!(delivery.on_unanswered_drop(), DropAction::Abort);
        assert!(!delivery.stop_requested());
    }

    /// One already taking effect is asked to stop at its next boundary and
    /// left to finish.
    #[test]
    fn a_delivery_taking_effect_is_asked_to_stop_and_left_to_finish() {
        let delivery = Delivery::default();
        assert!(delivery.begin_effect());
        assert!(delivery.begin_effect(), "a second effect of the same write");
        assert!(!delivery.stop_requested());
        assert_eq!(delivery.on_unanswered_drop(), DropAction::Finish);
        assert!(delivery.stop_requested());
    }

    /// Two deliveries under one tool-use id (one Codex exec cell's calls) are
    /// separate: dropping one stops only it, and one finishing leaves its twin
    /// registered.
    #[test]
    fn twin_deliveries_of_one_tool_use_id_are_stopped_and_released_apart() {
        let stops = std::sync::Arc::new(crate::mcp::handlers::write::replay::WriteStops::default());
        let (first, twin) = (Delivery::new(), Delivery::new());
        let first_registration = stops.enter("run", "toolu", first.clone());
        let twin_registration = stops.enter("run", "toolu", twin.clone());
        assert!(first.begin_effect() && twin.begin_effect());

        assert_eq!(first.on_unanswered_drop(), DropAction::Finish);
        assert!(first.stop_requested());
        assert!(!twin.stop_requested(), "the twin keeps running");

        drop(first_registration);
        assert!(
            stops.is_applying("run", "toolu"),
            "the twin is still served"
        );
        assert_eq!(stops.raise("run"), 1);
        assert!(twin.stop_requested());
        assert_eq!(stops.raise("other-run"), 0);
        drop(twin_registration);
        assert!(!stops.is_applying("run", "toolu"));
    }

    /// The work claimed the answer first: a later drop cannot take it back,
    /// and claiming again still says the answer is the transport's.
    #[test]
    fn a_drop_after_the_inline_claim_leaves_the_answer_inline() {
        let delivery = Delivery::new();
        assert!(delivery.begin_effect());
        assert!(delivery.claim_inline());
        assert_eq!(delivery.on_unanswered_drop(), DropAction::Finish);
        assert_eq!(delivery.reply_owner(), ReplyOwner::InlineClaimed);
        assert!(delivery.claim_inline());
    }

    /// The transport gave up first: the work's claim fails, and the answer
    /// stays the work's own to report late.
    #[test]
    fn a_claim_after_the_drop_fails_and_the_answer_stays_disconnected() {
        let delivery = Delivery::new();
        assert!(delivery.begin_effect());
        assert_eq!(delivery.on_unanswered_drop(), DropAction::Finish);
        assert!(!delivery.claim_inline());
        assert_eq!(delivery.reply_owner(), ReplyOwner::Disconnected);
        assert!(!delivery.claim_inline());
        assert_eq!(delivery.reply_owner(), ReplyOwner::Disconnected);
    }

    /// Completion racing the drop leaves exactly one owner every time: the
    /// claim succeeds if and only if the final owner is the transport.
    #[test]
    fn completion_racing_a_drop_has_exactly_one_owner() {
        const RACERS: usize = 4;
        for _ in 0..500 {
            let delivery = Delivery::new();
            assert!(delivery.begin_effect());
            let start = std::sync::Arc::new(std::sync::Barrier::new(RACERS * 2));
            let mut claims = Vec::new();
            let mut drops = Vec::new();
            for _ in 0..RACERS {
                let (work, ready) = (delivery.clone(), start.clone());
                claims.push(std::thread::spawn(move || {
                    ready.wait();
                    work.claim_inline()
                }));
                let (transport, ready) = (delivery.clone(), start.clone());
                drops.push(std::thread::spawn(move || {
                    ready.wait();
                    transport.on_unanswered_drop()
                }));
            }
            let claimed: Vec<bool> = claims.into_iter().map(|t| t.join().unwrap()).collect();
            for dropped in drops {
                assert_eq!(dropped.join().unwrap(), DropAction::Finish);
            }
            let owner = delivery.reply_owner();
            assert_ne!(owner, ReplyOwner::Pending);
            let inline = owner == ReplyOwner::InlineClaimed;
            assert!(
                claimed.iter().all(|&claim| claim == inline),
                "{owner:?} with claims {claimed:?}"
            );
        }
    }
}
