//! Callback delivery ownership and the task-local ledger of durable effects.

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
    /// transport has raced the handler against that deadline.
    deadline: std::sync::OnceLock<std::time::Instant>,
    /// Copied under the lock and never held across an await, a database
    /// call or formatting.
    snapshot: std::sync::Mutex<WriteSnapshot>,
    /// The host serves this delivery as a call made from inside another
    /// call's JavaScript cell ([`Delivery::inline_child`]). Only the host sets
    /// it, when it builds the child's delivery; no payload reaches it.
    inline_child: bool,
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
    /// the snapshot at its deadline, and the work owns its late outcome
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
/// | PR merge | dispatch | the landing postcondition in `cairn-pr`'s merge action (origin accepted, or the target bookmark holds the source tip), before allocations, catch-up and resolution settlement; an unknown publication (`default_landing`, `human_approval`) is `Unconfirmed`, never `Failed` |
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

    /// The delivery of one call a JavaScript cell makes, answered to that cell
    /// by `deadline`. The cell is the only party waiting on it: no provider
    /// turn resumes with its result, so a wait beneath it is held inline up to
    /// `deadline` and then withdrawn, never parked durably
    /// ([`serving_inline_child`]).
    pub fn inline_child(deadline: std::time::Instant) -> std::sync::Arc<Self> {
        let delivery = Self {
            inline_child: true,
            ..Self::default()
        };
        let _ = delivery.started.set(std::time::Instant::now());
        let _ = delivery.deadline.set(deadline);
        std::sync::Arc::new(delivery)
    }

    /// Whether this is a JavaScript cell's child call ([`Delivery::inline_child`]).
    pub fn is_inline_child(&self) -> bool {
        self.inline_child
    }

    /// A delivery its transport started `ago`, so a test can reach a long
    /// answer bound without waiting it out.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn started_ago(ago: std::time::Duration) -> std::sync::Arc<Self> {
        let delivery = Self::default();
        let started = std::time::Instant::now()
            .checked_sub(ago)
            .expect("the monotonic clock reaches that far back");
        let _ = delivery.started.set(started);
        std::sync::Arc::new(delivery)
    }

    /// How long this delivery has been served, if its transport started it.
    pub fn elapsed(&self) -> Option<std::time::Duration> {
        self.started.get().map(std::time::Instant::elapsed)
    }

    /// When its transport started this delivery: the instant its answer
    /// bound counts from.
    pub fn started_at(&self) -> Option<std::time::Instant> {
        self.started.get().copied()
    }

    /// The transport will answer this delivery itself at `at`.
    pub fn note_deadline(&self, at: std::time::Instant) {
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
    pub fn note_items(&self, count: usize) {
        let mut snapshot = self.snapshot_lock();
        if snapshot.items.len() != count {
            snapshot.items = vec![ItemState::NotStarted; count];
            snapshot.details = vec![None; count];
        }
    }

    /// What item `index`'s effect was, in one short line. The first line
    /// noted is kept.
    pub fn note_detail(&self, index: usize, detail: &str) {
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
    pub fn admit(&self, indices: &[usize]) -> bool {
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
    pub fn note_item(&self, index: usize, state: ItemState) {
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
    pub fn note_dispatched(&self, indices: &[usize]) {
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
    pub fn note_returned(&self) {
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
    pub fn note_commit(&self, commit: &str) {
        self.snapshot_lock().commit = Some(commit.to_string());
    }

    /// The ledger row under `key` is known durable.
    pub fn note_recorded(&self, key: &str) {
        self.snapshot_lock().recorded_key = Some(key.to_string());
    }

    /// This delivery collided with the durable row an earlier delivery of
    /// the same call holds under `key`.
    pub fn note_retransmission(&self, key: &str) {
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
    pub fn begin_effect(&self) -> bool {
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

pub fn short_detail(detail: &str) -> String {
    let line = detail.lines().next().unwrap_or_default().trim();
    if line.chars().count() <= DETAIL_CHARS {
        return line.to_string();
    }
    let mut cut: String = line.chars().take(DETAIL_CHARS).collect();
    cut.push('…');
    cut
}

/// Serve `future` as `delivery`, so the handler beneath it marks its effects
/// on the delivery its transport holds.
pub fn serve_delivery<F: std::future::Future>(
    delivery: std::sync::Arc<Delivery>,
    future: F,
) -> impl std::future::Future<Output = F::Output> {
    DELIVERY.scope(delivery, future)
}

/// The delivery the current task serves, if a transport scoped one.
pub fn current_delivery() -> Option<std::sync::Arc<Delivery>> {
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
pub fn note_effect_landed(positions: Option<&[usize]>, commit: Option<&str>) {
    if let Some(delivery) = current_delivery() {
        delivery.note_landed(positions, commit);
    }
}

/// A handler cannot tell whether its effect landed (a publication with no
/// known outcome): mark the dispatched items `Unconfirmed`, so the error it
/// goes on to return reads as unknown rather than failed. A no-op outside a
/// write delivery.
pub fn note_effect_unconfirmed() {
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

/// [`Delivery::begin_effect`] on the current delivery. With none scoped there
/// is no transport that could abandon the call, so the effect may proceed.
pub fn begin_delivery_effect() -> bool {
    current_delivery().is_none_or(|delivery| delivery.begin_effect())
}

/// How long an inline wait on the operator (a permission or fence prompt) may
/// hold before it parks durably: `budget`, but never so long that the host's
/// own deadline for the current delivery could answer first. The wait keeps
/// `ANSWER_RESERVE` before that deadline to park and reply, so a prompt is
/// never left open behind a deadline answer that called the write unapplied.
/// With no raced delivery, `budget` unchanged. A JavaScript cell's child call
/// neither parks nor replies over a transport: it waits for all of its room
/// instead of `budget`, keeping only [`INLINE_CHILD_RESERVE`] to withdraw.
pub fn inline_wait_budget(budget: std::time::Duration) -> std::time::Duration {
    let Some(delivery) = current_delivery() else {
        return budget;
    };
    let Some(deadline) = delivery.deadline.get().copied() else {
        return budget;
    };
    let room = deadline.saturating_duration_since(std::time::Instant::now());
    if delivery.inline_child {
        room.saturating_sub(INLINE_CHILD_RESERVE)
    } else {
        budget.min(room.saturating_sub(cairn_common::callback_contract::ANSWER_RESERVE))
    }
}

/// What a JavaScript cell's child call keeps before its deadline to withdraw
/// an unanswered prompt (one row update) and report, so the withdrawal lands
/// before the cell stops waiting.
pub const INLINE_CHILD_RESERVE: std::time::Duration = std::time::Duration::from_secs(1);

/// Whether the current task serves a JavaScript cell's child call
/// ([`Delivery::inline_child`]). Such a call has no provider tool use of its
/// own and no turn to resume into: a durable wait beneath it must refuse or
/// withdraw rather than park.
pub fn serving_inline_child() -> bool {
    current_delivery().is_some_and(|delivery| delivery.inline_child)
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
pub fn admit_effect(indices: &[usize]) -> bool {
    current_delivery().is_none_or(|delivery| delivery.admit(indices))
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let stops = std::sync::Arc::new(crate::callback::write_replay::WriteStops::default());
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
