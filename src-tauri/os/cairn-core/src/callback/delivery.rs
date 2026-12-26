#[derive(Debug, Default)]
pub struct Delivery {
    phase: std::sync::atomic::AtomicU8,
    stop: std::sync::atomic::AtomicBool,
    reply: std::sync::atomic::AtomicU8,
    started: std::sync::OnceLock<std::time::Instant>,
    deadline: std::sync::OnceLock<std::time::Instant>,
    snapshot: std::sync::Mutex<WriteSnapshot>,
    inline_child: bool,
}

const DELIVERY_PREPARING: u8 = 0;
const DELIVERY_EFFECTFUL: u8 = 1;
const DELIVERY_ABANDONED: u8 = 2;

const REPLY_PENDING: u8 = 0;
const REPLY_INLINE: u8 = 1;
const REPLY_DISCONNECTED: u8 = 2;
const REPLY_TIMED_OUT: u8 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplyOwner {
    Pending,
    InlineClaimed,
    Disconnected,
    TimedOut,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemState {
    NotStarted,
    Running,
    Applied,
    NotApplied,
    Unconfirmed,
    Failed,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WriteSnapshot {
    pub items: Vec<ItemState>,
    pub details: Vec<Option<String>>,
    pub commit: Option<String>,
    pub recorded_key: Option<String>,
    pub call_number: Option<i64>,
    pub in_flight: Vec<usize>,
    pub retransmission: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropAction {
    Abort,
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

    pub fn inline_child(deadline: std::time::Instant) -> std::sync::Arc<Self> {
        let delivery = Self {
            inline_child: true,
            ..Self::default()
        };
        let _ = delivery.started.set(std::time::Instant::now());
        let _ = delivery.deadline.set(deadline);
        std::sync::Arc::new(delivery)
    }

    pub fn is_inline_child(&self) -> bool {
        self.inline_child
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn started_ago(ago: std::time::Duration) -> std::sync::Arc<Self> {
        let delivery = Self::default();
        let started = std::time::Instant::now()
            .checked_sub(ago)
            .expect("the monotonic clock reaches that far back");
        let _ = delivery.started.set(started);
        std::sync::Arc::new(delivery)
    }

    pub fn elapsed(&self) -> Option<std::time::Duration> {
        self.started.get().map(std::time::Instant::elapsed)
    }

    pub fn started_at(&self) -> Option<std::time::Instant> {
        self.started.get().copied()
    }

    pub fn note_deadline(&self, at: std::time::Instant) {
        let _ = self.deadline.set(at);
    }

    pub fn reply_owner(&self) -> ReplyOwner {
        match self.reply.load(std::sync::atomic::Ordering::Acquire) {
            REPLY_INLINE => ReplyOwner::InlineClaimed,
            REPLY_DISCONNECTED => ReplyOwner::Disconnected,
            REPLY_TIMED_OUT => ReplyOwner::TimedOut,
            _ => ReplyOwner::Pending,
        }
    }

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

    pub fn snapshot(&self) -> WriteSnapshot {
        self.snapshot_lock().clone()
    }

    fn snapshot_lock(&self) -> std::sync::MutexGuard<'_, WriteSnapshot> {
        self.snapshot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub fn note_items(&self, count: usize) {
        let mut snapshot = self.snapshot_lock();
        if snapshot.items.len() != count {
            snapshot.items = vec![ItemState::NotStarted; count];
            snapshot.details = vec![None; count];
        }
    }

    pub fn note_detail(&self, index: usize, detail: &str) {
        if let Some(slot) = self.snapshot_lock().details.get_mut(index) {
            if slot.is_none() {
                *slot = Some(short_detail(detail));
            }
        }
    }

    // WHY: Admission and the deadline snapshot share a lock so an item reported as not started cannot begin afterward.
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

    pub fn note_item(&self, index: usize, state: ItemState) {
        if let Some(item) = self.snapshot_lock().items.get_mut(index) {
            match (*item, state) {
                (ItemState::Applied, _) | (ItemState::Unconfirmed, ItemState::Failed) => {}
                _ => *item = state,
            }
        }
    }

    pub(crate) fn note_remaining(&self, from: ItemState, to: ItemState) {
        for item in self.snapshot_lock().items.iter_mut() {
            if *item == from {
                *item = to;
            }
        }
    }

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

    pub fn note_returned(&self) {
        self.snapshot_lock().in_flight.clear();
    }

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

    pub fn note_commit(&self, commit: &str) {
        self.snapshot_lock().commit = Some(commit.to_string());
    }

    pub fn note_recorded(&self, key: &str) {
        self.snapshot_lock().recorded_key = Some(key.to_string());
    }

    pub fn note_call(&self, number: i64) {
        self.snapshot_lock().call_number = Some(number);
    }

    pub fn note_retransmission(&self, key: &str) {
        let mut snapshot = self.snapshot_lock();
        snapshot.recorded_key = Some(key.to_string());
        snapshot.retransmission = true;
    }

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

    // WHY: Answer without the database or store lock; the work being timed out may hold either.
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

pub fn serve_delivery<F: std::future::Future>(
    delivery: std::sync::Arc<Delivery>,
    future: F,
) -> impl std::future::Future<Output = F::Output> {
    DELIVERY.scope(delivery, future)
}

pub fn current_delivery() -> Option<std::sync::Arc<Delivery>> {
    DELIVERY.try_with(std::sync::Arc::clone).ok()
}

pub fn note_effect_landed(positions: Option<&[usize]>, commit: Option<&str>) {
    if let Some(delivery) = current_delivery() {
        delivery.note_landed(positions, commit);
    }
}

pub fn note_effect_unconfirmed() {
    if let Some(delivery) = current_delivery() {
        delivery.note_unconfirmed();
    }
}

pub(crate) fn note_effect_detail(position: usize, detail: &str) {
    if let Some(delivery) = current_delivery() {
        let index = delivery.snapshot_lock().in_flight.get(position).copied();
        if let Some(index) = index {
            delivery.note_detail(index, detail);
        }
    }
}

pub fn begin_delivery_effect() -> bool {
    current_delivery().is_none_or(|delivery| delivery.begin_effect())
}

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

pub const INLINE_CHILD_RESERVE: std::time::Duration = std::time::Duration::from_secs(1);

pub fn serving_inline_child() -> bool {
    current_delivery().is_some_and(|delivery| delivery.inline_child)
}

pub fn answered_elsewhere() -> bool {
    current_delivery().is_some_and(|delivery| {
        !matches!(
            delivery.reply_owner(),
            ReplyOwner::Pending | ReplyOwner::InlineClaimed
        )
    })
}

pub fn admit_effect(indices: &[usize]) -> bool {
    current_delivery().is_none_or(|delivery| delivery.admit(indices))
}

#[cfg(test)]
mod tests {
    use super::*;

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

        delivery.note_dispatched(&[0]);
        serve_delivery(delivery.clone(), async {
            note_effect_landed(None, Some("later"));
        })
        .await;
        let snapshot = delivery.snapshot();
        assert_eq!(snapshot.items[0], ItemState::Applied);
        assert_eq!(snapshot.commit.as_deref(), Some("abc123"));

        note_effect_landed(None, None);

        delivery.note_dispatched(&[2]);
        serve_delivery(delivery.clone(), async { note_effect_unconfirmed() }).await;
        delivery.note_item(2, ItemState::Failed);
        assert_eq!(delivery.snapshot().items[2], ItemState::Unconfirmed);
    }
}

#[cfg(test)]
mod delivery_tests {
    use super::{Delivery, DropAction, ReplyOwner};

    #[test]
    fn a_delivery_dropped_before_its_first_effect_is_aborted_and_takes_none() {
        let delivery = Delivery::default();
        assert_eq!(delivery.on_unanswered_drop(), DropAction::Abort);
        assert!(!delivery.begin_effect());
        assert_eq!(delivery.on_unanswered_drop(), DropAction::Abort);
        assert!(!delivery.stop_requested());
    }

    #[test]
    fn a_delivery_taking_effect_is_asked_to_stop_and_left_to_finish() {
        let delivery = Delivery::default();
        assert!(delivery.begin_effect());
        assert!(delivery.begin_effect(), "a second effect of the same write");
        assert!(!delivery.stop_requested());
        assert_eq!(delivery.on_unanswered_drop(), DropAction::Finish);
        assert!(delivery.stop_requested());
    }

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

    #[test]
    fn a_drop_after_the_inline_claim_leaves_the_answer_inline() {
        let delivery = Delivery::new();
        assert!(delivery.begin_effect());
        assert!(delivery.claim_inline());
        assert_eq!(delivery.on_unanswered_drop(), DropAction::Finish);
        assert_eq!(delivery.reply_owner(), ReplyOwner::InlineClaimed);
        assert!(delivery.claim_inline());
    }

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
