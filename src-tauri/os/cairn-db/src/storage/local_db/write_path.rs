use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::checkpoint::report::DrainBudget;
use super::checkpoint::CHECKPOINT_WEDGE_BACKSTOP;
use super::gate::LiveConnection;
use super::holder::HolderKind;
use super::{Caller, LocalDb};

impl LocalDb {
    pub fn overdue_write_waiters(
        &self,
        threshold: Duration,
        rewarn: Duration,
    ) -> Vec<OverdueWriteWaiter> {
        let now = Instant::now();
        let mut state = self.gate.lock();
        let mut overdue = Vec::new();
        for waiter in state.waiting.values_mut() {
            let age = now.saturating_duration_since(waiter.since);
            if age < threshold
                || waiter
                    .last_warned
                    .is_some_and(|at| now.saturating_duration_since(at) < rewarn)
            {
                continue;
            }
            waiter.last_warned = Some(now);
            overdue.push(OverdueWriteWaiter {
                caller: waiter.caller,
                age,
            });
        }
        overdue
    }

    pub fn pooled_writes_waiting(&self) -> usize {
        self.gate.lock().waiting.len()
    }

    pub fn write_path(&self) -> WritePathSnapshot {
        self.write_path_at(Instant::now())
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn write_path_at_for_test(&self, now: Instant) -> WritePathSnapshot {
        self.write_path_at(now)
    }

    fn write_path_at(&self, now: Instant) -> WritePathSnapshot {
        let (
            oldest_pooled_write,
            pooled_writes_held,
            pooled_writes_waiting,
            oldest_waiter_age,
            pooled_write_ages_ms,
            folds_blocked_since_oldest,
        ) = {
            let state = self.gate.lock();
            let mut held = 0;
            let mut oldest: Option<&LiveConnection> = None;
            let mut ages_ms = Vec::new();
            for live in state
                .live
                .values()
                .filter(|live| live.kind == HolderKind::PooledWrite)
            {
                held += 1;
                ages_ms.push(now.saturating_duration_since(live.since).as_millis() as u64);
                if oldest.is_none_or(|current| live.since < current.since) {
                    oldest = Some(live);
                }
            }
            ages_ms.sort_unstable_by(|a, b| b.cmp(a));
            let oldest_since = oldest.map(|live| live.since);
            let oldest = oldest.map(|live| HeldPooledWrite {
                caller: live.caller,
                statement: live.holder.statement(),
                age: now.saturating_duration_since(live.since),
                in_watched_commit: live
                    .holder
                    .0
                    .commit_pending_since
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .is_some(),
            });
            let oldest_waiter_age = state
                .waiting
                .values()
                .map(|waiter| now.saturating_duration_since(waiter.since))
                .max();
            let folds_blocked = oldest_since.map_or(0, |since| {
                state
                    .blocked_folds
                    .iter()
                    .filter(|closed_at| **closed_at >= since)
                    .count()
            });
            (
                oldest,
                held,
                state.waiting.len(),
                oldest_waiter_age,
                ages_ms,
                folds_blocked,
            )
        };
        WritePathSnapshot {
            oldest_pooled_write,
            pooled_write_ages_ms,
            folds_blocked_since_oldest,
            pooled_writes_held,
            pooled_writes_waiting,
            oldest_waiter_age,
            slots: self.gate.write_ceiling.load(Ordering::Relaxed),
            logical_log_bytes: self.logical_log_bytes(),
        }
    }
}

#[derive(Debug)]
pub(super) struct WriteWaiter {
    pub(super) caller: Caller,
    pub(super) since: Instant,
    pub(super) last_warned: Option<Instant>,
}

#[derive(Debug, Clone)]
pub struct OverdueWriteWaiter {
    pub caller: Caller,
    pub age: Duration,
}

pub const WRITE_HELD_STUCK: Duration = Duration::from_secs(60);

pub const SLOT_WAIT_STUCK: Duration = Duration::from_secs(30);

pub const WRITE_PATH_WEDGED: Duration = Duration::from_secs(180);

pub const WEDGED_FOLDS_BLOCKED: usize = 3;

pub const PASS_WINDOW: Duration = Duration::from_millis(
    DrainBudget::PRODUCTION.ceiling.as_millis() as u64
        + CHECKPOINT_WEDGE_BACKSTOP.as_millis() as u64,
);

const _: () = assert!(
    PASS_WINDOW.as_millis() < WRITE_PATH_WEDGED.as_millis(),
    "a checkpoint pass must end well inside the wedge bound"
);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WritePathSnapshot {
    pub oldest_pooled_write: Option<HeldPooledWrite>,
    pub pooled_write_ages_ms: Vec<u64>,
    pub folds_blocked_since_oldest: usize,
    pub pooled_writes_held: usize,
    pub pooled_writes_waiting: usize,
    pub oldest_waiter_age: Option<Duration>,
    pub slots: usize,
    pub logical_log_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldPooledWrite {
    pub caller: Caller,
    pub statement: Arc<str>,
    pub age: Duration,
    pub in_watched_commit: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WedgeClause {
    SlotsFull,
    Waiters,
    FoldsBlocked,
}

impl WedgeClause {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SlotsFull => "slots_full",
            Self::Waiters => "waiters",
            Self::FoldsBlocked => "folds_blocked",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StuckReason {
    HeldTooLong,
    SlotWaitTooLong,
}

impl std::fmt::Display for StuckReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::HeldTooLong => write!(
                f,
                "a pooled write held its connection {} s or more",
                WRITE_HELD_STUCK.as_secs()
            ),
            Self::SlotWaitTooLong => write!(
                f,
                "a pooled write waited {} s or more for a slot",
                SLOT_WAIT_STUCK.as_secs()
            ),
        }
    }
}

impl WritePathSnapshot {
    pub fn stuck_reason_sentence(&self) -> Option<String> {
        self.stuck()
            .map(|_| format!("database writes stuck: {}", self.describe()))
    }

    pub fn stuck(&self) -> Option<StuckReason> {
        if self
            .oldest_pooled_write
            .as_ref()
            .is_some_and(|write| write.age >= WRITE_HELD_STUCK)
        {
            return Some(StuckReason::HeldTooLong);
        }
        if self
            .oldest_waiter_age
            .is_some_and(|age| age >= SLOT_WAIT_STUCK)
        {
            return Some(StuckReason::SlotWaitTooLong);
        }
        None
    }

    pub fn wedged(&self) -> bool {
        self.wedge_clause().is_some()
    }

    pub fn wedge_clause(&self) -> Option<WedgeClause> {
        let old = self
            .oldest_pooled_write
            .as_ref()
            .is_some_and(|write| write.age >= WRITE_PATH_WEDGED);
        if !old {
            None
        } else if self.pooled_writes_held >= self.slots {
            Some(WedgeClause::SlotsFull)
        } else if self.pooled_writes_waiting > 0 {
            Some(WedgeClause::Waiters)
        } else if self.folds_blocked_since_oldest >= WEDGED_FOLDS_BLOCKED {
            Some(WedgeClause::FoldsBlocked)
        } else {
            None
        }
    }

    pub fn describe(&self) -> String {
        let oldest = match &self.oldest_pooled_write {
            Some(write) => format!(
                "pooled write at {}:{} ({}) held {} s",
                write.caller.file(),
                write.caller.line(),
                write.statement,
                write.age.as_secs()
            ),
            None => "no pooled write held".to_owned(),
        };
        let waited = self
            .oldest_waiter_age
            .map(|age| format!(", oldest waiting {} s", age.as_secs()))
            .unwrap_or_default();
        format!(
            "{oldest}; {} of {} held, {} waiting{waited}; log {} MiB",
            self.pooled_writes_held,
            self.slots,
            self.pooled_writes_waiting,
            self.logical_log_bytes / (1024 * 1024)
        )
    }
}
