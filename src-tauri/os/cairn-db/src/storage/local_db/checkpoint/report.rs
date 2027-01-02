use std::sync::Arc;
use std::time::Duration;

use crate::storage::compiled_statements::StatementCounts;
use crate::storage::DbError;

use super::super::holder::{HolderKind, MaintenanceRead, Site};
use super::super::Caller;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DrainBudget {
    pub floor: Duration,
    pub per_open: Duration,
    pub ceiling: Duration,
}

impl DrainBudget {
    pub const PRODUCTION: Self = Self {
        floor: Duration::from_millis(500),
        per_open: Duration::from_millis(50),
        ceiling: Duration::from_millis(2_500),
    };

    pub const fn fixed(budget: Duration) -> Self {
        Self {
            floor: budget,
            per_open: Duration::ZERO,
            ceiling: budget,
        }
    }

    pub fn for_open(&self, open: usize) -> Duration {
        let open = u32::try_from(open).unwrap_or(u32::MAX);
        let ceiling = self.ceiling.max(self.floor);
        self.floor
            .saturating_add(self.per_open.saturating_mul(open))
            .clamp(self.floor, ceiling)
    }
}

#[derive(Debug, Clone)]
pub struct DrainReport {
    pub drained: bool,
    pub open_at_close: usize,
    pub budget: Duration,
    pub still_open: usize,
    pub oldest: Option<DrainHolder>,
    pub waited: Duration,
    pub ad_hoc_interrupted: usize,
}

impl DrainReport {
    pub(in crate::storage::local_db) fn not_closed() -> Self {
        Self {
            drained: false,
            open_at_close: 0,
            budget: Duration::ZERO,
            still_open: 0,
            oldest: None,
            waited: Duration::ZERO,
            ad_hoc_interrupted: 0,
        }
    }
}

impl std::fmt::Display for DrainReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "drain_ms={} budget_ms={} open_at_close={} drained={}",
            self.waited.as_millis(),
            self.budget.as_millis(),
            self.open_at_close,
            self.drained
        )?;
        if self.ad_hoc_interrupted > 0 {
            write!(f, " ad_hoc_interrupted={}", self.ad_hoc_interrupted)?;
        }
        if !self.drained {
            write!(f, " still_open={}", self.still_open)?;
            if let Some(holder) = &self.oldest {
                write!(f, " {holder}")?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct DrainHolder {
    pub caller: Caller,
    pub age: Duration,
    pub kind: HolderKind,
    pub ad_hoc: bool,
    pub on_behalf_of: Option<Arc<str>>,
    pub maintenance: Option<MaintenanceRead>,
}

impl DrainHolder {
    pub fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "site": Site(self.caller).to_string(),
            "kind": self.kind.as_str(),
            "ad_hoc": self.ad_hoc,
            "age_ms": self.age.as_millis() as u64,
            "on_behalf_of": self.on_behalf_of.as_deref(),
            "maintenance": self.maintenance.map(|read| read.to_string()),
        })
    }
}

impl std::fmt::Display for DrainHolder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "oldest={}/{}ms oldest_kind={}",
            Site(self.caller),
            self.age.as_millis(),
            self.kind.as_str()
        )?;
        if self.ad_hoc {
            write!(f, " oldest_ad_hoc")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct CheckpointGateReport {
    pub(in crate::storage::local_db) closed: Duration,
    pub(in crate::storage::local_db) oldest_pending: Option<(Caller, HolderKind, Duration)>,
}

#[derive(Debug, Clone)]
pub struct CheckpointReport {
    pub attempts: usize,
    pub error: Option<String>,
    pub log_bytes_before: u64,
    pub log_bytes_after: u64,
    pub duration: Duration,
    pub drain: DrainReport,
    pub gate: Option<CheckpointGateReport>,
    pub slow: bool,
    pub in_engine: bool,
    pub maintenance_read: Option<MaintenanceRead>,
    pub required: bool,
    pub fold_streak: u32,
    pub idle_retired: usize,
    pub statements: StatementCounts,
}

#[derive(Debug)]
pub struct UnconnectedFold {
    pub error: DbError,
    pub log_bytes_before: u64,
    pub required: bool,
    pub fold_streak: u32,
}

impl CheckpointReport {
    pub fn succeeded(&self) -> bool {
        self.error.is_none()
    }

    pub fn fold_mib_per_s(&self) -> Option<f64> {
        let work = self.duration.saturating_sub(self.drain.waited);
        (self.succeeded() && !work.is_zero())
            .then(|| self.log_bytes_before as f64 / (1024.0 * 1024.0) / work.as_secs_f64())
    }
}

impl std::fmt::Display for CheckpointReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mib = |bytes: u64| bytes as f64 / (1024.0 * 1024.0);
        write!(
            f,
            "attempts={} duration_ms={} log_mib_before={:.1} log_mib_after={:.1} {}",
            self.attempts,
            self.duration.as_millis(),
            mib(self.log_bytes_before),
            mib(self.log_bytes_after),
            self.drain,
        )?;
        if let Some(rate) = self.fold_mib_per_s() {
            write!(f, " fold_mib_per_s={rate:.1}")?;
        }
        if self.succeeded() {
            write!(
                f,
                " idle_retired={} statements_cached={} statements_compiled={} statements_refused_full={}",
                self.idle_retired,
                self.statements.cached,
                self.statements.compiled,
                self.statements.refused_full,
            )?;
        }
        if self.slow {
            write!(f, " slow=true")?;
        }
        if let Some(read) = self.maintenance_read {
            write!(f, " maintenance_read={read}")?;
        }
        match &self.error {
            Some(error) => write!(f, " outcome=failed error={error}"),
            None => write!(f, " outcome=checkpointed"),
        }
    }
}
