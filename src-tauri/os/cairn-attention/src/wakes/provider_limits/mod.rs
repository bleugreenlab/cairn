mod arming;
mod claiming;
mod restoring;
mod store;

#[cfg(test)]
mod schedule_tests;

pub use arming::*;
pub use claiming::*;
pub use restoring::*;
pub use store::*;

use cairn_db::storage::{DbError, DbResult, RowExt};
use cairn_db::turso::Row;
use cairn_models_types::supply::CapacityRefusal;
use serde::{Deserialize, Serialize};

pub const THREAD_OWNERSHIP_HOLD_PREFIX: &str = "codex/thread ownership/";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HoldKind {
    Yield,
    Launch,
    Resume,
}

impl HoldKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Yield => "yield",
            Self::Launch => "launch",
            Self::Resume => "resume",
        }
    }

    fn parse(raw: &str) -> DbResult<Self> {
        match raw {
            "yield" => Ok(Self::Yield),
            "launch" => Ok(Self::Launch),
            "resume" => Ok(Self::Resume),
            other => Err(DbError::internal(format!("unknown hold kind {other}"))),
        }
    }

    pub fn is_supply(self) -> bool {
        matches!(self, Self::Launch | Self::Resume)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderLimitHold {
    pub id: String,
    pub job_id: String,
    pub run_id: Option<String>,
    pub turn_id: Option<String>,
    pub kind: HoldKind,
    pub backend: String,
    pub account_id: Option<String>,
    pub retry_not_before: Option<i64>,
    pub boundary_source: String,
    pub observed_text: Option<String>,
    pub observed_count: i64,
    pub launch_attempts: i64,
    pub launch_failures_json: String,
    pub state: String,
    pub created_at: i64,
    pub updated_at: i64,
    pub resolved_at: Option<i64>,
    pub resume_gate: Option<String>,
    pub boundary_account_id: Option<String>,
    pub subject: Option<String>,
    pub resume_json: Option<String>,
    pub login_account_id: Option<String>,
}

pub const RESUME_GATE_TOOL_IN_FLIGHT: &str = "tool_in_flight";

pub const RESUME_GATE_UNDECLARED_RESET: &str = "undeclared_reset";

pub const RESUME_GATE_AUTHENTICATION_REQUIRED: &str = "authentication_required";

pub const RESUME_GATE_LAUNCH_FAILED: &str = "launch_failed";

pub const SUPPLY_RECHECK_SECS: i64 = 900;

pub const OUTAGE_SUBJECT_PREFIX: &str = "outage:";

pub(super) const INTEGRATION_UPDATE_SUBJECT_PREFIX: &str = "integration_update:";

#[doc(hidden)]
pub fn integration_update_subject(model_ref: &str) -> String {
    format!("{INTEGRATION_UPDATE_SUBJECT_PREFIX}{model_ref}")
}

pub fn integration_update_model_ref(subject: &str) -> Option<&str> {
    subject.strip_prefix(INTEGRATION_UPDATE_SUBJECT_PREFIX)
}

pub const SIGN_INS_SUBJECT_PREFIX: &str = "sign_ins_unavailable:";

pub const SIGN_INS_UNAVAILABLE: &str =
    "Sign-ins are temporarily unavailable. This session resumes by itself when they can be read.";

pub const SIGN_INS_UNAVAILABLE_UNHELD: &str =
    "Sign-ins are temporarily unavailable, so this did not start. Start it again shortly.";

pub const SIGN_INS_UNAVAILABLE_SUPERSEDED: &str =
    "Sign-ins are temporarily unavailable, so this did not start. Newer work has replaced it.";

#[doc(hidden)]
pub fn sign_in_wait(backend: &str, model: Option<&str>) -> CapacityRefusal {
    CapacityRefusal {
        subject: format!(
            "{SIGN_INS_SUBJECT_PREFIX}{backend}/{}",
            model.unwrap_or("its model")
        ),
        reason: SIGN_INS_UNAVAILABLE.to_string(),
        retry_at: None,
        retry_account: None,
    }
}

pub fn sign_in_wait_model_ref(subject: &str) -> Option<&str> {
    subject.strip_prefix(SIGN_INS_SUBJECT_PREFIX)
}

pub const POOLED_RECOVERY_SUBJECT_PREFIX: &str = "pooled_recovery:";

pub fn pooled_recovery_model_ref(subject: &str) -> Option<&str> {
    subject.strip_prefix(POOLED_RECOVERY_SUBJECT_PREFIX)
}

impl ProviderLimitHold {
    #[doc(hidden)]
    pub fn recovers_pooled_session(&self) -> bool {
        self.kind == HoldKind::Resume
            && self
                .subject
                .as_deref()
                .is_some_and(|subject| pooled_recovery_model_ref(subject).is_some())
    }
}

impl ProviderLimitHold {
    pub fn waits_for_sign_ins(&self) -> bool {
        self.subject
            .as_deref()
            .is_some_and(|subject| sign_in_wait_model_ref(subject).is_some())
    }

    #[doc(hidden)]
    pub fn launch_backoff_until(&self) -> Option<i64> {
        let failures: Vec<serde_json::Value> =
            serde_json::from_str(&self.launch_failures_json).ok()?;
        if self.state != "active" {
            return None;
        }
        let Some(last) = failures.last() else {
            return (self.launch_attempts > 0)
                .then_some(self.retry_not_before)
                .flatten();
        };
        last.get("retryable")?
            .as_bool()?
            .then(|| last.get("at")?.as_i64()?.checked_add(300))
            .flatten()
    }

    pub fn next_due_at(&self) -> Option<i64> {
        if self.state != "active" || self.resume_gate.is_some() || self.is_queue_held() {
            return None;
        }
        let due = if self.boundary_source == "account_switch"
            || self
                .subject
                .as_deref()
                .is_some_and(|subject| subject.starts_with(THREAD_OWNERSHIP_HOLD_PREFIX))
        {
            self.retry_not_before?
        } else if let Some(at) = self.retry_not_before {
            let hash = self.id.bytes().fold(0xcbf29ce484222325_u64, |hash, byte| {
                (hash ^ u64::from(byte)).wrapping_mul(0x100000001b3)
            });
            at.checked_add((hash % 121) as i64)?
        } else if self.backend == "agy"
            && !self.is_provider_outage()
            && !(self.kind.is_supply() && self.boundary_source == "recheck")
        {
            return None;
        } else {
            self.updated_at.checked_add(SUPPLY_RECHECK_SECS)?
        };
        Some(
            self.launch_backoff_until()
                .map_or(due, |backoff| due.max(backoff)),
        )
    }

    pub fn due_at(&self, now: i64) -> Option<i64> {
        self.next_due_at().filter(|due| *due <= now)
    }

    pub fn releasable(&self) -> bool {
        self.state == "active" && self.resume_gate.is_none()
    }

    pub fn allows_agy_quota_rollover(&self) -> bool {
        self.state == "active"
            && self.backend == "agy"
            && self.kind == HoldKind::Yield
            && self.resume_gate.as_deref() == Some(RESUME_GATE_UNDECLARED_RESET)
    }

    pub fn is_queue_held(&self) -> bool {
        self.boundary_source == "queue"
    }

    pub fn is_provider_outage(&self) -> bool {
        self.kind == HoldKind::Resume
            && self
                .subject
                .as_deref()
                .is_some_and(|subject| subject.starts_with(OUTAGE_SUBJECT_PREFIX))
    }
}

#[derive(Clone, Debug)]
pub struct ProviderLimitObservation {
    pub job_id: String,
    pub run_id: String,
    pub turn_id: String,
    pub backend: String,
    pub account_id: Option<String>,
    pub retry_not_before: Option<i64>,
    pub boundary_source: String,
    pub observed_text: Option<String>,
    pub resume_gate: Option<&'static str>,
    pub boundary_account_id: Option<String>,
    pub now: i64,
}

pub const COLUMNS: &str = "id, job_id, run_id, turn_id, backend, account_id, retry_not_before, boundary_source, observed_text, observed_count, launch_attempts, state, created_at, updated_at, resolved_at, resume_gate, boundary_account_id, kind, subject, resume_json, launch_failures_json, login_account_id";

pub fn from_row(row: &Row) -> DbResult<ProviderLimitHold> {
    Ok(ProviderLimitHold {
        id: row.text(0)?,
        job_id: row.text(1)?,
        run_id: row.opt_text(2)?,
        turn_id: row.opt_text(3)?,
        backend: row.text(4)?,
        account_id: row.opt_text(5)?,
        retry_not_before: row.opt_i64(6)?,
        boundary_source: row.text(7)?,
        observed_text: row.opt_text(8)?,
        observed_count: row.i64(9)?,
        launch_attempts: row.i64(10)?,
        state: row.text(11)?,
        created_at: row.i64(12)?,
        updated_at: row.i64(13)?,
        resolved_at: row.opt_i64(14)?,
        resume_gate: row.opt_text(15)?,
        boundary_account_id: row.opt_text(16)?,
        kind: HoldKind::parse(&row.text(17)?)?,
        subject: row.opt_text(18)?,
        resume_json: row.opt_text(19)?,
        launch_failures_json: row.text(20)?,
        login_account_id: row.opt_text(21)?,
    })
}

#[derive(Clone, Debug)]
pub struct SupplyRefusal {
    pub job_id: String,
    pub kind: HoldKind,
    pub backend: String,
    pub run_id: Option<String>,
    pub turn_id: Option<String>,
    pub refusal: CapacityRefusal,
    pub now: i64,
}

pub const QUEUED: &str = "Queued";

pub const SUPPLY_HELD_EXIT_REASON: &str = "supply_held";

#[derive(Debug, Clone, Copy)]
pub struct RefusedLaunch<'a> {
    pub run_id: &'a str,
    pub turn_id: &'a str,
}
