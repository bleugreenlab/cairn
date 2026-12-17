//! Durable ownership and lifecycle evidence for one Codex provider turn.
//!
//! The current lease is the coordination primitive. Lifecycle rows are evidence:
//! callers must never derive ownership from the append-only history.

use cairn_db::storage::TrackedConnection;
use cairn_db::turso::{params, Row};
use serde::{Deserialize, Serialize};

use cairn_db::storage::{DbError, DbResult, LocalDb, RowExt};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WatchdogPhase {
    ProviderProgress,
    ToolOutstanding,
    PostToolContinuation,
}

/// Attach a durably queued successor without completing the recovery claim.
pub async fn record_pending_recovery_successor(
    db: &LocalDb,
    identity: &WatchdogIdentity,
    claimed_at: i64,
    successor_run_id: &str,
    successor_turn_id: &str,
) -> DbResult<bool> {
    let identity = identity.clone();
    db.execute(
        "UPDATE codex_watchdog_leases
         SET successor_run_id = ?6, successor_turn_id = ?7
         WHERE run_id = ?1 AND session_id = ?2 AND provider_turn_id = ?3
           AND generation = ?4 AND state = 'recovery_claimed' AND updated_at = ?5
           AND successor_run_id IS NULL",
        params![
            identity.run_id,
            identity.session_id,
            identity.provider_turn_id,
            identity.generation,
            claimed_at,
            successor_run_id,
            successor_turn_id
        ],
    )
    .await
    .map(|changed| changed == 1)
}

/// Load every lease that may still require an owner decision.
///
/// Unlike [`list_reconcilable_watchdog_leases`], this intentionally applies no
/// wall-clock predicate. The reconciler uses it to recognize a backward clock
/// jump instead of treating the absence of deadline matches as healthy silence.
pub async fn list_open_watchdog_leases(db: &LocalDb) -> DbResult<Vec<WatchdogLease>> {
    db.query_all(
        format!(
            "SELECT {LEASE_COLUMNS} FROM codex_watchdog_leases
             WHERE state IN ('active', 'expired', 'recovery_claimed')
             ORDER BY phase_deadline_at, run_id"
        ),
        (),
        lease_from_row,
    )
    .await
}

/// Verify that one exact recovery claim still owns the lease.
///
/// Recovery callers must perform this durable check immediately before each
/// external side effect. Identity alone is insufficient because a timed-out
/// claimant can resume after a reconciler has reclaimed the same generation.
pub async fn owns_watchdog_recovery_claim(
    db: &LocalDb,
    identity: &WatchdogIdentity,
    claimed_at: i64,
) -> DbResult<bool> {
    let identity = identity.clone();
    db.query_opt(
        "SELECT 1 FROM codex_watchdog_leases
         WHERE run_id = ?1 AND session_id = ?2 AND provider_turn_id = ?3
           AND generation = ?4 AND state = 'recovery_claimed' AND updated_at = ?5",
        params![
            identity.run_id,
            identity.session_id,
            identity.provider_turn_id,
            identity.generation,
            claimed_at,
        ],
        |_| Ok(()),
    )
    .await
    .map(|row| row.is_some())
}

impl WatchdogPhase {
    fn as_str(self) -> &'static str {
        match self {
            Self::ProviderProgress => "provider_progress",
            Self::ToolOutstanding => "tool_outstanding",
            Self::PostToolContinuation => "post_tool_continuation",
        }
    }

    fn parse(value: String) -> DbResult<Self> {
        match value.as_str() {
            "provider_progress" => Ok(Self::ProviderProgress),
            "tool_outstanding" => Ok(Self::ToolOutstanding),
            "post_tool_continuation" => Ok(Self::PostToolContinuation),
            _ => Err(DbError::Row(format!("unknown watchdog phase {value:?}"))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WatchdogLeaseState {
    Active,
    Expired,
    RecoveryClaimed,
    Disarmed,
    Terminalized,
    RecoveryFailed,
}

impl WatchdogLeaseState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Expired => "expired",
            Self::RecoveryClaimed => "recovery_claimed",
            Self::Disarmed => "disarmed",
            Self::Terminalized => "terminalized",
            Self::RecoveryFailed => "recovery_failed",
        }
    }

    fn parse(value: String) -> DbResult<Self> {
        match value.as_str() {
            "active" => Ok(Self::Active),
            "expired" => Ok(Self::Expired),
            "recovery_claimed" => Ok(Self::RecoveryClaimed),
            "disarmed" => Ok(Self::Disarmed),
            "terminalized" => Ok(Self::Terminalized),
            "recovery_failed" => Ok(Self::RecoveryFailed),
            _ => Err(DbError::Row(format!(
                "unknown watchdog lease state {value:?}"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WatchdogLifecycleKind {
    Armed,
    PhaseTransition,
    Heartbeat,
    Disarmed,
    Expired,
    WorkerPanicked,
    WorkerExitedUnexpectedly,
    RecoveryClaimed,
    SuccessorReserved,
    TerminalizationSucceeded,
    TerminalizationFailed,
    SuccessorStarted,
    SuccessorFailed,
}

impl WatchdogLifecycleKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Armed => "armed",
            Self::PhaseTransition => "phase_transition",
            Self::Heartbeat => "heartbeat",
            Self::Disarmed => "disarmed",
            Self::Expired => "expired",
            Self::WorkerPanicked => "worker_panicked",
            Self::WorkerExitedUnexpectedly => "worker_exited_unexpectedly",
            Self::RecoveryClaimed => "recovery_claimed",
            Self::SuccessorReserved => "successor_reserved",
            Self::TerminalizationSucceeded => "terminalization_succeeded",
            Self::TerminalizationFailed => "terminalization_failed",
            Self::SuccessorStarted => "successor_started",
            Self::SuccessorFailed => "successor_failed",
        }
    }

    fn parse(value: String) -> DbResult<Self> {
        match value.as_str() {
            "armed" => Ok(Self::Armed),
            "phase_transition" => Ok(Self::PhaseTransition),
            "heartbeat" => Ok(Self::Heartbeat),
            "disarmed" => Ok(Self::Disarmed),
            "expired" => Ok(Self::Expired),
            "worker_panicked" => Ok(Self::WorkerPanicked),
            "worker_exited_unexpectedly" => Ok(Self::WorkerExitedUnexpectedly),
            "recovery_claimed" => Ok(Self::RecoveryClaimed),
            "successor_reserved" => Ok(Self::SuccessorReserved),
            "terminalization_succeeded" => Ok(Self::TerminalizationSucceeded),
            "terminalization_failed" => Ok(Self::TerminalizationFailed),
            "successor_started" => Ok(Self::SuccessorStarted),
            "successor_failed" => Ok(Self::SuccessorFailed),
            _ => Err(DbError::Row(format!(
                "unknown watchdog lifecycle kind {value:?}"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchdogIdentity {
    pub run_id: String,
    pub session_id: String,
    pub provider_turn_id: String,
    pub generation: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatchdogRetryCategory {
    ServerOverloaded,
    Unknown,
}

impl WatchdogRetryCategory {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ServerOverloaded => "server_overloaded",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatchdogRetryExpiry {
    Overload,
    Unclassified,
    HourCap,
}

pub const CODEX_RETRY_WAIT_SECS: u64 = 600;
pub const CODEX_RETRY_CAP_SECS: u64 = 3600;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchdogLease {
    pub identity: WatchdogIdentity,
    pub runner_boot_id: String,
    pub phase: WatchdogPhase,
    pub phase_deadline_at: i64,
    pub last_provider_progress_at: i64,
    pub last_worker_heartbeat_at: i64,
    pub armed_at: i64,
    pub updated_at: i64,
    pub state: WatchdogLeaseState,
    pub terminal_reason: Option<String>,
    retry_category: Option<String>,
    retry_cap_at: Option<i64>,
    pub successor_run_id: Option<String>,
    pub successor_turn_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct NewWatchdogLease {
    pub identity: WatchdogIdentity,
    pub runner_boot_id: String,
    pub phase: WatchdogPhase,
    pub phase_deadline_at: i64,
    pub now: i64,
}

#[derive(Debug, Clone)]
pub struct NewWatchdogLifecycle {
    pub id: String,
    pub identity: WatchdogIdentity,
    pub kind: WatchdogLifecycleKind,
    pub phase: Option<WatchdogPhase>,
    pub reason: Option<String>,
    pub details: Option<serde_json::Value>,
    pub successor_run_id: Option<String>,
    pub successor_turn_id: Option<String>,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchdogLifecycle {
    pub id: String,
    pub identity: WatchdogIdentity,
    pub kind: WatchdogLifecycleKind,
    pub phase: Option<WatchdogPhase>,
    pub reason: Option<String>,
    pub details_json: Option<String>,
    pub successor_run_id: Option<String>,
    pub successor_turn_id: Option<String>,
    pub created_at: i64,
}

impl WatchdogLease {
    pub fn retry_category(&self) -> Option<&str> {
        self.retry_category.as_deref()
    }

    pub fn retry_expiry(&self) -> Option<WatchdogRetryExpiry> {
        let category = self.retry_category.as_deref()?;
        if self.retry_cap_at == Some(self.phase_deadline_at) {
            Some(WatchdogRetryExpiry::HourCap)
        } else if category == WatchdogRetryCategory::ServerOverloaded.as_str() {
            Some(WatchdogRetryExpiry::Overload)
        } else {
            Some(WatchdogRetryExpiry::Unclassified)
        }
    }
}

const LEASE_COLUMNS: &str = "run_id, session_id, provider_turn_id, generation, runner_boot_id,
phase, phase_deadline_at, last_provider_progress_at, last_worker_heartbeat_at,
armed_at, updated_at, state, terminal_reason, successor_run_id, successor_turn_id,
retry_category, retry_cap_at";

fn lease_from_row(row: &Row) -> DbResult<WatchdogLease> {
    Ok(WatchdogLease {
        identity: WatchdogIdentity {
            run_id: row.text(0)?,
            session_id: row.text(1)?,
            provider_turn_id: row.text(2)?,
            generation: row.text(3)?,
        },
        runner_boot_id: row.text(4)?,
        phase: WatchdogPhase::parse(row.text(5)?)?,
        phase_deadline_at: row.i64(6)?,
        last_provider_progress_at: row.i64(7)?,
        last_worker_heartbeat_at: row.i64(8)?,
        armed_at: row.i64(9)?,
        updated_at: row.i64(10)?,
        state: WatchdogLeaseState::parse(row.text(11)?)?,
        terminal_reason: row.opt_text(12)?,
        successor_run_id: row.opt_text(13)?,
        successor_turn_id: row.opt_text(14)?,
        retry_category: row.opt_text(15)?,
        retry_cap_at: row.opt_i64(16)?,
    })
}

pub async fn get_watchdog_lease(
    db: &LocalDb,
    run_id: &str,
    session_id: &str,
    provider_turn_id: &str,
) -> DbResult<Option<WatchdogLease>> {
    db.query_opt(
        format!(
            "SELECT {LEASE_COLUMNS} FROM codex_watchdog_leases
             WHERE run_id = ?1 AND session_id = ?2 AND provider_turn_id = ?3"
        ),
        params![
            run_id.to_string(),
            session_id.to_string(),
            provider_turn_id.to_string()
        ],
        lease_from_row,
    )
    .await
}

pub async fn list_reconcilable_watchdog_leases(
    db: &LocalDb,
    deadline_at_or_before: i64,
    heartbeat_before: i64,
) -> DbResult<Vec<WatchdogLease>> {
    db.query_all(
        format!(
            "SELECT {LEASE_COLUMNS} FROM codex_watchdog_leases
             WHERE state IN ('active', 'expired')
               AND phase_deadline_at <= ?1
               AND last_worker_heartbeat_at < ?2
             ORDER BY phase_deadline_at, run_id"
        ),
        params![deadline_at_or_before, heartbeat_before],
        lease_from_row,
    )
    .await
}

pub async fn arm_watchdog(
    db: &LocalDb,
    lease: NewWatchdogLease,
    event_id: String,
) -> DbResult<bool> {
    db.write(move |conn| {
        let lease = lease.clone();
        let event_id = event_id.clone();
        Box::pin(async move {
            let changed = conn
                .execute(
                    "INSERT INTO codex_watchdog_leases (
                   run_id, session_id, provider_turn_id, generation, runner_boot_id, phase,
                   phase_deadline_at, last_provider_progress_at, last_worker_heartbeat_at,
                   armed_at, updated_at, state
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?8, ?8, ?8, 'active')
                 ON CONFLICT(run_id, session_id, provider_turn_id) DO UPDATE SET
                   generation = excluded.generation,
                   runner_boot_id = excluded.runner_boot_id,
                   phase = excluded.phase,
                   phase_deadline_at = excluded.phase_deadline_at,
                   last_provider_progress_at = excluded.last_provider_progress_at,
                   last_worker_heartbeat_at = excluded.last_worker_heartbeat_at,
                   armed_at = excluded.armed_at,
                   updated_at = excluded.updated_at,
                   state = 'active',
                   terminal_reason = NULL,
                   retry_category = NULL,
                   retry_cap_at = NULL,
                   retry_cairn_turn_id = NULL,
                   retry_ingress_sequence = 0,
                   successor_run_id = NULL,
                   successor_turn_id = NULL
                 WHERE codex_watchdog_leases.state IN
                   ('disarmed', 'terminalized', 'recovery_failed')",
                    params![
                        lease.identity.run_id.as_str(),
                        lease.identity.session_id.as_str(),
                        lease.identity.provider_turn_id.as_str(),
                        lease.identity.generation.as_str(),
                        lease.runner_boot_id.as_str(),
                        lease.phase.as_str(),
                        lease.phase_deadline_at,
                        lease.now
                    ],
                )
                .await?;
            if changed == 1 {
                insert_lifecycle_conn(
                    conn,
                    NewWatchdogLifecycle {
                        id: event_id,
                        identity: lease.identity,
                        kind: WatchdogLifecycleKind::Armed,
                        phase: Some(lease.phase),
                        reason: None,
                        details: None,
                        successor_run_id: None,
                        successor_turn_id: None,
                        created_at: lease.now,
                    },
                )
                .await?;
            }
            Ok(changed == 1)
        })
    })
    .await
}

pub async fn heartbeat_watchdog(
    db: &LocalDb,
    identity: &WatchdogIdentity,
    heartbeat_at: i64,
) -> DbResult<bool> {
    cas_update(
        db,
        identity,
        "UPDATE codex_watchdog_leases
         SET last_worker_heartbeat_at = ?1, updated_at = ?1
         WHERE run_id = ?2 AND session_id = ?3 AND provider_turn_id = ?4
           AND generation = ?5 AND state = 'active'",
        heartbeat_at,
        None,
    )
    .await
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct WatchdogRetryRenewal {
    pub category: WatchdogRetryCategory,
    pub ingress_sequence: i64,
    pub received_at: i64,
    pub deadline_at: i64,
    pub cap_at: i64,
    pub phase: WatchdogPhase,
}

pub(crate) async fn renew_watchdog_retry(
    db: &LocalDb,
    identity: &WatchdogIdentity,
    cairn_turn_id: &str,
    retry: WatchdogRetryRenewal,
) -> DbResult<bool> {
    db.execute(
        "UPDATE codex_watchdog_leases SET phase = ?1, phase_deadline_at = ?2,
           last_provider_progress_at = ?3, updated_at = ?3, retry_category = ?4,
           retry_cap_at = ?5, retry_ingress_sequence = ?6, retry_cairn_turn_id = ?11
         WHERE run_id = ?7 AND session_id = ?8 AND provider_turn_id = ?9
           AND generation = ?10 AND state = 'active' AND retry_ingress_sequence < ?6
           AND (retry_cairn_turn_id IS NULL OR retry_cairn_turn_id = ?11)",
        params![
            retry.phase.as_str(),
            retry.deadline_at,
            retry.received_at,
            retry.category.as_str(),
            retry.cap_at,
            retry.ingress_sequence,
            identity.run_id.as_str(),
            identity.session_id.as_str(),
            identity.provider_turn_id.as_str(),
            identity.generation.as_str(),
            cairn_turn_id,
        ],
    )
    .await
    .map(|changed| changed == 1)
}

pub(crate) async fn update_watchdog_retry_phase(
    db: &LocalDb,
    identity: &WatchdogIdentity,
    phase: WatchdogPhase,
    deadline_at: i64,
) -> DbResult<bool> {
    db.execute(
        "UPDATE codex_watchdog_leases SET phase = ?1
         WHERE run_id = ?2 AND session_id = ?3 AND provider_turn_id = ?4
           AND generation = ?5 AND phase_deadline_at = ?6 AND state = 'active'
           AND retry_category IS NOT NULL",
        params![
            phase.as_str(),
            identity.run_id.as_str(),
            identity.session_id.as_str(),
            identity.provider_turn_id.as_str(),
            identity.generation.as_str(),
            deadline_at
        ],
    )
    .await
    .map(|changed| changed == 1)
}

pub async fn refresh_watchdog_progress(
    db: &LocalDb,
    identity: &WatchdogIdentity,
    phase: WatchdogPhase,
    deadline_at: i64,
    provider_progress_at: i64,
    updated_at: i64,
) -> DbResult<bool> {
    write_watchdog_progress(
        db,
        identity,
        phase,
        deadline_at,
        provider_progress_at,
        updated_at,
        false,
    )
    .await
}

pub(crate) async fn end_watchdog_retry(
    db: &LocalDb,
    identity: &WatchdogIdentity,
    phase: WatchdogPhase,
    deadline_at: i64,
    now: i64,
) -> DbResult<bool> {
    write_watchdog_progress(db, identity, phase, deadline_at, now, now, true).await
}

async fn write_watchdog_progress(
    db: &LocalDb,
    identity: &WatchdogIdentity,
    phase: WatchdogPhase,
    deadline_at: i64,
    provider_progress_at: i64,
    updated_at: i64,
    end_retry: bool,
) -> DbResult<bool> {
    let identity = identity.clone();
    db.execute(
        "UPDATE codex_watchdog_leases
         SET phase = ?1, phase_deadline_at = ?2, last_provider_progress_at = ?3, updated_at = ?4,
             retry_category = NULL, retry_cap_at = NULL, retry_cairn_turn_id = NULL
         WHERE run_id = ?5 AND session_id = ?6 AND provider_turn_id = ?7
           AND generation = ?8 AND state = 'active'
           AND (?9 OR retry_category IS NULL)",
        params![
            phase.as_str(),
            deadline_at,
            provider_progress_at,
            updated_at,
            identity.run_id,
            identity.session_id,
            identity.provider_turn_id,
            identity.generation,
            end_retry
        ],
    )
    .await
    .map(|changed| changed == 1)
}

/// A floor under every phase deadline a lease writer stores; each writer
/// asserts its own timeouts are at least this. It sits below the shortest
/// real phase (Codex's post-tool silence window), so that window can move
/// without changing the progress write cadence derived from this floor.
pub const WATCHDOG_SHORTEST_PHASE_SECS: i64 = 45;

/// The least lead a progressing lease's durable deadline keeps over now.
///
/// One periodic reconciler sweep (cairn-core asserts its sweep interval is no
/// longer): a refresh that falls due when the lead reaches this margin can be
/// held up by a stalled pooled write for a whole sweep period and still land
/// before any sweep could see the deadline pass.
pub const WATCHDOG_PROGRESS_DEADLINE_MARGIN_SECS: i64 = 30;

/// The longest a progressing lease goes between durable progress writes.
///
/// Derived so that interval writes alone keep the margin in the shortest
/// phase: a deadline written `INTERVAL` ago still leads now by
/// `SHORTEST - INTERVAL - 2` (one second for the worker's poll, one for
/// whole-second wall-clock rounding), which is exactly the margin.
pub const WATCHDOG_PROGRESS_WRITE_INTERVAL_SECS: i64 =
    WATCHDOG_SHORTEST_PHASE_SECS - WATCHDOG_PROGRESS_DEADLINE_MARGIN_SECS - 2;

const _: () = assert!(WATCHDOG_PROGRESS_WRITE_INTERVAL_SECS > 0);

/// Coalesces one writer's progress refreshes of its lease.
///
/// The owning worker knows the true phase and deadline in memory; the row only
/// has to stay safe for the reconciler. So a refresh is written when the phase
/// changes, when the deadline moves earlier (the owner's own expiry CAS needs
/// the stored deadline not to be later than the true one), when the stored
/// deadline's lead over now falls under
/// [`WATCHDOG_PROGRESS_DEADLINE_MARGIN_SECS`], or when
/// [`WATCHDOG_PROGRESS_WRITE_INTERVAL_SECS`] has passed since the last write;
/// and never when phase and deadline equal what was last written. Writing per
/// provider event instead made one Claude lease row take 41 commits a second.
#[derive(Debug, Default)]
pub struct WatchdogProgressWriter {
    stored: Option<StoredProgress>,
}

#[derive(Debug)]
struct StoredProgress {
    generation: String,
    phase: WatchdogPhase,
    deadline_at: i64,
    written_at: i64,
}

impl WatchdogProgressWriter {
    pub fn is_due(
        &self,
        identity: &WatchdogIdentity,
        phase: WatchdogPhase,
        deadline_at: i64,
        now: i64,
    ) -> bool {
        let Some(stored) = self
            .stored
            .as_ref()
            .filter(|stored| stored.generation == identity.generation)
        else {
            return true;
        };
        if stored.phase != phase || deadline_at < stored.deadline_at {
            return true;
        }
        if deadline_at == stored.deadline_at {
            return false;
        }
        stored.deadline_at - now < WATCHDOG_PROGRESS_DEADLINE_MARGIN_SECS
            || now - stored.written_at >= WATCHDOG_PROGRESS_WRITE_INTERVAL_SECS
    }

    /// Run `write` (a [`refresh_watchdog_progress`] call) when the refresh is
    /// due, and remember what it stored. `None` means the refresh was
    /// coalesced. A failed write is not remembered, so the next call retries.
    pub fn refresh<E>(
        &mut self,
        identity: &WatchdogIdentity,
        phase: WatchdogPhase,
        deadline_at: i64,
        now: i64,
        write: impl FnOnce() -> Result<bool, E>,
    ) -> Option<Result<bool, E>> {
        if !self.is_due(identity, phase, deadline_at, now) {
            return None;
        }
        let outcome = write();
        if outcome.is_ok() {
            self.stored = Some(StoredProgress {
                generation: identity.generation.clone(),
                phase,
                deadline_at,
                written_at: now,
            });
        }
        Some(outcome)
    }
}

pub async fn expire_watchdog(
    db: &LocalDb,
    identity: &WatchdogIdentity,
    now: i64,
) -> DbResult<bool> {
    expire_watchdog_at_deadline(db, identity, now, None).await
}

pub(crate) async fn expire_watchdog_at_deadline(
    db: &LocalDb,
    identity: &WatchdogIdentity,
    now: i64,
    observed_deadline: Option<i64>,
) -> DbResult<bool> {
    db.execute(
        "UPDATE codex_watchdog_leases SET state = 'expired', updated_at = ?1
         WHERE run_id = ?2 AND session_id = ?3 AND provider_turn_id = ?4
           AND generation = ?5 AND state = 'active' AND phase_deadline_at <= ?1
           AND (?6 IS NULL OR phase_deadline_at = ?6)",
        params![
            now,
            identity.run_id.as_str(),
            identity.session_id.as_str(),
            identity.provider_turn_id.as_str(),
            identity.generation.as_str(),
            observed_deadline
        ],
    )
    .await
    .map(|changed| changed == 1)
}

pub async fn claim_watchdog_recovery(
    db: &LocalDb,
    identity: &WatchdogIdentity,
    now: i64,
) -> DbResult<bool> {
    claim_watchdog_recovery_at_deadline(db, identity, now, None).await
}

pub async fn claim_watchdog_recovery_at_deadline(
    db: &LocalDb,
    identity: &WatchdogIdentity,
    now: i64,
    observed_deadline: Option<i64>,
) -> DbResult<bool> {
    db.execute(
        "UPDATE codex_watchdog_leases SET state = 'recovery_claimed', updated_at = ?1
         WHERE run_id = ?2 AND session_id = ?3 AND provider_turn_id = ?4
           AND generation = ?5 AND phase_deadline_at <= ?1
           AND (?6 IS NULL OR phase_deadline_at = ?6)
           AND (state IN ('active', 'expired')
                OR (state = 'recovery_claimed' AND updated_at <= ?1 - 300))",
        params![
            now,
            identity.run_id.as_str(),
            identity.session_id.as_str(),
            identity.provider_turn_id.as_str(),
            identity.generation.as_str(),
            observed_deadline
        ],
    )
    .await
    .map(|changed| changed == 1)
}

pub async fn disarm_watchdog(
    db: &LocalDb,
    identity: &WatchdogIdentity,
    reason: &str,
    now: i64,
) -> DbResult<bool> {
    cas_update(
        db,
        identity,
        "UPDATE codex_watchdog_leases
         SET state = 'disarmed', terminal_reason = ?6, updated_at = ?1,
             retry_category = NULL, retry_cap_at = NULL, retry_cairn_turn_id = NULL
         WHERE run_id = ?2 AND session_id = ?3 AND provider_turn_id = ?4
           AND generation = ?5 AND state IN ('active', 'expired')",
        now,
        Some(reason),
    )
    .await
}

pub async fn finish_watchdog_recovery(
    db: &LocalDb,
    identity: &WatchdogIdentity,
    claimed_at: i64,
    succeeded: bool,
    reason: &str,
    successor: Option<(&str, &str)>,
    now: i64,
) -> DbResult<bool> {
    let identity = identity.clone();
    let reason = reason.to_string();
    let successor = successor.map(|(run, turn)| (run.to_string(), turn.to_string()));
    db.write(|conn| {
        let identity = identity.clone();
        let reason = reason.clone();
        let successor = successor.clone();
        Box::pin(async move {
            finish_watchdog_recovery_conn(
                conn,
                &identity,
                claimed_at,
                succeeded,
                &reason,
                successor
                    .as_ref()
                    .map(|ids| (ids.0.as_str(), ids.1.as_str())),
                now,
            )
            .await
        })
    })
    .await
}

/// [`finish_watchdog_recovery`] inside the caller's transaction, so whatever
/// else the outcome owes is written with it or not at all.
pub async fn finish_watchdog_recovery_conn(
    conn: &TrackedConnection,
    identity: &WatchdogIdentity,
    claimed_at: i64,
    succeeded: bool,
    reason: &str,
    successor: Option<(&str, &str)>,
    now: i64,
) -> DbResult<bool> {
    let state = if succeeded {
        WatchdogLeaseState::Terminalized
    } else {
        WatchdogLeaseState::RecoveryFailed
    };
    let changed = conn
        .execute(
            "UPDATE codex_watchdog_leases
         SET state = ?7, terminal_reason = ?6, successor_run_id = ?8,
             successor_turn_id = ?9, updated_at = ?1, retry_category = NULL, retry_cap_at = NULL, retry_cairn_turn_id = NULL
         WHERE run_id = ?2 AND session_id = ?3 AND provider_turn_id = ?4
           AND generation = ?5 AND state = 'recovery_claimed' AND updated_at = ?10",
            params![
                now,
                identity.run_id.as_str(),
                identity.session_id.as_str(),
                identity.provider_turn_id.as_str(),
                identity.generation.as_str(),
                reason,
                state.as_str(),
                successor.map(|ids| ids.0),
                successor.map(|ids| ids.1),
                claimed_at,
            ],
        )
        .await?;
    Ok(changed == 1)
}

/// Hand a recovery claim whose claimant died with an earlier runner to the
/// restart resume: terminalize the lease with
/// [`cairn_db::watchdog_handover::RECOVERY_CLAIMANT_RESTARTED`] and no
/// successor.
///
/// `runner_boot_id` cannot say who holds a claim, because claiming never
/// writes it. The claim's own time can: on a `recovery_claimed` row
/// `updated_at` is when it was taken, and one taken before `boot_at` (this
/// runner's boot) was taken by a process that no longer exists.
///
/// This compare-and-set is the handover's exactly-once boundary. It writes
/// only while the lease is still the claim taken at `claimed_at`, that claim
/// predates `boot_at`, and no successor is recorded. A reconciler that claims
/// the lease again moves `updated_at` to at least `boot_at`, and a queued
/// successor sets `successor_run_id`, so either leaves this writing nothing.
pub async fn hand_over_dead_recovery_claim(
    db: &LocalDb,
    identity: &WatchdogIdentity,
    claimed_at: i64,
    boot_at: i64,
    now: i64,
) -> DbResult<bool> {
    let identity = identity.clone();
    db.execute(
        "UPDATE codex_watchdog_leases
         SET state = 'terminalized', terminal_reason = ?6, updated_at = ?1
         WHERE run_id = ?2 AND session_id = ?3 AND provider_turn_id = ?4
           AND generation = ?5 AND state = 'recovery_claimed'
           AND updated_at = ?7 AND ?7 < ?8 AND successor_run_id IS NULL",
        params![
            now,
            identity.run_id,
            identity.session_id,
            identity.provider_turn_id,
            identity.generation,
            cairn_db::watchdog_handover::RECOVERY_CLAIMANT_RESTARTED,
            claimed_at,
            boot_at,
        ],
    )
    .await
    .map(|changed| changed == 1)
}

/// Attach the successor a settled reconciliation launched to its already
/// terminalized lease.
///
/// The settled path terminalizes its lease inside the same transaction that
/// proves the watched turn was already over, which happens before any successor
/// process exists — so [`finish_watchdog_recovery`], which writes the successor
/// ids under a `recovery_claimed` lease, cannot be the one to record them.
/// Writing them here makes "this reconciliation has already been continued" a
/// durable fact on the ledger instead of something each caller has to remember,
/// and it is what [`sweep_stranded_watchdog_jobs`] reads to keep from resuming
/// the same reconciliation twice.
///
/// The host lifecycle sweeper consumes these durable successor references.
pub async fn record_recovery_successor(
    db: &LocalDb,
    identity: &WatchdogIdentity,
    successor_run_id: &str,
    successor_turn_id: Option<&str>,
    now: i64,
) -> DbResult<bool> {
    let identity = identity.clone();
    db.execute(
        "UPDATE codex_watchdog_leases
         SET successor_run_id = ?6, successor_turn_id = ?7, updated_at = ?1
         WHERE run_id = ?2 AND session_id = ?3 AND provider_turn_id = ?4
           AND generation = ?5 AND state = 'terminalized' AND successor_run_id IS NULL",
        params![
            now,
            identity.run_id,
            identity.session_id,
            identity.provider_turn_id,
            identity.generation,
            successor_run_id,
            successor_turn_id,
        ],
    )
    .await
    .map(|changed| changed == 1)
}

async fn cas_update(
    db: &LocalDb,
    identity: &WatchdogIdentity,
    sql: &'static str,
    now: i64,
    reason: Option<&str>,
) -> DbResult<bool> {
    let identity = identity.clone();
    let reason = reason.map(str::to_string);
    let changed = if let Some(reason) = reason {
        db.execute(
            sql,
            params![
                now,
                identity.run_id,
                identity.session_id,
                identity.provider_turn_id,
                identity.generation,
                reason,
            ],
        )
        .await?
    } else {
        db.execute(
            sql,
            params![
                now,
                identity.run_id,
                identity.session_id,
                identity.provider_turn_id,
                identity.generation,
            ],
        )
        .await?
    };
    Ok(changed == 1)
}

pub async fn reserve_watchdog_successor(
    db: &LocalDb,
    identity: &WatchdogIdentity,
    job_id: &str,
    since: i64,
    limit: i64,
    now: i64,
) -> DbResult<bool> {
    let identity = identity.clone();
    let job_id = job_id.to_string();
    db.write(move |conn| {
        // Cloned per invocation because `write` may retry: the closure is
        // `FnMut`, so an `async move` body that consumed the captures directly
        // could only ever run once.
        let identity = identity.clone();
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT COUNT(*) FROM codex_watchdog_lifecycle lifecycle
                     JOIN runs ON runs.id = lifecycle.run_id
                     WHERE runs.job_id = ?1 AND lifecycle.kind = 'successor_reserved'
                       AND lifecycle.created_at >= ?2",
                    params![job_id.as_str(), since],
                )
                .await?;
            let count = rows
                .next()
                .await?
                .ok_or_else(|| DbError::internal("watchdog reservation count missing"))?
                .i64(0)?;
            if count >= limit {
                return Ok(false);
            }
            insert_lifecycle_conn(
                conn,
                NewWatchdogLifecycle {
                    id: uuid::Uuid::new_v4().to_string(),
                    identity,
                    kind: WatchdogLifecycleKind::SuccessorReserved,
                    phase: None,
                    reason: Some("automatic_recovery_budget".into()),
                    details: Some(serde_json::json!({ "job_id": job_id })),
                    successor_run_id: None,
                    successor_turn_id: None,
                    created_at: now,
                },
            )
            .await?;
            Ok(true)
        })
    })
    .await
}

pub async fn append_watchdog_lifecycle(db: &LocalDb, event: NewWatchdogLifecycle) -> DbResult<()> {
    db.write(move |conn| {
        let event = event.clone();
        Box::pin(async move { insert_lifecycle_conn(conn, event).await })
    })
    .await
}

async fn insert_lifecycle_conn(
    conn: &TrackedConnection,
    event: NewWatchdogLifecycle,
) -> DbResult<()> {
    let details_json = event
        .details
        .map(|details| serde_json::to_string(&details))
        .transpose()
        .map_err(|error| DbError::internal(format!("watchdog lifecycle details: {error}")))?;
    conn.execute(
        "INSERT INTO codex_watchdog_lifecycle (
           id, run_id, session_id, provider_turn_id, generation, kind, phase, reason,
           details_json, successor_run_id, successor_turn_id, created_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
        params![
            event.id,
            event.identity.run_id,
            event.identity.session_id,
            event.identity.provider_turn_id,
            event.identity.generation,
            event.kind.as_str(),
            event.phase.map(WatchdogPhase::as_str),
            event.reason,
            details_json,
            event.successor_run_id,
            event.successor_turn_id,
            event.created_at
        ],
    )
    .await?;
    Ok(())
}

pub async fn list_watchdog_lifecycle(
    db: &LocalDb,
    identity: &WatchdogIdentity,
) -> DbResult<Vec<WatchdogLifecycle>> {
    let identity = identity.clone();
    db.query_all(
        "SELECT id, run_id, session_id, provider_turn_id, generation, kind, phase,
                reason, details_json, successor_run_id, successor_turn_id, created_at
         FROM codex_watchdog_lifecycle
         WHERE run_id = ?1 AND session_id = ?2 AND provider_turn_id = ?3 AND generation = ?4
         ORDER BY created_at, rowid",
        params![
            identity.run_id,
            identity.session_id,
            identity.provider_turn_id,
            identity.generation
        ],
        |row| {
            Ok(WatchdogLifecycle {
                id: row.text(0)?,
                identity: WatchdogIdentity {
                    run_id: row.text(1)?,
                    session_id: row.text(2)?,
                    provider_turn_id: row.text(3)?,
                    generation: row.text(4)?,
                },
                kind: WatchdogLifecycleKind::parse(row.text(5)?)?,
                phase: row.opt_text(6)?.map(WatchdogPhase::parse).transpose()?,
                reason: row.opt_text(7)?,
                details_json: row.opt_text(8)?,
                successor_run_id: row.opt_text(9)?,
                successor_turn_id: row.opt_text(10)?,
                created_at: row.i64(11)?,
            })
        },
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn migrated_db() -> LocalDb {
        let dir = tempfile::tempdir().unwrap().keep();
        let db = LocalDb::open_migrated_for_test(dir.join("watchdog.db"))
            .await
            .unwrap();
        db
    }

    async fn seed_identity(db: &LocalDb) -> WatchdogIdentity {
        // A chat session and its run: the ledger's parents, with no job tree.
        db.execute_batch(
            "INSERT INTO sessions (id, chat_id, backend, status, sequence, created_at, updated_at)
               VALUES ('session', 'chat', 'codex', 'open', 1, 1, 1);
             INSERT INTO runs (id, status, session_id, created_at, updated_at, start_mode)
               VALUES ('run', 'live', 'session', 1, 1, 'new');",
        )
        .await
        .unwrap();
        WatchdogIdentity {
            run_id: "run".into(),
            session_id: "session".into(),
            provider_turn_id: "provider-turn".into(),
            generation: "generation-a".into(),
        }
    }

    #[tokio::test]
    async fn the_settled_lease_backfill_closes_only_live_leases_on_ended_cairn_turns() {
        let db = migrated_db().await;
        seed_identity(&db).await;
        db.execute_batch(&format!(
            "{}
             INSERT INTO jobs (id, project_id, status, created_at, updated_at)
               VALUES ('job', 'project', 'running', 1, 1);
             UPDATE runs SET job_id = 'job' WHERE id = 'run';
             INSERT INTO turns (id, job_id, session_id, run_id, sequence, state, start_reason, created_at, updated_at)
               VALUES ('turn-complete', 'job', 'session', 'run', 1, 'complete', 'initial', 1, 1),
                      ('turn-claimed', 'job', 'session', 'run', 2, 'complete', 'initial', 1, 1),
                      ('turn-running', 'job', 'session', 'run', 3, 'running', 'initial', 1, 1);",
            cairn_db::storage::TEST_PROJECT_SQL
        ))
        .await
        .unwrap();
        // The last lease is a Codex one: its provider turn matches no Cairn turn.
        for turn in [
            "turn-complete",
            "turn-claimed",
            "turn-running",
            "provider-turn",
        ] {
            let armed = arm_watchdog(
                &db,
                NewWatchdogLease {
                    identity: WatchdogIdentity {
                        run_id: "run".into(),
                        session_id: "session".into(),
                        provider_turn_id: turn.into(),
                        generation: "generation".into(),
                    },
                    runner_boot_id: "boot".into(),
                    phase: WatchdogPhase::PostToolContinuation,
                    phase_deadline_at: 400,
                    now: 100,
                },
                format!("armed-{turn}"),
            )
            .await
            .unwrap();
            assert!(armed, "{turn}");
        }
        db.execute(
            "UPDATE codex_watchdog_leases SET state = 'recovery_claimed'
              WHERE provider_turn_id = 'turn-claimed'",
            (),
        )
        .await
        .unwrap();

        let backfill = cairn_db::storage::TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == "close_settled_watchdog_leases")
            .expect("the backfill migration is registered");
        db.execute_batch(backfill.sql()).await.unwrap();

        let leases = db
            .query_all(
                "SELECT provider_turn_id, state, COALESCE(terminal_reason, '')
                   FROM codex_watchdog_leases ORDER BY provider_turn_id",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
            )
            .await
            .unwrap();
        let leases: Vec<(&str, &str, &str)> = leases
            .iter()
            .map(|(turn, state, reason)| (turn.as_str(), state.as_str(), reason.as_str()))
            .collect();
        assert_eq!(
            leases,
            [
                ("provider-turn", "active", ""),
                ("turn-claimed", "recovery_claimed", ""),
                ("turn-complete", "disarmed", "turn_settled"),
                ("turn-running", "active", ""),
            ]
        );
        let closes = db
            .query_all(
                "SELECT provider_turn_id, details_json FROM codex_watchdog_lifecycle
                  WHERE kind = 'disarmed' AND reason = 'turn_settled'",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(closes.len(), 1, "{closes:?}");
        assert_eq!(closes[0].0, "turn-complete");
        assert!(closes[0].1.contains("cairn/9107"), "{closes:?}");
    }

    #[tokio::test]
    async fn the_codex_lease_backfill_closes_only_live_leases_on_runs_with_no_turn_in_flight() {
        let db = migrated_db().await;
        seed_identity(&db).await;
        db.execute_batch(&format!(
            "{}
             INSERT INTO jobs (id, project_id, status, created_at, updated_at)
               VALUES ('job', 'project', 'running', 1, 1);
             UPDATE runs SET job_id = 'job' WHERE id = 'run';
             INSERT INTO runs (id, job_id, status, session_id, created_at, updated_at, start_mode)
               VALUES ('run-busy', 'job', 'live', 'session', 1, 1, 'new');
             INSERT INTO turns (id, job_id, session_id, run_id, sequence, state, start_reason, created_at, updated_at)
               VALUES ('turn-done', 'job', 'session', 'run', 1, 'complete', 'initial', 1, 1),
                      ('turn-busy', 'job', 'session', 'run-busy', 2, 'running', 'initial', 1, 1);",
            cairn_db::storage::TEST_PROJECT_SQL
        ))
        .await
        .unwrap();
        // Codex leases name provider turns no `turns` row carries; the one
        // named for `turn-done` is a Cairn-turn lease and 0655's to judge.
        for (run, turn) in [
            ("run", "p-active"),
            ("run", "p-expired"),
            ("run", "p-claimed"),
            ("run", "turn-done"),
            ("run-busy", "p-busy"),
        ] {
            let armed = arm_watchdog(
                &db,
                NewWatchdogLease {
                    identity: WatchdogIdentity {
                        run_id: run.into(),
                        session_id: "session".into(),
                        provider_turn_id: turn.into(),
                        generation: "generation".into(),
                    },
                    runner_boot_id: "boot".into(),
                    phase: WatchdogPhase::PostToolContinuation,
                    phase_deadline_at: 400,
                    now: 100,
                },
                format!("armed-{run}-{turn}"),
            )
            .await
            .unwrap();
            assert!(armed, "{run}/{turn}");
        }
        db.execute_batch(
            "UPDATE codex_watchdog_leases SET state = 'expired' WHERE provider_turn_id = 'p-expired';
             UPDATE codex_watchdog_leases SET state = 'recovery_claimed' WHERE provider_turn_id = 'p-claimed';",
        )
        .await
        .unwrap();

        let backfill = cairn_db::storage::TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == "close_settled_codex_watchdog_leases")
            .expect("the backfill migration is registered");
        db.execute_batch(backfill.sql()).await.unwrap();

        let leases = db
            .query_all(
                "SELECT run_id || '/' || provider_turn_id, state, COALESCE(terminal_reason, '')
                   FROM codex_watchdog_leases ORDER BY run_id, provider_turn_id",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
            )
            .await
            .unwrap();
        let leases: Vec<(&str, &str, &str)> = leases
            .iter()
            .map(|(lease, state, reason)| (lease.as_str(), state.as_str(), reason.as_str()))
            .collect();
        assert_eq!(
            leases,
            [
                ("run/p-active", "disarmed", "turn_settled"),
                ("run/p-claimed", "recovery_claimed", ""),
                ("run/p-expired", "disarmed", "turn_settled"),
                ("run/turn-done", "active", ""),
                ("run-busy/p-busy", "active", ""),
            ]
        );
        let closes = db
            .query_all(
                "SELECT provider_turn_id FROM codex_watchdog_lifecycle
                  WHERE kind = 'disarmed' AND reason = 'turn_settled'
                    AND details_json LIKE '%cairn/9179%'
                  ORDER BY provider_turn_id",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(closes, ["p-active", "p-expired"]);
    }

    #[tokio::test]
    async fn every_typed_lifecycle_kind_and_phase_is_accepted_by_the_schema() {
        let db = migrated_db().await;
        let identity = seed_identity(&db).await;
        let kinds = [
            WatchdogLifecycleKind::Armed,
            WatchdogLifecycleKind::PhaseTransition,
            WatchdogLifecycleKind::Heartbeat,
            WatchdogLifecycleKind::Disarmed,
            WatchdogLifecycleKind::Expired,
            WatchdogLifecycleKind::WorkerPanicked,
            WatchdogLifecycleKind::WorkerExitedUnexpectedly,
            WatchdogLifecycleKind::RecoveryClaimed,
            WatchdogLifecycleKind::SuccessorReserved,
            WatchdogLifecycleKind::TerminalizationSucceeded,
            WatchdogLifecycleKind::TerminalizationFailed,
            WatchdogLifecycleKind::SuccessorStarted,
            WatchdogLifecycleKind::SuccessorFailed,
        ];
        let phases = [
            None,
            Some(WatchdogPhase::ProviderProgress),
            Some(WatchdogPhase::ToolOutstanding),
            Some(WatchdogPhase::PostToolContinuation),
        ];

        for (kind_index, kind) in kinds.into_iter().enumerate() {
            for (phase_index, phase) in phases.into_iter().enumerate() {
                append_watchdog_lifecycle(
                    &db,
                    NewWatchdogLifecycle {
                        id: format!("schema-kind-{kind_index}-phase-{phase_index}"),
                        identity: identity.clone(),
                        kind,
                        phase,
                        reason: None,
                        details: None,
                        successor_run_id: None,
                        successor_turn_id: None,
                        created_at: 100,
                    },
                )
                .await
                .unwrap_or_else(|error| {
                    panic!(
                        "schema rejected lifecycle kind {} with phase {:?}: {error}",
                        kind.as_str(),
                        phase
                    )
                });
            }
        }
    }

    #[tokio::test]
    async fn successor_reservation_is_persisted_and_bounded() {
        let db = migrated_db().await;
        let identity = seed_identity(&db).await;
        db.execute_batch(&format!(
            "{}
             INSERT INTO jobs (id, project_id, status, created_at, updated_at)
               VALUES ('job', 'project', 'running', 1, 1);
             UPDATE runs SET job_id = 'job' WHERE id = 'run';",
            cairn_db::storage::TEST_PROJECT_SQL
        ))
        .await
        .unwrap();

        for now in 100..103 {
            assert!(reserve_watchdog_successor(&db, &identity, "job", 0, 3, now)
                .await
                .unwrap());
        }
        assert!(
            !reserve_watchdog_successor(&db, &identity, "job", 0, 3, 103)
                .await
                .unwrap()
        );
        assert_eq!(
            list_watchdog_lifecycle(&db, &identity)
                .await
                .unwrap()
                .into_iter()
                .filter(|event| event.kind == WatchdogLifecycleKind::SuccessorReserved)
                .count(),
            3
        );
    }

    #[tokio::test]
    async fn stale_generation_and_duplicate_claim_lose_cas() {
        let db = migrated_db().await;
        let identity = seed_identity(&db).await;
        arm_watchdog(
            &db,
            NewWatchdogLease {
                identity: identity.clone(),
                runner_boot_id: "boot-a".into(),
                phase: WatchdogPhase::ProviderProgress,
                phase_deadline_at: 200,
                now: 100,
            },
            "event-armed".into(),
        )
        .await
        .unwrap();

        assert!(claim_watchdog_recovery(&db, &identity, 201).await.unwrap());
        assert!(!claim_watchdog_recovery(&db, &identity, 500).await.unwrap());
        assert!(claim_watchdog_recovery(&db, &identity, 501).await.unwrap());
        assert!(
            !finish_watchdog_recovery(&db, &identity, 201, false, "stale claimant", None, 502,)
                .await
                .unwrap()
        );
        assert!(!disarm_watchdog(&db, &identity, "late completion", 203)
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn delayed_claimant_is_not_authorized_for_recovery_side_effects_after_reclaim() {
        let db = migrated_db().await;
        let identity = seed_identity(&db).await;
        arm_watchdog(
            &db,
            NewWatchdogLease {
                identity: identity.clone(),
                runner_boot_id: "boot-a".into(),
                phase: WatchdogPhase::ProviderProgress,
                phase_deadline_at: 200,
                now: 100,
            },
            "event-armed".into(),
        )
        .await
        .unwrap();

        let delayed_claim_epoch = 201;
        assert!(claim_watchdog_recovery(&db, &identity, delayed_claim_epoch)
            .await
            .unwrap());
        assert!(
            owns_watchdog_recovery_claim(&db, &identity, delayed_claim_epoch)
                .await
                .unwrap()
        );

        let reclaimer_epoch = 501;
        assert!(claim_watchdog_recovery(&db, &identity, reclaimer_epoch)
            .await
            .unwrap());

        let mut terminalizations = 0;
        if owns_watchdog_recovery_claim(&db, &identity, delayed_claim_epoch)
            .await
            .unwrap()
        {
            terminalizations += 1;
        }

        assert_eq!(terminalizations, 0);
        assert!(
            owns_watchdog_recovery_claim(&db, &identity, reclaimer_epoch)
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn terminal_lease_can_be_rearmed_with_a_new_generation() {
        let db = migrated_db().await;
        let first = seed_identity(&db).await;
        assert!(arm_watchdog(
            &db,
            NewWatchdogLease {
                identity: first.clone(),
                runner_boot_id: "boot-a".into(),
                phase: WatchdogPhase::ProviderProgress,
                phase_deadline_at: 200,
                now: 100,
            },
            "event-first".into(),
        )
        .await
        .unwrap());
        assert!(disarm_watchdog(&db, &first, "completed", 150)
            .await
            .unwrap());

        let mut replacement = first.clone();
        replacement.generation = "generation-b".into();
        assert!(arm_watchdog(
            &db,
            NewWatchdogLease {
                identity: replacement.clone(),
                runner_boot_id: "boot-b".into(),
                phase: WatchdogPhase::PostToolContinuation,
                phase_deadline_at: 300,
                now: 200,
            },
            "event-replacement".into(),
        )
        .await
        .unwrap());

        let lease = get_watchdog_lease(&db, "run", "session", "provider-turn")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(lease.identity, replacement);
        assert_eq!(lease.state, WatchdogLeaseState::Active);
        assert_eq!(lease.phase, WatchdogPhase::PostToolContinuation);
        assert!(!heartbeat_watchdog(&db, &first, 250).await.unwrap());
        assert_eq!(list_watchdog_lifecycle(&db, &first).await.unwrap().len(), 1);
        assert_eq!(
            list_watchdog_lifecycle(&db, &replacement).await.unwrap()[0].kind,
            WatchdogLifecycleKind::Armed
        );
    }

    #[tokio::test]
    async fn reconciliation_read_requires_both_expired_deadline_and_stale_heartbeat() {
        let db = migrated_db().await;
        let identity = seed_identity(&db).await;
        arm_watchdog(
            &db,
            NewWatchdogLease {
                identity,
                runner_boot_id: "boot-a".into(),
                phase: WatchdogPhase::PostToolContinuation,
                phase_deadline_at: 200,
                now: 100,
            },
            "event-armed".into(),
        )
        .await
        .unwrap();

        assert!(list_reconcilable_watchdog_leases(&db, 201, 100)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            list_reconcilable_watchdog_leases(&db, 201, 101)
                .await
                .unwrap()
                .len(),
            1
        );
    }
    #[tokio::test]
    async fn open_lease_scan_includes_crashed_recovery_claims() {
        let db = migrated_db().await;
        let identity = seed_identity(&db).await;
        arm_watchdog(
            &db,
            NewWatchdogLease {
                identity: identity.clone(),
                runner_boot_id: "boot-a".into(),
                phase: WatchdogPhase::ProviderProgress,
                phase_deadline_at: 200,
                now: 100,
            },
            "event-armed".into(),
        )
        .await
        .unwrap();
        assert!(claim_watchdog_recovery(&db, &identity, 201).await.unwrap());

        assert_eq!(list_open_watchdog_leases(&db).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn codex_retry_renewal_fences_stale_expiry_and_replay() {
        let db = migrated_db().await;
        let identity = seed_identity(&db).await;
        assert!(arm_watchdog(
            &db,
            NewWatchdogLease {
                identity: identity.clone(),
                runner_boot_id: "boot".into(),
                phase: WatchdogPhase::ProviderProgress,
                phase_deadline_at: 400,
                now: 100,
            },
            "armed".into(),
        )
        .await
        .unwrap());

        let retry = WatchdogRetryRenewal {
            category: WatchdogRetryCategory::ServerOverloaded,
            ingress_sequence: 12,
            received_at: 101,
            deadline_at: 701,
            cap_at: 3701,
            phase: WatchdogPhase::ProviderProgress,
        };
        let mut stale = identity.clone();
        stale.generation = "old".into();
        assert!(!renew_watchdog_retry(&db, &stale, "cairn-turn", retry)
            .await
            .unwrap());
        assert!(renew_watchdog_retry(&db, &identity, "cairn-turn", retry)
            .await
            .unwrap());
        assert!(!renew_watchdog_retry(&db, &identity, "cairn-turn", retry)
            .await
            .unwrap());
        assert!(!expire_watchdog_at_deadline(&db, &identity, 701, Some(400))
            .await
            .unwrap());
        assert!(
            !claim_watchdog_recovery_at_deadline(&db, &identity, 701, Some(400))
                .await
                .unwrap()
        );
        assert!(!expire_watchdog_at_deadline(&db, &identity, 700, Some(701))
            .await
            .unwrap());

        let lease = get_watchdog_lease(&db, "run", "session", "provider-turn")
            .await
            .unwrap()
            .unwrap();
        assert!(!renew_watchdog_retry(
            &db,
            &identity,
            "different-turn",
            WatchdogRetryRenewal {
                ingress_sequence: 13,
                ..retry
            },
        )
        .await
        .unwrap());
        assert_eq!(lease.phase_deadline_at, 701);
        assert_eq!(lease.retry_expiry(), Some(WatchdogRetryExpiry::Overload));
        assert!(!refresh_watchdog_progress(
            &db,
            &identity,
            WatchdogPhase::ProviderProgress,
            750,
            450,
            450
        )
        .await
        .unwrap());
        assert!(
            end_watchdog_retry(&db, &identity, WatchdogPhase::ProviderProgress, 750, 450)
                .await
                .unwrap()
        );
        assert!(!renew_watchdog_retry(&db, &identity, "cairn-turn", retry)
            .await
            .unwrap());
        let lease = get_watchdog_lease(&db, "run", "session", "provider-turn")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(lease.retry_expiry(), None);
        assert_eq!(lease.phase_deadline_at, 750);
        assert!(
            claim_watchdog_recovery_at_deadline(&db, &identity, 750, Some(750))
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn progress_refresh_extends_deadline_without_a_phase_change() {
        let db = migrated_db().await;
        let identity = seed_identity(&db).await;
        arm_watchdog(
            &db,
            NewWatchdogLease {
                identity: identity.clone(),
                runner_boot_id: "boot-a".into(),
                phase: WatchdogPhase::ProviderProgress,
                phase_deadline_at: 200,
                now: 100,
            },
            "event-armed".into(),
        )
        .await
        .unwrap();

        assert!(refresh_watchdog_progress(
            &db,
            &identity,
            WatchdogPhase::ProviderProgress,
            260,
            160,
            160,
        )
        .await
        .unwrap());
        let lease = get_watchdog_lease(&db, "run", "session", "provider-turn")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(lease.phase_deadline_at, 260);
        assert_eq!(lease.last_provider_progress_at, 160);
    }

    /// A thousand provider events inside one second, against the shortest
    /// phase, write the lease a handful of times and never let the stored
    /// deadline's lead fall under the margin.
    #[tokio::test]
    async fn a_second_of_provider_events_writes_the_lease_a_handful_of_times() {
        let db = migrated_db().await;
        let identity = seed_identity(&db).await;
        let phase = WatchdogPhase::PostToolContinuation;
        arm_watchdog(
            &db,
            NewWatchdogLease {
                identity: identity.clone(),
                runner_boot_id: "boot-a".into(),
                phase,
                phase_deadline_at: 1_000 + WATCHDOG_SHORTEST_PHASE_SECS,
                now: 1_000,
            },
            "event-armed".into(),
        )
        .await
        .unwrap();

        let mut writer = WatchdogProgressWriter::default();
        let mut writes = 0;
        for event in 0..1_000 {
            // Whole-second wall clock: the second ticks over mid-burst.
            let now = 1_000 + i64::from(event >= 500);
            let deadline = now + WATCHDOG_SHORTEST_PHASE_SECS;
            if let Some(outcome) = writer.refresh(&identity, phase, deadline, now, || {
                writes += 1;
                Ok::<_, DbError>(true)
            }) {
                outcome.unwrap();
                assert!(
                    refresh_watchdog_progress(&db, &identity, phase, deadline, now, now)
                        .await
                        .unwrap()
                );
            }
            let lease = get_watchdog_lease(&db, "run", "session", "provider-turn")
                .await
                .unwrap()
                .unwrap();
            assert!(
                lease.phase_deadline_at - now >= WATCHDOG_PROGRESS_DEADLINE_MARGIN_SECS,
                "event {event}: stored deadline {} leads now {now} by less than the margin",
                lease.phase_deadline_at
            );
        }
        assert!(writes <= 2, "{writes} durable writes for 1,000 events");
    }

    /// The before/after count for one synthetic stream: a lease receiving 41
    /// progress events a second for ten minutes, the measured worst row.
    #[test]
    fn ten_minutes_of_streaming_coalesce_to_one_write_per_interval() {
        let identity = WatchdogIdentity {
            run_id: "run".into(),
            session_id: "session".into(),
            provider_turn_id: "provider-turn".into(),
            generation: "generation-a".into(),
        };
        let timeout = 300;
        let mut writer = WatchdogProgressWriter::default();
        let (mut events, mut writes) = (0, 0);
        for now in 0..600 {
            for _ in 0..41 {
                events += 1;
                writer.refresh(
                    &identity,
                    WatchdogPhase::ProviderProgress,
                    now + timeout,
                    now,
                    || {
                        writes += 1;
                        Ok::<_, ()>(true)
                    },
                );
            }
        }
        assert_eq!(events, 24_600);
        // One first write, then one every interval: 0, 13, ..., 598.
        assert_eq!(writes, 1 + 599 / WATCHDOG_PROGRESS_WRITE_INTERVAL_SECS);
    }

    #[test]
    fn phase_change_and_earlier_deadline_write_at_once_and_unchanged_rows_never() {
        let identity = WatchdogIdentity {
            run_id: "run".into(),
            session_id: "session".into(),
            provider_turn_id: "provider-turn".into(),
            generation: "generation-a".into(),
        };
        let mut writer = WatchdogProgressWriter::default();
        let ok = || Ok::<_, ()>(true);
        assert!(writer
            .refresh(&identity, WatchdogPhase::ProviderProgress, 400, 100, ok)
            .is_some());
        // Unchanged, however long after.
        assert!(!writer.is_due(&identity, WatchdogPhase::ProviderProgress, 400, 300));
        // A phase change, a second later.
        assert!(writer.is_due(&identity, WatchdogPhase::PostToolContinuation, 146, 101));
        // An earlier deadline in the same phase.
        assert!(writer.is_due(&identity, WatchdogPhase::ProviderProgress, 399, 101));
        // A later deadline inside the interval is coalesced.
        assert!(!writer.is_due(&identity, WatchdogPhase::ProviderProgress, 401, 101));
        // A new generation is always written.
        let mut successor = identity.clone();
        successor.generation = "generation-b".into();
        assert!(writer.is_due(&successor, WatchdogPhase::ProviderProgress, 400, 100));
        // A failed write is retried on the next call.
        writer.refresh(
            &successor,
            WatchdogPhase::ProviderProgress,
            401,
            101,
            || Err::<bool, ()>(()),
        );
        assert!(writer.is_due(&successor, WatchdogPhase::ProviderProgress, 401, 101));
    }
}
