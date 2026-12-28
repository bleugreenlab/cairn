use crate::fleet::DispatchFleetInternal as _;
#[cfg(test)]
use crate::fleet::TestingFleetExt as _;
use cairn_db::turso::params;

use super::records::CommitLanding;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DetachedState {
    Parked,
    Running,
    Settled,
    Lost,
}

impl DetachedState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Parked => "parked",
            Self::Running => "running",
            Self::Settled => "settled",
            Self::Lost => "lost",
        }
    }

    fn parse(raw: &str) -> Self {
        match raw {
            "parked" => Self::Parked,
            "settled" => Self::Settled,
            "lost" => Self::Lost,
            _ => Self::Running,
        }
    }
}

#[derive(Clone, Debug)]
pub struct DetachedBatch {
    pub request_id: String,
    pub job_id: String,
    pub run_id: String,
    pub label: Option<String>,
    pub identity: Option<String>,
    pub commits: bool,
    pub holds_branch: bool,
    pub state: DetachedState,
    pub verdict: Option<String>,
    pub output: Option<String>,
    pub commit_id: Option<String>,
    pub reason: String,
    pub lost_evidence: Option<String>,
    pub created_ms: i64,
    pub settled_ms: Option<i64>,
    pub notified_ms: Option<i64>,
    pub settlement: Option<super::PersistedSettlement>,
    pub waiting_on: Option<String>,
    pub late_report: Option<LateReport>,
    pub published_ms: Option<i64>,
    pub notice_undeliverable: Option<UndeliverableNotice>,
    pub number: Option<BatchNumber>,
    pub owner_home: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UndeliverableNotice {
    pub at_ms: i64,
    pub reason: String,
}

impl DetachedBatch {
    pub fn handle(&self) -> String {
        batch_handle(self.owner_home.as_deref(), self.number, &self.request_id)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LateReport {
    pub(crate) verdict: String,
    #[doc(hidden)]
    pub machine: String,
    pub(crate) received_ms: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub(crate) compile_footer: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[doc(hidden)]
    pub commit: Option<String>,
    #[serde(default, skip_serializing_if = "CommitLanding::is_not_landed")]
    pub(crate) landing: CommitLanding,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) checkout_settlement: Option<cairn_common::executor_protocol::CheckoutSettlement>,
}

const COLUMNS: &str = "request_id,job_id,run_id,label,identity,commits,holds_branch,state,verdict,output,commit_id,reason,lost_evidence,created_ms,settled_ms,notified_ms,settlement_json,waiting_on,late_report";

const SELECT_COLUMNS: &str = "request_id,job_id,run_id,label,identity,commits,holds_branch,state,verdict,output,commit_id,reason,lost_evidence,created_ms,settled_ms,notified_ms,settlement_json,waiting_on,late_report,(SELECT r.number FROM run_batch_requests r WHERE r.request_id=run_batch_detached.request_id),published_ms,notice_undeliverable_ms,notice_undeliverable_reason,(SELECT r.call_number FROM run_batch_requests r WHERE r.request_id=run_batch_detached.request_id)";

fn from_row(row: &cairn_db::turso::Row) -> DbResult<DetachedBatch> {
    let published_ms = row.opt_i64(20)?;
    Ok(DetachedBatch {
        request_id: row.text(0)?,
        job_id: row.text(1)?,
        run_id: row.text(2)?,
        label: row.opt_text(3)?,
        identity: row.opt_text(4)?,
        commits: row.i64(5)? != 0,
        // WHY: Legacy cached hold bits are not authority, including for commitless home batches.
        holds_branch: crate::runs::durable_suspend::run_batch_holds_branch(row.i64(5)? != 0, false)
            && published_ms.is_none()
            && DetachedState::parse(&row.text(7)?) == DetachedState::Running,
        state: DetachedState::parse(&row.text(7)?),
        verdict: row.opt_text(8)?,
        output: row.opt_text(9)?,
        commit_id: row.opt_text(10)?,
        reason: row.text(11)?,
        lost_evidence: row.opt_text(12)?,
        created_ms: row.i64(13)?,
        settled_ms: row.opt_i64(14)?,
        notified_ms: row.opt_i64(15)?,
        // WHY: An unreadable settlement must remain settleable, without attempting to publish its commit.
        settlement: row
            .opt_text(16)?
            .and_then(|json| serde_json::from_str(&json).ok()),
        waiting_on: row.opt_text(17)?,
        late_report: row
            .opt_text(18)?
            .and_then(|json| serde_json::from_str(&json).ok()),
        number: BatchNumber::of(row.opt_i64(23)?, row.opt_i64(19)?),
        published_ms,
        notice_undeliverable: match (row.opt_i64(21)?, row.opt_text(22)?) {
            (Some(at_ms), Some(reason)) => Some(UndeliverableNotice { at_ms, reason }),
            _ => None,
        },
        owner_home: None,
    })
}

async fn with_owner_homes(db: &LocalDb, mut batches: Vec<DetachedBatch>) -> Vec<DetachedBatch> {
    let mut homes: std::collections::HashMap<String, Option<String>> = Default::default();
    for batch in &mut batches {
        if !homes.contains_key(&batch.job_id) {
            let home = cairn_core_base::jobs::queries::home_uri_for_job(db, &batch.job_id)
                .await
                .ok()
                .flatten();
            homes.insert(batch.job_id.clone(), home);
        }
        batch.owner_home = homes[&batch.job_id].clone();
    }
    batches
}

static LIVE_RESOLVERS: std::sync::LazyLock<std::sync::Mutex<std::collections::HashSet<String>>> =
    std::sync::LazyLock::new(Default::default);

pub struct LiveResolver(String);

impl LiveResolver {
    pub fn claim(request_id: &str) -> Self {
        LIVE_RESOLVERS
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(request_id.to_string());
        Self(request_id.to_string())
    }
}

impl Drop for LiveResolver {
    fn drop(&mut self) {
        LIVE_RESOLVERS
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.0);
    }
}

static LIVE_BATCHES: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, std::sync::Arc<super::BatchControl>>>,
> = std::sync::LazyLock::new(Default::default);

pub struct LiveBatch(String);

impl LiveBatch {
    pub fn claim(control: &std::sync::Arc<super::BatchControl>) -> Self {
        let request_id = control.request_id.clone();
        LIVE_BATCHES
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(request_id.clone(), control.clone());
        PLACED_HERE
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(request_id.clone());
        Self(request_id)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn claim_for_test(request_id: &str) -> Self {
        Self::claim(&super::BatchControl::with_request_id(request_id, false))
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn begin_settling_for_test(&self) {
        assert!(live_control(&self.0).unwrap().begin_settling());
    }
}

pub fn live_control(request_id: &str) -> Option<std::sync::Arc<super::BatchControl>> {
    LIVE_BATCHES
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get(request_id)
        .cloned()
}

pub(crate) struct OwnedLiveBatch {
    pub(crate) request_id: String,
    pub(crate) job_id: String,
    pub(crate) commits: bool,
}

pub(crate) fn live_owned_batches() -> Vec<OwnedLiveBatch> {
    LIVE_BATCHES
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .iter()
        .filter_map(|(id, control)| {
            control.owner().map(|owner| OwnedLiveBatch {
                request_id: id.clone(),
                job_id: owner.job_id,
                commits: control.commits,
            })
        })
        .collect()
}

pub(crate) fn live_environment_owners() -> Vec<(String, BatchOwner)> {
    LIVE_BATCHES
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .iter()
        .filter(|(_, control)| control.holds_branch())
        .filter_map(|(id, control)| control.owner().map(|owner| (id.clone(), owner)))
        .collect()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchOwner {
    pub job_id: String,
    pub home: Option<String>,
}

pub fn live_number(request_id: &str) -> Option<BatchNumber> {
    live_control(request_id)?.ledger.number()
}

pub fn live_owner(request_id: &str) -> Option<BatchOwner> {
    live_control(request_id)?.owner()
}

pub fn live_progress(orch: &Orchestrator, request_id: &str) -> Option<BatchProgress> {
    orch.fleet
        .observed_home_checkout(request_id)
        .map(|(on, finishing)| BatchProgress::JobEnvironmentCheckout { on, finishing })
        .or_else(|| live_control(request_id).map(|control| control.progress(&orch.fleet)))
        .or_else(|| {
            orch.fleet
                .observed_publication(request_id)
                .map(BatchProgress::from)
        })
        .or_else(|| {
            orch.fleet
                .observed_preparation(request_id)
                .map(|(on, preparation)| BatchProgress::Preparing { on, preparation })
        })
}

pub fn live_publication(request_id: &str) -> Option<BatchProgress> {
    live_control(request_id)?.publication_progress()
}

pub fn note_publishing(request_id: &str, observed: &crate::fleet::ObservedPublication) {
    if let Some(control) = live_control(request_id) {
        control.note_publishing(observed);
    }
}

pub async fn record_publication_cancel(
    db: &LocalDb,
    request_id: &str,
    by: &str,
) -> Result<(), String> {
    let note = format!(
        "{LATE_CANCEL_LEAD}; left to publish (by {by}, at {})",
        chrono::Utc::now().format("%H:%M UTC")
    );
    if let Some(control) = live_control(request_id) {
        control.record_late_cancel(by, note.clone());
    }
    let recorded = note_on_settlement(db, request_id, SettlementNote::LateCancel(note.clone()))
        .await
        .map_err(|error| format!("record late cancel: {error}"))?;
    if recorded == 0 {
        log::info!("run batch {request_id}: {note}; no new durable note recorded (already noted, sealed, or no settlement record)");
    }
    Ok(())
}

pub(crate) async fn record_cancel(
    db: &LocalDb,
    request_id: &str,
    cancel: &super::DurableCancel,
) -> Result<(), String> {
    note_on_settlement(db, request_id, SettlementNote::Cancelled(cancel.clone()))
        .await
        .map(|_| ())
        .map_err(|error| format!("record cancel: {error}"))
}

const LATE_CANCEL_LEAD: &str = "cancel arrived after its commands finished";

#[derive(Clone, Debug)]
pub(crate) enum SettlementNote {
    LateCancel(String),
    Cancelled(super::DurableCancel),
}

impl SettlementNote {
    fn apply(&self, settlement: &mut super::PersistedSettlement) -> bool {
        match self {
            Self::LateCancel(note) if settlement.late_cancel.is_none() => {
                settlement.late_cancel = Some(note.clone());
                true
            }
            Self::Cancelled(cancel) if settlement.cancelled.is_none() => {
                settlement.cancelled = Some(cancel.clone());
                true
            }
            _ => false,
        }
    }
}

const LATE_CANCEL_CLOSED_SQL: &str = "SELECT 1 FROM run_batch_adopted_outcomes WHERE request_id=?1 AND state IN ('published','delivered') LIMIT 1";

const CANCELLED_CLOSED_SQL: &str =
    "SELECT 1 FROM run_batch_adopted_outcomes WHERE request_id=?1 LIMIT 1";

const LATE_CANCEL_ROW_SQL: &str = "UPDATE run_batch_detached SET reason=reason || char(10) || ?2,
     settlement_json=CASE WHEN json_type(settlement_json)='object' THEN json_set(settlement_json,'$.late_cancel',?2) ELSE settlement_json END
     WHERE request_id=?1 AND state IN ('parked','running')
       AND CASE WHEN json_type(settlement_json)='object' THEN json_extract(settlement_json,'$.late_cancel') IS NULL ELSE instr(reason,?3)=0 END";

const CANCELLED_ROW_SQL: &str =
    "UPDATE run_batch_detached SET settlement_json=json_set(settlement_json,'$.cancelled',json(?2))
     WHERE request_id=?1 AND state IN ('parked','running')
       AND json_type(settlement_json)='object'
       AND json_extract(settlement_json,'$.cancelled') IS NULL";

// WHY: Cancel provenance and the adopted seal serialize through the store: the seal either includes the note or closes it out.
pub(crate) async fn note_on_settlement(
    db: &LocalDb,
    request_id: &str,
    note: SettlementNote,
) -> DbResult<u64> {
    use crate::runs::durable_suspend::{self, Condition, ConditionColumns};
    let request_id = request_id.to_owned();
    db.write(move |c| {
        let (request_id, note) = (request_id.clone(), note.clone());
        Box::pin(async move {
            let closed = match note {
                SettlementNote::LateCancel(_) => LATE_CANCEL_CLOSED_SQL,
                SettlementNote::Cancelled(_) => CANCELLED_CLOSED_SQL,
            };
            let mut rows = c.query(closed, params![request_id.as_str()]).await?;
            if rows.next().await?.is_some() {
                return Ok(0);
            }
            drop(rows);
            let mut written = 0;
            if let Some(mut wait) =
                durable_suspend::active_run_batch_wait_conn(c, &request_id).await?
            {
                if let Condition::RunBatch {
                    settlement: Some(settlement),
                    ..
                } = &mut wait.condition
                {
                    if note.apply(settlement) {
                        let columns = ConditionColumns::of(&wait.condition, wait.deadline)
                            .map_err(cairn_core_base::storage::DbError::internal)?;
                        if durable_suspend::store_columns_conn(c, &wait.id, &columns, wait.deadline)
                            .await?
                        {
                            written += 1;
                        }
                    }
                }
            }
            written += match &note {
                SettlementNote::LateCancel(text) => {
                    c.execute(
                        LATE_CANCEL_ROW_SQL,
                        params![request_id.as_str(), text.as_str(), LATE_CANCEL_LEAD],
                    )
                    .await?
                }
                SettlementNote::Cancelled(cancel) => {
                    let json = serde_json::to_string(cancel).map_err(|error| {
                        cairn_core_base::storage::DbError::internal(error.to_string())
                    })?;
                    c.execute(
                        CANCELLED_ROW_SQL,
                        params![request_id.as_str(), json.as_str()],
                    )
                    .await?
                }
            };
            Ok(written)
        })
    })
    .await
}

pub fn call_notes(request_id: Option<&str>) -> Vec<String> {
    request_id
        .and_then(live_control)
        .and_then(|control| control.call_notes.get().cloned())
        .unwrap_or_default()
}

pub fn note_item_started(request_id: &str, index: usize) {
    if let Some(control) = live_control(request_id) {
        control.item_started(index, chrono::Utc::now().timestamp_millis());
    }
}

pub fn note_item_finished(request_id: &str, index: usize, succeeded: bool) {
    if let Some(control) = live_control(request_id) {
        control.item_finished(index, succeeded);
    }
}

pub fn note_item_progress(request_id: &str, index: usize, line: String) {
    if let Some(control) = live_control(request_id) {
        control.item_progress(index, line);
    }
}

const PROGRESS_HEADER_CHARS: usize = 80;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BatchProgress {
    Queued {
        waiting: String,
    },
    Running {
        index: usize,
        total: usize,
        header: String,
        since_ms: i64,
        note: Option<String>,
    },
    Parallel {
        running: usize,
        total: usize,
        since_ms: i64,
        note: Option<(usize, String)>,
    },
    Preparing {
        on: String,
        preparation: cairn_common::executor_protocol::PreparingCellRequest,
    },
    JobEnvironmentCheckout {
        on: String,
        finishing: cairn_common::executor_protocol::FinishingCellRequest,
    },
    Placed {
        on: String,
    },
    InRunner,
    Settling,
    Publishing {
        delta_bytes: Option<u64>,
        since_ms: i64,
    },
    AwaitingWriteChecks {
        since_ms: i64,
    },
}

impl BatchProgress {
    pub fn stage(&self) -> String {
        match self {
            Self::Queued { waiting } => format!("admission ({waiting})"),
            Self::Running { .. } | Self::Parallel { .. } => "running".to_string(),
            Self::Preparing { on, preparation } => {
                format!("preparing on {on} ({})", preparation.phase.describe())
            }
            Self::JobEnvironmentCheckout { .. } => {
                "finishing its job environment's checkout".into()
            }
            Self::Placed { on } => format!("placed on {on}"),
            Self::InRunner => "received".to_string(),
            Self::Settling | Self::Publishing { .. } => "publishing".to_string(),
            Self::AwaitingWriteChecks { .. } => "published, awaiting write checks".to_string(),
        }
    }
}

impl From<crate::fleet::ObservedPublication> for BatchProgress {
    fn from(observed: crate::fleet::ObservedPublication) -> Self {
        Self::Publishing {
            delta_bytes: observed.delta_bytes,
            since_ms: observed.since_ms,
        }
    }
}

impl BatchProgress {
    pub fn describe(&self, now_ms: i64) -> String {
        let elapsed = |since: i64| {
            cairn_core_base::duration::human_duration(now_ms.saturating_sub(since).max(0) as u64)
        };
        match self {
            Self::Queued { waiting } => format!("queued for a machine: {waiting}"),
            Self::Running {
                index,
                total,
                header,
                since_ms,
                note,
            } => {
                let mut quoted: String = header.chars().take(PROGRESS_HEADER_CHARS).collect();
                if header.chars().count() > PROGRESS_HEADER_CHARS {
                    quoted.push('…');
                }
                let reported = note
                    .as_ref()
                    .map(|note| format!("; its server last reported \"{note}\""))
                    .unwrap_or_default();
                format!(
                    "now running item {} of {total} (`{quoted}`) for {}{reported}",
                    index + 1,
                    elapsed(*since_ms)
                )
            }
            Self::Parallel {
                running,
                total,
                since_ms,
                note,
            } => {
                let reported = note
                    .as_ref()
                    .map(|(index, note)| format!("; item {} last reported \"{note}\"", index + 1))
                    .unwrap_or_default();
                format!(
                    "now running {running} of its {total} items in parallel, the first for {}{reported}",
                    elapsed(*since_ms)
                )
            }
            Self::Preparing { on, preparation } => describe_preparation(on, preparation, now_ms),
            Self::JobEnvironmentCheckout { on, finishing } => {
                let since_ms = finishing.phase_since_unix_ms as i64;
                let since = chrono::DateTime::from_timestamp_millis(since_ms)
                    .map(|time| time.format("%H:%M:%S UTC").to_string())
                    .unwrap_or_else(|| "unknown".into());
                format!(
                    "the batch has stopped; its job environment is finishing a checkout move in cell `{}` on `{on}` since {since} ({}), holding the environment until the move ends",
                    finishing.cell_id,
                    elapsed(since_ms)
                )
            }
            Self::Placed { on } => {
                format!("placed on `{on}`; it has not reported per-item progress")
            }
            Self::InRunner => {
                "between placement attempts; no machine holds it right now".to_string()
            }
            Self::Publishing {
                delta_bytes,
                since_ms,
            } => {
                let since = chrono::DateTime::from_timestamp_millis(*since_ms)
                    .map(|time| time.format("%H:%M").to_string())
                    .unwrap_or_else(|| "unknown".into());
                match delta_bytes {
                    Some(bytes) => format!(
                        "publishing result (delta upload {:.1} MB, since {since})",
                        *bytes as f64 / 1_000_000.0
                    ),
                    None => format!("publishing result (since {since})"),
                }
            }
            Self::Settling => {
                "publishing its result now; a commit it carries is being written".to_string()
            }
            Self::AwaitingWriteChecks { since_ms } => published_phrase(*since_ms),
        }
    }
}

fn published_phrase(since_ms: i64) -> String {
    let since = chrono::DateTime::from_timestamp_millis(since_ms)
        .map(|time| time.format("%H:%M:%S UTC").to_string())
        .unwrap_or_else(|| "unknown".into());
    format!("published its result at {since} and holds no branch; its call is waiting for the write checks its commit fired")
}

const PREPARATION_DETAIL_CHARS: usize = 200;

fn describe_preparation(
    on: &str,
    preparation: &cairn_common::executor_protocol::PreparingCellRequest,
    now_ms: i64,
) -> String {
    use cairn_common::executor_protocol::PreparationPhase;
    let elapsed = |since: u64| {
        cairn_core_base::duration::human_duration(now_ms.saturating_sub(since as i64).max(0) as u64)
    };
    let since = chrono::DateTime::from_timestamp_millis(preparation.preparing_since_unix_ms as i64)
        .map(|time| time.format("%H:%M:%S UTC").to_string())
        .unwrap_or_else(|| "an unknown time".into());
    let cell = preparation
        .cell_id
        .as_ref()
        .map(|cell| format!(" in cell `{cell}`"))
        .unwrap_or_default();
    let detail = preparation
        .detail
        .as_deref()
        .filter(|detail| !detail.is_empty())
        .map(|detail| {
            let mut quoted: String = detail.chars().take(PREPARATION_DETAIL_CHARS).collect();
            if detail.chars().count() > PREPARATION_DETAIL_CHARS {
                quoted.push('…');
            }
            match preparation.phase {
                PreparationPhase::Setup => format!(" (`{quoted}`)"),
                _ => format!(": {quoted}"),
            }
        })
        .unwrap_or_default();
    format!(
        "preparing on `{on}` since {since} ({}); no command has started: {}{cell}{detail}, for {}",
        elapsed(preparation.preparing_since_unix_ms),
        preparation.phase.describe(),
        elapsed(preparation.phase_since_unix_ms),
    )
}

static PLACED_HERE: std::sync::LazyLock<std::sync::Mutex<std::collections::HashSet<String>>> =
    std::sync::LazyLock::new(Default::default);

pub(crate) fn placed_here(request_id: &str) -> bool {
    PLACED_HERE
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .contains(request_id)
}

impl Drop for LiveBatch {
    fn drop(&mut self) {
        LIVE_BATCHES
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.0);
    }
}

pub fn batch_is_live(orch: &Orchestrator, request_id: &str) -> bool {
    LIVE_BATCHES
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .contains_key(request_id)
        || orch.is_cell_request_in_flight(request_id)
}

pub(crate) fn has_live_resolver(request_id: &str) -> bool {
    LIVE_RESOLVERS
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .contains(request_id)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LiveState {
    Publishing { phase: String },
    Published { since_ms: i64 },
    Parked { waiting: String },
    Preparing { on: String },
    Placed { on: String },
    Unplaced { wait: String },
    InRunner,
    Awaiting { machines: Vec<String> },
    Untracked,
}

fn machines_phrase(machines: &[String]) -> String {
    if machines.is_empty() {
        return "a machine".to_string();
    }
    machines
        .iter()
        .map(|machine| format!("`{machine}`"))
        .collect::<Vec<_>>()
        .join(", ")
}

impl LiveState {
    fn headline(&self) -> String {
        match self {
            Self::Publishing { phase } => phase.clone(),
            Self::Published { .. } => {
                "published; its call is waiting for its write checks".to_string()
            }
            Self::Parked { waiting } => format!("parked, {waiting}"),
            Self::Preparing { on } => format!("preparing on `{on}`"),
            Self::Placed { on } => format!("running on `{on}`"),
            Self::Unplaced { .. } => "queued, not yet placed on any machine".to_string(),
            Self::InRunner => "in this runner, held by no machine right now".to_string(),
            Self::Awaiting { machines } => {
                format!("waiting for {} to report", machines_phrase(machines))
            }
            Self::Untracked => "running".to_string(),
        }
    }

    pub fn sentence(&self) -> String {
        match self {
            Self::Parked { waiting } => format!("it has not started: it is {waiting}, and it holds no branch until a machine has it"),
            Self::Publishing { phase } => format!("it is {phase}; its branch releases when the result settles"),
            Self::Published { since_ms } => format!(
                "it {}. Its result returns on that call; writers on its branch are not held by it",
                published_phrase(*since_ms)
            ),
            Self::Preparing { on } => format!("`{on}` is preparing it; none of its commands has started yet"),
            Self::Placed { on } => format!("it is running on `{on}`"),
            Self::Unplaced { wait } => format!("no machine has taken it: it is {wait}"),
            Self::InRunner => "it is between placement attempts or publishing its result; no machine holds it right now".to_string(),
            Self::Awaiting { machines } => format!(
                "this runner holds no task for it, and {}, which could hold it, has not reported since Cairn restarted. It settles from that report; cancelling it settles it as lost now and releases its branch",
                machines_phrase(machines)
            ),
            Self::Untracked => "this runner holds no task for it, so it settles from its machine's own report or from evidence that it cannot report".to_string(),
        }
    }
}

pub fn live_state(orch: &Orchestrator, batch: &DetachedBatch) -> LiveState {
    let request_id = batch.request_id.as_str();
    if let Some(since_ms) = batch.published_ms {
        return LiveState::Published { since_ms };
    }
    if let Some(progress) = live_publication(request_id).or_else(|| {
        orch.fleet
            .observed_publication(request_id)
            .map(BatchProgress::from)
    }) {
        return LiveState::Publishing {
            phase: progress.describe(chrono::Utc::now().timestamp_millis()),
        };
    }
    if batch.state == DetachedState::Parked {
        return LiveState::Parked {
            waiting: batch
                .waiting_on
                .clone()
                .unwrap_or_else(|| "waiting to be placed".to_string()),
        };
    }
    match orch.fleet.cell_standing(request_id) {
        Some(cairn_fleet::execution_lifetime::CellStanding::Preparing { on, .. }) => {
            return LiveState::Preparing { on }
        }
        Some(cairn_fleet::execution_lifetime::CellStanding::Placed { on, .. }) => {
            return LiveState::Placed { on }
        }
        Some(cairn_fleet::execution_lifetime::CellStanding::Unplaced { wait, .. }) => {
            return LiveState::Unplaced { wait }
        }
        None => {}
    }
    if batch_is_live(orch, request_id) {
        return LiveState::InRunner;
    }
    let holder = batch
        .settlement
        .as_ref()
        .and_then(|settlement| settlement.placed_on.as_ref())
        .map(|placed| placed.executor_id.as_str());
    match orch.fleet.request_report(request_id, holder) {
        cairn_fleet::execution_lifetime::RequestReport::Held { executor_id } => LiveState::Placed {
            on: orch.fleet.executor_name_for_text(&executor_id),
        },
        cairn_fleet::execution_lifetime::RequestReport::Unknown { awaiting } => {
            LiveState::Awaiting { machines: awaiting }
        }
        _ => LiveState::Untracked,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Holder {
    Machine {
        placed: super::PlacedOn,
        claimed_ms: Option<i64>,
        delivered_ms: Option<i64>,
    },
    NeverClaimed {
        incarnation: String,
        last_state: String,
        last_ms: i64,
    },
    Unrecorded,
}

impl Holder {
    pub(crate) fn executor_id(&self) -> Option<&str> {
        match self {
            Self::Machine { placed, .. } => Some(placed.executor_id.as_str()),
            _ => None,
        }
    }

    pub(crate) fn placed(&self) -> Option<&super::PlacedOn> {
        match self {
            Self::Machine { placed, .. } => Some(placed),
            _ => None,
        }
    }
}

struct JournalRow {
    entry_id: String,
    state: String,
    executor_id: Option<String>,
    incarnation: String,
    created_ms: i64,
}

pub async fn holder_of(
    orch: &Orchestrator,
    request_id: &str,
    placed_on: Option<&super::PlacedOn>,
) -> Result<Holder, String> {
    let local = &orch.db.local;
    let rows = local
        .query_all(
            "SELECT entry_id,state,executor_id,runner_incarnation,created_at FROM execution_queue INDEXED BY idx_execution_queue_request WHERE request_id=?1 ORDER BY created_at,sequence",
            params![request_id.to_string()],
            |row| {
                Ok(JournalRow {
                    entry_id: row.text(0)?,
                    state: row.text(1)?,
                    executor_id: row.opt_text(2)?,
                    incarnation: row.text(3)?,
                    created_ms: row.i64(4)?,
                })
            },
        )
        .await
        .map_err(|error| format!("read the queue journal of request {request_id}: {error}"))?;
    let closed = |incarnation: String| async move {
        local
            .query_opt_text(
                "SELECT runner_incarnation FROM execution_queue_closed_incarnations WHERE runner_incarnation=?1",
                (incarnation,),
            )
            .await
            .map(|found| found.is_some())
            .map_err(|error| format!("read which runners have ended: {error}"))
    };
    let claim = rows.iter().rev().find(|row| row.state == "claimed");
    let placed = match (placed_on, claim) {
        (Some(placed), _) => Some(placed.clone()),
        (None, Some(claim)) => claim
            .executor_id
            .as_ref()
            .map(|executor_id| super::PlacedOn {
                name: orch.fleet.executor_name_for_text(executor_id),
                executor_id: executor_id.clone(),
            }),
        (None, None) => None,
    };
    if let Some(placed) = placed {
        let claim = claim.filter(|claim| claim.executor_id.as_deref() == Some(&placed.executor_id));
        let mut delivered_ms = None;
        if let Some(claim) = claim {
            let completed = rows.iter().find(|row| {
                row.entry_id == claim.entry_id
                    && row.state == "completed"
                    && row.created_ms >= claim.created_ms
            });
            if let Some(completed) = completed {
                if closed(completed.incarnation.clone()).await? {
                    delivered_ms = Some(completed.created_ms);
                }
            }
        }
        return Ok(Holder::Machine {
            placed,
            claimed_ms: claim.map(|claim| claim.created_ms),
            delivered_ms,
        });
    }
    // WHY: Expiry rows name the runner that closed the entry, not the incarnation that originally queued it.
    let placing: Vec<&JournalRow> = rows.iter().filter(|row| row.state != "expired").collect();
    let Some(last) = placing.last() else {
        return Ok(Holder::Unrecorded);
    };
    let mut incarnations: Vec<&str> = placing.iter().map(|row| row.incarnation.as_str()).collect();
    incarnations.dedup();
    for incarnation in &incarnations {
        if !closed(incarnation.to_string()).await? {
            return Ok(Holder::Unrecorded);
        }
    }
    Ok(Holder::NeverClaimed {
        incarnation: last.incarnation.clone(),
        last_state: last.state.clone(),
        last_ms: last.created_ms,
    })
}

fn at(ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ms)
        .map(|time| time.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        .unwrap_or_else(|| ms.to_string())
}

pub(crate) fn never_claimed_evidence(incarnation: &str, last_state: &str, last_ms: i64) -> String {
    format!(
        "it was never claimed by any machine: the runner that queued it (incarnation {incarnation}) has ended with it still {last_state} (last recorded at {}), and a later runner does not place another runner's work",
        at(last_ms)
    )
}

fn holder_gone_evidence(orch: &Orchestrator, holder: &Holder) -> String {
    let Holder::Machine {
        placed,
        claimed_ms,
        delivered_ms,
    } = holder
    else {
        return "every machine has reported its work since Cairn restarted, and none holds or finished it".to_string();
    };
    let claimed = claimed_ms
        .map(|ms| format!(" at {}", at(ms)))
        .unwrap_or_default();
    let mut evidence = if orch.fleet.link_generation(&placed.executor_id).is_some() {
        format!(
            "`{}`, which claimed it{claimed}, has reported since Cairn restarted and neither holds nor lists it",
            placed.name
        )
    } else {
        format!(
            "`{}`, which claimed it{claimed}, is no longer enrolled, so it can never report it",
            placed.name
        )
    };
    if let Some(delivered) = delivered_ms {
        evidence.push_str(&format!(
            "; its machine delivered its result at {} to a runner process that ended before settling it",
            at(*delivered)
        ));
    }
    evidence
}

pub fn home_has_batches(home: &str) -> bool {
    matches!(
        cairn_uri::parse_uri(&format!("{home}/batches"))
            .and_then(|resource| cairn_uri::delegate_thread_descendant(resource).ok()),
        Some(
            cairn_uri::CairnResource::NodeBatches { .. }
                | cairn_uri::CairnResource::TaskBatches { .. }
        )
    )
}

// WHY: calls and batches count separately within a job, so `calls/5` and `batches/5` are different
// things. A batch received before calls carried batches keeps the address it was given.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchNumber {
    Call(u64),
    Legacy(u64),
}

impl BatchNumber {
    pub fn of(call: Option<i64>, batch: Option<i64>) -> Option<Self> {
        let positive = |number: Option<i64>| number.and_then(|number| u64::try_from(number).ok());
        positive(call)
            .map(Self::Call)
            .or_else(|| positive(batch).map(Self::Legacy))
    }

    pub fn path(self) -> String {
        match self {
            Self::Call(number) => format!("calls/{number}"),
            Self::Legacy(number) => format!("batches/{number}"),
        }
    }

    pub fn call(self) -> Option<i32> {
        match self {
            Self::Call(number) => i32::try_from(number).ok(),
            Self::Legacy(_) => None,
        }
    }

    pub fn label(self) -> String {
        match self {
            Self::Call(number) => format!("call {number}"),
            Self::Legacy(number) => format!("batch {number}"),
        }
    }
}

pub async fn number_of_batch(
    db: &LocalDb,
    request_id: &str,
) -> Result<Option<BatchNumber>, String> {
    db.query_opt(
        "SELECT call_number, number FROM run_batch_requests WHERE request_id=?1",
        params![request_id.to_string()],
        |row| Ok(BatchNumber::of(row.opt_i64(0)?, row.opt_i64(1)?)),
    )
    .await
    .map(Option::flatten)
    .map_err(|error| error.to_string())
}

pub(crate) async fn closing_line(db: &LocalDb, request_id: &str) -> Option<String> {
    let number = db
        .query_opt(
            "SELECT call_number, number FROM run_batch_requests WHERE request_id=?1",
            params![request_id.to_string()],
            |row| Ok(BatchNumber::of(row.opt_i64(0)?, row.opt_i64(1)?)),
        )
        .await
        .ok()
        .flatten()?;
    let handle = batch_handle(None, number, request_id);
    Some(match number {
        Some(BatchNumber::Call(_)) => format!("Call {handle}."),
        _ => format!("Run `{handle}`."),
    })
}

pub(crate) async fn handle_in(
    conn: &cairn_db::storage::TrackedConnection,
    request_id: &str,
) -> DbResult<String> {
    let mut rows = conn
        .query(
            "SELECT call_number, number FROM run_batch_requests WHERE request_id=?1",
            params![request_id],
        )
        .await?;
    let number = match rows.next().await? {
        Some(row) => BatchNumber::of(row.opt_i64(0)?, row.opt_i64(1)?),
        None => None,
    };
    Ok(batch_handle(None, number, request_id))
}

pub fn batch_handle(
    owner_home: Option<&str>,
    number: Option<BatchNumber>,
    request_id: &str,
) -> String {
    if let Some(address) = owner_home.and_then(|home| request_address_beside(home, request_id)) {
        return address;
    }
    match number {
        Some(number) => format!("cairn:~/{}", number.path()),
        None => owner_home
            .and_then(|home| project_request_address(home, request_id))
            .unwrap_or_else(|| format!("cairn:@/requests/{request_id}")),
    }
}

fn request_address_beside(home: &str, request_id: &str) -> Option<String> {
    if home_has_batches(home) {
        return None;
    }
    project_request_address(home, request_id)
}

fn project_request_address(home: &str, request_id: &str) -> Option<String> {
    let home = cairn_uri::parse_uri(home)?;
    Some(cairn_uri::build_project_request_uri(
        home.project_key()?,
        request_id,
    ))
}

pub fn batch_uri_under(home: &str, number: Option<BatchNumber>, request_id: &str) -> String {
    match number {
        Some(number) => request_address_beside(home, request_id)
            .unwrap_or_else(|| format!("{home}/{}", number.path())),
        None => project_request_address(home, request_id)
            .unwrap_or_else(|| format!("cairn:@/requests/{request_id}")),
    }
}

#[doc(hidden)]
pub async fn handle_for(orch: &Orchestrator, request_id: &str) -> String {
    for db in orch.db.all_dbs().await {
        let row = db
            .query_opt(
                "SELECT call_number, number, job_id FROM run_batch_requests WHERE request_id=?1",
                params![request_id.to_string()],
                |row| {
                    Ok((
                        BatchNumber::of(row.opt_i64(0)?, row.opt_i64(1)?),
                        row.text(2)?,
                    ))
                },
            )
            .await;
        if let Ok(Some((number, job_id))) = row {
            let home = cairn_core_base::jobs::queries::home_uri_for_job(&db, &job_id)
                .await
                .ok()
                .flatten();
            return batch_handle(home.as_deref(), number, request_id);
        }
        if let Ok(Some(batch)) = load(&db, request_id).await {
            return batch.handle();
        }
    }
    batch_handle(None, None, request_id)
}

pub fn wait_line(handle: &str) -> String {
    format!(
        "To pause until it settles, wait on it: `run({{commands:[{{waitFor:{{kind:\"batch\",ref:\"{handle}\"}}}}]}})`."
    )
}

pub fn detach_answer_text(handle: &str, reason: &str) -> String {
    format!(
        "This batch is still running. Cairn could not suspend this call ({reason}), so the call answers now instead. Nothing was cancelled. When it settles, Cairn delivers its result to this job as a notice, and you can read it and its whole lifecycle any time at `{handle}`. Do not re-run it. {}",
        wait_line(handle)
    )
}

pub fn steered_answer_text(handle: &str, from: &str) -> String {
    format!(
        "This batch is still running: this call answered early so a message from {from} could reach you, and that message follows this result. Its result arrives in this job as a notice when the batch settles, and `{handle}` shows where it stands now. Running it again would start the same work a second time beside this one; if the message means you no longer need it, cancel it at `{handle}`. {}",
        wait_line(handle)
    )
}

pub fn steered_unplaced_answer_text(handle: &str, from: &str, waiting: &str) -> String {
    format!(
        "This batch has not started yet: it is {waiting} and keeps its place in the queue, and this call answered early so a message from {from} could reach you; that message follows this result. Its result arrives in this job as a notice when the batch settles, and `{handle}` shows where it stands now. Running it again would start the same work a second time beside this one; if the message means you no longer need it, cancel it at `{handle}`. {}",
        wait_line(handle)
    )
}

pub fn turn_ended_answer_text(handle: &str) -> String {
    format!(
        "Your turn ended before this call answered. Cairn kept its batch running; its result arrives in this job as a notice when it settles, and `{handle}` shows where it stands now. Do not run it again. {}",
        wait_line(handle)
    )
}

pub fn turn_suspended_answer_text(handle: &str) -> String {
    format!(
        "This batch finished after a sibling call suspended this turn, which ended this call, so the call could not carry its result. Cairn kept its output and delivered it to this job as a notice; `{handle}` holds the output and its whole lifecycle. Do not re-run it."
    )
}

pub fn background_answer_text(handle: &str, reason: &str) -> String {
    format!(
        "This batch is still running in the background ({reason}), so the call answers now and your turn continues. Nothing was cancelled. When it settles, Cairn delivers its result to this job as a notice, and `{handle}` shows where it stands and its whole lifecycle. Do not call the tool again: a second call starts the same work over beside this one. To stop it, write {{target:\"{handle}\", mode:\"patch\", payload:{{action:\"cancel\"}}}}. To have a call wait for an MCP-tool or response item's answer instead, give the item `background: false` or a `timeout`. {}",
        wait_line(handle)
    )
}

const RAN_INSIDE_CAIRN: &str = "it was running inside Cairn itself rather than on a machine, and Cairn restarted before it answered, which ended it";

pub fn detach_answer_parked_text(handle: &str, reason: &str, waiting: &str) -> String {
    format!(
        "This batch has not started yet: it is {waiting}. Cairn could not suspend this call ({reason}), so the call answers now instead. Nothing was cancelled, and it holds no branch until it starts. When it settles, Cairn delivers its result to this job as a notice, and `{handle}` shows where it stands and its whole lifecycle. Do not re-run it. {}",
        wait_line(handle)
    )
}

pub fn reissue_refusal_text(handle: &str, live: &LiveState) -> String {
    format!(
        "This batch is already in flight as `{handle}`, detached from the call that issued it: {}. Nothing new was started. Wait on it instead of re-running it: its result reaches this job as a notice when it settles, and `{handle}` shows where it stands now. {}",
        live.sentence(),
        wait_line(handle),
    )
}

pub(crate) async fn record_snapshot(
    db: &LocalDb,
    request_id: &str,
    attribution: &super::SnapshotAttribution,
) -> Result<(), String> {
    let attribution = serde_json::to_string(attribution).map_err(|error| error.to_string())?;
    db.execute(
        "UPDATE run_batch_detached SET settlement_json=json_set(settlement_json,'$.snapshot_attribution',json(?2)) WHERE request_id=?1 AND settlement_json IS NOT NULL",
        params![request_id, attribution],
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

pub fn snapshot_phrase(batch: &DetachedBatch) -> Option<String> {
    batch
        .settlement
        .as_ref()?
        .snapshot_attribution
        .as_ref()
        .map(super::SnapshotAttribution::line)
}

fn label_of(batch: &DetachedBatch) -> &str {
    batch.label.as_deref().unwrap_or("unnamed")
}

pub fn commit_phrase(batch: &DetachedBatch) -> String {
    match (batch.commits, batch.commit_id.as_deref()) {
        (true, Some(commit)) => format!("commit {}", &commit[..commit.len().min(12)]),
        _ => "committed nothing".to_string(),
    }
}

pub(crate) fn notice_sentence(batch: &DetachedBatch) -> String {
    let handle = batch.handle();
    match batch.state {
        DetachedState::Lost => format!(
            "Your run batch '{}' ({handle}) can no longer report ({}); its outcome is unknown, and the handle shows what was recorded.",
            label_of(batch),
            batch.lost_evidence.as_deref().unwrap_or("no evidence was recorded")
        ),
        _ => format!(
            "Your run batch '{}' ({handle}) finished: {}, {}.{}",
            label_of(batch),
            batch.verdict.as_deref().unwrap_or("finished"),
            commit_phrase(batch),
            snapshot_phrase(batch).map(|line| format!(" {line}")).unwrap_or_default()
        ),
    }
}

pub use cairn_workflow::advancement::recompute::INLINE_CAPTURE;

pub async fn detach_inline(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
    reason: &str,
) -> Result<(), String> {
    let (id, reason) = (request_id.to_string(), reason.to_string());
    let detached = db
        .write(|c| {
            let (id, reason) = (id.clone(), reason.clone());
            Box::pin(async move {
                let mut rows = c
                    .query(
                        "UPDATE run_batch_detached SET reason=?2 WHERE request_id=?1 AND reason=?3 RETURNING job_id",
                        params![id, reason, INLINE_CAPTURE],
                    )
                    .await?;
                let mut job_id = None;
                while let Some(row) = rows.next().await? {
                    job_id = Some(row.text(0)?);
                }
                Ok(job_id)
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    if let Some(job_id) = detached {
        super::call_batches::announce(orch, &job_id);
    }
    Ok(())
}

fn late_publication_sentence(batch: &DetachedBatch, late: &LateReport) -> String {
    let checkout = late.checkout_settlement.as_ref();
    if checkout.is_some_and(|checkout| checkout.publication_failure.is_some()) {
        return "Nothing of it was published, because its executor could not save its changes, as reported below; re-run it if the work still matters.".to_string();
    }
    if late.commit.is_none() && checkout.is_some_and(|checkout| checkout.cleanup_failure.is_some())
    {
        let committed = if batch.commits {
            "It returned no commit, so nothing of it was published."
        } else {
            "It had no commit_msg, so it committed nothing."
        };
        return format!(
            "{committed} Its checkout cleanup failed, so this result does not show whether it changed files there."
        );
    }
    match (late.commit.as_deref(), &late.landing) {
        (Some(_), CommitLanding::Landed(head)) => format!(
            "Its commit landed on its branch as {} before the batch was settled, so do not re-run it to commit its changes.",
            &head[..head.len().min(12)]
        ),
        (Some(commit), CommitLanding::Unknown) => format!(
            "Cairn could not tell whether its commit {} landed before the batch was settled; read `cairn:@/vcs/log` before re-running it.",
            &commit[..commit.len().min(12)]
        ),
        (Some(commit), CommitLanding::NotLanded) => format!(
            "Its commit {} was not published, because the batch had already been settled and its branch released; re-run it if the work still matters.",
            &commit[..commit.len().min(12)]
        ),
        (None, _) if batch.commits => "Nothing of it was published, because the batch had already been settled and its branch released; re-run it if the work still matters.".to_string(),
        (None, _) => "It had no commit_msg, so it changed nothing.".to_string(),
    }
}

pub fn late_notice_sentence(batch: &DetachedBatch, late: &LateReport) -> String {
    format!(
        "Your run batch '{}' ({}), settled lost at {} ({}), reported afterwards from {}: {}. {}{}{}",
        label_of(batch),
        batch.handle(),
        batch
            .settled_ms
            .map(at)
            .unwrap_or_else(|| "an earlier time".into()),
        batch
            .lost_evidence
            .as_deref()
            .unwrap_or("no evidence was recorded"),
        late.machine,
        late.verdict,
        late_publication_sentence(batch, late),
        super::settlement::bounded_checkout_notes(late.checkout_settlement.as_ref(), false),
        late.compile_footer
    )
}

pub fn summary_line(batch: &DetachedBatch, home: &str, live: &LiveState) -> String {
    let state = match batch.state {
        DetachedState::Parked => format!(
            "parked, {}",
            batch
                .waiting_on
                .as_deref()
                .unwrap_or("waiting to be placed")
        ),
        DetachedState::Running => live.headline(),
        DetachedState::Settled => format!(
            "{}, {}",
            batch.verdict.as_deref().unwrap_or("finished"),
            commit_phrase(batch)
        ),
        DetachedState::Lost => "lost".to_string(),
    };
    format!(
        "`{}` '{}': {state}",
        batch_uri_under(home, batch.number, &batch.request_id),
        label_of(batch)
    )
}

pub const SUCCEEDED_VERDICT: &str = "succeeded";
pub(crate) const CHECKOUT_SETTLEMENT_FAILED_VERDICT: &str = "checkout settlement failed";

pub fn verdict_from_text(text: &str) -> String {
    use super::records::{RUN_CANCELLED, RUN_NOT_EXECUTED, RUN_NOT_PUBLISHED, RUN_OUTCOME_UNKNOWN};
    if text.starts_with(RUN_NOT_EXECUTED) {
        "it could not execute".into()
    } else if text.starts_with(RUN_NOT_PUBLISHED) {
        "its commands ran but their changes could not be published".into()
    } else if text.starts_with(RUN_OUTCOME_UNKNOWN) {
        "its outcome is unknown".into()
    } else if text.starts_with(RUN_CANCELLED) {
        "it was cancelled".into()
    } else {
        "finished".into()
    }
}

#[doc(hidden)]
pub async fn insert_converted(
    c: &cairn_db::storage::TrackedConnection,
    wait_id: &str,
    job_id: &str,
    run_id: &str,
    condition: &crate::runs::durable_suspend::Condition,
    reason: &str,
    now_ms: i64,
) -> DbResult<()> {
    insert_converted_as(c, wait_id, job_id, run_id, condition, reason, now_ms, None).await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn insert_converted_as(
    c: &cairn_db::storage::TrackedConnection,
    wait_id: &str,
    job_id: &str,
    run_id: &str,
    condition: &crate::runs::durable_suspend::Condition,
    reason: &str,
    now_ms: i64,
    waiting_on: Option<&str>,
) -> DbResult<()> {
    let crate::runs::durable_suspend::Condition::RunBatch {
        request_id,
        commits,
        label,
        identity,
        settlement,
        ..
    } = condition
    else {
        return Ok(());
    };
    let settlement = settlement
        .as_ref()
        .and_then(|settlement| serde_json::to_string(settlement).ok());
    c.execute(
        "INSERT OR IGNORE INTO run_batch_detached(request_id,job_id,run_id,label,identity,commits,holds_branch,state,reason,created_ms,settlement_json,waiting_on)
         VALUES(?1,?2,?3,?4,?5,?6,?7,CASE WHEN ?12 IS NULL THEN 'running' ELSE 'parked' END,?8,?9,
           COALESCE((SELECT json_extract(condition_json,'$.settlement')
             FROM agent_waits WHERE id=?11),?10),?12)",
        params![
            request_id.as_str(),
            job_id,
            run_id,
            label.as_deref(),
            identity.as_deref(),
            *commits as i64,
            condition.holds_branch() as i64,
            reason,
            now_ms,
            settlement,
            wait_id,
            waiting_on
        ],
    )
    .await?;
    crate::execution::resolution_cleanups::note_acquisition_conn(c, job_id).await?;
    c.execute(
        "UPDATE run_batch_detached SET reason=?2 WHERE request_id=?1 AND reason=?3",
        params![request_id.as_str(), reason, INLINE_CAPTURE],
    )
    .await?;
    Ok(())
}

pub(crate) fn completion_result(
    completion: &cairn_common::executor_protocol::CellCompletion,
    commits: bool,
) -> (String, String) {
    use cairn_common::executor_protocol::CellCompletionVerdict;
    let verdict = match completion.verdict {
        CellCompletionVerdict::Succeeded => SUCCEEDED_VERDICT,
        CellCompletionVerdict::Failed => "failed",
        CellCompletionVerdict::TimedOut => "timed out",
        CellCompletionVerdict::Cancelled => "it was cancelled",
        CellCompletionVerdict::Unavailable => "it could not execute",
    };
    let mut output = String::from(
        "Cairn restarted before this batch reported, so its full output was not recovered; its machine kept only the completion.",
    );
    if let Some(eviction) = completion.result_evicted.as_ref() {
        output.push_str(&format!(
            " Its machine dropped the full result, past the {} MiB it retains of results Cairn has not yet received.",
            eviction.bound_bytes / (1024 * 1024)
        ));
        if let Some(delta) = eviction.delta_commit.as_deref() {
            output.push_str(&format!(
                " The commit it sealed ({}) was dropped with it.",
                &delta[..delta.len().min(12)]
            ));
        }
    }
    if commits {
        output.push_str(" Its changes were not published: publication happens when Cairn receives the result, and it never did. Re-run it with its commit_msg if the work still matters.");
    }
    if let Some(tail) = completion.failure_output_tail.as_deref() {
        output.push_str("\n\nThe tail its machine kept:\n");
        output.push_str(tail);
    }
    (verdict.to_string(), output)
}

pub async fn sweep_unreported(orch: &Orchestrator) -> usize {
    use cairn_fleet::execution_lifetime::RequestReport;
    let mut settled = 0;
    for db in orch.db.all_dbs().await {
        if let Ok(rows) = all_running(&db).await.inspect_err(|error| {
            log::warn!("could not list live run batches to settle unreported ones: {error}")
        }) {
            for batch in rows {
                let id = batch.request_id.as_str();
                if has_live_resolver(id) || batch_is_live(orch, id) {
                    continue;
                }
                if !placed_here(id) {
                    match super::adopted::has_open_adoption(&db, id).await {
                        Ok(false) => {}
                        Ok(true) => continue,
                        Err(error) => {
                            log::warn!("could not read whether run batch {id} has an adopted result: {error}");
                            continue;
                        }
                    }
                }
                let placed_on = batch
                    .settlement
                    .as_ref()
                    .and_then(|settlement| settlement.placed_on.as_ref());
                let finished = if batch.state == DetachedState::Parked {
                    super::adopted::settle_never_dispatched_captures(orch, &db, id).await;
                    mark_lost(
                        orch,
                        &db,
                        id,
                        &format!(
                            "it was never placed: it was still {} when the runner task that would have placed it ended",
                            batch.waiting_on.as_deref().unwrap_or("waiting to be placed")
                        ),
                    )
                    .await
                } else if placed_here(id) {
                    mark_lost(
                        orch,
                        &db,
                        id,
                        "its batch ended in this runner without its result reaching Cairn",
                    )
                    .await
                } else if batch.settlement.is_none() && never_queued(orch, id).await {
                    mark_lost(orch, &db, id, RAN_INSIDE_CAIRN).await
                } else if placed_on.is_some_and(super::PlacedOn::colocated) {
                    mark_lost(
                        orch,
                        &db,
                        id,
                        "it ran on `local`, this machine's own executor, which stops with Cairn when Cairn restarts",
                    )
                    .await
                } else {
                    let holder = match holder_of(orch, id, placed_on).await {
                        Ok(holder) => holder,
                        Err(error) => {
                            log::warn!("could not read which machine held run batch {id}: {error}");
                            continue;
                        }
                    };
                    match (orch.fleet.request_report(id, holder.executor_id()), &holder) {
                        (RequestReport::Held { .. }, _) => continue,
                        (
                            RequestReport::Unknown { .. } | RequestReport::Gone { .. },
                            Holder::NeverClaimed {
                                incarnation,
                                last_state,
                                last_ms,
                            },
                        ) => {
                            super::adopted::settle_never_dispatched_captures(orch, &db, id).await;
                            mark_lost(
                                orch,
                                &db,
                                id,
                                &never_claimed_evidence(incarnation, last_state, *last_ms),
                            )
                            .await
                        }
                        (RequestReport::Unknown { .. }, _) => continue,
                        (RequestReport::Completed(completion), _) => {
                            super::adopted::settle_completion_captures(orch, &db, &completion)
                                .await;
                            let (verdict, output) = completion_result(&completion, batch.commits);
                            end(
                                orch,
                                &db,
                                id,
                                Finish::Settled {
                                    verdict: &verdict,
                                    output: &output,
                                    commit_id: None,
                                },
                                true,
                            )
                            .await
                        }
                        (RequestReport::Gone { inventoried }, _) => {
                            super::adopted::settle_gone_captures(
                                orch,
                                &db,
                                id,
                                holder.executor_id(),
                                inventoried,
                            )
                            .await;
                            mark_lost(orch, &db, id, &holder_gone_evidence(orch, &holder)).await
                        }
                    }
                };
                if let Ok(Some(batch)) = finished {
                    deliver_notices(orch, &db, &batch.job_id, &batch.request_id).await;
                    settled += 1;
                }
            }
        }
        use crate::orchestrator::wakes::{
            SOURCE_KIND_DURABLE_WAIT, SOURCE_KIND_RUN_BATCH, SOURCE_KIND_WRITE_OUTCOME,
        };
        let mut nudged = std::collections::HashSet::new();
        for job_id in jobs_with_waiting_notices(&db, &[SOURCE_KIND_RUN_BATCH]).await {
            if deliver_notices(orch, &db, &job_id, "a waiting result notice").await {
                nudged.insert(job_id);
            }
        }
        let others = [SOURCE_KIND_DURABLE_WAIT, SOURCE_KIND_WRITE_OUTCOME];
        for job_id in jobs_with_waiting_notices(&db, &others).await {
            if !nudged.contains(&job_id) {
                wake_job(orch, &job_id, "a waiting result notice").await;
            }
        }
    }
    settled
}

pub(super) async fn never_queued(orch: &Orchestrator, request_id: &str) -> bool {
    match orch
        .db
        .local
        .query_opt_text(
            "SELECT request_id FROM execution_queue INDEXED BY idx_execution_queue_request WHERE request_id=?1 LIMIT 1",
            (request_id.to_string(),),
        )
        .await
    {
        Ok(found) => found.is_none(),
        Err(error) => {
            log::warn!("could not read whether run batch {request_id} was ever queued: {error}");
            false
        }
    }
}

async fn jobs_with_waiting_notices(db: &LocalDb, source_kinds: &[&str]) -> Vec<String> {
    let cutoff =
        chrono::Utc::now().timestamp() - crate::orchestrator::wakes::NOTICE_DELIVERY_HORIZON_SECS;
    let kinds = source_kinds
        .iter()
        .map(|kind| format!("'{kind}'"))
        .collect::<Vec<_>>()
        .join(",");
    db.query_all(
        format!("SELECT DISTINCT job_id FROM suppressed_wakes WHERE source_kind IN ({kinds}) AND delivered_at IS NULL AND (created_at > ?1 OR replay_pending = 1)"),
        params![cutoff],
        |row| row.text(0),
    )
    .await
    .unwrap_or_default()
}

pub async fn insert(db: &LocalDb, batch: &DetachedBatch) -> Result<(), String> {
    let batch = batch.clone();
    db.write(|c| {
        let b = batch.clone();
        Box::pin(async move {
            c.execute(
                &format!("INSERT INTO run_batch_detached({COLUMNS}) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19)"),
                params![
                    b.request_id.as_str(),
                    b.job_id.as_str(),
                    b.run_id.as_str(),
                    b.label.as_deref(),
                    b.identity.as_deref(),
                    b.commits as i64,
                    b.holds_branch as i64,
                    b.state.as_str(),
                    b.verdict.as_deref(),
                    b.output.as_deref(),
                    b.commit_id.as_deref(),
                    b.reason.as_str(),
                    b.lost_evidence.as_deref(),
                    b.created_ms,
                    b.settled_ms,
                    b.notified_ms,
                    b.settlement
                        .as_ref()
                        .and_then(|settlement| serde_json::to_string(settlement).ok()),
                    b.waiting_on.as_deref(),
                    b.late_report
                        .as_ref()
                        .and_then(|late| serde_json::to_string(late).ok())
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| format!("record detached run batch: {error}"))?;
    crate::execution::resolution_cleanups::note_acquisition_logged(db, &batch.job_id).await;
    Ok(())
}

pub async fn load(db: &LocalDb, request_id: &str) -> Result<Option<DetachedBatch>, String> {
    let batch = db
        .query_opt(
            format!("SELECT {SELECT_COLUMNS} FROM run_batch_detached WHERE request_id=?1"),
            params![request_id.to_string()],
            from_row,
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(with_owner_homes(db, batch.into_iter().collect())
        .await
        .pop())
}

pub async fn for_job(db: &LocalDb, job_id: &str) -> Result<Vec<DetachedBatch>, String> {
    let batches = db
        .query_all(
            format!(
                "SELECT {SELECT_COLUMNS} FROM run_batch_detached WHERE job_id=?1 ORDER BY created_ms DESC"
            ),
            params![job_id.to_string()],
            from_row,
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(with_owner_homes(db, batches).await)
}

// WHY: Bind authority and the execution base atomically. Preserve cancel notes written outside the record gate.
pub async fn bind_granted(
    db: &LocalDb,
    request_id: &str,
    holds_branch: bool,
    settlement_json: &str,
) -> Result<bool, String> {
    db.execute(
        "UPDATE run_batch_detached SET state='running',holds_branch=?2,waiting_on=NULL,settlement_json=json_set(?3,'$.cancelled',json(COALESCE(json_extract(settlement_json,'$.cancelled'),json_extract(?3,'$.cancelled'),'null')),'$.late_cancel',COALESCE(json_extract(settlement_json,'$.late_cancel'),json_extract(?3,'$.late_cancel'))) WHERE request_id=?1 AND state IN ('parked','running')",
        (request_id.to_owned(), holds_branch as i64, settlement_json.to_owned()),
    ).await
        .map(|changed| changed > 0)
        .map_err(|error| format!("bind detached run batch: {error}"))
}

// WHY: Withdrawal follows the completed binding write, so it cannot race a late COMMIT.
pub(crate) async fn discard_granted(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
    settlement_json: &str,
) -> Result<(), String> {
    let changed = db.execute(
        "UPDATE run_batch_detached SET state='parked',holds_branch=0,waiting_on='waiting to be placed',settlement_json=json_set(?2,'$.cancelled',json(COALESCE(json_extract(settlement_json,'$.cancelled'),json_extract(?2,'$.cancelled'),'null')),'$.late_cancel',COALESCE(json_extract(settlement_json,'$.late_cancel'),json_extract(?2,'$.late_cancel'))) WHERE request_id=?1 AND state='running' AND published_ms IS NULL",
        (request_id.to_owned(), settlement_json.to_owned()),
    ).await.map_err(|error| format!("Could not withdraw durable grant: {error}"))?;
    if changed > 0 {
        if let Some(batch) = load(db, request_id).await? {
            super::call_batches::announce(orch, &batch.job_id);
            if batch.commits {
                crate::orchestrator::base_advance::on_branch_hold_released(orch, &batch.job_id);
            }
        }
    }
    Ok(())
}

pub(crate) async fn mark_admitted(
    db: &LocalDb,
    request_id: &str,
    holds_branch: bool,
) -> Result<bool, String> {
    let id = request_id.to_string();
    db.write(|c| {
        let id = id.clone();
        Box::pin(async move {
            let changed = c
                .execute(
                    "UPDATE run_batch_detached SET state='running',holds_branch=?2,waiting_on=NULL WHERE request_id=?1 AND state='parked'",
                    params![id, holds_branch as i64],
                )
                .await?;
            Ok(changed > 0)
        })
    })
    .await
    .map_err(|error| format!("admit detached run batch: {error}"))
}

pub(crate) async fn release_published(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
) -> Result<bool, String> {
    let now = chrono::Utc::now().timestamp_millis();
    let id = request_id.to_string();
    let released = db
        .write(|c| {
            let id = id.clone();
            Box::pin(async move {
                let changed = c
                    .execute(
                        "UPDATE run_batch_detached SET published_ms=?2,holds_branch=0 WHERE request_id=?1 AND state IN ('parked','running') AND published_ms IS NULL",
                        params![id.clone(), now],
                    )
                    .await?;
                if changed == 0 {
                    return Ok(None);
                }
                let mut rows = c
                    .query(
                        "SELECT job_id, commits FROM run_batch_detached WHERE request_id=?1",
                        params![id],
                    )
                    .await?;
                Ok(match rows.next().await? {
                    Some(row) => Some((row.text(0)?, row.i64(1)? != 0)),
                    None => None,
                })
            })
        })
        .await
        .map_err(|error| format!("release published run batch: {error}"))?;
    let Some((job_id, commits)) = released else {
        return Ok(false);
    };
    if let Some(control) = live_control(request_id) {
        control.note_awaiting_write_checks(now);
    }
    if commits {
        crate::orchestrator::base_advance::on_branch_hold_released(orch, &job_id);
    }
    Ok(true)
}

pub(crate) async fn note_waiting(db: &LocalDb, request_id: &str, waiting: &str) {
    let (id, waiting) = (request_id.to_string(), waiting.to_string());
    let updated = db
        .write(|c| {
            let (id, waiting) = (id.clone(), waiting.clone());
            Box::pin(async move {
                c.execute(
                    "UPDATE run_batch_detached SET waiting_on=?2 WHERE request_id=?1 AND state='parked'",
                    params![id, waiting],
                )
                .await?;
                Ok(())
            })
        })
        .await;
    if let Err(error) = updated {
        log::warn!("could not restate what parked run batch {request_id} waits for: {error}");
    }
}

pub(crate) async fn overlapping(
    db: &LocalDb,
    job_id: &str,
    since_ms: i64,
    limit: usize,
) -> Result<Vec<DetachedBatch>, String> {
    let batches = db
        .query_all(
            format!(
                "SELECT {SELECT_COLUMNS} FROM run_batch_detached WHERE job_id=?1 AND created_ms<=?2 \
                 AND (state IN ('parked','running') OR settled_ms>=?2) ORDER BY created_ms DESC LIMIT ?3"
            ),
            params![job_id.to_string(), since_ms, limit as i64],
            from_row,
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(with_owner_homes(db, batches).await)
}

static SETTLED: std::sync::LazyLock<tokio::sync::watch::Sender<u64>> =
    std::sync::LazyLock::new(|| tokio::sync::watch::channel(0).0);

pub fn subscribe_settlements() -> tokio::sync::watch::Receiver<u64> {
    SETTLED.subscribe()
}

pub(crate) fn note_settlement() {
    SETTLED.send_modify(|count| *count = count.wrapping_add(1));
}

pub async fn running_for_job(db: &LocalDb, job_id: &str) -> Result<Vec<DetachedBatch>, String> {
    let batches = db
        .query_all(
            format!("SELECT {SELECT_COLUMNS} FROM run_batch_detached WHERE job_id=?1 AND state IN ('parked','running')"),
            params![job_id.to_string()],
            from_row,
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(with_owner_homes(db, batches).await)
}

pub(crate) async fn all_running(db: &LocalDb) -> Result<Vec<DetachedBatch>, String> {
    let batches = all_running_unhomed(db).await?;
    Ok(with_owner_homes(db, batches).await)
}

// WHY: Turso passes over a partial index whose key the query leaves unconstrained, so without the
// name this walks every settled batch. The index holds only live rows, so walking it whole is cheap.
fn all_running_sql() -> String {
    format!(
        "SELECT {SELECT_COLUMNS} FROM run_batch_detached INDEXED BY idx_run_batch_detached_running \
         WHERE state IN ('parked','running')"
    )
}

pub(crate) async fn all_running_unhomed(db: &LocalDb) -> Result<Vec<DetachedBatch>, String> {
    db.query_all(all_running_sql(), (), from_row)
        .await
        .map_err(|error| error.to_string())
}

enum Finish<'a> {
    Settled {
        verdict: &'a str,
        output: &'a str,
        commit_id: Option<&'a str>,
    },
    Lost {
        evidence: &'a str,
    },
    Parked {
        verdict: &'a str,
        output: &'a str,
        commit_id: Option<&'a str>,
    },
}

pub async fn queue_notice(
    c: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    request_id: &str,
    sentence: &str,
    now_secs: i64,
) -> DbResult<()> {
    let id = crate::orchestrator::wakes::run_batch_notice_id(request_id);
    queue_notice_as(c, &id, job_id, request_id, sentence, now_secs, None).await
}

fn late_notice_id(request_id: &str) -> String {
    format!(
        "{}:late",
        crate::orchestrator::wakes::run_batch_notice_id(request_id)
    )
}

async fn queue_notice_as(
    c: &cairn_db::storage::TrackedConnection,
    notice_id: &str,
    job_id: &str,
    request_id: &str,
    sentence: &str,
    now_secs: i64,
    batch_outcome: Option<(&DetachedBatch, &str)>,
) -> DbResult<()> {
    let result = if let Some((batch, verdict)) = batch_outcome {
        let mut rows = c
            .query(
                "SELECT tool_use_id FROM run_batch_requests WHERE request_id=?1",
                params![request_id],
            )
            .await?;
        let tool_use_id = match rows.next().await? {
            Some(row) => row.opt_text(0)?,
            None => None,
        };
        drop(rows);
        let handle = batch.handle();
        let detail_uri =
            crate::messages::side_channel::canonical_notice_uri(c, job_id, Some(&handle)).await?;
        Some(crate::orchestrator::wakes::LateToolResult {
            detail_uri,
            tool_use_id,
            summary: format!(
                "{} {verdict}",
                batch
                    .number
                    .map_or_else(|| format!("run {request_id}"), BatchNumber::label)
            ),
            is_error: verdict != SUCCEEDED_VERDICT,
        })
    } else {
        None
    };
    crate::messages::side_channel::queue_owed_notice_with_result(
        c,
        notice_id,
        job_id,
        crate::orchestrator::wakes::SOURCE_KIND_RUN_BATCH,
        request_id,
        sentence,
        now_secs,
        result.as_ref(),
    )
    .await
}

async fn finish(
    db: &LocalDb,
    request_id: &str,
    finish: Finish<'_>,
    notify: bool,
) -> Result<Option<(DetachedBatch, bool)>, String> {
    let parked = matches!(finish, Finish::Parked { .. });
    let (state, verdict, output, commit, evidence) = match finish {
        Finish::Settled {
            verdict,
            output,
            commit_id,
        }
        | Finish::Parked {
            verdict,
            output,
            commit_id,
        } => (
            "settled",
            Some(verdict.to_string()),
            Some(output.to_string()),
            commit_id.map(str::to_string),
            None,
        ),
        Finish::Lost { evidence } => ("lost", None, None, None, Some(evidence.to_string())),
    };
    let output = match output {
        Some(output) => Some(
            attributed_result(
                db,
                request_id,
                verdict.as_deref().unwrap_or_default(),
                &output,
            )
            .await?,
        ),
        None => None,
    };
    let lost = state == "lost";
    let id = request_id.to_string();
    db.write(|c| {
        let (id, verdict, output, commit, evidence) = (
            id.clone(),
            verdict.clone(),
            output.clone(),
            commit.clone(),
            evidence.clone(),
        );
        Box::pin(async move {
            // WHY: Capture the discharged hold in the transition; the terminal row itself no longer has authority.
            let mut before = c.query(
                &format!("SELECT {SELECT_COLUMNS} FROM run_batch_detached WHERE request_id=?1"),
                params![id.clone()],
            ).await?;
            let held_branch = match before.next().await? {
                Some(row) => from_row(&row)?.holds_branch,
                None => return Ok(None),
            };
            drop(before);
            let now = chrono::Utc::now().timestamp_millis();
            let changed = c
                .execute(
                    "UPDATE run_batch_detached SET state=?2,verdict=?3,output=?4,commit_id=?5,lost_evidence=?6,settled_ms=?7,waiting_on=NULL WHERE request_id=?1 AND state IN ('parked','running') AND (?8=0 OR NOT EXISTS (SELECT 1 FROM run_batch_adopted_outcomes WHERE request_id=?1 AND state<>'delivered'))",
                    params![id.clone(), state, verdict.clone(), output, commit, evidence, now, lost as i64],
                )
                .await?;
            if changed == 0 {
                return Ok(None);
            }
            use cairn_db::storage::tool_calls::{self, CallStatus};
            let call_status = match verdict.as_deref() {
                _ if lost => CallStatus::Interrupted,
                Some(SUCCEEDED_VERDICT) => CallStatus::Succeeded,
                _ => CallStatus::Failed,
            };
            tool_calls::settle_batch(c, &id, call_status, now).await?;
            let mut rows = c
                .query(
                    &format!("SELECT {SELECT_COLUMNS} FROM run_batch_detached WHERE request_id=?1"),
                    params![id.clone()],
                )
                .await?;
            let mut batch = match rows.next().await? {
                Some(row) => from_row(&row)?,
                None => return Ok(None),
            };
            drop(rows);
            batch.owner_home = cairn_core_base::jobs::queries::home_uri_for_job_conn(c, &batch.job_id)
                .await
                .ok()
                .flatten();
            if notify && (!parked || batch.reason != INLINE_CAPTURE) {
                queue_notice_as(
                    c,
                    &crate::orchestrator::wakes::run_batch_notice_id(&id),
                    &batch.job_id,
                    &id,
                    &notice_sentence(&batch),
                    now / 1000,
                    Some((&batch, batch.verdict.as_deref().unwrap_or("lost"))),
                )
                    .await?;
                c.execute(
                    "UPDATE run_batch_detached SET notified_ms=?2 WHERE request_id=?1",
                    params![id, now],
                )
                .await?;
                batch.notified_ms = Some(now);
            }
            Ok(Some((batch, held_branch)))
        })
    })
    .await
    .map_err(|error| format!("finish detached run batch: {error}"))
}

// WHY: Spawn branch release so it does not run under the caller's guard, reservation or permit.
async fn end(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
    how: Finish<'_>,
    notify: bool,
) -> Result<Option<DetachedBatch>, String> {
    let Some((batch, held_branch)) = finish(db, request_id, how, notify).await? else {
        return Ok(None);
    };
    note_settlement();
    super::call_batches::announce(orch, &batch.job_id);
    if held_branch {
        crate::orchestrator::base_advance::on_branch_hold_released(orch, &batch.job_id);
    }
    Ok(Some(batch))
}

pub async fn mark_lost(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
    evidence: &str,
) -> Result<Option<DetachedBatch>, String> {
    end(orch, db, request_id, Finish::Lost { evidence }, true).await
}

#[doc(hidden)]
pub fn lost_text_for_wait(handle: &str, evidence: &str, commits: bool) -> String {
    format!(
        "{}: this run batch was settled lost ({evidence}). It no longer holds its branch, and a result that arrives later is reported to this job and not published.{}\n\nLifecycle: `{handle}`.",
        super::records::RUN_OUTCOME_UNKNOWN,
        if commits {
            " It carried a commit_msg; read `cairn:@/vcs/log?limit=5` before re-running it."
        } else {
            " Re-run it if the work still matters."
        }
    )
}

#[doc(hidden)]
pub fn lost_wait_text(batch: &DetachedBatch) -> String {
    lost_text_for_wait(
        &batch.handle(),
        batch
            .lost_evidence
            .as_deref()
            .unwrap_or("no evidence was recorded"),
        batch.commits,
    )
}

#[doc(hidden)]
pub fn cancel_evidence(by: &str, at: chrono::DateTime<chrono::Utc>) -> String {
    format!(
        "cancelled by {by} at {}; no runner task or machine held it, so its outcome is unknown",
        at.format("%H:%M UTC")
    )
}

#[cfg(any(test, feature = "test-utils"))]
thread_local! {
    static PINNED_CANCEL_CLOCK: std::cell::Cell<Option<(chrono::DateTime<chrono::Utc>, chrono::Duration)>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn pin_cancel_clock(at: chrono::DateTime<chrono::Utc>, step: chrono::Duration) {
    PINNED_CANCEL_CLOCK.with(|clock| clock.set(Some((at, step))));
}

fn cancel_clock() -> chrono::DateTime<chrono::Utc> {
    #[cfg(any(test, feature = "test-utils"))]
    if let Some((at, step)) = PINNED_CANCEL_CLOCK.with(std::cell::Cell::get) {
        PINNED_CANCEL_CLOCK.with(|clock| clock.set(Some((at + step, step))));
        return at;
    }
    chrono::Utc::now()
}

pub(crate) async fn cancel_unheld(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
    by: &str,
) -> Result<Option<DetachedBatch>, String> {
    let ended = mark_lost(orch, db, request_id, &cancel_evidence(by, cancel_clock())).await?;
    if let Some(batch) = ended.as_ref() {
        deliver_notices(orch, db, &batch.job_id, request_id).await;
    }
    Ok(ended)
}

async fn earlier_landing(batch: &DetachedBatch) -> CommitLanding {
    match batch
        .settlement
        .as_ref()
        .and_then(|settlement| settlement.resolution.as_ref())
    {
        Some(resolution) => {
            crate::runs::publication::batch_landing(
                &resolution.repository_path,
                &resolution.rev,
                &batch.request_id,
                batch.created_ms - super::adopted::PUBLICATION_LOOKBACK_MS,
            )
            .await
        }
        None if batch.published_ms.is_some() => CommitLanding::Unknown,
        None => CommitLanding::NotLanded,
    }
}

pub(crate) async fn report_late(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
    late: &LateReport,
    outcome: &crate::fleet::CellOutcome,
) -> Result<bool, String> {
    let mut late = late.clone();
    if let Some(batch) = load(db, request_id).await? {
        if batch.state == DetachedState::Lost && batch.late_report.is_none() {
            late.compile_footer =
                super::settlement::adopted_compile_footer(orch, batch.settlement.as_ref(), outcome)
                    .await;
            if batch.commits && late.commit.is_some() {
                late.landing = earlier_landing(&batch).await;
            }
            if let Some(evidence) = batch.lost_evidence.as_deref() {
                log::info!(
                    "late result for run batch {request_id} discarded ({evidence}): {}",
                    late.verdict
                );
                let unsettled = late
                    .checkout_settlement
                    .as_ref()
                    .is_some_and(|checkout| checkout.has_failure());
                let mut findings = Vec::new();
                if late.commit.is_some() {
                    findings.push(match late.landing {
                        CommitLanding::NotLanded => "its commit was discarded",
                        CommitLanding::Landed(_) => "its commit had already landed",
                        CommitLanding::Unknown => "whether its commit landed is unknown",
                    });
                }
                if super::settlement::unreadable_output(outcome) {
                    findings.push("its result could not be read back");
                }
                if unsettled {
                    findings.push(CHECKOUT_SETTLEMENT_FAILED_VERDICT);
                }
                if findings.is_empty() {
                    findings.push(if batch.commits {
                        "its commit was discarded"
                    } else {
                        "its result was discarded"
                    });
                }
                late.verdict = format!("{evidence}; {}", findings.join(" and "));
            }
        }
    }
    let (id, late) = (request_id.to_string(), late);
    let recorded = db
        .write(|c| {
            let (id, late) = (id.clone(), late.clone());
            Box::pin(async move {
                let json = serde_json::to_string(&late)
                    .map_err(|error| cairn_db::storage::DbError::internal(error.to_string()))?;
                let changed = c
                    .execute(
                        "UPDATE run_batch_detached SET late_report=?2 WHERE request_id=?1 AND state='lost' AND late_report IS NULL",
                        params![id.clone(), json],
                    )
                    .await?;
                if changed == 0 {
                    return Ok(None);
                }
                let mut rows = c
                    .query(
                        &format!("SELECT {SELECT_COLUMNS} FROM run_batch_detached WHERE request_id=?1"),
                        params![id.clone()],
                    )
                    .await?;
                let mut batch = match rows.next().await? {
                    Some(row) => from_row(&row)?,
                    None => return Ok(None),
                };
                drop(rows);
                batch.owner_home =
                    cairn_core_base::jobs::queries::home_uri_for_job_conn(c, &batch.job_id)
                        .await
                        .ok()
                        .flatten();
                queue_notice_as(
                    c,
                    &late_notice_id(&id),
                    &batch.job_id,
                    &id,
                    &late_notice_sentence(&batch, &late),
                    chrono::Utc::now().timestamp(),
                    Some((&batch, &late.verdict)),
                )
                .await?;
                Ok(Some(batch))
            })
        })
        .await
        .map_err(|error| format!("record the late report of run batch {request_id}: {error}"))?;
    match recorded {
        Some(batch) => {
            deliver_notices(orch, db, &batch.job_id, request_id).await;
            Ok(true)
        }
        None => Ok(false),
    }
}

fn emit_notice_change(orch: &Orchestrator) {
    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "suppressed_wakes", "action": "insert"}),
    );
}

pub async fn wake_job(orch: &Orchestrator, job_id: &str, what: &str) {
    emit_notice_change(orch);
    let _ = nudge(orch, job_id, what).await;
}

async fn nudge(
    orch: &Orchestrator,
    job_id: &str,
    what: &str,
) -> Option<crate::messages::delivery::NudgeOutcome> {
    let (owned, job) = (orch.clone(), job_id.to_string());
    let nudged = tokio::task::spawn_blocking(move || {
        crate::messages::delivery::nudge_job_for_urgency(
            &owned,
            &job,
            crate::messages::queued::DeliveryUrgency::Queue,
        )
    })
    .await;
    #[cfg(test)]
    tests::note_nudge(job_id, nudged.as_ref().ok().and_then(|o| o.as_ref().ok()));
    let short = &job_id[..job_id.len().min(8)];
    match nudged {
        Ok(Ok(outcome)) => {
            log::debug!("woke job {short} for {what}: {outcome:?}");
            Some(outcome)
        }
        Ok(Err(error)) => {
            log::warn!("could not wake job {short} for {what}: {error}");
            None
        }
        Err(error) => {
            log::warn!("waking job {short} for {what} failed: {error}");
            None
        }
    }
}

async fn deliver_notices(orch: &Orchestrator, db: &LocalDb, job_id: &str, what: &str) -> bool {
    use crate::messages::delivery::{delivery_refusal, NudgeOutcome};
    emit_notice_change(orch);
    let short = &job_id[..job_id.len().min(8)];
    let (nudged, refusal) = match delivery_refusal(db, job_id).await {
        Ok(Some(refusal)) => (false, refusal),
        Ok(None) => match nudge(orch, job_id, what).await {
            Some(NudgeOutcome::Refused(refusal)) => (true, refusal),
            _ => return true,
        },
        Err(error) => {
            log::warn!(
                "could not read whether job {short} can take its run batch notices: {error}"
            );
            return false;
        }
    };
    match settle_undeliverable(db, job_id, refusal.describe()).await {
        Ok(batches) if batches.is_empty() => log::debug!(
            "job {short}'s run batch notices stay queued: {}",
            refusal.describe()
        ),
        Ok(batches) => {
            emit_notice_change(orch);
            for request_id in &batches {
                log::info!(
                    "job {short} can take no more turns because {}; the notice for run batch {request_id} is settled undeliverable and its result stays at {}",
                    refusal.describe(),
                    handle_for(orch, request_id).await
                );
            }
        }
        Err(error) => {
            log::warn!("could not settle job {short}'s undeliverable run batch notices: {error}")
        }
    }
    nudged
}

async fn job_has_ended(c: &cairn_db::storage::TrackedConnection, job_id: &str) -> DbResult<bool> {
    let mut rows = c
        .query(
            concat!(
                "SELECT j.status IN ('complete','failed','cancelled') OR COALESCE(i.status IN (",
                cairn_db::resolved_issue_statuses_sql!(),
                "),0) FROM jobs j LEFT JOIN issues i ON i.id=j.issue_id WHERE j.id=?1"
            ),
            params![job_id],
        )
        .await?;
    let ended = match rows.next().await? {
        Some(row) => row.i64(0)? != 0,
        None => return Ok(false),
    };
    drop(rows);
    Ok(ended
        || crate::execution::canonical::fence_for_job_conn(c, job_id)
            .await?
            .is_superseded())
}

async fn settle_undeliverable(
    db: &LocalDb,
    job_id: &str,
    reason: &str,
) -> Result<Vec<String>, String> {
    let (job, reason) = (job_id.to_string(), reason.to_string());
    db.write(|c| {
        let (job, reason) = (job.clone(), reason.clone());
        Box::pin(async move {
            if !job_has_ended(c, &job).await? {
                return Ok(Vec::new());
            }
            let mut rows = c
                .query(
                    "SELECT id,source_ref FROM suppressed_wakes WHERE job_id=?1 AND source_kind=?2 AND delivered_at IS NULL",
                    params![job, crate::orchestrator::wakes::SOURCE_KIND_RUN_BATCH],
                )
                .await?;
            let mut notices = Vec::new();
            while let Some(row) = rows.next().await? {
                notices.push((row.text(0)?, row.opt_text(1)?));
            }
            drop(rows);
            let now_ms = chrono::Utc::now().timestamp_millis();
            let mut batches = Vec::new();
            for (notice_id, request_id) in notices {
                c.execute(
                    "UPDATE suppressed_wakes SET delivered_at=?2,updated_at=?2 WHERE id=?1 AND delivered_at IS NULL",
                    params![notice_id, now_ms / 1000],
                )
                .await?;
                let Some(request_id) = request_id else {
                    continue;
                };
                c.execute(
                    "UPDATE run_batch_detached SET notice_undeliverable_ms=?2,notice_undeliverable_reason=?3 WHERE request_id=?1 AND notice_undeliverable_ms IS NULL",
                    params![request_id.clone(), now_ms, reason.clone()],
                )
                .await?;
                if !batches.contains(&request_id) {
                    batches.push(request_id);
                }
            }
            Ok(batches)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn settle_after_park(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
    verdict: &str,
    output: &str,
) {
    let commit = cairn_core_base::git::commit_report::run_commit_sha(output);
    let settled = Finish::Parked {
        verdict,
        output,
        commit_id: commit.as_deref(),
    };
    match end(orch, db, request_id, settled, true).await {
        Ok(Some(batch)) if batch.notified_ms.is_some() => {
            deliver_notices(orch, db, &batch.job_id, &batch.request_id).await;
        }
        Ok(_) => {}
        Err(error) => log::warn!("could not settle parked run batch authority: {error}"),
    }
}

pub async fn settle_and_deliver(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
    verdict: &str,
    output: &str,
) -> bool {
    let commit = cairn_core_base::git::commit_report::run_commit_sha(output);
    let settled = Finish::Settled {
        verdict,
        output,
        commit_id: commit.as_deref(),
    };
    match end(orch, db, request_id, settled, true).await {
        Ok(Some(batch)) => {
            deliver_notices(orch, db, &batch.job_id, &batch.request_id).await;
            true
        }
        Ok(None) => false,
        Err(error) => {
            log::warn!("detached run batch {request_id} could not be settled: {error}");
            false
        }
    }
}

pub async fn settle_answered_inline(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
    verdict: &str,
    output: &str,
) {
    let commit = cairn_core_base::git::commit_report::run_commit_sha(output);
    let settled = Finish::Settled {
        verdict,
        output,
        commit_id: commit.as_deref(),
    };
    if let Err(error) = end(orch, db, request_id, settled, false).await {
        log::warn!("detached run batch {request_id} could not be settled: {error}");
    }
}

pub(crate) async fn attributed_result(
    db: &LocalDb,
    request_id: &str,
    verdict: &str,
    text: &str,
) -> Result<String, String> {
    let before_placement = verdict.starts_with("it was never placed");
    if !before_placement && !verdict.starts_with("it was cancelled") {
        return Ok(text.to_string());
    }
    let Some((cancel, commits)) = recorded_cancel(db, request_id)
        .await
        .map_err(|error| format!("read run batch cancellation attribution: {error}"))?
    else {
        return Ok(text.to_string());
    };
    if text.contains(&format!("cancelled by {}", cancel.by)) {
        return Ok(text.to_string());
    }
    Ok(format!(
        "{text}\n\nIt was {}",
        cancel.detail(commits, before_placement)
    ))
}

async fn recorded_cancel(
    db: &LocalDb,
    request_id: &str,
) -> Result<Option<(super::DurableCancel, bool)>, String> {
    use crate::runs::durable_suspend::{self, Condition};
    if let Some(batch) = load(db, request_id).await? {
        if let Some(cancel) = batch.settlement.and_then(|settlement| settlement.cancelled) {
            return Ok(Some((cancel, batch.commits)));
        }
    }
    Ok(durable_suspend::pending_run_batch_wait(db, request_id)
        .await?
        .and_then(|wait| match wait.condition {
            Condition::RunBatch {
                commits,
                settlement: Some(settlement),
                ..
            } => settlement.cancelled.map(|cancel| (cancel, commits)),
            _ => None,
        }))
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;

    pub fn batch(state: DetachedState, commits: bool, commit_id: Option<&str>) -> DetachedBatch {
        DetachedBatch {
            request_id: "req-1".into(),
            job_id: "job".into(),
            run_id: "run".into(),
            label: Some("cargo test".into()),
            identity: None,
            commits,
            holds_branch: true,
            state,
            verdict: Some("succeeded".into()),
            output: Some("ok".into()),
            commit_id: commit_id.map(str::to_string),
            reason: "the project store was busy past its answer deadline".into(),
            lost_evidence: Some("its machine's enrolment is gone".into()),
            created_ms: 1,
            settled_ms: None,
            notified_ms: None,
            settlement: None,
            waiting_on: None,
            late_report: None,
            published_ms: None,
            notice_undeliverable: None,
            number: None,
            owner_home: None,
        }
    }

    pub async fn orch_with_job() -> Orchestrator {
        orch_with_db(std::sync::Arc::new(db_with_job().await))
    }

    pub fn orch_with_db(db: std::sync::Arc<LocalDb>) -> Orchestrator {
        let search = std::sync::Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(
                tempfile::tempdir().unwrap().keep(),
            )
            .unwrap(),
        );
        crate::orchestrator::OrchestratorBuilder::new(
            std::sync::Arc::new(cairn_core_base::db::DbState::new(db, search)),
            std::sync::Arc::new(
                cairn_core_base::services::testing::TestServicesBuilder::new().build(),
            ),
            tempfile::tempdir().unwrap().keep(),
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    pub async fn db_with_job() -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db("detached.db").await;
        for sql in [
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1)",
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('p','w','P','p','/tmp',1,1)",
            "INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('i','p',1,'I','active','active','none',1,1)",
            "INSERT INTO jobs(id, project_id, issue_id, status, created_at, updated_at) VALUES('job','p','i','running',1,1)",
        ] {
            db.execute(sql, ()).await.unwrap();
        }
        db
    }

    pub fn running(request_id: &str) -> DetachedBatch {
        DetachedBatch {
            request_id: request_id.into(),
            verdict: None,
            output: None,
            ..batch(DetachedState::Running, false, None)
        }
    }
}

#[cfg(test)]
mod tests {
    pub use super::testing::*;
    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn listing_live_batches_reads_only_the_live_index() {
        let db = db_with_job().await;
        for state in [
            DetachedState::Parked,
            DetachedState::Running,
            DetachedState::Settled,
            DetachedState::Lost,
        ] {
            let row = DetachedBatch {
                request_id: state.as_str().into(),
                ..batch(state, false, None)
            };
            insert(&db, &row).await.unwrap();
        }
        let mut listed: Vec<String> = all_running_unhomed(&db)
            .await
            .unwrap()
            .into_iter()
            .map(|batch| batch.request_id)
            .collect();
        listed.sort();
        assert_eq!(listed, ["parked", "running"]);

        let plan = cairn_core_base::storage::query_plan(&db, &all_running_sql(), vec![]).await;
        assert!(
            plan.contains("run_batch_detached USING INDEX idx_run_batch_detached_running"),
            "{plan}"
        );
    }

    #[test]
    fn a_handle_is_relative_only_beneath_a_home_with_batches() {
        let call = Some(BatchNumber::Call(496));
        for home in [
            "cairn://p/prj/2/1/builder",
            "cairn://p/prj/2/1/builder/task/explore",
            "cairn://p/prj/devops",
            "cairn://p/prj/devops/task/explore",
        ] {
            assert!(home_has_batches(home), "{home}");
            assert_eq!(
                batch_handle(Some(home), call, "req-1"),
                "cairn:~/calls/496",
                "{home}"
            );
            assert_eq!(
                batch_uri_under(home, call, "req-1"),
                format!("{home}/calls/496")
            );
        }
        for home in [
            "cairn://p/prj/services/svc-1",
            "cairn://p/prj/devops/services/monitor",
        ] {
            assert!(!home_has_batches(home), "{home}");
            assert_eq!(
                batch_handle(Some(home), call, "req-1"),
                "cairn://p/prj/requests/req-1",
                "{home}"
            );
            assert_eq!(
                batch_uri_under(home, call, "req-1"),
                "cairn://p/prj/requests/req-1",
                "{home}"
            );
        }
    }

    #[test]
    fn a_batch_without_a_call_is_never_given_a_batch_address() {
        let home = "cairn://p/prj/2/1/builder";
        assert_eq!(
            BatchNumber::of(Some(12), Some(3)),
            Some(BatchNumber::Call(12))
        );
        assert_eq!(
            batch_uri_under(home, BatchNumber::of(None, Some(3)), "req-1"),
            format!("{home}/batches/3"),
            "a batch numbered before calls carried batches keeps its address"
        );
        assert_eq!(
            batch_handle(Some(home), None, "req-1"),
            "cairn://p/prj/requests/req-1"
        );
        assert_eq!(
            batch_uri_under(home, None, "req-1"),
            "cairn://p/prj/requests/req-1"
        );
        assert_eq!(batch_handle(None, None, "req-1"), "cairn:@/requests/req-1");
    }

    #[test]
    fn a_batch_in_preparation_names_its_phase_cell_and_start() {
        use cairn_common::executor_protocol::{PreparationPhase, PreparingCellRequest};
        let since = chrono::DateTime::parse_from_rfc3339("2026-12-04T05:43:39Z")
            .unwrap()
            .timestamp_millis();
        let setup = PreparingCellRequest {
            request_id: "req-1".into(),
            attempt_id: "attempt".into(),
            command: "cargo test".into(),
            cell_id: Some("slot-490".into()),
            phase: PreparationPhase::Setup,
            detail: Some("bun install --frozen-lockfile".into()),
            preparing_since_unix_ms: since as u64,
            phase_since_unix_ms: since as u64 + 8_000,
        };
        let progress = BatchProgress::Preparing {
            on: "local".into(),
            preparation: setup.clone(),
        };
        assert_eq!(
            progress.describe(since + 292_000),
            "preparing on `local` since 05:43:39 UTC (4m 52s); no command has started: \
             running project setup in cell `slot-490` (`bun install --frozen-lockfile`), for 4m 44s"
        );
        assert_eq!(
            progress.stage(),
            "preparing on local (running project setup)"
        );

        let cold = BatchProgress::Preparing {
            on: "local".into(),
            preparation: PreparingCellRequest {
                cell_id: None,
                phase: PreparationPhase::Materializing,
                detail: Some("from nothing: the clone from slot-429 was declined".into()),
                phase_since_unix_ms: since as u64,
                ..setup
            },
        };
        assert_eq!(
            cold.describe(since + 5_000),
            "preparing on `local` since 05:43:39 UTC (5s); no command has started: \
             materializing a cell: from nothing: the clone from slot-429 was declined, for 5s"
        );
        assert_eq!(
            LiveState::Preparing { on: "local".into() }.sentence(),
            "`local` is preparing it; none of its commands has started yet"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancellation_request_survives_until_report_without_relabelling_success() {
        let orch = orch_with_job().await;
        let db = &orch.db.local;
        let mut row = running("cancel-attribution");
        row.settlement = Some(super::super::PersistedSettlement::for_test(
            None, None, None,
        ));
        insert(db, &row).await.unwrap();
        insert(db, &running("captured")).await.unwrap();
        let by = "cairn://p/cairn/execution (reason: stuck placement)";
        let first = super::super::DurableCancel {
            by: by.into(),
            at_ms: 0,
        };
        for id in ["cancel-attribution", "captured"] {
            record_cancel(db, id, &first).await.unwrap();
            record_cancel(db, id, &super::super::DurableCancel::now("operator"))
                .await
                .unwrap();
        }
        let stale = serde_json::to_string(&row.settlement).unwrap();
        note_on_settlement(
            db,
            "cancel-attribution",
            SettlementNote::LateCancel("first late cancel".into()),
        )
        .await
        .unwrap();
        assert!(bind_granted(db, "cancel-attribution", true, &stale)
            .await
            .unwrap());
        let bound = load(db, "cancel-attribution").await.unwrap().unwrap();
        assert_eq!(
            bound.settlement.as_ref().unwrap().cancelled.as_ref(),
            Some(&first)
        );
        assert_eq!(
            bound.settlement.as_ref().unwrap().late_cancel.as_deref(),
            Some("first late cancel")
        );
        discard_granted(&orch, db, "cancel-attribution", &stale)
            .await
            .unwrap();
        let restored = load(db, "cancel-attribution").await.unwrap().unwrap();
        assert_eq!(restored.state, DetachedState::Parked);
        assert_eq!(
            restored.settlement.as_ref().unwrap().cancelled.as_ref(),
            Some(&first)
        );
        assert_eq!(
            restored.settlement.as_ref().unwrap().late_cancel.as_deref(),
            Some("first late cancel")
        );
        let bare: Vec<Option<String>> = db
            .query_all(
                "SELECT settlement_json FROM run_batch_detached WHERE request_id='captured'",
                (),
                |row| row.opt_text(0),
            )
            .await
            .unwrap();
        assert_eq!(bare, vec![None]);
        assert_eq!(
            attributed_result(db, "captured", "it was cancelled", "stopped")
                .await
                .unwrap(),
            "stopped"
        );
        record_snapshot(
            db,
            "cancel-attribution",
            &super::super::SnapshotAttribution {
                ran_commit: "abc123".into(),
                branch: "agent/test".into(),
                current_commit: Some("abc123".into()),
                requested_commit: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(
            attributed_result(db, "cancel-attribution", "it passed", "success")
                .await
                .unwrap(),
            "success"
        );
        let text = attributed_result(db, "cancel-attribution", "it was cancelled", "stopped")
            .await
            .unwrap();
        settle_answered_inline(&orch, db, "cancel-attribution", "it was cancelled", &text).await;
        let batch = load(db, "cancel-attribution").await.unwrap().unwrap();
        assert_eq!(
            batch.settlement.as_ref().and_then(|s| s.cancelled.clone()),
            Some(first)
        );
        assert!(notices(db).await.is_empty());
    }
    async fn notices(db: &LocalDb) -> Vec<String> {
        crate::messages::side_channel::peek_pending_side_channel_for_job_async(db, "job")
            .await
            .unwrap()
            .iter()
            .map(|notice| notice.render())
            .collect()
    }

    type Nudges = Vec<Option<crate::messages::delivery::NudgeOutcome>>;

    static NUDGES: std::sync::LazyLock<
        std::sync::Mutex<std::collections::HashMap<String, Nudges>>,
    > = std::sync::LazyLock::new(Default::default);

    pub(super) fn note_nudge(
        job_id: &str,
        outcome: Option<&crate::messages::delivery::NudgeOutcome>,
    ) {
        NUDGES
            .lock()
            .unwrap()
            .entry(job_id.to_string())
            .or_default()
            .push(outcome.cloned());
    }

    fn nudges(job_id: &str) -> Nudges {
        NUDGES
            .lock()
            .unwrap()
            .get(job_id)
            .cloned()
            .unwrap_or_default()
    }

    async fn waiting(db: &LocalDb, job_id: &str) -> Vec<String> {
        db.query_all(
            "SELECT source_kind FROM suppressed_wakes WHERE job_id=?1 AND delivered_at IS NULL ORDER BY id",
            params![job_id.to_string()],
            |row| row.text(0),
        )
        .await
        .unwrap()
    }

    async fn leave_waiting(db: &LocalDb, job_id: &str, request_id: &str) {
        let batch = DetachedBatch {
            job_id: job_id.into(),
            ..running(request_id)
        };
        insert(db, &batch).await.unwrap();
        let settled = Finish::Settled {
            verdict: "succeeded",
            output: "kept output",
            commit_id: None,
        };
        finish(db, request_id, settled, true)
            .await
            .unwrap()
            .expect("it was running");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_ended_jobs_notices_are_settled_once_and_never_wake_it() {
        let orch = orch_with_job().await;
        let db = orch.db.local.clone();
        db.execute_script(
            "INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
               VALUES('i-merged','p',2,'M','merged','active','none',1,1);
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle)
               VALUES('e-old','r','i','p','running',1,1,'superseded');
             INSERT INTO jobs(id, project_id, issue_id, execution_id, status, current_session_id, created_at, updated_at)
               VALUES('ended-complete','p','i',NULL,'complete','s-complete',1,1),
                     ('ended-cancelled','p','i',NULL,'cancelled',NULL,1,1),
                     ('ended-merged','p','i-merged',NULL,'running','s-merged',1,1),
                     ('ended-superseded','p','i','e-old','running',NULL,1,1);
             INSERT INTO sessions(id, job_id, backend, status, terminal_reason, sequence, created_at, updated_at)
               VALUES('s-complete','ended-complete','claude','closed','node_removed',1,1,1),
                     ('s-merged','ended-merged','claude','closed','issue_merged',1,1,1);",
        )
        .await
        .unwrap();
        let jobs = [
            ("ended-complete", "its session is closed"),
            ("ended-cancelled", "it is cancelled"),
            ("ended-merged", "its session is closed"),
            ("ended-superseded", "its execution was superseded"),
        ];
        for (job, _) in jobs {
            leave_waiting(&db, job, &format!("req-{job}")).await;
        }
        db.write(|c| {
            Box::pin(async move {
                queue_notice_as(
                    c,
                    &late_notice_id("req-ended-complete"),
                    "ended-complete",
                    "req-ended-complete",
                    "a late result",
                    chrono::Utc::now().timestamp(),
                    None,
                )
                .await
            })
        })
        .await
        .unwrap();
        assert_eq!(waiting(&db, "ended-complete").await.len(), 2);

        sweep_unreported(&orch).await;
        let mut settled = Vec::new();
        for (job, reason) in jobs {
            let row = load(&db, &format!("req-{job}")).await.unwrap().unwrap();
            let notice = row.notice_undeliverable.expect(job);
            assert_eq!(notice.reason, reason, "{job}");
            settled.push(notice);
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        for _ in 0..3 {
            sweep_unreported(&orch).await;
        }
        for ((job, _), first) in jobs.into_iter().zip(settled) {
            let row = load(&db, &format!("req-{job}")).await.unwrap().unwrap();
            assert_eq!(row.notice_undeliverable, Some(first), "{job}");
            assert_eq!(row.state, DetachedState::Settled, "{job}");
            assert_eq!(row.output.as_deref(), Some("kept output"), "{job}");
            assert!(waiting(&db, job).await.is_empty(), "{job}");
            assert_eq!(nudges(job), vec![], "{job}");
        }

        insert(
            &db,
            &DetachedBatch {
                job_id: "ended-complete".into(),
                ..running("req-fresh")
            },
        )
        .await
        .unwrap();
        assert!(settle_and_deliver(&orch, &db, "req-fresh", "succeeded", "fresh").await);
        let fresh = load(&db, "req-fresh").await.unwrap().unwrap();
        assert!(fresh.notice_undeliverable.is_some());
        assert_eq!(nudges("ended-complete"), vec![]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_live_jobs_notice_waits_out_a_closed_session_and_a_hold() {
        use crate::messages::delivery::NudgeOutcome;
        let orch = orch_with_job().await;
        let db = orch.db.local.clone();
        db.execute_script(
            "INSERT INTO jobs(id, project_id, issue_id, node_name, uri_segment, status, current_session_id, created_at, updated_at)
               VALUES('live-rotating','p','i','rotating','rotating','running','s-old',1,1),
                     ('live-held','p','i','held','held','pending','s-held',1,1);
             INSERT INTO sessions(id, job_id, backend, status, terminal_reason, sequence, created_at, updated_at)
               VALUES('s-old','live-rotating','claude','closed','node_removed',1,1,1),
                     ('s-held','live-held','codex','open',NULL,1,1,1);
             INSERT INTO provider_limit_holds(id, job_id, backend, boundary_source, kind, subject, created_at, updated_at)
               VALUES('hold','live-held','codex','unknown','launch','its codex model',1,1);",
        )
        .await
        .unwrap();
        leave_waiting(&db, "live-rotating", "req-rotating").await;
        leave_waiting(&db, "live-held", "req-held").await;
        for _ in 0..2 {
            sweep_unreported(&orch).await;
        }
        assert_eq!(nudges("live-rotating"), vec![]);
        let held = nudges("live-held");
        assert_eq!(held.len(), 2);
        assert!(
            held.iter()
                .all(|outcome| matches!(outcome, Some(NudgeOutcome::Held(_)))),
            "{held:?}"
        );
        assert_eq!(waiting(&db, "live-rotating").await, vec!["run_batch"]);
        assert_eq!(waiting(&db, "live-held").await, vec!["run_batch"]);

        db.execute_script(
            "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES('s-new','live-rotating','claude','open',2,2,2);
             UPDATE jobs SET current_session_id='s-new' WHERE id='live-rotating';
             UPDATE provider_limit_holds SET state='resolved', resolved_at=2 WHERE id='hold';",
        )
        .await
        .unwrap();
        sweep_unreported(&orch).await;
        assert_eq!(nudges("live-rotating").len(), 1);
        let lifted = nudges("live-held");
        assert_eq!(lifted.len(), 3);
        assert!(
            !matches!(lifted[2], Some(NudgeOutcome::Held(_))),
            "{lifted:?}"
        );
        for request_id in ["req-rotating", "req-held"] {
            let row = load(&db, request_id).await.unwrap().unwrap();
            assert_eq!(row.notice_undeliverable, None, "{request_id}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn settling_a_run_batch_notice_leaves_a_durable_wait_notice_queued() {
        let orch = orch_with_job().await;
        let db = orch.db.local.clone();
        db.execute(
            "INSERT INTO jobs(id, project_id, issue_id, status, created_at, updated_at) VALUES('mixed','p','i','cancelled',1,1)",
            (),
        )
        .await
        .unwrap();
        leave_waiting(&db, "mixed", "req-mixed").await;
        db.write(|c| {
            Box::pin(async move {
                crate::messages::side_channel::queue_owed_notice(
                    c,
                    "wait-notice",
                    "mixed",
                    crate::orchestrator::wakes::SOURCE_KIND_DURABLE_WAIT,
                    "wait-1",
                    "a wait's result",
                    chrono::Utc::now().timestamp(),
                )
                .await
            })
        })
        .await
        .unwrap();
        sweep_unreported(&orch).await;
        assert_eq!(waiting(&db, "mixed").await, vec!["durable_wait"]);
        assert_eq!(nudges("mixed").len(), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn finishing_a_batch_queues_its_notice_in_the_same_write() {
        let orch = orch_with_job().await;
        let db: &LocalDb = &orch.db.local;
        let mut row = running("req-1");
        row.settlement = Some(super::super::PersistedSettlement::for_test(
            None, None, None,
        ));
        insert(db, &row).await.unwrap();
        let attribution = super::super::SnapshotAttribution {
            ran_commit: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
            branch: "feature".into(),
            current_commit: Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into()),
            requested_commit: None,
        };
        record_snapshot(db, "req-1", &attribution).await.unwrap();
        let (settled, _) = finish(
            db,
            "req-1",
            Finish::Settled {
                verdict: "succeeded",
                output: "ok",
                commit_id: None,
            },
            true,
        )
        .await
        .unwrap()
        .expect("it was running");
        assert!(settled.notified_ms.is_some());
        assert_eq!(notices(db).await, vec![notice_sentence(&settled)]);
        assert_eq!(
            settled
                .settlement
                .as_ref()
                .unwrap()
                .snapshot_attribution
                .as_ref(),
            Some(&attribution),
        );
        assert_eq!(settled.commit_id, None, "input is not a produced commit");

        assert!(finish(db, "req-1", Finish::Lost { evidence: "x" }, true)
            .await
            .unwrap()
            .is_none());
        assert_eq!(notices(db).await.len(), 1);

        insert(db, &running("req-2")).await.unwrap();
        settle_answered_inline(&orch, db, "req-2", "succeeded", "inline").await;
        assert_eq!(
            load(db, "req-2").await.unwrap().unwrap().state,
            DetachedState::Settled
        );
        assert_eq!(
            notices(db).await.len(),
            1,
            "an inline answer owes no notice"
        );

        let mut inline = running("req-parked-inline");
        inline.reason = INLINE_CAPTURE.into();
        insert(db, &inline).await.unwrap();
        settle_after_park(&orch, db, &inline.request_id, "succeeded", "resumed").await;
        assert_eq!(
            notices(db).await.len(),
            1,
            "normal park owes no second delivery"
        );
        assert_eq!(
            load(db, &inline.request_id).await.unwrap().unwrap().state,
            DetachedState::Settled
        );

        let mut transferred = running("req-parked-transferred");
        transferred.reason = INLINE_CAPTURE.into();
        insert(db, &transferred).await.unwrap();
        detach_inline(&orch, db, &transferred.request_id, "its wait was abandoned")
            .await
            .unwrap();
        settle_after_park(&orch, db, &transferred.request_id, "succeeded", "notice").await;
        assert_eq!(
            notices(db).await.len(),
            2,
            "transferred delivery owes one notice"
        );

        insert(db, &running("req-3")).await.unwrap();
        let lost = mark_lost(&orch, db, "req-3", "its machine's enrolment is gone")
            .await
            .unwrap()
            .unwrap();
        assert!(notices(db).await.contains(&notice_sentence(&lost)));
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_detached_batch_still_reports_to_its_job_after_its_idle_process_is_released() {
        for grounds in [
            crate::orchestrator::lifecycle::RetireGrounds::PipePressure,
            crate::orchestrator::lifecycle::RetireGrounds::PipeBudget,
        ] {
            detached_batch_reports_after_release(grounds).await;
        }
    }

    async fn detached_batch_reports_after_release(
        grounds: crate::orchestrator::lifecycle::RetireGrounds,
    ) {
        let mut orch = orch_with_job().await;
        orch.warm_gc = Some(std::sync::Arc::new(
            crate::agent_process::gc::WarmProcessGC::new(6),
        ));
        let db = orch.db.local.clone();
        db.execute_script(
            "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES('session','job','claude','open',1,1,1);
             INSERT INTO runs(id, job_id, session_id, status, created_at, updated_at)
               VALUES('run','job','session','live',1,1);
             INSERT INTO job_terminals(id,job_id,session_id,command,status,created_at,slug)
               VALUES('terminal','job','terminal-session','sleep 100','running',1,'dev');",
        )
        .await
        .unwrap();
        insert(&db, &running("req-1")).await.unwrap();
        let mut handle =
            crate::agent_process::process::RunHandle::test_handle(Some("session"), Some("job"));
        handle.transition_to_warm();
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("run".into(), handle);
        let released = crate::orchestrator::lifecycle::retire_unowned_idle(&orch, "run", grounds);
        assert!(released.is_ok(), "{released:?}");

        assert!(settle_and_deliver(&orch, &db, "req-1", "succeeded", "ok").await);
        let settled = load(&db, "req-1").await.unwrap().unwrap();
        assert!(notices(&db).await.contains(&notice_sentence(&settled)));
        for (sql, expected) in [
            ("SELECT status FROM sessions WHERE id='session'", "open"),
            (
                "SELECT status FROM job_terminals WHERE id='terminal'",
                "running",
            ),
        ] {
            assert_eq!(
                db.query_opt_text(sql, ()).await.unwrap().as_deref(),
                Some(expected)
            );
        }
    }
    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::single_element_loop)]
    async fn a_detached_batchs_ending_serves_the_replay_once_no_other_hold_remains() {
        for settled_first in [true] {
            let orch = orch_with_job().await;
            let db: &LocalDb = &orch.db.local;
            let repo = orch.config_dir.join("repo");
            let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &repo);
            std::fs::create_dir_all(&store).unwrap();
            db.execute(
                "UPDATE projects SET repo_path=?1 WHERE id='p'",
                (repo.to_string_lossy().into_owned(),),
            )
            .await
            .unwrap();
            db.execute("UPDATE jobs SET branch='agent/held' WHERE id='job'", ())
                .await
                .unwrap();
            let request = crate::orchestrator::conflict_session::queue_replay_request(
                db,
                "p",
                &store,
                "main",
                "0000",
                "agent/held",
                None,
                false,
                None,
            )
            .await
            .unwrap();
            db.execute(
                "UPDATE jj_reconcile_items SET replay_resolution='unreadable' WHERE replay_request_id=?1",
                (request.id.clone(),),
            )
            .await
            .unwrap();
            for request in ["req-settled", "req-lost"] {
                let mut held = running(request);
                held.commits = true;
                insert(db, &held).await.unwrap();
                assert!(load(db, request).await.unwrap().unwrap().holds_branch);
            }
            let mut published = running("req-published");
            published.commits = true;
            insert(db, &published).await.unwrap();
            db.execute(
                "UPDATE run_batch_detached SET published_ms=1 WHERE request_id='req-published'",
                (),
            )
            .await
            .unwrap();
            let (terminal, released) = finish(
                db,
                "req-published",
                Finish::Lost {
                    evidence: "gone after publication",
                },
                false,
            )
            .await
            .unwrap()
            .unwrap();
            assert!(!released, "publication already discharged the branch hold");
            assert!(!terminal.holds_branch);
            assert!(finish(
                db,
                "req-published",
                Finish::Lost {
                    evidence: "repeated report"
                },
                false,
            )
            .await
            .unwrap()
            .is_none());
            let mut queued = running("req-ungranted");
            queued.commits = true;
            queued.state = DetachedState::Parked;
            insert(db, &queued).await.unwrap();
            assert!(
                !load(db, "req-ungranted")
                    .await
                    .unwrap()
                    .unwrap()
                    .holds_branch
            );
            let pending = || async {
                crate::orchestrator::conflict_session::list_pending_replay_requests(db)
                    .await
                    .unwrap()
                    .len()
            };
            let end_one = |settled: bool| {
                let orch = orch.clone();
                async move {
                    let db: &LocalDb = &orch.db.local;
                    if settled {
                        assert!(
                            settle_and_deliver(&orch, db, "req-settled", "succeeded", "ok").await
                        );
                    } else {
                        assert!(mark_lost(
                            &orch,
                            db,
                            "req-lost",
                            "its machine's enrolment is gone"
                        )
                        .await
                        .unwrap()
                        .is_some());
                    }
                    let request = if settled { "req-settled" } else { "req-lost" };
                    assert!(!load(db, request).await.unwrap().unwrap().holds_branch);
                }
            };

            end_one(settled_first).await;
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            assert_eq!(
                pending().await,
                1,
                "a release while another batch holds the branch must leave the replay queued (settled first: {settled_first})"
            );

            end_one(!settled_first).await;
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
            while pending().await > 0 {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "the last hold's release never served the deferred replay (settled first: {settled_first})"
                );
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        }
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_batch_with_an_open_adoption_is_never_written_lost() {
        let orch = orch_with_job().await;
        let db: &LocalDb = &orch.db.local;
        insert(db, &running("req-1")).await.unwrap();
        db.execute(
            "INSERT INTO run_batch_adopted_outcomes(request_id,attempt_id,job_id,executor_id,machine,outcome_json,state,received_ms) VALUES('req-1','a','job','exec-a','exec-a','{}','publishing',1)",
            (),
        )
        .await
        .unwrap();
        assert!(cancel_unheld(&orch, db, "req-1", "operator")
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            load(db, "req-1").await.unwrap().unwrap().state,
            DetachedState::Running
        );
        assert!(
            settle_and_deliver(&orch, db, "req-1", "succeeded", "ok").await,
            "the adopted result itself still settles it"
        );
    }
    async fn journal(
        db: &LocalDb,
        request_id: &str,
        incarnation: &str,
        sequence: i64,
        state: &str,
        executor_id: Option<&str>,
    ) {
        db.execute(
            "INSERT INTO execution_queue(event_id,entry_id,sequence,runner_incarnation,request_id,attempt_id,project_id,state,executor_id,constraints_json,scoring_json,horizon_unix_ms,created_at) VALUES(?1,?2,?3,?4,?5,'attempt','p',?6,?7,'{}','{}',0,?8)",
            params![
                format!("{request_id}:{state}:{sequence}"),
                format!("entry-{request_id}"),
                sequence,
                incarnation,
                request_id,
                state,
                executor_id,
                1_000 + sequence
            ],
        )
        .await
        .unwrap();
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_restart_detached_batch_is_judged_by_the_machine_that_claimed_it() {
        let db = std::sync::Arc::new(db_with_job().await);
        let placed_on = |executor_id: &str| {
            Some(super::super::PersistedSettlement::for_test(
                None,
                None,
                Some(super::super::PlacedOn {
                    executor_id: executor_id.into(),
                    name: executor_id.into(),
                }),
            ))
        };
        insert(
            &db,
            &DetachedBatch {
                settlement: placed_on("bgsrv-mac"),
                ..running("req-recorded")
            },
        )
        .await
        .unwrap();
        insert(&db, &running("req-journal")).await.unwrap();
        for (sequence, state, executor) in [
            (1, "queued", None),
            (2, "offered", Some("bgsrv-mac")),
            (3, "claimed", Some("bgsrv-mac")),
            (4, "completed", Some("bgsrv-mac")),
        ] {
            journal(&db, "req-journal", "runner-old", sequence, state, executor).await;
        }
        insert(&db, &running("req-host")).await.unwrap();
        insert(&db, &running("req-unclaimed")).await.unwrap();
        journal(&db, "req-unclaimed", "runner-old", 1, "queued", None).await;
        journal(
            &db,
            "req-unclaimed",
            "runner-old",
            2,
            "offered",
            Some("bgsrv-ub2"),
        )
        .await;
        db.execute(
            "INSERT INTO execution_queue_closed_incarnations(runner_incarnation,closed_by,expired_entries,closed_at) VALUES('runner-old','runner-new',1,5000)",
            (),
        )
        .await
        .unwrap();
        insert(
            &db,
            &DetachedBatch {
                settlement: placed_on("bgsrv-ub2"),
                ..running("req-away")
            },
        )
        .await
        .unwrap();

        let orch = orch_with_db(db.clone());
        let _frames = orch
            .fleet
            .attach_reported_machine_for_test("bgsrv-mac", &[]);
        orch.fleet
            .declare_enrolled_remote("bgsrv-ub2", "bgsrv-ub2", "linux", "x86_64");

        assert_eq!(sweep_unreported(&orch).await, 4);
        let host = load(&db, "req-host").await.unwrap().unwrap();
        assert_eq!(host.state, DetachedState::Lost);
        assert_eq!(host.lost_evidence.as_deref(), Some(RAN_INSIDE_CAIRN));
        assert!(notice_sentence(&host).contains("Cairn restarted before it answered"));
        for id in ["req-recorded", "req-journal"] {
            let row = load(&db, id).await.unwrap().unwrap();
            assert_eq!(row.state, DetachedState::Lost, "{id}");
        }
        let unclaimed = load(&db, "req-unclaimed").await.unwrap().unwrap();
        assert_eq!(unclaimed.state, DetachedState::Lost);

        let away = load(&db, "req-away").await.unwrap().unwrap();
        assert_eq!(away.state, DetachedState::Running);
        let live = live_state(&orch, &away);
        assert_eq!(
            live,
            LiveState::Awaiting {
                machines: vec!["bgsrv-ub2".into()]
            }
        );
    }
    #[test]
    fn a_listed_completion_settles_with_what_survived() {
        let completion: cairn_common::executor_protocol::CellCompletion =
            serde_json::from_value(serde_json::json!({
                "requestId": "req-1",
                "attemptId": "a",
                "commandClass": "other",
                "command": "cargo test",
                "priority": "reviewCheck",
                "queuedAtUnixMs": 1,
                "finishedAtUnixMs": 2,
                "durationMs": 1,
                "verdict": "failed",
                "failureOutputTail": "test x ... FAILED",
                "servedAtUnixMs": 2
            }))
            .unwrap();
        let (verdict, output) = completion_result(&completion, true);
        assert_eq!(verdict, "failed");
        assert!(output.ends_with("test x ... FAILED"), "{output}");
    }
    #[test]
    fn the_notice_names_the_handle_the_verdict_and_what_it_committed() {
        assert_eq!(
            notice_sentence(&batch(DetachedState::Settled, false, None)),
            "Your run batch 'cargo test' (cairn:@/requests/req-1) finished: succeeded, committed nothing."
        );
        assert_eq!(
            notice_sentence(&batch(
                DetachedState::Settled,
                true,
                Some("0123456789abcdef0123")
            )),
            "Your run batch 'cargo test' (cairn:@/requests/req-1) finished: succeeded, commit 0123456789ab."
        );
        assert_eq!(
            notice_sentence(&batch(DetachedState::Lost, true, None)),
            "Your run batch 'cargo test' (cairn:@/requests/req-1) can no longer report (its machine's enrolment is gone); its outcome is unknown, and the handle shows what was recorded."
        );
    }
    #[test]
    fn an_unsettled_row_reads_where_its_request_stands() {
        let queued = LiveState::Unplaced {
            wait: "waiting to be placed since 2026-11-07T03:46:44Z (360s); `local` declined it (ProjectProvisioning): project p is provisioning for request holder".into(),
        };
        let row = running("req-1");
        assert!(summary_line(&row, "cairn://p/x/1/1/builder", &queued)
            .ends_with("queued, not yet placed on any machine"));
        let refusal = reissue_refusal_text(
            &batch_handle(None, Some(BatchNumber::Call(1)), "req"),
            &queued,
        );
        assert!(
            refusal.contains("already in flight as `cairn:~/calls/1`"),
            "{refusal}"
        );
        assert!(refusal.contains("ProjectProvisioning"), "{refusal}");
        assert!(
            refusal.contains("`cairn:~/calls/1` shows where it stands now"),
            "{refusal}"
        );
        assert!(summary_line(
            &row,
            "cairn://p/x/1/1/builder",
            &LiveState::Placed {
                on: "bgsrv-ub".into()
            }
        )
        .ends_with("running on `bgsrv-ub`"));
        let parked = LiveState::Parked {
            waiting: "waiting for the job's residency on bgsrv-mac: running `batch-1`".into(),
        };
        let refusal = reissue_refusal_text(
            &batch_handle(None, Some(BatchNumber::Call(2)), "req"),
            &parked,
        );
        assert!(
            refusal.contains("already in flight as `cairn:~/calls/2`"),
            "{refusal}"
        );
        assert!(refusal.contains("running `batch-1`"), "{refusal}");
        assert!(refusal.contains("holds no branch"), "{refusal}");
    }
    #[test]
    fn every_handle_text_names_the_batch_wait_for_its_handle() {
        let handle = "cairn://p/x/1/1/builder/batches/4";
        let line = "waitFor:{kind:\"batch\",ref:\"cairn://p/x/1/1/builder/batches/4\"}";
        let queued = LiveState::Placed { on: "m".into() };
        for text in [
            detach_answer_text(handle, "r"),
            detach_answer_parked_text(handle, "r", "waiting for room"),
            steered_answer_text(handle, "system"),
            steered_unplaced_answer_text(handle, "system", "waiting for room"),
            turn_ended_answer_text(handle),
            background_answer_text(handle, "r"),
            reissue_refusal_text(handle, &queued),
        ] {
            assert!(text.contains(line), "{text}");
        }
        assert!(!turn_suspended_answer_text(handle).contains("waitFor"));
    }
    #[test]
    fn the_detach_answer_says_nothing_was_cancelled_and_names_the_handle() {
        assert_eq!(
            detach_answer_text(
                &batch_handle(None, Some(BatchNumber::Call(1)), "req"),
                "the project store was busy past its answer deadline"
            ),
            "This batch is still running. Cairn could not suspend this call (the project store was busy past its answer deadline), so the call answers now instead. Nothing was cancelled. When it settles, Cairn delivers its result to this job as a notice, and you can read it and its whole lifecycle any time at `cairn:~/calls/1`. Do not re-run it. To pause until it settles, wait on it: `run({commands:[{waitFor:{kind:\"batch\",ref:\"cairn:~/calls/1\"}}]})`."
        );
        assert!(
            !crate::runs::batches::records::envelope_reports_run_failure(&detach_answer_text(
                &batch_handle(None, Some(BatchNumber::Call(1)), "req"),
                "x"
            ))
        );
    }
    #[test]
    fn every_detached_ending_releases_its_branch_hold_through_end() {
        // WHY: This source audit uses column-zero closing braces to delimit top-level test modules.
        fn production(source: &str) -> String {
            let mut kept = String::new();
            let mut rest = source;
            while let Some(start) = rest.find("#[cfg(test)]\nmod ") {
                kept.push_str(&rest[..start]);
                let module = &rest[start..];
                let close = module.find("\n}\n").map_or(module.len(), |at| at + 3);
                rest = &module[close..];
            }
            kept.push_str(rest);
            kept
        }
        fn body<'a>(source: &'a str, signature: &str) -> &'a str {
            let start = source
                .find(signature)
                .unwrap_or_else(|| panic!("`{signature}` is not in detached.rs"));
            let rest = &source[start + signature.len()..];
            let close = rest.find("\n}\n").expect("a top-level body ends");
            &rest[..close]
        }
        let own = production(include_str!("detached.rs"));
        let state_write = "UPDATE run_batch_detached SET state";
        assert_eq!(own.matches(state_write).count(), 4);
        assert!(body(&own, "async fn finish(").contains(state_write));
        let admission = body(&own, "pub(crate) async fn mark_admitted(");
        assert!(
            admission.contains("SET state='running',") && admission.contains("AND state='parked'"),
            "legacy admission only admits a parked row"
        );
        let binding = body(&own, "pub async fn bind_granted(");
        assert!(binding.contains("SET state='running',") && binding.contains("settlement_json="));
        let rollback = body(&own, "pub(crate) async fn discard_granted(");
        assert!(
            rollback.contains("SET state='parked',") && rollback.contains("AND state='running'")
        );
        let release = "base_advance::on_branch_hold_released";
        assert!(body(&own, "async fn end(").contains(release));
        let published = body(&own, "pub(crate) async fn release_published(");
        assert!(
            published.contains(release) && published.contains("AND published_ms IS NULL"),
            "publication releases a hold once, for the row it moved"
        );
        assert_eq!(
            own.matches(&format!("{release}(")).count(),
            3,
            "only ending, publication, and withdrawal release a detached batch's hold"
        );
        assert_eq!(
            own.matches("finish(").count(),
            2,
            "`finish` is called only by `end`"
        );
        assert!(body(&own, "async fn end(").contains("finish(db,"));
        for (name, other) in [
            (
                "run/mod.rs",
                production(include_str!(
                    "../../../../cairn-mcp/src/handlers/run/mod.rs"
                )),
            ),
            (
                "durable_suspend.rs",
                production(include_str!("../durable_suspend.rs")),
            ),
            ("run/adopted.rs", production(include_str!("adopted.rs"))),
        ] {
            for update in other.split("UPDATE run_batch_detached SET ").skip(1) {
                let assignments = update.split(" WHERE ").next().unwrap();
                assert!(
                    !assignments.split(',').any(|assignment| {
                        assignment.split('=').next().unwrap().trim() == "state"
                    }),
                    "{name} writes a detached row's state outside `finish`"
                );
            }
        }
    }
}
