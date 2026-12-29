use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use cairn_db::turso::params;
use tokio::sync::mpsc;

use crate::callback::types::McpCallbackRequest;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;

const FIRST_SAMPLE: Duration = Duration::from_secs(1);
// WHY: often enough that a command of a few seconds is seen at all.
const LOOK_EVERY: Duration = Duration::from_secs(5);
const SAMPLE_EVERY: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    Answered,
    Resumed,
    Detached,
    Refused,
    Cancelled,
    Dropped,
}

impl End {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Answered => "answered",
            Self::Resumed => "resumed",
            Self::Detached => "detached",
            Self::Refused => "refused",
            Self::Cancelled => "cancelled",
            Self::Dropped => "dropped",
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Description {
    pub label: Option<String>,
    pub item_count: usize,
    pub sequential: bool,
    pub declared_timeout_ms: Option<i64>,
    pub verdict_branch: Option<String>,
    pub cwd: String,
    pub selector_json: Option<String>,
    pub stated: Option<cairn_common::executor_protocol::StatedAdmission>,
}

pub fn declared_timeout_ms(timeouts: &[Option<u32>], sequential: bool) -> Option<i64> {
    let bounds: Option<Vec<i64>> = timeouts
        .iter()
        .map(|timeout| timeout.map(i64::from))
        .collect();
    let bounds = bounds.filter(|bounds| !bounds.is_empty())?;
    Some(if sequential {
        bounds.iter().sum()
    } else {
        bounds.iter().copied().max().unwrap_or(0)
    })
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Execution {
    pub attempt_id: String,
    pub executor_id: String,
    pub machine: String,
    pub generation: Option<i64>,
    pub cell_id: Option<String>,
    pub pid: Option<i64>,
    pub started_ms: i64,
    pub cpu_milli: Option<i64>,
    pub resident_bytes: Option<i64>,
    pub measured_ms: Option<i64>,
}

impl Execution {
    #[doc(hidden)]
    pub fn of(
        machine: String,
        generation: u64,
        request: &cairn_common::executor_protocol::ExecutingCellRequest,
    ) -> Self {
        let usage = request.live_usage.as_ref();
        Self {
            attempt_id: request.attempt_id.clone(),
            executor_id: request.executor_id.clone(),
            machine,
            generation: i64::try_from(generation).ok(),
            cell_id: Some(request.cell_id.clone()).filter(|cell| !cell.is_empty()),
            pid: request.process_ids.first().map(|pid| i64::from(*pid)),
            started_ms: request.started_at_unix_ms as i64,
            cpu_milli: usage
                .filter(|usage| usage.window_ms > 0)
                .map(|usage| (usage.window_cpu_ms.saturating_mul(1000) / usage.window_ms) as i64),
            resident_bytes: usage
                .and_then(|usage| usage.resident_bytes)
                .map(|bytes| bytes as i64),
            measured_ms: usage.map(|usage| usage.measured_at_unix_ms as i64),
        }
    }
}

#[doc(hidden)]
pub struct ExecutionResult {
    outcome: &'static str,
    ran_commit: Option<String>,
    result_ms: Option<i64>,
    item_count: i64,
}

impl ExecutionResult {
    fn from_process(
        items: &[cairn_common::executor_protocol::ProcessBatchItemOutcome],
        metadata: &cairn_common::executor_protocol::CellExecutionMeta,
    ) -> Option<Self> {
        if items.is_empty() || items.iter().any(|item| item.suspended) {
            return None;
        }
        Some(Self {
            outcome: if items.iter().any(|item| !item.succeeded) {
                "failed"
            } else {
                "succeeded"
            },
            ran_commit: metadata.checkout_commit.clone(),
            result_ms: i64::try_from(metadata.finished_at_unix_ms)
                .ok()
                .filter(|ms| *ms > 0),
            item_count: i64::try_from(items.len()).ok()?,
        })
    }
}

#[doc(hidden)]
pub enum Write {
    Describe(Description),
    Result(ExecutionResult),
    Look {
        started_ms: i64,
    },
    Claimed {
        reserved_memory_bytes: i64,
        hold_claimed_ms: Option<i64>,
    },
    Released {
        alone_waited_ms: Option<i64>,
        at_ms: i64,
    },
    Pinned {
        executor_id: Option<String>,
        basis: Option<&'static str>,
    },
    Unpinned {
        from_executor_id: String,
        shortfall: &'static str,
    },
    End {
        end: End,
        detail: Option<String>,
        output_bytes: Option<i64>,
        at_ms: i64,
    },
}

struct Receipt {
    request_id: String,
    tool_use_id: Option<String>,
    turn_id: Option<String>,
    commits: bool,
    received_ms: i64,
    incarnation: Option<String>,
    recorded: Recorded,
}

pub const PAYLOAD_CAP_BYTES: usize = 256 * 1024;
pub const SCOPED_PAYLOAD_CAP_BYTES: usize = 2 * 1024 * 1024;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Recorded {
    pub scoped_tool: bool,
    pub payload_json: Option<String>,
    pub payload_bytes: i64,
    pub patches_json: Option<String>,
    pub replayed_from: Option<String>,
    pub input_bytes: Option<i64>,
    pub pinned_metrics_json: Option<String>,
    pub call_number: Option<i64>,
}

impl Recorded {
    pub fn of(
        payload: &super::types::RunPayload,
        input: &serde_json::Value,
        rerun: Option<(Option<&str>, &[super::types::RunPatch])>,
    ) -> Self {
        let pins: std::collections::BTreeMap<_, _> = payload
            .commands
            .iter()
            .enumerate()
            .filter_map(|(i, item)| item.pinned_metrics.as_ref().map(|pins| (i, pins)))
            .collect();
        let mut stored = payload.clone();
        stored.commit_msg = None;
        stored.conflict_markers_reason = None;
        let json = serde_json::to_string(&stored).unwrap_or_default();
        let payload_bytes = i64::try_from(json.len()).unwrap_or(i64::MAX);
        let scoped_tool = payload
            .commands
            .iter()
            .any(|item| item.scoped_tool.is_some());
        let cap = if scoped_tool {
            SCOPED_PAYLOAD_CAP_BYTES
        } else {
            PAYLOAD_CAP_BYTES
        };
        Self {
            scoped_tool,
            payload_json: (!json.is_empty() && json.len() <= cap).then_some(json),
            payload_bytes,
            pinned_metrics_json: (!pins.is_empty())
                .then(|| serde_json::to_string(&pins).expect("metric pins serialize")),
            patches_json: rerun
                .filter(|(_, patches)| !patches.is_empty())
                .and_then(|(_, patches)| serde_json::to_string(patches).ok()),
            replayed_from: rerun.and_then(|(source, _)| source.map(str::to_owned)),
            input_bytes: serde_json::to_string(input)
                .ok()
                .and_then(|text| i64::try_from(text.len()).ok()),
            call_number: None,
        }
    }
}

#[derive(Clone, Debug)]
pub enum StoredPayload {
    Stored {
        payload: Box<super::types::RunPayload>,
        patches: Vec<super::types::RunPatch>,
    },
    OverCap {
        bytes: i64,
    },
    Withheld {
        incident: String,
    },
    Absent,
}

pub async fn load_payload(db: &LocalDb, request_id: &str) -> Result<StoredPayload, String> {
    use cairn_core_base::storage::RowExt;
    use cairn_db::storage::quarantine::{quarantine, RUN_BATCH_PAYLOAD_SINK};
    if let Some(incident) = quarantine()
        .snapshot()
        .withheld_by(RUN_BATCH_PAYLOAD_SINK, request_id)
    {
        return Ok(StoredPayload::Withheld {
            incident: incident.to_owned(),
        });
    }
    let row = db
        .query_opt(
            "SELECT payload_json, payload_bytes, patches_json FROM run_batch_payloads WHERE request_id=?1",
            (request_id.to_owned(),),
            |row| Ok((row.opt_text(0)?, row.i64(1)?, row.opt_text(2)?)),
        )
        .await
        .map_err(|error| error.to_string())?;
    let Some((json, bytes, patches)) = row else {
        return Ok(StoredPayload::Absent);
    };
    let Some(json) = json else {
        return Ok(StoredPayload::OverCap { bytes });
    };
    let payload = serde_json::from_str(&json)
        .map_err(|error| format!("batch {request_id}'s stored payload does not parse: {error}"))?;
    let patches = patches
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .map_err(|error| format!("batch {request_id}'s stored patches do not parse: {error}"))?
        .unwrap_or_default();
    Ok(StoredPayload::Stored {
        payload: Box::new(payload),
        patches,
    })
}

#[derive(Default)]
pub struct Ledger {
    tx: OnceLock<mpsc::UnboundedSender<Write>>,
    ended: AtomicBool,
    refusal: Mutex<Option<String>>,
    number: OnceLock<super::detached::BatchNumber>,
}

impl Ledger {
    pub async fn open(
        &self,
        orch: &Orchestrator,
        request: &McpCallbackRequest,
        request_id: &str,
        commits: bool,
        received_ms: i64,
        recorded: Recorded,
    ) {
        let call_number = recorded.call_number;
        let Some(run_id) = request.run_id.as_deref().filter(|id| !id.is_empty()) else {
            return;
        };
        if self.tx.get().is_some() {
            return;
        }
        let receipt = Receipt {
            request_id: request_id.to_owned(),
            tool_use_id: request.tool_use_id.clone(),
            turn_id: orch.process_state.get_current_turn_id(run_id),
            commits,
            received_ms,
            incarnation: orch.fleet.runner_incarnation().map(str::to_owned),
            recorded,
        };
        let db = match cairn_core_base::run_context::lookup_run_routed(&orch.db, request).await {
            Ok((ctx, db)) => {
                if let Err(error) =
                    insert(&db, &receipt, &ctx.job_id, &ctx.run_id, &ctx.project_id).await
                {
                    log::warn!(
                        "run batch {} has no ledger row: {error}",
                        receipt.request_id
                    );
                    return;
                }
                db
            }
            Err(error) => {
                log::debug!(
                    "run batch {} is not recorded in the request ledger: {error}",
                    receipt.request_id
                );
                return;
            }
        };
        match super::detached::BatchNumber::of(call_number, None) {
            Some(number) => {
                let _ = self.number.set(number);
            }
            None => log::warn!("run batch {} has no recorded call", receipt.request_id),
        }
        let (tx, rx) = mpsc::unbounded_channel();
        if self.tx.set(tx).is_err() {
            return;
        }
        cairn_common::task::spawn(write_ledger(orch.clone(), db, receipt.request_id, rx));
    }

    pub fn number(&self) -> Option<super::detached::BatchNumber> {
        self.number.get().copied()
    }

    fn send(&self, write: Write) {
        if let Some(tx) = self.tx.get() {
            let _ = tx.send(write);
        }
    }

    pub fn describe(&self, description: Description) {
        self.send(Write::Describe(description));
    }

    pub(crate) fn look(&self) {
        self.send(Write::Look {
            started_ms: chrono::Utc::now().timestamp_millis(),
        });
    }

    pub(crate) fn claimed(
        &self,
        reservation: &cairn_common::executor_protocol::ResourceReservation,
    ) {
        self.send(Write::Claimed {
            reserved_memory_bytes: i64::try_from(reservation.memory_charge_bytes())
                .unwrap_or(i64::MAX),
            hold_claimed_ms: reservation
                .stated_exclusive()
                .then(|| chrono::Utc::now().timestamp_millis()),
        });
    }

    pub(crate) fn released(&self, alone_waited_ms: Option<u64>) {
        self.send(Write::Released {
            alone_waited_ms: alone_waited_ms.map(|ms| i64::try_from(ms).unwrap_or(i64::MAX)),
            at_ms: chrono::Utc::now().timestamp_millis(),
        });
    }

    pub fn pinned(
        &self,
        executor_id: Option<&str>,
        basis: Option<&cairn_common::executor_protocol::PinBasis>,
    ) {
        use cairn_common::executor_protocol::PinBasis;
        self.send(Write::Pinned {
            executor_id: executor_id.map(str::to_string),
            basis: executor_id.and(basis).map(|basis| match basis {
                PinBasis::Bound { .. } => "bound",
                PinBasis::Warmth => "warmth",
            }),
        });
    }

    pub fn unpinned(&self, from_executor_id: &str, shortfall: &'static str) {
        self.send(Write::Unpinned {
            from_executor_id: from_executor_id.to_string(),
            shortfall,
        });
    }

    pub(super) fn record_process_result(
        &self,
        items: &[cairn_common::executor_protocol::ProcessBatchItemOutcome],
        metadata: &cairn_common::executor_protocol::CellExecutionMeta,
    ) {
        if let Some(result) = ExecutionResult::from_process(items, metadata) {
            self.send(Write::Result(result));
        }
    }

    pub fn note_refusal(&self, detail: &str) {
        let mut refusal = self.refusal.lock().unwrap_or_else(|p| p.into_inner());
        if refusal.is_none() {
            *refusal = Some(detail.trim().to_owned());
        }
    }

    pub(crate) fn refusal(&self) -> Option<String> {
        self.refusal
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    pub fn end(&self, end: End, detail: Option<String>, output_bytes: Option<usize>) {
        if self.ended.swap(true, Ordering::SeqCst) {
            return;
        }
        self.send(Write::End {
            end,
            detail,
            output_bytes: output_bytes.and_then(|bytes| i64::try_from(bytes).ok()),
            at_ms: chrono::Utc::now().timestamp_millis(),
        });
    }
}

async fn write_ledger(
    orch: Orchestrator,
    db: std::sync::Arc<LocalDb>,
    id: String,
    mut rx: mpsc::UnboundedReceiver<Write>,
) {
    let mut sampler = Sampler::default();
    let mut progress = ProgressWriter::default();
    // WHY: Opened before any item can run, so a follower never claims this batch.
    let _writing = ProgressClaim::take(&id);
    let mut ticker =
        tokio::time::interval_at(tokio::time::Instant::now() + FIRST_SAMPLE, LOOK_EVERY);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // WHY: the channel closes when the batch's last holder lets go, not when its
    // call ends: a detached or dropped call's batch keeps reporting here.
    loop {
        tokio::select! {
            write = rx.recv() => match write {
                None => {
                    sampler.flush(&db, &id).await;
                    progress.finish(&orch, &db, &id).await;
                    return;
                }
                Some(Write::Describe(description)) => {
                    if let Err(error) = describe(&db, &id, &description).await {
                        log::warn!("run batch {id}: could not record what it became: {error}");
                    }
                }
                Some(Write::Result(result)) => {
                    if let Err(error) = record_result(&db, &id, &result).await {
                        log::warn!("run batch {id}: could not record execution result: {error}");
                    }
                }
                Some(Write::Look { started_ms }) => {
                    sampler.look(&orch, &db, &id).await;
                    progress.look(&orch, &db, &id).await;
                    if let Err(error) = record_start(&db, &id, started_ms).await {
                        log::warn!("run batch {id}: could not record its first item start: {error}");
                    }
                }
                Some(Write::Claimed { reserved_memory_bytes, hold_claimed_ms }) => {
                    if let Err(error) = record_claim(&db, &id, reserved_memory_bytes, hold_claimed_ms).await {
                        log::warn!("run batch {id}: could not record its claim: {error}");
                    }
                }
                Some(Write::Released { alone_waited_ms, at_ms }) => {
                    if let Err(error) = record_release(&db, &id, alone_waited_ms, at_ms).await {
                        log::warn!("run batch {id}: could not record its release: {error}");
                    }
                }
                Some(Write::Pinned { executor_id, basis }) => {
                    if let Err(error) = record_pin(&db, &id, executor_id.as_deref(), basis).await {
                        log::warn!("run batch {id}: could not record its pin: {error}");
                    }
                }
                Some(Write::Unpinned { from_executor_id, shortfall }) => {
                    if let Err(error) = record_unpin(&db, &id, &from_executor_id, shortfall).await {
                        log::warn!("run batch {id}: could not record its release: {error}");
                    }
                }
                Some(Write::End { end: kind, detail, output_bytes, at_ms }) => {
                    sampler.look(&orch, &db, &id).await;
                    sampler.flush(&db, &id).await;
                    progress.look(&orch, &db, &id).await;
                    if kind != End::Detached {
                        progress.finish(&orch, &db, &id).await;
                    }
                    if let Err(error) = end(&db, &id, kind, detail.as_deref(), output_bytes, at_ms).await {
                        log::warn!("run batch {id}: could not record its end ({}): {error}", kind.as_str());
                    }
                }
            },
            _ = ticker.tick() => {
                sampler.look(&orch, &db, &id).await;
                progress.look(&orch, &db, &id).await;
            }
        }
    }
}

static PROGRESS_WRITERS: std::sync::LazyLock<Mutex<std::collections::HashSet<String>>> =
    std::sync::LazyLock::new(Default::default);

struct ProgressClaim(String);

impl ProgressClaim {
    fn take(id: &str) -> Option<Self> {
        PROGRESS_WRITERS
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(id.to_owned())
            .then(|| Self(id.to_owned()))
    }
}

impl Drop for ProgressClaim {
    fn drop(&mut self) {
        PROGRESS_WRITERS
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.0);
    }
}

pub(super) fn has_writer(id: &str) -> bool {
    PROGRESS_WRITERS
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .contains(id)
}

// WHY: a batch an earlier runner process received can outlive it; following
// it keeps it persisted, emitted and readable live as before the restart.
pub(crate) fn start_progress_followers(orch: &Orchestrator) {
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        let mut declined = std::collections::HashSet::<String>::new();
        let mut ticker = tokio::time::interval(LOOK_EVERY);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            ticker.tick().await;
            for id in orch.fleet.reported_progress_requests() {
                if declined.contains(&id) {
                    continue;
                }
                let Some(claim) = ProgressClaim::take(&id) else {
                    continue;
                };
                let db = orch.db.local.clone();
                match batch_ended(&db, &id).await {
                    Ok(Some(false)) => {}
                    Ok(_) => {
                        if declined.len() > 4096 {
                            declined.clear();
                        }
                        declined.insert(id);
                        continue;
                    }
                    // WHY: An unreadable store says nothing: the claim drops and
                    // the next sweep asks again.
                    Err(error) => {
                        log::debug!("run batch {id}: could not read whether it ended: {error}");
                        continue;
                    }
                }
                cairn_common::task::spawn(follow_progress(orch.clone(), db, id, claim));
            }
        }
    });
}

// WHY: silence is never an end, and an unreadable store says nothing either
// way, so only a durable record ends a follower.
#[doc(hidden)]
pub async fn batch_ended(db: &LocalDb, id: &str) -> Result<Option<bool>, String> {
    use cairn_core_base::storage::RowExt;
    db.query_opt(
        "SELECT (r.\"end\" IS NOT NULL AND r.\"end\" <> 'detached') \
             OR EXISTS (SELECT 1 FROM run_batch_detached d WHERE d.request_id = r.request_id AND d.state IN ('settled', 'lost')) \
             OR EXISTS (SELECT 1 FROM run_batch_adopted_outcomes a WHERE a.request_id = r.request_id) \
         FROM run_batch_requests r WHERE r.request_id = ?1",
        (id.to_owned(),),
        |row| Ok(row.i64(0)? != 0),
    )
    .await
    .map_err(|error| error.to_string())
}

#[doc(hidden)]
pub async fn stored_progress(
    db: &LocalDb,
    id: &str,
) -> Result<Vec<super::progress::ItemProgress>, String> {
    use cairn_core_base::storage::RowExt;
    let json = db
        .query_opt(
            "SELECT progress_json FROM run_batch_requests WHERE request_id=?1",
            (id.to_owned(),),
            |row| row.opt_text(0),
        )
        .await
        .map_err(|error| error.to_string())?
        .flatten();
    match json {
        None => Ok(Vec::new()),
        Some(json) => serde_json::from_str(&json).map_err(|error| error.to_string()),
    }
}

async fn follow_progress(
    orch: Orchestrator,
    db: std::sync::Arc<LocalDb>,
    id: String,
    _claim: ProgressClaim,
) {
    // WHY: Nothing is written until the row's own record is read: a follower that
    // started empty would overwrite the last progress of finished items.
    let stored = loop {
        match stored_progress(&db, &id).await {
            Ok(stored) => break stored,
            Err(error) => {
                log::debug!("run batch {id}: could not read its progress yet: {error}");
                tokio::time::sleep(LOOK_EVERY).await;
            }
        }
    };
    let mut progress = ProgressWriter {
        tracker: super::progress::Tracker::resumed(stored),
        ..ProgressWriter::default()
    };
    loop {
        progress.look(&orch, &db, &id).await;
        match batch_ended(&db, &id).await {
            Ok(Some(false)) => {}
            Ok(_) => break,
            // WHY: An unreadable store is not an end: keep following.
            Err(error) => log::debug!("run batch {id}: could not read whether it ended: {error}"),
        }
        tokio::time::sleep(LOOK_EVERY).await;
    }
    progress.finish(&orch, &db, &id).await;
}

#[derive(Default)]
struct ProgressWriter {
    tracker: super::progress::Tracker,
    uris: HashMap<u32, String>,
}

impl ProgressWriter {
    async fn look(&mut self, orch: &Orchestrator, db: &LocalDb, id: &str) {
        let sampled = orch.fleet.batch_progress(id);
        let now_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;
        let emissions = self.tracker.observe(sampled.as_ref(), now_ms);
        self.settle(orch, db, id, emissions).await;
        super::progress::publish(id, self.tracker.items());
    }

    async fn finish(&mut self, orch: &Orchestrator, db: &LocalDb, id: &str) {
        let emissions = self.tracker.finish();
        self.settle(orch, db, id, emissions).await;
        super::progress::forget(id);
    }

    async fn settle(
        &mut self,
        orch: &Orchestrator,
        db: &LocalDb,
        id: &str,
        emissions: Vec<super::progress::Emission>,
    ) {
        if let Some(json) = self.tracker.to_persist() {
            match record_progress(db, id, &json).await {
                Ok(()) => self.tracker.persisted(),
                Err(error) => log::warn!("run batch {id}: could not record its progress: {error}"),
            }
        }
        if emissions.is_empty() {
            return;
        }
        if self.uris.is_empty() {
            self.uris = output_uris(db, id).await;
        }
        for emission in emissions {
            if let Some(uri) = self.uris.get(&emission.item()) {
                let _ = orch
                    .services
                    .emitter
                    .emit(super::progress::EVENT, emission.payload(uri));
            }
        }
    }
}

async fn output_uris(db: &LocalDb, id: &str) -> HashMap<u32, String> {
    use cairn_core_base::storage::RowExt;
    db.query_opt(
        "SELECT output_uris_json FROM run_batch_requests WHERE request_id=?1",
        (id.to_owned(),),
        |row| row.opt_text(0),
    )
    .await
    .ok()
    .flatten()
    .flatten()
    .map(|json| super::progress::output_uris(&json))
    .unwrap_or_default()
}

async fn record_progress(db: &LocalDb, id: &str, json: &str) -> Result<(), String> {
    db.execute(
        "UPDATE run_batch_requests SET progress_json=?2 WHERE request_id=?1",
        params![id, json],
    )
    .await
    .map(drop)
    .map_err(|error| error.to_string())
}

#[derive(Default)]
struct Sampler {
    held: Option<Execution>,
    written: Option<(Execution, tokio::time::Instant)>,
}

impl Sampler {
    async fn look(&mut self, orch: &Orchestrator, db: &LocalDb, id: &str) {
        let Some(seen) = orch.executing_command(id) else {
            return;
        };
        let merged = match self.held.take() {
            Some(held) if held.attempt_id == seen.attempt_id => Execution {
                cpu_milli: held.cpu_milli.max(seen.cpu_milli),
                resident_bytes: held.resident_bytes.max(seen.resident_bytes),
                measured_ms: seen.measured_ms.or(held.measured_ms),
                ..seen
            },
            _ => seen,
        };
        let due = match &self.written {
            None => true,
            Some((written, at)) => {
                (&written.attempt_id, &written.cell_id, written.pid)
                    != (&merged.attempt_id, &merged.cell_id, merged.pid)
                    || at.elapsed() >= SAMPLE_EVERY
            }
        };
        self.held = Some(merged);
        if due {
            self.flush(db, id).await;
        }
    }

    async fn flush(&mut self, db: &LocalDb, id: &str) {
        let Some(held) = self.held.clone() else {
            return;
        };
        if self
            .written
            .as_ref()
            .is_some_and(|(written, _)| *written == held)
        {
            return;
        }
        match record_execution(db, id, &held).await {
            Ok(()) => self.written = Some((held, tokio::time::Instant::now())),
            Err(error) => log::warn!("run batch {id}: could not record where it runs: {error}"),
        }
    }
}

async fn insert(
    db: &LocalDb,
    receipt: &Receipt,
    job_id: &str,
    run_id: &str,
    project_id: &str,
) -> Result<(), String> {
    let recorded = &receipt.recorded;
    db.execute(
        "INSERT OR IGNORE INTO run_batch_requests \
         (request_id, tool_use_id, job_id, run_id, session_id, turn_id, project_id, commits, received_ms, incarnation, \
          replayed_from, input_bytes, pinned_metrics_json, scoped_tool, call_number) \
         VALUES (?1, ?2, ?3, ?4, (SELECT session_id FROM runs WHERE id=?4), ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
        params![
            receipt.request_id.as_str(),
            receipt.tool_use_id.as_deref(),
            job_id,
            run_id,
            receipt.turn_id.as_deref(),
            project_id,
            receipt.commits as i64,
            receipt.received_ms,
            receipt.incarnation.as_deref(),
            recorded.replayed_from.as_deref(),
            recorded.input_bytes,
            recorded.pinned_metrics_json.as_deref(),
            i64::from(recorded.scoped_tool),
            recorded.call_number,
        ],
    )
    .await
    .map_err(|error| error.to_string())?;
    if recorded.payload_bytes > 0 {
        db.execute(
            "INSERT OR IGNORE INTO run_batch_payloads \
             (request_id, job_id, payload_json, payload_bytes, patches_json, received_ms) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                receipt.request_id.as_str(),
                job_id,
                recorded.payload_json.as_deref(),
                recorded.payload_bytes,
                recorded.patches_json.as_deref(),
                receipt.received_ms,
            ],
        )
        .await
        .map_err(|error| error.to_string())?;
    }
    Ok(())
}

pub async fn record_first_output_dispatch(
    db: &LocalDb,
    id: &str,
    granted_at_unix_ms: i64,
) -> cairn_core_base::storage::DbResult<()> {
    db.execute(
        "UPDATE run_batch_requests SET first_process_dispatch_ms = ?2
         WHERE request_id = ?1 AND output_binding_complete IS NOT NULL
           AND first_process_dispatch_ms IS NULL",
        params![id, granted_at_unix_ms],
    )
    .await?;
    Ok(())
}

async fn describe(db: &LocalDb, id: &str, description: &Description) -> Result<(), String> {
    let stated = description.stated.unwrap_or_default();
    db.execute(
        "UPDATE run_batch_requests SET label=?2, item_count=?3, sequential=?4, declared_timeout_ms=?5, \
         verdict_branch=?6, cwd=?7, selector_json=?8, stated_class=?9, stated_floor_bytes=?10, \
         stated_exclusive=?11 WHERE request_id=?1",
        params![
            id,
            description.label.as_deref(),
            description.item_count as i64,
            description.sequential as i64,
            description.declared_timeout_ms,
            description.verdict_branch.as_deref(),
            description.cwd.as_str(),
            description.selector_json.as_deref(),
            stated.class.map(|class| class.as_str()),
            stated
                .memory_bytes
                .map(|bytes| i64::try_from(bytes).unwrap_or(i64::MAX)),
            stated.exclusive.then_some(1_i64),
        ],
    )
    .await
    .map(drop)
    .map_err(|error| error.to_string())
}

async fn record_claim(
    db: &LocalDb,
    id: &str,
    reserved_memory_bytes: i64,
    hold_claimed_ms: Option<i64>,
) -> Result<(), String> {
    db.execute(
        "UPDATE run_batch_requests SET reserved_memory_bytes=?2, hold_claimed_ms=?3, \
         hold_released_ms=NULL, alone_waited_ms=NULL WHERE request_id=?1",
        params![id, reserved_memory_bytes, hold_claimed_ms],
    )
    .await
    .map(drop)
    .map_err(|error| error.to_string())
}

async fn record_pin(
    db: &LocalDb,
    id: &str,
    executor_id: Option<&str>,
    basis: Option<&'static str>,
) -> Result<(), String> {
    db.execute(
        "UPDATE run_batch_requests SET pinned_executor_id=?2, pin_basis=?3 WHERE request_id=?1",
        params![id, executor_id, basis],
    )
    .await
    .map(drop)
    .map_err(|error| error.to_string())
}

async fn record_unpin(
    db: &LocalDb,
    id: &str,
    from_executor_id: &str,
    shortfall: &'static str,
) -> Result<(), String> {
    db.execute(
        "UPDATE run_batch_requests SET released_from=?2, released_shortfall=?3 \
         WHERE request_id=?1 AND released_from IS NULL",
        params![id, from_executor_id, shortfall],
    )
    .await
    .map(drop)
    .map_err(|error| error.to_string())
}

async fn record_release(
    db: &LocalDb,
    id: &str,
    alone_waited_ms: Option<i64>,
    at_ms: i64,
) -> Result<(), String> {
    db.execute(
        "UPDATE run_batch_requests SET alone_waited_ms=?2, \
         hold_released_ms=CASE WHEN hold_claimed_ms IS NULL THEN NULL ELSE ?3 END \
         WHERE request_id=?1",
        params![id, alone_waited_ms, at_ms],
    )
    .await
    .map(drop)
    .map_err(|error| error.to_string())
}

async fn record_start(db: &LocalDb, id: &str, started_ms: i64) -> Result<(), String> {
    db.execute(
        "UPDATE run_batch_requests SET started_ms=?2 WHERE request_id=?1 AND started_ms IS NULL",
        params![id, started_ms],
    )
    .await
    .map(drop)
    .map_err(|error| error.to_string())
}

async fn record_execution(db: &LocalDb, id: &str, execution: &Execution) -> Result<(), String> {
    db.execute(
        "UPDATE run_batch_requests SET attempt_id=?2, executor_id=?3, machine=?4, generation=?5, \
         cell_id=COALESCE(?6, cell_id), pid=COALESCE(?7, pid), started_ms=CASE WHEN ?8 > 0 THEN MIN(COALESCE(started_ms, ?8), ?8) ELSE started_ms END, \
         peak_cpu_milli=CASE WHEN ?9 IS NULL THEN peak_cpu_milli \
                             WHEN peak_cpu_milli IS NULL OR ?9 > peak_cpu_milli THEN ?9 \
                             ELSE peak_cpu_milli END, \
         peak_resident_bytes=CASE WHEN ?10 IS NULL THEN peak_resident_bytes \
                             WHEN peak_resident_bytes IS NULL OR ?10 > peak_resident_bytes THEN ?10 \
                             ELSE peak_resident_bytes END, \
         last_progress_ms=COALESCE(?11, last_progress_ms) \
         WHERE request_id=?1",
        params![
            id,
            execution.attempt_id.as_str(),
            execution.executor_id.as_str(),
            execution.machine.as_str(),
            execution.generation,
            execution.cell_id.as_deref(),
            execution.pid,
            execution.started_ms,
            execution.cpu_milli,
            execution.resident_bytes,
            execution.measured_ms,
        ],
    )
    .await
    .map(drop)
    .map_err(|error| error.to_string())
}

pub(super) async fn record_adopted_result(
    db: &LocalDb,
    id: &str,
    outcome: &cairn_common::executor_protocol::CellOutcome,
) {
    use cairn_common::executor_protocol::{CellOutcome, ProcessBatchItemOutcome};

    let CellOutcome::Completed {
        output, metadata, ..
    } = outcome
    else {
        return;
    };
    let result = serde_json::from_str::<Vec<ProcessBatchItemOutcome>>(output)
        .ok()
        .and_then(|items| ExecutionResult::from_process(&items, metadata));
    if let Some(result) = result {
        if let Err(error) = record_result(db, id, &result).await {
            log::warn!("run batch {id}: could not record adopted execution result: {error}");
        }
    }
}

async fn record_result(db: &LocalDb, id: &str, result: &ExecutionResult) -> Result<(), String> {
    db.execute(
        "UPDATE run_batch_requests SET result_outcome=?2, ran_commit=?3, result_ms=?4 \
         WHERE request_id=?1 AND result_outcome IS NULL AND (?2='failed' OR item_count=?5)",
        params![
            id,
            result.outcome,
            result.ran_commit.as_deref(),
            result.result_ms,
            result.item_count,
        ],
    )
    .await
    .map(drop)
    .map_err(|error| error.to_string())
}

pub(super) async fn end(
    db: &LocalDb,
    id: &str,
    end: End,
    detail: Option<&str>,
    output_bytes: Option<i64>,
    at_ms: i64,
) -> Result<(), String> {
    db.execute(
        "UPDATE run_batch_requests SET \"end\"=?2, end_detail=?3, output_bytes=COALESCE(?4, output_bytes), ended_ms=?5 \
         WHERE request_id=?1 AND \"end\" IS NULL",
        params![id, end.as_str(), detail, output_bytes, at_ms],
    )
    .await
    .map_err(|error| error.to_string())?;
    // WHY: an answered call settles its batch for waiters without any
    // detached row being written.
    super::detached::note_settlement();
    Ok(())
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;

    async fn next_call(db: &LocalDb, job_id: &str) -> Option<i64> {
        db.query_opt_i64(
            "SELECT COALESCE(MAX(call_number), 0) + 1 FROM run_batch_requests WHERE job_id=?1",
            (job_id.to_string(),),
        )
        .await
        .unwrap()
    }

    pub async fn seed(
        db: &LocalDb,
        request_id: &str,
        tool_use_id: &str,
        job_id: &str,
        run_id: &str,
        project_id: &str,
        received_ms: i64,
    ) {
        insert(
            db,
            &Receipt {
                request_id: request_id.into(),
                tool_use_id: Some(tool_use_id.into()),
                turn_id: Some("turn-1".into()),
                commits: false,
                received_ms,
                incarnation: Some("incarnation-1".into()),
                recorded: Recorded {
                    call_number: next_call(db, job_id).await,
                    ..Recorded::default()
                },
            },
            job_id,
            run_id,
            project_id,
        )
        .await
        .unwrap();
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn seed_recorded(
        db: &LocalDb,
        request_id: &str,
        tool_use_id: &str,
        job_id: &str,
        run_id: &str,
        project_id: &str,
        received_ms: i64,
        recorded: Recorded,
    ) {
        insert(
            db,
            &Receipt {
                request_id: request_id.into(),
                tool_use_id: Some(tool_use_id.into()),
                turn_id: Some("turn-1".into()),
                commits: false,
                received_ms,
                incarnation: Some("incarnation-1".into()),
                recorded: Recorded {
                    call_number: next_call(db, job_id).await,
                    ..recorded
                },
            },
            job_id,
            run_id,
            project_id,
        )
        .await
        .unwrap();
    }

    #[cfg(test)]
    pub(crate) fn claim_writer(id: &str) -> impl Drop {
        ProgressClaim::take(id).expect("no writer holds it")
    }

    pub async fn seed_description(db: &LocalDb, request_id: &str, description: &Description) {
        describe(db, request_id, description).await.unwrap();
    }

    pub async fn seed_execution(db: &LocalDb, request_id: &str, execution: &Execution) {
        record_execution(db, request_id, execution).await.unwrap();
    }

    pub async fn seed_end(
        db: &LocalDb,
        request_id: &str,
        kind: End,
        detail: Option<&str>,
        at_ms: i64,
    ) {
        end(db, request_id, kind, detail, Some(42), at_ms)
            .await
            .unwrap();
    }

    pub fn start_progress_followers(orch: &Orchestrator) {
        super::start_progress_followers(orch)
    }

    pub async fn record_progress(db: &LocalDb, id: &str, json: &str) -> Result<(), String> {
        super::record_progress(db, id, json).await
    }

    pub async fn record_execution(
        db: &LocalDb,
        id: &str,
        execution: &Execution,
    ) -> Result<(), String> {
        super::record_execution(db, id, execution).await
    }

    pub fn attach(ledger: &Ledger, tx: mpsc::UnboundedSender<Write>) {
        assert!(ledger.tx.set(tx).is_ok(), "the ledger already has a writer");
    }

    pub fn claimed(
        ledger: &Ledger,
        reservation: &cairn_common::executor_protocol::ResourceReservation,
    ) {
        ledger.claimed(reservation);
    }

    pub fn released(ledger: &Ledger, alone_waited_ms: Option<u64>) {
        ledger.released(alone_waited_ms);
    }

    pub fn record_process_result(
        ledger: &Ledger,
        items: &[cairn_common::executor_protocol::ProcessBatchItemOutcome],
        metadata: &cairn_common::executor_protocol::CellExecutionMeta,
    ) {
        ledger.record_process_result(items, metadata);
    }

    pub fn takes_writer(id: &str) -> bool {
        ProgressClaim::take(id).is_some()
    }

    pub async fn write_ledger(
        orch: Orchestrator,
        db: std::sync::Arc<LocalDb>,
        id: String,
        rx: mpsc::UnboundedReceiver<Write>,
    ) {
        super::write_ledger(orch, db, id, rx).await;
    }
}

impl Orchestrator {
    pub fn executing_command(&self, request_id: &str) -> Option<Execution> {
        let (name, generation, request) = self.fleet.executing_command(request_id)?;
        Some(Execution::of(name, generation, &request))
    }
}
