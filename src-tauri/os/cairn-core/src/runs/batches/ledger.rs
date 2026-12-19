//! `run_batch_requests`: one durable row per run-batch request, from the
//! call's arrival to its one end.
//!
//! The row is what `cairn://p/<project>/requests/<id>` reads first
//! ([`crate::resources::requests`]). The identity row is inserted on the
//! call's path when it arrives, because its insert stamps the batch's number
//! (its `batches/{n}` handle) and every reply that names the batch needs it.
//! Every later write belongs to one task per request, never on the call's path
//! or under the fleet lock: the call hands writes to the task through a
//! channel, and the task applies them in order. The task records what the
//! batch became once its items resolve, samples where it runs from the
//! machine's reports (the first look soon after receipt, then every
//! [`SAMPLE_EVERY`]), and writes the end once.
//!
//! It also keeps what the batch's caller stated about its admission
//! (cairn/8888), the charge its machine admitted it at, and, for a batch that
//! stated exclusive admission, the interval its machine was held for it
//! (cairn/8945). The execution thread's daily metrics read those columns
//! (docs/metrics.md, "Caller-stated admission").
//!
//! A process that ends with the call still open writes no end. That absence
//! is itself the fact: the row's `incarnation` names the runner that received
//! it, and the reader says that runner ended with the call open.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use cairn_db::turso::params;
use tokio::sync::mpsc;

use crate::callback::types::McpCallbackRequest;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;

/// When the first look at where the batch runs is taken.
const FIRST_SAMPLE: Duration = Duration::from_secs(1);
/// How often the writer looks at the machine's latest report, in memory:
/// often enough that a command of a few seconds is seen at all.
const LOOK_EVERY: Duration = Duration::from_secs(5);
/// How often a running batch's peaks and progress are written.
const SAMPLE_EVERY: Duration = Duration::from_secs(30);

/// How a request's call ended. Exactly one is written per request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    /// The call carried the batch's result.
    Answered,
    /// The call parked, and the batch's result resumed its turn.
    Resumed,
    /// The call answered with a handle; `run_batch_detached` holds the rest.
    Detached,
    /// The batch never ran: placement or admission refused it.
    Refused,
    /// A principal, or Cairn so the call could answer in time, cancelled it.
    Cancelled,
    /// The call's future was dropped before it answered.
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

/// What a request became once its items resolved.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Description {
    pub label: Option<String>,
    pub item_count: usize,
    pub sequential: bool,
    pub declared_timeout_ms: Option<i64>,
    pub verdict_branch: Option<String>,
    pub cwd: String,
    pub selector_json: Option<String>,
    /// What the items stated about their admission, as one statement
    /// ([`cairn_common::executor_protocol::StatedAdmission::of_batch`]).
    pub stated: Option<cairn_common::executor_protocol::StatedAdmission>,
}

/// The bound a batch declares: the sum of its items' timeouts when they run
/// in order, their maximum when they run together, and none when any item
/// leaves its own unbounded.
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

/// One look at where the request's command runs, from its machine's report.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Execution {
    pub attempt_id: String,
    pub executor_id: String,
    pub machine: String,
    pub generation: Option<i64>,
    pub cell_id: Option<String>,
    pub pid: Option<i64>,
    pub started_ms: i64,
    /// Cores times 1000 over the latest measured window.
    pub cpu_milli: Option<i64>,
    pub resident_bytes: Option<i64>,
    /// When the machine last measured the command's tree.
    pub measured_ms: Option<i64>,
}

impl Execution {
    /// The request's command as `machine` reports it in its latest snapshot.
    pub(crate) fn of(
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

enum Write {
    Describe(Description),
    /// An item started: retain its callback time even without a machine snapshot.
    Look {
        started_ms: i64,
    },
    /// A machine claimed the batch.
    Claimed {
        reserved_memory_bytes: i64,
        /// Set for a stated-exclusive batch: when its hold began.
        hold_claimed_ms: Option<i64>,
    },
    /// The machine's result for the claimed attempt reached the runner.
    Released {
        alone_waited_ms: Option<i64>,
        at_ms: i64,
    },
    /// An attempt is presented pinned (or not) on this basis.
    Pinned {
        executor_id: Option<String>,
        basis: Option<&'static str>,
    },
    /// Placement released the batch from a machine it was pinned to only
    /// for warmth.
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

/// The most serialized payload `run_batch_payloads` keeps. A larger batch
/// records its size and nothing else, and cannot be re-run by handle.
pub const PAYLOAD_CAP_BYTES: usize = 256 * 1024;
pub const SCOPED_PAYLOAD_CAP_BYTES: usize = 2 * 1024 * 1024;

/// What receipt records of the batch itself: what it runs, for a later
/// `run({from})`, and where it came from.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Recorded {
    pub scoped_tool: bool,
    /// The resolved batch, `None` when it was over [`PAYLOAD_CAP_BYTES`].
    pub payload_json: Option<String>,
    /// The serialized size of the resolved batch.
    pub payload_bytes: i64,
    /// The edits a re-run applied to produce it.
    pub patches_json: Option<String>,
    /// The request id of the batch a re-run came from.
    pub replayed_from: Option<String>,
    /// The size of the call's own normalized input.
    pub input_bytes: Option<i64>,
    pub pinned_metrics_json: Option<String>,
}

impl Recorded {
    /// The record of `payload`, the batch as it will run, received as `input`.
    /// What a batch commits with is never stored: a re-run commits only when
    /// its own call says so.
    pub fn of(
        payload: &super::types::RunPayload,
        input: &serde_json::Value,
        rerun: Option<(&str, &[super::types::RunPatch])>,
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
        stored.from = None;
        stored.patch = Vec::new();
        stored.timeout = None;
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
            replayed_from: rerun.map(|(source, _)| source.to_owned()),
            input_bytes: serde_json::to_string(input)
                .ok()
                .and_then(|text| i64::try_from(text.len()).ok()),
        }
    }
}

/// A batch's stored payload, as a re-run or its page finds it.
#[derive(Clone, Debug)]
pub enum StoredPayload {
    Stored {
        payload: Box<super::types::RunPayload>,
        patches: Vec<super::types::RunPatch>,
    },
    /// Over [`PAYLOAD_CAP_BYTES`] when it was received.
    OverCap { bytes: i64 },
    /// Quarantined by disclosure incident `incident`: the row is intact and
    /// served to no one.
    Withheld { incident: String },
    /// No row: evicted after [`cairn_db::storage::retention::BATCH_PAYLOAD_AGE_S`],
    /// or received before payloads were kept.
    Absent,
}

/// What `run_batch_payloads` holds for `request_id`. The one read of a stored
/// payload, so it is where the disclosure quarantine withholds one
/// (`SinkKind::RunBatchPayload`): every reader, the batch page and a re-run
/// alike, gets [`StoredPayload::Withheld`] for a quarantined row.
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

/// A request's ledger handle, held by its batch for its whole life.
#[derive(Default)]
pub struct Ledger {
    tx: OnceLock<mpsc::UnboundedSender<Write>>,
    ended: AtomicBool,
    /// Why placement refused the batch, when it did; its end names it.
    refusal: Mutex<Option<String>>,
    /// The number its identity row took within its job: its handle.
    number: OnceLock<u64>,
}

impl Ledger {
    /// Start recording a request. A call that belongs to no agent run has no
    /// project store to record into, and is not recorded.
    pub async fn open(
        &self,
        orch: &Orchestrator,
        request: &McpCallbackRequest,
        request_id: &str,
        commits: bool,
        received_ms: i64,
        recorded: Recorded,
    ) {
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
        match cairn_db::storage::address_numbers::number_of(
            &db,
            cairn_db::storage::address_numbers::Numbered::RunBatch,
            None,
            &receipt.request_id,
        )
        .await
        {
            Ok(Some(number)) => {
                let _ = self.number.set(number);
            }
            Ok(None) => log::warn!("run batch {} has no number", receipt.request_id),
            Err(error) => log::warn!("run batch {}: {error}", receipt.request_id),
        }
        let (tx, rx) = mpsc::unbounded_channel();
        if self.tx.set(tx).is_err() {
            return;
        }
        cairn_common::task::spawn(write_ledger(orch.clone(), db, receipt.request_id, rx));
    }

    /// The number the batch took within its job, once its row is written.
    pub fn number(&self) -> Option<u64> {
        self.number.get().copied()
    }

    fn send(&self, write: Write) {
        if let Some(tx) = self.tx.get() {
            // A closed channel is a writer that could not find the run's
            // store; it already said so.
            let _ = tx.send(write);
        }
    }

    pub fn describe(&self, description: Description) {
        self.send(Write::Describe(description));
    }

    /// An item of the batch started on its machine.
    pub(crate) fn look(&self) {
        self.send(Write::Look {
            started_ms: chrono::Utc::now().timestamp_millis(),
        });
    }

    /// A machine claimed the batch at `reservation`, the reservation it holds
    /// for it from now. Its memory is recorded at its whole charge (after any
    /// stated floor), and a stated-exclusive batch's hold begins here: the
    /// executor holds its machine alone from the claim. A later claim of a
    /// retried attempt replaces an earlier one.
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

    /// The claimed attempt's result reached the runner. The executor sends it
    /// only after giving back the command's occupancy, its tree reaped, so
    /// its receipt ends a stated-exclusive batch's hold. `alone_waited_ms` is
    /// the executor's pre-spawn wait to run alone, when it reported one.
    pub(crate) fn released(&self, alone_waited_ms: Option<u64>) {
        self.send(Write::Released {
            alone_waited_ms: alone_waited_ms.map(|ms| i64::try_from(ms).unwrap_or(i64::MAX)),
            at_ms: chrono::Utc::now().timestamp_millis(),
        });
    }

    /// The attempt about to be presented is pinned to `executor_id` on
    /// `basis`, or unpinned. The last attempt's pin is the one recorded.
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

    /// Placement released the batch from `from_executor_id`, which it was
    /// pinned to only for warmth, for `shortfall` (`ceiling` or
    /// `unavailable`). The first release is the one recorded.
    pub fn unpinned(&self, from_executor_id: &str, shortfall: &'static str) {
        self.send(Write::Unpinned {
            from_executor_id: from_executor_id.to_string(),
            shortfall,
        });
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

    /// Record how the call ended. Only the first end counts.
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
    // The writer lives as long as the batch's control does, not its call: a
    // detached or dropped call's batch keeps running, and its machine, peaks
    // and progress keep landing here after the call's end is written. The
    // channel closes when the batch's last holder lets go.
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
                Some(Write::Look { started_ms }) => {
                    sampler.look(&orch, &db, &id).await;
                    progress.look(&orch, &db, &id).await;
                    // Resident commands need not appear in the fleet snapshot,
                    // and short commands can disappear before it is sampled.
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
async fn batch_ended(db: &LocalDb, id: &str) -> Result<Option<bool>, String> {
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

async fn stored_progress(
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

/// What the writer has seen of where the command runs, held in memory
/// between writes: peaks rise with every look, and a write happens when the
/// command first appears or moves (a new attempt, cell or pid), or once
/// [`SAMPLE_EVERY`] has passed since the last.
#[derive(Default)]
struct Sampler {
    held: Option<Execution>,
    written: Option<(Execution, tokio::time::Instant)>,
}

impl Sampler {
    async fn look(&mut self, orch: &Orchestrator, db: &LocalDb, id: &str) {
        let Some(seen) = orch.fleet.executing_command(id) else {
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
          replayed_from, input_bytes, pinned_metrics_json, scoped_tool) \
         VALUES (?1, ?2, ?3, ?4, (SELECT session_id FROM runs WHERE id=?4), ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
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
        ],
    )
    .await
    .map_err(|error| error.to_string())?;
    // Written at receipt, before the batch is placed or refused: a batch that
    // never ran is exactly the one a fix-and-re-run needs.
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

/// Record the first accepted process dispatch, not offers or retry attempts.
/// Ineligible receipts have no binding outcome and do not enter the denominator.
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

/// A claim replaces whatever an earlier attempt's claim and release wrote.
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

/// A release ends a hold only where a claim began one.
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

/// The item-start callback is sufficient evidence of execution, even when
/// the machine's sampled process inventory has no entry for this batch.
async fn record_start(db: &LocalDb, id: &str, started_ms: i64) -> Result<(), String> {
    db.execute(
        "UPDATE run_batch_requests SET started_ms=?2 WHERE request_id=?1 AND started_ms IS NULL",
        params![id, started_ms],
    )
    .await
    .map(drop)
    .map_err(|error| error.to_string())
}

/// Where the command runs now. Peaks only rise; the earliest start wins.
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

async fn end(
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
    // A call that carried its batch's result settles the batch for anyone
    // waiting on it without a detached row ever being written.
    super::detached::note_settlement();
    Ok(())
}

/// Fixtures this module's tests share with other modules' and crates' tests.
#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;

    /// Seed a ledger row the way receipt writes it, for readers' tests.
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
                recorded: Recorded::default(),
            },
            job_id,
            run_id,
            project_id,
        )
        .await
        .unwrap();
    }

    /// Seed a ledger row with what receipt records of the batch itself.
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
                recorded,
            },
            job_id,
            run_id,
            project_id,
        )
        .await
        .unwrap();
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
}

#[cfg(test)]
pub(crate) mod tests {

    use super::*;
    use cairn_core_base::storage::RowExt;

    #[tokio::test]
    async fn progress_of_a_batch_that_outlived_its_runner_is_followed() {
        use cairn_common::batch_progress::{BatchItemProgress, ProgressFields, ProgressSnapshot};
        use cairn_common::executor_protocol::{ExecutorMessage, MachineSample};
        use cairn_common::wire_vocabulary::Measurement;

        let orch = crate::runs::batches::testing::env().await;
        let db = orch.db.local.clone();
        testing::seed(&db, "survivor", "tool", "job-1", "run-1", "p", 100).await;
        let now = chrono::Utc::now().timestamp_millis() as u64;
        let stored_row = serde_json::json!([
            {"item":0,"live":true,"receivedAtMs":50,
             "snapshot":{"phase":"prefill","current":2,"metrics":{"loss":0.8},"writtenAtUnixMs":now - 6_000,"sampledAtUnixMs":now - 5_000},
             "series":{"originUnixMs":now - 11_000,"seq":2,"stride":1,"t":[0,5],"n":[1,2],"y":{"loss":[0.9,0.8]}}},
            {"item":1,"live":false,"receivedAtMs":50,"snapshot":{"phase":"done","writtenAtUnixMs":1,"sampledAtUnixMs":2}}
        ]);
        db.execute(
            "UPDATE run_batch_requests SET progress_json=?2, pinned_metrics_json=?3 WHERE request_id=?1",
            params!["survivor", stored_row.to_string(), r#"{"0":["loss"],"1":[]}"#],
        )
        .await
        .unwrap();
        let _frames = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
        let generation = orch.fleet.link_generation("exec-a").unwrap();
        orch.fleet.handle_executor_message(
            "exec-a",
            generation,
            ExecutorMessage::MachineSampled {
                sample: MachineSample {
                    live_usage: Measurement::measured(now, Vec::new()),
                    batch_progress: vec![BatchItemProgress {
                        request_id: "survivor".into(),
                        attempt_id: "a".into(),
                        stream_id: "tool:0".into(),
                        snapshot: ProgressSnapshot {
                            fields: ProgressFields {
                                phase: Some("prefill".into()),
                                current: Some(3),
                                total: Some(9),
                                metrics: [("loss".to_owned(), 0.7)].into(),
                                ..Default::default()
                            },
                            written_at_unix_ms: now - 1_000,
                            sampled_at_unix_ms: now,
                        },
                    }],
                    ..MachineSample::default()
                },
            },
        );
        assert_eq!(orch.fleet.reported_progress_requests(), ["survivor"]);

        start_progress_followers(&orch);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let live = loop {
            if let Some(live) = super::super::progress::live("survivor") {
                break live;
            }
            assert!(tokio::time::Instant::now() < deadline, "never followed");
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        assert_eq!(live.len(), 2);
        assert!(live[0].live);
        assert_eq!(live[0].item, 0);
        assert_eq!(live[0].snapshot.fields.phase.as_deref(), Some("prefill"));
        assert!(
            !live[1].live,
            "the item that ended before the restart stays ended"
        );
        assert_eq!(live[1].snapshot.fields.phase.as_deref(), Some("done"));
        let stored = db
            .query_opt(
                "SELECT progress_json FROM run_batch_requests WHERE request_id='survivor'",
                (),
                |row| row.opt_text(0),
            )
            .await
            .unwrap()
            .flatten()
            .expect("the follower persisted it");
        assert!(stored.contains("\"phase\":\"prefill\""), "{stored}");
        assert!(stored.contains("\"phase\":\"done\""), "{stored}");
        let series = super::super::progress::item_series("survivor", 0, Some(&stored))
            .expect("the follower kept the stored series");
        assert_eq!(series.seq, 3, "{stored}");
        assert_eq!(
            series.x,
            [1, 2, 3],
            "the follower appended rather than restarting"
        );
        assert_eq!(series.metrics["loss"], [Some(0.9), Some(0.8), Some(0.7)]);
        assert!(ProgressClaim::take("survivor").is_none());
        let pins = db
            .query_one(
                "SELECT pinned_metrics_json FROM run_batch_requests WHERE request_id='survivor'",
                (),
                |row| row.opt_text(0),
            )
            .await
            .unwrap();
        assert_eq!(pins.as_deref(), Some(r#"{"0":["loss"],"1":[]}"#));
    }

    #[tokio::test]
    async fn only_a_durable_end_ends_a_followed_batch() {
        let orch = crate::runs::batches::testing::env().await;
        let db = orch.db.local.clone();
        assert_eq!(batch_ended(&db, "unknown").await, Ok(None));
        for (id, ending) in [
            ("silent", None),
            ("detached-call", Some("UPDATE run_batch_requests SET \"end\"='detached' WHERE request_id='detached-call'")),
            ("answered", Some("UPDATE run_batch_requests SET \"end\"='answered' WHERE request_id='answered'")),
            ("detached-settled", Some("INSERT INTO run_batch_detached (request_id, job_id, run_id, state, reason, created_ms) VALUES ('detached-settled', 'job-1', 'run-1', 'settled', 'r', 1)")),
            ("adopted", Some("INSERT INTO run_batch_adopted_outcomes (request_id, attempt_id, job_id, executor_id, machine, outcome_json, received_ms) VALUES ('adopted', 'a', 'job-1', 'e', 'm', '{}', 1)")),
        ] {
            testing::seed(&db, id, &format!("tool-{id}"), "job-1", "run-1", "p", 100).await;
            if let Some(sql) = ending {
                db.execute(sql, ()).await.unwrap();
            }
            let ended = !matches!(id, "silent" | "detached-call");
            assert_eq!(batch_ended(&db, id).await, Ok(Some(ended)), "{id}");
        }
    }

    #[tokio::test]
    async fn an_unreadable_record_is_an_error_not_an_answer() {
        let orch = crate::runs::batches::testing::env().await;
        let db = orch.db.local.clone();
        testing::seed(&db, "garbled", "tool-g", "job-1", "run-1", "p", 100).await;
        db.execute(
            "UPDATE run_batch_requests SET progress_json='[{not json' WHERE request_id='garbled'",
            (),
        )
        .await
        .unwrap();
        assert!(stored_progress(&db, "garbled").await.is_err());
        assert_eq!(stored_progress(&db, "absent").await, Ok(Vec::new()));
        db.execute(
            "ALTER TABLE run_batch_requests RENAME TO run_batch_requests_away",
            (),
        )
        .await
        .unwrap();
        assert!(batch_ended(&db, "garbled").await.is_err());
        assert!(stored_progress(&db, "garbled").await.is_err());
    }

    #[tokio::test]
    async fn item_callbacks_record_the_first_start_without_a_machine_snapshot() {
        let orch = crate::runs::batches::testing::env().await;
        let db = orch.db.local.clone();
        testing::seed(&db, "resident", "tool", "job-1", "run-1", "p", 100).await;
        assert!(orch.fleet.executing_command("resident").is_none());
        let (tx, rx) = mpsc::unbounded_channel();
        tx.send(Write::Look { started_ms: 200 }).unwrap();
        tx.send(Write::Look { started_ms: 300 }).unwrap();
        tx.send(Write::End {
            end: End::Answered,
            detail: None,
            output_bytes: None,
            at_ms: 400,
        })
        .unwrap();
        drop(tx);
        write_ledger(orch.clone(), db.clone(), "resident".into(), rx).await;
        let row = db
            .query_one(
                "SELECT started_ms, executor_id, ended_ms FROM run_batch_requests WHERE request_id='resident'",
                (),
                |row| Ok((row.i64(0)?, row.opt_text(1)?, row.i64(2)?)),
            )
            .await
            .unwrap();
        assert_eq!(row, (200, None, 400));
        for sampled_start in [150, 250, 0] {
            record_execution(
                &db,
                "resident",
                &Execution {
                    started_ms: sampled_start,
                    ..Execution::default()
                },
            )
            .await
            .unwrap();
            let started_ms = db
                .query_one(
                    "SELECT started_ms FROM run_batch_requests WHERE request_id='resident'",
                    (),
                    |row| row.i64(0),
                )
                .await
                .unwrap();
            assert_eq!(started_ms, 150);
        }

        testing::seed(&db, "sampled", "tool", "job-1", "run-1", "p", 100).await;
        record_execution(
            &db,
            "sampled",
            &Execution {
                started_ms: 150,
                ..Execution::default()
            },
        )
        .await
        .unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        tx.send(Write::Look { started_ms: 200 }).unwrap();
        drop(tx);
        write_ledger(orch, db.clone(), "sampled".into(), rx).await;
        let started_ms = db
            .query_one(
                "SELECT started_ms FROM run_batch_requests WHERE request_id='sampled'",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap();
        assert_eq!(started_ms, 150);
    }

    #[tokio::test]
    async fn a_stated_batch_records_its_statement_charge_and_hold() {
        use cairn_common::executor_protocol::{
            CellCommandClass, ResourceReservation, StatedAdmission, StatedReservation,
        };
        const GIB: i64 = 1 << 30;
        let orch = crate::runs::batches::testing::env().await;
        let db = orch.db.local.clone();
        // Apply what `writes` sends, in order, as the request's writer does.
        let replay = |id: &'static str, writes: &dyn Fn(&Ledger)| {
            let ledger = Ledger::default();
            let (tx, rx) = mpsc::unbounded_channel();
            ledger.tx.set(tx).unwrap();
            writes(&ledger);
            drop(ledger);
            write_ledger(orch.clone(), db.clone(), id.into(), rx)
        };
        let row = |id: &'static str| {
            db.query_one(
                "SELECT stated_class, stated_floor_bytes, stated_exclusive, reserved_memory_bytes, \
                 alone_waited_ms, hold_claimed_ms IS NOT NULL, hold_released_ms IS NOT NULL \
                 FROM run_batch_requests WHERE request_id=?1",
                (id.to_string(),),
                |row| {
                    Ok((
                        row.opt_text(0)?,
                        row.opt_i64(1)?,
                        row.opt_i64(2)?,
                        row.opt_i64(3)?,
                        row.opt_i64(4)?,
                        row.i64(5)? == 1,
                        row.i64(6)? == 1,
                    ))
                },
            )
        };
        // A floor raised the charge to 18 GiB, over the 12 GiB learned peak.
        let reservation = |exclusive| ResourceReservation {
            memory_bytes: 18 << 30,
            measured_peak_bytes: Some(12 << 30),
            stated: Some(StatedReservation {
                floor_bytes: Some(18 << 30),
                exclusive,
                companion_group: None,
            }),
            ..ResourceReservation::default()
        };

        testing::seed(&db, "alone", "tool", "job-1", "run-1", "p", 100).await;
        replay("alone", &|ledger| {
            ledger.describe(Description {
                stated: Some(StatedAdmission {
                    class: Some(CellCommandClass::ReleaseBuild),
                    memory_bytes: Some(18 << 30),
                    exclusive: true,
                    companion_group: None,
                }),
                ..Description::default()
            });
            // A retried attempt's claim replaces the first, release and all.
            ledger.claimed(&reservation(true));
            ledger.released(Some(1));
            ledger.claimed(&reservation(true));
        })
        .await;
        let statement = (Some("releaseBuild".to_string()), Some(18 * GIB), Some(1));
        let (class, floor, exclusive, reserved, waited, claimed, released) =
            row("alone").await.unwrap();
        assert_eq!((class, floor, exclusive), statement);
        assert_eq!(
            (reserved, waited, claimed, released),
            (Some(18 * GIB), None, true, false)
        );
        replay("alone", &|ledger| ledger.released(Some(4_000))).await;
        let (.., waited, claimed, released) = row("alone").await.unwrap();
        assert_eq!((waited, claimed, released), (Some(4_000), true, true));

        // Work that states only a floor holds nothing alone, so its release
        // ends no hold.
        testing::seed(&db, "floor", "tool", "job-1", "run-1", "p", 100).await;
        replay("floor", &|ledger| {
            ledger.describe(Description {
                stated: Some(StatedAdmission {
                    memory_bytes: Some(18 << 30),
                    ..StatedAdmission::default()
                }),
                ..Description::default()
            });
            ledger.claimed(&reservation(false));
            ledger.released(None);
        })
        .await;
        assert_eq!(
            row("floor").await.unwrap(),
            (
                None,
                Some(18 * GIB),
                None,
                Some(18 * GIB),
                None,
                false,
                false
            )
        );
    }

    #[tokio::test]
    async fn chart_pins_are_filed_by_item_and_survive_progress_flush() {
        let orch = crate::runs::batches::testing::env().await;
        let db = &orch.db.local;
        let input = serde_json::json!({
            "commands": [
                {"command": "true"},
                {"command": "true", "pinned_metrics": []},
                {"command": "true", "pinned_metrics": ["rate", "loss"]}
            ]
        });
        let payload = serde_json::from_value(input.clone()).unwrap();
        testing::seed(db, "legacy", "old", "job-1", "run-1", "p", 100).await;
        testing::seed_recorded(
            db,
            "pins",
            "new",
            "job-1",
            "run-1",
            "p",
            100,
            Recorded::of(&payload, &input, None),
        )
        .await;
        for (id, expected) in [
            ("legacy", None),
            ("pins", Some(r#"{"1":[],"2":["rate","loss"]}"#)),
        ] {
            record_progress(db, id, "[]").await.unwrap();
            let pins = db
                .query_one(
                    "SELECT pinned_metrics_json FROM run_batch_requests WHERE request_id=?1",
                    (id.to_owned(),),
                    |row| row.opt_text(0),
                )
                .await
                .unwrap();
            assert_eq!(pins.as_deref(), expected);
        }
    }

    /// Receipt keeps what the batch runs, never what it commits with, and the
    /// size of the call that asked for it; a batch over the cap keeps only
    /// its size.
    #[tokio::test]
    async fn receipt_records_the_batch_it_runs_without_its_commit() {
        use super::super::types::{RunPatch, RunPayload};
        let orch = crate::runs::batches::testing::env().await;
        let db = orch.db.local.clone();
        let payload: RunPayload = serde_json::from_value(serde_json::json!({
            "commands": [{"code": "print(rows[1])", "interpreter": "python"}],
            "commit_msg": "m",
            "conflict_markers_reason": "r",
            "branch": "main"
        }))
        .unwrap();
        let input = serde_json::json!({"from": "cairn:~/batches/1", "patch": []});
        let patches = [RunPatch {
            old_string: "rows[0]".into(),
            new_string: "rows[1]".into(),
            replace_all: None,
            item: None,
        }];
        let recorded = Recorded::of(&payload, &input, Some(("source", &patches)));
        testing::seed_recorded(&db, "rerun", "tool", "job-1", "run-1", "p", 100, recorded).await;
        let StoredPayload::Stored {
            payload: stored,
            patches: applied,
        } = load_payload(&db, "rerun").await.unwrap()
        else {
            panic!("payload stored");
        };
        assert_eq!(stored.commit_msg, None);
        assert_eq!(stored.conflict_markers_reason, None);
        assert_eq!(stored.branch.as_deref(), Some("main"));
        assert_eq!(stored.commands[0].code.as_deref(), Some("print(rows[1])"));
        assert_eq!(applied, patches);
        let (replayed_from, input_bytes) = db
            .query_one(
                "SELECT replayed_from, input_bytes FROM run_batch_requests WHERE request_id='rerun'",
                (),
                |row| Ok((row.opt_text(0)?, row.i64(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(replayed_from.as_deref(), Some("source"));
        assert_eq!(input_bytes, input.to_string().len() as i64);

        let huge: RunPayload = serde_json::from_value(serde_json::json!({
            "commands": [{"command": "x".repeat(PAYLOAD_CAP_BYTES)}]
        }))
        .unwrap();
        let recorded = Recorded::of(&huge, &serde_json::json!({}), None);
        testing::seed_recorded(&db, "huge", "tool", "job-1", "run-1", "p", 100, recorded).await;
        assert!(matches!(
            load_payload(&db, "huge").await.unwrap(),
            StoredPayload::OverCap { bytes } if bytes > PAYLOAD_CAP_BYTES as i64
        ));
        assert!(matches!(
            load_payload(&db, "nothing").await.unwrap(),
            StoredPayload::Absent
        ));

        // An intact row a disclosure incident quarantined is served to no
        // reader: its one loader withholds it.
        use cairn_db::storage::quarantine::{quarantine, QuarantineSet, RUN_BATCH_PAYLOAD_SINK};
        quarantine().install_for(
            db.path(),
            QuarantineSet::from_entries([(
                RUN_BATCH_PAYLOAD_SINK.to_string(),
                "rerun".to_string(),
                "incident-1".to_string(),
            )]),
        );
        let withheld = load_payload(&db, "rerun").await.unwrap();
        quarantine().install_for(db.path(), QuarantineSet::default());
        assert!(
            matches!(&withheld, StoredPayload::Withheld { incident } if incident == "incident-1"),
            "{withheld:?}"
        );
        assert!(
            db.query_opt_i64(
                "SELECT payload_bytes FROM run_batch_payloads WHERE request_id='rerun'",
                ()
            )
            .await
            .unwrap()
            .is_some(),
            "the row stays for forensics"
        );
    }

    #[test]
    fn a_declared_timeout_sums_in_order_and_takes_the_longest_together() {
        assert_eq!(declared_timeout_ms(&[Some(10), Some(20)], true), Some(30));
        assert_eq!(declared_timeout_ms(&[Some(10), Some(20)], false), Some(20));
        assert_eq!(declared_timeout_ms(&[Some(10), None], true), None);
        assert_eq!(declared_timeout_ms(&[], true), None);
    }
    #[test]
    fn an_execution_reads_cores_as_milli_and_the_first_pid() {
        let request: cairn_common::executor_protocol::ExecutingCellRequest =
            serde_json::from_value(serde_json::json!({
                "executorId": "exec-1",
                "slotId": "cell-1",
                "requestId": "r",
                "attemptId": "a",
                "startedAtUnixMs": 1000,
                "processIds": [4242, 4243],
                "liveUsage": {
                    "windowCpuMs": 3000,
                    "windowMs": 2000,
                    "residentBytes": 1024,
                    "measuredAtUnixMs": 5000,
                    "quality": "sampled"
                }
            }))
            .unwrap();
        let execution = Execution::of("bginf-sp1".into(), 3, &request);
        assert_eq!(execution.cpu_milli, Some(1500));
        assert_eq!(execution.pid, Some(4242));
        assert_eq!(execution.cell_id.as_deref(), Some("cell-1"));
        assert_eq!(execution.resident_bytes, Some(1024));
        assert_eq!(execution.measured_ms, Some(5000));
        assert_eq!(execution.generation, Some(3));
    }
}
