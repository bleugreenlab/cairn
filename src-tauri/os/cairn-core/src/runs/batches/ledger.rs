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

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use cairn_db::turso::params;
use tokio::sync::mpsc;

use crate::callback::types::McpCallbackRequest;
use crate::orchestrator::Orchestrator;
use crate::storage::LocalDb;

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
        };
        let db = match crate::callback::run_context::lookup_run_routed(&orch.db, request).await {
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
                    return;
                }
                Some(Write::Describe(description)) => {
                    if let Err(error) = describe(&db, &id, &description).await {
                        log::warn!("run batch {id}: could not record what it became: {error}");
                    }
                }
                Some(Write::Look { started_ms }) => {
                    sampler.look(&orch, &db, &id).await;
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
                Some(Write::End { end: kind, detail, output_bytes, at_ms }) => {
                    sampler.look(&orch, &db, &id).await;
                    sampler.flush(&db, &id).await;
                    if let Err(error) = end(&db, &id, kind, detail.as_deref(), output_bytes, at_ms).await {
                        log::warn!("run batch {id}: could not record its end ({}): {error}", kind.as_str());
                    }
                }
            },
            _ = ticker.tick() => sampler.look(&orch, &db, &id).await,
        }
    }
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
    db.execute(
        "INSERT OR IGNORE INTO run_batch_requests \
         (request_id, tool_use_id, job_id, run_id, session_id, turn_id, project_id, commits, received_ms, incarnation) \
         VALUES (?1, ?2, ?3, ?4, (SELECT session_id FROM runs WHERE id=?4), ?5, ?6, ?7, ?8, ?9)",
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
        ],
    )
    .await
    .map(drop)
    .map_err(|error| error.to_string())
}

/// Record the first accepted process dispatch, not offers or retry attempts.
/// Ineligible receipts have no binding outcome and do not enter the denominator.
pub async fn record_first_output_dispatch(
    db: &LocalDb,
    id: &str,
    granted_at_unix_ms: i64,
) -> crate::storage::DbResult<()> {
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
    use crate::storage::RowExt;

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
