//! The main cadence's independent backstop (docs/checks.md, "Promotion to
//! main's ledger").
//!
//! Every [`BACKSTOP_INTERVAL`] every project's lanes are armed with
//! [`Trigger::ScheduledBackstop`], which owes independent coverage: a lane is
//! answered only by a complete whole-suite run armed on main itself, so a tip
//! that only merge-queue promotions or filtered receipts vouched for is run
//! again, while a quiet tip a main run already covers is not.
//!
//! The deadline is wall-clock time persisted in this runner's own store
//! (`main_cadence_backstop`), so a restart neither restarts the interval nor
//! sweeps on every boot: a future deadline is waited out, and an overdue one
//! sweeps once, however many intervals the runner was down for. It advances
//! only after every project was enumerated and handed to its arm; whether the
//! lanes then find capacity or finish is the cadence's to report, not the
//! clock's to wait for.

use super::*;

/// How often the backstop arms every project.
pub(crate) const BACKSTOP_INTERVAL: Duration = Duration::from_secs(2 * 60 * 60);
/// How long a failed read, sweep or write waits before it is tried again.
const RETRY: Duration = Duration::from_secs(60);
/// The longest one wait sleeps before reading the wall clock again, so a host
/// that slept through its deadline sweeps soon after it wakes.
const MAX_WAIT: Duration = Duration::from_secs(5 * 60);

fn interval_ms() -> i64 {
    BACKSTOP_INTERVAL.as_millis() as i64
}

/// The stored deadline, storing `initial` first when there is none.
async fn deadline(db: &LocalDb, initial: i64) -> Result<i64, String> {
    let read = || async {
        db.query_opt(
            "SELECT next_due_unix_ms FROM main_cadence_backstop WHERE id = 1",
            (),
            |row| row.i64(0),
        )
        .await
        .map_err(|error| format!("reading the backstop deadline: {error}"))
    };
    if let Some(due) = read().await? {
        return Ok(due);
    }
    db.execute(
        "INSERT INTO main_cadence_backstop (id, next_due_unix_ms) VALUES (1, ?1)
         ON CONFLICT(id) DO NOTHING",
        (initial,),
    )
    .await
    .map_err(|error| format!("storing the first backstop deadline: {error}"))?;
    read()
        .await?
        .ok_or_else(|| "the stored backstop deadline vanished".to_string())
}

async fn set_deadline(db: &LocalDb, due: i64) -> Result<(), String> {
    let updated = db
        .execute(
            "UPDATE main_cadence_backstop SET next_due_unix_ms = ?1 WHERE id = 1",
            (due,),
        )
        .await
        .map_err(|error| format!("advancing the backstop deadline: {error}"))?;
    if updated == 0 {
        deadline(db, due).await?;
    }
    Ok(())
}

/// What one look at the deadline did.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Step {
    /// Not due: look again after this long.
    Wait(Duration),
    /// Due: `sweep` armed every project, and the next deadline is stored.
    Swept,
    /// Due: `sweep` armed every project, but storing the next deadline,
    /// `next`, failed. The caller retries that write, never the sweep.
    Unrecorded { next: i64, error: String },
}

/// Look at the deadline at `now_ms`, and sweep through `sweep` once when it is
/// due. A failed read or sweep is an error that leaves the deadline where it
/// was, so the next look sweeps again. Once a sweep succeeded the next
/// deadline is one interval after `now_ms`; a failure to store it is
/// [`Step::Unrecorded`], for [`schedule`] to retry without sweeping again.
///
/// A deadline more than an interval ahead (the wall clock went back) is
/// pulled in to one interval from now.
pub(super) async fn step<F, Fut>(db: &LocalDb, now_ms: i64, sweep: F) -> Result<Step, String>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<(), String>>,
{
    let next = now_ms.saturating_add(interval_ms());
    let mut due = deadline(db, next).await?;
    if due > next {
        set_deadline(db, next).await?;
        due = next;
    }
    if now_ms < due {
        return Ok(Step::Wait(Duration::from_millis((due - now_ms) as u64)));
    }
    sweep().await?;
    Ok(match set_deadline(db, next).await {
        Ok(()) => Step::Swept,
        Err(error) => Step::Unrecorded { next, error },
    })
}

/// The backstop's loop: look at the deadline by `clock`, sweep through
/// `sweep` when it is due, and wait. A failed look or sweep is retried after
/// `retry`; a sweep whose next deadline could not be stored has that same
/// deadline written through `record` after `retry` until it sticks, never
/// another sweep. Every await races `stopped`, so the loop returns as soon as
/// it resolves, even with a write in flight: a sweep stopped before its
/// deadline was stored is replayed once by the next start.
pub(super) async fn schedule<C, S, Fut, R, Written>(
    db: &LocalDb,
    clock: C,
    sweep: S,
    record: R,
    retry: Duration,
    stopped: impl std::future::Future<Output = ()>,
) where
    C: Fn() -> i64,
    S: Fn() -> Fut,
    Fut: std::future::Future<Output = Result<(), String>>,
    R: Fn(i64) -> Written,
    Written: std::future::Future<Output = Result<(), String>>,
{
    let mut stopped = std::pin::pin!(stopped);
    loop {
        let looked = tokio::select! {
            () = &mut stopped => return,
            looked = step(db, clock(), &sweep) => looked,
        };
        let wait = match looked {
            Ok(Step::Wait(wait)) => wait.min(MAX_WAIT),
            Ok(Step::Swept) => {
                log::info!("main cadence backstop armed every project");
                continue;
            }
            Ok(Step::Unrecorded { next, mut error }) => {
                loop {
                    log::error!("main cadence backstop armed every project but {error}; retrying the write in {retry:?}");
                    tokio::select! {
                        () = &mut stopped => return,
                        () = tokio::time::sleep(retry) => {}
                    }
                    let written = tokio::select! {
                        () = &mut stopped => return,
                        written = record(next) => written,
                    };
                    match written {
                        Ok(()) => break,
                        Err(again) => error = again,
                    }
                }
                continue;
            }
            Err(error) => {
                log::error!("main cadence backstop: {error}; retrying in {retry:?}");
                retry
            }
        };
        tokio::select! {
            () = &mut stopped => return,
            () = tokio::time::sleep(wait) => {}
        }
    }
}

/// Store the first deadline if there is none, then start the backstop's loop,
/// unless one is already live. Returns once the loop is registered, or when
/// the runner stops first.
pub(crate) async fn start(orch: &Orchestrator) {
    let db = &orch.db.local;
    loop {
        let stored = tokio::select! {
            () = orch.fleet.runner_stopped() => return,
            stored = deadline(db, now_ms().saturating_add(interval_ms())) => stored,
        };
        match stored {
            Ok(due) => {
                log::info!("main cadence backstop: next whole pass due at {due}");
                break;
            }
            Err(error) => {
                log::error!("main cadence backstop cannot start: {error}; retrying in {RETRY:?}");
                tokio::select! {
                    () = orch.fleet.runner_stopped() => return,
                    () = tokio::time::sleep(RETRY) => {}
                }
            }
        }
    }
    let mut slots = orch.main_cadence.lock().unwrap();
    if slots
        .backstop
        .as_ref()
        .is_some_and(|loop_| !loop_.is_finished())
    {
        return;
    }
    slots.backstop = Some(cairn_common::task::spawn(run(orch.clone())));
}

async fn run(orch: Orchestrator) {
    schedule(
        &orch.db.local,
        now_ms,
        || arm_all_current(&orch, Trigger::ScheduledBackstop.into()),
        |next| set_deadline(&orch.db.local, next),
        RETRY,
        orch.fleet.runner_stopped(),
    )
    .await;
}

/// Whether the backstop is scheduling: its deadline is stored and its loop is
/// live on a runner that is not stopping. What
/// `MergeQueuePromotion::backstop_wired` reports through
/// [`Orchestrator::main_cadence_backstop_wired`].
pub(crate) fn wired(orch: &Orchestrator) -> bool {
    orch.fleet.runner_stopping_since().is_none()
        && orch
            .main_cadence
            .lock()
            .unwrap()
            .backstop
            .as_ref()
            .is_some_and(|loop_| !loop_.is_finished())
}

#[cfg(test)]
mod tests;
