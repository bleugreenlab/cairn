use super::*;

#[doc(hidden)]
pub const BACKSTOP_INTERVAL: Duration = Duration::from_secs(2 * 60 * 60);
const RETRY: Duration = Duration::from_secs(60);
const MAX_WAIT: Duration = Duration::from_secs(5 * 60);

fn interval_ms() -> i64 {
    BACKSTOP_INTERVAL.as_millis() as i64
}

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

#[doc(hidden)]
pub async fn set_deadline(db: &LocalDb, due: i64) -> Result<(), String> {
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

#[derive(Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum Step {
    Wait(Duration),
    Swept,
    Unrecorded { next: i64, error: String },
}

#[doc(hidden)]
pub async fn step<F, Fut>(db: &LocalDb, now_ms: i64, sweep: F) -> Result<Step, String>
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

#[doc(hidden)]
pub async fn schedule<C, S, Fut, R, Written>(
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

#[doc(hidden)]
pub async fn start(orch: &Orchestrator) {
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
