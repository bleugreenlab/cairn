use super::{
    load_request_by_id, now_ms, request_db, revision_for_redrive, seat, CheckRequestRow,
    REQUESTED_CADENCE,
};
use crate::execution::checks::handoff::SendFuture;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_fleet::handle::AssignmentsFleetInternal as _;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, LazyLock, Mutex, Weak};
use std::time::Duration;

const WAITING: &str = "cadence=?2 AND state IN ('accepted','queued')
    AND cancel_requested_by IS NULL AND queued_replacement_reason IS NULL";
const UNREADABLE_ATTEMPTS: usize = 3;
const UNREADABLE_RETRY: Duration = Duration::from_secs(5);
const STORE_ATTEMPTS: u32 = 5;
const STORE_RETRY: Duration = Duration::from_millis(200);

struct Seating {
    suite: String,
    lock: Weak<tokio::sync::Mutex<()>>,
}

static SEATING: LazyLock<Mutex<HashMap<String, Seating>>> = LazyLock::new(Default::default);

// WHY: Of two requests that could each fill one missing verdict only the earlier is promoted, which
// holds only while one pass at a time judges them. Lock order: this, then one request's seating
// lock, never two; a request driver takes only its own seating lock.
static PASS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

pub(crate) async fn seating(request_id: &str, suite: &str) -> tokio::sync::OwnedMutexGuard<()> {
    let lock = {
        let mut locks = SEATING.lock().unwrap();
        locks.retain(|_, seating| seating.lock.strong_count() > 0);
        match locks
            .get(request_id)
            .and_then(|seating| seating.lock.upgrade())
        {
            Some(lock) => lock,
            None => {
                let lock = Arc::new(tokio::sync::Mutex::new(()));
                let seating = Seating {
                    suite: suite.to_string(),
                    lock: Arc::downgrade(&lock),
                };
                locks.insert(request_id.to_string(), seating);
                lock
            }
        }
    };
    lock.lock_owned().await
}

fn being_seated(suite: &str) -> Vec<String> {
    SEATING
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, seating)| seating.suite == suite && seating.lock.strong_count() > 0)
        .map(|(id, _)| id.clone())
        .collect()
}

pub(crate) fn after_handoff(orch: &Orchestrator, job_id: &str) {
    let (orch, job_id) = (orch.clone(), job_id.to_string());
    cairn_common::task::spawn(async move { judge_waiting_on_node(&orch, &job_id).await });
}

#[doc(hidden)]
pub async fn judge_waiting_on_node(orch: &Orchestrator, job_id: &str) {
    match waiting_on_node(orch, job_id).await {
        Ok((db, ids)) => judge_again(orch, &db, ids).await,
        Err(error) => log::warn!(
            "job {job_id} handed off, but its waiting check requests keep their seats: {error}"
        ),
    }
}

pub(super) fn after_settled(orch: &Orchestrator, row: &CheckRequestRow) {
    let Some(commit) = row.commit_sha.clone() else {
        return;
    };
    let (orch, row) = (orch.clone(), row.clone());
    cairn_common::task::spawn(async move {
        match deferred_behind(&orch, &row, &commit).await {
            Ok((_, ids)) if ids.is_empty() => {}
            Ok((db, ids)) => judge_again(&orch, &db, ids).await,
            Err(error) => log::warn!(
                "check request {} settled, but requests deferred behind it keep their seats: {error}",
                row.id
            ),
        }
    });
}

async fn waiting_on_node(
    orch: &Orchestrator,
    job_id: &str,
) -> Result<(Arc<LocalDb>, Vec<String>), String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let head = crate::execution::cache::resolve_job_logical_head(orch, job_id)
        .await
        .ok();
    // WHY: A request with no seat yet may be between its driver's decision and the write that
    // records it, so it is judged once that driver lets go of its seating lock.
    let mut waiting = BTreeMap::new();
    // WHY: Turso seeks the state index only on one state at a time, and would otherwise read every
    // request the project ever filed. A request moves from accepted to queued, so this order cannot
    // miss one that moves between the two reads.
    for state in ["accepted", "queued"] {
        let found = db
            .query_all(
                format!(
                    "SELECT number,id FROM check_requests INDEXED BY idx_check_requests_project_state
                      WHERE project_id=(SELECT project_id FROM jobs WHERE id=?1) AND state=?5
                        AND {WAITING}
                        AND (subject_job_id=?1 OR commit_sha=?3 OR seat IS NULL OR seat_reason=?4)"
                ),
                cairn_db::turso::params![
                    job_id,
                    REQUESTED_CADENCE,
                    head.clone(),
                    seat::SeatReason::NodeNotHandedOff.code(),
                    state
                ],
                |row| Ok((row.i64(0)?, row.text(1)?)),
            )
            .await
            .map_err(|error| error.to_string())?;
        waiting.extend(found);
    }
    Ok((db, waiting.into_values().collect()))
}

async fn deferred_behind(
    orch: &Orchestrator,
    settled: &CheckRequestRow,
    commit: &String,
) -> Result<(Arc<LocalDb>, Vec<String>), String> {
    let db = request_db(orch, &settled.project_id).await?;
    // WHY: Read before the rows. A request can have deferred to the settled one and not stored that
    // yet, so the query cannot find it; one absent here has stored its seat, or judges after the
    // settlement.
    let unstored = being_seated(&settled.suite);
    let mut deferred = BTreeMap::new();
    for head in std::iter::once(commit).chain(&settled.kept_for_heads) {
        let found = db
            .query_all(
                format!(
                    "SELECT number,id FROM check_requests INDEXED BY idx_check_requests_commit_suite
                      WHERE commit_sha=?1 AND suite=?3 AND project_id=?4 AND {WAITING}
                        AND seat='deferred'"
                ),
                cairn_db::turso::params![
                    head.as_str(),
                    REQUESTED_CADENCE,
                    settled.suite.as_str(),
                    settled.project_id.as_str()
                ],
                |row| Ok((row.i64(0)?, row.text(1)?)),
            )
            .await
            .map_err(|error| error.to_string())?;
        deferred.extend(found);
    }
    for id in unstored {
        let number = db
            .query_opt_i64(
                "SELECT number FROM check_requests WHERE id=?1 AND project_id=?2",
                (id.clone(), settled.project_id.clone()),
            )
            .await
            .map_err(|error| error.to_string())?;
        if let Some(number) = number {
            deferred.insert(number, id);
        }
    }
    Ok((db, deferred.into_values().collect()))
}

fn judge_again<'a>(
    orch: &'a Orchestrator,
    db: &'a LocalDb,
    mut ids: Vec<String>,
) -> SendFuture<'a, ()> {
    Box::pin(async move {
        for attempt in 1..=UNREADABLE_ATTEMPTS {
            let mut unreadable = Vec::new();
            {
                let _pass = PASS.lock().await;
                for id in ids {
                    if let Err(error) = reseat(orch, db, &id).await {
                        log::warn!(
                            "check request {id} keeps its seat (attempt {attempt}): {error}"
                        );
                        unreadable.push(id);
                    }
                }
            }
            if unreadable.is_empty() || attempt == UNREADABLE_ATTEMPTS {
                return;
            }
            ids = unreadable;
            tokio::time::sleep(UNREADABLE_RETRY).await;
        }
    })
}

async fn reseat(orch: &Orchestrator, db: &LocalDb, id: &str) -> Result<(), String> {
    let Some(suite) = load_request_by_id(db, id).await?.map(|row| row.suite) else {
        return Ok(());
    };
    let _seating = seating(id, &suite).await;
    if !orch.fleet.check_request_awaits_room(id) {
        return Ok(());
    }
    let Some(row) = load_request_by_id(db, id).await? else {
        return Ok(());
    };
    if row.unplaced_since_ms().is_none()
        || row.cancel_requested_by.is_some()
        || row.queued_replacement_reason.is_some()
    {
        return Ok(());
    }
    let (Some(job_id), Some(commit)) = (row.subject_job_id.as_deref(), row.commit_sha.as_deref())
    else {
        return Ok(());
    };
    let revision = revision_for_redrive(orch, &row, job_id).await?;
    let decision = seat::judge_for(orch, &row, &revision, true)
        .await
        .decide(orch, commit)
        .await;
    if decision.reason == seat::SeatReason::ProjectionUnreadable {
        return Err("its head's check status could not be read".into());
    }
    let (code, reason) = (decision.seat_code(), decision.reason.code());
    if row.seat.as_deref() == Some(code) && row.seat_reason.as_deref() == Some(reason) {
        return Ok(());
    }
    if !orch.fleet.reseat_check_request(id, &decision.seat) {
        return Ok(());
    }
    #[cfg(any(test, feature = "test-utils"))]
    super::pause_branch_race(orch, "reseated").await;
    let mut attempt = 1;
    let written = loop {
        // WHY: The fleet can now start the request only in this seat, so the row records it whatever
        // state the request has reached since.
        let written = cairn_db::storage::check_request_writes::write_check_request_change(
            db,
            "UPDATE check_requests SET seat=?2,seat_reason=?3,updated_ms=?4 WHERE id=?1",
            cairn_db::turso::params![id, code, reason, now_ms()],
        )
        .await;
        match written {
            Ok(written) => break written,
            Err(error) if attempt == STORE_ATTEMPTS => {
                return Err(format!(
                    "it waits as {code}, which its row could not record: {error}"
                ));
            }
            Err(_) => {
                tokio::time::sleep(STORE_RETRY * attempt).await;
                attempt += 1;
            }
        }
    };
    if written > 0 {
        log::info!("check request {id} is seated again: {code}, {reason}");
    }
    Ok(())
}
