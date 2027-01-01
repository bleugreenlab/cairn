use super::detached::{self, Holder};
use super::ledger::{self, End};
use super::PlacedOn;
use crate::orchestrator::Orchestrator;
use crate::runs::durable_suspend::TRANSFERRED_OUTCOME;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_fleet::execution_lifetime::RequestReport;

pub const RUNNER_ENDED: &str = "the runner that received it ended with its call still open";
pub const APPROVAL_ENDED: &str = "its item's approval was ";

const OPEN_REQUESTS: &str = "SELECT r.request_id, r.run_id, r.tool_use_id, r.incarnation, r.executor_id, r.machine, r.received_ms, \
        w.state, w.resolved_at, COALESCE(w.resolution_json = ?1, 0), \
        d.state, d.settled_ms, \
        EXISTS (SELECT 1 FROM run_batch_adopted_outcomes a WHERE a.request_id = r.request_id AND a.state <> 'delivered'), \
        EXISTS (SELECT 1 FROM run_batch_adopted_outcomes a WHERE a.request_id = r.request_id AND a.state = 'delivered'), \
        (SELECT a.settled_ms FROM run_batch_adopted_outcomes a WHERE a.request_id = r.request_id ORDER BY a.settled_ms DESC LIMIT 1) \
     FROM run_batch_requests r INDEXED BY idx_run_batch_requests_open \
     LEFT JOIN agent_waits w ON w.run_id = r.run_id AND w.tool_use_id = r.tool_use_id \
          AND (w.kind IS NULL OR w.kind <> 'run_batch' OR json_extract(w.condition_json, '$.request_id') = r.request_id) \
     LEFT JOIN run_batch_detached d ON d.request_id = r.request_id \
     WHERE r.\"end\" IS NULL ORDER BY r.received_ms";

struct Wait {
    state: String,
    resolved_ms: Option<i64>,
    handed_to_item: bool,
}

struct OpenRequest {
    request_id: String,
    run_id: String,
    tool_use_id: Option<String>,
    incarnation: Option<String>,
    placed_on: Option<PlacedOn>,
    received_ms: i64,
    wait: Option<Wait>,
    detached: Option<(String, Option<i64>)>,
    result_undelivered: bool,
    result_delivered: bool,
    result_ms: Option<i64>,
}

struct Closing {
    end: End,
    detail: Option<String>,
    at_ms: Option<i64>,
}

impl Closing {
    fn new(end: End, detail: Option<&str>, at_ms: Option<i64>) -> Self {
        Self {
            end,
            detail: detail.map(str::to_owned),
            at_ms,
        }
    }
}

enum Approval {
    NotHandedOver,
    Unsettled,
    Settled(Closing),
}

pub async fn close_ended(orch: &Orchestrator) -> usize {
    let mut closed = 0;
    for db in orch.db.all_dbs().await {
        let rows = match open_requests(&db).await {
            Ok(rows) => rows,
            Err(error) => {
                log::warn!("could not list open run batch requests: {error}");
                continue;
            }
        };
        for row in rows {
            let id = row.request_id.as_str();
            let closing = match closing_of(orch, &db, &row).await {
                Ok(Some(closing)) => closing,
                Ok(None) => continue,
                Err(error) => {
                    log::warn!("run batch {id}: could not judge whether its call ended: {error}");
                    continue;
                }
            };
            let at_ms = closing
                .at_ms
                .unwrap_or_else(|| chrono::Utc::now().timestamp_millis())
                .max(row.received_ms);
            match ledger::end(&db, id, closing.end, closing.detail.as_deref(), None, at_ms).await {
                Ok(()) => closed += 1,
                Err(error) => log::warn!("run batch {id}: could not record its end: {error}"),
            }
        }
    }
    closed
}

async fn open_requests(db: &LocalDb) -> Result<Vec<OpenRequest>, String> {
    db.query_all(OPEN_REQUESTS, (TRANSFERRED_OUTCOME,), |row| {
        let machine = row.opt_text(5)?;
        let resolved_ms = row.opt_i64(8)?;
        let handed_to_item = row.i64(9)? != 0;
        let settled_ms = row.opt_i64(11)?;
        Ok(OpenRequest {
            request_id: row.text(0)?,
            run_id: row.text(1)?,
            tool_use_id: row.opt_text(2)?,
            incarnation: row.opt_text(3)?,
            placed_on: row.opt_text(4)?.map(|executor_id| PlacedOn {
                name: machine.unwrap_or_else(|| executor_id.clone()),
                executor_id,
            }),
            received_ms: row.i64(6)?,
            wait: row.opt_text(7)?.map(|state| Wait {
                state,
                resolved_ms,
                handed_to_item,
            }),
            detached: row.opt_text(10)?.map(|state| (state, settled_ms)),
            result_undelivered: row.i64(12)? != 0,
            result_delivered: row.i64(13)? != 0,
            result_ms: row.opt_i64(14)?,
        })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn closing_of(
    orch: &Orchestrator,
    db: &LocalDb,
    row: &OpenRequest,
) -> Result<Option<Closing>, String> {
    let id = row.request_id.as_str();
    let from_earlier_runner = matches!(
        (row.incarnation.as_deref(), orch.fleet.runner_incarnation()),
        (Some(received_by), Some(now)) if received_by != now
    );
    if (!from_earlier_runner && ledger::has_writer(id))
        || detached::has_live_resolver(id)
        || detached::batch_is_live(orch, id)
    {
        return Ok(None);
    }
    let wait = row.wait.as_ref();
    if wait.is_some_and(|wait| matches!(wait.state.as_str(), "pending" | "resolving"))
        || matches!(&row.detached, Some((state, _)) if state == "parked" || state == "running")
        || row.result_undelivered
    {
        return Ok(None);
    }
    // WHY: a wait handed to its item's approval also reads resolved, so the approval is judged first.
    match approval_of(db, row, from_earlier_runner).await? {
        Approval::Settled(closing) => return Ok(Some(closing)),
        Approval::Unsettled => return Ok(None),
        Approval::NotHandedOver => {}
    }
    if let Some(wait) = wait.filter(|wait| wait.state == "resolved" && !wait.handed_to_item) {
        return Ok(Some(Closing::new(End::Resumed, None, wait.resolved_ms)));
    }
    if let Some((_, settled_ms)) = &row.detached {
        return Ok(Some(Closing::new(End::Detached, None, *settled_ms)));
    }
    if let Some(wait) = wait.filter(|wait| wait.state == "cancelled") {
        return Ok((!may_still_run(orch, row).await?).then(|| {
            Closing::new(
                End::Cancelled,
                Some("with its call's wait"),
                wait.resolved_ms,
            )
        }));
    }
    if row.result_delivered {
        return Ok(Some(Closing::new(End::Resumed, None, row.result_ms)));
    }
    if !from_earlier_runner || may_still_run(orch, row).await? {
        return Ok(None);
    }
    let restarted_ms = restarted_after(orch, row.received_ms).await?;
    Ok(Some(Closing::new(
        End::Dropped,
        Some(RUNNER_ENDED),
        Some(restarted_ms),
    )))
}

async fn approval_of(
    db: &LocalDb,
    row: &OpenRequest,
    from_earlier_runner: bool,
) -> Result<Approval, String> {
    let Some(tool_use_id) = row.tool_use_id.clone() else {
        return Ok(Approval::NotHandedOver);
    };
    let filed = db
        .query_opt(
            "SELECT status, responded_at, turn_id, resume_error IS NOT NULL FROM permission_requests \
             WHERE run_id=?1 AND tool_use_id=?2 AND created_at * 1000 + 999 >= ?3 ORDER BY created_at LIMIT 1",
            (row.run_id.clone(), tool_use_id, row.received_ms),
            |row| {
                Ok((
                    row.text(0)?,
                    row.opt_i64(1)?,
                    row.opt_text(2)?,
                    row.i64(3)? != 0,
                ))
            },
        )
        .await
        .map_err(|error| format!("read its approval: {error}"))?;
    let Some((status, responded_at, turn_id, resume_failed)) = filed else {
        return Ok(Approval::NotHandedOver);
    };
    if status == "pending" {
        return Ok(Approval::Unsettled);
    }
    let first = match turn_id {
        Some(turn_id) => db
            .query_opt_text(
                "SELECT id FROM turns INDEXED BY idx_turns_predecessor_id \
                 WHERE predecessor_id=?1 AND start_reason='permission_response' ORDER BY created_at LIMIT 1",
                (turn_id,),
            )
            .await
            .map_err(|error| format!("read the turn its approval continued: {error}"))?,
        None => None,
    };
    let continuation = match first {
        Some(first) => cairn_db::held_continuation::continuation_through_holds(db, &first)
            .await
            .map_err(|error| format!("follow the turn its approval continued: {error}"))?,
        None => None,
    };
    if continuation.as_ref().is_some_and(|turn| turn.held) {
        return Ok(Approval::Unsettled);
    }
    let continuation = continuation.map(|turn| (turn.state, turn.started_at.is_some()));
    let handed_to_item = row.wait.as_ref().is_some_and(|wait| wait.handed_to_item);
    let end = match continuation {
        Some((_, true)) => End::Resumed,
        Some((state, false)) if state == "pending" && !resume_failed => {
            return Ok(Approval::Unsettled)
        }
        Some(_) => End::Dropped,
        None if resume_failed => End::Dropped,
        None if handed_to_item && from_earlier_runner => End::Dropped,
        None if handed_to_item => return Ok(Approval::Unsettled),
        None => return Ok(Approval::NotHandedOver),
    };
    Ok(Approval::Settled(Closing::new(
        end,
        Some(&format!("{APPROVAL_ENDED}{status}")),
        responded_at.map(|seconds| seconds * 1000),
    )))
}

async fn may_still_run(orch: &Orchestrator, row: &OpenRequest) -> Result<bool, String> {
    let id = row.request_id.as_str();
    let holder = detached::holder_of(orch, id, row.placed_on.as_ref()).await?;
    Ok(match orch.fleet.request_report(id, holder.executor_id()) {
        RequestReport::Held { .. } => true,
        RequestReport::Completed(_) | RequestReport::Gone { .. } => false,
        RequestReport::Unknown { .. } => match &holder {
            Holder::NeverClaimed { .. } => false,
            Holder::Machine { delivered_ms, .. } => delivered_ms.is_none(),
            Holder::Unrecorded => !detached::never_queued(orch, id).await,
        },
    })
}

async fn restarted_after(orch: &Orchestrator, received_ms: i64) -> Result<i64, String> {
    Ok(orch
        .db
        .local
        .query_opt_i64(
            "SELECT occurred_at_ms FROM runner_events WHERE kind='runner_started' \
             AND occurred_at_ms > ?1 ORDER BY occurred_at_ms LIMIT 1",
            (received_ms,),
        )
        .await
        .map_err(|error| format!("read when the runner restarted: {error}"))?
        .unwrap_or_else(|| orch.boot_at.saturating_mul(1000)))
}

#[cfg(test)]
#[path = "open_requests_tests.rs"]
mod tests;
