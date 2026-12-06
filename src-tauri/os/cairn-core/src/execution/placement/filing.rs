//! Advisory filing work shares one deadline; all displayed positions come from
//! the canonical queue, never from a scorer's proposed ordinal.
use crate::deadline::Deadline;
use crate::execution::queue::{QueueItem, QueueState};
use crate::judgment::token_forecast::{
    self,
    contract::{ForecastOutcome, ForecastRequest, IssueRef, UnavailableReason},
};
use crate::orchestrator::{DecisionAccounting, Orchestrator};
use crate::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

pub(super) const BUDGET: Duration = Duration::from_secs(3);
static FOREGROUND: LazyLock<tokio::sync::Semaphore> =
    LazyLock::new(|| tokio::sync::Semaphore::new(4));

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FilingSnapshot {
    pub execution_id: String,
    /// What the reply tells the filer to name the execution by.
    pub execution_uri: String,
    pub as_of: i64,
    /// Audit only; this is not the visible queued number.
    pub raw_index: Option<usize>,
    pub queued: Option<usize>,
    pub owner_ordinal: Option<usize>,
    pub owner_queued: usize,
    pub owner: String,
    pub ahead_of: Option<String>,
    pub behind: Option<String>,
    pub state: String,
    pub ranking_pending: bool,
    pub reason: Option<String>,
    pub forecast: Option<ForecastOutcome>,
    pub project_key: String,
}
impl FilingSnapshot {
    pub fn line(&self) -> String {
        let mut line = match self.queued {
            Some(n) => {
                let mut line = format!("Queued {n}; {} of {}'s {} queued", ordinal(self.owner_ordinal.unwrap_or(1)), self.owner, self.owner_queued);
                if let Some(ahead) = &self.ahead_of { line.push_str(&format!("; ahead of {ahead}")); }
                if let Some(behind) = &self.behind { line.push_str(&format!("; behind {behind}")); }
                if let Some(reason) = &self.reason { line.push_str(&format!("; {reason}")); }
                if self.ranking_pending { line.push_str("; ranking pending"); }
                line.push_str(&format!(". To move it: patch cairn://p/{}/queue {{move:{{execution:\"{}\",position:N}}}} (N is the list position)", self.project_key, self.execution_uri));
                line
            }
            None if self.state == "held" => "It is waiting on its authored after: prerequisites and is not queued until they release".into(),
            None => format!("It is {}", self.state),
        };
        line.push_str(&format!(" (as of {}).", self.as_of));
        if let Some(outcome) = &self.forecast {
            match outcome {
                ForecastOutcome::Available(f) => line.push_str(&format!(
                    " Forecast: p50 {} billable tokens; p90 {}{}.",
                    f.p50_tokens,
                    f.p90_tokens,
                    if f.flags.p90_soft { " (soft)" } else { "" }
                )),
                ForecastOutcome::Unavailable(u) => {
                    line.push_str(&format!(" Forecast unavailable: {}.", u.detail))
                }
                ForecastOutcome::NotApplicable(n) => {
                    line.push_str(&format!(" Forecast not applicable: {}.", n.detail))
                }
            }
        }
        line
    }
}
fn ordinal(n: usize) -> String {
    let suffix = if (11..=13).contains(&(n % 100)) {
        "th"
    } else {
        match n % 10 {
            1 => "st",
            2 => "nd",
            3 => "rd",
            _ => "th",
        }
    };
    format!("{n}{suffix}")
}
#[derive(Default)]
struct Batch {
    deadline: Option<Deadline>,
    tasks: Vec<tokio::task::JoinHandle<(String, String)>>,
    replacements: Vec<(String, String)>,
}
tokio::task_local! { static BATCH: Arc<Mutex<Batch>>; }
/// Mutations stay ordered; only advisory enrichment runs concurrently.
pub fn scope<T>(future: impl Future<Output = T>) -> impl Future<Output = T> {
    // Box before constructing either async frame: inline write futures are large,
    // and capturing them again in the task-local wrapper multiplies stack use.
    let future = Box::pin(future);
    async move {
        if BATCH.try_with(|_| ()).is_ok() {
            future.await
        } else {
            BATCH
                .scope(Arc::new(Mutex::new(Batch::default())), future)
                .await
        }
    }
}
pub fn deadline() -> Deadline {
    BATCH
        .try_with(|batch| {
            let mut batch = batch.lock().expect("filing batch poisoned");
            batch
                .deadline
                .get_or_insert_with(|| (Instant::now() + BUDGET).into())
                .clone()
        })
        .unwrap_or_else(|_| (Instant::now() + BUDGET).into())
}
/// Join before sealing the final replay report. Interrupted checkpoints retain
/// truthful provisional sentences, not unresolved response markers.
pub async fn finish() {
    let Ok(tasks) = BATCH
        .try_with(|batch| std::mem::take(&mut batch.lock().expect("filing batch poisoned").tasks))
    else {
        return;
    };
    let mut replacements = Vec::new();
    for task in tasks {
        if let Ok(pair) = task.await {
            replacements.push(pair);
        }
    }
    let _ = BATCH.try_with(|batch| {
        batch
            .lock()
            .expect("filing batch poisoned")
            .replacements
            .extend(replacements)
    });
}
pub fn resolve(text: &str) -> String {
    BATCH
        .try_with(|batch| {
            batch
                .lock()
                .expect("filing batch poisoned")
                .replacements
                .iter()
                .fold(text.to_owned(), |text, (before, after)| {
                    text.replace(before, after)
                })
        })
        .unwrap_or_else(|_| text.to_owned())
}
pub async fn resolve_report(report: String) -> String {
    finish().await;
    fn walk(value: &mut serde_json::Value) {
        match value {
            serde_json::Value::String(text) => *text = resolve(text),
            serde_json::Value::Array(values) => values.iter_mut().for_each(walk),
            serde_json::Value::Object(values) => values.values_mut().for_each(walk),
            _ => {}
        }
    }
    match serde_json::from_str::<serde_json::Value>(&report) {
        Ok(mut value) => {
            walk(&mut value);
            serde_json::to_string(&value).unwrap_or(report)
        }
        Err(_) => resolve(&report),
    }
}
pub async fn filed(
    orch: &Orchestrator,
    execution_id: &str,
    project_id: &str,
) -> Option<FilingSnapshot> {
    let deadline = deadline();
    let provisional = deadline
        .timeout(capture(orch, execution_id, project_id, None))
        .await
        .ok()?
        .ok()?;
    if provisional.state == "held" {
        return Some(provisional);
    }
    if BATCH.try_with(|_| ()).is_ok() {
        let (orch, id, project, before) = (
            orch.clone(),
            execution_id.to_owned(),
            project_id.to_owned(),
            provisional.line(),
        );
        let task = cairn_common::task::spawn(async move {
            let after = deadline
                .timeout(enrich(&orch, &id, &project, deadline.clone()))
                .await
                .ok()
                .and_then(Result::ok)
                .map(|s| s.line())
                .unwrap_or_else(|| before.clone());
            (before, after)
        });
        let _ = BATCH.try_with(|batch| {
            batch
                .lock()
                .expect("filing batch poisoned")
                .tasks
                .push(task)
        });
        Some(provisional)
    } else {
        deadline
            .timeout(enrich(orch, execution_id, project_id, deadline.clone()))
            .await
            .ok()
            .and_then(Result::ok)
            .or(Some(provisional))
    }
}
pub async fn enrich(
    orch: &Orchestrator,
    execution_id: &str,
    project_id: &str,
    deadline: impl Into<Deadline>,
) -> Result<FilingSnapshot, String> {
    let deadline = deadline.into();
    let work_deadline = deadline.earlier(
        deadline
            .at
            .checked_sub(Duration::from_millis(150))
            .unwrap_or(deadline.at),
    );
    let permit = work_deadline.timeout(FOREGROUND.acquire()).await;
    let forecast = if let Ok(Ok(_permit)) = permit {
        let (ranked, forecast) = tokio::join!(
            super::jobs::enrich(orch, execution_id, work_deadline.clone()),
            forecast(orch, execution_id, project_id, work_deadline)
        );
        if let Err(error) = ranked {
            log::warn!("filing ranking deferred for {execution_id}: {error}");
        }
        forecast
    } else {
        ForecastOutcome::unavailable(
            UnavailableReason::DeadlineExceeded,
            "shared filing deadline exceeded",
        )
    };
    // Evidence persistence may finish after the foreground deadline, but it
    // cannot independently apply an order or hold the reply open.
    let (persist_orch, persist_id, persist_outcome) =
        (orch.clone(), execution_id.to_owned(), forecast.clone());
    cairn_common::task::spawn(async move {
        if let Err(error) = persist_forecast(&persist_orch, &persist_id, &persist_outcome).await {
            log::error!("filing forecast persistence: {error}");
        }
    });
    capture(orch, execution_id, project_id, Some(forecast)).await
}
async fn owning_db(orch: &Orchestrator, project_id: &str) -> Result<Arc<LocalDb>, String> {
    crate::execution::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|e| e.to_string())
}
async fn forecast(
    orch: &Orchestrator,
    execution_id: &str,
    project_id: &str,
    deadline: Deadline,
) -> ForecastOutcome {
    let accounting = DecisionAccounting::default();
    let job_id=deadline.timeout(orch.db.local.query_opt(
        "SELECT id FROM queue_placement_jobs WHERE kind='insertion' AND execution_id=?1 AND membership_id=(SELECT membership_id FROM run_queue WHERE execution_id=?1)",
        params![execution_id], |r|r.text(0),
    )).await.ok().and_then(Result::ok).flatten();
    let run = async {
        let db = owning_db(orch, project_id).await?;
        let facts = db.query_opt(
            "SELECT i.id,i.number,i.title,COALESCE(i.description,''),p.key,e.recipe_id FROM executions e JOIN issues i ON i.id=e.issue_id JOIN projects p ON p.id=i.project_id WHERE e.id=?1",
            params![execution_id],
            |r| Ok((r.text(0)?,r.i64(1)?,r.text(2)?,r.text(3)?,r.text(4)?,r.text(5)?)),
        ).await.map_err(|e|e.to_string())?.ok_or("execution filing facts missing")?;
        let steps = crate::execution::launch_preview::preview_execution(
            orch,
            &db,
            execution_id,
            project_id,
        )
        .await?;
        let first = steps.first();
        let model = first
            .and_then(|step| {
                step.pin
                    .as_ref()
                    .or_else(|| step.record().map(|record| &record.chosen))
            })
            .map(cairn_config::allotment::model_ref);
        let request = ForecastRequest {
            issue: IssueRef {
                id: facts.0,
                uri: cairn_uri::build_issue_uri(&facts.4, facts.1 as i32),
            },
            text_hash: super::context::hash(&token_forecast::question::render_filing_text(
                &facts.2, &facts.3,
            )),
            title: facts.2,
            description: facts.3,
            filing_maker: token_forecast::applicability::maker(model.as_deref()),
            filing_model: model,
            recipe: Some(facts.5),
            first_step_role: first.and_then(|s| s.agent_id.clone()),
            snapshot_at: orch.services.clock.now(),
            deadline: deadline.at,
        };
        Ok::<_, String>(
            token_forecast::production_with_accounting(orch, accounting.clone())
                .forecast(request)
                .await,
        )
    };
    let outcome = match deadline.timeout(run).await {
        Ok(Ok(outcome)) => outcome,
        Ok(Err(error)) => ForecastOutcome::unavailable(UnavailableReason::AnswererFailed, error),
        Err(_) => ForecastOutcome::unavailable(
            UnavailableReason::DeadlineExceeded,
            "shared filing deadline exceeded",
        ),
    };
    if let Some(job_id) = job_id {
        let orch = orch.clone();
        cairn_common::task::spawn(async move {
            // Read before the snapshot, as in the pairwise evidence task: a
            // call settling during this write must still be followed up.
            let settled = accounting.is_settled();
            if let Err(error) = persist_forecast_accounting(&orch, &job_id, &accounting).await {
                log::error!("forecast accounting: {error}");
            }
            if !settled {
                accounting.wait_settled().await;
                if let Err(error) = persist_forecast_accounting(&orch, &job_id, &accounting).await {
                    log::error!("late forecast accounting: {error}");
                }
            }
        });
    }
    outcome
}
async fn persist_forecast(
    orch: &Orchestrator,
    execution_id: &str,
    outcome: &ForecastOutcome,
) -> Result<(), String> {
    let (id, json) = (
        execution_id.to_owned(),
        serde_json::to_string(outcome).map_err(|e| e.to_string())?,
    );
    orch.db.local.write(move |conn| {
        let (id,json)=(id.clone(),json.clone());
        Box::pin(async move {
            conn.execute(
                "UPDATE queue_placements SET payload=json_set(payload,'$.forecast',json(?2))
                 WHERE execution_id=?1 AND membership_id=(SELECT membership_id FROM run_queue WHERE execution_id=?1)",
                params![id.as_str(),json.as_str()],
            ).await?;
            Ok(())
        })
    }).await.map_err(|e|e.to_string())
}
pub async fn capture(
    orch: &Orchestrator,
    execution_id: &str,
    project_id: &str,
    forecast: Option<ForecastOutcome>,
) -> Result<FilingSnapshot, String> {
    let db = owning_db(orch, project_id).await?;
    let facts = db
        .query_opt(
            "SELECT p.key,i.parent_thread_id,COALESCE(t.name,p.key),e.status,i.number,e.seq
         FROM executions e JOIN issues i ON i.id=e.issue_id JOIN projects p ON p.id=i.project_id
         LEFT JOIN threads t ON t.id=i.parent_thread_id WHERE e.id=?1",
            params![execution_id],
            |r| {
                Ok((
                    r.text(0)?,
                    r.opt_text(1)?,
                    r.text(2)?,
                    r.text(3)?,
                    r.i64(4)?,
                    r.i64(5)?,
                ))
            },
        )
        .await
        .map_err(|e| e.to_string())?
        .ok_or("execution filing facts missing")?;
    let (state, placement) = crate::execution::queue::filing_snapshot(orch, execution_id).await?;
    let queued_ids: Vec<String> = state
        .items
        .iter()
        .filter(|item| item.in_line().is_some() && item.thread_id == facts.1)
        .map(|item| item.issue_id.clone())
        .collect();
    let (project, thread, key) = (project_id.to_owned(), facts.1.clone(), facts.0.clone());
    let peers = db
        .read(move |conn| {
            Box::pin(async move {
                let mut peers = HashMap::new();
                for id in queued_ids {
                    let mut rows = conn
                        .query(
                            "SELECT number,project_id,parent_thread_id FROM issues WHERE id=?1",
                            params![id.as_str()],
                        )
                        .await?;
                    if let Some(row) = rows.next().await? {
                        if row.text(1)? == project && row.opt_text(2)? == thread {
                            peers.insert(id, format!("{}/{}", key, row.i64(0)?));
                        }
                    }
                }
                Ok(peers)
            })
        })
        .await
        .map_err(|e| e.to_string())?;
    let (pending, reason) = placement
        .as_ref()
        .map(|p| {
            (
                p.status == "provisional",
                (!p.reason.is_empty()).then(|| p.reason.clone()),
            )
        })
        .unwrap_or((false, None));
    let execution_uri =
        cairn_uri::build_issue_execution_uri(&facts.0, facts.4 as i32, facts.5 as i32);
    let mut snapshot = from_queue(
        &state,
        execution_id,
        &peers,
        facts.2,
        facts.0,
        execution_uri,
        orch.services.clock.now(),
    );
    if state.item(execution_id).is_none() {
        snapshot.state = facts.3;
    }
    snapshot.ranking_pending = pending && snapshot.queued.is_some();
    snapshot.reason = reason;
    snapshot.forecast = forecast;
    if let Some(placement) = placement {
        persist_snapshot(orch, &snapshot, &placement.id).await?;
    }
    Ok(snapshot)
}
fn from_queue(
    state: &QueueState,
    execution_id: &str,
    peers: &HashMap<String, String>,
    owner: String,
    project_key: String,
    execution_uri: String,
    as_of: i64,
) -> FilingSnapshot {
    let item = state.item(execution_id);
    let queued = item.and_then(QueueItem::in_line);
    let owner_line = state
        .items
        .iter()
        .filter(|item| item.in_line().is_some() && peers.contains_key(&item.issue_id))
        .collect::<Vec<_>>();
    let at = owner_line
        .iter()
        .position(|item| item.execution_id == execution_id);
    FilingSnapshot {
        execution_id: execution_id.to_owned(),
        execution_uri,
        as_of,
        raw_index: item.and_then(|i| i.rank),
        queued,
        owner_ordinal: at.map(|i| i + 1),
        owner_queued: owner_line.len(),
        owner,
        ahead_of: at
            .and_then(|i| owner_line.get(i + 1))
            .and_then(|i| peers.get(&i.issue_id))
            .cloned(),
        behind: at
            .and_then(|i| i.checked_sub(1))
            .and_then(|i| owner_line.get(i))
            .and_then(|i| peers.get(&i.issue_id))
            .cloned(),
        state: item
            .map(|i| i.state(None))
            .unwrap_or_else(|| "not in this runner's queue".into()),
        ranking_pending: false,
        reason: None,
        forecast: None,
        project_key,
    }
}
async fn persist_snapshot(
    orch: &Orchestrator,
    snapshot: &FilingSnapshot,
    placement_id: &str,
) -> Result<(), String> {
    let (id, json) = (
        placement_id.to_owned(),
        serde_json::to_string(snapshot).map_err(|e| e.to_string())?,
    );
    orch.db
        .local
        .write(move |conn| {
            let (id, json) = (id.clone(), json.clone());
            Box::pin(async move {
                conn.execute(
                "UPDATE queue_placements SET payload=json_set(payload,'$.filing_snapshot',json(?2))
                 WHERE id=?1",
                params![id.as_str(),json.as_str()],
            ).await?;
                Ok(())
            })
        })
        .await
        .map_err(|e| e.to_string())
}

#[cfg(test)]
pub(super) async fn assert_forecast_roundtrip(
    orch: &Orchestrator,
    execution_id: &str,
    project_id: &str,
) {
    let outcomes: Vec<ForecastOutcome> =
        serde_json::from_str(token_forecast::contract::VALID_OUTCOMES_FIXTURE).unwrap();
    for outcome in outcomes {
        persist_forecast(orch, execution_id, &outcome)
            .await
            .unwrap();
        let snapshot = capture(orch, execution_id, project_id, Some(outcome.clone()))
            .await
            .unwrap();
        let line = snapshot.line();
        match &outcome {
            ForecastOutcome::Available(forecast) => {
                assert!(forecast.flags.p90_soft);
                assert!(forecast.flags.p90_soft_basis.is_some());
                assert!(
                    line.contains(&format!(
                        "Forecast: p50 {} billable tokens; p90 {} (soft).",
                        forecast.p50_tokens, forecast.p90_tokens
                    )),
                    "{line}"
                );
            }
            ForecastOutcome::Unavailable(unavailable) => {
                assert!(
                    line.contains(&format!("Forecast unavailable: {}.", unavailable.detail)),
                    "{line}"
                );
                assert!(!line.contains("p50 0"));
            }
            ForecastOutcome::NotApplicable(not_applicable) => {
                assert!(
                    line.contains(&format!(
                        "Forecast not applicable: {}.",
                        not_applicable.detail
                    )),
                    "{line}"
                );
                assert!(!line.contains("p50 0"));
            }
        }
        let (_, placement) = crate::execution::queue::filing_snapshot(orch, execution_id)
            .await
            .unwrap();
        let placement = placement.expect("a member has placement evidence");
        let payload = orch
            .db
            .local
            .query_opt_text(
                "SELECT payload FROM queue_placements WHERE id=?1",
                params![placement.id.as_str()],
            )
            .await
            .unwrap()
            .unwrap();
        let payload: serde_json::Value = serde_json::from_str(&payload).unwrap();
        let expected = serde_json::to_value(&outcome).unwrap();
        assert_eq!(payload["forecast"], expected);
        assert_eq!(payload["filing_snapshot"]["forecast"], expected);
        assert_eq!(
            payload["filing_snapshot"],
            serde_json::to_value(snapshot).unwrap()
        );
    }
}

/// The insertion job owns one filing forecast; cumulative deltas make a late
/// usage receipt idempotent without inventing a pairwise comparison.
async fn persist_forecast_accounting(
    orch: &Orchestrator,
    job_id: &str,
    accounting: &DecisionAccounting,
) -> Result<(), String> {
    let records = accounting.snapshot();
    let calls = records.len() as i64;
    let input: i64 = records.iter().filter_map(|r| r.input_tokens).sum();
    let output: i64 = records.iter().filter_map(|r| r.output_tokens).sum();
    let cost_known_usd: f64 = records.iter().filter_map(|record| record.cost_usd).sum();
    let cost_unknown_calls = records
        .iter()
        .filter(|record| record.cost_usd.is_none())
        .count() as i64;
    let payload = serde_json::json!({
        "records": records, "calls": calls, "input": input, "output": output,
        "cost_known_usd": cost_known_usd, "cost_unknown_calls": cost_unknown_calls,
    })
    .to_string();
    let job_id = job_id.to_owned();
    orch.db.local.write(move |conn| {
        let (job_id,payload)=(job_id.clone(),payload.clone());
        Box::pin(async move {
            let mut rows=conn.query(
                "SELECT COALESCE(json_extract(payload,'$.forecast_accounting.calls'),0),COALESCE(json_extract(payload,'$.forecast_accounting.input'),0),COALESCE(json_extract(payload,'$.forecast_accounting.output'),0) FROM queue_placement_jobs WHERE id=?1",
                params![job_id.as_str()],
            ).await?;
            let Some(row)=rows.next().await? else {return Ok(())};
            let before=(row.i64(0)?,row.i64(1)?,row.i64(2)?);
            drop(rows);
            conn.execute(
                "UPDATE queue_placement_jobs SET decide_calls=decide_calls+?2,input_tokens=input_tokens+?3,output_tokens=output_tokens+?4,
                 payload=json_set(payload,
                    '$.cost_known_usd',COALESCE(json_extract(payload,'$.cost_known_usd'),0)+?6-COALESCE(json_extract(payload,'$.forecast_accounting.cost_known_usd'),0),
                    '$.cost_unknown_calls',COALESCE(json_extract(payload,'$.cost_unknown_calls'),0)+?7-COALESCE(json_extract(payload,'$.forecast_accounting.cost_unknown_calls'),0),
                    '$.forecast_accounting',json(?5)) WHERE id=?1",
                params![job_id.as_str(),calls-before.0,input-before.1,output-before.2,payload.as_str(),cost_known_usd,cost_unknown_calls],
            ).await?;
            conn.execute(
                "UPDATE queue_placements SET payload=json_set(payload,'$.forecast_accounting',json(?2),
                    '$.cost_known_usd',(SELECT json_extract(payload,'$.cost_known_usd') FROM queue_placement_jobs WHERE id=?1),
                    '$.cost_unknown_calls',(SELECT json_extract(payload,'$.cost_unknown_calls') FROM queue_placement_jobs WHERE id=?1))
                 WHERE job_id=?1",
                params![job_id.as_str(),payload.as_str()],
            ).await?;
            conn.execute(
                "UPDATE queue_placements SET payload=json_set(payload,'$.forecast_accounting',json(?2),
                    '$.cost_known_usd',(SELECT json_extract(payload,'$.cost_known_usd') FROM queue_placement_jobs WHERE id=?1),
                    '$.cost_unknown_calls',(SELECT json_extract(payload,'$.cost_unknown_calls') FROM queue_placement_jobs WHERE id=?1))
                 WHERE execution_id=(SELECT execution_id FROM queue_placement_jobs WHERE id=?1)
                   AND membership_id=(SELECT membership_id FROM queue_placement_jobs WHERE id=?1)",
                params![job_id.as_str(),payload.as_str()],
            ).await?;
            Ok(())
        })
    }).await.map_err(|e|e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::queue::{Activity, QueuePlace};
    fn item(id: &str, rank: usize, place: Option<QueuePlace>) -> QueueItem {
        QueueItem {
            execution_id: id.into(),
            issue_id: id.into(),
            thread_id: Some("owner".into()),
            rank: Some(rank),
            runs: matches!(place, Some(QueuePlace::Seat { .. })),
            parked: false,
            activity: if place.is_some() {
                Activity::Wanting
            } else {
                Activity::Dormant
            },
            place,
        }
    }
    #[test]
    fn filing_counts_only_the_owners_wanting_unseated_entries() {
        let mut parked = item("parked", 7, None);
        parked.parked = true;
        parked.rank = None;
        let state = QueueState {
            global_cap: 1,
            items: vec![
                item("seat", 1, Some(QueuePlace::Seat { place: 1, of: 1 })),
                item("before", 2, Some(QueuePlace::Line { place: 1 })),
                item("other", 3, Some(QueuePlace::Line { place: 2 })),
                item("idle", 4, None),
                item("subject", 5, Some(QueuePlace::Line { place: 3 })),
                item("after", 6, Some(QueuePlace::Line { place: 4 })),
                parked,
            ],
        };
        let peers = ["seat", "before", "idle", "subject", "after", "parked"]
            .into_iter()
            .map(|s| (s.to_string(), format!("p/{s}")))
            .collect();
        let uri = || "cairn://p/p/5/executions/1".to_string();
        let mut snapshot = from_queue(
            &state,
            "subject",
            &peers,
            "harness".into(),
            "p".into(),
            uri(),
            42,
        );
        snapshot.ranking_pending = true;
        assert_eq!(
            (
                snapshot.raw_index,
                snapshot.queued,
                snapshot.owner_ordinal,
                snapshot.owner_queued
            ),
            (Some(5), Some(3), Some(2), 3)
        );
        assert_eq!(snapshot.ahead_of.as_deref(), Some("p/after"));
        assert_eq!(snapshot.behind.as_deref(), Some("p/before"));
        let line = snapshot.line();
        assert!(line.starts_with("Queued 3; 2nd of harness's 3 queued"));
        assert!(line.contains("ranking pending"));
        assert!(line.contains("execution:\"cairn://p/p/5/executions/1\",position:N"));
        assert!(line.contains("as of 42"));
        let seated = from_queue(
            &state,
            "seat",
            &peers,
            "harness".into(),
            "p".into(),
            uri(),
            42,
        );
        assert!(seated.line().starts_with("It is running 1/1"));
        assert_eq!(seated.owner_ordinal, None);
    }
    /// The filer copies the move hint; a raw id is the one name it can neither
    /// reconstruct nor recognise later.
    #[test]
    fn filing_line_names_the_execution_by_its_uri_and_never_its_id() {
        let id = "8f753730-5a2b-4c80-9f21-47a5d6b23910";
        let state = QueueState {
            global_cap: 1,
            items: vec![
                item("seat", 1, Some(QueuePlace::Seat { place: 1, of: 1 })),
                item(id, 2, Some(QueuePlace::Line { place: 1 })),
            ],
        };
        let peers = [(id.to_string(), "cairn/8214".to_string())]
            .into_iter()
            .collect();
        let line = from_queue(
            &state,
            id,
            &peers,
            "harness".into(),
            "cairn".into(),
            "cairn://p/cairn/8214/executions/1".into(),
            42,
        )
        .line();
        assert!(
            line.contains(
                "patch cairn://p/cairn/queue {move:{execution:\"cairn://p/cairn/8214/executions/1\",position:N}}"
            ),
            "{line}"
        );
        assert!(!line.contains(id), "{line}");
    }
    #[test]
    fn forecast_contract_roundtrips_without_discarding_soft_basis() {
        let outcomes: Vec<ForecastOutcome> =
            serde_json::from_str(token_forecast::contract::VALID_OUTCOMES_FIXTURE).unwrap();
        let mut snapshot = from_queue(
            &QueueState::default(),
            "e",
            &HashMap::new(),
            "owner".into(),
            "p".into(),
            "cairn://p/p/1/executions/1".into(),
            42,
        );
        for outcome in outcomes {
            snapshot.forecast = Some(outcome.clone());
            let json = serde_json::to_value(&snapshot).unwrap();
            let decoded: FilingSnapshot = serde_json::from_value(json.clone()).unwrap();
            assert_eq!(decoded.forecast, Some(outcome.clone()));
            if let ForecastOutcome::Available(f) = outcome {
                assert!(json["forecast"]["flags"]["p90_soft_basis"].is_string());
                assert!(snapshot.line().contains("(soft)"));
                assert!(f.flags.p90_soft);
            }
        }
    }
    #[tokio::test]
    async fn batch_deadline_is_shared_and_all_enrichment_starts_before_join() {
        assert_eq!(BUDGET, Duration::from_secs(3));
        let past = Instant::now() - BUDGET;
        let (injected, trigger) = Deadline::injected(past, BUDGET);
        let derived = injected.earlier(past - BUDGET);
        assert_eq!(derived.at, past);
        assert!(!derived.expired());
        assert_eq!(derived.remaining(), Some(BUDGET));
        trigger.fire();
        assert!(derived.expired());
        assert_eq!(derived.remaining(), None);
        assert!(derived.timeout(std::future::pending::<()>()).await.is_err());
        let state = [7_u8; 256 * 1024];
        let large = scope(async move {
            tokio::task::yield_now().await;
            std::hint::black_box(&state);
            state[0]
        });
        assert!(std::mem::size_of_val(&large) < 1024);
        assert_eq!(large.await, 7);
        scope(async {
            let first=deadline();
            assert_eq!(first.at,deadline().at);
            let (tx,mut rx)=tokio::sync::mpsc::unbounded_channel();
            let release=Arc::new(tokio::sync::Notify::new());
            for n in 0..3 {
                let (tx,release)=(tx.clone(),release.clone());
                let task=cairn_common::task::spawn(async move {
                    tx.send(n).unwrap();
                    release.notified().await;
                    (format!("provisional-{n}"),format!("applied-{n}"))
                });
                BATCH.with(|batch|batch.lock().unwrap().tasks.push(task));
            }
            for _ in 0..3 { rx.recv().await.unwrap(); }
            release.notify_waiters();
            let report=resolve_report(serde_json::json!({"applied":[{"summary":"provisional-0 and provisional-1 and provisional-2"}]}).to_string()).await;
            let report:serde_json::Value=serde_json::from_str(&report).unwrap();
            assert_eq!(report["applied"][0]["summary"],"applied-0 and applied-1 and applied-2");
            assert_eq!(first.at,deadline().at);
            finish().await;
            assert_eq!(resolve("provisional-0"),"applied-0");
        }).await;
    }
}
