//! Advisory filing work shares one deadline; all displayed positions come from
//! the canonical queue, never from a scorer's proposed ordinal.
use crate::deadline::Deadline;
use crate::execution::queue::{
    in_line_phrase, ordinal, seat_cost_phrase, QueueItem, QueueState, SlicePositions,
};
use crate::judgment::token_forecast::{
    self,
    contract::{ForecastOutcome, ForecastRequest, IssueRef, UnavailableReason},
};
use crate::orchestrator::{DecisionAccounting, Orchestrator};
use cairn_core_base::storage::{LocalDb, RowExt};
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
    /// Its position in the list as a queue read shows it: the number a move
    /// names.
    #[serde(default)]
    pub position: Option<usize>,
    pub owner_ordinal: Option<usize>,
    pub owner_queued: usize,
    /// The front of the owner's line ([`SlicePositions::front`]): the earliest
    /// position a move to which, on an unchanged queue, needs no approval and
    /// costs no other entry its seat.
    #[serde(default)]
    pub front: Option<usize>,
    /// The owner's free positions a move to which would cost other entries
    /// their seats, each with those entries as `project/number`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub seat_taking: Vec<(usize, Vec<String>)>,
    pub owner: String,
    pub ahead_of: Option<String>,
    pub behind: Option<String>,
    pub state: String,
    pub ranking_pending: bool,
    pub reason: Option<String>,
    pub forecast: Option<ForecastOutcome>,
    pub project_key: String,
    /// The issue as the filing reply names it: `project/number`.
    #[serde(default)]
    pub issue: String,
    #[serde(default)]
    pub recipe: String,
    /// What a held filing waits on, from its gates' census phrases. Set by the
    /// filing door from its creation-time evaluation, never captured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held_until: Option<String>,
}

/// Where a held filing stands, for the issue-filing reply.
pub fn held_standing(held_until: Option<&str>) -> String {
    match held_until {
        Some(until) => format!("held until {until}"),
        None => "held until its after: gates are satisfied".to_string(),
    }
}

impl FilingSnapshot {
    /// The issue-filing reply this snapshot speaks for: one sentence naming the
    /// issue, its recipe and where it stands, with move guidance when queued,
    /// then a missing forecast only when the filer can change why
    /// (its text would not scrub of secrets). It leads with the issue, so
    /// within a batch each filing's provisional text is unique and resolves
    /// to its own enriched text.
    pub fn filing_line(&self) -> String {
        let standing = match (self.state.as_str(), self.position, self.queued) {
            ("held", ..) => held_standing(self.held_until.as_deref()),
            (_, Some(position), Some(place)) => {
                format!("at position {position}, {}", in_line_phrase(place))
            }
            _ => self.state.clone(),
        };
        let mut line = format!(
            "{} on recipe {}; it is {standing}.",
            self.issue, self.recipe
        );
        if self.queued.is_some() {
            line.push(' ');
            line.push_str(&self.move_hint());
        }
        if let Some(ForecastOutcome::Unavailable(unavailable)) = &self.forecast {
            if unavailable.reason == UnavailableReason::ScrubUnavailable {
                line.push_str(&format!(
                    " No size forecast was made because the filing text would not scrub of \
                     secrets ({}).",
                    unavailable.detail
                ));
            }
        }
        line
    }

    fn move_hint(&self) -> String {
        let mut hint = String::new();
        if let Some(front) = self.front {
            hint.push_str(&format!(
                "Front of your line: position {front} (it takes no seat; or name \
                 position:\"front\")."
            ));
        }
        let paying: Vec<(usize, Vec<String>)> = self
            .seat_taking
            .iter()
            .map(|(position, holders)| {
                let holders = holders.iter().map(|h| format!("your {h}")).collect();
                (*position, holders)
            })
            .collect();
        if let Some(cost) = seat_cost_phrase(&paying) {
            let mut cost = cost;
            cost[..1].make_ascii_uppercase();
            hint.push_str(&format!(
                " {cost}; a move takes a seat only with takeSeat:true, which stops that \
                 entry's work at its next safe boundary."
            ));
        }
        if !hint.is_empty() {
            hint.push_str(
                " Positions hold only until the queue changes, your own next move included. ",
            );
        }
        format!("{}To move it: patch cairn://p/{}/queue {{move:{{execution:\"{}\",position:N}}}} (each queue read row starts with its position). A position one of your thread's own entries in this project holds needs no approval. For any other position the move takes the nearest one that needs none and takes no seat, and says so; add askOperator:true to ask the operator for that exact position instead.", hint.trim_start(), self.project_key, self.execution_uri)
    }

    pub fn line(&self) -> String {
        let mut line = match self.queued {
            Some(n) => {
                let mut line = format!("Queued {n}; {} of {}'s {} queued", ordinal(self.owner_ordinal.unwrap_or(1)), self.owner, self.owner_queued);
                if let Some(ahead) = &self.ahead_of { line.push_str(&format!("; ahead of {ahead}")); }
                if let Some(behind) = &self.behind { line.push_str(&format!("; behind {behind}")); }
                if let Some(reason) = &self.reason { line.push_str(&format!("; {reason}")); }
                if self.ranking_pending { line.push_str("; ranking pending"); }
                line.push_str(". ");
                line.push_str(&self.move_hint());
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
#[derive(Default)]
struct Batch {
    deadline: Option<Deadline>,
    /// When the batch's filing receipts stop being waited for, set by the first.
    receipt_deadline: Option<tokio::time::Instant>,
    tasks: Vec<tokio::task::JoinHandle<Vec<(String, String)>>>,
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
/// When a filing receipt stops being waited for: `wait` after the batch's
/// first receipt began, shared by every receipt in the batch. Outside a filing
/// batch, `wait` from now.
pub fn receipt_deadline(wait: Duration) -> tokio::time::Instant {
    BATCH
        .try_with(|batch| {
            *batch
                .lock()
                .expect("filing batch poisoned")
                .receipt_deadline
                .get_or_insert_with(|| tokio::time::Instant::now() + wait)
        })
        .unwrap_or_else(|_| tokio::time::Instant::now() + wait)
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
        if let Ok(pairs) = task.await {
            replacements.extend(pairs);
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
    filed_held(orch, execution_id, project_id, None).await
}

/// [`filed`] for a door that knows what a held filing waits on, so both the
/// provisional and the enriched snapshot say it.
pub async fn filed_held(
    orch: &Orchestrator,
    execution_id: &str,
    project_id: &str,
    held_until: Option<String>,
) -> Option<FilingSnapshot> {
    filed_with_capture_mode(
        orch,
        execution_id,
        project_id,
        shielded_capture(orch, execution_id, project_id),
        held_until,
    )
    .await
}

/// The filing's first placement capture. It reads the run queue, which stores
/// what it reconciles, under the filing deadline: that deadline may stop
/// waiting for the write but must not cut it off.
async fn shielded_capture(
    orch: &Orchestrator,
    execution_id: &str,
    project_id: &str,
) -> Result<FilingSnapshot, String> {
    let (orch, execution_id, project_id) =
        (orch.clone(), execution_id.to_owned(), project_id.to_owned());
    cairn_common::task::to_completion(async move {
        capture_placement(&orch, &execution_id, &project_id, None)
            .await
            .map(|(snapshot, _)| snapshot)
    })
    .await
}

pub(crate) async fn filed_unreported(orch: &Orchestrator, execution_id: &str, project_id: &str) {
    let _ = filed_with_capture_mode(
        orch,
        execution_id,
        project_id,
        shielded_capture(orch, execution_id, project_id),
        None,
    )
    .await;
}

async fn filed_with_capture_mode(
    orch: &Orchestrator,
    execution_id: &str,
    project_id: &str,
    initial: impl Future<Output = Result<FilingSnapshot, String>>,
    held_until: Option<String>,
) -> Option<FilingSnapshot> {
    let deadline = deadline();
    // Capture the ranking fact before waiting on any advisory work.
    let mut provisional = deadline.timeout(initial).await.ok()?.ok()?;
    provisional.held_until = held_until.clone();
    let held = provisional.state == "held";
    if BATCH.try_with(|_| ()).is_ok() {
        let (orch, id, project, before) = (
            orch.clone(),
            execution_id.to_owned(),
            project_id.to_owned(),
            provisional.clone(),
        );
        let task = cairn_common::task::spawn(async move {
            let mut after = deadline
                .timeout(enrich_admitted(
                    &orch,
                    &id,
                    &project,
                    deadline.clone(),
                    held,
                ))
                .await
                .ok()
                .and_then(Result::ok)
                .unwrap_or_else(|| before.clone());
            after.held_until = before.held_until.clone();
            // Each door shows one of the two renderings; both resolve.
            vec![
                (before.line(), after.line()),
                (before.filing_line(), after.filing_line()),
            ]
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
        let mut snapshot = deadline
            .timeout(enrich_admitted(
                orch,
                execution_id,
                project_id,
                deadline.clone(),
                held,
            ))
            .await
            .ok()
            .and_then(Result::ok)
            .unwrap_or(provisional);
        snapshot.held_until = held_until;
        Some(snapshot)
    }
}

#[cfg(test)]
pub async fn enrich(
    orch: &Orchestrator,
    execution_id: &str,
    project_id: &str,
    deadline: impl Into<Deadline>,
) -> Result<FilingSnapshot, String> {
    let held = capture_placement(orch, execution_id, project_id, None)
        .await?
        .0
        .state
        == "held";
    enrich_admitted(orch, execution_id, project_id, deadline.into(), held).await
}

async fn enrich_admitted(
    orch: &Orchestrator,
    execution_id: &str,
    project_id: &str,
    deadline: Deadline,
    held: bool,
) -> Result<FilingSnapshot, String> {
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
            async {
                if held {
                    None
                } else {
                    Some(forecast(orch, execution_id, project_id, work_deadline.clone()).await)
                }
            },
        );
        if let Err(error) = ranked {
            log::warn!("filing ranking deferred for {execution_id}: {error}");
        }
        forecast
    } else if held {
        None
    } else {
        Some(ForecastOutcome::unavailable(
            UnavailableReason::DeadlineExceeded,
            "shared filing deadline exceeded",
        ))
    };
    if let Some(outcome) = &forecast {
        // Awaited, so the stored forecast is the returned one and no write from
        // this filing lands after it returns; a caller's deadline may stop
        // waiting, but the write still runs to its end.
        let (persist_orch, persist_id, persist_outcome) =
            (orch.clone(), execution_id.to_owned(), outcome.clone());
        let persisted = cairn_common::task::to_completion(async move {
            persist_forecast(&persist_orch, &persist_id, &persist_outcome).await
        });
        if let Err(error) = persisted.await {
            log::error!("filing forecast persistence: {error}");
        }
    }
    capture(orch, execution_id, project_id, forecast).await
}

async fn owning_db(orch: &Orchestrator, project_id: &str) -> Result<Arc<LocalDb>, String> {
    cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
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
    let (snapshot, placement) = capture_placement(orch, execution_id, project_id, forecast).await?;
    if let Some(placement) = placement {
        if let Err(error) = persist_snapshot(orch, &snapshot, &placement).await {
            log::warn!("filing snapshot persistence deferred for {execution_id}: {error}");
        }
    }
    Ok(snapshot)
}

async fn capture_placement(
    orch: &Orchestrator,
    execution_id: &str,
    project_id: &str,
    forecast: Option<ForecastOutcome>,
) -> Result<(FilingSnapshot, Option<String>), String> {
    let db = owning_db(orch, project_id).await?;
    let facts = db
        .query_opt(
            concat!(
                "SELECT p.key,i.parent_thread_id,COALESCE(t.name,p.key),CASE WHEN ",
                cairn_db::gated_unreleased_sql!(),
                " THEN 'held' ELSE e.status END,i.number,e.seq,e.recipe_id
         FROM executions e JOIN issues i ON i.id=e.issue_id JOIN projects p ON p.id=i.project_id
         LEFT JOIN threads t ON t.id=i.parent_thread_id WHERE e.id=?1"
            ),
            params![execution_id],
            |r| {
                Ok((
                    r.text(0)?,
                    r.opt_text(1)?,
                    r.text(2)?,
                    r.text(3)?,
                    r.i64(4)?,
                    r.i64(5)?,
                    r.text(6)?,
                ))
            },
        )
        .await
        .map_err(|e| e.to_string())?
        .ok_or("execution filing facts missing")?;
    let (state, positions, placement) =
        crate::execution::queue::filing_snapshot(orch, execution_id).await?;
    let peer_issue_ids: Vec<String> = state
        .items
        .iter()
        .filter(|item| !item.parked && item.thread_id == facts.1)
        .map(|item| item.issue_id.clone())
        .collect();
    let (project, thread, key) = (project_id.to_owned(), facts.1.clone(), facts.0.clone());
    let peers = db
        .read(move |conn| {
            Box::pin(async move {
                let mut peers = HashMap::new();
                for id in peer_issue_ids {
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
    let (issue, recipe) = (format!("{}/{}", facts.0, facts.4), facts.6);
    let mut snapshot = from_queue(
        &state,
        positions.as_ref(),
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
    snapshot.issue = issue;
    snapshot.recipe = recipe;
    Ok((snapshot, placement.map(|placement| placement.id)))
}

#[allow(clippy::too_many_arguments)]
fn from_queue(
    state: &QueueState,
    positions: Option<&SlicePositions>,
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
    let seat_taking = positions
        .map(|positions| {
            positions
                .seat_taking
                .iter()
                .map(|taking| {
                    let holders = taking
                        .holders
                        .iter()
                        .map(|holder| {
                            peers
                                .get(&holder.issue_id)
                                .cloned()
                                .unwrap_or_else(|| format!("issue {}", holder.issue_id))
                        })
                        .collect();
                    (taking.position, holders)
                })
                .collect()
        })
        .unwrap_or_default();
    FilingSnapshot {
        execution_id: execution_id.to_owned(),
        execution_uri,
        as_of,
        raw_index: item.and_then(|i| i.rank),
        queued,
        position: state.shown_position(execution_id),
        owner_ordinal: at.map(|i| i + 1),
        owner_queued: owner_line.len(),
        front: positions.and_then(SlicePositions::front),
        seat_taking,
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
        issue: String::new(),
        recipe: String::new(),
        held_until: None,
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
    filed: &FilingSnapshot,
    project_id: &str,
) {
    let execution_id = filed.execution_id.as_str();
    // The filing's own forecast is stored by the time its reply exists, so no
    // write from it can overtake the fixtures injected below.
    let stored = orch
        .db
        .local
        .query_opt_text(
            "SELECT payload FROM queue_placements WHERE execution_id=?1 AND membership_id=(SELECT membership_id FROM run_queue WHERE execution_id=?1)",
            params![execution_id],
        )
        .await
        .unwrap()
        .expect("the filing has a current placement");
    let stored: serde_json::Value = serde_json::from_str(&stored).unwrap();
    assert!(filed.forecast.is_some(), "an unheld filing forecasts");
    assert_eq!(
        stored["forecast"],
        serde_json::to_value(&filed.forecast).unwrap()
    );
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
        let (_, _, placement) = crate::execution::queue::filing_snapshot(orch, execution_id)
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
            paced: false,
            parked: false,
            external_wait: None,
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
                // The incumbent is shown first despite a lower stored priority.
                item("seat", 4, Some(QueuePlace::Seat { place: 1, of: 1 })),
                item("before", 2, Some(QueuePlace::Line { place: 1 })),
                item("other", 1, Some(QueuePlace::Line { place: 2 })),
                item("idle", 3, None),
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
        // As the move computes it: position 1 is the seat whose holder a move
        // there would push out; 2 is the front of the line.
        let positions = SlicePositions {
            seat_free: vec![2, 4, 5, 6],
            seat_taking: vec![crate::execution::queue::SeatTaking {
                position: 1,
                holders: vec![crate::execution::queue::SeatHolder {
                    execution_id: "seat".into(),
                    issue_id: "seat".into(),
                    activity: Activity::Active,
                    external_wait: None,
                }],
            }],
            front_at: Some(2),
            front_target: Some(2),
        };
        let mut snapshot = from_queue(
            &state,
            Some(&positions),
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
        assert_eq!(snapshot.front, Some(2));
        assert_eq!(snapshot.seat_taking, [(1, vec!["p/seat".to_string()])]);
        assert_eq!(snapshot.ahead_of.as_deref(), Some("p/after"));
        assert_eq!(snapshot.behind.as_deref(), Some("p/before"));
        let line = snapshot.line();
        assert!(line.starts_with("Queued 3; 2nd of harness's 3 queued"));
        assert!(line.contains("ranking pending"));
        assert!(
            line.contains(
                "Front of your line: position 2 (it takes no seat; or name position:\"front\"). \
                 Position 1 would cost your p/seat its seat; a move takes a seat only with \
                 takeSeat:true, which stops that entry's work at its next safe boundary. \
                 Positions hold only until the queue changes, your own next move included."
            ),
            "{line}"
        );
        assert!(line.contains("each queue read row starts with its position"));
        assert!(line.contains("execution:\"cairn://p/p/5/executions/1\",position:N"));
        assert!(line.contains("as of 42"));
        let seated = from_queue(
            &state,
            None,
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
    /// The issue-filing reply names the issue, recipe and standing. Queued
    /// work offers a move with its approval boundary; running work stays terse.
    /// No epoch and no forecast it cannot change.
    #[test]
    fn filing_line_offers_moves_for_queued_work_and_keeps_running_work_terse() {
        use crate::judgment::token_forecast::contract::NotApplicableReason;
        let state = QueueState {
            global_cap: 1,
            items: vec![
                item("seat", 1, Some(QueuePlace::Seat { place: 1, of: 1 })),
                item("line", 2, Some(QueuePlace::Line { place: 3 })),
            ],
        };
        let snapshot = |id: &str| {
            let mut snapshot = from_queue(
                &state,
                None,
                id,
                &HashMap::new(),
                "harness".into(),
                "cairn".into(),
                "cairn://p/cairn/8639/executions/1".into(),
                1_796_756_693,
            );
            snapshot.issue = "cairn/8639".into();
            snapshot.recipe = "build".into();
            snapshot
        };

        let mut running = snapshot("seat");
        running.forecast = Some(ForecastOutcome::not_applicable(
            NotApplicableReason::MakerNotAnthropic,
            "its first step's model is made by openai",
        ));
        assert_eq!(
            running.filing_line(),
            "cairn/8639 on recipe build; it is running 1/1."
        );
        let queued = snapshot("line");
        // Both numbers are named: the list position a move takes, and the
        // place in line for a seat.
        assert!(queued.filing_line().starts_with(
            "cairn/8639 on recipe build; it is at position 2, 3rd in line for a seat."
        ));
        assert!(queued.filing_line().contains(&queued.move_hint()));

        let mut held = snapshot("absent");
        held.state = "held".into();
        held.held_until = Some("after cairn://p/cairn/8629 resolves (no verdict yet)".into());
        assert_eq!(
            held.filing_line(),
            "cairn/8639 on recipe build; it is held until after cairn://p/cairn/8629 resolves (no verdict yet)."
        );

        // A forecast missing for a reason the filer can change is said.
        let mut unscrubbed = snapshot("seat");
        unscrubbed.forecast = Some(ForecastOutcome::unavailable(
            UnavailableReason::ScrubUnavailable,
            "a token-shaped value",
        ));
        assert!(unscrubbed
            .filing_line()
            .ends_with("would not scrub of secrets (a token-shaped value)."));
        for line in [running.filing_line(), unscrubbed.filing_line()] {
            assert!(!line.contains("1796756693"), "{line}");
        }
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
            None,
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
    #[tokio::test]
    async fn held_filing_enriches_without_queueing_or_a_filing_overlap_check() {
        let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
        orch.db.local.execute_script(
            "INSERT OR IGNORE INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('held-p','w','Held','held','/tmp/held',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('held-i','held-p',1,'Held work','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,status,started_at,seq) VALUES('held-e','missing-recipe','held-i','held',1,1);
             INSERT INTO execution_gates(id,execution_id,seq,predicate_json,created_at) VALUES('held-g','held-e',1,'{}',1);"
        ).await.unwrap();
        let (injected, _trigger) = Deadline::injected(Instant::now() + BUDGET, BUDGET);
        scope(async {
            BATCH.with(|batch| batch.lock().unwrap().deadline = Some(injected));
            let provisional = filed(&orch, "held-e", "held-p").await.unwrap();
            assert_eq!(provisional.state, "held");
            finish().await;
            let reply = resolve(&provisional.line());
            assert!(!reply.to_lowercase().contains("overlap"), "{reply}");
        })
        .await;
        // Filings get the lexical filing receipt; no overlap job is queued.
        assert_eq!(
            orch.db
                .local
                .query_one(
                    "SELECT COUNT(*) FROM queue_placement_jobs WHERE kind='overlap'",
                    (),
                    |row| row.i64(0),
                )
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            orch.db
                .local
                .query_one(
                    "SELECT COUNT(*) FROM run_queue WHERE execution_id='held-e'",
                    (),
                    |row| row.i64(0),
                )
                .await
                .unwrap(),
            0
        );
    }

    #[test]
    fn forecast_contract_roundtrips_without_discarding_soft_basis() {
        let outcomes: Vec<ForecastOutcome> =
            serde_json::from_str(token_forecast::contract::VALID_OUTCOMES_FIXTURE).unwrap();
        let mut snapshot = from_queue(
            &QueueState::default(),
            None,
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
                    vec![(format!("provisional-{n}"),format!("applied-{n}"))]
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
