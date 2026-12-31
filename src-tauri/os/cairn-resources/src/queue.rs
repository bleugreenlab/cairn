use cairn_core::internal::execution::approvals::{pending_approvals_conn, ApprovalScope};
use cairn_core::internal::execution::placement::head_of_line::HeadOfLine;
#[cfg(test)]
use cairn_core::internal::execution::queue::QueuePlace;
use cairn_core::internal::execution::queue::{self, Activity, QueueItem};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbError, DbResult, RowExt, TrackedConnection};
use cairn_db::turso::Row;
use std::collections::{BTreeSet, HashMap, HashSet};

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueRow {
    #[serde(flatten)]
    pub item: QueueItem,
    pub project_id: Option<String>,
    pub project_key: Option<String>,
    pub issue_number: Option<i64>,
    pub issue_title: Option<String>,
    pub thread_name: Option<String>,
    pub seq: Option<i64>,
    pub state: String,
    pub wait_label: Option<String>,
    pub seated_external: bool,
    pub pinned: bool,
    pub placement_reason: Option<String>,
    pub demand_threads: Option<u32>,
    pub endorsed_by: Vec<String>,
    pub head_of_line: Option<String>,
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueView {
    pub items: Vec<QueueRow>,
    pub global_cap: usize,
}

pub async fn view(orch: &Orchestrator) -> Result<QueueView, String> {
    let state = queue::read(orch).await?;
    view_items(orch, state.items, state.global_cap).await
}

#[derive(Default)]
struct StoredFacts {
    pinned: bool,
    placement_reason: Option<String>,
    demand_threads: Option<u32>,
    endorsed_by: Vec<String>,
    head_of_line: Option<String>,
}

struct ExecutionFacts {
    project_id: String,
    project_key: String,
    issue_id: String,
    issue_number: i64,
    issue_title: String,
    thread_name: Option<String>,
    seq: i64,
    complete: bool,
    waiting: Option<Waiting>,
}

#[derive(Clone, Copy)]
struct Waiting {
    label: &'static str,
    by_thread: bool,
}

const REVIEW: Waiting = Waiting {
    label: "review",
    by_thread: true,
};

async fn listed<T>(
    conn: &TrackedConnection,
    sql: &str,
    ids: &[String],
    read: fn(&Row) -> DbResult<T>,
) -> DbResult<Vec<T>> {
    let mut out = Vec::new();
    for chunk in ids.chunks(cairn_db::sql::IN_LIST_CHUNK) {
        let (list, values) = cairn_db::sql::text_in_list(chunk);
        let mut rows = conn.query(&sql.replace("{ids}", &list), values).await?;
        while let Some(row) = rows.next().await? {
            out.push(read(&row)?);
        }
    }
    Ok(out)
}

async fn stored_facts(
    conn: &TrackedConnection,
    ids: &[String],
) -> DbResult<HashMap<String, StoredFacts>> {
    let scorers = queue::FACT_SCORERS
        .map(|scorer| format!("'{scorer}'"))
        .join(", ");
    let sql = format!(
        "SELECT q.execution_id, q.demand, q.endorsed_by, q.head_of_line, l.execution_id IS NOT NULL,
                CASE WHEN EXISTS (
                  SELECT 1 FROM queue_placement_jobs j
                   WHERE j.execution_id = q.execution_id AND j.membership_id = q.membership_id
                     AND j.kind = 'insertion' AND +j.state IN ('pending', 'leased'))
                THEN 'ranking pending'
                ELSE (
                  SELECT p.reason FROM queue_placements p
                   WHERE p.execution_id = q.execution_id AND p.membership_id = q.membership_id
                     AND p.status = 'applied' AND p.scorer NOT IN ({scorers})
                   ORDER BY p.sequence DESC LIMIT 1)
                END
           FROM run_queue q
           LEFT JOIN queue_position_locks l
             ON l.execution_id = q.execution_id AND l.membership_id = q.membership_id
          WHERE q.execution_id IN ({{ids}})"
    );
    let facts = listed(conn, &sql, ids, |row| {
        let endorsed_by = row.text(2)?;
        Ok((
            row.text(0)?,
            StoredFacts {
                pinned: row.i64(4)? != 0,
                placement_reason: row.opt_text(5)?.filter(|reason| !reason.is_empty()),
                demand_threads: u32::try_from(row.i64(1)?).ok().filter(|n| *n > 0),
                endorsed_by: if endorsed_by.is_empty() {
                    Vec::new()
                } else {
                    serde_json::from_str(&endorsed_by)
                        .map_err(|error| DbError::Row(error.to_string()))?
                },
                head_of_line: HeadOfLine::decode(&row.text(3)?).map(|head| head.phrase()),
            },
        ))
    })
    .await?;
    Ok(facts.into_iter().collect())
}

async fn execution_facts(
    conn: &TrackedConnection,
    ids: &[String],
) -> DbResult<HashMap<String, ExecutionFacts>> {
    let mut facts: HashMap<String, ExecutionFacts> = listed(
        conn,
        "SELECT e.id, p.id, p.key, i.id, i.number, i.title, t.name, e.seq, e.status = 'complete'
           FROM executions e
           JOIN issues i ON i.id = e.issue_id
           JOIN projects p ON p.id = i.project_id
           LEFT JOIN threads t ON t.id = i.parent_thread_id
          WHERE e.id IN ({ids})",
        ids,
        |row| {
            Ok((
                row.text(0)?,
                ExecutionFacts {
                    project_id: row.text(1)?,
                    project_key: row.text(2)?,
                    issue_id: row.text(3)?,
                    issue_number: row.i64(4)?,
                    issue_title: row.text(5)?,
                    thread_name: row.opt_text(6)?,
                    seq: row.i64(7)?,
                    complete: row.i64(8)? != 0,
                    waiting: None,
                },
            ))
        },
    )
    .await?
    .into_iter()
    .collect();
    let mut active = HashSet::new();
    // WHY: without the unary plus Turso seeks jobs by status and walks every open job.
    for (id, state, reason) in listed(
        conn,
        "SELECT j.execution_id, t.state,
                CASE WHEN t.yield_reason = 'wait' THEN
                  (SELECT json_extract(aw.condition_json, '$.kind') FROM agent_waits aw
                    WHERE aw.job_id = j.id AND aw.state IN ('pending', 'resolving')
                    ORDER BY aw.created_at DESC LIMIT 1)
                ELSE t.yield_reason END
           FROM jobs j
           LEFT JOIN turns t ON t.id = j.current_turn_id
          WHERE j.execution_id IN ({ids}) AND +j.status IN ('running', 'pending')
          ORDER BY j.status, j.rowid",
        ids,
        |row| Ok((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
    )
    .await?
    {
        match state.as_deref() {
            Some("running") => {
                active.insert(id);
            }
            Some("yielded") => {
                let waiting = reason.as_deref().and_then(|reason| {
                    Some(Waiting {
                        label: wait_label(reason)?,
                        by_thread: answered_by_thread(reason),
                    })
                });
                if let Some(facts) = facts.get_mut(&id) {
                    facts.waiting = facts.waiting.or(waiting);
                }
            }
            _ => {}
        }
    }
    for id in &active {
        if let Some(facts) = facts.get_mut(id) {
            facts.waiting = None;
        }
    }
    let undecided = |facts: &HashMap<String, ExecutionFacts>| -> Vec<(String, String)> {
        facts
            .iter()
            .filter(|(id, facts)| facts.waiting.is_none() && !active.contains(*id))
            .map(|(id, facts)| (id.clone(), facts.issue_id.clone()))
            .collect()
    };
    let executions: Vec<String> = undecided(&facts).into_iter().map(|(id, _)| id).collect();
    for id in listed(
        conn,
        "SELECT j.execution_id
           FROM jobs j
           JOIN provider_limit_holds h ON h.job_id = j.id
          WHERE j.execution_id IN ({ids}) AND h.state = 'active'
            AND h.boundary_source <> 'queue'",
        &executions,
        |row| row.text(0),
    )
    .await?
    {
        if let Some(facts) = facts.get_mut(&id) {
            facts.waiting = Some(Waiting {
                label: "provider limit",
                by_thread: false,
            });
        }
    }
    let undecided = undecided(&facts);
    let issues: Vec<String> = undecided
        .iter()
        .map(|(_, issue)| issue.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let mut in_review: HashSet<String> = listed(
        conn,
        "SELECT issue_id FROM merge_requests WHERE issue_id IN ({ids}) AND status = 'open'",
        &issues,
        |row| row.text(0),
    )
    .await?
    .into_iter()
    .collect();
    let scope = ApprovalScope::Issues(issues);
    in_review.extend(
        pending_approvals_conn(conn, &scope)
            .await?
            .into_iter()
            .map(|approval| approval.issue_id),
    );
    for (id, issue) in undecided {
        if let Some(facts) = facts.get_mut(&id) {
            if facts.complete || in_review.contains(&issue) {
                facts.waiting = Some(REVIEW);
            }
        }
    }
    Ok(facts)
}

async fn view_items(
    orch: &Orchestrator,
    source: Vec<QueueItem>,
    global_cap: usize,
) -> Result<QueueView, String> {
    if source.is_empty() {
        return Ok(QueueView {
            items: Vec::new(),
            global_cap,
        });
    }
    let mut unplaced: Vec<String> = source
        .iter()
        .map(|item| item.execution_id.clone())
        .collect();
    let ids = unplaced.clone();
    let mut stored = orch
        .db
        .local
        .read(move |conn| {
            let ids = ids.clone();
            Box::pin(async move { stored_facts(conn, &ids).await })
        })
        .await
        .map_err(|error| error.to_string())?;
    let mut unnamed: Vec<String> = stored
        .values()
        .flat_map(|facts| facts.endorsed_by.iter().cloned())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let mut executions: HashMap<String, ExecutionFacts> = HashMap::new();
    let mut threads: HashMap<String, String> = HashMap::new();
    for db in orch.db.all_dbs().await {
        if unplaced.is_empty() && unnamed.is_empty() {
            break;
        }
        let (ids, thread_ids) = (unplaced.clone(), unnamed.clone());
        let (found, named) = db
            .read(move |conn| {
                let (ids, thread_ids) = (ids.clone(), thread_ids.clone());
                Box::pin(async move {
                    let found = execution_facts(conn, &ids).await?;
                    let named = listed(
                        conn,
                        "SELECT id, name FROM threads WHERE id IN ({ids})",
                        &thread_ids,
                        |row| Ok((row.text(0)?, row.text(1)?)),
                    )
                    .await?;
                    Ok((found, named))
                })
            })
            .await
            .map_err(|error| error.to_string())?;
        executions.extend(found);
        threads.extend(named);
        unplaced.retain(|id| !executions.contains_key(id));
        unnamed.retain(|id| !threads.contains_key(id));
    }
    let items = source
        .into_iter()
        .map(|item| {
            let stored = stored.remove(&item.execution_id).unwrap_or_default();
            let facts = executions.remove(&item.execution_id);
            let label = facts.as_ref().and_then(|facts| {
                if item.activity == Activity::Dormant {
                    return item.external_wait.map(str::to_owned);
                }
                let waiting = facts.waiting?;
                Some(match &facts.thread_name {
                    Some(thread) if waiting.by_thread => thread.clone(),
                    _ => waiting.label.to_owned(),
                })
            });
            let mut row = QueueRow {
                state: item.state(label.as_deref()),
                seated_external: facts.is_some() && item.runs && item.external_wait.is_some(),
                item,
                project_id: None,
                project_key: None,
                issue_number: None,
                issue_title: None,
                thread_name: None,
                seq: None,
                wait_label: label,
                pinned: stored.pinned,
                placement_reason: stored.placement_reason,
                demand_threads: stored.demand_threads,
                endorsed_by: stored
                    .endorsed_by
                    .into_iter()
                    .map(|id| threads.get(&id).cloned().unwrap_or(id))
                    .collect(),
                head_of_line: stored.head_of_line,
            };
            if let Some(facts) = facts {
                row.project_id = Some(facts.project_id);
                row.project_key = Some(facts.project_key);
                row.issue_number = Some(facts.issue_number);
                row.issue_title = Some(facts.issue_title);
                row.thread_name = facts.thread_name;
                row.seq = Some(facts.seq);
            }
            row
        })
        .collect();
    Ok(QueueView { items, global_cap })
}

pub async fn move_message(
    orch: &Orchestrator,
    execution_id: &str,
    change: &queue::QueueChange,
) -> String {
    let shown = change.shown_position(execution_id);
    let mut message = match (shown, change.item(execution_id)) {
        (Some(position), Some(item)) => {
            let mut message = format!("Moved to position {position}");
            if let Some(queue::QueuePlace::Seat { place, of }) = item.place {
                if place != position {
                    message.push_str(&format!(" (seat {place}/{of})"));
                }
            }
            if let Some(in_line) = item.in_line_phrase() {
                message.push_str(&format!(", {in_line}"));
            }
            message
        }
        _ => "Moved the execution".into(),
    };
    let seated = change.runs(execution_id);
    let gave_up = change
        .lost_seats
        .iter()
        .find(|item| item.execution_id == execution_id);
    let victims: Vec<&QueueItem> = change
        .lost_seats
        .iter()
        .filter(|item| item.execution_id != execution_id)
        .collect();
    if victims.is_empty() && gave_up.is_none() {
        if change.own_slice && !seated {
            message.push_str("; it holds no seat because none of your entries gave one up. It runs at the next free seat, or when the operator moves it in.");
        } else if !seated {
            message.push_str(&format!(
                "; it holds no seat, so no seat changed hands. {}",
                unseated_outlook(change, execution_id)
            ));
        } else {
            message.push_str("; no seat changed hands.");
        }
        return message;
    }
    message.push('.');
    let replacements: Vec<&QueueItem> = if gave_up.is_some() {
        change
            .gained_seats
            .iter()
            .filter(|item| item.execution_id != execution_id)
            .collect()
    } else {
        Vec::new()
    };
    let metadata = if victims.is_empty() && replacements.is_empty() {
        None
    } else {
        view_items(
            orch,
            victims
                .iter()
                .chain(&replacements)
                .map(|item| (*item).clone())
                .collect(),
            change.global_cap,
        )
        .await
        .ok()
    };
    let identity = |item: &QueueItem| {
        metadata
            .as_ref()
            .and_then(|view| {
                let row = view
                    .items
                    .iter()
                    .find(|row| row.item.execution_id == item.execution_id)?;
                Some(format!(
                    "{}/{}",
                    row.project_key.as_ref()?,
                    row.issue_number?
                ))
            })
            .unwrap_or_else(|| format!("issue {}", item.issue_id))
    };
    if let Some(item) = gave_up {
        message.push_str(match item.activity {
            Activity::Active => " It gave up its seat, and eligible running work will yield at its next safe boundary.",
            _ => " It gave up its seat.",
        });
        message.push(' ');
        message.push_str(unseated_outlook(change, execution_id));
        if !replacements.is_empty() {
            let names: Vec<String> = replacements.iter().map(|item| identity(item)).collect();
            let seats = if names.len() == 1 { "seat" } else { "seats" };
            message.push_str(&format!(" {} took the freed {seats}.", names.join(" and ")));
        }
    }
    for victim in victims {
        let identity = identity(victim);
        match victim.activity {
            Activity::Dormant => {
                if let Some(waiting) = victim.external_wait {
                    message.push_str(&format!(
                        " {identity}, waiting on {waiting}, gave up its seat. If it wakes, it will wait for a free seat."
                    ));
                } else {
                    message.push_str(&format!(" {identity}, idle, gave up its seat."));
                }
            }
            Activity::Active => {
                if change.own_slice {
                    message.push_str(&format!(
                        " {identity} gave up its seat in the trade and eligible running work will yield at its next safe boundary."
                    ));
                } else if !change
                    .items
                    .iter()
                    .any(|item| item.runs && item.activity == Activity::Dormant)
                {
                    message.push_str(&format!(
                        " {identity} lost its seat and eligible running work will yield at its next safe boundary; no seated entry was waiting."
                    ));
                } else {
                    message.push_str(&format!(
                        " {identity} lost its seat and eligible running work will yield at its next safe boundary."
                    ));
                }
            }
            Activity::Wanting => message.push_str(&format!(
                " {identity} lost its seat and will wait for a free seat."
            )),
        }
    }
    message
}

fn unseated_outlook(change: &queue::QueueChange, execution_id: &str) -> &'static str {
    match change.item(execution_id).map(|item| item.activity) {
        Some(Activity::Dormant) => "When its work is due, it waits for the next free seat.",
        _ => "It runs at the next free seat.",
    }
}

fn answered_by_thread(reason: &str) -> bool {
    matches!(reason, "user_input" | "review" | "artifact")
}

fn wait_label(reason: &str) -> Option<&'static str> {
    match reason {
        "queue" | "run_queue" => None,
        "user_input" | "permission" | "safety_pause" => Some("person"),
        "provider_limit" | "supply" => Some("provider limit"),
        "checks" | "check" => Some("check"),
        "review" | "artifact" => Some("review"),
        "dependencies" | "dependency_wait" => Some("task work"),
        "duration" => Some("timer"),
        "terminal" | "run_batch" | "mcp_continuation" => None,
        _ => None,
    }
}

pub(super) async fn read_project_queue(
    orch: &Orchestrator,
    _project: &str,
) -> Result<String, String> {
    view(orch)
        .await
        .map(|view| render(&view))
        .map_err(|error| format!("Could not read the queue: {error}"))
}

type QueueGroup = (&'static str, fn(&QueueItem) -> bool);

pub(super) fn render(view: &QueueView) -> String {
    let running = view.items.iter().filter(|row| row.item.runs).count();
    let queued = view
        .items
        .iter()
        .filter(|row| !row.item.paced && row.item.in_line().is_some())
        .count();
    let paced = view.items.iter().filter(|row| row.item.paced).count();
    let mut out = format!(
        "# Queue\n\nRunning {running} of {}; {queued} queued",
        view.global_cap
    );
    if paced > 0 {
        out.push_str(&format!("; {paced} paced"));
    }
    out.push('\n');
    out.push_str(
        "\nPositions are what a move names; seats come first, so a low position held by a \
         running entry is its seat. Move to position:\"front\" to be first in line without \
         taking a seat.\n",
    );
    let positions: std::collections::HashMap<&str, usize> = view
        .items
        .iter()
        .filter(|row| !row.item.parked)
        .enumerate()
        .map(|(index, row)| (row.item.execution_id.as_str(), index + 1))
        .collect();
    let groups: [QueueGroup; 5] = [
        ("Running", |item| item.runs),
        ("Paced", |item| item.paced),
        ("Queued", |item| !item.paced && item.in_line().is_some()),
        ("Waiting", |item| {
            !item.runs && !item.paced && !item.parked && item.in_line().is_none()
        }),
        ("Parked", |item| item.parked),
    ];
    for (heading, member) in groups {
        let rows: Vec<&QueueRow> = view.items.iter().filter(|row| member(&row.item)).collect();
        if rows.is_empty() {
            continue;
        }
        out.push_str(&format!("\n## {heading}\n\n"));
        for row in rows {
            let position = positions
                .get(row.item.execution_id.as_str())
                .map(|position| format!("position {position} · "))
                .unwrap_or_default();
            out.push_str(&format!(
                "- {position}{} · {} · {} · {}\n",
                issue_label(row),
                row.thread_name.as_deref().unwrap_or("no thread"),
                row.state,
                execution_label(row)
            ));
            let mut facts = Vec::new();
            if let Some(head) = &row.head_of_line {
                facts.push(format!("head of line: {head}"));
            }
            if let Some(count) = row.demand_threads.filter(|count| *count > 0) {
                facts.push(cairn_core::internal::execution::placement::demand::phrase(
                    count,
                ));
            } else if !row.endorsed_by.is_empty() {
                let names = if row.endorsed_by.len() < 3 {
                    row.endorsed_by.join(", ")
                } else {
                    row.endorsed_by.len().to_string()
                };
                facts.push(format!("endorsed by {names}"));
            }
            if row.placement_reason.as_deref() == Some("ranking pending") {
                facts.push("ranking pending".into());
            }
            if !facts.is_empty() {
                out.push_str(&format!("  {}\n", facts.join("; ")));
            }
            if let Some(reason) = row
                .placement_reason
                .as_deref()
                .filter(|reason| *reason != "ranking pending")
            {
                out.push_str(&format!("  {reason}\n"));
            }
            if row.pinned {
                out.push_str("  Pinned after an explicit move.\n");
            }
        }
    }
    out
}

fn issue_label(row: &QueueRow) -> String {
    match (&row.project_key, row.issue_number) {
        (Some(key), Some(number)) => {
            let key = cairn_uri::canonical_project(key);
            format!(
                "[{key}/{number} — {}](cairn://p/{key}/{number})",
                row.issue_title.as_deref().unwrap_or("")
            )
        }
        _ => format!("issue {}", row.item.issue_id),
    }
}

fn execution_label(row: &QueueRow) -> String {
    match (&row.project_key, row.issue_number, row.seq) {
        (Some(key), Some(number), Some(seq)) => {
            cairn_uri::build_issue_execution_uri(key, number as i32, seq as i32)
        }
        _ => format!("execution {}", row.item.execution_id),
    }
}

#[cfg(test)]
mod tests;
