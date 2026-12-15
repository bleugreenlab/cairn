//! Presentation of the runner's single ordered queue.
use cairn_core::internal::execution::placement::head_of_line::HeadOfLine;
#[cfg(test)]
use cairn_core::internal::execution::queue::QueuePlace;
use cairn_core::internal::execution::queue::{self, Activity, QueueItem};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::storage::RowExt;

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
    /// Distinct other threads whose held work waits on this entry, as the
    /// last settle derived it; `None` when no one waits.
    pub demand_threads: Option<u32>,
    pub endorsed_by: Vec<String>,
    /// Why the entry leads the line, as the last settle derived it.
    pub head_of_line: Option<String>,
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueView {
    pub items: Vec<QueueRow>,
    pub global_cap: usize,
}

/// Metadata and plain states are presentation only; membership, order and
/// admission always come from the queue authority.
pub async fn view(orch: &Orchestrator) -> Result<QueueView, String> {
    let state = queue::read(orch).await?;
    view_items(orch, state.items, state.global_cap).await
}

async fn view_items(
    orch: &Orchestrator,
    source: Vec<QueueItem>,
    global_cap: usize,
) -> Result<QueueView, String> {
    let mut items = Vec::with_capacity(source.len());
    for item in source {
        let mut row = QueueRow {
            state: item.state(None),
            item,
            project_id: None,
            project_key: None,
            issue_number: None,
            issue_title: None,
            thread_name: None,
            seq: None,
            pinned: false,
            wait_label: None,
            seated_external: false,
            placement_reason: None,
            demand_threads: None,
            endorsed_by: Vec::new(),
            head_of_line: None,
        };
        for db in orch.db.all_dbs().await {
            let id = row.item.execution_id.clone();
            let metadata = db
                .read(move |conn| {
                    let id = id.clone();
                    Box::pin(async move {
                        let mut rows = conn
                            .query(
                                "SELECT p.id, p.key, i.number, i.title, t.name, e.seq, i.id
                         FROM executions e JOIN issues i ON i.id = e.issue_id
                         JOIN projects p ON p.id = i.project_id
                         LEFT JOIN threads t ON t.id = i.parent_thread_id WHERE e.id = ?1",
                                [id.as_str()],
                            )
                            .await?;
                        let Some(meta) = rows.next().await? else {
                            return Ok(None);
                        };
                        let metadata = (
                            meta.text(0)?,
                            meta.text(1)?,
                            meta.i64(2)?,
                            meta.text(3)?,
                            meta.opt_text(4)?,
                            meta.i64(5)?,
                        );
                        let issue_id = meta.text(6)?;
                        drop(rows);
                        let mut waits = conn
                            .query(
                                "SELECT t.state,
                         CASE WHEN t.yield_reason = 'wait' THEN
                           (SELECT json_extract(aw.condition_json, '$.kind') FROM agent_waits aw
                             WHERE aw.job_id = j.id AND aw.state IN ('pending', 'resolving')
                             ORDER BY aw.created_at DESC LIMIT 1)
                         ELSE t.yield_reason END FROM jobs j
                         LEFT JOIN turns t ON t.id = j.current_turn_id
                         WHERE j.execution_id = ?1 AND j.status IN ('running', 'pending')",
                                [id.as_str()],
                            )
                            .await?;
                        let mut reasons = Vec::new();
                        let mut active = false;
                        while let Some(wait) = waits.next().await? {
                            let state = wait.opt_text(0)?;
                            if state.as_deref() == Some("running") {
                                active = true;
                            }
                            if state.as_deref() == Some("yielded") {
                                if let Some(reason) = wait.opt_text(1)? {
                                    if let Some(label) = wait_label(&reason) {
                                        reasons.push((label, answered_by_thread(&reason)));
                                    }
                                }
                            }
                        }
                        drop(waits);
                        let mut waiting = if active {
                            None
                        } else {
                            reasons.into_iter().next()
                        };
                        if !active && waiting.is_none() {
                            let mut supply = conn.query(
                                "SELECT 1 FROM provider_limit_holds h JOIN jobs j ON j.id = h.job_id
                                 WHERE j.execution_id = ?1 AND h.state = 'active'
                                   AND h.boundary_source <> 'queue'
                                 LIMIT 1",
                                [id.as_str()],
                            ).await?;
                            if supply.next().await?.is_some() {
                                waiting = Some(("provider limit", false));
                            }
                        }
                        if !active && waiting.is_none() {
                            let scope = cairn_core::internal::execution::approvals::ApprovalScope::Issues(vec![issue_id.clone()]);
                            if !cairn_core::internal::execution::approvals::pending_approvals_conn(conn, &scope).await?.is_empty() {
                                waiting = Some(("review", true));
                            } else {
                                let mut prs = conn.query(
                                    "SELECT checks_status FROM merge_requests WHERE issue_id = ?1 AND status = 'open' ORDER BY opened_at DESC LIMIT 1",
                                    [issue_id.as_str()],
                                ).await?;
                                if prs.next().await?.is_some() {
                                    waiting = Some(("review", true));
                                }
                            }
                        }
                        // Finished work on an unresolved issue holds its seat
                        // until someone resolves it: that is review, whoever
                        // answers it.
                        if !active && waiting.is_none() {
                            let mut complete = conn.query(
                                "SELECT 1 FROM executions WHERE id = ?1 AND status = 'complete'",
                                [id.as_str()],
                            ).await?;
                            if complete.next().await?.is_some() {
                                waiting = Some(("review", true));
                            }
                        }
                        Ok(Some((metadata, waiting)))
                    })
                })
                .await
                .map_err(|error| error.to_string())?;
            if let Some(((project_id, key, number, title, thread, seq), waiting)) = metadata {
                row.project_id = Some(project_id);
                row.project_key = Some(key);
                row.issue_number = Some(number);
                row.issue_title = Some(title);
                let waiting = waiting.map(|(label, by_thread)| match (&thread, by_thread) {
                    (Some(thread), true) => thread.clone(),
                    _ => label.to_string(),
                });
                row.thread_name = thread;
                row.seq = Some(seq);
                let label = if row.item.activity == Activity::Dormant {
                    row.item.external_wait
                } else {
                    waiting.as_deref()
                };
                row.state = row.item.state(label);
                row.seated_external = row.item.runs && row.item.external_wait.is_some();
                row.wait_label = label.map(str::to_owned);
                break;
            }
        }
        let id = row.item.execution_id.clone();
        let (pinned, reason, demand, endorsed_by, head) = orch.db.local.read(move |conn| {
            let id = id.clone();
            Box::pin(async move {
                let mut pins = conn.query(
                    "SELECT 1 FROM queue_position_locks l JOIN run_queue q ON q.execution_id=l.execution_id AND q.membership_id=l.membership_id WHERE l.execution_id=?1",
                    [id.as_str()]).await?;
                let pinned = pins.next().await?.is_some();
                drop(pins);
                let mut demands = conn.query(
                    "SELECT demand, endorsed_by, head_of_line FROM run_queue WHERE execution_id=?1",
                    [id.as_str()]).await?;
                let stored = demands.next().await?;
                let head = stored.as_ref().map(|row| row.text(2)).transpose()?
                    .and_then(|text| HeadOfLine::decode(&text))
                    .map(|head| head.phrase());
                let demand = stored.as_ref().map(|row| row.i64(0)).transpose()?
                    .and_then(|n| u32::try_from(n).ok()).filter(|n| *n > 0);
                let endorsed_by: Vec<String> = stored.map(|row| row.text(1)).transpose()?
                    .filter(|value| !value.is_empty())
                    .map(|value| serde_json::from_str(&value)).transpose()
                    .map_err(|error| cairn_core::internal::storage::DbError::Row(error.to_string()))?
                    .unwrap_or_default();
                drop(demands);
                let mut pending = conn.query(
                    "SELECT 1 FROM queue_placement_jobs j JOIN run_queue q
                     ON q.execution_id=j.execution_id AND q.membership_id=j.membership_id
                     WHERE j.execution_id=?1 AND j.kind='insertion'
                       AND j.state IN ('pending','leased') LIMIT 1",
                    [id.as_str()]).await?;
                let ranking_pending = pending.next().await?.is_some();
                drop(pending);
                if ranking_pending {
                    return Ok((pinned, Some("ranking pending".to_string()), demand, endorsed_by, head));
                }
                // The value reason only: demand is a fact read from the row.
                let mut reasons = conn.query(
                    "SELECT p.reason FROM queue_placements p WHERE p.execution_id=?1
                     AND p.membership_id=(SELECT membership_id FROM run_queue WHERE execution_id=?1)
                     AND p.status='applied' AND p.scorer NOT IN (?2, ?3, ?4) ORDER BY p.sequence DESC LIMIT 1",
                    [id.as_str(), queue::FACT_SCORERS[0], queue::FACT_SCORERS[1], queue::FACT_SCORERS[2]]).await?;
                let reason = reasons.next().await?.map(|row| row.text(0)).transpose()?.filter(|s| !s.is_empty());
                Ok((pinned, reason, demand, endorsed_by, head))
            })
        }).await.map_err(|e| e.to_string())?;
        row.pinned = pinned;
        row.placement_reason = reason;
        row.demand_threads = demand;
        row.head_of_line = head;
        for thread_id in endorsed_by {
            let mut label = thread_id.clone();
            for db in orch.db.all_dbs().await {
                let id = thread_id.clone();
                let name = db
                    .read(move |conn| {
                        Box::pin(async move {
                            let mut rows = conn
                                .query("SELECT name FROM threads WHERE id=?1", [id.as_str()])
                                .await?;
                            rows.next().await?.map(|row| row.text(0)).transpose()
                        })
                    })
                    .await
                    .map_err(|error| error.to_string())?;
                if let Some(name) = name {
                    label = name;
                    break;
                }
            }
            row.endorsed_by.push(label);
        }
        items.push(row);
    }
    Ok(QueueView { items, global_cap })
}

pub async fn move_message(
    orch: &Orchestrator,
    execution_id: &str,
    change: &queue::QueueChange,
) -> String {
    // The position is the entry's place in the list as every surface shows
    // it, never its stored rank.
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
    // A seat the moved entry gave up goes to whoever the same pass seated.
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

/// What an unseated moved entry does next, in the receipt's words.
fn unseated_outlook(change: &queue::QueueChange, execution_id: &str) -> &'static str {
    match change.item(execution_id).map(|item| item.activity) {
        Some(Activity::Dormant) => "When its work is due, it waits for the next free seat.",
        _ => "It runs at the next free seat.",
    }
}

/// A thread child's question, plan or open pull request is answered by its
/// thread, so it waits on the thread by name rather than on a person.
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
    // Paced work runs above the seats and is counted apart from them.
    if paced > 0 {
        out.push_str(&format!("; {paced} paced"));
    }
    out.push('\n');
    out.push_str(
        "\nPositions are what a move names; seats come first, so a low position held by a \
         running entry is its seat. Move to position:\"front\" to be first in line without \
         taking a seat.\n",
    );
    // The number a move names: each unparked row's place in the shown order,
    // which `view` keeps. Groups below regroup rows, so a Waiting entry
    // between queued ones still prints its own number.
    let positions: std::collections::HashMap<&str, usize> = view
        .items
        .iter()
        .filter(|row| !row.item.parked)
        .enumerate()
        .map(|(index, row)| (row.item.execution_id.as_str(), index + 1))
        .collect();
    // Each group keeps the authority's order; a row's state carries a seat or
    // line number only when the row takes room.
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

/// The name a queue action takes for this entry: its canonical execution URI,
/// or the raw id only when its execution record could not be read.
fn execution_label(row: &QueueRow) -> String {
    match (&row.project_key, row.issue_number, row.seq) {
        (Some(key), Some(number), Some(seq)) => {
            cairn_uri::build_issue_execution_uri(key, number as i32, seq as i32)
        }
        _ => format!("execution {}", row.item.execution_id),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(id: &str, seq: i64, rank: Option<usize>, runs: bool, activity: Activity) -> QueueRow {
        let place = match (runs, activity) {
            (true, _) => Some(QueuePlace::Seat { place: 1, of: 25 }),
            (false, Activity::Wanting) => Some(QueuePlace::Line { place: 1 }),
            _ => None,
        };
        let item = QueueItem {
            execution_id: id.into(),
            issue_id: format!("issue-{id}"),
            thread_id: Some("t".into()),
            rank,
            runs,
            paced: false,
            parked: rank.is_none(),
            activity,
            external_wait: (activity == Activity::Dormant).then_some("review"),
            place: place.filter(|_| rank.is_some()),
        };
        QueueRow {
            state: item.state((activity == Activity::Dormant).then_some("review")),
            wait_label: (activity == Activity::Dormant).then(|| "review".into()),
            seated_external: runs && activity == Activity::Dormant,
            item,
            project_id: Some("p".into()),
            project_key: Some("prj".into()),
            issue_number: Some(1),
            issue_title: Some("Issue".into()),
            thread_name: Some("alpha".into()),
            seq: Some(seq),
            pinned: false,
            placement_reason: None,
            demand_threads: None,
            endorsed_by: Vec::new(),
            head_of_line: None,
        }
    }

    #[test]
    fn wait_states_are_plain_labels_not_queue_mechanisms() {
        for (reason, label) in [
            ("provider_limit", Some("provider limit")),
            ("checks", Some("check")),
            ("user_input", Some("person")),
            ("dependency_wait", Some("task work")),
            ("run_queue", None),
            ("run_batch", None),
            ("mcp_continuation", None),
        ] {
            assert_eq!(wait_label(reason), label);
        }
    }

    #[test]
    fn presentation_keeps_authority_order_and_says_what_each_entry_is_doing() {
        let view = QueueView {
            items: vec![
                row("a", 1, Some(1), false, Activity::Dormant),
                row("b", 2, Some(2), false, Activity::Wanting),
                row("c", 3, Some(3), true, Activity::Active),
                row("d", 4, Some(4), true, Activity::Wanting),
                row("e", 5, None, false, Activity::Dormant),
            ],
            global_cap: 2,
        };
        let text = render(&view);
        assert!(text.contains("Running 2 of 2; 1 queued\n"), "{text}");
        assert!(!text.contains("paced"), "no paced count when none: {text}");
        // Each entry is named by the execution URI a queue action takes.
        let a = "cairn://p/prj/1/executions/1";
        let b = "cairn://p/prj/1/executions/2";
        let c = "cairn://p/prj/1/executions/3";
        let d = "cairn://p/prj/1/executions/4";
        let e = "cairn://p/prj/1/executions/5";
        assert!(text.contains(&format!(
            "- position 1 · [prj/1 — Issue](cairn://p/prj/1) · alpha · waiting on review · {a}\n"
        )));
        assert!(text.contains(&format!(
            "- position 2 · [prj/1 — Issue](cairn://p/prj/1) · alpha · queued 1 · {b}\n"
        )));
        assert!(text.contains(&format!("running 1/25 · {c}\n")));
        assert!(
            text.contains("- [prj/1 — Issue](cairn://p/prj/1) · alpha · parked ·"),
            "a parked row has no position: {text}"
        );
        assert!(!text.contains("execution a"), "{text}");
        assert!(!text.contains("waiting\n"), "no entry is demanded: {text}");
        let at = |needle: &str| text.find(needle).unwrap();
        assert!(at("## Running") < at(c) && at(c) < at(d));
        assert!(at("## Queued") < at(b) && at(b) < at("## Waiting"));
        assert!(at("## Waiting") < at(a));
        assert!(at("## Parked") < at(e));
        for old in [
            "running line",
            "focus slot",
            "fleet slot",
            "re-entry ahead",
            "Start now",
        ] {
            assert!(!text.contains(old));
        }
    }

    /// Each unparked row prints the position a move names, which is
    /// `QueueState::shown_position`, even where grouping prints a waiting
    /// entry apart from the queued ones it sits between.
    #[test]
    fn every_unparked_row_prints_the_position_a_move_names() {
        let mut queued_two = row("queued-two", 4, Some(4), false, Activity::Wanting);
        queued_two.item.place = Some(QueuePlace::Line { place: 2 });
        let rows = vec![
            row("seat", 1, Some(1), true, Activity::Active),
            row("queued-one", 2, Some(2), false, Activity::Wanting),
            row("waiting", 3, Some(3), false, Activity::Dormant),
            queued_two,
            row("parked", 5, None, false, Activity::Dormant),
        ];
        let state = queue::QueueState {
            items: rows.iter().map(|row| row.item.clone()).collect(),
            global_cap: 1,
        };
        let text = render(&QueueView {
            items: rows,
            global_cap: 1,
        });
        assert!(text.contains("Move to position:\"front\""), "{text}");
        for (id, seq) in [
            ("seat", 1),
            ("queued-one", 2),
            ("waiting", 3),
            ("queued-two", 4),
        ] {
            let position = state.shown_position(id).unwrap();
            let line = text
                .lines()
                .find(|line| line.ends_with(&format!("/executions/{seq}")))
                .unwrap();
            assert!(
                line.starts_with(&format!("- position {position} · ")),
                "{id}: {line}"
            );
        }
        // Waiting prints after both queued rows, so line order is not the
        // order of positions; the printed number is.
        let at = |needle: &str| text.find(needle).unwrap();
        assert!(at("/executions/4\n") < at("/executions/3\n"));
        let parked = text
            .lines()
            .find(|line| line.ends_with("/executions/5"))
            .unwrap();
        assert!(!parked.contains("position"), "{parked}");
    }

    /// A demanded entry says how many other threads wait on it, whether it
    /// runs or waits for a seat.
    #[test]
    fn a_demanded_entry_says_how_many_threads_wait_on_it() {
        let mut seated = row("seated", 1, Some(1), true, Activity::Active);
        seated.demand_threads = Some(1);
        seated.endorsed_by = vec!["harness".into()];
        let mut waiting = row("waiting", 2, Some(2), false, Activity::Wanting);
        waiting.demand_threads = Some(2);
        waiting.placement_reason = Some("ranking pending".into());
        let mut endorsed = row("endorsed", 3, Some(3), false, Activity::Wanting);
        endorsed.endorsed_by = vec!["harness".into()];
        let text = render(&QueueView {
            items: vec![seated, waiting, endorsed],
            global_cap: 1,
        });
        assert!(
            text.contains("/executions/3\n  endorsed by harness\n"),
            "{text}"
        );
        assert_eq!(text.matches("endorsed by harness").count(), 1, "{text}");
        assert!(
            text.contains("/executions/1\n  1 thread waiting\n"),
            "{text}"
        );
        assert!(
            text.contains("/executions/2\n  2 threads waiting; ranking pending\n"),
            "{text}"
        );
    }

    /// The head-of-line reason leads an entry's facts line.
    #[test]
    fn a_head_of_line_entry_says_why_first() {
        let mut fix = row("fix", 1, Some(1), false, Activity::Wanting);
        fix.head_of_line = Some("fixes main compile break cairn/9544 (rust-tests:linux)".into());
        fix.demand_threads = Some(1);
        let text = render(&QueueView {
            items: vec![fix],
            global_cap: 0,
        });
        assert!(
            text.contains("/executions/1\n  head of line: fixes main compile break cairn/9544 (rust-tests:linux); 1 thread waiting\n"),
            "{text}"
        );
    }

    /// A thread whose work is all running or waiting on a person reads with no
    /// list numbers and no rank: 52 while four run and none is queued was
    /// the defect.
    #[test]
    fn running_and_waiting_work_reads_with_no_rank() {
        let view = QueueView {
            items: vec![
                row("review", 1, Some(42), false, Activity::Dormant),
                row("run", 2, Some(50), true, Activity::Active),
            ],
            global_cap: 25,
        };
        let text = render(&view);
        assert!(text.contains("0 queued"));
        assert!(!text.contains("## Queued"));
        for rank in ["42", "50"] {
            assert!(!text.contains(rank), "{rank} leaked into:\n{text}");
        }
        assert!(text
            .lines()
            .all(|line| !line.starts_with(|c: char| c.is_ascii_digit())));
    }

    /// Hand-worked cases (c) and (e) through the operator's move. A seated
    /// waiter dropped among working seats still shows with the waiting seats,
    /// but is stored where it shows at the drop once it works again, not at
    /// the top of the list. A working entry dropped into the backlog gives its
    /// seat up, and the receipt names the entry that took it.
    #[tokio::test]
    async fn an_operator_drop_stores_a_waiter_for_its_wake_and_names_who_fills_a_freed_seat() {
        use cairn_core::internal::execution::placement::protection::{Actor, Mutation};
        use cairn_core::internal::execution::queue::testing::{
            seed_execution, seed_job, seed_project, seed_stored_status,
        };
        let orch = crate::test_support::test_orchestrator(
            cairn_core::internal::storage::migrated_test_db("queue-operator-drops.db").await,
        );
        let db = &orch.db.local;
        seed_project(db).await;
        let ids = ["d1", "d2", "w1", "w2", "w3", "q1"];
        for (n, id) in ids.iter().enumerate() {
            seed_execution(db, n + 1, id).await;
        }
        // d1 and d2 wait on review, w1 to w3 work, and q1 is ready. The
        // waiters rank first, as on the live line the review measured.
        for (id, status) in [
            ("d1", "complete"),
            ("d2", "complete"),
            ("w1", "running"),
            ("w2", "running"),
            ("w3", "running"),
            ("q1", "pending"),
        ] {
            seed_job(db, id, &format!("job-{id}"), status).await;
        }
        db.execute_script(
            "INSERT INTO merge_requests
               (id,job_id,project_id,issue_id,title,source_branch,target_branch,status,merge_method,opened_at,updated_at)
             VALUES('pr-d1','job-d1','p','i-d1','PR','d1','main','open','squash',1,1),
                   ('pr-d2','job-d2','p','i-d2','PR','d2','main','open','squash',1,1);
             INSERT INTO run_queue(execution_id,issue_id,rank,added_at,seat_place) VALUES
               ('d1','i-d1',1,1,1),('d2','i-d2',2,1,2),('w1','i-w1',3,1,3),
               ('w2','i-w2',4,1,4),('w3','i-w3',5,1,5),('q1','i-q1',6,1,0);",
        )
        .await
        .unwrap();
        seed_stored_status(db).await;
        orch.update_settings(cairn_core::models::UpdateSettings {
            max_concurrent_executions: Some(5),
            ..Default::default()
        })
        .unwrap();
        let shown = |state: &queue::QueueState| -> Vec<String> {
            state
                .items
                .iter()
                .filter(|item| !item.parked)
                .map(|item| item.execution_id.clone())
                .collect()
        };
        let stored = || async {
            queue::stored_rows(db)
                .await
                .unwrap()
                .into_iter()
                .map(|row| row.execution_id)
                .collect::<Vec<_>>()
        };
        let operator_move = |id: &str, beside: &'static str, after: bool| {
            let id = id.to_owned();
            let orch = &orch;
            async move {
                let change = queue::apply_override_with_delta(
                    orch,
                    Actor {
                        provenance: serde_json::json!({"source": "desktop"}),
                        project_id: None,
                        thread_id: None,
                    },
                    Mutation::Move {
                        execution_id: id.clone(),
                        position: 1,
                    },
                    Some((beside, after)),
                )
                .await
                .unwrap();
                let message = move_message(orch, &id, &change).await;
                (change, message)
            }
        };
        let before = queue::read(&orch).await.unwrap();
        assert_eq!(shown(&before), ["w1", "w2", "w3", "d1", "d2", "q1"]);

        // (c) d2 dragged up before w2. It cannot show there while it waits.
        let (change, message) = operator_move("d2", "w2", false).await;
        assert_eq!(shown(&change), ["w1", "w2", "w3", "d1", "d2", "q1"]);
        assert_eq!(message, "Moved to position 5; no seat changed hands.");
        assert_eq!(
            stored().await,
            ["d1", "w1", "d2", "w2", "w3", "q1"],
            "stored just before w2, not at the top"
        );
        assert!(change.lost_seats.is_empty() && change.gained_seats.is_empty());

        // (e) w3 dragged to the head of the backlog: q1 takes its seat.
        let (change, message) = operator_move("w3", "q1", true).await;
        assert_eq!(shown(&change), ["w1", "w2", "q1", "d1", "d2", "w3"]);
        assert_eq!(
            message,
            "Moved to position 6, 1st in line for a seat. It gave up its seat, and eligible running work will yield \
             at its next safe boundary. It runs at the next free seat. p/6 took the freed seat."
        );

        // d2 wakes and shows where it was dropped: after w1, before w2.
        db.execute("UPDATE jobs SET status='running' WHERE id='job-d2'", ())
            .await
            .unwrap();
        seed_stored_status(db).await;
        let woken = queue::read(&orch).await.unwrap();
        assert_eq!(&shown(&woken)[..3], ["w1", "d2", "w2"]);
    }
}
