//! Presentation of the runner's single ordered queue.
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
    pub pinned: bool,
    pub placement_reason: Option<String>,
    /// Distinct other threads whose held work waits on this entry, as the
    /// last settle derived it; `None` when no one waits.
    pub demand_threads: Option<u32>,
    pub endorsed_by: Vec<String>,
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
    let mut items = Vec::with_capacity(state.items.len());
    for item in state.items {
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
            placement_reason: None,
            demand_threads: None,
            endorsed_by: Vec::new(),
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
                row.state = row.item.state(waiting.as_deref());
                break;
            }
        }
        let id = row.item.execution_id.clone();
        let (pinned, reason, demand, endorsed_by) = orch.db.local.read(move |conn| {
            let id = id.clone();
            Box::pin(async move {
                let mut pins = conn.query(
                    "SELECT 1 FROM queue_position_locks l JOIN run_queue q ON q.execution_id=l.execution_id AND q.membership_id=l.membership_id WHERE l.execution_id=?1",
                    [id.as_str()]).await?;
                let pinned = pins.next().await?.is_some();
                drop(pins);
                let mut demands = conn.query(
                    "SELECT demand, endorsed_by FROM run_queue WHERE execution_id=?1",
                    [id.as_str()]).await?;
                let stored = demands.next().await?;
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
                    return Ok((pinned, Some("ranking pending".to_string()), demand, endorsed_by));
                }
                // The value reason only: demand is a fact read from the row.
                let mut reasons = conn.query(
                    "SELECT p.reason FROM queue_placements p WHERE p.execution_id=?1
                     AND p.membership_id=(SELECT membership_id FROM run_queue WHERE execution_id=?1)
                     AND p.status='applied' AND p.scorer NOT IN (?2, ?3) ORDER BY p.sequence DESC LIMIT 1",
                    [id.as_str(), queue::FACT_SCORERS[0], queue::FACT_SCORERS[1]]).await?;
                let reason = reasons.next().await?.map(|row| row.text(0)).transpose()?.filter(|s| !s.is_empty());
                Ok((pinned, reason, demand, endorsed_by))
            })
        }).await.map_err(|e| e.to_string())?;
        row.pinned = pinned;
        row.placement_reason = reason;
        row.demand_threads = demand;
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
    Ok(QueueView {
        items,
        global_cap: state.global_cap,
    })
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
        .filter(|row| !row.item.runs && !row.item.parked && row.item.activity == Activity::Wanting)
        .count();
    let mut out = format!(
        "# Queue\n\nRunning {running} of {}; {queued} queued\n",
        view.global_cap
    );
    // Each group keeps the authority's order; only a row's state carries a
    // number, and only when the row takes room.
    let groups: [QueueGroup; 4] = [
        ("Running", |item| item.runs),
        ("Queued", |item| {
            !item.runs && !item.parked && item.activity == Activity::Wanting
        }),
        ("Waiting", |item| {
            !item.runs && !item.parked && item.activity != Activity::Wanting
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
            out.push_str(&format!(
                "- {} · {} · {} · {}\n",
                issue_label(row),
                row.thread_name.as_deref().unwrap_or("no thread"),
                row.state,
                execution_label(row)
            ));
            let mut facts = Vec::new();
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
            parked: rank.is_none(),
            activity,
            place: place.filter(|_| rank.is_some()),
        };
        QueueRow {
            state: item.state((activity == Activity::Dormant).then_some("review")),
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
        assert!(text.contains("Running 2 of 2; 1 queued"));
        // Each entry is named by the execution URI a queue action takes.
        let a = "cairn://p/prj/1/executions/1";
        let b = "cairn://p/prj/1/executions/2";
        let c = "cairn://p/prj/1/executions/3";
        let d = "cairn://p/prj/1/executions/4";
        let e = "cairn://p/prj/1/executions/5";
        assert!(text.contains(&format!(
            "- [prj/1 — Issue](cairn://p/prj/1) · alpha · waiting on review · {a}\n"
        )));
        assert!(text.contains(&format!(
            "- [prj/1 — Issue](cairn://p/prj/1) · alpha · queued 1 · {b}\n"
        )));
        assert!(text.contains(&format!("running 1/25 · {c}\n")));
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
}
