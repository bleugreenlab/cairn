use super::format_node_timestamp;

use crate::common::job_status_icon;

use cairn_core::internal::runs::durable_suspend::{stuck_resolutions, StuckPhase, StuckResolution};
use cairn_core_base::storage::{LocalDb, RowExt, TrackedConnection};
use cairn_db::job_head::{rests_after_work, CutTurns};
use std::collections::HashSet;

pub(super) fn stuck_status(stuck: &StuckResolution) -> String {
    let since = format_node_timestamp(stuck.since_ms / 1_000);
    match stuck.phase {
        StuckPhase::Delivering => format!("running, stuck delivering a result since {since}"),
        StuckPhase::Resuming => format!("running, stuck resuming since {since}"),
        StuckPhase::AwaitingContinuation => {
            format!("running, waiting for another continuation to start since {since}")
        }
    }
}

pub(super) async fn load_stuck_resolutions(
    db: &LocalDb,
    job_ids: &[String],
    live_resolvers: &HashSet<String>,
) -> Vec<StuckResolution> {
    stuck_resolutions(
        db,
        job_ids,
        chrono::Utc::now().timestamp_millis(),
        live_resolvers,
    )
    .await
    .unwrap_or_else(|error| {
        log::warn!("could not read stuck resolutions: {error}");
        Vec::new()
    })
}

fn append_optional_timestamp(output: &mut String, label: &str, timestamp: Option<i64>) {
    if let Some(timestamp) = timestamp {
        output.push_str(&format!(
            "{}: {}\n",
            label,
            format_node_timestamp(timestamp)
        ));
    }
}

pub(super) fn render_job_summary_header(
    name: &str,
    status: &str,
    started_at: Option<i64>,
    completed_at: Option<i64>,
    hold: Option<&cairn_core::messages::delivery::Hold>,
    never_launched: bool,
    stopped: Option<&StoppedWork>,
) -> String {
    let icon = job_status_icon(status);
    let mut output = match (status, hold, stopped) {
        _ if never_launched => format!("# {name} [? not launched]\n\n"),
        ("failed", _, _) => format!("# {name} [{icon} Failed]\n\n"),
        ("cancelled", _, _) => format!("# {name} [Cancelled]\n\n"),
        (_, Some(hold), _) => format!("# {name} [{icon} {}]\n\n", hold.qualifier()),
        (_, None, Some(stopped)) => format!("# {name} [{}]\n\n", stopped.label()),
        (_, None, None) => format!("# {name} [{icon}]\n\n"),
    };
    append_optional_timestamp(&mut output, "Started", started_at);
    let terminal_label = if status == "cancelled" {
        "Cancelled"
    } else {
        "Completed"
    };
    append_optional_timestamp(&mut output, terminal_label, completed_at);
    output.push('\n');
    if let Some(hold) = hold {
        output.push_str(&format!("Not taking a turn: {}.\n\n", hold.render()));
    } else if let Some(stopped) = stopped {
        output.push_str(&stopped.render(chrono::Utc::now().timestamp()));
    }
    output
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum StoppedWork {
    Stopped {
        turn_state: String,
        end_reason: Option<String>,
        since: i64,
    },
    Unknown {
        since: i64,
    },
}

impl StoppedWork {
    pub(super) fn read(
        status: &str,
        activity: Option<&cairn_core::internal::execution::jobs::liveness::Liveness>,
        head: Option<(String, Option<String>, i64)>,
    ) -> Option<Self> {
        use cairn_core::internal::execution::jobs::liveness::Liveness;
        if status != "running" {
            return None;
        }
        let alive = matches!(activity?, Liveness::Alive { .. } | Liveness::Busy);
        let (turn_state, end_reason, since) = head?;
        match (turn_state.as_str(), activity?) {
            _ if alive => None,
            ("pending" | "running", Liveness::Unknown { since }) => {
                Some(Self::Unknown { since: *since })
            }
            ("pending" | "running" | "failed" | "interrupted" | "cancelled", _) => {
                Some(Self::Stopped {
                    turn_state,
                    end_reason,
                    since,
                })
            }
            _ => None,
        }
    }

    fn label(&self) -> &'static str {
        match self {
            Self::Stopped { .. } => "■ Stopped",
            Self::Unknown { .. } => "? Unknown",
        }
    }

    fn render(&self, now: i64) -> String {
        let ago = |since: i64| {
            cairn_core::internal::clock::format_elapsed(now.saturating_sub(since).max(0))
        };
        const OWNER: &str = "Nothing will resume it on its own: \
                             send it a message to resume it, or close it.";
        match self {
            Self::Stopped {
                turn_state,
                end_reason,
                since,
            } => {
                let how = match (turn_state.as_str(), end_reason) {
                    ("pending" | "running", _) => format!(
                        "its turn reads `{turn_state}`, but this host holds no process or launch \
                         for it and no run of it reads live (last moved {} ago)",
                        ago(*since)
                    ),
                    (_, Some(reason)) => format!(
                        "its last turn ended `{turn_state}` (`{reason}`) {} ago",
                        ago(*since)
                    ),
                    (_, None) => format!("its last turn ended `{turn_state}` {} ago", ago(*since)),
                };
                format!("Stopped: {how}. {OWNER}\n\n")
            }
            Self::Unknown { since } => format!(
                "Unknown: its turn reads running and its run still reads live (last updated {} \
                 ago), but this host holds no process for it, so whether its provider is alive \
                 is unknown and Cairn will not launch a second one beside it. {OWNER}\n\n",
                ago(*since)
            ),
        }
    }
}

async fn load_work_standing(
    conn: &TrackedConnection,
    job_id: &str,
    observer: &cairn_core::internal::execution::jobs::liveness::WorkObserver,
) -> WorkStanding {
    let activity = observer.job_conn(conn, job_id).await.ok();
    (activity, load_head_turn(conn, job_id).await)
}

async fn load_head_turn(
    conn: &TrackedConnection,
    job_id: &str,
) -> Option<(String, Option<String>, i64)> {
    let mut rows = conn
        .query(
            "SELECT t.state, t.end_reason, COALESCE(t.ended_at, t.updated_at)
               FROM jobs j JOIN turns t ON t.id = j.current_turn_id WHERE j.id = ?1",
            (job_id,),
        )
        .await
        .ok()?;
    let row = rows.next().await.ok().flatten()?;
    Some((row.text(0).ok()?, row.opt_text(1).ok()?, row.i64(2).ok()?))
}

pub(super) async fn load_standing_for_status(
    conn: &TrackedConnection,
    job_id: &str,
    status: &str,
    observer: &cairn_core::internal::execution::jobs::liveness::WorkObserver,
) -> WorkStanding {
    match status {
        "running" => load_work_standing(conn, job_id, observer).await,
        status if rests_after_work(status) => (None, load_work_head(conn, job_id).await),
        _ => (None, None),
    }
}

async fn load_work_head(
    conn: &TrackedConnection,
    job_id: &str,
) -> Option<(String, Option<String>, i64)> {
    let head = cairn_db::job_head::work_head_turn_conn(conn, job_id)
        .await
        .ok()
        .flatten()?;
    Some((head.state, head.end_reason, head.ended.unwrap_or_default()))
}

pub(super) async fn cut_turns_for_status(
    conn: &TrackedConnection,
    job_id: &str,
    status: &str,
) -> Option<CutTurns> {
    if !rests_after_work(status) {
        return None;
    }
    cairn_db::job_head::cut_turns_at_head_conn(conn, job_id)
        .await
        .ok()
        .flatten()
}

pub(super) fn cut_turn_line(cuts: &CutTurns, now: i64) -> String {
    use cairn_core::messages::cut_turn::{retry_explanation, what_happened, NOTHING_CONTINUED};
    if let Some(explanation) = retry_explanation(cuts) {
        return format!("Its last turn did not end by itself. {explanation}\n\n");
    }
    format!(
        "Its last turn did not end by itself: {}, {} ago, {NOTHING_CONTINUED}, so its output may \
         predate what the agent was doing.\n\n",
        what_happened(cuts),
        cairn_core::internal::clock::format_elapsed(
            now.saturating_sub(cuts.head().ended_at).max(0)
        )
    )
}

pub(crate) async fn ended_on_cut_turn_conn(
    conn: &TrackedConnection,
    job_id: &str,
    status: &str,
) -> bool {
    cut_turns_for_status(conn, job_id, status).await.is_some()
}

fn missing_output_line(
    missing: &cairn_core::internal::execution::missing_output::BlockedOnOutput,
    now: i64,
) -> String {
    let what = missing.what();
    let ago = cairn_core::internal::clock::format_elapsed(now.saturating_sub(missing.since).max(0));
    if missing.unhanded_since.is_some() {
        format!(
            "Idle without handoff: its turn ended without `{what}` {ago} ago, after Cairn had asked \
             it once to write it. Nothing has been handed off, and nothing resumes it until \
             someone messages it.\n\n"
        )
    } else if missing.steered {
        format!(
            "Blocked: its turn ended without `{what}` {ago} ago. Cairn has asked it once to write \
             it.\n\n"
        )
    } else {
        format!(
            "Blocked: its turn ended without `{what}` {ago} ago. Nothing resumes it until someone \
             messages it.\n\n"
        )
    }
}

pub(super) async fn push_missing_output(output: &mut String, db: &LocalDb, job_id: &str) {
    use cairn_core::internal::execution::approvals::ApprovalScope;
    let scope = ApprovalScope::Jobs(vec![job_id.to_string()]);
    match cairn_core::internal::execution::missing_output::blocked_on_output(db, scope).await {
        Ok(blocked) => {
            if let Some(missing) = blocked.first() {
                output.push_str(&missing_output_line(
                    missing,
                    chrono::Utc::now().timestamp(),
                ));
            }
        }
        Err(error) => log::warn!("could not read the missing output of job {job_id}: {error}"),
    }
}

pub(super) async fn push_placement_default(output: &mut String, db: &LocalDb, job_id: &str) {
    use cairn_core::internal::fleet::placement_default::{load, DefaultOwner};
    let Ok(owner) = DefaultOwner::for_job(db, job_id).await else {
        return;
    };
    if let Ok(Some(default)) = load(db, &owner).await {
        output.push_str(&default.line());
        output.push_str("\n\n");
    }
}

fn count_phrase(n: i64, noun: &str) -> String {
    format!("{} {}{}", n, noun, if n == 1 { "" } else { "s" })
}

pub(super) fn activity_preview(text: &str) -> String {
    let line = text
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or("");
    const MAX_CHARS: usize = 160;
    if line.chars().count() > MAX_CHARS {
        let head: String = line.chars().take(MAX_CHARS).collect();
        format!("{}\u{2026}", head.trim_end())
    } else {
        line.to_string()
    }
}

async fn latest_assistant_preview(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> Option<String> {
    let current =
        cairn_db::storage::message_replacements::run_after_installed_replacements_sql("r", "?1");
    let mut rows = conn
        .query(
            &format!(
                "
            SELECT e.data
            FROM events e
            JOIN runs r ON e.run_id = r.id
            WHERE r.job_id = ?1
              AND e.event_type = 'assistant'
              AND (e.storage_mode IS NULL OR e.storage_mode = 'full')
              AND {current}
            ORDER BY e.created_at DESC, e.rowid DESC
            LIMIT 30
            "
            ),
            (job_id,),
        )
        .await
        .ok()?;
    while let Ok(Some(row)) = rows.next().await {
        let Ok(data) = row.text(0) else { continue };
        let Ok(value) = serde_json::from_str::<serde_json::Value>(&data) else {
            continue;
        };
        if let Some(content) = value.get("content").and_then(|c| c.as_str()) {
            let preview = activity_preview(content);
            if !preview.is_empty() {
                return Some(preview);
            }
        }
    }
    None
}

pub(super) struct NodeActivity {
    pub(super) runs: i64,
    pub(super) turns: i64,
    pub(super) events: i64,
    pub(super) last_activity: Option<i64>,
    pub(super) latest: Option<String>,
}

const ARCHIVED_ACTIVITY_SQL: &str = "
    SELECT COUNT(CASE WHEN m.event_rows > 0 THEN 1 END), SUM(m.event_rows),
           MAX(m.last_event_at),
           SUM(CASE WHEN m.event_rows > 0
                    THEN (SELECT COUNT(*) FROM turns t WHERE t.run_id = r.id) ELSE 0 END)
    FROM runs r
    JOIN history_tier_runs m ON m.run_id = r.id
    JOIN history_tier h ON h.scope_id = m.scope_id
    WHERE r.job_id = ?1 AND h.evicted_at IS NOT NULL
    ";

pub(super) async fn load_node_activity(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    archived: &str,
) -> Option<NodeActivity> {
    let mut rows = conn
        .query(
            &format!(
                "
            SELECT COUNT(DISTINCT e.run_id), COUNT(DISTINCT e.turn_id),
                   COUNT(*), MAX(e.created_at)
            FROM events e
            JOIN runs r ON e.run_id = r.id
            WHERE r.job_id = ?1 AND NOT {archived}
            "
            ),
            (job_id,),
        )
        .await
        .ok()?;
    let row = rows.next().await.ok().flatten()?;
    let mut runs = row.opt_i64(0).ok().flatten().unwrap_or(0);
    let mut turns = row.opt_i64(1).ok().flatten().unwrap_or(0);
    let mut events = row.opt_i64(2).ok().flatten().unwrap_or(0);
    let mut last_activity = row.opt_i64(3).ok().flatten();
    drop(rows);
    if archived != "0" {
        let mut rows = conn.query(ARCHIVED_ACTIVITY_SQL, (job_id,)).await.ok()?;
        let row = rows.next().await.ok().flatten()?;
        runs += row.opt_i64(0).ok().flatten().unwrap_or(0);
        events += row.opt_i64(1).ok().flatten().unwrap_or(0);
        last_activity = last_activity.max(row.opt_i64(2).ok().flatten());
        turns += row.opt_i64(3).ok().flatten().unwrap_or(0);
    }
    if events == 0 {
        return None;
    }
    Some(NodeActivity {
        runs,
        turns,
        events,
        last_activity,
        latest: latest_assistant_preview(conn, job_id).await,
    })
}

pub(super) fn render_node_activity(activity: &NodeActivity) -> String {
    let mut summary = format!(
        "{} \u{b7} {} \u{b7} {}",
        count_phrase(activity.turns, "turn"),
        count_phrase(activity.runs, "run"),
        count_phrase(activity.events, "event"),
    );
    if let Some(ts) = activity.last_activity {
        summary.push_str(&format!(
            " \u{b7} last active {}",
            format_node_timestamp(ts)
        ));
    }

    let mut output = format!("## Activity\n\n{}\n", summary);
    if let Some(preview) = &activity.latest {
        output.push_str(&format!("\nLatest: {}\n", preview));
    }
    output
}

pub(super) type WorkStanding = (
    Option<cairn_core::internal::execution::jobs::liveness::Liveness>,
    Option<(String, Option<String>, i64)>,
);
