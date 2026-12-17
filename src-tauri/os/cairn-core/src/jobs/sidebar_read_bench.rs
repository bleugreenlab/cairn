//! What the four stored sidebar reads cost at production row counts, printed
//! rather than asserted.
//!
//! cairn/7687 replaced the notification center, thread status, issue list and
//! issue status projections with stored reads. This prices each through the
//! entry point the frontend calls, against one fixture shaped like the live
//! `cairn` project as sampled in 2026-11: 7,600 issues of which 40 are live,
//! 20,700 jobs, about 196k turns, 7,700 merge requests, 47k artifacts, 28
//! threads, and about 6,000 notification entries of which 77 are open and
//! roughly 1,450 resolved inside the center's window. A second project holds
//! the rest of the workspace, so every read has another project's rows to
//! skip. No events are seeded: the unread count is a stored counter.
//!
//! Width is part of the shape. An execution's snapshot averages 177 KB and an
//! artifact's data 41 KB, and the reads fetch columns stored after them, so the
//! rows a read can reach (the newest issues', where the live issues and the
//! notification window are) carry production widths. Older rows, which no read
//! reaches, stay narrow to keep the seed small.
//!
//! Ignored by default: a wall-clock figure is a measurement, and as an
//! assertion it would be a flake. Run it by name:
//!
//! ```text
//! cargo test --manifest-path src-tauri/Cargo.toml -p cairn-core --features test-utils --lib \
//!   sidebar_reads_at_production_row_counts -- --ignored --nocapture
//! ```

use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cairn_db::turso::params;

use crate::execution::gates::census::test_support::CHECK_GATE;
use crate::notifications::{list_operator_notifications, NotificationView};
use crate::orchestrator::Orchestrator;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{DbError, LocalDb, RowExt, SearchIndex, TrackedConnection};

/// Timed runs per read, after one untimed warm-up.
const RUNS: usize = 40;
const DAY: i64 = 86_400;
/// The newest issues of a project: where its live issues and every entry in
/// the notification window are, and so the only rows given production width.
const RECENT_ISSUES: usize = 600;
const SNAPSHOT_BYTES: usize = 177_000;
const ARTIFACT_BYTES: usize = 41_000;
const DESCRIPTION_BYTES: usize = 3_300;
const PR_BODY_BYTES: usize = 4_800;
const QUESTION_BYTES: usize = 1_200;
const TOOL_INPUT_BYTES: usize = 1_600;
const TENET_BYTES: usize = 520;
const PR_DETAIL: &str = r#"{"output_name":"plan","title":"Ship it","merge_method":"squash"}"#;
const FAILURE_DETAIL: &str = r#"{"ending":"failed"}"#;

/// One project's row counts.
struct Shape {
    id: &'static str,
    key: &'static str,
    issues: usize,
    /// Active or waiting, the newest issues.
    live: usize,
    /// Backlog, just below the live ones.
    backlog: usize,
    threads: usize,
    thread_tasks: usize,
    jobs: usize,
    merge_requests: usize,
    /// Backlog issues whose execution waits on a gate.
    gated: usize,
    /// Notification entries, as a percentage of the measured project's.
    notification_percent: usize,
}

const CAIRN: Shape = Shape {
    id: "p",
    key: "cairn",
    issues: 7_600,
    live: 40,
    backlog: 300,
    threads: 28,
    thread_tasks: 1_500,
    jobs: 20_700,
    merge_requests: 5_000,
    gated: 50,
    notification_percent: 100,
};

const REST: Shape = Shape {
    id: "q",
    key: "rest",
    issues: 3_700,
    live: 20,
    backlog: 150,
    threads: 6,
    thread_tasks: 300,
    jobs: 9_300,
    merge_requests: 2_700,
    gated: 20,
    notification_percent: 50,
};

impl Shape {
    fn issue(&self, n: usize) -> String {
        format!("{}i{n}", self.id)
    }

    fn execution(&self, n: usize, canonical: bool) -> String {
        format!("{}x{n}{}", self.id, if canonical { "" } else { "h" })
    }

    fn is_live(&self, n: usize) -> bool {
        n > self.issues - self.live
    }

    /// 0 for the newest live issue.
    fn live_index(&self, n: usize) -> usize {
        self.issues - n
    }

    fn is_recent(&self, n: usize) -> bool {
        n > self.issues - RECENT_ISSUES
    }

    fn is_gated(&self, n: usize) -> bool {
        !self.is_live(n) && n > self.issues - self.live - self.gated
    }

    /// A live issue whose canonical execution has an artifact awaiting review.
    fn is_awaiting(&self, n: usize) -> bool {
        self.is_live(n) && self.live_index(n) < 10
    }

    /// One issue in thirteen was re-run, leaving a superseded execution.
    fn has_history(n: usize) -> bool {
        n.is_multiple_of(13)
    }

    fn status(&self, n: usize) -> &'static str {
        if self.is_live(n) {
            if n.is_multiple_of(3) {
                "waiting"
            } else {
                "active"
            }
        } else if n > self.issues - self.live - self.backlog {
            "backlog"
        } else if n.is_multiple_of(4) {
            "closed"
        } else {
            "merged"
        }
    }

    fn created(&self, n: usize, now: i64) -> i64 {
        now - (self.issues - n) as i64 * 1_500
    }

    fn issue_jobs(&self) -> usize {
        self.jobs - self.threads - self.thread_tasks
    }

    /// Issue job `k`'s issue, dealt newest first, so every issue has a job and
    /// the first job of issue `n` is `issues - n`.
    fn issue_of_job(&self, k: usize) -> usize {
        self.issues - k % self.issues
    }

    fn first_job(&self, n: usize) -> String {
        format!("{}j{}", self.id, self.issues - n)
    }

    /// The newest `merge_requests` issues have one each; `m` counts from the
    /// newest.
    fn merge_request(&self, n: usize) -> Option<String> {
        let m = self.issues - n;
        (m < self.merge_requests).then(|| format!("{}m{m}", self.id))
    }
}

/// What a seeded job is doing, as its stored facts say.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Doing {
    Done,
    /// A thread's session, idle between turns.
    Idle,
    Running,
    /// Idle, its turn-end checks in flight.
    Checks,
}

/// A job a notification can be filed against.
#[derive(Clone)]
struct Host {
    job: String,
    issue: Option<usize>,
    turn: String,
    run: String,
}

#[derive(Default)]
struct Hosts {
    /// Live jobs: running issue jobs and every thread session.
    live: Vec<Host>,
    /// Ended jobs on the newest issues.
    recent: Vec<Host>,
    /// Ended jobs on older issues.
    old: Vec<Host>,
    /// Live jobs with an unconfirmed artifact, and that artifact.
    awaiting: Vec<(Host, String)>,
}

#[derive(Clone, Copy)]
enum Window {
    Open,
    /// Resolved inside the center's seven days.
    Recent,
    /// Resolved before them, and not yet evicted.
    Old,
}

impl Window {
    /// The entry's time and its resolution.
    fn times(self, i: usize, now: i64) -> (i64, Option<i64>) {
        let i = i as i64;
        match self {
            Window::Open => (now - 60 * i - 60, None),
            Window::Recent => {
                let resolved = now - (i % 6) * DAY - i * 7 - 60;
                (resolved - 600, Some(resolved))
            }
            Window::Old => {
                let resolved = now - 8 * DAY - i * 900;
                (resolved - 600, Some(resolved))
            }
        }
    }
}

fn text(value: Option<&str>) -> String {
    value.map_or_else(|| "NULL".to_string(), |value| format!("'{value}'"))
}

fn int(value: Option<i64>) -> String {
    value.map_or_else(|| "NULL".to_string(), |value| value.to_string())
}

async fn exec(conn: &TrackedConnection, sql: impl AsRef<str>) -> Result<(), DbError> {
    conn.execute(sql, ()).await?;
    Ok(())
}

/// `head` (an `INSERT INTO t (cols)`) once per 500 literal value tuples.
async fn bulk(
    conn: &TrackedConnection,
    head: &str,
    rows: impl IntoIterator<Item = String>,
) -> Result<(), DbError> {
    let rows: Vec<String> = rows.into_iter().collect();
    for chunk in rows.chunks(500) {
        exec(conn, format!("{head} VALUES {}", chunk.join(","))).await?;
    }
    Ok(())
}

/// The workspace's labels and its operator requests, three of them open and
/// contributed by the measured project's threads.
async fn seed_workspace(conn: &TrackedConnection, now: i64) -> Result<(), DbError> {
    bulk(
        conn,
        "INSERT INTO labels (id, workspace_id, name, color, created_at, updated_at)",
        (0..100).map(|l| format!("('l{l}', 'default', 'label-{l}', '#888888', 1, 1)")),
    )
    .await?;
    for r in 0..43usize {
        let open = r < 3;
        let state = if open { "open" } else { "done" };
        let wake = cairn_uri::build_thread_uri(
            CAIRN.key,
            &cairn_uri::ThreadHome::top(format!("thread-{}", r % 3)),
        );
        exec(
            conn,
            format!(
                "INSERT INTO request_cohorts (id, workspace_id, kind, state, created_at, updated_at)
                 VALUES ('c{r}', 'default', 'rebuild', '{state}', {now}, {now})"
            ),
        )
        .await?;
        exec(
            conn,
            format!(
                "INSERT INTO requests (id, workspace_id, kind, target_identity, cohort_id, state, created_at, updated_at)
                 VALUES ('r{r}', 'default', 'rebuild', 'cairn', 'c{r}', '{state}', {now}, {now})"
            ),
        )
        .await?;
        exec(
            conn,
            format!(
                "INSERT INTO request_requesters (id, request_id, origin_uri, run_id, principal_json,
                     wake_destination, owner_uri, rationale, requirements_json, normalized_target_json,
                     filing_key, active, created_at)
                 VALUES ('rr{r}', 'r{r}', '{wake}', 'run', '{{}}', '{wake}', '{wake}', 'rebuild', '{{}}',
                         '{{}}', 'k{r}', {}, {now})",
                u8::from(open)
            ),
        )
        .await?;
    }
    Ok(())
}

/// One project: its threads, issues, executions, jobs with their sessions,
/// runs, turns and artifacts, and merge requests. Returns the jobs a
/// notification can be filed against.
async fn seed_project(conn: &TrackedConnection, s: &Shape, now: i64) -> Result<Hosts, DbError> {
    let p = s.id;
    exec(
        conn,
        format!(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('{p}', 'default', '{k}', '{k}', '/tmp/{k}', 1, 1)",
            k = s.key
        ),
    )
    .await?;

    bulk(
        conn,
        "INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)",
        (0..s.threads)
            .map(|t| format!("('{p}th{t}', '{p}', 'thread-{t}', 'active', 'none', 1, 1)")),
    )
    .await?;
    bulk(
        conn,
        "INSERT INTO thread_read_positions
             (thread_id, acknowledged_event_rowid, updated_at, unread_count, latest_event_rowid)",
        (0..s.threads).map(|t| {
            let acknowledged = 10_000 * t as i64;
            let unread = [0, 0, 0, 2, 17, 150][t % 6];
            format!(
                "('{p}th{t}', {acknowledged}, 1, {unread}, {})",
                acknowledged + unread
            )
        }),
    )
    .await?;

    let title = "t".repeat(120);
    bulk(
        conn,
        "INSERT INTO issues (id, project_id, number, title, status, priority, created_at, updated_at,
                             merged_at, closed_at)",
        (1..=s.issues).map(|n| {
            let created = s.created(n, now);
            let status = s.status(n);
            let resolved = created + 3_600;
            let merged = (status == "merged").then_some(resolved);
            let closed = (status == "closed").then_some(resolved);
            format!(
                "('{}', '{p}', {n}, 'Issue {n} {title}', '{status}', 0, {created}, {}, {}, {})",
                s.issue(n),
                merged.or(closed).unwrap_or(created),
                int(merged),
                int(closed)
            )
        }),
    )
    .await?;
    conn.execute(
        "UPDATE issues SET description = ?1 WHERE project_id = ?2",
        params!["d".repeat(DESCRIPTION_BYTES), p],
    )
    .await?;
    bulk(
        conn,
        "INSERT INTO issue_labels (issue_id, label_id, created_at)",
        (1..=s.issues)
            .filter(|n| n % 11 == 0)
            .map(|n| format!("('{}', 'l{}', 1)", s.issue(n), n % 100)),
    )
    .await?;

    bulk(
        conn,
        "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, snapshot, seq,
                                 lifecycle, released_at, gate_standing, current_pr_id, awaiting_artifacts)",
        (1..=s.issues).flat_map(|n| {
            let created = s.created(n, now);
            let gated = s.is_gated(n);
            let canonical = format!(
                "('{}', 'build', '{}', '{p}', '{}', {created}, '{{}}', {}, 'canonical', {}, {}, {}, {})",
                s.execution(n, true),
                s.issue(n),
                if s.is_live(n) { "running" } else { "completed" },
                if Shape::has_history(n) { 2 } else { 1 },
                int((!gated).then_some(created)),
                text(gated.then_some("held")),
                text(s.merge_request(n).as_deref()),
                u8::from(s.is_awaiting(n)),
            );
            let superseded = Shape::has_history(n).then(|| {
                format!(
                    "('{}', 'build', '{}', '{p}', 'completed', {created}, '{{}}', 1, 'superseded',
                      {created}, NULL, NULL, 0)",
                    s.execution(n, false),
                    s.issue(n)
                )
            });
            std::iter::once(canonical).chain(superseded)
        }),
    )
    .await?;
    conn.execute(
        "UPDATE executions SET snapshot = ?1 WHERE project_id = ?2 AND started_at > ?3",
        params![
            format!("{{\"pad\":\"{}\"}}", "s".repeat(SNAPSHOT_BYTES)),
            p,
            s.created(s.issues - RECENT_ISSUES, now)
        ],
    )
    .await?;
    bulk(
        conn,
        "INSERT INTO execution_gates (id, execution_id, seq, predicate_json, created_at)",
        (1..=s.issues).filter(|&n| s.is_gated(n)).map(|n| {
            format!(
                "('{p}g{n}', '{}', 0, '{CHECK_GATE}', {})",
                s.execution(n, true),
                s.created(n, now)
            )
        }),
    )
    .await?;

    let mut hosts = Hosts::default();
    let mut jobs = Vec::new();
    let mut sessions = Vec::new();
    let mut runs = Vec::new();
    let mut turns = Vec::new();
    let mut artifacts = Vec::new();
    #[allow(clippy::too_many_arguments)]
    let mut job =
        |id: &str,
         execution: Option<&str>,
         parent: Option<&str>,
         issue: Option<usize>,
         thread: Option<usize>,
         segment: &str,
         doing: Doing,
         created: i64,
         turn_count: usize,
         artifact: (&str, usize, bool)|
         -> Host {
            let issue_id = issue.map(|n| s.issue(n));
            let thread_id = thread.map(|t| format!("{p}th{t}"));
            let last = turn_count - 1;
            // The current turn is named apart so one statement can point every
            // job at it once its turns exist (a job's turn, run and job rows
            // reference each other).
            let current_turn = format!("{id}tc");
            let status = match doing {
                Doing::Done => "complete",
                Doing::Running => "running",
                Doing::Idle | Doing::Checks => "idle",
            };
            let running = doing == Doing::Running;
            jobs.push(format!(
            "('{id}', {}, {}, '{id}s', NULL, '{status}', 'builder', {}, '{p}', '{}', '{segment}',
              {}, {created}, {created}, '{}', {}, {})",
            text(execution),
            text(parent),
            text(issue_id.as_deref()),
            if thread.is_some() { "thread" } else { "builder" },
            text(thread_id.as_deref()),
            if running { "running" } else { "idle" },
            int(running.then_some(now - 30)),
            text((doing == Doing::Checks).then_some("claimed")),
        ));
            let live = doing != Doing::Done;
            sessions.push(format!(
                "('{id}s', '{id}', 'claude', '{}', 1, {created}, {created})",
                if live { "open" } else { "closed" }
            ));
            runs.push(format!(
                "('{id}r', '{id}', '{p}', {}, '{id}s', '{}', {created}, {created})",
                text(issue_id.as_deref()),
                if live { "live" } else { "exited" }
            ));
            for t in 0..turn_count {
                let at = created + t as i64 * 60;
                let (state, ended) = if t == last && running {
                    ("running", None)
                } else {
                    ("complete", Some(at + 30))
                };
                let turn = if t == last {
                    current_turn.clone()
                } else {
                    format!("{id}t{t}")
                };
                turns.push(format!(
                "('{turn}', '{id}s', '{id}r', '{id}', {t}, '{state}', 'initial', {at}, {at}, {})",
                int(ended)
            ));
            }
            let (kind, versions, unconfirmed) = artifact;
            for v in 1..=versions {
                let confirmed = !(unconfirmed && v == versions);
                artifacts.push(format!(
                "('{id}a{v}', '{id}', '{kind}', '{{}}', {v}, '{kind}', {created}, {created}, {})",
                u8::from(confirmed)
            ));
            }
            Host {
                job: id.to_string(),
                issue,
                turn: current_turn,
                run: format!("{id}r"),
            }
        };

    for t in 0..s.threads {
        let doing = if t % 3 == 0 {
            Doing::Running
        } else {
            Doing::Idle
        };
        let host = job(
            &format!("{p}th{t}s"),
            None,
            None,
            None,
            Some(t),
            "thread",
            doing,
            now - 90 * DAY,
            7,
            ("return", 0, false),
        );
        hosts.live.push(host);
    }
    for k in 0..s.thread_tasks {
        let t = k % s.threads;
        job(
            &format!("{p}tk{k}"),
            None,
            Some(&format!("{p}th{t}s")),
            None,
            Some(t),
            &format!("task-{k}"),
            if k < 5 { Doing::Running } else { Doing::Done },
            now - (k as i64) * 3_000,
            6,
            ("return", 1, false),
        );
    }
    for k in 0..s.issue_jobs() {
        let n = s.issue_of_job(k);
        let round = k / s.issues;
        let canonical = !(Shape::has_history(n) && round % 2 == 1);
        let first = round == 0;
        let doing = if first && s.is_live(n) {
            if s.live_index(n) % 4 == 3 {
                Doing::Checks
            } else {
                Doing::Running
            }
        } else {
            Doing::Done
        };
        let unconfirmed = first && s.is_awaiting(n);
        let host = job(
            &format!("{p}j{k}"),
            Some(&s.execution(n, canonical)),
            None,
            Some(n),
            None,
            &format!("n{k}"),
            doing,
            s.created(n, now) + round as i64 * 60,
            6 + k % 2,
            ("plan", if k % 5 < 3 { 2 } else { 1 }, unconfirmed),
        );
        if unconfirmed {
            let versions = if k % 5 < 3 { 2 } else { 1 };
            hosts
                .awaiting
                .push((host.clone(), format!("{p}j{k}a{versions}")));
        }
        match doing {
            Doing::Running => hosts.live.push(host),
            Doing::Done if s.is_recent(n) => hosts.recent.push(host),
            Doing::Done => hosts.old.push(host),
            Doing::Idle | Doing::Checks => {}
        }
    }
    bulk(
        conn,
        "INSERT INTO jobs (id, execution_id, parent_job_id, current_session_id, current_turn_id, status,
                           agent_config_id, issue_id, project_id, node_name, uri_segment, thread_id,
                           created_at, updated_at, head_turn, activity_at, turn_end_attempt_state)",
        jobs,
    )
    .await?;
    bulk(
        conn,
        "INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)",
        sessions,
    )
    .await?;
    bulk(
        conn,
        "INSERT INTO runs (id, job_id, project_id, issue_id, session_id, status, created_at, updated_at)",
        runs,
    )
    .await?;
    bulk(
        conn,
        "INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason, created_at,
                            updated_at, ended_at)",
        turns,
    )
    .await?;
    conn.execute(
        "UPDATE jobs SET current_turn_id = id || 'tc' WHERE project_id = ?1",
        params![p],
    )
    .await?;
    bulk(
        conn,
        "INSERT INTO artifacts (id, job_id, artifact_type, data, version, output_name, created_at,
                                updated_at, confirmed)",
        artifacts,
    )
    .await?;

    bulk(
        conn,
        "INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch, target_branch,
                                     status, opened_at, merged_at, closed_at, updated_at, github_pr_number,
                                     github_pr_url, github_state, checks_status)",
        (1..=s.issues).filter_map(|n| {
            let id = s.merge_request(n)?;
            let m = s.issues - n;
            let opened = s.created(n, now) + 1_800;
            let resolved = opened + 1_800;
            let (status, state, merged, closed) = match s.status(n) {
                "merged" => ("merged", "MERGED", Some(resolved), None),
                "closed" => ("closed", "CLOSED", None, Some(resolved)),
                _ => ("open", "OPEN", None, None),
            };
            Some(format!(
                "('{id}', '{}', '{p}', '{}', 'PR {m}', 'agent/{m}', 'main', '{status}', {opened}, {}, {},
                  {}, {m}, 'https://github.com/o/{}/pull/{m}', '{state}', 'passed')",
                s.first_job(n),
                s.issue(n),
                int(merged),
                int(closed),
                merged.or(closed).unwrap_or(opened),
                s.key
            ))
        }),
    )
    .await?;
    conn.execute(
        "UPDATE merge_requests SET body = ?1 WHERE project_id = ?2",
        params!["b".repeat(PR_BODY_BYTES), p],
    )
    .await?;
    Ok(hosts)
}

/// The project's notification entries, each over a real cause row, then the
/// job counters the open questions and permissions imply, production width
/// for the artifacts under review, and a few dismissals.
async fn seed_notifications(
    conn: &TrackedConnection,
    s: &Shape,
    hosts: &Hosts,
    now: i64,
) -> Result<(), DbError> {
    let p = s.id;
    let scaled = |count: usize| count * s.notification_percent / 100;
    let mut entries = Vec::new();
    #[allow(clippy::too_many_arguments)]
    let mut entry = |kind: &str,
                     source: &str,
                     host: Option<&Host>,
                     turn: Option<&str>,
                     issue: Option<usize>,
                     (at, resolved): (i64, Option<i64>),
                     issue_resolved: Option<i64>,
                     job_live: bool,
                     detail: &str| {
        let open = resolved.is_none();
        let issue_id = issue.map(|n| s.issue(n));
        entries.push(format!(
            "('{kind}', '{source}', '{p}', {}, {}, {}, {at}, {}, {}, {}, {}, 0, 0, {}, '{detail}')",
            text(host.map(|host| host.job.as_str())),
            text(turn),
            text(issue_id.as_deref()),
            u8::from(open),
            int(resolved),
            u8::from(job_live),
            u8::from(open && kind == "question"),
            int(issue_resolved),
        ));
    };

    let mut prompts = Vec::new();
    let question = format!(
        r#"[{{"question":"Which way? {}","options":[]}}]"#,
        "q".repeat(QUESTION_BYTES)
    );
    let mut i = 0;
    for (window, count, pool) in [
        (Window::Open, scaled(20), &hosts.live),
        (Window::Recent, scaled(350), &hosts.recent),
        (Window::Old, scaled(1_150), &hosts.old),
    ] {
        for j in 0..count {
            let host = &pool[j % pool.len()];
            let id = format!("{p}q{i}");
            let times = window.times(i, now);
            prompts.push(format!(
                "('{id}', '{}', '{question}', {}, {}, {}, '{}', '{}', 'ask-{i}')",
                host.run,
                text(times.1.map(|_| "yes")),
                times.0,
                int(times.1),
                host.turn,
                host.job
            ));
            let open = times.1.is_none();
            entry(
                "question",
                &id,
                Some(host),
                Some(&host.turn),
                host.issue,
                times,
                None,
                open,
                "{}",
            );
            i += 1;
        }
    }
    bulk(
        conn,
        "INSERT INTO prompts (id, run_id, questions, response, created_at, answered_at, turn_id, job_id,
                              uri_segment)",
        prompts,
    )
    .await?;

    let mut permissions = Vec::new();
    let tool_input = format!(r#"{{"command":"{}"}}"#, "c".repeat(TOOL_INPUT_BYTES));
    for (window, count, pool) in [
        (Window::Open, scaled(5), &hosts.live),
        (Window::Recent, scaled(200), &hosts.recent),
        (Window::Old, scaled(600), &hosts.old),
    ] {
        for j in 0..count {
            let host = &pool[(j * 7) % pool.len()];
            let id = format!("{p}pr{i}");
            let times = window.times(i, now);
            permissions.push(format!(
                "('{id}', '{}', 'tu{i}', 'Bash', '{tool_input}', '{}', {}, {}, '{}', '{}', 'perm-{i}')",
                host.run,
                if times.1.is_some() { "allowed" } else { "pending" },
                times.0,
                int(times.1),
                host.turn,
                host.job
            ));
            entry(
                "permission",
                &id,
                Some(host),
                Some(&host.turn),
                host.issue,
                times,
                None,
                true,
                "{}",
            );
            i += 1;
        }
    }
    bulk(
        conn,
        "INSERT INTO permission_requests (id, run_id, tool_use_id, tool_name, tool_input, status, created_at,
                                          responded_at, turn_id, job_id, uri_segment)",
        permissions,
    )
    .await?;

    let mut tenets = Vec::new();
    let statement = "s".repeat(TENET_BYTES);
    let mut number = 1;
    for (window, count) in [
        (Window::Open, scaled(2).max(1)),
        (Window::Recent, scaled(300)),
        (Window::Old, scaled(1_100)),
    ] {
        for _ in 0..count {
            let id = format!("{p}tn{number}");
            let times = window.times(i, now);
            let answered = times.1.is_some();
            tenets.push(format!(
                "('{id}', '{p}', {number}, '{p}th{}', '{statement}', '{}', {}, {}, 'standing', '{{}}', {}, {})",
                number % s.threads,
                if answered { "approved" } else { "proposed" },
                text(answered.then_some("yes")),
                int(times.1),
                times.0,
                times.1.unwrap_or(times.0)
            ));
            entry("tenet", &id, None, None, None, times, None, true, "{}");
            number += 1;
            i += 1;
        }
    }
    bulk(
        conn,
        "INSERT INTO tenets (id, project_id, number, proposing_thread_id, statement, status, verdict,
                             answered_at, origin, proposer_principal_json, created_at, updated_at)",
        tenets,
    )
    .await?;

    // Pull requests by `m`, newest issue first: the open ones are on live and
    // backlog issues, the window's on recent merged ones, the rest older.
    let unresolved = s.live + s.backlog;
    let pr = |m: usize| {
        let n = s.issues - m;
        let host = Host {
            job: s.first_job(n),
            issue: Some(n),
            turn: String::new(),
            run: String::new(),
        };
        (format!("{p}m{m}"), host)
    };
    for (window, range) in [
        (Window::Open, 0..scaled(30)),
        (Window::Recent, unresolved..unresolved + scaled(250)),
        (Window::Old, RECENT_ISSUES..RECENT_ISSUES + scaled(750)),
    ] {
        for m in range {
            let (id, host) = pr(m);
            entry(
                "pr_ready",
                &id,
                Some(&host),
                None,
                host.issue,
                window.times(i, now),
                None,
                true,
                PR_DETAIL,
            );
            i += 1;
        }
    }
    // Pull requests left open on an issue that resolved: shown resolved at
    // the issue's time, two thirds of them inside the window.
    let left_open = RECENT_ISSUES + scaled(750);
    for (j, m) in (left_open..left_open + scaled(150)).enumerate() {
        let (id, host) = pr(m);
        let resolved = if j < scaled(100) {
            now - j as i64 * 3_000
        } else {
            now - 10 * DAY - j as i64 * 60
        };
        entry(
            "pr_ready",
            &id,
            Some(&host),
            None,
            host.issue,
            (resolved - 600, None),
            Some(resolved),
            true,
            PR_DETAIL,
        );
        i += 1;
    }

    // Failed turns and artifacts awaiting review, each over its own job.
    let failed_open = scaled(150) + scaled(100);
    for (window, hosts) in [
        (
            Window::Open,
            &hosts.recent[failed_open..failed_open + scaled(10)],
        ),
        (Window::Recent, &hosts.recent[..scaled(150)]),
        (Window::Old, &hosts.old[..scaled(450)]),
    ] {
        for host in hosts {
            entry(
                "agent_failed",
                &host.turn,
                Some(host),
                Some(&host.turn),
                host.issue,
                window.times(i, now),
                None,
                true,
                FAILURE_DETAIL,
            );
            i += 1;
        }
    }
    for (host, artifact) in &hosts.awaiting {
        entry(
            "awaiting_review",
            artifact,
            Some(host),
            None,
            host.issue,
            Window::Open.times(i, now),
            None,
            true,
            "{}",
        );
        i += 1;
    }
    for (window, hosts) in [
        (
            Window::Recent,
            &hosts.recent[scaled(150)..scaled(150) + scaled(100)],
        ),
        (
            Window::Old,
            &hosts.old[scaled(450)..scaled(450) + scaled(300)],
        ),
    ] {
        for host in hosts {
            entry(
                "awaiting_review",
                &format!("{}a1", host.job),
                Some(host),
                None,
                host.issue,
                window.times(i, now),
                None,
                false,
                "{}",
            );
            i += 1;
        }
    }
    bulk(
        conn,
        "INSERT INTO operator_notifications (kind, source_id, project_id, job_id, turn_id, issue_id, at,
             cause_open, resolved_at, job_live, on_current_turn, turn_cancelled, background,
             issue_resolved_at, detail_json)",
        entries,
    )
    .await?;

    conn.execute(
        "UPDATE jobs SET
             open_questions = (SELECT COUNT(*) FROM operator_notifications n
                                WHERE n.job_id = jobs.id AND n.kind = 'question' AND n.cause_open = 1),
             open_permissions = (SELECT COUNT(*) FROM operator_notifications n
                                  WHERE n.job_id = jobs.id AND n.kind = 'permission' AND n.cause_open = 1)
          WHERE id IN (SELECT job_id FROM operator_notifications
                        WHERE project_id = ?1 AND cause_open = 1 AND kind IN ('question', 'permission'))",
        params![p],
    )
    .await?;
    conn.execute(
        "UPDATE artifacts SET data = ?1 WHERE id IN (
             SELECT source_id FROM operator_notifications
              WHERE project_id = ?2 AND kind = 'awaiting_review')",
        params![format!("{{\"pad\":\"{}\"}}", "a".repeat(ARTIFACT_BYTES)), p],
    )
    .await?;
    bulk(
        conn,
        "INSERT INTO operator_notification_dismissals (entry_key, project_id, dismissed_at)",
        hosts.old[..20]
            .iter()
            .map(|host| format!("('agent_failed:{}', '{p}', {now})", host.turn)),
    )
    .await?;
    Ok(())
}

struct Timing {
    median: Duration,
    p95: Duration,
    max: Duration,
}

/// One untimed warm-up read, whose result is returned, then [`RUNS`] timed.
async fn measure<T, F, Fut>(mut read: F) -> (Timing, T)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = T>,
{
    let warm = read().await;
    let mut samples = Vec::with_capacity(RUNS);
    for _ in 0..RUNS {
        let started = Instant::now();
        std::hint::black_box(read().await);
        samples.push(started.elapsed());
    }
    samples.sort();
    let timing = Timing {
        median: (samples[RUNS / 2 - 1] + samples[RUNS / 2]) / 2,
        p95: samples[(RUNS * 95).div_ceil(100) - 1],
        max: samples[RUNS - 1],
    };
    (timing, warm)
}

fn ms(duration: Duration) -> String {
    format!("{:.2}", duration.as_secs_f64() * 1e3)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "measurement: seeds a production-sized workspace; run with --ignored --nocapture"]
async fn sidebar_reads_at_production_row_counts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bench.db");
    let started = Instant::now();
    let db = Arc::new(LocalDb::open_migrated_for_test(&path).await.unwrap());
    let migrated = started.elapsed();

    let now = chrono::Utc::now().timestamp();
    let started = Instant::now();
    db.write(move |conn| {
        Box::pin(async move {
            seed_workspace(conn, now).await?;
            for shape in [&CAIRN, &REST] {
                let hosts = seed_project(conn, shape, now).await?;
                seed_notifications(conn, shape, &hosts, now).await?;
            }
            Ok(())
        })
    })
    .await
    .unwrap();
    let seeded = started.elapsed();

    let count = |sql: &'static str| {
        let db = db.clone();
        async move { db.query_all(sql, (), |row| row.i64(0)).await.unwrap()[0] }
    };
    let bytes: u64 = std::fs::read_dir(dir.path())
        .unwrap()
        .filter_map(|entry| entry.ok()?.metadata().ok())
        .map(|metadata| metadata.len())
        .sum();
    println!(
        "fixture: migrated in {:.1} s, seeded in {:.1} s, {} MB on disk",
        migrated.as_secs_f64(),
        seeded.as_secs_f64(),
        bytes / 1_000_000
    );
    println!(
        "  workspace: {} issues, {} jobs, {} turns, {} merge requests, {} artifacts, {} executions, {} threads",
        count("SELECT COUNT(*) FROM issues").await,
        count("SELECT COUNT(*) FROM jobs").await,
        count("SELECT COUNT(*) FROM turns").await,
        count("SELECT COUNT(*) FROM merge_requests").await,
        count("SELECT COUNT(*) FROM artifacts").await,
        count("SELECT COUNT(*) FROM executions").await,
        count("SELECT COUNT(*) FROM threads").await,
    );
    println!(
        "  cairn: {} issues ({} live), {} jobs, {} sidebar-live jobs, {} notification rows ({} open-indexed, {} resolved)",
        count("SELECT COUNT(*) FROM issues WHERE project_id = 'p'").await,
        count("SELECT COUNT(*) FROM issues WHERE project_id = 'p' AND status IN ('active', 'waiting')").await,
        count("SELECT COUNT(*) FROM jobs WHERE project_id = 'p'").await,
        count(
            "SELECT COUNT(*) FROM jobs WHERE project_id = 'p' AND (open_questions > 0 OR open_permissions > 0
               OR head_turn IN ('running', 'resume_owed') OR turn_end_attempt_state IS NOT NULL)"
        )
        .await,
        count("SELECT COUNT(*) FROM operator_notifications WHERE project_id = 'p'").await,
        count(
            "SELECT COUNT(*) FROM operator_notifications WHERE project_id = 'p'
               AND cause_open = 1 AND job_live = 1 AND issue_resolved_at IS NULL"
        )
        .await,
        count("SELECT COUNT(*) FROM operator_notifications WHERE project_id = 'p' AND resolved_at IS NOT NULL")
            .await,
    );

    let root = dir.path().join("orchestrator");
    std::fs::create_dir_all(&root).unwrap();
    let state = Arc::new(DbState::new(
        db.clone(),
        Arc::new(SearchIndex::open_or_create(root.join("search.db")).unwrap()),
    ));
    let orch = Orchestrator::builder(
        state,
        Arc::new(TestServicesBuilder::new().build()),
        root,
        crate::surface_testing::surface_ports(),
    )
    .build();
    let dbs = orch.db.clone();

    let issues = crate::issues::crud::list_page(
        &db,
        "p",
        &cairn_core_base::issues::queries::IssueListQuery::default(),
    )
    .await
    .unwrap()
    .issues;
    assert_eq!(
        issues.len(),
        CAIRN.live + CAIRN.backlog + 100,
        "unfinished plus the recent finished window"
    );
    assert!(
        issues.iter().any(|issue| !issue.held_executions.is_empty()),
        "the gate census reaches the held executions"
    );

    let mut table = Vec::new();
    let (timing, open) = measure(|| async {
        list_operator_notifications(&orch, NotificationView::Open, Some("p"))
            .await
            .unwrap()
            .len()
    })
    .await;
    assert!(open > 0, "open entries are shown");
    table.push((
        "operator notifications, Open view",
        timing,
        format!("{open} entries"),
    ));
    let (timing, all) = measure(|| async {
        list_operator_notifications(&orch, NotificationView::All, Some("p"))
            .await
            .unwrap()
            .len()
    })
    .await;
    assert!(all > open, "the window's resolved entries are shown");
    table.push((
        "operator notifications, All view",
        timing,
        format!("{all} entries"),
    ));
    let (timing, encoded) = measure(|| async {
        crate::issues::crud::list_page_for_wire(
            &dbs,
            "p",
            &cairn_core_base::issues::queries::IssueListQuery::default(),
        )
        .await
        .unwrap()
        .get()
        .len()
    })
    .await;
    table.push((
        "issue head (list_page_for_wire)",
        timing,
        format!("{} issues, {} KB JSON", issues.len(), encoded / 1_000),
    ));
    let (timing, threads) = measure(|| async {
        cairn_core_base::jobs::queries::thread_status_for_project(&dbs, "p")
            .await
            .unwrap()
            .len()
    })
    .await;
    assert_eq!(threads, CAIRN.threads);
    table.push((
        "thread status indicators",
        timing,
        format!("{threads} threads"),
    ));
    let (timing, live) = measure(|| async {
        cairn_core_base::jobs::queries::issue_status_for_project(&dbs, "p")
            .await
            .unwrap()
            .len()
    })
    .await;
    assert_eq!(live, CAIRN.live);
    table.push((
        "issue status indicators",
        timing,
        format!("{live} live issues"),
    ));

    println!("\n{RUNS} warm runs each, milliseconds:");
    println!(
        "{:<36} {:>8} {:>8} {:>8}  returns",
        "read", "median", "p95", "max"
    );
    for (read, timing, returns) in table {
        println!(
            "{read:<36} {:>8} {:>8} {:>8}  {returns}",
            ms(timing.median),
            ms(timing.p95),
            ms(timing.max)
        );
    }
}

/// Before/after issue wire encoding and SQL plans against an admitted clone.
///
/// Never point `CAIRN_MEASURE_DB` at a live file or an unmonitored clone.
/// Production clones require the reviewed issue-projection route of
/// scripts/db-census-window.ts, documented in docs/database.md. Prebuild the
/// exact test binary before capture; the wrapper supplies CAIRN_MEASURE_DB.
/// A direct invocation is only for synthetic data or an explicitly approved
/// operator-run app-quit copy:
///
/// ```text
/// CAIRN_MEASURE_DB=$TMPDIR/clone/cairn.db \
///   cargo test -p cairn-core --features test-utils --lib projection_cost_on_a_database_clone -- --ignored --nocapture
/// ```
///
/// Prices the previous full-list wire shape and the head, older-200 and
/// ids-100 pages with resolved authors, plus SQL timings and query plans.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "measurement against an external database; set CAIRN_MEASURE_DB"]
async fn projection_cost_on_a_database_clone() {
    let Ok(path) = std::env::var("CAIRN_MEASURE_DB") else {
        println!("CAIRN_MEASURE_DB is not set; nothing to measure");
        return;
    };
    let db = LocalDb::open(&path).await.unwrap();
    let projects = db
        .query_all(
            "SELECT p.id, p.key, (SELECT COUNT(*) FROM issues i WHERE i.project_id = p.id)
             FROM projects p ORDER BY 3 DESC",
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?)),
        )
        .await
        .unwrap();
    for (project_id, key, issue_count) in projects {
        if issue_count == 0 {
            continue;
        }
        println!("project={key} id={project_id} issues={issue_count}");
        crate::issues::crud::measure_list_pages(&db, &project_id).await;
    }
}
