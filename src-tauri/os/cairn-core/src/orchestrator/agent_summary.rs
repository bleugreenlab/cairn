use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use cairn_db::stored_status::jobs::PERSON_WAIT_KINDS;
use cairn_db::turso::params::IntoParams;
use cairn_db::turso::Row;
use cairn_embeddings::vibes::parse_css_color;
use serde::Serialize;

use super::Orchestrator;
use cairn_db::storage::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};

const MOODS: usize = 10;
const GREEN: usize = 0;
const TEAL: usize = 1;
const BLUE: usize = 2;
const PURPLE: usize = 3;
const GRAY: usize = 4;
const YELLOW: usize = 5;
const ORANGE: usize = 6;
const RED: usize = 7;
const FAILED: usize = 8;
const BLOCKED: usize = 9;

const QUIET: usize = 4;
const EVENTS: usize = 5;
const BOUNDARIES_MS: [i64; 4] = [5_000, 15_000, 30_000, 60_000];
const ENDED_RETENTION_MS: i64 = 60_000;
const FULL_READ_MS: i64 = 30_000;
const MAX_BLOCKED_ISSUES: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FleetSummary {
    pub v: u8,
    pub m: [[i64; 6]; MOODS],
    pub b: Vec<String>,
    #[serde(rename = "nextBoundaryMs", skip_serializing_if = "Option::is_none")]
    pub next_boundary_ms: Option<i64>,
}

#[derive(Default)]
pub struct AgentSummary {
    tracker: tokio::sync::Mutex<Arc<Tracker>>,
}

impl AgentSummary {
    pub async fn read(&self, db: &LocalDb, now_ms: i64) -> DbResult<FleetSummary> {
        let mut tracker = self.tracker.lock().await;
        let previous = tracker.clone();
        let next = db
            .read(move |conn| Box::pin(async move { previous.advance(conn, now_ms).await }))
            .await?;
        let summary = next.render(now_ms);
        *tracker = Arc::new(next);
        Ok(summary)
    }
}

impl Orchestrator {
    pub async fn fleet_summary(&self) -> DbResult<FleetSummary> {
        self.agent_summary
            .read(&self.db.local, self.services.clock.now_ms())
            .await
    }
}

#[derive(Clone, PartialEq)]
struct JobRow {
    id: String,
    issue_number: Option<i64>,
    status: String,
    head_turn: String,
    session_id: Option<String>,
    activity_at: Option<i64>,
    updated_at: i64,
    completed_at: Option<i64>,
    asks_operator: bool,
    ask_since: Option<i64>,
}

impl JobRow {
    fn ended(&self) -> bool {
        matches!(self.status.as_str(), "complete" | "failed" | "cancelled")
    }

    fn turn_active(&self) -> bool {
        matches!(self.head_turn.as_str(), "running" | "resume_owed")
    }

    fn activity_ms(&self) -> i64 {
        self.activity_at.unwrap_or(self.updated_at) * 1_000
    }
}

#[derive(Clone)]
struct Agent {
    row: JobRow,
    waits_on_operator: bool,
    wait_since_ms: Option<i64>,
    event_at_ms: i64,
    revision: i64,
    css_color: Option<String>,
    ended_at_ms: Option<i64>,
}

impl Agent {
    fn blocked(&self) -> bool {
        !self.row.ended() && (self.row.asks_operator || self.waits_on_operator)
    }

    fn stays_quiet(&self) -> bool {
        self.blocked() || (!self.row.ended() && self.row.turn_active())
    }

    fn mood(&self) -> usize {
        if self.row.status == "failed" {
            FAILED
        } else if self.blocked() {
            BLOCKED
        } else {
            vibe_mood(self.css_color.as_deref())
        }
    }

    fn active_at_ms(&self) -> i64 {
        self.row
            .activity_ms()
            .max(self.event_at_ms)
            .max(self.row.completed_at.unwrap_or(0) * 1_000)
    }

    fn blocked_since_ms(&self) -> i64 {
        [self.row.ask_since.map(|at| at * 1_000), self.wait_since_ms]
            .into_iter()
            .flatten()
            .min()
            .unwrap_or_else(|| self.row.activity_ms())
    }
}

fn vibe_mood(css_color: Option<&str>) -> usize {
    let Some((lightness, chroma, hue)) = css_color.and_then(parse_css_color) else {
        return GRAY;
    };
    if lightness > 1.0 || chroma < 0.02 {
        return GRAY;
    }
    match hue.rem_euclid(360.0) {
        hue if !(45.0..345.0).contains(&hue) => RED,
        hue if hue < 80.0 => ORANGE,
        hue if hue < 115.0 => YELLOW,
        hue if hue < 170.0 => GREEN,
        hue if hue < 225.0 => TEAL,
        hue if hue < 285.0 => BLUE,
        _ => PURPLE,
    }
}

#[derive(Default)]
struct Tracker {
    agents: HashMap<String, Agent>,
    events: [i64; MOODS],
    vibe_cursor: Option<i64>,
    job_cursor: i64,
    refreshed_at_ms: i64,
    full_read_at_ms: Option<i64>,
}

impl Tracker {
    async fn advance(&self, conn: &TrackedConnection, now_ms: i64) -> DbResult<Tracker> {
        let full = self
            .full_read_at_ms
            .is_none_or(|at| now_ms < at || now_ms - at >= FULL_READ_MS);
        let (rows, job_cursor) = self.rows(conn, full, now_ms).await?;

        let changed: HashSet<&str> = rows
            .values()
            .filter(|row| {
                let known = self.agents.get(&row.id);
                if row.ended() && known.is_some_and(|known| known.ended_at_ms.is_some()) {
                    return false;
                }
                full || row.turn_active() || known.is_none_or(|known| known.row != **row)
            })
            .map(|row| row.id.as_str())
            .collect();
        let revisions = revisions(conn, &changed).await?;
        let waits = operator_waits(conn, &changed).await?;
        let vibes = self.vibes(conn, &rows, full).await?;

        let mut events = self.events;
        let mut agents: HashMap<String, Agent> = self
            .agents
            .iter()
            .filter(|(id, agent)| {
                !rows.contains_key(*id)
                    && agent
                        .ended_at_ms
                        .is_some_and(|at| now_ms < at + ENDED_RETENTION_MS)
            })
            .map(|(id, agent)| (id.clone(), agent.clone()))
            .collect();
        for (id, row) in &rows {
            let known = self.agents.get(id);
            let (revision, event_at) = revisions.get(id).copied().unwrap_or_default();
            let (waits_on_operator, wait_since_ms) = if changed.contains(id.as_str()) {
                let since = waits.get(id).copied();
                (since.is_some(), since)
            } else {
                known.map_or((false, None), |known| {
                    (known.waits_on_operator, known.wait_since_ms)
                })
            };
            let agent = Agent {
                row: row.clone(),
                waits_on_operator,
                wait_since_ms,
                event_at_ms: known
                    .map_or(0, |known| known.event_at_ms)
                    .max(event_at * 1_000),
                revision: known.map_or(0, |known| known.revision).max(revision),
                css_color: vibes
                    .by_job
                    .get(id)
                    .or_else(|| vibes.by_session.get(row.session_id.as_deref()?))
                    .or_else(|| known?.css_color.as_ref())
                    .cloned(),
                ended_at_ms: self.ended_at_ms(row, known),
            };
            if let Some(known) = known {
                events[agent.mood()] += agent.revision - known.revision;
            }
            agents.insert(id.clone(), agent);
        }
        Ok(Tracker {
            agents,
            events,
            vibe_cursor: Some(vibes.cursor),
            job_cursor,
            refreshed_at_ms: now_ms,
            full_read_at_ms: if full {
                Some(now_ms)
            } else {
                self.full_read_at_ms
            },
        })
    }

    async fn rows(
        &self,
        conn: &TrackedConnection,
        full: bool,
        now_ms: i64,
    ) -> DbResult<(HashMap<String, JobRow>, i64)> {
        let mut rows = HashMap::new();
        roster(
            conn,
            "status IN ('pending', 'running', 'blocked', 'idle')",
            (),
            &mut rows,
        )
        .await?;
        let mut unlisted: HashSet<String> = self
            .agents
            .values()
            .filter(|agent| agent.ended_at_ms.is_none() && !rows.contains_key(&agent.row.id))
            .map(|agent| agent.row.id.clone())
            .collect();
        let mut job_cursor = self.job_cursor;
        if full {
            job_cursor = collect(conn, "SELECT MAX(rowid) FROM jobs", (), |row| {
                row.opt_i64(0)
            })
            .await?
            .into_iter()
            .flatten()
            .next()
            .unwrap_or(0);
        } else {
            let created = collect(
                conn,
                "SELECT id, rowid FROM jobs WHERE rowid > ?1",
                (self.job_cursor,),
                |row| Ok((row.text(0)?, row.i64(1)?)),
            )
            .await?;
            for (id, position) in created {
                job_cursor = job_cursor.max(position);
                if !rows.contains_key(&id) {
                    unlisted.insert(id);
                }
            }
        }
        if !unlisted.is_empty() {
            roster(
                conn,
                "id IN (SELECT value FROM json_each(?1))",
                (id_list(&unlisted)?,),
                &mut rows,
            )
            .await?;
        }
        if full {
            roster(
                conn,
                "status IN ('complete', 'failed', 'cancelled') AND completed_at > ?1",
                ((now_ms - ENDED_RETENTION_MS).div_euclid(1_000),),
                &mut rows,
            )
            .await?;
        }
        Ok((rows, job_cursor))
    }

    async fn vibes(
        &self,
        conn: &TrackedConnection,
        rows: &HashMap<String, JobRow>,
        full: bool,
    ) -> DbResult<Vibes> {
        let cursor = collect(
            conn,
            "SELECT revision FROM event_vibes ORDER BY revision DESC LIMIT 1",
            (),
            |row| row.i64(0),
        )
        .await?
        .into_iter()
        .next()
        .unwrap_or(0);
        let since = self.vibe_cursor.filter(|at| !full && *at <= cursor);
        let unseeded: HashSet<&str> = rows
            .values()
            .filter(|row| {
                since.is_none()
                    || self
                        .agents
                        .get(&row.id)
                        .is_none_or(|known| known.row.session_id != row.session_id)
            })
            .map(|row| row.id.as_str())
            .collect();
        let mut by_job = HashMap::new();
        if !unseeded.is_empty() {
            let latest = |session: &str| {
                format!(
                    "(SELECT v.css_color FROM event_vibes v WHERE v.session_id = {session}
                       ORDER BY v.revision DESC LIMIT 1)"
                )
            };
            let seeds = collect(
                conn,
                format!(
                    "SELECT j.id, COALESCE({}, {}) FROM jobs j
                      WHERE j.id IN (SELECT value FROM json_each(?1))",
                    latest("j.current_session_id"),
                    latest(
                        "(SELECT s.id FROM sessions s
                           WHERE s.replaced_by_id = j.current_session_id LIMIT 1)"
                    ),
                ),
                (id_list(&unseeded)?,),
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await?;
            by_job.extend(
                seeds
                    .into_iter()
                    .filter_map(|(id, color)| Some((id, color?))),
            );
        }
        let mut by_session = HashMap::new();
        if let Some(since) = since.filter(|since| *since < cursor) {
            let changed = collect(
                conn,
                "SELECT session_id, css_color FROM event_vibes WHERE revision > ?1 ORDER BY revision",
                (since,),
                |row| Ok((row.opt_text(0)?, row.text(1)?)),
            )
            .await?;
            by_session.extend(
                changed
                    .into_iter()
                    .filter_map(|(session, color)| Some((session?, color))),
            );
        }
        Ok(Vibes {
            by_job,
            by_session,
            cursor,
        })
    }

    fn ended_at_ms(&self, row: &JobRow, known: Option<&Agent>) -> Option<i64> {
        if !row.ended() {
            return None;
        }
        let recorded = row.completed_at.unwrap_or(row.updated_at) * 1_000;
        Some(match known {
            Some(known) => known
                .ended_at_ms
                .unwrap_or_else(|| recorded.max(self.refreshed_at_ms)),
            None => recorded,
        })
    }

    fn render(&self, now_ms: i64) -> FleetSummary {
        let mut m = [[0; 6]; MOODS];
        for (counts, events) in m.iter_mut().zip(self.events) {
            counts[EVENTS] = events;
        }
        let mut blocked: HashMap<i64, i64> = HashMap::new();
        let mut next_boundary: Option<i64> = None;
        for agent in self.agents.values() {
            let active_at = agent.active_at_ms();
            let counts = &mut m[agent.mood()];
            let slot = BOUNDARIES_MS
                .iter()
                .position(|boundary| now_ms < active_at + boundary);
            if let Some(slot) = slot {
                counts[slot] += 1;
                let at = active_at + BOUNDARIES_MS[slot];
                next_boundary = Some(next_boundary.map_or(at, |next| next.min(at)));
            } else if agent.stays_quiet() {
                counts[QUIET] += 1;
            }
            if let (Some(number), true) = (agent.row.issue_number, agent.blocked()) {
                let since = agent.blocked_since_ms();
                blocked
                    .entry(number)
                    .and_modify(|oldest| *oldest = since.min(*oldest))
                    .or_insert(since);
            }
        }
        let mut blocked: Vec<_> = blocked
            .into_iter()
            .map(|(number, since)| (since, number.to_string()))
            .collect();
        blocked.sort();
        FleetSummary {
            v: 2,
            m,
            b: blocked
                .into_iter()
                .take(MAX_BLOCKED_ISSUES)
                .map(|(_, number)| number)
                .collect(),
            next_boundary_ms: next_boundary.map(|at| at - now_ms),
        }
    }
}

struct Vibes {
    by_job: HashMap<String, String>,
    by_session: HashMap<String, String>,
    cursor: i64,
}

fn id_list<T: Serialize>(ids: &HashSet<T>) -> DbResult<String> {
    serde_json::to_string(ids).map_err(|error| DbError::internal(error.to_string()))
}

async fn collect<T>(
    conn: &TrackedConnection,
    sql: impl AsRef<str>,
    params: impl IntoParams,
    map: impl Fn(&Row) -> DbResult<T>,
) -> DbResult<Vec<T>> {
    let mut rows = conn.query(sql, params).await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        out.push(map(&row)?);
    }
    Ok(out)
}

async fn roster(
    conn: &TrackedConnection,
    condition: &str,
    params: impl IntoParams,
    rows: &mut HashMap<String, JobRow>,
) -> DbResult<()> {
    let sql = format!(
        "WITH RECURSIVE base AS (
            SELECT id, parent_job_id, issue_id, thread_id, status, head_turn, current_turn_id,
                   current_session_id, activity_at, updated_at, completed_at
              FROM jobs
             WHERE {condition} AND COALESCE(agent_config_id, '') NOT IN ('service', 'action')
         ), owner(id, parent, issue_id, thread_id, depth) AS (
            SELECT id, parent_job_id, issue_id, thread_id, 0 FROM base
            UNION ALL
            SELECT o.id, p.parent_job_id, p.issue_id, p.thread_id, o.depth + 1
              FROM owner o JOIN jobs p ON p.id = o.parent
             WHERE o.issue_id IS NULL AND o.thread_id IS NULL AND o.depth < 16
         ), home AS (
            SELECT id, MAX(issue_id) AS issue_id FROM owner GROUP BY id
         ), permitted AS MATERIALIZED (
            SELECT COALESCE(pr.job_id, r.job_id) AS job_id, MIN(pr.created_at) AS since
              FROM permission_requests pr LEFT JOIN runs r ON r.id = pr.run_id
             WHERE pr.status = 'pending' AND {owns_wait}
             GROUP BY COALESCE(pr.job_id, r.job_id)
         ), questioned AS MATERIALIZED (
            SELECT p.turn_id, MIN(p.created_at) AS since
              FROM prompts p JOIN base j ON j.current_turn_id = p.turn_id
              LEFT JOIN turns pt ON pt.id = p.turn_id
             WHERE p.response IS NULL AND p.withdrawn_at IS NULL AND p.background = 0
               AND p.asked_recipient_kind = 'operator' AND COALESCE(pt.state, '') <> 'cancelled'
             GROUP BY p.turn_id
         )
         SELECT j.id, i.number, j.status, j.head_turn, j.current_session_id, j.activity_at,
                j.updated_at, j.completed_at,
                (permitted.job_id IS NOT NULL OR questioned.turn_id IS NOT NULL),
                MIN(COALESCE(permitted.since, questioned.since),
                    COALESCE(questioned.since, permitted.since))
           FROM base j JOIN home h ON h.id = j.id
           LEFT JOIN permitted ON permitted.job_id = j.id
           LEFT JOIN questioned ON questioned.turn_id = j.current_turn_id
           LEFT JOIN issues i ON i.id = h.issue_id",
        owns_wait = cairn_db::permission_owns_wait_sql!(),
    );
    let found = collect(conn, sql, params, |row| {
        Ok(JobRow {
            id: row.text(0)?,
            issue_number: row.opt_i64(1)?,
            status: row.text(2)?,
            head_turn: row.text(3)?,
            session_id: row.opt_text(4)?,
            activity_at: row.opt_i64(5)?,
            updated_at: row.i64(6)?,
            completed_at: row.opt_i64(7)?,
            asks_operator: row.i64(8)? != 0,
            ask_since: row.opt_i64(9)?,
        })
    })
    .await?;
    for row in found {
        rows.entry(row.id.clone()).or_insert(row);
    }
    Ok(())
}

async fn revisions(
    conn: &TrackedConnection,
    ids: &HashSet<&str>,
) -> DbResult<HashMap<String, (i64, i64)>> {
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let found = collect(
        conn,
        "SELECT s.job_id, SUM(w.event_revision), MAX(e.created_at)
           FROM sessions s JOIN session_skyline_watermarks w ON w.session_id = s.id
           LEFT JOIN events e
             ON w.edge_present = 1 AND e.rowid = w.edge_event_rowid AND e.session_id = s.id
          WHERE s.job_id IN (SELECT value FROM json_each(?1)) GROUP BY s.job_id",
        (id_list(ids)?,),
        |row| Ok((row.text(0)?, (row.i64(1)?, row.opt_i64(2)?.unwrap_or(0)))),
    )
    .await?;
    Ok(found.into_iter().collect())
}

async fn operator_waits(
    conn: &TrackedConnection,
    ids: &HashSet<&str>,
) -> DbResult<HashMap<String, i64>> {
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let sql = format!(
        "SELECT job_id, MIN(created_at) FROM agent_waits
          WHERE job_id IN (SELECT value FROM json_each(?1)) AND state = 'pending'
            AND kind IN ('{}') GROUP BY job_id",
        PERSON_WAIT_KINDS.join("', '")
    );
    let found = collect(conn, sql, (id_list(ids)?,), |row| {
        Ok((row.text(0)?, row.i64(1)?))
    })
    .await?;
    Ok(found.into_iter().collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn moods_partition_the_hue_wheel_and_leave_colourless_vibes_gray() {
        let color = |hue: i32, chroma: f32| format!("oklch(0.72 {chroma:.3} {hue})");
        for (start, end, mood) in [
            (0, 45, RED),
            (45, 80, ORANGE),
            (80, 115, YELLOW),
            (115, 170, GREEN),
            (170, 225, TEAL),
            (225, 285, BLUE),
            (285, 345, PURPLE),
            (345, 361, RED),
            (-95, -94, BLUE),
        ] {
            for hue in start..end {
                assert_eq!(vibe_mood(Some(&color(hue, 0.06))), mood, "hue {hue}");
            }
        }
        assert_eq!(vibe_mood(Some(&color(150, 0.02))), GREEN);
        assert_eq!(vibe_mood(Some(&color(150, 0.019))), GRAY);
        assert_eq!(vibe_mood(Some("oklch(1.2 0.06 150)")), GRAY);
        assert_eq!(vibe_mood(Some("orchid")), GRAY);
        assert_eq!(vibe_mood(None), GRAY);
    }
}
