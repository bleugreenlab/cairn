use std::collections::HashMap;

use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::params;
use serde::Serialize;

use cairn_core_base::storage::{LocalDb, RowExt};

pub const OPERATOR_READER: &str = "operator";

pub const OPERATOR_ONLY_REFUSAL: &str = "marking headlines seen is the operator's: his app moves the cursor as the lines come on screen, never an agent. A thread reads how far he has read in its seed's Headlines section and on its overview";

pub const HEADLINES_PROJECTION: &str = "headlines";

const LIVE: &str = "until > strftime('%Y-%m-%dT%H:%M:%SZ','now')";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeenOn {
    Desktop,
    Ios,
}

impl SeenOn {
    pub fn as_str(self) -> &'static str {
        match self {
            SeenOn::Desktop => "desktop",
            SeenOn::Ios => "ios",
        }
    }

    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "desktop" => Ok(SeenOn::Desktop),
            "ios" => Ok(SeenOn::Ios),
            other => Err(format!("seen.on must be desktop or ios, not {other:?}")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HeadlineCursor {
    pub seen_through_id: i64,
    pub seen_at: i64,
    pub seen_on: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seen_appearance: Option<AppearanceSnapshot>,
}

impl HeadlineCursor {
    pub fn has_seen(&self, id: i64) -> bool {
        id <= self.seen_through_id
    }
}

fn cursor_row(row: &cairn_db::turso::Row) -> cairn_core_base::storage::DbResult<HeadlineCursor> {
    Ok(HeadlineCursor {
        seen_through_id: row.i64(0)?,
        seen_at: row.i64(1)?,
        seen_on: row.opt_text(2)?,
        seen_appearance: row
            .opt_text(3)?
            .map(|json| serde_json::from_str(&json))
            .transpose()
            .map_err(|error| {
                cairn_core_base::storage::DbError::Row(format!(
                    "headline_read_cursors.seen_appearance_json: {error}"
                ))
            })?,
    })
}

const CURSOR_SQL: &str =
    "SELECT seen_through_id, seen_at, seen_on, seen_appearance_json FROM headline_read_cursors
                          WHERE reader = ?1 AND thread_id = ?2";

pub async fn cursor(db: &LocalDb, thread_id: &str) -> Result<Option<HeadlineCursor>, String> {
    db.query_opt(
        CURSOR_SQL,
        params![OPERATOR_READER, thread_id.to_string()],
        cursor_row,
    )
    .await
    .map_err(|error| format!("failed to read the headline cursor: {error}"))
}

pub async fn cursor_conn(
    conn: &TrackedConnection,
    thread_id: &str,
) -> Result<Option<HeadlineCursor>, String> {
    let mut rows = conn
        .query(CURSOR_SQL, params![OPERATOR_READER, thread_id])
        .await
        .map_err(|error| format!("failed to read the headline cursor: {error}"))?;
    match rows.next().await {
        Ok(Some(row)) => cursor_row(&row)
            .map(Some)
            .map_err(|error| format!("failed to decode the headline cursor: {error}")),
        Ok(None) => Ok(None),
        Err(error) => Err(format!("failed to read the headline cursor: {error}")),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeadlineReader {
    Operator,
    Parent { parent_thread_id: String },
}

impl HeadlineReader {
    pub fn noun(&self) -> &'static str {
        match self {
            HeadlineReader::Operator => "the operator",
            HeadlineReader::Parent { .. } => "your parent",
        }
    }

    fn subject(&self) -> &'static str {
        match self {
            HeadlineReader::Operator => "Operator",
            HeadlineReader::Parent { .. } => "Parent",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReaderCursor {
    pub reader: HeadlineReader,
    pub cursor: Option<HeadlineCursor>,
}

impl ReaderCursor {
    pub fn operator_unread() -> Self {
        Self {
            reader: HeadlineReader::Operator,
            cursor: None,
        }
    }

    pub fn seen_through(&self) -> i64 {
        self.cursor
            .as_ref()
            .map_or(0, |cursor| cursor.seen_through_id)
    }

    pub fn has_seen(&self, id: i64) -> bool {
        id <= self.seen_through()
    }

    pub fn read_through_line(&self, now: i64) -> String {
        let subject = self.reader.subject();
        match &self.cursor {
            Some(cursor) => format!(
                "{subject} has read through #{}, {}",
                cursor.seen_through_id,
                ago(now.saturating_sub(cursor.seen_at))
            ),
            None => format!("{subject} has never read your headlines"),
        }
    }
}

const PARENT_CURSOR_SQL: &str =
    "SELECT seen_through_id, seen_at, NULL, NULL FROM parent_headline_cursors
                                 WHERE child_thread_id = ?1 AND parent_thread_id = ?2";

pub async fn parent_cursor(
    db: &LocalDb,
    child_thread_id: &str,
    parent_thread_id: &str,
) -> Result<Option<HeadlineCursor>, String> {
    db.query_opt(
        PARENT_CURSOR_SQL,
        params![child_thread_id.to_string(), parent_thread_id.to_string()],
        cursor_row,
    )
    .await
    .map_err(|error| format!("failed to read the parent's headline cursor: {error}"))
}

pub async fn parent_cursor_conn(
    conn: &TrackedConnection,
    child_thread_id: &str,
    parent_thread_id: &str,
) -> Result<Option<HeadlineCursor>, String> {
    let mut rows = conn
        .query(
            PARENT_CURSOR_SQL,
            params![child_thread_id, parent_thread_id],
        )
        .await
        .map_err(|error| format!("failed to read the parent's headline cursor: {error}"))?;
    match rows.next().await {
        Ok(Some(row)) => cursor_row(&row)
            .map(Some)
            .map_err(|error| format!("failed to decode the parent's headline cursor: {error}")),
        Ok(None) => Ok(None),
        Err(error) => Err(format!(
            "failed to read the parent's headline cursor: {error}"
        )),
    }
}

pub async fn reporting_cursor(db: &LocalDb, thread_id: &str) -> Result<ReaderCursor, String> {
    let thread_id = thread_id.to_string();
    db.read(move |conn| {
        let thread_id = thread_id.clone();
        Box::pin(async move { Ok(reporting_cursor_conn(conn, &thread_id).await) })
    })
    .await
    .map_err(|error| format!("failed to read the headline reader: {error}"))?
}

pub async fn reporting_cursor_conn(
    conn: &TrackedConnection,
    thread_id: &str,
) -> Result<ReaderCursor, String> {
    let mut rows = conn
        .query(
            "SELECT parent_thread_id FROM threads WHERE id = ?1",
            params![thread_id],
        )
        .await
        .map_err(|error| format!("failed to read the thread's parent: {error}"))?;
    let parent = match rows.next().await {
        Ok(Some(row)) => row
            .opt_text(0)
            .map_err(|error| format!("failed to read the thread's parent: {error}"))?,
        Ok(None) => return Err(format!("thread {thread_id} not found")),
        Err(error) => return Err(format!("failed to read the thread's parent: {error}")),
    };
    drop(rows);
    match parent {
        None => Ok(ReaderCursor {
            reader: HeadlineReader::Operator,
            cursor: cursor_conn(conn, thread_id).await?,
        }),
        Some(parent_thread_id) => Ok(ReaderCursor {
            cursor: parent_cursor_conn(conn, thread_id, &parent_thread_id).await?,
            reader: HeadlineReader::Parent { parent_thread_id },
        }),
    }
}

fn ago(seconds: i64) -> String {
    let seconds = seconds.max(0);
    match seconds {
        0..=59 => "just now".to_string(),
        60..=3_599 => format!("{}m ago", seconds / 60),
        3_600..=172_799 => format!("{}h ago", seconds / 3_600),
        _ => format!("{}d ago", seconds / 86_400),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SeenOutcome {
    pub moved: bool,
    pub cursor: Option<HeadlineCursor>,
}

pub async fn mark_seen(
    db: &LocalDb,
    principal: &PrincipalRef,
    thread_id: &str,
    through: i64,
    on: Option<SeenOn>,
    now: i64,
) -> Result<SeenOutcome, String> {
    mark_seen_with_appearance(db, principal, thread_id, through, on, now, None).await
}

pub async fn mark_seen_with_appearance(
    db: &LocalDb,
    principal: &PrincipalRef,
    thread_id: &str,
    through: i64,
    on: Option<SeenOn>,
    now: i64,
    appearance: Option<&AppearanceSnapshot>,
) -> Result<SeenOutcome, String> {
    match principal {
        PrincipalRef::Human { .. } | PrincipalRef::Machine { .. } => {}
        PrincipalRef::Agent { .. } | PrincipalRef::External { .. } => {
            return Err(OPERATOR_ONLY_REFUSAL.to_string())
        }
    }
    let through = clamp_through(db, thread_id, through).await?;
    if through < 1 {
        return Ok(SeenOutcome {
            moved: false,
            cursor: cursor(db, thread_id).await?,
        });
    }
    if appearance.is_some_and(|appearance| appearance.principal() != principal) {
        return Err("The headline acknowledgement appearance must identify the reader".to_string());
    }
    let appearance = appearance
        .map(serde_json::to_string)
        .transpose()
        .map_err(|error| error.to_string())?;
    let (thread, on) = (thread_id.to_string(), on.map(SeenOn::as_str));
    let moved = db
        .write(move |conn| {
            let thread = thread.clone();
            let appearance = appearance.clone();
            Box::pin(async move {
                let changed = conn
                    .execute(
                        "INSERT INTO headline_read_cursors
                                (reader, thread_id, seen_through_id, seen_at, seen_on, seen_appearance_json)
                         SELECT ?1, ?2, ?3, ?4, ?5, ?6
                          WHERE EXISTS (SELECT 1 FROM threads WHERE id = ?2)
                         ON CONFLICT(thread_id, reader) DO UPDATE SET
                                seen_through_id = MAX(
                                    headline_read_cursors.seen_through_id,
                                    excluded.seen_through_id
                                ),
                                seen_at = excluded.seen_at,
                                seen_on = excluded.seen_on,
                                seen_appearance_json = excluded.seen_appearance_json
                         WHERE excluded.seen_through_id > headline_read_cursors.seen_through_id",
                        params![OPERATOR_READER, thread.as_str(), through, now, on, appearance.as_deref()],
                    )
                    .await?;
                Ok(changed > 0)
            })
        })
        .await
        .map_err(|error| format!("failed to move the headline cursor: {error}"))?;
    Ok(SeenOutcome {
        moved,
        cursor: cursor(db, thread_id).await?,
    })
}

pub(super) async fn newest(
    db: &LocalDb,
    thread_id: &str,
) -> cairn_core_base::storage::DbResult<i64> {
    Ok(db
        .query_opt_i64(
            "SELECT MAX(id) FROM thread_headlines WHERE thread_id = ?1",
            (thread_id.to_string(),),
        )
        .await?
        .unwrap_or(0))
}

async fn clamp_through(db: &LocalDb, thread_id: &str, through: i64) -> Result<i64, String> {
    if through < 1 {
        return Err(format!(
            "seen.through must be a headline id (1 or more), not {through}"
        ));
    }
    let newest = newest(db, thread_id)
        .await
        .map_err(|error| format!("failed to read the thread's headlines: {error}"))?;
    Ok(through.min(newest))
}

pub async fn mark_parent_seen(
    db: &LocalDb,
    child_thread_id: &str,
    parent_thread_id: &str,
    through: i64,
    now: i64,
) -> Result<SeenOutcome, String> {
    let through = clamp_through(db, child_thread_id, through).await?;
    if through < 1 {
        return Ok(SeenOutcome {
            moved: false,
            cursor: parent_cursor(db, child_thread_id, parent_thread_id).await?,
        });
    }
    let (child, parent) = (child_thread_id.to_string(), parent_thread_id.to_string());
    let moved = db
        .write(|conn| {
            let (child, parent) = (child.clone(), parent.clone());
            Box::pin(async move {
                let changed = conn
                    .execute(
                        "INSERT INTO parent_headline_cursors
                                (child_thread_id, parent_thread_id, seen_through_id, seen_at)
                         SELECT ?1, ?2, ?3, ?4
                          WHERE EXISTS (SELECT 1 FROM threads
                                         WHERE id = ?1 AND parent_thread_id = ?2)
                         ON CONFLICT(child_thread_id, parent_thread_id) DO UPDATE SET
                                seen_through_id = MAX(
                                    parent_headline_cursors.seen_through_id,
                                    excluded.seen_through_id
                                ),
                                seen_at = excluded.seen_at
                         WHERE excluded.seen_through_id > parent_headline_cursors.seen_through_id",
                        params![child.as_str(), parent.as_str(), through, now],
                    )
                    .await?;
                Ok(changed > 0)
            })
        })
        .await
        .map_err(|error| format!("failed to move the parent's headline cursor: {error}"))?;
    Ok(SeenOutcome {
        moved,
        cursor: parent_cursor(db, child_thread_id, parent_thread_id).await?,
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MergedHeadline {
    pub thread: String,
    pub thread_id: String,
    pub id: i64,
    pub line: String,
    #[serde(rename = "ref")]
    pub link: String,
    pub ts: String,
    pub until: String,
    pub seen: bool,
}

#[derive(Debug, Clone, Default)]
pub struct HeadlineFilter {
    pub thread: Option<String>,
    pub unseen_only: bool,
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MergedHeadlines {
    pub lines: Vec<MergedHeadline>,
    pub total: usize,
    pub unseen: usize,
    pub errors: Vec<String>,
}

pub async fn merged(
    db: &LocalDb,
    project_id: &str,
    filter: &HeadlineFilter,
) -> Result<MergedHeadlines, String> {
    let wanted = |name: &str| filter.thread.as_deref().is_none_or(|thread| thread == name);
    let mut lines: Vec<MergedHeadline> = db
        .query_all(
            format!(
                "SELECT t.name, t.id, h.id, h.line, h.ref, h.ts, h.until,
                        h.id <= COALESCE(c.seen_through_id, 0)
                   FROM threads t
                   JOIN thread_headlines h ON h.thread_id = t.id AND h.{LIVE}
                   LEFT JOIN headline_read_cursors c ON c.thread_id = t.id AND c.reader = ?2
                  WHERE t.project_id = ?1 AND t.status = 'active' AND t.parent_thread_id IS NULL"
            ),
            params![project_id.to_string(), OPERATOR_READER],
            |row| {
                Ok(MergedHeadline {
                    thread: row.text(0)?,
                    thread_id: row.text(1)?,
                    id: row.i64(2)?,
                    line: row.text(3)?,
                    link: row.text(4)?,
                    ts: row.text(5)?,
                    until: row.text(6)?,
                    seen: row.i64(7)? != 0,
                })
            },
        )
        .await
        .map_err(|error| format!("failed to read the project's headlines: {error}"))?;
    lines.retain(|line| wanted(&line.thread));
    let mut errors: Vec<String> = db
        .query_all(
            "SELECT t.name, t.id FROM threads t
              WHERE t.project_id = ?1 AND t.status = 'active' AND t.parent_thread_id IS NULL
                AND NOT EXISTS (SELECT 1 FROM thread_intent i WHERE i.thread_id = t.id AND i.id = 1)
              ORDER BY t.name",
            params![project_id.to_string()],
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| format!("failed to list the project's threads: {error}"))?
        .into_iter()
        .filter(|(name, _)| wanted(name))
        .map(|(name, id)| {
            let why = super::store_import::held_reason(&id)
                .unwrap_or_else(|| "it has no record in the database".to_string());
            format!("{name}: its headlines are not in the database yet: {why}")
        })
        .collect();
    errors.dedup();
    if filter.unseen_only {
        lines.retain(|line| !line.seen);
    }
    lines.sort_by(|a, b| {
        a.seen
            .cmp(&b.seen)
            .then_with(|| b.ts.cmp(&a.ts))
            .then_with(|| a.thread.cmp(&b.thread))
            .then_with(|| b.id.cmp(&a.id))
    });
    let total = lines.len();
    let unseen = lines.iter().filter(|line| !line.seen).count();
    if let Some(limit) = filter.limit {
        lines.truncate(limit);
    }
    Ok(MergedHeadlines {
        lines,
        total,
        unseen,
        errors,
    })
}

pub use cairn_common::headlines::HeadlineAbout;

pub fn about(
    index: &HashMap<String, HeadlineAbout>,
    project_key: &str,
    uris: &[&str],
) -> Option<HeadlineAbout> {
    uris.iter()
        .find_map(|uri| index.get(&cairn_uri::canonicalize_uri_identity(uri)))
        .or_else(|| {
            uris.iter().find_map(|uri| {
                let number = cairn_uri::parse_uri(uri)?.issue_number()?;
                index.get(&cairn_uri::build_issue_uri(project_key, number))
            })
        })
        .cloned()
}

pub async fn by_ref(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
) -> Result<HashMap<String, HeadlineAbout>, String> {
    let merged = merged(db, project_id, &HeadlineFilter::default()).await?;
    for error in &merged.errors {
        log::warn!("headlines for {project_key} missing a thread: {error}");
    }
    let mut newest: HashMap<String, (String, HeadlineAbout)> = HashMap::new();
    for mut line in merged.lines {
        line.link = cairn_uri::canonicalize_uri_identity(&line.link);
        if newest.get(&line.link).is_some_and(|(ts, _)| *ts >= line.ts) {
            continue;
        }
        let root = format!(
            "{}/db",
            cairn_uri::build_thread_uri(project_key, &cairn_uri::ThreadHome::top(&line.thread))
        );
        let about = HeadlineAbout {
            uri: cairn_uri::build_db_row_uri(&root, "headlines", &line.id.to_string()),
            line: line.line,
        };
        newest.insert(line.link, (line.ts, about));
    }
    Ok(newest
        .into_iter()
        .map(|(link, (_, about))| (link, about))
        .collect())
}

pub async fn arm_expiries(db: &LocalDb) {
    let threads = db
        .query_all(
            format!(
                "SELECT t.id, t.project_id,
                        (SELECT MIN(h.until) FROM thread_headlines h
                          WHERE h.thread_id = t.id AND h.{LIVE})
                   FROM threads t WHERE t.status = 'active'"
            ),
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.opt_text(2)?)),
        )
        .await;
    let threads = match threads {
        Ok(threads) => threads,
        Err(error) => {
            log::warn!("headline expiries could not be armed at boot: {error}");
            return;
        }
    };
    let mut projects = std::collections::BTreeSet::new();
    for (thread_id, project_id, until) in threads {
        arm(&thread_id, &project_id, until.as_deref());
        projects.insert(project_id);
    }
    crate::execution::gates::sweep::notify_gate_evidence_changed();
    for project_id in &projects {
        crate::orchestrator::stored_status_announcements::announce(
            cairn_db::stored_status::projection::OPERATOR_NOTIFICATIONS,
            project_id,
        );
    }
}

static NEXT_EXPIRY: std::sync::Mutex<std::collections::BTreeMap<String, (String, i64)>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

#[doc(hidden)]
pub fn next_expiry(
) -> std::sync::MutexGuard<'static, std::collections::BTreeMap<String, (String, i64)>> {
    NEXT_EXPIRY
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn arm(thread_id: &str, project_id: &str, until: Option<&str>) {
    let at = until
        .and_then(|until| chrono::DateTime::parse_from_rfc3339(until).ok())
        .map(|until| until.timestamp());
    let mut armed = next_expiry();
    match at {
        Some(at) => {
            armed.insert(thread_id.to_string(), (project_id.to_string(), at));
        }
        None => {
            armed.remove(thread_id);
        }
    }
}

pub(crate) async fn rearm_thread(db: &LocalDb, thread_id: &str, project_id: &str) {
    let earliest = db
        .query_opt_text(
            format!("SELECT MIN(until) FROM thread_headlines WHERE thread_id = ?1 AND {LIVE}"),
            (thread_id.to_string(),),
        )
        .await
        .ok()
        .flatten();
    arm(thread_id, project_id, earliest.as_deref());
    crate::execution::gates::sweep::notify_gate_evidence_changed();
}

pub(crate) fn next_expiry_after(now: i64) -> Option<i64> {
    next_expiry()
        .values()
        .map(|(_, at)| *at)
        .filter(|at| *at > now)
        .min()
}

pub(crate) async fn announce_expired(db: &LocalDb, now: i64) {
    let due: Vec<(String, String)> = next_expiry()
        .iter()
        .filter(|(_, (_, at))| *at <= now)
        .map(|(thread, (project, _))| (thread.clone(), project.clone()))
        .collect();
    let projects: std::collections::BTreeSet<&str> =
        due.iter().map(|(_, project)| project.as_str()).collect();
    for project_id in projects {
        crate::orchestrator::stored_status_announcements::announce(
            HEADLINES_PROJECTION,
            project_id,
        );
    }
    for (thread_id, project_id) in &due {
        rearm_thread(db, thread_id, project_id).await;
    }
}
