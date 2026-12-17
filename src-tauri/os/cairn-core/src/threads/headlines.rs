//! The reader's side of thread headlines: how far a thread's reader has read
//! its `headlines`, and the merged view across a project's threads that
//! `cairn://p/{project}/headlines` renders.
//!
//! A top-level thread's headlines are read by the operator (his cursor is
//! `headline_read_cursors`); a child thread's by its parent (tenet 1510; the
//! parent's cursor is `parent_headline_cursors`). [`reporting_cursor`] is the
//! one place that says which reader a thread has, and every reader-facing
//! line (the seed, the root read, the live cap's retirement) reads through it.
//! The two cursors never move each other.
//!
//! The lines themselves stay in each thread's own store (thread migration
//! 0006). The merged read opens every active thread's store through the
//! per-path cache and reads its live lines; there is no main-database copy of
//! them, because a second write could not join the thread's own transaction.
//!
//! The cursor is per reader, not per device, and only the operator moves it:
//! [`mark_seen`] refuses an agent or external principal, and the resource
//! surface refuses every caller, since a resource write carries no verified
//! operator credential. The desktop's authenticated invoke path is the one
//! writer, as it is for tenet verdicts.

use std::collections::HashMap;

use cairn_common::identity::PrincipalRef;
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::params;
use serde::Serialize;

use cairn_core_base::storage::{LocalDb, RowExt};

/// The reader key the cursor is stored under: the literal the system already
/// attributes operator authorship to, until an operator principal id exists.
pub const OPERATOR_READER: &str = "operator";

/// The refusal for anything but the operator moving the cursor.
pub const OPERATOR_ONLY_REFUSAL: &str = "marking headlines seen is the operator's: his app moves the cursor as the lines come on screen, never an agent. A thread reads how far he has read in its seed's Headlines section and on its overview";

/// The projection a `db-change` announces when the merged view may have moved:
/// a thread wrote its `headlines` table, or the operator's cursor advanced.
pub const HEADLINES_PROJECTION: &str = "headlines";

/// The live-line predicate, against the store's own clock as the insert cap is.
const LIVE: &str = "until > strftime('%Y-%m-%dT%H:%M:%SZ','now')";

/// Where an advance came from. Kept for diagnosis only: the cursor is one per
/// reader whichever screen moved it.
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

/// How far the operator has read one thread's headlines.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HeadlineCursor {
    /// The highest headline id he has been shown; a greater id is new.
    pub seen_through_id: i64,
    /// When the cursor last moved, epoch seconds.
    pub seen_at: i64,
    pub seen_on: Option<String>,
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
    })
}

const CURSOR_SQL: &str = "SELECT seen_through_id, seen_at, seen_on FROM headline_read_cursors
                          WHERE reader = ?1 AND thread_id = ?2";

/// The operator's cursor on one thread, or `None` if he has never read it.
pub async fn cursor(db: &LocalDb, thread_id: &str) -> Result<Option<HeadlineCursor>, String> {
    db.query_opt(
        CURSOR_SQL,
        params![OPERATOR_READER, thread_id.to_string()],
        cursor_row,
    )
    .await
    .map_err(|error| format!("failed to read the headline cursor: {error}"))
}

/// [`cursor`] on a connection a caller already holds.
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

/// Who reads a thread's headlines: the operator a top-level thread's, its
/// parent a child thread's (tenet 1510).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeadlineReader {
    Operator,
    Parent { parent_thread_id: String },
}

impl HeadlineReader {
    /// How a reply to the thread names its reader.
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

/// A thread's reader and how far that reader has read its headlines.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReaderCursor {
    pub reader: HeadlineReader,
    pub cursor: Option<HeadlineCursor>,
}

impl ReaderCursor {
    /// The operator, who has never read: a thread with no record of a reader.
    pub fn operator_unread() -> Self {
        Self {
            reader: HeadlineReader::Operator,
            cursor: None,
        }
    }

    /// The highest id the reader has been shown, 0 if none.
    pub fn seen_through(&self) -> i64 {
        self.cursor
            .as_ref()
            .map_or(0, |cursor| cursor.seen_through_id)
    }

    pub fn has_seen(&self, id: i64) -> bool {
        id <= self.seen_through()
    }

    /// The one line a thread reads about its reader: how far it has read, and
    /// how long ago, or that it never has.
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

const PARENT_CURSOR_SQL: &str = "SELECT seen_through_id, seen_at, NULL FROM parent_headline_cursors
                                 WHERE child_thread_id = ?1 AND parent_thread_id = ?2";

/// How far `parent_thread_id` has read child `child_thread_id`'s headlines,
/// or `None` if it never has.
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

/// [`parent_cursor`] on a connection a caller already holds.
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

/// `thread_id`'s reader and that reader's cursor: the operator's for a
/// top-level thread, its current parent's for a child.
pub async fn reporting_cursor(db: &LocalDb, thread_id: &str) -> Result<ReaderCursor, String> {
    let thread_id = thread_id.to_string();
    db.read(move |conn| {
        let thread_id = thread_id.clone();
        Box::pin(async move { Ok(reporting_cursor_conn(conn, &thread_id).await) })
    })
    .await
    .map_err(|error| format!("failed to read the headline reader: {error}"))?
}

/// [`reporting_cursor`] on a connection a caller already holds.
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

/// What [`mark_seen`] did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SeenOutcome {
    /// Whether the cursor moved. An advance to or behind where it stands, or
    /// onto a thread with no headlines, moves nothing.
    pub moved: bool,
    /// The cursor after the write, if the thread has one.
    pub cursor: Option<HeadlineCursor>,
}

/// Advance the operator's cursor on `thread_id` through headline `through`.
///
/// Monotonic: the stored id is the larger of the old and the new, so a stale
/// pane or a second screen cannot walk it back. Clamped: `through` past the
/// thread's newest headline is cut to that id, so the cursor never claims a
/// line that has not been written yet (ids only grow, so it would otherwise
/// mark that future line seen).
pub async fn mark_seen(
    db: &LocalDb,
    principal: &PrincipalRef,
    thread_id: &str,
    through: i64,
    on: Option<SeenOn>,
    now: i64,
) -> Result<SeenOutcome, String> {
    match principal {
        PrincipalRef::Human { .. } | PrincipalRef::Machine { .. } => {}
        PrincipalRef::Agent { .. } | PrincipalRef::External { .. } => {
            return Err(OPERATOR_ONLY_REFUSAL.to_string())
        }
    }
    let through = clamp_through(thread_id, through).await?;
    if through < 1 {
        return Ok(SeenOutcome {
            moved: false,
            cursor: cursor(db, thread_id).await?,
        });
    }
    let (thread, on) = (thread_id.to_string(), on.map(SeenOn::as_str));
    let moved = db
        .write(move |conn| {
            let thread = thread.clone();
            Box::pin(async move {
                let changed = conn
                    .execute(
                        "INSERT INTO headline_read_cursors
                                (reader, thread_id, seen_through_id, seen_at, seen_on)
                         SELECT ?1, ?2, ?3, ?4, ?5
                          WHERE EXISTS (SELECT 1 FROM threads WHERE id = ?2)
                         ON CONFLICT(thread_id, reader) DO UPDATE SET
                                seen_through_id = MAX(
                                    headline_read_cursors.seen_through_id,
                                    excluded.seen_through_id
                                ),
                                seen_at = excluded.seen_at,
                                seen_on = excluded.seen_on
                         WHERE excluded.seen_through_id > headline_read_cursors.seen_through_id",
                        params![OPERATOR_READER, thread.as_str(), through, now, on],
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

/// `through` cut to `thread_id`'s newest headline id, so a cursor never claims
/// a line not yet written (ids only grow, so it would otherwise mark that
/// future line read). 0 when the thread has none.
async fn clamp_through(thread_id: &str, through: i64) -> Result<i64, String> {
    if through < 1 {
        return Err(format!(
            "seen.through must be a headline id (1 or more), not {through}"
        ));
    }
    let newest = match cairn_core_base::threads::store::open_existing(thread_id).await? {
        Some(store) => store
            .query_opt_i64("SELECT MAX(id) FROM headlines", ())
            .await
            .map_err(|error| format!("failed to read the thread's headlines: {error}"))?
            .unwrap_or(0),
        None => 0,
    };
    Ok(through.min(newest))
}

/// Advance parent `parent_thread_id`'s cursor on child `child_thread_id`'s
/// headlines through headline `through`: monotonic and clamped as
/// [`mark_seen`] is. The caller has established that the acting principal is
/// that parent; the write itself also requires the child to report to it now,
/// so a cursor is never written for a pair that is not a reporting line. It
/// never touches the operator's cursor.
pub async fn mark_parent_seen(
    db: &LocalDb,
    child_thread_id: &str,
    parent_thread_id: &str,
    through: i64,
    now: i64,
) -> Result<SeenOutcome, String> {
    let through = clamp_through(child_thread_id, through).await?;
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

/// One live line in the merged view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MergedHeadline {
    /// The thread's name, as its URI carries it.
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

/// Which lines a merged read returns.
#[derive(Debug, Clone, Default)]
pub struct HeadlineFilter {
    /// One thread, by name.
    pub thread: Option<String>,
    /// New lines only.
    pub unseen_only: bool,
    pub limit: Option<usize>,
}

/// The merged headlines of a project's active threads.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MergedHeadlines {
    /// New lines first, newest first; then seen lines, newest first.
    pub lines: Vec<MergedHeadline>,
    /// Every line the filter matched, before `limit`.
    pub total: usize,
    /// How many of those are new.
    pub unseen: usize,
    /// Threads whose store could not be read, each with why. Their lines are
    /// missing from `lines`, not hidden.
    pub errors: Vec<String>,
}

/// Read the live headlines of every active thread in `project_id`, marked
/// against the operator's cursors.
pub async fn merged(
    db: &LocalDb,
    project_id: &str,
    filter: &HeadlineFilter,
) -> Result<MergedHeadlines, String> {
    merged_from(db, project_id, filter, StoreOpen::Any).await
}

/// Which thread stores a merged read may use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StoreOpen {
    /// Open any store, paying a first open's log replay if it comes to that.
    Any,
    /// Only stores this process already holds open. A store boot has not
    /// warmed yet contributes no lines until it has.
    Warm,
}

async fn merged_from(
    db: &LocalDb,
    project_id: &str,
    filter: &HeadlineFilter,
    open: StoreOpen,
) -> Result<MergedHeadlines, String> {
    let threads: Vec<(String, String)> = db
        .query_all(
            // Top-level threads only: these are the operator's headlines, and a
            // child thread's headlines report to its parent (tenet 1510). Every
            // operator surface (the merged list and the by-reference
            // decoration) reads through here.
            "SELECT id, name FROM threads
              WHERE project_id = ?1 AND status = 'active' AND parent_thread_id IS NULL
              ORDER BY name",
            params![project_id.to_string()],
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| format!("failed to list the project's threads: {error}"))?
        .into_iter()
        .filter(|(_, name)| filter.thread.as_ref().is_none_or(|wanted| wanted == name))
        .collect();
    let cursors: HashMap<String, i64> = db
        .query_all(
            "SELECT c.thread_id, c.seen_through_id
               FROM threads t
               JOIN headline_read_cursors c ON c.reader = ?2 AND c.thread_id = t.id
              WHERE t.project_id = ?1",
            params![project_id.to_string(), OPERATOR_READER],
            |row| Ok((row.text(0)?, row.i64(1)?)),
        )
        .await
        .map_err(|error| format!("failed to read the headline cursors: {error}"))?
        .into_iter()
        .collect();

    let reads = threads.into_iter().map(|(thread_id, name)| async move {
        let lines = live_lines(&thread_id, open).await;
        (thread_id, name, lines)
    });
    let mut lines = Vec::new();
    let mut errors = Vec::new();
    for (thread_id, name, read) in futures_util::future::join_all(reads).await {
        let through = cursors.get(&thread_id).copied().unwrap_or(0);
        match read {
            Ok(rows) => {
                lines.extend(
                    rows.into_iter()
                        .map(|(id, line, link, ts, until)| MergedHeadline {
                            thread: name.clone(),
                            thread_id: thread_id.clone(),
                            id,
                            line,
                            link,
                            ts,
                            until,
                            seen: id <= through,
                        }),
                )
            }
            Err(error) => errors.push(format!("{name}: {error}")),
        }
    }
    if filter.unseen_only {
        lines.retain(|line| !line.seen);
    }
    // New before seen; within each, newest first. `ts` is ISO-8601 UTC, so it
    // orders as text; the thread and id break ties within one second.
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

/// The headline about the first of `uris` a line points at exactly, or else
/// about the issue the first of them that sits under one belongs to: the one
/// rule for which line rides on a notification entry or an operator request.
pub fn about(
    index: &HashMap<String, HeadlineAbout>,
    project_key: &str,
    uris: &[&str],
) -> Option<HeadlineAbout> {
    uris.iter()
        .find_map(|uri| index.get(*uri))
        .or_else(|| {
            uris.iter().find_map(|uri| {
                let number = cairn_uri::parse_uri(uri)?.issue_number()?;
                index.get(&cairn_uri::build_issue_uri(project_key, number))
            })
        })
        .cloned()
}

/// Every address a live headline in `project_id` points at, each with the
/// newest line about it. Seen lines count: having read a line once does not
/// make it any less the reason beside the button.
pub async fn by_ref(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
) -> Result<HashMap<String, HeadlineAbout>, String> {
    by_ref_from(db, project_id, project_key, StoreOpen::Any).await
}

/// [`by_ref`] from the stores already open, for a read that must never pay a
/// cold open: the notification center. Boot's warm-up announces the center
/// once every store is open, so a list read before then is refetched with its
/// lines.
pub async fn by_ref_warm(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
) -> Result<HashMap<String, HeadlineAbout>, String> {
    by_ref_from(db, project_id, project_key, StoreOpen::Warm).await
}

async fn by_ref_from(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    open: StoreOpen,
) -> Result<HashMap<String, HeadlineAbout>, String> {
    let merged = merged_from(db, project_id, &HeadlineFilter::default(), open).await?;
    for error in &merged.errors {
        log::warn!("headlines for {project_key} missing a thread: {error}");
    }
    let mut newest: HashMap<String, (String, HeadlineAbout)> = HashMap::new();
    for line in merged.lines {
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

/// Open every active thread's store into the per-path cache.
///
/// The first merged read in a process opens each store and replays its log,
/// which took 2.8 s over the cairn project's 28 threads; once cached the same
/// read takes about a millisecond. Home and the notification rebuild both make
/// that read, so boot pays it once in the background instead of the first
/// screen paying it in the foreground.
pub async fn warm_stores(dbs: Vec<std::sync::Arc<LocalDb>>) {
    let started = std::time::Instant::now();
    let mut opened = 0usize;
    let mut projects = std::collections::BTreeSet::new();
    for db in dbs {
        let threads = match db
            .query_all(
                "SELECT id, project_id FROM threads WHERE status = 'active'",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
        {
            Ok(threads) => threads,
            Err(error) => {
                log::warn!("headline store warm-up could not list threads: {error}");
                continue;
            }
        };
        for (id, project_id) in threads {
            match cairn_core_base::threads::store::open_existing(&id).await {
                Ok(Some(_)) => {
                    opened += 1;
                    // Boot computes each thread's next expiry from its store,
                    // which is the only record of it.
                    rearm_thread(&id, &project_id).await;
                    projects.insert(project_id);
                }
                Ok(None) => {}
                Err(error) => log::warn!("headline store warm-up skipped thread {id}: {error}"),
            }
        }
    }
    // A notification read before this point attached lines only from the
    // stores open then; now that every one is, its readers refetch.
    for project_id in &projects {
        crate::orchestrator::stored_status_announcements::announce(
            cairn_db::stored_status::projection::OPERATOR_NOTIFICATIONS,
            project_id,
        );
    }
    log::info!(
        "thread stores warmed for headlines; stores={opened}; duration_ms={}",
        started.elapsed().as_millis()
    );
}

/// Each thread's earliest live headline `until`, unix seconds, with its
/// project: when that line expires with no write to say so, the project's
/// headlines are announced so an open screen drops it. This is a schedule
/// derived from the stores, never a record of headlines: boot recomputes it
/// from the warmed stores and every headline write recomputes its thread's,
/// so a crash between a store's commit and its re-arm costs at most a late
/// drop that the read's own `until > now` filter already hides.
static NEXT_EXPIRY: std::sync::Mutex<std::collections::BTreeMap<String, (String, i64)>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

fn next_expiry() -> std::sync::MutexGuard<'static, std::collections::BTreeMap<String, (String, i64)>>
{
    NEXT_EXPIRY
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Recompute `thread_id`'s earliest live `until` from its store, and wake the
/// gate sweep, whose sleep bound carries it.
pub(crate) async fn rearm_thread(thread_id: &str, project_id: &str) {
    let earliest = match cairn_core_base::threads::store::open_existing(thread_id).await {
        Ok(Some(store)) => store
            .query_opt_text(format!("SELECT MIN(until) FROM headlines WHERE {LIVE}"), ())
            .await
            .ok()
            .flatten()
            .and_then(|until| chrono::DateTime::parse_from_rfc3339(&until).ok())
            .map(|until| until.timestamp()),
        _ => None,
    };
    {
        let mut armed = next_expiry();
        match earliest {
            Some(at) => {
                armed.insert(thread_id.to_string(), (project_id.to_string(), at));
            }
            None => {
                armed.remove(thread_id);
            }
        }
    }
    crate::execution::gates::sweep::notify_gate_evidence_changed();
}

/// The soonest headline expiry after `now`, which the gate sweep's sleep
/// bound includes.
pub(crate) fn next_expiry_after(now: i64) -> Option<i64> {
    next_expiry()
        .values()
        .map(|(_, at)| *at)
        .filter(|at| *at > now)
        .min()
}

/// Announce every project whose earliest live line has expired by `now`, then
/// re-arm those threads from their stores. Run by each gate sweep pass.
pub(crate) async fn announce_expired(now: i64) {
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
        rearm_thread(thread_id, project_id).await;
    }
}

type LiveRow = (i64, String, String, String, String);

/// One thread's live lines, or nothing if it has no store yet (or, reading
/// only warm stores, none open yet).
async fn live_lines(thread_id: &str, open: StoreOpen) -> Result<Vec<LiveRow>, String> {
    let store = match open {
        StoreOpen::Any => cairn_core_base::threads::store::open_existing(thread_id).await?,
        StoreOpen::Warm => cairn_core_base::threads::store::open_cached(thread_id).await,
    };
    let Some(store) = store else {
        return Ok(Vec::new());
    };
    store
        .query_all(
            format!("SELECT id, line, ref, ts, until FROM headlines WHERE {LIVE} ORDER BY id DESC"),
            (),
            |row| {
                Ok((
                    row.i64(0)?,
                    row.text(1)?,
                    row.text(2)?,
                    row.text(3)?,
                    row.text(4)?,
                ))
            },
        )
        .await
        .map_err(|error| format!("failed to read headlines: {error}"))
}

#[cfg(test)]
mod tests;
