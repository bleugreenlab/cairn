//! The write side of thread headlines on the resource surface.
//!
//! The `seen` patch on `cairn://p/{project}/headlines` is refused here to every
//! caller. Moving the operator's read cursor says what he has been shown, so it
//! is his alone. A resource write carries no verified operator credential, and
//! a request with no run identity is indistinguishable from an agent shell that
//! dropped its own, so, as with tenet verdicts, the desktop's authenticated
//! invoke path is the one writer: it calls
//! [`cairn_core::threads::headlines::mark_seen`] with the principal it verified.
//!
//! A child thread's headlines are read by its parent, not the operator (tenet
//! 1510), and `{seen:{through:N}}` patched on the child's own `db/headlines`
//! is that parent's acknowledgement ([`parent_seen`]). Only the parent moves
//! it, and it moves only the parent's cursor: the operator opening the child
//! moves his own, and neither ever moves the other.
//!
//! A thread's own row writes to its `headlines` table get three things the
//! generic row grammar does not give other tables:
//!
//! - An insert past the live cap retires the oldest line its reader (the
//!   operator, or a child's parent) has already read ([`make_room`]), in the
//!   same transaction as the insert, and says so. The cap itself is the
//!   store's insert trigger (thread migrations 0006 and 0008), which cannot
//!   see the reader's cursor in the main database; this is the path that can.
//! - `{retire:true}` on a row patch sets `until` to now ([`take_retire`]), so
//!   retiring needs no clock reading from the agent.
//! - A patch leaving `until` in the future says the row is live and for how
//!   long ([`still_live`]), so a mistimed retirement shows in its own reply.

use super::super::build_failure;
use cairn_common::adjustment::Adjustment;
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_core::threads::db_store::{RowAction, RowKey, RowTarget, WriteScope, WriteStatement};
use cairn_core::threads::headlines;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::Value;
use cairn_uri::CairnResource;

pub(super) fn dispatch(
    index: usize,
    item: &ChangeItem,
    resource: &CairnResource,
) -> ResourceMutationResult<Option<String>> {
    match (resource, item.mode) {
        (CairnResource::ProjectHeadlines { .. }, ChangeMode::Patch) => {
            Err(build_failure(index, item, headlines::OPERATOR_ONLY_REFUSAL))
        }
        _ => Ok(None),
    }
}

/// The most live headlines a thread holds; the store's insert trigger holds
/// the same number.
const LIVE_CAP: usize = 10;

const TABLE: &str = "headlines";

/// The store's clock to the second, in the shape `until` is compared in.
const NOW_SQL: &str = "strftime('%Y-%m-%dT%H:%M:%SZ','now')";

/// Why a line gave way, one fixed phrase per reader.
fn retired_to_make_room(reader: &headlines::HeadlineReader) -> &'static str {
    match reader {
        headlines::HeadlineReader::Operator => "at most 10 headlines are live, so the oldest line the operator has already read gave way; patch its until to a later time to bring it back once another is retired",
        headlines::HeadlineReader::Parent { .. } => "at most 10 headlines are live, so the oldest line your parent has already read gave way; patch its until to a later time to bring it back once another is retired",
    }
}

/// How much of a line a reply quotes to name it.
const FIRST_WORDS: usize = 60;

pub(super) fn is_headlines(table: &str) -> bool {
    table.eq_ignore_ascii_case(TABLE)
}

fn now_stamp() -> String {
    chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

fn row_uri(scope: &WriteScope, id: i64) -> String {
    cairn_uri::build_db_row_uri(&scope.db_root(), TABLE, &id.to_string())
}

fn first_words(line: &str) -> String {
    crate::db_rows::shorten_at_word(line, FIRST_WORDS)
}

struct LiveLine {
    id: i64,
    line: String,
}

/// The thread's live lines, oldest first.
async fn live_lines(thread_id: &str) -> Result<Vec<LiveLine>, String> {
    cairn_core_base::threads::store::open(thread_id)
        .await?
        .query_all(
            format!("SELECT id, line FROM headlines WHERE until > {NOW_SQL} ORDER BY id"),
            (),
            |row| {
                Ok(LiveLine {
                    id: row.i64(0)?,
                    line: row.text(1)?,
                })
            },
        )
        .await
        .map_err(|error| {
            format!(
                "failed to read the live headlines: {}",
                cairn_core_base::threads::store::sanitize_error(error)
            )
        })
}

/// What adding lines past the cap takes: the retirements to run before the
/// insert, in its transaction, and the `Adjusted:` line naming each.
#[derive(Default)]
pub(super) struct Room {
    pub statements: Vec<WriteStatement>,
    pub adjustments: Vec<Adjustment>,
}

/// Make room for `adding` new headlines in `scope`'s thread.
///
/// Under the cap this is nothing. Past it, the oldest live lines the thread's
/// reader has read (id at or below its cursor) are retired, one per line over.
/// The reader is the operator for a top-level thread and the parent for a
/// child: never the operator's cursor for a child, whose lines he is not the
/// audience of. When too few have been read the append is refused naming the
/// oldest line it would otherwise have had to retire: whether to drop a line
/// the reader has not seen is the thread's call.
pub(super) async fn make_room(
    main: &LocalDb,
    scope: &WriteScope,
    adding: usize,
) -> Result<Room, String> {
    let mut room = Room::default();
    if adding == 0 {
        return Ok(room);
    }
    if adding > LIVE_CAP {
        return Err(format!(
            "at most {LIVE_CAP} headlines are live, so an append of {adding} cannot fit; append the {LIVE_CAP} that matter most"
        ));
    }
    let live = live_lines(&scope.thread_id).await?;
    let excess = (live.len() + adding).saturating_sub(LIVE_CAP);
    let Some(oldest) = live.first().filter(|_| excess > 0) else {
        return Ok(room);
    };
    let cursor = headlines::reporting_cursor(main, &scope.thread_id).await?;
    let through = cursor.seen_through();
    let noun = cursor.reader.noun();
    let read: Vec<&LiveLine> = live.iter().filter(|line| line.id <= through).collect();
    if read.len() < excess {
        let reader = cursor.read_through_line(chrono::Utc::now().timestamp());
        let live_count = live.len();
        let unread = live_count - read.len();
        let oldest_unread = live.iter().find(|line| line.id > through).unwrap_or(oldest);
        let retire = format!("patch {} {{retire:true}}", row_uri(scope, oldest_unread.id));
        return Err(if read.is_empty() {
            format!(
                "{live_count} headlines are live and all {live_count} are unread ({reader}), so none was retired to make room: retiring a line {noun} has not seen is your decision. The oldest is {} \"{}\"; retire it or another with {retire}, then append again.",
                row_uri(scope, oldest_unread.id),
                first_words(&oldest_unread.line),
            )
        } else {
            format!(
                "{live_count} headlines are live and {unread} of them unread ({reader}); adding {adding} needs {excess} retired, and retiring a line {noun} has not seen is your decision. The oldest unread is {} \"{}\"; retire it with {retire}, or append fewer.",
                row_uri(scope, oldest_unread.id),
                first_words(&oldest_unread.line),
            )
        });
    }
    for line in read.into_iter().take(excess) {
        room.statements.push(WriteStatement {
            sql: format!("UPDATE headlines SET \"until\" = {NOW_SQL} WHERE id = ?1"),
            params: vec![Value::Integer(line.id)],
            row: Some(RowTarget {
                table: TABLE.to_string(),
                action: RowAction::Update,
                key: RowKey::Known(line.id.to_string()),
                position: None,
            }),
        });
        room.adjustments.push(Adjustment::new(
            "payload",
            format!("a headline past the {LIVE_CAP} live"),
            format!(
                "inserted after retiring {} \"{}\" (its until set to now), which {noun} has read",
                row_uri(scope, line.id),
                first_words(&line.line)
            ),
            retired_to_make_room(&cursor.reader),
        ));
    }
    Ok(room)
}

/// `payload.seen`'s headline id: `{seen:{through:N}}` and nothing beside it.
fn seen_through(payload: &serde_json::Map<String, serde_json::Value>) -> Result<i64, String> {
    const SHAPE: &str = "payload is {seen:{through:N}}, N the newest headline id you have read";
    if let Some(other) = payload.keys().find(|key| key.as_str() != "seen") {
        return Err(format!(
            "{SHAPE}; {other} cannot ride with it (to change rows, patch a row URI or use where=)"
        ));
    }
    let seen = payload
        .get("seen")
        .and_then(serde_json::Value::as_object)
        .ok_or_else(|| SHAPE.to_string())?;
    if seen.len() != 1 {
        return Err(SHAPE.to_string());
    }
    seen.get("through")
        .and_then(serde_json::Value::as_i64)
        .filter(|through| *through >= 1)
        .ok_or_else(|| SHAPE.to_string())
}

/// A parent marks its child's headlines read: `{seen:{through:N}}` on the
/// child's `db/headlines` (tenet 1510). The child's seed then says "Parent has
/// read through #N", and the live cap retires only lines the parent has read.
///
/// Authorized to the child's current parent alone, by the thread its run acts
/// in (its session, a task it spawned, a service call it delegated), never by
/// anything the request says. A top-level thread's headlines are the
/// operator's to mark, which his app does; the operator's reading of a child
/// moves only his own cursor, so he is refused here too rather than move the
/// parent's.
pub(super) async fn parent_seen(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project: &str,
    home: &cairn_uri::ThreadHome,
    payload: &serde_json::Map<String, serde_json::Value>,
    dry_run: bool,
) -> Result<String, String> {
    let through = seen_through(payload)?;
    let child_uri = cairn_uri::build_thread_uri(project, home);
    let (db, _) = super::threads::project_id(orch, project).await?;
    let child_id = cairn_core_base::threads::address::thread_id_by_home(&db, project, home)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("{child_uri} not found"))?;
    // The parent is the child's row's, not the address's: an address the
    // child was once reached by can name a thread it no longer reports to.
    let parent_id = match headlines::reporting_cursor(&db, &child_id).await?.reader {
        headlines::HeadlineReader::Parent { parent_thread_id } => parent_thread_id,
        headlines::HeadlineReader::Operator => {
            return Err(format!(
                "{child_uri} is a top-level thread, so its headlines are the operator's to mark read, which his app does as they come on screen. {{seen:{{through:N}}}} on db/headlines is a parent's acknowledgement of its child thread's lines"
            ));
        }
    };
    let parent_uri = top_level_thread_uri(&db, project, &parent_id).await?;
    match super::threads::acting_thread(orch, request, project).await {
        Some((acting, _)) if acting == parent_id => {}
        acting => {
            let acts_for = match acting {
                Some((_, name)) => format!("this write acts for {name}"),
                None => "this write acts for no thread".to_string(),
            };
            return Err(format!(
                "only {parent_uri}, the reader {child_uri}'s headlines are written for, marks them read (from its session or a task it spawned); {acts_for}. The operator's reading of {child_uri} moves only his own cursor."
            ));
        }
    }
    let lines = format!("{child_uri}/db/headlines");
    if dry_run {
        return Ok(format!(
            "Would mark {lines} read through #{through} for {parent_uri}"
        ));
    }
    let outcome = headlines::mark_parent_seen(
        &db,
        &child_id,
        &parent_id,
        through,
        chrono::Utc::now().timestamp(),
    )
    .await?;
    Ok(match (outcome.moved, outcome.cursor) {
        (true, Some(cursor)) => format!(
            "Marked {lines} read through #{} for {parent_uri}; the child's seed now says so, and lines after it are unread. The operator's own reading of it did not move.",
            cursor.seen_through_id
        ),
        (false, Some(cursor)) => format!(
            "{parent_uri} had already read {lines} through #{}; nothing moved.",
            cursor.seen_through_id
        ),
        (_, None) => format!("{child_uri} has written no headlines yet; nothing was marked."),
    })
}

/// The address of `thread_id`, a child's parent. A parent is always top-level
/// (a child thread has no children of its own), so its name is its address.
async fn top_level_thread_uri(
    db: &LocalDb,
    project: &str,
    thread_id: &str,
) -> Result<String, String> {
    let name = db
        .query_opt_text(
            "SELECT name FROM threads WHERE id = ?1",
            (thread_id.to_string(),),
        )
        .await
        .map_err(|error| format!("failed to read the parent thread: {error}"))?
        .ok_or_else(|| format!("parent thread {thread_id} not found"))?;
    Ok(format!("cairn://p/{project}/{name}"))
}

/// Turn `{retire:true}` in a headline row patch into `until` set to now,
/// returning the stamp written. `None` when the patch does not retire.
///
/// Only this key on this table means now: a text column may legitimately hold
/// the word, so no value is read as a clock anywhere else.
pub(super) fn take_retire(
    payload: &mut serde_json::Map<String, serde_json::Value>,
) -> Result<Option<String>, String> {
    let Some(retire) = payload.remove("retire") else {
        return Ok(None);
    };
    if retire != serde_json::Value::Bool(true) {
        return Err(format!(
            "retire takes true: {{retire:true}} sets this headline's until to now; got {retire}. To keep the line live, patch until to a later time instead"
        ));
    }
    if payload.contains_key("until") {
        return Err(
            "retire sets until to now, so it cannot go beside an until of its own; send one of them"
                .to_string(),
        );
    }
    let stamp = now_stamp();
    payload.insert(
        "until".to_string(),
        serde_json::Value::String(stamp.clone()),
    );
    Ok(Some(stamp))
}

/// The reply line for a retirement by `{retire:true}`.
pub(super) fn retired_line(stamp: &str) -> String {
    format!("Retired: until set to {stamp}, now, so the line no longer counts as live.")
}

/// When a patch of headline `pk` writes an `until` still in the future, the
/// line saying the row is live and for how long. Read before the write, so it
/// can say whether the row was live already.
pub(super) async fn still_live(
    thread_id: &str,
    row_uri: &str,
    pk: &str,
    columns: &[(String, Value)],
) -> Option<String> {
    let until = columns.iter().find_map(|(name, value)| match value {
        Value::Text(text) if name.eq_ignore_ascii_case("until") => Some(text.as_str()),
        _ => None,
    })?;
    let at = chrono::DateTime::parse_from_rfc3339(until).ok()?;
    let seconds = at.timestamp() - chrono::Utc::now().timestamp();
    if seconds <= 0 {
        return None;
    }
    let id: i64 = pk.parse().ok()?;
    let was_live = cairn_core_base::threads::store::open(thread_id)
        .await
        .ok()?
        .query_opt_i64(
            format!("SELECT until > {NOW_SQL} FROM headlines WHERE id = ?1"),
            cairn_db::turso::params![id],
        )
        .await
        .ok()
        .flatten()
        .unwrap_or(0)
        != 0;
    let minutes = (seconds + 59) / 60;
    let span = if minutes == 1 {
        "1 minute".to_string()
    } else {
        format!("{minutes} minutes")
    };
    let state = if was_live { "still live" } else { "live again" };
    Some(format!(
        "{row_uri} is {state} until {until}, {span} from now; to retire it, patch {{retire:true}}."
    ))
}
