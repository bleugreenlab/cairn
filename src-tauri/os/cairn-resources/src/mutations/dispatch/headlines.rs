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
//! A thread's own row writes to its `headlines` table get three things the
//! generic row grammar does not give other tables:
//!
//! - An insert past the live cap retires the oldest line the operator has
//!   already read ([`make_room`]), in the same transaction as the insert, and
//!   says so. The cap itself is the store's insert trigger (thread migrations
//!   0006 and 0008), which cannot see the operator's cursor in the main
//!   database; this is the path that can.
//! - `{retire:true}` on a row patch sets `until` to now ([`take_retire`]), so
//!   retiring needs no clock reading from the agent.
//! - A patch leaving `until` in the future says the row is live and for how
//!   long ([`still_live`]), so a mistimed retirement shows in its own reply.

use super::super::build_failure;
use cairn_common::adjustment::Adjustment;
use cairn_core::internal::mcp::types::{ChangeItem, ChangeMode};
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_core::internal::storage::{LocalDb, RowExt};
use cairn_core::threads::db_store::{
    self, RowAction, RowKey, RowTarget, WriteScope, WriteStatement,
};
use cairn_core::threads::headlines;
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

const RETIRED_TO_MAKE_ROOM: &str = "at most 10 headlines are live, so the oldest line the operator has already read gave way; patch its until to a later time to bring it back once another is retired";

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
    db_store::open(thread_id)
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
                db_store::sanitize_error(error)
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
/// Under the cap this is nothing. Past it, the oldest live lines the operator
/// has read (id at or below his cursor) are retired, one per line over. When
/// too few have been read the append is refused naming the oldest line it
/// would otherwise have had to retire: whether to drop a line he has not seen
/// is the thread's call.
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
    let cursor = headlines::cursor(main, &scope.thread_id).await?;
    let through = cursor.as_ref().map_or(0, |cursor| cursor.seen_through_id);
    let read: Vec<&LiveLine> = live.iter().filter(|line| line.id <= through).collect();
    if read.len() < excess {
        let reader = headlines::read_through_line(cursor.as_ref(), chrono::Utc::now().timestamp());
        let live_count = live.len();
        let unread = live_count - read.len();
        let oldest_unread = live.iter().find(|line| line.id > through).unwrap_or(oldest);
        let retire = format!("patch {} {{retire:true}}", row_uri(scope, oldest_unread.id));
        return Err(if read.is_empty() {
            format!(
                "{live_count} headlines are live and all {live_count} are unread ({reader}), so none was retired to make room: retiring a line the operator has not seen is your decision. The oldest is {} \"{}\"; retire it or another with {retire}, then append again.",
                row_uri(scope, oldest_unread.id),
                first_words(&oldest_unread.line),
            )
        } else {
            format!(
                "{live_count} headlines are live and {unread} of them unread ({reader}); adding {adding} needs {excess} retired, and retiring a line the operator has not seen is your decision. The oldest unread is {} \"{}\"; retire it with {retire}, or append fewer.",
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
                "inserted after retiring {} \"{}\" (its until set to now), which the operator has read",
                row_uri(scope, line.id),
                first_words(&line.line)
            ),
            RETIRED_TO_MAKE_ROOM,
        ));
    }
    Ok(room)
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
    let was_live = db_store::open(thread_id)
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
