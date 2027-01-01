use super::super::build_failure;
use cairn_common::adjustment::Adjustment;
use cairn_common::contract::ChangeItem;
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::values::ResourceMutationResult;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_core_base::threads::db_store::{
    RowAction, RowKey, RowTarget, WriteScope, WriteStatement,
};
use cairn_core_base::threads::headlines;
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

// WHY: the thread store's insert trigger holds this cap but cannot see the reader's cursor,
// so read lines are retired here, in the insert's transaction.
const LIVE_CAP: usize = 10;

const TABLE: &str = "headlines";

const NOW_SQL: &str = "strftime('%Y-%m-%dT%H:%M:%SZ','now')";

fn retired_to_make_room(reader: &headlines::HeadlineReader) -> &'static str {
    match reader {
        headlines::HeadlineReader::Operator => "at most 10 headlines are live, so the oldest line the operator has already read gave way; patch its until to a later time to bring it back once another is retired",
        headlines::HeadlineReader::Parent { .. } => "at most 10 headlines are live, so the oldest line your parent has already read gave way; patch its until to a later time to bring it back once another is retired",
    }
}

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

async fn live_lines(db: &LocalDb, thread_id: &str) -> Result<Vec<LiveLine>, String> {
    db.query_all(
        format!(
            "SELECT id, line FROM thread_headlines
                  WHERE thread_id = ?1 AND until > {NOW_SQL} ORDER BY id"
        ),
        (thread_id.to_string(),),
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

#[derive(Default)]
pub(super) struct Room {
    pub statements: Vec<WriteStatement>,
    pub adjustments: Vec<Adjustment>,
}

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
    let live = live_lines(main, &scope.thread_id).await?;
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
    Ok(cairn_uri::build_thread_uri(
        project,
        &cairn_uri::ThreadHome::top(name),
    ))
}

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

pub(super) fn retired_line(stamp: &str) -> String {
    format!("Retired: until set to {stamp}, now, so the line no longer counts as live.")
}

pub(super) async fn still_live(
    db: &LocalDb,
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
    let was_live = db
        .query_opt_i64(
            format!(
                "SELECT until > {NOW_SQL} FROM thread_headlines WHERE thread_id = ?1 AND id = ?2"
            ),
            cairn_db::turso::params![thread_id.to_string(), id],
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
