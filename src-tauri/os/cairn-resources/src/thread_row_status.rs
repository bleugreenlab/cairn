use std::collections::{BTreeMap, BTreeSet};

use cairn_core::internal::resource_support::sql_rows::{equality_sql, match_values, TableShape};
use cairn_core::internal::resource_support::sql_values::enter_query_only;
use cairn_core::threads::namespace::SqlScope;
use cairn_core_base::threads::db_schema::quote_identifier;
use cairn_db::storage::address_lookup::{
    KeyStep, THREAD_HEADLINE_BY_ID, THREAD_INTENT_BY_ID, THREAD_JOURNAL_BY_ID,
};
use cairn_db::storage::{DbResult, LocalDb, TrackedConnection};
use cairn_db::turso::{Row, Value};
use cairn_uri::ThreadHome;
use chrono::{DateTime, Utc};

use super::db_rows::{closed_journal_kind, shorten_at_word};
use super::status::{label, resolve_threads, Status, UnavailableReason};

const QUOTED_CHARS: usize = 160;
const NO_DATE: &str = "no recorded date";

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct ThreadRowKey {
    thread: (String, Option<String>),
    table: String,
    pk: String,
}

impl ThreadRowKey {
    pub(super) fn new(home: &ThreadHome, table: &str, pk: String) -> Self {
        let (name, child) = home.parts();
        Self {
            thread: (name.to_owned(), child.map(str::to_owned)),
            table: table.to_ascii_lowercase(),
            pk,
        }
    }

    fn home(&self) -> ThreadHome {
        match &self.thread {
            (name, None) => ThreadHome::top(name),
            (parent, Some(child)) => ThreadHome::nested(parent, child),
        }
    }
}

enum Found {
    Settled(Status),
    Made { thread: String },
}

pub(super) async fn read(db: &LocalDb, inputs: Vec<(String, ThreadRowKey)>) -> Vec<Status> {
    let (projects, keys): (Vec<_>, Vec<_>) = inputs.into_iter().unzip();
    let wanted = keys.clone();
    let found = db
        .read(move |conn| Box::pin(read_starters(conn, projects, wanted, Utc::now())))
        .await;
    let found = match found {
        Ok(found) => found,
        Err(error) => {
            log::warn!("Thread row status lookup failed: {error}");
            return vec![Status::Failed; keys.len()];
        }
    };
    let mut statuses = vec![Status::Missing; keys.len()];
    let mut made = BTreeMap::<(String, String), Vec<usize>>::new();
    for (index, (found, key)) in found.into_iter().zip(&keys).enumerate() {
        match found {
            Found::Settled(status) => statuses[index] = status,
            Found::Made { thread } => made
                .entry((thread, key.table.clone()))
                .or_default()
                .push(index),
        }
    }
    for ((thread, table), indices) in made {
        let pks = indices.iter().map(|&i| keys[i].pk.clone()).collect();
        let group = db
            .read(move |conn| Box::pin(read_made_table(conn, thread, table, pks)))
            .await
            .unwrap_or_else(|error| {
                log::warn!("Status lookup failed for a thread's own table: {error}");
                vec![Status::Failed; indices.len()]
            });
        for (index, status) in indices.into_iter().zip(group) {
            statuses[index] = status;
        }
    }
    statuses
}

async fn read_starters(
    conn: &TrackedConnection,
    projects: Vec<String>,
    keys: Vec<ThreadRowKey>,
    now: DateTime<Utc>,
) -> DbResult<Vec<Found>> {
    let homes: Vec<_> = keys.iter().map(|key| Some(key.home())).collect();
    let threads = resolve_threads(conn, projects.into_iter().map(Some).collect(), &homes).await?;
    let intents = fetch(
        conn,
        &THREAD_INTENT_BY_ID,
        threads.iter().flatten().map(|thread| (thread.clone(), 1)),
        |row| intent_status(text(row, 1), text(row, 2), text(row, 3)),
    )
    .await?;
    let rows_of = |table: &str| {
        threads
            .iter()
            .zip(&keys)
            .filter(|(_, key)| key.table == table)
            .filter_map(|(thread, key)| Some((thread.clone()?, key.pk.parse().ok()?)))
            .collect::<Vec<(String, i64)>>()
    };
    let journal = fetch(conn, &THREAD_JOURNAL_BY_ID, rows_of("journal"), |row| {
        journal_status(
            text(row, 1),
            text(row, 2).unwrap_or("entry"),
            text(row, 3),
            text(row, 4),
            text(row, 5),
        )
    })
    .await?;
    let headlines = fetch(conn, &THREAD_HEADLINE_BY_ID, rows_of("headlines"), |row| {
        headline_status(text(row, 1), text(row, 2), text(row, 3), text(row, 4), now)
    })
    .await?;

    Ok(threads
        .into_iter()
        .zip(keys)
        .map(|(thread, key)| {
            let Some(thread) = thread else {
                return Found::Settled(Status::Missing);
            };
            if cairn_db::storage::names_protected_table(&key.table).is_some() {
                return Found::Settled(Status::Missing);
            }
            if !intents.contains_key(&(thread.clone(), 1)) {
                return Found::Settled(Status::Unsupported(UnavailableReason::RecordNotMoved));
            }
            let starter = match key.table.as_str() {
                "intent" => &intents,
                "journal" => &journal,
                "headlines" => &headlines,
                "_cairn_grant_writes" => return Found::Settled(Status::Fixed),
                _ => return Found::Made { thread },
            };
            let status = key
                .pk
                .parse()
                .ok()
                .and_then(|id| starter.get(&(thread, id)).cloned());
            Found::Settled(status.unwrap_or(Status::Missing))
        })
        .collect())
}

async fn fetch(
    conn: &TrackedConnection,
    step: &'static KeyStep,
    wanted: impl IntoIterator<Item = (String, i64)>,
    status: impl Fn(&[Value]) -> Status,
) -> DbResult<BTreeMap<(String, i64), Status>> {
    let wanted: BTreeSet<_> = wanted.into_iter().collect();
    let keys: Vec<_> = wanted
        .iter()
        .map(|(thread, id)| vec![Value::Text(thread.clone()), Value::Integer(*id)])
        .collect();
    let rows = step.fetch_key_set(conn, &keys).await?;
    let mut found = BTreeMap::new();
    for (key, rows) in wanted.into_iter().zip(rows) {
        if let Some(row) = rows.first() {
            found.insert(key, status(&values(row)?));
        }
    }
    Ok(found)
}

fn values(row: &Row) -> DbResult<Vec<Value>> {
    (0..row.column_count())
        .map(|index| Ok(row.get_value(index)?))
        .collect()
}

fn text(row: &[Value], index: usize) -> Option<&str> {
    match row.get(index) {
        Some(Value::Text(text)) => Some(text),
        _ => None,
    }
}

async fn read_made_table(
    conn: &TrackedConnection,
    thread: String,
    table: String,
    pks: Vec<String>,
) -> DbResult<Vec<Status>> {
    enter_query_only(conn).await;
    let scope = SqlScope::Thread(thread);
    let shape = TableShape::load(conn, &scope, &table).await?;
    let Some((shape, key)) = shape
        .as_ref()
        .and_then(|shape| Some((shape, shape.primary_key()?)))
    else {
        return Ok(vec![Status::Missing; pks.len()]);
    };
    let source = quote_identifier(&shape.table);
    let mut binds = Vec::new();
    let mut probes = Vec::with_capacity(pks.len());
    for pk in &pks {
        let candidates = match_values(&key.decl_type, pk);
        probes.push(format!(
            "EXISTS (SELECT 1 FROM {source} WHERE {})",
            equality_sql(&key.name, &candidates)
        ));
        binds.extend(candidates);
    }
    let sql = format!("SELECT {}", probes.join(", "));
    let mut rows = scope.query(conn, sql, binds).await?;
    let present = match rows.next().await? {
        Some(row) => values(&row)?,
        None => Vec::new(),
    };
    Ok(pks
        .iter()
        .enumerate()
        .map(|(index, pk)| match present.get(index) {
            Some(Value::Integer(1)) => Status::Undated(format!(
                "`{}` row {} · {NO_DATE}",
                label(&shape.table).replace('`', "�"),
                label(pk)
            )),
            _ => Status::Missing,
        })
        .collect())
}

fn quoted(text: Option<&str>) -> Option<String> {
    let words: Vec<_> = text?.split_whitespace().collect();
    let line: String = words
        .join(" ")
        .chars()
        .filter(|ch| !ch.is_control())
        .collect();
    (!line.is_empty()).then(|| format!("“{}”", shorten_at_word(&line, QUOTED_CHARS)))
}

fn instant(at: Option<&str>) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(at?)
        .ok()
        .map(|at| at.with_timezone(&Utc))
}

fn stamp(at: Option<&str>) -> Option<String> {
    cairn_core::internal::clock::stamp(instant(at)?.timestamp())
}

fn dated(claim: &str, at: Option<String>) -> Status {
    match at {
        Some(at) => Status::Fact(format!("{claim} {at}")),
        None => Status::Undated(NO_DATE.to_owned()),
    }
}

fn after(lead: &str, status: Status) -> Status {
    match status {
        Status::Fact(fact) => Status::Fact(format!("{lead}{fact}")),
        Status::Undated(fact) => Status::Undated(format!("{lead}{fact}")),
        other => other,
    }
}

fn intent_status(current: Option<&str>, updated: Option<&str>, written: Option<&str>) -> Status {
    let row_date = || dated("row last written", stamp(updated));
    match (quoted(current), stamp(written)) {
        (None, _) => after("no intent written · ", row_date()),
        (Some(text), Some(at)) => Status::Fact(format!("{text} · written {at}")),
        (Some(text), None) => after(&format!("{text} · "), row_date()),
    }
}

fn text_date(recorded: Option<&str>, written: Option<&str>) -> Option<String> {
    match stamp(written) {
        Some(at) => Some(format!("last written {at}")),
        None => stamp(recorded).map(|at| format!("recorded {at}")),
    }
}

fn journal_status(
    note: Option<&str>,
    kind: &str,
    recorded: Option<&str>,
    resolved: Option<&str>,
    written: Option<&str>,
) -> Status {
    let text = quoted(note).unwrap_or_default();
    if resolved.is_some() {
        return match stamp(resolved) {
            Some(at) => Status::Fact(format!("{text} · {kind} resolved {at}")),
            None => Status::Undated(format!("{text} · {kind} resolved · {NO_DATE}")),
        };
    }
    let closed = closed_journal_kind(kind);
    match text_date(recorded, written) {
        Some(date) if closed => Status::Fact(format!("{text} · {kind} {date}")),
        Some(date) => Status::Fact(format!("{text} · open {kind} · {date}")),
        None if closed => Status::Undated(format!("{text} · {kind} · {NO_DATE}")),
        None => Status::Undated(format!("{text} · open {kind} · {NO_DATE}")),
    }
}

fn headline_status(
    line: Option<&str>,
    recorded: Option<&str>,
    until: Option<&str>,
    written: Option<&str>,
    now: DateTime<Utc>,
) -> Status {
    let text = quoted(line).unwrap_or_default();
    let (Some(end), Some(shown)) = (instant(until), stamp(until)) else {
        return Status::Undated(format!("{text} · headline · {NO_DATE}"));
    };
    if end <= now {
        return Status::Fact(format!("{text} · headline ended {shown}"));
    }
    let date = text_date(recorded, written).unwrap_or_else(|| NO_DATE.to_owned());
    Status::Fact(format!("{text} · headline live until {shown} · {date}"))
}

#[cfg(test)]
mod tests {
    use super::super::status::{lookup_statuses, normalize};
    use super::*;
    use cairn_core::threads::testing::seed_record;
    use cairn_db::storage::address_lookup::record_steps;

    const DAY: &str = "2026-12-03T10:00:00Z";
    const LATER: &str = "2026-12-21T10:00:00Z";

    fn shown(status: Status) -> String {
        let undated = matches!(status, Status::Undated(_));
        let line = status.explicit("now");
        let line = line.strip_suffix(" · read now").unwrap_or(&line);
        assert_eq!(undated, line.contains(NO_DATE), "{line}");
        line.to_owned()
    }

    #[test]
    fn a_line_dates_the_words_it_quotes_and_never_guesses() {
        let day = stamp(Some(DAY)).unwrap();
        let later = stamp(Some(LATER)).unwrap();
        let intent = |text, updated, written| shown(intent_status(Some(text), updated, written));
        assert_eq!(
            intent("Own it", Some(LATER), Some(DAY)),
            format!("“Own it” · written {day}")
        );
        assert_eq!(
            intent("Own it", Some(LATER), None),
            format!("“Own it” · row last written {later}")
        );
        assert_eq!(
            intent(" \n", Some(LATER), Some(DAY)),
            format!("no intent written · row last written {later}")
        );
        assert_eq!(
            intent("", None, None),
            "no intent written · no recorded date"
        );

        let journal = |kind, resolved, written| {
            shown(journal_status(
                Some("12-13 11:49 PST.\n Hold  the fleet."),
                kind,
                Some(DAY),
                resolved,
                written,
            ))
        };
        let text = "“12-13 11:49 PST. Hold the fleet.”";
        assert_eq!(
            journal("watch", None, None),
            format!("{text} · open watch · recorded {day}")
        );
        assert_eq!(
            journal("watch", None, Some(LATER)),
            format!("{text} · open watch · last written {later}")
        );
        assert_eq!(
            journal("watch", Some(LATER), None),
            format!("{text} · watch resolved {later}")
        );
        assert_eq!(
            journal("watch", Some("1797641400"), None),
            format!("{text} · watch resolved · no recorded date")
        );
        assert_eq!(
            journal("decision", None, None),
            format!("{text} · decision recorded {day}")
        );
        assert_eq!(
            journal("decision", None, Some(LATER)),
            format!("{text} · decision last written {later}")
        );

        let headline = |now, written| {
            shown(headline_status(
                Some("Moved"),
                Some(DAY),
                Some(LATER),
                written,
                instant(Some(now)).unwrap(),
            ))
        };
        assert_eq!(
            headline(DAY, None),
            format!("“Moved” · headline live until {later} · recorded {day}")
        );
        assert_eq!(
            headline(DAY, Some(DAY)),
            format!("“Moved” · headline live until {later} · last written {day}")
        );
        assert_eq!(
            headline(LATER, None),
            format!("“Moved” · headline ended {later}")
        );

        let long = quoted(Some(&"測試 ".repeat(100))).unwrap();
        assert!(long.ends_with("試…”"), "{long}");
        assert!(long.chars().count() <= QUOTED_CHARS + 2, "{long}");
    }

    async fn read_all(db: &LocalDb, uris: &[&str]) -> Vec<String> {
        let resources = uris
            .iter()
            .map(|uri| normalize(uri, &Ok(String::new())))
            .collect();
        lookup_statuses(None, db, resources)
            .await
            .into_iter()
            .map(|status| status.unwrap().explicit("now").replace(" · read now", ""))
            .collect()
    }

    #[tokio::test]
    async fn rows_resolve_within_their_own_thread_in_one_lookup_per_table() {
        let db = std::sync::Arc::new(
            cairn_core_base::storage::migrated_test_db("thread-row-status.db").await,
        );
        let mut stores = Vec::new();
        for thread in ["alpha", "kid", "broken"] {
            let store = seed_record(&db, thread).await;
            store
                .execute_script(format!(
                    "INSERT INTO journal(kind, note) VALUES ('watch', '{thread} one'), ('event', '{thread} two');
                     CREATE TABLE board(code TEXT PRIMARY KEY COLLATE NOCASE, updated_at TEXT);
                     INSERT INTO board VALUES ('{thread}-A', '2026-01-01T00:00:00Z');"
                ))
                .await
                .unwrap();
            stores.push(store);
        }
        db.execute_script(
            "UPDATE threads SET parent_thread_id = 'alpha' WHERE id = 'kid';
             INSERT INTO thread_address_aliases(project_id, name, thread_id, kind, created_at)
               VALUES ('record-project', 'first', 'alpha', 'renamed', 1);
             INSERT INTO threads(id, project_id, name, created_at, updated_at)
               VALUES ('held', 'record-project', 'held', 1, 1);",
        )
        .await
        .unwrap();
        let broken = db
            .query_opt_i64(
                "SELECT n FROM thread_objects WHERE thread_id = 'broken' AND kind = 'table'",
                (),
            )
            .await
            .unwrap()
            .unwrap();
        db.execute_batch(&format!(
            "DROP TABLE {}",
            cairn_db::storage::retention::thread_object_name(broken)
        ))
        .await
        .unwrap();

        let missing = "No record at this address.";
        let cases = [
            ("alpha/db/journal/1", "“alpha one” · open watch · recorded "),
            ("alpha/kid/db/journal/1", "“kid one” · open watch"),
            ("first/db/Journal/1", "“alpha one” · open watch"),
            ("alpha/db/journal/1", "“alpha one” · open watch"),
            ("alpha/db/journal/2", "“alpha two” · event recorded "),
            ("alpha/db/journal/99", missing),
            ("alpha/db/journal/one", missing),
            ("alpha/db/intent/1", "no intent written · no recorded date"),
            ("alpha/db/intent/2", missing),
            ("alpha/db/BOARD/ALPHA-a", "`board` row ALPHA-a · no recorded date"),
            ("alpha/db/board/kid-A", missing),
            ("alpha/kid/db/board/kid-A", "`board` row kid-A"),
            ("alpha/db/nothing/1", missing),
            ("nobody/db/journal/1", missing),
            (
                "alpha/db/_cairn_grant_writes/1",
                "No status: this address has no independent state.",
            ),
            (
                "held/db/journal/1",
                "Status unavailable: this thread's record has not been moved into the database yet.",
            ),
            (
                "broken/db/board/broken-A",
                "Status unavailable: store lookup failed.",
            ),
            ("broken/db/journal/1", "“broken one” · open watch"),
        ];
        let uris: Vec<_> = cases
            .iter()
            .map(|(path, _)| format!("cairn://p/records/{path}"))
            .collect();
        let uris: Vec<_> = uris.iter().map(String::as_str).collect();
        for ((path, expected), line) in cases.iter().zip(read_all(&db, &uris).await) {
            assert!(line.starts_with(expected), "{path}: {line}");
        }

        let one = ["cairn://p/records/t/alpha/db/journal/1"];
        let many = [
            one[0],
            "cairn://p/records/t/alpha/db/journal/2",
            "cairn://p/records/t/alpha/db/journal/3",
            "cairn://p/records/t/broken/db/journal/1",
        ];
        let (_, few) = record_steps(read_all(&db, &one)).await;
        let (_, more) = record_steps(read_all(&db, &many)).await;
        assert!(few.contains(&THREAD_JOURNAL_BY_ID.name), "{few:?}");
        assert_eq!(few, more);
    }
}
