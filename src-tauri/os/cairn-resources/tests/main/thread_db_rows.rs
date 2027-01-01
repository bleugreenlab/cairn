use crate::common;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::{CapturingEmitter, TestServicesBuilder};
use cairn_core_base::services::EventEmitter;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use serde_json::{json, Value};
use std::sync::Arc;

const PROJECT: &str = "thread-rows";
const THREAD: &str = "row-owner";
const INTRUDER: &str = "row-intruder";

// WHY: a thread store's test path is process-global and keyed by thread id, so concurrent fixtures
// sharing an id would share a store.
fn unique_run(role: &str) -> String {
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!("thread-rows-{role}-{n}")
}

struct Shared(Arc<CapturingEmitter>);

impl EventEmitter for Shared {
    fn emit(&self, event: &str, payload: Value) -> Result<(), String> {
        self.0.emit(event, payload)
    }

    fn emit_empty(&self, event: &str) -> Result<(), String> {
        self.0.emit_empty(event)
    }
}

struct Fixture {
    _temp: tempfile::TempDir,
    _db: Arc<LocalDb>,
    orch: Orchestrator,
    events: Arc<CapturingEmitter>,
    run: String,
    intruder_run: String,
}

impl Fixture {
    fn db_changes(&self) -> Vec<Value> {
        self.events.events_named("db-change")
    }
}

async fn fixture() -> Fixture {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    let repo = temp.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    let project_id = common::insert_project_with_repo(&db, PROJECT, &repo).await;
    let run = unique_run("owner");
    let intruder_run = unique_run("intruder");
    for (thread, run) in [(THREAD, run.as_str()), (INTRUDER, intruder_run.as_str())] {
        common::seed_authenticated_thread_run(&db, &project_id, thread, run).await;
    }
    let events = Arc::new(CapturingEmitter::new());
    let search = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
    let services = TestServicesBuilder::new()
        .with_emitter(Shared(events.clone()))
        .build();
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(db.clone(), search)),
        Arc::new(services),
        temp.path().join("config"),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    Fixture {
        _temp: temp,
        _db: db,
        orch,
        events,
        run,
        intruder_run,
    }
}

fn root() -> String {
    format!("cairn://p/{PROJECT}/t/{THREAD}/db")
}

async fn write(fixture: &Fixture, target: &str, mode: &str, payload: Option<Value>) -> String {
    let mut change = json!({ "target": target, "mode": mode });
    if let Some(payload) = payload {
        change["payload"] = payload;
    }
    crate::callback_fixtures::change_resource_as_run(
        &fixture.orch,
        json!([change]),
        Some(&fixture.run),
    )
    .await
}

async fn sql(fixture: &Fixture, sql: &str) -> String {
    write(fixture, &root(), "patch", Some(json!({ "sql": sql }))).await
}

fn report(rendered: &str) -> Value {
    serde_json::from_str(rendered).unwrap_or_else(|error| panic!("{error}: {rendered}"))
}

async fn commits_table(fixture: &Fixture) -> String {
    sql(
        fixture,
        "CREATE TABLE commits(sha TEXT PRIMARY KEY, subject TEXT NOT NULL, release TEXT, landed_at INTEGER)",
    )
    .await;
    format!("{}/commits", root())
}

async fn total(fixture: &Fixture, uri: &str) -> Value {
    json_document(&crate::callback_fixtures::read_resource(&fixture.orch, uri).await)["total"]
        .clone()
}

fn json_document(rendered: &str) -> Value {
    let line = rendered
        .lines()
        .find(|line| line.starts_with("{\""))
        .unwrap_or_else(|| panic!("no JSON document in: {rendered}"));
    serde_json::from_str(line).unwrap()
}

#[tokio::test]
async fn foreign_thread_row_pointers_use_the_source_project_and_fresh_dated_facts() {
    let fixture = fixture().await;
    let reader_project = "pointer-reader";
    let reader_id =
        common::insert_project_with_repo(&fixture._db, reader_project, fixture._temp.path()).await;
    let reader_run = unique_run("pointer-reader");
    common::seed_authenticated_thread_run(&fixture._db, &reader_id, INTRUDER, &reader_run).await;
    fixture
        ._db
        .execute_script(
            "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at, closed_at)
                 SELECT 'pointer-source', id, 91, 'Source target', 'closed', 1, 1, 1704067200
                 FROM projects WHERE key = 'thread-rows';
             INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at, done_at)
                 SELECT 'pointer-reader', id, 91, 'Reader target', 'done', 1, 1, 1735689600
                 FROM projects WHERE key = 'pointer-reader';",
        )
        .await
        .unwrap();
    let table = commits_table(&fixture).await;
    write(
        &fixture,
        &table,
        "append",
        Some(json!({
            "sha": "a",
            "subject": format!("cairn:@/91 cairn://p/{PROJECT}/91 cairn:@/92")
        })),
    )
    .await;
    let row = format!("{table}/a");
    let read =
        || crate::callback_fixtures::read_resource_as_run(&fixture.orch, &row, Some(&reader_run));
    let first = read().await;
    let suffix = first.split_once("**Pointer statuses").unwrap().1;
    let closed_date = cairn_platform::clock::stamp(1704067200).unwrap();
    assert!(
        suffix.contains(&format!(
            "`cairn:@/91` · Source target · closed {closed_date}"
        )),
        "{first}"
    );
    assert!(
        suffix.contains("\u{0060}cairn:@/92\u{0060} · Status unavailable."),
        "{first}"
    );
    assert!(
        !suffix.contains(&format!("cairn://p/{PROJECT}/91")),
        "{first}"
    );
    fixture
        ._db
        .execute(
            "UPDATE issues SET status = 'done', done_at = 1735689600 WHERE id = 'pointer-source'",
            (),
        )
        .await
        .unwrap();
    let second = read().await;
    let done_date = cairn_platform::clock::stamp(1735689600).unwrap();
    assert!(
        second.contains(&format!("`cairn:@/91` · Source target · done {done_date}")),
        "{second}"
    );
}

#[tokio::test]
async fn a_thread_creates_appends_reads_filters_patches_and_deletes_rows_without_sql() {
    let fixture = fixture().await;
    let attempts = format!("{}/attempts", root());

    sql(
        &fixture,
        "CREATE TABLE attempts(id INTEGER PRIMARY KEY, problem TEXT NOT NULL, created_at INTEGER)",
    )
    .await;

    write(
        &fixture,
        &attempts,
        "append",
        Some(json!({ "problem": "two-sum", "created_at": 10 })),
    )
    .await;
    let first = format!("{attempts}/1");

    for (problem, created_at) in [("two-sum", 30), ("three-sum", 20)] {
        write(
            &fixture,
            &attempts,
            "append",
            Some(json!({ "problem": problem, "created_at": created_at })),
        )
        .await;
    }

    let filtered = crate::callback_fixtures::read_resource(
        &fixture.orch,
        format!("{attempts}?where=problem=two-sum&order=-created_at&limit=5&format=json"),
    )
    .await;
    let document = json_document(&filtered);
    assert_eq!(document["primaryKey"], "id");
    assert_eq!(document["total"], 2);
    let rows = document["rows"].as_array().unwrap();
    assert_eq!(
        rows[0],
        json!({ "id": 2, "problem": "two-sum", "created_at": 30 })
    );
    assert_eq!(
        rows[1],
        json!({ "id": 1, "problem": "two-sum", "created_at": 10 })
    );

    write(
        &fixture,
        &first,
        "patch",
        Some(json!({ "old_string": "two", "new_string": "four", "field": "problem" })),
    )
    .await;
    let row =
        crate::callback_fixtures::read_resource(&fixture.orch, format!("{first}?format=json"))
            .await;
    assert_eq!(
        json_document(&row)["row"],
        json!({ "id": 1, "problem": "four-sum", "created_at": 10 })
    );
}

#[tokio::test]
async fn a_text_edit_without_field_lands_in_the_one_column_containing_old_string() {
    let fixture = fixture().await;
    sql(
        &fixture,
        "CREATE TABLE briefs(id INTEGER PRIMARY KEY, current_intent TEXT, working TEXT, updated_at TEXT)",
    )
    .await;
    let briefs = format!("{}/briefs", root());
    write(
        &fixture,
        &briefs,
        "append",
        Some(json!({
            "current_intent": "Ship the fix. Shared note.",
            "working": "As of 12-03 07:0x PST. Shared note.",
            "updated_at": "12-03",
        })),
    )
    .await;
    let row = format!("{briefs}/1");

    let unique = report(
        &write(
            &fixture,
            &row,
            "patch",
            Some(json!({ "old_string": "07:0x", "new_string": "21:50" })),
        )
        .await,
    );
    let summary = unique["applied"][0]["summary"]
        .as_str()
        .unwrap_or_else(|| panic!("{unique}"));
    assert!(
        summary.contains("Adjusted: `payload.field` absent \u{2192} `working` (the only column containing old_string)."),
        "{summary}"
    );
    let read =
        crate::callback_fixtures::read_resource(&fixture.orch, format!("{row}?format=json")).await;
    assert_eq!(
        json_document(&read)["row"],
        json!({
            "id": 1,
            "current_intent": "Ship the fix. Shared note.",
            "working": "As of 12-03 21:50 PST. Shared note.",
            "updated_at": "12-03",
        })
    );

    let ambiguous = write(
        &fixture,
        &row,
        "patch",
        Some(json!({ "old_string": "Shared note.", "new_string": "x" })),
    )
    .await;
    assert!(
        ambiguous.contains(
            "old_string occurs in more than one column of `briefs`: current_intent, working."
        ),
        "{ambiguous}"
    );

    let absent = write(
        &fixture,
        &row,
        "patch",
        Some(json!({ "old_string": "nowhere", "new_string": "x" })),
    )
    .await;
    assert!(absent.contains("old_string not found"), "{absent}");
    assert!(
        absent.contains(
            "Searched every text column of `briefs`: current_intent, working, updated_at"
        ),
        "{absent}"
    );

    let near = write(
        &fixture,
        &row,
        "patch",
        Some(json!({ "old_string": "Ship the fixes", "new_string": "x" })),
    )
    .await;
    assert!(
        near.contains(
            "No lines of `current_intent` agree with old_string; the most similar is line 1, which first differs at column 13:"
        ),
        "{near}"
    );
    let spaced = write(
        &fixture,
        &row,
        "patch",
        Some(json!({ "old_string": "Ship the fix.  Shared note.", "new_string": "x" })),
    )
    .await;
    assert!(
        spaced.contains(
            "It matches line 1 of `current_intent` if whitespace is ignored: the spacing within line 1 differs."
        ),
        "{spaced}"
    );

    let after =
        crate::callback_fixtures::read_resource(&fixture.orch, format!("{row}?format=json")).await;
    assert_eq!(json_document(&after)["row"], json_document(&read)["row"]);
}

#[tokio::test]
async fn replace_all_without_field_edits_every_column_containing_old_string() {
    let fixture = fixture().await;
    let journal = format!("{}/journal", root());
    let appended = report(
        &write(
            &fixture,
            &journal,
            "append",
            Some(json!({
                "kind": "event",
                "note": "Filed 8463 [draft]; 8463 owns it.",
                "refs": ["cairn://p/cairn/8463"],
            })),
        )
        .await,
    );
    let row = appended["applied"][0]["data"]["uri"]
        .as_str()
        .unwrap_or_else(|| panic!("{appended}"))
        .to_string();
    let stored = || async {
        let read =
            crate::callback_fixtures::read_resource(&fixture.orch, format!("{row}?format=json"))
                .await;
        let row = json_document(&read)["row"].clone();
        let refs = match &row["refs"] {
            Value::String(text) => serde_json::from_str(text).unwrap_or_else(|e| panic!("{e}")),
            other => other.clone(),
        };
        (row["note"].clone(), refs)
    };
    let summary_of = |rendered: &str| -> String {
        report(rendered)["applied"][0]["summary"]
            .as_str()
            .unwrap_or_else(|| panic!("{rendered}"))
            .to_string()
    };
    let original = stored().await;

    let single = write(
        &fixture,
        &row,
        "patch",
        Some(json!({ "old_string": "8463", "new_string": "8465" })),
    )
    .await;
    assert_eq!(
        report(&single)["failures"][0]["error"],
        "old_string occurs in more than one column of `journal`: note, refs. Name the one to edit with payload.field, e.g. field:\"note\"",
        "{single}"
    );

    let invalid = write(
        &fixture,
        &row,
        "patch",
        Some(json!({ "old_string": "]", "new_string": ")", "replace_all": true })),
    )
    .await;
    assert!(invalid.contains("`journal.refs` holds"), "{invalid}");
    assert_eq!(stored().await, original, "a refused write changes nothing");

    let named = summary_of(
        &write(
            &fixture,
            &row,
            "patch",
            Some(json!({ "old_string": "8463", "new_string": "8464", "field": "note", "replace_all": true })),
        )
        .await,
    );
    assert!(!named.contains("Adjusted:"), "{named}");
    assert!(!named.contains("Replaced"), "{named}");
    assert_eq!(
        stored().await,
        (
            json!("Filed 8464 [draft]; 8464 owns it."),
            original.1.clone()
        )
    );

    write(
        &fixture,
        &row,
        "patch",
        Some(json!({ "note": "Filed 8463 [draft]; 8463 owns it." })),
    )
    .await;
    let all = summary_of(
        &write(
            &fixture,
            &row,
            "patch",
            Some(json!({ "old_string": "8463", "new_string": "8465", "replace_all": true })),
        )
        .await,
    );
    assert!(
        all.contains("Replaced 2 matches in `note` and 1 in `refs`."),
        "{all}"
    );
    assert_eq!(all.matches("Adjusted:").count(), 1, "{all}");
    assert!(
        all.contains(
            "Adjusted: `payload.field` absent \u{2192} `note` and `refs` (replace_all was set and no field named, so every column containing old_string was edited)."
        ),
        "{all}"
    );
    assert_eq!(
        stored().await,
        (
            json!("Filed 8465 [draft]; 8465 owns it."),
            json!(["cairn://p/cairn/8465"])
        )
    );

    let one_column = summary_of(
        &write(
            &fixture,
            &row,
            "patch",
            Some(json!({ "old_string": "owns", "new_string": "holds", "replace_all": true })),
        )
        .await,
    );
    assert!(!one_column.contains("Replaced"), "{one_column}");
    assert!(!one_column.contains("every column"), "{one_column}");
    assert!(
        one_column.contains("(the only column containing old_string)"),
        "{one_column}"
    );
}

#[tokio::test]
async fn rows_of_untyped_columns_are_addressable_by_the_uri_append_returns() {
    let fixture = fixture().await;
    sql(&fixture, "CREATE TABLE kv(k PRIMARY KEY, v, score)").await;
    let kv = format!("{}/kv", root());

    write(
        &fixture,
        &kv,
        "append",
        Some(json!({ "k": 7, "v": "x", "score": 5 })),
    )
    .await;
    let row = format!("{kv}/7");
    let read =
        crate::callback_fixtures::read_resource(&fixture.orch, format!("{row}?format=json")).await;
    assert_eq!(json_document(&read)["row"]["v"], "x");

    let filtered = crate::callback_fixtures::read_resource(
        &fixture.orch,
        format!("{kv}?where=score=5&format=json"),
    )
    .await;
    assert_eq!(json_document(&filtered)["total"], 1);

    write(
        &fixture,
        &kv,
        "append",
        Some(json!({ "k": "007", "v": "text" })),
    )
    .await;
    let text_row = format!("{kv}/007");
    let read =
        crate::callback_fixtures::read_resource(&fixture.orch, format!("{text_row}?format=json"))
            .await;
    assert_eq!(json_document(&read)["row"]["v"], "text");
}

#[tokio::test]
async fn only_the_owning_thread_writes_its_rows() {
    let fixture = fixture().await;
    sql(
        &fixture,
        "CREATE TABLE attempts(id INTEGER PRIMARY KEY, problem TEXT)",
    )
    .await;
    let intruded = crate::callback_fixtures::change_resource_as_run(
        &fixture.orch,
        json!([{
            "target": format!("{}/attempts", root()),
            "mode": "append",
            "payload": { "problem": "stolen" }
        }]),
        Some(&fixture.intruder_run),
    )
    .await;
    assert!(
        intruded.contains("Only that thread, the tasks it spawns"),
        "{intruded}"
    );
}

#[tokio::test]
async fn every_thread_write_emits_db_change_and_structured_writes_name_the_row() {
    let fixture = fixture().await;
    sql(
        &fixture,
        "CREATE TABLE attempts(id INTEGER PRIMARY KEY, problem TEXT); CREATE TABLE notes(body TEXT)",
    )
    .await;
    let ddl: Vec<Value> = fixture.db_changes();
    assert!(
        ddl.iter()
            .all(|event| event["table"] == "thread_db" && event["rowUri"].is_null()),
        "{ddl:?}"
    );
    assert!(
        ddl.iter().any(|event| event["dbTable"] == "attempts"),
        "{ddl:?}"
    );
    assert!(
        ddl.iter().any(|event| event["dbTable"] == "notes"),
        "{ddl:?}"
    );

    let before = fixture.db_changes().len();
    write(
        &fixture,
        &format!("{}/attempts", root()),
        "append",
        Some(json!({ "problem": "two-sum" })),
    )
    .await;
    let structured: Vec<Value> = fixture.db_changes().split_off(before);
    assert_eq!(structured.len(), 1, "{structured:?}");
    assert_eq!(
        structured[0],
        json!({
            "table": "thread_db",
            "action": "insert",
            "projectId": format!("project-{PROJECT}"),
            "threadId": format!("thread-{}", fixture.run),
            "name": THREAD,
            "dbTable": "attempts",
            "rowUri": format!("{}/attempts/1", root()),
        })
    );

    let before = fixture.db_changes().len();
    write(&fixture, &format!("{}/attempts/99", root()), "delete", None).await;
    assert_eq!(fixture.db_changes().len(), before);

    sql(
        &fixture,
        "INSERT INTO attempts(problem) VALUES ('a'); DELETE FROM notes; SELECT 1",
    )
    .await;
    let attributed: Vec<Value> = fixture.db_changes().split_off(before);
    let pairs: Vec<(Value, Value)> = attributed
        .iter()
        .map(|event| (event["dbTable"].clone(), event["action"].clone()))
        .collect();
    assert_eq!(
        pairs,
        [
            (json!("attempts"), json!("insert")),
            (json!("notes"), json!("delete")),
        ]
    );
}

#[tokio::test]
async fn a_bulk_append_inserts_every_row_in_one_transaction_and_names_each() {
    let fixture = fixture().await;
    let commits = commits_table(&fixture).await;
    let before = fixture.db_changes().len();
    let appended = report(
        &write(
            &fixture,
            &commits,
            "append",
            Some(json!({ "rows": [
                { "sha": "c3", "subject": "third" },
                { "sha": "a1", "subject": "first", "release": "1.0" },
                { "sha": "b2", "subject": "second", "release": "1.0" },
            ] })),
        )
        .await,
    );
    assert_eq!(
        appended["applied"][0]["data"],
        json!({
            "uris": [format!("{commits}/c3"), format!("{commits}/a1"), format!("{commits}/b2")],
            "count": 3,
        }),
        "{appended}"
    );
    assert_eq!(total(&fixture, &format!("{commits}?format=json")).await, 3);

    let announced: Vec<Value> = fixture.db_changes().split_off(before);
    assert_eq!(announced.len(), 1, "{announced:?}");
    assert_eq!(announced[0]["dbTable"], "commits");
    assert_eq!(announced[0]["action"], "insert");
    assert!(announced[0]["rowUri"].is_null(), "{announced:?}");

    let before = fixture.db_changes().len();
    write(
        &fixture,
        &commits,
        "append",
        Some(json!({ "rows": [
            { "sha": "d4", "subject": "fourth" },
            { "sha": "e5" },
        ] })),
    )
    .await;
    write(
        &fixture,
        &commits,
        "append",
        Some(json!({ "rows": [{ "sha": "d4", "subject": "x" }, { "sha": "a1", "subject": "y" }] })),
    )
    .await;
    write(
        &fixture,
        &commits,
        "append",
        Some(json!({ "rows": [{ "sha": "d4", "subject": "x" }, { "nope": 1 }] })),
    )
    .await;
    assert_eq!(total(&fixture, &format!("{commits}?format=json")).await, 3);
    assert_eq!(
        fixture.db_changes().len(),
        before,
        "a refused append announces nothing"
    );
}

#[tokio::test]
async fn a_refused_journal_write_names_the_column_and_the_shape_that_would_work() {
    let fixture = fixture().await;
    let journal = format!("{}/journal", root());
    let refusal = |rendered: String| -> String {
        report(&rendered)["failures"][0]["error"]
            .as_str()
            .unwrap_or_else(|| panic!("not refused: {rendered}"))
            .to_string()
    };

    let plain = refusal(
        write(
            &fixture,
            &journal,
            "append",
            Some(json!({ "kind": "event", "note": "x", "refs": "see cairn://p/a/1" })),
        )
        .await,
    );
    assert!(
        plain.contains(
            "`journal.refs` holds a JSON array; got the plain string \"see cairn://p/a/1\", which is not JSON; send `refs: ["
        ),
        "{plain}"
    );

    for input in ["a b", "cairn://p/a/1 and more", "", "\"cairn://p/a/1\""] {
        let result = refusal(
            write(
                &fixture,
                &journal,
                "append",
                Some(json!({
                    "kind": "event", "note": "x", "refs": input
                })),
            )
            .await,
        );
        assert!(
            result.contains("`journal.refs` holds a JSON array; got"),
            "{result}"
        );
        if input != "\"cairn://p/a/1\"" {
            assert!(result.contains("the plain string"), "{result}");
            assert!(
                result.contains("which is not JSON; send `refs: ["),
                "{result}"
            );
        }
    }

    let unknown = refusal(
        sql(
            &fixture,
            "INSERT INTO journal(kind, body, refs) VALUES ('event', 'x', '[]')",
        )
        .await,
    );
    assert!(
        unknown.contains(
            "statement 1 failed: `journal` has no column `body`; its columns are: id, ts, kind, note, refs, resolution, resolved_at"
        ),
        "{unknown}"
    );
    assert!(!unknown.contains("row conversion failed"), "{unknown}");

    let malformed = refusal(
        sql(
            &fixture,
            "INSERT INTO journal(kind, note, refs) VALUES ('event', 'x', 'a b')",
        )
        .await,
    );
    assert!(
        malformed.contains("statement 1 failed: the row breaks a rule of its table: `journal.refs` is a JSON array of URIs"),
        "{malformed}"
    );

    let missing = refusal(sql(&fixture, "INSERT INTO jornal(kind) VALUES ('event')").await);
    assert!(missing.contains("No table `jornal` in "), "{missing}");
    assert!(
        missing.contains("its tables are: headlines, intent, journal"),
        "{missing}"
    );

    sql(
        &fixture,
        "CREATE TABLE notes(id INTEGER PRIMARY KEY, meta TEXT CHECK (json_valid(meta) AND json_type(meta) = 'object'))",
    )
    .await;
    let notes = format!("{}/notes", root());
    let scalar = refusal(write(&fixture, &notes, "append", Some(json!({ "meta": "x" }))).await);
    assert!(
        scalar.contains("`notes.meta` holds a JSON object; got the plain string \"x\""),
        "{scalar}"
    );

    let object_address = refusal(
        write(
            &fixture,
            &notes,
            "append",
            Some(json!({
                "meta": "cairn://p/a/1"
            })),
        )
        .await,
    );
    assert!(
        object_address.contains("`notes.meta` holds a JSON object; got the plain string"),
        "{object_address}"
    );

    let written = write(
        &fixture,
        &journal,
        "append",
        Some(json!({ "kind": "event", "note": "x", "refs": ["cairn://p/a/1", "cairn://p/a/2"] })),
    )
    .await;
    assert!(written.contains("Inserted "), "{written}");
}

#[tokio::test]
async fn an_upsert_updates_only_the_columns_it_names_and_inserts_a_new_key() {
    let fixture = fixture().await;
    let commits = commits_table(&fixture).await;
    write(
        &fixture,
        &commits,
        "append",
        Some(json!({ "sha": "a1", "subject": "old", "release": "1.0", "landed_at": 5 })),
    )
    .await;
    let row = format!("{commits}/a1");

    write(
        &fixture,
        &commits,
        "append",
        Some(json!({ "sha": "a1", "subject": "new", "upsert": true })),
    )
    .await;
    let stored =
        crate::callback_fixtures::read_resource(&fixture.orch, format!("{row}?format=json")).await;
    assert_eq!(
        json_document(&stored)["row"],
        json!({ "sha": "a1", "subject": "new", "release": "1.0", "landed_at": 5 }),
        "the columns the upsert left out keep their stored values"
    );

    let bulk = report(
        &write(
            &fixture,
            &commits,
            "append",
            Some(json!({ "upsert": true, "rows": [
                { "sha": "a1", "subject": "new", "release": null },
                { "sha": "b2", "subject": "fresh" },
            ] })),
        )
        .await,
    );
    assert_eq!(
        bulk["applied"][0]["data"]["uris"],
        json!([row.clone(), format!("{commits}/b2")]),
        "{bulk}"
    );
    let stored =
        crate::callback_fixtures::read_resource(&fixture.orch, format!("{row}?format=json")).await;
    assert_eq!(json_document(&stored)["row"]["release"], Value::Null);
    assert_eq!(json_document(&stored)["row"]["subject"], "new");
    assert_eq!(total(&fixture, &format!("{commits}?format=json")).await, 2);
}

#[tokio::test]
async fn collection_patch_and_delete_change_exactly_the_rows_where_matches() {
    let fixture = fixture().await;
    let commits = commits_table(&fixture).await;
    write(
        &fixture,
        &commits,
        "append",
        Some(json!({ "rows": [
            { "sha": "a1", "subject": "one", "release": "1.0" },
            { "sha": "b2", "subject": "two", "release": "1.1" },
            { "sha": "c3", "subject": "three" },
            { "sha": "d4", "subject": "four" },
        ] })),
    )
    .await;

    assert_eq!(
        total(
            &fixture,
            &format!("{commits}?where=release=null&format=json")
        )
        .await,
        2
    );
    assert_eq!(
        total(
            &fixture,
            &format!("{commits}?where=release!=null&format=json")
        )
        .await,
        2
    );
    assert_eq!(
        total(
            &fixture,
            &format!("{commits}?where=release!=1.0&format=json")
        )
        .await,
        3
    );

    let before = fixture.db_changes().len();
    let patched = report(
        &write(
            &fixture,
            &format!("{commits}?where=release!=null&where=release!=1.0"),
            "patch",
            Some(json!({ "landed_at": 9 })),
        )
        .await,
    );
    assert_eq!(
        patched["applied"][0]["data"],
        json!({ "count": 1 }),
        "{patched}"
    );
    assert_eq!(
        total(
            &fixture,
            &format!("{commits}?where=landed_at=9&format=json")
        )
        .await,
        1
    );
    let announced: Vec<Value> = fixture.db_changes().split_off(before);
    assert_eq!(announced.len(), 1, "{announced:?}");
    assert_eq!(
        (
            announced[0]["dbTable"].clone(),
            announced[0]["action"].clone(),
            announced[0]["rowUri"].clone()
        ),
        (json!("commits"), json!("update"), Value::Null)
    );

    let before = fixture.db_changes().len();
    let deleted = report(
        &write(
            &fixture,
            &format!("{commits}?where=release=null"),
            "delete",
            None,
        )
        .await,
    );
    assert_eq!(
        deleted["applied"][0]["data"],
        json!({ "count": 2 }),
        "{deleted}"
    );
    assert_eq!(total(&fixture, &format!("{commits}?format=json")).await, 2);
    let announced: Vec<Value> = fixture.db_changes().split_off(before);
    assert_eq!(announced.len(), 1, "{announced:?}");
    assert_eq!(announced[0]["action"], "delete");
    assert_eq!(announced[0]["dbTable"], "commits");

    let none = report(
        &write(
            &fixture,
            &format!("{commits}?where=release=9.9"),
            "delete",
            None,
        )
        .await,
    );
    assert_eq!(none["applied"][0]["data"], json!({ "count": 0 }), "{none}");

    for (mode, payload) in [("patch", Some(json!({ "landed_at": 1 }))), ("delete", None)] {
        write(&fixture, &commits, mode, payload).await;
    }
    assert_eq!(total(&fixture, &format!("{commits}?format=json")).await, 2);
}

#[tokio::test]
async fn either_spelling_of_a_thread_gives_its_database_the_same_owner() {
    let fixture = fixture().await;
    let marked = commits_table(&fixture).await;
    let flat = format!("cairn://p/{PROJECT}/{THREAD}/db/commits");
    let row = |sha: &str| Some(json!({ "sha": sha, "subject": sha }));
    let owned = write(&fixture, &flat, "append", row("owned")).await;
    assert_eq!(
        report(&owned)["applied"][0]["data"]["uri"],
        format!("{marked}/owned"),
        "{owned}"
    );
    for target in [&marked, &flat] {
        let refused = crate::callback_fixtures::change_resource_as_run(
            &fixture.orch,
            json!([{ "target": target, "mode": "append", "payload": row("stolen") }]),
            Some(&fixture.intruder_run),
        )
        .await;
        assert!(
            refused.contains("Only that thread, the tasks it spawns"),
            "{target}: {refused}"
        );
        assert_eq!(total(&fixture, &format!("{target}?format=json")).await, 1);
    }
}

#[tokio::test]
async fn same_table_rows_from_two_threads_print_one_affordance_block() {
    use cairn_common::protocol::{stamp_callback_origin, MODEL_FACING_ORIGIN};
    use cairn_common::read::ReadBatchEnvelope;
    use cairn_core::internal::callback::types::McpCallbackRequest;
    use cairn_mcp::dispatch::dispatch_tool;

    let fixture = fixture().await;
    {
        use cairn_core::internal::agent_process::process::RunHandle;
        let handle = RunHandle::new(
            std::sync::Arc::new(std::sync::Mutex::new(None)),
            std::sync::Arc::new(std::sync::Mutex::new(None)),
            Some(format!("sess-{}", fixture.run)),
            None,
        );
        fixture
            .orch
            .process_state
            .processes
            .lock()
            .unwrap()
            .register(fixture.run.clone(), handle);
        fixture
            .orch
            .process_state
            .begin_turn(&fixture.run, "turn-1");
    }
    let roots = [
        (root(), fixture.run.as_str()),
        (
            format!("cairn://p/{PROJECT}/t/{INTRUDER}/db"),
            fixture.intruder_run.as_str(),
        ),
    ];
    for (root, run) in &roots {
        let changes = json!([
            {
                "target": root,
                "mode": "patch",
                "payload": { "sql": "CREATE TABLE journal(id INTEGER PRIMARY KEY, body TEXT)" }
            },
            {
                "target": format!("{root}/journal"),
                "mode": "append",
                "payload": { "body": "entry" }
            }
        ]);
        crate::callback_fixtures::change_resource_as_run(&fixture.orch, changes, Some(run)).await;
    }
    let rows: Vec<String> = roots
        .iter()
        .map(|(root, _)| format!("{root}/journal/1"))
        .collect();
    let mut payload = json!({ "paths": rows });
    stamp_callback_origin(&mut payload, MODEL_FACING_ORIGIN);
    let request = McpCallbackRequest {
        run_id: Some(fixture.run.clone()),
        tool: "read_batch".to_string(),
        payload,
        ..Default::default()
    };
    let content = dispatch_tool(&fixture.orch, &request)
        .await
        .into_inner()
        .content;
    let envelope: ReadBatchEnvelope =
        serde_json::from_str(&content).unwrap_or_else(|error| panic!("{error}: {content}"));

    assert_eq!(
        envelope.text.matches("## Thread database row").count(),
        1,
        "{}",
        envelope.text
    );
    let [first, second] = envelope.affordances.as_slice() else {
        panic!("{:?}", envelope.affordances);
    };
    assert_eq!(first.block, second.block);
    assert!(
        !first.block.contains(THREAD) && !first.block.contains(INTRUDER),
        "{}",
        first.block
    );
    assert!(
        first
            .block
            .contains("cairn://p/{project}/t/{name}/db/journal/{pk}"),
        "{}",
        first.block
    );
    let row_uris = |affordance: &cairn_common::read::Affordance| -> Vec<String> {
        affordance
            .spec
            .as_ref()
            .unwrap()
            .actions
            .iter()
            .filter_map(|action| action.uri.clone())
            .filter(|uri| uri.ends_with("/journal/1"))
            .collect()
    };
    assert!(row_uris(first).iter().all(|uri| uri == &rows[0]));
    assert!(row_uris(second).iter().all(|uri| uri == &rows[1]));
    assert!(!row_uris(first).is_empty() && !row_uris(second).is_empty());
}

#[tokio::test]
async fn a_rows_short_block_names_the_address_that_returns_its_full_block() {
    use cairn_common::protocol::{stamp_callback_origin, MODEL_FACING_ORIGIN};
    use cairn_common::read::ReadBatchEnvelope;
    use cairn_core::internal::callback::types::McpCallbackRequest;
    use cairn_mcp::dispatch::dispatch_tool;

    let fixture = fixture().await;
    let changes = json!([
        {
            "target": root(),
            "mode": "patch",
            "payload": { "sql": "CREATE TABLE journal(id INTEGER PRIMARY KEY, kind TEXT, body TEXT, refs TEXT, at INTEGER)" }
        },
        {
            "target": format!("{}/journal", root()),
            "mode": "append",
            "payload": { "kind": "decision", "body": "entry", "refs": "[]", "at": 1 }
        }
    ]);
    crate::callback_fixtures::change_resource_as_run(&fixture.orch, changes, Some(&fixture.run))
        .await;
    let row = format!("{}/journal/1", root());
    let read = |target: String| {
        let mut payload = json!({ "paths": [target] });
        stamp_callback_origin(&mut payload, MODEL_FACING_ORIGIN);
        McpCallbackRequest {
            tool: "read_batch".to_string(),
            payload,
            ..Default::default()
        }
    };
    let envelope = |request: McpCallbackRequest| {
        let orch = &fixture.orch;
        async move {
            let content = dispatch_tool(orch, &request).await.into_inner().content;
            serde_json::from_str::<ReadBatchEnvelope>(&content)
                .unwrap_or_else(|error| panic!("{error}: {content}"))
        }
    };

    let short = envelope(read(row.clone())).await;
    let [short] = short.affordances.as_slice() else {
        panic!("{:?}", short.affordances);
    };
    assert_eq!(short.full_ref, format!("{row}?affordance=full"));
    assert!(
        short
            .block
            .contains("every key and example: this address with `affordance=full`"),
        "{}",
        short.block
    );
    assert!(
        short.block.contains("kind(") && short.block.contains("refs("),
        "{}",
        short.block
    );

    let full = envelope(read(short.full_ref.clone())).await;
    let [full] = full.affordances.as_slice() else {
        panic!("{:?}", full.affordances);
    };
    let spec = short.spec.as_ref().unwrap();
    assert_eq!(
        full.block,
        cairn_core_base::resource_support::affordance::render_affordance(spec)
    );
    eprintln!(
        "thread-db row (schema-expanded): short {} bytes, full {} bytes",
        short.block.len(),
        full.block.len()
    );
}

#[tokio::test]
async fn the_application_database_reads_rows_and_refuses_every_write() {
    let fixture = fixture().await;
    let project_row = format!("cairn://db/projects/project-{PROJECT}");
    let request = cairn_common::protocol::CallbackRequest {
        origin: Some(cairn_common::protocol::DispatchOrigin::DesktopOperator),
        ..Default::default()
    };
    let row =
        cairn_resources::testing::produce_cairn_resource(&fixture.orch, &request, &project_row)
            .await
            .content;
    assert!(row.contains(&format!("| key | {PROJECT} |")), "{row}");

    let collection = cairn_resources::testing::produce_cairn_resource(
        &fixture.orch,
        &request,
        &format!("cairn://db/projects?where=key={PROJECT}&format=json"),
    )
    .await
    .content;
    assert_eq!(json_document(&collection)["total"], 1);

    for target in ["cairn://db", "cairn://db/projects", project_row.as_str()] {
        for (mode, payload) in [
            ("create", Some(json!({ "key": "x" }))),
            ("append", Some(json!({ "key": "x" }))),
            ("patch", Some(json!({ "key": "x" }))),
            ("replace", Some(json!({ "key": "x" }))),
            ("delete", None),
        ] {
            let refused = write(&fixture, target, mode, payload).await;
            assert!(
                refused.contains("This resource is read-only"),
                "{mode} on {target}: {refused}"
            );
        }
    }

    let filtered = format!("cairn://db/projects?where=key={PROJECT}");
    for (target, mode, payload) in [
        (
            "cairn://db/projects",
            "append",
            Some(json!({ "rows": [{ "key": "x" }] })),
        ),
        (
            "cairn://db/projects",
            "append",
            Some(json!({ "key": "x", "upsert": true })),
        ),
        (filtered.as_str(), "patch", Some(json!({ "key": "x" }))),
        (filtered.as_str(), "delete", None),
    ] {
        let refused = write(&fixture, target, mode, payload).await;
        assert!(
            refused.contains("This resource is read-only"),
            "{mode} on {target}: {refused}"
        );
    }
}

fn headlines() -> String {
    format!("{}/headlines", root())
}

fn thread_id(fixture: &Fixture) -> String {
    format!("thread-{}", fixture.run)
}

async fn ten_headlines(fixture: &Fixture) {
    let rows: Vec<Value> = (1..=10)
        .map(|n| json!({ "line": format!("Line {n} of ten"), "ref": "cairn://p/thread-rows/1" }))
        .collect();
    let written = report(
        &write(
            fixture,
            &headlines(),
            "append",
            Some(json!({ "rows": rows })),
        )
        .await,
    );
    assert_eq!(written["applied"][0]["data"]["count"], 10, "{written}");
}

async fn read_through(fixture: &Fixture, id: i64) {
    fixture
        ._db
        .execute(
            "INSERT INTO headline_read_cursors (reader, thread_id, seen_through_id, seen_at)
             VALUES ('operator', ?1, ?2, 0)",
            cairn_db::turso::params![thread_id(fixture), id],
        )
        .await
        .unwrap();
}

async fn live_ids(fixture: &Fixture) -> Vec<i64> {
    cairn_core_base::threads::db_store::ThreadStore::open(&fixture._db, &thread_id(fixture))
        .await
        .unwrap()
        .query_all(
            "SELECT id FROM headlines WHERE until > strftime('%Y-%m-%dT%H:%M:%SZ','now') ORDER BY id",
            (),
            |row| cairn_core_base::storage::RowExt::i64(row, 0),
        )
        .await
        .unwrap()
}

async fn store_text(fixture: &Fixture, sql: &str) -> String {
    cairn_core_base::threads::db_store::ThreadStore::open(&fixture._db, &thread_id(fixture))
        .await
        .unwrap()
        .query_opt_text(sql, ())
        .await
        .unwrap()
        .unwrap()
}

fn summary_of(rendered: &str) -> String {
    report(rendered)["applied"][0]["summary"]
        .as_str()
        .unwrap_or_else(|| panic!("not applied: {rendered}"))
        .to_string()
}

fn seconds_from_now(stamp: &str) -> i64 {
    chrono::DateTime::parse_from_rfc3339(stamp)
        .unwrap()
        .timestamp()
        - chrono::Utc::now().timestamp()
}

#[tokio::test]
async fn an_append_past_the_cap_retires_the_oldest_read_headline() {
    let fixture = fixture().await;
    ten_headlines(&fixture).await;
    read_through(&fixture, 3).await;

    let appended = write(
        &fixture,
        &headlines(),
        "append",
        Some(json!({ "line": "The eleventh line", "ref": "cairn://p/thread-rows/1" })),
    )
    .await;
    let summary = summary_of(&appended);
    assert!(
        summary.starts_with(&format!("Inserted {}/11", headlines())),
        "{summary}"
    );
    assert_eq!(summary.matches("Adjusted:").count(), 1, "{summary}");
    assert!(
        summary
            .contains(&format!(
            "retiring {}/1 \"Line 1 of ten\" (its until set to now), which the operator has read"
        , headlines())),
        "{summary}"
    );
    assert_eq!(live_ids(&fixture).await, (2..=11).collect::<Vec<_>>());
    let until = store_text(&fixture, "SELECT until FROM headlines WHERE id = 1").await;
    assert!(seconds_from_now(&until).abs() <= 5, "{until}");

    let cap = store_text(
        &fixture,
        "SELECT sql FROM sqlite_schema WHERE name = '_cairn_headlines_cap'",
    )
    .await;
    assert!(cap.contains("{retire:true}"), "{cap}");
}

#[tokio::test]
async fn an_append_past_the_cap_with_every_headline_unread_is_refused_naming_the_oldest() {
    let fixture = fixture().await;
    ten_headlines(&fixture).await;

    let refused = report(
        &write(
            &fixture,
            &headlines(),
            "append",
            Some(json!({ "line": "The eleventh line", "ref": "cairn://p/thread-rows/1" })),
        )
        .await,
    );
    let error = refused["failures"][0]["error"]
        .as_str()
        .unwrap_or_else(|| panic!("not refused: {refused}"));
    assert!(error.contains("all 10 are unread"), "{error}");
    assert!(
        error.contains(&format!(
            "The oldest is {}/1 \"Line 1 of ten\"",
            headlines()
        )),
        "{error}"
    );
    assert!(
        error.contains(&format!("patch {}/1 {{retire:true}}", headlines())),
        "{error}"
    );
    assert_eq!(live_ids(&fixture).await, (1..=10).collect::<Vec<_>>());

    let sql_refusal = sql(
        &fixture,
        "INSERT INTO headlines(line, ref) VALUES ('x', 'cairn://p/thread-rows/1')",
    )
    .await;
    assert!(sql_refusal.contains("{retire:true}"), "{sql_refusal}");
}

#[tokio::test]
async fn retire_true_sets_until_to_now_and_a_future_until_says_the_row_is_still_live() {
    let fixture = fixture().await;
    ten_headlines(&fixture).await;

    let retired = summary_of(
        &write(
            &fixture,
            &format!("{}/4", headlines()),
            "patch",
            Some(json!({ "retire": true })),
        )
        .await,
    );
    assert!(retired.contains("Retired: until set to "), "{retired}");
    let until = store_text(&fixture, "SELECT until FROM headlines WHERE id = 4").await;
    assert!(seconds_from_now(&until).abs() <= 5, "{until}");
    assert!(!live_ids(&fixture).await.contains(&4));

    let later = (chrono::Utc::now() + chrono::Duration::minutes(30))
        .format("%Y-%m-%dT%H:%M:%SZ")
        .to_string();
    let extended = summary_of(
        &write(
            &fixture,
            &format!("{}/5", headlines()),
            "patch",
            Some(json!({ "until": later })),
        )
        .await,
    );
    assert!(
        extended.contains(&format!(
            "{}/5 is still live until {later}, 30 minutes from now",
            headlines()
        )),
        "{extended}"
    );
}

#[tokio::test]
async fn address_strings_become_json_arrays_on_insert_upsert_and_patch() {
    let fixture = fixture().await;
    let journal = format!("{}/journal", root());
    let specimens = [
        ("cairn://p/a/1 cairn://p/a/2", vec!["cairn://p/a/1", "cairn://p/a/2"]),
        ("cairn://p/cairn/8576, cairn://p/cairn/check-observations/291319, cairn://p/cairn/check-observations/291485, cairn://p/cairn/8604, cairn://p/cairn/8608", vec!["cairn://p/cairn/8576", "cairn://p/cairn/check-observations/291319", "cairn://p/cairn/check-observations/291485", "cairn://p/cairn/8604", "cairn://p/cairn/8608"]),
        ("cairn://p/a/1", vec!["cairn://p/a/1"]),
        ("cairn://search?kind=issue,comment", vec!["cairn://search?kind=issue,comment"]),
        ("https://example.com/a;\tfile:src/lib.rs", vec!["https://example.com/a", "file:src/lib.rs"]),
    ];
    for (index, (input, expected)) in specimens.iter().enumerate() {
        let id = index + 1;
        let result = write(
            &fixture,
            &journal,
            "append",
            Some(json!({"kind":"event", "note":"addresses", "refs":input})),
        )
        .await;
        assert!(
            result.contains(&format!(
                "one string of {} addresses → a JSON array of {}",
                expected.len(),
                expected.len()
            )),
            "{result}"
        );
        assert_eq!(result.matches("Adjusted:").count(), 1, "{result}");
        assert!(result.contains(".refs` one string of"), "{result}");
        let document = json_document(
            &crate::callback_fixtures::read_resource(
                &fixture.orch,
                format!("{journal}/{id}?format=json"),
            )
            .await,
        );
        assert_eq!(
            document["row"]["refs"],
            serde_json::to_string(expected).unwrap(),
            "{document}"
        );
    }
    for (mode, target, payload, expected) in [
        (
            "append",
            journal.clone(),
            json!({"id":1, "kind":"event", "note":"upserted", "refs":"cairn://p/a/3", "upsert":true}),
            r#"["cairn://p/a/3"]"#,
        ),
        (
            "patch",
            format!("{journal}/1"),
            json!({"refs":"cairn://p/a/4"}),
            r#"["cairn://p/a/4"]"#,
        ),
    ] {
        let result = write(&fixture, &target, mode, Some(payload)).await;
        assert_eq!(result.matches("Adjusted:").count(), 1, "{result}");
        assert!(result.contains(".refs` one string of"), "{result}");
        let document = json_document(
            &crate::callback_fixtures::read_resource(
                &fixture.orch,
                format!("{journal}/1?format=json"),
            )
            .await,
        );
        assert_eq!(document["row"]["refs"], expected, "{document}");
    }

    sql(
        &fixture,
        "CREATE TABLE links(id INTEGER PRIMARY KEY, refs TEXT CHECK(json_valid(refs)))",
    )
    .await;
    let links = format!("{}/links", root());
    let result = write(
        &fixture,
        &links,
        "append",
        Some(json!({"refs": "cairn://p/a/1"})),
    )
    .await;
    assert_eq!(result.matches("Adjusted:").count(), 1, "{result}");
    let document = json_document(
        &crate::callback_fixtures::read_resource(&fixture.orch, format!("{links}/1?format=json"))
            .await,
    );
    assert_eq!(
        document["row"]["refs"], r#"["cairn://p/a/1"]"#,
        "{document}"
    );
}

#[tokio::test]
async fn closed_journal_outcomes_are_kept_in_notes_only_for_structured_writes() {
    let fixture = fixture().await;
    let journal = format!("{}/journal", root());
    let time = "2026-12-09T00:42:00Z";
    for (id, bulk) in [(1, false), (2, true)] {
        let row = json!({"kind":"decision", "note":"Chose it.", "resolution":"Measured it.", "resolved_at":time});
        let payload = if bulk { json!({"rows":[row]}) } else { row };
        let result = write(&fixture, &journal, "append", Some(payload)).await;
        assert_eq!(result.matches("Adjusted:").count(), 1, "{result}");
        assert!(
            result.contains("`resolution` folded into `note`, `resolved_at` dropped"),
            "{result}"
        );
        assert!(
            result.contains("decision rows are complete when written"),
            "{result}"
        );
        let document = json_document(
            &crate::callback_fixtures::read_resource(
                &fixture.orch,
                format!("{journal}/{id}?format=json"),
            )
            .await,
        );
        assert_eq!(
            document["row"]["note"],
            "Chose it.\n\nOutcome: Measured it."
        );
        assert!(document["row"]["resolution"].is_null(), "{document}");
        assert!(document["row"]["resolved_at"].is_null(), "{document}");
    }
    write(
        &fixture,
        &journal,
        "append",
        Some(json!({"kind":"lesson", "note":"Learned it."})),
    )
    .await;
    for (id, payload, expected) in [
        (
            3,
            json!({"resolution":"Verified it."}),
            "Learned it.\n\nOutcome: Verified it.",
        ),
        (
            3,
            json!({"resolved_at":time}),
            "Learned it.\n\nOutcome: Verified it.",
        ),
    ] {
        let result = write(&fixture, &format!("{journal}/{id}"), "patch", Some(payload)).await;
        assert_eq!(result.matches("Adjusted:").count(), 1, "{result}");
        assert!(
            result.contains("lesson rows are complete when written"),
            "{result}"
        );
        let document = json_document(
            &crate::callback_fixtures::read_resource(
                &fixture.orch,
                format!("{journal}/{id}?format=json"),
            )
            .await,
        );
        assert_eq!(document["row"]["note"], expected);
        assert!(document["row"]["resolution"].is_null(), "{document}");
        assert!(document["row"]["resolved_at"].is_null(), "{document}");
    }
    let result = write(
        &fixture,
        &journal,
        "append",
        Some(json!({
            "kind":"watch", "note":"Watched it.", "resolution":"Done.", "resolved_at":time
        })),
    )
    .await;
    assert!(!result.contains("Adjusted:"), "{result}");
    let document = json_document(
        &crate::callback_fixtures::read_resource(&fixture.orch, format!("{journal}/4?format=json"))
            .await,
    );
    assert_eq!(document["row"]["note"], "Watched it.");
    assert_eq!(document["row"]["resolution"], "Done.");
    assert_eq!(document["row"]["resolved_at"], time);
    let result = write(
        &fixture,
        &format!("{journal}/4"),
        "patch",
        Some(json!({"kind":"decision"})),
    )
    .await;
    assert_eq!(result.matches("Adjusted:").count(), 1, "{result}");
    let document = json_document(
        &crate::callback_fixtures::read_resource(&fixture.orch, format!("{journal}/4?format=json"))
            .await,
    );
    assert_eq!(document["row"]["note"], "Watched it.\n\nOutcome: Done.");
    assert!(document["row"]["resolution"].is_null(), "{document}");
    assert!(document["row"]["resolved_at"].is_null(), "{document}");
    let refused = sql(
        &fixture,
        "INSERT INTO journal(kind,note,resolution) VALUES ('decision','Raw.','Outcome.')",
    )
    .await;
    assert!(refused.contains("journal.resolution"), "{refused}");
    assert!(
        refused.contains("row breaks a rule of its table"),
        "{refused}"
    );
    assert!(!refused.contains("Adjusted:"), "{refused}");
}
