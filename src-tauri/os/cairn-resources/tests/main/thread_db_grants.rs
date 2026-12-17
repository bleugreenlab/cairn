//! Thread database write grants: a thread grants an issue row writes on named
//! tables of its own store, every node of that issue (a re-run, a second node,
//! a task under a node) writes through the typed row grammar, each write is
//! attributed in `_cairn_grant_writes`, and the grant ends on revoke or when
//! the issue resolves, staying ended when it reopens.

use crate::common;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::storage::LocalDb;
use cairn_core::issues::status::{update_status, ResolutionActor};
use serde_json::{json, Value};
use std::sync::Arc;

const PROJECT: &str = "grants";
const OTHER_PROJECT: &str = "elsewhere";
const THREAD: &str = "ironman";

/// The thread store's test path is process-global and keyed by thread id, so
/// each fixture's thread takes a run id no other test in this binary uses.
fn unique_run() -> String {
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!("thread-grants-owner-{n}")
}

struct Fixture {
    _temp: tempfile::TempDir,
    db: Arc<LocalDb>,
    orch: Orchestrator,
    owner: String,
}

/// Issue 1 is open with two nodes on execution 1 (`builder`, `reviewer`) and
/// a task under `builder` whose run names no issue, so the gate reaches the
/// issue through the task's job. Issue 2 is already closed. Project
/// `elsewhere` has an issue 1 of its own.
const SEED: &str = "
    INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
      VALUES ('project-elsewhere', 'default', 'Elsewhere', 'elsewhere', '/tmp/elsewhere', 1, 1);
    INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
      VALUES ('i-1', 'project-grants', 1, 'Mission', 'active', 'none', 1, 1),
             ('i-2', 'project-grants', 2, 'Done', 'closed', 'none', 1, 1),
             ('i-x', 'project-elsewhere', 1, 'Foreign', 'active', 'none', 1, 1);
    INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
      VALUES ('exec-1', 'coordinator', 'i-1', 'project-grants', 'running', 1, 1);
    INSERT INTO jobs(id, execution_id, issue_id, project_id, parent_job_id, node_name, status, uri_segment, created_at, updated_at)
      VALUES ('job-builder', 'exec-1', 'i-1', 'project-grants', NULL, 'builder', 'running', 'builder', 1, 1),
             ('job-reviewer', 'exec-1', 'i-1', 'project-grants', NULL, 'reviewer', 'running', 'reviewer', 1, 1),
             ('job-task', 'exec-1', 'i-1', 'project-grants', 'job-builder', 'Explore', 'running', 'probe', 2, 2);
    INSERT INTO runs(id, issue_id, project_id, job_id, status, created_at, updated_at)
      VALUES ('run-builder', 'i-1', 'project-grants', 'job-builder', 'live', 1, 1),
             ('run-reviewer', 'i-1', 'project-grants', 'job-reviewer', 'live', 1, 1),
             ('run-task', NULL, 'project-grants', 'job-task', 'live', 2, 2);
";

async fn fixture() -> Fixture {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    let repo = temp.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    let project_id = common::insert_project_with_repo(&db, PROJECT, &repo).await;
    let owner = unique_run();
    common::seed_authenticated_thread_run(&db, &project_id, THREAD, &owner).await;
    cairn_core::threads::db_store::use_test_path(
        &format!("thread-{owner}"),
        temp.path().join(format!("{owner}.db")),
    );
    db.execute_script(SEED).await.unwrap();
    let orch = common::orchestrator(&temp, db.clone());
    let fixture = Fixture {
        _temp: temp,
        db,
        orch,
        owner,
    };
    applied(
        &sql(
            &fixture,
            "CREATE TABLE coord_children(id INTEGER PRIMARY KEY, name TEXT, status TEXT, note TEXT);
             CREATE TABLE coord_journal(id INTEGER PRIMARY KEY, name TEXT, note TEXT);
             CREATE TABLE other(id INTEGER PRIMARY KEY, note TEXT)",
        )
        .await,
    );
    fixture
}

fn root() -> String {
    format!("cairn://p/{PROJECT}/{THREAD}/db")
}

fn table(name: &str) -> String {
    format!("{}/{name}", root())
}

fn issue(number: u32) -> String {
    format!("cairn://p/{PROJECT}/{number}")
}

async fn as_run(
    fixture: &Fixture,
    run: &str,
    target: &str,
    mode: &str,
    payload: Option<Value>,
) -> String {
    let mut change = json!({ "target": target, "mode": mode });
    if let Some(payload) = payload {
        change["payload"] = payload;
    }
    crate::callback_fixtures::change_resource_as_run(&fixture.orch, json!([change]), Some(run))
        .await
}

async fn sql(fixture: &Fixture, sql: &str) -> String {
    owner_patch(fixture, json!({ "sql": sql })).await
}

async fn owner_patch(fixture: &Fixture, payload: Value) -> String {
    as_run(fixture, &fixture.owner, &root(), "patch", Some(payload)).await
}

async fn grant(fixture: &Fixture, tables: &[&str], to: &str) -> String {
    owner_patch(fixture, json!({ "grant": { "tables": tables, "to": to } })).await
}

async fn append(fixture: &Fixture, run: &str, target: &str) -> String {
    as_run(fixture, run, target, "append", Some(json!({ "note": "n" }))).await
}

/// The one applied item's summary, panicking with the report when refused.
fn applied(rendered: &str) -> String {
    let report: Value =
        serde_json::from_str(rendered).unwrap_or_else(|error| panic!("{error}: {rendered}"));
    report["applied"][0]["summary"]
        .as_str()
        .unwrap_or_else(|| panic!("not applied: {rendered}"))
        .to_string()
}

/// The one item's refusal text, panicking with the report when it applied.
fn refused(rendered: &str) -> String {
    let report: Value =
        serde_json::from_str(rendered).unwrap_or_else(|error| panic!("{error}: {rendered}"));
    report["failures"][0]["error"]
        .as_str()
        .unwrap_or_else(|| panic!("not refused: {rendered}"))
        .to_string()
}

async fn home(fixture: &Fixture, job: &str) -> String {
    cairn_core::internal::jobs::queries::home_uri_for_job(&fixture.db, job)
        .await
        .unwrap()
        .unwrap()
}

/// Every `_cairn_grant_writes` row as `node action table key changed`, oldest
/// first, read the way anyone reads the store: `?sql=`.
async fn audit(fixture: &Fixture) -> Vec<String> {
    let rendered = crate::callback_fixtures::read_resource(
        &fixture.orch,
        format!(
            "{}?sql=SELECT 'AUDIT[' || COALESCE(group_concat(node || ' ' || action || ' ' || table_name || ' ' || COALESCE(row_key, '-') || ' ' || changed, '~'), '') || ']' AS a FROM (SELECT * FROM _cairn_grant_writes ORDER BY id)",
            root()
        ),
    )
    .await;
    let start = rendered
        .find("AUDIT[")
        .unwrap_or_else(|| panic!("no audit in: {rendered}"))
        + "AUDIT[".len();
    let end = start + rendered[start..].find(']').unwrap();
    rendered[start..end]
        .split('~')
        .filter(|record| !record.is_empty())
        .map(str::to_string)
        .collect()
}

/// The first one-line JSON document a `format=json` read renders.
async fn json_read(fixture: &Fixture, uri: String) -> Value {
    let rendered = crate::callback_fixtures::read_resource(&fixture.orch, uri).await;
    let line = rendered
        .lines()
        .find(|line| line.starts_with('{'))
        .unwrap_or_else(|| panic!("no JSON document in: {rendered}"));
    serde_json::from_str(line).unwrap_or_else(|error| panic!("{error}: {rendered}"))
}

async fn rows(fixture: &Fixture, name: &str) -> Value {
    json_read(fixture, format!("{}?format=json", table(name))).await["rows"].clone()
}

/// The live grants the JSON overview lists.
async fn grants(fixture: &Fixture) -> Vec<Value> {
    json_read(fixture, format!("{}?format=json", root())).await["grants"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}

/// The Markdown overview's `## Write grants` section, if it renders one.
async fn grants_section(fixture: &Fixture) -> Option<String> {
    let rendered = crate::callback_fixtures::read_resource(&fixture.orch, root()).await;
    let start = rendered.find("## Write grants")?;
    let section = &rendered[start..];
    let end = section[3..]
        .find("\n## ")
        .map_or(section.len(), |end| end + 3);
    Some(section[..end].to_string())
}

/// The whole grantee path on one grant: refused before it, then every row
/// form a node, a second node and a task under a node write, each attributed;
/// the table, SQL and grant-authority edges of the grant; and the overview.
#[tokio::test]
async fn a_grant_admits_every_node_of_the_issue_to_row_writes_on_its_tables_only() {
    let fixture = fixture().await;
    let children = table("coord_children");
    let builder = home(&fixture, "job-builder").await;
    let reviewer = home(&fixture, "job-reviewer").await;
    let task = home(&fixture, "job-task").await;
    assert_eq!(builder, format!("cairn://p/{PROJECT}/1/1/builder"));

    // Before any grant, the refusal names the grant payload and this issue.
    let before = refused(&append(&fixture, "run-builder", &children).await);
    assert!(before.contains("{grant:{tables:[...], to:"), "{before}");
    assert!(before.contains(&issue(1)), "{before}");

    let granted = applied(&grant(&fixture, &["coord_children", "coord_journal"], &issue(1)).await);
    assert!(granted.contains(&issue(1)), "{granted}");
    assert!(
        granted.contains("coord_children") && granted.contains("coord_journal"),
        "{granted}"
    );

    // Every typed row form, from the node the summary names.
    let inserted = applied(&append(&fixture, "run-builder", &children).await);
    assert!(
        inserted.contains(&format!(
            "(under {THREAD}'s grant to {}; recorded as {builder})",
            issue(1)
        )),
        "{inserted}"
    );
    applied(
        &as_run(
            &fixture,
            "run-builder",
            &format!("{children}/1"),
            "patch",
            Some(json!({ "status": "open" })),
        )
        .await,
    );
    applied(
        &as_run(
            &fixture,
            "run-builder",
            &format!("{children}?where=status=open"),
            "patch",
            Some(json!({ "status": "done" })),
        )
        .await,
    );
    // Table names compare the way SQLite does: case-insensitively.
    applied(&append(&fixture, "run-builder", &table("COORD_JOURNAL")).await);

    // A second node of the issue and a task under a node write too. A bulk
    // append records one row per inserted row; an upsert records `upsert`,
    // never a plain insert, whichever way it landed.
    applied(
        &as_run(
            &fixture,
            "run-reviewer",
            &children,
            "append",
            Some(json!({ "rows": [{ "id": 10, "name": "b" }, { "id": 11, "name": "c" }] })),
        )
        .await,
    );
    applied(
        &as_run(
            &fixture,
            "run-task",
            &children,
            "append",
            Some(json!({ "id": 10, "name": "b2", "upsert": true })),
        )
        .await,
    );
    applied(
        &as_run(
            &fixture,
            "run-task",
            &format!("{children}/11"),
            "delete",
            None,
        )
        .await,
    );
    applied(
        &as_run(
            &fixture,
            "run-reviewer",
            &format!("{children}?where=name=b2"),
            "delete",
            None,
        )
        .await,
    );
    assert_eq!(
        rows(&fixture, "coord_children").await,
        json!([{ "id": 1, "name": null, "status": "done", "note": "n" }])
    );

    // The owner's own write is not a grantee write and records nothing.
    let owned = applied(&append(&fixture, &fixture.owner, &table("coord_journal")).await);
    assert!(!owned.contains("'s grant to"), "{owned}");

    let expected = [
        format!("{builder} insert coord_children 1 1"),
        format!("{builder} update coord_children 1 1"),
        format!("{builder} update coord_children - 1"),
        format!("{builder} insert coord_journal 1 1"),
        format!("{reviewer} insert coord_children 10 1"),
        format!("{reviewer} insert coord_children 11 1"),
        format!("{task} upsert coord_children 10 1"),
        format!("{task} delete coord_children 11 1"),
        format!("{reviewer} delete coord_children - 1"),
    ];
    assert_eq!(audit(&fixture).await, expected);

    // An ungranted table is refused, listing what the grant covers.
    let other = refused(&append(&fixture, "run-builder", &table("other")).await);
    assert!(
        other.contains("for `coord_children`, `coord_journal`; `other` is not among them"),
        "{other}"
    );

    // Raw SQL, DML or DDL, cannot be scoped to a table, and the grant's
    // authority is not the grantee's to exercise.
    for statement in [
        "INSERT INTO coord_children(name) VALUES ('sql')",
        "CREATE TABLE sneaky(id INTEGER)",
    ] {
        let raw = refused(
            &as_run(
                &fixture,
                "run-builder",
                &root(),
                "patch",
                Some(json!({ "sql": statement })),
            )
            .await,
        );
        assert!(raw.contains("SQL can't be scoped to a table"), "{raw}");
        assert!(
            raw.contains(&format!(
                "append to {children}, or patch or delete {children}/<pk>"
            )),
            "{raw}"
        );
    }
    for payload in [
        json!({ "grant": { "tables": ["other"], "to": issue(1) } }),
        json!({ "revoke": { "to": issue(1) } }),
    ] {
        let authority =
            refused(&as_run(&fixture, "run-builder", &root(), "patch", Some(payload)).await);
        assert!(
            authority.contains(&format!("only {THREAD} grants on its db")),
            "{authority}"
        );
    }
    assert_eq!(
        audit(&fixture).await,
        expected,
        "a refused write records nothing"
    );

    // The overview lists the live grant: its issue, tables and granter, and
    // in JSON its write count and last writer.
    let section = grants_section(&fixture)
        .await
        .expect("a live grant is listed");
    assert!(section.contains(&issue(1)), "{section}");
    assert!(
        section.contains("coord_children") && section.contains("coord_journal"),
        "{section}"
    );
    assert!(section.contains(THREAD), "granted by: {section}");
    let [listed] = grants(&fixture).await.try_into().expect("one live grant");
    assert_eq!(listed["issue"], issue(1), "{listed}");
    assert_eq!(
        listed["tables"],
        json!([
            { "name": "coord_children", "missing": false },
            { "name": "coord_journal", "missing": false },
        ]),
        "{listed}"
    );
    assert_eq!(listed["writeCount"], 9, "{listed}");
    assert_eq!(listed["lastWriter"], reviewer, "{listed}");
}

/// What a grant may name: existing tables of the agent's own, and one open
/// issue of this project by its issue URI.
#[tokio::test]
async fn a_grant_names_existing_agent_tables_and_an_open_issue_of_this_project() {
    let fixture = fixture().await;

    for named in [
        "journal",
        "intent",
        "headlines",
        "_cairn_grant_writes",
        "nope",
    ] {
        let refusal = refused(&grant(&fixture, &["coord_children", named], &issue(1)).await);
        assert!(refusal.contains(named), "{named}: {refusal}");
    }

    let node = refused(
        &grant(
            &fixture,
            &["coord_children"],
            &format!("cairn://p/{PROJECT}/1/1/builder"),
        )
        .await,
    );
    assert!(node.contains(&format!("use {}", issue(1))), "{node}");

    let foreign = refused(
        &grant(
            &fixture,
            &["coord_children"],
            &format!("cairn://p/{OTHER_PROJECT}/1"),
        )
        .await,
    );
    assert!(
        foreign.contains("a grant stays inside its project"),
        "{foreign}"
    );

    let resolved = refused(&grant(&fixture, &["coord_children"], &issue(2)).await);
    assert!(resolved.contains(&issue(2)), "{resolved}");

    // Nothing refused above left a grant behind.
    let refusal = refused(&append(&fixture, "run-builder", &table("coord_children")).await);
    assert!(refusal.contains("own store"), "{refusal}");
    assert_eq!(grants_section(&fixture).await, None);
    assert!(grants(&fixture).await.is_empty());
}

/// A grant ends on the very next write after a revoke, narrows on a partial
/// revoke, lapses when the issue resolves through the real status path, and
/// reopening does not revive it: the thread grants again.
#[tokio::test]
async fn revocation_and_resolution_end_a_grant_and_reopening_does_not_revive_it() {
    let fixture = fixture().await;
    let children = table("coord_children");
    let journal = table("coord_journal");

    applied(&grant(&fixture, &["coord_children"], &issue(1)).await);
    // A second grant to the same issue adds tables to the live one.
    applied(&grant(&fixture, &["coord_journal"], &issue(1)).await);
    assert_eq!(grants(&fixture).await.len(), 1);
    applied(&append(&fixture, "run-builder", &journal).await);
    applied(&append(&fixture, "run-builder", &children).await);

    applied(
        &owner_patch(
            &fixture,
            json!({ "revoke": { "to": issue(1), "tables": ["coord_journal"] } }),
        )
        .await,
    );
    let narrowed = refused(&append(&fixture, "run-builder", &journal).await);
    assert!(
        narrowed.contains("`coord_journal` is not among them"),
        "{narrowed}"
    );
    applied(&append(&fixture, "run-builder", &children).await);

    applied(&owner_patch(&fixture, json!({ "revoke": { "to": issue(1) } })).await);
    let revoked = refused(&append(&fixture, "run-builder", &children).await);
    assert!(revoked.contains("own store"), "{revoked}");
    assert_eq!(grants_section(&fixture).await, None);

    applied(&grant(&fixture, &["coord_children"], &issue(1)).await);
    applied(&append(&fixture, "run-reviewer", &children).await);
    update_status(&fixture.orch, "i-1", "closed", ResolutionActor::User)
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(grants_section(&fixture).await, None);
    assert!(grants(&fixture).await.is_empty());

    // The issue reopens and a fresh run of it starts: the lapsed grant stays
    // lapsed until the thread grants again.
    update_status(&fixture.orch, "i-1", "backlog", ResolutionActor::User)
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    fixture
        .db
        .execute_script(
            "INSERT INTO jobs(id, execution_id, issue_id, project_id, node_name, status, uri_segment, created_at, updated_at)
               VALUES ('job-rerun', 'exec-1', 'i-1', 'project-grants', 'rerun', 'running', 'rerun', 3, 3);
             INSERT INTO runs(id, issue_id, project_id, job_id, status, created_at, updated_at)
               VALUES ('run-rerun', 'i-1', 'project-grants', 'job-rerun', 'live', 3, 3);",
        )
        .await
        .unwrap();
    let lapsed = refused(&append(&fixture, "run-rerun", &children).await);
    assert!(lapsed.contains("own store"), "{lapsed}");
    assert_eq!(grants_section(&fixture).await, None);

    applied(&grant(&fixture, &["coord_children"], &issue(1)).await);
    applied(&append(&fixture, "run-rerun", &children).await);
    let rerun = home(&fixture, "job-rerun").await;
    let last = audit(&fixture).await.pop().unwrap();
    assert!(last.starts_with(&format!("{rerun} insert")), "{last}");
}

/// The owner may drop a granted table: the overview still lists the grant and
/// marks the table missing, and a grantee write to it is refused in words, not
/// with the engine's error.
#[tokio::test]
async fn a_granted_table_the_owner_drops_is_shown_missing_and_refused_plainly() {
    let fixture = fixture().await;
    applied(&grant(&fixture, &["coord_children", "coord_journal"], &issue(1)).await);
    applied(&sql(&fixture, "DROP TABLE coord_journal").await);

    let section = grants_section(&fixture)
        .await
        .expect("the grant is still listed");
    assert!(
        section
            .lines()
            .any(|line| line.contains("coord_journal") && line.to_lowercase().contains("missing")),
        "{section}"
    );
    let [listed] = grants(&fixture).await.try_into().expect("one live grant");
    assert_eq!(
        listed["tables"],
        json!([
            { "name": "coord_children", "missing": false },
            { "name": "coord_journal", "missing": true },
        ]),
        "{listed}"
    );

    let refusal = refused(&append(&fixture, "run-builder", &table("coord_journal")).await);
    assert!(refusal.contains("coord_journal"), "{refusal}");
    assert!(
        !refusal.to_lowercase().contains("no such table"),
        "{refusal}"
    );
    assert!(audit(&fixture).await.is_empty());

    // Revoking the dropped table still works and leaves the rest granted.
    applied(
        &owner_patch(
            &fixture,
            json!({ "revoke": { "to": issue(1), "tables": ["coord_journal"] } }),
        )
        .await,
    );
    applied(&append(&fixture, "run-builder", &table("coord_children")).await);
}
