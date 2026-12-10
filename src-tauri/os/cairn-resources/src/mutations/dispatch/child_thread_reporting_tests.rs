//! A child thread's two reporting lines to its parent (tenet 1510), end to end
//! from a child created through the parent's own `threads` append: the
//! parent's read cursor on the child's headlines, and the parent forwarding a
//! child's question to the operator.

use super::issue_mutation_tests::{
    apply, apply_as_run, change_item, exec_sql, seed_running_node, seed_thread_session_run,
    seeded_orch,
};
use super::*;
use cairn_core::internal::storage::RowExt;
use cairn_core::threads::headlines::{reporting_cursor, HeadlineReader};

const PARENT: &str = "cairn://p/cairn/execution";
const CHILD: &str = "cairn://p/cairn/execution/latency";

struct Tree {
    orch: Orchestrator,
    project_id: String,
    parent_id: String,
    parent_session: String,
    parent_run: String,
    child_id: String,
    child_session: String,
}

/// A parent `execution` with a live session run, and its child `latency`
/// created by that run, with a live session run `run-latency`.
async fn tree() -> Tree {
    let orch = seeded_orch().await;
    seed_running_node(&orch).await;
    let project_id: String = orch
        .db
        .local
        .query_opt_text("SELECT project_id FROM jobs WHERE id = 'job-stop'", ())
        .await
        .unwrap()
        .unwrap();
    let (parent_id, parent_session, parent_run) =
        seed_thread_session_run(&orch, &project_id, "execution").await;
    apply_as_run(
        &orch,
        &change_item(
            &format!("{PARENT}/threads"),
            ChangeMode::Append,
            Some(serde_json::json!({"name": "latency", "jurisdiction": "Latency metrics"})),
        ),
        &parent_run,
    )
    .await
    .unwrap();
    let child_id = orch
        .db
        .local
        .query_opt_text(
            "SELECT id FROM threads WHERE parent_thread_id = ?1",
            (parent_id.clone(),),
        )
        .await
        .unwrap()
        .unwrap();
    let child_session = cairn_core::threads::ensure_thread_session(&orch.db.local, &child_id)
        .await
        .unwrap();
    exec_sql(
        &orch,
        format!(
            "INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at) \
             VALUES ('run-latency', '{project_id}', '{child_session}', 'live', 3, 3)"
        ),
    )
    .await;
    Tree {
        orch,
        project_id,
        parent_id,
        parent_session,
        parent_run,
        child_id,
        child_session,
    }
}

async fn int(orch: &Orchestrator, sql: String) -> Option<i64> {
    orch.db.local.query_opt_i64(sql, ()).await.unwrap()
}

async fn text(orch: &Orchestrator, sql: String) -> Option<String> {
    orch.db.local.query_opt_text(sql, ()).await.unwrap()
}

fn headline(n: usize) -> serde_json::Value {
    serde_json::json!({"line": format!("Latency line {n}"), "ref": "cairn://p/cairn/1"})
}

async fn append_headline(tree: &Tree, n: usize) -> ResourceMutationResult<String> {
    apply_as_run(
        &tree.orch,
        &change_item(
            &format!("{CHILD}/db/headlines"),
            ChangeMode::Append,
            Some(headline(n)),
        ),
        "run-latency",
    )
    .await
}

fn seen(through: i64) -> ChangeItem {
    change_item(
        &format!("{CHILD}/db/headlines"),
        ChangeMode::Patch,
        Some(serde_json::json!({"seen": {"through": through}})),
    )
}

async fn live_ids(tree: &Tree) -> Vec<i64> {
    cairn_core::threads::db_store::open(&tree.child_id)
        .await
        .unwrap()
        .query_all(
            "SELECT id FROM headlines WHERE until > strftime('%Y-%m-%dT%H:%M:%SZ','now') ORDER BY id",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap()
}

/// The parent's cursor and the operator's never move each other; the child's
/// seed line and the live cap read the parent's.
#[tokio::test]
async fn a_parent_reads_its_childs_headlines_on_its_own_cursor() {
    let tree = tree().await;
    let orch = &tree.orch;
    let rows: Vec<serde_json::Value> = (1..=10).map(headline).collect();
    apply_as_run(
        orch,
        &change_item(
            &format!("{CHILD}/db/headlines"),
            ChangeMode::Append,
            Some(serde_json::json!({ "rows": rows })),
        ),
        "run-latency",
    )
    .await
    .unwrap();

    // The operator opens the child and reads through #5, as his app would.
    exec_sql(
        orch,
        format!(
            "INSERT INTO headline_read_cursors (reader, thread_id, seen_through_id, seen_at) \
             VALUES ('operator', '{}', 5, 0)",
            tree.child_id
        ),
    )
    .await;
    let reader = reporting_cursor(&orch.db.local, &tree.child_id)
        .await
        .unwrap();
    assert_eq!(
        reader.reader,
        HeadlineReader::Parent {
            parent_thread_id: tree.parent_id.clone()
        }
    );
    assert_eq!(
        reader.read_through_line(0),
        "Parent has never read your headlines",
        "the operator's reading is not the parent's"
    );
    let refused = append_headline(&tree, 11).await.unwrap_err().error;
    assert!(
        refused.contains("all 10 are unread (Parent has never read your headlines)")
            && refused.contains("retiring a line your parent has not seen"),
        "the operator's cursor retires nothing of a child's: {refused}"
    );

    // Only the parent acknowledges: not the child, not a caller with no run,
    // and a top-level thread's own headlines are the operator's.
    for refusal in [
        apply_as_run(orch, &seen(3), "run-latency")
            .await
            .unwrap_err(),
        apply(orch, &seen(3)).await.unwrap_err(),
    ] {
        assert!(
            refusal
                .error
                .contains(&format!("only {PARENT}, the reader")),
            "{}",
            refusal.error
        );
    }
    let own = apply_as_run(
        orch,
        &change_item(
            &format!("{PARENT}/db/headlines"),
            ChangeMode::Patch,
            Some(serde_json::json!({"seen": {"through": 1}})),
        ),
        &tree.parent_run,
    )
    .await
    .unwrap_err()
    .error;
    assert!(own.contains("is a top-level thread"), "{own}");

    let marked = apply_as_run(orch, &seen(3), &tree.parent_run)
        .await
        .unwrap();
    assert!(
        marked.starts_with(&format!("Marked {CHILD}/db/headlines read through #3")),
        "{marked}"
    );
    let again = apply_as_run(orch, &seen(2), &tree.parent_run)
        .await
        .unwrap();
    assert!(again.contains("already read"), "monotonic: {again}");
    let operator = format!(
        "SELECT seen_through_id FROM headline_read_cursors WHERE thread_id = '{}'",
        tree.child_id
    );
    assert_eq!(
        int(orch, operator.clone()).await,
        Some(5),
        "the parent's acknowledgement leaves the operator's cursor"
    );
    exec_sql(
        orch,
        format!(
            "UPDATE headline_read_cursors SET seen_through_id = 9 WHERE thread_id = '{}'",
            tree.child_id
        ),
    )
    .await;
    let reader = reporting_cursor(&orch.db.local, &tree.child_id)
        .await
        .unwrap();
    assert!(
        reader
            .read_through_line(chrono::Utc::now().timestamp())
            .starts_with("Parent has read through #3"),
        "the child's seed line is the parent's, whatever the operator read"
    );

    // The parent's section lists the oldest unread lines and how to mark them.
    let section = crate::child_threads::section(&orch.db.local, &tree.parent_id).await;
    assert!(
        section.contains("#4 · unread — Latency line 4")
            && section.contains("#6 · unread")
            && !section.contains("#3 · unread")
            && !section.contains("#7 · unread")
            && section.contains("4 more unread headlines")
            && section.contains(&format!(
                "patch {CHILD}/db/headlines with {{seen:{{through:6}}}}"
            )),
        "{section}"
    );

    // At the cap, the oldest line the PARENT has read gives way, and one it
    // has not does not, though the operator has read it.
    for n in 11..=13 {
        let appended = append_headline(&tree, n).await.unwrap();
        assert!(
            appended.contains("which your parent has read"),
            "{appended}"
        );
    }
    assert_eq!(live_ids(&tree).await, (4..=13).collect::<Vec<_>>());
    let refused = append_headline(&tree, 14).await.unwrap_err().error;
    assert!(
        refused.contains("Parent has read through #3")
            && refused.contains(&format!("The oldest is {CHILD}/db/headlines/4")),
        "{refused}"
    );
    assert_eq!(int(orch, operator).await, Some(9));
}

/// Ask on `target`'s questions as `run`, without blocking; the report.
async fn ask(
    orch: &Orchestrator,
    run: &str,
    target: &str,
    payload: serde_json::Value,
) -> serde_json::Value {
    let request = McpCallbackRequest {
        run_id: Some(run.to_string()),
        tool: "write".to_string(),
        cwd: "/tmp".to_string(),
        payload: serde_json::json!({
            "changes": [{"target": format!("{target}/questions"), "mode": "append", "payload": payload}]
        }),
        ..Default::default()
    };
    serde_json::from_str(
        &cairn_core::internal::mcp::handlers::write::handle_write(orch, &request).await,
    )
    .unwrap()
}

fn question(text: &str, source: Option<&str>) -> serde_json::Value {
    let mut payload = serde_json::json!({
        "questions": [{"question": text, "options": []}],
        "blocking": false,
    });
    if let Some(source) = source {
        payload["source"] = serde_json::json!(source);
    }
    payload
}

fn asked_uri(report: &serde_json::Value) -> String {
    report["blocking"]["artifact_uri"]
        .as_str()
        .unwrap_or_else(|| panic!("not asked: {report}"))
        .to_string()
}

fn refusal(report: &serde_json::Value) -> String {
    report.to_string()
}

async fn prompt_of(orch: &Orchestrator, job: &str, segment: &str) -> String {
    text(
        orch,
        format!("SELECT id FROM prompts WHERE job_id = '{job}' AND uri_segment = '{segment}'"),
    )
    .await
    .unwrap()
}

/// The parent's session has an open turn its forwards are pinned to, as the
/// live process state would pin them, so an answer has a turn to reach.
async fn open_parent_turn(tree: &Tree) {
    let (session, run) = (&tree.parent_session, &tree.parent_run);
    for sql in [
        format!("INSERT INTO sessions (id, job_id, created_at, updated_at) VALUES ('s-parent', '{session}', 1, 1)"),
        format!("UPDATE jobs SET current_session_id = 's-parent' WHERE id = '{session}'"),
        format!("UPDATE runs SET session_id = 's-parent' WHERE id = '{run}'"),
        format!(
            "INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at) \
             VALUES ('t-parent', 's-parent', '{run}', '{session}', 1, 'running', 'initial', 1, 1)"
        ),
    ] {
        exec_sql(&tree.orch, sql).await;
    }
}

async fn pin_parent_questions(tree: &Tree) {
    exec_sql(
        &tree.orch,
        format!(
            "UPDATE prompts SET turn_id = 't-parent' WHERE job_id = '{}'",
            tree.parent_session
        ),
    )
    .await;
}

async fn told_parent(tree: &Tree) -> Vec<String> {
    tree.orch
        .db
        .local
        .query_all(
            "SELECT content FROM queued_messages WHERE job_id = ?1 ORDER BY rowid",
            (tree.parent_session.clone(),),
            |row| row.text(0),
        )
        .await
        .unwrap()
}

fn operator() -> cairn_core::turns::queries::ResolutionProvenance {
    cairn_core::turns::queries::ResolutionProvenance::new(
        cairn_common::identity::AppearanceTransport::AuthenticatedDesktop,
        None,
    )
}

/// A forward is accepted once, refused while open and refused from a thread
/// the question was not asked of; the operator answering the child directly
/// moots it and tells the parent, with the answer.
#[tokio::test]
async fn a_direct_answer_to_the_child_moots_the_parents_forward() {
    let tree = tree().await;
    let orch = &tree.orch;
    open_parent_turn(&tree).await;
    let child_q = asked_uri(
        &ask(
            orch,
            "run-latency",
            CHILD,
            question("Which percentile?", None),
        )
        .await,
    );
    assert_eq!(child_q, format!("{CHILD}/questions/q-1"));
    let child_prompt = prompt_of(orch, &tree.child_session, "q-1").await;

    let forwarded = ask(
        orch,
        &tree.parent_run,
        PARENT,
        question(
            "The latency child asks which percentile to drive.",
            Some(&child_q),
        ),
    )
    .await;
    let forward_q = asked_uri(&forwarded);
    assert!(
        forwarded
            .to_string()
            .contains(&format!("forwarding {child_q}")),
        "{forwarded}"
    );
    pin_parent_questions(&tree).await;
    let forward_prompt = prompt_of(orch, &tree.parent_session, "q-1").await;
    assert_eq!(
        text(orch, format!("SELECT source_prompt_id || ':' || asked_recipient_kind FROM prompts WHERE id = '{forward_prompt}'")).await,
        Some(format!("{child_prompt}:operator"))
    );
    assert_eq!(
        text(
            orch,
            format!("SELECT asked_recipient_kind FROM prompts WHERE id = '{child_prompt}'")
        )
        .await
        .as_deref(),
        Some("thread"),
        "the child asked its parent"
    );

    let twice = ask(
        orch,
        &tree.parent_run,
        PARENT,
        question("Again?", Some(&child_q)),
    )
    .await;
    assert!(
        refusal(&twice).contains(&format!("is already forwarded by {forward_q}")),
        "{twice}"
    );
    let (_, _, harness_run) = seed_thread_session_run(orch, &tree.project_id, "harness").await;
    let stranger = ask(
        orch,
        &harness_run,
        "cairn://p/cairn/harness",
        question("Mine?", Some(&child_q)),
    )
    .await;
    assert!(
        refusal(&stranger).contains("was not asked of you"),
        "{stranger}"
    );
    let relative = ask(
        orch,
        &tree.parent_run,
        PARENT,
        question("Relative?", Some("cairn:~/latency/questions/q-1")),
    )
    .await;
    assert!(
        refusal(&relative).contains("source takes the canonical URI"),
        "{relative}"
    );
    assert_eq!(
        int(
            orch,
            format!("SELECT COUNT(*) FROM prompts WHERE source_prompt_id = '{child_prompt}'")
        )
        .await,
        Some(1),
        "every refused forward wrote nothing"
    );

    cairn_core::internal::mcp::handlers::planning::answer_prompt_payload(
        orch,
        &child_prompt,
        &serde_json::json!({"answer": "Drive p95."}),
        operator(),
    )
    .await
    .unwrap();
    let stored = text(
        orch,
        format!("SELECT response FROM prompts WHERE id = '{forward_prompt}'"),
    )
    .await
    .unwrap();
    assert!(stored.contains(r#""form":"moot""#), "{stored}");
    let told = told_parent(&tree).await;
    assert!(
        told.iter().any(|message| message.contains(&forward_q)
            && message.contains("was closed as moot by the operator")
            && message.contains(&format!(
                "it forwards {child_q}, which they answered directly"
            ))
            && message.contains("Drive p95.")),
        "{told:?}"
    );
    let late = ask(
        orch,
        &tree.parent_run,
        PARENT,
        question("Late?", Some(&child_q)),
    )
    .await;
    assert!(refusal(&late).contains("is no longer open"), "{late}");
}

/// An answer to the parent's forward reaches the parent, and the child's
/// question stays open for the parent to answer in its own words.
#[tokio::test]
async fn an_answer_to_the_forward_wakes_the_parent_and_leaves_the_child_waiting() {
    let tree = tree().await;
    let orch = &tree.orch;
    open_parent_turn(&tree).await;
    let child_q = asked_uri(
        &ask(
            orch,
            "run-latency",
            CHILD,
            question("May I page the on-call?", None),
        )
        .await,
    );
    let child_prompt = prompt_of(orch, &tree.child_session, "q-1").await;
    ask(
        orch,
        &tree.parent_run,
        PARENT,
        question(
            "Latency wants to page the on-call. Allow it?",
            Some(&child_q),
        ),
    )
    .await;
    pin_parent_questions(&tree).await;
    let forward_prompt = prompt_of(orch, &tree.parent_session, "q-1").await;

    cairn_core::internal::mcp::handlers::planning::answer_prompt_payload(
        orch,
        &forward_prompt,
        &serde_json::json!({"answer": "Only after 22:00."}),
        operator(),
    )
    .await
    .unwrap();
    assert_eq!(
        text(
            orch,
            format!("SELECT response FROM prompts WHERE id = '{child_prompt}'")
        )
        .await,
        None,
        "the child's question waits for the parent's own answer"
    );
    let told = told_parent(&tree).await;
    assert!(
        told.iter()
            .any(|message| message.contains("Only after 22:00.")
                && message.contains(&format!(
                    "This question forwards {child_q}, which is still open"
                ))),
        "{told:?}"
    );
}
