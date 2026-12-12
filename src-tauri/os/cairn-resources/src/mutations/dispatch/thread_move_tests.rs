//! Thread moves (tenet 1510, cairn/8965), driven through the thread-root
//! patch from the same tree `child_thread_reporting_tests` builds: a parent
//! `execution` with its child `latency`, each with a live session run.

use super::child_thread_reporting_tests::{
    append_headline, ask, asked_uri, forwarded_question, int, open_parent_turn, operator,
    pin_parent_questions, prompt_of, question, seen, text, told_of, told_parent, tree, Tree, CHILD,
    PARENT,
};
use super::issue_mutation_tests::{
    apply, apply_as_run, change_item, exec_sql, seed_thread_session_run,
};
use super::*;
use cairn_core::internal::storage::RowExt;
use serde_json::json;

const HARNESS: &str = "cairn://p/cairn/harness";

fn patch(target: &str, payload: serde_json::Value) -> ChangeItem {
    change_item(target, ChangeMode::Patch, Some(payload))
}

async fn as_operator(orch: &Orchestrator, item: &ChangeItem) -> ResourceMutationResult<String> {
    operator_change(orch, item, false).await
}

async fn preview_as_operator(
    orch: &Orchestrator,
    item: &ChangeItem,
) -> ResourceMutationResult<String> {
    operator_change(orch, item, true).await
}

#[cfg(test)]
async fn operator_change(
    orch: &Orchestrator,
    item: &ChangeItem,
    dry_run: bool,
) -> ResourceMutationResult<String> {
    let request = McpCallbackRequest {
        origin: Some(cairn_common::protocol::DispatchOrigin::DesktopOperator),
        tool: "change".to_string(),
        cwd: "/tmp".to_string(),
        ..Default::default()
    };
    dispatch_resource_change(orch, &request, 0, item, dry_run)
        .await
        .map(|change| change.summary)
}

/// How many messages to thread `thread_id` contain `needle`.
async fn told(orch: &Orchestrator, thread_id: &str, needle: &str) -> usize {
    orch.db
        .local
        .query_all(
            "SELECT content FROM messages WHERE channel_type = 'thread' AND channel_id = ?1",
            (thread_id.to_string(),),
            |row| row.text(0),
        )
        .await
        .unwrap()
        .iter()
        .filter(|message| message.contains(needle))
        .count()
}

async fn parent_of(orch: &Orchestrator, thread_id: &str) -> Option<String> {
    text(
        orch,
        format!("SELECT parent_thread_id FROM threads WHERE id = '{thread_id}'"),
    )
    .await
}

async fn revision(orch: &Orchestrator, thread_id: &str) -> i64 {
    int(
        orch,
        format!("SELECT hierarchy_revision FROM threads WHERE id = '{thread_id}'"),
    )
    .await
    .unwrap()
}

async fn harness(tree: &Tree) -> (String, String) {
    let (id, _, run) = seed_thread_session_run(&tree.orch, &tree.project_id, "harness").await;
    (id, run)
}

/// PR 2 test 1: a move changes the parent edge and nothing keyed by the
/// thread's id, and bumps the hierarchy revision of the thread, the parent it
/// left and the parent it joined; moving it back restores its home.
#[tokio::test]
async fn a_move_keeps_the_threads_identity_and_bumps_all_three_rows() {
    let tree = tree().await;
    let orch = &tree.orch;
    let (harness_id, _) = harness(&tree).await;
    append_headline(&tree, 1).await.unwrap();
    exec_sql(
        orch,
        format!(
            "INSERT INTO issues(id, project_id, number, title, parent_thread_id, status, created_at, updated_at)
             VALUES ('i-latency', '{}', 901, 'Latency probe', '{}', 'active', 1, 1)",
            tree.project_id, tree.child_id
        ),
    )
    .await;
    let ids = [&tree.child_id, &tree.parent_id, &harness_id];
    let mut before = Vec::new();
    for id in ids {
        before.push(revision(orch, id).await);
    }

    let moved = as_operator(orch, &patch(CHILD, json!({"parent": HARNESS})))
        .await
        .unwrap();
    assert!(
        moved.starts_with(&format!("Moved thread {CHILD} to {HARNESS}/latency.")),
        "{moved}"
    );
    for (id, was) in ids.into_iter().zip(before) {
        assert!(revision(orch, id).await > was, "{id}");
    }
    assert_eq!(
        parent_of(orch, &tree.child_id).await.as_deref(),
        Some(harness_id.as_str())
    );
    assert_eq!(
        text(
            orch,
            format!(
                "SELECT j.id FROM jobs j WHERE j.thread_id = '{}' AND {}",
                tree.child_id,
                cairn_core::threads::SESSION_JOB_SHAPE
            )
        )
        .await
        .as_deref(),
        Some(tree.child_session.as_str()),
        "the same session"
    );
    assert_eq!(
        text(
            orch,
            "SELECT parent_thread_id FROM issues WHERE id = 'i-latency'".into()
        )
        .await,
        Some(tree.child_id.clone()),
        "its issues stay its own"
    );
    let store = cairn_core::threads::db_store::open(&tree.child_id)
        .await
        .unwrap();
    assert_eq!(
        store
            .query_opt_i64("SELECT COUNT(*) FROM headlines", ())
            .await
            .unwrap(),
        Some(1),
        "the same private database"
    );

    as_operator(
        orch,
        &patch(&format!("{HARNESS}/latency"), json!({"parent": PARENT})),
    )
    .await
    .unwrap();
    assert_eq!(
        parent_of(orch, &tree.child_id).await,
        Some(tree.parent_id.clone())
    );
}

/// PR 2 test 2: a name already held where the thread would land is refused,
/// naming that address; the same patch with `name` lands atomically.
#[tokio::test]
async fn a_name_collision_is_refused_naming_the_holder_and_name_resolves_it() {
    let tree = tree().await;
    let orch = &tree.orch;
    cairn_core::threads::crud::create(
        &orch.db.local,
        cairn_db::models::CreateThread {
            project_id: tree.project_id.clone(),
            name: Some("latency".into()),
            jurisdiction: None,
            definition: None,
            model: None,
            parent_thread_id: None,
        },
    )
    .await
    .unwrap();
    let refused = as_operator(orch, &patch(CHILD, json!({"parent": null})))
        .await
        .unwrap_err()
        .error;
    assert!(
        refused.contains("cairn://p/cairn/latency is another thread's address")
            && refused.contains("Pass name"),
        "{refused}"
    );
    assert_eq!(
        parent_of(orch, &tree.child_id).await,
        Some(tree.parent_id.clone())
    );

    let moved = as_operator(
        orch,
        &patch(CHILD, json!({"parent": null, "name": "latency-metrics"})),
    )
    .await
    .unwrap();
    assert!(
        moved.contains("to cairn://p/cairn/latency-metrics."),
        "{moved}"
    );
    assert_eq!(parent_of(orch, &tree.child_id).await, None);
}

/// PR 2 test 3: one level deep, and every move that cannot be carried out.
#[tokio::test]
async fn moves_that_cannot_be_carried_out_are_refused_and_change_nothing() {
    let tree = tree().await;
    let orch = &tree.orch;
    harness(&tree).await;
    let (probe_id, _, _) = seed_thread_session_run(orch, &tree.project_id, "probe").await;
    apply_as_run(
        orch,
        &change_item(
            &format!("{PARENT}/threads"),
            ChangeMode::Append,
            Some(json!({"name": "archive", "jurisdiction": "Old runs"})),
        ),
        &tree.parent_run,
    )
    .await
    .unwrap();
    cairn_core::operator_requests::create_thread::testing::accept_newest(orch).await;
    as_operator(
        orch,
        &patch(&format!("{PARENT}/archive"), json!({"status": "closed"})),
    )
    .await
    .unwrap();

    let refused = as_operator(orch, &patch(PARENT, json!({"parent": HARNESS})))
        .await
        .unwrap_err()
        .error;
    assert!(
        refused.contains(&format!("{PARENT}/archive (closed)"))
            && refused.contains(CHILD)
            && refused.contains("one level deep")
            && refused.contains("{parent:\"<thread URI>\"}")
            && refused.contains("{parent:null}"),
        "{refused}"
    );

    exec_sql(
        orch,
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
         VALUES ('p-other', 'default', 'Other', 'other', '/tmp/other', 1, 1)"
            .into(),
    )
    .await;
    seed_thread_session_run(orch, "p-other", "elsewhere").await;
    exec_sql(
        orch,
        "UPDATE threads SET status = 'closed' WHERE name = 'harness'".into(),
    )
    .await;
    for (payload, expected) in [
        (json!({"parent": CHILD}), "is itself a child thread"),
        (
            json!({"parent": "cairn://p/other/elsewhere"}),
            "in another project",
        ),
        (json!({"parent": HARNESS}), "is closed"),
        (
            json!({"parent": "cairn://p/cairn/probe"}),
            "cannot be its own parent",
        ),
        (json!({"parent": PARENT, "name": "chat"}), "reserved"),
        (
            json!({"parent": PARENT, "status": "closed"}),
            "a move takes parent and name only",
        ),
    ] {
        let refused = as_operator(orch, &patch("cairn://p/cairn/probe", payload.clone()))
            .await
            .unwrap_err()
            .error;
        assert!(refused.contains(expected), "{payload}: {refused}");
    }
    let probe = "cairn://p/cairn/probe";
    let refused = preview_as_operator(orch, &patch(probe, json!({"parent": CHILD})))
        .await
        .unwrap_err()
        .error;
    assert!(refused.contains("is itself a child thread"), "{refused}");
    let would = preview_as_operator(orch, &patch(probe, json!({"parent": PARENT})))
        .await
        .unwrap();
    assert_eq!(
        would,
        format!(
            "Would move thread {probe} to {PARENT}/probe, reporting to {PARENT}. Preview only: nothing changed."
        )
    );
    assert_eq!(parent_of(orch, &probe_id).await, None);
    assert_eq!(
        int(orch, "SELECT COUNT(*) FROM thread_moves".into()).await,
        Some(0)
    );
}

/// PR 2 test 4: the operator moves any thread; a parent moves only its own
/// child; the child itself, a sibling, an unrelated thread and a write for no
/// thread are refused, and adopting a top-level thread is the operator's. Once
/// moved, the old parent cannot answer the child's question and the new one
/// can.
#[tokio::test]
async fn only_the_operator_or_the_childs_own_parent_moves_it() {
    let tree = tree().await;
    let orch = &tree.orch;
    let (harness_id, harness_run) = harness(&tree).await;
    seed_thread_session_run(orch, &tree.project_id, "probe").await;
    apply_as_run(
        orch,
        &change_item(
            &format!("{PARENT}/threads"),
            ChangeMode::Append,
            Some(json!({"name": "throughput", "jurisdiction": "Throughput"})),
        ),
        &tree.parent_run,
    )
    .await
    .unwrap();
    cairn_core::operator_requests::create_thread::testing::accept_newest(orch).await;
    let sibling = cairn_core::threads::ensure_thread_session(
        &orch.db.local,
        &text(
            orch,
            "SELECT id FROM threads WHERE name = 'throughput'".into(),
        )
        .await
        .unwrap(),
    )
    .await
    .unwrap();
    exec_sql(
        orch,
        format!(
            "INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at) \
             VALUES ('run-throughput', '{}', '{sibling}', 'live', 3, 3)",
            tree.project_id
        ),
    )
    .await;
    let promote = patch(CHILD, json!({"parent": null}));

    let nobody = apply(orch, &promote).await.unwrap_err().error;
    assert!(nobody.contains("acts for no thread"), "{nobody}");
    for (run, expected) in [
        ("run-latency", "a thread does not move itself"),
        (
            "run-throughput",
            "only cairn://p/cairn/execution/latency's parent",
        ),
        (
            harness_run.as_str(),
            "only cairn://p/cairn/execution/latency's parent",
        ),
    ] {
        let refused = apply_as_run(orch, &promote, run).await.unwrap_err().error;
        assert!(refused.contains(expected), "{run}: {refused}");
    }
    let adopt = apply_as_run(
        orch,
        &patch("cairn://p/cairn/probe", json!({"parent": PARENT})),
        &tree.parent_run,
    )
    .await
    .unwrap_err()
    .error;
    assert!(adopt.contains("adopting one is the operator's"), "{adopt}");

    let asked = asked_uri(
        &ask(
            orch,
            "run-latency",
            CHILD,
            question("Which percentile?", None),
        )
        .await,
    );
    apply_as_run(
        orch,
        &patch(CHILD, json!({"parent": HARNESS})),
        &tree.parent_run,
    )
    .await
    .unwrap();
    assert_eq!(parent_of(orch, &tree.child_id).await, Some(harness_id));
    let moved_q = asked.replace("/execution/", "/harness/");
    let answer = patch(&moved_q, json!({"answer": "p95"}));
    let old = apply_as_run(orch, &answer, &tree.parent_run)
        .await
        .unwrap_err()
        .error;
    assert!(
        old.contains("only cairn://p/cairn/harness answers them"),
        "{old}"
    );
    apply_as_run(orch, &answer, &harness_run).await.unwrap();

    as_operator(
        orch,
        &patch("cairn://p/cairn/probe", json!({"parent": HARNESS})),
    )
    .await
    .unwrap();
}

/// PR 2 test 5: a moved thread's former address, and the address of
/// something beneath it, resolve to its new home with the moved Adjusted line,
/// including `oldparent/child` after a promotion.
#[tokio::test]
async fn the_former_address_after_a_move_resolves_with_the_moved_line() {
    let tree = tree().await;
    let orch = &tree.orch;
    as_operator(orch, &patch(CHILD, json!({"parent": null})))
        .await
        .unwrap();
    let (canonical, adjustment) =
        cairn_core::threads::aliases::canonical_target(&orch.db, &format!("{CHILD}/questions"))
            .await
            .expect("the former address resolves");
    assert_eq!(canonical, "cairn://p/cairn/latency/questions");
    assert!(
        adjustment.reason.starts_with("the thread moved"),
        "{adjustment:?}"
    );
    assert_eq!(adjustment.received, format!("`{CHILD}`"));
}

/// PR 2 test 6: reparent, promote and adopt in turn. Each time the new
/// reader's headline cursor starts where the old one's stood and the old row
/// retires; the open question becomes the new reader's (a wake to a parent,
/// an entry for the operator); the old parent's forward of it closes as moot
/// with its reason; the answered question is untouched; and each side is told
/// once, a sweep after it telling nobody again.
#[tokio::test]
async fn a_move_hands_over_cursor_questions_and_forwards_in_every_direction() {
    let tree = tree().await;
    let orch = &tree.orch;
    let (harness_id, harness_run) = harness(&tree).await;
    let child = tree.child_id.as_str();
    open_parent_turn(&tree).await;
    for n in 1..=3 {
        append_headline(&tree, n).await.unwrap();
    }
    apply_as_run(orch, &seen(2), &tree.parent_run)
        .await
        .unwrap();
    ask(orch, "run-latency", CHILD, question("Old one?", None)).await;
    let answered = prompt_of(orch, &tree.child_session, "q-1").await;
    cairn_core::internal::mcp::handlers::planning::answer_prompt_payload(
        orch,
        &answered,
        &json!({"answer": "Done."}),
        operator(),
    )
    .await
    .unwrap();
    let answered_response = format!("SELECT response FROM prompts WHERE id = '{answered}'");
    let history = text(orch, answered_response.clone()).await;
    let child_q = asked_uri(
        &ask(
            orch,
            "run-latency",
            CHILD,
            question("Which percentile?", None),
        )
        .await,
    );
    let open = prompt_of(orch, &tree.child_session, "q-2").await;
    let forward_q = asked_uri(
        &ask(
            orch,
            &tree.parent_run,
            PARENT,
            question("Latency asks which percentile.", Some(&child_q)),
        )
        .await,
    );
    pin_parent_questions(&tree).await;
    let forward = prompt_of(orch, &tree.parent_session, "q-1").await;
    let cursors = format!(
        "SELECT group_concat(who || ':' || seen_through_id) FROM (
           SELECT parent_thread_id AS who, seen_through_id FROM parent_headline_cursors WHERE child_thread_id = '{child}'
           UNION ALL
           SELECT reader, seen_through_id FROM headline_read_cursors WHERE thread_id = '{child}')"
    );
    let wake = format!(
        "SELECT parent_thread_id || ':' || state FROM parent_wakes WHERE kind = 'question' AND source_id = '{open}'"
    );
    let entry = format!(
        "SELECT COUNT(*) FROM operator_notifications WHERE kind = 'question' AND source_id = '{open}' AND cause_open = 1"
    );

    // Reparented by the operator: execution -> harness.
    let moved = as_operator(orch, &patch(CHILD, json!({"parent": HARNESS})))
        .await
        .unwrap();
    let new_q = child_q.replace("/execution/", "/harness/");
    assert!(
        moved.contains(&format!(
            "Handed 1 open question from {PARENT} to {HARNESS}: {new_q}"
        )) && moved.contains(&format!(
            "Closed as moot the forward {PARENT} had opened to the operator: {forward_q}"
        )) && moved.contains(&format!(
            "Its headlines through #2 were read by {PARENT} and will not be shown to {HARNESS}."
        )),
        "{moved}"
    );
    assert_eq!(
        text(orch, cursors.clone()).await,
        Some(format!("{harness_id}:2"))
    );
    assert_eq!(
        text(orch, wake.clone()).await,
        Some(format!("{harness_id}:delivered"))
    );
    assert_eq!(int(orch, entry.clone()).await, Some(0));
    let forward_response = text(
        orch,
        format!("SELECT response FROM prompts WHERE id = '{forward}'"),
    )
    .await
    .unwrap();
    assert!(
        forward_response.contains(r#""form":"moot""#)
            && forward_response.contains("handed to cairn://p/cairn/harness by a move"),
        "{forward_response}"
    );
    assert_eq!(text(orch, answered_response.clone()).await, history);
    assert_eq!(told(orch, child, "You were moved by the operator").await, 1);
    assert_eq!(
        told(
            orch,
            &tree.parent_id,
            "moved to cairn://p/cairn/harness/latency"
        )
        .await,
        1
    );
    assert_eq!(
        told(orch, &tree.parent_id, "You were already sent 1 of these").await,
        1
    );
    assert_eq!(told(orch, &harness_id, "is now your child thread").await, 1);
    assert_eq!(told(orch, &harness_id, "Which percentile?").await, 1);
    assert_eq!(
        told(
            orch,
            &tree.parent_id,
            &format!(
                "You were already sent 1 of these as a message, under its old address {child_q}."
            )
        )
        .await,
        1
    );
    assert_eq!(
        told(
            orch,
            &harness_id,
            &format!("{PARENT} had forwarded {new_q} to the operator; that forward is closed.")
        )
        .await,
        1
    );
    assert_eq!(
        told(
            orch,
            &harness_id,
            &format!("Its charter was written under {PARENT}: Latency metrics.")
        )
        .await,
        1
    );
    let order: Vec<String> = orch
        .db
        .local
        .query_all(
            "SELECT content FROM messages WHERE channel_type = 'thread' AND channel_id = ?1 ORDER BY rowid",
            (harness_id.clone(),),
            |row| row.text(0),
        )
        .await
        .unwrap();
    let joined = order
        .iter()
        .position(|m| m.contains("is now your child thread"))
        .unwrap();
    let woken = order
        .iter()
        .position(|m| m.contains("Which percentile?"))
        .unwrap();
    assert!(
        joined < woken,
        "the new parent hears of its child before the child's question: {order:#?}"
    );

    // Promoted by its new parent: the operator reads it now.
    apply_as_run(
        orch,
        &patch(&format!("{HARNESS}/latency"), json!({"parent": null})),
        &harness_run,
    )
    .await
    .unwrap();
    assert_eq!(
        text(orch, cursors.clone()).await,
        Some("operator:2".to_string())
    );
    assert_eq!(
        text(orch, wake.clone()).await,
        Some(format!("{harness_id}:settled"))
    );
    assert_eq!(int(orch, entry.clone()).await, Some(1));
    assert_eq!(
        told(orch, &harness_id, "moved to cairn://p/cairn/latency").await,
        1
    );
    assert_eq!(told(orch, child, "## Reporting to the operator").await, 1);

    // Adopted back by the operator under execution.
    as_operator(
        orch,
        &patch("cairn://p/cairn/latency", json!({"parent": PARENT})),
    )
    .await
    .unwrap();
    assert_eq!(
        text(orch, cursors.clone()).await,
        Some(format!("{}:2", tree.parent_id))
    );
    assert_eq!(
        text(orch, wake.clone()).await,
        Some(format!("{}:delivered", tree.parent_id))
    );
    assert_eq!(int(orch, entry.clone()).await, Some(0));
    assert_eq!(
        told(orch, &tree.parent_id, "is now your child thread").await,
        1
    );
    assert_eq!(text(orch, answered_response).await, history);

    cairn_core::threads::moves::deliver_pending_move_notices(orch).await;
    assert_eq!(told(orch, child, "You were moved by").await, 3);
    assert_eq!(told(orch, &harness_id, "is now your child thread").await, 1);
}

/// PR 2 test 7: a failure inside the move's transaction leaves the thread at
/// its old home with no alias, journal, cursor or question change; a move cut
/// off after commit and before its notices is told by the sweep, once.
#[tokio::test]
async fn an_interrupted_move_changes_nothing_and_a_cut_off_one_is_told_once() {
    use cairn_core::threads::moves::{FAIL_BEFORE_COMMIT, SKIP_NOTICES};
    let tree = tree().await;
    let orch = &tree.orch;
    let child = tree.child_id.clone();
    append_headline(&tree, 1).await.unwrap();
    apply_as_run(orch, &seen(1), &tree.parent_run)
        .await
        .unwrap();
    ask(orch, "run-latency", CHILD, question("Still yours?", None)).await;
    let open = prompt_of(orch, &tree.child_session, "q-1").await;
    let state = format!(
        "SELECT (SELECT parent_thread_id FROM threads WHERE id = '{child}')
             || '|' || (SELECT COUNT(*) FROM thread_address_aliases WHERE thread_id = '{child}')
             || '|' || (SELECT COUNT(*) FROM thread_moves)
             || '|' || (SELECT group_concat(parent_thread_id || ':' || seen_through_id) FROM parent_headline_cursors WHERE child_thread_id = '{child}')
             || '|' || (SELECT COUNT(*) FROM headline_read_cursors WHERE thread_id = '{child}')
             || '|' || (SELECT parent_thread_id || ':' || state FROM parent_wakes WHERE source_id = '{open}')
             || '|' || (SELECT COUNT(*) FROM operator_notifications WHERE source_id = '{open}')"
    );
    let before = text(orch, state.clone()).await;

    FAIL_BEFORE_COMMIT.lock().unwrap().push(child.clone());
    let refused = as_operator(orch, &patch(CHILD, json!({"parent": null}))).await;
    FAIL_BEFORE_COMMIT.lock().unwrap().retain(|id| id != &child);
    assert!(refused.unwrap_err().error.contains("injected failure"));
    assert_eq!(text(orch, state).await, before);

    SKIP_NOTICES.lock().unwrap().push(child.clone());
    let moved = as_operator(orch, &patch(CHILD, json!({"parent": null}))).await;
    SKIP_NOTICES.lock().unwrap().retain(|id| id != &child);
    moved.unwrap();
    assert_eq!(
        int(
            orch,
            "SELECT COUNT(*) FROM thread_moves WHERE notices_delivered_at IS NULL".into()
        )
        .await,
        Some(1)
    );
    assert_eq!(told(orch, &child, "You were moved by").await, 0);
    for _ in 0..2 {
        cairn_core::threads::moves::deliver_pending_move_notices(orch).await;
    }
    assert_eq!(told(orch, &child, "You were moved by").await, 1);
    assert_eq!(
        told(orch, &tree.parent_id, "moved to cairn://p/cairn/latency").await,
        1
    );
    assert_eq!(
        int(
            orch,
            "SELECT COUNT(*) FROM thread_moves WHERE notices_delivered_at IS NULL".into()
        )
        .await,
        Some(0)
    );
}

/// PR 2 test 8 (tenet 1484): a headline counts toward the reader it had when
/// it was published, across moves: before the first move its first move's
/// old reader, between moves the reader the last one moved it to, and with no
/// moves its current parent.
#[tokio::test]
async fn headlines_are_attributed_to_their_reader_at_publication_across_moves() {
    let tree = tree().await;
    let orch = &tree.orch;
    let reader = |ts: &str| {
        let (child, ts) = (tree.child_id.clone(), ts.to_string());
        async move {
            orch.db
                .local
                .query_opt_text(
                    cairn_core::threads::moves::HEADLINE_READER_AT_SQL,
                    (child, ts),
                )
                .await
                .unwrap()
        }
    };
    assert_eq!(
        reader("2026-01-01T00:00:00Z").await,
        Some(tree.parent_id.clone())
    );

    as_operator(orch, &patch(CHILD, json!({"parent": null})))
        .await
        .unwrap();
    as_operator(
        orch,
        &patch("cairn://p/cairn/latency", json!({"parent": PARENT})),
    )
    .await
    .unwrap();
    // 2026-02-01 and 2026-03-01, in the order they were made.
    exec_sql(
        orch,
        format!(
            "UPDATE thread_moves SET at = CASE WHEN to_parent_id IS NULL THEN 1769904000 ELSE 1772323200 END
              WHERE thread_id = '{}'",
            tree.child_id
        ),
    )
    .await;
    assert_eq!(
        reader("2026-01-15T00:00:00Z").await,
        Some(tree.parent_id.clone()),
        "published under execution, before the promotion"
    );
    assert_eq!(
        reader("2026-02-15T00:00:00Z").await,
        None,
        "published while top-level: the operator's"
    );
    assert_eq!(
        reader("2026-03-15T00:00:00Z").await,
        Some(tree.parent_id.clone()),
        "published after the adoption"
    );
}

/// A moved thread can be deleted, and so can a top-level thread a child was
/// moved into, which takes that child with it: each deletion takes the
/// thread's move journal with it.
#[tokio::test]
async fn a_moved_thread_and_the_parent_it_joined_can_be_deleted() {
    let tree = tree().await;
    let orch = &tree.orch;
    let (harness_id, _) = harness(&tree).await;
    let (probe_id, _, _) = seed_thread_session_run(orch, &tree.project_id, "probe").await;
    as_operator(orch, &patch(CHILD, json!({"parent": HARNESS})))
        .await
        .unwrap();
    as_operator(
        orch,
        &patch("cairn://p/cairn/probe", json!({"parent": PARENT})),
    )
    .await
    .unwrap();
    let journal = |id: &str| format!("SELECT COUNT(*) FROM thread_moves WHERE thread_id = '{id}'");
    assert_eq!(int(orch, journal(&tree.child_id)).await, Some(1));
    assert_eq!(int(orch, journal(&probe_id)).await, Some(1));

    apply(
        orch,
        &change_item(&format!("{HARNESS}/latency"), ChangeMode::Delete, None),
    )
    .await
    .unwrap();
    apply(orch, &change_item(PARENT, ChangeMode::Delete, None))
        .await
        .unwrap();
    for id in [&tree.child_id, &probe_id, &tree.parent_id] {
        assert_eq!(
            int(
                orch,
                format!("SELECT COUNT(*) FROM threads WHERE id = '{id}'")
            )
            .await,
            Some(0),
            "{id}"
        );
        assert_eq!(int(orch, journal(id)).await, Some(0), "{id}");
    }
    assert_eq!(
        int(
            orch,
            format!("SELECT COUNT(*) FROM threads WHERE id = '{harness_id}'")
        )
        .await,
        Some(1),
        "the parent the deleted child had joined stays"
    );
}

/// A move moots the old parent's forward. The new parent may forward the
/// handed question again; closing the moved thread moots that forward once,
/// and deleting it afterwards tells neither parent anything more.
#[tokio::test]
async fn closing_and_deleting_a_moved_thread_moots_only_the_new_parents_forward() {
    let tree = tree().await;
    let orch = &tree.orch;
    let (child_q, _, forward_q, _) = forwarded_question(&tree).await;
    let (_, harness_session, harness_run) =
        seed_thread_session_run(orch, &tree.project_id, "harness").await;
    for sql in [
        format!("INSERT INTO sessions (id, job_id, created_at, updated_at) VALUES ('s-harness', '{harness_session}', 1, 1)"),
        format!("UPDATE jobs SET current_session_id = 's-harness' WHERE id = '{harness_session}'"),
        format!("UPDATE runs SET session_id = 's-harness' WHERE id = '{harness_run}'"),
        format!(
            "INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at) \
             VALUES ('t-harness', 's-harness', '{harness_run}', '{harness_session}', 1, 'running', 'initial', 1, 1)"
        ),
    ] {
        exec_sql(orch, sql).await;
    }

    as_operator(orch, &patch(CHILD, json!({"parent": HARNESS})))
        .await
        .unwrap();
    assert_eq!(told_of(&tree, &forward_q).await.len(), 1);
    let old_parent_heard = told_parent(&tree).await.len();
    let moved_q = child_q.replace("/execution/", "/harness/");
    let reforward_q = asked_uri(
        &ask(
            orch,
            &harness_run,
            HARNESS,
            question("Latency asks which percentile.", Some(&moved_q)),
        )
        .await,
    );
    exec_sql(
        orch,
        format!("UPDATE prompts SET turn_id = 't-harness' WHERE job_id = '{harness_session}'"),
    )
    .await;
    let reforward = prompt_of(orch, &harness_session, "q-1").await;
    let new_parent_heard = || async {
        orch.db
            .local
            .query_all(
                "SELECT content FROM queued_messages WHERE job_id = ?1 ORDER BY rowid",
                (harness_session.clone(),),
                |row| row.text(0),
            )
            .await
            .unwrap()
            .into_iter()
            .filter(|message| message.contains(&reforward_q))
            .collect::<Vec<_>>()
    };

    let moved = format!("{HARNESS}/latency");
    apply(orch, &patch(&moved, json!({"status": "closed"})))
        .await
        .unwrap();
    let stored = text(
        orch,
        format!("SELECT response FROM prompts WHERE id = '{reforward}'"),
    )
    .await
    .unwrap();
    assert!(stored.contains(r#""form":"moot""#), "{stored}");
    let heard = new_parent_heard().await;
    assert_eq!(heard.len(), 1, "the new parent is told once: {heard:?}");
    assert!(
        heard[0].contains(&format!(
            "it forwards {moved_q}, and the child thread that asked it was closed"
        )),
        "{heard:?}"
    );

    apply(orch, &change_item(&moved, ChangeMode::Delete, None))
        .await
        .unwrap();
    assert_eq!(new_parent_heard().await.len(), 1);
    assert_eq!(told_parent(&tree).await.len(), old_parent_heard);
}
