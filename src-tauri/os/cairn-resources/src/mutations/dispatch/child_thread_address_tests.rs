//! A child thread's address reaches the child, never its parent (cairn/8796).
//!
//! A child parses as its parent's home with the child's name first in the
//! path, so every reader of a thread address has to split it through the
//! grammar. Each test here creates a real child the way production does (its
//! parent's session appends to `<parent>/threads`) and drives a flow with the
//! child's address and with its parent's.

use super::issue_mutation_tests::{
    add_issue, apply, apply_as_run, change_item, exec_sql, parent_thread_id_of, recipients_of,
    request, seed_running_node, seed_thread_session_run, seeded_orch,
};
use super::*;
use serde_json::json;

const PARENT: &str = "cairn://p/cairn/execution";
const CHILD: &str = "cairn://p/cairn/execution/latency";
const CHILD_RUN: &str = "run-latency";

struct Family {
    orch: Orchestrator,
    project_id: String,
    parent_id: String,
    parent_session: String,
    parent_run: String,
    child_id: String,
    child_session: String,
}

/// Thread `execution` with a live session, and its child `latency`, created
/// by the parent's own write and given a live session run `run-latency`.
async fn family() -> Family {
    let orch = seeded_orch().await;
    seed_running_node(&orch).await;
    let project_id = orch
        .db
        .local
        .query_opt_text("SELECT project_id FROM jobs WHERE id = 'job-stop'", ())
        .await
        .unwrap()
        .unwrap();
    let (parent_id, parent_session, parent_run) =
        seed_thread_session_run(&orch, &project_id, "execution").await;
    let created = apply_as_run(
        &orch,
        &change_item(
            &format!("{PARENT}/threads"),
            ChangeMode::Append,
            Some(json!({"name": "latency", "jurisdiction": "Latency metrics"})),
        ),
        &parent_run,
    )
    .await
    .unwrap();
    assert!(created.contains("is with the operator"), "{created}");
    cairn_core::operator_requests::create_thread::testing::accept_newest(&orch).await;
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
             VALUES ('{CHILD_RUN}', '{project_id}', '{child_session}', 'live', 3, 3)"
        ),
    )
    .await;
    Family {
        orch,
        project_id,
        parent_id,
        parent_session,
        parent_run,
        child_id,
        child_session,
    }
}

fn append(target: &str, payload: serde_json::Value) -> ChangeItem {
    change_item(target, ChangeMode::Append, Some(payload))
}

#[tokio::test]
async fn a_message_to_a_child_thread_reaches_the_child_and_not_its_parent() {
    let f = family().await;
    apply(
        &f.orch,
        &append(
            &format!("{CHILD}/messages"),
            json!({"content": "to the child"}),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        recipients_of(&f.orch, "to the child").await,
        vec![f.child_session.clone()]
    );

    // Named as a copy recipient, the child's address resolves to the child
    // beside its parent, not to the parent twice.
    apply(
        &f.orch,
        &append(
            &format!("{PARENT}/messages"),
            json!({"content": "to both", "cc": [CHILD]}),
        ),
    )
    .await
    .unwrap();
    let both = recipients_of(&f.orch, "to both").await;
    assert!(
        both.contains(&f.parent_session) && both.contains(&f.child_session),
        "{both:?}"
    );
}

/// The alert's recipients name the child by its address, and it is the child's
/// session the alert wakes; the parent's address still reaches the parent.
#[tokio::test]
async fn a_metric_the_child_owns_alerts_the_child() {
    let f = family().await;
    for (name, recipient) in [("latency.p99", CHILD), ("latency.p50", PARENT)] {
        apply_as_run(
            &f.orch,
            &append(
                "cairn://p/cairn/metrics",
                json!({
                    "name": name,
                    "push": true,
                    "alert": {"comparison": ">", "threshold": 10, "recipients": [recipient]}
                }),
            ),
            CHILD_RUN,
        )
        .await
        .unwrap_or_else(|error| panic!("{name}: {}", error.error));
        apply_as_run(
            &f.orch,
            &append(
                &format!("cairn://p/cairn/metrics/{name}"),
                json!({"value": 50}),
            ),
            CHILD_RUN,
        )
        .await
        .unwrap_or_else(|error| panic!("{name}: {}", error.error));
    }
    let owner: String = f
        .orch
        .db
        .local
        .query_opt_text(
            "SELECT owner_thread_id FROM metrics WHERE name = 'latency.p99'",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(owner, f.child_id);
    let alerted = f
        .orch
        .db
        .local
        .query_all(
            "SELECT r.recipient_job_id FROM messages m \
             JOIN message_recipients r ON r.message_id = m.id \
             WHERE m.id LIKE 'reconcile:metric:%' ORDER BY m.rowid",
            (),
            |row| cairn_core::internal::storage::RowExt::text(row, 0),
        )
        .await
        .unwrap();
    assert_eq!(
        alerted,
        vec![f.child_session.clone(), f.parent_session.clone()]
    );
}

/// `cairn:~/db` from the child's session is the child's store.
#[tokio::test]
async fn a_write_to_the_childs_home_lands_in_the_childs_store() {
    let f = family().await;
    apply_as_run(
        &f.orch,
        &change_item(
            "cairn:~/db",
            ChangeMode::Patch,
            Some(
                json!({"sql": "CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT); \
                INSERT INTO notes(body) VALUES ('kept by the child')"}),
            ),
        ),
        CHILD_RUN,
    )
    .await
    .unwrap_or_else(|error| panic!("{}", error.error));
    let read = |uri: String| {
        let orch = &f.orch;
        async move {
            crate::read::produce_cairn_resource(orch, &request(), &uri)
                .await
                .content
        }
    };
    let child = read(format!("{CHILD}/db/notes")).await;
    assert!(child.contains("kept by the child"), "{child}");
    let parent = read(format!("{PARENT}/db/notes")).await;
    assert!(!parent.contains("kept by the child"), "{parent}");
}

#[tokio::test]
async fn an_issue_adopts_a_child_thread_as_its_parent() {
    let f = family().await;
    let (issue_id, number) = add_issue(&f.orch, &f.project_id, "Adopted").await;
    for (thread_uri, thread_id) in [(CHILD, &f.child_id), (PARENT, &f.parent_id)] {
        apply(
            &f.orch,
            &change_item(
                &format!("cairn://p/cairn/{number}"),
                ChangeMode::Patch,
                Some(json!({"parent": thread_uri})),
            ),
        )
        .await
        .unwrap_or_else(|error| panic!("{thread_uri}: {}", error.error));
        assert_eq!(
            parent_thread_id_of(&f.orch, &issue_id).await.as_ref(),
            Some(thread_id)
        );
    }
}

/// A child endorses as itself, and its session reads its own channels.
#[tokio::test]
async fn a_child_thread_acts_as_itself() {
    let f = family().await;
    for (run, thread) in [
        (CHILD_RUN, &f.child_id),
        (f.parent_run.as_str(), &f.parent_id),
    ] {
        let request = McpCallbackRequest {
            run_id: Some(run.to_string()),
            tool: "write".into(),
            ..Default::default()
        };
        assert_eq!(
            cairn_core::issues::endorsement::endorsing_thread(&f.orch, &request)
                .await
                .as_ref(),
            Ok(thread),
            "{run}"
        );
    }
    for (home, thread) in [
        (CHILD.to_string(), CHILD),
        (format!("{CHILD}/task/explore"), CHILD),
        (PARENT.to_string(), PARENT),
    ] {
        match crate::channels::ChannelReader::from_home(&home, "job").unwrap() {
            crate::channels::ChannelReader::Thread { thread: read, .. } => {
                assert_eq!(read, thread, "{home}")
            }
            _ => panic!("{home} reads as a thread"),
        }
    }
    for thread in [CHILD, PARENT] {
        let feedback = crate::read::produce_cairn_resource(
            &f.orch,
            &request(),
            &format!("cairn://p/cairn/events/feedback?thread={thread}"),
        )
        .await
        .content;
        assert!(
            !feedback.contains("thread must be a thread URI"),
            "{thread}: {feedback}"
        );
    }
}
