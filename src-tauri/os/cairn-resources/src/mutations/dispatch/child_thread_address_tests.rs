use super::issue_mutation_tests::{
    add_issue, apply, apply_as_run, change_item, exec_sql, parent_thread_id_of, recipients_of,
    request, seed_running_node, seed_thread_session_run, seeded_orch,
};
use super::*;
use serde_json::json;

const PARENT: &str = "cairn://p/cairn/t/execution";
const CHILD: &str = "cairn://p/cairn/t/execution/latency";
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

#[tokio::test]
async fn a_marked_address_reaches_the_same_threads() {
    let f = family().await;
    apply(
        &f.orch,
        &append(
            "cairn://p/cairn/t/execution/latency/messages",
            json!({"content": "marked", "cc": ["cairn://p/cairn/execution"]}),
        ),
    )
    .await
    .unwrap();
    let reached = recipients_of(&f.orch, "marked").await;
    assert!(
        reached.contains(&f.parent_session) && reached.contains(&f.child_session),
        "{reached:?}"
    );
}

#[tokio::test]
async fn a_requested_and_a_renamed_thread_may_take_a_project_resources_name() {
    let f = family().await;
    let notice = |name: &str| {
        format!(
            "The thread's address is cairn://p/cairn/t/{name}; the flat form cairn://p/cairn/{name} resolves to the project resource instead"
        )
    };
    let ask = |name: &str| {
        append(
            "cairn://p/cairn/threads",
            json!({"name": name, "jurisdiction": "x"}),
        )
    };
    let plain = apply_as_run(&f.orch, &ask("triage"), &f.parent_run)
        .await
        .unwrap();
    assert!(!plain.contains("flat form"), "{plain}");
    let filed = apply_as_run(&f.orch, &ask("issues"), &f.parent_run)
        .await
        .unwrap();
    assert!(
        filed.contains("is with the operator") && filed.contains(&notice("issues")),
        "{filed}"
    );
    let issues =
        cairn_core::operator_requests::create_thread::testing::open_named(&f.orch, "issues").await;
    cairn_core::operator_requests::create_thread::testing::accept(&f.orch, &issues)
        .await
        .unwrap();
    cairn_core::operator_requests::create_thread::testing::drain(&f.orch).await;
    cairn_core::operator_requests::create_thread::testing::drain(&f.orch).await;
    assert_eq!(thread_names(&f.orch, "issues").await, 1);
    assert!(matches!(
        cairn_uri::parse_uri("cairn://p/cairn/issues"),
        Some(CairnResource::ProjectIssues { .. })
    ));

    let rename = |from: &str, to: &str| {
        change_item(
            &format!("cairn://p/cairn/t/{from}"),
            ChangeMode::Patch,
            Some(json!({ "name": to })),
        )
    };
    let renamed = apply(&f.orch, &rename("issues", "services")).await.unwrap();
    assert_eq!(
        renamed,
        format!(
            "Patched thread cairn://p/cairn/t/services. {}",
            notice("services")
        )
    );
    for refused in ["1234", "root", "t"] {
        assert!(
            apply(&f.orch, &rename("services", refused)).await.is_err(),
            "{refused}"
        );
        assert!(
            apply_as_run(&f.orch, &ask(refused), &f.parent_run)
                .await
                .is_err(),
            "{refused}"
        );
    }
    let plain = apply(&f.orch, &rename("services", "helpers"))
        .await
        .unwrap();
    assert_eq!(plain, "Patched thread cairn://p/cairn/t/helpers");
}

#[cfg(test)]
async fn thread_names(orch: &Orchestrator, name: &str) -> i64 {
    orch.db
        .local
        .query_opt_i64(
            "SELECT COUNT(*) FROM threads WHERE name = ?1 AND parent_thread_id IS NULL",
            (name.to_string(),),
        )
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn records_that_name_a_child_thread_name_it_beneath_its_parent() {
    let f = family().await;
    let (issue_id, number) = add_issue(&f.orch, &f.project_id, "Done").await;
    exec_sql(
        &f.orch,
        format!(
            "UPDATE issues SET parent_thread_id = '{}', status = 'done', done_at = 5 \
             WHERE id = '{issue_id}'",
            f.child_id
        ),
    )
    .await;
    let filing = cairn_core::internal::execution::filing::resolved_filing(&f.orch, "cairn", number)
        .await
        .unwrap()
        .expect("a done issue is resolved");
    assert_eq!(filing.parent.as_deref(), Some(CHILD));

    apply_as_run(
        &f.orch,
        &change_item(
            "cairn://p/cairn/notices",
            ChangeMode::Patch,
            Some(json!({
                "resource": "cairn://p/cairn/*/*/*/rebase",
                "text": "pinned by the child"
            })),
        ),
        CHILD_RUN,
    )
    .await
    .unwrap_or_else(|error| panic!("{}", error.error));
    let author = f
        .orch
        .db
        .local
        .query_opt_text("SELECT author FROM resource_notices", ())
        .await
        .unwrap();
    assert_eq!(author.as_deref(), Some(CHILD));
}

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
            |row| cairn_core_base::storage::RowExt::text(row, 0),
        )
        .await
        .unwrap();
    assert_eq!(
        alerted,
        vec![f.child_session.clone(), f.parent_session.clone()]
    );
}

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
