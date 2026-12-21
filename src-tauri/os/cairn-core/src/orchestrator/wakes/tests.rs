use super::child::{issue_recipients, issue_watchers};
use super::matching::matching_subscription;
use super::routing::child_attention_message;
use super::types::FACT_KIND_MESSAGE;

use crate::messages::queued::DeliveryUrgency;
use crate::orchestrator::attention_push::Wake;
use crate::orchestrator::Orchestrator;
use cairn_db::turso::params;

use super::*;
use std::sync::Arc;

use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::{RecordingProcessSpawner, TestServicesBuilder};
use cairn_core_base::storage::{LocalDb, RowExt, SearchIndex};
use tempfile::tempdir;

async fn migrated_db() -> LocalDb {
    cairn_core_base::storage::migrated_test_db("wakes.db").await
}

/// Write a thread's standing definition through the canonical update path and
/// name the session job it establishes — the derived trigger index these tests
/// inspect is rebuilt inside that one transaction.
async fn write_thread_definition(
    db: &LocalDb,
    thread_id: &str,
    definition: &str,
) -> Result<String, String> {
    update_thread(
        db,
        crate::models::UpdateThread {
            id: thread_id.to_string(),
            name: None,
            jurisdiction: None,
            definition: Some(Some(definition.to_string())),
            status: None,
            model: None,
        },
    )
    .await?;
    crate::threads::ensure_thread_session(db, thread_id).await
}

async fn update_thread(db: &LocalDb, input: crate::models::UpdateThread) -> Result<(), String> {
    crate::threads::crud::update(db, input)
        .await
        .map(|_| ())
        .map_err(|error| error.to_string())
}

#[tokio::test(flavor = "current_thread")]
async fn a_thread_child_establishes_and_reaches_its_thread_session() {
    let db = migrated_db().await;
    db.execute_script(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES('p','w','P','P','/tmp',1,1);
         INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
           VALUES('thread','p','general','active','none',1,1);
         INSERT INTO issues(id, project_id, number, title, status, progress, attention, parent_thread_id, created_at, updated_at)
           VALUES('child','p',2,'Child','active','active','none','thread',2,2);",
    )
    .await
    .unwrap();
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM jobs WHERE thread_id='thread'", ())
            .await
            .unwrap(),
        Some(0)
    );
    let recipient = coordinating_job_for_child_issue(&db, CHILD_URI)
        .await
        .unwrap()
        .expect("a dormant thread acquires a session before child attention is routed");
    assert_eq!(
        issue_watchers(&db, CHILD_URI).await.unwrap(),
        vec![recipient.clone()]
    );
    assert_eq!(
        coordinated_children_for_job(&db, &recipient)
            .await
            .unwrap()
            .open_uris(),
        vec![CHILD_URI.to_string()],
        "the /wakes inverse projection lists thread-parented children"
    );

    crate::orchestrator::attention_delivery::push_to_issue_watchers(
        &db,
        CHILD_URI,
        None,
        "cairn://p/p/2/1/builder/questions",
        Wake::Wake,
        crate::orchestrator::attention_push::Boundary::Event,
        "question:q1",
    )
    .await
    .unwrap();
    let pushes = crate::orchestrator::attention_push::list_pending(&db, &recipient)
        .await
        .unwrap();
    assert_eq!(pushes.len(), 1);
    assert_eq!(pushes[0].wake, Wake::Wake);
}

/// A thread child's recorded filer (`issues.parent_job_id`) never steers its
/// attention. Here the filer is a live, resumable root job on another issue,
/// exactly what would win were the spawner layer consulted on the thread axis;
/// the thread's own session is still the coordinator, watcher and inverse
/// projection owner. Re-parenting the child under an issue moves it to that
/// issue's coordinator, and a thread-session filer, sitting on no issue, is
/// passed over there too.
#[tokio::test(flavor = "current_thread")]
async fn a_thread_childs_recorded_filer_never_steers_its_attention() {
    let db = migrated_db().await;
    seed_job(&db).await;
    db.execute_script(
        "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
           VALUES('thread','p','general','active','none',1,1);
         INSERT INTO issues(id, project_id, number, title, status, progress, attention, parent_thread_id, created_at, updated_at)
           VALUES('child','p',2,'Child','active','active','none','thread',2,2);",
    )
    .await
    .unwrap();
    let session = crate::threads::ensure_thread_session(&db, "thread")
        .await
        .unwrap();

    for filer in ["j", session.as_str()] {
        stamp_spawning_node(&db, filer).await;
        assert_eq!(
            coordinating_job_for_child_issue(&db, CHILD_URI)
                .await
                .unwrap()
                .as_deref(),
            Some(session.as_str()),
            "filer {filer}: the thread session coordinates its child"
        );
        assert_eq!(
            issue_watchers(&db, CHILD_URI).await.unwrap(),
            vec![session.clone()],
            "filer {filer}"
        );
        assert_eq!(
            coordinated_children_for_job(&db, &session)
                .await
                .unwrap()
                .open_uris(),
            vec![CHILD_URI.to_string()],
            "filer {filer}"
        );
        assert!(coordinated_children_for_job(&db, "j")
            .await
            .unwrap()
            .open_uris()
            .is_empty());
    }

    db.execute(
        "UPDATE issues SET parent_issue_id = 'i', parent_thread_id = NULL WHERE id = 'child'",
        (),
    )
    .await
    .unwrap();
    assert_eq!(
        coordinating_job_for_child_issue(&db, CHILD_URI)
            .await
            .unwrap()
            .as_deref(),
        Some("j"),
        "re-parented, the child follows the issue's coordinator, not its thread filer"
    );
}

/// Closing a thread quiets the RECIPIENT, never the child's fact.
///
/// The distinction is the whole design: the child issue keeps producing
/// attention and every other watcher keeps receiving it; what disappears is the
/// derived coordinator on the thread axis, and it comes back on reopen without
/// anything being rebuilt.
#[tokio::test(flavor = "current_thread")]
async fn a_closed_thread_stops_coordinating_its_children_without_silencing_them() {
    let db = migrated_db().await;
    db.execute_script(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES('p','w','P','P','/tmp',1,1);
         INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
           VALUES('thread','p','general','closed','none',1,1);
         INSERT INTO issues(id, project_id, number, title, status, progress, attention, parent_thread_id, created_at, updated_at)
           VALUES('child','p',2,'Child','active','active','none','thread',2,2);
         INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
           VALUES('watcher-issue','p',3,'Watcher','active','active','none',3,3);
         INSERT INTO jobs(id, issue_id, project_id, status, node_name, uri_segment, current_session_id, created_at, updated_at)
           VALUES('j-watcher','watcher-issue','p','running','builder','builder','s-watcher',3,3);",
    )
    .await
    .unwrap();

    assert_eq!(
        coordinating_job_for_child_issue(&db, CHILD_URI)
            .await
            .unwrap(),
        None,
        "a closed thread is no derived coordinator"
    );
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM jobs WHERE thread_id='thread'", ())
            .await
            .unwrap(),
        Some(0),
        "and resolving that answer establishes no session behind the closure"
    );

    // An explicit watcher on the same child is untouched.
    super::store::subscribe(&db, "j-watcher", "issue", Some(CHILD_URI), None, "agent")
        .await
        .unwrap();
    assert_eq!(
        issue_watchers(&db, CHILD_URI).await.unwrap(),
        vec!["j-watcher".to_string()],
        "the child's own watchers keep receiving what it produces"
    );
    crate::orchestrator::attention_delivery::push_to_issue_watchers(
        &db,
        CHILD_URI,
        None,
        "cairn://p/p/2/1/builder/questions",
        Wake::Wake,
        crate::orchestrator::attention_push::Boundary::Event,
        "question:q1",
    )
    .await
    .unwrap();
    assert_eq!(
        crate::orchestrator::attention_push::list_pending(&db, "j-watcher")
            .await
            .unwrap()
            .len(),
        1
    );

    update_thread(
        &db,
        crate::models::UpdateThread {
            id: "thread".into(),
            name: None,
            jurisdiction: None,
            definition: None,
            status: Some(crate::models::ThreadStatus::Active),
            model: None,
        },
    )
    .await
    .unwrap();
    let recipient = coordinating_job_for_child_issue(&db, CHILD_URI)
        .await
        .unwrap()
        .expect("reopening restores the thread as its children's coordinator");
    assert!(
        issue_watchers(&db, CHILD_URI)
            .await
            .unwrap()
            .contains(&recipient),
        "and it takes its place beside the explicit watcher"
    );
}

/// A wake addressed at a closed thread's session is DROPPED, not delivered and
/// not consumed. A one-shot subscription the thread was holding when it closed
/// still fires on reopen — dormancy suspends delivery rather than spending it.
#[tokio::test(flavor = "current_thread")]
async fn a_targeted_wake_to_a_closed_thread_is_dropped_and_spends_nothing() {
    let db = migrated_db().await;
    db.execute_script(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES('p','w','P','P','/tmp',1,1);
         INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
           VALUES('thread','p','general','active','none',1,1);",
    )
    .await
    .unwrap();
    let job_id = crate::threads::ensure_thread_session(&db, "thread")
        .await
        .unwrap();
    seed_run(&db, &job_id).await;
    super::store::subscribe_one_shot(
        &db,
        &job_id,
        "process",
        Some("cairn://p/p/general/terminal/build"),
        None,
        "agent",
    )
    .await
    .unwrap();

    // Delivering the reopened wake resumes the thread's session, which cold-starts
    // its agent process; this test asserts routing, not process mechanics.
    let orch = test_orchestrator_with_services(
        db,
        TestServicesBuilder::new()
            .with_process(RecordingProcessSpawner::new().clone())
            .build(),
    );
    let exit_wake = || WakeEvent {
        source: WakeSource::Process {
            reference: "cairn://p/p/general/terminal/build".into(),
        },
        fact_kind: "exit".into(),
        detail_uri: None,
        delivery: WakeDelivery::Broadcast {
            message: "[Process update] build exited.".into(),
        },
        urgency: DeliveryUrgency::Queue,
        muted: MutedDelivery::Drop,
        fact_key: None,
    };

    set_thread_status(&orch.db.local, "closed").await;
    assert_eq!(
        route_wake(&orch, exit_wake()).await.unwrap(),
        WakeRouteAction::Dropped,
        "a closed thread's session is not a deliverable recipient"
    );
    assert_eq!(
        list_subscriptions_for_job(&orch.db.local, &job_id)
            .await
            .unwrap()
            .iter()
            .filter(|subscription| subscription.one_shot)
            .count(),
        1,
        "and the one-shot it was holding is not spent by the drop"
    );

    set_thread_status(&orch.db.local, "active").await;
    assert_eq!(
        route_wake(&orch, exit_wake()).await.unwrap(),
        WakeRouteAction::Delivered,
        "reopening restores wake delivery"
    );
}

async fn set_thread_status(db: &LocalDb, status: &str) {
    db.execute(
        "UPDATE threads SET status = ?1 WHERE id = 'thread'",
        params![status],
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn thread_definition_triggers_rebuild_and_route_to_a_new_session() {
    let db = migrated_db().await;
    db.execute_script(
        "
        INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
        INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
          VALUES('p','w','P','P','/tmp',1,1);
        INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
          VALUES('child','p',2,'Child','active','active','none',1,1);
        INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
          VALUES('thread','p','triage','active','none',1,1);
        ",
    )
    .await
    .unwrap();
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM jobs WHERE thread_id='thread'", ())
            .await
            .unwrap(),
        Some(0),
        "the definition write starts from a genuinely session-less thread"
    );

    let definition = serde_json::json!({
        "agent": "thread",
        "triggers": [{
            "fact": "attention",
            "detailUri": CHILD_URI,
            "status": ["merged", "closed", "failed"]
        }]
    })
    .to_string();
    let job_id = write_thread_definition(&db, "thread", &definition)
        .await
        .unwrap();
    seed_run(&db, &job_id).await;

    let derived = list_subscriptions_for_job(&db, &job_id)
        .await
        .unwrap()
        .into_iter()
        .filter(|subscription| subscription.id.starts_with(DERIVED_THREAD_ID_PREFIX))
        .collect::<Vec<_>>();
    assert_eq!(derived.len(), 1);
    assert_eq!(derived[0].source_ref.as_deref(), Some(CHILD_URI));
    assert_eq!(
        derived[0].fact_kinds.as_deref(),
        Some(&["resolved".into()][..])
    );

    // Delivering a wake to a session-less thread cold-starts its agent process
    // (the thread message-delivery path), so the orchestrator needs a spawner
    // that accepts the launch; this test asserts routing, not process mechanics.
    let orch = test_orchestrator_with_services(
        db,
        TestServicesBuilder::new()
            .with_process(RecordingProcessSpawner::new().clone())
            .build(),
    );
    let action = route_wake(
        &orch,
        WakeEvent {
            source: WakeSource::Issue {
                reference: CHILD_URI.into(),
            },
            fact_kind: "resolved".into(),
            detail_uri: Some(CHILD_URI.into()),
            delivery: WakeDelivery::Broadcast {
                message: "[Child update] resolved".into(),
            },
            urgency: DeliveryUrgency::Queue,
            muted: MutedDelivery::Drop,
            fact_key: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(action, WakeRouteAction::Delivered);

    orch.db
        .local
        .exclusive(|conn| {
            Box::pin(async move {
                conn.execute(
                    "CREATE TRIGGER fail_derived_thread_subscription
             BEFORE INSERT ON wake_subscriptions
             WHEN NEW.id LIKE 'derived:thread:%'
             BEGIN
               SELECT RAISE(FAIL, 'forced derived rebuild failure');
             END",
                    (),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    let failing_definition = serde_json::json!({
        "agent": "thread",
        "triggers": [{
            "fact": "attention",
            "detailUri": "cairn://p/p/3",
            "status": ["merged", "closed", "failed"]
        }]
    })
    .to_string();
    assert!(
        write_thread_definition(&orch.db.local, "thread", &failing_definition)
            .await
            .unwrap_err()
            .contains("forced derived rebuild failure")
    );
    assert_eq!(
        orch.db
            .local
            .query_one(
                "SELECT definition FROM threads WHERE id='thread'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap(),
        definition,
        "a failed rebuild rolls the definition write back"
    );
    let surviving = list_subscriptions_for_job(&orch.db.local, &job_id)
        .await
        .unwrap()
        .into_iter()
        .filter(|subscription| subscription.id.starts_with(DERIVED_THREAD_ID_PREFIX))
        .collect::<Vec<_>>();
    assert_eq!(surviving.len(), 1);
    assert_eq!(surviving[0].source_ref.as_deref(), Some(CHILD_URI));
    orch.db
        .local
        .exclusive(|conn| {
            Box::pin(async move {
                conn.execute("DROP TRIGGER fail_derived_thread_subscription", ())
                    .await?;
                Ok(())
            })
        })
        .await
        .unwrap();

    orch.db
        .local
        .execute(
            "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
             VALUES('duplicate','p','taken','active','none',1,1)",
            (),
        )
        .await
        .unwrap();
    assert!(update_thread(
        &orch.db.local,
        crate::models::UpdateThread {
            id: "thread".into(),
            name: Some("taken".into()),
            jurisdiction: None,
            definition: Some(Some(failing_definition.clone())),
            status: None,
            model: None,
        },
    )
    .await
    .unwrap_err()
    .contains("a thread named 'taken' already exists"));
    assert_eq!(
        orch.db
            .local
            .query_one(
                "SELECT definition FROM threads WHERE id='thread'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap(),
        definition,
        "a duplicate-name metadata failure rolls back the definition too"
    );
    assert_eq!(
        list_subscriptions_for_job(&orch.db.local, &job_id)
            .await
            .unwrap()
            .into_iter()
            .find(|subscription| subscription.id.starts_with(DERIVED_THREAD_ID_PREFIX))
            .and_then(|subscription| subscription.source_ref),
        Some(CHILD_URI.to_string()),
        "a duplicate-name metadata failure preserves the old derived index"
    );

    let rewritten = serde_json::json!({
        "agent": "thread",
        "triggers": []
    })
    .to_string();
    assert_eq!(
        write_thread_definition(&orch.db.local, "thread", &rewritten)
            .await
            .unwrap(),
        job_id,
        "definition rebuild reuses the live session"
    );
    assert!(
        list_subscriptions_for_job(&orch.db.local, &job_id)
            .await
            .unwrap()
            .into_iter()
            .all(|subscription| !subscription.id.starts_with(DERIVED_THREAD_ID_PREFIX)),
        "whole-index rebuild deletes stale derived rows"
    );
}

fn test_orchestrator(db: LocalDb) -> Orchestrator {
    test_orchestrator_with_services(db, TestServicesBuilder::new().build())
}

fn test_orchestrator_with_services(
    db: LocalDb,
    services: cairn_core_base::services::Services,
) -> Orchestrator {
    let temp = tempdir().unwrap();
    let config_dir = temp.keep();
    let index_path = config_dir.join("search-index.db");
    let db_state = Arc::new(DbState::new(
        Arc::new(db),
        Arc::new(SearchIndex::open_or_create(index_path).unwrap()),
    ));
    Orchestrator::builder(
        db_state,
        Arc::new(services),
        config_dir,
        crate::surface_testing::surface_ports(),
    )
    .build()
}

/// A run for `job_id`, so a delivery to it persists a direct message rather
/// than cold-starting an agent: these tests assert routing, not launches.
async fn seed_run(db: &LocalDb, job_id: &str) {
    db.execute(
        "INSERT INTO runs(id, project_id, job_id, created_at, updated_at) VALUES(?1, 'p', ?2, 1, 1)",
        params![format!("{job_id}-run"), job_id.to_string()],
    )
    .await
    .unwrap();
}

async fn seed_job(db: &LocalDb) {
    db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('p','w','P','P','/tmp',1,1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('i','p',1,'I','active','active','none',1,1);
            INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, created_at, updated_at) VALUES('j','p','i','complete','s',1,1);
            INSERT INTO runs(id, project_id, job_id, issue_id, created_at, updated_at) VALUES('j-run','p','j','i',1,1);
            ",
        )
        .await
        .unwrap();
}

async fn seed_second_job(db: &LocalDb) {
    db.execute(
            "INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, created_at, updated_at) VALUES('j2','p','i','complete','s2',2,2)",
            (),
        )
        .await
        .unwrap();
}

/// The child-attention fixture's child issue: `cairn://p/p/2`, parented to the
/// fixture issue `i` that `seed_job` puts jobs on.
const CHILD_URI: &str = "cairn://p/p/2";

async fn seed_child_issue(db: &LocalDb) {
    db.execute(
            "INSERT INTO issues(id, project_id, number, title, status, progress, attention, parent_issue_id, created_at, updated_at)
             VALUES('child','p',2,'Child','active','active','none','i',2,2)",
            (),
        )
        .await
        .unwrap();
}

/// A `plan>coordinator` execution on the fixture's parent issue `i`, plus the
/// child issue it owns.
///
/// Both agent nodes are recipe-root, both already hold a session, and both carry
/// the SAME `created_at` — that is not a convenience, it is how
/// `create_jobs_for_execution` mints a graph: one pass, one timestamp for every
/// node. Neither has started yet.
async fn seed_plan_coordinator_graph(db: &LocalDb) {
    db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('p','w','P','P','/tmp',1,1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('i','p',1,'I','active','active','none',1,1);
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
              VALUES('e1','plan-coordinator','i','p','running',5,1);
            INSERT INTO jobs(id, project_id, issue_id, execution_id, node_name, status, current_session_id, created_at, updated_at)
              VALUES('planner','p','i','e1','planner','pending','s-planner',5,5);
            INSERT INTO jobs(id, project_id, issue_id, execution_id, node_name, status, current_session_id, created_at, updated_at)
              VALUES('coordinator','p','i','e1','coordinator','pending','s-coord',5,5);
            ",
        )
        .await
        .unwrap();
    seed_child_issue(db).await;
}

/// Record `job_id` as the node that filed the fixture's child issue, the way
/// `create_issue_row` stamps it.
async fn stamp_spawning_node(db: &LocalDb, job_id: &str) {
    let job_id = job_id.to_string();
    db.write(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE issues SET parent_job_id = ?1 WHERE id = 'child'",
                params![job_id.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

async fn gate_owner_of(db: &LocalDb, issue_id: &str) -> cairn_attention::wakes::GateOwner {
    let issue_id = issue_id.to_string();
    db.read(move |conn| {
        let issue_id = issue_id.clone();
        Box::pin(async move { super::child::gate_owner_for_child_conn(conn, &issue_id).await })
    })
    .await
    .unwrap()
}

async fn set_issue_status(db: &LocalDb, issue_id: &str, status: &str) {
    db.execute(
        "UPDATE issues SET status = ?2 WHERE id = ?1",
        params![issue_id.to_string(), status.to_string()],
    )
    .await
    .unwrap();
}

/// Active thread `thread` > issue `i` (builder `j`, complete, with a session)
/// > the fixture child, filed by `j`. Returns the thread's session job.
async fn seed_thread_parent_chain(db: &LocalDb) -> String {
    seed_job(db).await;
    db.execute_script(
        "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
           VALUES('thread','p','general','active','none',1,1);
         UPDATE issues SET parent_thread_id = 'thread' WHERE id = 'i';",
    )
    .await
    .unwrap();
    seed_child_issue(db).await;
    stamp_spawning_node(db, "j").await;
    crate::threads::ensure_thread_session(db, "thread")
        .await
        .unwrap()
}

/// A planner on the fixture child holding an unanswered question and an
/// unconfirmed plan, so a `question:` and a `review:` push about the child are
/// both live.
async fn seed_child_planner_asking(db: &LocalDb) {
    db.execute_script(
        "INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, created_at, updated_at)
           VALUES('child-job','p','child','running','cs',2,2);
         INSERT INTO runs(id, project_id, job_id, issue_id, created_at, updated_at)
           VALUES('child-run','p','child-job','child',2,2);
         INSERT INTO prompts(id, run_id, questions, response, created_at)
           VALUES('q','child-run','[]',NULL,2);
         INSERT INTO artifacts
           (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed, created_at, updated_at)
           VALUES('a-plan','child-job','plan',1,'{}',1,'plan',0,2,2);",
    )
    .await
    .unwrap();
}

const CHILD_QUESTION_KEY: &str = "question:cairn://p/p/2/1/planner/questions/q";
const CHILD_REVIEW_KEY: &str = "review:cairn://p/p/2";

/// A pending question push and a delivered, unconfirmed review push about the
/// fixture child, both held by `recipient`.
async fn seed_child_pushes_on(db: &LocalDb, recipient: &str) {
    db.execute(
        "INSERT INTO attention_pushes
           (id, recipient, content_ref, wake, boundary, \"key\", created_at, delivered_event_id, fingerprint)
         VALUES ('push-q', ?1, 'cairn://p/p/2/1/planner/questions/q', 'wake', 'event', ?2, 3, NULL, NULL),
                ('push-r', ?1, 'cairn://p/p/2/1/planner', 'wake', 'turn', ?3, 3, 'event-1', 'head-1')",
        params![recipient.to_string(), CHILD_QUESTION_KEY, CHILD_REVIEW_KEY],
    )
    .await
    .unwrap();
}

async fn push_count(db: &LocalDb, filter: &str, recipient: &str) -> i64 {
    db.query_opt_i64(
        format!("SELECT COUNT(*) FROM attention_pushes WHERE recipient = ?1 AND {filter}"),
        params![recipient.to_string()],
    )
    .await
    .unwrap()
    .unwrap_or(0)
}

/// A merged parent issue's builder can never run again, so its child's gate
/// passes to the thread the parent hangs from: routing, the `/wakes`
/// projection and confirm authority all name the thread, never the builder.
#[tokio::test(flavor = "current_thread")]
async fn a_resolved_parents_child_is_owned_by_the_thread_above_it() {
    use cairn_attention::wakes::GateOwner;
    let db = migrated_db().await;
    let session = seed_thread_parent_chain(&db).await;
    assert_eq!(
        gate_owner_of(&db, "child").await,
        GateOwner::Job("j".into()),
        "while the parent is open its spawner owns the child"
    );

    set_issue_status(&db, "i", "merged").await;
    assert_eq!(
        gate_owner_of(&db, "child").await,
        GateOwner::Thread("thread".into())
    );
    assert_eq!(
        coordinating_job_for_child_issue(&db, CHILD_URI)
            .await
            .unwrap()
            .as_deref(),
        Some(session.as_str())
    );
    assert_eq!(
        coordinated_children_for_job(&db, &session)
            .await
            .unwrap()
            .open_uris(),
        vec![CHILD_URI.to_string()],
        "the thread lists the grandchild it inherited"
    );
    assert!(coordinated_children_for_job(&db, "j")
        .await
        .unwrap()
        .open
        .is_empty());

    let (owner, label) = db
        .read(|conn| {
            Box::pin(
                async move { crate::execution::checkpoints::gate_owner_conn(conn, "child").await },
            )
        })
        .await
        .unwrap();
    assert_eq!(owner, GateOwner::Thread("thread".into()));
    assert!(
        label
            .as_deref()
            .is_some_and(|label| label.ends_with("/general")),
        "the gate reads as awaiting the thread: {label:?}"
    );
}

/// Past a resolved parent the next issue up answers with the same two layers:
/// its spawner of the parent when still valid, else its newest live root job.
#[tokio::test(flavor = "current_thread")]
async fn a_resolved_parents_child_is_owned_by_the_open_issue_above_it() {
    use cairn_attention::wakes::GateOwner;
    let db = migrated_db().await;
    seed_job(&db).await;
    db.execute_script(
        "INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
           VALUES('g','p',3,'G','active','active','none',1,1);
         INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, started_at, created_at, updated_at)
           VALUES('g-old','p','g','complete','sg1',1,1,1);
         INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, started_at, created_at, updated_at)
           VALUES('g-new','p','g','complete','sg2',5,5,5);
         UPDATE issues SET parent_issue_id = 'g', status = 'merged' WHERE id = 'i';",
    )
    .await
    .unwrap();
    seed_child_issue(&db).await;
    stamp_spawning_node(&db, "j").await;
    assert_eq!(
        gate_owner_of(&db, "child").await,
        GateOwner::Job("g-new".into())
    );

    db.execute(
        "UPDATE issues SET parent_job_id = 'g-old' WHERE id = 'i'",
        (),
    )
    .await
    .unwrap();
    assert_eq!(
        gate_owner_of(&db, "child").await,
        GateOwner::Job("g-old".into()),
        "the parent's own spawner is consulted at its level"
    );
}

/// The walk ends at the operator: under a closed thread, above a resolved root,
/// and around a cyclic ancestry, which must also terminate.
#[tokio::test(flavor = "current_thread")]
async fn an_ancestry_with_no_live_owner_ends_at_the_operator() {
    use cairn_attention::wakes::GateOwner;
    let db = migrated_db().await;
    seed_thread_parent_chain(&db).await;
    set_issue_status(&db, "i", "merged").await;
    set_thread_status(&db, "closed").await;
    assert_eq!(gate_owner_of(&db, "child").await, GateOwner::Operator);

    db.execute(
        "UPDATE issues SET parent_thread_id = NULL WHERE id = 'i'",
        (),
    )
    .await
    .unwrap();
    assert_eq!(
        gate_owner_of(&db, "child").await,
        GateOwner::Operator,
        "a resolved root parent"
    );

    db.execute_script(
        "INSERT INTO issues(id, project_id, number, title, status, progress, attention, parent_issue_id, created_at, updated_at)
           VALUES('q','p',3,'Q','merged','active','none','i',1,1);
         UPDATE issues SET parent_issue_id = 'q' WHERE id = 'i';",
    )
    .await
    .unwrap();
    assert_eq!(gate_owner_of(&db, "child").await, GateOwner::Operator);
    assert!(coordinated_children_for_job(&db, "j")
        .await
        .unwrap()
        .open
        .is_empty());
    assert_eq!(
        super::child::hand_off_child_attention(&db, "i")
            .await
            .unwrap(),
        Default::default()
    );
}

/// An open parent whose only job failed has nothing able to act on it, so its
/// child's gate passes up just as a resolved parent's does.
#[tokio::test(flavor = "current_thread")]
async fn an_open_parent_with_no_live_job_passes_its_child_up() {
    let db = migrated_db().await;
    seed_thread_parent_chain(&db).await;
    db.execute("UPDATE jobs SET status = 'failed' WHERE id = 'j'", ())
        .await
        .unwrap();
    assert_eq!(
        gate_owner_of(&db, "child").await,
        cairn_attention::wakes::GateOwner::Thread("thread".into())
    );
}

fn handoff(woken: &[&str], reviews_owed: &[&str]) -> cairn_attention::wakes::ChildAttentionHandoff {
    cairn_attention::wakes::ChildAttentionHandoff {
        woken: woken.iter().map(|job| job.to_string()).collect(),
        reviews_owed: reviews_owed.iter().map(|id| id.to_string()).collect(),
    }
}

/// Resolving the parent moves the pending question its builder still owes to
/// the thread that now owns the child and wakes it, names the child whose
/// review the builder held for re-evaluation, and a second pass moves nothing.
#[tokio::test(flavor = "current_thread")]
async fn resolving_a_parent_hands_its_childs_owed_attention_up() {
    let db = migrated_db().await;
    let session = seed_thread_parent_chain(&db).await;
    seed_child_planner_asking(&db).await;
    seed_child_pushes_on(&db, "j").await;
    set_issue_status(&db, "i", "merged").await;

    assert_eq!(
        super::child::hand_off_child_attention(&db, "i")
            .await
            .unwrap(),
        handoff(&[&session], &["child"])
    );
    let keys: Vec<String> = crate::orchestrator::attention_push::list_pending(&db, &session)
        .await
        .unwrap()
        .into_iter()
        .map(|push| push.key)
        .collect();
    assert_eq!(keys, vec![CHILD_QUESTION_KEY.to_string()]);
    assert_eq!(
        push_count(&db, "delivered_event_id IS NULL", "j").await,
        0,
        "the builder's undelivered question moved rather than copied"
    );
    assert_eq!(
        push_count(&db, "delivered_event_id IS NOT NULL", "j").await,
        1,
        "its delivery history stays"
    );

    assert_eq!(
        super::child::hand_off_child_attention(&db, "i")
            .await
            .unwrap(),
        handoff(&[], &["child"])
    );
    assert_eq!(push_count(&db, "1", &session).await, 1);
}

async fn review_rows(db: &LocalDb, recipient: &str) -> Vec<(String, String)> {
    let recipient = recipient.to_string();
    db.read(move |conn| {
        let recipient = recipient.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT COALESCE(fingerprint, ''), wake FROM attention_pushes
                      WHERE recipient = ?1 AND \"key\" = ?2 ORDER BY rowid",
                    params![recipient.as_str(), CHILD_REVIEW_KEY],
                )
                .await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push((row.text(0)?, row.text(1)?));
            }
            Ok(out)
        })
    })
    .await
    .unwrap()
}

/// The builder's stored review is neither copied nor trusted: resolution
/// re-evaluates the child, which emits its current head to the thread at the
/// level a normal emission reaches it. The builder's muted, passive row says
/// nothing about the thread, and a same-key row the thread already held at the
/// same timestamp is superseded by the current head rather than compared.
#[tokio::test(flavor = "current_thread")]
async fn a_handoff_re_emits_the_childs_current_review_at_the_new_owners_level() {
    let db = migrated_db().await;
    let session = seed_thread_parent_chain(&db).await;
    seed_child_planner_asking(&db).await;
    seed_child_pushes_on(&db, "j").await;
    db.execute_script(
        "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
           VALUES('child-exec','plan','child','p','running',2,1);
         UPDATE jobs SET status = 'complete', execution_id = 'child-exec', uri_segment = 'planner',
                         node_name = 'planner'
          WHERE id = 'child-job';
         UPDATE attention_pushes SET wake = 'passive', delivered_event_id = NULL WHERE id = 'push-r';",
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO attention_pushes
           (id, recipient, content_ref, wake, boundary, \"key\", created_at, fingerprint)
         VALUES ('push-old', ?1, 'cairn://p/p/2/1/planner', 'passive', 'event', ?2, 3, 'head-0')",
        params![session.clone(), CHILD_REVIEW_KEY],
    )
    .await
    .unwrap();
    set_issue_status(&db, "i", "merged").await;
    let orch = test_orchestrator(db);
    let db = &orch.db.local;

    let owed = super::child::hand_off_child_attention(db, "i")
        .await
        .unwrap();
    assert_eq!(owed.reviews_owed, vec!["child".to_string()]);
    for child in &owed.reviews_owed {
        crate::orchestrator::lifecycle::evaluate_review_readiness(&orch, child).await;
    }
    assert_eq!(
        review_rows(db, &session).await,
        vec![("artifact:1:2".to_string(), "wake".to_string())]
    );
}

/// A question key names one ask: an owner that already holds a row for it is
/// not handed it again, and the builder's pending copy is dropped.
#[tokio::test(flavor = "current_thread")]
async fn a_question_the_new_owner_already_holds_is_not_handed_again() {
    let db = migrated_db().await;
    let session = seed_thread_parent_chain(&db).await;
    seed_child_planner_asking(&db).await;
    seed_child_pushes_on(&db, "j").await;
    db.execute(
        "INSERT INTO attention_pushes
           (id, recipient, content_ref, wake, boundary, \"key\", created_at, delivered_event_id)
         VALUES ('push-held', ?1, 'cairn://p/p/2/1/planner/questions/q', 'wake', 'event', ?2, 3, 'event-2')",
        params![session.clone(), CHILD_QUESTION_KEY],
    )
    .await
    .unwrap();
    set_issue_status(&db, "i", "merged").await;

    assert_eq!(
        super::child::hand_off_child_attention(&db, "i")
            .await
            .unwrap(),
        handoff(&[], &["child"])
    );
    assert_eq!(push_count(&db, "1", &session).await, 1);
    assert_eq!(push_count(&db, "delivered_event_id IS NULL", "j").await, 0);
}

/// The builder's own mute made its question passive; the thread, unmuted, is
/// woken as a fresh emission would wake it.
#[tokio::test(flavor = "current_thread")]
async fn a_passive_question_wakes_an_unmuted_new_owner() {
    let db = migrated_db().await;
    let session = seed_thread_parent_chain(&db).await;
    seed_child_planner_asking(&db).await;
    seed_child_pushes_on(&db, "j").await;
    db.execute(
        "UPDATE attention_pushes SET wake = 'passive' WHERE id = 'push-q'",
        (),
    )
    .await
    .unwrap();
    set_issue_status(&db, "i", "merged").await;

    assert_eq!(
        super::child::hand_off_child_attention(&db, "i")
            .await
            .unwrap()
            .woken,
        vec![session.clone()]
    );
    let pending = crate::orchestrator::attention_push::list_pending(&db, &session)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].wake, Wake::Wake);
}

/// An owner that unsubscribed from the child is not handed what the next
/// emission would not bring it; the push stays where it was.
#[tokio::test(flavor = "current_thread")]
async fn a_handoff_respects_the_new_owners_unsubscribe() {
    let db = migrated_db().await;
    let session = seed_thread_parent_chain(&db).await;
    seed_child_planner_asking(&db).await;
    seed_child_pushes_on(&db, "j").await;
    unsubscribe_matching(&db, &session, "issue", Some(CHILD_URI), "agent")
        .await
        .unwrap();
    set_issue_status(&db, "i", "merged").await;

    assert!(super::child::hand_off_child_attention(&db, "i")
        .await
        .unwrap()
        .woken
        .is_empty());
    assert_eq!(push_count(&db, "1", &session).await, 0);
    assert_eq!(push_count(&db, "delivered_event_id IS NULL", "j").await, 1);
}

/// Attention stranded on an issue that resolved earlier moves when the next
/// issue up resolves: the handoff reaches through resolved intermediates.
#[tokio::test(flavor = "current_thread")]
async fn resolving_an_ancestor_hands_off_attention_stranded_below_it() {
    let db = migrated_db().await;
    seed_job(&db).await;
    db.execute_script(
        "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
           VALUES('thread','p','general','active','none',1,1);
         INSERT INTO issues(id, project_id, number, title, status, progress, attention, parent_thread_id, created_at, updated_at)
           VALUES('g','p',3,'G','active','active','none','thread',1,1);
         INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, created_at, updated_at)
           VALUES('g-job','p','g','complete','sg',1,1);
         UPDATE issues SET parent_issue_id = 'g', status = 'merged' WHERE id = 'i';
         INSERT INTO issues(id, project_id, number, title, status, progress, attention, parent_issue_id, created_at, updated_at)
           VALUES('c1','p',4,'C1','merged','active','none','i',1,1);",
    )
    .await
    .unwrap();
    seed_child_issue(&db).await;
    db.execute(
        "UPDATE issues SET parent_issue_id = 'c1' WHERE id = 'child'",
        (),
    )
    .await
    .unwrap();
    seed_child_planner_asking(&db).await;
    seed_child_pushes_on(&db, "j").await;
    assert_eq!(
        gate_owner_of(&db, "child").await,
        cairn_attention::wakes::GateOwner::Job("g-job".into())
    );

    set_issue_status(&db, "g", "merged").await;
    let session = crate::threads::ensure_thread_session(&db, "thread")
        .await
        .unwrap();
    assert_eq!(
        super::child::hand_off_child_attention(&db, "g")
            .await
            .unwrap(),
        handoff(&[&session], &["child"])
    );
    assert_eq!(
        push_count(
            &db,
            "delivered_event_id IS NULL AND retired_at IS NULL",
            &session
        )
        .await,
        1
    );
    assert_eq!(push_count(&db, "delivered_event_id IS NULL", "j").await, 0);
}

struct QueueableNodeFixture {
    job_id: &'static str,
    run_id: &'static str,
    issue_uri: &'static str,
    terminal_uri: &'static str,
}

/// Seed a deliverable node whose wake delivery path queues but does not
/// resume/spawn.
///
/// The fixture includes a complete execution/session/run graph and a running
/// head turn. That makes the node deliverable (`latest_run_for_job` resolves
/// a recipient run) while `nudge_job_for_urgency` sees an active turn and
/// leaves Queue/Steer wakes pending for the next prompt boundary. Insert the
/// turn before updating `jobs.current_turn_id`; FK enforcement rejects the
/// opposite order.
async fn seed_queueable_node(db: &LocalDb) -> QueueableNodeFixture {
    db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('p','w','P','P','/tmp',1,1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('i','p',1,'I','active','active','none',1,1);
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES('e','recipe','i','p','running',1,1);
            INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment, branch, status, current_session_id, created_at, updated_at) VALUES('j','e','builder','i','p','builder','builder','agent/builder','running','s',1,1);
            INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at) VALUES('s','j','claude','open',1,1,1);
            INSERT INTO runs(id, project_id, issue_id, job_id, session_id, status, created_at, updated_at) VALUES('r','p','i','j','s','live',1,1);
            INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, started_at, updated_at) VALUES('t','s','r','j',1,'running','initial',1,1,1);
            UPDATE jobs SET current_turn_id = 't' WHERE id = 'j';
            ",
        )
        .await
        .unwrap();

    QueueableNodeFixture {
        job_id: "j",
        run_id: "r",
        issue_uri: "cairn://p/p/1",
        terminal_uri: "cairn://p/p/1/1/builder/terminal/run-1",
    }
}

#[tokio::test(flavor = "current_thread")]
async fn queueable_node_delivers_wake_without_resuming_or_spawning() {
    let db = migrated_db().await;
    let fixture = seed_queueable_node(&db).await;
    subscribe_one_shot(
        &db,
        fixture.job_id,
        "process",
        Some(fixture.terminal_uri),
        Some(&["terminal_exit".to_string()]),
        "agent",
    )
    .await
    .unwrap();
    let recorder = RecordingProcessSpawner::new();
    let orch = test_orchestrator_with_services(
        db,
        TestServicesBuilder::new()
            .with_process(recorder.clone())
            .build(),
    );

    let action = route_terminal_exit_async(
        &orch,
        "run-1",
        fixture.terminal_uri,
        Some(0),
        Some(12),
        Some("ok"),
        None,
        None,
    )
    .await
    .unwrap();

    assert_eq!(action, WakeRouteAction::Delivered);
    assert_eq!(
        recorder.spawn_count(),
        0,
        "queue wake must not resume/spawn"
    );
    assert_eq!(recorder.run_count(), 0, "queue wake must not run a process");
    let rows = orch
            .db
            .local
            .query_all(
                "SELECT sender_name, content FROM messages WHERE channel_type='direct' AND id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = ?1)",
                params![fixture.run_id],
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "system");
    assert!(rows[0].1.contains(fixture.terminal_uri));
    assert!(
        list_subscriptions_for_job(&orch.db.local, fixture.job_id)
            .await
            .unwrap()
            .is_empty(),
        "one-shot wake is consumed after delivery"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn queueable_node_fixture_can_drive_issue_wakes_without_tribal_setup() {
    let db = migrated_db().await;
    let fixture = seed_queueable_node(&db).await;
    subscribe(
        &db,
        fixture.job_id,
        "issue",
        Some(fixture.issue_uri),
        Some(&["review".to_string()]),
        "agent",
    )
    .await
    .unwrap();
    let recorder = RecordingProcessSpawner::new();
    let orch = test_orchestrator_with_services(
        db,
        TestServicesBuilder::new()
            .with_process(recorder.clone())
            .build(),
    );

    let action = route_wake(
        &orch,
        WakeEvent {
            source: WakeSource::Issue {
                reference: fixture.issue_uri.to_string(),
            },
            fact_kind: "review".to_string(),
            detail_uri: Some(format!("{}/review", fixture.issue_uri)),
            delivery: WakeDelivery::Broadcast {
                message: "child needs review".to_string(),
            },
            urgency: DeliveryUrgency::Queue,
            muted: MutedDelivery::Drop,
            fact_key: None,
        },
    )
    .await
    .unwrap();

    assert_eq!(action, WakeRouteAction::Delivered);
    assert_eq!(recorder.spawn_count(), 0);
    let rows = orch
        .db
        .local
        .query_all(
            "SELECT COUNT(*) FROM messages WHERE channel_type='direct' AND id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = ?1)",
            params![fixture.run_id],
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(rows, vec![1]);
}

#[test]
fn terminal_exit_message_carries_slug_code_runtime_uri_and_tail() {
    let msg = format_terminal_exit_message(
        "run-1",
        "cairn://p/p/1/1/builder/terminal/run-1",
        Some(2),
        Some(125),
        Some("error: boom"),
        None,
        None,
    );
    assert!(msg.contains("run-1"), "{msg}");
    assert!(
        msg.contains("cairn://p/p/1/1/builder/terminal/run-1"),
        "{msg}"
    );
    assert!(msg.contains("error: boom"), "{msg}");
}

/// The cairn/4820 specimen: one settlement routed by all three callers (the
/// edge, the subscribe-time fire and the verdictless confirm) is one message
/// per watcher, a persistent subscriber and a one-shot one alike. A new
/// actionable verdict on the same lanes is a second message; routing the
/// unchanged settlement again after it is none.
#[tokio::test(flavor = "current_thread")]
async fn one_checks_settlement_is_one_message_per_watcher_however_often_routed() {
    use crate::execution::checks_settlement::{classify, ChecksSnapshot};
    use crate::execution::checks_status::{NodeCheckState, NodeCheckStatus};
    use crate::messages::delivery::HeadTurn;

    let db = migrated_db().await;
    seed_job(&db).await;
    seed_second_job(&db).await;
    seed_run(&db, "j2").await;
    let orch = test_orchestrator(db);
    let uri = "cairn://p/p/1/1/builder/checks";
    let kinds = ["checks_settled".to_string()];
    subscribe(
        &orch.db.local,
        "j",
        "condition",
        Some(uri),
        Some(&kinds),
        "agent",
    )
    .await
    .unwrap();
    subscribe_one_shot(
        &orch.db.local,
        "j2",
        "condition",
        Some(uri),
        Some(&kinds),
        "agent",
    )
    .await
    .unwrap();
    let snapshot = |observation: &str| {
        let statuses = vec![NodeCheckStatus {
            observation_id: Some(observation.to_string()),
            citation: None,
            job_id: "job".to_string(),
            request_id: None,
            name: "rust-tests".to_string(),
            state: NodeCheckState::Failed,
            policy: "advisory".to_string(),
            when: "review".to_string(),
            cached: None,
            duration_ms: None,
            ran_at: None,
            passed: Some(38),
            failed: Some(2),
            skipped: None,
            deferred: None,
            parser: None,
            complete: None,
            selection: None,
            suite_failures: None,
            failure_names: Vec::new(),
            output_tail: None,
            failure_kind: None,
            suppressed_after: None,
            executor: None,
            verified_on: None,
            notice: None,
            lint_findings: None,
            declared_unverified: None,
            progress: None,
            base_attribution: None,
            evidence: None,
            plan_audit_note: None,
        }];
        ChecksSnapshot {
            settlement: classify(&statuses, HeadTurn::Idle, false),
            statuses,
            terminal_reason: None,
            wave_state: None,
            retired: None,
            platform_gaps: Vec::new(),
        }
    };
    let told = |run: &'static str| {
        let db = orch.db.local.clone();
        async move {
            db.query_one(
                "SELECT COUNT(*) FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = ?1) AND content LIKE '[Checks%'",
                (run.to_string(),),
                |row| row.i64(0),
            )
            .await
            .unwrap()
        }
    };

    let first = snapshot("obs-1");
    for _caller in ["edge", "subscribe-time fire", "verdictless confirm"] {
        route_checks_settled(&orch, "builder", uri, &first)
            .await
            .unwrap();
    }
    assert_eq!(told("j-run").await, 1, "the persistent subscriber");
    assert_eq!(told("j2-run").await, 1, "the one-shot subscriber");

    route_checks_settled(&orch, "builder", uri, &snapshot("obs-2"))
        .await
        .unwrap();
    assert_eq!(told("j-run").await, 2, "a new verdict is a new settlement");
    route_checks_settled(&orch, "builder", uri, &snapshot("obs-2"))
        .await
        .unwrap();
    assert_eq!(told("j-run").await, 2, "and routing it again is not");
}

/// One review lane in the shape the settlement snapshot carries it.
fn handoff_lane(
    name: &str,
    state: crate::execution::checks_status::NodeCheckState,
    observation: Option<&str>,
) -> crate::execution::checks_status::NodeCheckStatus {
    crate::execution::checks_status::NodeCheckStatus {
        observation_id: observation.map(str::to_string),
        citation: None,
        job_id: "b".to_string(),
        request_id: None,
        name: name.to_string(),
        state,
        policy: "advisory".to_string(),
        when: "review".to_string(),
        cached: None,
        duration_ms: None,
        ran_at: None,
        passed: None,
        failed: None,
        skipped: None,
        deferred: None,
        parser: None,
        complete: None,
        selection: None,
        suite_failures: None,
        failure_names: Vec::new(),
        output_tail: None,
        failure_kind: None,
        suppressed_after: None,
        executor: None,
        verified_on: None,
        notice: None,
        lint_findings: None,
        declared_unverified: None,
        progress: None,
        base_attribution: None,
        evidence: None,
        plan_audit_note: None,
    }
}

fn handoff_snapshot(
    statuses: Vec<crate::execution::checks_status::NodeCheckStatus>,
    wave_in_flight: bool,
) -> crate::execution::checks_settlement::ChecksSnapshot {
    use crate::execution::checks_settlement::{classify, ChecksSnapshot};
    ChecksSnapshot {
        settlement: classify(
            &statuses,
            crate::messages::delivery::HeadTurn::Idle,
            wave_in_flight,
        ),
        statuses,
        terminal_reason: None,
        wave_state: Some("completed".to_string()),
        retired: None,
        platform_gaps: Vec::new(),
    }
}

const HANDOFF_CHECKS: &str = "cairn://p/p/2/1/builder/checks";

fn handoff_wave(head: &str) -> HandoffWave {
    HandoffWave {
        issue_uri: CHILD_URI.to_string(),
        checks_uri: HANDOFF_CHECKS.to_string(),
        head: head.to_string(),
        kept_across: Vec::new(),
        declined_onto: None,
        conflict: None,
    }
}

/// The handoff-checks messages the child's coordinator `j` has received.
async fn handoff_messages(db: &LocalDb) -> Vec<String> {
    db.query_all(
        "SELECT m.content FROM messages m JOIN message_recipients mr ON mr.message_id = m.id
          WHERE mr.recipient_run_id = 'j-run' AND m.content LIKE '[Handoff checks settled]%'
          ORDER BY m.created_at, m.rowid",
        (),
        |row| row.text(0),
    )
    .await
    .unwrap()
}

/// The cairn/8860 sequence. The builder handed off at one head, took a second
/// turn that moved its head and refreshed its artifact, and the wave on the new
/// head settled green. The first head's wave was replaced before it settled, so
/// it is owed nothing; the new head's settlement reaches the coordinator
/// through the derived parent edge (nobody subscribed, as nobody had for
/// 8860) exactly once, however many review edges route it, and names the head
/// and every lane's verdict.
#[tokio::test(flavor = "current_thread")]
async fn a_handed_off_heads_green_wave_wakes_its_coordinator_once() {
    use crate::execution::checks_status::NodeCheckState::{NotApplicable, Passed, Pending};

    let db = migrated_db().await;
    seed_job(&db).await;
    seed_child_issue(&db).await;
    let orch = test_orchestrator(db);

    // The first head's wave, replaced mid-flight: its lanes still owe verdicts
    // and the successor is in flight, so the reading is moving.
    let replaced = handoff_snapshot(vec![handoff_lane("rust-tests", Pending, None)], true);
    assert!(
        !handoff_wave_due(&replaced),
        "a replaced head's wave is owed nothing"
    );

    let green = handoff_snapshot(
        vec![
            handoff_lane("rust-tests", Passed, Some("obs-rust")),
            handoff_lane("migrations", Passed, Some("obs-mig")),
            handoff_lane("frontend-tests", NotApplicable, None),
        ],
        false,
    );
    assert!(handoff_wave_due(&green));
    let wave = handoff_wave("af7994f8892eb430e9b4d8928adb98677a9755aa");
    for _edge in ["wave released", "artifact refreshed", "PR opened"] {
        route_handoff_checks(&orch, &wave, &green).await.unwrap();
    }

    let told = handoff_messages(&orch.db.local).await;
    assert_eq!(told.len(), 1, "{told:#?}");
    let message = &told[0];
    assert!(
        message.starts_with(
            "[Handoff checks settled] `p/2` (cairn://p/p/2/1/builder) at head `af7994f8892e` \u{2014} passed"
        ),
        "{message}"
    );
    assert!(message.contains("- rust-tests [passed]"), "{message}");
    assert!(message.contains("- migrations [passed]"), "{message}");
    assert!(message.contains(HANDOFF_CHECKS), "{message}");
}

/// A reviewer gating on a handoff wave sees what an unverified lint lane's
/// tree holds, beneath that lane, and never rolled up with others.
#[test]
fn a_handoff_wake_lists_an_unverified_lint_lanes_findings() {
    use crate::execution::checks_status::NodeCheckState::{Failed, Passed, Unverified};
    use crate::execution::lint_baseline::{ShownLintFinding, UnattributedLintFindings};
    let finding = |file: &str, in_branch_diff: bool| ShownLintFinding {
        file: file.to_string(),
        rule: Some("rule".to_string()),
        message: Some("message".to_string()),
        count: 1,
        in_branch_diff,
    };
    let citation = "[rust-lint@1542233c033a](cairn://p/cairn/check-observations/424649)";
    let mut rust_lint = handoff_lane("rust-lint", Unverified, Some("obs-rl"));
    rust_lint.declared_unverified = Some("no baseline for main tree abc".to_string());
    rust_lint.citation = Some(citation.to_string());
    rust_lint.lint_findings = Some(UnattributedLintFindings {
        tool: "clippy".to_string(),
        total: 7,
        in_branch_diff: Some(1),
        shown: vec![finding("src/mine.rs", true), finding("src/old.rs", false)],
        more: 5,
    });
    let mut lint = handoff_lane("lint", Unverified, None);
    lint.declared_unverified = Some("no baseline for main tree abc".to_string());
    lint.lint_findings = Some(UnattributedLintFindings {
        tool: "eslint".to_string(),
        total: 1,
        in_branch_diff: None,
        shown: vec![finding("src/app.ts", false)],
        more: 0,
    });
    let snapshot = handoff_snapshot(
        vec![
            rust_lint,
            lint,
            handoff_lane("rust-tests", Passed, Some("obs-rust")),
            handoff_lane("migrations", Failed, Some("obs-mig")),
        ],
        false,
    );
    let message = super::checks::format_handoff_checks_message(
        &handoff_wave("af7994f8892eb430e9b4d8928adb98677a9755aa"),
        &snapshot,
    );
    assert!(
        message.contains(&format!(
            "no baseline for main tree abc {citation}\n\
             \x20 - 7 clippy finding(s) in the tree, 1 in branch diff\n\
             \x20 - [in branch diff] src/mine.rs rule \u{2014} message\n\
             \x20 - src/old.rs rule \u{2014} message\n\
             \x20 - \u{2026} and 5 more: {citation}"
        )),
        "{message}"
    );
    assert!(
        message.contains(
            "- lint: unverified \u{2014} no baseline for main tree abc\n\
             \x20 - 1 eslint finding(s) in the tree\n\
             \x20 - src/app.ts rule \u{2014} message"
        ),
        "{message}"
    );
    assert!(
        !message.contains("unverified \u{2014} unverified"),
        "{message}"
    );
    assert!(message.contains("- rust-tests [passed]"), "{message}");
    assert!(message.contains("- migrations [failed]"), "{message}");
}

/// A red wave is what a merge gate is waiting for as much as a green one, and a
/// new head is a new fact: its own settlement is its own message.
#[tokio::test(flavor = "current_thread")]
async fn a_red_wave_and_each_new_head_are_their_own_wake() {
    use crate::execution::checks_status::NodeCheckState::{Failed, Passed};

    let db = migrated_db().await;
    seed_job(&db).await;
    seed_child_issue(&db).await;
    let orch = test_orchestrator(db);

    let red = handoff_snapshot(
        vec![
            handoff_lane("rust-tests", Failed, Some("obs-red")),
            handoff_lane("migrations", Passed, Some("obs-mig")),
        ],
        false,
    );
    let action = route_handoff_checks(&orch, &handoff_wave("1111111111111111"), &red)
        .await
        .unwrap();
    assert_eq!(action, WakeRouteAction::Delivered);
    let fixed = handoff_snapshot(
        vec![
            handoff_lane("rust-tests", Passed, Some("obs-fixed")),
            handoff_lane("migrations", Passed, Some("obs-mig")),
        ],
        false,
    );
    route_handoff_checks(&orch, &handoff_wave("2222222222222222"), &fixed)
        .await
        .unwrap();

    let told = handoff_messages(&orch.db.local).await;
    assert_eq!(told.len(), 2, "{told:#?}");
    assert!(
        told[0].contains("at head `111111111111` \u{2014} failed"),
        "{}",
        told[0]
    );
    assert!(told[0].contains("- rust-tests [failed]"), "{}", told[0]);
    assert!(
        told[1].contains("at head `222222222222` \u{2014} passed"),
        "{}",
        told[1]
    );
}

/// A coordinator that muted the child is not woken; the verdict rides along
/// with its next run, as the artifact's own review wake does. A wave kept across
/// a base carry names it, and a head judged without its carry says the merge
/// carries it.
#[tokio::test(flavor = "current_thread")]
async fn a_muted_reviewer_is_not_woken_and_a_kept_wave_names_its_carry() {
    use crate::execution::checks_status::NodeCheckState::Passed;

    let db = migrated_db().await;
    seed_job(&db).await;
    seed_child_issue(&db).await;
    db.execute(
        "INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, state, created_by, created_at, updated_at)
         VALUES('mute', 'j', 'issue', ?1, 'muted', 'agent', 1, 1)",
        (CHILD_URI.to_string(),),
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db);

    let green = handoff_snapshot(
        vec![handoff_lane("rust-tests", Passed, Some("obs-rust"))],
        false,
    );
    let mut wave = handoff_wave("3333333333333333");
    wave.kept_across = vec!["replay: comparison unchanged".to_string()];
    let action = route_handoff_checks(&orch, &wave, &green).await.unwrap();
    assert_eq!(
        action,
        WakeRouteAction::Suppressed,
        "a muted reviewer is told passively, never woken"
    );
    let told = handoff_messages(&orch.db.local).await;
    assert_eq!(told.len(), 1, "{told:#?}");
    assert!(
        told[0].contains(
            "the carry kept its patch (replay: comparison unchanged). These verdicts are for the head above"
        ),
        "{}",
        told[0]
    );

    // The same head and verdicts, now judged behind a newer base: the reviewer
    // is told once that the merge will carry it, and not again as the base
    // keeps advancing.
    let mut same_head = handoff_wave("3333333333333333");
    same_head.kept_across = wave.kept_across.clone();
    same_head.declined_onto = Some("main@abcdef012345".to_string());
    route_handoff_checks(&orch, &same_head, &green)
        .await
        .unwrap();
    let told = handoff_messages(&orch.db.local).await;
    assert_eq!(
        told.len(),
        2,
        "the first decline on a reported head is told: {told:#?}"
    );
    assert!(told[1].contains("This head is behind its base `main@abcdef012345`"));
    same_head.declined_onto = Some("main@0123456789ab".to_string());
    route_handoff_checks(&orch, &same_head, &green)
        .await
        .unwrap();
    assert_eq!(
        handoff_messages(&orch.db.local).await.len(),
        2,
        "a later base advance on the same head tells nothing new"
    );

    let mut behind = handoff_wave("4444444444444444");
    behind.declined_onto = Some("main@abcdef012345".to_string());
    route_handoff_checks(&orch, &behind, &green).await.unwrap();
    let told = handoff_messages(&orch.db.local).await;
    assert!(
        told.iter().any(|message| message
            .contains("This head is behind its base `main@abcdef012345`")
            && message.contains("the merge carries it")),
        "a head judged without its carry tells the reviewer the merge carries it: {told:#?}"
    );
}

/// The cairn/8862 shape. A handed-off node's wave could not be prepared because
/// its branch conflicts with base, so it seals no head and no lane runs. Its
/// reviewer, who never subscribed, is still told through the handoff edge:
/// once per conflict (head, base and paths) however the wave's wording of who
/// was told changes, and again when a new base still conflicts.
#[tokio::test(flavor = "current_thread")]
async fn a_handoff_wave_that_conflicts_with_base_tells_its_reviewer_once_per_conflict() {
    use crate::execution::checks_status::NodeCheckState::Pending;
    const PATH: &str = "src-tauri/os/cairn-workspace-hack/Cargo.toml";

    let db = migrated_db().await;
    seed_job(&db).await;
    seed_child_issue(&db).await;
    let orch = test_orchestrator(db);

    let wave = |base: &str| HandoffWave {
        conflict: Some(crate::execution::checks_turn_end::WaveConflict {
            head: "e19aaa2f9b5487122fb1".to_string(),
            base_branch: "main".to_string(),
            base: base.to_string(),
            paths: vec![PATH.to_string()],
        }),
        ..handoff_wave("e19aaa2f9b5487122fb1")
    };
    let snapshot = |base: &str, told: &str| {
        let statuses = ["rust-tests", "rust-lint", "typecheck"]
            .into_iter()
            .map(|name| handoff_lane(name, Pending, None))
            .collect();
        let mut snapshot = handoff_snapshot(statuses, false);
        snapshot.wave_state = Some("conflicts_with_base".to_string());
        snapshot.terminal_reason = Some(format!(
            "Conflicts with base: branch `agent/b` at e19aaa2f9b54 cannot take its base \
             `main@{}` cleanly (conflicting paths: {PATH}). Nothing on the branch changed and \
             nothing ran, so this is not a test result. {told}",
            &base[..12]
        ));
        snapshot
    };
    let conflict_messages = || async {
        orch.db
            .local
            .query_all(
                "SELECT m.content FROM messages m JOIN message_recipients mr ON mr.message_id = m.id
                  WHERE mr.recipient_run_id = 'j-run'
                    AND m.content LIKE '[Handoff checks did not run]%'
                  ORDER BY m.created_at, m.rowid",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap()
    };

    let base = "43a201093337308ff876";
    let queued = snapshot(
        base,
        "A waking conflict notice is queued for the branch's owner.",
    );
    assert!(handoff_wave_due(&queued));
    route_handoff_checks(&orch, &wave(base), &queued)
        .await
        .unwrap();
    let received = snapshot(
        base,
        "The branch's owner has received a waking conflict notice.",
    );
    route_handoff_checks(&orch, &wave(base), &received)
        .await
        .unwrap();

    let told = conflict_messages().await;
    assert_eq!(told.len(), 1, "the same conflict is told once: {told:#?}");
    let message = &told[0];
    assert!(
        message.starts_with(
            "[Handoff checks did not run] `p/2` (cairn://p/p/2/1/builder) at head `e19aaa2f9b54` \
             cannot take its base `main@43a201093337` cleanly, so no lane ran and there is no \
             verdict"
        ),
        "{message}"
    );
    assert!(
        message.contains("The review wave ended conflicts with base:"),
        "{message}"
    );
    assert!(message.contains(PATH), "{message}");
    assert!(
        handoff_messages(&orch.db.local).await.is_empty(),
        "a conflict is not reported as a settled verdict"
    );

    let moved = "f43e6130c95bba30d514";
    route_handoff_checks(
        &orch,
        &wave(moved),
        &snapshot(
            moved,
            "A waking conflict notice is queued for the branch's owner.",
        ),
    )
    .await
    .unwrap();
    let told = conflict_messages().await;
    assert_eq!(
        told.len(),
        2,
        "a new base that still conflicts is told: {told:#?}"
    );
    assert!(told[1].contains("`main@f43e6130c95b`"), "{}", told[1]);
}

/// A settled-checks subscription is keyed on the node's canonical `/checks`
/// URI, so it wakes for that node and no other. The whole point of the
/// subscription is to let an orchestrator end its turn while a child's suite
/// runs; a cross-node match would resume it on a stranger's verdict.
#[tokio::test(flavor = "current_thread")]
async fn checks_settled_wake_fires_once_for_its_own_node_then_is_consumed() {
    use crate::execution::checks_settlement::{classify, ChecksSnapshot, Settlement};
    use crate::execution::checks_status::{NodeCheckState, NodeCheckStatus};
    use crate::messages::delivery::HeadTurn;

    let db = migrated_db().await;
    seed_job(&db).await;
    let orch = test_orchestrator(db);
    let uri = "cairn://p/p/1/1/builder/checks";
    subscribe_one_shot(
        &orch.db.local,
        "j",
        "condition",
        Some(uri),
        Some(&["checks_settled".to_string()]),
        "agent",
    )
    .await
    .unwrap();

    let statuses = vec![NodeCheckStatus {
        observation_id: None,
        citation: None,
        job_id: "job".to_string(),
        request_id: None,
        name: "rust-tests".to_string(),
        state: NodeCheckState::Failed,
        policy: "advisory".to_string(),
        when: "review".to_string(),
        cached: None,
        duration_ms: None,
        ran_at: None,
        passed: Some(38),
        failed: Some(2),
        skipped: None,
        deferred: None,
        parser: None,
        complete: None,
        selection: None,
        suite_failures: None,
        failure_names: Vec::new(),
        output_tail: None,
        failure_kind: None,
        suppressed_after: None,
        executor: None,
        verified_on: None,
        notice: None,
        lint_findings: None,
        declared_unverified: None,
        progress: None,
        base_attribution: None,
        evidence: None,
        plan_audit_note: None,
    }];
    let snapshot = ChecksSnapshot {
        settlement: classify(&statuses, HeadTurn::Idle, false),
        statuses,
        terminal_reason: None,
        wave_state: None,
        retired: None,
        platform_gaps: Vec::new(),
    };
    assert!(matches!(snapshot.settlement, Settlement::Settled { .. }));

    let other = route_checks_settled(
        &orch,
        "builder",
        "cairn://p/p/9/1/builder/checks",
        &snapshot,
    )
    .await
    .unwrap();
    assert_eq!(
        other,
        WakeRouteAction::Dropped,
        "another node's lanes settling must not wake this subscriber"
    );

    let action = route_checks_settled(&orch, "builder", uri, &snapshot)
        .await
        .unwrap();
    assert_eq!(action, WakeRouteAction::Delivered);

    let subs = list_subscriptions_for_job(&orch.db.local, "j")
        .await
        .unwrap();
    assert!(
        !subs
            .iter()
            .any(|s| s.source_kind == "condition" && s.source_ref.as_deref() == Some(uri)),
        "settlement is a moment, so its one-shot subscription must be consumed"
    );
}

/// The subscribe-time read is the one settlement question asked with neither
/// the routing edges' ordering nor the polling wait's dwell, so it is the one
/// place the completion-to-arming window can be observed raw. A subscription
/// landing inside another node's window sees every lane about to run as
/// verdictless; firing on that would consume the one-shot row and wake the
/// orchestrator before the checks ran, with nothing left for the correctly
/// ordered edge to repair.
#[test]
fn a_verdictless_subscribe_time_reading_is_confirmed_rather_than_fired_on() {
    use super::checks::immediate_fire;
    use crate::execution::checks_settlement::{classify, Settlement};
    use crate::execution::checks_status::{NodeCheckState, NodeCheckStatus};
    use crate::messages::delivery::HeadTurn;

    let lane = |name: &str, state: NodeCheckState| NodeCheckStatus {
        observation_id: None,
        citation: None,
        job_id: "job".to_string(),
        request_id: None,
        name: name.to_string(),
        state,
        policy: "advisory".to_string(),
        when: "review".to_string(),
        cached: None,
        duration_ms: None,
        ran_at: None,
        passed: None,
        failed: None,
        skipped: None,
        deferred: None,
        parser: None,
        complete: None,
        selection: None,
        suite_failures: None,
        failure_names: Vec::new(),
        output_tail: None,
        failure_kind: None,
        suppressed_after: None,
        executor: None,
        verified_on: None,
        notice: None,
        lint_findings: None,
        declared_unverified: None,
        progress: None,
        base_attribution: None,
        evidence: None,
        plan_audit_note: None,
    };

    // What a node caught between its turn completing and its wave arming looks
    // like: idle, no wave in flight, every lane still without a verdict. It
    // classifies as settled, and must NOT be fired on immediately.
    let mid_arming = [lane("rust-tests", NodeCheckState::Pending)];
    let settlement = classify(&mid_arming, HeadTurn::Idle, false);
    assert!(matches!(settlement, Settlement::Settled { .. }));
    assert!(
        !immediate_fire(&settlement),
        "a verdictless reading is indistinguishable from the arming window and must be confirmed first"
    );

    // Real verdicts are not ambiguous: nothing about that reading could be the
    // arming window, so the subscriber is woken at once.
    let settled = [
        lane("rust-tests", NodeCheckState::Passed),
        lane("frontend-tests", NodeCheckState::NotApplicable),
    ];
    assert!(immediate_fire(&classify(&settled, HeadTurn::Idle, false)));

    // A node still moving was never a candidate either way.
    let moving = [lane("rust-tests", NodeCheckState::Running)];
    assert!(!immediate_fire(&classify(&moving, HeadTurn::Idle, true)));
}

/// The resume is what the orchestrator acts on, so it has to carry the verdict
/// and the lanes rather than only a URI to go read.
#[test]
fn checks_settled_message_carries_verdict_tally_lanes_and_gaps() {
    use crate::execution::checks_settlement::{classify, ChecksSnapshot};
    use crate::execution::checks_status::{NodeCheckState, NodeCheckStatus};
    use crate::messages::delivery::HeadTurn;

    let lane = |name: &str, state: NodeCheckState| NodeCheckStatus {
        observation_id: None,
        citation: None,
        job_id: "job".to_string(),
        request_id: None,
        name: name.to_string(),
        state,
        policy: "advisory".to_string(),
        when: "review".to_string(),
        cached: None,
        duration_ms: None,
        ran_at: None,
        passed: None,
        failed: None,
        skipped: None,
        deferred: None,
        parser: None,
        complete: None,
        selection: None,
        suite_failures: None,
        failure_names: Vec::new(),
        output_tail: None,
        failure_kind: None,
        suppressed_after: None,
        executor: None,
        verified_on: None,
        notice: None,
        lint_findings: None,
        declared_unverified: None,
        progress: None,
        base_attribution: None,
        evidence: None,
        plan_audit_note: None,
    };
    let statuses = vec![
        lane("rust-lint", NodeCheckState::Pending),
        lane("rust-tests", NodeCheckState::Passed),
    ];
    let snapshot = ChecksSnapshot {
        settlement: classify(&statuses, HeadTurn::Idle, false),
        statuses,
        terminal_reason: Some("issue merged before submission".to_string()),
        wave_state: None,
        retired: None,
        platform_gaps: Vec::new(),
    };
    let uri = "cairn://p/p/1/1/builder/checks";
    let message = format_checks_settled_message("builder", uri, &snapshot);

    assert!(message.contains(uri));
}

#[test]
fn compile_hold_settlement_reports_no_review_yet_only_for_an_all_held_wave() {
    use crate::execution::checks::CheckFailureKind;
    use crate::execution::checks_settlement::{classify, ChecksSnapshot};
    use crate::execution::checks_status::{test_status, NodeCheckState, WaveCadence};
    use crate::execution::checks_turn_end::format_checks_section;
    use crate::messages::delivery::HeadTurn;

    let mut held = test_status(
        "rust-tests",
        "advisory",
        "review",
        NodeCheckState::Unverified,
    );
    let citation = "[observation](cairn://p/cairn/check-observations/335020)";
    let line = format!("Held by main: cairn-core at 1ee53567 ({citation}).");
    held.failure_kind = Some(CheckFailureKind::BaseCompileHeld.as_str().into());
    held.notice = Some(line.clone());
    let mut statuses = vec![held];
    for mixed in [false, true] {
        if mixed {
            statuses.push(test_status(
                "frontend-tests",
                "advisory",
                "review",
                NodeCheckState::Passed,
            ));
        }
        let snapshot = ChecksSnapshot {
            settlement: classify(&statuses, HeadTurn::Idle, false),
            statuses: statuses.clone(),
            terminal_reason: None,
            wave_state: None,
            retired: None,
            platform_gaps: Vec::new(),
        };
        let wake = format_checks_settled_message(
            "builder",
            "cairn://p/cairn/1/1/builder/checks",
            &snapshot,
        );
        let block = format_checks_section(&statuses, WaveCadence::default()).unwrap();
        assert!(wake.contains(&line) && block.contains(&line));
        assert_eq!(wake.contains("nothing to review yet"), !mixed);
        assert_ne!(snapshot.verdict(), "passed");
        if mixed {
            assert!(wake.contains("frontend-tests [passed]"));
        }
    }
}

/// A lane's verdict is cited by the observation it came from, on every surface
/// that prints the lane: the `/checks` page and PR artifact block, and the
/// settled wake. A lane with no observation prints none.
#[test]
fn every_lane_surface_ends_a_verdict_line_with_the_same_observation_citation() {
    use crate::execution::checks_settlement::{classify, ChecksSnapshot};
    use crate::execution::checks_status::{observation_citation, test_status, NodeCheckState};
    use crate::execution::checks_turn_end::format_checks_section;
    use crate::messages::delivery::HeadTurn;

    let passed_citation = observation_citation("cairn", "api", &"0a".repeat(20), 269245);
    let failed_citation = observation_citation(
        "cairn",
        "rust-tests",
        &format!("060f1aee6d16{}", "9".repeat(28)),
        269246,
    );
    assert_eq!(
        failed_citation,
        "[rust-tests@060f1aee6d16](cairn://p/cairn/check-observations/269246)"
    );
    let mut passed = test_status("api", "gate", "review", NodeCheckState::Passed);
    passed.citation = Some(passed_citation.clone());
    passed.executor = Some("bginf-sp2".into());
    let mut failed = test_status("rust-tests", "advisory", "review", NodeCheckState::Failed);
    failed.citation = Some(failed_citation.clone());
    failed.executor = Some("bginf-sp2".into());
    let not_applicable = test_status(
        "frontend-tests",
        "advisory",
        "review",
        NodeCheckState::NotApplicable,
    );
    let statuses = vec![passed, failed, not_applicable];

    let block = format_checks_section(
        &statuses,
        crate::execution::checks_status::WaveCadence::default(),
    )
    .unwrap();
    let snapshot = ChecksSnapshot {
        settlement: classify(&statuses, HeadTurn::Idle, false),
        statuses,
        terminal_reason: None,
        wave_state: None,
        retired: None,
        platform_gaps: Vec::new(),
    };
    let wake =
        format_checks_settled_message("builder", "cairn://p/cairn/1/1/builder/checks", &snapshot);

    for (surface, text) in [("checks block", &block), ("settled wake", &wake)] {
        let line = |name: &str| {
            text.lines()
                .find(|line| line.contains(name))
                .unwrap_or_else(|| panic!("{surface} has no {name} line:\n{text}"))
                .to_string()
        };
        let api = line("api");
        assert!(api.ends_with(&passed_citation), "{surface}: {api}");
        assert!(
            api.contains("on bginf-sp2"),
            "{surface} keeps the machine: {api}"
        );
        let rust = line("rust-tests");
        assert!(rust.ends_with(&failed_citation), "{surface}: {rust}");
        assert_eq!(
            rust.matches("check-observations/").count(),
            1,
            "{surface}: {rust}"
        );
        let frontend = line("frontend-tests");
        assert!(
            !frontend.contains("check-observations"),
            "{surface}: {frontend}"
        );
    }
}

/// A settled wave is read for its verdict, its reds and its greens. Lanes that
/// need attention lead, and lanes that did not run are rolled up one line per
/// reason, so a dozen main-only lanes say their shared remedy once.
#[test]
fn checks_settled_message_leads_with_attention_and_rolls_up_lanes_that_did_not_run() {
    use crate::execution::checks_settlement::{classify, ChecksSnapshot};
    use crate::execution::checks_status::{main_only_notice, NodeCheckState, NodeCheckStatus};
    use crate::messages::delivery::HeadTurn;

    let lane = |name: &str, state: NodeCheckState, when: &str| NodeCheckStatus {
        observation_id: None,
        citation: None,
        job_id: "job".to_string(),
        request_id: None,
        name: name.to_string(),
        state,
        policy: "advisory".to_string(),
        when: when.to_string(),
        cached: None,
        duration_ms: None,
        ran_at: None,
        passed: None,
        failed: None,
        skipped: None,
        deferred: None,
        parser: None,
        complete: None,
        selection: None,
        suite_failures: None,
        failure_names: Vec::new(),
        output_tail: None,
        failure_kind: None,
        suppressed_after: None,
        executor: None,
        verified_on: None,
        notice: (when == "main").then(|| main_only_notice(name)),
        lint_findings: None,
        declared_unverified: None,
        progress: None,
        base_attribution: None,
        evidence: None,
        plan_audit_note: None,
    };
    // Name order, as `/checks` renders them: the passed lane sorts first.
    let statuses = vec![
        lane("agy-pin", NodeCheckState::NotApplicable, "main"),
        lane("api", NodeCheckState::Passed, "review"),
        lane("benchmark-ladder", NodeCheckState::NotApplicable, "review"),
        lane("dead-code", NodeCheckState::NotApplicable, "review"),
        lane("lint", NodeCheckState::Failed, "review"),
        lane("macos-compile", NodeCheckState::NotApplicable, "main"),
        lane("rust-tests", NodeCheckState::Pending, "review"),
        lane("windows-tests", NodeCheckState::NotApplicable, "main"),
    ];
    let names: Vec<String> = statuses.iter().map(|status| status.name.clone()).collect();
    let gapped_statuses = statuses.clone();
    let snapshot = ChecksSnapshot {
        settlement: classify(&statuses, HeadTurn::Idle, false),
        statuses,
        terminal_reason: Some("the wave was withdrawn".to_string()),
        wave_state: None,
        retired: None,
        platform_gaps: Vec::new(),
    };
    let message =
        format_checks_settled_message("builder", "cairn://p/p/1/1/builder/checks", &snapshot);
    let lines: Vec<&str> = message.lines().collect();
    let at = |prefix: &str| {
        lines
            .iter()
            .position(|line| line.starts_with(prefix))
            .unwrap_or_else(|| panic!("no line starting {prefix:?} in:\n{message}"))
    };

    let passed = at("- api [passed]");
    assert!(at("- lint [failed]") < passed, "{message}");
    assert!(
        at("- rust-tests [no verdict recorded at this head]") < passed,
        "{message}"
    );
    let main_only = at("- main cadence only (3): agy-pin, macos-compile, windows-tests \u{2014} ");
    let excluded = at("- not applicable to this diff (2): benchmark-ladder, dead-code");
    assert!(passed < main_only && main_only < excluded, "{message}");
    assert_eq!(
        message.matches("a check request answers").count(),
        1,
        "the remedy is said once: {message}"
    );
    assert_eq!(message.matches("to cairn:~/checks").count(), 1, "{message}");
    assert!(!message.contains("[not applicable]"), "{message}");
    for name in names {
        assert!(
            message.contains(&name),
            "{name} is missing from:\n{message}"
        );
    }

    // Platform-gated code leads what did not run, once, and adds nothing else.
    let gap = crate::execution::platform_gaps::PlatformGap {
        os: "macos".to_string(),
        files: vec![crate::execution::platform_gaps::GapFile {
            file: "src-tauri/os/cairn-core/src/rebuilds.rs".to_string(),
            module: "rebuilds::relaunch".to_string(),
            target: "lib".to_string(),
            tests: false,
            lanes: vec!["macos-compile".to_string(), "macos-tests".to_string()],
            runners: Vec::new(),
            recommended: vec!["macos-compile".to_string()],
            answered_by: None,
        }],
        answered: false,
    };
    let gapped = |statuses: Vec<NodeCheckStatus>| ChecksSnapshot {
        settlement: classify(&statuses, HeadTurn::Idle, false),
        statuses,
        terminal_reason: Some("the wave was withdrawn".to_string()),
        wave_state: None,
        retired: None,
        platform_gaps: vec![gap.clone()],
    };
    let with_gap = format_checks_settled_message(
        "builder",
        "cairn://p/p/1/1/builder/checks",
        &gapped(gapped_statuses.clone()),
    );
    let gap_line = "- macOS-only code changed, compiled by no branch lane: \
         src-tauri/os/cairn-core/src/rebuilds.rs (rebuilds::relaunch). \
         First verdict: main's macos-compile, macos-tests after merge. \
         To answer it on this head now: append {suite:\"macos-compile\"} to cairn:~/checks, \
         then waitFor the request URI.";
    assert_eq!(with_gap.matches(gap_line).count(), 1, "{with_gap}");
    let gap_at = with_gap.find(gap_line).unwrap();
    assert!(
        with_gap.find("- main cadence only (3)").unwrap() > gap_at
            && with_gap.find("- api [passed]").unwrap() < gap_at,
        "{with_gap}"
    );
    assert_eq!(
        with_gap.replacen(&format!("{gap_line}\n"), "", 1),
        message,
        "the gap line is the only difference"
    );
    // A verdict on the head from a lane that answers it answers the gap.
    let mut answered_statuses = gapped_statuses;
    let compile = answered_statuses
        .iter_mut()
        .find(|status| status.name == "macos-compile")
        .unwrap();
    compile.state = NodeCheckState::Passed;
    compile.notice = None;
    compile.citation = Some("[macos-compile@abc](cairn://p/p/check-observations/9)".to_string());
    let answered = format_checks_settled_message(
        "builder",
        "cairn://p/p/1/1/builder/checks",
        &gapped(answered_statuses),
    );
    assert!(
        answered.contains(
            "- macOS-only code changed: macos-compile passed \
             [macos-compile@abc](cairn://p/p/check-observations/9) on this head."
        ),
        "{answered}"
    );
    assert!(
        !answered.contains("compiled by no branch lane"),
        "{answered}"
    );
}

/// The cairn/8862 specimen: a review wave that could not be prepared because
/// the branch conflicts with its base leaves every lane without a verdict, each
/// carrying the same conflict sentence. The wake says that reason once, names
/// each lane once, and stays short.
#[test]
fn a_reason_every_lane_shares_is_said_once() {
    use crate::execution::checks_status::NodeCheckState::Pending;

    const NAMES: [&str; 46] = [
        "agy-pin",
        "api",
        "approvals-contract",
        "benchmark-ladder",
        "claude-contract",
        "claude-pin",
        "codex-contract",
        "codex-pin",
        "containment-inventory",
        "dead-code",
        "executor-protocol",
        "executor-windows-check",
        "external-host",
        "field-guide",
        "frontend-build",
        "frontend-tests",
        "git-init-branch",
        "infra-stacks",
        "input-reads",
        "licenses",
        "lint",
        "lockfile",
        "macos-app-compile",
        "macos-compile",
        "macos-tests",
        "migrations",
        "mirror-guard",
        "portable-paths",
        "project-services",
        "rust-fmt",
        "rust-lint",
        "rust-tests",
        "skip-census",
        "third-party-notices",
        "typecheck",
        "typecheck-chat-stream",
        "typecheck-harness",
        "typecheck-page-kit",
        "typecheck-scripts",
        "typecheck-sdk",
        "typecheck-ui",
        "typecheck-web",
        "uri-wasm",
        "uri-wasm-inputs",
        "windows-tests",
        "workspace-hack",
    ];
    let reason = "check preparation of `agent/cairn-8862-builder-0` at e19aaa2f0c1d conflicts \
                  with base `main` at 43a20109b2e4: src-tauri/os/cairn-workspace-hack/Cargo.toml";
    let statuses = NAMES
        .iter()
        .map(|name| {
            let mut lane = handoff_lane(name, Pending, None);
            lane.notice = Some(format!(
                "Conflicts with base: {reason}. No current verdict; earlier observations remain \
                 in history."
            ));
            lane
        })
        .collect();
    let mut snapshot = handoff_snapshot(statuses, false);
    snapshot.wave_state = Some("conflicts_with_base".to_string());
    snapshot.terminal_reason = Some(reason.to_string());

    let message = format_checks_settled_message("builder", HANDOFF_CHECKS, &snapshot);
    assert_eq!(message.matches(reason).count(), 1, "{message}");
    for name in NAMES {
        let named = message
            .split(|c: char| !(c.is_ascii_alphanumeric() || c == '-'))
            .filter(|word| *word == name)
            .count();
        assert_eq!(named, 1, "{name} in:\n{message}");
    }
    assert!(message.len() < 2_000, "{} bytes:\n{message}", message.len());
    assert!(
        message.contains(&format!(
            "\n\nThe review wave ended conflicts with base: {reason}.\n\n- 46 lanes [no verdict \
             recorded at this head]: agy-pin, api,"
        )),
        "{message}"
    );
    assert!(!message.contains("These lanes had no verdict"), "{message}");
}

/// Lanes with their own detail keep their own lines beside a rolled-up group:
/// passed lanes with counts and citations, and a failure with its own account.
#[test]
fn a_mixed_wave_rolls_up_only_the_lanes_that_share_an_account() {
    use crate::execution::checks_status::NodeCheckState::{Failed, Passed, Pending};

    let mut statuses = Vec::new();
    for name in ["rust-tests", "frontend-tests"] {
        let mut lane = handoff_lane(name, Passed, Some("obs"));
        lane.citation = Some(format!("[{name}@abc](cairn://p/p/check-observations/1)"));
        lane.parser = Some("cargo-nextest".to_string());
        lane.passed = Some(12);
        lane.failed = Some(0);
        statuses.push(lane);
    }
    for name in ["typecheck", "typecheck-ui", "typecheck-web"] {
        let mut lane = handoff_lane(name, Pending, None);
        lane.notice = Some("the cell was reclaimed before it ran".to_string());
        statuses.push(lane);
    }
    let mut red = handoff_lane("rust-lint", Failed, Some("obs-red"));
    red.citation = Some("[rust-lint@abc](cairn://p/p/check-observations/2)".to_string());
    red.notice = Some("clippy: 2 warnings denied".to_string());
    statuses.push(red);
    let snapshot = handoff_snapshot(statuses, false);

    let lines = snapshot.lane_account(None).lines;
    assert_eq!(lines.len(), 4, "{lines:#?}");
    assert!(
        lines[0].starts_with(
            "- 3 lanes [no verdict recorded at this head]: typecheck, \
                                  typecheck-ui, typecheck-web. the cell was reclaimed"
        ),
        "{lines:#?}"
    );
    assert!(lines[1].starts_with("- rust-lint [failed]"), "{lines:#?}");
    assert!(lines[1].contains("clippy: 2 warnings denied"), "{lines:#?}");
    assert!(lines[2].starts_with("- rust-tests [passed]"), "{lines:#?}");
    assert!(
        lines[3].starts_with("- frontend-tests [passed]"),
        "{lines:#?}"
    );

    // One group line names every verdictless lane, so the wake does not list
    // them again; the reason it carries is not the wave's, so it stays put.
    let message = format_checks_settled_message("builder", HANDOFF_CHECKS, &snapshot);
    assert!(!message.contains("These lanes had no verdict"), "{message}");
    assert_eq!(
        message.matches("the cell was reclaimed").count(),
        1,
        "{message}"
    );
    assert!(message.contains("Terminal reason:"), "{message}");
}

/// A node merged before any review wave recorded a plan has no lanes on
/// record, and its wake says that in its one line and lists nothing.
#[test]
fn a_node_merged_before_any_plan_wakes_with_one_line() {
    use crate::execution::checks_settlement::{classify, ChecksSnapshot, Retirement};
    use crate::messages::delivery::HeadTurn;

    let snapshot = ChecksSnapshot {
        settlement: classify(&[], HeadTurn::Idle, false),
        statuses: Vec::new(),
        terminal_reason: None,
        wave_state: None,
        retired: Some(Retirement {
            outcome: "merged".to_string(),
            head: None,
        }),
        platform_gaps: Vec::new(),
    };
    let uri = "cairn://p/p/1/1/builder/checks";
    assert_eq!(
        format_checks_settled_message("builder", uri, &snapshot),
        format!(
            "[Checks merged before settlement] `builder` \u{2014} incomplete \
             (merged before any review wave recorded a plan). Read {uri} for the lanes' own output."
        )
    );
}

#[tokio::test(flavor = "current_thread")]
async fn terminal_exit_wake_fires_once_then_is_consumed() {
    let db = migrated_db().await;
    seed_job(&db).await;
    let orch = test_orchestrator(db);
    // The subscription is keyed on the canonical URI, matching what the route
    // side emits.
    let uri = "cairn://p/p/1/1/builder/terminal/run-1";
    subscribe_one_shot(
        &orch.db.local,
        "j",
        "process",
        Some(uri),
        Some(&["terminal_exit".to_string()]),
        "agent",
    )
    .await
    .unwrap();

    // A same-slug terminal in a different scope must NOT match.
    let other = route_terminal_exit_async(
        &orch,
        "run-1",
        "cairn://p/p/9/1/builder/terminal/run-1",
        Some(0),
        Some(3),
        None,
        None,
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        other,
        WakeRouteAction::Dropped,
        "a same-slug terminal in another scope must not wake this subscriber"
    );
    assert!(
        list_subscriptions_for_job(&orch.db.local, "j")
            .await
            .unwrap()
            .iter()
            .any(|s| s.source_kind == "process"),
        "a non-matching exit must leave the one-shot subscription intact"
    );

    let action = route_terminal_exit_async(
        &orch,
        "run-1",
        uri,
        Some(0),
        Some(12),
        Some("ok"),
        None,
        None,
    )
    .await
    .unwrap();
    assert_eq!(action, WakeRouteAction::Delivered);

    // The one-shot subscription is consumed on first matching fire.
    let subs = list_subscriptions_for_job(&orch.db.local, "j")
        .await
        .unwrap();
    assert!(
        !subs
            .iter()
            .any(|s| s.source_kind == "process" && s.source_ref.as_deref() == Some(uri)),
        "one-shot subscription should be gone after firing"
    );

    // A second exit event for the same terminal finds nothing.
    let again = route_terminal_exit_async(&orch, "run-1", uri, Some(0), None, None, None, None)
        .await
        .unwrap();
    assert_eq!(again, WakeRouteAction::Dropped);
}

/// An exit notification with a retained record names that record's own URI,
/// how long it is kept, and what makes it less than the whole transcript. It
/// never claims "full output".
#[test]
fn terminal_exit_message_names_the_retained_record_and_discloses_truncation() {
    let notice = RetainedNotice {
        uri: "cairn://p/p/1/1/builder/terminal/tests/output".to_string(),
        retention: "kept until 2026-11-22 21:00 UTC".to_string(),
        disclosure: Some("older output was dropped (12582912 bytes)".to_string()),
    };
    let msg = format_terminal_exit_message(
        "tests",
        "cairn://p/p/1/1/builder/terminal/tests",
        Some(100),
        Some(60),
        Some("test result: FAILED"),
        None,
        Some(&notice),
    );
    assert!(
        msg.contains(
            "Read cairn://p/p/1/1/builder/terminal/tests/output for its retained output, \
             kept until 2026-11-22 21:00 UTC."
        ),
        "{msg}"
    );
    assert!(
        msg.contains("Note: older output was dropped (12582912 bytes)."),
        "{msg}"
    );
}

/// The wake matches subscribers on the terminal's URI and carries the
/// retained URI as its detail, so a subscription on the terminal is woken and
/// the address it is handed outlives the terminal.
#[test]
fn terminal_exit_wake_matches_the_terminal_and_details_the_record() {
    let notice = RetainedNotice {
        uri: "cairn://p/p/1/1/builder/terminal/tests/output".to_string(),
        retention: "kept for 7 days after its issue resolves".to_string(),
        disclosure: None,
    };
    let event = super::terminal::terminal_exit_event_for_test(
        "tests",
        "cairn://p/p/1/1/builder/terminal/tests",
        Some(&notice),
    );
    assert!(matches!(
        &event.source,
        WakeSource::Process { reference } if reference == "cairn://p/p/1/1/builder/terminal/tests"
    ));
    assert_eq!(event.detail_uri.as_deref(), Some(notice.uri.as_str()));
}

/// A terminal Cairn settled after its process was lost has no exit code, and
/// its exit wake leads with why it ended instead of an "exit code unknown" that
/// reads like a finished command.
#[test]
fn terminal_exit_message_leads_with_a_recorded_reason() {
    let msg = format_terminal_exit_message(
        "tests",
        "cairn://p/p/1/1/builder/terminal/tests",
        None,
        Some(3240),
        Some("Compiling cairn-core"),
        Some("process lost: executor bgsrv-ub no longer reports this terminal's process"),
        None,
    );
    assert!(
        msg.starts_with("[Terminal exit] `tests` ended — process lost: executor bgsrv-ub"),
        "{msg}"
    );
    assert!(msg.contains("Compiling cairn-core"), "{msg}");
}

#[tokio::test(flavor = "current_thread")]
async fn terminal_output_wake_delivers_targeted_and_consumes_one_shot() {
    let db = migrated_db().await;
    let fixture = seed_queueable_node(&db).await;
    let sub = subscribe_terminal_output_one_shot(
        &db,
        fixture.job_id,
        fixture.terminal_uri,
        "ready",
        "agent",
    )
    .await
    .unwrap();
    let recorder = RecordingProcessSpawner::new();
    let orch = test_orchestrator_with_services(
        db,
        TestServicesBuilder::new()
            .with_process(recorder.clone())
            .build(),
    );

    let action = route_terminal_output_async(
        &orch,
        fixture.job_id,
        &sub.id,
        "dev",
        fixture.terminal_uri,
        "ready",
        Some("server ready on :3860"),
    )
    .await
    .unwrap();
    assert_eq!(action, WakeRouteAction::Delivered);
    assert_eq!(
        recorder.spawn_count(),
        0,
        "queue wake must not resume/spawn"
    );

    let rows = orch
        .db
        .local
        .query_all(
            "SELECT content FROM messages WHERE channel_type='direct' AND id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = ?1)",
            params![fixture.run_id],
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert!(rows[0].contains("ready"), "{}", rows[0]);
    assert!(rows[0].contains(fixture.terminal_uri), "{}", rows[0]);
    assert!(rows[0].contains("server ready on :3860"), "{}", rows[0]);

    assert!(
        list_subscriptions_for_job(&orch.db.local, fixture.job_id)
            .await
            .unwrap()
            .is_empty(),
        "one-shot output wake is consumed after delivery"
    );

    // A second output match for the same terminal finds nothing left to wake.
    let again = route_terminal_output_async(
        &orch,
        fixture.job_id,
        &sub.id,
        "dev",
        fixture.terminal_uri,
        "ready",
        None,
    )
    .await
    .unwrap();
    assert_eq!(again, WakeRouteAction::Dropped);
}

#[tokio::test(flavor = "current_thread")]
async fn terminal_output_subscription_also_wakes_on_exit() {
    let db = migrated_db().await;
    let fixture = seed_queueable_node(&db).await;
    subscribe_terminal_output_one_shot(&db, fixture.job_id, fixture.terminal_uri, "ready", "agent")
        .await
        .unwrap();
    let orch = test_orchestrator(db);

    // The terminal dies before ever printing the phrase; the dual-fact
    // subscription still wakes the waiting agent on exit rather than
    // stranding it forever.
    let action = route_terminal_exit_async(
        &orch,
        "dev",
        fixture.terminal_uri,
        Some(1),
        Some(3),
        Some("error: build failed"),
        None,
        None,
    )
    .await
    .unwrap();
    assert_eq!(action, WakeRouteAction::Delivered);
    assert!(
        list_subscriptions_for_job(&orch.db.local, fixture.job_id)
            .await
            .unwrap()
            .is_empty(),
        "the output subscription is consumed by the exit wake"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn terminal_output_watchers_persist_for_session_hydration() {
    let db = migrated_db().await;
    seed_job(&db).await;
    let uri = "cairn://p/p/1/1/builder/terminal/dev";
    let first = subscribe_terminal_output_one_shot(&db, "j", uri, "ready", "agent")
        .await
        .unwrap();
    let second = subscribe_terminal_output_one_shot(&db, "j", uri, "listening", "agent")
        .await
        .unwrap();
    let repeated = subscribe_terminal_output_one_shot(&db, "j", uri, "ready", "agent")
        .await
        .unwrap();
    assert_eq!(first.id, repeated.id);
    assert_ne!(first.id, second.id);

    let mut expected = vec![
        (
            first.id,
            "j".to_string(),
            "ready".to_string(),
            uri.to_string(),
        ),
        (
            second.id,
            "j".to_string(),
            "listening".to_string(),
            uri.to_string(),
        ),
    ];
    expected.sort();
    let mut watchers = list_terminal_output_watchers(&db, uri).await.unwrap();
    watchers.sort();
    assert_eq!(watchers, expected);

    let mut by_slug = list_terminal_output_watchers_for_job_terminal(&db, "j", "dev")
        .await
        .unwrap();
    by_slug.sort();
    assert_eq!(by_slug, expected);
    // A different slug on the same job does not match.
    let other_slug = list_terminal_output_watchers_for_job_terminal(&db, "j", "build")
        .await
        .unwrap();
    assert!(other_slug.is_empty());

    // A different terminal URI shares nothing.
    let other = list_terminal_output_watchers(&db, "cairn://p/p/1/1/builder/terminal/other")
        .await
        .unwrap();
    assert!(other.is_empty());
}

#[test]
fn child_attention_message_with_detail_reads_detail_once() {
    let issue_uri = "cairn://p/p/2";
    let detail_uri = "cairn://p/p/2/1/builder/permissions/perm-2";
    let message = child_attention_message(
        issue_uri,
        "needs_approval",
        "agent_idle_with_work",
        Some(detail_uri),
    );

    assert_eq!(
            message,
            "[Child update] needs_approval/agent_idle_with_work. Read cairn://p/p/2/1/builder/permissions/perm-2."
        );
}

#[test]
fn child_attention_message_without_detail_reads_issue_once() {
    let issue_uri = "cairn://p/p/2";
    let message = child_attention_message(issue_uri, "needs_input", "question", None);

    assert_eq!(
        message,
        "[Child update] needs_input/question. Read cairn://p/p/2."
    );
    assert_eq!(message.matches(issue_uri).count(), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn scoped_fact_kinds_match_granularly() {
    let db = migrated_db().await;
    seed_job(&db).await;
    let kinds = vec![
        "pr_state_change".to_string(),
        "agent_idle_with_work".to_string(),
    ];
    subscribe(
        &db,
        "j",
        "issue",
        Some("cairn://p/p/2"),
        Some(&kinds),
        "agent",
    )
    .await
    .unwrap();
    mute(
        &db,
        "j",
        "issue",
        Some("cairn://p/p/2"),
        Some(&kinds),
        None,
        None,
        "agent",
    )
    .await
    .unwrap();
    assert!(
        matching_subscription(&db, "j", "issue", Some("cairn://p/p/2"), "pr_state_change")
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        matching_subscription(&db, "j", "issue", Some("cairn://p/p/2"), "question")
            .await
            .unwrap()
            .is_none()
    );
}

/// A narrow mute on a derived child watch narrows only what it names. The mute
/// row is the coordinator's only row for the child, but it must not shrink the
/// watch itself: unnamed facts still wake.
#[tokio::test(flavor = "current_thread")]
async fn narrow_mute_downgrades_only_the_facts_it_names() {
    let db = migrated_db().await;
    seed_job(&db).await;
    seed_child_issue(&db).await;
    let kinds = vec![
        "pr_state_change".to_string(),
        "agent_idle_with_work".to_string(),
    ];
    mute(
        &db,
        "j",
        "issue",
        Some(CHILD_URI),
        Some(&kinds),
        None,
        None,
        "agent",
    )
    .await
    .unwrap();

    assert_eq!(
        issue_watchers(&db, CHILD_URI).await.unwrap(),
        vec!["j".to_string()],
        "a muted coordinator still watches its child"
    );
    assert_eq!(
        mute_downgrade(
            &db,
            "j",
            "issue",
            Some(CHILD_URI),
            "pr_state_change",
            Wake::Wake
        )
        .await
        .unwrap(),
        Wake::Passive
    );
    assert_eq!(
        mute_downgrade(&db, "j", "issue", Some(CHILD_URI), "question", Wake::Wake)
            .await
            .unwrap(),
        Wake::Wake,
        "a fact the mute does not name still wakes"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn narrow_active_overrides_broad_muted_scope() {
    let db = migrated_db().await;
    seed_job(&db).await;
    subscribe(&db, "j", "issue", Some("cairn://p/p/2"), None, "agent")
        .await
        .unwrap();
    mute(
        &db,
        "j",
        "issue",
        Some("cairn://p/p/2"),
        None,
        None,
        None,
        "agent",
    )
    .await
    .unwrap();
    let kinds = vec!["question".to_string()];
    subscribe(
        &db,
        "j",
        "issue",
        Some("cairn://p/p/2"),
        Some(&kinds),
        "agent",
    )
    .await
    .unwrap();

    let question = matching_subscription(&db, "j", "issue", Some("cairn://p/p/2"), "question")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(question.state, WakeSubscriptionState::Active);
    assert_eq!(question.fact_kinds.as_ref().unwrap(), &kinds);

    let pr = matching_subscription(&db, "j", "issue", Some("cairn://p/p/2"), "pr_state_change")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pr.state, WakeSubscriptionState::Muted);
    assert!(pr.fact_kinds.is_none());
}

#[tokio::test(flavor = "current_thread")]
async fn muted_non_interrupt_wake_drops_but_interrupt_pierces_mute() {
    let db = migrated_db().await;
    seed_job(&db).await;
    let sub = mute(
        &db,
        "j",
        "issue",
        Some("cairn://p/p/2"),
        None,
        None,
        None,
        "agent",
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db);

    // CAIRN-1900: mute is downgrade-at-creation for pushes; the suppressed_wakes
    // digest store is gone. A non-interrupt wake to a muted source on these live
    // non-push callers is dropped and writes no suppressed_wakes row.
    let queue_action = route_wake(
        &orch,
        WakeEvent {
            source: WakeSource::Issue {
                reference: "cairn://p/p/2".to_string(),
            },
            fact_kind: "pr_state_change".to_string(),
            detail_uri: Some("cairn://p/p/2/1/pr".to_string()),
            delivery: WakeDelivery::Broadcast {
                message: "routine PR update".to_string(),
            },
            urgency: DeliveryUrgency::Queue,
            muted: MutedDelivery::Drop,
            fact_key: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(queue_action, WakeRouteAction::Dropped);
    assert!(
        peek_pending_suppressed_for_job(&orch.db.local, "j")
            .await
            .unwrap()
            .is_empty(),
        "a muted non-interrupt wake writes no suppressed_wakes digest row"
    );

    // Interrupt still pierces the mute and delivers.
    let interrupt_action = route_wake(
        &orch,
        WakeEvent {
            source: WakeSource::Issue {
                reference: "cairn://p/p/2".to_string(),
            },
            fact_kind: "question".to_string(),
            detail_uri: Some("cairn://p/p/2/1/questions/q".to_string()),
            delivery: WakeDelivery::Targeted {
                subscriber_job_id: sub.job_id.clone(),
                subscription_id: None,
                sender_name: None,
                message: "needs answer".to_string(),
                input_message_id: None,
                reporter_uri: None,
            },
            urgency: DeliveryUrgency::Interrupt,
            muted: MutedDelivery::Drop,
            fact_key: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(interrupt_action, WakeRouteAction::Delivered);
}

#[tokio::test(flavor = "current_thread")]
async fn passive_message_like_wake_respects_subscription_state() {
    let db = migrated_db().await;
    seed_job(&db).await;
    seed_default_job_subscriptions(&db, "j").await.unwrap();
    let orch = test_orchestrator(db);

    let delivered = route_wake(
        &orch,
        WakeEvent {
            source: WakeSource::User,
            fact_kind: FACT_KIND_MESSAGE.to_string(),
            detail_uri: Some("cairn://p/p/1/1/builder".to_string()),
            delivery: WakeDelivery::MessageDigest {
                subscriber_job_id: "j".to_string(),
                content: "passive note".to_string(),
            },
            urgency: DeliveryUrgency::Passive,
            muted: MutedDelivery::Drop,
            fact_key: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(delivered, WakeRouteAction::Delivered);
    assert!(
        peek_pending_suppressed_for_job(&orch.db.local, "j")
            .await
            .unwrap()
            .is_empty(),
        "active passive messages remain claimable through their original row, not wake digest"
    );

    unsubscribe_matching(&orch.db.local, "j", "user", None, "agent")
        .await
        .unwrap();
    let dropped = route_wake(
        &orch,
        WakeEvent {
            source: WakeSource::User,
            fact_kind: FACT_KIND_MESSAGE.to_string(),
            detail_uri: Some("cairn://p/p/1/1/builder".to_string()),
            delivery: WakeDelivery::MessageDigest {
                subscriber_job_id: "j".to_string(),
                content: "dropped note".to_string(),
            },
            urgency: DeliveryUrgency::Interrupt,
            muted: MutedDelivery::Drop,
            fact_key: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(dropped, WakeRouteAction::Dropped);
}

// ---- Child attention: derived from the parent edge (CAIRN-3293) -------------
//
// The recipient of a child's attention is the node currently driving the parent
// issue, resolved at wake time. These cover the three ways a coordinator comes
// to own a child (it filed the child, someone else filed it pre-parented, it
// started an execution on an already-parented parent) plus coordinator
// succession, since a snapshot taken at filing time got the first case right and
// silently failed the rest.

#[tokio::test(flavor = "current_thread")]
async fn a_parented_child_reaches_its_coordinator_with_no_subscription_row() {
    let db = migrated_db().await;
    seed_job(&db).await;
    seed_child_issue(&db).await;

    assert_eq!(
        coordinating_job_for_child_issue(&db, CHILD_URI)
            .await
            .unwrap(),
        Some("j".to_string())
    );
    assert_eq!(
        issue_watchers(&db, CHILD_URI).await.unwrap(),
        vec!["j".to_string()]
    );
    assert!(
        list_subscriptions_for_job(&db, "j")
            .await
            .unwrap()
            .is_empty(),
        "the watch is derived, so nothing is persisted for it"
    );
}

/// Coordinator succession. A second execution's coordinator on the parent issue
/// owns the parent's children from the moment it exists; the retired one stops
/// receiving them. Both directions of the CAIRN-3293 defect are this assertion.
#[tokio::test(flavor = "current_thread")]
async fn a_new_coordinator_execution_takes_over_the_parents_children() {
    let db = migrated_db().await;
    seed_job(&db).await;
    seed_child_issue(&db).await;
    seed_second_job(&db).await;

    assert_eq!(
        issue_watchers(&db, CHILD_URI).await.unwrap(),
        vec!["j2".to_string()],
        "the newest coordinator receives the child's gates, and only it"
    );
    assert!(
        coordinated_children_for_job(&db, "j")
            .await
            .unwrap()
            .open_uris()
            .is_empty(),
        "a superseded coordinator coordinates nothing"
    );
    assert_eq!(
        coordinated_children_for_job(&db, "j2")
            .await
            .unwrap()
            .open_uris(),
        vec![CHILD_URI.to_string()]
    );
}

/// A child filed by a job working some *other* issue, then parented here. The
/// recorded spawner only names the recipient while it sits on the child's own
/// parent issue, so this one is rejected and the parent's driver takes it. This
/// is one of CAIRN-3293's two failure modes, answered by validation rather than
/// by discarding the record.
#[tokio::test(flavor = "current_thread")]
async fn a_child_filed_by_another_issues_job_reaches_the_parents_coordinator() {
    let db = migrated_db().await;
    seed_job(&db).await;
    seed_child_issue(&db).await;
    db.execute_script(
            "
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
              VALUES('other','p',3,'Other','active','active','none',3,3);
            INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, created_at, updated_at)
              VALUES('filer','p','other','running','sf',9,9);
            ",
        )
        .await
        .unwrap();
    stamp_spawning_node(&db, "filer").await;

    assert_eq!(
        issue_watchers(&db, CHILD_URI).await.unwrap(),
        vec!["j".to_string()],
        "a spawner on another issue never enters the child's watcher set"
    );
}

/// CAIRN-3712, the reported bug. Every node of a `plan>coordinator` graph is
/// minted in one pass with one shared `created_at`, so recency alone cannot tell
/// the upstream planner from the coordinator that actually spawned the children —
/// and the tie resolved to the planner, which then received every child's
/// catch-up, question, permission, and review. The child records which node filed
/// it, so it reaches that node.
#[tokio::test(flavor = "current_thread")]
async fn a_spawned_child_reaches_the_node_that_filed_it_not_its_upstream() {
    let db = migrated_db().await;
    seed_plan_coordinator_graph(&db).await;
    stamp_spawning_node(&db, "coordinator").await;

    assert_eq!(
        issue_watchers(&db, CHILD_URI).await.unwrap(),
        vec!["coordinator".to_string()]
    );
    assert_eq!(
        coordinated_children_for_job(&db, "coordinator")
            .await
            .unwrap()
            .open_uris(),
        vec![CHILD_URI.to_string()],
        "and the /wakes projection agrees with the routing"
    );
    assert!(
        coordinated_children_for_job(&db, "planner")
            .await
            .unwrap()
            .open_uris()
            .is_empty(),
        "the upstream planner coordinates nothing it did not file"
    );
}

/// CAIRN-3293's case under the new design. The recorded spawner is validated on
/// every wake, so a coordinator whose execution has been superseded stops
/// receiving: the parent's children move to the execution that replaced it.
#[tokio::test(flavor = "current_thread")]
async fn a_superseded_spawner_hands_its_children_to_the_new_execution() {
    let db = migrated_db().await;
    seed_plan_coordinator_graph(&db).await;
    stamp_spawning_node(&db, "coordinator").await;
    db.execute_script(
            "
            UPDATE executions SET lifecycle='superseded' WHERE id='e1';
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle)
              VALUES('e2','plan-coordinator','i','p','running',20,2,'canonical');
            INSERT INTO jobs(id, project_id, issue_id, execution_id, node_name, status, current_session_id, started_at, created_at, updated_at)
              VALUES('coordinator-2','p','i','e2','coordinator','running','s-coord-2',21,20,20);
            ",
        )
        .await
        .unwrap();

    assert_eq!(
        issue_watchers(&db, CHILD_URI).await.unwrap(),
        vec!["coordinator-2".to_string()],
        "a retired coordinator does not keep the children it filed"
    );
    assert!(coordinated_children_for_job(&db, "coordinator")
        .await
        .unwrap()
        .open_uris()
        .is_empty());
}

/// A spawner that can no longer receive anything is no recipient: resolution
/// falls through to whoever is driving the parent now.
#[tokio::test(flavor = "current_thread")]
async fn a_dead_spawner_falls_through_to_the_parents_driver() {
    let db = migrated_db().await;
    seed_plan_coordinator_graph(&db).await;
    stamp_spawning_node(&db, "coordinator").await;
    db.execute_script(
        "
            UPDATE jobs SET started_at = 6, status = 'complete' WHERE id = 'planner';
            UPDATE jobs SET status = 'failed' WHERE id = 'coordinator';
            ",
    )
    .await
    .unwrap();

    assert_eq!(
        issue_watchers(&db, CHILD_URI).await.unwrap(),
        vec!["planner".to_string()]
    );
}

/// With no spawner recorded (a human-created child, a legacy row, an adopted
/// issue) the recipient is derived — and the same one-pass `created_at` tie is
/// broken by which node has actually started.
#[tokio::test(flavor = "current_thread")]
async fn the_derived_driver_is_the_node_that_started_last() {
    let db = migrated_db().await;
    seed_plan_coordinator_graph(&db).await;

    // The planner ran and finished; the coordinator started after it and is now
    // holding the issue open.
    db.execute_script(
        "
            UPDATE jobs SET started_at = 6, status = 'complete' WHERE id = 'planner';
            UPDATE jobs SET started_at = 7, status = 'idle' WHERE id = 'coordinator';
            ",
    )
    .await
    .unwrap();
    assert_eq!(
        issue_watchers(&db, CHILD_URI).await.unwrap(),
        vec!["coordinator".to_string()],
        "a started coordinator outranks the finished planner it came from"
    );

    // Rewind: the coordinator has not started yet, so the planner is still the
    // node driving the parent.
    db.execute(
        "UPDATE jobs SET started_at = NULL, status = 'pending' WHERE id = 'coordinator'",
        (),
    )
    .await
    .unwrap();
    assert_eq!(
        issue_watchers(&db, CHILD_URI).await.unwrap(),
        vec!["planner".to_string()],
        "a pending coordinator never outranks the node still running"
    );
}

/// Acquisition path 3: the child is already parented before any execution runs on
/// the parent, and the coordinator arrives later. Execution start mints nothing,
/// which is exactly why the recipient must be derived rather than minted.
#[tokio::test(flavor = "current_thread")]
async fn a_coordinator_started_after_the_child_still_receives_it() {
    let db = migrated_db().await;
    db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('p','w','P','P','/tmp',1,1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('i','p',1,'I','active','active','none',1,1);
            ",
        )
        .await
        .unwrap();
    seed_child_issue(&db).await;

    assert!(issue_watchers(&db, CHILD_URI).await.unwrap().is_empty());

    db.execute(
            "INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, created_at, updated_at)
             VALUES('late','p','i','running','sl',5,5)",
            (),
        )
        .await
        .unwrap();

    assert_eq!(
        issue_watchers(&db, CHILD_URI).await.unwrap(),
        vec!["late".to_string()]
    );
}

/// A coordinator's delegated sub-task is not a coordinator, even when it is the
/// newest job on the parent issue and holds a live session. This mis-pick is what
/// originally motivated snapshotting the spawning job (CAIRN-1302); the
/// recipe-root filter is what makes the live derivation safe from it.
#[tokio::test(flavor = "current_thread")]
async fn a_delegated_sub_task_never_coordinates_a_child() {
    let db = migrated_db().await;
    seed_job(&db).await;
    seed_child_issue(&db).await;
    db.execute(
            "INSERT INTO jobs(id, project_id, issue_id, parent_job_id, status, current_session_id, created_at, updated_at)
             VALUES('subtask','p','i','j','complete','ss',9,9)",
            (),
        )
        .await
        .unwrap();

    assert_eq!(
        issue_watchers(&db, CHILD_URI).await.unwrap(),
        vec!["j".to_string()]
    );
}

/// A failed job, or one that never ran, cannot be the coordinator — attention
/// falls back to the newest job that can actually receive it.
#[tokio::test(flavor = "current_thread")]
async fn a_failed_or_never_run_parent_job_does_not_coordinate() {
    let db = migrated_db().await;
    seed_job(&db).await;
    seed_child_issue(&db).await;
    db.execute_script(
            "
            INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, created_at, updated_at)
              VALUES('failed','p','i','failed','sx',8,8);
            INSERT INTO jobs(id, project_id, issue_id, status, created_at, updated_at)
              VALUES('unstarted','p','i','pending',9,9);
            ",
        )
        .await
        .unwrap();

    assert_eq!(
        issue_watchers(&db, CHILD_URI).await.unwrap(),
        vec!["j".to_string()]
    );
}

#[tokio::test(flavor = "current_thread")]
async fn an_unparented_issue_has_no_derived_watcher() {
    let db = migrated_db().await;
    seed_job(&db).await;
    db.execute(
            "INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
             VALUES('child','p',2,'Child','active','active','none',2,2)",
            (),
        )
        .await
        .unwrap();

    assert_eq!(
        coordinating_job_for_child_issue(&db, CHILD_URI)
            .await
            .unwrap(),
        None
    );
    assert!(issue_watchers(&db, CHILD_URI).await.unwrap().is_empty());
}

/// Opting out of a derived watch has no row to flip, so the refusal is recorded
/// as one. Without that, the derivation would re-add the coordinator on the very
/// next wake.
#[tokio::test(flavor = "current_thread")]
async fn an_explicit_unsubscribe_opts_a_coordinator_out_of_its_derived_watch() {
    let db = migrated_db().await;
    seed_job(&db).await;
    seed_child_issue(&db).await;

    assert_eq!(
        unsubscribe_matching(&db, "j", "issue", Some(CHILD_URI), "agent")
            .await
            .unwrap(),
        1
    );
    assert!(
        issue_watchers(&db, CHILD_URI).await.unwrap().is_empty(),
        "a recorded refusal survives the derivation"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn manual_watchers_and_the_derived_coordinator_both_watch() {
    let db = migrated_db().await;
    seed_job(&db).await;
    seed_child_issue(&db).await;
    db.execute(
            "INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, created_at, updated_at)
             VALUES('manual','p','i','complete','sm',3,3)",
            (),
        )
        .await
        .unwrap();
    subscribe(&db, "manual", "issue", Some(CHILD_URI), None, "agent")
        .await
        .unwrap();

    // `manual` is the newest recipe-root job on the parent, so it is also the
    // derived coordinator; its explicit row is what governs it, and no duplicate
    // recipient appears.
    assert_eq!(
        issue_watchers(&db, CHILD_URI).await.unwrap(),
        vec!["manual".to_string()]
    );
}

/// The broadcast router (external message replies on a child issue) resolves the
/// derived coordinator too, scoped to the default child fact kinds.
#[tokio::test(flavor = "current_thread")]
async fn broadcast_child_facts_match_the_derived_coordinator() {
    let db = migrated_db().await;
    seed_job(&db).await;
    seed_child_issue(&db).await;

    let matched = issue_recipients(&db, CHILD_URI, "message").await.unwrap();
    assert_eq!(matched.len(), 1);
    assert_eq!(
        matched[0].recipient,
        cairn_attention::wakes::StableRecipient::Job("j".into())
    );
    assert_eq!(
        matched[0].reasons,
        vec![cairn_attention::wakes::Reached {
            reason: cairn_attention::wakes::Reason::Parent {
                issue: CHILD_URI.into()
            },
            level: Wake::Wake,
        }]
    );

    // The derived watch carries exactly the fact vocabulary the seeded default
    // carried, so what the broadcast router reaches is unchanged. Notably
    // `external_message_reply` — the one fact still routed this way — is outside
    // that vocabulary and has always required an explicit broad issue
    // subscription, which the derivation deliberately does not widen.
    for outside in ["terminal_exit", "external_message_reply"] {
        assert!(
            issue_recipients(&db, CHILD_URI, outside)
                .await
                .unwrap()
                .is_empty(),
            "{outside} is outside the child fact vocabulary"
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn review_fact_aliases_match_legacy_child_subscription_kinds() {
    let db = migrated_db().await;
    seed_job(&db).await;
    let legacy = vec![
        "agent_idle_with_work".to_string(),
        "pr_state_change".to_string(),
    ];
    subscribe(
        &db,
        "j",
        "issue",
        Some("cairn://p/p/2"),
        Some(&legacy),
        "agent",
    )
    .await
    .unwrap();

    assert!(
        matching_subscription(&db, "j", "issue", Some("cairn://p/p/2"), "review")
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test(flavor = "current_thread")]
async fn source_taxonomy_is_validated() {
    let db = migrated_db().await;
    seed_job(&db).await;
    assert!(subscribe(&db, "j", "issue", None, None, "agent")
        .await
        .is_err());
    assert!(subscribe(&db, "j", "user", Some("nope"), None, "agent")
        .await
        .is_err());
    assert!(subscribe(&db, "j", "time", None, None, "agent")
        .await
        .is_err());
    let sub = subscribe(&db, "j", "user", None, None, "agent")
        .await
        .unwrap();
    assert_eq!(sub.source_kind, "user");
    assert!(sub.source_ref.is_none());
}

#[tokio::test(flavor = "current_thread")]
async fn mute_creates_a_scoped_subscription() {
    let db = migrated_db().await;
    seed_job(&db).await;
    let sub = mute(
        &db,
        "j",
        "issue",
        Some("cairn://p/p/99"),
        None,
        None,
        None,
        "agent",
    )
    .await
    .unwrap();
    assert_eq!(sub.state, WakeSubscriptionState::Muted);
    assert_eq!(sub.source_kind, "issue");
    assert_eq!(sub.source_ref.as_deref(), Some("cairn://p/p/99"));
    assert_eq!(list_subscriptions_for_job(&db, "j").await.unwrap().len(), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn default_seed_does_not_reactivate_unsubscribed_scope() {
    let db = migrated_db().await;
    seed_job(&db).await;
    seed_default_job_subscriptions(&db, "j").await.unwrap();
    unsubscribe_matching(&db, "j", "user", None, "agent")
        .await
        .unwrap();
    seed_default_job_subscriptions(&db, "j").await.unwrap();

    let user = matching_subscription(&db, "j", "user", None, "message")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(user.state, WakeSubscriptionState::Unsubscribed);
}

#[tokio::test(flavor = "current_thread")]
async fn default_job_subscriptions_cover_user_and_any_peer() {
    let db = migrated_db().await;
    seed_job(&db).await;
    seed_default_job_subscriptions(&db, "j").await.unwrap();
    let user = matching_subscription(&db, "j", "user", None, "message")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(user.state, WakeSubscriptionState::Active);
    let peer = matching_subscription(&db, "j", "peer", Some("cairn://p/p/1/1/planner"), "message")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(peer.state, WakeSubscriptionState::Active);
    assert!(
        peer.source_ref.is_none(),
        "broad peer subscription should match any peer ref"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn specific_peer_subscription_overrides_broad_default() {
    let db = migrated_db().await;
    seed_job(&db).await;
    seed_default_job_subscriptions(&db, "j").await.unwrap();
    subscribe(
        &db,
        "j",
        "peer",
        Some("cairn://p/p/1/1/planner"),
        None,
        "system",
    )
    .await
    .unwrap();
    mute(
        &db,
        "j",
        "peer",
        Some("cairn://p/p/1/1/planner"),
        None,
        None,
        None,
        "system",
    )
    .await
    .unwrap();

    let specific =
        matching_subscription(&db, "j", "peer", Some("cairn://p/p/1/1/planner"), "message")
            .await
            .unwrap()
            .unwrap();
    assert_eq!(specific.state, WakeSubscriptionState::Muted);
    assert_eq!(
        specific.source_ref.as_deref(),
        Some("cairn://p/p/1/1/planner")
    );

    let other = matching_subscription(
        &db,
        "j",
        "peer",
        Some("cairn://p/p/1/1/reviewer"),
        "message",
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(other.state, WakeSubscriptionState::Active);
    assert!(other.source_ref.is_none());
}

#[tokio::test(flavor = "current_thread")]
async fn source_matching_returns_best_subscription_for_every_subscriber() {
    let db = migrated_db().await;
    seed_job(&db).await;
    seed_second_job(&db).await;
    subscribe(&db, "j", "issue", Some("cairn://p/p/2"), None, "agent")
        .await
        .unwrap();
    subscribe(&db, "j2", "issue", Some("cairn://p/p/2"), None, "agent")
        .await
        .unwrap();
    let routine = vec!["pr_state_change".to_string()];
    mute(
        &db,
        "j2",
        "issue",
        Some("cairn://p/p/2"),
        Some(&routine),
        None,
        None,
        "agent",
    )
    .await
    .unwrap();

    // One candidate per subscriber, each reached through its own best row: a
    // mute keeps its subscriber, passively.
    let matches = issue_recipients(&db, "cairn://p/p/2", "pr_state_change")
        .await
        .unwrap();
    assert_eq!(matches.len(), 2);
    let reached = |job: &str| {
        matches
            .iter()
            .find(|candidate| {
                candidate.recipient == cairn_attention::wakes::StableRecipient::Job(job.into())
            })
            .unwrap()
    };
    assert_eq!(reached("j").level, Wake::Wake);
    assert!(!reached("j").only_muted());
    assert_eq!(reached("j2").level, Wake::Passive);
    assert!(reached("j2").only_muted());
}

#[tokio::test(flavor = "current_thread")]
async fn digest_render_names_lifted_scope_and_live_wake() {
    let notice = SuppressedWake {
        id: "n".to_string(),
        subscription_id: Some("s".to_string()),
        job_id: "j".to_string(),
        source_kind: "issue".to_string(),
        source_ref: Some("cairn://p/p/2".to_string()),
        fact_kind: Some("pr_state_change".to_string()),
        occurrences: 3,
        latest_detail_uri: Some("latest".to_string()),
        late_tool_result: None,
        content: None,
        created_at: 1,
        updated_at: 1,
        delivered_at: None,
    };
    let rendered = SuppressedWake::render_digest_with_context(&[notice], Some(&WakeSource::User));
    assert!(rendered.contains("lifting wake snooze on issue cairn://p/p/2"));
}

#[tokio::test(flavor = "current_thread")]
async fn mute_downgrade_lowers_wake_for_muted_source_only() {
    let db = migrated_db().await;
    seed_job(&db).await;
    // Unmuted source: a requested Wake stays Wake.
    assert_eq!(
        mute_downgrade(
            &db,
            "j",
            "issue",
            Some("cairn://p/p/2"),
            "review",
            Wake::Wake
        )
        .await
        .unwrap(),
        Wake::Wake
    );
    mute(
        &db,
        "j",
        "issue",
        Some("cairn://p/p/2"),
        None,
        None,
        None,
        "agent",
    )
    .await
    .unwrap();
    // Muted source: a requested Wake is downgraded to Passive (ride-along).
    assert_eq!(
        mute_downgrade(
            &db,
            "j",
            "issue",
            Some("cairn://p/p/2"),
            "review",
            Wake::Wake
        )
        .await
        .unwrap(),
        Wake::Passive
    );
    // Interrupt is never downgraded, even when muted.
    assert_eq!(
        mute_downgrade(
            &db,
            "j",
            "issue",
            Some("cairn://p/p/2"),
            "review",
            Wake::Interrupt
        )
        .await
        .unwrap(),
        Wake::Interrupt
    );
    // Passive is already the lowest level and short-circuits unchanged.
    assert_eq!(
        mute_downgrade(
            &db,
            "j",
            "issue",
            Some("cairn://p/p/2"),
            "review",
            Wake::Passive
        )
        .await
        .unwrap(),
        Wake::Passive
    );
}

/// The rebuild wake, judged against synthetic boots. Ancestry is answered from
/// a table here; `cairn_vcs::history::contains` has its own store tests.
mod rebuild {
    use super::*;
    use crate::orchestrator::build_change::BuildChange;
    use crate::runs::branch::CommitRefusal;
    use futures_util::future::BoxFuture;
    use std::time::Duration;

    const TARGET: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const CONTAINING: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const OLDER: &str = "cccccccccccccccccccccccccccccccccccccccc";

    /// Two commits off main that share the prefix `abcdef`.
    fn shared(digit: char) -> String {
        format!("abcdef{}", digit.to_string().repeat(34))
    }

    /// Main is `CONTAINING`, which contains `TARGET`; nothing else contains
    /// anything. A revision resolves by prefix over these commits and the two
    /// `shared` ones, and `main` names main.
    struct Graph;

    impl Containment for Graph {
        fn contains<'a>(
            &'a self,
            _project: &'a str,
            target_commit: &'a str,
            boot_commit: &'a str,
        ) -> BoxFuture<'a, Result<bool, String>> {
            let answer = target_commit == boot_commit
                || (target_commit == TARGET && boot_commit == CONTAINING);
            Box::pin(async move { Ok(answer) })
        }

        fn resolve_commit<'a>(
            &'a self,
            _project: &'a str,
            revision: &'a str,
        ) -> BoxFuture<'a, Result<String, CommitRefusal>> {
            let matching: Vec<String> = if revision == "main" {
                vec![CONTAINING.to_string()]
            } else {
                [TARGET, CONTAINING, OLDER]
                    .map(str::to_string)
                    .into_iter()
                    .chain([shared('0'), shared('1')])
                    .filter(|commit| commit.starts_with(revision))
                    .collect()
            };
            let answer = match matching.as_slice() {
                [] => Err(CommitRefusal::Unresolvable(format!(
                    "Could not resolve branch ref '{revision}' to a commit"
                ))),
                [one] => Ok(one.clone()),
                many => Err(CommitRefusal::Ambiguous {
                    candidates: many
                        .iter()
                        .map(|id| (id.clone(), format!("subject {}", &id[..7])))
                        .collect(),
                    total: many.len(),
                }),
            };
            Box::pin(async move { answer })
        }
    }

    fn boot(source_commit: Option<&str>) -> RunnerBoot {
        RunnerBoot {
            booted_at: 1_800_000_000,
            version: "0.13.9".to_string(),
            build_id: "content-v2:test".to_string(),
            source_commit: source_commit.map(str::to_string),
            build_change: None,
        }
    }

    /// A containing boot that changed builds, so it owes projects a notice.
    fn rebuilt_boot() -> RunnerBoot {
        RunnerBoot {
            build_change: Some(BuildChange {
                from_version: "0.13.8".to_string(),
                from_build_id: "content-v1:test".to_string(),
                to_version: "0.13.9".to_string(),
                to_build_id: "content-v2:test".to_string(),
                booted_at: 1_800_000_000,
            }),
            ..boot(Some(CONTAINING))
        }
    }

    fn commit_clause() -> RebuildClause {
        RebuildClause::new(RebuildTarget::from_stored(TARGET).unwrap(), "p")
    }

    async fn pass_on(orch: &Orchestrator, boot: &RunnerBoot) -> RebuildPass {
        evaluate_rebuild_wakes(orch, boot, &Graph, Duration::ZERO)
            .await
            .unwrap()
    }

    async fn pass(orch: &Orchestrator, commit: Option<&str>) -> RebuildPass {
        pass_on(orch, &boot(commit)).await
    }

    async fn armed(orch: &Orchestrator, job_id: &str) -> usize {
        list_subscriptions_for_job(&orch.db.local, job_id)
            .await
            .unwrap()
            .iter()
            .filter(|subscription| RebuildClause::from_subscription(subscription).is_some())
            .count()
    }

    /// The direct messages a run holds once the fact log's drain has run.
    async fn delivered(orch: &Orchestrator, run_id: &str) -> Vec<String> {
        crate::routes::drain_fact_log(orch).await;
        orch.db
            .local
            .query_all(
                "SELECT content FROM messages WHERE channel_type='direct' AND id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = ?1)",
                params![run_id],
                |row| row.text(0),
            )
            .await
            .unwrap()
    }

    fn queueable_orchestrator(db: LocalDb) -> Orchestrator {
        test_orchestrator_with_services(
            db,
            TestServicesBuilder::new()
                .with_process(RecordingProcessSpawner::new())
                .build(),
        )
    }

    #[test]
    fn a_stored_target_is_a_full_commit_or_an_issue_and_nothing_else() {
        assert_eq!(
            RebuildTarget::from_stored(&TARGET.to_ascii_uppercase()).unwrap(),
            RebuildTarget::Commit(TARGET.to_string()),
            "a commit id is stored lowercase"
        );
        assert_eq!(
            RebuildTarget::from_stored("cairn://p/cairn/6158").unwrap(),
            RebuildTarget::Issue {
                project: "cairn".to_string(),
                number: 6158
            }
        );
        for refused in ["abc123", "main", "cairn://p/cairn/6158/1/builder", ""] {
            assert!(
                RebuildTarget::from_stored(refused).is_err(),
                "{refused:?} is not a stored target"
            );
        }
    }

    /// The harness thread's sequence from cairn/9022: a rebuild wake on the
    /// 12-character id Cairn prints is resolved once, at subscribe, to the
    /// full id the clause stores; the reply says what it became; and the first
    /// boot containing that commit wakes the subscriber.
    #[tokio::test(flavor = "current_thread")]
    async fn a_printed_commit_id_is_stored_whole_and_wakes_when_a_containing_build_boots() {
        let db = migrated_db().await;
        let fixture = seed_queueable_node(&db).await;
        let orch = queueable_orchestrator(db);
        let printed = &TARGET[..12];
        let (clause, adjustment) = resolve_rebuild_clause(&Graph, printed, "p").await.unwrap();
        assert_eq!(clause, commit_clause(), "the clause stores the full id");
        let adjusted = adjustment.expect("a short form is adjusted").to_string();
        assert!(
            adjusted.contains(&format!(
                "Adjusted: `subscribe.contains` `{printed}` \u{2192} `{TARGET}`"
            )),
            "{adjusted}"
        );
        let (upper, _) = resolve_rebuild_clause(&Graph, &printed.to_ascii_uppercase(), "p")
            .await
            .unwrap();
        assert_eq!(upper, commit_clause(), "uppercase hex is an id");
        let (full, none) = resolve_rebuild_clause(&Graph, TARGET, "p").await.unwrap();
        assert_eq!(
            (full, none),
            (commit_clause(), None),
            "a full id is as written"
        );
        let (branch, _) = resolve_rebuild_clause(&Graph, "main", "p").await.unwrap();
        assert_eq!(
            branch.target,
            RebuildTarget::Commit(CONTAINING.to_string()),
            "a branch names the commit it is at when subscribed"
        );

        let outcome = subscribe_rebuild_once(
            &orch,
            fixture.job_id,
            &clause,
            "agent",
            Some(&boot(Some(OLDER))),
            &Graph,
        )
        .await
        .unwrap();
        assert!(matches!(outcome, RebuildSubscribeOutcome::Waiting(_)));
        assert_eq!(pass(&orch, Some(CONTAINING)).await.fired, 1);
        let messages = delivered(&orch, fixture.run_id).await;
        assert_eq!(messages.len(), 1);
        assert!(messages[0].contains(TARGET), "{}", messages[0]);
    }

    async fn refusal(raw: &str) -> String {
        resolve_rebuild_clause(&Graph, raw, "p").await.unwrap_err()
    }

    /// What `contains` still cannot be, each refused naming the entry in the
    /// words a rebuild request's requirement is refused in.
    #[tokio::test(flavor = "current_thread")]
    async fn a_contains_that_is_not_one_commit_on_main_is_refused_naming_it() {
        let ambiguous = refusal("abcdef").await;
        for expected in [
            "rebuild wake `subscribe.contains` `abcdef` is a prefix 2 commits share",
            &shared('0')[..12],
            &shared('1')[..12],
            "\"subject abcdef0\"",
            "name one with more characters",
        ] {
            assert!(ambiguous.contains(expected), "{expected}: {ambiguous}");
        }

        let absent = refusal("deadbeefdead").await;
        assert!(
            absent.contains("rebuild wake `subscribe.contains` `deadbeefdead` names no commit"),
            "{absent}"
        );

        let unlanded = refusal(&OLDER[..12]).await;
        assert!(
            unlanded.contains(&format!(
                "`subscribe.contains` `{}`: commit {OLDER} exists but is not reachable on main ({})",
                &OLDER[..12],
                &CONTAINING[..12]
            )),
            "{unlanded}"
        );

        let empty = refusal("  ").await;
        assert!(
            empty.contains("a rebuild wake requires contains: a commit on main"),
            "{empty}"
        );
    }

    /// Mute, unmute and unsubscribe name the stored row by the full id it
    /// keeps or by the short form subscribe was given, without asking the
    /// store again.
    #[tokio::test(flavor = "current_thread")]
    async fn unsubscribe_addresses_the_stored_row_by_its_full_id_or_the_printed_form() {
        let printed = &TARGET[..12];
        for form in [printed, TARGET, &TARGET[..20]] {
            let db = migrated_db().await;
            let fixture = seed_queueable_node(&db).await;
            let orch = queueable_orchestrator(db);
            let (clause, _) = resolve_rebuild_clause(&Graph, printed, "p").await.unwrap();
            subscribe_rebuild_once(&orch, fixture.job_id, &clause, "agent", None, &Graph)
                .await
                .unwrap();

            let addressed = address_rebuild_clause(&orch, &Graph, fixture.job_id, form, "p")
                .await
                .unwrap();
            assert_eq!(addressed, clause, "{form}");
            let changed = unsubscribe_matching(
                &orch.db.local,
                fixture.job_id,
                SOURCE_KIND_FACT,
                Some(&addressed.clause_ref().unwrap()),
                "agent",
            )
            .await
            .unwrap();
            assert_eq!(changed, 1, "{form}");
            let rows = list_subscriptions_for_job(&orch.db.local, fixture.job_id)
                .await
                .unwrap();
            let row = rows
                .iter()
                .find(|row| RebuildClause::from_subscription(row).is_some())
                .unwrap();
            assert_eq!(row.state, WakeSubscriptionState::Unsubscribed, "{form}");
        }
    }

    /// A prefix that begins several of the subscriber's own rebuild wakes is
    /// refused naming them; a longer one names its row.
    #[tokio::test(flavor = "current_thread")]
    async fn an_address_several_own_wakes_share_is_refused_naming_them() {
        let db = migrated_db().await;
        let fixture = seed_queueable_node(&db).await;
        let orch = queueable_orchestrator(db);
        for digit in ['0', '1'] {
            let clause = RebuildClause::new(RebuildTarget::Commit(shared(digit)), "p");
            subscribe_rebuild_once(&orch, fixture.job_id, &clause, "agent", None, &Graph)
                .await
                .unwrap();
        }
        let refused = address_rebuild_clause(&orch, &Graph, fixture.job_id, "abcdef", "p")
            .await
            .unwrap_err();
        for expected in ["begins 2 of your rebuild wakes", &shared('0'), &shared('1')] {
            assert!(refused.contains(expected), "{expected}: {refused}");
        }
        assert_eq!(
            address_rebuild_clause(&orch, &Graph, fixture.job_id, "abcdef1", "p")
                .await
                .unwrap()
                .target,
            RebuildTarget::Commit(shared('1'))
        );
    }

    #[test]
    fn an_unstamped_wait_says_how_a_stamped_boot_comes_about_once() {
        let clause = RebuildClause::new(
            RebuildTarget::from_stored("cairn://p/cairn/6158").unwrap(),
            "cairn",
        );
        let reply =
            RebuildSubscribeOutcome::Waiting(RebuildWait::UnknownBootCommit).describe(&clause);
        assert_eq!(reply.matches(&unstamped_build_wait()).count(), 1, "{reply}");
        assert!(!reply.contains(".."), "{reply}");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn the_stored_clause_reads_back_and_renders_with_its_target() {
        let db = migrated_db().await;
        let fixture = seed_queueable_node(&db).await;
        let orch = queueable_orchestrator(db);
        subscribe_rebuild_once(
            &orch,
            fixture.job_id,
            &commit_clause(),
            "agent",
            None,
            &Graph,
        )
        .await
        .unwrap();
        let subscriptions = list_subscriptions_for_job(&orch.db.local, fixture.job_id)
            .await
            .unwrap();
        let row = subscriptions
            .iter()
            .find(|subscription| subscription.source_kind == SOURCE_KIND_FACT)
            .expect("a rebuild wake is a fact subscription");
        assert!(row.one_shot);
        assert_eq!(RebuildClause::from_subscription(row), Some(commit_clause()));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn fires_once_on_the_first_boot_that_contains_the_target_and_never_on_unknown() {
        let db = migrated_db().await;
        let fixture = seed_queueable_node(&db).await;
        let orch = queueable_orchestrator(db);
        let outcome = subscribe_rebuild_once(
            &orch,
            fixture.job_id,
            &commit_clause(),
            "agent",
            Some(&boot(Some(OLDER))),
            &Graph,
        )
        .await
        .unwrap();
        assert_eq!(
            outcome,
            RebuildSubscribeOutcome::Waiting(RebuildWait::NotContained {
                boot_commit: OLDER.to_string()
            })
        );

        assert_eq!(
            pass(&orch, None).await,
            RebuildPass {
                waiting: 1,
                ..RebuildPass::default()
            },
            "a boot whose commit is unknown satisfies nothing"
        );
        assert_eq!(
            pass(&orch, Some(OLDER)).await,
            RebuildPass {
                waiting: 1,
                ..RebuildPass::default()
            },
            "a boot that does not contain the target leaves it waiting"
        );
        assert!(delivered(&orch, fixture.run_id).await.is_empty());
        assert_eq!(armed(&orch, fixture.job_id).await, 1);

        assert_eq!(
            pass(&orch, Some(CONTAINING)).await,
            RebuildPass {
                fired: 1,
                ..RebuildPass::default()
            }
        );
        assert_eq!(
            armed(&orch, fixture.job_id).await,
            0,
            "the firing spends it as its receipt is written"
        );
        let messages = delivered(&orch, fixture.run_id).await;
        assert_eq!(messages.len(), 1);
        assert!(
            !messages[0].contains(" \u{b7} rebuild] "),
            "a boot with no project notice is not framed as one: {}",
            messages[0]
        );
        for fact in [
            "booted with a build that contains",
            TARGET,
            CONTAINING,
            "0.13.9",
            "content-v2:test",
        ] {
            assert!(
                messages[0].contains(fact),
                "{fact} missing: {}",
                messages[0]
            );
        }
        assert_eq!(armed(&orch, fixture.job_id).await, 0, "firing spends it");

        assert_eq!(pass(&orch, Some(CONTAINING)).await, RebuildPass::default());
        assert_eq!(
            delivered(&orch, fixture.run_id).await.len(),
            1,
            "a later containing boot does not fire it again"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn fires_at_once_when_the_current_boot_already_contains_the_target() {
        let db = migrated_db().await;
        let fixture = seed_queueable_node(&db).await;
        let orch = queueable_orchestrator(db);
        let outcome = subscribe_rebuild_once(
            &orch,
            fixture.job_id,
            &commit_clause(),
            "agent",
            Some(&boot(Some(CONTAINING))),
            &Graph,
        )
        .await
        .unwrap();
        assert_eq!(outcome, RebuildSubscribeOutcome::FiredNow);
        let messages = delivered(&orch, fixture.run_id).await;
        assert_eq!(messages.len(), 1);
        assert_eq!(armed(&orch, fixture.job_id).await, 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_issue_target_waits_for_its_merge_then_resolves_through_the_merge_commit() {
        let db = migrated_db().await;
        let fixture = seed_queueable_node(&db).await;
        db.execute_script(
            "INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
               VALUES('i2','p',2,'Target','active','active','none',1,1);",
        )
        .await
        .unwrap();
        let orch = queueable_orchestrator(db);

        let missing =
            RebuildClause::new(RebuildTarget::from_stored("cairn://p/p/99").unwrap(), "p");
        assert!(
            subscribe_rebuild_once(&orch, fixture.job_id, &missing, "agent", None, &Graph)
                .await
                .is_err(),
            "an issue that does not exist is refused, not waited on forever"
        );

        let clause = RebuildClause::new(
            RebuildTarget::from_stored("cairn://p/p/2").unwrap(),
            "other",
        );
        assert_eq!(clause.project, "p", "an issue's own project answers");
        let outcome = subscribe_rebuild_once(
            &orch,
            fixture.job_id,
            &clause,
            "agent",
            Some(&boot(Some(CONTAINING))),
            &Graph,
        )
        .await
        .unwrap();
        assert_eq!(
            outcome,
            RebuildSubscribeOutcome::Waiting(RebuildWait::IssueNotMerged),
            "a not-yet-merged issue is accepted and waits"
        );

        orch.db
            .local
            .execute(
                "INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch,
                                            target_branch, status, opened_at, updated_at,
                                            merged_commit, merged_at)
                 VALUES ('mr', 'j', 'p', 'i2', 'Target', 'agent/b', 'main', 'merged', 1, 5, ?1, 5)",
                params![TARGET],
            )
            .await
            .unwrap();
        assert_eq!(
            pass(&orch, Some(OLDER)).await.waiting,
            1,
            "merged, but this boot does not contain the merge commit"
        );
        assert_eq!(pass(&orch, Some(CONTAINING)).await.fired, 1);
        let messages = delivered(&orch, fixture.run_id).await;
        assert!(
            messages[0].contains(&format!("cairn://p/p/2 (merged as `{TARGET}`)")),
            "{}",
            messages[0]
        );
    }

    /// (e) A closed thread cannot take the wake now. The firing is still
    /// written and the subscription spent, so no later boot fires it again;
    /// the receipt waits, listed on the thread's `/wakes`, and is delivered
    /// once the thread reopens, and never again.
    #[tokio::test(flavor = "current_thread")]
    async fn a_closed_thread_s_firing_waits_queued_and_is_delivered_once_on_reopen() {
        let db = migrated_db().await;
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','w','P','P','/tmp',1,1);
             INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES('thread','p','general','active','none',1,1);",
        )
        .await
        .unwrap();
        let job_id = crate::threads::ensure_thread_session(&db, "thread")
            .await
            .unwrap();
        super::seed_run(&db, &job_id).await;
        let run_id = format!("{job_id}-run");
        let orch = queueable_orchestrator(db);
        subscribe_rebuild_once(&orch, &job_id, &commit_clause(), "agent", None, &Graph)
            .await
            .unwrap();

        set_thread_status(&orch.db.local, "closed").await;
        assert_eq!(pass(&orch, Some(CONTAINING)).await.fired, 1);
        assert_eq!(armed(&orch, &job_id).await, 0, "never re-armed");
        let now = || chrono::Utc::now().timestamp_millis();
        assert_eq!(
            crate::routes::flush_due_wakes(&orch, now()).await.unwrap(),
            1
        );
        assert!(delivered_now(&orch, &run_id).await.is_empty());
        assert_eq!(
            crate::routes::flush_due_wakes(&orch, now()).await.unwrap(),
            0,
            "held, it is parked until its horizon, not polled"
        );
        let parked = orch
            .db
            .local
            .query_opt_i64(
                "SELECT deliver_after FROM fact_log_wakes WHERE delivered_at IS NULL",
                (),
            )
            .await
            .unwrap()
            .unwrap();
        assert!(
            parked >= now() + crate::routes::HELD_HORIZON_MS - 60_000,
            "{parked}"
        );
        let thread = cairn_attention::wakes::StableRecipient::Thread("thread".into());
        let held = cairn_attention::wakes::overdue_receipts(
            &orch.db.local,
            &thread,
            chrono::Utc::now().timestamp_millis(),
        )
        .await
        .unwrap();
        assert_eq!(held.len(), 1, "the held firing is visible on /wakes");
        assert!(held[0].fact_key.starts_with(REBUILD_WAKE_KEY_PREFIX));

        reopen(&orch, "thread").await;
        assert_eq!(pass(&orch, Some(CONTAINING)).await, RebuildPass::default());
        assert_eq!(
            crate::routes::flush_due_wakes(&orch, now()).await.unwrap(),
            1,
            "reopening re-arms the held wake"
        );
        let messages = delivered_now(&orch, &run_id).await;
        assert_eq!(messages.len(), 1, "delivered once it can be");
        cairn_core_base::storage::recover_fact_log(&orch.db.local, i64::MAX / 2, 0)
            .await
            .unwrap();
        assert_eq!(delivered(&orch, &run_id).await.len(), 1, "and never again");
    }

    /// The direct messages a run holds now, without draining.
    async fn delivered_now(orch: &Orchestrator, run_id: &str) -> Vec<String> {
        orch.db
            .local
            .query_all(
                "SELECT content FROM messages WHERE channel_type='direct' AND id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = ?1)",
                params![run_id],
                |row| row.text(0),
            )
            .await
            .unwrap()
    }

    async fn reopen(orch: &Orchestrator, thread_id: &str) {
        crate::threads::crud::update_with_lifecycle(
            orch,
            &orch.db.local,
            crate::models::UpdateThread {
                id: thread_id.to_string(),
                name: None,
                jurisdiction: None,
                definition: None,
                status: Some(crate::models::ThreadStatus::Active),
                model: None,
            },
            crate::threads::crud::ThreadEditor::Agent,
        )
        .await
        .unwrap();
    }

    /// A held firing whose thread never reopens is dropped at the horizon,
    /// with its reason kept on the thread's `/wakes`, and never delivered.
    #[tokio::test(flavor = "current_thread")]
    async fn a_held_firing_is_dropped_at_its_horizon_and_stays_listed() {
        let db = migrated_db().await;
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','w','P','P','/tmp',1,1);
             INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES('thread','p','general','active','none',1,1);",
        )
        .await
        .unwrap();
        let job_id = crate::threads::ensure_thread_session(&db, "thread")
            .await
            .unwrap();
        super::seed_run(&db, &job_id).await;
        let run_id = format!("{job_id}-run");
        let orch = queueable_orchestrator(db);
        subscribe_rebuild_once(&orch, &job_id, &commit_clause(), "agent", None, &Graph)
            .await
            .unwrap();
        set_thread_status(&orch.db.local, "closed").await;
        assert_eq!(pass(&orch, Some(CONTAINING)).await.fired, 1);
        let now = || chrono::Utc::now().timestamp_millis();
        crate::routes::flush_due_wakes(&orch, now()).await.unwrap();

        // The horizon passes with the thread still closed.
        orch.db
            .local
            .execute_batch(&format!(
                "UPDATE delivery_receipts SET created_at = created_at - {};
                 UPDATE fact_log_wakes SET deliver_after = 0 WHERE delivered_at IS NULL;",
                crate::routes::HELD_HORIZON_MS + 1_000
            ))
            .await
            .unwrap();
        assert_eq!(
            crate::routes::flush_due_wakes(&orch, now()).await.unwrap(),
            1
        );
        let (state, why) = orch
            .db
            .local
            .query_opt(
                "SELECT state, last_refusal FROM delivery_receipts",
                (),
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(state, "dropped");
        assert_eq!(
            why.as_deref(),
            Some("held 7 days and never deliverable (the thread is closed); dropped")
        );
        let listed = cairn_attention::wakes::dropped_receipts(
            &orch.db.local,
            &cairn_attention::wakes::StableRecipient::Thread("thread".into()),
            REBUILD_WAKE_KEY_PREFIX,
            now() - crate::routes::HELD_HORIZON_MS,
        )
        .await
        .unwrap();
        assert_eq!(listed.len(), 1, "the drop stays visible on /wakes");

        reopen(&orch, "thread").await;
        assert!(
            delivered(&orch, &run_id).await.is_empty(),
            "never delivered"
        );
    }

    /// A project whose open top-level threads are `n0` and the routes
    /// fixture's thread `t`. The project took no turns, so it is outside the
    /// rebuild announcement's activity window.
    async fn notice_fixture(temp: &std::path::Path) -> (Orchestrator, Arc<LocalDb>) {
        let (orch, db) = crate::routes::fixture::orchestrator(temp, &[]).await;
        db.execute_batch(
            "INSERT INTO threads(id,project_id,name,status,created_at,updated_at) VALUES('n0','p','n0','active',1,1);
             INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,created_at,updated_at) VALUES('n0-job','n0','p','running','thread',1,1);
             INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('n0-run','n0-job','running',1,1);",
        )
        .await
        .unwrap();
        (orch, db)
    }

    fn project_clause() -> RebuildClause {
        RebuildClause::new(RebuildTarget::from_stored(TARGET).unwrap(), "cairn")
    }

    async fn told(db: &LocalDb, run: &str) -> Vec<(String, String)> {
        db.query_all(
            "SELECT sender_name, content FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = ?1) ORDER BY rowid",
            params![run],
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap()
    }

    /// How each wake owed to `n0` was delivered: (level, action).
    async fn n0_wakes(db: &LocalDb) -> Vec<(String, Option<String>)> {
        db.query_all(
            "SELECT level, delivered_action FROM fact_log_wakes WHERE recipient_key = 'thread:n0' ORDER BY id",
            (),
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .unwrap()
    }

    async fn count(db: &LocalDb, sql: &str) -> i64 {
        db.query_opt_i64(sql, ()).await.unwrap().unwrap_or_default()
    }

    /// (d) Nothing more after delivery: a later boot finds nothing pending,
    /// a repeated evaluator pass fires nothing, a restart's recovery delivers
    /// nothing, and a firing re-attempted for the same subscription is
    /// refused by its receipt.
    async fn nothing_more_for_n0(orch: &Orchestrator, db: &LocalDb, subscription_id: &str) {
        assert_eq!(pass_on(orch, &rebuilt_boot()).await, RebuildPass::default());
        cairn_core_base::storage::recover_fact_log(db, i64::MAX / 2, 0)
            .await
            .unwrap();
        crate::routes::drain_fact_log(orch).await;
        db.execute(
            "INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, fact_kinds_json, state, created_by, created_at, updated_at, one_shot)
             VALUES(?1, 'n0-job', ?2, ?3, ?4, 'active', 'agent', 1, 1, 1)",
            params![
                subscription_id,
                SOURCE_KIND_FACT,
                project_clause().clause_ref().unwrap(),
                fact_kinds_json(Some(&[RUNNER_BOOTED.to_string()]))
            ],
        )
        .await
        .unwrap();
        assert_eq!(
            pass_on(orch, &rebuilt_boot()).await,
            RebuildPass::default(),
            "the unique firing key refuses a second receipt"
        );
        crate::routes::drain_fact_log(orch).await;
        assert_eq!(told(db, "n0-run").await.len(), 1, "nothing more");
    }

    async fn subscribe_n0(orch: &Orchestrator, boot: Option<&RunnerBoot>) -> String {
        let outcome =
            subscribe_rebuild_once(orch, "n0-job", &project_clause(), "agent", boot, &Graph)
                .await
                .unwrap();
        if boot.is_none() {
            assert_eq!(outcome, RebuildSubscribeOutcome::NoBootRecorded);
        }
        let db = orch.db.local.clone();
        db.query_opt_text(
            "SELECT fact_key FROM delivery_receipts WHERE fact_key LIKE 'rebuild-wake:%'
             UNION ALL SELECT ?1 || id FROM wake_subscriptions WHERE job_id = 'n0-job' AND one_shot = 1",
            params![REBUILD_WAKE_KEY_PREFIX],
        )
        .await
        .unwrap()
        .and_then(|key| key.strip_prefix(REBUILD_WAKE_KEY_PREFIX).map(str::to_owned))
        .expect("the subscription or its firing")
    }

    /// A rebuild notice reaches every open top-level thread of the project
    /// passively, as Cairn's own line: never a child thread, never a closed
    /// one, and it wakes no idle thread.
    #[tokio::test]
    async fn a_rebuild_notice_reaches_open_top_level_threads_passively() {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = notice_fixture(temp.path()).await;
        db.execute_batch(
            "INSERT INTO threads(id,project_id,name,status,parent_thread_id,created_at,updated_at) VALUES('kid','p','kid','active','n0',2,2),('gone','p','gone','closed',NULL,2,2);
             INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,created_at,updated_at) VALUES('kid-job','kid','p','idle','thread',2,2),('gone-job','gone','p','idle','thread',2,2);",
        )
        .await
        .unwrap();
        let change = rebuilt_boot().build_change.unwrap();
        crate::orchestrator::build_change::announce_project(&orch, &change, "p", "cairn")
            .await
            .unwrap()
            .expect("the notice is new");
        crate::routes::drain_fact_log(&orch).await;

        let wakes = db
            .query_all(
                "SELECT recipient_key, level, clause_ref FROM fact_log_wakes WHERE source = 'project_notice' ORDER BY recipient_key",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
            )
            .await
            .unwrap();
        let reached: Vec<&str> = wakes.iter().map(|(key, _, _)| key.as_str()).collect();
        assert_eq!(reached, ["thread:n0", "thread:t"], "{wakes:?}");
        assert!(
            wakes.iter().all(|(_, level, clause)| level == "passive"
                && clause == "project-passive:project_notice.audience"),
            "{wakes:?}"
        );
        let messages = told(&db, "n0-run").await;
        assert_eq!(messages.len(), 1, "{messages:?}");
        assert_eq!(messages[0].0, "system");
        assert!(
            messages[0].1.starts_with("[cairn \u{b7} rebuild] "),
            "{}",
            messages[0].1
        );
    }

    #[tokio::test]
    async fn a_matching_standing_trigger_never_wakes_on_a_project_notice() {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = notice_fixture(temp.path()).await;
        db.execute(
            "INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, fact_kinds_json, state, created_by, created_at, updated_at)
             VALUES('trigger', 'n0-job', 'fact', '{\"fact\":\"project_notice\"}', '[\"project_notice\"]', 'active', 'agent', 1, 1)",
            (),
        )
        .await
        .unwrap();
        let change = rebuilt_boot().build_change.unwrap();
        crate::orchestrator::build_change::announce_project(&orch, &change, "p", "cairn")
            .await
            .unwrap()
            .expect("the notice is new");
        crate::routes::drain_fact_log(&orch).await;
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM delivery_receipts WHERE fact_key LIKE 'fact_log:project_notice:%' AND level != 'passive'"
            )
            .await,
            0,
            "every receipt for the notice is passive"
        );
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM fact_log_wakes WHERE source = 'project_notice' AND level != 'passive'"
            )
            .await,
            0,
            "no thread is woken"
        );
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM delivery_receipts WHERE recipient_id = 'n0' AND fact_key LIKE 'fact_log:project_notice:%'"
            )
            .await,
            1,
            "the triggered thread is still told, once"
        );
    }

    #[tokio::test]
    async fn a_matching_trigger_outside_the_census_receives_no_project_notice() {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = notice_fixture(temp.path()).await;
        db.execute_batch(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('q','w','Other','other','/tmp/other',1,1);
             INSERT INTO threads(id,project_id,name,status,parent_thread_id,created_at,updated_at) VALUES('kid','p','kid','active','n0',2,2),('far','q','far','active',NULL,2,2);
             INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,created_at,updated_at) VALUES('kid-job','kid','p','running','thread',2,2),('far-job','far','q','running','thread',2,2);
             INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, fact_kinds_json, state, created_by, created_at, updated_at)
               VALUES('kid-trigger', 'kid-job', 'fact', '{\"fact\":\"project_notice\"}', '[\"project_notice\"]', 'active', 'agent', 2, 2),
                     ('far-trigger', 'far-job', 'fact', '{\"fact\":\"project_notice\",\"project\":\"cairn\"}', '[\"project_notice\"]', 'active', 'agent', 2, 2);",
        )
        .await
        .unwrap();
        let change = rebuilt_boot().build_change.unwrap();
        crate::orchestrator::build_change::announce_project(&orch, &change, "p", "cairn")
            .await
            .unwrap()
            .expect("the notice is new");
        crate::routes::drain_fact_log(&orch).await;
        let reached = db
            .query_all(
                "SELECT recipient_id FROM delivery_receipts
                 WHERE fact_key LIKE 'fact_log:project_notice:%' ORDER BY recipient_id",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(
            reached,
            ["n0", "t"],
            "only the census hears it; the child and the other project's thread do not"
        );
    }

    #[tokio::test]
    async fn a_retired_camp_notice_row_is_settled_unmatched() {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = notice_fixture(temp.path()).await;
        db.execute(
            "INSERT INTO fact_log(project_id, source, identity, record_ref, fields_json, summary, presence, minted_at)
             VALUES('p', 'camp_notice', 'build-change:a:b:p', 'cairn://p/cairn/camps/base',
                    '{\"project\":\"cairn\",\"camp\":\"cairn://p/cairn/camps/base\",\"kind\":\"rebuild\",\"text\":\"Rebuilt.\"}',
                    'Rebuilt.', 'away', 1)",
            (),
        )
        .await
        .unwrap();
        crate::routes::drain_fact_log(&orch).await;
        assert_eq!(
            db.query_opt_text(
                "SELECT route_state FROM fact_log WHERE source = 'camp_notice'",
                ()
            )
            .await
            .unwrap()
            .as_deref(),
            Some(cairn_core_base::storage::route_state::UNMATCHED)
        );
        assert_eq!(count(&db, "SELECT COUNT(*) FROM fact_log_wakes").await, 0);
    }

    /// (a) A boot firing for a top-level thread is one message at wake, framed
    /// as the project's rebuild notice, when the notice was indexed first.
    #[tokio::test]
    async fn a_boot_firing_beside_an_indexed_notice_is_one_notice_message_at_wake() {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = notice_fixture(temp.path()).await;
        let subscription = subscribe_n0(&orch, None).await;
        let change = rebuilt_boot().build_change.unwrap();
        crate::orchestrator::build_change::announce_project(&orch, &change, "p", "cairn")
            .await
            .unwrap()
            .expect("the notice is new");
        crate::routes::index_pass(&orch, &crate::routes::EventLogPolicy::default())
            .await
            .unwrap();

        assert_eq!(pass_on(&orch, &rebuilt_boot()).await.fired, 1);
        crate::routes::drain_fact_log(&orch).await;
        let messages = told(&db, "n0-run").await;
        assert_eq!(messages.len(), 1, "{messages:?}");
        assert_eq!(messages[0].0, "system");
        assert!(
            messages[0].1.starts_with("[cairn \u{b7} rebuild] "),
            "{}",
            messages[0].1
        );
        assert_eq!(
            n0_wakes(&db).await,
            [("wake".to_string(), Some("delivered".to_string()))]
        );
        nothing_more_for_n0(&orch, &db, &subscription).await;
    }

    /// (a) The other write order, delivered before the notice is even
    /// indexed, and (f) a project outside the activity window still gets its
    /// notice: the firing mints it.
    #[tokio::test]
    async fn a_boot_firing_delivered_before_its_notice_is_indexed_is_still_one_message() {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = notice_fixture(temp.path()).await;
        let subscription = subscribe_n0(&orch, None).await;

        assert_eq!(pass_on(&orch, &rebuilt_boot()).await.fired, 1);
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM fact_log WHERE source = 'project_notice'"
            )
            .await,
            1,
            "the subscriber's project is told though it took no turns"
        );
        crate::routes::flush_due_wakes(&orch, i64::MAX)
            .await
            .unwrap();
        crate::routes::drain_fact_log(&orch).await;
        let messages = told(&db, "n0-run").await;
        assert_eq!(messages.len(), 1, "{messages:?}");
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM delivery_receipts WHERE recipient_id = 'n0' AND state = 'delivered'"
            )
            .await,
            2,
            "the notice's receipt was carried by the firing's message"
        );
        nothing_more_for_n0(&orch, &db, &subscription).await;
    }

    /// (b) Subscribing to a target the current boot already contains, after
    /// the thread read the boot's notice passively: one more message, at
    /// wake, with the notice's framing.
    #[tokio::test]
    async fn a_subscribe_time_firing_after_a_passive_notice_line_is_one_notice_message_at_wake() {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = notice_fixture(temp.path()).await;
        let change = rebuilt_boot().build_change.unwrap();
        crate::orchestrator::build_change::announce_project(&orch, &change, "p", "cairn")
            .await
            .unwrap();
        crate::routes::drain_fact_log(&orch).await;
        let passive = told(&db, "n0-run").await;
        assert_eq!(passive.len(), 1);

        let subscription = subscribe_n0(&orch, Some(&rebuilt_boot())).await;
        crate::routes::drain_fact_log(&orch).await;
        let messages = told(&db, "n0-run").await;
        assert_eq!(messages.len(), 2, "{messages:?}");
        assert_eq!(
            n0_wakes(&db).await,
            [
                ("passive".to_string(), Some("suppressed".to_string())),
                ("wake".to_string(), Some("delivered".to_string()))
            ]
        );
        let after = told(&db, "n0-run").await.len();
        assert_eq!(
            pass_on(&orch, &rebuilt_boot()).await,
            RebuildPass::default()
        );
        cairn_core_base::storage::recover_fact_log(&db, i64::MAX / 2, 0)
            .await
            .unwrap();
        crate::routes::drain_fact_log(&orch).await;
        assert_eq!(told(&db, "n0-run").await.len(), after);
        assert!(!subscription.is_empty());
    }

    /// (c) Subscribing to an already-contained target on a boot with no
    /// project notice: one message at wake, in the firing's own words.
    #[tokio::test]
    async fn a_subscribe_time_firing_with_no_notice_is_one_message_in_its_own_words() {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = notice_fixture(temp.path()).await;
        subscribe_n0(&orch, Some(&boot(Some(CONTAINING)))).await;
        crate::routes::drain_fact_log(&orch).await;
        let messages = told(&db, "n0-run").await;
        assert_eq!(messages.len(), 1, "{messages:?}");
        assert_eq!(messages[0].0, "system");
        // The firing's own wake holds the no-row sentinel, and nothing reads
        // it as a row: no event line, no events range.
        let sentinel = db
            .query_opt(
                "SELECT source, first_row_id, last_row_id FROM fact_log_wakes WHERE recipient_key = 'thread:n0'",
                (),
                |row| Ok((row.text(0)?, row.i64(1)?, row.i64(2)?)),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            sentinel,
            (REBUILD_WAKE_SOURCE.to_string(), NO_FACT_ROW, NO_FACT_ROW)
        );
        assert_eq!(
            n0_wakes(&db).await,
            [("wake".to_string(), Some("delivered".to_string()))]
        );
        assert_eq!(
            pass_on(&orch, &boot(Some(CONTAINING))).await,
            RebuildPass::default()
        );
        crate::routes::drain_fact_log(&orch).await;
        assert_eq!(told(&db, "n0-run").await.len(), 1);
    }

    /// Boot-time firings are paced by the drain: each one's wake comes due a
    /// spacing after the previous one's.
    #[tokio::test]
    async fn boot_firings_come_due_a_spacing_apart() {
        let temp = tempfile::tempdir().unwrap();
        let (orch, db) = notice_fixture(temp.path()).await;
        subscribe_n0(&orch, None).await;
        subscribe_rebuild_once(&orch, "watcher", &project_clause(), "agent", None, &Graph)
            .await
            .unwrap();
        let began = chrono::Utc::now().timestamp_millis();
        let pass = evaluate_rebuild_wakes(
            &orch,
            &boot(Some(CONTAINING)),
            &Graph,
            Duration::from_secs(3),
        )
        .await
        .unwrap();
        assert_eq!(pass.fired, 2);
        let due: Vec<i64> = db
            .query_all(
                "SELECT deliver_after FROM fact_log_wakes ORDER BY deliver_after",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap();
        assert_eq!(due.len(), 2);
        assert!(due[0] < began + 3_000, "the first is due at once: {due:?}");
        assert!(
            due[1] >= began + 3_000,
            "the second is due a spacing after the pass began: {due:?}"
        );
    }

    /// The single-fact pin, extended to the rebuild notice and its firings:
    /// however many threads wait on a rebuild, the boot is one project notice
    /// row, and each waiting thread gets exactly one message, at wake.
    #[tokio::test]
    async fn a_rebuild_is_one_notice_beside_its_firings_at_any_size() {
        for threads in [1usize, 3, 25] {
            let temp = tempfile::tempdir().unwrap();
            let (orch, db) = crate::routes::fixture::orchestrator(temp.path(), &[]).await;
            let mut seed = String::new();
            for n in 0..threads {
                seed.push_str(&format!(
                    "INSERT INTO threads(id,project_id,name,status,created_at,updated_at) VALUES('n{n}','p','n{n}','active',1,1);
                     INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,created_at,updated_at) VALUES('n{n}-job','n{n}','p','running','thread',1,1);
                     INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('n{n}-run','n{n}-job','running',1,1);"
                ));
            }
            db.execute_batch(&seed).await.unwrap();
            for n in 0..threads {
                subscribe_rebuild_once(
                    &orch,
                    &format!("n{n}-job"),
                    &project_clause(),
                    "agent",
                    None,
                    &Graph,
                )
                .await
                .unwrap();
            }
            assert_eq!(pass_on(&orch, &rebuilt_boot()).await.fired, threads);
            crate::routes::drain_fact_log(&orch).await;
            assert_eq!(
                count(
                    &db,
                    "SELECT COUNT(*) FROM fact_log WHERE source = 'project_notice'"
                )
                .await,
                1,
                "{threads} threads"
            );
            for n in 0..threads {
                let messages = told(&db, &format!("n{n}-run")).await;
                assert_eq!(messages.len(), 1, "n{n} of {threads}: {messages:?}");
            }
        }
    }
}

/// cairn/8350: every way a watched node's lanes stop for good wakes a
/// checks-settled subscriber once, in words that say how; a finished
/// subscriber holds no armed one-shot.
mod settled_endings {
    use super::*;
    use crate::orchestrator::TurnEndCancelReason;

    /// The watched node, `cairn://p/p/1/1/builder`, on issue `i`.
    const WATCHED: &str = "cairn://p/p/1/1/builder/checks";
    const TARGET: &str = "target";
    const WATCHER: &str = "watcher";

    /// A builder node with a branch on issue `i`, and a watcher on another
    /// issue holding a run, so a delivery to it persists a message rather
    /// than launching anything.
    async fn fixture() -> Orchestrator {
        let db = migrated_db().await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','p','/nonexistent/p',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',1,'Target','active','active','none',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('iw','p',2,'Watcher','active','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('e','r','i','p','running',1,1);
             INSERT INTO jobs(id,execution_id,issue_id,project_id,status,uri_segment,node_name,branch,created_at,updated_at)
               VALUES('target','e','i','p','idle','builder','builder','cairn/1',1,1);
             INSERT INTO jobs(id,project_id,issue_id,status,current_session_id,created_at,updated_at)
               VALUES('watcher','p','iw','complete','s-watcher',1,1);
             INSERT INTO runs(id,project_id,job_id,issue_id,created_at,updated_at)
               VALUES('watcher-run','p','watcher','iw',1,1);",
        )
        .await
        .unwrap();
        test_orchestrator(db)
    }

    async fn watch(orch: &Orchestrator) {
        subscribe_one_shot(
            &orch.db.local,
            WATCHER,
            "condition",
            Some(WATCHED),
            Some(&["checks_settled".to_string()]),
            "agent",
        )
        .await
        .unwrap();
    }

    /// Point the watched node at a review wave that ended `state`.
    async fn wave_ended(orch: &Orchestrator, state: &str, reason: &str) {
        orch.db
            .local
            .execute(
                "INSERT INTO turn_end_check_attempts(id,job_id,state,reason,created_at,updated_at)
                 VALUES('wave','target',?1,?2,2,2)",
                params![state, reason],
            )
            .await
            .unwrap();
        orch.db
            .local
            .execute(
                "UPDATE jobs SET turn_end_check_attempt_id='wave' WHERE id='target'",
                (),
            )
            .await
            .unwrap();
    }

    async fn merge(orch: &Orchestrator) {
        orch.db
            .local
            .execute("UPDATE issues SET status='merged' WHERE id='i'", ())
            .await
            .unwrap();
    }

    /// Every settled-checks message the watcher was told.
    async fn told(orch: &Orchestrator) -> Vec<String> {
        orch.db
            .local
            .query_all(
                "SELECT content FROM messages WHERE id IN (
                   SELECT message_id FROM message_recipients WHERE recipient_run_id = 'watcher-run')
                   AND content LIKE '[Checks%'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap()
    }

    async fn armed(orch: &Orchestrator) -> i64 {
        orch.db
            .local
            .query_one(
                "SELECT COUNT(*) FROM wake_subscriptions WHERE job_id = 'watcher' AND one_shot = 1",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap()
    }

    /// The node finished its turn and its wave (skipped here, as the live
    /// self-suspended rows were) long before the merge, so no wave announces
    /// the retirement. The resolution routes it, once.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_resolution_with_no_wave_in_flight_wakes_the_watcher_once() {
        let orch = fixture().await;
        watch(&orch).await;
        wave_ended(
            &orch,
            "skipped",
            "it is self-suspended on its own pending work",
        )
        .await;
        merge(&orch).await;

        for _replay in 0..2 {
            route_checks_settled_edges_for_issue(&orch, "i")
                .await
                .unwrap();
        }
        let told = told(&orch).await;
        assert_eq!(told.len(), 1, "{told:?}");
        assert!(
            told[0].contains("incomplete (merged before any review wave recorded a plan)"),
            "{}",
            told[0]
        );
        assert!(
            told[0].contains(
                "The review wave was skipped: it is self-suspended on its own pending work."
            ),
            "{}",
            told[0]
        );
        assert_eq!(armed(&orch).await, 0);
    }

    /// A wave the merge cancels is left to its own release, which routes the
    /// edge with the cancellation in its words; the resolution edge does not
    /// fire ahead of it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_wave_cancelled_by_the_merge_wakes_the_watcher_once_on_release() {
        let orch = fixture().await;
        watch(&orch).await;
        let attempt =
            crate::execution::checks_turn_end::request_turn_end_attempt(&orch, TARGET).unwrap();
        let slot = orch.try_begin_turn_end_checks(TARGET, &attempt).unwrap();
        crate::execution::checks_turn_end::transition_turn_end_attempt(
            &orch,
            TARGET,
            &attempt,
            "submitted",
            None,
        )
        .unwrap();
        merge(&orch).await;

        route_checks_settled_edges_for_issue(&orch, "i")
            .await
            .unwrap();
        assert!(
            told(&orch).await.is_empty(),
            "the wave in flight owns the edge"
        );

        assert!(orch.cancel_turn_end_checks(TARGET, TurnEndCancelReason::IssueResolved));
        slot.finish(
            "cancelled",
            "cancelled while the check wave was submitted because its issue resolved",
        )
        .await;
        let told = told(&orch).await;
        assert_eq!(told.len(), 1, "{told:?}");
        assert!(
            told[0].starts_with("[Checks merged before settlement]"),
            "{}",
            told[0]
        );
        assert!(
            told[0].contains(
                "The review wave was cancelled: cancelled while the check wave was submitted \
                 because its issue resolved."
            ),
            "{}",
            told[0]
        );
        assert_eq!(armed(&orch).await, 0);
    }

    /// A subscription a restart stranded (its wave was withdrawn, and the edge
    /// that would have fired is gone with the old process) is fired by the
    /// startup sweep. Sweeping again after another restart fires nothing more.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_startup_sweep_fires_a_stranded_watch_once_across_restarts() {
        let orch = fixture().await;
        watch(&orch).await;
        wave_ended(&orch, "withdrawn", "its issue is already merged").await;
        merge(&orch).await;

        let first = sweep_checks_settled_subscriptions(&orch).await;
        assert_eq!(
            first,
            ChecksWakeSweep {
                targets: 1,
                fired: 1,
                ..ChecksWakeSweep::default()
            }
        );
        let second = sweep_checks_settled_subscriptions(&orch).await;
        assert_eq!(second, ChecksWakeSweep::default());
        let told = told(&orch).await;
        assert_eq!(told.len(), 1, "{told:?}");
        assert!(
            told[0].contains(
                "The review wave was withdrawn before it ran: its issue is already merged."
            ),
            "{}",
            told[0]
        );
    }

    /// A node that can never settle further answers the subscribe itself.
    #[tokio::test(flavor = "multi_thread")]
    async fn subscribing_to_a_resolved_node_fires_at_once() {
        let orch = fixture().await;
        wave_ended(
            &orch,
            "completed",
            "check wave completed and delivery was persisted",
        )
        .await;
        merge(&orch).await;

        let outcome =
            subscribe_checks_settled_once(&orch, WATCHER, TARGET, "builder", WATCHED, "agent")
                .await
                .unwrap();
        assert_eq!(outcome, ChecksSubscribeOutcome::AlreadySettled);
        assert_eq!(told(&orch).await.len(), 1);
        assert_eq!(armed(&orch).await, 0);
    }

    /// A subscribe whose settlement read fails is refused, and leaves no row
    /// armed behind the refusal.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_refused_subscribe_leaves_nothing_armed() {
        let orch = fixture().await;
        // Live, with no repository at its path: the read cannot resolve.
        subscribe_checks_settled_once(&orch, WATCHER, TARGET, "builder", WATCHED, "agent")
            .await
            .unwrap_err();
        assert_eq!(armed(&orch).await, 0);
    }

    async fn one_shots_of(orch: &Orchestrator, job: &str) -> i64 {
        orch.db
            .local
            .query_one(
                "SELECT COUNT(*) FROM wake_subscriptions WHERE job_id = ?1 AND one_shot = 1",
                params![job.to_string()],
                |row| row.i64(0),
            )
            .await
            .unwrap()
    }

    async fn arm_one_shot(orch: &Orchestrator, job: &str, source: &str) {
        subscribe_one_shot(
            &orch.db.local,
            job,
            "condition",
            Some(source),
            Some(&["checks_settled".to_string()]),
            "agent",
        )
        .await
        .unwrap();
    }

    /// A builder that has handed off reads `complete` between turns for as
    /// long as its PR is in review, and is resumed on a wake in that state. The
    /// checks wake it arms on its own node and the settle wake filing a check
    /// request arms for it both survive its turn ending, and each wakes it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_handed_off_builder_is_woken_by_the_settle_wakes_it_armed() {
        use crate::execution::checks_settlement::{classify, ChecksSnapshot};
        const REQUEST: &str = "cairn://p/p/check-requests/7";
        let orch = fixture().await;
        orch.db
            .local
            .execute_script(
                "UPDATE issues SET status='waiting' WHERE id='i';
                 UPDATE jobs SET status='running' WHERE id='target';
                 INSERT INTO runs(id,project_id,job_id,issue_id,created_at,updated_at)
                   VALUES('target-run','p','target','i',1,1);",
            )
            .await
            .unwrap();
        arm_one_shot(&orch, TARGET, WATCHED).await;
        subscribe_settle_wake(&orch, TARGET, REQUEST, NOT_PLACED_SETTLE_WAKE_BY)
            .await
            .unwrap();
        // Its turn ends with the PR in review.
        orch.db
            .local
            .execute("UPDATE jobs SET status='complete' WHERE id='target'", ())
            .await
            .unwrap();
        assert_eq!(
            one_shots_of(&orch, TARGET).await,
            2,
            "ending a turn ends no wake"
        );

        let snapshot = ChecksSnapshot {
            settlement: classify(&[], crate::messages::delivery::HeadTurn::Idle, false),
            statuses: Vec::new(),
            terminal_reason: None,
            wave_state: Some("completed".to_string()),
            retired: None,
            platform_gaps: Vec::new(),
        };
        assert_eq!(
            route_checks_settled(&orch, "builder", WATCHED, &snapshot)
                .await
                .unwrap(),
            WakeRouteAction::Delivered
        );
        route_check_request_settled(
            &orch,
            REQUEST,
            format!("[Check request settled] `rust-lint` \u{2014} passed. Read {REQUEST}."),
        )
        .await;

        let told = orch
            .db
            .local
            .query_all(
                "SELECT content FROM messages WHERE id IN (
                   SELECT message_id FROM message_recipients WHERE recipient_run_id = 'target-run')
                   AND (content LIKE '[Checks%' OR content LIKE '[Check request%')",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(told.len(), 2, "{told:?}");
        assert_eq!(one_shots_of(&orch, TARGET).await, 0, "each fired once");
    }

    /// The facts that end delivery for good end a job's one-shots in the same
    /// write: its issue resolving, or its execution being fenced. A standing
    /// subscription stays, and so does the one-shot of a job a thread owns,
    /// which the router never treats as on a resolved issue.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_job_whose_issue_resolves_or_execution_is_fenced_holds_no_one_shot() {
        const ELSEWHERE: &str = "cairn://p/p/9/1/builder/checks";
        let orch = fixture().await;
        orch.db
            .local
            .execute_script(
                "INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at)
                   VALUES('t','p','t','active','none',1,1);
                 INSERT INTO jobs(id,project_id,issue_id,status,thread_id,created_at,updated_at)
                   VALUES('thread-task','p','i','idle','t',1,1);
                 INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
                   VALUES('e2','r','iw','p','running',1,1);
                 INSERT INTO jobs(id,execution_id,issue_id,project_id,status,uri_segment,created_at,updated_at)
                   VALUES('fenced','e2','iw','p','idle','builder',1,1);",
            )
            .await
            .unwrap();
        for job in [TARGET, "thread-task", "fenced"] {
            arm_one_shot(&orch, job, ELSEWHERE).await;
        }
        subscribe(
            &orch.db.local,
            TARGET,
            "issue",
            Some("cairn://p/p/9"),
            None,
            "agent",
        )
        .await
        .unwrap();

        merge(&orch).await;
        assert_eq!(one_shots_of(&orch, TARGET).await, 0, "resolution ends it");
        assert_eq!(
            one_shots_of(&orch, "thread-task").await,
            1,
            "a thread's stays"
        );
        let standing = orch
            .db
            .local
            .query_one(
                "SELECT COUNT(*) FROM wake_subscriptions
                  WHERE job_id = 'target' AND one_shot = 0 AND source_kind = 'issue'",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap();
        assert_eq!(standing, 1, "a standing subscription stays");

        assert_eq!(one_shots_of(&orch, "fenced").await, 1);
        orch.db
            .local
            .execute(
                "UPDATE executions SET lifecycle='superseded' WHERE id='e2'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(one_shots_of(&orch, "fenced").await, 0, "a fence ends it");
    }

    /// Settled lanes on a live node say how its wave ended when it did not
    /// answer for the head: skipped with nothing to run, withdrawn with lanes
    /// that never got a verdict.
    #[test]
    fn a_wave_that_did_not_answer_says_how_it_ended() {
        use crate::execution::checks_settlement::{classify, ChecksSnapshot};
        use crate::execution::checks_status::NodeCheckState;
        use crate::messages::delivery::HeadTurn;

        let snapshot = |state: NodeCheckState, wave: &str, reason: &str| {
            let lane = crate::execution::checks_status::NodeCheckStatus {
                observation_id: None,
                citation: None,
                job_id: TARGET.to_string(),
                request_id: None,
                name: "rust-lint".to_string(),
                state,
                policy: "advisory".to_string(),
                when: "review".to_string(),
                cached: None,
                duration_ms: None,
                ran_at: None,
                passed: None,
                failed: None,
                skipped: None,
                deferred: None,
                parser: None,
                complete: None,
                selection: None,
                suite_failures: None,
                failure_names: Vec::new(),
                output_tail: None,
                failure_kind: None,
                suppressed_after: None,
                executor: None,
                verified_on: None,
                notice: None,
                lint_findings: None,
                declared_unverified: None,
                progress: None,
                base_attribution: None,
                evidence: None,
                plan_audit_note: None,
            };
            let statuses = vec![lane];
            ChecksSnapshot {
                settlement: classify(&statuses, HeadTurn::Idle, false),
                statuses,
                terminal_reason: Some(reason.to_string()),
                wave_state: Some(wave.to_string()),
                retired: None,
                platform_gaps: Vec::new(),
            }
        };

        let skipped = format_checks_settled_message(
            "builder",
            WATCHED,
            &snapshot(
                NodeCheckState::NotApplicable,
                "skipped",
                "no review check applies to the changed files",
            ),
        );
        assert!(
            skipped.ends_with(
                "\n\nThe review wave was skipped: no review check applies to the changed files."
            ),
            "{skipped}"
        );

        let withdrawn = format_checks_settled_message(
            "builder",
            WATCHED,
            &snapshot(
                NodeCheckState::Pending,
                "withdrawn",
                "the job was cancelled",
            ),
        );
        assert!(
            withdrawn.ends_with(
                "\n\nThese lanes had no verdict: rust-lint. The review wave was withdrawn \
                 before it ran: the job was cancelled."
            ),
            "{withdrawn}"
        );
    }
}
