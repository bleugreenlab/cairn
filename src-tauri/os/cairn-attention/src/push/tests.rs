use cairn_db::turso::{params, Value};
use cairn_uri::parse_uri;

use super::enqueue::review_issue_eligible_conn;
use super::liveness::{
    exists, pushes_for_keys_sql, review_artifact_facts_sql, review_merge_requests_sql,
    subject_issues_sql,
};
use super::pending::pending_drain_sql;
use super::*;
use crate::storage::{DbError, RowExt};

#[tokio::test]
async fn caller_sql_keeps_its_call_site_through_exists() {
    use std::time::Duration;

    let dir = tempfile::tempdir().unwrap();
    let db = LocalDb::open(dir.path().join("exists.db")).await.unwrap();
    let conn = db.connect().await.unwrap();
    const SQL: &str = "SELECT 1 WHERE ?1 = 'issue'";
    let line = line!() + 1;
    let found = exists(&conn, SQL, "issue");
    assert!(found.await.unwrap());
    let holders = db.overdue_holders(Duration::ZERO, Duration::ZERO);
    assert_eq!(holders.len(), 1);
    assert_eq!(
        &*holders[0].statement,
        format!("{}:{line} SELECT 1 WHERE ?1 = 'issue'", file!())
    );
    assert!(!exists(&conn, "SELECT 1 WHERE ?1 = 'issue'", "other")
        .await
        .unwrap());
    assert!(exists(&conn, "SELECT missing_column", "issue")
        .await
        .is_err());
}

#[tokio::test]
async fn fixed_sql_names_the_chat_turn_count_helper() {
    use std::time::Duration;

    let db = migrated_db().await;
    let conn = db.connect().await.unwrap();
    assert_eq!(
        count_job_chat_turns(&conn, "absent", false).await.unwrap(),
        0
    );
    let holders = db.overdue_holders(Duration::ZERO, Duration::ZERO);
    assert_eq!(holders.len(), 1);
    let statement = &holders[0].statement;
    let helper_file = file!().replace("tests.rs", "read_cursors.rs");
    assert!(
        statement.starts_with(&format!("{helper_file}:")),
        "{statement}"
    );
    assert!(
        statement.contains("SELECT COUNT(*) FROM turns WHERE job_id = ?1"),
        "{statement}"
    );
    assert!(!statement.contains("raw connection"), "{statement}");
}

#[test]
fn operator_direct_key_preserves_delivery_and_reactivation_ids() {
    let key = direct_push_key(
        "delivery-message",
        Some(DirectTrigger::Operator("operator-message")),
    );
    assert_eq!(direct_message_id_from_key(&key), Some("delivery-message"));
    assert_eq!(operator_message_id_from_key(&key), Some("operator-message"));
    assert_eq!(
        operator_message_id_from_key(&direct_push_key("peer-message", None)),
        None
    );
}

#[test]
fn onboarding_reporter_stays_in_agent_text_without_an_operator_item() {
    let onboarding = direct_push_key(
        "first",
        Some(DirectTrigger::Reporter(
            cairn_domain::ONBOARDING_REPORTER_URI,
        )),
    );
    let other = direct_push_key(
        "other",
        Some(DirectTrigger::Reporter("cairn://reporters/checks")),
    );
    assert_eq!(direct_message_id_from_key(&onboarding), Some("first"));
    let pushes = [
        sample_push(&onboarding, ISSUE_URI),
        sample_push(&other, ISSUE_URI),
    ];
    let payload = push_event_content_json(&pushes, "kickoff and checks");
    let value: serde_json::Value = serde_json::from_str(&payload).unwrap();
    assert_eq!(value["active"].as_array().unwrap().len(), 1);
    assert_eq!(value["active"][0]["ordinal"], 1);
    assert_eq!(value["resolved"], "kickoff and checks");
}

#[test]
fn briefing_placements_stay_in_agent_text_without_operator_items() {
    let summary = QueuePlacementSummary {
        job_id: "owner".into(),
        generation: 1,
        text: String::new(),
        placements: std::collections::BTreeMap::from([(
            "execution".into(),
            QueuePlacement {
                reference: "proj/2".into(),
                position: 4,
            },
        )]),
    };
    let placement = sample_push(
        "queue-placement:owner",
        &serde_json::to_string(&summary).unwrap(),
    );
    let direct = sample_push("direct:message", ISSUE_URI);
    let pushes = [placement.clone(), direct];
    let resolved = render_pushes(&pushes).unwrap();
    assert!(resolved.contains("proj/2: queued 4"));
    let payload = push_event_content_json(&pushes, &resolved);
    let value: serde_json::Value = serde_json::from_str(&payload).unwrap();
    assert_eq!(value["active"].as_array().unwrap().len(), 1);
    assert_eq!(value["active"][0]["kind"], "message");
    assert!(value["catchup"].as_array().unwrap().is_empty());
    assert_eq!(push_event_type(&payload), "attention:briefing");

    let payload = push_event_content_json(&[placement], &resolved);
    let value: serde_json::Value = serde_json::from_str(&payload).unwrap();
    assert!(value["active"].as_array().unwrap().is_empty());
    assert!(value["catchup"].as_array().unwrap().is_empty());
    assert_eq!(push_event_type(&payload), "attention:delivery");
    assert!(value["resolved"]
        .as_str()
        .unwrap()
        .contains("proj/2: queued 4"));
}

#[test]
fn briefing_every_minted_push_kind_requires_an_address() {
    let kinds = [
        "review",
        "question",
        "permission",
        "catchup",
        "direct",
        "schedule",
        "automation",
        "condition",
        "gate",
        "tenet-verdict",
        "tenet-contradiction",
        "resolved",
        "tasks",
        "turn-checks",
        CHILD_STALL_PUSH_PREFIX,
        CHILD_UNRESUMED_PUSH_PREFIX,
        CHILD_UNOWNED_PUSH_PREFIX,
        CHILD_UNHANDED_PUSH_PREFIX,
        CHILD_UNPLACED_PUSH_PREFIX,
        "child-safety",
        "queue",
        "queue-placement",
        "post",
        "post-comment",
        "post-mention",
        "build-change",
        "child-refused",
        "handoff-checks",
        "turn-checks-held",
        "turn-checks-infrastructure",
        "measure",
        "project-passive",
        "origin-divergence",
        "origin-fast-forward",
        "explicit-replay-closed",
        "catch-up-review",
        "catch-up-refused",
        "service-failed",
        "service-schedule",
        "rebuild-wake",
        "future-kind",
    ];
    for kind in kinds {
        for reference in [
            ISSUE_URI,
            "https://example.com/path?q=1",
            "http://localhost:8080/",
            r#"{"job_id":"owner","text":"queued 4"}"#,
            "plain text",
            "cairn://",
            "cairn://not-a-resource",
            "file:///tmp/receipt",
            "javascript:alert(1)",
            "https://",
        ] {
            for wake in [Wake::Passive, Wake::Wake, Wake::Interrupt] {
                let mut push = sample_push(&format!("{kind}:source"), reference);
                push.wake = wake;
                let value: serde_json::Value =
                    serde_json::from_str(&pushes_to_briefing_json(&[push])).unwrap();
                let items: Vec<_> = ["active", "catchup"]
                    .iter()
                    .flat_map(|key| value[*key].as_array().unwrap())
                    .collect();
                let valid = reference == ISSUE_URI
                    || reference.starts_with("https://example.com/")
                    || reference.starts_with("http://localhost:");
                assert_eq!(
                    items.len(),
                    usize::from(valid && kind != "queue-placement"),
                    "{kind}: {reference}"
                );
                for item in items {
                    let uri = item["uri"].as_str().unwrap();
                    assert!(
                        parse_uri(uri).is_some()
                            || url::Url::parse(uri)
                                .is_ok_and(|url| matches!(url.scheme(), "http" | "https")
                                    && url.host_str().is_some())
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn briefing_internal_delivery_keeps_receipt_and_returns_unsent_launch() {
    let db = migrated_db().await;
    seed(&db).await;
    db.execute_script(
            "INSERT INTO sessions(id,job_id,backend,status,created_at,updated_at)
             VALUES('sess2','child-job','claude','open',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
             VALUES('hidden-turn','sess2','run-1','child-job',1,'pending','follow_up',1,1);",
        ).await.unwrap();
    let (id, _) = push(
        &db,
        "watcher",
        "cairn://p/proj/2",
        Wake::Passive,
        Boundary::Event,
        "queue-placement:owner",
    )
    .await
    .unwrap();
    let content = push_event_content_json(
        &[sample_push("queue-placement:owner", ISSUE_URI)],
        "proj/2: queued 4",
    );
    assert_eq!(push_event_type(&content), "attention:delivery");
    db.execute(
        "INSERT INTO events(id,run_id,turn_id,sequence,timestamp,event_type,data,created_at)
             VALUES('hidden-carry','run-1','hidden-turn',1,1,?1,?2,1)",
        params![push_event_type(&content), content],
    )
    .await
    .unwrap();
    let receipt = PushReceipt {
        id: id.clone(),
        generation: 1,
    };
    db.write(move |conn| {
        let receipt = receipt.clone();
        Box::pin(async move {
            stamp_delivered_conn(conn, &[receipt], "hidden-carry").await?;
            Ok(())
        })
    })
    .await
    .unwrap();
    assert!(list_pending(&db, "watcher").await.unwrap().is_empty());
    db.write(|conn| {
        Box::pin(async move {
            revert_turn_deliveries_conn(conn, "hidden-turn", TurnDelivery::NeverSent).await
        })
    })
    .await
    .unwrap();
    assert_eq!(list_pending(&db, "watcher").await.unwrap()[0].id, id);
}

#[test]
fn completed_ask_briefing_keeps_canonical_receipt_provenance() {
    let push = sample_push(
        "question:cairn://p/proj/2/1/planner/questions/q-1",
        "cairn://p/proj/2",
    );
    let receipt = cairn_db::models::ResolutionReceipt {
        id: Some("receipt-1".into()),
        surface: "channel_reply".into(),
        provider: Some("telegram".into()),
        conversation: Some("telegram:chat-42".into()),
        actor: Some("telegram:chat-42:user-7".into()),
        resolved_at: 1_786_590_456,
    };
    let resolutions = std::collections::HashMap::from([(
        "cairn://p/proj/2/1/planner/questions/q-1".to_string(),
        receipt,
    )]);
    let mut passive = push.clone();
    passive.wake = Wake::Passive;
    passive.key = "catchup:other".into();
    let pushes = [passive, push];
    let briefing: serde_json::Value = serde_json::from_str(
        &pushes_to_briefing_json_with_resolutions(&pushes, &resolutions),
    )
    .unwrap();
    assert_eq!(briefing["catchup"][0]["ordinal"], 0);
    assert_eq!(briefing["active"][0]["ordinal"], 1);
    let plain: serde_json::Value =
        serde_json::from_str(&push_event_content_json(&pushes, "resolved")).unwrap();
    assert_eq!(plain["active"][0]["ordinal"], 1);
    let resolution = &briefing["active"][0]["resolution"];
    assert_eq!(resolution["provider"], "telegram");
    assert_eq!(resolution["conversation"], "telegram:chat-42");
    assert_eq!(resolution["actor"], "telegram:chat-42:user-7");
    assert_eq!(resolution["resolvedAt"], 1_786_590_456_i64);
}
use crate::storage::LocalDb;

const ISSUE_URI: &str = "cairn://p/proj/2";

async fn migrated_db() -> LocalDb {
    crate::storage::migrated_test_db("attention-push.db").await
}

async fn seed(db: &LocalDb) {
    db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('p','w','Project','proj','/tmp/repo',1,1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
              VALUES('issue-1','p',2,'Child','active','active','none',1,1);
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
              VALUES('exec-1','default','issue-1','p','running',1,1);
            INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, created_at, updated_at)
              VALUES('watcher','p','issue-1','running','sess',1,1);
            INSERT INTO jobs(id, project_id, issue_id, execution_id, node_name, uri_segment, status, current_session_id, created_at, updated_at)
              VALUES('child-job','p','issue-1','exec-1','planner','planner','running','sess2',1,1);
            INSERT INTO runs(id, project_id, job_id, issue_id, created_at, updated_at)
              VALUES('run-1','p','child-job','issue-1',1,1);
            ",
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn placements_resolved_before_composition_are_retired_without_delivery() {
    let db = migrated_db().await;
    seed(&db).await;
    db.execute(
        "UPDATE executions SET queue_state='queued' WHERE id='exec-1'",
        (),
    )
    .await
    .unwrap();
    let summary = QueuePlacementSummary {
        job_id: "rescore:owner".into(),
        generation: 1,
        text: String::new(),
        placements: [(
            "exec-1".into(),
            QueuePlacement {
                reference: "proj/2".into(),
                position: 6,
            },
        )]
        .into(),
    };
    let content = serde_json::to_string(&summary).unwrap();
    push(
        &db,
        "watcher",
        &content,
        Wake::Passive,
        Boundary::Event,
        "queue-placement:owner",
    )
    .await
    .unwrap();
    let pending = list_pending_live(&db, "watcher").await.unwrap();
    assert_eq!(
        queue_placement_summary(&pending[0]).unwrap().render_text(),
        "proj/2: queued 6"
    );
    let mut mixed = summary.clone();
    mixed.text = "proj/3: endorsed by storage".into();
    push(
        &db,
        "watcher",
        &serde_json::to_string(&mixed).unwrap(),
        Wake::Passive,
        Boundary::Event,
        "queue-placement:owner",
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE executions SET queue_state=NULL WHERE id='exec-1'",
        (),
    )
    .await
    .unwrap();
    let partial = pending_deliverable_live(&db, "watcher", Boundary::Event)
        .await
        .unwrap();
    assert_eq!(
        queue_placement_summary(&partial[0]).unwrap().render_text(),
        mixed.text
    );
    assert!(queue_placement_summary(&partial[0])
        .unwrap()
        .placements
        .is_empty());
    assert_eq!(
        pending_queue_placement_text(&db, "watcher").await.unwrap(),
        mixed.text
    );

    push(
        &db,
        "watcher",
        &content,
        Wake::Passive,
        Boundary::Event,
        "queue-placement:owner",
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE executions SET queue_state='queued' WHERE id='exec-1'",
        (),
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE issues SET status='merged',completed_at=2,merged_at=2 WHERE id='issue-1'",
        (),
    )
    .await
    .unwrap();
    assert!(pending_queue_placement_text(&db, "watcher")
        .await
        .unwrap()
        .is_empty());
    assert!(list_pending_live(&db, "watcher").await.unwrap().is_empty());
    assert_eq!(db.query_one(
            "SELECT count(*) FROM attention_pushes WHERE retired_at IS NOT NULL AND retirement_reason='queue_placement_settled' AND delivered_event_id IS NULL",
            (), |row| row.i64(0),
        ).await.unwrap(), 1);
    db.execute(
        "UPDATE issues SET status='active',completed_at=NULL,merged_at=NULL WHERE id='issue-1'",
        (),
    )
    .await
    .unwrap();
    assert!(
        pending_queue_placement_text(&db, "watcher")
            .await
            .unwrap()
            .is_empty(),
        "a retired placement is not restored by reopening"
    );
}

#[tokio::test]
async fn review_eligibility_retries_a_snapshot_older_than_resolution() {
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };
    let db = Arc::new(migrated_db().await);
    seed(&db).await;
    let snapshot_ready = Arc::new(tokio::sync::Notify::new());
    let resolution_done = Arc::new(tokio::sync::Notify::new());
    let first = Arc::new(AtomicBool::new(true));
    let resolver = {
        let db = db.clone();
        let snapshot_ready = snapshot_ready.clone();
        let resolution_done = resolution_done.clone();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let result = runtime.block_on(async {
                snapshot_ready.notified().await;
                db.write(|conn| {
                    Box::pin(async move {
                        conn.execute(
                            "UPDATE issues SET status = 'merged' WHERE id = 'issue-1'",
                            (),
                        )
                        .await?;
                        retire_reviews_of_resolved_issue_conn(conn, ISSUE_URI, 500).await?;
                        Ok(())
                    })
                })
                .await
            });
            resolution_done.notify_one();
            result.unwrap();
        })
    };
    let minted = db
        .write(|conn| {
            let first = first.clone();
            let snapshot_ready = snapshot_ready.clone();
            let resolution_done = resolution_done.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query("SELECT status FROM issues WHERE id = 'issue-1'", ())
                    .await?;
                let status = rows.next().await?.unwrap().text(0)?;
                drop(rows);
                if first.swap(false, Ordering::SeqCst) {
                    assert_eq!(status, "active");
                    snapshot_ready.notify_one();
                    resolution_done.notified().await;
                }
                if review_issue_eligible_conn(conn, "issue-1").await? == 0 {
                    return Ok(None);
                }
                push_fingerprinted_conn(
                    conn,
                    "watcher",
                    ISSUE_URI,
                    Wake::Wake,
                    Boundary::Event,
                    "review:cairn://p/proj/2",
                    Some("artifact:2:501"),
                    false,
                )
                .await
            })
        })
        .await
        .unwrap();
    resolver.join().unwrap();
    assert!(
        minted.is_none(),
        "a stale eligible snapshot must retry into refusal"
    );
    assert!(list_pending(&db, "watcher").await.unwrap().is_empty());
}

const ASK: &str = "question:cairn://p/proj/2/1/planner/questions/q-1";
const ASK_URI: &str = "cairn://p/proj/2/1/planner/questions/q-1";

async fn subscribe(db: &LocalDb, job: &str, state: &str) {
    db.execute(
        "INSERT INTO wake_subscriptions
               (id, job_id, source_kind, source_ref, state, created_by, created_at, updated_at)
             VALUES(?1, ?2, 'issue', 'cairn://p/proj/2', ?3, 'agent', 1, 1)",
        (
            format!("sub-{job}-{state}"),
            job.to_string(),
            state.to_string(),
        ),
    )
    .await
    .unwrap();
}

async fn tell(db: &LocalDb, recipient: &str) -> String {
    push(db, recipient, ASK_URI, Wake::Wake, Boundary::Event, ASK)
        .await
        .unwrap()
        .0
}

async fn holders_of_the_ask(db: &LocalDb) -> Vec<String> {
    asks_held_by_agent(db, &[ASK])
        .await
        .unwrap()
        .into_keys()
        .collect()
}

#[tokio::test]
async fn an_ask_is_held_only_by_a_watcher_that_could_still_answer_it() {
    let db = migrated_db().await;
    seed(&db).await;

    assert!(
        holders_of_the_ask(&db).await.is_empty(),
        "nobody was told, so nobody holds it"
    );

    let id = tell(&db, "watcher").await;
    assert_eq!(holders_of_the_ask(&db).await, vec![ASK.to_string()]);

    stamp_delivered(&db, std::slice::from_ref(&id), "ev-1")
        .await
        .unwrap();
    assert_eq!(
        holders_of_the_ask(&db).await,
        vec![ASK.to_string()],
        "delivered is not resolved -- being told is what makes a watcher the holder"
    );

    for status in ["complete", "failed", "cancelled"] {
        db.execute("UPDATE jobs SET status=?1 WHERE id='watcher'", (status,))
            .await
            .unwrap();
        assert!(
            holders_of_the_ask(&db).await.is_empty(),
            "a {status} watcher cannot answer, so the ask falls through to the operator"
        );
    }
    db.execute("UPDATE jobs SET status='running' WHERE id='watcher'", ())
        .await
        .unwrap();

    db.execute(
        "UPDATE attention_pushes
                SET retired_at=2, retirement_reason='question_resolved'
              WHERE id=?1",
        (id.clone(),),
    )
    .await
    .unwrap();
    assert!(
        holders_of_the_ask(&db).await.is_empty(),
        "retirement is the obligation ending, so no agent is on the hook"
    );
}

#[tokio::test]
async fn a_ride_along_push_is_not_a_holder() {
    let db = migrated_db().await;
    seed(&db).await;
    push(&db, "watcher", ASK_URI, Wake::Passive, Boundary::Event, ASK)
        .await
        .unwrap();
    assert!(
        holders_of_the_ask(&db).await.is_empty(),
        "a passive ride-along was never a claim on the ask"
    );
}

#[tokio::test]
async fn a_watcher_that_stood_down_stops_holding_what_it_was_already_told() {
    for state in ["muted", "unsubscribed"] {
        let db = migrated_db().await;
        seed(&db).await;
        tell(&db, "watcher").await;
        assert_eq!(holders_of_the_ask(&db).await, vec![ASK.to_string()]);

        subscribe(&db, "watcher", state).await;
        assert!(
            holders_of_the_ask(&db).await.is_empty(),
            "{state} is read live, so it releases an ask raised before it"
        );
    }
}

#[tokio::test]
async fn one_live_watcher_among_dead_ones_still_holds_the_ask() {
    let db = migrated_db().await;
    seed(&db).await;
    db.execute(
        "INSERT INTO jobs(id, project_id, issue_id, status, created_at, updated_at)
             VALUES('gone','p','issue-1','complete',1,1)",
        (),
    )
    .await
    .unwrap();
    tell(&db, "watcher").await;
    tell(&db, "gone").await;
    assert_eq!(holders_of_the_ask(&db).await, vec![ASK.to_string()]);

    db.execute("UPDATE jobs SET status='complete' WHERE id='watcher'", ())
        .await
        .unwrap();
    assert!(holders_of_the_ask(&db).await.is_empty());
}

#[tokio::test]
async fn a_closed_threads_session_holds_nothing() {
    let db = migrated_db().await;
    seed(&db).await;
    db.execute_script(
        "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES('t','p','design','active','none',1,1);
             INSERT INTO jobs(id, thread_id, project_id, node_name, agent_config_id, status,
                              uri_segment, created_at, updated_at)
               VALUES('thread-session','t','p','Thread','thread','idle','thread',1,1);",
    )
    .await
    .unwrap();
    tell(&db, "thread-session").await;
    assert_eq!(holders_of_the_ask(&db).await, vec![ASK.to_string()]);

    db.execute("UPDATE threads SET status='closed' WHERE id='t'", ())
        .await
        .unwrap();
    assert!(
        holders_of_the_ask(&db).await.is_empty(),
        "a closed thread will not answer, so its children's asks go to the operator"
    );
}

#[tokio::test]
async fn an_unclassifiable_key_holds_nothing() {
    let db = migrated_db().await;
    seed(&db).await;
    push(
        &db,
        "watcher",
        "cairn://p/proj/2",
        Wake::Wake,
        Boundary::Event,
        "question:not-a-uri",
    )
    .await
    .unwrap();
    assert!(asks_held_by_agent(&db, &["question:not-a-uri"])
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn the_held_since_stamp_is_the_earliest_holders() {
    let db = migrated_db().await;
    seed(&db).await;
    db.execute(
        "INSERT INTO jobs(id, project_id, issue_id, status, created_at, updated_at)
             VALUES('second','p','issue-1','running',1,1)",
        (),
    )
    .await
    .unwrap();
    tell(&db, "watcher").await;
    tell(&db, "second").await;
    db.execute(
        "UPDATE attention_pushes SET created_at = CASE recipient
                 WHEN 'watcher' THEN 500 ELSE 900 END",
        (),
    )
    .await
    .unwrap();
    assert_eq!(
        asks_held_by_agent(&db, &[ASK]).await.unwrap().get(ASK),
        Some(&500),
        "held-since is the earliest holder's created_at, not the latest told"
    );
}

#[tokio::test]
async fn a_muted_parent_takes_a_ride_along_for_its_childs_question() {
    for (prefix, content_ref) in [
        ("question", ASK_URI),
        (
            "permission",
            "cairn://p/proj/2/1/planner/permissions/perm-1",
        ),
        ("review", "cairn://p/proj/2"),
    ] {
        let db = migrated_db().await;
        seed(&db).await;
        subscribe(&db, "watcher", "muted").await;

        let (_, effective) = push(
            &db,
            "watcher",
            content_ref,
            Wake::Wake,
            Boundary::Event,
            &format!("{prefix}:{content_ref}"),
        )
        .await
        .unwrap();
        assert_eq!(
            effective,
            Wake::Passive,
            "a muted parent must ride along on a {prefix} from that child, not be roused"
        );
    }
}

#[tokio::test]
async fn the_answerability_lookup_seeks_by_key() {
    let db = crate::storage::migrated_test_db("attention-push-held-plan.db").await;
    for width in [1usize, LIVE_REVIEW_WIDTH] {
        let keys = (0..width)
            .map(|n| Value::Text(format!("review:cairn://p/proj/{n}")))
            .collect();
        let plan = query_plan(&db, &pushes_for_keys_sql(width), keys).await;
        assert!(
            plan.contains("idx_attention_pushes_key"),
            "the lookup is driven by the keys it was handed (migration 0233), \
                 at width {width}:\n{plan}"
        );
        assert!(
            !plan.contains("SCAN attention_pushes") && !plan.contains("SCAN ap"),
            "a scan here is the whole push history re-read every five seconds \
                 per provider, at width {width}:\n{plan}"
        );
    }
}

const LIVE_REVIEW_WIDTH: usize = 400;

fn sample_push(key: &str, content_ref: &str) -> Push {
    Push {
        id: "placeholder".into(),
        recipient: "watcher".into(),
        content_ref: content_ref.into(),
        wake: Wake::Wake,
        boundary: Boundary::Event,
        key: key.into(),
        created_at: 1,
        delivered_event_id: None,
        generation: 1,
    }
}

async fn query_plan(db: &LocalDb, sql: &str, binds: Vec<Value>) -> String {
    let sql = format!("EXPLAIN QUERY PLAN {sql}");
    db.read(move |conn| {
        let sql = sql.clone();
        let binds = binds.clone();
        Box::pin(async move {
            let mut rows = conn.query(&sql, binds).await?;
            let mut plan = String::new();
            while let Some(row) = rows.next().await? {
                plan.push_str(&row.text(3)?);
                plan.push('\n');
            }
            Ok(plan)
        })
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn subject_resolution_statements_stay_on_the_backlog() {
    let db = migrated_db().await;
    for batch in [64, LIVE_REVIEW_WIDTH] {
        subject_resolution_plans_at(&db, batch).await;
    }
}

#[tokio::test]
async fn pending_drains_seek_only_the_live_backlog() {
    let db = migrated_db().await;
    for (name, sql, binds) in [
        (
            "list_pending",
            pending_drain_sql(false),
            vec![Value::Text("r".into())],
        ),
        (
            "pending_at_boundary",
            pending_drain_sql(true),
            vec![Value::Text("r".into()), Value::Text("event".into())],
        ),
    ] {
        let plan = query_plan(&db, &sql, binds).await;
        assert!(
            plan.contains("SEARCH p USING INDEX idx_attention_pushes_supersede (recipient=?"),
            "{name} must seek a partial index over active pending rows:\n{plan}"
        );
        assert!(
            !plan.lines().any(|step| step.starts_with("SCAN ")),
            "{name} must never walk attention_pushes:\n{plan}"
        );
    }
}

async fn subject_resolution_plans_at(db: &LocalDb, batch: usize) {
    let issues = query_plan(
        db,
        &subject_issues_sql(batch),
        (0..batch as i64).map(Value::Integer).collect(),
    )
    .await;
    assert!(
        issues.contains("idx_issues_number"),
        "the batch's issue numbers must seek (migration 0195):\n{issues}"
    );
    assert!(
        !issues.contains("idx_issues_project_id"),
        "reaching issues through the project index loads every issue of \
             every project the backlog names, which is the workspace:\n{issues}"
    );

    let ids: Vec<Value> = (0..batch)
        .map(|n| Value::Text(format!("issue-{n}")))
        .collect();

    let facts = query_plan(db, &review_artifact_facts_sql(batch), ids.clone()).await;
    assert!(
        facts.contains("SEARCH j USING INDEX idx_jobs_issue_id")
            && facts.contains("SEARCH a USING INDEX idx_artifacts_job_id"),
        "the artifact facts must be reached from the batch's issues, \
             jobs(issue_id) into artifacts(job_id):\n{facts}"
    );
    assert!(
        !facts.contains("idx_artifacts_type"),
        "an artifact index keyed by TYPE is keyed by a property of the \
             workspace: every plan or create-pr artifact ever written matches \
             it, and intersecting that set per job is the 8.2-second sweep \
             coming back. Nothing in this statement may mention \
             artifact_type:\n{facts}"
    );

    assert!(
        facts.contains("SEARCH newer USING COVERING INDEX idx_artifacts_output_job_version"),
        "the head probe must seek the output\'s version chain:\n{facts}"
    );

    let merge_requests = query_plan(db, &review_merge_requests_sql(batch), ids).await;
    assert!(
        merge_requests.contains("SEARCH merge_requests USING INDEX idx_mr_issue"),
        "the merge-request arm seeks by issue (migration 0195):\n{merge_requests}"
    );
}

#[tokio::test]
async fn a_mixed_batch_resolves_each_push_against_its_own_subject() {
    let db = migrated_db().await;
    seed(&db).await;
    db.execute_script(
            "INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
               VALUES('issue-live','p',7,'Live','active','active','none',1,1);
             INSERT INTO jobs(id, project_id, issue_id, status, created_at, updated_at)
               VALUES('job-live','p','issue-live','running',1,1);
             INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
               VALUES('mr-live','job-live','p','issue-live','t','b','main','open',1,1);",
        )
        .await
        .unwrap();

    let batch = vec![
        sample_push("review:cairn://p/proj/2", ISSUE_URI),
        sample_push("review:cairn://p/proj/7", "cairn://p/proj/7"),
        sample_push("direct:whoever", "cairn://p/proj/2"),
        sample_push("review:cairn://p/proj/999", "cairn://p/proj/999"),
    ];
    assert_eq!(
        resolve_live(&db, &batch).await.unwrap(),
        vec![false, true, true, true],
        "the last push names a missing issue and must fail open"
    );
}

#[tokio::test]
async fn subjects_do_not_cross_resolve_between_projects() {
    let db = migrated_db().await;
    seed(&db).await;
    db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p2','w','Other','other','/tmp/other',1,1);
             INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
               VALUES('issue-other','p2',2,'Other','active','active','none',1,1);
             INSERT INTO jobs(id, project_id, issue_id, status, created_at, updated_at)
               VALUES('job-other','p2','issue-other','running',1,1);
             INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
               VALUES('mr-other','job-other','p2','issue-other','t','b','main','open',1,1);",
        )
        .await
        .unwrap();

    let batch = vec![
        sample_push("review:cairn://p/proj/2", ISSUE_URI),
        sample_push("review:cairn://p/other/2", "cairn://p/other/2"),
    ];
    assert_eq!(
        resolve_live(&db, &batch).await.unwrap(),
        vec![false, true],
        "proj/2 must not inherit other/2's open PR"
    );
}

#[tokio::test]
async fn production_payload_resolves_question_receipt_from_push_key() {
    let db = migrated_db().await;
    seed(&db).await;
    db.execute("INSERT INTO prompts(id, run_id, job_id, questions, response, uri_segment, created_at, answered_at, resolution_id, resolution_surface, resolution_provider, resolution_conversation, resolution_actor) VALUES('prompt-1','run-1','child-job','[]','yes','q-1',10,1786590456000,'receipt-q','channel_reply','telegram','telegram:chat-42','telegram:user-7')", ()).await.unwrap();
    let push = sample_push(
        "question:cairn://p/proj/2/1/planner/questions/q-1",
        ISSUE_URI,
    );
    let payload: serde_json::Value = serde_json::from_str(
        &push_event_content_json_with_resolutions(&db, &[push], "answer")
            .await
            .unwrap(),
    )
    .unwrap();
    let receipt = &payload["active"][0]["resolution"];
    assert_eq!(receipt["provider"], "telegram");
    assert_eq!(receipt["conversation"], "telegram:chat-42");
    assert_eq!(receipt["actor"], "telegram:user-7");
    assert_eq!(receipt["resolvedAt"], 1_786_590_456_000_i64);
}

#[tokio::test]
async fn production_payload_resolves_permission_receipt_from_push_key() {
    let db = migrated_db().await;
    seed(&db).await;
    db.execute("INSERT INTO permission_requests(id, run_id, job_id, tool_use_id, tool_name, tool_input, status, response, uri_segment, created_at, responded_at, resolution_id, resolution_surface, resolution_provider, resolution_conversation, resolution_actor) VALUES('permission-1','run-1','child-job','tool-1','Bash','{}','approved','once','perm-1',10,1786590456000,'receipt-p','channel_reply','discord','discord:guild/channel','discord:user-9')", ()).await.unwrap();
    let push = sample_push(
        "permission:cairn://p/proj/2/1/planner/permissions/perm-1",
        ISSUE_URI,
    );
    let payload: serde_json::Value = serde_json::from_str(
        &push_event_content_json_with_resolutions(&db, &[push], "approved")
            .await
            .unwrap(),
    )
    .unwrap();
    let receipt = &payload["active"][0]["resolution"];
    assert_eq!(receipt["surface"], "channel_reply");
    assert_eq!(receipt["provider"], "discord");
    assert_eq!(receipt["conversation"], "discord:guild/channel");
    assert_eq!(receipt["actor"], "discord:user-9");
    assert_eq!(receipt["resolvedAt"], 1_786_590_456_000_i64);
}
async fn delivered_event(db: &LocalDb, id: &str) -> Option<String> {
    let id = id.to_string();
    db.read(|conn| {
        let id = id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT delivered_event_id FROM attention_pushes WHERE id=?1",
                    params![id.as_str()],
                )
                .await?;
            let out = match rows.next().await? {
                Some(row) => row.opt_text(0)?,
                None => None,
            };
            Ok::<Option<String>, DbError>(out)
        })
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn muted_turn_checks_push_is_created_passively() {
    let db = migrated_db().await;
    seed(&db).await;
    let checks_uri = "cairn://p/proj/2/1/builder/checks";
    crate::wakes::mute(
        &db,
        "watcher",
        "condition",
        Some(checks_uri),
        None,
        None,
        None,
        "agent",
    )
    .await
    .unwrap();

    let (_, effective_wake) = push_with_fingerprint(
        &db,
        "watcher",
        checks_uri,
        Wake::Wake,
        Boundary::Event,
        &format!("turn-checks:{checks_uri}"),
        Some("state"),
    )
    .await
    .unwrap();

    assert_eq!(effective_wake, Wake::Passive);
    let pending = list_pending(&db, "watcher").await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].wake, Wake::Passive);
}

#[tokio::test]
async fn push_inserts_a_pending_row() {
    let db = migrated_db().await;
    seed(&db).await;
    let (id, _) = push(
        &db,
        "watcher",
        "cairn://p/proj/2/1/builder",
        Wake::Wake,
        Boundary::Event,
        "review:cairn://p/proj/2",
    )
    .await
    .unwrap();

    let pending = list_pending(&db, "watcher").await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].id, id);
    assert_eq!(pending[0].recipient, "watcher");
    assert_eq!(pending[0].wake, Wake::Wake);
    assert_eq!(pending[0].boundary, Boundary::Event);
    assert_eq!(pending[0].key, "review:cairn://p/proj/2");
    assert!(pending[0].delivered_event_id.is_none());
}

#[tokio::test]
async fn push_supersedes_undelivered_same_key_in_place() {
    let db = migrated_db().await;
    seed(&db).await;
    let (first, _) = push(
        &db,
        "watcher",
        "ref-1",
        Wake::Passive,
        Boundary::Turn,
        "review:cairn://p/proj/2",
    )
    .await
    .unwrap();
    let (second, _) = push(
        &db,
        "watcher",
        "ref-2",
        Wake::Wake,
        Boundary::Event,
        "review:cairn://p/proj/2",
    )
    .await
    .unwrap();

    assert_eq!(first, second);
    let pending = list_pending(&db, "watcher").await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].content_ref, "ref-2");
    assert_eq!(pending[0].wake, Wake::Wake);
    assert_eq!(pending[0].boundary, Boundary::Event);
}

#[tokio::test]
async fn two_directs_to_one_recipient_do_not_collapse() {
    let db = migrated_db().await;
    seed(&db).await;
    let (id1, w1) = push(
        &db,
        "watcher",
        "cairn://p/proj/2/1/builder",
        Wake::Wake,
        Boundary::Event,
        "direct:msg-1",
    )
    .await
    .unwrap();
    let (id2, w2) = push(
        &db,
        "watcher",
        "cairn://p/proj/2/1/builder",
        Wake::Wake,
        Boundary::Event,
        "direct:msg-2",
    )
    .await
    .unwrap();
    assert_ne!(id1, id2, "distinct direct keys must not supersede");
    assert_eq!(
        w1,
        Wake::Wake,
        "direct is not issue-sourced, so no mute downgrade applies"
    );
    assert_eq!(
        w2,
        Wake::Wake,
        "direct is not issue-sourced, so no mute downgrade applies"
    );
    let pending = list_pending(&db, "watcher").await.unwrap();
    assert_eq!(pending.len(), 2, "both unread directs remain queued");
}

#[tokio::test]
async fn a_steer_direct_drains_ahead_of_older_queued_pushes() {
    let db = migrated_db().await;
    seed(&db).await;
    db.execute_script(
            "
            INSERT INTO messages(id, channel_type, sender_name, content, created_at, urgency)
              VALUES('m-queue','direct','system','older, queued',100,'queue');
            INSERT INTO messages(id, channel_type, sender_name, content, created_at, urgency)
              VALUES('m-steer','direct','system','newer, steer',300,'steer');
            INSERT INTO attention_pushes(id, recipient, content_ref, wake, boundary, key, created_at)
              VALUES('queued','watcher','r','wake','event','direct:m-queue',100);
            INSERT INTO attention_pushes(id, recipient, content_ref, wake, boundary, key, created_at)
              VALUES('issue','watcher','r','wake','event','k-issue',200);
            INSERT INTO attention_pushes(id, recipient, content_ref, wake, boundary, key, created_at)
              VALUES('steered','watcher','r','wake','event','direct:m-steer',300);
            ",
        )
        .await
        .unwrap();

    let order = |pending: Vec<Push>| pending.into_iter().map(|p| p.id).collect::<Vec<_>>();
    assert_eq!(
        order(list_pending(&db, "watcher").await.unwrap()),
        vec!["steered", "queued", "issue"]
    );
    assert_eq!(
        order(
            pending_at_boundary(&db, "watcher", Boundary::Event)
                .await
                .unwrap()
        ),
        vec!["steered", "queued", "issue"]
    );
}

#[tokio::test]
async fn delivered_push_is_not_superseded() {
    let db = migrated_db().await;
    seed(&db).await;
    let (first, _) = push(
        &db,
        "watcher",
        "ref-1",
        Wake::Wake,
        Boundary::Event,
        "review:cairn://p/proj/2",
    )
    .await
    .unwrap();
    assert_eq!(
        stamp_delivered(&db, std::slice::from_ref(&first), "event-1")
            .await
            .unwrap(),
        1
    );

    let (second, _) = push(
        &db,
        "watcher",
        "ref-2",
        Wake::Wake,
        Boundary::Event,
        "review:cairn://p/proj/2",
    )
    .await
    .unwrap();
    assert_ne!(first, second);

    let pending = list_pending(&db, "watcher").await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].id, second);
    assert_eq!(pending[0].content_ref, "ref-2");
}

#[tokio::test]
async fn list_pending_excludes_delivered() {
    let db = migrated_db().await;
    seed(&db).await;
    let (a, _) = push(
        &db,
        "watcher",
        "ref-a",
        Wake::Wake,
        Boundary::Event,
        "review:a",
    )
    .await
    .unwrap();
    let (b, _) = push(
        &db,
        "watcher",
        "ref-b",
        Wake::Wake,
        Boundary::Event,
        "question:b",
    )
    .await
    .unwrap();
    assert_eq!(stamp_delivered(&db, &[a], "ev").await.unwrap(), 1);

    let pending = list_pending(&db, "watcher").await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].id, b);
}

#[tokio::test]
async fn list_pending_orders_by_created_at() {
    let db = migrated_db().await;
    seed(&db).await;
    db.execute_script(
            "
            INSERT INTO attention_pushes(id, recipient, content_ref, wake, boundary, key, created_at)
              VALUES('late','watcher','r','wake','event','k1',200);
            INSERT INTO attention_pushes(id, recipient, content_ref, wake, boundary, key, created_at)
              VALUES('early','watcher','r','wake','event','k2',100);
            ",
        )
        .await
        .unwrap();

    let pending = list_pending(&db, "watcher").await.unwrap();
    assert_eq!(
        pending.iter().map(|p| p.id.as_str()).collect::<Vec<_>>(),
        vec!["early", "late"]
    );
}

async fn deliver_on_queued_turn(db: &LocalDb) -> String {
    db.execute_script(
            "
            INSERT INTO sessions(id, job_id, backend, status, created_at, updated_at)
              VALUES('sess2','child-job','claude','open',1,1);
            INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
              VALUES('turn-q','sess2','run-1','child-job',1,'pending','follow_up',1,1);
            INSERT INTO events(id, run_id, session_id, turn_id, sequence, timestamp, event_type, data, created_at)
              VALUES('brief-q','run-1','sess2','turn-q',1,1,'attention:briefing','{}',1);
            INSERT INTO events(id, run_id, session_id, turn_id, sequence, timestamp, event_type, data, created_at)
              VALUES('prompt-q','run-1','sess2','turn-q',2,1,'user','{}',1);
            ",
        )
        .await
        .unwrap();
    db.write(|conn| {
        Box::pin(async move {
            for id in ["brief-q", "prompt-q"] {
                cairn_db::storage::skyline_watermarks::record_event_insert(conn, id).await?;
            }
            Ok(())
        })
    })
    .await
    .unwrap();
    let id = tell(db, "watcher").await;
    assert_eq!(
        stamp_delivered(db, std::slice::from_ref(&id), "brief-q")
            .await
            .unwrap(),
        1
    );
    id
}

async fn event_exists(db: &LocalDb, id: &str) -> bool {
    db.query_opt_text("SELECT id FROM events WHERE id=?1", (id.to_string(),))
        .await
        .unwrap()
        .is_some()
}

async fn add_claimed_queue_input(db: &LocalDb) {
    db.execute_script(
            r#"
            INSERT INTO queued_messages(id, job_id, content, delivery, created_at, delivered_at)
              VALUES('queued-q','child-job','operator input','queue',1,2);
            INSERT INTO events(id, run_id, session_id, turn_id, sequence, timestamp, event_type, data, created_at)
              VALUES('input-q','run-1','sess2','turn-q',3,1,'user',
                     '{"queuedMessageId":"queued-q","raw":{"continuation_queue_claim":true}}',1);
            "#,
        )
        .await
        .unwrap();
}

async fn queue_input_is_pending(db: &LocalDb) -> bool {
    db.query_opt_text(
        "SELECT id FROM queued_messages WHERE id='queued-q' AND delivered_at IS NULL",
        (),
    )
    .await
    .unwrap()
    .is_some()
}

#[tokio::test]
async fn a_turn_that_never_reached_a_process_returns_its_delivery() {
    let db = migrated_db().await;
    seed(&db).await;
    let id = deliver_on_queued_turn(&db).await;
    add_claimed_queue_input(&db).await;
    let changes = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorded = changes.clone();
    db.announcements()
        .set_db_change(std::sync::Arc::new(move |payload| {
            recorded.lock().unwrap().push(payload);
        }));

    assert_eq!(
        revert_turn_deliveries(&db, "turn-q", TurnDelivery::Unknown)
            .await
            .unwrap(),
        2
    );
    assert!(queue_input_is_pending(&db).await);
    assert!(!event_exists(&db, "input-q").await);
    {
        let changes = changes.lock().unwrap();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0]["table"], "events");
        assert_eq!(changes[0]["action"], "delete");
        assert_eq!(changes[0]["sessionId"], "sess2");
    }

    assert_eq!(delivered_event(&db, &id).await, None);
    assert_eq!(list_pending(&db, "watcher").await.unwrap().len(), 1);
    assert!(!event_exists(&db, "brief-q").await);
    assert!(
        event_exists(&db, "prompt-q").await,
        "only the briefing is a delivery; the turn's own events stay"
    );
}

#[tokio::test]
async fn skyline_counts_that_are_too_low_do_not_block_a_returned_delivery() {
    let db = migrated_db().await;
    seed(&db).await;
    let id = deliver_on_queued_turn(&db).await;
    add_claimed_queue_input(&db).await;
    db.execute_script(
            "INSERT INTO event_vibes(event_id, session_id, css_color, phase, friction, model, created_at)
               VALUES('brief-q','sess2','red',0,0,'test',1);
             UPDATE job_skyline_watermarks SET event_count=1 WHERE job_id='child-job';
             UPDATE session_skyline_watermarks SET event_count=1, vibe_count=0 WHERE session_id='sess2';",
        )
        .await
        .unwrap();
    let marks = || async {
        db.query_one(
            "SELECT j.event_count, s.event_count, s.vibe_count,
                        j.event_revision, s.event_revision, s.vibe_revision
                 FROM job_skyline_watermarks j, session_skyline_watermarks s
                 WHERE j.job_id='child-job' AND s.session_id='sess2'",
            (),
            |row| (0..6).map(|i| row.i64(i)).collect::<Result<Vec<_>, _>>(),
        )
        .await
        .unwrap()
    };
    assert_eq!(marks().await, [1, 1, 0, 2, 2, 0]);

    assert_eq!(
        revert_turn_deliveries(&db, "turn-q", TurnDelivery::Unknown)
            .await
            .unwrap(),
        2
    );

    assert!(queue_input_is_pending(&db).await);
    assert_eq!(delivered_event(&db, &id).await, None);
    assert_eq!(list_pending(&db, "watcher").await.unwrap().len(), 1);
    assert!(!event_exists(&db, "brief-q").await);
    assert!(!event_exists(&db, "input-q").await);
    assert_eq!(marks().await, [0, 0, 0, 4, 4, 1]);
}

#[tokio::test]
async fn a_turn_whose_run_went_live_keeps_its_delivery() {
    let db = migrated_db().await;
    seed(&db).await;
    let id = deliver_on_queued_turn(&db).await;
    add_claimed_queue_input(&db).await;
    db.execute("UPDATE runs SET started_at=5 WHERE id='run-1'", ())
        .await
        .unwrap();

    assert_eq!(
        revert_turn_deliveries(&db, "turn-q", TurnDelivery::Unknown)
            .await
            .unwrap(),
        0
    );

    assert_eq!(delivered_event(&db, &id).await.as_deref(), Some("brief-q"));
    assert!(list_pending(&db, "watcher").await.unwrap().is_empty());
    assert!(event_exists(&db, "brief-q").await);
    assert!(!queue_input_is_pending(&db).await);
    assert!(event_exists(&db, "input-q").await);
}

#[tokio::test]
async fn a_known_failed_handoff_returns_its_delivery_even_on_a_live_run() {
    let db = migrated_db().await;
    seed(&db).await;
    let id = deliver_on_queued_turn(&db).await;
    db.execute("UPDATE runs SET started_at=5 WHERE id='run-1'", ())
        .await
        .unwrap();

    assert_eq!(
        revert_turn_deliveries(&db, "turn-q", TurnDelivery::NeverSent)
            .await
            .unwrap(),
        1
    );

    assert_eq!(delivered_event(&db, &id).await, None);
    assert!(!event_exists(&db, "brief-q").await);
}

#[tokio::test]
async fn a_revert_gives_way_to_a_newer_pending_push_on_the_same_key() {
    let db = migrated_db().await;
    seed(&db).await;
    async fn push_on(db: &LocalDb, key: &str, content_ref: &str) -> String {
        push(db, "watcher", content_ref, Wake::Wake, Boundary::Event, key)
            .await
            .unwrap()
            .0
    }
    let p = push_on(&db, "resolved:cairn://p/proj/2", "old").await;
    let q = push_on(&db, "resolved:cairn://p/proj/3", "other").await;
    db.execute(
        "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
             VALUES('brief-x','run-1',1,1,'attention:briefing','{}',1)",
        (),
    )
    .await
    .unwrap();
    assert_eq!(
        stamp_delivered(&db, &[p.clone(), q.clone()], "brief-x")
            .await
            .unwrap(),
        2
    );
    let p2 = push_on(&db, "resolved:cairn://p/proj/2", "new").await;
    assert_ne!(p2, p, "a delivered row is not superseded in place");

    assert_eq!(revert_delivery(&db, "brief-x").await.unwrap(), 1);

    let pending: Vec<(String, String)> = list_pending(&db, "watcher")
        .await
        .unwrap()
        .into_iter()
        .map(|push| (push.id, push.content_ref))
        .collect();
    assert_eq!(pending.len(), 2);
    assert!(pending.contains(&(q, "other".into())));
    assert!(pending.contains(&(p2, "new".into())));
    assert!(
        db.query_opt_text("SELECT id FROM attention_pushes WHERE id=?1", (p,))
            .await
            .unwrap()
            .is_none(),
        "the never-seen older row gives way to the newer one"
    );
    assert!(!event_exists(&db, "brief-x").await);
}

#[tokio::test]
async fn a_turn_revert_gives_way_to_a_newer_pending_push_on_the_same_key() {
    let db = migrated_db().await;
    seed(&db).await;
    let id = deliver_on_queued_turn(&db).await;
    let (content_ref, key) = db
        .query_one(
            "SELECT content_ref, key FROM attention_pushes WHERE id=?1",
            (id.clone(),),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    let (newer, _) = push(
        &db,
        "watcher",
        &content_ref,
        Wake::Wake,
        Boundary::Event,
        &key,
    )
    .await
    .unwrap();
    assert_ne!(newer, id);

    assert_eq!(
        revert_turn_deliveries(&db, "turn-q", TurnDelivery::NeverSent)
            .await
            .unwrap(),
        0
    );

    let pending = list_pending(&db, "watcher").await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].id, newer);
    assert!(!event_exists(&db, "brief-q").await);
}

#[tokio::test]
async fn stamp_delivered_is_idempotent_under_null_guard() {
    let db = migrated_db().await;
    seed(&db).await;
    let (id, _) = push(
        &db,
        "watcher",
        "ref",
        Wake::Wake,
        Boundary::Event,
        "review:x",
    )
    .await
    .unwrap();

    assert_eq!(
        stamp_delivered(&db, std::slice::from_ref(&id), "ev-1")
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        stamp_delivered(&db, std::slice::from_ref(&id), "ev-2")
            .await
            .unwrap(),
        0
    );
    assert_eq!(delivered_event(&db, &id).await, Some("ev-1".to_string()));
    assert!(list_pending(&db, "watcher").await.unwrap().is_empty());
}

#[tokio::test]
async fn pending_at_boundary_keeps_passive_filters_boundary() {
    let db = migrated_db().await;
    seed(&db).await;
    push(
        &db,
        "watcher",
        "r1",
        Wake::Wake,
        Boundary::Event,
        "review:a",
    )
    .await
    .unwrap();
    push(
        &db,
        "watcher",
        "r2",
        Wake::Passive,
        Boundary::Event,
        "catchup:b",
    )
    .await
    .unwrap();
    push(&db, "watcher", "r3", Wake::Wake, Boundary::Turn, "review:c")
        .await
        .unwrap();

    let at_event = pending_at_boundary(&db, "watcher", Boundary::Event)
        .await
        .unwrap();
    let mut keys: Vec<&str> = at_event.iter().map(|p| p.key.as_str()).collect();
    keys.sort_unstable();
    assert_eq!(keys, vec!["catchup:b", "review:a"]);
}

#[tokio::test]
async fn push_with_fingerprint_persists_and_latest_reads_it_back() {
    let db = migrated_db().await;
    seed(&db).await;

    assert!(latest_push_fingerprint(&db, "watcher", "review:k")
        .await
        .unwrap()
        .is_none());

    push_with_fingerprint(
        &db,
        "watcher",
        "ref-1",
        Wake::Wake,
        Boundary::Event,
        "review:k",
        Some("fp-A"),
    )
    .await
    .unwrap();
    assert_eq!(
        latest_push_fingerprint(&db, "watcher", "review:k")
            .await
            .unwrap(),
        Some(Some("fp-A".to_string()))
    );

    push_with_fingerprint(
        &db,
        "watcher",
        "ref-2",
        Wake::Wake,
        Boundary::Event,
        "review:k",
        Some("fp-B"),
    )
    .await
    .unwrap();
    assert_eq!(
        latest_push_fingerprint(&db, "watcher", "review:k")
            .await
            .unwrap(),
        Some(Some("fp-B".to_string()))
    );
    assert_eq!(list_pending(&db, "watcher").await.unwrap().len(), 1);

    push(
        &db,
        "watcher",
        "r",
        Wake::Passive,
        Boundary::Event,
        "resolved:k2",
    )
    .await
    .unwrap();
    assert_eq!(
        latest_push_fingerprint(&db, "watcher", "resolved:k2")
            .await
            .unwrap(),
        Some(None)
    );
}

#[tokio::test]
async fn latest_fingerprint_uses_insertion_order_for_same_second_delivered_states() {
    let db = migrated_db().await;
    seed(&db).await;
    db.execute_script(
            "
            INSERT INTO attention_pushes
              (id, recipient, content_ref, wake, boundary, key, created_at, delivered_event_id, fingerprint)
            VALUES
              ('z-old-random-order', 'watcher', 'ref', 'wake', 'event', 'turn-checks:k', 42, 'event-a', 'red-a'),
              ('m-middle-random-order', 'watcher', 'ref', 'passive', 'event', 'turn-checks:k', 42, 'event-green', 'green'),
              ('a-new-random-order', 'watcher', 'ref', 'wake', 'event', 'turn-checks:k', 42, 'event-b', 'red-b');
            ",
        )
        .await
        .unwrap();

    assert_eq!(
        latest_push_fingerprint(&db, "watcher", "turn-checks:k")
            .await
            .unwrap(),
        Some(Some("red-b".to_string()))
    );
}

#[tokio::test]
async fn lazy_resolve_review_lives_with_open_pr_skips_when_merged() {
    let db = migrated_db().await;
    seed(&db).await;
    let p = sample_push("review:cairn://p/proj/2", "cairn://p/proj/2/1/builder");

    assert!(!lazy_resolve_live(&db, &p).await.unwrap());

    db.execute_script(
            "INSERT INTO merge_requests
               (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
             VALUES('mr','child-job','p','issue-1','t','b','main','open',1,1);",
        )
        .await
        .unwrap();
    assert!(lazy_resolve_live(&db, &p).await.unwrap());

    db.execute_script("UPDATE merge_requests SET status='merged' WHERE id='mr';")
        .await
        .unwrap();
    assert!(!lazy_resolve_live(&db, &p).await.unwrap());
}

#[tokio::test]
async fn lazy_resolve_question_lives_until_answered() {
    let db = migrated_db().await;
    seed(&db).await;
    let p = sample_push(
        "question:cairn://p/proj/2/1/planner/questions/q-1",
        ISSUE_URI,
    );

    assert!(!lazy_resolve_live(&db, &p).await.unwrap());

    db.execute_script(
        "INSERT INTO prompts(id, run_id, questions, response, created_at)
             VALUES('q','run-1','[]',NULL,1);",
    )
    .await
    .unwrap();
    assert!(lazy_resolve_live(&db, &p).await.unwrap());

    db.execute_script("UPDATE prompts SET response='answered' WHERE id='q';")
        .await
        .unwrap();
    assert!(!lazy_resolve_live(&db, &p).await.unwrap());

    db.execute_script(
            "UPDATE prompts SET response=NULL, withdrawn_at=2, withdrawn_cause='operator_stop' WHERE id='q';",
        )
        .await
        .unwrap();
    assert!(!lazy_resolve_live(&db, &p).await.unwrap());
}

#[tokio::test]
async fn lazy_resolve_permission_lives_until_decided() {
    let db = migrated_db().await;
    seed(&db).await;
    let p = sample_push(
        "permission:cairn://p/proj/2/1/builder/permissions/perm-1",
        ISSUE_URI,
    );

    assert!(!lazy_resolve_live(&db, &p).await.unwrap());

    db.execute_script(
            "INSERT INTO permission_requests(id, run_id, tool_use_id, tool_name, tool_input, status, created_at)
             VALUES('perm','run-1','tu','bash','{}','pending',1);",
        )
        .await
        .unwrap();
    assert!(lazy_resolve_live(&db, &p).await.unwrap());

    db.execute_script("UPDATE permission_requests SET status='allowed' WHERE id='perm';")
        .await
        .unwrap();
    assert!(!lazy_resolve_live(&db, &p).await.unwrap());
}

#[tokio::test]
async fn lazy_resolve_question_dead_when_issue_terminal() {
    let db = migrated_db().await;
    seed(&db).await;
    let p = sample_push(
        "question:cairn://p/proj/2/1/planner/questions/q-1",
        ISSUE_URI,
    );
    db.execute_script(
        "INSERT INTO prompts(id, run_id, questions, response, created_at)
             VALUES('q','run-1','[]',NULL,1);",
    )
    .await
    .unwrap();
    assert!(lazy_resolve_live(&db, &p).await.unwrap());

    db.execute_script("UPDATE issues SET status='merged' WHERE id='issue-1';")
        .await
        .unwrap();
    assert!(!lazy_resolve_live(&db, &p).await.unwrap());
}

#[tokio::test]
async fn lazy_resolve_review_lives_with_unconfirmed_plan_artifact_no_pr() {
    let db = migrated_db().await;
    seed(&db).await;
    let p = sample_push("review:cairn://p/proj/2", "cairn://p/proj/2/1/planner/plan");
    assert!(!lazy_resolve_live(&db, &p).await.unwrap());

    db.execute_script(
            "INSERT INTO artifacts
               (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed, created_at, updated_at)
             VALUES('a-plan','child-job','plan',1,'{}',1,'plan',0,1,1);",
        )
        .await
        .unwrap();
    assert!(lazy_resolve_live(&db, &p).await.unwrap());

    db.execute_script("UPDATE artifacts SET confirmed=1 WHERE id='a-plan';")
        .await
        .unwrap();
    assert!(!lazy_resolve_live(&db, &p).await.unwrap());
}

#[tokio::test]
async fn lazy_resolve_review_uses_confirmation_of_any_output_head() {
    let db = migrated_db().await;
    seed(&db).await;
    db.execute_script(
            "INSERT INTO jobs(id,project_id,issue_id,execution_id,parent_job_id,status,created_at,updated_at)
               VALUES('legacy-task','p','issue-1','exec-1','child-job','complete',1,1);
             INSERT INTO artifacts(id,job_id,artifact_type,output_name,data,version,confirmed,created_at,updated_at)
               VALUES('legacy-return','legacy-task','return','return','{}',1,0,1,1);",
        )
        .await
        .unwrap();
    assert_eq!(review_verdict(&db).await, Verdict::Suspended);
    for kind in ["report", "custom-review-output"] {
        let p = sample_push(
            "review:cairn://p/proj/2",
            &format!("cairn://p/proj/2/1/planner/{kind}"),
        );
        db.execute_script(format!(
                "INSERT INTO artifacts
                   (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed, created_at, updated_at)
                 VALUES('{kind}-1','child-job','{kind}',1,'{{}}',1,'{kind}',0,1,1);"
            ))
            .await
            .unwrap();
        assert_eq!(review_verdict(&db).await, Verdict::Live);
        assert!(lazy_resolve_live(&db, &p).await.unwrap());

        db.execute_script(format!(
                "INSERT INTO artifacts
                   (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed, created_at, updated_at)
                 VALUES('{kind}-2','child-job','{kind}',1,'{{}}',2,'{kind}',1,2,2);"
            ))
            .await
            .unwrap();
        assert_eq!(
            review_verdict(&db).await,
            Verdict::Terminal(RetirementReason::ReviewResolved)
        );
        assert!(!lazy_resolve_live(&db, &p).await.unwrap());
    }
}

#[tokio::test]
async fn lazy_resolve_review_lives_with_confirmed_create_pr_no_mr() {
    let db = migrated_db().await;
    seed(&db).await;
    let p = sample_push("review:cairn://p/proj/2", "cairn://p/proj/2/1/builder");
    assert!(!lazy_resolve_live(&db, &p).await.unwrap());

    db.execute_script(
            "INSERT INTO artifacts
               (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed, created_at, updated_at)
             VALUES('a-pr','child-job','create-pr',1,'{}',1,'create-pr',1,1,1);",
        )
        .await
        .unwrap();
    assert!(lazy_resolve_live(&db, &p).await.unwrap());
}

#[tokio::test]
async fn lazy_resolve_review_dead_when_mr_merged_despite_confirmed_create_pr() {
    let db = migrated_db().await;
    seed(&db).await;
    let p = sample_push("review:cairn://p/proj/2", "cairn://p/proj/2/1/builder");
    db.execute_script(
            "INSERT INTO artifacts
               (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed, created_at, updated_at)
             VALUES('a-pr','child-job','create-pr',1,'{}',1,'create-pr',1,1,1);",
        )
        .await
        .unwrap();
    assert!(lazy_resolve_live(&db, &p).await.unwrap());

    db.execute_script(
            "INSERT INTO merge_requests
               (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
             VALUES('mr','child-job','p','issue-1','t','b','main','merged',1,1);",
        )
        .await
        .unwrap();
    assert!(!lazy_resolve_live(&db, &p).await.unwrap());
}

#[tokio::test]
async fn lazy_resolve_informational_prefixes_are_always_live() {
    let db = migrated_db().await;
    seed(&db).await;
    for key in [
        "catchup:cairn://p/proj/2/1/child",
        "direct:cairn://p/proj/2",
        "weird",
    ] {
        let p = sample_push(key, ISSUE_URI);
        assert!(
            lazy_resolve_live(&db, &p).await.unwrap(),
            "{key} should be informational/live"
        );
    }
}

#[tokio::test]
async fn a_resolution_notice_follows_the_issue_it_announces() {
    let db = migrated_db().await;
    seed(&db).await;
    let push = sample_push(&format!("resolved:{ISSUE_URI}"), ISSUE_URI);

    assert!(
        !lazy_resolve_live(&db, &push).await.unwrap(),
        "an active issue has no resolution to announce"
    );

    db.execute(
        "UPDATE issues SET status = 'merged' WHERE id = 'issue-1'",
        (),
    )
    .await
    .unwrap();
    assert!(
        lazy_resolve_live(&db, &push).await.unwrap(),
        "the notice delivers while the resolution it names holds"
    );

    db.execute(
        "UPDATE issues SET status = 'active' WHERE id = 'issue-1'",
        (),
    )
    .await
    .unwrap();
    assert!(!lazy_resolve_live(&db, &push).await.unwrap());
    assert_eq!(
        resolve_verdicts(&db, std::slice::from_ref(&push))
            .await
            .unwrap(),
        vec![Verdict::Suspended]
    );
}

async fn open_mr(db: &LocalDb) {
    db.execute_script(
            "INSERT INTO merge_requests
               (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
             VALUES('mr-open','child-job','p','issue-1','t','b','main','open',1,1);",
        )
        .await
        .unwrap();
}

const REVIEW_KEY: &str = "review:cairn://p/proj/2";

async fn retirement_reason_of(db: &LocalDb, id: &str) -> Option<String> {
    let id = id.to_string();
    db.read(move |conn| {
        let id = id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT retirement_reason FROM attention_pushes WHERE id=?1",
                    (id,),
                )
                .await?;
            Ok(match rows.next().await? {
                Some(row) => row.opt_text(0)?,
                None => None,
            })
        })
    })
    .await
    .unwrap()
}

async fn count_where(db: &LocalDb, predicate: &str) -> i64 {
    let sql = format!("SELECT COUNT(*) FROM attention_pushes WHERE {predicate}");
    db.read(move |conn| {
        let sql = sql.clone();
        Box::pin(async move {
            let mut rows = conn.query(&sql, ()).await?;
            rows.next().await?.expect("count row").i64(0)
        })
    })
    .await
    .unwrap()
}

async fn only_pending_id(db: &LocalDb) -> String {
    list_pending(db, "watcher").await.unwrap()[0].id.clone()
}

#[tokio::test]
async fn a_resolved_review_retires_once_and_survives_as_audit_history() {
    let db = migrated_db().await;
    seed(&db).await;
    open_mr(&db).await;
    push(
        &db,
        "watcher",
        ISSUE_URI,
        Wake::Wake,
        Boundary::Event,
        REVIEW_KEY,
    )
    .await
    .unwrap();
    let id = only_pending_id(&db).await;

    assert_eq!(list_pending_live(&db, "watcher").await.unwrap().len(), 1);
    assert_eq!(retirement_reason_of(&db, &id).await, None);

    db.execute_script("UPDATE merge_requests SET status='merged' WHERE id='mr-open';")
        .await
        .unwrap();

    assert!(list_pending_live(&db, "watcher").await.unwrap().is_empty());
    assert_eq!(
        retirement_reason_of(&db, &id).await.as_deref(),
        Some("review_resolved"),
        "a merged merge request proves the review this push named has been had"
    );

    assert_eq!(count_where(&db, "1=1").await, 1, "retiring must not delete");
    assert_eq!(count_where(&db, "delivered_event_id IS NOT NULL").await, 0);
    assert!(list_pending(&db, "watcher").await.unwrap().is_empty());
    assert!(pending_at_boundary(&db, "watcher", Boundary::Event)
        .await
        .unwrap()
        .is_empty());
    assert!(!has_pending_waking_live(&db, "watcher").await.unwrap());

    let verdicts = resolve_verdicts(&db, &[]).await.unwrap();
    assert!(verdicts.is_empty());
    assert_eq!(
        retire_terminal(&db, &[], &[]).await.unwrap(),
        0,
        "a settled recipient must perform no retirement writes"
    );
}

#[tokio::test]
async fn answered_questions_and_decided_permissions_retire_with_their_own_reasons() {
    let db = migrated_db().await;
    seed(&db).await;
    db.execute_script(
        "INSERT INTO prompts(id, run_id, questions, response, created_at)
               VALUES('q','run-1','[]','answered',1);
             INSERT INTO permission_requests
               (id, run_id, tool_use_id, tool_name, tool_input, status, created_at)
               VALUES('perm','run-1','tu','bash','{}','allowed',1);",
    )
    .await
    .unwrap();
    push(
        &db,
        "watcher",
        ISSUE_URI,
        Wake::Wake,
        Boundary::Event,
        "question:cairn://p/proj/2/1/planner/questions/q-1",
    )
    .await
    .unwrap();
    push(
        &db,
        "watcher",
        ISSUE_URI,
        Wake::Wake,
        Boundary::Event,
        "permission:cairn://p/proj/2/1/builder/permissions/perm-1",
    )
    .await
    .unwrap();

    assert!(list_pending_live(&db, "watcher").await.unwrap().is_empty());
    assert_eq!(
        count_where(&db, "retirement_reason='question_resolved'").await,
        1
    );
    assert_eq!(
        count_where(&db, "retirement_reason='permission_resolved'").await,
        1
    );
}

#[tokio::test]
async fn a_suppressed_or_unevidenced_referent_is_never_retired() {
    let db = migrated_db().await;
    seed(&db).await;
    db.execute_script(
            "INSERT INTO prompts(id, run_id, questions, response, created_at)
               VALUES('q','run-1','[]',NULL,1);
             UPDATE issues SET status='closed' WHERE id='issue-1';
             INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
               VALUES('issue-open','p',3,'Open','active','active','none',1,1);",
        )
        .await
        .unwrap();
    push(
        &db,
        "watcher",
        ISSUE_URI,
        Wake::Wake,
        Boundary::Event,
        "question:cairn://p/proj/2/1/planner/questions/q-1",
    )
    .await
    .unwrap();
    push(
        &db,
        "watcher",
        "cairn://p/proj/3",
        Wake::Wake,
        Boundary::Event,
        "review:cairn://p/proj/3",
    )
    .await
    .unwrap();

    assert!(list_pending_live(&db, "watcher").await.unwrap().is_empty());
    assert_eq!(
        count_where(&db, "retired_at IS NOT NULL").await,
        0,
        "not deliverable is not the same as terminal"
    );
    assert_eq!(
        list_pending(&db, "watcher").await.unwrap().len(),
        2,
        "both must remain pending, so reopening the issue restores them"
    );
}

#[tokio::test]
async fn informational_and_unresolvable_pushes_are_never_retired() {
    let db = migrated_db().await;
    seed(&db).await;
    for (key, content_ref) in [
        ("catchup:cairn://p/proj/2/1/planner", ISSUE_URI),
        ("direct:cairn://p/proj/2", ISSUE_URI),
        ("review:not-a-uri", "not-a-uri"),
        ("review:cairn://p/proj/9999", "cairn://p/proj/9999"),
    ] {
        push(
            &db,
            "watcher",
            content_ref,
            Wake::Wake,
            Boundary::Event,
            key,
        )
        .await
        .unwrap();
    }

    assert_eq!(
        list_pending_live(&db, "watcher").await.unwrap().len(),
        4,
        "informational, unparseable, and missing-issue pushes stay deliverable"
    );
    assert_eq!(count_where(&db, "retired_at IS NOT NULL").await, 0);
}

#[tokio::test]
async fn a_retired_row_cannot_be_stamped_delivered() {
    let db = migrated_db().await;
    seed(&db).await;
    open_mr(&db).await;
    push(
        &db,
        "watcher",
        ISSUE_URI,
        Wake::Wake,
        Boundary::Event,
        REVIEW_KEY,
    )
    .await
    .unwrap();
    let id = only_pending_id(&db).await;
    db.execute_script("UPDATE merge_requests SET status='merged' WHERE id='mr-open';")
        .await
        .unwrap();
    assert!(list_pending_live(&db, "watcher").await.unwrap().is_empty());

    let stamped = stamp_delivered(&db, std::slice::from_ref(&id), "event-late")
        .await
        .unwrap();
    assert_eq!(stamped, 0, "a retired row is not deliverable");
    assert_eq!(count_where(&db, "delivered_event_id IS NOT NULL").await, 0);
    assert_eq!(
        retirement_reason_of(&db, &id).await.as_deref(),
        Some("review_resolved"),
        "a refused stamp must leave the retirement intact"
    );
}

#[tokio::test]
async fn a_changed_source_state_inserts_a_fresh_row_beside_retired_history() {
    let db = migrated_db().await;
    seed(&db).await;
    open_mr(&db).await;
    push_with_fingerprint(
        &db,
        "watcher",
        ISSUE_URI,
        Wake::Wake,
        Boundary::Event,
        REVIEW_KEY,
        Some("fp-A"),
    )
    .await
    .unwrap();
    let retired = only_pending_id(&db).await;
    db.execute_script("UPDATE merge_requests SET status='merged' WHERE id='mr-open';")
        .await
        .unwrap();
    assert!(list_pending_live(&db, "watcher").await.unwrap().is_empty());
    assert!(retirement_reason_of(&db, &retired).await.is_some());

    assert_eq!(
        latest_push_fingerprint(&db, "watcher", REVIEW_KEY)
            .await
            .unwrap(),
        Some(Some("fp-A".to_string())),
        "retirement must not erase the deduplication history"
    );

    db.execute_script("UPDATE merge_requests SET status='open' WHERE id='mr-open';")
        .await
        .unwrap();
    push_with_fingerprint(
        &db,
        "watcher",
        ISSUE_URI,
        Wake::Wake,
        Boundary::Event,
        REVIEW_KEY,
        Some("fp-B"),
    )
    .await
    .unwrap();

    assert_eq!(
        count_where(&db, "1=1").await,
        2,
        "a fresh row, not a revival"
    );
    assert_eq!(
        retirement_reason_of(&db, &retired).await.as_deref(),
        Some("review_resolved"),
        "the retired row must stay retired"
    );
    let pending = list_pending_live(&db, "watcher").await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_ne!(pending[0].id, retired);
}

#[tokio::test]
async fn a_rerun_awaiting_its_pr_row_is_suspended_not_retired() {
    let db = migrated_db().await;
    seed(&db).await;
    db.execute_script(
            "INSERT INTO merge_requests
               (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
             VALUES('mr-old','child-job','p','issue-1','t','b1','main','merged',10,10);
             INSERT INTO jobs(id, project_id, issue_id, execution_id, node_name, uri_segment, status, current_session_id, created_at, updated_at)
               VALUES('child-job-2','p','issue-1','exec-1','builder','builder','running','sess3',100,100);",
        )
        .await
        .unwrap();

    db.execute_script(
            "INSERT INTO artifacts
               (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed, created_at, updated_at)
             VALUES('a-pr-2','child-job-2','create-pr',1,'{}',1,'create-pr',1,100,100);",
        )
        .await
        .unwrap();
    push(
        &db,
        "watcher",
        ISSUE_URI,
        Wake::Wake,
        Boundary::Event,
        REVIEW_KEY,
    )
    .await
    .unwrap();
    let id = only_pending_id(&db).await;

    assert!(
        list_pending_live(&db, "watcher").await.unwrap().is_empty(),
        "the pre-open window still reads not-live, exactly as before"
    );
    assert_eq!(
        retirement_reason_of(&db, &id).await,
        None,
        "the old generation's merged merge request is not evidence about \
             this push; retiring here would drop the rerun's review for good"
    );
    assert_eq!(list_pending(&db, "watcher").await.unwrap().len(), 1);

    db.execute_script(
            "INSERT INTO merge_requests
               (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
             VALUES('mr-new','child-job-2','p','issue-1','t','b2','main','open',200,200);",
        )
        .await
        .unwrap();

    let live = list_pending_live(&db, "watcher").await.unwrap();
    assert_eq!(live.len(), 1, "the review becomes deliverable");
    assert_eq!(
        live[0].id, id,
        "the SAME row goes live -- it was never retired and nothing was \
             recreated in its place"
    );

    db.execute_script("UPDATE merge_requests SET status='merged' WHERE id='mr-new';")
        .await
        .unwrap();
    assert!(list_pending_live(&db, "watcher").await.unwrap().is_empty());
    assert_eq!(
        retirement_reason_of(&db, &id).await.as_deref(),
        Some("review_resolved"),
        "the generation guard defers retirement, it does not prevent it"
    );
}

async fn review_verdict(db: &LocalDb) -> Verdict {
    resolve_verdict_refs(db, &[(REVIEW_KEY, ISSUE_URI)])
        .await
        .unwrap()[0]
}

#[tokio::test]
async fn a_create_pr_revised_after_its_own_pr_opened_does_not_hold_the_review() {
    let db = migrated_db().await;
    seed(&db).await;
    db.execute_script(
            "INSERT INTO artifacts
               (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed, created_at, updated_at)
             VALUES('a-pr-1','child-job','create-pr',1,'{}',1,'create-pr',1,40,40),
                   ('a-pr-2','child-job','create-pr',1,'{}',2,'create-pr',1,100,100);
             INSERT INTO merge_requests
               (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
             VALUES('mr','child-job','p','issue-1','t','b','main','merged',50,50);",
        )
        .await
        .unwrap();
    assert_eq!(
        review_verdict(&db).await,
        Verdict::Terminal(RetirementReason::ReviewResolved),
        "a revision from the job that opened the merged PR is not a new generation"
    );
}

#[tokio::test]
async fn a_create_pr_from_a_job_without_a_pr_is_still_a_rerun() {
    let db = migrated_db().await;
    seed(&db).await;
    db.execute_script(
            "INSERT INTO jobs(id, project_id, issue_id, execution_id, node_name, uri_segment, status, current_session_id, created_at, updated_at)
               VALUES('child-job-2','p','issue-1','exec-1','builder','builder','running','sess3',100,100);
             INSERT INTO merge_requests
               (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
             VALUES('mr','child-job','p','issue-1','t','b','main','merged',50,50);
             INSERT INTO artifacts
               (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed, created_at, updated_at)
             VALUES('a-pr-1','child-job','create-pr',1,'{}',1,'create-pr',1,40,40),
                   ('a-pr-2','child-job-2','create-pr',1,'{}',1,'create-pr',1,100,100);",
        )
        .await
        .unwrap();
    assert_eq!(review_verdict(&db).await, Verdict::Suspended);
}

#[tokio::test]
async fn a_resolved_issue_ends_its_review_whatever_its_rows_say() {
    let db = migrated_db().await;
    seed(&db).await;
    db.execute_script(
            "INSERT INTO artifacts
               (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed, created_at, updated_at)
             VALUES('a-plan','child-job','plan',1,'{}',1,'plan',0,1,1);
             UPDATE issues SET status='merged' WHERE id='issue-1';",
        )
        .await
        .unwrap();
    assert_eq!(
        review_verdict(&db).await,
        Verdict::Terminal(RetirementReason::ReviewResolved)
    );

    db.execute_script(
        "DELETE FROM artifacts; UPDATE issues SET status='closed' WHERE id='issue-1';",
    )
    .await
    .unwrap();
    open_mr(&db).await;
    assert_eq!(
        review_verdict(&db).await,
        Verdict::Terminal(RetirementReason::ReviewResolved)
    );

    db.execute_script("UPDATE issues SET status='failed' WHERE id='issue-1';")
        .await
        .unwrap();
    assert_eq!(
        review_verdict(&db).await,
        Verdict::Live,
        "a failed issue can be rerun, so its open PR is still a review"
    );
}

#[tokio::test]
async fn resolving_an_issue_retires_its_delivered_review() {
    let db = migrated_db().await;
    seed(&db).await;
    let (id, _) = push(
        &db,
        "watcher",
        ISSUE_URI,
        Wake::Wake,
        Boundary::Event,
        REVIEW_KEY,
    )
    .await
    .unwrap();
    assert_eq!(
        stamp_delivered(&db, std::slice::from_ref(&id), "ev-1")
            .await
            .unwrap(),
        1
    );

    let retired = db
        .write(|conn| {
            Box::pin(
                async move { retire_reviews_of_resolved_issue_conn(conn, ISSUE_URI, 500).await },
            )
        })
        .await
        .unwrap();
    assert_eq!(retired, 1);
    assert_eq!(
        retirement_reason_of(&db, &id).await.as_deref(),
        Some("review_resolved")
    );
    assert_eq!(
        delivered_event(&db, &id).await,
        Some("ev-1".to_string()),
        "retiring keeps the delivery record"
    );
}

#[tokio::test]
async fn pending_deliverable_live_includes_passive_excludes_turn_and_resolved() {
    let db = migrated_db().await;
    seed(&db).await;
    open_mr(&db).await;
    push(
        &db,
        "watcher",
        "cairn://p/proj/2",
        Wake::Wake,
        Boundary::Event,
        "review:cairn://p/proj/2",
    )
    .await
    .unwrap();
    push(
        &db,
        "watcher",
        "cairn://p/proj/2/1/child",
        Wake::Passive,
        Boundary::Event,
        "catchup:cairn://p/proj/2/1/child",
    )
    .await
    .unwrap();
    push(
        &db,
        "watcher",
        "cairn://p/proj/2",
        Wake::Wake,
        Boundary::Turn,
        "review:turn",
    )
    .await
    .unwrap();
    push(
        &db,
        "watcher",
        "cairn://p/proj/2",
        Wake::Wake,
        Boundary::Event,
        "question:cairn://p/proj/2",
    )
    .await
    .unwrap();

    let drained = pending_deliverable_live(&db, "watcher", Boundary::Event)
        .await
        .unwrap();
    let mut keys: Vec<&str> = drained.iter().map(|p| p.key.as_str()).collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        vec![
            "catchup:cairn://p/proj/2/1/child",
            "review:cairn://p/proj/2"
        ]
    );
    for p in &drained {
        assert!(!render_push(p).is_empty());
    }
}

#[tokio::test]
async fn list_pending_live_includes_passive_excludes_resolved() {
    let db = migrated_db().await;
    seed(&db).await;
    push(
        &db,
        "watcher",
        "cairn://p/proj/2/1/child",
        Wake::Passive,
        Boundary::Event,
        "catchup:cairn://p/proj/2/1/child",
    )
    .await
    .unwrap();
    push(
        &db,
        "watcher",
        "cairn://p/proj/2",
        Wake::Wake,
        Boundary::Event,
        "review:cairn://p/proj/2",
    )
    .await
    .unwrap();

    let live = list_pending_live(&db, "watcher").await.unwrap();
    assert_eq!(live.len(), 1);
    assert_eq!(live[0].wake, Wake::Passive);
    assert_eq!(live[0].key, "catchup:cairn://p/proj/2/1/child");
}

#[tokio::test]
async fn has_pending_waking_live_true_for_wake_false_for_passive() {
    let db = migrated_db().await;
    seed(&db).await;
    push(
        &db,
        "watcher",
        "cairn://p/proj/2/1/child",
        Wake::Passive,
        Boundary::Event,
        "catchup:cairn://p/proj/2/1/child",
    )
    .await
    .unwrap();
    assert!(!has_pending_waking_live(&db, "watcher").await.unwrap());

    open_mr(&db).await;
    push(
        &db,
        "watcher",
        "cairn://p/proj/2",
        Wake::Wake,
        Boundary::Turn,
        "review:cairn://p/proj/2",
    )
    .await
    .unwrap();
    assert!(has_pending_waking_live(&db, "watcher").await.unwrap());
}

#[tokio::test]
async fn passive_direct_delivers_at_event_boundary_without_waking_idle() {
    let db = migrated_db().await;
    seed(&db).await;
    let (id, _) = push(
        &db,
        "watcher",
        "cairn://p/proj/2",
        Wake::Passive,
        Boundary::Event,
        "direct:msg-1",
    )
    .await
    .unwrap();

    let drained = pending_deliverable_live(&db, "watcher", Boundary::Event)
        .await
        .unwrap();
    assert_eq!(drained.len(), 1);
    assert_eq!(drained[0].key, "direct:msg-1");
    assert!(!has_pending_waking_live(&db, "watcher").await.unwrap());

    let pid = id.clone();
    db.write(|conn| {
        let pid = pid.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
                     VALUES('carry-direct','run-1',1,1,'system:message','{}',1)",
                (),
            )
            .await?;
            let receipt = PushReceipt {
                id: pid,
                generation: 1,
            };
            let n = stamp_delivered_conn(conn, &[receipt], "carry-direct").await?;
            assert_eq!(n, 1);
            Ok::<(), DbError>(())
        })
    })
    .await
    .unwrap();

    assert_eq!(
        delivered_event(&db, &id).await,
        Some("carry-direct".to_string())
    );
    assert!(pending_deliverable_live(&db, "watcher", Boundary::Event)
        .await
        .unwrap()
        .is_empty());
    assert!(!has_pending_waking_live(&db, "watcher").await.unwrap());
}

#[tokio::test]
async fn stamp_commits_atomically_with_carrying_event() {
    let db = migrated_db().await;
    seed(&db).await;
    open_mr(&db).await;
    let (id, _) = push(
        &db,
        "watcher",
        "cairn://p/proj/2",
        Wake::Wake,
        Boundary::Event,
        "review:cairn://p/proj/2",
    )
    .await
    .unwrap();
    assert!(delivered_event(&db, &id).await.is_none());

    let pid = id.clone();
    db.write(|conn| {
        let pid = pid.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
                     VALUES('carry-1','run-1',1,1,'system:message','{}',1)",
                (),
            )
            .await?;
            let receipt = PushReceipt {
                id: pid,
                generation: 1,
            };
            let n = stamp_delivered_conn(conn, &[receipt], "carry-1").await?;
            assert_eq!(n, 1);
            Ok::<(), DbError>(())
        })
    })
    .await
    .unwrap();

    assert_eq!(delivered_event(&db, &id).await, Some("carry-1".to_string()));
    assert!(pending_deliverable_live(&db, "watcher", Boundary::Event)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn rolled_back_carrying_event_leaves_push_pending() {
    let db = migrated_db().await;
    seed(&db).await;
    open_mr(&db).await;
    let (id, _) = push(
        &db,
        "watcher",
        "cairn://p/proj/2",
        Wake::Wake,
        Boundary::Event,
        "review:cairn://p/proj/2",
    )
    .await
    .unwrap();

    let pid = id.clone();
    let res = db
            .write(|conn| {
                let pid = pid.clone();
                Box::pin(async move {
                    conn.execute(
                        "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
                         VALUES('carry-x','run-1',1,1,'system:message','{}',1)",
                        (),
                    )
                    .await?;
                    let receipt = PushReceipt { id: pid, generation: 1 };
                    stamp_delivered_conn(conn, &[receipt], "carry-x").await?;
                    Err::<(), DbError>(DbError::Row("forced rollback".into()))
                })
            })
            .await;
    assert!(res.is_err());

    assert!(delivered_event(&db, &id).await.is_none());
    assert_eq!(list_pending_live(&db, "watcher").await.unwrap().len(), 1);
}

#[tokio::test]
async fn second_drain_after_stamp_excludes_push() {
    let db = migrated_db().await;
    seed(&db).await;
    open_mr(&db).await;
    let (id, _) = push(
        &db,
        "watcher",
        "cairn://p/proj/2",
        Wake::Wake,
        Boundary::Event,
        "review:cairn://p/proj/2",
    )
    .await
    .unwrap();

    let first = pending_deliverable_live(&db, "watcher", Boundary::Event)
        .await
        .unwrap();
    assert_eq!(first.len(), 1);

    assert_eq!(stamp_delivered(&db, &[id], "carry-1").await.unwrap(), 1);

    assert!(pending_deliverable_live(&db, "watcher", Boundary::Event)
        .await
        .unwrap()
        .is_empty());
    assert!(list_pending_live(&db, "watcher").await.unwrap().is_empty());
    assert!(!has_pending_waking_live(&db, "watcher").await.unwrap());
}

async fn add_chat_turn(db: &LocalDb, turn_id: &str, seq: i64) {
    let turn_id = turn_id.to_string();
    db.write(move |conn| {
            let turn_id = turn_id.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
                     VALUES(?1,'sess2','run-1','child-job',?2,'completed',1,1)",
                    params![turn_id.as_str(), seq],
                )
                .await?;
                conn.execute(
                    "INSERT INTO events(id, run_id, turn_id, sequence, timestamp, event_type, data, created_at)
                     VALUES(?1,'run-1',?2,?3,1,'assistant','{}',1)",
                    params![format!("ev-{turn_id}"), turn_id.as_str(), seq],
                )
                .await?;
                Ok::<(), DbError>(())
            })
        })
        .await
        .unwrap();
}

async fn deliver_advancing(db: &LocalDb, push_ids: &[String], event_id: &str, seq: i64) {
    let push_ids = push_ids.to_vec();
    let event_id = event_id.to_string();
    db.write(move |conn| {
        let push_ids = push_ids.clone();
        let event_id = event_id.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
                     VALUES(?1,'run-1',?2,1,'system:message','{}',1)",
                params![event_id.as_str(), seq],
            )
            .await?;
            let receipts = current_receipts_conn(conn, &push_ids).await?;
            stamp_delivered_conn(conn, &receipts, &event_id).await?;
            advance_read_cursors_conn(conn, &push_ids).await?;
            Ok::<(), DbError>(())
        })
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn read_cursor_none_then_value_after_delivery() {
    let db = migrated_db().await;
    seed(&db).await;
    assert_eq!(
        read_cursor(&db, "watcher", "child-job").await.unwrap(),
        None
    );

    add_chat_turn(&db, "t1", 1).await;
    add_chat_turn(&db, "t2", 2).await;
    let (id, _) = push(
        &db,
        "watcher",
        "cairn://p/proj/2/1/child/chat?offset=0",
        Wake::Passive,
        Boundary::Event,
        "catchup:child-job",
    )
    .await
    .unwrap();
    deliver_advancing(&db, std::slice::from_ref(&id), "carry-1", 100).await;

    assert_eq!(
        read_cursor(&db, "watcher", "child-job").await.unwrap(),
        Some(2)
    );
}

#[tokio::test]
async fn advance_is_monotonic_and_ignores_non_catchup() {
    let db = migrated_db().await;
    seed(&db).await;
    add_chat_turn(&db, "t1", 1).await;
    add_chat_turn(&db, "t2", 2).await;
    add_chat_turn(&db, "t3", 3).await;

    let (cid, _) = push(
        &db,
        "watcher",
        "cairn://p/proj/2/1/child/chat?offset=0",
        Wake::Passive,
        Boundary::Event,
        "catchup:child-job",
    )
    .await
    .unwrap();
    deliver_advancing(&db, std::slice::from_ref(&cid), "carry-1", 100).await;
    assert_eq!(
        read_cursor(&db, "watcher", "child-job").await.unwrap(),
        Some(3)
    );

    db.execute_script("UPDATE attention_read_cursors SET position=10 WHERE recipient='watcher';")
        .await
        .unwrap();
    let (cid2, _) = push(
        &db,
        "watcher",
        "cairn://p/proj/2/1/child/chat?offset=3",
        Wake::Passive,
        Boundary::Event,
        "catchup:child-job",
    )
    .await
    .unwrap();
    deliver_advancing(&db, std::slice::from_ref(&cid2), "carry-2", 101).await;
    assert_eq!(
        read_cursor(&db, "watcher", "child-job").await.unwrap(),
        Some(10),
        "advance must never rewind the cursor below its current value"
    );

    open_mr(&db).await;
    let (rid, _) = push(
        &db,
        "watcher",
        "cairn://p/proj/2",
        Wake::Wake,
        Boundary::Event,
        "review:cairn://p/proj/2",
    )
    .await
    .unwrap();
    deliver_advancing(&db, std::slice::from_ref(&rid), "carry-3", 102).await;
    assert_eq!(
        read_cursor(&db, "watcher", "child-job").await.unwrap(),
        Some(10),
        "a non-catchup push must not touch the read cursor"
    );
}

#[tokio::test]
async fn job_chat_tail_counts_turns_that_have_events() {
    let db = migrated_db().await;
    seed(&db).await;
    add_chat_turn(&db, "t1", 1).await;
    add_chat_turn(&db, "t2", 2).await;
    db.execute_script(
            "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
               VALUES('crashed','sess2','run-1','child-job',3,'failed',1,1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
               VALUES('boundary','sess3',NULL,'child-job',4,'completed',1,1);
             INSERT INTO events(id, run_id, turn_id, sequence, timestamp, event_type, data, created_at)
               VALUES('ev-boundary','run-1','boundary',4,1,'system:session_boundary','{}',1);
             INSERT INTO events(id, run_id, turn_id, sequence, timestamp, event_type, data, parent_tool_use_id, created_at)
               VALUES('ev-sub','run-1','t2',5,1,'assistant','{}','call-1',1);",
        )
        .await
        .unwrap();

    let (tail, distinct_event_turns) = db
        .read(|conn| {
            Box::pin(async move {
                let tail = count_job_chat_turns(conn, "child-job", true).await?;
                let mut rows = conn
                    .query(
                        "SELECT COUNT(DISTINCT e.turn_id) FROM events e
                             JOIN runs r ON e.run_id = r.id
                             WHERE r.job_id = ?1 AND e.turn_id IS NOT NULL",
                        params!["child-job"],
                    )
                    .await?;
                let row = rows.next().await?.expect("a count row");
                Ok::<_, DbError>((tail, row.i64(0)?))
            })
        })
        .await
        .unwrap();
    assert_eq!(tail, 3);
    assert_eq!(tail, distinct_event_turns);
}

#[tokio::test]
async fn mixed_case_uri_key_round_trips_through_store_and_match() {
    let db = migrated_db().await;
    seed(&db).await;
    let (first_id, _) = push_with_fingerprint(
        &db,
        "watcher",
        "cairn://p/CaIrN/42/1/Builder/artifact",
        Wake::Wake,
        Boundary::Event,
        "review:cairn://p/CaIrN/42",
        Some("same-fact"),
    )
    .await
    .unwrap();
    assert_eq!(
        latest_push_fingerprint(&db, "watcher", "review:cairn://p/cairn/42")
            .await
            .unwrap(),
        Some(Some("same-fact".to_string()))
    );

    let (second_id, _) = push(
        &db,
        "watcher",
        "cairn://p/cairn/42/1/Builder/create-pr",
        Wake::Wake,
        Boundary::Event,
        "review:cairn://p/cairn/42",
    )
    .await
    .unwrap();
    assert_eq!(first_id, second_id, "the canonical key supersedes in place");
    let pending = list_pending(&db, "watcher").await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].key, "review:cairn://p/cairn/42");
    assert_eq!(
        pending[0].content_ref,
        "cairn://p/cairn/42/1/Builder/create-pr"
    );
}

#[tokio::test]
async fn drain_transaction_count_does_not_grow_with_the_backlog() {
    let db = migrated_db().await;
    seed(&db).await;
    for number in 100..140 {
        db.execute(
                "INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
                 VALUES('issue-' || ?1, 'p', ?1, 'Extra', 'active', 'active', 'none', 1, 1)",
                params![number as i64],
            )
            .await
            .unwrap();
    }

    push(
        &db,
        "watcher",
        "cairn://p/proj/100",
        Wake::Wake,
        Boundary::Event,
        "review:cairn://p/proj/100",
    )
    .await
    .unwrap();
    let before = db.read_transaction_count();
    assert!(pending_deliverable_live(&db, "watcher", Boundary::Event)
        .await
        .unwrap()
        .is_empty());
    let small = db.read_transaction_count() - before;

    for number in 101..140 {
        let prefix = match number % 3 {
            0 => "review",
            1 => "question",
            _ => "permission",
        };
        push(
            &db,
            "watcher",
            &format!("cairn://p/proj/{number}"),
            Wake::Wake,
            Boundary::Event,
            &format!("{prefix}:cairn://p/proj/{number}"),
        )
        .await
        .unwrap();
    }
    let before = db.read_transaction_count();
    assert!(pending_deliverable_live(&db, "watcher", Boundary::Event)
        .await
        .unwrap()
        .is_empty());
    let large = db.read_transaction_count() - before;

    assert_eq!(
        small, large,
        "a 40x larger backlog over distinct subjects must cost the same number of \
             read transactions; {small} for one push vs {large} for forty means \
             resolution is per-push again"
    );
    assert!(
        large <= 3,
        "a drain is the pending-row read plus one batched resolution, got {large}"
    );
}
