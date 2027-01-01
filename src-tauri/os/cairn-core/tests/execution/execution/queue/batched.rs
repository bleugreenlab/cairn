use cairn_core::execution::placement::head_of_line::{batch_issues_sql, HeadOfLine};
use cairn_core::execution::queue::batched::{
    enroll_when_dormant, rebatch_when_dormant, refuse_batch_without_a_turn, seat_kept_by,
    Enrolment, LISTED_READS,
};
use cairn_core::execution::queue::testing::*;
use cairn_core::execution::queue::{
    claim_unless_batched, paced_delivery_fence, set_parked, settle, stored_rows, QueueState,
    StoredRow,
};
use cairn_core::internal::orchestrator::wakes::queue_job_refusal;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::batch_merge_members::{self as members, BatchMember, Ending, MemberStatus};
use cairn_core_base::merge_intents::{self, MergeIntent, NewMergeIntent};
use cairn_core_base::storage::{LocalDb, RowExt as _};
use std::sync::Arc;

async fn fixture(cap: i32) -> (Orchestrator, Arc<LocalDb>) {
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    orch.update_settings(cairn_core::models::UpdateSettings {
        max_concurrent_executions: Some(cap),
        ..Default::default()
    })
    .unwrap();
    let db = orch.db.local.clone();
    seed_project(&db).await;
    (orch, db)
}

async fn builder(db: &LocalDb, n: usize, turn: &str) {
    let status = if turn == "running" { "running" } else { "idle" };
    seed_turn_job(db, n, status, turn).await;
    db.execute(
        "UPDATE executions SET started_at = ?1 WHERE id = ?2",
        (n as i64, format!("e{n}")),
    )
    .await
    .unwrap();
}

async fn armed(db: &LocalDb, n: usize) -> MergeIntent {
    db.execute_script(format!(
        "INSERT INTO merge_requests(id,job_id,project_id,issue_id,title,source_branch,target_branch,head_sha,opened_at,updated_at)
           VALUES('mr{n}','j{n}','p','i-e{n}','PR','agent/e{n}','main','h1',1,1);"
    ))
    .await
    .unwrap();
    let request = NewMergeIntent {
        id: format!("intent{n}"),
        merge_request_id: format!("mr{n}"),
        head_sha: "h1".into(),
        actor_kind: "agent".into(),
        actor_identity: None,
        surface: "agent-resource-write".into(),
        notification_destination: "armer".into(),
        method: "squash".into(),
        precondition: None,
    };
    assert!(merge_intents::arm(db, &request).await.unwrap());
    merge_intents::get(db, &request.merge_request_id)
        .await
        .unwrap()
        .unwrap()
}

async fn enrolled(orch: &Orchestrator, db: &LocalDb, n: usize) -> BatchMember {
    let intent = armed(db, n).await;
    assert_eq!(
        enroll_when_dormant(orch, db, &intent).await.unwrap(),
        Enrolment::Enrolled
    );
    member(db, n).await
}

async fn member(db: &LocalDb, n: usize) -> BatchMember {
    members::get(db, &format!("intent{n}"))
        .await
        .unwrap()
        .unwrap()
}

async fn seal(db: &LocalDb, n: usize, batch_issue: &str) {
    db.execute(
        "UPDATE batch_merge_members SET status = 'sealed', batch_issue_id = ?2 WHERE id = ?1",
        (format!("intent{n}"), batch_issue.to_string()),
    )
    .await
    .unwrap();
}

async fn hold_message(db: &LocalDb, n: usize) {
    db.execute_script(format!(
        "INSERT INTO provider_limit_holds(id,job_id,run_id,turn_id,backend,boundary_source,kind,created_at,updated_at)
           VALUES('h{n}','j{n}','r-j{n}','t{n}','claude','queue','resume',1,1);"
    ))
    .await
    .unwrap();
    seed_stored_status(db).await;
    assert_eq!(stored(db, &format!("e{n}")).await, "wanting");
}

async fn row(db: &LocalDb, id: &str) -> Option<StoredRow> {
    stored_rows(db)
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.execution_id == id)
}

fn runs(state: &QueueState) -> Vec<&str> {
    let mut runs: Vec<&str> = state
        .items
        .iter()
        .filter(|item| item.runs)
        .map(|item| item.execution_id.as_str())
        .collect();
    runs.sort_unstable();
    runs
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batched_execution_frees_its_seat_refuses_launches_and_rejoins_behind_held_seats() {
    let (orch, db) = fixture(1).await;
    builder(&db, 1, "complete").await;
    builder(&db, 2, "complete").await;
    assert_eq!(runs(&settle(&orch).await.unwrap()), ["e1"]);

    let batched = enrolled(&orch, &db, 1).await;
    assert_eq!(batched.status, MemberStatus::Batched);
    assert_eq!(runs(&settle(&orch).await.unwrap()), ["e2"]);
    assert_eq!(row(&db, "e1").await, None);

    db.execute(
        "UPDATE executions SET queue_state = 'queued' WHERE id = 'e1'",
        (),
    )
    .await
    .unwrap();
    hold_message(&db, 1).await;
    for sealed in [false, true] {
        if sealed {
            seal(&db, 1, "i-batch").await;
        }
        assert_eq!(runs(&settle(&orch).await.unwrap()), ["e2"]);
        assert_eq!(row(&db, "e1").await, None, "a held message does not relist");
        let refusal = queue_job_refusal(&orch, &db, "j1").await.unwrap().unwrap();
        assert!(refusal.contains("`cancel_merge`"), "{refusal}");
        let fence = paced_delivery_fence(&orch, "e1", "j1", None, None).await;
        assert!(fence.unwrap_err().contains("`cancel_merge`"));
        assert_eq!(
            claim_unless_batched(&orch, "e1", || Ok("claimed")),
            Ok(None)
        );
        let recorded = db
            .query_opt(
                "SELECT queue_state FROM executions WHERE id = 'e1'",
                (),
                |row| row.opt_text(0),
            )
            .await
            .unwrap()
            .flatten();
        assert_eq!(recorded, None, "an unlisted execution is not queued");
    }

    assert!(
        members::end(&db, &member(&db, 1).await, &Ending::Cancelled, "cancelled")
            .await
            .unwrap()
    );
    let back = settle(&orch).await.unwrap();
    assert_eq!(runs(&back), ["e2"], "a held seat is never taken back");
    assert_eq!(back.item("e1").unwrap().in_line(), Some(1));
    assert_eq!(
        claim_unless_batched(&orch, "e1", || Ok("claimed")),
        Ok(Some("claimed"))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_residents_keep_the_seat_and_a_parked_row_stays_parked() {
    let (orch, db) = fixture(1).await;
    builder(&db, 1, "complete").await;
    settle(&orch).await.unwrap();
    enrolled(&orch, &db, 1).await;
    for (label, insert, end) in [
        (
            "terminal `dev`",
            "INSERT INTO job_terminals(id,job_id,session_id,command,status,created_at,slug)
               VALUES('t','j1','pty','bun dev','running',1,'dev')",
            "UPDATE job_terminals SET status = 'exited'",
        ),
        (
            "REPL `data`",
            "INSERT INTO job_repls(id,job_id,project_id,slug,interpreter,generation,status,created_at)
               VALUES('r','j1','p','data','python',1,'running',1)",
            "UPDATE job_repls SET status = 'exited'",
        ),
        (
            "a detached run batch",
            "INSERT INTO run_batch_detached(request_id,job_id,run_id,reason,created_ms)
               VALUES('b','j1','r-j1','answered early',1)",
            "UPDATE run_batch_detached SET state = 'settled'",
        ),
    ] {
        db.execute(insert, ()).await.unwrap();
        assert_eq!(runs(&settle(&orch).await.unwrap()), ["e1"], "{label}");
        assert_eq!(seat_kept_by(&db, "e1").await.unwrap(), [label]);
        assert!(queue_job_refusal(&orch, &db, "j1").await.unwrap().is_some());
        db.execute(end, ()).await.unwrap();
        settle(&orch).await.unwrap();
        assert_eq!(row(&db, "e1").await, None, "after {label} ends");
    }

    builder(&db, 2, "complete").await;
    settle(&orch).await.unwrap();
    set_parked(&orch, "e2", true).await.unwrap();
    enrolled(&orch, &db, 2).await;
    settle(&orch).await.unwrap();
    assert!(row(&db, "e2").await.unwrap().parked);
    assert!(queue_job_refusal(&orch, &db, "j2").await.unwrap().is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn enrolment_waits_for_live_and_owed_work_and_for_a_launch_in_progress() {
    let (orch, db) = fixture(1).await;
    builder(&db, 1, "complete").await;
    let intent = armed(&db, 1).await;
    let enrol = || enroll_when_dormant(&orch, &db, &intent);

    let lock = orch.job_launch_lock("j1");
    let (held_tx, held) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let launch = std::thread::spawn(move || {
        let _guard = lock.lock().unwrap();
        held_tx.send(()).unwrap();
        let _ = released.recv();
    });
    held.recv().unwrap();
    assert_eq!(
        enrol().await.unwrap(),
        Enrolment::Busy,
        "a launch is starting"
    );
    drop(release);
    launch.join().unwrap();

    for (case, start, end) in [
        (
            "a live turn",
            "UPDATE jobs SET status = 'running', head_turn = 'running' WHERE id = 'j1'",
            "UPDATE jobs SET status = 'idle', head_turn = 'idle' WHERE id = 'j1'",
        ),
        (
            "a held message",
            "UPDATE jobs SET hold_standing = 'queue' WHERE id = 'j1'",
            "UPDATE jobs SET hold_standing = 'none' WHERE id = 'j1'",
        ),
        (
            "a detached batch",
            "INSERT INTO run_batch_detached(request_id,job_id,run_id,reason,created_ms)
               VALUES('b','j1','r-j1','answered early',1)",
            "DELETE FROM run_batch_detached",
        ),
        (
            "an owed action",
            "INSERT INTO action_runs(id,execution_id,recipe_node_id,action_config_id,project_id,status,created_at)
               VALUES('a','e1','pr','x','p','pending',1)",
            "DELETE FROM action_runs",
        ),
    ] {
        db.execute(start, ()).await.unwrap();
        assert_eq!(enrol().await.unwrap(), Enrolment::Busy, "{case}");
        db.execute(end, ()).await.unwrap();
    }

    db.execute("UPDATE merge_requests SET head_sha = 'h2'", ())
        .await
        .unwrap();
    assert_eq!(enrol().await.unwrap(), Enrolment::Refused, "a moved head");
    db.execute("UPDATE merge_requests SET head_sha = 'h1'", ())
        .await
        .unwrap();
    db.execute(
        "UPDATE jobs SET open_check_requests = 1 WHERE id = 'j1'",
        (),
    )
    .await
    .unwrap();
    assert_eq!(
        enrol().await.unwrap(),
        Enrolment::Enrolled,
        "its own checks finish while it waits"
    );
    assert_eq!(
        runs(&settle(&orch).await.unwrap()),
        ["e1"],
        "and keep its row until they do"
    );

    assert!(members::begin_rebasing(&db, &member(&db, 1).await, "h1")
        .await
        .unwrap());
    db.execute_script(
        "UPDATE merge_requests SET head_sha = 'h2';
         UPDATE jobs SET open_check_requests = 0, status = 'running', head_turn = 'running' WHERE id = 'j1';",
    )
    .await
    .unwrap();
    assert_eq!(queue_job_refusal(&orch, &db, "j1").await.unwrap(), None);
    let rebasing = member(&db, 1).await;
    let rebatch = || rebatch_when_dormant(&orch, &db, &rebasing, "h2");
    assert_eq!(rebatch().await.unwrap(), Enrolment::Busy);
    db.execute(
        "UPDATE jobs SET status = 'idle', head_turn = 'idle' WHERE id = 'j1'",
        (),
    )
    .await
    .unwrap();
    assert_eq!(rebatch().await.unwrap(), Enrolment::Enrolled);
    assert!(refuse_batch_without_a_turn(&db, "r-j1").await.is_err());

    db.execute_script(
        "INSERT INTO merge_requests(id,job_id,project_id,title,source_branch,target_branch,head_sha,opened_at,updated_at)
           VALUES('mr9','gone','p','PR','agent/e9','main','h1',1,1);",
    )
    .await
    .unwrap();
    let homeless = NewMergeIntent {
        id: "intent9".into(),
        merge_request_id: "mr9".into(),
        ..intent.request.clone()
    };
    assert!(merge_intents::arm(&db, &homeless).await.unwrap());
    let homeless = merge_intents::get(&db, "mr9").await.unwrap().unwrap();
    assert_eq!(
        enroll_when_dormant(&orch, &db, &homeless).await.unwrap(),
        Enrolment::Enrolled
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_operators_message_releases_a_batched_builder_and_waits_for_a_sealed_one() {
    let (orch, db) = fixture(2).await;
    for n in [1, 2] {
        builder(&db, n, "complete").await;
        enrolled(&orch, &db, n).await;
        db.execute_script(format!(
            "INSERT INTO queued_messages(id,job_id,content,delivery,created_at,kind)
               VALUES('m{n}','j{n}','?','queue',2,'operator');"
        ))
        .await
        .unwrap();
    }
    seal(&db, 2, "i-batch").await;

    assert_eq!(queue_job_refusal(&orch, &db, "j1").await.unwrap(), None);
    let released = member(&db, 1).await;
    assert_eq!(released.status, MemberStatus::Cancelled);
    assert!(!released.notified, "the armer is still owed its notice");
    assert!(released
        .outcome
        .unwrap()
        .contains("The operator messaged the builder"));

    let refusal = queue_job_refusal(&orch, &db, "j2").await.unwrap().unwrap();
    assert!(
        refusal.contains("sealed") && refusal.contains("`cancel_merge`"),
        "{refusal}"
    );
    assert_eq!(member(&db, 2).await.status, MemberStatus::Sealed);
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM queued_messages WHERE id = 'm2' AND delivered_at IS NULL",
            (),
        )
        .await
        .unwrap(),
        Some(1)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_issue_is_listed_only_with_an_agent_and_leads_one_per_project() {
    let (orch, db) = fixture(1).await;
    builder(&db, 1, "running").await;
    settle(&orch).await.unwrap();
    builder(&db, 2, "complete").await;
    builder(&db, 3, "complete").await;
    builder(&db, 4, "complete").await;
    db.execute_script(
        "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
           VALUES('i-batch','p',50,'Batch merge','active',1,1);
         INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
           VALUES('one','recipe-default','i-batch','p','running',5,1);
         INSERT INTO jobs(id,execution_id,issue_id,project_id,status,branch,uri_segment,created_at,updated_at)
           VALUES('carrier','one','i-batch','p','complete','batch/p-1','branch',5,5);",
    )
    .await
    .unwrap();
    enrolled(&orch, &db, 4).await;
    seal(&db, 4, "i-batch").await;
    let state = settle(&orch).await.unwrap();
    assert!(state.item("one").is_none(), "{state:?}");
    assert_eq!(row(&db, "one").await, None);

    db.execute_script(
        "UPDATE executions SET status = 'complete', lifecycle = 'superseded' WHERE id = 'one';
         INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
           VALUES('i-later','p',51,'Batch merge','active',1,1);
         INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
           VALUES('two','recipe-default','i-batch','p','running',6,2),
                 ('three','recipe-default','i-later','p','running',7,1);",
    )
    .await
    .unwrap();
    enrolled(&orch, &db, 3).await;
    seal(&db, 3, "i-later").await;
    seed_job(&db, "two", "j-two", "idle").await;
    seed_job(&db, "three", "j-three", "idle").await;
    let state = settle(&orch).await.unwrap();
    assert_eq!(runs(&state), ["e1"], "it never displaces a held seat");
    let rows = stored_rows(&db).await.unwrap();
    assert_eq!(order(&rows), ["e1", "two", "e2", "three"]);
    let heads: Vec<_> = rows
        .iter()
        .filter_map(|row| row.head_of_line.clone())
        .collect();
    let batch = HeadOfLine::BatchRemediation {
        batch: "p/50".into(),
    };
    assert_eq!(heads, [batch], "one execution per project");

    db.execute("UPDATE issues SET merged_at = 3 WHERE id = 'i-e1'", ())
        .await
        .unwrap();
    assert_eq!(runs(&settle(&orch).await.unwrap()), ["two"]);
}

#[tokio::test]
async fn the_batch_reads_seek() {
    let db = cairn_core_base::storage::migrated_test_db("batched-queue-plans.db").await;
    let held = cairn_db::storage::query_plan(&db, members::ACTIVE_EXECUTIONS_SQL, vec![]).await;
    assert!(held.contains("idx_batch_merge_members_execution"), "{held}");
    for sql in LISTED_READS
        .into_iter()
        .chain([batch_issues_sql as fn(&str) -> String])
    {
        for count in [1, 60, cairn_db::sql::IN_LIST_CHUNK] {
            let ids: Vec<String> = (0..count).map(|n| format!("id-{n}")).collect();
            let (list, params) = cairn_db::sql::text_in_list(&ids);
            let plan = cairn_db::storage::query_plan(&db, &sql(&list), params).await;
            assert!(!plan.contains("SCAN"), "{count} ids:\n{plan}");
        }
    }
}
