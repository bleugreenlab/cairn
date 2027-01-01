use super::*;
use cairn_db::turso::params;
use cairn_fleet::handle::TestingFleetExt as _;

const RECEIVED: i64 = 1_000_000;
// WHY: a starting runner prunes events past its retention, so the restart is a recent one.
static RESTARTED: std::sync::LazyLock<i64> =
    std::sync::LazyLock::new(|| chrono::Utc::now().timestamp_millis() - 3_600_000);

type Ended = (Option<String>, Option<String>, Option<i64>);

async fn restarted_env() -> Orchestrator {
    let orch = crate::runs::batches::testing::env().await;
    orch.db
        .local
        .execute(
            "INSERT INTO runner_events (id, runner_incarnation, kind, occurred_at_ms) VALUES ('restart', 'incarnation-2', 'runner_started', ?1)",
            (*RESTARTED,),
        )
        .await
        .unwrap();
    orch
}

async fn received(orch: &Orchestrator, id: &str) {
    ledger::testing::seed(
        &orch.db.local,
        id,
        &format!("tool-{id}"),
        "job-1",
        "run-1",
        "p",
        RECEIVED,
    )
    .await;
}

async fn received_here(orch: &Orchestrator, id: &str) {
    received(orch, id).await;
    let now = orch.fleet.runner_incarnation().unwrap().to_string();
    sql(
        orch,
        &format!("UPDATE run_batch_requests SET incarnation='{now}' WHERE request_id='{id}'"),
    )
    .await;
}

async fn ran_on(orch: &Orchestrator, id: &str, executor: &str) {
    sql(
        orch,
        &format!("UPDATE run_batch_requests SET executor_id='{executor}', machine='{executor}', attempt_id='a', started_ms=1000100 WHERE request_id='{id}'"),
    )
    .await;
}

async fn sql(orch: &Orchestrator, statement: &str) {
    orch.db.local.execute(statement, ()).await.unwrap();
}

async fn wait(orch: &Orchestrator, id: &str, state: &str, resolution: &str) {
    let ordinal = id.len();
    sql(orch, &format!("INSERT INTO turns (id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES ('turn-{id}','session-1','run-1','job-1',{ordinal}+100,'yielded','initial',1,1)")).await;
    sql(orch, &format!(
        r#"INSERT INTO agent_waits (id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,resolution_json,created_at,resolved_at,kind)
           VALUES ('wait-{id}','job-1','run-1','session-1','turn-{id}','tool-{id}','{{"kind":"run_batch","request_id":"{id}"}}','{state}','{resolution}',1000500,2000000,'run_batch')"#
    )).await;
}

async fn detached_row(orch: &Orchestrator, id: &str, state: &str) {
    sql(orch, &format!("INSERT INTO run_batch_detached (request_id,job_id,run_id,state,reason,created_ms,settled_ms) VALUES ('{id}','job-1','run-1','{state}','r',1000500,3000000)")).await;
}

async fn adopted(orch: &Orchestrator, id: &str, state: &str) {
    sql(orch, &format!("INSERT INTO run_batch_adopted_outcomes (request_id,attempt_id,job_id,executor_id,machine,outcome_json,state,received_ms,settled_ms) VALUES ('{id}','a','job-1','e','m','{{}}','{state}',1,4000000)")).await;
}

async fn approval(orch: &Orchestrator, id: &str, status: &str) {
    sql(orch, &format!("INSERT INTO permission_requests (id,run_id,tool_use_id,tool_name,tool_input,status,created_at,responded_at,turn_id) VALUES ('perm-{id}','run-1','tool-{id}','run','{{}}','{status}',1001,2500,'pred-turn')")).await;
}

async fn ended(orch: &Orchestrator, id: &str) -> Ended {
    orch.db
        .local
        .query_one(
            "SELECT \"end\", end_detail, ended_ms FROM run_batch_requests WHERE request_id=?1",
            (id.to_string(),),
            |row| Ok((row.opt_text(0)?, row.opt_text(1)?, row.opt_i64(2)?)),
        )
        .await
        .unwrap()
}

fn closed(end: &str, detail: Option<&str>, at_ms: i64) -> Ended {
    (Some(end.into()), detail.map(Into::into), Some(at_ms))
}

const OPEN: Ended = (None, None, None);

#[tokio::test(flavor = "multi_thread")]
async fn a_call_an_ended_runner_left_open_closes_from_what_it_left_behind() {
    let orch = restarted_env().await;
    let _frames = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
    for id in [
        "unplaced",
        "finished",
        "removed",
        "resumed",
        "cancelled",
        "settled",
        "lost",
        "delivered",
    ] {
        received(&orch, id).await;
    }
    ran_on(&orch, "finished", "exec-a").await;
    ran_on(&orch, "removed", "never-enrolled").await;
    wait(&orch, "resumed", "resolved", "1 of 1 item failed").await;
    wait(&orch, "cancelled", "cancelled", "cancelled").await;
    detached_row(&orch, "settled", "settled").await;
    detached_row(&orch, "lost", "lost").await;
    adopted(&orch, "delivered", "delivered").await;

    assert_eq!(close_ended(&orch).await, 8);
    for id in ["unplaced", "finished", "removed"] {
        assert_eq!(
            ended(&orch, id).await,
            closed("dropped", Some(RUNNER_ENDED), *RESTARTED),
            "{id}"
        );
    }
    for (id, expected) in [
        ("resumed", closed("resumed", None, 2_000_000)),
        (
            "cancelled",
            closed("cancelled", Some("with its call's wait"), 2_000_000),
        ),
        ("settled", closed("detached", None, 3_000_000)),
        ("lost", closed("detached", None, 3_000_000)),
        ("delivered", closed("resumed", None, 4_000_000)),
    ] {
        assert_eq!(ended(&orch, id).await, expected, "{id}");
    }
    assert_eq!(
        close_ended(&orch).await,
        0,
        "a closed row is not judged again"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_whose_batch_may_still_settle_stays_open() {
    let orch = restarted_env().await;
    for id in [
        "held", "away", "queued", "pending", "parked", "running", "adopting", "approval",
    ] {
        received(&orch, id).await;
    }
    let _frames = orch
        .fleet
        .attach_reported_machine_for_test("exec-a", &[("held", "a")]);
    ran_on(&orch, "held", "exec-a").await;
    orch.fleet
        .declare_enrolled_remote("exec-b", "exec-b", "linux", "x86_64");
    ran_on(&orch, "away", "exec-b").await;
    // WHY: a starting runner closes every other incarnation's entries, so only its own stays open.
    let queued_by = orch.fleet.runner_incarnation().unwrap().to_string();
    orch.db
        .local
        .execute(
            "INSERT INTO execution_queue(event_id,entry_id,sequence,runner_incarnation,request_id,attempt_id,project_id,state,constraints_json,scoring_json,horizon_unix_ms,created_at) VALUES('q','entry',1,?2,?1,'a','p','queued','{}','{}',0,1)",
            params!["queued", queued_by.as_str()],
        )
        .await
        .unwrap();
    wait(&orch, "pending", "pending", "none").await;
    detached_row(&orch, "parked", "parked").await;
    detached_row(&orch, "running", "running").await;
    adopted(&orch, "adopting", "publishing").await;
    approval(&orch, "approval", "pending").await;

    received_here(&orch, "unanswered").await;
    received_here(&orch, "writing").await;
    detached_row(&orch, "writing", "settled").await;
    let writer = ledger::testing::claim_writer("writing");

    assert_eq!(close_ended(&orch).await, 0);
    drop(writer);
    assert_eq!(close_ended(&orch).await, 1);
    assert_eq!(
        ended(&orch, "writing").await,
        closed("detached", None, 3_000_000)
    );
    assert_eq!(
        ended(&orch, "unanswered").await,
        OPEN,
        "this runner still owes its own call an answer"
    );

    sql(
        &orch,
        &format!("INSERT INTO execution_queue_closed_incarnations(runner_incarnation,closed_by,expired_entries,closed_at) VALUES('{queued_by}','incarnation-2',1,5000)"),
    )
    .await;
    assert_eq!(close_ended(&orch).await, 1);
    assert_eq!(
        ended(&orch, "queued").await,
        closed("dropped", Some(RUNNER_ENDED), *RESTARTED),
        "its journal proves no machine took it"
    );
    for id in [
        "held", "away", "pending", "parked", "running", "adopting", "approval",
    ] {
        assert_eq!(ended(&orch, id).await, OPEN, "{id}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_local_call_stays_open_until_the_local_executor_reports_without_it() {
    let local = cairn_config::fleet::COLOCATED_EXECUTOR_ID;
    let orch = restarted_env().await;
    for id in ["local", "local-cancelled", "local-held"] {
        received(&orch, id).await;
        ran_on(&orch, id, local).await;
    }
    wait(&orch, "local-cancelled", "cancelled", "cancelled").await;
    assert_eq!(
        close_ended(&orch).await,
        0,
        "a restart alone does not prove local work stopped"
    );

    let _frames = orch
        .fleet
        .attach_reported_machine_for_test(local, &[("local-held", "a")]);
    assert_eq!(close_ended(&orch).await, 2);
    assert_eq!(
        ended(&orch, "local").await,
        closed("dropped", Some(RUNNER_ENDED), *RESTARTED)
    );
    assert_eq!(
        ended(&orch, "local-cancelled").await,
        closed("cancelled", Some("with its call's wait"), 2_000_000)
    );
    assert_eq!(ended(&orch, "local-held").await, OPEN);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_handed_to_an_approval_closes_when_the_approval_continues_it() {
    let orch = restarted_env().await;
    received_here(&orch, "fenced").await;
    wait(&orch, "fenced", "resolved", TRANSFERRED_OUTCOME).await;
    approval(&orch, "fenced", "denied").await;
    assert_eq!(close_ended(&orch).await, 0, "nothing has continued it yet");

    sql(&orch, "INSERT INTO turns (id,session_id,run_id,job_id,sequence,state,start_reason,predecessor_id,created_at,updated_at) VALUES ('next','session-1','run-1','job-1',2,'pending','permission_response','pred-turn',2,2)").await;
    assert_eq!(
        close_ended(&orch).await,
        0,
        "its continuation has not started"
    );

    sql(
        &orch,
        "UPDATE turns SET state='running', started_at=2501 WHERE id='next'",
    )
    .await;
    assert_eq!(close_ended(&orch).await, 1);
    assert_eq!(
        ended(&orch, "fenced").await,
        closed("resumed", Some("its item's approval was denied"), 2_500_000)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_approval_answered_inside_the_call_does_not_read_as_its_end() {
    let orch = restarted_env().await;
    received(&orch, "inline").await;
    approval(&orch, "inline", "approved").await;
    assert_eq!(close_ended(&orch).await, 1);
    assert_eq!(
        ended(&orch, "inline").await,
        closed("dropped", Some(RUNNER_ENDED), *RESTARTED)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_nothing_journaled_ends_the_call_at_this_runners_start() {
    let mut orch = crate::runs::batches::testing::env().await;
    orch.boot_at = 7_000;
    // WHY: the fixture's own start lands on the journal's task, so a receipt after it finds no later start.
    let received_ms = chrono::Utc::now().timestamp_millis() + 60_000;
    assert_eq!(
        restarted_after(&orch, received_ms).await.unwrap(),
        7_000_000
    );
}

#[tokio::test]
async fn the_sweep_seeks_only_open_requests() {
    let db = cairn_db::storage::migrated_test_db("open-requests-plan").await;
    let plan = cairn_db::storage::query_plan(
        &db,
        OPEN_REQUESTS,
        vec![cairn_db::turso::Value::Text(TRANSFERRED_OUTCOME.into())],
    )
    .await;
    assert!(plan.contains("idx_run_batch_requests_open"), "{plan}");
    let scans = plan.lines().filter(|line| line.contains("SCAN")).count();
    assert_eq!(scans, 1, "only the open rows are walked: {plan}");
}
