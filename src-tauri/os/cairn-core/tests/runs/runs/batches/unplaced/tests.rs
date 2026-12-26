use super::*;
use cairn_core::runs::durable_suspend::testing::{durable_env, register_warm, run_batch_record};
use std::collections::HashMap;
use std::sync::Mutex;

const MINUTE: i64 = 60 * 1000;
const SINCE: i64 = 1_000_000_000_000;

fn at(minutes: i64) -> i64 {
    SINCE + minutes * MINUTE
}

fn stall(request_id: &str) -> PlacementStall {
    PlacementStall {
        request_id: request_id.into(),
        since_unix_ms: SINCE as u64,
        structural: true,
        account: "waiting to be placed since then; `local` declined it".into(),
    }
}

struct Live(Mutex<HashMap<String, PlacementStall>>);

impl Live {
    fn of(stalls: &[PlacementStall]) -> Self {
        Self(Mutex::new(
            stalls
                .iter()
                .map(|stall| (stall.request_id.clone(), stall.clone()))
                .collect(),
        ))
    }
    fn place(&self, request_id: &str) {
        self.0.lock().unwrap().remove(request_id);
    }
    fn read(&self) -> impl Fn(&str) -> Option<PlacementStall> + Send + Sync + '_ {
        |request_id| self.0.lock().unwrap().get(request_id).cloned()
    }
}

async fn content(orch: &Orchestrator, id: &str) -> Option<String> {
    orch.db
        .local
        .query_opt_text(
            "SELECT content FROM messages WHERE id = ?1",
            (id.to_string(),),
        )
        .await
        .unwrap()
}

async fn told(orch: &Orchestrator) -> Vec<(String, String)> {
    orch.db
            .local
            .query_all(
                "SELECT m.id, r.recipient_job_id FROM messages m JOIN message_recipients r ON r.message_id = m.id WHERE m.id LIKE 'unplaced-%' ORDER BY m.id",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap()
}

async fn task_with_a_batch() -> (Orchestrator, cairn_core::runs::durable_suspend::Record) {
    let (orch, base, _) = durable_env().await;
    crate::unit_defaults(&orch);
    for sql in [
            "INSERT INTO jobs (id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES ('parent-1','e','i','p','Planner','running',1,1,'planner')",
            "INSERT INTO sessions (id,job_id,status,backend_id,created_at,updated_at) VALUES ('session-p','parent-1','open','handle-p',1,1)",
            "INSERT INTO runs (id,issue_id,project_id,job_id,status,session_id,created_at,updated_at) VALUES ('run-p','i','p','parent-1','live','session-p',1,1)",
            "UPDATE jobs SET parent_job_id='parent-1' WHERE id='job-1'",
            "INSERT INTO run_batch_requests (request_id,job_id,run_id,project_id,received_ms,number) VALUES ('req-1','job-1','run-1','p',1,3)",
        ] {
            orch.db.local.execute(sql, ()).await.unwrap();
        }
    (orch, base)
}

#[tokio::test(flavor = "multi_thread")]
async fn the_child_then_the_parent_hear_once_each() {
    let (orch, base) = task_with_a_batch().await;
    let parked = run_batch_record(&base, false);
    cairn_core::runs::durable_suspend::insert(&orch.db.local, &parked)
        .await
        .unwrap();
    register_warm(&orch);
    let stalls = [stall("req-1"), stall("a-check-lane")];
    let live = Live::of(&stalls);
    let read = live.read();

    assert_eq!(
        escalate(&orch, &stalls, at(19), &read).await,
        Escalated::default()
    );
    assert!(told(&orch).await.is_empty());

    assert_eq!(
        escalate(&orch, &stalls, at(21), &read).await,
        Escalated {
            children: 1,
            parents: 0
        }
    );
    assert_eq!(
        escalate(&orch, &stalls, at(22), &read).await,
        Escalated::default()
    );
    let body = content(&orch, "unplaced-child-req-1").await.unwrap();
    assert!(body.contains("cairn:~/batches/3"), "{body}");
    assert!(body.contains("can never fit"), "{body}");
    assert!(body.contains("`local` declined it"), "{body}");
    let mut released = false;
    for _ in 0..200 {
        let state = orch
            .db
            .local
            .query_opt_text(
                "SELECT state FROM agent_waits WHERE id = ?1",
                (parked.id.clone(),),
            )
            .await
            .unwrap();
        if state.as_deref() != Some("pending") {
            released = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert!(
        released,
        "the steer sets aside the child's park on its batch"
    );

    assert_eq!(
        escalate(&orch, &stalls, at(41), &read).await,
        Escalated {
            children: 0,
            parents: 1
        }
    );
    assert_eq!(
        escalate(&orch, &stalls, at(45), &read).await,
        Escalated::default()
    );
    assert_eq!(
        told(&orch).await,
        vec![
            ("unplaced-child-req-1".to_string(), "job-1".to_string()),
            ("unplaced-parent-req-1".to_string(), "parent-1".to_string()),
        ]
    );
    let body = content(&orch, "unplaced-parent-req-1").await.unwrap();
    assert!(
        !body.contains("cairn:~/"),
        "the parent gets an absolute handle: {body}"
    );
    assert!(body.contains("/batches/3"), "{body}");
    assert!(body.contains("was told at"), "{body}");
    assert!(
        body.contains("You cannot cancel it from here"),
        "a parent off its task's branch is not offered a cancel it would be refused: {body}"
    );
}

#[tokio::test]
async fn a_batch_that_leaves_the_queue_after_enumeration_is_told_to_nobody() {
    let (orch, _) = task_with_a_batch().await;
    let stalls = [stall("req-1")];
    let live = Live::of(&stalls);
    let read = live.read();
    live.place("req-1");
    assert_eq!(
        escalate(&orch, &stalls, at(21), &read).await,
        Escalated::default()
    );
    assert!(told(&orch).await.is_empty());

    let live = Live::of(&stalls);
    let read = live.read();
    escalate(&orch, &stalls, at(21), &read).await;
    live.place("req-1");
    assert_eq!(
        escalate(&orch, &stalls, at(41), &read).await,
        Escalated::default()
    );
    assert_eq!(told(&orch).await.len(), 1, "only the child was told");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_issue_nodes_watchers_hear_through_the_child_unplaced_fact() {
    use cairn_core::internal::orchestrator::lifecycle::handoff_followup_tests::fixture;
    let orch = fixture("unplaced-issue.db").await;
    crate::unit_defaults(&orch);
    orch.db
            .local
            .execute_script(
                "INSERT INTO run_batch_requests (request_id,job_id,run_id,project_id,received_ms,number)
                   VALUES ('req-n','j-builder','run-b','p',1,4);
                 INSERT INTO runs(id,job_id,issue_id,project_id,session_id,status,start_mode,created_at,updated_at)
                   VALUES('parent-run','parent-job','parent','p','parent-session','live','fresh',3,3);
                 INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,yield_reason,start_reason,created_at,started_at,updated_at)
                   VALUES('parent-turn','parent-session','parent-run','parent-job',1,'yielded','wait','initial',3,3,3);
                 UPDATE jobs SET current_turn_id='parent-turn' WHERE id='parent-job';",
            )
            .await
            .unwrap();
    let stalls = [stall("req-n")];
    let live = Live::of(&stalls);
    let read = live.read();

    escalate(&orch, &stalls, at(21), &read).await;
    assert_eq!(
        escalate(&orch, &stalls, at(41), &read).await,
        Escalated {
            children: 0,
            parents: 1
        }
    );
    assert_eq!(
        escalate(&orch, &stalls, at(45), &read).await,
        Escalated::default(),
        "the fact is fingerprinted on the request"
    );
    let pushes = orch
            .db
            .local
            .query_all(
                "SELECT recipient || ' ' || key FROM attention_pushes WHERE key LIKE 'child-unplaced:%'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
    assert_eq!(
        pushes,
        vec!["parent-job child-unplaced:cairn://p/prj/2/1/builder/batches/4".to_string()]
    );
    let steer = content(&orch, "unplaced-watcher-parent-job-req-n")
        .await
        .expect("the parked coordinator gets a steered message");
    assert!(steer.contains("child-unplaced"), "{steer}");
}
