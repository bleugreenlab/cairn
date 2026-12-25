#![cfg_attr(not(test), allow(unused_imports, dead_code))]
use super::spawn::unstarted_child_tests::{count, successor_count, text};
use crate::agent_process::completion::ClaudeTurnOutcome;
use crate::agent_process::process::RunHandle;
use crate::execution::delegation::{settle_missing_return, MissingReturn};
use crate::orchestrator::lifecycle::{
    apply_claude_turn_completion, transition_to_warm_state, ClaudeTurnContext,
};
use crate::orchestrator::Orchestrator;
use cairn_db::turso::params;
use std::sync::{Arc, Mutex};
use std::time::Duration;
pub const REPROMPT_PREFIX: &str = "Your task ended without calling `return`";
pub const CUT_REPROMPT_PREFIX: &str = "Your last turn was ";
pub const LAST_WORDS: &str = "Let me check how placement treats a drained executor";
pub const RETURNED: &str = "Placement skips drained executors before scoring the rest.";
pub async fn open_child_turn(orch: &Orchestrator, child: &str, run_id: &str, turn_id: &str) {
    let (child_owned, run, turn) = (child.to_string(), run_id.to_string(), turn_id.to_string());
    orch.db
        .local
        .write(move |conn| {
            let (child, run, turn) = (child_owned.clone(), run.clone(), turn.clone());
            Box::pin(async move {
                conn.execute(
                    "INSERT OR IGNORE INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
                     VALUES('session-child',?1,'claude','backend-child','open',1,2,2)",
                    params![child.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO runs(id,job_id,issue_id,project_id,session_id,status,start_mode,created_at,updated_at)
                     VALUES(?1,?2,'i','p','session-child','live','fresh',10,10)",
                    params![run.as_str(), child.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,updated_at)
                     VALUES(?1,'session-child',?2,?3,1,'running','initial',10,10,10)",
                    params![turn.as_str(), run.as_str(), child.as_str()],
                )
                .await?;
                conn.execute(
                    "UPDATE jobs SET status='running', started_at=10, current_turn_id=?1,
                         current_session_id='session-child', model='opus' WHERE id=?2",
                    params![turn.as_str(), child.as_str()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    let mut handle = RunHandle::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(Some(
            cairn_models::session::claude::ClaudeControl::boxed(Box::new(Vec::<u8>::new())),
        ))),
        Some("session-child".into()),
        Some(child.to_string()),
    );
    handle.model = Some("opus".to_string());
    handle.backend = Some("claude".to_string());
    handle.begin_turn(turn_id);
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register(run_id.to_string(), handle);
    orch.process_state
        .set_current_turn_id(run_id, Some(turn_id));
}
pub async fn continued_turn(orch: &Orchestrator, child: &str, after: &str) -> (String, String) {
    let (run_id, turn_id) = resumed_head(orch, child, after).await;
    orch.db
        .local
        .execute(
            "UPDATE turns SET state = 'running', started_at = 20 WHERE id = ?1 AND state = 'pending'",
            params![turn_id.clone()],
        )
        .await
        .unwrap();
    orch.process_state.begin_turn(&run_id, &turn_id);
    orch.process_state
        .set_current_turn_id(&run_id, Some(&turn_id));
    (run_id, turn_id)
}
pub async fn resumed_head(orch: &Orchestrator, child: &str, after: &str) -> (String, String) {
    let started = std::time::Instant::now();
    loop {
        let head = text(
            orch,
            &format!(
                "SELECT t.run_id || '|' || t.id FROM jobs j JOIN turns t ON t.id = j.current_turn_id
                 WHERE j.id = '{child}' AND t.id != '{after}'"
            ),
        )
        .await;
        if let Some((run_id, turn_id)) = head.as_deref().and_then(|head| head.split_once('|')) {
            return (run_id.to_string(), turn_id.to_string());
        }
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the child was never resumed past {after}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
pub async fn run_status(orch: &Orchestrator, run_id: &str) -> String {
    text(
        orch,
        &format!("SELECT status FROM runs WHERE id = '{run_id}'"),
    )
    .await
    .expect("the run exists")
}
pub async fn say(orch: &Orchestrator, run_id: &str, turn_id: &str, words: &str) {
    let data = serde_json::json!({
        "eventType": "assistant",
        "content": words,
        "isError": false
    })
    .to_string();
    orch.db
        .local
        .execute(
            "INSERT INTO events(id,run_id,session_id,sequence,timestamp,event_type,data,turn_id,created_at)
             VALUES(?1,?2,'session-child',
                    (SELECT COALESCE(MAX(sequence), 0) + 1 FROM events WHERE run_id = ?2),
                    100,'assistant',?3,?4,100)",
            params![
                format!("said-{turn_id}"),
                run_id.to_string(),
                data,
                turn_id.to_string()
            ],
        )
        .await
        .unwrap();
}
pub async fn end_turn_without_return(orch: &Orchestrator, run_id: &str) {
    let orch = orch.clone();
    let run_id = run_id.to_string();
    tokio::task::spawn_blocking(move || {
        assert!(transition_to_warm_state(&orch, &run_id, None));
        orch.turn_end_tails.wait_idle();
    })
    .await
    .unwrap();
}
pub async fn end_claude_task_turn(orch: &Orchestrator, run_id: &str) {
    let orch = orch.clone();
    let run_id = run_id.to_string();
    tokio::task::spawn_blocking(move || {
        apply_claude_turn_completion(
            &orch,
            &orch.services.emitter,
            &run_id,
            Some("session-child"),
            ClaudeTurnOutcome::Completed,
            ClaudeTurnContext {
                terminal_tool_completed: false,
                terminal_interrupt_ack_pending: false,
            },
        );
        orch.turn_end_tails.wait_idle();
    })
    .await
    .unwrap();
}
pub async fn write_return(orch: &Orchestrator, child: &str, content: &str) {
    orch.db
        .local
        .execute(
            "INSERT INTO artifacts(id,job_id,artifact_type,output_name,data,version,created_at,updated_at)
             VALUES('child-result',?1,'return','return',?2,1,30,30)",
            params![
                child.to_string(),
                serde_json::json!({ "content": content }).to_string()
            ],
        )
        .await
        .unwrap();
}
pub async fn reprompts(orch: &Orchestrator, child: &str) -> i64 {
    count(
        orch,
        &format!(
            "SELECT COUNT(*) FROM messages m JOIN message_recipients rr ON rr.message_id = m.id
             WHERE rr.recipient_job_id = '{child}' AND m.channel_type = 'direct'
               AND m.sender_name = 'system' AND m.sender_run_id IS NULL
               AND (m.content LIKE '{REPROMPT_PREFIX}%' OR m.content LIKE '{CUT_REPROMPT_PREFIX}%')"
        ),
    )
    .await
}
pub async fn reprompt_delivered_into(orch: &Orchestrator, child: &str) -> Option<String> {
    text(
        orch,
        &format!(
            "SELECT e.turn_id FROM attention_pushes ap
             JOIN messages m ON ap.key = 'direct:' || m.id
             JOIN events e ON e.id = ap.delivered_event_id
             WHERE ap.recipient = '{child}'
               AND (m.content LIKE '{REPROMPT_PREFIX}%' OR m.content LIKE '{CUT_REPROMPT_PREFIX}%')"
        ),
    )
    .await
}
pub async fn job_status(orch: &Orchestrator, child: &str) -> String {
    text(
        orch,
        &format!("SELECT status FROM jobs WHERE id = '{child}'"),
    )
    .await
    .expect("the child job exists")
}
pub async fn abandoned_at(orch: &Orchestrator, child: &str) -> Option<String> {
    text(
        orch,
        &format!("SELECT CAST(return_abandoned_at AS TEXT) FROM jobs WHERE id = '{child}'"),
    )
    .await
}
pub async fn settle_directly(orch: &Orchestrator, child: &str, run_id: &str) -> MissingReturn {
    let orch = orch.clone();
    let (child, run_id) = (child.to_string(), run_id.to_string());
    tokio::task::spawn_blocking(move || settle_missing_return(&orch, &child, &run_id).unwrap())
        .await
        .unwrap()
}
pub async fn on_blocking_thread(
    orch: &Orchestrator,
    work: impl FnOnce(&Orchestrator) + Send + 'static,
) {
    let orch = orch.clone();
    tokio::task::spawn_blocking(move || work(&orch))
        .await
        .unwrap();
}
pub async fn first_miss(orch: &Orchestrator, child: &str) -> (String, String) {
    open_child_turn(orch, child, "run-child", "child-turn-1").await;
    say(orch, "run-child", "child-turn-1", LAST_WORDS).await;
    end_turn_without_return(orch, "run-child").await;
    assert_eq!(
        reprompts(orch, child).await,
        1,
        "the child is sent exactly one system re-prompt"
    );
    assert_eq!(
        text(
            orch,
            &format!("SELECT return_followup_turn_id FROM jobs WHERE id = '{child}'")
        )
        .await
        .as_deref(),
        Some("child-turn-1"),
        "the re-prompt is recorded against the turn whose end triggered it"
    );
    assert_eq!(
        successor_count(orch).await,
        0,
        "the parent is not woken with the child's mid-thought text"
    );
    let next = continued_turn(orch, child, "child-turn-1").await;
    assert_eq!(
        reprompt_delivered_into(orch, child).await.as_deref(),
        Some(next.1.as_str()),
        "the re-prompt is what the child's next turn carried"
    );
    next
}
