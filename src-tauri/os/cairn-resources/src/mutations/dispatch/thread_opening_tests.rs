use super::issue_mutation_tests::{
    apply_as_run, change_item, seed_running_node, seed_thread_session_run, seeded_orch,
};
use super::*;
use cairn_core::internal::orchestrator::OrchestratorBuilder;
use cairn_core::operator_requests::create_thread::testing::{accept, drain, newest_open};
use cairn_core::runs::queries::restart_resume_tests::install_recording_backend;
use cairn_core_base::services::testing::TestServicesBuilder;
use serde_json::json;
use std::sync::{Arc, Mutex};

const OPENING: &str = "Start with last week's p95.";
const BIRTH_ACKNOWLEDGED: &str =
    "SELECT count(*) FROM request_outbox WHERE kind = 'thread_birth' AND delivered_at IS NOT NULL";

async fn count(orch: &Orchestrator, sql: &str) -> i64 {
    orch.db
        .local
        .query_opt_i64(sql.to_string(), ())
        .await
        .unwrap()
        .unwrap_or(0)
}

fn openings(prompts: &[String]) -> usize {
    prompts
        .iter()
        .map(|prompt| prompt.matches(OPENING).count())
        .sum()
}

async fn until_opening(prompts: &Mutex<Vec<String>>) -> Vec<String> {
    for _ in 0..500 {
        let seen = prompts.lock().unwrap().clone();
        if openings(&seen) > 0 {
            return seen;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    prompts.lock().unwrap().clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_opening_reaches_the_first_turn_once_across_a_replayed_birth() {
    let orch = seeded_orch().await;
    seed_running_node(&orch).await;
    let project_id = orch
        .db
        .local
        .query_opt_text("SELECT project_id FROM jobs WHERE id = 'job-stop'", ())
        .await
        .unwrap()
        .unwrap();
    let (_, _, asking_run) = seed_thread_session_run(&orch, &project_id, "execution").await;
    let agents = orch.config_dir.join("agents");
    std::fs::create_dir_all(&agents).unwrap();
    std::fs::write(
        agents.join("thread.md"),
        "---\nname: Thread\ndescription: Holds an ongoing topic\ntools: mcp__cairn__read\nmodels: [lg]\n---\n\nHold the topic.\n",
    )
    .unwrap();
    let (prompts, _starts, _backend) = install_recording_backend(&orch);

    apply_as_run(
        &orch,
        &change_item(
            "cairn://p/cairn/threads",
            ChangeMode::Append,
            Some(json!({"name": "latency", "jurisdiction": "Latency metrics", "content": OPENING})),
        ),
        &asking_run,
    )
    .await
    .unwrap();
    accept(&orch, &newest_open(&orch).await).await.unwrap();
    drain(&orch).await;
    drain(&orch).await;
    let birth_error = orch
        .db
        .local
        .query_opt_text(
            "SELECT last_error FROM request_outbox WHERE kind = 'thread_birth'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        count(&orch, BIRTH_ACKNOWLEDGED).await,
        1,
        "birth delivered: {birth_error:?}"
    );
    assert_eq!(
        count(
            &orch,
            &format!(
                "SELECT count(*) FROM messages WHERE content = 'Start with last week''s p95.' AND sender_run_id = '{asking_run}'"
            ),
        )
        .await,
        1,
        "the opening is a direct from the run that asked"
    );
    let first = until_opening(&prompts).await;
    assert_eq!(
        openings(&first),
        1,
        "the new thread's first turn carries the opening: {first:?}"
    );

    orch.db
        .local
        .execute(
            "UPDATE request_outbox SET delivered_at = NULL WHERE kind = 'thread_birth'",
            (),
        )
        .await
        .unwrap();
    let (db, config, secrets) = (
        orch.db.clone(),
        orch.config_dir.clone(),
        cairn_models::subscription::ModelHost::account_secrets(&orch).unwrap(),
    );
    drop(orch);
    let orch = OrchestratorBuilder::new(
        db,
        Arc::new(TestServicesBuilder::new().build()),
        config,
        cairn_core::surface_testing::surface_ports(),
    )
    .provider_secrets(secrets)
    .build();
    let (replayed, _starts, _backend) = install_recording_backend(&orch);
    drain(&orch).await;
    assert_eq!(
        count(&orch, BIRTH_ACKNOWLEDGED).await,
        1,
        "the replay succeeds"
    );
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let all: Vec<String> = prompts
        .lock()
        .unwrap()
        .iter()
        .chain(replayed.lock().unwrap().iter())
        .cloned()
        .collect();
    assert_eq!(openings(&all), 1, "one opening-bearing input: {all:?}");
}
