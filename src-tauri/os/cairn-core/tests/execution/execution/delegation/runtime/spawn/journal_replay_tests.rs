use cairn_core::execution::delegation::runtime::spawn::journal_replay_testing::*;
use cairn_core::execution::delegation::runtime::spawn::*;
use cairn_core::execution::delegation::SpawnCallPacketsInput;

use cairn_core::execution::delegation::DelegatedCallPayload;
use cairn_core::execution::jobs::CallBranchPolicy;

fn call_payload(prompt: &str, ordinal: i64) -> DelegatedCallPayload {
    DelegatedCallPayload {
        description: "vote".to_string(),
        prompt: prompt.to_string(),
        subagent_type: "Explore".to_string(),
        models: None,
        output_schema: None,
        branch_policy: CallBranchPolicy::None,
        label: None,
        phase: None,
        task_index: None,
        ordinal: Some(ordinal),
    }
}
#[tokio::test]
async fn journal_hit_replays_inline_and_spawns_no_call_job() {
    let (orch, db) = orch_with_db().await;
    crate::execution::arm(&orch);
    seed_workflow_run(&db).await;
    let prompt = "score this candidate";
    cairn_core::workflow_journal::store_entry(
        &db,
        "wf-run",
        0,
        &cairn_core::workflow_journal::hash_prompt(prompt),
        Some(r#"{"score":42}"#),
        cairn_core::workflow_journal::JournalStatus::Success,
    )
    .await
    .unwrap();

    let before = job_count(&db).await;
    let payloads = vec![call_payload(prompt, 0)];
    let response = spawn_call_packets(
        &orch,
        SpawnCallPacketsInput {
            run_id: Some("wf-run"),
            payloads: &payloads,
            parent_tool_use_id: Some("tu"),
            background: true,
            model_facing: false,
        },
    )
    .await;
    let after = job_count(&db).await;

    assert_eq!(after, before, "a journal hit must not spawn a new call job");
    assert!(
        response.result.contains("__CAIRN_MEMO_RESULT__"),
        "memo-hit response should carry the replay marker: {}",
        response.result
    );
    assert!(
        response.result.contains("score"),
        "memo-hit response should carry the memoized body: {}",
        response.result
    );
}
#[tokio::test]
async fn changed_prompt_is_a_cache_miss_not_a_replay() {
    let (orch, db) = orch_with_db().await;
    crate::execution::arm(&orch);
    seed_workflow_run(&db).await;
    cairn_core::workflow_journal::store_entry(
        &db,
        "wf-run",
        0,
        &cairn_core::workflow_journal::hash_prompt("the original prompt"),
        Some(r#"{"score":42}"#),
        cairn_core::workflow_journal::JournalStatus::Success,
    )
    .await
    .unwrap();

    let payloads = vec![call_payload("a DIFFERENT prompt at ordinal 0", 0)];
    let response = spawn_call_packets(
        &orch,
        SpawnCallPacketsInput {
            run_id: Some("wf-run"),
            payloads: &payloads,
            parent_tool_use_id: Some("tu"),
            background: true,
            model_facing: false,
        },
    )
    .await;

    assert!(
        !response.result.contains("__CAIRN_MEMO_RESULT__"),
        "a prompt mismatch must be a cache miss, not a replay: {}",
        response.result
    );
}
