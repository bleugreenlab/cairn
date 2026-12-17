//! Moved from cairn-core `execution/delegation/runtime/return_followup_tests.rs`.

use cairn_core::internal::execution::delegation::runtime::return_followup_tests::*;
use cairn_core::internal::execution::delegation::runtime::spawn::unstarted_child_tests::{
    await_successor, count, delivered_tool_result, spawn_and_park, successor_count, text,
};
use cairn_core::internal::execution::delegation::MissingReturn;
use cairn_core::internal::orchestrator::attention_push::{revert_turn_deliveries, TurnDelivery};
use cairn_core::internal::orchestrator::lifecycle::{apply_claude_artifact_handoff, finalize_run};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::RunStatus;
use std::time::Duration;

/// A Claude task's first turn ends on a clean Result with no `return`. The
/// re-prompt reaches the task on the same run, which is still live, and the
/// process serving that turn is not marked idle underneath it: an idle mark is
/// what made the reader drop the `return` tool's result.
async fn first_claude_miss(orch: &Orchestrator, child: &str) -> (String, String) {
    open_child_turn(orch, child, "run-child", "child-turn-1").await;
    say(orch, "run-child", "child-turn-1", LAST_WORDS).await;
    end_claude_task_turn(orch, "run-child").await;
    assert_eq!(reprompts(orch, child).await, 1);
    assert_eq!(successor_count(orch).await, 0);
    let (run_id, turn_id) = resumed_head(orch, child, "child-turn-1").await;
    assert_eq!(
        run_id, "run-child",
        "the re-prompt reuses the task's process"
    );
    assert_eq!(
        run_status(orch, "run-child").await,
        "live",
        "a turn runs on a live run"
    );
    assert!(
        !orch.process_state.is_warm("run-child"),
        "the process serving the re-prompt turn is not idle"
    );
    let next = continued_turn(orch, child, "child-turn-1").await;
    assert_eq!(next.1, turn_id);
    next
}

/// cairn/6071: a Claude task that ended its first turn without `return`, and
/// returned on the re-prompt, settled only by a later nudge or never, because
/// its first turn end closed the run the re-prompt then ran on.
#[tokio::test(flavor = "multi_thread")]
async fn claude_task_that_returns_on_its_reprompt_settles_and_resumes_its_parent() {
    let (orch, child, _requests) = spawn_and_park("return-followup-claude-returns.db").await;
    let (run_id, _turn) = first_claude_miss(&orch, &child).await;

    write_return(&orch, &child, RETURNED).await;
    end_claude_task_turn(&orch, &run_id).await;

    assert_eq!(job_status(&orch, &child).await, "complete");
    await_successor(&orch).await;
    assert_eq!(successor_count(&orch).await, 1);
    let delivered = delivered_tool_result(&orch)
        .await
        .expect("the parent receives the task's result");
    assert!(delivered.contains(RETURNED), "{delivered}");
    assert_eq!(
        text(
            &orch,
            &format!(
                "SELECT status FROM delegated_packets WHERE result_artifact_job_id = '{child}'"
            )
        )
        .await
        .as_deref(),
        Some("completed")
    );
    assert_eq!(run_status(&orch, &run_id).await, "live");
    assert!(orch.process_state.is_warm(&run_id), "warm after the turn");
    assert_eq!(reprompts(&orch, &child).await, 1);
}

/// The Claude twin of the ignored re-prompt: the parent is released with the
/// ended-without-return account instead of waiting on a closed run.
#[tokio::test(flavor = "multi_thread")]
async fn claude_task_that_ignores_its_reprompt_resumes_its_parent_with_ended_without_return() {
    let (orch, child, _requests) = spawn_and_park("return-followup-claude-ignored.db").await;
    let (run_id, turn_id) = first_claude_miss(&orch, &child).await;
    say(&orch, &run_id, &turn_id, "Still reading the scorer").await;
    end_claude_task_turn(&orch, &run_id).await;

    assert_eq!(job_status(&orch, &child).await, "failed");
    await_successor(&orch).await;
    assert_eq!(successor_count(&orch).await, 1);
    delivered_tool_result(&orch)
        .await
        .expect("the parent is told what happened");
    assert_eq!(reprompts(&orch, &child).await, 1);
}

/// Write the task's `return` artifact and end its turn through the warm
/// artifact-handoff path the `return` tool takes.
async fn end_turn_with_return(orch: &Orchestrator, child: &str, run_id: &str, content: &str) {
    write_return(orch, child, content).await;
    let orch = orch.clone();
    let run_id = run_id.to_string();
    tokio::task::spawn_blocking(move || {
        apply_claude_artifact_handoff(&orch, &orch.services.emitter, &run_id);
    })
    .await
    .unwrap();
}

/// The child's turn ends with assistant text and no `return`. Cairn sends it
/// one system follow-up instead of handing that text to the parent, the child
/// returns on the follow-up, and the parent receives what it returned.
#[tokio::test(flavor = "multi_thread")]
async fn a_task_that_ends_without_return_is_asked_once_and_its_return_reaches_the_parent() {
    let (orch, child, _requests) = spawn_and_park("return-followup-returns.db").await;
    let (run_id, _turn) = first_miss(&orch, &child).await;

    end_turn_with_return(&orch, &child, &run_id, RETURNED).await;

    await_successor(&orch).await;
    assert_eq!(successor_count(&orch).await, 1);
    let delivered = delivered_tool_result(&orch)
        .await
        .expect("the parent receives the task's result");
    assert!(delivered.contains(RETURNED), "{delivered}");
    assert!(!delivered.contains(LAST_WORDS), "{delivered}");
    assert_eq!(job_status(&orch, &child).await, "complete");
    assert_eq!(reprompts(&orch, &child).await, 1);
}

/// The child ignores its re-prompt: the next work turn, which carried it, also
/// ends without `return`. The task fails, and the parent resumes without any
/// manual wake, told plainly that no result came, with the task's last words
/// and its address, as an error. No second re-prompt goes out, through a
/// replayed finalize, a boot reconcile, the repair resume, or the hook itself.
#[tokio::test(flavor = "multi_thread")]
async fn a_task_that_ignores_its_reprompt_fails_and_its_parent_is_told_so() {
    let (orch, child, _requests) = spawn_and_park("return-followup-ignored.db").await;
    let (run_id, turn_id) = first_miss(&orch, &child).await;
    say(&orch, &run_id, &turn_id, "Still reading the scorer").await;
    end_turn_without_return(&orch, &run_id).await;

    assert_eq!(job_status(&orch, &child).await, "failed");
    assert!(abandoned_at(&orch, &child).await.is_some());
    await_successor(&orch).await;
    assert_eq!(successor_count(&orch).await, 1);
    delivered_tool_result(&orch)
        .await
        .expect("the parent is told what happened");
    assert_eq!(
        count(
            &orch,
            "SELECT COUNT(*) FROM events WHERE run_id='run-parent' AND event_type='tool_result' \
             AND json_extract(data,'$.toolUseId')='tool-write' AND json_extract(data,'$.isError')",
        )
        .await,
        1,
        "the spawning call's result is an error"
    );
    assert_eq!(reprompts(&orch, &child).await, 1);

    let replay_run = run_id.clone();
    on_blocking_thread(&orch, move |orch| {
        finalize_run(orch, &replay_run, RunStatus::Exited);
        finalize_run(orch, &replay_run, RunStatus::Exited);
    })
    .await;
    on_blocking_thread(&orch, |orch| {
        cairn_core::runs::queries::reconcile_stale_runs(
            orch,
            orch.services.emitter.as_ref(),
            1_000_000,
            &cairn_core::internal::agent_process::orphan::RecordingProcessTable::default(),
        );
    })
    .await;
    let repair_child = child.clone();
    on_blocking_thread(&orch, move |orch| {
        let _ = cairn_core::internal::execution::delegation::resume_parked_parent_after_repair(
            orch,
            &repair_child,
        );
    })
    .await;
    assert_eq!(
        settle_directly(&orch, &child, &run_id).await,
        MissingReturn::NotOwed
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        reprompts(&orch, &child).await,
        1,
        "never a second re-prompt"
    );
    assert_eq!(successor_count(&orch).await, 1, "the parent resumes once");
    assert_eq!(job_status(&orch, &child).await, "failed");
}

/// An issue a task files belongs to the node the task acted for, not to the
/// task (CAIRN-1302: `owning_node_job_for_run` records the spawning node), and
/// its resolution wakes that node, never the task. So an open child issue is no
/// reason to leave the task parked: it is re-prompted, and the natural answer
/// is a `return` that names the issue.
#[tokio::test(flavor = "multi_thread")]
async fn an_open_child_issue_the_task_filed_does_not_hold_off_the_reprompt() {
    let (orch, child, _requests) = spawn_and_park("return-followup-child-issue.db").await;
    orch.db
        .local
        .execute(
            "INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at,parent_issue_id,parent_job_id)
             VALUES('i-filed','p',8,'Filed by the task','backlog','backlog','none',5,5,'i','j-parent')",
            (),
        )
        .await
        .unwrap();
    first_miss(&orch, &child).await;
}

/// "Asked once" means the child was asked: a work turn that ended without the
/// re-prompt reaching it (its delivery was returned, as a launch that never
/// reached a process returns it) does not abandon the task. The turn that
/// does carry it decides.
#[tokio::test(flavor = "multi_thread")]
async fn a_turn_that_never_saw_the_reprompt_does_not_abandon_the_task() {
    let (orch, child, _requests) = spawn_and_park("return-followup-unseen.db").await;
    let (run_id, unseen) = first_miss(&orch, &child).await;
    revert_turn_deliveries(&orch.db.local, &unseen, TurnDelivery::NeverSent)
        .await
        .unwrap();
    assert_eq!(reprompt_delivered_into(&orch, &child).await, None);

    end_turn_without_return(&orch, &run_id).await;
    assert_eq!(abandoned_at(&orch, &child).await, None);
    assert_ne!(job_status(&orch, &child).await, "failed");
    assert_eq!(reprompts(&orch, &child).await, 1);
    assert_eq!(successor_count(&orch).await, 0);

    let (run_id, seen) = continued_turn(&orch, &child, &unseen).await;
    assert_eq!(
        reprompt_delivered_into(&orch, &child).await.as_deref(),
        Some(seen.as_str())
    );
    end_turn_without_return(&orch, &run_id).await;
    assert_eq!(job_status(&orch, &child).await, "failed");
    assert_eq!(reprompts(&orch, &child).await, 1);
}
