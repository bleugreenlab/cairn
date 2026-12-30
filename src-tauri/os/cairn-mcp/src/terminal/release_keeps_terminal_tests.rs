use super::terminal_testing::{attach_answering_executor, terminal_cell};
use cairn_core::internal::agent_process::process::RunHandle;
use cairn_core::runs::queries::restart_resume_tests::{
    await_prompts, host_recording, launch_prompts, seed_node_job, seed_turn, text,
};
use std::sync::Arc;

#[derive(Clone, Copy, Debug)]
enum IdleRelease {
    Retire(
        cairn_core::internal::orchestrator::lifecycle::RetireGrounds,
        cairn_core::internal::orchestrator::lifecycle::RetireCause,
    ),
    MemoryEviction,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pipe_pressure_release_keeps_the_bound_terminal_and_the_next_message_resumes_the_session()
{
    a_release_keeps_the_bound_terminal_and_the_next_message_resumes_the_session(
        IdleRelease::Retire(
            cairn_core::internal::orchestrator::lifecycle::RetireGrounds::PipePressure,
            cairn_core::internal::orchestrator::lifecycle::RetireCause::PipePressure,
        ),
        "pipe_pressure_release",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pipe_budget_retire_is_invisible_and_the_next_message_resumes_the_session() {
    a_release_keeps_the_bound_terminal_and_the_next_message_resumes_the_session(
        IdleRelease::Retire(
            cairn_core::internal::orchestrator::lifecycle::RetireGrounds::PipeBudget,
            cairn_core::internal::orchestrator::lifecycle::RetireCause::PipeBudget,
        ),
        "pipe_budget_idle",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_memory_eviction_keeps_the_bound_terminal_and_the_next_message_resumes_the_session() {
    a_release_keeps_the_bound_terminal_and_the_next_message_resumes_the_session(
        IdleRelease::MemoryEviction,
        "warm_evict",
    )
    .await;
}

async fn a_release_keeps_the_bound_terminal_and_the_next_message_resumes_the_session(
    release: IdleRelease,
    exit_reason: &str,
) {
    use cairn_core::internal::orchestrator::lifecycle::{
        kill_session_with_reason, retire_unowned_idle, TerminalPolicy,
    };
    let (mut orch, db, prompts, starts, _backend) =
        host_recording(&format!("release-composed-{exit_reason}"), false).await;
    orch.warm_gc = Some(Arc::new(match release {
        IdleRelease::Retire(..) => cairn_core::internal::agent_process::gc::WarmProcessGC::new(6),
        IdleRelease::MemoryEviction => {
            cairn_core::internal::agent_process::gc::WarmProcessGC::with_memory_for_test(
                6,
                cairn_core::internal::agent_process::memory::SystemMemory {
                    total: 8 * cairn_session::agent_process::gc::GIB,
                    available: 0,
                },
            )
        }
    }));
    seed_node_job(&db, "j", 1, "active").await;
    seed_turn(
        &db,
        "turn-j",
        "j",
        Some("r-j"),
        1,
        "complete",
        "initial",
        None,
    )
    .await;

    let repository = text(&db, "SELECT repo_path FROM projects WHERE id = ?1", "p")
        .await
        .expect("the project row");
    let operations = attach_answering_executor(&orch, terminal_cell("j", &repository), "dev");
    let terminal = super::fixtures_tests::spawn_job_terminal_for_test(
        &orch,
        cairn_uri::CairnResource::NodeTerminal {
            project: "p".into(),
            number: 1,
            exec_seq: 1,
            node_id: "builder".into(),
            slug: "dev".into(),
        },
        "j",
        "bun dev",
        cairn_common::executor_protocol::ResidencyFence {
            holder: cairn_common::executor_protocol::ResidencyHolder::Job { job_id: "j".into() },
            incarnation_id: "incarnation".into(),
            cell_epoch: 7,
        },
    )
    .await
    .expect("the dev server starts");
    assert_eq!(
        *operations.lock().unwrap(),
        [format!("StartProcess:{terminal}")]
    );
    let terminal_status = || {
        text(
            &db,
            "SELECT status FROM job_terminals WHERE session_id = ?1",
            &terminal,
        )
    };
    assert_eq!(terminal_status().await.as_deref(), Some("running"));
    let stops = || {
        operations
            .lock()
            .unwrap()
            .iter()
            .filter(|operation| operation.starts_with("StopProcess"))
            .cloned()
            .collect::<Vec<_>>()
    };

    orch.process_state
        .register_process("r-j".into(), RunHandle::test_handle(Some("s-j"), Some("j")))
        .unwrap();
    orch.process_state.transition_to_warm("r-j");

    let releasing = orch.clone();
    match release {
        IdleRelease::Retire(grounds, cause) => {
            let retired = tokio::task::spawn_blocking(move || {
                retire_unowned_idle(&releasing, "r-j", grounds)
            })
            .await
            .unwrap()
            .expect("idle, unowned and unprotected");
            assert_eq!(retired.cause, cause);
        }
        IdleRelease::MemoryEviction => {
            let evicted = tokio::task::spawn_blocking(move || {
                releasing
                    .collect_warm_for_test(cairn_core::internal::agent_process::gc::SpawnRoom::None)
            })
            .await
            .unwrap();
            assert_eq!(evicted, vec!["r-j".to_string()]);
        }
    }
    assert!(!orch.process_state.has_process("r-j").unwrap_or(false));
    assert_eq!(
        text(&db, "SELECT exit_reason FROM runs WHERE id = ?1", "r-j")
            .await
            .as_deref(),
        Some(exit_reason)
    );
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(
        text(&db, "SELECT status FROM jobs WHERE id = ?1", "j")
            .await
            .as_deref(),
        Some("complete")
    );
    assert_eq!(
        text(&db, "SELECT status FROM runs WHERE id = ?1", "r-j")
            .await
            .as_deref(),
        Some("exited")
    );
    assert_eq!(
        text(
            &db,
            "SELECT CAST(COUNT(*) AS TEXT) FROM turns WHERE job_id = ?1",
            "j"
        )
        .await
        .as_deref(),
        Some("1")
    );

    let woken = orch.clone();
    tokio::task::spawn_blocking(move || {
        cairn_core::execution::jobs::continue_job_impl(
            cairn_core::execution::jobs::WakeCause::Addressed,
            &woken,
            "j",
            Some(cairn_core::execution::jobs::ResumeMessage::operator(
                "next message",
            )),
            None,
            None,
        )
    })
    .await
    .unwrap()
    .expect("the message is delivered");
    await_prompts(&prompts, 1).await;
    let prompt = launch_prompts(&db, &prompts, "j").await;
    assert!(prompt.contains("next message"), "{prompt}");
    assert_eq!(
        *starts.lock().unwrap(),
        [cairn_core::internal::backends::SessionStart::Resume {
            session_id: "s-j".into(),
            backend_id: "handle-j".into(),
        }],
        "the delivery resumes the persisted session natively"
    );
    assert_eq!(
        text(&db, "SELECT status FROM sessions WHERE id = ?1", "s-j")
            .await
            .as_deref(),
        Some("open")
    );
    assert_eq!(
        text(
            &db,
            "SELECT current_session_id FROM jobs WHERE id = ?1",
            "j"
        )
        .await
        .as_deref(),
        Some("s-j")
    );

    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(stops().is_empty(), "{:?}", operations.lock().unwrap());
    assert_eq!(
        terminal_status().await.as_deref(),
        Some("running"),
        "the dev server survives the release"
    );
    assert!(orch
        .pty_state
        .sessions
        .lock()
        .unwrap()
        .contains_key(&terminal));

    let resumed = text(
        &db,
        "SELECT id FROM runs WHERE job_id = ?1 AND id != 'r-j'",
        "j",
    )
    .await
    .expect("the delivery launched a run");
    let stopping = orch.clone();
    tokio::task::spawn_blocking(move || {
        kill_session_with_reason(&stopping, &resumed, "user_stop", TerminalPolicy::Finalize)
    })
    .await
    .unwrap()
    .unwrap();
    let expected = format!("StopProcess:{terminal}");
    let sent = stops();
    assert!(
        !sent.is_empty() && sent.iter().all(|stop| *stop == expected),
        "{sent:?}"
    );
    for _ in 0..500 {
        if terminal_status().await.as_deref() != Some("running") {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(
        terminal_status().await.as_deref(),
        Some("exited"),
        "the operator's Stop ends the terminal"
    );
}
