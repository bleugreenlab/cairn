use super::*;
use cairn_core::internal::backends::codex::pool::{LostAttachment, ServerLossCause};
use cairn_core::internal::orchestrator::lifecycle::pooled_loss::{
    recover_session_with, SessionRecovery,
};
use cairn_core::internal::orchestrator::lifecycle::test_hooks::{self, HookGuard, Seam};

struct Stalled {
    _hook: HookGuard,
    reached: crossbeam_channel::Receiver<()>,
}

impl Stalled {
    async fn reached(self) -> HookGuard {
        let reached = self.reached.clone();
        tokio::task::spawn_blocking(move || reached.recv_timeout(Duration::from_secs(20)))
            .await
            .unwrap()
            .expect("recovery reached the step");
        self._hook
    }
}

impl Waiting {
    fn stall_at(&self, step: &'static str) -> Stalled {
        let (send, reached) = crossbeam_channel::bounded(1);
        Stalled {
            _hook: test_hooks::set(
                &self.orch.db.local,
                Seam::PooledLoss(step),
                Arc::new(move || {
                    let _ = send.send(());
                    loop {
                        std::thread::park();
                    }
                }),
            ),
            reached,
        }
    }

    fn lose_server(&self) {
        self.scripted.streams.lock().unwrap().clear();
    }

    async fn stop_at(&mut self, step: &'static str) {
        let stalled = self.stall_at(step);
        self.lose_server();
        let _hook = stalled.reached().await;
        self.boot().await;
    }

    async fn boot(&mut self) {
        self.orch = restarted(&self.orch, self.secrets.clone());
        let now = chrono::Utc::now().timestamp() + 1;
        let orch = self.orch.clone();
        tokio::task::spawn_blocking(move || {
            use cairn_core::runs::queries;
            queries::reconcile_stale_runs(
                &orch,
                orch.services.emitter.as_ref(),
                now,
                &cairn_core::internal::agent_process::orphan::RecordingProcessTable::default(),
            );
            queries::resume_jobs_interrupted_by_restart(&orch, now + 60);
        })
        .await
        .unwrap();
        cairn_core::execution::gates::sweep::sweep(&self.orch)
            .await
            .unwrap();
    }

    async fn insert_queued(&self, text: &'static str) {
        self.orch
            .db
            .local
            .execute(
                "INSERT INTO queued_messages(id, job_id, content, delivery, created_at, operator_author_provenance)
                 VALUES('queued-wait', 'job-pool', ?1, 'queue', 3,
                        json_object('kind','operator','principal',json_object('kind','machine','device_id','fixture')))",
                (text,),
            )
            .await
            .unwrap();
    }

    async fn stays_at_rest(&self) {
        let turns = self.turns().await;
        assert_eq!(self.release_at(3600).await, 0);
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(self.turns().await, turns);
        assert!(self.sent_since_loss("turn/start").is_empty());
        assert!(self.hold().await.is_none());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_at_any_step_of_recovery_resumes_the_lost_turn_once() {
    for (step, locked) in [
        ("settled", false),
        ("reattached", false),
        ("claimed", false),
        ("settled", true),
        ("resting", true),
        ("ended", true),
    ] {
        let mut waiting = Waiting::attached(Lost::MidTurn).await;
        if locked {
            waiting.secrets.set(Reads::Locked);
        }
        waiting.stop_at(step).await;
        if locked {
            assert_eq!(waiting.release_at(0).await, 0, "{step}: still unavailable");
            waiting.assert_told_to_wait().await;
            waiting.readable();
        }
        assert_eq!(
            waiting.release_at(3600).await,
            1,
            "{step}, locked {locked}: turns {:?}",
            waiting.turns().await
        );
        waiting.resumed_once().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_at_any_step_delivers_what_was_queued_for_an_idle_session_once() {
    for (step, locked) in [
        ("settled", false),
        ("reattached", false),
        ("claimed", false),
        ("resting", true),
        ("ended", true),
    ] {
        let mut waiting = Waiting::attached(Lost::Idle).await;
        waiting.insert_queued("also check the tests").await;
        if locked {
            waiting.secrets.set(Reads::Locked);
        }
        waiting.stop_at(step).await;
        waiting.readable();
        assert_eq!(
            waiting.release_at(3600).await,
            1,
            "{step}, locked {locked}: turns {:?}",
            waiting.turns().await
        );
        waiting.resumed_once().await;
        assert_eq!(waiting.heard("also check the tests"), 1, "{step}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_recovery_nothing_interrupts_leaves_no_wait_behind() {
    for lost in [Lost::MidTurn, Lost::Idle] {
        let waiting = Waiting::attached(lost).await;
        if lost == Lost::Idle {
            waiting.insert_queued("also check the tests").await;
        }
        waiting.lose_server();
        waiting.resumed_once().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wait_is_left_alone_until_its_session_has_been_reattached() {
    let waiting = Waiting::attached(Lost::MidTurn).await;
    let stalled = waiting.stall_at("settled");
    waiting.lose_server();
    let _hook = stalled.reached().await;
    let hold = waiting.hold().await.expect("settled with its wait");
    assert_eq!(hold.turn_id.as_deref(), Some("turn-pool"));
    assert_eq!(waiting.release_at(3600).await, 0);
    assert_eq!(waiting.hold().await.unwrap().id, hold.id);
    assert!(waiting.orch.job_provider_hold("job-pool").await.is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_during_recovery_ends_its_wait() {
    let mut waiting = Waiting::attached(Lost::MidTurn).await;
    let stalled = waiting.stall_at("settled");
    waiting.lose_server();
    let _hook = stalled.reached().await;
    let orch = waiting.orch.clone();
    tokio::task::spawn_blocking(move || stop_job(&orch, "job-pool"))
        .await
        .unwrap()
        .unwrap();
    waiting.boot().await;
    waiting.stays_at_rest().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_idle_session_waits_only_while_something_is_queued_for_it() {
    let mut unqueued = Waiting::attached(Lost::Idle).await;
    unqueued.stop_at("settled").await;
    unqueued.stays_at_rest().await;

    let mut withdrawn = Waiting::attached(Lost::Idle).await;
    withdrawn.insert_queued("never mind").await;
    withdrawn.stop_at("settled").await;
    assert!(withdrawn.hold().await.is_some());
    withdrawn
        .orch
        .db
        .local
        .execute("DELETE FROM queued_messages WHERE id='queued-wait'", ())
        .await
        .unwrap();
    withdrawn.stays_at_rest().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_that_is_no_longer_the_head_gets_no_wait() {
    for locked in [false, true] {
        let mut waiting = Waiting::attached(Lost::MidTurn).await;
        waiting
            .orch
            .db
            .local
            .execute_script(
                "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason,
                         created_at, started_at, ended_at, updated_at)
                 VALUES ('turn-newer', 'session-pool', 'run-pool', 'job-pool', 2, 'complete',
                         'follow_up', 2, 2, 2, 2);
                 UPDATE jobs SET current_turn_id = 'turn-newer' WHERE id = 'job-pool';",
            )
            .await
            .unwrap();
        if locked {
            waiting.secrets.set(Reads::Locked);
        }
        waiting
            .stop_at(if locked { "ended" } else { "reattached" })
            .await;
        waiting.readable();
        waiting.stays_at_rest().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_after_losing_a_turn_mid_call_still_waits_for_continue() {
    let mut waiting = Waiting::attached(Lost::MidToolCall).await;
    waiting.stop_at("settled").await;
    waiting.stays_at_rest().await;
    assert_eq!(
        turn_end_reason(&waiting.orch, "turn-pool").await.as_deref(),
        Some("codex_server_lost_tool_outstanding")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_before_a_failed_recovery_is_reported_still_reports_it() {
    let mut waiting = Waiting::attached(Lost::MidTurn).await;
    let stalled = waiting.stall_at("failed");
    let identity = waiting
        .orch
        .process_state
        .pooled_attachment("run-pool")
        .unwrap()
        .identity()
        .clone();
    let orch = waiting.orch.clone();
    std::thread::spawn(move || -> SessionRecovery {
        recover_session_with(
            &orch,
            ServerLossCause::Exited,
            &LostAttachment {
                identity,
                live_turn: None,
                recovery: None,
            },
            std::time::Instant::now() + Duration::from_secs(60),
            |_| Err("the provider could not be reached".into()),
        )
    });
    let _hook = stalled.reached().await;
    waiting.boot().await;
    waiting.stays_at_rest().await;
    let told = waiting
        .text(
            "SELECT detail_json FROM operator_notifications
              WHERE job_id='job-pool' AND kind='agent_failed' AND cause_open=1",
        )
        .await
        .expect("the operator is told");
    assert!(told.contains("could not be resumed"), "{told}");
}
