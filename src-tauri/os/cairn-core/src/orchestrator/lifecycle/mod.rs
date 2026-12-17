//! Session lifecycle management
//!
//! This module handles cleanup, finalization, and stopping of backend sessions,
//! including cascading stops to child runs.
//!
//! ## Warm Process Retention
//!
//! When a turn completes successfully, processes can be transitioned to "warm" state
//! instead of being terminated. Warm processes:
//! - Keep their stdin open for follow-up messages
//! - Retain their MCP authentication token
//! - Preserve Claude's conversation cache
//! - Can be reused for continuation without spawning a new process
//!
//! The implementation is split into cohesive submodules behind this facade:
//! - [`common`] — turn/run state-transition primitives and id-keyed lookups
//! - [`stop`] — stop/kill/suspend paths
//! - [`unanswered_calls`] — answering the tool calls an interrupted turn left open
//! - [`review_push`] — review-push creation and turn-end emitters
//! - [`finalize`] — warm transition, run finalization

mod backend_turn;
pub(crate) use backend_turn::is_codex_retry_terminal_reason;
pub(crate) mod child_attention;
mod child_stall;
mod child_unhanded;
mod child_unresumed;
pub mod common;
mod dead_air;
mod finalize;
mod pooled_loss;
mod process_lifetime;
#[cfg(test)]
mod process_lifetime_tests;
pub mod review_push;
mod stop;
mod turn_end_tail;
#[cfg(test)]
pub(crate) use turn_end_tail::TailOrder;
pub(crate) use turn_end_tail::{
    emit_step as emit_turn_end_step, replay_owed_turn_end_tails, TurnEndTails,
};
#[cfg(test)]
pub(crate) use watchdog_recovery::test_hooks;
mod unanswered_calls;
#[cfg(test)]
mod unanswered_calls_tests;
mod unowned_running;
#[cfg(test)]
mod unowned_running_tests;
#[cfg(test)]
mod warm_eviction_tests;
mod watchdog_notice;
mod watchdog_recovery;

pub use pooled_loss::recover_pooled_sessions;

pub use backend_turn::{
    apply_claude_artifact_handoff, apply_claude_turn_completion, apply_codex_turn_completion,
    apply_owned_turn_outcome, was_host_interrupted, ClaudeTurnContext, CodexTurnContext,
};

pub use crate::workflow_host::rearm_failed_resolutions_on_startup;
pub(crate) use child_stall::{render_stall_push_body, sweep_stalled_children};
pub use child_unhanded::render_unhanded_push_body;
pub(crate) use child_unresumed::{
    render_unresumed_push_body, sweep_unresumed_children, tell_cut_resume_given_up,
};
#[cfg(test)]
pub(crate) use common::interrupt_turn;
pub(crate) use common::live_turn_id_for_run;
pub(crate) use common::set_exit_reason;
pub(crate) use common::FailureOwner;
pub(crate) use dead_air::sweep_dead_air;
pub use finalize::{fail_run, finalize_run, transition_to_warm_state, warm_provider_held_run};
pub use finalize::{
    finalize_owned_completion, finalize_run_for_operator_compact, finalize_run_for_recovery,
    interrupt_run_for_provider_depletion, record_run_cause_if_active, record_run_failure_if_active,
    release_and_stop_process, release_owned_completion, transition_owned_completion_to_warm,
    LAUNCH_ATTACH_FAILED_EXIT_REASON,
};
#[cfg(any(test, feature = "test-utils"))]
pub use process_lifetime::RetireCause;
pub use process_lifetime::{
    launch_still_wanted, retire_unowned_idle, run_sessions, sweep_process_lifetimes, NotRetired,
    RetireGrounds,
};
pub(crate) use review_push::{
    arm_reserved_compile_recovery, arm_turn_end_successor, arm_turn_end_successor_now,
    job_has_handed_off, resolve_producing_job_for_issue, spawn_review_wave_unless_in_flight,
};
pub use review_push::{
    create_review_push_for_pr_open, evaluate_review_readiness, rearm_one_bounded_failed_review,
    rearm_review_checks_on_startup,
};
#[cfg(test)]
pub(crate) use stop::cancel_open_input_and_live_turns_for_job;
pub(crate) use stop::displace_at_tool_boundary;
pub use stop::displace_execution;
pub use stop::finish_resolution_response;
#[cfg(test)]
pub(crate) use stop::park_owned_turn;
#[cfg(test)]
pub(crate) use stop::park_queue_boundary;
#[cfg(test)]
pub(crate) use stop::resolution_kill_gate;
pub(crate) use stop::suspend_owned_run_after_handoff_then;
pub(crate) use stop::{
    end_processes_of_cancelled_jobs, finalize_job_terminals, find_descendant_job_ids,
    kill_session_with_reason_launch_locked, settle_live_turn,
    stop_session_with_confirmed_call_settlement, TurnSettlement, OPERATOR_COMPACT_EXIT_REASON,
    PROVIDER_SILENCE_RECOVERY_EXIT_REASON, WATCHDOG_ARM_FAILED_EXIT_REASON,
};
pub(crate) use stop::{
    end_resolution_runs, retain_resolution_responses, revoke_for_resolution, settle_revoked_calls,
    RevokeRoots,
};
pub use stop::{
    finish_resolution_run, interrupt_turn_for_message, kill_session, kill_session_with_reason,
    live_run_id_for_job, operator_stop_job, operator_stop_run, resolution_exit_reason,
    stop_active_turn_for_run, stop_agents_for_host_shutdown, stop_call, stop_job,
    stop_job_for_resolution, stop_job_for_resolution_preserving_run, stop_session, stop_workflow,
    suspend_run_for_durable_wait, suspend_run_for_durable_wait_after_handoff, ExternalStop,
    HostShutdownStops, ParkSlots, StopOrigin, TerminalPolicy,
    CODEX_POOLED_INTERRUPT_UNCONFIRMED_EXIT_REASON, CODEX_POOLED_RESUME_FAILED_EXIT_REASON,
    RUNNER_SHUTDOWN_EXIT_REASON, SUSPEND_HANDOFF_GRACE,
};
pub use unanswered_calls::settle_late_set_aside;
pub(crate) use unanswered_calls::{
    call_order, lost_calls_note, open_call_names, set_aside_calls_open_at_turn_end,
    settle_calls_cut_off_by_process_end, settle_unanswered_calls, InterruptCause,
    HOST_RESTART_REASON, PROCESS_LOST_REASON, TURN_ENDED_REASON,
    USER_STOP_AFTER_WRITE_EFFECT_REASON, USER_STOP_REASON,
};
#[cfg(test)]
pub(crate) use unanswered_calls::{
    lost_call_answer, pending_tool_result_ids, process_end_opening, CallEffect, LedgerRow, Loss,
    LostCallAnswer, RECORDED_CALLS_SQL,
};
#[cfg(test)]
pub(crate) use unowned_running::UNOWNED_OWED_SECS;
pub(crate) use unowned_running::{render_unowned_push_body, sweep_unowned_running};
#[cfg(any(test, feature = "test-utils"))]
pub(crate) use unowned_running::{
    sweep_unowned_running_in, UnownedSweep, CANDIDATE_SQL as UNOWNED_CANDIDATE_SQL,
};
#[cfg(test)]
pub(crate) use watchdog_notice::{deliver_owed_filer_notices, deliver_owed_filer_notices_at};
pub(crate) use watchdog_recovery::notify_watchdog_successor_started;
pub use watchdog_recovery::record_late_callback;
pub(crate) use watchdog_recovery::sweep_stranded_watchdog_jobs;
pub(crate) use watchdog_recovery::{hand_over_dead_recovery_claims, STRANDED_WATCHDOG_LEASE_SQL};
pub(crate) use watchdog_recovery::{
    recover_provider_watchdog, recover_provider_watchdog_at_deadline, ProviderWatchdogRecovery,
    ALREADY_TERMINAL_RECONCILED_REASON,
};
pub(crate) use watchdog_recovery::{sweep_give_up_notices, sweep_missing_callbacks};

#[cfg(any(test, feature = "test-utils"))]
pub use finalize::{handle_session_crash, run_digest_reseed_fallback};
#[cfg(test)]
pub(crate) use review_push::record_bounded_rearm_lookup_failure;
#[cfg(any(test, feature = "test-utils"))]
pub use stop::{stop_session_internal, StopReason};

/// CAIRN-4609: the parent-facing stalled-child fact — which shapes produce it,
/// which quiet-but-healthy shapes must not, and that repeated deaths update one
/// notice rather than accumulating wakes.
#[cfg(test)]
mod child_stall_tests;
/// cairn/4835: the parent-facing fact for a child whose one restart resume did
/// not take — which row shapes produce it, which must not, and that one episode
/// is one wake however many ticks and boots observe it.
#[cfg(test)]
mod child_unresumed_tests;
/// Tenet 1548: the dead-air clock through time: the sweep's re-settlement,
/// the backoff ladder while seated, the operator's one notice, and every
/// pause that holds it.
#[cfg(test)]
mod dead_air_tests;
/// cairn/8038, cairn/9130: a recipe node whose turn ends without its terminal
/// artifact is steered, steered again while it commits or is cut off up to a
/// cap, then marked idle without handoff with its parent told; self-suspended
/// or finished nodes are left alone.
#[cfg(any(test, feature = "test-utils"))]
pub mod handoff_followup_tests;
#[cfg(test)]
mod operator_command_handoff_tests;
#[cfg(test)]
mod watchdog_recovery_tests;

/// CAIRN-3104: the decide-and-record half of the crashed-resume digest-reseed
/// fallback, exercised against a migrated database. These cover what the pure
/// predicate cannot — that the widened `runs` query reads the right columns,
/// that the notice lands in the transcript, and that the per-session claim holds
/// across a duplicate finalize.
#[cfg(any(test, feature = "test-utils"))]
pub mod reseed_fallback_tests;

/// CAIRN-1582: a run that completes via the terminal-tool warm transition
/// (instead of `finalize_run`) must still carry the full completion contract —
/// wake a suspended delegated parent and signal the internal completion
/// broadcast. CAIRN-1576 routed terminal-tool completion through
/// `transition_to_warm_state`, and that path had dropped both, leaving batch
/// parents hung forever.
#[cfg(test)]
mod thread_task_completion_tests;
#[cfg(test)]
mod turn_end_tail_tests;
#[cfg(any(test, feature = "test-utils"))]
pub mod warm_completion_tests;

/// CAIRN-1882: the work-turn idle edge is the single creator of a review push.
/// These cover the canonical scenarios from `docs/attention-redesign.md`: a
/// reviewable work-turn idle pushes exactly one `review:{issue}` to each watcher
/// (never to the producing node), an idle with no reviewable output does not, and successive idles supersede to one
/// undelivered row.
#[cfg(test)]
mod review_push_tests;

/// The review-push fixtures core's tests share with the artifact-write tests
/// in cairn-mcp, which reach the review edge through the write handler.
#[cfg(any(test, feature = "test-utils"))]
pub mod review_push_testing {
    use super::evaluate_review_readiness;
    use crate::orchestrator::attention_push::list_pending;
    use crate::orchestrator::attention_push::Push;
    use crate::orchestrator::attention_push::Wake;
    use crate::orchestrator::Orchestrator;
    use crate::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::LocalDb;
    use cairn_core_base::storage::SearchIndex;
    use std::sync::Arc;

    pub const ISSUE_URI: &str = "cairn://p/prj/7";

    pub const REVIEW_KEY: &str = "review:cairn://p/prj/7";

    pub async fn test_db() -> LocalDb {
        cairn_core_base::storage::migrated_test_db("review-push.db").await
    }

    pub fn test_orchestrator(db: LocalDb) -> Orchestrator {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.keep();
        let config_dir = root.join("config");
        std::fs::create_dir_all(config_dir.join("agents")).unwrap();
        std::fs::create_dir_all(config_dir.join("recipes")).unwrap();
        let search_index = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
        let db_state = Arc::new(DbState::new(Arc::new(db), search_index));
        let services = Arc::new(TestServicesBuilder::new().build());
        OrchestratorBuilder::new(
            db_state,
            services,
            config_dir,
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    /// Producing builder node `j-prod` (issue `i-rev` / `cairn://p/prj/7`, exec
    /// seq 1) whose just-ended turn carries `start_reason`, a watcher job
    /// `j-watch` on its parent issue, and active subscriptions for BOTH so the producing
    /// node's self-exclusion is exercised. The watcher is mid-turn, so a push
    /// queues for that turn instead of resuming it and taking delivery.
    pub async fn seed(db: &LocalDb, start_reason: &str) {
        db.execute_script(format!(
                "
                INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
                INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                  VALUES('p-rev','w','Project','prj','/tmp/repo',1,1);
                INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
                  VALUES('i-rev','p-rev',7,'Rev','active','active','none',1,1),
                        ('i-watch-parent','p-rev',5,'Parent','active','active','none',1,1);
                INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
                  VALUES('e-rev','r','i-rev','p-rev','running',1,1);
                INSERT INTO jobs(id, execution_id, project_id, issue_id, status, uri_segment, node_name, branch, created_at, updated_at)
                  VALUES('j-prod','e-rev','p-rev','i-rev','complete','builder','builder','b',1,1);
                INSERT INTO jobs(id, project_id, issue_id, status, node_name, current_session_id, created_at, updated_at)
                  VALUES('j-watch','p-rev','i-watch-parent','running','watcher','s-watch',1,1);
                INSERT INTO sessions(id, job_id, backend, backend_id, status, sequence, created_at, updated_at)
                  VALUES('s-watch','j-watch','claude','claude-watch','open',1,1,1);
                INSERT INTO turns(id, session_id, job_id, sequence, state, start_reason, created_at, updated_at)
                  VALUES('t-watch','s-watch','j-watch',1,'running','initial',1,1);
                UPDATE jobs SET current_turn_id='t-watch' WHERE id='j-watch';
                UPDATE issues SET parent_issue_id='i-watch-parent', parent_job_id='j-watch' WHERE id='i-rev';
                INSERT INTO runs(id, project_id, job_id, issue_id, created_at, updated_at)
                  VALUES('r-prod','p-rev','j-prod','i-rev',1,1);
                INSERT INTO turns(id, session_id, job_id, sequence, state, start_reason, created_at, updated_at)
                  VALUES('t-prod','s-prod','j-prod',1,'complete','{start_reason}',1,1);
                INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, state, created_by, created_at, updated_at, one_shot)
                  VALUES('sub-watch','j-watch','issue','{ISSUE_URI}','active','agent',1,1,0);
                INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, state, created_by, created_at, updated_at, one_shot)
                  VALUES('sub-prod','j-prod','issue','{ISSUE_URI}','active','agent',1,1,0);
                "
            ))
            .await
            .unwrap();
    }

    pub async fn pending(orch: &Orchestrator, recipient: &str) -> Vec<Push> {
        list_pending(&orch.db.local, recipient).await.unwrap()
    }

    pub async fn has_reviewable_artifact(
        db: &LocalDb,
        project_key: &str,
        issue_number: i32,
        job_id: &str,
    ) -> Result<bool, String> {
        super::review_push::review_artifact_ref(db, project_key, issue_number, job_id)
            .await
            .map(|artifact| artifact.is_some())
    }

    pub async fn run_review_push(orch: &Orchestrator) {
        // Both trigger edges now run through the single readiness evaluator; this
        // helper models any semantic or recovery re-evaluation edge.
        evaluate_review_readiness(orch, "i-rev").await;
    }

    /// [`seed_reviewed_plan`] before any review of the plan exists.
    pub async fn seed_plan_under_parent() -> Orchestrator {
        let db = test_db().await;
        seed(&db, "initial").await;
        db.execute_script(
            "INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
               VALUES('i-parent','p-rev',6,'Parent','active','active','none',1,1);
             INSERT INTO jobs(id, project_id, issue_id, status, uri_segment, node_name,
                              current_session_id, created_at, updated_at)
               VALUES('j-coord','p-rev','i-parent','running','coordinator','coordinator',
                      's-coord',1,1);
             INSERT INTO sessions(id, job_id, backend, backend_id, status, sequence, created_at, updated_at)
               VALUES('s-coord','j-coord','claude','claude-coord','open',1,1,1);
             INSERT INTO runs(id, project_id, job_id, issue_id, session_id, created_at, updated_at)
               VALUES('r-coord','p-rev','j-coord','i-parent','s-coord',1,1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
               VALUES('t-coord','s-coord','r-coord','j-coord',1,'running','initial',1,1);
             UPDATE jobs SET current_turn_id = 't-coord' WHERE id = 'j-coord';
             UPDATE issues SET parent_issue_id = 'i-parent', parent_job_id = 'j-coord' WHERE id = 'i-rev';
             INSERT INTO artifacts
               (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed,
                created_at, updated_at, written_by_job_id)
               VALUES('a-plan-1','j-prod','plan',1,'{\"title\":\"Plan\",\"content\":\"Do it.\"}',1,
                      'plan',0,10,10,'j-prod');",
        )
        .await
        .unwrap();
        test_orchestrator(db)
    }

    /// The builder's turn that makes the change: started at 100, ended at 300.
    pub async fn builder_turn(orch: &Orchestrator) {
        orch.db
            .local
            .execute_script(
                "INSERT INTO turns(id, session_id, job_id, sequence, state, start_reason,
                                   created_at, started_at, ended_at, updated_at)
                   VALUES('t-prod-2','s-prod','j-prod',2,'complete','initial',100,100,300,300);",
            )
            .await
            .unwrap();
    }

    /// The builder's run sends the parent a steer direct at `at`, written as the
    /// send path writes it: the message, its recipient row, and the waking
    /// `direct:` push. Returns the push key.
    pub async fn builder_messages_parent(orch: &Orchestrator, id: &str, at: i64) -> String {
        orch.db
            .local
            .execute_script(format!(
                "INSERT INTO messages(id, channel_type, sender_run_id, sender_name, content,
                                      created_at, urgency, wake_cause)
                   VALUES('{id}','direct','r-prod','cairn://p/prj/7/1/builder',
                          'Revised the plan as asked; the PR body says what changed.',
                          {at},'steer','addressed');
                 INSERT INTO message_recipients(message_id, position, recipient_job_id, created_at, wake)
                   VALUES('{id}',0,'j-coord',{at},'wake');"
            ))
            .await
            .unwrap();
        let key = crate::orchestrator::attention_push::direct_push_key(id, None);
        crate::orchestrator::attention_push::push(
            &orch.db.local,
            "j-coord",
            "cairn://p/prj/7/1/builder",
            Wake::Wake,
            crate::orchestrator::attention_push::Boundary::Event,
            &key,
        )
        .await
        .unwrap();
        key
    }

    pub async fn waking_keys(orch: &Orchestrator, recipient: &str) -> Vec<String> {
        crate::orchestrator::attention_push::pending_waking_keys(&orch.db.local, recipient)
            .await
            .unwrap()
    }
}
