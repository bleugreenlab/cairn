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
mod child_attention;
mod child_stall;
mod child_unhanded;
mod child_unresumed;
pub mod common;
mod finalize;
mod process_lifetime;
#[cfg(test)]
mod process_lifetime_tests;
mod review_push;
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
pub use finalize::{fail_run, finalize_run, transition_to_warm_state, warm_provider_held_run};
pub use finalize::{
    finalize_owned_completion, finalize_run_for_operator_compact, finalize_run_for_recovery,
    interrupt_run_for_provider_depletion, record_run_cause_if_active, record_run_failure_if_active,
    release_and_stop_process, release_owned_completion, transition_owned_completion_to_warm,
    LAUNCH_ATTACH_FAILED_EXIT_REASON,
};
#[cfg(test)]
pub(crate) use process_lifetime::RetireCause;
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
pub(crate) use stop::finish_resolution_response;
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
    HostShutdownStops, ParkSlots, StopOrigin, TerminalPolicy, RUNNER_SHUTDOWN_EXIT_REASON,
    SUSPEND_HANDOFF_GRACE,
};
#[cfg(test)]
pub(crate) use unanswered_calls::{
    lost_call_answer, pending_tool_result_ids, process_end_opening, CallEffect, LedgerRow, Loss,
    LostCallAnswer, RECORDED_CALLS_SQL,
};
pub(crate) use unanswered_calls::{
    lost_calls_note, open_call_names, set_aside_calls_open_at_turn_end,
    settle_calls_cut_off_by_process_end, settle_late_set_aside, settle_unanswered_calls,
    InterruptCause, HOST_RESTART_REASON, PROCESS_LOST_REASON, TURN_ENDED_REASON,
    USER_STOP_AFTER_WRITE_EFFECT_REASON, USER_STOP_REASON,
};
pub(crate) use unowned_running::{render_unowned_push_body, sweep_unowned_running};
#[cfg(test)]
pub(crate) use unowned_running::{sweep_unowned_running_in, UNOWNED_OWED_SECS};
#[cfg(test)]
pub(crate) use watchdog_notice::{deliver_owed_filer_notices, deliver_owed_filer_notices_at};
pub(crate) use watchdog_recovery::notify_watchdog_successor_started;
pub(crate) use watchdog_recovery::sweep_give_up_notices;
pub(crate) use watchdog_recovery::{
    hand_over_dead_recovery_claims, record_late_callback, sweep_missing_callbacks,
    sweep_stranded_watchdog_jobs, STRANDED_WATCHDOG_LEASE_SQL,
};
pub(crate) use watchdog_recovery::{
    recover_provider_watchdog, recover_provider_watchdog_at_deadline, ProviderWatchdogRecovery,
    ALREADY_TERMINAL_RECONCILED_REASON,
};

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
/// cairn/8038: a recipe node whose turn ends without its terminal artifact is
/// steered once, then marked idle without handoff with its parent told, and
/// self-suspended or finished nodes are left alone.
#[cfg(any(test, feature = "test-utils"))]
pub mod handoff_followup_tests;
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
