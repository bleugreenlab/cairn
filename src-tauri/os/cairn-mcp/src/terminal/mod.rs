mod create;
mod finalize;
mod recovery;
mod restart;
mod session;
mod spawn;
mod target;
mod wakes;

#[cfg(test)]
mod capture_tests;
#[cfg(test)]
mod deletion_tests;
#[cfg(test)]
mod delivery_predicate_tests;
#[cfg(test)]
mod exit_wakes_tests;
#[cfg(test)]
mod failed_restart_tests;
#[cfg(test)]
mod fake_executor_tests;
#[cfg(test)]
mod fixtures_tests;
#[cfg(test)]
mod liveness_tests;
#[cfg(test)]
mod ownership_tests;
#[cfg(test)]
mod readopt_tests;
#[cfg(test)]
mod recovery_settle_tests;
#[cfg(test)]
mod release_keeps_terminal_tests;
#[cfg(test)]
mod spawn_lifecycle_tests;
#[cfg(test)]
mod spawn_policy_tests;
#[cfg(test)]
mod target_resolution_tests;
#[cfg(any(test, feature = "test-utils"))]
pub mod terminal_testing;

pub use create::{
    create_terminal_from_resource, run_less_terminal_for_session, AgentTerminalCreatedPayload,
    RunLessTerminal, TerminalPlacement,
};
pub use finalize::{finalize_exited_terminal_capture, PtyExitPayload};
pub use recovery::{restart_residency_terminals, RestartPolicy};
pub use session::{
    append_terminal_input, delete_terminal_by_resource, stop_terminal_by_session,
    stop_terminal_for_resolution,
};
pub use wakes::{
    subscribe_terminal_exit_wake_once, subscribe_terminal_output_wake_once, TerminalWakeSpec,
    TerminalWakeSubscriptionOutcome,
};

pub(crate) use create::create_interactive_terminal_from_resource;
pub(crate) use finalize::settle_lost_terminal;
pub(crate) use recovery::settle_recovering_terminal;
pub(crate) use session::{
    deliver_terminal_input, release_terminal_by_session, remove_exited_terminal,
    resize_terminal_by_session,
};
pub(crate) use target::{
    terminal_resource_for_cwd, terminal_resource_for_job, terminal_resource_for_project,
};
pub(crate) use wakes::reconcile_exited_terminal_wakes;
