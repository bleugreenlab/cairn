mod access;
mod attribution;
mod brakes;
mod cells;
mod drain;
mod fences;
mod fleet;
mod gpus;
mod kills;
mod lease;
mod machine;
mod memory;
mod placement;
mod placement_journal;
pub(crate) mod projection;
mod reach;
mod remote;
mod runner;
mod running;
mod storage;
mod supervision;
mod text;
mod toolchains;
pub(crate) mod unfenced;
mod updates;

#[cfg(test)]
mod blocked_question_tests;
#[cfg(test)]
mod rationale_tests;
#[cfg(test)]
mod runner_scratch_tests;
#[cfg(test)]
mod running_now_tests;
#[cfg(test)]
mod shared_standing_tests;
#[cfg(test)]
mod storage_section_tests;
#[cfg(test)]
mod storage_verdict_tests;
#[cfg(test)]
mod supervision_tests;
#[cfg(test)]
pub(crate) mod tests;

pub(crate) use attribution::running_attributions;
pub(crate) use drain::render_drain_initialization;
pub(crate) use fleet::{
    frame_as_publisher, render_colocated_off, render_fleet, render_held_lanes,
    render_host_publisher, render_project_requirements, unknown_executor,
};
pub(crate) use kills::recorded_suite_kills;
pub(crate) use lease::{render_lease, render_lease_json, render_lease_line};
pub(crate) use machine::render_executor_with_kills;
pub(crate) use memory::{render_host_memory_groups, render_memory_diagnostic, render_room_line};
pub(crate) use placement::render_placements;
pub(crate) use placement_journal::read_placement;
pub(crate) use remote::{
    render_attach_log, render_enrolled_remote, render_enrollment, render_node_operation,
    retirement_lines,
};
pub(crate) use runner::{
    render_blocked_questions, render_compile_cache_fitness, render_listener_identity,
    render_placement_work, render_runner_events, render_runner_pipe_floor, render_runner_scratch,
    render_session_admission,
};
pub(crate) use storage::{render_executor_storage, render_pending_build_root};
pub(crate) use supervision::render_colocated_supervision;
pub(crate) use toolchains::ProjectRustPin;
