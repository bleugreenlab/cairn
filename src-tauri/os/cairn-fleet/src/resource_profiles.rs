mod charge;
mod duration;
mod identity;
mod observation;
mod process_demand;
mod process_peak;
mod reservation;
mod stated_admission;
#[cfg(any(test, feature = "test-utils"))]
mod testing;
#[cfg(test)]
mod tests;

pub use crate::process_evidence::{
    KillAdmission, MachineAdmission, ProcessDemand, ProcessEvidence, SlotTree, SoloOomEvidence,
    SuiteKill, SuiteKills,
};
pub use cairn_common::executor_protocol::memory_reservation_cap;
pub use charge::{
    narrow_remeasurement_charge, stamp_measured_reservation, ResolvedResourceProfile,
};
pub use duration::{
    contention_prior, duration_prior, learned_expectation, resolve_contention, resolve_duration,
    stall_penalty_ms, teaches_baseline, unmeasured_duration, HOST_STALL_PRICED_CEILING_MILLIS,
};
pub(crate) use identity::test_phase_key;
pub use identity::{
    ad_hoc_identity, learned_as, learning_identity, narrow_class_suite_key, narrow_identity,
    stated_identity, suite_key,
};
pub use observation::{
    forget_kills_on, observe_completed, observe_memory_kill, observe_suite, observe_suite_kill,
    observe_suite_with_budget, slot_sample, CompletionKind, SlotSample,
    RESIDENT_KILL_LEARNING_HORIZON_MS,
};
pub use process_demand::resolve_process_demand;
pub use process_peak::{source_committed_at, CompletedSource, PEAK_SUPERSEDED_AFTER};
pub use reservation::{
    cold_start_prior, declared_rationale, resolve_reservation, DurationContext, FleetEvidence,
};
pub use stated_admission::{
    admission_feedback, alone_waited_ms, stated_floor_rejection, StatedBatchAdmission,
};
#[cfg(any(test, feature = "test-utils"))]
pub use testing::{oom_killed_for_test, record_completion_for_test, seed_memory_profile_for_test};

#[derive(Clone, Debug)]
pub struct ProfileContext {
    pub executor_class: String,
    pub os: String,
    pub arch: String,
    pub toolchain_fingerprint: String,
}

impl ProfileContext {
    fn lookup_key(&self) -> String {
        format!(
            "{}\u{1e}{}\u{1e}{}\u{1e}{}",
            self.executor_class, self.os, self.arch, self.toolchain_fingerprint
        )
    }

    pub fn describe(&self) -> String {
        let toolchains = self.toolchain_fingerprint.replace('\u{1f}', ", ");
        format!(
            "{} on {}/{} with toolchains [{toolchains}]",
            self.executor_class, self.os, self.arch
        )
    }
}
