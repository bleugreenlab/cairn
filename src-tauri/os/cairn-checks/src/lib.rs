pub mod base_attribution;
pub mod board;
pub mod cache;
pub mod cached_result_slimming;
pub mod cadence_rows;
pub mod check_evidence;
pub mod check_identity;
pub mod check_parsers;
pub mod check_placement;
pub mod compile_hold;
pub mod compile_hold_store;
pub mod contract;
pub mod corroboration;
pub mod failure;
pub mod host;
pub mod incident_attribution;
pub mod incident_evidence;
pub mod incident_signatures;
pub mod incident_sources;
pub mod inputs;
pub mod lane_breaker;
pub mod lane_snapshot;
pub mod late_write_checks;
pub mod lint_baseline;
pub mod main_ancestry;
pub mod main_bouts;
pub mod main_cadence;
pub mod main_report;
pub mod outcome;
pub mod platform_gaps;
pub mod render;
#[cfg(any(test, feature = "test-utils"))]
pub mod retry_probe;
pub mod run;
pub mod selection;
pub mod status;
pub mod verdict;
pub mod write_wave;

#[cfg(test)]
ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn install_test_identity() {
        cairn_checkenv::install_test_identity();
    }
}
