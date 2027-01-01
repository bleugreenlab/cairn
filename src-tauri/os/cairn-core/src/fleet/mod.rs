pub mod absence;
pub mod initialization;
pub mod leases;
#[doc(hidden)]
pub mod lift_drain;
mod management_host;
pub mod models;
#[doc(hidden)]
pub mod narrow_compile;
#[doc(hidden)]
pub mod object_mirrors;
#[doc(hidden)]
pub mod operator_act;
pub mod purpose;
pub mod residency;
mod run_batch_adapter;
pub mod self_update;
#[cfg(test)]
pub(crate) mod service_placement_testing;
pub mod unfenced;
pub mod unreturned;

pub use operator_act::OperatorActFleetExt;
pub(crate) use operator_act::OperatorActFleetInternal;
#[doc(hidden)]
pub use purpose::PurposeFleetInternal2;
#[doc(hidden)]
pub use run_batch_adapter::serialize_process_batch;
pub use run_batch_adapter::submit_run_batch;

pub(crate) fn resolution_cancel_cause(
    resolution: crate::transitions::Resolution,
) -> cairn_fleet::execution_lifetime::CancelCause {
    use crate::transitions::Resolution;
    use cairn_fleet::execution_lifetime::CancelCause;
    match resolution {
        Resolution::Merged => CancelCause::IssueMerged,
        Resolution::Closed => CancelCause::IssueClosed,
        Resolution::Done => CancelCause::IssueDone,
    }
}

#[doc(hidden)]
pub fn republish_run_request_facts(change: cairn_fleet::host::FleetFactsChange<'_>) {
    use crate::operator_requests::republish::{signal, FactsInput};
    use cairn_fleet::host::FleetFactsChange;
    signal(match change {
        FleetFactsChange::Executor(id) => FactsInput::Executor(id.to_owned()),
        FleetFactsChange::Drains => FactsInput::Drains,
    });
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn open_test_fleet() -> cairn_fleet::Fleet {
    use cairn_fleet::handle::CoreFleetInternal as _;
    std::sync::Arc::new(cairn_fleet::runtime::FleetRuntime::default().open_admission_for_test())
        .with_facts_observer(republish_run_request_facts)
}

// WHY: test modules keep their pre-split names, because the per-test outcome ledger and open
// incidents key tests by full module path.
