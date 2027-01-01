mod handoff_tests;
mod tests;

use cairn_core::internal::fleet::republish_run_request_facts;
use cairn_fleet::runtime::FleetRuntime;
use cairn_fleet::Fleet;
use std::sync::Arc;

fn open_test_fleet() -> Fleet {
    let fleet = Arc::new(FleetRuntime::default().open_admission_for_test());
    fleet.install_facts_observer(republish_run_request_facts);
    fleet
}
