#[path = "../../../cairn-core/tests/domains/common.rs"]
mod common;
mod decision;
mod dispatcher;
mod feedback;
mod lifecycle;
mod provenance;
mod rebuild_wakes;
mod relay;
#[path = "../../../cairn-core/tests/orchestrator/wakes_fixtures.rs"]
#[allow(dead_code)]
mod wakes_fixtures;
mod worker;

ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn seal_test_process() {
        cairn_common::test_seal::seal_process();
        cairn_checkenv::install_test_identity();
    }
}
