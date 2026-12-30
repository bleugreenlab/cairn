mod armed_merge;
#[path = "../../../cairn-core/tests/main/common/repo.rs"]
#[allow(dead_code)]
mod common;
#[path = "../../../cairn-core/tests/execution/execution/checks/handoff/fixture.rs"]
#[allow(dead_code)]
mod handoff_fixture;
mod handoff_lanes;
mod lane_projection;
mod pr_actions;
mod pr_actions_fixtures;

ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn install_pr_surface() {
        cairn_common::test_seal::seal_process();
        cairn_checkenv::install_test_identity();
        let mut ports = cairn_core::surface_testing::tripwires();
        ports.pr = std::sync::Arc::new(cairn_pr::PrHost);
        cairn_core::surface_testing::install_surface_ports(ports);
    }
}
