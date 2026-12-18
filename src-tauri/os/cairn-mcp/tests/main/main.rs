//! Integration coverage requiring the callback host but not resources or PR actions.

#[allow(dead_code)]
#[path = "../../../cairn-core/tests/main/common/repo.rs"]
mod repo;
mod resolution_backoff;
#[path = "../../../cairn-core/tests/main/common/runner.rs"]
mod runner;
mod watch_attention;
#[path = "../../../cairn-core/tests/main/watch_attention_fixtures.rs"]
mod watch_attention_fixtures;

ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn install_callback_host() {
        cairn_common::test_seal::seal_process();
        cairn_checkenv::install_test_identity();
        let mut ports = cairn_core::surface_testing::tripwires();
        ports.callbacks = std::sync::Arc::new(cairn_mcp::CallbackHost);
        cairn_core::surface_testing::install_surface_ports(ports);
    }
}
