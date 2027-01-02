#[path = "../../../cairn-core/tests/domains/common.rs"]
mod common;

mod backup;
mod installation_move_approval;
mod teardown;

ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn seal_test_process() {
        cairn_common::test_seal::seal_process();
        cairn_checkenv::install_test_identity();
        if let Some(code) = cairn_core_base::backup::compact_helper::dispatch() {
            std::process::exit(code);
        }
    }
}
