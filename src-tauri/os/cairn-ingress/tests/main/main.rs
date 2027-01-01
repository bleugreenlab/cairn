#[path = "../../../cairn-core/tests/domains/common.rs"]
mod common;
mod consume;

ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn seal_test_process() {
        cairn_common::test_seal::seal_process();
        cairn_checkenv::install_test_identity();
    }
}
