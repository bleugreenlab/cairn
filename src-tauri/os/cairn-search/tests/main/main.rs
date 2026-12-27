ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn seal_test_process() {
        cairn_common::test_seal::seal_process();
        cairn_checkenv::install_test_identity();
    }
}

mod search;
mod web_providers;

#[cfg(unix)]
// WHY: Both suites exercise the same trusted project and recorded origin fixture.
#[path = "../../../cairn-core/tests/domains/projects/library_trust/tests/fixture.rs"]
mod fixture;
#[cfg(unix)]
mod recorded;
