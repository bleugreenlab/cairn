pub mod decision;
pub mod dispatcher;
pub mod feedback;
#[doc(hidden)]
pub mod lifecycle;
pub mod posts;
mod references;
pub mod worker;

pub use dispatcher::{
    test_definition, LoggedEvent, RouteContext, RouteTestResult, EVENT_PLACEHOLDER,
};
#[cfg(any(test, feature = "test-utils"))]
pub use dispatcher::{HANGING_RESPONSE, HANG_AFTER_DELIVERY};
pub use lifecycle::{mint_attention, spawn_attention_minter};
pub use references::validate_references;
pub use worker::{
    addressed_via, event_uri, explain_thread_triggers, fact_row_uri, project_key,
    spawn_fact_log_worker,
};
#[cfg(any(test, feature = "test-utils"))]
pub use worker::{drain_fact_log, drain_fact_log_within};

#[cfg(test)]
ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn install_test_identity() {
        cairn_common::test_seal::seal_process();
        cairn_checkenv::install_test_identity();
    }
}
