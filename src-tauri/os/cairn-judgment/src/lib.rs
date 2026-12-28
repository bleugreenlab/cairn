pub mod check_in_risk;
mod host;
pub mod token_forecast;

pub use host::{DecisionHost, DecisionReply};

#[cfg(test)]
ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn seal_test_process() {
        cairn_common::test_seal::seal_process();
        cairn_checkenv::install_test_identity();
    }
}
