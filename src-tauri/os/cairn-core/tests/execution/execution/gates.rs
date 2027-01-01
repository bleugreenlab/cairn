mod ask_conditions;
mod authoring;
mod cancellation;
mod census;
mod pulse;
mod query;
mod resume_gate;
mod standing_tests;
mod sweep;
mod vocabulary;

pub(crate) async fn env(name: &str) -> cairn_core::execution::gates::sweep::testing::Env {
    let env = cairn_core::execution::gates::sweep::testing::env(name).await;
    crate::execution::arm(&env.orch);
    env
}
