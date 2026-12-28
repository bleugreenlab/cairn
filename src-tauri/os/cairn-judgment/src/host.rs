use std::time::Instant;

use async_trait::async_trait;
use cairn_domain::decision::{Decision, DecisionFailure, MeasuredBy};
use cairn_models::interface::decide::DecideRequest;
use cairn_models::interface::retention::ZeroDataRetention;

#[derive(Debug, Clone, PartialEq)]
pub struct DecisionReply {
    pub decision: Decision,
    pub provider: String,
    pub model: String,
    pub measured_by: MeasuredBy,
    pub latency_ms: u64,
    pub zero_data_retention: Option<ZeroDataRetention>,
}

#[async_trait]
pub trait DecisionHost: Send + Sync {
    async fn decide(
        &self,
        request: DecideRequest,
        deadline: Instant,
        category: &str,
    ) -> Result<DecisionReply, DecisionFailure>;
}
