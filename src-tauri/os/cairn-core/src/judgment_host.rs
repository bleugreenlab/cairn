use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use cairn_judgment::token_forecast::{self, TokenForecaster};
use cairn_judgment::{DecisionHost, DecisionReply};
use cairn_models::interface::decide::DecideRequest;

use crate::models::decision::DecisionFailure;
use crate::orchestrator::{DecisionAccounting, DecisionBudget, Orchestrator};

pub(crate) struct JudgmentHost {
    orch: Orchestrator,
    accounting: Option<DecisionAccounting>,
}

impl JudgmentHost {
    // WHY: Accounting retains every model response, so a host that outlives its request must not share one.
    pub(crate) fn new(orch: &Orchestrator) -> Arc<Self> {
        Arc::new(Self {
            orch: orch.clone(),
            accounting: None,
        })
    }

    pub(crate) fn accounted(orch: &Orchestrator, accounting: DecisionAccounting) -> Arc<Self> {
        Arc::new(Self {
            orch: orch.clone(),
            accounting: Some(accounting),
        })
    }

    pub(crate) fn token_forecaster(self: Arc<Self>) -> Arc<dyn TokenForecaster> {
        let db = self.orch.db.local.clone();
        let clock = self.orch.services.clock.clone();
        token_forecast::production(self, db, clock)
    }
}

#[async_trait]
impl DecisionHost for JudgmentHost {
    async fn decide(
        &self,
        request: DecideRequest,
        deadline: Instant,
        category: &str,
    ) -> Result<DecisionReply, DecisionFailure> {
        let accounting = self.accounting.clone().unwrap_or_default();
        let outcome = self
            .orch
            .decide_named_bounded(
                None,
                request,
                DecisionBudget::new(deadline, category, accounting),
            )
            .await?;
        Ok(DecisionReply {
            decision: outcome.decision,
            provider: outcome.offer.provider,
            model: outcome.offer.model,
            measured_by: outcome.offer.measured_by,
            latency_ms: outcome.latency_ms,
            zero_data_retention: outcome.zero_data_retention,
        })
    }
}

#[cfg(feature = "test-utils")]
pub mod testing {
    use super::*;

    pub fn new(orch: &Orchestrator) -> Arc<dyn DecisionHost> {
        JudgmentHost::new(orch)
    }

    pub fn accounted(orch: &Orchestrator, accounting: DecisionAccounting) -> Arc<dyn DecisionHost> {
        JudgmentHost::accounted(orch, accounting)
    }

    pub fn keeps_responses(orch: &Orchestrator) -> bool {
        JudgmentHost::new(orch).accounting.is_some()
    }
}
