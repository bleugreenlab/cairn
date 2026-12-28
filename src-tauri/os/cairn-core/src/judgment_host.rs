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

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use cairn_models::interface::retention::Requirements;

    use super::*;
    use crate::backends::retention::fixtures::zdr_list;
    use crate::orchestrator::decide_fixtures::{jev, openrouter_decisions};

    fn soon() -> Instant {
        Instant::now() + Duration::from_secs(5)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_reply_carries_the_offer_and_retention_evidence_and_bills_the_shared_accounting() {
        let (mut orch, _) = openrouter_decisions().await;
        zdr_list(
            &mut orch,
            &[("typesafe/jev-1.14", "TypeSafe", "typesafe", false)],
        );
        let request = jev(Requirements::zero_data_retention());
        let direct = orch
            .decide_named_bounded(
                None,
                request.clone(),
                DecisionBudget::new(soon(), "direct", DecisionAccounting::default()),
            )
            .await
            .unwrap();

        let accounting = DecisionAccounting::default();
        let reply = JudgmentHost::accounted(&orch, accounting.clone())
            .decide(request.clone(), soon(), "forecast")
            .await
            .unwrap();

        assert_eq!(reply.decision, direct.decision);
        assert_eq!(reply.provider, direct.offer.provider);
        assert_eq!(reply.model, direct.offer.model);
        assert_eq!(reply.measured_by, direct.offer.measured_by);
        assert!(reply.zero_data_retention.is_some());
        assert_eq!(reply.zero_data_retention, direct.zero_data_retention);
        let categories = |accounting: &DecisionAccounting| -> Vec<String> {
            accounting
                .snapshot()
                .into_iter()
                .map(|record| record.category)
                .collect()
        };
        assert_eq!(categories(&accounting), ["forecast"]);

        let ordinary = JudgmentHost::new(&orch);
        ordinary
            .decide(request, soon(), "check_in_risk")
            .await
            .unwrap();
        assert!(
            ordinary.accounting.is_none(),
            "a long-lived host keeps no responses"
        );
        assert_eq!(categories(&accounting), ["forecast"]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn refusals_and_failures_reach_judgment_as_themselves() {
        let (orch, _) = openrouter_decisions().await;
        let host = JudgmentHost::new(&orch);
        let unserved = DecideRequest {
            model: Some("openrouter/no/such-model".into()),
            ..jev(Requirements::default())
        };
        assert!(matches!(
            host.decide(unserved, soon(), "forecast").await,
            Err(DecisionFailure::Unanswerable(_))
        ));
        assert!(matches!(
            host.decide(jev(Requirements::default()), Instant::now(), "forecast")
                .await,
            Err(DecisionFailure::Failed(_))
        ));
    }
}
