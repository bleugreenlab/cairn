use std::time::Instant;

use async_trait::async_trait;
use cairn_models::interface::retention::Requirements;
use serde_json::{json, Value};

use super::question::{decision_questions, expected_score, question_names};
use super::{
    AnswerError, AnswerInput, AnswerProvenance, ScoreAnswer, ScoreAnswerer, ANSWERER_VERSION,
    DECIDE_MODEL, DECIDE_PROVIDER,
};
use crate::models::decision::DecisionFailure;
use crate::models::decision::{Decision, DecisionAnswer};
use crate::orchestrator::{DecideRequest, Orchestrator};

// WHY: Calibration is valid only for the model used to fit it.
#[doc(hidden)]
pub fn fast_zdr_request(
    input: String,
    questions: Vec<crate::models::decision::DecisionQuestion>,
) -> DecideRequest {
    DecideRequest {
        model: Some(DECIDE_MODEL.into()),
        provider: Some(DECIDE_PROVIDER.into()),
        input,
        questions,
        requirements: Requirements::zero_data_retention(),
        segments: Vec::new(),
        segment_codec: None,
        segment_frame: None,
        images: Vec::new(),
        adapter: None,
    }
}
pub struct DecideAnswerer {
    orch: Orchestrator,
    accounting: crate::orchestrator::DecisionAccounting,
}

impl DecideAnswerer {
    pub fn new(orch: Orchestrator) -> Self {
        Self {
            orch,
            accounting: Default::default(),
        }
    }
    pub(crate) fn with_accounting(
        orch: Orchestrator,
        accounting: crate::orchestrator::DecisionAccounting,
    ) -> Self {
        Self { orch, accounting }
    }
}

#[async_trait]
impl ScoreAnswerer for DecideAnswerer {
    fn version(&self) -> &str {
        ANSWERER_VERSION
    }

    async fn answer(
        &self,
        input: &AnswerInput,
        deadline: Instant,
    ) -> Result<ScoreAnswer, AnswerError> {
        let request = fast_zdr_request(input.rendered.clone(), decision_questions());
        let outcome = self
            .orch
            .decide_named_bounded(
                None,
                request,
                crate::orchestrator::DecisionBudget::new(
                    deadline,
                    "forecast",
                    self.accounting.clone(),
                ),
            )
            .await
            .map_err(|failure| match failure {
                DecisionFailure::Unanswerable(text) => AnswerError::Unanswerable(text),
                DecisionFailure::Failed(text) => AnswerError::Failed(text),
            })?;
        let Some(zdr) = outcome.zero_data_retention.as_ref() else {
            return Err(AnswerError::Unanswerable(
                "the decide reply did not say how zero data retention was kept".to_string(),
            ));
        };
        let zdr_satisfied_by = serde_json::to_value(zdr.satisfied_by)
            .ok()
            .and_then(|value| value.as_str().map(str::to_string))
            .unwrap_or_else(|| format!("{:?}", zdr.satisfied_by));
        score_answer(
            &outcome.decision,
            AnswerProvenance {
                model: outcome.offer.model.clone(),
                provider: outcome.offer.provider.clone(),
                measured_by: outcome.offer.measured_by.as_str().to_string(),
                zdr_satisfied_by,
                cost_usd: outcome.decision.cost_usd(),
                latency_ms: outcome.latency_ms,
            },
        )
    }
}

pub fn score_answer(
    decision: &Decision,
    provenance: AnswerProvenance,
) -> Result<ScoreAnswer, AnswerError> {
    let refused = |reason: String| AnswerError::Refused {
        reason,
        cost_usd: provenance.cost_usd,
    };
    let mut expected = Vec::new();
    let mut distributions = serde_json::Map::new();
    for name in question_names() {
        match decision.answer(name) {
            Some(DecisionAnswer::Score { probabilities, .. }) => {
                let Some(value) = expected_score(probabilities) else {
                    return Err(refused(format!(
                        "{name} came back with no level probabilities"
                    )));
                };
                expected.push(value);
                distributions.insert(
                    name.to_string(),
                    serde_json::to_value(probabilities).unwrap_or(Value::Null),
                );
            }
            Some(DecisionAnswer::Refusal { reason, .. }) => {
                return Err(refused(format!(
                    "{name} was refused: {}",
                    reason.as_deref().unwrap_or("no reason given")
                )));
            }
            Some(_) => {
                return Err(refused(format!("{name} was not answered as a score")));
            }
            None => {
                return Err(refused(format!("{name} was not answered")));
            }
        }
    }
    let [effort, scope] = expected[..] else {
        return Err(refused(
            "the questions are not effort and scope".to_string(),
        ));
    };
    Ok(ScoreAnswer {
        effort,
        scope,
        score: (effort + scope) / 2.0,
        distributions: json!(distributions),
        provenance,
    })
}
