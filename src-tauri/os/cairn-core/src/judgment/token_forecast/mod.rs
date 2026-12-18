pub mod answerer;
pub mod applicability;
pub mod backfill;
pub mod calibration;
pub mod contract;
pub mod fit;
pub mod population;
pub mod question;
pub mod store;
pub mod worker;

#[cfg(test)]
mod tests;

use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;

use self::applicability::Applicability;
use self::calibration::Calibration;
use self::contract::{
    AnswererProvenance, ApplicabilityFlags, Forecast, ForecastOutcome, ForecastParts,
    ForecastRequest, UnavailableReason, ANSWERER_KIND_DECIDE_SCORE,
};
use self::store::{LabelRecord, LabelSource, LabelStatus, TextSource};
use crate::orchestrator::Orchestrator;

// WHY: Model or answerer changes need a new version so they cannot reuse an incompatible calibration.
pub const ANSWERER_VERSION: &str = "decide_score.jev-1.14.v1";
pub const DECIDE_MODEL: &str = "typesafe/jev-1.14";
pub const DECIDE_PROVIDER: &str = "openrouter";

#[async_trait]
pub trait TokenForecaster: Send + Sync {
    async fn forecast(&self, request: ForecastRequest) -> ForecastOutcome;
}

#[derive(Debug, Clone, PartialEq)]
pub struct AnswerInput {
    pub text: String,
    pub rendered: String,
}

impl AnswerInput {
    pub fn new(scrubbed_text: String) -> Self {
        Self {
            rendered: question::render_input(&scrubbed_text),
            text: scrubbed_text,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ScoreAnswer {
    pub effort: f64,
    pub scope: f64,
    pub score: f64,
    pub distributions: serde_json::Value,
    pub provenance: AnswerProvenance,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AnswerProvenance {
    pub model: String,
    pub provider: String,
    pub measured_by: String,
    pub zdr_satisfied_by: String,
    pub cost_usd: Option<f64>,
    pub latency_ms: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub enum AnswerError {
    Failed(String),
    Unanswerable(String),
    Refused {
        reason: String,
        cost_usd: Option<f64>,
    },
}

#[async_trait]
pub trait ScoreAnswerer: Send + Sync {
    fn version(&self) -> &str;
    async fn answer(
        &self,
        input: &AnswerInput,
        deadline: Instant,
    ) -> Result<ScoreAnswer, AnswerError>;
}

#[async_trait]
pub trait ForecastStore: Send + Sync {
    async fn active_calibration(
        &self,
        answerer_version: &str,
        question_version: &str,
    ) -> Result<Option<Calibration>, String>;
    async fn record_label(&self, label: LabelRecord) -> Result<(), String>;
}

pub fn input_hash(
    rendered: &str,
    question_version: &str,
    maker: &str,
    model: Option<&str>,
    recipe: Option<&str>,
    role: Option<&str>,
) -> String {
    let parts = serde_json::json!([rendered, question_version, maker, model, recipe, role]);
    question::sha256_hex(&parts.to_string())
}

pub struct DecideScoreForecaster {
    answerer: Arc<dyn ScoreAnswerer>,
    store: Arc<dyn ForecastStore>,
}

impl DecideScoreForecaster {
    pub fn new(answerer: Arc<dyn ScoreAnswerer>, store: Arc<dyn ForecastStore>) -> Self {
        Self { answerer, store }
    }
}

#[async_trait]
impl TokenForecaster for DecideScoreForecaster {
    async fn forecast(&self, request: ForecastRequest) -> ForecastOutcome {
        use UnavailableReason::*;
        let maker = match applicability::check(&request) {
            Applicability::Applies { maker } => maker,
            Applicability::NotApplicable(refusal) => {
                return ForecastOutcome::NotApplicable(refusal)
            }
        };
        let text = match question::scrubbed_filing_text(&request.title, &request.description) {
            Ok(text) => text,
            Err(refused) => {
                return ForecastOutcome::unavailable(ScrubUnavailable, refused.to_string())
            }
        };
        let remaining = request.deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return ForecastOutcome::unavailable(DeadlineExceeded, "the deadline had passed");
        }
        match tokio::time::timeout(remaining, self.calibrated_answer(&request, maker, text)).await {
            Ok(outcome) => outcome,
            Err(_) => ForecastOutcome::unavailable(
                DeadlineExceeded,
                format!("no forecast within {} ms", remaining.as_millis()),
            ),
        }
    }
}

impl DecideScoreForecaster {
    async fn calibrated_answer(
        &self,
        request: &ForecastRequest,
        maker: String,
        text: String,
    ) -> ForecastOutcome {
        use UnavailableReason::*;
        let answerer_version = self.answerer.version().to_string();
        let question_version = question::question_version();
        // WHY: Without an active calibration, a paid answer cannot produce a forecast.
        let calibration = match self
            .store
            .active_calibration(&answerer_version, question_version)
            .await
        {
            Ok(Some(calibration)) => calibration,
            Ok(None) => {
                return ForecastOutcome::unavailable(
                    NoActiveCalibration,
                    format!(
                        "no calibration is active for answerer {answerer_version}, questions {question_version}"
                    ),
                )
            }
            Err(error) => return ForecastOutcome::unavailable(NoActiveCalibration, error),
        };
        let input = AnswerInput::new(text);
        let input_hash = input_hash(
            &input.rendered,
            question_version,
            &maker,
            request.filing_model.as_deref(),
            request.recipe.as_deref(),
            request.first_step_role.as_deref(),
        );
        let answer = match self.answerer.answer(&input, request.deadline).await {
            Err(AnswerError::Failed(error)) => {
                return ForecastOutcome::unavailable(AnswererFailed, error)
            }
            Err(AnswerError::Unanswerable(error)) => {
                return ForecastOutcome::unavailable(AnswererUnanswerable, error)
            }
            Err(AnswerError::Refused { reason, .. }) => {
                return ForecastOutcome::unavailable(Refused, reason)
            }
            Ok(answer) => answer,
        };
        let label = LabelRecord {
            issue_id: request.issue.id.clone(),
            answerer_version: answerer_version.clone(),
            question_version: question_version.to_string(),
            status: LabelStatus::Labelled,
            skip_reason: None,
            answer: Some(answer.clone()),
            text_hash: Some(question::sha256_hex(&input.text)),
            text_source: Some(TextSource::Filing),
            filing_maker: Some(maker.clone()),
            filing_maker_method: Some("filing".to_string()),
            source: LabelSource::Filing,
        };
        // WHY: Persist the paid label without holding up the filing path.
        let store = self.store.clone();
        let uri = request.issue.uri.clone();
        cairn_common::task::spawn(async move {
            if let Err(error) = store.record_label(label).await {
                log::warn!("token forecast: the label for {uri} was not stored: {error}");
            }
        });
        available(&calibration, &answer, &answerer_version, input_hash)
    }
}

fn available(
    calibration: &Calibration,
    answer: &ScoreAnswer,
    answerer_version: &str,
    input_hash: String,
) -> ForecastOutcome {
    let Some(looked) = calibration.lookup(answer.score) else {
        return ForecastOutcome::unavailable(
            UnavailableReason::NoActiveCalibration,
            format!(
                "calibration {} has no bin for score {}",
                calibration.version, answer.score
            ),
        );
    };
    let parts = ForecastParts {
        answerer: AnswererProvenance {
            kind: ANSWERER_KIND_DECIDE_SCORE.to_string(),
            version: answerer_version.to_string(),
            model: answer.provenance.model.clone(),
            provider: answer.provenance.provider.clone(),
            question_version: calibration.question_version.clone(),
            measured_by: answer.provenance.measured_by.clone(),
            zdr_satisfied_by: answer.provenance.zdr_satisfied_by.clone(),
            cost_usd: answer.provenance.cost_usd,
            latency_ms: answer.provenance.latency_ms,
        },
        calibration: calibration.provenance(),
        flags: ApplicabilityFlags {
            p90_soft: looked.soft_basis.is_some(),
            p90_soft_basis: looked.soft_basis,
        },
        input_hash,
    };
    match Forecast::from_ln(looked.quantiles[0], looked.quantiles[2], parts) {
        Ok(forecast) => ForecastOutcome::Available(Box::new(forecast)),
        Err(error) => ForecastOutcome::unavailable(
            UnavailableReason::NoActiveCalibration,
            format!(
                "calibration {} gave no valid forecast: {error}",
                calibration.version
            ),
        ),
    }
}

pub(crate) fn production(orch: &Orchestrator) -> Arc<dyn TokenForecaster> {
    production_with_accounting(orch, Default::default())
}

pub(crate) fn production_with_accounting(
    orch: &Orchestrator,
    accounting: crate::orchestrator::DecisionAccounting,
) -> Arc<dyn TokenForecaster> {
    Arc::new(DecideScoreForecaster::new(
        Arc::new(answerer::DecideAnswerer::with_accounting(
            orch.clone(),
            accounting,
        )),
        Arc::new(store::DbForecastStore::new(
            orch.db.local.clone(),
            orch.services.clock.clone(),
        )),
    ))
}
