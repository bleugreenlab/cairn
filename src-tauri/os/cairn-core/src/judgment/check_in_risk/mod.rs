//! Merge Queue Phase 1 (`judgment`, tenet #1547): shadow Check-In risk
//! evaluation, crate/file localization, symbol-delta ledger, counterfactual
//! outcome attachment, and structural coupling helper.
//!
//! Strict Phase 1 guardrails:
//! - `shadow_only` is always `true`.
//! - `evaluate_check_in` inserts `pending` synchronously, spawns the background
//!   Arm-0 + Rep S worker, and returns `RiskRecordId` immediately (never blocks
//!   Check-In or fails Check-In if a model endpoint is unreachable).
//! - Never refuses `create-pr`, never wakes builders on a probabilistic score
//!   (tenet #1545), and never waives or skips any real check (tenet #1547).

pub mod calibrator;
pub mod coupling;
pub mod scorer;
pub mod snapshot;

use std::path::PathBuf;
use std::sync::Arc;

use cairn_config::settings::{load_judgment_settings, CheckInRiskSettings};
use cairn_db::storage::check_in_risk as db_store;
use cairn_db::storage::{DbError, LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_symbols::symbols::rust_arm0::{Arm0Config, PREPARER_VERSION};
use thiserror::Error;
use tokio::sync::watch;

pub use cairn_db::storage::check_in_risk::{
    CheckInEvalMeta, CheckInEvalStatus, CheckInRiskCalibratorRow, CheckInRiskEvaluationRow,
    CheckInRiskKey, CheckInRiskOutcomeRow, NonTrainingReason, OutcomeAttachDisposition,
    OutcomeTarget, OutcomeWitnessKind, RiskRecordId, VerifiedOutcome,
};
pub use cairn_symbols::symbols::rust_arm0::{
    Arm0Finding, CheckInSymbolDelta, FindingCategory, ModifiedApiSymbol,
};
pub use calibrator::{
    CalibratedScores, CalibratorFeatures, CalibratorModelSpec, DataDrivenJointCalibrator,
    JointCalibrator, JointCalibratorSpec, UncalibratedCalibrator, UNCALIBRATED_VERSION,
};
pub use coupling::{
    compute_structural_coupling, compute_structural_coupling_for_records, ApiCouplingHit,
    CouplingValidity, StructuralCoupling,
};
pub use scorer::{
    build_rep_s_decide_request, group_units_by_prefix, parse_decide_outcome,
    rep_s_decision_questions, select_units_for_scoring, CheckInRiskScorer, DecideRepSScorer,
    LocalizedCrate, LocalizedFile, PatchScoreReport, UnitScore,
};

const DEFAULT_ANSWERER_MODEL: &str = "openrouter/liquid/d1.3-ultra";

#[derive(Debug, Error)]
pub enum CheckInRiskError {
    #[error("database error: {0}")]
    Db(#[from] DbError),
    #[error("check-in risk record not found: {}", .0.0)]
    RecordNotFound(RiskRecordId),
    #[error("symbol delta not yet recorded for risk record: {}", .0.0)]
    MissingSymbolDelta(RiskRecordId),
    #[error("invalid persisted symbol delta: {0}")]
    InvalidSymbolDelta(String),
    #[error("no evaluation record exists for outcome target")]
    OutcomeTargetNotFound,
}

/// Build the deterministic canonical `evaluator_profile_id` from active
/// preparer, answerer model, scoring mode, and calibrator version.
pub fn evaluator_profile_id(
    preparer_version: &str,
    answerer_model: &str,
    scoring_mode: &str,
    calibrator_version: &str,
) -> String {
    format!("{preparer_version}|{answerer_model}|{scoring_mode}|{calibrator_version}")
}

/// Service handle implementing the signed-off `cairn/9427` <-> `cairn/9432` seam.
#[derive(Clone)]
pub struct CheckInRiskService {
    db: Arc<LocalDb>,
    config_dir: Option<PathBuf>,
    settings_override: Option<CheckInRiskSettings>,
    scorer: Arc<dyn CheckInRiskScorer>,
    shutdown: watch::Receiver<bool>,
}

impl CheckInRiskService {
    /// Construct a production service backed by `Orchestrator` and its `LocalDb`.
    pub fn new(orch: crate::orchestrator::Orchestrator) -> Self {
        let (_tx, rx) = watch::channel(false);
        let db = orch.db.local.clone();
        let config_dir = Some(orch.config_dir_path().to_path_buf());
        let scorer: Arc<dyn CheckInRiskScorer> = Arc::new(DecideRepSScorer::new(orch));
        Self {
            db,
            config_dir,
            settings_override: None,
            scorer,
            shutdown: rx,
        }
    }

    /// Attach a cooperative shutdown signal so spawned shadow evaluations stop
    /// promptly on daemon shutdown.
    pub fn with_shutdown(mut self, shutdown: watch::Receiver<bool>) -> Self {
        self.shutdown = shutdown;
        self
    }

    /// Construct a service with an injected [`CheckInRiskScorer`] and explicit
    /// settings (for deterministic end-to-end integration tests).
    pub fn with_custom_scorer(
        db: Arc<LocalDb>,
        settings: CheckInRiskSettings,
        scorer: Arc<dyn CheckInRiskScorer>,
    ) -> Self {
        let (_tx, rx) = watch::channel(false);
        Self {
            db,
            config_dir: None,
            settings_override: Some(settings),
            scorer,
            shutdown: rx,
        }
    }

    fn load_settings(&self) -> CheckInRiskSettings {
        if let Some(ref s) = self.settings_override {
            return s.clone();
        }
        if let Some(ref dir) = self.config_dir {
            return load_judgment_settings(dir).check_in_risk;
        }
        CheckInRiskSettings::default()
    }

    /// Start (or return an existing) shadow Check-In risk evaluation for
    /// `(project_id, head_sha, base_commit_sha)` under the active evaluator profile.
    ///
    /// Inserts the `pending` row synchronously, spawns the Arm-0 + Rep S shadow
    /// task asynchronously, and returns `RiskRecordId` immediately. Never blocks
    /// Check-In on model availability.
    pub async fn evaluate_check_in(
        &self,
        key: CheckInRiskKey,
        meta: CheckInEvalMeta,
    ) -> Result<RiskRecordId, CheckInRiskError> {
        let settings = self.load_settings();
        let answerer_model = settings
            .answerer_model
            .clone()
            .filter(|m| !m.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_ANSWERER_MODEL.to_string());
        let scoring_mode = settings.scoring_mode.as_str().to_string();
        // Resolve and validate the effective calibrator BEFORE claiming a profile identity
        // so an absent or incompatible calibrator falls back under `uncalibrated` instead
        // of occupying the requested calibrated profile key.
        let calibrator = calibrator::load_calibrator(&self.db, &settings, &answerer_model).await;
        let calibrator_version = calibrator.version().to_string();
        let profile_id = evaluator_profile_id(
            PREPARER_VERSION,
            &answerer_model,
            &scoring_mode,
            &calibrator_version,
        );

        let now_ms = chrono::Utc::now().timestamp_millis();
        let insert_res = db_store::get_or_insert_pending(
            &self.db,
            db_store::NewPendingEvaluation {
                key: key.clone(),
                evaluator_profile_id: profile_id,
                meta,
                preparer_version: PREPARER_VERSION.to_string(),
                calibrator_version,
                answerer_model: answerer_model.clone(),
                scoring_mode,
                created_at_ms: now_ms,
            },
        )
        .await?;

        if !insert_res.inserted {
            return Ok(insert_res.id);
        }

        let record_id = insert_res.id.clone();
        if !settings.enabled {
            let _ = db_store::mark_evaluation_failed(
                &self.db,
                &record_id,
                "check_in_risk shadow evaluation disabled in settings",
                chrono::Utc::now().timestamp_millis(),
            )
            .await;
            return Ok(record_id);
        }

        let db = self.db.clone();
        let scorer = self.scorer.clone();
        let mut shutdown = self.shutdown.clone();
        let bg_record_id = record_id.clone();

        cairn_common::task::spawn(async move {
            let fut = run_shadow_evaluation(
                db.clone(),
                bg_record_id.clone(),
                key,
                settings,
                answerer_model,
                scorer,
                calibrator,
            );
            tokio::select! {
                _ = wait_for_shutdown(&mut shutdown) => {
                    log::warn!("check_in_risk: evaluation {} cancelled by shutdown", bg_record_id.0);
                    let _ = db_store::mark_evaluation_failed(
                        &db,
                        &bg_record_id,
                        "cancelled by daemon shutdown",
                        chrono::Utc::now().timestamp_millis(),
                    ).await;
                }
                res = fut => {
                    if let Err(err) = res {
                        log::warn!("check_in_risk: shadow evaluation {} failed (fail-open): {}", bg_record_id.0, err);
                        if let Err(db_err) = db_store::mark_evaluation_failed(
                            &db,
                            &bg_record_id,
                            &err,
                            chrono::Utc::now().timestamp_millis(),
                        ).await {
                            log::warn!("check_in_risk: failed to persist failure status for {}: {}", bg_record_id.0, db_err);
                        }
                    }
                }
            }
        });

        Ok(record_id)
    }

    /// Append a verified counterfactual outcome witness idempotently.
    pub async fn attach_outcome(
        &self,
        outcome: VerifiedOutcome,
    ) -> Result<OutcomeAttachDisposition, CheckInRiskError> {
        let now_ms = chrono::Utc::now().timestamp_millis();
        match db_store::attach_outcome(&self.db, outcome, now_ms).await? {
            Some(disp) => Ok(disp),
            None => Err(CheckInRiskError::OutcomeTargetNotFound),
        }
    }

    /// Load two Check-In evaluation records' persisted symbol deltas and compute
    /// their [`StructuralCoupling`].
    pub async fn compute_structural_coupling_for_records(
        &self,
        a: &RiskRecordId,
        b: &RiskRecordId,
    ) -> Result<StructuralCoupling, CheckInRiskError> {
        coupling::compute_structural_coupling_for_records(&self.db, a, b).await
    }

    /// Fetch a stored evaluation row by ID.
    pub async fn get_evaluation(
        &self,
        id: &RiskRecordId,
    ) -> Result<Option<CheckInRiskEvaluationRow>, CheckInRiskError> {
        Ok(db_store::get_evaluation(&self.db, id).await?)
    }
}

async fn wait_for_shutdown(shutdown: &mut watch::Receiver<bool>) {
    loop {
        if *shutdown.borrow() {
            return;
        }
        if shutdown.changed().await.is_err() {
            // Sender dropped without signaling true: wait forever rather than cancelling.
            std::future::pending::<()>().await;
        }
    }
}

async fn run_shadow_evaluation(
    db: Arc<LocalDb>,
    record_id: RiskRecordId,
    key: CheckInRiskKey,
    settings: CheckInRiskSettings,
    answerer_model: String,
    scorer: Arc<dyn CheckInRiskScorer>,
    calibrator: Arc<dyn JointCalibrator>,
) -> Result<(), String> {
    let repo_path = db
        .query_opt(
            "SELECT repo_path FROM projects WHERE id = ?1",
            params![key.project_id.clone()],
            |row| row.text(0),
        )
        .await
        .map_err(|e| format!("loading project repo_path: {e}"))?
        .ok_or_else(|| format!("project '{}' not found", key.project_id))?;

    let arm0_config = Arm0Config {
        max_untouched_per_patch: settings.max_untouched_reverse_importers.max(1),
        ..Arm0Config::default()
    };

    let prep = snapshot::prepare_check_in_snapshot(
        &db,
        PathBuf::from(repo_path),
        &key.project_id,
        &key.base_commit_sha,
        &key.head_sha,
        arm0_config,
    )
    .await?;

    let report = if !prep.has_rust_changes {
        let features = CalibratorFeatures::default();
        let calibrated = calibrator.calibrate(&features, None, None, None);
        PatchScoreReport {
            calibrated,
            features,
            localized_files: Vec::new(),
            localized_crates: Vec::new(),
            scored_unit_count: 0,
            total_latency_ms: 0,
            total_cost_usd: None,
        }
    } else {
        scorer::score_and_localize(
            &prep.arm0,
            &settings,
            &answerer_model,
            scorer,
            calibrator.as_ref(),
        )
        .await?
    };

    let arm0_findings_json = serde_json::to_string(&prep.arm0.findings)
        .map_err(|e| format!("serializing arm0 findings: {e}"))?;
    let localized_crates_json = serde_json::to_string(&report.localized_crates)
        .map_err(|e| format!("serializing localized_crates: {e}"))?;
    let localized_files_json = serde_json::to_string(&report.localized_files)
        .map_err(|e| format!("serializing localized_files: {e}"))?;
    let modified_api_symbols_json =
        serde_json::to_string(&prep.arm0.symbol_delta.modified_api_symbols)
            .map_err(|e| format!("serializing modified_api_symbols: {e}"))?;
    let reverse_importer_crates_json =
        serde_json::to_string(&prep.arm0.symbol_delta.reverse_importer_crates)
            .map_err(|e| format!("serializing reverse_importer_crates: {e}"))?;
    let symbol_delta_json = serde_json::to_string(&prep.arm0.symbol_delta)
        .map_err(|e| format!("serializing symbol_delta: {e}"))?;

    db_store::mark_evaluation_complete(
        &db,
        db_store::CompletedEvaluationUpdate {
            id: record_id,
            calibrator_version: report.calibrated.calibrator_version,
            arm0_finding_count: prep.arm0.findings.len() as i64,
            arm0_findings_json,
            p_compile: report.calibrated.p_compile,
            p_lint: report.calibrated.p_lint,
            p_test: report.calibrated.p_test,
            p_joint: report.calibrated.p_joint,
            localized_crates_json,
            localized_files_json,
            modified_api_symbols_json,
            reverse_importer_crates_json,
            symbol_delta_json: Some(symbol_delta_json),
            scored_unit_count: report.scored_unit_count as i64,
            latency_ms: report.total_latency_ms,
            cost_usd: report.total_cost_usd,
            completed_at_ms: chrono::Utc::now().timestamp_millis(),
        },
    )
    .await
    .map_err(|e| format!("persisting completed evaluation: {e}"))?;

    Ok(())
}

#[cfg(test)]
mod tests;
