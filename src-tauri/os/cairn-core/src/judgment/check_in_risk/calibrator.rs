//! Pluggable versioned joint calibrator slot for Check-In risk scoring.
//!
//! Ships uncalibrated in Phase 1 (`UncalibratedCalibrator`, `p_joint = None`,
//! `calibrator_version = "uncalibrated"`), while supporting data-driven JSON
//! Platt/logistic and isotonic specs (loaded from `check_in_risk_calibrators`
//! or `calibratorSpecPath`) with strict answerer-model compatibility checking.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use cairn_config::settings::CheckInRiskSettings;
use cairn_db::storage::check_in_risk as db_store;
use cairn_db::storage::LocalDb;
use serde::{Deserialize, Serialize};

pub const UNCALIBRATED_VERSION: &str = "uncalibrated";

/// Named features extracted from Arm 0 and Rep S for joint calibration.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CalibratorFeatures {
    pub arm0_compile_count: usize,
    pub arm0_compile_severity: f64,
    pub arm0_lint_count: usize,
    pub arm0_lint_severity: f64,
    pub arm0_untouched_compile_count: usize,
    pub p_compile_max: f64,
    pub p_compile_noisy_or: f64,
    pub p_lint_max: f64,
    pub p_lint_noisy_or: f64,
    pub p_test_max: f64,
    pub p_test_noisy_or: f64,
    pub edited_rust_files: usize,
    pub edited_rust_lines: usize,
    pub untouched_flagged_files: usize,
}

impl CalibratorFeatures {
    pub fn get(&self, name: &str) -> Option<f64> {
        match name {
            "arm0_compile_count" => Some(self.arm0_compile_count as f64),
            "arm0_compile_severity" => Some(self.arm0_compile_severity),
            "arm0_lint_count" => Some(self.arm0_lint_count as f64),
            "arm0_lint_severity" => Some(self.arm0_lint_severity),
            "arm0_untouched_compile_count" => Some(self.arm0_untouched_compile_count as f64),
            "p_compile_max" => Some(self.p_compile_max),
            "p_compile_noisy_or" => Some(self.p_compile_noisy_or),
            "p_lint_max" => Some(self.p_lint_max),
            "p_lint_noisy_or" => Some(self.p_lint_noisy_or),
            "p_test_max" => Some(self.p_test_max),
            "p_test_noisy_or" => Some(self.p_test_noisy_or),
            "edited_rust_files" => Some(self.edited_rust_files as f64),
            "edited_rust_lines" => Some(self.edited_rust_lines as f64),
            "untouched_flagged_files" => Some(self.untouched_flagged_files as f64),
            _ => None,
        }
    }
}

/// Output of a [`JointCalibrator`].
#[derive(Debug, Clone, PartialEq)]
pub struct CalibratedScores {
    pub calibrator_version: String,
    pub p_compile: Option<f64>,
    pub p_lint: Option<f64>,
    pub p_test: Option<f64>,
    pub p_joint: Option<f64>,
}

/// Pluggable calibrator seam.
pub trait JointCalibrator: Send + Sync {
    fn version(&self) -> &str;
    fn calibrate(
        &self,
        features: &CalibratorFeatures,
        raw_p_compile: Option<f64>,
        raw_p_lint: Option<f64>,
        raw_p_test: Option<f64>,
    ) -> CalibratedScores;
}

/// Phase 1 default: returns raw aggregated dimensions and `p_joint = None`.
#[derive(Debug, Clone, Default)]
pub struct UncalibratedCalibrator;

impl JointCalibrator for UncalibratedCalibrator {
    fn version(&self) -> &str {
        UNCALIBRATED_VERSION
    }

    fn calibrate(
        &self,
        _features: &CalibratorFeatures,
        raw_p_compile: Option<f64>,
        raw_p_lint: Option<f64>,
        raw_p_test: Option<f64>,
    ) -> CalibratedScores {
        CalibratedScores {
            calibrator_version: UNCALIBRATED_VERSION.to_string(),
            p_compile: raw_p_compile,
            p_lint: raw_p_lint,
            p_test: raw_p_test,
            p_joint: None,
        }
    }
}

/// Data-driven calibrator model family.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CalibratorModelSpec {
    LogisticPlatt {
        intercept: f64,
        weights: BTreeMap<String, f64>,
    },
    Isotonic {
        feature: String,
        /// Sorted `(x, y)` knots with `y in [0.0, 1.0]`.
        knots: Vec<(f64, f64)>,
    },
}

/// Serialized calibrator artifact stored in `check_in_risk_calibrators.spec_json`
/// or loaded from `calibratorSpecPath`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JointCalibratorSpec {
    pub calibrator_version: String,
    pub answerer_model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preparer_version: Option<String>,
    pub model: CalibratorModelSpec,
}

/// Data-driven calibrator backed by a [`JointCalibratorSpec`].
#[derive(Debug, Clone)]
pub struct DataDrivenJointCalibrator {
    spec: JointCalibratorSpec,
}

impl DataDrivenJointCalibrator {
    pub fn from_spec(spec: JointCalibratorSpec) -> Result<Self, String> {
        if spec.calibrator_version.trim().is_empty() {
            return Err("calibrator_version must not be empty".to_string());
        }
        if let CalibratorModelSpec::Isotonic { ref knots, .. } = spec.model {
            if knots.is_empty() {
                return Err("isotonic calibrator requires at least one knot".to_string());
            }
        }
        Ok(Self { spec })
    }

    pub fn from_json_str(json: &str) -> Result<Self, String> {
        let spec: JointCalibratorSpec = serde_json::from_str(json)
            .map_err(|e| format!("invalid joint calibrator spec JSON: {e}"))?;
        Self::from_spec(spec)
    }

    pub fn answerer_model(&self) -> &str {
        &self.spec.answerer_model
    }
}

impl JointCalibrator for DataDrivenJointCalibrator {
    fn version(&self) -> &str {
        &self.spec.calibrator_version
    }

    fn calibrate(
        &self,
        features: &CalibratorFeatures,
        raw_p_compile: Option<f64>,
        raw_p_lint: Option<f64>,
        raw_p_test: Option<f64>,
    ) -> CalibratedScores {
        let p_joint = match &self.spec.model {
            CalibratorModelSpec::LogisticPlatt { intercept, weights } => {
                let mut z = *intercept;
                for (name, weight) in weights {
                    if let Some(val) = features.get(name) {
                        z += weight * val;
                    }
                }
                sigmoid(z)
            }
            CalibratorModelSpec::Isotonic { feature, knots } => {
                let x = features.get(feature).unwrap_or(0.0);
                eval_isotonic(x, knots)
            }
        };

        CalibratedScores {
            calibrator_version: self.spec.calibrator_version.clone(),
            p_compile: raw_p_compile,
            p_lint: raw_p_lint,
            p_test: raw_p_test,
            p_joint: Some(p_joint.clamp(0.0, 1.0)),
        }
    }
}

fn sigmoid(z: f64) -> f64 {
    if z >= 0.0 {
        let e = (-z).exp();
        1.0 / (1.0 + e)
    } else {
        let e = z.exp();
        e / (1.0 + e)
    }
}

fn eval_isotonic(x: f64, knots: &[(f64, f64)]) -> f64 {
    if knots.is_empty() {
        return 0.0;
    }
    if x <= knots[0].0 {
        return knots[0].1.clamp(0.0, 1.0);
    }
    let last = knots[knots.len() - 1];
    if x >= last.0 {
        return last.1.clamp(0.0, 1.0);
    }
    for win in knots.windows(2) {
        let (x0, y0) = win[0];
        let (x1, y1) = win[1];
        if x >= x0 && x <= x1 {
            let dx = x1 - x0;
            if dx <= f64::EPSILON {
                return y1.clamp(0.0, 1.0);
            }
            let t = (x - x0) / dx;
            return (y0 + t * (y1 - y0)).clamp(0.0, 1.0);
        }
    }
    last.1.clamp(0.0, 1.0)
}

/// Resolve the active [`JointCalibrator`]: checks DB `check_in_risk_calibrators`
/// first, then `settings.calibrator_spec_path`. Enforces exact `answerer_model`
/// and `calibrator_version` match (both on DB metadata and inside parsed JSON)
/// and falls back fail-open to [`UncalibratedCalibrator`] on mismatch or error.
pub async fn load_calibrator(
    db: &LocalDb,
    settings: &CheckInRiskSettings,
    active_answerer_model: &str,
) -> Arc<dyn JointCalibrator> {
    let requested = settings.calibrator_version.trim();
    if requested.is_empty() || requested == UNCALIBRATED_VERSION {
        return Arc::new(UncalibratedCalibrator);
    }

    // 1. Check DB table first.
    match db_store::get_calibrator(db, requested).await {
        Ok(Some(row)) => {
            if row.answerer_model != active_answerer_model {
                log::warn!(
                    "check_in_risk: calibrator '{}' was fit for answerer '{}' but active answerer is '{}'; falling back to uncalibrated",
                    requested,
                    row.answerer_model,
                    active_answerer_model
                );
                return Arc::new(UncalibratedCalibrator);
            }
            match DataDrivenJointCalibrator::from_json_str(&row.spec_json) {
                Ok(cal) => {
                    if cal.answerer_model() != active_answerer_model
                        || cal.version() != row.calibrator_version
                        || cal.version() != requested
                    {
                        log::warn!(
                            "check_in_risk: DB calibrator '{}' spec metadata mismatch (spec version='{}', answerer='{}'); falling back to uncalibrated",
                            requested,
                            cal.version(),
                            cal.answerer_model()
                        );
                        return Arc::new(UncalibratedCalibrator);
                    }
                    return Arc::new(cal);
                }
                Err(err) => {
                    log::warn!(
                        "check_in_risk: failed to parse DB calibrator '{}': {}; falling back to uncalibrated",
                        requested,
                        err
                    );
                    return Arc::new(UncalibratedCalibrator);
                }
            }
        }
        Ok(None) => {}
        Err(err) => {
            log::warn!(
                "check_in_risk: DB lookup for calibrator '{}' failed: {}",
                requested,
                err
            );
        }
    }

    // 2. Fallback to optional JSON file path from settings.
    if let Some(ref path_str) = settings.calibrator_spec_path {
        let path = Path::new(path_str);
        match tokio::fs::read_to_string(path).await {
            Ok(text) => match DataDrivenJointCalibrator::from_json_str(&text) {
                Ok(cal) => {
                    if cal.answerer_model() != active_answerer_model || cal.version() != requested {
                        log::warn!(
                            "check_in_risk: file calibrator '{}' at {} incompatible (expected version='{}', answerer='{}', got version='{}', answerer='{}'); falling back to uncalibrated",
                            cal.version(),
                            path_str,
                            requested,
                            active_answerer_model,
                            cal.version(),
                            cal.answerer_model()
                        );
                        return Arc::new(UncalibratedCalibrator);
                    }
                    return Arc::new(cal);
                }
                Err(err) => {
                    log::warn!(
                        "check_in_risk: invalid calibrator file {}: {}; falling back to uncalibrated",
                        path_str,
                        err
                    );
                }
            },
            Err(err) => {
                log::warn!(
                    "check_in_risk: could not read calibrator file {}: {}; falling back to uncalibrated",
                    path_str,
                    err
                );
            }
        }
    }

    log::warn!(
        "check_in_risk: calibrator '{}' not found in DB or calibratorSpecPath; falling back to uncalibrated",
        requested
    );
    Arc::new(UncalibratedCalibrator)
}
