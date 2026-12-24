use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CalibrationError(pub &'static str);

impl fmt::Display for CalibrationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for CalibrationError {}

pub(crate) fn probability(p: f64) -> bool {
    (0.0..=1.0).contains(&p)
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelScores {
    pub yes: f64,
    pub no: f64,
    pub unknown: f64,
    pub eligible: bool,
}

impl ModelScores {
    pub fn validate(&self) -> Result<(), CalibrationError> {
        if ![self.yes, self.no, self.unknown]
            .into_iter()
            .all(probability)
            || (self.yes + self.no + self.unknown - 1.0).abs() >= 1e-6
        {
            return Err(CalibrationError(
                "yes, no and unknown must be probabilities summing to one (error < 1e-6)",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Policy {
    pub low: f64,
    pub high: f64,
    pub umax: f64,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            low: 0.05,
            high: 0.90,
            umax: 0.20,
        }
    }
}

impl Policy {
    pub fn validate(&self) -> Result<(), CalibrationError> {
        if ![self.low, self.high, self.umax]
            .into_iter()
            .all(probability)
            || self.low >= self.high
        {
            return Err(CalibrationError(
                "policy thresholds must be probabilities with low < high",
            ));
        }
        Ok(())
    }

    pub fn decide(&self, eligible: bool, unknown: f64, p_fail: Option<f64>) -> Decision {
        if eligible && unknown <= self.umax {
            if let Some(p) = p_fail {
                if p >= self.high {
                    return Decision::Alert;
                }
                if p <= self.low {
                    return Decision::Clear;
                }
            }
        }
        Decision::Refer
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Decision {
    Alert,
    Clear,
    Refer,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CalibrationProfile {
    #[serde(default)]
    pub prior_shift_log_odds: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub platt_a: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub platt_b: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    #[serde(default)]
    pub policy: Policy,
}

impl CalibrationProfile {
    fn coefficients(&self) -> Result<(f64, f64), CalibrationError> {
        if !self.prior_shift_log_odds.is_finite() {
            return Err(CalibrationError("prior_shift_log_odds must be finite"));
        }
        self.policy.validate()?;
        match (self.platt_a, self.platt_b, self.temperature) {
            (Some(a), Some(b), None) if a.is_finite() && b.is_finite() => Ok((a, b)),
            (None, None, Some(t)) if t.is_finite() && t > 0.0 => Ok((1.0 / t, 0.0)),
            _ => Err(CalibrationError(
                "provide either finite platt_a and platt_b or a finite positive temperature",
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Calibrator {
    pub schema_version: String,
    pub model_id: String,
    pub global: CalibrationProfile,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub languages: BTreeMap<String, CalibrationProfile>,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct CalibrationResult {
    pub p_fail: Option<f64>,
    pub decision: Decision,
}

impl Calibrator {
    pub fn validate(&self) -> Result<(), CalibrationError> {
        if self.schema_version != "1" || self.model_id.is_empty() {
            return Err(CalibrationError(
                "expected schema_version \"1\" and a nonempty model_id",
            ));
        }
        self.global.coefficients()?;
        for (language, profile) in &self.languages {
            if language.is_empty() {
                return Err(CalibrationError("language key must not be empty"));
            }
            profile.coefficients()?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub fn calibrate(&self, scores: &ModelScores) -> Result<CalibrationResult, CalibrationError> {
        self.calibrate_for_language(scores, None)
    }

    pub fn calibrate_for_language(
        &self,
        scores: &ModelScores,
        language: Option<&str>,
    ) -> Result<CalibrationResult, CalibrationError> {
        self.validate()?;
        scores.validate()?;
        let profile = language
            .and_then(|key| self.languages.get(key))
            .unwrap_or(&self.global);
        let (a, b) = profile.coefficients()?;
        let p_fail = if scores.yes == 0.0 && scores.no == 0.0 {
            None
        } else {
            let dz = scores.yes.ln() - scores.no.ln() + profile.prior_shift_log_odds;
            let z = if let Some(t) = profile.temperature {
                dz / t
            } else if a == 0.0 {
                b
            } else {
                a.mul_add(dz, b)
            };
            Some(if z >= 0.0 {
                1.0 / (1.0 + (-z).exp())
            } else {
                let e = z.exp();
                e / (1.0 + e)
            })
        };
        Ok(CalibrationResult {
            p_fail,
            decision: profile
                .policy
                .decide(scores.eligible, scores.unknown, p_fail),
        })
    }
}

#[cfg(test)]
fn brier_skill(rows: &[(f64, bool)]) -> Result<Option<f64>, CalibrationError> {
    if rows.iter().any(|&(p, _)| !probability(p)) {
        return Err(CalibrationError("Brier predictions must be probabilities"));
    }
    if rows.is_empty() {
        return Ok(None);
    }
    let positives = rows.iter().filter(|(_, y)| *y).count();
    if positives == 0 || positives == rows.len() {
        return Ok(None);
    }
    let prevalence = positives as f64 / rows.len() as f64;
    let loss: f64 = rows.iter().map(|&(p, y)| (p - f64::from(y)).powi(2)).sum();
    Ok(Some(
        1.0 - loss / (rows.len() as f64 * prevalence * (1.0 - prevalence)),
    ))
}

fn validate_pr(probabilities: &[f64]) -> Result<(), CalibrationError> {
    if probabilities.iter().copied().all(probability) {
        Ok(())
    } else {
        Err(CalibrationError("PR inputs must be probabilities"))
    }
}

fn max_cond(probabilities: &[f64]) -> Result<Option<f64>, CalibrationError> {
    validate_pr(probabilities)?;
    Ok(probabilities.iter().copied().reduce(f64::max))
}

#[cfg(test)]
fn noisy_or(probabilities: &[f64]) -> Result<f64, CalibrationError> {
    validate_pr(probabilities)?;
    let log_survival: f64 = probabilities.iter().map(|p| (-p).ln_1p()).sum();
    Ok(if log_survival == 0.0 {
        0.0
    } else {
        -log_survival.exp_m1()
    })
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Instinct1Calibrator {
    schema: String,
    pub fit_source: String,
    pub fit_timestamp_utc: String,
    pub train_prior_assumed: f64,
    pub dev_unit_prior: f64,
    pub dev_pr_prior: f64,
    pub unit_params: UnitParams,
    pub pr_params: PrParams,
    pub operating_points: BTreeMap<String, OperatingPoint>,
    pub dev_verification: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnitParams {
    pub prior_shift_log_odds: f64,
    pub platt_a: f64,
    pub platt_b: f64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrParams {
    pub agg_mode: PrAggregation,
    pub platt_a: f64,
    pub platt_b: f64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PrAggregation {
    Max,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperatingPoint {
    pub dev_metrics: Option<serde_json::Value>,
    pub target_recall: f64,
    pub low: f64,
    pub high: f64,
    pub umax: f64,
}

pub const DEFAULT_OPERATING_POINT: &str = "recall_95";

#[derive(Debug, Clone)]
pub enum Calibration {
    Instinct1(Instinct1Calibrator),
    Legacy(Calibrator),
}

impl<'de> Deserialize<'de> for Calibration {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = serde_json::Value::deserialize(deserializer)?;
        if let Some(schema) = value.get("schema") {
            if schema.as_str() != Some("instinct1-calibrator/v1") {
                return Err(serde::de::Error::custom(
                    "unsupported Instinct-1 calibration schema",
                ));
            }
            serde_json::from_value(value)
                .map(Self::Instinct1)
                .map_err(serde::de::Error::custom)
        } else {
            serde_json::from_value(value)
                .map(Self::Legacy)
                .map_err(serde::de::Error::custom)
        }
    }
}

fn preset_json(name: &str) -> Option<&'static str> {
    Some(match name.to_ascii_lowercase().as_str() {
        "oq4e" | "bglab/instinct-1-oq4e" => include_str!("presets/oq4e.json"),
        "oq2.5e" | "bglab/instinct-1-oq2.5e" => include_str!("presets/oq2.5e.json"),
        "c1-oq4e" | "instinct-c1-oq4e" | "bglab/instinct-c1-oq4e" => {
            include_str!("presets/instinct-c1-oq4e.json")
        }
        "c1-oq2.5e" | "instinct-c1-oq2.5e" | "bglab/instinct-c1-oq2.5e" => {
            include_str!("presets/instinct-c1-oq2.5e.json")
        }
        _ => return None,
    })
}

impl Calibration {
    pub fn preset(name: &str) -> Option<Self> {
        let json = preset_json(name)?;
        Some(serde_json::from_str(json).expect("embedded calibration fixture must parse"))
    }

    pub fn unit(
        &self,
        scores: &ModelScores,
        language: Option<&str>,
        operating_point: Option<&str>,
    ) -> Result<CalibrationResult, CalibrationError> {
        match self {
            Self::Instinct1(profile) => profile.pr(std::slice::from_ref(scores), operating_point),
            Self::Legacy(profile) if operating_point.is_none() => {
                profile.calibrate_for_language(scores, language)
            }
            Self::Legacy(_) => Err(CalibrationError(
                "legacy profiles do not define operating points",
            )),
        }
    }
}

impl Instinct1Calibrator {
    pub fn policy(&self, name: Option<&str>) -> Result<Policy, CalibrationError> {
        if self.schema != "instinct1-calibrator/v1" {
            return Err(CalibrationError(
                "unsupported Instinct-1 calibration schema",
            ));
        }
        let point = self
            .operating_points
            .get(name.unwrap_or(DEFAULT_OPERATING_POINT))
            .ok_or(CalibrationError("unknown calibration operating point"))?;
        let policy = Policy {
            low: point.low,
            high: point.high,
            umax: point.umax,
        };
        policy.validate()?;
        if !probability(point.target_recall) {
            return Err(CalibrationError("target_recall must be a probability"));
        }
        Ok(policy)
    }

    pub fn unit_probability(&self, scores: &ModelScores) -> Result<Option<f64>, CalibrationError> {
        scores.validate()?;
        if self.schema != "instinct1-calibrator/v1" {
            return Err(CalibrationError(
                "unsupported Instinct-1 calibration schema",
            ));
        }
        let UnitParams {
            prior_shift_log_odds,
            platt_a,
            platt_b,
        } = self.unit_params;
        if ![prior_shift_log_odds, platt_a, platt_b]
            .into_iter()
            .all(f64::is_finite)
        {
            return Err(CalibrationError("unit coefficients must be finite"));
        }
        let mass = scores.yes + scores.no;
        if mass == 0.0 {
            return Ok(None);
        }
        let shifted = frozen_logit(scores.yes / mass) + prior_shift_log_odds;
        Ok(Some(frozen_probability(platt_a.mul_add(shifted, platt_b))))
    }

    pub fn pr(
        &self,
        scores: &[ModelScores],
        operating_point: Option<&str>,
    ) -> Result<CalibrationResult, CalibrationError> {
        let policy = self.policy(operating_point)?;
        let mut units = Vec::with_capacity(scores.len());
        let mut unknown = 0.0;
        let mut eligible = false;
        for score in scores {
            unknown += score.unknown;
            eligible |= score.eligible;
            if let Some(p) = self.unit_probability(score)? {
                units.push(p);
            }
        }
        let unknown = unknown / scores.len().max(1) as f64;
        let p_fail = self.pr_probability(&units)?;
        Ok(CalibrationResult {
            p_fail,
            decision: policy.decide(eligible, unknown, p_fail),
        })
    }

    pub fn pr_probability(&self, units: &[f64]) -> Result<Option<f64>, CalibrationError> {
        if self.schema != "instinct1-calibrator/v1" {
            return Err(CalibrationError(
                "unsupported Instinct-1 calibration schema",
            ));
        }
        let PrParams {
            ref agg_mode,
            platt_a,
            platt_b,
        } = self.pr_params;
        if !platt_a.is_finite() || !platt_b.is_finite() {
            return Err(CalibrationError("PR Platt coefficients must be finite"));
        }
        let p = match agg_mode {
            PrAggregation::Max => max_cond(units)?,
        };
        Ok(p.map(|p| frozen_probability(platt_a.mul_add(frozen_logit(p), platt_b))))
    }
}

const FROZEN_EPS: f64 = 1e-6;

fn frozen_logit(p: f64) -> f64 {
    let p = p.clamp(FROZEN_EPS, 1.0 - FROZEN_EPS);
    p.ln() - (-p).ln_1p()
}

fn frozen_probability(z: f64) -> f64 {
    (1.0 / (1.0 + (-z).exp())).clamp(FROZEN_EPS, 1.0 - FROZEN_EPS)
}

#[cfg(test)]
mod frozen_tests {
    use super::*;

    #[test]
    fn frozen_presets_apply_unit_and_pr_platt_transforms() {
        let scores = ModelScores {
            yes: 0.5,
            no: 0.49,
            unknown: 0.01,
            eligible: true,
        };
        for (name, unit, pr, low_95, low_99) in [
            (
                "oq4e",
                0.03604447460413241,
                0.3009165015197857,
                0.021043,
                0.017887,
            ),
            (
                "oq2.5e",
                0.030973645568297306,
                0.3537005425792647,
                0.055063,
                0.046804,
            ),
        ] {
            let Some(Calibration::Instinct1(profile)) = Calibration::preset(name) else {
                panic!("missing preset {name}");
            };
            assert!((profile.unit_probability(&scores).unwrap().unwrap() - unit).abs() < 1e-12);
            assert!((profile.pr_probability(&[0.2, 0.1]).unwrap().unwrap() - pr).abs() < 1e-12);
            assert_eq!(profile.policy(None).unwrap().low, low_95);
            assert_eq!(profile.policy(Some("recall_99")).unwrap().low, low_99);
            assert!(profile.policy(Some("missing")).is_err());
        }
    }

    #[test]
    fn c1_presets_match_the_frozen_fits() {
        let scores = ModelScores {
            yes: 0.5,
            no: 0.49,
            unknown: 0.01,
            eligible: true,
        };
        for (name, unit, pr, lows, high, umax) in [
            (
                "bglab/instinct-c1-oq4e",
                0.1848559556555856,
                0.3024429990135978,
                [0.138372, 0.069422],
                0.56025,
                0.292312,
            ),
            (
                "bglab/instinct-c1-oq2.5e",
                0.18943273103898456,
                0.3194378724717363,
                [0.169717, 0.09908],
                0.51,
                0.287084,
            ),
        ] {
            let Some(Calibration::Instinct1(profile)) = Calibration::preset(name) else {
                panic!("missing preset {name}");
            };
            assert!((profile.unit_probability(&scores).unwrap().unwrap() - unit).abs() < 1e-12);
            assert!((profile.pr_probability(&[0.2, 0.1]).unwrap().unwrap() - pr).abs() < 1e-12);
            for (point, low) in ["recall_95", "recall_99"].into_iter().zip(lows) {
                assert_eq!(
                    profile.policy(Some(point)).unwrap(),
                    Policy { low, high, umax },
                    "{name} {point}"
                );
            }
            assert_eq!(profile.policy(None).unwrap().low, lows[0]);
        }
    }

    #[test]
    fn c1_fixtures_are_pinned_and_reject_unknown_fields() {
        use sha2::{Digest, Sha256};
        for (name, digest) in [
            (
                "c1-oq4e",
                "dd3299c0714c226a06f194603c6baff35580fb22dbbfcabcd4346ecb82b80dd6",
            ),
            (
                "c1-oq2.5e",
                "6788e18bc5dd494d101a0f37032970082611359f9d77bea63af2cd3dd279286a",
            ),
        ] {
            let json = preset_json(name).unwrap();
            assert_eq!(format!("{:x}", Sha256::digest(json)), digest, "{name}");

            let fixture: serde_json::Value = serde_json::from_str(json).unwrap();
            assert!(serde_json::from_value::<Instinct1Calibrator>(fixture.clone()).is_ok());
            for parent in [
                "",
                "/unit_params",
                "/pr_params",
                "/operating_points/recall_95",
            ] {
                let mut altered = fixture.clone();
                altered.pointer_mut(parent).unwrap()["extra"] = true.into();
                assert!(
                    serde_json::from_value::<Instinct1Calibrator>(altered).is_err(),
                    "{name} accepted an unknown field at {parent:?}"
                );
            }
        }
    }

    #[test]
    fn preset_names_ignore_case_and_keep_v1_separate_from_c1() {
        for (names, json) in [
            (
                &["oQ4e", "bglab/instinct-1-oQ4e"][..],
                include_str!("presets/oq4e.json"),
            ),
            (
                &["oQ2.5e", "bglab/instinct-1-oQ2.5e"],
                include_str!("presets/oq2.5e.json"),
            ),
            (
                &["c1-oQ4e", "instinct-c1-oQ4e", "bglab/instinct-c1-oQ4e"],
                include_str!("presets/instinct-c1-oq4e.json"),
            ),
            (
                &[
                    "C1-oQ2.5e",
                    "instinct-c1-oQ2.5e",
                    "bglab/instinct-c1-oQ2.5e",
                ],
                include_str!("presets/instinct-c1-oq2.5e.json"),
            ),
        ] {
            for name in names {
                assert_eq!(preset_json(name), Some(json), "{name}");
            }
        }
        assert!(Calibration::preset("bglab/instinct-c1").is_none());
    }
}

#[cfg(test)]
#[test]
fn frozen_policy_uses_pr_scale_for_a_single_unit() {
    let profile = Calibration::preset("oq4e").unwrap();
    let scores = ModelScores {
        yes: 0.36,
        no: 0.625,
        unknown: 0.015,
        eligible: true,
    };
    let result = profile.unit(&scores, None, None).unwrap();
    assert_eq!(result.decision, Decision::Refer);
    assert!(result.p_fail.unwrap() > 0.03);
}

#[cfg(test)]
#[test]
fn frozen_extremes_and_mixed_eligibility_match_reference() {
    let Some(Calibration::Instinct1(profile)) = Calibration::preset("oq4e") else {
        panic!("missing preset");
    };
    let yes = ModelScores {
        yes: 1.0,
        no: 0.0,
        unknown: 0.0,
        eligible: true,
    };
    let no = ModelScores {
        yes: 0.0,
        no: 1.0,
        unknown: 0.0,
        eligible: false,
    };
    let expected = 1.0
        / (1.0 + (-(1.058403_f64 * ((0.999999_f64 / 0.000001).ln() - 3.077619) - 0.050313)).exp());
    assert!((profile.unit_probability(&yes).unwrap().unwrap() - expected).abs() < 1e-12);
    assert_eq!(profile.unit_probability(&no).unwrap(), Some(1e-6));
    assert_eq!(
        profile.pr(&[yes, no], None).unwrap().decision,
        Decision::Alert
    );
    assert_eq!(
        profile
            .pr(
                &[
                    ModelScores {
                        eligible: false,
                        ..yes
                    },
                    no
                ],
                None
            )
            .unwrap()
            .decision,
        Decision::Refer
    );
}

#[cfg(test)]
mod contracts {
    use super::*;
    use serde_json::json;
    #[test]
    fn calibration_math_fallback_and_policy_boundaries() {
        let fixture = json!({
            "schema_version": "1",
            "model_id": "example",
            "global": {"temperature": 1.0, "prior_shift_log_odds": 4.0_f64.ln()},
            "languages": {"rust": {"platt_a": 2.0, "platt_b": 0.0}}
        });
        let calibrator: Calibrator = serde_json::from_value(fixture.clone()).unwrap();
        let encoded = serde_json::to_string(&calibrator).unwrap();
        assert_eq!(
            serde_json::from_str::<Calibrator>(&encoded).unwrap(),
            calibrator
        );
        let scores = ModelScores {
            yes: 0.2,
            no: 0.8,
            unknown: 0.0,
            eligible: true,
        };
        let run = |language| {
            calibrator
                .calibrate_for_language(&scores, language)
                .unwrap()
                .p_fail
                .unwrap()
        };
        assert!((run(Some("ts")) - 0.5).abs() < 1e-15);
        assert!((run(Some("rust")) - 1.0 / 17.0).abs() < 1e-15);
        let extreme = ModelScores {
            yes: 1.0,
            no: 0.0,
            ..scores
        };
        assert_eq!(calibrator.calibrate(&extreme).unwrap().p_fail, Some(1.0));
        let extreme = ModelScores {
            yes: 0.0,
            no: 1.0,
            ..scores
        };
        assert_eq!(calibrator.calibrate(&extreme).unwrap().p_fail, Some(0.0));
        let unknown = ModelScores {
            yes: 0.0,
            no: 0.0,
            unknown: 1.0,
            ..scores
        };
        let result = calibrator.calibrate(&unknown).unwrap();
        assert_eq!(result.p_fail, None);
        assert_eq!(result.decision, Decision::Refer);
        let policy = Policy::default();
        assert_eq!(policy.decide(true, 0.2, Some(0.90)), Decision::Alert);
        assert_eq!(policy.decide(true, 0.2, Some(0.05)), Decision::Clear);
        assert_eq!(policy.decide(true, 0.21, Some(1.0)), Decision::Refer);
        assert_eq!(policy.decide(false, 0.0, Some(1.0)), Decision::Refer);

        assert_eq!(policy.decide(true, 0.0, Some(0.99)), Decision::Alert);
        for bad in [
            json!({"temperature": 0}),
            json!({"platt_a": 1}),
            json!({"temperature": 1, "platt_a": 1, "platt_b": 0}),
            json!({"temperature": 1, "policy": {"low": 0.5, "high": 0.5}}),
        ] {
            let mut invalid = fixture.clone();
            invalid["global"] = bad;
            assert!(serde_json::from_value::<Calibrator>(invalid)
                .unwrap()
                .validate()
                .is_err());
        }
        assert_eq!(
            brier_skill(&[(0.0, false), (1.0, true)]).unwrap(),
            Some(1.0)
        );
        assert_eq!(
            brier_skill(&[(0.5, false), (0.5, true)]).unwrap(),
            Some(0.0)
        );
        assert_eq!(brier_skill(&[(1.0, true)]).unwrap(), None);
        assert_eq!(max_cond(&[0.2, 0.3]).unwrap(), Some(0.3));
        assert!((noisy_or(&[0.2, 0.3]).unwrap() - 0.44).abs() < 1e-15);
    }
}
