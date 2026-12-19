use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::allotment::AllotmentEntry;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StandardDelivery {
    Pr,
    Report,
    None,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StructuredDelivery {
    pub artifact: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub confirm: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DualDelivery {
    pub pr: bool,
    pub artifact: StructuredDelivery,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ExecutionDelivery {
    Standard(StandardDelivery),
    Structured(StructuredDelivery),
    Dual(DualDelivery),
}

impl ExecutionDelivery {
    fn validate(&self) -> Result<(), String> {
        let artifact = match self {
            Self::Standard(_) => return Ok(()),
            Self::Structured(artifact) => artifact,
            Self::Dual(dual) if dual.pr => &dual.artifact,
            Self::Dual(_) => return Err("Dual delivery requires pr: true".into()),
        };
        if !crate::is_recipe_id(&artifact.artifact)
            || matches!(
                artifact.artifact.as_str(),
                "plan" | "create-pr" | "verdict" | "review-verdict"
            )
        {
            return Err("Structured delivery needs a plain, unreserved artifact name".into());
        }
        if artifact
            .schema
            .as_ref()
            .is_some_and(|schema| !(schema.is_object() || schema.is_boolean()))
        {
            return Err(
                "Structured delivery requires a name and a valid JSON schema when supplied".into(),
            );
        }
        Ok(())
    }

    fn publishes_pr(&self) -> bool {
        matches!(self, Self::Standard(StandardDelivery::Pr) | Self::Dual(_))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReviewRounds {
    pub rounds: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ExecutionReview {
    Enabled(bool),
    Bounded(ReviewRounds),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Automatic {
    Auto,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ExecutionChoice<T> {
    Value(T),
    Automatic(Automatic),
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExecutionSettings {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deliver: Option<ExecutionChoice<ExecutionDelivery>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub plan: Option<ExecutionChoice<bool>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub review: Option<ExecutionChoice<ExecutionReview>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub team: Option<ExecutionChoice<bool>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub models: Option<ExecutionChoice<Vec<AllotmentEntry>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub skills: Option<ExecutionChoice<Vec<String>>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionSource {
    Explicit,
    Preset,
    AutoPolicy,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionSources {
    pub deliver: ExecutionSource,
    pub plan: ExecutionSource,
    pub review: ExecutionSource,
    pub team: ExecutionSource,
    pub models: ExecutionSource,
    pub skills: ExecutionSource,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EffectiveExecutionSettings {
    pub deliver: ExecutionDelivery,
    pub plan: bool,
    pub review: bool,
    pub team: bool,
    pub models: Vec<AllotmentEntry>,
    pub skills: Vec<String>,
    pub review_rounds: u32,
    pub source: ExecutionSources,
}

fn resolve_field<T: Clone>(
    request: &Option<ExecutionChoice<T>>,
    preset: &Option<ExecutionChoice<T>>,
    policy: T,
) -> (T, ExecutionSource) {
    match (request, preset) {
        (Some(ExecutionChoice::Value(value)), _) => (value.clone(), ExecutionSource::Explicit),
        (None, Some(ExecutionChoice::Value(value))) => (value.clone(), ExecutionSource::Preset),
        _ => (policy, ExecutionSource::AutoPolicy),
    }
}

impl ExecutionSettings {
    pub fn resolve(&self, preset: &Self) -> Result<EffectiveExecutionSettings, String> {
        let (deliver, deliver_source) = resolve_field(
            &self.deliver,
            &preset.deliver,
            ExecutionDelivery::Standard(StandardDelivery::Pr),
        );
        deliver.validate()?;
        let constructive = deliver.publishes_pr();
        let (plan, plan_source) = resolve_field(&self.plan, &preset.plan, constructive);
        let (review, review_source) = resolve_field(
            &self.review,
            &preset.review,
            ExecutionReview::Enabled(constructive),
        );
        let (team, team_source) = resolve_field(&self.team, &preset.team, false);
        let (models, models_source) = resolve_field(&self.models, &preset.models, Vec::new());
        let (skills, skills_source) = resolve_field(&self.skills, &preset.skills, Vec::new());
        let (review, review_rounds) = match review {
            ExecutionReview::Enabled(enabled) => (enabled, 6),
            ExecutionReview::Bounded(bound) => (true, bound.rounds),
        };
        if !(1..=6).contains(&review_rounds) {
            return Err("Review rounds must be between 1 and 6".into());
        }
        Ok(EffectiveExecutionSettings {
            deliver,
            plan,
            review,
            team,
            models,
            skills,
            review_rounds,
            source: ExecutionSources {
                deliver: deliver_source,
                plan: plan_source,
                review: review_source,
                team: team_source,
                models: models_source,
                skills: skills_source,
            },
        })
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RequestedExecution {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub preset: Option<String>,
    #[serde(flatten)]
    pub settings: ExecutionSettings,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionSkillPin {
    pub name: String,
    pub uri: String,
    pub revision: String,
    pub has_scripts: bool,
    pub source: ExecutionSource,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "path", rename_all = "snake_case")]
pub enum ResolvedExecution {
    LegacyDag {
        allocator_version: String,
        recipe: String,
    },
    Declarative {
        allocator_version: String,
        features: Option<Value>,
        score: Option<f64>,
        tier: Option<String>,
        effort: Option<String>,
        skills_pinned: Vec<ExecutionSkillPin>,
        #[serde(flatten)]
        settings: Box<EffectiveExecutionSettings>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecutionProvenance {
    pub requested: RequestedExecution,
    pub resolved: ResolvedExecution,
}

impl ExecutionProvenance {
    pub fn legacy(recipe: String) -> Self {
        Self {
            requested: RequestedExecution::default(),
            resolved: ResolvedExecution::LegacyDag {
                allocator_version: "legacy-dag-v1".into(),
                recipe,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn auto_replaces_preset_pins_and_empty_lists_clear_them() {
        let preset = serde_json::from_value(json!({
            "deliver": "report",
            "plan": true,
            "review": {"rounds": 1},
            "team": true,
            "models": ["claude/sonnet"],
            "skills": ["rust-dev"]
        }))
        .unwrap();
        let input = json!({
            "preset": "example",
            "plan": "auto",
            "review": "auto",
            "models": [],
            "skills": []
        });
        let requested: RequestedExecution = serde_json::from_value(input.clone()).unwrap();
        assert_eq!(serde_json::to_value(&requested).unwrap(), input);
        let resolved = requested.settings.resolve(&preset).unwrap();
        assert_eq!(
            resolved.deliver,
            ExecutionDelivery::Standard(StandardDelivery::Report)
        );
        assert!(!resolved.plan && !resolved.review && resolved.team);
        assert!(resolved.models.is_empty() && resolved.skills.is_empty());
        assert_eq!(resolved.review_rounds, 6);
        assert_eq!(
            resolved.source,
            ExecutionSources {
                deliver: ExecutionSource::Preset,
                plan: ExecutionSource::AutoPolicy,
                review: ExecutionSource::AutoPolicy,
                team: ExecutionSource::Preset,
                models: ExecutionSource::Explicit,
                skills: ExecutionSource::Explicit,
            }
        );
    }

    #[test]
    fn malformed_deliveries_and_round_bounds_are_refused() {
        for invalid in [
            json!({"deliver": {"artifact": "result", "pr": true}}),
            json!({"deliver": {"artifact": "result", "schema": []}}),
            json!({"deliver": {"artifact": "../result"}}),
            json!({"deliver": {"artifact": "create-pr"}}),
            json!({"deliver": {"pr": false, "artifact": {"artifact": "result"}}}),
            json!({"review": {"rounds": 0}}),
            json!({"review": {"rounds": 7}}),
        ] {
            assert!(serde_json::from_value::<ExecutionSettings>(invalid)
                .and_then(|settings| settings
                    .resolve(&ExecutionSettings::default())
                    .map_err(serde::de::Error::custom))
                .is_err());
        }
    }
}
