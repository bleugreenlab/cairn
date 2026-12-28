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

    pub fn publishes_pr(&self) -> bool {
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
    pub agent: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub addons: Option<ExecutionChoice<Vec<String>>>,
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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionSource {
    Explicit,
    Preset,
    #[default]
    AutoPolicy,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionSources {
    pub deliver: ExecutionSource,
    #[serde(default)]
    pub agent: ExecutionSource,
    #[serde(default)]
    pub addons: ExecutionSource,
    pub review: ExecutionSource,
    pub models: ExecutionSource,
    pub skills: ExecutionSource,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EffectiveExecutionSettings {
    pub deliver: ExecutionDelivery,
    #[serde(default = "default_agent")]
    pub agent: String,
    #[serde(default)]
    pub addons: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub addons_pinned: Vec<crate::addon::PinnedAddon>,
    #[serde(rename = "plan", default, skip_serializing_if = "Option::is_none")]
    legacy_plan: Option<bool>,
    #[serde(rename = "team", default, skip_serializing_if = "Option::is_none")]
    legacy_team: Option<bool>,
    pub review: bool,
    pub models: Vec<AllotmentEntry>,
    pub skills: Vec<String>,
    pub review_rounds: u32,
    pub source: ExecutionSources,
}

pub const EXECUTION_CONTRACT_VERSION: &str = "execution-contract-v2";

fn default_agent() -> String {
    "agent".into()
}

pub fn canonicalize_addons(addons: &mut Vec<String>) {
    fn rank(id: &str) -> u8 {
        match id {
            "plan" => 0,
            "team" => 1,
            "coordinate" => 2,
            _ => 3,
        }
    }
    for id in addons.iter_mut() {
        *id = id.trim().to_ascii_lowercase();
    }
    addons.sort_by(|left, right| rank(left).cmp(&rank(right)).then_with(|| left.cmp(right)));
    addons.dedup();
}

impl EffectiveExecutionSettings {
    fn delivery_name(&self) -> String {
        match &self.deliver {
            ExecutionDelivery::Standard(StandardDelivery::Pr) => "PR".to_string(),
            ExecutionDelivery::Standard(StandardDelivery::Report) => "Report".to_string(),
            ExecutionDelivery::Standard(StandardDelivery::None) => "No delivery".to_string(),
            ExecutionDelivery::Structured(delivery) => delivery.artifact.clone(),
            ExecutionDelivery::Dual(delivery) => format!("PR + {}", delivery.artifact.artifact),
        }
    }

    pub fn label(&self) -> String {
        let mut parts = Vec::new();
        if self.agent != default_agent() {
            parts.push(self.agent.clone());
        }
        parts.push(self.delivery_name());
        parts.extend(self.addons.iter().cloned());
        if self.review {
            parts.push("review".into());
        }
        parts.join(" · ")
    }

    pub fn line(&self) -> String {
        let from = |source: ExecutionSource| match source {
            ExecutionSource::Explicit => "",
            ExecutionSource::Preset => " (preset)",
            ExecutionSource::AutoPolicy => " (default)",
        };
        let listed = |items: Vec<String>| match items.is_empty() {
            true => "none".to_string(),
            false => items.join(", "),
        };
        let review = match self.review {
            true => format!("up to {} rounds", self.review_rounds),
            false => "none".to_string(),
        };
        let mut line = format!(
            "settings: deliver {}{} · addons {}{} · review {review}{} · agent {}{}",
            self.delivery_name(),
            from(self.source.deliver),
            listed(self.addons.clone()),
            from(self.source.addons),
            from(self.source.review),
            self.agent,
            from(self.source.agent),
        );
        if self.source.models != ExecutionSource::AutoPolicy {
            let models = self.models.iter().map(ToString::to_string).collect();
            line.push_str(&format!(" · models {}", listed(models)));
        }
        if !self.skills.is_empty() {
            line.push_str(&format!(" · skills {}", self.skills.join(", ")));
        }
        line
    }

    pub fn has_addon(&self, id: &str) -> bool {
        self.addons.iter().any(|addon| addon == id)
            || match id {
                "plan" => self.legacy_plan == Some(true),
                "team" => self.legacy_team == Some(true),
                _ => false,
            }
    }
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

pub const EXECUTION_SETTING_KEYS: [&str; 6] =
    ["agent", "deliver", "addons", "review", "models", "skills"];

impl ExecutionSettings {
    pub fn from_filed(
        fields: &serde_json::Map<String, Value>,
        prefix: &str,
    ) -> Result<Self, String> {
        let mut settings = serde_json::Map::new();
        for key in EXECUTION_SETTING_KEYS {
            let Some(value) = fields.get(key) else {
                continue;
            };
            if value.is_null() {
                return Err(format!("{prefix}.{key} cannot be null"));
            }
            serde_json::from_value::<Self>(serde_json::json!({ key: value }))
                .map_err(|error| format!("{prefix}.{key}: {error}"))?;
            settings.insert(key.into(), value.clone());
        }
        serde_json::from_value(Value::Object(settings))
            .map_err(|error| format!("{prefix}: {error}"))
    }

    pub fn resolve(&self, preset: &Self) -> Result<EffectiveExecutionSettings, String> {
        let (deliver, deliver_source) = resolve_field(
            &self.deliver,
            &preset.deliver,
            ExecutionDelivery::Standard(StandardDelivery::Pr),
        );
        deliver.validate()?;
        let constructive = deliver.publishes_pr();
        let (agent, agent_source) = match (&self.agent, &preset.agent) {
            (Some(agent), _) => (agent.trim().to_ascii_lowercase(), ExecutionSource::Explicit),
            (None, Some(agent)) => (agent.trim().to_ascii_lowercase(), ExecutionSource::Preset),
            (None, None) => (default_agent(), ExecutionSource::AutoPolicy),
        };
        let auto_addons = || {
            if constructive {
                vec!["plan".into()]
            } else {
                Vec::new()
            }
        };
        let (mut addons, addons_source) = match (&self.addons, &preset.addons) {
            (Some(ExecutionChoice::Value(addons)), _) => {
                (addons.clone(), ExecutionSource::Explicit)
            }
            (None, Some(ExecutionChoice::Value(addons))) => {
                (addons.clone(), ExecutionSource::Preset)
            }
            (None, None)
                if matches!(preset.plan, Some(ExecutionChoice::Value(_)))
                    || matches!(preset.team, Some(ExecutionChoice::Value(_))) =>
            {
                let (plan, _) = resolve_field(&None, &preset.plan, constructive);
                let (team, _) = resolve_field(&None, &preset.team, false);
                (
                    [("plan", plan), ("team", team)]
                        .into_iter()
                        .filter(|(_, enabled)| *enabled)
                        .map(|(name, _)| name.into())
                        .collect(),
                    ExecutionSource::Preset,
                )
            }
            _ => (auto_addons(), ExecutionSource::AutoPolicy),
        };
        canonicalize_addons(&mut addons);
        let (review, review_source) = resolve_field(
            &self.review,
            &preset.review,
            ExecutionReview::Enabled(constructive),
        );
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
            agent,
            addons,
            addons_pinned: Vec::new(),
            legacy_plan: None,
            legacy_team: None,
            review,
            models,
            skills,
            review_rounds,
            source: ExecutionSources {
                deliver: deliver_source,
                agent: agent_source,
                addons: addons_source,
                review: review_source,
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
            "agent": "Writer",
            "addons": ["team", "plan"],
            "review": {"rounds": 1},
            "models": ["claude/sonnet"],
            "skills": ["rust-dev"]
        }))
        .unwrap();
        let input = json!({
            "preset": "example",
            "addons": "auto",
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
        assert!(resolved.addons.is_empty() && !resolved.review);
        assert_eq!(resolved.agent, "writer");
        let explicit: ExecutionSettings =
            serde_json::from_value(json!({"agent": "Editor"})).unwrap();
        let explicit = explicit.resolve(&preset).unwrap();
        assert_eq!(explicit.agent, "editor");
        assert_eq!(explicit.source.agent, ExecutionSource::Explicit);
        assert_eq!(explicit.addons, ["plan", "team"]);
        assert!(resolved.models.is_empty() && resolved.skills.is_empty());
        assert_eq!(resolved.review_rounds, 6);
        assert_eq!(
            resolved.source,
            ExecutionSources {
                deliver: ExecutionSource::Preset,
                agent: ExecutionSource::Preset,
                addons: ExecutionSource::AutoPolicy,
                review: ExecutionSource::AutoPolicy,
                models: ExecutionSource::Explicit,
                skills: ExecutionSource::Explicit,
            }
        );
    }

    #[test]
    fn addon_intent_and_legacy_preset_fallback_are_distinct() {
        let preset: ExecutionSettings = serde_json::from_value(json!({"team": false})).unwrap();
        for (input, expected, source) in [
            (json!({}), vec!["plan"], ExecutionSource::Preset),
            (
                json!({"addons": "auto"}),
                vec!["plan"],
                ExecutionSource::AutoPolicy,
            ),
            (json!({"addons": []}), vec![], ExecutionSource::Explicit),
            (
                json!({"addons": ["z", "TEAM", "plan", "coordinate", "team", "a"]}),
                vec!["plan", "team", "coordinate", "a", "z"],
                ExecutionSource::Explicit,
            ),
        ] {
            let requested: RequestedExecution = serde_json::from_value(input.clone()).unwrap();
            assert_eq!(serde_json::to_value(&requested).unwrap(), input);
            let effective = requested.settings.resolve(&preset).unwrap();
            assert_eq!(effective.addons, expected);
            assert_eq!(effective.source.addons, source);
            assert_eq!(effective.agent, "agent");
        }
        let preset: ExecutionSettings = serde_json::from_value(json!({"plan": false})).unwrap();
        assert!(ExecutionSettings::default()
            .resolve(&preset)
            .unwrap()
            .addons
            .is_empty());
    }

    #[test]
    fn a_stored_recipe_execution_decodes() {
        let stored: ExecutionProvenance = serde_json::from_str(
            r#"{"requested":{"preset":"chore"},"resolved":{"path":"legacy_dag","allocator_version":"legacy-dag-v1","recipe":"chore"}}"#,
        )
        .unwrap();
        assert_eq!(stored.requested.preset.as_deref(), Some("chore"));
        assert_eq!(
            stored.resolved,
            ExecutionProvenance::legacy("chore".into()).resolved
        );
    }

    #[test]
    fn stored_v1_and_extensible_v2_provenance_decode() {
        let old = json!({
            "requested": {"preset": "build", "team": false},
            "resolved": {
                "path": "declarative", "allocator_version": "execution-contract-v1",
                "deliver": "pr", "plan": true, "review": true, "team": false,
                "models": [], "skills": [], "review_rounds": 6, "skills_pinned": [],
                "source": {
                    "deliver": "preset", "plan": "auto_policy", "review": "auto_policy",
                    "team": "explicit", "models": "auto_policy", "skills": "auto_policy"
                }
            }
        });
        let record: ExecutionProvenance = serde_json::from_value(old).unwrap();
        let ResolvedExecution::Declarative {
            allocator_version,
            settings,
            ..
        } = record.resolved
        else {
            panic!("expected a declarative v1 row");
        };
        assert_eq!(allocator_version, "execution-contract-v1");
        assert!(settings.has_addon("plan"));
        assert!(!settings.has_addon("team"));
        let settings = Box::new(
            ExecutionSettings::default()
                .resolve(&ExecutionSettings::default())
                .unwrap(),
        );
        let record = ExecutionProvenance {
            requested: Default::default(),
            resolved: ResolvedExecution::Declarative {
                allocator_version: EXECUTION_CONTRACT_VERSION.into(),
                features: Some(json!({"policy_arm": "trial-a", "future": {"key": 3}})),
                score: None,
                tier: None,
                effort: None,
                skills_pinned: vec![],
                settings,
            },
        };
        let roundtrip: ExecutionProvenance =
            serde_json::from_value(serde_json::to_value(&record).unwrap()).unwrap();
        assert_eq!(roundtrip, record);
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
