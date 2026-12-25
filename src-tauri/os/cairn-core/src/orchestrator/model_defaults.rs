use cairn_config::allotment::{model_ref, AllotmentEntry};
use cairn_models::interface::{fixes, Catalog, ModelScope, Models, OfferQuery};
use cairn_models::types::catalog::VerbKind;

use super::Orchestrator;
use crate::execution::model_selection::SelectionRefusal;
use crate::models::{Settings, UpdateSettings};

const OFFERS_NAMED: usize = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModelSetting {
    Decision,
    Image,
    Speech,
    Embedding,
}

impl ModelSetting {
    pub const ALL: [Self; 4] = [Self::Decision, Self::Image, Self::Speech, Self::Embedding];

    pub fn key(self) -> &'static str {
        match self {
            Self::Decision => "decisionModel",
            Self::Image => "imageModel",
            Self::Speech => "speechModel",
            Self::Embedding => "embeddingModel",
        }
    }

    pub fn verb(self) -> VerbKind {
        match self {
            Self::Decision => VerbKind::Decide,
            Self::Image => VerbKind::Image,
            Self::Speech => VerbKind::Speak,
            Self::Embedding => VerbKind::Embed,
        }
    }

    pub(super) fn stored(self, settings: &Settings) -> Option<&str> {
        let value = match self {
            Self::Decision => &settings.decision_model,
            Self::Image => &settings.image_model,
            Self::Speech => &settings.speech_model,
            Self::Embedding => &settings.embedding_model,
        };
        non_blank(value.as_deref())
    }

    fn written(self, input: &UpdateSettings) -> Option<&str> {
        let value = match self {
            Self::Decision => &input.decision_model,
            Self::Image => &input.image_model,
            Self::Speech => &input.speech_model,
            Self::Embedding => &input.embedding_model,
        };
        non_blank(value.as_ref()?.as_deref())
    }
}

fn non_blank(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|value| !value.is_empty())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettingStanding {
    pub value: Option<String>,
    pub refusal: Option<String>,
}

fn serving_offers(catalog: &Catalog, verb: VerbKind, value: &str) -> String {
    let native = value.split_once('/').map_or(value, |(_, rest)| rest);
    let suffix = format!("/{native}");
    let (mut named, others): (Vec<_>, Vec<_>) = catalog
        .offers_serving(verb)
        .into_iter()
        .map(|offer| {
            let alike =
                offer.model == value || offer.model == native || offer.model.ends_with(&suffix);
            (alike, format!("{}/{}", offer.provider, offer.model))
        })
        .partition(|(alike, _)| *alike);
    named.extend(others);
    let named: Vec<String> = named.into_iter().map(|(_, name)| name).collect();
    let mut text = named
        .iter()
        .take(OFFERS_NAMED)
        .cloned()
        .collect::<Vec<_>>()
        .join(", ");
    if named.len() > OFFERS_NAMED {
        text.push_str(&format!(" and {} more", named.len() - OFFERS_NAMED));
    }
    text
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DefaultedVerb {
    Image,
    Speak,
}

impl DefaultedVerb {
    pub fn setting(self) -> &'static str {
        match self {
            Self::Image => "imageModel",
            Self::Speak => "speechModel",
        }
    }

    fn noun(self) -> &'static str {
        match self {
            Self::Image => "image",
            Self::Speak => "speech",
        }
    }

    fn section(self) -> &'static str {
        match self {
            Self::Image => "Images",
            Self::Speak => "Speech",
        }
    }
}

pub fn explicit_model(
    verb: DefaultedVerb,
    requested: Option<&str>,
    workspace_default: Option<&str>,
) -> Result<String, String> {
    let named = |value: Option<&str>| {
        value
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
    };
    named(requested)
        .or_else(|| named(workspace_default))
        .ok_or_else(|| {
            format!(
                "no {noun} model was named and the workspace has no default: name one, or set `{setting}` (Settings → Models → {section})",
                noun = verb.noun(),
                setting = verb.setting(),
                section = verb.section(),
            )
        })
}

impl Orchestrator {
    pub fn explicit_model_for(
        &self,
        verb: DefaultedVerb,
        requested: Option<&str>,
    ) -> Result<String, String> {
        let settings = self.get_settings();
        let workspace_default = match verb {
            DefaultedVerb::Image => settings.image_model,
            DefaultedVerb::Speak => settings.speech_model,
        };
        explicit_model(verb, requested, workspace_default.as_deref())
    }

    #[doc(hidden)]
    pub fn model_setting_refusal(&self, setting: ModelSetting, value: &str) -> Option<String> {
        let catalog = match self.catalog(&ModelScope::default()) {
            Ok(catalog) => catalog,
            Err(error) => return Some(format!("the model catalog could not be read: {error}")),
        };
        let verb = setting.verb();
        let offer = |requested: &str| {
            catalog
                .offer_for(OfferQuery {
                    requested: Some(requested),
                    ..OfferQuery::new(verb)
                })
                .err()
                .map(|refusal| refusal.to_string())
        };
        if setting != ModelSetting::Decision {
            return offer(value);
        }
        let entry = match AllotmentEntry::parse(value) {
            Ok(entry) => entry,
            Err(error) => return Some(error),
        };
        match self.select_models(
            None,
            &[entry],
            verb,
            &Default::default(),
            Default::default(),
        ) {
            Ok(record) => offer(&model_ref(&record.chosen)),
            Err(SelectionRefusal::NoSupply(_)) => None,
            Err(refusal) => Some(refusal.to_string()),
        }
    }

    pub fn model_setting_standing(&self, setting: ModelSetting) -> SettingStanding {
        let value = setting.stored(&self.get_settings()).map(str::to_string);
        let refusal = value
            .as_deref()
            .and_then(|value| self.model_setting_refusal(setting, value));
        SettingStanding { value, refusal }
    }

    pub(crate) fn refuse_unserved_model_settings(
        &self,
        input: &UpdateSettings,
        before: &Settings,
    ) -> Result<(), String> {
        let mut problems = Vec::new();
        for setting in ModelSetting::ALL {
            if matches!(setting, ModelSetting::Embedding) {
                continue;
            }
            let Some(value) = setting.written(input) else {
                continue;
            };
            if setting.stored(before) == Some(value) {
                continue;
            }
            let Some(why) = self.model_setting_refusal(setting, value) else {
                continue;
            };
            let verb = setting.verb();
            let offers = self
                .catalog(&ModelScope::default())
                .map(|catalog| serving_offers(&catalog, verb, value))
                .unwrap_or_default();
            let instead = if offers.is_empty() {
                format!(
                    "Nothing installed serves {} now. {}",
                    verb.as_str(),
                    fixes(verb)
                )
            } else {
                format!("Offers that serve {} now: {offers}.", verb.as_str())
            };
            problems.push(format!(
                "`{}` was not set to '{value}': {}. {instead}",
                setting.key(),
                why.trim_end().trim_end_matches('.')
            ));
        }
        if problems.is_empty() {
            Ok(())
        } else {
            Err(problems.join("\n"))
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl Orchestrator {
    pub fn store_settings_unchecked_for_test(&self, input: UpdateSettings) {
        crate::config::settings::update_settings(&self.config_dir, input, &self.provider_names())
            .unwrap();
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;

    use crate::models::UpdateSettings;

    pub async fn decision_workspace() -> Orchestrator {
        use crate::backends::typesafe::TYPESAFE_BACKEND_KEY;
        use crate::credentials::{ApiProvider, ProviderAuth};
        let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
        let enabled: Vec<String> = orch
            .enabled_providers()
            .into_iter()
            .filter(|key| key != TYPESAFE_BACKEND_KEY)
            .collect();
        assert!(enabled.iter().any(|key| key == "openrouter"));
        orch.update_settings(UpdateSettings {
            enabled_providers: Some(enabled),
            ..Default::default()
        })
        .unwrap();
        orch.add_account(
            ApiProvider::OpenRouter,
            "OpenRouter".into(),
            ProviderAuth::ApiKey {
                value: "sk-or-test".into(),
            },
            None,
        )
        .unwrap();
        orch.seed_model_catalog_for_test(cairn_models::types::catalog::ProviderModelCatalog {
            backend: "openrouter".into(),
            models: crate::backends::openrouter::decode_decision_models(include_str!(
                "../backends/openrouter/testdata/decisions_models.json"
            ))
            .unwrap(),
            options: Vec::new(),
            refreshed_at: Some(1_790_000_000),
            error: None,
        });
        orch
    }

    pub fn decision_model(value: Option<&str>) -> UpdateSettings {
        UpdateSettings {
            decision_model: Some(value.map(str::to_string)),
            ..Default::default()
        }
    }

    pub fn uninstall(orch: &Orchestrator, key: &str) {
        let enabled = orch
            .enabled_providers()
            .into_iter()
            .filter(|entry| entry != key)
            .collect();
        orch.update_settings(UpdateSettings {
            enabled_providers: Some(enabled),
            ..Default::default()
        })
        .unwrap();
    }
}
