mod alias;
pub use alias::{AliasResolution, ALIAS_RESOLUTION_TTL_SECS};

pub mod complete;
pub mod decide;
pub mod effort;
pub mod embed;
pub mod image;
pub mod relay;
pub mod retention;
pub mod rewind;
pub mod session;
pub mod speak;

use std::fmt;

use cairn_credentials::AccountInfo;
use cairn_domain::decision::MeasuredBy;
pub use cairn_models_types::benchmarks::BenchmarkPlacement;
use cairn_models_types::catalog::{
    DiscoveredModel, Modalities, ModelPricing, ProviderDescriptor, ProviderModelCatalog,
    ServedVerb, Verb, VerbKind,
};
use cairn_models_types::pool::ProviderPoolSnapshot;
use serde::Serialize;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ModelScope {
    pub project_id: Option<String>,
}

impl ModelScope {
    pub fn workspace() -> Self {
        Self::default()
    }

    pub fn project(project_id: impl Into<String>) -> Self {
        Self {
            project_id: Some(project_id.into()),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Catalog {
    pub providers: Vec<CatalogProvider>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CatalogProvider {
    pub descriptor: ProviderDescriptor,
    pub installed: bool,
    pub models: Option<ProviderModelCatalog>,
    pub discovery: Option<DiscoveryActivity>,
    pub serves: Vec<ServedVerb>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub unable: Vec<Unable>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub alias_resolutions: Vec<AliasResolution>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(tag = "state", rename_all = "camelCase")]
pub enum DiscoveryActivity {
    Running,
    Retrying { at: i64 },
}

struct DiscoveryGap {
    detail: String,
    empty: bool,
    failed: bool,
}

pub fn rediscover_call(provider: &str) -> String {
    format!("patch cairn://models/catalog with {{action:\"refresh\", provider:\"{provider}\"}}")
}

fn rediscover_fix(provider: &str) -> String {
    format!(
        "To run {provider}'s discovery now, {}, or refresh its models in Settings → Providers.",
        rediscover_call(provider)
    )
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Unable {
    pub model: String,
    pub verb: VerbKind,
    pub why: String,
}

impl CatalogProvider {
    pub fn serves_for(&self, model: &str) -> Vec<ServedVerb> {
        let declared = self
            .discovered(model)
            .and_then(|discovered| discovered.serves.as_deref());
        self.serves_declared(model, declared)
    }

    pub fn serves(&self, model: &str, verb: VerbKind) -> bool {
        best(&self.serves_for(model), verb).is_some()
    }

    pub fn admit(&self, model: &str, verb: VerbKind) -> Result<ServedVerb, NoOffer> {
        let serves = self.serves_for(model);
        if let Some(served) = best(&serves, verb) {
            return Ok(served);
        }
        let key = self.descriptor.key.as_ref();
        let gap = self
            .discovery_gap(verb)
            .filter(|_| self.discovered(model).is_none());
        let fix = gap.as_ref().map(|_| rediscover_fix(key));
        let detail = if let Some(why) = self.unable_to(model, verb) {
            format!("'{model}' on {key} {why}")
        } else if let Some(gap) = gap {
            gap.detail
        } else if self.discovered(model).is_none() && best(&self.serves, verb).is_none() {
            format!(
                "{key} has not listed '{model}' and serves nothing for a model it has not \
                 listed; refresh its catalog in Settings → Providers, or pick a listed model"
            )
        } else if serves.is_empty() {
            format!("'{model}' on {key} serves nothing Cairn runs")
        } else {
            format!(
                "'{model}' on {key} serves only {}",
                kinds(&serves)
                    .iter()
                    .map(|kind| kind.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };
        Err(NoOffer {
            verb,
            requested: Some(model.to_string()),
            detail: Some(detail),
            ambiguous: false,
            fix,
        })
    }

    pub fn awaits_discovery(&self, verb: VerbKind) -> bool {
        self.discovery_gap(verb).is_some_and(|gap| gap.empty)
    }

    fn discovery_gap(&self, verb: VerbKind) -> Option<DiscoveryGap> {
        let key = self.descriptor.key.as_ref();
        let found = self.models.as_ref();
        let error = found.and_then(|found| found.error.as_deref());
        let empty = found.is_none_or(|found| {
            found.models.is_empty()
                || (found.refreshed_at.is_none() && error.is_some())
                // WHY: Codex declares its image offer apart from its
                // conversation inventory, so a listing with no
                // conversation model is not a discovered catalog.
                || (key == "codex"
                    && matches!(verb, VerbKind::Session | VerbKind::Complete)
                    && !found.models.iter().any(|model| {
                        best(model.serves.as_deref().unwrap_or(&self.serves), verb).is_some()
                    }))
        });
        if !empty && error.is_none() {
            return None;
        }
        let next = match self.discovery {
            Some(DiscoveryActivity::Running) => "; discovery is running now".to_string(),
            Some(DiscoveryActivity::Retrying { at }) => format!(
                "; Cairn retries it at {}",
                chrono::DateTime::from_timestamp(at, 0)
                    .map(|at| at.format("%H:%M:%S UTC").to_string())
                    .unwrap_or_else(|| at.to_string())
            ),
            None => String::new(),
        };
        let detail = match error.map(|error| error.trim_end_matches('.')) {
            None => format!("{key}'s catalog is not discovered yet{next}"),
            Some(error) if empty => {
                format!("{key} is installed, but its model discovery failed: {error}{next}")
            }
            Some(error) => format!(
                "{key}'s last model refresh failed, so its list may be out of date: {error}{next}"
            ),
        };
        Some(DiscoveryGap {
            detail,
            empty,
            failed: error.is_some(),
        })
    }

    pub fn listed(&self, serves: Option<VerbKind>) -> ListedProvider {
        let catalog = self.models.as_ref().map(|found| ProviderModelCatalog {
            backend: found.backend.clone(),
            models: found
                .models
                .iter()
                .filter(|model| {
                    serves.is_none_or(|verb| !model.hidden && self.serves(&model.model, verb))
                })
                .map(|model| DiscoveredModel {
                    serves: Some(self.serves_for(&model.model)),
                    availability: serves
                        .and_then(|verb| model.availability_by_verb.get(&verb).cloned())
                        .or_else(|| model.availability.clone()),
                    ..model.clone()
                })
                .collect(),
            options: found.options.clone(),
            refreshed_at: found.refreshed_at,
            error: found.error.clone(),
        });
        ListedProvider {
            descriptor: self.descriptor.clone(),
            installed: self.installed,
            serves: self.serves.clone(),
            unable: self.unable.clone(),
            discovered: self.models.as_ref().map_or(0, |found| found.models.len()),
            discovery: self.discovery,
            catalog,
        }
    }

    pub fn unable_to(&self, model: &str, verb: VerbKind) -> Option<&str> {
        self.unable
            .iter()
            .find(|unable| unable.model == model && unable.verb == verb)
            .map(|unable| unable.why.as_str())
    }

    fn serves_declared(&self, model: &str, declared: Option<&[ServedVerb]>) -> Vec<ServedVerb> {
        declared
            .unwrap_or(&self.serves)
            .iter()
            .filter(|served| {
                self.descriptor.key != cairn_models_types::catalog::AGY_BACKEND_KEY
                    || served.verb.kind() == VerbKind::Session
            })
            .filter(|served| self.unable_to(model, served.verb.kind()).is_none())
            .cloned()
            .collect()
    }

    fn discovered(&self, model: &str) -> Option<&DiscoveredModel> {
        let models = &self.models.as_ref()?.models;
        models
            .iter()
            .find(|discovered| discovered.model == model || discovered.id == model)
            .or_else(|| {
                if self.descriptor.key != cairn_models_types::catalog::AGY_BACKEND_KEY {
                    return None;
                }
                let base_id = cairn_models_types::catalog::agy_model_spec(model)?.id;
                models
                    .iter()
                    .find(|discovered| discovered.model == base_id || discovered.id == base_id)
            })
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CatalogListing {
    pub verbs: Vec<VerbKind>,
    pub serves: Option<VerbKind>,
    pub selected: Option<ListedOffer>,
    pub providers: Vec<ListedProvider>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ListedOffer {
    pub provider: String,
    pub model: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ListedProvider {
    pub descriptor: ProviderDescriptor,
    pub installed: bool,
    pub serves: Vec<ServedVerb>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub unable: Vec<Unable>,
    pub catalog: Option<ProviderModelCatalog>,
    pub discovered: usize,
    pub discovery: Option<DiscoveryActivity>,
}

fn kinds(serves: &[ServedVerb]) -> Vec<VerbKind> {
    let mut kinds = Vec::new();
    for served in serves {
        let kind = served.verb.kind();
        if !kinds.contains(&kind) {
            kinds.push(kind);
        }
    }
    kinds
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CatalogModel {
    pub catalog_id: String,
    pub display_name: String,
    pub offers: Vec<CatalogOffer>,
    pub aliases: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CatalogOffer {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub availability: Option<cairn_models_types::catalog::ModelAvailability>,
    #[serde(skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub availability_by_verb:
        std::collections::BTreeMap<VerbKind, cairn_models_types::catalog::ModelAvailability>,
    pub provider: String,
    pub model: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub slug: Option<String>,
    pub context_window: Option<i64>,
    pub modalities: Option<Modalities>,
    pub pricing: Option<ModelPricing>,
    pub serves: Vec<ServedVerb>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub serving_account_ids: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub canonical: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub identity_note: Option<String>,
}

impl CatalogOffer {
    pub fn availability_for(
        &self,
        verb: VerbKind,
    ) -> Option<&cairn_models_types::catalog::ModelAvailability> {
        self.availability_by_verb.get(&verb)
    }

    pub fn selected(&self, verb: VerbKind) -> Option<SelectedOffer> {
        Some(SelectedOffer {
            provider: self.provider.clone(),
            model: self.model.clone(),
            served: best(&self.serves, verb)?,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OfferQuery<'a> {
    pub verb: VerbKind,
    pub requested: Option<&'a str>,
    pub provider: Option<&'a str>,
    pub account: Option<&'a str>,
}

impl<'a> OfferQuery<'a> {
    pub fn new(verb: VerbKind) -> Self {
        Self {
            verb,
            requested: None,
            provider: None,
            account: None,
        }
    }

    fn admits_provider(&self, key: &str) -> bool {
        self.provider.is_none_or(|provider| provider == key)
    }

    fn admits_offer(&self, offer: &CatalogOffer) -> bool {
        self.admits_provider(&offer.provider)
            && self.account.is_none_or(|account| {
                offer.serving_account_ids.is_empty()
                    || offer.serving_account_ids.iter().any(|id| id == account)
            })
    }

    fn narrowing(&self) -> Option<String> {
        match (self.provider, self.account) {
            (Some(provider), Some(account)) => {
                Some(format!("provider {provider} and account {account}"))
            }
            (Some(provider), None) => Some(format!("provider {provider}")),
            (None, Some(account)) => Some(format!("account {account}")),
            (None, None) => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectedOffer {
    pub provider: String,
    pub model: String,
    pub served: ServedVerb,
}

impl SelectedOffer {
    pub fn completion_segments(&self) -> Option<&cairn_models_types::catalog::SegmentCapabilities> {
        match &self.served.verb {
            Verb::Complete(capabilities) if capabilities.supports_segments => Some(capabilities),
            _ => None,
        }
    }

    pub fn measured_by(&self) -> Option<MeasuredBy> {
        match &self.served.verb {
            Verb::Decide(capabilities) => Some(capabilities.measured_by),
            Verb::Complete(_)
            | Verb::Session
            | Verb::Image(_)
            | Verb::Speak(_)
            | Verb::Embed(_) => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NoOffer {
    pub verb: VerbKind,
    pub requested: Option<String>,
    pub detail: Option<String>,
    pub ambiguous: bool,
    pub fix: Option<String>,
}

impl fmt::Display for NoOffer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let (true, Some(detail)) = (self.ambiguous, &self.detail) {
            return write!(f, "{detail}.");
        }
        let capable = capable(self.verb);
        match (&self.requested, &self.detail) {
            (Some(requested), _) => write!(f, "No {capable} model serves '{requested}'")?,
            (None, Some(_)) => write!(f, "No {capable} model is available")?,
            (None, None) => write!(f, "No {capable} model is configured")?,
        }
        if let Some(detail) = &self.detail {
            write!(f, ": {detail}")?;
        }
        write!(
            f,
            ". {}",
            self.fix.as_deref().unwrap_or_else(|| fixes(self.verb))
        )
    }
}

impl std::error::Error for NoOffer {}

const CONVERSATION_FIXES: &str =
    "To fix it, install or configure a provider in Settings → Providers.";

fn capable(verb: VerbKind) -> &'static str {
    match verb {
        VerbKind::Complete => "completion-capable",
        VerbKind::Session => "session-capable",
        VerbKind::Decide => "decision-capable",
        VerbKind::Embed => "embedding-capable",
        VerbKind::Image => "image-capable",
        VerbKind::Speak => "speech-capable",
    }
}

fn cannot(verb: VerbKind) -> &'static str {
    match verb {
        VerbKind::Complete => "cannot serve completions",
        VerbKind::Session => "cannot run sessions",
        VerbKind::Decide => "cannot answer decisions",
        VerbKind::Embed => "cannot embed",
        VerbKind::Image => "cannot generate images",
        VerbKind::Speak => "cannot speak",
    }
}

pub fn fixes(verb: VerbKind) -> &'static str {
    match verb {
        VerbKind::Complete | VerbKind::Session => CONVERSATION_FIXES,
        VerbKind::Decide => decide::DECISION_FIXES,
        VerbKind::Embed => embed::EMBED_FIXES,
        VerbKind::Image => image::IMAGE_FIXES,
        VerbKind::Speak => speak::SPEECH_FIXES,
    }
}

fn preference(served: &ServedVerb) -> u8 {
    match &served.verb {
        Verb::Decide(capabilities) => match capabilities.measured_by {
            MeasuredBy::Native => 0,
            MeasuredBy::Logprobs => 1,
        },
        Verb::Speak(capabilities) => match capabilities.input {
            speak::InputStreaming::Native => 0,
            speak::InputStreaming::Segmented => 1,
        },
        Verb::Complete(_) | Verb::Session | Verb::Image(_) | Verb::Embed(_) => 0,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tier {
    Qualified,
    Spelled,
    Canonical,
}

fn offer_matches_native(offer: &CatalogOffer, native: &str) -> bool {
    offer.model == native
        || (offer.provider == cairn_models_types::catalog::AGY_BACKEND_KEY
            && cairn_models_types::catalog::agy_model_spec(native)
                .is_some_and(|spec| spec.id == offer.model))
}

fn agy_effort_slug_refusal(
    verb: VerbKind,
    requested: &str,
    provider: Option<&str>,
    native: &str,
) -> Option<NoOffer> {
    use cairn_models_types::catalog::{split_agy_slug, AGY_BACKEND_KEY};
    if provider.is_some_and(|provider| provider != AGY_BACKEND_KEY) {
        return None;
    }
    let (spec, Some(effort)) = split_agy_slug(native)? else {
        return None;
    };
    if effort == spec.default_effort {
        return None;
    }
    Some(NoOffer {
        verb,
        requested: Some(requested.to_string()),
        detail: Some(format!(
            "{AGY_BACKEND_KEY} offers '{id}', whose effort is set separately: \
             pin '{id}' and set the agent's effort to {effort}",
            id = spec.id
        )),
        ambiguous: false,
        fix: None,
    })
}

fn matching_offers(
    models: &[CatalogModel],
    requested: &str,
    qualifier: Option<&str>,
    native: &str,
) -> (Tier, Vec<CatalogOffer>) {
    let names_offer = |offer: &CatalogOffer| {
        qualifier.is_some_and(|key| offer.provider == key && offer_matches_native(offer, native))
    };
    let spells = |offer: &CatalogOffer| {
        offer_matches_native(offer, requested) || offer.slug.as_deref() == Some(requested)
    };
    let offers = || models.iter().flat_map(|model| &model.offers);
    let tier = if offers().any(names_offer) {
        Tier::Qualified
    } else if offers().any(spells) {
        Tier::Spelled
    } else {
        Tier::Canonical
    };
    let matching = models
        .iter()
        .flat_map(|model| {
            model.offers.iter().filter(move |offer| match tier {
                Tier::Qualified => names_offer(offer),
                Tier::Spelled => spells(offer),
                Tier::Canonical => model.catalog_id == requested,
            })
        })
        .cloned()
        .collect();
    (tier, matching)
}

fn exact_offers(
    models: &[CatalogModel],
    query: &OfferQuery<'_>,
    requested: &str,
    qualifier: Option<&str>,
    native: &str,
) -> (Vec<CatalogOffer>, Vec<SelectedOffer>) {
    let (tier, named) = matching_offers(models, requested, qualifier, native);
    let admitted = |offers: &mut dyn Iterator<Item = &CatalogOffer>| -> Vec<CatalogOffer> {
        offers
            .filter(|offer| query.admits_offer(offer))
            .cloned()
            .collect()
    };
    let mut matching = admitted(&mut named.iter());
    if matching.is_empty() && tier == Tier::Spelled {
        matching = admitted(
            &mut models
                .iter()
                .filter(|model| model.offers.iter().any(|offer| named.contains(offer)))
                .flat_map(|model| &model.offers),
        );
    }
    let mut capable: Vec<SelectedOffer> = matching
        .iter()
        .filter_map(|offer| offer.selected(query.verb))
        .collect();
    capable.sort_by_key(|offer| preference(&offer.served));
    (matching, capable)
}

fn ambiguity(requested: &str, capable: &[SelectedOffer]) -> Option<String> {
    let mut providers: Vec<&str> = capable
        .iter()
        .map(|offer| offer.provider.as_str())
        .collect();
    providers.sort_unstable();
    providers.dedup();
    if providers.len() < 2 {
        return None;
    }
    let named: Vec<String> = providers
        .iter()
        .map(|provider| {
            let mut names: Vec<String> = capable
                .iter()
                .filter(|offer| offer.provider == *provider)
                .map(|offer| format!("{provider}/{}", offer.model))
                .collect();
            names.dedup();
            format!("{provider} ({})", names.join(", "))
        })
        .collect();
    let (last, rest) = named.split_last()?;
    Some(format!(
        "'{requested}' is offered by {} and {last}: name one",
        rest.join(", ")
    ))
}

pub fn ambiguous(verb: VerbKind, requested: &str, capable: &[SelectedOffer]) -> Option<NoOffer> {
    ambiguity(requested, capable).map(|detail| NoOffer {
        verb,
        requested: Some(requested.to_string()),
        detail: Some(detail),
        ambiguous: true,
        fix: None,
    })
}

fn best(serves: &[ServedVerb], verb: VerbKind) -> Option<ServedVerb> {
    serves
        .iter()
        .filter(|served| served.verb.kind() == verb)
        .min_by_key(|served| preference(served))
        .cloned()
}

impl Catalog {
    pub fn installed(&self) -> impl Iterator<Item = &CatalogProvider> {
        self.providers.iter().filter(|provider| provider.installed)
    }

    pub fn listing(&self, serves: Option<VerbKind>) -> CatalogListing {
        CatalogListing {
            verbs: VerbKind::ALL.to_vec(),
            serves,
            selected: serves
                .and_then(|verb| self.offer_for(OfferQuery::new(verb)).ok())
                .map(|offer| ListedOffer {
                    provider: offer.provider,
                    model: offer.model,
                }),
            providers: self
                .providers
                .iter()
                .map(|provider| provider.listed(serves))
                .collect(),
        }
    }

    pub fn models(&self) -> Vec<CatalogModel> {
        let mut out: Vec<CatalogModel> = Vec::new();
        let mut place =
            |catalog_id: String, display_name: &str, offer: CatalogOffer, aliases: Vec<String>| {
                let entry = match out.iter_mut().position(|m| m.catalog_id == catalog_id) {
                    Some(index) => &mut out[index],
                    None => {
                        out.push(CatalogModel {
                            catalog_id,
                            display_name: display_name.to_string(),
                            offers: Vec::new(),
                            aliases: Vec::new(),
                        });
                        out.last_mut().expect("just pushed")
                    }
                };
                if !entry
                    .offers
                    .iter()
                    .any(|o| o.provider == offer.provider && o.model == offer.model)
                {
                    entry.offers.push(offer);
                }
                for alias in aliases {
                    if alias != entry.catalog_id && !entry.aliases.contains(&alias) {
                        entry.aliases.push(alias);
                    }
                }
            };

        for provider in self.installed() {
            let key = provider.descriptor.key.as_ref();
            let discovered = provider
                .models
                .as_ref()
                .map(|catalog| catalog.models.as_slice())
                .unwrap_or_default();
            for model in discovered.iter().filter(|model| !model.hidden) {
                let canonical = provider.canonical(&model.model);
                let catalog_id = canonical
                    .clone()
                    .unwrap_or_else(|| format!("{key}/{}", model.model));
                let slug = model.canonical_slug.clone().filter(|slug| !slug.is_empty());
                let mut aliases = vec![model.model.clone()];
                aliases.extend(slug.iter().cloned());
                place(
                    catalog_id,
                    &model.display_name,
                    CatalogOffer {
                        availability: model.availability.clone(),
                        availability_by_verb: model.availability_by_verb.clone(),
                        provider: key.to_string(),
                        model: model.model.clone(),
                        slug,
                        context_window: model.context_window,
                        modalities: model.modalities.clone(),
                        pricing: model.pricing.clone(),
                        serves: provider.serves_declared(&model.model, model.serves.as_deref()),
                        serving_account_ids: model.serving_account_ids.clone(),
                        canonical,
                        identity_note: provider.identity_note(&model.model),
                    },
                    aliases,
                );
            }
        }
        out
    }

    pub fn benchmark(&self, provider: &str, model: &str) -> Option<BenchmarkPlacement> {
        let canonical = match self.providers.iter().find(|p| p.descriptor.key == provider) {
            Some(found) => found.canonical(model),
            None => {
                cairn_models_types::identity::for_offer(provider, model, None).map(str::to_string)
            }
        }?;
        cairn_models_types::benchmarks::shipped()
            .model(&canonical)
            .cloned()
    }

    pub fn offers_named(&self, name: &str) -> Vec<CatalogOffer> {
        let name = name.trim();
        if name.is_empty() {
            return Vec::new();
        }
        let (qualifier, native) = self.qualified_by(name);
        matching_offers(&self.models(), name, qualifier, native).1
    }

    pub fn provider(&self, key: &str) -> Option<&CatalogProvider> {
        self.installed()
            .find(|provider| provider.descriptor.key.as_ref() == key)
    }

    pub fn offers_serving(&self, verb: VerbKind) -> Vec<SelectedOffer> {
        self.candidates(&OfferQuery::new(verb))
    }

    pub fn offer_for(&self, query: OfferQuery<'_>) -> Result<SelectedOffer, NoOffer> {
        self.ranked(&query).map(|mut offers| offers.remove(0))
    }

    pub fn pinned_offer(&self, query: OfferQuery<'_>) -> Result<SelectedOffer, NoOffer> {
        let verb = query.verb;
        let Some(requested) = query
            .requested
            .map(str::trim)
            .filter(|value| !value.is_empty())
        else {
            return Err(NoOffer {
                verb,
                requested: None,
                detail: Some("an edit names the model it pins".to_string()),
                ambiguous: false,
                fix: None,
            });
        };
        let models = self.models();
        let (qualifier, native) = self.qualified_by(requested);
        if let Some(refusal) =
            agy_effort_slug_refusal(verb, requested, qualifier.or(query.provider), native)
        {
            return Err(refusal);
        }
        let exact = OfferQuery {
            requested: Some(requested),
            provider: match qualifier {
                Some(key)
                    if models.iter().flat_map(|model| &model.offers).any(|offer| {
                        offer.provider == key && offer_matches_native(offer, native)
                    }) =>
                {
                    Some(key)
                }
                _ => query.provider,
            },
            ..query
        };
        if !exact_offers(&models, &exact, requested, qualifier, native)
            .0
            .is_empty()
        {
            return self.offer_for(exact);
        }

        let mut case_variants: Vec<String> = Vec::new();
        {
            let mut spell = |name: &str| {
                if name.eq_ignore_ascii_case(requested)
                    && !case_variants.iter().any(|seen| seen == name)
                {
                    case_variants.push(name.to_string());
                }
            };
            for model in &models {
                for offer in &model.offers {
                    spell(&format!("{}/{}", offer.provider, offer.model));
                }
                let admitted: Vec<&CatalogOffer> = model
                    .offers
                    .iter()
                    .filter(|offer| query.admits_offer(offer))
                    .collect();
                if admitted.is_empty() {
                    continue;
                }
                spell(&model.catalog_id);
                for alias in &model.aliases {
                    spell(alias);
                }
                for offer in admitted {
                    spell(&offer.model);
                    if let Some(slug) = &offer.slug {
                        spell(slug);
                    }
                }
            }
        }

        let mut pinned: Vec<SelectedOffer> = Vec::new();
        let mut refused: Option<NoOffer> = None;
        for spelling in &case_variants {
            match self.pinned_offer(OfferQuery {
                requested: Some(spelling),
                ..query
            }) {
                Ok(offer) => {
                    if !pinned.contains(&offer) {
                        pinned.push(offer);
                    }
                }
                Err(refusal) if refusal.ambiguous => {
                    let spelled = OfferQuery {
                        requested: Some(spelling),
                        ..query
                    };
                    let (qualifier, native) = self.qualified_by(spelling);
                    let (_, capable) = exact_offers(&models, &spelled, spelling, qualifier, native);
                    return Err(NoOffer {
                        requested: Some(requested.to_string()),
                        detail: ambiguity(requested, &capable).or(refusal.detail),
                        ..refusal
                    });
                }
                Err(refusal) => {
                    refused.get_or_insert(refusal);
                }
            }
        }
        match pinned.len() {
            0 => Err(refused.unwrap_or_else(|| self.unoffered(&exact, requested))),
            1 => Ok(pinned.remove(0)),
            _ => {
                let detail = ambiguity(requested, &pinned).unwrap_or_else(|| {
                    let named: Vec<String> = pinned
                        .iter()
                        .map(|offer| format!("{}/{}", offer.provider, offer.model))
                        .collect();
                    format!(
                        "'{requested}' matches {} only by case: name one",
                        named.join(" and ")
                    )
                });
                Err(NoOffer {
                    verb,
                    requested: Some(requested.to_string()),
                    detail: Some(detail),
                    ambiguous: true,
                    fix: None,
                })
            }
        }
    }

    fn unlisted(&self, query: &OfferQuery<'_>, requested: &str) -> (String, Option<String>) {
        let nothing = format!("no installed provider offers '{requested}'");
        if let Some(provider) = self.qualified_by(requested).0.or(query.provider) {
            let gap = self
                .provider(provider)
                .and_then(|known| known.discovery_gap(query.verb));
            return match gap {
                Some(gap) if gap.empty && gap.failed => {
                    (gap.detail, Some(rediscover_fix(provider)))
                }
                Some(gap) => (
                    format!("{nothing}; {}", gap.detail),
                    Some(rediscover_fix(provider)),
                ),
                None => (nothing, None),
            };
        }
        let (failed, fix) = self.failed_discoveries(query);
        let detail = std::iter::once(nothing)
            .chain(failed)
            .collect::<Vec<_>>()
            .join("; ");
        (detail, fix)
    }

    fn failed_discoveries(&self, query: &OfferQuery<'_>) -> (Vec<String>, Option<String>) {
        let failed: Vec<(&str, String)> = self
            .installed()
            .filter(|provider| query.admits_provider(&provider.descriptor.key))
            .filter_map(|provider| {
                let gap = provider
                    .discovery_gap(query.verb)
                    .filter(|gap| gap.failed)?;
                Some((provider.descriptor.key.as_ref(), gap.detail))
            })
            .collect();
        let fix = failed.first().map(|(provider, _)| rediscover_fix(provider));
        (failed.into_iter().map(|(_, detail)| detail).collect(), fix)
    }

    pub fn nothing_serves(&self, verb: VerbKind) -> NoOffer {
        let (failed, fix) = self.failed_discoveries(&OfferQuery::new(verb));
        NoOffer {
            verb,
            requested: None,
            detail: (!failed.is_empty()).then(|| failed.join("; ")),
            ambiguous: false,
            fix,
        }
    }

    fn unoffered(&self, query: &OfferQuery<'_>, requested: &str) -> NoOffer {
        const NAMES_IN_REFUSAL: usize = 12;
        let (mut detail, fix) = self.unlisted(query, requested);
        let provider = self.qualified_by(requested).0.or(query.provider);
        if let Some(provider) = provider {
            let offers = self.candidates(&OfferQuery {
                requested: None,
                provider: Some(provider),
                ..*query
            });
            let names = self.request_names(&offers);
            if !names.is_empty() {
                detail.push_str(&format!(
                    "; {provider} offers {}",
                    names[..names.len().min(NAMES_IN_REFUSAL)].join(", ")
                ));
                if names.len() > NAMES_IN_REFUSAL {
                    detail.push_str(&format!(
                        " and {} more (cairn://models/catalog lists them)",
                        names.len() - NAMES_IN_REFUSAL
                    ));
                }
            }
        }
        NoOffer {
            verb: query.verb,
            requested: Some(requested.to_string()),
            detail: Some(detail),
            ambiguous: false,
            fix,
        }
    }

    pub fn admitting_offer<A, E: fmt::Display>(
        &self,
        query: OfferQuery<'_>,
        admit: impl Fn(&SelectedOffer) -> Result<A, E>,
    ) -> Result<(SelectedOffer, A), NoOffer> {
        let ranked = self.ranked(&query)?;
        let mut declined = Vec::new();
        for offer in ranked {
            match admit(&offer) {
                Ok(admitted) => return Ok((offer, admitted)),
                Err(why) => declined.push(format!("{} on {}: {why}", offer.model, offer.provider)),
            }
        }
        let mut detail = declined
            .iter()
            .take(3)
            .cloned()
            .collect::<Vec<_>>()
            .join("; ");
        if declined.len() > 3 {
            detail.push_str(&format!("; and {} more", declined.len() - 3));
        }
        let requested = query
            .requested
            .map(str::trim)
            .filter(|value| !value.is_empty());
        if requested.is_some() {
            let would: Vec<String> = self
                .candidates(&OfferQuery {
                    requested: None,
                    ..query
                })
                .into_iter()
                .filter(|offer| admit(offer).is_ok())
                .take(3)
                .map(|offer| format!("{}/{}", offer.provider, offer.model))
                .collect();
            if !would.is_empty() {
                detail.push_str(&format!("; offers that would: {}", would.join(", ")));
            }
        }
        Err(NoOffer {
            verb: query.verb,
            requested: requested.map(str::to_string),
            detail: Some(detail),
            ambiguous: false,
            fix: None,
        })
    }

    fn ranked(&self, query: &OfferQuery<'_>) -> Result<Vec<SelectedOffer>, NoOffer> {
        let query = *query;
        let verb = query.verb;
        let requested = query
            .requested
            .map(str::trim)
            .filter(|value| !value.is_empty());
        let refuse = |detail: Option<String>| NoOffer {
            verb,
            requested: requested.map(str::to_string),
            detail,
            ambiguous: false,
            fix: None,
        };
        let Some(requested) = requested else {
            return Some(self.candidates(&query))
                .filter(|candidates| !candidates.is_empty())
                .ok_or_else(|| {
                    let unable: Vec<String> = self
                        .installed()
                        .filter(|provider| query.admits_provider(&provider.descriptor.key))
                        .flat_map(|provider| {
                            let mut unable: Vec<&Unable> = provider
                                .unable
                                .iter()
                                .filter(|unable| unable.verb == verb)
                                .collect();
                            unable.sort_by(|a, b| a.model.cmp(&b.model));
                            unable.into_iter().map(move |unable| {
                                format!(
                                    "{} on {} {}",
                                    unable.model, provider.descriptor.key, unable.why
                                )
                            })
                        })
                        .collect();
                    let (mut reasons, fix) = self.failed_discoveries(&query);
                    if !unable.is_empty() {
                        reasons.insert(
                            0,
                            format!(
                                "every offer that could was seen unable ({})",
                                unable.join("; ")
                            ),
                        );
                    }
                    NoOffer {
                        fix,
                        ..refuse((!reasons.is_empty()).then(|| reasons.join("; ")))
                    }
                });
        };

        let (qualifier, native) = self.qualified_by(requested);

        let models = self.models();
        let (matching, capable) = exact_offers(&models, &query, requested, qualifier, native);
        if matching.is_empty() {
            let mut outside: Vec<String> = matching_offers(&models, requested, qualifier, native)
                .1
                .iter()
                .map(|offer| format!("{}/{}", offer.provider, offer.model))
                .collect();
            outside.dedup();
            return Err(match query.narrowing() {
                Some(narrowing) if !outside.is_empty() => refuse(Some(format!(
                    "'{requested}' names {}, outside {narrowing}, and that model has no offer within it",
                    outside.join(" and ")
                ))),
                _ => {
                    let (detail, fix) = self.unlisted(&query, requested);
                    NoOffer {
                        fix,
                        ..refuse(Some(detail))
                    }
                }
            });
        }
        if capable.is_empty() {
            let mut providers: Vec<String> = Vec::new();
            for offer in &matching {
                let named = if offer.model == native || offer.slug.as_deref() == Some(requested) {
                    offer.provider.clone()
                } else {
                    format!("{} (as '{}')", offer.provider, offer.model)
                };
                if !providers.contains(&named) {
                    providers.push(named);
                }
            }
            return Err(refuse(Some(format!(
                "'{requested}' is offered only by {}, which {}{}",
                providers.join(", "),
                cannot(verb),
                self.observed_unable(
                    verb,
                    matching
                        .iter()
                        .map(|offer| (offer.provider.as_str(), offer.model.as_str()))
                )
            ))));
        }
        if let Some(refusal) = ambiguous(verb, requested, &capable) {
            return Err(refusal);
        }
        Ok(capable)
    }

    fn qualified_by<'r>(&self, requested: &'r str) -> (Option<&'r str>, &'r str) {
        match requested.split_once('/') {
            Some((provider, rest))
                if self
                    .installed()
                    .any(|candidate| candidate.descriptor.key.as_ref() == provider) =>
            {
                (Some(provider), rest)
            }
            _ => (None, requested),
        }
    }

    pub fn request_names(&self, offers: &[SelectedOffer]) -> Vec<String> {
        let models = self.models();
        offers
            .iter()
            .map(|offer| {
                let name = offer.model.as_str();
                let (qualifier, native) = self.qualified_by(name);
                let query = OfferQuery::new(offer.served.verb.kind());
                let (_, capable) = exact_offers(&models, &query, name, qualifier, native);
                let alone = ambiguity(name, &capable).is_none()
                    && capable.first().is_some_and(|first| {
                        first.provider == offer.provider && first.model == offer.model
                    });
                if alone {
                    offer.model.clone()
                } else {
                    format!("{}/{}", offer.provider, offer.model)
                }
            })
            .collect()
    }

    fn candidates(&self, query: &OfferQuery<'_>) -> Vec<SelectedOffer> {
        let mut offers: Vec<SelectedOffer> = self
            .models()
            .into_iter()
            .flat_map(|model| model.offers)
            .filter(|offer| query.admits_offer(offer))
            .filter_map(|offer| offer.selected(query.verb))
            .collect();
        let discovery_order: std::collections::HashMap<_, _> = self
            .installed()
            .enumerate()
            .flat_map(|(provider_index, provider)| {
                let key = provider.descriptor.key.as_ref();
                provider
                    .models
                    .as_ref()
                    .into_iter()
                    .flat_map(|catalog| catalog.models.iter().enumerate())
                    .map(move |(model_index, model)| {
                        ((key, model.model.as_str()), (provider_index, model_index))
                    })
            })
            .collect();
        offers.sort_by_key(|offer| {
            (
                preference(&offer.served),
                discovery_order[&(offer.provider.as_str(), offer.model.as_str())],
            )
        });
        offers
    }

    fn observed_unable<'a>(
        &self,
        verb: VerbKind,
        offers: impl Iterator<Item = (&'a str, &'a str)>,
    ) -> String {
        let reasons: Vec<String> = offers
            .filter_map(|(key, model)| {
                let provider = self
                    .providers
                    .iter()
                    .find(|provider| provider.descriptor.key.as_ref() == key)?;
                let why = provider.unable_to(model, verb)?;
                Some(format!("{model} on {key} {why}"))
            })
            .collect();
        if reasons.is_empty() {
            String::new()
        } else {
            format!(" ({})", reasons.join("; "))
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionView {
    pub session_id: Option<String>,
    pub run_id: String,
    pub node_uri: Option<String>,
    pub provider: String,
    pub model: Option<String>,
    pub account_id: Option<String>,
    pub backend_session_id: Option<String>,
    pub state: SessionState,
    pub host: String,
    pub pid: Option<u32>,
    pub cpu_priority: Option<cairn_platform::priority::CpuPriority>,
    pub started_at: Option<i64>,
}

impl SessionView {
    pub fn key(&self) -> &str {
        self.session_id.as_deref().unwrap_or(&self.run_id)
    }

    pub fn is_addressed_by(&self, id: &str) -> bool {
        self.session_id.as_deref() == Some(id) || self.run_id == id
    }
}

pub const LOCAL_HOST: &str = "local";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum SessionState {
    Busy,
    Warm,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestsQuery {
    pub client: Option<String>,
    pub hours: u32,
    pub limit: Option<usize>,
}

impl Default for RequestsQuery {
    fn default() -> Self {
        Self {
            client: None,
            hours: 24,
            limit: Some(200),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestRecord {
    pub id: String,
    // WHY: Unix milliseconds; the serialized field name is fixed, so the unit cannot ride in it.
    pub at: i64,
    pub door: String,
    pub client_id: Option<String>,
    pub client: Option<String>,
    pub model_asked: Option<String>,
    pub model: Option<String>,
    pub provider: Option<String>,
    pub account_id: Option<String>,
    pub status: i64,
    pub stream: bool,
    pub input_tokens: Option<i64>,
    pub output_tokens: Option<i64>,
    pub cached_tokens: Option<i64>,
    pub cost: Option<f64>,
    pub latency_ms: i64,
    pub wait_ms: Option<i64>,
    pub outcome: String,
    pub grant_id: Option<String>,
    pub detail: Option<String>,
}

pub trait Models: Send + Sync {
    fn catalog(&self, scope: &ModelScope) -> Result<Catalog, String>;

    fn catalog_listing(
        &self,
        scope: &ModelScope,
        serves: Option<VerbKind>,
    ) -> Result<CatalogListing, String> {
        Ok(self.catalog(scope)?.listing(serves))
    }

    fn accounts(&self, scope: &ModelScope) -> Result<Vec<AccountInfo>, String>;

    fn usage(
        &self,
        scope: &ModelScope,
        provider: Option<&str>,
    ) -> Result<Vec<ProviderPoolSnapshot>, String>;

    fn requests(&self, query: &RequestsQuery) -> Result<Vec<RequestRecord>, String>;

    fn sessions(&self) -> Vec<SessionView>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_models_types::catalog::{claude_models, descriptor, DiscoveredModel, Wire};

    fn model(id: &str, slug: Option<&str>) -> DiscoveredModel {
        let mut model = claude_models().remove(0);
        model.id = id.to_string();
        model.model = id.to_string();
        model.display_name = id.to_string();
        model.canonical_slug = slug.map(str::to_string);
        model.context_window = Some(128_000);
        model
    }

    fn provider(key: &str, models: Option<Vec<DiscoveredModel>>) -> CatalogProvider {
        CatalogProvider {
            descriptor: descriptor(key).expect("shipped").clone(),
            installed: true,
            models: models.map(|models| ProviderModelCatalog {
                backend: key.to_string(),
                models,
                options: Vec::new(),
                refreshed_at: Some(1),
                error: None,
            }),
            serves: Vec::new(),
            unable: Vec::new(),
            discovery: None,
            alias_resolutions: Vec::new(),
        }
    }

    fn decision_wire(method: MeasuredBy) -> Wire {
        match method {
            MeasuredBy::Native => Wire::OpenAiDecisions,
            MeasuredBy::Logprobs => Wire::OpenAiChatCompletions,
        }
    }

    fn deciding(mut provider: CatalogProvider, method: MeasuredBy) -> CatalogProvider {
        provider.serves = vec![ServedVerb {
            verb: Verb::Decide(cairn_models_types::decision::DecideCapabilities::measured(
                method,
            )),
            wire: decision_wire(method),
        }];
        provider
    }

    fn over_systemone(mut provider: CatalogProvider, method: MeasuredBy) -> CatalogProvider {
        provider.serves = vec![ServedVerb {
            verb: Verb::Decide(cairn_models_types::decision::DecideCapabilities::measured(
                method,
            )),
            wire: Wire::SystemOne,
        }];
        provider
    }

    fn conversing(mut provider: CatalogProvider) -> CatalogProvider {
        provider.serves = ServedVerb::conversation(Wire::OpenAiChatCompletions);
        provider
    }

    fn decide(catalog: &Catalog, requested: Option<&str>) -> Result<SelectedOffer, NoOffer> {
        catalog.offer_for(OfferQuery {
            requested,
            ..OfferQuery::new(VerbKind::Decide)
        })
    }

    fn decision(provider: &str, model: &str, method: MeasuredBy) -> SelectedOffer {
        SelectedOffer {
            provider: provider.into(),
            model: model.into(),
            served: ServedVerb {
                verb: Verb::Decide(cairn_models_types::decision::DecideCapabilities::measured(
                    method,
                )),
                wire: decision_wire(method),
            },
        }
    }

    fn unable(model: &str, why: &str) -> Unable {
        Unable {
            model: model.into(),
            verb: VerbKind::Decide,
            why: why.into(),
        }
    }

    fn custom(account: &str, models: &[&str]) -> CatalogProvider {
        let key = cairn_models_types::catalog::custom_key(account);
        CatalogProvider {
            descriptor: cairn_models_types::catalog::custom_descriptor(
                &cairn_models_types::catalog::CustomProvider {
                    account_id: account.to_string(),
                    display_name: account.to_string(),
                },
            ),
            installed: true,
            models: Some(ProviderModelCatalog {
                backend: key,
                models: models.iter().map(|id| model(id, None)).collect(),
                options: Vec::new(),
                refreshed_at: Some(1),
                error: None,
            }),
            serves: Vec::new(),
            unable: Vec::new(),
            discovery: None,
            alias_resolutions: Vec::new(),
        }
    }

    #[test]
    fn a_name_reaches_offers_by_catalog_id_native_id_or_qualifier() {
        let catalog = Catalog {
            providers: vec![
                provider(
                    "openrouter",
                    Some(vec![model(
                        "deepseek/deepseek-v4-flash",
                        Some("deepseek/deepseek-v4-flash-20260901"),
                    )]),
                ),
                custom("acc_hub", &["deepseek/deepseek-v4-flash"]),
            ],
        };
        let providers = |name: &str| {
            catalog
                .offers_named(name)
                .into_iter()
                .map(|offer| offer.provider)
                .collect::<Vec<_>>()
        };
        assert_eq!(
            providers("deepseek/deepseek-v4-flash"),
            ["openrouter", "custom:acc_hub"]
        );
        assert_eq!(
            providers("deepseek/deepseek-v4-flash-20260901"),
            ["openrouter"]
        );
        assert_eq!(
            providers("openrouter/deepseek/deepseek-v4-flash"),
            ["openrouter"]
        );
        assert!(providers("big").is_empty());
        assert!(providers("openrouter/big").is_empty());
        assert!(providers(" ").is_empty());
    }

    fn subscription_only() -> Catalog {
        Catalog {
            providers: vec![provider("claude", Some(claude_models()))],
        }
    }

    #[test]
    fn offers_state_what_their_provider_serves() {
        let catalog = Catalog {
            providers: vec![
                provider("claude", Some(claude_models())),
                deciding(custom("acc_sparks", &["gemma4-26b"]), MeasuredBy::Logprobs),
            ],
        };
        let models = catalog.models();
        assert_eq!(
            find(&models, "claude/opus").offers[0].selected(VerbKind::Decide),
            None
        );
        let gemma = find(&models, "custom:acc_sparks/gemma4-26b");
        assert_eq!(
            gemma.offers[0]
                .selected(VerbKind::Decide)
                .and_then(|offer| offer.measured_by()),
            Some(MeasuredBy::Logprobs)
        );
        let json = serde_json::to_value(&gemma.offers[0]).unwrap();
        assert_eq!(
            json["serves"],
            serde_json::json!([{ "verb": "decide", "measuredBy": "logprobs", "wire": "openai-chat" }])
        );
    }

    #[test]
    fn a_systemone_offer_is_measured_as_it_declares() {
        let catalog = Catalog {
            providers: vec![
                over_systemone(custom("acc_omlx", &["qwen3-8b"]), MeasuredBy::Logprobs),
                over_systemone(custom("acc_clef", &["clef-1"]), MeasuredBy::Native),
            ],
        };
        let offers = catalog.offers_serving(VerbKind::Decide);
        let measured: Vec<_> = offers
            .iter()
            .map(|offer| (offer.model.as_str(), offer.served.wire, offer.measured_by()))
            .collect();
        assert!(measured.contains(&("qwen3-8b", Wire::SystemOne, Some(MeasuredBy::Logprobs))));
        assert!(measured.contains(&("clef-1", Wire::SystemOne, Some(MeasuredBy::Native))));
        assert_eq!(decide(&catalog, None).unwrap().model, "clef-1");
    }

    #[test]
    fn an_unset_decision_model_takes_a_native_offer_before_a_logprobs_one() {
        let catalog = Catalog {
            providers: vec![
                deciding(custom("acc_sparks", &["gemma4-26b"]), MeasuredBy::Logprobs),
                deciding(
                    custom("acc_gateway", &["typesafe-ai/jev"]),
                    MeasuredBy::Native,
                ),
            ],
        };
        assert_eq!(
            decide(&catalog, None).unwrap(),
            decision("custom:acc_gateway", "typesafe-ai/jev", MeasuredBy::Native)
        );
        assert_eq!(
            decide(&catalog, Some("  ")).unwrap().provider,
            "custom:acc_gateway"
        );
    }

    #[test]
    fn a_provider_qualified_native_id_selects_that_providers_offer() {
        let mut jev = model("typesafe/jev-1.14", Some("typesafe/jev-1.14-20261014"));
        jev.serves = Some(vec![ServedVerb {
            verb: Verb::Decide(cairn_models_types::decision::DecideCapabilities::measured(
                MeasuredBy::Native,
            )),
            wire: Wire::SystemOne,
        }]);
        let catalog = Catalog {
            providers: vec![
                deciding(
                    custom("acc_gateway", &["typesafe/jev-1.14"]),
                    MeasuredBy::Native,
                ),
                provider("openrouter", Some(vec![jev])),
            ],
        };
        let selected = decide(&catalog, Some("openrouter/typesafe/jev-1.14")).unwrap();
        assert_eq!(
            selected,
            SelectedOffer {
                provider: "openrouter".into(),
                model: "typesafe/jev-1.14".into(),
                served: ServedVerb {
                    verb: Verb::Decide(cairn_models_types::decision::DecideCapabilities::measured(
                        MeasuredBy::Native
                    )),
                    wire: Wire::SystemOne,
                },
            }
        );
        assert_eq!(selected.measured_by(), Some(MeasuredBy::Native));
        assert_eq!(
            decide(&catalog, Some("typesafe/jev-1.14-20261014"))
                .unwrap()
                .provider,
            "openrouter"
        );
        let refusal = decide(&catalog, Some("typesafe/jev-1.14")).unwrap_err();
        assert_eq!(
            refusal.detail.as_deref(),
            Some("'typesafe/jev-1.14' is offered by custom:acc_gateway (custom:acc_gateway/typesafe/jev-1.14) and openrouter (openrouter/typesafe/jev-1.14): name one")
        );
        assert_eq!(
            decide(&catalog, Some("custom:acc_gateway/typesafe/jev-1.14"))
                .unwrap()
                .provider,
            "custom:acc_gateway"
        );
        assert!(decide(&catalog, Some("openrouter/typesafe/jev-9")).is_err());
    }

    #[test]
    fn a_subscription_only_workspace_refuses_naming_the_fixes() {
        let refusal = decide(&subscription_only(), None).unwrap_err();
        let text = refusal.to_string();
        assert!(
            text.starts_with("No decision-capable model is configured."),
            "{text}"
        );
        assert!(text.contains("Decisions API key"), "{text}");
        assert!(text.contains("returns logprobs"), "{text}");
        assert!(text.contains("Settings → Providers"), "{text}");
    }

    #[test]
    fn a_pool_name_reaches_no_offer_and_a_qualified_model_only_its_provider() {
        let mut catalog = subscription_only();
        catalog.providers.push(deciding(
            custom("acc_sparks", &["qwen3-4b"]),
            MeasuredBy::Logprobs,
        ));
        assert_eq!(
            decide(&catalog, Some("sm")).unwrap_err().detail.as_deref(),
            Some("no installed provider offers 'sm'")
        );
        assert!(decide(&catalog, Some("claude/qwen3-4b")).is_err());
        assert_eq!(
            decide(&catalog, Some("custom:acc_sparks/qwen3-4b")).unwrap(),
            decision("custom:acc_sparks", "qwen3-4b", MeasuredBy::Logprobs)
        );
    }

    #[test]
    fn an_exact_model_is_refused_when_only_non_deciding_providers_offer_it() {
        let mut catalog = subscription_only();
        let refusal = decide(&catalog, Some("opus")).unwrap_err();
        assert_eq!(refusal.requested.as_deref(), Some("opus"));

        let unknown = decide(&catalog, Some("nothing-like-it")).unwrap_err();
        assert_eq!(
            unknown.detail.as_deref(),
            Some("no installed provider offers 'nothing-like-it'")
        );

        catalog.providers.push(deciding(
            custom("acc_gateway", &["typesafe-ai/jev"]),
            MeasuredBy::Native,
        ));
        assert_eq!(
            decide(&catalog, Some("typesafe-ai/jev"))
                .unwrap()
                .measured_by(),
            Some(MeasuredBy::Native)
        );
    }

    #[test]
    fn a_model_observed_unable_to_decide_is_not_offered_and_the_refusal_says_why() {
        let mut sparks = deciding(
            custom("acc_sparks", &["qwen3", "gemma4"]),
            MeasuredBy::Logprobs,
        );
        sparks.unable.push(unable("qwen3", "returned no logprobs"));
        let catalog = Catalog {
            providers: vec![sparks],
        };
        let offers = catalog.offers_serving(VerbKind::Decide);
        assert_eq!(offers.len(), 1);
        assert_eq!(offers[0].model, "gemma4");
        assert_eq!(decide(&catalog, None).unwrap().model, "gemma4");

        let mut only_qwen = catalog.clone();
        only_qwen.providers[0]
            .unable
            .push(unable("gemma4", "began 'The' instead of an answer label"));
        let refusal = decide(&only_qwen, None).unwrap_err();
        assert_eq!(
            refusal.detail.as_deref(),
            Some("every offer that could was seen unable (gemma4 on custom:acc_sparks began 'The' instead of an answer label; qwen3 on custom:acc_sparks returned no logprobs)")
        );

        let detail = decide(&catalog, Some("qwen3")).unwrap_err().detail.unwrap();
        assert!(
            detail.ends_with("(qwen3 on custom:acc_sparks returned no logprobs)"),
            "{detail}"
        );
    }

    #[test]
    fn a_models_own_declaration_stands_in_for_its_providers() {
        let mut image = model("google/image-only", None);
        image.serves = Some(Vec::new());
        let chat = model("openai/gpt", None);
        let mut responses = model("openai/codex", None);
        responses.serves = Some(ServedVerb::conversation(Wire::OpenAiResponses));
        let catalog = Catalog {
            providers: vec![conversing(provider(
                "openrouter",
                Some(vec![image, chat, responses]),
            ))],
        };
        let offers = catalog.offers_serving(VerbKind::Complete);
        assert_eq!(
            offers
                .iter()
                .map(|offer| (offer.model.as_str(), offer.served.wire))
                .collect::<Vec<_>>(),
            [
                ("openai/gpt", Wire::OpenAiChatCompletions),
                ("openai/codex", Wire::OpenAiResponses),
            ]
        );
        let refusal = catalog
            .offer_for(OfferQuery {
                requested: Some("google/image-only"),
                ..OfferQuery::new(VerbKind::Session)
            })
            .unwrap_err();
        assert_eq!(
            refusal.detail.as_deref(),
            Some("'google/image-only' is offered only by openrouter, which cannot run sessions")
        );
    }

    #[test]
    fn provider_and_account_narrow_every_selection() {
        let mut on_low = model("qwen3", None);
        on_low.serving_account_ids = vec!["low".into()];
        let catalog = Catalog {
            providers: vec![
                conversing(provider("ollama", Some(vec![on_low]))),
                conversing(provider("openrouter", Some(vec![model("qwen3", None)]))),
            ],
        };
        let complete = |provider: Option<&'static str>,
                        account: Option<&'static str>,
                        requested: Option<&'static str>| {
            catalog.offer_for(OfferQuery {
                verb: VerbKind::Complete,
                requested,
                provider,
                account,
            })
        };
        assert!(complete(None, None, Some("qwen3")).unwrap_err().ambiguous);
        assert_eq!(
            complete(None, None, Some("ollama/qwen3")).unwrap().provider,
            "ollama"
        );
        assert_eq!(
            complete(Some("openrouter"), None, Some("qwen3"))
                .unwrap()
                .provider,
            "openrouter"
        );
        assert_eq!(
            complete(Some("ollama"), Some("low"), Some("qwen3"))
                .unwrap()
                .model,
            "qwen3"
        );
        assert!(complete(Some("ollama"), Some("high"), Some("qwen3")).is_err());
        assert_eq!(
            complete(None, Some("high"), None).unwrap().provider,
            "openrouter"
        );
    }

    const QWEN_EMBED: &str = "Qwen/Qwen3-Embedding-4B";
    const QWEN_SLUG: &str = "qwen/qwen3-embedding-4b";

    fn embedder(id: &str, slug: Option<&str>) -> DiscoveredModel {
        let mut embedder = model(id, slug);
        embedder.serves = Some(vec![ServedVerb {
            verb: Verb::Embed(
                cairn_models_types::embedding::EmbeddingCapabilities::cairn_gateway(),
            ),
            wire: Wire::OpenAiEmbeddings,
        }]);
        embedder
    }

    fn two_embedders() -> Catalog {
        Catalog {
            providers: vec![
                provider(
                    "openrouter",
                    Some(vec![
                        embedder(QWEN_SLUG, Some(QWEN_SLUG)),
                        embedder(
                            "openai/text-embedding-3-small",
                            Some("openai/text-embedding-3-small"),
                        ),
                    ]),
                ),
                provider(
                    "inference",
                    Some(vec![embedder(QWEN_EMBED, Some(QWEN_SLUG))]),
                ),
            ],
        }
    }

    fn embed_offer(catalog: &Catalog, requested: &str) -> Result<SelectedOffer, NoOffer> {
        catalog.offer_for(OfferQuery {
            requested: Some(requested),
            ..OfferQuery::new(VerbKind::Embed)
        })
    }

    #[test]
    fn an_unqualified_model_two_providers_offer_is_refused_naming_each() {
        let catalog = two_embedders();
        assert_eq!(
            catalog.models().len(),
            3,
            "unidentified Qwen offers remain separate despite their shared spelling"
        );
        assert_eq!(
            embed_offer(&catalog, QWEN_EMBED).unwrap().provider,
            "inference"
        );
        {
            let requested = QWEN_SLUG;
            let refusal = embed_offer(&catalog, requested).unwrap_err();
            assert!(refusal.ambiguous, "{requested}");
            assert!(
                catalog
                    .admitting_offer(
                        OfferQuery {
                            requested: Some(requested),
                            ..OfferQuery::new(VerbKind::Embed)
                        },
                        |_| Ok::<_, &str>(())
                    )
                    .unwrap_err()
                    .ambiguous
            );
        }

        let local = embed_offer(&catalog, "inference/Qwen/Qwen3-Embedding-4B").unwrap();
        assert_eq!(
            (local.provider.as_str(), local.model.as_str()),
            ("inference", QWEN_EMBED)
        );
        let remote = embed_offer(&catalog, "openrouter/qwen/qwen3-embedding-4b").unwrap();
        assert_eq!(
            (remote.provider.as_str(), remote.model.as_str()),
            ("openrouter", QWEN_SLUG)
        );
        let narrowed = catalog
            .offer_for(OfferQuery {
                requested: Some(QWEN_EMBED),
                provider: Some("inference"),
                ..OfferQuery::new(VerbKind::Embed)
            })
            .unwrap();
        assert_eq!(narrowed.provider, "inference");

        assert_eq!(
            embed_offer(&catalog, "openai/text-embedding-3-small")
                .unwrap()
                .provider,
            "openrouter"
        );
    }

    fn pin(
        catalog: &Catalog,
        requested: &str,
        provider: Option<&str>,
    ) -> Result<(String, String), NoOffer> {
        catalog
            .pinned_offer(OfferQuery {
                requested: Some(requested),
                provider,
                ..OfferQuery::new(VerbKind::Session)
            })
            .map(|offer| (offer.provider, offer.model))
    }

    fn pinnable() -> Catalog {
        const QWEN_CHAT: &str = "qwen/qwen3.6-35b-a3b";
        Catalog {
            providers: vec![
                conversing(provider("claude", Some(claude_models()))),
                conversing(provider(
                    "openrouter",
                    Some(vec![model(QWEN_CHAT, Some(QWEN_CHAT))]),
                )),
                conversing(provider(
                    "inference",
                    Some(vec![model("Qwen/Qwen3.6-35B-A3B", Some(QWEN_CHAT))]),
                )),
            ],
        }
    }

    #[test]
    fn a_pin_is_stored_as_its_provider_spells_it() {
        let catalog = pinnable();
        let claude = |model: &str| Ok(("claude".to_string(), model.to_string()));
        assert_eq!(pin(&catalog, "Opus", Some("claude")), claude("opus"));
        assert_eq!(pin(&catalog, " SONNET ", None), claude("sonnet"));
        assert_eq!(pin(&catalog, "Claude/Haiku", None), claude("haiku"));
        assert_eq!(pin(&catalog, "opus", Some("claude")), claude("opus"));

        assert_eq!(
            pin(
                &catalog,
                "openrouter/qwen/qwen3.6-35b-a3b",
                Some("inference")
            ),
            Ok(("openrouter".into(), "qwen/qwen3.6-35b-a3b".into()))
        );
        assert_eq!(
            pin(&catalog, "inference/Qwen/Qwen3.6-35B-A3B", None),
            Ok(("inference".into(), "Qwen/Qwen3.6-35B-A3B".into()))
        );
        assert_eq!(
            pin(&catalog, "Qwen/Qwen3.6-35B-A3B", Some("inference")),
            Ok(("inference".into(), "Qwen/Qwen3.6-35B-A3B".into()))
        );
    }

    fn antigravity() -> Catalog {
        Catalog {
            providers: vec![
                conversing(provider("claude", Some(claude_models()))),
                conversing(provider(
                    "agy",
                    Some(
                        cairn_models_types::catalog::AGY_MODELS
                            .iter()
                            .map(|id| model(id, None))
                            .collect(),
                    ),
                )),
            ],
        }
    }

    #[test]
    fn an_agy_slug_at_the_default_effort_pins_the_base_model() {
        let catalog = antigravity();
        for verb in [VerbKind::Complete, VerbKind::Decide, VerbKind::Embed] {
            assert!(catalog
                .offer_for(OfferQuery {
                    requested: Some("agy/gemini-4-neon"),
                    ..OfferQuery::new(verb)
                })
                .is_err());
            assert!(catalog
                .offers_serving(verb)
                .iter()
                .all(|offer| offer.provider != "agy"));
        }
        let neon = Ok(("agy".to_string(), "gemini-4-neon".to_string()));
        assert_eq!(pin(&catalog, "gemini-4-neon-high", Some("agy")), neon);
        assert_eq!(pin(&catalog, "agy/gemini-4-neon-high", None), neon);
        assert_eq!(pin(&catalog, "gemini-4-neon", Some("agy")), neon);
        let refusal = pin(&catalog, "gemini-4-neon-high", Some("claude")).unwrap_err();
        assert!(
            refusal
                .to_string()
                .contains("no installed provider offers 'gemini-4-neon-high'"),
            "{refusal}"
        );
    }

    #[test]
    fn an_agy_slug_at_another_effort_is_refused_naming_the_base_model() {
        let catalog = antigravity();
        for (requested, provider) in [
            ("gemini-4-neon-low", Some("agy")),
            ("agy/gemini-4-neon-low", None),
            ("gemini-4-neon-low", None),
        ] {
            let refusal = pin(&catalog, requested, provider).unwrap_err();
            assert!(!refusal.ambiguous);
            assert!(
                refusal.to_string().contains(
                    "agy offers 'gemini-4-neon', whose effort is set separately: \
                     pin 'gemini-4-neon' and set the agent's effort to low"
                ),
                "{requested}: {refusal}"
            );
        }
    }

    #[test]
    fn a_pin_two_providers_offer_is_refused_naming_each() {
        let catalog = pinnable();
        assert_eq!(
            pin(&catalog, "Qwen/Qwen3.6-35B-A3B", None),
            Ok(("inference".into(), "Qwen/Qwen3.6-35B-A3B".into()))
        );
        let refusal = pin(&catalog, "qwen/qwen3.6-35b-a3b", None).unwrap_err();
        assert!(refusal.ambiguous);
        let refusal = pin(&catalog, "QWEN/QWEN3.6-35B-A3B", None).unwrap_err();
        assert!(refusal.ambiguous);

        let cased = Catalog {
            providers: vec![
                conversing(custom("acc_a", &["Jev-1"])),
                conversing(custom("acc_b", &["jev-1"])),
            ],
        };
        let refusal = pin(&cased, "JEV-1", None).unwrap_err();
        assert!(refusal.ambiguous);
        assert_eq!(
            pin(&cased, "jev-1", None),
            Ok(("custom:acc_b".into(), "jev-1".into()))
        );
    }

    #[test]
    fn every_verb_refuses_a_failed_discovery_with_its_error_and_the_action() {
        for activity in [None, Some(DiscoveryActivity::Retrying { at: 0 })] {
            let mut openrouter = conversing(provider("openrouter", Some(Vec::new())));
            openrouter.discovery = activity;
            let entry = openrouter.models.as_mut().unwrap();
            entry.refreshed_at = None;
            entry.error = Some("connection refused.".into());
            let catalog = Catalog {
                providers: vec![openrouter],
            };
            for verb in VerbKind::ALL {
                for (requested, provider) in [
                    (Some("openrouter/anthropic/claude-haiku-5.5"), None),
                    (Some("anthropic/claude-haiku-5.5"), Some("openrouter")),
                    (Some("claude-haiku-5.5"), None),
                    (None, None),
                ] {
                    let query = OfferQuery {
                        requested,
                        provider,
                        ..OfferQuery::new(verb)
                    };
                    let mut refusals = vec![
                        catalog.offer_for(query).unwrap_err(),
                        catalog
                            .admitting_offer(query, |_| Ok::<_, String>(()))
                            .unwrap_err(),
                    ];
                    if requested.is_some() {
                        refusals.push(catalog.pinned_offer(query).unwrap_err());
                    }
                    for refusal in refusals {
                        let refusal = refusal.to_string();
                        for expected in [
                            "openrouter is installed, but its model discovery failed: connection refused",
                            "cairn://models/catalog",
                            "provider:\"openrouter\"",
                        ] {
                            assert!(refusal.contains(expected), "{verb:?}: {refusal}");
                        }
                        assert!(!refusal.contains("install or"), "{refusal}");
                        assert_eq!(refusal.contains("Cairn retries it"), activity.is_some());
                    }
                }
            }
        }
    }

    #[test]
    fn a_model_missing_from_a_kept_list_is_refused_naming_the_failed_refresh() {
        let mut openrouter = conversing(provider("openrouter", Some(vec![model("kept", None)])));
        openrouter.models.as_mut().unwrap().error = Some("timed out".into());
        let catalog = Catalog {
            providers: vec![openrouter],
        };
        let ask = |requested| {
            catalog.offer_for(OfferQuery {
                requested: Some(requested),
                ..OfferQuery::new(VerbKind::Complete)
            })
        };
        assert!(ask("openrouter/kept").is_ok());
        let refusal = ask("openrouter/new").unwrap_err().to_string();
        assert!(
            refusal.contains("last model refresh failed") && refusal.contains("timed out"),
            "{refusal}"
        );
    }

    #[test]
    fn a_pin_waits_for_discovery_instead_of_accepting_an_unlisted_model() {
        for models in [
            None,
            Some(Vec::new()),
            Some(vec![crate::image::codex::discovered_model()]),
        ] {
            for refreshed_at in [None, Some(1)] {
                let mut codex = conversing(provider("codex", models.clone()));
                if let Some(catalog) = codex.models.as_mut() {
                    catalog.refreshed_at = refreshed_at;
                }
                let catalog = Catalog {
                    providers: vec![codex],
                };
                for (name, provider) in [("gpt-5.5", Some("codex")), ("codex/gpt-5.5", None)] {
                    let refusal = pin(&catalog, name, provider).unwrap_err().to_string();
                    assert!(
                        refusal.contains("codex's catalog is not discovered yet"),
                        "{refusal}"
                    );
                }
            }
        }
    }

    #[test]
    fn a_pin_nothing_offers_is_refused_naming_the_providers_offers() {
        let catalog = pinnable();
        let refusal = pin(&catalog, "opus-9", Some("claude")).unwrap_err();
        assert!(!refusal.ambiguous);
        let qualified = pin(&catalog, "claude/opus-9", Some("openrouter")).unwrap_err();
        assert!(qualified
            .to_string()
            .contains("claude offers haiku, sonnet, opus, fable"));
        assert_eq!(
            pin(&catalog, "opus-9", None).unwrap_err().detail.as_deref(),
            Some("no installed provider offers 'opus-9'")
        );
        assert!(pin(&catalog, "opus", Some("openrouter")).is_err());
        assert!(pin(&catalog, "  ", Some("claude")).is_err());
    }

    #[test]
    fn only_offers_serving_the_verb_make_a_name_ambiguous() {
        let mut catalog = two_embedders();
        let inference = &mut catalog.providers[1].models.as_mut().unwrap().models[0];
        inference
            .serves
            .as_mut()
            .unwrap()
            .extend(ServedVerb::conversation(Wire::OpenAiChatCompletions));
        let offer = catalog
            .offer_for(OfferQuery {
                requested: Some(QWEN_SLUG),
                ..OfferQuery::new(VerbKind::Complete)
            })
            .unwrap();
        assert_eq!(
            (offer.provider.as_str(), offer.model.as_str()),
            ("inference", QWEN_EMBED)
        );
        assert!(embed_offer(&catalog, QWEN_SLUG).unwrap_err().ambiguous);
    }

    #[test]
    fn listings_qualify_a_model_more_than_one_provider_offers() {
        let catalog = two_embedders();
        let offers = catalog.offers_serving(VerbKind::Embed);
        let names = catalog.request_names(&offers);
        assert_eq!(
            names,
            [
                "openrouter/qwen/qwen3-embedding-4b",
                "openai/text-embedding-3-small",
                "Qwen/Qwen3-Embedding-4B",
            ]
        );
        for (offer, name) in offers.iter().zip(&names) {
            assert_eq!(&embed_offer(&catalog, name).unwrap(), offer, "{name}");
        }
    }

    #[test]
    fn listings_name_bare_a_native_id_prefixed_by_another_providers_key() {
        let mut catalog = Catalog {
            providers: vec![
                deciding(
                    provider(
                        "openrouter",
                        Some(vec![model(
                            "typesafe/jev-1.14",
                            Some("typesafe/jev-1.14-20261014"),
                        )]),
                    ),
                    MeasuredBy::Native,
                ),
                deciding(
                    provider("typesafe", Some(vec![model("jev-1.14.0", None)])),
                    MeasuredBy::Native,
                ),
            ],
        };
        let offers = catalog.offers_serving(VerbKind::Decide);
        let names = catalog.request_names(&offers);
        assert_eq!(names, ["typesafe/jev-1.14", "jev-1.14.0"]);
        for (offer, name) in offers.iter().zip(&names) {
            assert_eq!(&decide(&catalog, Some(name)).unwrap(), offer, "{name}");
        }

        catalog.providers[1].models.as_mut().unwrap().models = vec![model("jev-1.14", None)];
        let offers = catalog.offers_serving(VerbKind::Decide);
        let names = catalog.request_names(&offers);
        assert_eq!(names, ["openrouter/typesafe/jev-1.14", "jev-1.14"]);
        for (offer, name) in offers.iter().zip(&names) {
            assert_eq!(&decide(&catalog, Some(name)).unwrap(), offer, "{name}");
        }
    }

    #[test]
    fn the_request_aware_walk_moves_past_offers_that_decline_and_names_them() {
        let catalog = Catalog {
            providers: vec![conversing(provider(
                "openrouter",
                Some(vec![model("a", None), model("b", None), model("c", None)]),
            ))],
        };
        let query = OfferQuery::new(VerbKind::Complete);
        let (offer, admitted) = catalog
            .admitting_offer(query, |offer| {
                if offer.model == "b" {
                    Ok(7)
                } else {
                    Err("too small")
                }
            })
            .unwrap();
        assert_eq!((offer.model.as_str(), admitted), ("b", 7));

        let refusal = catalog
            .admitting_offer(query, |_| Err::<(), _>("too small"))
            .unwrap_err();
        assert_eq!(
            refusal.to_string(),
            "No completion-capable model is available: a on openrouter: too small; b on openrouter: too small; c on openrouter: too small. To fix it, install or configure a provider in Settings → Providers."
        );

        let pinned = catalog
            .admitting_offer(
                OfferQuery {
                    requested: Some("a"),
                    ..query
                },
                |offer| {
                    if offer.model == "a" {
                        Err("too small")
                    } else {
                        Ok(())
                    }
                },
            )
            .unwrap_err();
        assert_eq!(
            pinned.detail.as_deref(),
            Some("a on openrouter: too small; offers that would: openrouter/b, openrouter/c")
        );
        assert!(catalog
            .admitting_offer(
                OfferQuery {
                    requested: Some("zzz"),
                    ..query
                },
                |_| Ok::<_, &str>(())
            )
            .unwrap_err()
            .detail
            .unwrap()
            .contains("no installed provider offers 'zzz'"));
    }

    #[test]
    fn a_verb_nothing_serves_refuses_with_its_own_fixes() {
        let refusal = subscription_only()
            .offer_for(OfferQuery::new(VerbKind::Session))
            .unwrap_err();
        assert_eq!(
            refusal.to_string(),
            "No session-capable model is configured. To fix it, install or configure a provider in Settings → Providers."
        );
        let refusal = subscription_only()
            .offer_for(OfferQuery {
                requested: Some("opus"),
                ..OfferQuery::new(VerbKind::Complete)
            })
            .unwrap_err();
        assert!(
            refusal
                .to_string()
                .starts_with("No completion-capable model serves 'opus': 'opus' is offered only by claude, which cannot serve completions. To fix it"),
            "{refusal}"
        );
    }

    fn image_only(model: &str) -> DiscoveredModel {
        let mut image = crate::image::codex::discovered_model();
        image.id = model.to_string();
        image.model = model.to_string();
        image
    }

    fn unable_to_complete(model: &str, why: &str) -> Unable {
        Unable {
            model: model.into(),
            verb: VerbKind::Complete,
            why: why.into(),
        }
    }

    #[test]
    fn a_model_serves_its_declaration_or_its_providers_minus_what_it_could_not() {
        let mut nothing = model("embed-ish", None);
        nothing.serves = Some(Vec::new());
        let mut codex = conversing(provider(
            "codex",
            Some(vec![
                image_only("gpt-image-2"),
                model("gpt-5.5", None),
                nothing,
            ]),
        ));
        assert!(codex.serves("gpt-image-2", VerbKind::Image));
        assert!(!codex.serves("gpt-image-2", VerbKind::Complete));
        assert!(!codex.serves("gpt-image-2", VerbKind::Session));
        assert!(codex.serves("gpt-5.5", VerbKind::Complete));
        assert!(codex.serves("never-listed", VerbKind::Session));
        assert!(!codex.serves("embed-ish", VerbKind::Complete));

        codex
            .unable
            .push(unable_to_complete("gpt-5.5", "reasons before it answers"));
        assert!(!codex.serves("gpt-5.5", VerbKind::Complete));
        assert!(codex.serves("gpt-5.5", VerbKind::Session));

        let go = provider("opencode-go", Some(vec![model("unpublished", None)]));
        assert!(!go.serves("unpublished", VerbKind::Session));
        assert!(!go.serves("unpublished", VerbKind::Complete));
    }

    #[test]
    fn admit_names_the_model_and_what_it_does_serve() {
        let mut nothing = model("embed-ish", None);
        nothing.serves = Some(Vec::new());
        let mut codex = conversing(provider(
            "codex",
            Some(vec![
                image_only("gpt-image-2"),
                model("gpt-5.5", None),
                nothing,
            ]),
        ));
        codex
            .unable
            .push(unable_to_complete("gpt-5.5", "reasons before it answers"));

        assert_eq!(
            codex.admit("gpt-5.5", VerbKind::Session).unwrap().verb,
            Verb::Session
        );
        assert_eq!(
            codex.admit("gpt-image-2", VerbKind::Session).unwrap_err().to_string(),
            "No session-capable model serves 'gpt-image-2': 'gpt-image-2' on codex serves only image. To fix it, install or configure a provider in Settings → Providers."
        );
        assert_eq!(
            codex
                .admit("embed-ish", VerbKind::Complete)
                .unwrap_err()
                .detail
                .as_deref(),
            Some("'embed-ish' on codex serves nothing Cairn runs")
        );
        assert_eq!(
            codex
                .admit("gpt-5.5", VerbKind::Complete)
                .unwrap_err()
                .detail
                .as_deref(),
            Some("'gpt-5.5' on codex reasons before it answers")
        );

        let go = provider("opencode-go", Some(vec![model("listed", None)]));
        let refusal = go.admit("glm-9", VerbKind::Session).unwrap_err();
        assert_eq!(refusal.requested.as_deref(), Some("glm-9"));
        assert_eq!(
            go.admit("listed", VerbKind::Session)
                .unwrap_err()
                .detail
                .as_deref(),
            Some("'listed' on opencode-go serves nothing Cairn runs")
        );
    }

    #[test]
    fn a_listing_resolves_what_every_model_serves_and_narrows_by_verb() {
        let mut hidden = model("preview", None);
        hidden.hidden = true;
        let mut codex = conversing(provider(
            "codex",
            Some(vec![
                image_only("gpt-image-2"),
                model("gpt-5.5", None),
                hidden,
            ]),
        ));
        codex.unable.push(unable_to_complete(
            "o-reasoner",
            "reasons before it answers",
        ));
        let mut published = model("kimi-k3", None);
        published.serves = Some(ServedVerb::conversation(Wire::OpenAiChatCompletions));
        let go = provider(
            "opencode-go",
            Some(vec![model("unpublished", None), published]),
        );

        let catalog = Catalog {
            providers: vec![codex, go],
        };

        let all = catalog.listing(None);
        assert_eq!(all.verbs, VerbKind::ALL);
        assert_eq!(all.selected, None);
        for (listed, provider) in all.providers.iter().zip(&catalog.providers) {
            let models = &listed.catalog.as_ref().unwrap().models;
            assert_eq!(models.len(), listed.discovered);
            for model in models {
                assert_eq!(
                    model.serves.as_deref(),
                    Some(provider.serves_for(&model.model).as_slice()),
                    "{}",
                    model.model
                );
            }
        }
        let names = |listing: &CatalogListing, key: &str| -> Vec<String> {
            listing
                .providers
                .iter()
                .find(|provider| provider.descriptor.key == key)
                .and_then(|provider| provider.catalog.as_ref())
                .map(|catalog| catalog.models.iter().map(|m| m.model.clone()).collect())
                .unwrap_or_default()
        };
        assert_eq!(names(&all, "codex"), ["gpt-image-2", "gpt-5.5", "preview"]);
        assert_eq!(names(&all, "opencode-go"), ["unpublished", "kimi-k3"]);

        for verb in VerbKind::ALL {
            let listing = catalog.listing(Some(verb));
            for provider in &catalog.providers {
                let expected: Vec<String> = provider
                    .models
                    .as_ref()
                    .unwrap()
                    .models
                    .iter()
                    .filter(|model| !model.hidden && provider.serves(&model.model, verb))
                    .map(|model| model.model.clone())
                    .collect();
                assert_eq!(
                    names(&listing, &provider.descriptor.key),
                    expected,
                    "{verb}"
                );
            }
        }
        let session = catalog.listing(Some(VerbKind::Session));
        assert_eq!(names(&session, "codex"), ["gpt-5.5"]);
        assert_eq!(names(&session, "opencode-go"), ["kimi-k3"]);
        assert_eq!(
            session.selected,
            Some(ListedOffer {
                provider: "codex".into(),
                model: "gpt-5.5".into()
            })
        );
        let image = catalog.listing(Some(VerbKind::Image));
        assert_eq!(names(&image, "codex"), ["gpt-image-2"]);
        assert_eq!(catalog.listing(Some(VerbKind::Speak)).selected, None);
    }

    fn find<'a>(models: &'a [CatalogModel], id: &str) -> &'a CatalogModel {
        models
            .iter()
            .find(|model| model.catalog_id == id)
            .unwrap_or_else(|| panic!("no catalog entry {id}"))
    }

    #[test]
    fn offers_resolving_to_one_canonical_id_group_under_it() {
        let catalog = glm_catalog();
        let models = catalog.models();
        assert_eq!(models.len(), 1);
        let glm = find(&models, "glm-5.2");
        let providers: Vec<&str> = glm.offers.iter().map(|o| o.provider.as_str()).collect();
        assert_eq!(providers, vec!["openrouter", "opencode-go"]);
        assert_eq!(glm.aliases, vec!["z-ai/glm-5.2", "z-ai/glm-5.2-20261001"]);
    }

    fn glm_catalog() -> Catalog {
        Catalog {
            providers: vec![
                conversing(provider(
                    "openrouter",
                    Some(vec![model("z-ai/glm-5.2", Some("z-ai/glm-5.2-20261001"))]),
                )),
                conversing(provider("opencode-go", Some(vec![model("glm-5.2", None)]))),
            ],
        }
    }

    #[test]
    fn canonical_groups_do_not_change_unset_selection_priority() {
        let mut catalog = Catalog {
            providers: vec![
                conversing(provider(
                    "openrouter",
                    Some(vec![model("gpt-5.5", None), model("gpt-5.4", None)]),
                )),
                conversing(provider("opencode-go", Some(vec![model("gpt-5.5", None)]))),
            ],
        };
        assert_eq!(catalog.models().len(), 2);
        let query = OfferQuery::new(VerbKind::Complete);
        let offers = catalog.offers_serving(VerbKind::Complete);
        assert_eq!(
            offers
                .iter()
                .map(|offer| (offer.provider.as_str(), offer.model.as_str()))
                .collect::<Vec<_>>(),
            [
                ("openrouter", "gpt-5.5"),
                ("openrouter", "gpt-5.4"),
                ("opencode-go", "gpt-5.5"),
            ]
        );
        let (offer, ()) = catalog
            .admitting_offer(query, |offer| {
                if offer.provider == "openrouter" && offer.model == "gpt-5.5" {
                    Err("request exceeds this offer")
                } else {
                    Ok(())
                }
            })
            .unwrap();
        assert_eq!(
            (offer.provider.as_str(), offer.model.as_str()),
            ("openrouter", "gpt-5.4")
        );
        catalog.providers[0].models.as_mut().unwrap().models[0].serves = Some(vec![]);
        let offer = catalog.offer_for(query).unwrap();
        assert_eq!(
            (offer.provider.as_str(), offer.model.as_str()),
            ("openrouter", "gpt-5.4")
        );
    }

    #[test]
    fn provider_spellings_win_over_the_canonical_group() {
        let catalog = glm_catalog();
        for (name, expected) in [
            ("glm-5.2", "opencode-go"),
            ("z-ai/glm-5.2", "openrouter"),
            ("z-ai/glm-5.2-20261001", "openrouter"),
            ("opencode-go/glm-5.2", "opencode-go"),
        ] {
            let offer = catalog
                .offer_for(OfferQuery {
                    requested: Some(name),
                    ..OfferQuery::new(VerbKind::Complete)
                })
                .unwrap();
            assert_eq!(offer.provider, expected, "{name}");
            assert_eq!(catalog.offers_named(name).len(), 1, "{name}");
        }
        assert_eq!(
            catalog.request_names(&catalog.offers_serving(VerbKind::Complete)),
            ["z-ai/glm-5.2", "glm-5.2"]
        );
        assert_eq!(
            pin(&catalog, "Z-AI/GLM-5.2-20261001", None).unwrap(),
            ("openrouter".into(), "z-ai/glm-5.2".into())
        );
        let mut incapable = catalog;
        incapable.providers[1].serves.clear();
        assert!(incapable
            .offer_for(OfferQuery {
                requested: Some("glm-5.2"),
                ..OfferQuery::new(VerbKind::Complete)
            })
            .is_err());
    }

    #[test]
    fn a_spelling_its_provider_is_filtered_out_of_resolves_in_its_model() {
        let complete =
            |catalog: &Catalog, name: &str, provider: Option<&str>, account: Option<&str>| {
                catalog.offer_for(OfferQuery {
                    verb: VerbKind::Complete,
                    requested: Some(name),
                    provider,
                    account,
                })
            };
        let catalog = glm_catalog();
        for (name, provider, expected) in [
            ("glm-5.2", "openrouter", "z-ai/glm-5.2"),
            ("z-ai/glm-5.2", "opencode-go", "glm-5.2"),
            ("z-ai/glm-5.2-20261001", "opencode-go", "glm-5.2"),
        ] {
            let offer = complete(&catalog, name, Some(provider), None).unwrap();
            assert_eq!(
                (offer.provider.as_str(), offer.model.as_str()),
                (provider, expected),
                "{name}"
            );
        }
        assert_eq!(
            complete(&catalog, "opencode-go/glm-5.2", Some("openrouter"), None)
                .unwrap_err()
                .detail
                .as_deref(),
            Some("'opencode-go/glm-5.2' names opencode-go/glm-5.2, outside provider openrouter, and that model has no offer within it")
        );

        assert_eq!(
            complete(&catalog, "glm-5.2", Some("ollama"), None)
                .unwrap_err()
                .detail
                .as_deref(),
            Some("'glm-5.2' names opencode-go/glm-5.2, outside provider ollama, and that model has no offer within it")
        );
        let mut incapable = glm_catalog();
        incapable.providers[0].serves.clear();
        assert_eq!(
            complete(&incapable, "glm-5.2", Some("openrouter"), None)
                .unwrap_err()
                .detail
                .as_deref(),
            Some("'glm-5.2' is offered only by openrouter (as 'z-ai/glm-5.2'), which cannot serve completions")
        );

        let mut catalog = glm_catalog();
        catalog.providers[1].models.as_mut().unwrap().models[0].serving_account_ids =
            vec!["go".into()];
        catalog.providers.push(conversing(provider(
            "ollama",
            Some(vec![model("z-ai/glm-5.2", None)]),
        )));
        assert_eq!(catalog.models().len(), 1);
        assert_eq!(
            complete(&catalog, "glm-5.2", None, Some("go"))
                .unwrap()
                .provider,
            "opencode-go"
        );
        let refusal = complete(&catalog, "glm-5.2", None, Some("elsewhere")).unwrap_err();
        assert!(refusal.ambiguous);
    }

    #[test]
    fn a_canonical_name_requires_one_capable_provider() {
        let mut catalog = Catalog {
            providers: vec![conversing(provider(
                "openrouter",
                Some(vec![model("anthropic/claude-opus-4.6", None)]),
            ))],
        };
        let query = OfferQuery {
            requested: Some("claude-opus-4.6"),
            ..OfferQuery::new(VerbKind::Complete)
        };
        assert_eq!(catalog.offer_for(query).unwrap().provider, "openrouter");
        catalog.providers.push(conversing(provider(
            "opencode-go",
            Some(vec![model("anthropic/claude-opus-4.6", None)]),
        )));
        assert_eq!(catalog.models().len(), 1);
        assert_eq!(catalog.offers_named("claude-opus-4.6").len(), 2);
        let refusal = catalog.offer_for(query).unwrap_err();
        assert!(refusal.ambiguous);
        for provider in ["openrouter", "opencode-go"] {
            assert_eq!(
                catalog
                    .offer_for(OfferQuery {
                        provider: Some(provider),
                        ..query
                    })
                    .unwrap()
                    .provider,
                provider
            );
        }
        assert_eq!(
            catalog.request_names(&catalog.offers_serving(VerbKind::Complete)),
            [
                "openrouter/anthropic/claude-opus-4.6",
                "opencode-go/anthropic/claude-opus-4.6"
            ]
        );
        catalog.providers[1].serves.clear();
        assert_eq!(catalog.offer_for(query).unwrap().provider, "openrouter");
    }

    #[test]
    fn a_model_without_identity_is_qualified_by_its_provider_and_never_merged() {
        let catalog = Catalog {
            providers: vec![
                conversing(provider("claude", Some(claude_models()))),
                conversing(provider("ollama", Some(vec![model("opus", None)]))),
            ],
        };
        let models = catalog.models();
        let opus = find(&models, "claude/opus");
        assert_eq!(opus.offers.len(), 1);
        assert_eq!(opus.offers[0].context_window, Some(1_000_000));
        assert_eq!(opus.aliases, vec!["opus"]);
        let local = find(&models, "ollama/opus");
        assert_eq!(local.offers[0].provider, "ollama");
        assert_eq!(local.aliases, vec!["opus"]);
        assert!(pin(&catalog, "opus", None).unwrap_err().ambiguous);
    }

    #[test]
    fn an_unknown_shared_slug_does_not_merge_offers() {
        let catalog = Catalog {
            providers: vec![
                provider(
                    "openrouter",
                    Some(vec![model("unknown-a", Some("unknown/model"))]),
                ),
                provider(
                    "ollama",
                    Some(vec![model("unknown-b", Some("unknown/model"))]),
                ),
            ],
        };
        let models = catalog.models();
        assert_eq!(models.len(), 2);
        assert_eq!(
            find(&models, "openrouter/unknown-a").offers[0].canonical,
            None
        );
        assert_eq!(find(&models, "ollama/unknown-b").offers[0].canonical, None);
        assert_eq!(catalog.offers_named("unknown/model").len(), 2);
    }

    #[test]
    fn offers_group_under_their_canonical_id() {
        let catalog = Catalog {
            providers: vec![
                provider("claude", Some(claude_models())),
                provider(
                    "openrouter",
                    Some(vec![model(
                        "anthropic/claude-opus-4.6",
                        Some("anthropic/claude-4.6-opus-20260205"),
                    )]),
                ),
                provider("opencode-go", Some(vec![model("kimi-k2.5", None)])),
            ],
        };
        let models = catalog.models();
        let opus = find(&models, "claude-opus-4.6");
        assert_eq!(opus.offers[0].canonical.as_deref(), Some("claude-opus-4.6"));
        let kimi = find(&models, "kimi-k2.5");
        assert_eq!(kimi.offers[0].canonical.as_deref(), Some("kimi-k2.5"));
        assert_eq!(find(&models, "claude/opus").offers[0].canonical, None);
        assert_eq!(
            catalog.providers[1]
                .canonical("anthropic/claude-opus-4.6")
                .as_deref(),
            Some("claude-opus-4.6")
        );
        assert_eq!(catalog.providers[0].canonical("opus"), None);
    }

    #[test]
    fn the_benchmarks_place_a_model_through_its_canonical_id() {
        let catalog = Catalog {
            providers: vec![
                provider("claude", Some(claude_models())),
                provider(
                    "openrouter",
                    Some(vec![model("anthropic/claude-opus-4.6", None)]),
                ),
            ],
        };
        let placed = catalog
            .benchmark("openrouter", "anthropic/claude-opus-4.6")
            .expect("placed");
        assert_eq!(placed.canonical, "claude-opus-4.6");
        assert_eq!(
            catalog.benchmark("codex", "gpt-5.5").map(|p| p.canonical),
            Some("gpt-5.5".to_string())
        );
        assert_eq!(catalog.benchmark("claude", "opus"), None);
    }

    #[test]
    fn uninstalled_providers_and_hidden_models_offer_nothing() {
        let mut hidden = model("preview", None);
        hidden.hidden = true;
        let mut absent = provider("openrouter", Some(vec![model("x/y", None)]));
        absent.installed = false;
        let catalog = Catalog {
            providers: vec![provider("ollama", Some(vec![hidden])), absent],
        };
        assert!(catalog.models().is_empty());
    }

    #[test]
    fn a_session_is_addressed_by_session_id_or_run_id() {
        let view = SessionView {
            session_id: Some("s1".into()),
            run_id: "r1".into(),
            node_uri: None,
            provider: "claude".into(),
            model: None,
            account_id: None,
            backend_session_id: Some("thread-1".into()),
            state: SessionState::Warm,
            host: LOCAL_HOST.into(),
            pid: None,
            cpu_priority: Some(cairn_platform::priority::CpuPriority::Nice(5)),
            started_at: None,
        };
        assert_eq!(view.key(), "s1");
        assert_eq!(
            serde_json::to_value(&view).unwrap()["cpuPriority"],
            serde_json::json!({"kind": "nice", "value": 5})
        );
        let json = serde_json::to_value(&view).unwrap();
        assert_eq!(json["host"], "local");
        assert!(json.get("pid").is_some());
        assert_eq!(json["backendSessionId"], "thread-1");
        assert!(view.is_addressed_by("s1") && view.is_addressed_by("r1"));
        assert!(!view.is_addressed_by("r2"));
    }

    fn speaking(account: &str, wire: Wire, models: &[&str]) -> CatalogProvider {
        let mut provider = custom(account, models);
        for model in &mut provider.models.as_mut().expect("discovered").models {
            model.serves = Some(vec![ServedVerb {
                verb: Verb::Speak(speak::capabilities(wire, &model.model).expect("speaks")),
                wire,
            }]);
        }
        provider
    }

    fn speech_catalog() -> Catalog {
        Catalog {
            providers: vec![
                provider("claude", Some(claude_models())),
                speaking("acc_kokoro", Wire::OpenAiSpeech, &["kokoro"]),
                speaking(
                    "acc_openai",
                    Wire::OpenAiSpeech,
                    &["tts-1", "gpt-4o-mini-tts"],
                ),
                speaking(
                    "acc_eleven",
                    Wire::ElevenLabsStreamInput,
                    &["eleven_flash_v2_5"],
                ),
            ],
        }
    }

    #[test]
    fn speech_with_nothing_to_serve_it_names_the_speech_fixes() {
        let refusal = subscription_only()
            .offer_for(OfferQuery::new(VerbKind::Speak))
            .unwrap_err();
        let text = refusal.to_string();
        assert!(
            text.starts_with("No speech-capable model is configured. To fix it"),
            "{text}"
        );
        assert!(
            text.contains("ElevenLabs") && text.contains("Kokoro-FastAPI"),
            "{text}"
        );
        let refusal = subscription_only()
            .offer_for(OfferQuery {
                requested: Some("opus"),
                ..OfferQuery::new(VerbKind::Speak)
            })
            .unwrap_err();
        assert_eq!(
            refusal.detail.as_deref(),
            Some("'opus' is offered only by claude, which cannot speak")
        );
    }

    #[test]
    fn speech_that_streams_input_natively_ranks_first() {
        let offers: Vec<(String, String)> = speech_catalog()
            .offers_serving(VerbKind::Speak)
            .into_iter()
            .map(|offer| (offer.provider, offer.model))
            .collect();
        assert_eq!(
            offers,
            vec![
                ("custom:acc_eleven".into(), "eleven_flash_v2_5".into()),
                ("custom:acc_kokoro".into(), "kokoro".into()),
                ("custom:acc_openai".into(), "tts-1".into()),
                ("custom:acc_openai".into(), "gpt-4o-mini-tts".into()),
            ]
        );
    }

    #[test]
    fn speech_selection_walks_to_the_first_offer_that_admits_the_request() {
        let catalog = speech_catalog();
        let plain = speak::SpeechRequest::new("alloy");
        let (offer, format) = catalog
            .speech_offer(OfferQuery::new(VerbKind::Speak), &plain)
            .unwrap();
        assert_eq!(offer.model, "eleven_flash_v2_5");
        assert_eq!(format.to_string(), "mp3_44100_128");

        let mut steered = speak::SpeechRequest::new("alloy");
        steered.instructions = Some("wry".into());
        let (offer, _) = catalog
            .speech_offer(OfferQuery::new(VerbKind::Speak), &steered)
            .unwrap();
        assert_eq!(
            (offer.provider.as_str(), offer.model.as_str()),
            ("custom:acc_openai", "gpt-4o-mini-tts")
        );

        let refusal = catalog
            .speech_offer(
                OfferQuery {
                    requested: Some("tts-1"),
                    ..OfferQuery::new(VerbKind::Speak)
                },
                &steered,
            )
            .unwrap_err();
        let text = refusal.to_string();
        assert!(
            text.starts_with("No speech-capable model serves 'tts-1': tts-1 on custom:acc_openai: this offer takes no delivery instructions"),
            "{text}"
        );
        assert!(
            text.contains("; offers that would: custom:acc_openai/gpt-4o-mini-tts. To fix it"),
            "{text}"
        );

        let mut impossible = speak::SpeechRequest::new("alloy");
        impossible.speed = Some(9.0);
        let text = catalog
            .speech_offer(OfferQuery::new(VerbKind::Speak), &impossible)
            .unwrap_err()
            .to_string();
        assert!(
            text.starts_with("No speech-capable model is available: eleven_flash_v2_5 on custom:acc_eleven: speed 9 is outside"),
            "{text}"
        );
        assert!(text.contains("; and 1 more."), "{text}");
    }
}
