// WHY: Accounts are rendered from their serialized form, the same projection the settings UI
// receives, so no credential value can reach a page.

use cairn_common::contract::SIGN_IN_PROVIDERS;
use cairn_common::query::QueryParam;
use cairn_config::allotment::model_ref;
use cairn_config::models::{Model, ModelSelection};
use cairn_models::interface::{
    rediscover_call, Catalog, CatalogListing, CatalogProvider, DiscoveryActivity, ListedProvider,
    ModelScope, Models, SessionState, SessionView,
};
use cairn_models::types::catalog::{
    custom_account_id, DiscoveredModel, Modalities, Modality, ModelAvailability, ModelPricing,
    ProviderCategory, ProviderDescriptor, ServedVerb, Verb, VerbKind, Wire,
};
use cairn_models::types::embedding::CAIRN_GATEWAY_KEY;
use cairn_models::types::pool::{
    ProviderPoolAccountResets, ProviderPoolAccountState, ProviderPoolConstraintReach,
    ProviderPoolSegmentState, ProviderPoolSnapshot,
};
use cairn_models::types::usage::{agent_account_name, ProviderUsageWindow};
use cairn_models::types::usage::{BillingUnit, Charge};
use serde_json::Value;
use std::collections::HashMap;
use std::fmt::Write as _;

use cairn_common::identity::PrincipalRef;
use cairn_core::internal::orchestrator::account_events::{
    CredentialEvent, CredentialEventKind, FailedSignIn,
};
use cairn_core::internal::resource_support::query::find_query_value;
use cairn_models::subscription::{PendingSignIn, SignInFailureKind};

const INDEX: &[(&str, &str)] = &[
    (
        "cairn://models/catalog",
        "installed providers and what model discovery found on each, with makers and effort scales",
    ),
    (
        "cairn://models/decide",
        "answer typed questions with a named model: a run target, not a write",
    ),
    (
        "cairn://models/embed",
        "embed texts with a named model: a run target, not a write",
    ),
    (
        "cairn://models/complete",
        "send one completion to a named model: a run target, not a write",
    ),
    (
        "cairn://models/accounts",
        "provider accounts by provider, with their live usage windows (never a credential)",
    ),
    (
        "cairn://models/usage",
        "each provider's capacity per account and pooled, as Settings → Analytics shows it; ?history=<account> lists that account's recorded window readings over time; ?capacity is what each subscription window has left per account and model, in list dollars and tokens with intervals (?capacity=fit for the drain fit report)",
    ),
    (
        "cairn://models/spend",
        "what each thread and its child issues cost over a window (?window=24h|7d|30d|90d|all, ?thread=<name>)",
    ),
    (
        "cairn://models/ladder",
        "the pools allotments name and the capability ladder they slice",
    ),
    (
        "cairn://models/selection",
        "what an allotment would run on now, with the one-line why (a preview; ?models=lg,claude/fable)",
    ),
    (
        "cairn://models/embeddings",
        "the embedding model and how far history is embedded in it",
    ),
    (
        "cairn://models/sessions",
        "live model sessions on this host; stop one at cairn://models/sessions/<id>",
    ),
    (
        "cairn://models/clients",
        "outside clients of the served OpenAI-compatible API: their keys and remote grants",
    ),
];

fn unsupported(uri: &str, params: &[QueryParam], allowed: &[&str]) -> Option<String> {
    let unknown = params
        .iter()
        .find(|param| !allowed.contains(&param.key.as_str()))?;
    Some(if allowed.is_empty() {
        format!("{uri} takes no query parameters (got '{}').", unknown.key)
    } else {
        format!(
            "Unsupported query parameter '{}' for {uri}; it reads {}.",
            unknown.key,
            allowed.join(", ")
        )
    })
}

pub(super) fn when(ts: i64) -> String {
    chrono::DateTime::from_timestamp(ts, 0)
        .map(|at| at.format("%Y-%m-%d %H:%M UTC").to_string())
        .unwrap_or_else(|| ts.to_string())
}

fn tokens(n: i64) -> String {
    if n >= 1_000_000 && n % 1_000_000 == 0 {
        format!("{}M", n / 1_000_000)
    } else if n >= 1_000 && n % 1_000 == 0 {
        format!("{}k", n / 1_000)
    } else {
        n.to_string()
    }
}

fn percent(value: f64) -> String {
    format!("{}%", (value * 10.0).round() / 10.0)
}

fn per_million(price: &str) -> String {
    match price.parse::<f64>() {
        Ok(value) => format!("${}/M", (value * 1_000_000.0 * 1000.0).round() / 1000.0),
        Err(_) => price.to_string(),
    }
}

fn charge(charge: Charge) -> &'static str {
    match charge {
        Charge::Input => "in",
        Charge::Output => "out",
        Charge::CacheRead => "cache read",
        Charge::CacheWrite => "cache write",
        Charge::Reasoning => "reasoning",
        Charge::Request => "request",
        Charge::WebSearch => "web search",
    }
}

// WHY: A price of zero on any meter but input and output is left out: providers report it for every
// charge they don't make.
fn pricing(pricing: &ModelPricing) -> Option<String> {
    let mut parts = Vec::new();
    if let Some(prompt) = pricing.usd_per(Charge::Input, None, BillingUnit::Tokens) {
        parts.push(format!("in {}", per_million(prompt)));
    }
    if let Some(completion) = pricing.usd_per(Charge::Output, None, BillingUnit::Tokens) {
        parts.push(format!("out {}", per_million(completion)));
    }
    for price in &pricing.prices {
        let meter = &price.meter;
        let headline = matches!(meter.charge, Charge::Input | Charge::Output)
            && meter.modality.is_none()
            && meter.unit == BillingUnit::Tokens;
        if headline || price.usd.parse::<f64>().is_ok_and(|usd| usd == 0.0) {
            continue;
        }
        let label = match &meter.modality {
            Some(modality) => format!("{modality} {}", charge(meter.charge)),
            None => charge(meter.charge).to_string(),
        };
        let amount = match meter.unit {
            BillingUnit::Tokens => per_million(&price.usd),
            unit => format!("${}/{}", price.usd, unit.noun()),
        };
        parts.push(format!("{label} {amount}"));
    }
    (!parts.is_empty()).then(|| parts.join(", "))
}

fn modalities(modalities: &Modalities) -> Option<String> {
    if modalities.input.is_empty() && modalities.output.is_empty() {
        return None;
    }
    let side = |side: &[Modality]| {
        if side.is_empty() {
            "?".to_string()
        } else {
            side.iter()
                .map(Modality::as_str)
                .collect::<Vec<_>>()
                .join("+")
        }
    };
    Some(format!(
        "{} → {}",
        side(&modalities.input),
        side(&modalities.output)
    ))
}

fn listed_or_default(values: &[String]) -> String {
    if values.is_empty() {
        "server default".to_string()
    } else {
        values.join(", ")
    }
}

fn served(serves: &[ServedVerb]) -> Option<String> {
    enum Group<'a> {
        Verbs(Wire, Vec<&'static str>),
        Capable(&'a ServedVerb),
    }
    let mut groups: Vec<Group> = Vec::new();
    for served in serves {
        let capable = match &served.verb {
            Verb::Speak(_) | Verb::Image(_) | Verb::Embed(_) => true,
            Verb::Decide(capabilities) => !capabilities.supported_inputs().is_empty(),
            Verb::Complete(capabilities) => capabilities.supports_segments,
            Verb::Session => false,
        };
        if capable {
            groups.push(Group::Capable(served));
            continue;
        }
        let verb = served.verb.kind().as_str();
        let shared = groups.iter_mut().find_map(|group| match group {
            Group::Verbs(wire, verbs) if *wire == served.wire => Some(verbs),
            _ => None,
        });
        match shared {
            Some(verbs) => verbs.push(verb),
            None => groups.push(Group::Verbs(served.wire, vec![verb])),
        }
    }
    (!groups.is_empty()).then(|| {
        groups
            .iter()
            .map(|group| match group {
                Group::Verbs(wire, verbs) => format!("{} ({wire})", verbs.join(", ")),
                Group::Capable(served) => match &served.verb {
                    Verb::Speak(capabilities) => {
                        format!("speak ({}: {capabilities})", served.wire)
                    }
                    Verb::Image(capabilities) => {
                        format!("image ({}: {})", served.wire, capabilities.summary())
                    }
                    Verb::Embed(capabilities) => {
                        format!("embed ({}: {})", served.wire, capabilities.summary())
                    }
                    Verb::Complete(capabilities) => format!(
                        "complete ({}: segments; codecs: {}; frames: {})",
                        served.wire,
                        listed_or_default(&capabilities.segment_codecs),
                        listed_or_default(&capabilities.segment_frames),
                    ),
                    Verb::Decide(capabilities) => format!(
                        "decide ({}: {})",
                        served.wire,
                        capabilities.supported_inputs().join(", ")
                    ),
                    other => format!("{} ({})", other.kind(), served.wire),
                },
            })
            .collect::<Vec<_>>()
            .join("; ")
    })
}

fn capability(modalities_known: Option<&Modalities>, serves: &[ServedVerb]) -> String {
    let mut out = String::new();
    if let Some(text) = modalities_known.and_then(modalities) {
        let _ = write!(out, " · {text}");
    }
    match served(serves) {
        Some(text) => {
            let _ = write!(out, " · serves {text}");
        }
        None => out.push_str(" · serves nothing Cairn runs"),
    }
    out
}

fn availability(value: &ModelAvailability) -> String {
    let duration = |ms: u64, round_up: bool| {
        if ms < 1_000 {
            format!("{ms} ms")
        } else {
            cairn_core::internal::fleet::models::settings::duration_label(if round_up {
                ms.div_ceil(1_000)
            } else {
                ms / 1_000
            })
        }
    };
    let (state, pool, expected, elapsed) = match value {
        ModelAvailability::Loaded { pool } => return format!("loaded in pool `{pool}`"),
        ModelAvailability::Loadable {
            pool,
            expected_load_ms,
        } => ("loadable", pool, expected_load_ms, None),
        ModelAvailability::Loading {
            pool,
            expected_load_ms,
            elapsed_ms,
        } => ("loading", pool, expected_load_ms, Some(elapsed_ms)),
    };
    let estimate = match expected {
        Some(ms) => format!("expected load {}", duration(*ms, true)),
        None => "expected load time unknown".to_string(),
    };
    let mut text = format!("{state} in pool `{pool}`, {estimate}");
    if let Some(ms) = elapsed {
        let _ = write!(
            text,
            ", {} elapsed (not remaining time)",
            duration(*ms, false)
        );
    }
    text
}

fn availability_facts(
    aggregate: Option<&ModelAvailability>,
    by_verb: &std::collections::BTreeMap<VerbKind, ModelAvailability>,
    serving: Option<VerbKind>,
) -> Vec<String> {
    let differs = by_verb
        .values()
        .next()
        .is_some_and(|first| by_verb.values().any(|value| value != first));
    if serving.is_none() && differs {
        by_verb
            .iter()
            .map(|(verb, value)| format!("{verb}: {}", availability(value)))
            .collect()
    } else {
        aggregate.map(availability).into_iter().collect()
    }
}

fn category(category: ProviderCategory) -> &'static str {
    match category {
        ProviderCategory::Subscription => "subscription",
        ProviderCategory::Api => "metered API",
        ProviderCategory::Local => "local",
    }
}

fn heading(descriptor: &ProviderDescriptor) -> String {
    format!("{} (`{}`)", descriptor.display_name, descriptor.key)
}

fn runnable(provider: &str, model: &str) -> String {
    model_ref(&ModelSelection::new(provider, Model::new(model)))
}

pub(crate) fn index_grep_miss(pattern: &str) -> String {
    format!(
        "cairn://models indexes the facet's resources, not models. Models and the provider/model pair that runs each are listed at cairn://models/catalog?grep={pattern}"
    )
}

fn model_line(
    key: &str,
    model: &DiscoveredModel,
    provider: Option<&CatalogProvider>,
    serving: Option<VerbKind>,
) -> String {
    let mut line = format!("- `{}`", runnable(key, &model.model));
    if model.display_name != model.model {
        let _ = write!(line, " {}", model.display_name);
    }
    let mut facts = Vec::new();
    if let Some(window) = model.context_window {
        facts.push(format!("{} context", tokens(window)));
    }
    if let Some(maker) = provider.and_then(|provider| provider.maker(&model.model)) {
        facts.push(format!("by {maker}"));
    }
    if let Some(scale) = provider.and_then(|provider| provider.effort_scale(&model.model)) {
        facts.push(format!("effort {}", scale.levels.join("|")));
    }
    if let Some(price) = model.pricing.as_ref().and_then(pricing) {
        facts.push(price);
    }
    facts.extend(availability_facts(
        model.availability.as_ref(),
        &model.availability_by_verb,
        serving,
    ));
    if model.is_default {
        facts.push("provider default".to_string());
    }
    if !facts.is_empty() {
        let _ = write!(line, " — {}", facts.join(", "));
    }
    if model.hidden {
        let reason = model.description.as_deref().unwrap_or("not servable here");
        let _ = write!(line, " — unavailable: {reason}");
    } else {
        line.push_str(&capability(
            model.modalities.as_ref(),
            model.serves.as_deref().unwrap_or_default(),
        ));
    }
    line
}

fn accountless(provider: &ProviderDescriptor) -> Option<&'static str> {
    (provider.key == CAIRN_GATEWAY_KEY).then_some("this device's Cairn token")
}

// WHY: Cairn's gateway owns no account: its descriptor shares the custom credential provider, but
// no custom endpoint's key is ever its credential.
fn account_serves(account: &Value, provider: &ProviderDescriptor) -> bool {
    if accountless(provider).is_some() {
        return false;
    }
    match custom_account_id(&provider.key) {
        Some(id) => account["id"].as_str() == Some(id),
        None => provider.api_provider.is_some_and(|api_provider| {
            account["apiProvider"].as_str() == Some(api_provider.as_str())
        }),
    }
}

fn unknown_provider<'a>(
    only: Option<&str>,
    known: impl Iterator<Item = &'a str>,
) -> Option<String> {
    let key = only?;
    let known: Vec<&str> = known.collect();
    (!known.contains(&key)).then(|| {
        format!(
            "No provider '{key}' in this workspace's catalog. Known: {}.",
            known.join(", ")
        )
    })
}

pub(super) fn sorted_accounts(
    facet: &dyn Models,
    scope: &ModelScope,
) -> Result<Vec<Value>, String> {
    let mut accounts: Vec<Value> = facet
        .accounts(scope)?
        .iter()
        .map(|account| serde_json::to_value(account).unwrap_or(Value::Null))
        .collect();
    accounts.sort_by_key(|account| account["sortOrder"].as_i64().unwrap_or_default());
    Ok(accounts)
}

pub fn render_ladder(
    params: &[QueryParam],
    view: impl FnOnce()
        -> Result<cairn_core::internal::orchestrator::model_selection::LadderView, String>,
) -> Result<String, String> {
    use cairn_core::internal::orchestrator::model_selection::LadderMember;
    const URI: &str = "cairn://models/ladder";
    if let Some(error) = unsupported(URI, params, &[]) {
        return Err(error);
    }
    let view = match view() {
        Ok(view) => view,
        Err(error) => return Err(format!("Could not read the ladder: {error}")),
    };
    let mut out = String::from("# Model ladder\n\n");
    out.push_str("An allotment (`models: [sm, md, lg]`, `models: [lg, claude/fable]`) names pools and models; a launch selects inside it. Bands are listed highest first, and that order is all that ranks them. The models in one band are equally capable: a launch takes its allotment's top band and, inside it, the cheapest supply, then the workspace's provider order, then the model id. Set pools are hand-picked. Change any of it with a `cairn://settings` patch of `models` (a band pool is `{id, name?, band: true}`, a ladder entry `{model, band?, options?}`).\n");
    let member_line = |member: &LadderMember| {
        let mut facts: Vec<String> = Vec::new();
        facts.push(match &member.maker {
            Some(maker) => format!("by {maker}"),
            None => "maker unknown".to_string(),
        });
        for (key, value) in &member.options {
            let value = match value {
                cairn_core::models::PresetOptionValue::Str(value) => value.clone(),
                cairn_core::models::PresetOptionValue::Bool(value) => value.to_string(),
                cairn_core::models::PresetOptionValue::Int(value) => value.to_string(),
            };
            facts.push(format!("{key} {value}"));
        }
        if !member.pools.is_empty() {
            facts.push(format!("in {}", member.pools.join(", ")));
        }
        if let Some(newer) = &member.superseded_by {
            facts.push(format!("superseded by {newer}"));
        }
        match (&member.benchmark, &member.identity_note) {
            (Some(benchmark), _) => facts.push(benchmark.clone()),
            (None, Some(note)) => facts.push(note.clone()),
            (None, None) => {}
        }
        format!("- `{}` — {}", member.model, facts.join(", "))
    };
    out.push_str("\n## Bands\n");
    for band in &view.bands {
        if band.name == band.id {
            let _ = writeln!(out, "\n### {}\n", band.id);
        } else {
            let _ = writeln!(out, "\n### {} (`{}`)\n", band.name, band.id);
        }
        if band.members.is_empty() {
            out.push_str("Empty.\n");
        }
        for member in &band.members {
            out.push_str(&member_line(member));
            out.push('\n');
        }
    }
    if !view.pools.is_empty() {
        out.push_str("\n## Set pools\n\n");
        for pool in &view.pools {
            let members = if pool.members.is_empty() {
                "empty".to_string()
            } else {
                format!("[{}]", pool.members.join(", "))
            };
            let _ = writeln!(out, "- `{}` set {members}", pool.id);
        }
    }
    let defaults: Vec<String> = view
        .default_models
        .iter()
        .map(ToString::to_string)
        .collect();
    let _ = writeln!(
        out,
        "\nDefault allotment (a definition naming none): [{}]",
        defaults.join(", ")
    );
    out.push_str("\n## Not in a band\n\n");
    if view.unplaced.is_empty() {
        out.push_str("Every served session model on an installed provider is in a band.\n");
    } else {
        out.push_str("Served session models on installed providers that no band holds. Named directly or held by a set pool, one selects in the band the benchmarks suggest; with no suggestion it counts as the top of its allotment. A suggestion never puts a model in a band.\n\n");
        for model in &view.unplaced {
            let mut facts: Vec<String> = Vec::new();
            if let Some(band) = &model.suggested_band {
                facts.push(format!("suggested {band}"));
            }
            match (&model.benchmark, &model.identity_note) {
                (Some(benchmark), _) => facts.push(benchmark.clone()),
                (None, Some(note)) => facts.push(note.clone()),
                (None, None) => {}
            }
            if facts.is_empty() {
                let _ = writeln!(out, "- `{}`", model.model);
            } else {
                let _ = writeln!(out, "- `{}` — {}", model.model, facts.join(", "));
            }
        }
    }
    if !view.conversion_notes.is_empty() {
        out.push_str("\n## From the conversion of tiers\n\n");
        for note in &view.conversion_notes {
            let _ = writeln!(out, "- {note}");
        }
    }
    if !view.benchmark_attribution.is_empty() {
        out.push_str("\n## Benchmark data\n\n");
        if let Some(note) = &view.benchmark_note {
            let _ = writeln!(out, "{note}\n");
        }
        out.push_str("A suggestion compares a model's benchmark solve rate with each band's lowest measured member: it is the highest band whose lowest member the model reaches, else the lowest band with a measured member. A release placed at its predecessor's level for want of results of its own calibrates nothing.\n\n");
        for line in &view.benchmark_attribution {
            let _ = writeln!(out, "- {line}");
        }
    }
    Ok(out)
}

pub fn render_selection(
    params: &[QueryParam],
    preview: impl FnOnce(
        Option<Vec<String>>,
        VerbKind,
    ) -> cairn_core::internal::orchestrator::model_selection::SelectionPreview,
) -> Result<String, String> {
    use cairn_core::internal::orchestrator::model_selection::PreviewedAllotment;
    const URI: &str = "cairn://models/selection";
    if let Some(error) = unsupported(URI, params, &["models", "verb"]) {
        return Err(error);
    }
    let verb = cairn_core::internal::orchestrator::model_selection::preview_verb(
        find_query_value(params, "verb"),
    )?;
    let allotment: Option<Vec<String>> = find_query_value(params, "models").map(|raw| {
        raw.split(',')
            .map(str::trim)
            .filter(|entry| !entry.is_empty())
            .map(str::to_string)
            .collect()
    });
    let preview = preview(allotment, verb);
    let asked = match &preview.asked {
        PreviewedAllotment::Asked(entries) => format!("[{}]", entries.join(", ")),
        PreviewedAllotment::WorkspaceDefault => "The workspace's default allotment".to_string(),
        PreviewedAllotment::DecisionModel(model) => {
            format!("The workspace's `decisionModel`, [{model}],")
        }
        PreviewedAllotment::BestDecisionOffer => {
            "No `decisionModel` is set, so the catalog's best decision offer".to_string()
        }
    };
    let mut out = String::from("# Model selection preview\n\n");
    let _ = writeln!(
        out,
        "{asked} for {}, if it launched now. A preview: nothing is stored, no constraint applies, and usage is what was last measured.\n",
        verb.as_str()
    );
    let record = match preview.record {
        Ok(record) => record,
        Err(refusal) => {
            let _ = writeln!(out, "Refused: {refusal}");
            if let PreviewedAllotment::DecisionModel(_) = preview.asked {
                let _ = writeln!(
                    out,
                    "\nEvery decision node without its own models is refused until `decisionModel` names what an installed provider serves. The offers that serve decide now: `cairn://models/decide`."
                );
            }
            return Ok(out);
        }
    };
    let best_offer = preview.asked == PreviewedAllotment::BestDecisionOffer;
    let _ = writeln!(out, "**{}**\n", record.provenance);
    let mut chosen = format!(
        "Chosen: `{}/{}`",
        record.chosen.backend,
        record.chosen.model.as_str()
    );
    if let Some(effort) = &record.extras.reasoning_effort {
        let _ = write!(chosen, " @ {effort}");
    }
    if let Some(account) = &record.account {
        let _ = write!(
            chosen,
            " on {}",
            agent_account_name(&account.id, &account.label)
        );
    }
    if let Some(maker) = &record.maker {
        let _ = write!(chosen, ", by {maker}");
    }
    if let Some(band) = &record.band {
        let _ = write!(chosen, ", band {band}");
    }
    let _ = writeln!(out, "{chosen}");
    for relaxation in &record.relaxations {
        let _ = writeln!(out, "Relaxed: {relaxation}");
    }
    if best_offer {
        out.push_str("\nNo allotment is walked: every offer that serves decide, best first, is at `cairn://models/decide`.\n");
        return Ok(out);
    }
    render_task_estimate(&mut out, record.task.as_ref());
    out.push_str(
        "\n## Candidates\n\nUsable offers in supply order, then everything set aside.\n\n",
    );
    for candidate in &record.candidates {
        let mut line = format!("- `{}`", candidate.model);
        if let Some(band) = &candidate.band {
            let _ = write!(line, " {band}");
            if candidate.band_source == Some(cairn_config::allotment::BandSource::Benchmarks) {
                line.push_str(" (suggested by benchmarks)");
            }
        }
        if let Some(maker) = &candidate.maker {
            let _ = write!(line, ", by {maker}");
        }
        let state = match &candidate.cost {
            Some(Some(_)) => "",
            Some(None) => "set aside: ",
            None => "no cost record: ",
        };
        if let Some(note) = &candidate.identity_note {
            let _ = write!(line, " · {note}");
        }
        let _ = write!(line, " — {state}{}", candidate.note);
        let _ = writeln!(out, "{line}");
        if let Some(cost) = candidate.ranked_cost() {
            render_candidate_cost(&mut out, cost);
        }
    }
    Ok(out)
}

fn render_task_estimate(
    out: &mut String,
    task: Option<&cairn_core::execution::model_selection::TaskEstimate>,
) {
    let Some(task) = task else { return };
    let role = task.role.as_deref().unwrap_or("pooled across roles");
    let _ = writeln!(out, "\n## Task estimate\n\nRole: {role}");
    if task.families.is_empty() {
        out.push_str("\nNo family size estimate is available.\n");
    }
    for family in &task.families {
        let _ = write!(
            out,
            "\n- `{}`: p50 ${:.3}, p90 ${:.3} at list price",
            family.family, family.p50, family.p90
        );
        if !family.basis.is_empty() {
            let _ = write!(out, " ({})", family.basis.join("; "));
        }
        out.push('\n');
    }
}

fn render_candidate_cost(
    out: &mut String,
    cost: &cairn_core::execution::model_selection::CandidateCost,
) {
    let effective = &cost.effective;
    if let Some(account) = &cost.account_id {
        let _ = writeln!(out, "  - Account: `{account}`");
    }
    if effective.dollars.is_some() && effective.p_fit.is_some() {
        let _ = writeln!(
            out,
            "  - Signed terms (USD): recovery {:+.3}, displacement {:+.3}, overflow {:+.3}, cache re-prime {:+.3}, hold {:+.3}",
            effective.recovered, effective.displaced, effective.overflow, effective.reprime, effective.hold
        );
    }
    if let Some(window) = &effective.binding {
        let _ = write!(out, "  - Binding window: {}", window.name);
        if let Some(at) = window.captured_at {
            let _ = write!(out, ", measured {}", when(at));
        }
        if let Some(at) = window.resets_at {
            let _ = write!(out, ", resets {}", when(at));
        }
        out.push('\n');
    }
    for other in &cost.other_accounts {
        let price = other.dollars.map_or_else(
            || "unpriced".to_owned(),
            |dollars| format!("{dollars:+.3} USD"),
        );
        let _ = writeln!(out, "  - Other account `{}`: {price}", other.account_id);
    }
}

pub(crate) fn render_index() -> String {
    let mut out = String::from(
        "# cairn-models\n\nHow tokens are produced, routed, and accounted. Every read shows what Settings → Providers shows for this workspace, and none reveals a credential value.\n\n",
    );
    for (uri, what) in INDEX {
        let _ = writeln!(out, "- `{uri}` — {what}");
    }
    out
}

pub(crate) fn render_decide(
    facet: &dyn Models,
    workspace_default: &cairn_core::internal::orchestrator::model_defaults::SettingStanding,
) -> Result<String, String> {
    let mut out = String::from(
        "# Decide\n\nInvoke with `run`, not `write`: `run({commands:[{target:\"cairn://models/decide\", payload:{args_json:{model, input, questions, provider?, requirements?, segments?, images?, adapter?}}}]})`. Each question is answered in order with the model's probability over every answer and how it was measured; a declined question comes back as a refusal. The model is never chosen for you.\n\nThree inputs go only to an offer whose catalog line declares them (`decide (systemone: segments, images, adapters)`), and any other offer is refused before anything is sent: `segments: [{content, path?}]` is context read before `input`, built once on the server and reused by content on later calls (rebuilt if the server evicted it), `images` are `data:image/...;base64,` URIs every question sees in order, and `adapter` (or a question's own `adapter`) names a post-context adapter the server lists.\n\nAn `adapter` may instead be a thread bucket prefix URI (`cairn://p/<project>/t/<thread>/buckets/<bucket>/<prefix>`) holding exactly `adapter_config.json`, `adapter_model.safetensors` and optionally `instinct_manifest.json`. Every call authorizes the caller's read of that prefix and journals a `used` row, warm or cold; the bucket must be in the calling run's project and not `restricted`, and the bundle's declared base model must be the deployment's. Cairn stages it once onto a Cairn inference deployment's head as `bucket-<sha256[:16]>` (so plain `bucket-*` names are refused), restages it once if the server lost it, and the reply's `adapters` names each URI's content key, bundle digest, the bindings it was pinned to and whether it was staged `cold`, `warm` or `restaged`.\n\nThe reply carries `inputTokens` (the whole prompt) and `cachedInputTokens` (the part of it read from the provider's prompt cache): each is null when unreported, preserves an explicit zero, and otherwise carries the provider-reported count. A provider reports a cached count on whichever wire it answers over (OpenRouter and oMLX do); one that reports none leaves it null. The reply carries the call's `cost` and `costSource`: `provider` when the provider reported what it charged, `catalog` when it did not and the cost is the catalog's list price for the tokens it reported, cached tokens at the cache-read rate (no cost when the offer lists no cache-read price). `requirements: {zeroDataRetention: true}` admits only a deployment that keeps none of the input (an OpenRouter model with a zero-retention endpoint, the operator's own hardware, a private custom endpoint, or a provider declared in `zeroDataRetentionProviders`) and refuses anything else before it is sent; the workspace's OpenRouter zero-retention setting requires it of every OpenRouter call. The reply's `zeroDataRetention` says what required it and how it was kept.\n\n",
    );
    match (&workspace_default.value, &workspace_default.refusal) {
        (Some(model), None) => {
            let _ = writeln!(
                out,
                "Workspace default: `{model}` (`decisionModel`), which a recipe or route decision node without its own models selects within; what it chooses now: `cairn://models/selection?verb=decide`.\n"
            );
        }
        (Some(model), Some(refusal)) => {
            let _ = writeln!(
                out,
                "Workspace default: `{model}` (`decisionModel`) does not resolve now: {refusal}. Every recipe or route decision node without its own models is refused until it names a model an installed provider serves for decide (Settings → Models).\n"
            );
        }
        (None, _) => {
            let _ = writeln!(
                out,
                "Workspace default: none (`decisionModel` is unset), so a recipe or route decision node without its own models takes the catalog's best decision offer.\n"
            );
        }
    }
    let catalog = match facet.catalog(&ModelScope::workspace()) {
        Ok(catalog) => catalog,
        Err(error) => {
            let _ = writeln!(out, "Could not read the catalog: {error}");
            return Ok(out);
        }
    };
    let offers = catalog.offers_serving(VerbKind::Decide);
    if offers.is_empty() {
        let _ = writeln!(
            out,
            "Nothing in this workspace serves decide yet. {}",
            cairn_models::interface::fixes(VerbKind::Decide)
        );
        return Ok(out);
    }
    out.push_str("## Offers that serve decide\n\n");
    let names = catalog.request_names(&offers);
    for (offer, name) in offers.iter().zip(names) {
        let _ = writeln!(out, "{}", decide_offer_line(&name, offer));
    }
    out.push_str("\nAn offer over `openai-chat` not yet seen to answer is asked one probe question before its first decision, because Cairn reads its logprobs itself; an offer over a decision wire (`openai-decisions`, `systemone`) is taken at its word whatever it measures. Each offer in full: `cairn://models/catalog?serves=decide`.\n");
    Ok(out)
}

fn decide_offer_line(name: &str, offer: &cairn_models::interface::SelectedOffer) -> String {
    let measured = offer
        .measured_by()
        .map_or("nothing", |method| method.as_str());
    format!(
        "- `{name}` on `{}` — measured by {measured}, over `{}`",
        offer.provider, offer.served.wire
    )
}

pub(crate) fn render_embed(facet: &dyn Models) -> Result<String, String> {
    let mut out = String::from(
        "# Embed\n\nInvoke with `run`, not `write`: `run({commands:[{target:\"cairn://models/embed\", payload:{args_json:{model, input, purpose?, width?, save?, requirements?}}}]})`. It embeds each text, in input order, with the exact model and width that produce the vectors. `purpose` is `document` (the default) or `query`; `width` asks for exactly that many dimensions, and is refused when the offer cannot return it. `requirements: {zeroDataRetention: true}` admits only a deployment that keeps none of the texts and refuses anything else before it is sent; the reply's `zeroDataRetention` says how it was kept. The reply's `cost` is the provider's figure, or the catalog's list price for the tokens reported (`costSource` says which). The model is never chosen for you.\n\nThe reply is saved into your node's `$TMPDIR`, and the result is one line (`N × D · model · provider · cost · latency`) and the two files: `embeddings/<stamp>-<id>.json` holds the whole reply (model, dims, provider, usage, cost, and the input texts beside their vectors), and the `.npy` beside it holds the vectors as float32, shape `[N, dims]`. Your next `run` finds them on whatever machine it lands. Load them in Python with `np.load(os.environ[\"TMPDIR\"] + \"/embeddings/<name>.npy\")`, or in Bun with `(await Bun.file(process.env.TMPDIR + \"/embeddings/<name>.json\").json()).vectors`. A script also gets every vector in the item's `data`, with the paths as `saved`. Pass `save: false` when embedding a corpus in many calls, so the copies do not fill the scratch; an unsaved result is the whole reply.\n\n",
    );
    let catalog = match facet.catalog(&ModelScope::workspace()) {
        Ok(catalog) => catalog,
        Err(error) => {
            let _ = writeln!(out, "Could not read the catalog: {error}");
            return Ok(out);
        }
    };
    let offers = catalog.offers_serving(VerbKind::Embed);
    if offers.is_empty() {
        let _ = writeln!(
            out,
            "Nothing in this workspace serves embed yet. {}",
            cairn_models::interface::fixes(VerbKind::Embed)
        );
        return Ok(out);
    }
    out.push_str("## Offers that serve embed\n\nEach is named as `model` takes it, qualified as `provider/model` where another provider offers the same model; it gives its native width, the other widths it can return, how it tells documents from queries, and its batch limits. A request over the limits is split into consecutive requests and joined in order.\n\n");
    let names = catalog.request_names(&offers);
    for (offer, name) in offers.iter().zip(names) {
        let declared = match &offer.served.verb {
            Verb::Embed(capabilities) => capabilities.summary(),
            _ => "declares nothing".to_string(),
        };
        let _ = writeln!(out, "- `{name}` on `{}` — {declared}", offer.provider);
    }
    out.push_str("\nEach offer in full: `cairn://models/catalog?serves=embed`.\n");
    Ok(out)
}

pub(crate) fn render_media(
    facet: &dyn Models,
    verb: VerbKind,
    workspace_default: &cairn_core::internal::orchestrator::model_defaults::SettingStanding,
) -> Result<String, String> {
    let (title, uri, takes, setting, section) = match verb {
        VerbKind::Image => (
            "Image",
            "cairn://models/image",
            "prompt, model?, provider?, count?, size? | aspect? | orientation?, references?, edit?, extras?",
            "imageModel",
            "Images",
        ),
        _ => (
            "Speak",
            "cairn://models/speak",
            "text, voice, model?, provider?, format?, speed?, instructions?",
            "speechModel",
            "Speech",
        ),
    };
    let mut out = format!(
        "# {title}\n\nInvoke with `run`, not `write`: `run({{commands:[{{target:\"{uri}\", payload:{{args_json:{{{takes}}}}}}}]}})`. What it makes is stored in the calling run's issue (or thread) and the reply names its address; read cairn://help or the affordances below for the full shape.\n\n"
    );
    match (&workspace_default.value, &workspace_default.refusal) {
        (Some(model), None) => {
            let _ = writeln!(
                out,
                "Default: `{model}` (`{setting}`), used when a request names no model.\n"
            );
        }
        (Some(model), Some(refusal)) => {
            let _ = writeln!(
                out,
                "Default: `{model}` (`{setting}`) does not resolve now: {refusal}. A request that names no model is refused until it names one an installed provider serves (Settings → Models → {section}).\n"
            );
        }
        (None, _) => {
            let _ = writeln!(
                out,
                "Default: none. A request that names no model is refused until `{setting}` is set (Settings → Models → {section}).\n"
            );
        }
    }
    let catalog = match facet.catalog(&ModelScope::workspace()) {
        Ok(catalog) => catalog,
        Err(error) => {
            let _ = writeln!(out, "Could not read the catalog: {error}");
            return Ok(out);
        }
    };
    let offers = catalog.offers_serving(verb);
    if offers.is_empty() {
        let _ = writeln!(
            out,
            "Nothing in this workspace serves {} yet. {}",
            verb.as_str(),
            cairn_models::interface::fixes(verb)
        );
        return Ok(out);
    }
    let _ = writeln!(out, "## Offers that serve {}\n", verb.as_str());
    let names = catalog.request_names(&offers);
    for (offer, name) in offers.iter().zip(names) {
        let declared = match &offer.served.verb {
            Verb::Image(capabilities) => capabilities.summary(),
            Verb::Speak(capabilities) => capabilities.to_string(),
            _ => "declares nothing".to_string(),
        };
        let _ = writeln!(
            out,
            "- `{name}` on `{}` ({}) — {declared}",
            offer.provider, offer.served.wire
        );
    }
    let _ = writeln!(
        out,
        "\nEach offer in full: `cairn://models/catalog?serves={}`.",
        verb.as_str()
    );
    Ok(out)
}

const COMPLETE_MODELS_NAMED: usize = 5;

pub(crate) fn render_complete(facet: &dyn Models) -> Result<String, String> {
    let mut out = String::from(
        "# Complete\n\nInvoke with `run`, not `write`: `run({commands:[{target:\"cairn://models/complete\", payload:{args_json:{model, prompt | messages, system?, options?, output?, segments?, segmentCodec?, segmentFrame?, requirements?}}}]})`. `requirements: {zeroDataRetention: true}` admits only a deployment that keeps none of the conversation and refuses anything else before it is sent; the reply's `zeroDataRetention` says how it was kept. One tool-free completion, sent and journaled exactly as a named response's is, without writing a definition first. `output` is a JSON Schema the answer must meet; the parsed answer comes back as `structured`. The model is never chosen for you.\n\n`segments: [{content, path?}]` mounts shared context in order on offers declaring `supportsSegments`. Choose `segmentCodec` and `segmentFrame` from the offer's `segmentCodecs` and `segmentFrames`, or omit them for server defaults. Cairn reuses cached IDs across complete and decide, and rebuilds evicted segments once.\n\nThe reply contains `text`, nullable `reasoning`, the selected `model` and `provider`, `usage`, optional `cost` (USD) with `costSource` (`provider`, or `catalog` when it is the list price for the tokens reported), `latencyMs`, and `history` (the response-history URI). `structured` is present only when an output schema was supplied and satisfied. `usage` contains `inputTokens`, `outputTokens`, `cachedInputTokens`, and `reasoningTokens`: each is null when unreported, preserves an explicit zero, and otherwise carries the provider-reported count. Reasoning tokens are a detail of output tokens, not an additional total. A mounted completion also returns `segmentStats` with `checkedHits`, `serverHits`, and `built`. `reasoning` contains only visible plain reasoning or summaries, concatenated in provider order up to 16 KiB of UTF-8 in total; absent, empty, or over-limit reasoning is null, never truncated. Opaque signatures, redacted thinking, and encrypted continuation state are excluded. Chat accepts `reasoning` and `reasoning_content`; visible structured details take precedence, otherwise plain text is used. Messages exposes visible thinking, and Responses exposes summary text. Claude and Codex one-shot CLI replies currently return null reasoning. After a schema retry, reply text, reasoning, and usage describe the accepted attempt.\n\n",
    );
    let catalog = match facet.catalog(&ModelScope::workspace()) {
        Ok(catalog) => catalog,
        Err(error) => {
            let _ = writeln!(out, "Could not read the catalog: {error}");
            return Ok(out);
        }
    };
    let mut providers: Vec<(String, Vec<String>)> = Vec::new();
    for offer in catalog.offers_serving(VerbKind::Complete) {
        match providers.iter_mut().find(|(key, _)| *key == offer.provider) {
            Some((_, models)) => models.push(offer.model),
            None => providers.push((offer.provider, vec![offer.model])),
        }
    }
    if providers.is_empty() {
        let _ = writeln!(
            out,
            "Nothing in this workspace serves complete yet. {}",
            cairn_models::interface::fixes(VerbKind::Complete)
        );
        return Ok(out);
    }
    out.push_str("## Providers that serve complete\n\nName a model as `provider/model`, or by its catalog id.\n\n");
    for (provider, models) in providers {
        let named = models
            .iter()
            .take(COMPLETE_MODELS_NAMED)
            .map(|model| format!("`{model}`"))
            .collect::<Vec<_>>()
            .join(", ");
        let more = models.len().saturating_sub(COMPLETE_MODELS_NAMED);
        let _ = write!(
            out,
            "- `{provider}` — {} model{}: {named}",
            models.len(),
            if models.len() == 1 { "" } else { "s" }
        );
        if more > 0 {
            let _ = write!(
                out,
                " and {more} more (`cairn://models/catalog?serves=complete&provider={provider}`)"
            );
        }
        out.push('\n');
    }
    Ok(out)
}

pub fn render_catalog(facet: &dyn Models, params: &[QueryParam]) -> Result<String, String> {
    const URI: &str = "cairn://models/catalog";
    if let Some(error) = unsupported(
        URI,
        params,
        &["view", "provider", "installed", "serves", "format"],
    ) {
        return Err(error);
    }
    let json = match find_query_value(params, "format") {
        None | Some("markdown") => false,
        Some("json") => true,
        Some(other) => {
            return Err(format!(
                "Unknown format '{other}' for {URI}; expected markdown or json."
            ))
        }
    };
    let serving = match find_query_value(params, "serves") {
        None => None,
        Some(value) => match VerbKind::parse(value) {
            Some(verb) => Some(verb),
            None => {
                return Err(format!(
                    "Unknown serves='{value}' for {URI}; expected one of {}.",
                    VerbKind::ALL.map(VerbKind::as_str).join(", ")
                ))
            }
        },
    };
    let include_uninstalled = match find_query_value(params, "installed") {
        None => false,
        Some("all") => true,
        Some(other) => {
            return Err(format!(
                "Unknown installed='{other}' for {URI}; expected all."
            ))
        }
    };
    let only = find_query_value(params, "provider");
    let scope = ModelScope::workspace();
    match find_query_value(params, "view") {
        None | Some("providers") => {
            let mut listing = match facet.catalog_listing(&scope, serving) {
                Ok(listing) => listing,
                Err(error) => return Err(format!("Could not read the catalog: {error}")),
            };
            let keys = listing
                .providers
                .iter()
                .map(|provider| provider.descriptor.key.as_ref());
            if let Some(refusal) = unknown_provider(only, keys) {
                return Err(refusal);
            }
            if json {
                listing.providers.retain(|provider| {
                    (include_uninstalled || provider.installed)
                        && only.is_none_or(|key| provider.descriptor.key == key)
                });
                if listing.selected.as_ref().is_some_and(|offer| {
                    !listing
                        .providers
                        .iter()
                        .any(|provider| provider.descriptor.key == offer.provider)
                }) {
                    listing.selected = None;
                }
                return Ok(
                    serde_json::to_string_pretty(&listing).expect("catalog listing serializes")
                );
            }
            let accounts = sorted_accounts(facet, &scope).unwrap_or_default();
            let catalog = facet.catalog(&scope).ok();
            Ok(render_providers(
                &listing,
                catalog.as_ref(),
                &accounts,
                only,
                include_uninstalled,
            ))
        }
        Some("models") => {
            let catalog = match facet.catalog(&scope) {
                Ok(catalog) => catalog,
                Err(error) => return Err(format!("Could not read the catalog: {error}")),
            };
            let keys = catalog
                .providers
                .iter()
                .map(|provider| provider.descriptor.key.as_ref());
            if let Some(refusal) = unknown_provider(only, keys) {
                return Err(refusal);
            }
            Ok(render_models(&catalog, only, serving, json))
        }
        Some(other) => Err(format!(
            "Unknown view '{other}' for {URI}; expected providers or models."
        )),
    }
}

fn discovery_state(provider: &ListedProvider) -> Option<String> {
    let call = rediscover_call(&provider.descriptor.key);
    let failed = provider
        .catalog
        .as_ref()
        .is_some_and(|models| models.error.is_some());
    match provider.discovery {
        Some(DiscoveryActivity::Running) => Some("Discovery: running now".to_string()),
        Some(DiscoveryActivity::Retrying { at }) => Some(format!(
            "Discovery: failed; waiting to retry at {}. To run it now, {call}.",
            chrono::DateTime::from_timestamp(at, 0)
                .map(|at| at.format("%Y-%m-%d %H:%M:%S UTC").to_string())
                .unwrap_or_else(|| at.to_string())
        )),
        None if failed => Some(format!(
            "Discovery: failed, and not retried until its cause is fixed. To run it again, {call}."
        )),
        None if provider.discovered == 0
            && !provider
                .catalog
                .as_ref()
                .is_some_and(|models| models.refreshed_at.is_some()) =>
        {
            Some(format!("Discovery: not run yet. To run it, {call}."))
        }
        None => None,
    }
}

fn render_providers(
    listing: &CatalogListing,
    catalog: Option<&Catalog>,
    accounts: &[Value],
    only: Option<&str>,
    include_uninstalled: bool,
) -> String {
    let serving = listing.serves;
    let installed: Vec<&ListedProvider> = listing
        .providers
        .iter()
        .filter(|provider| provider.installed)
        .filter(|provider| only.is_none_or(|key| provider.descriptor.key == key))
        .collect();
    let mut out = String::from("# Model catalog\n\n");
    let _ = writeln!(
        out,
        "{} installed provider{}, in Settings → Providers order. Each model line leads with the `provider/model` pair that runs it, as a task's `models` entry or a thread's `model`; the pools an allotment selects within are at cairn://models/ladder.",
        installed.len(),
        if installed.len() == 1 { "" } else { "s" }
    );
    for provider in installed {
        let descriptor = &provider.descriptor;
        let _ = writeln!(
            out,
            "\n## {} — {}",
            heading(descriptor),
            category(descriptor.category)
        );
        let configured = accounts
            .iter()
            .filter(|account| account_serves(account, descriptor))
            .count();
        if let Some(credential) = accountless(descriptor) {
            let _ = writeln!(out, "Configured: {credential}");
        } else if configured == 0 {
            let _ = writeln!(out, "Needs setup: {}", descriptor.setup_requirement);
        } else {
            let _ = writeln!(
                out,
                "Configured: {configured} account{}",
                if configured == 1 { "" } else { "s" }
            );
        }
        match served(&provider.serves) {
            Some(text) => {
                let _ = writeln!(out, "Serves: {text}");
            }
            None => out.push_str(
                "Serves: nothing by default; each model serves what its discovery declares\n",
            ),
        }
        for unable in &provider.unable {
            let _ = writeln!(
                out,
                "Unable: `{}` cannot {}: it {}",
                unable.model, unable.verb, unable.why
            );
        }
        if let Some(state) = discovery_state(provider) {
            let _ = writeln!(out, "{state}");
        }
        match &provider.catalog {
            None => {}
            Some(models) => {
                let refreshed = models
                    .refreshed_at
                    .map(|at| format!(", refreshed {}", when(at)))
                    .unwrap_or_default();
                match serving {
                    None => {
                        let _ = writeln!(out, "Models ({}{refreshed}):", provider.discovered);
                    }
                    Some(verb) => {
                        let _ = writeln!(
                            out,
                            "Models serving {verb} ({} of {}{refreshed}):",
                            models.models.len(),
                            provider.discovered
                        );
                    }
                }
                if let Some(error) = &models.error {
                    let _ = writeln!(out, "Discovery error: {error}");
                }
                let record = catalog.and_then(|catalog| {
                    catalog
                        .providers
                        .iter()
                        .find(|known| known.descriptor.key == descriptor.key)
                });
                for model in &models.models {
                    out.push_str(&model_line(&descriptor.key, model, record, serving));
                    out.push('\n');
                }
            }
        }
    }
    if include_uninstalled {
        let absent: Vec<&ListedProvider> = listing
            .providers
            .iter()
            .filter(|provider| !provider.installed)
            .filter(|provider| only.is_none_or(|key| provider.descriptor.key == key))
            .collect();
        let _ = writeln!(out, "\n## Not installed ({})", absent.len());
        for provider in absent {
            let _ = writeln!(
                out,
                "- {} — {}. {}",
                heading(&provider.descriptor),
                category(provider.descriptor.category),
                provider.descriptor.summary
            );
        }
    }
    out
}

fn render_models(
    catalog: &Catalog,
    only: Option<&str>,
    serving: Option<VerbKind>,
    json: bool,
) -> String {
    let models: Vec<_> = catalog
        .models()
        .into_iter()
        .filter(|model| only.is_none_or(|key| model.offers.iter().any(|o| o.provider == key)))
        .filter_map(|mut model| {
            if let Some(verb) = serving {
                model.offers.retain(|offer| offer.selected(verb).is_some());
                for offer in &mut model.offers {
                    offer.availability = offer.availability_for(verb).cloned();
                }
            }
            (!model.offers.is_empty()).then_some(model)
        })
        .collect();
    if json {
        return serde_json::to_string_pretty(&models).expect("catalog models serialize");
    }
    let mut out = String::from("# Model catalog — models\n\n");
    let _ = writeln!(
        out,
        "{} model{} across the installed providers, each under its canonical model id when known, otherwise `provider/model`. Offers merge only when identity resolves them to the same model, the one benchmark results and the ladder share. Each offer leads with the `provider/model` pair that runs it. Aliases list provider spellings; names resolve by provider-qualified native id, then provider spelling, then canonical id.{}\n",
        models.len(),
        if models.len() == 1 { "" } else { "s" },
        serving
            .map(|verb| format!(" Only offers that serve {verb} are listed."))
            .unwrap_or_default()
    );
    for model in models {
        let _ = write!(out, "- `{}`", model.catalog_id);
        if model.display_name != model.catalog_id {
            let _ = write!(out, " {}", model.display_name);
        }
        out.push('\n');
        for offer in &model.offers {
            let mut facts = Vec::new();
            if let Some(note) = &offer.identity_note {
                facts.push(note.clone());
            }
            if let Some(canonical) = &offer.canonical {
                facts.push(format!("canonical `{canonical}`"));
            }
            if let Some(window) = offer.context_window {
                facts.push(format!("{} context", tokens(window)));
            }
            if let Some(price) = offer.pricing.as_ref().and_then(pricing) {
                facts.push(price);
            }
            facts.extend(availability_facts(
                offer.availability.as_ref(),
                &offer.availability_by_verb,
                serving,
            ));
            let _ = write!(out, "  - `{}`", runnable(&offer.provider, &offer.model));
            if !facts.is_empty() {
                let _ = write!(out, " ({})", facts.join(", "));
            }
            out.push_str(&capability(offer.modalities.as_ref(), &offer.serves));
            out.push('\n');
        }
        if !model.aliases.is_empty() {
            let aliases: Vec<String> = model
                .aliases
                .iter()
                .map(|alias| format!("`{alias}`"))
                .collect();
            let _ = writeln!(out, "  - aliases: {}", aliases.join(", "));
        }
    }
    out
}

fn credential_kind(account: &Value) -> String {
    let kind = match account["authType"].as_str().unwrap_or_default() {
        "claude_profile" => "Cairn-managed Claude sign-in".to_string(),
        "oauth_token" => "ChatGPT sign-in".to_string(),
        "api_key" => "API key".to_string(),
        "base_url" => "host".to_string(),
        "actual_target" => format!(
            "Actual target ({})",
            account["targetKind"].as_str().unwrap_or("local")
        ),
        "custom_endpoint" => "custom endpoint".to_string(),
        other => other.to_string(),
    };
    let mut parts = vec![kind];
    if let Some(url) = account["baseUrl"].as_str() {
        parts.push(format!("at {url}"));
    }
    if let Some(protocol) = account["protocol"].as_str() {
        parts.push(format!("speaks {protocol}"));
    }
    if account["hasApiKey"].as_bool() == Some(true) {
        parts.push("bearer key stored".to_string());
    }
    if let Some(headers) = account["headerNames"].as_array() {
        let names: Vec<&str> = headers.iter().filter_map(Value::as_str).collect();
        if !names.is_empty() {
            parts.push(format!("headers {} (values hidden)", names.join(", ")));
        }
    }
    parts.join(", ")
}

// WHY: A window whose reset has passed has rolled over since it was measured, so showing its number
// as left would report an account that emptied before its reset as still empty after it.
fn window_line(window: &Value, captured_at: Option<i64>, now: i64) -> String {
    let label = window["label"].as_str().unwrap_or("window");
    let remaining = percent(window["remainingPercent"].as_f64().unwrap_or_default());
    let live = serde_json::from_value::<ProviderUsageWindow>(window.clone())
        .is_ok_and(|parsed| parsed.is_live_at(captured_at.unwrap_or_default(), now));
    if !live {
        let measured = captured_at
            .map(|at| format!(" at {}", when(at)))
            .unwrap_or_default();
        return format!(
            "{label}: expired — read {remaining} left{measured}, but the window has rolled over since, so this is history, not current capacity"
        );
    }
    let mut line = format!("{label}: {remaining} left");
    if let Some(target) = window["scopeTarget"].as_str() {
        let _ = write!(line, " ({target} only)");
    }
    if let Some(reset) = window["resetsAt"].as_i64() {
        let _ = write!(line, ", resets {}", when(reset));
    } else if let Some(text) = window["resetAtText"].as_str() {
        let _ = write!(line, ", resets {text}");
    }
    line
}

fn plan_text(account: &Value) -> String {
    let subscription = &account["subscription"];
    let Some(label) = subscription["label"].as_str() else {
        return account["plan"]
            .as_str()
            .map(|plan| format!(" · plan {plan}"))
            .unwrap_or_default();
    };
    let mut text = match subscription["monthlyUsd"].as_u64() {
        Some(usd) => format!(" · plan {label} ${usd}/mo"),
        None => format!(" · plan {label}, no price"),
    };
    let options: Vec<&str> = subscription["options"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|option| option["key"].as_str())
        .collect();
    if !options.is_empty() {
        let _ = write!(text, " (set_plan: {})", options.join(" | "));
    }
    text
}

fn resets_text(resets: &ProviderPoolAccountResets) -> String {
    let mut text = format!(
        "{} usage reset{}",
        resets.available_count,
        if resets.available_count == 1 { "" } else { "s" }
    );
    if let Some(expires) = resets.soonest_expires_at {
        let _ = write!(text, ", soonest expires {}", when(expires));
    }
    text
}

fn account_resets(
    facet: &dyn Models,
    scope: &ModelScope,
) -> HashMap<String, ProviderPoolAccountResets> {
    facet
        .usage(scope, None)
        .unwrap_or_default()
        .into_iter()
        .flat_map(|pool| pool.accounts)
        .filter_map(|account| Some((account.account_id, account.reset_credits?)))
        .collect()
}

fn account_block(
    account: &Value,
    now: i64,
    pending: &[PendingSignIn],
    resets: &HashMap<String, ProviderPoolAccountResets>,
    out: &mut String,
) {
    let label = account["label"].as_str().unwrap_or_default();
    let id = account["id"].as_str().unwrap_or_default();
    let name = agent_account_name(id, label);
    if name == id {
        let _ = write!(out, "- `{id}` — {}", credential_kind(account));
    } else {
        let _ = write!(out, "- **{name}** `{id}` — {}", credential_kind(account));
    }
    out.push_str(&plan_text(account));
    match account["projectId"].as_str() {
        Some(project) => {
            let _ = write!(out, " · private to project {project}");
        }
        None => out.push_str(" · shared"),
    }
    let _ = write!(
        out,
        " · priority {}",
        account["sortOrder"].as_i64().unwrap_or_default()
    );
    if let Some(used) = account["lastUsedAt"].as_i64() {
        let _ = write!(out, " · last used {}", when(used));
    }
    out.push('\n');
    if let Some(line) = sign_in_line(account, now) {
        let _ = writeln!(out, "  - {line}");
    }
    if let Some(advice) = account["reconnectAdvice"].as_str() {
        let _ = writeln!(out, "  - {advice}");
    }
    let health = &account["health"];
    if health.is_object() {
        let captured = health["capturedAt"].as_i64();
        if let Some(captured) = captured {
            let _ = writeln!(out, "  - measured {}", when(captured));
        }
        if let Ok(hold) =
            serde_json::from_value::<cairn_core::credentials::AccountHold>(health["held"].clone())
        {
            let _ = writeln!(
                out,
                "  - blocked: {}",
                hold.describe(&when(hold.since), name)
            );
        }
        match health["blockedUntil"].as_i64() {
            Some(until) if until > now => {
                let _ = writeln!(out, "  - blocked until {}", when(until));
            }
            Some(until) => {
                let _ = writeln!(out, "  - an earlier block ended {}", when(until));
            }
            None => {}
        }
        for window in health["windows"].as_array().into_iter().flatten() {
            let _ = writeln!(out, "  - {}", window_line(window, captured, now));
        }
    }
    if let Some(held) = resets.get(id) {
        let _ = writeln!(out, "  - {}", resets_text(held));
    }
    let id = account["id"].as_str();
    if let Some(sign_in) = pending
        .iter()
        .find(|sign_in| sign_in.account_id.as_deref() == id)
    {
        let _ = writeln!(
            out,
            "  - sign-in in progress since {}",
            when(sign_in.started_at)
        );
    }
}

fn sign_in_expiry(account: &Value) -> Option<cairn_core::credentials::SignInExpiry> {
    serde_json::from_value(account["signInExpiry"].clone()).ok()
}

fn sign_in_line(account: &Value, now: i64) -> Option<String> {
    use cairn_core::credentials::{SignInExpirySource, SignInStage};
    let expiry = sign_in_expiry(account)?;
    let deadline = cairn_core::credentials::sign_in::utc(expiry.expires_at);
    let source = match expiry.source {
        SignInExpirySource::Provider => "declared by the provider",
        SignInExpirySource::SignIn => "recorded at sign-in",
        SignInExpirySource::Inferred => "inferred: none was declared, so 30 days is assumed",
    };
    let left = cairn_core::internal::orchestrator::sign_in_time_left(now, expiry.expires_at);
    Some(match expiry.stage(now) {
        SignInStage::Current => format!("sign-in renewable until {deadline} ({left}; {source})"),
        SignInStage::Expiring | SignInStage::ExpiringSoon => format!(
            "reconnect by {deadline}: its sign-in expires {left} ({source}). Reconnect from Settings → Providers to keep it in rotation"
        ),
        SignInStage::Lapsed => format!(
            "sign-in expired at {deadline} ({source}): nothing is routed to it. Reconnect from Settings → Providers"
        ),
    })
}

fn reconnect_headline(accounts: &[Value], now: i64) -> Option<String> {
    let name = |account: &Value| {
        agent_account_name(
            account["id"].as_str().unwrap_or("(unnamed)"),
            account["label"].as_str().unwrap_or_default(),
        )
        .to_string()
    };
    let refused: Vec<String> = accounts
        .iter()
        .filter(|account| {
            account["health"]["held"]["kind"].as_str() == Some("sign_in_expired")
                || sign_in_expiry(account).is_some_and(|expiry| expiry.is_lapsed(now))
        })
        .map(name)
        .collect();
    let elsewhere: Vec<String> = accounts
        .iter()
        .filter(|account| account["health"]["held"]["kind"].as_str() == Some("signed_in_elsewhere"))
        .map(name)
        .collect();
    if refused.is_empty() && !elsewhere.is_empty() {
        return Some(format!(
            "**Sign in here:** {}. Signed in on another machine, so nothing is routed to them from this one.",
            elsewhere.join(", ")
        ));
    }
    if !refused.is_empty() {
        return Some(format!(
            "**Reconnect now:** {}. Their sign-ins can no longer be renewed, so nothing is routed to them.",
            refused.join(", ")
        ));
    }
    let (account, expiry) = accounts
        .iter()
        .filter_map(|account| sign_in_expiry(account).map(|expiry| (account, expiry)))
        .min_by_key(|(_, expiry)| expiry.expires_at)?;
    Some(format!(
        "**Next reconnect:** {} by {} ({}).",
        name(account),
        cairn_core::credentials::sign_in::utc(expiry.expires_at),
        cairn_core::internal::orchestrator::sign_in_time_left(now, expiry.expires_at)
    ))
}

pub(crate) fn render_accounts(
    facet: &dyn Models,
    params: &[QueryParam],
    pending: &[PendingSignIn],
    failed: &Result<Vec<FailedSignIn>, String>,
) -> Result<String, String> {
    const URI: &str = "cairn://models/accounts";
    if let Some(error) = unsupported(URI, params, &["provider"]) {
        return Err(error);
    }
    let scope = ModelScope::workspace();
    let (catalog, accounts) = match (facet.catalog(&scope), sorted_accounts(facet, &scope)) {
        (Ok(catalog), Ok(accounts)) => (catalog, accounts),
        (Err(error), _) | (_, Err(error)) => {
            return Err(format!("Could not read accounts: {error}"))
        }
    };
    let only = find_query_value(params, "provider");
    let now = chrono::Utc::now().timestamp();
    let resets = account_resets(facet, &scope);
    let mut out = String::from("# Model accounts\n\n");
    if let Some(headline) = reconnect_headline(&accounts, now) {
        let _ = writeln!(out, "{headline}\n");
    }
    let _ = writeln!(
        out,
        "Grouped by installed provider, in priority order. A credential is described, never shown. Append {{provider: {SIGN_IN_PROVIDERS}}} here to start a subscription sign-in, or use Settings → Providers, or `cairn auth login claude` for a managed Claude account."
    );
    if let Err(error) = failed {
        let _ = writeln!(out, "\nRecent failed sign-ins are unavailable: {error}");
    }
    let mut placed = vec![false; accounts.len()];
    let mut shown = 0;
    for provider in catalog.installed() {
        let mine: Vec<usize> = (0..accounts.len())
            .filter(|index| account_serves(&accounts[*index], &provider.descriptor))
            .collect();
        for index in &mine {
            placed[*index] = true;
        }
        if only.is_some_and(|key| provider.descriptor.key != key) {
            continue;
        }
        shown += 1;
        let _ = writeln!(out, "\n## {}", heading(&provider.descriptor));
        if let Some(credential) = accountless(&provider.descriptor) {
            let _ = writeln!(out, "No account of its own: it runs on {credential}.");
        } else if mine.is_empty() {
            let _ = writeln!(out, "No account. {}", provider.descriptor.setup_requirement);
        }
        for index in mine {
            account_block(&accounts[index], now, pending, &resets, &mut out);
        }
        out.push_str(&open_sign_ins(
            &provider.descriptor.key,
            &accounts,
            pending,
            failed,
        ));
    }
    for key in SIGN_IN_PROVIDERS.split(" | ").filter(|key| {
        only.is_none_or(|only| only == *key)
            && !catalog
                .installed()
                .any(|provider| provider.descriptor.key == *key)
    }) {
        let sign_ins = open_sign_ins(key, &accounts, pending, failed);
        if !sign_ins.is_empty() {
            shown += 1;
            let _ = write!(
                out,
                "\n## {key}\nNot an installed provider. Add it in Settings → Providers.\n{sign_ins}"
            );
        }
    }
    if let Some(key) = only {
        if shown == 0 {
            return Err(format!("No installed provider '{key}'. Installed providers are listed at cairn://models/catalog."));
        }
        return Ok(out);
    }
    let others: Vec<&Value> = accounts
        .iter()
        .zip(placed)
        .filter(|(_, placed)| !placed)
        .map(|(account, _)| account)
        .collect();
    if !others.is_empty() {
        out.push_str("\n## Serving no installed provider\n");
        for account in others {
            account_block(account, now, pending, &resets, &mut out);
        }
    }
    Ok(out)
}

fn open_sign_ins(
    provider: &str,
    accounts: &[Value],
    pending: &[PendingSignIn],
    failed: &Result<Vec<FailedSignIn>, String>,
) -> String {
    let mut out = String::new();
    for sign_in in pending.iter().filter(|sign_in| {
        sign_in.provider.backend() == provider
            && sign_in.account_id.as_ref().is_none_or(|id| {
                !accounts
                    .iter()
                    .any(|account| account["id"].as_str() == Some(id.as_str()))
            })
    }) {
        let _ = writeln!(
            out,
            "- Sign-in in progress since {}; the account appears here when it completes.",
            when(sign_in.started_at)
        );
        if let (cairn_models::accounts::RoutedProvider::Agy, Some(url), Some(id)) =
            (sign_in.provider, &sign_in.open_url, &sign_in.account_id)
        {
            let _ = writeln!(
                out,
                "  - Waiting for a code. Open {url} on any device, sign in, then patch cairn://models/accounts/{id} with {{action:\"submit_code\", code}} and the code the page shows."
            );
        }
    }
    for sign_in in failed
        .iter()
        .flatten()
        .filter(|sign_in| sign_in.provider.backend() == provider)
    {
        let _ = writeln!(out, "- {}", failed_sign_in_line(sign_in));
    }
    out
}

fn initiator_line(initiator: Option<&PrincipalRef>) -> String {
    match initiator {
        Some(PrincipalRef::Agent { node, .. }) => node.clone(),
        Some(PrincipalRef::Machine { .. }) => "operator via desktop".to_string(),
        Some(PrincipalRef::Human { .. }) => "signed-in operator".to_string(),
        Some(PrincipalRef::External { .. }) => "external principal".to_string(),
        None => "unattributed".to_string(),
    }
}

fn failure_text(kind: Option<SignInFailureKind>, reason: Option<&str>) -> String {
    let kind = kind
        .unwrap_or(SignInFailureKind::Other)
        .as_str()
        .replace('_', " ");
    match reason {
        Some(reason) => format!("failed ({kind}): \"{}\"", reason.replace('"', "'")),
        None => format!("failed: {kind}"),
    }
}

fn failed_sign_in_line(sign_in: &FailedSignIn) -> String {
    let account = sign_in
        .account_id
        .as_ref()
        .map_or_else(String::new, |id| format!(" for account `{id}`"));
    format!(
        "{} — sign-in{account}, started {} by {}, {}",
        when(sign_in.failed_at),
        when(sign_in.started_at),
        initiator_line(sign_in.initiator.as_ref()),
        failure_text(sign_in.kind, sign_in.reason.as_deref())
    )
}

fn history_line(event: &CredentialEvent) -> String {
    let at = when(event.occurred_at);
    match event.kind {
        CredentialEventKind::Started => format!(
            "{at} — {} sign-in started by {}",
            event.provider,
            initiator_line(event.initiator.as_ref())
        ),
        CredentialEventKind::Completed => {
            // WHY: Never the login's email: agents read this.
            let mut line = format!("{at} — completed");
            if let Some(plan) = &event.plan {
                let _ = write!(line, " ({plan})");
            }
            line
        }
        CredentialEventKind::Failed => format!(
            "{at} — {}",
            failure_text(event.failure_kind, event.failure_reason.as_deref())
        ),
        CredentialEventKind::Cancelled => format!("{at} — cancelled"),
    }
}

#[derive(Debug)]
pub(crate) struct AccountSignIns {
    pub pending: Vec<PendingSignIn>,
    pub history: Result<Vec<CredentialEvent>, String>,
    pub agy_login_warning: Option<&'static str>,
}

pub(crate) fn render_account(
    facet: &dyn Models,
    id: &str,
    sign_ins: &AccountSignIns,
) -> Result<String, String> {
    let accounts = match sorted_accounts(facet, &ModelScope::workspace()) {
        Ok(accounts) => accounts,
        Err(error) => return Err(format!("Could not read accounts: {error}")),
    };
    let Some(account) = accounts
        .iter()
        .find(|account| account["id"].as_str() == Some(id))
    else {
        return render_absent_account(id, sign_ins);
    };
    let now = chrono::Utc::now().timestamp();
    let mut out = format!(
        "# Model account {}\n\n",
        agent_account_name(id, account["label"].as_str().unwrap_or_default())
    );
    let resets = account_resets(facet, &ModelScope::workspace());
    account_block(account, now, &sign_ins.pending, &resets, &mut out);
    let serves: Vec<&str> = account["compatibleBackends"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    if !serves.is_empty() {
        let _ = writeln!(out, "\nServes: {}", serves.join(", "));
    }

    sign_in_section(id, sign_ins, &mut out);
    if account["authType"].as_str() == Some("agy_profile") {
        if let Some(warning) = sign_ins.agy_login_warning {
            let _ = writeln!(out, "\n{warning}");
        }
        out.push_str("\nReconnect in Settings → Providers or patch {action:\"sign_in\"} with the `workspace/default/settings/accounts:write` grant.\n");
    } else if matches!(
        account["authType"].as_str(),
        Some("claude_profile" | "oauth_token")
    ) {
        out.push_str("\nRe-authenticate with patch {action:\"sign_in\"} (needs the `workspace/default/settings/accounts:write` grant), in Settings → Providers, or with `cairn auth login claude --account <id>` for a managed Claude account.\n");
    } else {
        out.push_str("\nThis credential is not a subscription sign-in; change it through `cairn://settings` `accounts` or Settings → Providers.\n");
    }
    Ok(out)
}

fn render_absent_account(id: &str, sign_ins: &AccountSignIns) -> Result<String, String> {
    let pending = sign_ins
        .pending
        .iter()
        .any(|sign_in| sign_in.account_id.as_deref() == Some(id));
    let standing = match &sign_ins.history {
        _ if pending => "This account is not in the workspace until its sign-in completes.",
        Ok(history) if !history.is_empty() => {
            "This account is not in the workspace: its sign-in never completed, or it was removed."
        }
        _ => {
            return Err(format!(
                "No account `{id}` in this workspace. Accounts and recent failed sign-ins are listed at cairn://models/accounts."
            ))
        }
    };
    let mut out = format!("# Model account {id}\n\n{standing}\n");
    sign_in_section(id, sign_ins, &mut out);
    Ok(out)
}

fn sign_in_section(id: &str, sign_ins: &AccountSignIns, out: &mut String) {
    out.push_str("\n## Sign-in\n");
    if let Some(sign_in) = sign_ins
        .pending
        .iter()
        .find(|sign_in| sign_in.account_id.as_deref() == Some(id))
    {
        if sign_in.provider == cairn_models::accounts::RoutedProvider::Agy {
            match &sign_in.open_url {
                Some(url) => {
                    let _ = writeln!(out, "An Antigravity sign-in is waiting for a code. Open {url} on any device, sign in with this account's email, then patch {{action:\"submit_code\", code}} with the code the page shows, or patch {{action:\"cancel_sign_in\"}} to end it.");
                }
                None => out.push_str("An Antigravity sign-in is in progress. If it opened a browser on this machine, use this account's email there; otherwise read this page again for its link. Patch {action:\"cancel_sign_in\"} to end it.\n"),
            }
        } else {
            out.push_str("A sign-in is in progress: finish it in the browser, patch {action:\"submit_code\", code} with the code#state Claude's manual path shows, or patch {action:\"cancel_sign_in\"} to end it.\n");
        }
    }
    match &sign_ins.history {
        Ok(history) if history.is_empty() => {
            out.push_str("No sign-in recorded for this account.\n");
        }
        Ok(history) => {
            for event in history {
                let _ = writeln!(out, "- {}", history_line(event));
            }
        }
        Err(error) => {
            let _ = writeln!(out, "Sign-in history unavailable: {error}");
        }
    }
}

fn pool_block(pool: &ProviderPoolSnapshot, label: &str, out: &mut String) {
    let _ = write!(out, "\n## {label}");
    if let Some(captured) = pool.captured_at {
        let _ = write!(out, " — measured {}", when(captured));
    }
    out.push('\n');
    if let Some(reason) = &pool.unsupported_reason {
        let _ = writeln!(out, "No provider-side allowance: {reason}");
    }
    let name = |account_id: &str| {
        pool.accounts
            .iter()
            .find(|account| account.account_id == account_id)
            .map_or(account_id, |account| {
                agent_account_name(&account.account_id, &account.label)
            })
            .to_string()
    };
    for family in &pool.families {
        let _ = write!(
            out,
            "- {}: {} of {} left",
            family.label,
            percent(family.remaining_percent),
            percent(family.capacity_percent)
        );
        if family.unknown_count > 0 {
            let _ = write!(out, " ({} account(s) unmeasured)", family.unknown_count);
        }
        if let Some(reset) = family.next_reset_at {
            let _ = write!(out, ", next reset {}", when(reset));
            if family.resets_differ {
                out.push_str(" (accounts reset at different times)");
            }
        }
        out.push('\n');
        for segment in &family.segments {
            let share = match segment.state {
                ProviderPoolSegmentState::Measured => segment
                    .remaining_percent
                    .map(percent)
                    .unwrap_or_else(|| "unknown".to_string()),
                ProviderPoolSegmentState::Blocked => "blocked".to_string(),
                ProviderPoolSegmentState::Unknown => "unknown".to_string(),
                ProviderPoolSegmentState::Error => "error".to_string(),
            };
            let _ = writeln!(out, "  - {}: {share}", name(&segment.account_id));
        }
    }
    for constraint in &pool.constraints {
        let what = constraint
            .family_label
            .as_deref()
            .unwrap_or("every account is blocked");
        let reach = match (constraint.reach, &constraint.scope_target) {
            (ProviderPoolConstraintReach::Model, Some(target)) => format!("{target} models only"),
            _ => "every model".to_string(),
        };
        let _ = write!(out, "- Exhausted: {what} ({reach})");
        if let Some(reset) = constraint.next_reset_at {
            let _ = write!(out, " until {}", when(reset));
        }
        out.push('\n');
    }
    for account in &pool.accounts {
        let name = agent_account_name(&account.account_id, &account.label);
        let state = match account.state {
            ProviderPoolAccountState::Measured => "measured".to_string(),
            ProviderPoolAccountState::Unknown => "not measured yet".to_string(),
            ProviderPoolAccountState::Blocked => match (&account.held, account.blocked_until) {
                (Some(hold), _) => format!("blocked: {}", hold.describe(&when(hold.since), name)),
                (None, Some(until)) => format!("blocked until {}", when(until)),
                (None, None) => "blocked".to_string(),
            },
            ProviderPoolAccountState::Error => format!(
                "last probe failed: {}",
                account.error.as_deref().unwrap_or("unknown error")
            ),
        };
        let _ = write!(out, "- Account {name}: {state}");
        if let Some(captured) = account.captured_at {
            let _ = write!(out, ", measured {}", when(captured));
        }
        if let Some(resets) = &account.reset_credits {
            let _ = write!(out, ", {}", resets_text(resets));
        }
        out.push('\n');
    }
    if let Some(credits) = &pool.credits {
        let currency = credits.currency.as_deref().unwrap_or("USD");
        let mut parts = Vec::new();
        if let Some(balance) = credits.balance {
            parts.push(format!("balance {balance:.2} {currency}"));
        }
        if let Some(used) = credits.total_used {
            parts.push(format!("used {used:.2} {currency}"));
        }
        if let Some(granted) = credits.total_granted {
            parts.push(format!("granted {granted:.2} {currency}"));
        }
        if !parts.is_empty() {
            let _ = writeln!(out, "- Credits: {}", parts.join(", "));
        }
    }
    if let Some(rows) = &pool.model_breakdown {
        if rows.is_empty() {
            out.push_str("- Recorded cost: none yet\n");
        }
        for row in rows {
            let _ = write!(out, "- Recorded cost {}: ${:.4}", row.model, row.cost_usd);
            if let Some(runs) = row.runs {
                let _ = write!(out, " over {runs} run(s)");
            }
            out.push('\n');
        }
    }
}

fn grouped(value: u64) -> String {
    let digits = value.to_string();
    let mut out = String::new();
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            out.push(',');
        }
        out.push(digit);
    }
    out
}

fn instant(millis: i64) -> String {
    chrono::DateTime::<chrono::Utc>::from_timestamp_millis(millis)
        .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_else(|| millis.to_string())
}

pub(crate) fn render_embeddings(
    status: &cairn_embeddings::status::EmbeddingStatus,
    params: &[QueryParam],
) -> Result<String, String> {
    use cairn_embeddings::status::EmbeddingState;
    const URI: &str = "cairn://models/embeddings";
    if let Some(error) = unsupported(URI, params, &[]) {
        return Err(error);
    }
    let mut out = String::from("# Embeddings\n\n");
    match &status.selection {
        Some(selection) => {
            let _ = writeln!(out, "- Model: `{selection}`");
        }
        None => {
            let _ = writeln!(out, "- Model: not set");
        }
    }
    if let Some(space) = &status.space {
        let width = |dims: Option<u32>| dims.map_or("native".to_string(), |dims| dims.to_string());
        let _ = writeln!(
            out,
            "- Widths: turns {}, resources {}",
            width(space.turn_dims),
            width(space.resource_dims)
        );
    }
    let state = match &status.state {
        EmbeddingState::Verifying => "verifying the selected model".to_string(),
        EmbeddingState::NotSet => "paused until a model is selected".to_string(),
        EmbeddingState::Running => "running".to_string(),
        EmbeddingState::Complete => "complete".to_string(),
        EmbeddingState::Paused {
            since,
            last_error,
            retry_at,
        } => {
            let mut paused = String::from("paused");
            if let Some(since) = since {
                let _ = write!(paused, " since {}", instant(*since));
            }
            if let Some(error) = last_error {
                let _ = write!(paused, "; last error: {error}");
            }
            let _ = write!(paused, "; next attempt {}", instant(*retry_at));
            paused
        }
        EmbeddingState::BackfillPaused => {
            "backfill paused (new turns, writes, filings and queries still embed)".to_string()
        }
        EmbeddingState::Unavailable { reason } => format!("unavailable: {reason}"),
    };
    let _ = writeln!(out, "- State: {state}");
    let _ = writeln!(
        out,
        "- Backfill: {}",
        if status.backfill_paused {
            "paused by the operator; resume with action:\"resume\""
        } else {
            "running when there is history to embed; pause with action:\"pause\""
        }
    );
    if let Some(turns) = &status.turns {
        let _ = write!(
            out,
            "- Turns: {} / {}",
            grouped(turns.embedded),
            grouped(turns.eligible)
        );
        if turns.deferred > 0 {
            let _ = write!(out, " ({} deferred)", grouped(turns.deferred));
        }
        out.push('\n');
    }
    if status.space.is_some() {
        match &status.resources {
            Some(resources) => {
                let _ = writeln!(
                    out,
                    "- Resources: {} / {}",
                    grouped(resources.embedded),
                    grouped(resources.eligible)
                );
            }
            None => out.push_str(
                "- Resources: counting (the first walk in this model has not finished)\n",
            ),
        }
    }
    if let Some(vibes) = &status.vibes {
        let _ = writeln!(out, "- Vibe colours: {}", vibe_progress(vibes));
    }
    let history = if status.consented {
        "all of it"
    } else {
        "paused until a model is selected"
    };
    let _ = writeln!(out, "- History: {history}");
    out.push_str(
        "\nChange the model with write cairn://settings {embeddingModel: \"provider/model\"}; null pauses all workspace embeddings without deleting the index. A verified switch discards incompatible vectors and re-embeds history. Pause or resume the history backfill with write cairn://models/embeddings {action: \"pause\" | \"resume\"}; with an active model, search queries, new turns and filings continue.\n",
    );
    Ok(out)
}

fn vibe_progress(progress: &cairn_embeddings::VibeAxesProgress) -> String {
    use cairn_embeddings::VibeAxesProgress;
    match progress {
        VibeAxesProgress::Ready => "ready (this model has axes)".to_string(),
        VibeAxesProgress::Sampling => "learning axes: sampling history".to_string(),
        VibeAxesProgress::Embedding { embedded, total } => format!(
            "learning axes: {} / {} sampled events embedded",
            grouped(*embedded),
            grouped(*total)
        ),
        VibeAxesProgress::NotEnoughHistory {
            counts,
            needed,
            retry_at,
        } => format!(
            "neutral, not enough labelled history: phase {}/{}, friction {}/{}, distribution {} (each needs {needed}); sampled again {}",
            counts.phase_positive,
            counts.phase_negative,
            counts.friction_positive,
            counts.friction_negative,
            counts.distribution,
            instant(*retry_at)
        ),
    }
}

pub(crate) async fn render_clients(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    one: Option<&str>,
) -> Result<String, String> {
    use cairn_core::authorization::revoke::describe_principal;
    use cairn_core::internal::orchestrator::served_api::{clients, listener_status};
    let db = &orch.db.local;
    let all = match clients::list(db).await {
        Ok(all) => all,
        Err(error) => return Err(format!("Served-API clients are unavailable: {error}")),
    };
    let last_used: HashMap<String, i64> =
        cairn_db::storage::served_api::last_model_request_by_client(db)
            .await
            .unwrap_or_default()
            .into_iter()
            .collect();
    let shown: Vec<_> = match one {
        None => all.iter().collect(),
        Some(id) => all.iter().filter(|client| client.id == id).collect(),
    };
    if let (Some(id), true) = (one, shown.is_empty()) {
        return Err(format!(
            "No served-API client `{id}`. Clients are listed at cairn://models/clients."
        ));
    }
    let mut out = match one {
        None => format!(
            "# Served API clients\n\nListener: {}. Clients call it with `Authorization: Bearer <key>`; requests are at cairn://models/usage?view=requests.\n\n",
            listener_status()
        ),
        Some(_) => String::new(),
    };
    if shown.is_empty() {
        out.push_str("No clients. Append {name} to mint a key, or {import:[{name, keyHash}]} to keep existing keys.\n");
        return Ok(out);
    }
    for client in shown {
        let grants = clients::remote_grants(db, client).await.unwrap_or_default();
        let remote = if grants.is_empty() {
            "local-only".to_string()
        } else {
            grants
                .iter()
                .map(|grant| format!("{} (grant {})", grant.scope.shorthand(), grant.id))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let requested = cairn_db::storage::served_api::client_revoke_requester(db, &client.id)
            .await
            .map_err(|error| format!("Served-API clients are unavailable: {error}"))?
            .map(|agent| format!(", requested by {}", describe_principal(&agent)))
            .unwrap_or_default();
        let minted_by = cairn_db::storage::served_api::client_minter(db, &client.id)
            .await
            .map_err(|error| format!("Served-API clients are unavailable: {error}"))?
            .map(|minter| format!(" by {}", describe_principal(&minter.principal)))
            .unwrap_or_default();
        let _ = writeln!(
            out,
            "{}## {} — `{}`\n\n- state: {}{}\n- key: {}{}\n- remote: {}\n- last request: {}\n- created: {}{}\n",
            if one.is_some() { "#" } else { "" },
            client.name,
            client.id,
            match client.revoked_at {
                Some(at) => format!("revoked {} by {}", when(at), client.revoked_by.as_deref().unwrap_or("?")),
                None => "live".to_string(),
            },
            requested,
            client.source,
            client
                .key_hint
                .as_deref()
                .map(|hint| format!(", ends …{hint}"))
                .unwrap_or_default(),
            remote,
            last_used
                .get(&client.id)
                .map(|ms| when(ms / 1000))
                .unwrap_or_else(|| "never".to_string()),
            when(client.created_at),
            minted_by,
        );
    }
    Ok(out)
}

fn render_requests(
    query: &cairn_models::interface::RequestsQuery,
    rows: &[cairn_models::interface::RequestRecord],
) -> String {
    let mut out = format!(
        "# Model requests\n\nRequests outside clients made through Cairn's served API in the last {}h{}: {} row(s), newest first{}. Prompts and replies are never recorded. Clients: cairn://models/clients.\n\n",
        query.hours,
        query
            .client
            .as_deref()
            .map(|client| format!(" by {client}"))
            .unwrap_or_default(),
        rows.len(),
        query
            .limit
            .map(|limit| format!(", capped at {limit}"))
            .unwrap_or_default()
    );
    if rows.is_empty() {
        return out;
    }
    let mut totals: std::collections::BTreeMap<String, (usize, i64, i64, f64)> =
        std::collections::BTreeMap::new();
    for row in rows {
        let name = row
            .client
            .clone()
            .or_else(|| row.client_id.clone())
            .unwrap_or_else(|| "(unauthenticated)".into());
        let total = totals.entry(name).or_default();
        total.0 += 1;
        total.1 += row.input_tokens.unwrap_or(0);
        total.2 += row.output_tokens.unwrap_or(0);
        total.3 += row.cost.unwrap_or(0.0);
    }
    out.push_str(
        "## Per client\n\n| client | requests | in | out | cost |\n|---|---|---|---|---|\n",
    );
    for (client, (count, input, output, cost)) in &totals {
        let _ = writeln!(
            out,
            "| {client} | {count} | {input} | {output} | ${cost:.4} |"
        );
    }
    out.push_str("\n## Requests\n\n| at | client | door | asked | model | provider | status | outcome | in | out | cost | latency | wait |\n|---|---|---|---|---|---|---|---|---|---|---|---|---|\n");
    let dash = || "—".to_string();
    for row in rows {
        let _ = writeln!(
            out,
            "| {} | {} | {}{} | {} | {} | {} | {} | {} | {} | {} | {} | {}ms | {} |",
            chrono::DateTime::from_timestamp_millis(row.at)
                .map(|at| at.format("%m-%d %H:%M:%S").to_string())
                .unwrap_or_else(|| row.at.to_string()),
            row.client
                .as_deref()
                .or(row.client_id.as_deref())
                .unwrap_or("—"),
            row.door,
            if row.stream { " (stream)" } else { "" },
            row.model_asked.as_deref().unwrap_or("—"),
            row.model.as_deref().unwrap_or("—"),
            row.provider.as_deref().unwrap_or("—"),
            row.status,
            row.outcome,
            row.input_tokens.map_or_else(dash, |n| n.to_string()),
            row.output_tokens.map_or_else(dash, |n| n.to_string()),
            row.cost.map_or_else(dash, |cost| format!("${cost:.4}")),
            row.latency_ms,
            row.wait_ms.map_or_else(dash, |ms| format!("{ms}ms")),
        );
    }
    out
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UsageHistoryQuery {
    pub account: String,
    pub window: Option<String>,
    pub json: bool,
    pub hours: Option<u32>,
}

impl UsageHistoryQuery {
    pub fn since(&self, now: i64) -> Option<i64> {
        self.hours.map(|hours| now - i64::from(hours) * 3600)
    }
}

const USAGE_HISTORY_ROWS_SHOWN: usize = 500;

pub(crate) fn usage_history_query(
    params: &[QueryParam],
) -> Option<Result<UsageHistoryQuery, String>> {
    const URI: &str = "cairn://models/usage?history=ACCOUNT";
    let account = find_query_value(params, "history")?;
    if let Some(error) = unsupported(URI, params, &["history", "window", "format", "hours"]) {
        return Some(Err(error));
    }
    if account.is_empty() {
        return Some(Err(
            "history names an account id (see cairn://models/accounts).".to_string(),
        ));
    }
    let json = match find_query_value(params, "format") {
        None | Some("markdown") => false,
        Some("json") => true,
        Some(other) => {
            return Some(Err(format!(
                "Unknown format '{other}' for usage history; expected markdown or json."
            )))
        }
    };
    let hours = match find_query_value(params, "hours") {
        None => None,
        Some(hours) => match hours.parse::<u32>() {
            Ok(hours) if hours > 0 => Some(hours),
            _ => {
                return Some(Err(format!(
                    "hours must be a positive whole number (got '{hours}')."
                )))
            }
        },
    };
    Some(Ok(UsageHistoryQuery {
        account: account.to_string(),
        window: find_query_value(params, "window").map(str::to_string),
        json,
        hours,
    }))
}

pub(crate) fn render_usage_history(
    query: &UsageHistoryQuery,
    rows: &[cairn_db::storage::usage_readings::UsageWindowReadingRow],
    limits: cairn_core::internal::resource_support::paging::ReadLimits,
) -> String {
    let shown_per_window = limits.limit(None, USAGE_HISTORY_ROWS_SHOWN, None);
    if query.json {
        let readings: Vec<Value> = rows
            .iter()
            .map(|row| {
                serde_json::json!({
                    "provider": row.provider,
                    "windowId": row.window_id,
                    "windowName": row.window_name,
                    "scope": row.scope,
                    "scopeTarget": row.scope_target,
                    "remainingPercent": row.remaining_percent,
                    "windowDurationMins": row.window_duration_mins,
                    "resetsAt": row.resets_at,
                    "capturedAt": row.captured_at,
                    "source": row.source,
                })
            })
            .collect();
        return serde_json::to_string_pretty(&serde_json::json!({
            "account": query.account,
            "window": query.window,
            "readings": readings,
        }))
        .unwrap_or_default();
    }
    let mut out = format!("# Usage history: {}\n\n", query.account);
    let span = query.hours.map_or_else(
        || "all retained readings".to_string(),
        |hours| format!("the last {hours}h"),
    );
    let _ = writeln!(
        out,
        "Each usage refresh that changed a window, {span}{}. Readings are kept for the last 8 resets or 60 days, whichever is longer.\n",
        query
            .window
            .as_deref()
            .map(|window| format!(", window `{window}`"))
            .unwrap_or_default()
    );
    if rows.is_empty() {
        out.push_str("No usage readings recorded for this account yet. A reading is written each time a usage refresh measures it; see cairn://models/accounts.\n");
        return out;
    }
    let mut windows: std::collections::BTreeMap<_, Vec<_>> = std::collections::BTreeMap::new();
    for row in rows {
        let key = (
            row.window_name.as_str(),
            row.window_id.as_str(),
            row.provider.as_str(),
        );
        windows.entry(key).or_default().push(row);
    }
    for ((name, id, provider), group) in windows {
        let _ = writeln!(out, "## {name} (`{id}`, {provider})\n");
        let shown = match shown_per_window {
            Some(shown) => &group[group.len().saturating_sub(shown)..],
            None => &group[..],
        };
        if shown.len() < group.len() {
            let _ = writeln!(
                out,
                "Showing the newest {} of {} readings; format=json returns all of them.\n",
                shown.len(),
                group.len()
            );
        }
        out.push_str(
            "| Captured | Remaining | Resets at | Duration | Source |\n|---|---|---|---|---|\n",
        );
        for row in shown {
            let _ = writeln!(
                out,
                "| {} | {}% | {} | {} | {} |",
                when(row.captured_at),
                row.remaining_percent,
                row.resets_at.map_or_else(|| "—".to_string(), when),
                row.window_duration_mins
                    .map_or_else(|| "—".to_string(), |mins| format!("{mins} min")),
                row.source
            );
        }
        out.push('\n');
    }
    out
}

pub(crate) fn render_usage(
    facet: &dyn Models,
    params: &[QueryParam],
    limits: cairn_core::internal::resource_support::paging::ReadLimits,
) -> Result<String, String> {
    const URI: &str = "cairn://models/usage";
    if let Some(key) = ["window", "format"]
        .into_iter()
        .find(|key| find_query_value(params, key).is_some())
    {
        return Err(format!(
            "{key} reads only with history=<account>, e.g. cairn://models/usage?history=ACCOUNT_ID&window=Opus&format=json (account ids are at cairn://models/accounts)."
        ));
    }
    if let Some(error) = unsupported(
        URI,
        params,
        &["provider", "view", "client", "hours", "history"],
    ) {
        return Err(error);
    }
    let scope = ModelScope::workspace();
    match find_query_value(params, "view") {
        None | Some("card") => {}
        Some("requests") => {
            let mut query = cairn_models::interface::RequestsQuery {
                client: find_query_value(params, "client").map(str::to_string),
                ..Default::default()
            };
            query.limit = query
                .limit
                .and_then(|default| limits.limit(None, default, None));
            if let Some(hours) = find_query_value(params, "hours") {
                match hours.parse::<u32>() {
                    Ok(hours) if hours > 0 => query.hours = hours,
                    _ => {
                        return Err(format!(
                            "hours must be a positive whole number (got '{hours}')."
                        ))
                    }
                }
            }
            return match facet.requests(&query) {
                Ok(rows) => Ok(render_requests(&query, &rows)),
                Err(error) => Err(format!("Per-request rows are unavailable: {error}")),
            };
        }
        Some(other) => {
            return Err(format!(
                "Unknown view '{other}' for {URI}; expected card or requests."
            ))
        }
    }
    let pools = facet.usage(&scope, find_query_value(params, "provider"))?;
    let names = facet.catalog(&scope).ok();
    let label = |key: &str| {
        names
            .as_ref()
            .and_then(|catalog| {
                catalog
                    .providers
                    .iter()
                    .find(|provider| provider.descriptor.key == key)
            })
            .map(|provider| heading(&provider.descriptor))
            .unwrap_or_else(|| format!("`{key}`"))
    };
    let mut out = String::from(
        "# Model usage\n\nEach installed provider's capacity as already measured, pooled across its accounts. Reading never probes a provider.\n",
    );
    for pool in &pools {
        pool_block(pool, &label(&pool.backend), &mut out);
    }
    Ok(out)
}

fn session_line(session: &SessionView) -> String {
    let state = match session.state {
        SessionState::Busy => "busy",
        SessionState::Warm => "warm",
    };
    let mut line = format!(
        "- `{}` — {state} · {} · on {}",
        session.key(),
        session.provider,
        session.host
    );
    if let Some(model) = &session.model {
        let _ = write!(line, " `{model}`");
    }
    if let Some(account) = &session.account_id {
        let _ = write!(line, " · account `{account}`");
    }
    if let Some(node) = &session.node_uri {
        let _ = write!(line, " · {node}");
    }
    if let Some(started) = session.started_at {
        let _ = write!(line, " · started {}", when(started));
    }
    line
}

pub(crate) fn render_sessions(facet: &dyn Models) -> String {
    let sessions = facet.sessions();
    let mut out = String::from("# Model sessions\n\n");
    if sessions.is_empty() {
        out.push_str("No live model sessions on this host.\n");
        return out;
    }
    let _ = writeln!(
        out,
        "{} live session{}. Busy is starting, serving a turn, or holding one open; warm is parked between turns and resumable without a new process.\n",
        sessions.len(),
        if sessions.len() == 1 { "" } else { "s" }
    );
    for session in &sessions {
        out.push_str(&session_line(session));
        out.push('\n');
    }
    out
}

fn process_facts(
    session: &SessionView,
    runner: Option<cairn_platform::priority::CpuPriority>,
) -> String {
    let mut out = String::new();
    if let Some(pid) = session.pid {
        let _ = write!(out, " · pid {pid}");
    }
    if let Some(priority) = session.cpu_priority {
        let _ = write!(out, " · CPU priority {priority}");
        if let Some(runner) = runner {
            let _ = write!(out, " (this runner: {runner})");
        }
    }
    out
}

pub(crate) fn render_session(facet: &dyn Models, id: &str) -> Result<String, String> {
    let Some(session) = facet
        .sessions()
        .into_iter()
        .find(|session| session.is_addressed_by(id))
    else {
        return Err(format!(
            "No live session `{id}` on this host. Live sessions are listed at cairn://models/sessions."
        ));
    };
    let mut out = format!("# Model session {}\n\n", session.key());
    out.push_str(&session_line(&session));
    let _ = write!(out, "\n\nRun: `{}`", session.run_id);
    out.push_str(&process_facts(
        &session,
        cairn_platform::priority::of_current_process(),
    ));
    if let Some(backend_session) = &session.backend_session_id {
        let _ = write!(
            out,
            "\n\nProvider session: `{backend_session}` (the {}'s own id for this conversation)",
            session.provider
        );
    }
    out.push_str("\n\nStopping it interrupts the active turn and parks the session warm and resumable, exactly as stopping its node does.\n");
    Ok(out)
}

#[cfg(test)]
mod tests {
    use crate::test_support::seeded_orchestrator;
    use cairn_core::internal::callback::types::McpCallbackRequest;
    use cairn_core::internal::orchestrator::Orchestrator;

    #[test]
    fn selection_preview_distinguishes_priced_unpriced_set_aside_and_historical_candidates() {
        use cairn_core::internal::orchestrator::model_selection::{
            PreviewedAllotment, SelectionPreview,
        };

        let record = serde_json::from_value(serde_json::json!({
            "allotment": [],
            "requirement": {"source": {"kind": "allotmentTop"}, "note": "lg"},
            "chosen": {"backend": "claude", "model": "priced"},
            "extras": {},
            "provenance": "Selected a model",
            "task": {"role": null, "families": [
                {"family": "opus", "p50": 0.2, "p90": 1.0, "basis": ["size: pooled"]}
            ]},
            "candidates": [
                {"model": "claude/priced", "note": "Account: -0.25 USD for this task; fitted", "cost": {
                    "dollars": -0.25, "recovered": -0.25, "displaced": 0.0, "overflow": 0.0,
                    "reprime": 0.0, "hold": 0.0, "pFit": 0.98, "basis": ["fitted"],
                    "binding": {
                        "name": "Week", "durationHours": 168.0, "remainingPercent": 42.0,
                        "committedPercent": 0.0, "queuedPercent": 0.0,
                        "capturedAt": 0, "resetsAt": 3600,
                        "slackMean": 30.0, "slackSd": 0.0
                    },
                    "accountId": "acct-a", "otherAccounts": [{"accountId": "acct-b", "dollars": null}]
                }},
                {"model": "claude/unpriced", "note": "unpriced for this task", "cost": {
                    "dollars": null, "recovered": 0.0, "displaced": 0.0, "overflow": 0.0,
                    "reprime": 0.0, "hold": 0.0, "basis": [], "otherAccounts": []
                }},
                {"model": "claude/blocked", "note": "blocked", "cost": null},
                {"model": "claude/old", "note": "historical account", "class": "headroom"}
            ]
        }))
        .unwrap();

        let body = super::render_selection(&[], |_, _| SelectionPreview {
            asked: PreviewedAllotment::WorkspaceDefault,
            record: Ok(record),
        })
        .unwrap();

        assert!(body.contains("Role: pooled across roles"));
        assert!(body.contains("`opus`: p50 $0.200, p90 $1.000 at list price (size: pooled)"));
        assert!(body.contains("recovery -0.250"));
        assert!(body.contains("Week, measured 1970-01-01 00:00 UTC, resets 1970-01-01 01:00 UTC"));
        assert!(body.contains("Other account `acct-b`: unpriced"));
        assert!(body.contains("`claude/unpriced` — unpriced for this task"));
        assert!(body.contains("`claude/blocked` — set aside: blocked"));
        assert!(body.contains("`claude/old` — no cost record: historical account"));
        assert_eq!(body.matches("-0.25 USD for this task").count(), 1);
        assert_eq!(body.matches("; fitted").count(), 1);
    }

    fn request() -> McpCallbackRequest {
        McpCallbackRequest {
            callback_id: None,
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/tmp".to_string(),
            run_id: None,
            tool: "read".to_string(),
            payload: serde_json::json!({}),
            tool_use_id: None,
            origin: None,
        }
    }

    async fn read(orch: &Orchestrator, uri: &str) -> String {
        crate::read::read_cairn_resource(orch, &request(), uri).await
    }

    #[test]
    fn the_gateway_owns_no_account_beside_an_installed_custom_endpoint() {
        use cairn_models::types::catalog::{cairn_gateway_descriptor, unknown_descriptor};
        let custom = serde_json::json!({ "id": "acc_local", "apiProvider": "custom" });
        assert!(!super::account_serves(&custom, &cairn_gateway_descriptor()));
        assert!(super::account_serves(
            &custom,
            &unknown_descriptor("custom:acc_local")
        ));
        assert!(!super::account_serves(
            &custom,
            &unknown_descriptor("custom:acc_other")
        ));
    }

    #[test]
    fn a_decide_offer_line_states_its_declared_measurement_over_its_wire() {
        use cairn_models::interface::SelectedOffer;
        use cairn_models::types::catalog::{ServedVerb, Verb, Wire};
        use cairn_models::types::decision::MeasuredBy;
        let offer = |model: &str, measured_by| SelectedOffer {
            provider: "custom:acc_omlx".into(),
            model: model.into(),
            served: ServedVerb {
                verb: Verb::Decide(cairn_models::types::decision::DecideCapabilities::measured(
                    measured_by,
                )),
                wire: Wire::SystemOne,
            },
        };
        assert_eq!(
            super::decide_offer_line("clef-1", &offer("clef-1", MeasuredBy::Native)),
            "- `clef-1` on `custom:acc_omlx` — measured by native, over `systemone`"
        );
        assert_eq!(
            super::decide_offer_line("qwen3-8b", &offer("qwen3-8b", MeasuredBy::Logprobs)),
            "- `qwen3-8b` on `custom:acc_omlx` — measured by logprobs, over `systemone`"
        );
    }

    #[test]
    fn every_catalog_model_line_leads_with_the_pair_both_doors_run() {
        use cairn_config::allotment::{parse_model_ref, AllotmentEntry};
        use cairn_models::interface::{Catalog, CatalogProvider, OfferQuery};
        use cairn_models::types::catalog::{
            claude_models, custom_descriptor, custom_key, descriptor, CustomProvider,
            ProviderModelCatalog, ServedVerb, VerbKind, Wire,
        };
        let custom = custom_key("acc_local");
        let pairs = [
            ("claude", "opus"),
            ("codex", "gpt-5.6-luna"),
            ("agy", "gemini-4-neon"),
            ("openrouter", "anthropic/claude-sonnet-4.5"),
            (custom.as_str(), "qwen3-8b"),
            ("inference", "qwen3-32b"),
        ];
        let catalog = Catalog {
            providers: pairs
                .iter()
                .map(|&(key, id)| {
                    let mut model = claude_models().remove(0);
                    model.id = id.into();
                    model.model = id.into();
                    model.display_name = id.into();
                    CatalogProvider {
                        descriptor: match key.strip_prefix("custom:") {
                            Some(account) => custom_descriptor(&CustomProvider {
                                account_id: account.into(),
                                display_name: "Local".into(),
                            }),
                            None => descriptor(key).expect("shipped").clone(),
                        },
                        installed: true,
                        models: Some(ProviderModelCatalog {
                            backend: key.into(),
                            models: vec![model],
                            options: Vec::new(),
                            refreshed_at: Some(1),
                            error: None,
                        }),
                        serves: ServedVerb::conversation(Wire::OpenAiChatCompletions),
                        unable: Vec::new(),
                        discovery: None,
                        alias_resolutions: Vec::new(),
                    }
                })
                .collect(),
        };
        let leading = |text: &str, prefix: &str| -> Vec<String> {
            text.lines()
                .filter_map(|line| line.strip_prefix(prefix))
                .filter_map(|rest| rest.split('`').next())
                .map(str::to_string)
                .collect()
        };
        let providers_view =
            super::render_providers(&catalog.listing(None), Some(&catalog), &[], None, false);
        let models_view = super::render_models(&catalog, None, None, false);
        for listed in [
            leading(&providers_view, "- `"),
            leading(&models_view, "  - `"),
        ] {
            assert_eq!(
                listed,
                pairs
                    .iter()
                    .map(|(key, id)| format!("{key}/{id}"))
                    .collect::<Vec<_>>()
            );
            for (pair, &(key, id)) in listed.iter().zip(&pairs) {
                let selection = parse_model_ref(pair).unwrap();
                assert_eq!(
                    (selection.backend.as_str(), selection.model.as_str()),
                    (key, id)
                );
                assert!(matches!(
                    AllotmentEntry::parse(pair),
                    Ok(AllotmentEntry::Model(_))
                ));
                let offer = catalog
                    .pinned_offer(OfferQuery {
                        requested: Some(pair),
                        ..OfferQuery::new(VerbKind::Session)
                    })
                    .unwrap_or_else(|refusal| panic!("{pair}: {refusal}"));
                assert_eq!((offer.provider.as_str(), offer.model.as_str()), (key, id));
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_grep_of_the_models_index_that_misses_points_at_the_catalog() {
        let orch = seeded_orchestrator().await;
        let missed = read(&orch, "cairn://models?grep=neon").await;
        assert!(
            missed.contains("cairn://models/catalog?grep=neon"),
            "{missed}"
        );
        let found = read(&orch, "cairn://models?grep=ladder").await;
        assert!(!found.contains("cairn://models/catalog?grep="), "{found}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_decide_page_lists_the_offers_that_serve_decide_now() {
        let (orch, server, _) =
            cairn_core::internal::orchestrator::decide_fixtures::workspace_with_server(
                cairn_core::credentials::CustomProtocol::OpenAiChatCompletions,
                None,
                "qwen3",
                Vec::new(),
            )
            .await;
        read(&orch, "cairn://models/decide").await;
        assert_eq!(server.calls(), 0, "a read asks nothing");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn catalog_availability_is_specific_to_the_requested_verb_in_both_views() {
        use cairn_models::interface::{ModelScope, Models};
        use cairn_models::types::catalog::{ModelAvailability, VerbKind};
        let orch = seeded_orchestrator().await;
        let mut catalog = orch.catalog(&ModelScope::workspace()).unwrap();
        let loaded = ModelAvailability::Loaded {
            pool: "warm".into(),
        };
        let loadable = ModelAvailability::Loadable {
            pool: "cold".into(),
            expected_load_ms: Some(1_211_000),
        };
        let by_verb = std::collections::BTreeMap::from([
            (VerbKind::Complete, loaded.clone()),
            (VerbKind::Session, loadable.clone()),
        ]);
        let model = catalog
            .providers
            .iter_mut()
            .find(|p| p.descriptor.key == "claude")
            .unwrap()
            .models
            .as_mut()
            .unwrap()
            .models
            .iter_mut()
            .find(|m| m.model == "opus")
            .unwrap();
        model.availability = Some(loadable.clone());
        model.availability_by_verb = by_verb.clone();

        for serving in [None, Some(VerbKind::Complete), Some(VerbKind::Session)] {
            let listing = catalog.listing(serving);
            let models: serde_json::Value = serde_json::from_str(&super::render_models(
                &catalog,
                Some("claude"),
                serving,
                true,
            ))
            .unwrap();
            let offer = models
                .as_array()
                .unwrap()
                .iter()
                .flat_map(|m| m["offers"].as_array().unwrap())
                .find(|o| o["model"] == "opus")
                .unwrap();
            let providers = serde_json::to_value(&listing).unwrap();
            let discovered = providers["providers"]
                .as_array()
                .unwrap()
                .iter()
                .find(|p| p["descriptor"]["key"] == "claude")
                .unwrap()["catalog"]["models"]
                .as_array()
                .unwrap()
                .iter()
                .find(|m| m["model"] == "opus")
                .unwrap();
            let expected = if serving == Some(VerbKind::Complete) {
                &loaded
            } else {
                &loadable
            };
            for value in [offer, discovered] {
                assert_eq!(
                    value["availability"],
                    serde_json::to_value(expected).unwrap()
                );
                assert_eq!(
                    value["availabilityByVerb"],
                    serde_json::to_value(&by_verb).unwrap()
                );
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn catalog_json_preserves_view_filters_and_refusals() {
        use cairn_common::query::parse_query_params;
        use cairn_models::interface::{ModelScope, Models};
        use cairn_models::types::catalog::VerbKind;
        let orch = seeded_orchestrator().await;
        let render =
            |query: &str| super::render_catalog(&orch, &parse_query_params(query).unwrap());
        let json = |query: &str| -> serde_json::Value {
            serde_json::from_str(&render(query).unwrap()).unwrap()
        };
        let providers = json("format=json");
        assert!(providers["providers"]
            .as_array()
            .unwrap()
            .iter()
            .all(|p| p["installed"] == true));
        let all = json("format=json&installed=all");
        assert!(all["providers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["installed"] == false));
        let only = json("format=json&provider=claude&serves=session");
        assert_eq!(only["providers"].as_array().unwrap().len(), 1);
        assert_eq!(only["providers"][0]["descriptor"]["key"], "claude");
        assert_eq!(only["serves"], "session");
        for verb in VerbKind::ALL {
            let expected = orch
                .catalog_listing(&ModelScope::workspace(), Some(verb))
                .unwrap();
            let rendered = json(&format!("format=json&serves={verb}&installed=all"));
            assert_eq!(rendered, serde_json::to_value(expected).unwrap());
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_account_labelled_with_its_email_reads_without_it() {
        use cairn_core::credentials::{ApiProvider, ProviderAuth};
        use cairn_models::types::usage::{ProviderUsageScope, ProviderUsageWindow};
        const EMAIL: &str = "signed-in@example.com";
        let orch = seeded_orchestrator().await;
        let account = orch
            .add_account(
                ApiProvider::Anthropic,
                EMAIL.into(),
                ProviderAuth::ClaudeProfile { oauth: None },
                None,
            )
            .unwrap();
        orch.update_account_metadata(&account.id, Some(EMAIL.to_string()), None)
            .unwrap();
        orch.record_account_health(
            &account.id,
            vec![ProviderUsageWindow {
                id: "session".to_string(),
                label: "Session".to_string(),
                scope: ProviderUsageScope::Session,
                scope_target: None,
                used_percent: 40.0,
                remaining_percent: 60.0,
                resets_at: Some(chrono::Utc::now().timestamp() + 3_600),
                reset_at_text: None,
                window_duration_mins: None,
            }],
            None,
        )
        .unwrap();

        let page = read(&orch, &format!("cairn://models/accounts/{}", account.id)).await;
        assert!(
            page.starts_with(&format!("# Model account {}\n", account.id)),
            "{page}"
        );
        assert!(!page.contains(EMAIL), "{page}");
        assert!(!page.contains("signed-in@"), "{page}");

        let usage = read(&orch, "cairn://models/usage?provider=claude").await;
        assert!(
            usage.contains(&format!("  - {}: 60%\n", account.id)),
            "{usage}"
        );
        assert!(!usage.contains(EMAIL), "{usage}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn usage_history_lists_an_accounts_readings_per_window() {
        use cairn_db::storage::usage_readings::{record_usage_readings, UsageReadingInput};
        let orch = seeded_orchestrator().await;
        let window =
            |id: &str, name: &str, target: Option<&str>, remaining: f64| UsageReadingInput {
                window_id: id.into(),
                window_name: name.into(),
                scope: "weekly".into(),
                scope_target: target.map(str::to_string),
                remaining_percent: remaining,
                window_duration_mins: None,
                resets_at: Some(2_000_000_000),
            };
        let now = chrono::Utc::now().timestamp();
        for (at, remaining) in [(now - 600, 50.0), (now - 300, 45.0)] {
            record_usage_readings(
                &orch.db.local,
                "claude",
                "acct-a",
                "claude_usage_oauth",
                at,
                vec![
                    window("weekly_all", "Week", None, remaining + 20.0),
                    window("weekly_opus-opus", "Opus", Some("Opus"), remaining),
                ],
            )
            .await
            .unwrap();
        }

        let json = read(
            &orch,
            "cairn://models/usage?history=acct-a&window=Opus&format=json",
        )
        .await;
        let parsed: serde_json::Value = serde_json::Deserializer::from_str(&json)
            .into_iter::<serde_json::Value>()
            .next()
            .expect(&json)
            .expect(&json);
        assert_eq!(parsed["account"], "acct-a");
        assert_eq!(parsed["window"], "Opus");
        let readings = parsed["readings"].as_array().unwrap();
        assert_eq!(readings.len(), 2);
        assert_eq!(readings[0]["windowId"], "weekly_opus-opus");
        assert_eq!(readings[0]["windowName"], "Opus");
        assert_eq!(readings[0]["scopeTarget"], "Opus");
        assert_eq!(readings[1]["remainingPercent"], 45.0);
        assert_eq!(readings[1]["source"], "claude_usage_oauth");

        let bounded = read(
            &orch,
            "cairn://models/usage?history=acct-a&hours=1&format=json",
        )
        .await;
        assert!(bounded.contains("weekly_all"), "{bounded}");
    }

    fn signed_in(email: &str, expires_at: i64, source: &str) -> serde_json::Value {
        serde_json::json!({
            "id": format!("acc_{}", email.split('@').next().unwrap_or(email)),
            "label": email,
            "email": email,
            "signInExpiry": {"expiresAt": expires_at, "source": source},
        })
    }

    #[test]
    fn the_soonest_reconnect_heads_the_accounts_and_a_lapsed_one_outranks_it() {
        const DAY: i64 = 24 * 60 * 60;
        let now = 1_000 * DAY;
        let mut accounts = vec![
            signed_in("later@example.com", now + 20 * DAY, "sign_in"),
            signed_in("soon@example.com", now + 5 * DAY, "provider"),
            serde_json::json!({"id": "acc_key", "label": "API key"}),
        ];
        let headline = super::reconnect_headline(&accounts, now).unwrap();
        assert!(
            headline.starts_with("**Next reconnect:** acc_soon by "),
            "{headline}"
        );

        accounts.push(signed_in("gone@example.com", now - 1, "inferred"));
        let headline = super::reconnect_headline(&accounts, now).unwrap();
        assert!(
            headline.starts_with("**Reconnect now:** acc_gone."),
            "{headline}"
        );

        assert!(super::reconnect_headline(&accounts[2..3], now).is_none());
    }
}
