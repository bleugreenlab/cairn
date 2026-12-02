use std::collections::BTreeMap;

use cairn_config::allotment::{
    parse_allotment, parse_model_ref, ExpandedAllotment, ModelsConfig, Pool, PoolKind, Rung,
};
use cairn_models::interface::{Catalog, CatalogProvider};
use cairn_models::supply::SupplyInputs;
use cairn_models::types::catalog::{
    claude_models, descriptor, DiscoveredModel, DiscoveredReasoningEffort, ProviderModelCatalog,
    ServedVerb, VerbKind, Wire, OPENCODE_BACKEND_KEY,
};
use cairn_models::types::usage::{ProviderUsageScope, ProviderUsageWindow};

use super::*;

const NOW: i64 = 10_000_000;

fn discovered(id: &str, efforts: &[&str], maker: Option<&str>) -> DiscoveredModel {
    let mut model = claude_models().remove(0);
    model.id = id.into();
    model.model = id.into();
    model.maker = maker.map(str::to_string);
    model.supported_reasoning_efforts = efforts
        .iter()
        .map(|e| DiscoveredReasoningEffort {
            reasoning_effort: e.to_string(),
            description: None,
        })
        .collect();
    model
}

fn provider(key: &str, models: Vec<DiscoveredModel>) -> CatalogProvider {
    CatalogProvider {
        descriptor: descriptor(key).cloned().expect("shipped"),
        installed: true,
        models: Some(ProviderModelCatalog {
            backend: key.into(),
            models,
            options: Vec::new(),
            refreshed_at: Some(1),
            error: None,
        }),
        serves: ServedVerb::conversation(Wire::OpenAiChatCompletions),
        unable: Vec::new(),
        alias_resolutions: Vec::new(),
    }
}

pub(crate) fn catalog() -> Catalog {
    Catalog {
        providers: vec![
            provider("claude", claude_models()),
            provider(
                "codex",
                vec![
                    discovered(
                        "gpt-5.6-sol",
                        &["low", "medium", "high", "xhigh", "ultra"],
                        None,
                    ),
                    discovered("gpt-5.6-terra", &["low", "medium", "high"], None),
                ],
            ),
            provider(
                OPENCODE_BACKEND_KEY,
                vec![discovered("glm-5.3", &["low", "high"], Some("z-ai"))],
            ),
        ],
    }
}

pub(crate) fn rung(model: &str, band: &str) -> Rung {
    Rung {
        model: parse_model_ref(model).unwrap(),
        band: Some(band.into()),
        options: BTreeMap::new(),
    }
}

/// A requirement that sets an effort on top of [`TopOfAllotment`]'s choice.
struct TopAtEffort(f64);

impl RequirementResolver for TopAtEffort {
    fn requirement(&self, allotment: &ExpandedAllotment) -> Requirement {
        Requirement {
            effort: Some(self.0),
            ..TopOfAllotment.requirement(allotment)
        }
    }
}

/// Effort is the requirement's alone: set, it is placed on the chosen
/// model's scale; unset, the launch runs at the provider's default and the
/// provenance says so.
#[test]
fn effort_comes_from_the_requirement_else_the_providers_default() {
    let catalog = catalog();
    let models = models();
    let select_with = |resolver: &dyn RequirementResolver| {
        let ctx = SelectionContext {
            models: &models,
            catalog: &catalog,
            supply: SupplyInputs {
                store: None,
                project_id: None,
                assignments: &[],
                provider_windows: &no_windows,
                now: NOW,
            },
        };
        select(
            &ctx,
            &parse_allotment(&["codex/gpt-5.6-sol"]).unwrap(),
            VerbKind::Session,
            &ResolvedConstraints::default(),
            resolver,
        )
        .unwrap()
    };
    // 0.5 on sol's five-level scale lands on the third level.
    let placed = select_with(&TopAtEffort(0.5));
    assert_eq!(placed.extras.reasoning_effort.as_deref(), Some("high"));

    let default = select_with(&TopOfAllotment);
    assert_eq!(default.extras.reasoning_effort, None);
}

fn band(id: &str) -> Pool {
    Pool {
        id: id.into(),
        name: None,
        description: format!("{id} work"),
        kind: PoolKind::Band,
    }
}

pub(crate) fn models() -> ModelsConfig {
    ModelsConfig {
        pools: vec![
            band("lg"),
            band("md"),
            band("sm"),
            Pool {
                id: "myth".into(),
                name: None,
                description: "hand-picked".into(),
                kind: PoolKind::Set {
                    members: vec![parse_model_ref("claude/fable").unwrap()],
                },
            },
        ],
        ladder: vec![
            rung("claude/haiku", "sm"),
            rung("claude/sonnet", "md"),
            rung("opencode-go/glm-5.3", "md"),
            rung("claude/opus", "lg"),
            rung("codex/gpt-5.6-sol", "lg"),
        ],
        ..ModelsConfig::default()
    }
}

/// A Codex week with expiring allotment, as OpenCode-style windows: no
/// credential store, so each provider's windows come from the usage book.
pub(crate) fn windows(key: &str) -> Option<(Vec<ProviderUsageWindow>, i64)> {
    let week = |used: f64, hours: i64| ProviderUsageWindow {
        id: "week".into(),
        label: "Weekly".into(),
        scope: ProviderUsageScope::Weekly,
        scope_target: None,
        used_percent: used,
        remaining_percent: 100.0 - used,
        resets_at: Some(NOW + hours * 3600),
        reset_at_text: None,
        window_duration_mins: Some(7 * 24 * 60),
    };
    match key {
        "codex" => Some((vec![week(36.0, 14)], NOW)),
        "claude" => Some((vec![week(78.0, 120)], NOW)),
        _ => None,
    }
}

fn no_windows(_: &str) -> Option<(Vec<ProviderUsageWindow>, i64)> {
    None
}

pub(crate) fn run(
    allotment: &[&str],
    constraints: &ResolvedConstraints,
    provider_windows: cairn_models::supply::ProviderWindows<'_>,
) -> Result<SelectionRecord, SelectionRefusal> {
    run_entries(
        &parse_allotment(allotment).unwrap(),
        constraints,
        provider_windows,
    )
}

/// [`run`] over parsed entries, for callers that hold an allotment already.
pub(crate) fn run_entries(
    allotment: &[AllotmentEntry],
    constraints: &ResolvedConstraints,
    provider_windows: cairn_models::supply::ProviderWindows<'_>,
) -> Result<SelectionRecord, SelectionRefusal> {
    let models = models();
    let catalog = catalog();
    let ctx = SelectionContext {
        models: &models,
        catalog: &catalog,
        supply: SupplyInputs {
            store: None,
            project_id: None,
            assignments: &[],
            provider_windows,
            now: NOW,
        },
    };
    select(
        &ctx,
        allotment,
        VerbKind::Session,
        constraints,
        &TopOfAllotment,
    )
}

fn chosen(record: &SelectionRecord) -> String {
    model_ref(&record.chosen)
}

#[test]
fn the_top_of_the_allotment_runs_and_supply_orders_the_band() {
    let record = run(
        &["sm", "md", "lg"],
        &ResolvedConstraints::default(),
        &windows,
    )
    .unwrap();
    assert_eq!(record.band.as_deref(), Some("lg"));
    // Codex's expiring week beats Claude's headroom, despite Claude leading
    // the provider order.
    assert_eq!(chosen(&record), "codex/gpt-5.6-sol");
    // Without usage, both are unpriced metered and provider order decides.
    let flat = run(
        &["sm", "md", "lg"],
        &ResolvedConstraints::default(),
        &no_windows,
    )
    .unwrap();
    assert_eq!(chosen(&flat), "claude/opus");
    let small = run(&["sm", "md"], &ResolvedConstraints::default(), &windows).unwrap();
    assert_eq!(small.band.as_deref(), Some("md"));
    assert_eq!(chosen(&small), "claude/sonnet");
}

/// Two models in one band at equal cost: provider order decides, then the
/// model id. Nothing else about a model ranks it inside its band.
#[test]
fn equal_cost_in_one_band_orders_by_provider_then_model_id() {
    let catalog = catalog();
    let mut models = models();
    models
        .ladder
        .iter_mut()
        .find(|rung| rung.model.model.as_str() == "sonnet")
        .unwrap()
        .band = Some("lg".into());
    let ctx = SelectionContext {
        models: &models,
        catalog: &catalog,
        supply: SupplyInputs {
            store: None,
            project_id: None,
            assignments: &[],
            provider_windows: &no_windows,
            now: NOW,
        },
    };
    let record = select(
        &ctx,
        &parse_allotment(&["lg"]).unwrap(),
        VerbKind::Session,
        &ResolvedConstraints::default(),
        &TopOfAllotment,
    )
    .unwrap();
    let ranked: Vec<&str> = record
        .candidates
        .iter()
        .filter(|c| c.class.is_some())
        .map(|c| c.model.as_str())
        .collect();
    assert_eq!(
        ranked,
        ["claude/opus", "claude/sonnet", "codex/gpt-5.6-sol"]
    );
    assert_eq!(chosen(&record), "claude/opus");
}

#[test]
fn a_model_in_no_band_sits_at_the_top() {
    let record = run(
        &["md", "myth"],
        &ResolvedConstraints::default(),
        &no_windows,
    )
    .unwrap();
    assert_eq!(record.band.as_deref(), Some("md"));
    let top: Vec<&str> = record
        .candidates
        .iter()
        .filter(|c| c.class.is_some())
        .map(|c| c.model.as_str())
        .collect();
    assert_eq!(
        top,
        ["claude/fable", "claude/sonnet", "opencode-go/glm-5.3"]
    );
    assert_eq!(chosen(&record), "claude/fable");
}

/// A named model in no band takes the band the shipped benchmarks suggest
/// from the bands' own members, instead of counting as the top; a band the
/// operator set is never replaced.
#[test]
fn a_named_model_in_no_band_takes_its_suggested_band() {
    let mut catalog = catalog();
    catalog.providers.push(provider(
        "openrouter",
        vec![
            discovered("anthropic/claude-opus-4.6", &[], None),
            discovered("anthropic/claude-opus-4.5", &[], None),
            discovered("openai/gpt-5.5", &[], None),
        ],
    ));
    let rate = |model: &str| {
        catalog
            .benchmark("openrouter", model)
            .expect("the shipped fit covers it")
            .level
    };
    let (opus_46, gpt_55) = (rate("anthropic/claude-opus-4.6"), rate("openai/gpt-5.5"));
    let allotment = parse_allotment(&["sm", "openrouter/anthropic/claude-opus-4.6"]).unwrap();
    let select_in = |models: &ModelsConfig| -> SelectionRecord {
        let ctx = SelectionContext {
            models,
            catalog: &catalog,
            supply: SupplyInputs {
                store: None,
                project_id: None,
                assignments: &[],
                provider_windows: &no_windows,
                now: NOW,
            },
        };
        select(
            &ctx,
            &allotment,
            VerbKind::Session,
            &ResolvedConstraints::default(),
            &TopOfAllotment,
        )
        .unwrap()
    };
    let opus_in = |record: &SelectionRecord| {
        record
            .candidates
            .iter()
            .find(|c| c.model == "openrouter/anthropic/claude-opus-4.6")
            .cloned()
            .unwrap()
    };

    // No band has a benchmarked member: nothing is suggested, and the named
    // model counts as the top, as a model in no band always has.
    let mut models = models();
    let record = select_in(&models);
    assert_eq!(
        (opus_in(&record).band, opus_in(&record).band_source),
        (None, None)
    );

    // Benchmarked members calibrate: lg's threshold is gpt-5.5's solve rate,
    // md's is opus 4.5's.
    models.ladder.push(rung("openrouter/openai/gpt-5.5", "lg"));
    models
        .ladder
        .push(rung("openrouter/anthropic/claude-opus-4.5", "md"));
    // Below lg's threshold it is md: either md's threshold is met, or md is
    // the lowest band with one.
    let expected = if opus_46 >= gpt_55 { "lg" } else { "md" };
    let record = select_in(&models);
    assert_eq!(record.band.as_deref(), Some(expected));
    assert_eq!(chosen(&record), "openrouter/anthropic/claude-opus-4.6");
    let opus = opus_in(&record);
    assert_eq!(opus.band.as_deref(), Some(expected));
    assert_eq!(
        opus.band_source,
        Some(cairn_config::allotment::BandSource::Benchmarks)
    );
    assert!(
        record
            .provenance
            .contains(&format!("band {expected} suggested by benchmarks")),
        "{}",
        record.provenance
    );

    // A band the operator set stands, whatever the benchmarks say.
    models
        .ladder
        .push(rung("openrouter/anthropic/claude-opus-4.6", "sm"));
    let held = opus_in(&select_in(&models));
    assert_eq!(held.band.as_deref(), Some("sm"));
    assert_eq!(
        held.band_source,
        Some(cairn_config::allotment::BandSource::Ladder)
    );
}

#[test]
fn a_named_model_is_never_substituted() {
    let refused = run(
        &["openrouter/anthropic/claude-sonnet-4.5"],
        &ResolvedConstraints::default(),
        &no_windows,
    )
    .unwrap_err();
    assert!(
        matches!(&refused, SelectionRefusal::Misconfigured { message } if message.contains("openrouter is not installed")),
        "{refused}"
    );
    let alone = run(&["claude/opus"], &ResolvedConstraints::default(), &windows).unwrap();
    assert_eq!(chosen(&alone), "claude/opus");
}

/// Every provider spent, each resetting at its own hour: Codex soonest.
fn exhausted(key: &str) -> Option<(Vec<ProviderUsageWindow>, i64)> {
    let hours = match key {
        "codex" => 14,
        "claude" => 120,
        _ => 50,
    };
    Some((
        vec![ProviderUsageWindow {
            id: "week".into(),
            label: "Weekly".into(),
            scope: ProviderUsageScope::Weekly,
            scope_target: None,
            used_percent: 100.0,
            remaining_percent: 0.0,
            resets_at: Some(NOW + hours * 3600),
            reset_at_text: None,
            window_duration_mins: Some(7 * 24 * 60),
        }],
        NOW,
    ))
}

#[test]
fn a_named_model_out_of_usage_waits_for_its_reset() {
    let refused = run(
        &["claude/opus"],
        &ResolvedConstraints::default(),
        &exhausted,
    )
    .unwrap_err();
    let SelectionRefusal::NoSupply(refusal) = refused else {
        panic!("out of usage is a supply refusal, not configuration: {refused}");
    };
    assert_eq!(refusal.subject, "claude/opus");
    assert_eq!(refusal.retry_at, Some(NOW + 120 * 3600));
}

#[test]
fn an_allotment_with_every_candidate_out_waits_for_the_soonest_reset() {
    let refused = run(&["lg"], &ResolvedConstraints::default(), &exhausted).unwrap_err();
    let SelectionRefusal::NoSupply(refusal) = refused else {
        panic!("a band with every candidate out is a supply refusal: {refused}");
    };
    assert_eq!(refusal.subject, "[lg]");
    assert_eq!(refusal.retry_at, Some(NOW + 14 * 3600));
}

fn builder(model: &str, band: Option<&str>, maker: Option<&str>) -> SelectionRecord {
    SelectionRecord {
        allotment: parse_allotment(&["sm", "md", "lg"]).unwrap(),
        requirement: TopOfAllotment.requirement(
            &models()
                .expand(
                    &parse_allotment(&["lg"]).unwrap(),
                    &cairn_config::allotment::unplaced,
                )
                .unwrap(),
        ),
        band: band.map(str::to_string),
        candidates: Vec::new(),
        chosen: parse_model_ref(model).unwrap(),
        maker: maker.map(str::to_string),
        account: None,
        extras: RuntimeExtras::default(),
        relaxations: Vec::new(),
        provenance: String::new(),
        subject: SelectionSubject::default(),
    }
}

fn reviewing(record: SelectionRecord) -> ResolvedConstraints {
    ResolvedConstraints {
        same_band_as: Some(("builder-1".into(), record.clone())),
        different_maker_from: Some(("builder-1".into(), record)),
        fork_provider: None,
    }
}

#[test]
fn a_reviewer_takes_its_builders_band_from_another_maker() {
    let constraints = reviewing(builder("claude/opus", Some("lg"), Some("anthropic")));
    let record = run(&["sm", "md", "lg"], &constraints, &no_windows).unwrap();
    assert_eq!(chosen(&record), "codex/gpt-5.6-sol");
    assert!(record.relaxations.is_empty());
}

#[test]
fn the_band_relaxes_up_then_down_but_never_the_maker() {
    // md's other-maker model is glm; drop it from the allotment by naming only
    // Anthropic's md model and lg: the reviewer must go up to lg.
    let up = reviewing(builder("claude/sonnet", Some("md"), Some("anthropic")));
    let record = run(&["claude/sonnet", "claude/haiku", "lg"], &up, &no_windows).unwrap();
    assert_eq!(chosen(&record), "codex/gpt-5.6-sol");
    // A builder at lg whose band holds only Anthropic here: down to md's glm.
    let down = reviewing(builder("claude/opus", Some("lg"), Some("anthropic")));
    let record = run(&["md", "claude/opus"], &down, &no_windows).unwrap();
    assert_eq!(chosen(&record), "opencode-go/glm-5.3");
}

/// With no other maker in any band, the maker rule gives way: the node
/// selects as if it were absent, keeping the band rules, and says so.
#[test]
fn no_other_maker_or_an_unknown_maker_selects_as_if_unconstrained() {
    let anthropic = reviewing(builder("claude/opus", Some("lg"), Some("anthropic")));
    let record = run(&["claude/opus", "claude/sonnet"], &anthropic, &no_windows).unwrap();
    assert_eq!(chosen(&record), "claude/opus");
    assert_eq!(record.band.as_deref(), Some("lg"));

    // The band rule still holds: the builder's md, not the allotment's top.
    let md = reviewing(builder("claude/sonnet", Some("md"), Some("anthropic")));
    let record = run(&["claude/sonnet", "claude/opus"], &md, &no_windows).unwrap();
    assert_eq!(chosen(&record), "claude/sonnet");
}

#[test]
fn the_record_round_trips_through_json() {
    let record = run(
        &["sm", "md", "lg"],
        &ResolvedConstraints::default(),
        &windows,
    )
    .unwrap();
    let json = serde_json::to_string(&record).unwrap();
    let back: SelectionRecord = serde_json::from_str(&json).unwrap();
    assert_eq!(back, record);
}

/// A record stored before bands became sets carries a requirement
/// `capability` and candidate `level`s; it still reads, without them.
#[test]
fn a_record_stored_with_levels_still_reads() {
    let stored = r#"{
        "allotment": ["sm", "md", "lg"],
        "requirement": {"capability": {"kind": "top"}, "effort": null, "source": {"kind": "allotmentTop"}, "note": "lg = top of [sm, md, lg]"},
        "band": "lg",
        "candidates": [
            {"model": "codex/gpt-5.6-sol", "level": 0.85, "band": "lg", "maker": "openai", "class": "expiring", "note": "cheap"},
            {"model": "claude/fable", "level": 0.9, "levelSource": "benchmarks", "band": "lg", "maker": null, "class": null, "note": "set aside"}
        ],
        "chosen": {"backend": "codex", "model": "gpt-5.6-sol"},
        "maker": "openai",
        "extras": {},
        "provenance": "lg = top of [sm, md, lg] → codex/gpt-5.6-sol"
    }"#;
    let record: SelectionRecord = serde_json::from_str(stored).unwrap();
    assert_eq!(record.band.as_deref(), Some("lg"));
    assert_eq!(record.candidates.len(), 2);
    assert_eq!(record.candidates[1].band_source, None);
    assert_eq!(record.requirement.source, RequirementSource::AllotmentTop);
    assert_eq!(chosen(&record), "codex/gpt-5.6-sol");
}
