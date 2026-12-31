use cairn_config::allotment::{
    model_ref, parse_allotment, parse_model_ref, ExpandedAllotment, ModelsConfig,
};
pub use cairn_core::execution::model_selection::testing::*;
use cairn_core::execution::model_selection::{
    select, LaunchRequirements, NoLaunchRequirements, Requirement, RequirementResolver,
    RequirementSource, ResolvedConstraints, RuledOut, SelectionContext, SelectionRecord,
    SelectionRefusal, SelectionSubject, TopOfAllotment,
};
use cairn_core::models::RuntimeExtras;
use cairn_models::supply::{SupplyInputs, SupplyModel};
use cairn_models::types::catalog::{ServedVerb, VerbKind, Wire};
use cairn_models::types::usage::{ProviderUsageScope, ProviderUsageWindow};

struct TopAtEffort(f64);
impl RequirementResolver for TopAtEffort {
    fn requirement(&self, allotment: &ExpandedAllotment) -> Requirement {
        Requirement {
            effort: Some(self.0),
            ..TopOfAllotment.requirement(allotment)
        }
    }
}
#[test]
fn effort_comes_from_the_requirement_else_the_providers_default() {
    let catalog = catalog();
    let models = models();
    let select_with = |resolver: &dyn RequirementResolver| {
        let ctx = SelectionContext {
            models: &models,
            catalog: &catalog,
            requirements: &NoLaunchRequirements,
            supply: SupplyInputs {
                store: None,
                project_id: None,
                role: None,
                model: None,
                committed: &[],
                waiting: Some(&[]),
                waiting_incomplete: false,
                assignments_incomplete: false,
                subscription_rates: &|_| None,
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
    let placed = select_with(&TopAtEffort(0.5));
    assert_eq!(placed.extras.reasoning_effort.as_deref(), Some("high"));

    let default = select_with(&TopOfAllotment);
    assert_eq!(default.extras.reasoning_effort, None);
}
fn no_windows(_: &str) -> Option<(Vec<ProviderUsageWindow>, i64)> {
    None
}
fn chosen(record: &SelectionRecord) -> String {
    model_ref(&record.chosen)
}
#[test]
fn the_top_band_ranks_signed_costs_and_records_the_winning_account() {
    use cairn_models::accounts::{
        AccountSource, CredentialStore, ProviderAccount, ProviderAccountHealth, ProviderAuth,
        ProviderMetadata,
    };
    use cairn_models::types::catalog::{ModelPricing, Price};
    use cairn_models::types::drain::{
        Components, DrainFit, Estimate, IntervalKind, Rates, SizeSample, TaskSizes, WindowFit,
    };
    use cairn_models::types::provider_id::ApiProvider;
    use cairn_models::types::usage::{Charge, Meter};

    let profile = |id: &str, sort_order, health| ProviderAccount {
        id: id.into(),
        label: id.into(),
        api_provider: ApiProvider::Anthropic,
        source: AccountSource::Configured,
        auth: ProviderAuth::ClaudeProfile { oauth: None },
        project_id: None,
        sort_order,
        created_at: NOW - 3600,
        last_used_at: None,
        email: None,
        plan: Some("max".into()),
        plan_choice: Some("max_20x".into()),
        health,
    };
    let (mut weekly, _) = windows("claude").unwrap();
    weekly[0].used_percent = 99.9;
    weekly[0].remaining_percent = 0.1;
    let store = ProviderMetadata::from(CredentialStore {
        user_id: "operator".into(),
        accounts: vec![
            profile(
                "sliver",
                0,
                Some(ProviderAccountHealth {
                    captured_at: NOW,
                    windows_captured_at: Some(NOW),
                    windows: weekly,
                    blocked_until: None,
                    blocked_until_declared: false,
                    held: None,
                }),
            ),
            profile("roomy", 1, None),
        ],
        git_identities: Vec::new(),
        project_overrides: Default::default(),
        retired_logins: Vec::new(),
        config_dir: Default::default(),
    });
    let mut drain = DrainFit::default();
    drain.families.insert("opus".into(), "claude".into());
    drain.windows.push(WindowFit {
        provider: "claude".into(),
        plan: "max_20x".into(),
        window_name: "Week".into(),
        scope_target: None,
        duration_mins: 10_080,
        instances: 1,
        accounts: 1,
        samples: 2,
        interval: IntervalKind::SampleLevel,
        families: Vec::new(),
        all: Estimate::exact(2.0),
        residual_sd: 0.0,
        account_scales: Vec::new(),
        validation: None,
        component_check: None,
        stability: Vec::new(),
        scope_check: None,
    });
    let sizes = TaskSizes::fit(
        &[
            (Some("opus"), "Builder", 1.0),
            (None, "Builder", 1.0),
            (None, "Reviewer", 4.0),
        ]
        .map(|(family, role, millions)| SizeSample {
            role: Some(role.into()),
            family: family.map(str::to_owned),
            tokens: Components {
                output: millions * 1_000_000.0,
                ..Default::default()
            },
            list_usd: millions,
        }),
        Default::default(),
    );
    let supply_model = SupplyModel {
        drain: std::sync::Arc::new(drain),
        sizes,
    };
    let mut metered = discovered("paid", &[], None);
    metered.pricing = Some(ModelPricing {
        prices: [(Charge::Input, "0.000001"), (Charge::Output, "0.000003")]
            .into_iter()
            .map(|(charge, usd)| Price {
                meter: Meter::tokens(charge),
                usd: usd.into(),
            })
            .collect(),
        ..Default::default()
    });
    let mut catalog = catalog();
    catalog
        .providers
        .insert(0, provider("openrouter", vec![metered]));
    let mut unpriced = discovered("unpriced", &[], None);
    unpriced.pricing = None;
    catalog
        .providers
        .insert(0, provider("ollama", vec![unpriced]));
    let mut models = models();
    models
        .ladder
        .extend([rung("openrouter/paid", "lg"), rung("ollama/unpriced", "lg")]);
    let record = select(
        &SelectionContext {
            models: &models,
            catalog: &catalog,
            requirements: &NoLaunchRequirements,
            supply: SupplyInputs {
                store: Some(&store),
                project_id: None,
                role: Some("Builder"),
                model: Some(&supply_model),
                committed: &[],
                waiting: Some(&[]),
                waiting_incomplete: false,
                assignments_incomplete: false,
                subscription_rates: &|_| {
                    Some(Rates {
                        output: 1.0,
                        ..Default::default()
                    })
                },
                provider_windows: &no_windows,
                now: NOW,
            },
        },
        &parse_allotment(&["sm", "md", "lg"]).unwrap(),
        VerbKind::Session,
        &ResolvedConstraints::default(),
        &TopOfAllotment,
    )
    .unwrap();

    assert_eq!(record.band.as_deref(), Some("lg"));
    assert_eq!(chosen(&record), "claude/opus");
    assert_eq!(record.account.as_ref().unwrap().id, "roomy");
    let rows: Vec<_> = record
        .candidates
        .iter()
        .filter(|row| row.band.as_deref() == Some("lg"))
        .collect();
    assert!(record
        .candidates
        .iter()
        .filter(|row| row.band.as_deref() != Some("lg"))
        .all(|row| row.cost == Some(None)));
    assert_eq!(
        rows.iter()
            .map(|row| row.model.as_str())
            .collect::<Vec<_>>(),
        [
            "claude/opus",
            "openrouter/paid",
            "ollama/unpriced",
            "codex/gpt-5.6-sol"
        ]
    );
    let opus = rows[0].ranked_cost().unwrap();
    let quote = &opus.effective;
    let dollars = quote.dollars.unwrap();
    assert!(dollars < 0.0);
    assert!(quote.recovered < 0.0);
    assert_eq!(quote.hold, 0.0);
    assert!(
        (dollars - (quote.recovered + quote.displaced + quote.overflow + quote.reprime)).abs()
            < 1e-10
    );
    assert_eq!(quote.p_fit, Some(1.0));
    assert_eq!(quote.binding.as_ref().unwrap().name, "Week");
    assert!(!quote.basis.is_empty());
    assert_eq!(opus.account_id.as_deref(), Some("roomy"));
    let [other] = opus.other_accounts.as_slice() else {
        panic!("expected the other usable subscription account")
    };
    assert_eq!(other.account_id, "sliver");
    assert!(other.dollars.unwrap() > dollars);
    let paid_dollars = rows[1].ranked_cost().unwrap().effective.dollars.unwrap();
    assert!((paid_dollars - 3.0).abs() < 1e-10);
    assert!(rows[2].ranked_cost().unwrap().effective.dollars.is_none());
    assert_eq!(rows[3].cost, Some(None));

    let task = record.task.as_ref().unwrap();
    assert_eq!(task.role.as_deref(), Some("Builder"));
    let paid = task
        .families
        .iter()
        .find(|family| family.family == "paid")
        .unwrap();
    assert!((paid.p50 - 3.0).abs() < 1e-10);
    assert!((paid.p90 - 3.0).abs() < 1e-10);

    let wire = serde_json::to_value(&record).unwrap();
    assert_eq!(wire["candidates"][0]["cost"]["accountId"], "roomy");
    assert_eq!(wire["candidates"][0]["cost"]["dollars"], dollars);
    assert!(wire["candidates"][2]["cost"].is_object());
    assert_eq!(
        wire["candidates"][3].get("cost"),
        Some(&serde_json::Value::Null)
    );
    let back: SelectionRecord = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(back.candidates[3].cost, Some(None));
    assert_eq!(serde_json::to_value(back).unwrap(), wire);
}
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
        requirements: &NoLaunchRequirements,
        supply: SupplyInputs {
            store: None,
            project_id: None,
            role: None,
            model: None,
            committed: &[],
            waiting: Some(&[]),
            waiting_incomplete: false,
            assignments_incomplete: false,
            subscription_rates: &|_| None,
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
        .filter(|c| c.ranked_cost().is_some())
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
        .filter(|c| c.ranked_cost().is_some())
        .map(|c| c.model.as_str())
        .collect();
    assert_eq!(
        top,
        ["claude/fable", "claude/sonnet", "opencode-go/glm-5.3"]
    );
    assert_eq!(chosen(&record), "claude/fable");
}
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
            requirements: &NoLaunchRequirements,
            supply: SupplyInputs {
                store: None,
                project_id: None,
                role: None,
                model: None,
                committed: &[],
                waiting: Some(&[]),
                waiting_incomplete: false,
                assignments_incomplete: false,
                subscription_rates: &|_| None,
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

    let mut models = models();
    let record = select_in(&models);
    assert_eq!(
        (opus_in(&record).band, opus_in(&record).band_source),
        (None, None)
    );

    models.ladder.push(rung("openrouter/openai/gpt-5.5", "lg"));
    models
        .ladder
        .push(rung("openrouter/anthropic/claude-opus-4.5", "md"));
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
        task: None,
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
        ..Default::default()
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
    let up = reviewing(builder("claude/sonnet", Some("md"), Some("anthropic")));
    let record = run(&["claude/sonnet", "claude/haiku", "lg"], &up, &no_windows).unwrap();
    assert_eq!(chosen(&record), "codex/gpt-5.6-sol");
    let down = reviewing(builder("claude/opus", Some("lg"), Some("anthropic")));
    let record = run(&["md", "claude/opus"], &down, &no_windows).unwrap();
    assert_eq!(chosen(&record), "opencode-go/glm-5.3");
}
#[test]
fn no_other_maker_or_an_unknown_maker_selects_as_if_unconstrained() {
    let anthropic = reviewing(builder("claude/opus", Some("lg"), Some("anthropic")));
    let record = run(&["claude/opus", "claude/sonnet"], &anthropic, &no_windows).unwrap();
    assert_eq!(chosen(&record), "claude/opus");
    assert_eq!(record.band.as_deref(), Some("lg"));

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
    assert!(record.task.is_none());
    assert!(record
        .candidates
        .iter()
        .all(|candidate| candidate.cost.is_none()));
    let wire = serde_json::to_value(&record).unwrap();
    assert!(wire.get("task").is_none());
    for candidate in wire["candidates"].as_array().unwrap() {
        assert!(candidate.get("cost").is_none());
        assert!(candidate.get("class").is_none());
    }
    assert_eq!(record.requirement.source, RequirementSource::AllotmentTop);
    assert_eq!(chosen(&record), "codex/gpt-5.6-sol");
}

struct RuledOutModels(&'static [&'static str]);

impl LaunchRequirements for RuledOutModels {
    fn rules_out(&self, provider: &str, model: &str) -> Option<RuledOut> {
        self.0
            .contains(&format!("{provider}/{model}").as_str())
            .then(|| RuledOut {
                requirement: "zero data retention (workspace setting)".into(),
                why: "no zero-retention endpoint".into(),
                remedy: "add an eligible model",
            })
    }
}

fn select_with_launch_requirements(
    allotment: &[&str],
    requirements: &dyn LaunchRequirements,
) -> Result<SelectionRecord, SelectionRefusal> {
    select(
        &SelectionContext {
            models: &models(),
            catalog: &catalog(),
            requirements,
            supply: SupplyInputs {
                store: None,
                project_id: None,
                role: None,
                model: None,
                committed: &[],
                waiting: Some(&[]),
                waiting_incomplete: false,
                assignments_incomplete: false,
                subscription_rates: &|_| None,
                provider_windows: &no_windows,
                now: NOW,
            },
        },
        &parse_allotment(allotment).unwrap(),
        VerbKind::Session,
        &ResolvedConstraints::default(),
        &TopOfAllotment,
    )
}

#[test]
fn a_candidate_a_workspace_requirement_rules_out_is_passed_over() {
    let baseline = select_with_launch_requirements(&["lg"], &NoLaunchRequirements).unwrap();
    assert_eq!(chosen(&baseline), "claude/opus");

    let record =
        select_with_launch_requirements(&["lg"], &RuledOutModels(&["claude/opus"])).unwrap();
    assert_eq!(chosen(&record), "codex/gpt-5.6-sol");
    assert_eq!(record.band, baseline.band);
    assert!(record.relaxations.is_empty());
    assert!(record.candidates.iter().any(|c| c.model == "claude/opus"
        && c.ranked_cost().is_none()
        && c.note
            == "ruled out: zero data retention (workspace setting): no zero-retention endpoint"));
    assert!(record
        .provenance
        .contains("passed over claude/opus: zero data retention (workspace setting)"));
}

#[test]
fn a_ruled_out_lower_band_candidate_is_not_named_in_provenance() {
    let record =
        select_with_launch_requirements(&["md", "lg"], &RuledOutModels(&["claude/sonnet"]))
            .unwrap();
    assert_eq!(record.band.as_deref(), Some("lg"));
    assert!(!record.provenance.contains("passed over"));
    assert!(record
        .candidates
        .iter()
        .any(|c| c.model == "claude/sonnet" && c.note.starts_with("ruled out:")));
}

#[test]
fn ruling_out_the_whole_top_band_falls_to_the_next_band() {
    let record = select_with_launch_requirements(
        &["md", "lg"],
        &RuledOutModels(&["claude/opus", "codex/gpt-5.6-sol"]),
    )
    .unwrap();
    assert_eq!(record.band.as_deref(), Some("md"));
    assert_eq!(chosen(&record), "claude/sonnet");
}

#[test]
fn every_candidate_ruled_out_refuses_naming_the_requirement_and_each_candidate() {
    let requirements = RuledOutModels(&["claude/opus", "codex/gpt-5.6-sol"]);
    for (allotment, excluded) in [
        ("lg", requirements.0),
        ("claude/opus", &requirements.0[..1]),
    ] {
        let err = select_with_launch_requirements(&[allotment], &requirements).unwrap_err();
        let SelectionRefusal::Misconfigured { message } = err else {
            panic!("expected a misconfiguration, got {err:?}");
        };
        assert_eq!(
            message
                .matches("zero data retention (workspace setting) rules out")
                .count(),
            1
        );
        for model in excluded {
            assert!(
                message.contains(&format!("{model} (no zero-retention endpoint)")),
                "{message}"
            );
        }
        assert!(message.ends_with("add an eligible model"));
    }
}

struct CliOnDisk(cairn_models::managed::ManagedTools);

impl LaunchRequirements for CliOnDisk {
    fn rules_out(&self, _: &str, _: &str) -> Option<RuledOut> {
        None
    }
    fn unready(&self, provider: &str, wire: cairn_models::types::catalog::Wire) -> Option<String> {
        cairn_core::internal::orchestrator::model_selection::unready_cli(&self.0, provider, wire)
    }
}

#[test]
fn an_uninstalled_cli_is_set_aside_and_an_older_release_still_selects() {
    use cairn_models::managed::{agy::AGY, claude::CLAUDE, codex::CODEX, testing};
    use cairn_models::managed::{ManagedTool, ManagedTools};
    use std::sync::Arc;
    let dir = tempfile::tempdir().unwrap();
    let nothing = |spec| Arc::new(ManagedTool::for_host(spec));
    let older_codex = testing::installed_release(&CODEX, dir.path(), "echo 'codex-cli 0.0.1'")
        .with_embedded_pin(testing::pin_for(&CODEX, "999.0.0", b"newer"));
    assert!(older_codex.installed().is_some());
    let tools = ManagedTools {
        claude: nothing(&CLAUDE),
        codex: Arc::new(older_codex),
        agy: nothing(&AGY),
    };
    let mut catalog = catalog();
    for provider in &mut catalog.providers {
        let wire = match provider.descriptor.key.as_ref() {
            "claude" => Wire::ClaudeStreamJson,
            "codex" => Wire::CodexAppServer,
            _ => continue,
        };
        provider.serves = vec![ServedVerb {
            verb: cairn_models::types::catalog::Verb::Session,
            wire,
        }];
        for model in provider
            .models
            .iter_mut()
            .flat_map(|catalog| catalog.models.iter_mut())
        {
            model.serves = None;
        }
    }
    let select_on = |requirements: &dyn LaunchRequirements| {
        select(
            &SelectionContext {
                models: &models(),
                catalog: &catalog,
                requirements,
                supply: SupplyInputs {
                    store: None,
                    project_id: None,
                    role: None,
                    model: None,
                    committed: &[],
                    waiting: Some(&[]),
                    waiting_incomplete: false,
                    assignments_incomplete: false,
                    subscription_rates: &|_| None,
                    provider_windows: &no_windows,
                    now: NOW,
                },
            },
            &parse_allotment(&["lg"]).unwrap(),
            VerbKind::Session,
            &ResolvedConstraints::default(),
            &TopOfAllotment,
        )
    };
    let record = select_on(&CliOnDisk(tools)).unwrap();
    assert_eq!(chosen(&record), "codex/gpt-5.6-sol");
    assert!(
        record.candidates.iter().any(|c| c.model == "claude/opus"
            && c.ranked_cost().is_none()
            && c.note == "Claude Code is not installed"),
        "{:?}",
        record.candidates
    );

    let none = ManagedTools {
        claude: nothing(&CLAUDE),
        codex: nothing(&CODEX),
        agy: nothing(&AGY),
    };
    let refused = select_on(&CliOnDisk(none)).unwrap_err().to_string();
    assert!(
        refused.contains("Claude Code is not installed"),
        "{refused}"
    );
    assert!(refused.contains("Codex is not installed"), "{refused}");
}

#[test]
fn a_signed_out_claude_gives_way_to_ollama_in_its_band_and_alone_refuses() {
    let store =
        cairn_models::accounts::ProviderMetadata::from(cairn_models::accounts::CredentialStore {
            user_id: "operator".into(),
            accounts: Vec::new(),
            git_identities: Vec::new(),
            project_overrides: Default::default(),
            retired_logins: Vec::new(),
            config_dir: std::path::PathBuf::new(),
        });
    let mut catalog = catalog();
    catalog
        .providers
        .push(provider("ollama", vec![discovered("qwen3:32b", &[], None)]));
    let select_over = |ladder: Vec<cairn_config::allotment::Rung>| {
        let models = ModelsConfig {
            pools: vec![band("lg")],
            ladder,
            ..ModelsConfig::default()
        };
        select(
            &SelectionContext {
                models: &models,
                catalog: &catalog,
                requirements: &NoLaunchRequirements,
                supply: SupplyInputs {
                    store: Some(&store),
                    project_id: None,
                    role: None,
                    model: None,
                    committed: &[],
                    waiting: Some(&[]),
                    waiting_incomplete: false,
                    assignments_incomplete: false,
                    subscription_rates: &|_| None,
                    provider_windows: &no_windows,
                    now: NOW,
                },
            },
            &parse_allotment(&["lg"]).unwrap(),
            VerbKind::Session,
            &ResolvedConstraints::default(),
            &TopOfAllotment,
        )
    };

    let record = select_over(vec![
        rung("claude/opus", "lg"),
        rung("ollama/qwen3:32b", "lg"),
    ])
    .unwrap();
    assert_eq!(chosen(&record), "ollama/qwen3:32b");

    let refused = select_over(vec![rung("claude/opus", "lg")])
        .unwrap_err()
        .to_string();
    assert!(refused.contains("account is signed in"), "{refused}");
}

#[test]
fn excluded_providers_roll_selection_onto_next_cross_provider_model_and_stop_when_exhausted() {
    let mut catalog = catalog();
    catalog
        .providers
        .push(provider("ollama", vec![discovered("qwen3:32b", &[], None)]));
    let models = ModelsConfig {
        pools: vec![band("lg")],
        ladder: vec![
            rung("codex/gpt-5.6-sol", "lg"),
            rung("codex/gpt-5.6-terra", "lg"),
            rung("claude/opus", "lg"),
            rung("ollama/qwen3:32b", "lg"),
        ],
        ..ModelsConfig::default()
    };
    let allotment = parse_allotment(&["lg"]).unwrap();
    let pick = |excluded: &[&str]| {
        let constraints = ResolvedConstraints {
            excluded_providers: excluded.iter().map(|s| (*s).to_string()).collect(),
            ..Default::default()
        };
        select(
            &SelectionContext {
                models: &models,
                catalog: &catalog,
                requirements: &NoLaunchRequirements,
                supply: SupplyInputs {
                    store: None,
                    project_id: None,
                    role: None,
                    model: None,
                    committed: &[],
                    waiting: Some(&[]),
                    waiting_incomplete: false,
                    assignments_incomplete: false,
                    subscription_rates: &|_| None,
                    provider_windows: &no_windows,
                    now: NOW,
                },
            },
            &allotment,
            VerbKind::Session,
            &constraints,
            &TopOfAllotment,
        )
    };

    let first = pick(&[]).unwrap();
    let first_provider = first.chosen.backend.clone();
    assert!(
        ["claude", "codex", "ollama"].contains(&first_provider.as_str()),
        "unexpected initial provider: {}",
        chosen(&first)
    );

    let second = pick(&[first_provider.as_str()]).unwrap();
    let second_provider = second.chosen.backend.clone();
    assert_ne!(second_provider, first_provider);
    assert!(second.candidates.iter().any(|c| {
        c.model.starts_with(&format!("{first_provider}/"))
            && c.note
                .contains(&format!("{first_provider} refused this turn"))
    }));

    let third = pick(&[first_provider.as_str(), second_provider.as_str()]).unwrap();
    let third_provider = third.chosen.backend.clone();
    assert_ne!(third_provider, first_provider);
    assert_ne!(third_provider, second_provider);

    let exhausted = pick(&[
        first_provider.as_str(),
        second_provider.as_str(),
        third_provider.as_str(),
    ])
    .unwrap_err()
    .to_string();
    assert!(exhausted.contains("codex refused this turn"), "{exhausted}");
    assert!(
        exhausted.contains("claude refused this turn"),
        "{exhausted}"
    );
    assert!(
        exhausted.contains("ollama refused this turn"),
        "{exhausted}"
    );
}
