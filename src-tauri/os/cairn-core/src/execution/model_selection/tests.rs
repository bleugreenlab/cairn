pub use super::testing::*;
use super::*;
use cairn_config::allotment::{parse_allotment, parse_model_ref, ExpandedAllotment, ModelsConfig};
use cairn_models::supply::SupplyInputs;
use cairn_models::types::catalog::{ServedVerb, VerbKind, Wire};
use cairn_models::types::usage::{ProviderUsageScope, ProviderUsageWindow};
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
            requirements: &NoLaunchRequirements,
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
fn no_windows(_: &str) -> Option<(Vec<ProviderUsageWindow>, i64)> {
    None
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
        requirements: &NoLaunchRequirements,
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
            requirements: &NoLaunchRequirements,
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
                assignments: &[],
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
        && c.class.is_none()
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

/// The workspace's own readiness rule, over these managed CLIs.
struct CliOnDisk(cairn_models::managed::ManagedTools);

impl LaunchRequirements for CliOnDisk {
    fn rules_out(&self, _: &str, _: &str) -> Option<RuledOut> {
        None
    }
    fn unready(&self, provider: &str, wire: cairn_models::types::catalog::Wire) -> Option<String> {
        crate::orchestrator::model_selection::unready_cli(&self.0, provider, wire)
    }
}

/// A provider whose CLI has no release on disk is set aside with why, and
/// another provider is selected; a release behind the pin still launches
/// until the follow loop swaps it. With nothing installed, the refusal names
/// the missing CLI. Nothing here installs.
#[test]
fn an_uninstalled_cli_is_set_aside_and_an_older_release_still_selects() {
    use cairn_models::managed::{agy::AGY, claude::CLAUDE, codex::CODEX, testing};
    use cairn_models::managed::{ManagedTool, ManagedTools};
    use std::sync::Arc;
    let dir = tempfile::tempdir().unwrap();
    let nothing = |spec| Arc::new(ManagedTool::for_host(spec));
    // Codex is on disk at its embedded pin while a newer pin is current.
    let older_codex = testing::installed_release(&CODEX, dir.path(), "echo 'codex-cli 0.0.1'")
        .with_embedded_pin(testing::pin_for(&CODEX, "999.0.0", b"newer"));
    assert!(older_codex.installed().is_some());
    let tools = ManagedTools {
        claude: nothing(&CLAUDE),
        codex: Arc::new(older_codex),
        agy: nothing(&AGY),
    };
    // Claude and Codex serve sessions over their CLIs' wires, as they do.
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
                    assignments: &[],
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
            && c.class.is_none()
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

/// An added Claude with no account Cairn holds is set aside in its band, so a
/// ready Ollama beside it selects; alone, Claude refuses naming the missing
/// sign-in. The first-run wizard relies on exactly this: it offers a model
/// for threads whenever the preview refuses, rather than guessing readiness.
#[test]
fn a_signed_out_claude_gives_way_to_ollama_in_its_band_and_alone_refuses() {
    let store = cairn_models::accounts::CredentialStore {
        user_id: "operator".into(),
        accounts: Vec::new(),
        git_identities: Vec::new(),
        project_overrides: Default::default(),
        retired_logins: Vec::new(),
        config_dir: std::path::PathBuf::new(),
    };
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
                    assignments: &[],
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
