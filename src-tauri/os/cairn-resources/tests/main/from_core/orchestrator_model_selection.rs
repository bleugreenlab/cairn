use cairn_config::allotment::model_ref;
use cairn_config::allotment::parse_allotment;
use cairn_config::allotment::AllotmentEntry;
use cairn_config::allotment::ModelsConfig;
use cairn_config::settings::RETIRED_GRID_FILE;
use cairn_core::internal::execution::model_selection::select;
use cairn_core::internal::execution::model_selection::testing::{
    catalog, models, run, rung, windows,
};
use cairn_core::internal::execution::model_selection::ResolvedConstraints;
use cairn_core::internal::execution::model_selection::TopOfAllotment;
use cairn_core::internal::execution::model_selection::{NoLaunchRequirements, SelectionContext};
use cairn_core::internal::orchestrator::model_selection::*;
use cairn_models::supply::SupplyInputs;
use cairn_models::types::catalog::VerbKind;
use cairn_resources::testing::models::{render_ladder, render_selection};

#[test]
fn alias_provenance_survives_without_a_benchmark_and_never_changes_stored_levels() {
    use cairn_models::interface::{AliasResolution, ALIAS_RESOLUTION_TTL_SECS};
    let now = chrono::Utc::now().timestamp();
    let mut models = models();
    let mut calibration = models.ladder[0].clone();
    calibration.model = cairn_config::allotment::parse_model_ref("opencode-go/kimi-k2.5").unwrap();
    models.ladder.push(calibration);
    let original = models.clone();
    for (report, age, version, expected) in [
        (Some("claude-opus-4-6"), 0, None, "observed"),
        (
            Some("claude-opus-4-6"),
            ALIAS_RESOLUTION_TTL_SECS + 1,
            None,
            "stale",
        ),
        (Some("claude-unrecognized"), 0, None, "unrecognized"),
        (
            Some("claude-opus-4-6"),
            0,
            Some("new-version"),
            "CLI version changed",
        ),
        (None, 0, None, "no"),
    ] {
        let mut catalog = catalog();
        let claude = catalog
            .providers
            .iter_mut()
            .find(|on| on.descriptor.key == "claude")
            .unwrap();
        if let Some(report) = report {
            claude.alias_resolutions.push(AliasResolution {
                alias: "opus".into(),
                reported: report.into(),
                canonical: cairn_models::types::identity::for_offer("claude", report, None)
                    .map(str::to_string),
                observed_at: now - age,
                session_id: "alias-observing-session".into(),
                cli_version: Some("old-version".into()),
                current_cli_version: version.map(str::to_string),
            });
        }
        let note = claude.identity_note("opus").unwrap();
        assert!(note.contains(expected), "{note}");
        if let Some(report) = report {
            assert!(note.contains("alias-observing-session"), "{note}");
            assert!(note.contains(report), "{note}");
        }
        let view = ladder_view(&models, &catalog);
        let lg = view.bands.iter().find(|band| band.id == "lg").unwrap();
        let opus = lg
            .members
            .iter()
            .find(|r| r.model == "claude/opus")
            .unwrap();
        assert_eq!(opus.identity_note.as_deref(), Some(note.as_str()));
        let text = render_ladder(&[], || Ok(view.clone())).unwrap();
        assert!(text.contains(&note), "{text}");
        if report == Some("claude-opus-4-6") && age == 0 && version.is_none() {
            let hint = opus.benchmark.as_ref().expect("fresh alias benchmark");
            assert!(hint.contains(&note), "{hint}");
            let mut unplaced = models.clone();
            unplaced
                .ladder
                .iter_mut()
                .find(|r| r.model.backend == "claude" && r.model.model.as_str() == "opus")
                .unwrap()
                .model =
                cairn_config::allotment::parse_model_ref("claude/claude-opus-4-6").unwrap();
            let ctx = SelectionContext {
                models: &unplaced,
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
                    provider_windows: &|_| None,
                    now,
                },
            };
            let record = select(
                &ctx,
                &parse_allotment(&["claude/opus"]).unwrap(),
                VerbKind::Session,
                &ResolvedConstraints::default(),
                &TopOfAllotment,
            )
            .unwrap();
            assert_eq!(
                record.candidates[0].band_source,
                Some(cairn_config::allotment::BandSource::Benchmarks)
            );
            assert_eq!(
                record.candidates[0].identity_note.as_deref(),
                Some(note.as_str())
            );
            assert_eq!(record.provenance.matches(&note).count(), 1);
        } else {
            assert!(opus.benchmark.is_none());
        }
        let unranked_models = ModelsConfig {
            ladder: Vec::new(),
            ..models.clone()
        };
        let unranked = ladder_view(&unranked_models, &catalog);
        let alias = unranked
            .unplaced
            .iter()
            .find(|m| m.model == "claude/opus")
            .unwrap();
        assert_eq!(alias.identity_note.as_deref(), Some(note.as_str()));
        assert!(render_ladder(&[], || Ok(unranked.clone()))
            .unwrap()
            .contains(&note));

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
                provider_windows: &|_| None,
                now,
            },
        };
        let record = select(
            &ctx,
            &parse_allotment(&["claude/opus", "claude/haiku"]).unwrap(),
            VerbKind::Session,
            &ResolvedConstraints::default(),
            &TopOfAllotment,
        )
        .unwrap();
        let candidate = record
            .candidates
            .iter()
            .find(|c| c.model == "claude/opus")
            .unwrap();
        assert_eq!(candidate.band.as_deref(), Some("lg"));
        assert_eq!(candidate.identity_note.as_deref(), Some(note.as_str()));
        assert!(record
            .candidates
            .iter()
            .find(|c| c.model == "claude/haiku")
            .unwrap()
            .identity_note
            .is_some());
        assert!(record.provenance.contains(&note));
        assert!(render_selection(&[], |_, _| SelectionPreview {
            asked: PreviewedAllotment::WorkspaceDefault,
            record: Ok(record.clone()),
        })
        .unwrap()
        .contains(&note));
        let pinned = cairn_core::internal::execution::model_selection::pinned(
            &models,
            &catalog,
            &record.chosen,
        );
        assert_eq!(
            pinned.candidates[0].identity_note.as_deref(),
            Some(note.as_str())
        );
        assert!(pinned.provenance.contains(&note));
        assert_eq!(models, original);
    }
}

#[test]
fn the_ladder_view_lists_bands_highest_first_with_their_members() {
    let view = ladder_view(&models(), &catalog());
    let bands: Vec<&str> = view.bands.iter().map(|band| band.id.as_str()).collect();
    assert_eq!(bands, ["lg", "md", "sm"]);
    let lg: Vec<&str> = view.bands[0]
        .members
        .iter()
        .map(|member| member.model.as_str())
        .collect();
    assert_eq!(lg, ["claude/opus", "codex/gpt-5.6-sol"]);
    let sol = &view.bands[0].members[1];
    assert_eq!(sol.maker.as_deref(), Some("openai"));
    let glm = view.bands[1]
        .members
        .iter()
        .find(|member| member.model == "opencode-go/glm-5.3")
        .unwrap();
    assert_eq!(glm.maker.as_deref(), Some("z-ai"));
    let myth = view.pools.iter().find(|pool| pool.id == "myth").unwrap();
    assert_eq!(myth.members, ["claude/fable".to_string()]);
    let unplaced: Vec<&str> = view.unplaced.iter().map(|u| u.model.as_str()).collect();
    assert!(unplaced.contains(&"codex/gpt-5.6-terra"));
    assert!(!unplaced.contains(&"codex/gpt-5.6-sol"));
    assert!(view.unplaced.iter().all(|u| u.suggested_band.is_none()));
    assert!(view.benchmark_note.is_some());
    assert!(!view.benchmark_attribution.is_empty());
}

#[test]
fn approved_openrouter_variants_show_benchmark_hints_in_a_ladder_read() {
    let offers = [
        ("cohere/command-r7b-12-2024", "command-r7b"),
        ("meta-llama/llama-3.1-70b-instruct", "llama-3.1-70b"),
        ("meta-llama/llama-3.1-8b-instruct", "llama-3.1-8b"),
        ("meta-llama/llama-3.2-1b-instruct", "llama-3.2-1b"),
        ("meta-llama/llama-3.2-3b-instruct", "llama-3.2-3b"),
        ("meta-llama/llama-3.3-70b-instruct", "llama-3.3-70b"),
        ("nvidia/nemotron-3-super-120b-a12b", "nemotron-3-super"),
        ("amazon/nova-pro-v1", "nova-pro"),
        ("qwen/qwen-2.5-72b-instruct", "qwen2.5-72b"),
        ("openai/o4-mini:batch", "o4-mini"),
    ];
    let mut catalog = catalog();
    let mut provider = catalog.providers[0].clone();
    provider.descriptor = cairn_models::types::catalog::descriptor("openrouter")
        .cloned()
        .unwrap();
    provider.alias_resolutions.clear();
    let discovered = provider.models.as_mut().unwrap();
    discovered.backend = "openrouter".into();
    discovered.models = offers
        .iter()
        .map(|(native, _)| {
            let mut model = cairn_models::types::catalog::claude_models().remove(0);
            model.id = (*native).into();
            model.model = (*native).into();
            model.maker = cairn_models::types::catalog::openrouter_maker(native);
            model.canonical_slug =
                (*native == "openai/o4-mini:batch").then(|| "openai/o4-mini-2025-04-16".into());
            model
        })
        .collect();
    catalog.providers.push(provider);

    let mut models = models();
    models
        .ladder
        .push(rung("openrouter/meta-llama/llama-3.2-1b-instruct", "sm"));
    models
        .ladder
        .push(rung("openrouter/meta-llama/llama-3.3-70b-instruct", "lg"));
    let original = models.clone();
    let view = ladder_view(&models, &catalog);
    let text = render_ladder(&[], || Ok(view.clone())).unwrap();
    for (native, canonical) in offers {
        let reference = format!("openrouter/{native}");
        let placement = catalog.benchmark("openrouter", native).unwrap();
        assert_eq!(placement.canonical, canonical);
        let member = view
            .bands
            .iter()
            .flat_map(|band| &band.members)
            .find(|member| member.model == reference);
        let unplaced = view.unplaced.iter().find(|model| model.model == reference);
        let hint = member
            .and_then(|member| member.benchmark.clone())
            .or_else(|| unplaced.and_then(|model| model.benchmark.clone()))
            .expect(native);
        assert!(hint.starts_with(&placement.summary()), "{native}: {hint}");
        if let Some(unplaced) = unplaced {
            assert!(unplaced.suggested_band.is_some(), "{native}");
        }
        let line = text
            .lines()
            .find(|line| line.contains(&format!("`{reference}`")))
            .unwrap();
        assert!(line.contains(&hint), "{line}");
    }
    assert_eq!(models, original);
}

#[test]
fn unplaced_models_carry_a_suggested_band_and_are_not_placed() {
    let mut catalog = catalog();
    let openrouter = |models: &[&str]| cairn_models::interface::CatalogProvider {
        descriptor: cairn_models::types::catalog::descriptor("openrouter")
            .cloned()
            .unwrap(),
        installed: true,
        models: Some(cairn_models::types::catalog::ProviderModelCatalog {
            backend: "openrouter".into(),
            models: models
                .iter()
                .map(|id| {
                    let mut model = cairn_models::types::catalog::claude_models().remove(0);
                    model.id = id.to_string();
                    model.model = id.to_string();
                    model
                })
                .collect(),
            options: Vec::new(),
            refreshed_at: Some(1),
            error: None,
        }),
        serves: cairn_models::types::catalog::ServedVerb::conversation(
            cairn_models::types::catalog::Wire::OpenAiChatCompletions,
        ),
        unable: Vec::new(),
        alias_resolutions: Vec::new(),
    };
    catalog
        .providers
        .push(openrouter(&["anthropic/claude-opus-4.6", "openai/gpt-5.5"]));
    let rate = |model: &str| catalog.benchmark("openrouter", model).unwrap().level;
    let gpt_of = |view: &LadderView| {
        view.unplaced
            .iter()
            .find(|u| u.model == "openrouter/openai/gpt-5.5")
            .cloned()
            .unwrap()
    };

    let mut models = models();
    let alone = ladder_view(&models, &catalog);
    let gpt = gpt_of(&alone);
    assert!(gpt.benchmark.is_some());
    assert_eq!(gpt.suggested_band, None);
    assert!(alone.benchmark_note.is_some());

    models
        .ladder
        .push(rung("openrouter/anthropic/claude-opus-4.6", "lg"));
    models.ladder.push(rung("opencode-go/kimi-k2.5", "md"));
    let view = ladder_view(&models, &catalog);
    let expected = if rate("openai/gpt-5.5") >= rate("anthropic/claude-opus-4.6") {
        "lg"
    } else {
        "md"
    };
    assert_eq!(gpt_of(&view).suggested_band.as_deref(), Some(expected));
    assert_eq!(view.benchmark_note, None);
    assert!(view
        .bands
        .iter()
        .flat_map(|band| &band.members)
        .all(|member| member.model != "openrouter/openai/gpt-5.5"));

    catalog
        .providers
        .retain(|p| p.descriptor.key != "openrouter");
    catalog.providers.push(openrouter(&[
        "anthropic/claude-opus-4.6",
        "anthropic/claude-opus-4.8",
        "anthropic/claude-opus-5.5",
    ]));
    let ordered = ladder_view(&models, &catalog);
    let opus = ordered.bands[0]
        .members
        .iter()
        .find(|member| member.model == "openrouter/anthropic/claude-opus-4.6")
        .unwrap();
    assert_eq!(
        opus.superseded_by.as_deref(),
        Some("openrouter/anthropic/claude-opus-5.5")
    );
    let mut floored = cairn_core::internal::execution::model_selection::testing::models();
    floored
        .ladder
        .push(rung("openrouter/anthropic/claude-opus-5.5", "lg"));
    assert!(ladder_view(&floored, &catalog).benchmark_note.is_some());
}

#[test]
fn the_ladder_renders_bands_highest_first_with_their_members() {
    let mut models = models();
    models.pools[0].name = Some("Large".into());
    let text = render_ladder(&[], || Ok(ladder_view(&models, &catalog()))).unwrap();
    let lg = text.find("### Large (`lg`)\n").expect(&text);
    let sm = text.find("### sm\n").expect(&text);
    assert!(lg < sm, "{text}");
    assert!(
        text.lines()
            .any(|line| line == "- `codex/gpt-5.6-sol` — by openai"),
        "{text}"
    );
    assert!(text.contains("- `myth` set [claude/fable]"), "{text}");
    assert!(text.contains("- `codex/gpt-5.6-terra`"), "{text}");
    assert!(
        text.contains("Default allotment (a definition naming none): [md]"),
        "{text}"
    );
    let refused = render_ladder(
        &cairn_common::query::parse_query_params("view=x").unwrap(),
        || unreachable!("a refused query reads nothing"),
    )
    .unwrap_err();
    assert!(refused.contains("takes no query parameters"), "{refused}");
}

#[test]
fn the_selection_preview_renders_the_provenance_and_the_ranked_band() {
    let text = render_selection(
        &cairn_common::query::parse_query_params("models=sm,md,lg").unwrap(),
        |allotment, verb| {
            assert_eq!(
                allotment.as_deref(),
                Some(&["sm".to_string(), "md".to_string(), "lg".to_string()][..])
            );
            assert_eq!(verb, VerbKind::Session);
            let asked: Vec<String> = allotment.unwrap();
            let raw: Vec<&str> = asked.iter().map(String::as_str).collect();
            SelectionPreview {
                record: run(&raw, &ResolvedConstraints::default(), &windows).map_err(String::from),
                asked: PreviewedAllotment::Asked(asked),
            }
        },
    )
    .unwrap();
    assert!(text.contains("[sm, md, lg] for session"), "{text}");
    assert!(
        text.contains("Chosen: `claude/opus`, by anthropic, band lg"),
        "{text}"
    );
    let provenance = text
        .lines()
        .find(|line| line.starts_with("**lg = top of [sm, md, lg] → claude/opus:"))
        .expect(&text);
    assert!(provenance.contains("unpriced for this task"), "{text}");
    assert!(provenance.contains("; effort: provider default"), "{text}");
    assert!(
        text.contains("set aside: outside the chosen band"),
        "{text}"
    );

    let refused = render_selection(&[], |allotment, _| {
        assert_eq!(
            allotment, None,
            "no `models` asks for the workspace default"
        );
        SelectionPreview {
            asked: PreviewedAllotment::WorkspaceDefault,
            record: Err("nothing to run".to_string()),
        }
    })
    .unwrap();
    assert!(
        refused.contains("The workspace's default allotment for session"),
        "{refused}"
    );
    assert!(refused.contains("Refused: nothing to run"), "{refused}");
    let verb = render_selection(
        &cairn_common::query::parse_query_params("verb=image").unwrap(),
        |_, _| unreachable!("an unselectable verb is refused first"),
    )
    .unwrap_err();
    assert!(verb.contains("does not select from an allotment"), "{verb}");
}

#[tokio::test(flavor = "multi_thread")]
async fn every_definition_naming_an_allotment_is_reported_with_what_it_names() {
    let orch = cairn_resources::testing::bare_orchestrator().await;
    let write = |path: &str, text: &str| {
        let path = orch.config_dir.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    };
    write(
        "agents/reviewer-x.md",
        "---\nname: Reviewer X\ndescription: reviews\ntools: mcp__cairn__read\nmodels: [md, claude/opus]\n---\nReview.\n",
    );
    write(
        "agents/plain-x.md",
        "---\nname: Plain X\ndescription: plain\ntools: mcp__cairn__read\n---\nWork.\n",
    );
    write(
        "recipes/review-x.yaml",
        "cairnVersion: 1\nname: Review X\ntrigger: manual\nnodes:\n- id: trigger-1\n  type: trigger\n  name: Trigger\n  position: 0@0\n  config:\n    triggerType: manual\n- id: reviewer-1\n  type: agent\n  name: Reviewer\n  position: 0@100\n  config:\n    agent: reviewer-x\n    models: [lg]\n- id: builder-1\n  type: agent\n  name: Builder\n  position: 0@200\n  config:\n    agent: plain-x\nedges:\n- from: trigger-1@control-out\n  to: reviewer-1@control-in\n  type: control\n",
    );
    write(
        "responses/summarize-x.md",
        "---\nname: Summarize X\ndescription: summarizes\nmodels: [sm]\n---\nSummarize.",
    );

    let references = orch.allotment_references().unwrap();
    let named = |name: &str| {
        references
            .iter()
            .find(|reference| reference.name == name)
            .map(|reference| {
                let models: Vec<String> =
                    reference.models.iter().map(ToString::to_string).collect();
                (reference.kind, reference.project_id.clone(), models)
            })
    };
    assert_eq!(
        named("Reviewer X"),
        Some((
            DefinitionKind::Agent,
            None,
            vec!["md".to_string(), "claude/opus".to_string()]
        ))
    );
    assert_eq!(
        named("Review X › Reviewer"),
        Some((DefinitionKind::RecipeNode, None, vec!["lg".to_string()]))
    );
    assert_eq!(
        named("Summarize X"),
        Some((DefinitionKind::Response, None, vec!["sm".to_string()]))
    );
    assert_eq!(named("Plain X"), None);
    assert_eq!(named("Review X › Builder"), None);
    let json = serde_json::to_value(&references).unwrap();
    assert!(
        json.as_array().unwrap().iter().any(|reference| reference
            == &serde_json::json!({"kind": "recipeNode", "name": "Review X › Reviewer", "projectId": null, "models": ["lg"]})),
        "{json}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tier_overlay_converts_against_the_archived_grid_and_is_never_written() {
    use cairn_config::allotment::{model_ref, AllotmentEntry};
    let orch = cairn_resources::testing::bare_orchestrator().await;
    std::fs::write(
        orch.config_dir.join("settings.yaml"),
        "enabledProviders: [claude, codex]\ntiers: [sm, md, lg, xl]\nbackends:\n  claude:\n    xl: {model: fable}\n",
    )
    .unwrap();
    orch.migrate_models()
        .unwrap()
        .expect("the workspace converts");
    assert!(orch
        .config_dir
        .join(cairn_config::settings::RETIRED_GRID_FILE)
        .exists());

    let repo = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(repo.path().join(".cairn")).unwrap();
    let config = repo.path().join(".cairn/config.yaml");
    let written = "backends:\n  claude:\n    xl: {model: opus}\n";
    std::fs::write(&config, written).unwrap();
    orch.db
        .local
        .execute(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p', 'default', 'P', 'p', ?1, 1, 1)",
            cairn_db::turso::params![repo.path().to_string_lossy().to_string()],
        )
        .await
        .unwrap();

    let xl = |models: &ModelsConfig| -> Vec<String> {
        models
            .expand(
                &[AllotmentEntry::Pool("xl".into())],
                &cairn_config::allotment::unplaced,
            )
            .unwrap()
            .candidates
            .iter()
            .map(|candidate| model_ref(&candidate.model))
            .collect()
    };
    assert_eq!(xl(&orch.effective_models(None).unwrap()), ["claude/fable"]);
    assert_eq!(
        xl(&orch.effective_models(Some("p")).unwrap()),
        ["claude/opus"]
    );

    orch.migrate_models().unwrap();
    assert_eq!(std::fs::read_to_string(&config).unwrap(), written);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_project_overlays_levels_resolve_against_the_workspaces_archived_bands() {
    use cairn_config::allotment::{model_ref, AllotmentEntry};
    let orch = cairn_resources::testing::bare_orchestrator().await;
    std::fs::write(
        orch.config_dir.join("settings.yaml"),
        "enabledProviders: [claude]\nmodels:\n  pools:\n  - {id: routine, band: {min: 0.0}}\n  - {id: expert, band: {min: 0.6}}\n  ladder:\n  - {model: claude/sonnet, level: 0.3}\n  defaultModels: [routine]\n",
    )
    .unwrap();
    orch.migrate_models().unwrap();
    assert!(orch
        .config_dir
        .join(cairn_config::settings::RETIRED_LEVELS_FILE)
        .exists());

    let repo = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(repo.path().join(".cairn")).unwrap();
    std::fs::write(
        repo.path().join(".cairn/config.yaml"),
        "models:\n  ladder:\n  - {model: claude/opus, level: 0.7}\n  - {model: claude/haiku, level: 0.55}\n",
    )
    .unwrap();
    orch.db
        .local
        .execute(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p', 'default', 'P', 'p', ?1, 1, 1)",
            cairn_db::turso::params![repo.path().to_string_lossy().to_string()],
        )
        .await
        .unwrap();

    let models = orch.effective_models(Some("p")).unwrap();
    let band = |id: &str| -> Vec<String> {
        models
            .expand(
                &[AllotmentEntry::Pool(id.into())],
                &cairn_config::allotment::unplaced,
            )
            .unwrap()
            .candidates
            .iter()
            .map(|candidate| model_ref(&candidate.model))
            .collect()
    };
    assert_eq!(band("expert"), ["claude/opus"]);
    assert_eq!(band("routine"), ["claude/haiku", "claude/sonnet"]);
    models.validate().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn effective_models_rereads_only_after_a_file_changes() {
    let orch = cairn_resources::testing::bare_orchestrator().await;
    std::fs::write(
        orch.config_dir.join("settings.yaml"),
        "enabledProviders: [claude, codex]\ntiers: [sm, md, lg, xl]\nbackends:\n  claude:\n    xl: {model: fable}\n",
    )
    .unwrap();
    orch.migrate_models().unwrap();
    let repo = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(repo.path().join(".cairn")).unwrap();
    let config = repo.path().join(".cairn/config.yaml");
    let settings = orch.config_dir.join("settings.yaml");
    // WHY: written files are trusted only once they are a moment old, so each write is dated an hour back.
    let settle = |path: &std::path::Path| {
        std::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(3600))
            .unwrap();
    };
    std::fs::write(&config, "backends:\n  claude:\n    xl: {model: opus}\n").unwrap();
    settle(&config);
    settle(&settings);
    settle(&orch.config_dir.join(RETIRED_GRID_FILE));
    orch.db
        .local
        .execute(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p', 'default', 'P', 'p', ?1, 1, 1)",
            cairn_db::turso::params![repo.path().to_string_lossy().to_string()],
        )
        .await
        .unwrap();
    let xl = |models: &ModelsConfig| -> Vec<String> {
        models
            .expand(
                &[AllotmentEntry::Pool("xl".into())],
                &cairn_config::allotment::unplaced,
            )
            .unwrap()
            .candidates
            .iter()
            .map(|candidate| model_ref(&candidate.model))
            .collect()
    };
    let fills = || orch.models_memo.fills();

    let start = fills();
    let first = orch.effective_models(Some("p")).unwrap();
    assert_eq!(orch.effective_models(Some("p")).unwrap(), first);
    assert_eq!(xl(&first), ["claude/opus"]);
    assert_eq!(
        fills(),
        start + 1,
        "an unchanged checkout is not read again"
    );

    std::fs::write(&config, "backends:\n  claude:\n    xl: {model: sonnet}\n").unwrap();
    settle(&config);
    let edited = orch.effective_models(Some("p")).unwrap();
    assert_eq!(xl(&edited), ["claude/sonnet"]);
    assert_eq!(fills(), start + 2);

    let mut workspace = orch.get_settings().models.unwrap();
    workspace.default_models = vec![AllotmentEntry::Pool("xl".into())];
    cairn_config::settings::mutate_workspace_settings(&orch.config_dir, "test", |root| {
        root.insert("models".into(), serde_yaml::to_value(&workspace).unwrap());
        Ok(())
    })
    .unwrap();
    for _ in 0..2 {
        let fresh = orch.effective_models(Some("p")).unwrap();
        assert_eq!(fresh.default_models, workspace.default_models);
    }
    assert_eq!(fills(), start + 4);
    settle(&settings);
    for _ in 0..2 {
        let settled = orch.effective_models(Some("p")).unwrap();
        assert_eq!(settled.default_models, workspace.default_models);
        assert_eq!(xl(&settled), ["claude/sonnet"]);
    }
    assert_eq!(fills(), start + 5);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_workspace_converts_once_and_previews_read_its_pools() {
    let orch = cairn_resources::testing::bare_orchestrator().await;
    let before = orch.effective_models(None).unwrap();
    assert!(before.pool("md").is_some());
    let notes = orch.migrate_models().unwrap();
    assert!(notes.is_some());
    assert_eq!(orch.migrate_models().unwrap(), None);
    let after = orch.effective_models(None).unwrap();
    assert_eq!(after, orch.get_settings().models.unwrap());
    assert_eq!(after.pools, before.pools);
    let ladder = orch.models_ladder(None).unwrap();
    assert_eq!(ladder.bands.len() + ladder.pools.len(), after.pools.len());

    let refusal = orch
        .preview_selection(None, Some(&["xl".to_string()]), VerbKind::Session)
        .record
        .unwrap_err();
    assert!(refusal.contains("'xl' is not a pool"), "{refusal}");
}

#[test]
fn a_provider_added_to_an_empty_ladder_gives_lg_a_selection() {
    let mut empty = ModelsConfig {
        ladder: Vec::new(),
        ..models()
    };
    let catalog = catalog();
    let selection = |models: &ModelsConfig| {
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
                provider_windows: &|_| None,
                now: chrono::Utc::now().timestamp(),
            },
        };
        select(
            &ctx,
            &parse_allotment(&["lg"]).unwrap(),
            VerbKind::Session,
            &ResolvedConstraints::default(),
            &TopOfAllotment,
        )
    };
    assert!(selection(&empty).is_err());

    let tiers: Vec<String> = cairn_config::legacy_presets::LEGACY_TIERS
        .iter()
        .map(|tier| tier.to_string())
        .collect();
    let backends = cairn_config::legacy_presets::default_grid(Some(31999));
    let grid = cairn_config::allotment::LegacyTiers {
        tiers: &tiers,
        tier_defaults: &Default::default(),
        backends: &backends,
    };
    empty.place_provider(&grid, "claude");
    let record = selection(&empty).unwrap();
    assert_eq!(model_ref(&record.chosen), "claude/opus");
}
