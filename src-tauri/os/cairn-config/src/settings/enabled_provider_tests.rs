use super::*;
use crate::allotment::ModelsConfig;
use crate::models::UpdateSettings;
use tempfile::TempDir;

fn write_settings(dir: &std::path::Path, yaml: &str) {
    std::fs::create_dir_all(dir).unwrap();
    std::fs::write(get_settings_path(dir), yaml).unwrap();
}

fn recorded(dir: &std::path::Path) -> Option<Vec<String>> {
    load_settings_file(dir).unwrap().enabled_providers
}

#[test]
fn an_unmigrated_workspace_still_sees_every_shipped_provider() {
    let file: SettingsFile = serde_yaml::from_str("tiers: [sm, md, lg]\n").unwrap();
    let expected: Vec<String> = cairn_models_types::catalog::PROVIDER_CATALOG
        .iter()
        .filter(|entry| !entry.built_in && !entry.opt_in)
        .map(|entry| entry.key.to_string())
        .collect();
    let enabled = file.to_settings().enabled_providers;
    assert_eq!(enabled, expected);
    assert!(!enabled
        .iter()
        .any(|key| key == cairn_models_types::catalog::AGY_BACKEND_KEY));
}

#[test]
fn migration_keeps_every_provider_the_workspace_depends_on() {
    let temp = TempDir::new().unwrap();
    write_settings(
        temp.path(),
        r#"
tiers:
  - sm
  - md
  - lg
tierDefaults:
  sm: ollama
  md: claude
  lg: claude
routeCallsViaOpenRouter: true
"#,
    );

    let enabled = migrate_enabled_providers(
        temp.path(),
        &["opencode-go".to_string(), "native".to_string()],
    )
    .unwrap()
    .unwrap();

    assert_eq!(
        enabled,
        vec!["claude", "openrouter", "opencode-go", "ollama"]
    );
    assert_eq!(recorded(temp.path()).unwrap(), enabled);
}

#[test]
fn a_legacy_global_backend_installs_the_provider_it_named() {
    let temp = TempDir::new().unwrap();
    write_settings(temp.path(), "activeBackend: codex\ntiers: [sm, md, lg]\n");
    let enabled = migrate_enabled_providers(temp.path(), &[])
        .unwrap()
        .unwrap();
    assert_eq!(enabled, vec!["codex"]);
}

#[test]
fn a_fresh_workspace_records_no_providers_and_still_saves_settings() {
    for yaml in ["", "tiers: [sm, md, lg]\n"] {
        let temp = TempDir::new().unwrap();
        write_settings(temp.path(), yaml);
        let enabled = migrate_enabled_providers(temp.path(), &[])
            .unwrap()
            .unwrap();
        assert!(enabled.is_empty(), "{yaml:?}: {enabled:?}");
        assert_eq!(recorded(temp.path()).unwrap(), Vec::<String>::new());

        let settings = update_settings(
            temp.path(),
            UpdateSettings {
                orphan_cleanup_days: Some(5),
                ..Default::default()
            },
            &Default::default(),
        )
        .unwrap();
        assert!(settings.enabled_providers.is_empty());
        assert_eq!(settings.orphan_cleanup_days, 5);
    }
}

#[test]
fn implicit_tiers_with_a_claude_login_keep_claude() {
    let temp = TempDir::new().unwrap();
    write_settings(temp.path(), "tiers: [sm, md, lg]\n");
    let enabled = migrate_enabled_providers(temp.path(), &["claude".to_string()])
        .unwrap()
        .unwrap();
    assert_eq!(enabled, vec!["claude"]);
}

#[test]
fn an_api_key_only_workspace_keeps_that_provider() {
    let temp = TempDir::new().unwrap();
    write_settings(temp.path(), "");
    let enabled = migrate_enabled_providers(temp.path(), &["openrouter".to_string()])
        .unwrap()
        .unwrap();
    assert_eq!(enabled, vec!["openrouter"]);
}

#[test]
fn enablement_is_recorded_once_and_never_re_derived_from_credentials() {
    let temp = TempDir::new().unwrap();
    write_settings(temp.path(), "tiers: [sm, md, lg]\n");
    let first = migrate_enabled_providers(temp.path(), &["claude".to_string()])
        .unwrap()
        .unwrap();
    assert_eq!(first, vec!["claude"]);

    let second = migrate_enabled_providers(temp.path(), &["ollama".to_string()]).unwrap();
    assert!(second.is_none(), "the migration must not run twice");
    assert_eq!(recorded(temp.path()).unwrap(), first);
}

#[test]
fn a_built_in_provider_leaves_enabled_providers_and_is_never_added() {
    let temp = TempDir::new().unwrap();
    write_settings(
        temp.path(),
        "enabledProviders:\n  - claude\n  - inference\n",
    );
    assert_eq!(
        retire_built_in_providers(temp.path()).unwrap(),
        vec!["inference"]
    );
    assert_eq!(recorded(temp.path()).unwrap(), vec!["claude"]);
    assert!(retire_built_in_providers(temp.path()).unwrap().is_empty());

    update_settings(
        temp.path(),
        UpdateSettings {
            enabled_providers: Some(vec!["claude".to_string(), "inference".to_string()]),
            ..Default::default()
        },
        &Default::default(),
    )
    .unwrap_err();
    assert_eq!(recorded(temp.path()).unwrap(), vec!["claude"]);
}

#[test]
fn removing_openrouter_while_calls_route_through_it_is_refused() {
    let temp = TempDir::new().unwrap();
    write_settings(
        temp.path(),
        r#"
enabledProviders:
  - claude
  - openrouter
tiers: [sm, md, lg]
tierDefaults:
  sm: claude
  md: claude
  lg: claude
routeCallsViaOpenRouter: true
"#,
    );

    update_settings(
        temp.path(),
        UpdateSettings {
            enabled_providers: Some(vec!["claude".to_string()]),
            ..Default::default()
        },
        &Default::default(),
    )
    .unwrap_err();

    let settings = update_settings(
        temp.path(),
        UpdateSettings {
            enabled_providers: Some(vec!["claude".to_string()]),
            route_calls_via_openrouter: Some(false),
            ..Default::default()
        },
        &Default::default(),
    )
    .unwrap();
    assert_eq!(settings.enabled_providers, vec!["claude"]);
}

#[test]
fn an_unknown_or_empty_provider_set_is_refused() {
    let temp = TempDir::new().unwrap();
    write_settings(
        temp.path(),
        "enabledProviders: [claude]\ntiers: [sm, md, lg]\n",
    );

    update_settings(
        temp.path(),
        UpdateSettings {
            enabled_providers: Some(vec!["claude".to_string(), "gemini".to_string()]),
            ..Default::default()
        },
        &Default::default(),
    )
    .unwrap_err();

    update_settings(
        temp.path(),
        UpdateSettings {
            enabled_providers: Some(Vec::new()),
            ..Default::default()
        },
        &Default::default(),
    )
    .unwrap_err();
}

use crate::allotment::{model_ref, AllotmentEntry};

fn enabled(keys: &[&str]) -> Vec<String> {
    keys.iter().map(|key| key.to_string()).collect()
}

fn migrate(dir: &std::path::Path, keys: &[&str]) -> Option<Vec<String>> {
    migrate_models(dir, &enabled(keys)).unwrap()
}

fn converted(dir: &std::path::Path) -> ModelsConfig {
    load_settings(dir).models.expect("models was written")
}

fn band(models: &ModelsConfig, id: &str) -> Vec<String> {
    models
        .expand(
            &[AllotmentEntry::Pool(id.into())],
            &crate::allotment::unplaced,
        )
        .unwrap()
        .candidates
        .iter()
        .map(|candidate| model_ref(&candidate.model))
        .collect()
}

#[test]
fn the_operators_grid_converts_with_shipped_cells_counted() {
    let temp = TempDir::new().unwrap();
    write_settings(
            temp.path(),
            "enabledProviders: [claude, codex, opencode-go]\n\
             tierDefaults: {sm: claude, md: opencode-go, lg: codex}\n\
             backends:\n  opencode-go:\n    md: {model: glm-5.3, options: {reasoningEffort: high}}\n",
        );
    let notes = migrate(temp.path(), &["claude", "codex", "opencode-go"]).unwrap();
    let models = converted(temp.path());
    models.validate().unwrap();
    assert_eq!(
        band(&models, "md"),
        [
            "claude/sonnet",
            "codex/gpt-5.6-terra",
            "opencode-go/glm-5.3"
        ]
    );
    assert_eq!(band(&models, "sm"), ["claude/haiku", "codex/gpt-5.6-luna"]);
    assert_eq!(band(&models, "lg"), ["claude/opus", "codex/gpt-5.6-sol"]);
    assert!(models
        .ladder
        .iter()
        .all(|rung| rung.model.backend != "openrouter"));
    assert_eq!(models.conversion_notes, notes);
    assert_eq!(models.default_models, [AllotmentEntry::Pool("md".into())]);
}

#[test]
fn the_conversion_writes_models_beside_the_grid_and_a_second_run_changes_nothing() {
    let temp = TempDir::new().unwrap();
    write_settings(
            temp.path(),
            "enabledProviders: [claude]\ntierDefaults: {sm: claude, md: claude, lg: claude}\ndecisionModel: claude/lg\n",
        );
    assert!(migrate(temp.path(), &["claude"]).is_some());
    let after_first = std::fs::read_to_string(get_settings_path(temp.path())).unwrap();
    assert!(after_first.contains("tierDefaults"), "{after_first}");
    assert!(
        after_first.contains("decisionModel: claude/lg"),
        "{after_first}"
    );
    assert!(after_first.contains("models:"), "{after_first}");
    let settings = load_settings(temp.path());

    assert_eq!(migrate(temp.path(), &["claude", "codex"]), None);
    let after_second = std::fs::read_to_string(get_settings_path(temp.path())).unwrap();
    assert_eq!(after_first, after_second);

    update_settings(
        temp.path(),
        UpdateSettings {
            bug_reports: Some(false),
            ..Default::default()
        },
        &Default::default(),
    )
    .unwrap();
    assert_eq!(converted(temp.path()), settings.models.unwrap());
    let saved = std::fs::read_to_string(get_settings_path(temp.path())).unwrap();
    assert!(!saved.contains("tierDefaults"), "{saved}");
    assert!(saved.contains("decisionModel: claude/opus"), "{saved}");
    assert!(!retire_tier_keys(temp.path()).unwrap());
}

#[test]
fn a_save_before_conversion_keeps_the_grid() {
    let temp = TempDir::new().unwrap();
    write_settings(
        temp.path(),
        "enabledProviders: [claude]\ntierDefaults: {sm: claude, md: claude, lg: claude}\n",
    );
    update_settings(
        temp.path(),
        UpdateSettings {
            bug_reports: Some(false),
            ..Default::default()
        },
        &Default::default(),
    )
    .unwrap();
    let saved = std::fs::read_to_string(get_settings_path(temp.path())).unwrap();
    assert!(saved.contains("tierDefaults"), "{saved}");
    assert!(retire_tier_keys(temp.path()).is_err());
}

#[test]
fn a_model_in_two_tiers_keeps_the_higher_cell() {
    let temp = TempDir::new().unwrap();
    write_settings(
            temp.path(),
            "backends:\n  claude:\n    sm: {model: haiku}\n    md: {model: sonnet, options: {reasoningEffort: low}}\n    lg: {model: sonnet, options: {reasoningEffort: xhigh}}\n",
        );
    migrate(temp.path(), &["claude"]).unwrap();
    let models = converted(temp.path());
    assert_eq!(band(&models, "lg"), ["claude/sonnet"]);
    assert!(band(&models, "md").is_empty());
}

#[test]
fn stored_rung_efforts_load_and_are_retired_from_the_file() {
    let temp = TempDir::new().unwrap();
    write_settings(
            temp.path(),
            "models:\n  pools:\n  - id: lg\n    description: large\n    band: {min: 0.5}\n  ladder:\n  - model: claude/opus\n    level: 0.8\n    effort: 0.9\n    options: {fastMode: true}\n  - model: codex/gpt-6-astra\n    level: 0.7\n    effortLevel: high\n  - model: claude/haiku\n    level: 0.1\n  defaultModels: [lg]\n",
        );
    let before = converted(temp.path());
    assert_eq!(before.ladder.len(), 3);

    assert!(retire_rung_efforts(temp.path()).unwrap());
    let written = std::fs::read_to_string(get_settings_path(temp.path())).unwrap();
    assert!(!written.contains("effort"), "{written}");
    assert!(written.contains("fastMode: true"), "{written}");
    assert_eq!(converted(temp.path()), before);

    assert!(!retire_rung_efforts(temp.path()).unwrap());
    assert_eq!(
        std::fs::read_to_string(get_settings_path(temp.path())).unwrap(),
        written
    );
}

#[test]
fn stored_ladder_levels_become_bands_with_every_model_kept() {
    let temp = TempDir::new().unwrap();
    let entries = [
        ("claude/haiku", 0.13, false),
        ("codex/gpt-6-luna", 0.13, true),
        ("openrouter/~deepseek/deepseek-flash-latest", 0.13, false),
        ("ollama/qwen3.8:27b-mlx", 0.13, false),
        ("custom:acc_e0880682/dsv4-flash", 0.13, false),
        ("claude/sonnet", 0.38, false),
        ("codex/gpt-6.1-terra", 0.38, true),
        ("openrouter/anthropic/claude-haiku-5.5", 0.38, false),
        ("ollama/qwen3.8:latest", 0.38, false),
        ("claude/opus", 0.63, false),
        ("codex/gpt-6.1-sol", 0.63, true),
        ("openrouter/meta/muse-spark-open", 0.63, false),
        ("openrouter/moonshotai/kimi-k3", 0.63, false),
        ("claude/fable", 0.88, false),
        ("codex/gpt-6-astra", 0.88, true),
        ("claude/bare-number", 0.5, false),
    ];
    let mut yaml = String::from(
            "enabledProviders: [claude, codex]\nmodels:\n  pools:\n  - id: sm\n    description: small\n    band:\n      min: 0.0\n  - id: md\n    description: medium\n    band:\n      min: 0.25\n  - id: lg\n    description: large\n    band:\n      min: 0.5\n  - id: xl\n    description: The hardest work, above lg.\n    band:\n      min: 0.75\n  ladder:\n",
        );
    for (model, level, fast) in entries {
        if model == "claude/bare-number" {
            yaml.push_str(&format!("  - model: {model}\n    level: {level}\n"));
            continue;
        }
        yaml.push_str(&format!(
                "  - model: {model}\n    level:\n      value: {level}\n      source: seeded\n      from: converted from a tier\n"
            ));
        if fast {
            yaml.push_str("    options:\n      fastMode: false\n");
        }
    }
    yaml.push_str("  - model: claude/unplaced\n  defaultModels:\n  - md\n");
    write_settings(temp.path(), &yaml);
    let before = converted(temp.path());

    assert!(retire_ladder_levels(temp.path()).unwrap());
    let written = std::fs::read_to_string(get_settings_path(temp.path())).unwrap();
    assert!(!written.contains("level"), "{written}");
    assert!(!written.contains("min:"), "{written}");
    assert!(written.contains("enabledProviders"), "{written}");
    assert_eq!(written.matches("fastMode: false").count(), 4, "{written}");
    let models = converted(temp.path());
    assert_eq!(models, before);
    models.validate().unwrap();
    let pools: Vec<(&str, &str)> = models
        .pools
        .iter()
        .map(|pool| (pool.id.as_str(), pool.label()))
        .collect();
    assert_eq!(
        pools,
        [
            ("xl", "XL"),
            ("lg", "Large"),
            ("md", "Medium"),
            ("sm", "Small")
        ]
    );
    assert_eq!(models.ladder.len(), entries.len() + 1);
    for (model, level, fast) in entries {
        let rung = models
            .rung(&crate::allotment::parse_model_ref(model).unwrap())
            .unwrap();
        let expected = match level {
            l if l >= 0.75 => "xl",
            l if l >= 0.5 => "lg",
            l if l >= 0.25 => "md",
            _ => "sm",
        };
        assert_eq!(rung.band.as_deref(), Some(expected), "{model}");
        assert_eq!(rung.options.contains_key("fastMode"), fast, "{model}");
    }
    assert_eq!(
        models
            .rung(&crate::allotment::parse_model_ref("claude/unplaced").unwrap())
            .unwrap()
            .band,
        None
    );
    assert_eq!(band(&models, "lg").len(), 5);
    let archive = std::fs::read_to_string(temp.path().join(RETIRED_LEVELS_FILE)).unwrap();
    assert!(archive.contains("min: 0.75"), "{archive}");
    assert!(archive.contains("value: 0.88"), "{archive}");

    assert!(!retire_ladder_levels(temp.path()).unwrap());
    assert_eq!(
        std::fs::read_to_string(get_settings_path(temp.path())).unwrap(),
        written
    );
}

#[test]
fn an_update_naming_an_unknown_pool_is_refused() {
    let temp = TempDir::new().unwrap();
    migrate(temp.path(), &["claude"]);
    let mut models = converted(temp.path());
    models.default_models = vec![AllotmentEntry::Pool("xl".into())];
    update_settings(
        temp.path(),
        UpdateSettings {
            models: Some(models),
            ..Default::default()
        },
        &Default::default(),
    )
    .unwrap_err();
}

#[test]
fn removing_a_provider_takes_it_off_the_ladder_and_out_of_its_pools() {
    let temp = TempDir::new().unwrap();
    write_settings(
            temp.path(),
            "enabledProviders: [claude, codex]\ntiers: [sm, md, lg, myth]\n\
             backends:\n  claude:\n    sm: {model: haiku}\n    md: {model: sonnet}\n    lg: {model: opus}\n    myth: {model: fable}\n  codex:\n    myth: {model: gpt-5.6-sol}\n",
        );
    migrate(temp.path(), &["claude", "codex"]);
    let settings = update_settings(
        temp.path(),
        UpdateSettings {
            enabled_providers: Some(enabled(&["claude"])),
            ..Default::default()
        },
        &Default::default(),
    )
    .unwrap();
    let models = settings.models.unwrap();
    assert!(models
        .ladder
        .iter()
        .all(|rung| rung.model.backend != "codex"));
    assert_eq!(band(&models, "myth"), ["claude/fable"]);
    assert_eq!(converted(temp.path()), models);
}

fn set_enabled(dir: &std::path::Path, keys: &[&str]) -> ModelsConfig {
    update_settings(
        dir,
        UpdateSettings {
            enabled_providers: Some(enabled(keys)),
            ..Default::default()
        },
        &Default::default(),
    )
    .unwrap()
    .models
    .unwrap()
}

#[test]
fn adding_a_provider_places_its_shipped_cells_on_the_ladder() {
    let temp = TempDir::new().unwrap();
    write_settings(temp.path(), "enabledProviders: [codex]\n");
    migrate(temp.path(), &[]);
    assert!(converted(temp.path()).ladder.is_empty());

    let models = set_enabled(temp.path(), &["codex", "claude"]);
    models.validate().unwrap();
    assert_eq!(band(&models, "lg"), ["claude/opus"]);
    assert_eq!(band(&models, "md"), ["claude/sonnet"]);
    assert_eq!(band(&models, "sm"), ["claude/haiku"]);
    assert!(models
        .ladder
        .iter()
        .all(|rung| rung.model.backend != "codex"));
    assert_eq!(converted(temp.path()), models);

    let removed = set_enabled(temp.path(), &["codex"]);
    assert!(removed.ladder.is_empty());
    let again = set_enabled(temp.path(), &["codex", "claude"]);
    assert_eq!(band(&again, "lg"), ["claude/opus"]);

    let agy = set_enabled(temp.path(), &["codex", "claude", "agy"]);
    assert_eq!(band(&agy, "lg"), ["agy/gemini-4-carbon", "claude/opus"]);
}

#[test]
fn adding_a_provider_never_moves_what_the_user_placed() {
    let temp = TempDir::new().unwrap();
    write_settings(
            temp.path(),
            "enabledProviders: [codex]\nmodels:\n  pools:\n    - {id: lg, band: true}\n    - {id: md, band: true}\n    - {id: sm, band: true}\n  ladder:\n    - {model: claude/opus, band: md}\n",
        );
    let models = set_enabled(temp.path(), &["codex", "claude"]);
    assert_eq!(band(&models, "md"), ["claude/opus"]);
    assert!(band(&models, "lg").is_empty());
    assert_eq!(models.ladder.len(), 1);

    let mut ladder = ModelsConfig {
        pools: models.pools.clone(),
        ladder: vec![crate::allotment::Rung {
            model: crate::allotment::parse_model_ref("codex/gpt-5.6-sol").unwrap(),
            band: Some("sm".into()),
            options: Default::default(),
        }],
        ..ModelsConfig::default()
    };
    let grid = load_settings_file(temp.path()).unwrap().legacy_grid();
    assert!(ladder.place_provider(&grid.as_tiers(), "codex").is_empty());
    assert_eq!(band(&ladder, "sm"), ["codex/gpt-5.6-sol"]);
}
