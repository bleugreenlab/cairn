use cairn_config::settings::{self, ProviderNames};
use cairn_core::internal::orchestrator::settings::provider_enablement::*;
use serde_json::json;

const SETTINGS: &str = r#"
enabledProviders: [claude, openrouter]
routeCallsViaOpenRouter: true
decisionModel: pinned
imageModel: openrouter/image
speechModel: openrouter/voice
embeddingModel: openrouter/embed
models:
  pools:
    - {id: md, band: true}
    - {id: pinned, members: [openrouter/another]}
  ladder:
    - {model: claude/sonnet, band: md}
    - {model: openrouter/example, band: md}
tiers: [md]
backends:
  codex:
    md: {model: custom-grid-model}
"#;

fn snapshot(config_dir: &std::path::Path) -> ProviderEnablementSnapshot {
    let (file, revision) = settings::load_settings_file_with_revision(config_dir).unwrap();
    ProviderEnablementSnapshot {
        settings: file.to_settings(),
        file,
        revision,
        accounts: Default::default(),
    }
}

#[test]
fn preview_reports_exact_order_and_membership_saved_by_the_writer() {
    let dir = tempfile::tempdir().unwrap();
    let path = settings::get_settings_path(dir.path());
    std::fs::write(&path, SETTINGS).unwrap();
    let before = snapshot(dir.path());
    let intent = serde_json::from_value(json!({
        "enabledProviders": ["claude", "codex"],
        "routeCallsViaOpenRouter": false,
    }))
    .unwrap();
    let (preview, input) = before.candidate(&intent).unwrap();
    assert_eq!(
        preview.before["models"]["ladder"],
        json!(["claude/sonnet", "openrouter/example"])
    );
    assert_eq!(
        preview.before["models"]["pools"]["pinned"],
        json!(["openrouter/another"])
    );
    assert_eq!(preview.after["models"]["pools"]["pinned"], json!([]));
    assert_eq!(preview.after["routeCallsViaOpenRouter"], json!(false));
    assert!(preview.after["models"]["ladder"]
        .as_array()
        .unwrap()
        .contains(&json!("codex/custom-grid-model")));
    let notes = preview.consequences.join("\n");
    for text in [
        "Placed from the legacy model grid: codex/custom-grid-model",
        "codex: enabled, no account yet. Model discovery runs after saving.",
        "decisionModel: pinned",
        "imageModel: openrouter/image",
        "speechModel: openrouter/voice",
        "embeddingModel: openrouter/embed",
    ] {
        assert!(notes.contains(text), "{notes}");
    }
    assert_eq!(
        before.digest().unwrap(),
        snapshot(dir.path()).digest().unwrap()
    );
    let changed_grid = SETTINGS.replace("custom-grid-model", "incoming-grid-model");
    std::fs::write(&path, changed_grid).unwrap();
    assert_ne!(preview.digest, snapshot(dir.path()).digest().unwrap());
    assert!(
        settings::update_settings(dir.path(), input.clone(), &ProviderNames::default()).is_err()
    );
    std::fs::write(&path, SETTINGS).unwrap();
    settings::update_settings(dir.path(), input, &ProviderNames::default()).unwrap();
    assert_eq!(preview.after, effect_values(&snapshot(dir.path()).settings));
}

#[test]
fn refuses_invalid_provider_and_routing_intents_in_preview() {
    let dir = tempfile::tempdir().unwrap();
    let path = settings::get_settings_path(dir.path());
    std::fs::write(&path, SETTINGS).unwrap();
    let before = snapshot(dir.path());
    for (value, expected) in [
        (json!({"enabledProviders": []}), "at least one provider"),
        (
            json!({"enabledProviders": ["claude"]}),
            "Turn that off in the same change",
        ),
        (
            json!({"enabledProviders": ["claude", "openrouter", "inference"]}),
            "is built in",
        ),
        (
            json!({"enabledProviders": ["claude", "openrouter", "unknown"]}),
            "Unknown provider",
        ),
        (
            json!({"enabledProviders": ["claude", "openrouter", "custom:missing"]}),
            "No workspace account",
        ),
        (
            json!({"enabledProviders": ["claude", "openrouter"], "routeCallsViaOpenRouter": false}),
            "only be set to false",
        ),
    ] {
        let intent = serde_json::from_value(value).unwrap();
        let error = before
            .candidate(&intent)
            .err()
            .expect("preview must refuse");
        assert!(error.contains(expected), "{error}");
    }
    let with_custom = SETTINGS.replace(
        "[claude, openrouter]",
        "[claude, openrouter, 'custom:present']",
    );
    std::fs::write(&path, with_custom).unwrap();
    let intent =
        serde_json::from_value(json!({"enabledProviders": ["claude", "openrouter"]})).unwrap();
    assert!(snapshot(dir.path())
        .candidate(&intent)
        .err()
        .unwrap()
        .contains("custom-provider account lifecycle"));
}
