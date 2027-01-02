use super::*;
use std::path::{Path, PathBuf};

fn workspace() -> crate::settings::LegacyGrid {
    crate::settings::SettingsFile::default().legacy_grid()
}

fn installed() -> Vec<String> {
    vec!["claude".to_string(), "codex".to_string()]
}

fn lg_of(models: &crate::allotment::ModelsConfig) -> Vec<String> {
    models
        .expand(
            &[crate::allotment::AllotmentEntry::Pool("lg".into())],
            &crate::allotment::unplaced,
        )
        .unwrap()
        .candidates
        .iter()
        .map(|candidate| crate::allotment::model_ref(&candidate.model))
        .collect()
}

fn write_project_config(project_path: &Path, content: &str) -> PathBuf {
    let path = crate::project_source::live_config_path(project_path);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, content).unwrap();
    path
}

#[test]
fn a_project_cell_override_becomes_an_overlay_that_replaces_the_cell() {
    let file: ProjectSettingsFile = serde_yaml::from_str(
        "backends:\n  codex:\n    lg: {model: gpt-5.5, options: {reasoningEffort: high}}\n",
    )
    .unwrap();
    let (overlay, _) = convert_project_tiers(&file, &workspace(), &installed()).unwrap();
    let mut effective = crate::settings::convert_settings_tiers(
        &crate::settings::SettingsFile::default(),
        &installed(),
    )
    .models;
    effective.overlay(&overlay);
    assert_eq!(lg_of(&effective), ["claude/opus", "codex/gpt-5.5"]);
    assert!(overlay.pools.is_empty());
    assert_eq!(overlay.default_models, None);
}

#[test]
fn a_project_that_overrides_nothing_converts_to_nothing() {
    let file: ProjectSettingsFile = serde_yaml::from_str("defaultBranch: main\n").unwrap();
    assert!(convert_project_tiers(&file, &workspace(), &installed()).is_none());
    let file: ProjectSettingsFile = serde_yaml::from_str("activeBackend: codex\n").unwrap();
    let (overlay, notes) = convert_project_tiers(&file, &workspace(), &installed()).unwrap();
    assert!(overlay.is_empty(), "{overlay:?}");
    assert!(
        notes
            .iter()
            .any(|note| note.starts_with("lg defaulted to codex")),
        "{notes:?}"
    );
}

#[test]
fn a_project_save_keeps_its_retired_tier_keys() {
    let temp = TempDir::new().unwrap();
    let path = write_project_config(
        temp.path(),
        "# project\ndefaultBranch: main\ntierDefaults: {lg: codex}\nbackends:\n  codex:\n    lg: {model: gpt-5.5}\n",
    );
    mutate_project_settings(
        &ProjectConfigSource::InTree {
            checkout: temp.path(),
        },
        |settings| {
            settings.default_branch = Some("develop".to_string());
            Ok(())
        },
    )
    .unwrap();
    let written = std::fs::read_to_string(&path).unwrap();
    assert!(written.contains("defaultBranch: develop"), "{written}");
    assert!(written.contains("tierDefaults: {lg: codex}"), "{written}");
    assert!(written.contains("model: gpt-5.5"), "{written}");
    assert!(!written.contains("models:"), "{written}");
    let file = load_project_settings_read_only(&ProjectConfigSource::InTree {
        checkout: temp.path(),
    });
    assert!(file.has_tier_grid());
    assert!(convert_project_tiers(&file, &workspace(), &installed()).is_some());
}
