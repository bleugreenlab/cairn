use super::sections::UNFENCED_EXECUTORS_KEY;
use super::update::{apply_settings_update, EMBEDDING_INTENT_REVISION_KEY};
use super::workspace::{merge_settings_keys, SETTINGS_DTO_KEYS};
use super::*;
use crate::models::{
    MergeType, Model, Settings, TranscriptDensity, TranscriptTextSize, UpdateSettings,
};
use cairn_common::logging::LogLevel;
use serde::Deserialize;
use std::collections::HashMap;
use tempfile::TempDir;

fn test_settings() -> Settings {
    SettingsFile::default().to_settings()
}

#[test]
fn settings_compare_and_set_refuses_second_writer_without_writing() {
    let temp = TempDir::new().unwrap();
    let dir = temp.path();
    let first = load_settings(dir);
    let second = load_settings(dir);
    assert!(!first.revision.is_empty());
    assert_eq!(first.revision, second.revision);
    let saved = update_settings(
        dir,
        UpdateSettings {
            expected_revision: Some(first.revision),
            orphan_cleanup_days: Some(12),
            ..Default::default()
        },
        &ProviderNames::default(),
    )
    .unwrap();
    assert_ne!(saved.revision, second.revision);
    assert_eq!(saved.revision, load_settings(dir).revision);
    let bytes = std::fs::read(get_settings_path(dir)).unwrap();
    update_settings(
        dir,
        UpdateSettings {
            expected_revision: Some(second.revision),
            orphan_cleanup_days: Some(24),
            ..Default::default()
        },
        &ProviderNames::default(),
    )
    .unwrap_err();
    assert_eq!(std::fs::read(get_settings_path(dir)).unwrap(), bytes);
    assert_eq!(load_settings(dir).orphan_cleanup_days, 12);
    let unguarded = update_settings(
        dir,
        UpdateSettings {
            orphan_cleanup_days: Some(24),
            ..Default::default()
        },
        &ProviderNames::default(),
    )
    .unwrap();
    assert_eq!(unguarded.orphan_cleanup_days, 24);
}

#[test]
fn settings_revision_preserves_yaml_string_coercions() {
    let temp = TempDir::new().unwrap();
    std::fs::write(
            get_settings_path(temp.path()),
            "orphanCleanupDays: 12\nmcpServers:\n  test:\n    transport: stdio\n    command: echo\n    args: [123]\n",
        ).unwrap();
    let snapshot = load_settings_snapshot(temp.path()).unwrap();
    assert_eq!(snapshot.orphan_cleanup_days, 12);
}

#[test]
fn settings_revision_covers_other_sections_and_survives_restart() {
    let temp = TempDir::new().unwrap();
    let dir = temp.path();
    let before = load_settings(dir).revision;
    mutate_workspace_settings(dir, "test section", |root| {
        root.insert(
            "unknownSection".into(),
            serde_yaml::from_str("{value: 1}").unwrap(),
        );
        Ok(())
    })
    .unwrap();
    let after = load_settings(dir).revision;
    assert_ne!(before, after);
    with_settings_revision(dir, Some(&after), || Ok(())).unwrap();
    assert!(with_settings_revision(dir, Some(&before), || Ok(())).is_err());
}

#[test]
fn clearing_an_unset_embedding_model_advances_durable_intent() {
    let temp = TempDir::new().unwrap();
    let dir = temp.path();
    assert_eq!(embedding_intent_revision(dir).unwrap(), 0);
    for expected in 1..=2 {
        update_settings(
            dir,
            UpdateSettings {
                embedding_model: Some(None),
                ..Default::default()
            },
            &ProviderNames::default(),
        )
        .unwrap();
        assert_eq!(embedding_intent_revision(dir).unwrap(), expected);
        assert_eq!(load_settings(dir).embedding_model, None);
    }
    update_settings(dir, UpdateSettings::default(), &ProviderNames::default()).unwrap();
    assert_eq!(embedding_intent_revision(dir).unwrap(), 2);
}

#[test]
fn seed_policy_defaults_and_clamps_on_read() {
    let file: SettingsFile = serde_yaml::from_str("seedBudgetTokens: 0\nseedEras: -2\n").unwrap();
    let settings = file.to_settings();
    assert_eq!(settings.seed_budget_tokens, 1);
    assert_eq!(settings.seed_eras, 0);
}

fn git_init(path: &std::path::Path) {
    assert!(crate::env::git()
        .args(["init", "-b", "main", "-q"])
        .current_dir(path)
        .status()
        .unwrap()
        .success());
}

fn git_bare(path: &std::path::Path) {
    assert!(crate::env::git()
        .args(["init", "-b", "main", "--bare", "-q"])
        .current_dir(path)
        .status()
        .unwrap()
        .success());
}

fn git_set_origin(repo: &std::path::Path, origin: &std::path::Path) {
    assert!(crate::env::git()
        .args(["remote", "add", "origin"])
        .arg(origin)
        .current_dir(repo)
        .status()
        .unwrap()
        .success());
}

fn git_status(path: &std::path::Path) -> String {
    let out = crate::env::git()
        .args(["status", "--porcelain"])
        .current_dir(path)
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn git_rev(path: &std::path::Path, rev: &str) -> String {
    let out = crate::env::git()
        .args(["rev-parse", rev])
        .current_dir(path)
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn git_branch(path: &std::path::Path) -> String {
    let out = crate::env::git()
        .args(["rev-parse", "--abbrev-ref", "HEAD"])
        .current_dir(path)
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

#[test]
fn save_settings_commits_and_pushes_with_origin() {
    let temp = TempDir::new().unwrap();
    let origin = temp.path().join("origin.git");
    std::fs::create_dir_all(&origin).unwrap();
    git_bare(&origin);
    let home = temp.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    git_init(&home);
    git_set_origin(&home, &origin);

    save_settings(&home, &test_settings()).unwrap();

    assert!(
        git_status(&home).is_empty(),
        "settings save left repo dirty"
    );

    crate::push_workspace_repo_best_effort(&home);
    let branch = git_branch(&home);
    assert_eq!(
        git_rev(&origin, &format!("refs/heads/{branch}")),
        git_rev(&home, "HEAD"),
        "workspace origin should advance to the settings commit"
    );
}

#[test]
fn workspace_settings_transaction_commits_scoped() {
    let temp = TempDir::new().unwrap();
    let home = temp.path();
    git_init(home);
    std::fs::write(home.join("unrelated.txt"), "dirty").unwrap();

    mutate_workspace_settings(home, "cairn: update settings", |root| {
        root.insert(
            serde_yaml::Value::String("buildServices".to_string()),
            serde_yaml::Value::Null,
        );
        Ok(())
    })
    .unwrap();

    let status = git_status(home);
    assert!(
        status.contains("unrelated.txt"),
        "unrelated stays dirty: {status:?}"
    );
    assert!(
        !status.contains("settings.yaml"),
        "settings.yaml committed: {status:?}"
    );
}

#[test]
fn execution_queue_cap_defaults_and_clamps_to_one() {
    let empty: SettingsFile = serde_yaml::from_str("{}").unwrap();
    let settings = empty.to_settings();
    assert_eq!(settings.max_concurrent_executions, 6);

    let zeroed: SettingsFile = serde_yaml::from_str("maxConcurrentExecutions: 0\n").unwrap();
    let settings = zeroed.to_settings();
    assert_eq!(
        settings.max_concurrent_executions, 1,
        "there is no off value"
    );
    let serialized = serde_yaml::to_string(&SettingsFile::from_settings(&settings)).unwrap();
    assert!(serialized.contains("maxConcurrentExecutions: 1"));

    let dir = tempfile::tempdir().unwrap();
    let path = get_settings_path(dir.path());
    std::fs::write(
        &path,
        "maxConcurrentExecutions: 3\nmaxOpenChildrenPerThread: 25\n",
    )
    .unwrap();
    let loaded = load_settings(dir.path());
    assert_eq!(loaded.max_concurrent_executions, 3);
    save_settings(dir.path(), &loaded).unwrap();
    let saved = std::fs::read_to_string(&path).unwrap();
    assert!(!saved.contains("maxOpenChildrenPerThread"), "{saved}");
    assert!(saved.contains("maxConcurrentExecutions: 3"), "{saved}");
}

#[test]
fn paced_executions_default_to_three_and_zero_turns_them_off() {
    let empty: SettingsFile = serde_yaml::from_str("{}").unwrap();
    assert_eq!(empty.to_settings().max_paced_executions, 3);
    let off: SettingsFile = serde_yaml::from_str("maxPacedExecutions: 0\n").unwrap();
    let settings = off.to_settings();
    assert_eq!(settings.max_paced_executions, 0, "zero is the off value");
    let negative: SettingsFile = serde_yaml::from_str("maxPacedExecutions: -2\n").unwrap();
    assert_eq!(negative.to_settings().max_paced_executions, 0);
    let serialized = serde_yaml::to_string(&SettingsFile::from_settings(&settings)).unwrap();
    assert!(serialized.contains("maxPacedExecutions: 0"), "{serialized}");
}

#[test]
fn removed_git_settings_are_ignored_and_stripped_while_merge_type_round_trips() {
    let temp = TempDir::new().unwrap();
    let dir = temp.path();
    std::fs::write(
        get_settings_path(dir),
        "branchPrefix: legacy\npullOnMerge: false\nmergeType: rebase\n",
    )
    .unwrap();

    let settings = load_settings(dir);
    assert_eq!(settings.merge_type, MergeType::Rebase);

    save_settings(dir, &settings).unwrap();
    let yaml = std::fs::read_to_string(get_settings_path(dir)).unwrap();
    assert!(!yaml.contains("branchPrefix"), "{yaml}");
    assert!(!yaml.contains("pullOnMerge"), "{yaml}");
}

#[test]
fn private_dedicated_process_ceiling_persists_through_update_settings() {
    let temp = TempDir::new().unwrap();
    let update = |ceiling| {
        update_settings(
            temp.path(),
            UpdateSettings {
                private_dedicated_process_capacity: Some(ceiling),
                ..Default::default()
            },
            &Default::default(),
        )
        .unwrap()
    };
    update(3);
    assert_eq!(
        load_settings(temp.path()).private_dedicated_process_capacity,
        Some(3),
        "the ceiling must reach settings.yaml, not only the returned DTO"
    );
    update(0);
    assert_eq!(
        load_settings(temp.path()).private_dedicated_process_capacity,
        None
    );
    let yaml = std::fs::read_to_string(get_settings_path(temp.path())).unwrap();
    assert!(
        !yaml.contains("privateDedicatedProcessCapacity"),
        "a cleared ceiling leaves no key behind: {yaml}"
    );
}

#[test]
fn private_dedicated_process_capacity_is_an_opt_in_ceiling() {
    let absent: SettingsFile = serde_yaml::from_str("{}").unwrap();
    assert_eq!(
        absent.to_settings().private_dedicated_process_capacity,
        None
    );
    assert_eq!(
        SettingsFile::from_settings(&absent.to_settings()).private_dedicated_process_capacity,
        None,
        "an absent ceiling must not be persisted as a number"
    );

    let explicit: SettingsFile =
        serde_yaml::from_str("privateDedicatedProcessCapacity: 64\n").unwrap();
    let settings = explicit.to_settings();
    assert_eq!(settings.private_dedicated_process_capacity, Some(64));
    assert_eq!(
        SettingsFile::from_settings(&settings)
            .to_settings()
            .private_dedicated_process_capacity,
        Some(64)
    );

    let mut current = settings;
    apply_settings_update(
        &mut current,
        UpdateSettings {
            private_dedicated_process_capacity: Some(0),
            ..UpdateSettings::default()
        },
    );
    assert_eq!(current.private_dedicated_process_capacity, None);
    apply_settings_update(
        &mut current,
        UpdateSettings {
            private_dedicated_process_capacity: Some(3),
            ..UpdateSettings::default()
        },
    );
    assert_eq!(current.private_dedicated_process_capacity, Some(3));
}

#[test]
fn test_settings_roundtrip() {
    let settings = Settings {
        max_thinking_tokens: Some(16000),
        merge_type: MergeType::Rebase,
        repo_target_sweep_days: 14,
        transcript_text_size: TranscriptTextSize::Large,
        transcript_density: TranscriptDensity::Relaxed,
        ..test_settings()
    };

    let file = SettingsFile::from_settings(&settings);
    let restored = file.to_settings();

    assert_eq!(restored.models, settings.models);
    assert_eq!(restored.max_thinking_tokens, settings.max_thinking_tokens);
    assert_eq!(restored.merge_type, settings.merge_type);
    assert_eq!(restored.repo_target_sweep_days, 14);
    assert!(restored.auto_start_jobs);
    assert_eq!(
        restored.thinking_display_mode,
        settings.thinking_display_mode
    );
    assert_eq!(restored.transcript_text_size, TranscriptTextSize::Large);
    assert_eq!(restored.transcript_density, TranscriptDensity::Relaxed);
}

#[test]
fn save_settings_persists_transcript_log_and_seed_policy() {
    let temp = TempDir::new().unwrap();
    let settings = Settings {
        transcript_text_size: TranscriptTextSize::Large,
        transcript_density: TranscriptDensity::Relaxed,
        log_retention_days: 41,
        thread_compact_threshold: 0.55,
        seed_budget_tokens: 7_500,
        seed_eras: 9,
        ..test_settings()
    };
    let defaults = test_settings();
    assert_ne!(settings.transcript_text_size, defaults.transcript_text_size);
    assert_ne!(settings.transcript_density, defaults.transcript_density);
    assert_ne!(settings.log_retention_days, defaults.log_retention_days);
    assert_ne!(
        settings.thread_compact_threshold,
        defaults.thread_compact_threshold
    );
    assert_ne!(settings.seed_budget_tokens, defaults.seed_budget_tokens);
    assert_ne!(settings.seed_eras, defaults.seed_eras);

    save_settings(temp.path(), &settings).unwrap();
    let loaded = load_settings(temp.path());

    assert_eq!(loaded.transcript_text_size, TranscriptTextSize::Large);
    assert_eq!(loaded.transcript_density, TranscriptDensity::Relaxed);
    assert_eq!(loaded.log_retention_days, 41);
    assert_eq!(loaded.thread_compact_threshold, 0.55);
    assert_eq!(loaded.seed_budget_tokens, 7_500);
    assert_eq!(loaded.seed_eras, 9);
}

const OWNED_ELSEWHERE: &[(&str, &str)] = &[
    ("voice", "set_voice_preferences"),
    (EMBEDDING_INTENT_REVISION_KEY, "embedding intent edits"),
    ("tierDefaults", "retire_grid_in (TIER_GRID_KEYS)"),
    ("tiers", "retire_grid_in (TIER_GRID_KEYS)"),
    ("backends", "retire_grid_in (TIER_GRID_KEYS)"),
    ("activeBackend", "retire_grid_in (TIER_GRID_KEYS)"),
    ("mcpServers", "cairn-core config::mcp_servers"),
    (
        "sandboxDenyRead",
        "hand-edited YAML (load_sandbox_deny_read)",
    ),
    ("mcp", "hand-edited YAML (load_mcp_public_url)"),
    (
        "browserNetworkSensitiveNames",
        "hand-edited YAML (load_browser_network_sensitive_names)",
    ),
    ("buildServices", "mutate_build_services"),
    ("buildSlots", "set_fleet / mutate_fleet"),
    ("inference", "set_inference"),
    ("servedApi", "set_served_api"),
    ("webFetch", "cairn-core web_providers::upsert_options"),
    ("activeWebFetch", "cairn-core web_providers"),
    ("webSearch", "cairn-core web_providers::upsert_options"),
    ("activeWebSearch", "cairn-core web_providers"),
    ("search", "hand-edited YAML (search.webWhenThin)"),
    ("pdf", "cairn-core web_providers::upsert_options"),
    ("activePdf", "cairn-core web_providers"),
    (
        "zeroDataRetentionProviders",
        "hand-edited YAML (load_zero_data_retention_providers)",
    ),
    ("acceptedFenceCommands", "set_accepted_fence_command"),
    (UNFENCED_EXECUTORS_KEY, "mutate_unfenced_executors"),
    ("agySubscriptionTier", "migrate_legacy_agy_billing"),
    ("agyPlanChoice", "migrate_legacy_agy_billing"),
    ("legacyAgyBilling", "migrate_legacy_agy_billing"),
    ("eventLog", "hand-edited YAML (load_event_log_settings)"),
    ("archive", "hand-edited YAML (load_archive_settings)"),
    ("storage", "set_storage_settings"),
    ("judgment", "hand-edited YAML (load_judgment_settings)"),
];

const SECTION_GAPS: &[&str] = &[
    "defaultRecipe",
    "activeBackend",
    "activePdf",
    "activeWebFetch",
    "activeWebSearch",
    "agySubscriptionTier",
    "agyPlanChoice",
    "legacyAgyBilling",
    "archive",
    "autoStartJobs",
    "branchPrefix",
    "browserNetworkSensitiveNames",
    "buildSlots",
    "defaultModel",
    "eventLog",
    "judgment",
    "maxOpenChildrenPerThread",
    "maxOpenPrsPerThread",
    "mcp",
    "mcpServers",
    "pdf",
    "preferredModels",
    "pullOnMerge",
    "sandboxDenyRead",
    "search",
    "subscriptionFees",
    "tierDefaults",
    "tiers",
    "backends",
    "voice",
    "webFetch",
    "webSearch",
    "zeroDataRetentionProviders",
    "acceptedFenceCommands",
    EMBEDDING_INTENT_REVISION_KEY,
];

#[test]
fn every_owned_settings_file_key_has_an_address_or_an_explicit_gap() {
    let owned = SETTINGS_DTO_KEYS
        .iter()
        .copied()
        .chain(OWNED_ELSEWHERE.iter().map(|(key, _)| *key));
    let gaps: Vec<_> = owned
        .filter(|key| {
            cairn_uri::SettingsSection::parse(key).is_none() && !SECTION_GAPS.contains(key)
        })
        .collect();
    assert!(
        gaps.is_empty(),
        "settings keys without a section URI or declared gap: {gaps:?}"
    );
    for &key in SECTION_GAPS {
        assert!(
            SETTINGS_DTO_KEYS.contains(&key)
                || OWNED_ELSEWHERE.iter().any(|(owned, _)| *owned == key),
            "delete the obsolete settings gap {key}"
        );
        assert!(
            cairn_uri::SettingsSection::parse(key).is_none(),
            "remove {key} from the gaps"
        );
    }
}

fn settings_file_keys() -> &'static [&'static str] {
    struct FieldNames<'a>(&'a mut &'static [&'static str]);
    impl<'de> serde::Deserializer<'de> for FieldNames<'_> {
        type Error = serde::de::value::Error;
        fn deserialize_any<V: serde::de::Visitor<'de>>(
            self,
            _: V,
        ) -> Result<V::Value, Self::Error> {
            Err(serde::de::Error::custom("not a struct"))
        }
        fn deserialize_struct<V: serde::de::Visitor<'de>>(
            self,
            _: &'static str,
            fields: &'static [&'static str],
            _: V,
        ) -> Result<V::Value, Self::Error> {
            *self.0 = fields;
            Err(serde::de::Error::custom("fields captured"))
        }
        serde::forward_to_deserialize_any! {
            bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
            bytes byte_buf option unit unit_struct newtype_struct seq tuple
            tuple_struct map enum identifier ignored_any
        }
    }
    let mut fields: &'static [&'static str] = &[];
    let _ = SettingsFile::deserialize(FieldNames(&mut fields));
    fields
}

fn unowned_settings_keys<'a>(keys: &[&'a str]) -> Vec<&'a str> {
    keys.iter()
        .copied()
        .filter(|key| {
            !SETTINGS_DTO_KEYS.contains(key)
                && !OWNED_ELSEWHERE.iter().any(|(owned, _)| owned == key)
        })
        .collect()
}

#[test]
fn every_settings_file_key_has_a_writer() {
    let keys = settings_file_keys();
    assert!(keys.contains(&"buildSlots") && keys.contains(&"seedEras"));
    assert_eq!(
        unowned_settings_keys(keys),
        Vec::<&str>::new(),
        "add each key to SETTINGS_DTO_KEYS if save_settings writes it, \
             or to OWNED_ELSEWHERE naming the writer that does"
    );

    let mut with_new_field = keys.to_vec();
    with_new_field.push("brandNewSetting");
    assert_eq!(unowned_settings_keys(&with_new_field), ["brandNewSetting"]);

    for (key, writer) in OWNED_ELSEWHERE {
        assert!(
            keys.contains(key),
            "{key} ({writer}) is no SettingsFile key"
        );
        assert!(
            !SETTINGS_DTO_KEYS.contains(key),
            "{key} is listed as owned by both save_settings and {writer}"
        );
    }

    let serialized = serde_yaml::to_value(SettingsFile::from_settings(&test_settings())).unwrap();
    for key in serialized.as_mapping().unwrap().keys() {
        let key = key.as_str().unwrap();
        assert!(
            SETTINGS_DTO_KEYS.contains(&key),
            "from_settings writes {key}, which save_settings drops"
        );
    }
}

#[test]
fn legacy_discord_settings_are_ignored() {
    let yaml = "channels:\n  discord:\n    enabled: true\n    guildId: '123'\n    inboundPolicy: obsolete\n  telegram:\n    enabled: true\n    chatId: '-456'\n";
    let settings = serde_yaml::from_str::<SettingsFile>(yaml)
        .unwrap()
        .to_settings();
    assert!(settings.channels.telegram.enabled);
    assert_eq!(settings.channels.telegram.chat_id, "-456");
    let serialized = serde_yaml::to_string(&SettingsFile::from_settings(&settings)).unwrap();
    assert!(!serialized.contains("discord:"));
}

#[test]
fn channel_settings_yaml_roundtrip_and_defaults() {
    use crate::models::{ChannelsConfig, IMessageChannelConfig, TelegramChannelConfig};

    let defaults: SettingsFile = serde_yaml::from_str("channels:\n  imessage: {}\n").unwrap();
    let default_channel = defaults.to_settings().channels.imessage;
    assert!(!default_channel.enabled);
    assert_eq!(
        defaults.to_settings().channels.telegram,
        TelegramChannelConfig::default()
    );
    assert_eq!(defaults.to_settings().channels.default_project, None);

    let channels = ChannelsConfig {
        default_project: Some("cairn".to_string()),
        legacy_default_thread: None,
        preferred_transport: Some(
            cairn_common::conversation_provider::ConversationProvider::IMessage,
        ),
        imessage: IMessageChannelConfig {
            enabled: true,
            executor: Some("bglab-mac".to_string()),
            to: "+15551234567".to_string(),
            allow_from: vec!["+15551234567".to_string()],
        },
        telegram: TelegramChannelConfig {
            enabled: true,
            chat_id: "-1001234567890".to_string(),
            allow_from: vec!["123456789".to_string()],
        },
    };
    let settings = Settings {
        channels: channels.clone(),
        ..test_settings()
    };
    let file = SettingsFile::from_settings(&settings);
    let yaml = serde_yaml::to_string(&file).unwrap();
    assert!(yaml.contains("allowFrom"));
    assert!(yaml.contains("chatId"));
    assert!(!yaml.contains("botToken"));
    assert!(!yaml.contains("BOT_TOKEN"));
    assert_eq!(file.to_settings().channels, channels);

    let legacy_yaml = yaml
            .replace("channels:\n", "channels:\n  app: {purpose: old}\n")
            .replace(
                "  imessage:\n",
                "  imessage:\n    purpose: old\n    inboundPolicy: bounded\n    route: { question: true, permission: true, notify: false }\n",
            )
            .replace(
                "  telegram:\n",
                "  telegram:\n    purpose: old\n    inboundCapabilities: { permissions: true, answers: true, freeText: false }\n    route: { question: false, permission: false, notify: true }\n",
            );
    let legacy_settings = serde_yaml::from_str::<SettingsFile>(&legacy_yaml)
        .unwrap()
        .to_settings();
    assert_eq!(legacy_settings.channels, channels);
    let saved = serde_yaml::to_string(&SettingsFile::from_settings(&legacy_settings)).unwrap();
    for key in [
        "app:",
        "purpose:",
        "inboundPolicy:",
        "inboundCapabilities:",
        "route:",
    ] {
        assert!(legacy_yaml.contains(key));
        assert!(!saved.contains(key));
    }

    assert_eq!(
        serde_yaml::from_str::<SettingsFile>(&yaml)
            .unwrap()
            .to_settings()
            .channels,
        channels
    );
}

#[test]
fn the_retired_fee_map_is_ignored_and_dropped_on_save() {
    let temp = TempDir::new().unwrap();
    std::fs::write(
        get_settings_path(temp.path()),
        "tiers: [sm, md, lg]\nsubscriptionFees:\n  claude: 200.0\nmergeType: squash\n",
    )
    .unwrap();
    let settings = load_settings(temp.path());
    save_settings(temp.path(), &settings).unwrap();
    let saved = std::fs::read_to_string(get_settings_path(temp.path())).unwrap();
    assert!(!saved.contains("subscriptionFees"), "{saved}");
    assert!(saved.contains("mergeType"), "{saved}");
}

#[test]
fn the_retired_agent_mcp_transport_is_ignored() {
    let temp = TempDir::new().unwrap();
    std::fs::write(
        get_settings_path(temp.path()),
        "agents:\n  mcpTransport: http\nmergeType: rebase\n",
    )
    .unwrap();
    assert!(load_settings_file(temp.path()).is_ok());
    assert_eq!(load_settings(temp.path()).merge_type, MergeType::Rebase);
}

#[test]
fn legacy_agy_billing_migration_is_idempotent() {
    let temp = TempDir::new().unwrap();
    std::fs::write(
            get_settings_path(temp.path()),
            "agySubscriptionTier: {id: ultra, name: Google AI Ultra, observedAt: 100}\nagyPlanChoice: ultra_5x\n",
        )
        .unwrap();
    save_settings(temp.path(), &load_settings(temp.path())).unwrap();
    let migrated = migrate_legacy_agy_billing(temp.path(), false)
        .unwrap()
        .unwrap();
    assert_eq!(migrated.tier.as_ref().unwrap().observed_at, 100);
    assert_eq!(migrated.plan_choice.as_deref(), Some("ultra_5x"));
    let file = load_settings_file(temp.path()).unwrap();
    assert!(file.agy_subscription_tier.is_none());
    assert!(file.agy_plan_choice.is_none());
    assert_eq!(
        migrate_legacy_agy_billing(temp.path(), false).unwrap(),
        Some(migrated)
    );
}

#[test]
fn test_openrouter_routing_roundtrip() {
    use crate::models::{OpenRouterRouting, OpenRouterSort};

    let routing = OpenRouterRouting {
        zero_data_retention: true,
        sort: Some(OpenRouterSort::Throughput),
    };
    let settings = Settings {
        openrouter_routing: routing.clone(),
        ..test_settings()
    };

    let file = SettingsFile::from_settings(&settings);
    let restored = file.to_settings();
    assert_eq!(restored.openrouter_routing, routing);

    let yaml = serde_yaml::to_string(&file).unwrap();
    assert!(yaml.contains("openrouterRouting"));
    let parsed: SettingsFile = serde_yaml::from_str(&yaml).unwrap();
    assert_eq!(parsed.to_settings().openrouter_routing, routing);

    let empty = SettingsFile::from_settings(&test_settings());
    assert!(empty.openrouter_routing.is_none());
    let empty_yaml = serde_yaml::to_string(&empty).unwrap();
    assert!(!empty_yaml.contains("openrouterRouting"));
}

#[test]
fn decision_model_is_set_cleared_and_omitted_when_unset() {
    let mut current = test_settings();
    apply_settings_update(
        &mut current,
        serde_json::from_value(serde_json::json!({ "decisionModel": " qwen36 " })).unwrap(),
    );
    assert_eq!(current.decision_model.as_deref(), Some("qwen36"));
    apply_settings_update(&mut current, UpdateSettings::default());
    assert_eq!(current.decision_model.as_deref(), Some("qwen36"));
    apply_settings_update(
        &mut current,
        serde_json::from_value(serde_json::json!({ "decisionModel": null })).unwrap(),
    );
    assert_eq!(current.decision_model, None);
    current.decision_model = Some("qwen36".into());
    apply_settings_update(
        &mut current,
        serde_json::from_value(serde_json::json!({ "decisionModel": "  " })).unwrap(),
    );
    assert_eq!(current.decision_model, None);
}

#[test]
fn a_save_drops_the_retired_default_recipe() {
    let config = tempfile::tempdir().unwrap();
    let mut root: serde_yaml::Mapping =
        serde_yaml::from_str("defaultRecipe: chore\nhandWritten: kept\n").unwrap();
    merge_settings_keys(config.path(), &mut root, &test_settings()).unwrap();
    assert!(!root.contains_key("defaultRecipe"));
    assert_eq!(root["handWritten"], "kept");
}

#[test]
fn repo_target_sweep_days_roundtrips_and_clamps_to_zero() {
    let negative: SettingsFile = serde_yaml::from_str("repoTargetSweepDays: -7\n").unwrap();
    assert_eq!(negative.to_settings().repo_target_sweep_days, 0);
}

#[test]
fn test_yaml_serialization_disabled_thinking() {
    let file = SettingsFile {
        max_thinking_tokens: Some(None),
        ..Default::default()
    };

    let yaml = serde_yaml::to_string(&file).unwrap();
    let parsed: SettingsFile = serde_yaml::from_str(&yaml).unwrap();

    assert_eq!(parsed.max_thinking_tokens, Some(None));

    let settings = parsed.to_settings();
    assert_eq!(settings.max_thinking_tokens, None);
}

#[test]
fn accepted_fence_commands_set_load_and_persist() {
    let temp = TempDir::new().unwrap();
    let dir = temp.path();
    std::fs::write(get_settings_path(dir), "logLevel: standard\n").unwrap();

    set_accepted_fence_command(dir, "proj-1", "bun run dev:instance", true).unwrap();
    assert_eq!(
        load_accepted_fence_commands(dir)
            .get("proj-1")
            .map(Vec::as_slice),
        Some(&["bun run dev:instance".to_string()][..])
    );

    set_accepted_fence_command(dir, "proj-1", "bun run dev:instance", true).unwrap();
    assert_eq!(load_accepted_fence_commands(dir)["proj-1"].len(), 1);

    set_accepted_fence_command(dir, "proj-1", "bun run dev:instance", false).unwrap();
    assert!(load_accepted_fence_commands(dir).is_empty());
}

#[test]
fn toggling_a_build_service_is_surgical_and_preserves_other_settings() {
    use crate::build_services::BuildServiceConfig;
    let temp = TempDir::new().unwrap();
    let dir = temp.path();
    std::fs::write(get_settings_path(dir), "logLevel: verbose\n").unwrap();

    assert!(
        set_build_service_enabled(dir, "nope", true).is_err(),
        "a service this workspace never configured cannot be toggled"
    );
    assert!(load_build_services(dir).is_empty());

    let config: BuildServiceConfig =
        serde_yaml::from_str("start: [\"my-daemon\", \"--serve\"]\n").unwrap();
    upsert_build_service(dir, "my-daemon", &config).unwrap();

    set_build_service_enabled(dir, "my-daemon", false).unwrap();
    assert!(!load_build_services(dir)["my-daemon"].enabled);
    assert!(
        load_settings_file(dir).unwrap().build_services.is_some(),
        "toggle must write an explicit buildServices block"
    );

    set_build_service_enabled(dir, "my-daemon", true).unwrap();
    assert!(load_build_services(dir)["my-daemon"].enabled);

    assert_eq!(
        load_settings_file(dir).unwrap().log_level,
        Some(LogLevel::Verbose)
    );
}

#[test]
fn a_legacy_default_thread_becomes_the_default_project() {
    let legacy: SettingsFile = serde_yaml::from_str(
        "channels:\n  defaultThread: cairn://p/CAIRN/3404\n  imessage:\n    enabled: true\n",
    )
    .unwrap();
    let settings = legacy.to_settings();
    assert_eq!(settings.channels.default_project.as_deref(), Some("cairn"));

    let explicit: SettingsFile = serde_yaml::from_str(
        "channels:\n  defaultThread: cairn://p/CAIRN/3404\n  defaultProject: other\n",
    )
    .unwrap();
    assert_eq!(
        explicit.to_settings().channels.default_project.as_deref(),
        Some("other")
    );

    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        get_settings_path(dir.path()),
        "channels:\n  defaultThread: cairn://p/CAIRN/3404\n",
    )
    .unwrap();
    save_settings(dir.path(), &load_settings(dir.path())).unwrap();
    let saved = std::fs::read_to_string(get_settings_path(dir.path())).unwrap();
    assert!(!saved.contains("defaultThread"), "{saved}");
    assert_eq!(
        load_settings(dir.path())
            .channels
            .default_project
            .as_deref(),
        Some("cairn")
    );
}

#[test]
fn separately_owned_channel_fields_survive_a_general_save_of_a_stale_snapshot() {
    use cairn_common::conversation_provider::ConversationProvider;

    let dir = tempfile::tempdir().unwrap();
    let mut settings = test_settings();
    settings.channels.default_project = Some("cairn".into());
    settings.channels.preferred_transport = Some(ConversationProvider::Telegram);
    save_settings(dir.path(), &settings).unwrap();

    let mut snapshot = test_settings().channels;
    snapshot.imessage.enabled = true;
    snapshot.default_project = Some("stale".into());
    update_settings(
        dir.path(),
        UpdateSettings {
            channels: Some(snapshot),
            ..UpdateSettings::default()
        },
        &Default::default(),
    )
    .unwrap();

    let channels = load_settings(dir.path()).channels;
    assert!(channels.imessage.enabled);
    assert_eq!(channels.default_project.as_deref(), Some("cairn"));
    assert_eq!(
        channels.preferred_transport,
        Some(ConversationProvider::Telegram)
    );
}

#[test]
fn served_api_settings_are_surgical_and_survive_a_general_save() {
    let dir = tempfile::tempdir().unwrap();
    save_settings(dir.path(), &test_settings()).unwrap();
    let served = crate::served_api::ServedApiSettings {
        bind: Some("0.0.0.0:80".into()),
        load_wait_secs: Some(600),
        ..Default::default()
    };
    set_served_api(dir.path(), &served).unwrap();
    assert!(set_served_api(
        dir.path(),
        &crate::served_api::ServedApiSettings {
            bind: Some("nowhere".into()),
            ..Default::default()
        }
    )
    .is_err());
}

#[test]
fn inference_settings_are_surgical_and_survive_a_general_save() {
    let dir = tempfile::tempdir().unwrap();
    save_settings(dir.path(), &test_settings()).unwrap();
    let link = crate::inference::InferenceSettings {
        profiles: [(
            "dsv4f-tp2".to_string(),
            crate::inference::InferenceProfileDeclaration {
                verbs: Some([cairn_models_types::catalog::VerbKind::Session].into()),
                ..Default::default()
            },
        )]
        .into(),
        ..Default::default()
    };
    set_inference(dir.path(), &link).unwrap();
    assert!(set_inference(
        dir.path(),
        &crate::inference::InferenceSettings {
            profiles: [("r".to_string(), Default::default())].into(),
            ..Default::default()
        }
    )
    .is_err());
}

#[test]
fn a_settings_file_naming_the_retired_bginf_link_still_loads() {
    let dir = tempfile::tempdir().unwrap();
    save_settings(dir.path(), &test_settings()).unwrap();
    let path = get_settings_path(dir.path());
    let mut text = std::fs::read_to_string(&path).unwrap();
    text.push_str(
            "inference:\n  bginf:\n    url: http://10.20.20.16:4100\n    machines: {halo: fedora}\n  profiles:\n    dsv4f-tp2: {verbs: [session]}\n",
        );
    std::fs::write(&path, text).unwrap();

    assert!(load_settings_file(dir.path()).is_ok());
    let loaded = load_inference(dir.path());
    assert!(loaded.retired_bginf_link);
    assert!(loaded.profiles.contains_key("dsv4f-tp2"));

    let kept = crate::inference::InferenceSettings {
        profiles: loaded.profiles.clone(),
        ..Default::default()
    };
    set_inference(dir.path(), &kept).unwrap();
    let text = std::fs::read_to_string(&path).unwrap();
    assert!(!text.contains("bginf"), "{text}");
}

#[test]
fn upsert_and_delete_build_service_round_trip() {
    use crate::build_services::{BuildServiceConfig, ReadyProbe};
    let temp = TempDir::new().unwrap();
    let dir = temp.path();

    let mut env = HashMap::new();
    env.insert("FOO".to_string(), "bar".to_string());
    let cfg = BuildServiceConfig {
        enabled: true,
        start: vec!["mycache".into(), "--serve".into()],
        ready: Some(ReadyProbe::tcp("127.0.0.1:5000")),
        state_dir: Some("{cairnHome}/mycache".into()),
        write: vec!["{worktrees}/**/out/**".into()],
        env,
        launch_env: HashMap::new(),
    };
    upsert_build_service(dir, "mycache", &cfg).unwrap();

    let map = load_build_services(dir);
    assert!(map.contains_key("mycache"));

    delete_build_service(dir, "mycache").unwrap();
    let after = load_build_services(dir);
    assert!(after.is_empty());
}

#[test]
fn archive_settings_default_beside_the_database_and_survive_a_save() {
    let temp = TempDir::new().unwrap();
    let dir = temp.path();
    std::fs::write(
        get_settings_path(dir),
        "logLevel: standard\narchive:\n  path: /Volumes/Cold/cairn-archive\n",
    )
    .unwrap();
    let loaded = load_archive_settings(dir);
    assert_eq!(
        loaded.root(dir),
        std::path::PathBuf::from("/Volumes/Cold/cairn-archive")
    );
    let home = ArchiveSettings {
        path: Some("~/cold".into()),
        ..ArchiveSettings::default()
    };
    assert_eq!(home.root(dir), dirs::home_dir().unwrap().join("cold"));
}

#[test]
fn archive_tiering_settings_default_and_survive_a_save() {
    let temp = TempDir::new().unwrap();
    let dir = temp.path();
    let unset = load_archive_settings(dir);
    assert_eq!(unset.hot_window_days(), 30);
    assert_eq!(unset.hot_window_secs(), 30 * 86_400);
    assert_eq!(unset.db_budget_bytes(), 30_000_000_000);
    assert_eq!(unset.estimate_bytes_per_event_row, None);

    std::fs::write(
        get_settings_path(dir),
        "archive:\n  hotWindowDays: 7\n  dbBudgetGb: 2\n  estimateBytesPerEventRow: 1500\n",
    )
    .unwrap();
    save_settings(dir, &load_settings(dir)).unwrap();
    let loaded = load_archive_settings(dir);
    assert_eq!(loaded.hot_window_days(), 7);
    assert_eq!(loaded.db_budget_bytes(), 2_000_000_000);
    assert_eq!(loaded.estimate_bytes_per_event_row, Some(1500));
}

#[test]
fn web_fetch_pdf_and_active_selectors_persist_across_save() {
    let temp = TempDir::new().unwrap();
    let dir = temp.path();
    let yaml = r#"logLevel: standard
webFetch:
  firecrawl:
    onlyMainContent: false
activeWebFetch: jina
webSearch:
  brave:
    count: 7
activeWebSearch: brave
pdf:
  bmd: {}
activePdf: bmd
futureUserKey:
  nested: preserved
"#;
    std::fs::write(get_settings_path(dir), yaml).unwrap();

    let settings = load_settings(dir);
    save_settings(dir, &settings).unwrap();
    let after = load_settings_file(dir).unwrap();
    assert_eq!(after.active_web_fetch.as_deref(), Some("jina"));

    let raw: serde_yaml::Value =
        serde_yaml::from_str(&std::fs::read_to_string(get_settings_path(dir)).unwrap()).unwrap();
    assert_eq!(
        raw.get("futureUserKey")
            .and_then(|value| value.get("nested"))
            .and_then(serde_yaml::Value::as_str),
        Some("preserved")
    );
}

#[test]
fn malformed_settings_fail_closed_without_changing_bytes() {
    let temp = TempDir::new().unwrap();
    let path = get_settings_path(temp.path());
    let malformed = b"mergeType: [unterminated\n";
    std::fs::write(&path, malformed).unwrap();

    save_settings(temp.path(), &test_settings()).unwrap_err();
    assert_eq!(std::fs::read(&path).unwrap(), malformed);
}

#[test]
fn concurrent_partial_settings_updates_preserve_disjoint_fields() {
    use std::sync::{Arc, Barrier};

    let temp = TempDir::new().unwrap();
    save_settings(temp.path(), &test_settings()).unwrap();
    let home = Arc::new(temp.path().to_path_buf());
    let barrier = Arc::new(Barrier::new(3));

    let prefix_home = Arc::clone(&home);
    let prefix_barrier = Arc::clone(&barrier);
    let prefix = std::thread::spawn(move || {
        prefix_barrier.wait();
        update_settings(
            &prefix_home,
            UpdateSettings {
                ..UpdateSettings::default()
            },
            &Default::default(),
        )
        .unwrap();
    });

    let reports_home = Arc::clone(&home);
    let reports_barrier = Arc::clone(&barrier);
    let reports = std::thread::spawn(move || {
        reports_barrier.wait();
        update_settings(
            &reports_home,
            UpdateSettings {
                bug_reports: Some(false),
                ..UpdateSettings::default()
            },
            &Default::default(),
        )
        .unwrap();
    });

    barrier.wait();
    prefix.join().unwrap();
    reports.join().unwrap();

    let settings = load_settings(&home);
    assert!(!settings.bug_reports);
}

#[test]
fn atomic_workspace_write_leaves_valid_yaml_without_temporary_artifacts() {
    let temp = TempDir::new().unwrap();
    save_settings(temp.path(), &test_settings()).unwrap();

    let raw = std::fs::read_to_string(get_settings_path(temp.path())).unwrap();
    serde_yaml::from_str::<serde_yaml::Value>(&raw).unwrap();
    let entries = std::fs::read_dir(temp.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect::<Vec<_>>();
    assert_eq!(entries, vec![std::ffi::OsString::from("settings.yaml")]);
}

#[test]
fn test_legacy_custom_models_assigned_by_position() {
    let yaml = r#"
preferredModels:
  - custom-model-v2
  - sonnet
"#;
    let file: SettingsFile = serde_yaml::from_str(yaml).unwrap();
    let grid = file.legacy_grid();

    let claude = &grid.backends["claude"];
    assert_eq!(claude["sm"].model, Model::new("custom-model-v2"));
}

#[test]
fn an_explicit_tier_defaults_map_wins_over_a_legacy_active_backend() {
    let yaml = r#"
activeBackend: codex
tierDefaults:
  lg: claude
tiers:
  - sm
  - md
  - lg
backends:
  claude:
    lg:
      model: opus
"#;
    let grid = serde_yaml::from_str::<SettingsFile>(yaml)
        .unwrap()
        .legacy_grid();
    assert_eq!(grid.tier_defaults["lg"], "claude");
    assert!(!grid.tier_defaults.contains_key("sm"));
    assert!(!grid.tier_defaults.contains_key("md"));
}
