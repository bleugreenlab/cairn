use super::*;

#[test]
fn the_registry_is_well_formed() {
    for name in [
        crate::runtime::BUILD_SLOTS_DIR,
        crate::executor_paths::MANAGED_OBJECTS_DIR,
        crate::executor_paths::DEPENDENCY_CATALOG_DIR,
        crate::executor_paths::OBJECT_MIRROR_DIR,
        crate::executor_paths::OBJECT_PLANE_DIR,
        crate::executor_paths::TOOL_CACHE_DIR,
        crate::executor_paths::SCRATCH_TREES_DIR,
        crate::executor_paths::CACHE_HOME_DIR,
        crate::executor_paths::BUILD_ROOT_MARKER,
        crate::imports::IMPORTS_ROOT_DIR,
        ATTACHMENT_CACHE_DIR,
        BUCKET_BLOBS_DIR,
        SEGMENT_IDS_DIR,
    ] {
        assert!(classify(name, None).is_some(), "{name} is not registered");
    }
    let segments = classify(SEGMENT_IDS_DIR, None).unwrap();
    assert_eq!(segments.shape, HomeEntryShape::Dir);
    assert!(matches!(segments.rule, HomeRule::Budget { .. }));
    assert!(classify("instinct-segment-ids-v1.json", None).is_none());
    assert_eq!(
        classify(
            crate::runtime::BUILD_SLOTS_DIR,
            Some(crate::executor_paths::AUTHORITY_DIR)
        )
        .map(|entry| entry.name),
        Some(crate::executor_paths::AUTHORITY_DIR)
    );
    for name in FORMER_BUILD_ROOT_ENTRIES {
        assert!(classify(name, None).is_some(), "{name} is not registered");
    }
    for entry in HOME_RETENTION.iter().chain(
        HOME_RETENTION
            .iter()
            .flat_map(|entry| entry.children.iter()),
    ) {
        if let Some(issue) = entry.rule.issue() {
            assert!(
                issue.starts_with("cairn://p/"),
                "{} names its issue as {issue}",
                entry.name
            );
        }
    }
}

#[test]
fn the_tool_cache_has_an_enforced_rule() {
    let entry = classify(crate::executor_paths::TOOL_CACHE_DIR, None).unwrap();
    assert_eq!(
        entry.rule.issue(),
        None,
        "tool-cache is no longer undecided"
    );
    assert!(
        matches!(entry.rule, HomeRule::Budget { enforcer } if enforcer.contains("sweep_tool_cache")),
        "tool-cache names its cairn-exec enforcer: {:?}",
        entry.rule
    );
}

#[test]
fn turn_end_check_logs_have_an_enforced_rule() {
    let entry = classify("turn-checks", None).unwrap();
    assert!(
        matches!(entry.rule, HomeRule::Lifecycle { enforcer, .. } if enforcer.contains("remove_ended_check_logs")),
        "turn-checks names its cairn-core enforcer: {:?}",
        entry.rule
    );
}

#[test]
fn entries_match_exact_names_and_children_refine_their_parent() {
    for unrelated in ["cairn.db.backup", "orch.err.log.2"] {
        assert_eq!(classify(unrelated, None), None, "{unrelated}");
    }
    for (store, child) in [
        ("claude-profiles", "_transcripts"),
        ("claude-api-key", "projects"),
    ] {
        let rule = classify(store, Some(child)).unwrap().rule;
        assert!(
            matches!(rule, HomeRule::Lifecycle { .. }),
            "{store}/{child}: {rule:?}"
        );
        assert_eq!(rule.issue(), None, "{store}/{child}");
    }
    assert_eq!(
        classify("claude-profiles", Some("acc_1")).unwrap().name,
        "claude-profiles"
    );
    assert_eq!(
        classify("claude-api-key", Some(".claude.json"))
            .unwrap()
            .name,
        "claude-api-key"
    );
}

// WHY: This fixture combines the production-home census with entries specific to remote executors.
const PRODUCTION_HOME: &[&str] = &[
    ".cairn-build-root",
    ".cairn-runtime.lock",
    ".git",
    ".gitignore",
    ".storage-reserve",
    "AGENTS.md",
    "addons",
    "agents",
    "agy-home",
    "agy-profiles",
    "agy-sessions",
    "archive",
    "attachment-cache",
    "backups",
    "bin",
    "blob-cache",
    "bucket-blobs",
    "build-slot-residency-routes.json",
    "build-slots",
    "cache-home",
    "cairn-exec.replaced",
    "cairn.db",
    "cairn.db-log",
    "cairn.db-wal",
    "cairn.search",
    "check-slices",
    "claude-profiles",
    "codex",
    "credential",
    "credential-leases",
    "credentials.yaml",
    "identity.yaml",
    "provider-accounts.yaml",
    "provider-migration.yaml",
    "dependency-catalog",
    "executor-artifacts",
    "executor-listener",
    "executor.json",
    "executor_id",
    "hook-settings.json",
    "imports",
    "inference",
    "jj",
    "jj-stores",
    "keybinds.json",
    "keychain-read-health.json",
    "library",
    "logs",
    "managed-objects",
    "mcp_auth_secret",
    "mcp_tools.json",
    "models",
    "node-scratch-store",
    "object-upload-staging",
    "clients",
    "mcp-enrollment.lock",
    "operator_auth_secret",
    "orch.err.log",
    "orch.err.log.1",
    "orch.lock",
    "orch.out.log",
    "packs",
    "plugin-data",
    "rebuilds",
    "recipes",
    "references",
    "responses",
    "routes",
    "runner.lock",
    "runtime",
    "scratch",
    "served-api",
    "services",
    "settings.yaml",
    "shell_integration",
    "skills",
    "sock",
    "state",
    "teams",
    "tier-grid.retired.yaml",
    "tmp",
    "tool-cache",
    "tools",
    "turn-checks",
    "update-attempt.json",
    "uv-cache",
    "voice",
    "voice-components.json",
    "voice.lock",
    "warm-caches",
    "workflows",
    "worktrees",
];

// WHY: Retired and operator-owned files have no enforcing writer; the walk reports large leftovers as unclaimed.
const WRITERLESS_LEFTOVERS: &[&str] = &[
    "cairn-dev.db",
    "cairn.db.db-log",
    "cairn.turso.db",
    "cargo-bin-watch.log",
    "claude-usage-probe",
    "mcp-config.json",
    "runner.json",
    "runner.out.log",
    "self-rebuild.log",
    "settings.yaml.bak-20261013-1640",
    "shims",
    "turn-check-clones",
    "warm-search-bin",
];

fn home_with(names: &[&str]) -> tempfile::TempDir {
    let home = tempfile::tempdir().unwrap();
    for name in names {
        let path = home.path().join(name);
        if name.contains('.') && !name.starts_with('.') || name.ends_with(".lock") {
            std::fs::write(path, b"").unwrap();
        } else {
            std::fs::create_dir(path).unwrap();
        }
    }
    home
}

#[test]
fn a_production_shaped_home_is_fully_claimed() {
    let home = home_with(PRODUCTION_HOME);
    assert_eq!(
        unclaimed_entries(home.path()).unwrap(),
        Vec::<String>::new(),
        "every top-level entry of a production home has a registered writer and rule"
    );

    std::fs::create_dir(home.path().join("mystery")).unwrap();
    assert_eq!(
        unclaimed_entries(home.path()).unwrap(),
        vec!["mystery".to_string()],
        "an entry no writer registered is named"
    );
}

#[test]
fn writerless_leftovers_stay_unclaimed() {
    let home = home_with(WRITERLESS_LEFTOVERS);
    let mut expected = WRITERLESS_LEFTOVERS
        .iter()
        .map(|name| name.to_string())
        .collect::<Vec<_>>();
    expected.sort();
    assert_eq!(unclaimed_entries(home.path()).unwrap(), expected);
}

#[test]
fn inference_is_enforced_and_its_orchestrator_cache_is_its_own() {
    let inference = classify(crate::executor_paths::INFERENCE_DIR, None).unwrap();
    assert!(matches!(inference.rule, HomeRule::Lifecycle { .. }));
    assert_eq!(classify("inference", Some("run")), Some(inference));
    assert!(matches!(
        classify("inference", Some("engine-pins")).unwrap().rule,
        HomeRule::Replaced { .. }
    ));
    assert!(matches!(
        classify("inference", Some(crate::executor_paths::INFERENCE_SOURCES_DIR))
            .unwrap()
            .rule,
        HomeRule::Lifecycle { enforcer, .. } if enforcer.starts_with("cairn-exec inference_retention:")
    ));
    // WHY: The home's inference directory holds orchestrator engine pins, so former-root retirement excludes it.
    assert!(!FORMER_BUILD_ROOT_ENTRIES.contains(&crate::executor_paths::INFERENCE_DIR));
}
