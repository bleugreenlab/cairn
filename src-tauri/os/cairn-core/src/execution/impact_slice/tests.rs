use super::*;
use cairn_codec::testutil::{commit_all, init_repo, write_file};

fn selector(globs: &[&str]) -> InputSelector {
    InputSelector::from_globs(
        &globs
            .iter()
            .map(|glob| glob.to_string())
            .collect::<Vec<_>>(),
    )
}

/// The slice holds exactly the entries the cache key hashes: the same
/// selection over the same tree, so a slice check can see only what its
/// verdict is keyed on.
#[test]
fn the_slice_is_exactly_the_hashed_selection() {
    let repo = tempfile::tempdir().unwrap();
    init_repo(repo.path());
    write_file(repo.path(), "pins/codex-pin.json", b"{\"v\":1}\n");
    write_file(repo.path(), "scripts/check.ts", b"console.log('ok')\n");
    write_file(repo.path(), "src/unrelated.rs", b"fn main() {}\n");
    let commit = commit_all(repo.path(), "seed");
    let globs = selector(&["pins/**", "scripts/check.ts"]);

    let out = tempfile::tempdir().unwrap();
    let root = out.path().join("tree");
    materialize(repo.path(), &commit, &globs, &root).unwrap();
    assert_eq!(
        std::fs::read(root.join("pins/codex-pin.json")).unwrap(),
        b"{\"v\":1}\n"
    );
}

/// The cache key is computed over the production tree listing
/// (`jj::tree_entries`, `git ls-tree -r`), not over the gix walk the slice is
/// built from. The two listings must select the same files, or "the slice is
/// the key" holds only in the test.
#[test]
fn the_slice_matches_the_listing_the_key_is_hashed_from() {
    let repo = tempfile::tempdir().unwrap();
    init_repo(repo.path());
    write_file(repo.path(), "pins/a.json", b"{}\n");
    write_file(repo.path(), "pins/nested/b.json", b"[]\n");
    write_file(repo.path(), "scripts/check.ts", b"1\n");
    write_file(repo.path(), "other/c.txt", b"c\n");
    let commit = commit_all(repo.path(), "seed");
    let globs = selector(&["pins/**", "scripts/check.ts"]);

    let config = tempfile::tempdir().unwrap();
    let jj = cairn_core_base::jj::environment("jj", config.path());
    let production = cairn_core_base::jj::tree_entries(&jj, repo.path(), &commit).unwrap();
    let keyed: Vec<String> = selected_entries(&production, &globs)
        .into_iter()
        .map(|(path, _)| path.clone())
        .collect();

    let out = tempfile::tempdir().unwrap();
    let root = out.path().join("tree");
    materialize(repo.path(), &commit, &globs, &root).unwrap();
    let mut sliced: Vec<String> = walkdir(&root)
        .into_iter()
        .map(|path| {
            path.strip_prefix(&root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/")
        })
        .collect();
    sliced.sort();
    assert_eq!(sliced, keyed);
    assert_eq!(keyed.len(), 3);
}

#[cfg(unix)]
#[tokio::test]
async fn a_slice_uses_the_sealed_pin_and_attests_the_lane_path() {
    use std::os::unix::fs::PermissionsExt as _;
    let repo = tempfile::tempdir().unwrap();
    init_repo(repo.path());
    let pin = "[toolchain]\nchannel = \"slice-fixture\"\n";
    write_file(repo.path(), "rust-toolchain.toml", pin.as_bytes());
    write_file(repo.path(), "input.txt", b"selected");
    let commit = commit_all(repo.path(), "seal the pin");
    write_file(repo.path(), "rust-toolchain.toml", b"different checkout");
    let bin = tempfile::tempdir().unwrap();
    for (name, script) in [
        ("rustc", "#!/bin/sh\ncase $(/bin/cat rust-toolchain.toml) in *slice-fixture*) echo 'rustc 1.99.1';; *) exit 1;; esac\necho 'host: fixture'\n"),
        ("bun", "#!/bin/sh\necho 1.4.4\n"),
    ] {
        write_file(bin.path(), name, script.as_bytes());
        std::fs::set_permissions(bin.path().join(name), std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let path = format!(
        "{}:{}",
        bin.path().display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let scratch = tempfile::tempdir().unwrap();
    let root = scratch.path().join("tree");
    let files = materialize(repo.path(), &commit, &selector(&["input.txt"]), &root).unwrap();
    let cleanup = LaneCleanup {
        scratch: root.clone(),
        group: std::sync::Mutex::new(None),
    };
    let (_, mut item) = lane_with_env(vec![], vec![]);
    item.timeout_ms = 5_000;
    item.command = "test -f input.txt && test -f rust-toolchain.toml && bun --version".into();
    // Inject the probe tools at spawn; lane_env supplies the real agent PATH.
    let result = spawn(
        &root,
        scratch.path(),
        &item,
        vec![var("PATH", &path)],
        files,
        &cleanup,
    )
    .await
    .unwrap();
    assert_eq!(result.exit_code, Some(0), "{}", result.output);
    let provenance = result.provenance.unwrap();
    let identity = provenance.toolchain_fingerprint.as_deref().unwrap();
    assert_eq!(
        cairn_checkenv::instrument_version(identity, "rustc"),
        Some("rustc 1.99.1")
    );
    assert_eq!(
        cairn_checkenv::instrument_version(identity, "bun"),
        Some("1.4.4")
    );

    use crate::execution::{checks, inputs, selection};
    let configured = serde_yaml::from_str(
        "command: bun run check:migrations\nexecutor: {requiredToolchains: [bun]}",
    )
    .unwrap();
    let checks_by_name = std::collections::HashMap::from([("migrations".into(), configured)]);
    let inputs = inputs::ResolvedInputs::resolve(
        &checks_by_name,
        &Default::default(),
        &inputs::TreeSnapshot::empty(),
    );
    let expected = "rustc=rustc 1.97.1;bun=1.4.4";
    let plan = selection::plan_checks(&checks_by_name, &inputs, &[], expected)
        .pop()
        .unwrap();
    let declared = provenance.verdict_environment_hash.unwrap();
    let observed =
        checks::observed_verdict_environment_hash(&plan, Some(declared.clone()), Some(identity));
    assert_eq!(
        observed,
        Some(cairn_checkenv::verdict_environment_with_runtime(
            &declared,
            &plan.verdict_runtime
        ))
    );
}

fn walkdir(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(walkdir(&path));
        } else {
            files.push(path);
        }
    }
    files
}

#[cfg(unix)]
#[test]
fn the_slice_keeps_executable_modes() {
    use std::os::unix::fs::PermissionsExt as _;
    let repo = tempfile::tempdir().unwrap();
    init_repo(repo.path());
    write_file(repo.path(), "run.sh", b"#!/bin/sh\necho hi\n");
    std::fs::set_permissions(
        repo.path().join("run.sh"),
        std::fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    let commit = commit_all(repo.path(), "seed");
    let out = tempfile::tempdir().unwrap();
    let root = out.path().join("tree");
    materialize(repo.path(), &commit, &selector(&["run.sh"]), &root).unwrap();
    let mode = std::fs::metadata(root.join("run.sh"))
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o111, 0o111);
}

#[test]
fn a_selection_over_the_file_bound_is_a_declaration_to_fix() {
    let repo = tempfile::tempdir().unwrap();
    init_repo(repo.path());
    for index in 0..=MAX_SLICE_FILES {
        write_file(repo.path(), &format!("many/{index}.txt"), b"x");
    }
    let commit = commit_all(repo.path(), "seed");
    let out = tempfile::tempdir().unwrap();
    assert!(matches!(
        materialize(
            repo.path(),
            &commit,
            &selector(&["many/**"]),
            &out.path().join("tree")
        ),
        Err(SliceError::TooLarge(_))
    ));
}

#[test]
fn an_unrunnable_tree_impact_declaration_is_a_per_check_config_error() {
    let check = |yaml: &str| -> crate::config::project_settings::CheckCommand {
        serde_yaml::from_str(yaml).unwrap()
    };
    assert!(impact_tree_config_error(&check("command: x\ntree: impact\nimpact: [a]\n")).is_none());
    assert!(impact_tree_config_error(&check("command: x\nimpact: [a]\n")).is_none());
    for invalid in [
        "command: x\ntree: impact\n",
        "command: x\ntree: impact\nimpact: []\n",
        "command: x\ntree: impact\nimpact: [a]\nscope: rust:cairn-core\n",
        "command: x\ntree: impact\nimpact: [a]\nfixes: true\n",
    ] {
        assert!(
            impact_tree_config_error(&check(invalid)).is_some(),
            "{invalid}"
        );
    }
}

#[test]
fn only_an_unpinned_or_same_platform_selector_admits_the_runner() {
    assert!(selector_admits_runner(None));
    let other_os = if std::env::consts::OS == "linux" {
        "macos"
    } else {
        "linux"
    };
    let pinned = |name: Option<&str>, os: Option<&str>| {
        let mut selector: ExecutorSelector = serde_json::from_value(serde_json::json!({})).unwrap();
        selector.name = name.map(str::to_string);
        selector.os = os.map(str::to_string);
        selector
    };
    assert!(selector_admits_runner(Some(&pinned(None, None))));
    assert!(selector_admits_runner(Some(&pinned(
        None,
        Some(std::env::consts::OS)
    ))));
    assert!(!selector_admits_runner(Some(&pinned(None, Some(other_os)))));
    assert!(!selector_admits_runner(Some(&pinned(Some("fedora"), None))));
}

fn lane_with_env(
    batch_env: Vec<(String, String)>,
    item_env: Vec<(String, String)>,
) -> (PlannedCheckBatchRequest, PlannedCheckBatchItem) {
    let item = PlannedCheckBatchItem {
        sealed_workspace_check: None,
        recording_plan: None,
        index: 0,
        name: "migrations".into(),
        input_hash: "hash".into(),
        resource_identity: CheckResourceIdentityInput::Checkpoint {
            name: "migrations".into(),
            command: "true".into(),
        },
        command: "true".into(),
        stream_id: "stream".into(),
        env: item_env,
        verdict_environment_names: Vec::new(),
        timeout_ms: 1,
        executor: None,
        verdict_platforms: Vec::new(),
        resource_class: crate::config::project_settings::CheckResourceClass::Shared,
        infra_scopes: crate::execution::cache::InfraScopes::head_only("job", "commit"),
        avoid_executor_ids: Vec::new(),
    };
    let batch = PlannedCheckBatchRequest {
        producer: crate::execution::checks::CheckProducer::new(
            crate::execution::checks::CheckConsumer::Write,
            "job",
        ),
        project_id: "project".into(),
        repository: "/repo".into(),
        store_dir: PathBuf::from("/store"),
        sealed_commit: "commit".into(),
        requesting_job_id: "job".into(),
        owner: cairn_common::executor_protocol::CellOwnerRef {
            project_id: "project".into(),
            project_key: None,
            issue_number: None,
            job_id: Some("job".into()),
            execution_seq: None,
            node_kind: None,
        },
        priority: crate::fleet::CellPriority::WriteCheck,
        env: batch_env,
        items: vec![item.clone()],
        run_context: None,
        mutation_policy: crate::fleet::MutationPolicy::AllowDelta,
        status_board: None,
        on_group_complete: None,
        seat: crate::fleet::seat::CheckSeat::Ordinary,
        publication: None,
    };
    (batch, item)
}

fn var(key: &str, value: &str) -> (String, String) {
    (key.to_string(), value.to_string())
}

/// A transport carried by both the batch and the item reaches the command
/// once, as a file path, holding the item's content. A surviving second copy
/// went to `execve` whole, and an executor base-content bundle alone is past
/// ARG_MAX.
#[test]
fn a_transport_on_both_batch_and_item_is_spilled_once_with_the_item_winning() {
    let scratch = tempfile::tempdir().unwrap();
    let (batch, item) = lane_with_env(
        vec![
            var("SHELL_VAR", "batch"),
            var("CAIRN_CHECK_BASE_CONTENT_CONTENT", "{\"from\":\"batch\"}"),
            var("CAIRN_CHECK_CHANGED_FILES_CONTENT", "batch.rs"),
        ],
        vec![
            var("SHELL_VAR", "item"),
            var("CAIRN_CHECK_BASE_CONTENT_CONTENT", "{\"from\":\"item\"}"),
            var("CAIRN_CHECK_CHANGED_FILES_CONTENT", "item.rs"),
        ],
    );
    let env = lane_env(&batch, &item, scratch.path()).unwrap();

    let named = |key: &str| -> Vec<&str> {
        env.iter()
            .filter(|(name, _)| name == key)
            .map(|(_, value)| value.as_str())
            .collect()
    };
    for (content_env, _) in crate::execution::checks::CHECK_CONTENT_TRANSPORTS {
        assert!(
            named(content_env).is_empty(),
            "{content_env} reached the env"
        );
    }
    let base = named("CAIRN_CHECK_BASE_CONTENT");
    assert_eq!(base.len(), 1, "exactly one base-content path: {base:?}");
    assert_eq!(
        std::fs::read_to_string(base[0]).unwrap(),
        "{\"from\":\"item\"}"
    );
    let changed = named("CAIRN_CHECK_CHANGED_FILES");
    assert_eq!(changed.len(), 1);
    assert_eq!(std::fs::read_to_string(changed[0]).unwrap(), "item.rs");
    assert_eq!(named("SHELL_VAR"), vec!["item"]);
}
