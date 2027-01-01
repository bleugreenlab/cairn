use std::path::Path;

use cairn_config::project_settings::ProjectConfigError;
use cairn_config::project_source::{self, ConfigRevision};
use cairn_core_base::jj;
use cairn_core_base::project_source_context::ProjectSourceContext;
use cairn_core_base::storage::LocalDb;

async fn insert_project(db: &LocalDb, id: &str, repo_path: &str, source: Option<&str>) {
    let (columns, value) = match source {
        Some(source) => (", config_source", format!(", '{source}'")),
        None => ("", String::new()),
    };
    db.execute(
        format!(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, repository_id,
                    context, docs_enabled, default_branch, next_issue_number, created_at,
                    updated_at, is_workspace{columns})
                 VALUES (?1, 'default', ?1, ?1, ?2, ?1, '', 1, 'main', 1, 0, 0, 0{value})"
        ),
        (id.to_string(), repo_path.to_string()),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn recorded_origin_policy_is_strict_and_never_reads_the_checkout() {
    use cairn_common::executor_protocol::ProjectCapability::GithubCredential;
    use cairn_config::library::{trust, ProjectTrust};
    use cairn_core::config::dev_commands::testing::{live_terminal_commands, resolve_carveouts};
    use cairn_core::internal::node_scratch::owner::ceiling_bytes;
    use cairn_fleet::handle::RequirementsFleetInternal;

    let Some(jj_bin) = jj::testing::jj_bin() else {
        return;
    };
    fn git(repo: &Path, args: &[&str]) -> String {
        let output = std::process::Command::new("git")
            .current_dir(repo)
            .args([
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.test",
            ])
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?}: {output:?}");
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    }
    let temp = tempfile::tempdir().unwrap();
    let orch = cairn_core::internal::authorization::permission::testing::test_orchestrator().await;
    crate::common::unit_test_defaults(&orch);
    let home = orch.config_dir.clone();
    let repo = temp.path().join("checkout");
    let origin = temp.path().join("origin");
    let publisher = temp.path().join("publisher");
    std::fs::create_dir(&repo).unwrap();
    git(&repo, &["init", "-q", "-b", "main"]);
    std::fs::create_dir(repo.join(".cairn")).unwrap();
    let checkout_config = project_source::live_config_path(&repo);
    std::fs::write(
        &checkout_config,
        "defaultBranch: planted\nsetupCommands: [checkout]\n",
    )
    .unwrap();
    git(&repo, &["add", ".cairn"]);
    git(&repo, &["commit", "-qm", "initial"]);
    insert_project(&orch.db.local, "fixture", repo.to_str().unwrap(), None).await;
    let requirements = || {
        orch.fleet
            .project_requirements_at(&orch.db.local, &home, "fixture", &repo)
    };
    let mut context = ProjectSourceContext {
        project_id: "fixture".into(),
        project_key: "fixture".into(),
        checkout: repo.clone(),
        workspace: None,
        stored_default_branch: None,
    };
    assert_eq!(
        context.effective_live_default_branch(&home).unwrap(),
        "planted"
    );
    assert_eq!(
        context.live_config(&home).unwrap().resolved().governing,
        ConfigRevision::InTreeCheckout
    );

    git(
        &repo,
        &["clone", "-q", "--bare", ".", origin.to_str().unwrap()],
    );
    git(
        &repo,
        &["remote", "add", "origin", origin.to_str().unwrap()],
    );
    git(
        &repo,
        &[
            "clone",
            "-q",
            origin.to_str().unwrap(),
            publisher.to_str().unwrap(),
        ],
    );
    assert_eq!(
        context.effective_live_default_branch(&home).unwrap(),
        "main"
    );
    let error = context.live_config(&home).err().unwrap();
    assert!(
        error.contains("main@origin") && error.contains("finish project setup"),
        "{error}"
    );
    git(&repo, &["switch", "-qc", "feature"]);
    std::fs::write(&checkout_config, "setupCommands: [staged]\n").unwrap();
    git(&repo, &["add", ".cairn"]);
    let dirty = "setupCommands: [dirty]\nterminalCommands: [{name: dev, command: checkout-dev}]\nscratch: {ceilingMiB: 91}\n";
    std::fs::write(&checkout_config, dirty).unwrap();
    let head = git(&repo, &["rev-parse", "HEAD"]);
    let index = git(&repo, &["ls-files", "--stage"]);
    let status = git(&repo, &["status", "--porcelain"]);

    let jj = jj::environment_with_binary(jj_bin, &home);
    let store = jj::project_store_dir(&home, &repo);
    jj::ensure_project_store_with_default(&jj, &store, &repo, Some("main")).unwrap();
    context.stored_default_branch = Some("unrecorded".into());
    assert_eq!(
        context.effective_live_default_branch(&home).unwrap(),
        "unrecorded"
    );
    let error = context.live_config(&home).err().unwrap();
    assert!(
        error.contains("unrecorded@origin") && error.contains("push and record"),
        "{error}"
    );
    context.stored_default_branch = Some("main".into());

    let observe = || {
        git(&publisher, &["add", ".cairn"]);
        git(&publisher, &["commit", "-qm", "origin config"]);
        git(&publisher, &["push", "-q", "origin", "main"]);
        let commit = jj::fetch_origin_observation(&store, "main")
            .unwrap()
            .unwrap();
        jj::record_default_origin_observation(&jj, &store, "main", &commit).unwrap();
        assert_eq!(commit, git(&publisher, &["rev-parse", "HEAD"]));
        commit
    };

    let origin_config = project_source::live_config_path(&publisher);
    let valid = b"# preserve these bytes\nsetupCommands: [origin]\ndefaultBranch: another\nrequires: [github-credential]\nterminalCommands: [{name: dev, command: origin-dev}]\nscratch: {ceilingMiB: 87}\n\n";
    std::fs::write(&origin_config, valid).unwrap();
    let commit = observe();
    let pinned = context.live_config(&home).unwrap();
    assert_eq!(pinned.origin_branch(), Some("main"));
    assert!(pinned.checkout_differs());
    assert_eq!(
        pinned.resolved().governing,
        ConfigRevision::InTreeCommit(commit)
    );
    assert_eq!(pinned.resolved().bytes.as_deref(), Some(valid.as_slice()));
    assert_eq!(
        context.effective_live_default_branch(&home).unwrap(),
        "main"
    );
    assert_eq!(
        pinned.settings().unwrap().setup_commands.unwrap(),
        ["origin"]
    );
    assert_eq!(
        cairn_config::project_settings::untrusted_checkout(&context.source()),
        Some(repo.as_path())
    );
    assert!(pinned.settings_in_force().unwrap().setup_commands.is_none());
    let policy = pinned.execution_policy().unwrap();
    assert!(policy.setup_commands.is_empty());
    assert_eq!(policy.requires, [GithubCredential]);
    assert_eq!(requirements().unwrap().capabilities, [GithubCredential]);
    assert!(live_terminal_commands(&orch, "fixture")
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        ceiling_bytes(&orch, "fixture").await.unwrap(),
        87 * 1024 * 1024
    );

    trust::set(&repo, "fixture", ProjectTrust::Trusted);
    let terminals = live_terminal_commands(&orch, "fixture").await;
    trust::remove(&repo);
    let terminals = terminals.unwrap();
    let accepted = ["origin-dev".into(), "checkout-dev".into()];
    assert!(!resolve_carveouts("origin-dev", &terminals, &accepted).is_empty());
    assert!(resolve_carveouts("checkout-dev", &terminals, &accepted).is_empty());

    std::fs::write(&origin_config, b"requires: [unknown-capability]\n").unwrap();
    observe();
    assert!(context
        .live_config(&home)
        .unwrap()
        .execution_policy()
        .is_err());

    std::fs::write(&origin_config, b"setupCommands: [").unwrap();
    observe();
    let broken = context.live_config(&home).unwrap();
    assert!(matches!(
        broken.settings_strict(),
        Err(ProjectConfigError::Parse { .. })
    ));
    assert!(broken
        .settings_in_force()
        .unwrap_err()
        .contains("main@origin"));
    assert!(requirements().unwrap_err().contains("main@origin"));
    let question = cairn_checks::run::placement::CheckPlacementQuestion {
        explicit_executor_name: None,
        selector: None,
        verdict_platforms: Vec::new(),
        cross_verdict_targets: Vec::new(),
        compiles_rust: false,
    };
    let occupancy = |pinned_policy| {
        cairn_checks::run::placement::review_placement_occupancy(
            &orch,
            "fixture",
            repo.to_str().unwrap(),
            pinned_policy,
            &question,
        )
    };
    let refusal = occupancy(None).expect_err("unavailable policy is not measured occupancy");
    assert!(refusal.contains("main@origin"), "{refusal}");
    assert!(occupancy(Some(&policy)).is_ok());
    assert!(live_terminal_commands(&orch, "fixture")
        .await
        .unwrap_err()
        .contains("main@origin"));
    assert!(ceiling_bytes(&orch, "fixture")
        .await
        .unwrap_err()
        .contains("main@origin"));

    std::fs::remove_file(&origin_config).unwrap();
    observe();
    let missing = context.live_config(&home).unwrap();
    assert!(matches!(
        missing.settings_strict(),
        Err(ProjectConfigError::Missing { .. })
    ));
    assert!(missing
        .settings_in_force()
        .unwrap()
        .setup_commands
        .is_none());
    assert_eq!(
        pinned.settings().unwrap().setup_commands.unwrap(),
        ["origin"]
    );
    assert!(requirements().unwrap().capabilities.is_empty());
    assert!(live_terminal_commands(&orch, "fixture")
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        ceiling_bytes(&orch, "fixture").await.unwrap(),
        cairn_config::project_settings::DEFAULT_SCRATCH_CEILING_MIB * 1024 * 1024
    );

    #[cfg(unix)]
    {
        std::fs::create_dir_all(origin_config.parent().unwrap()).unwrap();
        std::os::unix::fs::symlink("#", &origin_config).unwrap();
        observe();
        let error = context.live_config(&home).err().unwrap();
        assert!(
            error.contains("main@origin") && error.contains("not a blob"),
            "{error}"
        );
    }
    assert_eq!(git(&repo, &["rev-parse", "HEAD"]), head);
    assert_eq!(git(&repo, &["ls-files", "--stage"]), index);
    assert_eq!(git(&repo, &["status", "--porcelain"]), status);
    assert_eq!(std::fs::read_to_string(checkout_config).unwrap(), dirty);
}
