use super::*;
use crate::actions::default_landing::land_on_default;
use cairn_core::config::operator_save;
use cairn_core::config::project_source_context::ProjectSourceContext;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_operator_save_on_the_default_branch_lands_and_leaves_main_landable() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_seeded(
        &bin,
        cairn_core_base::services::RealGitClient,
        &[(".cairn/config.yaml", "setupCommands: [origin]\n")],
    )
    .await;
    let repo = fx._proj.path().to_path_buf();
    let base = cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    git(&repo, &["switch", "-qc", "operator-work"]);
    let yaml = repo.join(".cairn/config.yaml");
    std::fs::write(&yaml, "setupCommands: [staged]\n").unwrap();
    git(&repo, &["add", ".cairn/config.yaml"]);
    std::fs::write(&yaml, "setupCommands: [uncommitted]\n").unwrap();
    std::fs::write(repo.join("seed.rs"), "unsaved work\n").unwrap();
    let index = git_stdout(&repo, &["ls-files", "--stage"]);

    let project = ProjectSourceContext::load_in(&fx.orch.db.local, &fx.orch.config_dir, "proj-1")
        .await
        .unwrap();
    let operator = cairn_common::identity::PrincipalRef::Machine {
        device_id: "device-1".into(),
    };
    let (staged, save) = operator_save::scope(operator, async {
        operator_save::mutate_in_tree_settings_at_revision(
            &fx.orch.config_dir,
            &project,
            None,
            |settings| {
                assert_eq!(settings.setup_commands.as_deref().unwrap(), ["origin"]);
                settings.setup_commands = Some(vec!["bun install".into()]);
                Ok(())
            },
        )
    })
    .await;
    staged.unwrap();
    let receipt = save
        .finish(&fx.orch, "cairn: update project settings")
        .await
        .expect("the operator's save lands")
        .expect("the save changed a file");

    let commit = receipt.commit.clone().expect("a landed commit");
    assert_eq!(receipt.branch.as_deref(), Some("main"));
    assert_eq!(receipt.files, vec![".cairn/config.yaml".to_string()]);
    assert!(receipt.published, "{receipt:?}");
    assert_eq!(receipt.settings_revision.as_deref(), Some(commit.as_str()));
    assert!(receipt.summary.contains(&commit[..10]), "{receipt:?}");
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), commit);
    assert_eq!(
        cairn_core_base::jj::default_base_commit(&fx.jj, &fx.store, "main")
            .unwrap()
            .as_deref(),
        Some(commit.as_str())
    );
    assert_eq!(parents_of(&fx, &commit), vec![base.clone()]);
    assert!(
        git_stdout(&fx.origin_path, &["log", "-1", "--format=%B", &commit])
            .contains("Cairn-Operator-Save: {\"kind\":\"machine\""),
        "the commit names who saved it"
    );

    assert_eq!(
        git_stdout(&repo, &["symbolic-ref", "--short", "HEAD"]),
        "operator-work"
    );
    assert_eq!(git_stdout(&repo, &["rev-parse", "HEAD"]), base);
    assert_eq!(git_stdout(&repo, &["rev-parse", "refs/heads/main"]), base);
    assert_eq!(git_stdout(&repo, &["ls-files", "--stage"]), index);
    assert_eq!(
        std::fs::read_to_string(yaml).unwrap(),
        "setupCommands: [uncommitted]\n"
    );
    assert!(
        git_stdout(&fx.origin_path, &["show", "main:.cairn/config.yaml"]).contains("bun install")
    );
    assert_eq!(
        std::fs::read_to_string(repo.join("seed.rs")).unwrap(),
        "unsaved work\n"
    );

    cairn_core::internal::orchestrator::unlanded_default::refuse_base_carry(
        &fx.orch.db.local,
        "proj-1",
        &repo,
        &fx.store,
        "main",
    )
    .await
    .expect("base carry onto the saved main is accepted");

    git(&repo, &["checkout", "--", "seed.rs"]);
    let ctx = remote_default_context(&fx).await;
    let landed = land_on_default(
        &fx.orch,
        "job-src",
        &LandingSubject::from(&ctx),
        "squash",
        None,
        &JOURNAL,
    )
    .await
    .expect("a landing after the operator's save lands");
    let next = landed.landed_commit.expect("the landing names its commit");
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), next);
    assert_eq!(parents_of(&fx, &next), vec![commit]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_operator_save_over_its_own_uncommitted_file_is_refused() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_seeded(
        &bin,
        cairn_core_base::services::RealGitClient,
        &[(".cairn/config.yaml", "setupCommands: []\n")],
    )
    .await;
    use_checkout_only(&fx);
    let repo = fx._proj.path().to_path_buf();
    let base = cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    std::fs::write(repo.join(".cairn/config.yaml"), "setupCommands: [mine]\n").unwrap();
    let project = ProjectSourceContext::load_in(&fx.orch.db.local, &fx.orch.config_dir, "proj-1")
        .await
        .unwrap();
    let operator = cairn_common::identity::PrincipalRef::Machine {
        device_id: "device-1".into(),
    };
    let (staged, save) = operator_save::scope(operator, async {
        operator_save::mutate_in_tree_settings_at_revision(
            &fx.orch.config_dir,
            &project,
            None,
            |settings| {
                settings.checks = None;
                settings.setup_commands = Some(vec!["theirs".into()]);
                Ok(())
            },
        )
    })
    .await;
    staged.unwrap();
    let refused = save
        .finish(&fx.orch, "cairn: update project settings")
        .await
        .expect_err("a dirty target file refuses");
    assert!(refused.starts_with("Not saved:"), "{refused}");
    assert!(refused.contains(".cairn/config.yaml"), "{refused}");
    assert!(!refused.contains("child issue"), "{refused}");
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), base);
    assert_eq!(
        std::fs::read_to_string(repo.join(".cairn/config.yaml")).unwrap(),
        "setupCommands: [mine]\n"
    );
}

fn operator() -> cairn_common::identity::PrincipalRef {
    cairn_common::identity::PrincipalRef::Machine {
        device_id: "device-1".into(),
    }
}

async fn save_file(
    fx: &MergeFixture,
    file: &str,
    content: &str,
) -> Result<Option<operator_save::OperatorSaveReceipt>, String> {
    let project = ProjectSourceContext::load_in(&fx.orch.db.local, &fx.orch.config_dir, "proj-1")
        .await
        .unwrap();
    let (staged, save) = operator_save::scope(operator(), async {
        operator_save::staged_settings_checkout(&fx.orch.config_dir, &project, None).map(|staged| {
            let path = staged.unwrap().join(".cairn").join(file);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, content).unwrap();
        })
    })
    .await;
    staged.unwrap();
    save.finish(&fx.orch, "cairn: save").await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn the_next_save_finishes_a_save_interrupted_after_it_landed() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core_base::services::RealGitClient).await;
    use_checkout_only(&fx);
    let repo = fx._proj.path().to_path_buf();
    let base = cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    let first = save_file(&fx, "config.yaml", "setupCommands: [a]\n")
        .await
        .unwrap()
        .unwrap()
        .commit
        .unwrap();
    let marker = "request/operator-save-interrupted";
    cairn_core_base::jj::create_bookmark_expecting_absent(&fx.store, marker, &first).unwrap();
    git(&repo, &["checkout", "-q", "--detach", &base]);

    let receipt = save_file(&fx, "agents/notes.md", "notes\n")
        .await
        .expect("the save finishes the interrupted one and lands")
        .unwrap();
    assert!(
        receipt
            .summary
            .starts_with("Finished the previous save that was interrupted"),
        "{receipt:?}"
    );
    assert_eq!(
        cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, marker),
        None
    );
    let landed = receipt.commit.unwrap();
    assert_eq!(parents_of(&fx, &landed), vec![first]);
    assert_eq!(
        git_stdout(&repo, &["symbolic-ref", "--short", "HEAD"]),
        "main"
    );
    assert_eq!(git_stdout(&repo, &["rev-parse", "HEAD"]), landed);
    assert!(std::fs::read_to_string(repo.join(".cairn/config.yaml"))
        .unwrap()
        .contains("[a]"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_detached_head_no_save_left_is_refused_and_untouched() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core_base::services::RealGitClient).await;
    use_checkout_only(&fx);
    let repo = fx._proj.path().to_path_buf();
    let base = cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    git(&repo, &["checkout", "-q", "--detach", &base]);
    let refused = save_file(&fx, "config.yaml", "checks: {}\n")
        .await
        .expect_err("a detached HEAD refuses");
    assert!(refused.contains("its HEAD is detached"), "{refused}");
    assert!(!refused.contains("previous Settings save"), "{refused}");
    assert_eq!(git_stdout(&repo, &["rev-parse", "HEAD"]), base);
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), base);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_save_branch_that_never_landed_is_left_alone_and_reported() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core_base::services::RealGitClient).await;
    use_checkout_only(&fx);
    let repo = fx._proj.path().to_path_buf();
    let base = cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    let unlanded = git_stdout(
        &repo,
        &[
            "commit-tree",
            &format!("{base}^{{tree}}"),
            "-p",
            &base,
            "-m",
            "never landed",
        ],
    );
    let marker = "request/operator-save-unlanded";
    cairn_core_base::jj::create_bookmark_expecting_absent(&fx.store, marker, &unlanded).unwrap();
    git(&repo, &["checkout", "-q", "--detach", &base]);

    let refused = save_file(&fx, "config.yaml", "checks: {}\n")
        .await
        .expect_err("an unlanded save branch is not finished");
    assert!(
        refused.contains("interrupted before it reached main"),
        "{refused}"
    );
    assert!(refused.contains(marker), "{refused}");
    assert_eq!(
        cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, marker).as_deref(),
        Some(unlanded.as_str())
    );
    assert_eq!(git_stdout(&repo, &["rev-parse", "HEAD"]), base);
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), base);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_overlapping_origin_change_refuses_a_stale_settings_edit() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_seeded(
        &bin,
        cairn_core_base::services::RealGitClient,
        &[(".cairn/config.yaml", "setupCommands: []\n")],
    )
    .await;
    let repo = fx._proj.path();
    let observed = git_stdout(&fx.origin_path, &["rev-parse", "main"]);
    let publisher = origin_publisher(&fx);
    let theirs = publish_yaml(publisher.path(), "setupCommands: [theirs]\n");
    let seen = cairn_core_base::jj::fetch_origin_observation(&fx.store, "main")
        .unwrap()
        .unwrap();
    assert_eq!(seen, theirs);
    cairn_core_base::jj::record_default_origin_observation(&fx.jj, &fx.store, "main", &seen)
        .unwrap();
    let (staged, save) = operator_save::scope(operator(), async {
        let project =
            ProjectSourceContext::load_in(&fx.orch.db.local, &fx.orch.config_dir, "proj-1")
                .await
                .unwrap();
        let invalid = operator_save::staged_settings_checkout(
            &fx.orch.config_dir,
            &project,
            Some("refs/heads/main"),
        )
        .expect_err("a revision expression must not select a Settings base");
        assert!(invalid.contains("Settings revision"), "{invalid}");
        cairn_core::projects::default_branch::write_project_settings_at_revision(
            &fx.orch,
            &fx.orch.db.local,
            "proj-1",
            repo,
            None,
            None,
            None,
            Some(&observed),
            |settings| {
                assert_eq!(settings.setup_commands, Some(Vec::new()));
                settings.setup_commands = Some(vec!["mine".into()]);
                Ok(())
            },
        )
        .await
    })
    .await;
    staged.unwrap();
    let refused = save
        .finish(&fx.orch, "cairn: update project settings")
        .await
        .expect_err("the overlapping edit refuses the save");
    assert!(
        refused.contains("Settings conflict") && refused.contains("setupCommands"),
        "{refused}"
    );
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), theirs);
    assert_eq!(git_stdout(repo, &["rev-parse", "HEAD"]), observed);
    assert_eq!(
        std::fs::read_to_string(repo.join(".cairn/config.yaml")).unwrap(),
        "setupCommands: []\n"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn two_saves_at_once_both_land_and_neither_reverts_the_other() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core_base::services::RealGitClient).await;
    let project = ProjectSourceContext::load_in(&fx.orch.db.local, &fx.orch.config_dir, "proj-1")
        .await
        .unwrap();
    let add = |command: &'static str| {
        let project = project.clone();
        let orch = fx.orch.clone();
        async move {
            let (staged, save) = operator_save::scope(operator(), async {
                operator_save::mutate_in_tree_settings_at_revision(
                    &orch.config_dir,
                    &project,
                    None,
                    |settings| {
                        settings
                            .setup_commands
                            .get_or_insert_with(Vec::new)
                            .push(command.to_string());
                        Ok(())
                    },
                )
            })
            .await;
            staged?;
            save.finish(&orch, "cairn: update project settings").await
        }
    };
    let (first, second) = tokio::join!(add("one"), add("two"));
    first.expect("the first save lands").unwrap();
    second.expect("the second save lands").unwrap();
    let config = git_stdout(&fx.origin_path, &["show", "main:.cairn/config.yaml"]);
    assert!(config.contains("one") && config.contains("two"), "{config}");
}

async fn save_setup(
    fx: &MergeFixture,
    command: &str,
) -> Result<Option<operator_save::OperatorSaveReceipt>, String> {
    let project = ProjectSourceContext::load_in(&fx.orch.db.local, &fx.orch.config_dir, "proj-1")
        .await
        .unwrap();
    let (staged, save) = operator_save::scope(operator(), async {
        operator_save::mutate_in_tree_settings_at_revision(
            &fx.orch.config_dir,
            &project,
            None,
            |settings| {
                settings
                    .setup_commands
                    .get_or_insert_with(Vec::new)
                    .push(command.to_string());
                Ok(())
            },
        )
    })
    .await;
    staged?;
    save.finish(&fx.orch, "cairn: update project settings")
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_ignored_config_on_the_default_branch_is_written_in_place_and_never_committed() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_seeded(
        &bin,
        cairn_core_base::services::RealGitClient,
        &[(".gitignore", ".cairn/\n")],
    )
    .await;
    use_checkout_only(&fx);
    let repo = fx._proj.path().to_path_buf();
    let base = cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    std::fs::create_dir_all(repo.join(".cairn")).unwrap();
    std::fs::write(repo.join(".cairn/config.yaml"), "defaultBranch: main\n").unwrap();

    let receipt = save_setup(&fx, "bun install").await.unwrap().unwrap();
    assert_eq!(
        receipt.outcome,
        operator_save::SaveOutcome::Written,
        "{receipt:?}"
    );
    assert_eq!(receipt.commit, None);
    assert!(
        receipt.summary.contains("git ignores it here"),
        "{receipt:?}"
    );
    let config = std::fs::read_to_string(repo.join(".cairn/config.yaml")).unwrap();
    assert!(
        config.contains("defaultBranch: main") && config.contains("bun install"),
        "{config}"
    );
    assert_eq!(
        cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").as_deref(),
        Some(base.as_str())
    );
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), base);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_ignored_folder_beside_a_versioned_config_is_written_and_kept_out_of_the_commit() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_seeded(
        &bin,
        cairn_core_base::services::RealGitClient,
        &[
            (".gitignore", ".cairn/agents/\n"),
            (".cairn/config.yaml", "setupCommands: []\n"),
        ],
    )
    .await;
    use_checkout_only(&fx);
    let repo = fx._proj.path().to_path_buf();
    let project = ProjectSourceContext::load_in(&fx.orch.db.local, &fx.orch.config_dir, "proj-1")
        .await
        .unwrap();
    let (staged, save) = operator_save::scope(operator(), async {
        operator_save::mutate_in_tree_settings_at_revision(
            &fx.orch.config_dir,
            &project,
            None,
            |settings| {
                settings.setup_commands = Some(vec!["bun install".into()]);
                Ok(())
            },
        )?;
        let staged =
            operator_save::staged_settings_checkout(&fx.orch.config_dir, &project, None)?.unwrap();
        std::fs::create_dir_all(staged.join(".cairn/agents")).unwrap();
        std::fs::write(staged.join(".cairn/agents/local.md"), "local\n").unwrap();
        Ok::<_, String>(())
    })
    .await;
    staged.unwrap();
    let receipt = save.finish(&fx.orch, "cairn: save").await.unwrap().unwrap();
    let commit = receipt.commit.clone().expect("the config landed");
    assert_eq!(
        git_stdout(&repo, &["show", "--name-only", "--format=", &commit]),
        ".cairn/config.yaml"
    );
    assert_eq!(
        std::fs::read_to_string(repo.join(".cairn/agents/local.md")).unwrap(),
        "local\n"
    );
    assert!(
        receipt.summary.contains("git ignores it here"),
        "{receipt:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_untracked_config_on_the_default_branch_is_committed_whole() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core_base::services::RealGitClient).await;
    use_checkout_only(&fx);
    let repo = fx._proj.path().to_path_buf();
    std::fs::create_dir_all(repo.join(".cairn")).unwrap();
    std::fs::write(repo.join(".cairn/config.yaml"), "defaultBranch: main\n").unwrap();
    std::fs::write(repo.join("seed.rs"), "unsaved work\n").unwrap();

    let receipt = save_setup(&fx, "bun install").await.unwrap().unwrap();
    let commit = receipt.commit.clone().expect("committed");
    assert!(
        receipt
            .summary
            .contains("This is the first commit of .cairn/config.yaml"),
        "{receipt:?}"
    );
    let landed = git_stdout(&repo, &["show", &format!("{commit}:.cairn/config.yaml")]);
    assert!(
        landed.contains("defaultBranch: main") && landed.contains("bun install"),
        "{landed}"
    );
    assert_eq!(
        git_stdout(&repo, &["symbolic-ref", "--short", "HEAD"]),
        "main"
    );
    assert_eq!(git_stdout(&repo, &["rev-parse", "HEAD"]), commit);
    assert_eq!(
        git_stdout(
            &repo,
            &["status", "--porcelain", "--", ".cairn/config.yaml"]
        ),
        ""
    );
    assert_eq!(
        std::fs::read_to_string(repo.join("seed.rs")).unwrap(),
        "unsaved work\n"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_save_rebases_disjoint_yaml_after_the_origin_publication_precondition_moves() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_seeded(
        &bin,
        cairn_core_base::services::RealGitClient,
        &[(".cairn/config.yaml", "setupCommands: []\n")],
    )
    .await;
    let repo = fx._proj.path();
    let original = git_stdout(repo, &["rev-parse", "HEAD"]);
    let index = git_stdout(repo, &["ls-files", "--stage"]);
    let moved = std::sync::Arc::new(std::sync::Mutex::new(None::<String>));
    let publisher = origin_publisher(&fx);
    {
        let moved = moved.clone();
        operator_save::before_landing::set(move || {
            let mut moved = moved.lock().unwrap();
            if moved.is_none() {
                *moved = Some(publish_yaml(
                    publisher.path(),
                    "# from origin\nsetupCommands: []\ndefaultBranch: main\n",
                ));
            }
        });
    }
    let saved = save_setup(&fx, "bun install").await;
    operator_save::before_landing::clear();
    let receipt = saved.expect("the save lands on the moved tip").unwrap();
    assert!(receipt.published, "{receipt:?}");
    let landed = receipt.commit.unwrap();
    let moved = moved.lock().unwrap().clone().expect("main moved");
    assert_eq!(parents_of(&fx, &landed), vec![moved]);
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), landed);
    let config = git_stdout(&fx.origin_path, &["show", "main:.cairn/config.yaml"]);
    for retained in ["# from origin", "defaultBranch: main", "bun install"] {
        assert!(config.contains(retained), "{config}");
    }
    assert_eq!(git_stdout(repo, &["rev-parse", "HEAD"]), original);
    assert_eq!(git_stdout(repo, &["ls-files", "--stage"]), index);
    assert_eq!(
        std::fs::read_to_string(repo.join(".cairn/config.yaml")).unwrap(),
        "setupCommands: []\n"
    );

    let (staged, save) = operator_save::scope(operator(), async {
        cairn_core::projects::default_branch::write_project_settings_at_revision(
            &fx.orch,
            &fx.orch.db.local,
            "proj-1",
            repo,
            None,
            None,
            None,
            Some(&original),
            |settings| {
                settings.setup_commands = Some(vec!["bun install".into()]);
                Ok(())
            },
        )
        .await
    })
    .await;
    staged.unwrap();
    let noop = save
        .finish(&fx.orch, "cairn: repeat the save")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(noop.outcome, operator_save::SaveOutcome::Unchanged);
    assert_eq!(noop.commit, None);
    assert_eq!(noop.settings_revision.as_deref(), Some(landed.as_str()));
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), landed);
}

fn origin_publisher(fx: &MergeFixture) -> tempfile::TempDir {
    let publisher = tempfile::tempdir().unwrap();
    git(
        publisher.path(),
        &[
            "clone",
            "-q",
            "-b",
            "main",
            fx.origin_path.to_str().unwrap(),
            ".",
        ],
    );
    git(publisher.path(), &["config", "user.name", "Fixture"]);
    git(
        publisher.path(),
        &["config", "user.email", "fixture@example.test"],
    );
    publisher
}

fn publish_yaml(publisher: &Path, yaml: &str) -> String {
    std::fs::write(publisher.join(".cairn/config.yaml"), yaml).unwrap();
    git(publisher, &["commit", "-qam", "advance origin YAML"]);
    git(publisher, &["push", "-q", "origin", "main"]);
    git_stdout(publisher, &["rev-parse", "HEAD"])
}

fn use_checkout_only(fx: &MergeFixture) {
    let repo = fx._proj.path();
    git(repo, &["remote", "remove", "origin"]);
    let git_dir = cairn_core_base::jj::store_git_dir(&fx.store).unwrap();
    if cairn_core_base::jj::checkout_has_origin(&git_dir).unwrap() {
        cairn_core_base::jj::StoreGit::at(git_dir)
            .output(&["remote", "remove", "origin"])
            .unwrap();
    }
}

fn old_commit(repo: &Path, base: &str, message: &str) -> String {
    let output = cairn_core::internal::env::git()
        .args([
            "commit-tree",
            &format!("{base}^{{tree}}"),
            "-p",
            base,
            "-m",
            message,
        ])
        .env("GIT_AUTHOR_DATE", "2020-01-01T00:00:00Z")
        .env("GIT_COMMITTER_DATE", "2020-01-01T00:00:00Z")
        .current_dir(repo)
        .output()
        .unwrap();
    assert!(output.status.success());
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_save_sweeps_day_old_save_branches_landed_or_not() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core_base::services::RealGitClient).await;
    use_checkout_only(&fx);
    let repo = fx._proj.path().to_path_buf();
    let base = cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    let landed = old_commit(
        &repo,
        &base,
        &format!(
            "old save\n\n{}",
            cairn_core_base::jj::request_attempt_trailer("operator-save-oldlanded")
        ),
    );
    git(&repo, &["merge", "-q", "--ff-only", &landed]);
    cairn_core_base::jj::import_git(&fx.jj, &fx.store).unwrap();
    let unlanded = old_commit(
        &repo,
        &landed,
        &format!(
            "refused save\n\n{}",
            cairn_core_base::jj::request_attempt_trailer("operator-save-oldunlanded")
        ),
    );
    let markers = [
        ("request/operator-save-oldlanded", landed.as_str()),
        ("request/operator-save-oldunlanded", unlanded.as_str()),
    ];
    for (marker, commit) in markers {
        cairn_core_base::jj::create_bookmark_expecting_absent(&fx.store, marker, commit).unwrap();
    }

    save_setup(&fx, "bun install").await.unwrap().unwrap();
    for (marker, _) in markers {
        assert_eq!(
            cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, marker),
            None,
            "{marker}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_save_does_not_use_an_ignored_checkout_yaml_as_its_origin_base() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_seeded(
        &bin,
        cairn_core_base::services::RealGitClient,
        &[(".gitignore", ".cairn/config.yaml\n")],
    )
    .await;
    let repo = fx._proj.path();
    let initial = git_stdout(repo, &["rev-parse", "HEAD"]);
    let yaml = repo.join(".cairn/config.yaml");
    std::fs::create_dir_all(yaml.parent().unwrap()).unwrap();
    std::fs::write(&yaml, "setupCommands: [ignored]\n").unwrap();

    let receipt = save_setup(&fx, "bun install").await.unwrap().unwrap();
    assert!(receipt.published, "{receipt:?}");
    let published = git_stdout(&fx.origin_path, &["show", "main:.cairn/config.yaml"]);
    assert!(published.contains("bun install"), "{published}");
    assert!(!published.contains("ignored"), "{published}");
    assert_eq!(git_stdout(repo, &["rev-parse", "HEAD"]), initial);
    assert_eq!(
        std::fs::read_to_string(yaml).unwrap(),
        "setupCommands: [ignored]\n"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_untracked_config_edited_during_the_landing_keeps_the_operators_bytes() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core_base::services::RealGitClient).await;
    use_checkout_only(&fx);
    let repo = fx._proj.path().to_path_buf();
    std::fs::create_dir_all(repo.join(".cairn")).unwrap();
    std::fs::write(repo.join(".cairn/config.yaml"), "defaultBranch: main\n").unwrap();
    let mine = "defaultBranch: main\n# OPERATOR-EDIT-DURING-LANDING\n";
    {
        let repo = repo.clone();
        cairn_core::config::operator_save::before_landing::set(move || {
            std::fs::write(repo.join(".cairn/config.yaml"), mine).unwrap();
        });
    }
    let saved = save_setup(&fx, "bun install").await;
    cairn_core::config::operator_save::before_landing::clear();
    let receipt = saved.expect("the commit lands").unwrap();
    let commit = receipt.commit.clone().expect("committed");
    assert_eq!(
        cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main"),
        Some(commit)
    );
    assert_eq!(
        std::fs::read_to_string(repo.join(".cairn/config.yaml")).unwrap(),
        mine
    );
    assert!(
        receipt
            .warnings
            .iter()
            .any(|warning| warning.contains("changed while the save was landing")),
        "{receipt:?}"
    );
    assert!(fx
        .orch
        .hold_sources()
        .holds_for("proj-1")
        .iter()
        .all(|(source, _)| *source != "stranded_checkout"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_ignored_file_written_during_the_landing_is_left_as_it_is() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_seeded(
        &bin,
        cairn_core_base::services::RealGitClient,
        &[
            (".gitignore", ".cairn/agents/\n"),
            (".cairn/config.yaml", "setupCommands: []\n"),
        ],
    )
    .await;
    use_checkout_only(&fx);
    let repo = fx._proj.path().to_path_buf();
    {
        let repo = repo.clone();
        cairn_core::config::operator_save::before_landing::set(move || {
            std::fs::create_dir_all(repo.join(".cairn/agents")).unwrap();
            std::fs::write(repo.join(".cairn/agents/local.md"), "operator's\n").unwrap();
        });
    }
    let saved = save_with(&fx, |staged| {
        std::fs::write(staged.join(".cairn/config.yaml"), "setupCommands: [x]\n").unwrap();
        std::fs::create_dir_all(staged.join(".cairn/agents")).unwrap();
        std::fs::write(staged.join(".cairn/agents/local.md"), "settings'\n").unwrap();
    })
    .await;
    cairn_core::config::operator_save::before_landing::clear();
    let receipt = saved.expect("the config lands").unwrap();
    assert!(receipt.commit.is_some(), "{receipt:?}");
    assert_eq!(
        std::fs::read_to_string(repo.join(".cairn/agents/local.md")).unwrap(),
        "operator's\n"
    );
    assert!(
        receipt.warnings.iter().any(|warning| warning
            .contains(".cairn/agents/local.md changed in proj since this save began")),
        "{receipt:?}"
    );
    assert!(!receipt
        .files
        .contains(&".cairn/agents/local.md".to_string()));
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_ignored_write_failing_after_the_landing_is_a_warning_and_deferred_effects_run() {
    use std::os::unix::fs::PermissionsExt as _;
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_seeded(
        &bin,
        cairn_core_base::services::RealGitClient,
        &[
            (".gitignore", ".cairn/agents/\n"),
            (".cairn/config.yaml", "setupCommands: []\n"),
        ],
    )
    .await;
    use_checkout_only(&fx);
    let repo = fx._proj.path().to_path_buf();
    let agents = repo.join(".cairn/agents");
    std::fs::create_dir_all(&agents).unwrap();
    std::fs::set_permissions(&agents, std::fs::Permissions::from_mode(0o555)).unwrap();
    let saved = save_with(&fx, |staged| {
        std::fs::write(staged.join(".cairn/config.yaml"), "setupCommands: [x]\n").unwrap();
        std::fs::create_dir_all(staged.join(".cairn/agents")).unwrap();
        std::fs::write(staged.join(".cairn/agents/local.md"), "local\n").unwrap();
        assert!(operator_save::defer("note", async {
            Ok(Some("The deferred effect ran.".to_string()))
        })
        .is_ok());
    })
    .await;
    std::fs::set_permissions(&agents, std::fs::Permissions::from_mode(0o755)).unwrap();
    let receipt = saved.expect("the landing stands").unwrap();
    let commit = receipt.commit.clone().expect("the config landed");
    assert_eq!(
        cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main"),
        Some(commit)
    );
    assert!(
        receipt
            .warnings
            .iter()
            .any(|warning| warning.contains("Cairn could not write .cairn/agents/local.md")),
        "{receipt:?}"
    );
    assert!(
        receipt.summary.contains("The deferred effect ran."),
        "{receipt:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn deleting_an_untracked_file_on_the_default_branch_removes_it() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core_base::services::RealGitClient).await;
    use_checkout_only(&fx);
    let repo = fx._proj.path().to_path_buf();
    let base = cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    std::fs::create_dir_all(repo.join(".cairn/agents")).unwrap();
    std::fs::write(repo.join(".cairn/agents/draft.md"), "draft\n").unwrap();

    let receipt = save_with(&fx, |staged| {
        std::fs::remove_file(staged.join(".cairn/agents/draft.md")).unwrap();
    })
    .await
    .expect("the deletion is made")
    .unwrap();
    assert_eq!(
        receipt.outcome,
        operator_save::SaveOutcome::Written,
        "{receipt:?}"
    );
    assert!(
        receipt.summary.contains("Deleted .cairn/agents/draft.md"),
        "{receipt:?}"
    );
    assert!(!repo.join(".cairn/agents/draft.md").exists());
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), base);
}

async fn ignoring(bin: &str, folder: &str) -> MergeFixture {
    let fx = setup_clean_merge_seeded(
        bin,
        cairn_core_base::services::RealGitClient,
        &[
            (".gitignore", &format!(".cairn/{folder}/\n")),
            (".cairn/config.yaml", "setupCommands: []\n"),
        ],
    )
    .await;
    cairn_core::projects::library_trust::trust_for_test(&fx.orch.db.local, "proj-1").await;
    fx
}

const AGENT: &str = "---\nname: Mine\ndescription: the operator's own\n---\n\nDo the thing.\n";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_agent_in_an_ignored_folder_is_edited_and_deleted_in_place() {
    let Some(bin) = jj_bin() else { return };
    let fx = ignoring(&bin, "agents").await;
    let repo = fx._proj.path().to_path_buf();
    let base = cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    let agent = repo.join(".cairn/agents/mine.md");
    std::fs::create_dir_all(agent.parent().unwrap()).unwrap();
    std::fs::write(&agent, AGENT).unwrap();

    let listed = fx.orch.list_agent_configs(None, Some("proj-1")).unwrap();
    assert!(
        listed
            .iter()
            .any(|agent| agent.id == "mine" && agent.project_id.as_deref() == Some("proj-1")),
        "an ignored project agent is listed as the project's"
    );

    let (edited, save) = operator_save::scope(operator(), async {
        fx.orch.update_agent_config(
            "mine",
            cairn_core::models::UpdateAgentConfig {
                description: Some("edited in Settings".into()),
                ..Default::default()
            },
            Some("proj-1"),
            None,
            None,
        )
    })
    .await;
    edited.expect("the ignored agent is edited");
    let receipt = save
        .finish(&fx.orch, "cairn: update agent")
        .await
        .expect("the edit stands")
        .unwrap();
    drop(save);
    assert_eq!(
        receipt.outcome,
        operator_save::SaveOutcome::Written,
        "{receipt:?}"
    );
    assert!(
        receipt.summary.contains(
            "Saved .cairn/agents/mine.md in proj. git ignores it here, so it was written and not committed."
        ),
        "{receipt:?}"
    );
    let written = std::fs::read_to_string(&agent).unwrap();
    assert!(written.contains("edited in Settings"), "{written}");
    assert!(
        written.contains("Do the thing."),
        "the rest is kept: {written}"
    );
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), base);

    let (deleted, save) = operator_save::scope(operator(), async {
        fx.orch
            .delete_agent_config("mine", Some("proj-1"), None, None)
    })
    .await;
    deleted.expect("the ignored agent is deleted");
    let receipt = save
        .finish(&fx.orch, "cairn: delete agent")
        .await
        .expect("the deletion stands")
        .unwrap();
    assert!(
        receipt
            .summary
            .contains("Deleted .cairn/agents/mine.md in proj."),
        "{receipt:?}"
    );
    assert!(!agent.exists());
    assert!(
        repo.join(".cairn/agents").is_dir(),
        "emptying the kind folder does not remove it"
    );
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), base);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn ignored_agent_reset_reports_the_live_library_origin() {
    let Some(bin) = jj_bin() else { return };
    let fx = ignoring(&bin, "agents").await;
    let config = &fx.orch.config_dir;
    let project_agents = fx._proj.path().join(".cairn/agents");
    let workspace_agents = config.join("agents");
    let pack = config.join("packs/reset-fixture");
    let pack_agents = pack.join("agents");
    for dir in [&project_agents, &workspace_agents, &pack_agents] {
        std::fs::create_dir_all(dir).unwrap();
    }
    std::fs::write(
        pack.join("pack.yaml"),
        "id: reset-fixture\nname: Reset fixture\nversion: '1'\ninstalledAt: now\ncontentHash: test\nsource:\n  kind: local\n",
    )
    .unwrap();
    std::fs::write(workspace_agents.join("workspace-fallback.md"), AGENT).unwrap();
    for name in ["workspace-fallback", "pack-fallback"] {
        std::fs::write(pack_agents.join(format!("{name}.md")), AGENT).unwrap();
    }

    for (name, expected) in [
        (
            "workspace-fallback",
            "The workspace definition of `workspace-fallback` now applies.",
        ),
        (
            "pack-fallback",
            "The definition of `pack-fallback` from pack `reset-fixture` now applies.",
        ),
        ("no-fallback", "Nothing defines `no-fallback` anymore."),
    ] {
        let path = project_agents.join(format!("{name}.md"));
        std::fs::write(&path, AGENT).unwrap();
        let (deleted, save) = operator_save::scope(operator(), async {
            fx.orch
                .delete_agent_config(name, Some("proj-1"), None, None)
        })
        .await;
        deleted.unwrap();
        let receipt = save
            .finish(&fx.orch, "cairn: delete agent")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(receipt.outcome, operator_save::SaveOutcome::Written);
        assert!(receipt.summary.contains(expected), "{receipt:?}");
        assert!(!path.exists());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn deleting_a_recorded_skill_leaves_tracked_and_ignored_checkout_files_in_place() {
    let Some(bin) = jj_bin() else { return };
    for (branch, ignored) in [("main", true), ("feature", true), ("feature", false)] {
        let (fx, package) = tracked_skill_fixture(&bin).await;
        if branch != "main" {
            git(fx._proj.path(), &["checkout", "-b", branch]);
        }
        let cache = package.join("cache.txt");
        if ignored {
            std::fs::write(&cache, "keep me").unwrap();
        }
        let receipt = delete_tracked_skill(&fx).await;
        assert_eq!(
            receipt.outcome,
            operator_save::SaveOutcome::Committed,
            "{receipt:?}"
        );
        let landed = receipt.commit.as_deref().unwrap();
        assert!(receipt.published, "{receipt:?}");
        assert_eq!(receipt.branch.as_deref(), Some("main"));
        assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), landed);
        assert_eq!(
            git_stdout(
                &fx.origin_path,
                &["ls-tree", "-r", landed, "--", ".cairn/skills/mine"]
            ),
            ""
        );
        assert_eq!(
            git_stdout(fx._proj.path(), &["symbolic-ref", "--short", "HEAD"]),
            branch
        );
        assert!(package.join("SKILL.md").is_file());
        assert!(package.join("references/notes.md").is_file());
        assert!(
            !receipt.summary.contains("still holds files"),
            "{receipt:?}"
        );
        if ignored {
            assert_eq!(std::fs::read_to_string(cache).unwrap(), "keep me");
        } else {
            assert!(!cache.exists());
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_landed_skill_delete_does_not_report_tracked_files_in_an_unmoved_checkout() {
    let Some(bin) = jj_bin() else { return };
    let (fx, package) = tracked_skill_fixture(&bin).await;
    let manifest = package.join("SKILL.md");
    let original = std::fs::read_to_string(&manifest).unwrap();
    operator_save::before_landing::set(move || {
        std::fs::write(&manifest, format!("{original}Local edit.")).unwrap();
    });
    let receipt = delete_tracked_skill(&fx).await;
    operator_save::before_landing::clear();
    assert_eq!(
        receipt.outcome,
        operator_save::SaveOutcome::Committed,
        "{receipt:?}"
    );
    assert!(receipt.published, "{receipt:?}");
    assert!(std::fs::read_to_string(package.join("SKILL.md"))
        .unwrap()
        .contains("Local edit."));
    assert!(package.join("SKILL.md").is_file());
    assert!(package.join("references/notes.md").is_file());
    assert!(
        !receipt.summary.contains("still holds files"),
        "{receipt:?}"
    );
}

async fn tracked_skill_fixture(bin: &str) -> (MergeFixture, std::path::PathBuf) {
    let fx = setup_clean_merge_seeded(
        bin,
        cairn_core_base::services::RealGitClient,
        &[
            (".gitignore", ".cairn/skills/mine/cache.txt\n"),
            (".cairn/skills/mine/references/notes.md", "notes\n"),
            (
                ".cairn/skills/mine/SKILL.md",
                "---\nname: mine\ndescription: A test skill\n---\nInstructions.\n",
            ),
        ],
    )
    .await;
    cairn_core::projects::library_trust::trust_for_test(&fx.orch.db.local, "proj-1").await;
    let package = fx._proj.path().join(".cairn/skills/mine");
    (fx, package)
}

async fn delete_tracked_skill(fx: &MergeFixture) -> operator_save::OperatorSaveReceipt {
    let (deleted, save) = operator_save::scope(operator(), async {
        fx.orch
            .delete_skill_config("mine", Some("proj-1"), None, None)
    })
    .await;
    deleted.unwrap();
    save.finish(&fx.orch, "cairn: delete skill")
        .await
        .unwrap()
        .unwrap()
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_ignored_skill_package_is_read_and_written_alone() {
    let Some(bin) = jj_bin() else { return };
    let fx = ignoring(&bin, "skills").await;
    use_checkout_only(&fx);
    let repo = fx._proj.path().to_path_buf();
    let skills = repo.join(".cairn/skills");
    let package = skills.join("mine");
    std::fs::create_dir_all(package.join("references")).unwrap();
    std::fs::create_dir_all(package.join("node_modules/dep")).unwrap();
    std::fs::write(package.join("SKILL.md"), "---\nname: mine\n---\nold\n").unwrap();
    std::fs::write(package.join("references/notes.md"), "notes\n").unwrap();
    std::fs::write(package.join("node_modules/dep/index.js"), "dep\n").unwrap();
    std::fs::write(skills.join("big.bin"), vec![7u8; 8 * 1024 * 1024]).unwrap();
    let outside = tempfile::tempdir().unwrap();
    std::os::unix::fs::symlink(outside.path(), skills.join("elsewhere")).unwrap();
    std::os::unix::fs::symlink(outside.path(), package.join("linked")).unwrap();

    let receipt = save_with(&fx, |staged| {
        operator_save::stage_ignored(&package).unwrap();
        let staged_skills = staged.join(".cairn/skills");
        assert!(staged_skills.join("mine/references/notes.md").is_file());
        assert!(!staged_skills.join("mine/node_modules").exists());
        assert!(!staged_skills.join("mine/linked").exists());
        assert!(!staged_skills.join("big.bin").exists());
        assert!(!staged_skills.join("elsewhere").exists());
        std::fs::write(
            staged_skills.join("mine/SKILL.md"),
            "---\nname: mine\n---\nnew\n",
        )
        .unwrap();
    })
    .await
    .expect("the skill is edited")
    .unwrap();
    assert_eq!(
        receipt.files,
        vec![".cairn/skills/mine/SKILL.md".to_string()],
        "{receipt:?}"
    );
    assert!(
        receipt
            .summary
            .contains("git ignores it here, so it was written and not committed."),
        "{receipt:?}"
    );
    assert_eq!(
        std::fs::read_to_string(package.join("SKILL.md")).unwrap(),
        "---\nname: mine\n---\nnew\n"
    );
    assert_eq!(
        std::fs::metadata(skills.join("big.bin")).unwrap().len(),
        8 * 1024 * 1024
    );

    let receipt = save_with(&fx, |staged| {
        operator_save::stage_ignored(&package).unwrap();
        std::fs::remove_dir_all(staged.join(".cairn/skills/mine")).unwrap();
    })
    .await
    .expect("the skill is deleted")
    .unwrap();
    assert!(!package.join("SKILL.md").exists());
    assert!(
        !package.join("references").exists(),
        "an emptied folder goes"
    );
    assert!(package.join("node_modules/dep/index.js").is_file());
    assert!(outside.path().is_dir());
    assert!(skills.join("big.bin").is_file());
    assert!(
        receipt.warnings.iter().any(|warning| warning
            .starts_with(".cairn/skills/mine still holds files this save did not read")),
        "{receipt:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_ignored_file_that_changed_after_it_was_read_is_kept() {
    let Some(bin) = jj_bin() else { return };
    let fx = ignoring(&bin, "agents").await;
    use_checkout_only(&fx);
    let repo = fx._proj.path().to_path_buf();
    let agent = repo.join(".cairn/agents/mine.md");
    std::fs::create_dir_all(agent.parent().unwrap()).unwrap();
    std::fs::write(&agent, AGENT).unwrap();

    let refused = save_with(&fx, |staged| {
        operator_save::stage_ignored(&agent).unwrap();
        std::fs::write(staged.join(".cairn/agents/mine.md"), "from settings\n").unwrap();
        std::fs::write(&agent, "edited in his editor meanwhile\n").unwrap();
    })
    .await
    .expect_err("a file that moved is not overwritten");
    assert!(
        refused
            .starts_with("Not saved: .cairn/agents/mine.md changed in proj since this save began"),
        "{refused}"
    );
    assert_eq!(
        std::fs::read_to_string(&agent).unwrap(),
        "edited in his editor meanwhile\n"
    );
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn ignored_definitions_past_the_bound_or_behind_a_link_are_refused() {
    let Some(bin) = jj_bin() else { return };
    let fx = ignoring(&bin, "skills").await;
    use_checkout_only(&fx);
    let repo = fx._proj.path().to_path_buf();
    let skills = repo.join(".cairn/skills");
    std::fs::create_dir_all(skills.join("huge/assets")).unwrap();
    std::fs::write(skills.join("huge/SKILL.md"), "---\nname: huge\n---\n").unwrap();
    std::fs::write(
        skills.join("huge/assets/video.bin"),
        vec![0u8; 5 * 1024 * 1024],
    )
    .unwrap();
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(outside.path().join("SKILL.md"), "---\nname: linked\n---\n").unwrap();
    std::os::unix::fs::symlink(outside.path(), skills.join("linked")).unwrap();
    std::fs::create_dir_all(skills.join("mine")).unwrap();
    std::fs::write(skills.join("mine/SKILL.md"), "mine\n").unwrap();

    let project = ProjectSourceContext::load_in(&fx.orch.db.local, &fx.orch.config_dir, "proj-1")
        .await
        .unwrap();
    let (asked, save) = operator_save::scope(operator(), async {
        let staged = operator_save::staged_settings_checkout(&fx.orch.config_dir, &project, None)
            .unwrap()
            .unwrap();
        let huge = operator_save::stage_ignored(&skills.join("huge"));
        let read = staged.join(".cairn/skills/huge/SKILL.md").exists();
        (
            huge,
            read,
            operator_save::stage_ignored(&skills.join("linked")),
        )
    })
    .await;
    drop(save);
    let huge = asked.0.expect_err("past the bound");
    assert_eq!(
        huge,
        "Not saved: git ignores .cairn/skills/huge in proj, and changing it from Settings would mean reading more than 4 MB or 200 files from it, the most one save reads from files git does not version. Edit it directly. Nothing was changed."
    );
    assert!(!asked.1, "nothing of it was read");
    let linked = asked.2.expect_err("a link is not followed");
    assert!(
        linked.starts_with("Not saved: .cairn/skills/linked in proj is a link."),
        "{linked}"
    );

    let refused = save_file(&fx, "skills/mine/SKILL.md", "from settings\n")
        .await
        .expect_err("an unread ignored file is not replaced");
    assert!(
        refused.starts_with(
            "Not saved: .cairn/skills/mine/SKILL.md already exists in proj in a folder git ignores, and this save would have replaced it without reading it."
        ),
        "{refused}"
    );
    assert_eq!(
        std::fs::read_to_string(skills.join("mine/SKILL.md")).unwrap(),
        "mine\n"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_landing_that_adds_a_file_the_operator_holds_untracked_keeps_his_file() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core_base::services::RealGitClient).await;
    let repo = fx._proj.path().to_path_buf();
    use_checkout_only(&fx);
    let child = fx._wts.path().join("child");
    std::fs::write(child.join("added.rs"), "from the pull request\n").unwrap();
    cairn_core_base::jj::seal(&fx.jj, &child, "adds added.rs", None).unwrap();
    std::fs::write(repo.join("added.rs"), "the operator's own\n").unwrap();

    retarget(&fx, "main").await;
    let mut ctx = fx.ctx.clone();
    ctx.target_branch = "main".to_string();
    ctx.mr.is_local = true;
    let landed = land_on_default(
        &fx.orch,
        "job-src",
        &LandingSubject::from(&ctx),
        "squash",
        None,
        &JOURNAL,
    )
    .await
    .expect("the pull request lands")
    .landed_commit
    .expect("the landing names its commit");
    assert_eq!(git_stdout(&repo, &["rev-parse", "main"]), landed);
    assert_eq!(
        git_stdout(&repo, &["show", &format!("{landed}:added.rs")]),
        "from the pull request"
    );
    assert_eq!(
        std::fs::read_to_string(repo.join("added.rs")).unwrap(),
        "the operator's own\n"
    );

    let reconcile = || {
        crate::actions::merge::reconcile_project_checkout(
            &fx.orch,
            "proj-1",
            repo.to_str().unwrap(),
            "main",
            "main",
            cairn_core::internal::orchestrator::landing::checkout::CheckoutReconciliation::RepairLocalFold,
            true,
        )
    };
    reconcile().await;
    let stranded = |fx: &MergeFixture| -> Vec<cairn_core::notifications::Hold> {
        fx.orch
            .hold_sources()
            .holds_for("proj-1")
            .into_iter()
            .filter(|(source, _)| *source == "stranded_checkout")
            .map(|(_, hold)| hold)
            .collect()
    };
    let held = stranded(&fx);
    assert_eq!(held.len(), 1, "{held:?}");
    assert_eq!(
        held[0].reason,
        "proj's checkout was left on the previous commit because main now adds files where you have added.rs, which git does not track. Move it aside, then run `git checkout main`."
    );
    assert_eq!(held[0].released_at, None);
    reconcile().await;
    assert_eq!(stranded(&fx), held);

    let refused = save_file(&fx, "config.yaml", "checks: {}\n")
        .await
        .expect_err("a stranded checkout refuses the save");
    assert!(
        refused.contains(
            "was left on the previous commit because main now adds files where you have added.rs, which git does not track. Move it aside, then run `git checkout main`, then save again."
        ),
        "{refused}"
    );

    std::fs::remove_file(repo.join("added.rs")).unwrap();
    reconcile().await;
    assert_eq!(
        git_stdout(&repo, &["symbolic-ref", "--short", "HEAD"]),
        "main"
    );
    let released = stranded(&fx);
    assert_eq!(released.len(), 1);
    assert!(released[0].released_at.is_some(), "{released:?}");
}

async fn save_with(
    fx: &MergeFixture,
    stage: impl FnOnce(&Path),
) -> Result<Option<operator_save::OperatorSaveReceipt>, String> {
    let project = ProjectSourceContext::load_in(&fx.orch.db.local, &fx.orch.config_dir, "proj-1")
        .await
        .unwrap();
    let (staged, save) = operator_save::scope(operator(), async {
        operator_save::staged_settings_checkout(&fx.orch.config_dir, &project, None)
            .map(|staged| stage(&staged.unwrap()))
    })
    .await;
    staged.unwrap();
    save.finish(&fx.orch, "cairn: save").await
}

#[cfg(unix)]
fn entries(dir: &Path) -> std::collections::BTreeMap<String, Vec<u8>> {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let bytes = std::fs::read(entry.path()).unwrap_or_default();
            (entry.file_name().to_string_lossy().into_owned(), bytes)
        })
        .collect()
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_settings_save_through_a_linked_cairn_folder_is_refused() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core_base::services::RealGitClient).await;
    use_checkout_only(&fx);
    let repo = fx._proj.path().to_path_buf();
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(outside.path().join("config.yaml"), "setupCommands: []\n").unwrap();
    std::fs::write(outside.path().join(".cairn-save-x"), "theirs\n").unwrap();
    std::os::unix::fs::symlink(outside.path(), repo.join(".cairn")).unwrap();
    // WHY: with the link committed, git answers "not tracked" for a path behind it rather than failing.
    git_stdout(&repo, &["checkout", "-q", "-b", "side"]);
    git_stdout(&repo, &["add", ".cairn"]);
    git_stdout(&repo, &["commit", "-qm", "link .cairn"]);
    let untouched = entries(outside.path());

    let project = ProjectSourceContext::load_in(&fx.orch.db.local, &fx.orch.config_dir, "proj-1")
        .await
        .unwrap();
    let (staged, save) = operator_save::scope(operator(), async {
        operator_save::mutate_in_tree_settings_at_revision(
            &fx.orch.config_dir,
            &project,
            None,
            |settings| {
                settings.setup_commands = Some(vec!["bun install".into()]);
                Ok(())
            },
        )
    })
    .await;
    let refused = match staged {
        Err(refused) => refused,
        Ok(()) => save
            .finish(&fx.orch, "cairn: update project settings")
            .await
            .expect_err("a save through a link is refused"),
    };
    assert!(
        refused.starts_with("Not saved: .cairn in proj is a link."),
        "{refused}"
    );
    assert!(refused.ends_with("Nothing was changed."), "{refused}");
    assert_eq!(entries(outside.path()), untouched);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_new_definition_under_a_linked_kind_folder_is_refused() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core_base::services::RealGitClient).await;
    use_checkout_only(&fx);
    let repo = fx._proj.path().to_path_buf();
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(outside.path().join("theirs.md"), "theirs\n").unwrap();
    std::fs::create_dir_all(repo.join(".cairn")).unwrap();
    std::os::unix::fs::symlink(outside.path(), repo.join(".cairn/agents")).unwrap();
    git_stdout(&repo, &["checkout", "-q", "-b", "side"]);
    git_stdout(&repo, &["add", ".cairn/agents"]);
    git_stdout(&repo, &["commit", "-qm", "link .cairn/agents"]);
    let untouched = entries(outside.path());

    let refused = save_file(&fx, "agents/new.md", "new\n")
        .await
        .expect_err("a write behind a link is refused");
    assert!(
        refused.starts_with("Not saved: .cairn/agents in proj is a link."),
        "{refused}"
    );
    assert!(refused.ends_with("Nothing was changed."), "{refused}");
    assert_eq!(entries(outside.path()), untouched);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_new_definition_under_an_untracked_link_on_the_default_branch_is_refused() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core_base::services::RealGitClient).await;
    use_checkout_only(&fx);
    let repo = fx._proj.path().to_path_buf();
    let base = cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(outside.path().join("theirs.md"), "theirs\n").unwrap();
    std::fs::create_dir_all(repo.join(".cairn")).unwrap();
    std::os::unix::fs::symlink(outside.path(), repo.join(".cairn/agents")).unwrap();
    let untouched = entries(outside.path());

    let refused = save_file(&fx, "agents/new.md", "new\n")
        .await
        .expect_err("a write behind a link is refused");
    assert!(
        refused.starts_with("Not saved: .cairn/agents in proj is a link."),
        "{refused}"
    );
    assert!(refused.ends_with("Nothing was changed."), "{refused}");
    assert_eq!(entries(outside.path()), untouched);
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), base);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_save_into_a_linked_cairn_folder_outside_git_is_refused() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core_base::services::RealGitClient).await;
    let plain = tempfile::tempdir().unwrap();
    let repo = plain.path();
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(outside.path().join("config.yaml"), "setupCommands: []\n").unwrap();
    std::os::unix::fs::symlink(outside.path(), repo.join(".cairn")).unwrap();
    let untouched = entries(outside.path());

    let project = ProjectSourceContext {
        checkout: repo.to_path_buf(),
        ..ProjectSourceContext::load_in(&fx.orch.db.local, &fx.orch.config_dir, "proj-1")
            .await
            .unwrap()
    };
    let (staged, save) = operator_save::scope(operator(), async {
        operator_save::staged_settings_checkout(&fx.orch.config_dir, &project, None)
    })
    .await;
    let refused = staged.expect_err("a save behind a link is refused");
    assert!(
        refused.starts_with("Not saved: .cairn in proj is a link."),
        "{refused}"
    );
    assert!(refused.ends_with("Nothing was changed."), "{refused}");
    assert_eq!(
        save.finish(&fx.orch, "cairn: save").await,
        Ok(None),
        "nothing is staged, so nothing is made real"
    );
    assert_eq!(entries(outside.path()), untouched);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_agent_behind_a_linked_kind_folder_is_neither_edited_nor_deleted() {
    let Some(bin) = jj_bin() else { return };
    let fx = ignoring(&bin, "agents").await;
    let repo = fx._proj.path().to_path_buf();
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(outside.path().join("mine.md"), AGENT).unwrap();
    std::os::unix::fs::symlink(outside.path(), repo.join(".cairn/agents")).unwrap();
    let untouched = entries(outside.path());

    let (edited, save) = operator_save::scope(operator(), async {
        fx.orch.update_agent_config(
            "mine",
            cairn_core::models::UpdateAgentConfig {
                description: Some("edited in Settings".into()),
                ..Default::default()
            },
            Some("proj-1"),
            None,
            None,
        )
    })
    .await;
    drop(save);
    assert_eq!(
        edited.expect_err("the linked definition is not editable"),
        "Agent not found: mine"
    );

    let (deleted, save) = operator_save::scope(operator(), async {
        fx.orch
            .delete_agent_config("mine", Some("proj-1"), None, None)
    })
    .await;
    drop(save);
    assert_eq!(
        deleted.expect_err("the linked definition is not deletable"),
        "Agent not found in project proj: mine"
    );
    assert_eq!(entries(outside.path()), untouched);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_ignored_package_of_more_than_200_files_is_refused() {
    let Some(bin) = jj_bin() else { return };
    let fx = ignoring(&bin, "skills").await;
    use_checkout_only(&fx);
    let repo = fx._proj.path().to_path_buf();
    let package = repo.join(".cairn/skills/many");
    std::fs::create_dir_all(package.join("references")).unwrap();
    std::fs::write(package.join("SKILL.md"), "---\nname: many\n---\n").unwrap();
    for n in 0..200 {
        std::fs::write(package.join(format!("references/{n}.md")), "x\n").unwrap();
    }
    let project = ProjectSourceContext::load_in(&fx.orch.db.local, &fx.orch.config_dir, "proj-1")
        .await
        .unwrap();
    let (asked, save) = operator_save::scope(operator(), async {
        let staged = operator_save::staged_settings_checkout(&fx.orch.config_dir, &project, None)
            .unwrap()
            .unwrap();
        let refused = operator_save::stage_ignored(&package);
        (refused, staged.join(".cairn/skills/many").exists())
    })
    .await;
    drop(save);
    let refused = asked.0.expect_err("201 files is past the bound");
    assert!(
        refused.starts_with("Not saved: git ignores .cairn/skills/many in proj, and changing it from Settings would mean reading more than 4 MB or 200 files from it"),
        "{refused}"
    );
    assert!(!asked.1, "nothing of it was read");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_path_git_cannot_classify_is_not_treated_as_ignored() {
    let Some(bin) = jj_bin() else { return };
    let fx = ignoring(&bin, "agents").await;
    use_checkout_only(&fx);
    let repo = fx._proj.path().to_path_buf();
    let agent = repo.join(".cairn/agents/mine.md");
    std::fs::create_dir_all(agent.parent().unwrap()).unwrap();
    std::fs::write(&agent, AGENT).unwrap();
    let config = repo.join(".git/config");
    let kept = std::fs::read(&config).unwrap();

    let refused = save_with(&fx, |staged| {
        operator_save::stage_ignored(&agent).unwrap();
        std::fs::write(staged.join(".cairn/agents/mine.md"), "from settings\n").unwrap();
        std::fs::write(&config, "[core\n").unwrap();
    })
    .await
    .expect_err("an unclassifiable path is refused");
    std::fs::write(&config, kept).unwrap();
    assert!(refused.starts_with("Not saved:"), "{refused}");
    assert!(refused.contains("could not be read with git"), "{refused}");
    assert_eq!(std::fs::read_to_string(&agent).unwrap(), AGENT);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn settings_edit_and_reset_the_recorded_library_without_moving_the_checkout() {
    let Some(bin) = jj_bin() else { return };
    let path = ".cairn/agents/recorded.md";
    let local = ".cairn/agents/local.md";
    let stale = AGENT.replace("the operator's own", "stale in checkout");
    let fx = setup_clean_merge_seeded(
        &bin,
        cairn_core_base::services::RealGitClient,
        &[
            (".gitignore", ".cairn/agents/local.md\n"),
            (path, stale.as_str()),
        ],
    )
    .await;
    cairn_core::projects::library_trust::trust_for_test(&fx.orch.db.local, "proj-1").await;
    let repo = fx._proj.path();
    let publishing_checkout = tempfile::tempdir().unwrap();
    let writer = publishing_checkout.path();
    git(
        writer,
        &[
            "clone",
            "-q",
            "-b",
            "main",
            fx.origin_path.to_str().unwrap(),
            ".",
        ],
    );
    std::fs::write(
        writer.join(path),
        AGENT.replace("the operator's own", "recorded upstream"),
    )
    .unwrap();
    git(writer, &["add", path]);
    git(
        writer,
        &[
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.org",
            "commit",
            "-qm",
            "recorded upstream",
        ],
    );
    git(writer, &["push", "-q", "origin", "main"]);
    let upstream = git_stdout(writer, &["rev-parse", "HEAD"]);
    git(repo, &["fetch", "-q", "origin"]);
    cairn_core_base::jj::import_git(&fx.jj, &fx.store).unwrap();

    git(repo, &["checkout", "-qb", "operator-work"]);
    std::fs::write(repo.join(local), AGENT).unwrap();
    std::fs::write(repo.join("seed.rs"), "local work in progress\n").unwrap();
    let refs = || {
        git_stdout(
            repo,
            &[
                "for-each-ref",
                "--format=%(refname) %(objectname)",
                "refs/heads",
            ],
        )
    };
    let branches = refs();
    let head = git_stdout(repo, &["rev-parse", "HEAD"]);
    assert_ne!(head, upstream);
    let project_id = Some("proj-1");
    let read = |id: &str| fx.orch.get_agent_config(id, project_id).unwrap().unwrap();
    assert_eq!(read("recorded").description, "recorded upstream");
    let workspace = fx.orch.config_dir.join("agents");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::write(
        workspace.join("recorded.md"),
        AGENT.replace("the operator's own", "workspace fallback"),
    )
    .unwrap();

    for (id, outcome) in [
        ("recorded", operator_save::SaveOutcome::Committed),
        ("local", operator_save::SaveOutcome::Written),
    ] {
        let (edited, save) = operator_save::scope(operator(), async {
            if id == "recorded" {
                let project =
                    ProjectSourceContext::load_in(&fx.orch.db.local, &fx.orch.config_dir, "proj-1")
                        .await
                        .unwrap();
                operator_save::mutate_in_tree_settings_at_revision(
                    &fx.orch.config_dir,
                    &project,
                    Some(&upstream),
                    |settings| {
                        settings.setup_commands = Some(vec!["bun install".into()]);
                        Ok(())
                    },
                )
                .unwrap();
            }
            fx.orch.update_agent_config(
                id,
                cairn_core::models::UpdateAgentConfig {
                    description: Some("edited through Settings".into()),
                    ..Default::default()
                },
                project_id,
                None,
                None,
            )
        })
        .await;
        edited.unwrap();
        let receipt = save
            .finish(&fx.orch, "cairn: update agent")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(receipt.outcome, outcome, "{receipt:?}");
        assert_eq!(receipt.published, id == "recorded", "{receipt:?}");
        if let Some(commit) = receipt.commit {
            assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), commit);
            assert_eq!(parents_of(&fx, &commit), vec![upstream.clone()]);
            assert_eq!(receipt.files, [path, ".cairn/config.yaml"]);
            assert!(
                git_stdout(&fx.origin_path, &["show", "main:.cairn/config.yaml"])
                    .contains("bun install")
            );
            assert!(!repo.join(".cairn/config.yaml").exists());
            assert!(
                git_stdout(&fx.origin_path, &["show", &format!("{commit}:{path}")])
                    .contains("edited through Settings")
            );
        }
        assert_eq!(read(id).description, "edited through Settings");
    }

    let (reset, save) = operator_save::scope(operator(), async {
        fx.orch
            .delete_agent_config("recorded", project_id, None, None)
    })
    .await;
    reset.unwrap();
    let receipt = save
        .finish(&fx.orch, "cairn: reset agent")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(receipt.outcome, operator_save::SaveOutcome::Committed);
    assert!(receipt.published, "{receipt:?}");
    assert!(
        receipt
            .summary
            .contains("The workspace definition of `recorded` now applies."),
        "{receipt:?}"
    );
    let landed = receipt.commit.unwrap();
    drop(save);
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), landed);
    assert_eq!(
        git_stdout(
            &fx.origin_path,
            &["ls-tree", "-r", &landed, "--", path, local]
        ),
        ""
    );
    assert_eq!(read("recorded").description, "workspace fallback");
    assert_eq!(read("local").description, "edited through Settings");
    assert_eq!(refs(), branches);
    assert_eq!(git_stdout(repo, &["rev-parse", "HEAD"]), head);
    assert_eq!(
        git_stdout(repo, &["symbolic-ref", "--short", "HEAD"]),
        "operator-work"
    );
    assert_eq!(std::fs::read_to_string(repo.join(path)).unwrap(), stale);
    assert_eq!(
        std::fs::read_to_string(repo.join("seed.rs")).unwrap(),
        "local work in progress\n"
    );
    assert!(std::fs::read_to_string(repo.join(local))
        .unwrap()
        .contains("edited through Settings"));

    let (reset, save) = operator_save::scope(operator(), async {
        fx.orch.delete_agent_config("local", project_id, None, None)
    })
    .await;
    reset.unwrap();
    let receipt = save
        .finish(&fx.orch, "cairn: reset ignored agent")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(receipt.outcome, operator_save::SaveOutcome::Written);
    assert!(!receipt.published, "{receipt:?}");
    assert!(receipt.commit.is_none(), "{receipt:?}");
    assert!(
        receipt.summary.contains("Nothing defines `local` anymore."),
        "{receipt:?}"
    );
    assert!(fx
        .orch
        .get_agent_config("local", project_id)
        .unwrap()
        .is_none());
    assert!(!repo.join(local).exists());
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), landed);
    assert_eq!(refs(), branches);
    assert_eq!(git_stdout(repo, &["rev-parse", "HEAD"]), head);
}
