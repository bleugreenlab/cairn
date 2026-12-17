//! The operator's own Settings save on a checkout of the project's default
//! branch, end to end on a store backed by a remote: the save lands the way any
//! change reaches `main` (published to origin, so the store's `main` never sits
//! ahead of origin by a commit no landing produced), the operator's unrelated
//! uncommitted work survives, and the next landing onto `main` lands.

use super::*;
use crate::actions::default_landing::land_on_default;
use cairn_core::config::operator_save;
use cairn_core::config::project_source_context::ProjectSourceContext;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_operator_save_on_the_default_branch_lands_and_leaves_main_landable() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core::internal::services::RealGitClient).await;
    let repo = fx._proj.path().to_path_buf();
    let base = cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    // Work the operator has not committed, in a file the save does not touch.
    std::fs::write(repo.join("seed.rs"), "unsaved work\n").unwrap();

    let project = ProjectSourceContext::load_in(&fx.orch.db.local, &fx.orch.config_dir, "proj-1")
        .await
        .unwrap();
    let operator = cairn_common::identity::PrincipalRef::Machine {
        device_id: "device-1".into(),
    };
    let (staged, save) = operator_save::scope(operator, async {
        operator_save::mutate_in_tree_settings(&project, |settings| {
            settings.setup_commands = Some(vec!["bun install".into()]);
            Ok(())
        })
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
    assert!(receipt.summary.contains(&commit[..10]), "{receipt:?}");
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), commit);
    assert_eq!(
        cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, "main").as_deref(),
        Some(commit.as_str())
    );
    assert_eq!(parents_of(&fx, &commit), vec![base]);
    assert!(
        git_stdout(&repo, &["log", "-1", "--format=%B", &commit])
            .contains("Cairn-Operator-Save: {\"kind\":\"machine\""),
        "the commit names who saved it"
    );

    // The checkout is on `main` at the landed commit, with the saved file and
    // the operator's unrelated edit both in place.
    assert_eq!(
        git_stdout(&repo, &["symbolic-ref", "--short", "HEAD"]),
        "main"
    );
    assert_eq!(git_stdout(&repo, &["rev-parse", "HEAD"]), commit);
    assert!(std::fs::read_to_string(repo.join(".cairn/config.yaml"))
        .unwrap()
        .contains("bun install"));
    assert_eq!(
        std::fs::read_to_string(repo.join("seed.rs")).unwrap(),
        "unsaved work\n"
    );

    // Nothing sits on `main` that no landing produced: base carry accepts it.
    cairn_core::internal::orchestrator::unlanded_default::refuse_base_carry(
        &fx.orch.db.local,
        "proj-1",
        &repo,
        &fx.store,
        "main",
    )
    .await
    .expect("base carry onto the saved main is accepted");

    // And the next landing onto `main` lands on top of the save.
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

/// A save whose file is itself dirty in the checkout is refused in a person's
/// words, naming the file, and nothing lands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_operator_save_over_its_own_uncommitted_file_is_refused() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_seeded(
        &bin,
        cairn_core::internal::services::RealGitClient,
        &[(".cairn/config.yaml", "setupCommands: []\n")],
    )
    .await;
    let repo = fx._proj.path().to_path_buf();
    let base = cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    std::fs::write(repo.join(".cairn/config.yaml"), "setupCommands: [mine]\n").unwrap();
    let project = ProjectSourceContext::load_in(&fx.orch.db.local, &fx.orch.config_dir, "proj-1")
        .await
        .unwrap();
    let operator = cairn_common::identity::PrincipalRef::Machine {
        device_id: "device-1".into(),
    };
    let (staged, save) = operator_save::scope(operator, async {
        operator_save::mutate_in_tree_settings(&project, |settings| {
            settings.checks = None;
            settings.setup_commands = Some(vec!["theirs".into()]);
            Ok(())
        })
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

/// One operator save that writes `file` under `.cairn/`.
async fn save_file(
    fx: &MergeFixture,
    file: &str,
    content: &str,
) -> Result<Option<operator_save::OperatorSaveReceipt>, String> {
    let project = ProjectSourceContext::load_in(&fx.orch.db.local, &fx.orch.config_dir, "proj-1")
        .await
        .unwrap();
    let (staged, save) = operator_save::scope(operator(), async {
        operator_save::staged_checkout(&project).map(|staged| {
            let path = staged.unwrap().join(".cairn").join(file);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, content).unwrap();
        })
    })
    .await;
    staged.unwrap();
    save.finish(&fx.orch, "cairn: save").await
}

/// A save that landed but was cut off before the checkout moved left its
/// branch and a checkout detached at that commit's parent. The next save
/// finishes it, retires the branch, says so, and lands its own change.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn the_next_save_finishes_a_save_interrupted_after_it_landed() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core::internal::services::RealGitClient).await;
    let repo = fx._proj.path().to_path_buf();
    let base = cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    let first = save_file(&fx, "config.yaml", "setupCommands: [a]\n")
        .await
        .unwrap()
        .unwrap()
        .commit
        .unwrap();
    // What an interruption between the landing and the checkout leaves.
    let marker = "request/operator-save-interrupted";
    cairn_core::internal::jj::create_bookmark_expecting_absent(&fx.store, marker, &first).unwrap();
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
        cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, marker),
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

/// A HEAD the operator detached himself, with no save branch behind it, keeps
/// the plain refusal and is left exactly where it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_detached_head_no_save_left_is_refused_and_untouched() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core::internal::services::RealGitClient).await;
    let repo = fx._proj.path().to_path_buf();
    let base = cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    git(&repo, &["checkout", "-q", "--detach", &base]);
    let refused = save_file(&fx, "config.yaml", "checks: {}\n")
        .await
        .expect_err("a detached HEAD refuses");
    assert!(refused.contains("its HEAD is detached"), "{refused}");
    assert!(!refused.contains("previous Settings save"), "{refused}");
    assert_eq!(git_stdout(&repo, &["rev-parse", "HEAD"]), base);
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), base);
}

/// A save branch whose commit never reached `main` is left alone and named in
/// the refusal: nothing from it landed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_save_branch_that_never_landed_is_left_alone_and_reported() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core::internal::services::RealGitClient).await;
    let repo = fx._proj.path().to_path_buf();
    let base = cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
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
    cairn_core::internal::jj::create_bookmark_expecting_absent(&fx.store, marker, &unlanded)
        .unwrap();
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
        cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, marker).as_deref(),
        Some(unlanded.as_str())
    );
    assert_eq!(git_stdout(&repo, &["rev-parse", "HEAD"]), base);
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), base);
}

/// A change to the same file that lands on `main` between the save's staging
/// and its landing refuses the save; that change survives and nothing lands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_same_file_landing_between_stage_and_finish_refuses_the_save() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_seeded(
        &bin,
        cairn_core::internal::services::RealGitClient,
        &[(".cairn/config.yaml", "setupCommands: []\n")],
    )
    .await;
    let repo = fx._proj.path().to_path_buf();
    let project = ProjectSourceContext::load_in(&fx.orch.db.local, &fx.orch.config_dir, "proj-1")
        .await
        .unwrap();
    let (staged, save) = operator_save::scope(operator(), async {
        operator_save::mutate_in_tree_settings(&project, |settings| {
            settings.setup_commands = Some(vec!["mine".into()]);
            Ok(())
        })
    })
    .await;
    staged.unwrap();
    std::fs::write(repo.join(".cairn/config.yaml"), "setupCommands: [theirs]\n").unwrap();
    git(&repo, &["commit", "-q", "-am", "theirs"]);
    cairn_core::internal::jj::import_git(&fx.jj, &fx.store).unwrap();
    let theirs = git_stdout(&repo, &["rev-parse", "HEAD"]);
    assert_eq!(
        cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, "main").as_deref(),
        Some(theirs.as_str())
    );

    let refused = save
        .finish(&fx.orch, "cairn: update project settings")
        .await
        .expect_err("the moved file refuses the save");
    assert!(
        refused.starts_with("Not saved: .cairn/config.yaml changed in proj since this save began"),
        "{refused}"
    );
    assert_eq!(
        cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, "main").as_deref(),
        Some(theirs.as_str())
    );
    assert_eq!(
        std::fs::read_to_string(repo.join(".cairn/config.yaml")).unwrap(),
        "setupCommands: [theirs]\n"
    );
}

/// Two saves to one project at once run one after the other: the second
/// starts from what the first landed, so neither reverts the other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn two_saves_at_once_both_land_and_neither_reverts_the_other() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core::internal::services::RealGitClient).await;
    let repo = fx._proj.path().to_path_buf();
    let project = ProjectSourceContext::load_in(&fx.orch.db.local, &fx.orch.config_dir, "proj-1")
        .await
        .unwrap();
    let add = |command: &'static str| {
        let project = project.clone();
        let orch = fx.orch.clone();
        async move {
            let (staged, save) = operator_save::scope(operator(), async {
                operator_save::mutate_in_tree_settings(&project, |settings| {
                    settings
                        .setup_commands
                        .get_or_insert_with(Vec::new)
                        .push(command.to_string());
                    Ok(())
                })
            })
            .await;
            staged?;
            save.finish(&orch, "cairn: update project settings").await
        }
    };
    let (first, second) = tokio::join!(add("one"), add("two"));
    first.expect("the first save lands").unwrap();
    second.expect("the second save lands").unwrap();
    let config = std::fs::read_to_string(repo.join(".cairn/config.yaml")).unwrap();
    assert!(config.contains("one") && config.contains("two"), "{config}");
}

/// One operator save that adds `command` to the project's setup commands.
async fn save_setup(
    fx: &MergeFixture,
    command: &str,
) -> Result<Option<operator_save::OperatorSaveReceipt>, String> {
    let project = ProjectSourceContext::load_in(&fx.orch.db.local, &fx.orch.config_dir, "proj-1")
        .await
        .unwrap();
    let (staged, save) = operator_save::scope(operator(), async {
        operator_save::mutate_in_tree_settings(&project, |settings| {
            settings
                .setup_commands
                .get_or_insert_with(Vec::new)
                .push(command.to_string());
            Ok(())
        })
    })
    .await;
    staged?;
    save.finish(&fx.orch, "cairn: update project settings")
        .await
}

/// A project that has git ignore `.cairn/` (become-md): the save starts from
/// the operator's own config, writes the result in place, commits nothing and
/// publishes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_ignored_config_on_the_default_branch_is_written_in_place_and_never_committed() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_seeded(
        &bin,
        cairn_core::internal::services::RealGitClient,
        &[(".gitignore", ".cairn/\n")],
    )
    .await;
    let repo = fx._proj.path().to_path_buf();
    let base = cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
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
        cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, "main").as_deref(),
        Some(base.as_str())
    );
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), base);
}

/// An ignored folder beside a versioned config: the config lands, the
/// ignored definition is written in place and is not in the commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_ignored_folder_beside_a_versioned_config_is_written_and_kept_out_of_the_commit() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_seeded(
        &bin,
        cairn_core::internal::services::RealGitClient,
        &[
            (".gitignore", ".cairn/agents/\n"),
            (".cairn/config.yaml", "setupCommands: []\n"),
        ],
    )
    .await;
    let repo = fx._proj.path().to_path_buf();
    let project = ProjectSourceContext::load_in(&fx.orch.db.local, &fx.orch.config_dir, "proj-1")
        .await
        .unwrap();
    let (staged, save) = operator_save::scope(operator(), async {
        operator_save::mutate_in_tree_settings(&project, |settings| {
            settings.setup_commands = Some(vec!["bun install".into()]);
            Ok(())
        })?;
        let staged = operator_save::staged_checkout(&project)?.unwrap();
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

/// An untracked config on the default branch (seven projects today) is not
/// refused: its first commit carries it whole, the reply says so, and the
/// checkout moves onto it even with other uncommitted work in place.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_untracked_config_on_the_default_branch_is_committed_whole() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core::internal::services::RealGitClient).await;
    let repo = fx._proj.path().to_path_buf();
    std::fs::create_dir_all(repo.join(".cairn")).unwrap();
    std::fs::write(repo.join(".cairn/config.yaml"), "defaultBranch: main\n").unwrap();
    // Other uncommitted work keeps the landing's own checkout repair from
    // running, so the save moves the checkout itself.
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

/// `main` moves between the save's commit and its landing: the landing comes
/// back `BaseMoved`, the save rebuilds on the new tip, and lands there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_save_whose_tip_moves_before_landing_rebuilds_and_lands_on_the_new_tip() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core::internal::services::RealGitClient).await;
    let repo = fx._proj.path().to_path_buf();
    let moved = std::sync::Arc::new(std::sync::Mutex::new(None::<String>));
    {
        let (repo, jj, store, moved) =
            (repo.clone(), fx.jj.clone(), fx.store.clone(), moved.clone());
        cairn_core::config::operator_save::before_landing::set(move || {
            let mut moved = moved.lock().unwrap();
            if moved.is_some() {
                return;
            }
            std::fs::write(repo.join("other.rs"), "elsewhere\n").unwrap();
            git(&repo, &["add", "other.rs"]);
            git(&repo, &["commit", "-q", "-m", "elsewhere"]);
            git(&repo, &["push", "-q", "origin", "main"]);
            cairn_core::internal::jj::import_git(&jj, &store).unwrap();
            *moved = Some(git_stdout(&repo, &["rev-parse", "HEAD"]));
        });
    }
    let saved = save_setup(&fx, "bun install").await;
    cairn_core::config::operator_save::before_landing::clear();
    let receipt = saved.expect("the save lands on the moved tip").unwrap();
    let landed = receipt.commit.unwrap();
    let moved = moved.lock().unwrap().clone().expect("main moved");
    assert_eq!(parents_of(&fx, &landed), vec![moved]);
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), landed);
}

/// A commit on `base` with `message`, dated two days ago.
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

/// Save branches older than a day are swept by the next save, landed or not:
/// a landed one is retired, an unlanded one whose publication nothing holds is
/// discarded.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_save_sweeps_day_old_save_branches_landed_or_not() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core::internal::services::RealGitClient).await;
    let repo = fx._proj.path().to_path_buf();
    let base = cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
    let landed = old_commit(
        &repo,
        &base,
        &format!(
            "old save\n\n{}",
            cairn_core::internal::jj::request_attempt_trailer("operator-save-oldlanded")
        ),
    );
    git(&repo, &["merge", "-q", "--ff-only", &landed]);
    git(&repo, &["push", "-q", "origin", "main"]);
    cairn_core::internal::jj::import_git(&fx.jj, &fx.store).unwrap();
    let unlanded = old_commit(
        &repo,
        &landed,
        &format!(
            "refused save\n\n{}",
            cairn_core::internal::jj::request_attempt_trailer("operator-save-oldunlanded")
        ),
    );
    let markers = [
        ("request/operator-save-oldlanded", landed.as_str()),
        ("request/operator-save-oldunlanded", unlanded.as_str()),
    ];
    for (marker, commit) in markers {
        cairn_core::internal::jj::create_bookmark_expecting_absent(&fx.store, marker, commit)
            .unwrap();
    }

    save_setup(&fx, "bun install").await.unwrap().unwrap();
    for (marker, _) in markers {
        assert_eq!(
            cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, marker),
            None,
            "{marker}"
        );
    }
}

/// The common shape of an untracked config: nothing else uncommitted, so the
/// landing's own checkout repair would run. It declines (the landed file is
/// not the operator's bytes), and the save's checked switch takes the checkout
/// onto the landed commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_untracked_config_on_a_clean_default_checkout_lands_and_is_checked_out() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core::internal::services::RealGitClient).await;
    let repo = fx._proj.path().to_path_buf();
    std::fs::create_dir_all(repo.join(".cairn")).unwrap();
    std::fs::write(repo.join(".cairn/config.yaml"), "defaultBranch: main\n").unwrap();

    let receipt = save_setup(&fx, "bun install").await.unwrap().unwrap();
    let commit = receipt.commit.clone().expect("committed");
    assert!(receipt.warnings.is_empty(), "{receipt:?}");
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), commit);
    assert_eq!(
        git_stdout(&repo, &["symbolic-ref", "--short", "HEAD"]),
        "main"
    );
    assert_eq!(git_stdout(&repo, &["rev-parse", "HEAD"]), commit);
    assert_eq!(git_stdout(&repo, &["status", "--porcelain"]), "");
    let config = std::fs::read_to_string(repo.join(".cairn/config.yaml")).unwrap();
    assert!(
        config.contains("defaultBranch: main") && config.contains("bun install"),
        "{config}"
    );
}

/// An untracked config the operator edits while the save is landing keeps his
/// edit: the commit lands, his file is not replaced, and the reply says so.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_untracked_config_edited_during_the_landing_keeps_the_operators_bytes() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core::internal::services::RealGitClient).await;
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
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), commit);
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
    // The save's own landing raises no stranded-checkout hold: its receipt
    // already says what happened.
    assert!(fx
        .orch
        .hold_sources()
        .holds_for("proj-1")
        .iter()
        .all(|(source, _)| *source != "stranded_checkout"));
}

/// A file git ignores that appears while the save is landing is not
/// overwritten by the save's version of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_ignored_file_written_during_the_landing_is_left_as_it_is() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_seeded(
        &bin,
        cairn_core::internal::services::RealGitClient,
        &[
            (".gitignore", ".cairn/agents/\n"),
            (".cairn/config.yaml", "setupCommands: []\n"),
        ],
    )
    .await;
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

/// An ignored write that fails after the versioned files landed is a warning
/// on the landed receipt, and the effects the save deferred still run.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_ignored_write_failing_after_the_landing_is_a_warning_and_deferred_effects_run() {
    use std::os::unix::fs::PermissionsExt as _;
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_seeded(
        &bin,
        cairn_core::internal::services::RealGitClient,
        &[
            (".gitignore", ".cairn/agents/\n"),
            (".cairn/config.yaml", "setupCommands: []\n"),
        ],
    )
    .await;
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
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), commit);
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

/// Deleting a file git does not track removes it in place and says so; there
/// is nothing to commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn deleting_an_untracked_file_on_the_default_branch_removes_it() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core::internal::services::RealGitClient).await;
    let repo = fx._proj.path().to_path_buf();
    let base = cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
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

/// A checkout whose `.gitignore` covers `.cairn/<kind>/`, with a config the
/// project's git versions.
async fn ignoring(bin: &str, folder: &str) -> MergeFixture {
    let fx = setup_clean_merge_seeded(
        bin,
        cairn_core::internal::services::RealGitClient,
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

/// An agent in a folder git ignores (complib ignores `.cairn/agents/`) is
/// listed like any other, edited through the agent writer from the file on
/// disk, written in place and not committed; then deleted the same way.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_agent_in_an_ignored_folder_is_edited_and_deleted_in_place() {
    let Some(bin) = jj_bin() else { return };
    let fx = ignoring(&bin, "agents").await;
    let repo = fx._proj.path().to_path_buf();
    let base = cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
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

/// An ignored skill package (bgsite ignores `.cairn/skills/`) is read and
/// written by its own files only: not an 8 MB file or a link beside it in the
/// same ignored folder, not its own `node_modules`. Deleting it removes the
/// files it read and says the folder still holds what it did not.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_ignored_skill_package_is_read_and_written_alone() {
    let Some(bin) = jj_bin() else { return };
    let fx = ignoring(&bin, "skills").await;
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

/// A working file that changes after the save read it is not overwritten,
/// and the reply says why.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_ignored_file_that_changed_after_it_was_read_is_kept() {
    let Some(bin) = jj_bin() else { return };
    let fx = ignoring(&bin, "agents").await;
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

/// An ignored definition bigger than one save reads is refused before any of
/// it is read; a definition that is a link is refused, not followed; and a
/// create over an ignored file the save never read is refused.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn ignored_definitions_past_the_bound_or_behind_a_link_are_refused() {
    let Some(bin) = jj_bin() else { return };
    let fx = ignoring(&bin, "skills").await;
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
        let staged = operator_save::staged_checkout(&project).unwrap().unwrap();
        let huge = operator_save::stage_ignored(&skills.join("huge"));
        let read = staged.join(".cairn/skills/huge/SKILL.md").exists();
        (
            huge,
            read,
            operator_save::stage_ignored(&skills.join("linked")),
        )
    })
    .await;
    // Saves run one at a time: this one is over before the next begins.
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

/// Any landing onto the default branch, not only a Settings save: a pull
/// request that adds a file the operator holds untracked in his checkout with
/// other contents lands, and his file is not overwritten by the checkout
/// repair.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_landing_that_adds_a_file_the_operator_holds_untracked_keeps_his_file() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core::internal::services::RealGitClient).await;
    let repo = fx._proj.path().to_path_buf();
    let child = fx._wts.path().join("child");
    std::fs::write(child.join("added.rs"), "from the pull request\n").unwrap();
    cairn_core::internal::jj::seal(&fx.jj, &child, "adds added.rs", None).unwrap();
    std::fs::write(repo.join("added.rs"), "the operator's own\n").unwrap();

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
    .expect("the pull request lands")
    .landed_commit
    .expect("the landing names its commit");
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), landed);
    assert_eq!(
        git_stdout(&repo, &["show", &format!("{landed}:added.rs")]),
        "from the pull request"
    );
    assert_eq!(
        std::fs::read_to_string(repo.join("added.rs")).unwrap(),
        "the operator's own\n"
    );

    // The merge's post-merge reconciliation follows the landing, as the merge
    // action runs it. He is told once, in his notification center, what to do.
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
    // A later reconcile meets the same file and opens nothing new.
    reconcile().await;
    assert_eq!(stranded(&fx), held);

    // A Settings save meanwhile says the same, not the generic detached HEAD.
    let refused = save_file(&fx, "config.yaml", "checks: {}\n")
        .await
        .expect_err("a stranded checkout refuses the save");
    assert!(
        refused.contains(
            "was left on the previous commit because main now adds files where you have added.rs, which git does not track. Move it aside, then run `git checkout main`, then save again."
        ),
        "{refused}"
    );

    // Once the file is out of the way, the next reconcile moves the checkout
    // and releases the hold.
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

/// One operator save whose staged copy `stage` changes directly.
async fn save_with(
    fx: &MergeFixture,
    stage: impl FnOnce(&Path),
) -> Result<Option<operator_save::OperatorSaveReceipt>, String> {
    let project = ProjectSourceContext::load_in(&fx.orch.db.local, &fx.orch.config_dir, "proj-1")
        .await
        .unwrap();
    let (staged, save) = operator_save::scope(operator(), async {
        operator_save::staged_checkout(&project).map(|staged| stage(&staged.unwrap()))
    })
    .await;
    staged.unwrap();
    save.finish(&fx.orch, "cairn: save").await
}

/// Every entry in `dir`, by name: a link's target must hold exactly what it
/// held, with no temporary file left beside it.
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

/// A checkout whose `.cairn` is a link: a settings save on a branch other than
/// the default one is refused naming the link, and the folder it points to is
/// untouched (it used to be written through the link before the commit).
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_settings_save_through_a_linked_cairn_folder_is_refused() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core::internal::services::RealGitClient).await;
    let repo = fx._proj.path().to_path_buf();
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(outside.path().join("config.yaml"), "setupCommands: []\n").unwrap();
    // What a save's temporary-file sweep would delete, were it to follow the link.
    std::fs::write(outside.path().join(".cairn-save-x"), "theirs\n").unwrap();
    std::os::unix::fs::symlink(outside.path(), repo.join(".cairn")).unwrap();
    // Committed, as a cloned repository would carry it: git then answers
    // "not tracked" for a path behind it rather than failing.
    git_stdout(&repo, &["checkout", "-q", "-b", "side"]);
    git_stdout(&repo, &["add", ".cairn"]);
    git_stdout(&repo, &["commit", "-qm", "link .cairn"]);
    let untouched = entries(outside.path());

    let project = ProjectSourceContext::load_in(&fx.orch.db.local, &fx.orch.config_dir, "proj-1")
        .await
        .unwrap();
    let (staged, save) = operator_save::scope(operator(), async {
        operator_save::mutate_in_tree_settings(&project, |settings| {
            settings.setup_commands = Some(vec!["bun install".into()]);
            Ok(())
        })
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

/// A new definition under a linked kind folder, on a branch other than the
/// default one: refused naming the link, nothing written behind it.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_new_definition_under_a_linked_kind_folder_is_refused() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core::internal::services::RealGitClient).await;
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

/// The default branch, with the link untracked: the commit would build and
/// land, and the checkout repair would then write behind the link. Refused
/// before anything lands.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_new_definition_under_an_untracked_link_on_the_default_branch_is_refused() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core::internal::services::RealGitClient).await;
    let repo = fx._proj.path().to_path_buf();
    let base = cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap();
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

/// A project folder that is not a git work tree, whose `.cairn` is a link:
/// main's save copied everything behind the link and wrote back through it.
/// Refused, naming the link; the folder it points to is untouched.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_save_into_a_linked_cairn_folder_outside_git_is_refused() {
    let Some(bin) = jj_bin() else { return };
    let fx = setup_clean_merge_with_git(&bin, cairn_core::internal::services::RealGitClient).await;
    let repo = fx._proj.path().to_path_buf();
    std::fs::remove_dir_all(repo.join(".git")).unwrap();
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(outside.path().join("config.yaml"), "setupCommands: []\n").unwrap();
    std::os::unix::fs::symlink(outside.path(), repo.join(".cairn")).unwrap();
    let untouched = entries(outside.path());

    // Refused when the save first stages the project, before any writer runs.
    let project = ProjectSourceContext::load_in(&fx.orch.db.local, &fx.orch.config_dir, "proj-1")
        .await
        .unwrap();
    let (staged, save) = operator_save::scope(operator(), async {
        operator_save::staged_checkout(&project)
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

/// An ignored agent behind a linked kind folder, through the agent writer:
/// the edit and the delete are each refused naming the link, and nothing
/// behind it changes.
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
    let refused = edited.expect_err("the edit is refused");
    assert!(
        refused.starts_with("Not saved: .cairn/agents in proj is a link."),
        "{refused}"
    );

    let (deleted, save) = operator_save::scope(operator(), async {
        fx.orch
            .delete_agent_config("mine", Some("proj-1"), None, None)
    })
    .await;
    drop(save);
    let refused = deleted.expect_err("the delete is refused");
    assert!(
        refused.starts_with("Not saved: .cairn/agents in proj is a link."),
        "{refused}"
    );
    assert_eq!(entries(outside.path()), untouched);
}

/// Past the file bound (201 small files) is refused before anything is read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_ignored_package_of_more_than_200_files_is_refused() {
    let Some(bin) = jj_bin() else { return };
    let fx = ignoring(&bin, "skills").await;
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
        let staged = operator_save::staged_checkout(&project).unwrap().unwrap();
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

/// When git cannot answer whether a changed path is ignored, the save is
/// refused: the path is not written in place as if git ignored it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_path_git_cannot_classify_is_not_treated_as_ignored() {
    let Some(bin) = jj_bin() else { return };
    let fx = ignoring(&bin, "agents").await;
    let repo = fx._proj.path().to_path_buf();
    let agent = repo.join(".cairn/agents/mine.md");
    std::fs::create_dir_all(agent.parent().unwrap()).unwrap();
    std::fs::write(&agent, AGENT).unwrap();
    let config = repo.join(".git/config");
    let kept = std::fs::read(&config).unwrap();

    let refused = save_with(&fx, |staged| {
        operator_save::stage_ignored(&agent).unwrap();
        std::fs::write(staged.join(".cairn/agents/mine.md"), "from settings\n").unwrap();
        // git now fails on every command in this repository.
        std::fs::write(&config, "[core\n").unwrap();
    })
    .await
    .expect_err("an unclassifiable path is refused");
    std::fs::write(&config, kept).unwrap();
    assert!(refused.starts_with("Not saved:"), "{refused}");
    assert!(refused.contains("could not be read with git"), "{refused}");
    assert_eq!(std::fs::read_to_string(&agent).unwrap(), AGENT);
}
