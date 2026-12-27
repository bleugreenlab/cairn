use super::*;

fn git(dir: &Path, args: &[&str]) -> String {
    let output = crate::env::git()
        .args(args)
        .current_dir(dir)
        .output()
        .expect("git runs");
    assert!(
        output.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

fn checkout() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path();
    git(repo, &["init", "-q", "-b", "main"]);
    git(repo, &["config", "user.email", "t@e.com"]);
    git(repo, &["config", "user.name", "T"]);
    std::fs::create_dir_all(repo.join(".cairn")).unwrap();
    std::fs::write(repo.join(".cairn/config.yaml"), "setupCommands: []\n").unwrap();
    std::fs::write(repo.join("README"), "hi\n").unwrap();
    git(repo, &["add", "."]);
    git(repo, &["commit", "-q", "-m", "seed"]);
    dir
}

fn project(checkout: &Path) -> ProjectSourceContext {
    ProjectSourceContext {
        project_id: "p".into(),
        project_key: "demo".into(),
        checkout: checkout.to_path_buf(),
        workspace: None,
        stored_default_branch: None,
    }
}

fn operator() -> PrincipalRef {
    PrincipalRef::Machine {
        device_id: "device-1".into(),
    }
}

#[test]
fn a_checkout_mid_operation_or_detached_is_refused_in_a_persons_words() {
    let dir = checkout();
    let repo = dir.path();
    assert!(matches!(
        checkout_state(repo),
        Ok(CheckoutState::OnBranch { ref branch, .. }) if branch == "main"
    ));

    let git_dir = PathBuf::from(git(repo, &["rev-parse", "--absolute-git-dir"]));
    std::fs::write(git_dir.join("MERGE_HEAD"), "0".repeat(40)).unwrap();
    let refused = checkout_state(repo)
        .err()
        .expect("a merge in progress refuses");
    assert!(refused.contains("middle of a merge"), "{refused}");
    assert!(refused.contains("git client"), "{refused}");
    std::fs::remove_file(git_dir.join("MERGE_HEAD")).unwrap();

    let head = git(repo, &["rev-parse", "HEAD"]);
    git(repo, &["checkout", "-q", "--detach", &head]);
    let refused = checkout_state(repo).err().expect("a detached HEAD refuses");
    assert!(refused.contains("isn't on a branch"), "{refused}");
    assert!(!refused.contains("child issue"), "{refused}");

    let plain = tempfile::tempdir().unwrap();
    assert!(matches!(
        checkout_state(plain.path()),
        Ok(CheckoutState::Unversioned)
    ));
}

#[tokio::test]
async fn only_a_save_in_scope_stages_and_the_checkout_waits_for_finish() {
    let dir = checkout();
    let ctx = project(dir.path());
    assert_eq!(staged_checkout(&ctx).unwrap(), None);
    assert!(mutate_in_tree_settings(&ctx, |settings| {
        settings.setup_commands = Some(vec!["bun install".into()]);
        Ok(())
    })
    .is_err());

    let (staged, save) = scope(operator(), async {
        mutate_in_tree_settings(&ctx, |settings| {
            settings.setup_commands = Some(vec!["bun install".into()]);
            Ok(())
        })
        .unwrap();
        staged_checkout(&ctx).unwrap().expect("staged in scope")
    })
    .await;
    assert!(std::fs::read_to_string(staged.join(".cairn/config.yaml"))
        .unwrap()
        .contains("bun install"));
    assert_eq!(
        std::fs::read_to_string(dir.path().join(".cairn/config.yaml")).unwrap(),
        "setupCommands: []\n",
        "the checkout waits for the save to finish"
    );
    let effects = save.lock().as_ref().unwrap().effects().unwrap();
    assert_eq!(effects.len(), 1);
    assert_eq!(effects[0].0, "config.yaml");
}

#[tokio::test]
async fn one_save_changes_one_project() {
    let (first, second) = (checkout(), checkout());
    let other = ProjectSourceContext {
        project_id: "q".into(),
        ..project(second.path())
    };
    let (refused, _) = scope(operator(), async {
        staged_checkout(&project(first.path())).unwrap();
        staged_checkout(&other).unwrap_err()
    })
    .await;
    assert!(refused.contains("one project"), "{refused}");
}

#[test]
fn a_save_on_another_branch_commits_there_and_names_earlier_edits() {
    let dir = checkout();
    let repo = dir.path();
    git(repo, &["checkout", "-q", "-b", "feature"]);
    std::fs::write(repo.join(".cairn/config.yaml"), "setupCommands: [x]\n").unwrap();
    let ctx = project(repo);
    let effects = vec![(
        "config.yaml".to_string(),
        Some(b"setupCommands: [y]\n".to_vec()),
    )];
    let root = PathBuf::from(git(repo, &["rev-parse", "--show-toplevel"]));
    let before = BTreeMap::from([("config.yaml".to_string(), b"setupCommands: [x]\n".to_vec())]);
    let files = repo_paths(repo, &root, &effects, &before).unwrap();
    let message = format!("cairn: update project settings\n\n{OPERATOR_SAVE_TRAILER}: x");
    let receipt = commit_on_branch(&ctx, &root, "feature", "main", &files, &message).unwrap();
    assert_eq!(receipt.outcome, SaveOutcome::Committed);
    assert!(
        receipt.summary.starts_with("On branch feature (not main)"),
        "{}",
        receipt.summary
    );
    assert_eq!(receipt.files, vec![".cairn/config.yaml".to_string()]);
    assert_eq!(receipt.branch.as_deref(), Some("feature"));
    assert_eq!(
        receipt.included_uncommitted,
        vec![".cairn/config.yaml".to_string()]
    );
    let commit = receipt.commit.clone().expect("committed");
    assert_eq!(git(repo, &["rev-parse", "feature"]), commit);
    assert!(git(repo, &["log", "-1", "--format=%B"]).contains(OPERATOR_SAVE_TRAILER));
    assert!(
        receipt.summary.contains(&commit[..10]),
        "{}",
        receipt.summary
    );
    assert!(
        receipt.summary.contains("earlier uncommitted edits"),
        "{}",
        receipt.summary
    );
    assert_eq!(git(repo, &["status", "--porcelain"]), "");
}

#[test]
fn an_unversioned_folder_is_written_with_no_commit() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = project(dir.path());
    let receipt = write_unversioned(
        &ctx,
        &[("config.yaml".to_string(), Some(b"checks: []\n".to_vec()))],
    )
    .unwrap();
    assert_eq!(receipt.commit, None);
    assert_eq!(
        std::fs::read_to_string(dir.path().join(".cairn/config.yaml")).unwrap(),
        "checks: []\n"
    );
    assert!(
        receipt.summary.contains("nothing was committed"),
        "{}",
        receipt.summary
    );
}

#[tokio::test]
async fn staging_reads_only_tracked_files_and_never_an_ignored_folder() {
    let dir = checkout();
    let repo = dir.path();
    std::fs::write(
        repo.join(".gitignore"),
        ".cairn/workflows/*/node_modules/\n",
    )
    .unwrap();
    git(repo, &["add", ".gitignore"]);
    git(repo, &["commit", "-q", "-m", "ignore"]);
    let modules = repo.join(".cairn/workflows/deep-research/node_modules");
    std::fs::create_dir_all(&modules).unwrap();
    std::fs::write(modules.join("big.bin"), vec![7u8; 8 * 1024 * 1024]).unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(repo, modules.join("@cairn")).unwrap();
    std::fs::create_dir_all(repo.join(".cairn/agents")).unwrap();
    std::fs::write(repo.join(".cairn/agents/draft.md"), "draft\n").unwrap();

    let ctx = project(repo);
    let (staged, save) = scope(operator(), async {
        mutate_in_tree_settings(&ctx, |settings| {
            settings.setup_commands = Some(vec!["bun install".into()]);
            Ok(())
        })
        .unwrap();
        staged_checkout(&ctx).unwrap().expect("staged in scope")
    })
    .await;
    assert!(!staged.join(".cairn/workflows/deep-research").exists());
    assert!(staged.join(".cairn/agents/draft.md").exists());
    let effects = save.lock().as_ref().unwrap().effects().unwrap();
    assert_eq!(
        effects
            .iter()
            .map(|(path, _)| path.as_str())
            .collect::<Vec<_>>(),
        vec!["config.yaml"]
    );
}

#[tokio::test]
async fn a_branch_save_over_a_file_that_moved_after_staging_is_refused() {
    let dir = checkout();
    let repo = dir.path();
    git(repo, &["checkout", "-q", "-b", "feature"]);
    let ctx = project(repo);
    let (staged, save) = scope(operator(), async {
        mutate_in_tree_settings(&ctx, |settings| {
            settings.setup_commands = Some(vec!["mine".into()]);
            Ok(())
        })
    })
    .await;
    staged.unwrap();
    std::fs::write(repo.join(".cairn/config.yaml"), "setupCommands: [theirs]\n").unwrap();

    let guard = save.lock();
    let staged = guard.as_ref().unwrap();
    let effects = staged.effects().unwrap();
    let root = PathBuf::from(git(repo, &["rev-parse", "--show-toplevel"]));
    let files = repo_paths(repo, &root, &effects, &staged.before).unwrap();
    let refused = moved_under_the_save(
        &ctx,
        &files,
        |file| std::fs::read(root.join(&file.path)).ok(),
        "0123456789abcdef",
    )
    .expect_err("a file that moved under the save refuses it");
    assert!(
        refused.starts_with("Not saved: .cairn/config.yaml changed in demo since this save began"),
        "{refused}"
    );
    assert_eq!(
        std::fs::read_to_string(repo.join(".cairn/config.yaml")).unwrap(),
        "setupCommands: [theirs]\n"
    );
}

#[test]
fn classify_follows_what_git_says() {
    let dir = checkout();
    let repo = dir.path();
    std::fs::write(
        repo.join(".gitignore"),
        ".cairn/*\n!.cairn/routes.yaml\n.cairn/agents/\n",
    )
    .unwrap();
    git(repo, &["add", ".gitignore"]);
    git(repo, &["commit", "-q", "-m", "ignore"]);
    let file = |path: &str| RepoFile {
        path: path.to_string(),
        bytes: None,
        base: None,
        kind: FileKind::Tracked,
    };
    let mut files = vec![
        file(".cairn/config.yaml"),
        file(".cairn/notes.md"),
        file(".cairn/agents/new.md"),
        file(".cairn/routes.yaml"),
    ];
    classify(repo, &mut files).unwrap();
    let kinds: Vec<FileKind> = files.iter().map(|file| file.kind).collect();
    assert_eq!(
        kinds,
        vec![
            FileKind::Tracked,
            FileKind::Ignored,
            FileKind::Ignored,
            FileKind::Untracked
        ]
    );
}

#[tokio::test]
async fn recorded_staging_uses_effective_files_and_keeps_checkout_yaml_separate() {
    let checkout = checkout();
    let project = project(checkout.path());
    let effective = tempfile::tempdir().unwrap();
    let committed = tempfile::tempdir().unwrap();
    let tracked_path = PathBuf::from("agents/recorded.md");
    let ignored_path = PathBuf::from("agents/local.md");
    std::fs::create_dir_all(effective.path().join("agents")).unwrap();
    std::fs::write(effective.path().join(&tracked_path), b"recorded").unwrap();
    std::fs::write(effective.path().join(&ignored_path), b"local").unwrap();
    let recorded = RecordedProjectLibrary {
        lease: None,
        branch: "main".into(),
        commit: "recorded".into(),
        store: committed.path().into(),
        origin_authority: true,
        committed_root: committed.path().into(),
        ignored_files: [ignored_path.clone()].into(),
        broken: vec![cairn_config::library::BrokenDefinition {
            kind: cairn_config::library::LibraryKind::Skill,
            name: Some("linked".into()),
            path: "skills/linked/guide.md".into(),
            error: "`.cairn/skills/linked/guide.md` is a symbolic link".into(),
        }],
    };
    let real_library = checkout.path().join(".cairn");
    std::fs::create_dir_all(real_library.join("agents")).unwrap();
    std::fs::write(real_library.join(&tracked_path), b"stale checkout").unwrap();
    std::fs::write(real_library.join(&ignored_path), b"local").unwrap();
    std::fs::write(
        checkout.path().join(".gitignore"),
        ".cairn/agents/local.md\n",
    )
    .unwrap();

    let (_, save) = scope(operator(), async {
        let save = current().unwrap();
        let staged = save
            .stage_with(
                &project,
                Some(RecordedStage {
                    source: recorded.clone(),
                    effective_root: effective.path().into(),
                }),
            )
            .unwrap()
            .join(".cairn");
        assert_eq!(
            std::fs::read(staged.join(&tracked_path)).unwrap(),
            b"recorded"
        );
        assert_eq!(std::fs::read(staged.join(&ignored_path)).unwrap(), b"local");
        assert!(!staged.join("config.yaml").exists());
        assert!(staged_checkout(&project)
            .unwrap_err()
            .contains("separately"));
        stage_ignored(&effective.path().join(&ignored_path)).unwrap();
        std::fs::write(staged.join(&tracked_path), b"saved").unwrap();
        std::fs::remove_file(staged.join(&ignored_path)).unwrap();
    })
    .await;
    let guard = save.lock();
    let staged = guard.as_ref().unwrap();
    let (mut local, versioned) = staged
        .recorded_files(&recorded, checkout.path(), &staged.effects().unwrap())
        .unwrap();
    assert_eq!(local.len(), 1);
    assert!(local[0].bytes.is_none());
    check_local_provenance(&project, checkout.path(), &mut local).unwrap();
    assert_eq!(versioned.len(), 1);
    assert_eq!(versioned[0].base.as_deref(), Some(b"recorded".as_slice()));
    let over_broken = vec![("skills/Linked/SKILL.md".to_string(), Some(b"new".to_vec()))];
    let refusal = staged
        .recorded_files(&recorded, checkout.path(), &over_broken)
        .err()
        .expect("a save must not write into a package it could not read");
    assert!(refusal.contains("skills/linked/guide.md"), "{refusal}");
    git(checkout.path(), &["add", "-f", ".cairn/agents/local.md"]);
    assert!(
        check_local_provenance(&project, checkout.path(), &mut local)
            .unwrap_err()
            .contains("no longer an untracked, ignored file")
    );
    assert_eq!(
        std::fs::read(real_library.join(&ignored_path)).unwrap(),
        b"local"
    );
}

#[test]
fn recorded_commit_preserves_store_changes_and_does_not_touch_the_checkout() {
    let checkout = checkout();
    let root = checkout.path();
    let project = project(root);
    let head = git(root, &["rev-parse", "HEAD"]);
    let backing = tempfile::tempdir().unwrap();
    git(
        root,
        &[
            "clone",
            "--quiet",
            "--bare",
            ".",
            backing.path().to_str().unwrap(),
        ],
    );
    let store = backing.path();
    let edit = |path: &str, bytes: Option<&[u8]>| RepoFile {
        path: path.into(),
        bytes: bytes.map(<[u8]>::to_vec),
        base: None,
        kind: FileKind::Tracked,
    };
    let index = git(root, &["write-tree"]);
    std::fs::write(root.join("README"), "operator changes\n").unwrap();
    let tracked = ".cairn/agents/example.md";
    let recorded = build_commit(
        root,
        Some(store),
        &head,
        &[edit(tracked, Some(b"recorded"))],
        "recorded",
    )
    .unwrap()
    .unwrap();
    let unrelated = build_commit(
        root,
        Some(store),
        &recorded,
        &[edit("README", Some(b"other save"))],
        "other",
    )
    .unwrap()
    .unwrap();
    let remove = [edit(tracked, None)];
    check_recorded_paths(&project, store, &recorded, &unrelated, &remove).unwrap();
    let candidate = build_commit(root, Some(store), &unrelated, &remove, "remove")
        .unwrap()
        .unwrap();
    assert_eq!(
        git(store, &["rev-parse", &format!("{candidate}^")]),
        unrelated
    );
    assert_eq!(
        git(store, &["show", &format!("{candidate}:README")]),
        "other save"
    );
    assert_eq!(
        git(store, &["ls-tree", "-r", &candidate, "--", tracked]),
        ""
    );
    assert!(
        check_recorded_paths(&project, store, &recorded, &candidate, &remove)
            .unwrap_err()
            .contains("changed")
    );
    assert_eq!(git(root, &["rev-parse", "HEAD"]), head);
    assert_eq!(git(root, &["symbolic-ref", "HEAD"]), "refs/heads/main");
    assert_eq!(git(root, &["write-tree"]), index);
    assert_eq!(
        std::fs::read_to_string(root.join("README")).unwrap(),
        "operator changes\n"
    );
}
