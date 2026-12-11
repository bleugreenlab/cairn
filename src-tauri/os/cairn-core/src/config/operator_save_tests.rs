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

/// A checkout on `main` with one commit carrying `.cairn/config.yaml`.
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

/// Outside a scope nothing is staged and the checkout's own refusal stands;
/// inside one, a write lands in the staged copy and the checkout is untouched
/// until the save finishes.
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

/// On a branch other than the default one, the save commits on that branch
/// with the operator trailer, and says when it carried earlier edits along.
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

/// Staging reads only what git tracks or would track: an ignored folder (a
/// workflow package's `node_modules`, with its symlink and its large files) is
/// never copied, read or refused, and an untracked definition still is staged.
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

/// A save on a feature branch whose file was changed by someone else after
/// it was staged is refused, and that other change survives.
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

/// What git says of each path decides how a save treats it: tracked wins over
/// any ignore pattern, a negated pattern makes a file versioned, and a file in
/// an ignored folder is ignored whether or not it exists yet.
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
