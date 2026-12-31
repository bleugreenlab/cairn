use super::*;

#[test]
#[serial_test::serial(jj)]
fn a_pin_can_only_withhold_an_exact_base_successor() {
    let Some(fixture) = ReplayFixture::new(false) else {
        return;
    };
    futures::executor::block_on(async {
        let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
        let old = repo
            .store()
            .get_commit(&normal_target(&repo, "feature").unwrap())
            .unwrap();
        let mut tx = repo.start_transaction();
        let temporal = tx
            .repo_mut()
            .rewrite_commit(&old)
            .set_predecessors(vec![old.id().clone()])
            .set_description("temporal proof")
            .detach()
            .write_hidden()
            .await
            .unwrap();
        let structural = tx
            .repo_mut()
            .new_commit(old.parent_ids().to_vec(), old.tree())
            .set_predecessors(vec![old.id().clone()])
            .set_description("structural proof")
            .detach()
            .write_hidden()
            .await
            .unwrap();
        let base = tx
            .repo_mut()
            .new_commit(
                vec![temporal.id().clone(), structural.id().clone()],
                old.tree(),
            )
            .set_description("base containing incomparable proofs")
            .detach()
            .write_hidden()
            .await
            .unwrap();
        tx.repo_mut().add_head(&base).await.unwrap();
        let deadline = Deadline::at(Instant::now() + Duration::from_secs(30));
        for mask in 0..4 {
            let mut targets = HashSet::new();
            if mask & 1 != 0 {
                targets.insert(temporal.id().clone());
            }
            if mask & 2 != 0 {
                targets.insert(structural.id().clone());
            }
            let unpinned =
                exact_base_successor(tx.repo(), &old, &base, &targets, true, &deadline).unwrap();
            let pinned =
                exact_base_successor(tx.repo(), &old, &base, &targets, false, &deadline).unwrap();
            assert!(
                pinned.is_none() || pinned == unpinned,
                "a pin cannot resolve ambiguity or add authority"
            );
            match mask {
                0 | 3 => {
                    assert!(unpinned.is_none());
                    assert!(pinned.is_none());
                }
                1 => {
                    assert_eq!(unpinned, Some(temporal.id().clone()));
                    assert!(pinned.is_none());
                }
                2 => {
                    assert_eq!(unpinned, Some(structural.id().clone()));
                    assert_eq!(pinned, unpinned);
                }
                _ => unreachable!(),
            }
        }
    });
}

#[test]
#[serial_test::serial(jj)]
fn a_conflict_wholly_inside_regenerable_paths_takes_the_branch_side() {
    let Some(bin) = jj_bin() else { return };
    let home = TempDir::new().unwrap();
    let project = TempDir::new().unwrap();
    init_project(project.path());
    let write = |path: &str, text: &str| {
        let path = project.path().join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    };
    write("gen/out", "derived from nothing\n");
    write("src/shared", "shared\n");
    git(project.path(), &["add", "-A"]);
    git(project.path(), &["commit", "-qm", "ancestor"]);
    git(project.path(), &["checkout", "-qb", "feature"]);
    write("src/b", "b\n");
    write("gen/out", "derived from b\n");
    git(project.path(), &["add", "-A"]);
    git(project.path(), &["commit", "-qm", "owner regenerates"]);
    git(project.path(), &["checkout", "-qb", "feature-shared"]);
    write("src/shared", "owner's shared\n");
    git(project.path(), &["add", "-A"]);
    git(project.path(), &["commit", "-qm", "owner edits shared"]);
    git(project.path(), &["checkout", "-q", "main"]);
    write("src/a", "a\n");
    write("gen/out", "derived from a\n");
    write("src/shared", "main's shared\n");
    git(project.path(), &["add", "-A"]);
    git(project.path(), &["commit", "-qm", "incoming regenerates"]);
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("store");
    ensure_project_store(&jj, &store, project.path()).unwrap();
    let regenerable = || RegenerablePaths::new(|path| path.starts_with("gen/"));
    let capture = |branch: &str| {
        capture_branch_advance(&store, branch, "main")
            .unwrap()
            .with_regenerable_paths(regenerable())
    };
    let show = |commit: &str, path: &str| {
        git_stdout(project.path(), &["show", &format!("{commit}:{path}")])
    };
    let before = operation_id(&jj, &store).unwrap();

    let undeclared = capture_branch_advance(&store, "feature", "main").unwrap();
    let Err(AdvanceComputeError::Conflict(diagnostic)) =
        compute_branch_advance(&jj, undeclared, None, Duration::from_secs(30))
    else {
        panic!("an undeclared regenerable conflict is a conflict")
    };
    assert_eq!(diagnostic.conflicting_paths(), ["gen/out"]);

    let candidate = compute_branch_advance(&jj, capture("feature"), None, Duration::from_secs(30))
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(show(&candidate.head(), "gen/out"), "derived from b");
    assert_eq!(show(&candidate.head(), "src/a"), "a");
    assert_eq!(show(&candidate.head(), "src/b"), "b");
    let [stale] = candidate.stale_regenerable() else {
        panic!("one stale path: {:?}", candidate.stale_regenerable())
    };
    assert_eq!(stale.path, "gen/out");
    assert_eq!(
        stale.blob.as_deref(),
        Some(git_stdout(project.path(), &["rev-parse", "feature:gen/out"]).as_str())
    );

    let merged =
        compute_branch_merge_advance(&jj, capture("feature"), None, Duration::from_secs(30))
            .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(show(&merged.head(), "gen/out"), "derived from b");
    assert_eq!(merged.stale_regenerable().len(), 1);

    for compute in [compute_branch_advance, compute_branch_merge_advance] {
        let Err(AdvanceComputeError::Conflict(diagnostic)) = compute(
            &jj,
            capture("feature-shared"),
            None,
            Duration::from_secs(30),
        ) else {
            panic!("a conflict outside the globs stands")
        };
        let mut paths = diagnostic.conflicting_paths();
        paths.sort();
        assert_eq!(paths, ["gen/out", "src/shared"]);
    }
    assert_eq!(operation_id(&jj, &store).unwrap(), before);
}

#[test]
#[serial_test::serial(jj)]
fn declared_registry_merge_is_detached_and_coordinate_bound() {
    let Some(bin) = jj_bin() else { return };
    let home = TempDir::new().unwrap();
    let project = TempDir::new().unwrap();
    init_project(project.path());
    let original = "pub const ITEMS: &[&str] = &[\n    \"base\",\n];\n";
    let ours = "pub const ITEMS: &[&str] = &[\n    \"base\",\n    \"owner\",\n];\n";
    let theirs = "pub const ITEMS: &[&str] = &[\n    \"base\",\n    \"incoming\",\n];\n";
    let combined =
        "pub const ITEMS: &[&str] = &[\n    \"base\",\n    \"owner\",\n    \"incoming\",\n];\n";
    std::fs::write(project.path().join("registry.rs"), original).unwrap();
    git(project.path(), &["add", "-A"]);
    git(project.path(), &["commit", "-qm", "registry ancestor"]);
    git(project.path(), &["checkout", "-qb", "feature"]);
    std::fs::write(project.path().join("registry.rs"), ours).unwrap();
    git(project.path(), &["add", "-A"]);
    git(project.path(), &["commit", "-qm", "owner registry"]);
    git(project.path(), &["checkout", "-q", "main"]);
    std::fs::write(project.path().join("registry.rs"), theirs).unwrap();
    git(project.path(), &["add", "-A"]);
    git(project.path(), &["commit", "-qm", "incoming registry"]);
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("store");
    ensure_project_store(&jj, &store, project.path()).unwrap();
    let capture = || capture_branch_advance(&store, "feature", "main").unwrap();
    let snapshot = capture();
    let coordinate = snapshot.coordinate().clone();
    let before = operation_id(&jj, &store).unwrap();
    let outcome = compute_branch_advance(&jj, snapshot, None, Duration::from_secs(30));
    let Err(AdvanceComputeError::Conflict(diagnostic)) = outcome else {
        panic!("expected list conflict")
    };
    assert_eq!(diagnostic.conflicting_paths(), ["registry.rs"]);
    let plan = DeclaredMergeEdits {
        expected_head: coordinate.head.clone(),
        expected_base: coordinate.base.clone(),
        edits: vec![("registry.rs".into(), combined.into())],
    };
    let candidate = compute_branch_advance_with_declared(
        &jj,
        capture(),
        None,
        Some(&plan),
        Duration::from_secs(30),
    )
    .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(operation_id(&jj, &store).unwrap(), before);
    assert_eq!(
        bookmark_commit(&jj, &store, "feature").unwrap(),
        coordinate.head
    );
    assert_eq!(
        git_stdout(
            project.path(),
            &["show", &format!("{}:registry.rs", candidate.head())]
        ),
        combined.trim_end()
    );
    let mut stale = plan.clone();
    stale.expected_base = "0".repeat(coordinate.base.len());
    assert!(matches!(
        compute_branch_advance_with_declared(
            &jj,
            capture(),
            None,
            Some(&stale),
            Duration::from_secs(30)
        ),
        Err(AdvanceComputeError::CoordinatesChanged)
    ));
    assert_eq!(operation_id(&jj, &store).unwrap(), before);
    let mut malformed = plan;
    malformed.edits[0].1 = "pub const ITEMS: &[&str] = &[".into();
    assert!(compute_branch_advance_with_declared(
        &jj,
        capture(),
        None,
        Some(&malformed),
        Duration::from_secs(30)
    )
    .is_err());
    assert_eq!(operation_id(&jj, &store).unwrap(), before);
    let installed = install_branch_advance_exported(&jj, candidate).unwrap();
    installed.export.unwrap();
    assert_eq!(
        git_stdout(project.path(), &["show", "feature:registry.rs"]),
        combined.trim_end()
    );
    assert_eq!(
        bookmark_commit(&jj, &store, "main").unwrap(),
        coordinate.base
    );
}

#[test]
#[serial_test::serial(jj)]
fn replay_names_newly_empty_commits_but_retains_intentional_empty_commits() {
    let Some(fixture) = ReplayFixture::new(false) else {
        return;
    };
    let first = git_stdout(fixture.project.path(), &["rev-parse", "feature^"]);
    git(fixture.project.path(), &["cherry-pick", &first]);
    import_git(&fixture.jj, &fixture.store).unwrap();
    fixture.run(&["new", "feature", "--no-edit", "-m", "intentional empty"]);
    let empty = fixture.run(&[
        "log",
        "-r",
        "latest(children(feature))",
        "--no-graph",
        "-T",
        "commit_id",
    ]);
    fixture.run(&["bookmark", "set", "feature", "-r", &empty]);
    let snapshot = fixture.snapshot();
    let empty_commit = snapshot
        .repo
        .store()
        .get_commit(&CommitId::try_from_hex(&empty).unwrap())
        .unwrap();
    let candidate =
        compute_branch_advance(&fixture.jj, snapshot, None, Duration::from_secs(30)).unwrap();
    assert_eq!(candidate.head.change_id(), empty_commit.change_id());
    assert_eq!(candidate.dropped_commit_ids(), std::slice::from_ref(&first));
    assert!(!candidate.dropped_commit_ids().contains(&empty));
    assert_eq!(
        candidate.head.tree_ids(),
        candidate
            .head
            .store()
            .get_commit(&candidate.head.parent_ids()[0])
            .unwrap()
            .tree_ids()
    );
    let installed = install_branch_advance_exported(&fixture.jj, candidate).unwrap();
    installed.export.unwrap();
    assert_eq!(installed.dropped_commit_ids, [first]);
}

#[test]
#[serial_test::serial(jj)]
fn an_older_same_change_base_does_not_discard_an_owner_amendment() {
    let Some(fixture) = ReplayFixture::new(false) else {
        return;
    };
    let snapshot = fixture.snapshot();
    let old_tip = snapshot
        .repo
        .store()
        .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.head).unwrap())
        .unwrap();
    let older = snapshot
        .repo
        .store()
        .get_commit(&old_tip.parent_ids()[0])
        .unwrap();
    block_on(async {
        let mut tx = snapshot.repo.start_transaction();
        let path = RepoPathBuf::from_internal_string("amendment.txt").unwrap();
        let mut reader = futures::io::Cursor::new(b"owner amendment\n".as_slice());
        let id = tx
            .repo()
            .store()
            .write_file(&path, &mut reader)
            .await
            .unwrap();
        let mut tree = MergedTreeBuilder::new(older.tree());
        tree.set_or_remove(
            path,
            Merge::resolved(Some(TreeValue::File {
                id,
                executable: false,
                copy_id: CopyId::placeholder(),
            })),
        );
        let tree = tree.write_tree().await.unwrap();
        let amended = tx
            .repo_mut()
            .rewrite_commit(&older)
            .set_predecessors(
                rewrite_predecessors(
                    &older,
                    &Deadline::at(Instant::now() + Duration::from_secs(60)),
                )
                .unwrap(),
            )
            .set_tree(tree)
            .detach()
            .write_hidden()
            .await
            .unwrap();
        let child = tx
            .repo_mut()
            .new_commit(vec![amended.id().clone()], amended.tree())
            .set_description("owner's intentional empty child")
            .detach()
            .write_hidden()
            .await
            .unwrap();
        tx.repo_mut().add_head(&child).await.unwrap();
        tx.repo_mut().set_local_bookmark_target(
            RefName::new("main"),
            jj_lib::op_store::RefTarget::normal(older.id().clone()),
        );
        tx.repo_mut().set_local_bookmark_target(
            RefName::new("feature"),
            jj_lib::op_store::RefTarget::normal(child.id().clone()),
        );
        tx.commit("older base with owner amendment").await.unwrap();
        Ok(())
    })
    .unwrap();
    let snapshot = fixture.snapshot();
    let candidate =
        compute_branch_advance(&fixture.jj, snapshot, None, Duration::from_secs(30)).unwrap();
    assert_eq!(
        git_stdout(
            fixture.project.path(),
            &["show", &format!("{}:amendment.txt", candidate.head())]
        ),
        "owner amendment"
    );
    install_branch_advance_exported(&fixture.jj, candidate)
        .unwrap()
        .export
        .unwrap();
}

#[test]
#[serial_test::serial(jj)]
fn transitive_dependents_do_not_pin_the_parents_merged_lineage() {
    let Some(fixture) = ReplayFixture::new(true) else {
        return;
    };
    let old = bookmark_commit(&fixture.jj, &fixture.store, "feature").unwrap();
    fixture.run(&["rebase", "-b", "feature", "-o", "main"]);
    fixture.run(&[
        "restore",
        "--from",
        &old,
        "--into",
        "feature",
        "--",
        "common.txt",
    ]);
    let snapshot = fixture.snapshot();
    let (child, grandchild) = block_on(async {
        let head = snapshot
            .repo
            .store()
            .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.head).unwrap())
            .unwrap();
        let fork = snapshot
            .repo
            .store()
            .get_commit(&head.parent_ids()[0])
            .unwrap();
        let mut tx = snapshot.repo.start_transaction();
        let child = tx
            .repo_mut()
            .new_commit(vec![fork.id().clone()], fork.tree())
            .set_description("child forked before parent tip")
            .detach()
            .write_hidden()
            .await
            .unwrap();
        let grandchild = tx
            .repo_mut()
            .new_commit(vec![child.id().clone()], child.tree())
            .set_description("grandchild forked from child")
            .detach()
            .write_hidden()
            .await
            .unwrap();
        tx.repo_mut().add_head(&grandchild).await.unwrap();
        tx.repo_mut().set_local_bookmark_target(
            RefName::new("child"),
            jj_lib::op_store::RefTarget::normal(child.id().clone()),
        );
        tx.repo_mut().set_local_bookmark_target(
            RefName::new("grandchild"),
            jj_lib::op_store::RefTarget::normal(grandchild.id().clone()),
        );
        tx.commit("declare dependent fixture heads").await.unwrap();
        Ok((child.id().hex(), grandchild.id().hex()))
    })
    .unwrap();
    fixture.run(&[
        "new",
        "feature",
        "main",
        "--no-edit",
        "-m",
        "owner merges its base",
    ]);
    let merged = fixture.run(&[
        "log",
        "-r",
        "latest(children(feature) & children(main))",
        "--no-graph",
        "-T",
        "commit_id",
    ]);
    fixture.run(&["bookmark", "set", "feature", "-r", &merged]);
    std::fs::write(
        fixture.project.path().join("later.txt"),
        "later base work\n",
    )
    .unwrap();
    git(fixture.project.path(), &["add", "-A"]);
    git(
        fixture.project.path(),
        &["commit", "-qm", "base advances again"],
    );
    import_git(&fixture.jj, &fixture.store).unwrap();
    let snapshot = fixture
        .snapshot()
        .with_dependent_bookmarks(vec!["child".into(), "grandchild".into()]);
    let candidate =
        compute_branch_advance(&fixture.jj, snapshot, None, Duration::from_secs(30)).unwrap();
    assert!(
        !candidate.healing.healed.is_empty(),
        "the owner's conflicted lineage must be healed, not pinned"
    );
    assert_eq!(
        git_stdout(
            fixture.project.path(),
            &["show", &format!("{}:common.txt", candidate.head())]
        ),
        "owner two"
    );
    assert_eq!(
        git_stdout(
            fixture.project.path(),
            &["show", &format!("{}:later.txt", candidate.head())]
        ),
        "later base work"
    );
    let installed = install_branch_advance_exported(&fixture.jj, candidate).unwrap();
    installed.export.unwrap();
    assert_eq!(
        bookmark_commit(&fixture.jj, &fixture.store, "child").unwrap(),
        child
    );
    assert_eq!(
        bookmark_commit(&fixture.jj, &fixture.store, "grandchild").unwrap(),
        grandchild
    );
    assert!(conflicted_commits(&fixture.jj, &fixture.store, "main..feature").is_empty());
}

struct StackedFixture {
    _home: TempDir,
    project: TempDir,
    jj: JjEnv,
    store: PathBuf,
    dependency_head: String,
}

impl StackedFixture {
    fn new(merge_style: &[&str]) -> Option<Self> {
        let bin = jj_bin()?;
        let home = TempDir::new().unwrap();
        let project = TempDir::new().unwrap();
        let dir = project.path();
        init_project(dir);
        std::fs::write(dir.join("common.txt"), "original\n").unwrap();
        git(dir, &["add", "-A"]);
        git(dir, &["commit", "-qm", "common ancestor"]);
        git(dir, &["checkout", "-qb", "feature"]);
        for (path, message) in [("d1.txt", "dependency one"), ("d2.txt", "dependency two")] {
            std::fs::write(dir.join(path), "dependency\n").unwrap();
            git(dir, &["add", "-A"]);
            git(dir, &["commit", "-qm", message]);
        }
        let dependency_head = git_stdout(dir, &["rev-parse", "HEAD"]);
        git(dir, &["branch", "dependency"]);
        for (path, message) in [("s1.txt", "own one"), ("s2.txt", "own two")] {
            std::fs::write(dir.join(path), "own\n").unwrap();
            git(dir, &["add", "-A"]);
            git(dir, &["commit", "-qm", message]);
        }
        git(dir, &["checkout", "-q", "main"]);
        let mut merge = vec!["merge"];
        merge.extend_from_slice(merge_style);
        merge.push("dependency");
        git(dir, &merge);
        if merge_style.contains(&"--squash") {
            git(dir, &["commit", "-qm", "squash of the dependency"]);
        }
        std::fs::write(dir.join("later.txt"), "later\n").unwrap();
        git(dir, &["add", "-A"]);
        git(dir, &["commit", "-qm", "later upstream work"]);
        let jj = JjEnv::resolve(&bin, home.path());
        let store = home.path().join("store");
        ensure_project_store(&jj, &store, dir).unwrap();
        Some(Self {
            _home: home,
            project,
            jj,
            store,
            dependency_head,
        })
    }

    fn replayed_own_commits(&self) -> Vec<String> {
        let snapshot = capture_branch_advance(&self.store, "feature", "main")
            .unwrap()
            .with_replay_floor(&self.dependency_head)
            .unwrap();
        let base = snapshot.coordinate.base.clone();
        let candidate = compute_branch_advance(&self.jj, snapshot, None, Duration::from_secs(60))
            .unwrap_or_else(|error| panic!("{error:?}"));
        let mut subjects = Vec::new();
        let mut next = candidate.head.clone();
        while next.id().hex() != base {
            subjects.push(next.description().trim().to_string());
            let parent = next.parent_ids().first().unwrap().clone();
            next = candidate.head.store().get_commit(&parent).unwrap();
        }
        for path in ["s1.txt", "s2.txt", "d1.txt", "d2.txt", "later.txt"] {
            let show = std::process::Command::new("git")
                .current_dir(self.project.path())
                .args([
                    "cat-file",
                    "-e",
                    &format!("{}:{path}", candidate.head.id().hex()),
                ])
                .status()
                .unwrap();
            assert!(show.success(), "{path} is in the replayed tree");
        }
        subjects
    }
}

#[test]
#[serial_test::serial(jj)]
fn a_stacked_replay_from_the_dependency_head_carries_only_the_cuts_commits_over_a_squash_merge() {
    let Some(fixture) = StackedFixture::new(&["--squash"]) else {
        return;
    };
    assert_eq!(
        fixture.replayed_own_commits(),
        vec!["own two".to_string(), "own one".to_string()]
    );
}

#[test]
#[serial_test::serial(jj)]
fn a_stacked_replay_from_the_dependency_head_carries_only_the_cuts_commits_over_a_merge_commit() {
    let Some(fixture) = StackedFixture::new(&["--no-ff", "-q", "-m", "merge the dependency"])
    else {
        return;
    };
    assert_eq!(
        fixture.replayed_own_commits(),
        vec!["own two".to_string(), "own one".to_string()]
    );
}

#[test]
#[serial_test::serial(jj)]
fn detached_replay_preserves_stack_and_never_publishes_during_compute() {
    let Some(fixture) = ReplayFixture::new(false) else {
        return;
    };
    let snapshot = fixture.snapshot();
    let head_before = snapshot.coordinate.head.clone();
    let base = snapshot.coordinate.base.clone();
    let old_tip = snapshot
        .repo
        .store()
        .get_commit(&CommitId::try_from_hex(&head_before).unwrap())
        .unwrap();
    let old_parent = snapshot
        .repo
        .store()
        .get_commit(&old_tip.parent_ids()[0])
        .unwrap();
    let before = operation_id(&fixture.jj, &fixture.store).unwrap();
    let candidate = compute_branch_advance(&fixture.jj, snapshot, None, Duration::from_secs(60))
        .unwrap_or_else(|error| panic!("{error:?}"));
    assert_eq!(operation_id(&fixture.jj, &fixture.store).unwrap(), before);
    assert_eq!(
        bookmark_commit(&fixture.jj, &fixture.store, "feature").unwrap(),
        head_before
    );
    assert_eq!(
        git_stdout(fixture.project.path(), &["rev-parse", "feature"]),
        head_before
    );
    assert_eq!(candidate.head.change_id(), old_tip.change_id());
    assert!(candidate
        .head
        .store_commit()
        .predecessors
        .contains(old_tip.id()));
    let parent = candidate
        .head
        .store()
        .get_commit(&candidate.head.parent_ids()[0])
        .unwrap();
    assert_eq!(parent.change_id(), old_parent.change_id());
    assert_eq!(
        parent.parent_ids(),
        &[CommitId::try_from_hex(&base).unwrap()]
    );
    assert_eq!(
        git_stdout(
            fixture.project.path(),
            &["show", &format!("{}:owner.txt", candidate.head())]
        ),
        "owner two"
    );
    assert_eq!(
        git_stdout(
            fixture.project.path(),
            &["show", &format!("{}:base.txt", candidate.head())]
        ),
        "incoming"
    );
    let local = install_branch_advance_local(&fixture.jj, candidate).unwrap();
    assert_eq!(
        operation_id(&fixture.jj, &fixture.store).unwrap(),
        local.accepted_operation.clone().unwrap()
    );
    assert_ne!(local.accepted_operation.as_deref(), Some(before.as_str()));
    assert_eq!(
        git_stdout(fixture.project.path(), &["rev-parse", "feature"]),
        head_before,
        "local acceptance must not export before the durable witness is recorded"
    );
    assert!(
        crate::jj::object_lease::Reclamation::for_store(&fixture.store, std::time::Duration::ZERO)
            .is_err(),
        "the accepted install still holds its lease, so a reclamation waits for it"
    );
    let installed = export_installed_branch_advance(&fixture.jj, local);
    installed.export.unwrap();
    assert_ne!(installed.head, head_before);
    assert_eq!(
        bookmark_commit(&fixture.jj, &fixture.store, "main").unwrap(),
        base
    );
}

#[test]
#[serial_test::serial(jj)]
fn detached_conflict_and_timeout_leave_live_views_unchanged() {
    let Some(fixture) = ReplayFixture::new(true) else {
        return;
    };
    let before = operation_id(&fixture.jj, &fixture.store).unwrap();
    let snapshot = fixture.snapshot();
    let coordinate = snapshot.coordinate().clone();
    let outcome = compute_branch_advance(&fixture.jj, snapshot, None, Duration::from_secs(60));
    let Err(AdvanceComputeError::Conflict(diagnostic)) = outcome else {
        panic!("expected exact conflict refusal")
    };
    assert_eq!(diagnostic.ours.as_deref(), Some(coordinate.head.as_str()));
    assert_eq!(diagnostic.theirs.as_deref(), Some(coordinate.base.as_str()));
    assert_eq!(diagnostic.conflicting_paths(), vec!["common.txt"]);
    assert_eq!(operation_id(&fixture.jj, &fixture.store).unwrap(), before);
    assert_eq!(
        bookmark_commit(&fixture.jj, &fixture.store, "feature").unwrap(),
        coordinate.head
    );
    assert_eq!(
        git_stdout(fixture.project.path(), &["rev-parse", "feature"]),
        coordinate.head
    );
    assert!(matches!(
        compute_branch_advance(&fixture.jj, fixture.snapshot(), None, Duration::ZERO),
        Err(AdvanceComputeError::TimedOut)
    ));
    assert_eq!(operation_id(&fixture.jj, &fixture.store).unwrap(), before);
}

#[test]
#[ignore = "resource evidence: 165 sources across 30 production carries"]
#[serial_test::serial(jj)]
fn real_replay_165_by_30_preserves_exact_dormant_child_proof() {
    let fixture = ReplayFixture::new(false).expect("bundled jj required for replay evidence");
    let started = Instant::now();
    let budget = Duration::from_secs(60);
    let inherited = futures::executor::block_on(async {
        let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
        let base = repo
            .store()
            .get_commit(&normal_target(&repo, "main").unwrap())
            .unwrap();
        let mut tx = repo.start_transaction();
        let source = fixture_commit(tx.repo_mut(), &base, "inherited.txt", "inherited\n").await;
        tx.repo_mut().add_head(&source).await.unwrap();
        tx.repo_mut().set_local_bookmark_target(
            RefName::new("feature"),
            RefTarget::normal(source.id().clone()),
        );
        tx.commit("seed inherited squash proof").await.unwrap();
        source.id().clone()
    });
    let (seed, _) =
        compute_branch_squash(&fixture.jj, fixture.snapshot(), "inherited squash", budget).unwrap();
    install_branch_advance_local(&fixture.jj, seed).unwrap();
    let (original, child) = futures::executor::block_on(async {
        let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
        let mut source = repo
            .store()
            .get_commit(&normal_target(&repo, "feature").unwrap())
            .unwrap();
        let fork = source.clone();
        let mut original = vec![source.id().clone()];
        let mut tx = repo.start_transaction();
        for n in 0..162 {
            source = fixture_commit(
                tx.repo_mut(),
                &source,
                "source.txt",
                &format!("source {n}\n"),
            )
            .await;
            original.push(source.id().clone());
        }
        let arm = fixture_commit(tx.repo_mut(), &fork, "arm.txt", "merged arm\n").await;
        original.push(arm.id().clone());
        let combined = fixture_commit(tx.repo_mut(), &source, "arm.txt", "merged arm\n").await;
        source = tx
            .repo_mut()
            .new_commit(vec![source.id().clone(), arm.id().clone()], combined.tree())
            .set_description("merge source arm")
            .detach()
            .write_hidden()
            .await
            .unwrap();
        original.push(source.id().clone());
        let child =
            fixture_commit(tx.repo_mut(), &source, "child.txt", "dormant own suffix\n").await;
        for (name, commit) in [
            ("feature", &source),
            ("child", &child),
            ("dormant-copy", &child),
        ] {
            tx.repo_mut().add_head(commit).await.unwrap();
            tx.repo_mut().set_local_bookmark_target(
                RefName::new(name),
                RefTarget::normal(commit.id().clone()),
            );
        }
        tx.repo_mut().set_remote_bookmark(
            RefName::new("child").to_remote_symbol(jj_lib::ref_name::RemoteName::new("origin")),
            jj_lib::op_store::RemoteRef {
                target: RefTarget::normal(child.id().clone()),
                state: jj_lib::op_store::RemoteRefState::Tracked,
            },
        );
        tx.commit("seed 165 sources and dormant children")
            .await
            .unwrap();
        (original, child)
    });
    assert_eq!(original.len(), 165);
    let mut generations = original.iter().cloned().collect::<HashSet<_>>();
    let carry_started = Instant::now();
    for n in 0..30 {
        futures::executor::block_on(async {
            let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
            let base = repo
                .store()
                .get_commit(&normal_target(&repo, "main").unwrap())
                .unwrap();
            let mut tx = repo.start_transaction();
            let base = fixture_commit(
                tx.repo_mut(),
                &base,
                "base.txt",
                &format!("base carry {n}\n"),
            )
            .await;
            tx.repo_mut().add_head(&base).await.unwrap();
            tx.repo_mut().set_local_bookmark_target(
                RefName::new("main"),
                RefTarget::normal(base.id().clone()),
            );
            tx.commit("advance base for production carry")
                .await
                .unwrap();
        });
        let snapshot = fixture
            .snapshot()
            .with_dependent_bookmarks(vec!["child".into(), "dormant-copy".into()]);
        let candidate = compute_branch_advance(&fixture.jj, snapshot, None, budget).unwrap();
        assert!(candidate.dropped_commit_ids().is_empty());
        install_branch_advance_local(&fixture.jj, candidate).unwrap();
        let installed = fixture.snapshot();
        let deadline = Deadline::at(Instant::now() + budget);
        let commits = futures::executor::block_on(branch_commits(
            installed.repo.as_ref(),
            &CommitId::try_from_hex(&installed.coordinate.head).unwrap(),
            &CommitId::try_from_hex(&installed.coordinate.base).unwrap(),
            &deadline,
            None,
        ))
        .unwrap();
        assert_eq!(commits.len(), 165);
        generations.extend(commits.iter().map(|commit| commit.id().clone()));
    }
    let carry_elapsed = carry_started.elapsed();
    let snapshot = fixture
        .snapshot()
        .with_dependent_bookmarks(vec!["child".into(), "dormant-copy".into()]);
    let base = CommitId::try_from_hex(&snapshot.coordinate.base).unwrap();
    let source = snapshot
        .repo
        .store()
        .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.head).unwrap())
        .unwrap();
    let deadline = Deadline::at(Instant::now() + budget);
    let commits = futures::executor::block_on(branch_commits(
        snapshot.repo.as_ref(),
        source.id(),
        &base,
        &deadline,
        None,
    ))
    .unwrap();
    let mut expected = HashSet::new();
    for commit in &commits {
        expected.insert(commit.id().clone());
        for predecessor in &commit.store_commit().predecessors {
            if !snapshot.repo.index().has_id(predecessor).unwrap()
                || !snapshot
                    .repo
                    .index()
                    .checked_is_ancestor(predecessor, &base)
                    .unwrap()
            {
                expected.insert(predecessor.clone());
            }
        }
    }
    assert!(
        expected.len() > 4096,
        "must reproduce the former receipt ceiling"
    );
    assert!(
        generations.is_subset(&expected),
        "every retained generation must survive"
    );
    assert!(
        expected.contains(&inherited),
        "nested squash proof survives carries"
    );
    let before = operation_id(&fixture.jj, &fixture.store).unwrap();
    let squash_started = Instant::now();
    let (squash, _) =
        compute_branch_squash(&fixture.jj, snapshot, "land real replay workload", budget).unwrap();
    let squash_elapsed = squash_started.elapsed();
    assert_eq!(squash.head.parent_ids(), &[base]);
    assert_eq!(squash.head.tree_ids(), source.tree_ids());
    assert!(squash.dropped_commit_ids().is_empty());
    assert_eq!(
        squash
            .head
            .store_commit()
            .predecessors
            .iter()
            .cloned()
            .collect::<HashSet<_>>(),
        expected
    );
    assert_eq!(operation_id(&fixture.jj, &fixture.store).unwrap(), before);
    assert_eq!(
        bookmark_commit(&fixture.jj, &fixture.store, "child").unwrap(),
        child.id().hex()
    );
    let squash_id = squash.head.id().clone();
    use jj_lib::stacked_table::{TableSegment, TableStore};
    let extras = TableStore::load(fixture.store.join(".jj/repo/store/extra"), 20);
    let extras_head = extras.get_head().unwrap();
    let extras_bytes = extras_head.get_value(squash_id.as_bytes()).unwrap().len();
    assert!(extras_bytes > expected.len() * 20);
    eprintln!("real-replay protobuf_extras_bytes={extras_bytes}");
    let encoded = std::process::Command::new("git")
        .arg("-C")
        .arg(fixture.project.path())
        .args(["cat-file", "-s", &squash_id.hex()])
        .output()
        .unwrap();
    assert!(encoded.status.success());
    eprintln!("real-replay receipts={} carries={carry_elapsed:?} squash={squash_elapsed:?} git_commit_bytes={}",
        expected.len(), String::from_utf8_lossy(&encoded.stdout).trim());
    install_branch_advance_local(&fixture.jj, squash).unwrap();
    for pass in 0..2 {
        if pass == 1 {
            futures::executor::block_on(async {
                let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
                let base = repo
                    .store()
                    .get_commit(&normal_target(&repo, "main").unwrap())
                    .unwrap();
                let mut tx = repo.start_transaction();
                let base = fixture_commit(tx.repo_mut(), &base, "base.txt", "after squash\n").await;
                tx.repo_mut().add_head(&base).await.unwrap();
                tx.repo_mut().set_local_bookmark_target(
                    RefName::new("main"),
                    RefTarget::normal(base.id().clone()),
                );
                tx.commit("advance base for squash rewrite").await.unwrap();
            });
            let rewrite_started = Instant::now();
            let candidate = compute_branch_advance(
                &fixture.jj,
                fixture
                    .snapshot()
                    .with_dependent_bookmarks(vec!["child".into(), "dormant-copy".into()]),
                None,
                budget,
            )
            .unwrap();
            let retained = candidate
                .head
                .store_commit()
                .predecessors
                .iter()
                .cloned()
                .collect::<HashSet<_>>();
            assert!(expected.is_subset(&retained));
            install_branch_advance_local(&fixture.jj, candidate).unwrap();
            eprintln!("real-replay squash rewrite={:?}", rewrite_started.elapsed());
        }
        let discovery_started = Instant::now();
        let snapshot = capture_branch_advance(&fixture.store, "child", "feature")
            .unwrap()
            .with_dependent_bookmarks(vec!["dormant-copy".into()]);
        let base = snapshot
            .repo
            .store()
            .get_commit(&normal_target(&snapshot.repo, "feature").unwrap())
            .unwrap();
        let deadline = Deadline::at(Instant::now() + budget);
        let commits = futures::executor::block_on(branch_commits(
            snapshot.repo.as_ref(),
            child.id(),
            base.id(),
            &deadline,
            None,
        ))
        .unwrap();
        let (_, mapping) = futures::executor::block_on(replay_boundaries(
            &snapshot, &commits, &child, &base, &deadline,
        ))
        .unwrap();
        for id in &original {
            assert_eq!(
                mapping.get(id),
                Some(base.id()),
                "exact prefix mapping for {}",
                id.hex()
            );
        }
        let candidate = compute_branch_advance(&fixture.jj, snapshot, None, budget).unwrap();
        assert_eq!(candidate.head.change_id(), child.change_id());
        assert_eq!(candidate.head.parent_ids(), &[base.id().clone()]);
        assert_eq!(
            candidate
                .dropped_commit_ids()
                .iter()
                .cloned()
                .collect::<HashSet<_>>(),
            original.iter().map(CommitId::hex).collect::<HashSet<_>>()
        );
        let path = RepoPathBuf::from_internal_string("child.txt").unwrap();
        let mut tree = MergedTreeBuilder::new(base.tree());
        tree.set_or_remove(
            path.clone(),
            futures::executor::block_on(child.tree().path_value(&path)).unwrap(),
        );
        assert_eq!(
            candidate.head.tree_ids(),
            futures::executor::block_on(tree.write_tree())
                .unwrap()
                .tree_ids()
        );
        assert_eq!(
            bookmark_commit(&fixture.jj, &fixture.store, "child").unwrap(),
            child.id().hex()
        );
        assert_eq!(
            bookmark_commit(&fixture.jj, &fixture.store, "dormant-copy").unwrap(),
            child.id().hex()
        );
        if pass == 1 {
            let accepted = install_branch_advance_local(&fixture.jj, candidate).unwrap();
            assert_eq!(
                accepted
                    .dropped_commit_ids
                    .iter()
                    .cloned()
                    .collect::<HashSet<_>>(),
                original.iter().map(CommitId::hex).collect::<HashSet<_>>()
            );
            let accepted_proof = AcceptedAdvanceDrops {
                head_after: accepted.head.clone(),
                dropped_commit_ids: accepted.dropped_commit_ids.clone(),
            };
            assert!(origin_copy_is_superseded_with_accepted(
                &fixture.jj,
                &fixture.store,
                "child",
                &accepted.head,
                &child.id().hex(),
                &[accepted_proof],
                budget,
            )
            .unwrap());
            assert_eq!(
                bookmark_commit(&fixture.jj, &fixture.store, "dormant-copy").unwrap(),
                child.id().hex()
            );
        }
        eprintln!(
            "real-replay discovery pass={pass} elapsed={:?}",
            discovery_started.elapsed()
        );
    }
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        for line in status
            .lines()
            .filter(|line| line.starts_with("VmHWM:") || line.starts_with("VmRSS:"))
        {
            eprintln!("real-replay process memory {line}");
        }
    }
    eprintln!("real-replay total={:?}", started.elapsed());
}
