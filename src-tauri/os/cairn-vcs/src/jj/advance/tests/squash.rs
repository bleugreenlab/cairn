use super::*;

#[test]
#[serial_test::serial(jj)]
fn branch_only_squash_refuses_stale_source_and_expired_entry_without_writes() {
    let Some(fixture) = ReplayFixture::new(false) else {
        return;
    };
    let snapshot = fixture.snapshot();
    let source = snapshot.coordinate.head.clone();
    let base = snapshot.coordinate.base.clone();
    let before = operation_id(&fixture.jj, &fixture.store).unwrap();
    assert!(matches!(
        squash_branch_onto(
            &fixture.jj,
            &fixture.store,
            "feature",
            &base,
            &base,
            "stale"
        ),
        Err(SquashError::CoordinatesChanged)
    ));
    assert!(matches!(
        squash_branch_onto(
            &fixture.jj.with_operation_budget(Duration::ZERO),
            &fixture.store,
            "feature",
            &source,
            &base,
            "expired"
        ),
        Err(SquashError::TimedOut)
    ));
    assert_eq!(operation_id(&fixture.jj, &fixture.store).unwrap(), before);
    assert_eq!(
        bookmark_commit(&fixture.jj, &fixture.store, "feature").unwrap(),
        source
    );
}

#[test]
#[serial_test::serial(jj)]
fn a_squash_github_wrote_borrows_only_the_receipts_of_its_exact_twin() {
    let Some(fixture) = ReplayFixture::new(false) else {
        return;
    };
    let dir = fixture.project.path();
    let landed = ["feature~1", "feature"].map(|rev| git_stdout(dir, &["rev-parse", rev]));
    let base = git_stdout(dir, &["rev-parse", "main"]);
    let twin = |same_tree: bool| {
        futures::executor::block_on(async {
            let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
            let commit = |hex: &str| {
                repo.store()
                    .get_commit(&CommitId::try_from_hex(hex).unwrap())
                    .unwrap()
            };
            let tree = commit(if same_tree { &landed[1] } else { &base }).tree();
            let mut tx = repo.start_transaction();
            tx.repo_mut()
                .new_commit(vec![commit(&base).id().clone()], tree)
                .set_predecessors(
                    landed
                        .iter()
                        .map(|hex| CommitId::try_from_hex(hex).unwrap())
                        .collect(),
                )
                .set_description("validated squash")
                .detach()
                .write_hidden()
                .await
                .unwrap()
                .id()
                .hex()
        })
    };
    let (validated, other) = (twin(true), twin(false));
    let tree = git_stdout(dir, &["rev-parse", &format!("{validated}^{{tree}}")]);
    let merged = git_stdout(
        dir,
        &["commit-tree", &tree, "-p", &base, "-m", "squash (#1)"],
    );
    git(dir, &["update-ref", "refs/heads/main", &merged]);
    fixture.run(&["git", "import"]);

    let recognized = || {
        let snapshot = fixture.snapshot();
        assert_eq!(snapshot.coordinate.base, merged);
        let deadline = Deadline::at(Instant::now() + Duration::from_secs(30));
        futures::executor::block_on(async {
            let commit = |hex: &str| {
                snapshot
                    .repo
                    .store()
                    .get_commit(&CommitId::try_from_hex(hex).unwrap())
                    .unwrap()
            };
            let (head, base) = (commit(&landed[1]), commit(&merged));
            let commits = branch_commits(
                snapshot.repo.as_ref(),
                head.id(),
                base.id(),
                &deadline,
                None,
            )
            .await
            .unwrap();
            replay_boundaries(&snapshot, &commits, &head, &base, &deadline)
                .await
                .unwrap()
                .1
                .len()
        })
    };
    let link = |target: &str| {
        crate::jj::link_landed_receipts(&fixture.jj, &fixture.store, &merged, target)
    };
    assert_eq!(recognized(), 0, "GitHub's commit names no landed work");
    assert!(!link(&other).unwrap(), "another tree is never linked");
    git(
        dir,
        &["update-ref", &format!("refs/cairn/landed/{merged}"), &other],
    );
    assert_eq!(recognized(), 0, "a link is checked again when it is read");
    assert!(link(&validated).unwrap());
    assert_eq!(recognized(), 2, "both landed commits are recognized");

    let prune = || crate::jj::prune_landed_receipts(&fixture.jj, &fixture.store).unwrap();
    assert_eq!(prune(), 0, "a branch cut before the landing still needs it");
    git(dir, &["update-ref", "refs/heads/feature", &merged]);
    assert_eq!(prune(), 1, "every branch now holds the landing");
}

#[test]
#[serial_test::serial(jj)]
fn branch_only_squash_receipts_keep_foreign_reverts_but_never_absorb_an_amendment() {
    let Some(fixture) = ReplayFixture::new(false) else {
        return;
    };
    let (base, source, foreign, foreign_owner) = futures::executor::block_on(async {
        let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
        let base = repo
            .store()
            .get_commit(&normal_target(&repo, "main").unwrap())
            .unwrap();
        let mut tx = repo.start_transaction();
        let foreign =
            fixture_commit(tx.repo_mut(), &base, "foreign.txt", "old foreign effect\n").await;
        let owner = fixture_commit(
            tx.repo_mut(),
            &foreign,
            "foreign-owner.txt",
            "new owner delta\n",
        )
        .await;
        let ours = fixture_commit(tx.repo_mut(), &base, "source.txt", "source delta\n").await;
        let combined =
            fixture_commit(tx.repo_mut(), &ours, "foreign.txt", "old foreign effect\n").await;
        let merged = tx
            .repo_mut()
            .new_commit(
                vec![ours.id().clone(), foreign.id().clone()],
                combined.tree(),
            )
            .set_description("merge exact foreign identity")
            .detach()
            .write_hidden()
            .await
            .unwrap();
        let mut tree = MergedTreeBuilder::new(merged.tree());
        tree.set_or_remove(
            RepoPathBuf::from_internal_string("foreign.txt").unwrap(),
            Merge::resolved(None),
        );
        let tree = tree.write_tree().await.unwrap();
        let source = tx
            .repo_mut()
            .new_commit(vec![merged.id().clone()], tree)
            .set_description("revert foreign effect")
            .detach()
            .write_hidden()
            .await
            .unwrap();
        for (name, commit) in [("feature", &source), ("foreign-owner", &owner)] {
            tx.repo_mut().add_head(commit).await.unwrap();
            tx.repo_mut().set_local_bookmark_target(
                RefName::new(name),
                RefTarget::normal(commit.id().clone()),
            );
        }
        tx.repo_mut().set_remote_bookmark(
            RefName::new("feature").to_remote_symbol(jj_lib::ref_name::RemoteName::new("origin")),
            jj_lib::op_store::RemoteRef {
                target: RefTarget::normal(source.id().clone()),
                state: jj_lib::op_store::RemoteRefState::Tracked,
            },
        );
        tx.commit("seed source merge and later revert with an independent owner")
            .await
            .unwrap();
        (base, source, foreign, owner)
    });
    let report = squash_branch_onto(
        &fixture.jj,
        &fixture.store,
        "feature",
        &source.id().hex(),
        &base.id().hex(),
        "land net source tree",
    )
    .unwrap();
    origin_copy_is_superseded_with_accepted(
        &fixture.jj,
        &fixture.store,
        "feature",
        &report.squashed_commit,
        &source.id().hex(),
        &[],
        Duration::from_secs(60),
    )
    .unwrap();
    let snapshot = capture_branch_advance(&fixture.store, "foreign-owner", "feature").unwrap();
    let candidate =
        compute_branch_advance(&fixture.jj, snapshot, None, Duration::from_secs(60)).unwrap();
    assert_eq!(candidate.dropped_commit_ids(), &[foreign.id().hex()]);
    assert_eq!(candidate.head.change_id(), foreign_owner.change_id());
    let path = RepoPathBuf::from_internal_string("foreign.txt").unwrap();
    assert!(
        futures::executor::block_on(candidate.head.tree().path_value(&path))
            .unwrap()
            .as_resolved()
            .is_some_and(Option::is_none)
    );
    assert_eq!(
        git_stdout(
            fixture.project.path(),
            &["show", &format!("{}:foreign-owner.txt", candidate.head())]
        ),
        "new owner delta"
    );
    let foreign_candidate = candidate;
    let amended = futures::executor::block_on(async {
        let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
        let mut tx = repo.start_transaction();
        let tree =
            fixture_commit(tx.repo_mut(), &base, "foreign.txt", "new owner amendment\n").await;
        let amended = tx
            .repo_mut()
            .rewrite_commit(&foreign)
            .set_predecessors(vec![foreign.id().clone()])
            .set_tree(tree.tree())
            .set_description("amend old foreign identity")
            .detach()
            .write_hidden()
            .await
            .unwrap();
        tx.repo_mut().add_head(&amended).await.unwrap();
        tx.repo_mut().set_local_bookmark_target(
            RefName::new("amended-owner"),
            RefTarget::normal(amended.id().clone()),
        );
        tx.commit("owner authors a new version absent from the squash receipt")
            .await
            .unwrap();
        amended
    });
    let snapshot = capture_branch_advance(&fixture.store, "amended-owner", "feature").unwrap();
    let candidate =
        compute_branch_advance(&fixture.jj, snapshot, None, Duration::from_secs(60)).unwrap();
    assert_eq!(candidate.head.change_id(), amended.change_id());
    assert_eq!(
        git_stdout(
            fixture.project.path(),
            &["show", &format!("{}:foreign.txt", candidate.head())]
        ),
        "new owner amendment"
    );
    assert_eq!(
        bookmark_commit(&fixture.jj, &fixture.store, "foreign-owner").unwrap(),
        foreign_owner.id().hex()
    );
    futures::executor::block_on(async {
        let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
        let mut tx = repo.start_transaction();
        let own = fixture_commit(
            tx.repo_mut(),
            &source,
            "child.txt",
            "child-owned merge work\n",
        )
        .await;
        let child = tx
            .repo_mut()
            .new_commit(vec![own.id().clone(), foreign.id().clone()], own.tree())
            .set_description("child retains foreign merge arm")
            .detach()
            .write_hidden()
            .await
            .unwrap();
        tx.repo_mut().add_head(&child).await.unwrap();
        tx.repo_mut().set_local_bookmark_target(
            RefName::new("source-child"),
            RefTarget::normal(child.id().clone()),
        );
        tx.repo_mut().set_remote_bookmark(
            RefName::new("feature").to_remote_symbol(jj_lib::ref_name::RemoteName::new("origin")),
            jj_lib::op_store::RemoteRef {
                target: RefTarget::normal(amended.id().clone()),
                state: jj_lib::op_store::RemoteRefState::Tracked,
            },
        );
        tx.commit("retain a foreign arm and observe outside origin amendment")
            .await
            .unwrap();
    });
    let snapshot = capture_branch_advance(&fixture.store, "source-child", "feature").unwrap();
    futures::executor::block_on(async {
        let deadline = Deadline::at(Instant::now() + Duration::from_secs(60));
        let head = snapshot
            .repo
            .store()
            .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.head).unwrap())
            .unwrap();
        let base = snapshot
            .repo
            .store()
            .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.base).unwrap())
            .unwrap();
        let commits = branch_commits(
            snapshot.repo.as_ref(),
            head.id(),
            base.id(),
            &deadline,
            None,
        )
        .await
        .unwrap();
        let (pinned, mapping) = replay_boundaries(&snapshot, &commits, &head, &base, &deadline)
            .await
            .unwrap();
        assert!(!pinned.contains(foreign.id()));
        assert!(
            mapping.contains_key(foreign.id()),
            "the exact receipt governs this merge parent"
        );
    });
    let error = origin_copy_is_superseded_with_accepted(
        &fixture.jj,
        &fixture.store,
        "feature",
        &report.squashed_commit,
        &amended.id().hex(),
        &[],
        Duration::from_secs(60),
    )
    .unwrap_err();
    let AdvanceComputeError::UnaccountedRemoteCommits { commits } = error else {
        panic!("outside owner amendment must have a named refusal: {error}");
    };
    assert!(commits.contains(&amended.id().hex()));

    let origin = TempDir::new().unwrap();
    git(origin.path(), &["init", "--bare", "-q", "-b", "main"]);
    git(
        fixture.project.path(),
        &["remote", "add", "origin", origin.path().to_str().unwrap()],
    );
    git(
        fixture.project.path(),
        &[
            "push",
            "--quiet",
            "origin",
            &format!("{}:refs/heads/foreign-owner", foreign_owner.id().hex()),
        ],
    );
    futures::executor::block_on(async {
        let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
        let mut tx = repo.start_transaction();
        tx.repo_mut().set_remote_bookmark(
            RefName::new("foreign-owner")
                .to_remote_symbol(jj_lib::ref_name::RemoteName::new("origin")),
            jj_lib::op_store::RemoteRef {
                target: RefTarget::normal(foreign_owner.id().clone()),
                state: jj_lib::op_store::RemoteRefState::Tracked,
            },
        );
        tx.commit("record the child's exact old origin coordinate")
            .await
            .unwrap();
    });
    let unchanged_child = bookmark_commit(&fixture.jj, &fixture.store, "source-child").unwrap();
    let installed = install_branch_advance_exported(&fixture.jj, foreign_candidate).unwrap();
    installed.export.unwrap();
    assert_eq!(installed.dropped_commit_ids, [foreign.id().hex()]);
    origin_copy_is_superseded_with_accepted(
        &fixture.jj,
        &fixture.store,
        "foreign-owner",
        &installed.head,
        &foreign_owner.id().hex(),
        &[],
        Duration::from_secs(60),
    )
    .unwrap();
    let claims = [AcceptedAdvanceDrops {
        head_after: installed.head.clone(),
        dropped_commit_ids: installed.dropped_commit_ids.clone(),
    }];
    struct RestoreAncestorLimit(usize);
    impl Drop for RestoreAncestorLimit {
        fn drop(&mut self) {
            REMOTE_PROOF_ANCESTOR_LIMIT.with(|limit| limit.set(self.0));
        }
    }
    let limit_scope =
        RestoreAncestorLimit(REMOTE_PROOF_ANCESTOR_LIMIT.with(|limit| limit.replace(0)));
    let missing = origin_copy_is_superseded_with_accepted(
        &fixture.jj,
        &fixture.store,
        "foreign-owner",
        &installed.head,
        &foreign_owner.id().hex(),
        &[],
        Duration::from_secs(60),
    )
    .unwrap_err();
    assert!(
        matches!(missing, AdvanceComputeError::UnaccountedRemoteCommits { ref commits }
        if commits == &[foreign.id().hex()])
    );
    origin_copy_is_superseded_with_accepted(
        &fixture.jj,
        &fixture.store,
        "foreign-owner",
        &installed.head,
        &foreign_owner.id().hex(),
        &claims,
        Duration::from_secs(60),
    )
    .unwrap();
    let accepted = push_managed_branch_unrecorded(
        &fixture.jj,
        &fixture.store,
        "foreign-owner",
        Some(&foreign_owner.id().hex()),
        &installed.head,
        Some(&claims),
    )
    .unwrap();
    drop(limit_scope);
    readback_leased_push(&fixture.jj, &fixture.store, &accepted).unwrap();
    record_leased_push(&fixture.jj, &fixture.store, &accepted).unwrap();
    assert_eq!(
        git_stdout(origin.path(), &["rev-parse", "refs/heads/foreign-owner"]),
        installed.head
    );
    assert_eq!(
        bookmark_commit(&fixture.jj, &fixture.store, "source-child").unwrap(),
        unchanged_child
    );
    assert_eq!(
        bookmark_commit(&fixture.jj, &fixture.store, "amended-owner").unwrap(),
        amended.id().hex()
    );
    git(
        fixture.project.path(),
        &[
            "push",
            "--quiet",
            "--force",
            "origin",
            &format!("{}:refs/heads/foreign-owner", amended.id().hex()),
        ],
    );
    futures::executor::block_on(async {
        let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
        let mut tx = repo.start_transaction();
        tx.repo_mut().set_remote_bookmark(
            RefName::new("foreign-owner")
                .to_remote_symbol(jj_lib::ref_name::RemoteName::new("origin")),
            jj_lib::op_store::RemoteRef {
                target: RefTarget::normal(amended.id().clone()),
                state: jj_lib::op_store::RemoteRefState::Tracked,
            },
        );
        tx.commit("observe an outside owner's exact amendment on origin")
            .await
            .unwrap();
    });
    let outside = origin_copy_is_superseded_with_accepted(
        &fixture.jj,
        &fixture.store,
        "foreign-owner",
        &installed.head,
        &amended.id().hex(),
        &claims,
        Duration::from_secs(60),
    )
    .unwrap_err();
    assert!(
        matches!(outside, AdvanceComputeError::UnaccountedRemoteCommits { ref commits }
        if commits.contains(&amended.id().hex()))
    );
    let refused = push_managed_branch_unrecorded(
        &fixture.jj,
        &fixture.store,
        "foreign-owner",
        Some(&amended.id().hex()),
        &installed.head,
        Some(&claims),
    )
    .unwrap_err();
    assert!(matches!(
        refused,
        LeasedPushError::RemoteRewriteUnproven { .. }
    ));
    assert_eq!(
        git_stdout(origin.path(), &["rev-parse", "refs/heads/foreign-owner"]),
        amended.id().hex()
    );
}

#[test]
#[serial_test::serial(jj)]
fn branch_only_squash_export_failure_cannot_rollback_over_a_new_owner_commit() {
    let Some(fixture) = ReplayFixture::new(false) else {
        return;
    };
    let candidate = compute_branch_advance(
        &fixture.jj,
        fixture.snapshot(),
        None,
        Duration::from_secs(60),
    )
    .unwrap();
    let prepared = install_branch_advance_exported(&fixture.jj, candidate).unwrap();
    prepared.export.unwrap();
    let source = prepared.head;
    let base = bookmark_commit(&fixture.jj, &fixture.store, "main").unwrap();
    let store = fixture.store.clone();
    let owner_head = std::rc::Rc::new(std::cell::RefCell::new(None));
    let recorded = owner_head.clone();
    at_step("rebase: before export", move || {
        let head = futures::executor::block_on(async {
            let repo = crate::load_repo_at_head(&store).await.unwrap();
            let parent = repo
                .store()
                .get_commit(&normal_target(&repo, "feature").unwrap())
                .unwrap();
            let mut tx = repo.start_transaction();
            let own = fixture_commit(
                tx.repo_mut(),
                &parent,
                "owner-new.txt",
                "sealed during export\n",
            )
            .await;
            tx.repo_mut().add_head(&own).await.unwrap();
            tx.repo_mut().set_local_bookmark_target(
                RefName::new("feature"),
                RefTarget::normal(own.id().clone()),
            );
            tx.commit("owner seals after squash acceptance")
                .await
                .unwrap();
            own.id().hex()
        });
        *recorded.borrow_mut() = Some(head);
    });
    squash_branch_onto(
        &fixture.jj,
        &fixture.store,
        "feature",
        &source,
        &base,
        "landing",
    )
    .unwrap_err();
    let own = owner_head.borrow().clone().unwrap();
    assert_eq!(
        bookmark_commit(&fixture.jj, &fixture.store, "feature").unwrap(),
        own
    );
    assert_eq!(
        git_stdout(
            fixture.project.path(),
            &["show", &format!("{own}:owner-new.txt")]
        ),
        "sealed during export"
    );
}

#[test]
#[ignore = "explicit capacity/resource evidence workload"]
#[serial_test::serial(jj)]
fn deterministic_300_by_64_squash_capacity() {
    let fixture = ReplayFixture::new(false).expect("bundled jj required");
    let started = Instant::now();
    let expected = futures::executor::block_on(async {
        let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
        let base = repo
            .store()
            .get_commit(&normal_target(&repo, "main").unwrap())
            .unwrap();
        let mut tx = repo.start_transaction();
        let mut head = base;
        let mut expected = HashSet::new();
        for source in 0..300 {
            let predecessors = (0..64)
                .map(|version| {
                    CommitId::try_from_hex(format!("{:040x}", 1 + source * 64 + version)).unwrap()
                })
                .collect::<Vec<_>>();
            expected.extend(predecessors.iter().cloned());
            head = tx
                .repo_mut()
                .new_commit(vec![head.id().clone()], head.tree())
                .set_description(format!("source {source}"))
                .set_predecessors(predecessors)
                .write()
                .await
                .unwrap();
            expected.insert(head.id().clone());
        }
        tx.repo_mut().set_local_bookmark_target(
            RefName::new("feature"),
            RefTarget::normal(head.id().clone()),
        );
        tx.commit("deterministic 300 source capacity fixture")
            .await
            .unwrap();
        expected
    });
    let construction = started.elapsed();
    let squash_started = Instant::now();
    let (candidate, _) = compute_branch_squash(
        &fixture.jj,
        fixture.snapshot(),
        "300 by 64 capacity",
        Duration::from_secs(30),
    )
    .unwrap();
    let squash_elapsed = squash_started.elapsed();
    assert_eq!(
        candidate
            .head
            .store_commit()
            .predecessors
            .iter()
            .cloned()
            .collect::<HashSet<_>>(),
        expected
    );
    assert_eq!(expected.len(), 19_500);
    let rewrite_started = Instant::now();
    let retained = rewrite_predecessors(
        &candidate.head,
        &Deadline::at(Instant::now() + Duration::from_secs(30)),
    )
    .unwrap();
    let rewrite_elapsed = rewrite_started.elapsed();
    let retained = retained.into_iter().collect::<HashSet<_>>();
    assert!(expected.is_subset(&retained));
    let old = fixture.snapshot().coordinate.head;
    let squash_id = candidate.head.id().clone();
    install_branch_advance_local(&fixture.jj, candidate).unwrap();
    let repo = futures::executor::block_on(crate::load_repo_at_head(&fixture.store)).unwrap();
    let base = repo.store().get_commit(&squash_id).unwrap();
    let old = repo
        .store()
        .get_commit(&CommitId::try_from_hex(&old).unwrap())
        .unwrap();
    let discovery_started = Instant::now();
    assert_eq!(
        exact_base_successor(
            repo.as_ref(),
            &old,
            &base,
            &HashSet::from([squash_id.clone()]),
            true,
            &Deadline::at(Instant::now() + Duration::from_secs(30))
        )
        .unwrap(),
        Some(squash_id.clone())
    );
    let discovery_elapsed = discovery_started.elapsed();
    use jj_lib::stacked_table::{TableSegment, TableStore};
    let table = TableStore::load(fixture.store.join(".jj/repo/store/extra"), 20)
        .get_head()
        .unwrap();
    let encoded = table.get_value(squash_id.as_bytes()).unwrap().len();
    eprintln!("300x64 construction={construction:?} squash={squash_elapsed:?} rewrite={rewrite_elapsed:?} exact_successor={discovery_elapsed:?} receipt_count={} encoded_extras_bytes={encoded}", expected.len());
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        eprintln!(
            "resource {}",
            status
                .lines()
                .find(|line| line.starts_with("VmHWM:"))
                .unwrap_or("VmHWM unavailable")
        );
    }
}
