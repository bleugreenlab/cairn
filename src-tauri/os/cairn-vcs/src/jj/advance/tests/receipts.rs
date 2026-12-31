use super::*;

#[test]
fn independent_receipt_scan_budget_refuses_aggregate_exhaustion() {
    let deadline = Deadline::at(Instant::now() + Duration::from_secs(30));
    let mut scan = ReceiptScanBudget::default();
    for _ in 0..65_536 {
        scan.record(0, &deadline).unwrap();
    }
    assert_eq!((scan.commits, scan.edges), (0, 0));
    for _ in 0..65_536 {
        scan.record(1, &deadline).unwrap();
    }
    assert!(matches!(
        scan.record(1, &deadline),
        Err(AdvanceComputeError::EvidenceLimit {
            domain: EvidenceDomain::ReceiptScanCommits,
            limit: 65_536
        })
    ));
    let mut scan = ReceiptScanBudget::default();
    for _ in 0..32 {
        scan.record(SQUASH_RECEIPT_LIMIT, &deadline).unwrap();
    }
    assert_eq!(scan.edges, 1_048_576);
    assert!(matches!(
        scan.record(1, &deadline),
        Err(AdvanceComputeError::EvidenceLimit {
            domain: EvidenceDomain::ReceiptScanEdges,
            limit: 1_048_576
        })
    ));
    assert!(matches!(
        ReceiptScanBudget::default().record(1, &Deadline::at(Instant::now())),
        Err(AdvanceComputeError::TimedOut)
    ));
}

#[test]
#[serial_test::serial(jj)]
#[ignore = "manual backend quota acceptance; keeps large object workload out of review budget"]
fn independent_receipt_boundaries_preserve_unknowns_without_installation() {
    let fixture = ReplayFixture::new(false).expect("bundled jj required for quota acceptance");
    let mut snapshot = fixture.snapshot();
    let original_head = snapshot.coordinate.head.clone();
    let bookmarks = snapshot
        .repo
        .view()
        .local_bookmarks()
        .map(|(name, target)| (name.as_str().to_owned(), target.clone()))
        .collect::<std::collections::BTreeMap<_, _>>();
    futures::executor::block_on(async {
        let base = snapshot
            .repo
            .store()
            .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.base).unwrap())
            .unwrap();
        let deadline = Deadline::at(Instant::now() + Duration::from_secs(120));
        let unknown = (1..=RECEIPT_CAPACITY + 1)
            .map(|n| CommitId::try_from_hex(format!("{n:040x}")).unwrap())
            .collect::<Vec<_>>();
        assert!(matches!(
            snapshot.repo.store().get_commit(&unknown[0]),
            Err(jj_lib::backend::BackendError::ObjectNotFound { .. })
        ));
        let mut tx = snapshot.repo.start_transaction();
        let structural = tx
            .repo_mut()
            .new_commit(vec![base.id().clone()], base.tree())
            .detach()
            .write_hidden()
            .await
            .unwrap();
        let mut receipts = unknown[..REWRITE_RECEIPT_LIMIT - 1].to_vec();
        receipts.extend([structural.id().clone(), structural.id().clone()]);
        let maximum = tx
            .repo_mut()
            .new_commit(vec![base.id().clone()], base.tree())
            .set_predecessors(receipts)
            .detach()
            .write_hidden()
            .await
            .unwrap();
        let mut temporal = maximum.clone();
        let mut versions = vec![maximum.id().clone()];
        for number in 0..TEMPORAL_PREDECESSOR_LIMIT + 5 {
            temporal = tx
                .repo_mut()
                .rewrite_commit(&temporal)
                .set_predecessors(Vec::new())
                .set_description(format!("temporal {number}"))
                .detach()
                .write_hidden()
                .await
                .unwrap();
            versions.push(temporal.id().clone());
        }
        versions.reverse();
        let mut combined = maximum.store_commit().predecessors.clone();
        combined.extend(versions);
        let temporal = tx
            .repo_mut()
            .rewrite_commit(&temporal)
            .set_predecessors(combined)
            .detach()
            .write_hidden()
            .await
            .unwrap();
        let mixed = rewrite_predecessors(&temporal, &deadline).unwrap();
        assert_eq!(
            mixed.len(),
            REWRITE_RECEIPT_LIMIT + TEMPORAL_PREDECESSOR_LIMIT
        );
        assert!(mixed.contains(structural.id()));
        assert!(mixed.contains(&unknown[REWRITE_RECEIPT_LIMIT - 2]));
        assert!(
            !mixed.contains(maximum.id()),
            "only positively classified temporal evidence expires"
        );
        let retained = rewrite_predecessors(&maximum, &deadline).unwrap();
        assert_eq!(retained.len(), REWRITE_RECEIPT_LIMIT + 1);
        assert!(retained.contains(structural.id()));
        assert!(retained.contains(&unknown[REWRITE_RECEIPT_LIMIT - 2]));
        assert_eq!(retained.last(), Some(maximum.id()));
        let overflow = tx
            .repo_mut()
            .rewrite_commit(&maximum)
            .set_predecessors(unknown[..REWRITE_RECEIPT_LIMIT + 1].to_vec())
            .detach()
            .write_hidden()
            .await
            .unwrap();
        assert!(matches!(
            rewrite_predecessors(&overflow, &deadline),
            Err(AdvanceComputeError::EvidenceLimit {
                domain: EvidenceDomain::RewriteReceipts,
                limit: REWRITE_RECEIPT_LIMIT
            })
        ));
        assert!(matches!(
            rewrite_predecessors(&maximum, &Deadline::at(Instant::now())),
            Err(AdvanceComputeError::TimedOut)
        ));
        let malformed = tx
            .repo_mut()
            .rewrite_commit(&maximum)
            .set_predecessors(vec![CommitId::try_from_hex("abcd").unwrap()])
            .detach()
            .write_hidden()
            .await
            .unwrap();
        assert!(matches!(
            rewrite_predecessors(&malformed, &deadline),
            Err(AdvanceComputeError::UnknownEvidence { .. })
        ));
        for (count, succeeds) in [
            (SQUASH_RECEIPT_LIMIT - 1, true),
            (SQUASH_RECEIPT_LIMIT, false),
        ] {
            let mut inherited = unknown[..count].to_vec();
            inherited.extend([base.id().clone(), base.id().clone(), unknown[0].clone()]);
            let source = tx
                .repo_mut()
                .new_commit(vec![base.id().clone()], base.tree())
                .set_predecessors(inherited)
                .set_description(format!("boundary {count}"))
                .detach()
                .write_hidden()
                .await
                .unwrap();
            tx.repo_mut().add_head(&source).await.unwrap();
            snapshot.repo = tx.commit("seed bounded receipts").await.unwrap();
            snapshot.coordinate.head = source.id().hex();
            let mut captured = quota_sync(|| fixture.snapshot());
            captured.repo = snapshot.repo.clone();
            captured.coordinate = snapshot.coordinate.clone();
            let result = quota_sync(|| {
                compute_branch_squash(&fixture.jj, captured, "bounded", Duration::from_secs(120))
            });
            if succeeds {
                let (candidate, _) = result.unwrap();
                let actual = &candidate.head.store_commit().predecessors;
                assert_eq!(actual.len(), SQUASH_RECEIPT_LIMIT);
                assert!(actual.contains(source.id()));
                assert!(!actual.contains(base.id()));
                assert_eq!(candidate.head.parent_ids(), &[base.id().clone()]);
                assert_eq!(candidate.head.tree_ids(), source.tree_ids());
                assert!(candidate.dropped_commit_ids().is_empty());
            } else {
                assert!(matches!(
                    result,
                    Err(AdvanceComputeError::EvidenceLimit {
                        domain: EvidenceDomain::SquashReceipts,
                        limit: SQUASH_RECEIPT_LIMIT
                    })
                ));
            }
            tx = snapshot.repo.start_transaction();
        }
        let source = tx
            .repo_mut()
            .new_commit(vec![base.id().clone()], base.tree())
            .set_predecessors(vec![CommitId::try_from_hex("abcd").unwrap()])
            .detach()
            .write_hidden()
            .await
            .unwrap();
        tx.repo_mut().add_head(&source).await.unwrap();
        let mut captured = quota_sync(|| fixture.snapshot());
        captured.repo = tx.commit("seed malformed receipt").await.unwrap();
        captured.coordinate.head = source.id().hex();
        captured.coordinate.base = base.id().hex();
        assert!(matches!(
            quota_sync(|| compute_branch_squash(
                &fixture.jj,
                captured,
                "malformed",
                Duration::from_secs(120)
            )),
            Err(AdvanceComputeError::UnknownEvidence { .. })
        ));
    });
    let after = fixture.snapshot();
    assert_eq!(
        after
            .repo
            .view()
            .local_bookmarks()
            .map(|(name, target)| (name.as_str().to_owned(), target.clone()))
            .collect::<std::collections::BTreeMap<_, _>>(),
        bookmarks
    );
    assert_eq!(after.coordinate.head, original_head);
}

#[test]
#[serial_test::serial(jj)]
#[ignore = "manual backend quota acceptance; keeps large object workload out of review budget"]
fn independent_source_history_limit_is_not_the_receipt_capacity() {
    let fixture = ReplayFixture::new(false).expect("bundled jj required for quota acceptance");
    let snapshot = fixture.snapshot();
    futures::executor::block_on(async {
        let base = snapshot
            .repo
            .store()
            .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.base).unwrap())
            .unwrap();
        let mut tx = snapshot.repo.start_transaction();
        let mut tip = base.clone();
        let deadline = Deadline::at(Instant::now() + Duration::from_secs(120));
        for number in 1..=SOURCE_HISTORY_LIMIT + 1 {
            tip = tx
                .repo_mut()
                .new_commit(vec![tip.id().clone()], base.tree())
                .set_description(format!("source {number}"))
                .detach()
                .write_hidden()
                .await
                .unwrap();
            if number == SOURCE_HISTORY_LIMIT {
                tx.repo_mut().add_head(&tip).await.unwrap();
                assert_eq!(
                    branch_commits(
                        tx.repo(),
                        tip.id(),
                        base.id(),
                        &deadline,
                        Some(SOURCE_HISTORY_LIMIT)
                    )
                    .await
                    .unwrap()
                    .len(),
                    SOURCE_HISTORY_LIMIT
                );
            }
        }
        tx.repo_mut().add_head(&tip).await.unwrap();
        assert!(matches!(
            branch_commits(
                tx.repo(),
                tip.id(),
                base.id(),
                &deadline,
                Some(SOURCE_HISTORY_LIMIT)
            )
            .await,
            Err(AdvanceComputeError::EvidenceLimit {
                domain: EvidenceDomain::SourceHistory,
                limit: SOURCE_HISTORY_LIMIT
            })
        ));
        assert!(matches!(
            branch_commits(
                tx.repo(),
                tip.id(),
                base.id(),
                &Deadline::at(Instant::now()),
                Some(SOURCE_HISTORY_LIMIT)
            )
            .await,
            Err(AdvanceComputeError::TimedOut)
        ));
    });
    assert_eq!(fixture.snapshot().coordinate, snapshot.coordinate);
}

#[test]
#[serial_test::serial(jj)]
#[ignore = "manual aggregate evidence acceptance; million-edge scan"]
fn independent_aggregate_receipt_scan_never_returns_partial_mapping() {
    let fixture = ReplayFixture::new(false).expect("bundled jj required for quota acceptance");
    let mut snapshot = fixture.snapshot();
    let bookmarks = snapshot
        .repo
        .view()
        .local_bookmarks()
        .map(|(name, target)| (name.as_str().to_owned(), target.clone()))
        .collect::<std::collections::BTreeMap<_, _>>();
    futures::executor::block_on(async {
        let old = snapshot
            .repo
            .store()
            .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.head).unwrap())
            .unwrap();
        let base = snapshot
            .repo
            .store()
            .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.base).unwrap())
            .unwrap();
        let mut tx = snapshot.repo.start_transaction();
        let unknown = (1..SQUASH_RECEIPT_LIMIT)
            .map(|n| CommitId::try_from_hex(format!("{n:040x}")).unwrap())
            .collect::<Vec<_>>();
        let deadline = Deadline::at(Instant::now() + Duration::from_secs(120));
        let decoy = tx
            .repo_mut()
            .rewrite_commit(&old)
            .set_parents(vec![base.id().clone()])
            .set_predecessors(unknown.clone())
            .detach()
            .write_hidden()
            .await
            .unwrap();
        tx.repo_mut().add_head(&decoy).await.unwrap();
        assert!(
            exact_base_successor(
                tx.repo(),
                &old,
                &decoy,
                &HashSet::from([decoy.id().clone()]),
                true,
                &deadline
            )
            .unwrap()
            .is_none(),
            "same identity plus retained unknown IDs does not invent an exact edge"
        );
        let mut tip = base.clone();
        let mut receipts = unknown;
        receipts.push(old.id().clone());
        for number in 0..33 {
            tip = tx
                .repo_mut()
                .new_commit(vec![tip.id().clone()], base.tree())
                .set_predecessors(receipts.clone())
                .set_description(format!("aggregate receipt {number}"))
                .detach()
                .write_hidden()
                .await
                .unwrap();
        }
        tx.repo_mut().add_head(&tip).await.unwrap();
        snapshot.repo = tx.commit("seed aggregate evidence").await.unwrap();
        snapshot.coordinate.base = tip.id().hex();
        let commits = branch_commits(snapshot.repo.as_ref(), old.id(), tip.id(), &deadline, None)
            .await
            .unwrap();
        assert!(matches!(
            replay_boundaries(&snapshot, &commits, &old, &tip, &deadline).await,
            Err(AdvanceComputeError::EvidenceLimit {
                domain: EvidenceDomain::ReceiptScanEdges,
                limit: 1_048_576
            })
        ));
        assert!(matches!(
            quota_sync(|| compute_branch_advance(
                &fixture.jj,
                snapshot,
                None,
                Duration::from_secs(120)
            )),
            Err(AdvanceComputeError::EvidenceLimit {
                domain: EvidenceDomain::ReceiptScanEdges,
                limit: 1_048_576
            })
        ));
    });
    let after = fixture.snapshot();
    assert_eq!(
        after
            .repo
            .view()
            .local_bookmarks()
            .map(|(name, target)| (name.as_str().to_owned(), target.clone()))
            .collect::<std::collections::BTreeMap<_, _>>(),
        bookmarks
    );
}

#[test]
fn accepted_source_claims_are_exact_sorted_complete_or_typed_refusal() {
    let deadline = Deadline::at(Instant::now() + Duration::from_secs(30));
    let proven = (1..=ACCEPTED_SOURCE_CLAIM_LIMIT)
        .map(|number| CommitId::try_from_hex(format!("{number:040x}")).unwrap())
        .collect::<HashSet<_>>();
    let first = format!("{:040x}", 1);
    let claims = accepted_source_claims(vec![first.clone()], &proven, &deadline).unwrap();
    assert_eq!(claims.len(), ACCEPTED_SOURCE_CLAIM_LIMIT);
    assert_eq!(claims.first(), Some(&first));
    assert!(claims.windows(2).all(|pair| pair[0] < pair[1]));
    let overflow = format!("{:040x}", ACCEPTED_SOURCE_CLAIM_LIMIT + 1);
    assert!(matches!(
        accepted_source_claims(vec![overflow], &proven, &deadline),
        Err(AdvanceComputeError::EvidenceLimit {
            domain: EvidenceDomain::AcceptedClaims,
            limit: ACCEPTED_SOURCE_CLAIM_LIMIT
        })
    ));
    assert!(matches!(
        accepted_source_claims(Vec::new(), &proven, &Deadline::at(Instant::now())),
        Err(AdvanceComputeError::TimedOut)
    ));
}

#[test]
#[serial_test::serial(jj)]
fn removed_claim_guard_checks_both_actual_drops_and_proven_mappings() {
    let Some(fixture) = ReplayFixture::new(false) else {
        return;
    };
    let snapshot = fixture.snapshot();
    let head = snapshot
        .repo
        .store()
        .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.head).unwrap())
        .unwrap();
    let deadline = Deadline::at(Instant::now() + Duration::from_secs(30));
    for claims in [
        accepted_source_claims(vec![head.id().hex()], &HashSet::new(), &deadline).unwrap(),
        accepted_source_claims(
            Vec::new(),
            &HashSet::from([head.parent_ids()[0].clone()]),
            &deadline,
        )
        .unwrap(),
    ] {
        assert!(
            matches!(validate_removed_claims(snapshot.repo.as_ref(), &head, &claims, &deadline),
            Err(AdvanceComputeError::Repository(ref message)) if message.starts_with(REMOVED_CLAIM_INVARIANT))
        );
    }
    assert!(matches!(
        validate_removed_claims(
            snapshot.repo.as_ref(),
            &head,
            &[head.id().hex()[..12].to_string()],
            &deadline
        ),
        Err(AdvanceComputeError::UnknownEvidence { .. })
    ));
}

#[test]
#[serial_test::serial(jj)]
fn missing_predecessor_evidence_replays_instead_of_skipping() {
    let Some(fixture) = ReplayFixture::new(false) else {
        return;
    };
    let source = fixture.snapshot();
    let original = source
        .repo
        .store()
        .get_commit(&CommitId::try_from_hex(&source.coordinate.head).unwrap())
        .unwrap();
    fixture.run(&["bookmark", "set", "old-feature", "-r", &original.id().hex()]);
    let mut candidate = compute_branch_advance(
        &fixture.jj,
        fixture.snapshot(),
        None,
        Duration::from_secs(30),
    )
    .unwrap();
    candidate.head = block_on(async {
        let mut tx = candidate.snapshot.repo.start_transaction();
        tx.repo_mut()
            .rewrite_commit(&candidate.head)
            .set_predecessors(Vec::new())
            .set_description(candidate.head.description())
            .detach()
            .write_hidden()
            .await
            .map_err(|error| error.to_string())
    })
    .unwrap();
    install_branch_advance_exported(&fixture.jj, candidate)
        .unwrap()
        .export
        .unwrap();
    let snapshot = capture_branch_advance(&fixture.store, "old-feature", "feature").unwrap();
    let candidate =
        compute_branch_advance(&fixture.jj, snapshot, None, Duration::from_secs(30)).unwrap();
    assert!(
        candidate
            .healing
            .dropped
            .iter()
            .any(|label| label.contains("owner two")),
        "missing proof executes replay and canonical empty-drop, not a provenance skip"
    );
    assert_eq!(
        git_stdout(
            fixture.project.path(),
            &["show", &format!("{}:owner.txt", candidate.head())]
        ),
        "owner two"
    );
    install_branch_advance_exported(&fixture.jj, candidate)
        .unwrap()
        .export
        .unwrap();
}

#[test]
#[serial_test::serial(jj)]
fn flattened_hidden_predecessors_are_capped_and_keep_newest_versions() {
    let Some(fixture) = ReplayFixture::new(false) else {
        return;
    };
    let snapshot = fixture.snapshot();
    block_on(async {
        let mut tx = snapshot.repo.start_transaction();
        let original = snapshot
            .repo
            .store()
            .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.head).unwrap())
            .unwrap();
        let mut current = original.clone();
        let mut previous = current.id().clone();
        for number in 0..70 {
            previous = current.id().clone();
            current = tx
                .repo_mut()
                .rewrite_commit(&current)
                .set_predecessors(
                    rewrite_predecessors(
                        &current,
                        &Deadline::at(Instant::now() + Duration::from_secs(60)),
                    )
                    .unwrap(),
                )
                .set_description(format!("hidden version {number}"))
                .detach()
                .write_hidden()
                .await
                .unwrap();
        }
        assert_eq!(current.store_commit().predecessors.len(), 64);
        assert_eq!(current.store_commit().predecessors[0], previous);
        assert!(
            !current.store_commit().predecessors.contains(original.id()),
            "expired evidence falls back to replay instead of growing forever"
        );
        Ok(())
    })
    .unwrap();
}

#[test]
#[ignore = "lifecycle evidence: production carries with truncation, collection and reclaim between rewrites"]
#[serial_test::serial(jj)]
fn reclaimed_temporal_receipts_stay_unknown_and_accumulate_to_refusal() {
    let fixture =
        ReplayFixture::new(false).expect("bundled jj required for reclaim lifecycle evidence");
    let started = Instant::now();
    let git_dir = store_git_dir(&fixture.store).unwrap();
    let budget = Duration::from_secs(120);
    let original = CommitId::try_from_hex(&fixture.snapshot().coordinate.head).unwrap();
    git(
        fixture.project.path(),
        &["update-ref", "refs/dormant/original", &original.hex()],
    );
    let repo_at_head =
        || futures::executor::block_on(crate::load_repo_at_head(&fixture.store)).unwrap();
    let predecessors_of = |id: &CommitId| {
        repo_at_head()
            .store()
            .get_commit(id)
            .unwrap()
            .store_commit()
            .predecessors
            .clone()
    };
    let missing_of = |ids: &[CommitId]| -> Vec<CommitId> {
        let repo = repo_at_head();
        ids.iter()
            .filter(|id| match repo.store().get_commit(id) {
                Ok(_) => false,
                Err(jj_lib::backend::BackendError::ObjectNotFound { .. }) => true,
                Err(error) => panic!("{error}"),
            })
            .cloned()
            .collect()
    };
    let advance_base = |n: usize| {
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
            tx.commit("advance base for reclaim lifecycle")
                .await
                .unwrap();
        });
    };
    let carry = |n: usize| -> CommitId {
        advance_base(n);
        let candidate =
            compute_branch_advance(&fixture.jj, fixture.snapshot(), None, budget).unwrap();
        install_branch_advance_exported(&fixture.jj, candidate)
            .unwrap()
            .export
            .unwrap();
        CommitId::try_from_hex(&fixture.snapshot().coordinate.head).unwrap()
    };
    let maintain = |force: bool| {
        std::thread::sleep(Duration::from_millis(30));
        let cutoff = SystemTime::now();
        std::thread::sleep(Duration::from_millis(30));
        fixture.run(&[
            "bookmark",
            "set",
            "maintenance-marker",
            "-r",
            "main",
            "--allow-backwards",
        ]);
        let deadline = Instant::now() + Duration::from_secs(600);
        if let Some(mut prepared) =
            prepare_operation_log_truncation(&fixture.store, cutoff, deadline).unwrap()
        {
            prepared.finish(deadline, &()).unwrap();
        }
        if force {
            git(
                fixture.project.path(),
                &["reflog", "expire", "--expire-unreachable=now", "--all"],
            );
            fixture.run(&["debug", "reindex"]);
        }
        let future = SystemTime::now() + Duration::from_secs(60);
        collect_store_garbage(&fixture.store, future, future, future).unwrap();
        reclaim_unreachable_objects(&git_dir, future, Duration::ZERO).unwrap();
    };

    let mut generations = vec![original.clone()];
    for n in 0..3 {
        generations.push(carry(n));
        maintain(false);
    }
    assert!(
        missing_of(&generations).is_empty(),
        "normal maintenance keeps every replay generation reachable; if this fails, \
         reclaimed temporal IDs are now routine and accumulate on every carry"
    );

    maintain(true);
    let retired = missing_of(&generations);
    assert_eq!(
        retired,
        generations[1..generations.len() - 1].to_vec(),
        "a forced reclaim drops hidden generations, never the ref-protected original \
         or the live tip"
    );
    let live = generations.last().unwrap().clone();
    let mut unknown: Vec<CommitId> = retired.iter().rev().cloned().collect();
    let tip = carry(3);
    assert_eq!(
        predecessors_of(&tip),
        [unknown.clone(), vec![live, original.clone()]].concat(),
        "reclaimed temporal IDs are kept exactly, ahead of the loadable temporal window"
    );
    generations.push(tip);

    for n in 4..4 + TEMPORAL_PREDECESSOR_LIMIT {
        maintain(true);
        let previous = generations[generations.len() - 2].clone();
        assert_eq!(
            missing_of(std::slice::from_ref(&previous)),
            vec![previous.clone()]
        );
        unknown.push(previous);
        let live = generations.last().unwrap().clone();
        let tip = carry(n);
        assert_eq!(
            predecessors_of(&tip),
            [unknown.clone(), vec![live, original.clone()]].concat()
        );
        generations.push(tip);
    }
    assert!(
        unknown.len() > TEMPORAL_PREDECESSOR_LIMIT,
        "unknown receipts accumulate past the temporal window: {}",
        unknown.len()
    );
    let cycles_elapsed = started.elapsed();

    let live = generations.last().unwrap().clone();
    let filler: Vec<CommitId> = (1..=REWRITE_RECEIPT_LIMIT - unknown.len())
        .map(|n| CommitId::try_from_hex(format!("{n:040x}")).unwrap())
        .collect();
    let seeded = futures::executor::block_on(async {
        let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
        let tip = repo.store().get_commit(&live).unwrap();
        let predecessors = [filler.clone(), tip.store_commit().predecessors.clone()].concat();
        let mut tx = repo.start_transaction();
        let seeded = tx
            .repo_mut()
            .rewrite_commit(&tip)
            .set_predecessors(predecessors)
            .detach()
            .write_hidden()
            .await
            .unwrap();
        tx.repo_mut().add_head(&seeded).await.unwrap();
        tx.repo_mut().set_local_bookmark_target(
            RefName::new("feature"),
            RefTarget::normal(seeded.id().clone()),
        );
        tx.commit("seed unknown receipts to the rewrite limit")
            .await
            .unwrap();
        seeded.id().clone()
    });
    let at_limit = carry(4 + TEMPORAL_PREDECESSOR_LIMIT);
    let receipts = predecessors_of(&at_limit);
    assert_eq!(
        receipts[..REWRITE_RECEIPT_LIMIT],
        [filler, unknown.clone()].concat()[..],
        "exactly the limit of unknown receipts still carries"
    );
    assert_eq!(
        receipts[REWRITE_RECEIPT_LIMIT..],
        [
            seeded.clone(),
            generations[generations.len() - 2].clone(),
            original.clone()
        ][..]
    );

    maintain(true);
    assert_eq!(missing_of(std::slice::from_ref(&seeded)), vec![seeded]);
    advance_base(5 + TEMPORAL_PREDECESSOR_LIMIT);
    let operation = operation_id(&fixture.jj, &fixture.store).unwrap();
    let bookmark = bookmark_commit(&fixture.jj, &fixture.store, "feature").unwrap();
    let exported = git_stdout(fixture.project.path(), &["rev-parse", "feature"]);
    assert_eq!(bookmark, at_limit.hex());
    let refused = compute_branch_advance(&fixture.jj, fixture.snapshot(), None, budget).err();
    assert!(
        matches!(
            refused,
            Some(AdvanceComputeError::EvidenceLimit {
                domain: EvidenceDomain::RewriteReceipts,
                limit: REWRITE_RECEIPT_LIMIT,
            })
        ),
        "{refused:?}"
    );
    assert_eq!(
        operation_id(&fixture.jj, &fixture.store).unwrap(),
        operation
    );
    assert_eq!(
        bookmark_commit(&fixture.jj, &fixture.store, "feature").unwrap(),
        bookmark
    );
    assert_eq!(
        git_stdout(fixture.project.path(), &["rev-parse", "feature"]),
        exported
    );
    eprintln!(
        "reclaim-lifecycle carries={} unknown_after_cycles={} cycles={cycles_elapsed:?} total={:?}",
        generations.len() + 1,
        unknown.len(),
        started.elapsed()
    );
}

#[test]
#[serial_test::serial(jj)]
fn routine_receipts_outlive_temporal_window_and_source_history_limit() {
    let Some(fixture) = ReplayFixture::new(false) else {
        return;
    };
    let snapshot = fixture.snapshot();
    let store = snapshot.repo.store().clone();
    let base = store
        .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.base).unwrap())
        .unwrap();
    let original = store
        .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.head).unwrap())
        .unwrap();
    let deadline = Deadline::at(Instant::now() + Duration::from_secs(60));
    futures::executor::block_on(async {
        let mut tx = snapshot.repo.start_transaction();
        let structural = tx
            .repo_mut()
            .new_commit(vec![base.id().clone()], base.tree())
            .set_description("different change receipt")
            .detach()
            .write_hidden()
            .await
            .unwrap();
        let missing = (1..=3)
            .map(|n| CommitId::try_from_hex(format!("{n:040x}")).unwrap())
            .collect::<Vec<_>>();
        for id in &missing {
            assert!(matches!(
                store.get_commit(id),
                Err(jj_lib::backend::BackendError::ObjectNotFound { .. })
            ));
        }
        let mut versions = vec![original.clone()];
        for number in 0..TEMPORAL_PREDECESSOR_LIMIT + 2 {
            let next = tx
                .repo_mut()
                .rewrite_commit(versions.last().unwrap())
                .set_predecessors(Vec::new())
                .set_description(format!("same change {number}"))
                .detach()
                .write_hidden()
                .await
                .unwrap();
            versions.push(next);
        }
        let newest_first = versions
            .iter()
            .rev()
            .map(|commit| commit.id().clone())
            .collect::<Vec<_>>();
        let mut recorded = vec![
            missing[0].clone(),
            structural.id().clone(),
            newest_first[0].clone(),
            missing[1].clone(),
        ];
        recorded.extend(newest_first[1..].iter().cloned());
        recorded.extend([
            missing[2].clone(),
            structural.id().clone(),
            missing[0].clone(),
        ]);
        let tip = tx
            .repo_mut()
            .rewrite_commit(versions.last().unwrap())
            .set_predecessors(recorded)
            .set_description("mixed receipt tip")
            .detach()
            .write_hidden()
            .await
            .unwrap();
        let mut expected = vec![
            missing[0].clone(),
            structural.id().clone(),
            missing[1].clone(),
            missing[2].clone(),
            tip.id().clone(),
        ];
        expected.extend(
            newest_first[..TEMPORAL_PREDECESSOR_LIMIT - 1]
                .iter()
                .cloned(),
        );
        assert_eq!(rewrite_predecessors(&tip, &deadline).unwrap(), expected);
        assert!(!expected.contains(original.id()));
    });

    let fabricated = (1..=SOURCE_HISTORY_LIMIT + 1)
        .map(|n| CommitId::try_from_hex(format!("{:040x}", 0x1000_0000 + n)).unwrap())
        .collect::<Vec<_>>();
    let source = futures::executor::block_on(async {
        let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
        let mut tx = repo.start_transaction();
        let source = tx
            .repo_mut()
            .new_commit(vec![base.id().clone()], base.tree())
            .set_predecessors(fabricated.clone())
            .set_description("one source carrying inherited receipts")
            .write()
            .await
            .unwrap();
        tx.repo_mut().set_local_bookmark_target(
            RefName::new("feature"),
            RefTarget::normal(source.id().clone()),
        );
        tx.commit("seed inherited receipts beyond source history limit")
            .await
            .unwrap();
        source
    });
    let before = operation_id(&fixture.jj, &fixture.store).unwrap();
    let (candidate, _) = compute_branch_squash(
        &fixture.jj,
        fixture.snapshot(),
        "receipts beyond source history limit",
        Duration::from_secs(30),
    )
    .unwrap();
    let actual = &candidate.head.store_commit().predecessors;
    assert_eq!(actual.len(), SOURCE_HISTORY_LIMIT + 2);
    let mut expected = fabricated.into_iter().collect::<HashSet<_>>();
    expected.insert(source.id().clone());
    assert_eq!(actual.iter().cloned().collect::<HashSet<_>>(), expected);
    assert_eq!(candidate.head.parent_ids(), &[base.id().clone()]);
    assert_eq!(candidate.head.tree_ids(), source.tree_ids());
    assert!(candidate.dropped_commit_ids().is_empty());
    assert_eq!(operation_id(&fixture.jj, &fixture.store).unwrap(), before);
}

#[test]
#[ignore = "explicit maximum-receipt publication and resource workload"]
#[serial_test::serial(jj)]
fn remote_proof_checks_large_direct_receipt_and_missing_transitive_path() {
    let fixture = ReplayFixture::new(false).expect("bundled jj required for remote capacity proof");
    let started = Instant::now();
    let (local, remote) = futures::executor::block_on(async {
        let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
        let remote = repo
            .store()
            .get_commit(&normal_target(&repo, "feature").unwrap())
            .unwrap();
        let mut predecessors = (1..32_768)
            .map(|n| CommitId::try_from_hex(format!("{n:040x}")).unwrap())
            .collect::<Vec<_>>();
        predecessors.push(remote.id().clone());
        let mut tx = repo.start_transaction();
        let local = tx
            .repo_mut()
            .new_commit(vec![remote.parent_ids()[0].clone()], remote.tree())
            .set_predecessors(predecessors.clone())
            .set_description("maximum direct proof")
            .write()
            .await
            .unwrap();
        let local_id = local.id().hex();
        tx.repo_mut().set_local_bookmark_target(
            RefName::new("feature"),
            RefTarget::normal(local.id().clone()),
        );
        tx.repo_mut().set_remote_bookmark(
            RefName::new("feature").to_remote_symbol(jj_lib::ref_name::RemoteName::new("origin")),
            jj_lib::op_store::RemoteRef {
                target: RefTarget::normal(remote.id().clone()),
                state: jj_lib::op_store::RemoteRefState::Tracked,
            },
        );
        tx.commit("maximum remote receipt fixture").await.unwrap();
        (local_id, remote.id().hex())
    });
    crate::jj::export_git_verified(
        &fixture.jj,
        &fixture.store,
        true,
        "capacity export",
        &[("feature", &local)],
    )
    .unwrap();
    git(
        fixture.project.path(),
        &[
            "remote",
            "add",
            "origin",
            fixture.project.path().to_str().unwrap(),
        ],
    );
    git(
        fixture.project.path(),
        &["update-ref", "refs/remotes/origin/feature", &remote],
    );
    fixture.run(&["git", "import"]);
    let reopened = futures::executor::block_on(crate::load_repo_at_head(&fixture.store)).unwrap();
    let stored = reopened
        .store()
        .get_commit(&CommitId::try_from_hex(&local).unwrap())
        .unwrap();
    let tracked = reopened.view().get_remote_bookmark(
        RefName::new("feature").to_remote_symbol(jj_lib::ref_name::RemoteName::new("origin")),
    );
    assert!(tracked.is_tracked(), "named import must preserve tracking");
    assert_eq!(tracked.target.as_normal().unwrap().hex(), remote);
    assert_eq!(stored.store_commit().predecessors.len(), 32_768);
    assert_eq!(stored.store_commit().predecessors[32_767].hex(), remote);
    let old_remote = reopened
        .store()
        .get_commit(&CommitId::try_from_hex(&remote).unwrap())
        .unwrap();
    let rewrite_started = Instant::now();
    let retained = rewrite_predecessors(
        &stored,
        &Deadline::at(Instant::now() + Duration::from_secs(30)),
    )
    .unwrap();
    let rewrite_elapsed = rewrite_started.elapsed();
    assert_eq!(retained.len(), 32_769);
    let discovery_started = Instant::now();
    assert_eq!(
        exact_base_successor(
            reopened.as_ref(),
            &old_remote,
            &stored,
            &HashSet::from([stored.id().clone()]),
            true,
            &Deadline::at(Instant::now() + Duration::from_secs(30))
        )
        .unwrap(),
        Some(stored.id().clone())
    );
    let discovery_elapsed = discovery_started.elapsed();
    use jj_lib::stacked_table::{TableSegment, TableStore};
    let table = TableStore::load(fixture.store.join(".jj/repo/store/extra"), 20)
        .get_head()
        .unwrap();
    let encoded = table.get_value(stored.id().as_bytes()).unwrap().len();
    eprintln!("maximum receipt rewrite={rewrite_elapsed:?} exact_successor={discovery_elapsed:?} encoded_extras_bytes={encoded}");
    let proof_started = Instant::now();
    assert!(origin_copy_is_superseded_with_accepted(
        &fixture.jj,
        &fixture.store,
        "feature",
        &local,
        &remote,
        &[],
        Duration::from_secs(30)
    )
    .unwrap());
    eprintln!(
        "maximum receipt export/import/reopen={:?}; direct remote proof={:?}",
        started.elapsed(),
        proof_started.elapsed()
    );
    let unavailable = futures::executor::block_on(async {
        let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
        let mut tx = repo.start_transaction();
        let unknown = CommitId::try_from_hex("eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee").unwrap();
        assert!(repo.store().get_commit(&unknown).is_err());
        let local = tx
            .repo_mut()
            .new_commit(stored.parent_ids().to_vec(), stored.tree())
            .set_predecessors(vec![unknown])
            .set_description("unavailable intermediate is not proof")
            .write()
            .await
            .unwrap();
        tx.repo_mut().set_local_bookmark_target(
            RefName::new("feature"),
            RefTarget::normal(local.id().clone()),
        );
        let id = local.id().hex();
        tx.commit("unavailable intermediate").await.unwrap();
        id
    });
    assert!(
        matches!(origin_copy_is_superseded_with_accepted(&fixture.jj, &fixture.store, "feature", &unavailable, &remote, &[], Duration::from_secs(30)),
        Err(AdvanceComputeError::UnaccountedRemoteCommits { commits }) if commits.contains(&remote))
    );
}
