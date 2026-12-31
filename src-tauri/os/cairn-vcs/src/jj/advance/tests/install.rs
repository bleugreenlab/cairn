use super::*;

#[test]
#[serial_test::serial(jj)]
fn prepared_detection_and_operation_repair_are_explicit() {
    let Some(fixture) = ReplayFixture::new(false) else {
        return;
    };
    let snapshot = fixture.snapshot();
    let malformed = snapshot.coordinate.head[..12].to_string();
    assert!(matches!(
        snapshot.reachable_from_head(std::slice::from_ref(&malformed), Duration::from_secs(10)),
        Err(AdvanceComputeError::UnknownEvidence { commit }) if commit == malformed
    ));
    assert!(snapshot
        .reachable_from_head(&["a".repeat(40)], Duration::from_secs(10))
        .unwrap()
        .is_empty());
    let queries = vec![
        snapshot.coordinate.head.clone(),
        snapshot.coordinate.base.clone(),
        "a".repeat(40),
    ];
    assert_eq!(
        snapshot
            .reachable_from_head(&queries, Duration::from_secs(10))
            .unwrap(),
        std::slice::from_ref(&snapshot.coordinate.head)
    );
    assert!(matches!(
        snapshot.reachable_from_head(&queries, Duration::ZERO),
        Err(AdvanceComputeError::TimedOut)
    ));
    assert!(
        matches!(
            snapshot.already_prepared(Duration::ZERO),
            Err(AdvanceComputeError::TimedOut)
        ),
        "an expired budget is a timeout even when the base is not an ancestor"
    );
    assert_eq!(
        snapshot.already_prepared(Duration::from_secs(10)).unwrap(),
        None
    );
    fixture.run(&[
        "bookmark",
        "set",
        "feature",
        "-r",
        "main",
        "--allow-backwards",
    ]);
    let snapshot = fixture.snapshot();
    let before = operation_id(&fixture.jj, &fixture.store).unwrap();
    assert!(
        matches!(
            snapshot.already_prepared(Duration::ZERO),
            Err(AdvanceComputeError::TimedOut)
        ),
        "an expired budget is a timeout, not an answer"
    );
    assert!(snapshot
        .already_prepared(Duration::from_secs(10))
        .unwrap()
        .is_some());
    assert_eq!(operation_id(&fixture.jj, &fixture.store).unwrap(), before);
    block_on(async {
        for branch in ["one", "two"] {
            let mut transaction = snapshot.repo.start_transaction();
            transaction.repo_mut().set_local_bookmark_target(
                RefName::new(branch),
                jj_lib::op_store::RefTarget::normal(
                    CommitId::try_from_hex(&snapshot.coordinate.head).unwrap(),
                ),
            );
            transaction
                .commit("divergent snapshot fixture")
                .await
                .map_err(|error| error.to_string())?;
        }
        Ok(())
    })
    .unwrap();
    let error = match capture_branch_advance(&fixture.store, "feature", "main") {
        Ok(_) => panic!("literal capture must refuse split operations"),
        Err(error) => error,
    };
    assert!(
        matches!(error, AdvanceCaptureError::UnsettledOperations { heads: 2 }),
        "{error}"
    );
    let settled = settle_operation_heads(&fixture.jj, &fixture.store).unwrap();
    assert_eq!(settled.before.len(), 2);
    let again = settle_operation_heads(&fixture.jj, &fixture.store).unwrap();
    assert_eq!(
        again.before.as_slice(),
        std::slice::from_ref(&settled.after)
    );
    assert_eq!(again.after, settled.after);
    let snapshot = fixture.snapshot();
    assert!(normal_target(&snapshot.repo, "one").is_ok());
    assert!(normal_target(&snapshot.repo, "two").is_ok());
}

fn hidden_candidate(snapshot: BranchAdvanceSnapshot) -> BranchAdvanceCandidate {
    let head = block_on(async {
        let id = CommitId::try_from_hex(&snapshot.coordinate.head).unwrap();
        let old = snapshot.repo.store().get_commit(&id).unwrap();
        let mut transaction = snapshot.repo.start_transaction();
        transaction
            .repo_mut()
            .new_commit(vec![id], old.tree())
            .set_description("detached candidate fixture")
            .detach()
            .write_hidden()
            .await
            .map_err(|error| error.to_string())
    })
    .unwrap();
    BranchAdvanceCandidate {
        snapshot,
        head,
        healing: Default::default(),
        dropped_commit_ids: Vec::new(),
        stale_regenerable: Vec::new(),
        expires_at: Some(Instant::now() + std::time::Duration::from_secs(60)),
    }
}

#[test]
#[serial_test::serial(jj)]
fn installer_rejects_owner_and_base_races_and_preserves_other_branches() {
    let Some(bin) = jj_bin() else { return };
    let home = TempDir::new().unwrap();
    let project = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("store");
    provisioned_project(&bin, project.path(), &store, &[]);
    let run = |args: &[&str]| {
        let mut args = args.to_vec();
        args.push("--ignore-working-copy");
        jj.run(&store, &args, "advance installer fixture").unwrap()
    };
    run(&["bookmark", "set", "feature", "-r", "main"]);
    let before = operation_id(&jj, &store).unwrap();
    let candidate = hidden_candidate(capture_branch_advance(&store, "feature", "main").unwrap());
    assert_eq!(
        operation_id(&jj, &store).unwrap(),
        before,
        "hidden compute must not publish"
    );
    run(&["new", "main", "--no-edit", "-m", "owner commit"]);
    let owner = run(&[
        "log",
        "-r",
        "latest(children(main))",
        "--no-graph",
        "-T",
        "commit_id",
    ]);
    run(&["bookmark", "set", "feature", "-r", &owner]);
    assert!(matches!(
        install_branch_advance_exported(&jj, candidate),
        Err(AdvanceInstallError::CoordinatesChanged)
    ));
    assert_eq!(bookmark_commit(&jj, &store, "feature").unwrap(), owner);

    let candidate = hidden_candidate(capture_branch_advance(&store, "feature", "main").unwrap());
    run(&["bookmark", "set", "main", "-r", &owner]);
    assert!(matches!(
        install_branch_advance_exported(&jj, candidate),
        Err(AdvanceInstallError::CoordinatesChanged)
    ));
    assert_eq!(bookmark_commit(&jj, &store, "feature").unwrap(), owner);

    let mut candidate =
        hidden_candidate(capture_branch_advance(&store, "feature", "main").unwrap());
    let outer = Instant::now();
    assert_eq!(
        Deadline::new(ComputeBudget::Unbounded, Some(outer)).expires_at,
        Some(outer),
    );
    candidate.expires_at = Deadline::new(ComputeBudget::Unbounded, None).expires_at;
    assert!(candidate.expires_at.is_none());
    let head = candidate.head();
    run(&["bookmark", "set", "other", "-r", &owner]);
    let installed = install_branch_advance_exported(&jj, candidate).unwrap();
    assert_eq!(installed.head, head);
    installed.export.unwrap();
    assert_eq!(bookmark_commit(&jj, &store, "feature").unwrap(), head);
    assert_eq!(bookmark_commit(&jj, &store, "other").unwrap(), owner);
    assert_eq!(bookmark_commit(&jj, &store, "main").unwrap(), owner);
    assert_eq!(
        git_stdout(project.path(), &["rev-parse", "refs/heads/feature"]),
        head
    );

    let mut invalid = hidden_candidate(capture_branch_advance(&store, "feature", "main").unwrap());
    let base = invalid
        .snapshot
        .repo
        .store()
        .get_commit(&CommitId::try_from_hex(&invalid.coordinate().base).unwrap())
        .unwrap();
    invalid.head = invalid
        .snapshot
        .repo
        .store()
        .get_commit(&base.parent_ids()[0])
        .unwrap();
    let before_invalid = operation_id(&jj, &store).unwrap();
    assert!(matches!(install_branch_advance_exported(&jj, invalid),
        Err(AdvanceInstallError::Repository(error)) if error.contains("does not include its captured base")));
    assert_eq!(operation_id(&jj, &store).unwrap(), before_invalid);

    let mut candidate =
        hidden_candidate(capture_branch_advance(&store, "feature", "main").unwrap());
    candidate.expires_at = Some(Instant::now());
    let before = operation_id(&jj, &store).unwrap();
    assert!(matches!(
        install_branch_advance_exported(&jj, candidate),
        Err(AdvanceInstallError::Expired)
    ));
    assert_eq!(operation_id(&jj, &store).unwrap(), before);
}

#[test]
#[serial_test::serial(jj)]
fn snapshot_is_literal_and_compares_both_coordinates() {
    let Some(bin) = jj_bin() else { return };
    let home = TempDir::new().unwrap();
    let project = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("store");
    provisioned_project(&bin, project.path(), &store, &[]);
    let run = |args: &[&str]| {
        let mut args = args.to_vec();
        args.push("--ignore-working-copy");
        jj.run(&store, &args, "advance snapshot fixture").unwrap()
    };
    run(&["bookmark", "set", "feature", "-r", "main"]);
    let before = operation_id(&jj, &store).unwrap();
    let snapshot = capture_branch_advance(&store, "feature", "main").unwrap();
    assert_eq!(snapshot.operation(), before);
    assert_eq!(operation_id(&jj, &store).unwrap(), before);
    assert!(snapshot.coordinates_match().unwrap());
    let old_head = snapshot.coordinate().head.clone();
    run(&["new", "main", "--no-edit", "-m", "owner commit"]);
    let owner = run(&[
        "log",
        "-r",
        "latest(children(main))",
        "--no-graph",
        "-T",
        "commit_id",
    ]);
    run(&["bookmark", "set", "feature", "-r", &owner]);
    assert!(!snapshot.coordinates_match().unwrap());
    assert_eq!(snapshot.coordinate().head, old_head);
    drop(snapshot);

    let snapshot = capture_branch_advance(&store, "feature", "main").unwrap();
    std::thread::sleep(std::time::Duration::from_millis(20));
    let cutoff = SystemTime::now();
    std::thread::sleep(std::time::Duration::from_millis(20));
    run(&["bookmark", "set", "main", "-r", &owner]);
    assert!(!snapshot.coordinates_match().unwrap());
    assert_eq!(bookmark_commit(&jj, &store, "feature").unwrap(), owner);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(600);
    let mut prepared = prepare_operation_log_truncation(&store, cutoff, deadline)
        .unwrap()
        .expect("an operation inside the window to rewrite");
    let head = operation_id(&jj, &store).unwrap();
    prepared.finish(deadline, &()).unwrap();
    assert_ne!(operation_id(&jj, &store).unwrap(), head);
    let collecting = std::thread::spawn({
        let store = store.clone();
        move || {
            let now = SystemTime::now() + std::time::Duration::from_secs(60);
            collect_store_garbage(&store, now, now, now)
        }
    });
    std::thread::sleep(std::time::Duration::from_millis(200));
    assert!(!collecting.is_finished(), "the older snapshot holds it");
    let started = std::time::Instant::now();
    let during = capture_branch_advance(&store, "feature", "main").unwrap();
    assert!(started.elapsed() < std::time::Duration::from_secs(5));
    run(&["log", "--at-op", &snapshot.operation(), "-r", "main"]);
    drop(snapshot);
    collecting.join().unwrap().unwrap();
    assert!(during.coordinates_match().unwrap());
    run(&["log", "--at-op", &during.operation(), "-r", "main"]);
}
