use super::*;

fn heal_and_install(jj: &JjEnv, store: &Path, branch: &str, base_branch: &str) -> AncestryHeal {
    let snapshot = capture_branch_advance(store, branch, base_branch).unwrap();
    let repo = snapshot.repo.clone();
    let commit = |hex: &str| {
        repo.store()
            .get_commit(&CommitId::try_from_hex(hex).unwrap())
            .unwrap()
    };
    let head = commit(&snapshot.coordinate.head);
    let base = commit(&snapshot.coordinate.base);
    let deadline = Deadline::at(Instant::now() + Duration::from_secs(60));
    let mut transaction = repo.start_transaction();
    let mut dropped = HashSet::new();
    let (healed, healing) = futures::executor::block_on(heal_branch(
        transaction.repo_mut(),
        &head,
        &base,
        &HashSet::new(),
        &mut dropped,
        &deadline,
        None,
    ))
    .unwrap();
    let mut dropped_commit_ids: Vec<String> = dropped.iter().map(CommitId::hex).collect();
    dropped_commit_ids.sort();
    let installed = install_branch_advance_exported(
        jj,
        BranchAdvanceCandidate {
            snapshot,
            head: healed,
            healing,
            dropped_commit_ids,
            stale_regenerable: Vec::new(),
            expires_at: deadline.expires_at,
        },
    )
    .unwrap();
    installed.export.unwrap();
    installed.healing
}

#[test]
#[serial_test::serial(jj)]
fn healing_a_hub_keeps_a_childs_own_resolution() {
    let Some(bin) = jj_bin() else {
        eprintln!("skipping healing_a_hub_keeps_a_childs_own_resolution: jj not resolvable");
        return;
    };
    let hub = crate::jj::tests::setup_wedged_hub(&bin);
    let child_tip = bookmark_commit(&hub.jj, &hub.store, hub.child).unwrap();
    let main_tip = bookmark_commit(&hub.jj, &hub.store, "main").unwrap();

    let heal = heal_and_install(&hub.jj, &hub.store, hub.int, "main");
    assert_eq!(heal.healed.len(), 1, "{heal:?}");
    assert!(conflicted_commits(
        &hub.jj,
        &hub.store,
        &format!("{main_tip}..bookmarks(exact:{:?})", hub.int)
    )
    .is_empty());
    assert!(
        !branch_has_conflict(&hub.jj, &hub.store, hub.child).unwrap(),
        "the child is not left conflicted"
    );
    assert_eq!(
        String::from_utf8_lossy(&file_show(&hub.jj, &hub.store, hub.child, "shared.rs").unwrap()),
        "hub-resolved\n"
    );
    assert_eq!(
        String::from_utf8_lossy(&file_show(&hub.jj, &hub.store, hub.child, "child.rs").unwrap()),
        "child-work\n"
    );
    assert!(
        hub.jj
            .run(
                &hub.store,
                &[
                    "diff",
                    "--from",
                    &child_tip,
                    "--to",
                    &format!("bookmarks(exact:{:?})", hub.child),
                    "--summary",
                    "--ignore-working-copy",
                ],
                "child tree",
            )
            .unwrap()
            .trim()
            .is_empty(),
        "the child's tree is exactly what it was"
    );
}

#[test]
#[serial_test::serial(jj)]
fn a_take_committed_tip_replay_heals_a_five_commit_branch_in_place() {
    use crate::jj::tests::{
        advance_main_shared, commit_summary, commits_oldest_first, description_of,
    };
    let Some(bin) = jj_bin() else {
        eprintln!("skipping a_take_committed_tip_replay_heals_a_five_commit_branch_in_place: jj not resolvable");
        return;
    };
    let home = TempDir::new().unwrap();
    let proj = TempDir::new().unwrap();
    let wts = TempDir::new().unwrap();
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    provisioned_project(&bin, proj.path(), &store, &[]);

    let branch = "agent/cairn-5326-builder-0";
    let at = format!("bookmarks(exact:{branch:?})");
    let ws = wts.path().join("agent");
    add_workspace(&jj, &store, &ws, branch, "main", None).unwrap();
    for (file, content, message) in [
        ("one.rs", "one\n", "first: add one"),
        ("two.rs", "two\n", "second: add two"),
        ("shared.rs", "BRANCH-SIDE\n", "third: reword shared"),
        ("four.rs", "four\n", "fourth: add four"),
        (
            "shared.rs",
            "MAIN-SIDE plus branch\n",
            "fifth: take main's wording for shared",
        ),
    ] {
        std::fs::write(ws.join(file), content).unwrap();
        seal(&jj, &ws, message, None).unwrap();
    }
    let resolved_tip = bookmark_commit(&jj, &store, branch).unwrap();
    advance_main_shared(&jj, &store, wts.path(), "MAIN-SIDE\n");

    let run = |args: &[&str], context: &str| {
        let mut args = args.to_vec();
        args.push("--ignore-working-copy");
        jj.run(&store, &args, context).unwrap();
    };
    run(&["rebase", "-b", &at, "-o", "main"], "raw replay");
    run(
        &[
            "restore",
            "--from",
            &resolved_tip,
            "--into",
            &at,
            "--",
            "shared.rs",
        ],
        "restore the resolution into the tip",
    );
    let dest = bookmark_commit(&jj, &store, "main").unwrap();
    let range = format!("{dest}..{at}");
    let replayed = commits_oldest_first(&jj, &store, &range);
    assert_eq!(replayed.len(), 5);
    assert!(
        !conflicted_commits(&jj, &store, &range).is_empty(),
        "precondition: the replay leaves conflict-flagged history"
    );
    assert!(
        !branch_has_conflict(&jj, &store, branch).unwrap(),
        "precondition: under a clean tip"
    );

    let heal = heal_and_install(&jj, &store, branch, "main");
    assert_eq!(heal.healed.len(), 1, "{heal:?}");
    assert_eq!(heal.healed[0].paths, vec!["shared.rs".to_string()]);
    assert_eq!(heal.dropped.len(), 1, "{heal:?}");

    let healed = commits_oldest_first(&jj, &store, &range);
    let subjects: Vec<&str> = healed.iter().map(|(_, subject)| subject.as_str()).collect();
    assert_eq!(
        subjects,
        vec![
            "first: add one",
            "second: add two",
            "third: reword shared",
            "fourth: add four"
        ],
        "nothing is collapsed: every commit that still changes something keeps its place and message"
    );
    assert!(conflicted_commits(&jj, &store, &range).is_empty());

    for (commit, subject) in [&healed[0], &healed[1], &healed[3]] {
        assert_eq!(
            description_of(&jj, &store, commit).trim_end(),
            subject.as_str(),
            "a commit the heal did not change carries no note"
        );
    }
    assert_eq!(
        String::from_utf8_lossy(&file_show(&jj, &store, &healed[2].0, "shared.rs").unwrap()),
        "MAIN-SIDE plus branch\n",
        "the resolution lives in the commit where the conflict arose"
    );
    assert_eq!(commit_summary(&jj, &store, &healed[3].0), "A four.rs");
}

struct HealFixture {
    _home: TempDir,
    project: TempDir,
    jj: JjEnv,
    store: PathBuf,
    total: usize,
    flagged: usize,
}

impl HealFixture {
    fn new(prefix: usize, hot: usize, tail: usize, hot_paths: usize) -> Option<Self> {
        assert!(hot >= 2 && hot_paths >= 1);
        let bin = jj_bin()?;
        let home = TempDir::new().unwrap();
        let project = TempDir::new().unwrap();
        let root = project.path();
        init_project(root);
        let hot_path = |index: usize| format!("hot{}.txt", index % hot_paths);
        for path in 0..hot_paths {
            std::fs::write(root.join(hot_path(path)), "original\n").unwrap();
        }
        git(root, &["add", "-A"]);
        git(root, &["commit", "-qm", "common ancestor"]);
        git(root, &["checkout", "-qb", "feature"]);
        let total = prefix + hot + tail;
        for index in 0..total {
            let hot_index = index.checked_sub(prefix).filter(|at| *at < hot);
            if let Some(at) = hot_index {
                std::fs::write(root.join(hot_path(at)), format!("owner {at}\n")).unwrap();
            }
            std::fs::write(
                root.join(format!("own{index}.txt")),
                format!("own {index}\n"),
            )
            .unwrap();
            git(root, &["add", "-A"]);
            git(root, &["commit", "-qm", &format!("feature {index}")]);
        }
        git(root, &["checkout", "-q", "main"]);
        for path in 0..hot_paths {
            std::fs::write(root.join(hot_path(path)), "incoming\n").unwrap();
        }
        git(root, &["add", "-A"]);
        git(root, &["commit", "-qm", "advanced base"]);
        git(root, &["branch", "prior"]);
        std::fs::write(root.join("later.txt"), "later\n").unwrap();
        git(root, &["add", "-A"]);
        git(root, &["commit", "-qm", "unrelated later base"]);
        let jj = JjEnv::resolve(&bin, home.path());
        let store = home.path().join("store");
        ensure_project_store(&jj, &store, root).unwrap();
        let fixture = Self {
            _home: home,
            project,
            jj,
            store,
            total,
            flagged: hot - 1,
        };
        let original = bookmark_commit(&fixture.jj, &fixture.store, "feature").unwrap();
        fixture.run(&["rebase", "-b", "feature", "-o", "prior"]);
        // WHY: jj's revset parent operator, never Git's `~N`.
        let last_hot = format!("feature{}", "-".repeat(tail));
        let mut restore = vec![
            "restore".to_string(),
            "--from".to_string(),
            original,
            "--into".to_string(),
            last_hot,
            "--".to_string(),
        ];
        restore.extend((0..hot_paths).map(hot_path));
        fixture.run(&restore.iter().map(String::as_str).collect::<Vec<_>>());
        assert_eq!(
            conflicted_commits(&fixture.jj, &fixture.store, "prior..feature").len(),
            fixture.flagged,
            "the fixture leaves exactly the intermediate hot commits conflict-flagged"
        );
        Some(fixture)
    }

    fn run(&self, args: &[&str]) -> String {
        let mut args = args.to_vec();
        args.push("--ignore-working-copy");
        self.jj.run(&self.store, &args, "heal fixture").unwrap()
    }

    fn commands_built() -> usize {
        crate::jj::env::COMMANDS_BUILT.with(std::cell::Cell::get)
    }

    fn direct_heal(&self) -> (f64, usize, ReplayCostObservation) {
        let snapshot = capture_branch_advance(&self.store, "feature", "prior").unwrap();
        let repo = snapshot.repo.clone();
        let commit = |hex: &str| {
            repo.store()
                .get_commit(&CommitId::try_from_hex(hex).unwrap())
                .unwrap()
        };
        let head = commit(&snapshot.coordinate.head);
        let base = commit(&snapshot.coordinate.base);
        let deadline = Deadline::at(Instant::now() + Duration::from_secs(60));
        let before = futures::executor::block_on(branch_commits(
            repo.as_ref(),
            head.id(),
            base.id(),
            &deadline,
            None,
        ))
        .unwrap();
        let clean_prefix: Vec<_> = before
            .iter()
            .take_while(|commit| !commit.has_conflict())
            .map(|commit| commit.id().clone())
            .collect();
        let mut transaction = repo.start_transaction();
        let probe = ReplayCostProbe::default();
        let commands = Self::commands_built();
        let started = Instant::now();
        let (healed, report) = futures::executor::block_on(heal_branch(
            transaction.repo_mut(),
            &head,
            &base,
            &HashSet::new(),
            &mut HashSet::new(),
            &deadline,
            Some(&probe),
        ))
        .unwrap();
        let millis = started.elapsed().as_secs_f64() * 1000.0;
        let commands = Self::commands_built() - commands;
        assert_eq!(healed.tree_ids(), head.tree_ids(), "the tip tree is exact");
        let after = futures::executor::block_on(branch_commits(
            transaction.repo(),
            healed.id(),
            base.id(),
            &deadline,
            None,
        ))
        .unwrap();
        assert!(after.iter().all(|commit| !commit.has_conflict()));
        assert_eq!(
            after.len(),
            self.total,
            "no commit with its own change is dropped"
        );
        assert_eq!(
            after[..clean_prefix.len()]
                .iter()
                .map(|commit| commit.id().clone())
                .collect::<Vec<_>>(),
            clean_prefix,
            "the clean prefix keeps its commit ids"
        );
        assert!(
            (1..=self.flagged).contains(&report.healed.len()),
            "{} healed of {} flagged",
            report.healed.len(),
            self.flagged
        );
        assert!(report.dropped.is_empty(), "{:?}", report.dropped);
        (millis, commands, probe.observation())
    }

    fn divergent_compute(
        &self,
        budget: impl Into<ComputeBudget>,
    ) -> (
        f64,
        usize,
        ReplayCostObservation,
        Result<BranchAdvanceCandidate, AdvanceComputeError>,
    ) {
        let probe = ReplayCostProbe::default();
        let snapshot = capture_branch_advance(&self.store, "feature", "main")
            .unwrap()
            .with_cost_probe(probe.clone());
        let commands = Self::commands_built();
        let started = Instant::now();
        let candidate = compute_branch_advance(&self.jj, snapshot, None, budget);
        let millis = started.elapsed().as_secs_f64() * 1000.0;
        (
            millis,
            Self::commands_built() - commands,
            probe.observation(),
            candidate,
        )
    }

    fn install_and_verify(&self, candidate: BranchAdvanceCandidate) -> (f64, usize) {
        let commands = Self::commands_built();
        let started = Instant::now();
        let local = install_branch_advance_local(&self.jj, candidate).unwrap();
        let installed = export_installed_branch_advance(&self.jj, local);
        let millis = started.elapsed().as_secs_f64() * 1000.0;
        let commands = Self::commands_built() - commands;
        installed.export.unwrap();
        let root = self.project.path();
        assert_eq!(
            git_stdout(root, &["rev-parse", "feature"]),
            installed.head,
            "the exported Git ref is the installed head"
        );
        assert!(
            conflicted_commits(&self.jj, &self.store, "main..feature").is_empty(),
            "no conflict-flagged commit remains in the published ancestry"
        );
        assert_eq!(
            self.run(&[
                "log",
                "-r",
                "main..feature & empty()",
                "--no-graph",
                "-T",
                "commit_id"
            ])
            .trim(),
            "",
            "no retained commit was emptied"
        );
        for index in 0..self.total {
            let back = self.total - 1 - index;
            assert_eq!(
                git_stdout(root, &["show", &format!("feature~{back}:own{index}.txt")]),
                format!("own {index}"),
                "commit {index} keeps its unrelated change"
            );
        }
        assert_eq!(git_stdout(root, &["show", "feature:later.txt"]), "later");
        (millis, commands)
    }
}

#[test]
#[serial_test::serial(jj)]
fn native_heal_keeps_retained_history_exact_and_spawns_no_cli_per_commit() {
    let Some(fixture) = HealFixture::new(2, 6, 2, 2) else {
        return;
    };
    let (_, heal_commands, healed) = fixture.direct_heal();
    assert_eq!(heal_commands, 0, "the heal is native: no jj command at all");
    assert_eq!(healed.flagged_after_rebase, Some(5));
    assert_eq!(healed.affected_paths, Some(2));
    assert!((1..=5).contains(&healed.restored_commits), "{healed:?}");
    assert_eq!(healed.phase, Some(ComputePhase::Heal));

    let (_, compute_commands, observed, candidate) =
        fixture.divergent_compute(Duration::from_secs(60));
    let candidate = candidate.unwrap_or_else(|error| panic!("{error:?}"));
    assert!(
        compute_commands <= 2,
        "computation spawns a constant handful of jj commands, not one per commit: \
         {compute_commands}"
    );
    assert_eq!(observed.phase, Some(ComputePhase::Done));
    assert_eq!(observed.branch_commits, Some(10));
    assert_eq!(observed.flagged_in_history, Some(5));
    assert_eq!(observed.flagged_after_rebase, Some(5));
    assert_eq!(observed.affected_paths, Some(2));
    assert!(observed.rebase_ms.is_some() && observed.heal_ms.is_some());
    assert!((1..=5).contains(&candidate.healing.healed.len()));
    assert!(candidate.healing.dropped.is_empty());
    fixture.install_and_verify(candidate);
}

#[test]
#[serial_test::serial(jj)]
fn an_exhausted_computation_reports_the_phase_it_reached() {
    let Some(fixture) = HealFixture::new(0, 3, 0, 1) else {
        return;
    };
    let before = operation_id(&fixture.jj, &fixture.store).unwrap();
    let live = bookmark_commit(&fixture.jj, &fixture.store, "feature").unwrap();
    let git_before = git_stdout(fixture.project.path(), &["rev-parse", "feature"]);
    for (step, phase) in [
        ("advance: hidden commit written", ComputePhase::Rebase),
        ("advance: before classification", ComputePhase::Validate),
        ("ancestry heal: commit resolved", ComputePhase::Heal),
    ] {
        let budget = ReplayBudget::expire_at(&fixture.store, step);
        let (_, _, observed, outcome) = fixture.divergent_compute(Duration::ZERO);
        assert!(
            budget.reached(),
            "the injected boundary was not reached: {step}"
        );
        let error = match outcome {
            Err(AdvanceComputeError::TimedOut) => AdvanceComputeError::TimedOut,
            Err(other) => panic!("{step}: expected timeout, got {other:?}"),
            Ok(_) => panic!("{step}: an expired replay must not produce a candidate"),
        };
        assert_eq!(
            reconcile_failure_kind(&error.to_string()),
            RECONCILE_TIMEOUT
        );
        assert_eq!(observed.phase, Some(phase), "{step}");
        assert_eq!(operation_id(&fixture.jj, &fixture.store).unwrap(), before);
        assert_eq!(
            bookmark_commit(&fixture.jj, &fixture.store, "feature").unwrap(),
            live,
            "{step}: no partially replayed or healed tip is installed"
        );
        assert_eq!(
            git_stdout(fixture.project.path(), &["rev-parse", "feature"]),
            git_before,
            "{step}: no partial result is exported"
        );
    }
    assert_eq!(
        conflicted_commits(&fixture.jj, &fixture.store, "prior..feature").len(),
        2,
        "the original history is untouched"
    );
}

#[test]
#[serial_test::serial(jj)]
fn a_heal_keeps_clean_descendants_exact_after_an_integrated_main_resolution() {
    let Some(bin) = jj_bin() else {
        return;
    };
    let home = TempDir::new().unwrap();
    let project = TempDir::new().unwrap();
    let root = project.path();
    init_project(root);
    let commit = |file: &str, content: &str, message: &str| {
        std::fs::write(root.join(file), content).unwrap();
        git(root, &["add", "-A"]);
        git(root, &["commit", "-qm", message]);
    };
    let integrated = "start\nnew\nend\nhelper\nold1\nold2\nextra\n";
    commit("file.txt", "start\nold1\nold2\nend\n", "common ancestor");
    git(root, &["checkout", "-qb", "feature"]);
    commit(
        "file.txt",
        "start\nold1\nold2\nextra\nend\n",
        "branch change",
    );
    commit("file.txt", integrated, "integrate main");
    git(
        root,
        &["commit", "-q", "--allow-empty", "-m", "empty follow-up"],
    );
    commit("other.txt", "other\n", "unrelated tail");
    git(root, &["checkout", "-q", "main"]);
    commit("file.txt", "start\nnew\nend\n", "main change");
    let jj = JjEnv::resolve(&bin, home.path());
    let store = home.path().join("store");
    ensure_project_store(&jj, &store, root).unwrap();
    let run = |args: &[&str]| {
        let mut args = args.to_vec();
        args.push("--ignore-working-copy");
        jj.run(&store, &args, "integrated heal fixture").unwrap()
    };
    let original = bookmark_commit(&jj, &store, "feature").unwrap();
    run(&["rebase", "-b", "feature", "-o", "main"]);
    run(&[
        "restore", "--from", &original, "--into", "feature", "--", "file.txt",
    ]);

    let snapshot = capture_branch_advance(&store, "feature", "main").unwrap();
    let repo = snapshot.repo.clone();
    let load = |hex: &str| {
        repo.store()
            .get_commit(&CommitId::try_from_hex(hex).unwrap())
            .unwrap()
    };
    let head = load(&snapshot.coordinate.head);
    let base = load(&snapshot.coordinate.base);
    let deadline = Deadline::at(Instant::now() + Duration::from_secs(60));
    let before = futures::executor::block_on(branch_commits(
        repo.as_ref(),
        head.id(),
        base.id(),
        &deadline,
        None,
    ))
    .unwrap();
    assert_eq!(
        before
            .iter()
            .map(|commit| commit.has_conflict())
            .collect::<Vec<_>>(),
        vec![true, true, true, false],
        "precondition: the change, its integration and the empty commit are flagged under a clean tip"
    );
    let mut transaction = repo.start_transaction();
    let (healed, report) = futures::executor::block_on(heal_branch(
        transaction.repo_mut(),
        &head,
        &base,
        &HashSet::new(),
        &mut HashSet::new(),
        &deadline,
        None,
    ))
    .unwrap_or_else(|error| panic!("the heal is exact: {error}"));
    assert_eq!(healed.tree_ids(), head.tree_ids(), "the tip tree is exact");
    let after = futures::executor::block_on(branch_commits(
        transaction.repo(),
        healed.id(),
        base.id(),
        &deadline,
        None,
    ))
    .unwrap();
    assert!(after.iter().all(|commit| !commit.has_conflict()));
    for commit in &after {
        let pre = before
            .iter()
            .find(|old| old.change_id() == commit.change_id())
            .expect("every surviving commit has its pre-heal version");
        if !pre.has_conflict() {
            assert_eq!(
                commit.tree_ids(),
                pre.tree_ids(),
                "`{}` was clean before the heal and keeps its exact tree",
                commit.description().trim_end()
            );
        }
    }
    let path = RepoPathBuf::from_internal_string("file.txt").unwrap();
    let tip_file = futures::executor::block_on(healed.tree().path_value(&path)).unwrap();
    let main_file = futures::executor::block_on(head.tree().path_value(&path)).unwrap();
    assert_eq!(tip_file, main_file, "the tip keeps main's change");
    assert_eq!(
        report
            .healed
            .iter()
            .flat_map(|commit| commit.paths.clone())
            .collect::<Vec<_>>(),
        vec!["file.txt".to_string()],
        "{report:?}"
    );
}
