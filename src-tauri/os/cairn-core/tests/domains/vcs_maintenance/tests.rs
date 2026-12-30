use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::vcs_maintenance::*;
use cairn_core_base::jj::NamespaceRefs;
use cairn_core_base::jj::{ObjectStoreCensus, RefStoreCensus};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime};

#[test]
fn production_holds_reclaimed_objects_for_five_minutes() {
    assert_eq!(RECLAIM_SETTLE, Duration::from_secs(5 * 60));
}

fn census(keep: u64, packed_bytes: u64) -> RefStoreCensus {
    let mut census = RefStoreCensus {
        packed_bytes,
        ..Default::default()
    };
    census.namespaces.insert(
        "jj/keep".into(),
        NamespaceRefs {
            packed: keep,
            loose: 0,
        },
    );
    census
}

#[test]
fn a_prune_is_due_daily_or_when_growth_crosses_a_threshold() {
    let now = 10 * DAY as i64;
    let hour_ago = Some(now - 3600);
    let floor = RefStoreSize {
        keep_refs: 2 * KEEP_REF_THRESHOLD,
        packed_bytes: 2 * PACKED_BYTES_THRESHOLD,
    };
    let grown = |keep_refs, packed_bytes| {
        census(
            floor.keep_refs + keep_refs,
            floor.packed_bytes + packed_bytes,
        )
    };
    let at_limits = grown(KEEP_REF_THRESHOLD, PACKED_BYTES_THRESHOLD);
    assert!(
        !prune_is_due(&at_limits, Some(floor), hour_ago, now),
        "the size a prune could not remove does not make the next one due"
    );
    assert!(prune_is_due(
        &grown(0, 0),
        Some(floor),
        Some(now - DAY as i64),
        now
    ));
    assert!(prune_is_due(
        &grown(KEEP_REF_THRESHOLD + 1, 0),
        Some(floor),
        hour_ago,
        now
    ));
    assert!(prune_is_due(
        &grown(0, PACKED_BYTES_THRESHOLD + 1),
        Some(floor),
        hour_ago,
        now
    ));
    assert!(
        prune_is_due(&grown(0, 0), None, hour_ago, now),
        "a store never collected is measured from nothing"
    );
    assert!(!prune_is_due(&census(100, 1024), None, hour_ago, now));
}

#[test]
fn pruning_is_the_default_and_only_a_large_first_prune_waits() {
    let small = census(100, 1024);
    let large = census(KEEP_REF_THRESHOLD + 1, 1024);
    assert_eq!(
        prune_gate(PrunePolicy::Default, false, &large),
        PruneGate::AwaitingConfirmation
    );
    assert_eq!(
        prune_gate(PrunePolicy::Default, true, &large),
        PruneGate::Open,
        "a store pruned once needs nothing for later growth"
    );
    assert_eq!(
        prune_gate(PrunePolicy::Confirmed, false, &large),
        PruneGate::Open
    );
    assert_eq!(
        prune_gate(PrunePolicy::OptedOut, true, &small),
        PruneGate::OptedOut
    );
}

fn objects(packs: u64, kept_packs: u64, loose_objects: u64) -> ObjectStoreCensus {
    ObjectStoreCensus {
        packs,
        kept_packs,
        loose_objects,
        ..Default::default()
    }
}

#[test]
fn compaction_is_due_past_gits_own_auto_gc_thresholds() {
    assert!(compaction_due(&objects(PACK_LIMIT + 1, 0, 0)));
    assert!(!compaction_due(&objects(PACK_LIMIT, 0, 0)));
    assert!(compaction_due(&objects(1, 0, 6_701)));
    assert!(!compaction_due(&objects(1, 0, LOOSE_OBJECT_LIMIT)));
}

#[test]
fn compaction_runs_on_every_store_except_an_opted_out_one() {
    let large = census(KEEP_REF_THRESHOLD + 1, 1024);
    let gate = |policy| prune_gate(policy, false, &large);
    assert!(
        compaction_allowed(gate(PrunePolicy::Default)),
        "compaction removes nothing, so it does not wait for the first-prune confirmation"
    );
    assert!(compaction_allowed(gate(PrunePolicy::Confirmed)));
    assert!(!compaction_allowed(gate(PrunePolicy::OptedOut)));
}

#[test]
fn a_reclaim_is_due_once_per_retention_window() {
    let now = 100 * DAY as i64;
    assert!(!reclaim_is_due(Some(now - 29 * DAY as i64), now));
    assert!(reclaim_is_due(Some(now - 30 * DAY as i64), now));
}

#[test]
fn the_operators_git_busies_the_object_store_but_a_leftover_packed_refs_lock_does_not() {
    let temp = tempfile::TempDir::new().unwrap();
    let git_dir = temp.path();

    std::fs::write(git_dir.join("packed-refs.lock"), "").unwrap();
    let now = SystemTime::now();
    object_store_busy(git_dir, now + Duration::from_secs(60)).unwrap();
    assert_eq!(
        object_store_busy(git_dir, now + Duration::from_secs(11 * 60)),
        None,
        "a packed-refs.lock older than ten minutes is a leftover, not a writer"
    );

    std::fs::write(git_dir.join("gc.pid"), "123 host").unwrap();
    let now = SystemTime::now();
    object_store_busy(git_dir, now + Duration::from_secs(3 * 3600)).unwrap();
    assert_eq!(
        object_store_busy(git_dir, now + Duration::from_secs(13 * 3600)),
        None,
        "git's own rule: a gc.pid older than twelve hours is a gc that died"
    );
    std::fs::remove_file(git_dir.join("gc.pid")).unwrap();
    std::fs::write(git_dir.join("index.lock"), "").unwrap();
    let now = SystemTime::now();
    assert!(object_store_busy(git_dir, now)
        .unwrap()
        .starts_with("index.lock"));
    assert_eq!(
        object_store_busy(git_dir, now + Duration::from_secs(11 * 60)),
        None,
        "a leftover index.lock does not block object maintenance for good"
    );
}

mod rows {
    use super::*;
    use cairn_core_base::storage::{MigrationRunner, TURSO_MIGRATIONS};
    use tempfile::TempDir;

    #[tokio::test]
    async fn the_object_store_migration_keeps_existing_rows_and_accepts_compactions() {
        let temp = TempDir::new().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("migration.db"))
            .await
            .unwrap();
        // WHY: Migration composition order is not file-number order; select by name and filter by version.
        let version = TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == "object_store_maintenance")
            .expect("the object-store maintenance migration is registered")
            .version();
        let head: Vec<_> = TURSO_MIGRATIONS
            .iter()
            .filter(|migration| migration.version() < version)
            .cloned()
            .collect();
        MigrationRunner::new(head).run(&db).await.unwrap();
        db.execute_batch(
            "INSERT INTO ref_store_samples
               (id, project_id, store_path, kind, started_at, finished_at, outcome,
                packed_bytes, packed_entries, loose_refs, ref_locks, duration_ms)
             VALUES ('m', 'p', '/stores/p', 'measure', 1, 1, 'ok', 10, 2, 3, 0, 5);
             INSERT INTO ref_store_samples
               (id, project_id, store_path, kind, started_at, finished_at, outcome,
                ops_reparented, detail_json, duration_ms)
             VALUES ('p', 'p', '/stores/p', 'prune', 2, 2, 'ok', 7, '{}', 9);",
        )
        .await
        .unwrap();

        MigrationRunner::new(TURSO_MIGRATIONS.to_vec())
            .run(&db)
            .await
            .unwrap();

        let kept = db
            .query_all(
                "SELECT id, kind, outcome, packed_entries, ops_reparented, packs
                 FROM ref_store_samples ORDER BY id",
                (),
                |row| {
                    Ok((
                        row.text(0)?,
                        row.text(1)?,
                        row.text(2)?,
                        row.opt_i64(3)?,
                        row.opt_i64(4)?,
                        row.opt_i64(5)?,
                    ))
                },
            )
            .await
            .unwrap();
        assert_eq!(
            kept,
            vec![
                (
                    "m".into(),
                    "measure".into(),
                    "ok".into(),
                    Some(2),
                    None,
                    None
                ),
                ("p".into(), "prune".into(), "ok".into(), None, Some(7), None),
            ]
        );
        db.execute(
            "INSERT INTO ref_store_samples
               (id, project_id, store_path, kind, started_at, finished_at, outcome, duration_ms,
                packs, kept_packs, pack_bytes, loose_objects, multi_pack_index)
             VALUES ('c', 'p', '/stores/p', 'compact', 3, 3, 'ok', 1, 2, 1, 100, 0, 1)",
            (),
        )
        .await
        .expect("a compact row is accepted");
        assert!(db
            .execute(
                "INSERT INTO ref_store_samples
                   (id, project_id, store_path, kind, started_at, finished_at, outcome,
                    duration_ms)
                 VALUES ('x', 'p', '/stores/p', 'gc', 3, 3, 'ok', 1)",
                (),
            )
            .await
            .is_err());
    }
}

#[test]
fn rescued_refs_carry_their_capture_time() {
    assert_eq!(
        rescued_ref_millis("refs/cairn/rescued/label/not-a-time"),
        None
    );
}

#[test]
fn a_branch_is_finished_only_by_records_with_nothing_still_holding_it() {
    let merged = Some(("merged", 100));
    let finish = |build: &dyn Fn(&mut BranchLifecycle)| {
        let mut lifecycle = BranchLifecycle::default();
        build(&mut lifecycle);
        lifecycle.finished_by(1_000)
    };
    assert!(finish(&|b| b.job("complete", merged)));
    assert!(finish(&|b| b.job("cancelled", Some(("closed", 100)))));
    assert!(!finish(&|b| b.job("complete", Some(("active", 100)))));
    assert!(
        !finish(&|b| b.job("idle", merged)),
        "a node not done holds it"
    );
    assert!(
        !finish(&|b| b.job("complete", Some(("merged", 2_000)))),
        "inside the grace"
    );
    assert!(!finish(&|_| {}), "no record, no finish");

    assert!(finish(&|b| b.pull_request(
        "open",
        Some("MERGED"),
        true,
        100,
        merged
    )));
    assert!(finish(&|b| b.pull_request(
        "merged",
        Some("OPEN"),
        true,
        100,
        merged
    )));
    assert!(finish(&|b| b.pull_request(
        "open",
        None,
        false,
        100,
        Some(("closed", 100))
    )));
    assert!(finish(&|b| b.pull_request("closed", None, true, 100, None)));
    assert!(
        !finish(&|b| b.pull_request("open", Some("OPEN"), true, 100, merged)),
        "a published pull request still open holds it"
    );
    assert!(!finish(&|b| {
        b.job("complete", merged);
        b.pull_request("open", None, true, 100, merged);
    }));
}

mod pass {
    use super::*;
    use cairn_core_base::db::DbState;
    use cairn_core_base::jj::tests::{git, git_stdout, init_project, jj_bin};
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use std::sync::Arc;
    use tempfile::TempDir;

    const TEST_SETTLE: Duration = Duration::ZERO;

    struct Fixture {
        _temp: TempDir,
        orch: Orchestrator,
        repo: PathBuf,
        project: ProjectStore,
        commit: String,
    }

    async fn fixture() -> Option<Fixture> {
        let bin = jj_bin()?;
        let temp = TempDir::new().unwrap();
        let config_dir = temp.path().join("config");
        std::fs::create_dir_all(&config_dir).unwrap();
        let local = LocalDb::open_migrated_for_test(config_dir.join("maintenance.db"))
            .await
            .unwrap();
        let search = Arc::new(SearchIndex::open_or_create(config_dir.join("search")).unwrap());
        let orch = Orchestrator::builder(
            Arc::new(DbState::new(Arc::new(local), search)),
            Arc::new(TestServicesBuilder::new().build()),
            config_dir.clone(),
            cairn_core::surface_testing::surface_ports(),
        )
        .fixture_compute_budgets()
        .jj_binary_path(bin.clone())
        .build();
        crate::common::unit_test_defaults(&orch);

        let repo = temp.path().join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        init_project(&repo);
        let store = cairn_core_base::jj::project_store_dir(&config_dir, &repo);
        let jj = cairn_core_base::jj::JjEnv::resolve(&bin, &config_dir);
        cairn_core_base::jj::ensure_project_store(&jj, &store, &repo).unwrap();
        orch.db
            .local
            .execute(
                "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('p-refs', 'default', 'Refs', 'REFS', ?1, 1, 1)",
                params![repo.to_string_lossy().into_owned()],
            )
            .await
            .unwrap();
        let commit = git_stdout(&repo, &["rev-parse", "HEAD"]);
        Some(Fixture {
            _temp: temp,
            orch,
            repo,
            project: ProjectStore {
                project_id: "p-refs".into(),
                store,
                base_branches: vec!["main".into()],
            },
            commit,
        })
    }

    impl Fixture {
        fn create_ref(&self, name: &str) {
            self.create_ref_at(name, &self.commit);
        }

        fn create_ref_at(&self, name: &str, commit: &str) {
            git(&self.repo, &["update-ref", name, commit]);
        }

        fn has_ref(&self, name: &str) -> bool {
            cairn_platform::env::git()
                .args(["rev-parse", "--verify", "--quiet", name])
                .current_dir(&self.repo)
                .stdout(std::process::Stdio::null())
                .status()
                .unwrap()
                .success()
        }

        async fn issue_with_job(
            &self,
            number: i64,
            job: &str,
            status: &str,
            resolved: Option<i64>,
        ) {
            let issue = format!("issue-{number}");
            let issue = issue.as_str();
            self.orch
                .db
                .local
                .execute(
                    "INSERT INTO issues (id, project_id, number, title, status, progress, attention,
                                         created_at, updated_at, merged_at)
                     VALUES (?1, 'p-refs', ?2, ?1, ?3, 'backlog', 'none', 1, 1, ?4)",
                    params![issue, number, status, resolved],
                )
                .await
                .unwrap();
            self.orch
                .db
                .local
                .execute(
                    "INSERT INTO jobs (id, project_id, issue_id, created_at, updated_at)
                     VALUES (?1, 'p-refs', ?2, 1, 1)",
                    params![job, issue],
                )
                .await
                .unwrap();
        }

        async fn last_prune(&self) -> (String, Option<i64>) {
            self.orch
                .db
                .local
                .query_one(
                    "SELECT outcome, removed_cairn_refs FROM ref_store_samples
                     WHERE kind = 'prune' ORDER BY started_at DESC, rowid DESC LIMIT 1",
                    (),
                    |row| Ok((row.text(0)?, row.opt_i64(1)?)),
                )
                .await
                .unwrap()
        }
    }

    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn the_sweep_retires_finished_cairn_refs_and_keeps_live_ones() {
        let Some(fx) = fixture().await else {
            eprintln!("skipping ref-store sweep test: jj not resolvable");
            return;
        };
        let now_ms = unix_now() * 1000;
        let old_ms = now_ms - 40 * DAY as i64 * 1000;
        let resolved_long_ago = unix_now() - 40 * DAY as i64;

        fx.create_ref("refs/cairn/checks/finished");
        fx.create_ref("refs/cairn/checks/held-by-a-batch");
        git(&fx.repo, &["pack-refs", "--all"]);
        cairn_core::execution::checks::hold_check_ref("refs/cairn/checks/held-by-a-batch");
        fx.create_ref("refs/cairn/checks/just-written");

        fx.issue_with_job(1, "job-open", "backlog", None).await;
        fx.issue_with_job(2, "job-done", "merged", Some(resolved_long_ago))
            .await;
        fx.create_ref("refs/cairn/stranded/job-open/attempt-1");
        fx.create_ref("refs/cairn/stranded/job-done/attempt-2");
        fx.create_ref("refs/cairn/stranded/legacy-attempt");

        fx.create_ref(&format!("refs/cairn/rescued/old/{old_ms}"));
        fx.create_ref(&format!("refs/cairn/rescued/new/{now_ms}"));

        prune_for_test(&fx.orch, &fx.project, TEST_SETTLE).await;

        let (outcome, removed) = fx.last_prune().await;
        assert_eq!(outcome, "ok");
        assert_eq!(removed, Some(3), "one finished ref from each namespace");
        assert!(!fx.has_ref("refs/cairn/checks/finished"));
        assert!(fx.has_ref("refs/cairn/checks/held-by-a-batch"));
        assert!(fx.has_ref("refs/cairn/checks/just-written"));
        assert!(fx.has_ref("refs/cairn/stranded/job-open/attempt-1"));
        assert!(!fx.has_ref("refs/cairn/stranded/job-done/attempt-2"));
        assert!(
            fx.has_ref("refs/cairn/stranded/legacy-attempt"),
            "a stranded ref nothing attributes is kept"
        );
        assert!(!fx.has_ref(&format!("refs/cairn/rescued/old/{old_ms}")));
        assert!(fx.has_ref(&format!("refs/cairn/rescued/new/{now_ms}")));
        assert!(fx.has_ref("refs/heads/main"));
    }

    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn the_prune_hides_an_old_commit_nothing_references() {
        let Some(fx) = fixture().await else {
            eprintln!("skipping the view-sweep prune test: jj not resolvable");
            return;
        };
        let jj = cairn_core_base::jj::environment(&fx.orch.jj_binary_path, &fx.orch.config_dir);
        let jj_at = |args: &[&str], timestamp: Option<&str>| {
            let mut command = cairn_platform::env::command(jj.binary_path());
            command.current_dir(&fx.project.store).args(args);
            for (key, value) in jj.shell_env() {
                command.env(key, value);
            }
            if let Some(timestamp) = timestamp {
                command.env("JJ_TIMESTAMP", timestamp);
            }
            let output = command.output().unwrap();
            assert!(output.status.success(), "jj {args:?}: {output:?}");
            String::from_utf8_lossy(&output.stdout).trim().to_string()
        };
        jj_at(
            &[
                "new",
                "--no-edit",
                "-r",
                "main",
                "-m",
                "superseded long ago",
                "--ignore-working-copy",
            ],
            Some("2020-01-01T00:00:00+00:00"),
        );
        let stray_revset = "children(main) & description(substring:\"superseded long ago\")";
        let visible = |revset: &str| {
            jj_at(
                &[
                    "log",
                    "-r",
                    &format!("({revset}) & ::visible_heads()"),
                    "--no-graph",
                    "-T",
                    "commit_id",
                    "--ignore-working-copy",
                ],
                None,
            )
        };
        let stray = visible(stray_revset);
        assert!(
            !stray.is_empty(),
            "precondition: the stray commit is visible"
        );

        prune_for_test(&fx.orch, &fx.project, TEST_SETTLE).await;

        assert_eq!(fx.last_prune().await.0, "ok");
        assert_eq!(visible(&stray), "", "the unreferenced commit is hidden");
        assert_eq!(visible("main"), fx.commit, "the base is untouched");
        assert!(fx.has_ref("refs/heads/main"));
    }

    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_pending_reconcile_intent_skips_the_prune_and_says_so() {
        let Some(fx) = fixture().await else {
            eprintln!("skipping ref-store reconcile skip test: jj not resolvable");
            return;
        };
        fx.create_ref("refs/cairn/checks/finished");
        git(&fx.repo, &["pack-refs", "--all"]);
        fx.orch
            .db
            .local
            .execute(
                "INSERT INTO jj_reconcile_intents
                   (id, project_id, store_path, target_branch, destination_commit, status,
                    created_at, updated_at)
                 VALUES ('intent', 'p-refs', ?1, 'agent/x', ?2, 'pending', 1, 1)",
                params![store_key(&fx.project.store), fx.commit.as_str()],
            )
            .await
            .unwrap();

        prune_for_test(&fx.orch, &fx.project, TEST_SETTLE).await;

        assert_eq!(
            fx.last_prune().await.0,
            "skipped:reconcile-in-flight",
            "the skip is recorded with its reason"
        );
        assert!(
            fx.has_ref("refs/cairn/checks/finished"),
            "a skipped prune changes nothing"
        );
    }

    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn the_operators_own_git_lock_skips_the_prune() {
        let Some(fx) = fixture().await else {
            eprintln!("skipping ref-store operator-busy test: jj not resolvable");
            return;
        };
        std::fs::write(fx.repo.join(".git/index.lock"), "").unwrap();
        prune_for_test(&fx.orch, &fx.project, TEST_SETTLE).await;
        assert_eq!(fx.last_prune().await.0, "skipped:operator-git-busy");
    }

    fn expired_rescued_ref() -> String {
        let old_ms = (unix_now() - 40 * DAY as i64) * 1000;
        format!("refs/cairn/rescued/old/{old_ms}")
    }

    async fn sample_count(fx: &Fixture, kind: &str) -> i64 {
        fx.orch
            .db
            .local
            .query_one(
                "SELECT COUNT(*) FROM ref_store_samples WHERE kind = ?1",
                params![kind.to_string()],
                |row| row.i64(0),
            )
            .await
            .unwrap()
    }

    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn the_first_pass_retires_check_refs_an_earlier_runner_left_behind() {
        let Some(fx) = fixture().await else {
            eprintln!("skipping check-ref recovery test: jj not resolvable");
            return;
        };
        fx.create_ref("refs/cairn/checks/left-behind");
        fx.create_ref("refs/cairn/checks/recovery-held-by-a-batch");
        git(&fx.repo, &["pack-refs", "--all"]);
        cairn_core::execution::checks::hold_check_ref("refs/cairn/checks/recovery-held-by-a-batch");
        fx.create_ref("refs/cairn/checks/recovery-just-written");
        set_prune_confirmed(&fx.orch.db.local, "p-refs", &fx.project.store, false)
            .await
            .unwrap();

        run_pass_with_settle_for_test(&fx.orch, TEST_SETTLE).await;

        assert!(!fx.has_ref("refs/cairn/checks/left-behind"));
        assert!(fx.has_ref("refs/cairn/checks/recovery-held-by-a-batch"));
        assert!(fx.has_ref("refs/cairn/checks/recovery-just-written"));
        assert_eq!(
            sample_count(&fx, "prune").await,
            0,
            "the store is opted out, so nothing else was pruned"
        );
    }

    fn op_heads(store: &Path) -> Vec<String> {
        let mut heads: Vec<String> = std::fs::read_dir(store.join(".jj/repo/op_heads/heads"))
            .unwrap()
            .filter_map(Result::ok)
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect();
        heads.sort();
        heads
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial(jj)]
    async fn the_truncation_refuses_without_the_store_lock() {
        let Some(fx) = fixture().await else {
            eprintln!("skipping truncation lock test: jj not resolvable");
            return;
        };
        let jj = cairn_core_base::jj::environment(&fx.orch.jj_binary_path, &fx.orch.config_dir);
        std::thread::sleep(Duration::from_millis(20));
        let cutoff = SystemTime::now();
        std::thread::sleep(Duration::from_millis(20));
        for name in ["one", "two"] {
            cairn_core_base::jj::create_bookmark_at(&jj, &fx.project.store, name, &fx.commit)
                .unwrap();
        }
        let deadline = Instant::now() + Duration::from_secs(600);
        let mut prepared = {
            let store = fx.project.store.clone();
            tokio::task::spawn_blocking(move || {
                cairn_core_base::jj::prepare_operation_log_truncation(&store, cutoff, deadline)
            })
            .await
            .unwrap()
            .unwrap()
            .expect("two operations inside the window")
        };
        let other = fx._temp.path().join("another-store");
        let guard = fx
            .orch
            .acquire_jj_store_lock_with_timeout(
                &other,
                cairn_core::internal::orchestrator::StoreLockClass::Background,
                "another store's work",
                Some(Duration::from_secs(5)),
            )
            .await
            .unwrap();
        let heads = op_heads(&fx.project.store);

        cairn_core_base::jj::in_place_blocking(|| {
            truncate_under_lock_for_test(&guard, &mut prepared, deadline)
        })
        .unwrap_err();

        assert_eq!(op_heads(&fx.project.store), heads);
        assert!(guard.phase_names().is_empty());
        drop(guard);

        let own = fx
            .orch
            .acquire_jj_store_lock_with_timeout(
                &fx.project.store,
                cairn_core::internal::orchestrator::StoreLockClass::Background,
                "the store's own truncation",
                Some(Duration::from_secs(5)),
            )
            .await
            .unwrap();
        let truncation = cairn_core_base::jj::in_place_blocking(|| {
            truncate_under_lock_for_test(&own, &mut prepared, deadline)
        })
        .expect("under its own store's lock the truncation runs");
        assert_eq!(truncation.reparented, 2);
        assert_eq!(
            own.phase_names(),
            cairn_core_base::jj::TRUNCATION_FINISH_PHASES
        );
        assert_ne!(op_heads(&fx.project.store), heads);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial(jj)]
    async fn the_bookmark_sweep_retires_only_what_its_landing_recorded() {
        let Some(fx) = fixture().await else {
            eprintln!("skipping finished-bookmark sweep test: jj not resolvable");
            return;
        };
        let jj = cairn_core_base::jj::environment(&fx.orch.jj_binary_path, &fx.orch.config_dir);
        let store = &fx.project.store;
        jj.run(
            store,
            &[
                "new",
                "main",
                "--no-edit",
                "-m",
                "work after the landing",
                "--ignore-working-copy",
            ],
            "fixture",
        )
        .unwrap();
        let after_landing = jj
            .run(
                store,
                &[
                    "log",
                    "-r",
                    "latest(children(main))",
                    "--no-graph",
                    "-T",
                    "commit_id",
                    "--ignore-working-copy",
                ],
                "fixture",
            )
            .unwrap()
            .trim()
            .to_string();
        cairn_core_base::jj::create_bookmark_at(&jj, store, "agent/landed", &fx.commit).unwrap();
        cairn_core_base::jj::create_bookmark_at(&jj, store, "agent/moved", &after_landing).unwrap();
        cairn_core_base::jj::create_bookmark_at(&jj, store, "agent/live", &fx.commit).unwrap();

        let resolved = unix_now() - 40 * DAY as i64;
        fx.orch
            .db
            .local
            .execute_script(format!(
                "INSERT INTO issues (id, project_id, number, title, status, progress, attention,
                                     created_at, updated_at, merged_at)
                   VALUES ('issue-done', 'p-refs', 9, 'done', 'merged', 'backlog', 'none', 1, 1,
                           {resolved}),
                          ('issue-open', 'p-refs', 10, 'open', 'active', 'backlog', 'none', 1, 1,
                           NULL);
                 INSERT INTO jobs (id, project_id, issue_id, branch, status, created_at, updated_at)
                   VALUES ('job-landed', 'p-refs', 'issue-done', 'agent/landed', 'complete', 1, 1),
                          ('job-moved', 'p-refs', 'issue-done', 'agent/moved', 'complete', 1, 1),
                          ('job-live', 'p-refs', 'issue-open', 'agent/live', 'complete', 1, 1);
                 INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch,
                                             target_branch, status, opened_at, updated_at,
                                             merged_at, merged_commit, merged_source_commit)
                   VALUES ('mr-landed', 'job-landed', 'p-refs', 'issue-done', 'PR', 'agent/landed',
                           'main', 'merged', 1, 1, 2, 'x', '{landed}'),
                          ('mr-moved', 'job-moved', 'p-refs', 'issue-done', 'PR', 'agent/moved',
                           'main', 'merged', 1, 1, 2, 'x', '{landed}');",
                landed = fx.commit,
            ))
            .await
            .unwrap();

        let report = retire_finished_bookmarks_for_test(&fx.orch, &fx.project)
            .await
            .unwrap();

        assert_eq!(report.candidates, 2, "{report:?}");
        assert_eq!(report.retired, ["agent/landed"], "{report:?}");
        assert_eq!(
            report.kept,
            BTreeMap::from([("not-proven".to_string(), 1)]),
            "{report:?}"
        );
        assert_eq!(report.remaining, 0);
        assert_eq!(report.holds, 1);
        let local = cairn_core_base::jj::local_bookmark_names(store).unwrap();
        assert!(!local.contains("agent/landed"));
        assert!(
            local.contains("agent/moved"),
            "work after the landing is kept"
        );
        assert!(
            local.contains("agent/live"),
            "an open issue's branch is untouched"
        );
    }

    fn grow_packed_refs_past_the_threshold(fx: &Fixture) {
        git(&fx.repo, &["pack-refs", "--all"]);
        let path = fx.repo.join(".git/packed-refs");
        let packed = std::fs::read_to_string(&path).unwrap();
        let (header, refs) = packed.split_once('\n').unwrap();
        let now_ms = unix_now() * 1000;
        let padding = "x".repeat(200);
        let line = |index: u64| {
            format!(
                "{} refs/cairn/rescued/{padding}{index:06}/{now_ms}",
                fx.commit
            )
        };
        let count = PACKED_BYTES_THRESHOLD / line(0).len() as u64 + 1;
        let mut lines: Vec<String> = refs.lines().map(str::to_string).collect();
        lines.extend((0..count).map(line));
        lines.sort_by(|left, right| left[41..].cmp(&right[41..]));
        std::fs::write(&path, format!("{header}\n{}\n", lines.join("\n"))).unwrap();
    }

    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn the_hourly_pass_prunes_early_for_growth_and_not_for_what_a_prune_left() {
        let Some(fx) = fixture().await else {
            eprintln!("skipping ref-store growth test: jj not resolvable");
            return;
        };
        run_pass_with_settle_for_test(&fx.orch, TEST_SETTLE).await;
        assert_eq!(sample_count(&fx, "prune").await, 1);

        grow_packed_refs_past_the_threshold(&fx);
        run_pass_with_settle_for_test(&fx.orch, TEST_SETTLE).await;
        assert_eq!(
            sample_count(&fx, "prune").await,
            2,
            "growth is pruned early"
        );
        assert_eq!(fx.last_prune().await.0, "ok");
        let left = ref_store_overview(&fx.orch, "p-refs", &fx.repo)
            .await
            .last_collection
            .unwrap();
        assert!(
            left.packed_bytes > PACKED_BYTES_THRESHOLD,
            "precondition: the prune could not get below the threshold"
        );

        run_pass_with_settle_for_test(&fx.orch, TEST_SETTLE).await;
        assert_eq!(
            sample_count(&fx, "prune").await,
            2,
            "what the last prune left does not make another due"
        );

        fx.orch
            .db
            .local
            .execute(
                "UPDATE ref_store_samples
                 SET outcome = 'partial:store reclamation deferred', removed_keep_refs = NULL
                 WHERE rowid = (SELECT MAX(rowid) FROM ref_store_samples WHERE kind = 'prune')",
                (),
            )
            .await
            .unwrap();
        run_pass_with_settle_for_test(&fx.orch, TEST_SETTLE).await;
        assert_eq!(
            sample_count(&fx, "prune").await,
            3,
            "a prune that collected nothing does not reset the growth"
        );
    }

    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn the_hourly_pass_prunes_by_default_and_honours_an_opt_out() {
        let Some(fx) = fixture().await else {
            eprintln!("skipping ref-store pass test: jj not resolvable");
            return;
        };
        let expired = expired_rescued_ref();
        fx.create_ref(&expired);

        set_prune_confirmed(&fx.orch.db.local, "p-refs", &fx.project.store, false)
            .await
            .unwrap();
        run_pass_with_settle_for_test(&fx.orch, TEST_SETTLE).await;
        assert_eq!(sample_count(&fx, "measure").await, 1);
        assert_eq!(sample_count(&fx, "prune").await, 0, "opted out");
        assert!(fx.has_ref(&expired));

        fx.orch
            .db
            .local
            .execute("DELETE FROM ref_store_maintenance", ())
            .await
            .unwrap();
        run_pass_with_settle_for_test(&fx.orch, TEST_SETTLE).await;
        assert_eq!(sample_count(&fx, "prune").await, 1, "pruned by default");
        assert_eq!(fx.last_prune().await.0, "ok");
        assert!(!fx.has_ref(&expired));
        let overview = ref_store_overview(&fx.orch, "p-refs", &fx.repo).await;
        let reclaim = overview
            .last_reclaim
            .expect("a store never reclaimed is reclaimed by its first prune");
        assert!(reclaim.after.unwrap().multi_pack_index);
        assert_eq!(
            last_successful_reclaim(&fx.orch.db.local, &fx.project.store).await,
            Some(reclaim.started_at)
        );

        run_pass_with_settle_for_test(&fx.orch, TEST_SETTLE).await;
        assert_eq!(
            sample_count(&fx, "prune").await,
            1,
            "a store pruned within the day is not pruned again"
        );
    }
}
