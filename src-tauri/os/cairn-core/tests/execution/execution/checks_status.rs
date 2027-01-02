mod moved_wave_projection_tests;
mod pin_bump_platform_tests;
mod projected_range_tests;
mod tests;

use cairn_checks::board::LaneProgress;
use cairn_checks::check_identity::{check_input_hashes_under_semantics, ChangeBasis};
use cairn_checks::contract::CommitChecksContract;
use cairn_checks::status::lane::{
    lane_existence, test_status, NodeCheckState, NodeCheckStatus, WaveCadence,
};
use cairn_checks::status::range::{
    current_verdict_rows, earlier_semantics_keys, project_compile_holds, rows_by_name,
};
use cairn_config::project_source::ConfigRevision;
use cairn_core::execution::cache::OwnedHeadVerdictKeys;
use cairn_core::execution::checks_status::{
    assemble_statuses, check_wake_body, node_check_statuses, node_check_statuses_at_head,
    projection_testing, LaneVerdicts,
};
use cairn_core::execution::checks_turn_end::WavePlan;
use cairn_core::execution::inputs::{ResolvedInputs, TreeSnapshot};
use cairn_core_base::storage::RowExt;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;

mod absent_contract_tests {
    use super::projection_testing::{
        configured, submitted_node, Fixture, HeadConfig, NOT_UTF8_CONFIG, SETUP_ONLY_CONFIG,
        UNPARSEABLE_CONFIG,
    };
    use super::*;
    use cairn_core_base::jj::tests::git_stdout;

    const MATRIX: [(HeadConfig, bool); 8] = [
        (HeadConfig::InTree(None), true),
        (HeadConfig::InTree(Some(SETUP_ONLY_CONFIG)), true),
        (HeadConfig::Workspace(None), true),
        (HeadConfig::Workspace(Some(SETUP_ONLY_CONFIG)), true),
        (HeadConfig::InTree(Some(UNPARSEABLE_CONFIG)), false),
        (HeadConfig::InTree(Some(NOT_UTF8_CONFIG)), false),
        (HeadConfig::UntrustedInTree, false),
        (HeadConfig::StorelessWorkspace, false),
    ];

    fn remembered(f: &Fixture) -> usize {
        f.orch
            .node_check_status_cache
            .contracts
            .lock()
            .unwrap()
            .len()
    }

    async fn read(f: &Fixture, repo: &Path, commit: &str) -> Option<Arc<CommitChecksContract>> {
        f.orch
            .node_check_status_cache
            .contract_at_commit(&f.db, &f.orch.config_dir, "project-a", repo, commit)
            .await
    }

    #[tokio::test]
    async fn only_a_revision_declaring_no_checks_is_remembered_as_an_empty_contract() {
        for (config, empty) in MATRIX {
            let (f, repo) = configured(config).await;
            crate::execution::arm(&f.orch);
            let head = git_stdout(&repo, &["rev-parse", "HEAD"]);
            let contract = read(&f, &repo, &head).await;
            if !empty {
                assert!(contract.is_none());
                assert_eq!(remembered(&f), 0);
                continue;
            }
            let contract = contract.expect("an empty contract");
            assert!(contract.contract.checks.is_empty());
            assert!(contract.contract.unsupported.is_empty());
            if let HeadConfig::InTree(_) = config {
                assert_eq!(
                    contract.governing_revision,
                    ConfigRevision::InTreeCommit(head.clone())
                );
            } else {
                assert!(matches!(
                    contract.governing_revision,
                    ConfigRevision::WorkspaceCommit { .. }
                ));
            }
            assert_eq!(remembered(&f), 1);
            assert!(Arc::ptr_eq(
                &contract,
                &read(&f, &repo, &head).await.unwrap()
            ));
        }
    }

    #[tokio::test]
    async fn check_status_distinguishes_no_checks_from_an_unreadable_contract() {
        for (config, clears) in MATRIX {
            let Some(node) = submitted_node(config).await else {
                return;
            };
            crate::execution::arm(&node.orch);
            let expected: Option<Vec<NodeCheckStatus>> = clears.then(Vec::new);
            assert_eq!(node_check_statuses(&node.orch, "job-a").await, expected);
            assert_eq!(
                node_check_statuses_at_head(&node.orch, "job-a", &node.head).await,
                expected
            );
            if let HeadConfig::InTree(None) = config {
                assert_eq!(
                    cairn_core::execution::checks_turn_end::render_turn_end_checks_section(
                        &node.orch,
                        "job-a",
                        cairn_core::execution::checks_turn_end::PlacementDetail::Full,
                    )
                    .await,
                    None
                );
            }
        }
    }
}

pub(crate) mod complete_input_projection_tests {
    use super::projection_testing::{Fixture, TOOLS};
    use super::*;
    use cairn_checks::status::settlement::HeadTurn;
    use cairn_checks::status::settlement::{classify, owes_a_review_wave, ChecksSnapshot};
    use cairn_core::execution::gates::vocabulary::{
        check_verdict_evidence, CheckVerdictCoordinate, CheckVerdictScope, GateOutcome,
    };
    use cairn_core::execution::inputs::fixtures::TreeFixture;

    const ADDED: &str = "src-tauri/turso_migrations/0292_branch.sql";

    pub(crate) async fn armed_fixture(name: &str) -> Fixture {
        let fixture = Fixture::new(name).await;
        crate::execution::arm(&fixture.orch);
        fixture
    }

    pub(crate) trait ProjectionFixture {
        fn keys(
            &self,
            tree: &TreeFixture,
            head: &str,
            basis: ChangeBasis<'_>,
        ) -> OwnedHeadVerdictKeys;
        fn hashes_under(
            &self,
            tree: &TreeFixture,
            head: &str,
            basis: ChangeBasis<'_>,
            build: &str,
        ) -> HashMap<String, String>;
        fn key_under(
            &self,
            tree: &TreeFixture,
            head: &str,
            basis: ChangeBasis<'_>,
            build: &str,
            platform: &str,
            toolchain: &str,
        ) -> String;
        fn snapshot(&self, head: Option<&OwnedHeadVerdictKeys>, running: bool) -> ChecksSnapshot;
        fn gate(&self, head: &OwnedHeadVerdictKeys) -> GateOutcome;
        fn assert_absent(&self, head: &OwnedHeadVerdictKeys);
    }

    impl ProjectionFixture for Fixture {
        fn keys(
            &self,
            tree: &TreeFixture,
            head: &str,
            basis: ChangeBasis<'_>,
        ) -> OwnedHeadVerdictKeys {
            OwnedHeadVerdictKeys {
                base_lint: None,
                tree_hash: format!("tree-{head}"),
                input_hashes: self.hashes_under(
                    tree,
                    head,
                    basis,
                    cairn_checkenv::check_semantics_identity(),
                ),
                job_id: "job-a".into(),
                commit_sha: head.into(),
                base_commit: None,
                earlier_builds: Vec::new(),
                governing_revision: ConfigRevision::InTreeCommit(head.into()),
                expected_toolchain: self.tools.clone(),
            }
        }

        fn hashes_under(
            &self,
            tree: &TreeFixture,
            head: &str,
            basis: ChangeBasis<'_>,
            build: &str,
        ) -> HashMap<String, String> {
            let entries = tree.entries();
            let snapshot = TreeSnapshot::new(Some(&entries), tree);
            let inputs = ResolvedInputs::resolve(&self.checks, &HashMap::new(), &snapshot);
            check_input_hashes_under_semantics(
                &self.checks,
                &inputs,
                Some(&entries),
                &format!("tree-{head}"),
                basis,
                build,
            )
        }

        fn key_under(
            &self,
            tree: &TreeFixture,
            head: &str,
            basis: ChangeBasis<'_>,
            build: &str,
            platform: &str,
            toolchain: &str,
        ) -> String {
            let entries = tree.entries();
            let snapshot = TreeSnapshot::new(Some(&entries), tree);
            let inputs = ResolvedInputs::resolve(&self.checks, &HashMap::new(), &snapshot);
            cairn_checks::check_identity::check_command_identity(
                &self.checks[&self.name],
                inputs.for_check(&self.name),
                Some(&entries),
                &format!("tree-{head}"),
                platform,
                toolchain,
                cairn_checks::check_identity::CheckChange {
                    name: &self.name,
                    basis,
                },
                build,
            )
        }

        fn snapshot(&self, head: Option<&OwnedHeadVerdictKeys>, running: bool) -> ChecksSnapshot {
            let rows = current_verdict_rows(
                self.db.clone(),
                "project-a",
                &self.checks,
                head.map(OwnedHeadVerdictKeys::keys),
                &HashMap::new(),
            );
            let statuses = assemble_statuses(
                &self.orch,
                "job-a",
                &self.checks,
                LaneVerdicts {
                    rows: rows_by_name(rows),
                    ..LaneVerdicts::default()
                },
                Some(&HashSet::from([self.name.clone()])),
                &HashMap::new(),
                if running {
                    WaveCadence::reviewing_for_test()
                } else {
                    WaveCadence::default()
                },
                None,
            );
            ChecksSnapshot {
                settlement: classify(&statuses, HeadTurn::Idle, running),
                statuses,
                terminal_reason: None,
                wave_state: None,
                retired: None,
                platform_gaps: Vec::new(),
            }
        }

        fn gate(&self, head: &OwnedHeadVerdictKeys) -> GateOutcome {
            check_verdict_evidence(
                self.db.clone(),
                &CheckVerdictCoordinate {
                    project_id: "project-a".into(),
                    check_name: self.name.clone(),
                    input_hash: head.input_hashes[&self.name].clone(),
                    template_input_hash: None,
                    governing_revision: head.governing_revision.clone(),
                    verdict_platforms: cairn_core::execution::check_identity::verdict_platforms(
                        &self.checks[&self.name],
                    ),
                    verdict_environment_hash: self.environment(),
                    scope: CheckVerdictScope::ByKey,
                },
                Some(&serde_json::json!("passed")),
            )
            .unwrap()
        }

        fn assert_absent(&self, head: &OwnedHeadVerdictKeys) {
            assert_eq!(
                self.gate(head),
                GateOutcome::NoEvidence,
                "a gate must not infer either colour"
            );
            let running = self.snapshot(Some(head), true);
            assert_eq!(
                running.verdict(),
                "moving",
                "an old completed lane must not release a suite wait"
            );
            let stopped = self.snapshot(Some(head), false);
            assert_eq!(stopped.verdict(), "incomplete");
            assert!(
                owes_a_review_wave(&stopped),
                "the waiter must still demand current evidence"
            );
        }
    }

    #[tokio::test]
    async fn an_explicit_result_retires_the_hold_without_hiding_running_work() {
        use cairn_core::execution::checks_base_compile::store::{
            self, HoldEvidence, HoldKey, HoldOrigin,
        };

        let f = armed_fixture("rust-tests").await;
        f.db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','project-a',1,'I','active','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('e','r','i','project-a','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,created_at,updated_at)
               VALUES('job-a','project-a','i','e','running','builder','builder',1,1);
             INSERT INTO turn_end_check_attempts(id,job_id,state,created_at,updated_at)
               VALUES('a','job-a','running',1,1);",
        )
        .await
        .unwrap();
        let tree = TreeFixture::new().file(ADDED, "fixture");
        let head = f.keys(&tree, "head", against(&[changed(ADDED)]));
        let hold = HoldKey {
            job_id: "job-a".into(),
            sealed_commit: head.commit_sha.clone(),
            attempt_id: "a".into(),
            check_name: f.name.clone(),
        };
        let evidence = HoldEvidence {
            project_id: "project-a".into(),
            input_hash: head.input_hashes[&f.name].clone(),
            merge_base: "base".into(),
            observed_commit: "base".into(),
            observation_id: "observation".into(),
            observation_uri: "cairn://p/P/check-observations/1".into(),
            incident_uri: Some("cairn://p/P/2".into()),
            fingerprint_json: r#"{"crates":["cairn-core"],"diagnostics":[]}"#.into(),
            origin: HoldOrigin::Admission,
        };
        assert!(store::settle(&f.db, hold, evidence, 50).await.unwrap());

        let mut statuses = [
            test_status("rust-tests", "gate", "review", NodeCheckState::Pending),
            test_status("frontend-tests", "gate", "review", NodeCheckState::Running),
        ];
        project_compile_holds(&f.db, "job-a", "head", &mut statuses).await;
        assert!(statuses[0].is_compile_held());
        assert_eq!(statuses[1].state, NodeCheckState::Running);
        let mut running = [test_status(
            "rust-tests",
            "gate",
            "review",
            NodeCheckState::Running,
        )];
        project_compile_holds(&f.db, "job-a", "head", &mut running).await;
        assert_eq!(running[0].state, NodeCheckState::Running);

        f.observe_at_cadence(&head, false, "manual-red", "manual");
        assert!(store::held_for_head(&f.db, "job-a", "head")
            .await
            .unwrap()
            .is_empty());
        let mut snapshot = f.snapshot(Some(&head), false);
        project_compile_holds(&f.db, "job-a", "head", &mut snapshot.statuses).await;
        assert_eq!(snapshot.statuses[0].state, NodeCheckState::Failed);
        assert!(!snapshot.statuses[0].is_compile_held());
    }

    #[tokio::test]
    async fn a_rowless_handoff_lane_renders_as_runs_at_handoff_or_not_checked_since() {
        use cairn_core::execution::checks::handoff::{
            HandoffLanes, HandoffStanding, StandingState,
        };
        let mut f = armed_fixture("rust-tests").await;
        f.checks = HashMap::from([(
            "rust-tests".to_string(),
            serde_yaml::from_str("command: cargo test\nwhen: handoff\n").unwrap(),
        )]);
        let applicable = HashSet::from(["rust-tests".to_string()]);
        let render = |handoff: HandoffLanes| {
            let statuses = assemble_statuses(
                &f.orch,
                "job-a",
                &f.checks,
                LaneVerdicts {
                    handoff: Some(handoff),
                    ..LaneVerdicts::default()
                },
                Some(&applicable),
                &HashMap::new(),
                WaveCadence::reviewing_for_test(),
                None,
            );
            let lane = &statuses[0];
            assert_eq!(lane.state, NodeCheckState::NotApplicable);
            assert_eq!(lane.when, "handoff");
            assert_eq!(
                lane_existence(lane, WaveCadence::reviewing_for_test()),
                None,
                "never a lane a wait could hold open for"
            );
            cairn_core::execution::checks_turn_end::format_checks_section(
                &statuses,
                WaveCadence::reviewing_for_test(),
            )
            .unwrap()
        };
        render(HandoffLanes {
            context: Default::default(),
            by_suite: HashMap::new(),
        });

        render(HandoffLanes {
            context: Default::default(),
            by_suite: HashMap::from([(
                "rust-tests".to_string(),
                HandoffStanding {
                    commit: Some("aaaaaaaaaaaaaaaaaaaa".into()),
                    answers_head: false,
                    state: StandingState::Answered,
                    request_id: None,
                    uri: "cairn://p/proj/check-requests/r1".into(),
                    words: "recorded passed (fresh), cairn://p/proj/check-results/o1".into(),
                },
            )]),
        });
    }

    #[tokio::test]
    async fn a_submission_lane_reads_as_its_newest_request_stands() {
        use cairn_config::project_settings::BatchCadenceContext;
        use cairn_core::execution::checks::handoff::{
            HandoffLanes, HandoffStanding, StandingState,
        };
        const HEAD: &str = "cccccccccccccccccccc";
        const OLDER: &str = "aaaaaaaaaaaaaaaaaaaa";
        let running = StandingState::Running {
            since_unix_ms: Some(7),
        };
        let mut f = armed_fixture("heavy").await;
        for when in ["handoff", "batch"] {
            f.checks = HashMap::from([(
                "heavy".to_string(),
                serde_yaml::from_str(&format!("command: cargo test\nwhen: {when}\n")).unwrap(),
            )]);
            let batch_pr = BatchCadenceContext {
                batched_merge_enabled: when == "batch",
                is_batch_issue: when == "batch",
            };
            let read = |commit: &str, state, answers_head, context, applies: bool| {
                let applicable: HashSet<String> =
                    applies.then(|| "heavy".to_string()).into_iter().collect();
                assemble_statuses(
                    &f.orch,
                    "job-a",
                    &f.checks,
                    LaneVerdicts {
                        handoff: Some(HandoffLanes {
                            context,
                            by_suite: HashMap::from([(
                                "heavy".to_string(),
                                HandoffStanding {
                                    commit: Some(commit.into()),
                                    answers_head,
                                    state,
                                    request_id: Some("fleet-1".into()),
                                    uri: "cairn://p/proj/check-requests/1".into(),
                                    words: "how it stands".into(),
                                },
                            )]),
                        }),
                        ..LaneVerdicts::default()
                    },
                    Some(&applicable),
                    &HashMap::new(),
                    WaveCadence::reviewing_for_test(),
                    None,
                )
                .remove(0)
            };
            use NodeCheckState::{NotApplicable, Pending, Running};
            let ended = StandingState::EndedWithoutVerdict;
            for (commit, standing, answers, expected, open) in [
                (HEAD, StandingState::Queued, true, Pending, true),
                (HEAD, running, true, Running, true),
                (HEAD, StandingState::Cancelling, true, Pending, false),
                (HEAD, ended, true, Pending, false),
                (HEAD, StandingState::Answered, true, Pending, false),
                (OLDER, StandingState::Queued, true, Pending, true),
                (OLDER, running, true, Running, true),
                (OLDER, ended, true, Pending, false),
                (OLDER, StandingState::Answered, false, NotApplicable, false),
                (OLDER, StandingState::Queued, false, NotApplicable, false),
                (OLDER, ended, false, NotApplicable, false),
            ] {
                let case = format!("{when} {commit} {standing:?} answers={answers}");
                let lane = read(commit, standing, answers, batch_pr, true);
                assert_eq!(lane.state, expected, "{case}");
                assert_eq!(lane.has_open_request(), open, "{case}");
                assert_eq!(lane.request_id.is_some(), open, "{case}");
                let notice = lane.notice.as_deref().unwrap();
                assert!(notice.contains("how it stands"), "{case}: {notice}");
                assert_eq!(
                    notice.contains("no verdict counts for this head"),
                    answers && standing == StandingState::Answered,
                    "{case}: {notice}"
                );
                assert_eq!(
                    notice.starts_with("not checked since handoff"),
                    expected == NotApplicable,
                    "{case}: {notice}"
                );
                let section = cairn_core::execution::checks_turn_end::format_checks_section(
                    std::slice::from_ref(&lane),
                    WaveCadence::reviewing_for_test(),
                )
                .unwrap();
                assert!(section.contains(notice), "{case}: {section}");
            }
            let excluded = read(HEAD, StandingState::Queued, true, batch_pr, false);
            assert_eq!(excluded.state, NotApplicable, "{when}: outside its impact");
            if when == "batch" {
                let member = BatchCadenceContext {
                    batched_merge_enabled: true,
                    is_batch_issue: false,
                };
                let lane = read(HEAD, StandingState::Queued, true, member, true);
                assert_eq!(
                    lane.state, NotApplicable,
                    "a member's suite runs on the batch"
                );
            }
        }
    }

    #[tokio::test]
    async fn a_write_lane_reads_its_own_request_not_the_cadence() {
        use cairn_checks::board::CheckPhaseStatus;
        use cairn_checks::board::CheckStatusBoard;
        let mut f = armed_fixture("fmt").await;
        f.checks = HashMap::from([
            (
                "fmt".to_string(),
                serde_yaml::from_str("command: cargo fmt\nwhen: write\n").unwrap(),
            ),
            (
                "lint".to_string(),
                serde_yaml::from_str("command: cargo clippy\nwhen: write\n").unwrap(),
            ),
        ]);
        let applicable = HashSet::from(["fmt".to_string(), "lint".to_string()]);
        let assemble = |f: &Fixture| {
            assemble_statuses(
                &f.orch,
                "job-a",
                &f.checks,
                LaneVerdicts::default(),
                Some(&applicable),
                &HashMap::new(),
                WaveCadence::writing_for_test(),
                None,
            )
        };
        for lane in assemble(&f) {
            assert_eq!(
                lane.state,
                NodeCheckState::Pending,
                "{} has no request yet, so it is not running",
                lane.name
            );
        }

        let plans: Vec<(cairn_core::execution::selection::CheckPlan, String)> = ["fmt", "lint"]
            .into_iter()
            .map(|name| {
                let configured = &f.checks[name];
                (
                    cairn_core::execution::selection::CheckPlan {
                        workspace_inputs_reusable: true,
                        compile_evidence: false,
                        name: name.to_string(),
                        applies: true,
                        command: configured.command.clone(),
                        scope: cairn_core::execution::selection::CheckScope::Full,
                        resource_class:
                            cairn_core::config::project_settings::CheckResourceClass::Shared,
                        verdict_environment_names: Vec::new(),
                        verdict_executor_ids: None,
                        config_error: None,
                        verdict_platforms: Vec::new(),
                        reuse_refusal: None,
                        verdict_runtime:
                            cairn_core::execution::check_identity::expected_verdict_runtime(
                                &cairn_core::execution::check_identity::verdict_runtime(configured),
                                TOOLS,
                            ),
                        memory_class: Default::default(),
                        fixes: false,
                    },
                    "input".to_string(),
                )
            })
            .collect();
        let board = CheckStatusBoard::for_review_wave(
            plans.iter().map(|(plan, _)| plan.name.clone()),
            |_| {},
        );
        let published = f.orch.write_wave_boards.publish("job-a", &board);
        let fmt = board.for_lane(0);
        let lint = board.for_lane(1);
        let queued = CheckPhaseStatus {
            phase: Some("queued".into()),
            diagnostic: Some("local declined: cpu 97%".into()),
            since_unix_ms: Some(7),
            ..Default::default()
        };
        fmt.show_phase(queued);
        let running = CheckPhaseStatus {
            phase: Some("running".into()),
            executor: Some("fedora".into()),
            diagnostic: Some(
                "running on [fedora](cairn://executors/fedora), slot cell-2 since 09:48:09Z".into(),
            ),
            since_unix_ms: Some(9),
            ..Default::default()
        };
        lint.show_phase(running);
        lint.transition(1, "running", None);

        let lanes = assemble(&f);
        let lane = |name: &str| lanes.iter().find(|lane| lane.name == name).unwrap();
        assert_eq!(
            lane("fmt").state,
            NodeCheckState::Pending,
            "queued for capacity is not running"
        );
        match &lane("fmt").progress {
            Some(LaneProgress::Dispatching {
                dispatch_phase,
                diagnostic,
                ..
            }) => {
                assert_eq!(dispatch_phase, "queued");
                assert_eq!(diagnostic.as_deref(), Some("local declined: cpu 97%"));
            }
            other => panic!("fmt reads its own hold: {other:?}"),
        }
        assert_eq!(lane("fmt").executor, None);
        assert_eq!(lane("lint").state, NodeCheckState::Running);
        assert_eq!(lane("lint").executor.as_deref(), Some("fedora"));
        let progress = lane("lint").progress.as_ref().unwrap();
        assert!(progress.is_started());

        drop(published);
        assert!(
            assemble(&f)
                .iter()
                .all(|lane| lane.state == NodeCheckState::Pending),
            "a finished wave's board is withdrawn"
        );
    }

    #[tokio::test]
    async fn a_main_only_lane_without_a_row_reads_as_main_only() {
        let mut f = armed_fixture("compile").await;
        f.checks.insert(
            "compile".into(),
            serde_yaml::from_str(
                "command: cargo check\nwhen: main\nmainCadence: {platforms: [linux], notify: testing}\n",
            )
            .unwrap(),
        );
        for running in [true, false] {
            let snapshot = f.snapshot(None, running);
            let lane = &snapshot.statuses[0];
            assert_eq!(lane.state, NodeCheckState::NotApplicable);
            assert_eq!(lane.when, "main");
            assert_eq!(snapshot.verdict(), "not_applicable");
            assert!(!owes_a_review_wave(&snapshot));
        }
    }

    fn changed(path: &str) -> cairn_core_base::jj::GraphFileChange {
        cairn_core_base::jj::GraphFileChange {
            path: path.into(),
            previous_path: None,
            status: "added".into(),
            additions: 1,
            deletions: 0,
        }
    }

    fn against(changed: &[cairn_core_base::jj::GraphFileChange]) -> ChangeBasis<'_> {
        ChangeBasis::Against {
            changed,
            base_entries: None,
            base_findings: None,
        }
    }

    #[tokio::test]
    async fn base_directory_moves_invalidate_both_old_red_and_old_green_for_gates_and_waits() {
        for passed in [false, true] {
            let f = armed_fixture("migrations").await;
            let authored = [changed(ADDED)];
            let old_tree = TreeFixture::new()
                .file("src-tauri/turso_migrations/0290_base.sql", "base")
                .file(ADDED, "branch");
            let old_tree = if passed {
                old_tree.file("src-tauri/turso_migrations/0291_base.sql", "base")
            } else {
                old_tree
            };
            let new_tree = if passed {
                TreeFixture::new()
                    .file("src-tauri/turso_migrations/0290_base.sql", "base")
                    .file("src-tauri/turso_migrations/0291_base.sql", "base")
                    .file("src-tauri/turso_migrations/0292_base.sql", "collision")
                    .file(ADDED, "branch")
            } else {
                TreeFixture::new()
                    .file("src-tauri/turso_migrations/0290_base.sql", "base")
                    .file("src-tauri/turso_migrations/0291_base.sql", "gap repaired")
                    .file(ADDED, "branch")
            };
            let original = f.keys(&old_tree, "original", against(&authored));
            let current = f.keys(&new_tree, "replayed", against(&authored));
            assert_ne!(original.input_hashes, current.input_hashes);
            f.observe(&original, passed, "old-verdict");
            f.assert_absent(&current);
            let history = f.snapshot(Some(&original), false);
            assert_eq!(history.verdict(), if passed { "passed" } else { "failed" });
            assert_eq!(
                history.statuses[0].output_tail.as_deref(),
                (!passed).then_some("original evidence on original")
            );
        }
    }

    #[tokio::test]
    async fn unreadable_replay_keeps_work_while_reuse_still_requires_complete_input_identity() {
        use cairn_core::execution::checks::{cancel_stale_review_on_branch_advance, BranchAdvance};
        use cairn_core::execution::checks_turn_end::request_turn_end_attempt;
        use cairn_core::internal::orchestrator::base_advance::ReplayComparison;
        for passed in [false, true] {
            let f = armed_fixture("migrations").await;
            let authored = [changed(ADDED)];
            let old_tree = TreeFixture::new().file(ADDED, "branch");
            let original = f.keys(&old_tree, "original", against(&authored));
            f.observe(&original, passed, "old-verdict");
            f.db.execute_script(
                "INSERT INTO jobs(id,project_id,status,created_at,updated_at)
                 VALUES('job-a','project-a','running',1,1);",
            )
            .await
            .unwrap();
            let attempt = request_turn_end_attempt(&f.orch, "job-a").unwrap();
            let wave = f.orch.try_begin_turn_end_checks("job-a", &attempt).unwrap();
            cancel_stale_review_on_branch_advance(
                &f.orch,
                "job-a",
                BranchAdvance::BaseReplay {
                    comparison: ReplayComparison::Unreadable {
                        reason: "store budget exhausted".into(),
                    },
                },
            )
            .await;
            assert!(!wave.is_cancelled(), "unreadable keeps existing work");
        }
    }

    #[tokio::test]
    async fn a_verdict_an_earlier_build_recorded_at_the_head_answers_it_after_a_rebuild() {
        use cairn_checks::check_identity::check_platform_identity;
        use cairn_checks::check_identity::check_toolchain_identity;
        let record = |f: &Fixture,
                      at: &OwnedHeadVerdictKeys,
                      passed: bool,
                      id: &str,
                      earlier: &str,
                      legacy: bool| {
            if legacy {
                f.observe_recorded_as(at, passed, id, "review", earlier, None);
            } else {
                f.observe_recorded(at, passed, id, "review", earlier);
            }
        };
        for (passed, legacy) in [(true, false), (false, false), (true, true), (false, true)] {
            let earlier = if legacy {
                "source-v1:earlier-build"
            } else {
                "semantics-v1:earlier"
            };
            let f = armed_fixture("migrations").await;
            let authored = [changed(ADDED)];
            let tree = TreeFixture::new().file(ADDED, "branch");
            let mut head = f.keys(&tree, "head", against(&authored));
            let template = head.clone();
            let recorded_at = |at: &str, input_hash: String| OwnedHeadVerdictKeys {
                base_lint: None,
                tree_hash: format!("tree-{at}"),
                commit_sha: at.into(),
                governing_revision: ConfigRevision::InTreeCommit(at.into()),
                input_hashes: HashMap::from([(f.name.clone(), input_hash)]),
                ..template.clone()
            };
            let foreign = |platform: &str, toolchain: &str| {
                f.key_under(
                    &tree,
                    "head",
                    against(&authored),
                    earlier,
                    platform,
                    toolchain,
                )
            };
            let earlier_key =
                f.hashes_under(&tree, "head", against(&authored), earlier)[&f.name].clone();
            assert_ne!(earlier_key, head.input_hashes[&f.name]);
            assert_eq!(
                earlier_key,
                foreign(&check_platform_identity(), check_toolchain_identity())
            );

            for (at, key, id) in [
                ("other", earlier_key.clone(), "other-tree"),
                (
                    "head",
                    foreign("plan9-mips", check_toolchain_identity()),
                    "other-platform",
                ),
                (
                    "head",
                    foreign(&check_platform_identity(), "rustc=other;bun=other"),
                    "other-toolchain",
                ),
            ] {
                record(&f, &recorded_at(at, key), passed, id, earlier, legacy);
            }
            let derive = || {
                earlier_semantics_keys(&f.db, "project-a", "tree-head", "head", |build| {
                    f.hashes_under(&tree, "head", against(&authored), build)
                })
                .unwrap()
            };
            head.earlier_builds = derive();
            assert_eq!(head.earlier_builds.len(), 1);
            assert_eq!(f.snapshot(Some(&head), false).verdict(), "incomplete");

            record(
                &f,
                &recorded_at("head", earlier_key),
                passed,
                "earlier-verdict",
                earlier,
                legacy,
            );
            head.earlier_builds = derive();
            let snapshot = f.snapshot(Some(&head), false);
            assert_eq!(snapshot.verdict(), if passed { "passed" } else { "failed" });
            let lane = &snapshot.statuses[0];
            assert_eq!(lane.observation_id.as_deref(), Some("earlier-verdict"));
            assert!(
                lane.notice
                    .as_deref()
                    .is_some_and(|notice| notice.contains(earlier)),
                "{:?}",
                lane.notice
            );

            let elsewhere = f.keys(
                &TreeFixture::new()
                    .file(ADDED, "branch")
                    .file("README.md", "an unrelated base change"),
                "elsewhere",
                against(&authored),
            );
            f.observe(&elsewhere, passed, "this-build");
            let lane = &f.snapshot(Some(&head), false).statuses[0];
            assert_eq!(lane.observation_id.as_deref(), Some("this-build"));
            assert_eq!(lane.notice, None);
        }
    }

    #[tokio::test]
    async fn identical_complete_inputs_reuse_across_source_commits_for_gates_and_waits() {
        for passed in [false, true] {
            let f = armed_fixture("migrations").await;
            let authored = [changed(ADDED)];
            let tree = TreeFixture::new().file(ADDED, "branch");
            let original = f.keys(&tree, "original", against(&authored));
            let replayed = TreeFixture::new()
                .file(ADDED, "branch")
                .file("README.md", "an unrelated base change");
            let current = f.keys(&replayed, "replayed", against(&authored));
            assert_eq!(original.input_hashes, current.input_hashes);
            f.observe(&original, passed, "same-inputs");
            assert_eq!(
                f.gate(&current),
                if passed {
                    GateOutcome::Satisfied
                } else {
                    GateOutcome::Refuted
                }
            );
            let snapshot = f.snapshot(Some(&current), true);
            assert_eq!(snapshot.verdict(), if passed { "passed" } else { "failed" });
            assert_eq!(snapshot.statuses[0].cached, Some(true));
            assert_eq!(
                snapshot.statuses[0].output_tail.as_deref(),
                (!passed).then_some("original evidence on original")
            );
            let (output_tail, tree_hash, defined_by) =
                f.db.query_one(
                    "SELECT output_tail, tree_hash, defined_by_commit_sha
                       FROM check_result_cache WHERE job_id = 'job-a'",
                    (),
                    |row| Ok((row.text(0)?, row.text(1)?, row.opt_text(2)?)),
                )
                .await
                .unwrap();
            assert_eq!(output_tail, "original evidence on original");
            assert_eq!(tree_hash, original.tree_hash);
            assert_eq!(defined_by.as_deref(), Some("original"));
        }
    }

    #[tokio::test]
    async fn matching_legacy_history_without_source_provenance_cannot_answer_current_lanes() {
        for passed in [false, true] {
            let f = armed_fixture("migrations").await;
            let authored = [changed(ADDED)];
            let original_tree = TreeFixture::new().file(ADDED, "branch");
            let current_tree = TreeFixture::new()
                .file(ADDED, "branch")
                .file("README.md", "unrelated base change");
            let original = f.keys(&original_tree, "original", against(&authored));
            let current = f.keys(&current_tree, "current", against(&authored));
            assert_eq!(original.input_hashes, current.input_hashes);
            f.db.execute(
                "INSERT INTO check_result_cache
                   (project_id,tree_hash,input_hash,check_name,exit_code,passed,
                    output_tail,duration_ms,ran_at,job_id,cached)
                 VALUES('project-a','tree-original',?1,'migrations',?2,?3,
                    'legacy historical result',1,100,'job-a',0)",
                (
                    original.input_hashes["migrations"].clone(),
                    if passed { 0_i64 } else { 1_i64 },
                    if passed { 1_i64 } else { 0_i64 },
                ),
            )
            .await
            .unwrap();
            f.assert_absent(&current);
            let history =
                f.db.query_all(
                    "SELECT passed, tree_hash, defined_by_commit_sha, output_tail
                       FROM check_result_cache WHERE job_id = 'job-a'",
                    (),
                    |row| {
                        Ok((
                            row.i64(0)? == 1,
                            row.text(1)?,
                            row.opt_text(2)?,
                            row.text(3)?,
                        ))
                    },
                )
                .await
                .unwrap();
            assert_eq!(
                history,
                [(
                    passed,
                    "tree-original".to_string(),
                    None,
                    "legacy historical result".to_string()
                )],
                "the legacy row is kept as history"
            );
        }
    }

    #[tokio::test]
    async fn missing_coordinate_and_unknown_change_do_not_fall_back_to_job_history() {
        for passed in [false, true] {
            let f = armed_fixture("migrations").await;
            let tree = TreeFixture::new().file(ADDED, "branch");
            let original = f.keys(&tree, "original", against(&[changed(ADDED)]));
            f.observe(&original, passed, "known-inputs");
            let unknown = f.keys(&tree, "current", ChangeBasis::Unknown);
            f.assert_absent(&unknown);
            assert_eq!(f.snapshot(None, false).verdict(), "incomplete");
            assert_eq!(f.snapshot(None, true).verdict(), "moving");
        }
    }

    #[tokio::test]
    async fn changed_or_missing_base_blobs_do_not_answer_gates_or_waits_even_at_the_same_tree() {
        let f = armed_fixture("executor-protocol").await;
        let path = "src-tauri/os/cairn-common/src/executor_protocol.rs";
        let authored = [changed(path)];
        let tree = TreeFixture::new().file(path, "branch protocol");
        let old_base = vec![(path.into(), Some("base-v1".into()))];
        let new_base = vec![(path.into(), Some("base-v2".into()))];
        let original = f.keys(
            &tree,
            "same-head",
            ChangeBasis::Against {
                changed: &authored,
                base_entries: Some(&old_base),
                base_findings: None,
            },
        );
        f.observe(&original, true, "protocol-v1");
        for base_entries in [Some(new_base.as_slice()), None] {
            let current = f.keys(
                &tree,
                "same-head",
                ChangeBasis::Against {
                    changed: &authored,
                    base_entries,
                    base_findings: None,
                },
            );
            f.assert_absent(&current);
        }
    }

    async fn wake_head_fixture(
        passing: &[&str],
    ) -> (Fixture, OwnedHeadVerdictKeys, OwnedHeadVerdictKeys) {
        let config = "checks:\n\
            \x20 rust-fmt:\n    command: bun run fmt:check\n    executor: {requiredToolchains: [bun]}\n    when: write\n    policy: advisory\n\
            \x20 typecheck:\n    command: bunx tsc --noEmit\n    executor: {requiredToolchains: [bun]}\n    when: review\n    policy: advisory\n\
            \x20 lint:\n    command: bun run check:lint\n    executor: {requiredToolchains: [bun]}\n    when: review\n    policy: advisory\n";
        let mut f = armed_fixture("rust-fmt").await;
        f.checks = cairn_core::config::project_settings::parse_project_settings(config)
            .unwrap()
            .0
            .checks
            .unwrap();
        let keys = |tree: &str, commit: &str| OwnedHeadVerdictKeys {
            base_lint: None,
            tree_hash: tree.into(),
            input_hashes: f
                .checks
                .keys()
                .map(|name| (name.clone(), format!("{name}@{tree}")))
                .collect(),
            job_id: "job-a".into(),
            commit_sha: commit.into(),
            base_commit: None,
            earlier_builds: Vec::new(),
            governing_revision: ConfigRevision::InTreeCommit(commit.into()),
            expected_toolchain: f.tools.clone(),
        };
        let older = keys("tree-a", "commit-a");
        let head = keys("tree-b", "commit-b");
        f.db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('issue-a','project-a',1,'I','merged',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,snapshot,started_at,seq)
               VALUES('exec-a','r','issue-a','project-a','completed','{}',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,recipe_node_id,status,node_name,uri_segment,branch,base_branch,created_at,updated_at)
               VALUES('job-a','project-a','issue-a','exec-a','builder','complete','builder','builder','review-branch','main',1,1);",
        )
        .await
        .unwrap();
        let plan = WavePlan {
            changed_paths: None,
            base_lint: None,
            capture: None,
            governing_revision: None,
            head: head.commit_sha.clone(),
            base: "commit-base".into(),
            tree_hash: head.tree_hash.clone(),
            checks: f.checks.clone(),
            applicable_names: f.checks.keys().cloned().collect(),
            whole_suite_hashes: Default::default(),
            input_hashes: head.input_hashes.clone(),
            expected_toolchain: head.expected_toolchain.clone(),
            unsupported: BTreeMap::new(),
        };
        f.db.execute(
            "INSERT INTO turn_end_check_attempts(id,job_id,state,sealed_commit,plan_json,created_at,updated_at)
               VALUES('wave-1','job-a','completed',?1,?2,1,1)",
            (head.commit_sha.clone(), serde_json::to_string(&plan).unwrap()),
        )
        .await
        .unwrap();
        for &name in passing {
            f.name = name.into();
            f.observe(&head, true, &format!("{name}-head"));
        }
        (f, older, head)
    }

    async fn record_as(
        f: &mut Fixture,
        name: &str,
        keys: &OwnedHeadVerdictKeys,
        passed: bool,
        job_id: &str,
        ran_at: i64,
    ) {
        f.name = name.into();
        f.observe(keys, passed, &format!("{name}-{}", keys.tree_hash));
        f.db.execute(
            "UPDATE check_result_cache SET job_id = ?1, ran_at = ?2
              WHERE check_name = ?3 AND tree_hash = ?4",
            (
                job_id.to_string(),
                ran_at,
                name.to_string(),
                keys.tree_hash.clone(),
            ),
        )
        .await
        .unwrap();
    }

    async fn wake_agreeing_with_checks(f: &Fixture) -> String {
        let wake = check_wake_body(&f.orch, "job-a")
            .await
            .expect("a planned head has lanes to report");
        let statuses = node_check_statuses(&f.orch, "job-a")
            .await
            .expect("a node with a recorded plan has lanes");
        for lane in &statuses {
            if lane.has_open_request() || lane.submission_ended_without_verdict() {
                let notice = lane
                    .notice
                    .as_deref()
                    .expect("a submission lane's standing");
                let line = format!("\u{2298} {} \u{2014} {notice}", lane.name);
                assert!(wake.contains(&line), "missing {line:?}:\n{wake}");
            }
        }
        let statuses: Vec<NodeCheckStatus> = statuses
            .into_iter()
            .filter(|lane| lane.state != NodeCheckState::NotApplicable)
            .collect();
        let count = |state| statuses.iter().filter(|s| s.state == state).count();
        let (passed, failed) = (count(NodeCheckState::Passed), count(NodeCheckState::Failed));
        let silent = statuses.len() - passed - failed;
        let total = statuses.len();
        let headline = match (failed, silent) {
            (0, 0) => format!("all {passed} passing"),
            (0, silent) => format!("none failing; {silent} of {total} without a verdict"),
            (failed, 0) => format!("{failed} of {total} failing"),
            (failed, silent) => {
                format!("{failed} of {total} failing, {silent} without a verdict")
            }
        };
        assert!(
            wake.starts_with(&format!("Project checks on this node: {headline}")),
            "the wake must say what /checks shows ({headline}):\n{wake}"
        );
        wake
    }

    struct SubmittedWake {
        f: Fixture,
        head: String,
        _node: projection_testing::SubmittedNode,
    }

    impl SubmittedWake {
        async fn new(config: &'static [u8]) -> Self {
            use projection_testing::{captured_keys, submitted_node, HeadConfig};
            let node = submitted_node(HeadConfig::InTree(Some(config)))
                .await
                .expect("a live node needs jj");
            crate::execution::arm(&node.orch);
            let config_dir = node.orch.config_dir.clone();
            let repo = config_dir.join("repo");
            let mut f = Fixture::new("quick").await;
            f.orch = node.orch.clone();
            f.db = node.db.clone();
            f.tools = cairn_checkenv::expected_toolchain_identity_in(&repo);
            f.checks = cairn_core::config::project_settings::parse_project_settings(
                std::str::from_utf8(config).unwrap(),
            )
            .unwrap()
            .0
            .checks
            .unwrap();
            let head = node.head.clone();
            let base = cairn_core_base::jj::tests::git_stdout(&repo, &["rev-parse", "main"]);
            let keys = captured_keys(
                &f,
                &cairn_core_base::jj::environment(&node.orch.jj_binary_path, &config_dir),
                &cairn_core_base::jj::project_store_dir(&config_dir, &repo),
                &head,
                &base,
            );
            f.observe(&keys, true, "quick-head");
            let plan = WavePlan {
                changed_paths: None,
                base_lint: None,
                capture: None,
                governing_revision: None,
                head: head.clone(),
                base,
                tree_hash: keys.tree_hash.clone(),
                checks: f.checks.clone(),
                applicable_names: f
                    .checks
                    .keys()
                    .filter(|name| *name != "excluded")
                    .cloned()
                    .collect(),
                whole_suite_hashes: Default::default(),
                input_hashes: keys.input_hashes.clone(),
                expected_toolchain: keys.expected_toolchain.clone(),
                unsupported: BTreeMap::new(),
            };
            f.db.execute(
                "INSERT INTO turn_end_check_attempts(id,job_id,state,sealed_commit,plan_json,created_at,updated_at)
                   VALUES('wave-1','job-a','completed',?1,?2,1,1)",
                (head.clone(), serde_json::to_string(&plan).unwrap()),
            )
            .await
            .unwrap();
            Self {
                f,
                head,
                _node: node,
            }
        }

        async fn request(&self, suite: &str, cadence: &str, state: &str, kept: bool) {
            let (commit, kept_for) = if kept {
                ("a".repeat(40), serde_json::json!([self.head]))
            } else {
                (self.head.clone(), serde_json::json!([]))
            };
            self.request_at(suite, cadence, state, &commit, &kept_for.to_string())
                .await;
        }

        async fn request_at(
            &self,
            suite: &str,
            cadence: &str,
            state: &str,
            commit: &str,
            kept_for: &str,
        ) {
            self.f
                .db
                .execute(
                    "INSERT OR REPLACE INTO check_requests(id,project_id,suite,subject_job_id,consumer,
                        requester_ref,requester_job_id,priority,state,commit_sha,cadence,kept_for_heads,
                        accepted_at_ms,state_since_ms,updated_ms)
                     VALUES(?1,'project-a',?1,'job-a','requested','handoff','job-a','review_check',
                        ?2,?3,?4,?5,1,1,1)",
                    (
                        suite.to_string(),
                        state.to_string(),
                        commit.to_string(),
                        cadence.to_string(),
                        kept_for.to_string(),
                    ),
                )
                .await
                .unwrap();
        }

        async fn wake(&self) -> String {
            self.f
                .orch
                .node_check_status_cache
                .invalidate("job-a", "the fixture moved a request");
            wake_agreeing_with_checks(&self.f).await
        }

        async fn assert_all_passing(&self, case: &str) {
            let wake = self.wake().await;
            assert!(
                wake.starts_with("Project checks on this node: all 1 passing (quick)."),
                "{case}: {wake}"
            );
        }
    }

    const HANDOFF_CHECKS: &[u8] = b"checks:
  quick: {command: echo quick, when: review}
  heavy: {command: echo heavy, when: handoff}
  excluded: {command: echo excluded, when: handoff, impact: ['docs/**']}
";

    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_wake_counts_each_submission_lane_answering_the_head_without_a_verdict() {
        let node = SubmittedWake::new(HANDOFF_CHECKS).await;
        node.assert_all_passing("nothing was submitted").await;

        node.request("excluded", "handoff", "queued", false).await;
        node.assert_all_passing("outside its impact").await;

        node.request_at("heavy", "handoff", "queued", &"a".repeat(40), "[]")
            .await;
        node.assert_all_passing("submitted only at an earlier head")
            .await;

        for kept in [false, true] {
            for state in ["queued", "running", "lost", "cancelled"] {
                node.request("heavy", "handoff", state, kept).await;
                let wake = node.wake().await;
                assert!(
                    wake.starts_with(
                        "Project checks on this node: none failing; 1 of 2 without a verdict."
                    ),
                    "{state} kept={kept}: {wake}"
                );
                assert!(wake.contains("\u{2713} passing: quick"), "{wake}");
            }
        }

        node.request("heavy", "handoff", "queued", false).await;
        node.f
            .db
            .execute("UPDATE issues SET status='merged' WHERE id='issue-a'", ())
            .await
            .unwrap();
        node.assert_all_passing("a resolved issue").await;
    }

    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_wake_counts_a_batch_lane_only_on_the_batch_pull_request() {
        use cairn_config::project_settings::BatchCadenceContext;
        use cairn_core::execution::checks::batch_context::testing::set_context;
        let node = SubmittedWake::new(
            b"checks:
  quick: {command: echo quick, when: review}
  heavy: {command: echo heavy, when: batch}
",
        )
        .await;
        let on = |is_batch_issue| {
            set_context(
                &node.f.orch,
                "job-a",
                BatchCadenceContext {
                    batched_merge_enabled: true,
                    is_batch_issue,
                },
            )
        };
        on(true);
        node.assert_all_passing("the batch has not filed it").await;
        for state in ["queued", "lost"] {
            node.request("heavy", "batch", state, false).await;
            on(true);
            let wake = node.wake().await;
            assert!(
                wake.starts_with(
                    "Project checks on this node: none failing; 1 of 2 without a verdict."
                ),
                "{state}: {wake}"
            );
            on(false);
            node.assert_all_passing("a member's suite runs on the batch")
                .await;
        }
    }

    #[tokio::test]
    async fn a_wake_names_a_held_lane_by_its_hold_line() {
        use cairn_core::execution::checks_base_compile::store::{
            self, HoldEvidence, HoldKey, HoldOrigin,
        };
        let (f, _older, head) = wake_head_fixture(&["typecheck"]).await;
        let key = HoldKey {
            job_id: "job-a".into(),
            sealed_commit: head.commit_sha.clone(),
            attempt_id: "wave-1".into(),
            check_name: "lint".into(),
        };
        let evidence = HoldEvidence {
            project_id: "project-a".into(),
            input_hash: head.input_hashes["lint"].clone(),
            origin: HoldOrigin::Admission,
            merge_base: "commit-base".into(),
            observed_commit: "commit-base".into(),
            fingerprint_json: r#"{"crates":["cairn-core"],"diagnostics":[]}"#.into(),
            observation_id: "observation".into(),
            observation_uri: "cairn://p/P/check-observations/1".into(),
            incident_uri: None,
        };
        assert!(store::settle(&f.db, key, evidence, 10).await.unwrap());
        let line = store::held_for_head(&f.db, "job-a", &head.commit_sha)
            .await
            .unwrap()
            .first()
            .and_then(cairn_checks::compile_hold::hold_line)
            .expect("the hold renders a line");

        let wake = wake_agreeing_with_checks(&f).await;

        assert!(
            wake.starts_with("Project checks on this node: none failing; 2 of 3 without a verdict"),
            "{wake}"
        );
        assert!(
            wake.contains(&format!("\u{2298} lint \u{2014} {line}")),
            "{wake}"
        );
        assert!(
            !wake.contains("lint \u{2014} no verdict recorded"),
            "{wake}"
        );
    }

    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_wake_counts_a_held_handoff_lane_as_checks_does() {
        let node = SubmittedWake::new(HANDOFF_CHECKS).await;
        node.request("heavy", "handoff", "queued", false).await;
        let hold = serde_json::json!({
            "merge_base": "commit-base",
            "observed_commit": "commit-base",
            "observation_id": "observation",
            "observation": "cairn://p/P/check-observations/1",
            "repair": null,
            "fingerprint": {"crates": ["cairn-core"], "diagnostics": []},
        });
        node.f
            .db
            .execute(
                "UPDATE check_requests SET compile_hold_json=?1 WHERE id='heavy'",
                (hold.to_string(),),
            )
            .await
            .unwrap();

        let wake = node.wake().await;

        assert!(
            wake.starts_with(
                "Project checks on this node: none failing; 1 of 2 without a verdict."
            ),
            "{wake}"
        );
        assert_eq!(
            wake.matches("Held: main does not compile").count(),
            1,
            "{wake}"
        );
    }

    #[tokio::test]
    async fn a_wake_reports_a_sibling_jobs_red_at_the_head_over_this_jobs_newer_green_elsewhere() {
        let (mut f, older, head) = wake_head_fixture(&["typecheck", "lint"]).await;
        record_as(&mut f, "rust-fmt", &head, false, "job-sibling", 50).await;
        record_as(&mut f, "rust-fmt", &older, true, "job-a", 300).await;

        let wake = wake_agreeing_with_checks(&f).await;

        assert!(
            wake.starts_with("Project checks on this node: 1 of 3 failing."),
            "{wake}"
        );
        assert!(wake.contains("\u{2717} rust-fmt"), "{wake}");
    }

    #[tokio::test]
    async fn a_lane_with_no_row_at_the_head_is_without_a_verdict_not_its_other_trees_green() {
        let (mut f, older, _head) = wake_head_fixture(&["typecheck", "lint"]).await;
        record_as(&mut f, "rust-fmt", &older, true, "job-a", 300).await;

        let wake = wake_agreeing_with_checks(&f).await;

        assert!(
            wake.starts_with(
                "Project checks on this node: none failing; 1 of 3 without a verdict."
            ),
            "{wake}"
        );
        assert!(
            wake.contains("\u{2298} rust-fmt \u{2014} no verdict recorded at this head"),
            "{wake}"
        );
        assert!(wake.contains("\u{2713} passing: lint, typecheck"), "{wake}");
    }

    #[tokio::test]
    async fn a_newer_waves_durability_errors_without_a_plan_leave_the_wake_on_the_recorded_plan() {
        let (mut f, _older, head) = wake_head_fixture(&["typecheck", "lint"]).await;
        record_as(&mut f, "rust-fmt", &head, false, "job-a", 50).await;
        f.db.execute(
            "INSERT INTO turn_end_check_attempts(id,job_id,state,created_at,updated_at)
               VALUES('wave-2','job-a','completed',2,2)",
            (),
        )
        .await
        .unwrap();
        cairn_core::execution::checks_turn_end::record_review_durability_error(
            &f.db,
            "job-a",
            "wave-2",
            cairn_core::execution::checks_turn_end::ReviewDurabilityError {
                member: "rust-fmt".into(),
                step: "observation".into(),
                error: "disk full".into(),
            },
        )
        .await
        .unwrap();

        let wake = wake_agreeing_with_checks(&f).await;

        assert!(
            wake.starts_with("Project checks on this node: 1 of 3 failing."),
            "{wake}"
        );
        assert!(wake.contains("\u{2717} rust-fmt"), "{wake}");
    }
}
