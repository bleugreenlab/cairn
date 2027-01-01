mod refusal_under_default_tests {
    use cairn_common::executor_protocol::CellOutcome;
    use cairn_common::executor_protocol::ExecutorSelector;
    use cairn_core::runs::batches::settlement::*;
    use cairn_fleet::placement_default::PlacementDefault;

    #[test]
    fn a_drained_default_refuses_with_the_drain_and_the_way_out() {
        let default = PlacementDefault::active_for_test(ExecutorSelector {
            os: Some("linux".into()),
            ..ExecutorSelector::default()
        });
        let drained = CellOutcome::Unavailable {
            reason: cairn_common::executor_protocol::CellUnavailableReason::NoMatchingExecutor {
                rejected: Vec::new(),
            },
            diagnostic: "bbs is drained by an operator, so the runner is refusing new work there"
                .into(),
        };
        let text =
            settled_failure_text("r", &drained, None, false, None, &PlacementNotes::default())
                .unwrap();
        let text = refusal_under_default(&drained, Some(&default), text);
        assert!(text.contains("This run could not execute"), "{text}");
        assert!(text.contains("bbs is drained by an operator"), "{text}");

        let ran = CellOutcome::FailedAfterExecution {
            request_id: "r".into(),
            attempt_id: "a".into(),
            diagnostic: "killed".into(),
            started_at_unix_ms: None,
        };
        assert_eq!(refusal_under_default(&ran, Some(&default), "x".into()), "x");
    }
}

mod discard_report_tests {
    use cairn_common::executor_protocol::TrackedModificationEvidence;
    use cairn_core::runs::batches::settlement::{discarded_tracked_work, home_discard_message};

    fn evidence(paths: &[&str], failure: Option<&str>) -> TrackedModificationEvidence {
        TrackedModificationEvidence {
            paths: paths.iter().map(|path| path.to_string()).collect(),
            files_changed: paths.len(),
            lines_added: 1,
            lines_deleted: 0,
            index_restore_failure: failure.map(str::to_string),
        }
    }

    #[test]
    fn a_home_discard_names_what_it_undid_and_what_stayed_staged() {
        let routed = evidence(
            &["tracked.txt", "patched.txt"],
            Some("index restore failed: Unable to create '.git/index.lock': File exists; 2 path(s) may still be staged"),
        );
        let (paths, failures) = discarded_tracked_work([&routed]);
        let message = home_discard_message(&paths, &failures);

        assert!(
            message.starts_with("Discarded (no commit_msg): patched.txt, tracked.txt\n\n"),
            "{message}"
        );
        assert!(
            message.contains("staging was not (index restore failed: Unable to create '.git/index.lock': File exists; 2 path(s) may still be staged)"),
            "{message}"
        );
    }
}

mod withheld_login_tests {
    use cairn_core::authorization::fence::CommandRequestOffer;
    use cairn_core::runs::batches::settlement::{append_withheld_login, WithheldLoginRoute};

    #[test]
    fn withheld_login_ready_offer_names_the_exact_command_and_executor() {
        let tool = &cairn_common::signed_in_tool::GITHUB_CLI;
        let command = "gh auth status --hostname github.com 2>&1; echo gh_exit=$?";
        let offer = cairn_core::operator_requests::fenced_command::offer_for(
            command,
            Some("test-mac"),
            false,
            Ok(()),
            false,
            false,
        );
        let request: serde_json::Value =
            serde_json::from_str(offer.lines().find(|line| line.starts_with('{')).unwrap())
                .unwrap();
        assert_eq!(request["changes"][0]["payload"]["command"], command);
        assert_eq!(request["changes"][0]["payload"]["executor"], "test-mac");
        let mut body = "raw output mentioning fenced_command".to_string();
        append_withheld_login(
            &mut body,
            tool,
            WithheldLoginRoute::RunRequest(CommandRequestOffer {
                ready: true,
                text: offer.clone(),
            }),
        );
        assert_eq!(
            body,
            format!(
                "raw output mentioning fenced_command\n\n{} To run this command as the operator, file the run request below.\n\n{offer}",
                cairn_sandbox::withheld_login_refusal(tool),
            )
        );
    }
}

mod compile_footer_tests {
    use cairn_checks::failure::{compile_failure, StoredCompileEvidence};
    use cairn_common::executor_protocol::CellOutcome;
    use cairn_common::executor_protocol::ProcessBatchItemOutcome;
    use cairn_core::runs::batches::records::*;
    use cairn_core::runs::batches::settlement::*;
    use cairn_core::runs::branch::RunCompileCoordinates;
    use serde_json::json;

    const DIAGNOSTIC: &str = concat!(
        "error[E0308]: mismatched types\n",
        "  --> os/cairn-core/src/lib.rs:1:1\n",
        "   |\n",
        "error: could not compile `cairn-core` (lib) due to 1 previous error\n",
    );

    fn failed_item(body: &str) -> ProcessBatchItemOutcome {
        serde_json::from_value(json!({
            "header": "cargo check", "body": body, "succeeded": false,
            "suspended": false, "exitCode": 101, "startedAtUnixMs": 1,
            "finishedAtUnixMs": 2, "durationMs": 1, "verdictPlatform": "linux",
        }))
        .unwrap()
    }

    fn completed(items: &[ProcessBatchItemOutcome]) -> CellOutcome {
        CellOutcome::Completed {
            request_id: "compile-run".into(),
            attempt_id: "compile-attempt".into(),
            exit_code: if items.iter().all(|item| item.succeeded) {
                Some(0)
            } else {
                Some(101)
            },
            output: serde_json::to_string(items).unwrap(),
            timed_out: false,
            metadata: serde_json::from_value(json!({
                "slotId": "cell", "cellEpoch": 1, "startedAtUnixMs": 1, "finishedAtUnixMs": 2,
            }))
            .unwrap(),
            mutation_delta: None,
            sandbox_denials: Vec::new(),
            tracked_modifications: None,
            node_scratch: None,
        }
    }

    #[tokio::test]
    async fn checkout_settlement_keeps_finished_items_and_unverified_discard_evidence() {
        let root = tempfile::tempdir().unwrap();
        let (orch, _) =
            cairn_core::runs::batches::adopted::parked_cancel_testing::fixture(root.path()).await;
        let mut record = PersistedSettlement::for_test(None, None, None);
        record.verdict_only = true;
        let item = ProcessBatchItemOutcome {
            exit_code: Some(0),
            succeeded: true,
            ..failed_item("finished stdout and stderr")
        };
        let mut outcome = completed(&[item]);
        let baseline =
            testing::settle_routed_result(&orch, "compile-run", &record, 1, outcome.clone()).await;
        let CellOutcome::Completed {
            metadata,
            tracked_modifications,
            ..
        } = &mut outcome
        else {
            unreachable!()
        };
        metadata.checkout_settlement = Some(cairn_common::executor_protocol::CheckoutSettlement {
            cleanup_failure: Some("index.lock exists".into()),
            ..Default::default()
        });
        *tracked_modifications = Some(
            cairn_common::executor_protocol::TrackedModificationEvidence {
                paths: vec!["tracked.txt".into()],
                files_changed: 1,
                lines_added: 1,
                lines_deleted: 0,
                index_restore_failure: None,
            },
        );
        let result = testing::settle_routed_result(&orch, "compile-run", &record, 1, outcome).await;
        assert_eq!(result.items, baseline.items);
        assert_eq!(result.verdict, "checkout settlement failed");
        assert!(
            result.text.contains("finished stdout and stderr"),
            "{}",
            result.text
        );
        assert!(
            result
                .text
                .contains("Checkout cleanup failed: index.lock exists"),
            "{}",
            result.text
        );
        assert!(
            result
                .text
                .contains("checkout cleanup was not verified: tracked.txt"),
            "{}",
            result.text
        );
        assert!(
            !result.text.contains("the mutation was discarded"),
            "{}",
            result.text
        );
    }

    #[tokio::test]
    async fn unreadable_output_keeps_the_checkout_settlement_on_live_and_adopted_results() {
        let root = tempfile::tempdir().unwrap();
        let (orch, _) =
            cairn_core::runs::batches::adopted::parked_cancel_testing::fixture(root.path()).await;
        let mut record = PersistedSettlement::for_test(None, None, None);
        record.verdict_only = true;
        let items = [ProcessBatchItemOutcome {
            exit_code: Some(0),
            succeeded: true,
            ..failed_item("command output")
        }];
        let mut unreadable = completed(&items);
        let CellOutcome::Completed {
            metadata, output, ..
        } = &mut unreadable
        else {
            unreachable!()
        };
        *output = "not json".into();
        metadata.checkout_settlement = Some(cairn_common::executor_protocol::CheckoutSettlement {
            cleanup_failure: Some("index.lock exists".into()),
            ..Default::default()
        });
        let mut readable = unreadable.clone();
        if let CellOutcome::Completed { output, .. } = &mut readable {
            *output = serde_json::to_string(&items).unwrap();
        }
        for outcome in [unreadable, readable] {
            let live =
                testing::settle_routed_result(&orch, "compile-run", &record, 1, outcome.clone())
                    .await;
            let (text, verdict) =
                settle_adopted_result(&orch, "compile-run", &record, 0, outcome, "remote").await;
            assert_eq!(live.verdict, "checkout settlement failed");
            assert_eq!(verdict, live.verdict);
            for text in [&live.text, &text] {
                assert!(
                    text.contains("Checkout cleanup failed: index.lock exists"),
                    "{text}"
                );
            }
        }
    }

    #[test]
    fn only_a_failed_process_with_executor_platform_supplies_compile_evidence() {
        let baseline = failed_item(DIAGNOSTIC);
        assert_eq!(failed_compile_platform(&baseline), Some("linux"));
        for item in [
            ProcessBatchItemOutcome {
                succeeded: true,
                ..baseline.clone()
            },
            ProcessBatchItemOutcome {
                timed_out: true,
                ..baseline.clone()
            },
            ProcessBatchItemOutcome {
                suspended: true,
                ..baseline.clone()
            },
            ProcessBatchItemOutcome {
                exit_code: None,
                ..baseline.clone()
            },
            ProcessBatchItemOutcome {
                exit_code: Some(137),
                ..baseline.clone()
            },
            ProcessBatchItemOutcome {
                verdict_platform: None,
                ..baseline.clone()
            },
        ] {
            assert_eq!(failed_compile_platform(&item), None);
        }
    }

    #[tokio::test]
    async fn routed_compile_footer_survives_adoption_without_changing_the_result() {
        let bin = cairn_core_base::jj::tests::jj_bin().expect("jj is a required test toolchain");
        let root = tempfile::tempdir().unwrap();
        const SOURCE: &str = "src-tauri/os/cairn-core/src/lib.rs";
        const OTHER_SOURCE: &str = "src-tauri/os/cairn-core/src/check_in_risk.rs";
        const HEALTHY: &str = "mod check_in_risk;\npub fn answer() -> i32 { 42 }\n";
        const BROKEN: &str = "mod check_in_risk;\npub fn answer() -> i32 { \"broken\" }\n";
        let repo = root.path().join("repo");
        std::fs::create_dir(&repo).unwrap();
        cairn_core_base::jj::tests::init_project(&repo);
        let git = |args: &[&str]| cairn_core_base::jj::tests::git_stdout(&repo, args);
        for (name, content) in [
            (
                "src-tauri/Cargo.toml",
                "[workspace]\nmembers=['os/cairn-core']\n",
            ),
            (
                "src-tauri/os/cairn-core/Cargo.toml",
                "[package]\nname='cairn-core'\nversion='0.1.0'\n",
            ),
            (SOURCE, BROKEN),
            (OTHER_SOURCE, "pub fn other() -> i32 { 42 }\n"),
        ] {
            let path = repo.join(name);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, content).unwrap();
        }
        let cargo = |format: &str, expected: i32| {
            let output = std::process::Command::new("cargo")
                .current_dir(&repo)
                .env("CARGO_TERM_COLOR", "never")
                .args([
                    "check",
                    "--offline",
                    "--manifest-path",
                    "src-tauri/Cargo.toml",
                    "--target-dir",
                    root.path().join("target").to_str().unwrap(),
                    "--message-format",
                    format,
                ])
                .output()
                .unwrap();
            let stdout = String::from_utf8(output.stdout).unwrap();
            let stderr = String::from_utf8(output.stderr).unwrap();
            assert_eq!(output.status.code(), Some(expected), "{stdout}{stderr}");
            format!("{stdout}{stderr}")
        };
        let human = cargo("human", 101);
        let json_output = cargo("json", 101);
        assert!(human.contains("error[E0308]"));
        git(&["add", "-A"]);
        git(&["commit", "-m", "compiler regression"]);
        let base = git(&["rev-parse", "HEAD"]).trim().to_owned();
        let before_break = git(&["rev-parse", "HEAD^"]).trim().to_owned();
        let (orch, db) =
            cairn_core::runs::batches::adopted::parked_cancel_testing::fixture(root.path()).await;
        let jj = cairn_core_base::jj::environment(&bin, &orch.config_dir);
        let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &repo);
        cairn_core_base::jj::ensure_project_store(&jj, &store, &repo).unwrap();
        db.execute(
            "UPDATE projects SET repo_path=?1,default_branch='main' WHERE id='p'",
            (repo.to_string_lossy().into_owned(),),
        )
        .await
        .unwrap();
        let failure = compile_failure(&human, |path| Some(path.into())).unwrap();
        let evidence = serde_json::to_string(&StoredCompileEvidence::Failed {
            fingerprint: Some(failure.fingerprint),
            command: "cargo check --manifest-path src-tauri/Cargo.toml -p cairn-core".into(),
            cargo_packages: Default::default(),
            targets: failure.targets,
            diagnostics: Vec::new(),
            diagnostics_omitted: 0,
        })
        .unwrap();
        db.execute(
            "INSERT INTO check_result_observations
                (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
                exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,
                duration_ms,cadence,output_tail,verdict_platform,compile_diagnostic_json)
             VALUES('compile-observation','p',?1,'tree','rust-tests','input','env',101,'failed',
                1,1,1,1,?2,5,'main','','linux',?3)",
            cairn_db::turso::params![
                base.as_str(),
                chrono::Utc::now().timestamp_millis(),
                evidence
            ],
        )
        .await
        .unwrap();
        db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
             VALUES('compile-incident','p',19,'Compiler regression','active','active','none',1,1),
                   ('compile-fix','p',20,'Fix the regression','active','active','none',1,1);
             INSERT INTO main_incidents(project_id,fingerprint,generation,identity,signature,class,issue_id,created_at)
             VALUES('p','e0308',1,'rust-tests','E0308','lane','compile-incident',1);
             INSERT INTO main_incident_evidence
                (project_id,fingerprint,event_key,draft_json,body,observation_id,author_principal_json,
                 appearance_snapshot_json,created_at,issue_id,issue_uri,generation,comment_id,filed_at)
             VALUES('p','e0308','observation:compile-observation','{}','regression','compile-observation',
                 '{}','{}',1,'compile-incident','cairn://p/prj/19',1,'comment',1);
             INSERT INTO main_incident_fixes(id,project_id,incident_issue_id,fix_issue_id,stamped_by_json,stamped_at)
             VALUES('compile-link','p','compile-incident','compile-fix','{}',1);",
        )
        .await
        .unwrap();

        let orientation = |line: Option<&str>| {
            cairn_core::internal::orchestrator::session::build_orientation_block(
                "cairn://p/prj/1/1/builder",
                Some("prj"),
                None,
                Some("main"),
                None,
                None,
                None,
                line,
                None,
            )
        };
        let launch = cairn_core::execution::checks_base_compile::launch_advisory(
            &orch, &db, "p", "main", &base, &base,
        )
        .await
        .unwrap()
        .launch_line();
        assert_eq!(
            orientation(Some(&launch)),
            orientation(None).replace(
                "- Base branch: `main`\n",
                &format!("- Base branch: `main`\n- {launch}\n")
            ),
        );
        assert_eq!(launch, format!("Active main compile incident cairn://p/prj/19: `{SOURCE}:2` (E0308, observed on linux). Fix: cairn://p/prj/20."));
        assert!(cairn_core::execution::checks_base_compile::launch_advisory(
            &orch,
            &db,
            "p",
            "unrelated",
            &base,
            &base
        )
        .await
        .is_none());

        std::fs::write(repo.join(SOURCE), HEALTHY).unwrap();
        std::fs::write(
            repo.join(OTHER_SOURCE),
            "pub fn other() -> i32 { \"unrelated\" }\n",
        )
        .unwrap();
        let unrelated = cargo("human", 101);
        assert!(unrelated.contains("check_in_risk.rs"));
        std::fs::write(repo.join(OTHER_SOURCE), "pub fn other() -> i32 { 42 }\n").unwrap();
        let healthy = cargo("human", 0);
        let outcome = completed(&[
            failed_item(&human),
            failed_item(&json_output),
            failed_item(&unrelated),
        ]);
        let mut record = PersistedSettlement::for_test(None, None, None);
        record.verdict_only = true;
        let roundtrip = |record: &PersistedSettlement| {
            serde_json::from_str::<PersistedSettlement>(&serde_json::to_string(record).unwrap())
                .unwrap()
        };
        let old = roundtrip(&record);
        let settle = |record: PersistedSettlement, outcome: CellOutcome| {
            let orch = &orch;
            async move { testing::settle_routed_result(orch, "compile-run", &record, 3, outcome).await }
        };
        let baseline = settle(old.clone(), outcome.clone()).await;
        assert!(!baseline.text.contains("cairn://p/prj/19"));
        record.compile_coordinates = Some(RunCompileCoordinates {
            project: "p".into(),
            base_ref: "main".into(),
            base: base.clone(),
            head: base.clone(),
        });
        assert_eq!(
            settle(record.clone(), outcome.clone()).await.text,
            baseline.text,
            "provisional coordinates do not authorize an advisory"
        );
        record.compile_attempt = Some("other-attempt".into());
        assert_eq!(
            settle(record.clone(), outcome.clone()).await.text,
            baseline.text
        );
        record.compile_attempt = Some("compile-attempt".into());
        let attributed = settle(record.clone(), outcome.clone()).await;
        let footer = "\n\nMatches active main compile incident cairn://p/prj/19: `src-tauri/os/cairn-core/src/lib.rs:2` (E0308). Fix: cairn://p/prj/20.";
        assert_eq!(attributed.text, format!("{}{footer}", baseline.text));
        assert_eq!(attributed.items, baseline.items);
        assert_eq!(attributed.verdict, baseline.verdict);
        assert!(attributed.text.contains("check_in_risk.rs"));

        record.detached = true;
        let detached = settle(roundtrip(&record), outcome.clone()).await;
        assert_eq!(detached.text, attributed.text);
        let adopt = |record: PersistedSettlement, outcome: CellOutcome| {
            let orch = &orch;
            async move {
                settle_adopted_result(orch, "compile-run", &record, 0, outcome, "remote").await
            }
        };
        let (prior_text, prior_verdict) = adopt(old.clone(), outcome.clone()).await;
        let (adopted_text, adopted_verdict) = adopt(roundtrip(&record), outcome.clone()).await;
        assert_eq!(adopted_text, format!("{prior_text}{footer}"));
        assert_eq!(adopted_verdict, prior_verdict);

        let json_only = completed(&[failed_item(&json_output)]);
        let without_advisory = settle(old.clone(), json_only.clone()).await;
        let with_advisory = settle(record.clone(), json_only).await;
        assert_eq!(
            with_advisory.text,
            format!("{}{footer}", without_advisory.text)
        );
        assert_eq!(with_advisory.items, without_advisory.items);

        let unrelated_only = completed(&[failed_item(&unrelated)]);
        assert_eq!(
            settle(record.clone(), unrelated_only.clone()).await.text,
            settle(old.clone(), unrelated_only).await.text,
        );
        let success = completed(&[ProcessBatchItemOutcome {
            succeeded: true,
            exit_code: Some(0),
            ..failed_item(&healthy)
        }]);
        assert_eq!(
            settle(record.clone(), success.clone()).await.text,
            settle(old.clone(), success).await.text,
        );
        let repaired = record.clone();
        let coordinates = record.compile_coordinates.as_mut().unwrap();
        coordinates.base = before_break.clone();
        coordinates.head = before_break;
        assert_eq!(settle(record, outcome.clone()).await.text, baseline.text);

        git(&["add", SOURCE]);
        git(&["commit", "-m", "Repair the default branch"]);
        let repair = git(&["rev-parse", "HEAD"]).trim().to_owned();
        cairn_core_base::jj::ensure_project_store(&jj, &store, &repo).unwrap();
        for (base, head) in [(&base, &base), (&repair, &repair)] {
            let advisory = cairn_core::execution::checks_base_compile::launch_advisory(
                &orch, &db, "p", "main", base, head,
            )
            .await
            .map(|notice| notice.launch_line());
            assert_eq!(orientation(advisory.as_deref()), orientation(None));
        }
        let settled = settle(repaired, outcome).await;
        assert_eq!(settled.text, baseline.text);
        assert_eq!(settled.items, baseline.items);
    }
}

mod failure_contract_tests {
    use cairn_common::executor_protocol::CellOutcome;
    use cairn_core::runs::batches::records::envelope_reports_run_failure;
    use cairn_core::runs::batches::records::*;
    use cairn_core::runs::batches::settlement::*;
    use cairn_core::runs::batches::types::ItemOutcome;

    fn every_failure_variant() -> Vec<RunFailure> {
        match &RunFailure::Cancelled(None) {
            RunFailure::NotExecuted(_)
            | RunFailure::Unaccounted(_)
            | RunFailure::DispatchedWithoutResult(_)
            | RunFailure::NotPublished(_)
            | RunFailure::LandingUnknown(_)
            | RunFailure::Cancelled(_)
            | RunFailure::LostToRestart { .. }
            | RunFailure::LostWithProcess { .. }
            | RunFailure::Unreadable(_) => {}
        }
        vec![
            RunFailure::NotExecuted("its environment could not be reached (timeout).".to_string()),
            RunFailure::Unaccounted("its batch did not run to completion (panic).".to_string()),
            RunFailure::DispatchedWithoutResult(BatchWithoutResult {
                grant: specimen_grant(Some(2)),
                detail: SPECIMEN_SILENCE.to_string(),
                commits: true,
            }),
            RunFailure::DispatchedWithoutResult(BatchWithoutResult {
                grant: specimen_grant(None),
                detail: "cache checkpoint callback: runner refused.".to_string(),
                commits: false,
            }),
            RunFailure::NotPublished("disk full.".to_string()),
            RunFailure::LandingUnknown("its branch could not be read.".to_string()),
            RunFailure::Unreadable(UnreadableResult {
                error: "eof".to_string(),
                commit: None,
            }),
            RunFailure::Unreadable(UnreadableResult {
                error: "eof".to_string(),
                commit: Some(CommitLanding::NotLanded),
            }),
            RunFailure::Cancelled(None),
            RunFailure::Cancelled(Some("it exceeded the 6-hour ceiling for a single `run` batch and was killed. A process meant to keep running belongs in a terminal: `write cairn:~/terminal/<slug>`.".to_string())),
            RunFailure::LostToRestart { commits: true },
            RunFailure::LostToRestart { commits: false },
            RunFailure::LostWithProcess {
                commits: true,
                opening: "The agent process serving this call ended (it crashed) before its result reached you.".to_string(),
            },
        ]
    }

    #[test]
    fn every_composed_failure_is_classified_as_a_failure() {
        for failure in every_failure_variant() {
            let text = failure.text();
            assert!(
                envelope_reports_run_failure(&text),
                "unclassified failure envelope: {text}"
            );
        }
        assert!(!envelope_reports_run_failure(
            "=== bun test ===\n12 passed\nExit code: 0"
        ));
        assert!(!envelope_reports_run_failure(
            "Note: this checkout is not yours to commit to, so the commands ran but nothing was committed."
        ));
    }

    #[test]
    fn no_site_composes_a_failure_opening_of_its_own() {
        let production = include_str!("../../../src/runs/batches/settlement.rs");
        for identifier in [
            "RUN_NOT_EXECUTED",
            "RUN_OUTCOME_UNKNOWN",
            "RUN_NOT_PUBLISHED",
            "RUN_CANCELLED",
        ] {
            let expected = match identifier {
                "RUN_OUTCOME_UNKNOWN" => 6,
                _ => 3,
            };
            assert_eq!(
                production.matches(identifier).count(),
                expected,
                "{identifier} is used outside RunFailure::text; compose failures through RunFailure \
                 so action runs still classify them as failures"
            );
        }
    }

    const SPECIMEN_GRANTED_AT: u64 = 1_752_381_600_000;

    fn specimen_grant(
        connection_drops: Option<usize>,
    ) -> cairn_fleet::execution_lifetime::GrantWithoutResult {
        cairn_fleet::execution_lifetime::GrantWithoutResult {
            executor_name: "bgsrv-ub".to_string(),
            granted_at_unix_ms: SPECIMEN_GRANTED_AT,
            connection_drops,
        }
    }

    const SPECIMEN_SILENCE: &str = "bgsrv-ub gave no account of request r attempt a for 10m00s: when the runner stopped waiting, the machine was not connected, and the last time it accounted for the attempt, it listed it as running a command.";

    #[test]
    fn a_refusal_from_the_granted_machine_is_quoted_not_believed() {
        let clock = cairn_core::internal::clock::HostClock::fixed("America/Los_Angeles");
        let text = BatchWithoutResult {
            grant: specimen_grant(None),
            detail: "cache checkpoint callback: runner refused".to_string(),
            commits: false,
        }
        .describe(&clock, SPECIMEN_GRANTED_AT);
        assert!(
            text.contains("What ended the wait: cache checkpoint callback: runner refused."),
            "{text}"
        );
    }

    fn storage_failure() -> CellOutcome {
        CellOutcome::StorageFailure {
            request_id: "r".into(),
            attempt_id: "a".into(),
            stage: cairn_common::executor_protocol::StorageFailureStage::CommandSeal,
            kind: cairn_common::executor_protocol::StorageFailureKind::NoSpace,
            diagnostic: "sealing the command's changes ran out of space".into(),
            slot_retired: false,
            evidence: None,
        }
    }

    #[test]
    fn confirmed_refusals_after_grant_are_not_run() {
        use cairn_common::executor_protocol::{CellUnavailableReason, HeldScratchFailure};

        let blocker = "read cairn://requests/630 to check when the approved command finishes";
        let scratch_diagnostic = format!("could not prepare the node scratch: {blocker}");
        for (reason, diagnostic, retry) in [
            (
                CellUnavailableReason::HeldScratchInput {
                    failure: HeldScratchFailure::InUse,
                    blockers: vec![blocker.into()],
                },
                scratch_diagnostic.as_str(),
                "It is safe to run it again.",
            ),
            (
                CellUnavailableReason::Preparation,
                "project setup exited with code 1",
                "It is safe to run it again once the preparation problem is resolved.",
            ),
            (
                CellUnavailableReason::PreparationCommandNotFound {
                    command: "setup-project".into(),
                    program: "setup-project".into(),
                    exit_code: 127,
                },
                "project setup program setup-project was not found",
                "It is safe to run it again once the preparation problem is resolved.",
            ),
        ] {
            let outcome = CellOutcome::Unavailable {
                reason,
                diagnostic: diagnostic.into(),
            };
            assert_confirmed_not_run(outcome, diagnostic, retry);
        }
    }

    fn assert_confirmed_not_run(outcome: CellOutcome, diagnostic: &str, retry: &str) {
        use cairn_common::read::{RunBatchEnvelope, RunItemEnd};

        for commits in [false, true] {
            let failure =
                failure_without_result("r", &outcome, Some(specimen_grant(None)), commits, None)
                    .unwrap();
            let settled = SettledRunBatch::failure(failure.text(), failure.status());
            assert_eq!(settled.verdict, "it could not execute");
            let envelope: RunBatchEnvelope =
                serde_json::from_str(&settled_envelope(settled)).unwrap();
            assert!(envelope.is_error());
            assert_eq!(envelope.batch.unwrap().ended, RunItemEnd::NotRun);
            assert!(envelope.text.starts_with(RUN_NOT_EXECUTED));
            assert!(envelope.text.contains("No commands ran"));
            assert!(envelope.text.contains(diagnostic));
            assert!(envelope.text.contains(retry));
            assert_eq!(envelope.text.contains("Nothing was committed"), commits);
        }
    }

    #[test]
    fn legacy_preparation_wire_report_still_proves_no_batch_item_started() {
        let diagnostic = "could not prepare the node scratch: node scratch is in use";
        let legacy: CellOutcome = serde_json::from_value(serde_json::json!({
            "status": "unavailable",
            "reason": "preparation",
            "diagnostic": diagnostic
        }))
        .unwrap();
        assert_confirmed_not_run(
            legacy,
            diagnostic,
            "It is safe to run it again once the preparation problem is resolved.",
        );
    }

    #[test]
    fn ambiguous_outcomes_without_a_result_keep_the_grant_account() {
        use cairn_common::executor_protocol::{CellUnavailableReason, ClaimedAttemptAccount};
        use cairn_common::read::RunItemEnd;

        let lost = CellOutcome::Unavailable {
            reason: CellUnavailableReason::ClaimedAttemptSilent {
                executor_name: "bgsrv-ub".into(),
                quiet_ms: 600_000,
                last_progress: Some(ClaimedAttemptAccount::Executing),
                final_account: ClaimedAttemptAccount::LinkDown,
            },
            diagnostic: SPECIMEN_SILENCE.into(),
        };
        let spawn = CellOutcome::Unavailable {
            reason: cairn_common::executor_protocol::CellUnavailableReason::Spawn,
            diagnostic: "cache checkpoint callback: runner refused".into(),
        };
        for outcome in [storage_failure(), spawn, lost] {
            let failure =
                failure_without_result("r", &outcome, Some(specimen_grant(None)), false, None)
                    .expect("an outcome without a result is a failure");
            let text = failure.text();
            assert!(text.starts_with(RUN_OUTCOME_UNKNOWN), "{outcome:?}: {text}");
            assert!(!text.contains("It is safe to run it again"), "{text}");
            assert_eq!(failure.status().ended, RunItemEnd::Lost);
        }
    }

    #[test]
    fn a_refusal_says_nothing_ran_only_when_no_machine_was_left_holding_the_batch() {
        let refused = unexecuted_failure(
            "cairn:~/batches/3",
            "no executor matches.".into(),
            None,
            false,
        )
        .text();
        assert!(refused.starts_with(RUN_NOT_EXECUTED), "{refused}");
        assert!(refused.contains("No commands ran"), "{refused}");
        assert!(refused.contains("`cairn:~/batches/3`"), "{refused}");

        let lost = unexecuted_failure(
            "cairn:~/batches/3",
            "executor did not return request r attempt a.".into(),
            Some(specimen_grant(None)),
            false,
        )
        .text();
        assert!(lost.starts_with(RUN_OUTCOME_UNKNOWN), "{lost}");
        assert!(lost.contains("**bgsrv-ub**"), "{lost}");
        assert!(lost.contains("`cairn:~/batches/3`"), "{lost}");
        assert!(!lost.contains("No commands ran"), "{lost}");
        assert!(envelope_reports_run_failure(&lost), "{lost}");
    }
    #[test]
    fn a_suspended_item_controls_the_whole_batch_before_ordinary_tail_results() {
        let ordinary = ItemOutcome::failed("first".to_string(), "ordinary failure");
        let suspended = ItemOutcome {
            header: "permission".to_string(),
            body: "executor transport text must not escape".to_string(),
            succeeded: false,
            exit_code: None,
            ended: cairn_common::read::RunItemEnd::Exited,
            suspended: true,
            images: Vec::new(),
            tracked_modifications: None,
            data: None,
            whole: false,
        };
        let tail = ItemOutcome::failed("tail".to_string(), "later failure");

        assert!(batch_is_suspended(&[ordinary, suspended, tail]));
    }

    #[test]
    fn the_rebuild_note_names_the_cause_and_the_processes_lost() {
        let silent = cairn_fleet::residency_store::EnvironmentEviction {
            executor: "bbs".into(),
            cause: cairn_fleet::residency_store::EvictionCause::Silent {
                silent_ms: 303_000,
                generation: 1,
            },
            lost_processes: vec!["terminal `dev`".into()],
        };
        let note = environment_rebuild_text(&silent);
        assert!(
            note.contains("and terminal `dev` did not survive"),
            "{note}"
        );
    }

    #[test]
    fn a_batch_placed_on_a_drained_home_says_so_on_every_outcome() {
        let sentence = "**fedora** is draining, and this batch was placed there because terminal `dev` holds this job's environment there.";
        let notes = PlacementNotes {
            ran_on: Some("Ran on **fedora** (linux).".into()),
            drained_home: Some(sentence.into()),
            ..PlacementNotes::default()
        };
        let unavailable = settled_failure_text(
            "r",
            &CellOutcome::Unavailable {
                reason: cairn_common::executor_protocol::CellUnavailableReason::Preparation,
                diagnostic: "could not materialize commit 276e9702".into(),
            },
            None,
            false,
            None,
            &notes,
        )
        .expect("a failure has text");
        assert!(unavailable.contains(sentence), "{unavailable}");
        assert!(!unavailable.contains("Ran on"), "{unavailable}");
    }

    #[test]
    fn only_a_failure_or_a_named_machine_puts_the_host_in_the_headline() {
        let calm = PlacementNotes {
            ran_on: Some("Ran on **bgsrv-ub** (linux). Took 12s.".into()),
            ran_on_platform: Some("linux \u{b7} 12s.".into()),
            ..PlacementNotes::default()
        };
        assert_eq!(headline(&calm, true), Some("linux \u{b7} 12s."));
        assert_eq!(
            headline(&calm, false),
            Some("Ran on **bgsrv-ub** (linux). Took 12s.")
        );
        let named = PlacementNotes {
            ran_on_platform: None,
            ..calm.clone()
        };
        assert_eq!(
            headline(&named, true),
            Some("Ran on **bgsrv-ub** (linux). Took 12s.")
        );
        assert_eq!(headline(&PlacementNotes::default(), true), None);
    }

    #[test]
    fn only_an_executed_outcome_names_the_machine_it_ran_on() {
        let notes = PlacementNotes {
            ran_on: Some("Ran on **bgsrv-ub** (linux).".into()),
            ran_on_platform: Some("linux.".into()),
            ..PlacementNotes::default()
        };
        let failed = settled_failure_text(
            "r",
            &CellOutcome::FailedAfterExecution {
                request_id: "r".into(),
                attempt_id: "a".into(),
                diagnostic: "executor process was killed".into(),
                started_at_unix_ms: None,
            },
            None,
            false,
            None,
            &notes,
        )
        .unwrap();
        assert!(failed.contains("Ran on **bgsrv-ub** (linux)."), "{failed}");
        let refused = settled_failure_text(
            "r",
            &CellOutcome::Unavailable {
                reason:
                    cairn_common::executor_protocol::CellUnavailableReason::NoMatchingExecutor {
                        rejected: Vec::new(),
                    },
                diagnostic: "no executor named fedora is enrolled".into(),
            },
            None,
            false,
            None,
            &notes,
        )
        .unwrap();
        assert!(!refused.contains("Ran on"), "{refused}");
    }
}
