use crate::handoff_fixture::{
    disposition, fixture_with, settle_all, Fixture, AGENT_BRANCH, BASE_RELATIVE_CONTRACT, HOME,
};
use cairn_core::execution::checks::handoff::{arm_on_pr_artifact, short, Armed};
use cairn_core::execution::checks::requests;
use cairn_core::execution::checks::requests::testing::{commit, passed_batch};
use cairn_core::execution::checks::requests::{load_request, CheckRequestAnswer, FiledRequest};
use cairn_core::execution::gates::vocabulary::{
    CheckVerdictFact, GateContext, GateFact as _, GateOutcome,
};
use cairn_core::internal::fleet::{
    CoreFleetExt as _, DispatchFleetExt as _, ListenerFleetExt as _,
};
use cairn_core_base::storage::RowExt as _;
use std::collections::HashMap;
use std::sync::Arc;

#[test]
#[serial_test::serial(jj)]
fn base_relative_lanes_answer_the_head_their_node_judged_when_stacked_or_landed() {
    use cairn_common::executor_protocol::ExecutorMessage;
    use cairn_core_base::jj::testing::git;
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    cairn_core::stack_headroom::within_budget("base-relative handoff lanes", move || async move {
        for (stacked, own_files) in [(true, "a/z"), (false, "a/x\nb/y")] {
            let f = fixture_with(&bin, BASE_RELATIVE_CONTRACT).await;
            let (target, base, judged) = if stacked {
                git(&f.repo, &["branch", "agent/parent", &f.agent]);
                git(&f.repo, &["checkout", "-q", AGENT_BRANCH]);
                let child = commit(&f.repo, &[("a/z", "1")], "child work");
                git(&f.repo, &["checkout", "-q", "main"]);
                ("agent/parent", f.agent.clone(), child)
            } else {
                git(&f.repo, &["update-ref", "refs/heads/main", &f.agent]);
                ("main", f.main.clone(), f.agent.clone())
            };
            f.import();
            f.local
                .execute("UPDATE jobs SET base_branch=?1 WHERE id='j'", (target,))
                .await
                .unwrap();
            f.local
            .execute(
                "INSERT INTO branch_advance_acceptances(id,project_id,store_path,branch,head_before,head_after,base_branch,base_commit,captured_operation,dropped_commits_json,inherited_drops_json,status,created_at)
                   VALUES('carry-1','p','store',?1,'earlier',?2,?4,?3,'op','[]','[]','accepted',1)",
                (AGENT_BRANCH, judged.clone(), base, target),
            )
            .await
            .unwrap();

            let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
            let generation = f
                .orch
                .fleet
                .attach_executor_with_toolchains(sender, &["bun"]);
            f.orch.fleet.announce_room_for_test(
                cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
                generation,
            );
            let fleet = f.orch.fleet.clone();
            let shipped = Arc::new(std::sync::Mutex::new(Vec::new()));
            let received = shipped.clone();
            let executor = cairn_common::task::spawn(async move {
                while let Some(message) = machine.recv().await {
                    match message {
                        ExecutorMessage::Offer { entry_id, .. } => {
                            fleet.handle_executor_message(
                                cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
                                generation,
                                ExecutorMessage::Claim { entry_id },
                            );
                        }
                        ExecutorMessage::Granted {
                            request,
                            batch: Some(batch),
                            ..
                        } => {
                            received.lock().unwrap().push(
                                batch
                                    .files
                                    .iter()
                                    .find(|file| file.env == "CAIRN_CHECK_CHANGED_FILES")
                                    .map(|file| file.contents.clone()),
                            );
                            let outcome =
                                passed_batch(&request, &batch.items[0].header, generation);
                            fleet.handle_executor_message(
                                cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
                                generation,
                                ExecutorMessage::Result {
                                    request_id: request.request_id.clone(),
                                    attempt_id: request.attempt_id.clone(),
                                    outcome,
                                },
                            );
                        }
                        _ => {}
                    }
                }
            });

            let Armed::Wave {
                head, filed, owed, ..
            } = arm_on_pr_artifact(&f.orch, "j").await.unwrap()
            else {
                panic!("the PR artifact arms a handoff wave");
            };
            assert_eq!(head, judged);
            let suites = |requests: &[FiledRequest]| {
                requests
                    .iter()
                    .map(|request| request.suite.clone())
                    .collect::<Vec<_>>()
            };
            assert_eq!(suites(&filed), vec!["heavy"]);
            assert_eq!(
                suites(&owed),
                vec!["fmt"],
                "the write lane is owed at handoff"
            );
            let requests: Vec<&FiledRequest> = filed.iter().chain(&owed).collect();
            let ids: Vec<String> = requests.iter().map(|request| request.id.clone()).collect();
            settle_all(&f.local, &ids).await;

            f.orch
                .invalidate_node_check_status("j", "test-base-relative-lanes-settled");
            let statuses = cairn_core::execution::checks_status::node_check_statuses_at_head(
                &f.orch, "j", &head,
            )
            .await
            .unwrap();
            for request in &requests {
                let row = load_request(&f.local, "p", &request.id)
                    .await
                    .unwrap()
                    .unwrap();
                let Some(CheckRequestAnswer::Complete { result }) =
                    CheckRequestAnswer::of_settled(&row)
                else {
                    panic!("{} settled without a verdict: {row:?}", request.suite);
                };
                assert!(result.passed && result.no_verdict.is_none(), "{row:?}");
                let lane = statuses
                    .iter()
                    .find(|status| status.name == request.suite)
                    .unwrap();
                assert_eq!(
                    lane.state,
                    cairn_checks::status::lane::NodeCheckState::Passed,
                    "{} at {}: the request keyed {} ({lane:?})",
                    request.suite,
                    short(&head),
                    result.input_hash,
                );
            }

            let snapshot = cairn_pr::lane_snapshot::lane_snapshot_for_test(
                &f.orch, &f.local, "j", &head, &head,
            )
            .await;
            assert_eq!(snapshot["unverified"], serde_json::json!([]), "{snapshot}");
            let fmt = snapshot["systematicChecks"]
                .as_array()
                .unwrap()
                .iter()
                .find(|lane| lane["name"] == "fmt")
                .unwrap();
            assert_eq!(fmt["state"], "passed", "{snapshot}");
            assert_eq!(
                *shipped.lock().unwrap(),
                vec![Some(own_files.to_string()); 2],
                "each lane is sent the branch's own files"
            );
            executor.abort();
        }
    });
}

#[test]
#[serial_test::serial(jj)]
fn related_rust_request_answers_the_branch_head_and_review_lane() {
    related_wave_fixture(true, RUST_TESTS_LANE);
}

#[test]
#[serial_test::serial(jj)]
fn related_rust_lint_request_answers_the_branch_head_and_review_lane() {
    related_wave_fixture(true, RUST_LINT_LANE);
}

#[test]
#[serial_test::serial(jj)]
fn related_rust_lint_request_answers_the_branch_head_over_an_inherited_finding() {
    related_wave_fixture(
        true,
        RelatedLane {
            inherited_finding: Some("clippy|clippy::fixture|a/x|inherited from the base"),
            ..RUST_LINT_LANE
        },
    );
}

#[test]
#[serial_test::serial(jj)]
fn related_frontend_request_answers_the_branch_head_and_review_lane() {
    related_wave_fixture(
        true,
        RelatedLane {
            suite: "frontend-tests",
            definition: "command: bun run test:frontend:scoped
    fullCommand: bun run test:frontend
    baseRelative: true",
            executed: "bun run test:frontend:scoped",
            full_command: None,
            parser: "vitest",
            parsed_selection: "filtered",
            names_selection: true,
            inherited_finding: None,
        },
    );
}

#[test]
#[serial_test::serial(jj)]
fn related_rust_review_observation_answers_the_settled_branch_head() {
    related_wave_fixture(false, RUST_TESTS_LANE);
}

#[test]
#[serial_test::serial(jj)]
fn related_rust_review_observation_answers_a_check_verdict_gate() {
    related_wave_fixture(
        false,
        RelatedLane {
            parsed_selection: "full",
            ..RUST_TESTS_LANE
        },
    );
}

#[derive(Clone, Copy)]
struct RelatedLane {
    suite: &'static str,
    definition: &'static str,
    executed: &'static str,
    full_command: Option<&'static str>,
    parser: &'static str,
    parsed_selection: &'static str,
    names_selection: bool,
    inherited_finding: Option<&'static str>,
}

const RUST_LINT_LANE: RelatedLane = RelatedLane {
    suite: "rust-lint",
    definition: "command: bun run check:rust
    fullCommand: CAIRN_CHECK_RAW=1 bun run check:rust",
    executed: "bun run check:rust",
    full_command: Some("CAIRN_CHECK_RAW=1"),
    parser: "rust-lint",
    parsed_selection: "unknown",
    names_selection: false,
    inherited_finding: None,
};

const RUST_TESTS_LANE: RelatedLane = RelatedLane {
    suite: "rust-tests",
    definition: "command: bun run test:rust {changedFiles}",
    executed: "bun run test:rust a/x",
    full_command: None,
    parser: "nextest",
    parsed_selection: "filtered",
    names_selection: true,
    inherited_finding: None,
};

fn related_wave_fixture(manual_first: bool, lane: RelatedLane) {
    use cairn_checks::run::batch::CheckConsumer;
    use cairn_common::wire_vocabulary::CellPriority;
    use cairn_core::execution::checks::manual::{
        classify_manual_check_revision, resolve_manual_check_contract_snapshot,
    };
    use cairn_core::execution::checks_turn_end::TURN_END_EFFECTIVE_ENV;
    use cairn_fleet::check_declaration::RequestedSelection;

    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    cairn_core::stack_headroom::within_budget("related check request", move || async move {
        let RelatedLane {
            suite,
            definition,
            parsed_selection,
            ..
        } = lane;
        let f = fixture_with(
            &bin,
            &format!(
                "checks:
  {suite}:
    {definition}
    executor: {{requiredToolchains: [bun]}}
    when: review
    policy: gate
    impact: [a/**]
"
            ),
        )
        .await;
        let head = &f.agent;
        let revision = classify_manual_check_revision(&f.orch, "j", head)
            .await
            .unwrap();
        let contract = resolve_manual_check_contract_snapshot(
            &f.orch,
            "j",
            suite,
            revision,
            None,
            None,
            RequestedSelection::Related,
        )
        .await
        .unwrap();
        assert_eq!(contract.change.base, f.main);
        assert_eq!(contract.plan.command, lane.executed);
        assert_eq!(
            contract.related.as_ref().map(|related| related.files),
            lane.names_selection.then_some(1)
        );
        use cairn_checks::selection::{
            effective_verdict_environment_hash, plan_checks, turn_end_plans,
        };
        use cairn_core::execution::checks_turn_end::turn_end_input_hashes;
        use cairn_core::execution::inputs::{ResolvedInputs, TreeBlobs, TreeSnapshot};

        let runtime = cairn_checkenv::expected_toolchain_identity_in(&f.repo);
        let change = &contract.change;
        let entries =
            cairn_core_base::jj::tree_entries(&change.jj, &change.repository, head).unwrap();
        let blobs = TreeBlobs {
            jj: &change.jj,
            repository: &change.repository,
        };
        let checks = HashMap::from([(suite.to_string(), contract.configured_check.clone())]);
        let inputs = ResolvedInputs::resolve(
            &checks,
            &HashMap::new(),
            &TreeSnapshot::new(Some(&entries), &blobs),
        );
        let plans = turn_end_plans(
            plan_checks(&checks, &inputs, &change.changed, &runtime),
            &checks,
        );
        let hashes = turn_end_input_hashes(
            &checks,
            &plans,
            &inputs,
            Some(&entries),
            &contract.context.tree_hash,
            change.basis(),
        );
        let candidate: Vec<_> = plans
            .into_iter()
            .map(|plan| {
                let key = hashes[&plan.name].clone();
                (plan, key)
            })
            .collect();
        let [(review_plan, review_key)] = candidate.as_slice() else {
            panic!("expected one review candidate");
        };
        assert_eq!(review_key, &contract.context.input_hash);
        let review_environment =
            effective_verdict_environment_hash(review_plan, TURN_END_EFFECTIVE_ENV);
        let mut lint_findings = serde_json::json!({"tree": []});
        if let Some(finding) = lane.inherited_finding {
            let base = change
                .base_findings
                .as_ref()
                .and_then(|baselines| baselines.for_check(suite))
                .unwrap();
            land_base_finding(&f, suite, base, finding).await;
            lint_findings = serde_json::json!({
                "tree": [finding],
                "baseline": {
                    "base": base.base, "commit": base.commit, "tree": base.tree,
                    "inputHash": base.input_hash, "inherited": 1, "resolved": 0
                }
            });
        }
        f.orch.turn_end_tails.set_inline(true);
        let artifact = if lane.parser == "rust-lint" {
            serde_json::json!({
                "schemaVersion": 1, "parser": lane.parser, "complete": true,
                "selection": parsed_selection, "undeclaredSkips": 0,
                "tests": [], "failures": [], "report": "ok",
                "lintFindings": lint_findings
            })
        } else {
            passing_tests(lane.parser, parsed_selection)
        };
        let (submitted, executor) = answer_every_lane(&f, runtime, artifact);
        if !manual_first {
            run_related_review_wave(&f, suite, review_key).await;
            assert_eq!(submitted.lock().unwrap().len(), 1);
            let (recorded_key, recorded_environment, reusable) = f
                .local
                .query_one(
                    "SELECT input_hash, verdict_environment_hash, reusable
                     FROM check_result_observations WHERE commit_sha=?1 AND check_name=?2
                       AND cadence='review'",
                    (head.clone(), suite.to_owned()),
                    |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?)),
                )
                .await
                .unwrap();
            assert_eq!(&recorded_key, review_key);
            assert_eq!(recorded_environment, review_environment);
            assert_eq!(reusable, 1);
            assert_related_head_passes(&f, suite, &recorded_key).await;
            let template_key = turn_end_input_hashes(
                &checks,
                &[],
                &inputs,
                Some(&entries),
                &contract.context.tree_hash,
                change.basis(),
            )
            .remove(suite)
            .unwrap();
            assert_gate_reads_related_and_template_keys(
                &f,
                &recorded_key,
                &template_key,
                parsed_selection == "full",
            )
            .await;
            executor.abort();
            return;
        }
        let filed = requests::file_check_request(
            &f.orch,
            requests::CheckRequestSpec {
                consumer: CheckConsumer::Requested,
                cadence: None,
                priority: CellPriority::ReviewCheck,
                project_id: "p".into(),
                project_key: "proj".into(),
                suite: suite.into(),
                revision: Some(head.clone()),
                subject_job_id: "j".into(),
                placement: None,
                retry: false,
                requester_ref: HOME.into(),
                requester_job_id: Some("j".into()),
                selection: RequestedSelection::Related,
                paced_origin: false,
            },
        )
        .await
        .unwrap();
        settle_all(&f.local, std::slice::from_ref(&filed.id)).await;
        assert_eq!(disposition(&f.local, &filed).await, "fresh");
        let row = load_request(&f.local, "p", &filed.id)
            .await
            .unwrap()
            .unwrap();
        let observation = row.observation_id.unwrap();
        let keys = f
            .local
            .query_one(
                "SELECT r.input_hash, r.reuse_environment_hash, o.input_hash,
                    o.verdict_environment_hash, o.reusable
             FROM check_requests r JOIN check_result_observations o ON o.id=r.observation_id
             WHERE r.id=?1 AND o.id=?2 AND o.cadence='manual'",
                (filed.id.clone(), observation.clone()),
                |row| {
                    Ok((
                        row.text(0)?,
                        row.text(1)?,
                        row.text(2)?,
                        row.text(3)?,
                        row.i64(4)?,
                    ))
                },
            )
            .await
            .unwrap();
        assert_eq!(keys.0, contract.context.input_hash);
        assert_eq!(keys.0, keys.2);
        assert_eq!(keys.1, review_environment);
        assert_eq!(keys.1, keys.3);
        assert_eq!(keys.4, i64::from(lane.inherited_finding.is_none()));

        {
            let submitted = submitted.lock().unwrap();
            let [item] = submitted.as_slice() else {
                panic!("expected one submitted lane: {submitted:?}");
            };
            assert!(item.contains(lane.executed), "{item}");
            assert!(
                lane.full_command.is_none_or(|full| !item.contains(full)),
                "{item}"
            );
        }

        assert_related_head_passes(&f, suite, &keys.0).await;
        assert_eq!(submitted.lock().unwrap().len(), 1);
        if lane.inherited_finding.is_some() {
            executor.abort();
            return;
        }
        run_related_review_wave(&f, suite, &keys.0).await;
        assert_eq!(
            submitted.lock().unwrap().len(),
            1,
            "the actual review wave must not submit the covered lane"
        );
        executor.abort();
    });
}

fn passing_tests(parser: &str, selection: &str) -> serde_json::Value {
    serde_json::json!({
        "schemaVersion": 1, "parser": parser, "complete": true,
        "selection": selection, "undeclaredSkips": 0,
        "tests": [{
            "id": "fixture::passes", "status": "passed", "durationMs": 1,
            "attempts": 1, "retried": false, "flaky": false
        }]
    })
}

fn answer_every_lane(
    f: &Fixture,
    runtime: String,
    artifact: serde_json::Value,
) -> (
    Arc<std::sync::Mutex<Vec<String>>>,
    tokio::task::JoinHandle<()>,
) {
    use cairn_common::executor_protocol::{CellOutcome, ExecutorMessage, ProcessBatchItemOutcome};

    let submitted = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let machine_submitted = submitted.clone();
    let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
    let generation = f
        .orch
        .fleet
        .attach_executor_with_toolchains(sender, &["bun"]);
    let fleet = f.orch.fleet.clone();
    let executor_id = cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID;
    fleet.announce_room_for_test(executor_id, generation);
    let executor = cairn_common::task::spawn(async move {
        while let Some(message) = machine.recv().await {
            match message {
                ExecutorMessage::Offer { entry_id, .. } => {
                    fleet.handle_executor_message(
                        executor_id,
                        generation,
                        ExecutorMessage::Claim { entry_id },
                    );
                }
                ExecutorMessage::Granted {
                    request,
                    batch: Some(batch),
                    ..
                } => {
                    let item = &batch.items[0];
                    machine_submitted.lock().unwrap().push(format!("{item:?}"));
                    let mut outcome = passed_batch(&request, &item.header, generation);
                    let CellOutcome::Completed { output, .. } = &mut outcome else {
                        unreachable!()
                    };
                    let mut items: Vec<ProcessBatchItemOutcome> =
                        serde_json::from_str(output).unwrap();
                    items[0].toolchain_fingerprint = Some(runtime.clone());
                    items[0].verdict_platform = Some(std::env::consts::OS.into());
                    items[0].verdict_arch = Some(std::env::consts::ARCH.into());
                    items[0].verdict_environment_hash =
                        Some(cairn_checkenv::verdict_environment_hash(
                            item.verdict_environment_names.clone(),
                            |name| std::env::var(name).ok(),
                        ));
                    items[0].body = format!(
                        "{}{artifact}",
                        cairn_fleet::check_declaration::RESULT_ARTIFACT_JSON_MARKER,
                    );
                    *output = serde_json::to_string(&items).unwrap();
                    fleet.handle_executor_message(
                        executor_id,
                        generation,
                        ExecutorMessage::Result {
                            request_id: request.request_id.clone(),
                            attempt_id: request.attempt_id.clone(),
                            outcome,
                        },
                    );
                }
                _ => {}
            }
        }
    });
    (submitted, executor)
}

#[test]
#[serial_test::serial(jj)]
fn a_batch_suites_full_run_is_recorded_as_batch_and_clears_the_armed_merge() {
    use cairn_config::project_settings::BatchCadenceContext;
    use cairn_core::execution::checks::batch_context::testing::set_context;
    use cairn_core::execution::checks_status::armed_merge_checks_at_head;

    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    cairn_core::stack_headroom::within_budget("batch suite", move || async move {
        let f = fixture_with(
            &bin,
            "checks:
  rust-tests:
    command: bun run test:rust {changedFiles}
    fullCommand: bun run test:rust:full
    executor: {requiredToolchains: [bun]}
    when: batch
    impact: [a/**]
",
        )
        .await;
        set_context(
            &f.orch,
            "j",
            BatchCadenceContext {
                batched_merge_enabled: true,
                is_batch_issue: true,
            },
        );
        let runtime = cairn_checkenv::expected_toolchain_identity_in(&f.repo);
        let (submitted, executor) =
            answer_every_lane(&f, runtime, passing_tests("nextest", "full"));
        let before = armed_merge_checks_at_head(&f.orch, "j", &f.agent)
            .await
            .unwrap();
        assert_eq!(before.unverified, vec!["rust-tests"]);

        let Armed::Wave { filed, .. } = arm_on_pr_artifact(&f.orch, "j").await.unwrap() else {
            panic!("the PR artifact arms the batch suite");
        };
        let ids: Vec<String> = filed.iter().map(|request| request.id.clone()).collect();
        settle_all(&f.local, &ids).await;
        {
            let submitted = submitted.lock().unwrap();
            let [item] = submitted.as_slice() else {
                panic!("expected one submitted lane: {submitted:?}");
            };
            assert!(item.contains("bun run test:rust:full"), "{item}");
        }
        let recorded = f
            .local
            .query_all(
                "SELECT cadence, selection, verdict, reusable FROM check_result_observations",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.i64(3)?)),
            )
            .await
            .unwrap();
        assert_eq!(
            recorded,
            vec![("batch".into(), "full".into(), "passed".into(), 1)]
        );

        f.orch
            .invalidate_node_check_status("j", "test-batch-suite-settled");
        let after = armed_merge_checks_at_head(&f.orch, "j", &f.agent)
            .await
            .unwrap();
        assert!(
            after.failed.is_empty() && after.unverified.is_empty(),
            "failed {:?}, unverified {:?}",
            after.failed,
            after.unverified
        );
        executor.abort();
    });
}

async fn land_base_finding(
    f: &Fixture,
    suite: &str,
    base: &cairn_checks::lint_baseline::LintBaselineTransport,
    finding: &str,
) {
    let document = serde_json::json!({
        "schemaVersion": 1, "parser": "rust-lint", "complete": true,
        "selection": "unknown", "passed": 0, "failed": 0, "skipped": 0,
        "failures": [], "lintFindings": { "tree": [finding] }
    });
    f.local
        .execute(
            "INSERT INTO check_result_cache(project_id, tree_hash, input_hash, check_name,
                    environment_fingerprint, exit_code, passed, output_tail, duration_ms, ran_at,
                    target_results_json, verdict_platform)
             VALUES ('p', ?1, ?2, ?3, 'env-base', 1, 0, '', 1, 1, ?4, ?5)",
            (
                base.tree.clone(),
                base.input_hash.clone(),
                suite.to_owned(),
                document.to_string(),
                cairn_checks::check_identity::gating_platform().to_string(),
            ),
        )
        .await
        .unwrap();
}

async fn check_gate(f: &Fixture, verdict: &str) -> GateOutcome {
    let clause = serde_json::from_value(serde_json::json!({
        "fact": "check_verdict", "check": "rust-tests",
        "issue": "cairn://p/proj/7", "verdict": verdict,
    }))
    .unwrap();
    CheckVerdictFact
        .resolve(&GateContext::new(&f.orch, 0), &clause)
        .await
        .unwrap()
}

async fn rekey_cached_verdict(f: &Fixture, from: &str, to: &str) {
    let moved = f
        .local
        .execute(
            "UPDATE check_result_cache SET input_hash=?2
              WHERE input_hash=?1 AND check_name='rust-tests'",
            (from.to_owned(), to.to_owned()),
        )
        .await
        .unwrap();
    assert_eq!(moved, 1);
}

async fn assert_gate_reads_related_and_template_keys(
    f: &Fixture,
    related: &str,
    template: &str,
    eligible: bool,
) {
    assert_ne!(related, template);
    let when_eligible = |outcome| {
        if eligible {
            outcome
        } else {
            GateOutcome::NoEvidence
        }
    };
    let satisfied = when_eligible(GateOutcome::Satisfied);
    let refuted = when_eligible(GateOutcome::Refuted);
    assert_eq!(check_gate(f, "passed").await, satisfied);
    assert_eq!(check_gate(f, "failed").await, refuted);

    rekey_cached_verdict(f, related, "another-input").await;
    assert_eq!(check_gate(f, "passed").await, GateOutcome::NoEvidence);
    rekey_cached_verdict(f, "another-input", template).await;
    assert_eq!(check_gate(f, "passed").await, satisfied);

    f.local
        .execute("UPDATE jobs SET base_branch='no-such-base'", ())
        .await
        .unwrap();
    assert_eq!(
        check_gate(f, "passed").await,
        satisfied,
        "an unknown base still reads the configured command's key"
    );
    rekey_cached_verdict(f, template, related).await;
    assert_eq!(
        check_gate(f, "passed").await,
        GateOutcome::NoEvidence,
        "an unknown base forms no related key"
    );
}

async fn run_related_review_wave(f: &Fixture, suite: &str, key: &str) {
    use cairn_core::execution::checks_turn_end::{
        request_turn_end_attempt, run_turn_end_checks, transition_turn_end_attempt,
    };

    let attempt = request_turn_end_attempt(&f.orch, "j").unwrap();
    transition_turn_end_attempt(&f.orch, "j", &attempt, "claimed", None).unwrap();
    let slot = f.orch.try_begin_turn_end_checks("j", &attempt).unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        run_turn_end_checks(f.orch.clone(), "j".into(), slot),
    )
    .await
    .expect("the turn-end wave settles");
    let (wave_key, reason) = f
        .local
        .query_one(
            "SELECT json_extract(plan_json, '$.inputHashes.' || ?2), reason
             FROM turn_end_check_attempts WHERE id = ?1",
            (attempt, suite.to_owned()),
            |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(wave_key.as_deref(), Some(key), "{reason:?}");
}

async fn assert_related_head_passes(f: &Fixture, suite: &str, expected_key: &str) {
    use cairn_checks::status::lane::NodeCheckState;
    use cairn_core::execution::checks_status::node_check_statuses_at_head;

    let head = &f.agent;
    let statuses = node_check_statuses_at_head(&f.orch, "j", head)
        .await
        .unwrap();
    let [range] = f
        .orch
        .node_check_status_cache
        .remembered_ranges()
        .try_into()
        .unwrap();
    assert_eq!(
        range.input_hashes.get(suite).map(String::as_str),
        Some(expected_key)
    );
    let lane = statuses.iter().find(|lane| lane.name == suite).unwrap();
    assert_eq!(lane.state, NodeCheckState::Passed, "{lane:?}");
    let snapshot =
        cairn_pr::lane_snapshot::lane_snapshot_for_test(&f.orch, &f.local, "j", head, head).await;
    assert!(
        snapshot["systematicChecks"]
            .as_array()
            .unwrap()
            .iter()
            .any(|lane| lane["name"] == suite && lane["state"] == "passed"),
        "{snapshot}"
    );
}
