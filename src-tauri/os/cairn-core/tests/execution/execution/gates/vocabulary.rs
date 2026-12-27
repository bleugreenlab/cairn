use cairn_common::adjustment::Adjustment;
use cairn_config::project_source::ConfigRevision;
use cairn_core::execution::cache::{FreshCheckObservationWrite, SealedCheckCoordinate};
use cairn_core::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION;
use cairn_core::execution::gates::vocabulary::*;
use cairn_core::execution::gates::vocabulary::{
    check_verdict_evidence, request_evidence_outcome, ArtifactConfirmedFact,
    CheckVerdictCoordinate, CheckVerdictFact, CheckVerdictScope, GateContext, GateOutcome,
    GateVocabulary, IssueResolutionFact, PrStateFact, RequestFact,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::routes::TriggerClause;
use cairn_core_base::storage::{LocalDb, RowExt as _};
use cairn_db::turso::params;
use serde_json::Value;
use std::sync::Arc;

mod tests {
    use super::*;
    use cairn_core::execution::cache::{
        record_fresh_check_observation, CheckTestResultRow, FreshCheckObservationWrite,
        SealedCheckCoordinate,
    };
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{migrated_test_db, SearchIndex};

    const TREE: &str = "tree-gated";
    const INPUT: &str = "input-gated";
    const ENVIRONMENT: &str = "env-gated";

    fn clause(pairs: &[(&str, Value)]) -> TriggerClause {
        pairs
            .iter()
            .map(|(key, value)| ((*key).to_string(), value.clone()))
            .collect()
    }

    fn text(value: &str) -> Value {
        Value::String(value.to_string())
    }

    async fn gate_env(name: &str) -> (Orchestrator, Arc<LocalDb>) {
        let db = Arc::new(migrated_test_db(name).await);
        let root = tempfile::tempdir().unwrap().keep();
        let state = Arc::new(DbState::new(
            db.clone(),
            Arc::new(SearchIndex::open_or_create(root.join("search.db")).unwrap()),
        ));
        let orch = Orchestrator::builder(
            state,
            Arc::new(TestServicesBuilder::new().build()),
            root,
            cairn_core::surface_testing::surface_ports(),
        )
        .build();
        db.execute_script(
            "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p1', 'default', 'Cairn', 'CAIRN', '/tmp/cairn', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
             VALUES ('i1', 'p1', 123, 'Target', 'active', 'active', 'none', 1, 1);
            ",
        )
        .await
        .unwrap();
        (orch, db)
    }

    async fn set_issue_status(db: &LocalDb, status: &str) {
        db.execute(
            "UPDATE issues SET status = ?1 WHERE id = 'i1'",
            (status.to_string(),),
        )
        .await
        .unwrap();
    }

    fn issue_clause(fact: &str, extra: &[(&str, Value)]) -> TriggerClause {
        let mut pairs = vec![("fact", text(fact)), ("issue", text("cairn://p/CAIRN/123"))];
        pairs.extend(extra.iter().cloned());
        clause(&pairs)
    }

    async fn seed_request_evidence(db: &LocalDb) {
        db.execute_script(
            "INSERT INTO request_cohorts(id,workspace_id,kind,state,created_at,updated_at)
             VALUES('evidence-cohort','default','rebuild','open',1,1);
             INSERT INTO requests(id,workspace_id,kind,target_identity,cohort_id,state,created_at,updated_at)
             VALUES('request-1','default','rebuild','install','evidence-cohort','accepted',1,1);"
        ).await.unwrap();
    }

    #[tokio::test]
    async fn request_gate_resolves_after_missed_notification_and_reboot_from_private_db() {
        let (orch, db) = gate_env("request-level").await;
        seed_request_evidence(&db).await;
        let mut accepted = RequestFact.example();
        accepted.insert("outcome".into(), text("accepted"));
        let done = RequestFact.example();
        let ctx = GateContext::new(&orch, 1);
        assert_eq!(
            RequestFact.resolve(&ctx, &accepted).await.unwrap(),
            GateOutcome::NoEvidence
        );
        assert_eq!(
            RequestFact.resolve(&ctx, &done).await.unwrap(),
            GateOutcome::NoEvidence
        );
        db.execute("UPDATE requests SET state='done' WHERE id='request-1'", ())
            .await
            .unwrap();

        let reopened = Arc::new(LocalDb::open(db.path()).await.unwrap());
        let root = tempfile::tempdir().unwrap().keep();
        let state = Arc::new(DbState::new(
            reopened,
            Arc::new(SearchIndex::open_or_create(root.join("search.db")).unwrap()),
        ));
        let rebooted = Orchestrator::builder(
            state,
            Arc::new(TestServicesBuilder::new().build()),
            root,
            cairn_core::surface_testing::surface_ports(),
        )
        .build();
        let ctx = GateContext::new(&rebooted, 2);
        assert_eq!(
            RequestFact.resolve(&ctx, &done).await.unwrap(),
            GateOutcome::Satisfied
        );
        assert_eq!(
            RequestFact.resolve(&ctx, &accepted).await.unwrap(),
            GateOutcome::NoEvidence
        );
        assert!(RequestFact.foreclosed(&ctx, &done).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn request_gate_unreadable_is_not_missing_and_terminal_refusals_foreclose() {
        let (orch, db) = gate_env("request-unreadable").await;
        seed_request_evidence(&db).await;
        let done = RequestFact.example();
        let ctx = GateContext::new(&orch, 1);
        for state in ["open", "failed"] {
            db.execute("UPDATE requests SET state=?1", params![state])
                .await
                .unwrap();
            assert_eq!(
                RequestFact.resolve(&ctx, &done).await.unwrap(),
                GateOutcome::NoEvidence
            );
            assert!(RequestFact.foreclosed(&ctx, &done).await.unwrap().is_none());
        }
        for state in ["declined", "withdrawn"] {
            let (terminal_orch, terminal_db) = gate_env("request-terminal-refusal").await;
            seed_request_evidence(&terminal_db).await;
            let terminal_ctx = GateContext::new(&terminal_orch, 1);
            terminal_db
                .execute(
                    "UPDATE requests SET state=?1,report_json=?2",
                    params![
                        state,
                        serde_json::json!({"reason":"operator declined this change"}).to_string()
                    ],
                )
                .await
                .unwrap();
            let reason = RequestFact
                .foreclosed(&terminal_ctx, &done)
                .await
                .unwrap()
                .unwrap();
            if state == "declined" {
                assert!(reason.contains("operator declined this change"));
            }
        }
        let mut missing = done.clone();
        missing.insert("request".into(), text("cairn://requests/missing"));
        assert!(RequestFact
            .foreclosed(&ctx, &missing)
            .await
            .unwrap()
            .unwrap()
            .contains("no longer exists"));
        db.execute_script("ALTER TABLE requests RENAME TO requests_unreadable;")
            .await
            .unwrap();
        assert!(RequestFact.resolve(&ctx, &done).await.is_err());
        assert!(RequestFact.foreclosed(&ctx, &done).await.is_err());
    }

    #[test]
    fn request_gates_require_exact_uri_and_closed_scalar_outcome() {
        let vocabulary = GateVocabulary::default();
        let valid = RequestFact.example();
        vocabulary.validate(&valid).unwrap();
        for uri in [
            "cairn://requests",
            "request-1",
            "cairn://requests/r?state=open",
            "cairn://requests/r/",
            "cairn://requests/r/accepted",
            "cairn:~/requests/r",
        ] {
            let mut invalid = valid.clone();
            invalid.insert("request".into(), text(uri));
            assert!(vocabulary.validate(&invalid).is_err(), "{uri}");
        }
        for outcome in [Value::Null, text("failed"), serde_json::json!(["done"])] {
            let mut invalid = valid.clone();
            invalid.insert("outcome".into(), outcome);
            assert!(vocabulary.validate(&invalid).is_err());
        }
        let mut invalid = valid;
        invalid.insert("ask".into(), text("latest"));
        assert!(vocabulary.validate(&invalid).is_err());
    }

    #[test]
    fn request_acceptance_is_historical_membership_not_current_state() {
        use cairn_common::requests::RequestState::*;
        for state in [Open, Accepted, Acting, Done, Failed, Declined, Withdrawn] {
            assert_eq!(
                request_evidence_outcome(Some((state, true)), true),
                GateOutcome::Satisfied
            );
        }
        assert_eq!(
            request_evidence_outcome(Some((Done, false)), true),
            GateOutcome::NoEvidence
        );
        assert_eq!(
            request_evidence_outcome(Some((Accepted, false)), true),
            GateOutcome::NoEvidence
        );
        assert_eq!(
            request_evidence_outcome(Some((Done, false)), false),
            GateOutcome::Satisfied
        );
        for state in [Open, Accepted, Acting, Failed] {
            assert_eq!(
                request_evidence_outcome(Some((state, true)), false),
                GateOutcome::NoEvidence
            );
        }
        for state in [Declined, Withdrawn] {
            assert_eq!(
                request_evidence_outcome(Some((state, false)), true),
                GateOutcome::Refuted
            );
            assert_eq!(
                request_evidence_outcome(Some((state, true)), false),
                GateOutcome::Refuted
            );
        }
        assert_eq!(request_evidence_outcome(None, true), GateOutcome::Refuted);
        assert_eq!(request_evidence_outcome(None, false), GateOutcome::Refuted);
    }

    #[test]
    fn gate_authoring_round_trips_lossless_mappings_and_refuses_without_guessing() {
        use cairn_core::execution::gates::authoring::parse_authored_after;
        use serde_json::json;

        let vocabulary = GateVocabulary::default();
        let parse = |input: &TriggerClause, adjustments: &mut Vec<Adjustment>| {
            parse_authored_after(Some(&json!([input])), "payload.after", adjustments)
        };
        for source in vocabulary.sources() {
            let canonical = source.example();
            let mut notes = Vec::new();
            assert_eq!(
                parse(&canonical, &mut notes).unwrap().as_slice(),
                std::slice::from_ref(&canonical)
            );
            assert!(notes.is_empty());

            if let Some(key) = ["resolution", "state", "outcome", "verdict"]
                .into_iter()
                .find(|key| canonical.contains_key(*key))
            {
                for alias in ["resolution", "state", "outcome", "verdict", "status"] {
                    if alias == key {
                        continue;
                    }
                    let mut authored = canonical.clone();
                    let value = authored.remove(key).unwrap();
                    authored.insert(alias.into(), value);
                    let mut notes = Vec::new();
                    let mapped = parse(&authored, &mut notes).unwrap();
                    assert_eq!(mapped.as_slice(), std::slice::from_ref(&canonical));
                    assert_eq!(notes.len(), 1);
                    assert_eq!(notes[0].location, format!("payload.after[0].{alias}"));
                    assert_eq!(parse(&mapped[0], &mut Vec::new()).unwrap(), mapped);

                    authored.insert(alias.into(), text("banana"));
                    let error = parse(&authored, &mut Vec::new()).unwrap_err();
                    let mut invalid = canonical.clone();
                    invalid.insert(key.into(), text("banana"));
                    assert!(error.starts_with("Adjusted: "), "{error}");
                    assert!(
                        error.ends_with(&vocabulary.validate(&invalid).unwrap_err()),
                        "{error}"
                    );
                    assert!(!error.contains("Corrected:"), "{error}");

                    authored.insert(key.into(), canonical[key].clone());
                    let error = parse(&authored, &mut Vec::new()).unwrap_err();
                    assert!(error.contains("names its outcome twice"), "{error}");
                    assert!(!error.contains("Corrected:"), "{error}");
                }
            }

            for (key, value) in [("unexpected", text("keep me")), ("fact", Value::Null)] {
                let mut invalid = canonical.clone();
                invalid.insert(key.into(), value);
                let error = parse(&invalid, &mut Vec::new()).unwrap_err();
                assert!(!error.contains("Corrected:"), "{error}");
            }
        }

        for (alias, fact, key, implied) in [
            ("issue_merged", "issue_resolution", "resolution", "merged"),
            ("issue_closed", "issue_resolution", "resolution", "closed"),
            ("issue_done", "issue_resolution", "resolution", "done"),
            ("pr_merged", "pr_state", "state", "merged"),
        ] {
            let mut notes = Vec::new();
            let mut authored = issue_clause(alias, &[]);
            let canonical = issue_clause(fact, &[(key, text(implied))]);
            assert_eq!(
                parse(&authored, &mut notes).unwrap().as_slice(),
                std::slice::from_ref(&canonical)
            );
            assert_eq!(notes.len(), 1);
            assert_eq!(notes[0].location, "payload.after[0].fact");
            assert_eq!(parse(&canonical, &mut Vec::new()).unwrap(), [canonical]);

            authored.insert(key.into(), text("banana"));
            let error = parse(&authored, &mut Vec::new()).unwrap_err();
            assert!(
                error.contains(&format!("implies {key}=\"{implied}\"")),
                "{error}"
            );
            assert!(
                error.contains(&format!("supplied {key}=\"banana\"")),
                "{error}"
            );
            assert!(!error.contains("Corrected:"), "{error}");
        }
    }

    #[test]
    fn the_documented_vocabulary_table_validates_as_written() {
        let vocabulary = GateVocabulary::default();
        for case in [
            issue_clause("issue_resolution", &[("resolution", text("merged"))]),
            issue_clause("issue_resolution", &[]),
            issue_clause(
                "issue_resolution",
                &[("resolution", Value::from(vec!["merged", "closed"]))],
            ),
            issue_clause("pr_state", &[("state", text("merged"))]),
            issue_clause("artifact_confirmed", &[("artifact", text("plan"))]),
            issue_clause(
                "check_verdict",
                &[("check", text("rust-tests")), ("verdict", text("passed"))],
            ),
            clause(&[
                ("fact", text("clock")),
                ("notBefore", text("2026-09-05T12:00:00Z")),
            ]),
            clause(&[
                ("fact", text("tenet_verdict")),
                ("tenet", text("cairn://p/CAIRN/tenets/12")),
                ("outcome", text("answered")),
            ]),
        ] {
            vocabulary
                .validate(&case)
                .unwrap_or_else(|why| panic!("{case:?} is refused: {why}"));
        }
    }

    #[tokio::test]
    async fn issue_resolution_reuses_the_shared_membership_matcher() {
        let (orch, db) = gate_env("gate-issue-array.db").await;
        let ctx = GateContext::new(&orch, 0);
        let either = issue_clause(
            "issue_resolution",
            &[("resolution", Value::from(vec!["merged", "closed"]))],
        );
        let any = issue_clause("issue_resolution", &[]);

        for resolution in ["merged", "closed"] {
            set_issue_status(&db, resolution).await;
            assert_eq!(
                IssueResolutionFact.resolve(&ctx, &either).await.unwrap(),
                GateOutcome::Satisfied
            );
            assert_eq!(
                IssueResolutionFact.resolve(&ctx, &any).await.unwrap(),
                GateOutcome::Satisfied,
                "an omitted field means any, over the values this fact can bear"
            );
            assert_eq!(
                IssueResolutionFact.foreclosed(&ctx, &either).await.unwrap(),
                None
            );
        }
    }

    #[tokio::test]
    async fn a_missing_issue_forecloses_rather_than_waiting_forever() {
        let (orch, _db) = gate_env("gate-issue-missing.db").await;
        let ctx = GateContext::new(&orch, 0);
        let gone = clause(&[
            ("fact", text("issue_resolution")),
            ("issue", text("cairn://p/CAIRN/999")),
            ("resolution", text("merged")),
        ]);
        assert_eq!(
            IssueResolutionFact.resolve(&ctx, &gone).await.unwrap(),
            GateOutcome::NoEvidence
        );
        assert!(IssueResolutionFact
            .foreclosed(&ctx, &gone)
            .await
            .unwrap()
            .is_some());
    }

    async fn set_pr_status(db: &LocalDb, status: &str) {
        db.execute(
            "INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch,
                                        target_branch, status, opened_at, updated_at)
             VALUES ('mr1', 'j1', 'p1', 'i1', 'PR', 'feature', 'main', ?1, 1, 1)
             ON CONFLICT(id) DO UPDATE SET status = excluded.status",
            (status.to_string(),),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_deleted_target_forecloses_where_no_pr_yet_and_an_unseen_project_do_not() {
        let (orch, db) = gate_env("gate-deleted-target.db").await;
        let ctx = GateContext::new(&orch, 0);
        let pr = issue_clause("pr_state", &[("state", text("merged"))]);
        let artifact = issue_clause("artifact_confirmed", &[("artifact", text("plan"))]);
        let check = issue_clause(
            "check_verdict",
            &[("check", text("rust-tests")), ("verdict", text("passed"))],
        );
        let unseen = clause(&[
            ("fact", text("pr_state")),
            ("issue", text("cairn://p/ELSEWHERE/1")),
            ("state", text("merged")),
        ]);

        assert_eq!(
            PrStateFact.foreclosed(&ctx, &pr).await.unwrap(),
            None,
            "no PR yet"
        );
        assert_eq!(
            ArtifactConfirmedFact
                .foreclosed(&ctx, &artifact)
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            CheckVerdictFact.foreclosed(&ctx, &check).await.unwrap(),
            None
        );
        assert_eq!(
            PrStateFact.foreclosed(&ctx, &unseen).await.unwrap(),
            None,
            "a project this host cannot see is silence"
        );

        db.execute("DELETE FROM issues WHERE id = 'i1'", ())
            .await
            .unwrap();
        assert_eq!(
            PrStateFact.resolve(&ctx, &pr).await.unwrap(),
            GateOutcome::NoEvidence
        );
        let gone = Some("cairn://p/cairn/123 no longer exists".to_string());
        assert_eq!(PrStateFact.foreclosed(&ctx, &pr).await.unwrap(), gone);
        assert_eq!(
            ArtifactConfirmedFact
                .foreclosed(&ctx, &artifact)
                .await
                .unwrap(),
            gone
        );
        assert_eq!(
            CheckVerdictFact.foreclosed(&ctx, &check).await.unwrap(),
            gone
        );
        assert_eq!(PrStateFact.foreclosed(&ctx, &unseen).await.unwrap(), None);
    }

    #[tokio::test]
    async fn pr_state_separates_not_yet_from_evidence_against() {
        let (orch, db) = gate_env("gate-pr-state.db").await;
        let ctx = GateContext::new(&orch, 0);
        let merged = issue_clause("pr_state", &[("state", text("merged"))]);

        assert_eq!(
            PrStateFact.resolve(&ctx, &merged).await.unwrap(),
            GateOutcome::NoEvidence,
            "no pull request at all is silence"
        );

        set_pr_status(&db, "open").await;
        assert_eq!(
            PrStateFact.resolve(&ctx, &merged).await.unwrap(),
            GateOutcome::NoEvidence,
            "an open PR has not answered the question yet"
        );
        assert_eq!(PrStateFact.foreclosed(&ctx, &merged).await.unwrap(), None);

        set_pr_status(&db, "merged").await;
        assert_eq!(
            PrStateFact.resolve(&ctx, &merged).await.unwrap(),
            GateOutcome::Satisfied
        );

        set_pr_status(&db, "closed").await;
        assert_eq!(
            PrStateFact.resolve(&ctx, &merged).await.unwrap(),
            GateOutcome::Refuted
        );
        assert!(PrStateFact
            .foreclosed(&ctx, &merged)
            .await
            .unwrap()
            .is_some());
    }

    #[tokio::test]
    async fn artifact_confirmed_waits_and_never_forecloses_while_its_issue_exists() {
        let (orch, db) = gate_env("gate-artifact.db").await;
        let ctx = GateContext::new(&orch, 0);
        let plan = issue_clause("artifact_confirmed", &[("artifact", text("plan"))]);
        db.execute_script(
            "
            INSERT INTO jobs(id, project_id, issue_id, status, created_at, updated_at)
             VALUES ('j1', 'p1', 'i1', 'complete', 1, 1);
            INSERT INTO artifacts(id, job_id, artifact_type, data, confirmed, created_at, updated_at)
             VALUES ('a1', 'j1', 'plan', '{}', 0, 1, 1);
            ",
        )
        .await
        .unwrap();

        assert_eq!(
            ArtifactConfirmedFact.resolve(&ctx, &plan).await.unwrap(),
            GateOutcome::NoEvidence,
            "an unconfirmed plan is not yet, never no"
        );
        assert_eq!(
            ArtifactConfirmedFact.foreclosed(&ctx, &plan).await.unwrap(),
            None
        );

        db.execute("UPDATE artifacts SET confirmed = 1 WHERE id = 'a1'", ())
            .await
            .unwrap();
        assert_eq!(
            ArtifactConfirmedFact.resolve(&ctx, &plan).await.unwrap(),
            GateOutcome::Satisfied
        );
        assert_eq!(
            ArtifactConfirmedFact
                .resolve(
                    &ctx,
                    &issue_clause("artifact_confirmed", &[("artifact", text("create-pr"))])
                )
                .await
                .unwrap(),
            GateOutcome::NoEvidence,
            "a confirmed plan says nothing about a confirmed PR"
        );
    }

    fn observation(id: &str, input: &str) -> FreshCheckObservationWrite {
        super::green_observation(id, "p1", input, TREE, ENVIRONMENT)
    }

    fn reseal(mut observation: FreshCheckObservationWrite) -> FreshCheckObservationWrite {
        observation.sealed_coordinate = SealedCheckCoordinate::new(
            observation.commit_sha.clone(),
            observation.governing_revision.clone(),
            observation.tree_hash.clone(),
            observation.input_hash.clone(),
        );
        observation
    }

    fn coordinate(input: &str) -> CheckVerdictCoordinate {
        CheckVerdictCoordinate {
            project_id: "p1".to_string(),
            check_name: "rust-fmt".to_string(),
            input_hash: input.to_string(),
            template_input_hash: None,
            governing_revision: ConfigRevision::InTreeCommit("commit-gated".to_string()),
            verdict_platforms: vec!["linux".to_string()],
            verdict_environment_hash: ENVIRONMENT.to_string(),
            scope: CheckVerdictScope::ByKey,
        }
    }

    fn parsed_as(
        mut observation: FreshCheckObservationWrite,
        selection: &str,
    ) -> FreshCheckObservationWrite {
        observation.target_results_json = Some(format!(
            "{{\"schemaVersion\":1,\"complete\":true,\"selection\":\"{selection}\",\"tests\":[{{\"id\":\"cairn_core::the_test\",\"status\":\"passed\"}}],\"undeclaredSkips\":0,\"parser\":\"nextest\",\"passed\":1,\"failed\":0,\"suiteFailures\":0,\"skipped\":0,\"failures\":[]}}"
        ));
        observation.tests = vec![CheckTestResultRow {
            test_id: "cairn_core::the_test".to_string(),
            status: "passed".to_string(),
            duration_ms: None,
            attempt_count: Some(1),
            failure_excerpt: None,
            skip_reason: None,
            declaration_source: None,
            flaky: false,
            started_offset_ms: None,
            duration_approximate: false,
        }];
        observation
    }

    fn passed() -> Value {
        text("passed")
    }

    #[tokio::test]
    async fn a_non_reusable_check_gate_needs_a_full_verdict_on_its_exact_head() {
        let (_orch, db) = gate_env("gate-check-exact-head.db").await;
        let input = "input-exact-head";
        let mut gate = coordinate(input);
        gate.scope = CheckVerdictScope::ExactHead {
            commit: "commit-gated".to_string(),
            tree_hash: TREE.to_string(),
        };
        let non_reusable = |id| {
            let mut row = observation(id, input);
            row.reusable = false;
            row.non_reusable_reason = Some("no declared toolchains".to_string());
            row
        };
        let mut sibling = non_reusable("obs-other-head");
        sibling.commit_sha = "commit-sibling".to_string();
        sibling.governing_revision = ConfigRevision::InTreeCommit(sibling.commit_sha.clone());
        record_fresh_check_observation(db.clone(), reseal(sibling)).unwrap();
        assert_eq!(
            check_verdict_evidence(db.clone(), &gate, Some(&passed())).unwrap(),
            GateOutcome::NoEvidence
        );

        let mut filtered = parsed_as(non_reusable("obs-own-filtered"), "filtered");
        filtered.ran_at += 1;
        record_fresh_check_observation(db.clone(), reseal(filtered)).unwrap();
        assert_eq!(
            check_verdict_evidence(db.clone(), &gate, Some(&passed())).unwrap(),
            GateOutcome::NoEvidence
        );

        let mut partial = non_reusable("obs-own-partial");
        partial.selection = Some("partial".to_string());
        partial.ran_at += 2;
        record_fresh_check_observation(db.clone(), reseal(partial)).unwrap();
        assert_eq!(
            check_verdict_evidence(db.clone(), &gate, Some(&passed())).unwrap(),
            GateOutcome::NoEvidence
        );

        let mut own = non_reusable("obs-own-full");
        own.ran_at += 3;
        record_fresh_check_observation(db.clone(), reseal(own)).unwrap();
        assert_eq!(
            check_verdict_evidence(db.clone(), &gate, Some(&passed())).unwrap(),
            GateOutcome::Satisfied
        );
        assert_eq!(
            check_verdict_evidence(db, &coordinate(input), Some(&passed())).unwrap(),
            GateOutcome::NoEvidence
        );
    }

    #[tokio::test]
    async fn an_unnarrowed_parse_still_satisfies_a_check_gate() {
        let (_orch, db) = gate_env("gate-check-unknown.db").await;
        for (id, input, selection) in [
            ("obs-unknown", "input-unknown", "unknown"),
            ("obs-full", "input-full", "full"),
        ] {
            let observed = parsed_as(observation(id, input), selection);
            record_fresh_check_observation(db.clone(), reseal(observed)).unwrap();
            assert_eq!(
                check_verdict_evidence(db.clone(), &coordinate(input), Some(&passed())).unwrap(),
                GateOutcome::Satisfied,
                "a {selection} selection is not a narrowed one"
            );
        }
    }

    #[tokio::test]
    async fn a_passed_row_that_is_not_a_verdict_never_satisfies_a_check_gate() {
        let (_orch, db) = gate_env("gate-check-discipline.db").await;

        let mut not_reusable = observation("obs-not-reusable", "input-not-reusable");
        not_reusable.reusable = false;
        not_reusable.non_reusable_reason = Some("test selection was empty".to_string());
        record_fresh_check_observation(db.clone(), reseal(not_reusable)).unwrap();

        let mut abnormal = observation("obs-failure-kind", "input-failure-kind");
        abnormal.failure_kind = Some("timed_out".to_string());
        record_fresh_check_observation(db.clone(), reseal(abnormal)).unwrap();

        let mut elsewhere = observation("obs-platform", "input-platform");
        elsewhere.verdict_platform = Some("windows".to_string());
        record_fresh_check_observation(db.clone(), reseal(elsewhere)).unwrap();

        let mut incomplete = observation("obs-incomplete", "input-incomplete");
        incomplete.complete = false;
        record_fresh_check_observation(db.clone(), reseal(incomplete)).unwrap();

        let filtered = parsed_as(observation("obs-filtered", "input-filtered"), "filtered");
        record_fresh_check_observation(db.clone(), reseal(filtered)).unwrap();

        let fast = parsed_as(observation("obs-fast", "input-fast"), "fast");
        record_fresh_check_observation(db.clone(), reseal(fast)).unwrap();

        for input in [
            "input-not-reusable",
            "input-failure-kind",
            "input-platform",
            "input-incomplete",
            "input-filtered",
            "input-fast",
        ] {
            assert_eq!(
                check_verdict_evidence(db.clone(), &coordinate(input), Some(&passed())).unwrap(),
                GateOutcome::NoEvidence,
                "{input} is a passed row, not a verdict"
            );
        }
    }

    #[tokio::test]
    async fn the_newest_of_the_related_and_template_rows_decides_a_check_gate() {
        let (_orch, db) = gate_env("gate-check-template-key.db").await;
        let row = |id: &str, input: &str, ran_at: i64, green: bool| {
            let mut row = observation(id, input);
            row.ran_at = ran_at;
            if !green {
                row.exit_code = 1;
                row.verdict = "failed".to_string();
            }
            row
        };
        for observed in [
            row("template-stale-green", "template-a", 100, true),
            row("related-new-red", "related-a", 200, false),
            row("related-stale-green", "related-b", 100, true),
            row("template-new-red", "template-b", 200, false),
            row("template-full-green", "template-c", 100, true),
            parsed_as(
                row("related-new-filtered", "related-c", 200, true),
                "filtered",
            ),
            row("template-only", "template-d", 100, true),
        ] {
            record_fresh_check_observation(db.clone(), reseal(observed)).unwrap();
        }
        for (case, expected) in [
            ("a", GateOutcome::Refuted),
            ("b", GateOutcome::Refuted),
            ("c", GateOutcome::NoEvidence),
            ("d", GateOutcome::Satisfied),
        ] {
            let mut gate = coordinate(&format!("related-{case}"));
            gate.template_input_hash = Some(format!("template-{case}"));
            assert_eq!(
                check_verdict_evidence(db.clone(), &gate, Some(&passed())).unwrap(),
                expected,
                "case {case}"
            );
        }
    }

    #[tokio::test]
    async fn a_restamped_row_does_not_hold_the_gate_forever() {
        let (_orch, db) = gate_env("gate-check-restamp.db").await;
        record_fresh_check_observation(db.clone(), observation("obs-at-gated-tree", INPUT))
            .unwrap();
        assert_eq!(
            check_verdict_evidence(db.clone(), &coordinate(INPUT), Some(&passed())).unwrap(),
            GateOutcome::Satisfied
        );

        let mut later = observation("obs-elsewhere", INPUT);
        later.tree_hash = "tree-doc-only-commit".to_string();
        later.commit_sha = "commit-doc-only".to_string();
        later.governing_revision = ConfigRevision::InTreeCommit("commit-doc-only".to_string());
        later.ran_at = 900;
        record_fresh_check_observation(db.clone(), reseal(later)).unwrap();

        let restamped = db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT tree_hash, COUNT(*) FROM check_result_cache
                              WHERE input_hash = ?1 AND row_family = 'verdict'",
                            params![INPUT],
                        )
                        .await?;
                    let row = rows.next().await?.expect("the cache row survives");
                    Ok((row.text(0)?, row.i64(1)?))
                })
            })
            .await
            .unwrap();
        assert_eq!(
            restamped,
            ("tree-doc-only-commit".to_string(), 1),
            "one row, re-stamped onto the newer tree"
        );

        assert_eq!(
            check_verdict_evidence(db, &coordinate(INPUT), Some(&passed())).unwrap(),
            GateOutcome::Satisfied,
            "the verdict for these inputs is still authoritative after a re-stamp"
        );
    }

    #[tokio::test]
    async fn a_verdict_for_other_inputs_is_not_evidence_about_these() {
        let (_orch, db) = gate_env("gate-check-inputs.db").await;
        record_fresh_check_observation(db.clone(), observation("obs-other", "input-other"))
            .unwrap();
        assert_eq!(
            check_verdict_evidence(db, &coordinate(INPUT), Some(&passed())).unwrap(),
            GateOutcome::NoEvidence
        );
    }

    #[tokio::test]
    async fn a_red_verdict_refutes_a_green_gate_without_foreclosing_it() {
        let (orch, db) = gate_env("gate-check-red.db").await;
        let mut red = observation("obs-red", INPUT);
        red.exit_code = 1;
        red.verdict = "failed".to_string();
        record_fresh_check_observation(db.clone(), reseal(red)).unwrap();

        assert_eq!(
            check_verdict_evidence(db.clone(), &coordinate(INPUT), Some(&passed())).unwrap(),
            GateOutcome::Refuted
        );
        assert_eq!(
            check_verdict_evidence(db, &coordinate(INPUT), Some(&text("failed"))).unwrap(),
            GateOutcome::Satisfied
        );
        let ctx = GateContext::new(&orch, 0);
        let gate = issue_clause(
            "check_verdict",
            &[("check", text("rust-fmt")), ("verdict", text("passed"))],
        );
        assert_eq!(
            CheckVerdictFact.foreclosed(&ctx, &gate).await.unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn an_unresolvable_gated_ref_is_silence_not_a_swept_failure() {
        let (orch, _db) = gate_env("gate-check-refless.db").await;
        let ctx = GateContext::new(&orch, 0);
        let gate = issue_clause(
            "check_verdict",
            &[("check", text("rust-fmt")), ("verdict", text("passed"))],
        );
        assert_eq!(
            CheckVerdictFact.resolve(&ctx, &gate).await.unwrap(),
            GateOutcome::NoEvidence,
            "an issue with no branch cannot poison the sweep"
        );
    }
}

pub(super) fn green_observation(
    id: &str,
    project_id: &str,
    input: &str,
    tree: &str,
    environment: &str,
) -> FreshCheckObservationWrite {
    FreshCheckObservationWrite {
        executor_protocol_version: None,
        manual_handle: None,
        publication_id: None,
        sealed_coordinate: SealedCheckCoordinate::new(
            "commit-gated",
            ConfigRevision::InTreeCommit("commit-gated".to_string()),
            tree,
            input,
        ),
        id: id.to_string(),
        public_handle: format!("{id:0<24}"),
        infra_reset_scopes: Vec::new(),
        nested_sandbox_lane: None,
        compile_diagnostic_json: None,
        failure_signature: None,
        placement_facts: None,
        substrate_shape: None,
        selection: None,
        deferred_count: 0,
        plan_audit_state: None,
        plan_audit_note: None,
        audit_findings: Vec::new(),
        phases: None,
        execution_warmth: None,
        cell_origin: None,
        build_jobs: None,
        project_id: project_id.to_string(),
        commit_sha: "commit-gated".to_string(),
        governing_revision: ConfigRevision::InTreeCommit("commit-gated".to_string()),
        tree_hash: tree.to_string(),
        check_name: "rust-fmt".to_string(),
        input_hash: input.to_string(),
        environment_fingerprint: environment.to_string(),
        verdict_platform: Some("linux".to_string()),
        verdict_arch: Some("x86_64".to_string()),
        verdict_environment_hash: Some(environment.to_string()),
        exit_code: 0,
        verdict: "passed".to_string(),
        failure_kind: None,
        complete: true,
        reusable: true,
        non_reusable_reason: None,
        parser_version: 1,
        result_schema_version: CHECK_RESULT_SCHEMA_VERSION as i64,
        ran_at: 100,
        duration_ms: 50,
        job_id: None,
        run_id: None,
        cadence: "write".to_string(),
        executor_id: None,
        executor_device_id: None,
        executor_connection_generation: None,
        executor_cell_id: None,
        executor_lease_epoch: None,
        executor_started_at_unix_ms: None,
        executor_finished_at_unix_ms: None,
        runner_build_id: Some(cairn_checkenv::implementation_identity().to_string()),
        check_semantics_id: Some(cairn_checkenv::check_semantics_identity().to_string()),
        toolchain_fingerprint: Some("tools".to_string()),
        output_tail: "ok".to_string(),
        target_results_json: None,
        tests: Vec::new(),
    }
}
