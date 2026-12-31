use cairn_config::project_source::ConfigRevision;
use cairn_core::checks_host::{dispatched, seal_lane};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};

use cairn_checks::main_cadence::config_publication::*;
use cairn_common::identity::PrincipalRef;
use cairn_core_base::project_config_store::ProjectConfigStore;
use cairn_core_base::project_config_store::StoreEffect;

#[allow(clippy::too_many_arguments)]
async fn config_only_reuse(
    orch: &Orchestrator,
    repository: &std::path::Path,
    db: &LocalDb,
    trigger: cairn_checks::main_cadence::Trigger,
    revision: &ConfigRevision,
    code: &str,
    check: &str,
    platform: &str,
    input_hash: &str,
) -> Result<bool, String> {
    let context = cairn_checks::main_cadence::PassContext {
        project_id: "p",
        project_key: "demo",
        repository,
        repo_path: repository.to_str().unwrap(),
        default_branch: "main",
        commit: code,
        governing_revision: revision,
        cache_capture: None,
        trigger,
        independent: false,
    };
    let lane = cairn_checks::cadence_rows::CadenceLane {
        counts: Vec::new(),
        compile_evidence: false,
        check: check.into(),
        platform: platform.into(),
        notify: String::new(),
        verdict: cairn_checks::main_report::LaneVerdict::Exit,
    };
    cairn_checks::main_cadence::config_publication::config_only_reuse(
        &orch.checks_host(),
        db,
        &context,
        &lane,
        input_hash,
    )
    .await
}

fn cadence_context<'a>(
    repo: &'a std::path::Path,
    repository: &'a std::path::Path,
    code: &'a str,
    revision: &'a ConfigRevision,
) -> cairn_checks::main_cadence::PassContext<'a> {
    cairn_checks::main_cadence::PassContext {
        project_id: "p",
        project_key: "demo",
        repo_path: repo.to_str().unwrap(),
        repository,
        default_branch: "main",
        commit: code,
        governing_revision: revision,
        cache_capture: None,
        trigger: cairn_checks::main_cadence::Trigger::ConfigChanged,
        independent: false,
    }
}

fn workspace_revision(sha: &str) -> ConfigRevision {
    ConfigRevision::WorkspaceCommit {
        project_id: "p".into(),
        sha: sha.into(),
    }
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn settings_setup_commands_edit_misses_cadence_coverage_through_production_lookup() {
    use cairn_checks::cadence_rows::CadenceLane;
    use cairn_checks::main_cadence::{
        attempt_lane, resolve_lane_contract, workspace_complete_row, LaneAttempt, WorkspaceEvidence,
    };
    use cairn_checks::main_report::LaneVerdict;
    let mut fixture = cairn_core::projects::default_branch::testing::fixture().await;
    fixture.orch.jj_binary_path =
        cairn_vcs::jj::testing::resolve_jj().expect("real jj is required for cadence ancestry");
    let output = cairn_platform::env::git()
        .args(["commit", "--allow-empty", "-q", "-m", "main"])
        .current_dir(&fixture.repo)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let output = cairn_platform::env::git()
        .args(["rev-parse", "HEAD"])
        .current_dir(&fixture.repo)
        .output()
        .unwrap();
    let code = String::from_utf8(output.stdout).unwrap().trim().to_string();
    let jj =
        cairn_core_base::jj::environment(&fixture.orch.jj_binary_path, &fixture.orch.config_dir);
    let repository =
        cairn_core_base::jj::coordinate_repository(&jj, &fixture.orch.config_dir, &fixture.repo)
            .unwrap();
    let orch = &fixture.orch;
    let db = &orch.db.local;
    let principal = PrincipalRef::Machine {
        device_id: "settings-cache-test".into(),
    };
    let platform = if std::env::consts::OS == "linux" {
        "macos"
    } else {
        "linux"
    };
    let store = ProjectConfigStore::initialize(&orch.config_dir, "p", &principal).unwrap();
    let seeded = store
        .transaction(
            store.snapshot().unwrap().sha(),
            &principal,
            "seed",
            &[StoreEffect::Write {
                path: "config.yaml".into(),
                bytes: format!(
                    "checks:\n  unit:\n    command: 'true'\n    executor: {{requiredToolchains: [bun]}}\n    verdictPlatforms: [{platform}]\n"
                )
                .into_bytes(),
            }],
        )
        .unwrap();
    db.execute(
        "UPDATE projects SET config_source='workspace' WHERE id='p'",
        (),
    )
    .await
    .unwrap();
    let lane = CadenceLane {
        counts: Vec::new(),
        compile_evidence: false,
        check: "unit".into(),
        platform: platform.into(),
        notify: String::new(),
        verdict: LaneVerdict::Exit,
    };
    let resolve = |revision: ConfigRevision| {
        let (lane, repo, repository, code) = (&lane, &fixture.repo, &repository, &code);
        async move {
            let context = cadence_context(repo, repository, code, &revision);
            let contract = resolve_lane_contract(&orch.checks_host(), db.clone(), &context, lane)
                .await
                .expect("the cadence resolves the published Workspace contract");
            assert!(contract.facts().inputs_reusable);
            let inputs = contract.facts().input_hash.clone();
            let attempt = tokio::time::timeout(
                std::time::Duration::from_secs(60),
                attempt_lane(
                    &orch.checks_host(),
                    db.clone(),
                    &context,
                    lane,
                    Ok(contract),
                ),
            )
            .await
            .expect("a coverage miss must settle without capacity");
            (inputs, attempt)
        }
    };
    let before_revision = workspace_revision(seeded.sha());
    let before_contract = resolve_lane_contract(
        &orch.checks_host(),
        db.clone(),
        &cadence_context(&fixture.repo, &repository, &code, &before_revision),
        &lane,
    )
    .await
    .unwrap();
    let before = before_contract.facts().input_hash.clone();
    let schema = cairn_checks::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64;
    db.execute(
        format!("INSERT INTO check_result_observations
         (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
          exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,duration_ms,
          job_id,cadence,output_tail,executor_id,verdict_platform,selection,deferred_count,
          config_source,config_project_id,config_store_sha)
         VALUES('prior-answer','p','{code}','tree','unit',?1,'environment',
          0,'passed',1,1,'parser',?2,1,1,'main:p','main','','executor',?3,'full',0,'workspace','p',?4)"),
        (before.clone(), schema, platform, seeded.sha()),
    ).await.unwrap();
    record_pass(db, "p", &code, seeded.sha()).await.unwrap();
    let (inputs, attempt) = resolve(before_revision.clone()).await;
    assert_eq!(inputs, before);
    let LaneAttempt::Covered(row) = attempt else {
        panic!("the recorded answer did not cover its own effective inputs");
    };
    assert_eq!(row.id, "prior-answer");

    cairn_core::projects::default_branch::write_project_settings(
        orch,
        db,
        "p",
        &fixture.repo,
        None,
        None,
        Some(&principal),
        |settings| {
            settings.setup_commands = Some(vec!["prepare".into()]);
            Ok(())
        },
    )
    .await
    .unwrap();
    let edited = store.snapshot().unwrap();
    assert_ne!(edited.sha(), seeded.sha());
    assert_ne!(
        projection(&edited).unwrap(),
        projection(&store.snapshot_at(seeded.sha()).unwrap()).unwrap(),
        "setupCommands must arm ConfigChanged"
    );
    let mut reconciled = None;
    for _ in 0..400 {
        reconciled = db
            .query_opt_text(
                "SELECT reconciled_sha FROM workspace_config_cadence WHERE project_id='p'",
                (),
            )
            .await
            .unwrap();
        if reconciled.as_deref() == Some(edited.sha()) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert_eq!(reconciled.as_deref(), Some(edited.sha()));
    record_pass(db, "p", &code, edited.sha()).await.unwrap();
    let edited_revision = workspace_revision(edited.sha());
    assert!(workspace_complete_row(
        &orch.checks_host(),
        db,
        &cadence_context(&fixture.repo, &repository, &code, &edited_revision),
        &lane,
        Some(&before),
        None,
        WorkspaceEvidence::Reuse,
    )
    .await
    .unwrap()
    .is_some());
    let (after, attempt) = resolve(edited_revision).await;
    assert_ne!(
        after, before,
        "setupCommands must enter the effective-input key"
    );
    match attempt {
        LaneAttempt::Covered(row) => {
            panic!("a setupCommands edit reused the earlier answer {}", row.id)
        }
        LaneAttempt::Deferred => panic!("no operator drain was configured"),
        LaneAttempt::CoolingDown { .. } => panic!("no cooldown was configured"),
        LaneAttempt::Verdict(verdict, attempted) => {
            assert_eq!(attempted.inputs.as_deref(), Some(after.as_str()));
            assert!(!verdict.is_complete() && verdict.row().is_none());
        }
    }
    assert_eq!(
        db.query_opt_text(
            "SELECT group_concat(id) FROM check_result_observations WHERE project_id='p'",
            (),
        )
        .await
        .unwrap()
        .as_deref(),
        Some("prior-answer"),
        "an unplaceable miss recorded an observation"
    );
    assert_eq!(
        db.query_opt_text(
            "SELECT source_observation_id FROM check_result_workspace_aliases
             WHERE project_id='p' AND config_store_sha=?1 AND check_name='unit'",
            (edited.sha().to_string(),),
        )
        .await
        .unwrap(),
        None,
        "a miss must not alias the earlier answer to the edited configuration"
    );

    cairn_core::projects::default_branch::write_project_settings(
        orch,
        db,
        "p",
        &fixture.repo,
        None,
        None,
        Some(&principal),
        |settings| {
            settings.setup_commands = None;
            Ok(())
        },
    )
    .await
    .unwrap();
    let restored = store.snapshot().unwrap();
    assert_ne!(restored.sha(), edited.sha());
    let (inputs, attempt) = resolve(workspace_revision(restored.sha())).await;
    assert_eq!(inputs, before);
    let LaneAttempt::Covered(row) = attempt else {
        panic!("restored effective inputs did not reuse the earlier answer");
    };
    assert_eq!(row.id, "prior-answer");
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn an_independent_pass_reads_only_main_armed_workspace_coverage() {
    use cairn_checks::cadence_rows::CadenceLane;
    use cairn_checks::main_cadence::{attempt_lane, resolve_lane_contract, LaneAttempt, Trigger};
    use cairn_checks::main_report::LaneVerdict;
    let mut fixture = cairn_core::projects::default_branch::testing::fixture().await;
    fixture.orch.jj_binary_path =
        cairn_vcs::jj::testing::resolve_jj().expect("real jj is required for cadence ancestry");
    let git = |args: &[&str]| {
        let output = cairn_platform::env::git()
            .args(args)
            .current_dir(&fixture.repo)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    };
    git(&["commit", "--allow-empty", "-q", "-m", "main"]);
    let code = git(&["rev-parse", "HEAD"]);
    let jj =
        cairn_core_base::jj::environment(&fixture.orch.jj_binary_path, &fixture.orch.config_dir);
    let repository =
        cairn_core_base::jj::coordinate_repository(&jj, &fixture.orch.config_dir, &fixture.repo)
            .unwrap();
    let orch = &fixture.orch;
    let db = &orch.db.local;
    let principal = PrincipalRef::Machine {
        device_id: "backstop-test".into(),
    };
    let platform = if std::env::consts::OS == "linux" {
        "macos"
    } else {
        "linux"
    };
    let store = ProjectConfigStore::initialize(&orch.config_dir, "p", &principal).unwrap();
    let seeded = store
        .transaction(
            store.snapshot().unwrap().sha(),
            &principal,
            "seed",
            &[StoreEffect::Write {
                path: "config.yaml".into(),
                bytes: format!(
                    "checks:\n  unit:\n    command: 'true'\n    executor: {{requiredToolchains: [bun]}}\n    verdictPlatforms: [{platform}]\n"
                )
                .into_bytes(),
            }],
        )
        .unwrap();
    db.execute(
        "UPDATE projects SET config_source='workspace' WHERE id='p'",
        (),
    )
    .await
    .unwrap();
    let lane = CadenceLane {
        counts: Vec::new(),
        compile_evidence: false,
        check: "unit".into(),
        platform: platform.into(),
        notify: String::new(),
        verdict: LaneVerdict::Exit,
    };
    let revision = workspace_revision(seeded.sha());
    let ordinary = cadence_context(&fixture.repo, &repository, &code, &revision);
    let independent = cairn_checks::main_cadence::PassContext {
        trigger: Trigger::ScheduledBackstop,
        independent: true,
        ..ordinary
    };
    let key = resolve_lane_contract(&orch.checks_host(), db.clone(), &ordinary, &lane)
        .await
        .unwrap()
        .facts()
        .input_hash
        .clone();
    let schema = cairn_checks::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64;
    let answer = |id: &'static str, cadence: &'static str| {
        let (key, code, sha) = (key.clone(), code.clone(), seeded.sha().to_string());
        async move {
            db.execute(
                format!("INSERT INTO check_result_observations
                 (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
                  exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,duration_ms,
                  job_id,cadence,output_tail,executor_id,verdict_platform,selection,deferred_count,
                  config_source,config_project_id,config_store_sha)
                 VALUES('{id}','p','{code}','tree','unit',?1,'environment',
                  0,'passed',1,1,'parser',?2,1,1,'main:p','{cadence}','','executor',?3,'full',0,'workspace','p',?4)"),
                (key, schema, platform, sha),
            ).await.unwrap();
        }
    };
    async fn attempt_with(
        orch: &Orchestrator,
        db: &std::sync::Arc<LocalDb>,
        lane: &CadenceLane,
        context: cairn_checks::main_cadence::PassContext<'_>,
    ) -> LaneAttempt {
        let contract = resolve_lane_contract(&orch.checks_host(), db.clone(), &context, lane)
            .await
            .unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(60),
            attempt_lane(
                &orch.checks_host(),
                db.clone(),
                &context,
                lane,
                Ok(contract),
            ),
        )
        .await
        .expect("a coverage miss must settle without capacity")
    }
    let attempt = |context| attempt_with(orch, db, &lane, context);
    let covering = |attempt: LaneAttempt| match attempt {
        LaneAttempt::Covered(row) => Some(row.id),
        LaneAttempt::Deferred => panic!("no operator drain was configured"),
        LaneAttempt::CoolingDown { .. } => panic!("no cooldown was configured"),
        LaneAttempt::Verdict(verdict, attempted) => {
            assert_eq!(attempted.inputs.as_deref(), Some(key.as_str()));
            assert!(!verdict.is_complete() && verdict.row().is_none());
            None
        }
    };

    answer("manual-answer", "manual").await;
    assert_eq!(
        covering(attempt(ordinary).await).as_deref(),
        Some("manual-answer")
    );
    assert_eq!(
        covering(attempt(independent).await),
        None,
        "a manual answer is not a run armed on main"
    );
    answer("main-answer", "main").await;
    assert_eq!(
        covering(attempt(independent).await).as_deref(),
        Some("main-answer"),
        "a quiet tip main already observed is not run again"
    );
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn publication_settlement_never_short_circuits_an_independent_pass() {
    use cairn_checks::main_cadence::{run_pass, LaneScope, Reason, Trigger};
    let mut fixture = cairn_core::projects::default_branch::testing::fixture().await;
    fixture.orch.jj_binary_path =
        cairn_vcs::jj::testing::resolve_jj().expect("real jj is required for cadence ancestry");
    let git = |args: &[&str]| {
        let output = cairn_platform::env::git()
            .args(args)
            .current_dir(&fixture.repo)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    };
    git(&["commit", "--allow-empty", "-q", "-m", "main"]);
    let code = git(&["rev-parse", "HEAD"]);
    let jj =
        cairn_core_base::jj::environment(&fixture.orch.jj_binary_path, &fixture.orch.config_dir);
    cairn_core_base::jj::coordinate_repository(&jj, &fixture.orch.config_dir, &fixture.repo)
        .unwrap();
    let orch = &fixture.orch;
    let db = &orch.db.local;
    let principal = PrincipalRef::Machine {
        device_id: "backstop-settlement-test".into(),
    };
    let platform = if std::env::consts::OS == "linux" {
        "macos"
    } else {
        "linux"
    };
    let store = ProjectConfigStore::initialize(&orch.config_dir, "p", &principal).unwrap();
    let seeded = store
        .transaction(
            store.snapshot().unwrap().sha(),
            &principal,
            "seed",
            &[StoreEffect::Write {
                path: "config.yaml".into(),
                bytes: format!(
                    "checks:\n  unit:\n    command: 'true'\n    executor: {{requiredToolchains: [bun]}}\n    verdictPlatforms: [{platform}]\n    mainCadence:\n      platforms: [{platform}]\n      notify: testing\n"
                )
                .into_bytes(),
            }],
        )
        .unwrap();
    db.execute(
        "UPDATE projects SET config_source='workspace' WHERE id='p'",
        (),
    )
    .await
    .unwrap();
    assert_eq!(
        reconcile(&orch.checks_host(), db, "p")
            .await
            .unwrap()
            .as_deref(),
        Some(seeded.sha())
    );
    let schema = cairn_checks::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64;
    db.execute(
        format!("INSERT INTO check_result_observations
         (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
          exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,duration_ms,
          job_id,cadence,output_tail,executor_id,verdict_platform,selection,deferred_count,
          config_source,config_project_id,config_store_sha)
         VALUES('manual-answer','p','{code}','tree','unit','inputs','environment',
          0,'passed',1,1,'parser',?1,1,1,'main:p','manual','','executor',?2,'full',0,'workspace','p',?3)"),
        (schema, platform, seeded.sha()),
    ).await.unwrap();
    let repo_path = fixture.repo.to_str().unwrap();
    let pending = || async {
        db.query_opt_text(
            "SELECT pending_sha FROM workspace_config_cadence WHERE project_id='p'",
            (),
        )
        .await
        .unwrap()
    };

    run_pass(
        &orch.checks_host(),
        "p",
        repo_path,
        "main",
        Trigger::Startup.into(),
        &LaneScope::All,
    )
    .await
    .unwrap();
    assert_eq!(
        pending().await,
        None,
        "the ordinary pass settled the intent"
    );
    assert!(
        orch.main_cadence.lock().unwrap().in_flight("p").is_none(),
        "a settled ordinary pass offers no lane"
    );
    assert_eq!(dispatched::take(orch), Vec::new());

    db.execute(
        "UPDATE workspace_config_cadence SET pending_sha=?1 WHERE project_id='p'",
        (seeded.sha(),),
    )
    .await
    .unwrap();
    let backstop = Reason::from(Trigger::ScheduledBackstop);
    run_pass(
        &orch.checks_host(),
        "p",
        repo_path,
        "main",
        backstop,
        &LaneScope::All,
    )
    .await
    .unwrap();
    assert_eq!(
        pending().await,
        None,
        "the publication bookkeeping still ran"
    );
    let mut dispatched = Vec::new();
    for _ in 0..600 {
        dispatched = dispatched::take(orch);
        if !dispatched.is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(dispatched.len(), 1, "the independent pass offered the lane");
    let dispatched = &dispatched[0];
    assert_eq!(dispatched.consumer, "main_cadence");
    assert_eq!(
        dispatched.purpose,
        cairn_fleet::purpose::PurposeKey::main_cadence("p", "unit", platform).to_string()
    );
    assert!(dispatched.whole_suite && dispatched.retry);
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn published_head_and_pending_intent_survive_lost_notification() {
    let mut fixture = cairn_core::projects::default_branch::testing::fixture().await;
    fixture.orch.jj_binary_path =
        cairn_vcs::jj::testing::resolve_jj().expect("real jj is required for cadence ancestry");
    let git = |args: &[&str]| {
        let output = cairn_platform::env::git()
            .args(args)
            .current_dir(&fixture.repo)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    };
    git(&["commit", "--allow-empty", "-q", "-m", "prior main"]);
    let prior_code = git(&["rev-parse", "HEAD"]);
    git(&["commit", "--allow-empty", "-q", "-m", "current main"]);
    let code = git(&["rev-parse", "HEAD"]);
    let jj =
        cairn_core_base::jj::environment(&fixture.orch.jj_binary_path, &fixture.orch.config_dir);
    let canonical_repository =
        cairn_core_base::jj::coordinate_repository(&jj, &fixture.orch.config_dir, &fixture.repo)
            .unwrap();
    assert_ne!(canonical_repository, fixture.repo);
    assert!(cairn_checks::main_cadence::main_chain(
        &fixture.orch.checks_host(),
        &fixture.repo,
        &code
    )
    .is_err());
    assert!(cairn_checks::main_cadence::main_chain(
        &fixture.orch.checks_host(),
        &canonical_repository,
        &code
    )
    .unwrap()
    .depth(&prior_code)
    .is_some());
    let orch = &fixture.orch;
    let db = &orch.db.local;
    let principal = PrincipalRef::Machine {
        device_id: "cadence-test".into(),
    };
    let store = ProjectConfigStore::initialize(&orch.config_dir, "p", &principal).unwrap();
    db.execute(
        "UPDATE projects SET config_source='workspace' WHERE id='p'",
        (),
    )
    .await
    .unwrap();
    let initial = store.snapshot().unwrap();
    assert_eq!(
        reconcile(&orch.checks_host(), db, "p")
            .await
            .unwrap()
            .as_deref(),
        Some(initial.sha())
    );
    record_pass(db, "p", code.as_str(), initial.sha())
        .await
        .unwrap();
    acknowledge(db, "p", initial.sha()).await.unwrap();
    let write = |path: &str, bytes: &[u8]| StoreEffect::Write {
        path: path.into(),
        bytes: bytes.to_vec(),
    };
    let changed = store
        .transaction(
            initial.sha(),
            &principal,
            "add check",
            &[write(
                "config.yaml",
                b"checks:\n  unit:\n    command: 'true'\n  write-only:\n    command: 'true'\n  review-only:\n    command: 'true'\n",
            )],
        )
        .unwrap();
    record_pass(db, "p", code.as_str(), changed.sha())
        .await
        .unwrap();
    record_pass(db, "p", code.as_str(), changed.sha())
        .await
        .unwrap();
    let prior = db.query_opt(
        format!("SELECT previous_code_sha,previous_config_sha FROM workspace_config_cadence_passes WHERE project_id='p' AND code_sha='{code}' AND config_sha=?1"),
        (changed.sha().to_string(),), |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
    ).await.unwrap().unwrap();
    assert_eq!(
        prior,
        (Some(code.as_str().into()), Some(initial.sha().into()))
    );
    let expected = changed.sha().to_string();
    assert_eq!(
        reconcile(&orch.checks_host(), db, "p").await.unwrap(),
        Some(expected.clone())
    );
    assert_eq!(
        reconcile(&orch.checks_host(), db, "p").await.unwrap(),
        Some(expected)
    );
    let lanes = vec![("unit".to_string(), "linux".to_string())];
    prepare_lanes(db, "p", changed.sha(), code.as_str(), &lanes)
        .await
        .unwrap();
    assert!(!settle(&orch.checks_host(), db, "p").await.unwrap());
    assert_eq!(
        reconcile(&orch.checks_host(), db, "p")
            .await
            .unwrap()
            .as_deref(),
        Some(changed.sha())
    );
    prepare_lanes(db, "p", changed.sha(), code.as_str(), &lanes)
        .await
        .unwrap();
    assert!(!settle(&orch.checks_host(), db, "p").await.unwrap());
    acknowledge(db, "p", initial.sha()).await.unwrap();
    assert_eq!(
        reconcile(&orch.checks_host(), db, "p")
            .await
            .unwrap()
            .as_deref(),
        Some(changed.sha())
    );
    let recipe = store
        .transaction(
            changed.sha(),
            &principal,
            "recipe",
            &[write("recipes/demo.yaml", b"recipe")],
        )
        .unwrap();
    assert_eq!(
        reconcile(&orch.checks_host(), db, "p")
            .await
            .unwrap()
            .as_deref(),
        Some(recipe.sha())
    );
    acknowledge(db, "p", changed.sha()).await.unwrap();
    assert_eq!(
        reconcile(&orch.checks_host(), db, "p")
            .await
            .unwrap()
            .as_deref(),
        Some(recipe.sha())
    );
    prepare_lanes(db, "p", recipe.sha(), code.as_str(), &lanes)
        .await
        .unwrap();
    let revision = ConfigRevision::WorkspaceCommit {
        project_id: "p".into(),
        sha: recipe.sha().into(),
    };
    use cairn_checks::main_cadence::Trigger;
    record_pass(db, "p", code.as_str(), recipe.sha())
        .await
        .unwrap();
    assert!(!config_only_reuse(
        orch,
        &canonical_repository,
        db,
        Trigger::ConfigChanged,
        &revision,
        code.as_str(),
        "unit",
        "linux",
        "inputs"
    )
    .await
    .unwrap());
    for trigger in [
        Trigger::Startup,
        Trigger::Heartbeat,
        Trigger::Merge,
        Trigger::DebtSettled,
    ] {
        assert!(!config_only_reuse(
            orch,
            &canonical_repository,
            db,
            trigger,
            &revision,
            code.as_str(),
            "unit",
            "linux",
            "inputs"
        )
        .await
        .unwrap());
    }
    assert!(!config_only_reuse(
        orch,
        &canonical_repository,
        db,
        Trigger::ConfigChanged,
        &ConfigRevision::InTreeCommit(code.as_str().into()),
        code.as_str(),
        "unit",
        "linux",
        "inputs"
    )
    .await
    .unwrap());
    let schema = cairn_checks::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64;
    db.execute(
        format!("INSERT INTO check_result_observations
         (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
          exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,duration_ms,
          job_id,cadence,output_tail,executor_id,verdict_platform,selection,deferred_count,
          config_source,config_project_id,config_store_sha)
         VALUES('source','p','{prior_code}','tree','unit','inputs','environment',
          0,'passed',1,1,'parser',?1,1,1,'main:p','manual','','executor','linux','full',0,'workspace','p',?2)"),
        (schema,changed.sha()),
    ).await.unwrap();
    for (id, cadence) in [
        ("direct-main", "main"),
        ("write-only", "write"),
        ("review-only", "review"),
    ] {
        db.execute(
            format!("INSERT INTO check_result_observations
             (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
              exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,duration_ms,
              job_id,cadence,output_tail,executor_id,verdict_platform,selection,deferred_count,
              config_source,config_project_id,config_store_sha)
             VALUES(?1,'p','{code}','tree',?1,'inputs','environment',
              0,'passed',1,1,'parser',?2,1,1,'main:p',?3,'','executor','linux','full',0,'workspace','p',?4)"),
            (id, schema, cadence, changed.sha()),
        ).await.unwrap();
    }
    assert!(config_only_reuse(
        orch,
        &canonical_repository,
        db,
        Trigger::ConfigChanged,
        &revision,
        code.as_str(),
        "direct-main",
        "linux",
        "inputs"
    )
    .await
    .unwrap());
    assert!(!config_only_reuse(
        orch,
        &canonical_repository,
        db,
        Trigger::ConfigChanged,
        &revision,
        code.as_str(),
        "direct-main",
        "linux",
        "changed-inputs"
    )
    .await
    .unwrap());
    for check in ["write-only", "review-only"] {
        assert!(!config_only_reuse(
            orch,
            &canonical_repository,
            db,
            Trigger::ConfigChanged,
            &revision,
            code.as_str(),
            check,
            "linux",
            "inputs"
        )
        .await
        .unwrap());
    }
    let chain = cairn_checks::main_ancestry::MainChain::from_log(code.as_str());
    let names = |executor: &str| executor.to_string();
    for check in ["direct-main", "write-only", "review-only"] {
        let lane = cairn_checks::cadence_rows::CadenceLane {
            counts: Vec::new(),
            compile_evidence: false,
            check: check.into(),
            platform: "linux".into(),
            notify: String::new(),
            verdict: cairn_checks::main_report::LaneVerdict::Exit,
        };
        let adopted = vec![check.to_string()];
        let row = cairn_checks::cadence_rows::latest_complete_row(
            db,
            "p",
            "demo",
            &lane,
            cairn_checks::cadence_rows::RowFilter {
                input_hash: Some("inputs"),
                workspace_project: Some("p"),
                main_chain: Some(&chain),
                adopted_observations: Some(&adopted),
                ..Default::default()
            },
            &names,
        )
        .await
        .unwrap();
        assert!(row.is_some(), "accepted cadence waiter lost coverage");
    }
    for check in ["write-only", "review-only"] {
        prepare_lanes(
            db,
            "p",
            recipe.sha(),
            code.as_str(),
            &[(check.into(), "linux".into())],
        )
        .await
        .unwrap();
        db.execute(
            format!("INSERT INTO check_result_workspace_aliases
             (project_id,commit_sha,config_store_sha,check_name,environment_fingerprint,result_schema_version,
              source_observation_id,tree_hash,input_hash,disposition,evaluated_at)
             VALUES('p','{code}',?1,?2,'environment',?3,?2,'target-tree','inputs','cached',2)"),
            (recipe.sha(), check, schema),
        ).await.unwrap();
        assert!(!settle(&orch.checks_host(), db, "p").await.unwrap());
    }
    prepare_lanes(db, "p", recipe.sha(), code.as_str(), &lanes)
        .await
        .unwrap();
    assert!(!settle(&orch.checks_host(), db, "p").await.unwrap());
    db.execute(
        format!("INSERT INTO check_result_workspace_aliases
         (project_id,commit_sha,config_store_sha,check_name,environment_fingerprint,result_schema_version,
          source_observation_id,tree_hash,input_hash,disposition,evaluated_at)
         VALUES('p','{code}',?1,'unit','environment',?2,'source','target-tree','inputs','cached',2)"),
        (recipe.sha(),schema),
    ).await.unwrap();
    let next_revision = ConfigRevision::WorkspaceCommit {
        project_id: "p".into(),
        sha: "next-config".into(),
    };
    record_pass(db, "p", code.as_str(), "next-config")
        .await
        .unwrap();
    assert!(config_only_reuse(
        orch,
        &canonical_repository,
        db,
        Trigger::ConfigChanged,
        &next_revision,
        code.as_str(),
        "unit",
        "linux",
        "inputs"
    )
    .await
    .unwrap());
    record_pass(db, "p", "new-code", "merged-config")
        .await
        .unwrap();
    let merged = ConfigRevision::WorkspaceCommit {
        project_id: "p".into(),
        sha: "merged-config".into(),
    };
    assert!(!config_only_reuse(
        orch,
        &canonical_repository,
        db,
        Trigger::ConfigChanged,
        &merged,
        "new-code",
        "unit",
        "linux",
        "inputs"
    )
    .await
    .unwrap());
    assert!(!config_only_reuse(
        orch,
        &canonical_repository,
        db,
        Trigger::Heartbeat,
        &next_revision,
        code.as_str(),
        "unit",
        "linux",
        "inputs"
    )
    .await
    .unwrap());
    assert!(settle(&orch.checks_host(), db, "p").await.unwrap());
    assert_eq!(reconcile(&orch.checks_host(), db, "p").await.unwrap(), None);
    let recipe_only = store
        .transaction(
            recipe.sha(),
            &principal,
            "another recipe",
            &[write("recipes/demo.yaml", b"next")],
        )
        .unwrap();
    assert_eq!(reconcile(&orch.checks_host(), db, "p").await.unwrap(), None);
    let mut config = recipe_only.file("config.yaml").unwrap().unwrap();
    config.extend_from_slice(
        b"\ncontribution:\n  checks:\n    - name: pre-publish\n      command: 'true'\n",
    );
    let contribution_only = store
        .transaction(
            recipe_only.sha(),
            &principal,
            "contribution policy",
            &[write("config.yaml", &config)],
        )
        .unwrap();
    assert_ne!(contribution_only.sha(), recipe_only.sha());
    assert_eq!(
        projection(&recipe_only).unwrap(),
        projection(&contribution_only).unwrap(),
        "contribution-only publication must not change the checks projection"
    );
    assert_eq!(reconcile(&orch.checks_host(), db, "p").await.unwrap(), None);

    let unrelated = store
        .transaction(
            contribution_only.sha(),
            &principal,
            "another check",
            &[write(
                "config.yaml",
                b"checks:\n  unit:\n    command: 'true'\n  other:\n    command: 'true'\n",
            )],
        )
        .unwrap();
    for (sha, triggers) in [
        (
            recipe_only.sha(),
            vec![Trigger::Startup, Trigger::Heartbeat, Trigger::Merge],
        ),
        (
            unrelated.sha(),
            vec![Trigger::ConfigChanged, Trigger::Startup, Trigger::Heartbeat],
        ),
    ] {
        let revision = ConfigRevision::WorkspaceCommit {
            project_id: "p".into(),
            sha: sha.into(),
        };
        if sha == unrelated.sha() {
            assert_eq!(
                reconcile(&orch.checks_host(), db, "p")
                    .await
                    .unwrap()
                    .as_deref(),
                Some(sha)
            );
        }
        prepare_lanes(db, "p", sha, code.as_str(), &lanes)
            .await
            .unwrap();
        for trigger in triggers {
            let context = cairn_checks::main_cadence::PassContext {
                project_id: "p",
                project_key: "demo",
                repo_path: fixture.repo.to_str().unwrap(),
                default_branch: "main",
                repository: &canonical_repository,
                commit: code.as_str(),
                governing_revision: &revision,
                cache_capture: None,
                trigger,
                independent: false,
            };
            let lane = cairn_checks::cadence_rows::CadenceLane {
                counts: Vec::new(),
                compile_evidence: false,
                check: "unit".into(),
                platform: "linux".into(),
                notify: String::new(),
                verdict: cairn_checks::main_report::LaneVerdict::Exit,
            };
            let attempt = cairn_checks::main_cadence::attempt_lane(
                &orch.checks_host(),
                db.clone(),
                &context,
                &lane,
                Ok(seal_lane(
                    orch,
                    db.clone(),
                    cairn_checks::run::snapshot::CheckContractSnapshot::for_cadence_test(
                        orch, "linux",
                    ),
                )),
            )
            .await;
            let cairn_checks::main_cadence::LaneAttempt::Covered(row) = attempt else {
                panic!("unchanged effective inputs did not cover {trigger:?}");
            };
            assert_eq!(row.id, "source");
            assert_eq!(row.cadence, "manual");
            assert_eq!(row.commit, prior_code);
            assert_eq!(
                row.governing_revision,
                Some(ConfigRevision::WorkspaceCommit {
                    project_id: "p".into(),
                    sha: changed.sha().into(),
                })
            );
            assert_eq!(db.query_opt_text(
                format!("SELECT source_observation_id FROM check_result_workspace_aliases
                 WHERE project_id='p' AND commit_sha='{code}' AND config_store_sha=?1 AND check_name='unit'"),
                (sha.to_string(),),
            ).await.unwrap().as_deref(), Some("source"));
        }
        assert_eq!(
            settle(&orch.checks_host(), db, "p").await.unwrap(),
            sha == unrelated.sha()
        );
    }
    assert_eq!(
        db.query_opt_text("SELECT id FROM check_requests LIMIT 1", (),)
            .await
            .unwrap(),
        None,
        "covered passes submitted execution"
    );
    let setup = store
        .transaction(
            unrelated.sha(),
            &principal,
            "preparation",
            &[write(
                "config.yaml",
                b"checks:\n  unit:\n    command: 'true'\nsetupCommands: [prepare]\n",
            )],
        )
        .unwrap();
    assert_eq!(
        reconcile(&orch.checks_host(), db, "p")
            .await
            .unwrap()
            .as_deref(),
        Some(setup.sha())
    );
    prepare_lanes(db, "p", setup.sha(), code.as_str(), &lanes)
        .await
        .unwrap();
    db.execute(
        format!("INSERT INTO check_result_observations
         (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
          exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,duration_ms,
          job_id,cadence,output_tail,executor_id,verdict_platform,selection,deferred_count,
          config_source,config_project_id,config_store_sha)
         VALUES('noncacheable','p','{code}','tree','unit','fresh-only','environment',
          0,'passed',1,0,'parser',?1,3,1,'main:p','main','','executor','linux','full',0,'workspace','p',?2)"),
        (schema, setup.sha()),
    ).await.unwrap();
    let revision = ConfigRevision::WorkspaceCommit {
        project_id: "p".into(),
        sha: setup.sha().into(),
    };
    let context = cairn_checks::main_cadence::PassContext {
        project_id: "p",
        project_key: "demo",
        repository: &canonical_repository,
        repo_path: fixture.repo.to_str().unwrap(),
        default_branch: "main",
        commit: code.as_str(),
        governing_revision: &revision,
        cache_capture: None,
        trigger: Trigger::ConfigChanged,
        independent: false,
    };
    let lane = cairn_checks::cadence_rows::CadenceLane {
        counts: Vec::new(),
        compile_evidence: false,
        check: "unit".into(),
        platform: "linux".into(),
        notify: String::new(),
        verdict: cairn_checks::main_report::LaneVerdict::Exit,
    };
    let wrong_repository = cairn_checks::main_cadence::PassContext {
        repository: &fixture.repo,
        ..context
    };
    assert!(cairn_checks::main_cadence::workspace_complete_row(
        &orch.checks_host(),
        db,
        &wrong_repository,
        &lane,
        None,
        Some(setup.sha()),
        cairn_checks::main_cadence::WorkspaceEvidence::Completion,
    )
    .await
    .is_err());
    assert!(cairn_checks::main_cadence::workspace_complete_row(
        &orch.checks_host(),
        db,
        &context,
        &lane,
        Some("fresh-only"),
        Some(setup.sha()),
        cairn_checks::main_cadence::WorkspaceEvidence::Reuse,
    )
    .await
    .unwrap()
    .is_none());
    db.execute(
        format!("INSERT INTO check_result_workspace_aliases
         (project_id,commit_sha,config_store_sha,check_name,environment_fingerprint,result_schema_version,
          source_observation_id,tree_hash,input_hash,disposition,evaluated_at)
         VALUES('p','{code}',?1,'unit','environment',?2,'noncacheable','tree','fresh-only','cached',4)"),
        (initial.sha(), schema),
    ).await.unwrap();
    assert!(
        cairn_checks::main_cadence::workspace_complete_row(
            &orch.checks_host(),
            db,
            &context,
            &lane,
            None,
            Some(initial.sha()),
            cairn_checks::main_cadence::WorkspaceEvidence::Completion,
        )
        .await
        .unwrap()
        .is_none(),
        "nonreusable alias or wrong fresh target finished intent"
    );
    prepare_lanes(db, "p", setup.sha(), code.as_str(), &lanes)
        .await
        .unwrap();
    let mut later_contract =
        cairn_checks::run::snapshot::CheckContractSnapshot::for_cadence_test(orch, "linux");
    later_contract.context.input_hash = "later-baseline-findings".into();
    assert!(cairn_checks::main_cadence::workspace_complete_row(
        &orch.checks_host(),
        db,
        &context,
        &lane,
        Some(&later_contract.context.input_hash),
        Some(setup.sha()),
        cairn_checks::main_cadence::WorkspaceEvidence::Reuse,
    )
    .await
    .unwrap()
    .is_none());
    assert!(settle(&orch.checks_host(), db, "p").await.unwrap());
    acknowledge(db, "p", setup.sha()).await.unwrap();
    let bad = store
        .transaction(
            setup.sha(),
            &principal,
            "invalid config",
            &[write("config.yaml", b"checks: [")],
        )
        .unwrap();
    assert!(reconcile(&orch.checks_host(), db, "p").await.is_err());
    cairn_checks::main_cadence::spawn_all_current(
        &orch.checks_host(),
        cairn_checks::main_cadence::Trigger::Heartbeat,
    )
    .await;
    let flight = orch.main_cadence.lock().unwrap().in_flight("p").unwrap();
    assert!(flight.resolving.is_some());
    assert!(flight.lanes.is_empty());
    let failure = cairn_checks::main_cadence::run_pass(
        &orch.checks_host(),
        "p",
        fixture.repo.to_str().unwrap(),
        "main",
        cairn_checks::main_cadence::Trigger::ConfigChanged.into(),
        &cairn_checks::main_cadence::LaneScope::All,
    )
    .await
    .unwrap_err();
    assert!(!failure.cause.is_empty());
    let cursor = db
        .query_opt_text(
            "SELECT reconciled_sha FROM workspace_config_cadence WHERE project_id='p'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(cursor.as_deref(), Some(setup.sha()));
    assert_ne!(bad.sha(), setup.sha());
}
