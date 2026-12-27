use cairn_config::project_source::ConfigRevision;
use cairn_core::execution::cache::OwnedHeadVerdictKeys;
use cairn_core::execution::checks_status::projection_testing::{
    captured_keys, captured_keys_under, captured_whole_suite_keys, Fixture,
};
use cairn_core::execution::checks_status::*;
use cairn_core::execution::checks_turn_end::WavePlan;
use cairn_core_base::storage::RowExt;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use cairn_core_base::jj::tests::{git, git_stdout, init_project, jj_bin};

#[tokio::test]
async fn exact_base_conflict_hides_a_cached_green_but_coordinate_mismatches_do_not() {
    use cairn_core::internal::orchestrator::base_advance::preparation::{
        prepare_branch, PreparationPurpose, PreparationRefusal, PreparationRequest,
    };
    let Some(bin) = jj_bin() else { return };
    let mut f = Fixture::new("migrations").await;
    f.orch.jj_binary_path = bin.clone();
    let repo = f.root.path().join("repo");
    std::fs::create_dir_all(repo.join(".cairn")).unwrap();
    std::fs::create_dir_all(repo.join("src-tauri/turso_migrations")).unwrap();
    init_project(&repo);
    std::fs::write(repo.join(".cairn/config.yaml"),
            "checks:\n  migrations:\n    command: bun run check:migrations\n    executor: {requiredToolchains: [bun]}\n    when: review\n    policy: gate\n    baseRelative: true\n    impact: [src-tauri/**]\n").unwrap();
    let path = repo.join("src-tauri/turso_migrations/0291_shared.sql");
    std::fs::write(&path, "original\n").unwrap();
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-qm", "contract and shared input"]);
    let original_base = git_stdout(&repo, &["rev-parse", "HEAD"]);
    git(&repo, &["checkout", "-qb", "review-branch"]);
    std::fs::write(&path, "branch\n").unwrap();
    git(&repo, &["commit", "-qam", "branch work"]);
    let head = git_stdout(&repo, &["rev-parse", "HEAD"]);
    git(&repo, &["checkout", "main"]);
    std::fs::write(&path, "base\n").unwrap();
    git(&repo, &["commit", "-qam", "new conflicting base"]);
    let base = git_stdout(&repo, &["rev-parse", "HEAD"]);
    f.db.execute(
        "UPDATE projects SET repo_path=?1,default_branch='main' WHERE id='project-a'",
        (repo.to_string_lossy().into_owned(),),
    )
    .await
    .unwrap();
    cairn_core::projects::library_trust::trust_for_test(&f.db, "project-a").await;
    f.db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('issue-a','project-a',1,'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('exec-a','r','issue-a','project-a','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,base_branch,created_at,updated_at)
               VALUES('job-a','project-a','issue-a','exec-a','running','builder','builder','review-branch','main',1,1);"
        ).await.unwrap();
    f.tools = cairn_checkenv::expected_toolchain_identity_in(&repo);
    let jj = cairn_core_base::jj::environment(&bin, &f.orch.config_dir);
    let store = cairn_core_base::jj::coordinate_repository(&jj, &f.orch.config_dir, &repo).unwrap();
    let keys = captured_keys(&f, &jj, &store, &head, &original_base);
    f.observe(&keys, true, "green-before-conflict");
    let green = node_check_statuses(&f.orch, "job-a").await.unwrap();
    assert_eq!(green[0].state, NodeCheckState::Passed);
    let read = landing_check_read(&f.orch, "job-a").await;
    assert_eq!(read.statuses.unwrap()[0].state, NodeCheckState::Passed);
    assert_eq!(read.base_conflict, None);
    assert_eq!(read.head, Some(("review-branch".to_string(), head.clone())));
    for purpose in [PreparationPurpose::Check, PreparationPurpose::Run] {
        let refusal = prepare_branch(
            &f.orch,
            PreparationRequest::new("project-a", "review-branch", Some("job-a".into()), purpose),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(refusal, PreparationRefusal::Conflict(_)),
            "{refusal}"
        );
        assert_eq!(
            cairn_vcs::resolve_coordinate(&store, "review-branch")
                .await
                .unwrap(),
            head
        );
        let blocked = node_check_statuses(&f.orch, "job-a").await.unwrap();
        let status = &blocked[0];
        assert_eq!(status.state, NodeCheckState::Pending);
        let annotation = format_status_annotation(status).unwrap();
        for expected in [base.as_str(), "0291_shared.sql"] {
            assert!(
                annotation.to_lowercase().contains(&expected.to_lowercase()),
                "{annotation}"
            );
        }
        assert!(status.observation_id.is_none());
        assert!(status.ran_at.is_none());
        assert!(status.cached.is_none());
        assert!(status.parser.is_none());
        assert!(status.passed.is_none());
        assert!(status.failed.is_none());
        assert!(status.evidence.is_none());
        assert!(status.failure_kind.is_none());
        let read = landing_check_read(&f.orch, "job-a").await;
        let diagnostic = current_base_conflict(&f.orch, "job-a").await;
        assert!(diagnostic.is_some());
        assert_eq!(read.base_conflict, diagnostic);
        let read_status = &read.statuses.as_ref().unwrap()[0];
        assert_eq!(read_status.state, NodeCheckState::Pending);
        assert_eq!(
            format_status_annotation(read_status),
            format_status_annotation(status)
        );
        assert_eq!(read.head, Some(("review-branch".to_string(), head.clone())));
    }
    for (column, wrong) in [
        ("observed_tip", original_base.as_str()),
        ("destination_commit", original_base.as_str()),
        ("target_branch", "different-base"),
        ("store_path", "/different/store"),
        ("outcome_kind", "conflict"),
    ] {
        let table = if matches!(column, "observed_tip" | "outcome_kind") {
            "jj_reconcile_items"
        } else {
            "jj_reconcile_intents"
        };
        let original = if column == "observed_tip" {
            head.as_str()
        } else if column == "destination_commit" {
            base.as_str()
        } else if column == "target_branch" {
            "main"
        } else if column == "outcome_kind" {
            "check_conflict"
        } else {
            store.to_str().unwrap()
        };
        f.db.execute(format!("UPDATE {table} SET {column}=?1"), (wrong,))
            .await
            .unwrap();
        assert_eq!(
            node_check_statuses(&f.orch, "job-a").await.unwrap(),
            green,
            "a different {column} must leave the green alone"
        );
        f.db.execute(format!("UPDATE {table} SET {column}=?1"), (original,))
            .await
            .unwrap();
    }
    let rows = current_verdict_rows(
        f.db.clone(),
        "project-a",
        &f.checks,
        Some(keys.keys()),
        &HashMap::new(),
    );
    assert_eq!(rows.len(), 1, "the original green remains in history");
    assert!(rows[0].row.passed);
}

#[tokio::test]
async fn an_own_checks_wait_follows_its_wave_through_its_own_open_turn() {
    use cairn_core::execution::checks_settlement::{ChecksTarget, Settlement};
    use cairn_core::internal::runs::durable_suspend::{Condition, Record};
    use cairn_core::internal::runs::owned_wait::{own_checks_condition, trigger};
    let Some(bin) = jj_bin() else { return };
    let mut f = Fixture::new("validate").await;
    f.orch.jj_binary_path = bin.clone();
    let yaml = "command: echo ok\nwhen: review\ntree: impact\nbaseRelative: true\nimpact: [input.txt]\nexecutor: {requiredToolchains: [bun]}\n";
    f.checks = HashMap::from([("validate".into(), serde_yaml::from_str(yaml).unwrap())]);
    let repo = f.root.path().join("repo");
    std::fs::create_dir_all(repo.join(".cairn")).unwrap();
    init_project(&repo);
    let config = yaml
        .lines()
        .map(|line| format!("    {line}\n"))
        .collect::<String>();
    std::fs::write(
        repo.join(".cairn/config.yaml"),
        format!("checks:\n  validate:\n{config}"),
    )
    .unwrap();
    std::fs::write(repo.join("input.txt"), "base").unwrap();
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-qm", "contract"]);
    let base = git_stdout(&repo, &["rev-parse", "HEAD"]);
    git(&repo, &["checkout", "-qb", "review-branch"]);
    std::fs::write(repo.join("input.txt"), "head").unwrap();
    git(&repo, &["commit", "-qam", "the judged change"]);
    let head = git_stdout(&repo, &["rev-parse", "HEAD"]);
    f.db.execute(
        "UPDATE projects SET repo_path=?1,default_branch='main' WHERE id='project-a'",
        (repo.to_string_lossy().into_owned(),),
    )
    .await
    .unwrap();
    cairn_core::projects::library_trust::trust_for_test(&f.db, "project-a").await;
    f.db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('issue-a','project-a',1,'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('exec-a','r','issue-a','project-a','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,base_branch,created_at,updated_at)
               VALUES('job-a','project-a','issue-a','exec-a','running','builder','builder','review-branch','main',1,1);
             INSERT INTO sessions (id,job_id,status,backend_id,created_at,updated_at)
               VALUES ('session-a','job-a','open','handle-a',1,1);
             INSERT INTO runs (id,issue_id,project_id,job_id,status,session_id,created_at,updated_at)
               VALUES ('run-a','issue-a','project-a','job-a','live','session-a',1,1);
             INSERT INTO turns (id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES ('turn-a','session-a','run-a','job-a',1,'running','initial',1,1);
             UPDATE jobs SET current_session_id='session-a', current_turn_id='turn-a' WHERE id='job-a';",
        ).await.unwrap();
    f.tools = cairn_checkenv::expected_toolchain_identity_in(&repo);
    let jj = cairn_core_base::jj::environment(&bin, &f.orch.config_dir);
    let store = cairn_core_base::jj::coordinate_repository(&jj, &f.orch.config_dir, &repo).unwrap();
    let keys = captured_keys(&f, &jj, &store, &head, &base);
    let target = ChecksTarget {
        uri: "cairn://p/P/1/1/builder/checks".into(),
        job_id: "job-a".into(),
        label: "builder".into(),
    };
    let record = |condition: Condition| Record {
        id: "wait-own".into(),
        job_id: "job-a".into(),
        run_id: "run-a".into(),
        session_id: "session-a".into(),
        turn_id: "turn-a".into(),
        tool_use_id: "tool-a".into(),
        condition,
        deadline: None,
        created: chrono::Utc::now().timestamp_millis(),
    };

    let Err(refusal) = own_checks_condition(&f.orch, target.clone(), None, None).await else {
        panic!("a lane owed a verdict with no wave in flight must be refused");
    };
    assert!(
        refusal.starts_with("Nothing is armed on your own check lanes yet: validate"),
        "{refusal}"
    );

    f.orch.begin_write_checks("job-a");
    let Ok((condition, ..)) = own_checks_condition(&f.orch, target.clone(), None, None).await
    else {
        panic!("a wave in flight arms the own wait");
    };
    assert!(matches!(condition, Condition::Checks { own: true, .. }));
    let waiting =
        cairn_common::task::spawn(trigger(f.orch.clone(), f.db.clone(), record(condition)));
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(!waiting.is_finished(), "the wave is still in flight");

    f.observe(&keys, true, "review-pass");
    f.orch.end_write_checks("job-a");
    f.orch
        .invalidate_node_check_status("job-a", "test-own-wait");
    let live =
        cairn_core::execution::checks_settlement::node_checks_settlement(&f.orch, "job-a", None)
            .await
            .unwrap();
    assert!(matches!(live.settlement, Settlement::Moving(_)));
    let answer = tokio::time::timeout(std::time::Duration::from_secs(30), waiting)
        .await
        .expect("the own wait resolves once its wave lands")
        .unwrap()
        .unwrap();
    let answer: serde_json::Value = serde_json::from_str(&answer).unwrap();
    assert_eq!(answer["verdict"], "passed", "{answer}");

    let Ok((condition, ..)) = own_checks_condition(&f.orch, target.clone(), None, None).await
    else {
        panic!("every verdict in hand arms the own wait");
    };
    let answer = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        trigger(f.orch.clone(), f.db.clone(), record(condition)),
    )
    .await
    .expect("with every verdict in hand the first poll answers")
    .unwrap();
    let answer: serde_json::Value = serde_json::from_str(&answer).unwrap();
    assert_eq!(answer["verdict"], "passed", "{answer}");

    use cairn_core::execution::checks_settlement::node_checks_settlement_for_waiter;
    f.db.execute_script(
            "INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,parent_job_id,created_at,updated_at)
               VALUES('job-task','project-a','issue-a','exec-a','running','task','task','job-a',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,parent_job_id,created_at,updated_at)
               VALUES('job-grand','project-a','issue-a','exec-a','running','grand','grand','job-task',1,1);",
        )
        .await
        .unwrap();
    let spawn = |id: &str, parent: &str, turn: &str, child: &str, background: bool| {
        let packet: cairn_core::models::DelegatedWorkPacket =
            serde_json::from_value(serde_json::json!({
                "id": id,
                "parentJobId": parent,
                "parentTurnId": turn,
                "origin": "task_tool",
                "title": "Explore",
                "problemStatement": "x",
                "agentConfigId": "Explore",
                "ownership": { "cwd": "/tmp" },
                "outputContract": { "schemaType": "return" },
                "status": "running",
                "resultArtifactJobId": child,
                "background": background,
                "createdAt": 0
            }))
            .unwrap();
        let db = f.db.clone();
        async move {
            cairn_workflow::delegated_packets::insert_db(&db, "exec-a", &packet)
                .await
                .unwrap();
        }
    };
    spawn("pkt-task", "job-a", "turn-a", "job-task", false).await;
    f.db.execute_script(
            "INSERT INTO sessions (id,job_id,status,backend_id,created_at,updated_at)
               VALUES ('session-task','job-task','open','handle-task',1,1);
             INSERT INTO turns (id,session_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES ('turn-task','session-task','job-task',1,'running','initial',1,1);
             UPDATE jobs SET current_session_id='session-task', current_turn_id='turn-task' WHERE id='job-task';",
        )
        .await
        .unwrap();
    let read = |waiter: &'static str| {
        let orch = f.orch.clone();
        async move {
            orch.invalidate_node_check_status("job-a", "test-descendant-wait");
            let (snapshot, parked) =
                node_checks_settlement_for_waiter(&orch, "job-a", None, waiter)
                    .await
                    .unwrap();
            (snapshot.settlement.is_settled(), parked)
        }
    };
    assert_eq!(
        read("job-grand").await,
        (false, false),
        "the node is running"
    );

    f.db.execute(
        "UPDATE turns SET state='yielded', yield_reason='permission' WHERE id='turn-a'",
        (),
    )
    .await
    .unwrap();
    assert_eq!(
        read("job-grand").await,
        (false, false),
        "parked on an approval, the node resumes without its task"
    );

    f.db.execute(
        "UPDATE turns SET yield_reason='dependency_wait' WHERE id='turn-a'",
        (),
    )
    .await
    .unwrap();
    assert_eq!(read("job-task").await, (true, true), "parked on the task");
    assert_eq!(
        read("job-grand").await,
        (false, false),
        "the task is running, so it can return without its own task"
    );
    f.db.execute(
        "UPDATE turns SET state='yielded', yield_reason='dependency_wait' WHERE id='turn-task'",
        (),
    )
    .await
    .unwrap();
    spawn("pkt-grand-bg", "job-task", "turn-task", "job-grand", true).await;
    assert_eq!(
        read("job-grand").await,
        (false, false),
        "a background hop: the task returns without its grandchild"
    );
    spawn("pkt-grand", "job-task", "turn-task", "job-grand", false).await;
    assert_eq!(
        read("job-grand").await,
        (true, true),
        "every hop is a live blocking dependency"
    );
    assert_eq!(
        read("job-a").await,
        (false, false),
        "the node is not parked on itself"
    );
    let stranger =
        cairn_core::execution::checks_settlement::node_checks_settlement(&f.orch, "job-a", None)
            .await
            .unwrap();
    assert!(
        matches!(stranger.settlement, Settlement::Moving(_)),
        "a waiter the node does not wait on still waits for its turn"
    );
    let descendant = Record {
        id: "wait-descendant".into(),
        job_id: "job-grand".into(),
        ..record(Condition::Checks {
            uri: target.uri.clone(),
            job_id: "job-a".into(),
            suite: Some("validate".into()),
            own: false,
        })
    };
    let answer = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        trigger(f.orch.clone(), f.db.clone(), descendant),
    )
    .await
    .expect("the descendant's first poll answers")
    .unwrap();
    let answer: serde_json::Value = serde_json::from_str(&answer).unwrap();
    assert_eq!(answer["verdict"], "passed", "{answer}");
    assert!(
        answer["targetTurn"]
            .as_str()
            .is_some_and(|why| why.contains("parked on the sub-agent task")),
        "{answer}"
    );
}

#[tokio::test]
async fn a_same_key_manual_run_cannot_displace_the_write_verdict_at_its_head() {
    let Some(bin) = jj_bin() else { return };
    let mut f = Fixture::new("validate").await;
    f.orch.jj_binary_path = bin.clone();
    let yaml = "command: echo ok\nwhen: write\ntree: impact\nbaseRelative: true\nimpact: [input.txt]\nexecutor: {requiredToolchains: [bun]}\n";
    f.checks = HashMap::from([("validate".into(), serde_yaml::from_str(yaml).unwrap())]);
    let repo = f.root.path().join("repo");
    std::fs::create_dir_all(repo.join(".cairn")).unwrap();
    init_project(&repo);
    let config = yaml
        .lines()
        .map(|line| format!("    {line}\n"))
        .collect::<String>();
    std::fs::write(
        repo.join(".cairn/config.yaml"),
        format!("checks:\n  validate:\n{config}"),
    )
    .unwrap();
    std::fs::write(repo.join("input.txt"), "base").unwrap();
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-qm", "contract"]);
    let base = git_stdout(&repo, &["rev-parse", "HEAD"]);
    git(&repo, &["checkout", "-qb", "review-branch"]);
    std::fs::write(repo.join("input.txt"), "head").unwrap();
    git(&repo, &["commit", "-qam", "the judged change"]);
    let head = git_stdout(&repo, &["rev-parse", "HEAD"]);

    git(&repo, &["checkout", "-qb", "landing", &base]);
    std::fs::write(repo.join("unrelated.txt"), "other change").unwrap();
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-qm", "the target advanced"]);
    let target = git_stdout(&repo, &["rev-parse", "HEAD"]);
    git(&repo, &["cherry-pick", &head]);
    let landed = git_stdout(&repo, &["rev-parse", "HEAD"]);
    f.db.execute(
        "UPDATE projects SET repo_path=?1,default_branch='main' WHERE id='project-a'",
        (repo.to_string_lossy().into_owned(),),
    )
    .await
    .unwrap();
    cairn_core::projects::library_trust::trust_for_test(&f.db, "project-a").await;
    f.db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('issue-a','project-a',1,'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('exec-a','r','issue-a','project-a','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,base_branch,created_at,updated_at)
               VALUES('job-a','project-a','issue-a','exec-a','running','builder','builder','review-branch','main',1,1);",
        ).await.unwrap();

    f.tools = cairn_checkenv::expected_toolchain_identity_in(&repo);
    let jj = cairn_core_base::jj::environment(&bin, &f.orch.config_dir);
    let store = cairn_core_base::jj::coordinate_repository(&jj, &f.orch.config_dir, &repo).unwrap();
    let judged = captured_keys(&f, &jj, &store, &head, &base);
    let carried = captured_keys(&f, &jj, &store, &landed, &target);
    assert_eq!(judged.input_hashes, carried.input_hashes);
    assert_ne!(judged.tree_hash, carried.tree_hash);
    f.observe_at_cadence(&judged, true, "write-pass", "write");
    for (passed, id) in [(true, "manual-pass"), (false, "manual-fail")] {
        let expected = std::mem::replace(&mut f.tools, "rustc=foreign;bun=foreign".into());
        f.observe_at_cadence(&carried, passed, id, "manual");
        f.tools = expected;
        let cached =
            f.db.query_one(
                "SELECT source_observation_id FROM check_result_cache WHERE check_name='validate'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(cached, id);
        f.orch
            .invalidate_node_check_status("job-a", "test-same-key-overwrite");
        let statuses = node_check_statuses_at_head(&f.orch, "job-a", &head)
            .await
            .unwrap();
        let settlement = cairn_core::execution::checks_settlement::node_checks_settlement(
            &f.orch, "job-a", None,
        )
        .await
        .unwrap();
        let snapshot = cairn_core::merge_requests::lane_snapshot::lane_snapshot_for_test(
            &f.orch, &f.db, "job-a", &head, &landed,
        )
        .await;
        for projected in [&statuses, &settlement.statuses] {
            assert_eq!(projected.len(), 1);
            assert_eq!(projected[0].state, NodeCheckState::Passed);
            assert_eq!(projected[0].observation_id.as_deref(), Some("write-pass"));
        }
        assert_eq!(snapshot["unverified"], serde_json::json!([]));
        assert_eq!(snapshot["systematicChecks"][0]["state"], "passed");
        assert_eq!(
            snapshot["systematicChecks"][0]["observation"]["id"],
            "write-pass"
        );
    }

    let mut different_inputs = judged.clone();
    different_inputs
        .input_hashes
        .insert("validate".into(), "another-key".into());
    f.observe_at_cadence(&different_inputs, true, "different-key-pass", "write");
    f.orch
        .invalidate_node_check_status("job-a", "test-alias-key-mismatch");
    let status = node_check_statuses_at_head(&f.orch, "job-a", &head)
        .await
        .unwrap();
    assert_eq!(status[0].state, NodeCheckState::Pending);
    assert!(status[0].observation_id.is_none());
    let snapshot = cairn_core::merge_requests::lane_snapshot::lane_snapshot_for_test(
        &f.orch, &f.db, "job-a", &head, &landed,
    )
    .await;
    assert_eq!(
        snapshot["systematicChecks"][0]["noVerdict"]["reason"],
        "neverRan"
    );
    assert_eq!(snapshot["unverified"], serde_json::json!(["validate"]));

    f.observation_platform = "plan9".into();
    f.observe_at_cadence(&judged, true, "foreign-platform-pass", "write");
    for cache_present in [true, false] {
        if !cache_present {
            f.db.execute(
                    "DELETE FROM check_result_cache WHERE source_observation_id='foreign-platform-pass'",
                    (),
                ).await.unwrap();
        }
        let status = node_check_statuses_at_head(&f.orch, "job-a", &head)
            .await
            .unwrap();
        assert_eq!(status[0].state, NodeCheckState::Pending);
        assert!(status[0].observation_id.is_none());
    }
}

#[tokio::test]
async fn a_waiter_reads_the_planned_head_after_a_squash_landing_moved_the_branch() {
    let Some(bin) = jj_bin() else { return };
    let mut f = Fixture::new("lint-a").await;
    f.orch.jj_binary_path = bin.clone();
    let repo = f.root.path().join("repo");
    for dir in [".cairn", "src", "docs"] {
        std::fs::create_dir_all(repo.join(dir)).unwrap();
    }
    init_project(&repo);
    let mut config = "checks:\n".to_string();
    f.checks.clear();
    for (name, impact) in [
        ("lint-a", "src/**"),
        ("tests-b", "src/**"),
        ("docs-c", "docs/**"),
    ] {
        let yaml = format!(
                "command: bun run {name}\nwhen: review\npolicy: advisory\nimpact: ['{impact}']\nexecutor: {{requiredToolchains: [bun]}}\n"
            );
        f.checks
            .insert(name.into(), serde_yaml::from_str(&yaml).unwrap());
        config.push_str(&format!("  {name}:\n"));
        for line in yaml.lines() {
            config.push_str(&format!("    {line}\n"));
        }
    }
    std::fs::write(repo.join(".cairn/config.yaml"), config).unwrap();
    std::fs::write(repo.join("src/lib.txt"), "one").unwrap();
    std::fs::write(repo.join("docs/guide.txt"), "guide").unwrap();
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-qm", "contract"]);
    let base = git_stdout(&repo, &["rev-parse", "HEAD"]);
    git(&repo, &["checkout", "-qb", "review-branch"]);
    std::fs::write(repo.join("src/lib.txt"), "two").unwrap();
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-qm", "the judged change"]);
    let head = git_stdout(&repo, &["rev-parse", "HEAD"]);

    let recipe = serde_json::json!({
            "recipe": {
                "id": "r", "name": "Recipe", "description": null, "trigger": "manual",
                "nodes": [{"id": "builder", "nodeType": "agent", "name": "Builder", "position": {"x": 0.0, "y": 0.0}}],
                "edges": []
            },
            "agents": {}, "skills": {},
            "triggerContext": {"issueId": "issue-a", "projectId": "project-a", "triggerType": "manual"},
            "createdAt": 1
        })
        .to_string();
    f.db.execute(
        "UPDATE projects SET repo_path=?1 WHERE id='project-a'",
        (repo.to_string_lossy().into_owned(),),
    )
    .await
    .unwrap();
    cairn_core::projects::library_trust::trust_for_test(&f.db, "project-a").await;
    f.db.execute(
        "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('issue-a','project-a',1,'I','active',1,1)",
        (),
    )
    .await
    .unwrap();
    f.db.execute(
        "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,snapshot,started_at,seq)
               VALUES('exec-a','r','issue-a','project-a','running',?1,1,1)",
        (recipe,),
    )
    .await
    .unwrap();
    f.db.execute_script(
            "INSERT INTO jobs(id,project_id,issue_id,execution_id,recipe_node_id,status,node_name,uri_segment,branch,base_branch,created_at,updated_at)
               VALUES('job-a','project-a','issue-a','exec-a','builder','complete','builder','builder','review-branch','main',1,1);",
        )
        .await
        .unwrap();

    f.tools = cairn_checkenv::expected_toolchain_identity_in(&repo);
    let jj = cairn_core_base::jj::environment(&bin, &f.orch.config_dir);
    let store = cairn_core_base::jj::coordinate_repository(&jj, &f.orch.config_dir, &repo).unwrap();
    let judged = captured_keys(&f, &jj, &store, &head, &base);
    let plan = WavePlan {
        changed_paths: None,
        base_lint: None,
        capture: None,
        governing_revision: None,
        head: head.clone(),
        base: base.clone(),
        tree_hash: judged.tree_hash.clone(),
        checks: f.checks.clone(),
        applicable_names: HashSet::from(["lint-a".into(), "tests-b".into()]),
        whole_suite_hashes: Default::default(),
        input_hashes: judged.input_hashes.clone(),
        expected_toolchain: judged.expected_toolchain.clone(),
        unsupported: BTreeMap::new(),
    };
    f.db.execute(
            "INSERT INTO turn_end_check_attempts(id,job_id,state,reason,sealed_commit,plan_json,created_at,updated_at)
               VALUES('wave-1','job-a','completed','check wave completed',?1,?2,1,1)",
            (head.clone(), serde_json::to_string(&plan).unwrap()),
        )
        .await
        .unwrap();
    f.name = "lint-a".into();
    f.observe(&judged, true, "lint-a-pass");

    git(&repo, &["checkout", "-q", "main"]);
    git(&repo, &["merge", "-q", "--squash", "review-branch"]);
    git(&repo, &["commit", "-qm", "squash of the judged change"]);
    let landed = git_stdout(&repo, &["rev-parse", "HEAD"]);
    git(&repo, &["update-ref", "refs/heads/review-branch", &landed]);
    cairn_core_base::jj::import_git(&jj, &store).unwrap();
    assert_ne!(landed, head);
    assert_eq!(
        cairn_vcs::resolve_coordinate(&store, "review-branch")
            .await
            .unwrap(),
        landed,
        "the landing moved the node's branch"
    );
    f.orch.invalidate_node_check_status("job-a", "test-landing");

    let snapshot =
        cairn_core::execution::checks_settlement::node_checks_settlement(&f.orch, "job-a", None)
            .await
            .unwrap();
    let state = |name: &str| {
        snapshot
            .statuses
            .iter()
            .find(|status| status.name == name)
            .unwrap_or_else(|| panic!("{name} is a lane: {:?}", snapshot.statuses))
            .state
    };
    assert_eq!(
        state("lint-a"),
        NodeCheckState::Passed,
        "{:?}",
        snapshot.lane_account(None).lines
    );
    assert_eq!(
        state("tests-b"),
        NodeCheckState::Pending,
        "{:?}",
        snapshot.lane_account(None).lines
    );
    assert_eq!(
        state("docs-c"),
        NodeCheckState::NotApplicable,
        "{:?}",
        snapshot.lane_account(None).lines
    );
    assert_eq!(
        snapshot.verdict(),
        "incomplete",
        "{:?}",
        snapshot.lane_account(None).lines
    );
}

#[tokio::test]
async fn a_request_carried_heads_verdicts_survive_a_fast_forward_landing() {
    let Some(bin) = jj_bin() else { return };
    let mut f = Fixture::new("tests-a").await;
    f.orch.jj_binary_path = bin.clone();
    let repo = f.root.path().join("repo");
    for dir in [".cairn", "src", "docs"] {
        std::fs::create_dir_all(repo.join(dir)).unwrap();
    }
    init_project(&repo);
    let mut config = "checks:\n".to_string();
    f.checks.clear();
    for (name, impact) in [
        ("tests-a", "src/**"),
        ("fmt-b", "src/**"),
        ("docs-c", "docs/**"),
    ] {
        let yaml = format!(
                "command: bun run {name}\nwhen: review\npolicy: advisory\nbaseRelative: true\nimpact: ['{impact}']\nexecutor: {{requiredToolchains: [bun]}}\n"
            );
        f.checks
            .insert(name.into(), serde_yaml::from_str(&yaml).unwrap());
        config.push_str(&format!("  {name}:\n"));
        for line in yaml.lines() {
            config.push_str(&format!("    {line}\n"));
        }
    }
    std::fs::write(repo.join(".cairn/config.yaml"), config).unwrap();
    std::fs::write(repo.join("src/lib.txt"), "one").unwrap();
    std::fs::write(repo.join("docs/guide.txt"), "guide").unwrap();
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-qm", "contract"]);
    let base = git_stdout(&repo, &["rev-parse", "HEAD"]);
    git(&repo, &["checkout", "-qb", "review-branch"]);
    std::fs::write(repo.join("src/lib.txt"), "two").unwrap();
    git(&repo, &["commit", "-qam", "the carried change"]);
    let head = git_stdout(&repo, &["rev-parse", "HEAD"]);
    f.db.execute(
        "UPDATE projects SET repo_path=?1,default_branch='main' WHERE id='project-a'",
        (repo.to_string_lossy().into_owned(),),
    )
    .await
    .unwrap();
    cairn_core::projects::library_trust::trust_for_test(&f.db, "project-a").await;
    f.db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('issue-a','project-a',1,'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('exec-a','r','issue-a','project-a','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,base_branch,created_at,updated_at)
               VALUES('job-a','project-a','issue-a','exec-a','complete','builder','builder','review-branch','main',1,1);",
        ).await.unwrap();

    f.tools = cairn_checkenv::expected_toolchain_identity_in(&repo);
    let jj = cairn_core_base::jj::environment(&bin, &f.orch.config_dir);
    let store = cairn_core_base::jj::coordinate_repository(&jj, &f.orch.config_dir, &repo).unwrap();
    let requested = captured_keys(&f, &jj, &store, &head, &base);
    for (name, passed, id) in [
        ("tests-a", false, "request-red"),
        ("fmt-b", true, "request-green"),
    ] {
        f.name = name.into();
        f.observe_at_cadence(&requested, passed, id, "manual");
    }

    git(&repo, &["update-ref", "refs/heads/main", &head]);
    cairn_core_base::jj::import_git(&jj, &store).unwrap();

    async fn read(
        f: &Fixture,
        head: &str,
        reason: &'static str,
    ) -> (
        Vec<NodeCheckStatus>,
        Vec<NodeCheckStatus>,
        serde_json::Value,
    ) {
        f.orch.invalidate_node_check_status("job-a", reason);
        let at_head = node_check_statuses_at_head(&f.orch, "job-a", head)
            .await
            .unwrap();
        let settled = cairn_core::execution::checks_settlement::node_checks_settlement(
            &f.orch, "job-a", None,
        )
        .await
        .unwrap()
        .statuses;
        let snapshot = cairn_core::merge_requests::lane_snapshot::lane_snapshot_for_test(
            &f.orch, &f.db, "job-a", head, head,
        )
        .await;
        (at_head, settled, snapshot)
    }
    let lane = |statuses: &[NodeCheckStatus], name: &str| {
        let status = statuses.iter().find(|status| status.name == name).unwrap();
        (status.state, status.observation_id.clone())
    };

    let (at_head, _, snapshot) = read(&f, &head, "test-unprepared").await;
    assert_eq!(lane(&at_head, "tests-a"), (NodeCheckState::Pending, None));
    assert_ne!(lane(&at_head, "docs-c").0, NodeCheckState::NotApplicable);
    assert_eq!(
        snapshot["unverified"],
        serde_json::json!(["docs-c", "fmt-b", "tests-a"]),
        "with no recorded base the landed head is measured from itself"
    );

    f.db.execute(
            "INSERT INTO branch_advance_acceptances(id,project_id,store_path,branch,head_before,head_after,base_branch,base_commit,captured_operation,dropped_commits_json,inherited_drops_json,status,created_at)
               VALUES('carry-1','project-a','store','review-branch','earlier',?1,'main',?2,'op','[]','[]','accepted',1)",
            (head.clone(), base.clone()),
        )
        .await
        .unwrap();
    let (at_head, settled, snapshot) = read(&f, &head, "test-prepared").await;
    for statuses in [&at_head, &settled] {
        assert_eq!(
            lane(statuses, "tests-a"),
            (NodeCheckState::Failed, Some("request-red".into()))
        );
        assert_eq!(
            lane(statuses, "fmt-b"),
            (NodeCheckState::Passed, Some("request-green".into()))
        );
        assert_eq!(lane(statuses, "docs-c").0, NodeCheckState::NotApplicable);
    }
    assert_eq!(snapshot["unverified"], serde_json::json!([]));
    let lanes = snapshot["systematicChecks"].as_array().unwrap();
    let at = |name: &str| lanes.iter().find(|lane| lane["name"] == name).unwrap();
    assert_eq!(at("tests-a")["state"], "failed");
    assert_eq!(at("tests-a")["observation"]["id"], "request-red");
    assert_eq!(at("fmt-b")["state"], "passed");
    assert_eq!(at("fmt-b")["observation"]["id"], "request-green");
    assert_eq!(at("docs-c")["state"], "notApplicable");
}

#[tokio::test]
async fn a_recorded_plan_reads_a_whole_suite_green_for_its_scoped_lane() {
    let mut f = Fixture::new("tests-a").await;
    f.results_json = r#"{"parser":"vitest","complete":true,"selection":"full","passed":2,"failed":0,"skipped":0,"failures":[]}"#.into();
    let keys = |input: &str| OwnedHeadVerdictKeys {
        base_lint: None,
        tree_hash: "tree-h".into(),
        input_hashes: HashMap::from([("tests-a".to_string(), input.to_string())]),
        job_id: "job-a".into(),
        commit_sha: "head-h".into(),
        base_commit: Some("base".into()),
        earlier_builds: Vec::new(),
        governing_revision: ConfigRevision::InTreeCommit("head-h".into()),
        expected_toolchain: f.tools.clone(),
    };
    f.observe_at_cadence(&keys("ih-full"), true, "request-full", "manual");
    let recorded = |whole_suite_hashes: HashMap<String, String>| {
        let plan = WavePlan {
            head: "head-h".into(),
            governing_revision: Some(ConfigRevision::InTreeCommit("head-h".into())),
            base: "base".into(),
            tree_hash: "tree-h".into(),
            checks: f.checks.clone(),
            applicable_names: HashSet::from(["tests-a".to_string()]),
            input_hashes: HashMap::from([("tests-a".to_string(), "ih-scoped".to_string())]),
            whole_suite_hashes,
            expected_toolchain: f.tools.clone(),
            unsupported: BTreeMap::new(),
            capture: None,
            base_lint: None,
            changed_paths: None,
        };
        Arc::new(serde_json::from_str::<WavePlan>(&serde_json::to_string(&plan).unwrap()).unwrap())
    };
    let db = &f.db;
    let read = |plan: Arc<WavePlan>| async move {
        plan_verdict_rows(db, "project-a", "job-a", &plan)
            .await
            .into_iter()
            .map(|lane| (lane.row.input_hash, lane.row.passed))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        read(recorded(HashMap::from([(
            "tests-a".to_string(),
            "ih-full".to_string()
        )])))
        .await,
        vec![("ih-full".to_string(), true)]
    );
    assert!(
        read(recorded(HashMap::new())).await.is_empty(),
        "a plan recorded without whole-suite keys reads only its lane keys"
    );
}

#[tokio::test]
async fn a_carried_heads_whole_suite_green_answers_its_scoped_lane() {
    let Some(bin) = jj_bin() else { return };
    let mut f = Fixture::new("tests-a").await;
    f.orch.jj_binary_path = bin.clone();
    let repo = f.root.path().join("repo");
    for dir in [".cairn", "src"] {
        std::fs::create_dir_all(repo.join(dir)).unwrap();
    }
    init_project(&repo);
    let yaml = "command: bun run tests-a:scoped\nfullCommand: bun run tests-a\nwhen: review\npolicy: advisory\nbaseRelative: true\nimpact: ['src/**']\nexecutor: {requiredToolchains: [bun]}\n";
    f.checks = HashMap::from([("tests-a".into(), serde_yaml::from_str(yaml).unwrap())]);
    let mut config = "checks:\n  tests-a:\n".to_string();
    for line in yaml.lines() {
        config.push_str(&format!("    {line}\n"));
    }
    std::fs::write(repo.join(".cairn/config.yaml"), config).unwrap();
    std::fs::write(repo.join("src/lib.txt"), "one").unwrap();
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-qm", "contract"]);
    let base = git_stdout(&repo, &["rev-parse", "HEAD"]);
    git(&repo, &["checkout", "-qb", "review-branch"]);
    std::fs::write(repo.join("src/lib.txt"), "two").unwrap();
    git(&repo, &["commit", "-qam", "the carried change"]);
    let head = git_stdout(&repo, &["rev-parse", "HEAD"]);
    f.db.execute(
        "UPDATE projects SET repo_path=?1,default_branch='main' WHERE id='project-a'",
        (repo.to_string_lossy().into_owned(),),
    )
    .await
    .unwrap();
    cairn_core::projects::library_trust::trust_for_test(&f.db, "project-a").await;
    f.db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('issue-a','project-a',1,'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('exec-a','r','issue-a','project-a','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,base_branch,created_at,updated_at)
               VALUES('job-a','project-a','issue-a','exec-a','complete','builder','builder','review-branch','main',1,1);",
        ).await.unwrap();
    f.db.execute(
            "INSERT INTO branch_advance_acceptances(id,project_id,store_path,branch,head_before,head_after,base_branch,base_commit,captured_operation,dropped_commits_json,inherited_drops_json,status,created_at)
               VALUES('carry-1','project-a','store','review-branch','earlier',?1,'main',?2,'op','[]','[]','accepted',1)",
            (head.clone(), base.clone()),
        )
        .await
        .unwrap();

    f.tools = cairn_checkenv::expected_toolchain_identity_in(&repo);
    let jj = cairn_core_base::jj::environment(&bin, &f.orch.config_dir);
    let store = cairn_core_base::jj::coordinate_repository(&jj, &f.orch.config_dir, &repo).unwrap();
    let lane = captured_keys(&f, &jj, &store, &head, &base);
    let whole_suite = captured_whole_suite_keys(&f, &jj, &store, &head, &base);
    assert_ne!(
        lane.input_hashes["tests-a"], whole_suite.input_hashes["tests-a"],
        "the whole suite and the scoped lane are different evaluations"
    );

    async fn read(
        f: &Fixture,
        head: &str,
        reason: &'static str,
    ) -> (
        Option<(NodeCheckState, Option<String>)>,
        Option<(NodeCheckState, Option<String>)>,
        serde_json::Value,
    ) {
        f.orch.invalidate_node_check_status("job-a", reason);
        let lane = |statuses: Vec<NodeCheckStatus>| {
            statuses
                .into_iter()
                .find(|status| status.name == "tests-a")
                .map(|status| (status.state, status.observation_id))
        };
        let at_head = node_check_statuses_at_head(&f.orch, "job-a", head)
            .await
            .unwrap();
        let settled = cairn_core::execution::checks_settlement::node_checks_settlement(
            &f.orch, "job-a", None,
        )
        .await
        .unwrap()
        .statuses;
        let snapshot = cairn_core::merge_requests::lane_snapshot::lane_snapshot_for_test(
            &f.orch, &f.db, "job-a", head, head,
        )
        .await;
        (lane(at_head), lane(settled), snapshot)
    }

    f.results_json = r#"{"parser":"vitest","complete":true,"selection":"full","passed":0,"failed":3,"skipped":0,"failures":[]}"#.into();
    f.observe_at_cadence(&whole_suite, false, "request-full-red", "manual");
    let (at_head, settled, snapshot) = read(&f, &head, "test-full-red").await;
    for state in [at_head, settled] {
        let (state, observation) = state.unwrap();
        assert_ne!(state, NodeCheckState::Failed);
        assert_ne!(state, NodeCheckState::Passed);
        assert_eq!(observation, None);
    }
    assert_eq!(snapshot["unverified"], serde_json::json!(["tests-a"]));

    f.complete = false;
    f.results_json = r#"{"parser":"vitest","complete":false,"selection":"full","passed":2,"failed":1,"skipped":0,"failures":[]}"#.into();
    f.observe_at_cadence(&lane, false, "incomplete-lane-red", "review");
    let (at_head, settled, _) = read(&f, &head, "test-incomplete-lane-red").await;
    for state in [at_head, settled] {
        assert_eq!(
            state,
            Some((NodeCheckState::Failed, Some("incomplete-lane-red".into())))
        );
    }

    f.complete = true;
    f.ran_at = 200;
    f.results_json = r#"{"parser":"vitest","complete":true,"selection":"full","passed":3,"failed":0,"skipped":0,"failures":[]}"#.into();
    f.observe_at_cadence(&whole_suite, true, "request-full", "manual");
    let (at_head, settled, snapshot) = read(&f, &head, "test-full-green").await;
    for state in [at_head, settled] {
        assert_eq!(
            state,
            Some((NodeCheckState::Passed, Some("request-full".into())))
        );
    }
    assert_eq!(snapshot["unverified"], serde_json::json!([]));
    let lanes = snapshot["systematicChecks"].as_array().unwrap();
    let tests_a = lanes.iter().find(|lane| lane["name"] == "tests-a").unwrap();
    assert_eq!(tests_a["state"], "passed");
    assert_eq!(tests_a["observation"]["id"], "request-full");
    assert!(tests_a
        .get("noVerdict")
        .is_none_or(serde_json::Value::is_null));

    f.results_json = r#"{"parser":"vitest","complete":true,"selection":"filtered","passed":2,"failed":1,"skipped":0,"failures":[]}"#.into();
    for (ran_at, id) in [(200, "tied-lane-red"), (300, "newer-lane-red")] {
        f.ran_at = ran_at;
        f.observe_at_cadence(&lane, false, id, "review");
        let (at_head, settled, _) = read(&f, &head, "test-own-red").await;
        for state in [at_head, settled] {
            assert_eq!(state, Some((NodeCheckState::Failed, Some(id.into()))));
        }
    }

    f.ran_at = 400;
    f.results_json = r#"{"parser":"vitest","complete":true,"selection":"filtered","passed":2,"failed":0,"skipped":0,"failures":[]}"#.into();
    f.observe_at_cadence(&lane, true, "scoped-green", "review");
    f.ran_at = 500;
    f.results_json = r#"{"parser":"vitest","complete":true,"selection":"full","passed":3,"failed":0,"skipped":0,"failures":[]}"#.into();
    f.observe_at_cadence(&whole_suite, true, "newer-full-green", "manual");

    let (at_head, settled, _) = read(&f, &head, "test-own-green").await;
    for state in [at_head, settled] {
        assert_eq!(
            state,
            Some((NodeCheckState::Passed, Some("scoped-green".into())))
        );
    }
}

#[tokio::test]
async fn a_retired_reading_lists_only_the_lanes_its_last_wave_planned() {
    let Some(bin) = jj_bin() else { return };
    let config = "checks:\n\
            \x20 rust-lint:\n    command: bun run check:rust\n    executor: {requiredToolchains: [bun]}\n    when: review\n    policy: advisory\n    impact: ['src-tauri/**/*.rs']\n\
            \x20 rust-fmt:\n    command: bun run fmt:check\n    executor: {requiredToolchains: [bun]}\n    when: write\n    policy: advisory\n    impact: ['src-tauri/**/*.rs']\n\
            \x20 docs-lint:\n    command: bun run docs:lint\n    executor: {requiredToolchains: [bun]}\n    when: write\n    policy: advisory\n    impact: ['docs/**']\n\
            \x20 docs-fmt:\n    command: bun run docs:fmt\n    executor: {requiredToolchains: [bun]}\n    when: write\n    policy: advisory\n    impact: ['docs/**']\n";
    let mut f = Fixture::new("rust-lint").await;
    f.orch.jj_binary_path = bin.clone();
    f.checks = cairn_core::config::project_settings::parse_project_settings(config)
        .unwrap()
        .0
        .checks
        .unwrap();

    let repo = f.root.path().join("repo");
    for dir in [".cairn", "src-tauri/core", "docs"] {
        std::fs::create_dir_all(repo.join(dir)).unwrap();
    }
    init_project(&repo);
    std::fs::write(repo.join(".cairn/config.yaml"), config).unwrap();
    std::fs::write(repo.join("src-tauri/core/lib.rs"), "fn one() {}\n").unwrap();
    std::fs::write(repo.join("docs/guide.md"), "guide\n").unwrap();
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-qm", "contract"]);
    let base = git_stdout(&repo, &["rev-parse", "HEAD"]);
    git(&repo, &["checkout", "-qb", "review-branch"]);
    std::fs::write(repo.join("src-tauri/core/lib.rs"), "fn two() {}\n").unwrap();
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-qm", "the judged change"]);
    let head = git_stdout(&repo, &["rev-parse", "HEAD"]);

    f.db.execute(
        "UPDATE projects SET repo_path=?1 WHERE id='project-a'",
        (repo.to_string_lossy().into_owned(),),
    )
    .await
    .unwrap();
    cairn_core::projects::library_trust::trust_for_test(&f.db, "project-a").await;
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

    f.tools = cairn_checkenv::expected_toolchain_identity_in(&repo);
    let jj = cairn_core_base::jj::environment(&bin, &f.orch.config_dir);
    let store = cairn_core_base::jj::coordinate_repository(&jj, &f.orch.config_dir, &repo).unwrap();
    let judged = captured_keys(&f, &jj, &store, &head, &base);
    let plan = WavePlan {
        changed_paths: None,
        base_lint: None,
        capture: None,
        governing_revision: None,
        head: head.clone(),
        base: base.clone(),
        tree_hash: judged.tree_hash.clone(),
        checks: f.checks.clone(),
        applicable_names: HashSet::from(["rust-lint".into(), "rust-fmt".into()]),
        whole_suite_hashes: Default::default(),
        input_hashes: judged.input_hashes.clone(),
        expected_toolchain: judged.expected_toolchain.clone(),
        unsupported: BTreeMap::new(),
    };
    f.db.execute(
            "INSERT INTO turn_end_check_attempts(id,job_id,state,reason,sealed_commit,plan_json,created_at,updated_at)
               VALUES('wave-1','job-a','failed','the issue resolved',?1,?2,1,1)",
            (head.clone(), serde_json::to_string(&plan).unwrap()),
        )
        .await
        .unwrap();
    f.observe(&judged, true, "rust-lint-pass");
    f.name = "docs-fmt".into();
    f.observe(&judged, false, "docs-fmt-fail");

    git(&repo, &["checkout", "-q", "main"]);
    std::fs::write(
        repo.join(".cairn/config.yaml"),
        "checks:\n  new-lane:\n    command: true\n    when: write\n",
    )
    .unwrap();
    git(&repo, &["commit", "-qam", "later config"]);

    let mut stale = test_status(
        "rust-fmt",
        "advisory",
        "write",
        NodeCheckState::NotApplicable,
    );
    stale.job_id = "job-a".to_string();
    f.orch
        .node_check_status_cache
        .get_or_compute("job-a", || async { Some(vec![stale.clone()]) })
        .await
        .unwrap();

    let statuses = node_check_statuses(&f.orch, "job-a")
        .await
        .expect("a retired node with a recorded plan has lanes");
    let lanes: Vec<(&str, NodeCheckState)> = statuses
        .iter()
        .map(|status| (status.name.as_str(), status.state))
        .collect();
    assert_eq!(
        lanes,
        [
            ("docs-fmt", NodeCheckState::Failed),
            ("rust-fmt", NodeCheckState::Pending),
            ("rust-lint", NodeCheckState::Passed),
        ],
        "the planned lanes and every recorded verdict, nothing else"
    );

    let page = cairn_core::execution::checks_turn_end::render_turn_end_checks_section(
        &f.orch,
        "job-a",
        cairn_core::execution::checks_turn_end::PlacementDetail::Full,
    )
    .await
    .unwrap();
    assert!(
        page.contains("rust-fmt: no verdict recorded at this head"),
        "{page}"
    );
    assert!(page.contains("docs-fmt"), "{page}");

    let snapshot =
        cairn_core::execution::checks_settlement::node_checks_settlement(&f.orch, "job-a", None)
            .await
            .unwrap();
    let wake = cairn_core::internal::orchestrator::wakes::format_checks_settled_message(
        "builder",
        "cairn://p/p/1/1/builder/checks",
        &snapshot,
    );
    assert!(
        wake.starts_with(
            "[Checks merged before settlement] `builder` \u{2014} failed \
                 (1 passed, 1 failed, 1 no verdict)."
        ),
        "{wake}"
    );
    assert!(
        wake.contains("- rust-fmt [no verdict recorded at this head]"),
        "{wake}"
    );
    assert!(wake.contains("- docs-fmt [failed]"), "{wake}");
    assert!(
        wake.contains("These lanes had no verdict: rust-fmt."),
        "{wake}"
    );
    for text in [&page, &wake] {
        for absent in ["docs-lint", "new-lane", "not applicable"] {
            assert!(!text.contains(absent), "{absent} in:\n{text}");
        }
    }
}

const RANGE_CONFIG: &str = "checks:\n  migrations:\n    command: bun run check:migrations\n    executor: {requiredToolchains: [bun]}\n    when: review\n    policy: gate\n    baseRelative: true\n    impact: [src-tauri/**]\n  lint:\n    command: bun run check:lint\n    executor: {requiredToolchains: [bun]}\n    when: review\n    policy: advisory\n    impact: [src/**]\n  rust-lint:\n    command: bun run check:rust\n    executor: {requiredToolchains: [bun]}\n    when: review\n    policy: advisory\n    impact: [src-tauri/**]\n";

struct RangeFixture {
    f: Fixture,
    repo: std::path::PathBuf,
    store: std::path::PathBuf,
    jj: cairn_core_base::jj::JjEnv,
    head: String,
    base: String,
}

async fn range_fixture(config_on_base: bool) -> Option<RangeFixture> {
    configured_range_fixture(RANGE_CONFIG, config_on_base).await
}

async fn configured_range_fixture(config: &str, config_on_base: bool) -> Option<RangeFixture> {
    let bin = jj_bin()?;
    let mut f = Fixture::new("migrations").await;
    f.orch.jj_binary_path = bin.clone();
    f.checks = cairn_core::config::project_settings::parse_project_settings(config)
        .unwrap()
        .0
        .checks
        .unwrap();
    let repo = f.root.path().join("repo");
    for dir in [".cairn", "src-tauri/turso_migrations", "src"] {
        std::fs::create_dir_all(repo.join(dir)).unwrap();
    }
    init_project(&repo);
    let sql = repo.join("src-tauri/turso_migrations/0291_shared.sql");
    std::fs::write(&sql, "original\n").unwrap();
    std::fs::write(repo.join("src/app.ts"), "export {};\n").unwrap();
    if config_on_base {
        std::fs::write(repo.join(".cairn/config.yaml"), config).unwrap();
    }
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-qm", "base"]);
    let base = git_stdout(&repo, &["rev-parse", "HEAD"]);
    git(&repo, &["checkout", "-qb", "review-branch"]);
    std::fs::write(repo.join(".cairn/config.yaml"), config).unwrap();
    std::fs::write(&sql, "branch\n").unwrap();
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-qm", "branch work"]);
    let head = git_stdout(&repo, &["rev-parse", "HEAD"]);
    f.db.execute(
        "UPDATE projects SET repo_path=?1,default_branch='main' WHERE id='project-a'",
        (repo.to_string_lossy().into_owned(),),
    )
    .await
    .unwrap();
    cairn_core::projects::library_trust::trust_for_test(&f.db, "project-a").await;
    f.db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('issue-a','project-a',1,'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('exec-a','r','issue-a','project-a','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,base_branch,created_at,updated_at)
               VALUES('job-a','project-a','issue-a','exec-a','running','builder','builder','review-branch','main',1,1);",
        )
        .await
        .unwrap();
    f.tools = cairn_checkenv::expected_toolchain_identity_in(&repo);
    let jj = cairn_core_base::jj::environment(&bin, &f.orch.config_dir);
    cairn_core_base::jj::coordinate_repository(&jj, &f.orch.config_dir, &repo).unwrap();
    let store = cairn_core_base::jj::project_store_dir(&f.orch.config_dir, &repo);
    Some(RangeFixture {
        f,
        repo,
        store,
        jj,
        head,
        base,
    })
}

#[tokio::test]
async fn a_related_lane_still_reads_the_verdict_recorded_under_its_command_template() {
    const CONFIG: &str = "checks:\n  tests-a:\n    command: bunx vitest related {changedFiles}\n    executor: {requiredToolchains: [bun]}\n    when: review\n    policy: gate\n    impact: [src-tauri/**]\n";
    const EARLIER: &str = "semantics-v1:earlier";
    let current = cairn_checkenv::check_semantics_identity();
    for (passed, semantics) in [
        (false, current),
        (true, current),
        (false, EARLIER),
        (true, EARLIER),
    ] {
        let Some(RangeFixture {
            mut f,
            store,
            jj,
            head,
            base,
            ..
        }) = configured_range_fixture(CONFIG, true).await
        else {
            return;
        };
        f.name = "tests-a".into();
        let results = |passed: bool| {
            let (green, red) = if passed { (3, 0) } else { (2, 1) };
            format!(
                r#"{{"parser":"vitest","complete":true,"selection":"filtered","passed":{green},"failed":{red},"skipped":0,"failures":[]}}"#
            )
        };
        let state = |passed: bool| {
            if passed {
                NodeCheckState::Passed
            } else {
                NodeCheckState::Failed
            }
        };

        let template = captured_keys_under(&f, &jj, &store, &head, &base, semantics);
        f.results_json = results(passed);
        f.observe_recorded(&template, passed, "template-row", "review", semantics);
        let statuses = node_check_statuses_at_head(&f.orch, "job-a", &head)
            .await
            .unwrap();
        let [lane] = statuses.as_slice() else {
            panic!("expected one lane: {statuses:?}");
        };
        assert_eq!(lane.state, state(passed), "{semantics}: {lane:?}");
        assert_eq!(lane.observation_id.as_deref(), Some("template-row"));
        assert_eq!(
            lane.notice
                .as_deref()
                .is_some_and(|notice| notice.contains(EARLIER)),
            semantics == EARLIER,
            "{:?}",
            lane.notice
        );

        f.checks.get_mut("tests-a").unwrap().command =
            "bunx vitest related src-tauri/turso_migrations/0291_shared.sql".into();
        let expanded = captured_keys(&f, &jj, &store, &head, &base);
        assert_ne!(expanded.input_hashes, template.input_hashes);
        f.results_json = results(!passed);
        f.observe(&expanded, !passed, "expanded-row");
        f.orch.invalidate_project_check_results("project-a");
        let statuses = node_check_statuses_at_head(&f.orch, "job-a", &head)
            .await
            .unwrap();
        assert_eq!(statuses[0].state, state(!passed), "{semantics}");
        assert_eq!(statuses[0].observation_id.as_deref(), Some("expanded-row"));
    }
}

#[tokio::test]
async fn an_unchanged_range_derives_its_keys_once_across_invalidations() {
    let Some(RangeFixture { f, store, .. }) = range_fixture(true).await else {
        return;
    };
    let first = node_check_statuses(&f.orch, "job-a").await.unwrap();
    let reads = cairn_core_base::jj::repository_reads(&store);
    assert!(reads > 0, "the first read derives the range from the store");
    for round in 0..5 {
        f.orch.invalidate_project_check_results("project-a");
        let again = node_check_statuses(&f.orch, "job-a").await.unwrap();
        assert_eq!(again, first, "round {round}");
        assert_eq!(
            cairn_core_base::jj::repository_reads(&store),
            reads,
            "round {round} re-derived an unchanged range from the store"
        );
    }
}

#[tokio::test]
async fn a_new_verdict_at_an_unchanged_range_shows_without_rederiving() {
    let Some(RangeFixture {
        f,
        store,
        jj,
        head,
        base,
        ..
    }) = range_fixture(true).await
    else {
        return;
    };
    let keys = captured_keys(&f, &jj, &store, &head, &base);
    let lane = |statuses: &[NodeCheckStatus]| {
        statuses
            .iter()
            .find(|status| status.name == "migrations")
            .unwrap()
            .state
    };
    let warm = node_check_statuses(&f.orch, "job-a").await.unwrap();
    assert_eq!(lane(&warm), NodeCheckState::Pending);
    let reads = cairn_core_base::jj::repository_reads(&store);

    f.observe(&keys, true, "migrations-pass");
    f.orch.invalidate_project_check_results("project-a");
    let answered = node_check_statuses(&f.orch, "job-a").await.unwrap();
    assert_eq!(lane(&answered), NodeCheckState::Passed);
    assert_eq!(cairn_core_base::jj::repository_reads(&store), reads);
}

#[tokio::test]
async fn a_recorded_verdict_shows_while_a_wave_holds_the_node_without_a_plan() {
    for turn_end in [false, true] {
        let Some(RangeFixture {
            f,
            store,
            jj,
            head,
            base,
            ..
        }) = range_fixture(true).await
        else {
            return;
        };
        let keys = captured_keys(&f, &jj, &store, &head, &base);
        let lane = |statuses: &[NodeCheckStatus]| {
            statuses
                .iter()
                .find(|status| status.name == "migrations")
                .unwrap()
                .clone()
        };
        let slot = if turn_end {
            Some(f.orch.try_begin_turn_end_checks("job-a", "wave-1").unwrap())
        } else {
            f.orch.begin_write_checks("job-a");
            None
        };
        assert!(f.orch.turn_end_check_runtime_status("job-a").is_none());

        let waiting = node_check_statuses(&f.orch, "job-a").await.unwrap();
        assert_eq!(lane(&waiting).state, NodeCheckState::Pending, "{turn_end}");

        f.observe(&keys, true, "migrations-pass");
        f.orch.invalidate_project_check_results("project-a");
        let answered = lane(&node_check_statuses(&f.orch, "job-a").await.unwrap());
        assert_eq!(answered.state, NodeCheckState::Passed, "{turn_end}");
        assert_eq!(
            answered.observation_id.as_deref(),
            Some("migrations-pass"),
            "{turn_end}"
        );

        match slot {
            Some(slot) => drop(slot),
            None => f.orch.end_write_checks("job-a"),
        }
    }
}

#[tokio::test]
async fn a_landed_base_set_rejudges_lint_lanes_and_only_a_moved_head_rederives() {
    let Some(RangeFixture {
        f,
        repo,
        store,
        jj,
        base,
        ..
    }) = range_fixture(true).await
    else {
        return;
    };
    let cache = &f.orch.node_check_status_cache;
    let read = || async {
        f.orch.invalidate_project_check_results("project-a");
        let statuses = node_check_statuses(&f.orch, "job-a").await.unwrap();
        (statuses, cairn_core_base::jj::repository_reads(&store))
    };
    let state = |statuses: &[NodeCheckStatus], name: &str| {
        statuses
            .iter()
            .find(|status| status.name == name)
            .unwrap()
            .state
    };
    let (_, warm) = read().await;
    let [first] = cache.remembered_ranges().try_into().unwrap();
    let tree = first.tree_hash.clone().unwrap();

    let lanes = [
        (
            "lint",
            "eslint",
            "eslint|rule|src/app.ts|message",
            "eslint|rule|src-tauri/turso_migrations/0291_shared.sql|message",
        ),
        (
            "rust-lint",
            "rust-lint",
            "clippy|rule|src-tauri/a.rs|message",
            "clippy|rule|src-tauri/turso_migrations/0291_shared.sql|message",
        ),
    ];
    let lane = |statuses: &[NodeCheckStatus], name: &str| {
        statuses
            .iter()
            .find(|status| status.name == name)
            .unwrap()
            .clone()
    };
    let insert = |check: &str, input_hash: &str, tree_hash: &str, document: serde_json::Value| {
        let db = f.db.clone();
        let (check, input_hash, tree_hash) = (
            check.to_string(),
            input_hash.to_string(),
            tree_hash.to_string(),
        );
        async move {
            db.execute(
                    "INSERT INTO check_result_cache(project_id, tree_hash, input_hash, check_name,
                             exit_code, passed, output_tail, duration_ms, ran_at, target_results_json,
                             verdict_platform)
                         VALUES ('project-a', ?1, ?2, ?3, 0, 1, '', 1, 1, ?4, ?5)",
                    (
                        tree_hash,
                        input_hash,
                        check,
                        document.to_string(),
                        cairn_core::execution::check_identity::gating_platform().to_string(),
                    ),
                )
                .await
                .unwrap();
        }
    };
    for (name, parser, finding, in_diff) in lanes {
        insert(
            name,
            &first.input_hashes[name],
            &tree,
            serde_json::json!({
                "schemaVersion": 1, "parser": parser, "complete": true, "selection": "unknown",
                "passed": 0, "failed": 0, "skipped": 0, "failures": [],
                "unverified": "no baseline for main",
                "lintFindings": { "tree": [finding, in_diff], "baseline": {
                    "base": "main", "commit": base, "tree": "base-tree",
                    "inputHash": format!("base-{name}"), "missing": "no recorded finding set"
                } }
            }),
        )
        .await;
    }
    let (unjudged, reads) = read().await;
    assert_eq!(reads, warm);
    for (name, ..) in lanes {
        assert_eq!(state(&unjudged, name), NodeCheckState::Unverified, "{name}");
        let findings = lane(&unjudged, name).lint_findings.expect(name);
        assert_eq!(
            (findings.total, findings.in_branch_diff),
            (2, Some(1)),
            "{name}"
        );
        assert!(findings.shown[0].in_branch_diff, "{name}");
        assert_eq!(
            findings.shown[0].file,
            "src-tauri/turso_migrations/0291_shared.sql"
        );
        assert!(!findings.shown[1].in_branch_diff, "{name}");
    }

    for (name, parser, finding, in_diff) in lanes {
        let set: &[&str] = if name == "lint" {
            &[finding, in_diff]
        } else {
            &[in_diff]
        };
        insert(
            name,
            &format!("base-{name}"),
            "base-tree",
            serde_json::json!({
                "schemaVersion": 1, "parser": parser, "complete": true, "selection": "unknown",
                "passed": 0, "failed": 0, "skipped": 0, "failures": [],
                "lintFindings": { "tree": set }
            }),
        )
        .await;
    }
    let (judged, landed) = read().await;
    assert_eq!(state(&judged, "lint"), NodeCheckState::Passed);
    assert_eq!(state(&judged, "rust-lint"), NodeCheckState::Failed);
    let rust_lint = judged
        .iter()
        .find(|status| status.name == "rust-lint")
        .unwrap();
    assert_eq!(rust_lint.failure_names, ["src-tauri/a.rs rule"]);
    for (name, ..) in lanes {
        assert_eq!(
            lane(&judged, name).lint_findings,
            None,
            "{name}: a judged lane lists nothing beneath its verdict"
        );
    }
    assert_eq!(
        cairn_core::execution::checks::requests::projected_seat_reason_for_test(rust_lint.clone()),
        "verdict-on-head",
        "a newly judged lint result does not need a promoted repair"
    );
    for (name, ..) in lanes {
        let stored: (i64, String) =
            f.db.query_one(
                "SELECT passed, target_results_json FROM check_result_cache
                      WHERE check_name = ?1 AND input_hash = ?2",
                (name.to_string(), first.input_hashes[name].clone()),
                |row| Ok((row.i64(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(stored.0, 1, "{name}: stored verdict unchanged");
        assert!(
            stored.1.contains("no baseline for main"),
            "{name}: stored result unchanged: {}",
            stored.1
        );
    }
    assert_eq!(landed, warm, "a landed set re-derives nothing");
    let [kept] = cache.remembered_ranges().try_into().unwrap();
    assert_eq!(kept.input_hashes, first.input_hashes, "and moves no key");

    std::fs::write(
        repo.join("src-tauri/turso_migrations/0291_shared.sql"),
        "moved\n",
    )
    .unwrap();
    git(&repo, &["commit", "-qam", "more branch work"]);
    cairn_core_base::jj::import_git(&jj, &store).unwrap();
    let (_, moved) = read().await;
    assert!(moved > landed, "a moved head re-derives its keys");
    let trees: HashSet<_> = cache
        .remembered_ranges()
        .iter()
        .map(|keys| keys.tree_hash.clone().unwrap())
        .collect();
    assert_eq!(trees.len(), 2, "the moved head is keyed by its own tree");
    assert_eq!(read().await.1, moved, "and only once");
}

#[tokio::test]
async fn a_running_waves_finished_lint_lane_tags_its_branch_diff_findings() {
    let Some(RangeFixture {
        f,
        store,
        head,
        base,
        ..
    }) = range_fixture(true).await
    else {
        return;
    };
    node_check_statuses(&f.orch, "job-a").await.unwrap();
    let [keys] = f
        .orch
        .node_check_status_cache
        .remembered_ranges()
        .try_into()
        .unwrap();
    let in_diff = "src-tauri/z.rs";
    let plan = Arc::new(WavePlan {
        head: head.clone(),
        governing_revision: None,
        base: base.clone(),
        tree_hash: keys.tree_hash.clone().unwrap(),
        checks: f.checks.clone(),
        applicable_names: f.checks.keys().cloned().collect(),
        whole_suite_hashes: Default::default(),
        input_hashes: keys.input_hashes.clone(),
        expected_toolchain: f.tools.clone(),
        unsupported: BTreeMap::new(),
        capture: None,
        changed_paths: Some(BTreeSet::from([in_diff.to_string()])),
        base_lint: None,
    });
    let slot = f.orch.try_begin_turn_end_checks("job-a", "wave-1").unwrap();
    slot.cancel().set_runtime_status("wave-1", plan.clone());
    f.db.execute(
        "INSERT INTO check_result_cache(project_id, tree_hash, input_hash, check_name,
                     exit_code, passed, output_tail, duration_ms, ran_at, target_results_json,
                     verdict_platform)
                 VALUES ('project-a', ?1, ?2, 'rust-lint', 0, 1, '', 1, 1, ?3, ?4)",
        (
            plan.tree_hash.clone(),
            plan.input_hashes["rust-lint"].clone(),
            serde_json::json!({
                "schemaVersion": 1, "parser": "rust-lint", "complete": true,
                "selection": "unknown", "passed": 0, "failed": 0, "skipped": 0,
                "failures": [], "unverified": "no baseline for main",
                "lintFindings": { "tree": [
                    "clippy|a_rule|src-tauri/a.rs|message",
                    format!("clippy|z_rule|{in_diff}|message"),
                ] }
            })
            .to_string(),
            cairn_core::execution::check_identity::gating_platform().to_string(),
        ),
    )
    .await
    .unwrap();
    let reads = cairn_core_base::jj::repository_reads(&store);
    f.orch.invalidate_project_check_results("project-a");
    let statuses = node_check_statuses(&f.orch, "job-a").await.unwrap();
    let rust_lint = statuses
        .iter()
        .find(|status| status.name == "rust-lint")
        .unwrap();
    assert_eq!(rust_lint.state, NodeCheckState::Unverified);
    let findings = rust_lint.lint_findings.as_ref().unwrap();
    assert_eq!(findings.in_branch_diff, Some(1));
    assert_eq!(findings.shown[0].file, in_diff);
    assert!(findings.shown[0].in_branch_diff);
    assert!(
        statuses.iter().any(|status| matches!(
            status.state,
            NodeCheckState::Pending | NodeCheckState::Running
        )),
        "the wave's other lanes are still to come: {statuses:#?}"
    );
    assert_eq!(cairn_core_base::jj::repository_reads(&store), reads);
    drop(slot);
}

#[tokio::test]
async fn an_incomplete_derivation_is_not_remembered() {
    let Some(RangeFixture { f, store, .. }) = range_fixture(false).await else {
        return;
    };
    node_check_statuses(&f.orch, "job-a").await.unwrap();
    let first = cairn_core_base::jj::repository_reads(&store);
    f.orch.invalidate_project_check_results("project-a");
    node_check_statuses(&f.orch, "job-a").await.unwrap();
    assert!(cairn_core_base::jj::repository_reads(&store) > first);
    assert!(f
        .orch
        .node_check_status_cache
        .remembered_ranges()
        .is_empty());
}
