use cairn_checks::status::lane::{NodeCheckState, NodeCheckStatus};
use cairn_core::execution::checks_status::node_check_statuses_at_head;
use cairn_core::execution::checks_status::projection_testing::{
    captured_keys, captured_whole_suite_keys, Fixture,
};
use cairn_core_base::jj::tests::{git, git_stdout, init_project, jj_bin};
use cairn_core_base::storage::RowExt;
use std::collections::HashMap;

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
        let snapshot = cairn_pr::lane_snapshot::lane_snapshot_for_test(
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
    let snapshot =
        cairn_pr::lane_snapshot::lane_snapshot_for_test(&f.orch, &f.db, "job-a", &head, &landed)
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
        let snapshot =
            cairn_pr::lane_snapshot::lane_snapshot_for_test(&f.orch, &f.db, "job-a", head, head)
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
        let snapshot =
            cairn_pr::lane_snapshot::lane_snapshot_for_test(&f.orch, &f.db, "job-a", head, head)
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
