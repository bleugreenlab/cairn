use std::path::Path;
use std::process::Command;
use std::time::Duration;

use cairn_checks::run::result::ManualConfiguredCheckResult;
use cairn_checks::status::lane::NodeCheckState;
use cairn_config::project_settings::BatchCadenceContext;
use cairn_core::execution::cache::{
    record_fresh_check_observation, testing::observation, FreshCheckObservationWrite,
    SealedCheckCoordinate,
};
use cairn_core::execution::checks::batch_context::testing::set_context;
use cairn_core::execution::checks::handoff::{BATCH, HANDOFF};
use cairn_core::execution::checks::requests::{self, CheckRequestAnswer, Coordinate};
use cairn_core::execution::checks_status::node_check_statuses_at_head;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::merge_requests::port::PrPort;
use cairn_core_base::jj;
use cairn_core_base::merge_intents::{self, MergeIntent, MergeIntentState};
use cairn_core_base::services::testing::{MockGitClient, MockHttpClient};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_pr::actions::github_fake::{
    age_merge_attempts, git_that_releases_pins, protect_main, Answer, Forge, Moment,
};
use cairn_pr::actions::{MrContext, PrResolutionAttribution};
use cairn_pr::armed_merge::{
    arm, cancel, read_status, reconcile_affected, ArmMerge, CancelOutcome,
};
use cairn_vcs::jj::testing::{VcsLayout, VcsTemplate};
use tempfile::TempDir;

use super::common;
use super::pr_actions::seed_active_review;
use super::pr_actions_fixtures::*;

mod batched;
mod coordinator;

struct Scenario {
    orch: Orchestrator,
    config: TempDir,
    repo: TempDir,
    disk: TempDir,
    context: MrContext,
    review: String,
    armer: String,
    armer_home: String,
    bin: String,
    head: String,
    base: String,
    held_drivers: Vec<requests::PreparationProbe>,
}

impl Scenario {
    async fn new(with_check: bool, conflicting_edit: bool) -> Option<Self> {
        Self::with_cadence(with_check.then_some("review"), conflicting_edit).await
    }

    async fn handoff() -> Option<Self> {
        Self::with_cadence(Some(HANDOFF), false).await
    }

    async fn with_cadence(check_when: Option<&str>, conflicting_edit: bool) -> Option<Self> {
        let check = check_when.map(|when| serde_json::json!({"command": "true", "when": when}));
        Self::with_check(check, conflicting_edit).await
    }

    async fn with_check(check: Option<serde_json::Value>, conflicting_edit: bool) -> Option<Self> {
        let config = check.map(|check| serde_json::json!({"checks": {"test-lane": check}}));
        Self::with_config(config, conflicting_edit).await
    }

    async fn with_config(
        project_config: Option<serde_json::Value>,
        conflicting_edit: bool,
    ) -> Option<Self> {
        let bin = common::jj_bin()?;
        let (disk, db) = common::migrated_db().await;
        let repo = tempfile::tempdir().unwrap();
        let repo_path = repo.path().to_str().unwrap();
        let config = tempfile::tempdir().unwrap();
        let config_dir = config.path().join("config");
        std::fs::create_dir(&config_dir).unwrap();
        let feature_ws = config_dir.join("feature-ws");
        feature_template(project_config).materialize(&VcsLayout {
            repo: repo.path().to_path_buf(),
            store: jj::project_store_dir(&config_dir, repo.path()),
            origin: None,
            workspaces: vec![feature_ws.clone()],
        });
        common::verify_provisioned_jj_workspace(&config_dir, repo.path(), &feature_ws);
        let project = create_project(&db, "armed", repo_path).await;
        cairn_core::projects::library_trust::trust_for_test(&db, &project).await;
        let issue = create_issue(&db, &project, 1).await;
        db.execute(
            "UPDATE projects SET next_issue_number = 2 WHERE id = ?1",
            params![project.as_str()],
        )
        .await
        .unwrap();
        let execution = "armed-execution";
        insert_execution(&db, execution, &project, &issue).await;
        let job = create_job_with_execution(&db, &project, &issue, Some(execution)).await;
        let armer = create_job_with_execution(&db, &project, &issue, Some(execution)).await;
        for (id, segment) in [(&job, "builder"), (&armer, "armer")] {
            db.execute(
                "UPDATE jobs SET uri_segment = ?1, node_name = ?1 WHERE id = ?2",
                params![segment, id.as_str()],
            )
            .await
            .unwrap();
        }
        db.execute(
            "UPDATE jobs SET status = 'idle', branch = NULL WHERE id = ?1",
            params![armer.as_str()],
        )
        .await
        .unwrap();
        let armer_home = cairn_db::lineage::home_uri_for_job(&db, &armer)
            .await
            .unwrap()
            .unwrap();
        let mr = create_local_merge_request(&db, &job, &project, &issue).await;
        let orch = orchestrator_with_http_and_git_at(
            db,
            MockHttpClient::new(),
            MockGitClient::new(),
            &config,
        );
        if conflicting_edit {
            seal_feature(&bin, &config_dir, "base.txt", "feature edit");
        }
        let head = jj_bookmark_commit(&bin, &config_dir, repo.path(), "feature");
        let base = jj_bookmark_commit(&bin, &config_dir, repo.path(), "main");
        assert_ne!(head, base);
        let db = &orch.db.local;
        db.execute(
            "UPDATE merge_requests SET head_sha = ?1 WHERE id = ?2",
            params![head.as_str(), mr.as_str()],
        )
        .await
        .unwrap();
        let review = seed_active_review(db, &project, &issue, execution, &head).await;
        db.execute(
            "UPDATE jobs SET uri_segment = 'review' WHERE id = ?1",
            params![review.as_str()],
        )
        .await
        .unwrap();
        let context = MrContext {
            mr_id: mr,
            pr_url: String::new(),
            github_pr_number: None,
            repo_path: repo_path.into(),
            job_id: job,
            is_local: true,
            project_id: project,
            issue_id: Some(issue),
        };
        Some(Self {
            held_drivers: vec![requests::probe_preparation_for_test(&orch)],
            orch,
            config,
            repo,
            disk,
            context,
            review,
            armer,
            armer_home,
            bin,
            head,
            base,
        })
    }

    fn db(&self) -> &LocalDb {
        &self.orch.db.local
    }

    async fn arm(&self) {
        self.arm_as(
            PrResolutionAttribution::agent(self.armer_home.clone()),
            Some(self.armer.clone()),
        )
        .await
        .unwrap();
    }

    async fn arm_as(
        &self,
        attribution: PrResolutionAttribution,
        subscriber_job_id: Option<String>,
    ) -> Result<String, String> {
        arm(
            &self.orch,
            self.db(),
            &self.context,
            ArmMerge {
                method: None,
                precondition: None,
                attribution,
                subscriber_job_id,
                response_run_id: None,
            },
        )
        .await
    }

    async fn assert_waiting_for(&self, gate: &str) {
        let status = read_status(&self.orch, self.db(), &self.context.mr_id)
            .await
            .unwrap();
        let Some(armed) = status else {
            let intent = merge_intents::get(self.db(), &self.context.mr_id).await;
            panic!("the intent should remain armed: {intent:?}");
        };
        assert_eq!(armed.head_sha, self.head);
        assert!(
            armed.waiting_on.iter().any(|reason| reason.contains(gate)),
            "{:?}",
            armed.waiting_on
        );
        assert_eq!(mr_status(self.db(), &self.context.mr_id).await, "open");
    }

    async fn finish_review(&self, verdict: &str) {
        let data = serde_json::json!({
            "verdict": verdict,
            "findings": if verdict == "changes_requested" {
                vec![serde_json::json!({"summary":"Fix the change","detail":"A blocking finding"})]
            } else {
                Vec::new()
            }
        })
        .to_string();
        self.db()
            .execute(
                "INSERT INTO artifacts (id, job_id, artifact_type, schema_version, data,
                    version, output_name, created_at, updated_at, written_at_commit, written_by_job_id)
                 SELECT ?1, ?2, 'review-verdict', 1, ?3, COALESCE(MAX(version), 0) + 1, 'verdict',
                        1, 1, ?4, ?2
                   FROM artifacts WHERE job_id = ?2",
                params![
                    uuid::Uuid::new_v4().to_string(),
                    self.review.as_str(),
                    data.as_str(),
                    self.head.as_str()
                ],
            )
            .await
            .unwrap();
        self.db()
            .execute(
                "UPDATE jobs SET status = 'idle' WHERE id = ?1",
                params![self.review.as_str()],
            )
            .await
            .unwrap();
    }

    async fn record_check(&self, passed: bool) {
        self.record_verdict(passed, &[]).await;
    }

    async fn open_incident(&self, number: i64, test: &str) -> String {
        let issue = create_issue(self.db(), &self.context.project_id, number).await;
        self.db()
            .execute(
                "INSERT INTO main_incidents
                   (project_id, fingerprint, generation, identity, signature, class, issue_id, created_at)
                 VALUES (?1, ?2, 1, ?2, 'boom', 'test-failure', ?3, 1)",
                params![self.context.project_id.as_str(), test, issue.as_str()],
            )
            .await
            .unwrap();
        issue
    }

    async fn record_verdict(&self, passed: bool, failing: &[&str]) {
        self.observe(passed, failing, 100, |_| {}).await;
        let lanes = node_check_statuses_at_head(&self.orch, &self.context.job_id, &self.head)
            .await
            .unwrap();
        let lane = lanes.iter().find(|lane| lane.name == "test-lane").unwrap();
        assert_eq!(
            lane.state,
            if passed {
                NodeCheckState::Passed
            } else {
                NodeCheckState::Failed
            },
            "{lane:?}"
        );
    }

    async fn observe(
        &self,
        passed: bool,
        failing: &[&str],
        ran_at: i64,
        edit: impl FnOnce(&mut FreshCheckObservationWrite),
    ) -> FreshCheckObservationWrite {
        let lanes = node_check_statuses_at_head(&self.orch, &self.context.job_id, &self.head)
            .await
            .unwrap();
        assert!(lanes.iter().any(|lane| lane.name == "test-lane"));
        let keys = self
            .orch
            .node_check_status_cache
            .remembered_ranges()
            .into_iter()
            .find(|keys| keys.input_hashes.contains_key("test-lane"))
            .expect("check projection should derive inputs for the sealed revision");
        let id = uuid::Uuid::new_v4().simple().to_string();
        let mut result = observation(&id, &self.head, "armed-merge-integration");
        result.check_name = "test-lane".into();
        result.project_id = self.context.project_id.clone();
        result.job_id = Some(self.context.job_id.clone());
        result.run_id = None;
        result.tree_hash = keys.tree_hash.clone().unwrap();
        result.input_hash = keys.input_hashes["test-lane"].clone();
        result.ran_at = ran_at;
        result.cadence = "review".into();
        result.verdict_platform = Some(std::env::consts::OS.into());
        result.verdict_arch = Some(std::env::consts::ARCH.into());
        let template = result.tests[0].clone();
        result.tests = failing
            .iter()
            .map(|name| {
                let mut test = template.clone();
                test.test_id = name.to_string();
                test.status = "failed".into();
                test
            })
            .collect();
        if !failing.is_empty() {
            let failures = failing
                .iter()
                .map(|name| serde_json::json!({"name": name, "message": null}))
                .collect::<Vec<_>>();
            result.target_results_json = Some(
                serde_json::json!({
                    "parser": "nextest", "complete": true, "selection": "full",
                    "passed": 0, "failed": failing.len(), "skipped": 0,
                    "failures": failures,
                })
                .to_string(),
            );
        }
        if !passed {
            result.exit_code = 1;
            result.verdict = "failed".into();
            result.reusable = false;
        }
        edit(&mut result);
        result.sealed_coordinate = SealedCheckCoordinate::new(
            &result.commit_sha,
            result.governing_revision.clone(),
            &result.tree_hash,
            &result.input_hash,
        );
        record_fresh_check_observation(self.orch.db.local.clone(), result.clone()).unwrap();
        self.orch
            .invalidate_node_check_status(&self.context.job_id, "check settled");
        result
    }

    async fn submit_a_head_that_leaves_the_suite_inputs_unchanged(&mut self) {
        let config = self.config.path().join("config");
        seal_feature(&self.bin, &config, "unrelated.txt", "more work");
        let head = jj_bookmark_commit(&self.bin, &config, self.repo.path(), "feature");
        assert_ne!(head, self.head);
        self.head = head;
        self.db()
            .execute(
                "UPDATE merge_requests SET head_sha = ?1 WHERE id = ?2",
                params![self.head.as_str(), self.context.mr_id.as_str()],
            )
            .await
            .unwrap();
    }

    async fn lane_state(&self) -> NodeCheckState {
        node_check_statuses_at_head(&self.orch, &self.context.job_id, &self.head)
            .await
            .unwrap()
            .into_iter()
            .find(|lane| lane.name == "test-lane")
            .unwrap()
            .state
    }

    async fn batch(is_batch_issue: bool) -> Option<Self> {
        let scenario = Self::with_cadence(Some(BATCH), false).await?;
        set_context(
            &scenario.orch,
            &scenario.context.job_id,
            BatchCadenceContext {
                batched_merge_enabled: true,
                is_batch_issue,
            },
        );
        Some(scenario)
    }

    async fn record_carry(&self, before: &str, outcome: &str) {
        self.db()
            .execute_script(format!(
                "INSERT INTO branch_advance_acceptances
                   (id, project_id, store_path, branch, head_before, head_after, base_branch,
                    base_commit, captured_operation, dropped_commits_json, inherited_drops_json,
                    status, created_at)
                 VALUES ('carry', '{project}', 'store', 'feature', '{before}', '{after}', 'main',
                         '{base}', 'op', '[]', '[]', 'accepted', 1);
                 INSERT INTO replay_comparisons
                   (project_id, store_path, bookmark, before_commit, after_commit, outcome,
                    observed_ms, regenerable_only)
                 VALUES ('{project}', 'store', 'feature', '{before}', '{after}', '{outcome}', 1, 0);",
                project = self.context.project_id,
                after = self.head,
                base = self.base,
            ))
            .await
            .unwrap();
    }

    async fn file_handoff(&self) -> String {
        self.file_request(HANDOFF, &self.context.job_id, false)
            .await
    }

    async fn file_retry_from_another_execution(&self) -> String {
        let armory = create_job_with_execution(
            self.db(),
            &self.context.project_id,
            self.context.issue_id.as_deref().unwrap(),
            None,
        )
        .await;
        self.db()
            .execute(
                "UPDATE jobs SET status = 'idle', branch = NULL, uri_segment = ?1 WHERE id = ?1",
                params![armory.as_str()],
            )
            .await
            .unwrap();
        self.file_request("requested", &armory, true).await
    }

    async fn file_request(&self, cadence: &'static str, requester: &str, retry: bool) -> String {
        let mut spec = requests::testing::spec("test-lane", Some(&self.head));
        spec.project_id = self.context.project_id.clone();
        spec.project_key = "armed".into();
        spec.subject_job_id = self.context.job_id.clone();
        spec.requester_job_id = Some(requester.into());
        spec.requester_ref = format!("{cadence}:{requester}");
        spec.cadence = Some(cadence);
        spec.retry = retry;
        let coordinate = Coordinate::Commit(self.head.clone());
        let accepted = requests::accept(self.db(), &spec, &spec.suite, &coordinate)
            .await
            .unwrap();
        assert!(!accepted.joined);
        accepted.id
    }

    async fn settle_request(&self, id: &str, answer: CheckRequestAnswer) {
        let row = requests::load_request(self.db(), &self.context.project_id, id)
            .await
            .unwrap()
            .unwrap();
        requests::settle(&self.orch, self.db(), &row, answer).await;
        let row = requests::load_request(self.db(), &self.context.project_id, id)
            .await
            .unwrap()
            .unwrap();
        assert!(!row.is_open(), "{row:?}");
    }

    async fn answer_request(&self, id: &str, passed: bool, failing: &[&str], ran_at: i64) {
        let observed = self.observe(passed, failing, ran_at, |_| {}).await;
        self.settle_on(id, &observed).await;
    }

    async fn settle_on(&self, id: &str, observed: &FreshCheckObservationWrite) {
        let passed = observed.verdict == "passed";
        self.db()
            .execute(
                "UPDATE check_requests SET state = 'running', input_hash = ?1 WHERE id = ?2",
                params![observed.input_hash.as_str(), id],
            )
            .await
            .unwrap();
        let mut result: Box<ManualConfiguredCheckResult> =
            serde_json::from_value(serde_json::json!({
                "checkName": "test-lane", "commitSha": self.head,
                "treeHash": observed.tree_hash, "inputHash": observed.input_hash,
                "environmentFingerprint": observed.environment_fingerprint,
                "observationRef": "cairn://p/armed/check-observations/1",
                "reusable": observed.reusable, "disposition": "fresh",
                "passed": passed, "verified": passed, "outputTail": ""
            }))
            .unwrap();
        result.observation_id = Some(observed.id.clone());
        self.settle_request(id, CheckRequestAnswer::Complete { result })
            .await;
        let row = requests::load_request(self.db(), &self.context.project_id, id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.state, "recorded");
        assert_eq!(row.observation_id.as_deref(), Some(observed.id.as_str()));
    }

    fn advance_base_with_conflict(&self) -> String {
        let config = self.config.path().join("config");
        let store = jj::project_store_dir(&config, self.repo.path());
        let run = |args: &[&str]| {
            let output = Command::new(&self.bin)
                .args(args)
                .current_dir(&store)
                .env("JJ_CONFIG", config.join("jj/config.toml"))
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{args:?}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        };
        run(&["new", "main"]);
        std::fs::write(store.join("base.txt"), "base edit").unwrap();
        run(&["describe", "-m", "base edits the same line"]);
        run(&["bookmark", "set", "main", "-r", "@"]);
        jj_bookmark_commit(&self.bin, &config, self.repo.path(), "main")
    }

    async fn restart(mut self) -> Self {
        drop(self.orch);
        let db = LocalDb::open_migrated_for_test(self.disk.path().join("cairn.turso.db"))
            .await
            .unwrap();
        let orch = orchestrator_with_http_and_git_at(
            db,
            MockHttpClient::new(),
            MockGitClient::new(),
            &self.config,
        );
        self.held_drivers
            .push(requests::probe_preparation_for_test(&orch));
        cairn_pr::spawn_approved_merge_reconcile(&orch);
        Self { orch, ..self }
    }

    async fn on_forge(mut self, forge: Forge) -> Self {
        drop(self.orch);
        let db = LocalDb::open_migrated_for_test(self.disk.path().join("cairn.turso.db"))
            .await
            .unwrap();
        let orch =
            orchestrator_with_http_and_git_at(db, forge, git_that_releases_pins(), &self.config);
        self.held_drivers
            .push(requests::probe_preparation_for_test(&orch));
        Self { orch, ..self }
    }

    async fn settled(&self) -> MergeIntent {
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let intent = merge_intents::get(self.db(), &self.context.mr_id)
                    .await
                    .unwrap()
                    .expect("the intent was recorded");
                if intent.state == MergeIntentState::Settled && intent.notified {
                    return intent;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the armed intent should settle and notify")
    }

    async fn assert_disarmed(&self, reason: &str) {
        let intent = self.settled().await;
        let outcome = intent.outcome.unwrap();
        assert!(outcome.contains(reason), "{outcome}");
        assert!(read_status(&self.orch, self.db(), &self.context.mr_id)
            .await
            .unwrap()
            .is_none());
        assert_eq!(mr_status(self.db(), &self.context.mr_id).await, "open");
        self.assert_wake(&intent.request.id, &outcome).await;
    }

    async fn assert_landed(&self) {
        let intent = self.settled().await;
        assert_eq!(mr_status(self.db(), &self.context.mr_id).await, "merged");
        let landed = jj_bookmark_commit(
            &self.bin,
            &self.config.path().join("config"),
            self.repo.path(),
            "main",
        );
        assert_ne!(landed, self.base);
        assert_eq!(
            text_column(
                self.db(),
                "SELECT actor_identity FROM pr_resolution_attributions WHERE merge_request_id = ?1",
                &self.context.mr_id,
            )
            .await
            .as_deref(),
            Some(self.armer_home.as_str())
        );
        self.assert_wake(&intent.request.id, intent.outcome.as_deref().unwrap())
            .await;
    }

    async fn assert_wake(&self, intent_id: &str, outcome: &str) {
        let message = self
            .db()
            .query_opt(
                "SELECT messages.content FROM attention_pushes
                   JOIN messages ON messages.id = attention_pushes.fingerprint
                  WHERE attention_pushes.recipient = ?1
                    AND messages.id = ?2 AND attention_pushes.wake = 'wake'",
                params![self.armer.as_str(), format!("armed-merge:{intent_id}")],
                |row| row.text(0),
            )
            .await
            .unwrap()
            .expect("the unsubscribed armer receives the settlement");
        assert!(message.contains(outcome), "{message}");
    }
}

fn feature_template(config: Option<serde_json::Value>) -> VcsTemplate {
    let config = config.map(|config| config.to_string());
    VcsTemplate::get(
        &common::pinned_jj_bin().to_string_lossy(),
        &format!("cairn_pr::armed_merge::feature {config:?}"),
        false,
        1,
        |jj, layout| {
            init_jj_project(&layout.repo);
            if let Some(config) = &config {
                std::fs::create_dir(layout.repo.join(".cairn")).unwrap();
                std::fs::write(layout.repo.join(".cairn/config.yaml"), config).unwrap();
                for args in [&["add", "-A"][..], &["commit", "-qm", "checks"][..]] {
                    assert!(Command::new("git")
                        .args(args)
                        .current_dir(&layout.repo)
                        .status()
                        .unwrap()
                        .success());
                }
            }
            let ws = &layout.workspaces[0];
            common::provision_jj_workspace_in(jj, &layout.store, &layout.repo, ws, "feature");
            std::fs::write(ws.join("change.txt"), "feature change\n").unwrap();
            jj::seal(jj, ws, "feature work", None).unwrap();
        },
    )
}

fn seal_feature(bin: &str, config: &Path, path: &str, text: &str) {
    let ws = config.join("feature-ws");
    std::fs::write(ws.join(path), text).unwrap();
    jj::seal(&jj::environment(bin, config), &ws, "feature work", None).unwrap();
}

#[tokio::test]
async fn arms_then_lands_when_checks_and_review_settle() {
    let Some(s) = Scenario::new(true, false).await else {
        return;
    };
    s.arm().await;
    s.assert_waiting_for("review").await;
    s.assert_waiting_for("test-lane").await;
    s.record_check(true).await;
    reconcile_affected(&s.orch, &s.context.job_id)
        .await
        .unwrap();
    s.assert_waiting_for("review").await;
    s.finish_review("approved").await;
    cairn_pr::PrHost.merge_inputs_changed(&s.orch, &s.review);
    s.assert_landed().await;
}

#[tokio::test]
async fn a_ready_head_lands_during_arm() {
    let Some(s) = Scenario::new(true, false).await else {
        return;
    };
    s.record_check(true).await;
    s.finish_review("approved").await;
    s.arm().await;
    assert_eq!(mr_status(s.db(), &s.context.mr_id).await, "merged");
    s.assert_landed().await;
}

#[tokio::test]
async fn reserving_the_base_disarms_an_agents_merge_and_refuses_another() {
    let Some(s) = Scenario::new(false, false).await else {
        return;
    };
    s.arm().await;
    s.assert_waiting_for("review").await;
    reserve_base_merges(s.db(), &s.context.project_id).await;
    reconcile_affected(&s.orch, &s.review).await.unwrap();
    s.assert_disarmed("tell the operator").await;

    let refused = s
        .arm_as(
            PrResolutionAttribution::agent(s.armer_home.clone()),
            Some(s.armer.clone()),
        )
        .await
        .unwrap_err();
    assert!(refused.contains("tell the operator"), "{refused}");
}

#[tokio::test]
async fn saving_only_you_tells_an_agent_whose_merge_still_waits() {
    use cairn_core_base::merge_requests::testing::enrolled_device;
    let Some(s) = Scenario::new(true, false).await else {
        return;
    };
    s.arm().await;
    s.assert_waiting_for("review").await;
    s.assert_waiting_for("test-lane").await;
    cairn_core::projects::base_merge_authority::change_authority(
        &s.orch,
        s.db(),
        &s.context.project_id,
        cairn_core::models::BaseMergeAuthority::Operator,
        &enrolled_device(cairn_common::identity::KeyBacking::OsBacked),
    )
    .await
    .unwrap();
    s.assert_disarmed("tell the operator").await;
}

#[tokio::test]
async fn an_operators_armed_merge_lands_on_a_reserved_base() {
    let Some(s) = Scenario::new(false, false).await else {
        return;
    };
    s.arm_as(PrResolutionAttribution::operator_ui(), None)
        .await
        .unwrap();
    reserve_base_merges(s.db(), &s.context.project_id).await;
    reconcile_affected(&s.orch, &s.review).await.unwrap();
    s.assert_waiting_for("review").await;
    s.finish_review("approved").await;
    reconcile_affected(&s.orch, &s.review).await.unwrap();
    s.settled().await;
    assert_eq!(mr_status(s.db(), &s.context.mr_id).await, "merged");
}

#[tokio::test]
async fn disarms_when_the_live_head_advances() {
    let Some(s) = Scenario::new(false, false).await else {
        return;
    };
    s.arm().await;
    s.assert_waiting_for("review").await;
    seal_feature(
        &s.bin,
        &s.config.path().join("config"),
        "change.txt",
        "new head",
    );
    cairn_pr::PrHost.merge_inputs_changed(&s.orch, &s.context.job_id);
    s.assert_disarmed("advanced").await;
}

#[tokio::test]
async fn disarms_when_canonical_review_requests_changes() {
    let Some(s) = Scenario::new(false, false).await else {
        return;
    };
    s.arm().await;
    s.assert_waiting_for("review").await;
    s.finish_review("changes_requested").await;
    cairn_pr::PrHost.merge_inputs_changed(&s.orch, &s.review);
    s.assert_disarmed("requested changes").await;
}

#[tokio::test]
async fn disarms_when_review_ends_without_approval() {
    let Some(s) = Scenario::new(false, false).await else {
        return;
    };
    s.arm().await;
    s.assert_waiting_for("review").await;
    s.db()
        .execute(
            "UPDATE jobs SET status = 'failed' WHERE id = ?1",
            params![s.review.as_str()],
        )
        .await
        .unwrap();
    reconcile_affected(&s.orch, &s.review).await.unwrap();
    s.assert_disarmed("without approving").await;
}

#[tokio::test]
async fn disarms_when_operator_stops_the_canonical_review() {
    use cairn_core::models::JobStatus;
    use cairn_workflow::advancement::recompute_job_status_conn;

    let Some(s) = Scenario::new(false, false).await else {
        return;
    };
    s.db()
        .execute(
            "UPDATE jobs SET status = 'pending' WHERE id = ?1",
            params![s.review.as_str()],
        )
        .await
        .unwrap();
    s.arm().await;
    s.assert_waiting_for("review").await;
    s.db()
        .execute(
            "INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
             VALUES ('review-session', ?1, 'claude', 'open', 1, 1, 1)",
            params![s.review.as_str()],
        )
        .await
        .unwrap();
    s.db()
        .execute(
            "INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, end_reason,
                                created_at, updated_at, ended_at)
             VALUES ('review-turn', 'review-session', ?1, 1, 'interrupted', 'resume', 'user_stop',
                     1, 2, 2)",
            params![s.review.as_str()],
        )
        .await
        .unwrap();
    let projected = s
        .db()
        .read(|conn| {
            let review = s.review.clone();
            Box::pin(async move { recompute_job_status_conn(conn, &review).await })
        })
        .await
        .unwrap();
    assert_eq!(projected, JobStatus::Pending);
    cairn_pr::PrHost.merge_inputs_changed(&s.orch, &s.review);
    s.assert_disarmed("stopped without approving").await;
}

#[tokio::test]
async fn disarms_when_pr_state_becomes_terminal_and_ignores_duplicate_signals() {
    for status in ["closed", "merged"] {
        let Some(s) = Scenario::new(false, false).await else {
            return;
        };
        s.arm().await;
        s.assert_waiting_for("review").await;
        s.db()
            .execute(
                "UPDATE merge_requests SET status = ?1 WHERE id = ?2",
                params![status, s.context.mr_id.as_str()],
            )
            .await
            .unwrap();
        reconcile_affected(&s.orch, &s.context.job_id)
            .await
            .unwrap();
        let intent = s.settled().await;
        let outcome = intent.outcome.as_deref().unwrap();
        assert!(outcome.contains(&format!("the pull request is {status}")));
        s.assert_wake(&intent.request.id, outcome).await;

        s.finish_review("approved").await;
        reconcile_affected(&s.orch, &s.review).await.unwrap();
        reconcile_affected(&s.orch, &s.context.job_id)
            .await
            .unwrap();
        let settled = s.settled().await;
        assert_eq!(settled.request.id, intent.request.id);
        assert_eq!(settled.outcome, intent.outcome);
        let config = s.config.path().join("config");
        assert_eq!(
            jj_bookmark_commit(&s.bin, &config, s.repo.path(), "main"),
            s.base
        );
    }
}

#[tokio::test]
async fn cancellation_disarms_and_notifies_without_landing() {
    let Some(s) = Scenario::new(false, false).await else {
        return;
    };
    s.arm().await;
    s.assert_waiting_for("review").await;
    for expected in [CancelOutcome::Cancelled, CancelOutcome::NothingToCancel] {
        let cancelled = cancel(&s.orch, s.db(), &s.context.mr_id, None)
            .await
            .unwrap();
        assert_eq!(cancelled.outcome, expected, "{}", cancelled.reply);
    }
    s.finish_review("approved").await;
    reconcile_affected(&s.orch, &s.review).await.unwrap();
    s.assert_disarmed("cancelled").await;
}

#[tokio::test]
async fn a_lost_answer_disarms_once_and_a_new_arm_lands() {
    let Some(scenario) = Scenario::new(false, false).await else {
        return;
    };
    let (_host, origin) = add_fetchable_github_origin(scenario.repo.path());
    insert_github_app(scenario.db()).await;
    scenario
        .db()
        .execute(
            "UPDATE merge_requests SET is_local = 0, github_pr_number = 5,
                    github_pr_url = 'https://github.com/octo/widget/pull/5' WHERE id = ?1",
            params![scenario.context.mr_id.as_str()],
        )
        .await
        .unwrap();
    let forge = Forge::new(&origin, 5);
    let mut scenario = scenario.on_forge(forge.clone()).await;
    scenario.context.is_local = false;
    let config = scenario.config.path().join("config");
    jj::tests::push_bookmark_to_origin(
        &jj::environment(&scenario.bin, &config),
        &jj::project_store_dir(&config, scenario.repo.path()),
        "feature",
    );
    forge.open("feature");
    protect_main(&origin);
    scenario.finish_review("approved").await;

    forge.answer(Answer::Refuse(500, ""));
    scenario.arm().await;
    scenario.assert_disarmed("unknown outcome").await;
    reconcile_affected(&scenario.orch, &scenario.context.job_id)
        .await
        .unwrap();
    assert_eq!(forge.merges().len(), 1, "one arm sends one merge");

    age_merge_attempts(scenario.db(), 120).await;
    scenario.arm().await;
    let intent = scenario.settled().await;
    assert_eq!(
        mr_status(scenario.db(), &scenario.context.mr_id).await,
        "merged",
        "{:?}",
        intent.outcome
    );
    assert_eq!(
        intent.request.head_sha, scenario.head,
        "the reviewed head is still the submitted one"
    );
    assert_eq!(forge.merges().len(), 2);
}

#[tokio::test]
async fn a_direct_merge_marks_its_job_as_landing_only_while_it_runs() {
    use cairn_core_base::merge_requests::landing_journal::job_is_landing;
    use std::sync::{Arc, Mutex};
    let Some(scenario) = Scenario::new(false, false).await else {
        return;
    };
    let (_host, origin) = add_fetchable_github_origin(scenario.repo.path());
    insert_github_app(scenario.db()).await;
    scenario
        .db()
        .execute(
            "UPDATE merge_requests SET is_local = 0, github_pr_number = 5,
                    github_pr_url = 'https://github.com/octo/widget/pull/5' WHERE id = ?1",
            params![scenario.context.mr_id.as_str()],
        )
        .await
        .unwrap();
    let forge = Forge::new(&origin, 5);
    let scenario = scenario.on_forge(forge.clone()).await;
    let config = scenario.config.path().join("config");
    jj::tests::push_bookmark_to_origin(
        &jj::environment(&scenario.bin, &config),
        &jj::project_store_dir(&config, scenario.repo.path()),
        "feature",
    );
    forge.open("feature");
    protect_main(&origin);
    scenario.finish_review("approved").await;

    let job = scenario.context.job_id.clone();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let observe = || {
        let (job, seen) = (job.clone(), seen.clone());
        move || seen.lock().unwrap().push(job_is_landing(&job))
    };
    let merge = || {
        cairn_pr::actions::merge_pr_for_operator(
            &scenario.orch,
            &job,
            None,
            Some(PrResolutionAttribution::operator_ui()),
        )
    };

    let refused = observe();
    forge.at(Moment::BeforeRead(1), move |_| refused());
    forge.answer(Answer::Refuse(405, "not allowed"));
    assert!(!job_is_landing(&job));
    merge().await.map(|_| ()).expect_err("the forge refuses");
    assert_eq!(*seen.lock().unwrap(), [true]);
    assert!(!job_is_landing(&job), "a refused landing leaves no mark");

    forge.after_merge(observe());
    merge().await.map(|_| ()).unwrap();
    assert_eq!(*seen.lock().unwrap(), [true, true]);
    assert!(!job_is_landing(&job), "a finished landing leaves no mark");
    assert_eq!(
        mr_status(scenario.db(), &scenario.context.mr_id).await,
        "merged"
    );
}

#[tokio::test]
async fn startup_reconciles_an_armed_head_from_disk() {
    let Some(s) = Scenario::new(false, false).await else {
        return;
    };
    s.arm().await;
    s.assert_waiting_for("review").await;
    s.finish_review("approved").await;
    s.restart().await.assert_landed().await;
}

#[tokio::test]
async fn review_approval_alone_cannot_land_and_a_red_check_disarms() {
    let Some(s) = Scenario::new(true, false).await else {
        return;
    };
    s.arm().await;
    s.finish_review("approved").await;
    reconcile_affected(&s.orch, &s.review).await.unwrap();
    s.assert_waiting_for("test-lane").await;
    s.record_check(false).await;
    cairn_pr::PrHost.merge_inputs_changed(&s.orch, &s.context.job_id);
    s.assert_disarmed("test-lane").await;
}

#[tokio::test]
async fn a_red_wholly_covered_by_open_main_incidents_lands_and_is_recorded_as_mains() {
    let Some(s) = Scenario::new(true, false).await else {
        return;
    };
    s.open_incident(41, "a::main_red").await;
    s.arm().await;
    s.record_verdict(false, &["a::main_red"]).await;
    reconcile_affected(&s.orch, &s.context.job_id)
        .await
        .unwrap();
    s.assert_waiting_for("review").await;
    s.finish_review("approved").await;
    cairn_pr::PrHost.merge_inputs_changed(&s.orch, &s.review);
    s.assert_landed().await;
    let stored = text_column(
        s.db(),
        "SELECT lane_snapshot FROM pr_resolution_attributions WHERE merge_request_id = ?1",
        &s.context.mr_id,
    )
    .await
    .unwrap();
    let snapshot: serde_json::Value = serde_json::from_str(&stored).unwrap();
    let lane = &snapshot["systematicChecks"][0];
    assert_eq!(lane["state"], "failed", "{stored}");
    assert_eq!(
        lane["mainOwn"],
        serde_json::json!({
            "kind": "openIncidents",
            "incidents": ["cairn://p/armed/41"],
        }),
        "{stored}"
    );
}

#[tokio::test]
async fn incidents_unreadable_after_the_claim_leave_the_merge_armed_to_land_later() {
    for broken_at in [
        "UPDATE OF state ON merge_intents WHEN NEW.state = 'landing'",
        "INSERT ON merge_attempt_events",
    ] {
        let Some(s) = Scenario::new(true, false).await else {
            return;
        };
        let incident = s.open_incident(41, "a::main_red").await;
        s.db()
            .execute(
                "UPDATE jobs SET submission_gate = 1 WHERE id = ?1",
                params![s.context.job_id.as_str()],
            )
            .await
            .unwrap();
        s.db()
            .execute(
                "INSERT INTO pr_submissions (id, project_id, issue_id, execution_id, job_id, node_id,
                     merge_request_id, branch, head_oid, generation, artifact_id, artifact_version,
                     submitted_at_ms)
                 SELECT 'submission', project_id, issue_id, 'armed-execution', job_id, 'builder', id,
                        source_branch, head_sha, 1, 'artifact', 1, 1
                 FROM merge_requests WHERE id = ?1",
                params![s.context.mr_id.as_str()],
            )
            .await
            .unwrap();
        s.arm().await;
        s.record_verdict(false, &["a::main_red"]).await;
        s.finish_review("approved").await;
        s.db()
            .execute_script(format!(
                "CREATE TRIGGER unreadable_incident AFTER {broken_at} BEGIN
                     UPDATE issues SET number = 'unreadable' WHERE id = '{incident}';
                 END;"
            ))
            .await
            .unwrap();
        reconcile_affected(&s.orch, &s.review).await.unwrap();

        let broken = text_column(
            s.db(),
            "SELECT CAST(number AS TEXT) FROM issues WHERE id = ?1",
            &incident,
        )
        .await;
        assert_eq!(broken.as_deref(), Some("unreadable"), "{broken_at}");
        let intent = merge_intents::get(s.db(), &s.context.mr_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(intent.state, MergeIntentState::Armed, "{broken_at}");
        assert_eq!(mr_status(s.db(), &s.context.mr_id).await, "open");
        let violations = s
            .db()
            .query_opt(
                "SELECT COUNT(*) FROM merge_attempt_events WHERE state = 'violation'",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap();
        assert_eq!(violations, Some(0), "{broken_at}");

        s.db()
            .execute_script(format!(
                "DROP TRIGGER unreadable_incident;
                 UPDATE issues SET number = 41 WHERE id = '{incident}';"
            ))
            .await
            .unwrap();
        reconcile_affected(&s.orch, &s.review).await.unwrap();
        s.assert_landed().await;
    }
}

#[tokio::test]
async fn a_red_with_an_uncovered_test_or_a_closed_incident_disarms() {
    for (closed, failing) in [
        (false, &["a::main_red", "b::own_red"][..]),
        (true, &["a::main_red"][..]),
    ] {
        let Some(s) = Scenario::new(true, false).await else {
            return;
        };
        let issue = s.open_incident(41, "a::main_red").await;
        if closed {
            s.db()
                .execute(
                    "UPDATE issues SET status = 'closed', closed_at = 2 WHERE id = ?1",
                    params![issue.as_str()],
                )
                .await
                .unwrap();
        }
        s.arm().await;
        s.record_verdict(false, failing).await;
        cairn_pr::PrHost.merge_inputs_changed(&s.orch, &s.context.job_id);
        s.assert_disarmed("test-lane").await;
    }
}

#[tokio::test]
async fn disarms_when_the_base_moves_into_conflict() {
    let Some(s) = Scenario::new(false, true).await else {
        return;
    };
    s.arm().await;
    s.assert_waiting_for("review").await;
    let new_base = s.advance_base_with_conflict();
    assert_ne!(new_base, s.base);
    s.finish_review("approved").await;
    cairn_pr::PrHost.merge_inputs_changed(&s.orch, &s.review);
    s.assert_disarmed("conflict").await;
    let config = s.config.path().join("config");
    assert_eq!(
        jj_bookmark_commit(&s.bin, &config, s.repo.path(), "main"),
        new_base
    );
    assert_eq!(
        jj_bookmark_commit(&s.bin, &config, s.repo.path(), "feature"),
        s.head
    );
}

#[tokio::test]
async fn a_failed_handoff_suite_lands_once_another_jobs_retry_passes() {
    let Some(s) = Scenario::handoff().await else {
        return;
    };
    s.finish_review("approved").await;
    let handoff = s.file_handoff().await;
    s.answer_request(&handoff, false, &["a::flaky"], 100).await;
    let retry = s.file_retry_from_another_execution().await;
    s.answer_request(&retry, true, &[], 200).await;
    s.arm().await;
    s.assert_landed().await;
}

#[tokio::test]
async fn a_newer_handoff_failure_outranks_an_older_pass() {
    let Some(s) = Scenario::handoff().await else {
        return;
    };
    s.finish_review("approved").await;
    let handoff = s.file_handoff().await;
    s.answer_request(&handoff, true, &[], 100).await;
    let retry = s.file_retry_from_another_execution().await;
    s.answer_request(&retry, false, &["a::broken"], 200).await;
    s.arm().await;
    s.assert_disarmed("test-lane").await;
}

#[tokio::test]
async fn an_open_retry_of_a_failed_handoff_suite_holds_the_merge_until_it_settles() {
    for ending in ["passed", "failed", "lost"] {
        let Some(s) = Scenario::handoff().await else {
            return;
        };
        s.finish_review("approved").await;
        let handoff = s.file_handoff().await;
        s.answer_request(&handoff, false, &["a::flaky"], 100).await;
        let retry = s.file_retry_from_another_execution().await;
        s.arm().await;
        s.assert_waiting_for("check `test-lane`").await;
        match ending {
            "passed" => s.answer_request(&retry, true, &[], 200).await,
            "failed" => s.answer_request(&retry, false, &["a::flaky"], 200).await,
            _ => {
                let evidence = "the machine went away".to_string();
                s.settle_request(&retry, CheckRequestAnswer::Lost { evidence })
                    .await;
            }
        }
        if ending == "passed" {
            s.assert_landed().await;
        } else {
            s.assert_disarmed("test-lane").await;
        }
    }
}

#[tokio::test]
async fn a_passed_handoff_suite_waits_for_its_own_open_lane_and_for_no_other_request() {
    let Some(s) = Scenario::handoff().await else {
        return;
    };
    s.finish_review("approved").await;
    s.observe(true, &[], 100, |_| {}).await;
    let handoff = s.file_handoff().await;
    s.file_retry_from_another_execution().await;
    s.arm().await;
    s.assert_waiting_for("check `test-lane`").await;
    s.answer_request(&handoff, true, &[], 200).await;
    s.assert_landed().await;
}

#[tokio::test]
async fn a_handoff_suite_without_a_verified_verdict_holds_the_merge() {
    let Some(s) = Scenario::handoff().await else {
        return;
    };
    s.finish_review("approved").await;
    s.arm().await;
    s.assert_waiting_for("check `test-lane`").await;
    s.observe(true, &[], 100, |result| {
        result.target_results_json = Some(
            serde_json::json!({
                "parser": "nextest", "complete": true, "selection": "full",
                "passed": 0, "failed": 0, "skipped": 0, "failures": [],
            })
            .to_string(),
        );
    })
    .await;
    reconcile_affected(&s.orch, &s.context.job_id)
        .await
        .unwrap();
    s.assert_waiting_for("check `test-lane`").await;
}

#[tokio::test]
async fn a_pass_that_cannot_answer_the_handoff_suite_leaves_its_failure_standing() {
    let edits: [fn(&mut FreshCheckObservationWrite); 2] = [
        |result| result.verdict_platform = Some("unaccepted-platform".into()),
        |result| result.input_hash = "another-selection".into(),
    ];
    for edit in edits {
        let Some(s) = Scenario::handoff().await else {
            return;
        };
        s.finish_review("approved").await;
        let handoff = s.file_handoff().await;
        s.answer_request(&handoff, false, &["a::broken"], 100).await;
        let retry = s.file_retry_from_another_execution().await;
        let observed = s
            .observe(true, &[], 200, |result| {
                edit(result);
                result.environment_fingerprint = "another-environment".into();
            })
            .await;
        s.settle_on(&retry, &observed).await;
        s.arm().await;
        s.assert_disarmed("test-lane").await;
    }
}

#[tokio::test]
async fn a_handoff_failure_holds_no_merge_only_when_every_failure_is_mains() {
    for (failing, lands) in [
        (&["a::main_red"][..], true),
        (&["a::main_red", "b::own_red"][..], false),
    ] {
        let Some(s) = Scenario::handoff().await else {
            return;
        };
        s.open_incident(41, "a::main_red").await;
        s.finish_review("approved").await;
        let handoff = s.file_handoff().await;
        s.answer_request(&handoff, false, failing, 100).await;
        s.arm().await;
        if lands {
            s.assert_landed().await;
        } else {
            s.assert_disarmed("test-lane").await;
        }
    }
}

#[tokio::test]
async fn a_handoff_lane_kept_from_an_older_head_holds_the_merge_until_it_answers() {
    use cairn_core::execution::check_identity::{
        expected_verdict_runtime, verdict_environment_names, verdict_runtime,
    };

    for kept_passes in [true, false] {
        let check = serde_json::json!({
            "command": "true", "when": HANDOFF, "impact": ["change.txt"],
            "executor": {"requiredToolchains": ["bun"]},
        });
        let Some(mut s) = Scenario::with_check(Some(check.clone()), false).await else {
            return;
        };
        let check = serde_json::from_value(check).unwrap();
        let environment = cairn_checkenv::verdict_environment_with_runtime(
            &cairn_checkenv::verdict_environment_hash(verdict_environment_names(&check), |name| {
                std::env::var(name).ok()
            }),
            &expected_verdict_runtime(
                &verdict_runtime(&check),
                &cairn_checkenv::expected_toolchain_identity_in(s.repo.path()),
            ),
        );
        let inherited = s
            .observe(!kept_passes, &[], 100, |result| {
                result.reusable = true;
                result.verdict_environment_hash = Some(environment);
            })
            .await;
        let kept = s.file_handoff().await;
        s.submit_a_head_that_leaves_the_suite_inputs_unchanged()
            .await;
        s.finish_review("approved").await;
        let (standing, settled) = if kept_passes {
            (NodeCheckState::Failed, NodeCheckState::Passed)
        } else {
            (NodeCheckState::Passed, NodeCheckState::Failed)
        };
        assert_eq!(s.lane_state().await, standing);
        s.arm().await;
        s.assert_waiting_for("check `test-lane`").await;

        let mut answer = inherited;
        answer.id = uuid::Uuid::new_v4().simple().to_string();
        answer.public_handle = answer.id[..24].to_string();
        answer.ran_at = 200;
        answer.exit_code = i32::from(!kept_passes);
        answer.verdict = if kept_passes { "passed" } else { "failed" }.into();
        record_fresh_check_observation(s.orch.db.local.clone(), answer.clone()).unwrap();
        assert_eq!(s.lane_state().await, settled);
        s.settle_on(&kept, &answer).await;
        if kept_passes {
            s.assert_landed().await;
        } else {
            s.assert_disarmed("test-lane").await;
        }
    }
}

const REUSABLE_LANE: &str = r#"{"command": "true", "when": "handoff", "impact": ["change.txt"],
    "executor": {"requiredToolchains": ["bun"]}}"#;

impl Scenario {
    async fn handoff_answered_from_another_commit() -> Option<(Self, String)> {
        use cairn_core::execution::check_identity::{
            expected_verdict_runtime, verdict_environment_names, verdict_runtime,
        };

        let s = Self::with_check(Some(serde_json::from_str(REUSABLE_LANE).unwrap()), false).await?;
        let check = serde_json::from_str(REUSABLE_LANE).unwrap();
        let environment = cairn_checkenv::verdict_environment_with_runtime(
            &cairn_checkenv::verdict_environment_hash(verdict_environment_names(&check), |name| {
                std::env::var(name).ok()
            }),
            &expected_verdict_runtime(
                &verdict_runtime(&check),
                &cairn_checkenv::expected_toolchain_identity_in(s.repo.path()),
            ),
        );
        let handoff = s.file_handoff().await;
        let elsewhere = s
            .observe(true, &[], 100, |result| {
                result.commit_sha = "another-commit".into();
                result.governing_revision =
                    cairn_config::project_source::ConfigRevision::InTreeCommit(
                        "another-commit".into(),
                    );
                result.tree_hash = "another-tree".into();
                result.reusable = true;
                result.verdict_environment_hash = Some(environment);
            })
            .await;
        s.settle_on(&handoff, &elsewhere).await;
        assert_eq!(s.lane_state().await, NodeCheckState::Passed);
        Some((s, handoff))
    }

    // WHY: The check-semantics identity is fixed for a process, so the rebuild is modelled from the
    // other side: what is stored is re-keyed as an earlier build would have written it.
    async fn rebuild_with_other_check_semantics(self) -> Self {
        self.db()
            .execute_script(
                "DROP TRIGGER check_result_observations_immutable;
                 UPDATE check_result_observations
                    SET check_semantics_id = 'semantics-v1:earlier', input_hash = 'earlier-key';
                 UPDATE check_result_cache SET input_hash = 'earlier-key';
                 UPDATE check_requests SET input_hash = 'earlier-key';",
            )
            .await
            .unwrap();
        self.age_requests().await;
        self.restart().await
    }

    async fn age_requests(&self) {
        self.db()
            .execute("UPDATE check_requests SET accepted_at_ms = 1", ())
            .await
            .unwrap();
    }

    async fn requests_besides(&self, known: &str) -> Vec<String> {
        self.db()
            .query_all(
                "SELECT id FROM check_requests WHERE id <> ?1 AND suite = 'test-lane'",
                params![known],
                |row| row.text(0),
            )
            .await
            .unwrap()
    }

    async fn refiled(&self, known: &str) -> String {
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if let [id] = self.requests_besides(known).await.as_slice() {
                    return id.clone();
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the suite the merge waits on should be requested again")
    }
}

#[tokio::test]
async fn a_handoff_answer_a_rebuild_orphaned_is_run_again_for_the_armed_merge() {
    for passes in [true, false] {
        let Some((s, handoff)) = Scenario::handoff_answered_from_another_commit().await else {
            return;
        };
        s.arm().await;
        let armed = read_status(&s.orch, s.db(), &s.context.mr_id)
            .await
            .unwrap()
            .unwrap();
        assert!(
            !armed.waiting_on.iter().any(|on| on.contains("test-lane")),
            "{:?}",
            armed.waiting_on
        );

        let s = s.rebuild_with_other_check_semantics().await;
        let rerun = s.refiled(&handoff).await;
        for _ in 0..2 {
            reconcile_affected(&s.orch, &s.context.job_id)
                .await
                .unwrap();
        }
        assert_eq!(
            s.requests_besides(&handoff).await,
            std::slice::from_ref(&rerun)
        );
        s.assert_waiting_for("check `test-lane`").await;

        s.finish_review("approved").await;
        s.answer_request(&rerun, passes, &[], 200).await;
        if passes {
            s.assert_landed().await;
        } else {
            s.assert_disarmed("test-lane").await;
        }
    }
}

#[tokio::test]
async fn a_rebuild_runs_nothing_again_for_a_head_no_merge_waits_on() {
    let Some((s, handoff)) = Scenario::handoff_answered_from_another_commit().await else {
        return;
    };
    let s = s.rebuild_with_other_check_semantics().await;
    reconcile_affected(&s.orch, &s.context.job_id)
        .await
        .unwrap();
    assert_eq!(s.lane_state().await, NodeCheckState::Pending);
    let settled = cairn_core::internal::execution::checks_settlement::node_checks_settlement(
        &s.orch,
        &s.context.job_id,
        None,
    )
    .await
    .unwrap();
    assert_eq!(settled.verdict(), "incomplete", "{settled:?}");
    assert!(s.requests_besides(&handoff).await.is_empty());
}

fn endings_without_a_verdict() -> [CheckRequestAnswer; 2] {
    [
        CheckRequestAnswer::Lost {
            evidence: "the machine went away".into(),
        },
        CheckRequestAnswer::Cancelled {
            reason: "withdrawn by its requester".into(),
        },
    ]
}

#[tokio::test]
async fn a_handoff_lane_that_ends_without_a_verdict_disarms_and_is_not_repeated() {
    for ending in endings_without_a_verdict() {
        let Some(s) = Scenario::handoff().await else {
            return;
        };
        let handoff = s.file_handoff().await;
        s.arm().await;
        s.assert_waiting_for("check `test-lane`").await;
        s.settle_request(&handoff, ending).await;
        s.assert_disarmed("test-lane").await;
        assert!(s.requests_besides(&handoff).await.is_empty());
    }
}

#[tokio::test]
async fn a_request_filed_by_hand_that_ends_without_a_verdict_disarms_with_its_own_reason() {
    for (ending, reason) in endings_without_a_verdict()
        .into_iter()
        .zip(["the machine went away", "withdrawn by its requester"])
    {
        let Some(s) = Scenario::handoff().await else {
            return;
        };
        let by_hand = s.file_retry_from_another_execution().await;
        s.arm().await;
        s.assert_waiting_for("check `test-lane`").await;
        s.settle_request(&by_hand, ending).await;
        s.assert_disarmed(reason).await;
        assert!(s.requests_besides(&by_hand).await.is_empty());
    }
}

#[tokio::test]
async fn a_check_that_passes_while_the_merge_is_judged_lands_it() {
    let Some(s) = Scenario::handoff().await else {
        return;
    };
    s.finish_review("approved").await;
    let s = std::sync::Arc::new(s);
    let judged = s.clone();
    cairn_core::execution::checks::handoff::armed_suites_testing::run_once_between_reads(
        &s.orch,
        &s.context.job_id,
        async move {
            let handoff = judged.file_handoff().await;
            judged.answer_request(&handoff, true, &[], 100).await;
        },
    );
    s.arm().await;
    s.assert_landed().await;
}

#[tokio::test]
async fn a_handoff_lane_a_restart_cut_off_is_filed_again_and_keeps_the_merge_armed() {
    for ending in endings_without_a_verdict() {
        let Some(s) = Scenario::handoff().await else {
            return;
        };
        s.finish_review("approved").await;
        let handoff = s.file_handoff().await;
        s.arm().await;
        s.age_requests().await;
        let s = s.restart().await;
        s.settle_request(&handoff, ending).await;
        let rerun = s.refiled(&handoff).await;
        s.assert_waiting_for("check `test-lane`").await;
        s.answer_request(&rerun, true, &[], 200).await;
        s.assert_landed().await;
    }
}

#[tokio::test]
async fn a_lane_filed_in_the_second_of_a_restart_is_placed_before_or_after_it() {
    for (filed_at, before_the_restart) in [(100, true), (900, false)] {
        let Some(mut s) = Scenario::handoff().await else {
            return;
        };
        let handoff = s.file_handoff().await;
        s.arm().await;
        s.orch.boot_at -= 1;
        let second = s.orch.boot_at * 1000;
        s.orch.boot_at_ms = second + 800;
        s.db()
            .execute(
                "UPDATE check_requests SET accepted_at_ms = ?1",
                params![second + filed_at],
            )
            .await
            .unwrap();
        let [lost, _] = endings_without_a_verdict();
        s.settle_request(&handoff, lost).await;
        if before_the_restart {
            s.refiled(&handoff).await;
            s.assert_waiting_for("check `test-lane`").await;
        } else {
            s.assert_disarmed("test-lane").await;
            assert!(s.requests_besides(&handoff).await.is_empty());
        }
    }
}

#[tokio::test]
async fn a_review_lane_is_requested_only_once_its_producer_is_idle() {
    let Some(s) = Scenario::new(true, false).await else {
        return;
    };
    s.db()
        .execute_script(format!(
            "INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('producer-session', '{job}', 'claude', 'open', 1, 1, 1);
             INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason,
                                created_at, updated_at)
               VALUES ('producer-turn', 'producer-session', '{job}', 1, 'running', 'initial', 1, 1);
             UPDATE jobs SET current_turn_id = 'producer-turn' WHERE id = '{job}';",
            job = s.context.job_id,
        ))
        .await
        .unwrap();
    s.arm().await;
    s.assert_waiting_for("check `test-lane`").await;
    assert!(s.requests_besides("").await.is_empty());

    s.db()
        .execute(
            "UPDATE turns SET state = 'complete', ended_at = 2 WHERE id = 'producer-turn'",
            (),
        )
        .await
        .unwrap();
    reconcile_affected(&s.orch, &s.context.job_id)
        .await
        .unwrap();
    s.refiled("").await;
    s.assert_waiting_for("check `test-lane`").await;
}

#[tokio::test]
async fn a_member_lands_without_its_batch_suite_even_when_a_manual_run_was_red() {
    for red in [false, true] {
        let Some(s) = Scenario::batch(false).await else {
            return;
        };
        if red {
            s.record_check(false).await;
        }
        s.finish_review("approved").await;
        s.arm().await;
        s.assert_landed().await;
    }
}

#[tokio::test]
async fn a_batch_pull_request_waits_for_its_batch_suite_and_takes_its_verdict() {
    for (passes, failing) in [
        (true, &[][..]),
        (false, &[][..]),
        (false, &["a::main_red"][..]),
    ] {
        let Some(s) = Scenario::batch(true).await else {
            return;
        };
        s.open_incident(41, "a::main_red").await;
        s.finish_review("approved").await;
        let wave = s.file_request(BATCH, &s.context.job_id, false).await;
        s.arm().await;
        s.assert_waiting_for("check `test-lane`").await;
        let observed = s
            .observe(passes, failing, 100, |run| {
                run.cadence = BATCH.into();
                run.selection = Some("full".into());
            })
            .await;
        s.settle_on(&wave, &observed).await;
        if passes {
            s.assert_landed().await;
        } else {
            s.assert_disarmed("test-lane").await;
        }
        let promoted = s
            .db()
            .query_all(
                "SELECT source_observation_id FROM check_main_promotions",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(
            promoted,
            passes
                .then_some(observed.id)
                .into_iter()
                .collect::<Vec<_>>()
        );
    }
}

#[tokio::test]
async fn a_batch_verdict_answers_a_carried_head_only_when_the_patch_is_unchanged() {
    for outcome in ["unchanged", "changed"] {
        let Some(mut s) = Scenario::batch(true).await else {
            return;
        };
        let wave = s.file_request(BATCH, &s.context.job_id, false).await;
        s.answer_request(&wave, true, &[], 100).await;
        let tested = s.head.clone();
        s.submit_a_head_that_leaves_the_suite_inputs_unchanged()
            .await;
        s.record_carry(&tested, outcome).await;
        s.finish_review("approved").await;
        s.arm().await;
        if outcome == "unchanged" {
            s.assert_landed().await;
        } else {
            s.assert_waiting_for("check `test-lane`").await;
        }
    }
}
