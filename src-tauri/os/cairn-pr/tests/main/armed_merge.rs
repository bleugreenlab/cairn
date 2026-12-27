use std::path::Path;
use std::process::Command;
use std::time::Duration;

use cairn_core::execution::cache::{
    record_fresh_check_observation, testing::observation, SealedCheckCoordinate,
};
use cairn_core::execution::checks_status::{node_check_statuses_at_head, NodeCheckState};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::merge_requests::port::PrPort;
use cairn_core_base::jj;
use cairn_core_base::merge_intents::{self, MergeIntent, MergeIntentState};
use cairn_core_base::services::testing::{MockGitClient, MockHttpClient};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_pr::actions::{MrContext, PrResolutionAttribution};
use cairn_pr::armed_merge::{arm, cancel, read_status, reconcile_affected, ArmMerge};
use tempfile::TempDir;

use super::common;
use super::pr_actions::seed_active_review;
use super::pr_actions_fixtures::*;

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
}

impl Scenario {
    async fn new(with_check: bool, conflicting_edit: bool) -> Option<Self> {
        let bin = common::jj_bin()?;
        let (disk, db) = common::migrated_db().await;
        let repo = temp_jj_project();
        let repo_path = repo.path().to_str().unwrap();
        if with_check {
            std::fs::create_dir(repo.path().join(".cairn")).unwrap();
            std::fs::write(
                repo.path().join(".cairn/config.yaml"),
                "checks:\n  test-lane:\n    command: 'true'\n    when: review\n",
            )
            .unwrap();
            for args in [&["add", "-A"][..], &["commit", "-qm", "checks"][..]] {
                assert!(Command::new("git")
                    .args(args)
                    .current_dir(repo.path())
                    .status()
                    .unwrap()
                    .success());
            }
        }
        let project = create_project(&db, "armed", repo_path).await;
        cairn_core::projects::library_trust::trust_for_test(&db, &project).await;
        let issue = create_issue(&db, &project, 1).await;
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
        let (config, orch) =
            orchestrator_with_http_and_git(db, MockHttpClient::new(), MockGitClient::new()).await;
        let config_dir = config.path().join("config");
        provision_jj_merge(&config_dir, repo.path());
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
        arm(
            &self.orch,
            self.db(),
            &self.context,
            ArmMerge {
                method: None,
                precondition: None,
                attribution: PrResolutionAttribution::agent(self.armer_home.clone()),
                subscriber_job_id: Some(self.armer.clone()),
                response_run_id: None,
            },
        )
        .await
        .unwrap();
    }

    async fn assert_waiting_for(&self, gate: &str) {
        let armed = read_status(&self.orch, self.db(), &self.context.mr_id)
            .await
            .unwrap()
            .expect("the intent should remain armed");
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
                 VALUES (?1, ?2, 'review-verdict', 1, ?3, 1, 'verdict', 1, 1, ?4, ?2)",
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
        result.sealed_coordinate = SealedCheckCoordinate::new(
            &self.head,
            result.governing_revision.clone(),
            &result.tree_hash,
            &result.input_hash,
        );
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
        record_fresh_check_observation(self.orch.db.local.clone(), result).unwrap();
        self.orch
            .invalidate_node_check_status(&self.context.job_id, "check settled");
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

    async fn restart(self) -> Self {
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
        cairn_pr::spawn_approved_merge_reconcile(&orch);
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
    cancel(&s.orch, s.db(), &s.context.mr_id).await.unwrap();
    s.finish_review("approved").await;
    reconcile_affected(&s.orch, &s.review).await.unwrap();
    s.assert_disarmed("cancelled").await;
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
