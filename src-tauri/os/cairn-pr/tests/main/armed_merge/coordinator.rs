use cairn_core_base::batch_merge_members::{self as members, MemberStatus};
use cairn_core_base::merge_batches::{self as batches, BatchState, MergeBatch};
use cairn_pr::batch_coordinator::reconcile_project;

use super::*;

impl Scenario {
    async fn due(check: Option<serde_json::Value>) -> Option<Self> {
        let mut config = serde_json::json!({"batchedMerge": {"enabled": true, "maxLines": 1}});
        if let Some(check) = check {
            config["checks"] = serde_json::json!({"test-lane": check});
        }
        let s = Self::with_config(Some(config), false).await?;
        s.finish_review("approved").await;
        s.arm().await;
        Some(s)
    }

    async fn coordinate(&self) {
        reconcile_project(&self.orch, &self.context.project_id)
            .await
            .unwrap();
    }

    async fn batch_row(&self) -> MergeBatch {
        let id = self
            .text("SELECT id FROM merge_batches ORDER BY seq DESC LIMIT 1")
            .await;
        batches::get(self.db(), &id).await.unwrap().unwrap()
    }

    async fn text(&self, sql: &str) -> String {
        self.db()
            .query_opt_text(sql, ())
            .await
            .unwrap()
            .unwrap_or_else(|| panic!("no row: {sql}"))
    }

    async fn number(&self, sql: &str) -> i64 {
        self.db().query_opt_i64(sql, ()).await.unwrap().unwrap()
    }

    async fn open_batch_pull(&self) -> (MergeBatch, String) {
        let batch = self.batch_row().await;
        assert_eq!(batch.state, BatchState::Active);
        let carrier = self
            .db()
            .query_opt_text(
                "SELECT id FROM jobs WHERE execution_id = ?1",
                params![batch.execution_id.as_deref().unwrap()],
            )
            .await
            .unwrap()
            .expect("the first execution carries the branch");
        cairn_pr::PrHost
            .open_pr_for_job(
                &self.orch,
                self.db(),
                &carrier,
                &self.context.project_id,
                batch.issue_id.as_deref(),
                &batch.branch,
                Some("main"),
                "Batch merge #1",
                None,
            )
            .await
            .unwrap();
        (batch, carrier)
    }

    async fn give_issue_a_thread(&self) {
        self.db()
            .execute_script(format!(
                "INSERT INTO threads(id, project_id, name, created_at, updated_at)
                   VALUES ('owner', '{project}', 'owner', 1, 1);
                 INSERT INTO jobs(id, project_id, thread_id, status, created_at, updated_at)
                   VALUES ('owner-job', '{project}', 'owner', 'idle', 1, 1);
                 UPDATE threads SET session_job_id = 'owner-job' WHERE id = 'owner';
                 UPDATE issues SET parent_thread_id = 'owner' WHERE id = '{issue}';",
                project = self.context.project_id,
                issue = self.context.issue_id.as_deref().unwrap(),
            ))
            .await
            .unwrap();
    }

    async fn replace_thread_session(&self, job: &str) {
        self.db()
            .execute_script(format!(
                "INSERT INTO jobs(id, project_id, thread_id, status, created_at, updated_at)
                   VALUES ('{job}', '{project}', 'owner', 'idle', 1, 1);
                 UPDATE threads SET session_job_id = '{job}' WHERE id = 'owner';",
                project = self.context.project_id,
            ))
            .await
            .unwrap();
    }

    async fn thread_notices(&self, key: &str) -> i64 {
        self.number(&format!(
            "SELECT COUNT(*) FROM attention_pushes p JOIN messages m ON m.id = p.fingerprint
               JOIN jobs j ON j.id = p.recipient
              WHERE j.thread_id = 'owner' AND m.id LIKE '{key}:%'"
        ))
        .await
    }

    async fn merge_as_operator(&self, job: &str) {
        cairn_pr::actions::merge_pr_for_operator(
            &self.orch,
            job,
            None,
            Some(PrResolutionAttribution::operator_ui()),
        )
        .await
        .unwrap();
    }

    async fn cancel_member_in_place(&self) {
        self.db()
            .execute(
                "UPDATE batch_merge_members SET status = 'cancelled', outcome = 'withdrawn'
                  WHERE status = 'sealed'",
                (),
            )
            .await
            .unwrap();
    }

    async fn revert_and_bring_back(&self, batch: &MergeBatch) {
        let store = jj::project_store_dir(&self.config.path().join("config"), self.repo.path());
        let git = jj::StoreGit::of(&store).unwrap();
        let sealed = self.branch(&batch.branch);
        let date = "1700000000 +0000";
        let base = git
            .output(&["rev-parse", &format!("{}^{{tree}}", self.base)])
            .unwrap();
        let revert = format!("Revert\n\nThis reverts commit {sealed}.");
        let reverted = git
            .commit_tree(base.trim(), &sealed, &revert, date)
            .unwrap();
        let edit = jj::TreeEdit::Write {
            mode: 0o100644,
            bytes: b"the change again, edited\n".to_vec(),
        };
        let tree = git
            .overlay_tree(base.trim(), &[("change.txt".to_string(), edit)].into())
            .unwrap();
        let head = git
            .commit_tree(&tree, &reverted, "follow-up", date)
            .unwrap();
        jj::install_default_landing(&store, &[(&batch.branch, &sealed, &head)]).unwrap();
        self.db()
            .execute(
                "UPDATE merge_requests SET head_sha = ?1 WHERE source_branch = ?2",
                params![head.as_str(), batch.branch.as_str()],
            )
            .await
            .unwrap();
    }

    async fn second_member(&self) -> String {
        let config = self.config.path().join("config");
        let store = jj::project_store_dir(&config, self.repo.path());
        let git = jj::StoreGit::of(&store).unwrap();
        let edit = jj::TreeEdit::Write {
            mode: 0o100644,
            bytes: b"second\n".to_vec(),
        };
        let base = git
            .output(&["rev-parse", &format!("{}^{{tree}}", self.base)])
            .unwrap();
        let tree = git
            .overlay_tree(base.trim(), &[("second.txt".to_string(), edit)].into())
            .unwrap();
        let head = git
            .commit_tree(&tree, &self.base, "second", "1700000000 +0000")
            .unwrap();
        jj::create_bookmark_at_commit(&store, "second", &head).unwrap();
        let project = &self.context.project_id;
        let issue = create_issue(self.db(), project, 2).await;
        insert_execution(self.db(), "second-execution", project, &issue).await;
        let job =
            create_job_with_execution(self.db(), project, &issue, Some("second-execution")).await;
        let mr = create_local_merge_request(self.db(), &job, project, &issue).await;
        self.db()
            .execute_script(format!(
                "UPDATE projects SET next_issue_number = 3;
                 UPDATE jobs SET branch = 'second', uri_segment = 'builder' WHERE id = '{job}';
                 UPDATE merge_requests SET head_sha = '{head}', source_branch = 'second',
                                           title = 'Second' WHERE id = '{mr}';
                 INSERT INTO batch_merge_members
                     (id, project_id, merge_request_id, issue_id, execution_id, job_id, head_sha,
                      merge_method, actor_kind, surface, notification_destination, enrolled_at,
                      updated_at)
                   VALUES ('second', '{project}', '{mr}', '{issue}', 'second-execution', '{job}',
                           '{head}', 'squash', 'agent', 'agent-resource-write', '{}', -99999, 1);
                 UPDATE batch_merge_members SET enrolled_at = -100000 WHERE id <> 'second';",
                self.armer
            ))
            .await
            .unwrap();
        mr
    }

    fn main_holds(&self, path: &str) -> bool {
        let store = jj::project_store_dir(&self.config.path().join("config"), self.repo.path());
        jj::StoreGit::of(&store)
            .unwrap()
            .output(&["cat-file", "-e", &format!("{}:{path}", self.main())])
            .is_ok()
    }

    fn branch(&self, name: &str) -> String {
        jj_bookmark_commit(
            &self.bin,
            &self.config.path().join("config"),
            self.repo.path(),
            name,
        )
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(jj)]
async fn a_green_batch_lands_and_resolves_its_members() {
    let Some(s) = Scenario::due(None).await else {
        return;
    };
    s.coordinate().await;
    let (batch, carrier) = s.open_batch_pull().await;
    assert_eq!(
        s.text("SELECT title FROM issues ORDER BY number DESC LIMIT 1")
            .await,
        "Batch merge #1"
    );
    assert_eq!(batch.branch, "batch/armed-1");
    let member = s.member().await;
    assert_eq!(member.status, MemberStatus::Sealed);
    assert_eq!(
        member.squash_commit_sha.as_deref(),
        Some(s.branch(&batch.branch).as_str())
    );
    assert_eq!(
        s.number("SELECT COUNT(*) FROM jobs j JOIN sessions s ON s.job_id = j.id WHERE j.branch LIKE 'batch/%'").await,
        0,
        "the first execution has no agent"
    );
    assert_eq!(
        cairn_core::internal::messages::delivery::nudge_job_for_urgency(
            &s.orch,
            &carrier,
            cairn_core::models::DeliveryUrgency::Steer,
        )
        .unwrap(),
        cairn_core::internal::messages::delivery::NudgeOutcome::Refused(
            cairn_core::internal::messages::delivery::DeliveryRefusal::BranchCarrier
        )
    );

    s.coordinate().await;
    s.coordinate().await;
    assert_ne!(s.main(), s.base, "the batch landed");
    assert_eq!(s.batch_row().await.state, BatchState::Merged);
    assert_eq!(s.member().await.status, MemberStatus::Merged);
    assert_eq!(mr_status(s.db(), &s.context.mr_id).await, "merged");
    let issue = s.context.issue_id.clone().unwrap();
    assert_eq!(
        text_column(s.db(), "SELECT status FROM issues WHERE id = ?1", &issue).await,
        Some("merged".into())
    );
    assert_eq!(
        text_column(
            s.db(),
            "SELECT merged_commit FROM merge_requests WHERE id = ?1",
            &s.context.mr_id
        )
        .await,
        Some(s.main())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(jj)]
async fn a_member_that_conflicts_with_main_goes_back_to_its_builder() {
    let config = serde_json::json!({"batchedMerge": {"enabled": true}});
    let Some(s) = Scenario::with_config(Some(config), true).await else {
        return;
    };
    s.finish_review("approved").await;
    s.arm().await;
    s.coordinate().await;
    assert_eq!(s.member().await.status, MemberStatus::Batched);
    s.advance_base_with_conflict();
    s.coordinate().await;
    assert_eq!(s.member().await.status, MemberStatus::Rebasing);
    assert_eq!(s.repair_notices().await, 1);
    assert_eq!(s.number("SELECT COUNT(*) FROM merge_batches").await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(jj)]
async fn a_cancelled_members_commit_stops_every_merge_but_the_operators() {
    let Some(s) = Scenario::due(None).await else {
        return;
    };
    s.coordinate().await;
    let (batch, carrier) = s.open_batch_pull().await;
    s.cancel_member_in_place().await;
    s.give_issue_a_thread().await;
    for brought_back in [false, true] {
        if brought_back {
            s.revert_and_bring_back(&batch).await;
        }
        let refused = cairn_pr::actions::merge_pr_for_job(
            &s.orch,
            &carrier,
            None,
            Some(PrResolutionAttribution::agent(s.armer_home.clone())),
            None,
        )
        .await
        .unwrap_err();
        assert!(refused.contains("left it"), "{brought_back}: {refused}");
        assert_eq!(s.main(), s.base);
    }

    s.merge_as_operator(&carrier).await;
    assert_ne!(s.main(), s.base);
    s.coordinate().await;
    s.coordinate().await;
    assert_eq!(s.batch_row().await.state, BatchState::Merged);
    assert_eq!(
        s.thread_notices("batch-landed-cancelled").await,
        1,
        "its thread hears once that the change landed anyway"
    );
    assert_eq!(
        mr_status(s.db(), &s.context.mr_id).await,
        "open",
        "a pull request that left the batch is not recorded as merged by it"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(jj)]
async fn a_green_batch_on_a_reserved_base_waits_for_the_operator_and_says_so_once() {
    let config = serde_json::json!({"batchedMerge": {"enabled": true, "maxLines": 1}});
    let Some(s) = Scenario::with_config(Some(config), false).await else {
        return;
    };
    s.give_issue_a_thread().await;
    s.finish_review("approved").await;
    s.arm().await;
    s.coordinate().await;
    let (_, carrier) = s.open_batch_pull().await;
    reserve_base_merges(s.db(), &s.context.project_id).await;
    s.coordinate().await;
    s.coordinate().await;
    assert_eq!(s.main(), s.base);
    assert_eq!(s.batch_row().await.state, BatchState::Active);
    assert_eq!(s.member().await.status, MemberStatus::Sealed);
    assert_eq!(s.thread_notices("batch-ready").await, 1);

    s.replace_thread_session("second-session").await;
    s.coordinate().await;
    assert_eq!(
        s.thread_notices("batch-ready").await,
        2,
        "the first session was replaced before it read the notice"
    );
    s.db()
        .execute(
            "UPDATE attention_pushes SET delivered_event_id = 'read'
              WHERE recipient = 'second-session'",
            (),
        )
        .await
        .unwrap();
    s.replace_thread_session("third-session").await;
    s.coordinate().await;
    assert_eq!(
        s.thread_notices("batch-ready").await,
        2,
        "the thread has read it, so its next session is not told again"
    );

    s.merge_as_operator(&carrier).await;
    s.coordinate().await;
    assert_ne!(s.main(), s.base);
    assert_eq!(s.batch_row().await.state, BatchState::Merged);
    assert_eq!(s.member().await.status, MemberStatus::Merged);
    assert_eq!(mr_status(s.db(), &s.context.mr_id).await, "merged");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(jj)]
async fn a_cancelled_change_is_taken_off_the_branch_and_the_rest_lands() {
    cancelled_change_is_taken_off(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(jj)]
async fn a_cancelled_change_is_taken_off_a_batch_that_waits_for_the_operator() {
    cancelled_change_is_taken_off(true).await;
}

async fn cancelled_change_is_taken_off(reserved: bool) {
    let config = serde_json::json!({"batchedMerge": {"enabled": true}});
    let Some(s) = Scenario::with_config(Some(config), false).await else {
        return;
    };
    s.finish_review("approved").await;
    s.arm().await;
    let second = s.second_member().await;
    let interrupted = batches::begin(s.db(), &s.context.project_id, "armed", None)
        .await
        .unwrap()
        .expect("a seal that stops after writing its branch leaves this row");
    let store = jj::project_store_dir(&s.config.path().join("config"), s.repo.path());
    jj::create_bookmark_at_commit(&store, &interrupted.branch, &s.base).unwrap();
    s.coordinate().await;
    assert_eq!(s.batch_row().await.id, interrupted.id, "the seal resumes");
    let (batch, carrier) = s.open_batch_pull().await;
    let sealed = members::of_batch(s.db(), batch.issue_id.as_deref().unwrap())
        .await
        .unwrap();
    assert_eq!(sealed.len(), 2, "both waited long enough and fit together");
    s.db()
        .execute(
            "UPDATE batch_merge_members SET status = 'cancelled', outcome = 'withdrawn'
              WHERE id = 'second'",
            (),
        )
        .await
        .unwrap();
    if reserved {
        reserve_base_merges(s.db(), &s.context.project_id).await;
    }
    s.coordinate().await;
    s.coordinate().await;
    if reserved {
        assert_eq!(s.main(), s.base);
        s.merge_as_operator(&carrier).await;
        s.coordinate().await;
    }
    assert_eq!(s.batch_row().await.state, BatchState::Merged);
    assert_eq!(mr_status(s.db(), &s.context.mr_id).await, "merged");
    assert_eq!(mr_status(s.db(), &second).await, "open");
    assert!(s.main_holds("change.txt") && !s.main_holds("second.txt"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(jj)]
async fn a_batch_whose_last_member_leaves_closes_without_landing() {
    let Some(s) = Scenario::due(None).await else {
        return;
    };
    s.coordinate().await;
    s.open_batch_pull().await;
    s.cancel_member_in_place().await;
    s.coordinate().await;
    assert_eq!(s.batch_row().await.state, BatchState::Abandoned);
    assert_eq!(s.main(), s.base);
    assert!(batches::open(s.db(), &s.context.project_id)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(jj)]
async fn a_red_batch_starts_one_builder_on_its_own_branch() {
    red_batch_starts_one_builder(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(jj)]
async fn a_red_batch_on_a_reserved_base_starts_one_builder() {
    red_batch_starts_one_builder(true).await;
}

async fn red_batch_starts_one_builder(reserved: bool) {
    let check = serde_json::json!({"command": "true", "when": BATCH});
    let Some(mut s) = Scenario::due(Some(check)).await else {
        return;
    };
    let agents = s.orch.config_dir.join("agents");
    std::fs::create_dir_all(&agents).unwrap();
    for id in ["agent", "review"] {
        std::fs::write(
            agents.join(format!("{id}.md")),
            format!("---\nname: {id}\ndescription: A test role\n---\nDo the work.\n"),
        )
        .unwrap();
    }
    s.coordinate().await;
    if reserved {
        reserve_base_merges(s.db(), &s.context.project_id).await;
    }
    let (batch, carrier) = s.open_batch_pull().await;
    s.coordinate().await;
    assert_eq!(
        s.batch_row().await.remediation_execution_id,
        None,
        "a batch that waits for its checks is not red"
    );
    let requests =
        "SELECT COUNT(*) FROM check_requests WHERE suite = 'test-lane' AND cadence = 'batch'";
    assert_eq!(s.number(requests).await, 1);
    s.db()
        .execute(
            "UPDATE check_requests SET state = 'lost', open_key = NULL
              WHERE requester_job_id = ?1",
            params![carrier.as_str()],
        )
        .await
        .unwrap();
    s.coordinate().await;
    assert_eq!(
        s.number(requests).await,
        2,
        "a lost lane is asked for again"
    );
    assert_eq!(s.batch_row().await.remediation_execution_id, None);
    s.context.job_id = carrier.clone();
    s.head = s.branch(&batch.branch);
    s.db()
        .execute(
            "UPDATE check_requests SET state = 'recorded' WHERE requester_job_id = ?1",
            params![carrier.as_str()],
        )
        .await
        .unwrap();
    s.observe(false, &[], 100, |result| result.cadence = BATCH.into())
        .await;
    reconcile_affected(&s.orch, &carrier).await.unwrap();
    s.coordinate().await;
    s.coordinate().await;
    let batch = s.batch_row().await;
    let execution = batch.remediation_execution_id.expect("a builder starts");
    assert_eq!(
        text_column(
            s.db(),
            "SELECT json_extract(snapshot, '$.adoptedBranch') FROM executions WHERE id = ?1",
            &execution
        )
        .await,
        Some(batch.branch.clone())
    );
    let snapshot = text_column(
        s.db(),
        "SELECT snapshot FROM executions WHERE id = ?1",
        &execution,
    )
    .await
    .unwrap();
    assert!(
        snapshot.contains(&format!("check-results/{}?", s.base)),
        "the builder compares with the commit the batch starts from"
    );
    assert_eq!(
        s.number(
            "SELECT COUNT(*) FROM executions e JOIN merge_batches b ON b.issue_id = e.issue_id"
        )
        .await,
        2
    );
    assert_eq!(s.main(), s.base);
    let sealed = members::of_batch(s.db(), batch.issue_id.as_deref().unwrap())
        .await
        .unwrap();
    assert!(sealed.iter().all(|m| m.status == MemberStatus::Sealed));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(jj)]
async fn the_center_follows_a_pull_request_from_the_pool_into_its_batch() {
    let config = serde_json::json!({"batchedMerge": {"enabled": true}});
    let Some(mut s) = Scenario::with_config(Some(config), false).await else {
        return;
    };
    let emitter = std::sync::Arc::new(cairn_core_base::services::testing::CapturingEmitter::new());
    s.orch.services = std::sync::Arc::new(cairn_core_base::services::Services {
        emitter: emitter.clone(),
        ..(*s.orch.services).clone()
    });
    let project = s.context.project_id.clone();
    let announced = |table: &str| {
        emitter
            .events_named("db-change")
            .iter()
            .any(|change| change["table"] == table && change["projectId"] == project.as_str())
    };
    let center = || async {
        let mut projects = cairn_pr::center::list(&s.orch, Some(&project))
            .await
            .unwrap();
        assert_eq!(projects.len(), 1);
        projects.remove(0)
    };
    assert!(cairn_pr::center::list(&s.orch, Some("absent"))
        .await
        .unwrap()
        .is_empty());

    let open = center().await;
    assert!(open.batch.is_none() && open.pool.is_none());
    let [pull] = open.pull_requests.as_slice() else {
        panic!("{open:?}");
    };
    assert_eq!(pull.action_run_id, s.context.job_id);
    assert_eq!(pull.uri, "cairn://p/armed/1/1/builder/create-pr");
    assert!(pull.is_local && pull.pending_merge.is_none());

    s.arm().await;
    let armed = center().await;
    assert_eq!(
        armed.pull_requests[0].pending_merge.as_ref().unwrap().state,
        cairn_core::models::PendingMergeState::Armed
    );
    s.finish_review("approved").await;
    reconcile_affected(&s.orch, &s.context.job_id)
        .await
        .unwrap();
    s.coordinate().await;
    let pool = center().await.pool.expect("one pull request waits");
    assert_eq!(pool.waiting, 1);
    assert!(pool.lines.is_some_and(|lines| lines > 0), "{pool:?}");
    assert!(announced("batch_merge_members"), "a new measurement");
    assert!(!announced("merge_batches"));
    let rule = pool.rule.unwrap();
    assert_eq!((rule.settings.min, rule.settings.max_lines), (2, 1000));
    assert_eq!(rule.due_at, Some(pool.oldest_enrolled_at + 30 * 60));

    s.second_member().await;
    let pool = center().await.pool.unwrap();
    assert_eq!((pool.waiting, pool.lines), (2, None), "one is unmeasured");
    assert_eq!(
        pool.rule.unwrap().due_at,
        None,
        "an unmeasured member does not count toward the quorum"
    );

    s.coordinate().await;
    assert!(announced("merge_batches"), "a sealed batch");
    let (row, _) = s.open_batch_pull().await;
    assert_eq!(
        s.number("SELECT COUNT(*) FROM operator_notifications")
            .await,
        0,
        "opening a pull request tells the operator nothing"
    );
    let sealed = center().await;
    let batch = sealed.batch.as_ref().unwrap();
    assert_eq!((batch.number, batch.state), (1, "active"));
    assert!(batch.issue.is_some() && !batch.remediating);
    assert!(!batch.member_ids.is_empty());
    assert_eq!(
        sealed.pull_requests.len(),
        2,
        "the batch stands for its own pull request"
    );
    for id in &batch.member_ids {
        let member = sealed.pull_requests.iter().find(|pull| pull.id == *id);
        let pending = member.unwrap().pending_merge.as_ref().unwrap();
        assert_eq!(pending.batch_issue, batch.issue);
    }

    assert!(batches::record_remediation(s.db(), &row.id, "fixing")
        .await
        .unwrap());
    assert!(center().await.batch.unwrap().remediating);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(jj)]
async fn a_pool_is_measured_while_another_batch_is_open() {
    let Some(s) = Scenario::due(None).await else {
        return;
    };
    s.db()
        .execute("UPDATE projects SET next_issue_number = 9", ())
        .await
        .unwrap();
    s.coordinate().await;
    assert_eq!(s.batch_row().await.state, BatchState::Active);
    let second = s.second_member().await;
    let pool = || async {
        let project = cairn_pr::center::list(&s.orch, Some(&s.context.project_id))
            .await
            .unwrap()
            .remove(0);
        assert_eq!(project.batch.unwrap().state, "active");
        project.pool.expect("the second pull request waits")
    };
    assert_eq!(pool().await.lines, None);

    s.coordinate().await;
    let waiting = pool().await;
    assert_eq!((waiting.waiting, waiting.lines), (1, Some(1)), "{second}");
    assert_eq!(
        waiting.rule.unwrap().due_at,
        None,
        "no batch starts while one is open"
    );
}
