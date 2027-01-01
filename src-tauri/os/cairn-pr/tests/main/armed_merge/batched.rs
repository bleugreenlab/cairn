use cairn_core::models::PendingMergeState;
use cairn_core_base::batch_merge_members::{self as members, BatchMember, MemberStatus};

use super::*;

impl Scenario {
    async fn batching() -> Option<Self> {
        Self::with_config(
            Some(serde_json::json!({"batchedMerge": {"enabled": true}})),
            false,
        )
        .await
    }

    async fn batched() -> Option<Self> {
        let s = Self::batching().await?;
        s.finish_review("approved").await;
        s.arm().await;
        assert_eq!(s.member().await.status, MemberStatus::Batched);
        Some(s)
    }

    pub(super) async fn member(&self) -> BatchMember {
        let id = self
            .db()
            .query_opt(
                "SELECT id FROM batch_merge_members WHERE merge_request_id = ?1
                  ORDER BY enrolled_at DESC, id DESC LIMIT 1",
                params![self.context.mr_id.as_str()],
                |row| row.text(0),
            )
            .await
            .unwrap()
            .expect("the pull request enrolled");
        members::get(self.db(), &id).await.unwrap().unwrap()
    }

    async fn reconcile(&self) {
        reconcile_affected(&self.orch, &self.context.job_id)
            .await
            .unwrap();
    }

    async fn state(&self) -> Option<PendingMergeState> {
        read_status(&self.orch, self.db(), &self.context.mr_id)
            .await
            .unwrap()
            .map(|status| status.state)
    }

    async fn armer_wakes(&self) -> i64 {
        self.count(
            "SELECT COUNT(*) FROM attention_pushes WHERE recipient = ?1",
            &self.armer,
        )
        .await
    }

    async fn count(&self, sql: &str, id: &str) -> i64 {
        self.db()
            .query_opt_i64(sql.to_owned(), params![id])
            .await
            .unwrap()
            .unwrap()
    }

    async fn assert_left(&self, status: MemberStatus, reason: &str) {
        let member = self.member().await;
        let outcome = member.outcome.clone().unwrap_or_default();
        assert_eq!(member.status, status, "{outcome}");
        assert!(outcome.contains(reason), "{outcome}");
        assert!(member.notified);
        assert_eq!(self.armer_wakes().await, 1, "the armer hears it once");
        self.assert_wake(&member.request.id, &outcome).await;
        self.reconcile().await;
        assert_eq!(self.armer_wakes().await, 1);
    }

    async fn new_head(&mut self, path: &str) -> (String, String) {
        let config = self.config.path().join("config");
        seal_feature(&self.bin, &config, path, "more work");
        let after = jj_bookmark_commit(&self.bin, &config, self.repo.path(), "feature");
        let before = std::mem::replace(&mut self.head, after.clone());
        assert_ne!(before, after);
        self.db()
            .execute(
                "UPDATE merge_requests SET head_sha = ?1 WHERE id = ?2",
                params![after.as_str(), self.context.mr_id.as_str()],
            )
            .await
            .unwrap();
        (before, after)
    }

    async fn carry(&self, before: &str, after: &str, outcome: Option<&str>) {
        let project = &self.context.project_id;
        self.db()
            .execute_script(format!(
                "INSERT OR IGNORE INTO branch_advance_acceptances
                   (id, project_id, store_path, branch, head_before, head_after, base_branch,
                    base_commit, captured_operation, dropped_commits_json, inherited_drops_json,
                    status, created_at, settled_at)
                 VALUES('carry-{after}','{project}','/store','feature','{before}','{after}','main',
                        'base','op','[]','[]','accepted',unixepoch(),unixepoch());"
            ))
            .await
            .unwrap();
        if let Some(outcome) = outcome {
            self.db()
                .execute_script(format!(
                    "INSERT INTO replay_comparisons
                       (project_id, store_path, bookmark, before_commit, after_commit, outcome, observed_ms)
                     VALUES('{project}','/store','feature','{before}','{after}','{outcome}',1);"
                ))
                .await
                .unwrap();
        }
    }

    async fn conflict(&self) {
        let store = jj::project_store_dir(&self.config.path().join("config"), self.repo.path());
        self.db()
            .execute_script(format!(
                "INSERT OR IGNORE INTO jj_reconcile_intents
                   (id, project_id, store_path, target_branch, destination_commit, created_at, updated_at)
                 VALUES('conflict','{}','{}','main','{}',1,1);
                 INSERT OR REPLACE INTO jj_reconcile_items
                   (intent_id, bookmark, observed_tip, status, outcome_kind, last_diagnostic, updated_at)
                 VALUES('conflict','feature','{}','completed','check_conflict','base.txt conflicts with main',1);",
                self.context.project_id,
                store.display(),
                self.base,
                self.head
            ))
            .await
            .unwrap();
    }

    async fn builder_turn_ends(&self) {
        self.db()
            .execute_script(format!(
                "INSERT OR IGNORE INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
                   VALUES ('builder-session', '{job}', 'claude', 'open', 1, 1, 1);
                 INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason,
                                    created_at, updated_at, ended_at)
                   VALUES ('{turn}', 'builder-session', '{job}',
                           (SELECT COUNT(*) + 1 FROM turns), 'complete', 'resume',
                           unixepoch(), unixepoch(), unixepoch());",
                job = self.context.job_id,
                turn = uuid::Uuid::new_v4(),
            ))
            .await
            .unwrap();
    }

    pub(super) async fn repair_notices(&self) -> i64 {
        self.count(
            "SELECT COUNT(*) FROM attention_pushes p JOIN messages m ON m.id = p.fingerprint
              WHERE p.recipient = ?1 AND m.id LIKE 'batch-conflict:%'",
            &self.context.job_id,
        )
        .await
    }

    async fn begin_repair(&self) {
        self.conflict().await;
        self.reconcile().await;
        assert_eq!(self.member().await.status, MemberStatus::Rebasing);
    }

    pub(super) fn main(&self) -> String {
        jj_bookmark_commit(
            &self.bin,
            &self.config.path().join("config"),
            self.repo.path(),
            "main",
        )
    }
}

#[tokio::test]
async fn a_ready_pull_request_joins_a_batch_instead_of_landing() {
    let Some(s) = Scenario::batching().await else {
        return;
    };
    s.arm().await;
    assert_eq!(s.state().await, Some(PendingMergeState::Armed));
    s.finish_review("approved").await;
    s.db()
        .execute(
            "UPDATE jobs SET status = 'running', head_turn = 'running' WHERE id = ?1",
            params![s.context.job_id.as_str()],
        )
        .await
        .unwrap();
    s.reconcile().await;
    s.assert_waiting_for("work to end").await;
    s.db()
        .execute(
            "UPDATE jobs SET status = 'complete', head_turn = 'idle' WHERE id = ?1",
            params![s.context.job_id.as_str()],
        )
        .await
        .unwrap();
    s.reconcile().await;
    s.assert_waiting_for("a batch").await;
    assert_eq!(s.state().await, Some(PendingMergeState::Batched));
    assert!(merge_intents::get(s.db(), &s.context.mr_id)
        .await
        .unwrap()
        .is_none());
    assert_eq!(s.main(), s.base);
    assert_eq!(s.armer_wakes().await, 0);

    let s = s.restart().await;
    s.reconcile().await;
    assert_eq!(s.state().await, Some(PendingMergeState::Batched));
}

#[tokio::test]
async fn a_pull_request_into_another_branch_never_joins_a_batch() {
    let Some(s) = Scenario::batching().await else {
        return;
    };
    s.finish_review("approved").await;
    s.db()
        .execute(
            "UPDATE merge_requests SET target_branch = 'integration' WHERE id = ?1",
            params![s.context.mr_id.as_str()],
        )
        .await
        .unwrap();
    s.arm().await;
    let members = s
        .count(
            "SELECT COUNT(*) FROM batch_merge_members WHERE merge_request_id = ?1",
            &s.context.mr_id,
        )
        .await;
    assert_eq!(members, 0);
}

#[tokio::test]
async fn a_batch_issues_own_pull_request_and_a_non_squash_merge_land_directly() {
    for case in ["batch issue", "another method"] {
        let Some(s) = Scenario::batching().await else {
            return;
        };
        s.finish_review("approved").await;
        if case == "batch issue" {
            s.name_as_batch().await;
            s.arm().await;
        } else {
            arm(
                &s.orch,
                s.db(),
                &s.context,
                ArmMerge {
                    method: Some("merge".into()),
                    precondition: None,
                    attribution: PrResolutionAttribution::agent(s.armer_home.clone()),
                    subscriber_job_id: Some(s.armer.clone()),
                    response_run_id: None,
                },
            )
            .await
            .unwrap();
        }
        s.assert_landed().await;
    }
}

impl Scenario {
    async fn ship_as_the_recipes_builder(&self) {
        let snapshot = text_column(
            self.db(),
            "SELECT e.snapshot FROM executions e JOIN jobs j ON j.execution_id = e.id WHERE j.id = ?1",
            &self.context.job_id,
        )
        .await
        .unwrap();
        let snapshot: serde_json::Value = serde_json::from_str(&snapshot).unwrap();
        let builder = snapshot["recipe"]["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|node| node["agentConfig"]["agentConfigId"] == "build")
            .and_then(|node| node["id"].as_str())
            .expect("the recipe has a builder");
        self.db()
            .execute(
                "UPDATE jobs SET recipe_node_id = ?1 WHERE id = ?2",
                params![builder, self.context.job_id.as_str()],
            )
            .await
            .unwrap();
    }

    async fn name_as_batch(&self) {
        self.db()
            .execute_script(format!(
                "INSERT INTO merge_requests(id,job_id,project_id,title,source_branch,target_branch,
                                            head_sha,opened_at,updated_at)
                   VALUES('mate','mate-job','{project}','Mate','mate','main','m1',1,1);
                 INSERT INTO batch_merge_members(id,project_id,merge_request_id,job_id,head_sha,
                        merge_method,actor_kind,surface,notification_destination,enrolled_at,
                        updated_at,status,batch_issue_id)
                   VALUES('mate','{project}','mate','mate-job','m1','squash','agent',
                          'agent-resource-write','',1,1,'sealed','{issue}');",
                project = self.context.project_id,
                issue = self.context.issue_id.as_deref().unwrap(),
            ))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn a_batch_suite_holds_every_merge_that_lands_itself_and_no_member() {
    use cairn_core::execution::batched_merge::{landing_route, LandingRoute};

    for (case, enabled, route) in [
        ("member", true, LandingRoute::Member),
        ("batch issue", true, LandingRoute::Batch),
        ("merge commit", true, LandingRoute::Direct),
        ("batching off", false, LandingRoute::Direct),
    ] {
        let config = serde_json::json!({
            "batchedMerge": {"enabled": enabled},
            "checks": {"test-lane": {"command": "true", "when": "batch"}},
        });
        let Some(s) = Scenario::with_config(Some(config), false).await else {
            return;
        };
        if case == "batch issue" {
            s.name_as_batch().await;
        }
        s.finish_review("approved").await;
        arm(
            &s.orch,
            s.db(),
            &s.context,
            ArmMerge {
                method: (case == "merge commit").then(|| "merge".into()),
                precondition: None,
                attribution: PrResolutionAttribution::agent(s.armer_home.clone()),
                subscriber_job_id: Some(s.armer.clone()),
                response_run_id: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(
            landing_route(&s.orch, s.db(), &s.context.job_id)
                .await
                .unwrap(),
            route,
            "{case}"
        );
        if route == LandingRoute::Member {
            assert_eq!(s.state().await, Some(PendingMergeState::Batched), "{case}");
        } else {
            s.assert_waiting_for("check `test-lane`").await;
        }
    }
}

#[tokio::test]
async fn unreadable_settings_hold_only_a_merge_with_a_batch_suite_at_stake() {
    for when in ["batch", "review"] {
        let config = serde_json::json!({
            "checks": {"test-lane": {"command": "true", "when": when}},
        });
        let Some(s) = Scenario::with_config(Some(config), false).await else {
            return;
        };
        s.record_check(true).await;
        s.finish_review("approved").await;
        std::fs::write(
            s.repo.path().join(".cairn/config.yaml"),
            "batchedMerge: {min: 0}",
        )
        .unwrap();
        for args in [&["add", "-A"][..], &["commit", "-qm", "break settings"][..]] {
            assert!(Command::new("git")
                .args(args)
                .current_dir(s.repo.path())
                .status()
                .unwrap()
                .success());
        }
        let intent = merge_intents::NewMergeIntent {
            id: "stored".into(),
            merge_request_id: s.context.mr_id.clone(),
            head_sha: s.head.clone(),
            actor_kind: "agent".into(),
            actor_identity: Some(s.armer_home.clone()),
            surface: "agent-resource-write".into(),
            notification_destination: s.armer.clone(),
            method: "squash".into(),
            precondition: None,
        };
        assert!(merge_intents::arm(s.db(), &intent).await.unwrap());
        s.reconcile().await;
        let intent = merge_intents::get(s.db(), &s.context.mr_id)
            .await
            .unwrap()
            .expect("it joined no batch");
        assert_eq!(
            intent.state == MergeIntentState::Armed,
            when == "batch",
            "{when}: {:?}",
            intent.outcome
        );
    }
}

#[tokio::test]
async fn reconciliation_files_a_waiting_merges_batch_suite_once_per_head() {
    use cairn_core::execution::checks::handoff::BATCH;
    use cairn_core_base::merge_intents::NewMergeIntent;

    for (case, method, cadence) in [
        ("merge commit", "merge", Some(HANDOFF)),
        ("batch issue", "squash", Some(BATCH)),
        ("member", "squash", None),
    ] {
        let config = serde_json::json!({
            "batchedMerge": {"enabled": true},
            "checks": {"test-lane": {"command": "true", "when": "batch"}},
        });
        let Some(s) = Scenario::with_config(Some(config), false).await else {
            return;
        };
        if case == "batch issue" {
            s.name_as_batch().await;
        }
        s.ship_as_the_recipes_builder().await;
        let request = NewMergeIntent {
            id: "stored".into(),
            merge_request_id: s.context.mr_id.clone(),
            head_sha: s.head.clone(),
            actor_kind: "agent".into(),
            actor_identity: Some(s.armer_home.clone()),
            surface: "agent-resource-write".into(),
            notification_destination: s.armer.clone(),
            method: method.into(),
            precondition: None,
        };
        assert!(merge_intents::arm(s.db(), &request).await.unwrap());

        let filed = || async {
            s.db()
                .query_all(
                    "SELECT cadence FROM check_requests
                      WHERE suite = 'test-lane' AND requester_job_id = ?1",
                    params![s.context.job_id.as_str()],
                    |row| row.text(0),
                )
                .await
                .unwrap()
        };
        let expected: Vec<String> = cadence.into_iter().map(str::to_owned).collect();
        assert!(filed().await.is_empty(), "{case}");
        s.reconcile().await;
        assert_eq!(filed().await, expected, "{case}");
        s.reconcile().await;
        assert_eq!(filed().await, expected, "{case}: an open request stands");
        s.db()
            .execute(
                "UPDATE check_requests SET state = 'lost', open_key = NULL WHERE suite = 'test-lane'",
                (),
            )
            .await
            .unwrap();
        s.reconcile().await;
        assert_eq!(
            filed().await,
            expected,
            "{case}: a lost one is not repeated"
        );
    }
}

#[tokio::test]
async fn the_operators_direct_merge_ends_the_membership_as_merged() {
    let Some(s) = Scenario::batched().await else {
        return;
    };
    cairn_pr::actions::merge_pr_for_operator(
        &s.orch,
        &s.context.job_id,
        None,
        Some(PrResolutionAttribution::operator_ui()),
    )
    .await
    .unwrap();
    assert_eq!(mr_status(s.db(), &s.context.mr_id).await, "merged");
    assert_eq!(s.member().await.status, MemberStatus::Merged);
    s.reconcile().await;
    s.assert_left(MemberStatus::Merged, "was merged").await;
}

#[tokio::test]
async fn reserving_the_base_keeps_an_agents_merge_out_of_every_batch() {
    let Some(s) = Scenario::batching().await else {
        return;
    };
    s.arm().await;
    reserve_base_merges(s.db(), &s.context.project_id).await;
    s.finish_review("approved").await;
    s.reconcile().await;
    s.assert_disarmed("tell the operator").await;

    for repairing in [false, true] {
        let Some(s) = Scenario::batched().await else {
            return;
        };
        if repairing {
            s.begin_repair().await;
        }
        reserve_base_merges(s.db(), &s.context.project_id).await;
        s.reconcile().await;
        s.assert_left(MemberStatus::Cancelled, "tell the operator")
            .await;
        assert_eq!(mr_status(s.db(), &s.context.mr_id).await, "open");
    }
}

#[tokio::test]
async fn an_operators_merge_waits_in_a_batch_on_a_reserved_base() {
    let Some(s) = Scenario::batching().await else {
        return;
    };
    reserve_base_merges(s.db(), &s.context.project_id).await;
    s.finish_review("approved").await;
    s.arm_as(PrResolutionAttribution::operator_ui(), None)
        .await
        .unwrap();
    s.reconcile().await;
    assert_eq!(s.member().await.status, MemberStatus::Batched);
}

#[tokio::test]
async fn cancelling_takes_a_member_out_and_a_reason_ejects_it() {
    for (reason, status, expected) in [
        (None, MemberStatus::Cancelled, "taken out of its batch"),
        (
            Some("broke test-lane"),
            MemberStatus::Ejected,
            "ejected from its batch: broke test-lane",
        ),
    ] {
        let Some(s) = Scenario::batched().await else {
            return;
        };
        let cancelled = cancel(&s.orch, s.db(), &s.context.mr_id, reason)
            .await
            .unwrap();
        assert_eq!(cancelled.outcome, CancelOutcome::Cancelled);
        assert_eq!(s.member().await.ejected_reason.as_deref(), reason);
        s.assert_left(status, expected).await;
        assert_eq!(mr_status(s.db(), &s.context.mr_id).await, "open");
        s.arm().await;
        // WHY: the notice of the cancellation wakes the armer, which shares this execution, and a
        // merge armed during that launch joins its batch at the next reconciliation.
        tokio::time::timeout(Duration::from_secs(15), async {
            while s.state().await != Some(PendingMergeState::Batched) {
                tokio::time::sleep(Duration::from_millis(10)).await;
                s.reconcile().await;
            }
        })
        .await
        .expect("it can be armed again");
    }
}

#[tokio::test]
async fn cancelling_a_sealed_member_says_its_commit_is_still_on_the_batch_branch() {
    let Some(s) = Scenario::batched().await else {
        return;
    };
    s.db()
        .execute(
            "UPDATE batch_merge_members SET status = 'sealed', batch_issue_id = ?2
              WHERE merge_request_id = ?1",
            params![
                s.context.mr_id.as_str(),
                s.context.issue_id.as_deref().unwrap()
            ],
        )
        .await
        .unwrap();
    let cancelled = cancel(&s.orch, s.db(), &s.context.mr_id, None)
        .await
        .unwrap();
    assert_eq!(cancelled.outcome, CancelOutcome::LeftOnBatchBranch);
    assert!(
        cancelled.reply.contains("still on the batch branch"),
        "{}",
        cancelled.reply
    );
    assert_eq!(s.state().await, None);
    assert_eq!(s.member().await.status, MemberStatus::Cancelled);
}

#[tokio::test]
async fn turning_batching_off_lands_a_waiting_member_under_its_first_arming() {
    let Some(s) = Scenario::batched().await else {
        return;
    };
    let armed = s.member().await.request;
    let config = s.repo.path().join(".cairn/config.yaml");
    std::fs::write(&config, "batchedMerge: {enabled: false}").unwrap();
    for args in [&["add", "-A"][..], &["commit", "-qm", "batching off"][..]] {
        assert!(Command::new("git")
            .args(args)
            .current_dir(s.repo.path())
            .status()
            .unwrap()
            .success());
    }
    s.reconcile().await;
    let intent = s.settled().await;
    assert_eq!(intent.request, armed);
}

#[tokio::test]
async fn a_waiting_member_follows_a_carry_once_its_patch_is_proven_unchanged() {
    let Some(mut s) = Scenario::batched().await else {
        return;
    };
    let (before, after) = s.new_head("carried.txt").await;
    s.carry(&before, &after, None).await;
    s.reconcile().await;
    let member = s.member().await;
    assert_eq!(
        (member.status, member.request.head_sha.as_str()),
        (MemberStatus::Batched, before.as_str()),
        "an uncompared carry waits for its proof"
    );
    s.carry(&before, &after, Some("unchanged")).await;
    s.reconcile().await;
    let member = s.member().await;
    assert_eq!(
        (member.status, member.request.head_sha.as_str()),
        (MemberStatus::Batched, after.as_str())
    );
    assert_eq!(s.armer_wakes().await, 0);

    let (before, after) = s.new_head("changed.txt").await;
    s.carry(&before, &after, Some("changed")).await;
    s.reconcile().await;
    s.assert_left(MemberStatus::Cancelled, "its change moved")
        .await;
}

#[tokio::test]
async fn only_a_batch_issues_armed_merge_follows_an_unchanged_carry() {
    for (batch, outcome) in [(true, "unchanged"), (true, "changed"), (false, "unchanged")] {
        let Some(mut s) = Scenario::new(false, false).await else {
            return;
        };
        if batch {
            s.name_as_batch().await;
        }
        s.arm().await;
        let (before, after) = s.new_head("carried.txt").await;
        if batch && outcome == "unchanged" {
            s.carry(&before, &after, None).await;
            s.reconcile().await;
            let waiting = merge_intents::get(s.db(), &s.context.mr_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(waiting.state, MergeIntentState::Armed);
            assert_eq!(waiting.request.head_sha, before);
        }
        s.carry(&before, &after, Some(outcome)).await;
        s.reconcile().await;
        if batch && outcome == "unchanged" {
            s.assert_waiting_for("review").await;
            s.finish_review("approved").await;
            s.reconcile().await;
            s.assert_landed().await;
        } else {
            s.assert_disarmed("head changed").await;
        }
    }
}

#[tokio::test]
async fn a_conflict_wakes_only_the_builder_and_the_reviewed_repair_rejoins_silently() {
    let Some(mut s) = Scenario::batched().await else {
        return;
    };
    s.begin_repair().await;
    s.reconcile().await;
    assert_eq!(s.member().await.bounce_count, 1);
    assert_eq!(s.repair_notices().await, 1);
    s.assert_waiting_for("conflict repair").await;

    let (_, repaired) = s.new_head("repair.txt").await;
    s.builder_turn_ends().await;
    s.reconcile().await;
    assert_eq!(
        s.member().await.status,
        MemberStatus::Rebasing,
        "the repaired head is reviewed before it rejoins"
    );
    s.finish_review("approved").await;
    s.reconcile().await;
    let member = s.member().await;
    assert_eq!(
        (member.status, member.request.head_sha.as_str()),
        (MemberStatus::Batched, repaired.as_str())
    );
    assert_eq!(member.bounce_count, 1);
    assert_eq!(s.armer_wakes().await, 0);

    s.conflict().await;
    s.reconcile().await;
    assert_eq!(s.member().await.bounce_count, 2);
    s.new_head("repair-again.txt").await;
    s.finish_review("approved").await;
    s.reconcile().await;
    assert_eq!(s.member().await.status, MemberStatus::Batched);
    s.conflict().await;
    s.reconcile().await;
    s.assert_left(MemberStatus::Cancelled, "again after 2 repairs")
        .await;
}

#[tokio::test]
async fn a_repair_whose_notice_was_lost_to_a_restart_still_wakes_its_builder_once() {
    let Some(s) = Scenario::batched().await else {
        return;
    };
    let member = s.member().await;
    assert!(
        members::begin_rebasing(s.db(), &member, &member.request.head_sha)
            .await
            .unwrap()
    );
    assert_eq!(s.repair_notices().await, 0);
    let s = s.restart().await;
    s.reconcile().await;
    s.reconcile().await;
    assert_eq!(s.repair_notices().await, 1);
    assert_eq!(s.member().await.status, MemberStatus::Rebasing);
    assert_eq!(s.armer_wakes().await, 0);
}

#[tokio::test]
async fn a_pin_bump_merge_is_judged_by_its_precondition_and_never_batched() {
    let Some(s) = Scenario::batching().await else {
        return;
    };
    s.finish_review("approved").await;
    arm(
        &s.orch,
        s.db(),
        &s.context,
        ArmMerge {
            method: None,
            precondition: Some(cairn_pr::actions::MergePrecondition::PinBump),
            attribution: PrResolutionAttribution::agent(s.armer_home.clone()),
            subscriber_job_id: Some(s.armer.clone()),
            response_run_id: None,
        },
    )
    .await
    .unwrap();
    s.assert_disarmed("as a pin bump").await;
    let members = s
        .count(
            "SELECT COUNT(*) FROM batch_merge_members WHERE merge_request_id = ?1",
            &s.context.mr_id,
        )
        .await;
    assert_eq!(members, 0);
    assert_eq!(s.main(), s.base);
}

#[tokio::test]
async fn a_repair_that_cannot_finish_leaves_the_batch_and_tells_the_armer_once() {
    for case in ["unresolved", "question", "unhanded", "rejected"] {
        let Some(mut s) = Scenario::batched().await else {
            return;
        };
        s.begin_repair().await;
        let job = s.context.job_id.clone();
        let expected = match case {
            "unresolved" => {
                s.builder_turn_ends().await;
                "conflict unresolved"
            }
            "question" => {
                s.db()
                    .execute_script(format!(
                        "INSERT INTO runs(id,job_id,status,created_at,updated_at)
                           VALUES('ask-run','{job}','running',1,1);
                         INSERT INTO prompts(id,run_id,job_id,questions,created_at)
                           VALUES('ask','ask-run','{job}','[]',unixepoch());"
                    ))
                    .await
                    .unwrap();
                "asked a question"
            }
            "unhanded" => {
                s.db()
                    .execute(
                        "UPDATE jobs SET handoff_unwritten_at = unixepoch() WHERE id = ?1",
                        params![job.as_str()],
                    )
                    .await
                    .unwrap();
                "without submitting"
            }
            _ => {
                s.new_head("repair.txt").await;
                s.finish_review("changes_requested").await;
                "requested changes"
            }
        };
        s.reconcile().await;
        s.assert_left(MemberStatus::Cancelled, expected).await;
    }
}

#[tokio::test]
async fn joining_a_batch_withdraws_only_its_own_unplaced_requests() {
    let Some(s) = Scenario::batching().await else {
        return;
    };
    let unplaced = s.file_request("requested", &s.context.job_id, false).await;
    s.finish_review("approved").await;
    s.arm().await;
    assert_eq!(s.member().await.status, MemberStatus::Batched);
    let row = requests::load_request(s.db(), &s.context.project_id, &unplaced)
        .await
        .unwrap()
        .unwrap();
    assert!(!row.is_open(), "{row:?}");
    assert_eq!(row.state, "cancelled");

    let Some(s) = Scenario::batching().await else {
        return;
    };
    let running = s.file_request("requested", &s.context.job_id, false).await;
    s.db()
        .execute(
            "UPDATE check_requests SET state = 'running', executor = 'machine' WHERE id = ?1",
            params![running.as_str()],
        )
        .await
        .unwrap();
    s.finish_review("approved").await;
    s.arm().await;
    assert_eq!(s.member().await.status, MemberStatus::Batched);
    let row = requests::load_request(s.db(), &s.context.project_id, &running)
        .await
        .unwrap()
        .unwrap();
    assert!(row.is_open(), "a running check finishes: {row:?}");
}
