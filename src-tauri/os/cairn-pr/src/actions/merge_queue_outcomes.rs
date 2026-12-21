use futures_util::future::BoxFuture;

use cairn_core::internal::orchestrator::merge_queue::ports::{MergeQueueOutcomeSink, QueueOutcome};
use cairn_core::internal::orchestrator::merge_queue::{ingress, repair};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_db::storage::merge_queue_fixes::FixState;
use cairn_db::storage::{LocalDb, RowExt};

use super::{PrNodeResolution, PrResolutionAttribution};

pub const MERGE_QUEUE_SURFACE: &str = "merge-queue";

pub struct HarnessQueueOutcomeSink;

impl MergeQueueOutcomeSink for HarnessQueueOutcomeSink {
    fn on_queue_outcome<'a>(
        &'a self,
        orch: &'a Orchestrator,
        entry_id: &'a str,
        outcome: QueueOutcome,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            match outcome {
                QueueOutcome::AcceptedLandingReceipt {
                    landed_sha,
                    batch_id,
                    ..
                } => landed(orch, entry_id, &landed_sha, &batch_id).await,
                QueueOutcome::ConfirmedEjection {
                    ejection,
                    landed_sha,
                    original_head,
                    incident_ref,
                    diagnostics,
                } => {
                    repair::open(
                        orch,
                        entry_id,
                        repair::Ejection {
                            kind: ejection,
                            landed_sha,
                            original_head,
                            incident_ref,
                            diagnostics,
                        },
                    )
                    .await
                }
                QueueOutcome::Escalation {
                    terminal,
                    incident_ref,
                    reason,
                    history,
                } => {
                    repair::on_queue_escalation(
                        orch,
                        entry_id,
                        incident_ref.as_deref(),
                        &reason,
                        &history,
                        terminal,
                    )
                    .await
                }
            }
        })
    }
}

async fn merge_request_of(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
) -> Result<Option<(String, String)>, String> {
    db.query_opt(
        "SELECT job_id, status FROM merge_requests
          WHERE project_id = ?1 AND source_branch = ?2
          ORDER BY opened_at DESC LIMIT 1",
        (project_id.to_string(), branch.to_string()),
        |row| Ok((row.text(0)?, row.text(1)?)),
    )
    .await
    .map_err(|error| error.to_string())
}

async fn landed(
    orch: &Orchestrator,
    entry_id: &str,
    landed_sha: &str,
    batch_id: &str,
) -> Result<(), String> {
    let (db, entry) = repair::locate_entry(orch, entry_id).await?;
    ingress::settle_open_fix(&db, &entry.issue_id, FixState::Landed, Some("landed")).await;
    let Some((owner_job, status)) = merge_request_of(&db, &entry.project_id, &entry.branch).await?
    else {
        return Err(format!(
            "merge queue entry {entry_id} landed, but `{}` has no merge request",
            entry.branch
        ));
    };
    if status == "merged" {
        // WHY: the PR row is claimed merged before its issue cascade runs, so this finishes a
        // cascade a crash interrupted.
        if super::resolution::recorded_resolution_owed(orch, &owner_job).await? {
            super::resolution::resolve_recorded_pr_node(
                orch,
                &owner_job,
                PrNodeResolution::Merge,
                super::resolution::HoldWait::Wait,
            )
            .await?;
        }
        return Ok(());
    }
    let attribution = super::merge_queue_ingress::remote_queue_requester(&entry.authorization_ref)
        .unwrap_or_else(|| {
            PrResolutionAttribution::internal(
                MERGE_QUEUE_SURFACE,
                format!("merge-queue:{batch_id}"),
            )
        });
    super::resolution::resolve_pr_node_reporting(
        orch,
        &owner_job,
        PrNodeResolution::Merge,
        Some(attribution),
        Some(landed_sha),
    )
    .await
    .map(drop)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::actions::test_support::{migrated_db, test_orchestrator};
    use cairn_core::internal::orchestrator::merge_queue::ports::EjectionKind;
    use cairn_core_base::services::testing::MockGitClient;
    use cairn_db::storage::merge_queue::{
        self as queue, CheckIn, EntryPrecondition, NewEntry, VerifiedPrecondition,
    };
    use cairn_db::storage::merge_queue_fixes::{self as fixes, NewFix};

    const BRANCH: &str = "agent/proj-3-builder";

    async fn fixture() -> Orchestrator {
        let db = migrated_db().await;
        cairn_core::merge_requests::testing::seed_pr_node_merge_request_for_artifact_job(&db).await;
        test_orchestrator(db, MockGitClient::new())
    }

    async fn check_in(orch: &Orchestrator, head: &str) -> String {
        check_in_as(orch, head, None).await
    }

    async fn check_in_as(
        orch: &Orchestrator,
        head: &str,
        precondition: Option<VerifiedPrecondition>,
    ) -> String {
        let entry = NewEntry {
            project_id: "proj-pr-node".into(),
            issue_id: "issue-pr-node".into(),
            branch: BRANCH.into(),
            head_sha: head.into(),
            authorization_ref: "merge:agent;verdict:v@v1".into(),
            priority: queue::EntryPriority::Ordinary,
            risk_tier: queue::RiskTier::Ordinary,
            risk_reason: None,
            scope_json: None,
            reentry_of: None,
            fix_round: 0,
            publication_id: None,
            execution_id: Some("exec-pr-node".into()),
            node_id: None,
            submission_id: None,
            precondition,
            now_ms: 1,
        };
        match queue::check_in(&orch.db.local, &entry).await.unwrap() {
            CheckIn::Inserted(id) => id,
            other => panic!("{other:?}"),
        }
    }

    async fn text(orch: &Orchestrator, sql: &str) -> Option<String> {
        orch.db.local.query_opt_text(sql, ()).await.unwrap()
    }

    async fn count(orch: &Orchestrator, sql: &str) -> i64 {
        orch.db
            .local
            .query_opt_i64(sql, ())
            .await
            .unwrap()
            .unwrap_or(0)
    }

    fn receipt() -> QueueOutcome {
        QueueOutcome::AcceptedLandingReceipt {
            landed_sha: "landed".into(),
            batch_id: "b1".into(),
            publication_id: "p1".into(),
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_receipt_lands_the_pr_once_under_the_queue_attribution() {
        let orch = fixture().await;
        let entry = check_in(&orch, "h1").await;
        for _ in 0..2 {
            HarnessQueueOutcomeSink
                .on_queue_outcome(&orch, &entry, receipt())
                .await
                .unwrap();
        }
        assert_eq!(
            text(
                &orch,
                "SELECT status FROM issues WHERE id = 'issue-pr-node'"
            )
            .await
            .as_deref(),
            Some("merged")
        );
        assert_eq!(
            count(
                &orch,
                "SELECT COUNT(*) FROM pr_resolution_attributions \
                 WHERE merge_request_id = 'mr-pr-node' AND surface = 'merge-queue' \
                   AND actor_identity = 'merge-queue:b1'"
            )
            .await,
            1
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_receipt_replayed_after_an_interrupted_settlement_resolves_the_issue() {
        let orch = fixture().await;
        let entry = check_in(&orch, "h1").await;
        orch.db
            .local
            .execute(
                "UPDATE merge_requests SET status = 'merged', merged_at = 42 WHERE id = 'mr-pr-node'",
                (),
            )
            .await
            .unwrap();
        HarnessQueueOutcomeSink
            .on_queue_outcome(&orch, &entry, receipt())
            .await
            .unwrap();
        assert_eq!(
            text(
                &orch,
                "SELECT status FROM issues WHERE id = 'issue-pr-node'"
            )
            .await
            .as_deref(),
            Some("merged")
        );
        assert_eq!(
            text(
                &orch,
                "SELECT status FROM action_runs WHERE id = 'pr-action-run'"
            )
            .await
            .as_deref(),
            Some("complete")
        );
    }

    async fn eject(orch: &Orchestrator, entry: &str) {
        orch.db
            .local
            .execute(
                "UPDATE merge_queue_entries SET state = 'ejected' WHERE id = ?1",
                (entry,),
            )
            .await
            .unwrap();
    }

    fn ejection(kind: EjectionKind, diagnostics: &str) -> QueueOutcome {
        QueueOutcome::ConfirmedEjection {
            ejection: kind,
            landed_sha: "tip".into(),
            original_head: "h1".into(),
            incident_ref: None,
            diagnostics: diagnostics.into(),
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_ejected_pin_bump_returns_to_its_filer_once_and_opens_no_repair() {
        let orch = fixture().await;
        let entry = check_in_as(
            &orch,
            "h1",
            Some(VerifiedPrecondition {
                kind: EntryPrecondition::PinBump,
                base_sha: "fork".into(),
            }),
        )
        .await;
        eject(&orch, &entry).await;
        for _ in 0..2 {
            HarnessQueueOutcomeSink
                .on_queue_outcome(
                    &orch,
                    &entry,
                    ejection(EjectionKind::BaseMoved, "the base moved from fork to tip"),
                )
                .await
                .unwrap();
        }
        assert_eq!(
            count(&orch, "SELECT COUNT(*) FROM merge_queue_fixes").await,
            0
        );
        assert_eq!(
            count(
                &orch,
                "SELECT COUNT(*) FROM executions WHERE recipe_id = 'queue-fix'"
            )
            .await,
            0
        );
        let told = format!("FROM comments WHERE id = 'merge-queue-escalated:{entry}'");
        assert_eq!(
            count(&orch, &format!("SELECT COUNT(*) {told}")).await,
            1,
            "the filer is told once"
        );
        let notice = text(&orch, &format!("SELECT content {told}"))
            .await
            .unwrap();
        for needle in [
            "returned it to you",
            "exact-head evidence must be re-earned",
            "base_moved",
            "the base moved from fork to tip",
            "precondition pinBump",
        ] {
            assert!(notice.contains(needle), "{needle}: {notice}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_ejected_ordinary_head_opens_its_repair() {
        let orch = fixture().await;
        install_queue_fix(&orch);
        orch.db
            .local
            .execute(
                "UPDATE jobs SET branch = ?1, base_commit = 'base0' WHERE id = 'builder-job'",
                (BRANCH,),
            )
            .await
            .unwrap();
        let entry = check_in(&orch, "h1").await;
        eject(&orch, &entry).await;
        HarnessQueueOutcomeSink
            .on_queue_outcome(
                &orch,
                &entry,
                ejection(EjectionKind::CodeFailure, "lint on linux: Deterministic"),
            )
            .await
            .unwrap();
        let fix = fixes::get(&orch.db.local, &entry).await.unwrap().unwrap();
        assert_eq!(fix.state, fixes::FixState::Open);
        assert_eq!(
            count(
                &orch,
                &format!(
                    "SELECT COUNT(*) FROM executions WHERE id = '{}' AND recipe_id = 'queue-fix'",
                    fix.execution_id
                )
            )
            .await,
            1
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_repair_never_re_enters_on_a_reviewless_submission() {
        let orch = fixture().await;
        let entry = check_in(&orch, "h1").await;
        eject(&orch, &entry).await;
        fixes::open(&orch.db.local, &new_fix(&entry, "exec-pr-node"))
            .await
            .unwrap();
        orch.db
            .local
            .execute_script(
                "UPDATE projects SET human_base_merge_policy = '{\"version\":1,\"state\":\"disabled\"}'
                   WHERE id = 'proj-pr-node';
                 INSERT INTO pr_submissions (id, project_id, issue_id, execution_id, job_id, node_id,
                   merge_request_id, branch, head_oid, generation, artifact_id, artifact_version,
                   submitted_at_ms)
                 VALUES ('s1','proj-pr-node','issue-pr-node','exec-pr-node','builder-job','builder',
                   'mr-pr-node','agent/proj-3-builder','h2',1,'create-pr',1,1);",
            )
            .await
            .unwrap();
        let fix = fixes::get(&orch.db.local, &entry).await.unwrap().unwrap();
        repair::sweep_fix(&orch, &orch.db.local, &fix, fix.opened_at_ms + 1)
            .await
            .unwrap();
        assert_eq!(
            count(&orch, "SELECT COUNT(*) FROM merge_queue_entries").await,
            1,
            "nothing re-entered"
        );
        assert_eq!(
            fixes::get(&orch.db.local, &entry)
                .await
                .unwrap()
                .unwrap()
                .state,
            fixes::FixState::Open
        );
    }

    fn new_fix(entry: &str, execution: &str) -> NewFix {
        NewFix {
            entry_id: entry.into(),
            project_id: "proj-pr-node".into(),
            issue_id: "issue-pr-node".into(),
            incident_ref: Some("inc".into()),
            ejection: EjectionKind::CodeFailure.as_str().into(),
            landed_sha: "landed".into(),
            original_head: "h1".into(),
            diagnostics: "lint on linux: Deterministic".into(),
            fix_round: 0,
            execution_id: execution.into(),
            opened_at_ms: chrono::Utc::now().timestamp_millis(),
            deadline_ms: chrono::Utc::now().timestamp_millis() + 1_800_000,
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_escalation_is_told_once_across_a_crash_a_retry_and_a_replay() {
        let orch = fixture().await;
        let entry = check_in(&orch, "h1").await;
        fixes::open(&orch.db.local, &new_fix(&entry, "exec-fix"))
            .await
            .unwrap();
        fixes::settle(
            &orch.db.local,
            &entry,
            fixes::FixState::Escalated,
            Some(repair::reason::BUDGET_EXCEEDED),
            5,
        )
        .await
        .unwrap()
        .expect("the open fix settles");
        let told =
            format!("SELECT COUNT(*) FROM comments WHERE id = 'merge-queue-escalated:{entry}'");
        assert_eq!(count(&orch, &told).await, 0);

        repair::sweep(&orch).await;
        repair::sweep(&orch).await;
        HarnessQueueOutcomeSink
            .on_queue_outcome(
                &orch,
                &entry,
                QueueOutcome::Escalation {
                    terminal: false,
                    incident_ref: Some("inc".into()),
                    reason: "the breaker tripped".into(),
                    history: vec!["round 1 ejected".into()],
                },
            )
            .await
            .unwrap();
        assert_eq!(count(&orch, &told).await, 1, "the filer is told once");
        let fix = fixes::get(&orch.db.local, &entry).await.unwrap().unwrap();
        assert!(fix.notified_at_ms.is_some());
        assert_eq!(fix.state, fixes::FixState::Escalated);
    }

    fn install_queue_fix(orch: &Orchestrator) {
        use cairn_config::library::{test_support, LibraryKind};

        test_support::install_pack_lock(&orch.config_dir, "core", &[]);
        test_support::write_item(
            &test_support::pack_root(&orch.config_dir, "core"),
            LibraryKind::Recipe,
            "queue-fix",
            include_str!("../../../../packs/core/recipes/queue-fix.yaml"),
        );
        for (dir, file, text) in [
            (
                "agents",
                "queue-fix.md",
                include_str!("../../../../packs/core/agents/queue-fix.md"),
            ),
            (
                "agents",
                "pr-review.md",
                include_str!("../../../../packs/core/agents/pr-review.md"),
            ),
        ] {
            let dir = orch.config_dir.join(dir);
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join(file), text).unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_fix_row_whose_launch_was_cut_off_is_launched_once_on_the_adopted_branch() {
        let orch = fixture().await;
        install_queue_fix(&orch);
        orch.db
            .local
            .execute(
                "UPDATE jobs SET branch = ?1, base_commit = 'base0' WHERE id = 'builder-job'",
                (BRANCH,),
            )
            .await
            .unwrap();
        let entry = check_in(&orch, "h1").await;
        orch.db
            .local
            .execute(
                "UPDATE merge_queue_entries SET state = 'ejected' WHERE id = ?1",
                (entry.as_str(),),
            )
            .await
            .unwrap();
        fixes::open(&orch.db.local, &new_fix(&entry, "exec-fix"))
            .await
            .unwrap();
        let fix = fixes::get(&orch.db.local, &entry).await.unwrap().unwrap();
        let now = fix.opened_at_ms + 1;
        repair::sweep_fix(&orch, &orch.db.local, &fix, now)
            .await
            .expect("the sweep launches the cut-off repair");
        repair::sweep_fix(&orch, &orch.db.local, &fix, now)
            .await
            .expect("a second sweep finds it launched");
        assert_eq!(
            count(
                &orch,
                "SELECT COUNT(*) FROM executions WHERE id = 'exec-fix' AND recipe_id = 'queue-fix'"
            )
            .await,
            1
        );
        assert_eq!(
            text(
                &orch,
                "SELECT branch || '@' || base_commit FROM jobs \
                 WHERE execution_id = 'exec-fix' AND parent_job_id IS NULL AND branch IS NOT NULL"
            )
            .await
            .as_deref(),
            Some("agent/proj-3-builder@base0"),
            "the repair's builder works on the checked-in branch, never a new one"
        );
    }
}
