//! The harness's receiver of merge-queue outcomes (docs/checks.md, "Harness:
//! check-in, freeze and outcomes"), installed with
//! `Orchestrator::set_merge_queue_outcome_sink`. The queue's outbox delivers
//! each outcome at least once; every handler is idempotent per
//! `(entry_id, outcome.key())`.
//!
//! - A landing receipt resolves the issue merged through the same PR
//!   resolution an ordinary merge uses, attributed to the queue's batch, and
//!   settles any repair `landed`. A PR already merged (the operator's direct
//!   merge won the race) is left as it is.
//! - A confirmed ejection opens the repair, silently.
//! - An escalation ends any repair of the issue and tells the filer once.
//!
//! Installing the sink alone enables nothing: the queue's capabilities still
//! require every other port.

use futures_util::future::BoxFuture;

use cairn_core::internal::orchestrator::merge_queue::ports::{MergeQueueOutcomeSink, QueueOutcome};
use cairn_core::internal::orchestrator::merge_queue::{ingress, repair};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_db::storage::merge_queue_fixes::FixState;
use cairn_db::storage::{LocalDb, RowExt};

use super::{PrNodeResolution, PrResolutionAttribution};

/// The surface a queue landing's resolution is journaled under.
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
                    )
                    .await
                }
            }
        })
    }
}

/// The PR an entry checked in from: its branch's newest merge request, with
/// its owning job and status.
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
        // Already merged: the operator's direct merge won the race, or this is
        // a replay. The PR's row is claimed before its issue cascade runs, so
        // a cascade a crash cut off is finished here, through the same retry
        // a read of a terminal PR takes; one that owes nothing is left alone.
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
    let attribution =
        PrResolutionAttribution::internal(MERGE_QUEUE_SURFACE, format!("merge-queue:{batch_id}"));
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
    use cairn_core::internal::services::testing::MockGitClient;
    use cairn_db::storage::merge_queue::{self as queue, CheckIn, NewEntry};
    use cairn_db::storage::merge_queue_fixes::{self as fixes, NewFix};

    const BRANCH: &str = "agent/proj-3-builder";

    async fn fixture() -> Orchestrator {
        let db = migrated_db().await;
        cairn_core::merge_requests::testing::seed_pr_node_merge_request_for_artifact_job(&db).await;
        test_orchestrator(db, MockGitClient::new())
    }

    async fn check_in(orch: &Orchestrator, head: &str) -> String {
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

    /// The PR's row is claimed merged before its issue cascade runs. A crash
    /// between the two, then the queue's replayed receipt, still resolves the
    /// issue.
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

    /// A harness escalation that settled its fix and then crashed before the
    /// filer was told is told by the next sweep, and neither a second sweep
    /// nor the queue's replayed escalation of the same entry tells them again.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_escalation_is_told_once_across_a_crash_a_retry_and_a_replay() {
        let orch = fixture().await;
        let entry = check_in(&orch, "h1").await;
        fixes::open(&orch.db.local, &new_fix(&entry, "exec-fix"))
            .await
            .unwrap();
        // The transition committed; the notice did not go out.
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

    /// A crash between the fix row's commit and its launch: the next sweep
    /// launches the minted execution once, on the checked-in branch, and a
    /// second sweep launches nothing more.
    /// The test orchestrator syncs no packs: put the recipe and the agents it
    /// names in its workspace library, where the core pack's copies would be.
    fn install_queue_fix(orch: &Orchestrator) {
        for (dir, file, text) in [
            (
                "recipes",
                "queue-fix.yaml",
                include_str!("../../../../packs/core/recipes/queue-fix.yaml"),
            ),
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
