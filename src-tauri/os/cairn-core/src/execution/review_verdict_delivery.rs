//! Durable projections of a stored review verdict.

use cairn_attention::direct::{insert_direct_message_conn, NewDirect, NewRecipient, OnExisting};
use cairn_attention::wakes::{mute_downgrade_conn, seed_default_job_subscriptions_conn};
use cairn_db::{lineage::home_uri_for_job_conn, storage::TrackedConnection, turso::params};
use serde::Deserialize;

use crate::messages::{delivery, queued::DeliveryUrgency};
use crate::orchestrator::{
    attention_push::{direct_push_key, push_fingerprinted_conn, Boundary},
    Orchestrator,
};
use cairn_core_base::storage::{DbError, DbResult, RowExt};

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum VerdictKind {
    Approved,
    ChangesRequested,
}

#[derive(Deserialize)]
struct Verdict {
    verdict: VerdictKind,
    #[serde(default)]
    findings: Vec<Finding>,
    notes: Option<String>,
}

#[derive(Deserialize)]
struct Finding {
    summary: String,
    detail: String,
    location: Option<String>,
}

impl Verdict {
    fn render(&self, reviewer: &str, name: &str, version: i64, round: i64, target: &str) -> String {
        let label = match self.verdict {
            VerdictKind::Approved => "approved",
            VerdictKind::ChangesRequested => "changes requested",
        };
        let mut text = format!(
            "Review {label} {target} (round {round}). [Verdict v{version}]({reviewer}/{name})"
        );
        for finding in &self.findings {
            text.push_str(&format!("\n\n- **{}**", finding.summary));
            if let Some(location) = &finding.location {
                text.push_str(&format!(" ({location})"));
            }
            text.push_str(&format!(": {}", finding.detail));
        }
        if let Some(notes) = &self.notes {
            text.push_str(&format!("\n\n{notes}"));
        }
        text
    }
}

#[derive(Default)]
pub(crate) struct Delivery {
    direct: Option<DirectWake>,
    comment: Option<CommentNotice>,
    approved_cut: Option<String>,
    /// The reviewed execution and whether the verdict approved: a merge-queue
    /// repair's verdict re-checks it in or escalates it.
    verdict: Option<(String, bool)>,
}

struct DirectWake {
    recipient: String,
    urgency: DeliveryUrgency,
    wakes_idle: bool,
}

struct CommentNotice {
    issue: String,
    reviewer: String,
    content: String,
    key: String,
}

impl Delivery {
    /// Only post-commit effects live here. A daemon restart can recover the
    /// durable direct push without rerunning artifact storage.
    pub(crate) async fn notify(self, orch: &Orchestrator) {
        if let Some((execution_id, approved)) = &self.verdict {
            if let Ok(db) =
                cairn_core_base::routing::owning_db_for_execution(&orch.db, execution_id).await
            {
                crate::orchestrator::merge_queue::repair::on_review_verdict(
                    orch,
                    &db,
                    execution_id,
                    *approved,
                )
                .await;
            }
        }
        if let Some(direct) = self.direct {
            orch.notifier.emit_change("messages");
            orch.notifier.emit_change("attention_pushes");
            if direct.wakes_idle {
                let orch = orch.clone();
                tokio::task::spawn_blocking(move || {
                    if let Err(error) =
                        delivery::nudge_job_for_urgency(&orch, &direct.recipient, direct.urgency)
                    {
                        log::warn!(
                            "Review verdict wake for {} failed: {error}",
                            direct.recipient
                        );
                    }
                });
            }
        }
        if let Some(execution) = self.approved_cut {
            if let Err(error) =
                crate::upstream_contributions::cut::rearm_contribution_step(orch, &execution).await
            {
                log::warn!("Contribution step of {execution} not re-armed after approval: {error}");
            }
        }
        if let Some(comment) = self.comment {
            orch.notifier.emit_change("comments");
            if let Err(error) =
                crate::messages::side_channel::record_issue_comment_side_channel_for_intent_async(
                    orch,
                    &comment.issue,
                    "agent",
                    &comment.content,
                    Some(&comment.reviewer),
                    Some(&comment.key),
                )
                .await
            {
                log::warn!("Failed to record review verdict comment notices: {error}");
            }
        }
    }
}

/// Persist the message, its normal addressed push, and (for an approval) the
/// issue comment in the artifact version's transaction. The message identity
/// is the version's receipt: seeing it again means all durable projections
/// already committed, even if the push was drained or the comment deleted.
pub(crate) async fn record_conn(conn: &TrackedConnection, artifact_id: &str) -> DbResult<Delivery> {
    let key = format!("review-verdict:{artifact_id}");
    let message_id = format!("{key}:message");
    let mut existing = conn
        .query(
            "SELECT 1 FROM messages WHERE id = ?1",
            params![message_id.as_str()],
        )
        .await?;
    if existing.next().await?.is_some() {
        return Ok(Delivery::default());
    }

    // Inherited recipe nodes carry their upstream's job id as parent_job_id.
    // Checking the shared bookmark and execution prevents sending to a merely
    // adjacent job, including a parent outside this execution.
    let mut rows = conn
        .query(
            "SELECT a.data, a.written_at_commit, a.output_name, a.version, a.created_at,
                    reviewer.id, COALESCE(reviewer.review_anchor_round, reviewer.rounds_run, 1), reviewer.issue_id,
                    builder.id,
                    (SELECT id FROM runs WHERE job_id = reviewer.id ORDER BY created_at DESC, id DESC LIMIT 1),
                    (SELECT id FROM runs WHERE job_id = builder.id ORDER BY created_at DESC, id DESC LIMIT 1),
                    (SELECT json_extract(e.snapshot, '$.contribution') IS NOT NULL
                       FROM executions e WHERE e.id = reviewer.execution_id),
                    (SELECT json_extract(e.snapshot, '$.cut') IS NOT NULL
                       FROM executions e WHERE e.id = reviewer.execution_id),
                    reviewer.execution_id, payload.output_name, payload.version
             FROM artifacts a
             LEFT JOIN artifacts payload ON payload.id = a.reviewed_artifact_id
             JOIN jobs reviewer ON reviewer.id = a.job_id
             JOIN jobs builder ON builder.id = reviewer.parent_job_id
                AND builder.execution_id = reviewer.execution_id
                AND (builder.branch = reviewer.branch
                     OR (payload.job_id = builder.id AND builder.branch IS reviewer.branch))
             WHERE a.id = ?1 AND a.artifact_type = ?2",
            params![artifact_id, super::review_rounds::VERDICT_TYPE],
        )
        .await?;
    let row = rows.next().await?.ok_or_else(|| {
        DbError::Row(format!(
            "Review verdict {artifact_id} has no inherited branch recipient"
        ))
    })?;

    let verdict: Verdict = serde_json::from_str(&row.text(0)?)
        .map_err(|error| DbError::Row(format!("Invalid stored review verdict: {error}")))?;
    let target = match row.opt_text(1)? {
        Some(head) => format!("at `{}`", head.get(..12).unwrap_or(&head)),
        None => format!("on `{}` revision {}", row.text(14)?, row.i64(15)?),
    };
    let name = row.text(2)?;
    let version = row.i64(3)?;
    let created_at = row.i64(4)?;
    let reviewer = row.text(5)?;
    let round = row.i64(6)?;
    let issue = row.text(7)?;
    let builder = row.text(8)?;
    let sender_run_id = row.opt_text(9)?;
    let run_id_at_send = row.opt_text(10)?;
    let stewarding = row.opt_i64(11)?.unwrap_or(0) != 0;
    let cut = row.opt_i64(12)?.unwrap_or(0) != 0;
    let execution_id = row.opt_text(13)?;
    let upstream_bound = stewarding || cut;

    let reviewer_uri = node_uri(conn, &reviewer).await?;
    let builder_uri = node_uri(conn, &builder).await?;
    let content = verdict.render(&reviewer_uri, &name, version, round, &target);
    let approved = matches!(verdict.verdict, VerdictKind::Approved);
    let urgency = if approved && !upstream_bound {
        DeliveryUrgency::Passive
    } else {
        DeliveryUrgency::Steer
    };
    seed_default_job_subscriptions_conn(conn, &builder).await?;
    let wake = mute_downgrade_conn(
        conn,
        &builder,
        "peer",
        Some(&reviewer_uri),
        "message",
        delivery::direct_wake_for_urgency(urgency),
    )
    .await?;
    let rounds = super::review_rounds::settle_conn(conn, Some(&reviewer), &builder, wake).await?;
    let wake = rounds.wake(wake);
    insert_direct_message_conn(
        conn,
        &NewDirect {
            cause: crate::models::WakeCause::Addressed,
            id: message_id.clone(),
            sender_run_id,
            sender_name: reviewer_uri.clone(),
            content: content.clone(),
            urgency: Some(urgency),
            created_at,
            recipients: vec![NewRecipient {
                job_id: builder.clone(),
                run_id_at_send,
                wake: Some(wake),
            }],
            sender_client: None,
        },
        OnExisting::Fail,
    )
    .await?;
    push_fingerprinted_conn(
        conn,
        &builder,
        &builder_uri,
        wake,
        Boundary::Event,
        &direct_push_key(&message_id, None),
        None,
        false,
    )
    .await?;

    let comment = if approved {
        // Issue comments record only the author kind, so include the specific
        // reviewer's address in the body as well.
        let content = format!("{content}\n\n[Reviewer]({reviewer_uri})");
        let comment_id = cairn_common::ids::mint_child(&issue);
        cairn_core_base::issues::comments::insert_conn(
            conn,
            &comment_id,
            &issue,
            &content,
            "agent",
            created_at,
        )
        .await?;
        Some(CommentNotice {
            issue,
            reviewer,
            content,
            key,
        })
    } else {
        None
    };
    Ok(Delivery {
        direct: Some(DirectWake {
            recipient: builder,
            urgency,
            wakes_idle: wake.wakes_idle(),
        }),
        comment,
        approved_cut: (approved && cut).then(|| execution_id.clone()).flatten(),
        verdict: execution_id.map(|execution_id| (execution_id, approved)),
    })
}

async fn node_uri(conn: &TrackedConnection, job: &str) -> DbResult<String> {
    home_uri_for_job_conn(conn, job).await?.ok_or_else(|| {
        DbError::Row(format!(
            "Review verdict participant {job} has no node address"
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::storage::LocalDb;

    async fn execution() -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db("review_verdict_delivery").await;
        db.execute_script(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','default','P','proj','/tmp/p',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('i','p',7,'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,snapshot)
               VALUES('e','build','i','p','running',1,1,'{}');
             INSERT INTO jobs(id,execution_id,recipe_node_id,issue_id,project_id,node_name,uri_segment,status,branch,created_at,updated_at)
               VALUES('builder','e','builder-node','i','p','Builder','builder','idle','work',1,1);
             INSERT INTO jobs(id,execution_id,recipe_node_id,parent_job_id,issue_id,project_id,node_name,uri_segment,status,branch,rounds_run,created_at,updated_at)
               VALUES('reviewer','e','review-node','builder','i','p','Review','review','idle','work',2,2,2);",
        )
        .await
        .unwrap();
        db
    }

    async fn store(db: &LocalDb, data: &str) -> DbResult<String> {
        let data = data.to_owned();
        db.write(|conn| {
            let data = data.clone();
            Box::pin(async move {
                let artifact = crate::artifacts::writes::insert_next_artifact_version(
                    conn,
                    "reviewer",
                    "review-verdict",
                    "verdict",
                    &data,
                    true,
                    Some("1234567890abcdef"),
                    Some("reviewer"),
                )
                .await?;
                record_conn(conn, &artifact.artifact_id).await?;
                Ok(artifact.artifact_id)
            })
        })
        .await
    }

    #[tokio::test]
    async fn each_version_projects_once_with_the_verdicts_urgency() {
        let db = execution().await;
        let fixes = store(
            &db,
            r#"{"verdict":"changes_requested","findings":[{"summary":"Missing data","detail":"Load the record","location":"src/lib.rs:7"}]}"#,
        )
        .await
        .unwrap();
        let count = db
            .query_one("SELECT COUNT(*) FROM comments", (), |row| row.i64(0))
            .await
            .unwrap();
        assert_eq!(count, 0);
        let approved = store(&db, r#"{"verdict":"approved","notes":"Verified the fix."}"#)
            .await
            .unwrap();

        // A later retry must not re-arm the wake even after the push is gone.
        db.write(|conn| {
            let fixes = fixes.clone();
            let approved = approved.clone();
            Box::pin(async move {
                conn.execute(
                    "DELETE FROM attention_pushes WHERE key = ?1",
                    params![direct_push_key(
                        &format!("review-verdict:{fixes}:message"),
                        None
                    )],
                )
                .await?;
                assert!(record_conn(conn, &fixes).await?.direct.is_none());
                assert!(record_conn(conn, &approved).await?.comment.is_none());
                Ok(())
            })
        })
        .await
        .unwrap();

        let rows = db
            .query_all(
                "SELECT m.sender_name, m.content, m.urgency, mr.recipient_job_id, mr.wake
               FROM messages m JOIN message_recipients mr ON mr.message_id = m.id
              WHERE m.id LIKE 'review-verdict:%'",
                (),
                |row| {
                    Ok((
                        row.text(0)?,
                        row.text(1)?,
                        row.text(2)?,
                        row.text(3)?,
                        row.text(4)?,
                    ))
                },
            )
            .await
            .unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows
            .iter()
            .all(|row| row.0.ends_with("/review") && row.3 == "builder"));
        let fixes = rows.iter().find(|row| row.2 == "steer").unwrap();
        assert_eq!(fixes.4, "wake");
        assert!(fixes.1.contains("Missing data") && fixes.1.contains("src/lib.rs:7"));
        assert!(fixes.1.contains("1234567890ab") && fixes.1.contains("round 2"));
        let approval = rows.iter().find(|row| row.2 == "passive").unwrap();
        assert_eq!(approval.4, "passive");
        assert!(approval
            .1
            .contains("[Verdict v2](cairn://p/proj/7/1/builder/task/review/verdict)"));
        let comments = db
            .query_all(
                "SELECT issue_id, content, source FROM comments",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
            )
            .await
            .unwrap();
        assert_eq!(comments.len(), 1);
        assert_eq!(comments[0].0, "i");
        assert!(comments[0].1.contains(&approval.1));
        assert_eq!(comments[0].2, "agent");
        let pushes = db.query_all("SELECT recipient, wake FROM attention_pushes WHERE key LIKE 'direct:review-verdict:%'", (), |row| {
            Ok((row.text(0)?, row.text(1)?))
        }).await.unwrap();
        assert_eq!(pushes, vec![("builder".into(), "passive".into())]);
    }

    /// In an execution stewarding an upstream PR an approval is what lets the
    /// builder file its `update`, so it wakes the builder.
    #[tokio::test]
    async fn an_approval_steers_the_builder_of_a_stewarding_execution() {
        let db = execution().await;
        db.execute_script(
            "UPDATE executions SET snapshot = '{\"contribution\":{\"contributionId\":\"c\"}}' WHERE id = 'e';",
        )
        .await
        .unwrap();
        store(&db, r#"{"verdict":"approved"}"#).await.unwrap();
        let rows = db
            .query_all(
                "SELECT m.urgency, mr.wake FROM messages m
                   JOIN message_recipients mr ON mr.message_id = m.id
                  WHERE m.id LIKE 'review-verdict:%'",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(rows, vec![("steer".into(), "wake".into())]);
    }

    #[tokio::test]
    async fn comment_insert_failure_rolls_back_artifact_and_direct() {
        let db = execution().await;
        db.execute_script(
            "CREATE TRIGGER reject_review_comment BEFORE INSERT ON comments
                 BEGIN SELECT RAISE(ABORT, 'review comment failed'); END;",
        )
        .await
        .unwrap();
        let err = store(&db, r#"{"verdict":"approved"}"#).await.unwrap_err();
        assert!(err.to_string().contains("review comment failed"));
        let counts = db
            .query_one(
                "SELECT (SELECT COUNT(*) FROM artifacts),
                        (SELECT COUNT(*) FROM messages),
                        (SELECT COUNT(*) FROM attention_pushes)",
                (),
                |row| Ok((row.i64(0)?, row.i64(1)?, row.i64(2)?)),
            )
            .await
            .unwrap();
        assert_eq!(counts, (0, 0, 0));
    }
}
