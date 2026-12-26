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

pub(super) fn changes_requested(data: &str) -> DbResult<bool> {
    let verdict: Verdict = serde_json::from_str(data)
        .map_err(|error| DbError::Row(format!("Invalid stored review verdict: {error}")))?;
    Ok(matches!(verdict.verdict, VerdictKind::ChangesRequested))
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
#[doc(hidden)]
pub struct Delivery {
    direct: Option<DirectWake>,
    comment: Option<CommentNotice>,
    approved_cut: Option<String>,
    canonical_reviewer: Option<String>,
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
    #[doc(hidden)]
    pub async fn notify(self, orch: &Orchestrator) {
        if let Some(reviewer) = self.canonical_reviewer {
            orch.pr().merge_inputs_changed(orch, &reviewer);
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

#[doc(hidden)]
pub async fn record_conn(conn: &TrackedConnection, artifact_id: &str) -> DbResult<Delivery> {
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

    conn.execute(
        "UPDATE artifacts SET review_round = ?1 WHERE id = ?2",
        params![round, artifact_id],
    )
    .await?;

    let reviewer_uri = node_uri(conn, &reviewer).await?;
    let builder_uri = node_uri(conn, &builder).await?;
    let mut content = verdict.render(&reviewer_uri, &name, version, round, &target);
    let approved = matches!(verdict.verdict, VerdictKind::Approved);
    let is_canonical = reviewer_uri == format!("{builder_uri}/task/review");
    if !approved && is_canonical {
        let revision = match row.opt_text(14)? {
            Some(name) => format!("Patch `cairn:~/{name}` with a revised deliverable"),
            None => "Patch `cairn:~/create-pr` to submit the revised head".to_string(),
        };
        content.push_str(&format!(
            "\n\n{revision} to trigger the next review round automatically if rounds remain. \
             Message `cairn:~/task/review` directly to discuss or decline a finding without a new revision."
        ));
    }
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

    let canonical_reviewer = is_canonical.then(|| reviewer.clone());
    let comment = if approved {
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
        approved_cut: (approved && cut).then_some(execution_id).flatten(),
        canonical_reviewer,
    })
}

async fn node_uri(conn: &TrackedConnection, job: &str) -> DbResult<String> {
    home_uri_for_job_conn(conn, job).await?.ok_or_else(|| {
        DbError::Row(format!(
            "Review verdict participant {job} has no node address"
        ))
    })
}

#[cfg(feature = "test-utils")]
impl Delivery {
    pub fn planned_for_test(&self) -> (bool, bool) {
        (self.direct.is_some(), self.comment.is_some())
    }
}
