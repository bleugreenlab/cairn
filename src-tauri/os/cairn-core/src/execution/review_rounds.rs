use super::review_verdict_delivery::{verdict_kind, VerdictKind};
use super::review_verdicts::head_matches_review_conn;
use crate::orchestrator::attention_push::Wake;
use cairn_core_base::storage::{DbResult, RowExt, TrackedConnection};
use cairn_db::turso::params;

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum Rounds {
    Untouched,
    Started { round: i64, of: i64 },
    UnboundedStarted { round: i64 },
    Joined,
    Stopped { rounds: i64, now: bool },
    Granted { round: i64 },
    HandedOff,
}

impl Rounds {
    #[doc(hidden)]
    pub fn sender_note(&self) -> Option<String> {
        match self {
            Rounds::Untouched | Rounds::Joined => None,
            Rounds::Started { round, of } => Some(format!(
                "This starts review round {round} of {of} on this execution."
            )),
            Rounds::UnboundedStarted { round } => Some(format!(
                "This starts review round {round} on this execution."
            )),
            Rounds::Stopped { rounds, now: true } => Some(format!(
                "Review has stopped: the reviewer has run {rounds} rounds on this execution, \
                 its recipe's `rounds` bound, so your message did not start another. The \
                 reviewer has been asked to tell the issue's filer which findings are open and \
                 which you declined. Your message reaches the reviewer only if the filer asks \
                 for another round, so carry on with your handoff."
            )),
            Rounds::Stopped { rounds, now: false } => Some(format!(
                "Review has stopped after {rounds} rounds and the issue's filer decides whether \
                 it continues, so your message did not wake the reviewer. It reaches the \
                 reviewer only if the filer asks for another round."
            )),
            Rounds::Granted { round } => Some(format!(
                "Review had stopped; this message restarts it for one more round (round \
                 {round}). After that round the builder's next message stops it again and you \
                 hear from the reviewer."
            )),
            Rounds::HandedOff => Some(
                "This is your hand-off, so review has stopped: messages from inside your \
                 execution no longer wake you, and a reply from the filer starts exactly one \
                 more round."
                    .to_string(),
            ),
        }
    }

    #[doc(hidden)]
    pub fn wake(&self, planned: Wake) -> Wake {
        match self {
            Rounds::Stopped { .. } => Wake::Passive,
            _ => planned,
        }
    }
}

#[doc(hidden)]
pub struct Node {
    pub execution_id: Option<String>,
    pub bound: Option<i64>,
    pub produces_verdict: bool,
    pub rounds_run: i64,
    pub rounds_allowed: Option<i64>,
    pub stopped: bool,
    pub has_run: bool,
    pub anchored_round: Option<i64>,
    pub running: bool,
    pub anchored_verdict: bool,
}

#[doc(hidden)]
pub async fn node(conn: &TrackedConnection, job_id: &str) -> DbResult<Option<Node>> {
    let mut rows = conn
        .query(
            "SELECT j.execution_id, j.recipe_node_id, e.snapshot, j.rounds_run, j.rounds_allowed,
                    j.rounds_stopped_at IS NOT NULL,
                    EXISTS (SELECT 1 FROM turns t WHERE t.job_id = j.id),
                    j.review_anchor_round, j.status = 'running',
                    EXISTS (SELECT 1 FROM artifacts a
                             WHERE a.job_id = j.id AND a.artifact_type = ?2
                               AND a.written_by_job_id = j.id
                               AND a.review_round = j.review_anchor_round)
               FROM jobs j LEFT JOIN executions e ON e.id = j.execution_id
              WHERE j.id = ?1",
            params![job_id, VERDICT_TYPE],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let recipe_node_id = row.opt_text(1)?;
    let snapshot = row.opt_text(2)?;
    let execution_id = row.opt_text(0)?;
    let produces_verdict = match (
        recipe_node_id.as_deref(),
        execution_id.as_deref(),
        snapshot.as_deref(),
    ) {
        (Some(node_id), Some(execution_id), Some(snapshot)) if snapshot.contains(VERDICT_TYPE) => {
            verdict_output_conn(conn, node_id, execution_id)
                .await?
                .is_some()
        }
        _ => false,
    };
    Ok(Some(Node {
        execution_id,
        bound: recipe_node_id
            .as_deref()
            .zip(snapshot.as_deref())
            .and_then(|(node_id, snapshot)| node_bound(snapshot, node_id)),
        produces_verdict,
        rounds_run: row.opt_i64(3)?.unwrap_or(1),
        rounds_allowed: row.opt_i64(4)?,
        stopped: row.i64(5)? != 0,
        has_run: row.i64(6)? != 0,
        anchored_round: row.opt_i64(7)?,
        running: row.i64(8)? != 0,
        anchored_verdict: row.i64(9)? != 0,
    }))
}

pub(crate) async fn reviewer_of(
    db: &cairn_core_base::storage::LocalDb,
    builder: &str,
) -> DbResult<Option<String>> {
    let builder = builder.to_string();
    db.read(|conn| {
        let builder = builder.clone();
        Box::pin(async move {
            let Some(job) =
                cairn_db::storage::address_lookup::task_job_id(conn, &builder, "review").await?
            else {
                return Ok(None);
            };
            Ok(node(conn, &job)
                .await?
                .filter(|node| node.bound.is_some() || node.produces_verdict)
                .map(|_| job))
        })
    })
    .await
}

pub(crate) use cairn_workflow::output_schemas::REVIEW_VERDICT_PRESET as VERDICT_TYPE;

pub(crate) async fn verdict_output_conn(
    conn: &TrackedConnection,
    node_id: &str,
    execution_id: &str,
) -> DbResult<Option<String>> {
    let contract =
        super::jobs::find_downstream_artifact_schema_conn(conn, node_id, execution_id).await?;
    Ok(contract.and_then(|contract| match contract.schema {
        crate::models::OutputSchema::Preset(name) if name == VERDICT_TYPE => contract.artifact_name,
        _ => None,
    }))
}

fn node_bound(snapshot: &str, node_id: &str) -> Option<i64> {
    if !snapshot.contains("\"rounds\"") {
        return None;
    }
    let snapshot: serde_json::Value = serde_json::from_str(snapshot).ok()?;
    snapshot
        .pointer("/recipe/nodes")?
        .as_array()?
        .iter()
        .find(|node| node.get("id").and_then(|id| id.as_str()) == Some(node_id))?
        .pointer("/agentConfig/rounds")?
        .as_i64()
}

pub(crate) async fn settle_conn(
    conn: &TrackedConnection,
    sender_job_id: Option<&str>,
    recipient_job_id: &str,
    planned: Wake,
) -> DbResult<Rounds> {
    if sender_job_id == Some(recipient_job_id) {
        return Ok(Rounds::Untouched);
    }
    let Some(recipient) = node(conn, recipient_job_id).await? else {
        return Ok(Rounds::Untouched);
    };
    let sender = match sender_job_id {
        Some(job_id) => node(conn, job_id).await?,
        None => None,
    };
    let same_execution =
        |a: &Node, b: &Node| a.execution_id.is_some() && a.execution_id == b.execution_id;

    if recipient.bound.is_some() || recipient.produces_verdict {
        let from_inside = sender
            .as_ref()
            .is_some_and(|sender| same_execution(sender, &recipient));
        return if from_inside {
            ask_for_round(conn, recipient_job_id, &recipient, planned).await
        } else if recipient.stopped && planned.wakes_idle() {
            grant_round(conn, recipient_job_id, &recipient).await
        } else {
            Ok(Rounds::Untouched)
        };
    }

    if let (Some(sender_job_id), Some(sender)) = (sender_job_id, sender.as_ref()) {
        if sender.bound.is_some() && !same_execution(sender, &recipient) {
            conn.execute(
                "UPDATE jobs SET rounds_stopped_at = ?1, updated_at = ?1
                  WHERE id = ?2 AND rounds_stopped_at IS NULL",
                params![chrono::Utc::now().timestamp(), sender_job_id],
            )
            .await?;
            if let Some(execution_id) = sender.execution_id.as_deref() {
                cairn_workflow::transitions::outcome::recompute_execution_status_conn(
                    conn,
                    execution_id,
                )
                .await?;
            }
            return Ok(Rounds::HandedOff);
        }
    }
    Ok(Rounds::Untouched)
}

pub(crate) enum Revision<'a> {
    Head(&'a str),
    ResubmittedHead(&'a str),
    Artifact { id: &'a str, version: i32 },
}

pub(crate) async fn request_revision_conn(
    conn: &TrackedConnection,
    builder: &str,
    revision: Revision<'_>,
) -> DbResult<Option<String>> {
    let Some(reviewer) =
        cairn_db::storage::address_lookup::task_job_id(conn, builder, "review").await?
    else {
        return Ok(None);
    };
    let mut rows = conn
        .query(
            "SELECT r.recipe_node_id, r.execution_id, r.review_anchor_head,
                    r.review_anchor_artifact_id, v.data, v.written_at_commit,
                    r.project_id, r.branch
               FROM jobs r JOIN jobs b ON b.id = r.parent_job_id
               JOIN artifacts v ON v.id = (
                   SELECT a.id FROM artifacts a WHERE a.job_id = r.id AND a.artifact_type = ?2
                     AND a.written_by_job_id = r.id
                    ORDER BY a.version DESC LIMIT 1
               )
              WHERE r.id = ?1 AND r.execution_id = b.execution_id
                AND r.status IN ('running', 'complete', 'idle')
                AND r.review_anchor_round IS NOT NULL
                AND r.rounds_stopped_at IS NULL",
            params![reviewer.as_str(), VERDICT_TYPE],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    drop(rows);
    let (Some(recipe_node), Some(execution)) = (row.opt_text(0)?, row.opt_text(1)?) else {
        return Ok(None);
    };
    if verdict_output_conn(conn, &recipe_node, &execution)
        .await?
        .is_none()
    {
        return Ok(None);
    }
    let approved = match (verdict_kind(&row.text(4)?)?, &revision) {
        (VerdictKind::ChangesRequested, Revision::ResubmittedHead(_)) => return Ok(None),
        (VerdictKind::ChangesRequested, _) => false,
        (VerdictKind::Approved, Revision::Head(head) | Revision::ResubmittedHead(head)) => {
            if let (Some(approved_head), Some(project), Some(branch)) =
                (row.opt_text(5)?, row.opt_text(6)?, row.opt_text(7)?)
            {
                if head_matches_review_conn(conn, &project, &branch, head, &approved_head).await? {
                    return Ok(None);
                }
            }
            true
        }
        (VerdictKind::Approved, Revision::Artifact { .. }) => true,
    };
    let prior = if approved { "approval" } else { "findings" };

    let (target, artifact) = match revision {
        Revision::Head(head) | Revision::ResubmittedHead(head)
            if row.opt_text(3)?.is_none()
                && (approved || row.opt_text(2)?.is_some_and(|anchor| anchor != head)) =>
        {
            (format!("submitted head `{head}`"), None)
        }
        Revision::Artifact { id, version } => {
            let Some(previous) = row.opt_text(3)? else {
                return Ok(None);
            };
            let mut rows = conn
                .query(
                    "SELECT new.output_name, i.version
                   FROM artifacts new JOIN artifacts old
                     ON new.job_id = old.job_id AND new.output_name = old.output_name
                   JOIN job_artifact_inputs i
                     ON i.job_id = ?4 AND i.producer_job_id = new.job_id AND i.output_name = new.output_name
                  WHERE new.id = ?1 AND old.id = ?2 AND new.job_id = ?3
                    AND new.version > old.version",
                    params![id, previous, builder, reviewer.as_str()],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            let name = row.text(0)?;
            let previous_version = row.i64(1)?;
            (
                format!("`{name}` revision {version}"),
                Some((name, previous_version, version)),
            )
        }
        Revision::Head(_) | Revision::ResubmittedHead(_) => return Ok(None),
    };

    let rounds = settle_conn(conn, Some(builder), &reviewer, Wake::Wake).await?;
    if matches!(
        rounds,
        Rounds::Started { .. } | Rounds::UnboundedStarted { .. } | Rounds::Joined
    ) {
        if let Some((name, previous_version, version)) =
            artifact.filter(|(_, held, version)| *held < i64::from(*version))
        {
            super::artifact_revisions::advance_record_conn(
                conn,
                &reviewer,
                builder,
                &name,
                previous_version,
                i64::from(version),
            )
            .await?;
        }
    }
    match rounds {
        Rounds::Started { round, .. } | Rounds::UnboundedStarted { round } => {
            let content = format!(
                "The builder revised {target} after your {prior}. Review it in round {round}."
            );
            crate::messages::delivery::insert_system_direct_push_once_conn(
                conn,
                &reviewer,
                None,
                &content,
                crate::messages::queued::DeliveryUrgency::Queue,
                &format!("review-revision:{reviewer}:{round}"),
            )
            .await?;
            Ok(Some(reviewer))
        }
        Rounds::Stopped { now: true, .. } => Ok(Some(reviewer)),
        _ => Ok(None),
    }
}

pub(crate) fn notify_revision(orch: &crate::orchestrator::Orchestrator, reviewer: Option<String>) {
    if let Some(reviewer) = reviewer {
        orch.pr().merge_inputs_changed(orch, &reviewer);
        orch.notifier.emit_change("messages");
        orch.notifier.emit_change("attention_pushes");
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            if let Err(error) = crate::messages::delivery::nudge_job_for_urgency(
                &orch,
                &reviewer,
                crate::messages::queued::DeliveryUrgency::Queue,
            ) {
                log::warn!("Review revision wake for {reviewer} failed: {error}");
            }
        });
    }
}

async fn ask_for_round(
    conn: &TrackedConnection,
    job_id: &str,
    node: &Node,
    planned: Wake,
) -> DbResult<Rounds> {
    if !planned.wakes_idle()
        || !node.has_run
        || (node.produces_verdict && node.anchored_round.is_none())
    {
        return Ok(Rounds::Untouched);
    }
    if node.stopped {
        return Ok(Rounds::Stopped {
            rounds: node.rounds_run,
            now: false,
        });
    }
    let pending_round = if node.produces_verdict {
        node.anchored_round
            .is_some_and(|round| round < node.rounds_run)
    } else {
        round_already_asked(conn, job_id).await?
    };
    if pending_round || (node.produces_verdict && node.running && !node.anchored_verdict) {
        return Ok(Rounds::Joined);
    }
    let allowed = node.bound.map(|bound| node.rounds_allowed.unwrap_or(bound));
    let now = chrono::Utc::now().timestamp();
    if allowed.is_none_or(|allowed| node.rounds_run < allowed) {
        let round = node.rounds_run + 1;
        conn.execute(
            "UPDATE jobs SET rounds_run = ?1, updated_at = ?2 WHERE id = ?3",
            params![round, now, job_id],
        )
        .await?;
        return Ok(match allowed {
            Some(of) => Rounds::Started { round, of },
            None => Rounds::UnboundedStarted { round },
        });
    }
    conn.execute(
        "UPDATE jobs SET rounds_run = ?1, rounds_stopped_at = ?2, updated_at = ?2 WHERE id = ?3",
        params![node.rounds_run, now, job_id],
    )
    .await?;
    if let Some(execution_id) = node.execution_id.as_deref() {
        cairn_workflow::transitions::outcome::recompute_execution_status_conn(conn, execution_id)
            .await?;
    }
    let text = stop_notice(conn, job_id, node.rounds_run).await?;
    crate::messages::delivery::insert_system_direct_push_once_conn(
        conn,
        job_id,
        None,
        &text,
        crate::messages::queued::DeliveryUrgency::Steer,
        &stop_notice_key(job_id, node.rounds_run),
    )
    .await?;
    Ok(Rounds::Stopped {
        rounds: node.rounds_run,
        now: true,
    })
}

fn stop_notice_key(job_id: &str, rounds: i64) -> String {
    format!("{STOP_NOTICE_KEY_PREFIX}{job_id}:{rounds}")
}

const STOP_NOTICE_KEY_PREFIX: &str = "review-rounds-stop:";

async fn round_already_asked(conn: &TrackedConnection, job_id: &str) -> DbResult<bool> {
    let notice = format!(
        "{}%",
        crate::messages::delivery::system_direct_once_push_key(STOP_NOTICE_KEY_PREFIX)
    );
    let mut rows = conn
        .query(
            "SELECT 1 FROM attention_pushes
              WHERE recipient = ?1 AND key LIKE 'direct:%' AND key NOT LIKE ?2
                AND delivered_event_id IS NULL AND retired_at IS NULL
                AND wake != 'passive'
              LIMIT 1",
            params![job_id, notice.as_str()],
        )
        .await?;
    Ok(rows.next().await?.is_some())
}

async fn grant_round(conn: &TrackedConnection, job_id: &str, node: &Node) -> DbResult<Rounds> {
    let round = node.rounds_run + 1;
    conn.execute(
        "UPDATE jobs SET rounds_stopped_at = NULL, rounds_run = ?1, rounds_allowed = ?1,
                         rounds_granted = rounds_granted + 1, updated_at = ?2
          WHERE id = ?3",
        params![round, chrono::Utc::now().timestamp(), job_id],
    )
    .await?;
    Ok(Rounds::Granted { round })
}

async fn stop_notice(conn: &TrackedConnection, job_id: &str, rounds: i64) -> DbResult<String> {
    let own = cairn_db::lineage::home_uri_for_job_conn(conn, job_id)
        .await?
        .unwrap_or_else(|| "your node".to_string());
    let builder =
        match single_text(conn, "SELECT parent_job_id FROM jobs WHERE id = ?1", job_id).await? {
            Some(parent) => cairn_db::lineage::home_uri_for_job_conn(conn, &parent).await?,
            None => None,
        }
        .unwrap_or_else(|| "the builder".to_string());
    let filer = filer_address(conn, job_id).await?;
    Ok(format!(
        "Review has stopped: you have run {rounds} review rounds on this execution, which is \
         the `rounds` bound on your recipe node, so the builder's latest message (below, if it \
         has arrived) did not start another round. Do not review again. Instead:\n\n\
         1. Send {filer} one message saying that review stopped after {rounds} rounds, which of \
         your findings are still open, which the builder declined and its reason for each, and \
         that the filer can message you at {own} to start exactly one more round.\n\
         2. Tell the builder at {builder} that review has stopped and that the filer decides \
         whether it continues.\n\n\
         Until the filer answers, messages from the builder do not wake you."
    ))
}

async fn filer_address(conn: &TrackedConnection, job_id: &str) -> DbResult<String> {
    let mut rows = conn
        .query(
            "SELECT i.parent_job_id, p.key, i.number, parent.number
               FROM jobs j
               JOIN issues i ON i.id = j.issue_id
               JOIN projects p ON p.id = i.project_id
               LEFT JOIN issues parent ON parent.id = i.parent_issue_id
              WHERE j.id = ?1",
            params![job_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok("the issue's filer".to_string());
    };
    let (filer_job, project, number, parent_number) =
        (row.opt_text(0)?, row.text(1)?, row.i64(2)?, row.opt_i64(3)?);
    drop(rows);
    if let Some(filer_job) = filer_job {
        if let Some(uri) = cairn_db::lineage::home_uri_for_job_conn(conn, &filer_job).await? {
            return Ok(format!("the issue's filer at {uri}"));
        }
    }
    if let Some(parent_number) = parent_number {
        return Ok(format!(
            "the issue's filer through its parent issue at {}/messages",
            cairn_uri::build_issue_uri(&project, parent_number as i32)
        ));
    }
    Ok(format!(
        "the issue's filer, the operator, as a comment on {}",
        cairn_uri::build_issue_uri(&project, number as i32)
    ))
}

async fn single_text(conn: &TrackedConnection, sql: &str, arg: &str) -> DbResult<Option<String>> {
    let mut rows = conn.query(sql, params![arg]).await?;
    match rows.next().await? {
        Some(row) => row.opt_text(0),
        None => Ok(None),
    }
}

#[cfg(feature = "test-utils")]
pub async fn settle_conn_for_test(
    conn: &TrackedConnection,
    sender_job_id: Option<&str>,
    recipient_job_id: &str,
    planned: Wake,
) -> DbResult<Rounds> {
    settle_conn(conn, sender_job_id, recipient_job_id, planned).await
}

#[cfg(feature = "test-utils")]
pub async fn ask_for_round_for_test(
    conn: &TrackedConnection,
    job_id: &str,
    node: &Node,
    planned: Wake,
) -> DbResult<Rounds> {
    ask_for_round(conn, job_id, node, planned).await
}
