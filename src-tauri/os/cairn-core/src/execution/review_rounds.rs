use crate::orchestrator::attention_push::Wake;
use cairn_core_base::storage::{DbResult, RowExt, TrackedConnection};
use cairn_db::turso::params;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Rounds {
    Untouched,
    Started { round: i64, of: i64 },
    UnboundedStarted { round: i64 },
    Joined,
    Stopped { rounds: i64, now: bool },
    Granted { round: i64 },
    HandedOff,
}

impl Rounds {
    pub(crate) fn sender_note(&self) -> Option<String> {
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

    pub(crate) fn wake(&self, planned: Wake) -> Wake {
        match self {
            Rounds::Stopped { .. } => Wake::Passive,
            _ => planned,
        }
    }
}

struct Node {
    execution_id: Option<String>,
    bound: Option<i64>,
    produces_verdict: bool,
    rounds_run: i64,
    rounds_allowed: Option<i64>,
    stopped: bool,
    has_run: bool,
    anchored_round: Option<i64>,
    running: bool,
    anchored_verdict: bool,
}

async fn node(conn: &TrackedConnection, job_id: &str) -> DbResult<Option<Node>> {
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
                    r.review_anchor_artifact_id, v.data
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
        || !super::review_verdict_delivery::changes_requested(&row.text(4)?)?
    {
        return Ok(None);
    }

    let (target, artifact) = match revision {
        Revision::Head(head)
            if row.opt_text(3)?.is_none()
                && row.opt_text(2)?.is_some_and(|anchor| anchor != head) =>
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
        Revision::Head(_) => return Ok(None),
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
                "The builder revised {target} after your findings. Review it in round {round}."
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

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::storage::LocalDb;

    async fn execution(name: &str) -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db(name).await;
        let snapshot = serde_json::json!({
            "recipe": { "nodes": [
                { "id": "builder-node", "agentConfig": { "agentConfigId": "build" } },
                { "id": "review-node",
                  "agentConfig": { "agentConfigId": "pr-review", "rounds": 6 } }
            ] }
        });
        db.execute_script(format!(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','default','P','proj','/tmp/p',1,1);
             INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at)
               VALUES('thread','p','topic','active','none',1,1);
             INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,created_at,updated_at)
               VALUES('filer','thread','p','running','thread',1,1);
             INSERT INTO issues(id,project_id,number,title,status,parent_thread_id,parent_job_id,created_at,updated_at)
               VALUES('i','p',7,'I','active','thread','filer',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,snapshot)
               VALUES('e','build','i','p','running',1,1,'{snapshot}');
             INSERT INTO jobs(id,execution_id,recipe_node_id,issue_id,project_id,node_name,uri_segment,status,created_at,updated_at)
               VALUES('builder','e','builder-node','i','p','Builder','builder','idle',1,1);
             INSERT INTO jobs(id,execution_id,recipe_node_id,parent_job_id,issue_id,project_id,node_name,uri_segment,status,created_at,updated_at)
               VALUES('review','e','review-node','builder','i','p','Review','review','idle',2,2);
             INSERT INTO turns(id,session_id,job_id,sequence,state,created_at,updated_at)
               VALUES('t1','s1','review',1,'completed',2,2);"
        ))
        .await
        .unwrap();
        db
    }

    async fn send(db: &LocalDb, from: Option<&str>, to: &str, wake: Wake) -> Rounds {
        let (from, to) = (from.map(str::to_string), to.to_string());
        db.write(|conn| {
            let (from, to) = (from.clone(), to.clone());
            Box::pin(async move { settle_conn(conn, from.as_deref(), &to, wake).await })
        })
        .await
        .unwrap()
    }

    async fn notices(db: &LocalDb) -> Vec<String> {
        db.query_all(
            "SELECT m.content FROM messages m
               JOIN message_recipients mr ON mr.message_id = m.id
              WHERE mr.recipient_job_id = 'review' AND m.sender_name = 'system'
              ORDER BY m.created_at, m.rowid",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
    }

    async fn state(db: &LocalDb) -> (Option<i64>, Option<i64>, i64, bool) {
        db.query_one(
            "SELECT rounds_run, rounds_allowed, rounds_granted, rounds_stopped_at IS NOT NULL
               FROM jobs WHERE id = 'review'",
            (),
            |row| {
                Ok((
                    row.opt_i64(0)?,
                    row.opt_i64(1)?,
                    row.i64(2)?,
                    row.i64(3)? != 0,
                ))
            },
        )
        .await
        .unwrap()
    }

    async fn spend_six_rounds(db: &LocalDb) {
        for round in 2..=6 {
            assert_eq!(
                send(db, Some("builder"), "review", Wake::Wake).await,
                Rounds::Started { round, of: 6 }
            );
        }
    }

    #[tokio::test]
    async fn a_seventh_round_is_not_started_and_the_reviewer_is_told_to_hand_off_once() {
        let db = execution("review-rounds-seventh.db").await;
        spend_six_rounds(&db).await;
        assert!(notices(&db).await.is_empty());

        let seventh = send(&db, Some("builder"), "review", Wake::Wake).await;
        assert_eq!(
            seventh,
            Rounds::Stopped {
                rounds: 6,
                now: true
            }
        );
        assert_eq!(
            seventh.wake(Wake::Wake),
            Wake::Passive,
            "it must not wake the reviewer"
        );
        assert!(seventh
            .sender_note()
            .unwrap()
            .contains("Review has stopped"));
        assert_eq!(state(&db).await, (Some(6), None, 0, true));

        let told = notices(&db).await;
        assert_eq!(told.len(), 1, "{told:?}");
        assert!(told[0].contains("6 review rounds"), "{}", told[0]);
        assert!(told[0].contains("Do not review again"), "{}", told[0]);
        assert!(
            told[0].contains("topic"),
            "names the filer's thread: {}",
            told[0]
        );

        let eighth = send(&db, Some("builder"), "review", Wake::Wake).await;
        assert_eq!(
            eighth,
            Rounds::Stopped {
                rounds: 6,
                now: false
            }
        );
        assert_eq!(eighth.wake(Wake::Wake), Wake::Passive);
        assert_eq!(notices(&db).await.len(), 1);

        assert_eq!(
            send(&db, Some("review"), "filer", Wake::Wake).await,
            Rounds::HandedOff
        );
        assert_eq!(state(&db).await, (Some(6), None, 0, true));
    }

    #[tokio::test]
    async fn a_filers_request_starts_exactly_one_more_round() {
        let db = execution("review-rounds-grant.db").await;
        spend_six_rounds(&db).await;
        send(&db, Some("builder"), "review", Wake::Wake).await;

        let granted = send(&db, Some("filer"), "review", Wake::Wake).await;
        assert_eq!(granted, Rounds::Granted { round: 7 });
        assert_eq!(
            granted.wake(Wake::Wake),
            Wake::Wake,
            "the filer's message wakes it"
        );
        assert_eq!(state(&db).await, (Some(7), Some(7), 1, false));

        assert_eq!(
            send(&db, Some("builder"), "review", Wake::Wake).await,
            Rounds::Stopped {
                rounds: 7,
                now: true
            }
        );
        let told = notices(&db).await;
        assert_eq!(told.len(), 2, "{told:?}");
        assert!(told[1].contains("7 review rounds"), "{}", told[1]);

        assert_eq!(
            send(&db, None, "review", Wake::Wake).await,
            Rounds::Granted { round: 8 }
        );
        assert_eq!(state(&db).await, (Some(8), Some(8), 2, false));
    }

    #[tokio::test]
    async fn a_nothing_new_hand_off_ends_review_whatever_the_round() {
        let db = execution("review-rounds-nothing-new.db").await;
        assert_eq!(
            send(&db, Some("builder"), "review", Wake::Wake).await,
            Rounds::Started { round: 2, of: 6 }
        );

        let handed = send(&db, Some("review"), "filer", Wake::Wake).await;
        assert_eq!(handed, Rounds::HandedOff);
        assert!(handed.sender_note().unwrap().contains("review has stopped"));
        assert_eq!(state(&db).await, (Some(2), None, 0, true));

        let reply = send(&db, Some("builder"), "review", Wake::Wake).await;
        assert_eq!(
            reply,
            Rounds::Stopped {
                rounds: 2,
                now: false
            }
        );
        assert_eq!(reply.wake(Wake::Wake), Wake::Passive);
        assert!(
            notices(&db).await.is_empty(),
            "a hand-off is its own notice to the filer; the reviewer owes no other"
        );
    }

    async fn jobs(db: &LocalDb) -> Vec<(String, String)> {
        db.query_all("SELECT id, status FROM jobs ORDER BY id", (), |row| {
            Ok((row.text(0)?, row.text(1)?))
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn round_two_wakes_the_same_idle_builder() {
        let db = execution("review-rounds-idle-builder.db").await;
        db.execute_script(
            "UPDATE jobs SET branch = 'work' WHERE id IN ('builder', 'review');
             UPDATE jobs SET delivery_lifecycle = 1 WHERE id = 'builder';
             INSERT INTO turns(id,session_id,job_id,sequence,state,created_at,updated_at)
               VALUES('b1','sb','builder',1,'complete',1,1);",
        )
        .await
        .unwrap();
        let before = jobs(&db).await;

        assert_eq!(
            send(&db, Some("builder"), "review", Wake::Wake).await,
            Rounds::Started { round: 2, of: 6 }
        );
        let findings = send(&db, Some("review"), "builder", Wake::Wake).await;
        assert_eq!(findings, Rounds::Untouched);
        assert_eq!(
            findings.wake(Wake::Wake),
            Wake::Wake,
            "the findings wake the idle builder"
        );

        db.write(|conn| {
            Box::pin(async move {
                let verdict = crate::artifacts::writes::insert_next_artifact_version(
                    conn,
                    "review",
                    VERDICT_TYPE,
                    "verdict",
                    r#"{"verdict":"changes_requested","findings":[{"summary":"Gap","detail":"Fix it"}]}"#,
                    true,
                    Some("1234567890abcdef"),
                    Some("review"),
                )
                .await?;
                super::super::review_verdict_delivery::record_conn(conn, &verdict.artifact_id)
                    .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        let delivered = db
            .query_all(
                "SELECT mr.recipient_job_id, mr.wake, m.content FROM messages m
                   JOIN message_recipients mr ON mr.message_id = m.id
                  WHERE m.id LIKE 'review-verdict:%'",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
            )
            .await
            .unwrap();
        assert_eq!(delivered.len(), 1, "{delivered:?}");
        assert_eq!(
            (delivered[0].0.as_str(), delivered[0].1.as_str()),
            ("builder", "wake")
        );
        assert!(delivered[0].2.contains("round 2"), "{}", delivered[0].2);
        let pushes = db
            .query_all(
                "SELECT recipient, wake FROM attention_pushes
                  WHERE key LIKE 'direct:review-verdict:%'",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(pushes, vec![("builder".into(), "wake".into())]);

        assert_eq!(
            jobs(&db).await,
            before,
            "no job is created and the builder still rests Idle"
        );
        assert_eq!(state(&db).await, (Some(2), None, 0, false));
        assert!(notices(&db).await.is_empty());
    }

    #[tokio::test]
    async fn running_round_joins_only_until_its_verdict() {
        let db = execution("review-rounds-running-verdict.db").await;
        db.execute(
            "UPDATE jobs SET status = 'running', rounds_run = 1, rounds_allowed = 1,
                             review_anchor_round = 1 WHERE id = 'review'",
            (),
        )
        .await
        .unwrap();
        db.write(|conn| {
            Box::pin(async move {
                let mut reviewer = node(conn, "review").await?.unwrap();
                reviewer.produces_verdict = true;
                assert_eq!(
                    ask_for_round(conn, "review", &reviewer, Wake::Wake).await?,
                    Rounds::Joined
                );
                conn.execute(
                    "INSERT INTO artifacts (id, job_id, artifact_type, output_name, data, version,
                                        written_by_job_id, review_round, created_at, updated_at)
                 VALUES ('v1', 'review', ?1, 'verdict', '{}', 1, 'review', 1, 1, 1)",
                    params![VERDICT_TYPE],
                )
                .await?;
                let mut reviewer = node(conn, "review").await?.unwrap();
                reviewer.produces_verdict = true;
                assert_eq!(
                    ask_for_round(conn, "review", &reviewer, Wake::Wake).await?,
                    Rounds::Stopped {
                        rounds: 1,
                        now: true
                    },
                );
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_review_within_its_bound_behaves_as_today() {
        let db = execution("review-rounds-within.db").await;

        assert_eq!(
            send(&db, Some("review"), "builder", Wake::Wake).await,
            Rounds::Untouched
        );
        assert_eq!(
            send(&db, Some("filer"), "builder", Wake::Wake).await,
            Rounds::Untouched
        );
        assert_eq!(
            send(&db, Some("builder"), "review", Wake::Passive).await,
            Rounds::Untouched
        );
        assert_eq!(
            send(&db, Some("filer"), "review", Wake::Wake).await,
            Rounds::Untouched
        );

        let started = send(&db, Some("builder"), "review", Wake::Wake).await;
        assert_eq!(started, Rounds::Started { round: 2, of: 6 });
        assert_eq!(started.wake(Wake::Wake), Wake::Wake);
        db.execute(
            "INSERT INTO attention_pushes(id,recipient,content_ref,wake,boundary,key,created_at)
             VALUES('pending','review','ref','wake','event','direct:m1',3)",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            send(&db, Some("builder"), "review", Wake::Wake).await,
            Rounds::Joined
        );
        assert_eq!(state(&db).await, (Some(2), None, 0, false));
        assert!(notices(&db).await.is_empty());

        db.execute("DELETE FROM turns", ()).await.unwrap();
        db.execute("DELETE FROM attention_pushes", ())
            .await
            .unwrap();
        assert_eq!(
            send(&db, Some("builder"), "review", Wake::Wake).await,
            Rounds::Untouched
        );
    }
}
