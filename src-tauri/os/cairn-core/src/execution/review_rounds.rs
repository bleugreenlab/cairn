//! The stopping rule for a recipe agent node with a `rounds` bound: the `build`
//! recipe's reviewer (cairn/9070).
//!
//! The reviewer is one job per execution, woken by each message the builder
//! sends it. Nothing in the loop ends it, and over 60 planned issues one ran 84
//! rounds and 175M tokens. The bound is the node's `rounds` (its
//! `AgentNodeConfig`, frozen into the execution's snapshot), and it is enforced
//! here, where a direct message's wake is decided, so it holds whatever the
//! node's prompt says.
//!
//! ## Rounds
//!
//! A round is a turn another agent of the node's execution starts by messaging
//! it; the node's first turn is round 1. A message from inside the execution
//! asks for the next round, and one that arrives while an earlier request still
//! waits to be delivered joins that round. `jobs.rounds_run` counts the rounds
//! started (absent means only the first), and `jobs.rounds_allowed` is how many
//! may start before the node stops (absent means the bound).
//!
//! ## Stopping
//!
//! Review stops in one of two ways, and either sets `jobs.rounds_stopped_at`:
//!
//! - **The bound.** A message from inside the execution that would start a
//!   round past `rounds_allowed` does not wake the node; it rides along to the
//!   node's next turn. In the same transaction the node gets one system message
//!   ([`stop_notice`]) telling it to write its hand-off to the filer and to
//!   tell the builder, and that message wakes it.
//! - **The hand-off.** The node's own direct message to anyone outside its
//!   execution is its hand-off to the issue's filer. The reviewer sends one when
//!   the bound stops it, and when a round would only re-raise findings on
//!   unchanged code ("nothing new"), whatever the round number.
//!
//! While stopped, messages from inside the execution never wake the node, and
//! the sender's reply says so.
//!
//! ## Restarting
//!
//! A message to a stopped node from outside its execution (the filer, another
//! thread, the operator) is a request for one more round: it wakes the node as
//! usual, clears the stop, and allows exactly that round, so the next message
//! from inside the execution stops review again and the filer hears again.
//! `jobs.rounds_granted` counts these requests.
//!
//! Verdict producers count rounds even without a bound. Only bounded nodes
//! stop or restart under the stopping rule.

use crate::orchestrator::attention_push::Wake;
use cairn_core_base::storage::{DbResult, RowExt, TrackedConnection};
use cairn_db::turso::params;

/// What the rounds rule made of one recipient's copy of a direct message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Rounds {
    /// Neither side is a bounded node, or the message neither asks for a round
    /// nor ends one.
    Untouched,
    /// The message starts round `round` of the `of` the node may run.
    Started { round: i64, of: i64 },
    /// The message starts a round on a verdict producer without a bound.
    UnboundedStarted { round: i64 },
    /// The message joins a round an earlier message already asked for.
    Joined,
    /// Review has stopped after `rounds` rounds, so the message did not wake
    /// the node. `now` is true when this message is the one that stopped it.
    Stopped { rounds: i64, now: bool },
    /// A message from outside the execution restarted a stopped review for one
    /// more round, `round`.
    Granted { round: i64 },
    /// The bounded node's own message to its filer: its hand-off, which stops
    /// review until the filer answers.
    HandedOff,
}

impl Rounds {
    /// What the sender is told about it, beside what became of the wake.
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

    /// The wake this outcome leaves the recipient's copy with.
    pub(crate) fn wake(&self, planned: Wake) -> Wake {
        match self {
            Rounds::Stopped { .. } => Wake::Passive,
            _ => planned,
        }
    }
}

/// A job's place in the rounds rule.
struct Node {
    execution_id: Option<String>,
    /// The node's `rounds` bound, when it has one.
    bound: Option<i64>,
    produces_verdict: bool,
    rounds_run: i64,
    rounds_allowed: Option<i64>,
    stopped: bool,
    has_run: bool,
    anchored_round: Option<i64>,
}

async fn node(conn: &TrackedConnection, job_id: &str) -> DbResult<Option<Node>> {
    let mut rows = conn
        .query(
            "SELECT j.execution_id, j.recipe_node_id, e.snapshot, j.rounds_run, j.rounds_allowed,
                    j.rounds_stopped_at IS NOT NULL,
                    EXISTS (SELECT 1 FROM turns t WHERE t.job_id = j.id),
                    j.review_anchor_round
               FROM jobs j LEFT JOIN executions e ON e.id = j.execution_id
              WHERE j.id = ?1",
            params![job_id],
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
    }))
}

pub(crate) use cairn_workflow::output_schemas::REVIEW_VERDICT_PRESET as VERDICT_TYPE;

/// Use the same terminal contract that supplies the launch prompt and write schema.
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

/// The `rounds` bound of node `node_id` in an execution snapshot. The text
/// check spares parsing the snapshot of every execution whose recipe bounds no
/// node.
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

/// Settle one recipient's copy of a direct message under the rounds rule,
/// inside the transaction that writes the message. `sender_job_id` is absent
/// for the operator and other callers with no job; `planned` is the wake the
/// recipient's mutes left.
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

    // The bounded node's own message to someone outside its execution.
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

/// A message from inside the execution: the next round, a round already asked
/// for, or the stop.
async fn ask_for_round(
    conn: &TrackedConnection,
    job_id: &str,
    node: &Node,
    planned: Wake,
) -> DbResult<Rounds> {
    // A message that wakes nothing asks for nothing, and one sent before the
    // node's first turn is read in round 1.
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
        // Direct system notices can wake a turn without asking for a round.
        // Only a request not yet anchored makes later messages join it.
        node.anchored_round
            .is_some_and(|round| round < node.rounds_run)
    } else {
        round_already_asked(conn, job_id).await?
    };
    if pending_round {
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

/// The idempotency key of the stop notice for `job_id` after `rounds` rounds.
fn stop_notice_key(job_id: &str, rounds: i64) -> String {
    format!("{STOP_NOTICE_KEY_PREFIX}{job_id}:{rounds}")
}

const STOP_NOTICE_KEY_PREFIX: &str = "review-rounds-stop:";

/// Whether a waking direct message to the node still waits to be delivered:
/// the turn it starts is the round a later message would ask for. A stop
/// notice still waiting is not one; it starts the hand-off, not a round.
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

/// A message from outside the execution to a stopped node: one more round.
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

/// The system message that tells a node its rounds are spent: what happened,
/// the one message it owes the filer and what goes in it, and what it owes the
/// builder.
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

/// Where the issue's filer reads a direct message: the node or thread that
/// filed it, else its parent issue, else the operator through the issue itself.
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

    /// One `build` execution: a builder, its reviewer bounded at six rounds,
    /// and the thread that filed the issue. The reviewer has taken its first
    /// turn, so round 1 is under way.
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

    /// The system messages the reviewer has been sent, oldest first.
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

    /// Run the builder through the reviewer's six rounds.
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

        // A further builder message rides along too, and nobody is told twice.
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

        // The reviewer's hand-off to its filer changes nothing already stopped.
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

        // The builder's reply to round 7 stops review again, and the reviewer
        // owes the filer a second hand-off.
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

        // So does the operator, who has no job.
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

        // Round 2 only re-raised round 1's findings: the reviewer hands off.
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

    /// Round two reaches the builder resting Idle between turns as a wake
    /// for that same job: the builder's revision starts the round, and the
    /// reviewer's findings and verdict in it go back to the builder's own job
    /// without stopping review or creating a job.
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
    async fn a_review_within_its_bound_behaves_as_today() {
        let db = execution("review-rounds-within.db").await;

        // The reviewer's findings to its builder, and anything to an unbounded
        // node, are untouched.
        assert_eq!(
            send(&db, Some("review"), "builder", Wake::Wake).await,
            Rounds::Untouched
        );
        assert_eq!(
            send(&db, Some("filer"), "builder", Wake::Wake).await,
            Rounds::Untouched
        );
        // A passive message asks for no round; neither does the filer's message
        // to a review that has not stopped.
        assert_eq!(
            send(&db, Some("builder"), "review", Wake::Passive).await,
            Rounds::Untouched
        );
        assert_eq!(
            send(&db, Some("filer"), "review", Wake::Wake).await,
            Rounds::Untouched
        );

        // A builder message while an earlier one still waits joins its round.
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

        // Before its first turn, a message is read in round 1.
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
