//! Recording, at delivery, the provider position each operator message could
//! later be rewound to (`cairn_models::interface::rewind`).
//!
//! A checkpoint is bound to the operator deliveries a Cairn turn carried, right
//! after that turn's input reached the provider, through the ledger's
//! revision-checked setter. It is evidence for a later replacement, never a
//! requirement: a delivery left without one is replaced cold, so every
//! failure here is logged and the delivery itself goes on.
//!
//! - Codex: the `turn/start` that carried the input names the provider turn a
//!   revert drops first; the live control reports it with the thread's history
//!   mode and the app-server's own release ([`DeliveryReceipt`]).
//! - Claude: the conversation resumes at the last top-level assistant event
//!   recorded in the same provider conversation before the delivered event.
//!   Its release is the one the run that emitted it reported in its
//!   `system:init`, which is the binary that wrote that part of the
//!   conversation, whatever has been installed since.

use std::sync::Arc;

use cairn_db::storage::{DbResult, TrackedConnection};
use cairn_db::turso::params;
use cairn_models::interface::rewind::{
    DeliveryReceipt, ProviderCheckpoint, ProviderPin, RewindProvider,
};

use crate::storage::{LocalDb, RowExt};

/// Bind the checkpoint for the input `run_id` just delivered to every
/// operator delivery that input carried and that has none yet: `turn_id`'s
/// on a live process, or, at a launch's opening turn (`None`), the new run's,
/// which carries no other turn yet. `receipt` is what the live control
/// reported about the delivery (`SessionControl::delivery_receipt`), read
/// right after it.
pub(crate) fn bind_delivered_turn(
    db: &Arc<LocalDb>,
    run_id: &str,
    turn_id: Option<&str>,
    receipt: Option<DeliveryReceipt>,
) {
    let db = db.clone();
    let (run, turn) = (run_id.to_string(), turn_id.map(str::to_string));
    let bound = crate::storage::run_db_blocking(move || async move {
        db.write(|conn| {
            let (run, turn, receipt) = (run.clone(), turn.clone(), receipt.clone());
            Box::pin(async move { bind_conn(conn, &run, turn.as_deref(), receipt).await })
        })
        .await
        .map_err(|error| error.to_string())
    });
    match bound {
        Ok(0) => {}
        Ok(count) => log::debug!(
            "bound a rewind checkpoint to {count} operator deliveries of turn {turn_id:?} (run {run_id})"
        ),
        Err(error) => log::warn!(
            "rewind checkpoint for turn {turn_id:?} (run {run_id}) not recorded; its messages will be replaced cold: {error}"
        ),
    }
}

/// The delivery that opened the turn's input, with the session it rode in.
struct Opening {
    id: String,
    revision: i64,
    event_id: String,
    item_ordinal: i64,
    backend: String,
    backend_id: Option<String>,
    job_id: Option<String>,
}

/// Only the turn's first operator delivery, as the opening item of its event,
/// can sit at the boundary a checkpoint describes: everything after it in the
/// turn (a later bundle item, a steer) follows input the rewind would also
/// drop, so it is left without one and replaced cold.
async fn bind_conn(
    conn: &TrackedConnection,
    run_id: &str,
    turn_id: Option<&str>,
    receipt: Option<DeliveryReceipt>,
) -> DbResult<usize> {
    let mut rows = conn
        .query(
            "SELECT d.id, d.current_revision, d.event_id, d.item_ordinal,
                    s.backend, s.backend_id, s.job_id
             FROM operator_deliveries d JOIN sessions s ON s.id = d.session_id
             WHERE d.run_id = ?1 AND (?2 IS NULL OR d.turn_id = ?2)
             ORDER BY d.delivery_order, d.item_ordinal
             LIMIT 1",
            params![run_id, turn_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(0);
    };
    let first = Opening {
        id: row.text(0)?,
        revision: row.i64(1)?,
        event_id: row.text(2)?,
        item_ordinal: row.i64(3)?,
        backend: row.text(4)?,
        backend_id: row.opt_text(5)?,
        job_id: row.opt_text(6)?,
    };
    drop(rows);
    if first.item_ordinal != 0 {
        return Ok(0);
    }
    let checkpoint = match RewindProvider::from_backend_key(&first.backend) {
        RewindProvider::Codex => {
            receipt
                .and_then(ProviderCheckpoint::from_receipt)
                .filter(|checkpoint| {
                    first
                        .backend_id
                        .as_deref()
                        .is_none_or(|bound| bound == checkpoint.conversation_id())
                })
        }
        RewindProvider::Claude => match (&first.job_id, &first.backend_id) {
            (Some(job_id), Some(conversation)) => {
                claude_checkpoint(conn, job_id, conversation, &first.event_id).await?
            }
            _ => None,
        },
        RewindProvider::Antigravity | RewindProvider::Other => None,
    };
    let Some(checkpoint) = checkpoint else {
        return Ok(0);
    };
    let bound = cairn_db::operator_deliveries::set_provider_checkpoint_conn(
        conn,
        &first.id,
        first.revision,
        &checkpoint,
    )
    .await?;
    Ok(usize::from(bound))
}

/// The Claude checkpoint for a message delivered as `event_id`: the last
/// top-level assistant event before it in the same provider conversation (the
/// job's sessions bound to `conversation`), when that event kept its uuid and
/// its run reported its release. An older event never stands in for a last
/// one without a uuid: resuming there would drop context the message followed.
///
/// "Before" is the job history reader's canonical order
/// (`cairn_db::storage::events::job_history`): runs by creation then rowid,
/// and events within a run by creation then rowid. Neither timestamps alone
/// (which tie) nor a run's local sequence (which restarts per run) order a
/// conversation that spans rotated sessions.
async fn claude_checkpoint(
    conn: &TrackedConnection,
    job_id: &str,
    conversation: &str,
    event_id: &str,
) -> DbResult<Option<ProviderCheckpoint>> {
    let mut rows = conn
        .query(
            "SELECT e.run_id, e.data
             FROM events e
             JOIN runs r ON r.id = e.run_id
             JOIN sessions s ON s.id = e.session_id
             JOIN events d ON d.id = ?3
             JOIN runs dr ON dr.id = d.run_id
             WHERE s.job_id = ?1 AND s.backend_id = ?2
               AND e.event_type = 'assistant' AND e.parent_tool_use_id IS NULL
               AND (r.created_at < dr.created_at
                    OR (r.created_at = dr.created_at AND r.rowid < dr.rowid)
                    OR (r.id = dr.id
                        AND (e.created_at < d.created_at
                             OR (e.created_at = d.created_at AND e.rowid < d.rowid))))
             ORDER BY r.created_at DESC, r.rowid DESC, e.created_at DESC, e.rowid DESC
             LIMIT 1",
            params![job_id, conversation, event_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let (anchor_run, data) = (row.text(0)?, row.text(1)?);
    drop(rows);
    let Some(anchor) = serde_json::from_str::<crate::agent_process::stream::TranscriptEvent>(&data)
        .ok()
        .and_then(|event| event.claude_assistant_anchor().map(str::to_string))
    else {
        return Ok(None);
    };
    let Some(version) = claude_run_release(conn, &anchor_run).await? else {
        return Ok(None);
    };
    Ok(Some(ProviderCheckpoint::Claude {
        pin: ProviderPin::new(version, cairn_models::managed::claude::CLAUDE_INTEGRATION),
        conversation_id: conversation.to_string(),
        retained_assistant_uuid: anchor,
    }))
}

/// The release a Claude run's process reported in its `system:init`.
async fn claude_run_release(conn: &TrackedConnection, run_id: &str) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT data FROM events
             WHERE run_id = ?1 AND event_type = 'system:init'
             ORDER BY created_at DESC, rowid DESC
             LIMIT 1",
            params![run_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let data = row.text(0)?;
    drop(rows);
    Ok(serde_json::from_str::<serde_json::Value>(&data)
        .ok()
        .and_then(|data| {
            data.pointer("/raw/claude_code_version")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string)
        }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_models::interface::rewind::CodexHistoryMode;

    const JOB: &str =
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
         INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('i','p',1,'I','active',1,1);
         INSERT INTO jobs(id,project_id,issue_id,status,node_name,uri_segment,current_session_id,model,created_at,updated_at)
           VALUES('j','p','i','running','builder','builder','sess-2','opus',1,1);";

    /// A Claude conversation `S` spanning two Cairn sessions (a rotation),
    /// delivered as `e-d` in the second. The retained assistant event `a1`
    /// is in the earlier run but timestamped after `e-d`, and an assistant
    /// event after `e-d` ties its timestamp: only the canonical order picks
    /// `a1`.
    async fn claude_conversation(name: &str) -> LocalDb {
        let db = crate::storage::migrated_test_db(name).await;
        db.execute_script(format!(
            "{JOB}
             INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('sess-1','j','claude','S','closed',1,1,1),('sess-2','j','claude','S','open',2,2,2);
             INSERT INTO runs(id,job_id,session_id,status,started_at,start_mode,created_at,updated_at)
               VALUES('run-1','j','sess-1','exited',1,'fresh',1,1),('run-2','j','sess-2','running',2,'resume',2,2);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,ended_at,updated_at) VALUES
               ('turn-1','sess-1','run-1','j',1,'complete','initial',1,2,2),
               ('turn-2','sess-2','run-2','j',1,'running','follow_up',3,NULL,3);
             INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at) VALUES
               ('init-1','run-1','sess-1','turn-1',1,10,'system:init','{{\"raw\":{{\"claude_code_version\":\"2.1.337\"}}}}',NULL,10),
               ('a1','run-1','sess-1','turn-1',2,50,'assistant','{{\"eventType\":\"assistant\",\"isError\":false,\"raw\":{{\"uuid\":\"anchor-a\"}}}}',NULL,50),
               ('sub','run-1','sess-1','turn-1',3,51,'assistant','{{\"eventType\":\"assistant\",\"isError\":false,\"parentToolUseId\":\"toolu\",\"raw\":{{\"uuid\":\"subagent\"}}}}','toolu',51),
               ('init-2','run-2','sess-2','turn-2',1,20,'system:init','{{\"raw\":{{\"claude_code_version\":\"2.1.999\"}}}}',NULL,20),
               ('e-d','run-2','sess-2','turn-2',2,20,'user','{{\"eventType\":\"user\",\"isError\":false}}',NULL,20),
               ('after','run-2','sess-2','turn-2',3,20,'assistant','{{\"eventType\":\"assistant\",\"isError\":false,\"raw\":{{\"uuid\":\"after-delivery\"}}}}',NULL,20);
             INSERT INTO operator_deliveries(id,job_id,source_payload,author_provenance,event_id,item_ordinal,run_id,session_id,turn_id,delivery_order,created_at) VALUES
               ('d-0','j','{{}}','{{}}','e-d',0,'run-2','sess-2','turn-2',1,20),
               ('d-1','j','{{}}','{{}}','e-d',1,'run-2','sess-2','turn-2',2,20);"
        ))
        .await
        .unwrap();
        db
    }

    async fn bind(
        db: &LocalDb,
        run_id: &str,
        turn_id: Option<&str>,
        receipt: Option<DeliveryReceipt>,
    ) -> usize {
        let (run, turn) = (run_id.to_string(), turn_id.map(str::to_string));
        db.write(|conn| {
            let (run, turn, receipt) = (run.clone(), turn.clone(), receipt.clone());
            Box::pin(async move { bind_conn(conn, &run, turn.as_deref(), receipt).await })
        })
        .await
        .unwrap()
    }

    async fn checkpoint(db: &LocalDb, delivery: &str) -> Option<ProviderCheckpoint> {
        db.query_opt(
            "SELECT provider_checkpoint FROM operator_deliveries WHERE id = ?1",
            (delivery.to_string(),),
            |row| row.opt_text(0),
        )
        .await
        .unwrap()
        .flatten()
        .map(|json| serde_json::from_str(&json).unwrap())
    }

    #[tokio::test]
    async fn the_claude_anchor_is_the_last_top_level_reply_before_delivery_in_canonical_order() {
        let db = claude_conversation("claude_anchor_canonical").await;
        assert_eq!(bind(&db, "run-2", Some("turn-2"), None).await, 1);
        assert_eq!(
            checkpoint(&db, "d-0").await,
            Some(ProviderCheckpoint::Claude {
                // The release of the run that wrote the anchor, not the
                // delivering run's.
                pin: ProviderPin::new("2.1.337", cairn_models::managed::claude::CLAUDE_INTEGRATION),
                conversation_id: "S".to_string(),
                retained_assistant_uuid: "anchor-a".to_string(),
            })
        );
        // The bundle's later item follows input a rewind would also drop.
        assert_eq!(checkpoint(&db, "d-1").await, None);
        // A launch's opening turn binds the same way by run alone.
        db.execute(
            "UPDATE operator_deliveries SET provider_checkpoint = NULL WHERE id = 'd-0'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(bind(&db, "run-2", None, None).await, 1);
    }

    #[tokio::test]
    async fn a_last_reply_without_its_uuid_leaves_the_delivery_cold() {
        let db = claude_conversation("claude_anchor_legacy").await;
        db.execute_script(
            "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at)
               VALUES('legacy','run-1','sess-1','turn-1',4,52,'assistant','{\"eventType\":\"assistant\",\"isError\":false}',NULL,52);",
        )
        .await
        .unwrap();
        assert_eq!(bind(&db, "run-2", Some("turn-2"), None).await, 0);
        assert_eq!(checkpoint(&db, "d-0").await, None);
    }

    #[tokio::test]
    async fn a_turn_whose_first_operator_item_is_not_its_opening_binds_nothing() {
        let db = claude_conversation("claude_anchor_bundle").await;
        db.execute("DELETE FROM operator_deliveries WHERE id = 'd-0'", ())
            .await
            .unwrap();
        assert_eq!(bind(&db, "run-2", Some("turn-2"), None).await, 0);
        assert_eq!(checkpoint(&db, "d-1").await, None);
    }

    async fn codex_delivery(name: &str) -> LocalDb {
        let db = crate::storage::migrated_test_db(name).await;
        db.execute_script(format!(
            "{JOB}
             INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('sess-2','j','codex','thread-s','open',1,1,1);
             INSERT INTO runs(id,job_id,session_id,status,started_at,start_mode,created_at,updated_at)
               VALUES('run-2','j','sess-2','running',2,'resume',2,2);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,ended_at,updated_at)
               VALUES('turn-2','sess-2','run-2','j',1,'running','follow_up',3,NULL,3);
             INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at)
               VALUES('e-d','run-2','sess-2','turn-2',1,20,'user','{{}}',NULL,20);
             INSERT INTO operator_deliveries(id,job_id,source_payload,author_provenance,event_id,item_ordinal,run_id,session_id,turn_id,delivery_order,created_at)
               VALUES('d-0','j','{{}}','{{}}','e-d',0,'run-2','sess-2','turn-2',1,20);"
        ))
        .await
        .unwrap();
        db
    }

    fn receipt(thread_id: &str, pin: Option<ProviderPin>) -> DeliveryReceipt {
        DeliveryReceipt::Codex {
            thread_id: thread_id.to_string(),
            turn_id: "provider-turn-b".to_string(),
            history_mode: CodexHistoryMode::Paginated,
            pin,
        }
    }

    #[tokio::test]
    async fn a_codex_delivery_binds_the_receipt_of_its_own_thread() {
        let pin = ProviderPin::new("0.174.0", 1);
        let db = codex_delivery("codex_receipt").await;
        assert_eq!(bind(&db, "run-2", Some("turn-2"), None).await, 0);
        assert_eq!(
            bind(
                &db,
                "run-2",
                Some("turn-2"),
                Some(receipt("thread-s", None))
            )
            .await,
            0,
            "a server that named no release records nothing"
        );
        assert_eq!(
            bind(
                &db,
                "run-2",
                Some("turn-2"),
                Some(receipt("thread-other", Some(pin.clone())))
            )
            .await,
            0,
            "a receipt for another thread is not this session's"
        );
        assert_eq!(checkpoint(&db, "d-0").await, None);
        assert_eq!(
            bind(
                &db,
                "run-2",
                Some("turn-2"),
                Some(receipt("thread-s", Some(pin.clone())))
            )
            .await,
            1
        );
        assert_eq!(
            checkpoint(&db, "d-0").await,
            Some(ProviderCheckpoint::Codex {
                pin,
                thread_id: "thread-s".to_string(),
                delivered_turn_id: "provider-turn-b".to_string(),
                history_mode: CodexHistoryMode::Paginated,
            })
        );
    }
}
