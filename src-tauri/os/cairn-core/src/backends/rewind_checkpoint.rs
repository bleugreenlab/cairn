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
//!
//! Finding the checkpoint is a read of the job's history, so it runs on a
//! pooled read; the pooled write that follows only records it, through the
//! setter's compare-and-set, and holds no query.

use std::sync::Arc;

use cairn_db::storage::{DbResult, TrackedConnection};
use cairn_db::turso::params;
use cairn_models::interface::rewind::{
    DeliveryReceipt, ProviderCheckpoint, ProviderPin, RewindProvider,
};

use cairn_core_base::storage::{LocalDb, RowExt};

/// How many of the job's earlier runs one step of the Claude walk reads.
const RUN_PAGE: i64 = 32;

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
    let bound = cairn_core_base::storage::run_db_blocking(move || async move {
        bind_delivery(&db, &run, turn.as_deref(), receipt)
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

/// Resolve the checkpoint on a pooled read, then record it in a pooled write
/// that runs only the setter's update.
///
/// The two are separate transactions, so the delivery can change between
/// them. The setter is a compare-and-set on the revision the read saw and on
/// the delivery having no checkpoint (or this same one): a delivery replaced
/// meanwhile, or bound meanwhile to a different checkpoint, is left as it is,
/// and two binders that resolved the same checkpoint leave one binding.
async fn bind_delivery(
    db: &LocalDb,
    run_id: &str,
    turn_id: Option<&str>,
    receipt: Option<DeliveryReceipt>,
) -> DbResult<usize> {
    let (run, turn) = (run_id.to_string(), turn_id.map(str::to_string));
    let resolved = db
        .read(move |conn| {
            Box::pin(async move { resolve(conn, &run, turn.as_deref(), receipt).await })
        })
        .await?;
    let Some(binding) = resolved else {
        return Ok(0);
    };
    db.write(|conn| {
        let binding = binding.clone();
        Box::pin(async move { record(conn, &binding).await })
    })
    .await
}

/// A resolved checkpoint, keyed on the delivery revision it was resolved for.
#[derive(Clone)]
struct Binding {
    delivery_id: String,
    revision: i64,
    checkpoint: ProviderCheckpoint,
}

/// The whole of what the pooled write does.
async fn record(conn: &TrackedConnection, binding: &Binding) -> DbResult<usize> {
    let bound = cairn_db::operator_deliveries::set_provider_checkpoint_conn(
        conn,
        &binding.delivery_id,
        binding.revision,
        &binding.checkpoint,
    )
    .await?;
    Ok(usize::from(bound))
}

/// The delivery that opened the turn's input, with the session it rode in.
struct Opening {
    id: String,
    revision: i64,
    event_id: String,
    item_ordinal: i64,
    bound: bool,
    backend: String,
    backend_id: Option<String>,
    job_id: Option<String>,
}

/// Only the turn's first operator delivery, as the opening item of its event,
/// can sit at the boundary a checkpoint describes: everything after it in the
/// turn (a later bundle item, a steer) follows input the rewind would also
/// drop, so it is left without one and replaced cold. One that already has a
/// checkpoint needs no search.
async fn resolve(
    conn: &TrackedConnection,
    run_id: &str,
    turn_id: Option<&str>,
    receipt: Option<DeliveryReceipt>,
) -> DbResult<Option<Binding>> {
    let mut rows = conn
        .query(
            "SELECT d.id, d.current_revision, d.event_id, d.item_ordinal,
                    d.provider_checkpoint IS NOT NULL,
                    s.backend, s.backend_id, s.job_id
             FROM operator_deliveries d JOIN sessions s ON s.id = d.session_id
             WHERE d.run_id = ?1 AND (?2 IS NULL OR d.turn_id = ?2)
             ORDER BY d.delivery_order, d.item_ordinal
             LIMIT 1",
            params![run_id, turn_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let first = Opening {
        id: row.text(0)?,
        revision: row.i64(1)?,
        event_id: row.text(2)?,
        item_ordinal: row.i64(3)?,
        bound: row.i64(4)? != 0,
        backend: row.text(5)?,
        backend_id: row.opt_text(6)?,
        job_id: row.opt_text(7)?,
    };
    drop(rows);
    if first.item_ordinal != 0 || first.bound {
        return Ok(None);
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
    Ok(checkpoint.map(|checkpoint| Binding {
        delivery_id: first.id,
        revision: first.revision,
        checkpoint,
    }))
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
///
/// The search walks that order backwards and stops at the first hit: the
/// delivered run's events before the delivered one, then the job's earlier
/// runs newest first (the history reader's own run set), each probed for its
/// last top-level reply in the conversation. Each probe is a seek on
/// `idx_events_type_run` over one run, and the run walk a seek on
/// `idx_runs_job_id` over one job, so no step reads past the job.
async fn claude_checkpoint(
    conn: &TrackedConnection,
    job_id: &str,
    conversation: &str,
    event_id: &str,
) -> DbResult<Option<ProviderCheckpoint>> {
    let mut rows = conn
        .query(
            "SELECT e.run_id, e.created_at, e.rowid, r.created_at, r.rowid
             FROM events e JOIN runs r ON r.id = e.run_id
             WHERE e.id = ?1",
            params![event_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let delivered = (row.text(0)?, row.i64(1)?, row.i64(2)?);
    let mut run_key = (row.i64(3)?, row.i64(4)?);
    drop(rows);
    let mut found = last_reply_in_run(
        conn,
        &delivered.0,
        job_id,
        conversation,
        Some((delivered.1, delivered.2)),
    )
    .await?
    .map(|data| (delivered.0.clone(), data));
    while found.is_none() {
        let earlier = earlier_runs(conn, job_id, run_key).await?;
        let Some(&(_, created_at, rowid)) = earlier.last() else {
            break;
        };
        run_key = (created_at, rowid);
        for (run, ..) in earlier {
            if let Some(data) = last_reply_in_run(conn, &run, job_id, conversation, None).await? {
                found = Some((run, data));
                break;
            }
        }
    }
    let Some((anchor_run, data)) = found else {
        return Ok(None);
    };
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

/// The data of `run_id`'s last top-level assistant event in `conversation`,
/// before `before` (an event's `(created_at, rowid)`) when one is given.
async fn last_reply_in_run(
    conn: &TrackedConnection,
    run_id: &str,
    job_id: &str,
    conversation: &str,
    before: Option<(i64, i64)>,
) -> DbResult<Option<String>> {
    let (created_at, rowid) = before.unzip();
    let mut rows = conn
        .query(
            "SELECT data FROM events
             WHERE run_id = ?1 AND event_type = 'assistant' AND parent_tool_use_id IS NULL
               AND session_id IN (SELECT id FROM sessions WHERE job_id = ?2 AND backend_id = ?3)
               AND (?4 IS NULL OR created_at < ?4 OR (created_at = ?4 AND rowid < ?5))
             ORDER BY created_at DESC, rowid DESC
             LIMIT 1",
            params![run_id, job_id, conversation, created_at, rowid],
        )
        .await?;
    let data = match rows.next().await? {
        Some(row) => Some(row.text(0)?),
        None => None,
    };
    drop(rows);
    Ok(data)
}

/// The next page of the job's runs before `before` (a run's
/// `(created_at, rowid)`), newest first.
async fn earlier_runs(
    conn: &TrackedConnection,
    job_id: &str,
    before: (i64, i64),
) -> DbResult<Vec<(String, i64, i64)>> {
    let mut rows = conn
        .query(
            "SELECT id, created_at, rowid FROM runs
             WHERE job_id = ?1 AND (created_at < ?2 OR (created_at = ?2 AND rowid < ?3))
             ORDER BY created_at DESC, rowid DESC
             LIMIT ?4",
            params![job_id, before.0, before.1, RUN_PAGE],
        )
        .await?;
    let mut runs = Vec::new();
    while let Some(row) = rows.next().await? {
        runs.push((row.text(0)?, row.i64(1)?, row.i64(2)?));
    }
    Ok(runs)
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
        let db = cairn_core_base::storage::migrated_test_db(name).await;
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
        bind_delivery(db, run_id, turn_id, receipt).await.unwrap()
    }

    async fn resolved(db: &LocalDb, run_id: &str, turn_id: &str) -> Option<Binding> {
        let (run, turn) = (run_id.to_string(), turn_id.to_string());
        db.read(move |conn| Box::pin(async move { resolve(conn, &run, Some(&turn), None).await }))
            .await
            .unwrap()
    }

    async fn recorded(db: &LocalDb, binding: &Binding) -> usize {
        db.write(|conn| {
            let binding = binding.clone();
            Box::pin(async move { record(conn, &binding).await })
        })
        .await
        .unwrap()
    }

    /// The source text of the item that starts at `signature`, through the
    /// closing brace at the start of a line.
    fn item<'s>(source: &'s str, signature: &str) -> &'s str {
        let start = source.find(signature).expect(signature);
        let len = source[start..].find("\n}\n").expect("item end");
        &source[start..start + len]
    }

    /// The history search runs on a pooled read, and the pooled write that
    /// records its result issues no query at all, over `events` or anything
    /// else: a write slot is never held across the search.
    #[tokio::test]
    async fn the_history_search_runs_on_a_read_and_the_write_only_records() {
        let source = include_str!("rewind_checkpoint.rs");
        let bind = item(source, "async fn bind_delivery(");
        let (read_at, write_at) = (
            bind.find(".read(").expect("bind_delivery reads"),
            bind.find("db.write(").expect("bind_delivery writes"),
        );
        let resolve_at = bind.find("resolve(conn").expect("resolve is called");
        assert!(
            read_at < resolve_at && resolve_at < write_at,
            "the search must run inside the read, before the write"
        );
        let write = &bind[write_at..];
        assert!(write.contains("record(conn") && !write.contains("resolve("));
        let record_body = item(source, "async fn record(");
        assert!(!record_body.contains("query(") && !record_body.contains("events"));

        let db = claude_conversation("claude_anchor_read_then_write").await;
        let (reads, writes) = (db.read_statement_count(), db.write_transaction_count());
        let binding = resolved(&db, "run-2", "turn-2").await.expect("resolved");
        assert!(db.read_statement_count() > reads, "the search queried");
        assert_eq!(db.write_transaction_count(), writes, "in no write");
        let reads = db.read_statement_count();
        assert_eq!(recorded(&db, &binding).await, 1);
        assert_eq!(db.read_statement_count(), reads, "the write queried");
    }

    /// Between the read that resolves a checkpoint and the write that records
    /// it, another binder may have recorded one or the delivery been replaced.
    #[tokio::test]
    async fn a_binding_resolved_before_a_concurrent_change_records_nothing() {
        let db = claude_conversation("claude_anchor_race").await;
        let stale = resolved(&db, "run-2", "turn-2").await.expect("resolved");
        // Another binder resolved the same checkpoint and recorded it first:
        // the delivery keeps one binding.
        let first = resolved(&db, "run-2", "turn-2").await.expect("resolved");
        assert_eq!(recorded(&db, &first).await, 1);
        assert_eq!(checkpoint(&db, "d-0").await, Some(stale.checkpoint.clone()));
        // A different checkpoint recorded meanwhile is never overwritten.
        let other = ProviderCheckpoint::Claude {
            pin: ProviderPin::new("2.1.999", cairn_models::managed::claude::CLAUDE_INTEGRATION),
            conversation_id: "S".to_string(),
            retained_assistant_uuid: "other".to_string(),
        };
        db.execute(
            "UPDATE operator_deliveries SET provider_checkpoint = ?1 WHERE id = 'd-0'",
            (serde_json::to_string(&other).unwrap(),),
        )
        .await
        .unwrap();
        assert_eq!(recorded(&db, &stale).await, 0);
        assert_eq!(checkpoint(&db, "d-0").await, Some(other));
        // Nor is a delivery replaced since the read.
        db.execute(
            "UPDATE operator_deliveries
             SET provider_checkpoint = NULL, current_revision = current_revision + 1
             WHERE id = 'd-0'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(recorded(&db, &stale).await, 0);
        assert_eq!(checkpoint(&db, "d-0").await, None);
        // And a delivery that already has one is not searched again.
        assert_eq!(bind(&db, "run-2", Some("turn-2"), None).await, 1);
        assert!(resolved(&db, "run-2", "turn-2").await.is_none());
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

    /// What binding costs on a long Claude conversation in a store holding
    /// many other replies: the read and the write timed apart. Run by name
    /// with `--run-ignored only --no-capture`.
    #[tokio::test]
    #[ignore = "measurement: builds a large store"]
    async fn binding_cost_on_a_long_conversation() {
        const CONV_RUNS: usize = 300;
        const CONV_EVENTS: usize = 100;
        const OTHER_RUNS: usize = 300;
        const OTHER_EVENTS: usize = 1000;
        let db = cairn_core_base::storage::migrated_test_db("rewind_binding_cost").await;
        db.execute_script(format!(
            "{JOB}
             INSERT INTO jobs(id,project_id,issue_id,status,node_name,uri_segment,current_session_id,model,created_at,updated_at)
               VALUES('j2','p','i','running','other','other','o-s','opus',1,1);
             INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('sess-1','j','claude','S','open',1,1,1),('o-s','j2','claude','O','open',1,1,1);"
        ))
        .await
        .unwrap();
        let reply = r#"{"eventType":"assistant","isError":false,"raw":{"uuid":"u"}}"#;
        for (job, session, prefix, runs, events) in [
            ("j2", "o-s", "o", OTHER_RUNS, OTHER_EVENTS),
            ("j", "sess-1", "c", CONV_RUNS, CONV_EVENTS),
        ] {
            for r in 0..runs {
                let run = format!("{prefix}-{r}");
                let mut script = format!(
                    "INSERT INTO runs(id,job_id,session_id,status,started_at,start_mode,created_at,updated_at)
                       VALUES('{run}','{job}','{session}','exited',{r},'resume',{r},{r});
                     INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,ended_at,updated_at)
                       VALUES('t-{run}','{session}','{run}','{job}',{seq},'complete','follow_up',{r},{r},{r});
                     INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at) VALUES
                       ('i-{run}','{run}','{session}','t-{run}',0,0,'system:init','{{\"raw\":{{\"claude_code_version\":\"2.1.337\"}}}}',NULL,{at})",
                    at = r * 10_000,
                    seq = r + 1,
                );
                for e in 1..=events {
                    let (kind, data) = if e % 2 == 0 {
                        ("assistant", reply)
                    } else {
                        ("user", "{}")
                    };
                    script.push_str(&format!(
                        ",('e-{run}-{e}','{run}','{session}','t-{run}',{e},{e},'{kind}','{data}',NULL,{at})",
                        at = r * 10_000 + e,
                    ));
                }
                script.push(';');
                db.execute_script(script).await.unwrap();
            }
        }
        let last = format!("c-{}", CONV_RUNS - 1);
        // Odd events are user events: the delivery is the run's last one.
        let delivered = CONV_EVENTS - 1;
        db.execute_script(format!(
            "INSERT INTO operator_deliveries(id,job_id,source_payload,author_provenance,event_id,item_ordinal,run_id,session_id,turn_id,delivery_order,created_at)
               VALUES('d-0','j','{{}}','{{}}','e-{last}-{delivered}',0,'{last}','sess-1','t-{last}',1,1);"
        ))
        .await
        .unwrap();
        let event_count = db
            .query_opt_i64("SELECT count(*) FROM events", ())
            .await
            .unwrap()
            .unwrap();
        eprintln!(
            "store: {event_count} events; conversation {CONV_RUNS} runs x {CONV_EVENTS}; other job {OTHER_RUNS} runs x {OTHER_EVENTS}"
        );
        for case in ["hit in the delivered run", "hit only in the oldest run"] {
            if case == "hit only in the oldest run" {
                db.execute(
                    "DELETE FROM events WHERE session_id = 'sess-1' AND event_type = 'assistant' AND run_id != 'c-0'",
                    (),
                )
                .await
                .unwrap();
            }
            db.execute(
                "UPDATE operator_deliveries SET provider_checkpoint = NULL",
                (),
            )
            .await
            .unwrap();
            let started = std::time::Instant::now();
            let binding = resolved(&db, &last, &format!("t-{last}"))
                .await
                .expect("resolved");
            let read = started.elapsed();
            let started = std::time::Instant::now();
            assert_eq!(recorded(&db, &binding).await, 1);
            let write = started.elapsed();
            eprintln!("{case}: read {read:?}, write held {write:?}");
        }
    }

    async fn codex_delivery(name: &str) -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db(name).await;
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
