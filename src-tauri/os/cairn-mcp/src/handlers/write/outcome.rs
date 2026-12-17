//! A write whose answer was lost: its late outcome and its one notice.
//!
//! When a write's caller gives up before the answer (its connection closed,
//! the sender's own timeout fired), the transport drops the delivery. A write
//! that has begun an effect is not cut off: it stops before its next item and
//! finishes, and its ledger row keeps what it did (`replay`). Reply ownership
//! ([`cairn_core::internal::callback::delivery::ReplyOwner`]) then says the answer is the work's own.
//! The core task that served the call, not the transport and not a second
//! supervisor, reports it here once it has finished: one notice to the job
//! that made the call, naming the outcome record when one is known durable.
//!
//! Exactly once: the notice row's id is deterministic for the call
//! ([`cairn_core::internal::orchestrator::wakes::write_outcome_notice_id`]), so a repeated
//! finalization inserts nothing, and delivery stamps the row's
//! `delivered_at` with its carrying event, so the sink receives it once
//! however often it is drained or the host restarts. The settled report row
//! is never rewritten to record delivery.

use cairn_core::internal::callback::delivery::{Delivery, ItemState, ReplyOwner, WriteSnapshot};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;

/// The most of the write's own report a notice carries; the rest stays at
/// its outcome address.
const NOTICE_REPORT_CHARS: usize = 1500;

/// Report a finished write whose transport gave up on it. `content` is the
/// sanitized result the transport would have carried. A run-less call has no
/// job to tell and no outcome record, so it reports nothing.
pub(crate) async fn finish_late(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    delivery: &Delivery,
    content: &str,
) {
    if request.run_id.is_none() {
        return;
    }
    // Copied once, under the snapshot's own lock, before any await.
    let snapshot = delivery.snapshot();
    let (run, db) = match cairn_core::internal::callback::run_context::lookup_run_routed(
        &orch.db, request,
    )
    .await
    {
        Ok(found) => found,
        Err(error) => {
            log::warn!("a write outlived its answer but its run could not be read, so no notice was queued: {error}");
            return;
        }
    };
    let home =
        cairn_core::internal::callback::run_context::lookup_home_uri_by_run_id(&db, &run.run_id)
            .await
            .ok();
    let address = outcome_address(request, &snapshot, home.as_deref());
    let call_key = address
        .as_ref()
        .map(|(id, _)| id.clone())
        .or_else(|| snapshot.recorded_key.clone())
        .or_else(|| request.callback_id.clone())
        .or_else(|| request.tool_use_id.clone())
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let notice_id =
        cairn_core::internal::orchestrator::wakes::write_outcome_notice_id(&run.run_id, &call_key);
    let source_ref = address
        .as_ref()
        .map(|(_, uri)| uri.clone())
        .unwrap_or_else(|| call_key.clone());
    let text = notice_text(
        delivery.reply_owner(),
        &snapshot,
        address.as_ref().map(|(_, uri)| uri.as_str()),
        content,
    );
    let job_id = run.job_id.clone();
    let queued = db
        .write(|c| {
            let (notice_id, job_id, source_ref, text) = (
                notice_id.clone(),
                job_id.clone(),
                source_ref.clone(),
                text.clone(),
            );
            Box::pin(async move {
                cairn_core::internal::messages::side_channel::queue_owed_notice(
                    c,
                    &notice_id,
                    &job_id,
                    cairn_core::internal::orchestrator::wakes::SOURCE_KIND_WRITE_OUTCOME,
                    &source_ref,
                    &text,
                    chrono::Utc::now().timestamp(),
                )
                .await
            })
        })
        .await;
    match queued {
        Ok(()) => {
            cairn_core::internal::runs::batches::detached::wake_job(
                orch,
                &job_id,
                "a write that outlived its answer",
            )
            .await
        }
        Err(error) => {
            log::warn!("a write outlived its answer but its notice could not be queued: {error}")
        }
    }
}

/// The call's confirmed outcome address, `(id, canonical uri)`: only when a
/// ledger row is known durable and the id names that row (its callback alias,
/// or the key itself).
fn outcome_address(
    request: &McpCallbackRequest,
    snapshot: &WriteSnapshot,
    home: Option<&str>,
) -> Option<(String, String)> {
    let home = home?;
    let id = confirmed_write_id(request, snapshot)?;
    let uri = format!("{}/writes/{id}", home.trim_end_matches('/'));
    Some((id, uri))
}

/// The id of the call's confirmed outcome record, `writes/<id>`: only once a
/// ledger row is known durable, and only an id that names that row (its
/// callback alias, or the key itself). The one rule both the deadline answer
/// and the late notice name a record by.
pub(crate) fn confirmed_write_id(
    request: &McpCallbackRequest,
    snapshot: &WriteSnapshot,
) -> Option<String> {
    let key = snapshot.recorded_key.as_deref()?;
    request
        .callback_id
        .as_deref()
        .filter(|id| cairn_uri::is_valid_write_id(id))
        .or_else(|| Some(key).filter(|key| cairn_uri::is_valid_write_id(key)))
        .map(str::to_string)
}

fn notice_text(
    owner: ReplyOwner,
    snapshot: &WriteSnapshot,
    address: Option<&str>,
    content: &str,
) -> String {
    let why = match owner {
        ReplyOwner::TimedOut => "Cairn answered the call when its answer bound passed, while the write was still running,",
        _ => "the call's connection closed before Cairn could reply,",
    };
    let mut text = format!(
        "A `write` this job made outlived its answer: {why} so Cairn let the write finish rather than cut it off mid-effect. It has now finished{}.",
        progress_phrase(snapshot)
    );
    match address {
        Some(uri) => text.push_str(&format!(
            " Its outcome is recorded at `{uri}`. Read it before repeating any part of this write."
        )),
        None => text.push_str(
            " Cairn holds no outcome record for it, so its report below is the only account: read the targets it names before repeating any part of this write.",
        ),
    }
    let report = cairn_common::delivery::change_result_text(content).text;
    if !report.trim().is_empty() {
        let shown: String = report.chars().take(NOTICE_REPORT_CHARS).collect();
        let cut = if shown.len() < report.len() {
            match address {
                Some(_) => "\n[report cut; the whole report is at the address above]",
                None => "\n[report cut]",
            }
        } else {
            ""
        };
        text.push_str(&format!("\n\n{shown}{cut}"));
    }
    text
}

/// `: 2 applied, 1 not applied (commit abc1234)` from the snapshot, or
/// nothing when it holds no items.
fn progress_phrase(snapshot: &WriteSnapshot) -> String {
    let count = |state: ItemState| snapshot.items.iter().filter(|item| **item == state).count();
    let parts: Vec<String> = [
        (ItemState::Applied, "applied"),
        (ItemState::Failed, "failed"),
        (ItemState::NotApplied, "prepared but not applied"),
        (ItemState::Unconfirmed, "unconfirmed"),
        (ItemState::Running, "still running"),
        (ItemState::NotStarted, "not started"),
    ]
    .into_iter()
    .filter_map(|(state, word)| {
        let n = count(state);
        (n > 0).then(|| format!("{n} {word}"))
    })
    .collect();
    if parts.is_empty() {
        return String::new();
    }
    let commit = snapshot
        .commit
        .as_deref()
        .map(|sha| format!(" (commit {})", &sha[..sha.len().min(12)]))
        .unwrap_or_default();
    format!(": {}{commit}", parts.join(", "))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(callback: Option<&str>, tool_use: Option<&str>) -> McpCallbackRequest {
        McpCallbackRequest {
            run_id: Some("run-1".into()),
            tool: "write".into(),
            callback_id: callback.map(str::to_owned),
            tool_use_id: tool_use.map(str::to_owned),
            ..Default::default()
        }
    }

    #[test]
    fn an_address_is_offered_only_for_a_durable_record() {
        let home = Some("cairn://p/cairn/1/1/builder");
        let unrecorded = WriteSnapshot::default();
        assert_eq!(
            outcome_address(&request(Some("cb-1"), None), &unrecorded, home),
            None
        );
        let recorded = WriteSnapshot {
            recorded_key: Some("toolu_1".into()),
            ..Default::default()
        };
        assert_eq!(
            outcome_address(&request(Some("cb-1"), Some("toolu_1")), &recorded, home),
            Some((
                "cb-1".into(),
                "cairn://p/cairn/1/1/builder/writes/cb-1".into()
            ))
        );
        // No callback id: the key itself names the row when it is a valid id.
        assert_eq!(
            outcome_address(&request(None, Some("toolu_1")), &recorded, home).map(|(id, _)| id),
            Some("toolu_1".into())
        );
        let fallback = WriteSnapshot {
            recorded_key: Some("cb:cb-1".into()),
            ..Default::default()
        };
        assert_eq!(outcome_address(&request(None, None), &fallback, home), None);
    }

    #[test]
    fn the_notice_separates_effect_states_and_never_calls_a_stop_a_failure() {
        let snapshot = WriteSnapshot {
            items: vec![
                ItemState::Applied,
                ItemState::Unconfirmed,
                ItemState::NotStarted,
            ],
            commit: Some("0123456789abcdef".into()),
            ..Default::default()
        };
        let text = notice_text(ReplyOwner::Disconnected, &snapshot, None, "");
        assert!(
            text.contains("1 applied, 1 unconfirmed, 1 not started (commit 0123456789ab)"),
            "{text}"
        );
        assert!(!text.contains("failed"), "{text}");
        assert!(text.contains("no outcome record"), "{text}");
    }
}

/// The late notice end to end, on a migrated database: exactly one row per
/// call however often it is finalized, delivered once however often it is
/// drained, and the ledger row it names never rewritten.
#[cfg(test)]
mod late_notice_tests {
    use super::*;
    use crate::dispatch::finish_delivery;
    use cairn_core::internal::callback::delivery::DropAction;
    use cairn_core::internal::callback::dispatch_types::DispatchOutput;
    use cairn_core::internal::security::{Crossing, ObservedSafe};
    use cairn_core::internal::storage::{LocalDb, RowExt};

    const NODE: &str = "cairn://p/prj/2/1/builder";
    const REPORT: &str = r#"{"applied":[{"index":0,"target":"cairn:~/todos","mode":"append","kind":"resource","summary":"todo late-marker"}]}"#;

    /// A builder job on issue 2 with one run, and the settled ledger row of
    /// its write `toolu_late`, aliased `cb-late`.
    async fn orch() -> (Orchestrator, tempfile::TempDir) {
        let db = cairn_core::internal::storage::migrated_test_db("write-late-notice.db").await;
        for sql in [
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)".to_string(),
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)".to_string(),
            "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',2,'T','active',1,1)".to_string(),
            "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e','recipe','i','p','running',1,1)".to_string(),
            "INSERT INTO jobs (id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('j','e','i','p','running','builder','Builder',1,1)".to_string(),
            "INSERT INTO runs (id, job_id, issue_id, session_id, created_at, updated_at) VALUES ('run','j','i','sess',1,1)".to_string(),
            format!("INSERT INTO write_replay_ledger (run_id, tool_use_id, report, created_at, callback_id) VALUES ('run','toolu_late','{REPORT}',1,'cb-late')"),
        ] {
            db.execute(&sql, ()).await.unwrap();
        }
        let dir = tempfile::tempdir().unwrap();
        let index = std::sync::Arc::new(
            cairn_core::internal::storage::SearchIndex::open_or_create(dir.path().join("idx"))
                .unwrap(),
        );
        let orch = Orchestrator::builder(
            std::sync::Arc::new(cairn_core::internal::db::DbState::new(
                std::sync::Arc::new(db),
                index,
            )),
            std::sync::Arc::new(
                cairn_core::internal::services::testing::TestServicesBuilder::new().build(),
            ),
            dir.path().to_path_buf(),
            cairn_core::surface_testing::surface_ports(),
        )
        .build();
        (orch, dir)
    }

    fn request(run: Option<&str>, callback: &str) -> McpCallbackRequest {
        McpCallbackRequest {
            run_id: run.map(str::to_owned),
            tool: "write".into(),
            callback_id: Some(callback.to_owned()),
            tool_use_id: Some("toolu_late".into()),
            ..Default::default()
        }
    }

    fn answer() -> ObservedSafe<DispatchOutput> {
        ObservedSafe::observe(
            DispatchOutput {
                content: REPORT.to_string(),
                ..Default::default()
            },
            Crossing::FinalResponse,
        )
    }

    /// A write that applied its one item and recorded its row, whose
    /// transport then gave up on it.
    fn outlived_its_answer() -> std::sync::Arc<Delivery> {
        let delivery = Delivery::new();
        assert!(delivery.begin_effect());
        delivery.note_items(1);
        delivery.note_item(0, ItemState::Applied);
        delivery.note_recorded("toolu_late");
        assert_eq!(delivery.on_unanswered_drop(), DropAction::Finish);
        delivery
    }

    /// Every write-outcome notice: `(id, source_ref, delivered_at, content)`.
    async fn notices(db: &LocalDb) -> Vec<(String, Option<String>, Option<i64>, String)> {
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT id, source_ref, delivered_at, content FROM suppressed_wakes
                         WHERE source_kind = 'write_outcome' ORDER BY id",
                        (),
                    )
                    .await?;
                let mut out = Vec::new();
                while let Some(row) = rows.next().await? {
                    out.push((
                        row.text(0)?,
                        row.opt_text(1)?,
                        row.get::<Option<i64>>(2)?,
                        row.text(3)?,
                    ));
                }
                Ok(out)
            })
        })
        .await
        .unwrap()
    }

    async fn ledger_report(db: &LocalDb) -> String {
        db.query_one(
            "SELECT report FROM write_replay_ledger WHERE run_id = 'run' AND tool_use_id = 'toolu_late'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_late_write_queues_one_notice_delivered_once() {
        let (orch, _dir) = orch().await;
        let db = orch.db.local.clone();
        let settled = ledger_report(&db).await;
        let request = request(Some("run"), "cb-late");
        let delivery = outlived_its_answer();

        // Repeated finalization: one row, under the call's deterministic id.
        finish_delivery(&orch, &request, &delivery, &answer()).await;
        finish_delivery(&orch, &request, &delivery, &answer()).await;
        let queued = notices(&db).await;
        assert_eq!(queued.len(), 1, "{queued:?}");
        let (id, source_ref, delivered_at, content) = &queued[0];
        let address = format!("{NODE}/writes/cb-late");
        assert_eq!(
            id,
            &cairn_core::internal::orchestrator::wakes::write_outcome_notice_id("run", "cb-late")
        );
        assert_eq!(source_ref.as_deref(), Some(address.as_str()));
        assert_eq!(*delivered_at, None);
        assert!(content.contains(&format!("`{address}`")), "{content}");
        assert!(
            content.contains("It has now finished: 1 applied."),
            "{content}"
        );
        assert!(content.contains("todo late-marker"), "{content}");

        // The drain stamps it delivered; a second drain, a finalization
        // repeated after it, and a drain after that deliver nothing more.
        let drained =
            cairn_core::internal::messages::side_channel::claim_pending_side_channel_for_job_async(
                &db, "j",
            )
            .await
            .unwrap();
        assert_eq!(
            drained.iter().map(|n| n.id.as_str()).collect::<Vec<_>>(),
            [id.as_str()]
        );
        let stamped = notices(&db).await[0].2;
        assert!(stamped.is_some());
        finish_delivery(&orch, &request, &delivery, &answer()).await;
        for _ in 0..2 {
            let again =
                cairn_core::internal::messages::side_channel::claim_pending_side_channel_for_job_async(&db, "j")
                    .await
                    .unwrap();
            assert!(again.is_empty(), "{again:?}");
        }
        let after = notices(&db).await;
        assert_eq!(after.len(), 1);
        assert_eq!(after[0].2, stamped, "delivery is stamped once");

        // The settled report is never rewritten to record delivery.
        assert_eq!(ledger_report(&db).await, settled);
    }

    /// An answer the transport received is not reported again, and a run-less
    /// call has no job to tell.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_inline_answer_or_a_runless_call_queues_no_notice() {
        let (orch, _dir) = orch().await;
        let inline = Delivery::new();
        assert!(inline.begin_effect());
        assert!(inline.claim_inline());
        assert_eq!(inline.on_unanswered_drop(), DropAction::Finish);
        finish_delivery(&orch, &request(Some("run"), "cb-late"), &inline, &answer()).await;

        let runless = outlived_its_answer();
        finish_delivery(&orch, &request(None, "cb-late"), &runless, &answer()).await;

        assert_eq!(notices(&orch.db.local).await, Vec::new());
    }
}
