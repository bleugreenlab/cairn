use cairn_core::internal::callback::delivery::{Delivery, ItemState, ReplyOwner, WriteSnapshot};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;

const NOTICE_REPORT_CHARS: usize = 1500;

pub(crate) async fn finish_late(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    delivery: &Delivery,
    content: &str,
) {
    if request.run_id.is_none() {
        return;
    }
    let snapshot = delivery.snapshot();
    let (run, db) = match cairn_core_base::run_context::lookup_run_routed(&orch.db, request).await {
        Ok(found) => found,
        Err(error) => {
            log::warn!("a write outlived its answer but its run could not be read, so no notice was queued: {error}");
            return;
        }
    };
    let home = cairn_core_base::run_context::lookup_home_uri_by_run_id(&db, &run.run_id)
        .await
        .ok();
    let mut address = outcome_address(request, &snapshot, home.as_deref());
    if let (Some(uri), Some(home), Some(id)) = (
        &mut address,
        home.as_deref(),
        request.callback_id.as_deref(),
    ) {
        if let Ok(Some(call)) =
            cairn_db::storage::tool_calls::write_by_sent_id(&db, &run.job_id, id).await
        {
            *uri = format!("{}/calls/{}", home.trim_end_matches('/'), call.number);
        }
    }
    let call_key = request
        .callback_id
        .clone()
        .or_else(|| snapshot.recorded_key.clone())
        .or_else(|| request.tool_use_id.clone())
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let notice_id =
        cairn_core::internal::orchestrator::wakes::write_outcome_notice_id(&run.run_id, &call_key);
    let source_ref = address.clone().unwrap_or_else(|| call_key.clone());
    let text = notice_text(
        delivery.reply_owner(),
        &snapshot,
        address.as_deref(),
        content,
    );
    let is_error = snapshot
        .items
        .iter()
        .any(|item| *item != ItemState::Applied);
    let result = cairn_core::internal::orchestrator::wakes::LateToolResult {
        detail_uri: address,
        tool_use_id: request.tool_use_id.clone(),
        summary: format!(
            "write outcome: {}",
            if is_error {
                "not fully applied"
            } else {
                "applied"
            }
        ),
        is_error,
    };
    let job_id = run.job_id.clone();
    let queued = db
        .write(|c| {
            let (notice_id, job_id, source_ref, text) = (
                notice_id.clone(),
                job_id.clone(),
                source_ref.clone(),
                text.clone(),
            );
            let result = result.clone();
            Box::pin(async move {
                cairn_core::internal::messages::side_channel::queue_owed_notice_with_result(
                    c,
                    &notice_id,
                    &job_id,
                    cairn_core::internal::orchestrator::wakes::SOURCE_KIND_WRITE_OUTCOME,
                    &source_ref,
                    &text,
                    chrono::Utc::now().timestamp(),
                    Some(&result),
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

fn outcome_address(
    request: &McpCallbackRequest,
    snapshot: &WriteSnapshot,
    home: Option<&str>,
) -> Option<String> {
    let home = home?;
    let path = confirmed_write_path(request, snapshot)?;
    Some(format!("{}/{path}", home.trim_end_matches('/')))
}

pub(crate) fn confirmed_write_path(
    request: &McpCallbackRequest,
    snapshot: &WriteSnapshot,
) -> Option<String> {
    let key = snapshot.recorded_key.as_deref()?;
    cairn_core::internal::callback::calls::write_path(
        request.callback_id.as_deref(),
        snapshot.call_number,
        key,
    )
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
            Some("cairn://p/cairn/1/1/builder/calls?sent=cb-1".into())
        );
        let numbered = WriteSnapshot {
            call_number: Some(7),
            ..recorded.clone()
        };
        for (snapshot, path) in [(&numbered, "calls/7"), (&recorded, "writes/toolu_1")] {
            assert_eq!(
                outcome_address(&request(None, Some("toolu_1")), snapshot, home),
                Some(format!("cairn://p/cairn/1/1/builder/{path}")),
                "`sent` never carries an id the client did not send"
            );
        }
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

#[cfg(test)]
mod late_notice_tests {
    use super::*;
    use crate::dispatch::finish_delivery;
    use cairn_core::internal::callback::delivery::DropAction;
    use cairn_core::internal::callback::dispatch_types::DispatchOutput;
    use cairn_core::internal::security::{Crossing, ObservedSafe};
    use cairn_core_base::storage::{LocalDb, RowExt};

    const NODE: &str = "cairn://p/prj/2/1/builder";
    const REPORT: &str = r#"{"applied":[{"index":0,"target":"cairn:~/todos","mode":"append","kind":"resource","summary":"todo late-marker"}]}"#;

    async fn orch() -> (Orchestrator, tempfile::TempDir) {
        let db = cairn_core_base::storage::migrated_test_db("write-late-notice.db").await;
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
            cairn_core_base::storage::SearchIndex::open_or_create(dir.path().join("idx")).unwrap(),
        );
        let orch = Orchestrator::builder(
            std::sync::Arc::new(cairn_core_base::db::DbState::new(
                std::sync::Arc::new(db),
                index,
            )),
            std::sync::Arc::new(
                cairn_core_base::services::testing::TestServicesBuilder::new().build(),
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

    fn outlived_its_answer() -> std::sync::Arc<Delivery> {
        let delivery = Delivery::new();
        assert!(delivery.begin_effect());
        delivery.note_items(1);
        delivery.note_item(0, ItemState::Applied);
        delivery.note_recorded("toolu_late");
        assert_eq!(delivery.on_unanswered_drop(), DropAction::Finish);
        delivery
    }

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

        finish_delivery(&orch, &request, &delivery, &answer()).await;
        finish_delivery(&orch, &request, &delivery, &answer()).await;
        let queued = notices(&db).await;
        assert_eq!(queued.len(), 1, "{queued:?}");
        let (id, source_ref, delivered_at, content) = &queued[0];
        let address = format!("{NODE}/calls?sent=cb-late");
        assert_eq!(
            id,
            &cairn_core::internal::orchestrator::wakes::write_outcome_notice_id("run", "cb-late")
        );
        assert_eq!(source_ref.as_deref(), Some(address.as_str()));
        let (detail, metadata) = db
            .query_one(
                "SELECT latest_detail_uri, late_tool_result_json FROM suppressed_wakes WHERE id=?1",
                (id.clone(),),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        let metadata: cairn_core::internal::orchestrator::wakes::LateToolResult =
            serde_json::from_str(&metadata).unwrap();
        assert_eq!(detail, address);
        assert_eq!(metadata.detail_uri.as_deref(), Some(address.as_str()));
        assert_eq!(metadata.tool_use_id.as_deref(), Some("toolu_late"));
        assert_eq!(metadata.summary, "write outcome: applied");
        assert!(!metadata.is_error);
        assert_eq!(*delivered_at, None);
        assert!(content.contains(&format!("`{address}`")), "{content}");
        assert!(
            content.contains("It has now finished: 1 applied."),
            "{content}"
        );
        assert!(content.contains("todo late-marker"), "{content}");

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

        assert_eq!(ledger_report(&db).await, settled);
    }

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
