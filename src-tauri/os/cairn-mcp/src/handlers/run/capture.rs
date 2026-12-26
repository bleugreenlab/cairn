use cairn_core::internal::runs::tool_use_correlation::{claim_from_events, Claim};
use cairn_core_base::execution_outputs::BatchCapture;
use cairn_core_base::run_context::RunContext;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_uri::OutputOwner;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use super::{McpCallbackRequest, Orchestrator, RunSpec};

#[allow(clippy::too_many_arguments)]
pub(super) async fn register(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    request: &McpCallbackRequest,
    sent_payload: &serde_json::Value,
    context: &RunContext,
    (receipt, call): (&str, Option<i32>),
    resolved: &[(String, Result<RunSpec, String>)],
    inferred_tool_use: bool,
) -> Vec<Option<OutputOwner>> {
    let home = cairn_core_base::run_context::lookup_home_uri_by_run_id(db, &context.run_id)
        .await
        .ok()
        .and_then(|uri| cairn_uri::parse_uri(&uri));
    let owners: Vec<_> = resolved
        .iter()
        .enumerate()
        .map(|(index, (_, spec))| match spec {
            Ok(RunSpec::Shell { .. } | RunSpec::Script { .. }) => {
                let (home, item) = (home.as_ref()?, index.try_into().ok()?);
                // WHY: a run whose call could not be recorded still keeps its output, under the
                // only id it has.
                match call {
                    Some(call) => OutputOwner::for_call_item(home, call, item),
                    None => OutputOwner::for_batch_item(home, receipt.to_owned(), item),
                }
            }
            _ => None,
        })
        .collect();
    let eligible = request.is_model_facing();
    let tool_use_id = request.tool_use_id.as_deref().filter(|_| eligible);
    let registrations: Vec<_> = owners
        .iter()
        .flatten()
        .map(|owner| {
            BatchCapture::prepare(
                &cairn_core_base::execution_outputs::CaptureRoots::configured(&orch.config_dir),
                owner,
                receipt,
                &context.project_id,
                &context.job_id,
            )
        })
        .collect();
    let output_uris: BTreeMap<_, _> = owners
        .iter()
        .enumerate()
        .filter_map(|(index, owner)| Some((index, owner.as_ref()?.uri())))
        .collect();
    let binding =
        (!output_uris.is_empty()).then(|| serde_json::to_string(&output_uris).expect("URI map"));
    let registrations = Arc::new(registrations);
    let run_id = context.run_id.clone();
    let receipt_id = receipt.to_owned();
    let claimed_id = tool_use_id.map(str::to_owned);
    let inferred_input = inferred_tool_use
        .then(|| super::batch_identity(sent_payload))
        .flatten();
    let result = db
        .exclusive(move |conn| {
            let registrations = registrations.clone();
            let binding = binding.clone();
            let run_id = run_id.clone();
            let receipt = receipt_id.clone();
            let claimed_id = claimed_id.clone();
            let inferred_input = inferred_input.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT turn_id FROM run_batch_requests WHERE request_id = ?1 AND run_id = ?2",
                        (receipt.as_str(), run_id.as_str()),
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Err(cairn_db::storage::DbError::Row(
                        "missing durable run batch receipt".into(),
                    ));
                };
                let turn_id = row.opt_text(0)?;
                drop(rows);

                for capture in registrations.iter() {
                    cairn_core::internal::execution::resolution_cleanups::register_output_capture(conn, capture).await?;
                }
                if eligible {
                    conn.execute(
                        "UPDATE run_batch_requests SET output_binding_complete = 0
                         WHERE request_id = ?1 AND output_uris_json IS NULL",
                        (receipt.as_str(),),
                    )
                    .await?;
                }
                let (Some(turn_id), Some(tool_use_id), Some(binding)) =
                    (turn_id, claimed_id, binding)
                else {
                    return Ok(None);
                };
                let mut rows = conn
                    .query(
                        "SELECT id, data FROM events
                         WHERE run_id = ?1 AND turn_id = ?2 AND event_type = 'assistant'
                           AND (storage_mode IS NULL OR storage_mode = 'full')",
                        (run_id.as_str(), turn_id.as_str()),
                    )
                    .await?;
                let mut events = Vec::new();
                while let Some(row) = rows.next().await? {
                    events.push((row.text(0)?, row.text(1)?));
                }
                drop(rows);

                if inferred_tool_use {
                    let Some(expected) = inferred_input else {
                        return Ok(None);
                    };
                    let mut claimed = conn.query(
                        "SELECT json_extract(data, '$.toolUseId') FROM events
                         WHERE run_id = ?1 AND event_type = 'tool_result'
                         UNION ALL SELECT tool_use_id FROM agent_waits WHERE run_id = ?1
                         UNION ALL SELECT tool_use_id FROM run_batch_requests
                         WHERE run_id = ?1 AND turn_id = ?2 AND output_uris_json IS NOT NULL
                           AND request_id <> ?3",
                        (run_id.as_str(), turn_id.as_str(), receipt.as_str()),
                    ).await?;
                    let mut spoken_for = HashSet::new();
                    while let Some(row) = claimed.next().await? {
                        if let Some(id) = row.opt_text(0)? {
                            spoken_for.insert(id);
                        }
                    }
                    drop(claimed);
                    let event_data: Vec<_> = events.iter().map(|(_, data)| data.clone()).collect();
                    if claim_from_events(&event_data, &spoken_for, |name, input| {
                        super::is_this_batchs_call(name, input, &expected)
                    }) != Claim::One(tool_use_id.clone()) {
                        return Ok(None);
                    }
                }
                let updated = conn
                    .execute(
                        "UPDATE run_batch_requests AS receipt
                         SET output_uris_json = ?2, output_binding_complete = 1
                         WHERE request_id = ?1 AND tool_use_id = ?3
                           AND NOT EXISTS (
                             SELECT 1 FROM run_batch_requests other
                             WHERE other.run_id = receipt.run_id AND other.turn_id = receipt.turn_id
                               AND other.tool_use_id = receipt.tool_use_id
                               AND other.output_uris_json IS NOT NULL AND other.request_id <> ?1
                           )",
                        (receipt.as_str(), binding.as_str(), tool_use_id.as_str()),
                    )
                    .await?;
                if updated == 0 {
                    return Ok(None);
                }
                for (event_id, data) in events {
                    if let Some(body) = cairn_db::storage::events::batch_output::project(
                        conn, &run_id, &turn_id, &data,
                    )
                    .await?
                    {
                        conn.execute(
                            "UPDATE events SET data = ?2 WHERE id = ?1",
                            (event_id, body),
                        )
                        .await?;
                    }
                }
                Ok(Some(turn_id))
            })
        })
        .await;
    match result {
        Ok(Some(turn_id)) => {
            let _ = orch.services.emitter.emit(
                "execution-output-binding",
                serde_json::json!({
                    "runId": context.run_id,
                    "turnId": turn_id,
                    "toolUseId": tool_use_id,
                    "outputUris": output_uris,
                }),
            );
        }
        Ok(None) => {}
        Err(error) => {
            log::warn!("run batch {receipt}: could not register output: {error}");
            if eligible {
                if let Err(error) = db
                    .execute(
                        "UPDATE run_batch_requests SET output_binding_complete = 0
                     WHERE request_id = ?1 AND output_uris_json IS NULL",
                        (receipt,),
                    )
                    .await
                {
                    log::warn!(
                        "run batch {receipt}: could not record missing output binding: {error}"
                    );
                }
            }
            return Vec::new();
        }
    }
    owners
}

pub(super) async fn finish_pending(orch: &Orchestrator, owners: &[Option<OutputOwner>]) {
    finish_interrupted(orch, owners, None).await;
}

pub(super) async fn finish_interrupted(
    orch: &Orchestrator,
    owners: &[Option<OutputOwner>],
    attempt: Option<&str>,
) {
    for owner in owners.iter().flatten() {
        let end = cairn_core_base::execution_outputs::CaptureEnd {
            exit_code: None,
            exit_reason: Some(
                if attempt.is_some() {
                    "interrupted"
                } else {
                    "not_dispatched"
                }
                .into(),
            ),
            summary: Some(cairn_core_base::execution_outputs::CaptureSummary {
                bytes: 0,
                dropped_bytes: 0,
                failure: Some(
                    if attempt.is_some() {
                        "the attempt ended without a confirmed output stream"
                    } else {
                        "no executor started this process"
                    }
                    .into(),
                ),
                unreported: false,
            }),
        };
        if let Err(error) = cairn_core_base::execution_outputs::finish_batch(
            orch.output_access(),
            owner,
            attempt,
            end,
        )
        .await
        {
            log::warn!("could not settle pending output {}: {error}", owner.uri());
        }
    }
}

pub(super) async fn release_attempt(
    orch: &Orchestrator,
    owners: &[Option<OutputOwner>],
    attempt: &str,
) {
    for owner in owners.iter().flatten() {
        if let Err(error) = cairn_core_base::execution_outputs::release_batch_attempt(
            orch.output_access(),
            owner,
            attempt,
        )
        .await
        {
            log::warn!(
                "could not release refused output writer {}: {error}",
                owner.uri()
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::protocol::{stamp_callback_origin, MODEL_FACING_ORIGIN};
    use cairn_core::internal::runs::batches::{ledger, testing};
    use serde_json::{json, Value};

    #[tokio::test(flavor = "multi_thread")]
    async fn an_inferred_call_binds_its_output_by_the_payload_it_was_sent_with() {
        cairn_common::scratch::testing::pin_private_root();
        let shell = |command: &str| {
            (
                command.to_string(),
                Ok(RunSpec::Shell {
                    command: command.into(),
                    timeout: None,
                    args: Vec::new(),
                    admission: None,
                }),
            )
        };
        let cases = [
            (
                "re-run",
                json!({"from": "cairn:~/batches/5", "patch": [{"old_string": "check", "new_string": "test"}]}),
                json!({"commands": [{"command": "cargo test"}, {"command": "bun test"}]}),
                vec![shell("cargo test"), shell("bun test")],
            ),
            (
                "scoped tool",
                json!({"commands": [{"target": "cairn:~/tools/greet", "payload": {"args_json": {"name": "ada"}}}]}),
                json!({"commands": [{"target": "cairn:~/tools/greet", "description": "greet — says hello"}]}),
                vec![shell("echo hello ada")],
            ),
        ];
        for (case, mut sent, mut expanded, resolved) in cases {
            let (orch, emitted) = testing::env_capturing().await;
            let db = &orch.db.local;
            let ctx = cairn_core_base::run_context::lookup_run_by_id(db, "run-1")
                .await
                .unwrap();
            let data =
                json!({"toolUses": [{"name": "mcp__cairn__run", "id": "call_1", "input": sent}]});
            db.execute(
                "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at)
                 VALUES('assistant','run-1','session-1','pred-turn',1,1,'assistant',?1,1)",
                (data.to_string(),),
            )
            .await
            .unwrap();
            stamp_callback_origin(&mut sent, MODEL_FACING_ORIGIN);
            stamp_callback_origin(&mut expanded, MODEL_FACING_ORIGIN);
            let request = McpCallbackRequest {
                run_id: Some("run-1".into()),
                tool_use_id: Some("call_1".into()),
                tool: "run".into(),
                payload: expanded,
                ..Default::default()
            };
            ledger::Ledger::default()
                .open(
                    &orch,
                    &request,
                    "run-x",
                    false,
                    0,
                    Default::default(),
                    Some(1),
                )
                .await;

            let owners = register(
                &orch,
                db,
                &request,
                &sent,
                &ctx,
                ("run-x", Some(1)),
                &resolved,
                true,
            )
            .await;

            let binding: BTreeMap<String, String> = serde_json::from_str(
                &db.query_one(
                    "SELECT output_uris_json FROM run_batch_requests WHERE request_id = 'run-x'",
                    (),
                    |row| row.text(0),
                )
                .await
                .unwrap(),
            )
            .unwrap();
            let complete = db
                .query_one(
                    "SELECT output_binding_complete FROM run_batch_requests WHERE request_id = 'run-x'",
                    (),
                    |row| row.opt_i64(0),
                )
                .await
                .unwrap();
            let stored: Value = serde_json::from_str(
                &db.query_one(
                    "SELECT data FROM events WHERE id = 'assistant'",
                    (),
                    |row| row.text(0),
                )
                .await
                .unwrap(),
            )
            .unwrap();
            assert_eq!(binding.len(), resolved.len(), "{case}");
            assert_eq!(complete, Some(1), "{case}");
            for (index, owner) in owners.iter().enumerate() {
                let uri = owner.as_ref().unwrap().uri();
                assert_eq!(binding[&index.to_string()], uri, "{case}");
                assert_eq!(
                    stored["toolUses"][0]["outputUris"][index.to_string()],
                    uri,
                    "{case}"
                );
            }
            let announced = emitted.events_named("execution-output-binding");
            assert_eq!(announced.len(), 1, "{case}");
            assert_eq!(announced[0]["toolUseId"], "call_1", "{case}");
            finish_pending(&orch, &owners).await;
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn both_invocations_have_their_own_live_item_address_before_dispatch() {
        use cairn_core_base::execution_outputs::{
            accept_batch_attempt, append_batch, finish_batch, read_owner, CaptureEnd,
            CaptureSummary,
        };

        cairn_common::scratch::testing::pin_private_root();
        let orch = testing::env().await;
        let db = &orch.db.local;
        let ctx = cairn_core_base::run_context::lookup_run_by_id(db, "run-1")
            .await
            .unwrap();
        let input = json!({"commands": [{"command": "true"}]});
        let data = json!({"toolUses": [
            {"name": "run", "id": "call-a", "input": input},
            {"name": "run", "id": "call-b", "input": input}
        ]});
        db.execute(
            "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at)
             VALUES('assistant','run-1','session-1','pred-turn',1,1,'assistant',?1,1)",
            (data.to_string(),),
        ).await.unwrap();
        let request = |tool_use_id: &str| {
            let mut payload = input.clone();
            stamp_callback_origin(&mut payload, MODEL_FACING_ORIGIN);
            McpCallbackRequest {
                run_id: Some("run-1".into()),
                tool_use_id: Some(tool_use_id.into()),
                tool: "run".into(),
                payload,
                ..Default::default()
            }
        };
        let a = request("call-a");
        let b = request("call-b");
        let a_receipt = ledger::Ledger::default();
        let b_receipt = ledger::Ledger::default();
        a_receipt
            .open(&orch, &a, "run-a", false, 0, Default::default(), Some(1))
            .await;
        b_receipt
            .open(&orch, &b, "run-b", false, 0, Default::default(), Some(2))
            .await;
        let resolved = [(
            "true".into(),
            Ok(RunSpec::Shell {
                command: "true".into(),
                timeout: None,
                args: Vec::new(),
                admission: None,
            }),
        )];
        let ambiguous = ledger::Ledger::default();
        ambiguous
            .open(
                &orch,
                &a,
                "run-unmatched",
                false,
                0,
                Default::default(),
                None,
            )
            .await;
        let unbound = register(
            &orch,
            db,
            &a,
            &a.payload,
            &ctx,
            ("run-unmatched", None),
            &resolved,
            true,
        )
        .await;
        assert_eq!(
            unbound[0].as_ref().map(OutputOwner::uri).as_deref(),
            Some("cairn://p/prj/1/1/builder/batches/run-unmatched/items/0/output"),
            "a run with no recorded call still keeps its output"
        );
        finish_pending(&orch, &unbound).await;

        let mut sdk_request = a.clone();
        sdk_request.payload = input;
        let sdk = ledger::Ledger::default();
        sdk.open(
            &orch,
            &sdk_request,
            "run-sdk",
            false,
            0,
            Default::default(),
            Some(3),
        )
        .await;
        let sdk_owners = register(
            &orch,
            db,
            &sdk_request,
            &sdk_request.payload,
            &ctx,
            ("run-sdk", Some(3)),
            &resolved,
            false,
        )
        .await;
        assert!(sdk_owners[0].is_some());
        finish_pending(&orch, &sdk_owners).await;

        let binding_outcomes = db
            .query_all(
                "SELECT output_binding_complete FROM run_batch_requests
             WHERE request_id IN ('run-sdk', 'run-unmatched') AND output_uris_json IS NULL
             ORDER BY request_id",
                (),
                |row| row.opt_i64(0),
            )
            .await
            .unwrap();
        assert_eq!(binding_outcomes, vec![None, Some(0)]);

        let (first, second) = tokio::join!(
            register(
                &orch,
                db,
                &a,
                &a.payload,
                &ctx,
                ("run-a", Some(1)),
                &resolved,
                false
            ),
            register(
                &orch,
                db,
                &b,
                &b.payload,
                &ctx,
                ("run-b", Some(2)),
                &resolved,
                false
            ),
        );
        let stored: Value = serde_json::from_str(
            &db.query_one(
                "SELECT data FROM events WHERE id = 'assistant'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap(),
        )
        .unwrap();

        let first = first[0].as_ref().unwrap();
        let second = second[0].as_ref().unwrap();
        for (position, owner) in [first, second].into_iter().enumerate() {
            assert_eq!(
                owner.uri(),
                format!(
                    "cairn://p/prj/1/1/builder/calls/{}/items/0/output",
                    position + 1
                )
            );
            assert_eq!(stored["toolUses"][position]["outputUris"]["0"], owner.uri());
            let before = read_owner(orch.output_access(), owner, Some(1024))
                .await
                .unwrap()
                .expect("registered before any output");
            assert!(before.bytes.is_empty());
            assert_eq!(before.committed_offset, 0);
        }

        assert!(
            accept_batch_attempt(orch.output_access(), first, "attempt-a")
                .await
                .unwrap()
        );
        assert!(
            accept_batch_attempt(orch.output_access(), second, "attempt-b")
                .await
                .unwrap()
        );
        for (owner, attempt, bytes) in [
            (first, "attempt-a", &b"first \xe2"[..]),
            (second, "attempt-b", &b"second\n"[..]),
            (first, "attempt-a", &b"\x98\x83\n"[..]),
        ] {
            assert!(append_batch(orch.output_access(), owner, attempt, bytes)
                .await
                .unwrap()
                .is_some());
        }
        let end = CaptureEnd {
            exit_code: Some(0),
            exit_reason: None,
            summary: Some(CaptureSummary::default()),
        };
        assert!(
            append_batch(orch.output_access(), first, "attempt-b", b"wrong")
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            !finish_batch(orch.output_access(), first, Some("attempt-b"), end.clone())
                .await
                .unwrap()
        );
        for (owner, attempt, expected) in [
            (first, "attempt-a", "first ☃\n"),
            (second, "attempt-b", "second\n"),
        ] {
            let live = read_owner(orch.output_access(), owner, Some(1024))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(live.bytes, expected.as_bytes());
            assert!(
                finish_batch(orch.output_access(), owner, Some(attempt), end.clone())
                    .await
                    .unwrap()
            );
        }
    }
}
