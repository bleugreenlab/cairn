use cairn_common::executor_protocol::PinBasis;
#[cfg(test)]
use cairn_core::internal::fleet::AssignmentsFleetExt as _;
#[cfg(any(test, feature = "test-utils"))]
use cairn_core::internal::fleet::CoreFleetExt as _;
#[cfg(test)]
use cairn_core::internal::fleet::CoreFleetExt2 as _;
use cairn_core::internal::fleet::DispatchFleetExt as _;
use cairn_core::internal::fleet::HealthFleetExt as _;
#[cfg(test)]
use cairn_core::internal::fleet::QueueTestingFleetExt as _;
use cairn_core::internal::fleet::ResidencyRoutesFleetExt as _;
#[cfg(test)]
use cairn_core::internal::fleet::TestingFleetExt as _;
use cairn_core::internal::runs::batches::bounds::{
    clamp_host_item_timeout_ms, host_item_bound, response_item_bound, MAX_HOST_ITEM_TIMEOUT_MS,
    RUN_ITEM_CEILING_WHY,
};
#[cfg(any(test, feature = "test-utils"))]
use cairn_core::internal::runs::batches::cancel;
#[cfg(any(test, feature = "test-utils"))]
pub(crate) use cairn_core::internal::runs::batches::control::BindCommit;
#[cfg(test)]
use cairn_core::internal::runs::batches::control::UNSTEERED_CAPPED_HOST_BATCH;
use cairn_core::internal::runs::batches::control::UNSTEERED_FOR_NOTICE;
use cairn_core::internal::runs::batches::control::{Background, BatchFacts, CALL_ABANDONED_REASON};
use cairn_core::internal::runs::batches::control::{
    NestedAnswer, FILED_WITHOUT_WAIT, INLINE_CHILD_DETACHED, NESTED_IN_WRITE,
};
use cairn_core::internal::runs::batches::open_calls::pending_steer_at_open;
#[cfg(test)]
use cairn_core::internal::runs::batches::open_calls::set_aside_open_calls_for_test as set_aside_open_calls;
#[cfg(test)]
use cairn_core::internal::runs::batches::open_calls::InlineWaitKind;
use cairn_core::internal::runs::batches::open_calls::SetAside;
use cairn_core::internal::runs::batches::records::envelope_reports_run_failure;
use cairn_core::internal::runs::batches::records::{BatchResidence, RunBatchSettlement};
#[cfg(test)]
use cairn_core::internal::runs::batches::records::{RUN_CANCELLED, RUN_NOT_EXECUTED};
use cairn_core::internal::runs::batches::residence::{
    home_facts, outdated_home_note, pin_basis, ran_on_line, ran_on_platform, unavailable_home_note,
    update_gap, CannotPlace, HomeConstraints, OutdatedHome, UpdateGap,
};
#[cfg(test)]
use cairn_core::internal::runs::batches::residence::{outdated_home_wait, HomeFacts};
use cairn_core::internal::runs::batches::types::build_slot_command_parts;
#[cfg(any(test, feature = "test-utils"))]
use cairn_core::internal::runs::batches::PersistedSettlement;
use cairn_core::internal::runs::batches::{call_batches, detached, BatchControl, PlacedOn};
use cairn_core::internal::runs::inline_child::{InlineChild, InlineChildMark};
use cairn_core::operator_requests::fenced_command::direct_run::NestedRun;
use cairn_db::storage::tool_calls::Caller;
#[cfg(test)]
mod bucket_projection_tests;
#[cfg(test)]
mod cancel_running_tests;
mod capture;
mod embed;
#[cfg(any(test, feature = "test-utils"))]
pub(crate) mod grant_timeout_tests;
#[cfg(test)]
use cairn_core::internal::runs::batches::held;
use cairn_core::internal::runs::batches::settlement::*;
#[cfg(test)]
use cairn_core::internal::runs::publication::*;
mod hygiene;
use cairn_core::internal::runs::batches::ledger;
mod machine_route;
mod mcp_progress;
mod media;
pub(crate) use cairn_core::internal::runs::batches::occupancy;
use cairn_core::internal::runs::batches::output;
mod process;
mod read_equivalent;
mod redact;
mod resolve;
mod tools;
use cairn_core::internal::runs::batches::process_env::placed_process_env;
mod selector;
mod tip;
use cairn_core::internal::runs::batches::types;

use cairn_common::run_contract::{
    clamp_run_item_timeout_ms, run_item_stream_id, RUN_BATCH_CEILING_MS,
};
pub(crate) use machine_route::{
    machine_os, serves as machine_service_serves,
    takes_named_call as machine_service_takes_named_call,
};
pub(crate) use redact::redact_command;
pub(crate) use tools::authorize_replay;
use types::RunPayload;

use cairn_core::internal::callback::answer_timeline::{self, AnswerOutcome};
use cairn_core::internal::orchestrator::acquire_store_lock;
use cairn_core_base::storage::RowExt;
use cairn_fleet::placement_record::WaitHorizon;
use cairn_platform::stack::off_frame;

async fn run_transcript_event_uri(
    db: &cairn_core_base::storage::LocalDb,
    context: &cairn_core_base::run_context::RunContext,
    tool_use_id: &str,
) -> Option<String> {
    let tool_use_id = tool_use_id.to_string();
    let run_id = context.run_id.clone();
    let sequence = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT sequence, data FROM events WHERE run_id = ?1 AND event_type = 'assistant' ORDER BY sequence DESC LIMIT 8",
                        (run_id.as_str(),),
                    )
                    .await?;
                let mut matched = None;
                while let Some(row) = rows.next().await? {
                    let Ok(value) = serde_json::from_str::<serde_json::Value>(&row.text(1)?) else { continue };
                    let contains = value.get("toolUses").and_then(|value| value.as_array()).is_some_and(|tools| {
                        tools.iter().any(|tool| tool.get("id").or_else(|| tool.get("toolUseId")).and_then(|value| value.as_str()) == Some(tool_use_id.as_str()))
                    });
                    if contains {
                        if matched.is_some() { return Ok(None); }
                        matched = Some(row.i64(0)? as i32);
                    }
                }
                Ok(matched)
            })
        })
        .await
        .ok()
        .flatten()?;
    cairn_core::internal::messages::transcript::build_current_event_uri(
        db,
        &context.run_id,
        sequence,
    )
    .await
}

#[test]
fn a_superseded_residency_refusal_settles_as_not_run_once_it_stops_progressing() {
    use cairn_common::executor_protocol::{CellUnavailableReason, ResidencyFence, ResidencyHolder};
    let refusal = CellOutcome::Unavailable {
        reason: CellUnavailableReason::ResidencySuperseded,
        diagnostic: "this job's execution environment was replaced".into(),
    };
    let fence = |incarnation: &str| ResidencyFence {
        holder: ResidencyHolder::Job {
            job_id: "job".into(),
        },
        incarnation_id: incarnation.into(),
        cell_epoch: 1,
    };
    let mut last = None;
    assert!(reacquire_after_superseded(
        &refusal,
        Some(&fence("a")),
        &mut last
    ));
    assert!(reacquire_after_superseded(
        &refusal,
        Some(&fence("b")),
        &mut last
    ));
    assert!(!reacquire_after_superseded(
        &refusal,
        Some(&fence("b")),
        &mut last
    ));
    assert!(!reacquire_after_superseded(&refusal, None, &mut None));
    let provisioning = CellOutcome::Unavailable {
        reason: CellUnavailableReason::Provisioning,
        diagnostic: "provisioning".into(),
    };
    assert!(!reacquire_after_superseded(
        &provisioning,
        Some(&fence("c")),
        &mut None
    ));

    use cairn_core::internal::runs::batches::settlement::testing::{
        grant_left_without_result, residency_refusal,
    };
    let (text, grant_left) = residency_refusal(&refusal);
    assert!(text.starts_with(RUN_NOT_EXECUTED), "{text}");
    assert!(text.contains("It is safe to run it again."), "{text}");
    assert!(text.contains("No commands ran."), "{text}");
    assert!(
        !grant_left,
        "a granted batch refused this way still ran nothing"
    );
    assert!(grant_left_without_result(&provisioning));
}

#[cfg(any(test, feature = "test-utils"))]
pub mod slot_publication_testing {
    use super::*;
    use cairn_core::internal::runs::batches::settlement::settle_adopted_result_for_test;
    use cairn_core::internal::runs::publication::testing::*;
    use cairn_core_base::jj::tests::{git, git_stdout};

    pub struct AdoptableBatch {
        pub id: String,
        pub attempt: String,
        pub base: String,
        persisted: PersistedSettlement,
    }

    pub async fn bind_adoptable_batch(
        orch: &Orchestrator,
        fx: &Straddle,
        run: &str,
        job: &str,
        id: &str,
    ) -> AdoptableBatch {
        let callback = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: fx.home().to_string_lossy().into_owned(),
            run_id: Some(run.into()),
            tool: "run".into(),
            tool_use_id: Some(format!("call-{id}")),
            payload: serde_json::json!({"commands":[{"command":"true"}],"commit_msg":"the batch"}),
            origin: None,
            callback_id: None,
        };
        let mut request = fx.request.clone();
        request.request_id = id.into();
        request.attempt_id = format!("attempt-{id}");
        request.requesting_job_id = Some(job.into());
        let control = BatchControl::with_request_id(id, true);
        control
            .ledger
            .open(
                orch,
                &callback,
                id,
                true,
                chrono::Utc::now().timestamp_millis(),
                ledger::Recorded::default(),
            )
            .await;
        resolve_provisional_for_batch(
            orch,
            &callback,
            &control,
            true,
            CallDeadlines::for_request(tokio::time::Instant::now(), &callback),
        )
        .await
        .expect("the batch is recorded");
        bind_publication_batch(orch, fx, &callback, &control, &mut request).await;
        let stored = orch
            .db
            .local
            .query_text(
                "SELECT settlement_json FROM run_batch_detached WHERE request_id=?1",
                (id.to_string(),),
            )
            .await
            .unwrap()
            .unwrap();
        drop(control);
        AdoptableBatch {
            id: id.into(),
            attempt: request.attempt_id,
            base: request.base_commit,
            persisted: serde_json::from_str(&stored).unwrap(),
        }
    }

    #[cfg(test)]
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_committed_run_records_its_landed_files_for_the_node() {
        let Some(fx) = straddle(
            None,
            &[("mine.rs", "the batch's work\n"), ("added.rs", "new\n")],
        )
        .await
        else {
            eprintln!("skipping a_committed_run_records_its_landed_files: jj not resolvable");
            return;
        };
        let emitted =
            std::sync::Arc::new(cairn_core_base::services::testing::CapturingEmitter::new());
        let orch = orchestrator_with_services(
            &fx,
            cairn_core::surface_testing::surface_ports(),
            cairn_core_base::services::testing::TestServicesBuilder::new()
                .with_emitter(emitted.clone())
                .build(),
        )
        .await;
        seed_publisher_agent(&orch).await;
        let batch = bind_adoptable_batch(
            &orch,
            &fx,
            "run-feature",
            FEATURE_JOB,
            "22345678-1234-1234-1234-123456789abc",
        )
        .await;
        let items = serde_json::json!([{
            "header": "edit", "body": "", "succeeded": true, "suspended": false,
            "exitCode": 0, "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 1
        }]);
        let settled = cairn_core::internal::runs::batches::settlement::testing::settle_routed_result(
            &orch,
            &batch.id,
            &batch.persisted,
            1,
            CellOutcome::Completed {
                request_id: batch.id.clone(),
                attempt_id: batch.attempt.clone(),
                exit_code: Some(0),
                output: items.to_string(),
                timed_out: false,
                metadata: serde_json::from_value(serde_json::json!({
                    "slotId": "home", "cellEpoch": 7, "startedAtUnixMs": 1, "finishedAtUnixMs": 2
                }))
                .unwrap(),
                mutation_delta: Some(Box::new(cairn_common::executor_protocol::MutationDelta {
                    base_commit: batch.base.clone(),
                    delta_commit: fx.delta.delta_commit.clone(),
                    upload_receipt: None,
                })),
                sandbox_denials: Vec::new(),
                tracked_modifications: None,
                node_scratch: None,
            },
        )
        .await;
        let text = settled_envelope(settled);
        let landed = fx.bookmark();
        assert!(
            text.contains(&format!("Committed changes ({landed}) +2/-1")),
            "{text}"
        );

        let rows = orch
            .db
            .local
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT file_path, status, additions, deletions FROM file_changes
                             WHERE job_id = ?1 ORDER BY file_path",
                            (FEATURE_JOB,),
                        )
                        .await?;
                    let mut out = Vec::new();
                    while let Some(row) = rows.next().await? {
                        out.push((row.text(0)?, row.text(1)?, row.opt_i64(2)?, row.opt_i64(3)?));
                    }
                    Ok(out)
                })
            })
            .await
            .unwrap();
        assert_eq!(
            rows,
            vec![
                (
                    "added.rs".to_string(),
                    "added".to_string(),
                    Some(1),
                    Some(0)
                ),
                (
                    "mine.rs".to_string(),
                    "modified".to_string(),
                    Some(1),
                    Some(1)
                ),
            ]
        );
        let expected = serde_json::json!({"filesChanged": 2, "additions": 2, "deletions": 1});
        let summaries = cairn_core_base::diff::execution_change_summaries(&orch.db.local, "exec-1")
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(&summaries[FEATURE_JOB]).unwrap(),
            expected
        );
        let node = cairn_core_base::diff::node_change_summary(&orch.db.local, FEATURE_JOB)
            .await
            .unwrap();
        assert_eq!(serde_json::to_value(&node).unwrap(), expected);
        let announced: Vec<_> = emitted
            .events_named("db-change")
            .into_iter()
            .filter(|payload| payload["table"] == "file_changes")
            .collect();
        assert_eq!(announced.len(), 1, "{announced:?}");
        assert_eq!(announced[0]["jobId"], FEATURE_JOB);
        assert_eq!(announced[0]["executionId"], "exec-1");
    }

    #[cfg(test)]
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_failed_committing_batch_publishes_its_edits_and_reports_both() {
        use cairn_core_base::git::commit_report::run_commit_sha;

        let item = |header: &str, exit_code: i32| {
            serde_json::json!({
                "header": header, "body": "", "succeeded": exit_code == 0, "suspended": false,
                "exitCode": exit_code, "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 1
            })
        };
        let timed_out = serde_json::json!({
            "header": "edit && sleep 99", "body": "", "succeeded": false, "suspended": false,
            "timedOut": true, "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 1
        });
        let unstarted = serde_json::json!({
            "header": "missing", "body": "Command could not start: spawn missing: not found",
            "succeeded": false, "suspended": false,
            "startedAtUnixMs": 1, "finishedAtUnixMs": 1, "durationMs": 0
        });
        let cases = [
            (
                "one item that edits then exits 1",
                vec![item("edit && exit 1", 1)],
                1,
                Some(1),
                "1 of 1 item failed: item 1 exited 1.",
                None,
            ),
            (
                "an edit, then a failing gate, then an item never started",
                vec![item("edit", 0), item("gate", 1)],
                3,
                Some(1),
                "1 of 3 items failed: item 2 exited 1",
                Some("item 3 did not run"),
            ),
            (
                "an item that could not start beside one that edits",
                vec![unstarted, item("edit", 0)],
                2,
                Some(1),
                "1 of 2 items failed: item 1 failed.",
                None,
            ),
            (
                "one item that edits then times out",
                vec![timed_out],
                1,
                None,
                "1 of 1 item failed: item 1 ",
                Some("timed out"),
            ),
        ];
        for (label, items, item_count, exit_code, opening, also) in cases {
            let Some(fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
                eprintln!("skipping a_failed_committing_batch_publishes: jj not resolvable");
                return;
            };
            let orch = orchestrator(&fx).await;
            seed_publisher_agent(&orch).await;
            let batch = bind_adoptable_batch(
                &orch,
                &fx,
                "run-feature",
                FEATURE_JOB,
                "12345678-1234-1234-1234-123456789abc",
            )
            .await;
            let settled = cairn_core::internal::runs::batches::settlement::testing::settle_routed_result(
                &orch,
                &batch.id,
                &batch.persisted,
                item_count,
                CellOutcome::Completed {
                    request_id: batch.id.clone(),
                    attempt_id: batch.attempt.clone(),
                    exit_code,
                    output: serde_json::to_string(&items).unwrap(),
                    timed_out: false,
                    metadata: serde_json::from_value(serde_json::json!({
                        "slotId": "home", "cellEpoch": 7, "startedAtUnixMs": 1, "finishedAtUnixMs": 2
                    }))
                    .unwrap(),
                    mutation_delta: Some(Box::new(cairn_common::executor_protocol::MutationDelta {
                        base_commit: batch.base.clone(),
                        delta_commit: fx.delta.delta_commit.clone(),
                        upload_receipt: None,
                    })),
                    sandbox_denials: Vec::new(),
                    tracked_modifications: None,
                    node_scratch: None,
                },
            )
            .await;
            let verdict = settled.verdict.clone();
            assert_ne!(verdict, detached::SUCCEEDED_VERDICT, "{label}");
            let envelope: cairn_common::read::RunBatchEnvelope =
                serde_json::from_str(&settled_envelope(settled)).unwrap();
            assert!(envelope.is_error(), "{label}");
            let text = envelope.text.clone();
            assert!(text.starts_with(opening), "{label}: {text}");
            if let Some(also) = also {
                let headline = text.lines().next().unwrap_or_default();
                assert!(headline.contains(also), "{label}: {text}");
            }

            let landed = fx.bookmark();
            assert_eq!(
                git_stdout(&fx.repository, &["rev-parse", &format!("{landed}^")]),
                fx.base,
                "{label}: exactly one commit landed on the base"
            );
            assert_eq!(
                git_stdout(&fx.repository, &["diff", "--name-only", &fx.base, &landed]),
                "mine.rs",
                "{label}"
            );
            assert_eq!(fx.blob(&landed, "mine.rs"), "the batch's work", "{label}");
            assert!(
                text.contains(&format!(
                    "\u{26a0}\u{fe0f} Committed changes ({landed}) +1/-1 — despite item failure"
                )),
                "{label}: {text}"
            );
            assert!(!text.contains("\u{2713} Committed"), "{label}: {text}");
            assert_eq!(run_commit_sha(&text).as_deref(), Some(landed.as_str()));

            detached::settle_answered_inline(&orch, &orch.db.local, &batch.id, &verdict, &text)
                .await;
            let row = detached::load(&orch.db.local, &batch.id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(row.commit_id.as_deref(), Some(landed.as_str()), "{label}");
            assert_eq!(
                row.verdict.as_deref(),
                Some(verdict.as_str()),
                "{label}: the persisted verdict stays a failure"
            );
            assert!(
                BatchAnswer::from_envelope(serde_json::to_string(&envelope).unwrap()).is_error,
                "{label}"
            );
        }
    }

    #[cfg(test)]
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn an_unreadable_result_says_whether_its_commit_is_on_the_branch() {
        use cairn_core_base::git::commit_report::run_commit_sha;

        for landed in [false, true] {
            let Some(fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
                eprintln!("skipping an_unreadable_result_says_whether: jj not resolvable");
                return;
            };
            let orch = orchestrator(&fx).await;
            seed_publisher_agent(&orch).await;
            let batch = bind_adoptable_batch(
                &orch,
                &fx,
                "run-feature",
                FEATURE_JOB,
                "32345678-1234-1234-1234-123456789abc",
            )
            .await;
            let before = fx.bookmark();
            let outcome = |output: String| CellOutcome::Completed {
                request_id: batch.id.clone(),
                attempt_id: batch.attempt.clone(),
                exit_code: Some(0),
                output,
                timed_out: false,
                metadata: serde_json::from_value(serde_json::json!({
                    "slotId": "home", "cellEpoch": 7, "startedAtUnixMs": 1, "finishedAtUnixMs": 2
                }))
                .unwrap(),
                mutation_delta: Some(Box::new(cairn_common::executor_protocol::MutationDelta {
                    base_commit: batch.base.clone(),
                    delta_commit: fx.delta.delta_commit.clone(),
                    upload_receipt: None,
                })),
                sandbox_denials: Vec::new(),
                tracked_modifications: None,
                node_scratch: None,
            };
            let settle = |output: String| {
                settle_adopted_result_for_test(
                    &orch,
                    &batch.id,
                    &batch.persisted,
                    0,
                    outcome(output),
                    "fake executor",
                )
            };
            let readable = serde_json::json!([{
                "header": "true", "body": "", "succeeded": true, "suspended": false,
                "exitCode": 0, "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 1
            }])
            .to_string();
            if landed {
                let (text, verdict) = settle(readable.clone()).await;
                assert_eq!(verdict, detached::SUCCEEDED_VERDICT, "{text}");
                assert_ne!(fx.bookmark(), before);
            }
            let head = fx.bookmark();

            let (text, verdict) = settle("not json".into()).await;

            assert_eq!(
                fx.bookmark(),
                head,
                "an unreadable result publishes nothing"
            );
            assert!(text.contains("result could not be read back"), "{text}");
            if landed {
                assert_eq!(verdict, "its outcome is unknown");
                assert_eq!(run_commit_sha(&text).as_deref(), Some(head.as_str()));
                assert!(text.contains("do not re-run it to commit them"), "{text}");
                assert!(!text.contains("could not be published"), "{text}");
                assert!(!text.contains("Nothing"), "{text}");
            } else {
                assert_eq!(
                    verdict,
                    "its commands ran but their changes could not be published"
                );
                assert_eq!(run_commit_sha(&text), None);
                assert!(
                    text.contains("Nothing the batch made is on the branch"),
                    "{text}"
                );
                assert!(text.contains("re-run it with its commit_msg"), "{text}");
            }

            let db = &orch.db.local;
            cancel::cancel_batch(&orch, db, &batch.id, "operator", std::time::Duration::ZERO).await;
            for output in ["not json".to_string(), readable] {
                db.execute(
                    "UPDATE run_batch_detached SET late_report=NULL WHERE request_id=?1",
                    (batch.id.clone(),),
                )
                .await
                .unwrap();
                assert!(
                    cairn_core::internal::runs::batches::adopted::parked_cancel_testing::report_late(
                        &orch,
                        db,
                        &batch.id,
                        &outcome(output.clone()),
                    )
                    .await
                );
                let row = detached::load(db, &batch.id).await.unwrap().unwrap();
                assert_eq!(row.state, detached::DetachedState::Lost);
                let notice =
                    detached::late_notice_sentence(&row, row.late_report.as_ref().unwrap());
                assert_eq!(
                    notice.contains("its result could not be read back"),
                    output == "not json",
                    "{notice}"
                );
                assert!(!notice.contains("succeeded"), "{notice}");
                let named = format!("landed on its branch as {}", &head[..12]);
                assert_eq!(notice.contains(&named), landed, "{notice}");
                assert_eq!(notice.contains("was not published"), !landed, "{notice}");
                assert_eq!(
                    notice.contains("its commit was discarded"),
                    !landed,
                    "{notice}"
                );
            }
        }
    }

    pub async fn finish_adopted_batch(
        orch: &Orchestrator,
        batch: &AdoptableBatch,
        delta: &str,
    ) -> (String, String) {
        let output = serde_json::to_string(&serde_json::json!([{
            "header": "true", "body": "", "succeeded": true, "suspended": false,
            "exitCode": 0, "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 1
        }]))
        .unwrap();
        let (text, verdict) = settle_adopted_result_for_test(
            orch,
            &batch.id,
            &batch.persisted,
            0,
            CellOutcome::Completed {
                request_id: batch.id.clone(),
                attempt_id: batch.attempt.clone(),
                exit_code: Some(0),
                output,
                timed_out: false,
                metadata: serde_json::from_value(serde_json::json!({
                    "slotId": "home", "cellEpoch": 7, "startedAtUnixMs": 1, "finishedAtUnixMs": 2
                }))
                .unwrap(),
                mutation_delta: Some(Box::new(cairn_common::executor_protocol::MutationDelta {
                    base_commit: batch.base.clone(),
                    delta_commit: delta.into(),
                    upload_receipt: None,
                })),
                sandbox_denials: Vec::new(),
                tracked_modifications: None,
                node_scratch: None,
            },
            "fake executor",
        )
        .await;
        detached::settle_answered_inline(orch, &orch.db.local, &batch.id, &verdict, &text).await;
        ledger::testing::seed_end(
            &orch.db.local,
            &batch.id,
            ledger::End::Answered,
            None,
            chrono::Utc::now().timestamp_millis(),
        )
        .await;
        (text, verdict)
    }

    pub async fn verify_queued_grant_binding() {
        let completed_items: Vec<cairn_common::executor_protocol::ProcessBatchItemOutcome> =
            serde_json::from_value(serde_json::json!([{
                "header": "true", "body": "", "succeeded": true, "suspended": false,
                "exitCode": 0, "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 1
            }]))
            .unwrap();
        let completed_output = serde_json::to_string(&completed_items).unwrap();
        let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
            eprintln!(
                "skipping a_queued_committing_batch_binds_after_sibling_write_and_recovers_its_grant_base: jj not resolvable"
            );
            return;
        };
        let orch = orchestrator(&fx).await;
        seed_publisher_agent(&orch).await;
        let origin = tempfile::tempdir().unwrap();
        git(origin.path(), &["init", "-q", "--bare", "-b", "main"]);
        git(
            &fx.repository,
            &["remote", "add", "origin", &origin.path().to_string_lossy()],
        );
        git(&fx.repository, &["push", "-q", "origin", "main"]);
        let observed = cairn_core_base::jj::fetch_origin_observation(fx.store(), "main")
            .unwrap()
            .expect("origin holds the pushed default branch");
        assert_eq!(observed, fx.base);
        cairn_core_base::jj::record_default_origin_observation(
            &fx.jj,
            fx.store(),
            "main",
            &observed,
        )
        .unwrap();
        orch.db
            .local
            .execute(
                "INSERT INTO merge_requests
                   (id, job_id, project_id, issue_id, title, source_branch, target_branch,
                    status, github_state, opened_at, updated_at)
                 VALUES ('mr-feature', ?1, 'project', 'issue-1', 'PR', 'feature', 'main',
                    'open', 'OPEN', 1, 1)",
                (FEATURE_JOB.to_string(),),
            )
            .await
            .unwrap();
        let origin_tip = || {
            git_stdout(
                origin.path(),
                &[
                    "for-each-ref",
                    "--format=%(objectname)",
                    "refs/heads/feature",
                ],
            )
        };

        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: fx.home().to_string_lossy().into_owned(),
            run_id: Some("run-feature".into()),
            tool: "run".into(),
            tool_use_id: Some("own-call".into()),
            payload: serde_json::json!({"commands":[{"command":"true"}],"commit_msg":"the batch"}),
            origin: None,
            callback_id: None,
        };
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            std::time::Duration::from_secs(120),
            std::time::Duration::from_secs(5),
            std::time::Duration::from_secs(180),
            None,
        );
        let control = BatchControl::with_request_id(&fx.request.request_id, true);
        let _live = detached::LiveBatch::claim(&control);
        let captured = resolve_provisional_for_batch(&orch, &request, &control, true, deadlines)
            .await
            .expect("capture and durable admission");
        let row = detached::load(&orch.db.local, &control.request_id)
            .await
            .unwrap()
            .expect("its authority is durable");
        assert_eq!(row.reason, detached::INLINE_CAPTURE);
        assert!(!row.holds_branch);
        assert_eq!(row.state, detached::DetachedState::Parked);
        let mut bound_request = fx.request.clone();
        let repository_before = serde_json::to_value(&bound_request.repository).unwrap();
        use cairn_common::executor_protocol::{ExecutorMessage, ProcessBatch, ProcessSandboxMode};
        let mut persisted =
            PersistedSettlement::for_test(Some("the batch"), Some(bound_request.clone()), None)
                .publishing_to_for_test("project", &fx.repository, fx.store(), "feature", &fx.base);
        persisted.set_callback_for_test(&request);
        control.set_persisted(persisted);
        let fence = cairn_common::executor_protocol::ResidencyFence {
            holder: cairn_common::executor_protocol::ResidencyHolder::Job {
                job_id: FEATURE_JOB.into(),
            },
            incarnation_id: "home-incarnation".into(),
            cell_epoch: 7,
        };
        let cell: cairn_common::executor_protocol::PersistentCellState =
            serde_json::from_value(serde_json::json!({
                "sizeBytes": 0, "classCompletions": [], "executorId": cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
                "projectId": "project", "slotId": "home", "path": "/cells/home",
                "workspaceName": "home", "repository": "repository", "authorityPath": "/authority/home",
                "lifecycle": "active", "cellEpoch": 7, "lastSealedCommit": fx.base,
                "lastUsedUnixMs": 1, "occupancy": {},
                "residency": {
                    "holder": fence.holder, "repository": bound_request.repository,
                    "incarnationId": fence.incarnation_id, "currentBaseCommit": fx.base,
                    "phase": "active", "lastHeartbeatUnixMs": 1, "reclaimDeadlineUnixMs": 0,
                    "deathPolicy": {"heartbeatTimeoutMs": 30000, "reclaimGraceMs": 10000},
                    "footprint": {"memoryBytes": 0, "diskGrowthBytes": 0}, "stateRevision": 1, "events": []
                }
            })).unwrap();
        assert!(fence.is_active_among("project", [&cell]));
        let batch = ProcessBatch {
            bucket_projection: None,
            grant_widening: None,
            preview: None,
            files: Vec::new(),
            runtime_packages: Vec::new(),
            sequential: true,
            stop_on_error: true,
            sandbox_mode: ProcessSandboxMode::Unconfined,
            timeout_bases: Vec::new(),
            items: vec![serde_json::from_value(serde_json::json!({
                "header": "true", "streamId": "stream:0", "program": "",
                "args": ["true"], "timeoutMs": 30000
            }))
            .unwrap()],
            runner_context_id: None,
            execution_residency: Some(fence.clone()),
            containment: None,
            node_scratch: None,
        };
        bound_request.pinned_executor_id =
            Some(cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID.into());
        bound_request.timeout_ms = 30_000;
        let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
        let generation = orch.fleet.attach_announced_executor(sender);
        assert!(orch.fleet.set_executor_snapshot(
            cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
            generation,
            cairn_common::executor_protocol::FleetSnapshot {
                cells: vec![cell.clone()],
                ..Default::default()
            },
            Default::default(),
        ));
        let submitting = cairn_common::task::spawn({
            let (orch, routed, control) = (orch.clone(), bound_request.clone(), control.clone());
            async move {
                orch.fleet
                    .submit_bound_for_test(
                        &orch,
                        routed,
                        batch,
                        &control.fleet_grant_binding(&orch),
                    )
                    .await
            }
        });
        let entry_id = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                match machine
                    .recv()
                    .await
                    .expect("fake executor remains attached")
                {
                    ExecutorMessage::Offer { entry_id, summary } => {
                        break (entry_id, summary.reservation);
                    }
                    ExecutorMessage::Granted { .. } => panic!("cannot grant before claim"),
                    _ => {}
                }
            }
        })
        .await;
        let (entry_id, claimed_reservation) = match entry_id {
            Ok(offered) => offered,
            Err(error) => {
                if submitting.is_finished() {
                    let executed = submitting.await.unwrap();
                    panic!("batch ended before offer: {:?}", executed.outcome);
                }
                panic!(
                    "batch is not offered ({error}); queue: {:?}",
                    orch.fleet.snapshot().queued_requests
                );
            }
        };
        assert!(
            !control.holds_branch(),
            "an offered but unclaimed batch holds nothing"
        );
        let sibling_write = super::super::write::handle_write(&orch, &McpCallbackRequest {
            tool: "write".into(),
            payload: serde_json::json!({
                "commit_msg": "sibling while queued",
                "changes": [{"target": "file:sibling.rs", "mode": "create", "payload": {"content": "sibling\n"}}]
            }),
            ..request.clone()
        }).await;
        let sibling_report: serde_json::Value = serde_json::from_str(&sibling_write).unwrap();
        assert!(
            sibling_report
                .get("failures")
                .is_none_or(|failures| failures.as_array().is_some_and(Vec::is_empty)),
            "{sibling_write}"
        );
        let sibling_head = fx.bookmark();
        assert_ne!(sibling_head, captured.commit_id, "{sibling_write}");
        assert_eq!(fx.blob(&sibling_head, "sibling.rs"), "sibling");
        fx.delta.delta_commit = sibling_head.clone();
        assert_eq!(
            orch.db
                .local
                .query_one("SELECT COUNT(*) FROM held_publications", (), |row| row
                    .i64(0),)
                .await
                .unwrap(),
            0
        );

        let (_, delta) = absorbing_delta(&fx, &[("after-grant.rs", "new work\n")]);
        let tree = git_stdout(
            &fx.repository,
            &["rev-parse", &format!("{}^{{tree}}", delta.delta_commit)],
        );
        let child = git_stdout(
            &fx.repository,
            &[
                "commit-tree",
                &tree,
                "-p",
                &sibling_head,
                "-m",
                "bound batch",
            ],
        );
        fx.delta = cairn_common::executor_protocol::MutationDelta {
            base_commit: sibling_head.clone(),
            delta_commit: child,
            upload_receipt: None,
        };
        let holder = orch
            .acquire_jj_store_lock_with_timeout(
                fx.store(),
                cairn_core::internal::orchestrator::StoreLockClass::Foreground,
                "acceptance holder",
                Some(std::time::Duration::from_secs(2)),
            )
            .await
            .unwrap();
        let waiter = cairn_common::task::spawn({
            let orch = orch.clone();
            let store = fx.store().to_path_buf();
            async move {
                orch.acquire_jj_store_lock_with_timeout(
                    &store,
                    cairn_core::internal::orchestrator::StoreLockClass::Foreground,
                    "acceptance waiter",
                    Some(std::time::Duration::from_secs(3)),
                )
                .await
                .unwrap()
            }
        });
        assert!(
            orch.wait_for_store_lock_waiter(
                fx.store(),
                "acceptance waiter",
                std::time::Duration::from_secs(2)
            )
            .await
        );
        orch.fleet.handle_executor_message(
            cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::Claim { entry_id },
        );
        assert!(
            orch.wait_for_store_lock_waiter(
                fx.store(),
                "run batch grant",
                std::time::Duration::from_secs(2)
            )
            .await,
            "the claimed bind participates in the fair queue"
        );
        drop(holder);
        drop(waiter.await.unwrap());
        bound_request = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                match machine
                    .recv()
                    .await
                    .expect("fake executor remains attached")
                {
                    ExecutorMessage::Granted { request, batch, .. } => {
                        assert_eq!(batch.unwrap().execution_residency, Some(fence.clone()));
                        assert_eq!(
                            cell.residency.as_ref().unwrap().current_base_commit,
                            captured.commit_id
                        );
                        assert_ne!(
                            request.base_commit,
                            cell.residency.as_ref().unwrap().current_base_commit
                        );
                        break request;
                    }
                    ExecutorMessage::Lost { .. } | ExecutorMessage::Offer { .. } => {
                        panic!("bounded fair handoff must keep the original claim")
                    }
                    ExecutorMessage::ResidencyRequest { .. } => {
                        panic!("head advance must not reacquire the home")
                    }
                    _ => {}
                }
            }
        })
        .await
        .expect("the machine receives the bound request");
        let ordinary = finish_exported_landing(&orch, fx.store(), "feature", &sibling_head).await;
        let refusal = ordinary.expect_err("a granted batch still holds ordinary publication");
        assert!(refusal.contains("granted"), "{refusal}");
        assert_eq!(origin_tip(), sibling_head);
        orch.fleet.handle_executor_message(
            cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::Result {
                request_id: bound_request.request_id.clone(),
                attempt_id: bound_request.attempt_id.clone(),
                outcome: CellOutcome::Completed {
                    request_id: bound_request.request_id.clone(),
                    attempt_id: bound_request.attempt_id.clone(),
                    exit_code: Some(0),
                    output: completed_output.clone(),
                    timed_out: false,
                    metadata: serde_json::from_value(serde_json::json!({
                        "slotId": "home", "cellEpoch": 7,
                        "startedAtUnixMs": 1, "finishedAtUnixMs": 2
                    }))
                    .unwrap(),
                    mutation_delta: Some(Box::new(fx.delta.clone())),
                    sandbox_denials: Vec::new(),
                    tracked_modifications: None,
                    node_scratch: None,
                },
            },
        );
        let executed = submitting.await.unwrap();
        assert!(
            control.holds_branch(),
            "the branch remains held until publication"
        );
        assert_ne!(captured.commit_id, bound_request.base_commit);
        assert_eq!(bound_request.base_commit, sibling_head);
        assert_eq!(
            serde_json::to_value(&bound_request.repository).unwrap(),
            repository_before
        );
        assert_eq!(bound_request.resource_reservation, claimed_reservation);
        let recorded = orch
            .db
            .local
            .query_text(
                "SELECT settlement_json FROM run_batch_detached WHERE request_id=?1",
                (control.request_id.clone(),),
            )
            .await
            .unwrap()
            .unwrap();
        let persisted: PersistedSettlement = serde_json::from_str(&recorded).unwrap();
        assert!(persisted.granted_ms.is_some());
        assert_eq!(persisted.bound_commit_for_test().unwrap(), sibling_head);
        let attribution = serde_json::to_value(&persisted).unwrap();
        assert_eq!(attribution["compile_coordinates"]["head"], sibling_head);
        assert_eq!(attribution["compile_coordinates"]["base"], fx.base);
        assert_eq!(attribution["compile_coordinates"]["base_ref"], "main");
        assert_eq!(attribution["compile_attempt"], bound_request.attempt_id);
        assert_eq!(
            persisted.routed_request.as_ref().unwrap().base_commit,
            sibling_head
        );
        let context = cairn_core_base::run_context::lookup_run_by_id(&orch.db.local, "run-feature")
            .await
            .unwrap();
        let mut settlement = RunBatchSettlement {
            compile_coordinates: None,
            compile_attempt: None,
            cited: None,
            request: request.clone(),
            run_context: Some(context),
            commit_msg: Some("the batch".into()),
            verdict_only: false,
            revision_label: None,
            logical_resolution: Some(captured.clone()),
            snapshot_attribution: Default::default(),
            store_lock: Some(fx.store().to_path_buf()),
            routed_request: Some(fx.request.clone()),
            cwd: request.cwd.clone(),
            tool_use_id: "own-call".into(),
            cd_advisory: String::new(),
            interpreter_tip: None,
            vcs: None,
            status_before: None,
            marker_escape: None,
            node_scratch: None,
            scratch_affinity: None,
            node_default: None,
            default_clear_notice: None,
            machine_notes: Vec::new(),
            prior_publication: None,
            item_count: 1,
        };
        let settled_live = settle_bound_joined_batch(
            &orch,
            &mut settlement,
            &control,
            Ok(BatchAttempts {
                placed: PlacedBatch::Cell(
                    Box::new(executed.outcome),
                    BatchResidence::Home,
                    Box::default(),
                ),
                grant_without_result: executed.grant_without_result,
            }),
            None,
        )
        .await;
        assert_eq!(settled_live.verdict, "succeeded", "{}", settled_live.text);
        assert_eq!(
            settlement.logical_resolution.as_ref().unwrap().commit_id,
            sibling_head
        );
        assert_eq!(
            settlement.routed_request.as_ref().unwrap().base_commit,
            sibling_head
        );
        let live_head = fx.bookmark();
        assert_eq!(
            git_stdout(&fx.repository, &["rev-parse", &format!("{live_head}^")]),
            sibling_head
        );
        assert_eq!(fx.blob(&live_head, "after-grant.rs"), "new work");
        assert_eq!(fx.blob(&live_head, "sibling.rs"), "sibling");
        assert_eq!(
            origin_tip(),
            live_head,
            "live settlement publishes its own delta"
        );
        let target = &fx.target;
        fx.request = bound_request;

        cairn_core::internal::runs::batches::settlement::testing::release_branch(
            &orch,
            &settlement,
        )
        .await;
        let row = detached::load(&orch.db.local, &control.request_id)
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(
                row.state,
                detached::DetachedState::Parked | detached::DetachedState::Running
            ),
            "its call has not answered: {:?}",
            row.state
        );
        assert!(row.published_ms.is_some());
        assert!(!row.holds_branch, "a published batch holds no branch");
        let live = detached::live_state(&orch, &row);
        assert!(
            matches!(live, detached::LiveState::Published { .. }),
            "{live:?}"
        );
        assert!(
            !live.sentence().contains("publishing"),
            "{}",
            live.sentence()
        );
        assert!(
            cairn_core::internal::orchestrator::base_advance::inflight_run_batch_on_branch(
                &orch.db.local,
                FEATURE_JOB,
                "feature",
            )
            .await
            .unwrap()
            .is_none(),
            "no writer on the branch is held by a published batch"
        );
        let after =
            finish_exported_landing(&orch, &target.store_dir, &target.branch, &live_head).await;
        after.expect("the writer refused while the batch held the branch is now admitted");

        assert_eq!(
            cancel::cancel_batch(
                &orch,
                &orch.db.local,
                &control.request_id,
                "operator",
                std::time::Duration::ZERO,
            )
            .await,
            cancel::CancelReport::CheckWaitEnded
        );
        let ended = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            control.check_wait_ended(),
        )
        .await
        .expect("the call's check wait is told to end");
        assert_eq!(ended, "operator");
        assert_eq!(
            cancel::cancel_batch(
                &orch,
                &orch.db.local,
                &control.request_id,
                "a later caller",
                std::time::Duration::ZERO,
            )
            .await,
            cancel::CancelReport::CheckWaitEnded
        );
        assert_eq!(
            control.check_wait_ended().await,
            "operator",
            "the first principal is kept"
        );
        assert!(
            cairn_core::internal::runs::batches::settlement::testing::check_wait_ended(&ended)
                .contains("The commit above stands")
        );

        detached::settle_answered_inline(
            &orch,
            &orch.db.local,
            &control.request_id,
            "succeeded",
            "✓ Committed changes\n\nwhen:write checks pending after 120s",
        )
        .await;
        let settled = detached::load(&orch.db.local, &control.request_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(settled.state, detached::DetachedState::Settled);
        assert!(settled
            .output
            .as_deref()
            .is_some_and(|output| output.contains("when:write checks pending")));

        let mut restarted_request = fx.request.clone();
        restarted_request.request_id = "restart-bound".into();
        restarted_request.attempt_id = "restart-attempt".into();
        restarted_request.base_commit = live_head.clone();
        let restarting = BatchControl::with_request_id(&restarted_request.request_id, true);
        let provisional = resolve_provisional_for_batch(
            &orch,
            &request,
            &restarting,
            true,
            CallDeadlines::for_request(tokio::time::Instant::now(), &request),
        )
        .await
        .unwrap();
        let (mut sibling_request, sibling_delta) =
            absorbing_delta(&fx, &[("restart-sibling.rs", "sibling\n")]);
        sibling_request.request_id = "restart-sibling".into();
        sibling_request.attempt_id = "restart-sibling-attempt".into();
        let sibling_publication = publish_delta(
            &orch,
            &fx,
            &sibling_request,
            &sibling_delta,
            "restart sibling",
        )
        .await
        .unwrap();
        let restart_sibling = expect_landed(sibling_publication);
        bind_publication_batch(&orch, &fx, &request, &restarting, &mut restarted_request).await;
        assert_ne!(provisional.commit_id, restarted_request.base_commit);
        assert_eq!(restarted_request.base_commit, restart_sibling.head);
        let stored = orch
            .db
            .local
            .query_text(
                "SELECT settlement_json FROM run_batch_detached WHERE request_id=?1",
                (restarting.request_id.clone(),),
            )
            .await
            .unwrap()
            .unwrap();
        let persisted: PersistedSettlement = serde_json::from_str(&stored).unwrap();
        let attribution = serde_json::to_value(&persisted).unwrap();
        assert_eq!(
            attribution["compile_coordinates"]["head"],
            restart_sibling.head
        );
        assert_eq!(attribution["compile_coordinates"]["base"], fx.base);
        assert_eq!(attribution["compile_attempt"], restarted_request.attempt_id);
        fx.delta = sibling_delta;
        let (_, result_delta) = absorbing_delta(&fx, &[("restart-result.rs", "adopted\n")]);
        let tree = git_stdout(
            &fx.repository,
            &[
                "rev-parse",
                &format!("{}^{{tree}}", result_delta.delta_commit),
            ],
        );
        let restarted_delta = git_stdout(
            &fx.repository,
            &[
                "commit-tree",
                &tree,
                "-p",
                &restart_sibling.head,
                "-m",
                "restart result",
            ],
        );
        let restarted_id = restarting.request_id.clone();
        drop(restarting);
        let metadata = serde_json::from_value(serde_json::json!({
            "slotId": "home", "cellEpoch": 7, "startedAtUnixMs": 1, "finishedAtUnixMs": 2
        }))
        .unwrap();
        let (text, verdict) = settle_adopted_result_for_test(
            &orch,
            &restarted_id,
            &persisted,
            0,
            CellOutcome::Completed {
                request_id: restarted_id.clone(),
                attempt_id: restarted_request.attempt_id.clone(),
                exit_code: Some(0),
                output: completed_output.clone(),
                timed_out: false,
                metadata,
                mutation_delta: Some(Box::new(cairn_common::executor_protocol::MutationDelta {
                    base_commit: restart_sibling.head.clone(),
                    delta_commit: restarted_delta,
                    upload_receipt: None,
                })),
                sandbox_denials: Vec::new(),
                tracked_modifications: None,
                node_scratch: None,
            },
            "fake executor",
        )
        .await;
        assert_eq!(verdict, "succeeded", "{text}");
        let adopted_head = fx.bookmark();
        assert_ne!(adopted_head, restart_sibling.head, "{text}");
        assert_eq!(fx.blob(&adopted_head, "restart-result.rs"), "adopted");
        assert_eq!(fx.blob(&adopted_head, "restart-sibling.rs"), "sibling");
        assert_eq!(
            git_stdout(&fx.repository, &["rev-parse", &format!("{adopted_head}^")]),
            restart_sibling.head
        );

        detached::settle_answered_inline(&orch, &orch.db.local, &restarted_id, &verdict, &text)
            .await;
        super::grant_timeout_tests::verify_grant_timeouts(fx, orch).await;
    }
}

#[cfg(test)]
mod slot_publication_tests {
    use super::*;
    use cairn_core::internal::runs::publication::testing::*;
    use cairn_core_base::jj::tests::git_stdout;

    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn an_unmoved_bookmark_publishes_the_sealed_delta_untouched() {
        let Some(fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
            eprintln!("skipping an_unmoved_bookmark_publishes_the_sealed_delta: jj not resolvable");
            return;
        };
        let orch = orchestrator(&fx).await;
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: fx.home().to_string_lossy().into_owned(),
            run_id: Some("run-feature".into()),
            tool: "run".into(),
            tool_use_id: None,
            payload: serde_json::json!({"commands":[{"command":"true"}],"commit_msg":"batch"}),
            origin: None,
            callback_id: None,
        };
        for verdict_only in [false, true] {
            let ambient = BatchControl::new(true);
            let mut persisted =
                PersistedSettlement::for_test(Some("ambient"), Some(fx.request.clone()), None);
            persisted.request.run_id = None;
            ambient.set_persisted(persisted);
            ambient.set_facts(BatchFacts {
                store_lock: verdict_only.then(|| fx.store().to_path_buf()),
                host: false,
                may_park: true,
                verdict_only,
                background: Background::Never,
            });
            let mut unchanged = fx.request.clone();
            ambient
                .bind_at_grant_for_test(&orch, &mut unchanged)
                .await
                .unwrap();
            ambient.accept_grant();
            assert_eq!(unchanged.base_commit, fx.request.base_commit);
            assert!(ambient.recorded_db().is_none());
            assert!(!ambient.holds_branch());
        }
        let control = BatchControl::with_request_id(&fx.request.request_id, true);
        resolve_provisional_for_batch(
            &orch,
            &request,
            &control,
            true,
            CallDeadlines::for_request(tokio::time::Instant::now(), &request),
        )
        .await
        .expect("a provisional resolution needs no resumable tool-call claim");
        assert!(!control.holds_branch());
        let mut first_request = fx.request.clone();
        bind_publication_batch(&orch, &fx, &request, &control, &mut first_request).await;

        orch.db
            .local
            .execute(
                "UPDATE jobs SET branch='feature' WHERE id=?1",
                (LATER_JOB.to_string(),),
            )
            .await
            .unwrap();
        let second_callback = McpCallbackRequest {
            run_id: Some("run-later".into()),
            ..request.clone()
        };
        let (mut second_request, second_delta) =
            absorbing_delta(&fx, &[("other.rs", "second batch\n")]);
        second_request.requesting_job_id = Some(LATER_JOB.into());
        let second_control = BatchControl::with_request_id(&second_request.request_id, true);
        let second_capture = resolve_provisional_for_batch(
            &orch,
            &second_callback,
            &second_control,
            true,
            CallDeadlines::for_request(tokio::time::Instant::now(), &second_callback),
        )
        .await
        .expect("a foreign committing hold does not prevent capture");
        assert_eq!(second_capture.commit_id, fx.base);
        assert!(!second_control.holds_branch());
        bind_publication_batch(
            &orch,
            &fx,
            &second_callback,
            &second_control,
            &mut second_request,
        )
        .await;
        assert!(
            detached::load(&orch.db.local, &second_control.request_id)
                .await
                .unwrap()
                .unwrap()
                .holds_branch
        );

        let first = publish_delta(&orch, &fx, &fx.request, &fx.delta, "the batch").await;
        assert!(
            matches!(first, Err(SlotPublicationError::Held { .. })),
            "{first:?}"
        );
        assert_eq!(fx.bookmark(), fx.base);
        detached::settle_answered_inline(
            &orch,
            &orch.db.local,
            &control.request_id,
            "ok",
            "delta held",
        )
        .await;

        let prepared = prepare_slot_publication(
            &orch,
            &fx.target,
            &second_request,
            &second_delta,
            "second batch",
            None,
        )
        .await
        .expect("the second batch prepares");
        let (drained, second) = delta_barrier(
            &orch,
            Some(fx.store()),
            "second concurrent batch",
            true,
            own_delta(
                &fx,
                &second_request,
                &second_delta,
                "second batch",
                prepared,
            ),
        )
        .await;
        assert_eq!(
            drained
                .iter()
                .filter(|entry| matches!(entry, held::Drained::Landed(_)))
                .count(),
            1
        );
        held::settle_drained(
            &orch,
            drained,
            cairn_core::internal::orchestrator::BatchAdmission::None,
        )
        .await;
        let first_head = landed_head(&orch, &fx.request.attempt_id).await;
        let landed = expect_landed(second.expect("second publication drains the first batch"));
        assert_eq!(
            git_stdout(&fx.repository, &["rev-parse", &format!("{}^", landed.head)]),
            first_head
        );
        assert_eq!(fx.blob(&landed.head, "mine.rs"), "the batch's work");
        assert_eq!(fx.blob(&landed.head, "other.rs"), "second batch");
        detached::settle_answered_inline(
            &orch,
            &orch.db.local,
            &second_control.request_id,
            "ok",
            "published",
        )
        .await;

        assert_eq!(
            git_stdout(&fx.repository, &["rev-parse", &format!("{first_head}^")]),
            fx.base
        );
        assert_eq!(
            git_stdout(
                &fx.repository,
                &[
                    "diff-tree",
                    "--no-commit-id",
                    "--name-only",
                    "-r",
                    &first_head
                ]
            ),
            "mine.rs"
        );
    }
}

#[cfg(test)]
mod page_call_tests {
    use super::*;

    fn script(program: &str, args: &[&str], stdin: Option<&str>) -> RunSpec {
        RunSpec::Script {
            admission: None,
            program: program.into(),
            args: args.iter().map(|arg| arg.to_string()).collect(),
            timeout: Some(20_000),
            stdin: stdin.map(str::to_string),
        }
    }

    #[test]
    fn a_page_call_runs_python_on_stdin_without_uv_and_nothing_but_its_programs() {
        for input in [
            script("uv", &["run", "-"], Some("print(1)")),
            script("python3", &["-c", "print(1)"], None),
        ] {
            match page_call_spec(input).unwrap() {
                RunSpec::Script {
                    admission: _,
                    program,
                    args,
                    stdin,
                    timeout,
                } => {
                    assert_eq!(program, "python3");
                    assert_eq!(args, ["-"]);
                    assert_eq!(stdin.as_deref(), Some("print(1)"));
                    assert_eq!(timeout, Some(20_000));
                }
                _ => panic!("a python item stays a script"),
            }
        }
        assert!(page_call_spec(script("bun", &["-e", "1"], None)).is_ok());
        for refused in [
            script("uv", &["run", "script.py"], None),
            script("matlab", &["-batch", "1"], None),
            script("node", &["-e", "1"], None),
        ] {
            assert!(page_call_spec(refused).is_err());
        }
    }

    #[test]
    fn a_page_call_asks_for_both_page_call_edges_and_its_programs() {
        let resolved = vec![
            ("a".to_string(), Ok(script("python3", &["-c", "1"], None))),
            (
                "b".to_string(),
                Ok(RunSpec::Shell {
                    admission: None,
                    command: "echo hi".into(),
                    timeout: None,
                    args: Vec::new(),
                }),
            ),
            ("c".to_string(), Ok(script("python3", &["-c", "2"], None))),
            ("d".to_string(), Err("unresolved".to_string())),
        ];
        let selector = page_call_selector(&resolved);
        assert_eq!(selector.page_call_programs, ["python3", "sh"]);
        assert_eq!(selector.name, None);
        let envelope = selector
            .containment
            .expect("a page call names its containment");
        assert!(envelope.is_page_call());
        let edges: Vec<_> = envelope.edges.iter().map(|edge| edge.edge).collect();
        assert_eq!(
            edges,
            [
                cairn_common::executor_protocol::EdgeId::PageCallFilesystemRead,
                cairn_common::executor_protocol::EdgeId::PageCallEgress
            ]
        );
        assert!(envelope.edges.iter().all(|edge| edge.maximum_disposition
            == cairn_common::executor_protocol::MaximumDisposition::Refused));
        envelope
            .matches_policy_mode(cairn_common::executor_protocol::PolicyMode::of(
                cairn_common::executor_protocol::ProcessSandboxMode::PageCall,
            ))
            .expect("the envelope describes the mode it runs under");
        assert!(envelope
            .matches_policy_mode(cairn_common::executor_protocol::PolicyMode::Confined)
            .is_err());
        assert_eq!(envelope.validate(), Ok(()));
    }
}

use cairn_common::read::run_failure_summary as failure_summary;
use hygiene::check_cd_commands;
#[cfg(test)]
use output::RunOutputBudget;
use output::{
    compose_run_output, failure_envelope, item_statuses, run_budget_for, run_envelope,
    run_envelope_with_data, run_input_refusal, run_structure_bytes,
};
use process::run_one;
use resolve::resolve_run_item;
use types::ItemOutcome;
pub(crate) use types::RunSpec;

pub(crate) const UNPARKED_HOST_BATCH_WHY: &str = "This call had no `run` tool call of its own to suspend on, so it had to answer inside the window its transport waits for. A `cairn.run` from @cairn/sdk inside a shell or script item is the usual case; two byte-identical `run` calls issued together are the other. Make the call as a top-level `run` item to let it run to its declared timeout.";

pub(crate) const RUN_STOPPED_REASON: &str = "the run that called it was stopped before it answered";

// WHY: a stop only marks the suspension row, so a suspended host batch has to poll for it.
const HOST_BATCH_STOP_POLL: std::time::Duration = std::time::Duration::from_secs(1);

fn batch_execution_budget_ms(
    resolved: &[(String, Result<RunSpec, String>)],
    sequential: bool,
) -> u32 {
    let budgets: Vec<u32> = resolved
        .iter()
        .filter_map(|(_, spec)| match spec {
            Ok(RunSpec::Shell { timeout, .. } | RunSpec::Script { timeout, .. }) => {
                Some(clamp_run_item_timeout_ms(*timeout))
            }
            _ => None,
        })
        .collect();
    if budgets.is_empty() {
        return RUN_BATCH_CEILING_MS;
    }
    let budget = if sequential {
        budgets
            .into_iter()
            .fold(0u32, |total, ms| total.saturating_add(ms))
    } else {
        budgets.into_iter().max().unwrap_or(RUN_BATCH_CEILING_MS)
    };
    budget.min(RUN_BATCH_CEILING_MS)
}

// WHY: read from the payload, not the resolved items: `apply_run_item_timeouts` fills an
// omitted bound with the clamp, which would read as a declared six hours.
fn declared_items(
    payload: &RunPayload,
) -> impl Iterator<Item = cairn_common::run_contract::DeclaredItem> + '_ {
    payload
        .commands
        .iter()
        .map(|item| cairn_common::run_contract::DeclaredItem {
            timeout_ms: item.timeout.map(u64::from),
            host_clamped: cairn_common::run_contract::is_host_clamped_item(
                item.repl.is_some(),
                item.target.as_deref(),
            ),
        })
}

fn timeout_summary(payload: &RunPayload) -> String {
    use cairn_common::duration::format_timeout_ms;
    use cairn_common::run_contract::{declared_need, RUN_GRACE_WINDOW_MS};

    let mut lines = Vec::new();
    let mut tree_bound = true;
    let mut short_tree_bound = false;
    let items = declared_items(payload);
    for (index, (item, declared)) in payload.commands.iter().zip(items).enumerate() {
        let is_tree = item.repl.is_none()
            && (item.command.is_some()
                || item.code.is_some()
                || cairn_common::run_contract::is_skill_script(item.target.as_deref()));
        tree_bound &= is_tree;
        let Some(requested) = declared
            .timeout_ms
            .or_else(|| is_tree.then_some(u64::from(RUN_BATCH_CEILING_MS)))
        else {
            continue;
        };
        let cap = if declared.host_clamped {
            RUN_GRACE_WINDOW_MS
        } else {
            u64::from(RUN_BATCH_CEILING_MS)
        };
        let effective = requested.min(cap);
        // WHY: a bound this small is usually seconds sent as milliseconds.
        let short = effective < 10_000;
        short_tree_bound |= is_tree && short;
        if effective == requested && !short {
            continue;
        }
        let label = if payload.commands.len() == 1 {
            "Timeout".into()
        } else {
            format!("Item {} timeout", index + 1)
        };
        let effective_text = format_timeout_ms(effective);
        if effective < requested {
            lines.push(format!(
                "{label}: {effective_text} (capped from {}).",
                format_timeout_ms(requested)
            ));
        } else {
            lines.push(format!("{label}: {effective_text}."));
        }
    }
    if tree_bound && short_tree_bound {
        let queue = declared_need(declared_items(payload), payload.sequential.unwrap_or(false))
            .map_or(u64::from(RUN_BATCH_CEILING_MS), |need| {
                need.as_millis() as u64
            });
        lines.push(format!(
            "Batch queue wait limit: {}.",
            format_timeout_ms(queue)
        ));
    }
    if short_tree_bound {
        lines.push("Cell preparation counts toward the item timeout; the command may time out before it starts.".into());
    }
    lines.join("\n")
}

fn append_timeout_summary(reply: String, summary: &str) -> String {
    if summary.is_empty() {
        return reply;
    }
    let Ok(mut envelope) = serde_json::from_str::<cairn_common::read::RunBatchEnvelope>(&reply)
    else {
        return reply;
    };
    if is_suspension_marker(&envelope.text) {
        return reply;
    }
    envelope.timeout_summary = Some(summary.to_owned());
    serde_json::to_string(&envelope).expect("run envelope serializes")
}

fn batch_ceiling_horizon_unix_ms(now: u64) -> u64 {
    now.saturating_add(RUN_BATCH_CEILING.as_millis() as u64)
}

fn room_wait_horizon(
    now: u64,
    budget: Option<std::time::Duration>,
    ceiling_horizon_unix_ms: u64,
) -> (u64, Option<WaitHorizon>) {
    if let Some(ms) = budget.map(|budget| budget.as_millis() as u64) {
        let declared_horizon = now.saturating_add(ms);
        if declared_horizon < ceiling_horizon_unix_ms {
            return (declared_horizon, Some(WaitHorizon::DeclaredTimeout(ms)));
        }
    }
    (ceiling_horizon_unix_ms, None)
}

fn apply_run_item_timeouts(resolved: &mut [(String, Result<RunSpec, String>)]) {
    for (_, spec) in resolved {
        if let Ok(RunSpec::Shell { timeout, .. } | RunSpec::Script { timeout, .. }) = spec {
            *timeout = Some(clamp_run_item_timeout_ms(*timeout));
        }
    }
}

pub(crate) use cairn_core::internal::runs::batches::types::ResolvedRunBatch;

use cairn_common::executor_protocol::{CellOutcome, CellRequest, MutationPolicy};
use cairn_common::executor_protocol::{ExecutorSelector, RepositoryLocator};
use cairn_common::wire_vocabulary::CellPriority;

use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::tool_use_correlation::Claim;
use cairn_core::responses::{Interruption, InvocationInterrupt};
use uuid::Uuid;

struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

// WHY: refused before `resolve_batch_items`, so the skill-script resolver never answers about
// a resource the caller did not name.
async fn refuse_retired_surface_targets(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: &RunPayload,
) -> Result<(), String> {
    for raw_target in payload
        .commands
        .iter()
        .filter_map(|item| item.target.as_deref())
    {
        let Ok(target) =
            cairn_core::internal::resource_support::home::resolve_home_relative_resource_uri(
                &orch.db, request, raw_target,
            )
            .await
        else {
            continue;
        };
        if let Some(refusal) = cairn_uri::parse_uri(&target)
            .as_ref()
            .and_then(cairn_uri::retired_surface)
        {
            return Err(refusal);
        }
    }
    Ok(())
}

pub async fn handle_run(orch: &Orchestrator, request: &McpCallbackRequest) -> String {
    handle_shaped_run(orch, request, Vec::new()).await
}

fn after_notes(
    notes: Vec<cairn_common::call_shape::Note>,
    adjustments: Vec<cairn_common::adjustment::Adjustment>,
) -> Vec<cairn_common::adjustment::Adjustment> {
    notes
        .into_iter()
        .map(|(_, note)| note)
        .chain(adjustments)
        .collect()
}

pub(crate) async fn handle_shaped_run(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    notes: Vec<cairn_common::call_shape::Note>,
) -> String {
    let (payload, mut adjustments) = match normalize_run_payload(orch, &request.payload) {
        Ok((payload, adjustments)) => (payload, after_notes(notes, adjustments)),
        Err(error) => return run_input_refusal(error),
    };
    let mut normalized = request.clone();
    normalized.payload = payload;
    let mut line = None;
    let reply = handle_normalized_run(orch, &normalized, &mut adjustments, &mut line, None).await;
    with_batch_line(
        run_reply_with_adjustments(reply, &adjustments),
        line.as_ref(),
    )
}

pub(crate) fn is_suspension_marker(text: &str) -> bool {
    text == RUN_BATCH_SUSPENDED_MARKER
        || text == RUN_ITEM_SUSPENDED_MARKER
        || text.starts_with(crate::handlers::owned_wait::WAIT_SUSPENDED_MARKER)
}

fn with_batch_line(reply: String, handle: Option<&cairn_common::read::BatchHandle>) -> String {
    let Some(handle) = handle else {
        return reply;
    };
    match serde_json::from_str::<cairn_common::read::RunBatchEnvelope>(&reply) {
        Ok(mut envelope) if !is_suspension_marker(&envelope.text) => {
            envelope.handle = Some(handle.clone());
            serde_json::to_string(&envelope).expect("run envelope serializes")
        }
        _ => reply,
    }
}

pub(crate) fn normalize_run_payload(
    orch: &Orchestrator,
    raw: &serde_json::Value,
) -> Result<(serde_json::Value, Vec<cairn_common::adjustment::Adjustment>), String> {
    let names = orch.fleet.placement_names();
    let (mut payload, mut adjustments) = cairn_common::run_grammar::normalize_run_input_in(
        raw,
        cairn_common::executor_shorthand::ShorthandScope::Fleet(&names),
    )?;
    let scoped = payload
        .get("commands")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .any(|item| {
            item.get("target")
                .and_then(serde_json::Value::as_str)
                .is_some_and(cairn_common::run_admission::is_scoped_tool_target)
        });
    if !scoped {
        drop_classes_that_do_not_raise(&mut payload, &mut adjustments);
    }
    Ok((payload, adjustments))
}

struct NestedCall {
    answer: NestedAnswer,
    detached: std::sync::OnceLock<String>,
    inline: Option<InlineChild>,
    mark: std::sync::Mutex<Option<InlineChildMark>>,
    handle: std::sync::OnceLock<String>,
}

impl NestedCall {
    fn new(answer: NestedAnswer) -> Self {
        Self {
            answer,
            detached: std::sync::OnceLock::new(),
            inline: None,
            mark: std::sync::Mutex::new(None),
            handle: std::sync::OnceLock::new(),
        }
    }
}

fn reply_envelope(reply: String) -> cairn_common::read::RunBatchEnvelope {
    serde_json::from_str(&reply).unwrap_or_else(|_| cairn_common::read::RunBatchEnvelope {
        text: reply,
        images: Vec::new(),
        invalid_input: false,
        data: None,
        over_ceiling: None,
        items: Vec::new(),
        batch: None,
        handle: None,
        timeout_summary: None,
    })
}

#[cfg(test)]
#[tokio::test]
async fn run_handler_refuses_pins_before_dispatching_progressless_items() {
    use serde_json::json;

    let orch = cairn_core::internal::runs::batches::testing::env().await;
    for item in [
        json!({"waitFor":{"duration":"1s"},"pinned_metrics":[]}),
        json!({"code":"1","interpreter":"python","repl":"test","pinnedMetrics":[]}),
        json!({"target":"cairn://mcp/example/tool","pinned_metrics":[]}),
        json!({"target":"cairn://workflows/example","pinned_metrics":[]}),
        json!({"target":"cairn://responses/example","pinned_metrics":[]}),
        json!({"command":"true","pinned_metrics":["loss"," loss "]}),
    ] {
        let request = McpCallbackRequest {
            payload: json!({"commands":[item]}),
            ..Default::default()
        };
        let reply = handle_run(&orch, &request).await;
        assert!(reply.contains("commands[0].pinned_metrics"), "{reply}");
    }
}

// WHY: judged over the whole call before anything runs, so one malformed item never leaves its
// siblings run; `resolve_run_item` enforces the same rules for each item.
fn refuse_malformed_items(payload: &RunPayload) -> Result<(), String> {
    for (i, item) in payload.commands.iter().enumerate() {
        if item.wait_for.is_some() {
            continue;
        }
        if item.repl.is_some() {
            if item.command.is_some() || item.target.is_some() {
                return Err(format!(
                    "commands[{i}] has `repl` with `command` or `target`; a REPL send takes inline `code` only"
                ));
            }
            if item.code.is_none() {
                return Err(format!(
                    "commands[{i}] has `repl` but no `code`; a REPL send evaluates inline `code`"
                ));
            }
            if item.interpreter.is_none() {
                return Err(format!(
                    "commands[{i}] has `repl` but no `interpreter`; set it to the REPL's language (python)"
                ));
            }
        }
        let present: Vec<&str> = [
            item.command.as_deref().map(|_| "command"),
            item.target.as_deref().map(|_| "target"),
            item.code.as_deref().map(|_| "code"),
        ]
        .into_iter()
        .flatten()
        .collect();
        match present.as_slice() {
            [] => {
                return Err(format!(
                    "commands[{i}] has none of `command`, `target`, or `code`; provide exactly one"
                ))
            }
            [first, second, ..] => {
                return Err(format!(
                    "commands[{i}] has both `{first}` and `{second}`; provide exactly one of `command`, `target`, or `code`"
                ))
            }
            _ => {}
        }
        if item.code.is_some() && item.interpreter.is_none() {
            return Err(format!(
                "commands[{i}] has `code` but no `interpreter`; set `interpreter` to one of: typescript (ts), javascript (js), python (py)"
            ));
        }
        if item.interpreter.is_some() && item.code.is_none() {
            return Err(format!(
                "commands[{i}] has `interpreter` but no `code`; `interpreter` is only valid with inline `code`"
            ));
        }
        if item.code.is_some() && item.payload.is_some() {
            return Err(format!(
                "commands[{i}] has both `code` and `payload`; inline code takes no payload"
            ));
        }
    }
    match &payload.executor {
        Some(executor) if executor.name.is_some() && executor.os.is_some() => Err(
            "`executor` states `name` or `os`, never both: naming a machine already settles its platform. Usually omit `executor` and let Cairn place the batch".into(),
        ),
        Some(executor) if executor.is_empty() => Err(
            "`executor` must state at least one of `os`, `arch`, `requiredToolchains`, or `name`; omit `executor` entirely to let Cairn place the batch".into(),
        ),
        Some(executor) => executor
            .validate_platform()
            .map_err(|error| format!("`executor`: {error}")),
        None => Ok(()),
    }
}

#[cfg(test)]
#[test]
fn a_wait_is_alone_in_its_call() {
    use serde_json::json;
    let wait = json!({"waitFor": {"duration": "3m"}});
    let judged = |call: serde_json::Value| {
        let payload: RunPayload = serde_json::from_value(call).unwrap();
        refuse_malformed_items(&payload).unwrap();
        wait_item(&payload).unwrap().map(drop)
    };
    assert!(judged(json!({"commands": [wait]})).is_ok());
    for (call, said) in [
        (
            json!({"commands": [wait, {"command": "true"}]}),
            "only item",
        ),
        (json!({"commands": [wait], "branch": "main"}), "branch"),
        (json!({"commands": [wait], "commit_msg": "m"}), "commit_msg"),
        (
            json!({"commands": [wait], "sequential": true}),
            "sequential",
        ),
    ] {
        assert!(judged(call).unwrap_err().contains(said), "{said}");
    }
}

#[cfg(test)]
#[test]
fn one_malformed_item_refuses_the_whole_call_by_location() {
    use serde_json::json;
    for (item, said) in [
        (
            json!({"command": "a", "target": "b"}),
            "both `command` and `target`",
        ),
        (json!({"description": "nothing"}), "none of `command`"),
        (json!({"code": "1"}), "no `interpreter`"),
        (
            json!({"command": "a", "interpreter": "python"}),
            "no `code`",
        ),
        (
            json!({"code": "1", "interpreter": "python", "payload": {}}),
            "both `code` and `payload`",
        ),
        (
            json!({"repl": "r", "command": "a"}),
            "`repl` with `command`",
        ),
        (
            json!({"repl": "r", "code": "1"}),
            "`repl` but no `interpreter`",
        ),
    ] {
        let payload =
            serde_json::from_value(json!({"commands": [{"command": "true"}, item]})).unwrap();
        let refusal = refuse_malformed_items(&payload).unwrap_err();
        assert!(
            refusal.starts_with("commands[1]") && refusal.contains(said),
            "{refusal}"
        );
    }
    for (executor, said) in [
        (json!({"name": "m", "os": "linux"}), "never both"),
        (json!({}), "at least one"),
    ] {
        let payload = serde_json::from_value(
            json!({"commands": [{"command": "true"}], "executor": executor}),
        )
        .unwrap();
        assert!(refuse_malformed_items(&payload).unwrap_err().contains(said));
    }
}

fn wait_item(payload: &RunPayload) -> Option<Result<&types::WaitFor, &'static str>> {
    let item = payload
        .commands
        .iter()
        .find(|item| item.wait_for.is_some())?;
    if item.pinned_metrics.is_some() {
        return Some(Err(
            "commands[0].pinned_metrics: waitFor does not report batch progress",
        ));
    }
    if payload.commands.len() != 1 {
        return Some(Err(
            "A waitFor item must be the only item in its run batch (it suspends the caller).",
        ));
    }
    if payload.branch.is_some() || payload.commit_msg.is_some() {
        return Some(Err(
            "A waitFor run cannot use branch or commit_msg; it is host control flow and does not execute in a worktree.",
        ));
    }
    if payload.sequential.is_some() || payload.stop_on_error.is_some() {
        return Some(Err(
            "A waitFor run cannot use sequential or stop_on_error; the batch contains exactly one control-flow item.",
        ));
    }
    if item.command.is_some()
        || item.target.is_some()
        || item.code.is_some()
        || item.repl.is_some()
        || item.payload.is_some()
        || item.interpreter.is_some()
        || item.timeout.is_some()
        || item.background.is_some()
    {
        return Some(Err(
            "A waitFor item cannot include command, target, code, repl, payload, interpreter, timeout, or background.",
        ));
    }
    item.wait_for.as_ref().map(Ok)
}

#[derive(Debug)]
pub enum InlineChildRun {
    Settled(cairn_common::read::RunBatchEnvelope),
    Detached {
        handle: String,
        envelope: cairn_common::read::RunBatchEnvelope,
    },
    Refused(String),
    Expired(String),
}

fn wants_bucket_projection(payload: &RunPayload) -> bool {
    payload
        .buckets
        .as_ref()
        .is_some_and(|buckets| !buckets.is_empty())
}

fn suspending_bucket_refusal(payload: &RunPayload) -> Option<&'static str> {
    if !wants_bucket_projection(payload) {
        return None;
    }
    if payload.commands.iter().any(|item| item.wait_for.is_some()) {
        return Some("Bucket projections require a tree-bound batch, not waitFor.");
    }
    crate::handlers::workflows::detect_workflow_target(&payload.commands)
        .map(|_| "Bucket projections require a tree-bound batch, not a workflow target.")
}

fn inline_child_refusal(payload: &RunPayload) -> Option<&'static str> {
    if crate::handlers::workflows::detect_workflow_target(&payload.commands).is_some() {
        return Some(
            "A workflow target starts a workflow node and suspends its caller until the workflow finishes, which a JavaScript cell cannot do. Call it as a top-level `run` item.",
        );
    }
    None
}

// WHY: the caller has already authenticated `child` under the cell's parent call; nothing in
// its payload selects inline mode.
pub async fn handle_inline_child_run(
    orch: &Orchestrator,
    child: &McpCallbackRequest,
    inline: InlineChild,
    notes: Vec<cairn_common::call_shape::Note>,
) -> InlineChildRun {
    let (payload, mut adjustments) = match normalize_run_payload(orch, &child.payload) {
        Ok((payload, adjustments)) => (payload, after_notes(notes, adjustments)),
        Err(error) => return InlineChildRun::Refused(error),
    };
    let mut normalized = child.clone();
    normalized.payload = payload;
    if normalized.payload.get("from").is_some() {
        return InlineChildRun::Refused(
            "A recorded call (`from`) cannot be sent again inside a JavaScript cell. Call `run({from})` at top level.".into(),
        );
    }
    let parsed: RunPayload = match super::parse_payload(&normalized) {
        Ok(parsed) => parsed,
        Err(error) => return InlineChildRun::Refused(error),
    };
    if let Some(refusal) =
        inline_child_refusal(&parsed).or_else(|| suspending_bucket_refusal(&parsed))
    {
        return InlineChildRun::Refused(refusal.into());
    }
    if let Some(wait) = wait_item(&parsed) {
        let wait = match wait {
            Ok(wait) => wait,
            Err(refusal) => return InlineChildRun::Refused(refusal.into()),
        };
        use crate::handlers::owned_wait::{handle_inline_child_wait, InlineChildWait};
        return match handle_inline_child_wait(orch, &normalized, wait, inline).await {
            InlineChildWait::Fired(text) => InlineChildRun::Settled(reply_envelope(
                run_reply_with_adjustments(run_envelope(text, Vec::new()), &adjustments),
            )),
            InlineChildWait::Refused(refusal) => InlineChildRun::Refused(refusal),
            InlineChildWait::Expired(text) => InlineChildRun::Expired(text),
        };
    }
    let mark = match inline.mark(child) {
        Ok(mark) => mark,
        Err(refusal) => return InlineChildRun::Refused(refusal),
    };
    let call = NestedCall {
        inline: Some(inline),
        mark: std::sync::Mutex::new(Some(mark)),
        ..NestedCall::new(NestedAnswer::InlineChild)
    };
    let mut batch_handle = None;
    let reply = handle_normalized_run(
        orch,
        &normalized,
        &mut adjustments,
        &mut batch_handle,
        Some(&call),
    )
    .await;
    let mut envelope = reply_envelope(run_reply_with_adjustments(reply, &adjustments));
    envelope.handle = batch_handle;
    let suspended = is_suspension_marker(&envelope.text);
    match (call.detached.into_inner(), call.handle.into_inner()) {
        (Some(handle), _) => InlineChildRun::Detached { handle, envelope },
        (None, Some(handle)) if suspended => InlineChildRun::Detached { handle, envelope },
        (None, None) if suspended => InlineChildRun::Expired(
            "The batch handed off without a handle this cell can read; its result was not returned here.".into(),
        ),
        (None, None) => InlineChildRun::Refused(envelope.text),
        _ if envelope.invalid_input => InlineChildRun::Refused(envelope.text),
        _ => InlineChildRun::Settled(envelope),
    }
}

// WHY: the request carries no tool use id, so the batch is never correlated with, steered
// through, or parked on its carrying call.
pub async fn handle_nested_run(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    answer: NestedAnswer,
) -> NestedRun {
    let call = NestedCall::new(answer);
    let reply = match normalize_run_payload(orch, &request.payload) {
        Ok((payload, mut adjustments)) => {
            let mut normalized = request.clone();
            normalized.payload = payload;
            let reply =
                handle_normalized_run(orch, &normalized, &mut adjustments, &mut None, Some(&call))
                    .await;
            run_reply_with_adjustments(reply, &adjustments)
        }
        Err(error) => run_input_refusal(error),
    };
    NestedRun {
        envelope: reply_envelope(reply),
        detached: call.detached.into_inner(),
    }
}

fn unresumable_reason(control: &BatchControl, request: &McpCallbackRequest) -> &'static str {
    match control.nested.get() {
        Some(NestedAnswer::InlineChild) => INLINE_CHILD_DETACHED,
        Some(_) => NESTED_IN_WRITE,
        None if !request.is_model_facing() => SCRIPT_CANNOT_PARK,
        None => NO_RESUMABLE_CALL,
    }
}

fn background_reason(control: &BatchControl) -> &'static str {
    match control.nested.get() {
        Some(NestedAnswer::HandleAtOnce) => FILED_WITHOUT_WAIT,
        _ => BACKGROUND_REQUESTED,
    }
}

// WHY: judged here, not in `run_grammar`, because `CellCommandClass` is executor-wire
// vocabulary the grammar does not name.
fn drop_classes_that_do_not_raise(
    payload: &mut serde_json::Value,
    adjustments: &mut Vec<cairn_common::adjustment::Adjustment>,
) {
    drop_call_class_that_does_not_raise(payload, adjustments);
    let Some(call) = payload.as_object_mut() else {
        return;
    };
    let Some(items) = call
        .get_mut("commands")
        .and_then(serde_json::Value::as_array_mut)
    else {
        return;
    };
    drop_item_classes_that_do_not_raise(items, adjustments);
}

// WHY: `rerun` calls this alone, so a re-run's class is judged once its items are known.
fn drop_call_class_that_does_not_raise(
    payload: &mut serde_json::Value,
    adjustments: &mut Vec<cairn_common::adjustment::Adjustment>,
) {
    use cairn_common::executor_protocol::CellCommandClass;
    let Some(call) = payload.as_object_mut() else {
        return;
    };
    let classified = call
        .get("commands")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|item| item.get("command").and_then(serde_json::Value::as_str))
        .map(CellCommandClass::classify)
        .fold(CellCommandClass::Other, CellCommandClass::heavier);
    if let Some(admission) = call
        .get_mut("admission")
        .and_then(serde_json::Value::as_object_mut)
    {
        let stated = admission
            .get("class")
            .and_then(serde_json::Value::as_str)
            .and_then(CellCommandClass::from_wire_name);
        if let Some(stated) = stated.filter(|stated| stated.rank() <= classified.rank()) {
            admission.remove("class");
            adjustments.push(cairn_common::adjustment::Adjustment::new(
                "admission.class",
                format!("`{}`", stated.as_str()),
                format!(
                    "no class (the batch's commands classify as {})",
                    classified.as_str()
                ),
                "a stated class only raises what the commands classify as",
            ));
            if admission.is_empty() {
                call.remove("admission");
            }
        }
    }
}

fn drop_item_classes_that_do_not_raise(
    items: &mut [serde_json::Value],
    adjustments: &mut Vec<cairn_common::adjustment::Adjustment>,
) {
    use cairn_common::executor_protocol::CellCommandClass;
    for (index, item) in items.iter_mut().enumerate() {
        let Some(item) = item.as_object_mut() else {
            continue;
        };
        let Some(command) = item
            .get("command")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned)
        else {
            continue;
        };
        let Some(admission) = item
            .get_mut("admission")
            .and_then(serde_json::Value::as_object_mut)
        else {
            continue;
        };
        let Some(stated) = admission
            .get("class")
            .and_then(serde_json::Value::as_str)
            .and_then(CellCommandClass::from_wire_name)
        else {
            continue;
        };
        let classified = CellCommandClass::classify(&command);
        if stated.rank() > classified.rank() {
            continue;
        }
        admission.remove("class");
        adjustments.push(cairn_common::adjustment::Adjustment::new(
            format!("commands[{index}].admission.class"),
            format!("`{}`", stated.as_str()),
            format!(
                "no class (the command classifies as {})",
                classified.as_str()
            ),
            "a stated class only raises what the command classifies as",
        ));
        if admission.is_empty() {
            item.remove("admission");
        }
    }
}

async fn resolve_batch_items(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    run_context: Option<&cairn_core_base::run_context::RunContext>,
    payload: &RunPayload,
) -> Vec<(String, Result<RunSpec, String>)> {
    let mut resolved = Vec::with_capacity(payload.commands.len());
    for item in &payload.commands {
        resolved.push(resolve_run_item(orch, request, run_context, item).await);
    }
    resolve::carry_call_admission(
        &mut resolved,
        payload.admission,
        payload.sequential.unwrap_or(false),
    );
    resolved
}

// WHY: the executor combines items the same way (`ProcessBatch::stated_admission`); placement
// and the ledger price the batch by this.
fn batch_statement(
    resolved: &[(String, Result<RunSpec, String>)],
    sequential: bool,
) -> Option<cairn_common::executor_protocol::StatedAdmission> {
    cairn_common::executor_protocol::StatedAdmission::of_batch(
        resolved.iter().filter_map(|(_, spec)| match spec {
            Ok(RunSpec::Shell { admission, .. } | RunSpec::Script { admission, .. }) => *admission,
            _ => None,
        }),
        sequential,
    )
}

// WHY: notes follow the output, so image byte anchors and failure openings stay valid.
fn run_reply_with_adjustments(
    reply: String,
    adjustments: &[cairn_common::adjustment::Adjustment],
) -> String {
    if adjustments.is_empty() {
        return reply;
    }
    match serde_json::from_str::<cairn_common::read::RunBatchEnvelope>(&reply) {
        Ok(mut envelope) => {
            if envelope.text == RUN_BATCH_SUSPENDED_MARKER
                || envelope.text == RUN_ITEM_SUSPENDED_MARKER
                || envelope
                    .text
                    .starts_with(crate::handlers::owned_wait::WAIT_SUSPENDED_MARKER)
            {
                return reply;
            }
            envelope.text = cairn_common::adjustment::with_summary(envelope.text, adjustments);
            serde_json::to_string(&envelope).expect("run envelope serializes")
        }
        Err(_) => cairn_common::adjustment::with_summary(reply, adjustments),
    }
}

async fn handle_normalized_run(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    adjustments: &mut Vec<cairn_common::adjustment::Adjustment>,
    line: &mut Option<cairn_common::read::BatchHandle>,
    nested: Option<&NestedCall>,
) -> String {
    let arrival = tokio::time::Instant::now();
    if let Some(refusal) = cairn_common::call_shape::unread_string("run", &request.payload) {
        return run_input_refusal(refusal);
    }
    let mut payload: RunPayload = match super::parse_payload(request) {
        Ok(payload) => payload,
        Err(error) => return run_input_refusal(error),
    };
    if let Err(error) = refuse_malformed_items(&payload) {
        return run_input_refusal(error);
    }
    if let Some(run_id) = request
        .run_id
        .as_deref()
        .filter(|_| payload.commit_msg.is_some())
    {
        match cairn_core::execution::jobs::run_is_read_only(orch, run_id).await {
            Ok(false) => {}
            Ok(true) => {
                return run_input_refusal(
                    "This agent is read-only and cannot run with commit_msg.".into(),
                );
            }
            Err(error) => {
                return run_input_refusal(format!(
                    "Cannot verify the agent's authority to commit: {error}"
                ));
            }
        }
    }
    let (mut rerun, recorded_call) = match nested {
        Some(_) => (None, None),
        None => (
            crate::dispatch::replay::take(),
            cairn_core::internal::callback::calls::current(),
        ),
    };
    if let Some(rerun) = &mut rerun {
        adjustments.append(&mut rerun.adjustments);
        for (item, snapshot) in payload.commands.iter_mut().zip(rerun.snapshots.drain(..)) {
            item.scoped_tool = snapshot;
        }
    }
    if let Err(error) =
        tools::expand(orch, request, &mut payload, rerun.is_some(), adjustments).await
    {
        return run_input_refusal(error);
    }
    if let Some(refusal) = suspending_bucket_refusal(&payload) {
        return run_input_refusal(refusal.into());
    }
    // WHY: the transcript holds the call as the agent sent it, so everything that finds the
    // call there, or tells it from its source, compares that form.
    let as_sent = rerun.as_ref().map(|rerun| McpCallbackRequest {
        payload: rerun.sent.clone(),
        ..request.clone()
    });
    let request = as_sent.as_ref().unwrap_or(request);
    if payload
        .commands
        .iter()
        .any(|item| item.scoped_tool.is_some())
    {
        let mut effective = serde_json::to_value(&payload).expect("run payload serializes");
        drop_classes_that_do_not_raise(&mut effective, adjustments);
        payload =
            serde_json::from_value(effective).expect("admission preserves the run payload shape");
    }
    for (i, item) in payload.commands.iter_mut().enumerate() {
        match cairn_common::run_contract::validate_run_pins(
            item.pinned_metrics.as_deref(),
            item.wait_for.is_some(),
            item.repl.is_some(),
            item.command.is_some() || item.code.is_some(),
            item.target.as_deref(),
        )
        .map_err(|error| format!("commands[{i}].pinned_metrics: {error}"))
        {
            Ok(pins) => item.pinned_metrics = pins,
            Err(error) => return run_input_refusal(error),
        }
    }

    if payload.commands.is_empty() {
        return run_input_refusal(
            "Invalid payload: `commands` must contain at least one item".to_string(),
        );
    }

    if let Err(error) = refuse_retired_surface_targets(orch, request, &payload).await {
        return run_envelope(error, Vec::new());
    }

    let commit_present = payload.commit_msg.is_some();

    let (service_branch, page_call) = match orch.project_services.runs.for_request(request) {
        Some(service) => {
            if commit_present {
                return run_input_refusal(format!(
                    "service `{}` cannot commit: a service's run batches are verdict-only",
                    service.service
                ));
            }
            let page_call = service.is_page_call();
            (Some(service.default_branch), page_call)
        }
        None => (None, false),
    };

    if page_call {
        if let Some((i, _)) = payload
            .commands
            .iter()
            .enumerate()
            .find(|(_, item)| item.pinned_metrics.is_some())
        {
            return run_input_refusal(format!(
                "commands[{i}].pinned_metrics: page calls do not report batch progress"
            ));
        }
    }

    // WHY: asked before the waitFor and workflow arms, which durably suspend the caller; the gate
    // is `commit_posture_refusal`, shared with the write verb.
    if commit_present {
        if let Some(refusal) =
            cairn_core::internal::callback::commit_admission::commit_posture_refusal(
                &orch.db, request,
            )
            .await
        {
            return run_envelope(refusal, Vec::new());
        }
    }

    if let Some(wait) = wait_item(&payload) {
        let text = match wait {
            Ok(wait) => {
                crate::handlers::owned_wait::handle_owned_wait(orch, request, wait, adjustments)
                    .await
            }
            Err(refusal) => refusal.to_string(),
        };
        return run_envelope(text, Vec::new());
    }

    if let Some((project, workflow_id)) =
        crate::handlers::workflows::detect_workflow_target(&payload.commands)
    {
        if payload.commands.len() != 1 {
            return run_envelope(
                "A workflow run target must be the only item in its batch (it suspends the caller)."
                    .to_string(),
                Vec::new(),
            );
        }
        let result = crate::handlers::workflows::invoke_workflow(
            orch,
            request,
            project,
            workflow_id,
            &payload.commands[0],
        )
        .await;
        return run_envelope(result, Vec::new());
    }

    let correlated = match nested {
        Some(_) => None,
        None => correlate_batch_call(orch, request).await,
    };
    let inferred_tool_use = correlated.is_some();
    let request = correlated.as_ref().unwrap_or(request);
    let scoped = payload
        .commands
        .iter()
        .any(|item| item.scoped_tool.is_some());
    let expanded = (rerun.is_some() || scoped).then(|| {
        let mut projected = payload.clone();
        for item in &mut projected.commands {
            if let Some(snapshot) = item.scoped_tool.take() {
                item.command = None;
                item.code = None;
                item.target = Some(snapshot.uri);
            }
        }
        let mut runs = serde_json::to_value(&projected).expect("run payload serializes");
        if let (Some(origin), Some(fields)) = (
            request
                .payload
                .get(cairn_common::protocol::CALLBACK_ORIGIN_KEY),
            runs.as_object_mut(),
        ) {
            fields.insert(
                cairn_common::protocol::CALLBACK_ORIGIN_KEY.to_string(),
                origin.clone(),
            );
        }
        runs
    });
    let inline = nested.and_then(|nested| nested.inline);
    let deadlines = match inline {
        Some(inline) => CallDeadlines::inline_child(arrival, inline.deadline()),
        None => CallDeadlines::for_batch(arrival, request, expanded.as_ref()),
    };
    // WHY: a cell's child has no transport to retry a lost answer, and a cell that repeats a
    // batch means to.
    if inline.is_none() {
        if let Some(refusal) = reissue_refusal(orch, request).await {
            answer_timeline::set_outcome(AnswerOutcome::Refused);
            return run_envelope(refusal.to_string(), Vec::new());
        }
    }
    let control = BatchControl::new(commit_present);
    if let Some(nested) = nested {
        let _ = control.nested.set(nested.answer);
        let mark = nested.mark.lock().unwrap_or_else(|p| p.into_inner()).take();
        if let Some(mark) = mark {
            let _ = control.inline_child.set(mark);
        }
    }
    if !adjustments.is_empty() {
        let _ = control
            .call_notes
            .set(adjustments.iter().map(ToString::to_string).collect());
    }
    let execution_request = match expanded {
        Some(runs) => {
            let mut execution = request.clone();
            execution.payload = runs.clone();
            let _ = control.expanded.set(runs);
            let _ = control.call.set(request.payload.clone());
            execution
        }
        None => request.clone(),
    };
    let mut input = request.payload.clone();
    if let Some(fields) = input.as_object_mut() {
        fields.remove(cairn_common::protocol::CALLBACK_ORIGIN_KEY);
    }
    let recorded_call = match recorded_call {
        Some(call) => Some(call),
        None => {
            let caller = match nested {
                Some(nested) if nested.inline.is_some() => Caller::Cell,
                Some(_) => Caller::Model,
                None if request.is_model_facing() => Caller::Model,
                None => Caller::Script,
            };
            cairn_core::internal::callback::calls::open_run(orch, request, input.clone(), caller)
                .await
        }
    };
    control
        .ledger
        .open(
            orch,
            request,
            &control.request_id,
            commit_present,
            control.arrived_ms,
            ledger::Recorded {
                call_number: recorded_call.as_ref().map(|call| call.number),
                ..ledger::Recorded::of(
                    &payload,
                    &input,
                    rerun
                        .as_ref()
                        .map(|rerun| (rerun.source_batch.as_deref(), rerun.patches.as_slice())),
                )
            },
        )
        .await;
    if let Some(nested) = nested {
        let _ = nested.handle.set(control.handle());
    }
    if control.ledger.number().is_some() {
        if let Some(call) = &recorded_call {
            call.link_batch(&control.request_id).await;
        }
        *line = Some(cairn_common::read::BatchHandle {
            uri: control.handle(),
            rerun_of: rerun.as_ref().map(|rerun| rerun.source_uri.clone()),
            patches: rerun.as_ref().map_or(0, |rerun| rerun.patches.len()),
        });
    }
    // WHY: a service call's batches end with the call (`project_services::end_run`).
    let held_run = request.run_id.clone().filter(|_| service_branch.is_some());
    if let Some(run_id) = held_run.as_deref() {
        if !orch
            .project_services
            .runs
            .hold_batch(run_id, &control.request_id, control.clone())
        {
            control.interrupt(Interruption::Cancelled("the call ended".into()));
            control.stop(orch);
        }
    }
    let (answer_tx, answer_rx) = tokio::sync::oneshot::channel();
    let (task_orch, task_request, task_control) =
        (orch.clone(), execution_request, control.clone());
    let task_adjustments = adjustments.clone();
    let summary = timeout_summary(&payload);
    let resume_summary = summary.clone();
    log::info!(
        "run batch {} starts for run {}",
        control.request_id,
        request.run_id.as_deref().unwrap_or("(none)")
    );
    let live = detached::LiveBatch::claim(&control);
    // WHY: deferred before the batch task spawns, so the fleet cannot acknowledge a result before
    // its answer is sent.
    let result_ack = orch.fleet.defer_result_ack(&control.request_id);
    cairn_common::task::spawn(async move {
        let _live = live;
        let envelope = prepare_and_run_batch(
            &task_orch,
            &task_request,
            inferred_tool_use,
            payload,
            service_branch,
            page_call,
            commit_present,
            &task_control,
            deadlines,
        )
        .await;
        if let Some(run_id) = held_run.as_deref() {
            let text = serde_json::from_str::<cairn_common::read::RunBatchEnvelope>(&envelope)
                .map_or_else(|_| envelope.clone(), |parsed| parsed.text);
            let refusal = envelope_reports_run_failure(&text).then(|| text.trim().to_string());
            task_orch.project_services.runs.release_batch(
                run_id,
                &task_control.request_id,
                refusal,
            );
        }
        let envelope = append_timeout_summary(envelope, &resume_summary);
        let mut answer = BatchAnswer::from_envelope(envelope);
        if let Some(call) = &recorded_call {
            call.settle_from(&answer.envelope).await;
        }
        // WHY: durable delivery bypasses `handle_run`'s wrapper, so this path applies the notes.
        if !answer.item_suspended {
            answer.resume_text =
                cairn_common::adjustment::with_summary(answer.resume_text, &task_adjustments);
            cairn_common::read::append_run_timeout(
                &mut answer.resume_text,
                (!resume_summary.is_empty()).then_some(resume_summary.as_str()),
            );
        }
        answer._result_ack = Some(result_ack);
        if let Err(answer) = answer_tx.send(answer) {
            log::warn!(
                "run answer lost; batch {} settled: {}",
                task_control.request_id,
                answer.summary()
            );
        }
    });
    let reply = answer_call(orch, request, deadlines, control.clone(), answer_rx).await;
    if control
        .answered_detached
        .load(std::sync::atomic::Ordering::SeqCst)
    {
        *line = None;
    }
    if let Some(nested) = nested {
        if control
            .answered_detached
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            let _ = nested.detached.set(control.handle());
        }
    }
    append_timeout_summary(reply, &summary)
}

// WHY: a page never runs python through uv, which would add its binary, cache and
// interpreters to what the page-call policy must admit.
fn page_call_spec(spec: RunSpec) -> Result<RunSpec, String> {
    const REFUSAL: &str =
        "a page-call batch runs only shell commands and python, typescript, or javascript code";
    match spec {
        RunSpec::Shell { .. } => Ok(spec),
        RunSpec::Script {
            program,
            args,
            timeout,
            stdin,
            admission,
        } => {
            // WHY: the program goes on stdin as `python3 -`, because a judged program can exceed Linux's
            // `MAX_ARG_STRLEN` once encoded.
            let python_code = if program == "uv" && args == ["run", "-"] {
                stdin.clone()
            } else if program == "python3" && args.first().map(String::as_str) == Some("-c") {
                args.get(1).cloned()
            } else if program == "python3" && args == ["-"] {
                stdin.clone()
            } else {
                None
            };
            if let Some(code) = python_code {
                Ok(RunSpec::Script {
                    program: "python3".to_string(),
                    args: vec!["-".to_string()],
                    timeout,
                    stdin: Some(code),
                    admission,
                })
            } else if program == "bun" {
                Ok(RunSpec::Script {
                    program,
                    args,
                    timeout,
                    stdin,
                    admission,
                })
            } else {
                Err(REFUSAL.to_string())
            }
        }
        _ => Err(REFUSAL.to_string()),
    }
}

fn page_call_selector(resolved: &[(String, Result<RunSpec, String>)]) -> ExecutorSelector {
    let mut programs: Vec<String> = Vec::new();
    for (_, spec) in resolved {
        let program = match spec {
            Ok(RunSpec::Shell { .. }) => "sh",
            Ok(RunSpec::Script { program, .. }) => program.as_str(),
            _ => continue,
        };
        if !programs.iter().any(|known| known == program) {
            programs.push(program.to_string());
        }
    }
    ExecutorSelector {
        containment: Some(cairn_common::executor_protocol::WorkloadEnvelope::page_call()),
        page_call_programs: programs,
        ..ExecutorSelector::default()
    }
}

#[derive(Debug, PartialEq, Eq)]
struct BatchCoordinate {
    branch: Option<String>,
    verdict_only: bool,
    own_coordinate: bool,
}

impl BatchCoordinate {
    fn detached_residence(&self, page_call: bool) -> Option<BatchResidence> {
        (page_call || self.branch.is_some()).then_some(BatchResidence::Detached)
    }

    fn decide(
        explicit: Option<String>,
        service_branch: Option<String>,
        tree_bound: bool,
    ) -> Result<Self, &'static str> {
        if explicit.is_some() && !tree_bound {
            return Err(
                "The branch option applies only to tree-bound shell or script batches; MCP-tool, response, model, and REPL batches run on the host. Drop `branch` to run this batch there.",
            );
        }
        let service = service_branch.is_some();
        let branch = explicit.or(service_branch.filter(|_| tree_bound));
        Ok(Self {
            verdict_only: branch.is_some() || service,
            own_coordinate: branch.is_none() && !service,
            branch,
        })
    }
}

pub async fn resolve_provisional_for_batch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    control: &BatchControl,
    has_process: bool,
    _deadlines: CallDeadlines,
) -> Result<cairn_core::internal::runs::branch::BranchResolution, String> {
    let location =
        cairn_core::internal::runs::branch::resolve_current_for_read(orch, request).await?;
    if cairn_core::internal::runs::durable_suspend::run_batch_holds_branch(
        control.commits,
        !has_process,
    ) {
        control.set_facts(BatchFacts {
            store_lock: Some(location.repository_path.clone()),
            host: false,
            may_park: true,
            verdict_only: false,
            background: Background::Never,
        });
        control.begin_placement("waiting to be placed".into());
        record_detached(orch, request, control, detached::INLINE_CAPTURE).await?;
    }
    Ok(location)
}

#[allow(clippy::too_many_arguments)]
async fn prepare_and_run_batch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    inferred_tool_use: bool,
    mut payload: RunPayload,
    service_branch: Option<String>,
    page_call: bool,
    commit_present: bool,
    control: &std::sync::Arc<BatchControl>,
    deadlines: CallDeadlines,
) -> String {
    let cwd = request.cwd.clone();
    let tool_use_id = request
        .tool_use_id
        .clone()
        .unwrap_or_else(|| Uuid::new_v4().to_string());

    let interpreter_tip = tip::interpreter_tip(&payload.commands);

    let (run_context, run_db) = if request.run_id.is_some() {
        match cairn_core_base::run_context::lookup_run_routed(&orch.db, request).await {
            Ok((context, owning_db)) => (Some(context), Some(owning_db)),
            Err(error) => return run_envelope(error, Vec::new()),
        }
    } else {
        (None, None)
    };
    if let Some(context) = run_context.as_ref() {
        control.set_owner(detached::BatchOwner {
            job_id: context.job_id.clone(),
            home: cairn_core_base::run_context::lookup_home_uri_routed(&orch.db, request)
                .await
                .ok(),
        });
    }
    let transcript_event_uri = match (
        run_context.as_ref(),
        run_db.as_deref(),
        request.tool_use_id.as_deref(),
    ) {
        (Some(context), Some(db), Some(id)) => run_transcript_event_uri(db, context, id).await,
        _ => None,
    };

    let mut resolved = resolve_batch_items(orch, request, run_context.as_ref(), &payload).await;
    if page_call {
        for (_, spec) in resolved.iter_mut() {
            let taken = std::mem::replace(spec, Err(String::new()));
            *spec = taken.and_then(page_call_spec);
        }
    }
    control.set_items(resolved.iter().map(|(header, _)| header.clone()).collect());

    let has_process = resolved
        .iter()
        .any(|(_, spec)| matches!(spec, Ok(RunSpec::Shell { .. } | RunSpec::Script { .. })));
    let has_host_rpc = resolved
        .iter()
        .any(|(_, spec)| matches!(spec, Ok(RunSpec::McpCall(_))));
    let has_response = resolved.iter().any(|(_, spec)| {
        matches!(
            spec,
            Ok(RunSpec::ResponseCall { .. } | RunSpec::ModelDoor { .. })
        )
    });
    let has_repl = resolved
        .iter()
        .any(|(_, spec)| matches!(spec, Ok(RunSpec::ReplSend { .. })));
    if usize::from(has_process) + usize::from(has_host_rpc || has_response) + usize::from(has_repl)
        > 1
    {
        return run_envelope(
            "A run batch may not mix tree-bound shell/script items with host RPC or REPL items. Split them into separate run calls.".to_string(),
            Vec::new(),
        );
    }
    let wants_projection = wants_bucket_projection(&payload);
    if wants_projection {
        if let Some((header, error)) = resolved
            .iter()
            .find_map(|(header, spec)| spec.as_ref().err().map(|error| (header, error)))
        {
            return run_input_refusal(format!("{header}: {error}"));
        }
    }
    if wants_projection && (page_call || !has_process || has_host_rpc || has_response || has_repl) {
        return run_input_refusal(
            "Bucket projections require a tree-bound batch of shell commands, inline code or skill scripts.".into(),
        );
    }
    let coordinate = if page_call {
        if payload.branch.is_some() || payload.executor.is_some() {
            return RunFailure::NotExecuted(
                "a page-call batch runs against no branch and on no machine its caller names."
                    .to_string(),
            )
            .envelope();
        }
        BatchCoordinate {
            branch: None,
            verdict_only: true,
            own_coordinate: false,
        }
    } else {
        match BatchCoordinate::decide(payload.branch.take(), service_branch, has_process) {
            Ok(coordinate) => coordinate,
            Err(refusal) => return run_envelope(refusal.to_string(), Vec::new()),
        }
    };
    let call_selector = payload
        .executor
        .as_ref()
        .filter(|selector| !selector.is_empty());
    if !has_process {
        if call_selector.is_some() {
            if let Some(refusal) = machine_route::host_selector_refusal(&resolved) {
                return run_envelope(refusal, Vec::new());
            }
        }
        let routes_machines = resolved.iter().any(|(_, spec)| {
            matches!(spec, Ok(RunSpec::McpCall(call))
                if matches!(call.route, types::McpRoute::MachineService { .. }))
        });
        if routes_machines {
            let snapshot =
                cairn_core::config::machine_services::MachineServiceSnapshot::capture(orch);
            if let Err(refusals) = machine_route::route_batch(
                &mut resolved,
                call_selector,
                |key| cairn_fleet::project_services::machine::instances(orch, key),
                &snapshot.machines,
            ) {
                return RunFailure::NotExecuted(format!(
                    "its machine-service calls could not be routed to a machine:\n{refusals}\n"
                ))
                .envelope();
            }
        }
    }

    let branch_target = if let Some(branch) = coordinate.branch.as_deref() {
        if commit_present {
            return run_input_refusal(
                "A branch-scoped run is verdict-only and cannot commit. Remove commit_msg and retry."
                    .to_string(),
            );
        }
        match cairn_core::internal::runs::branch::capture_for_run(orch, request, branch).await {
            Ok(captured) => Some(captured),
            Err(error) => return run_envelope(error.to_string(), Vec::new()),
        }
    } else {
        None
    };
    let revision_label = match branch_target.as_ref() {
        Some(target) => {
            let label = cairn_core::internal::orchestrator::base_branch_sync::revision_label(
                orch,
                &target.revision.project_id,
                target.rev(),
                &target.revision.default_branch,
                &target.store,
                &target.commit_id,
            )
            .await;
            Some(format!("{label} ({})", target.provenance()))
        }
        None => None,
    };

    let sequential = payload.sequential.unwrap_or(false);
    let marker_escape = payload
        .conflict_markers_reason
        .as_deref()
        .map(str::trim)
        .filter(|reason| !reason.is_empty())
        .map(ToOwned::to_owned);
    let stop_on_error = payload.stop_on_error.unwrap_or(true);
    control.set_stops_at_first_failure(sequential && stop_on_error);

    let logical_resolution = if coordinate.own_coordinate && run_context.is_some() {
        match resolve_provisional_for_batch(orch, request, control, has_process, deadlines).await {
            Ok(resolution) => Some(resolution),
            Err(error) => return run_envelope(error, Vec::new()),
        }
    } else {
        None
    };

    use crate::benchmark_containment as policy;
    let contained = policy::configured() == policy::Mode::Project;
    if contained
        && !logical_resolution.as_ref().is_some_and(|resolution| {
            resolution
                .object_repository_path
                .to_str()
                .is_some_and(|root| {
                    policy::branch_roots_allowed(&orch.config_dir, root, resolution)
                })
        })
    {
        return run_envelope(policy::REFUSAL.to_string(), Vec::new());
    }

    // WHY: `buildSlots.defaultTimeoutSeconds` bounds executor infrastructure and setup, never an
    // agent's item, so it is not read here.
    apply_run_item_timeouts(&mut resolved);

    let machine_notes: Vec<(usize, String)> = if contained
        || page_call
        || payload
            .commands
            .iter()
            .any(|item| item.scoped_tool.is_some())
    {
        Vec::new()
    } else {
        let deadline =
            cairn_common::run_contract::declared_need(declared_items(&payload), sequential)
                .unwrap_or_else(|| {
                    std::time::Duration::from_millis(
                        batch_execution_budget_ms(&resolved, sequential).into(),
                    )
                });
        match read_equivalent::try_serve_batch(
            orch,
            request,
            logical_resolution.as_ref(),
            &cwd,
            &resolved,
            sequential,
            stop_on_error,
            branch_target.is_some(),
            deadline,
        )
        .await
        {
            read_equivalent::BatchRoute::Served(outcomes) => {
                cairn_core::internal::callback::final_delivery::claim_final_reminders(
                    orch,
                    run_structure_bytes(&outcomes),
                    outcomes.iter().any(|outcome| !outcome.images.is_empty()),
                )
                .await;
                let composed = compose_run_output(&outcomes, run_budget_for(orch, request));
                let items = item_statuses(&outcomes, resolved.len());
                let mut output = composed.output();
                if let Some(summary) = failure_summary(&items) {
                    output.prepend(&format!("{summary}\n\n"));
                }
                let (text, images) = output.into_parts();
                return run_envelope_with_data(
                    text,
                    images,
                    None,
                    composed.over_ceiling,
                    items,
                    None,
                );
            }
            read_equivalent::BatchRoute::Machine(notes) => notes
                .into_iter()
                .map(|(index, reason)| (index, reason.note()))
                .collect(),
        }
    };
    let store_lock = logical_resolution
        .as_ref()
        .map(|resolution| resolution.repository_path.clone());

    let vcs = if run_context.is_none() && branch_target.is_none() {
        Some(cairn_core_base::git::worktree_vcs::resolve_worktree_vcs(
            &orch.config_dir,
            &orch.jj_binary_path,
            std::path::Path::new(&cwd),
        ))
    } else {
        None
    };
    let status_before = if payload.commit_msg.is_none() {
        vcs.as_ref()
            .and_then(|vcs| vcs.snapshot(std::path::Path::new(&cwd)).ok())
    } else {
        None
    };

    let repo_root: Option<String> = None;

    let cd_advisory = check_cd_commands(
        resolved.iter().map(|(header, _)| header.as_str()),
        &cwd,
        repo_root.as_deref(),
    );

    if let Some((header, _)) = resolved.first() {
        let redacted = redact_command(header);
        log::info!(
            "run batch {} ({} item(s), sequential={}): {} (cwd={})",
            control.request_id,
            resolved.len(),
            payload.sequential.unwrap_or(false),
            redacted.chars().take(100).collect::<String>(),
            cwd
        );
    }
    let sequential = payload.sequential.unwrap_or(false);
    let timeouts: Vec<Option<u32>> = payload.commands.iter().map(|item| item.timeout).collect();
    control.ledger.describe(ledger::Description {
        label: batch_label(control.runs(&request.payload)),
        item_count: resolved.len(),
        sequential,
        declared_timeout_ms: ledger::declared_timeout_ms(&timeouts, sequential),
        verdict_branch: coordinate.branch.clone(),
        cwd: cwd.clone(),
        selector_json: payload
            .executor
            .as_ref()
            .and_then(|selector| serde_json::to_string(selector).ok()),
        stated: batch_statement(&resolved, sequential),
    });

    let node_scratch = match (has_process, run_context.as_ref(), run_db.as_deref()) {
        (true, Some(ctx), Some(db)) if !page_call => {
            match cairn_core::internal::node_scratch::grant_for_job(orch, db, &ctx.job_id).await {
                Ok(scratch) => scratch,
                Err(error) => return run_envelope(error, Vec::new()),
            }
        }
        _ => None,
    };
    let (node_default, default_clear_notice) = match (run_context.as_ref(), run_db.as_deref()) {
        (Some(ctx), Some(db)) if selector::default_applies(page_call, has_process, true) => {
            cairn_core::internal::fleet::placement_default::for_job_work(db, &ctx.job_id).await
        }
        _ => (None, None),
    };
    let cited = if payload.grants.is_empty() {
        None
    } else {
        let cited = match run_context.as_ref() {
            None => Err("a standing grant is cited by an agent's run".to_string()),
            Some(ctx) => cairn_core::standing_grants::cite(orch, &ctx.run_id, &payload.grants).await,
        }
        .and_then(|cited| {
            match payload.executor.as_ref() {
                Some(asked) if asked.name.as_deref() != Some(cited.machine.as_str()) => Err(format!(
                    "the cited grants live on {}, and this call asks for another machine; drop `executor`, or cite no grant",
                    cited.machine
                )),
                _ => Ok(cited),
            }
        });
        match cited {
            Ok(cited) => {
                payload.executor = Some(ExecutorSelector {
                    name: Some(cited.machine.clone()),
                    ..ExecutorSelector::default()
                });
                Some(cited)
            }
            Err(why) => {
                let failure = RunFailure::NotExecuted(format!("{why}."));
                return failure_envelope(failure.text(), failure.status());
            }
        }
    };
    let effective = selector::EffectiveSelector::declared(payload.executor.as_ref(), node_default);
    let mut scratch_affinity: Option<String> = None;
    let mut scratch_holder = None;
    if let (None, Some((_, resolved)), Some(db), Some(ctx)) = (
        effective.as_ref(),
        node_scratch.as_ref(),
        run_db.as_deref(),
        run_context.as_ref(),
    ) {
        if let Some(affinity) =
            cairn_core::internal::node_scratch::holders::affinity(orch, db, resolved, &ctx.job_id)
                .await
        {
            scratch_holder = affinity.executor_id;
            scratch_affinity = Some(affinity.note);
        }
    }
    let node_default = effective
        .as_ref()
        .and_then(selector::EffectiveSelector::node_default)
        .cloned();
    // WHY: the shells' `CAIRN_BATCH_EXECUTOR` carries only the call-level selector, never a
    // default or affinity.
    let selectors = selector::BatchSelectors::of(effective.as_ref());
    let batch_residence = match if let Some(residence) = coordinate.detached_residence(page_call) {
        Ok(residence)
    } else {
        BatchResidence::for_job_batch(
            orch,
            run_db.as_deref(),
            logical_resolution.as_ref(),
            run_context.as_ref(),
            selectors.placement.as_ref(),
            commit_present,
        )
        .await
    } {
        Ok(residence) => residence,
        Err(refusal) => {
            let detail = match scratch_affinity.as_deref() {
                Some(note) => format!("{refusal}.\n\n{note}"),
                None => format!("{refusal}."),
            };
            let detail = cairn_core::internal::fleet::placement_default::with_default_suffix(
                node_default.as_ref(),
                detail,
            );
            let failure = RunFailure::NotExecuted(detail);
            return failure_envelope(
                selector::with_clear_notice(default_clear_notice.as_deref(), failure.text()),
                failure.status(),
            );
        }
    };
    let slot_target = if page_call {
        run_context.as_ref().filter(|_| has_process).map(|ctx| {
            (
                RepositoryLocator::ScratchOnly {
                    owner_id: format!("page-calls-{}", ctx.project_id),
                },
                String::new(),
                String::new(),
                MutationPolicy::PureVerdict,
            )
        })
    } else if let Some(target) = branch_target.as_ref() {
        log::info!(
            "captured branch run rev {} at commit {} in project {}: {}",
            target.rev(),
            target.commit_id,
            target.revision.project_id,
            target.provenance()
        );
        Some((
            RepositoryLocator::ColocatedPath {
                project_id: target.revision.project_id.clone(),
                repository_id: target.revision.project_id.clone(),
                absolute_path: target.revision.project_path.to_string_lossy().into_owned(),
            },
            target.commit_id.clone(),
            String::new(),
            MutationPolicy::PureVerdict,
        ))
    } else if let Some(resolution) = logical_resolution.as_ref() {
        if has_process {
            Some((
                RepositoryLocator::ColocatedPath {
                    project_id: resolution.project_id.clone(),
                    repository_id: resolution.project_id.clone(),
                    absolute_path: resolution
                        .object_repository_path
                        .to_string_lossy()
                        .into_owned(),
                },
                resolution.commit_id.clone(),
                String::new(),
                if batch_residence == BatchResidence::Detached && !commit_present {
                    MutationPolicy::PureVerdict
                } else {
                    MutationPolicy::AllowDelta
                },
            ))
        } else {
            None
        }
    } else if has_process {
        run_context.as_ref().and_then(|ctx| {
            let root = cairn_common::git_command::git()
                .args(["rev-parse", "--show-toplevel"])
                .current_dir(&cwd)
                .output()
                .ok()?;
            let head = cairn_common::git_command::git()
                .args(["rev-parse", "HEAD"])
                .current_dir(&cwd)
                .output()
                .ok()?;
            if !root.status.success() || !head.status.success() {
                return None;
            }
            let root = String::from_utf8_lossy(&root.stdout).trim().to_string();
            let relative_cwd = std::path::Path::new(&cwd)
                .strip_prefix(&root)
                .ok()
                .map(|path| path.to_string_lossy().into_owned())
                .unwrap_or_default();
            Some((
                RepositoryLocator::ExistingCheckout {
                    project_id: ctx.project_id.clone(),
                    repository_id: ctx.project_id.clone(),
                    absolute_path: root,
                },
                String::from_utf8_lossy(&head.stdout).trim().to_string(),
                relative_cwd,
                MutationPolicy::PureVerdict,
            ))
        })
    } else {
        None
    };
    if has_process && slot_target.is_none() {
        let failure = RunFailure::NotExecuted(
            "this batch's working directory could not be resolved.".to_string(),
        );
        return failure_envelope(
            selector::with_clear_notice(default_clear_notice.as_deref(), failure.text()),
            failure.status(),
        );
    }
    if has_process {
        if let Some((repository, base_commit, relative_cwd, mutation_policy)) = slot_target {
            let project_id = repository.project_id().to_string();
            let (command, command_class) = build_slot_command_parts(&resolved);
            let waiting_since_unix_ms = cairn_fleet::unix_time_ms();
            let ceiling_horizon_unix_ms = batch_ceiling_horizon_unix_ms(waiting_since_unix_ms);
            let page_call_env = page_call.then(|| {
                placed_process_env(
                    run_context.as_ref().map(|ctx| ctx.run_id.as_str()),
                    None,
                    None,
                    None,
                    None,
                )
            });
            if page_call {
                payload.executor = Some(page_call_selector(&resolved));
            }
            let fenced_spawn = page_call
                || matches!(
                    cairn_core::internal::authorization::fence::resolve_run_fence(orch, request).await,
                    cairn_core::internal::authorization::fence::RunFenceResolution::Resolved(_, fence)
                        if cairn_core_base::services::sandbox::sandbox_applies(fence)
                );
            let caches = if let Some(run) = run_context.as_ref().filter(|_| !page_call) {
                if let Some(captured) = branch_target
                    .as_ref()
                    .filter(|capture| capture.commit_id == base_commit)
                {
                    cairn_core::internal::runs::branch::resolve_captured_project_caches(
                        orch, captured, run,
                    )
                    .await
                } else if let Some(bound) = logical_resolution
                    .as_ref()
                    .filter(|bound| bound.commit_id == base_commit)
                {
                    cairn_core::internal::runs::branch::resolve_bound_project_caches(
                        orch, bound, run,
                    )
                    .await
                } else {
                    Ok(None)
                }
            } else {
                Ok(None)
            };
            let project_caches = match caches {
                Ok(caches) => caches,
                Err(error) => return run_envelope(error, Vec::new()),
            };
            let projection = if wants_projection {
                if !fenced_spawn {
                    return run_input_refusal(
                        "Bucket projections require a fenced run on a compatible executor; use cairn bucket get for selective transfers.".into(),
                    );
                }
                match prepare_bucket_projection(
                    orch,
                    request,
                    &control.request_id,
                    payload.buckets.take().unwrap_or_default(),
                    ceiling_horizon_unix_ms.saturating_add(60_000),
                )
                .await
                {
                    Ok(projection) => Some(projection),
                    Err(error) => return run_input_refusal(error),
                }
            } else {
                None
            };
            let mut template = CellRequest {
                cross_verdict_targets: Vec::new(),
                request_id: control.request_id.clone(),
                attempt_id: String::new(),
                project_id: project_id.clone(),
                repository,
                base_commit,
                command,
                command_class,
                placement_work_class:
                    cairn_common::executor_protocol::PlacementWorkClass::AgentSessions,
                owner: run_context.as_ref().map(|ctx| {
                    cairn_common::executor_protocol::CellOwnerRef {
                        project_id: ctx.project_id.clone(),
                        project_key: Some(ctx.project_key.clone()),
                        issue_number: ctx.issue_number,
                        job_id: Some(ctx.job_id.clone()),
                        execution_seq: ctx.exec_seq,
                        node_kind: ctx.job_name.clone(),
                    }
                }),
                cwd: relative_cwd,
                env: if let Some(env) = page_call_env {
                    env
                } else {
                    placed_process_env(
                        run_context.as_ref().map(|ctx| ctx.run_id.as_str()),
                        match (run_context.as_ref(), run_db.as_deref()) {
                            (Some(ctx), Some(db)) => {
                                cairn_core_base::jobs::queries::home_uri_for_job(db, &ctx.job_id)
                                    .await
                                    .unwrap_or_else(|error| {
                                        log::warn!(
                                            "Could not resolve home URI for job {}: {error}",
                                            ctx.job_id
                                        );
                                        None
                                    })
                            }
                            _ => None,
                        }
                        .as_deref(),
                        branch_target.as_ref().map(|target| target.rev()),
                        logical_resolution
                            .as_ref()
                            .map(|resolution| resolution.rev.as_str()),
                        selectors.shell_pin.as_ref(),
                    )
                    .into_iter()
                    .chain(
                        transcript_event_uri
                            .clone()
                            .map(|uri| ("CAIRN_TRANSCRIPT_EVENT_URI".into(), uri)),
                    )
                    .collect()
                },
                priority: CellPriority::AgentInteractive,
                wait_horizon_unix_ms: ceiling_horizon_unix_ms,
                waiting_since_unix_ms,
                timeout_ms: batch_execution_budget_ms(&resolved, sequential).into(),
                mutation_policy,
                requesting_job_id: run_context.as_ref().map(|ctx| ctx.job_id.clone()),
                affinity_key: run_context.as_ref().map(|ctx| ctx.run_id.clone()),
                executor: selectors
                    .placement
                    .clone()
                    .or_else(|| payload.executor.clone()),
                pinned_executor_id: None,
                placement_mobility:
                    cairn_common::executor_protocol::PlacementMobility::PinnedOrColocated,
                verdict_platforms: Vec::new(),
                avoided_executor_ids: Vec::new(),
                project_requirements: Default::default(),
                sealed_workspace_check: None,
                command_resource_identity: None,
                resource_reservation: Default::default(),
                learned_estimate: None,
                scratch_sync: None,
                pin_basis: None,
                explicit_executor_name: selectors.explicit_executor_name().map(str::to_owned),
                resident_executor_id: None,
                home_affinity: None,
                publication: None,
                project_caches,
                required_peer_features: wants_projection
                    .then_some(cairn_common::executor_protocol::PeerFeature::BucketProjections)
                    .into_iter()
                    .collect(),
                fenced_spawn,
            };
            if let Some((_, resolved)) = node_scratch.as_ref() {
                template.scratch_sync = Some(
                    cairn_core::internal::node_scratch::placement::estimate(orch, resolved).await,
                );
                if let Some(estimate) = template.scratch_sync.as_mut() {
                    estimate.holder_executor_id = scratch_holder;
                }
            }
            let placement = BatchPlacement {
                environment: if batch_residence == BatchResidence::Home {
                    match (
                        logical_resolution.as_ref(),
                        run_context.as_ref(),
                        run_db.as_ref(),
                    ) {
                        (Some(resolution), Some(ctx), Some(db)) => Some(JobEnvironment {
                            db: db.clone(),
                            job_id: ctx.job_id.clone(),
                            base_commit: resolution.commit_id.clone(),
                        }),
                        _ => None,
                    }
                } else {
                    None
                },
                residence: batch_residence,
                commit_present,
                capacity_wait_budget: cairn_common::run_contract::declared_need(
                    declared_items(&payload),
                    sequential,
                ),
                ceiling_horizon_unix_ms,
                node_default: node_default.is_some(),
                home_selector: selectors.declared.clone(),
                hermetic_pin: None,
                hosted_work: cairn_fleet::candidate::HostedWork::of_batch(
                    template.command_class,
                    batch_statement(&resolved, sequential).as_ref(),
                ),
                template,
            };
            let output_owners = match (run_context.as_ref(), run_db.as_ref()) {
                (Some(ctx), Some(db)) if !page_call && control.nested.get().is_none() => {
                    capture::register(
                        orch,
                        db,
                        request,
                        control.correlation_payload(&request.payload),
                        ctx,
                        (
                            &control.request_id,
                            control
                                .ledger
                                .number()
                                .and_then(detached::BatchNumber::call),
                        ),
                        &resolved,
                        inferred_tool_use,
                    )
                    .await
                }
                _ => Vec::new(),
            };
            let item_count = resolved.len();
            let batch = ResolvedRunBatch {
                bucket_projection: projection,
                scoped_tools: payload
                    .commands
                    .iter()
                    .map(|item| item.scoped_tool.clone())
                    .collect(),
                request: request.clone(),
                run_context: run_context.clone(),
                output_owners,
                resolved,
                tool_use_id: tool_use_id.clone(),
                stop_on_error,
                originally_sequential: sequential,
                execution_residency: None,
                node_scratch: node_scratch.as_ref().map(|(grant, _)| grant.clone()),
                grant_widening: cited.as_ref().map(|cited| cited.widening.clone()),
            };
            let compile_coordinates = if let Some(target) = branch_target.as_ref() {
                target.run_compile_coordinates()
            } else if !commit_present {
                match logical_resolution.as_ref() {
                    Some(resolution) => {
                        cairn_core::internal::runs::branch::own_run_compile_coordinates(
                            orch, request, resolution,
                        )
                        .await
                    }
                    None => None,
                }
            } else {
                None
            };
            let settlement = RunBatchSettlement {
                compile_coordinates,
                compile_attempt: None,
                cited: cited.clone(),
                node_scratch: node_scratch.map(|(_, resolved)| resolved.scratch),
                scratch_affinity,
                node_default,
                default_clear_notice,
                request: request.clone(),
                run_context,
                commit_msg: payload.commit_msg,
                verdict_only: coordinate.verdict_only,
                revision_label,
                logical_resolution,
                snapshot_attribution: control.snapshot_attribution.clone(),
                store_lock,
                routed_request: Some(placement.template.clone()),
                cwd,
                tool_use_id,
                cd_advisory,
                interpreter_tip,
                vcs,
                status_before,
                marker_escape: marker_escape.clone(),
                machine_notes,
                prior_publication: None,
                item_count,
            };
            return off_frame(|| {
                run_routed_batch(orch, settlement, placement, batch, control, deadlines)
            })
            .await;
        }
    }

    let item_count = resolved.len();
    let batch = HostBatch {
        sent_payload: control.correlation_payload(&request.payload).clone(),
        request: request.clone(),
        cwd: cwd.clone(),
        tool_use_id: tool_use_id.clone(),
        run_context: run_context.clone(),
        resolved,
        sequential,
        stop_on_error,
    };
    let settlement = RunBatchSettlement {
        compile_coordinates: None,
        compile_attempt: None,
        cited: None,
        request: request.clone(),
        run_context,
        commit_msg: payload.commit_msg,
        verdict_only: coordinate.verdict_only,
        revision_label,
        logical_resolution,
        snapshot_attribution: control.snapshot_attribution.clone(),
        store_lock,
        routed_request: None,
        cwd,
        tool_use_id,
        cd_advisory,
        interpreter_tip,
        vcs,
        status_before,
        marker_escape,
        node_scratch: None,
        scratch_affinity: None,
        node_default: None,
        default_clear_notice: None,
        machine_notes,
        prior_publication: None,
        item_count,
    };
    let suspendable = batch.may_outlive_grace();
    off_frame(|| run_host_batch(orch, settlement, batch, control, deadlines, suspendable)).await
}

pub struct HostBatch {
    request: McpCallbackRequest,
    sent_payload: serde_json::Value,
    cwd: String,
    tool_use_id: String,
    run_context: Option<cairn_core_base::run_context::RunContext>,
    resolved: Vec<(String, Result<RunSpec, String>)>,
    sequential: bool,
    stop_on_error: bool,
}

impl HostBatch {
    fn may_outlive_grace(&self) -> bool {
        self.resolved.iter().any(|(_, spec)| match spec {
            Ok(RunSpec::ResponseCall { .. } | RunSpec::McpCall(_)) => true,
            Ok(RunSpec::ModelDoor { door, .. }) => door.outlives_grace(),
            _ => false,
        })
    }

    fn background(&self) -> Background {
        let mut background = Background::Never;
        for (_, spec) in &self.resolved {
            let (asked, timeout, unasked_goes) = match spec {
                Ok(RunSpec::McpCall(call)) => (call.background, call.timeout, true),
                Ok(RunSpec::ResponseCall {
                    background,
                    timeout,
                    ..
                }) => (*background, *timeout, false),
                _ => continue,
            };
            match asked {
                Some(true) => return Background::Now,
                None if unasked_goes && timeout.is_none() => {
                    background = Background::PastWindow;
                }
                _ => {}
            }
        }
        background
    }
}

const BACKGROUND_REQUESTED: &str = "an item in it asked for `background: true`";

const UNDECLARED_PAST_WINDOW: &str = "an MCP-tool call in it declared no `timeout` and was still running when this call's 120-second window closed";

async fn run_host_items(
    orch: &Orchestrator,
    batch: HostBatch,
    interrupt: Option<&InvocationInterrupt>,
    batch_request_id: Option<&str>,
) -> Vec<ItemOutcome> {
    let HostBatch {
        request,
        sent_payload,
        cwd,
        tool_use_id,
        run_context,
        resolved,
        sequential,
        stop_on_error,
    } = batch;
    if sequential {
        let mut outcomes: Vec<ItemOutcome> = Vec::with_capacity(resolved.len());
        for (index, (header, spec)) in resolved.into_iter().enumerate() {
            if interrupt.is_some_and(|interrupt| interrupt.fired().is_some()) {
                break;
            }
            let stream_id = run_item_stream_id(&tool_use_id, index);
            if let Some(request_id) = batch_request_id {
                detached::note_item_started(request_id, index);
            }
            let outcome = off_frame(|| {
                run_one(
                    orch,
                    &request,
                    &sent_payload,
                    &cwd,
                    &stream_id,
                    run_context.as_ref(),
                    batch_request_id,
                    header,
                    spec,
                    interrupt,
                )
            })
            .await;
            if let Some(request_id) = batch_request_id {
                // WHY: a suspension re-runs the whole call, so it counts as finished.
                detached::note_item_finished(
                    request_id,
                    index,
                    outcome.succeeded || outcome.suspended,
                );
            }
            let stop = outcome.suspended || (!outcome.succeeded && stop_on_error);
            outcomes.push(outcome);
            if stop {
                break;
            }
        }
        return outcomes;
    }
    // WHY: each item task is wrapped in `AbortOnDrop`: a bare spawned task would outlive a
    // cancelled call and keep its process group running.
    let mut handles = Vec::with_capacity(resolved.len());
    for (index, (header, spec)) in resolved.into_iter().enumerate() {
        let orch = orch.clone();
        let cwd = cwd.clone();
        let stream_id = run_item_stream_id(&tool_use_id, index);
        let run_context = run_context.clone();
        let request = request.clone();
        let sent_payload = sent_payload.clone();
        let interrupt = interrupt.cloned();
        let batch_request_id = batch_request_id.map(str::to_owned);
        handles.push(AbortOnDrop(cairn_common::task::spawn(async move {
            if let Some(request_id) = batch_request_id.as_deref() {
                detached::note_item_started(request_id, index);
            }
            let outcome = run_one(
                &orch,
                &request,
                &sent_payload,
                &cwd,
                &stream_id,
                run_context.as_ref(),
                batch_request_id.as_deref(),
                header,
                spec,
                interrupt.as_ref(),
            )
            .await;
            if let Some(request_id) = batch_request_id.as_deref() {
                detached::note_item_finished(request_id, index, outcome.succeeded);
            }
            outcome
        })));
    }
    let mut outcomes = Vec::with_capacity(handles.len());
    for handle in &mut handles {
        match (&mut handle.0).await {
            Ok(outcome) => outcomes.push(outcome),
            Err(e) => outcomes.push(ItemOutcome::failed(
                "<item>".to_string(),
                format!("Failed to join run task: {e}"),
            )),
        }
    }
    outcomes
}

async fn settle_host_batch(
    orch: &Orchestrator,
    settlement: &RunBatchSettlement,
    outcomes: Vec<ItemOutcome>,
) -> SettledRunBatch {
    settle_run_batch(
        orch,
        settlement,
        BatchResidence::Home,
        outcomes,
        None,
        None,
        None,
        None,
        None,
    )
    .await
}

fn joined_host_outcomes(
    joined: Result<Vec<ItemOutcome>, tokio::task::JoinError>,
) -> Vec<ItemOutcome> {
    joined.unwrap_or_else(|error| {
        vec![ItemOutcome::failed(
            "<batch>".to_string(),
            format!("Failed to join run task: {error}"),
        )]
    })
}

async fn run_host_batch(
    orch: &Orchestrator,
    settlement: RunBatchSettlement,
    batch: HostBatch,
    control: &std::sync::Arc<BatchControl>,
    deadlines: CallDeadlines,
    suspendable: bool,
) -> String {
    let background = batch.background();
    control.set_facts(BatchFacts {
        store_lock: settlement.store_lock.clone(),
        host: true,
        may_park: suspendable,
        verdict_only: settlement.verdict_only,
        background,
    });
    if control.facts().background == Background::Now {
        control.backgrounded.notify_one();
    }
    control.phase_done("prepare");
    let (interrupter, interrupt) = cairn_core::responses::interruption();
    control.set_interrupter(interrupter);
    control.prepared_for_steering.notify_one();
    let (task_orch, request_id) = (orch.clone(), control.request_id.clone());
    let mut handle = cairn_common::task::spawn(async move {
        run_host_items(&task_orch, batch, Some(&interrupt), Some(&request_id)).await
    });
    let ceiling = deadlines.arrival + RUN_BATCH_CEILING;
    let joined = match tokio::time::timeout_at(ceiling, &mut handle).await {
        Ok(joined) => joined,
        Err(_) => {
            control.interrupt(Interruption::Capped {
                limit: RUN_BATCH_CEILING,
                name: "run batch ceiling",
                why: RUN_ITEM_CEILING_WHY,
            });
            handle.await
        }
    };
    control.phase_done("place+run");
    if !control.begin_settling() {
        return run_envelope(abandoned_batch_text(), Vec::new());
    }
    let mut settled =
        off_frame(|| settle_host_batch(orch, &settlement, joined_host_outcomes(joined))).await;
    if let Some(note) = control.late_cancel_note() {
        settled.text.push_str(&format!("\n\nNote: {note}."));
    }
    control.phase_done("settle");
    let verdict = match control.cancelled() {
        Some(_) if settled.verdict != detached::SUCCEEDED_VERDICT => "it was cancelled".to_string(),
        _ => settled.verdict.clone(),
    };
    control.set_verdict(verdict);
    settled_envelope(settled)
}

#[cfg(any(test, feature = "test-utils"))]
pub async fn run_suspendable_host_batch(
    orch: &Orchestrator,
    settlement: RunBatchSettlement,
    batch: HostBatch,
    grace: std::time::Duration,
) -> String {
    run_host_batch_declaring(orch, settlement, batch, grace, None).await
}

#[cfg(any(test, feature = "test-utils"))]
pub async fn run_host_batch_declaring(
    orch: &Orchestrator,
    settlement: RunBatchSettlement,
    batch: HostBatch,
    grace: std::time::Duration,
    need: Option<std::time::Duration>,
) -> String {
    let request = settlement.request.clone();
    let deadlines = CallDeadlines::new(
        tokio::time::Instant::now(),
        grace,
        answer_reserve(),
        cairn_common::callback_contract::LEGACY_RUN_ANSWER_BOUND,
        need,
    );
    let control = BatchControl::new(settlement.commit_msg.is_some());
    let (tx, rx) = tokio::sync::oneshot::channel();
    let (task_orch, task_control) = (orch.clone(), control.clone());
    control.set_items(
        batch
            .resolved
            .iter()
            .map(|(header, _)| header.clone())
            .collect(),
    );
    let live = detached::LiveBatch::claim(&control);
    cairn_common::task::spawn(async move {
        let _live = live;
        let envelope = run_host_batch(
            &task_orch,
            settlement,
            batch,
            &task_control,
            deadlines,
            true,
        )
        .await;
        let _ = tx.send(BatchAnswer::from_envelope(envelope));
    });
    answer_call(orch, &request, deadlines, control, rx).await
}

const RUN_GRACE_WINDOW: std::time::Duration =
    std::time::Duration::from_millis(cairn_common::run_contract::RUN_GRACE_WINDOW_MS);

const RUN_BATCH_CEILING: std::time::Duration =
    std::time::Duration::from_millis(cairn_common::run_contract::RUN_BATCH_CEILING_MS as u64);

// WHY: `RUN_BATCH_CEILING` deliberately has no such override: shortening it would cancel every
// concurrent batch in the process.
fn run_grace_window() -> std::time::Duration {
    std::env::var("CAIRN_RUN_GRACE_MS")
        .ok()
        .and_then(|raw| {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                None
            } else {
                trimmed.parse::<u64>().ok()
            }
        })
        .map(std::time::Duration::from_millis)
        .unwrap_or(RUN_GRACE_WINDOW)
}

const RUN_CEILING_DETAIL: &str = "it exceeded the 6-hour ceiling for a single `run` batch and was killed. A process meant to keep running belongs in a terminal: `write cairn:~/terminal/<slug>`.";

#[cfg(test)]
mod item_status_tests {
    use super::*;
    use cairn_common::read::{AnchoredText, RunBatchEnvelope, RunItemEnd};

    fn item(exit_code: i32) -> ItemOutcome {
        ItemOutcome {
            succeeded: exit_code == 0,
            exit_code: Some(exit_code),
            ..ItemOutcome::failed("cmd".to_string(), "out")
        }
    }

    const RAN_ON: &str = "Ran on **bbs** (linux). Took 1s.\n\nout\n\nExit code: 1";

    fn settle(outcomes: Vec<ItemOutcome>, item_count: usize) -> RunBatchEnvelope {
        let settled = SettledRunBatch::settled(
            AnchoredText::new(RAN_ON.to_string(), Vec::new()),
            outcomes,
            item_count,
        );
        serde_json::from_str(&settled_envelope(settled)).unwrap()
    }

    #[test]
    fn an_item_that_exits_one_fails_the_call_and_leads_the_text() {
        let envelope = settle(vec![item(1)], 1);
        assert!(envelope.is_error());
        assert_eq!(envelope.items[0].exit_code, Some(1));
        assert_eq!(envelope.items[0].ended, RunItemEnd::Exited);
        assert_eq!(
            envelope.text,
            format!("1 of 1 item failed: item 1 exited 1.\n\n{RAN_ON}")
        );
        let answer = BatchAnswer::from_envelope(serde_json::to_string(&envelope).unwrap());
        assert!(answer.is_error);
        assert!(answer.resume_text.starts_with("1 of 1 item failed"));
    }

    #[test]
    fn one_failure_in_a_batch_is_named_by_its_position() {
        let envelope = settle(vec![item(0), item(2)], 2);
        assert!(envelope.is_error());
        assert!(envelope
            .text
            .starts_with("1 of 2 items failed: item 2 exited 2.\n\nRan on"));
        assert!(envelope.items[0].succeeded);
        assert_eq!(envelope.items[1].exit_code, Some(2));
    }

    #[test]
    fn an_all_success_batch_opens_as_it_always_did() {
        let envelope = settle(vec![item(0), item(0)], 2);
        assert!(!envelope.is_error());
        assert_eq!(envelope.text, RAN_ON);
        assert_eq!(envelope.items.len(), 2);
        assert!(!BatchAnswer::from_envelope(serde_json::to_string(&envelope).unwrap()).is_error);
    }

    #[test]
    fn items_a_stopped_sequential_batch_never_started_are_reported_as_not_run() {
        let envelope = settle(vec![item(1)], 3);
        assert_eq!(envelope.items.len(), 3);
        assert_eq!(envelope.items[2].ended, RunItemEnd::NotRun);
        assert!(envelope
            .text
            .starts_with("1 of 3 items failed: item 1 exited 1; item 2, item 3 did not run."));
    }

    #[test]
    fn a_batch_that_ended_without_its_items_is_typed_by_its_failure() {
        let cancelled: RunBatchEnvelope =
            serde_json::from_str(&RunFailure::Cancelled(None).envelope()).unwrap();
        assert!(cancelled.is_error());
        assert!(cancelled.items.is_empty());
        assert_eq!(cancelled.batch.unwrap().ended, RunItemEnd::Cancelled);
        let lost: RunBatchEnvelope =
            serde_json::from_str(&RunFailure::LostToRestart { commits: false }.envelope()).unwrap();
        assert_eq!(lost.batch.unwrap().ended, RunItemEnd::Lost);
    }
}

struct JobEnvironment {
    db: std::sync::Arc<cairn_core_base::storage::LocalDb>,
    job_id: String,
    base_commit: String,
}

pub struct BatchPlacement {
    template: CellRequest,
    environment: Option<JobEnvironment>,
    residence: BatchResidence,
    commit_present: bool,
    capacity_wait_budget: Option<std::time::Duration>,
    ceiling_horizon_unix_ms: u64,
    node_default: bool,
    home_selector: Option<ExecutorSelector>,
    hermetic_pin: Option<String>,
    hosted_work: cairn_fleet::candidate::HostedWork,
}

impl BatchPlacement {
    fn begin_waiting_for_room(&mut self) -> (CapacityWait, Option<WaitHorizon>) {
        let (deadline, horizon) = room_wait_horizon(
            cairn_fleet::unix_time_ms(),
            self.capacity_wait_budget,
            self.ceiling_horizon_unix_ms,
        );
        self.template.wait_horizon_unix_ms = deadline;
        (CapacityWait::new(self.capacity_wait_budget), horizon)
    }

    fn attempt(
        &self,
        home: Option<&HomeExecutor>,
        fenced: bool,
        residence: BatchResidence,
        basis: PinBasis,
    ) -> CellRequest {
        let mut request = self.template.clone();
        request.attempt_id = Uuid::new_v4().to_string();
        // WHY: a shared home cannot restore its whole tree, so a commitless batch is decided PureVerdict
        // before it runs and the executor undoes only the paths it changed.
        if !self.commit_present && (fenced || residence == BatchResidence::Detached) {
            request.mutation_policy = MutationPolicy::PureVerdict;
        }
        let (pin, basis) = match residence {
            BatchResidence::Home => (home_bound_pin(home), basis),
            BatchResidence::Detached => (self.hermetic_pin.clone(), PinBasis::Warmth),
        };
        request.pin_basis = pin.as_ref().map(|_| basis);
        request.pinned_executor_id = pin;
        let named = request
            .executor
            .as_ref()
            .is_some_and(|selector| selector.name.is_some());
        if residence == BatchResidence::Detached && request.pinned_executor_id.is_none() && !named {
            request.placement_mobility =
                cairn_common::executor_protocol::PlacementMobility::SpillEligible;
        }
        request
    }

    fn attempt_with_home_exclusion(
        &self,
        home: Option<&HomeExecutor>,
        fenced: bool,
        residence: BatchResidence,
        basis: PinBasis,
        excluded_home: Option<&str>,
    ) -> CellRequest {
        let mut request = self.attempt(home, fenced, residence, basis);
        if let Some(id) = excluded_home.filter(|id| {
            residence == BatchResidence::Detached
                && !request.avoided_executor_ids.iter().any(|avoid| avoid == id)
        }) {
            request.avoided_executor_ids.push(id.to_owned());
        }
        request
    }

    fn go_hermetic(
        &mut self,
        occupant: &occupancy::Occupant,
        home_machine: Option<String>,
        home_name: Option<&str>,
    ) -> String {
        self.environment = None;
        self.residence = BatchResidence::Detached;
        let named = self
            .template
            .executor
            .as_ref()
            .is_some_and(|selector| !selector.is_empty());
        if !named {
            self.hermetic_pin = home_machine;
        }
        hermetic_note(occupant, home_name)
    }
}

fn hermetic_note(occupant: &occupancy::Occupant, home_machine: Option<&str>) -> String {
    if occupant.request_id.starts_with("terminal-refresh:") {
        return "It ran on a cell of its own at the branch's committed tip; its edits were discarded. The job's working tree was reconciling its terminal checkout.".into();
    }
    let on = home_machine
        .map(|machine| format!(" on {machine}"))
        .unwrap_or_default();
    format!(
        "It ran on a cell of its own at the branch's committed tip; its edits were discarded. The job's working tree{on} was running batch `{}`.",
        occupant.handle
    )
}

pub fn home_wait_sentence(occupant: &occupancy::Occupant, home_machine: Option<&str>) -> String {
    if occupant.request_id.starts_with("terminal-refresh:") {
        return "waiting for the job's residency: reconciling its terminal checkout".into();
    }
    if occupant.executor_id.is_none() {
        return format!(
            "waiting for the job's residency: `{}` holds it and has not started, still acquiring the job's execution environment",
            occupant.handle
        );
    }
    let on = home_machine
        .map(|machine| format!(" on {machine}"))
        .unwrap_or_default();
    format!(
        "waiting for the job's residency{on}: running `{}`",
        occupant.handle
    )
}

const HOME_WAIT_POLL: std::time::Duration = std::time::Duration::from_secs(1);

const HOME_ACQUISITION_WATCH: std::time::Duration = std::time::Duration::from_secs(2);

#[derive(Debug, PartialEq, Eq)]
struct HomeReattachmentWait {
    waiting: String,
    refusal: Option<String>,
}

fn home_reattachment_wait(
    reattachment: &cairn_fleet::residency_store::HomeReattachment,
    budget: Option<std::time::Duration>,
    now_unix_ms: u64,
) -> HomeReattachmentWait {
    let machine = &reattachment.executor_name;
    let doing = reattachment
        .phase
        .clone()
        .unwrap_or_else(|| format!("{machine} has not answered yet"));
    let since = chrono::DateTime::from_timestamp_millis(reattachment.since_unix_ms as i64)
        .map(|at| format!(" (since {})", at.format("%H:%M:%SZ")))
        .unwrap_or_default();
    let waited_ms = now_unix_ms.saturating_sub(reattachment.since_unix_ms);
    let refusal = budget
        .filter(|budget| u128::from(waited_ms) > budget.as_millis())
        .map(|budget| {
            format!(
                "its job's execution environment already exists on {machine}, but {machine} did not hand it over within this batch's declared {} timeout: {doing}. Nothing was being built for it, so the batch is answered now rather than held to the batch ceiling; run it again, or declare a longer timeout to wait longer",
                describe_budget(budget)
            )
        });
    HomeReattachmentWait {
        waiting: format!("acquiring the job's execution environment on {machine}: {doing}{since}"),
        refusal,
    }
}

fn describe_budget(budget: std::time::Duration) -> String {
    let seconds = budget.as_secs();
    if seconds >= 60 && seconds.is_multiple_of(60) {
        format!("{}m", seconds / 60)
    } else {
        format!("{seconds}s")
    }
}

async fn acquire_home_reporting(
    orch: &Orchestrator,
    control: &BatchControl,
    request_id: &str,
    job_id: &str,
    budget: Option<std::time::Duration>,
    acquisition: impl std::future::Future<
        Output = Result<
            cairn_common::executor_protocol::ResidencyFence,
            cairn_fleet::placement::PlacementRefusal,
        >,
    >,
) -> Result<cairn_common::executor_protocol::ResidencyFence, cairn_fleet::placement::PlacementRefusal>
{
    let holder = cairn_common::executor_protocol::ResidencyHolder::Job {
        job_id: job_id.to_owned(),
    };
    let mut acquisition = std::pin::pin!(acquisition);
    let mut said: Option<String> = None;
    loop {
        tokio::select! {
            acquired = &mut acquisition => return acquired,
            () = tokio::time::sleep(HOME_ACQUISITION_WATCH) => {}
        }
        let Some(reattachment) = orch.fleet.home_reattachment(&holder) else {
            if said.take().is_some() {
                control
                    .set_waiting("acquiring the job's execution environment".to_string())
                    .await;
            }
            continue;
        };
        let wait = home_reattachment_wait(&reattachment, budget, cairn_fleet::unix_time_ms());
        if said.as_deref() != Some(wait.waiting.as_str()) {
            log::info!("run batch {request_id} is {}", wait.waiting);
            control.set_waiting(wait.waiting.clone()).await;
            said = Some(wait.waiting);
        }
        if let Some(refusal) = wait.refusal {
            log::warn!(
                "run batch {request_id} stops acquiring its job's execution environment: {refusal}"
            );
            return Err(cairn_fleet::placement::PlacementRefusal::structural(
                refusal,
            ));
        }
    }
}

impl BatchPlacement {
    async fn unavailable_home(&self, orch: &Orchestrator) -> Option<(String, String)> {
        let environment = self.environment.as_ref()?;
        let holder = cairn_common::executor_protocol::ResidencyHolder::Job {
            job_id: environment.job_id.clone(),
        };
        let (home, sentence) = orch
            .fleet
            .home_unavailable_for_rejoin(&holder, &environment.job_id)?;
        orch.fleet.update_alternative(&home, &self.template)?;
        let selector = self
            .template
            .executor
            .as_ref()
            .filter(|selector| !selector.is_empty());
        let facts = home_facts(
            orch,
            Some(&environment.db),
            &environment.job_id,
            Some((home.as_str(), true)),
            HomeConstraints {
                selector,
                commit_present: self.commit_present,
                ..HomeConstraints::default()
            },
        )
        .await;
        matches!(
            pin_basis(selector, facts.as_ref(), self.commit_present),
            PinBasis::Warmth
        )
        .then_some((home, sentence))
    }

    async fn alternative_appears(&self, orch: &Orchestrator) {
        loop {
            tokio::time::sleep(HOME_ACQUISITION_WATCH).await;
            if self.unavailable_home(orch).await.is_some() {
                return;
            }
        }
    }

    async fn residence_for(
        &self,
        orch: &Orchestrator,
        home: Option<&HomeExecutor>,
        cannot_place: Option<&CannotPlace>,
    ) -> Result<(BatchResidence, Option<UpdateGap>, PinBasis), String> {
        let selector = self
            .template
            .executor
            .as_ref()
            .filter(|selector| !selector.is_empty());
        let Some(environment) = self.environment.as_ref() else {
            return Ok((self.residence, None, PinBasis::Warmth));
        };
        let outdated_protocol = home.and_then(|home| {
            let detail = orch
                .fleet
                .home_protocol_refusal(&home.executor_id, &self.template)?;
            Some(OutdatedHome {
                detail,
                alternative_executor_id: orch
                    .fleet
                    .update_alternative(&home.executor_id, &self.template),
            })
        });
        let facts = home_facts(
            orch,
            Some(&environment.db),
            &environment.job_id,
            home.map(|home| (home.executor_id.as_str(), true)),
            HomeConstraints {
                selector,
                commit_present: self.commit_present,
                cannot_place: cannot_place.cloned(),
                outdated_protocol,
            },
        )
        .await;
        let residence = BatchResidence::decide(selector, facts.as_ref(), self.commit_present)?;
        let gap = facts
            .as_ref()
            .and_then(|home| update_gap(selector, home, residence, self.commit_present));
        let basis = pin_basis(selector, facts.as_ref(), self.commit_present);
        Ok((residence, gap, basis))
    }
}

struct HomeExecutor {
    executor_id: String,
}

fn resolve_home_executor(
    orch: &Orchestrator,
    fence: Option<&cairn_common::executor_protocol::ResidencyFence>,
) -> Option<HomeExecutor> {
    let executor_id = orch.fleet.residency_route_executor(&fence?.holder)?;
    Some(HomeExecutor { executor_id })
}

fn home_bound_pin(home: Option<&HomeExecutor>) -> Option<String> {
    home.map(|home| home.executor_id.clone())
}

enum PlacedBatch {
    Cell(Box<CellOutcome>, BatchResidence, Box<PlacementNotes>),
    Refused(String),
    NoEnvironment(String),
    NoRoom(String),
}

struct BatchAttempts {
    placed: PlacedBatch,
    grant_without_result: Option<cairn_fleet::execution_lifetime::GrantWithoutResult>,
}

async fn prepare_bucket_projection(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    request_id: &str,
    mut buckets: Vec<cairn_buckets::RunBucketProjection>,
    expires_at: u64,
) -> Result<cairn_common::executor_protocol::ProcessBucketProjection, String> {
    use cairn_common::executor_protocol::{ProcessBucketProjection, ProcessBucketProjectionFile};
    for bucket in &mut buckets {
        bucket.uri =
            cairn_core::internal::resource_support::home::resolve_home_relative_resource_uri(
                &orch.db,
                request,
                &bucket.uri,
            )
            .await?;
    }
    let actor = cairn_buckets::BucketActor::from_request(orch, request)
        .await
        .map_err(|error| error.to_string())?;
    let snapshot = orch
        .buckets()
        .map_err(|error| error.to_string())?
        .snapshot_projection(&actor, request_id, &buckets, expires_at as i64)
        .await
        .map_err(|error| error.to_string())?;
    Ok(ProcessBucketProjection {
        token: snapshot.id,
        aliases: snapshot.aliases,
        files: snapshot
            .files
            .into_iter()
            .map(|file| ProcessBucketProjectionFile {
                alias: file.alias,
                path: file.path,
                sha256: file.sha256,
                size: file.size,
            })
            .collect(),
    })
}

async fn release_bucket_projection(orch: &Orchestrator, projection: Option<&str>) {
    if let (Some(projection), Ok(service)) = (projection, orch.buckets()) {
        if let Err(error) = service.release_projection(projection).await {
            tracing::warn!(%error, "could not release bucket projection pins");
        }
    }
}

async fn run_routed_batch(
    orch: &Orchestrator,
    mut settlement: RunBatchSettlement,
    placement: BatchPlacement,
    batch: ResolvedRunBatch,
    control: &std::sync::Arc<BatchControl>,
    deadlines: CallDeadlines,
) -> String {
    let projection = batch
        .bucket_projection
        .as_ref()
        .map(|projection| projection.token.clone());
    let output_owners = batch.output_owners.clone();
    control.set_facts(BatchFacts {
        store_lock: settlement.store_lock.clone(),
        host: false,
        may_park: true,
        verdict_only: settlement.verdict_only,
        background: Background::Never,
    });
    control.set_persisted(settlement.persist(placement.residence));
    if let Err(error) = control.persist_recorded_settlement(&orch.fleet).await {
        release_bucket_projection(orch, projection.as_deref()).await;
        capture::finish_pending(orch, &output_owners).await;
        return run_envelope(error, Vec::new());
    }
    control.begin_placement("waiting to be placed".to_string());
    control.prepared_for_steering.notify_one();
    if control.facts().background == Background::Now {
        control.backgrounded.notify_one();
    }
    control.phase_done("prepare");
    let task_orch = orch.clone();
    let task_control = control.clone();
    let mut handle = cairn_common::task::spawn(async move {
        let result = place_and_run_batch(&task_orch, placement, batch, task_control).await;
        release_bucket_projection(&task_orch, projection.as_deref()).await;
        result
    });
    let ceiling = deadlines.arrival + RUN_BATCH_CEILING;
    let (joined, ceiling_detail) = match tokio::time::timeout_at(ceiling, &mut handle).await {
        Ok(joined) => (joined, routed_cancel_detail(control, false)),
        Err(_) => {
            control.stop(orch);
            (handle.await, routed_cancel_detail(control, true))
        }
    };
    capture::finish_pending(orch, &output_owners).await;
    control.phase_done("place+run");
    if !control.begin_settling() {
        return run_envelope(abandoned_batch_text(), Vec::new());
    }
    if let Ok(BatchAttempts {
        placed:
            PlacedBatch::Refused(detail)
            | PlacedBatch::NoEnvironment(detail)
            | PlacedBatch::NoRoom(detail),
        ..
    }) = &joined
    {
        control.ledger.note_refusal(detail);
    }
    let mut settled =
        settle_bound_joined_batch(orch, &mut settlement, control, joined, ceiling_detail).await;
    if let Some(note) = control.late_cancel_note() {
        settled.text.push_str(&format!("\n\nNote: {note}."));
    }
    control.phase_done("settle");
    control.set_verdict(settled.verdict.clone());
    settled_envelope(settled)
}

async fn settle_bound_joined_batch(
    orch: &Orchestrator,
    settlement: &mut RunBatchSettlement,
    control: &BatchControl,
    joined: Result<BatchAttempts, tokio::task::JoinError>,
    ceiling_detail: Option<String>,
) -> SettledRunBatch {
    settlement.apply_compile_binding(control);
    if let Some(bound) = control.bound.get() {
        settlement.logical_resolution = Some(bound.clone());
        if let Some(request) = settlement.routed_request.as_mut() {
            request.base_commit = bound.commit_id.clone();
        }
    }
    let handle = control.handle();
    off_frame(|| settle_joined_batch(orch, &handle, settlement, control, joined, ceiling_detail))
        .await
}

fn routed_cancel_detail(control: &BatchControl, hit_ceiling: bool) -> Option<String> {
    if hit_ceiling {
        return Some(RUN_CEILING_DETAIL.to_string());
    }
    control.cancelled_detail()
}

fn abandoned_batch_text() -> String {
    RunFailure::Cancelled(Some(
        "its call could not be parked, so the batch was cancelled before it published anything."
            .to_string(),
    ))
    .text()
}

const CAPACITY_RETRY_INITIAL: std::time::Duration = std::time::Duration::from_secs(1);
const CAPACITY_RETRY_MAX: std::time::Duration = std::time::Duration::from_secs(5);

fn jittered(backoff: std::time::Duration) -> std::time::Duration {
    let span = backoff.as_millis().max(1) as u64;
    let offset = cairn_fleet::unix_time_ms() % span;
    backoff + std::time::Duration::from_millis(offset)
}

struct CapacityWait {
    started: std::time::Instant,
    backoff: std::time::Duration,
    budget: Option<std::time::Duration>,
}

impl CapacityWait {
    fn new(budget: Option<std::time::Duration>) -> Self {
        Self {
            started: std::time::Instant::now(),
            backoff: CAPACITY_RETRY_INITIAL,
            budget,
        }
    }

    async fn hold(&mut self, handle: &str, diagnostic: &str) -> Result<(), String> {
        self.hold_for(handle, diagnostic, "the machine had no room to run it")
            .await
    }

    async fn hold_binding(&mut self, handle: &str, diagnostic: &str) -> Result<(), String> {
        self.hold_for(handle, diagnostic, "the branch could not be bound at grant")
            .await
    }

    async fn hold_for(
        &mut self,
        handle: &str,
        diagnostic: &str,
        reason: &str,
    ) -> Result<(), String> {
        self.check_budget(handle, diagnostic, reason)?;
        log::info!("run batch {handle} is waiting rather than refusing ({reason}): {diagnostic}");
        tokio::time::sleep(jittered(self.backoff)).await;
        self.backoff = (self.backoff * 2).min(CAPACITY_RETRY_MAX);
        Ok(())
    }

    fn check_budget(&self, handle: &str, diagnostic: &str, reason: &str) -> Result<(), String> {
        if let Some(budget) = self.budget {
            let elapsed = self.started.elapsed();
            if elapsed >= budget {
                let horizon = WaitHorizon::DeclaredTimeout(budget.as_millis() as u64).describe();
                return Err(format!(
                    "{reason}, and the wait budget ({horizon}) elapsed while the batch queued: {diagnostic}

Lifecycle: `{handle}`.",
                ));
            }
        }
        Ok(())
    }
}

async fn place_and_run_batch(
    orch: &Orchestrator,
    placement: BatchPlacement,
    batch: ResolvedRunBatch,
    control: std::sync::Arc<BatchControl>,
) -> BatchAttempts {
    let mut grant_without_result = None;
    let placed =
        place_and_run_attempts(orch, placement, batch, &control, &mut grant_without_result).await;
    BatchAttempts {
        placed,
        grant_without_result,
    }
}

async fn place_and_run_attempts(
    orch: &Orchestrator,
    mut placement: BatchPlacement,
    batch: ResolvedRunBatch,
    control: &std::sync::Arc<BatchControl>,
    grant_without_result: &mut Option<cairn_fleet::execution_lifetime::GrantWithoutResult>,
) -> PlacedBatch {
    let cancelled = &control.stop_placement;
    let request_id = placement.template.request_id.clone();
    let cancelled_batch = |residence| {
        PlacedBatch::Cell(
            Box::new(CellOutcome::Cancelled {
                request_id: request_id.clone(),
                attempt_id: String::new(),
            }),
            residence,
            Box::default(),
        )
    };
    if cancelled.is_stopped() {
        return cancelled_batch(placement.residence);
    }
    let mut provisioning = CapacityWait::new(None);
    let mut waiting_for_room: Option<CapacityWait> = None;
    let mut wait_horizon = None;
    let mut home_ceiling: Option<CannotPlace> = None;
    let mut last_release: Option<(Option<String>, CannotPlace)> = None;
    let mut pending_unpin: Option<(String, &'static str)> = None;
    let mut superseded_fence: Option<cairn_common::executor_protocol::ResidencyFence> = None;
    let mut hermetic = None;
    let tenancy = match placement.environment.as_ref().map(|env| env.job_id.clone()) {
        None => None,
        Some(job_id) => loop {
            match occupancy::claim(
                &job_id,
                &request_id,
                &control.handle(),
                placement.commit_present,
            ) {
                occupancy::HomeClaim::Tenant(tenancy) => {
                    let refresh_orch = orch.clone();
                    let refresh_job = job_id.clone();
                    break Some(tenancy.refresh_on_release(move || {
                        cairn_core::internal::orchestrator::base_advance::refresh_vacated_job_terminals(
                            refresh_orch,
                            refresh_job,
                        );
                    }));
                }
                occupancy::HomeClaim::Elsewhere(occupant) => {
                    log::info!(
                        "run batch {request_id} has no commit_msg and its job's home is running {}; it runs on a cell of its own",
                        occupant.request_id
                    );
                    let home_machine = occupant.executor_id.clone().or_else(|| {
                        orch.fleet
                            .predicted_job_home(
                                &cairn_common::executor_protocol::ResidencyHolder::Job {
                                    job_id: job_id.clone(),
                                },
                            )
                            .map(|home| home.executor_id)
                    });
                    let home_name = home_machine
                        .as_deref()
                        .map(|id| orch.fleet.executor_name_for_text(id));
                    hermetic =
                        Some(placement.go_hermetic(&occupant, home_machine, home_name.as_deref()));
                    control.leave_home();
                    break None;
                }
                occupancy::HomeClaim::Wait(occupant) => {
                    let machine = occupant
                        .executor_id
                        .as_deref()
                        .map(|id| orch.fleet.executor_name_for_text(id));
                    let waiting = home_wait_sentence(&occupant, machine.as_deref());
                    if control.unplaced().as_deref() != Some(waiting.as_str()) {
                        log::info!("run batch {request_id} carries a commit_msg and is {waiting}");
                    }
                    control.set_waiting(waiting).await;
                    if cancelled
                        .until(occupancy::vacancy(&job_id, &request_id, HOME_WAIT_POLL))
                        .await
                        .is_none()
                    {
                        return cancelled_batch(placement.residence);
                    }
                }
            }
        },
    };
    let hermetic_home = placement.hermetic_pin.clone();
    loop {
        if cancelled.is_stopped() {
            return cancelled_batch(placement.residence);
        }
        let unavailable_home = match cancelled.until(placement.unavailable_home(orch)).await {
            Some(unavailable) => unavailable,
            None => return cancelled_batch(placement.residence),
        };
        if let Some((home_id, sentence)) = unavailable_home.as_ref() {
            log::info!(
                "run batch {request_id} does not rejoin its job's home: {sentence}; it waits to run on a fitting peer"
            );
            pending_unpin = Some((home_id.clone(), "unavailable"));
        } else if placement.environment.is_some() {
            control
                .set_waiting("acquiring the job's execution environment".to_string())
                .await;
        }
        let fence = match placement
            .environment
            .as_ref()
            .filter(|_| unavailable_home.is_none())
        {
            None => None,
            Some(environment) => match cancelled
                .until(async {
                    tokio::select! {
                        acquired = acquire_home_reporting(
                            orch,
                            control,
                            &request_id,
                            &environment.job_id,
                            placement.capacity_wait_budget,
                            cairn_core::internal::fleet::residency::acquire_job_residency(
                                orch,
                                &environment.db,
                                &environment.job_id,
                                &environment.base_commit,
                                placement.ceiling_horizon_unix_ms,
                                placement.template.waiting_since_unix_ms,
                                placement.home_selector.as_ref(),
                                placement.template.explicit_executor_name.as_deref(),
                                placement.template.scratch_sync.clone(),
                                placement.template.fenced_spawn,
                                placement.hosted_work.clone(),
                            ),
                        ) => Some(acquired),
                        () = placement.alternative_appears(orch) => None,
                    }
                })
                .await
            {
                Some(None) => {
                    log::info!(
                        "run batch {request_id} stops waiting on its job's unavailable home: another machine can run it now"
                    );
                    continue;
                }
                Some(Some(Ok(fence))) => Some(fence),
                Some(Some(Err(refusal))) if refusal.verdict.is_capacity() => {
                    control
                        .set_waiting(format!("waiting for room: {}", refusal.diagnostic))
                        .await;
                    let wait = waiting_for_room.as_mut().unwrap_or(&mut provisioning);
                    match cancelled
                        .until(wait.hold(&control.handle(), &refusal.diagnostic))
                        .await
                    {
                        Some(Ok(())) => continue,
                        Some(Err(spent)) => return PlacedBatch::NoRoom(spent),
                        None => return cancelled_batch(placement.residence),
                    }
                }
                Some(Some(Err(refusal))) => return PlacedBatch::NoEnvironment(refusal.diagnostic),
                None => return cancelled_batch(placement.residence),
            },
        };
        if waiting_for_room.is_none() {
            let (wait, horizon) = placement.begin_waiting_for_room();
            waiting_for_room = Some(wait);
            wait_horizon = horizon;
        }
        let home = resolve_home_executor(orch, fence.as_ref());
        if let (Some(tenancy), Some(home)) = (tenancy.as_ref(), home.as_ref()) {
            tenancy.located(&home.executor_id);
        }
        let home_id = home
            .as_ref()
            .map(|home| home.executor_id.clone())
            .or_else(|| hermetic_home.clone());
        let about_home = home_ceiling.clone().or_else(|| {
            last_release
                .as_ref()
                .filter(|(from, release)| {
                    released_away_from_home(from.as_deref(), release, home_id.as_deref())
                })
                .map(|(_, release)| release.clone())
        });
        let (residence, gap, basis) = if unavailable_home.is_some() {
            (BatchResidence::Detached, None, PinBasis::Warmth)
        } else {
            match cancelled
                .until(placement.residence_for(orch, home.as_ref(), about_home.as_ref()))
                .await
            {
                Some(Ok(decided)) => decided,
                Some(Err(refusal)) => return PlacedBatch::Refused(refusal),
                None => return cancelled_batch(placement.residence),
            }
        };
        let release = last_release
            .as_ref()
            .map(|(_, release)| release.clone())
            .or_else(|| home_ceiling.clone());
        let drained_home = match residence {
            BatchResidence::Home if !matches!(basis, PinBasis::Warmth) => fence
                .as_ref()
                .and_then(|fence| orch.fleet.drained_home_holding(&fence.holder))
                .map(|home| home.sentence()),
            BatchResidence::Home | BatchResidence::Detached => None,
        };
        if let Some(UpdateGap::Waits(outdated)) = &gap {
            control
                .set_waiting(format!("waiting for the job's residency: {outdated}"))
                .await;
            let wait = waiting_for_room
                .as_mut()
                .expect("the batch began waiting for room once its home was acquired");
            match cancelled
                .until(wait.hold(&control.handle(), outdated))
                .await
            {
                Some(Ok(())) => continue,
                Some(Err(spent)) => return PlacedBatch::NoRoom(spent),
                None => return cancelled_batch(residence),
            }
        }
        let detached_by_release = release
            .as_ref()
            .filter(|_| residence == BatchResidence::Detached);
        let home_executor_id = home_id
            .as_deref()
            .or(unavailable_home.as_ref().map(|(id, _)| id.as_str()));
        let excluded_home = if detached_by_release.is_some() || unavailable_home.is_some() {
            home_executor_id.or(pending_unpin.as_ref().map(|(id, _)| id.as_str()))
        } else {
            None
        };
        let mut request = placement.attempt_with_home_exclusion(
            home.as_ref(),
            fence.is_some(),
            residence,
            basis,
            excluded_home,
        );
        if let Some(by) = control.begin_attempt(&request.attempt_id) {
            control.set_cancelled_by(&by);
            control.stop(orch);
            return cancelled_batch(residence);
        }
        let detached_for_update = match &gap {
            Some(UpdateGap::LeavesFor {
                executor_id,
                detail,
            }) if detached_by_release.is_none() => {
                request.pinned_executor_id = Some(executor_id.clone());
                request.pin_basis = Some(PinBasis::Warmth);
                Some((
                    orch.fleet.executor_name_for_text(executor_id),
                    detail.clone(),
                ))
            }
            _ => None,
        };
        let home_name = home_executor_id
            .filter(|_| hermetic_home.is_none() || excluded_home.is_some())
            .map(|id| orch.fleet.executor_name_for_text(id));
        let mut attempt = batch.clone();
        attempt.execution_residency = match residence {
            BatchResidence::Home => fence,
            BatchResidence::Detached => None,
        };
        let sent_fence = attempt.execution_residency.clone();
        request.resident_executor_id = sent_fence
            .as_ref()
            .and_then(|_| home.as_ref().map(|home| home.executor_id.clone()));
        let bound = request.pinned_executor_id.clone().or_else(|| {
            (residence == BatchResidence::Home)
                .then(|| home.as_ref().map(|home| home.executor_id.clone()))
                .flatten()
        });
        use crate::benchmark_containment as policy;
        if policy::configured() == policy::Mode::Project
            && (!request.fenced_spawn
                || residence != BatchResidence::Home
                || !policy::executor_id().is_some_and(|id| {
                    request.pinned_executor_id.as_deref() == Some(id.as_str())
                        && request.resident_executor_id.as_deref() == Some(id.as_str())
                }))
        {
            return PlacedBatch::Refused(policy::REFUSAL.to_string());
        }
        if let Some(executor_id) = bound {
            control.set_placed_on(PlacedOn {
                name: orch.fleet.executor_name_for_text(&executor_id),
                executor_id,
            });
        }
        if let Err(error) = control.persist_recorded_settlement(&orch.fleet).await {
            return PlacedBatch::Refused(error);
        }
        control.ledger.pinned(
            request.pinned_executor_id.as_deref(),
            request.pin_basis.as_ref(),
        );
        let attempt_pin = request.pinned_executor_id.clone();
        let capture_attempt = request.attempt_id.clone();
        let has_excluded_home = excluded_home.is_some();
        let home_return = excluded_home
            .filter(|_| home_ceiling.is_none() && grant_without_result.is_none())
            .map(|home| orch.fleet.watch_home_return(&request, home));
        let executed = cairn_core::internal::fleet::submit_run_batch(
            &orch.fleet,
            orch,
            request,
            attempt,
            cancelled,
            Some(&control.fleet_grant_binding(orch)),
            wait_horizon,
        )
        .await;
        if let Some(diagnostic) = executed.grant_binding_retry.as_deref() {
            control
                .set_waiting(format!("waiting to bind at grant: {diagnostic}"))
                .await;
            #[cfg(any(test, feature = "test-utils"))]
            if control.pace_grant_retry_for_test().await {
                continue;
            }
            let wait = waiting_for_room
                .as_mut()
                .expect("the batch entered placement before grant");
            match cancelled
                .until(wait.hold_binding(&control.handle(), diagnostic))
                .await
            {
                Some(Ok(())) => continue,
                Some(Err(spent)) => return PlacedBatch::Refused(spent),
                None => return cancelled_batch(residence),
            }
        }
        let lost_this_grant = executed.grant_without_result.is_some();
        if let Some(grant) = executed.grant_without_result {
            *grant_without_result = Some(grant);
        }
        let above_ceiling = executed.above_ceiling;
        let pace = executed.pace;
        let admission_note = executed.admission_note;
        let claimed = executed.account.placement;
        if claimed.is_some() {
            last_release = None;
            control.note_claimed();
            if let Some((from, label)) = pending_unpin.take() {
                if residence == BatchResidence::Detached {
                    control.ledger.unpinned(&from, label);
                }
            }
        }
        let outcome = executed.outcome;
        if reacquire_after_superseded(&outcome, sent_fence.as_ref(), &mut superseded_fence) {
            if !lost_this_grant {
                capture::release_attempt(orch, &batch.output_owners, &capture_attempt).await;
            }
            log::info!(
                "run batch {request_id}: its job's execution environment was replaced while it waited; acquiring the current one"
            );
            continue;
        }
        if let Some(learned) = CannotPlace::from_outcome(&outcome) {
            if !lost_this_grant {
                capture::release_attempt(orch, &batch.output_owners, &capture_attempt).await;
            }
            if let Some(from) = attempt_pin.as_ref().filter(|_| attempt_pin == home_id) {
                pending_unpin = Some((from.clone(), learned.label()));
            }
            let diagnostic = match &outcome {
                CellOutcome::Unavailable { diagnostic, .. } => diagnostic.clone(),
                _ => String::new(),
            };
            log::info!("run batch {request_id} was released from its warm pin: {diagnostic}");
            if learned.sticky() && attempt_pin.is_some() && attempt_pin == home_id {
                home_ceiling = Some(learned.clone());
            }
            last_release = Some((attempt_pin.clone(), learned));
            placement.hermetic_pin = None;
            let wait = waiting_for_room
                .as_ref()
                .expect("the batch began waiting for room before its first presentation");
            // WHY: the fleet holds the released slot only briefly for this retry.
            if let Err(spent) = wait.check_budget(
                &control.handle(),
                &diagnostic,
                "the job's home could not place the batch",
            ) {
                return PlacedBatch::NoRoom(spent);
            }
            continue;
        }
        let capacity =
            cairn_fleet::placement::classify_cell_outcome(&outcome, orch.fleet.link_restoration())
                .is_capacity();
        if has_excluded_home
            && home_ceiling.is_none()
            && (home_return.as_ref().is_some_and(|home| home.requested())
                || last_release
                    .as_ref()
                    .is_some_and(|(from, _)| from.is_some() && from == &home_id))
            && claimed.is_none()
            && grant_without_result.is_none()
            && cairn_fleet::unix_time_ms() < placement.ceiling_horizon_unix_ms
            && detached_placement_can_reconsider_home(&outcome, capacity)
        {
            capture::release_attempt(orch, &batch.output_owners, &capture_attempt).await;
            let wait = waiting_for_room
                .as_ref()
                .expect("the batch entered placement before detaching");
            if let Err(spent) = wait.check_budget(
                &control.handle(),
                "the detached attempt could not take peer room",
                "the machine had no room to run it",
            ) {
                return PlacedBatch::NoRoom(spent);
            }
            last_release = None;
            pending_unpin = None;
            continue;
        }
        if !capacity {
            if !lost_this_grant && !matches!(outcome, CellOutcome::Completed { .. }) {
                capture::finish_interrupted(orch, &batch.output_owners, Some(&capture_attempt))
                    .await;
            }
            let detached_from = match residence {
                BatchResidence::Detached => home_name.as_deref(),
                BatchResidence::Home => None,
            };
            let notes = PlacementNotes {
                ran_on: ran_on_line(
                    orch,
                    claimed.as_ref(),
                    &outcome,
                    detached_from,
                    placement.node_default,
                ),
                ran_on_platform: match (
                    detached_from,
                    placement.template.explicit_executor_name.as_ref(),
                ) {
                    (None, None) => {
                        ran_on_platform(orch, claimed.as_ref(), &outcome, placement.node_default)
                    }
                    _ => None,
                },
                ran_elsewhere: detached_by_release
                    .and_then(|release| {
                        let executor_id = claimed
                            .as_ref()
                            .map(|placement| placement.executor_id.as_str())
                            .or(match &outcome {
                                CellOutcome::Completed { metadata, .. } => {
                                    Some(metadata.executor_id.as_str())
                                }
                                _ => None,
                            })
                            .filter(|id| !id.is_empty())?;
                        let home = home_name.as_deref().unwrap_or("its home");
                        Some(if executor_id == release.alternative_executor_id {
                            release.ran_elsewhere_note(home)
                        } else {
                            format!(
                                "It ran away from its job's environment on **{home}**, which could not take this batch. Your execution environment there is unchanged."
                            )
                        })
                    })
                    .or_else(|| {
                        unavailable_home.as_ref().map(|(_, sentence)| {
                            unavailable_home_note(
                                home_name.as_deref().unwrap_or("its home"),
                                sentence,
                            )
                        })
                    })
                    .or_else(|| {
                        detached_for_update.as_ref().map(|(alternative, detail)| {
                            outdated_home_note(
                                home_name.as_deref().unwrap_or("its home"),
                                alternative,
                                detail,
                            )
                        })
                    }),
                above_ceiling: above_ceiling.map(|above| above.note()),
                drained_home,
                scratch: None,
                scratch_affinity: None,
                pace,
                hermetic: hermetic.clone(),
                admission: admission_note,
            };
            return PlacedBatch::Cell(Box::new(outcome), residence, Box::new(notes));
        }
        if !lost_this_grant {
            capture::release_attempt(orch, &batch.output_owners, &capture_attempt).await;
        }
        let diagnostic = match &outcome {
            CellOutcome::Unavailable { diagnostic, .. } => diagnostic.clone(),
            _ => String::new(),
        };
        let wait = waiting_for_room
            .as_mut()
            .expect("the batch began waiting for room before its first presentation");
        match cancelled
            .until(wait.hold(&control.handle(), &diagnostic))
            .await
        {
            Some(Ok(())) => {}
            Some(Err(spent)) => return PlacedBatch::NoRoom(spent),
            None => return cancelled_batch(residence),
        }
    }
}

fn detached_placement_can_reconsider_home(outcome: &CellOutcome, capacity: bool) -> bool {
    use cairn_common::executor_protocol::CellUnavailableReason;
    matches!(
        outcome,
        CellOutcome::Unavailable {
            reason: CellUnavailableReason::ExecutorUnavailable
                | CellUnavailableReason::NoMatchingExecutor { .. },
            ..
        }
    ) || capacity
}

fn released_away_from_home(
    from: Option<&str>,
    release: &CannotPlace,
    home_id: Option<&str>,
) -> bool {
    from.is_some() && (from == home_id || home_id != Some(release.alternative_executor_id.as_str()))
}

fn reacquire_after_superseded(
    outcome: &CellOutcome,
    sent: Option<&cairn_common::executor_protocol::ResidencyFence>,
    last_refused: &mut Option<cairn_common::executor_protocol::ResidencyFence>,
) -> bool {
    let superseded = matches!(
        outcome,
        CellOutcome::Unavailable {
            reason: cairn_common::executor_protocol::CellUnavailableReason::ResidencySuperseded,
            ..
        }
    );
    let Some(sent) = sent.filter(|_| superseded) else {
        return false;
    };
    if last_refused.as_ref() == Some(sent) {
        return false;
    }
    *last_refused = Some(sent.clone());
    true
}

async fn correlate_batch_call(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Option<McpCallbackRequest> {
    if request.tool_use_id.is_some() || !request.is_model_facing() {
        return None;
    }
    let (context, db) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request)
        .await
        .ok()?;
    let turn_id =
        cairn_core::internal::runs::durable_suspend::suspending_turn_id(orch, &db, &context.run_id)
            .await?;
    let Claim::One(id) =
        claim_batch_tool_use_id(&db, &context.run_id, &turn_id, &request.payload).await
    else {
        return None;
    };
    // WHY: the stream, the ledger, the outer wait and fence permissions all key on this provider
    // id, so it is fixed before any item runs.
    let mut request = request.clone();
    request.tool_use_id = Some(id);
    Some(request)
}

pub(super) async fn claim_batch_tool_use_id(
    db: &cairn_core_base::storage::LocalDb,
    run_id: &str,
    turn_id: &str,
    payload: &serde_json::Value,
) -> Claim {
    let Some(expected) = batch_identity(payload) else {
        return Claim::None;
    };
    cairn_core::internal::runs::tool_use_correlation::claim_tool_use_id(
        db,
        run_id,
        turn_id,
        |name, input| is_this_batchs_call(name, input, &expected),
    )
    .await
}

fn is_this_batchs_call(
    name: &str,
    input: &serde_json::Value,
    expected: &serde_json::Value,
) -> bool {
    (name == "run" || name.ends_with("__run"))
        && batch_identity(input).is_some_and(|identity| &identity == expected)
}

fn batch_identity(input: &serde_json::Value) -> Option<serde_json::Value> {
    let (normalized, _) = cairn_common::run_grammar::normalize_run_input(input).ok()?;
    if normalized.get("from").is_some() {
        let mut identity = normalized;
        identity
            .as_object_mut()?
            .remove(cairn_common::protocol::CALLBACK_ORIGIN_KEY);
        return Some(identity);
    }
    let payload = serde_json::from_value::<RunPayload>(normalized).ok()?;
    serde_json::to_value(payload).ok()
}

const BATCH_LABEL_MAX_CHARS: usize = 60;

fn batch_label(payload: &serde_json::Value) -> Option<String> {
    let parsed = serde_json::from_value::<RunPayload>(payload.clone()).ok()?;
    let item = parsed.commands.first()?;
    let raw = item
        .description
        .as_deref()
        .or(item.command.as_deref())
        .or(item.target.as_deref())
        .or(item.interpreter.as_deref())?;
    let first_line = raw.lines().next().unwrap_or(raw).trim();
    if first_line.is_empty() {
        return None;
    }
    if first_line.chars().count() <= BATCH_LABEL_MAX_CHARS {
        return Some(first_line.to_string());
    }
    let head: String = first_line
        .chars()
        .take(BATCH_LABEL_MAX_CHARS - 1)
        .collect::<String>()
        .trim_end()
        .to_string();
    Some(format!("{head}\u{2026}"))
}

fn answer_reserve() -> std::time::Duration {
    std::env::var("CAIRN_RUN_ANSWER_RESERVE_MS")
        .ok()
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .map(std::time::Duration::from_millis)
        .unwrap_or(cairn_common::callback_contract::ANSWER_RESERVE)
}

const INLINE_CHILD_WORK_RESERVE: std::time::Duration = std::time::Duration::from_secs(1);

const INLINE_CHILD_RECORD_ROOM: std::time::Duration = std::time::Duration::from_secs(30);

const CANCEL_MARGIN: std::time::Duration = std::time::Duration::from_secs(2);

#[derive(Clone, Copy, Debug)]
pub struct CallDeadlines {
    arrival: tokio::time::Instant,
    grace_window: std::time::Duration,
    pub grace: tokio::time::Instant,
    work: tokio::time::Instant,
    answer: tokio::time::Instant,
}

impl CallDeadlines {
    #[cfg(any(test, feature = "test-utils"))]
    fn for_request(arrival: tokio::time::Instant, request: &McpCallbackRequest) -> Self {
        Self::for_batch(arrival, request, None)
    }

    fn for_batch(
        arrival: tokio::time::Instant,
        request: &McpCallbackRequest,
        expanded: Option<&serde_json::Value>,
    ) -> Self {
        use cairn_common::callback_contract::{
            effective_answer_bound, run_work_window, HostAnswerBound,
        };
        let bound = match effective_answer_bound(request) {
            HostAnswerBound::Bounded(bound) => bound,
            HostAnswerBound::Unbounded => RUN_BATCH_CEILING,
        };
        let need = run_work_window(expanded.unwrap_or(&request.payload));
        let grace = run_grace_window();
        let reserve = answer_reserve();
        let bound = if expanded.is_some() && request.is_model_facing() {
            bound.min(need.max(grace).saturating_add(reserve))
        } else {
            bound
        };
        Self::new(
            arrival,
            grace,
            reserve,
            bound,
            (need > RUN_GRACE_WINDOW).then_some(need),
        )
    }

    pub fn new(
        arrival: tokio::time::Instant,
        grace: std::time::Duration,
        reserve: std::time::Duration,
        bound: std::time::Duration,
        declared_need: Option<std::time::Duration>,
    ) -> Self {
        let room = bound.saturating_sub(reserve);
        let work_window = room.min(declared_need.map_or(grace, |need| need.max(grace)));
        Self {
            arrival,
            grace_window: grace,
            grace: arrival + grace.min(work_window),
            work: arrival + work_window,
            answer: arrival + bound,
        }
    }

    // WHY: the cell drops this call at its deadline and the drop detaches the batch, so no bound
    // here may cancel admitted work.
    fn inline_child(arrival: tokio::time::Instant, deadline: tokio::time::Instant) -> Self {
        let to_deadline = deadline.saturating_duration_since(arrival);
        let bound = to_deadline + INLINE_CHILD_RECORD_ROOM;
        Self::new(
            arrival,
            bound,
            INLINE_CHILD_RECORD_ROOM + INLINE_CHILD_WORK_RESERVE,
            bound,
            None,
        )
    }

    fn holds_past_grace(&self) -> bool {
        self.work > self.grace
    }
}

pub(crate) const RUN_BATCH_ALREADY_RUNNING: &str = "This batch is already running for this turn; its result resumes this turn when it settles. Nothing new was started.";

async fn reissue_refusal(orch: &Orchestrator, request: &McpCallbackRequest) -> Option<String> {
    request.run_id.as_ref()?;
    let (ctx, db) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request)
        .await
        .ok()?;
    let expected = batch_identity(&request.payload)?;
    let expected_text = expected.to_string();
    if let Some(twin) = detached::running_for_job(&db, &ctx.job_id)
        .await
        .ok()?
        .into_iter()
        .find(|batch| batch.identity.as_deref() == Some(expected_text.as_str()))
    {
        log::info!(
            "refusing a reissued run batch for run {}: its identical predecessor {} is still running detached",
            ctx.run_id,
            twin.request_id
        );
        if twin.reason == detached::INLINE_CAPTURE {
            return Some(format!(
                "This batch is already in flight as `{}`; its call still owns delivery of the result. Nothing new was started. Do not re-run it: `{}` shows where it stands and its whole lifecycle. {}",
                twin.handle(),
                twin.handle(),
                detached::wait_line(&twin.handle()),
            ));
        }
        return Some(detached::reissue_refusal_text(
            &twin.handle(),
            &detached::live_state(orch, &twin),
        ));
    }
    let turn_id =
        cairn_core::internal::runs::durable_suspend::suspending_turn_id(orch, &db, &ctx.run_id)
            .await?;
    let (run_id, turn) = (ctx.run_id.clone(), turn_id.clone());
    let calls: Vec<String> = db
        .read(|c| {
            let (run_id, turn) = (run_id.clone(), turn.clone());
            Box::pin(async move {
                let mut rows = c
                    .query(
                        "SELECT tool_use_id FROM agent_waits WHERE run_id=?1 AND predecessor_turn_id=?2 \
                         AND state IN ('pending','resolving') \
                         AND json_extract(condition_json,'$.kind')='run_batch'",
                        cairn_db::turso::params![run_id, turn],
                    )
                    .await?;
                let mut out = Vec::new();
                while let Some(row) = rows.next().await? {
                    out.push(row.text(0)?);
                }
                Ok(out)
            })
        })
        .await
        .ok()?;
    for call in calls {
        let input = cairn_core::internal::runs::tool_use_correlation::recorded_input(
            &db,
            &ctx.run_id,
            &turn_id,
            &call,
        )
        .await;
        if input.as_ref().and_then(batch_identity).as_ref() == Some(&expected) {
            log::info!(
                "refusing a reissued run batch for run {}: its identical predecessor {call} is still running",
                ctx.run_id
            );
            return Some(RUN_BATCH_ALREADY_RUNNING.to_string());
        }
    }
    None
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Durable {
    Hold,
    Park,
}

pub struct HeldCall {
    record: cairn_core::internal::runs::durable_suspend::Record,
    db: std::sync::Arc<cairn_core_base::storage::LocalDb>,
}

type DurableRecord = (
    cairn_core::internal::runs::durable_suspend::Record,
    std::sync::Arc<cairn_core_base::storage::LocalDb>,
    Option<cairn_core::internal::runs::durable_suspend::ParkHandoff>,
);

const ARM_WAITING: u8 = 0;
const ARM_WRITING: u8 = 1;
const ARM_ABANDONED: u8 = 2;

// WHY: aborting an arming is safe only before its write starts; a write in flight is awaited.
#[derive(Default)]
struct ArmGate(std::sync::atomic::AtomicU8);

impl ArmGate {
    fn begin_writing(&self) -> bool {
        self.claim(ARM_WRITING)
    }

    fn abandon(&self) -> bool {
        self.claim(ARM_ABANDONED)
    }

    fn claim(&self, to: u8) -> bool {
        self.0
            .compare_exchange(
                ARM_WAITING,
                to,
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
            )
            .is_ok()
    }
}

pub struct Arming {
    gate: std::sync::Arc<ArmGate>,
    task: tokio::task::JoinHandle<Result<DurableRecord, &'static str>>,
}

impl Arming {
    async fn settle(
        self,
    ) -> Option<Result<Result<DurableRecord, &'static str>, tokio::task::JoinError>> {
        if self.gate.abandon() {
            self.task.abort();
            return None;
        }
        Some(self.task.await)
    }
}

// WHY: base reconciliation revalidates under the same store lock before it moves the
// bookmark, so exactly one side wins.
async fn establish_durable_record(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    control: &BatchControl,
    durable: Durable,
    admit_by: tokio::time::Instant,
    gate: Option<&ArmGate>,
) -> Result<DurableRecord, &'static str> {
    use cairn_core::internal::runs::durable_suspend::{self, Condition, Record};

    if request.run_id.is_none() {
        return Err("it belongs to no agent run");
    }
    let (ctx, db) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request)
        .await
        .map_err(|_| "its run could not be found")?;
    let turn_id = durable_suspend::suspending_turn_id(orch, &db, &ctx.run_id)
        .await
        .ok_or("its turn is no longer active")?;
    // WHY: an MCP-hosted agent's call carries no transport tool-use id, so the transcript claim
    // is its only identity.
    let tool_use_id = match request.tool_use_id.clone() {
        Some(id) => id,
        None => match claim_batch_tool_use_id(
            &db,
            &ctx.run_id,
            &turn_id,
            control.correlation_payload(&request.payload),
        )
        .await
        {
            Claim::One(id) => id,
            Claim::None => {
                log::warn!(
                    "run batch for run {} found no unanswered tool call of its own to record",
                    ctx.run_id
                );
                return Err("it has no `run` tool call of its own to park on");
            }
            Claim::Ambiguous(count) => {
                log::warn!(
                    "run batch for run {} matches {count} indistinguishable open tool calls, so it cannot claim one without risking another call's answer",
                    ctx.run_id
                );
                return Err("several identical open calls in its turn make it ambiguous");
            }
        },
    };
    let session_id = durable_suspend::run_session(&db, &ctx.run_id)
        .await
        .ok()
        .flatten()
        .ok_or("its session could not be found")?;
    let facts = control.facts();
    let record = Record {
        id: cairn_common::ids::mint_child(&ctx.run_id),
        job_id: ctx.job_id.clone(),
        run_id: ctx.run_id.clone(),
        session_id,
        turn_id,
        tool_use_id,
        condition: Condition::RunBatch {
            request_id: control.request_id.clone(),
            commits: control.commits,
            label: batch_label(control.runs(&request.payload)),
            host: facts.host,
            identity: batch_identity(control.correlation_payload(&request.payload))
                .map(|identity| identity.to_string()),
            verdict_only: facts.verdict_only,
            settlement: control.persisted_for_record(&orch.fleet).map(Box::new),
            bound: Some(durable_suspend::RunBound::of_payload(
                control.runs(&request.payload),
                control.arrived_ms,
            )),
        },
        deadline: None,
        created: chrono::Utc::now().timestamp_millis(),
    };
    let bracket_guard = acquire_store_lock(
        orch,
        facts.store_lock.as_deref(),
        cairn_core::internal::orchestrator::StoreLockClass::Foreground,
        match durable {
            Durable::Hold => "run batch hold admission",
            Durable::Park => "run batch suspension admission",
        },
        admit_by.saturating_duration_since(tokio::time::Instant::now()),
    )
    .await
    .map_err(|error| {
        log::warn!(
            "failed to enter run batch durable bracket for run {}: {error}",
            ctx.run_id
        );
        "the project store was busy past its answer deadline"
    })?;
    if gate.is_some_and(|gate| !gate.begin_writing()) {
        return Err("its call answered before the record was written");
    }
    let pending = control.hold_before_writing(&orch.fleet);
    let wait_id = record.id.clone();
    let written_to = db.clone();
    let admitted = match durable {
        Durable::Hold => durable_suspend::hold(orch, &db, &record)
            .await
            .map(|()| (record, db, None)),
        Durable::Park => durable_suspend::suspend(orch, &db, &record)
            .await
            .map(|handoff| (record, db, Some(handoff))),
    };
    let admitted = match admitted {
        Ok(admitted) => admitted,
        Err(error) => {
            log::warn!("failed to record run batch for run {}: {error}", ctx.run_id);
            // WHY: a write that reports an error may still have landed; only a read that finds no row
            // proves it did not.
            if let Some(pending) = pending {
                if let Ok(None) = written_to
                    .query_opt_text("SELECT id FROM agent_waits WHERE id=?1", (wait_id,))
                    .await
                {
                    pending.withdraw();
                }
            }
            return Err("its durable record could not be written");
        }
    };
    if let Some(pending) = pending {
        pending.keep();
    }
    // WHY: cancel notes are their own writes and take no admission lock, so they flush after it
    // is released.
    drop(bracket_guard);
    control.flush_admitted_cancel_notes(&admitted.1).await;
    Ok(admitted)
}

enum ParkedAnswer {
    Ready(Box<BatchAnswer>),
    Pending(tokio::sync::oneshot::Receiver<BatchAnswer>),
}

fn spawn_parked_resolver(
    orch: &Orchestrator,
    control: std::sync::Arc<BatchControl>,
    record: cairn_core::internal::runs::durable_suspend::Record,
    db: std::sync::Arc<cairn_core_base::storage::LocalDb>,
    handoff: cairn_core::internal::runs::durable_suspend::ParkHandoff,
    answer: ParkedAnswer,
) {
    use cairn_core::internal::runs::durable_suspend;

    let orch = orch.clone();
    // WHY: the orphan sweeps skip a batch with a live resolver, and this resolver settles a wait
    // converted to a detached batch while parked.
    let live = detached::LiveResolver::claim(&control.request_id);
    cairn_common::task::spawn(async move {
        let _live = live;
        let answer = match answer {
            ParkedAnswer::Ready(answer) => *answer,
            ParkedAnswer::Pending(mut rx) => loop {
                tokio::select! {
                    answer = &mut rx => break answer.unwrap_or_else(|_| BatchAnswer::task_failed()),
                    () = tokio::time::sleep(HOST_BATCH_STOP_POLL), if control.facts().host => {
                        if durable_suspend::was_cancelled(&db, &record.id).await {
                            control.interrupt(Interruption::Cancelled(RUN_STOPPED_REASON.into()));
                            let _ = rx.await;
                            return;
                        }
                    }
                }
            },
        };
        let Some(answer) = control.left_for_next_runner(&orch, answer) else {
            return;
        };
        if !handoff.parked().await {
            log::warn!(
                "run batch suspension {} was never parked; leaving it for startup reconciliation",
                record.id
            );
            return;
        }
        // WHY: the item's permission owns the continuation, so the wait must not resolve with a
        // marker the model could read as a result.
        // WHY: releasing the branch hold here serves the base-advance replay the permission's
        // wait deferred.
        if answer.item_suspended {
            if record.condition.holds_branch() {
                cairn_core::internal::orchestrator::base_advance::on_branch_hold_released(
                    &orch,
                    &record.job_id,
                );
            }
            return;
        }
        // WHY: a withdrawn permission hands the row back, so its release is awaited before settling;
        // otherwise a restart finds the row pending.
        durable_suspend::await_inner_wait_release(&db, &record).await;
        let (verdict, output) = control.detached_settlement(&answer.resume_text);
        durable_suspend::drive_resolution(
            &orch,
            &db,
            &record,
            durable_suspend::Answer::settled_batch(&answer.resume_text, answer.is_error, &verdict),
            false,
        )
        .await;
        control
            .ledger
            .end(ledger::End::Resumed, None, Some(answer.resume_text.len()));
        control.persist_snapshot(&db).await;
        detached::settle_after_park(&orch, &db, &control.request_id, &verdict, &output).await;
    });
}

#[derive(Clone)]
pub struct DetachedRecord {
    db: std::sync::Arc<cairn_core_base::storage::LocalDb>,
}

pub const NO_RESUMABLE_CALL: &str =
    "its carrier cannot suspend a nested tool call and resume it in place";

const SCRIPT_CANNOT_PARK: &str = "a script or CLI call cannot park an agent turn";

const RUNNER_STOPPED_WHILE_RUNNING: &str =
    "this runner stopped while the batch ran on another machine, and the next runner settles it";

pub const TRANSPORT_CLOSED: &str = "its transport closed before it answered";

const TURN_SUSPENDED: &str =
    "a sibling call suspended its turn, and its carrier ended this call with it";

pub async fn record_detached(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    control: &BatchControl,
    reason: &str,
) -> Result<DetachedRecord, String> {
    let _record_guard = control.record_gate.lock().await;
    if let Some(db) = control.recorded_db() {
        return Ok(DetachedRecord { db });
    }
    if request.run_id.is_none() {
        return Err("it belongs to no agent run".into());
    }
    let pending = control.hold_before_writing(&orch.fleet);
    let (ctx, db) = match cairn_core_base::run_context::lookup_run_routed(&orch.db, request).await {
        Ok(found) => found,
        Err(error) => {
            if let Some(pending) = pending {
                pending.withdraw();
            }
            return Err(format!("its run could not be found ({error})"));
        }
    };
    if let Some(existing) = detached::load(&db, &control.request_id).await? {
        if !matches!(
            existing.state,
            detached::DetachedState::Parked | detached::DetachedState::Running
        ) {
            if let Some(pending) = pending {
                pending.withdraw();
            }
            return Err("this batch's durable authority was already retired".into());
        }
        control.row_written(db.clone());
        if let Some(pending) = pending {
            pending.keep();
        }
        return Ok(DetachedRecord { db });
    }
    let waiting_on = control.unplaced();
    let batch = detached::DetachedBatch {
        request_id: control.request_id.clone(),
        job_id: ctx.job_id.clone(),
        run_id: ctx.run_id.clone(),
        label: batch_label(control.runs(&request.payload)),
        identity: batch_identity(control.correlation_payload(&request.payload))
            .map(|identity| identity.to_string()),
        commits: control.commits,
        holds_branch: control.holds_branch(),
        state: match waiting_on {
            Some(_) => detached::DetachedState::Parked,
            None => detached::DetachedState::Running,
        },
        waiting_on: waiting_on.clone(),
        verdict: None,
        output: None,
        commit_id: None,
        reason: reason.to_string(),
        lost_evidence: None,
        created_ms: chrono::Utc::now().timestamp_millis(),
        settled_ms: None,
        notified_ms: None,
        settlement: control.persisted_for_record(&orch.fleet),
        late_report: None,
        published_ms: None,
        notice_undeliverable: None,
        number: control.ledger.number(),
        owner_home: control.owner().and_then(|owner| owner.home),
    };
    if let Err(error) = detached::insert(&db, &batch).await {
        if let Some(pending) = pending {
            if let Ok(None) = detached::load(&db, &control.request_id).await {
                pending.withdraw();
            }
        }
        return Err(error);
    }
    let admitted = control.row_written(db.clone());
    if let Some(pending) = pending {
        pending.keep();
    }
    control.flush_admitted_cancel_notes(&db).await;
    if admitted && waiting_on.is_some() {
        control.mark_row_admitted(&db).await;
    }
    if reason != detached::INLINE_CAPTURE {
        call_batches::announce(orch, &batch.job_id);
    }
    Ok(DetachedRecord { db })
}

fn spawn_detached_resolver(
    orch: &Orchestrator,
    control: std::sync::Arc<BatchControl>,
    record: DetachedRecord,
    rx: tokio::sync::oneshot::Receiver<BatchAnswer>,
) {
    let orch = orch.clone();
    let live = detached::LiveResolver::claim(&control.request_id);
    cairn_common::task::spawn(async move {
        let _live = live;
        let answer = rx.await.unwrap_or_else(|_| BatchAnswer::task_failed());
        let Some(answer) = control.left_for_next_runner(&orch, answer) else {
            return;
        };
        let (verdict, output) = control.detached_settlement(&answer.resume_text);
        control.persist_snapshot(&record.db).await;
        detached::settle_and_deliver(&orch, &record.db, &control.request_id, &verdict, &output)
            .await;
    });
}

pub(crate) fn known_own_call(orch: &Orchestrator, request: &McpCallbackRequest) -> bool {
    request.tool_use_id.is_some()
        || request
            .run_id
            .as_deref()
            .is_some_and(|run_id| live_backend(orch, run_id).as_deref() == Some("codex"))
}

async fn transcript_records_call(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    turn_id: Option<String>,
) -> bool {
    let Some(run_id) = request.run_id.as_deref() else {
        return false;
    };
    let Ok((_, db)) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request).await
    else {
        return false;
    };
    let turn_id = match turn_id {
        Some(turn_id) => turn_id,
        None => {
            match cairn_core::internal::runs::durable_suspend::suspending_turn_id(orch, &db, run_id)
                .await
            {
                Some(turn_id) => turn_id,
                None => return false,
            }
        }
    };
    !matches!(
        claim_batch_tool_use_id(&db, run_id, &turn_id, &request.payload).await,
        Claim::None
    )
}

fn live_backend(orch: &Orchestrator, run_id: &str) -> Option<String> {
    orch.process_state
        .processes
        .lock()
        .ok()
        .and_then(|processes| processes.get(run_id).and_then(|run| run.backend.clone()))
}

// WHY: the shim carries Codex's `callId` too, so only the backend tells whether a park
// resumes in place.
async fn cannot_resume_in_place(orch: &Orchestrator, request: &McpCallbackRequest) -> bool {
    let Some(run_id) = request.run_id.as_deref() else {
        return false;
    };
    let backend = match live_backend(orch, run_id) {
        Some(backend) => Some(backend),
        None => match cairn_core_base::run_context::lookup_run_routed(&orch.db, request).await {
            Ok((_, db)) => db
                .query_opt(
                    "SELECT s.backend FROM runs r JOIN sessions s ON s.id = r.session_id WHERE r.id = ?1",
                    cairn_db::turso::params![run_id.to_string()],
                    |row| row.opt_text(0),
                )
                .await
                .ok()
                .flatten()
                .flatten(),
            Err(_) => None,
        },
    };
    backend.as_deref() == Some("codex")
}

async fn detach_dropped_call(
    orch: Orchestrator,
    control: std::sync::Arc<BatchControl>,
    request: McpCallbackRequest,
    recorded: Option<DetachedRecord>,
    rx: Option<tokio::sync::oneshot::Receiver<BatchAnswer>>,
) {
    let Some(rx) = rx else {
        return;
    };
    let record = match recorded {
        Some(record) => Ok(record),
        None => record_detached(&orch, &request, &control, TRANSPORT_CLOSED).await,
    };
    match record {
        Ok(record) => {
            if let Err(error) =
                detached::detach_inline(&orch, &record.db, &control.request_id, TRANSPORT_CLOSED)
                    .await
            {
                log::warn!("could not record run batch transport loss: {error}");
            }
            log::warn!(
                "run answer lost; batch {} keeps running detached",
                control.request_id
            );
            spawn_detached_resolver(&orch, control, record, rx);
        }
        Err(error) => log::warn!(
            "run answer lost; batch {} could not be recorded as detached ({error}); its result reaches only the log",
            control.request_id
        ),
    }
}

pub struct CallAnswer {
    pub orch: Orchestrator,
    pub request: McpCallbackRequest,
    pub control: std::sync::Arc<BatchControl>,
    pub deadlines: CallDeadlines,
    pub rx: Option<tokio::sync::oneshot::Receiver<BatchAnswer>>,
    pub held: Option<HeldCall>,
    pub arming: Option<Arming>,
    pub detached: Option<DetachedRecord>,
    pub never_parks: bool,
    pub turn_id: Option<String>,
    pub answered: bool,
}

fn received(
    outcome: Result<
        Result<BatchAnswer, tokio::sync::oneshot::error::RecvError>,
        tokio::time::error::Elapsed,
    >,
) -> Option<BatchAnswer> {
    match outcome {
        Ok(Ok(answer)) => Some(answer),
        Ok(Err(_)) => Some(BatchAnswer::task_failed()),
        Err(_) => None,
    }
}

const HELD_DELIVERY_RETRY: std::time::Duration = std::time::Duration::from_secs(1);

fn retry_held_delivery(orch: &Orchestrator, held: HeldCall) {
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        tokio::time::sleep(HELD_DELIVERY_RETRY).await;
        if let Err(error) = cairn_core::internal::runs::durable_suspend::deliver_held_inline(
            &orch,
            &held.db,
            &held.record,
        )
        .await
        {
            log::warn!(
                "held run batch {} still could not record its inline answer: {error}",
                held.record.id
            );
        }
    });
}

async fn release_steered_hold(orch: &Orchestrator, held: HeldCall) {
    use cairn_core::internal::runs::durable_suspend::release_hold_answered_early;
    let Err(error) = release_hold_answered_early(orch, &held.db, &held.record).await else {
        return;
    };
    log::warn!(
        "held run batch {} answered early but could not settle its row: {error}",
        held.record.id
    );
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        tokio::time::sleep(HELD_DELIVERY_RETRY).await;
        if let Err(error) = release_hold_answered_early(&orch, &held.db, &held.record).await {
            log::warn!(
                "held run batch {} still could not settle its row after answering early: {error}",
                held.record.id
            );
        }
    });
}

async fn park_dropped_hold(
    orch: &Orchestrator,
    control: std::sync::Arc<BatchControl>,
    held: HeldCall,
    rx: Option<tokio::sync::oneshot::Receiver<BatchAnswer>>,
) {
    match cairn_core::internal::runs::durable_suspend::convert_hold_to_park(
        orch,
        &held.db,
        &held.record,
    )
    .await
    {
        Ok(handoff) => {
            log::warn!(
                "run answer lost; held batch {} converted to park",
                control.request_id
            );
            if let Some(rx) = rx {
                spawn_parked_resolver(
                    orch,
                    control,
                    held.record,
                    held.db,
                    handoff,
                    ParkedAnswer::Pending(rx),
                );
            }
        }
        Err(error) => log::warn!(
            "run answer lost; held batch {} could not convert to park ({error}); it follows whatever settled its record",
            control.request_id
        ),
    }
}

impl CallAnswer {
    async fn wait_until(&mut self, deadline: tokio::time::Instant) -> Option<BatchAnswer> {
        let rx = self.rx.as_mut()?;
        received(tokio::time::timeout_at(deadline, rx).await)
    }

    fn take_hold(
        &mut self,
        armed: Result<Result<DurableRecord, &'static str>, tokio::task::JoinError>,
    ) {
        match armed {
            Ok(Ok((record, db, _))) => self.held = Some(HeldCall { record, db }),
            Ok(Err(reason)) => log::warn!(
                "run batch {} keeps waiting past grace without a durable record: {reason}",
                self.control.request_id
            ),
            Err(error) => log::warn!(
                "run batch {} keeps waiting past grace without a durable record: arming failed ({error})",
                self.control.request_id
            ),
        }
    }

    async fn wait_steerable(
        &mut self,
        deadline: tokio::time::Instant,
    ) -> Result<Option<BatchAnswer>, String> {
        let control = self.control.clone();
        loop {
            let waited = tokio::select! {
                biased;
                answer = self.wait_until(deadline) => Some(answer),
                () = control.steered.notified() => None,
            };
            match waited {
                Some(answer) => return Ok(answer),
                None => {
                    if let Some(reply) = self.detach_for_message().await {
                        return Err(reply);
                    }
                }
            }
        }
    }

    async fn race_arming(
        &mut self,
        deadline: tokio::time::Instant,
    ) -> Result<Option<BatchAnswer>, String> {
        #[allow(clippy::large_enum_variant)]
        enum Race {
            Armed(Result<Result<DurableRecord, &'static str>, tokio::task::JoinError>),
            Answered(Option<BatchAnswer>),
            Steered,
        }
        let control = self.control.clone();
        let race = {
            let task = &mut self
                .arming
                .as_mut()
                .expect("a hold being raced is being armed")
                .task;
            let rx = self
                .rx
                .as_mut()
                .expect("an unanswered call holds its receiver");
            tokio::select! {
                biased;
                outcome = tokio::time::timeout_at(deadline, rx) => Race::Answered(received(outcome)),
                armed = task => Race::Armed(armed),
                () = control.steered.notified() => Race::Steered,
            }
        };
        match race {
            Race::Armed(armed) => {
                self.arming = None;
                self.take_hold(armed);
                self.wait_steerable(deadline).await
            }
            Race::Answered(answer) => {
                if let Some(arming) = self.arming.take() {
                    if let Some(armed) = arming.settle().await {
                        self.take_hold(armed);
                    }
                }
                Ok(answer)
            }
            Race::Steered => {
                if let Some(arming) = self.arming.take() {
                    if let Some(armed) = arming.settle().await {
                        self.take_hold(armed);
                    }
                }
                if let Some(reply) = self.detach_for_message().await {
                    return Err(reply);
                }
                self.wait_steerable(deadline).await
            }
        }
    }

    fn finish(&mut self, outcome: AnswerOutcome, envelope: String) -> String {
        if matches!(outcome, AnswerOutcome::Cancelled) {
            // WHY: a cancelled reply can precede preparation's cancellation boundary, so its real result
            // is drained for a later capture row.
            if let Some(rx) = self.rx.take() {
                let (orch, control) = (self.orch.clone(), self.control.clone());
                let live = detached::LiveResolver::claim(&control.request_id);
                cairn_common::task::spawn(async move {
                    let _live = live;
                    let answer = rx.await.unwrap_or_else(|_| BatchAnswer::task_failed());
                    if let Some(db) = control.recorded_db() {
                        control.persist_snapshot(&db).await;
                        detached::settle_answered_inline(
                            &orch,
                            &db,
                            &control.request_id,
                            &control.verdict_for(&answer.resume_text),
                            &answer.resume_text,
                        )
                        .await;
                    }
                });
            }
        }
        self.answered = true;
        if matches!(outcome, AnswerOutcome::Detached) {
            self.control
                .answered_detached
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
        self.orch.steerable_calls().close(&self.control.request_id);
        self.control.record_phases();
        self.control.record_end(outcome, envelope.len());
        answer_timeline::set_outcome(outcome);
        envelope
    }

    async fn reply_has_no_reader(&self) -> bool {
        if (self.control.nested.get().is_none() && !self.request.is_model_facing())
            || !cannot_resume_in_place(&self.orch, &self.request).await
        {
            return false;
        }
        let Some(run_id) = self.request.run_id.as_deref() else {
            return false;
        };
        let Ok((_, db)) =
            cairn_core_base::run_context::lookup_run_routed(&self.orch.db, &self.request).await
        else {
            return false;
        };
        let turn_id = match self.turn_id.clone() {
            Some(turn_id) => turn_id,
            None => {
                match cairn_core::internal::runs::durable_suspend::suspending_turn_id(
                    &self.orch, &db, run_id,
                )
                .await
                {
                    Some(turn_id) => turn_id,
                    None => return false,
                }
            }
        };
        match db
            .query_opt_text("SELECT state FROM turns WHERE id=?1", (turn_id,))
            .await
        {
            Ok(Some(state)) => state != "running",
            _ => false,
        }
    }

    async fn deliver_to_job(&mut self, answer: BatchAnswer) -> Result<String, Box<BatchAnswer>> {
        let _live = detached::LiveResolver::claim(&self.control.request_id);
        let record = match self.detached.take() {
            Some(record) => Ok(record),
            None => record_detached(&self.orch, &self.request, &self.control, TURN_SUSPENDED).await,
        };
        let record = match record {
            Ok(record) => record,
            Err(error) => {
                log::warn!(
                    "run batch {} answered after its turn was suspended, but could not be recorded as detached ({error}); its answer goes to a call nobody reads",
                    self.control.request_id
                );
                return Err(Box::new(answer));
            }
        };
        if let Err(error) = detached::detach_inline(
            &self.orch,
            &record.db,
            &self.control.request_id,
            TURN_SUSPENDED,
        )
        .await
        {
            log::warn!("could not record run batch turn suspension: {error}");
        }
        log::info!(
            "run batch {} answered after its turn was suspended; its result goes to the job as a notice",
            self.control.request_id
        );
        let (verdict, output) = self.control.detached_settlement(&answer.resume_text);
        self.control.persist_snapshot(&record.db).await;
        detached::settle_and_deliver(
            &self.orch,
            &record.db,
            &self.control.request_id,
            &verdict,
            &output,
        )
        .await;
        let text = detached::turn_suspended_answer_text(&self.control.handle());
        Ok(self.finish(AnswerOutcome::Detached, run_envelope(text, Vec::new())))
    }

    async fn answer(&mut self, answer: BatchAnswer) -> String {
        use cairn_core::internal::runs::durable_suspend::{self, HeldDelivery};

        let handed_off = answer.item_suspended;
        let ended = |outcome: AnswerOutcome| {
            if handed_off {
                AnswerOutcome::Parked
            } else {
                outcome
            }
        };

        let answer = if self.held.is_some() || self.detached.is_some() {
            let Some(answer) = self.control.left_for_next_runner(&self.orch, answer) else {
                let (outcome, text) = if self.held.take().is_some() {
                    (
                        AnswerOutcome::Parked,
                        RUN_BATCH_SUSPENDED_MARKER.to_string(),
                    )
                } else {
                    let handle = self.control.handle();
                    let text = detached::detach_answer_text(&handle, RUNNER_STOPPED_WHILE_RUNNING);
                    (AnswerOutcome::Detached, text)
                };
                return self.finish(outcome, run_envelope(text, Vec::new()));
            };
            answer
        } else {
            answer
        };

        let answer = if self.held.is_none()
            && !answer.item_suspended
            && self.control.cancelled_detail().is_none()
            && self.reply_has_no_reader().await
        {
            match self.deliver_to_job(answer).await {
                Ok(reply) => return reply,
                Err(answer) => *answer,
            }
        } else {
            answer
        };

        if self.control.cancelled_detail().is_some() && self.detached.is_none() {
            match record_detached(
                &self.orch,
                &self.request,
                &self.control,
                "its batch was explicitly cancelled",
            )
            .await
            {
                Ok(record) => self.detached = Some(record),
                Err(error) => log::warn!("could not retain cancelled batch page: {error}"),
            }
        }
        let detached_db = self
            .detached
            .take()
            .map(|record| record.db)
            .or_else(|| self.held.as_ref().map(|held| held.db.clone()))
            .or_else(|| self.control.stage().row.clone());
        if let Some(db) = detached_db {
            self.control.persist_snapshot(&db).await;
            detached::settle_answered_inline(
                &self.orch,
                &db,
                &self.control.request_id,
                &self.control.verdict_for(&answer.resume_text),
                &answer.resume_text,
            )
            .await;
        }
        let Some(held) = self.held.take() else {
            return self.finish(ended(AnswerOutcome::Answered), answer.envelope);
        };
        // WHY: delivery runs on its own task, so a delivery still writing at the deadline is not
        // dropped mid-write.
        let delivery = cairn_common::task::spawn({
            let (orch, db, record) = (self.orch.clone(), held.db.clone(), held.record.clone());
            async move { durable_suspend::deliver_held_inline(&orch, &db, &record).await }
        });
        let delivered = tokio::time::timeout_at(self.deadlines.answer, delivery).await;
        match delivered {
            Ok(Ok(Ok(HeldDelivery::Delivered))) => {
                self.finish(ended(AnswerOutcome::Held), answer.envelope)
            }
            Ok(Ok(Ok(HeldDelivery::TurnYielded))) => {
                match durable_suspend::convert_hold_to_park(&self.orch, &held.db, &held.record)
                    .await
                {
                    Ok(handoff) => {
                        spawn_parked_resolver(
                            &self.orch,
                            self.control.clone(),
                            held.record,
                            held.db,
                            handoff,
                            ParkedAnswer::Ready(Box::new(answer)),
                        );
                        self.finish(
                            AnswerOutcome::Parked,
                            run_envelope(RUN_BATCH_SUSPENDED_MARKER.to_string(), Vec::new()),
                        )
                    }
                    Err(error) => {
                        log::warn!(
                            "held run batch {} could not park its answer: {error}",
                            held.record.id
                        );
                        if held.record.condition.holds_branch() {
                            cairn_core::internal::orchestrator::base_advance::on_branch_hold_released(
                                &self.orch,
                                &held.record.job_id,
                            );
                        }
                        self.finish(ended(AnswerOutcome::Held), answer.envelope)
                    }
                }
            }
            Ok(Ok(Ok(HeldDelivery::Gone))) if handed_off => {
                // WHY: the item's own wait owns the record; settling it here would claim the marker answered
                // the call.
                self.finish(AnswerOutcome::Parked, answer.envelope)
            }
            Ok(Ok(Ok(HeldDelivery::Gone))) => {
                // WHY: a withdrawn permission hands the record back, so it is settled once released;
                // otherwise a restart finds it pending.
                let orch = self.orch.clone();
                cairn_common::task::spawn(async move {
                    durable_suspend::await_inner_wait_release(&held.db, &held.record).await;
                    let _ =
                        durable_suspend::deliver_held_inline(&orch, &held.db, &held.record).await;
                });
                self.finish(AnswerOutcome::Held, answer.envelope)
            }
            Ok(Ok(Err(error))) => {
                log::warn!(
                    "held run batch {} could not record its inline answer: {error}",
                    held.record.id
                );
                retry_held_delivery(&self.orch, held);
                self.finish(ended(AnswerOutcome::Held), answer.envelope)
            }
            Ok(Err(error)) => {
                log::warn!(
                    "held run batch {} could not record its inline answer: its task failed ({error})",
                    held.record.id
                );
                retry_held_delivery(&self.orch, held);
                self.finish(ended(AnswerOutcome::Held), answer.envelope)
            }
            Err(_) => {
                log::warn!(
                    "held run batch {} was still recording its inline answer at its answer deadline; it lands when the write does",
                    held.record.id
                );
                self.finish(ended(AnswerOutcome::Held), answer.envelope)
            }
        }
    }

    async fn park(&mut self, request: &McpCallbackRequest) -> String {
        let started = std::time::Instant::now();
        match self.control.facts().background {
            Background::Never => {}
            Background::PastWindow => return self.detach(UNDECLARED_PAST_WINDOW).await,
            Background::Now => {
                let reason = background_reason(&self.control);
                return self.detach(reason).await;
            }
        }
        if self.control.nested.get() == Some(&NestedAnswer::InlineChild) {
            return self.detach(INLINE_CHILD_DETACHED).await;
        }
        if !self.control.facts().may_park {
            return self
                .cannot_park("its batch runs on the host and cannot suspend")
                .await;
        }
        if self.never_parks {
            let reason = unresumable_reason(&self.control, &self.request);
            return self.cannot_park(reason).await;
        }
        let admit_by = self.give_up();
        let parked = match self.held.take() {
            Some(held) => match tokio::time::timeout_at(
                admit_by,
                cairn_core::internal::runs::durable_suspend::convert_hold_to_park(
                    &self.orch,
                    &held.db,
                    &held.record,
                ),
            )
            .await
            {
                Ok(Ok(handoff)) => Ok((held.record, held.db, handoff)),
                _ => Err("its held record was settled by something else first"),
            },
            None => match tokio::time::timeout_at(
                admit_by,
                establish_durable_record(
                    &self.orch,
                    request,
                    &self.control,
                    Durable::Park,
                    admit_by,
                    None,
                ),
            )
            .await
            {
                Ok(Ok((record, db, Some(handoff)))) => Ok((record, db, handoff)),
                Ok(Ok((_, _, None))) => Err("its durable record could not be written"),
                Ok(Err(reason)) => Err(reason),
                Err(_) => Err("the project store was busy past its answer deadline"),
            },
        };
        answer_timeline::record_phase("suspend", started.elapsed());
        match parked {
            Ok((record, db, handoff)) => {
                let rx = self
                    .rx
                    .take()
                    .expect("an unanswered call holds its receiver");
                spawn_parked_resolver(
                    &self.orch,
                    self.control.clone(),
                    record,
                    db,
                    handoff,
                    ParkedAnswer::Pending(rx),
                );
                self.finish(
                    AnswerOutcome::Parked,
                    run_envelope(RUN_BATCH_SUSPENDED_MARKER.to_string(), Vec::new()),
                )
            }
            Err(reason) => self.cannot_park(reason).await,
        }
    }

    fn give_up(&self) -> tokio::time::Instant {
        (self.deadlines.answer - CANCEL_MARGIN).max(tokio::time::Instant::now())
    }

    async fn cannot_park(&mut self, reason: &str) -> String {
        let facts = self.control.facts();
        if !facts.may_park || facts.host {
            return self.answer_capped(reason).await;
        }
        let give_up = self.give_up();
        match self.wait_steerable(give_up).await {
            Ok(Some(answer)) => return self.answer(answer).await,
            Ok(None) => {}
            Err(reply) => return reply,
        }
        self.detach(reason).await
    }

    async fn detach_for_message(&mut self) -> Option<String> {
        use cairn_core::internal::runs::durable_suspend::{
            STEERED_WHILE_RUNNING, TURN_ENDED_WHILE_RUNNING,
        };
        let cause = self.control.steered_by()?;
        self.rx.as_ref()?;
        let reason = match &cause {
            SetAside::Message(_) => STEERED_WHILE_RUNNING,
            SetAside::TurnEnded => TURN_ENDED_WHILE_RUNNING,
            SetAside::Notice => unreachable!("{UNSTEERED_FOR_NOTICE}"),
        };
        let record = match self.detached.take() {
            Some(record) => record,
            None => {
                let by = self
                    .deadlines
                    .answer
                    .checked_sub(DETACH_RECORD_RESERVE)
                    .unwrap_or(self.deadlines.answer);
                match tokio::time::timeout_at(
                    by,
                    record_detached(&self.orch, &self.request, &self.control, reason),
                )
                .await
                {
                    Ok(Ok(record)) => record,
                    Ok(Err(error)) => {
                        log::warn!(
                            "run batch {} keeps its call for {}: it could not be recorded as detached ({error})",
                            self.control.request_id,
                            cause.describe()
                        );
                        return None;
                    }
                    Err(_) => {
                        log::warn!(
                            "run batch {} keeps its call for {}: its detached record could not be written in time",
                            self.control.request_id,
                            cause.describe()
                        );
                        return None;
                    }
                }
            }
        };
        if let Err(error) =
            detached::detach_inline(&self.orch, &record.db, &self.control.request_id, reason).await
        {
            log::warn!("could not record run batch steering: {error}");
        }
        if let Some(held) = self.held.take() {
            release_steered_hold(&self.orch, held).await;
        }
        log::info!(
            "run batch {} answered its call early for {}; it keeps running detached",
            self.control.request_id,
            cause.describe()
        );
        let handle = self.control.handle();
        let text = match (&cause, self.control.unplaced()) {
            (SetAside::Message(message), Some(waiting)) => {
                detached::steered_unplaced_answer_text(&handle, &message.from, &waiting)
            }
            (SetAside::Message(message), None) => {
                detached::steered_answer_text(&handle, &message.from)
            }
            (SetAside::TurnEnded, _) => detached::turn_ended_answer_text(&handle),
            (SetAside::Notice, _) => unreachable!("{UNSTEERED_FOR_NOTICE}"),
        };
        let rx = self
            .rx
            .take()
            .expect("an unanswered call holds its receiver");
        let reply = self.finish(AnswerOutcome::Detached, run_envelope(text, Vec::new()));
        // WHY: a turn end may already have answered this call, so the result wakes the job only after
        // `settle_late_set_aside`.
        if let (SetAside::TurnEnded, Some(run_id), Some(turn_id)) =
            (&cause, self.request.run_id.clone(), self.turn_id.clone())
        {
            cairn_core::internal::orchestrator::lifecycle::settle_late_set_aside(
                &self.orch,
                &run_id,
                &turn_id,
                self.request
                    .tool_use_id
                    .clone()
                    .map(|id| (id, self.control.request_id.clone())),
            )
            .await;
        }
        spawn_detached_resolver(&self.orch, self.control.clone(), record, rx);
        Some(reply)
    }

    async fn detach(&mut self, reason: &str) -> String {
        let record = match self.detached.take() {
            Some(record) => Ok(record),
            None => {
                let by = self
                    .deadlines
                    .answer
                    .checked_sub(DETACH_RECORD_RESERVE)
                    .unwrap_or(self.deadlines.answer);
                match tokio::time::timeout_at(
                    by,
                    record_detached(&self.orch, &self.request, &self.control, reason),
                )
                .await
                {
                    Ok(recorded) => recorded,
                    Err(_) => Err("its record could not be written in time".into()),
                }
            }
        };
        let record = match record {
            Ok(record) => record,
            Err(error) => {
                log::warn!(
                    "run batch {} cannot be parked ({reason}) or detached ({error}); cancelling it so its call answers in time",
                    self.control.request_id
                );
                return self.cancel_in_time(reason).await;
            }
        };
        if let Err(error) =
            detached::detach_inline(&self.orch, &record.db, &self.control.request_id, reason).await
        {
            log::warn!("could not record run batch transport handoff: {error}");
        }
        let backgrounded = self.control.facts().background != Background::Never;
        let text = match self.control.unplaced() {
            _ if backgrounded => {
                log::info!(
                    "run batch {} goes to the background ({reason})",
                    self.control.request_id
                );
                detached::background_answer_text(&self.control.handle(), reason)
            }
            Some(waiting) => {
                log::info!(
                    "run batch {} cannot be parked ({reason}); it is detached unplaced, {waiting}",
                    self.control.request_id
                );
                detached::detach_answer_parked_text(&self.control.handle(), reason, &waiting)
            }
            None => {
                log::info!(
                    "run batch {} cannot be parked ({reason}); it keeps running detached",
                    self.control.request_id
                );
                detached::detach_answer_text(&self.control.handle(), reason)
            }
        };
        let rx = self
            .rx
            .take()
            .expect("an unanswered call holds its receiver");
        spawn_detached_resolver(&self.orch, self.control.clone(), record, rx);
        self.finish(AnswerOutcome::Detached, run_envelope(text, Vec::new()))
    }

    async fn answer_capped(&mut self, reason: &str) -> String {
        if self.control.facts().host {
            self.control.interrupt(Interruption::Capped {
                limit: self.deadlines.grace_window,
                name: "host-item cap",
                why: UNPARKED_HOST_BATCH_WHY,
            });
        }
        let give_up = self.give_up();
        match self.wait_steerable(give_up).await {
            Ok(Some(answer)) => return self.answer(answer).await,
            Ok(None) => {}
            Err(reply) => return reply,
        }
        self.cancel_in_time(reason).await
    }

    pub async fn cancel_in_time(&mut self, reason: &str) -> String {
        if self.control.abandon(&self.orch) {
            let failure = RunFailure::Cancelled(Some(format!(
                "Cairn could not park this call ({reason}) or record it to finish on its own, so it cancelled the batch; nothing from it was committed. Lifecycle: `{}`.",
                self.control.handle(),
            )));
            return self.finish(AnswerOutcome::Cancelled, failure.envelope());
        }
        if let Some(answer) = self.wait_until(self.deadlines.answer).await {
            return self.answer(answer).await;
        }
        let left = if self.control.commits {
            "so it may have committed; read `cairn:@/vcs/log?limit=5` before re-running"
        } else {
            "but it had no commit_msg, so it committed nothing"
        };
        let failure = RunFailure::Cancelled(Some(format!(
            "Cairn could not park this call ({reason}), and the batch was already publishing its result when the call had to answer, {left}. Lifecycle: `{}`.",
            self.control.handle(),
        )));
        self.finish(AnswerOutcome::Cancelled, failure.envelope())
    }
}

const DETACH_RECORD_RESERVE: std::time::Duration = std::time::Duration::from_millis(500);

impl Drop for CallAnswer {
    fn drop(&mut self) {
        self.orch.steerable_calls().close(&self.control.request_id);
        if self.answered || tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let stage = self.control.progress(&self.orch.fleet).stage();
        self.control
            .ledger
            .end(ledger::End::Dropped, Some(stage), None);
        let (held, arming) = (self.held.take(), self.arming.take());
        if held.is_some() || arming.is_some() {
            let (orch, control, rx, request) = (
                self.orch.clone(),
                self.control.clone(),
                self.rx.take(),
                self.request.clone(),
            );
            cairn_common::task::spawn(async move {
                let held = match (held, arming) {
                    (Some(held), _) => Some(held),
                    (None, Some(arming)) => match arming.settle().await {
                        Some(Ok(Ok((record, db, _)))) => Some(HeldCall { record, db }),
                        _ => None,
                    },
                    (None, None) => None,
                };
                match held {
                    Some(held) => park_dropped_hold(&orch, control, held, rx).await,
                    None if control.facts().host => {
                        control.interrupt(Interruption::Cancelled(CALL_ABANDONED_REASON.into()))
                    }
                    None => detach_dropped_call(orch, control, request, None, rx).await,
                }
            });
        } else if self.control.facts().host
            && self.control.nested.get() != Some(&NestedAnswer::InlineChild)
        {
            self.control
                .interrupt(Interruption::Cancelled(CALL_ABANDONED_REASON.into()));
        } else {
            cairn_common::task::spawn(detach_dropped_call(
                self.orch.clone(),
                self.control.clone(),
                self.request.clone(),
                self.detached.take(),
                self.rx.take(),
            ));
        }
    }
}

const PENDING_STEER_WINDOW: std::time::Duration = std::time::Duration::from_secs(2);

pub async fn answer_call(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    deadlines: CallDeadlines,
    control: std::sync::Arc<BatchControl>,
    rx: tokio::sync::oneshot::Receiver<BatchAnswer>,
) -> String {
    let mut call = CallAnswer {
        orch: orch.clone(),
        request: request.clone(),
        control,
        deadlines,
        rx: Some(rx),
        held: None,
        arming: None,
        detached: None,
        never_parks: false,
        turn_id: request
            .run_id
            .as_deref()
            .and_then(|run_id| orch.process_state.get_current_turn_id(run_id)),
        answered: false,
    };
    let control = call.control.clone();
    let turn_id = call.turn_id.clone();
    let register = async {
        let Some(run_id) = request.run_id.as_deref() else {
            return;
        };
        if control.nested.get().is_some() || !request.is_model_facing() {
            return;
        }
        if !known_own_call(orch, request) && !transcript_records_call(orch, request, turn_id).await
        {
            return;
        }
        control.prepared_for_steering.notified().await;
        orch.steerable_calls().open(
            run_id,
            request.tool_use_id.clone(),
            batch_label(control.runs(&request.payload)),
            &control,
        );
        let window_ends = tokio::time::Instant::now() + PENDING_STEER_WINDOW;
        if pending_steer_at_open(orch, run_id).await.is_none() {
            return;
        }
        #[cfg(test)]
        control.pending_steer_window.send_replace(Some(window_ends));
        tokio::time::sleep_until(window_ends).await;
        // WHY: a sibling call's tool boundary may have delivered the message during the window.
        if let Some(message) = pending_steer_at_open(orch, run_id).await {
            control.steer_unless_set_aside(&SetAside::Message(message));
        }
    };
    let mut answer = std::pin::pin!(serve_batch_call(&mut call, orch, request, deadlines));
    tokio::select! {
        biased;
        reply = &mut answer => reply,
        () = register => answer.await,
    }
}

async fn serve_batch_call(
    call: &mut CallAnswer,
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    deadlines: CallDeadlines,
) -> String {
    let first = if deadlines.holds_past_grace() {
        deadlines.grace
    } else {
        deadlines.work
    };
    enum FirstWait {
        Waited(Option<Box<BatchAnswer>>),
        Background,
        Steered,
    }
    let control = call.control.clone();
    // WHY: a nested run filed without waiting is promised a handle, so its prepared signal
    // outranks a ready result.
    let handle_first = control.nested.get() == Some(&NestedAnswer::HandleAtOnce);
    loop {
        let waited = if handle_first {
            tokio::select! {
                biased;
                () = control.backgrounded.notified() => FirstWait::Background,
                answer = call.wait_until(first) => FirstWait::Waited(answer.map(Box::new)),
                () = control.steered.notified() => FirstWait::Steered,
            }
        } else {
            tokio::select! {
                biased;
                answer = call.wait_until(first) => FirstWait::Waited(answer.map(Box::new)),
                () = control.backgrounded.notified() => FirstWait::Background,
                () = control.steered.notified() => FirstWait::Steered,
            }
        };
        match waited {
            FirstWait::Waited(Some(answer)) => return call.answer(*answer).await,
            FirstWait::Waited(None) => break,
            FirstWait::Background => {
                let reason = background_reason(&control);
                return call.detach(reason).await;
            }
            FirstWait::Steered => {
                if let Some(reply) = call.detach_for_message().await {
                    return reply;
                }
            }
        }
    }
    call.never_parks = control.nested.get().is_some()
        || !request.is_model_facing()
        || cannot_resume_in_place(orch, request).await;
    let unresumable = unresumable_reason(&control, request);
    if deadlines.holds_past_grace() && call.control.facts().may_park && call.never_parks {
        match tokio::time::timeout_at(
            deadlines.work,
            record_detached(orch, request, &call.control, unresumable),
        )
        .await
        {
            Ok(Ok(record)) => call.detached = Some(record),
            Ok(Err(error)) => log::warn!(
                "run batch {} keeps waiting past grace without a durable record: {error}",
                call.control.request_id
            ),
            Err(_) => log::warn!(
                "run batch {} keeps waiting past grace without a durable record: its write outlived the work window",
                call.control.request_id
            ),
        }
        match call.wait_steerable(deadlines.work).await {
            Ok(Some(answer)) => return call.answer(answer).await,
            Ok(None) => {}
            Err(reply) => return reply,
        }
    } else if deadlines.holds_past_grace() && call.control.facts().may_park {
        // WHY: arming waits on the project store lock, so it runs on its own task while the call
        // keeps watching.
        let started = std::time::Instant::now();
        let gate = std::sync::Arc::new(ArmGate::default());
        let task = cairn_common::task::spawn({
            let (orch, request, control, gate) = (
                orch.clone(),
                request.clone(),
                call.control.clone(),
                gate.clone(),
            );
            async move {
                establish_durable_record(
                    &orch,
                    &request,
                    &control,
                    Durable::Hold,
                    deadlines.work,
                    Some(&gate),
                )
                .await
            }
        });
        call.arming = Some(Arming { gate, task });
        let answer = call.race_arming(deadlines.work).await;
        answer_timeline::record_phase("hold", started.elapsed());
        match answer {
            Ok(Some(answer)) => return call.answer(answer).await,
            Ok(None) => {}
            Err(reply) => return reply,
        }
    }
    call.park(request).await
}

async fn settle_joined_batch(
    orch: &Orchestrator,
    handle: &str,
    settlement: &RunBatchSettlement,
    control: &BatchControl,
    joined: Result<BatchAttempts, tokio::task::JoinError>,
    ceiling: Option<String>,
) -> SettledRunBatch {
    let BatchAttempts {
        placed,
        grant_without_result,
    } = match joined {
        Ok(attempts) => attempts,
        Err(error) => {
            let failure = placement_task_failure(&error);
            return SettledRunBatch::failure(failure.text(), failure.status());
        }
    };
    let commits = settlement.commit_msg.is_some();
    let refused = |detail: String| {
        let detail = match settlement.scratch_affinity.as_deref() {
            Some(note) => format!("{detail}\n\n{note}"),
            None => detail,
        };
        let detail = cairn_core::internal::fleet::placement_default::with_default_suffix(
            settlement.node_default.as_ref(),
            detail,
        );
        let failure = unexecuted_failure(handle, detail, grant_without_result.clone(), commits);
        SettledRunBatch::failure(failure.text(), failure.status())
    };
    let mut settled = match placed {
        PlacedBatch::Cell(outcome, residence, notes) => {
            let notes = PlacementNotes {
                scratch_affinity: settlement.scratch_affinity.clone(),
                ..*notes
            };
            off_frame(|| {
                settle_routed_run_batch(
                    orch,
                    handle,
                    settlement,
                    residence,
                    *outcome,
                    grant_without_result.clone(),
                    ceiling,
                    notes,
                    Some(&control.ledger),
                )
            })
            .await
        }
        PlacedBatch::Refused(refusal) => refused(format!("{refusal}.")),
        PlacedBatch::NoEnvironment(diagnostic) => refused(no_environment_detail(&diagnostic)),
        PlacedBatch::NoRoom(detail) => refused(detail),
    };
    if !settled.suspended {
        settled.text = selector::with_clear_notice(
            settlement.default_clear_notice.as_deref(),
            std::mem::take(&mut settled.text),
        );
    }
    settled
}

fn no_environment_detail(diagnostic: &str) -> String {
    match diagnostic.find(cairn_fleet::eligibility::PROJECT_CONFIG_REFUSAL) {
        Some(start) => format!("{}.", &diagnostic[start..]),
        None => format!("this job's environment could not be reached ({diagnostic})."),
    }
}

// WHY: `cairn-resources` tests import these fixtures through cairn-mcp's `test-utils` feature.
#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;

    pub fn named(name: &str) -> ExecutorSelector {
        ExecutorSelector {
            name: Some(name.into()),
            ..ExecutorSelector::default()
        }
    }

    pub fn test_placement(commit_present: bool) -> BatchPlacement {
        let mut template = cairn_core::internal::runs::publication::testing::identity_request(
            "project", "project",
        );
        template.mutation_policy = MutationPolicy::AllowDelta;
        template.executor = Some(named("local"));
        BatchPlacement {
            template,
            environment: None,
            residence: BatchResidence::Home,
            commit_present,
            capacity_wait_budget: None,
            ceiling_horizon_unix_ms: u64::MAX,
            node_default: false,
            home_selector: None,
            hermetic_pin: None,
            hosted_work: cairn_fleet::candidate::HostedWork::floor(),
        }
    }

    pub fn shell(timeout: Option<u32>) -> (String, Result<RunSpec, String>) {
        (
            "shell".into(),
            Ok(RunSpec::Shell {
                admission: None,
                command: "true".into(),
                args: Vec::new(),
                timeout,
            }),
        )
    }

    pub fn busy_home() -> occupancy::Occupant {
        occupancy::Occupant {
            request_id: "batch-uuid-1".into(),
            handle: "cairn:~/batches/1".into(),
            executor_id: Some("bgsrv-mac".into()),
        }
    }
}

#[cfg(test)]
mod tests {
    pub use super::testing::*;
    use super::*;
    use cairn_common::executor_protocol::CellCommandClass;

    #[test]
    fn a_rejoining_batch_names_what_it_waits_behind_and_is_answered_past_its_bound() {
        let since = 1_765_234_480_000;
        let blocked = cairn_fleet::residency_store::HomeReattachment {
            executor_name: "bginf-studio".into(),
            since_unix_ms: since,
            phase: Some(
                "waiting for this execution environment's operation lock, held by the dependency catalog publication after batch 0b1961b2"
                    .into(),
            ),
        };
        let ten_minutes = Some(std::time::Duration::from_secs(600));
        let early = home_reattachment_wait(&blocked, ten_minutes, since + 60_000);
        assert_eq!(
            early.waiting,
            "acquiring the job's execution environment on bginf-studio: waiting for this execution environment's operation lock, held by the dependency catalog publication after batch 0b1961b2 (since 22:54:40Z)"
        );
        assert_eq!(early.refusal, None);
        let late = home_reattachment_wait(&blocked, ten_minutes, since + 600_001);
        assert_eq!(late.waiting, early.waiting, "the line does not churn");
        let refusal = late.refusal.expect("past its declared bound");
        assert!(refusal.contains("declared 10m timeout"), "{refusal}");
        assert!(
            refusal.contains("dependency catalog publication after batch 0b1961b2"),
            "{refusal}"
        );
        assert_eq!(
            home_reattachment_wait(&blocked, None, since + 6 * 3_600_000).refusal,
            None,
            "a batch that declared nothing waits on the ceiling"
        );
        let silent = cairn_fleet::residency_store::HomeReattachment {
            phase: None,
            ..blocked
        };
        assert!(home_reattachment_wait(&silent, None, since)
            .waiting
            .contains("bginf-studio has not answered yet"));
    }

    #[tokio::test]
    async fn an_orderly_stop_leaves_a_detached_remote_batch_for_the_next_runner_to_deliver_once() {
        use cairn_common::executor_protocol::{
            CellUnavailableReason, ExecutorMessage, ProcessBatchItemOutcome,
        };
        use cairn_core::internal::runs::durable_suspend::testing::start_adopted_batch_polling;

        async fn row(
            db: &cairn_core_base::storage::LocalDb,
            request_id: &str,
        ) -> detached::DetachedBatch {
            detached::load(db, request_id).await.unwrap().unwrap()
        }
        async fn next_ack(frames: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutorMessage>) {
            loop {
                let frame = tokio::time::timeout(std::time::Duration::from_secs(10), frames.recv())
                    .await
                    .expect("the next runner acknowledges the result")
                    .expect("the machine's link is open");
                if matches!(frame, ExecutorMessage::ResultAck { .. }) {
                    return;
                }
            }
        }

        for held in [true, false] {
            let first = cairn_core::internal::runs::batches::testing::env().await;
            let db = first.db.local.clone();
            let request_id = format!("stopped-batch-{held}");
            let control = BatchControl::with_request_id(&request_id, false);
            if held {
                let request =
                    host_batch_testing::call_request(host_batch_testing::declared_payload());
                record_detached(&first, &request, &control, NO_RESUMABLE_CALL)
                    .await
                    .unwrap();
            } else {
                detached::insert(
                    &db,
                    &detached::DetachedBatch {
                        job_id: "job-1".into(),
                        run_id: "run-1".into(),
                        holds_branch: false,
                        ..detached::testing::running(&request_id)
                    },
                )
                .await
                .unwrap();
            }
            assert_eq!(
                row(&db, &request_id).await.state,
                detached::DetachedState::Running
            );
            let _first_link = first.fleet.attach_reported_machine_for_test("exec-a", &[]);
            assert_eq!(
                first.fleet.stop_with_run_batch_granted_for_test(
                    &request_id,
                    "attempt-1",
                    "exec-a"
                ),
                held,
                "the stop keeps the batch exactly when its row holds it"
            );

            let stopped = CellOutcome::Unavailable {
                reason: CellUnavailableReason::RunnerStopping {
                    stopped_at_unix_ms: 1,
                },
                diagnostic: "withdrawn: this runner began shutting down".into(),
            };
            let failure = failure_without_result("handle", &stopped, None, false, None)
                .expect("the stop ends the batch without a result");
            let (tx, rx) = tokio::sync::oneshot::channel();
            spawn_detached_resolver(
                &first,
                control.clone(),
                DetachedRecord { db: db.clone() },
                rx,
            );
            assert!(tx
                .send(BatchAnswer::from_envelope(failure.envelope()))
                .is_ok());
            let mut state = detached::DetachedState::Running;
            for _ in 0..40 {
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                state = row(&db, &request_id).await.state;
                if state != detached::DetachedState::Running {
                    break;
                }
            }
            if held {
                assert_eq!(
                    state,
                    detached::DetachedState::Running,
                    "the stop settles nothing"
                );
            } else {
                assert_eq!(state, detached::DetachedState::Settled);
            }

            let second = detached::testing::orch_with_db(db.clone());
            let mut frames = second
                .fleet
                .attach_reported_machine_for_test("exec-a", &[(request_id.as_str(), "attempt-1")]);
            start_adopted_batch_polling(&second);
            let items: Vec<ProcessBatchItemOutcome> = serde_json::from_value(serde_json::json!([{
                "header": "$ cargo test",
                "body": "hello from exec-a",
                "succeeded": true,
                "suspended": false,
                "exitCode": 0,
                "startedAtUnixMs": 1,
                "finishedAtUnixMs": 2,
                "durationMs": 1
            }]))
            .unwrap();
            let result = ExecutorMessage::Result {
                request_id: request_id.clone(),
                attempt_id: "attempt-1".into(),
                outcome: CellOutcome::Completed {
                    request_id: request_id.clone(),
                    attempt_id: "attempt-1".into(),
                    exit_code: Some(0),
                    output: serde_json::to_string(&items).unwrap(),
                    timed_out: false,
                    metadata: second.fleet.execution_meta_for_test(),
                    mutation_delta: None,
                    sandbox_denials: Vec::new(),
                    tracked_modifications: None,
                    node_scratch: None,
                },
            };
            let generation = second.fleet.link_generation("exec-a").unwrap();
            second
                .fleet
                .handle_executor_message("exec-a", generation, result.clone());
            next_ack(&mut frames).await;
            let mut settled = row(&db, &request_id).await;
            for _ in 0..400 {
                if settled.state != detached::DetachedState::Running {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                settled = row(&db, &request_id).await;
            }
            assert_eq!(settled.state, detached::DetachedState::Settled);
            let output = settled.output.clone().unwrap_or_default();
            assert_eq!(
                output.contains("hello from exec-a"),
                held,
                "only a kept batch delivers the resent result: {output}"
            );

            second
                .fleet
                .handle_executor_message("exec-a", generation, result);
            next_ack(&mut frames).await;
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            let again = row(&db, &request_id).await;
            assert_eq!(
                again.output, settled.output,
                "the resend delivers nothing new"
            );
            assert_eq!(again.notified_ms, settled.notified_ms);
        }
    }

    #[test]
    fn a_home_wait_behind_an_unstarted_occupant_says_it_has_not_started() {
        let acquiring = occupancy::Occupant {
            executor_id: None,
            ..testing::busy_home()
        };
        let waiting = home_wait_sentence(&acquiring, None);
        assert!(waiting.contains("has not started"), "{waiting}");
        assert!(!waiting.contains("running"), "{waiting}");
    }

    #[test]
    fn a_service_default_branch_applies_only_to_a_tree_bound_batch() {
        let main = || Some("main".to_string());
        assert_eq!(
            BatchCoordinate::decide(None, main(), true),
            Ok(BatchCoordinate {
                branch: main(),
                verdict_only: true,
                own_coordinate: false,
            }),
            "a service's code or shell batch runs on the default branch, verdict-only"
        );
        assert_eq!(
            BatchCoordinate::decide(None, main(), false),
            Ok(BatchCoordinate {
                branch: None,
                verdict_only: true,
                own_coordinate: false,
            }),
            "a service's host batch carries no branch and still publishes nothing"
        );
        assert_eq!(
            BatchCoordinate::decide(Some("agent/x".into()), main(), true),
            Ok(BatchCoordinate {
                branch: Some("agent/x".into()),
                verdict_only: true,
                own_coordinate: false,
            }),
            "a branch the service names wins over its default"
        );
        let refusal = BatchCoordinate::decide(Some("main".into()), main(), false).unwrap_err();
        assert_eq!(
            BatchCoordinate::decide(Some("main".into()), None, false),
            Err(refusal),
            "an explicit branch on a host batch is refused for anyone"
        );
        assert_eq!(
            BatchCoordinate::decide(None, None, false),
            Ok(BatchCoordinate {
                branch: None,
                verdict_only: false,
                own_coordinate: true,
            }),
            "an agent's host batch settles against its own coordinate, as before"
        );
        assert_eq!(
            BatchCoordinate::decide(Some("main".into()), None, true),
            Ok(BatchCoordinate {
                branch: Some("main".into()),
                verdict_only: true,
                own_coordinate: false,
            })
        );
    }
    #[test]
    fn captured_branch_attempts_spill_unless_machine_pinned() {
        use cairn_common::executor_protocol::PlacementMobility;

        assert_eq!(
            BatchCoordinate::decide(None, None, true)
                .unwrap()
                .detached_residence(false),
            None
        );
        for (explicit, service) in [(Some("main".into()), None), (None, Some("main".into()))] {
            let coordinate = BatchCoordinate::decide(explicit, service, true).unwrap();
            let mut placement = test_placement(false);
            placement.residence = coordinate.detached_residence(false).unwrap();
            assert_eq!(placement.residence, BatchResidence::Detached);
            for (selector, expected) in [
                (None, PlacementMobility::SpillEligible),
                (
                    Some(ExecutorSelector {
                        os: Some("linux".into()),
                        ..ExecutorSelector::default()
                    }),
                    PlacementMobility::SpillEligible,
                ),
                (
                    Some(named_selector("local")),
                    PlacementMobility::PinnedOrColocated,
                ),
            ] {
                placement.template.executor = selector.clone();
                let request = placement.attempt(None, false, placement.residence, PinBasis::Warmth);
                assert_eq!(request.placement_mobility, expected);
                assert_eq!(request.executor, selector);
                assert_eq!(request.pinned_executor_id, None);
                assert_eq!(request.mutation_policy, MutationPolicy::PureVerdict);
            }
        }
    }

    fn local_home() -> HomeExecutor {
        HomeExecutor {
            executor_id: "colocated".into(),
        }
    }
    #[test]
    fn only_home_batches_receive_the_home_pin() {
        assert_eq!(home_bound_pin(None), None);
        assert_eq!(
            home_bound_pin(Some(&local_home())),
            Some("colocated".to_string())
        );
    }
    fn home_elsewhere(resident_processes: &[&str]) -> HomeFacts {
        HomeFacts::for_test("bglab-mac", Some(false), resident_processes)
    }
    #[test]
    fn uncertainty_about_an_absent_home_is_never_a_refusal() {
        let unknown = home_elsewhere(&["terminal `dev`"]).with_selector_match_for_test(None);
        let toolchains = ExecutorSelector {
            required_toolchains: vec!["rust".into()],
            ..ExecutorSelector::default()
        };
        assert_eq!(
            BatchResidence::decide(Some(&toolchains), Some(&unknown), false),
            Ok(BatchResidence::Detached)
        );
        assert_eq!(
            BatchResidence::decide(Some(&toolchains), Some(&unknown), true),
            Ok(BatchResidence::Home)
        );
    }
    #[test]
    fn no_selector_or_a_matching_home_keeps_the_batch_home() {
        let home = home_elsewhere(&["terminal `dev`"]);
        assert_eq!(
            BatchResidence::decide(None, Some(&home), true),
            Ok(BatchResidence::Home)
        );
        assert_eq!(
            BatchResidence::decide(Some(&ExecutorSelector::default()), Some(&home), true),
            Ok(BatchResidence::Home)
        );
        let matching = home_elsewhere(&["terminal `dev`"]).with_selector_match_for_test(Some(true));
        assert_eq!(
            BatchResidence::decide(Some(&named("bglab-mac")), Some(&matching), true),
            Ok(BatchResidence::Home)
        );
        assert_eq!(
            BatchResidence::decide(Some(&named("local")), None, true),
            Ok(BatchResidence::Detached)
        );
    }
    fn home_too_small(resident_processes: &[&str]) -> HomeFacts {
        HomeFacts::for_test("bgsrv-ub", Some(true), resident_processes)
            .with_capacity_limit_for_test(
                cairn_common::executor_protocol::MemoryCeiling {
                    estimate_bytes: 10_307_921_510,
                    ceiling_bytes: 8_282_086_656,
                    killed_here: None,
                },
                "exec-bglab-mac",
                "bglab-mac",
            )
    }

    fn home_updating(resident_processes: &[&str]) -> HomeFacts {
        let mut home = HomeFacts::for_test("fedora", Some(true), resident_processes);
        home.outdated_protocol = Some(OutdatedHome {
            detail: "speaks v186; this needs v187 for bounded preparation".into(),
            alternative_executor_id: Some("bbs".into()),
        });
        home
    }

    #[test]
    fn a_batch_leaves_a_home_too_old_for_it_unless_bound_and_then_waits_saying_why() {
        for (commit, live) in [(false, &["terminal `dev`"][..]), (true, &[][..])] {
            let home = home_updating(live);
            assert_eq!(
                BatchResidence::decide(None, Some(&home), commit),
                Ok(BatchResidence::Detached)
            );
            assert_eq!(
                update_gap(None, &home, BatchResidence::Detached, commit),
                Some(UpdateGap::LeavesFor {
                    executor_id: "bbs".into(),
                    detail: "speaks v186; this needs v187 for bounded preparation".into(),
                })
            );
        }
        let mut alone = home_updating(&[]);
        alone
            .outdated_protocol
            .as_mut()
            .unwrap()
            .alternative_executor_id = None;
        assert_eq!(
            BatchResidence::decide(None, Some(&alone), true),
            Ok(BatchResidence::Home)
        );
        let Some(UpdateGap::Waits(wait)) = update_gap(None, &alone, BatchResidence::Home, true)
        else {
            panic!("the batch says what it waits for");
        };
        assert!(
            wait.ends_with("because no other connected machine can run it now"),
            "{wait}"
        );
        let bound = home_updating(&["terminal `dev`"]);
        assert_eq!(
            BatchResidence::decide(None, Some(&bound), true),
            Ok(BatchResidence::Home)
        );
        let wait = outdated_home_wait(None, &bound, true).unwrap();
        assert!(
            wait.starts_with("fedora holds this job's execution environment and speaks v186")
                && wait.ends_with("terminal `dev` is running in this job's working tree there"),
            "{wait}"
        );
        let fedora = named("fedora");
        let unbound = home_updating(&[]);
        assert_eq!(
            BatchResidence::decide(Some(&fedora), Some(&unbound), false),
            Ok(BatchResidence::Home)
        );
        let wait = outdated_home_wait(Some(&fedora), &unbound, false).unwrap();
        assert!(wait.ends_with("`executor` names that machine"), "{wait}");
        let note = outdated_home_note("fedora", "bbs", "speaks v186; this needs v187");
        assert!(
            note.starts_with("It ran on **bbs** because fedora's executor speaks v186")
                && note.contains("environment there is unchanged"),
            "{note}"
        );
    }
    #[test]
    fn a_batch_its_home_cannot_hold_detaches_unless_it_would_strand_a_live_process() {
        assert_eq!(
            BatchResidence::decide(None, Some(&home_too_small(&["terminal `dev`"])), false),
            Ok(BatchResidence::Detached)
        );
        assert_eq!(
            BatchResidence::decide(None, Some(&home_too_small(&[])), true),
            Ok(BatchResidence::Detached)
        );
    }
    #[test]
    fn a_committing_batch_its_home_cannot_hold_beside_a_live_process_is_refused_by_name() {
        let refusal =
            BatchResidence::decide(None, Some(&home_too_small(&["terminal `dev`"])), true)
                .expect_err("a commit elsewhere would strand the terminal's tree");
        assert!(refusal.contains("terminal `dev` is running"), "{refusal}");
    }
    #[test]
    fn a_commitless_batch_beside_a_busy_home_runs_on_a_cell_of_its_own() {
        let mut placement = test_placement(false);
        placement.template.executor = None;
        let note = placement.go_hermetic(&busy_home(), Some("bgsrv-mac".into()), Some("bgsrv-mac"));
        assert!(placement.environment.is_none(), "nothing waits on the home");
        assert_eq!(placement.residence, BatchResidence::Detached);
        let request = placement.attempt(None, false, placement.residence, PinBasis::Warmth);
        assert_eq!(request.pinned_executor_id.as_deref(), Some("bgsrv-mac"));
        assert_eq!(
            request.pin_basis,
            Some(PinBasis::Warmth),
            "a cell beside the home only prefers the home's machine"
        );
        assert_eq!(request.mutation_policy, MutationPolicy::PureVerdict);
        assert_eq!(
            note,
            "It ran on a cell of its own at the branch's committed tip; its edits were discarded. The job's working tree on bgsrv-mac was running batch `cairn:~/batches/1`."
        );
        let notes = PlacementNotes {
            hermetic: Some(note.clone()),
            ..PlacementNotes::default()
        };
        assert_eq!(notes.executed().as_deref(), Some(note.as_str()));
        assert_eq!(notes.claimed().as_deref(), Some(note.as_str()));

        let mut named = test_placement(false);
        named.go_hermetic(&busy_home(), Some("bgsrv-mac".into()), None);
        let request = named.attempt(None, false, named.residence, PinBasis::Warmth);
        assert_eq!(request.pinned_executor_id, None);
        assert_eq!(request.executor.as_ref(), Some(&named_selector("local")));
    }
    fn named_selector(name: &str) -> ExecutorSelector {
        named(name)
    }
    #[test]
    fn a_home_attempt_is_pinned_and_keeps_its_commit() {
        let home = HomeExecutor {
            executor_id: "bglab-mac".into(),
        };
        let mut committing = test_placement(true);
        let request = committing.attempt(Some(&home), true, BatchResidence::Home, PinBasis::Warmth);
        assert_eq!(request.pinned_executor_id.as_deref(), Some("bglab-mac"));
        assert_eq!(request.pin_basis, Some(PinBasis::Warmth));
        assert_eq!(request.mutation_policy, MutationPolicy::AllowDelta);
        let bound = PinBasis::Bound {
            by: "terminal `dev` is running in this job's working tree".into(),
        };
        let request = committing.attempt(Some(&home), true, BatchResidence::Home, bound.clone());
        assert_eq!(request.pin_basis, Some(bound));
        committing.template.executor = None;
        let detached = committing.attempt(
            Some(&home),
            true,
            BatchResidence::Detached,
            PinBasis::Warmth,
        );
        assert_eq!(detached.pinned_executor_id, None);
        assert_eq!(detached.pin_basis, None);
        assert_eq!(
            detached.placement_mobility,
            cairn_common::executor_protocol::PlacementMobility::SpillEligible
        );
        assert_eq!(detached.mutation_policy, MutationPolicy::AllowDelta);
    }

    #[test]
    fn only_a_live_process_beside_a_commit_or_a_named_selector_binds_the_home_pin() {
        let quiet = HomeFacts::for_test("exec-a", Some(true), &[]);
        let live = HomeFacts::for_test("exec-a", Some(true), &["terminal `dev`"]);
        assert_eq!(pin_basis(None, None, true), PinBasis::Warmth);
        assert_eq!(pin_basis(None, Some(&quiet), true), PinBasis::Warmth);
        assert_eq!(pin_basis(None, Some(&live), false), PinBasis::Warmth);
        assert_eq!(
            pin_basis(None, Some(&live), true),
            PinBasis::Bound {
                by: "terminal `dev` is running in this job's working tree".into()
            }
        );
        assert_eq!(
            pin_basis(Some(&named("exec-a")), Some(&quiet), false),
            PinBasis::Bound {
                by: "this batch's `executor` names exec-a".into()
            }
        );
        let macos = ExecutorSelector {
            os: Some("macos".into()),
            ..ExecutorSelector::default()
        };
        assert_eq!(
            pin_basis(Some(&macos), Some(&quiet), false),
            PinBasis::Warmth
        );
    }

    fn home_short(live: &[&str]) -> HomeFacts {
        HomeFacts::for_test("exec-a", Some(true), live).with_unavailable_for_test(
            "no room on exec-a fits it: needs 41.6 GiB of memory, 54.9 GiB available less 19.0 GiB owed",
            "id-b",
            "exec-b",
        )
    }

    #[test]
    fn a_home_that_could_not_take_the_batch_on_a_pass_is_left_unless_something_binds_it() {
        assert_eq!(
            BatchResidence::decide(None, Some(&home_short(&[])), true),
            Ok(BatchResidence::Detached)
        );
        assert_eq!(
            BatchResidence::decide(None, Some(&home_short(&["terminal `dev`"])), false),
            Ok(BatchResidence::Detached)
        );
        assert_eq!(
            BatchResidence::decide(None, Some(&home_short(&["terminal `dev`"])), true),
            Ok(BatchResidence::Home)
        );
        assert_eq!(
            BatchResidence::decide(Some(&named("exec-a")), Some(&home_short(&[])), false),
            Ok(BatchResidence::Home)
        );
    }

    fn released(shortfall: cairn_common::executor_protocol::HomeShortfall) -> CannotPlace {
        CannotPlace::from_outcome(&CellOutcome::Unavailable {
            reason: cairn_common::executor_protocol::CellUnavailableReason::HomeCannotPlace {
                home: "exec-a".into(),
                alternative_executor_id: "id-b".into(),
                alternative_executor_name: "exec-b".into(),
                shortfall,
            },
            diagnostic: String::new(),
        })
        .expect("a release is read as one")
    }

    #[test]
    fn a_release_from_the_machine_a_batch_was_sent_to_keeps_it_away_unless_it_points_home() {
        use cairn_common::executor_protocol::HomeShortfall;
        let to_b = released(HomeShortfall::Unavailable("busy".into()));
        assert!(released_away_from_home(Some("id-a"), &to_b, Some("id-a")));
        assert!(
            released_away_from_home(Some("id-c"), &to_b, Some("id-a")),
            "released from the alternative to a third machine: it does not return home"
        );
        assert!(!released_away_from_home(Some("id-c"), &to_b, Some("id-b")));
        assert!(!released_away_from_home(None, &to_b, Some("id-a")));
        assert_eq!(
            BatchResidence::decide(
                None,
                Some(
                    &HomeFacts::for_test("exec-a", Some(true), &[])
                        .with_unavailable_for_test("busy", "id-b", "exec-b")
                ),
                false,
            ),
            Ok(BatchResidence::Detached)
        );
    }

    #[test]
    fn detached_retry_avoids_the_home_id_and_spills_without_warmth_pinning() {
        use cairn_common::executor_protocol::{HomeShortfall, PlacementMobility};

        let release = released(HomeShortfall::Unavailable("busy".into()));
        let home = HomeExecutor {
            executor_id: "id-a".into(),
        };
        let mut placement = test_placement(false);
        placement.template.executor = None;
        placement.template.avoided_executor_ids = vec!["already-excluded".into()];
        let request = placement.attempt_with_home_exclusion(
            Some(&home),
            true,
            BatchResidence::Detached,
            PinBasis::Warmth,
            Some(&home.executor_id),
        );

        assert_eq!(request.pinned_executor_id, None);
        assert_eq!(request.pin_basis, None);
        assert_eq!(request.placement_mobility, PlacementMobility::SpillEligible);
        assert_eq!(request.avoided_executor_ids, ["already-excluded", "id-a"]);
        assert!(!request
            .avoided_executor_ids
            .contains(&release.alternative_executor_id));
    }

    #[test]
    fn detached_retry_reconsiders_home_only_on_placement_refusal() {
        use cairn_common::executor_protocol::CellUnavailableReason;

        let unavailable = |reason| CellOutcome::Unavailable {
            diagnostic: String::new(),
            reason,
        };
        assert!(detached_placement_can_reconsider_home(
            &unavailable(CellUnavailableReason::ExecutorUnavailable),
            false,
        ));
        assert!(detached_placement_can_reconsider_home(
            &unavailable(CellUnavailableReason::NoMatchingExecutor {
                rejected: Vec::new()
            }),
            false,
        ));
        assert!(!detached_placement_can_reconsider_home(
            &unavailable(CellUnavailableReason::Checkout),
            false,
        ));
    }

    #[test]
    fn detached_retry_preserves_a_named_executor() {
        use cairn_common::executor_protocol::PlacementMobility;

        let mut placement = test_placement(false);
        placement.template.executor = Some(named("exec-b"));
        let request = placement.attempt_with_home_exclusion(
            None,
            false,
            BatchResidence::Detached,
            PinBasis::Warmth,
            Some("id-a"),
        );

        assert_eq!(request.executor, Some(named("exec-b")));
        assert_eq!(
            request.placement_mobility,
            PlacementMobility::PinnedOrColocated
        );
        assert_eq!(request.avoided_executor_ids, ["id-a"]);
    }

    #[test]
    fn a_release_is_sticky_only_for_a_ceiling_and_its_note_names_both_machines() {
        use cairn_common::executor_protocol::{HomeShortfall, MemoryCeiling};
        let unavailable = released(HomeShortfall::Unavailable(
            "exec-a being emptied for an executor update".into(),
        ));
        assert!(!unavailable.sticky());
        assert_eq!(unavailable.label(), "unavailable");
        let note = unavailable.ran_elsewhere_note("exec-a");
        assert_eq!(
            note,
            "It ran on **exec-b** because its job's environment on **exec-a** could not take it: exec-a being emptied for an executor update. Your execution environment there is unchanged."
        );
        let ceiling = released(HomeShortfall::Ceiling(MemoryCeiling {
            estimate_bytes: 10_307_921_510,
            ceiling_bytes: 8_282_086_656,
            killed_here: None,
        }));
        assert!(ceiling.sticky());
        assert_eq!(ceiling.label(), "ceiling");
        assert!(
            ceiling
                .ran_elsewhere_note("exec-a")
                .contains("above exec-a's single-request share"),
            "{}",
            ceiling.ran_elsewhere_note("exec-a")
        );
    }
    #[test]
    fn a_batch_pinning_b_beside_an_environment_on_a_runs_on_b_or_is_refused_naming_a() {
        let fedora = named("fedora");
        let on_halo = |live: &[&str]| HomeFacts::for_test("bginf-halo", Some(false), live);
        let halo = HomeExecutor {
            executor_id: "bginf-halo".into(),
        };
        let placement = |commit_present: bool| {
            let mut placement = test_placement(commit_present);
            placement.template.executor = Some(fedora.clone());
            placement
        };

        let residence =
            BatchResidence::decide(Some(&fedora), Some(&on_halo(&["terminal `lab`"])), false)
                .unwrap();
        assert_eq!(residence, BatchResidence::Detached);
        let request = placement(false).attempt(Some(&halo), true, residence, PinBasis::Warmth);
        assert_eq!(request.pinned_executor_id, None);
        assert_eq!(request.executor.as_ref(), Some(&fedora));
        assert_eq!(request.mutation_policy, MutationPolicy::PureVerdict);

        let residence = BatchResidence::decide(Some(&fedora), Some(&on_halo(&[])), true).unwrap();
        assert_eq!(residence, BatchResidence::Detached);
        let request = placement(true).attempt(Some(&halo), true, residence, PinBasis::Warmth);
        assert_eq!(request.pinned_executor_id, None);
        assert_eq!(request.executor.as_ref(), Some(&fedora));

        let refusal =
            BatchResidence::decide(Some(&fedora), Some(&on_halo(&["terminal `lab`"])), true)
                .unwrap_err();
        assert!(
            refusal.contains("terminal `lab` is running in this job's working tree on bginf-halo"),
            "{refusal}"
        );

        let unknown = on_halo(&["terminal `lab`"]).with_selector_match_for_test(None);
        let residence = BatchResidence::decide(Some(&fedora), Some(&unknown), true).unwrap();
        assert_eq!(residence, BatchResidence::Home);
        let request = placement(true).attempt(Some(&halo), true, residence, PinBasis::Warmth);
        assert_eq!(request.pinned_executor_id.as_deref(), Some("bginf-halo"));
        assert_eq!(request.executor.as_ref(), Some(&fedora));
    }
    fn script(timeout: Option<u32>) -> (String, Result<RunSpec, String>) {
        (
            "script".into(),
            Ok(RunSpec::Script {
                admission: None,
                program: "true".into(),
                args: Vec::new(),
                timeout,
                stdin: None,
            }),
        )
    }
    fn process_timeout(spec: &(String, Result<RunSpec, String>)) -> Option<u32> {
        match &spec.1 {
            Ok(RunSpec::Shell { timeout, .. } | RunSpec::Script { timeout, .. }) => *timeout,
            _ => None,
        }
    }
    #[test]
    fn an_omitted_timeout_runs_to_completion_and_only_the_ceiling_clamps() {
        assert_eq!(
            clamp_run_item_timeout_ms(Some(u32::MAX)),
            RUN_BATCH_CEILING_MS
        );
        assert_eq!(
            std::time::Duration::from_millis(u64::from(RUN_BATCH_CEILING_MS)),
            RUN_BATCH_CEILING
        );
    }
    #[test]
    fn run_item_timeouts_settle_once_and_never_undercut_an_explicit_bound() {
        let mut resolved = vec![
            shell(None),
            script(None),
            shell(Some(1_800)),
            shell(Some(3_600_000)),
        ];

        apply_run_item_timeouts(&mut resolved);

        assert_eq!(process_timeout(&resolved[0]), Some(RUN_BATCH_CEILING_MS));
        assert_eq!(process_timeout(&resolved[1]), Some(RUN_BATCH_CEILING_MS));
        assert_eq!(process_timeout(&resolved[2]), Some(1_800));
        assert_eq!(process_timeout(&resolved[3]), Some(3_600_000));
    }
    #[test]
    fn a_host_item_is_bounded_by_what_its_transport_can_actually_honor() {
        assert_eq!(
            std::time::Duration::from_millis(u64::from(MAX_HOST_ITEM_TIMEOUT_MS)),
            RUN_GRACE_WINDOW
        );

        assert_eq!(
            clamp_host_item_timeout_ms(Some(u32::MAX)),
            Some(MAX_HOST_ITEM_TIMEOUT_MS)
        );
        assert_eq!(clamp_host_item_timeout_ms(Some(5_000)), Some(5_000));

        assert_eq!(clamp_host_item_timeout_ms(None), None);

        let mut resolved = vec![(
            "response".into(),
            Ok(RunSpec::ResponseCall {
                response_id: "test".into(),
                project: None,
                args: serde_json::json!({}),
                timeout: Some(310_000),
                background: None,
            }),
        )];
        apply_run_item_timeouts(&mut resolved);
        assert!(matches!(
            &resolved[0].1,
            Ok(RunSpec::ResponseCall {
                timeout: Some(310_000),
                ..
            })
        ));
    }
    #[test]
    fn a_model_items_bound_records_whether_the_cap_or_the_caller_set_it() {
        use std::time::Duration;
        let cap = Duration::from_millis(u64::from(MAX_HOST_ITEM_TIMEOUT_MS));

        let over = host_item_bound(Some(310_000));
        assert_eq!(over.limit, cap);
        let capped = over.cap.as_ref().expect("the cap decided it");
        assert_eq!(capped.requested, Some(Duration::from_secs(310)));

        let unasked = host_item_bound(None);
        assert_eq!(unasked.limit, cap);

        let under = host_item_bound(Some(300));
        assert_eq!(under.limit, Duration::from_millis(300));
        assert_eq!(under.cap, None);
    }
    fn payload(value: serde_json::Value) -> RunPayload {
        serde_json::from_value(value).expect("a run payload")
    }
    #[tokio::test]
    async fn an_exhausted_capacity_budget_links_its_request_lifecycle() {
        let mut wait = CapacityWait::new(Some(std::time::Duration::ZERO));
        let text = wait.hold("cairn:~/batches/5", "full").await.unwrap_err();
        assert!(text.contains("`cairn:~/batches/5`"), "{text}");
        let text = wait
            .hold_binding("cairn:~/batches/5", "store busy")
            .await
            .unwrap_err();
        assert!(
            text.contains("branch could not be bound at grant"),
            "{text}"
        );
        assert!(!text.contains("machine had no room"), "{text}");
    }
    #[tokio::test]
    async fn exhausted_capacity_budgets_keep_millisecond_precision() {
        use std::time::{Duration, Instant};

        for (ms, duration) in [(900, "900ms"), (3_600, "3.6s")] {
            let budget = Duration::from_millis(ms);
            let mut wait = CapacityWait::new(Some(budget));
            wait.started = Instant::now() - budget;
            let text = wait.hold("cairn:~/batches/5", "full").await.unwrap_err();
            assert!(text.contains(duration), "{text}");
            assert!(text.contains(&format!("timeout: {ms} ms")), "{text}");
        }
    }

    #[test]
    fn a_declared_budget_counts_from_when_the_batch_starts_waiting_for_room() {
        let mut placement = test_placement(false);
        placement.capacity_wait_budget = Some(std::time::Duration::from_secs(1));
        placement.ceiling_horizon_unix_ms =
            batch_ceiling_horizon_unix_ms(cairn_fleet::unix_time_ms());
        placement.template.wait_horizon_unix_ms = placement.ceiling_horizon_unix_ms;
        std::thread::sleep(std::time::Duration::from_millis(50));
        let before = cairn_fleet::unix_time_ms();
        let (wait, budget) = placement.begin_waiting_for_room();
        assert_eq!(budget, Some(WaitHorizon::DeclaredTimeout(1_000)));
        let after = cairn_fleet::unix_time_ms();
        let horizon = placement.template.wait_horizon_unix_ms;
        assert!(
            (before + 1_000..=after + 1_000).contains(&horizon),
            "horizon {horizon} not one second from [{before}, {after}]"
        );
        assert_eq!(wait.budget, Some(std::time::Duration::from_secs(1)));
        let home = HomeExecutor {
            executor_id: "local".into(),
        };
        let attempt = placement.attempt(Some(&home), true, BatchResidence::Home, PinBasis::Warmth);
        assert_eq!(attempt.wait_horizon_unix_ms, horizon);
    }
    #[test]
    fn no_horizon_derived_for_a_batch_reaches_past_its_ceiling() {
        use std::time::Duration;

        let now = 1_000;
        let ceiling = now + 500;
        assert_eq!(
            room_wait_horizon(now, Some(Duration::from_secs(60)), ceiling),
            (ceiling, None)
        );
        assert_eq!(room_wait_horizon(now, None, ceiling), (ceiling, None));
        assert_eq!(
            room_wait_horizon(now, Some(Duration::from_millis(3_600)), now + 60_000),
            (now + 3_600, Some(WaitHorizon::DeclaredTimeout(3_600)))
        );
    }
    #[test]
    fn short_timeouts_and_host_caps_are_visible_without_changing_the_envelope_verdict() {
        let shell_payload =
            payload(serde_json::json!({"commands":[{"command":"true","timeout":900}]}));
        let summary = timeout_summary(&shell_payload);
        let failure = RunFailure::NotExecuted("test failure".into()).envelope();
        let before = reply_envelope(failure.clone());
        let after = reply_envelope(append_timeout_summary(failure, &summary));
        assert_eq!(after.is_error(), before.is_error());
        assert_eq!(after.text, before.text);
        let (shown, _) = after.presented();
        assert!(shown.contains("0.9 s"));
        assert!(shown.contains("before it starts"));
        let marker = run_envelope(RUN_BATCH_SUSPENDED_MARKER.to_owned(), Vec::new());
        assert_eq!(append_timeout_summary(marker.clone(), &summary), marker);

        let capped = timeout_summary(&self::payload(
            serde_json::json!({"commands":[{"target":"cairn://models/embed","timeout":900_000}]}),
        ));
        assert!(capped.contains("2 min"));
        for unremarkable in [
            serde_json::json!({"commands":[{"command":"true"}]}),
            serde_json::json!({"commands":[{"command":"true","timeout":120_000}]}),
            serde_json::json!({"commands":[{"command":"true"},{"command":"true","timeout":900_000}]}),
        ] {
            assert_eq!(timeout_summary(&payload(unremarkable)), "");
        }
        let mixed = timeout_summary(&payload(
            serde_json::json!({"commands":[{"command":"true","timeout":900_000},{"command":"true","timeout":900}]}),
        ));
        assert!(mixed.starts_with("Item 2 timeout: 0.9 s."), "{mixed}");
        let skill = payload(serde_json::json!({"commands":[{
            "target":"cairn://p/cairn/skills/demo/scripts/check.sh","timeout":900
        }]}));
        let summary = timeout_summary(&skill);
        assert!(summary.contains("Batch queue wait limit: 0.9 s"));
        assert!(summary.contains("before it starts"));
    }

    #[test]
    fn expanded_calls_size_transport_for_unknown_input_but_bound_the_codex_answer() {
        use cairn_common::callback_contract::{stated_answer_bound_ms, LONGEST_RUN_ANSWER_BOUND};

        for sent in [
            serde_json::json!({"from":"cairn:~/batches/1"}),
            serde_json::json!({"commands":[{"target":"cairn:~/tools/build"}]}),
        ] {
            let mut request = McpCallbackRequest {
                tool: "run".into(),
                payload: sent,
                ..Default::default()
            };
            cairn_common::protocol::stamp_callback_origin(
                &mut request.payload,
                cairn_common::protocol::MODEL_FACING_ORIGIN,
            );
            request.answer_bound_ms = stated_answer_bound_ms(&request);
            assert_eq!(
                request.answer_bound_ms,
                Some(LONGEST_RUN_ANSWER_BOUND.as_millis() as u64)
            );
            for (timeout, seconds) in [
                (serde_json::Value::Null, 120),
                (serde_json::json!(900_000), 900),
            ] {
                let expanded =
                    serde_json::json!({"commands":[{"command":"true","timeout":timeout}]});
                let arrival = tokio::time::Instant::now();
                let deadlines = CallDeadlines::for_batch(arrival, &request, Some(&expanded));
                let work = std::time::Duration::from_secs(seconds);
                assert_eq!(deadlines.work - arrival, work);
                assert_eq!(
                    deadlines.answer - CANCEL_MARGIN - arrival,
                    work + answer_reserve() - CANCEL_MARGIN
                );
            }
            cairn_common::protocol::stamp_callback_origin(&mut request.payload, "sdk");
            let expanded = serde_json::json!({"commands":[{"command":"true"}]});
            for stated in [u64::MAX, 600_000] {
                request.answer_bound_ms = Some(stated);
                let arrival = tokio::time::Instant::now();
                let deadlines = CallDeadlines::for_batch(arrival, &request, Some(&expanded));
                assert_eq!(deadlines.work - arrival, RUN_GRACE_WINDOW);
                assert_eq!(
                    deadlines.answer - arrival,
                    std::time::Duration::from_millis(stated).min(LONGEST_RUN_ANSWER_BOUND),
                );
            }
        }
    }

    #[test]
    fn the_host_and_the_client_compute_the_same_declared_need() {
        for (raw, sequential) in [
            (
                serde_json::json!({"commands":[{"command":"bun test"}]}),
                false,
            ),
            (
                serde_json::json!({"commands":[
                    {"command":"a","timeout":1000},
                    {"command":"b"}
                ]}),
                false,
            ),
            (
                serde_json::json!({"commands":[
                    {"command":"a","timeout":1000},
                    {"command":"b","timeout":4000}
                ]}),
                false,
            ),
            (
                serde_json::json!({"sequential": true, "commands":[
                    {"command":"a","timeout":1000},
                    {"command":"b","timeout":4000}
                ]}),
                true,
            ),
            (
                serde_json::json!({"commands":[
                    {"target":"cairn://models/decide","timeout":600000},
                    {"code":"1","interpreter":"python","repl":"s","timeout":600000}
                ]}),
                false,
            ),
        ] {
            assert_eq!(
                cairn_common::run_contract::declared_need(
                    declared_items(&payload(raw.clone())),
                    sequential
                ),
                cairn_common::run_contract::declared_need_of_payload(&raw),
                "{raw}"
            );
        }
    }
    #[test]
    fn the_cell_request_budget_reflects_the_batch_not_a_fleet_default() {
        assert_eq!(
            batch_execution_budget_ms(&[shell(Some(3_000)), shell(Some(4_000))], true),
            7_000
        );
        assert_eq!(
            batch_execution_budget_ms(&[shell(Some(3_000)), shell(Some(4_000))], false),
            4_000
        );
        assert_eq!(
            batch_execution_budget_ms(&[shell(None)], false),
            RUN_BATCH_CEILING_MS
        );
        assert_eq!(
            batch_execution_budget_ms(&[shell(None), shell(None), shell(None)], true),
            RUN_BATCH_CEILING_MS
        );
    }
    #[test]
    fn the_batch_ceiling_fails_loudly_and_names_the_remedy() {
        assert!(RUN_BATCH_CEILING > RUN_GRACE_WINDOW);
        assert!(RUN_BATCH_CEILING < std::time::Duration::from_secs(6 * 24 * 60 * 60));
    }
    #[test]
    fn a_batch_correlates_with_its_call_across_encodings() {
        let model_emitted = serde_json::json!({
            "commands": [{ "command": "bun run test:rust", "description": "the suite" }],
            "commit_msg": "land it"
        });
        let re_serialized = serde_json::json!({
            "commands": [{
                "command": "bun run test:rust",
                "description": "the suite",
                "timeout": null,
                "target": null,
                "payload": null,
                "code": null,
                "background": null,
                "interpreter": null,
                "repl": null,
                "waitFor": null
            }],
            "sequential": null,
            "stop_on_error": null,
            "commit_msg": "land it",
            "branch": null
        });
        let expected = batch_identity(&re_serialized).expect("the callback payload is a batch");
        for name in ["run", "mcp__cairn__run"] {
            for summary in [None, Some("Run the suite")] {
                let mut input = model_emitted.clone();
                if let Some(summary) = summary {
                    input["toolSummary"] = serde_json::json!(summary);
                }
                let event = serde_json::json!({"toolUses":[{
                    "id":"provider-run-id", "name":name, "input":input
                }]})
                .to_string();
                assert_eq!(
                    cairn_core::internal::runs::tool_use_correlation::claim_from_events(
                        &[event],
                        &std::collections::HashSet::new(),
                        |name, input| is_this_batchs_call(name, input, &expected),
                    ),
                    Claim::One("provider-run-id".into()),
                    "{name} carrying this batch must correlate whatever the encoding"
                );
            }
        }
    }
    #[test]
    fn a_different_batch_in_the_same_turn_is_not_this_call() {
        let expected = batch_identity(&serde_json::json!({
            "commands": [{ "command": "bun run test:rust" }]
        }))
        .expect("the callback payload is a batch");
        for (label, other) in [
            (
                "a different command",
                serde_json::json!({ "commands": [{ "command": "bun run check:rust" }] }),
            ),
            (
                "the same command under a different batch option",
                serde_json::json!({
                    "commands": [{ "command": "bun run test:rust" }],
                    "branch": "main"
                }),
            ),
            (
                "not a batch at all",
                serde_json::json!({ "paths": ["file:x"] }),
            ),
        ] {
            assert!(
                !is_this_batchs_call("run", &other, &expected),
                "{label} must not correlate"
            );
        }
        assert!(
            !is_this_batchs_call(
                "read",
                &serde_json::json!({ "commands": [{ "command": "bun run test:rust" }] }),
                &expected
            ),
            "only a run call can be a run batch's origin"
        );
    }
    #[test]
    fn the_grace_override_moves_only_the_call_shape() {
        assert_eq!(run_grace_window(), RUN_GRACE_WINDOW);
        std::env::set_var("CAIRN_RUN_GRACE_MS", "25");
        assert_eq!(run_grace_window(), std::time::Duration::from_millis(25));
        std::env::set_var("CAIRN_RUN_GRACE_MS", "not-a-number");
        assert_eq!(run_grace_window(), RUN_GRACE_WINDOW);
        std::env::remove_var("CAIRN_RUN_GRACE_MS");
    }
    #[test]
    fn described_recognized_check_keeps_display_and_executable_classification_separate() {
        let resolved = vec![(
            "Run Rust suite".to_string(),
            Ok(RunSpec::Shell {
                admission: None,
                command: "cargo test --workspace".to_string(),
                args: Vec::new(),
                timeout: None,
            }),
        )];

        let (command, command_class) = build_slot_command_parts(&resolved);

        assert_eq!(command, "Run Rust suite");
        assert_eq!(command_class, CellCommandClass::CargoTest);
    }

    #[test]
    fn a_stated_class_that_does_not_raise_is_taken_off_and_named() {
        let mut payload = serde_json::json!({"commands": [
            {"command": "cargo test -p x", "admission": {"class": "cargoCheck"}},
            {"command": "cargo test -p x", "admission": {"class": "cargoTest", "exclusive": true}},
            {"command": "cargo check", "admission": {"class": "cargoTest"}},
            {"code": "x", "interpreter": "python", "admission": {"class": "vitest"}}
        ]});
        let mut adjustments = Vec::new();
        drop_classes_that_do_not_raise(&mut payload, &mut adjustments);
        let items = payload["commands"].as_array().unwrap();
        assert!(items[0].get("admission").is_none(), "{payload}");
        assert_eq!(
            items[1]["admission"],
            serde_json::json!({"exclusive": true})
        );
        assert_eq!(
            items[2]["admission"],
            serde_json::json!({"class": "cargoTest"})
        );
        assert_eq!(
            items[3]["admission"],
            serde_json::json!({"class": "vitest"})
        );
        let lines: Vec<String> = adjustments.iter().map(ToString::to_string).collect();
        assert_eq!(lines.len(), 2, "{lines:?}");
        assert!(
            lines[0].contains("commands[0].admission.class")
                && lines[0].contains("the command classifies as cargoTest"),
            "{lines:?}"
        );

        let call = |class: &str, items: serde_json::Value| {
            let mut payload = serde_json::json!({"commands": items, "admission": {"class": class}});
            let mut adjustments = Vec::new();
            drop_classes_that_do_not_raise(&mut payload, &mut adjustments);
            (payload, adjustments)
        };
        let (payload, lines) = call(
            "cargoCheck",
            serde_json::json!([{"command": "true"}, {"command": "cargo test -p x"}]),
        );
        assert!(payload.get("admission").is_none(), "{payload}");
        assert!(
            lines[0].to_string().contains("`admission.class`")
                && lines[0]
                    .to_string()
                    .contains("commands classify as cargoTest"),
            "{lines:?}"
        );
        let (payload, lines) = call(
            "releaseBuild",
            serde_json::json!([{"command": "cargo test -p x"}]),
        );
        assert_eq!(payload["admission"]["class"], "releaseBuild");
        assert!(lines.is_empty(), "{lines:?}");
        let (payload, lines) = call(
            "vitest",
            serde_json::json!([{"code": "x", "interpreter": "python"}]),
        );
        assert_eq!(payload["admission"]["class"], "vitest");
        assert!(lines.is_empty(), "{lines:?}");
    }

    async fn stated_through_resolution(
        orch: &cairn_core::internal::orchestrator::Orchestrator,
        raw: serde_json::Value,
    ) -> (
        Option<cairn_common::executor_protocol::StatedAdmission>,
        Vec<Option<cairn_common::executor_protocol::StatedAdmission>>,
    ) {
        let (mut normalized, mut adjustments) =
            cairn_common::run_grammar::normalize_run_input(&raw).unwrap();
        drop_classes_that_do_not_raise(&mut normalized, &mut adjustments);
        let payload: RunPayload = serde_json::from_value(normalized.clone()).unwrap();
        let request = McpCallbackRequest {
            callback_id: None,
            answer_bound_ms: None,
            thread_id: None,
            cwd: std::env::temp_dir().to_string_lossy().into_owned(),
            run_id: None,
            tool: "run".to_string(),
            tool_use_id: None,
            payload: normalized,
            origin: None,
        };
        let resolved = resolve_batch_items(orch, &request, None, &payload).await;
        let items = resolved
            .iter()
            .map(|(_, spec)| match spec {
                Ok(RunSpec::Shell { admission, .. } | RunSpec::Script { admission, .. }) => {
                    *admission
                }
                _ => None,
            })
            .collect();
        (
            batch_statement(&resolved, payload.sequential.unwrap_or(false)),
            items,
        )
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_call_level_floor_is_the_batch_floor_after_resolution() {
        const GIB: u64 = 1 << 30;
        let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
        let floor = |(stated, _): &(
            Option<cairn_common::executor_protocol::StatedAdmission>,
            Vec<Option<cairn_common::executor_protocol::StatedAdmission>>,
        )| stated.and_then(|stated| stated.memory_bytes);
        let items = |gib: [&str; 2]| {
            serde_json::json!([
                {"command": "true", "admission": {"memory": gib[0]}},
                {"command": "echo b", "admission": {"memory": gib[1]}}
            ])
        };

        let call_only = stated_through_resolution(
            &orch,
            serde_json::json!({
                "commands": [{"command": "true"}, {"command": "echo b"}],
                "admission": {"memory": "8GiB", "exclusive": true}
            }),
        )
        .await;
        assert_eq!(floor(&call_only), Some(8 * GIB));
        assert!(call_only.0.unwrap().exclusive);
        assert_eq!(
            call_only.1[0].and_then(|item| item.memory_bytes),
            Some(8 * GIB)
        );
        assert_eq!(call_only.1[1], None, "it travels on the first item alone");

        let item_only = stated_through_resolution(
            &orch,
            serde_json::json!({"commands": items(["2GiB", "3GiB"])}),
        )
        .await;
        assert_eq!(floor(&item_only), Some(5 * GIB), "parallel item floors sum");

        for (call, expected) in [("4GiB", 5), ("8GiB", 8)] {
            let mixed = stated_through_resolution(
                &orch,
                serde_json::json!({
                    "commands": items(["2GiB", "3GiB"]),
                    "admission": {"memory": call}
                }),
            )
            .await;
            assert_eq!(floor(&mixed), Some(expected * GIB), "call {call}");
        }

        let sequential = stated_through_resolution(
            &orch,
            serde_json::json!({
                "commands": items(["2GiB", "3GiB"]),
                "admission": {"memory": "4GiB"},
                "sequential": true
            }),
        )
        .await;
        assert_eq!(floor(&sequential), Some(4 * GIB));
    }

    #[test]
    fn a_batch_class_is_raised_by_a_stated_class_and_never_read_from_code() {
        use cairn_common::executor_protocol::StatedAdmission;
        let script =
            |program: &str, args: &[&str], stdin: Option<&str>, class: Option<CellCommandClass>| {
                Ok(RunSpec::Script {
                    program: program.into(),
                    args: args.iter().map(|arg| arg.to_string()).collect(),
                    timeout: None,
                    stdin: stdin.map(str::to_string),
                    admission: class.map(|class| StatedAdmission {
                        class: Some(class),
                        ..StatedAdmission::default()
                    }),
                })
            };
        let shell = |command: &str, class: Option<CellCommandClass>| {
            Ok(RunSpec::Shell {
                command: command.into(),
                timeout: None,
                args: Vec::new(),
                admission: class.map(|class| StatedAdmission {
                    class: Some(class),
                    ..StatedAdmission::default()
                }),
            })
        };
        let class = |items: Vec<Result<RunSpec, String>>| {
            let resolved: Vec<_> = items
                .into_iter()
                .map(|spec| ("item".to_string(), spec))
                .collect();
            build_slot_command_parts(&resolved).1
        };
        let body = "subprocess.run(['cargo', 'build', '--release', '-j4'])";
        assert_eq!(
            class(vec![script("uv", &["run", "-"], Some(body), None)]),
            CellCommandClass::Other
        );
        assert_eq!(
            class(vec![script(
                "uv",
                &["run", "-"],
                Some(body),
                Some(CellCommandClass::ReleaseBuild)
            )]),
            CellCommandClass::ReleaseBuild
        );
        for (program, flag) in [("python3", "-c"), ("bun", "-e")] {
            assert_eq!(
                class(vec![script(program, &[flag, "# cargo test"], None, None)]),
                CellCommandClass::Other,
                "{program}"
            );
        }
        assert_eq!(
            class(vec![shell(
                "cargo test",
                Some(CellCommandClass::CargoCheck)
            )]),
            CellCommandClass::CargoTest
        );
        assert_eq!(
            class(vec![
                shell("cargo check", None),
                script(
                    "uv",
                    &["run", "-"],
                    Some(body),
                    Some(CellCommandClass::Vitest)
                ),
            ]),
            CellCommandClass::CargoCheck
        );
        assert_eq!(
            class(vec![
                shell("bunx vitest", None),
                script(
                    "uv",
                    &["run", "-"],
                    Some(body),
                    Some(CellCommandClass::CargoClippy)
                ),
            ]),
            CellCommandClass::CargoClippy
        );
    }
}

#[cfg(test)]
mod decide_door_tests {
    use super::resolve::resolve_run_item;
    use super::types::{RunItem, RunSpec};
    use cairn_core::credentials::CustomProtocol;
    use cairn_core::internal::callback::types::McpCallbackRequest;
    use cairn_core::internal::orchestrator::decide::DecideOutcome;
    use cairn_core::internal::orchestrator::decide_fixtures::{
        choosing_b, with_logprobs, workspace_with_server,
    };
    use serde_json::{json, Value};

    fn request(payload: Value) -> McpCallbackRequest {
        McpCallbackRequest {
            callback_id: None,
            answer_bound_ms: None,
            thread_id: None,
            cwd: std::env::temp_dir().to_string_lossy().into_owned(),
            run_id: None,
            tool: "run".to_string(),
            tool_use_id: None,
            payload,
            origin: None,
        }
    }

    fn decide_item(timeout: Option<u32>) -> Value {
        json!({
            "target": "cairn://models/decide",
            "payload": {"args_json": {
                "model": "qwen3",
                "input": "The checkout page times out for every customer.",
                "questions": [{"name": "scale", "type": "choice", "instructions": "How large is this issue?",
                               "options": [{"value": "small"}, {"value": "large"}]}]
            }},
            "timeout": timeout,
        })
    }

    async fn run(
        orch: &cairn_core::internal::orchestrator::Orchestrator,
        commands: Value,
    ) -> String {
        let envelope = super::handle_run(orch, &request(json!({ "commands": commands }))).await;
        serde_json::from_str::<Value>(&envelope)
            .ok()
            .and_then(|value| value["text"].as_str().map(str::to_string))
            .unwrap_or(envelope)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn normalized_keys_are_reported_once_even_when_parsing_fails() {
        let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
        let envelope = super::handle_run(
            &orch,
            &request(json!({"commands": [{"command": 9, "timout": 5}]})),
        )
        .await;
        let value: Value = serde_json::from_str(&envelope).expect("a run envelope");
        assert_eq!(value["invalid_input"], json!(true), "{envelope}");
        let text = value["text"].as_str().unwrap();
        assert!(
            text.matches("Adjusted:").count() == 1 && text.contains("commands[0].timout"),
            "{text}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn every_run_target_resolves_to_its_own_spec() {
        let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
        for target in cairn_common::contract::RUN_TARGETS {
            let sample = cairn_uri::samples::every_resource_variant()
                .into_iter()
                .find(|sample| sample.resource.kind() == target.kind)
                .expect("every run target has a URI");
            let item: RunItem = serde_json::from_value(json!({
                "target": sample.resource.to_uri(),
                "payload": {"args_json": {}},
                "timeout": 5000,
            }))
            .unwrap();
            let (_, spec) = resolve_run_item(&orch, &request(json!({})), None, &item).await;
            match spec {
                Ok(RunSpec::ModelDoor {
                    door,
                    args,
                    timeout,
                }) => {
                    assert_eq!(door.uri(), sample.resource.to_uri());
                    assert_eq!(args, json!({}));
                    assert_eq!(timeout, Some(5000));
                }
                Ok(_) => panic!("{:?} resolved to another spec", target.kind),
                Err(error) => panic!("{:?} did not resolve: {error}", target.kind),
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_decide_item_returns_the_decision_and_stays_out_of_tree_bound_batches() {
        let (orch, server, key) = workspace_with_server(
            CustomProtocol::OpenAiChatCompletions,
            None,
            "qwen3",
            vec![with_logprobs(), choosing_b()],
        )
        .await;

        let text = run(&orch, json!([decide_item(None)])).await;
        let outcome: DecideOutcome = serde_json::from_str(&text)
            .unwrap_or_else(|error| panic!("the item body is a decision ({error}):\n{text}"));
        assert_eq!(outcome.offer.provider, key);
        assert_eq!(outcome.decision.answers[0].pick(), Some("large"));
        assert_eq!(server.calls(), 2);

        run(&orch, json!([decide_item(None), {"command": "true"}])).await;
        assert_eq!(server.calls(), 2, "a refused batch asks nothing");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_embed_item_returns_its_vectors_in_the_text_and_the_envelope_data() {
        use cairn_core::internal::orchestrator::embed::testing::{hub_reply, workspace_with_hub};
        use cairn_core::internal::orchestrator::embed::EmbedOutcome;
        let (orch, _, key) = workspace_with_hub(vec![hub_reply(2)]).await;
        let envelope = super::handle_run(
            &orch,
            &request(json!({"commands": [{
                "target": "cairn://models/embed",
                "payload": {"args_json": {"model": "qwen/qwen3-embedding-4b", "input": ["a", "b"], "purpose": "query"}}
            }]})),
        )
        .await;
        let envelope: cairn_common::read::RunBatchEnvelope =
            serde_json::from_str(&envelope).unwrap();
        let data = envelope.data.expect("the envelope carries the item's data");
        let outcome: EmbedOutcome = serde_json::from_value(data[0].clone()).unwrap();
        assert_eq!(outcome.provider, key);
        assert_eq!((outcome.vectors.len(), outcome.dims), (2, 4));
        let text: EmbedOutcome = serde_json::from_str(&envelope.text).unwrap_or_else(|error| {
            panic!("a small reply is its own text ({error}): {}", envelope.text)
        });
        assert_eq!(text, outcome);

        let envelope = super::handle_run(
            &orch,
            &request(json!({"commands": [{"target": "cairn://models/embed",
                "payload": {"args_json": {"model": "big", "input": ["a"]}}}]})),
        )
        .await;
        let envelope: cairn_common::read::RunBatchEnvelope =
            serde_json::from_str(&envelope).unwrap();
        assert_eq!(envelope.data, None);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_embed_reply_past_the_run_result_cap_arrives_whole_in_the_text() {
        use cairn_core::internal::orchestrator::embed::testing::workspace_with_hub_of;
        use cairn_core::internal::orchestrator::embed::EmbedOutcome;
        let vector = |seed: usize| -> Vec<f32> {
            (0..1536)
                .map(|i| ((seed * 1536 + i) as f32 * 0.618_034).sin() * 0.087_654_32)
                .collect()
        };
        let data: Vec<Value> = (0..3)
            .map(|index| json!({"index": index, "embedding": vector(index)}))
            .collect();
        let (orch, _, _) = workspace_with_hub_of(
            1536,
            vec![
                json!({"model": "qwen3-embedding-4b", "data": data, "usage": {"prompt_tokens": 3}}),
            ],
        )
        .await;
        let envelope = super::handle_run(
            &orch,
            &request(json!({"commands": [{
                "target": "cairn://models/embed",
                "payload": {"args_json": {"model": "qwen/qwen3-embedding-4b", "input": ["one", "two", "three"]}}
            }]})),
        )
        .await;
        let envelope: cairn_common::read::RunBatchEnvelope =
            serde_json::from_str(&envelope).unwrap();
        assert!(
            envelope.text.len() > cairn_common::delivery::SMALLEST_DECLARED_DELIVERY_BYTES,
            "the reply is past the cap: {}",
            envelope.text.len()
        );
        let text: EmbedOutcome = serde_json::from_str(&envelope.text)
            .unwrap_or_else(|error| panic!("the text is the whole reply ({error})"));
        assert_eq!(text.dims, 1536);
        assert_eq!(text.vectors, (0..3).map(vector).collect::<Vec<_>>());
        let data: EmbedOutcome = serde_json::from_value(envelope.data.unwrap()[0].clone()).unwrap();
        assert_eq!(text, data);
    }
}

// WHY: `cairn-resources` tests import these fixtures through cairn-mcp's `test-utils` feature.
#[cfg(any(test, feature = "test-utils"))]
pub mod host_batch_testing {

    use super::types::RunSpec;
    use super::*;
    use cairn_core::internal::runs::batches::testing::carried_by_codex;
    use serde_json::json;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    pub async fn run_parkable_item(
        orch: &Orchestrator,
        header: &str,
        spec: RunSpec,
        grace: Duration,
    ) -> String {
        let (settlement, batch) = batch_of(orch, (header.to_string(), spec), true).await;
        run_suspendable_host_batch(orch, settlement, batch, grace).await
    }

    pub fn machine_service_spec(
        server: &str,
        tool: &str,
        timeout: Option<u32>,
        key: cairn_config::fleet::MachineServiceKey,
        machine: &str,
    ) -> RunSpec {
        RunSpec::McpCall(Box::new(super::types::McpCallSpec {
            server: server.into(),
            tool: tool.into(),
            args: json!({}),
            timeout,
            background: None,
            route: super::types::McpRoute::MachineService {
                key,
                machine: Some(machine.into()),
            },
        }))
    }

    pub async fn wait_row(orch: &Orchestrator) -> (String, String) {
        orch.db
            .local
            .query_one(
                "SELECT state, condition_json FROM agent_waits WHERE run_id='run-1'",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap()
    }

    pub async fn batch_of(
        orch: &Orchestrator,
        (header, spec): (String, RunSpec),
        parkable: bool,
    ) -> (RunBatchSettlement, HostBatch) {
        let mut payload = json!({"commands": [{"target": "cairn://responses/slow"}]});
        if parkable {
            cairn_common::protocol::stamp_callback_origin(
                &mut payload,
                cairn_common::protocol::MODEL_FACING_ORIGIN,
            );
        } else {
            carried_by_codex(orch).await;
        }
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: std::env::temp_dir().to_string_lossy().into_owned(),
            run_id: Some("run-1".into()),
            tool: "run".into(),
            tool_use_id: parkable.then(|| "tool-1".to_string()),
            payload,
            origin: None,
            callback_id: None,
        };
        let context = cairn_core_base::run_context::lookup_run_by_id(&orch.db.local, "run-1")
            .await
            .unwrap();
        let settlement = RunBatchSettlement {
            compile_coordinates: None,
            compile_attempt: None,
            cited: None,
            request: request.clone(),
            run_context: Some(context.clone()),
            commit_msg: None,
            verdict_only: true,
            revision_label: None,
            logical_resolution: None,
            snapshot_attribution: Default::default(),
            store_lock: None,
            routed_request: None,
            cwd: request.cwd.clone(),
            tool_use_id: "tool-1".into(),
            cd_advisory: String::new(),
            interpreter_tip: None,
            vcs: None,
            status_before: None,
            marker_escape: None,
            node_scratch: None,
            scratch_affinity: None,
            node_default: None,
            default_clear_notice: None,
            machine_notes: Vec::new(),
            prior_publication: None,
            item_count: 0,
        };
        let batch = HostBatch {
            sent_payload: request.payload.clone(),
            request: request.clone(),
            cwd: request.cwd.clone(),
            tool_use_id: "tool-1".into(),
            run_context: Some(context),
            resolved: vec![(header, Ok(spec))],
            sequential: false,
            stop_on_error: true,
        };
        (settlement, batch)
    }

    #[derive(Clone)]
    pub enum FirstAnswer {
        Complete,
        Text(String),
        Result(cairn_core::internal::gateway::McpToolCallResult),
        InputRequired {
            input_requests: serde_json::Value,
            request_state: Option<String>,
        },
    }

    pub const TOOL_FINISHED: &str = "the tool finished with its input";

    pub const TASK_FINISHED: &str = "the task finished its work";

    pub fn slow_tool_progress() -> String {
        format!("thinking\u{7}\n hard\u{202E} {}", "x".repeat(300))
    }

    pub struct SlowTool {
        pub delay: Duration,
        pub scripts: std::collections::HashMap<String, (Duration, FirstAnswer)>,
        pub sent: Mutex<Option<Option<u32>>>,
        pub asked_progress: std::sync::atomic::AtomicBool,
        pub abandoned: Arc<std::sync::atomic::AtomicBool>,
        pub rounds: Mutex<Vec<(serde_json::Value, Option<String>)>>,
        pub polls: Mutex<Vec<String>>,
    }

    pub struct MarkAbandoned(Arc<std::sync::atomic::AtomicBool>, bool);

    impl Drop for MarkAbandoned {
        fn drop(&mut self) {
            if !self.1 {
                self.0.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }
    }

    #[async_trait::async_trait]
    impl cairn_core::internal::gateway::McpGateway for SlowTool {
        async fn list_tools(
            &self,
            _: &str,
            _: &str,
            _: &cairn_core::internal::security::BrokeredMcpConfig,
        ) -> Result<cairn_core::internal::gateway::McpToolCatalog, String> {
            Ok(Default::default())
        }
        async fn list_resources(
            &self,
            _: &str,
            _: &str,
            _: &cairn_core::internal::security::BrokeredMcpConfig,
        ) -> Result<Vec<cairn_core::internal::gateway::McpResourceDef>, String> {
            Ok(Vec::new())
        }
        async fn read_resource(
            &self,
            _: &str,
            _: &str,
            _: &cairn_core::internal::security::BrokeredMcpConfig,
            _: &str,
        ) -> Result<String, String> {
            Ok(String::new())
        }
        async fn call_tool_once(
            &self,
            _: &str,
            _: &str,
            _: &cairn_core::internal::security::BrokeredMcpConfig,
            tool: &str,
            _: serde_json::Value,
            input_responses: Option<serde_json::Value>,
            request_state: Option<String>,
            timeout_ms: Option<u32>,
            _: Option<&str>,
            progress: Option<cairn_core::internal::gateway::McpProgressSink>,
        ) -> Result<cairn_core::internal::gateway::McpCallOutcome, String> {
            use cairn_core::internal::gateway::{McpCallOutcome, McpProgress, McpToolCallResult};
            if let Some(input) = input_responses {
                self.rounds.lock().unwrap().push((input, request_state));
                return Ok(McpCallOutcome::Complete(McpToolCallResult::from_text(
                    TOOL_FINISHED,
                )));
            }
            *self.sent.lock().unwrap() = Some(timeout_ms);
            if let Some(progress) = progress {
                self.asked_progress
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                progress(McpProgress::from_server(1.0, Some(5.0), Some("starting")));
                progress(McpProgress::from_server(
                    2.0,
                    Some(5.0),
                    Some(&slow_tool_progress()),
                ));
            }
            let (delay, first) = self
                .scripts
                .get(tool)
                .cloned()
                .unwrap_or((self.delay, FirstAnswer::Complete));
            let mut pending = MarkAbandoned(self.abandoned.clone(), false);
            tokio::time::sleep(delay).await;
            pending.1 = true;
            Ok(match first {
                FirstAnswer::Complete => {
                    McpCallOutcome::Complete(McpToolCallResult::from_text("the tool answered"))
                }
                FirstAnswer::Text(text) => {
                    McpCallOutcome::Complete(McpToolCallResult::from_text(&text))
                }
                FirstAnswer::Result(result) => McpCallOutcome::Complete(result),
                FirstAnswer::InputRequired {
                    input_requests,
                    request_state,
                } => McpCallOutcome::InputRequired {
                    input_requests,
                    request_state,
                },
            })
        }
        async fn get_task(
            &self,
            _: &str,
            _: &str,
            _: &cairn_core::internal::security::BrokeredMcpConfig,
            task_id: &str,
        ) -> Result<cairn_core::internal::gateway::McpTaskOutcome, String> {
            self.polls.lock().unwrap().push(task_id.to_string());
            Ok(cairn_core::internal::gateway::McpTaskOutcome::Complete(
                cairn_core::internal::gateway::McpToolCallResult::from_text(TASK_FINISHED),
            ))
        }
        async fn close_session(&self, _: &str) {}
    }

    pub fn scripted_tool<'a>(
        orch: &Orchestrator,
        delay: Duration,
        scripts: impl IntoIterator<Item = (&'a str, Duration, FirstAnswer)>,
    ) -> Arc<SlowTool> {
        let tool = Arc::new(SlowTool {
            delay,
            scripts: scripts
                .into_iter()
                .map(|(name, delay, first)| (name.to_string(), (delay, first)))
                .collect(),
            sent: Mutex::new(None),
            asked_progress: std::sync::atomic::AtomicBool::new(false),
            abandoned: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            rounds: Mutex::new(Vec::new()),
            polls: Mutex::new(Vec::new()),
        });
        assert!(orch.set_mcp_gateway(tool.clone()).is_ok());
        tool
    }

    pub fn mcp_item_named(tool: &str, timeout: Option<u32>) -> (String, RunSpec) {
        (
            format!("cairn://mcp/fake/{tool}"),
            RunSpec::McpCall(Box::new(super::types::McpCallSpec {
                server: "fake".into(),
                tool: tool.into(),
                args: json!({}),
                timeout,
                background: None,
                route: super::types::McpRoute::Gateway {
                    credential_key: "fake".into(),
                    config: Box::new(serde_json::from_value(json!({})).unwrap()),
                },
            })),
        )
    }

    pub const REMINDER: &str = "\n\n<system-reminder>\nnote\n</system-reminder>";

    pub async fn delivered(
        result: cairn_core::internal::gateway::McpToolCallResult,
        beside_text: bool,
    ) -> (
        cairn_common::read::RunBatchEnvelope,
        cairn_common::read::AnchoredText,
    ) {
        let orch = cairn_core::internal::runs::batches::testing::env().await;
        scripted_tool(
            &orch,
            Duration::ZERO,
            [
                ("look", Duration::ZERO, FirstAnswer::Result(result)),
                ("after", Duration::ZERO, FirstAnswer::Text("after".into())),
            ],
        );
        let (mut settlement, mut batch) =
            batch_of(&orch, mcp_item_named("look", None), false).await;
        if beside_text {
            let (header, spec) = mcp_item_named("after", None);
            batch.resolved.push((header, Ok(spec)));
        }
        for payload in [&mut settlement.request.payload, &mut batch.request.payload] {
            cairn_common::protocol::stamp_callback_origin(
                payload,
                cairn_common::protocol::MODEL_FACING_ORIGIN,
            );
        }
        let envelope =
            run_suspendable_host_batch(&orch, settlement, batch, Duration::from_secs(5)).await;
        let envelope: cairn_common::read::RunBatchEnvelope =
            serde_json::from_str(&envelope).unwrap();
        let mut edge =
            cairn_common::read::AnchoredText::new(envelope.text.clone(), envelope.images.clone());
        edge.push_str(REMINDER);
        (envelope, edge)
    }

    pub async fn eventually<T, F, Fut>(limit: Duration, mut found: F) -> Option<T>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Option<T>>,
    {
        let deadline = Instant::now() + limit;
        loop {
            if let Some(value) = found().await {
                return Some(value);
            }
            if Instant::now() >= deadline {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    pub async fn tool_result_containing(orch: &Orchestrator, needle: &str) -> Option<String> {
        let needle = format!("%{needle}%");
        orch.db
            .local
            .query_text(
                "SELECT data FROM events WHERE event_type='tool_result' AND data LIKE ?1 LIMIT 1",
                (needle,),
            )
            .await
            .ok()
            .flatten()
    }

    pub fn ms(millis: u64) -> Duration {
        Duration::from_millis(millis)
    }

    pub fn call_request(mut payload: serde_json::Value) -> McpCallbackRequest {
        use cairn_common::protocol::{stamp_callback_origin, MODEL_FACING_ORIGIN};
        stamp_callback_origin(&mut payload, MODEL_FACING_ORIGIN);
        McpCallbackRequest {
            callback_id: None,
            answer_bound_ms: None,
            thread_id: None,
            cwd: std::env::temp_dir().to_string_lossy().into_owned(),
            run_id: Some("run-1".into()),
            tool: "run".into(),
            tool_use_id: Some("tool-1".into()),
            payload,
            origin: None,
        }
    }

    pub fn declared_payload() -> serde_json::Value {
        json!({"commands": [{"command": "cargo test", "timeout": 600_000}]})
    }

    pub fn batch_answer(text: &str) -> BatchAnswer {
        BatchAnswer::from_envelope(run_envelope(text.to_string(), Vec::new()))
    }

    pub async fn count(orch: &Orchestrator, sql: &str) -> i64 {
        orch.db
            .local
            .query_one(sql, (), |row| row.i64(0))
            .await
            .unwrap()
    }

    pub async fn successor_turns(orch: &Orchestrator) -> i64 {
        count(orch, "SELECT COUNT(*) FROM turns WHERE id <> 'pred-turn'").await
    }

    pub fn envelope_text(envelope: &str) -> String {
        serde_json::from_str::<cairn_common::read::RunBatchEnvelope>(envelope)
            .map(|parsed| parsed.text)
            .unwrap_or_else(|_| envelope.to_string())
    }

    pub async fn detached_state(orch: &Orchestrator, request_id: &str) -> Option<String> {
        orch.db
            .local
            .query_text(
                "SELECT state FROM run_batch_detached WHERE request_id=?1",
                (request_id.to_string(),),
            )
            .await
            .ok()
            .flatten()
    }

    pub async fn run_batch_notices(orch: &Orchestrator) -> i64 {
        count(
            orch,
            "SELECT COUNT(*) FROM suppressed_wakes WHERE job_id='job-1' AND source_kind='run_batch'",
        )
        .await
    }

    pub async fn deliver_and_expect_one_notice(
        orch: &Orchestrator,
        request_id: &str,
        tx: tokio::sync::oneshot::Sender<BatchAnswer>,
        output: &str,
    ) {
        let open = detached_state(orch, request_id).await;
        assert!(
            matches!(open.as_deref(), Some("parked" | "running")),
            "{open:?}"
        );
        let _ = tx.send(batch_answer(output));
        eventually(Duration::from_secs(10), || async {
            (detached_state(orch, request_id).await.as_deref() == Some("settled")).then_some(())
        })
        .await
        .expect("the detached batch settles with its result");
        let stored = orch
            .db
            .local
            .query_text(
                "SELECT output FROM run_batch_detached WHERE request_id=?1",
                (request_id.to_string(),),
            )
            .await
            .unwrap()
            .unwrap();
        assert!(stored.contains(output), "{stored}");
        eventually(Duration::from_secs(5), || async {
            (run_batch_notices(orch).await == 1).then_some(())
        })
        .await
        .expect("one notice reaches the job");
        tokio::time::sleep(ms(300)).await;
        assert_eq!(run_batch_notices(orch).await, 1, "delivered exactly once");
    }

    pub async fn detached_row(
        orch: &Orchestrator,
        request_id: &str,
    ) -> (String, i64, Option<String>) {
        orch.db
            .local
            .query_one(
                "SELECT state, holds_branch, waiting_on FROM run_batch_detached WHERE request_id=?1",
                (request_id.to_string(),),
                |r| Ok((r.text(0)?, r.i64(1)?, r.opt_text(2)?)),
            )
            .await
            .unwrap()
    }

    pub fn simulated_routed_batch(
        control: std::sync::Arc<BatchControl>,
        tx: tokio::sync::oneshot::Sender<BatchAnswer>,
        mut finish: tokio::sync::oneshot::Receiver<String>,
    ) -> tokio::task::JoinHandle<()> {
        let live = detached::LiveBatch::claim(&control);
        cairn_common::task::spawn(async move {
            let _live = live;
            let text = loop {
                if control.stop_placement.is_stopped() {
                    break failure_without_result(
                        "r",
                        &CellOutcome::Cancelled {
                            request_id: control.request_id.clone(),
                            attempt_id: String::new(),
                        },
                        None,
                        control.commits,
                        routed_cancel_detail(&control, false),
                    )
                    .expect("a cancelled outcome is a failure")
                    .text();
                }
                match finish.try_recv() {
                    Ok(text) => break text,
                    Err(_) => tokio::time::sleep(ms(20)).await,
                }
            };
            assert!(control.begin_settling(), "nothing abandoned the batch");
            control.set_verdict(detached::verdict_from_text(&text));
            let _ = tx.send(batch_answer(&text));
        })
    }

    pub async fn park_simulated_batch(
        orch: &Orchestrator,
        tool: &str,
        control: &std::sync::Arc<BatchControl>,
    ) -> tokio::sync::oneshot::Sender<String> {
        let request = McpCallbackRequest {
            tool_use_id: Some(tool.into()),
            ..call_request(
                json!({"commands": [{"command": "cargo nextest run"}], "commit_msg": "verify"}),
            )
        };
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(100),
            ms(300),
            ms(4_000),
            None,
        );
        let (tx, rx) = tokio::sync::oneshot::channel();
        let (finish_tx, finish_rx) = tokio::sync::oneshot::channel();
        simulated_routed_batch(control.clone(), tx, finish_rx);
        let text = answer_call(orch, &request, deadlines, control.clone(), rx).await;
        assert!(text.contains(RUN_BATCH_SUSPENDED_MARKER), "{text}");
        finish_tx
    }

    pub const BUILDER: &str = "cairn://p/prj/1/1/builder";
}

#[cfg(test)]
pub(crate) mod host_batch_tests {
    pub use super::host_batch_testing::*;
    use super::tests::{named, shell, test_placement};
    use super::types::RunSpec;
    use super::*;
    use cairn_core::internal::runs::batches::testing::{carried_by_codex, env, env_capturing};

    use cairn_core::internal::runs::durable_suspend;

    use serde_json::json;
    use std::sync::Arc;
    use std::time::{Duration, Instant};
    fn slow_tool_progress_line() -> String {
        let shown: String = format!("thinking hard {}", "x".repeat(300))
            .chars()
            .take(200)
            .collect();
        format!("{shown}\u{2026} (2/5)")
    }
    fn slow_tool(
        orch: &Orchestrator,
        delay: Duration,
    ) -> (
        Arc<std::sync::atomic::AtomicBool>,
        impl Fn() -> Option<Option<u32>>,
    ) {
        let tool = scripted_tool(orch, delay, []);
        (tool.abandoned.clone(), move || *tool.sent.lock().unwrap())
    }
    fn mcp_item(timeout: Option<u32>) -> (String, RunSpec) {
        mcp_item_named("slow", timeout)
    }
    fn was(abandoned: &std::sync::atomic::AtomicBool) -> bool {
        abandoned.load(std::sync::atomic::Ordering::SeqCst)
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn an_mcp_item_result_past_45k_reaches_a_code_caller_whole() {
        let reports: Vec<serde_json::Value> = (0..600)
            .map(|id| json!({"id": id, "body": "r".repeat(100)}))
            .collect();
        let reply = json!({ "reports": reports }).to_string();
        assert!(reply.len() > 60_000);
        for model_facing in [false, true] {
            let orch = env().await;
            scripted_tool(
                &orch,
                Duration::ZERO,
                [("big", Duration::ZERO, FirstAnswer::Text(reply.clone()))],
            );
            let (mut settlement, mut batch) =
                batch_of(&orch, mcp_item_named("big", None), false).await;
            if model_facing {
                for payload in [&mut settlement.request.payload, &mut batch.request.payload] {
                    cairn_common::protocol::stamp_callback_origin(
                        payload,
                        cairn_common::protocol::MODEL_FACING_ORIGIN,
                    );
                }
            }
            let envelope =
                run_suspendable_host_batch(&orch, settlement, batch, Duration::from_secs(5)).await;
            let envelope: cairn_common::read::RunBatchEnvelope =
                serde_json::from_str(&envelope).unwrap();
            assert_eq!(envelope.over_ceiling, None);
            if model_facing {
                assert!(
                    envelope.text.len() <= cairn_common::delivery::SMALLEST_DECLARED_DELIVERY_BYTES
                );
            } else {
                let parsed: serde_json::Value = serde_json::from_str(&envelope.text)
                    .unwrap_or_else(|error| panic!("{error}: {}", &envelope.text[..200]));
                assert_eq!(parsed["reports"].as_array().map(Vec::len), Some(600));
            }
        }
    }
    fn block_labels(edge: &cairn_common::read::AnchoredText) -> Vec<String> {
        edge.blocks()
            .into_iter()
            .map(|block| match block {
                cairn_common::read::OrderedBlock::Text(text) => format!("T:{text}"),
                cairn_common::read::OrderedBlock::Image(image) => format!("I:{}", image.data),
            })
            .collect()
    }
    fn joined_text(edge: &cairn_common::read::AnchoredText) -> String {
        edge.blocks()
            .into_iter()
            .filter_map(|block| match block {
                cairn_common::read::OrderedBlock::Text(text) => Some(text),
                cairn_common::read::OrderedBlock::Image(_) => None,
            })
            .collect::<Vec<_>>()
            .join("\n")
    }
    fn png_base64() -> String {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.encode(b"\x89PNG\r\n\x1a\nfixture")
    }
    fn image_then_text() -> cairn_core::internal::gateway::McpToolCallResult {
        cairn_core::internal::gateway::McpToolCallResult {
            text: "its description".into(),
            images: vec![
                cairn_common::read::ImageBlock::inline("image/png", png_base64()).placed_at(0),
            ],
            links: Vec::new(),
        }
    }
    fn text_image_link_text() -> cairn_core::internal::gateway::McpToolCallResult {
        let text = "summary\n[linked resource] res://report\ntrailing prose";
        cairn_core::internal::gateway::McpToolCallResult {
            text: text.into(),
            images: vec![
                cairn_common::read::ImageBlock::inline("image/png", png_base64())
                    .placed_at("summary\n".len()),
            ],
            links: Vec::new(),
        }
    }
    fn citation(envelope: &cairn_common::read::RunBatchEnvelope) -> String {
        let uri = envelope.images[0]
            .uri
            .as_deref()
            .unwrap_or_else(|| panic!("the image was promoted: {}", envelope.text));
        format!("![image]({uri})")
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn an_image_before_its_text_reaches_the_agent_first_with_its_citation() {
        let png = png_base64();
        let (envelope, edge) = delivered(image_then_text(), false).await;
        let cite = citation(&envelope);
        assert_eq!(
            block_labels(&edge),
            [
                format!("T:{cite}"),
                format!("I:{png}"),
                format!("T:its description{REMINDER}"),
            ]
        );
        assert_eq!(joined_text(&edge), edge.text());

        let (envelope, edge) = delivered(image_then_text(), true).await;
        let cite = citation(&envelope);
        assert_eq!(
            block_labels(&edge),
            [
                format!("T:=== cairn://mcp/fake/look ===\n{cite}"),
                format!("I:{png}"),
                format!("T:its description\n=== cairn://mcp/fake/after ===\nafter{REMINDER}"),
            ]
        );
        assert_eq!(joined_text(&edge), edge.text());
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn an_image_between_text_and_a_link_holds_its_place() {
        let png = png_base64();
        let (envelope, edge) = delivered(text_image_link_text(), false).await;
        let cite = citation(&envelope);
        assert_eq!(
            block_labels(&edge),
            [
                format!("T:summary\n{cite}"),
                format!("I:{png}"),
                format!("T:[linked resource] res://report\ntrailing prose{REMINDER}"),
            ]
        );
        assert_eq!(joined_text(&edge), edge.text());
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_text_then_image_result_arrives_exactly_as_it_always_did() {
        let png = png_base64();
        let result = cairn_core::internal::gateway::McpToolCallResult {
            text: "AX tree".into(),
            images: vec![cairn_common::read::ImageBlock::inline(
                "image/png",
                png.clone(),
            )],
            links: Vec::new(),
        };
        let (envelope, edge) = delivered(result, false).await;
        let cite = citation(&envelope);
        assert_eq!(envelope.text, format!("AX tree\n{cite}"));
        assert_eq!(envelope.images[0].at, None);
        assert_eq!(
            block_labels(&edge),
            [format!("T:AX tree\n{cite}{REMINDER}"), format!("I:{png}")]
        );
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_resumed_batch_reports_only_the_images_it_could_not_store() {
        let resumed = |envelope: &cairn_common::read::RunBatchEnvelope| {
            BatchAnswer::from_envelope(serde_json::to_string(envelope).unwrap()).resume_text
        };
        let (mut envelope, _) = delivered(image_then_text(), false).await;
        assert!(envelope.text.contains(&citation(&envelope)));
        assert_eq!(resumed(&envelope), envelope.text);

        envelope.images[0].uri = None;
        let text = resumed(&envelope);
        assert!(
            text.contains("1 image block(s) from this batch could not be carried"),
            "{text}"
        );
    }
    fn asks_after_park() -> (&'static str, Duration, FirstAnswer) {
        (
            "ask",
            Duration::from_millis(800),
            FirstAnswer::InputRequired {
                input_requests: json!([{"id": "approval"}]),
                request_state: Some("round-1".into()),
            },
        )
    }
    async fn handed_over(orch: &Orchestrator) -> String {
        let (id, state, kind, turn, resolution) = eventually(Duration::from_secs(10), || async {
            let row = orch
                .db
                .local
                .query_one(
                    "SELECT id, state, kind, predecessor_turn_id, resolution_json FROM agent_waits WHERE run_id='run-1' AND tool_use_id='tool-1'",
                    (),
                    |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.text(3)?, row.opt_text(4)?)),
                )
                .await
                .ok()?;
            (row.1 != "pending" || row.2 != "run_batch").then_some(row)
        })
        .await
        .expect("the batch's row changes");
        assert_eq!(
            (state.as_str(), kind.as_str()),
            ("pending", "mcp_continuation"),
            "the batch's row becomes the continuation; it settled with {resolution:?}"
        );
        assert_eq!(
            turn, "pred-turn",
            "the continuation answers the batch's turn"
        );
        id
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_stop_after_a_handoff_still_interrupts_the_rest_of_its_batch() {
        let orch = env().await;
        let tool = scripted_tool(&orch, Duration::from_secs(30), [asks_after_park()]);
        let (settlement, mut batch) =
            batch_of(&orch, mcp_item_named("ask", Some(60_000)), true).await;
        let (header, spec) = mcp_item(Some(60_000));
        batch.resolved.push((header, Ok(spec)));

        let text =
            run_suspendable_host_batch(&orch, settlement, batch, Duration::from_millis(100)).await;
        assert!(text.contains(RUN_BATCH_SUSPENDED_MARKER), "{text}");
        handed_over(&orch).await;
        assert!(
            !was(&tool.abandoned),
            "the rest of the batch is still running"
        );

        cairn_core::internal::orchestrator::lifecycle::stop_active_turn_for_run(
            &orch,
            "run-1",
            cairn_core::internal::orchestrator::lifecycle::ExternalStop::Operator,
        );
        eventually(Duration::from_secs(5), || async {
            was(&tool.abandoned).then_some(())
        })
        .await
        .expect("the stop interrupts the batch's other item");
    }
    #[tokio::test]
    async fn an_mcp_call_runs_to_its_declared_bound_or_else_to_the_ceiling() {
        for timeout in [Some(45_000), None] {
            let orch = env().await;
            let (abandoned, sent) = slow_tool(&orch, Duration::from_secs(600));
            let (_, mut batch) = batch_of(&orch, mcp_item(timeout), true).await;
            // WHY: a paused clock auto-advances whenever the runtime idles, so any database
            // await in the item would race it.
            batch.run_context = None;

            tokio::time::pause();
            let started = tokio::time::Instant::now();
            let outcomes = run_host_items(&orch, batch, None, None).await;
            // WHY: a paused clock fires a timer a wheel tick past its deadline, so the elapsed
            // bounds below leave slack.
            let elapsed = started.elapsed();
            tokio::time::resume();
            assert_eq!(outcomes.len(), 1);
            let body = &outcomes[0].body;
            match timeout {
                Some(_) => {
                    assert!(
                        elapsed >= Duration::from_secs(45) && elapsed < Duration::from_secs(46),
                        "{elapsed:?}"
                    );
                    assert!(!outcomes[0].succeeded);
                    assert!(
                        body.contains("timed out at the 45 s bound its caller requested."),
                        "{body}"
                    );
                    assert_eq!(sent(), Some(Some(45_000)));
                    assert!(
                        was(&abandoned),
                        "the timed-out call was dropped, so cancelled"
                    );
                }
                None => {
                    assert!(
                        elapsed >= Duration::from_secs(600) && elapsed < Duration::from_secs(601),
                        "{elapsed:?}"
                    );
                    assert!(outcomes[0].succeeded, "{body}");
                    assert_eq!(sent(), Some(Some(RUN_BATCH_CEILING_MS)));
                    assert!(!was(&abandoned));
                }
            }
        }
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn an_mcp_call_past_its_window_suspends_when_declared_and_goes_to_the_background_otherwise(
    ) {
        let (orch, emitted) = env_capturing().await;
        let tool = scripted_tool(&orch, Duration::from_secs(30), []);
        let abandoned = tool.abandoned.clone();
        let (settlement, batch) = batch_of(&orch, mcp_item(Some(60_000)), true).await;

        let text =
            run_suspendable_host_batch(&orch, settlement, batch, Duration::from_millis(100)).await;
        assert!(text.contains(RUN_BATCH_SUSPENDED_MARKER), "{text}");
        assert!(was(&tool.asked_progress), "the call asked for progress");
        let line = slow_tool_progress_line();
        let progress: Vec<serde_json::Value> = emitted
            .events_named("run-output")
            .into_iter()
            .filter(|event| event["stream"] == "progress" && event["toolUseId"] == "tool-1:0")
            .collect();
        let latest = progress.last().expect("the row's stream carries progress");
        assert_eq!(latest["chunk"], line.as_str(), "{progress:?}");
        assert!(latest["startedMs"].is_i64(), "{latest}");
        let (_, condition) = wait_row(&orch).await;
        let condition: serde_json::Value = serde_json::from_str(&condition).unwrap();
        let request_id = condition["request_id"].as_str().expect("a run batch wait");
        let page = detached::live_progress(&orch, request_id)
            .expect("the parked batch is live")
            .describe(chrono::Utc::now().timestamp_millis());
        assert!(
            page.starts_with("now running item 1 of 1 (`cairn://mcp/fake/slow`) for ")
                && page.ends_with(&format!("; its server last reported \"{line}\"")),
            "{page}"
        );
        orch.db
            .local
            .execute(
                "UPDATE agent_waits SET state='cancelled' WHERE run_id='run-1' AND state='pending'",
                (),
            )
            .await
            .unwrap();

        eventually(Duration::from_secs(5), || async {
            was(&abandoned).then_some(())
        })
        .await
        .expect("the in-flight MCP request is cancelled");
        assert!(tool_result_containing(&orch, "tool-1").await.is_none());
        eventually(Duration::from_secs(5), || async {
            emitted
                .events_named("run-complete")
                .iter()
                .any(|event| event["toolUseId"] == "tool-1:0")
                .then_some(())
        })
        .await
        .expect("the row's live stream ends with the call");

        let only_row = |orch: Orchestrator| async move {
            orch.db
                .local
                .query_text("SELECT request_id FROM run_batch_detached", ())
                .await
                .unwrap()
                .expect("the batch has its detached row")
        };
        let settled = |orch: Orchestrator, request_id: String| async move {
            eventually(Duration::from_secs(10), || async {
                (detached_state(&orch, &request_id).await.as_deref() != Some("running"))
                    .then_some(())
            })
            .await
            .expect("the background batch settles");
        };

        let orch = env().await;
        let (abandoned, sent) = slow_tool(&orch, Duration::from_millis(1_500));
        let (settlement, batch) = batch_of(&orch, mcp_item(None), true).await;
        let envelope =
            run_suspendable_host_batch(&orch, settlement, batch, Duration::from_millis(100)).await;
        let answer: cairn_common::read::RunBatchEnvelope = serde_json::from_str(&envelope).unwrap();
        assert!(!answer.is_error(), "{}", answer.text);
        for said in [
            "still running in the background",
            UNDECLARED_PAST_WINDOW,
            "Nothing was cancelled",
            "as a notice",
            "Do not call the tool again",
            "payload:{action:\"cancel\"}",
        ] {
            assert!(answer.text.contains(said), "{said}: {}", answer.text);
        }
        assert!(!was(&abandoned), "going to the background cancels nothing");
        let request_id = only_row(orch.clone()).await;
        let page = detached::live_progress(&orch, &request_id)
            .expect("the background batch is live")
            .describe(chrono::Utc::now().timestamp_millis());
        assert!(
            page.ends_with(&format!(
                "; its server last reported \"{}\"",
                slow_tool_progress_line()
            )),
            "{page}"
        );
        assert!(
            answer
                .text
                .contains(&format!("`cairn:@/requests/{request_id}`")),
            "{}",
            answer.text
        );
        settled(orch.clone(), request_id.clone()).await;
        assert_eq!(
            detached_state(&orch, &request_id).await.as_deref(),
            Some("settled")
        );
        assert_eq!(
            run_batch_notices(&orch).await,
            1,
            "its result reaches the job"
        );
        assert!(!was(&abandoned), "the call ran to its own answer");
        assert_eq!(sent(), Some(Some(RUN_BATCH_CEILING_MS)));

        let orch = env().await;
        let (abandoned, _) = slow_tool(&orch, Duration::from_secs(30));
        let (header, mut spec) = mcp_item(Some(60_000));
        if let RunSpec::McpCall(call) = &mut spec {
            call.background = Some(true);
        }
        let (settlement, batch) = batch_of(&orch, (header, spec), true).await;
        let started = Instant::now();
        let text = envelope_text(
            &run_suspendable_host_batch(&orch, settlement, batch, Duration::from_secs(5)).await,
        );
        assert!(
            started.elapsed() < Duration::from_secs(4),
            "answered after {:?}",
            started.elapsed()
        );
        assert!(text.contains(BACKGROUND_REQUESTED), "{text}");
        let request_id = only_row(orch.clone()).await;
        let report = cancel::cancel_batch(
            &orch,
            &orch.db.local,
            &request_id,
            "operator",
            Duration::from_secs(5),
        )
        .await;
        assert!(
            matches!(report, cancel::CancelReport::Stopped { .. }),
            "{report:?}"
        );
        eventually(Duration::from_secs(5), || async {
            was(&abandoned).then_some(())
        })
        .await
        .expect("the cancel drops the call at the server");
        settled(orch.clone(), request_id).await;
        assert_eq!(
            run_batch_notices(&orch).await,
            1,
            "the cancel reaches the job"
        );
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_principal_cancel_names_its_canceller_under_either_output_budget() {
        let orch = env().await;
        let (abandoned, _) = slow_tool(&orch, Duration::from_secs(30));
        let (_, batch) = batch_of(&orch, mcp_item(Some(60_000)), true).await;
        let (interrupter, interrupt) = cairn_core::responses::interruption();

        let (mut outcomes, ()) = tokio::join!(
            run_host_items(&orch, batch, Some(&interrupt), None),
            async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                interrupter.interrupt(Interruption::Cancelled("cancelled by operator".into()));
            }
        );
        assert!(was(&abandoned));
        let named = "stopped: cancelled by operator.";
        assert!(outcomes[0].body.contains(named), "{}", outcomes[0].body);
        outcomes.push(ItemOutcome {
            header: "cargo nextest run".into(),
            body: "x".repeat(200_000),
            succeeded: true,
            exit_code: None,
            ended: cairn_common::read::RunItemEnd::Exited,
            suspended: false,
            images: Vec::new(),
            tracked_modifications: None,
            data: None,
            whole: false,
        });

        for budget in [
            RunOutputBudget::Context {
                byte_ceiling: cairn_common::delivery::SMALLEST_DECLARED_DELIVERY_BYTES,
            },
            RunOutputBudget::Whole {
                byte_ceiling: 1 << 20,
                batch_wire_ceiling: 12 << 20,
            },
        ] {
            let composed = compose_run_output(&outcomes, budget);
            assert!(
                composed.text.contains(named),
                "{budget:?}: {}",
                composed.text
            );
            assert_eq!(composed.over_ceiling, None, "{budget:?}");
        }
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_call_that_cannot_park_ends_its_mcp_call_at_the_window_and_says_why() {
        let orch = env().await;
        let (abandoned, _) = slow_tool(&orch, Duration::from_secs(6));
        let (settlement, batch) = batch_of(&orch, mcp_item(Some(5_000)), false).await;

        run_suspendable_host_batch(&orch, settlement, batch, Duration::from_millis(200)).await;
        assert!(was(&abandoned));
        let parked: i64 = orch
            .db
            .local
            .query_one("SELECT COUNT(*) FROM agent_waits", (), |row| row.i64(0))
            .await
            .unwrap();
        assert_eq!(parked, 0, "nothing was parked");
    }
    #[test]
    fn a_response_is_bounded_by_the_ceiling_and_decide_by_the_host_item_cap() {
        let ceiling = Duration::from_millis(u64::from(RUN_BATCH_CEILING_MS));
        let asked = response_item_bound(Some(310_000));
        assert_eq!(asked.limit, Duration::from_secs(310));
        assert_eq!(asked.cap, None, "an ask under the ceiling is its own bound");
        let unasked = response_item_bound(None);
        assert_eq!(unasked.limit, ceiling);
        assert_eq!(response_item_bound(Some(u32::MAX)).limit, ceiling);

        let host = |spec: RunSpec| HostBatch {
            sent_payload: json!({}),
            request: McpCallbackRequest {
                answer_bound_ms: None,
                thread_id: None,
                cwd: String::new(),
                run_id: None,
                tool: "run".into(),
                tool_use_id: None,
                payload: json!({}),
                origin: None,
                callback_id: None,
            },
            cwd: String::new(),
            tool_use_id: String::new(),
            run_context: None,
            resolved: vec![(String::new(), Ok(spec))],
            sequential: false,
            stop_on_error: true,
        };
        assert!(!host(RunSpec::ModelDoor {
            door: cairn_common::run_contract::ModelDoor::Decide,
            args: json!({}),
            timeout: None
        })
        .may_outlive_grace());
        assert!(!host(RunSpec::ModelDoor {
            door: cairn_common::run_contract::ModelDoor::Embed,
            args: json!({}),
            timeout: None
        })
        .may_outlive_grace());
        assert!(
            host(RunSpec::ModelDoor {
                door: cairn_common::run_contract::ModelDoor::Complete,
                args: json!({}),
                timeout: None
            })
            .may_outlive_grace(),
            "a completion suspends like the response item it is"
        );
        assert!(host(RunSpec::ResponseCall {
            response_id: "slow".into(),
            project: None,
            args: json!({}),
            timeout: None,
            background: None,
        })
        .may_outlive_grace());
        assert!(host(mcp_item(None).1).may_outlive_grace());
    }
    #[test]
    fn a_host_batch_goes_to_the_background_when_asked_or_when_an_mcp_call_declared_no_bound() {
        let host = |specs: Vec<RunSpec>| {
            HostBatch {
                sent_payload: json!({}),
                request: McpCallbackRequest {
                    answer_bound_ms: None,
                    thread_id: None,
                    cwd: String::new(),
                    run_id: None,
                    tool: "run".into(),
                    tool_use_id: None,
                    payload: json!({}),
                    origin: None,
                    callback_id: None,
                },
                cwd: String::new(),
                tool_use_id: String::new(),
                run_context: None,
                resolved: specs
                    .into_iter()
                    .map(|spec| (String::new(), Ok(spec)))
                    .collect(),
                sequential: false,
                stop_on_error: true,
            }
            .background()
        };
        let mcp = |timeout: Option<u32>, background: Option<bool>| {
            let (_, mut spec) = mcp_item(timeout);
            if let RunSpec::McpCall(call) = &mut spec {
                call.background = background;
            }
            spec
        };
        let response = |timeout: Option<u32>, background: Option<bool>| RunSpec::ResponseCall {
            response_id: "slow".into(),
            project: None,
            args: json!({}),
            timeout,
            background,
        };
        assert_eq!(host(vec![mcp(None, None)]), Background::PastWindow);
        assert_eq!(host(vec![mcp(Some(60_000), None)]), Background::Never);
        assert_eq!(host(vec![mcp(None, Some(false))]), Background::Never);
        assert_eq!(host(vec![mcp(Some(60_000), Some(true))]), Background::Now);
        assert_eq!(
            host(vec![response(None, None)]),
            Background::Never,
            "a response definition always declares its own timeout"
        );
        assert_eq!(host(vec![response(None, Some(true))]), Background::Now);
        assert_eq!(
            host(vec![mcp(Some(60_000), None), mcp(None, None)]),
            Background::PastWindow,
            "one undeclared call takes its declared sibling with it"
        );
        assert_eq!(
            host(vec![mcp(None, None), response(Some(1_000), Some(true))]),
            Background::Now
        );
        assert_eq!(
            host(vec![RunSpec::ModelDoor {
                door: cairn_common::run_contract::ModelDoor::Complete,
                args: json!({}),
                timeout: None,
            }]),
            Background::Never
        );
    }
    async fn held_row(orch: &Orchestrator) -> Option<String> {
        orch.db
            .local
            .query_text(
                "SELECT id FROM agent_waits WHERE run_id='run-1' AND state='pending' AND hold='inline'",
                (),
            )
            .await
            .ok()
            .flatten()
    }
    async fn tool_results_for_the_call(orch: &Orchestrator) -> i64 {
        count(
            orch,
            "SELECT COUNT(*) FROM events WHERE event_type='tool_result' AND data LIKE '%tool-1%'",
        )
        .await
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_declared_batch_past_grace_answers_on_its_socket_and_leaves_no_wake() {
        let orch = env().await;
        let request = call_request(declared_payload());
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(100),
            ms(200),
            ms(5_000),
            Some(ms(600_000)),
        );
        assert!(deadlines.holds_past_grace());
        let (tx, rx) = tokio::sync::oneshot::channel();
        let batch = cairn_common::task::spawn({
            let orch = orch.clone();
            async move {
                let held = eventually(Duration::from_secs(3), || held_row(&orch)).await;
                tokio::time::sleep(ms(300)).await;
                let _ = tx.send(batch_answer("the real result"));
                held
            }
        });

        let text = answer_call(&orch, &request, deadlines, BatchControl::new(false), rx).await;
        assert!(text.contains("the real result"), "{text}");
        assert!(
            batch.await.unwrap().is_some(),
            "past grace the call was held under a durable record"
        );

        let check = |orch: Orchestrator| async move {
            let (rows, state, resolution): (i64, String, String) = orch
                .db
                .local
                .query_one(
                    "SELECT COUNT(*), MAX(state), MAX(resolution_json) FROM agent_waits WHERE run_id='run-1'",
                    (),
                    |row| Ok((row.i64(0)?, row.text(1)?, row.text(2)?)),
                )
                .await
                .unwrap();
            assert_eq!(rows, 1);
            assert_eq!(state, "resolved");
            assert_eq!(
                resolution,
                cairn_core::internal::runs::durable_suspend::DELIVERED_INLINE_OUTCOME
            );
            assert_eq!(tool_results_for_the_call(&orch).await, 0);
            assert_eq!(successor_turns(&orch).await, 0);
        };
        check(orch.clone()).await;
        cairn_core::internal::runs::durable_suspend::reconcile(&orch).await;
        check(orch.clone()).await;
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_park_the_store_refuses_detaches_the_batch_and_delivers_its_result() {
        let orch = env().await;
        let store = tempfile::tempdir().unwrap().keep();
        let request = call_request(json!({"commands": [{"command": "cargo build"}]}));
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(100),
            ms(2_900),
            ms(3_000),
            None,
        );
        let control = BatchControl::new(false);
        control.set_facts(BatchFacts {
            store_lock: Some(store.clone()),
            host: false,
            may_park: true,
            verdict_only: false,
            background: Background::Never,
        });
        let _held = orch
            .hold_jj_store_lock_on_another_task(
                &store,
                cairn_core::internal::orchestrator::StoreLockClass::Foreground,
                "test holds the store",
            )
            .await;
        let (tx, rx) = tokio::sync::oneshot::channel();

        let started = Instant::now();
        let text = answer_call(&orch, &request, deadlines, control.clone(), rx).await;
        assert!(
            started.elapsed() < ms(3_000),
            "answered {:?} after arrival",
            started.elapsed()
        );
        assert_eq!(
            envelope_text(&text),
            detached::detach_answer_text(
                &control.handle(),
                "the project store was busy past its answer deadline"
            )
        );
        assert!(control.begin_settling(), "the batch was not cancelled");
        assert_eq!(count(&orch, "SELECT COUNT(*) FROM agent_waits").await, 0);
        deliver_and_expect_one_notice(
            &orch,
            &control.request_id,
            tx,
            "built after the call answered",
        )
        .await;
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_codex_nested_call_never_parks_and_detaches() {
        let orch = env().await;
        carried_by_codex(&orch).await;
        let request = call_request(declared_payload());
        assert!(request.tool_use_id.is_some(), "the shim carries callId");
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(100),
            ms(200),
            ms(1_500),
            Some(ms(600_000)),
        );
        assert!(deadlines.holds_past_grace());
        let control = BatchControl::new(true);
        let (tx, rx) = tokio::sync::oneshot::channel();
        let call = cairn_common::task::spawn({
            let (orch, control) = (orch.clone(), control.clone());
            async move { answer_call(&orch, &request, deadlines, control, rx).await }
        });
        eventually(Duration::from_secs(3), || async {
            (detached_state(&orch, &control.request_id).await.as_deref() == Some("running"))
                .then_some(())
        })
        .await
        .expect("the batch is recorded from grace on");
        let text = envelope_text(&call.await.unwrap());
        assert_eq!(
            text,
            detached::detach_answer_text(&control.handle(), NO_RESUMABLE_CALL)
        );
        assert_eq!(count(&orch, "SELECT COUNT(*) FROM agent_waits").await, 0);
        let turn_state = orch
            .db
            .local
            .query_text("SELECT state FROM turns WHERE id='pred-turn'", ())
            .await
            .unwrap();
        assert_eq!(
            turn_state.as_deref(),
            Some("running"),
            "the turn never yielded"
        );
        deliver_and_expect_one_notice(&orch, &control.request_id, tx, "tests passed").await;
    }
    fn inline_child_host_batch() -> (std::sync::Arc<BatchControl>, McpCallbackRequest) {
        let control = BatchControl::new(false);
        let _ = control.nested.set(NestedAnswer::InlineChild);
        control.set_facts(BatchFacts {
            store_lock: None,
            host: true,
            may_park: true,
            verdict_only: false,
            background: Background::Never,
        });
        let mut request = call_request(declared_payload());
        request.tool_use_id = None;
        (control, request)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_inline_childs_batch_answers_its_handle_at_the_cells_deadline() {
        let orch = env().await;
        let (control, request) = inline_child_host_batch();
        let now = tokio::time::Instant::now();
        let deadlines = CallDeadlines::inline_child(now, now + ms(1_300));
        let (tx, rx) = tokio::sync::oneshot::channel();
        let text =
            envelope_text(&answer_call(&orch, &request, deadlines, control.clone(), rx).await);
        assert_eq!(
            text,
            detached::detach_answer_text(&control.handle(), INLINE_CHILD_DETACHED)
        );
        assert!(control.cancelled().is_none());
        assert_eq!(count(&orch, "SELECT COUNT(*) FROM agent_waits").await, 0);
        deliver_and_expect_one_notice(&orch, &control.request_id, tx, "tests passed").await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_dropped_inline_childs_batch_runs_on_and_reports_once() {
        let orch = env().await;
        let (control, request) = inline_child_host_batch();
        let now = tokio::time::Instant::now();
        let deadlines = CallDeadlines::inline_child(now, now + ms(60_000));
        let (tx, rx) = tokio::sync::oneshot::channel();
        let call = cairn_common::task::spawn({
            let (orch, request, control) = (orch.clone(), request.clone(), control.clone());
            async move { answer_call(&orch, &request, deadlines, control, rx).await }
        });
        tokio::time::sleep(ms(200)).await;
        call.abort();
        let _ = call.await;
        eventually(Duration::from_secs(5), || async {
            (detached_state(&orch, &control.request_id).await.as_deref() == Some("running"))
                .then_some(())
        })
        .await
        .expect("the dropped child's batch runs on detached");
        assert!(control.cancelled().is_none());
        deliver_and_expect_one_notice(&orch, &control.request_id, tx, "late result").await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_inline_child_refuses_durable_work_and_waits_inline_without_arming() {
        let orch = env().await;
        let inline = InlineChild::new(tokio::time::Instant::now() + ms(3_000));
        let child = |payload: serde_json::Value| {
            let mut request = call_request(payload);
            request.tool_use_id = None;
            request.callback_id = Some(cairn_common::protocol::mint_callback_id());
            request
        };

        let replay = handle_inline_child_run(
            &orch,
            &child(json!({"from": "cairn:~/batches/1"})),
            inline,
            Vec::new(),
        )
        .await;
        assert!(
            matches!(&replay, InlineChildRun::Refused(text) if text.contains("`run({from})` at top level")),
            "{replay:?}"
        );
        let long_wait = handle_inline_child_run(
            &orch,
            &child(json!({"commands": [{"waitFor": {"duration": "10m"}}]})),
            inline,
            Vec::new(),
        )
        .await;
        assert!(
            matches!(&long_wait, InlineChildRun::Refused(text) if text.contains("top-level `run` waitFor")),
            "{long_wait:?}"
        );
        let short_wait = handle_inline_child_run(
            &orch,
            &child(json!({"commands": [{"waitFor": {"duration": 50}}]})),
            inline,
            Vec::new(),
        )
        .await;
        assert!(
            matches!(&short_wait, InlineChildRun::Settled(envelope) if envelope.text.contains("elapsed")),
            "{short_wait:?}"
        );
        assert_eq!(count(&orch, "SELECT COUNT(*) FROM agent_waits").await, 0);
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_nested_run_filed_without_waiting_prefers_its_handle_to_a_ready_result() {
        use cairn_core::internal::runs::batches::control::{NestedAnswer, FILED_WITHOUT_WAIT};
        let orch = env().await;
        let mut request = call_request(declared_payload());
        request.tool_use_id = None;
        let deadlines = || {
            CallDeadlines::new(
                tokio::time::Instant::now(),
                ms(5_000),
                ms(200),
                ms(10_000),
                None,
            )
        };
        let nested = || {
            let control = BatchControl::new(false);
            let _ = control.nested.set(NestedAnswer::HandleAtOnce);
            control
        };

        let control = nested();
        control.set_facts(BatchFacts {
            store_lock: None,
            host: false,
            may_park: true,
            verdict_only: false,
            background: Background::Never,
        });
        assert_eq!(control.facts().background, Background::Now);
        control.backgrounded.notify_one();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let _ = tx.send(batch_answer("tests passed"));
        let text =
            envelope_text(&answer_call(&orch, &request, deadlines(), control.clone(), rx).await);
        assert_eq!(
            text,
            detached::background_answer_text(&control.handle(), FILED_WITHOUT_WAIT)
        );
        assert!(control
            .answered_detached
            .load(std::sync::atomic::Ordering::SeqCst));
        assert_eq!(count(&orch, "SELECT COUNT(*) FROM agent_waits").await, 0);
        eventually(Duration::from_secs(10), || async {
            (detached_state(&orch, &control.request_id).await.as_deref() == Some("settled"))
                .then_some(())
        })
        .await
        .expect("the ready result settles the detached batch");

        let control = nested();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let _ = tx.send(batch_answer("refused before preparation"));
        let text =
            envelope_text(&answer_call(&orch, &request, deadlines(), control.clone(), rx).await);
        assert_eq!(text, "refused before preparation");
        assert!(!control
            .answered_detached
            .load(std::sync::atomic::Ordering::SeqCst));
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_carried_id_leaves_a_native_call_parkable_and_a_codex_call_not() {
        let orch = env().await;
        let request = call_request(declared_payload());
        assert!(request.tool_use_id.is_some());
        assert!(!cannot_resume_in_place(&orch, &request).await);
        assert!(known_own_call(&orch, &request));
        carried_by_codex(&orch).await;
        assert!(cannot_resume_in_place(&orch, &request).await);
        assert!(known_own_call(&orch, &request));
        orch.process_state.processes.lock().unwrap().remove("run-1");
        assert!(cannot_resume_in_place(&orch, &request).await);
    }
    fn script_request(payload: serde_json::Value) -> McpCallbackRequest {
        McpCallbackRequest {
            payload,
            tool_use_id: None,
            ..call_request(json!({}))
        }
    }

    async fn script_receives_result_through_turn_changes(codex: bool) {
        let orch = env().await;
        if codex {
            carried_by_codex(&orch).await;
        } else {
            as_claude_session(&orch);
        }
        let request = script_request(json!({"commands": [{"command": "cargo test"}]}));
        for state in ["running", "yielded", "completed"] {
            orch.db
                .local
                .execute("UPDATE turns SET state='running' WHERE id='pred-turn'", ())
                .await
                .unwrap();
            let control = BatchControl::new(false);
            let (tx, rx) = tokio::sync::oneshot::channel();
            let deadlines = CallDeadlines::new(
                tokio::time::Instant::now(),
                ms(5_000),
                ms(500),
                ms(6_000),
                None,
            );
            let mut call =
                std::pin::pin!(answer_call(&orch, &request, deadlines, control.clone(), rx));
            tokio::select! {
                biased;
                reply = &mut call => panic!("call answered before the batch: {reply}"),
                () = std::future::ready(()) => {}
            }
            orch.db
                .local
                .execute("UPDATE turns SET state=?1 WHERE id='pred-turn'", (state,))
                .await
                .unwrap();
            assert!(tx.send(batch_answer("script output")).is_ok());
            assert_eq!(envelope_text(&call.await), "script output", "{state}");
            assert_eq!(detached_state(&orch, &control.request_id).await, None);
            assert_eq!(run_batch_notices(&orch).await, 0);
            assert_eq!(count(&orch, "SELECT COUNT(*) FROM agent_waits").await, 0);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn codex_script_receives_result_through_turn_changes() {
        script_receives_result_through_turn_changes(true).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn claude_script_receives_result_through_turn_changes() {
        script_receives_result_through_turn_changes(false).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_claude_scripts_declared_window_keeps_the_result_inline_past_grace() {
        let orch = env().await;
        as_claude_session(&orch);
        let request = script_request(declared_payload());
        let control = BatchControl::new(false);
        let (tx, rx) = tokio::sync::oneshot::channel();
        let call = cairn_common::task::spawn({
            let (orch, control) = (orch.clone(), control.clone());
            async move {
                let deadlines = CallDeadlines::new(
                    tokio::time::Instant::now(),
                    ms(20),
                    ms(2_500),
                    ms(10_000),
                    Some(ms(7_000)),
                );
                answer_call(&orch, &request, deadlines, control, rx).await
            }
        });
        eventually(Duration::from_secs(3), || {
            detached_state(&orch, &control.request_id)
        })
        .await
        .expect("past grace the batch is recoverable without holding the turn");
        assert_eq!(count(&orch, "SELECT COUNT(*) FROM agent_waits").await, 0);
        assert!(tx.send(batch_answer("script output")).is_ok());
        assert_eq!(envelope_text(&call.await.unwrap()), "script output");
        assert_eq!(run_batch_notices(&orch).await, 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_claude_scripts_undeclared_window_ends_with_a_handle_not_a_turn_park() {
        let orch = env().await;
        as_claude_session(&orch);
        let request = script_request(json!({"commands": [{"command": "cargo test"}]}));
        let control = BatchControl::new(false);
        let (tx, rx) = tokio::sync::oneshot::channel();
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(20),
            ms(2_500),
            ms(2_900),
            None,
        );
        let reply = answer_call(&orch, &request, deadlines, control.clone(), rx).await;
        assert_eq!(
            envelope_text(&reply),
            detached::detach_answer_text(&control.handle(), SCRIPT_CANNOT_PARK)
        );
        assert_eq!(count(&orch, "SELECT COUNT(*) FROM agent_waits").await, 0);
        deliver_and_expect_one_notice(&orch, &control.request_id, tx, "script output").await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_batch_answering_after_a_sibling_parked_its_codex_turn_reaches_the_job() {
        let orch = env().await;
        carried_by_codex(&orch).await;
        let mut request = call_request(json!({"commands": [{"command": "cargo test"}]}));
        request.tool_use_id = None;
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(5_000),
            ms(500),
            ms(6_000),
            None,
        );
        assert!(!deadlines.holds_past_grace());
        let control = BatchControl::new(false);
        let (tx, rx) = tokio::sync::oneshot::channel();
        let call = cairn_common::task::spawn({
            let (orch, request, control) = (orch.clone(), request.clone(), control.clone());
            async move { answer_call(&orch, &request, deadlines, control, rx).await }
        });
        tokio::time::sleep(ms(100)).await;
        orch.db
            .local
            .execute_script(
                "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at,kind)
                   VALUES('sibling-wait','job-1','run-1','session-1','pred-turn','sibling','{\"kind\":\"duration\"}','pending',1,'duration');
                 UPDATE turns SET state='yielded' WHERE id='pred-turn';",
            )
            .await
            .unwrap();
        let _ = tx.send(batch_answer("tests passed after the park"));
        let text = envelope_text(&call.await.unwrap());

        assert_eq!(
            text,
            detached::turn_suspended_answer_text(&control.handle())
        );
        assert_eq!(
            detached_state(&orch, &control.request_id).await.as_deref(),
            Some("settled")
        );
        let stored = orch
            .db
            .local
            .query_text(
                "SELECT output FROM run_batch_detached WHERE request_id=?1",
                (control.request_id.clone(),),
            )
            .await
            .unwrap()
            .unwrap();
        assert!(stored.contains("tests passed after the park"), "{stored}");
        eventually(Duration::from_secs(5), || async {
            (run_batch_notices(&orch).await == 1).then_some(())
        })
        .await
        .expect("one notice reaches the job");
        assert_eq!(
            count(
                &orch,
                "SELECT COUNT(*) FROM agent_waits WHERE id <> 'sibling-wait'"
            )
            .await,
            0,
            "the batch's result does not ride the sibling's resume"
        );
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_committing_batch_with_a_vacant_home_waits_for_grant() {
        let orch = env().await;
        carried_by_codex(&orch).await;
        let mut request = call_request(declared_payload());
        request.tool_use_id = None;
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(100),
            ms(200),
            ms(1_500),
            Some(ms(600_000)),
        );
        let control = BatchControl::new(true);
        control.begin_placement("waiting to be placed".into());
        let tenancy = match occupancy::claim(
            "job-vacant-control",
            &control.request_id,
            &control.handle(),
            true,
        ) {
            occupancy::HomeClaim::Tenant(tenancy) => tenancy,
            other => panic!("a vacant home is taken at once: {other:?}"),
        };
        let (tx, rx) = tokio::sync::oneshot::channel();
        let text =
            envelope_text(&answer_call(&orch, &request, deadlines, control.clone(), rx).await);
        assert_eq!(
            text,
            detached::detach_answer_parked_text(
                &control.handle(),
                NO_RESUMABLE_CALL,
                "waiting to be placed"
            )
        );
        let (state, holds, waiting) = detached_row(&orch, &control.request_id).await;
        assert_eq!(waiting.as_deref(), Some("waiting to be placed"));
        assert_eq!((state.as_str(), holds), ("parked", 0));
        assert!(!control.holds_branch());
        deliver_and_expect_one_notice(&orch, &control.request_id, tx, "committed").await;
        drop(tenancy);
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_commitless_batch_on_its_own_cell_never_holds_its_branch() {
        let control = BatchControl::new(false);
        control.begin_placement("waiting to be placed".into());
        assert!(!control.holds_branch(), "nothing is held before admission");
        control.leave_home();
        assert!(!control.holds_branch());
        let home = BatchControl::new(false);
        home.begin_placement("waiting to be placed".into());
        assert!(
            !home.holds_branch(),
            "a commitless batch in the home never holds it"
        );
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_parked_row_nothing_will_place_is_settled_never_placed() {
        let orch = env().await;
        orch.db
            .local
            .execute(
                "INSERT INTO run_batch_detached(request_id,job_id,run_id,label,commits,holds_branch,state,reason,created_ms,waiting_on) VALUES('req-orphan','job-1','run-1','cargo test',1,0,'parked','x',1,'waiting for the job''s residency on bgsrv-mac: running `batch-1`')",
                (),
            )
            .await
            .unwrap();
        detached::sweep_unreported(&orch).await;
        let (state, evidence): (String, Option<String>) = orch
            .db
            .local
            .query_one(
                "SELECT state, lost_evidence FROM run_batch_detached WHERE request_id='req-orphan'",
                (),
                |r| Ok((r.text(0)?, r.opt_text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(state, "lost");
        let evidence = evidence.unwrap();
        assert!(evidence.contains("running `batch-1`"), "{evidence}");
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_codex_nested_call_answered_on_its_socket_sends_no_notice() {
        let orch = env().await;
        carried_by_codex(&orch).await;
        let mut request = call_request(declared_payload());
        request.tool_use_id = None;
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(100),
            ms(200),
            ms(5_000),
            Some(ms(600_000)),
        );
        let control = BatchControl::new(false);
        let (tx, rx) = tokio::sync::oneshot::channel();
        cairn_common::task::spawn(async move {
            tokio::time::sleep(ms(600)).await;
            let _ = tx.send(batch_answer("done on the socket"));
        });
        let text = answer_call(&orch, &request, deadlines, control.clone(), rx).await;
        assert!(text.contains("done on the socket"), "{text}");
        assert_eq!(
            detached_state(&orch, &control.request_id).await.as_deref(),
            Some("settled")
        );
        tokio::time::sleep(ms(300)).await;
        assert_eq!(run_batch_notices(&orch).await, 0);
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_reissue_of_a_running_detached_batch_is_refused_with_its_handle() {
        let orch = env().await;
        let payload = declared_payload();
        orch.db
            .local
            .execute(
                "INSERT INTO run_batch_detached(request_id,job_id,run_id,label,identity,commits,holds_branch,state,reason,created_ms) VALUES('req-d','job-1','run-1','cargo test',?1,0,1,'running','x',1)",
                (batch_identity(&payload).unwrap().to_string(),),
            )
            .await
            .unwrap();
        let refusal = reissue_refusal(&orch, &call_request(payload.clone())).await;
        let row = detached::load(&orch.db.local, "req-d")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            refusal.as_deref(),
            Some(
                detached::reissue_refusal_text(&row.handle(), &detached::live_state(&orch, &row))
                    .as_str()
            )
        );
        assert!(refusal.unwrap().contains("/requests/req-d"));
        let different = call_request(json!({"commands": [{"command": "cargo check"}]}));
        assert_eq!(reissue_refusal(&orch, &different).await, None);
        detached::settle_answered_inline(&orch, &orch.db.local, "req-d", "passed", "done").await;
        assert_eq!(reissue_refusal(&orch, &call_request(payload)).await, None);
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_running_rerun_refuses_its_own_reissue_by_the_call_as_sent() {
        let orch = env().await;
        let sent = json!({
            "from": "cairn:~/batches/5",
            "patch": [{"old_string": "check", "new_string": "test"}],
            "commit_msg": "fix"
        });
        let expanded = json!({"commands": [{"command": "cargo test"}], "commit_msg": "fix"});
        let control = BatchControl::new(true);
        let _ = control.expanded.set(expanded.clone());
        let _ = control.call.set(sent.clone());
        record_detached(&orch, &call_request(expanded.clone()), &control, "x")
            .await
            .unwrap();
        assert!(
            reissue_refusal(&orch, &call_request(sent)).await.is_some(),
            "the reissued `from` call is refused"
        );
        assert_eq!(
            reissue_refusal(&orch, &call_request(expanded)).await,
            None,
            "a fresh call naming the same commands is a different call"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_rerun_clearing_its_grants_is_not_the_reissue_of_one_inheriting_them() {
        let orch = env().await;
        let inheriting =
            json!({"from": "cairn:~/batches/5", "patch": [{"old_string": "a", "new_string": "b"}]});
        let mut clearing = inheriting.clone();
        clearing["grants"] = json!([]);
        assert_ne!(batch_identity(&inheriting), batch_identity(&clearing));
        assert_eq!(
            batch_identity(&json!({"commands": [{"command": "true"}]})),
            batch_identity(&json!({"commands": [{"command": "true"}], "grants": []}))
        );

        let control = BatchControl::new(false);
        let _ = control
            .expanded
            .set(json!({"commands": [{"command": "b"}], "grants": ["rig"]}));
        let _ = control.call.set(inheriting.clone());
        record_detached(
            &orch,
            &call_request(control.expanded.get().unwrap().clone()),
            &control,
            "x",
        )
        .await
        .unwrap();
        assert!(reissue_refusal(&orch, &call_request(inheriting))
            .await
            .is_some());
        assert_eq!(
            reissue_refusal(&orch, &call_request(clearing)).await,
            None,
            "clearing the grants asks for another fence"
        );
    }
    fn pin_status_payload() -> serde_json::Value {
        json!({"commands": [{"command": "bun run codex:pin status", "timeout": 90_000}]})
    }
    async fn a_call_whose_transport_closed(
        orch: &Orchestrator,
    ) -> (
        std::sync::Arc<BatchControl>,
        tokio::sync::oneshot::Sender<BatchAnswer>,
    ) {
        let request = script_request(pin_status_payload());
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(5_000),
            ms(9_000),
            ms(10_000),
            None,
        );
        let control = BatchControl::new(false);
        let (tx, rx) = tokio::sync::oneshot::channel();
        let call = cairn_common::task::spawn({
            let (orch, control) = (orch.clone(), control.clone());
            async move { answer_call(&orch, &request, deadlines, control, rx).await }
        });
        tokio::time::sleep(ms(200)).await;
        call.abort();
        let _ = call.await;
        eventually(Duration::from_secs(5), || async {
            (detached_state(orch, &control.request_id).await.as_deref() == Some("running"))
                .then_some(())
        })
        .await
        .expect("the batch of a call whose transport closed is recorded as detached");
        let reason = orch
            .db
            .local
            .query_text(
                "SELECT reason FROM run_batch_detached WHERE request_id=?1",
                (control.request_id.clone(),),
            )
            .await
            .unwrap();
        assert_eq!(reason.as_deref(), Some(TRANSPORT_CLOSED));
        (control, tx)
    }
    async fn settled_verdict_and_output(orch: &Orchestrator, request_id: &str) -> (String, String) {
        eventually(Duration::from_secs(10), || async {
            (detached_state(orch, request_id).await.as_deref() == Some("settled")).then_some(())
        })
        .await
        .expect("the detached batch settles");
        orch.db
            .local
            .query_one(
                "SELECT verdict, output FROM run_batch_detached WHERE request_id=?1",
                (request_id.to_string(),),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap()
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_transport_closed_batch_settles_with_its_own_verdict_when_its_result_arrives() {
        let orch = env().await;
        carried_by_codex(&orch).await;
        let (control, tx) = a_call_whose_transport_closed(&orch).await;
        control.set_verdict("succeeded".to_string());
        deliver_and_expect_one_notice(&orch, &control.request_id, tx, "codex pin is current").await;
        let (verdict, _) = settled_verdict_and_output(&orch, &control.request_id).await;
        assert_eq!(verdict, "succeeded");
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_transport_closed_batch_stopped_while_queued_settles_never_placed_naming_its_hold() {
        let orch = env().await;
        let (control, tx) = a_call_whose_transport_closed(&orch).await;
        let _queued =
            orch.fleet
                .decline_for_provisioning_for_test(&control.request_id, "holder-request", 1);
        let row = detached::load(&orch.db.local, &control.request_id)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            detached::live_state(&orch, &row),
            detached::LiveState::Unplaced { .. }
        ));
        let refusal = reissue_refusal(&orch, &call_request(pin_status_payload()))
            .await
            .expect("an identical batch is still in flight");
        assert!(
            refusal.contains(&format!("already in flight as `{}`", row.handle())),
            "{refusal}"
        );
        assert!(
            refusal.contains("provisioning another cell for this project"),
            "{refusal}"
        );
        assert!(refusal.contains("holder-request"), "{refusal}");

        cairn_fleet::project_services::runs::BatchStop::stop(&*control, &orch);
        let _ = tx.send(batch_answer(&RunFailure::Cancelled(None).text()));
        let (verdict, output) = settled_verdict_and_output(&orch, &control.request_id).await;
        assert!(verdict.starts_with("it was never placed"), "{verdict}");
        assert!(
            verdict.contains("provisioning another cell for this project"),
            "{verdict}"
        );
        assert!(verdict.contains("holder-request"), "{verdict}");
        assert!(output.contains("none of its commands ran"), "{output}");
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_batch_stopped_before_admission_settles_never_placed_with_its_stage_wait() {
        let orch = env().await;
        let (control, tx) = a_call_whose_transport_closed(&orch).await;
        control.begin_placement(
            "waiting for the job's residency on bgsrv-mac: running `batch-1`".into(),
        );
        cairn_fleet::project_services::runs::BatchStop::stop(&*control, &orch);
        let _ = tx.send(batch_answer(&RunFailure::Cancelled(None).text()));
        let (verdict, _) = settled_verdict_and_output(&orch, &control.request_id).await;
        assert!(verdict.starts_with("it was never placed"), "{verdict}");
        assert!(verdict.contains("running `batch-1`"), "{verdict}");
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_transport_closed_batch_a_machine_claimed_settles_cancelled() {
        let orch = env().await;
        let (control, tx) = a_call_whose_transport_closed(&orch).await;
        let _claimed = orch
            .fleet
            .claim_job_command_for_test(&control.request_id, "job-1", 1);
        let row = detached::load(&orch.db.local, &control.request_id)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            detached::live_state(&orch, &row),
            detached::LiveState::Placed { .. }
        ));
        cairn_fleet::project_services::runs::BatchStop::stop(&*control, &orch);
        let _ = tx.send(batch_answer(&RunFailure::Cancelled(None).text()));
        let (verdict, _) = settled_verdict_and_output(&orch, &control.request_id).await;
        assert_eq!(verdict, "it was cancelled");
    }
    async fn real_placement_batch(orch: &Orchestrator) -> (RunBatchSettlement, ResolvedRunBatch) {
        let snapshot = json!({
            "recipe": {"id":"recipe", "name":"Recipe", "trigger":"manual", "nodes":[], "edges":[]},
            "agents": {"agent": {
                "id":"agent", "name":"Agent", "description":"Agent",
                "prompt":"prompt", "tools":[], "fence":"allow"
            }},
            "skills": {},
            "triggerContext": {"issueId":"i", "projectId":"p", "triggerType":"manual"},
            "delegatedPackets": [], "createdAt":1
        })
        .to_string();
        orch.db
            .local
            .execute(
                "UPDATE jobs SET agent_config_id='agent' WHERE id='job-1'",
                (),
            )
            .await
            .unwrap();
        orch.db
            .local
            .execute(
                "UPDATE executions SET snapshot=?1 WHERE id='e'",
                (snapshot,),
            )
            .await
            .unwrap();
        let (mut settlement, _) =
            batch_of(orch, ("true".into(), shell(None).1.unwrap()), true).await;
        settlement.commit_msg = Some("verify".into());
        let batch = ResolvedRunBatch {
            bucket_projection: None,
            scoped_tools: Vec::new(),
            output_owners: Vec::new(),
            request: settlement.request.clone(),
            run_context: settlement.run_context.clone(),
            resolved: vec![shell(None)],
            tool_use_id: "tool-1".into(),
            stop_on_error: true,
            originally_sequential: false,
            execution_residency: None,
            node_scratch: None,
            grant_widening: None,
        };
        (settlement, batch)
    }
    async fn park_real_placement(
        orch: &Orchestrator,
        control: &Arc<BatchControl>,
        mut placement: BatchPlacement,
        start: Option<tokio::sync::oneshot::Receiver<()>>,
    ) -> tokio::task::JoinHandle<()> {
        let (settlement, batch) = real_placement_batch(orch).await;
        placement.template.request_id = control.request_id.clone();
        let request = settlement.request.clone();
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(100),
            ms(300),
            ms(10_000),
            None,
        );
        let (tx, rx) = tokio::sync::oneshot::channel();
        let live = detached::LiveBatch::claim(control);
        let task_orch = orch.clone();
        let task_control = control.clone();
        let task = cairn_common::task::spawn(async move {
            let _live = live;
            if let Some(start) = start {
                start.await.unwrap();
            }
            let envelope = run_routed_batch(
                &task_orch,
                settlement,
                placement,
                batch,
                &task_control,
                deadlines,
            )
            .await;
            let _ = tx.send(BatchAnswer::from_envelope(envelope));
        });
        let text = answer_call(orch, &request, deadlines, control.clone(), rx).await;
        assert!(text.contains(RUN_BATCH_SUSPENDED_MARKER), "{text}");
        task
    }
    async fn assert_real_placement_cancelled(
        orch: &Orchestrator,
        control: &Arc<BatchControl>,
        task: tokio::task::JoinHandle<()>,
    ) {
        // WHY: the parked call's resolution waits out `SUSPEND_HANDOFF_GRACE`, so the cancel
        // needs the operator's own `CANCEL_SETTLE_WAIT`.
        let report = cancel::cancel_batch(
            orch,
            &orch.db.local,
            &control.request_id,
            "operator",
            cancel::CANCEL_SETTLE_WAIT,
        )
        .await;
        assert_eq!(report, cancel::CancelReport::CancelledBeforeGrant);
        tokio::time::timeout(ms(1_000), task)
            .await
            .unwrap()
            .unwrap();
        eventually(Duration::from_secs(5), || {
            tool_result_containing(orch, "cancelled by operator before placement")
        })
        .await
        .expect("the durable waiting call resumes naming the canceller before placement");
        assert!(
            control.never_placed().is_some(),
            "no machine claimed any command"
        );
        assert_eq!(
            control.settled_verdict().as_deref(),
            Some("it was cancelled")
        );
        assert!(
            durable_suspend::pending_run_batch_wait(&orch.db.local, &control.request_id)
                .await
                .unwrap()
                .is_none()
        );
        cairn_core::internal::runs::durable_suspend::reconcile(orch).await;
        assert_eq!(successor_turns(orch).await, 1);
        assert_eq!(tool_results_for_the_call(orch).await, 1);
        assert_eq!(run_batch_notices(orch).await, 0);
        assert!(!detached::batch_is_live(orch, &control.request_id));
        assert!(orch
            .fleet
            .claimed_executor_of(&control.request_id)
            .is_none());
        assert_eq!(
            count(
                orch,
                "SELECT COUNT(*) FROM run_batch_detached WHERE holds_branch=1 AND state IN ('parked','running')"
            )
            .await,
            0
        );
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn real_placement_stopped_before_any_attempt_resumes_its_call_once() {
        let orch = env().await;
        let control = BatchControl::new(true);
        let (start_tx, start_rx) = tokio::sync::oneshot::channel();
        let task = park_real_placement(&orch, &control, test_placement(true), Some(start_rx)).await;
        let release_control = control.clone();
        cairn_common::task::spawn(async move {
            release_control.stop_placement.stopped().await;
            start_tx.send(()).unwrap();
        });
        assert_real_placement_cancelled(&orch, &control, task).await;
        assert!(orch.fleet.snapshot().queued_requests.is_empty());
    }
    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial(job_home_occupancy)]
    async fn real_placement_cancel_during_residency_acquisition_retracts_the_home() {
        use cairn_common::executor_protocol::{ExecutorMessage, ResidencyHolder};
        let orch = env().await;
        let mut frames = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
        orch.fleet.set_update_hold_for_test("exec-a", true);
        let control = BatchControl::new(true);
        let mut placement = test_placement(true);
        placement.home_selector = Some(named("exec-a"));
        placement.environment = Some(JobEnvironment {
            db: orch.db.local.clone(),
            job_id: "job-1".into(),
            base_commit: "base".into(),
        });
        let task = park_real_placement(&orch, &control, placement, None).await;
        let home_request =
            cairn_fleet::execution_lifetime::residency_queue_entry_id(&ResidencyHolder::Job {
                job_id: "job-1".into(),
            });
        eventually(Duration::from_secs(5), || async {
            orch.fleet
                .snapshot()
                .queued_requests
                .iter()
                .any(|request| request.request_id == home_request)
                .then_some(())
        })
        .await
        .expect("the actual residency acquisition is queued behind the update hold");
        assert!(orch.fleet.claimed_executor_of(&home_request).is_none());
        assert!(
            durable_suspend::pending_run_batch_wait(&orch.db.local, &control.request_id)
                .await
                .unwrap()
                .is_some()
        );
        assert_real_placement_cancelled(&orch, &control, task).await;
        assert!(!orch
            .fleet
            .snapshot()
            .queued_requests
            .iter()
            .any(|request| request.request_id == home_request));
        orch.fleet.set_update_hold_for_test("exec-a", false);
        while let Ok(frame) = frames.try_recv() {
            assert!(
                !matches!(
                    frame,
                    ExecutorMessage::Offer { .. } | ExecutorMessage::ResidencyRequest { .. }
                ),
                "{frame:?}"
            );
        }
        assert!(orch.fleet.claimed_executor_of(&home_request).is_none());
    }
    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial(job_home_occupancy)]
    async fn real_placement_cancel_during_capacity_hold_does_not_retry() {
        use cairn_common::executor_protocol::{
            AdmissionRejectionReason, CellUnavailableReason, ExecutorMessage, ResidencyFailureKind,
            ResidencyResult,
        };
        let orch = env().await;
        let mut frames = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
        let control = BatchControl::new(true);
        let mut placement = test_placement(true);
        placement.home_selector = Some(named("exec-a"));
        placement.environment = Some(JobEnvironment {
            db: orch.db.local.clone(),
            job_id: "job-1".into(),
            base_commit: "base".into(),
        });
        let task = park_real_placement(&orch, &control, placement, None).await;
        let reply = async {
            loop {
                match frames.recv().await.unwrap() {
                    ExecutorMessage::Offer { entry_id, .. } => {
                        orch.fleet.handle_executor_message(
                            "exec-a",
                            1,
                            ExecutorMessage::Claim { entry_id },
                        );
                    }
                    ExecutorMessage::ResidencyRequest { correlation_id, .. } => {
                        orch.fleet.handle_executor_message(
                            "exec-a",
                            1,
                            ExecutorMessage::ResidencyResponse {
                                correlation_id,
                                result: ResidencyResult::Failed {
                                    kind: ResidencyFailureKind::Admission,
                                    diagnostic: "capacity acceptance refusal".into(),
                                    cell_outcome: Some(Box::new(CellOutcome::Unavailable {
                                        reason: CellUnavailableReason::AdmissionRejected {
                                            reason: AdmissionRejectionReason::QueueFull,
                                        },
                                        diagnostic: "capacity acceptance refusal".into(),
                                    })),
                                    contended: false,
                                },
                            },
                        );
                        break;
                    }
                    ExecutorMessage::DrainModeRequest { .. } => {}
                    other => panic!("unexpected acquisition frame: {other:?}"),
                }
            }
        };
        tokio::time::timeout(ms(5_000), reply).await.unwrap();
        eventually(Duration::from_secs(5), || async {
            control.unplaced().filter(|stage| {
                stage.starts_with("waiting for room:")
                    && stage.contains("capacity acceptance refusal")
            })
        })
        .await
        .expect("actual acquisition refusal reaches CapacityWait::hold");
        assert_real_placement_cancelled(&orch, &control, task).await;
        assert!(orch.fleet.snapshot().queued_requests.is_empty());
        while let Ok(frame) = frames.try_recv() {
            assert!(
                !matches!(
                    frame,
                    ExecutorMessage::Offer { .. } | ExecutorMessage::ResidencyRequest { .. }
                ),
                "{frame:?}"
            );
        }
        assert!(orch.fleet.snapshot().queued_requests.is_empty());
    }
    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial(job_home_occupancy)]
    async fn a_batch_whose_home_machine_is_gone_runs_on_a_machine_with_room_without_rejoining() {
        use cairn_common::executor_protocol::{CellUnavailableReason, ExecutorMessage};
        let orch = env().await;
        route_job_home_on(&orch, "exec-a").await;
        let mut frames = orch.fleet.attach_reported_machine_for_test("exec-b", &[]);
        let control = BatchControl::new(false);
        let mut placement = test_placement(false);
        placement.environment = Some(JobEnvironment {
            db: orch.db.local.clone(),
            job_id: "job-1".into(),
            base_commit: "base".into(),
        });
        placement.template.request_id = control.request_id.clone();
        placement.template.project_id = "p".into();
        placement.template.repository = RepositoryLocator::ColocatedPath {
            project_id: "p".into(),
            repository_id: "repo".into(),
            absolute_path: "/repo".into(),
        };
        placement.template.executor = None;
        placement.template.wait_horizon_unix_ms = u64::MAX;
        let (settlement, batch) = real_placement_batch(&orch).await;
        control.set_facts(BatchFacts {
            store_lock: settlement.store_lock.clone(),
            host: false,
            may_park: true,
            verdict_only: settlement.verdict_only,
            background: Background::Never,
        });
        control.set_persisted(settlement.persist(placement.residence));
        let task = {
            let orch = orch.clone();
            let control = control.clone();
            cairn_common::task::spawn(async move {
                place_and_run_batch(&orch, placement, batch, control).await
            })
        };
        let mut rejoins = 0;
        let machine = async {
            loop {
                match frames.recv().await.unwrap() {
                    ExecutorMessage::Offer { entry_id, .. } => {
                        let _ = orch.fleet.handle_executor_message(
                            "exec-b",
                            1,
                            ExecutorMessage::Claim { entry_id },
                        );
                    }
                    ExecutorMessage::ResidencyRequest { .. } => rejoins += 1,
                    ExecutorMessage::Granted { request, batch, .. } => {
                        let fence = batch.and_then(|batch| batch.execution_residency);
                        let _ = orch.fleet.handle_executor_message(
                            "exec-b",
                            1,
                            ExecutorMessage::Result {
                                request_id: request.request_id,
                                attempt_id: request.attempt_id,
                                outcome: CellOutcome::Unavailable {
                                    reason: CellUnavailableReason::Spawn,
                                    diagnostic: "ran on exec-b".into(),
                                },
                            },
                        );
                        return (fence, request.mutation_policy);
                    }
                    _ => {}
                }
            }
        };
        let (fence, policy) = tokio::time::timeout(ms(20_000), machine)
            .await
            .expect("the batch reached exec-b without waiting on exec-a");
        assert_eq!(fence, None, "it runs detached from the home");
        assert_eq!(policy, MutationPolicy::PureVerdict);
        assert_eq!(rejoins, 0, "nothing asked exec-b to rejoin a home");
        let attempts = tokio::time::timeout(ms(10_000), task)
            .await
            .expect("placement settles")
            .unwrap();
        let PlacedBatch::Cell(_, residence, notes) = attempts.placed else {
            panic!("the batch ran");
        };
        assert_eq!(residence, BatchResidence::Detached);
        let note = notes.ran_elsewhere.unwrap_or_default();
        assert!(
            note.contains("its job's environment on **exec-a**")
                && note.contains("exec-a is not connected"),
            "{note}"
        );
        assert_eq!(
            orch.fleet
                .residency_route_executor(&cairn_common::executor_protocol::ResidencyHolder::Job {
                    job_id: "job-1".into()
                })
                .as_deref(),
            Some("exec-a")
        );
    }

    async fn route_job_home_on(orch: &Orchestrator, executor_id: &str) {
        let request = cairn_core::internal::fleet::residency::job_residency_request(
            &orch.db.local,
            "job-1",
            "base",
            u64::MAX,
            0,
        )
        .await
        .expect("job-1 has a residence");
        orch.fleet
            .route_job_home_for_test(executor_id, "job-1", request.repository);
    }

    #[tokio::test]
    #[serial_test::serial(job_home_occupancy)]
    async fn a_batch_waiting_on_a_gone_home_moves_to_a_machine_that_attaches() {
        use cairn_common::executor_protocol::{CellUnavailableReason, ExecutorMessage};
        let orch = env().await;
        route_job_home_on(&orch, "exec-a").await;
        let control = BatchControl::new(false);
        let mut placement = test_placement(false);
        placement.environment = Some(JobEnvironment {
            db: orch.db.local.clone(),
            job_id: "job-1".into(),
            base_commit: "base".into(),
        });
        placement.template.request_id = control.request_id.clone();
        placement.template.project_id = "p".into();
        placement.template.repository = RepositoryLocator::ColocatedPath {
            project_id: "p".into(),
            repository_id: "repo".into(),
            absolute_path: "/repo".into(),
        };
        placement.template.executor = None;
        placement.template.wait_horizon_unix_ms = u64::MAX;
        let (settlement, batch) = real_placement_batch(&orch).await;
        control.set_facts(BatchFacts {
            store_lock: settlement.store_lock.clone(),
            host: false,
            may_park: true,
            verdict_only: settlement.verdict_only,
            background: Background::Never,
        });
        control.set_persisted(settlement.persist(placement.residence));
        let task = {
            let orch = orch.clone();
            let control = control.clone();
            cairn_common::task::spawn(async move {
                place_and_run_batch(&orch, placement, batch, control).await
            })
        };
        tokio::time::sleep(ms(3_000)).await;
        let waiting = control.unplaced();
        let mut frames = orch.fleet.attach_joining_machine_for_test("exec-b");
        let machine = async {
            loop {
                match frames.recv().await.unwrap() {
                    ExecutorMessage::Offer { entry_id, .. } => {
                        let _ = orch.fleet.handle_executor_message(
                            "exec-b",
                            1,
                            ExecutorMessage::Claim { entry_id },
                        );
                    }
                    ExecutorMessage::Granted { request, batch, .. } => {
                        let fence = batch.and_then(|batch| batch.execution_residency);
                        let _ = orch.fleet.handle_executor_message(
                            "exec-b",
                            1,
                            ExecutorMessage::Result {
                                request_id: request.request_id,
                                attempt_id: request.attempt_id,
                                outcome: CellOutcome::Unavailable {
                                    reason: CellUnavailableReason::Spawn,
                                    diagnostic: "ran on exec-b".into(),
                                },
                            },
                        );
                        return fence;
                    }
                    _ => {}
                }
            }
        };
        let Ok(fence) = tokio::time::timeout(ms(20_000), machine).await else {
            panic!(
                "the batch stayed on its gone home; waiting before exec-b: {waiting:?}, now: {:?}",
                control.unplaced()
            );
        };
        assert_eq!(fence, None, "it runs detached from the home");
        let attempts = tokio::time::timeout(ms(10_000), task)
            .await
            .expect("placement settles")
            .unwrap();
        let PlacedBatch::Cell(_, residence, _) = attempts.placed else {
            panic!("the batch ran");
        };
        assert_eq!(residence, BatchResidence::Detached);
    }

    #[tokio::test]
    #[serial_test::serial(job_home_occupancy)]
    async fn a_batch_waiting_away_from_a_gone_home_rejoins_it_when_it_returns_first() {
        use cairn_common::executor_protocol::{
            CellUnavailableReason, ExecutorMessage, ResidencyOperation, ResidencyResult,
        };
        let orch = env().await;
        route_job_home_on(&orch, "exec-a").await;
        let mut full = orch.fleet.attach_reported_machine_for_test("exec-b", &[]);
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let declining = {
            let orch = orch.clone();
            let seen = seen.clone();
            cairn_common::task::spawn(async move {
                while let Some(frame) = full.recv().await {
                    let label: String = format!("exec-b {frame:?}").chars().take(160).collect();
                    seen.lock().unwrap().push(label);
                    match frame {
                        ExecutorMessage::Offer { entry_id, .. } => {
                            let _ = orch.fleet.handle_executor_message(
                                "exec-b",
                                1,
                                ExecutorMessage::Decline {
                                    entry_id,
                                    reason:
                                        cairn_common::executor_protocol::DeclineReason::Capacity,
                                    detail: Some("full".into()),
                                    disk: None,
                                },
                            );
                        }
                        ExecutorMessage::Granted { .. } => return true,
                        _ => {}
                    }
                }
                false
            })
        };
        let control = BatchControl::new(true);
        let mut placement = test_placement(true);
        placement.environment = Some(JobEnvironment {
            db: orch.db.local.clone(),
            job_id: "job-1".into(),
            base_commit: "base".into(),
        });
        placement.template.request_id = control.request_id.clone();
        placement.template.project_id = "p".into();
        placement.template.repository = RepositoryLocator::ColocatedPath {
            project_id: "p".into(),
            repository_id: "repo".into(),
            absolute_path: "/repo".into(),
        };
        placement.template.executor = None;
        placement.template.resource_reservation.memory_bytes = 8 << 30;
        placement.template.wait_horizon_unix_ms = u64::MAX;
        let (settlement, batch) = real_placement_batch(&orch).await;
        control.set_facts(BatchFacts {
            store_lock: settlement.store_lock.clone(),
            host: false,
            may_park: true,
            verdict_only: settlement.verdict_only,
            background: Background::Never,
        });
        control.set_persisted(settlement.persist(placement.residence));
        let task = {
            let orch = orch.clone();
            let control = control.clone();
            cairn_common::task::spawn(async move {
                place_and_run_batch(&orch, placement, batch, control).await
            })
        };
        tokio::time::sleep(ms(1_500)).await;
        let mut frames = orch.fleet.attach_joining_machine_for_test("exec-a");
        let mut repository = None;
        let machine = async {
            loop {
                let frame = frames.recv().await.unwrap();
                let label: String = format!("exec-a {frame:?}").chars().take(160).collect();
                seen.lock().unwrap().push(label);
                match frame {
                    ExecutorMessage::Offer { entry_id, .. } => {
                        let _ = orch.fleet.handle_executor_message(
                            "exec-a",
                            1,
                            ExecutorMessage::Claim { entry_id },
                        );
                    }
                    ExecutorMessage::ResidencyRequest {
                        correlation_id,
                        operation,
                        ..
                    } => {
                        if let ResidencyOperation::Acquire { request } = operation {
                            repository = Some(request.repository);
                        }
                        let mut cell = cairn_core::internal::fleet::Fleet::job_home_cell_for_test(
                            "exec-a",
                            "job-1",
                            "incarnation-1",
                        );
                        if let (Some(residency), Some(repository)) =
                            (cell.residency.as_mut(), repository.clone())
                        {
                            residency.repository = repository;
                        }
                        let _ = orch.fleet.handle_executor_message(
                            "exec-a",
                            1,
                            ExecutorMessage::ResidencyResponse {
                                correlation_id,
                                result: ResidencyResult::State { cell },
                            },
                        );
                    }
                    ExecutorMessage::Granted { request, batch, .. } => {
                        let fence = batch.and_then(|batch| batch.execution_residency);
                        let _ = orch.fleet.handle_executor_message(
                            "exec-a",
                            1,
                            ExecutorMessage::Result {
                                request_id: request.request_id,
                                attempt_id: request.attempt_id,
                                outcome: CellOutcome::Unavailable {
                                    reason: CellUnavailableReason::Spawn,
                                    diagnostic: "ran on exec-a".into(),
                                },
                            },
                        );
                        return fence;
                    }
                    _ => {}
                }
            }
        };
        let mut task = task;
        let fence = tokio::select! {
            fence = machine => fence,
            finished = &mut task => {
                let placed = match finished.unwrap().placed {
                    PlacedBatch::Cell(outcome, residence, _) => format!("cell {residence:?} {outcome:?}"),
                    PlacedBatch::Refused(text) => format!("refused: {text}"),
                    PlacedBatch::NoEnvironment(text) => format!("no environment: {text}"),
                    PlacedBatch::NoRoom(text) => format!("no room: {text}"),
                };
                panic!(
                    "placement ended before the home was rejoined: {placed}; frames:\n{}",
                    seen.lock().unwrap().join("\n")
                );
            }
            _ = tokio::time::sleep(ms(20_000)) => panic!(
                "the batch did not rejoin its returning home; waiting: {:?}; entries: {:?}; frames:\n{}",
                control.unplaced(),
                orch.fleet.waiting_entries_for_test(&control.request_id),
                seen.lock().unwrap().join("\n")
            ),
        };
        assert!(
            fence.is_some(),
            "granted on its home under the home's fence"
        );
        declining.abort();
        assert!(
            !seen
                .lock()
                .unwrap()
                .iter()
                .any(|frame| frame.starts_with("exec-b Granted")),
            "nothing was granted on the full machine"
        );
        let attempts = tokio::time::timeout(ms(10_000), task)
            .await
            .expect("placement settles")
            .unwrap();
        let PlacedBatch::Cell(_, residence, notes) = attempts.placed else {
            panic!("the batch ran");
        };
        assert_eq!(residence, BatchResidence::Home);
        assert_eq!(notes.ran_elsewhere, None);
    }

    fn busy_room() -> cairn_common::executor_protocol::AnnouncedRoom {
        use cairn_common::executor_protocol::{
            Allowance, AnnouncedRoom, CompileSlots, DeclineReason, DiskRoom, MemoryRoom,
            RoomClosure, RoomScope,
        };
        const GIB: u64 = 1 << 30;
        AnnouncedRoom {
            standing: Default::default(),
            slots: CompileSlots::of(64),
            compiling: 1,
            test_cores: 0,
            cores: Allowance {
                limit: 64,
                committed: 64,
            },
            memory: Some(MemoryRoom {
                available_bytes: 512 * GIB,
                owed_bytes: 0,
                total_bytes: 512 * GIB,
            }),
            memory_budget: None,
            disk: Some(DiskRoom {
                free_bytes: 10_000 * GIB,
                watermark_bytes: GIB,
                reserved_bytes: 0,
                inodes: None,
            }),
            disk_budget: None,
            reclaimable_memory_bytes: 0,
            alone: None,
            provisioning: Vec::new(),
            cell_room: None,
            holds: Vec::new(),
            closures: vec![RoomClosure {
                scope: RoomScope::Everything,
                reason: DeclineReason::Capacity,
                detail: None,
                disk: None,
                conditions: Vec::new(),
            }],
            transient_work: Some(1),
        }
    }

    #[derive(Clone, Copy, PartialEq)]
    enum AfterRelease {
        PeerRunsIt,
        HomeFreesFirst,
        LastPeerDisconnects,
    }

    async fn run_on(
        orch: &Orchestrator,
        id: &str,
        frames: &mut tokio::sync::mpsc::UnboundedReceiver<
            cairn_common::executor_protocol::ExecutorMessage,
        >,
    ) {
        use cairn_common::executor_protocol::{CellUnavailableReason, ExecutorMessage};
        loop {
            match frames.recv().await.unwrap() {
                ExecutorMessage::Offer { entry_id, .. } => {
                    orch.fleet
                        .handle_executor_message(id, 1, ExecutorMessage::Claim { entry_id });
                }
                ExecutorMessage::Granted { request, .. } => {
                    assert_eq!(request.pinned_executor_id, None);
                    assert_eq!(request.pin_basis, None);
                    assert_eq!(
                        request.placement_mobility,
                        cairn_common::executor_protocol::PlacementMobility::SpillEligible
                    );
                    orch.fleet.handle_executor_message(
                        id,
                        1,
                        ExecutorMessage::Result {
                            request_id: request.request_id,
                            attempt_id: request.attempt_id,
                            outcome: CellOutcome::Unavailable {
                                reason: CellUnavailableReason::Spawn,
                                diagnostic: format!("ran on {id}"),
                            },
                        },
                    );
                    return;
                }
                _ => {}
            }
        }
    }

    async fn released_hermetic_batch(then: AfterRelease) {
        use cairn_common::executor_protocol::{DeclineReason, ExecutorMessage};
        let orch = env().await;
        let mut home = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
        let mut peer = orch.fleet.attach_reported_machine_for_test("exec-b", &[]);
        orch.fleet.record_room("exec-a", 1, 2, busy_room());
        orch.fleet.record_room("exec-b", 1, 2, busy_room());

        let control = BatchControl::new(false);
        let mut placement = test_placement(false);
        placement.template.request_id = control.request_id.clone();
        placement.template.project_id = "p".into();
        placement.template.repository = RepositoryLocator::ColocatedPath {
            project_id: "p".into(),
            repository_id: "repo".into(),
            absolute_path: "/repo".into(),
        };
        placement.template.executor = None;
        placement.template.resource_reservation.memory_bytes = 8 << 30;
        placement.template.wait_horizon_unix_ms = u64::MAX;
        placement.go_hermetic(
            &crate::handlers::run::testing::busy_home(),
            Some("exec-a".into()),
            Some("exec-a"),
        );
        let (settlement, batch) = real_placement_batch(&orch).await;
        control.set_facts(BatchFacts {
            store_lock: settlement.store_lock.clone(),
            host: false,
            may_park: true,
            verdict_only: settlement.verdict_only,
            background: Background::Never,
        });
        control.set_persisted(settlement.persist(placement.residence));

        let entries = || orch.fleet.waiting_entries_for_test(&control.request_id);
        let waits_unpinned_on = |machine: &'static str| {
            let entries = &entries;
            async move {
                eventually(ms(5_000), || async {
                    let now = entries();
                    (now.len() == 1
                        && now[0].contains("pinned None warm home None")
                        && now[0].contains(machine))
                    .then_some(())
                })
                .await
                .unwrap_or_else(|| panic!("not waiting unpinned on {machine}: {:?}", entries()));
            }
        };
        let machines = async {
            eventually(ms(5_000), || async {
                entries()
                    .iter()
                    .any(|entry| entry.contains("warm home Some(\"exec-a\")"))
                    .then_some(())
            })
            .await
            .expect("the hermetic attempt queues on its busy warm home");
            orch.fleet.announce_room_for_test("exec-b", 1);
            if then == AfterRelease::PeerRunsIt {
                run_on(&orch, "exec-b", &mut peer).await;
                return;
            }
            let entry_id = loop {
                if let ExecutorMessage::Offer { entry_id, .. } = peer.recv().await.unwrap() {
                    break entry_id;
                }
            };
            orch.fleet.record_room("exec-b", 1, 4, busy_room());
            orch.fleet.handle_executor_message(
                "exec-b",
                1,
                ExecutorMessage::Decline {
                    entry_id,
                    reason: DeclineReason::Capacity,
                    detail: None,
                    disk: None,
                },
            );
            orch.fleet.record_room("exec-b", 1, 5, busy_room());
            waits_unpinned_on("candidates [\"exec-b\"]").await;
            if then == AfterRelease::LastPeerDisconnects {
                peer.close();
                orch.fleet.record_room("exec-a", 1, 3, busy_room());
                waits_unpinned_on("exec-a").await;
            }
            orch.fleet.announce_room_for_test("exec-a", 1);
            run_on(&orch, "exec-a", &mut home).await;
        };
        let (attempts, ()) = tokio::time::timeout(ms(20_000), async {
            tokio::join!(
                place_and_run_batch(&orch, placement, batch, control.clone()),
                machines,
            )
        })
        .await
        .unwrap_or_else(|_| panic!("the released batch never ran: {:?}", entries()));
        let PlacedBatch::Cell(outcome, residence, notes) = attempts.placed else {
            panic!("the batch must run");
        };
        assert_eq!(residence, BatchResidence::Detached);
        let ran_on = match then {
            AfterRelease::PeerRunsIt => "ran on exec-b",
            _ => "ran on exec-a",
        };
        assert!(
            matches!(&*outcome, CellOutcome::Unavailable { diagnostic, .. } if diagnostic == ran_on),
            "{outcome:?}"
        );
        let note = notes.ran_elsewhere;
        if then == AfterRelease::PeerRunsIt {
            assert!(
                note.as_deref().is_some_and(|note| note.contains("exec-a")),
                "{note:?}"
            );
        } else {
            assert_eq!(note, None);
        }
        assert!(entries().is_empty());
    }

    #[tokio::test]
    async fn a_hermetic_batch_released_from_its_warm_machine_runs_unpinned_on_a_peer() {
        released_hermetic_batch(AfterRelease::PeerRunsIt).await;
    }

    #[tokio::test]
    async fn a_released_hermetic_batch_returns_unpinned_when_its_warm_machine_frees_first() {
        released_hermetic_batch(AfterRelease::HomeFreesFirst).await;
    }

    #[tokio::test]
    async fn a_released_hermetic_batch_waits_unpinned_when_its_last_peer_disconnects() {
        released_hermetic_batch(AfterRelease::LastPeerDisconnects).await;
    }

    #[tokio::test]
    #[serial_test::serial(job_home_occupancy)]
    async fn a_batch_released_from_a_busy_home_rejoins_it_when_peers_are_full() {
        use cairn_common::executor_protocol::{
            CellUnavailableReason, DeclineReason, ExecutorMessage, ResidencyOperation,
            ResidencyResult,
        };

        let orch = env().await;
        route_job_home_on(&orch, "exec-a").await;
        let mut home = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
        let mut peer = orch.fleet.attach_reported_machine_for_test("exec-b", &[]);
        orch.fleet.record_room("exec-a", 1, 2, busy_room());
        orch.fleet.record_room("exec-b", 1, 2, busy_room());
        let home_reopened = std::cell::Cell::new(false);

        let control = BatchControl::new(true);
        let mut placement = test_placement(true);
        placement.environment = Some(JobEnvironment {
            db: orch.db.local.clone(),
            job_id: "job-1".into(),
            base_commit: "base".into(),
        });
        placement.template.request_id = control.request_id.clone();
        placement.template.project_id = "p".into();
        placement.template.repository = RepositoryLocator::ColocatedPath {
            project_id: "p".into(),
            repository_id: "repo".into(),
            absolute_path: "/repo".into(),
        };
        placement.template.executor = None;
        placement.template.resource_reservation.memory_bytes = 8 << 30;
        placement.template.wait_horizon_unix_ms = u64::MAX;
        let (settlement, batch) = real_placement_batch(&orch).await;
        control.set_facts(BatchFacts {
            store_lock: settlement.store_lock.clone(),
            host: false,
            may_park: true,
            verdict_only: settlement.verdict_only,
            background: Background::Never,
        });
        control.set_persisted(settlement.persist(placement.residence));

        let peer_loses_room = async {
            eventually(ms(5_000), || async {
                orch.fleet
                    .waiting_entries_for_test(&control.request_id)
                    .iter()
                    .any(|entry| entry.contains("warm home Some(\"exec-a\")"))
                    .then_some(())
            })
            .await
            .expect("the attempt queues on its busy warm home");
            orch.fleet.announce_room_for_test("exec-b", 1);
            loop {
                match peer.recv().await.unwrap() {
                    ExecutorMessage::Offer { entry_id, .. } => {
                        orch.fleet.record_room("exec-b", 1, 4, busy_room());
                        orch.fleet.handle_executor_message(
                            "exec-b",
                            1,
                            ExecutorMessage::Decline {
                                entry_id,
                                reason: DeclineReason::Capacity,
                                detail: None,
                                disk: None,
                            },
                        );
                        orch.fleet.record_room("exec-b", 1, 5, busy_room());
                        break;
                    }
                    ExecutorMessage::Granted { .. } => panic!("the peer must not run the batch"),
                    _ => {}
                }
            }
            assert!(
                orch.fleet
                    .waiting_entries_for_test(&control.request_id)
                    .iter()
                    .any(|entry| entry.contains(
                        "pinned None warm home None candidates [\"exec-b\"] in core true"
                    )),
                "the released attempt waits detached on the full peer"
            );
            home_reopened.set(true);
            orch.fleet.announce_room_for_test("exec-a", 1);
        };

        let run_on_home = async {
            let mut repository = None;
            let mut acquires = 0;
            loop {
                match home.recv().await.unwrap() {
                    ExecutorMessage::ResidencyRequest {
                        correlation_id,
                        operation,
                        ..
                    } => {
                        if let ResidencyOperation::Acquire { request } = operation {
                            repository = Some(request.repository);
                            acquires += 1;
                        }
                        let incarnation = format!("incarnation-{acquires}");
                        let mut cell = cairn_core::internal::fleet::Fleet::job_home_cell_for_test(
                            "exec-a",
                            "job-1",
                            &incarnation,
                        );
                        cell.residency.as_mut().unwrap().repository = repository
                            .clone()
                            .expect("home acquisition supplies the repository");
                        orch.fleet.handle_executor_message(
                            "exec-a",
                            1,
                            ExecutorMessage::ResidencyResponse {
                                correlation_id,
                                result: ResidencyResult::State { cell },
                            },
                        );
                    }
                    ExecutorMessage::Offer { entry_id, .. } => {
                        orch.fleet.handle_executor_message(
                            "exec-a",
                            1,
                            ExecutorMessage::Claim { entry_id },
                        );
                    }
                    ExecutorMessage::Granted { request, batch, .. } => {
                        assert!(
                            home_reopened.get(),
                            "no home grant before the peer loses room"
                        );
                        assert!(acquires >= 2, "return reacquires the home");
                        let fence = batch
                            .and_then(|batch| batch.execution_residency)
                            .expect("the returned grant carries a residency fence");
                        assert_eq!(fence.incarnation_id, format!("incarnation-{acquires}"));
                        orch.fleet.handle_executor_message(
                            "exec-a",
                            1,
                            ExecutorMessage::Result {
                                request_id: request.request_id,
                                attempt_id: request.attempt_id,
                                outcome: CellOutcome::Unavailable {
                                    reason: CellUnavailableReason::Spawn,
                                    diagnostic: "ran on exec-a".into(),
                                },
                            },
                        );
                        break;
                    }
                    _ => {}
                }
            }
        };

        let (attempts, (), ()) = tokio::time::timeout(ms(10_000), async {
            tokio::join!(
                place_and_run_batch(&orch, placement, batch, control.clone()),
                peer_loses_room,
                run_on_home,
            )
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "the batch did not run on its freed home; waiting: {:?}; entries: {:?}",
                control.unplaced(),
                orch.fleet.waiting_entries_for_test(&control.request_id),
            )
        });
        let PlacedBatch::Cell(_, residence, notes) = attempts.placed else {
            panic!("the batch must run on its home");
        };
        assert_eq!(residence, BatchResidence::Home);
        assert_eq!(notes.ran_elsewhere, None);
    }

    #[tokio::test]
    #[serial_test::serial(job_home_occupancy)]
    async fn a_batch_refused_on_a_superseded_residency_runs_under_the_current_one() {
        use cairn_common::executor_protocol::{
            CellUnavailableReason, ExecutorMessage, ResidencyOperation, ResidencyResult,
        };
        let orch = env().await;
        let mut frames = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
        let control = BatchControl::new(true);
        let mut placement = test_placement(true);
        placement.home_selector = Some(named("exec-a"));
        placement.environment = Some(JobEnvironment {
            db: orch.db.local.clone(),
            job_id: "job-1".into(),
            base_commit: "base".into(),
        });
        placement.template.request_id = control.request_id.clone();
        placement.template.project_id = "p".into();
        placement.template.repository = RepositoryLocator::ColocatedPath {
            project_id: "p".into(),
            repository_id: "repo".into(),
            absolute_path: "/repo".into(),
        };
        placement.template.executor = Some(named("exec-a"));
        placement.template.wait_horizon_unix_ms = u64::MAX;
        let (settlement, batch) = real_placement_batch(&orch).await;
        // WHY: mirrors what `run_routed_batch` installs before placement, so the grant has a
        // settlement to bind.
        control.set_facts(BatchFacts {
            store_lock: settlement.store_lock.clone(),
            host: false,
            may_park: true,
            verdict_only: settlement.verdict_only,
            background: Background::Never,
        });
        control.set_persisted(settlement.persist(placement.residence));
        let task = {
            let orch = orch.clone();
            let control = control.clone();
            cairn_common::task::spawn(async move {
                place_and_run_batch(&orch, placement, batch, control).await
            })
        };
        let mut incarnation = "incarnation-1";
        let mut repository = None;
        let mut granted = Vec::new();
        let mut seen: Vec<String> = Vec::new();
        let machine = async {
            loop {
                let frame = frames.recv().await.unwrap();
                let label = format!("{frame:?}");
                seen.push(label.chars().take(160).collect());
                match frame {
                    ExecutorMessage::Offer { entry_id, .. } => {
                        let _ = orch.fleet.handle_executor_message(
                            "exec-a",
                            1,
                            ExecutorMessage::Claim { entry_id },
                        );
                    }
                    ExecutorMessage::ResidencyRequest {
                        correlation_id,
                        operation,
                        ..
                    } => {
                        if let ResidencyOperation::Acquire { request } = operation {
                            repository = Some(request.repository);
                        }
                        let mut cell = cairn_core::internal::fleet::Fleet::job_home_cell_for_test(
                            "exec-a",
                            "job-1",
                            incarnation,
                        );
                        if let (Some(residency), Some(repository)) =
                            (cell.residency.as_mut(), repository.clone())
                        {
                            residency.repository = repository;
                        }
                        let _ = orch.fleet.handle_executor_message(
                            "exec-a",
                            1,
                            ExecutorMessage::ResidencyResponse {
                                correlation_id,
                                result: ResidencyResult::State { cell },
                            },
                        );
                    }
                    ExecutorMessage::Granted { request, batch, .. } => {
                        granted.push(
                            batch
                                .and_then(|batch| batch.execution_residency)
                                .map(|fence| fence.incarnation_id),
                        );
                        let outcome = if granted.len() == 1 {
                            incarnation = "incarnation-2";
                            CellOutcome::Unavailable {
                                reason: CellUnavailableReason::ResidencySuperseded,
                                diagnostic: "replaced".into(),
                            }
                        } else {
                            CellOutcome::Unavailable {
                                reason: CellUnavailableReason::Spawn,
                                diagnostic: "reached the current home".into(),
                            }
                        };
                        let _ = orch.fleet.handle_executor_message(
                            "exec-a",
                            1,
                            ExecutorMessage::Result {
                                request_id: request.request_id,
                                attempt_id: request.attempt_id,
                                outcome,
                            },
                        );
                        if granted.len() == 2 {
                            break;
                        }
                    }
                    _ => {}
                }
            }
        };
        let mut task = task;
        let early = tokio::select! {
            _ = machine => None,
            finished = &mut task => Some(finished.unwrap()),
            _ = tokio::time::sleep(ms(20_000)) => panic!("the batch was not granted again in time"),
        };
        if let Some(attempts) = early {
            let placed = match attempts.placed {
                PlacedBatch::Cell(outcome, ..) => format!("cell {outcome:?}"),
                PlacedBatch::Refused(text) => format!("refused: {text}"),
                PlacedBatch::NoEnvironment(text) => format!("no environment: {text}"),
                PlacedBatch::NoRoom(text) => format!("no room: {text}"),
            };
            panic!(
                "placement ended before the second grant: {placed}; granted {granted:?}, frames:\n{}",
                seen.join("\n")
            );
        }
        let attempts = tokio::time::timeout(ms(10_000), task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            granted,
            vec![
                Some("incarnation-1".to_string()),
                Some("incarnation-2".to_string())
            ],
            "the second attempt carries the current residency's fence"
        );
        let PlacedBatch::Cell(outcome, residence, _) = attempts.placed else {
            panic!("the batch was not placed");
        };
        assert_eq!(residence, BatchResidence::Home);
        assert!(
            matches!(
                &*outcome,
                CellOutcome::Unavailable { diagnostic, .. } if diagnostic == "reached the current home"
            ),
            "{outcome:?}"
        );
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn real_placement_cancel_while_command_queued_on_update_resumes_once() {
        use cairn_common::executor_protocol::ExecutorMessage;
        let orch = env().await;
        let mut frames = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
        orch.fleet.set_update_hold_for_test("exec-a", true);
        let control = BatchControl::new(true);
        let mut placement = test_placement(true);
        placement.template.project_id = "p".into();
        placement.template.repository = RepositoryLocator::ScratchOnly {
            owner_id: "job-1".into(),
        };
        placement.template.executor = Some(named("exec-a"));
        placement.template.pinned_executor_id = Some("exec-a".into());
        let task = park_real_placement(&orch, &control, placement, None).await;
        eventually(Duration::from_secs(5), || async {
            orch.fleet
                .snapshot()
                .queued_requests
                .iter()
                .any(|request| request.request_id == control.request_id)
                .then_some(())
        })
        .await
        .expect("the actual command is queued unclaimed behind the update hold");
        assert!(orch
            .fleet
            .claimed_executor_of(&control.request_id)
            .is_none());
        assert_real_placement_cancelled(&orch, &control, task).await;
        orch.fleet.set_update_hold_for_test("exec-a", false);
        assert!(orch.fleet.snapshot().queued_requests.is_empty());
        while let Ok(frame) = frames.try_recv() {
            assert!(
                !matches!(
                    frame,
                    ExecutorMessage::Offer { .. } | ExecutorMessage::Granted { .. }
                ),
                "{frame:?}"
            );
        }
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_cancel_after_the_upload_was_observed_leaves_the_result_to_settle() {
        let orch = env().await;
        let control = BatchControl::new(true);
        let finish = park_simulated_batch(&orch, "tool-1", &control).await;
        orch.fleet
            .observe_result_upload(&control.request_id, "attempt-1", Some(12_000_000));

        let report = cancel::cancel_batch(
            &orch,
            &orch.db.local,
            &control.request_id,
            BUILDER,
            Duration::from_secs(5),
        )
        .await;
        assert_eq!(report, cancel::CancelReport::AlreadySettling);
        assert!(!control.stop_placement.is_stopped());
        assert!(!orch.fleet.was_retired_for_test(&control.request_id));
        assert_eq!(control.cancelled_detail(), None);
        assert!(
            detached::load(&orch.db.local, &control.request_id)
                .await
                .unwrap()
                .is_none(),
            "a late cancel writes no row for a parked call"
        );

        let _ = finish.send("cargo nextest run: ok\n\n\u{2713} Committed changes (abc1234)".into());
        let resumed = eventually(Duration::from_secs(10), || {
            tool_result_containing(&orch, "Committed changes (abc1234)")
        })
        .await
        .expect("the call resumes with the batch's own result");
        assert!(!resumed.contains(RUN_CANCELLED), "{resumed}");
        assert_eq!(
            run_batch_notices(&orch).await,
            0,
            "the result is delivered once"
        );
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn the_last_finished_item_names_the_publishing_phase() {
        let orch = env().await;
        let control = BatchControl::new(true);
        let _live = detached::LiveBatch::claim(&control);
        let now = chrono::Utc::now().timestamp_millis();
        let parallel = BatchControl::new(true);
        parallel.set_items(vec!["cargo fmt".into(), "cargo test".into()]);
        parallel.item_started(0, now);
        parallel.item_started(1, now);
        parallel.item_finished(0, false);
        assert!(
            !parallel.commands_ended(),
            "a parallel batch runs on past a failure"
        );
        let stopping = BatchControl::new(true);
        stopping.set_items(vec!["cargo fmt".into(), "cargo test".into()]);
        stopping.set_stops_at_first_failure(true);
        stopping.item_started(0, now);
        stopping.item_finished(0, true);
        assert!(!stopping.commands_ended(), "one item is still to run");
        stopping.item_started(1, now);
        stopping.item_finished(1, false);
        assert!(
            stopping.commands_ended(),
            "its failure was its last command"
        );
        let early = BatchControl::new(true);
        early.set_items(vec!["cargo fmt".into(), "cargo test".into()]);
        early.set_stops_at_first_failure(true);
        early.item_started(0, now);
        early.item_finished(0, false);
        assert!(early.commands_ended(), "the skipped item never reports");

        control.set_items(vec!["cargo fmt".into(), "cargo test".into()]);
        control.item_started(0, now);
        control.item_finished(0, true);
        assert!(!control.commands_ended(), "one item is still to run");
        control.item_started(1, now);
        control.item_finished(1, true);
        let since = match control.progress(&orch.fleet) {
            detached::BatchProgress::Publishing {
                delta_bytes: None,
                since_ms,
            } => since_ms,
            other => panic!("{other:?}"),
        };
        orch.fleet
            .observe_result_upload(&control.request_id, "attempt-1", Some(5_000_000));
        assert_eq!(
            control.progress(&orch.fleet),
            detached::BatchProgress::Publishing {
                delta_bytes: Some(5_000_000),
                since_ms: since,
            }
        );
        let report = cancel::cancel_batch(
            &orch,
            &orch.db.local,
            &control.request_id,
            "operator",
            Duration::ZERO,
        )
        .await;
        assert_eq!(report, cancel::CancelReport::AlreadySettling);
        assert!(!control.stop_placement.is_stopped());
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_lost_attempts_upload_leaves_its_retry_cancellable() {
        let orch = env().await;
        let control = BatchControl::new(true);
        let _live = detached::LiveBatch::claim(&control);
        control.set_items(vec!["cargo test".into()]);
        let now = chrono::Utc::now().timestamp_millis();
        assert_eq!(control.begin_attempt("attempt-1"), None);
        control.item_started(0, now);
        control.item_finished(0, true);
        orch.fleet
            .observe_result_upload(&control.request_id, "attempt-1", Some(1_000_000));
        assert!(control.commands_ended());
        orch.fleet
            .retire_attempt_publication(&control.request_id, "attempt-1");

        assert_eq!(control.begin_attempt("attempt-2"), None);
        assert!(!control.commands_ended());
        assert!(!orch.fleet.request_is_publishing(&control.request_id));
        detached::note_publishing(
            &control.request_id,
            &cairn_core::internal::fleet::ObservedPublication {
                attempt_id: "attempt-1".into(),
                delta_bytes: Some(1_000_000),
                since_ms: now,
            },
        );
        assert!(
            !control.commands_ended(),
            "a lost attempt's upload is not this one's"
        );
        control.item_started(0, now);
        let report = cancel::cancel_batch(
            &orch,
            &orch.db.local,
            &control.request_id,
            "operator",
            Duration::ZERO,
        )
        .await;
        assert_eq!(report, cancel::CancelReport::Stopped { settled: false });
        assert!(control.stop_placement.is_stopped());

        control.record_late_cancel("operator", "left to publish".into());
        assert_eq!(
            control.begin_attempt("attempt-3").as_deref(),
            Some("operator"),
            "a cancel left to a lost attempt cancels its retry"
        );
        assert_eq!(control.late_cancel_note(), None);
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn an_upload_seen_after_a_cancel_names_the_phase_and_the_cancelled_result_names_the_cancel(
    ) {
        let orch = env().await;
        let control = BatchControl::new(true);
        let _live = detached::LiveBatch::claim(&control);
        let _claimed = orch
            .fleet
            .claim_job_command_for_test(&control.request_id, "job-1", 1);
        let report = cancel::cancel_batch(
            &orch,
            &orch.db.local,
            &control.request_id,
            "operator",
            Duration::ZERO,
        )
        .await;
        assert_eq!(report, cancel::CancelReport::Stopped { settled: false });
        assert!(control.stop_placement.is_stopped());

        let attempt_id = format!("{}-attempt", control.request_id);
        orch.fleet
            .observe_result_upload(&control.request_id, &attempt_id, Some(3_000_000));
        assert!(
            control.begin_settling(),
            "a principal's cancel never closes the settle gate"
        );
        let text = settled_failure_text(
            "r",
            &CellOutcome::Cancelled {
                request_id: control.request_id.clone(),
                attempt_id,
            },
            None,
            control.commits,
            routed_cancel_detail(&control, false),
            &PlacementNotes::default(),
        )
        .unwrap();
        assert!(text.contains("cancelled by operator at "), "{text}");
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn cancelling_a_queued_batch_says_nothing_ran_and_who_cancelled_it() {
        let orch = env().await;
        let (control, tx) = a_call_whose_transport_closed(&orch).await;
        control.begin_placement(
            "waiting for the job's residency on bgsrv-mac: running `batch-1`".into(),
        );
        let (_finish, finish_rx) = tokio::sync::oneshot::channel();
        simulated_routed_batch(control.clone(), tx, finish_rx);

        let report = cancel::cancel_batch(
            &orch,
            &orch.db.local,
            &control.request_id,
            "operator",
            cancel::CANCEL_SETTLE_WAIT,
        )
        .await;
        assert_eq!(report, cancel::CancelReport::CancelledBeforeGrant);
        let (verdict, output) = settled_verdict_and_output(&orch, &control.request_id).await;
        assert!(verdict.starts_with("it was never placed"), "{verdict}");
        assert!(output.contains("cancelled by operator"), "{output}");
        assert_eq!(
            count(
                &orch,
                "SELECT COUNT(*) FROM sessions WHERE id='session-1' AND status='open'"
            )
            .await,
            1
        );
        assert_eq!(
            count(
                &orch,
                "SELECT COUNT(*) FROM jobs WHERE id='job-1' AND status='running'"
            )
            .await,
            1
        );
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn cancelling_a_detached_batch_queues_its_notice_and_wakes_no_turn() {
        let orch = env().await;
        let (control, tx) = a_call_whose_transport_closed(&orch).await;
        let _claimed = orch
            .fleet
            .claim_job_command_for_test(&control.request_id, "job-1", 1);
        let (_finish, finish_rx) = tokio::sync::oneshot::channel();
        simulated_routed_batch(control.clone(), tx, finish_rx);

        let report = cancel::cancel_batch(
            &orch,
            &orch.db.local,
            &control.request_id,
            "operator",
            cancel::CANCEL_SETTLE_WAIT,
        )
        .await;
        assert_eq!(report, cancel::CancelReport::Stopped { settled: true });
        let (verdict, output) = settled_verdict_and_output(&orch, &control.request_id).await;
        assert_eq!(verdict, "it was cancelled");
        assert!(
            output.starts_with("Run cancelled: cancelled by operator at "),
            "{output}"
        );
        assert_eq!(run_batch_notices(&orch).await, 1);
        assert_eq!(count(&orch, "SELECT COUNT(*) FROM agent_waits").await, 0);
        assert_eq!(successor_turns(&orch).await, 0);
        assert_eq!(
            count(
                &orch,
                "SELECT COUNT(*) FROM turns WHERE id='pred-turn' AND state='running'"
            )
            .await,
            1,
            "the live turn is not interrupted"
        );
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_batch_held_only_by_the_fleet_is_cancelled_through_its_request() {
        let orch = env().await;
        let request_id = uuid::Uuid::new_v4().to_string();
        let _claimed = orch
            .fleet
            .claim_job_command_for_test(&request_id, "job-1", 1);
        let report = cancel::cancel_batch(
            &orch,
            &orch.db.local,
            &request_id,
            "operator",
            Duration::ZERO,
        )
        .await;
        assert_eq!(report, cancel::CancelReport::Retracted);
        assert!(orch.fleet.was_retired_for_test(&request_id));

        let unknown = uuid::Uuid::new_v4().to_string();
        assert_eq!(
            cancel::cancel_batch(&orch, &orch.db.local, &unknown, "operator", Duration::ZERO).await,
            cancel::CancelReport::NotLive
        );
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_reissue_after_abandonment_is_refused_until_the_batch_settles() {
        for compact in [false, true] {
            let orch = env().await;
            let payload = declared_payload();
            let condition = json!({
                "kind": "run_batch",
                "request_id": "req-abandoned",
                "commits": false,
                "label": "cargo test",
                "host": false,
                "identity": batch_identity(&payload).unwrap().to_string(),
            })
            .to_string();
            orch.db
                .local
                .execute(
                    "INSERT INTO runs(id,issue_id,project_id,job_id,status,session_id,created_at,updated_at) VALUES('old-run','i','p','job-1','exited','session-1',1,1)",
                    (),
                )
                .await
                .unwrap();
            orch.db
                .local
                .execute(
                    "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES('old-turn','session-1','old-run','job-1',0,'yielded','initial',1,1)",
                    (),
                )
                .await
                .unwrap();
            orch.db
                .local
                .execute(
                    "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,deadline_ms,state,created_at) VALUES('wait-c','job-1','old-run','session-1','old-turn','tool-1',?1,NULL,'pending',1)",
                    (condition,),
                )
                .await
                .unwrap();
            if compact {
                durable_suspend::abandon_job_waits_for_operator_compact(
                    &orch,
                    &orch.db.local,
                    "job-1",
                )
                .await
                .unwrap();
            } else {
                let next = durable_suspend::Record {
                    id: "wait-next".into(),
                    job_id: "job-1".into(),
                    run_id: "run-1".into(),
                    session_id: "session-1".into(),
                    turn_id: "pred-turn".into(),
                    tool_use_id: "tool-1".into(),
                    condition: durable_suspend::Condition::Duration,
                    deadline: None,
                    created: 2,
                };
                durable_suspend::hold(&orch, &orch.db.local, &next)
                    .await
                    .unwrap();
            }
            assert_eq!(
                detached_state(&orch, "req-abandoned").await.as_deref(),
                Some("running"),
                "compact: {compact}"
            );
            assert!(
                !detached::load(&orch.db.local, "req-abandoned")
                    .await
                    .unwrap()
                    .unwrap()
                    .holds_branch,
                "commitless reissue exclusion is durable without a branch hold",
            );
            let mut reissue = call_request(payload);
            reissue.tool_use_id = Some("tool-2".into());
            let row = detached::load(&orch.db.local, "req-abandoned")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                reissue_refusal(&orch, &reissue).await,
                Some(detached::reissue_refusal_text(
                    &row.handle(),
                    &detached::live_state(&orch, &row),
                )),
                "compact: {compact}"
            );
            detached::settle_answered_inline(
                &orch,
                &orch.db.local,
                "req-abandoned",
                "cancelled",
                "cancelled",
            )
            .await;
            assert_eq!(
                reissue_refusal(&orch, &reissue).await,
                None,
                "a settled batch refuses nothing (compact: {compact})"
            );
        }
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_batch_that_cannot_be_recorded_is_still_cancelled_unpublished() {
        let orch = env().await;
        let store = tempfile::tempdir().unwrap().keep();
        let mut request = call_request(json!({"commands": [{"command": "cargo build"}]}));
        request.run_id = None;
        let deadlines =
            CallDeadlines::new(tokio::time::Instant::now(), ms(100), ms(700), ms(800), None);
        let control = BatchControl::new(true);
        control.set_facts(BatchFacts {
            store_lock: Some(store.clone()),
            host: false,
            may_park: true,
            verdict_only: false,
            background: Background::Never,
        });
        let _held = orch
            .acquire_jj_store_lock_with_timeout(
                &store,
                cairn_core::internal::orchestrator::StoreLockClass::Foreground,
                "test holds the store",
                None,
            )
            .await
            .unwrap();
        let (_tx, rx) = tokio::sync::oneshot::channel();

        let started = Instant::now();
        let text = answer_call(&orch, &request, deadlines, control.clone(), rx).await;
        assert!(
            started.elapsed() < ms(1_300),
            "answered {:?} after arrival",
            started.elapsed()
        );
        assert!(
            text.contains("or record it to finish on its own, so it cancelled the batch; nothing from it was committed"),
            "{text}"
        );
        assert!(
            text.contains(&format!("Lifecycle: `{}`.", control.handle())),
            "{text}"
        );
        assert!(
            !control.begin_settling(),
            "the abandoned batch can no longer publish"
        );
        assert_eq!(
            count(&orch, "SELECT COUNT(*) FROM agent_waits").await,
            0,
            "nothing was parked"
        );
    }
    fn runner_stopped_answer() -> BatchAnswer {
        let stopped = CellOutcome::Unavailable {
            reason: cairn_common::executor_protocol::CellUnavailableReason::RunnerStopping {
                stopped_at_unix_ms: 1,
            },
            diagnostic: "withdrawn: this runner began shutting down".into(),
        };
        let failure = failure_without_result("handle", &stopped, None, false, None)
            .expect("the stop ends the batch without a result");
        BatchAnswer::from_envelope(failure.envelope())
    }

    async fn wait_by_id(db: &cairn_core_base::storage::LocalDb, wait_id: &str) -> (String, String) {
        let column = |sql: &'static str| async move {
            db.query_opt_text(sql, (wait_id.to_string(),))
                .await
                .unwrap()
                .unwrap_or_default()
        };
        (
            column("SELECT state FROM agent_waits WHERE id=?1").await,
            column("SELECT COALESCE(resolution_json,'') FROM agent_waits WHERE id=?1").await,
        )
    }

    async fn next_runner_resumes_once(
        db: Arc<cairn_core_base::storage::LocalDb>,
        request_id: &str,
        wait_id: &str,
    ) {
        use cairn_common::executor_protocol::{ExecutorMessage, ProcessBatchItemOutcome};
        async fn next_ack(frames: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutorMessage>) {
            loop {
                let frame = tokio::time::timeout(Duration::from_secs(10), frames.recv())
                    .await
                    .expect("the next runner acknowledges the result")
                    .expect("the machine's link is open");
                if matches!(frame, ExecutorMessage::ResultAck { .. }) {
                    return;
                }
            }
        }

        let next = detached::testing::orch_with_db(db.clone());
        durable_suspend::testing::register_warm(&next);
        durable_suspend::reconcile(&next).await;
        assert_eq!(
            wait_by_id(&db, wait_id).await.0,
            "pending",
            "boot answers nothing"
        );
        let mut frames = next
            .fleet
            .attach_reported_machine_for_test("exec-a", &[(request_id, "attempt-1")]);
        durable_suspend::testing::start_adopted_batch_polling(&next);
        let items: Vec<ProcessBatchItemOutcome> = serde_json::from_value(json!([{
            "header": "$ cargo test",
            "body": "hello from exec-a",
            "succeeded": true,
            "suspended": false,
            "exitCode": 0,
            "startedAtUnixMs": 1,
            "finishedAtUnixMs": 2,
            "durationMs": 1
        }]))
        .unwrap();
        let result = ExecutorMessage::Result {
            request_id: request_id.into(),
            attempt_id: "attempt-1".into(),
            outcome: CellOutcome::Completed {
                request_id: request_id.into(),
                attempt_id: "attempt-1".into(),
                exit_code: Some(0),
                output: serde_json::to_string(&items).unwrap(),
                timed_out: false,
                metadata: next.fleet.execution_meta_for_test(),
                mutation_delta: None,
                sandbox_denials: Vec::new(),
                tracked_modifications: None,
                node_scratch: None,
            },
        };
        let generation = next.fleet.link_generation("exec-a").unwrap();
        next.fleet
            .handle_executor_message("exec-a", generation, result.clone());
        next_ack(&mut frames).await;
        let mut wait = wait_by_id(&db, wait_id).await;
        for _ in 0..400 {
            if wait.0 == "resolved" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
            wait = wait_by_id(&db, wait_id).await;
        }
        assert_eq!(wait.0, "resolved");
        assert!(wait.1.contains("hello from exec-a"), "{}", wait.1);
        assert!(!wait.1.contains("began shutting down"), "{}", wait.1);

        next.fleet
            .handle_executor_message("exec-a", generation, result);
        next_ack(&mut frames).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            wait_by_id(&db, wait_id).await,
            wait,
            "the resend delivers nothing new"
        );
        assert_eq!(
            durable_suspend::testing::wait_resolved_turns(&next)
                .await
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn an_orderly_stop_leaves_a_held_remote_batch_for_the_next_runner_to_resume_once() {
        let orch = env().await;
        let control = BatchControl::with_request_id("held-stopped", false);
        let request = call_request(declared_payload());
        let (record, db, handoff) = establish_durable_record(
            &orch,
            &request,
            &control,
            Durable::Hold,
            tokio::time::Instant::now() + Duration::from_secs(30),
            None,
        )
        .await
        .unwrap();
        assert!(handoff.is_none());
        let _link = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
        assert!(orch.fleet.stop_with_run_batch_granted_for_test(
            "held-stopped",
            "attempt-1",
            "exec-a"
        ));

        let mut call = CallAnswer {
            orch: orch.clone(),
            request,
            control: control.clone(),
            deadlines: CallDeadlines::new(
                tokio::time::Instant::now(),
                ms(0),
                ms(0),
                ms(30_000),
                None,
            ),
            rx: None,
            held: Some(HeldCall {
                record: record.clone(),
                db: db.clone(),
            }),
            arming: None,
            detached: None,
            never_parks: false,
            turn_id: None,
            answered: false,
        };
        let reply = call.answer(runner_stopped_answer()).await;
        assert!(reply.contains(RUN_BATCH_SUSPENDED_MARKER), "{reply}");
        assert_eq!(wait_by_id(&db, &record.id).await.0, "pending");

        next_runner_resumes_once(db, "held-stopped", &record.id).await;
    }

    #[tokio::test]
    async fn an_orderly_stop_leaves_a_parked_remote_batch_for_the_next_runner_to_resume_once() {
        let orch = env().await;
        let control = BatchControl::with_request_id("parked-stopped", false);
        let request = call_request(declared_payload());
        let (record, db, handoff) = establish_durable_record(
            &orch,
            &request,
            &control,
            Durable::Park,
            tokio::time::Instant::now() + Duration::from_secs(30),
            None,
        )
        .await
        .unwrap();
        let handoff = handoff.expect("a park hands off its turn");
        let _link = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
        assert!(orch.fleet.stop_with_run_batch_granted_for_test(
            "parked-stopped",
            "attempt-1",
            "exec-a"
        ));

        spawn_parked_resolver(
            &orch,
            control,
            record.clone(),
            db.clone(),
            handoff,
            ParkedAnswer::Ready(Box::new(runner_stopped_answer())),
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(wait_by_id(&db, &record.id).await.0, "pending");

        next_runner_resumes_once(db, "parked-stopped", &record.id).await;
    }

    #[tokio::test]
    async fn a_hold_whose_write_outcome_is_unknown_keeps_the_batch_through_a_stop() {
        let orch = env().await;
        let control = BatchControl::with_request_id("unknown-write", false);
        drop(control.hold_before_writing(&orch.fleet));
        let _link = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
        assert!(orch.fleet.stop_with_run_batch_granted_for_test(
            "unknown-write",
            "attempt-1",
            "exec-a"
        ));
    }

    #[tokio::test]
    async fn a_park_failure_during_publication_links_its_request_lifecycle() {
        let orch = env().await;
        for commits in [false, true] {
            let control = BatchControl::new(commits);
            assert!(control.begin_settling());
            let (_tx, rx) = tokio::sync::oneshot::channel();
            let mut call = CallAnswer {
                orch: orch.clone(),
                request: call_request(json!({"commands": [{"command": "cargo build"}]})),
                control: control.clone(),
                deadlines: CallDeadlines::new(
                    tokio::time::Instant::now(),
                    ms(0),
                    ms(0),
                    ms(0),
                    None,
                ),
                rx: Some(rx),
                held: None,
                arming: None,
                detached: None,
                never_parks: false,
                turn_id: None,
                answered: false,
            };
            let text = call.cancel_in_time("cannot park").await;
            assert!(text.contains("already publishing its result"), "{text}");
            assert!(
                text.contains(&format!("Lifecycle: `{}`.", control.handle())),
                "{text}"
            );
            assert!(
                text.contains(if commits {
                    "may have committed"
                } else {
                    "committed nothing"
                }),
                "{text}"
            );
        }
    }
    #[test]
    fn an_unstated_bound_parks_a_declared_batch_at_grace() {
        let arrival = tokio::time::Instant::now();
        let unstated = call_request(declared_payload());
        let deadlines = CallDeadlines::for_request(arrival, &unstated);
        assert!(!deadlines.holds_past_grace());
        assert!(deadlines.work - arrival <= run_grace_window());

        let mut stated = unstated.clone();
        stated.answer_bound_ms = cairn_common::callback_contract::stated_answer_bound_ms(&stated);
        assert!(stated.answer_bound_ms.is_some());
        let deadlines = CallDeadlines::for_request(arrival, &stated);
        assert!(deadlines.holds_past_grace());
        assert!(deadlines.work - arrival >= Duration::from_secs(600));

        let mut sdk = call_request(json!({"commands": [{"command": "bun test"}]}));
        sdk.tool_use_id = None;
        sdk.answer_bound_ms = Some(u64::MAX);
        let deadlines = CallDeadlines::for_request(arrival, &sdk);
        assert!(!deadlines.holds_past_grace());
        assert!(deadlines.work - arrival <= run_grace_window());
        assert_eq!(
            deadlines.answer - arrival,
            cairn_common::callback_contract::LONGEST_RUN_ANSWER_BOUND
        );
        sdk.payload = declared_payload();
        let deadlines = CallDeadlines::for_request(arrival, &sdk);
        assert_eq!(deadlines.work - arrival, Duration::from_secs(600));
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_call_that_cannot_park_waits_for_its_batch_while_its_sender_listens() {
        let orch = env().await;
        carried_by_codex(&orch).await;
        let mut request = call_request(json!({"commands": [{"command": "bun test"}]}));
        request.tool_use_id = None;
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(100),
            ms(200),
            ms(5_000),
            None,
        );
        let control = BatchControl::new(false);
        let (tx, rx) = tokio::sync::oneshot::channel();
        cairn_common::task::spawn(async move {
            tokio::time::sleep(ms(800)).await;
            let _ = tx.send(batch_answer("the whole suite passed"));
        });

        let text = answer_call(&orch, &request, deadlines, control.clone(), rx).await;
        assert!(text.contains("the whole suite passed"), "{text}");
        assert!(
            control.begin_settling(),
            "the batch was never abandoned, so it settles and publishes"
        );
        assert_eq!(
            count(&orch, "SELECT COUNT(*) FROM agent_waits").await,
            0,
            "there was nothing to park on"
        );
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_batch_that_answers_while_its_hold_waits_on_the_store_answers_at_once() {
        let orch = env().await;
        let store = tempfile::tempdir().unwrap().keep();
        let request = call_request(declared_payload());
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(100),
            ms(200),
            ms(10_000),
            Some(ms(600_000)),
        );
        let control = BatchControl::new(false);
        control.set_facts(BatchFacts {
            store_lock: Some(store.clone()),
            host: false,
            may_park: true,
            verdict_only: false,
            background: Background::Never,
        });
        let held = orch
            .acquire_jj_store_lock_with_timeout(
                &store,
                cairn_core::internal::orchestrator::StoreLockClass::Foreground,
                "test holds the store",
                None,
            )
            .await
            .unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        cairn_common::task::spawn(async move {
            tokio::time::sleep(ms(300)).await;
            let _ = tx.send(batch_answer("done while the store was busy"));
        });

        let text = answer_call(&orch, &request, deadlines, control, rx).await;
        assert!(text.contains("done while the store was busy"), "{text}");
        drop(held);
        tokio::time::sleep(ms(500)).await;
        assert_eq!(
            count(&orch, "SELECT COUNT(*) FROM agent_waits").await,
            0,
            "the overtaken arming wrote no row"
        );
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_batch_reissued_while_its_twin_is_held_is_refused() {
        let orch = env().await;
        let payload = declared_payload();
        orch.db
            .local
            .execute(
                "INSERT INTO events(id,run_id,turn_id,sequence,timestamp,event_type,data,created_at) VALUES('ev-1','run-1','pred-turn',1,1,'assistant',?1,1)",
                (json!({"toolUses": [{"toolUseId": "tool-1", "name": "run", "input": payload}]})
                    .to_string(),),
            )
            .await
            .unwrap();
        let condition = json!({
            "kind": "run_batch",
            "request_id": "req-held",
            "commits": false,
            "label": "cargo test",
            "host": false
        })
        .to_string();
        orch.db
            .local
            .execute(
                "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,deadline_ms,state,created_at,hold) VALUES('wait-held','job-1','run-1','session-1','pred-turn','tool-1',?1,NULL,'pending',1,'inline')",
                (condition,),
            )
            .await
            .unwrap();

        let mut reissue = call_request(payload.clone());
        reissue.tool_use_id = Some("tool-2".into());
        assert_eq!(
            reissue_refusal(&orch, &reissue).await.as_deref(),
            Some(RUN_BATCH_ALREADY_RUNNING)
        );
        let different = call_request(json!({"commands": [{"command": "cargo check"}]}));
        assert_eq!(reissue_refusal(&orch, &different).await, None);

        orch.db
            .local
            .execute(
                "UPDATE agent_waits SET state='resolved' WHERE id='wait-held'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            reissue_refusal(&orch, &reissue).await,
            None,
            "a sequential re-run after an answered call is not a reissue"
        );
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_dropped_held_call_parks_and_delivers_its_result_exactly_once() {
        let orch = env().await;
        let request = call_request(declared_payload());
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(100),
            ms(200),
            ms(30_000),
            Some(ms(600_000)),
        );
        let (tx, rx) = tokio::sync::oneshot::channel();
        let call = cairn_common::task::spawn({
            let orch = orch.clone();
            async move { answer_call(&orch, &request, deadlines, BatchControl::new(false), rx).await }
        });
        let held = eventually(Duration::from_secs(3), || held_row(&orch))
            .await
            .expect("past grace the call is held");
        call.abort();
        let _ = call.await;

        let converted = eventually(Duration::from_secs(3), || async {
            let hold = orch
                .db
                .local
                .query_text(
                    "SELECT COALESCE(hold,'parked') FROM agent_waits WHERE id=?1 AND state='pending'",
                    (held.clone(),),
                )
                .await
                .ok()
                .flatten();
            (hold.as_deref() == Some("parked")).then_some(())
        })
        .await;
        assert!(converted.is_some(), "the dropped hold became a park");
        let turn_state = orch
            .db
            .local
            .query_text("SELECT state FROM turns WHERE id='pred-turn'", ())
            .await
            .unwrap();
        assert_ne!(turn_state.as_deref(), Some("running"), "the turn yielded");

        let _ = tx.send(batch_answer("settled after the drop"));
        eventually(Duration::from_secs(10), || {
            tool_result_containing(&orch, "settled after the drop")
        })
        .await
        .expect("the parked call resumes with the batch's result");
        // WHY: the resolver stores the result before it builds the successor turn.
        eventually(Duration::from_secs(10), || async {
            (successor_turns(&orch).await == 1).then_some(())
        })
        .await
        .expect("the parked call's turn resumes");
        tokio::time::sleep(ms(500)).await;
        assert_eq!(tool_results_for_the_call(&orch).await, 1);
        assert_eq!(successor_turns(&orch).await, 1);
    }

    fn escalation() -> cairn_core::messages::delivery::MessageRef {
        cairn_core::messages::delivery::MessageRef {
            from: "cairn://p/prj/1/1/coordinator".into(),
            message_id: "msg-1".into(),
        }
    }

    async fn seed_open_run_call(orch: &Orchestrator) {
        orch.db
            .local
            .execute(
                "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at) VALUES('ev-open','run-1','session-1','pred-turn',1,1,'assistant',?1,1)",
                (json!({"eventType": "assistant", "isError": false, "toolUses": [
                    {"id": "tool-1", "name": "mcp__cairn__run", "input": declared_payload()}
                ]})
                .to_string(),),
            )
            .await
            .unwrap();
    }

    async fn escalate_to_a_held_call(
        orch: &Orchestrator,
        control: &std::sync::Arc<BatchControl>,
        rx: tokio::sync::oneshot::Receiver<BatchAnswer>,
    ) -> (
        cairn_core::messages::delivery::NudgeOutcome,
        String,
        Duration,
        String,
    ) {
        use cairn_core::messages::delivery::nudge_job_for_urgency;
        use cairn_core::messages::queued::DeliveryUrgency;
        control.prepared_for_steering.notify_one();
        seed_open_run_call(orch).await;
        let request = call_request(declared_payload());
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(100),
            ms(200),
            ms(60_000),
            Some(ms(600_000)),
        );
        let call = cairn_common::task::spawn({
            let (orch, control) = (orch.clone(), control.clone());
            async move { answer_call(&orch, &request, deadlines, control, rx).await }
        });
        let held = eventually(Duration::from_secs(3), || held_row(orch))
            .await
            .expect("past grace the call is held on its socket");

        cairn_core::internal::runs::durable_suspend::testing::seed_direct(orch, "steer").await;
        let escalated = Instant::now();
        let outcome = nudge_job_for_urgency(orch, "job-1", DeliveryUrgency::Steer).unwrap();
        let text = tokio::time::timeout(Duration::from_secs(5), call)
            .await
            .expect("the call answers promptly, not at its declared timeout")
            .unwrap();
        (outcome, envelope_text(&text), escalated.elapsed(), held)
    }

    async fn end_the_turn_of_an_open_call(
        orch: &Orchestrator,
        control: &std::sync::Arc<BatchControl>,
        rx: tokio::sync::oneshot::Receiver<BatchAnswer>,
        held: bool,
    ) -> (String, Vec<(Option<String>, Option<String>)>) {
        control.prepared_for_steering.notify_one();
        seed_open_run_call(orch).await;
        let request = call_request(declared_payload());
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(100),
            ms(200),
            ms(60_000),
            Some(ms(600_000)),
        );
        let call = cairn_common::task::spawn({
            let (orch, control) = (orch.clone(), control.clone());
            async move { answer_call(&orch, &request, deadlines, control, rx).await }
        });
        if held {
            eventually(Duration::from_secs(3), || held_row(orch))
                .await
                .expect("past grace the call is held on its socket");
        } else {
            eventually(Duration::from_secs(3), || async {
                orch.steerable_calls().has_open("run-1").then_some(())
            })
            .await
            .expect("the call is open");
            tokio::time::sleep(ms(400)).await;
        }
        let completed = tokio::task::spawn_blocking({
            let orch = orch.clone();
            move || {
                cairn_core::internal::orchestrator::lifecycle::transition_to_warm_state(
                    &orch, "run-1", None,
                )
            }
        })
        .await
        .unwrap();
        assert!(completed, "the turn completes");
        let answers = orch
            .db
            .local
            .query_all(
                "SELECT json_extract(data,'$.raw.reason'), json_extract(data,'$.toolResult') FROM events WHERE event_type='tool_result'",
                (),
                |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap();
        let text = tokio::time::timeout(Duration::from_secs(5), call)
            .await
            .expect("the call answers once its turn ends")
            .unwrap();
        (envelope_text(&text), answers)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_turn_end_detaches_a_held_run_call_and_its_batch_reports_once() {
        let orch = env().await;
        let control = BatchControl::new(false);
        let (tx, rx) = tokio::sync::oneshot::channel();

        let (text, answers) = end_the_turn_of_an_open_call(&orch, &control, rx, true).await;

        assert_eq!(text, detached::turn_ended_answer_text(&control.handle()));
        assert_eq!(answers.len(), 1, "{answers:?}");
        assert_eq!(answers[0].0.as_deref(), Some("turn_ended"));
        assert!(
            answers[0]
                .1
                .as_deref()
                .is_some_and(|text| text.contains("Cairn kept its batch running")),
            "{answers:?}"
        );
        assert!(control.begin_settling(), "the batch was not cancelled");
        deliver_and_expect_one_notice(&orch, &control.request_id, tx, "the build finished").await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_turn_end_detaches_a_capped_host_batch_and_it_reports_once() {
        let orch = env().await;
        let control = BatchControl::new(false);
        control.set_facts(BatchFacts {
            store_lock: None,
            host: true,
            may_park: false,
            verdict_only: false,
            background: Background::Never,
        });
        let (tx, rx) = tokio::sync::oneshot::channel();

        let (text, answers) = end_the_turn_of_an_open_call(&orch, &control, rx, false).await;

        assert_eq!(text, detached::turn_ended_answer_text(&control.handle()));
        assert_eq!(answers.len(), 1, "{answers:?}");
        assert_eq!(answers[0].0.as_deref(), Some("turn_ended"));
        deliver_and_expect_one_notice(&orch, &control.request_id, tx, "labelled").await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_turn_end_answers_a_call_only_its_transcript_still_shows_open() {
        let orch = env().await;
        orch.db
            .local
            .execute(
                "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at) VALUES('ev-read','run-1','session-1','pred-turn',1,1,'assistant',?1,1)",
                (json!({"eventType": "assistant", "isError": false, "toolUses": [
                    {"id": "tool-read", "name": "mcp__cairn__read", "input": {"paths": ["file:a.rs"]}}
                ]})
                .to_string(),),
            )
            .await
            .unwrap();
        assert!(!orch.steerable_calls().has_open("run-1"));

        let completed = tokio::task::spawn_blocking({
            let orch = orch.clone();
            move || {
                cairn_core::internal::orchestrator::lifecycle::transition_to_warm_state(
                    &orch, "run-1", None,
                )
            }
        })
        .await
        .unwrap();
        assert!(completed);

        let answers = orch
            .db
            .local
            .query_all(
                "SELECT json_extract(data,'$.toolUseId'), json_extract(data,'$.raw.reason') FROM events WHERE event_type='tool_result'",
                (),
                |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(
            answers,
            vec![(
                Some("tool-read".to_string()),
                Some("turn_ended".to_string())
            )]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_escalation_answers_a_held_run_call_early_and_its_batch_reports_once() {
        let orch = env().await;
        let control = BatchControl::new(false);
        let (tx, rx) = tokio::sync::oneshot::channel();

        let (outcome, text, took, held) = escalate_to_a_held_call(&orch, &control, rx).await;

        assert_eq!(
            outcome,
            cairn_core::messages::delivery::NudgeOutcome::Steered {
                calls: vec!["run".into()],
                detached: vec![control.handle()],
                kept: Vec::new(),
                ended_waits: Vec::new(),
                set_aside_tasks: Vec::new(),
            }
        );
        assert_eq!(
            text,
            detached::steered_answer_text(&control.handle(), &escalation().from)
        );
        assert!(
            text.contains("still running")
                && text.contains("as a notice")
                && text.contains("a second time"),
            "the answer says the work runs on, where its result arrives, and that re-running duplicates it: {text}"
        );
        assert!(took < Duration::from_secs(5), "answered after {took:?}");
        let (state, resolution): (String, String) = orch
            .db
            .local
            .query_one(
                "SELECT state, resolution_json FROM agent_waits WHERE id=?1",
                (held,),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(state, "resolved");
        assert_eq!(
            resolution,
            cairn_core::internal::runs::durable_suspend::DELIVERED_INLINE_OUTCOME
        );
        assert_eq!(successor_turns(&orch).await, 0, "nothing resumes the turn");
        assert!(control.begin_settling(), "the batch was not cancelled");
        assert!(
            {
                let steering =
                    set_aside_open_calls(&orch, "run-1", &SetAside::Message(escalation()));
                steering.is_empty()
            },
            "an answered call is no longer open to steer"
        );

        deliver_and_expect_one_notice(&orch, &control.request_id, tx, "the suite passed").await;
        cairn_core::internal::runs::durable_suspend::reconcile(&orch).await;
        assert_eq!(successor_turns(&orch).await, 0);
        assert_eq!(tool_results_for_the_call(&orch).await, 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_escalation_keeps_a_committing_batchs_branch_hold_until_it_settles() {
        let orch = env().await;
        orch.db
            .local
            .execute(
                "UPDATE jobs SET branch='agent/steered' WHERE id='job-1'",
                (),
            )
            .await
            .unwrap();
        let holder = || async {
            cairn_core::internal::orchestrator::base_advance::inflight_run_batch_on_branch(
                &orch.db.local,
                "job-1",
                "agent/steered",
            )
            .await
            .unwrap()
            .map(|batch| batch.request_id)
        };
        let control = BatchControl::new(true);
        let (tx, rx) = tokio::sync::oneshot::channel();

        let (outcome, text, _, _) = escalate_to_a_held_call(&orch, &control, rx).await;

        assert!(
            matches!(&outcome, cairn_core::messages::delivery::NudgeOutcome::Steered { detached, .. } if detached.len() == 1),
            "{outcome:?}"
        );
        assert!(text.contains(&control.handle()), "{text}");
        assert_eq!(
            holder().await.as_deref(),
            Some(control.request_id.as_str()),
            "the running batch still holds its branch after its call answered"
        );
        assert!(control.begin_settling(), "the batch was not cancelled");

        let commit = "0123456789abcdef0123456789abcdef01234567";
        let output = format!("ok\n\u{2713} Committed changes ({commit}): steered work");
        deliver_and_expect_one_notice(&orch, &control.request_id, tx, &output).await;
        let recorded = orch
            .db
            .local
            .query_text(
                "SELECT commit_id FROM run_batch_detached WHERE request_id=?1",
                (control.request_id.clone(),),
            )
            .await
            .unwrap();
        assert_eq!(recorded.as_deref(), Some(commit));
        assert_eq!(holder().await, None, "settling released the hold");
    }

    fn as_claude_session(orch: &Orchestrator) {
        let mut handle = cairn_core::internal::agent_process::process::RunHandle::new(
            Arc::new(std::sync::Mutex::new(None)),
            Arc::new(std::sync::Mutex::new(None)),
            Some("session-1".to_string()),
            Some("job-1".to_string()),
        );
        handle.backend = Some("claude".to_string());
        handle.begin_turn("pred-turn");
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("run-1".to_string(), handle);
    }

    fn spawn_claude_call(
        orch: &Orchestrator,
        control: &std::sync::Arc<BatchControl>,
        rx: tokio::sync::oneshot::Receiver<BatchAnswer>,
    ) -> tokio::task::JoinHandle<String> {
        let request = McpCallbackRequest {
            tool_use_id: None,
            ..call_request(declared_payload())
        };
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(100),
            ms(200),
            ms(60_000),
            Some(ms(600_000)),
        );
        cairn_common::task::spawn({
            let (orch, control) = (orch.clone(), control.clone());
            async move { answer_call(&orch, &request, deadlines, control, rx).await }
        })
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_escalation_answers_a_claude_call_whose_batch_is_still_queued() {
        use cairn_core::messages::delivery::{nudge_job_for_urgency, NudgeOutcome};
        use cairn_core::messages::queued::DeliveryUrgency;
        for waiting in [
            "waiting for room on `local`: no announced room fits",
            "waiting for room on `fedora`: its build slots are full",
        ] {
            let orch = env().await;
            as_claude_session(&orch);
            seed_open_run_call(&orch).await;
            let control = BatchControl::new(false);
            control.begin_placement(waiting.to_string());
            control.prepared_for_steering.notify_one();
            let (tx, rx) = tokio::sync::oneshot::channel();
            let call = spawn_claude_call(&orch, &control, rx);
            eventually(Duration::from_secs(3), || held_row(&orch))
                .await
                .expect("past grace the call is held on its socket");

            cairn_core::internal::runs::durable_suspend::testing::seed_direct(&orch, "interrupt")
                .await;
            let outcome =
                nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Interrupt).unwrap();
            assert_eq!(
                outcome,
                NudgeOutcome::Steered {
                    calls: vec!["run".into()],
                    detached: vec![control.handle()],
                    kept: Vec::new(),
                    ended_waits: Vec::new(),
                    set_aside_tasks: Vec::new(),
                },
                "{waiting}"
            );
            let text = tokio::time::timeout(Duration::from_secs(5), call)
                .await
                .expect("the call answers promptly, not when the batch is placed")
                .unwrap();
            assert_eq!(
                envelope_text(&text),
                detached::steered_unplaced_answer_text(
                    &control.handle(),
                    &escalation().from,
                    waiting
                )
            );
            assert_eq!(
                detached_state(&orch, &control.request_id).await.as_deref(),
                Some("parked"),
                "{waiting}: the batch is still queued"
            );
            assert_eq!(control.unplaced().as_deref(), Some(waiting));
            assert_eq!(successor_turns(&orch).await, 0, "nothing resumes the turn");

            assert!(control.begin_settling(), "the batch was not cancelled");
            deliver_and_expect_one_notice(&orch, &control.request_id, tx, "the suite passed").await;
            assert_eq!(tool_results_for_the_call(&orch).await, 0);
        }
    }

    fn steers_at_tool_boundary(orch: &Orchestrator) -> usize {
        let mut budget = cairn_core::internal::callback::dispatch_types::ReminderBudget::UNBOUNDED;
        cairn_core::internal::callback::reminders::deliver_at_tool_boundary(
            orch,
            "run-1",
            "job-1",
            &mut budget,
            &mut cairn_core::internal::callback::pictures::Pictures::default(),
        )
        .iter()
        .filter(|body| body.contains("stop waiting, the plan changed"))
        .count()
    }

    async fn pause_just_inside_the_pending_steer_window(control: &BatchControl) {
        let mut window = control.pending_steer_window.subscribe();
        let ends = tokio::time::timeout(
            Duration::from_secs(10),
            window.wait_for(|ends| ends.is_some()),
        )
        .await
        .expect("the opening lookup sees the waiting steer")
        .unwrap()
        .unwrap();
        tokio::time::pause();
        let left = ends.saturating_duration_since(tokio::time::Instant::now());
        tokio::time::advance(left.saturating_sub(ms(5))).await;
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn a_batch_that_finishes_inside_the_pending_steer_window_answers_with_its_result() {
        let orch = env().await;
        as_claude_session(&orch);
        cairn_core::internal::runs::durable_suspend::testing::seed_direct(&orch, "steer").await;
        seed_open_run_call(&orch).await;
        let control = BatchControl::new(false);
        control.prepared_for_steering.notify_one();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let call = spawn_claude_call(&orch, &control, rx);

        pause_just_inside_the_pending_steer_window(&control).await;
        assert!(control.steered_by().is_none());
        assert!(!call.is_finished());
        tx.send(batch_answer("the suite passed")).ok().unwrap();
        tokio::time::resume();

        let reply = tokio::time::timeout(Duration::from_secs(10), call)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(envelope_text(&reply), "the suite passed");
        assert_eq!(steers_at_tool_boundary(&orch), 1);
        assert_eq!(steers_at_tool_boundary(&orch), 0);
        assert_eq!(detached_state(&orch, &control.request_id).await, None);
        assert_eq!(run_batch_notices(&orch).await, 0);
        assert!(orch.steerable_calls().is_empty_for_run("run-1"));
    }

    #[tokio::test]
    async fn a_pending_steer_sets_aside_a_queued_claude_batch_once_its_window_ends() {
        use cairn_common::executor_protocol::ExecutorMessage;
        use cairn_core::messages::delivery::{nudge_job_for_urgency, NudgeOutcome};
        use cairn_core::messages::queued::DeliveryUrgency;

        let orch = env().await;
        as_claude_session(&orch);
        let message =
            cairn_core::internal::runs::durable_suspend::testing::seed_direct(&orch, "steer").await;
        assert_eq!(
            nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer).unwrap(),
            NudgeOutcome::QueuedForActiveTurn
        );

        let mut frames = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
        let control = BatchControl::new(false);
        let (mut settlement, batch) = real_placement_batch(&orch).await;
        settlement.commit_msg = None;
        let mut placement = test_placement(false);
        placement
            .template
            .request_id
            .clone_from(&control.request_id);
        placement.template.project_id = "p".into();
        placement.template.repository = RepositoryLocator::ColocatedPath {
            project_id: "p".into(),
            repository_id: "repo".into(),
            absolute_path: "/repo".into(),
        };
        placement.template.executor = Some(named("exec-a"));
        placement.template.wait_horizon_unix_ms = u64::MAX;
        let (tx, rx) = tokio::sync::oneshot::channel();
        let live = detached::LiveBatch::claim(&control);
        let batch_task = cairn_common::task::spawn({
            let (orch, control) = (orch.clone(), control.clone());
            async move {
                let _live = live;
                let deadlines = CallDeadlines::new(
                    tokio::time::Instant::now(),
                    ms(100),
                    ms(200),
                    ms(60_000),
                    Some(ms(600_000)),
                );
                let envelope =
                    run_routed_batch(&orch, settlement, placement, batch, &control, deadlines)
                        .await;
                tx.send(BatchAnswer::from_envelope(envelope)).ok().unwrap();
            }
        });
        let entry_id = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let ExecutorMessage::Offer { entry_id, .. } = frames.recv().await.unwrap() {
                    break entry_id;
                }
            }
        })
        .await
        .expect("the real batch reaches placement");
        assert!(orch.steerable_calls().is_empty_for_run("run-1"));
        seed_open_run_call(&orch).await;
        let call = spawn_claude_call(&orch, &control, rx);

        pause_just_inside_the_pending_steer_window(&control).await;
        assert!(control.steered_by().is_none());
        assert!(
            !call.is_finished(),
            "the call is open until the window ends"
        );
        tokio::time::advance(ms(10)).await;
        tokio::time::resume();

        let reply = tokio::time::timeout(Duration::from_secs(10), call)
            .await
            .expect("the earlier message sets aside the call without a second nudge")
            .unwrap();
        let text = envelope_text(&reply);
        let handle = control.handle();
        for phrase in [
            handle.as_str(),
            "keeps its place in the queue",
            "as a notice when the batch settles",
            &message.from,
            "Running it again",
        ] {
            assert!(text.contains(phrase), "{text}");
        }
        assert!(!batch_task.is_finished());
        assert_eq!(run_batch_notices(&orch).await, 0);
        assert_eq!(steers_at_tool_boundary(&orch), 1);
        assert_eq!(steers_at_tool_boundary(&orch), 0);
        assert!(!control.stop_placement.is_stopped());
        assert!(!batch_task.is_finished());

        orch.fleet
            .handle_executor_message("exec-a", 1, ExecutorMessage::Claim { entry_id });
        let grant = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let ExecutorMessage::Granted { request, .. } = frames.recv().await.unwrap() {
                    break request;
                }
            }
        })
        .await
        .expect("the same queued batch receives a grant");
        assert_eq!(grant.request_id, control.request_id);
        let output = json!([{
            "header": "true", "body": "the suite passed", "succeeded": true, "suspended": false,
            "exitCode": 0, "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 1
        }]);
        orch.fleet.handle_executor_message(
            "exec-a",
            1,
            ExecutorMessage::Result {
                request_id: grant.request_id.clone(),
                attempt_id: grant.attempt_id.clone(),
                outcome: CellOutcome::Completed {
                    request_id: grant.request_id,
                    attempt_id: grant.attempt_id,
                    exit_code: Some(0),
                    output: output.to_string(),
                    timed_out: false,
                    metadata: serde_json::from_value(json!({
                        "slotId": "probe", "cellEpoch": 1,
                        "startedAtUnixMs": 1, "finishedAtUnixMs": 2
                    }))
                    .unwrap(),
                    mutation_delta: None,
                    sandbox_denials: Vec::new(),
                    tracked_modifications: None,
                    node_scratch: None,
                },
            },
        );
        tokio::time::timeout(Duration::from_secs(10), batch_task)
            .await
            .unwrap()
            .unwrap();
        eventually(Duration::from_secs(10), || async {
            (run_batch_notices(&orch).await == 1).then_some(())
        })
        .await
        .expect("the original batch reports once");
        assert_eq!(
            detached_state(&orch, &control.request_id).await.as_deref(),
            Some("settled")
        );
        let stored = orch
            .db
            .local
            .query_text(
                "SELECT output FROM run_batch_detached WHERE request_id=?1",
                (control.request_id.clone(),),
            )
            .await
            .unwrap()
            .unwrap();
        assert!(stored.contains("the suite passed"), "{stored}");
        while let Ok(frame) = frames.try_recv() {
            assert!(
                !matches!(frame, ExecutorMessage::Granted { .. }),
                "{frame:?}"
            );
        }
        assert_eq!(successor_turns(&orch).await, 0);
        assert_eq!(tool_results_for_the_call(&orch).await, 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_steer_during_preparation_waits_for_authoritative_host_facts() {
        use cairn_core::messages::delivery::{nudge_job_for_urgency, NudgeOutcome};
        use cairn_core::messages::queued::DeliveryUrgency;
        for may_park in [false, true] {
            let orch = env().await;
            let control = BatchControl::new(false);
            let request = call_request(declared_payload());
            let deadlines = CallDeadlines::new(
                tokio::time::Instant::now(),
                ms(500),
                ms(200),
                ms(60_000),
                Some(ms(600_000)),
            );
            let (tx, rx) = tokio::sync::oneshot::channel();
            let mut call =
                std::pin::pin!(answer_call(&orch, &request, deadlines, control.clone(), rx));
            tokio::select! {
                biased;
                reply = &mut call => panic!("preparation is blocked: {reply}"),
                () = std::future::ready(()) => {}
            }
            let message =
                cairn_core::internal::runs::durable_suspend::testing::seed_direct(&orch, "steer")
                    .await;
            assert_eq!(
                nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer).unwrap(),
                NudgeOutcome::QueuedForActiveTurn
            );
            control.set_facts(BatchFacts {
                store_lock: None,
                host: true,
                may_park,
                verdict_only: false,
                background: Background::Never,
            });
            let (interrupter, items) = cairn_core::responses::interruption();
            control.set_interrupter(interrupter);
            let record_guard = control.record_gate.lock().await;
            control.prepared_for_steering.notify_one();
            tokio::select! {
                biased;
                reply = &mut call => panic!("the first registration poll cannot answer: {reply}"),
                () = std::future::ready(()) => {}
            }
            let steering =
                set_aside_open_calls(&orch, "run-1", &SetAside::Message(message.clone()));
            drop(record_guard);
            if may_park {
                assert_eq!(steering.detached, vec![control.handle()]);
                control.steer_unless_set_aside(&SetAside::TurnEnded);
                assert!(matches!(
                    control.steered_by(),
                    Some(SetAside::Message(cause)) if cause.message_id == message.message_id
                ));
                let reply = tokio::time::timeout(Duration::from_secs(10), call)
                    .await
                    .unwrap();
                assert_eq!(
                    envelope_text(&reply),
                    detached::steered_answer_text(&control.handle(), &message.from)
                );
                assert!(items.fired().is_none());
                assert!(control.begin_settling());
                deliver_and_expect_one_notice(&orch, &control.request_id, tx, "host result").await;
            } else {
                assert_eq!(steering.kept[0].why, UNSTEERED_CAPPED_HOST_BATCH);
                assert!(steering.detached.is_empty());
                assert!(control.steered_by().is_none());
                tx.send(batch_answer("host result")).ok().unwrap();
                assert_eq!(envelope_text(&call.await), "host result");
                assert_eq!(run_batch_notices(&orch).await, 0);
            }
            assert!(orch.steerable_calls().is_empty_for_run("run-1"));
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn pending_nonsteering_messages_and_notice_wakes_leave_a_batch_inline() {
        use cairn_core::messages::delivery::nudge_job_for_urgency;
        use cairn_core::messages::queued::{enqueue, Delivery};
        let orch = env().await;
        let db = &orch.db.local;
        for urgency in [Delivery::Queue, Delivery::Passive] {
            enqueue(db, "job-1", "not a steer", urgency).unwrap();
        }
        seed_open_run_call(&orch).await;
        let request = call_request(declared_payload());
        let control = BatchControl::new(false);
        control.prepared_for_steering.notify_one();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let call = cairn_common::task::spawn({
            let (orch, control) = (orch.clone(), control.clone());
            async move {
                let deadlines = CallDeadlines::new(
                    tokio::time::Instant::now(),
                    ms(100),
                    ms(200),
                    ms(60_000),
                    Some(ms(600_000)),
                );
                answer_call(&orch, &request, deadlines, control, rx).await
            }
        });
        eventually(Duration::from_secs(5), || held_row(&orch))
            .await
            .expect("the batch remains held on the socket after registration");
        nudge_job_for_urgency(&orch, "job-1", Delivery::Steer).unwrap();
        assert!(control.steered_by().is_none());
        assert!(!call.is_finished());
        assert!(tx.send(batch_answer("ordinary answer")).is_ok());
        assert_eq!(envelope_text(&call.await.unwrap()), "ordinary answer");
        assert_eq!(run_batch_notices(&orch).await, 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn pending_and_live_steers_leave_a_codex_scripts_batch_inline() {
        let orch = env().await;
        carried_by_codex(&orch).await;
        cairn_core::internal::runs::durable_suspend::testing::seed_direct(&orch, "steer").await;

        let request = script_request(declared_payload());
        let control = BatchControl::new(false);
        control.prepared_for_steering.notify_one();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let call = cairn_common::task::spawn({
            let (orch, control) = (orch.clone(), control.clone());
            async move {
                let deadlines = CallDeadlines::new(
                    tokio::time::Instant::now(),
                    ms(100),
                    ms(200),
                    ms(60_000),
                    Some(ms(600_000)),
                );
                answer_call(&orch, &request, deadlines, control, rx).await
            }
        });
        eventually(Duration::from_secs(5), || {
            detached_state(&orch, &control.request_id)
        })
        .await
        .expect("past grace the unparkable call has its durable batch row");
        let steering = set_aside_open_calls(&orch, "run-1", &SetAside::Message(escalation()));
        assert!(steering.is_empty());
        assert!(control.steered_by().is_none());
        assert!(!call.is_finished());
        assert!(tx.send(batch_answer("the script's real result")).is_ok());
        assert_eq!(
            envelope_text(&call.await.unwrap()),
            "the script's real result"
        );
        assert!(pending_steer_at_open(&orch, "run-1").await.is_some());
        assert_eq!(run_batch_notices(&orch).await, 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_escalation_leaves_a_nested_sdk_call_to_its_script() {
        let orch = env().await;
        as_claude_session(&orch);
        let control = BatchControl::new(false);
        control.prepared_for_steering.notify_one();
        let (_tx, rx) = tokio::sync::oneshot::channel();
        let call = spawn_claude_call(&orch, &control, rx);
        eventually(Duration::from_secs(3), || held_row(&orch)).await;
        // WHY: the transcript claim retries for about a second, so the sleep outlasts it.
        tokio::time::sleep(Duration::from_millis(1_500)).await;

        assert!({
            let steering = set_aside_open_calls(&orch, "run-1", &SetAside::Message(escalation()));
            steering.is_empty()
        });
        assert!(!call.is_finished(), "the nested call keeps waiting");
        call.abort();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_escalation_steers_a_turn_parked_on_a_queued_batch() {
        use cairn_core::internal::runs::durable_suspend::{
            self, testing as parked, Condition, Record,
        };
        use cairn_core::messages::delivery::{nudge_job_for_urgency, NudgeOutcome};
        use cairn_core::messages::queued::DeliveryUrgency;
        let (orch, base, _) = parked::durable_env().await;
        let waiting = "waiting for room on `local`: no announced room fits";
        let control = BatchControl::new(false);
        control.begin_placement(waiting.to_string());
        let _live = detached::LiveBatch::claim(&control);
        let record = Record {
            condition: Condition::RunBatch {
                request_id: control.request_id.clone(),
                commits: false,
                label: Some("cargo test".into()),
                host: false,
                identity: None,
                verdict_only: false,
                settlement: None,
                bound: None,
            },
            deadline: None,
            ..base
        };
        durable_suspend::insert(&orch.db.local, &record)
            .await
            .unwrap();
        parked::register_warm(&orch);
        parked::seed_direct(&orch, "steer").await;

        assert_eq!(
            nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer).unwrap(),
            NudgeOutcome::SupersededWait {
                labels: vec!["run: cargo test".into()]
            }
        );
        let result = eventually(Duration::from_secs(5), || async {
            orch.db
                .local
                .query_text("SELECT data FROM events WHERE event_type='tool_result'", ())
                .await
                .ok()
                .flatten()
        })
        .await
        .expect("the parked call is answered");
        assert!(
            result.contains("has not started yet")
                && result.contains("keeps its place in the queue"),
            "{result}"
        );
        eventually(Duration::from_secs(5), || async {
            (successor_turns(&orch).await == 1).then_some(())
        })
        .await
        .expect("the turn resumes with the message");
        assert_eq!(
            detached_state(&orch, &control.request_id).await.as_deref(),
            Some("parked"),
            "the batch is still queued"
        );
        assert!(control.begin_settling(), "the batch was not cancelled");

        assert_eq!(
            detached_state(&orch, &control.request_id).await.as_deref(),
            Some("parked"),
            "submission alone cannot admit the row it was steered into"
        );
        let persisted = PersistedSettlement::for_test(None, None, None);
        assert!(detached::bind_granted(
            &orch.db.local,
            &control.request_id,
            false,
            &serde_json::to_string(&persisted).unwrap(),
        )
        .await
        .unwrap());
        assert_eq!(
            detached_state(&orch, &control.request_id).await.as_deref(),
            Some("running")
        );
        detached::settle_after_park(
            &orch,
            &orch.db.local,
            &control.request_id,
            detached::SUCCEEDED_VERDICT,
            "the suite passed",
        )
        .await;
        assert_eq!(
            detached_state(&orch, &control.request_id).await.as_deref(),
            Some("settled")
        );
        assert_eq!(run_batch_notices(&orch).await, 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_steered_message_answers_a_host_batchs_call_early_and_it_reports_once() {
        let orch = env().await;
        let control = BatchControl::new(false);
        control.set_facts(BatchFacts {
            store_lock: None,
            host: true,
            may_park: true,
            verdict_only: false,
            background: Background::Never,
        });
        let (interrupter, items) = cairn_core::responses::interruption();
        control.set_interrupter(interrupter);
        let (tx, rx) = tokio::sync::oneshot::channel();

        let (outcome, text, took, _) = escalate_to_a_held_call(&orch, &control, rx).await;

        assert!(
            matches!(&outcome, cairn_core::messages::delivery::NudgeOutcome::Steered { detached, kept, .. } if detached == &vec![control.handle()] && kept.is_empty()),
            "{outcome:?}"
        );
        assert_eq!(
            text,
            detached::steered_answer_text(&control.handle(), &escalation().from)
        );
        assert!(took < Duration::from_secs(5), "answered after {took:?}");
        tokio::time::sleep(ms(200)).await;
        assert!(
            items.fired().is_none(),
            "the host batch's items keep running after its call answered"
        );
        assert!(control.begin_settling(), "the batch was not cancelled");
        deliver_and_expect_one_notice(&orch, &control.request_id, tx, "the review finished").await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_steered_message_keeps_a_capped_host_batchs_call_and_says_why() {
        let orch = env().await;
        let control = BatchControl::new(false);
        control.set_facts(BatchFacts {
            store_lock: None,
            host: true,
            may_park: false,
            verdict_only: false,
            background: Background::Never,
        });
        orch.steerable_calls()
            .open("run-1", None, Some("classify".into()), &control);

        let steering = set_aside_open_calls(&orch, "run-1", &SetAside::Message(escalation()));
        assert!(steering.detached.is_empty());
        assert_eq!(
            steering.kept,
            vec![cairn_core::messages::delivery::UnsteeredCall {
                label: "classify".into(),
                why: UNSTEERED_CAPPED_HOST_BATCH.into(),
                queued: false,
                since_ms: control.arrived_ms,
            }]
        );
        let said = steering.kept[0].describe(control.arrived_ms + 65_000);
        assert!(
            said.starts_with("a `run` call (`classify`) whose batch has been running for 1m 5s"),
            "{said}"
        );
        assert!(
            control.steered_by().is_none(),
            "nothing asked the call to answer"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_steered_message_ends_the_inline_waits_open_in_its_run() {
        let orch = env().await;
        let wait = orch.steerable_calls().open_wait(
            "run-1",
            None,
            InlineWaitKind::WaitFor {
                label: "waitFor: duration".into(),
                duration: true,
            },
        );
        let tasks = orch.steerable_calls().open_wait(
            "run-1",
            None,
            InlineWaitKind::Tasks {
                addresses: vec!["cairn://p/prj/1/1/builder/task/probe".into()],
            },
        );
        let other_run = orch.steerable_calls().open_wait(
            "run-2",
            None,
            InlineWaitKind::WaitFor {
                label: "waitFor: duration".into(),
                duration: true,
            },
        );

        let (timer, terminal, task) = (
            orch.steerable_calls().open_wait(
                "run-3",
                None,
                InlineWaitKind::WaitFor {
                    label: "waitFor: duration".into(),
                    duration: true,
                },
            ),
            orch.steerable_calls().open_wait(
                "run-3",
                None,
                InlineWaitKind::WaitFor {
                    label: "waitFor: terminal tests exit".into(),
                    duration: false,
                },
            ),
            orch.steerable_calls().open_wait(
                "run-3",
                None,
                InlineWaitKind::Tasks {
                    addresses: vec!["cairn://p/prj/1/1/builder/task/probe".into()],
                },
            ),
        );
        use cairn_core::internal::runs::batches::open_calls::{
            open_duration_waits, park_open_duration_waits,
        };
        assert_eq!(open_duration_waits(&orch, "run-3"), (1, true));
        assert_eq!(
            park_open_duration_waits(&orch, "run-3"),
            vec!["waitFor: duration".to_string()]
        );
        assert!(matches!(timer.set_aside_cause(), Some(SetAside::Notice)));
        assert!(terminal.set_aside_cause().is_none() && task.set_aside_cause().is_none());
        drop((timer, terminal, task));

        let steering = set_aside_open_calls(&orch, "run-1", &SetAside::Message(escalation()));
        assert_eq!(steering.ended_waits, vec!["waitFor: duration".to_string()]);
        assert_eq!(
            steering.set_aside_tasks,
            vec!["cairn://p/prj/1/1/builder/task/probe".to_string()]
        );
        for open in [&wait, &tasks] {
            let cause = tokio::time::timeout(Duration::from_secs(1), open.steered(&orch, true))
                .await
                .expect("the wait is told at once");
            let SetAside::Message(message) = cause else {
                panic!("the wait was set aside for the message");
            };
            assert_eq!(message.message_id, "msg-1");
        }
        assert!(
            tokio::time::timeout(ms(100), other_run.steered(&orch, true))
                .await
                .is_err(),
            "another run's wait is not reached"
        );
        drop((wait, tasks));
        assert!(
            set_aside_open_calls(&orch, "run-1", &SetAside::Message(escalation())).is_empty(),
            "a closed wait is no longer open to steer"
        );
    }
}
