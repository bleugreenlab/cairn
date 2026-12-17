//! Run command MCP handler.
//!
//! Routes synchronous shell commands, skill-script targets, and proxied MCP
//! tool calls through inline batch execution. The submodules split the handler
//! by seam: [`types`] (payload/outcome shapes), [`resolve`] (item -> spec),
//! [`process`] (spawn/stream/timeout), [`output`] (result composition),
//! [`sandbox_policy`] (OS confinement), [`commit_barrier`] (worktree==HEAD),
//! [`checks`] (when:write check runners), [`hygiene`] (cwd advisories), and
//! [`redact`] (secret redaction). [`handle_run`] wires them together.

use cairn_common::executor_protocol::PinBasis;
use cairn_core::internal::runs::batches::bounds::{
    clamp_host_item_timeout_ms, clamp_run_item_timeout_ms, host_item_bound, response_item_bound,
    MAX_HOST_ITEM_TIMEOUT_MS, MAX_RUN_ITEM_TIMEOUT_MS, RUN_ITEM_CEILING_WHY,
};
#[cfg(any(test, feature = "test-utils"))]
use cairn_core::internal::runs::batches::cancel;
use cairn_core::internal::runs::batches::checks;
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
    home_facts, outdated_home_note, pin_basis, ran_on_line, unavailable_home_note, update_gap,
    CannotPlace, HomeConstraints, OutdatedHome, UpdateGap,
};
#[cfg(test)]
use cairn_core::internal::runs::batches::residence::{outdated_home_wait, HomeFacts};
use cairn_core::internal::runs::batches::types::build_slot_command_parts;
#[cfg(any(test, feature = "test-utils"))]
use cairn_core::internal::runs::batches::PersistedSettlement;
use cairn_core::internal::runs::batches::{detached, BatchControl, PlacedOn};
use cairn_core::internal::runs::inline_child::{InlineChild, InlineChildMark};
use cairn_core::operator_requests::fenced_command::direct_run::NestedRun;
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
mod rerun;
mod resolve;
use cairn_core::internal::runs::batches::process_env::placed_process_env;
use cairn_core::internal::runs::batches::sandbox_policy;
mod selector;
mod tip;
use cairn_core::internal::runs::batches::types;

use checks::run_item_stream_id;
pub(crate) use machine_route::{
    machine_os, serves as machine_service_serves,
    takes_named_call as machine_service_takes_named_call,
};
pub(crate) use redact::redact_command;
use types::RunPayload;

use cairn_core::internal::callback::answer_timeline::{self, AnswerOutcome};
use cairn_core::internal::orchestrator::acquire_store_lock;
use cairn_core::internal::storage::RowExt;
use cairn_platform::stack::off_frame;

/// The transcript event that issued this batch, by the provider id the call
/// already carries. It never claims one itself: [`correlate_batch_call`] has
/// settled the id before the batch task starts, and a batch it could not
/// correlate must not pay that bounded retry a second time.
async fn run_transcript_event_uri(
    db: &cairn_core::internal::storage::LocalDb,
    context: &cairn_core::internal::callback::run_context::RunContext,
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

/// A machine that refused a batch's residency fence before leasing a cell
/// ran none of it, even though it had been granted the batch: the batch
/// settles as not run, saying it can be run again, and a fence refused
/// twice is not presented a third time.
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
    use cairn_core::internal::jj::tests::{git, git_stdout};
    use cairn_core::internal::runs::batches::settlement::settle_adopted_result_for_test;
    use cairn_core::internal::runs::publication::testing::*;

    /// A committing batch granted and running on `feature`, whose runner is
    /// gone: its result is settled from its durable row, as a restarted runner
    /// adopts it, through the same `settle_run_batch` a live result reaches.
    pub struct AdoptableBatch {
        pub id: String,
        pub attempt: String,
        /// The head it was bound to at grant.
        pub base: String,
        persisted: PersistedSettlement,
    }

    /// Record and grant a committing batch of `run`'s `job` at the branch's
    /// current head.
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

    /// `commit_msg` commits what a batch left whatever its items' exit codes.
    /// A failed committing batch publishes exactly one commit carrying its
    /// edits, and its reply leads with the failure and names that commit under
    /// a warning, never the success mark; the parked row records the same id.
    #[cfg(test)]
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_failed_committing_batch_publishes_its_edits_and_reports_both() {
        use cairn_core::internal::runs::batches::records::run_commit_sha;

        let item = |header: &str, exit_code: i32| {
            serde_json::json!({
                "header": header, "body": "", "succeeded": exit_code == 0, "suspended": false,
                "exitCode": exit_code, "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 1
            })
        };
        // An item killed at its bound after editing: the cell still seals and
        // uploads its delta, which must not read as success or skip publication.
        let timed_out = serde_json::json!({
            "header": "edit && sleep 99", "body": "", "succeeded": false, "suspended": false,
            "timedOut": true, "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 1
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

    /// Settle `batch`'s successful result carrying sealed `delta` (parented at
    /// its bound base) from its durable row. Returns its text and verdict.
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
            eprintln!("skipping a_queued_committing_batch_binds_after_sibling_write_and_recovers_its_grant_base: jj not resolvable");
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

        // The batch captures its base inline, under the request its routed
        // delta is later sealed for: the durable row the specimens named.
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
                    .submit_bound_for_test(&orch, routed, batch, control)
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
                        break (entry_id, summary.reservation)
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

        // The eventual executor result is a delta parented at the newer tip.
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
        let context = cairn_core::internal::callback::run_context::lookup_run_by_id(
            &orch.db.local,
            "run-feature",
        )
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
            prior_publication_since_ms: None,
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

        // Its barrier is done. Settlement releases the branch before the call
        // waits inline for its write checks, which can outlast their start
        // bound by minutes: the call stays open, the branch does not.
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

        // Its owner's one lever in this window: a cancel ends the call's wait
        // for write checks rather than being refused as still publishing.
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

        // The call answers later with its write-check summary; the row settles
        // once and its already-released hold is not released twice.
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

        // A second runner has only the durable settlement, not BatchControl's
        // in-memory binding. Its result must publish against the grant head.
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

        // The grant-timeout cases reuse this store and runner once every batch
        // here has answered.
        detached::settle_answered_inline(&orch, &orch.db.local, &restarted_id, &verdict, &text)
            .await;
        super::grant_timeout_tests::verify_grant_timeouts(fx, orch).await;
    }
}

#[cfg(test)]
mod slot_publication_tests {
    use super::*;
    use cairn_core::internal::jj::tests::git_stdout;
    use cairn_core::internal::runs::publication::testing::*;

    /// Concurrent committing captures share an immutable base. The first delta
    /// waits for the foreign hold; the second publication drains it before
    /// integrating its own work, without changing the first sealed delta.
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
        // A commit message outside a managed publication coordinate must not
        // cause grant to resolve an agent's branch or require a detached row.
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

        // A distinct job sharing the branch can capture before either batch
        // publishes. Only the publication, not the immutable capture, waits.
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

    /// Python reaches a page as `python3 -c`, never through uv; bun and shell
    /// pass; nothing else is a page-call program.
    #[test]
    fn a_page_call_runs_python_on_stdin_without_uv_and_nothing_but_its_programs() {
        // Both the uv form and the `python3 -c` fallback become `python3 -`
        // with the program on stdin, so a large submission never rides a
        // single argument.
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

/// Why an item that could otherwise suspend ended at the host-item window: the
/// call had nothing to park on, so its answer had to arrive while the
/// transport above it was still waiting.
pub(crate) const UNPARKED_HOST_BATCH_WHY: &str = "This call had no `run` tool call of its own to suspend on, so it had to answer inside the window its transport waits for. A `cairn.run` from @cairn/sdk inside a shell or script item is the usual case; two byte-identical `run` calls issued together are the other. Make the call as a top-level `run` item to let it run to its declared timeout.";

/// What a response item journals, and an MCP-tool item reports, when the run
/// that called it was stopped.
pub(crate) const RUN_STOPPED_REASON: &str = "the run that called it was stopped before it answered";

/// How often a suspended host batch looks for the stop that cancels it. A stop
/// marks the suspension row and nothing else, and only this batch's own task
/// can end its response and MCP-tool items, so it has to look.
const HOST_BATCH_STOP_POLL: std::time::Duration = std::time::Duration::from_secs(1);

/// What this batch may legally take: sequential items run one after another,
/// parallel items overlap, and the whole is bounded by the ceiling.
/// `CellRequest.timeout_ms` is the request's own bound, so it must say this
/// rather than a fleet default that no item in the batch is held to.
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
        return MAX_RUN_ITEM_TIMEOUT_MS;
    }
    let budget = if sequential {
        budgets
            .into_iter()
            .fold(0u32, |total, ms| total.saturating_add(ms))
    } else {
        budgets.into_iter().max().unwrap_or(MAX_RUN_ITEM_TIMEOUT_MS)
    };
    budget.min(MAX_RUN_ITEM_TIMEOUT_MS)
}

/// The batch's items as [`cairn_common::run_contract::declared_need`] sees
/// them, read from the payload rather than from the resolved items, since
/// [`apply_run_item_timeouts`] fills in the clamp and an omitted bound becomes
/// indistinguishable from a declared six hours.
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

/// The batch ceiling as an instant: past it, nothing about this batch is wanted.
///
/// The authority that already cancels a batch which never ends, so no horizon
/// derived for the batch ever reaches past it.
fn batch_ceiling_horizon_unix_ms() -> u64 {
    cairn_core::internal::fleet::unix_time_ms().saturating_add(RUN_BATCH_CEILING.as_millis() as u64)
}

/// The instant past which nobody is waiting for room for this batch.
///
/// The one number both sides honour: the executor holds this batch's queue entry
/// until here, and the runner waits for it until here. It is the batch's own
/// declared bound when it made one, and the batch ceiling otherwise.
///
/// A declared bound counts from when the batch starts waiting for room, which
/// is after its job's execution home is in hand, never from when the call
/// arrived. Provisioning the home is not waiting for a busy machine: an idle
/// host can take seconds to stand one up, and charging that to a batch whose
/// items declared one second would refuse the batch with no contention
/// anywhere.
///
/// Computed once per batch and never refreshed. A refreshed horizon measures
/// the attempt rather than the batch, which is exactly how a twenty-second queue
/// budget came to stand in for an agent's real patience.
fn room_wait_horizon_unix_ms(
    budget: Option<std::time::Duration>,
    ceiling_horizon_unix_ms: u64,
) -> u64 {
    match budget {
        Some(budget) => cairn_core::internal::fleet::unix_time_ms()
            .saturating_add(budget.as_millis() as u64)
            .min(ceiling_horizon_unix_ms),
        None => ceiling_horizon_unix_ms,
    }
}

/// Settle every process item's kill bound once, before the dispatch seam, so no
/// layer below has to re-derive it.
///
/// Response, decide, and MCP-tool items keep the caller's ask instead: when one
/// times out, its failure has to say what was asked as well as what was
/// enforced, and [`response_item_bound`] and [`host_item_bound`] derive both
/// where the item runs.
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

/// Aborts a spawned task if dropped before it is awaited to completion.
///
/// A bare `tokio::spawn` handle detaches on drop, so a cancelled handler future
/// would leave parallel `run` items executing with nobody listening. Wrapping
/// each handle here propagates cancellation: dropping the guard aborts the task,
/// which drops the item's future and its kill-on-drop guard, reaping the tree.
struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Refuse a target under a retired thread surface (`cairn:~/procedures/...`)
/// with the service shape that replaced it, before the skill-script resolver
/// can answer with a true sentence about a resource the caller never named.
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

/// Handle run tool call - an ordered batch of synchronous shell commands and
/// skill-script invocations. Parallel by default; `sequential` runs in order.
pub async fn handle_run(orch: &Orchestrator, request: &McpCallbackRequest) -> String {
    let (payload, mut adjustments) = match normalize_run_payload(orch, &request.payload) {
        Ok(normalized) => normalized,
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

/// Whether `text` is a hand-off that a later result answers instead.
fn is_suspension_marker(text: &str) -> bool {
    text == RUN_BATCH_SUSPENDED_MARKER
        || text == RUN_ITEM_SUSPENDED_MARKER
        || text.starts_with(crate::handlers::owned_wait::WAIT_SUSPENDED_MARKER)
}

/// Give the reply its batch's handle, beside its text rather than in it: the
/// model-facing edges show its line first
/// ([`cairn_common::read::RunBatchEnvelope::presented`]), code reads it as
/// data, and nothing that reads the batch's own opening or output sees it. A
/// suspension hand-off takes none; its resumed result carries it.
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

/// A run payload as the host carries it out: its keys repaired by the run
/// grammar, each string `executor` confirmed against this runner's fleet (one
/// snapshot for the whole call, so every string in it is read against the same
/// machines), and admission classes that cannot raise dropped. The one entry
/// for a call the host executes, whether it arrived as `run` or nested in
/// another verb.
fn normalize_run_payload(
    orch: &Orchestrator,
    raw: &serde_json::Value,
) -> Result<(serde_json::Value, Vec<cairn_common::adjustment::Adjustment>), String> {
    let names = orch.fleet.placement_names();
    let (mut payload, mut adjustments) = cairn_common::run_grammar::normalize_run_input_in(
        raw,
        cairn_common::executor_shorthand::ShorthandScope::Fleet(&names),
    )?;
    drop_classes_that_do_not_raise(&mut payload, &mut adjustments);
    Ok((payload, adjustments))
}

/// The nested call's side of [`handle_normalized_run`]: how it answers, and
/// the batch's handle once the call has answered with it.
struct NestedCall {
    answer: NestedAnswer,
    detached: std::sync::OnceLock<String>,
    /// The JavaScript cell this call answers to, when it is one's child.
    inline: Option<InlineChild>,
    /// The child's mark, handed to its batch's control to hold for the
    /// batch's whole life.
    mark: std::sync::Mutex<Option<InlineChildMark>>,
    /// The batch's handle, once its ledger has numbered it.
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

/// A nested call's reply as the envelope it carries; plain text becomes one.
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
    })
}

/// The `waitFor` a batch carries, or why the batch cannot carry it: a wait is
/// host control flow and the only item of its batch.
fn wait_item(payload: &RunPayload) -> Option<Result<&types::WaitFor, &'static str>> {
    let item = payload
        .commands
        .iter()
        .find(|item| item.wait_for.is_some())?;
    if payload.commands.len() != 1 {
        return Some(Err(
            "A waitFor item must be the only item in its run batch (it suspends the caller).",
        ));
    }
    if payload.branch.is_some() || payload.commit_msg.is_some() {
        return Some(Err("A waitFor run cannot use branch or commit_msg; it is host control flow and does not execute in a worktree."));
    }
    if payload.sequential.is_some() || payload.stop_on_error.is_some() {
        return Some(Err("A waitFor run cannot use sequential or stop_on_error; the batch contains exactly one control-flow item."));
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
        return Some(Err("A waitFor item cannot include command, target, code, repl, payload, interpreter, timeout, or background."));
    }
    item.wait_for.as_ref().map(Ok)
}

/// What a JavaScript cell's child `run` came to. None of them is a
/// suspension: the cell reads a settled result, a handle, or why not.
#[derive(Debug)]
pub enum InlineChildRun {
    /// The batch, or the wait, answered inside the cell's time.
    Settled(cairn_common::read::RunBatchEnvelope),
    /// The batch was admitted and runs on past the call: `handle` reads its
    /// lifecycle, and its result reaches the job as a notice. Not a result.
    Detached {
        handle: String,
        envelope: cairn_common::read::RunBatchEnvelope,
    },
    /// Refused before any effect, naming the top-level call that can do it.
    Refused(String),
    /// The cell's time ran out on a wait; nothing was armed.
    Expired(String),
}

/// Why a run a JavaScript cell asked for cannot run inside the cell, before
/// anything about it takes effect.
fn inline_child_refusal(payload: &RunPayload) -> Option<&'static str> {
    if payload.from.is_some() || !payload.patch.is_empty() {
        return Some("Re-running a recorded batch (`from`) cannot be done inside a JavaScript cell. Call `run({from})` at top level.");
    }
    if crate::handlers::workflows::detect_workflow_target(&payload.commands).is_some() {
        return Some("A workflow target starts a workflow node and suspends its caller until the workflow finishes, which a JavaScript cell cannot do. Call it as a top-level `run` item.");
    }
    None
}

/// Run `child`, a `run` call a JavaScript cell made, through the same
/// normalisation, admission, fences, placement and publication as
/// [`handle_run`], answering to `inline`'s deadline.
///
/// The caller has already authenticated `child` under the cell's parent call
/// and minted its callback id; nothing in its payload selects this mode. The
/// batch holds the child's mark for its whole life, so an approval it raises
/// waits inline for this exact child's answer and is withdrawn rather than
/// parked on the parent's turn. A `waitFor` item waits inline
/// ([`crate::handlers::owned_wait::handle_inline_child_wait`]). Whatever ends
/// the call first (the cell's deadline, its cancellation, the future being
/// dropped), an admitted batch is detached rather than cancelled or capped,
/// so its late outcome reaches the job.
pub async fn handle_inline_child_run(
    orch: &Orchestrator,
    child: &McpCallbackRequest,
    inline: InlineChild,
) -> InlineChildRun {
    let (payload, mut adjustments) = match normalize_run_payload(orch, &child.payload) {
        Ok(normalized) => normalized,
        Err(error) => return InlineChildRun::Refused(error),
    };
    let mut normalized = child.clone();
    normalized.payload = payload;
    let parsed: RunPayload = match super::parse_payload(&normalized) {
        Ok(parsed) => parsed,
        Err(error) => return InlineChildRun::Refused(error),
    };
    if let Some(refusal) = inline_child_refusal(&parsed) {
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
        // Nothing beneath an inline child parks, so a hand-off here means a
        // path that should not exist; it is still never read as a result.
        (None, Some(handle)) if suspended => InlineChildRun::Detached { handle, envelope },
        (None, None) if suspended => InlineChildRun::Expired(
            "The batch handed off without a handle this cell can read; its result was not returned here.".into(),
        ),
        // Refused before its ledger opened (the call was never admitted as a
        // batch), or refused as invalid input while it was prepared.
        (None, None) => InlineChildRun::Refused(envelope.text),
        _ if envelope.invalid_input => InlineChildRun::Refused(envelope.text),
        _ => InlineChildRun::Settled(envelope),
    }
}

/// Run `request` (a `run` payload carried by another verb's call) through the
/// same normalisation, admission, fence and containment as [`handle_run`],
/// answering as `answer` says. The request carries no tool use id, so the
/// batch is never correlated with, steered through, or parked on the
/// carrying call.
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
                // A nested run answers inside another verb's result, which has its
            // own opening, so it takes no handle line.
            handle_normalized_run(orch, &normalized, &mut adjustments, &mut None, Some(&call)).await;
            run_reply_with_adjustments(reply, &adjustments)
        }
        Err(error) => run_input_refusal(error),
    };
    NestedRun {
        envelope: reply_envelope(reply),
        detached: call.detached.into_inner(),
    }
}

/// Why this batch's call cannot be suspended and resumed in place.
fn unresumable_reason(control: &BatchControl) -> &'static str {
    match control.nested.get() {
        Some(NestedAnswer::InlineChild) => INLINE_CHILD_DETACHED,
        Some(_) => NESTED_IN_WRITE,
        None => NO_RESUMABLE_CALL,
    }
}

/// Why this batch went to the background at once.
fn background_reason(control: &BatchControl) -> &'static str {
    match control.nested.get() {
        Some(NestedAnswer::HandleAtOnce) => FILED_WITHOUT_WAIT,
        _ => BACKGROUND_REQUESTED,
    }
}

/// A stated `admission.class` only ever raises what an item's command
/// classifies as (cairn/8888), so one at or below it states nothing: it is
/// taken off the item, with the admission when nothing else is stated, and
/// named in an `Adjusted:` line. A call-level class is judged the same way
/// against the heaviest of the batch's commands; inline code and scripts
/// classify as their program, so a batch of them keeps its stated class.
/// Judged here rather than in the shared run grammar because classifying a
/// command is the executor wire's behaviour, which that grammar does not name.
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

/// The call-level half of [`drop_classes_that_do_not_raise`], alone: a
/// re-run judges its call's class once its items are known, and never
/// rewrites the statements its recorded items carry.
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

/// Resolve every item of `payload`, then carry the call's own `admission`
/// onto the resolved process items, so each reader of the batch's statement
/// ([`batch_statement`], and the process batch dispatch sends) finds it there.
async fn resolve_batch_items(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    run_context: Option<&cairn_core::internal::callback::run_context::RunContext>,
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

/// The batch's statement as one, read from its resolved process items: what
/// the request ledger records and what placement prices its home by. The
/// executor combines the same items the same way
/// (`ProcessBatch::stated_admission`).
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

/// Decorate only the actual reply, after every early and routed return. Notes
/// follow the output so existing image byte anchors and failure openings stay
/// valid; no downstream execution path has to remember to carry them.
fn run_reply_with_adjustments(
    reply: String,
    adjustments: &[cairn_common::adjustment::Adjustment],
) -> String {
    if adjustments.is_empty() {
        return reply;
    }
    match serde_json::from_str::<cairn_common::read::RunBatchEnvelope>(&reply) {
        Ok(mut envelope) => {
            // A wait's hand-off may carry a detail sentence after its marker;
            // its resumed result carries these adjustments instead.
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

/// `adjustments` gains any a re-run's expansion made, and `line` is set to the
/// batch's handle line once its ledger row numbers it.
async fn handle_normalized_run(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    adjustments: &mut Vec<cairn_common::adjustment::Adjustment>,
    line: &mut Option<cairn_common::read::BatchHandle>,
    nested: Option<&NestedCall>,
) -> String {
    let arrival = tokio::time::Instant::now();
    let payload: RunPayload = match super::parse_payload(request) {
        Ok(payload) => payload,
        Err(error) => return run_input_refusal(error),
    };
    // A re-run becomes the batch it names before anything else reads it; the
    // call itself (`request`) is left as sent, which is what its correlation
    // and reissue checks compare against the provider's record of the call.
    let rerun::Expanded {
        payload,
        rerun,
        adjustments: expansion,
    } = match rerun::expand(orch, request, payload).await {
        Ok(expanded) => expanded,
        Err(refusal) => return run_input_refusal(refusal),
    };
    adjustments.extend(expansion);

    if payload.commands.is_empty() {
        return run_input_refusal(
            "Invalid payload: `commands` must contain at least one item".to_string(),
        );
    }

    if let Err(error) = refuse_retired_surface_targets(orch, request, &payload).await {
        return run_envelope(error, Vec::new());
    }

    let commit_present = payload.commit_msg.is_some();

    // A project service never commits, and runs against the base tip: its
    // batches are verdict-only, so tracked writes are discarded. The dispatch
    // gate already refuses a commit; this is the batch's own guarantee. Which
    // tree the batch runs on waits for its items: only a tree-bound batch has
    // one ([`BatchCoordinate::decide`]).
    // A page's call runs only as a page-call batch: placed on a machine that
    // proved the page-call policy, against no checkout. Decided here, from the
    // run's delegation, never from anything the payload says.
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

    // A thread writes no tracked files, and a thread runs ON the base branch: a
    // seal from this batch publishes to the project's default branch with no PR
    // behind it. Asked FIRST, ahead of every branch below that can act — the
    // waitFor arm's host control flow and, critically, the workflow arm, which
    // starts a workflow node and durably suspends the caller. A refusal placed
    // after item-specific dispatch is not fail-closed, however early it looks in
    // the executing path. Only a batch that actually carries a `commit_msg` pays
    // the lookup, and the gate itself is the one the `write` verb takes, so the
    // two commit-capable verbs answer to a single predicate.
    if commit_present {
        if let Some(refusal) =
            cairn_core::internal::callback::run_context::commit_posture_refusal(&orch.db, request)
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

    // A run item targeting a workflow URI is a DELEGATION, not a subprocess: it
    // starts a workflow node under the caller and durably suspends the caller
    // (reusing the call-packet suspend/resume tail), off the 600s run-item path.
    // It must be the sole item in its batch, since it suspends the whole call.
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

    // A nested batch is not the carrying call's own `run` call, so it never
    // claims a tool use of the turn.
    let correlated = match nested {
        Some(_) => None,
        None => correlate_batch_call(orch, request).await,
    };
    let inferred_tool_use = correlated.is_some();
    let request = correlated.as_ref().unwrap_or(request);
    // What the batch runs travels on its own request: a re-run's expansion,
    // stamped with the call's origin, under the call's own identity.
    let expanded = rerun.as_ref().map(|_| {
        let mut runs = serde_json::to_value(&payload).expect("run payload serializes");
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
        None => CallDeadlines::for_batch(
            arrival,
            request,
            expanded.as_ref().unwrap_or(&request.payload),
        ),
    };
    // A reissue is a transport retrying a call whose answer was lost. A
    // cell's child has no transport of its own to retry it, and a cell that
    // runs the same batch twice means to.
    if inline.is_none() {
        if let Some(refusal) = reissue_refusal(orch, request).await {
            answer_timeline::set_outcome(AnswerOutcome::Refused);
            return run_envelope(refusal.to_string(), Vec::new());
        }
    }
    // Everything from here touches the store, jj, git, the fleet, or the
    // network, so it runs on the batch's own task, through publication. The
    // call's future only waits for it, and always answers by its deadline.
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
    control
        .ledger
        .open(
            orch,
            request,
            &control.request_id,
            commit_present,
            control.arrived_ms,
            ledger::Recorded::of(
                &payload,
                &input,
                rerun
                    .as_ref()
                    .map(|rerun| (rerun.source_request_id.as_str(), rerun.patches.as_slice())),
            ),
        )
        .await;
    if let Some(nested) = nested {
        let _ = nested.handle.set(control.handle());
    }
    if control.ledger.number().is_some() {
        *line = Some(cairn_common::read::BatchHandle {
            uri: control.handle(),
            rerun_of: rerun.as_ref().map(|rerun| rerun.source_handle.clone()),
            patches: rerun.as_ref().map_or(0, |rerun| rerun.patches.len()),
        });
    }
    // A service call's batches end with the call: its supervisor stops what
    // is still in flight when the call ends (`project_services::end_run`).
    let held_run = request.run_id.clone().filter(|_| service_branch.is_some());
    if let Some(run_id) = held_run.as_deref() {
        // If the call has already ended, the batch is not held, and nothing
        // else will stop it: cancel it here before it is placed.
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
    let (task_adjustments, task_line) = (adjustments.clone(), line.clone());
    log::info!(
        "run batch {} starts for run {}",
        control.request_id,
        request.run_id.as_deref().unwrap_or("(none)")
    );
    let live = detached::LiveBatch::claim(&control);
    // Registered before anything is placed, so no result of this batch is
    // acknowledged before its answer has reached where it was going.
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
        let mut answer = BatchAnswer::from_envelope(envelope);
        // Inline replies are decorated by handle_run. Durable delivery bypasses
        // that wrapper and reads resume_text instead.
        if !answer.item_suspended {
            answer.resume_text =
                cairn_common::adjustment::with_summary(answer.resume_text, &task_adjustments);
            answer.handle_line = task_line
                .as_ref()
                .map(cairn_common::read::BatchHandle::line);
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
    // A call that answered with the batch's handle (detached, backgrounded,
    // steered, or ended with its turn) already names it.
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
    reply
}

/// A page-call item's spec: a shell command, or code run by `bun` or by
/// `python3 -c`. Python never runs through `uv` for a page: the batch is
/// offline with no dependencies to resolve, and `uv` would add its binary,
/// cache and managed interpreters to what the page-call policy must admit.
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
            // Python reaches a page as `python3 -` reading the program on
            // stdin, never `python3 -c <program>` and never `uv`. Stdin keeps
            // the no-uv decision (an offline batch resolves no dependencies,
            // and uv would widen the allow-list) and avoids `MAX_ARG_STRLEN`:
            // the judge's 64K-character limit can exceed Linux's 128 KiB cap
            // on a single argument once encoded.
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

/// What a page-call batch asks of its machine: both page-call edges measured
/// refused, and a probe that ran every program its items execute.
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

/// Which tree a batch runs against, decided once its items are classified.
#[derive(Debug, PartialEq, Eq)]
struct BatchCoordinate {
    /// The revision a `branch:` run resolves and runs against.
    branch: Option<String>,
    /// Tracked writes are discarded and nothing publishes.
    verdict_only: bool,
    /// The batch resolves its job's own coordinate (the head it may commit
    /// onto). A service job has none: it never commits, and its tree-bound
    /// batches run on the default branch.
    own_coordinate: bool,
}

impl BatchCoordinate {
    /// `explicit` is the caller's `branch`, `service_branch` the default branch
    /// of the service the batch runs for, and `tree_bound` whether the batch
    /// holds shell or script items (inline code included).
    ///
    /// A branch the caller named is refused on a host batch, which holds no
    /// tree. A service's own default is not a request, so it applies only to a
    /// tree-bound batch: an MCP tool or response from a service
    /// runs on the host like anyone's, and is verdict-only all the same.
    fn decide(
        explicit: Option<String>,
        service_branch: Option<String>,
        tree_bound: bool,
    ) -> Result<Self, &'static str> {
        if explicit.is_some() && !tree_bound {
            return Err("The branch option applies only to tree-bound shell or script batches; MCP-tool, response, model, and REPL batches run on the host. Drop `branch` to run this batch there.");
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

/// Resolve a provisional placement hint without holding the branch. The grant
/// resolves the execution base again, ordered against branch writers.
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

/// Prepare, place, run, and settle one `run` batch, returning its envelope.
/// Runs on the batch's own task ([`handle_run`]).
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

    // Advisory nudge: if any shell item wraps an interpreter one-liner
    // (`python3 -c`, `bun -e`, a `python <<EOF` heredoc, …), surface a one-line
    // tip pointing at inline `{code, interpreter}`. Computed once here and
    // appended to the composed output below; never affects success/exit status.
    let interpreter_tip = tip::interpreter_tip(&payload.commands);

    // Resolve authenticated agent context once for the whole batch. A supplied
    // run ID is authoritative and must resolve; it never degrades into an ambient
    // cwd-scoped operation. Requests without a run ID are separately typed
    // ambient/user operations.
    let (run_context, run_db) = if request.run_id.is_some() {
        match cairn_core::internal::callback::run_context::lookup_run_routed(&orch.db, request)
            .await
        {
            Ok((context, owning_db)) => (Some(context), Some(owning_db)),
            Err(error) => return run_envelope(error, Vec::new()),
        }
    } else {
        (None, None)
    };
    if let Some(context) = run_context.as_ref() {
        control.set_owner(detached::BatchOwner {
            job_id: context.job_id.clone(),
            home: cairn_core::internal::callback::run_context::lookup_home_uri_routed(
                &orch.db, request,
            )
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

    // Resolve every item before any placement or managed-workspace preparation,
    // so the dispatch seam below can serve a batch of reads without consuming a
    // build-slot admission.
    let mut resolved = resolve_batch_items(orch, request, run_context.as_ref(), &payload).await;
    if page_call {
        for (_, spec) in resolved.iter_mut() {
            let taken = std::mem::replace(spec, Err(String::new()));
            *spec = taken.and_then(page_call_spec);
        }
    }
    control.set_items(resolved.iter().map(|(header, _)| header.clone()).collect());

    // Executor containment and the logical fence adjudicate filesystem crossings.
    // Placement is a preflight batch invariant. A call may contain exactly one
    // execution class: tree-bound processes, host MCP gateway calls, or persistent
    // REPL sends. Splitting a mixed call here would violate batch ordering and the
    // single commit barrier, so reject before any item starts.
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
    let coordinate = if page_call {
        // The dispatch gate already refused these; the batch's own guarantee
        // is that nothing in the payload chooses a tree or a machine for it.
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
    // On a host batch, `executor` chooses which machine serves each
    // machine-service MCP call and nothing else, so any other host item is
    // refused by name. Routing settles every such call before anything runs.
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
                |key| {
                    cairn_core::internal::project_services::supervisor::machine::instances(
                        orch, key,
                    )
                },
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
        // One capture: a managed branch (own or another owner's) is prepared
        // against its declared base here, before anything is materialized, and
        // the batch checks out exactly the captured commit. An exact revision
        // is captured as it stands. A refusal (including "conflicts with
        // base") runs nothing and wakes nobody.
        match cairn_core::internal::runs::branch::capture_for_run(orch, request, branch).await {
            Ok(captured) => Some(captured),
            Err(error) => return run_envelope(error.to_string(), Vec::new()),
        }
    } else {
        None
    };
    // Builders verify constants through `run branch:main` as often as through
    // `read ?branch=main`, so the result names the tree it ran against with the
    // same label a read header carries.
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
    // Settled once, before `payload` is consumed by either settlement site. An
    // all-whitespace reason is no reason at all: the escape is audited, so it
    // must actually say something.
    let marker_escape = payload
        .conflict_markers_reason
        .as_deref()
        .map(str::trim)
        .filter(|reason| !reason.is_empty())
        .map(ToOwned::to_owned);
    let stop_on_error = payload.stop_on_error.unwrap_or(true);
    control.set_stops_at_first_failure(sequential && stop_on_error);

    // Authenticated jobs resolve repository identity and the provisional head
    // from their durable run coordinate. Process cwd is scratch residence.
    let logical_resolution = if coordinate.own_coordinate && run_context.is_some() {
        match resolve_provisional_for_batch(orch, request, control, has_process, deadlines).await {
            Ok(resolution) => Some(resolution),
            Err(error) => return run_envelope(error, Vec::new()),
        }
    } else {
        None
    };

    // Item timeouts settle before the dispatch seam so a served read and a
    // real execution work to the same budget. `buildSlots.defaultTimeoutSeconds`
    // deliberately does not appear here: it bounds slot lifetime and the
    // executor watchdog, never an agent's command.
    apply_run_item_timeouts(&mut resolved);

    // The dispatch seam (tenet 1246). A read-shaped item with a read equivalent
    // is served as that read here: after the head coordinate is known, so it
    // reads the content `read` reads, and before any lease or slot admission
    // exists, so it never enters the scheduler. A batch that needs a machine
    // for any item runs whole on one, and each read-shaped item in it says why
    // in a trailing note. A branch-scoped run is a verdict about another
    // coordinate and runs on a machine; a page call's command is never served
    // against the project's content, and is not an agent's to be told why.
    let machine_notes: Vec<(usize, String)> = if page_call {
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
                cairn_core::internal::callback::reminders::claim_final_reminders(
                    orch,
                    run_structure_bytes(&outcomes),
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

    // Ambient user operations retain a physical VCS observer only for the
    // explicitly supplied checkout. Authenticated jobs never select one by cwd.
    let vcs = if run_context.is_none() && branch_target.is_none() {
        Some(
            cairn_core::internal::git::worktree_vcs::resolve_worktree_vcs(
                orch,
                std::path::Path::new(&cwd),
            ),
        )
    } else {
        None
    };
    let status_before = if payload.commit_msg.is_none() {
        vcs.as_ref()
            .and_then(|vcs| vcs.snapshot(std::path::Path::new(&cwd)).ok())
    } else {
        None
    };

    // The process residence is never compared with a project checkout.
    let repo_root: Option<String> = None;

    // Ambient operations may receive advisory notes for redundant checkout changes.
    // Authenticated jobs have no repository cwd, so no project path is supplied.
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
            &redacted[..redacted.len().min(100)],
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
        verdict_branch: payload.branch.clone(),
        cwd: cwd.clone(),
        selector_json: payload
            .executor
            .as_ref()
            .and_then(|selector| serde_json::to_string(selector).ok()),
        stated: batch_statement(&resolved, sequential),
    });

    // The node scratch: this batch's `$TMPDIR` wherever it lands. Resolved
    // before residence, because a live terminal or REPL holding it draws a
    // batch with no selector of its own to that process's machine, as if the
    // batch had named it, when that machine can take it. Affinity, never a
    // pin: when no holder's machine can, the batch is placed as it otherwise
    // would be. An explicit selector always wins, and the result then says
    // what a holder elsewhere has not yet written back.
    let node_scratch = match (has_process, run_context.as_ref(), run_db.as_deref()) {
        (true, Some(ctx), Some(db)) if !page_call => {
            match cairn_core::internal::node_scratch::grant_for_job(orch, db, &ctx.job_id).await {
                Ok(scratch) => scratch,
                Err(error) => return run_envelope(error, Vec::new()),
            }
        }
        _ => None,
    };
    // The node's placement default, and the note owed when the fleet cleared
    // the one it had. Read for every agent tree-bound batch, so the note
    // reaches the next result whatever that batch names; applied only when the
    // call names no machine of its own (`selector::EffectiveSelector`).
    let (node_default, default_clear_notice) = match (run_context.as_ref(), run_db.as_deref()) {
        (Some(ctx), Some(db)) if selector::default_applies(page_call, has_process, true) => {
            cairn_core::internal::fleet::placement_default::for_job_work(db, &ctx.job_id).await
        }
        _ => (None, None),
    };
    // A cited standing grant decides the machine and the widening before
    // anything else reads the selector: a conflicting call-level selector is
    // refused naming the grant's machine, and the batch is logged as a use.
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
    // What the holders' affinity did with this batch. Carried to every
    // outcome, so a refusal on a holder's machine names the holder rather than
    // reading as a selector the agent passed.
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
    // The default that placed this batch, when one did: its label on the
    // first line and its suffix on every refusal.
    let node_default = effective
        .as_ref()
        .and_then(selector::EffectiveSelector::node_default)
        .cloned();
    // What placement reads, and what the shells' `CAIRN_BATCH_EXECUTOR`
    // carries, which is only the call-level selector, never a default or affinity.
    let selectors = selector::BatchSelectors::of(effective.as_ref());
    let batch_residence = match if page_call {
        // A page call has no execution home: it runs wherever the page-call
        // policy is proven, in a directory of its own.
        Ok(BatchResidence::Detached)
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
        // No checkout and no object transfer: a scratch cell, owned by the
        // project's page calls, in which the executor makes each batch a
        // fresh directory of its own and removes it when the batch ends.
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
            let root = std::process::Command::new("git")
                .args(["rev-parse", "--show-toplevel"])
                .current_dir(&cwd)
                .output()
                .ok()?;
            let head = std::process::Command::new("git")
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
            let ceiling_horizon_unix_ms = batch_ceiling_horizon_unix_ms();
            // A page call's environment is its run and nothing else; the
            // executor adds its relay and the batch's own capability. Its
            // machine is any one that proved the page-call policy and ran
            // every program the items execute.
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
            // Whether the job's work spawns fenced, for the home acquired for
            // it: the agent's fence dial, as dispatch reads it for the batch.
            // Dispatch restamps the batch's own request from its items.
            let fenced_spawn = page_call
                || matches!(
                    cairn_core::internal::authorization::fence::resolve_run_fence(orch, request).await,
                    cairn_core::internal::authorization::fence::RunFenceResolution::Resolved(_, fence)
                        if cairn_core::internal::services::sandbox::sandbox_applies(fence)
                );
            let mut template = CellRequest {
                // Minted when the call arrived, so the call's durable record
                // and its cancellation name the request before placement.
                request_id: control.request_id.clone(),
                // Minted per attempt. A batch that waits for room is presented
                // more than once, and those are attempts of one request: the
                // request id is what a cancellation and a suspension both name,
                // so it is the only identity fixed here.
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
                                cairn_core::internal::jobs::queries::home_uri_for_job(
                                    db,
                                    &ctx.job_id,
                                )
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
                // The ceiling until the batch starts waiting for room, when
                // `BatchPlacement::begin_waiting_for_room` narrows it to the
                // batch's declared bound, once, for every later presentation.
                wait_horizon_unix_ms: ceiling_horizon_unix_ms,
                waiting_since_unix_ms: cairn_core::internal::fleet::unix_time_ms(),
                timeout_ms: batch_execution_budget_ms(&resolved, sequential).into(),
                mutation_policy,
                requesting_job_id: run_context.as_ref().map(|ctx| ctx.job_id.clone()),
                // Placement is settled by the lease when there is one; the
                // affinity key only steers cell selection for unbound batches.
                affinity_key: run_context.as_ref().map(|ctx| ctx.run_id.clone()),
                // A page call's selector is the page-call policy's, set above
                // and never a declared one.
                executor: selectors
                    .placement
                    .clone()
                    .or_else(|| payload.executor.clone()),
                pinned_executor_id: None,
                // An agent's batch is home-bound unless its own selector sent it
                // elsewhere: its working tree is a leased cell that a residency
                // already placed, and the pin each attempt sets states where. This
                // is the case the mobility fact exists for -- untargeted here
                // means "nothing further to say", not "put it anywhere".
                placement_mobility:
                    cairn_common::executor_protocol::PlacementMobility::PinnedOrColocated,
                // An agent's batch publishes output, not a verdict, so no
                // platform's answer counts more than another's here.
                verdict_platforms: Vec::new(),
                avoided_executor_ids: Vec::new(),
                project_requirements: Default::default(),
                sealed_workspace_check: None,
                command_resource_identity: None,
                resource_reservation: Default::default(),
                learned_estimate: None,
                scratch_sync: None,
                pin_basis: None,
                home_affinity: None,
                publication: None,
                // Dispatch sets what the batch's items ask of their executor.
                required_peer_features: Vec::new(),
                fenced_spawn,
            };
            // Where the scratch is warm is placement affinity: each candidate
            // is priced by how long bringing it current there would take.
            if let Some((_, resolved)) = node_scratch.as_ref() {
                template.scratch_sync = Some(
                    cairn_core::internal::node_scratch::placement::estimate(orch, resolved).await,
                );
                if let Some(estimate) = template.scratch_sync.as_mut() {
                    estimate.holder_executor_id = scratch_holder;
                }
            }
            let placement = BatchPlacement {
                // An agent job executes everything in one home: this batch, the
                // job's terminals, its REPLs, and any of its runs that outlive
                // their timeout. Acquiring that home is part of placing the
                // batch, not a precondition checked above it, which is what lets
                // a contended acquisition wait like any other placement.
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
                // The agent's own bound on how long this batch may spend
                // looking for room. A batch with an undeclared item runs to
                // completion and is content to wait out a busy machine (the
                // ceiling alone bounds it); a batch that bounded EVERY item
                // said what it is worth, and queueing past that would keep the
                // letter of the bound and none of its meaning.
                capacity_wait_budget: cairn_common::run_contract::declared_need(
                    declared_items(&payload),
                    sequential,
                ),
                ceiling_horizon_unix_ms,
                node_default: node_default.is_some(),
                home_selector: selectors.declared.clone(),
                hermetic_pin: None,
                hosted_work: cairn_core::internal::fleet::HostedWork::of_batch(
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
                        ctx,
                        &control.request_id,
                        &resolved,
                        inferred_tool_use,
                    )
                    .await
                }
                _ => Vec::new(),
            };
            let item_count = resolved.len();
            let batch = ResolvedRunBatch {
                request: request.clone(),
                run_context: run_context.clone(),
                output_owners,
                resolved,
                tool_use_id: tool_use_id.clone(),
                stop_on_error,
                originally_sequential: sequential,
                // Filled per attempt with the execution home that attempt got.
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
                // Publication reads repository identity off this, which every
                // attempt shares, so the template answers for all of them.
                routed_request: Some(placement.template.clone()),
                cwd,
                tool_use_id,
                cd_advisory,
                interpreter_tip,
                vcs,
                status_before,
                marker_escape: marker_escape.clone(),
                machine_notes,
                prior_publication_since_ms: None,
                item_count,
            };
            return off_frame(|| {
                run_routed_batch(orch, settlement, placement, batch, control, deadlines)
            })
            .await;
        }
    }

    // Everything below runs on the host: MCP gateway calls, REPL sends, model
    // calls, and items that failed to resolve. Tree-bound shell and script items
    // never reach here — a process batch that cannot be placed is refused above.
    let item_count = resolved.len();
    let batch = HostBatch {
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
        // Host items (MCP calls, REPL sends, model calls) have no `$TMPDIR`,
        // and no machine of the node's choosing.
        node_scratch: None,
        scratch_affinity: None,
        node_default: None,
        default_clear_notice: None,
        machine_notes,
        prior_publication_since_ms: None,
        item_count,
    };
    let suspendable = batch.may_outlive_grace();
    off_frame(|| run_host_batch(orch, settlement, batch, control, deadlines, suspendable)).await
}

/// A host-executed batch's items and what each needs to run, owned so the
/// batch can run on a task of its own when it may outlive its call.
pub struct HostBatch {
    request: McpCallbackRequest,
    cwd: String,
    tool_use_id: String,
    run_context: Option<cairn_core::internal::callback::run_context::RunContext>,
    resolved: Vec<(String, Result<RunSpec, String>)>,
    sequential: bool,
    stop_on_error: bool,
}

impl HostBatch {
    /// Whether the batch holds an item allowed to run past the grace window. A
    /// response item is: it runs as long as its definition declares. So is an
    /// MCP-tool item, whether it reaches a configured server or a machine
    /// service's resident: it runs to its declared `timeout`. So does a model
    /// door that says it may ([`ModelDoor::outlives_grace`]). Decide and REPL
    /// items are capped at the window and never need to suspend.
    ///
    /// [`ModelDoor::outlives_grace`]: cairn_common::run_contract::ModelDoor::outlives_grace
    fn may_outlive_grace(&self) -> bool {
        self.resolved.iter().any(|(_, spec)| match spec {
            Ok(RunSpec::ResponseCall { .. } | RunSpec::McpCall(_)) => true,
            Ok(RunSpec::ModelDoor { door, .. }) => door.outlives_grace(),
            _ => false,
        })
    }

    /// When this batch's call stops waiting for it and answers with its
    /// handle. The handle is the batch's, so one item that goes to the
    /// background takes the whole batch with it: its other items keep running
    /// in it and their results arrive with its notice.
    fn background(&self) -> Background {
        let mut background = Background::Never;
        for (_, spec) in &self.resolved {
            let (asked, timeout, unasked_goes) = match spec {
                Ok(RunSpec::McpCall(call)) => (call.background, call.timeout, true),
                // Every response definition declares a timeout of its own, so a
                // response item never goes to the background unasked.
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

/// Why a batch with an item that asked for `background: true` detached.
const BACKGROUND_REQUESTED: &str = "an item in it asked for `background: true`";

/// Why a batch with an MCP-tool item that declared no `timeout` detached.
const UNDECLARED_PAST_WINDOW: &str = "an MCP-tool call in it declared no `timeout` and was still running when this call's 120-second window closed";

/// Run a host batch's items: in order with fail-fast, or each on its own task.
/// `interrupt` reaches every response and MCP-tool item, and once it fires a
/// sequential batch starts nothing further. `batch_request_id` names the
/// batch whose durable row an MCP item that suspends takes its call over from.
async fn run_host_items(
    orch: &Orchestrator,
    batch: HostBatch,
    interrupt: Option<&InvocationInterrupt>,
    batch_request_id: Option<&str>,
) -> Vec<ItemOutcome> {
    let HostBatch {
        request,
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
                // A suspension re-runs the call, so it never ends the commands.
                detached::note_item_finished(
                    request_id,
                    index,
                    outcome.succeeded || outcome.suspended,
                );
            }
            // A suspend stops the (sequential) batch: the whole call re-runs on
            // resume once the fence is answered.
            let stop = outcome.suspended || (!outcome.succeeded && stop_on_error);
            outcomes.push(outcome);
            if stop {
                break;
            }
        }
        return outcomes;
    }
    // Parallel: each item runs on its own task so one item's wait never stalls
    // the others. Each handle is wrapped in an abort-on-drop guard so dropping
    // this future (client disconnect / MCP cancel) aborts every in-flight item,
    // which drops each item's kill-on-drop guard and reaps its process group —
    // detached `tokio::spawn` tasks would otherwise outlive the cancelled request.
    let mut handles = Vec::with_capacity(resolved.len());
    for (index, (header, spec)) in resolved.into_iter().enumerate() {
        let orch = orch.clone();
        let cwd = cwd.clone();
        let stream_id = run_item_stream_id(&tool_use_id, index);
        let run_context = run_context.clone();
        let request = request.clone();
        let interrupt = interrupt.cloned();
        let batch_request_id = batch_request_id.map(str::to_owned);
        handles.push(AbortOnDrop(cairn_common::task::spawn(async move {
            if let Some(request_id) = batch_request_id.as_deref() {
                detached::note_item_started(request_id, index);
            }
            let outcome = run_one(
                &orch,
                &request,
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

/// The host batch tail: the same settlement every batch takes, from the home.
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

/// Run and settle a host batch on the batch's own task.
///
/// A response or MCP-tool item may legitimately take minutes, so such a batch
/// may park like a routed one ([`answer_call`] decides), marked as holding no
/// tree, or go to the background ([`HostBatch::background`]). Its items are
/// reachable through the batch control's interrupter: the call caps them at
/// grace when it cannot park, a stop ends them while parked, a cancel through
/// its handle ends them in the background, and a dropped call cancels them.
/// Decide and REPL items are capped at the window and never need to park
/// (`suspendable` is false for a batch of only those).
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
    // A principal's cancel ends a host batch by interrupting its items, which
    // then fail. Its verdict names the cancel, as a routed batch's cancelled
    // outcome does, so neither the canceller's report nor the batch's notice
    // reads it as a failure of the batch's own.
    let verdict = match control.cancelled() {
        Some(_) if settled.verdict != detached::SUCCEEDED_VERDICT => "it was cancelled".to_string(),
        _ => settled.verdict.clone(),
    };
    control.set_verdict(verdict);
    settled_envelope(settled)
}

/// A host batch run under a given grace window, the way a `run` call runs it.
#[cfg(any(test, feature = "test-utils"))]
pub async fn run_suspendable_host_batch(
    orch: &Orchestrator,
    settlement: RunBatchSettlement,
    batch: HostBatch,
    grace: std::time::Duration,
) -> String {
    run_host_batch_declaring(orch, settlement, batch, grace, None).await
}

/// The same, for a batch that declared it needs `need`: past grace its call
/// is held on the socket until then rather than parked at once.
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
    // Live, and naming its items, for as long as its task runs, as a `run`
    // call's batch is, so a cancel through its handle reaches it and its page
    // can say what it is running.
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

/// A `run` call returns synchronously when its batch settles inside this window.
/// Past it the call suspends durably and the agent resumes with the same
/// composed result — one call in, one final result out.
///
/// Grace governs the SHAPE of the call; an item's `timeout` governs the fate of
/// that item. They are orthogonal: a ten-minute `timeout` still kills at ten
/// minutes, it just does not hold a socket open for ten minutes.
const RUN_GRACE_WINDOW: std::time::Duration =
    std::time::Duration::from_millis(cairn_common::run_contract::RUN_GRACE_WINDOW_MS);

/// Absolute ceiling for one `run` batch. Far above any legitimate build or test
/// suite, and well below the transport ceilings above it, so a command that
/// never exits fails loudly instead of parking its agent forever.
const RUN_BATCH_CEILING: std::time::Duration =
    std::time::Duration::from_millis(cairn_common::run_contract::RUN_BATCH_CEILING_MS as u64);

/// Resolve the grace window, honoring the `CAIRN_RUN_GRACE_MS` dev/test override
/// in milliseconds (parsed, non-empty) and falling back to the constant —
/// mirroring the `CAIRN_SESSION_STALENESS_SECS` convention. Suspension is
/// otherwise observable only by waiting two real minutes, which no test can
/// afford. Shortening grace is safe to do process-wide: a batch that cannot be
/// parked simply keeps awaiting inline and returns the same envelope.
///
/// [`RUN_BATCH_CEILING`] deliberately has no such override. Shortening it would
/// CANCEL every concurrent batch in the process, which is a very different blast
/// radius; its composed failure is covered by unit tests instead.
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

/// What a batch that hit [`RUN_BATCH_CEILING`] tells the agent. It names the
/// likely mistake, because the only command that runs this long is one that was
/// never going to exit.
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
        // The parked path answers from the same envelope by the same rule.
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

/// The job's execution home, and what a placement attempt needs to acquire it.
struct JobEnvironment {
    db: std::sync::Arc<cairn_core::internal::storage::LocalDb>,
    job_id: String,
    base_commit: String,
}

/// Everything one attempt at placing this batch needs, kept so a second attempt
/// can be made from the same facts rather than re-derived from the request.
pub struct BatchPlacement {
    /// The request every attempt is a variation of. `attempt_id` is the only
    /// thing that belongs to an attempt; everything else, the wait horizon
    /// included, is fixed for the batch.
    template: CellRequest,
    /// The job whose one execution home this batch runs in, when it has one.
    environment: Option<JobEnvironment>,
    /// Where the batch was decided to run before its environment was acquired.
    /// An attempt that acquires the environment decides again from where it
    /// actually is.
    residence: BatchResidence,
    /// Whether the batch declared a `commit_msg`, which decides whether its
    /// edits are kept or undone inside a shared execution home.
    commit_present: bool,
    /// How long the agent itself allowed this batch to spend looking for room,
    /// counted from [`BatchPlacement::begin_waiting_for_room`].
    capacity_wait_budget: Option<std::time::Duration>,
    /// The batch ceiling as an instant, fixed when placement began. Acquiring
    /// the job's execution home waits on this rather than on the declared
    /// budget, and the declared horizon is capped by it.
    ceiling_horizon_unix_ms: u64,
    /// The template's selector is the node's placement default, so the
    /// result's first line says so.
    node_default: bool,
    /// What the batch's caller declared, which the job's home is acquired
    /// under. Affinity reaches acquisition only as a preference, never a selector.
    home_selector: Option<ExecutorSelector>,
    /// The machine a commitless batch sent off a busy home is pinned to when
    /// it named none: the home's own, on a cell of its own there.
    hermetic_pin: Option<String>,
    /// What a fresh home acquired for this batch must have room to run: its
    /// class and its caller's stated admission.
    hosted_work: cairn_core::internal::fleet::HostedWork,
}

impl BatchPlacement {
    /// Start the batch's own clock: from here its declared budget bounds how
    /// long it waits for room, both in the executor's queue (the horizon every
    /// later presentation carries) and across re-presentations (the returned
    /// wait). Called once, when the batch first has the home it runs in.
    fn begin_waiting_for_room(&mut self) -> CapacityWait {
        self.template.wait_horizon_unix_ms =
            room_wait_horizon_unix_ms(self.capacity_wait_budget, self.ceiling_horizon_unix_ms);
        CapacityWait::new(self.capacity_wait_budget)
    }

    /// One attempt at placing this batch: its own identity, and the execution
    /// home it just acquired.
    ///
    /// The wait horizon is deliberately NOT touched here. It is the batch's
    /// answer to when its result stops being wanted, and a second presentation
    /// does not renew that answer any more than it renews the batch.
    ///
    /// `basis` is what the home pin rests on ([`pin_basis`]): a pin that binds
    /// waits for its machine, one that is only warmth is released elsewhere
    /// whenever that machine cannot take the batch.
    fn attempt(
        &self,
        home: Option<&HomeExecutor>,
        fenced: bool,
        residence: BatchResidence,
        basis: PinBasis,
    ) -> CellRequest {
        let mut request = self.template.clone();
        request.attempt_id = Uuid::new_v4().to_string();
        // In a shared execution home the executor cannot restore the whole tree
        // after the fact, so "no commit_msg means the edits are discarded" has to
        // be decided before the batch runs: the executor then undoes exactly the
        // paths this batch changed. A detached batch has no tree to share and
        // discards the same way.
        if !self.commit_present && (fenced || residence == BatchResidence::Detached) {
            request.mutation_policy = MutationPolicy::PureVerdict;
        }
        let (pin, basis) = match residence {
            BatchResidence::Home => (home_bound_pin(home), basis),
            // A cell of its own beside the home only prefers the home's machine.
            BatchResidence::Detached => (self.hermetic_pin.clone(), PinBasis::Warmth),
        };
        request.pin_basis = pin.as_ref().map(|_| basis);
        request.pinned_executor_id = pin;
        // A detached batch that names no machine and is pinned nowhere has no
        // tree tying it anywhere: it is never held to the colocated machine.
        let named = request
            .executor
            .as_ref()
            .is_some_and(|selector| !selector.is_empty());
        if residence == BatchResidence::Detached && request.pinned_executor_id.is_none() && !named {
            request.placement_mobility =
                cairn_common::executor_protocol::PlacementMobility::SpillEligible;
        }
        request
    }

    /// Run on a cell of its own because `occupant` is running in the job's
    /// home and this batch has no `commit_msg`. It reads the branch at its
    /// committed tip, which is the tree the home would start it from (the home
    /// is restored to HEAD after every batch), and discards its edits. One
    /// that named no machine runs beside the home, on the home's machine. The
    /// returned sentence is what its result says about where it ran.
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

/// Why a commitless batch ran on a cell of its own rather than in its job's
/// home.
fn hermetic_note(occupant: &occupancy::Occupant, home_machine: Option<&str>) -> String {
    if occupant.request_id.starts_with("terminal-refresh:") {
        return "It ran on a cell of its own: the job's working tree was reconciling its terminal checkout, and a batch without `commit_msg` does not wait for it. It read the branch at its committed tip, and its edits were discarded.".into();
    }
    let on = home_machine
        .map(|machine| format!(" on {machine}"))
        .unwrap_or_default();
    format!(
        "It ran on a cell of its own: the job's working tree{on} was running batch `{}`, and a batch without `commit_msg` does not wait for it. It read the branch at its committed tip, and its edits were discarded.",
        occupant.handle
    )
}

/// What a committing batch waiting for its job's home is waiting for.
pub fn home_wait_sentence(occupant: &occupancy::Occupant, home_machine: Option<&str>) -> String {
    if occupant.request_id.starts_with("terminal-refresh:") {
        return "waiting for the job's residency: reconciling its terminal checkout".into();
    }
    // Without a machine the occupant has not got the home yet: it has not
    // started, and its own page says what its acquisition waits on.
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

/// How often a batch waiting for its job's home looks again when no vacancy
/// wakes it, which bounds how late a stop between checks takes effect.
const HOME_WAIT_POLL: std::time::Duration = std::time::Duration::from_secs(1);

/// How often a batch acquiring its job's home looks at what that acquisition
/// is waiting on.
const HOME_ACQUISITION_WATCH: std::time::Duration = std::time::Duration::from_secs(2);

/// What a batch rejoining its job's existing home says while the machine
/// holding it has not handed it over, and the refusal it settles with once
/// that has outlasted the batch's declared bound.
#[derive(Debug, PartialEq, Eq)]
struct HomeReattachmentWait {
    waiting: String,
    refusal: Option<String>,
}

fn home_reattachment_wait(
    reattachment: &cairn_core::internal::fleet::HomeReattachment,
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

/// Await a job home's acquisition. While it is rejoining a home a machine
/// already holds, the batch's waiting line (and the log, on each change) says
/// which machine and what that machine reports the rejoin is waiting behind,
/// and a rejoin that outlasts `budget` is refused naming it.
async fn acquire_home_reporting(
    orch: &Orchestrator,
    control: &BatchControl,
    request_id: &str,
    job_id: &str,
    budget: Option<std::time::Duration>,
    acquisition: impl std::future::Future<
        Output = Result<
            cairn_common::executor_protocol::ResidencyFence,
            cairn_core::internal::fleet::placement::PlacementRefusal,
        >,
    >,
) -> Result<
    cairn_common::executor_protocol::ResidencyFence,
    cairn_core::internal::fleet::placement::PlacementRefusal,
> {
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
        let wait = home_reattachment_wait(
            &reattachment,
            budget,
            cairn_core::internal::fleet::unix_time_ms(),
        );
        if said.as_deref() != Some(wait.waiting.as_str()) {
            log::info!("run batch {request_id} is {}", wait.waiting);
            control.set_waiting(wait.waiting.clone()).await;
            said = Some(wait.waiting);
        }
        if let Some(refusal) = wait.refusal {
            log::warn!(
                "run batch {request_id} stops acquiring its job's execution environment: {refusal}"
            );
            return Err(
                cairn_core::internal::fleet::placement::PlacementRefusal::structural(refusal),
            );
        }
    }
}

impl BatchPlacement {
    /// The job's recorded home, as `(executor id, sentence, alternative)`,
    /// when its machine cannot take a rejoin now, nothing binds this batch to
    /// it (no selector names it, and no live process shares the tree with a
    /// committing batch), and another machine would take the batch. `None`
    /// when the home can, when something binds the batch there, when no other
    /// machine could run it (acquisition then waits as before), or with no
    /// environment.
    ///
    /// The alternative is eligible, not known to have room: the attempt is
    /// pinned to it only for warmth, so if the home recovers first the
    /// dispatcher releases the attempt and the next pass rejoins the home.
    async fn unavailable_home(&self, orch: &Orchestrator) -> Option<(String, String, String)> {
        let environment = self.environment.as_ref()?;
        let holder = cairn_common::executor_protocol::ResidencyHolder::Job {
            job_id: environment.job_id.clone(),
        };
        let (home, sentence) = orch
            .fleet
            .home_unavailable_for_rejoin(&holder, &environment.job_id)?;
        let alternative = orch.fleet.update_alternative(&home, &self.template)?;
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
        .then_some((home, sentence, alternative))
    }

    /// Resolves once [`Self::unavailable_home`] would send this batch
    /// elsewhere: its home's machine cannot take a rejoin, nothing binds the
    /// batch there, and another machine is eligible. Looked at as often as an
    /// acquisition's progress is, and never while it stays pending.
    async fn alternative_appears(&self, orch: &Orchestrator) {
        loop {
            tokio::time::sleep(HOME_ACQUISITION_WATCH).await;
            if self.unavailable_home(orch).await.is_some() {
                return;
            }
        }
    }

    /// Where this attempt runs, now that the environment's machine is known.
    ///
    /// `cannot_place` is what an earlier attempt learned from placement: the
    /// home, pinned only for warmth, could not take this batch while another
    /// machine could.
    ///
    /// Beside the residence, what a home too old for the batch means for this
    /// attempt (the wait a batch kept there waits under, or the machine a
    /// batch that left it is pinned to), and what the home pin rests on.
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
        // The template carries what any agent batch relies on. What its items
        // add (an item sandbox mode) is gated at an older version, so a home
        // that passes this would pass dispatch's fuller list too.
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
        // The fence is the authority here: the home is where acquisition found
        // it. Read on every pass, since what binds the pin (a terminal started
        // or stopped) can change between them.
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

/// The machine a job's execution home is resident on, in both the identity that
/// pins placement and the name a refusal can print.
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

/// Pin a home-bound batch to the executor holding its leased cell.
fn home_bound_pin(home: Option<&HomeExecutor>) -> Option<String> {
    home.map(|home| home.executor_id.clone())
}

/// What the placement task produced.
enum PlacedBatch {
    /// The batch reached an executor, which answered, from the residence it
    /// actually ran in, with any note about where placement put it. Boxed
    /// because a completed outcome carries the whole batch result and dwarfs
    /// the refusals beside it.
    Cell(Box<CellOutcome>, BatchResidence, Box<PlacementNotes>),
    /// A contradictory request or exhausted grant bind prevented dispatch.
    Refused(String),
    /// The job's execution home could not be acquired, for a reason no amount of
    /// waiting changes.
    NoEnvironment(String),
    /// The machine stayed full for longer than the agent's own declared bound.
    NoRoom(String),
}

/// What the placement task produced, and whether any attempt along the way was
/// granted to a machine that never answered for it.
struct BatchAttempts {
    placed: PlacedBatch,
    /// The latest attempt granted to a machine that never answered for it. Kept
    /// across attempts: once one exists, no later refusal may say that nothing
    /// ran, because that earlier attempt may have.
    grant_without_result: Option<cairn_core::internal::fleet::GrantWithoutResult>,
}

/// Place, run, and settle a routed batch, on the batch's own task.
///
/// The call's future decides how the call ends ([`answer_call`]); this only
/// runs the batch to its settled envelope. Placement runs here rather than
/// ahead of it, which is what makes "no room right now" a property of how long
/// the batch takes instead of whether it works: a batch still looking for
/// somewhere to run when its call parks is parked exactly like one that is
/// already running, and the agent is never woken to be told a fact more tokens
/// cannot act on (CAIRN-3258).
///
/// The batch ceiling, measured from the call's arrival, cancels a batch that
/// never ends, through the ordinary cancelled-outcome tail.
async fn run_routed_batch(
    orch: &Orchestrator,
    mut settlement: RunBatchSettlement,
    placement: BatchPlacement,
    batch: ResolvedRunBatch,
    control: &std::sync::Arc<BatchControl>,
    deadlines: CallDeadlines,
) -> String {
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
        capture::finish_pending(orch, &output_owners).await;
        return run_envelope(error, Vec::new());
    }
    control.begin_placement("waiting to be placed".to_string());
    control.prepared_for_steering.notify_one();
    // Only a nested run filed without waiting goes to the background here: a
    // routed batch has no item that can ask to.
    if control.facts().background == Background::Now {
        control.backgrounded.notify_one();
    }
    control.phase_done("prepare");
    let task_orch = orch.clone();
    let task_control = control.clone();
    let mut handle = cairn_common::task::spawn(async move {
        place_and_run_batch(&task_orch, placement, batch, task_control).await
    });
    let ceiling = deadlines.arrival + RUN_BATCH_CEILING;
    let (joined, ceiling_detail) = match tokio::time::timeout_at(ceiling, &mut handle).await {
        Ok(joined) => (joined, routed_cancel_detail(control, false)),
        Err(_) => {
            // The signal wakes preparation and placement waits; the fleet
            // cancel tells a machine holding an attempt to stop. Its terminal
            // report still ends granted work through the ordinary tail.
            control.stop(orch);
            (handle.await, routed_cancel_detail(control, true))
        }
    };
    capture::finish_pending(orch, &output_owners).await;
    control.phase_done("place+run");
    // Only an abandoned call closes this gate. A principal's cancel leaves it
    // open: the machine's own fence decided whether that cancel ended the
    // commands, and its terminal outcome (completed or cancelled) is what
    // settles here.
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

/// Apply the execution authority before the live result reaches publication.
/// Placement's provisional snapshot must never escape into the settlement tail.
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
    off_frame(|| settle_joined_batch(orch, &handle, settlement, joined, ceiling_detail)).await
}

/// The detail a routed batch's cancelled outcome settles with: the ceiling's
/// when the ceiling stopped it, else the principal's who cancelled this one
/// batch ([`cancel_batch`](cairn_core::internal::runs::batches::cancel::cancel_batch)).
/// Any other cancellation carries none.
fn routed_cancel_detail(control: &BatchControl, hit_ceiling: bool) -> Option<String> {
    if hit_ceiling {
        return Some(RUN_CEILING_DETAIL.to_string());
    }
    control.cancelled_detail()
}

/// What a batch abandoned by its call before settlement settles to. Its call
/// already answered saying so; this reaches only the lost-answer log.
fn abandoned_batch_text() -> String {
    RunFailure::Cancelled(Some(
        "its call could not be parked, so the batch was cancelled before it published anything."
            .to_string(),
    ))
    .text()
}

/// How long a batch pauses before presenting itself to the fleet again after
/// being told there is no room.
///
/// Deliberately short. A request that reaches the queue waits there for its whole
/// horizon and never comes back here, so this only paces the refusals that never
/// entered a queue at all — a full waiting room, a fleet with nothing free to
/// select. Keeping it small also keeps the batch visible as queued work: the
/// operator's Running panel renders the executor's queue, and a long pause
/// between attempts would blink the row out of it.
const CAPACITY_RETRY_INITIAL: std::time::Duration = std::time::Duration::from_secs(1);
const CAPACITY_RETRY_MAX: std::time::Duration = std::time::Duration::from_secs(5);

/// Spread a backoff over its own duration so simultaneous probers do not
/// re-arrive together. Deterministic per call site is not required here — the
/// point is precisely that two callers disagree — so this reads the clock rather
/// than pulling in a random-number generator.
fn jittered(backoff: std::time::Duration) -> std::time::Duration {
    let span = backoff.as_millis().max(1) as u64;
    let offset = cairn_core::internal::fleet::unix_time_ms() % span;
    backoff + std::time::Duration::from_millis(offset)
}

/// The pause between placement attempts, and the agent's own bound on how many
/// of them it is willing to sit through.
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

    /// Hold before the next attempt, or report that the declared budget is spent.
    ///
    /// The elapsed time measured here is wall time across the whole placement,
    /// not the sum of these pauses: nearly all of a congested batch's wait is
    /// spent queued inside an attempt, so counting only the pauses would make a
    /// declared bound mean almost nothing.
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
        if let Some(budget) = self.budget {
            let elapsed = self.started.elapsed();
            if elapsed >= budget {
                return Err(format!(
                    "{reason}, and the {}s this batch's own item timeouts allow for waiting elapsed while it queued: {diagnostic}

Lifecycle: `{handle}`.",
                    budget.as_secs(),
                ));
            }
        }
        log::info!("run batch {handle} is waiting rather than refusing ({reason}): {diagnostic}");
        // Jittered, because everything that reaches this path was refused by the
        // same full waiting room at the same instant. Unjittered backoff makes
        // those probers converge on one schedule and re-arrive together, so the
        // room is full again at the moment they all look.
        tokio::time::sleep(jittered(self.backoff)).await;
        self.backoff = (self.backoff * 2).min(CAPACITY_RETRY_MAX);
        Ok(())
    }
}

/// Acquire this batch's execution home, place it, and run it — waiting rather
/// than refusing whenever the only thing wrong is that the machine is full.
///
/// A capacity-shaped failure is not an answer, it is a "not yet": the batch is
/// presented again rather than refused, and the waiting happens here instead of
/// in an agent that would answer a refusal by retrying into the same congestion.
///
/// A re-presented request gets a fresh enqueue sequence, but it keeps the
/// requester's original waiting time. The executor ranks by aged priority, then
/// that waiting time, and uses the sequence only to break an otherwise exact
/// tie, so re-presentation preserves the seniority the batch already earned. A
/// `QueueFull` refusal never held a place to begin with.
///
/// A structural failure is returned at once,
/// because waiting on an unsatisfiable constraint or a missing executor strands
/// the agent in a queue it can never leave. [`cairn_core::internal::fleet::placement`] owns
/// which is which.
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

/// The attempt loop behind [`place_and_run_batch`], recording into
/// `grant_without_result` every attempt a machine was granted and never answered.
async fn place_and_run_attempts(
    orch: &Orchestrator,
    mut placement: BatchPlacement,
    batch: ResolvedRunBatch,
    control: &std::sync::Arc<BatchControl>,
    grant_without_result: &mut Option<cairn_core::internal::fleet::GrantWithoutResult>,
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
    // Before the home is acquired, and therefore before anything can wait: a
    // batch whose declared executor contradicts where it must run is answered
    // now, with the contradiction, rather than after a queue it was never going
    // to leave.
    //
    // Until the home is in hand the batch is being provisioned, not waiting for
    // room, so a capacity refusal of the acquisition itself is paced but bounded
    // only by the ceiling. The batch's own wait begins with its first home.
    let mut provisioning = CapacityWait::new(None);
    let mut waiting_for_room: Option<CapacityWait> = None;
    // What placement said when it released an attempt from a machine it was
    // pinned to only for warmth, kept two ways. `home_ceiling` is the job's
    // home found never able to hold the batch's memory, kept for every later
    // attempt since a machine's size does not change between them.
    // `last_release` is the latest release from whichever machine the attempt
    // was pinned to (the home, or an alternative an earlier release chose),
    // with that machine's id: it routes the next attempt alone, so a home
    // that was only busy is tried first again after it, and it is the home's
    // decision input only when it came from the home.
    let mut home_ceiling: Option<CannotPlace> = None;
    let mut last_release: Option<(Option<String>, CannotPlace)> = None;
    // A reason this batch left its home's machine, recorded on the batch's
    // row only once a detached attempt is claimed: until then the batch may
    // still rejoin the home.
    let mut pending_unpin: Option<(String, &'static str)> = None;
    // The last fence a machine refused because the residency it named had been
    // replaced, so a re-acquisition that hands back that same fence settles
    // instead of presenting the batch to the same refusal again.
    let mut superseded_fence: Option<cairn_common::executor_protocol::ResidencyFence> = None;
    // The job's home runs one batch at a time. Decide before acquiring it,
    // since acquisition itself waits on the executor for the batch in there
    // with nothing anywhere saying so (cairn/6426).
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
    loop {
        if cancelled.is_stopped() {
            return cancelled_batch(placement.residence);
        }
        // A home whose machine cannot take a rejoin now (link dropped, a full
        // drain, a lease) is not acquired when nothing binds the batch to it:
        // acquisition would wait out the link's grace, be refused, or evict
        // the home. The batch runs elsewhere and the route is left as it is.
        let unavailable_home = match cancelled.until(placement.unavailable_home(orch)).await {
            Some(unavailable) => unavailable,
            None => return cancelled_batch(placement.residence),
        };
        if let Some((home_id, sentence, alternative)) = unavailable_home.as_ref() {
            log::info!(
                "run batch {request_id} does not rejoin its job's home: {sentence}; it is presented to {alternative}, preferring it, until it can run somewhere"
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
            // The home is the job's, shared with its terminals, REPLs, and
            // later batches, so standing it up waits on the batch ceiling
            // rather than on this batch's declared budget. A cold cell that
            // legitimately takes minutes is then slow rather than refused, and
            // a job whose batches all declare short timeouts still gets a home:
            // an acquisition abandoned at a one-second bound is cancelled, and
            // the next batch would only start it over.
            //
            // A fresh home is acquired under what the batch's caller declared,
            // so it is never placed on a machine the batch would refuse. The
            // scratch affinity guess reaches it only as a price: the template's
            // estimate of what each machine would cost to bring current.
            //
            // That rule is for building. Rejoining a home a machine already
            // holds builds nothing, so while that is what acquisition is
            // doing the batch says what the machine is doing about it, and is
            // answered once that has outlasted its own declared bound.
            //
            // While it waits on a home whose machine cannot take a rejoin, a
            // machine that becomes able to run the batch ends the wait for a
            // batch nothing binds there: it goes around again and is presented
            // to that machine (`unavailable_home`).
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
                                placement.template.scratch_sync.clone(),
                                &placement.template.required_peer_features,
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
            waiting_for_room = Some(placement.begin_waiting_for_room());
        }
        let home = resolve_home_executor(orch, fence.as_ref());
        if let (Some(tenancy), Some(home)) = (tenancy.as_ref(), home.as_ref()) {
            tenancy.located(&home.executor_id);
        }
        let home_id = home.as_ref().map(|home| home.executor_id.clone());
        // The home's own decision reads only what was learned about the home.
        let about_home = home_ceiling.clone().or_else(|| {
            last_release
                .as_ref()
                .filter(|(from, _)| from.is_some() && *from == home_id)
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
        // Where this attempt goes if it leaves: the latest release, used once,
        // else the home's ceiling.
        let release = last_release
            .take()
            .map(|(_, release)| release)
            .or_else(|| home_ceiling.clone());
        // A batch only warm on a drained home is released from it rather
        // than run there, so only one something binds there is told this.
        let drained_home = match residence {
            BatchResidence::Home if !matches!(basis, PinBasis::Warmth) => fence
                .as_ref()
                .and_then(|fence| orch.fleet.drained_home_holding(&fence.holder))
                .map(|home| home.sentence()),
            BatchResidence::Home | BatchResidence::Detached => None,
        };
        // Kept on a home whose executor is too old to run it, by a live
        // process, a selector naming that machine, or no machine that can: the
        // batch waits for the update and says so, and each pass decides again,
        // so it leaves as soon as nothing binds it there.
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
        let mut request = placement.attempt(home.as_ref(), fence.is_some(), residence, basis);
        if let Some(by) = control.begin_attempt(&request.attempt_id) {
            // A cancel left to the previous attempt's publication still
            // stands once that attempt was lost: its commands do not run again.
            control.set_cancelled_by(&by);
            control.stop(orch);
            return cancelled_batch(residence);
        }
        // A batch released from a machine it was only warm on goes where
        // placement said it can run, by a pin that is itself only warmth: a
        // pin rather than spill mobility keeps a committing batch from ever
        // being replayed on a third machine when the one running it
        // disappears, and warmth lets it be released again if that machine
        // fills before it is taken.
        let detached_by_release = release
            .as_ref()
            .filter(|_| residence == BatchResidence::Detached);
        if let Some(release) = detached_by_release {
            request.pinned_executor_id = Some(release.alternative_executor_id.clone());
            request.pin_basis = Some(PinBasis::Warmth);
        } else if let Some((_, _, alternative)) = unavailable_home.as_ref() {
            // Never unpinned: an unpinned attempt could be granted on the
            // home itself once it returns, outside the job's working tree.
            request.pinned_executor_id = Some(alternative.clone());
            request.pin_basis = Some(PinBasis::Warmth);
        }
        // A batch that left a home too old for it goes, by the same kind of
        // pin, to the machine placement found can run it.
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
        let home_name = home
            .as_ref()
            .map(|home| home.executor_id.as_str())
            .or(unavailable_home.as_ref().map(|(id, _, _)| id.as_str()))
            .map(|id| orch.fleet.executor_name_for_text(id));
        let mut attempt = batch.clone();
        attempt.execution_residency = match residence {
            BatchResidence::Home => fence,
            BatchResidence::Detached => None,
        };
        let sent_fence = attempt.execution_residency.clone();
        // Where this attempt is bound, as far as placement knows before a
        // machine claims it: what a restart's texts name the batch's machine.
        let bound = request.pinned_executor_id.clone().or_else(|| {
            (residence == BatchResidence::Home)
                .then(|| home.as_ref().map(|home| home.executor_id.clone()))
                .flatten()
        });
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
        let executed = orch
            .fleet
            .submit_run_batch(orch, request, attempt, cancelled, Some(control.clone()))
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
            control.note_claimed();
            // Left its home only if a machine took it detached.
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
        // Released from a machine it was pinned to only for warmth: the next
        // attempt runs where placement said it can. Nothing was granted.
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
            // Paced like any re-presentation, so machines that each cannot
            // take it cannot spin the loop between them.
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
            continue;
        }
        if !cairn_core::internal::fleet::placement::classify_cell_outcome(
            &outcome,
            orch.fleet.link_restoration(),
        )
        .is_capacity()
        {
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
                ran_elsewhere: detached_by_release
                    .map(|release| {
                        release.ran_elsewhere_note(home_name.as_deref().unwrap_or("its home"))
                    })
                    .or_else(|| {
                        unavailable_home.as_ref().map(|(_, sentence, _)| {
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
                // Filled at settlement, which holds what the affinity did.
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

/// Whether an attempt the machine refused because its residency fence was
/// superseded goes around again: the loop acquires the job's current residency
/// and presents the batch under that fence. A batch waits in the queue under the
/// fence it was given, and its job's residency can be re-established meanwhile
/// (a machine that came back, a reclaimed home), so the fence it reaches the
/// machine with can be one incarnation behind.
///
/// Nothing of a superseded attempt ran, so going again is safe. It is bounded by
/// progress rather than a count: a re-acquisition that hands back the very fence
/// just refused would meet the same refusal, so that one settles, as not run.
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

/// Correlate this batch's callback with the `run` tool call that issued it, by
/// finding that call in the current turn's transcript. Two callers share it: a
/// batch establishing a durable suspension, and a workflow run target binding
/// its delegated packet (`mcp::handlers::workflows`).
///
/// This is the identity whenever the request carries no provider tool-use id,
/// not a fallback. The Cairn-native tool loop (`backends::http_loop`) sets its
/// own id, and the MCP shim carries the provider's from `tools/call` `_meta`
/// (`claudecode/toolUseId` or Codex's `callId`); a provider that sends neither,
/// and a `cairn.run` from @cairn/sdk, arrive with none and are correlated here.
/// Requiring the transport's id is what made the grace contract unreachable in
/// production: no batch could bind a suspension to a call, every long batch fell
/// back to awaiting inline, and the cairn-cmd socket then discarded it whole at
/// grace + 60s (CAIRN-3229). `waitFor` and blocking task/question appends
/// correlate the same way.
///
/// The batch is matched semantically: both sides are parsed into [`RunPayload`]
/// and re-serialized, so a match does not rest on incidental encoding — an
/// omitted optional against an explicit null, a key order, a field added later.
/// Comparing raw JSON is what made no terminal exit wait correlate in CAIRN-3115.
///
/// Matching contents is not by itself an identity, though, and this returns a
/// [`Claim`] rather than an id for that reason. A provider can emit several `run`
/// tool uses in one assistant event — 1.8% of recorded events on this machine
/// carry two to five — and two of them may be byte-identical. Claiming the newest
/// match would then answer one call with the other's result and leave a call
/// answered twice. So the claim is exclusive (unanswered, unclaimed invocations
/// only) and a tie refuses to claim at all, which costs that batch its suspension
/// and costs no call a wrong answer.
async fn correlate_batch_call(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Option<McpCallbackRequest> {
    if request.tool_use_id.is_some() || !request.is_model_facing() {
        return None;
    }
    let (context, db) =
        cairn_core::internal::callback::run_context::lookup_run_routed(&orch.db, request)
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
    // The stream, batch ledger, outer wait and a fence permission that takes
    // over the call must all use the same provider ID. Correlate before any
    // item can run rather than only when the batch reaches its inline limit.
    let mut request = request.clone();
    request.tool_use_id = Some(id);
    Some(request)
}

pub(super) async fn claim_batch_tool_use_id(
    db: &cairn_core::internal::storage::LocalDb,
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

/// Whether a recorded tool invocation is the `run` call this batch came from.
fn is_this_batchs_call(
    name: &str,
    input: &serde_json::Value,
    expected: &serde_json::Value,
) -> bool {
    (name == "run" || name.ends_with("__run"))
        && batch_identity(input).is_some_and(|identity| &identity == expected)
}

/// A batch's identity for correlation: its payload normalized through the run
/// schema, so two spellings of the same batch compare equal and any key the
/// schema does not model cannot make them differ.
fn batch_identity(input: &serde_json::Value) -> Option<serde_json::Value> {
    let (normalized, _) = cairn_common::run_grammar::normalize_run_input(input).ok()?;
    let explicit_no_grants = normalized
        .get("grants")
        .and_then(serde_json::Value::as_array)
        .is_some_and(Vec::is_empty);
    let payload = serde_json::from_value::<RunPayload>(normalized).ok()?;
    let rerun = payload.from.is_some();
    let mut identity = serde_json::to_value(payload).ok()?;
    // A re-run's `grants: []` clears the grants it would otherwise inherit, so
    // it is a different call from one that omits the key; the parsed payload
    // holds both as an empty list, which serializes as no key at all.
    if rerun && explicit_no_grants {
        if let Some(fields) = identity.as_object_mut() {
            fields.insert("grants".into(), serde_json::json!([]));
        }
    }
    Some(identity)
}

/// How much of a batch label survives: long enough to name a real command,
/// short enough that a section header in a resume prompt stays a header.
const BATCH_LABEL_MAX_CHARS: usize = 60;

/// A short name for this batch, carried on its suspension so a turn resuming
/// with several parked calls can say which result answers which call.
///
/// The batch's first item is the best identity available. `description` is the
/// model's own name for the work and is preferred wherever it wrote one; the
/// rest are what the item actually is. `None` is fine — the composed prompt
/// falls back to naming it a run batch and leans on the provider call id, which
/// is unique regardless.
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

/// The room the host keeps after a `run` call's work deadline to park the call
/// and send its reply, honoring the `CAIRN_RUN_ANSWER_RESERVE_MS` dev/test
/// override the way [`run_grace_window`] honors `CAIRN_RUN_GRACE_MS`.
fn answer_reserve() -> std::time::Duration {
    std::env::var("CAIRN_RUN_ANSWER_RESERVE_MS")
        .ok()
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .map(std::time::Duration::from_millis)
        .unwrap_or(cairn_common::callback_contract::ANSWER_RESERVE)
}

/// How long before a JavaScript cell's deadline its child run stops waiting
/// and detaches its batch, so the handle reaches the cell in time.
const INLINE_CHILD_WORK_RESERVE: std::time::Duration = std::time::Duration::from_secs(1);

/// The room a JavaScript cell's child run keeps past the cell's deadline to
/// write its detached row ([`CallDeadlines::inline_child`]).
const INLINE_CHILD_RECORD_ROOM: std::time::Duration = std::time::Duration::from_secs(30);

/// How long before its answer deadline a call that cannot park gives up on
/// its batch's result and cancels it, so the cancellation still answers in
/// time.
const CANCEL_MARGIN: std::time::Duration = std::time::Duration::from_secs(2);

/// When a `run` call must do what, measured from its arrival at the host.
///
/// Tenet 1297: the call stays open for its declared need and answers in the
/// same turn; parking is the fallback; and whatever applies, the host answers
/// before the socket closes. Every await on the call's own future is bounded
/// by one of these instants.
#[derive(Clone, Copy, Debug)]
pub struct CallDeadlines {
    arrival: tokio::time::Instant,
    /// The grace window, which also caps the host items of a batch that cannot
    /// park.
    grace_window: std::time::Duration,
    /// Past this a held call arms its durable record.
    pub grace: tokio::time::Instant,
    /// Past this the call stops waiting for its batch and parks.
    work: tokio::time::Instant,
    /// The call has answered by now, whatever happened.
    answer: tokio::time::Instant,
}

impl CallDeadlines {
    fn for_request(arrival: tokio::time::Instant, request: &McpCallbackRequest) -> Self {
        Self::for_batch(arrival, request, &request.payload)
    }

    /// The deadlines of `request`'s call running `runs`: the call's own answer
    /// bound, and the work window of the batch it runs. They differ for a
    /// re-run, whose call names a recorded batch rather than its items.
    fn for_batch(
        arrival: tokio::time::Instant,
        request: &McpCallbackRequest,
        runs: &serde_json::Value,
    ) -> Self {
        use cairn_common::callback_contract::{
            effective_answer_bound, run_work_window, HostAnswerBound,
        };
        let bound = match effective_answer_bound(request) {
            HostAnswerBound::Bounded(bound) => bound,
            HostAnswerBound::Unbounded => RUN_BATCH_CEILING,
        };
        let need = run_work_window(runs);
        Self::new(
            arrival,
            run_grace_window(),
            answer_reserve(),
            bound,
            (need > RUN_GRACE_WINDOW).then_some(need),
        )
    }

    /// The work window is the bound less the reserve, and never longer than
    /// the batch needs: its declared need when it declared more than grace,
    /// and otherwise grace (which a dev/test override may shorten). A sender
    /// that states a longer bound than that (the SDK) never keeps a call it
    /// could park on its socket; the extra time only lets a call that cannot
    /// park keep waiting for its batch.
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

    /// The deadlines of a JavaScript cell's child call. Its work window ends
    /// [`INLINE_CHILD_WORK_RESERVE`] before the cell's deadline, when the call
    /// detaches its batch. Its answer bound sits past the deadline on purpose:
    /// the cell drops the call at its deadline, and the drop detaches the batch
    /// on its own task, so no bound here may cancel admitted work to answer a
    /// cell that has stopped listening.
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

    /// Whether the call stays on its socket past grace, under a durable hold.
    fn holds_past_grace(&self) -> bool {
        self.work > self.grace
    }
}

/// What a reissued batch is told when its identical predecessor is still held
/// or parked for the same turn.
pub(crate) const RUN_BATCH_ALREADY_RUNNING: &str = "This batch is already running for this turn; its result resumes this turn when it settles. Nothing new was started.";

/// Refuse a `run` that reissues a batch still held or parked for this turn, or
/// still running detached for this job: one whose answer was lost on the way
/// back, or that the agent was told not to re-run. The predecessor's own
/// result reaches the turn or the job, and a second copy would run the work
/// twice. A legitimate sequential re-run never matches, because the first
/// call's row is settled once it answers.
async fn reissue_refusal(orch: &Orchestrator, request: &McpCallbackRequest) -> Option<String> {
    request.run_id.as_ref()?;
    let (ctx, db) =
        cairn_core::internal::callback::run_context::lookup_run_routed(&orch.db, request)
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

/// Which kind of durable record a call takes.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Durable {
    Hold,
    Park,
}

/// A call held open on its socket under its durable record.
pub struct HeldCall {
    record: cairn_core::internal::runs::durable_suspend::Record,
    db: std::sync::Arc<cairn_core::internal::storage::LocalDb>,
}

/// What establishing a durable record yields: the record, its database, and
/// for a park the handoff its resolver waits on.
type DurableRecord = (
    cairn_core::internal::runs::durable_suspend::Record,
    std::sync::Arc<cairn_core::internal::storage::LocalDb>,
    Option<cairn_core::internal::runs::durable_suspend::ParkHandoff>,
);

const ARM_WAITING: u8 = 0;
const ARM_WRITING: u8 = 1;
const ARM_ABANDONED: u8 = 2;

/// Settles the race between arming a hold and its call answering first.
///
/// Arming writes its row only after claiming the gate, and a call that no
/// longer wants the row claims it the other way. Whichever loses knows it
/// lost: an arming that lost writes nothing, and a call that lost knows a row
/// is being written and waits for it, so the row is settled with the call
/// instead of staying pending behind a call that already answered.
#[derive(Default)]
struct ArmGate(std::sync::atomic::AtomicU8);

impl ArmGate {
    fn begin_writing(&self) -> bool {
        self.claim(ARM_WRITING)
    }

    /// `false` when the row is already being written and the arming task's
    /// outcome has to be awaited.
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

/// A hold being armed on its own task, so the call keeps watching for its
/// batch's answer while arming waits on the store lock.
pub struct Arming {
    gate: std::sync::Arc<ArmGate>,
    task: tokio::task::JoinHandle<Result<DurableRecord, &'static str>>,
}

impl Arming {
    /// End an arming its call no longer waits for: one still short of
    /// writing is let go and writes nothing, and one already writing is
    /// awaited, so its row comes back to be settled.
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

/// Establish this call's durable record: a hold (the call stays on its socket)
/// or a park (the turn yields and the process parks). The error is the reason
/// a call that cannot park gives, in a phrase.
///
/// Admission shares the project store lock with base reconciliation, which
/// revalidates the row under the same guard before it moves the bookmark, so
/// exactly one side wins. The lock is waited for only until `admit_by`, so a
/// contended store costs this call its record, never its answer.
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
    let (ctx, db) =
        cairn_core::internal::callback::run_context::lookup_run_routed(&orch.db, request)
            .await
            .map_err(|_| "its run could not be found")?;
    // The turn this batch came from, which may already be parked on a sibling
    // call of the same turn.
    let turn_id = durable_suspend::suspending_turn_id(orch, &db, &ctx.run_id)
        .await
        .ok_or("its turn is no longer active")?;
    // The call this record will answer: the transport's own id when there is
    // one, and otherwise the transcript claim, which is the only identity an
    // MCP-hosted agent has.
    let tool_use_id = match request.tool_use_id.clone() {
        Some(id) => id,
        None => match claim_batch_tool_use_id(
            &db,
            &ctx.run_id,
            &turn_id,
            control.sent(&request.payload),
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
            identity: batch_identity(control.sent(&request.payload))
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
            // Only a read that finds no row proves the write did not land.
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
    // Notes patch only their own keys and need no admission lock.
    drop(bracket_guard);
    control.flush_admitted_cancel_notes(&admitted.1).await;
    Ok(admitted)
}

/// Where a parked call's resolver gets the batch's answer.
enum ParkedAnswer {
    /// Already in hand: the batch finished as its held call was answering.
    Ready(Box<BatchAnswer>),
    /// Still coming from the batch's task.
    Pending(tokio::sync::oneshot::Receiver<BatchAnswer>),
}

/// Answer a parked call durably once its batch settles: wait for the batch
/// (watching for a stop when it runs on the host, since only its own task can
/// end its response and MCP-tool items), wait for the turn to be parked, and
/// resolve the record with the batch's result.
fn spawn_parked_resolver(
    orch: &Orchestrator,
    control: std::sync::Arc<BatchControl>,
    record: cairn_core::internal::runs::durable_suspend::Record,
    db: std::sync::Arc<cairn_core::internal::storage::LocalDb>,
    handoff: cairn_core::internal::runs::durable_suspend::ParkHandoff,
    answer: ParkedAnswer,
) {
    use cairn_core::internal::runs::durable_suspend;

    let orch = orch.clone();
    // A wait converted to a detached batch while parked is settled by this
    // resolver, so the sweep must not mistake it for one nobody hears.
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
                            // The stop already answered the call and ended the
                            // turn, so nothing resolves.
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
        // Nothing resumes the run until the predecessor turn is actually parked.
        if !handoff.parked().await {
            log::warn!(
                "run batch suspension {} was never parked; leaving it for startup reconciliation",
                record.id
            );
            return;
        }
        // The item's permission request owns the continuation. Never resolve the
        // outer batch wait with a marker that could become a model-facing result.
        // The ledger keeps no end for the call: the permission's answer is it.
        // The wait the permission took over no longer holds the branch, so the
        // replay deferred behind it is served here, as every other exit does.
        if answer.item_suspended {
            if record.condition.holds_branch() {
                cairn_core::internal::orchestrator::base_advance::on_branch_hold_released(
                    &orch,
                    &record.job_id,
                );
            }
            return;
        }
        // A permission that took this call over but did not suspend the item is
        // being withdrawn, and its withdrawal hands this row back.
        durable_suspend::await_inner_wait_release(&db, &record).await;
        durable_suspend::drive_resolution(
            &orch,
            &db,
            &record,
            // The model reads the resumed answer, so it opens with the handle
            // line; settlement and the ledger read the text as the batch
            // produced it.
            durable_suspend::Answer::new(&answer.presented_resume_text(), answer.is_error),
            false,
        )
        .await;
        control
            .ledger
            .end(ledger::End::Resumed, None, Some(answer.resume_text.len()));
        // A normal park delivers through its wait, so its capture authority
        // retires quietly. An abandoned wait transferred delivery to its batch
        // row and now owes a notice instead.
        let (verdict, output) = control.detached_settlement(&answer.resume_text);
        control.persist_snapshot(&db).await;
        detached::settle_after_park(&orch, &db, &control.request_id, &verdict, &output).await;
    });
}

/// The `run_batch_detached` row a call wrote for its batch.
#[derive(Clone)]
pub struct DetachedRecord {
    db: std::sync::Arc<cairn_core::internal::storage::LocalDb>,
}

/// Why a call that never parks is detached: the tool call it came from cannot
/// be suspended and resumed in place.
pub const NO_RESUMABLE_CALL: &str =
    "its carrier cannot suspend a nested tool call and resume it in place";

/// Why a call whose runner stopped while its batch ran on another machine
/// answers with the batch's handle: the next runner settles its row.
const RUNNER_STOPPED_WHILE_RUNNING: &str =
    "this runner stopped while the batch ran on another machine, and the next runner settles it";

/// Why a call whose transport closed before it answered is detached.
pub const TRANSPORT_CLOSED: &str = "its transport closed before it answered";

/// Why a call whose turn a sibling suspended before its batch answered is
/// detached: its carrier ended the call with the turn.
const TURN_SUSPENDED: &str =
    "a sibling call suspended its turn, and its carrier ended this call with it";

/// Write the durable row that makes this batch a detached one. Before the call
/// answers, so there is never a moment when the batch runs with no record.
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
    let (ctx, db) =
        match cairn_core::internal::callback::run_context::lookup_run_routed(&orch.db, request)
            .await
        {
            Ok(found) => found,
            Err(error) => {
                // Nothing was written, and no earlier row of this batch exists:
                // one would have kept its hold, and `pending` would be `None`.
                if let Some(pending) = pending {
                    pending.withdraw();
                }
                return Err(format!("its run could not be found ({error})"));
            }
        };
    // A cancelled writer can have committed its row just before its future
    // was dropped. Rejoin that exact durable request rather than inserting a
    // duplicate or exposing a base without authority.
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
    // A batch no machine has yet is parked; its admission
    // makes the row running (`BatchControl::admit`).
    let waiting_on = control.unplaced();
    let batch = detached::DetachedBatch {
        request_id: control.request_id.clone(),
        job_id: ctx.job_id.clone(),
        run_id: ctx.run_id.clone(),
        label: batch_label(control.runs(&request.payload)),
        identity: batch_identity(control.sent(&request.payload))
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
        number: control.ledger.number(),
        owner_home: control.owner().and_then(|owner| owner.home),
    };
    if let Err(error) = detached::insert(&db, &batch).await {
        // Only a read that finds no row proves the insert did not land.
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
    Ok(DetachedRecord { db })
}

/// Settle a detached batch when it answers and hand its result to the job.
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

/// Whether this call is one its turn issued itself, so an escalated message
/// may answer it early. A call that carries its provider tool use id (the
/// Cairn-native loop's own id, or the one the MCP shim reads from the
/// provider's `_meta`, which only a model-issued tool call has) or arrives
/// from Codex (always a call of its own turn, nested in that turn's
/// `functions.exec` cell) is known at once; every other
/// call is the turn's own when its transcript records a `run` tool use of this
/// very batch ([`claim_batch_tool_use_id`], the correlation a park binds its
/// call by). A `cairn.run` from @cairn/sdk nested in a shell item appears
/// nowhere in the transcript, and answering it early would hand its script a
/// handle without bringing the turn any nearer its tool boundary.
pub(crate) fn known_own_call(orch: &Orchestrator, request: &McpCallbackRequest) -> bool {
    request.tool_use_id.is_some()
        || request
            .run_id
            .as_deref()
            .is_some_and(|run_id| live_backend(orch, run_id).as_deref() == Some("codex"))
}

/// [`known_own_call`]'s transcript test. Two identical open `run` calls in the
/// turn (an ambiguous claim) still say this batch is one the turn issued:
/// nothing is answered on either's behalf here, only whether it may be.
async fn transcript_records_call(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    turn_id: Option<String>,
) -> bool {
    let Some(run_id) = request.run_id.as_deref() else {
        return false;
    };
    let Ok((_, db)) =
        cairn_core::internal::callback::run_context::lookup_run_routed(&orch.db, request).await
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

/// The backend of `run_id`'s live process, if it has one here.
fn live_backend(orch: &Orchestrator, run_id: &str) -> Option<String> {
    orch.process_state
        .processes
        .lock()
        .ok()
        .and_then(|processes| processes.get(run_id).and_then(|run| run.backend.clone()))
}

/// Whether this call has no tool call of its own that a park could suspend
/// and later resume in place.
///
/// The backend stands in for that fact, which the request cannot state: every
/// Codex MCP call arrives nested inside a `functions.exec` cell. Parking sends
/// `turn/interrupt`, which ends the cell, and the resume prompt then reaches a
/// new turn rather than the cell, so a parked result has nowhere to land
/// (cairn/6145 specimens #586 and #606). A carried tool use id says nothing
/// about this: the MCP shim carries Codex's `callId` too, so only the backend
/// decides. The Cairn-native loop, which resumes in place, never runs as
/// Codex.
async fn cannot_resume_in_place(orch: &Orchestrator, request: &McpCallbackRequest) -> bool {
    let Some(run_id) = request.run_id.as_deref() else {
        return false;
    };
    let backend = match live_backend(orch, run_id) {
        Some(backend) => Some(backend),
        None => match cairn_core::internal::callback::run_context::lookup_run_routed(&orch.db, request).await {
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

/// Detach a batch whose transport went away before its call answered, so its
/// result still reaches the job.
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
            if let Err(error) = detached::detach_inline(&record.db, &control.request_id, TRANSPORT_CLOSED).await {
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

/// The call's own side of a `run` batch: wait for the batch, hold, park, or
/// cancel, and always answer before [`CallDeadlines::answer`].
///
/// Dropping it (the transport went away) never abandons a batch already
/// settling: the batch's task publishes regardless. A held call converts to a
/// park so its result still reaches the turn; an unheld host batch has its
/// response and MCP-tool items interrupted, since nobody is left to read them.
pub struct CallAnswer {
    pub orch: Orchestrator,
    pub request: McpCallbackRequest,
    pub control: std::sync::Arc<BatchControl>,
    pub deadlines: CallDeadlines,
    pub rx: Option<tokio::sync::oneshot::Receiver<BatchAnswer>>,
    pub held: Option<HeldCall>,
    pub arming: Option<Arming>,
    /// The detached row written ahead of need for a call that can never park,
    /// so its batch has a durable record from grace on.
    pub detached: Option<DetachedRecord>,
    /// The call has no tool call of its own a park could resume in place.
    pub never_parks: bool,
    /// The turn the call came from, as the process reported it on arrival.
    pub turn_id: Option<String>,
    pub answered: bool,
}

/// The batch's answer from a receive bounded by a deadline: `None` when the
/// deadline came first, and a task failure when the batch's task died.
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

/// How long a held call waits before recording its inline answer again after
/// a failed attempt.
const HELD_DELIVERY_RETRY: std::time::Duration = std::time::Duration::from_secs(1);

/// Record a held call's inline answer again after a failed attempt, so its
/// row never stays pending behind a call that answered: a restart would
/// otherwise resume the turn with a result the agent already has.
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

/// Settle the held row of a call a steered message answered early, and
/// try once more shortly when that write fails, so the row never stays
/// pending behind a call that answered: a restart would otherwise resume the
/// turn with a result its batch's notice also carries.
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

/// A held call whose transport went away becomes the park it would have
/// been, and its batch's result reaches the turn when it settles, exactly
/// once.
async fn park_dropped_hold(
    orch: &Orchestrator,
    control: std::sync::Arc<BatchControl>,
    held: HeldCall,
    rx: Option<tokio::sync::oneshot::Receiver<BatchAnswer>>,
) {
    match cairn_core::internal::runs::durable_suspend::convert_hold_to_park(orch, &held.db, &held.record)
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
    /// The batch's answer if it arrives by `deadline`.
    async fn wait_until(&mut self, deadline: tokio::time::Instant) -> Option<BatchAnswer> {
        let rx = self.rx.as_mut()?;
        received(tokio::time::timeout_at(deadline, rx).await)
    }

    /// Take an arming's outcome as this call's hold, when it wrote one.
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

    /// [`Self::wait_until`], answering the call early with its batch's handle
    /// when a steered message sets it aside ([`Self::detach_for_message`]).
    /// `Err` is that answer. The batch's own answer wins when both are ready.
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

    /// Wait for the batch's answer until `deadline` while a hold is armed.
    /// The answer wins whenever it comes first: an arming still waiting on
    /// the store is let go, and one already writing is awaited so its row is
    /// settled with the answer. By the time this returns the arming has
    /// ended either way. A steered message ends the arming the same way
    /// and then answers the call with the batch's handle; `Err` is that
    /// answer.
    async fn race_arming(
        &mut self,
        deadline: tokio::time::Instant,
    ) -> Result<Option<BatchAnswer>, String> {
        // Built and matched once on this stack frame and never stored, so the
        // size difference costs nothing a box would save.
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
            // The reply can precede preparation's cancellation boundary. Drain
            // its real result so a capture row written after this reply still
            // retires quietly; cancellation already answered the call.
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

    /// Whether this call's reply would reach nobody: it cannot be resumed in
    /// place, and its turn is no longer running. A Codex call lives inside a
    /// `functions.exec` cell, and a sibling's park interrupts the turn, which
    /// ends the cell while the call's own socket stays open. A call that
    /// resumes in place (Claude's parallel tool calls) still has its reader:
    /// the CLI waits for every call of the batch it issued.
    async fn reply_has_no_reader(&self) -> bool {
        if !cannot_resume_in_place(&self.orch, &self.request).await {
            return false;
        }
        let Some(run_id) = self.request.run_id.as_deref() else {
            return false;
        };
        let Ok((_, db)) = cairn_core::internal::callback::run_context::lookup_run_routed(
            &self.orch.db,
            &self.request,
        )
        .await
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

    /// Hand an answer whose call has no reader to the job instead: the batch
    /// becomes a detached one settled with this answer, its output kept on its
    /// row and announced as a notice. Gives the answer back when the row
    /// cannot be written, so the call still answers as before.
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
        if let Err(error) =
            detached::detach_inline(&record.db, &self.control.request_id, TURN_SUSPENDED).await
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

    /// Answer with the batch's own result, settling a held record first so
    /// that nothing wakes for this call later.
    async fn answer(&mut self, answer: BatchAnswer) -> String {
        use cairn_core::internal::runs::durable_suspend::{self, HeldDelivery};

        // An item that suspended handed the call to its own wait (a fence
        // permission, an MCP continuation), so this reply is the suspension
        // marker, not the batch's result. The call has not ended: like a
        // park, the request ledger records no end for it, and the inner
        // wait's answer is what continues the turn.
        let handed_off = answer.item_suspended;
        let ended = |outcome: AnswerOutcome| {
            if handed_off {
                AnswerOutcome::Parked
            } else {
                outcome
            }
        };

        // The stop left the batch running and its row pending for the next
        // runner, which answers the turn from it: a held wait resumes the
        // turn as a park does, and a detached row delivers a notice.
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

        // A held call learns that its turn yielded from its own record
        // (`HeldDelivery::TurnYielded`); an unheld one asks the turn.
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

        // A cancelled inline call may never have needed a durable wait.
        // Its answer retains the page using its own original request, so page
        // creation cannot race past completion and leave a running orphan.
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
        // The call carries the result itself, so a detached row written for
        // it (ahead of need, or by an abandonment that converted its wait)
        // settles without a notice.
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
        // On its own task, so a delivery that outlives the answer deadline
        // still lands instead of being dropped mid-write.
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
                // A sibling call parked this turn while this one was held, so
                // the answer has to reach the turn durably, as a park.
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
                        // Something else settled the row first, and the batch
                        // has answered, so its branch hold is over.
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
                // The item's own wait took the record over and owns the
                // call. Settling the record later as delivered on this socket
                // would claim the marker answered it.
                self.finish(AnswerOutcome::Parked, answer.envelope)
            }
            Ok(Ok(Ok(HeldDelivery::Gone))) => {
                // An item's permission may have taken the record over and be
                // about to hand it back; settle it then, so a restart never
                // finds it pending.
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

    /// Past the work deadline: park the call, converting its hold when it has
    /// one, or, when it cannot park, detach the batch and still answer in time.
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
        // A cell's child never parks and is never capped: its batch, host or
        // routed, runs on detached and reports to the job.
        if self.control.nested.get() == Some(&NestedAnswer::InlineChild) {
            return self.detach(INLINE_CHILD_DETACHED).await;
        }
        if !self.control.facts().may_park {
            return self
                .cannot_park("its batch runs on the host and cannot suspend")
                .await;
        }
        if self.never_parks {
            let reason = unresumable_reason(&self.control);
            return self.cannot_park(reason).await;
        }
        // Admission gives up early enough that a call that cannot park still
        // has time to detach its batch before it must answer.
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

    /// When a call that cannot park stops waiting for its batch.
    fn give_up(&self) -> tokio::time::Instant {
        (self.deadlines.answer - CANCEL_MARGIN).max(tokio::time::Instant::now())
    }

    /// A call that cannot park still answers by its deadline, and until
    /// shortly before it keeps waiting for its batch: an inline result beats a
    /// handle, and a sender that listens longer (the SDK states how long)
    /// gets its batch's real result.
    ///
    /// A batch that has not answered by then is detached, never cancelled: the
    /// executor is healthy, and failing to record a wait is no reason to kill
    /// its work. The call answers with the batch's handle, and the result
    /// reaches the job as a notice when it settles.
    ///
    /// A host batch is not detached here: it holds no tree and cannot commit,
    /// and its response and MCP-tool items are capped at the grace window
    /// instead, so it answers inline with the cap's reason (what the `run`
    /// description promises an SDK call nested in a shell item). One that goes
    /// to the background has already detached ([`Self::park`]).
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

    /// Answer now with the batch's handle, for what set this call aside: a
    /// steered message (tenet 1439), so the turn reaches its next tool
    /// boundary and reads it, or the end of the turn that made the call, whose
    /// socket no longer leads to a reader. The batch becomes a detached one exactly as
    /// [`Self::detach`] makes it: it keeps running, a committing batch holds
    /// its branch through its row until it settles, and its result reaches the
    /// job as one notice. A held call's row is settled as answered on its
    /// socket, which it now is, after that row exists.
    ///
    /// `None` leaves the call waiting as it was. When the row cannot be
    /// written, the message waits for the call's return instead: a message is
    /// never a reason to cancel a batch, so this has no cancelling fallback.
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
            detached::detach_inline(&record.db, &self.control.request_id, reason).await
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
        // At a turn's end, the call leaves the registry (above), its answer is
        // persisted, and only then does the batch's result become able to wake
        // the job: the end of the turn may have answered it already, or
        // stopped waiting for it to decide.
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

    /// Answer now with the batch's handle and let it run to its own end.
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
            detached::detach_inline(&record.db, &self.control.request_id, reason).await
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

    /// A host batch that can never park: its response and MCP-tool items are
    /// ended at the grace window with a bound failure that says why, and the
    /// call answers with the batch's real (capped) result.
    async fn answer_capped(&mut self, reason: &str) -> String {
        if self.control.facts().host {
            self.control.interrupt(Interruption::Capped {
                limit: self.deadlines.grace_window,
                name: "host-item cap",
                why: UNPARKED_HOST_BATCH_WHY,
            });
        }
        // Only the end of its turn sets such a call aside (a message cannot:
        // `BatchControl::steer` refuses it), and then it detaches.
        let give_up = self.give_up();
        match self.wait_steerable(give_up).await {
            Ok(Some(answer)) => return self.answer(answer).await,
            Ok(None) => {}
            Err(reply) => return reply,
        }
        self.cancel_in_time(reason).await
    }

    /// The only cancel left: a batch that could neither park nor be recorded
    /// as detached, which therefore has nowhere durable to report. It is
    /// cancelled before it publishes or, if it was already publishing, given
    /// until the deadline, and the call says exactly what that left behind.
    pub async fn cancel_in_time(&mut self, reason: &str) -> String {
        if self.control.abandon(&self.orch) {
            let failure = RunFailure::Cancelled(Some(format!(
                "Cairn could not park this call ({reason}) or record it to finish on its own, so it cancelled the batch; nothing from it was committed. Lifecycle: `{}`.",
                self.control.handle(),
            )));
            return self.finish(AnswerOutcome::Cancelled, failure.envelope());
        }
        // Settlement had already begun, so the batch's own result is the
        // truest answer if it arrives in time.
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

/// How long before its answer deadline a detaching call must have written its
/// row, so the answer still goes out in time if the write fails.
const DETACH_RECORD_RESERVE: std::time::Duration = std::time::Duration::from_millis(500);

impl Drop for CallAnswer {
    fn drop(&mut self) {
        self.orch.steerable_calls().close(&self.control.request_id);
        if self.answered || tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        // The batch lives on (parked or detached below); the call did not.
        let stage = self.control.progress(&self.orch.fleet).stage();
        self.control
            .ledger
            .end(ledger::End::Dropped, Some(stage), None);
        let (held, arming) = (self.held.take(), self.arming.take());
        if held.is_some() || arming.is_some() {
            // The transport dropped a held call, or one whose hold was still
            // being armed. A hold that lands becomes the park it would have
            // been; an arming still waiting on the store writes nothing, and
            // its batch is detached instead.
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
            // A JavaScript cell that stopped (its deadline, a cancel, an
            // exception) leaves its child's admitted work to finish: the
            // batch, host items included, reports to the job.
            // Nobody is left to read the batch's answer on this call, so it
            // keeps running detached and its result reaches the job.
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

/// Answer a `run` call from its batch's task, within its deadlines.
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
        // A nested batch's carrying call is not a `run` call its turn can
        // steer.
        if control.nested.get().is_some() {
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
        if !request.is_model_facing() {
            return;
        }
        if let Some(message) = pending_steer_at_open(orch, run_id).await {
            let _ = control.steer(&SetAside::Message(message));
        }
    };
    // Identification and the post-registration read run beside the same answer
    // owner across grace. The answer wins when ready and drops unfinished
    // registration work; neither lookup can hold the socket open.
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
    // An item that asked for the background answers with the batch's handle
    // now instead of waiting for its window, and so does a steered message
    // when the call can be answered early for it.
    enum FirstWait {
        Waited(Option<Box<BatchAnswer>>),
        Background,
        Steered,
    }
    let control = call.control.clone();
    // A nested run filed without waiting always answers with its handle once
    // prepared, so its prepared signal outranks a result that is also ready:
    // its filer is promised a handle and a notice. A refusal before
    // preparation still answers inline, since nothing signals then.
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
    call.never_parks =
        control.nested.get().is_some() || cannot_resume_in_place(orch, request).await;
    let unresumable = unresumable_reason(&control);
    if deadlines.holds_past_grace() && call.control.facts().may_park && call.never_parks {
        // A call that can never park keeps waiting on its socket, but its
        // batch gets its durable record now rather than at the work deadline,
        // so the replay boundary and a restart both see it throughout. The
        // row settles quietly if the batch answers on the socket after all.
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
        // Past grace with work time left: stay on the socket, but under the
        // durable record a park would take, so a host restart resumes the
        // turn exactly once. Arming waits on the project store lock, which
        // can be held for minutes, so it runs on its own task while the call
        // keeps watching for its batch's answer. Arming that cannot finish
        // by the work deadline leaves the call without a record, as a call
        // that cannot be bound always has. The "hold" phase in the answer
        // log is the time this took.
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

/// The sentence for a batch whose environment could not be acquired. A project
/// config the build cannot load is not a machine fault, so that refusal is
/// stated as itself, without the stage labels in front of it.
fn no_environment_detail(diagnostic: &str) -> String {
    match diagnostic.find(cairn_core::internal::fleet::PROJECT_CONFIG_REFUSAL) {
        Some(start) => format!("{}.", &diagnostic[start..]),
        None => format!("this job's environment could not be reached ({diagnostic})."),
    }
}

/// Fixtures these tests share with the resource-surface tests in cairn-resources.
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
            hosted_work: cairn_core::internal::fleet::HostedWork::floor(),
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

    /// A job home held by batch 1, whose request id no reply may name.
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

    /// cairn/8669: a batch rejoining its job's existing home names the machine
    /// and what that machine says it waits behind, and is refused only once
    /// that wait outlasts its own declared bound; an undeclared batch keeps
    /// the ceiling.
    #[test]
    fn a_rejoining_batch_names_what_it_waits_behind_and_is_answered_past_its_bound() {
        let since = 1_765_234_480_000; // 2025-12-08T22:54:40Z
        let blocked = cairn_core::internal::fleet::HomeReattachment {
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
        let silent = cairn_core::internal::fleet::HomeReattachment {
            phase: None,
            ..blocked
        };
        assert!(home_reattachment_wait(&silent, None, since)
            .waiting
            .contains("bginf-studio has not answered yet"));
    }

    /// cairn/9392: an orderly stop meets a detached batch running on a remote
    /// machine. Its row written through [`record_detached`] holds it for the
    /// next runner, so the stop keeps it running, its resolver writes nothing
    /// for the stop's `RunnerStopping` answer, and a fresh runner over the
    /// same database adopts the result the machine resends: acknowledged,
    /// settled once with the real output, and a resend changes nothing. With
    /// the same row written behind the batch's back (no hold), the stop
    /// cancels it and the resolver settles the row with the stop's failure,
    /// so the resent result finds no claim and delivers nothing.
    #[tokio::test]
    async fn an_orderly_stop_leaves_a_detached_remote_batch_for_the_next_runner_to_deliver_once() {
        use cairn_common::executor_protocol::{
            CellUnavailableReason, ExecutorMessage, ProcessBatchItemOutcome,
        };
        use cairn_core::internal::runs::durable_suspend::testing::start_adopted_batch_polling;

        async fn row(
            db: &cairn_core::internal::storage::LocalDb,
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

            // The next runner: a fresh fleet over the same database.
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

    /// A committing batch behind an occupant that has not got the home yet
    /// says so, rather than that the occupant is running.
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

    /// A service's default branch is not a `branch:` the service asked for: it
    /// places a tree-bound batch on the base tip and leaves a host batch (an
    /// MCP tool, a machine service's included) on the host, verdict-only either way. A
    /// branch a caller names is still refused on a host batch.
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
    /// The environment on `bglab-mac`, which a selector for `local` does not
    /// match, with whatever is running in its tree.
    fn home_elsewhere(resident_processes: &[&str]) -> HomeFacts {
        HomeFacts::for_test("bglab-mac", Some(false), resident_processes)
    }
    /// An absent home asked for something only its live advertisement can say:
    /// a verdict batch goes where it asked, and a committing batch beside a live
    /// process stays home so acquisition can answer, never a refusal on a guess.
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
        // No machine known to hold the environment: nothing to share.
        assert_eq!(
            BatchResidence::decide(Some(&named("local")), None, true),
            Ok(BatchResidence::Detached)
        );
    }
    /// cairn/4931 specimen B: bgsrv-ub, which holds the environment, can never
    /// hold this cargo test, and bglab-mac can. No selector is involved.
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

    /// fedora holds the environment and speaks the protocol just below what
    /// agent batches rely on; nothing about the batch's selector is involved.
    fn home_updating(resident_processes: &[&str]) -> HomeFacts {
        let mut home = HomeFacts::for_test("fedora", Some(true), resident_processes);
        home.outdated_protocol = Some(OutdatedHome {
            detail: "speaks v186; this needs v187 for bounded preparation".into(),
            alternative_executor_id: Some("bbs".into()),
        });
        home
    }

    /// An executor update keeps the home and moves the batch: it leaves for
    /// the machine that can run it, pinned there, unless it would strand a live
    /// process, its selector names the machine, or no machine can; then it
    /// waits for the update saying what binds it, never refused.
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
        // The colocated home of a single-machine setup: nowhere else to go,
        // so the batch stays warm and waits instead of a cold cell beside it.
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
    /// A home that cannot hold the batch is a reason to leave exactly as a
    /// selector it fails is: verdict batches and committing batches with
    /// nothing live in the tree both run where placement says they fit.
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
    /// The one binding constraint is a live process sharing the tree, and the
    /// refusal names it and the numbers, never an "execution home".
    #[test]
    fn a_committing_batch_its_home_cannot_hold_beside_a_live_process_is_refused_by_name() {
        let refusal =
            BatchResidence::decide(None, Some(&home_too_small(&["terminal `dev`"])), true)
                .expect_err("a commit elsewhere would strand the terminal's tree");
        assert!(refusal.contains("terminal `dev` is running"), "{refusal}");
    }
    /// cairn/6426 (a): a commitless batch whose job's home is running another
    /// batch is placed at once on a cell of its own: no environment to
    /// acquire, its edits discarded, pinned beside the home when it named no
    /// machine, and its result saying why.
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
        assert!(
            note.contains("working tree on bgsrv-mac was running batch `cairn:~/batches/1`"),
            "{note}"
        );
        assert!(!note.contains("batch-uuid-1"), "{note}");
        let notes = PlacementNotes {
            hermetic: Some(note.clone()),
            ..PlacementNotes::default()
        };
        assert_eq!(notes.executed().as_deref(), Some(note.as_str()));
        assert_eq!(notes.claimed().as_deref(), Some(note.as_str()));

        // One that named a machine keeps its own selector and gets no pin.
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
        // Detached, with no machine named and none to sit beside: free to
        // move, never held to the colocated machine.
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

    /// tenet 1395: only a live process beside a committing batch, or a
    /// selector naming the machine, binds the home pin. Anything else is
    /// warmth.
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

    /// A home that could not take the batch on one pass is left as a home
    /// that cannot hold it is, except that what binds the batch there now (a
    /// process started since, a selector naming it) keeps it waiting there
    /// rather than refusing it: time fixes this one.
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

    /// A ceiling holds for the whole batch, a pass's unavailability for one
    /// attempt, and the result names both machines and the home's reason.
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
    /// cairn/5360's acceptance, as the run path decides it: the job's
    /// environment is on bginf-halo and a batch names fedora. It goes to fedora
    /// (unpinned and carrying fedora's selector, so placement can choose nothing
    /// else), or it is refused naming bginf-halo and the live process. It is
    /// never pinned to bginf-halo while asking for fedora, except in the one
    /// uncertain case, where it still carries the selector and placement refuses
    /// the mismatch (`fleet::tests::a_batch_naming_another_machine_than_its_environment_runs_there_or_nowhere`).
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

        // A verdict-only batch goes where it asked, even beside a live terminal.
        let residence =
            BatchResidence::decide(Some(&fedora), Some(&on_halo(&["terminal `lab`"])), false)
                .unwrap();
        assert_eq!(residence, BatchResidence::Detached);
        let request = placement(false).attempt(Some(&halo), true, residence, PinBasis::Warmth);
        assert_eq!(request.pinned_executor_id, None);
        assert_eq!(request.executor.as_ref(), Some(&fedora));
        assert_eq!(request.mutation_policy, MutationPolicy::PureVerdict);

        // A committing batch with nothing live in the environment goes too.
        let residence = BatchResidence::decide(Some(&fedora), Some(&on_halo(&[])), true).unwrap();
        assert_eq!(residence, BatchResidence::Detached);
        let request = placement(true).attempt(Some(&halo), true, residence, PinBasis::Warmth);
        assert_eq!(request.pinned_executor_id, None);
        assert_eq!(request.executor.as_ref(), Some(&fedora));

        // A committing batch beside a live terminal is refused naming both.
        let refusal =
            BatchResidence::decide(Some(&fedora), Some(&on_halo(&["terminal `lab`"])), true)
                .unwrap_err();
        assert!(
            refusal.contains("terminal `lab` is running in this job's working tree on bginf-halo"),
            "{refusal}"
        );

        // Uncertain: the batch stays home, but its attempt keeps the selector.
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
    /// The single clamp, stated as the contract it enforces: an omitted bound
    /// means "run to completion", an explicit bound is honored, and only the
    /// batch ceiling shortens anything. A second, smaller bound underneath the
    /// ceiling is exactly the defect this replaces.
    #[test]
    fn an_omitted_timeout_runs_to_completion_and_only_the_ceiling_clamps() {
        assert_eq!(
            clamp_run_item_timeout_ms(Some(u32::MAX)),
            MAX_RUN_ITEM_TIMEOUT_MS
        );
        // The item bound and the batch ceiling are one number, so no layer can
        // kill an item before the batch's own loud guard would.
        assert_eq!(
            std::time::Duration::from_millis(u64::from(MAX_RUN_ITEM_TIMEOUT_MS)),
            RUN_BATCH_CEILING
        );
    }
    /// Every process item leaves the resolver carrying a settled bound, so no
    /// layer below re-derives one. An omitted bound becomes the ceiling; a
    /// fleet-configured default never appears.
    #[test]
    fn run_item_timeouts_settle_once_and_never_undercut_an_explicit_bound() {
        let mut resolved = vec![
            shell(None),
            script(None),
            shell(Some(1_800)),
            shell(Some(3_600_000)),
        ];

        apply_run_item_timeouts(&mut resolved);

        assert_eq!(process_timeout(&resolved[0]), Some(MAX_RUN_ITEM_TIMEOUT_MS));
        assert_eq!(process_timeout(&resolved[1]), Some(MAX_RUN_ITEM_TIMEOUT_MS));
        assert_eq!(process_timeout(&resolved[2]), Some(1_800));
        assert_eq!(process_timeout(&resolved[3]), Some(3_600_000));
    }
    /// A host-executed item (MCP tool call, REPL send) never enters the routed,
    /// suspendable path, so the ceiling above it is the grace window rather than
    /// the batch ceiling. Advertising the batch ceiling over it would promise a
    /// bound the transport underneath cannot honor: the call would still be
    /// attached when the socket gave up, and the whole batch's output would be
    /// discarded — the original defect, reached by a different door.
    #[test]
    fn a_host_item_is_bounded_by_what_its_transport_can_actually_honor() {
        assert_eq!(
            std::time::Duration::from_millis(u64::from(MAX_HOST_ITEM_TIMEOUT_MS)),
            RUN_GRACE_WINDOW
        );

        // An explicit bound is clamped to what the host path can deliver, so an
        // over-long ask becomes an honest item timeout instead of a transport
        // death that discards every other item's output too.
        assert_eq!(
            clamp_host_item_timeout_ms(Some(u32::MAX)),
            Some(MAX_HOST_ITEM_TIMEOUT_MS)
        );
        assert_eq!(clamp_host_item_timeout_ms(Some(5_000)), Some(5_000));

        // `None` is preserved, not filled: "runs to completion" is a promise only
        // the suspendable path can keep, and these items have their own defaults.
        assert_eq!(clamp_host_item_timeout_ms(None), None);

        // A response or decide item keeps its ask through the seam, so its
        // timeout can name both the ask and the cap that overrode it.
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
    /// A model call's bound is the cap whenever the cap is what holds it, and
    /// then carries the ask it overrode; an ask under the cap is its own bound.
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
    /// `CellRequest.timeout_ms` is the request's own bound. Sequential items add
    /// up, parallel items overlap, and neither may exceed the ceiling the host
    /// enforces — a request claiming more time than the batch can legally take
    /// is the same class of disagreement that lost the original suite's output.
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
    #[test]
    fn a_declared_budget_counts_from_when_the_batch_starts_waiting_for_room() {
        let mut placement = test_placement(false);
        placement.capacity_wait_budget = Some(std::time::Duration::from_secs(1));
        placement.ceiling_horizon_unix_ms = batch_ceiling_horizon_unix_ms();
        placement.template.wait_horizon_unix_ms = placement.ceiling_horizon_unix_ms;
        // Provisioning time passes before the home is in hand. None of it may
        // come out of the declared second.
        std::thread::sleep(std::time::Duration::from_millis(50));
        let before = cairn_core::internal::fleet::unix_time_ms();
        let wait = placement.begin_waiting_for_room();
        let after = cairn_core::internal::fleet::unix_time_ms();
        let horizon = placement.template.wait_horizon_unix_ms;
        assert!(
            (before + 1_000..=after + 1_000).contains(&horizon),
            "horizon {horizon} not one second from [{before}, {after}]"
        );
        assert_eq!(wait.budget, Some(std::time::Duration::from_secs(1)));
        // Every later presentation carries the same number.
        let home = HomeExecutor {
            executor_id: "local".into(),
        };
        let attempt = placement.attempt(Some(&home), true, BatchResidence::Home, PinBasis::Warmth);
        assert_eq!(attempt.wait_horizon_unix_ms, horizon);
    }
    #[test]
    fn no_horizon_derived_for_a_batch_reaches_past_its_ceiling() {
        let now = cairn_core::internal::fleet::unix_time_ms();
        let ceiling = now + 500;
        assert_eq!(
            room_wait_horizon_unix_ms(Some(std::time::Duration::from_secs(60)), ceiling),
            ceiling
        );
        assert_eq!(room_wait_horizon_unix_ms(None, ceiling), ceiling);
        let declared =
            room_wait_horizon_unix_ms(Some(std::time::Duration::from_millis(1)), now + 60_000);
        assert!(declared < now + 60_000, "{declared}");
    }
    /// Waiting for room is bounded by what the agent itself declared, and only
    /// by that. "Run to completion" is a willingness to wait out a busy machine,
    /// so a batch that bounded nothing is held to the ceiling alone; a batch
    /// that bounded every item said what it is worth, and queueing past that
    /// would keep the letter of the bound and none of its meaning.
    /// The typed payload the host holds and the raw payload the client sent
    /// must yield the same need, or the two sides of the socket disagree about
    /// how long the call may stay open.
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
            MAX_RUN_ITEM_TIMEOUT_MS
        );
        // Three no-timeout items sequentially would be eighteen hours; the host
        // kills the batch at six, so the request may not claim more.
        assert_eq!(
            batch_execution_budget_ms(&[shell(None), shell(None), shell(None)], true),
            MAX_RUN_ITEM_TIMEOUT_MS
        );
    }
    /// The ceiling exists so a command that never exits fails loudly instead of
    /// parking its agent forever. Its failure must classify as a run failure (an
    /// action run reads outcomes by text) and must name the remedy, since the
    /// only batch that reaches six hours is one that should have been a terminal.
    #[test]
    fn the_batch_ceiling_fails_loudly_and_names_the_remedy() {
        // Far above any legitimate suite, and strictly below the transport
        // ceilings above it (a 6-day callback, a 7-day agent tool timeout), so a
        // wedged batch is always the layer that gives up first.
        assert!(RUN_BATCH_CEILING > RUN_GRACE_WINDOW);
        assert!(RUN_BATCH_CEILING < std::time::Duration::from_secs(6 * 24 * 60 * 60));
    }
    /// The grace window decides the shape of the call and nothing else, so a
    /// dev/test override must move it without touching any item's kill bound.
    /// The two sides of correlation never share a spelling: the transcript holds
    /// the JSON the model emitted, with every optional it did not use simply
    /// absent, while the callback payload arrives re-serialized by cairn-cmd,
    /// which writes those optionals out as explicit nulls. Identity has to be the
    /// batch itself, or a suspension would find no call and the whole grace
    /// contract would silently fall back to the inline await it replaced.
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
    /// Correlation stays an identity, not a category. Another `run` call in the
    /// same turn is a different call, and answering it would deliver this
    /// batch's result to the wrong tool use.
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

    /// cairn/8888: a stated class at or below the command's own states
    /// nothing, and is taken off with an `Adjusted:` line; one above it stays.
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

        // A call-level class is judged against the heaviest command.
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

    /// A raw call taken as `handle_run` takes it, through the grammar, the
    /// class check, item resolution and the carry: the batch's statement (what
    /// the ledger records and placement prices) and each resolved item's.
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

    /// cairn/9605: a call-level floor survives resolution as the batch's floor,
    /// never multiplied over parallel items, and raises the items' combined
    /// floor only when it is larger; item floors alone combine as before.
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

    /// cairn/8888: inline code is classified by its program, never by its
    /// body, and a stated class raises the batch's class and never lowers it.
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
        // Raise-only, and a mixed batch resolves by rank.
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

/// `run cairn://models/decide` (and the response door beside it): resolution,
/// the batch it may sit in, the body it returns, and how a timeout releases the
/// caller and names what bounded it.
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

    /// The run result's text, out of its envelope.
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

    /// Every advertised run target reaches its own dispatch arm, never the
    /// skill-script fallback: the table and the resolver cannot drift apart.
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

    /// An embed item answers whole in the envelope's `data`, which is what the
    /// SDKs read. This call has no run, so no node scratch to save into, and
    /// its text is the whole reply too (the saved case is `run/embed.rs`'s).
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

        // A refused item carries no data, so a script sees the refusal text.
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

    /// An unsaved embed reply is never truncated or summarised: three
    /// 1536-wide vectors run well past the cap that keeps command output
    /// readable, and the item's text still carries every number and parses.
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

/// A batch holding a response item takes the durable-suspend path a long shell
/// batch takes, driven here directly with a short grace window and a stand-in
/// provider, against a seeded run whose turn can park.
/// Fixtures this module's tests share with the resource-surface tests in cairn-resources.
#[cfg(any(test, feature = "test-utils"))]
pub mod host_batch_testing {

    use super::types::RunSpec;
    use super::*;
    use cairn_core::internal::runs::batches::testing::carried_by_codex;
    use serde_json::json;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    /// Run one host item for `run-1` as a parkable `run` call whose window
    /// closes after `grace`: the composed answer, or the suspended marker when
    /// it parked.
    pub async fn run_parkable_item(
        orch: &Orchestrator,
        header: &str,
        spec: RunSpec,
        grace: Duration,
    ) -> String {
        let (settlement, batch) = batch_of(orch, (header.to_string(), spec), true).await;
        run_suspendable_host_batch(orch, settlement, batch, grace).await
    }

    /// A machine-service call already routed to `machine`, for a test outside
    /// this module (whose fields it cannot name) to run through a batch.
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

    /// One item of any host kind, parkable as [`batch`] describes.
    pub async fn batch_of(
        orch: &Orchestrator,
        (header, spec): (String, RunSpec),
        parkable: bool,
    ) -> (RunBatchSettlement, HostBatch) {
        if !parkable {
            carried_by_codex(orch).await;
        }
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: std::env::temp_dir().to_string_lossy().into_owned(),
            run_id: Some("run-1".into()),
            tool: "run".into(),
            tool_use_id: parkable.then(|| "tool-1".to_string()),
            payload: json!({"commands": [{"target": "cairn://responses/slow"}]}),
            origin: None,
            callback_id: None,
        };
        let context =
            cairn_core::internal::callback::run_context::lookup_run_by_id(&orch.db.local, "run-1")
                .await
                .unwrap();
        // A live job's batch settles against its branch resolution, which needs
        // a repository this fixture does not have. Verdict-only settles through
        // the same publication-free tail a host batch's result reaches anyway.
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
            prior_publication_since_ms: None,
            item_count: 0,
        };
        let batch = HostBatch {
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

    /// What a scripted tool's first call answers once its delay has passed.
    #[derive(Clone)]
    pub enum FirstAnswer {
        Complete,
        /// The tool answers with this text.
        Text(String),
        /// The tool answers with this whole result, images and all.
        Result(cairn_core::internal::gateway::McpToolCallResult),
        InputRequired {
            input_requests: serde_json::Value,
            request_state: Option<String>,
        },
    }

    /// What a continuation round answers with, and what a polled task finishes
    /// with: the tool's final answer once it has what it asked for.
    pub const TOOL_FINISHED: &str = "the tool finished with its input";

    pub const TASK_FINISHED: &str = "the task finished its work";

    /// The message of the latest progress every scripted tool reports, as a
    /// careless or hostile server might send it: control and bidirectional
    /// characters, and far more than a progress line shows.
    pub fn slow_tool_progress() -> String {
        format!("thinking\u{7}\n hard\u{202E} {}", "x".repeat(300))
    }

    /// A stand-in external server. A tool named in `scripts` answers its first
    /// call after that delay with that answer; any other tool answers after
    /// `delay` with "the tool answered". Before it waits, a first call reports
    /// progress twice, the second ([`slow_tool_progress`]) the latest, so every
    /// test that checks an answer also checks progress stayed out of it. It
    /// records the bound the gateway was handed, whether the call asked for
    /// progress, whether a call was abandoned (its future dropped unanswered,
    /// which is what cancels the request at a real server), every continuation
    /// round it was sent, and every task poll.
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

    /// Install a [`SlowTool`] whose tools answer as `scripts` say (any other
    /// tool answers after `delay`), and hand it back for its records.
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

    /// `result` from a tool called `look`, through the whole run path as an
    /// agent receives it: a model-facing host batch (alone, or before a
    /// text-only `after` item), durable promotion, composition and
    /// settlement, then the MCP edge's split of the envelope around its
    /// images, after the edge appends a reminder.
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

    /// Poll for up to `limit` until `found` yields something.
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

    /// A `run` call from the fixture's live turn, bound to its tool call.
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

    /// Settle a detached batch and wait for its notice: the still-open row
    /// (parked without a grant, or running) settles with the batch's output,
    /// and exactly one notice reaches the job.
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

    /// A routed batch's own task as `handle_run` spawns it, reduced to what a
    /// cancel meets. It is live in this runner until it has answered. Its
    /// machine work ends when the batch is stopped, as the fleet's `Cancel`
    /// ends it, or with `finish`'s text; and it settles through the routed
    /// tail's own detail ([`routed_cancel_detail`]), failure composition,
    /// gate, and verdict.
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

    /// Park a commit-capable `run` call on `tool` whose batch is simulated.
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
    /// That report as the operator and the batch page see it: cleaned, cut to
    /// the display length, with its fraction.
    fn slow_tool_progress_line() -> String {
        let shown: String = format!("thinking hard {}", "x".repeat(300))
            .chars()
            .take(200)
            .collect();
        format!("{shown}\u{2026} (2/5)")
    }
    /// Install a [`SlowTool`] and hand back its records.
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
    /// A tool's JSON reply past the model-context cap reaches a code caller
    /// (an `@cairn/sdk` script, which stamps no origin) whole, so it parses; a
    /// model-facing call of the same batch still arrives capped.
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
    /// Blocks as `T:<text>` / `I:<data>` labels.
    fn block_labels(edge: &cairn_common::read::AnchoredText) -> Vec<String> {
        edge.blocks()
            .into_iter()
            .map(|block| match block {
                cairn_common::read::OrderedBlock::Text(text) => format!("T:{text}"),
                cairn_common::read::OrderedBlock::Image(image) => format!("I:{}", image.data),
            })
            .collect()
    }
    /// The text blocks joined the way a model client keeps tool-result text.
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
    /// What the gateway renders for `[image, text]`: the image anchored at the
    /// start of the text that followed it.
    fn image_then_text() -> cairn_core::internal::gateway::McpToolCallResult {
        cairn_core::internal::gateway::McpToolCallResult {
            text: "its description".into(),
            images: vec![
                cairn_common::read::ImageBlock::inline("image/png", png_base64()).placed_at(0),
            ],
            links: Vec::new(),
        }
    }
    /// What the gateway renders for `[text, image, resource_link, text]`: the
    /// parts joined by newlines, the image anchored where the link starts.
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
    /// The citation the run path wrote for the delivered image.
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
    /// A tool that asks for an approval 800 ms in, well after a 100 ms grace
    /// window has parked its batch.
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
    /// Wait for the batch's own row to leave `pending`, assert it handed its
    /// call over, and return the one active row that answers `tool-1` now.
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
    /// The stop reaches the batch's one interrupter after a handoff too: an
    /// item still running beside the one that handed its call over is ended
    /// at once, rather than left to its own bound because the batch's row now
    /// reads resolved instead of cancelled.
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
    /// A declared `timeout` kills the call at that bound, and the failure names
    /// it. An omitted one is handed the run-item ceiling, so a slow server is
    /// never cut off at a guessed bound and its work is never thrown away.
    /// Time is paused so the minutes pass at once.
    #[tokio::test]
    async fn an_mcp_call_runs_to_its_declared_bound_or_else_to_the_ceiling() {
        for timeout in [Some(45_000), None] {
            let orch = env().await;
            let (abandoned, sent) = slow_tool(&orch, Duration::from_secs(600));
            let (_, mut batch) = batch_of(&orch, mcp_item(timeout), true).await;
            // No run context: the item touches no database, so paused time
            // can advance freely.
            batch.run_context = None;

            tokio::time::pause();
            let started = tokio::time::Instant::now();
            let outcomes = run_host_items(&orch, batch, None, None).await;
            // Paused time advances to the timer wheel's next tick, a hair past.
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
                    assert_eq!(sent(), Some(Some(MAX_RUN_ITEM_TIMEOUT_MS)));
                    assert!(!was(&abandoned));
                }
            }
        }
    }
    /// Past its window, an MCP call that declared a `timeout` suspends with its
    /// batch. While it runs, its row's live stream and its batch's page both
    /// show the latest progress its server reported, cleaned and cut for
    /// display. A stop cancels the suspension row and nothing else: the batch's
    /// task notices, interrupts the MCP item, and the gateway call is dropped,
    /// which cancels the request at the server and ends the row's live stream.
    /// The stop already answered the call, so nothing resumes.
    ///
    /// One that declared no `timeout` is never killed for it. Its call answers
    /// with the batch's handle, which is not an error, its page shows its
    /// latest progress while it runs, and the result reaches the job as a
    /// notice. One that asked for `background: true` answers at once, and a
    /// cancel through its handle drops the call at the server.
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

        // Undeclared: inline through the window, then the handle.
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
                .contains(&format!("`cairn:~/batches/{request_id}`")),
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
        assert_eq!(sent(), Some(Some(MAX_RUN_ITEM_TIMEOUT_MS)));

        // Asked for the background: the handle at once, even with a declared
        // bound, and a cancel through it ends the call at the server.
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
    /// A host item cancelled by a principal names them in its own body, and
    /// that name survives composition for a model's context and for code alike,
    /// even beside a sibling large enough that the context budget elides it.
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
    /// A nested `cairn.run` has nothing to park on, so an MCP call it makes
    /// ends at the window with the same why a response gets, and is cancelled.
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
    /// Responses take the run-item ceiling; decide keeps the 120 s host-item
    /// cap and never makes its batch suspendable.
    #[test]
    fn a_response_is_bounded_by_the_ceiling_and_decide_by_the_host_item_cap() {
        let ceiling = Duration::from_millis(u64::from(MAX_RUN_ITEM_TIMEOUT_MS));
        let asked = response_item_bound(Some(310_000));
        assert_eq!(asked.limit, Duration::from_secs(310));
        assert_eq!(asked.cap, None, "an ask under the ceiling is its own bound");
        let unasked = response_item_bound(None);
        assert_eq!(unasked.limit, ceiling);
        assert_eq!(response_item_bound(Some(u32::MAX)).limit, ceiling);

        let host = |spec: RunSpec| HostBatch {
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
    /// A call goes to the background at once when an MCP-tool or response item
    /// asks for it, past its window when an MCP-tool item declared neither
    /// `timeout` nor `background`, and otherwise never. One item decides it for
    /// the whole batch, whose handle it shares.
    #[test]
    fn a_host_batch_goes_to_the_background_when_asked_or_when_an_mcp_call_declared_no_bound() {
        let host = |specs: Vec<RunSpec>| {
            HostBatch {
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
    /// Tenet 1297's main path: a batch that declared more than grace runs past
    /// grace on its socket under a durable hold, answers with its real result,
    /// and leaves nothing behind that could wake the turn later, even once the
    /// boot-time wait reconciler has run.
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
    /// cairn/6145 requirement 1: a park whose admission cannot get the store
    /// cannot park, and its batch is detached rather than cancelled. The call
    /// answers in time with the handle, nothing parks, and the batch's result
    /// reaches the job as one notice when it settles.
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
    /// cairn/6145 requirement 2: a call with no tool call of its own that a
    /// park could resume in place (the Codex `functions.exec` carrier) never
    /// parks, though it carries Codex's `callId`. Its batch has a durable row
    /// from grace, the turn never yields, no wait is written, and at its work
    /// deadline it detaches.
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
    /// A JavaScript cell's child host batch with an item that may run long, as
    /// its call answers it, and the child request that carries it.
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

    /// A JavaScript cell's child batch is never parked, capped or cancelled to
    /// answer the cell: at the cell's deadline its call answers with the
    /// batch's handle, and the result reaches the job exactly once.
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

    /// When the cell drops its child's call first (a cancel, an exception),
    /// the admitted batch, host items included, runs on and its late result
    /// reaches the job exactly once.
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

    /// What a JavaScript cell cannot do inline is refused before anything is
    /// admitted or armed, naming the top-level call; a wait that fits the
    /// cell's time answers inline and arms nothing.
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

        let replay =
            handle_inline_child_run(&orch, &child(json!({"from": "cairn:~/batches/1"})), inline)
                .await;
        assert!(
            matches!(&replay, InlineChildRun::Refused(text) if text.contains("`run({from})` at top level")),
            "{replay:?}"
        );
        let long_wait = handle_inline_child_run(
            &orch,
            &child(json!({"commands": [{"waitFor": {"duration": "10m"}}]})),
            inline,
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
        )
        .await;
        assert!(
            matches!(&short_wait, InlineChildRun::Settled(envelope) if envelope.text.contains("elapsed")),
            "{short_wait:?}"
        );
        assert_eq!(count(&orch, "SELECT COUNT(*) FROM agent_waits").await, 0);
    }
    /// A nested run filed without waiting answers with its handle once its
    /// batch is prepared, even when the batch's result is ready at the same
    /// moment; one refused before preparation answers inline.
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
    /// Whether a call can park rests on its backend, never on a carried id:
    /// the native loop's call with its own id resumes in place, and a Codex
    /// call carrying its `callId` still cannot, read from the live process or,
    /// once that is gone, from the run's session. Either is its turn's own
    /// call.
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
    /// Sink #857: one turn holds two calls, a Codex nested `run` and a sibling
    /// `waitFor` that outlives its inline budget and parks the turn. The batch
    /// answers after the park and inside its window, so its call is still on
    /// its socket, but the park ended the cell it came from. The answer is not
    /// written there as delivered: the batch is detached, its output is kept on
    /// its row, and one notice reaches the job.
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
        // The sibling's park: its wait row and the turn's yield, in one write.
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
    /// Home occupancy alone is not a machine grant. Even a vacant home leaves
    /// a committing batch parked and unheld until the fleet binds it.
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
    /// A commitless batch on a cell of its own holds no branch even once a
    /// machine has it: it reads the committed tip and keeps nothing.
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
    /// No phantom rows: a parked row whose batch task is gone (nothing in this
    /// process will ever hand it to a machine) is settled lost by the sweep,
    /// naming what it waited for, never left reading parked or running.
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
    /// The same carrier's batch that answers on its socket after grace settles
    /// its row quietly: the call has the result, so no notice follows.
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
    /// An identical reissue while a batch runs detached is refused with its
    /// handle, so "do not re-run it" holds; once it settles, a re-run is not
    /// a reissue.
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
        assert!(refusal.unwrap().contains("cairn:~/batches/req-d"));
        let different = call_request(json!({"commands": [{"command": "cargo check"}]}));
        assert_eq!(reissue_refusal(&orch, &different).await, None);
        detached::settle_answered_inline(&orch, &orch.db.local, "req-d", "passed", "done").await;
        assert_eq!(reissue_refusal(&orch, &call_request(payload)).await, None);
    }
    /// A committing re-run's detached row is written from the batch's own
    /// request, which carries the expanded commands, yet keeps the identity of
    /// the `from` call as sent: the same call reissued while the batch runs is
    /// refused, so its work and its commit are never queued twice.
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

    /// A re-run that clears its grants with `grants: []` asks for a different
    /// fence from one that inherits them, so neither is the other's reissue,
    /// while for an ordinary batch the two spellings stay one call.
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
    /// The cairn/6349 specimen's start: a call whose transport closes before
    /// it answers, for a batch the fleet already has. Dropping the call's
    /// future detaches it, `running` with nothing yet settling it.
    async fn a_call_whose_transport_closed(
        orch: &Orchestrator,
    ) -> (
        std::sync::Arc<BatchControl>,
        tokio::sync::oneshot::Sender<BatchAnswer>,
    ) {
        let request = call_request(pin_status_payload());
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
    /// (a) The batch lived on after its call: its own result settles the row
    /// with its own verdict.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_transport_closed_batch_settles_with_its_own_verdict_when_its_result_arrives() {
        let orch = env().await;
        let (control, tx) = a_call_whose_transport_closed(&orch).await;
        control.set_verdict("succeeded".to_string());
        let _ = tx.send(batch_answer("codex pin is current"));
        let (verdict, output) = settled_verdict_and_output(&orch, &control.request_id).await;
        assert_eq!(verdict, "succeeded");
        assert!(output.contains("codex pin is current"), "{output}");
    }
    /// (b) The specimen: admitted, the batch sits in the queue under its
    /// project's provisioning hold; a reissue is told which request to wait
    /// on and what holds it; and when the run ends before any machine claims
    /// it the row settles never placed, naming the hold.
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

        // The run ends: its supervisor stops the batches it still holds.
        cairn_core::internal::project_services::authority::BatchStop::stop(&*control, &orch);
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
    /// A batch stopped while still parked (before the fleet had it) settles
    /// never placed with the stage's own wait.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_batch_stopped_before_admission_settles_never_placed_with_its_stage_wait() {
        let orch = env().await;
        let (control, tx) = a_call_whose_transport_closed(&orch).await;
        control.begin_placement(
            "waiting for the job's residency on bgsrv-mac: running `batch-1`".into(),
        );
        cairn_core::internal::project_services::authority::BatchStop::stop(&*control, &orch);
        let _ = tx.send(batch_answer(&RunFailure::Cancelled(None).text()));
        let (verdict, _) = settled_verdict_and_output(&orch, &control.request_id).await;
        assert!(verdict.starts_with("it was never placed"), "{verdict}");
        assert!(verdict.contains("running `batch-1`"), "{verdict}");
    }
    /// The control: a batch a machine had claimed may have run, so stopping
    /// it settles as cancelled, never as never placed.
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
        cairn_core::internal::project_services::authority::BatchStop::stop(&*control, &orch);
        let _ = tx.send(batch_answer(&RunFailure::Cancelled(None).text()));
        let (verdict, _) = settled_verdict_and_output(&orch, &control.request_id).await;
        assert_eq!(verdict, "it was cancelled");
    }
    /// A one-item committing batch of job-1's, resolved as the run tool
    /// resolves it before placement.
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
    /// Start at routing rather than synthesizing a cancellation outcome: the
    /// real attempt loop must return before the routed settlement can answer.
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
        // The settle includes the parked call's resolution, which first waits
        // out the park's fixed handoff grace and then resumes the job: about
        // 0.3 s on an idle host, and an order of magnitude more under a full
        // suite. The bound is the one an operator's cancel gets, so `settled`
        // here asserts the product's contract rather than a test-local guess.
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
            cairn_core::internal::fleet::residency_queue_entry_id(&ResidencyHolder::Job {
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
    /// The cairn/8397 specimen: a batch queued under its job's residency
    /// reaches the machine after that residency was re-established, and the
    /// machine refuses the old fence. The batch is presented again under the
    /// current residency's fence instead of settling.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_batch_whose_home_machine_is_gone_runs_on_a_machine_with_room_without_rejoining() {
        use cairn_common::executor_protocol::{CellUnavailableReason, ExecutorMessage};
        let orch = env().await;
        // The job's home is routed to exec-a, which is not connected; exec-b
        // is attached and announces room.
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
        // The route was left as it was, for the next batch.
        assert_eq!(
            orch.fleet
                .residency_route_executor(&cairn_common::executor_protocol::ResidencyHolder::Job {
                    job_id: "job-1".into()
                })
                .as_deref(),
            Some("exec-a")
        );
    }

    /// Route job-1's home to `executor_id`, holding the repository the job's
    /// own acquisition asks for, as a home acquired there earlier would.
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

    /// The home's machine is gone and no other machine exists yet, so the
    /// batch waits on its home's acquisition. A machine that attaches with
    /// room meanwhile ends that wait: the batch runs there, detached.
    #[tokio::test]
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
        // Waiting on exec-a when exec-b appears.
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

    /// The home's machine is gone and the only other machine is full: the
    /// batch waits on a real placement, and when its home returns first it
    /// rejoins the home under its fence rather than running there detached.
    #[tokio::test]
    async fn a_batch_waiting_away_from_a_gone_home_rejoins_it_when_it_returns_first() {
        use cairn_common::executor_protocol::{
            CellUnavailableReason, ExecutorMessage, ResidencyOperation, ResidencyResult,
        };
        let orch = env().await;
        route_job_home_on(&orch, "exec-a").await;
        let mut full = orch.fleet.attach_reported_machine_for_test("exec-b", &[]);
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        // exec-b is eligible but has no room: it declines every offer.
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
        // The home returns, with room.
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

    #[tokio::test]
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
        // The scripted machine serves project `p`, and the batch names it.
        placement.template.project_id = "p".into();
        placement.template.repository = RepositoryLocator::ColocatedPath {
            project_id: "p".into(),
            repository_id: "repo".into(),
            absolute_path: "/repo".into(),
        };
        placement.template.executor = Some(named("exec-a"));
        placement.template.wait_horizon_unix_ms = u64::MAX;
        let (settlement, batch) = real_placement_batch(&orch).await;
        // What `run_routed_batch` installs before placement, so the grant has
        // a settlement to bind.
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
                        // The home holds whatever repository its acquisition
                        // named, as a machine's would.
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
                            // Re-established while the batch waited.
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
            panic!("placement ended before the second grant: {placed}; granted {granted:?}, frames:\n{}", seen.join("\n"));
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
    /// A cancel that arrives once the runner's object server has seen the
    /// batch's result upload is recorded, not sent: the machine is not told to
    /// stop, nothing durable is invented for a parked call, and the call
    /// resumes once with the batch's own result.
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
    /// Every item reporting finished names the publishing phase before any
    /// upload is seen, an upload then adds its size from the same start, and
    /// a cancel in that phase is recorded rather than sent.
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
    /// A retried attempt runs its commands again: the lost attempt's finished
    /// items and upload do not make the retry's commands uncancellable, a late
    /// report from the lost attempt does not promote it, and a cancel that was
    /// left to the lost attempt's publication cancels the retry.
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
        // Its wait ends without an answer: the attempt is lost.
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
    /// The mixed fleet: a cancel reaches a machine before its upload is seen,
    /// and a machine without the publication fence still uploads and then
    /// answers Cancelled. The upload names the phase while it runs; the verdict
    /// comes from the Cancelled result and names the cancel, never a 403.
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
    /// 4741's case: a batch still queued for admission, cancelled by the
    /// operator, settles as never placed with nothing run, naming the
    /// canceller, and the session and job are untouched.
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
    /// Comment 2's case: the batch's call is gone (it ran on detached). The
    /// cancel settles its row as cancelled and queues one notice for the job;
    /// it resolves no wait and mints no turn, so a live turn is undisturbed.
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
    /// A batch an earlier runner placed has no task here, only the fleet's
    /// request (what cairn/6612 makes common across an orderly restart). The
    /// cancel still reaches it, through the same `Cancel`, and its machine's
    /// report settles it. One with no task, no fleet binding and no durable
    /// record is refused as not live.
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
    /// Abandonment retains the identity of work still running, so a reissue is
    /// refused. Compact cancels that work, but until its cancellation lands the
    /// batch still runs in the residence, so the refusal holds there too and
    /// ends with the batch's settlement.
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
            // A reconstructed call has a new run: provider call IDs are unique
            // within a run even after its previous wait becomes terminal.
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
                // The same provider call held on a later turn is direct
                // evidence of supersession, even if its batch is still live.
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
    /// The only cancel left: a batch that can neither park nor be recorded as
    /// detached (it belongs to no run) is cancelled before it publishes.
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
        // The batch never answers: it is still running when the call gives up.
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
    /// The answer a batch's task hands its call when this runner's stop ends
    /// the batch's wait on its machine.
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

    /// A wait's state and its resolution text.
    async fn wait_by_id(
        db: &cairn_core::internal::storage::LocalDb,
        wait_id: &str,
    ) -> (String, String) {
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

    /// The next runner over `db` boots (reconciliation, then adoption), its
    /// machine attaches listing `request_id` as still held and resends the
    /// result twice. The wait `wait_id` resolves once with the real output,
    /// both resends are acknowledged, and the turn resumes once.
    async fn next_runner_resumes_once(
        db: Arc<cairn_core::internal::storage::LocalDb>,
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

    /// cairn/9392: a call held on its socket under its durable record when
    /// this runner stops. The stop keeps its remote batch running, the call
    /// answers with the suspension marker and leaves its row pending, and the
    /// next runner resumes the turn once with the machine's real result.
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

    /// cairn/9392: a parked call when this runner stops. Its resolver writes
    /// nothing for the stop's answer, so the row stays pending and the next
    /// runner resumes the turn once with the machine's real result.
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

    /// A hold taken for a row whose write never reported back (its future
    /// was dropped, possibly after the row committed) is kept, so a stop
    /// still leaves the batch running rather than cancelling work a
    /// committed row may claim.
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
    /// A client that states no answer bound is an older one whose socket was
    /// sized for grace, so even a batch that declared ten minutes parks at
    /// grace. Stating the bound the declared need implies is what lets the
    /// same batch hold past grace.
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

        // The SDK states that it listens as long as the host takes. That
        // never holds a call past what its batch declared; it moves only the
        // answer deadline, which a call that cannot park waits until.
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
    /// An SDK call has no tool call of its own to park on. Its sender states
    /// that it can wait, so an undeclared batch that outlives grace is waited
    /// for and answers with its result, rather than being cancelled when the
    /// call fails to park.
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
    /// Arming a hold waits on the project store lock, which the issue's
    /// specimens show held for minutes. A batch that answers meanwhile answers
    /// at once, and the arming it overtook writes nothing, even once the lock
    /// frees.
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
    /// A reissue of a batch still held for its turn (its answer was lost on
    /// the way back) is refused before anything is placed; a different batch,
    /// or the same batch once the first has answered, is not.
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
    /// The transport dropping a held call converts its hold to a park in
    /// place, and the batch's result then reaches the resumed turn exactly
    /// once: one tool result and one successor turn.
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
        // The resolver stores the result before it builds the successor turn,
        // so the turn's arrival is awaited; the window after it is only for a
        // duplicate of either to show up.
        eventually(Duration::from_secs(10), || async {
            (successor_turns(&orch).await == 1).then_some(())
        })
        .await
        .expect("the parked call's turn resumes");
        tokio::time::sleep(ms(500)).await;
        assert_eq!(tool_results_for_the_call(&orch).await, 1);
        assert_eq!(successor_turns(&orch).await, 1);
    }

    /// The message `durable_suspend::testing::seed_direct` stores, as the
    /// lookup names it.
    fn escalation() -> cairn_core::messages::delivery::MessageRef {
        cairn_core::messages::delivery::MessageRef {
            from: "cairn://p/prj/1/1/coordinator".into(),
            message_id: "msg-1".into(),
        }
    }

    /// The turn's transcript records its open `run` call `tool-1`, as a nudge
    /// reads a turn in a tool call.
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

    /// A declared-timeout call held past grace on its socket, with a direct
    /// message sent to its job at `steer`, the urgency agents send at by
    /// default: the nudge's outcome, the call's answer, how long it took to
    /// come, and the held row's id.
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

    /// A `run` call open when its turn ends, ended through the real completion
    /// entry once `ready` says the call is where the test wants it: the call's
    /// answer, and every `tool_result` the transcript then holds as
    /// `(raw.reason, text)`, read the moment the turn is released.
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
            // Past grace, where a capped host batch waits out its window.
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

    /// A `run` call held on its socket when its turn ends cleanly detaches:
    /// before the turn is released its call is answered `turn_ended` with the
    /// batch's handle, the batch is not cancelled, and its result reaches the
    /// job as exactly one notice.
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

    /// A host batch of only items capped at the window keeps its call for a
    /// message, but the end of its turn leaves no tool boundary for that
    /// answer to reach: it detaches too, and its result reaches the job as
    /// exactly one notice.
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

    /// A call whose handler is gone from both live registries, which the
    /// provider never answered (a read here), is found from the turn's own
    /// transcript and answered `turn_ended` before the turn is released.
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

    /// Bug sink #865: an escalated message to a turn whose `run` call declared
    /// a timeout. The call is held open on its socket rather than parked, so
    /// only answering it early lets the turn reach the tool boundary that
    /// carries the message. It answers with the batch's handle, its held row
    /// settles as answered so nothing resumes the turn for it, the batch is
    /// not cancelled, and its result reaches the job as exactly one notice.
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

    /// The same with a `commit_msg`: answering the call early hands the
    /// branch hold from the held row to the batch's detached row, which keeps
    /// it until the batch settles, and the commit the batch reports is the
    /// one its row and notice record.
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

    /// `run-1` as a Claude CLI session: its `run` calls reach Cairn with no
    /// tool use id, and only its transcript says which call is the turn's own.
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

    /// A call as a Claude CLI session sends it, held past grace on its socket.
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

    /// The specimen of cairn/8426: a Claude session's `run` call whose batch
    /// is still waiting for a machine, bound for the colocated executor or a
    /// remote one. An escalated message answers the call with the batch's
    /// handle at once; the batch is not cancelled and keeps its place in the
    /// queue, its row reads parked until its placement admits it, and once it
    /// runs and settles its result reaches the job as one notice.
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

    #[tokio::test(flavor = "multi_thread")]
    async fn a_pending_steer_answers_the_next_claude_batch_before_placement() {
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
        // Withhold the executor claim until the callback has answered.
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
        let mut budget = cairn_core::internal::callback::dispatch_types::ReminderBudget::UNBOUNDED;
        let reminders = cairn_core::internal::callback::reminders::deliver_at_tool_boundary(
            &orch,
            "run-1",
            "job-1",
            &mut budget,
        );
        assert_eq!(
            reminders
                .iter()
                .filter(|body| body.contains("stop waiting, the plan changed"))
                .count(),
            1,
            "{reminders:?}"
        );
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
            // Poll registration with both signals possible before the answer
            // owner takes either. There is only one receiver to detach.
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
        // A wake at this urgency with no steered message behind it must not
        // be mistaken for steering, even with other pending rows.
        nudge_job_for_urgency(&orch, "job-1", Delivery::Steer).unwrap();
        assert!(control.steered_by().is_none());
        assert!(!call.is_finished());
        assert!(tx.send(batch_answer("ordinary answer")).is_ok());
        assert_eq!(envelope_text(&call.await.unwrap()), "ordinary answer");
        assert_eq!(run_batch_notices(&orch).await, 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_pending_steer_does_not_take_a_codex_scripts_batch_result() {
        let orch = env().await;
        carried_by_codex(&orch).await;
        cairn_core::internal::runs::durable_suspend::testing::seed_direct(&orch, "steer").await;

        let request = McpCallbackRequest {
            payload: declared_payload(),
            tool_use_id: None,
            ..call_request(json!({}))
        };
        assert!(known_own_call(&orch, &request));
        assert!(!request.is_model_facing());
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

    /// A `cairn.run` from @cairn/sdk nested in a shell item is not a call its
    /// turn issued: nothing in the transcript records it, so an escalation
    /// leaves it to its script and answers nothing early.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_escalation_leaves_a_nested_sdk_call_to_its_script() {
        let orch = env().await;
        as_claude_session(&orch);
        let control = BatchControl::new(false);
        control.prepared_for_steering.notify_one();
        let (_tx, rx) = tokio::sync::oneshot::channel();
        let call = spawn_claude_call(&orch, &control, rx);
        eventually(Duration::from_secs(3), || held_row(&orch)).await;
        // The transcript read retries for a second before it settles on none.
        tokio::time::sleep(Duration::from_millis(1_500)).await;

        assert!({
            let steering = set_aside_open_calls(&orch, "run-1", &SetAside::Message(escalation()));
            steering.is_empty()
        });
        assert!(!call.is_finished(), "the nested call keeps waiting");
        call.abort();
    }

    /// A turn that already parked on a batch still waiting for a machine:
    /// the escalation resumes it, the call's result says the batch has not
    /// started and keeps its place, the batch's new row reads parked until
    /// its own placement admits it, and its settlement reaches the job as a
    /// notice.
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

    /// A host batch with an item allowed past the window (an MCP-tool call)
    /// is set aside like a routed one: its call answers with the handle, its
    /// items are never interrupted (the call has answered, so dropping it
    /// does not abandon them), and its result reaches the job as one notice.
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

    /// A host batch of only items capped at the window (decide, embed, REPL)
    /// keeps its call, and the sender is told which call holds the message,
    /// why, and for how long.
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

    /// An inline wait in the registry ends for a steered message: a `waitFor`
    /// is reported by its label and a task wait by its tasks' addresses, and
    /// one that has closed is not reached.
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

        // A notice cuts short only a duration: a terminal wait and a task
        // wait of the same turn keep waiting.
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
