use super::slot_publication_testing::bind_adoptable_batch;
use cairn_common::executor_protocol::CellOutcome;
use cairn_core::internal::runs::batches::settlement::{
    settle_adopted_result_for_test, settled_envelope, BatchAnswer,
};
use cairn_core::internal::runs::batches::{cancel, detached};
use cairn_core::internal::runs::publication::testing::*;
use cairn_core_base::jj::tests::git_stdout;
use cairn_core_base::storage::RowExt as _;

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
    let emitted = std::sync::Arc::new(cairn_core_base::services::testing::CapturingEmitter::new());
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

        detached::settle_answered_inline(&orch, &orch.db.local, &batch.id, &verdict, &text).await;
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
            let notice = detached::late_notice_sentence(&row, row.late_report.as_ref().unwrap());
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
