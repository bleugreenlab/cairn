use super::budget::CallDeadlines;
use super::provisional::resolve_provisional_for_batch;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::runs::batches::control::{Background, BatchFacts};
use cairn_core::internal::runs::batches::{detached, held, BatchControl, PersistedSettlement};
use cairn_core::internal::runs::publication::testing::*;
use cairn_core::internal::runs::publication::{
    delta_barrier, prepare_slot_publication, SlotPublicationError,
};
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
