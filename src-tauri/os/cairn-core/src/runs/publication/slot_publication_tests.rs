use super::testing::*;
use super::*;
use crate::runs::batches::{cancel, detached, BatchControl};

use cairn_core_base::jj::tests::{git, git_stdout};

use std::sync::Arc;

/// A publication reservation of `branches` in `fx`'s store, as a commit
/// barrier takes it: before, and never while holding, the store guard.
async fn reserve(orch: &Orchestrator, fx: &Straddle, branches: &[&str]) -> BranchReservation {
    orch.reserve_branches(
        fx.store(),
        branches,
        "slot publication test",
        STORE_LOCK_TIMEOUT,
    )
    .await
    .unwrap()
}
/// Prepare `branch` for its live owner and drain its held deltas under the
/// store lock, exactly as a commit barrier does before its own landing.
async fn drain(orch: &Orchestrator, fx: &Straddle, branch: &str) -> Vec<held::Drained> {
    let coordinate = prepare_publication(orch, "project", branch, None, None)
        .await
        .unwrap_or_else(|refusal| panic!("`{branch}` prepares: {refusal}"));
    let reservation = reserve(orch, fx, &[branch]).await;
    let guard = lock(orch, fx).await;
    coordinate
        .prepared
        .revalidate(&coordinate.db, &guard)
        .await
        .expect("nothing moved between preparation and the drain");
    held::drain_held_publications(
        orch,
        &coordinate.prepared,
        &coordinate.db,
        &reservation,
        &guard,
        &coordinate.prepared.head_after,
        crate::orchestrator::BatchAdmission::None,
    )
    .await
    .expect("nothing moved between preparation and the drain")
    .drained
}
/// The store's writer lock, as a commit barrier takes it.
async fn lock(orch: &Orchestrator, fx: &Straddle) -> JjStoreGuard {
    acquire_store_lock(
        orch,
        Some(fx.store()),
        crate::orchestrator::StoreLockClass::Foreground,
        "slot publication test",
        STORE_LOCK_TIMEOUT,
    )
    .await
    .unwrap()
    .expect("the managed store has a lock")
}

/// Advance `main` past the routed base the way a base advance reaches the
/// store: its Git ref moves and the store imports it. Every branch cut
/// from the old base is then behind, so preparing one installs a replay.
/// Returns the new base.
fn advance_base(fx: &Straddle, file: &str) -> String {
    let upstream = side_commit(fx, &fx.base, &[(file, "from main\n")]);
    git(
        &fx.repository,
        &["update-ref", "refs/heads/main", &upstream],
    );
    fx.jj
        .run(
            fx.store(),
            &["git", "import", "--ignore-working-copy"],
            "import the advanced base",
        )
        .unwrap();
    upstream
}
fn is_ancestor(fx: &Straddle, ancestor: &str, descendant: &str) -> bool {
    std::process::Command::new("git")
        .args(["merge-base", "--is-ancestor", ancestor, descendant])
        .current_dir(&fx.repository)
        .status()
        .unwrap()
        .success()
}
/// `fx`'s own delta landed as check output.
fn exact_delta(fx: &Straddle, slot: PreparedSlot) -> OwnDelta<'_> {
    OwnDelta {
        fold: DeltaFold::Exact,
        ..own_delta(fx, &fx.request, &fx.delta, "fix", slot)
    }
}
fn published_paths(patch: &str) -> Vec<String> {
    cairn_core_base::jj::parse_git_diff(patch)
        .into_iter()
        .map(|change| change.path)
        .collect()
}
/// The whole point, through the runner's own publication funnel. A batch
/// routed at one commit publishes onto the commit the bookmark actually
/// holds, the branch ends up carrying both the sibling's work and the
/// batch's, and the patch the agent is shown covers only the batch's own
/// changes rather than crediting it with the sibling's.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_straddled_batch_publishes_onto_the_head_the_branch_moved_to() {
    let Some(fx) = straddle(
        Some(&[("advanced.rs", "after the advance\n")]),
        &[("mine.rs", "the batch's work\n")],
    )
    .await
    else {
        eprintln!("skipping a_straddled_batch_publishes_onto_the_head: jj not resolvable");
        return;
    };
    let orch = orchestrator(&fx).await;

    let publication = publish_visible_slot_delta(
        &orch,
        &fx.target,
        &fx.request,
        &fx.delta,
        "the batch",
        None,
        None,
    )
    .await
    .expect("a straddle over disjoint paths publishes");
    let SlotPublicationOutcome::Published {
        landed,
        export,
        patch,
        integration,
        ..
    } = publication.outcome
    else {
        panic!("expected a publication");
    };
    export.expect("the publication exports its bookmark to the backing checkout");
    assert_eq!(
        git_stdout(&fx.repository, &["rev-parse", "refs/heads/feature"]),
        landed.head,
        "an integrated publication must reach the branch ref, not just the bookmark"
    );

    let note = integration.expect("the straddle is reported to the agent");
    assert_eq!(note.head, fx.head);
    assert!(!note.amend_converted);
    assert_eq!(fx.bookmark(), landed.head);
    assert_eq!(
        git_stdout(&fx.repository, &["rev-parse", &format!("{}^", landed.head)]),
        fx.head,
        "published as a child of the head the bookmark held, not of the routed base"
    );
    assert_eq!(
        published_paths(&patch),
        ["mine.rs"],
        "the patch is taken against the head published onto; against the routed base it \
         would credit this batch with the sibling's file too"
    );
    assert_eq!(fx.blob(&landed.head, "advanced.rs"), "after the advance");
    assert_eq!(fx.blob(&landed.head, "mine.rs"), "the batch's work");
}
/// A commit parented at `parent` carrying `files`, made in a scratch worktree
/// so the colocated checkout is never touched.
fn side_commit(fx: &Straddle, parent: &str, files: &[(&str, &str)]) -> String {
    let worktree = tempfile::tempdir().unwrap();
    let path = worktree.path().join("side");
    git(
        &fx.repository,
        &[
            "worktree",
            "add",
            "-q",
            "--detach",
            &path.to_string_lossy(),
            parent,
        ],
    );
    for (name, content) in files {
        std::fs::write(path.join(name), content).unwrap();
    }
    git(&path, &["add", "-A"]);
    git(&path, &["commit", "-q", "-m", "a sibling lands"]);
    let commit = git_stdout(&path, &["rev-parse", "HEAD"]);
    git(
        &fx.repository,
        &["worktree", "remove", "--force", &path.to_string_lossy()],
    );
    commit
}
/// The compare-and-set behind preparing outside the lock. A batch is
/// prepared and planned against the head it finds, then a sibling lands
/// before the batch reaches the lock. Revalidation under the lock catches
/// the move, the branch is prepared again, and the batch lands on the
/// sibling's commit, never on a head no preparation captured.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_head_that_moves_after_preparation_is_prepared_again_under_the_lock() {
    let Some(fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
        eprintln!("skipping a_head_that_moves_after_preparation: jj not resolvable");
        return;
    };
    let orch = orchestrator(&fx).await;

    let prepared =
        prepare_slot_publication(&orch, &fx.target, &fx.request, &fx.delta, "the batch", None)
            .await
            .expect("the delta prepares");
    assert_eq!(
        prepared
            .coordinate
            .as_ref()
            .map(|coordinate| coordinate.prepared.head_after.as_str())
            .ok(),
        Some(fx.base.as_str()),
        "prepared at the head the bookmark held"
    );
    assert_eq!(
        prepared.plan.as_ref().map(|plan| plan.head.as_str()),
        Some(fx.base.as_str()),
        "planned on the prepared head"
    );

    let sibling = side_commit(&fx, &fx.base, &[("advanced.rs", "after the advance\n")]);
    let moved = cairn_core_base::jj::publish_logical_head_exported(
        &fx.jj,
        fx.store(),
        "feature",
        &fx.base,
        cairn_core_base::jj::ProposedPublication::DeltaCommit(sibling.into()),
        None,
        cairn_vcs::PublicationMode::Child {
            description: "a sibling lands".into(),
        },
    )
    .await
    .unwrap()
    .landed
    .head;

    let (drained, landed) = delta_barrier(
        &orch,
        Some(fx.store()),
        "slot publication test",
        false,
        own_delta(&fx, &fx.request, &fx.delta, "the batch", prepared),
    )
    .await;
    assert!(drained.is_empty(), "{drained:?}");
    let mut publication = landed.expect("the batch still publishes onto the moved head");
    publication.outcome.capture_patch(&fx.repository);
    let SlotPublicationOutcome::Published {
        landed,
        export,
        patch,
        integration,
        ..
    } = publication.outcome
    else {
        panic!("expected a publication");
    };
    export.expect("exported");
    assert_eq!(
        integration.expect("reported as integrated").head,
        moved,
        "integrated onto the head found under the lock, not the stale plan's"
    );
    assert_eq!(
        git_stdout(&fx.repository, &["rev-parse", &format!("{}^", landed.head)]),
        moved
    );
    assert_eq!(fx.bookmark(), landed.head);
    assert_eq!(fx.blob(&landed.head, "advanced.rs"), "after the advance");
    assert_eq!(fx.blob(&landed.head, "mine.rs"), "the batch's work");
    assert_eq!(published_paths(&patch), ["mine.rs"]);
}
/// Cancelling a commit barrier mid-publication cannot release its store
/// guard early. With the publication held between its land and export
/// legs, the caller is aborted from this task: no second writer gets the
/// guard until the publication finishes, a preparation queued meanwhile
/// captures the head it published, and the store has one operation head.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(jj)]
async fn a_cancelled_publication_keeps_the_store_guard_until_it_finishes() {
    let Some(fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
        eprintln!("skipping a_cancelled_publication_keeps_the_store_guard: jj not resolvable");
        return;
    };
    let fx = Arc::new(fx);
    let orch = orchestrator(&fx).await;
    let pause = cairn_core_base::jj::testing::pause_publication_after_landing(fx.store());
    let caller = cairn_common::task::spawn({
        let (orch, fx) = (orch.clone(), fx.clone());
        async move {
            publish_visible_slot_delta(
                &orch,
                &fx.target,
                &fx.request,
                &fx.delta,
                "the batch",
                None,
                None,
            )
            .await
            .map(|_| ())
            .map_err(|_| ())
        }
    });
    assert!(
        cairn_core_base::jj::in_place_blocking(
            || pause.wait_until_paused(std::time::Duration::from_secs(60))
        ),
        "the publication reached the pause between its legs"
    );
    caller.abort();

    let contender = orch
        .acquire_jj_store_lock_with_timeout(
            fx.store(),
            crate::orchestrator::StoreLockClass::Foreground,
            "contending writer",
            Some(std::time::Duration::from_millis(500)),
        )
        .await;
    assert!(
        contender.is_err(),
        "a second writer took the store guard while the cancelled publication was writing"
    );
    assert!(
        !caller.is_finished(),
        "the abort cannot end the publishing poll"
    );
    let queued = cairn_common::task::spawn({
        let orch = orch.clone();
        async move {
            prepare_publication(&orch, "project", "feature", None, None)
                .await
                .map(|coordinate| coordinate.prepared.head_after)
                .map_err(|refusal| refusal.to_string())
        }
    });

    pause.release();
    let _ = caller.await;
    let published = fx.bookmark();
    assert_ne!(published, fx.base, "the batch landed");
    assert_eq!(
        git_stdout(&fx.repository, &["rev-parse", "refs/heads/feature"]),
        published,
        "the export leg finished before the guard was released"
    );
    assert_eq!(
        queued.await.unwrap().expect("the queued preparation runs"),
        published,
        "the queued preparation captures the published head"
    );
    assert!(
        matches!(
            cairn_vcs::settled_operation(fx.store()),
            Ok(cairn_vcs::SettledOperation::Single(_))
        ),
        "one operation head"
    );
    drop(lock(&orch, &fx).await);
}
/// The incident's shape through Cairn's own paths: a run resolving its
/// branch while the commit barrier lands and exports onto it, which
/// publishes several jj operations back to back. Every resolution answers,
/// with the head before or the head after, and the first one after the
/// barrier returns names the commit it just landed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial(jj)]
async fn a_run_resolving_its_branch_beside_a_publication_is_never_refused() {
    let Some(fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
        eprintln!("skipping a_run_resolving_its_branch_beside_a_publication: jj not resolvable");
        return;
    };
    let fx = Arc::new(fx);
    let orch = orchestrator(&fx).await;
    let resolve = || crate::runs::branch::resolve_current_for_run(&orch, "run-feature");
    let before = resolve()
        .await
        .expect("the run's branch resolves")
        .commit_id;
    assert_eq!(before, fx.bookmark());

    let publisher = cairn_common::task::spawn({
        let (orch, fx) = (orch.clone(), fx.clone());
        async move {
            publish_visible_slot_delta(
                &orch,
                &fx.target,
                &fx.request,
                &fx.delta,
                "the batch",
                None,
                None,
            )
            .await
            .is_ok()
        }
    });
    let mut seen = std::collections::BTreeSet::new();
    let mut reads = 0;
    while !publisher.is_finished() {
        let resolved = resolve()
            .await
            .unwrap_or_else(|error| panic!("read {reads} beside the publication: {error}"));
        seen.insert(resolved.commit_id);
        reads += 1;
    }
    assert!(publisher.await.unwrap(), "the batch published");
    let published = fx.bookmark();
    assert_ne!(published, before, "the batch landed");
    assert_eq!(
        resolve()
            .await
            .expect("resolves after the barrier")
            .commit_id,
        published,
        "the run resolves the head the barrier just landed"
    );
    seen.remove(&before);
    seen.remove(&published);
    assert!(seen.is_empty(), "no third head was ever served: {seen:?}");
}
/// A landing is only as good as the reservation it runs under. One whose
/// reservation does not cover its branch is held, its sealed commit kept
/// under its ref, and the branch is never published.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_landing_without_a_covering_reservation_is_held_not_published() {
    let Some(fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
        eprintln!("skipping a_landing_without_a_covering_reservation: jj not resolvable");
        return;
    };
    let orch = orchestrator(&fx).await;
    let prepared =
        prepare_slot_publication(&orch, &fx.target, &fx.request, &fx.delta, "the batch", None)
            .await
            .unwrap();
    let coordinate = prepared
        .coordinate
        .as_ref()
        .expect("the owned branch prepares");
    let expected_head = coordinate.prepared.head_after.clone();
    let reservation = reserve(&orch, &fx, &["unrelated"]).await;
    let guard = lock(&orch, &fx).await;
    coordinate
        .prepared
        .revalidate(&coordinate.db, &guard)
        .await
        .expect("nothing moved since preparation");
    let landed = land_prepared_slot_delta(
        &orch,
        &fx.target,
        &fx.request,
        &fx.delta,
        "the batch",
        None,
        &reservation,
        &guard,
        &expected_head,
        prepared,
    )
    .await;
    drop(guard);

    let held = match landed {
        Err(SlotPublicationError::Held { held, .. }) => *held,
        other => panic!("an unreserved landing is held, got {other:?}"),
    };
    assert_eq!(
        git_stdout(
            &fx.repository,
            &["rev-parse", &held.reference.clone().expect("ref-protected")]
        ),
        fx.delta.delta_commit
    );
    assert_eq!(held_status(&orch, "attempt-3231").await, ("held".into(), 1));
    assert_eq!(fx.bookmark(), fx.base, "the branch was never published");
}
/// A cancel that arrives once the result upload is observed is not sent:
/// the object grant and the branch hold stay, and the sealed delta
/// publishes and settles with its commit, its reason naming the cancel.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_cancel_after_the_upload_is_observed_leaves_the_publication_to_stand() {
    let Some(fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
        eprintln!("skipping a_cancel_after_the_upload_is_observed: jj not resolvable");
        return;
    };
    let orch = orchestrator(&fx).await;
    let control = BatchControl::with_request_id(&fx.request.request_id, true);
    let _live = detached::LiveBatch::claim(&control);
    detached::insert(
        &orch.db.local,
        &detached::DetachedBatch {
            request_id: fx.request.request_id.clone(),
            job_id: FEATURE_JOB.into(),
            run_id: "run-feature".into(),
            label: Some("the batch".into()),
            identity: None,
            commits: true,
            holds_branch: true,
            state: detached::DetachedState::Running,
            verdict: None,
            output: None,
            commit_id: None,
            reason: "its carrier cannot suspend".into(),
            lost_evidence: None,
            created_ms: chrono::Utc::now().timestamp_millis(),
            settled_ms: None,
            notified_ms: None,
            settlement: None,
            waiting_on: None,
            late_report: None,
            published_ms: None,
            number: None,
            owner_home: None,
        },
    )
    .await
    .unwrap();
    orch.object_plane
        .authorize_request(&fx.request, "publishing-machine", 1);
    let coordinate = cairn_common::executor_protocol::ObjectTransferCoordinate {
        repository: fx.request.repository.identity(),
        request_id: fx.request.request_id.clone(),
        attempt_id: fx.request.attempt_id.clone(),
        executor_id: "publishing-machine".into(),
        connection_generation: 1,
    };
    orch.fleet.observe_result_upload(
        &fx.request.request_id,
        &fx.request.attempt_id,
        Some(12_000_000),
    );
    let report = cancel::cancel_batch(
        &orch,
        &orch.db.local,
        &fx.request.request_id,
        "operator",
        std::time::Duration::ZERO,
    )
    .await;
    assert_eq!(report, cancel::CancelReport::AlreadySettling);
    assert!(orch
        .object_plane
        .authorizes(&coordinate, &fx.request.base_commit));
    assert!(
        crate::orchestrator::base_advance::inflight_run_batch_on_branch(
            &orch.db.local,
            FEATURE_JOB,
            "feature",
        )
        .await
        .unwrap()
        .is_some()
    );

    let publication = publish_visible_slot_delta(
        &orch,
        &fx.target,
        &fx.request,
        &fx.delta,
        "the batch",
        None,
        None,
    )
    .await
    .expect("an unmoved bookmark publishes");
    let SlotPublicationOutcome::Published {
        landed,
        export,
        patch,
        integration,
        ..
    } = publication.outcome
    else {
        panic!("expected a publication");
    };

    export.expect("the publication exports its bookmark to the backing checkout");
    assert!(integration.is_none());
    assert_eq!(
        git_stdout(&fx.repository, &["rev-parse", &format!("{}^", landed.head)]),
        fx.base
    );
    assert_eq!(published_paths(&patch), ["mine.rs"]);
    detached::settle_answered_inline(
        &orch,
        &orch.db.local,
        &fx.request.request_id,
        "succeeded",
        &format!("✓ Committed changes ({})", landed.head),
    )
    .await;
    let row = detached::load(&orch.db.local, &fx.request.request_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.commit_id.as_deref(), Some(landed.head.as_str()));
    assert!(row
        .reason
        .contains("cancel arrived after its commands finished; left to publish"));
    assert!(
        crate::orchestrator::base_advance::inflight_run_batch_on_branch(
            &orch.db.local,
            FEATURE_JOB,
            "feature",
        )
        .await
        .unwrap()
        .is_none()
    );
}
/// `commit_msg: "^"` rewrites the commit the bookmark holds, which after a
/// move is not the one this batch built on. It becomes a child of the moved
/// head keeping that head's description, so a sibling's landed commit is
/// never edited out from under it.
#[tokio::test]
#[serial_test::serial(jj)]
async fn an_amend_that_straddles_becomes_a_child_of_the_moved_head() {
    let Some(fx) = straddle(
        Some(&[("advanced.rs", "after the advance\n")]),
        &[("mine.rs", "the batch's work\n")],
    )
    .await
    else {
        eprintln!("skipping an_amend_that_straddles: jj not resolvable");
        return;
    };
    let orch = orchestrator(&fx).await;

    let publication =
        publish_visible_slot_delta(&orch, &fx.target, &fx.request, &fx.delta, "^", None, None)
            .await
            .expect("a straddled amend still publishes");
    let SlotPublicationOutcome::Published {
        landed,
        integration,
        ..
    } = publication.outcome
    else {
        panic!("expected a publication");
    };

    assert!(integration.expect("reported").amend_converted);
    assert_eq!(
        git_stdout(&fx.repository, &["rev-parse", &format!("{}^", landed.head)]),
        fx.head,
        "the sibling's commit is still on the branch rather than rewritten"
    );
    assert_eq!(
        fx.description(&landed.head),
        "a sibling lands",
        "the converted amend keeps the head's own description"
    );
}
/// Stage `fx`'s delta as a managed upload the way an executor's object
/// channel does, and hang the resulting receipt on the delta. Returns the
/// receipt so a test can check whether the runner finalized it.
fn stage_managed_upload(
    orch: &Orchestrator,
    fx: &mut Straddle,
    staging: &std::path::Path,
) -> cairn_common::executor_protocol::DeltaUploadReceipt {
    let request = fx.request.clone();
    let receipt = stage_upload(orch, fx, &request, "executor", 1, staging);
    fx.delta.upload_receipt = Some(receipt.clone());
    receipt
}
#[tokio::test]
#[serial_test::serial(jj)]
async fn managed_delta_cleanup_survives_executor_link_rotation() {
    let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
        eprintln!("skipping managed_delta_cleanup: jj not resolvable");
        return;
    };
    let orch = orchestrator(&fx).await;
    let staging = tempfile::tempdir().unwrap();
    let receipt = stage_managed_upload(&orch, &mut fx, staging.path());
    let staged_path = orch.object_plane.staged_delta(&receipt).unwrap().path;
    orch.object_plane.issue_credential(
        &receipt.coordinate.executor_id,
        "device",
        "runner",
        receipt.coordinate.connection_generation + 1,
        chrono::Utc::now().timestamp_millis() as u64,
    );
    assert!(orch.object_plane.staged_delta(&receipt).is_none());
    assert!(
        staged_path.exists(),
        "rotation does not delete staged bytes"
    );
    finalize_delta_receipt(&orch, &fx.delta).unwrap();
    assert!(orch.object_plane.staged_delta(&receipt).is_none());
    assert!(!staged_path.exists());
}
/// A superseded check upload is fully handled even when the newer head
/// already carries its content: discard it and finalize its receipt.
#[tokio::test]
#[serial_test::serial(jj)]
async fn an_already_landed_managed_delta_still_finalizes_its_upload() {
    let Some(mut fx) = straddle(
        Some(&[("mine.rs", "the same content\n")]),
        &[("mine.rs", "the same content\n")],
    )
    .await
    else {
        eprintln!("skipping an_already_landed_managed_delta: jj not resolvable");
        return;
    };
    let orch = orchestrator(&fx).await;
    let staging = tempfile::tempdir().unwrap();
    let receipt = stage_managed_upload(&orch, &mut fx, staging.path());
    let staged_path = orch.object_plane.staged_delta(&receipt).unwrap().path;
    assert!(staged_path.exists());

    let published = publish_and_seal_slot_delta_within(
        &orch,
        fx.store(),
        &fx.request,
        &fx.delta,
        "feature",
        "fix: apply write-check changes",
        None,
        None,
    )
    .await
    .expect("an already-landed managed delta is a success, not a failure");

    assert!(
        published.is_none(),
        "a newer head supersedes the check output"
    );
    assert_eq!(
        fx.bookmark(),
        fx.head,
        "no empty commit was placed on the branch"
    );
    assert!(
        orch.object_plane.staged_delta(&receipt).is_none(),
        "the upload was installed and fully handled, so its receipt must not be left staged"
    );
    assert!(!staged_path.exists());
}
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_durable_check_fold_recovers_its_publication_before_supersession() {
    let fx = straddle(None, &[("mine.rs", "formatted\n")])
        .await
        .expect("jj is required for durable check publication");
    let orch = orchestrator(&fx).await;
    orch.db.local.execute(
        "INSERT INTO merge_requests
         (id, job_id, project_id, title, source_branch, target_branch, status, is_local, opened_at, updated_at)
         VALUES ('mr-recovery', ?1, 'project', 'Recovery', 'feature', 'main', 'open', 1, 1, 1)",
        (FEATURE_JOB.to_string(),),
    ).await.unwrap();
    let since = chrono::Utc::now().timestamp_millis();
    let first = publish_and_seal_slot_delta_replayable(
        &orch,
        fx.store(),
        &fx.request,
        &fx.delta,
        "feature",
        "fix",
        None,
        since,
        &Default::default(),
    )
    .await
    .unwrap()
    .expect("the first fold lands");
    assert_ne!(first.commit, fx.base);
    assert_eq!(fx.bookmark(), first.commit);

    let removal = side_commit(&fx, &first.commit, &[("mine.rs", "")]);
    let moved = cairn_core_base::jj::publish_logical_head_exported(
        &fx.jj,
        fx.store(),
        "feature",
        &first.commit,
        cairn_core_base::jj::ProposedPublication::DeltaCommit(removal.into()),
        None,
        cairn_vcs::PublicationMode::Child {
            description: "remove formatted line".into(),
        },
    )
    .await
    .unwrap()
    .landed
    .head;

    // Recovery identifies this request's earlier fold without restoring
    // content a later commit removed.
    // A restarted caller has no checkpoint, only the same durable request
    // and delta.
    let replay = publish_and_seal_slot_delta_replayable(
        &orch,
        fx.store(),
        &fx.request,
        &fx.delta,
        "feature",
        "fix",
        None,
        since,
        &Default::default(),
    )
    .await
    .unwrap()
    .expect("the keyed fold is recovered, not superseded");
    assert_eq!(replay.commit, first.commit);
    assert_eq!(replay.patch, first.patch);
    assert_eq!(replay.paths, first.paths);
    assert!(replay.landed_on_tested_base);
    assert_eq!(fx.bookmark(), moved);
    assert_eq!(
        orch.db
            .local
            .query_opt_text(
                "SELECT head_sha FROM merge_requests WHERE id = 'mr-recovery'",
                (),
            )
            .await
            .unwrap()
            .as_deref(),
        Some(moved.as_str()),
        "recovery projects the current bookmark, not the older keyed commit"
    );
    assert_eq!(fx.blob(&moved, "mine.rs"), "");
    assert_eq!(
        git_stdout(
            &fx.repository,
            &["rev-parse", &format!("{}^", replay.commit)]
        ),
        fx.base,
        "recovery adds no second fold"
    );

    // An unrelated request cannot adopt an equivalent publication key.
    let mut unrelated = fx.request.clone();
    unrelated.request_id.push_str("-unrelated");
    assert!(publish_and_seal_slot_delta_replayable(
        &orch,
        fx.store(),
        &unrelated,
        &fx.delta,
        "feature",
        "fix",
        None,
        since,
        &Default::default(),
    )
    .await
    .unwrap()
    .is_none());
    assert_eq!(fx.bookmark(), moved);
    assert_eq!(fx.blob(&moved, "mine.rs"), "");
    assert_eq!(
        git_stdout(&fx.repository, &["rev-parse", "refs/heads/feature"]),
        moved,
        "neither keyed recovery nor a stale unrelated fold moves the branch"
    );
}
/// A fold told to withhold a path lands the rest of the fix without it,
/// and a fix of nothing but withheld paths lands nothing at all.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_check_fold_withholds_the_paths_it_is_told_to() {
    let withheld: std::collections::BTreeSet<String> = ["mine.rs".to_string()].into();
    let since = chrono::Utc::now().timestamp_millis();

    let fx = straddle(
        None,
        &[("mine.rs", "regenerated\n"), ("advanced.rs", "formatted\n")],
    )
    .await
    .expect("jj is required for durable check publication");
    let orch = orchestrator(&fx).await;
    let published = publish_and_seal_slot_delta_replayable(
        &orch,
        fx.store(),
        &fx.request,
        &fx.delta,
        "feature",
        "fix",
        None,
        since,
        &withheld,
    )
    .await
    .unwrap()
    .expect("the rest of the fix lands");
    assert_eq!(published.withheld, vec!["mine.rs".to_string()]);
    assert_eq!(published.paths, vec!["advanced.rs".to_string()]);
    assert_eq!(fx.bookmark(), published.commit);
    assert_eq!(fx.blob(&published.commit, "mine.rs"), "base");
    assert_eq!(fx.blob(&published.commit, "advanced.rs"), "formatted");
    assert!(published.landed_on_tested_base);

    let fx = straddle(None, &[("mine.rs", "regenerated\n")])
        .await
        .expect("jj is required for durable check publication");
    let orch = orchestrator(&fx).await;
    let before = fx.bookmark();
    let published = publish_and_seal_slot_delta_replayable(
        &orch,
        fx.store(),
        &fx.request,
        &fx.delta,
        "feature",
        "fix",
        None,
        since,
        &withheld,
    )
    .await
    .unwrap()
    .expect("a fully withheld fix is an answer, not a supersession");
    assert_eq!(published.withheld, vec!["mine.rs".to_string()]);
    assert!(published.paths.is_empty());
    assert_eq!(published.commit, fx.delta.base_commit);
    assert_eq!(fx.bookmark(), before, "nothing landed");
}
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_check_fold_prepared_before_a_removal_is_withdrawn_at_landing() {
    let fx = straddle(None, &[("mine.rs", "base\nformatted\n")])
        .await
        .expect("jj is required for the check-fold regression");
    let orch = orchestrator(&fx).await;
    let prepared = prepare_slot_publication(&orch, &fx.target, &fx.request, &fx.delta, "fix", None)
        .await
        .unwrap();
    assert_eq!(prepared.plan.as_ref().unwrap().head, fx.base);
    let sibling = side_commit(&fx, &fx.base, &[("mine.rs", "")]);
    let moved = cairn_core_base::jj::publish_logical_head_exported(
        &fx.jj,
        fx.store(),
        "feature",
        &fx.base,
        cairn_core_base::jj::ProposedPublication::DeltaCommit(sibling.into()),
        None,
        cairn_vcs::PublicationMode::Child {
            description: "remove line".into(),
        },
    )
    .await
    .unwrap()
    .landed
    .head;
    let (_, outcome) = delta_barrier(
        &orch,
        Some(fx.store()),
        "check-fold regression",
        false,
        exact_delta(&fx, prepared),
    )
    .await;
    assert!(
        matches!(outcome, Err(SlotPublicationError::Superseded)),
        "{outcome:?}"
    );
    assert_eq!(fx.bookmark(), moved);
    assert_eq!(fx.blob(&moved, "mine.rs"), "");
}
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_check_fold_prepared_before_base_replay_preserves_the_new_base() {
    let mut fx = straddle(None, &[("mine.rs", "formatted\n")])
        .await
        .expect("jj is required for the check-fold regression");
    let orch = orchestrator(&fx).await;
    let original_base = fx.base.clone();
    let source = side_commit(&fx, &original_base, &[("mine.rs", "unformatted\n")]);
    // A bookmark target must be indexed by jj, not merely present in Git.
    git(
        &fx.repository,
        &["update-ref", "refs/heads/source", &source],
    );
    fx.jj
        .run(
            fx.store(),
            &["git", "import", "--ignore-working-copy"],
            "import source",
        )
        .unwrap();
    cairn_vcs::repoint_bookmark_if_unchanged(
        fx.store(),
        "feature",
        std::slice::from_ref(&original_base),
        &source,
        "land source",
    )
    .unwrap();
    fx.jj
        .run(
            fx.store(),
            &["git", "export", "--ignore-working-copy"],
            "export source",
        )
        .unwrap();
    fx.base = source.clone();
    fx.head = source.clone();
    fx.request.base_commit = source.clone();
    fx.delta.base_commit = source.clone();
    fx.delta.delta_commit = side_commit(&fx, &source, &[("mine.rs", "formatted\n")]);
    let prepared = prepare_slot_publication(&orch, &fx.target, &fx.request, &fx.delta, "fix", None)
        .await
        .unwrap();

    // Replay the source change onto a newer main, rather than adding a
    // sibling child to its old head. The old source is not an ancestor.
    let new_main = side_commit(
        &fx,
        &original_base,
        &[("advanced.rs", "new base dependency\n")],
    );
    let replayed = side_commit(&fx, &new_main, &[("mine.rs", "unformatted\n")]);
    git(
        &fx.repository,
        &["update-ref", "refs/heads/replayed", &replayed],
    );
    fx.jj
        .run(
            fx.store(),
            &["git", "import", "--ignore-working-copy"],
            "import replay",
        )
        .unwrap();
    cairn_vcs::repoint_bookmark_if_unchanged(
        fx.store(),
        "feature",
        std::slice::from_ref(&source),
        &replayed,
        "replay onto main",
    )
    .unwrap();
    fx.jj
        .run(
            fx.store(),
            &["git", "export", "--ignore-working-copy"],
            "export replay",
        )
        .unwrap();
    assert!(!git_is_ancestor(&fx.repository, &source, &replayed));

    let (_, outcome) = delta_barrier(
        &orch,
        Some(fx.store()),
        "check-fold replay regression",
        false,
        exact_delta(&fx, prepared),
    )
    .await;
    assert!(
        matches!(outcome, Err(SlotPublicationError::Superseded)),
        "{outcome:?}"
    );
    assert_eq!(fx.bookmark(), replayed);
    assert_eq!(fx.blob(&replayed, "advanced.rs"), "new base dependency");
    assert_eq!(fx.blob(&replayed, "mine.rs"), "unformatted");
    assert_eq!(
        git_stdout(&fx.repository, &["rev-parse", "refs/heads/feature"]),
        replayed
    );
}
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_check_fold_rejects_an_unpublished_carried_parent() {
    let fx = straddle(None, &[("mine.rs", "unpublished\n")])
        .await
        .expect("jj is required for the check-fold regression");
    let orch = orchestrator(&fx).await;
    let (request, delta) = absorbing_delta(&fx, &[("mine.rs", "formatted\n")]);
    assert_eq!(request.base_commit, fx.head);
    assert_eq!(delta.base_commit, fx.head);
    let published = publish_and_seal_slot_delta_within(
        &orch,
        fx.store(),
        &request,
        &delta,
        "feature",
        "fix",
        None,
        None,
    )
    .await
    .unwrap();
    assert!(published.is_none());
    assert_eq!(fx.bookmark(), fx.head);
    assert_eq!(fx.blob(&fx.head, "mine.rs"), "base");
}
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_failed_check_publication_cannot_be_replayed_after_a_removal() {
    let fx = straddle(None, &[("mine.rs", "base\nformatted\n")])
        .await
        .expect("jj is required for the check-fold regression");
    let orch = orchestrator(&fx).await;
    // Simulate a transient fence-read failure after input validation.
    orch.db
        .local
        .write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "ALTER TABLE jj_branch_recoveries RENAME TO unavailable_recoveries",
                    (),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    publish_and_seal_slot_delta_within(
        &orch,
        fx.store(),
        &fx.request,
        &fx.delta,
        "feature",
        "fix",
        None,
        None,
    )
    .await
    .unwrap_err();
    orch.db
        .local
        .write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "ALTER TABLE unavailable_recoveries RENAME TO jj_branch_recoveries",
                    (),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    assert!(held::held_rows(&orch.db.local, "project", "feature")
        .await
        .unwrap()
        .is_empty());
    assert!(!ref_exists(&fx, "refs/cairn/stranded/attempt-3231"));

    let sibling = side_commit(&fx, &fx.base, &[("mine.rs", "")]);
    let moved = cairn_core_base::jj::publish_logical_head_exported(
        &fx.jj,
        fx.store(),
        "feature",
        &fx.base,
        cairn_core_base::jj::ProposedPublication::DeltaCommit(sibling.into()),
        None,
        cairn_vcs::PublicationMode::Child {
            description: "remove line".into(),
        },
    )
    .await
    .unwrap()
    .landed
    .head;
    assert!(held::held_rows(&orch.db.local, "project", "feature")
        .await
        .unwrap()
        .is_empty());
    assert_eq!(fx.bookmark(), moved);
    assert_eq!(fx.blob(&moved, "mine.rs"), "");
}
/// The one publication failure that leaves real work behind. Divergent edits
/// to one file cannot be merged, so nothing is published, the sealed delta is
/// kept alive under a durable ref, and the agent is told what collided and
/// how to replay it.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_straddle_that_cannot_merge_strands_the_delta_and_says_so() {
    let Some(fx) = straddle(
        Some(&[("mine.rs", "the sibling's version\n")]),
        &[("mine.rs", "the batch's version\n")],
    )
    .await
    else {
        eprintln!("skipping a_straddle_that_cannot_merge: jj not resolvable");
        return;
    };
    let orch = orchestrator(&fx).await;

    let error = publish_visible_slot_delta(
        &orch,
        &fx.target,
        &fx.request,
        &fx.delta,
        "the batch",
        None,
        None,
    )
    .await
    .expect_err("divergent edits to one file cannot be merged silently");
    let SlotPublicationError::Straddled(text) = error else {
        panic!("a straddle conflict is not an ordinary publication failure");
    };

    assert!(text.contains("mine.rs"), "{text}");
    assert_eq!(
        git_stdout(
            &fx.repository,
            &["rev-parse", "refs/cairn/stranded/attempt-3231"]
        ),
        fx.delta.delta_commit,
        "the sealed delta is kept alive so the route back stays open"
    );
    assert_eq!(
        fx.bookmark(),
        fx.head,
        "the bookmark stayed exactly where the sibling put it"
    );
}
fn create_bookmark(fx: &Straddle, name: &str, at: &str) {
    fx.jj
        .run(
            fx.store(),
            &[
                "bookmark",
                "create",
                name,
                "-r",
                at,
                "--ignore-working-copy",
            ],
            "create a bookmark",
        )
        .unwrap();
}
fn bookmark_at(fx: &Straddle, name: &str) -> String {
    fx.jj
        .run(
            fx.store(),
            &[
                "log",
                "-r",
                name,
                "--no-graph",
                "-T",
                "commit_id",
                "--ignore-working-copy",
            ],
            "read a bookmark",
        )
        .unwrap()
}
fn ref_exists(fx: &Straddle, reference: &str) -> bool {
    std::process::Command::new("git")
        .args(["rev-parse", "--verify", "--quiet", reference])
        .current_dir(&fx.repository)
        .status()
        .unwrap()
        .success()
}
async fn held_status(orch: &Orchestrator, attempt_id: &str) -> (String, i64) {
    orch.db
        .local
        .query_opt(
            "SELECT status, attempts FROM held_publications WHERE attempt_id = ?1",
            (attempt_id.to_string(),),
            |row| Ok((row.text(0)?, row.i64(1)?)),
        )
        .await
        .unwrap()
        .expect("the hold was recorded")
}
/// Republication lands the held commit exactly as it was sealed, under the
/// batch's own message, and retires both the row and the ref.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_drain_lands_a_held_delta_once_the_branch_can_take_it() {
    let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
        eprintln!("skipping a_drain_lands_a_held_delta: jj not resolvable");
        return;
    };
    let orch = orchestrator(&fx).await;
    let held = hold(&orch, &mut fx, "later").await;
    create_bookmark(&fx, "later", &fx.base);

    let drained = drain(&orch, &fx, "later").await;

    assert!(held::any_landed(&drained), "{drained:?}");
    let landed = bookmark_at(&fx, "later");
    assert_eq!(
        git_stdout(
            &fx.repository,
            &["rev-parse", &format!("{landed}^{{tree}}")]
        ),
        git_stdout(
            &fx.repository,
            &["rev-parse", &format!("{}^{{tree}}", fx.delta.delta_commit)]
        ),
    );
    assert_eq!(
        git_stdout(&fx.repository, &["rev-parse", &format!("{landed}^")]),
        fx.base
    );
    assert_eq!(fx.description(&landed), "the batch");
    assert_eq!(
        held_status(&orch, "attempt-3231").await.0,
        "unpublished",
        "a landing owes its push until it is settled"
    );
    held::settle_drained(&orch, drained, crate::orchestrator::BatchAdmission::None).await;
    assert_eq!(
        held_status(&orch, "attempt-3231").await.0,
        "landed",
        "with no remote to push to, nothing is owed"
    );
    assert!(!ref_exists(&fx, &held.reference.unwrap()));
    assert!(
        drain(&orch, &fx, "later").await.is_empty(),
        "a landed delta is not drained twice"
    );
}
/// cairn/5536: exactly once must survive landing on a moved base. The
/// first runner process lands the batch on a head that moved under it, so
/// the landed commit is an integration whose id nobody recorded, and then
/// dies before saying it landed. The next process's re-drive asks the
/// store's operation log for a landing under the batch's key before it
/// lands anything: it finds that one, lands no second commit, and reports
/// the commit that did land.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_redriven_landing_on_a_moved_base_finds_the_first_and_lands_nothing() {
    let Some(fx) = straddle(
        Some(&[("advanced.rs", "after the advance\n")]),
        &[("mine.rs", "the batch's work\n")],
    )
    .await
    else {
        eprintln!("skipping a_redriven_landing_on_a_moved_base: jj not resolvable");
        return;
    };
    let orch = orchestrator(&fx).await;
    let started = chrono::Utc::now().timestamp_millis() - 60_000;

    let SlotPublicationOutcome::Published { landed, .. } = publish_visible_slot_delta(
        &orch,
        &fx.target,
        &fx.request,
        &fx.delta,
        "the batch",
        None,
        None,
    )
    .await
    .expect("the first landing publishes")
    .outcome
    else {
        panic!("expected a publication");
    };
    assert_ne!(
        landed.head, fx.delta.delta_commit,
        "landed as an integration onto the moved head, under a commit id the delta does not name"
    );
    assert_ne!(landed.head, fx.head);

    let mut prepared =
        prepare_slot_publication(&orch, &fx.target, &fx.request, &fx.delta, "the batch", None)
            .await
            .expect("the delta prepares again");
    prepared.prior_since_ms = Some(started);
    let expected_head = prepared
        .coordinate
        .as_ref()
        .expect("the owned branch prepares")
        .prepared
        .head_after
        .clone();
    let reservation = reserve(&orch, &fx, &["feature"]).await;
    let guard = lock(&orch, &fx).await;
    let again = land_prepared_slot_delta(
        &orch,
        &fx.target,
        &fx.request,
        &fx.delta,
        "the batch",
        None,
        &reservation,
        &guard,
        &expected_head,
        prepared,
    )
    .await
    .expect("the re-drive settles")
    .outcome;
    drop(guard);
    match again {
        SlotPublicationOutcome::PublishedEarlier { head, export } => {
            assert_eq!(head, landed.head);
            export.expect("the branch ref is exported again");
        }
        other => panic!("expected the earlier landing to be found, got {other:?}"),
    }
    assert_eq!(
        bookmark_at(&fx, "feature"),
        landed.head,
        "no second commit landed"
    );
}
/// A carried commit the runner never received (it never reached the store,
/// so nothing holds it) is published together with the batch built on it,
/// rather than lost or waited on forever.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_carried_commit_nothing_holds_is_published_with_the_batch_built_on_it() {
    let Some(fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
        eprintln!("skipping a_carried_commit_nothing_holds: jj not resolvable");
        return;
    };
    let orch = orchestrator(&fx).await;
    let (next_request, next_delta) = absorbing_delta(&fx, &[("other.rs", "next\n")]);

    let SlotPublicationOutcome::Published { landed, .. } = publish_visible_slot_delta(
        &orch,
        &fx.target,
        &next_request,
        &next_delta,
        "the next batch",
        None,
        None,
    )
    .await
    .expect("publishes")
    .outcome
    else {
        panic!("expected a publication");
    };

    assert_eq!(
        git_stdout(&fx.repository, &["rev-parse", &format!("{}^", landed.head)]),
        fx.base,
        "re-rooted onto the branch rather than proposed with a parent it never held"
    );
    assert_eq!(fx.blob(&landed.head, "mine.rs"), "the batch's work");
    assert_eq!(fx.blob(&landed.head, "other.rs"), "next");
}
/// A drain that lands a held commit and is then interrupted before its push
/// (a runner stopping, or a merge arriving while the push is in flight)
/// leaves the gate shut: the row is already blocking when the store lock
/// is released, so the next barrier owes the push before any merge.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_drain_interrupted_before_its_push_still_blocks_the_merge() {
    let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
        eprintln!("skipping a_drain_interrupted_before_its_push: jj not resolvable");
        return;
    };
    let orch = orchestrator(&fx).await;
    hold(&orch, &mut fx, "later").await;
    create_bookmark(&fx, "later", &fx.base);
    let unreachable = fx.repository.join("no-such-origin.git");
    git(
        &fx.repository,
        &["remote", "add", "origin", &unreachable.to_string_lossy()],
    );

    // Landed under the lock, and never settled.
    let drained = drain(&orch, &fx, "later").await;
    assert!(held::any_landed(&drained), "{drained:?}");
    drop(drained);
    assert_eq!(held_status(&orch, "attempt-3231").await.0, "unpublished");

    held::pr_commit_barrier(&orch, "project", "later")
        .await
        .refuse_merge()
        .expect_err("the push is still owed");
}
/// A held commit the branch already carries (a landing whose row was never
/// updated, say) still owes its push. Clearing it on local content equality
/// alone would let a merge ship the remote head without it.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_held_commit_already_on_the_branch_still_owes_its_push() {
    let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
        eprintln!("skipping a_held_commit_already_on_the_branch: jj not resolvable");
        return;
    };
    let orch = orchestrator(&fx).await;
    hold(&orch, &mut fx, "later").await;
    // The branch already carries the held content: landed through the
    // sanctioned barrier, as a drain that never got to settle its row would
    // have landed it.
    create_bookmark(&fx, "later", &fx.base);
    cairn_core_base::jj::publish_logical_head_exported(
        &fx.jj,
        fx.store(),
        "later",
        &fx.base,
        cairn_core_base::jj::ProposedPublication::DeltaCommit(fx.delta.delta_commit.clone().into()),
        None,
        cairn_vcs::PublicationMode::Child {
            description: "the batch".into(),
        },
    )
    .await
    .unwrap();
    let unreachable = fx.repository.join("no-such-origin.git");
    git(
        &fx.repository,
        &["remote", "add", "origin", &unreachable.to_string_lossy()],
    );

    let drained = drain(&orch, &fx, "later").await;
    assert!(
        !held::any_landed(&drained),
        "nothing moved the branch: {drained:?}"
    );
    assert_eq!(held_status(&orch, "attempt-3231").await.0, "unpublished");
    let notes =
        held::settle_drained(&orch, drained, crate::orchestrator::BatchAdmission::None).await;
    assert_eq!(
        held_status(&orch, "attempt-3231").await.0,
        "unpublished",
        "the failed push leaves it owed: {notes:?}"
    );
    assert!(held::pr_commit_barrier(&orch, "project", "later")
        .await
        .refuse_merge()
        .is_err());
}
/// The merge gate's other half. A held commit that lands here but whose
/// push fails is not on the pull request, so a merge would ship the old
/// remote head without it. It stays merge-blocking across barriers until a
/// push carries it.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_held_commit_that_lands_but_cannot_be_pushed_keeps_blocking_the_merge() {
    let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
        eprintln!("skipping a_held_commit_that_lands_but_cannot_be_pushed: jj not resolvable");
        return;
    };
    let orch = orchestrator(&fx).await;
    hold(&orch, &mut fx, "later").await;
    create_bookmark(&fx, "later", &fx.base);
    let unreachable = fx.repository.join("no-such-origin.git");
    git(
        &fx.repository,
        &["remote", "add", "origin", &unreachable.to_string_lossy()],
    );

    let barrier = held::pr_commit_barrier(&orch, "project", "later").await;

    assert_eq!(
        fx.blob(&bookmark_at(&fx, "later"), "mine.rs"),
        "the batch's work",
        "the held commit landed here"
    );
    barrier.refuse_merge().expect_err("the remote lacks it");
    assert_eq!(held_status(&orch, "attempt-3231").await.0, "unpublished");
    assert!(
        held::pr_commit_barrier(&orch, "project", "later")
            .await
            .refuse_merge()
            .is_err(),
        "a later barrier still knows the remote lacks it"
    );

    let origin = tempfile::tempdir().unwrap();
    git(origin.path(), &["init", "-b", "main", "-q", "--bare"]);
    git(
        &fx.repository,
        &[
            "remote",
            "set-url",
            "origin",
            &origin.path().to_string_lossy(),
        ],
    );
    let barrier = held::pr_commit_barrier(&orch, "project", "later").await;
    barrier
        .refuse_merge()
        .expect("once a push carries it, the merge may proceed");
    assert_eq!(held_status(&orch, "attempt-3231").await.0, "landed");
}
/// An owed push is discharged by the next landing on the branch whose
/// push succeeds, not only by a PR artifact action: that push carries the
/// branch's whole head. Left owed, the row reads as queued work nothing
/// will publish (cairn/8356).
#[tokio::test]
#[serial_test::serial(jj)]
async fn an_ordinary_landing_whose_push_succeeds_settles_an_unpublished_held_row() {
    let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
        eprintln!("skipping an_ordinary_landing_settles_an_unpublished_row: jj not resolvable");
        return;
    };
    let orch = orchestrator(&fx).await;
    hold(&orch, &mut fx, "later").await;
    create_bookmark(&fx, "later", &fx.base);
    let unreachable = fx.repository.join("no-such-origin.git");
    git(
        &fx.repository,
        &["remote", "add", "origin", &unreachable.to_string_lossy()],
    );
    let drained = drain(&orch, &fx, "later").await;
    let notes =
        held::settle_drained(&orch, drained, crate::orchestrator::BatchAdmission::None).await;
    assert_eq!(
        held_status(&orch, "attempt-3231").await.0,
        "unpublished",
        "the refused push leaves it owed: {notes:?}"
    );

    let origin = tempfile::tempdir().unwrap();
    git(origin.path(), &["init", "-b", "main", "-q", "--bare"]);
    git(
        &fx.repository,
        &[
            "remote",
            "set-url",
            "origin",
            &origin.path().to_string_lossy(),
        ],
    );
    // The rung every landing climbs after its logical-head transaction.
    let head = bookmark_at(&fx, "later");
    let report = climb_landing_rungs(
        &orch,
        &LandingRungs {
            project_id: "project",
            store_dir: fx.store(),
            branch: "later",
            routed: None,
            admission: crate::orchestrator::BatchAdmission::None,
        },
        &head,
        Ok(()),
    )
    .await;
    report.published.expect("the push succeeds");
    assert_eq!(
        held_status(&orch, "attempt-3231").await.0,
        "landed",
        "the successful push settled it"
    );
    assert!(held::blocking_rows(&orch.db.local, "project", "later")
        .await
        .unwrap()
        .is_empty());
}
/// A base that advances between preparation and the lock is caught by
/// revalidation: the branch is prepared again onto the new base and the
/// sealed delta is planned again onto that preparation, so what lands
/// carries the base it was prepared on rather than a head-only integration
/// onto a base nothing prepared.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_base_that_advances_after_preparation_is_caught_and_prepared_again() {
    let Some(fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
        eprintln!("skipping a_base_that_advances_after_preparation: jj not resolvable");
        return;
    };
    let orch = orchestrator(&fx).await;
    let prepared =
        prepare_slot_publication(&orch, &fx.target, &fx.request, &fx.delta, "the batch", None)
            .await
            .expect("the delta prepares");
    assert_eq!(
        prepared
            .coordinate
            .as_ref()
            .map(|coordinate| coordinate.prepared.base_commit.as_str())
            .ok(),
        Some(fx.base.as_str())
    );

    let upstream = advance_base(&fx, "upstream.rs");

    let (_, landed) = delta_barrier(
        &orch,
        Some(fx.store()),
        "slot publication test",
        false,
        own_delta(&fx, &fx.request, &fx.delta, "the batch", prepared),
    )
    .await;
    let SlotPublicationOutcome::Published {
        landed,
        integration,
        ..
    } = landed
        .expect("the delta lands on the new preparation")
        .outcome
    else {
        panic!("expected a publication");
    };
    let integration = integration.expect("planned again onto the new prepared head");
    assert_ne!(integration.head, fx.base);
    assert_eq!(
        git_stdout(&fx.repository, &["rev-parse", &format!("{}^", landed.head)]),
        integration.head
    );
    assert!(
        is_ancestor(&fx, &upstream, &landed.head),
        "the published head carries the advanced base"
    );
    assert_eq!(fx.bookmark(), landed.head);
    assert_eq!(fx.blob(&landed.head, "upstream.rs"), "from main");
    assert_eq!(fx.blob(&landed.head, "mine.rs"), "the batch's work");
}
async fn row_count(orch: &Orchestrator, table: &str) -> i64 {
    orch.db
        .local
        .query_one(format!("SELECT COUNT(*) FROM {table}"), (), |row| {
            row.i64(0)
        })
        .await
        .unwrap()
}
/// Branch advance is lazy: publishing a run's delta onto a branch that
/// other live branches were cut from moves that branch alone. Its dormant
/// children keep their tips, and nothing is queued, messaged or woken on
/// their behalf; each catches up only when its own owner next publishes.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_run_publication_leaves_the_branches_cut_from_it_dormant() {
    const CHILDREN: usize = 4;
    let Some(fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
        eprintln!(
            "skipping a_run_publication_leaves_the_branches_cut_from_it_dormant: jj not resolvable"
        );
        return;
    };
    let orch = orchestrator(&fx).await;
    let children: Vec<String> = (0..CHILDREN).map(|n| format!("child-{n}")).collect();
    for child in &children {
        create_bookmark(&fx, child, &fx.base);
        orch.db
            .local
            .execute_script(format!(
                "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, branch, base_branch, created_at, updated_at)
                   VALUES ('job-{child}', 'exec-1', 'node', 'issue-1', 'project', 'running', '{child}', 'feature', 1, 1);"
            ))
            .await
            .unwrap();
    }
    let watched = [
        "messages",
        "attention_pushes",
        "jj_reconcile_intents",
        "jj_reconcile_items",
    ];
    let mut before = Vec::new();
    for table in watched {
        before.push(row_count(&orch, table).await);
    }

    let SlotPublicationOutcome::Published { landed, .. } = publish_visible_slot_delta(
        &orch,
        &fx.target,
        &fx.request,
        &fx.delta,
        "the batch",
        None,
        None,
    )
    .await
    .expect("the batch publishes")
    .outcome
    else {
        panic!("expected a publication");
    };
    assert_eq!(fx.bookmark(), landed.head, "the published branch moved");

    for child in &children {
        assert_eq!(
            bookmark_at(&fx, child),
            fx.base,
            "`{child}` was not replayed onto its base's new head"
        );
    }
    for (table, before) in watched.into_iter().zip(before) {
        assert_eq!(
            row_count(&orch, table).await,
            before,
            "publishing one branch wrote nothing to `{table}` for its dormant children"
        );
    }
}
/// An installed delta whose barrier cannot take the store lock is held
/// under its ref with its upload spent: the store has it, so it is never
/// reported as having missed the store.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_barrier_without_its_lock_holds_the_installed_delta_and_spends_its_upload() {
    let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
        eprintln!("skipping a_barrier_without_its_lock: jj not resolvable");
        return;
    };
    let orch = orchestrator(&fx).await;
    let staging = tempfile::tempdir().unwrap();
    stage_managed_upload(&orch, &mut fx, staging.path());
    let prepared =
        prepare_slot_publication(&orch, &fx.target, &fx.request, &fx.delta, "the batch", None)
            .await
            .expect("the managed delta installs");
    assert!(prepared.coordinate.is_ok());

    let (_, landed) = delta_barrier(
        &orch,
        None,
        "slot publication test",
        false,
        own_delta(&fx, &fx.request, &fx.delta, "the batch", prepared),
    )
    .await;
    let (consume_receipt, held) = match landed {
        Err(SlotPublicationError::Held {
            consume_receipt,
            held,
        }) => (consume_receipt, *held),
        other => panic!("expected the delta to be held, got {other:?}"),
    };
    assert!(
        consume_receipt,
        "the upload was installed, so the caller spends it"
    );
    assert_eq!(
        git_stdout(
            &fx.repository,
            &["rev-parse", &held.reference.clone().expect("ref-protected")]
        ),
        fx.delta.delta_commit
    );
    assert_eq!(held_status(&orch, "attempt-3231").await, ("held".into(), 1));
    assert_eq!(fx.bookmark(), fx.base);
}
/// A commit barrier drains held deltas ahead of the batch's own: both held
/// deltas land oldest first, each on the head the one before it left, and
/// the own delta, planned on the prepared head, is planned again onto the
/// drained head and reported as integrated.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_barrier_lands_held_deltas_in_order_before_its_own() {
    let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
        eprintln!("skipping a_barrier_lands_held_deltas_in_order: jj not resolvable");
        return;
    };
    let orch = orchestrator(&fx).await;
    hold(&orch, &mut fx, "later").await;
    let (next_request, next_delta) = absorbing_delta(&fx, &[("other.rs", "next\n")]);
    let next = publish_visible_slot_delta(
        &orch,
        &fx.target,
        &next_request,
        &next_delta,
        "the next batch",
        None,
        None,
    )
    .await;
    assert!(
        matches!(next, Err(SlotPublicationError::Held { .. })),
        "{next:?}"
    );
    create_bookmark(&fx, "later", &fx.base);

    let own_commit = side_commit(&fx, &fx.base, &[("third.rs", "own\n")]);
    let own_request = CellRequest {
        attempt_id: "attempt-own".into(),
        request_id: "request-own".into(),
        ..fx.request.clone()
    };
    let own = crate::fleet::MutationDelta {
        base_commit: fx.base.clone(),
        delta_commit: own_commit,
        upload_receipt: None,
    };
    let prepared =
        prepare_slot_publication(&orch, &fx.target, &own_request, &own, "own batch", None)
            .await
            .expect("the own delta prepares");
    assert_eq!(
        prepared.plan.as_ref().map(|plan| plan.head.as_str()),
        Some(fx.base.as_str()),
        "planned on the prepared head, before anything drained"
    );

    let (drained, landed) = delta_barrier(
        &orch,
        Some(fx.store()),
        "slot publication test",
        true,
        own_delta(&fx, &own_request, &own, "own batch", prepared),
    )
    .await;
    assert_eq!(
        drained
            .iter()
            .filter(|entry| matches!(entry, held::Drained::Landed(_)))
            .count(),
        2,
        "{drained:?}"
    );
    held::settle_drained(&orch, drained, crate::orchestrator::BatchAdmission::None).await;
    let first = landed_head(&orch, "attempt-3231").await;
    let second = landed_head(&orch, "attempt-next").await;
    assert_eq!(
        git_stdout(&fx.repository, &["rev-parse", &format!("{first}^")]),
        fx.base
    );
    assert_eq!(
        git_stdout(&fx.repository, &["rev-parse", &format!("{second}^")]),
        first
    );

    let SlotPublicationOutcome::Published {
        landed,
        integration,
        ..
    } = landed.expect("the own delta lands after the drain").outcome
    else {
        panic!("expected a publication");
    };
    assert_eq!(
        integration.expect("re-planned onto the drained head").head,
        second
    );
    assert_eq!(
        git_stdout(&fx.repository, &["rev-parse", &format!("{}^", landed.head)]),
        second
    );
    assert_eq!(bookmark_at(&fx, "later"), landed.head);
    assert_eq!(fx.blob(&landed.head, "mine.rs"), "the batch's work");
    assert_eq!(fx.blob(&landed.head, "other.rs"), "next");
    assert_eq!(fx.blob(&landed.head, "third.rs"), "own");
}
/// A held delta D1 that a sibling's write drains, and the write's own
/// commit rewriting D1's line, all before the batch built on D1 (whose
/// delta also sets `files`) publishes. `settle` climbs the drain's
/// remaining rungs (`landed`); without it the row stays `unpublished`.
/// Returns the write's head and the batch's publication.
async fn publish_over_a_rewritten_carried_parent(
    fx: &mut Straddle,
    orch: &Orchestrator,
    files: &[(&str, &str)],
    settle: bool,
) -> (String, Result<SlotPublication, SlotPublicationError>) {
    hold(orch, fx, "later").await;
    create_bookmark(fx, "later", &fx.base);
    let drained = drain(orch, fx, "later").await;
    assert!(held::any_landed(&drained), "{drained:?}");
    if settle {
        held::settle_drained(orch, drained, crate::orchestrator::BatchAdmission::None).await;
    }
    let drained_head = bookmark_at(fx, "later");
    let rewrite = side_commit(fx, &drained_head, &[("mine.rs", "the sibling's rewrite\n")]);
    let written = cairn_core_base::jj::publish_logical_head_exported(
        &fx.jj,
        fx.store(),
        "later",
        &drained_head,
        cairn_core_base::jj::ProposedPublication::DeltaCommit(rewrite.into()),
        None,
        cairn_vcs::PublicationMode::Child {
            description: "a sibling writes".into(),
        },
    )
    .await
    .unwrap()
    .landed
    .head;
    let (request, delta) = absorbing_delta(fx, files);
    let publication = publish_visible_slot_delta(
        orch,
        &fx.target,
        &request,
        &delta,
        "the next batch",
        None,
        None,
    )
    .await;
    (written, publication)
}
/// The carried parent a drain landed is still the merge base after a
/// sibling's write rewrote its line: the batch built on it contributes only
/// its own file, and the write's rewrite stands. Falling back to the routed
/// base would have read the batch as re-applying the parent's line, and
/// stranded it over a conflict it never made.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_carried_parent_a_write_rewrote_after_its_drain_is_still_the_merge_base() {
    for settle in [false, true] {
        let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
            eprintln!("skipping a_carried_parent_a_write_rewrote: jj not resolvable");
            return;
        };
        let orch = orchestrator(&fx).await;
        let (written, publication) = publish_over_a_rewritten_carried_parent(
            &mut fx,
            &orch,
            &[("other.rs", "next\n")],
            settle,
        )
        .await;
        let SlotPublicationOutcome::Published { landed, .. } = publication
            .unwrap_or_else(|error| panic!("settle={settle}: lands clean: {error:?}"))
            .outcome
        else {
            panic!("settle={settle}: expected a publication");
        };
        assert_eq!(
            git_stdout(&fx.repository, &["rev-parse", &format!("{}^", landed.head)]),
            written,
            "settle={settle}"
        );
        assert_eq!(fx.blob(&landed.head, "mine.rs"), "the sibling's rewrite");
        assert_eq!(fx.blob(&landed.head, "other.rs"), "next");
    }
}
/// The same shape where the batch reverted the parent's line: that is a
/// real conflict with the write's rewrite, so the batch is stranded and
/// says so, never silently dropping either side.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_batch_reverting_a_carried_parent_a_write_rewrote_is_stranded() {
    let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
        eprintln!("skipping a_batch_reverting_a_carried_parent: jj not resolvable");
        return;
    };
    let orch = orchestrator(&fx).await;
    let (written, publication) =
        publish_over_a_rewritten_carried_parent(&mut fx, &orch, &[("mine.rs", "base\n")], true)
            .await;
    let Err(SlotPublicationError::Straddled(text)) = publication else {
        panic!("expected the revert to strand: {publication:?}");
    };
    assert!(text.contains("mine.rs"), "{text}");
    assert_eq!(
        bookmark_at(&fx, "later"),
        written,
        "the write's rewrite stands"
    );
}
async fn set_held_path(orch: &Orchestrator, attempt_id: &str, column: &str, path: &Path) {
    orch.db
        .local
        .execute(
            format!("UPDATE held_publications SET {column} = ?1 WHERE attempt_id = ?2"),
            (path.to_string_lossy().into_owned(), attempt_id.to_string()),
        )
        .await
        .unwrap();
}
/// A held row is republished only into the store and object repository it
/// was held for. The held-row query selects by project and branch, so a row
/// recorded against another store, or whose objects live in a repository
/// other than the one behind this branch's store, is refused before
/// anything is pinned: it stays held and the branch does not move. An alias
/// of the same store is the same store.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_held_row_lands_only_in_the_store_and_repository_it_was_held_for() {
    for case in ["alias", "foreign-store", "foreign-repository"] {
        let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
            eprintln!("skipping a_held_row_lands_only_in_its_store: jj not resolvable");
            return;
        };
        let orch = orchestrator(&fx).await;
        hold(&orch, &mut fx, "later").await;
        create_bookmark(&fx, "later", &fx.base);
        let elsewhere = tempfile::tempdir().unwrap();
        match case {
            "alias" => {
                set_held_path(&orch, "attempt-3231", "store_path", &fx.store().join(".")).await
            }
            "foreign-store" => {
                set_held_path(&orch, "attempt-3231", "store_path", elsewhere.path()).await
            }
            _ => {
                git(elsewhere.path(), &["init", "-q", "-b", "main"]);
                set_held_path(&orch, "attempt-3231", "repository_path", elsewhere.path()).await
            }
        }

        let drained = drain(&orch, &fx, "later").await;

        if case == "alias" {
            assert!(held::any_landed(&drained), "{case}: {drained:?}");
            assert_eq!(
                fx.blob(&bookmark_at(&fx, "later"), "mine.rs"),
                "the batch's work"
            );
        } else {
            let [held::Drained::Note(note)] = drained.as_slice() else {
                panic!("{case}: expected one note, got {drained:?}");
            };
            assert!(
                note.contains("still could not be published"),
                "{case}: {note}"
            );
            assert_eq!(
                held_status(&orch, "attempt-3231").await,
                ("held".into(), 2),
                "{case}"
            );
            assert_eq!(bookmark_at(&fx, "later"), fx.base, "{case}: nothing moved");
            assert!(
                ref_exists(&fx, "refs/cairn/stranded/attempt-3231"),
                "{case}: the route back stays open"
            );
        }
    }
}
/// A drain stops at the first held delta it still cannot publish, here
/// because its objects are not in the store: the ones before it have landed,
/// it stays held with its attempt recorded, and every later one stays held
/// untouched, in order, for the next barrier.
#[tokio::test]
#[serial_test::serial(jj)]
async fn a_drain_stops_at_a_held_delta_whose_objects_are_missing() {
    let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
        eprintln!(
            "skipping a_drain_stops_at_a_held_delta_whose_objects_are_missing: jj not resolvable"
        );
        return;
    };
    let orch = orchestrator(&fx).await;
    hold(&orch, &mut fx, "later").await;
    let (next_request, next_delta) = absorbing_delta(&fx, &[("other.rs", "next\n")]);
    let third_request = CellRequest {
        attempt_id: "attempt-third".into(),
        request_id: "request-third".into(),
        ..fx.request.clone()
    };
    let third_delta = crate::fleet::MutationDelta {
        base_commit: fx.base.clone(),
        delta_commit: side_commit(&fx, &fx.base, &[("third.rs", "third\n")]),
        upload_receipt: None,
    };
    for (request, delta, message) in [
        (&next_request, &next_delta, "the next batch"),
        (&third_request, &third_delta, "the third batch"),
    ] {
        let held =
            publish_visible_slot_delta(&orch, &fx.target, request, delta, message, None, None)
                .await;
        assert!(
            matches!(held, Err(SlotPublicationError::Held { .. })),
            "{held:?}"
        );
    }
    let missing = "0123456789abcdef0123456789abcdef01234567";
    orch.db
        .local
        .execute_script(format!(
            "UPDATE held_publications SET created_at = 1 WHERE attempt_id = 'attempt-3231';
             UPDATE held_publications SET created_at = 2, delta_commit = '{missing}'
              WHERE attempt_id = 'attempt-next';
             UPDATE held_publications SET created_at = 3 WHERE attempt_id = 'attempt-third';"
        ))
        .await
        .unwrap();
    create_bookmark(&fx, "later", &fx.base);

    let drained = drain(&orch, &fx, "later").await;

    let [held::Drained::Landed(_), held::Drained::Note(note)] = drained.as_slice() else {
        panic!("expected the first to land and the second to stop the drain: {drained:?}");
    };
    assert!(note.contains(missing), "{note}");
    assert_eq!(
        bookmark_at(&fx, "later"),
        landed_head(&orch, "attempt-3231").await,
        "the earlier delta landed"
    );
    assert_eq!(held_status(&orch, "attempt-next").await, ("held".into(), 2));
    assert_eq!(
        held_status(&orch, "attempt-third").await,
        ("held".into(), 1),
        "the later delta is not attempted ahead of the one that failed"
    );
}
/// A check fold whose head cannot be read fails closed and finalizes its
/// upload rather than leaving stale formatting available for later replay.
#[tokio::test]
#[serial_test::serial(jj)]
async fn an_unresolvable_check_branch_still_finalizes_its_upload() {
    let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
        eprintln!("skipping a_held_managed_delta: jj not resolvable");
        return;
    };
    let orch = orchestrator(&fx).await;
    let staging = tempfile::tempdir().unwrap();
    let receipt = stage_managed_upload(&orch, &mut fx, staging.path());
    let staged_path = orch.object_plane.staged_delta(&receipt).unwrap().path;

    publish_and_seal_slot_delta_within(
        &orch,
        fx.store(),
        &fx.request,
        &fx.delta,
        "later",
        "fix: apply write-check changes",
        None,
        None,
    )
    .await
    .expect_err("a branch that does not exist cannot take the fix");
    assert!(orch.object_plane.staged_delta(&receipt).is_none());
    assert!(!staged_path.exists());
    assert_eq!(fx.bookmark(), fx.head);
    assert!(held::held_rows(&orch.db.local, "project", "later")
        .await
        .unwrap()
        .is_empty());
}
