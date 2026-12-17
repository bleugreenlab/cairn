//! Branch write admission against the acceptance journal: the permit a writer
//! that names its branch mints under the store guard, and the bracket around a
//! store-wide mutation, against a real store and real journal rows. The source
//! contract that keeps every production store-wide mutation inside one or the
//! other is a source audit (`src-tauri/source-audits`, `store_admission`).

use std::path::Path;
use std::time::Duration;

use crate::orchestrator::base_advance::preparation::journal_store_key;
use crate::orchestrator::base_advance::preparation::tests::{
    harness_or_skip, Harness, BRANCH, MAIN_LINE,
};
use crate::orchestrator::{BranchAdmissionRefusal, Orchestrator, StoreLockClass};
use cairn_core_base::storage::RowExt;

const WAIT: Duration = Duration::from_secs(5);

/// Record an install of `BRANCH` from `head_before` to `head_after` the way the
/// journal does, in `status`.
async fn owe(h: &Harness, status: &str, head_before: &str, head_after: &str) -> String {
    let id = format!("acceptance-{}", uuid::Uuid::new_v4());
    let key = journal_store_key(&h.store).unwrap();
    h.db.execute(
        "INSERT INTO branch_advance_acceptances
           (id, project_id, store_path, branch, head_before, head_after, base_branch,
            base_commit, captured_operation, dropped_commits_json, inherited_drops_json,
            status, created_at)
         VALUES (?1, 'proj-1', ?2, ?3, ?4, ?5, 'main', ?4, 'op', '[]', '[]', ?6, 1)",
        cairn_db::turso::params![
            id.as_str(),
            key.as_str(),
            BRANCH,
            head_before,
            head_after,
            status
        ],
    )
    .await
    .unwrap();
    id
}

async fn status(h: &Harness, id: &str) -> String {
    let id = id.to_string();
    h.db.read(move |conn| {
        let id = id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT status FROM branch_advance_acceptances WHERE id = ?1",
                    (id.as_str(),),
                )
                .await?;
            let row = rows.next().await?.expect("the row exists");
            row.text(0)
        })
    })
    .await
    .unwrap()
}

/// A writer of `branch` as production admits one: reserve, take the store
/// lock, mint the permit.
async fn admit(
    orch: &Orchestrator,
    h: &Harness,
    branch: &str,
) -> Result<(), BranchAdmissionRefusal> {
    let reservation = orch
        .reserve_branches(&h.store, &[branch], "test writer", WAIT)
        .await
        .unwrap();
    let guard = orch
        .acquire_jj_store_lock(&h.store, StoreLockClass::Foreground, "test writer")
        .await;
    guard
        .branch_write_permit(
            &h.db,
            &reservation,
            "proj-1",
            branch,
            crate::orchestrator::BatchAdmission::None,
        )
        .await
        .map(|_| ())
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn an_unknown_acceptance_refuses_the_writer_even_at_its_installed_head() {
    let h = harness_or_skip!("admit_unknown");
    let base = h.tip("main");
    let tip = h.commit(&h.branch_ws, BRANCH, "own.txt", "mine\n");
    let id = owe(&h, "unknown", &base, &tip).await;

    let refusal = admit(&h.orch, &h, BRANCH).await.unwrap_err();
    assert_eq!(
        refusal,
        BranchAdmissionRefusal::Debt {
            branch: BRANCH.to_string(),
            acceptance_id: id.clone(),
            status: "unknown".to_string(),
        },
        "an unknown row is final until repaired, even when the head returns to its install"
    );
    assert_eq!(status(&h, &id).await, "unknown");
    assert_eq!(h.tip(BRANCH), tip, "the refused writer moved nothing");

    // The gate is per branch: another branch's writer is admitted.
    admit(&h.orch, &h, MAIN_LINE)
        .await
        .expect("one branch's debt never blocks another branch");
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_name_the_journal_still_owes_cannot_be_created_again() {
    let h = harness_or_skip!("admit_create");
    let base = h.tip("main");
    let id = owe(&h, "unknown", &base, &base).await;
    let guard = h
        .orch
        .acquire_jj_store_lock(&h.store, StoreLockClass::Foreground, "test mint")
        .await;
    let refusal = guard
        .branch_create_permit(&h.db, "proj-1", BRANCH)
        .await
        .map(|_| ())
        .unwrap_err();
    assert_eq!(
        refusal,
        BranchAdmissionRefusal::Debt {
            branch: BRANCH.to_string(),
            acceptance_id: id,
            status: "unknown".to_string(),
        },
        "a re-created name would inherit a row whose head_after is its mint point"
    );
    guard
        .branch_create_permit(&h.db, "proj-1", "agent/never-owed")
        .await
        .map(|_| ())
        .expect("a name the journal owes nothing is admitted");
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn an_in_flight_run_batch_refuses_every_writer_but_its_own_exact_sealed_publication() {
    use crate::orchestrator::base_advance::preparation::tests::{JOB, RUN};
    use crate::orchestrator::BatchAdmission;
    use crate::runs::publication::SealedPublication;
    let h = harness_or_skip!("admit_in_flight_batch");
    h.db.execute_script(format!(
        "INSERT INTO sessions (id, job_id, status, backend_id, created_at, updated_at)
           VALUES ('session-batch', '{JOB}', 'open', 'backend', 1, 1);
         INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason,
                            created_at, updated_at)
           VALUES ('turn-batch', 'session-batch', '{RUN}', '{JOB}', 1, 'running', 'initial', 1, 1);
         INSERT INTO agent_waits (id, job_id, run_id, session_id, predecessor_turn_id,
                                  tool_use_id, condition_json, state, created_at)
           VALUES ('wait-batch', '{JOB}', '{RUN}', 'session-batch', 'turn-batch', 'tool-batch',
                   '{{\"kind\":\"run_batch\",\"request_id\":\"req-own\",\"commits\":true}}',
                   'pending', 1);"
    ))
    .await
    .unwrap();
    let reservation = h
        .orch
        .reserve_branches(&h.store, &[BRANCH], "test writer", WAIT)
        .await
        .unwrap();
    let guard = h
        .orch
        .acquire_jj_store_lock(&h.store, StoreLockClass::Foreground, "test writer")
        .await;
    let elsewhere = tempfile::tempdir().unwrap();
    let sealed = |job: &str, request: &str, project: &str, store: &Path, branch: &str| {
        SealedPublication::for_test(job, request, project, store, branch)
    };

    let ordinary = guard
        .branch_write_permit(&h.db, &reservation, "proj-1", BRANCH, BatchAdmission::None)
        .await
        .map(|_| ());
    assert!(
        matches!(&ordinary, Err(BranchAdmissionRefusal::InFlightBatch { branch, batch })
            if branch == BRANCH && batch.contains("req-own")),
        "an ordinary writer is held by the batch: {ordinary:?}"
    );

    // Landing alone consumes committed store state while this issue's cells
    // run. A different issue is not an exemption, and ordinary writers remain
    // held even after a landing permit has been minted under this guard.
    for (issue, admitted) in [("issue-1", true), ("another-issue", false)] {
        let result = guard
            .branch_write_permit(
                &h.db,
                &reservation,
                "proj-1",
                BRANCH,
                BatchAdmission::LandingIssue(issue),
            )
            .await
            .map(|_| ());
        assert_eq!(result.is_ok(), admitted, "{issue}: {result:?}");
    }
    assert!(matches!(
        guard
            .branch_write_permit(&h.db, &reservation, "proj-1", BRANCH, BatchAdmission::None)
            .await,
        Err(BranchAdmissionRefusal::InFlightBatch { .. })
    ));

    // Only the exact job and request, sealed for this project, store and
    // branch, are exempt; the same store under a dotted spelling is the same.
    for (admitted, capability, why) in [
        (
            true,
            sealed(JOB, "req-own", "proj-1", &h.store, BRANCH),
            "its own",
        ),
        (
            true,
            sealed(JOB, "req-own", "proj-1", &h.store.join("."), BRANCH),
            "a dotted spelling of its store",
        ),
        (
            false,
            sealed(JOB, "req-other", "proj-1", &h.store, BRANCH),
            "another request",
        ),
        (
            false,
            sealed("job-other", "req-own", "proj-1", &h.store, BRANCH),
            "another job",
        ),
        (
            false,
            sealed(JOB, "req-own", "proj-2", &h.store, BRANCH),
            "another project",
        ),
        (
            false,
            sealed(JOB, "req-own", "proj-1", elsewhere.path(), BRANCH),
            "another store",
        ),
        (
            false,
            sealed(JOB, "req-own", "proj-1", &h.store, MAIN_LINE),
            "another branch",
        ),
    ] {
        let result = guard
            .branch_write_permit(
                &h.db,
                &reservation,
                "proj-1",
                BRANCH,
                BatchAdmission::Sealed(&capability),
            )
            .await
            .map(|_| ());
        if admitted {
            assert!(result.is_ok(), "{why} is admitted: {result:?}");
        } else {
            assert!(
                matches!(result, Err(BranchAdmissionRefusal::InFlightBatch { .. })),
                "{why} exempts nothing: {result:?}"
            );
        }
    }

    // A store deleted after minting matches nothing, even spelled as minted.
    let gone = tempfile::tempdir().unwrap();
    let gone_path = gone.path().to_path_buf();
    let stale = sealed(JOB, "req-own", "proj-1", &gone_path, BRANCH);
    assert!(stale.is_for("proj-1", &gone_path, BRANCH));
    drop(gone);
    assert!(
        !stale.is_for("proj-1", &gone_path, BRANCH),
        "an unresolvable store is never the store it was sealed for"
    );
    drop(guard);
    drop(reservation);

    // The same durable wait without commit authority must admit a sibling
    // writer and must not make preparation Busy.
    h.db.execute(
        "UPDATE agent_waits SET condition_json='{\"kind\":\"run_batch\",\"request_id\":\"req-own\",\"commits\":false}' WHERE id='wait-batch'",
        (),
    ).await.unwrap();
    admit(&h.orch, &h, BRANCH)
        .await
        .expect("a commitless wait admits sibling writes");
    h.prepare(super::preparation::PreparationPurpose::OwnerCommit)
        .await
        .unwrap_or_else(|refusal| panic!("a commitless wait cannot hold preparation: {refusal}"));
}

/// A committing run batch of the harness job, in flight on `BRANCH`.
fn committing_batch_sql(request: &str) -> String {
    use crate::orchestrator::base_advance::preparation::tests::{JOB, RUN};
    format!(
        "INSERT INTO sessions (id, job_id, status, backend_id, created_at, updated_at)
           VALUES ('session-batch', '{JOB}', 'open', 'backend', 1, 1);
         INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason,
                            created_at, updated_at)
           VALUES ('turn-batch', 'session-batch', '{RUN}', '{JOB}', 1, 'running', 'initial', 1, 1);
         INSERT INTO agent_waits (id, job_id, run_id, session_id, predecessor_turn_id,
                                  tool_use_id, condition_json, state, created_at)
           VALUES ('wait-batch', '{JOB}', '{RUN}', 'session-batch', 'turn-batch', 'tool-batch',
                   '{{\"kind\":\"run_batch\",\"request_id\":\"{request}\",\"commits\":true}}',
                   'pending', 1);"
    )
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_file_write_is_admitted_beside_a_running_batch_but_not_a_regeneration() {
    use crate::orchestrator::BatchAdmission;
    let h = harness_or_skip!("admit_file_write");
    h.db.execute_script(committing_batch_sql("req-running"))
        .await
        .unwrap();
    let reservation = h
        .orch
        .reserve_branches(&h.store, &[BRANCH], "test writer", WAIT)
        .await
        .unwrap();
    let guard = h
        .orch
        .acquire_jj_store_lock(&h.store, StoreLockClass::Foreground, "test writer")
        .await;
    let permit =
        |admission| guard.branch_write_permit(&h.db, &reservation, "proj-1", BRANCH, admission);

    let ordinary = permit(BatchAdmission::None).await.map(|_| ());
    assert!(
        matches!(&ordinary, Err(BranchAdmissionRefusal::InFlightBatch { batch, .. })
            if batch.contains("req-running")),
        "every other writer is still held by the batch: {ordinary:?}"
    );
    permit(BatchAdmission::FileWrite)
        .await
        .map(|_| ())
        .expect("a file write lands beside a running committing batch");

    // A regeneration still holds the branch against a file write: its install
    // took stale outputs the write would build on.
    let store = h.store.to_string_lossy().replace('\'', "''");
    h.db.execute_script(format!(
        "INSERT INTO branch_regenerations
           (project_id, store_path, bookmark, install_group, rule_json, stale_json,
            installed_head, base_commit, state, created_ms, updated_ms)
         VALUES ('proj-1', '{store}', '{BRANCH}', 'group-1',
                 '{{\"paths\":[\"gen.rs\"],\"regenerate\":\"gen\",\"check\":\"check\"}}', '[]',
                 'head', 'base', 'pending', 1, 1);"
    ))
    .await
    .unwrap();
    let regenerating = permit(BatchAdmission::FileWrite).await.map(|_| ());
    assert!(
        matches!(&regenerating, Err(BranchAdmissionRefusal::Regenerating { hold, .. })
            if hold.contains("gen.rs")),
        "a regeneration holds a file write: {regenerating:?}"
    );
}

fn beside_run_batches() -> super::preparation::PreparationRequest {
    use crate::orchestrator::base_advance::preparation::tests::JOB;
    let mut request = super::preparation::PreparationRequest::new(
        "proj-1",
        BRANCH,
        Some(JOB.to_string()),
        super::preparation::PreparationPurpose::OwnerCommit,
    );
    request.beside_run_batches = true;
    request
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn an_owners_file_commit_defers_the_advance_beside_a_running_batch() {
    use super::preparation::{BusyReason, PreparationPurpose, PreparationRefusal};
    let h = harness_or_skip!("prep_beside_batch");
    let own = h.commit(&h.branch_ws, BRANCH, "own.txt", "mine\n");
    let main = h.advance_main("shared.txt", "advanced\n");
    h.db.execute_script(committing_batch_sql("req-running"))
        .await
        .unwrap();

    let refused = h.prepare(PreparationPurpose::OwnerCommit).await;
    assert!(
        matches!(
            &refused,
            Err(PreparationRefusal::Busy(BusyReason::RunBatch(_)))
        ),
        "every other owner commit is still refused: {refused:?}"
    );

    let prepared = super::preparation::prepare_branch(&h.orch, beside_run_batches())
        .await
        .expect("an owner's file commit lands beside the batch");
    assert_eq!(
        prepared.head_after, own,
        "it lands on the branch's own head"
    );
    assert!(!prepared.advanced);
    let pending = prepared.advance_pending.expect("the deferral is reported");
    assert!(
        pending.contains("base advance")
            && pending.contains("req-running")
            && pending.contains("holds the branch until its commit is published")
            && !pending.contains("cancel it with"),
        "{pending}"
    );
    assert_eq!(h.tip(BRANCH), own, "nothing was carried under the batch");

    // Once the batch settles, the next commit carries the branch normally.
    h.db.execute("DELETE FROM agent_waits WHERE id = 'wait-batch'", ())
        .await
        .unwrap();
    let carried = super::preparation::prepare_branch(&h.orch, beside_run_batches())
        .await
        .unwrap();
    assert!(carried.advanced && carried.advance_pending.is_none());
    assert!(h.is_ancestor(&main, &carried.head_after));
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_batch_bound_during_computation_restarts_the_install_into_a_deferral() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    let h = harness_or_skip!("prep_beside_batch_race");
    let own = h.commit(&h.branch_ws, BRANCH, "own.txt", "mine\n");
    h.advance_main("shared.txt", "advanced\n");
    let computes = Arc::new(AtomicUsize::new(0));
    let (db, observed) = (h.db.clone(), computes.clone());
    super::preparation::tests::on_compute(
        &h.store,
        Box::new(move |_| {
            if observed.fetch_add(1, Ordering::SeqCst) == 0 {
                tokio::runtime::Handle::current()
                    .block_on(db.execute_script(committing_batch_sql("req-bound")))
                    .unwrap();
            }
        }),
    );

    let prepared = super::preparation::prepare_branch(&h.orch, beside_run_batches())
        .await
        .expect("the retry defers rather than refusing");
    assert_eq!(
        computes.load(Ordering::SeqCst),
        1,
        "the retry computes nothing"
    );
    assert_eq!(prepared.head_after, own);
    assert!(!prepared.advanced);
    let pending = prepared.advance_pending.expect("the deferral is reported");
    assert!(pending.contains("req-bound"), "{pending}");
    assert_eq!(h.tip(BRANCH), own, "no advance installed under the batch");
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_writer_without_the_branch_reservation_is_refused() {
    let h = harness_or_skip!("admit_unreserved");
    let other = h
        .orch
        .reserve_branches(&h.store, &[MAIN_LINE], "test writer", WAIT)
        .await
        .unwrap();
    let guard = h
        .orch
        .acquire_jj_store_lock(&h.store, StoreLockClass::Foreground, "test writer")
        .await;
    let refusal = guard
        .branch_write_permit(
            &h.db,
            &other,
            "proj-1",
            BRANCH,
            crate::orchestrator::BatchAdmission::None,
        )
        .await
        .map(|_| ())
        .unwrap_err();
    assert_eq!(
        refusal,
        BranchAdmissionRefusal::Unreserved {
            branch: BRANCH.to_string()
        }
    );
}
