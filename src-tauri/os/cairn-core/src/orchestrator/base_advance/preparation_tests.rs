pub use super::testing::*;
use super::*;
use cairn_core_base::storage::DbError;
use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
pub(in crate::orchestrator::base_advance) fn before_install(store: &Path, attempt: u32) {
    let mut barrier = barriers().lock().unwrap().remove(store);
    if let Some(barrier) = barrier.as_mut() {
        barrier(attempt);
    }
    if let Some(barrier) = barrier {
        barriers()
            .lock()
            .unwrap()
            .insert(store.to_path_buf(), barrier);
    }
}
fn basis_barriers() -> &'static Mutex<HashMap<PathBuf, Barrier>> {
    static BARRIERS: OnceLock<Mutex<HashMap<PathBuf, Barrier>>> = OnceLock::new();
    BARRIERS.get_or_init(Default::default)
}
pub(super) fn after_basis_assessment(store: &Path) {
    let mut barrier = basis_barriers().lock().unwrap().remove(store);
    if let Some(barrier) = barrier.as_mut() {
        barrier(0);
    }
    if let Some(barrier) = barrier {
        basis_barriers()
            .lock()
            .unwrap()
            .insert(store.to_path_buf(), barrier);
    }
}
fn notice_barriers() -> &'static Mutex<HashMap<PathBuf, Barrier>> {
    static BARRIERS: OnceLock<Mutex<HashMap<PathBuf, Barrier>>> = OnceLock::new();
    BARRIERS.get_or_init(Default::default)
}

pub(super) fn before_conflict_notice(store: &Path) {
    let barrier = notice_barriers().lock().unwrap().remove(store);
    if let Some(mut barrier) = barrier {
        barrier(0);
    }
}

macro_rules! harness_or_skip {
    ($name:literal) => {{
        let Some(bin) = cairn_core_base::jj::tests::jj_bin() else {
            return;
        };
        $crate::orchestrator::base_advance::preparation::tests::harness(&bin, $name).await
    }};
}
#[allow(unused_imports)]
pub(crate) use harness_or_skip;
#[tokio::test]
async fn the_claims_read_seeks_the_branchs_accepted_rows() {
    let db = cairn_core_base::storage::migrated_test_db("prep-claims-plan.db").await;
    let plan = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        &format!("EXPLAIN QUERY PLAN {ACCEPTED_ANCHORS_SQL}"),
                        ("p", "/s", "b", 64_i64),
                    )
                    .await?;
                let mut plan = String::new();
                while let Some(row) = rows.next().await? {
                    plan.push_str(&row.text(3)?);
                    plan.push('\n');
                }
                Ok::<_, DbError>(plan)
            })
        })
        .await
        .unwrap();
    assert!(
        plan.contains("idx_branch_advance_acceptances_branch"),
        "the claims read seeks the branch's accepted rows:\n{plan}"
    );
}
static FENCE_WRITES_FAIL: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
pub(super) fn fence_writes_fail() -> bool {
    FENCE_WRITES_FAIL.load(std::sync::atomic::Ordering::SeqCst)
}
fn failing_acceptances() -> &'static Mutex<std::collections::HashSet<PathBuf>> {
    static FAILING: OnceLock<Mutex<std::collections::HashSet<PathBuf>>> = OnceLock::new();
    FAILING.get_or_init(Default::default)
}
pub(super) fn acceptance_write_fails(store: &Path) -> bool {
    failing_acceptances().lock().unwrap().contains(store)
}
fn failing_exports() -> &'static Mutex<std::collections::HashSet<PathBuf>> {
    static FAILING: OnceLock<Mutex<std::collections::HashSet<PathBuf>>> = OnceLock::new();
    FAILING.get_or_init(Default::default)
}
pub(super) fn export_fails(store: &Path) -> bool {
    failing_exports().lock().unwrap().contains(store)
}
pub(in crate::orchestrator::base_advance) fn during_compute(store: &Path) {
    let hook = compute_hooks().lock().unwrap().remove(store);
    if let Some(mut hook) = hook {
        hook(0);
        compute_hooks()
            .lock()
            .unwrap()
            .insert(store.to_path_buf(), hook);
    }
}
pub(in crate::orchestrator::base_advance) fn on_compute(store: &Path, hook: Barrier) {
    compute_hooks()
        .lock()
        .unwrap()
        .insert(store.to_path_buf(), hook);
}
pub(super) fn compute_unbounded(store: &Path) -> bool {
    unbounded_computes().lock().unwrap().contains(store)
}
pub(in crate::orchestrator::base_advance) fn unbound_compute(store: &Path) {
    unbounded_computes()
        .lock()
        .unwrap()
        .insert(store.to_path_buf());
}
fn starved_computes() -> &'static Mutex<std::collections::HashSet<PathBuf>> {
    static STARVED: OnceLock<Mutex<std::collections::HashSet<PathBuf>>> = OnceLock::new();
    STARVED.get_or_init(Default::default)
}
pub(super) fn compute_starved(store: &Path) -> bool {
    starved_computes().lock().unwrap().contains(store)
}
pub(in crate::orchestrator::base_advance) fn starve_compute(store: &Path, starved: bool) {
    let mut stores = starved_computes().lock().unwrap();
    if starved {
        stores.insert(store.to_path_buf());
    } else {
        stores.remove(store);
    }
}
fn expired_installs() -> &'static Mutex<std::collections::HashSet<PathBuf>> {
    static EXPIRED: OnceLock<Mutex<std::collections::HashSet<PathBuf>>> = OnceLock::new();
    EXPIRED.get_or_init(Default::default)
}
pub(super) fn install_expired(store: &Path) -> bool {
    expired_installs().lock().unwrap().contains(store)
}
pub(in crate::orchestrator::base_advance) fn expire_install(store: &Path, expired: bool) {
    let mut stores = expired_installs().lock().unwrap();
    if expired {
        stores.insert(store.to_path_buf());
    } else {
        stores.remove(store);
    }
}
fn refused_heals() -> &'static Mutex<std::collections::HashSet<PathBuf>> {
    static REFUSED: OnceLock<Mutex<std::collections::HashSet<PathBuf>>> = OnceLock::new();
    REFUSED.get_or_init(Default::default)
}
pub(in crate::orchestrator::base_advance) fn refuse_heal(store: &Path, refused: bool) {
    let mut stores = refused_heals().lock().unwrap();
    if refused {
        stores.insert(store.to_path_buf());
    } else {
        stores.remove(store);
    }
}
pub(in crate::orchestrator::base_advance) const REFUSED_HEALED_TIP: &str =
    "920cd1ed19ae0000000000000000000000000000";
pub(in crate::orchestrator::base_advance) const REFUSED_HEALED_TREE: &str =
    "b93db1c10000000000000000000000000000000f";
pub(super) fn substituted_heal_refusal(
    store: &Path,
    coordinate: &cairn_core_base::jj::AdvanceCoordinate,
    computed: Result<
        cairn_core_base::jj::BranchAdvanceCandidate,
        cairn_core_base::jj::AdvanceComputeError,
    >,
) -> Result<cairn_core_base::jj::BranchAdvanceCandidate, cairn_core_base::jj::AdvanceComputeError> {
    let candidate = match computed {
        Ok(candidate)
            if candidate.head() != coordinate.head
                && refused_heals().lock().unwrap().contains(store) =>
        {
            candidate
        }
        other => return other,
    };
    let refusal = cairn_core_base::jj::HealRefusal {
        guard: cairn_core_base::jj::HealGuard::TipTreeChanged,
        pre_heal_tip: candidate.head(),
        pre_heal_tree: candidate.tree().unwrap(),
        healed_tip: Some(REFUSED_HEALED_TIP.to_string()),
        healed_tree: Some(REFUSED_HEALED_TREE.to_string()),
        paths: vec!["shared.rs".to_string()],
    };
    let bin =
        cairn_core_base::jj::tests::jj_bin().expect("a heal refusal is substituted only under jj");
    let fork = cairn_core_base::jj::merge_bases(
        &cairn_core_base::jj::environment(&bin, store),
        store,
        &coordinate.head,
        &coordinate.base,
    )
    .ok()
    .and_then(|bases| bases.into_iter().next());
    let mut diagnostic = cairn_core_base::jj::ConflictDiagnostic::heal_refused(refusal);
    diagnostic.base = fork;
    diagnostic.ours = Some(coordinate.head.clone());
    diagnostic.theirs = Some(coordinate.base.clone());
    Err(cairn_core_base::jj::AdvanceComputeError::HealRefused(
        Box::new(diagnostic),
    ))
}
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_check_waits_for_a_sibling_preparation_holding_the_branch() {
    let h = harness_or_skip!("prep_sibling_check");
    h.commit(&h.branch_ws, BRANCH, "own.txt", "own\n");
    let base = h.advance_main("base.txt", "base\n");
    let sibling = h
        .orch
        .reserve_branches(
            &h.store,
            &[BRANCH],
            &format!("branch preparation of `{BRANCH}` for check"),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    let orch = h.orch.clone();
    let mut waiting = cairn_common::task::spawn(async move {
        prepare_branch(
            &orch,
            PreparationRequest::for_check("proj-1", BRANCH, Some(JOB.to_string())),
        )
        .await
    });
    if let Ok(early) = tokio::time::timeout(Duration::from_secs(3), &mut waiting).await {
        panic!(
            "the check must wait on its sibling's reservation, not end: {:?}",
            early
                .unwrap()
                .map(|prepared| prepared.head_after)
                .map_err(|refusal| refusal.to_string())
        );
    }
    drop(sibling);
    let prepared = tokio::time::timeout(Duration::from_secs(60), waiting)
        .await
        .expect("the check proceeds once its sibling releases the branch")
        .unwrap()
        .expect("the check prepares the branch after waiting");
    assert!(prepared.advanced, "the waiting check installed the advance");
    assert!(h.is_ancestor(&base, &prepared.head_after));
    assert_eq!(h.tip(BRANCH), prepared.head_after);
}
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn an_unmanaged_or_ambiguous_branch_is_refused_before_touching_the_store() {
    let h = harness_or_skip!("prep_unmanaged");
    let op = cairn_core_base::jj::operation_id(&h.jj, &h.store).unwrap();
    let refusal = prepare_branch(
        &h.orch,
        PreparationRequest::for_check("proj-1", "agent/nobody", None),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(refusal, PreparationRefusal::Unmanaged { .. }),
        "{refusal}"
    );
    assert_eq!(
        live_branch_owner(&h.db, "proj-1", BRANCH)
            .await
            .unwrap()
            .as_deref(),
        Some(JOB)
    );

    h.db.execute_script(format!(
        "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, branch, base_branch, created_at, updated_at)
           VALUES ('job-other', 'exec-1', 'node2', 'issue-1', 'proj-1', 'running', '{BRANCH}', 'agent/elsewhere', 2, 2);"
    ))
    .await
    .unwrap();
    let refusal = prepare_branch(
        &h.orch,
        PreparationRequest::for_check("proj-1", BRANCH, None),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(refusal, PreparationRefusal::RelationshipAmbiguous { .. }),
        "{refusal}"
    );
    assert_eq!(
        cairn_core_base::jj::operation_id(&h.jj, &h.store).unwrap(),
        op
    );
}
#[test]
fn the_preparer_reads_resolution_bases_only_through_the_bounded_offload() {
    const SOURCE: &str = include_str!("preparation.rs");
    let production = SOURCE.split("#[cfg(test)]\n#[path").next().unwrap();
    for closure in production.split("under_guard(").skip(1) {
        let closure = closure.split(".await").next().unwrap();
        for read in [
            "resolution_basis_at(",
            "inherited_basis(",
            "replay_baseline_at(",
            "plan_resolution_carry(",
        ] {
            assert!(
                !closure.contains(read),
                "{read} runs under the store guard: {closure}"
            );
        }
    }
}
const TASK: &str = "job-prep-task";
const TASK_RUN: &str = "run-prep-task";
const IDLE_TASK_RUN: &str = "run-prep-idle";
async fn add_tasks(h: &Harness) {
    h.db.execute_script(format!(
        "UPDATE jobs SET uri_segment = 'builder' WHERE id = '{JOB}';
         INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, parent_job_id, status, branch, base_branch, uri_segment, created_at, updated_at)
           VALUES ('{TASK}', 'exec-1', 'node', 'issue-1', 'proj-1', '{JOB}', 'running', '{BRANCH}', NULL, 'scout', 2, 2),
                  ('job-prep-idle', 'exec-1', 'node', 'issue-1', 'proj-1', '{JOB}', 'running', '{BRANCH}', NULL, 'idle', 3, 3);
         INSERT INTO runs (id, issue_id, project_id, job_id, status, created_at, updated_at)
           VALUES ('{TASK_RUN}', 'issue-1', 'proj-1', '{TASK}', 'live', 2, 2),
                  ('{IDLE_TASK_RUN}', 'issue-1', 'proj-1', 'job-prep-idle', 'live', 3, 3);"
    ))
    .await
    .unwrap();
}
async fn directs(h: &Harness) -> Vec<(String, String, String)> {
    h.db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT mr.recipient_run_id, m.urgency, m.content FROM messages m
                       JOIN message_recipients mr ON mr.message_id = m.id
                      WHERE m.channel_type = 'direct' ORDER BY m.created_at, m.rowid, mr.position",
                    (),
                )
                .await?;
            let mut all = Vec::new();
            while let Some(row) = rows.next().await? {
                all.push((row.text(0)?, row.text(1)?, row.text(2)?));
            }
            Ok::<_, DbError>(all)
        })
    })
    .await
    .unwrap()
}
fn to(directs: &[(String, String, String)], run: &str) -> Vec<(String, String)> {
    directs
        .iter()
        .filter(|(recipient, ..)| recipient == run)
        .map(|(_, urgency, content)| (urgency.clone(), content.clone()))
        .collect()
}
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_conflict_steers_only_the_branch_owner_not_a_task_sharing_its_branch() {
    let h = harness_or_skip!("prep_conflict_owner_only");
    add_tasks(&h).await;
    assert_eq!(
        live_branch_owner(&h.db, "proj-1", BRANCH)
            .await
            .unwrap()
            .as_deref(),
        Some(JOB),
        "a newer task on its parent's branch does not displace the owner"
    );
    h.commit(&h.branch_ws, BRANCH, "shared.txt", "original\nX\n");
    h.advance_main("shared.txt", "original\nA\n");

    match prepare_branch(
        &h.orch,
        PreparationRequest::new(
            "proj-1",
            BRANCH,
            Some(TASK.to_string()),
            PreparationPurpose::OwnerCommit,
        ),
    )
    .await
    {
        Err(PreparationRefusal::Conflict(_)) => {}
        Ok(_) => panic!("the commit records the conflict, not an advance"),
        Err(refusal) => panic!("the commit records the conflict: {refusal}"),
    }
    let all = directs(&h).await;
    let owner = to(&all, RUN);
    assert_eq!(owner.len(), 1, "the owner is steered once: {all:?}");
    assert_eq!(owner[0].0, "steer");
    assert!(
        to(&all, IDLE_TASK_RUN).is_empty(),
        "a task that committed nothing hears nothing: {all:?}"
    );
    let task = to(&all, TASK_RUN);
    assert_eq!(task.len(), 1, "the committing task is told: {all:?}");
    let (urgency, note) = &task[0];
    assert_eq!(
        urgency, "passive",
        "its tool result already refused: {note}"
    );
}
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn queue_check_in_fences_conflict_recording_and_owner_notice() {
    use cairn_db::storage::merge_queue::{
        self as queue, CheckIn, EntryPriority, NewEntry, RiskTier, WithdrawReason,
    };

    let h = harness_or_skip!("prep_conflict_queue_race");
    h.commit(&h.branch_ws, BRANCH, "shared.txt", "original\nX\n");
    h.advance_main("shared.txt", "original\nA\n");
    let head = cairn_vcs::resolve_coordinate(&h.store, BRANCH)
        .await
        .unwrap();

    for (barriers, records_session) in [(basis_barriers(), false), (notice_barriers(), true)] {
        let entry = NewEntry {
            project_id: "proj-1".into(),
            issue_id: "issue-1".into(),
            branch: BRANCH.into(),
            head_sha: head.clone(),
            authorization_ref: "test".into(),
            priority: EntryPriority::Ordinary,
            risk_tier: RiskTier::Ordinary,
            risk_reason: None,
            scope_json: None,
            reentry_of: None,
            fix_round: 0,
            publication_id: None,
            execution_id: None,
            node_id: None,
            submission_id: None,
            precondition: None,
            now_ms: 1,
        };
        let db = h.db.clone();
        let gate = h.orch.merge_queue_branch_gate("proj-1", "issue-1");
        let checked_in = std::sync::Arc::new(Mutex::new(None));
        let result = checked_in.clone();
        barriers.lock().unwrap().insert(
            h.store.clone(),
            Box::new(move |_| {
                if result.lock().unwrap().is_some() {
                    return;
                }
                cairn_platform::runtime_regions::hand_off_and_block(|| {
                    tokio::runtime::Handle::current().block_on(async {
                        let _gate = gate.lock().await;
                        let CheckIn::Inserted(id) = queue::check_in(&db, &entry).await.unwrap()
                        else {
                            panic!("expected a fresh check-in");
                        };
                        *result.lock().unwrap() = Some(id);
                    });
                });
            }),
        );

        assert!(matches!(
            h.prepare(PreparationPurpose::OwnerCommit).await,
            Err(PreparationRefusal::InMergeQueue { .. })
        ));
        barriers.lock().unwrap().remove(&h.store);
        assert_eq!(
            cairn_vcs::resolve_coordinate(&h.store, BRANCH)
                .await
                .unwrap(),
            head
        );
        assert_eq!(
            load_active_session(&h.db, BRANCH).await.unwrap().is_some(),
            records_session
        );
        assert!(directs(&h).await.is_empty());

        let id = checked_in.lock().unwrap().take().unwrap();
        assert!(matches!(
            h.prepare(PreparationPurpose::Check).await,
            Err(PreparationRefusal::InMergeQueue { .. })
        ));
        use crate::runs::branch::{
            capture_revision, CapturePurpose, ExactRevisionKind, RevisionAuthority, TypedRevision,
        };

        let review = capture_revision(
            &h.orch,
            TypedRevision {
                project_id: "proj-1".into(),
                project_path: h.repo.clone(),
                default_branch: "main".into(),
                requested: BRANCH.into(),
                authority: RevisionAuthority::Managed {
                    branch: BRANCH.into(),
                    owner_job_id: Some(JOB.into()),
                },
            },
            h.store.clone(),
            CapturePurpose::ReviewWave {
                job_id: JOB.into(),
                carry: CarryPolicy::Always,
            },
        )
        .await
        .unwrap_err();
        assert!(review.merge_queue_deferral().is_some());
        assert!(review.base_conflict().is_none());

        let exact = capture_revision(
            &h.orch,
            TypedRevision {
                project_id: "proj-1".into(),
                project_path: h.repo.clone(),
                default_branch: "main".into(),
                requested: head.clone(),
                authority: RevisionAuthority::Exact {
                    rev: head.clone(),
                    kind: ExactRevisionKind::Commit,
                },
            },
            h.store.clone(),
            CapturePurpose::Check,
        )
        .await
        .unwrap();
        assert_eq!(exact.commit_id, head);
        assert!(exact.prepared.is_none());
        assert!(directs(&h).await.is_empty());
        if records_session {
            let queue::BatchAssembly::Created(batch) = queue::create_batch(
                &h.db,
                &queue::NewBatch {
                    project_id: "proj-1".into(),
                    pool: queue::Pool::H,
                    purpose: queue::BatchPurpose::Ordinary,
                    parent_batch_id: None,
                    incident_ref: None,
                    base_sha: cairn_vcs::resolve_coordinate(&h.store, "main")
                        .await
                        .unwrap(),
                    entry_ids: vec![id.clone()],
                    now_ms: 2,
                },
            )
            .await
            .unwrap() else {
                panic!("the batch assembles");
            };
            assert!(matches!(
                h.prepare(PreparationPurpose::Run).await,
                Err(PreparationRefusal::InMergeQueue { .. })
            ));
            assert!(matches!(
                queue::admit_publication(
                    &h.db,
                    &batch,
                    "publication-prep",
                    vec![(id, head.clone())],
                    std::sync::Arc::new(|_| Ok(())),
                    3,
                )
                .await
                .unwrap(),
                queue::PublicationAdmission::Admitted { .. }
            ));
            assert!(matches!(
                h.prepare(PreparationPurpose::OwnerCommit).await,
                Err(PreparationRefusal::InMergeQueue { .. })
            ));
            assert!(directs(&h).await.is_empty());
            assert_eq!(
                cairn_vcs::resolve_coordinate(&h.store, BRANCH)
                    .await
                    .unwrap(),
                head
            );
        } else {
            queue::withdraw(&h.db, &id, WithdrawReason::FilerRequested, 2)
                .await
                .unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_clean_carry_notes_only_the_branch_owner() {
    let h = harness_or_skip!("prep_clean_owner_only");
    add_tasks(&h).await;
    h.commit(&h.branch_ws, BRANCH, "own.txt", "mine\n");
    h.advance_main("incoming.txt", "theirs\n");

    let prepared = h
        .prepare(PreparationPurpose::OwnerCommit)
        .await
        .unwrap_or_else(|refusal| panic!("a disjoint base carries cleanly: {refusal}"));
    assert!(prepared.advanced);
    let all = directs(&h).await;
    let owner = to(&all, RUN);
    assert_eq!(owner.len(), 1, "{all:?}");
    assert_eq!(owner[0].0, "passive");
    assert!(to(&all, TASK_RUN).is_empty(), "{all:?}");
    assert!(to(&all, IDLE_TASK_RUN).is_empty(), "{all:?}");
}
fn patch_compare_budgets() -> &'static Mutex<HashMap<PathBuf, Duration>> {
    static BUDGETS: OnceLock<Mutex<HashMap<PathBuf, Duration>>> = OnceLock::new();
    BUDGETS.get_or_init(Default::default)
}
pub(super) fn patch_compare_budget(store: &Path) -> Option<Duration> {
    patch_compare_budgets().lock().unwrap().remove(store)
}
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn unreadable_replay_comparison_keeps_a_real_wave_and_records_the_row() {
    let h = harness_or_skip!("prep_unreadable_comparison");
    h.commit(&h.branch_ws, BRANCH, "own.txt", "mine\n");
    h.advance_main("incoming.txt", "theirs\n");
    let attempt =
        crate::execution::checks_turn_end::request_turn_end_attempt(&h.orch, JOB).unwrap();
    crate::execution::checks_turn_end::transition_turn_end_attempt(
        &h.orch, JOB, &attempt, "claimed", None,
    )
    .unwrap();
    let wave = h.orch.try_begin_turn_end_checks(JOB, &attempt).unwrap();
    patch_compare_budgets()
        .lock()
        .unwrap()
        .insert(h.store.clone(), Duration::ZERO);
    let prepared = h.prepare(PreparationPurpose::Check).await.unwrap();
    assert!(prepared.advanced);
    assert!(
        !wave.is_cancelled(),
        "an exhausted comparison budget proves no change"
    );
    let row = crate::execution::checks_turn_end::current_turn_end_attempt(&h.db, JOB)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row.state, "claimed",
        "keeping a wave does not terminalize it"
    );

    h.advance_main("another.txt", "next\n");
    assert!(h.prepare(PreparationPurpose::Check).await.unwrap().advanced);
    assert!(!wave.is_cancelled());
    crate::execution::checks_turn_end::current_turn_end_attempt(&h.db, JOB)
        .await
        .unwrap()
        .unwrap();
}
pub(in crate::orchestrator::base_advance) fn observe_replay(
    store: &Path,
    observation: ReplayAdmissionObservation,
) {
    if let Some(observations) = replay_observations().lock().unwrap().get_mut(store) {
        observations.push(observation);
    }
}
pub(in crate::orchestrator::base_advance) fn trace_replay(store: &Path) {
    replay_observations()
        .lock()
        .unwrap()
        .insert(store.to_path_buf(), Vec::new());
}
pub(in crate::orchestrator::base_advance) fn replay_trace(
    store: &Path,
) -> Vec<ReplayAdmissionObservation> {
    replay_observations()
        .lock()
        .unwrap()
        .get(store)
        .cloned()
        .unwrap_or_default()
}
fn replay_allowances() -> &'static Mutex<HashMap<PathBuf, (Duration, Duration)>> {
    static ALLOWANCES: OnceLock<Mutex<HashMap<PathBuf, (Duration, Duration)>>> = OnceLock::new();
    ALLOWANCES.get_or_init(Default::default)
}
pub(in crate::orchestrator::base_advance) struct ReplayAllowances(PathBuf);
impl ReplayAllowances {
    pub(in crate::orchestrator::base_advance) fn new(
        store: &Path,
        guard: Duration,
        compute: Duration,
    ) -> Self {
        assert!(replay_allowances()
            .lock()
            .unwrap()
            .insert(store.to_path_buf(), (guard, compute))
            .is_none());
        Self(store.to_path_buf())
    }
}
impl Drop for ReplayAllowances {
    fn drop(&mut self) {
        replay_allowances().lock().unwrap().remove(&self.0);
    }
}
pub(super) fn replay_allowance(store: &Path, actual: Duration, compute: bool) -> Duration {
    replay_allowances()
        .lock()
        .unwrap()
        .get(store)
        .map(|&(guard, capture)| if compute { capture } else { guard })
        .unwrap_or(actual)
}
async fn episode_state(h: &Harness) -> String {
    h.db.query_opt_text(
        "SELECT delivery FROM branch_conflict_episodes WHERE closed_at IS NULL",
        (),
    )
    .await
    .unwrap()
    .unwrap()
}
async fn episode_count(h: &Harness) -> i64 {
    h.db.query_opt_i64("SELECT COUNT(*) FROM branch_conflict_episodes", ())
        .await
        .unwrap()
        .unwrap()
}
macro_rules! conflict_episode_preparation {
    ($name:ident, $purpose:expr, $explicit:expr) => {
        #[tokio::test(flavor = "multi_thread")]
        #[serial_test::serial(jj)]
        async fn $name() {
            let Some(bin) = cairn_core_base::jj::tests::jj_bin() else {
                return;
            };
            let h = harness(&bin, stringify!($name)).await;
            h.commit(&h.branch_ws, BRANCH, "shared.txt", "original\nowner\n");
            h.advance_main("shared.txt", "original\nbase\n");
            let source = h.tip(BRANCH);
            let request = || {
                let mut request =
                    PreparationRequest::new("proj-1", BRANCH, Some(JOB.into()), $purpose);
                request.explicit_replay = $explicit;
                request
            };
            let first = prepare_branch(&h.orch, request())
                .await
                .expect_err("the first preparation must record the conflict");
            assert!(
                matches!(first, PreparationRefusal::Conflict(_)),
                "{first:?}"
            );
            let session = load_active_session(&h.db, BRANCH).await.unwrap();
            let repeated = prepare_branch(&h.orch, request()).await;
            if $purpose == PreparationPurpose::OwnerCommit && !$explicit {
                let prepared =
                    repeated.expect("an ordinary owner commit keeps its resolution session");
                let bound = prepared
                    .session
                    .as_ref()
                    .expect("the repeated commit must stay session-bound");
                let session = session.expect("the first conflict opened the owner's session");
                assert_eq!(bound.intent_id, session.intent_id);
                assert_eq!(bound.fingerprint, session.fingerprint());
                assert_eq!(bound.ours, source);
                assert!(!prepared.advanced);
                assert_eq!(prepared.head_before, source);
                assert_eq!(prepared.head_after, source);
            } else {
                assert!(
                    matches!(repeated, Err(PreparationRefusal::Conflict(_))),
                    "{repeated:?}"
                );
            }
            let messages = to(&directs(&h).await, RUN);
            assert_eq!(messages.len(), 1, "{messages:?}");
            assert_eq!(messages[0].0, "steer");
            assert!(messages[0].1.contains("shared.txt"));
            assert_eq!(episode_count(&h).await, 1);
            assert_eq!(h.tip(BRANCH), source);
            assert_ne!(episode_state(&h).await, "delivered");
            if !$purpose.actionable() {
                assert!(load_active_session(&h.db, BRANCH).await.unwrap().is_none());
                assert_eq!(
                    std::fs::read_to_string(h.branch_ws.join("shared.txt")).unwrap(),
                    "original\nowner\n"
                );
            } else {
                assert!(load_active_session(&h.db, BRANCH).await.unwrap().is_some());
            }
        }
    };
}
conflict_episode_preparation!(
    conflict_episode_owner_commit,
    PreparationPurpose::OwnerCommit,
    false
);
conflict_episode_preparation!(
    conflict_episode_owner_merge,
    PreparationPurpose::OwnerMerge,
    false
);
conflict_episode_preparation!(
    conflict_episode_explicit_replay,
    PreparationPurpose::OwnerCommit,
    true
);
conflict_episode_preparation!(conflict_episode_check, PreparationPurpose::Check, false);
conflict_episode_preparation!(conflict_episode_run, PreparationPurpose::Run, false);
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn conflict_episode_failed_enqueue_retries_on_cached_session_return() {
    let h = harness_or_skip!("episode_retry_cached");
    h.commit(&h.branch_ws, BRANCH, "shared.txt", "original\nowner\n");
    h.advance_main("shared.txt", "original\nbase\n");
    h.db.execute_script(
        "CREATE TRIGGER fail_episode_enqueue BEFORE INSERT ON messages
         WHEN NEW.id LIKE 'reconcile:conflict-episode:%'
         BEGIN SELECT RAISE(ABORT, 'injected enqueue failure'); END;",
    )
    .await
    .unwrap();
    assert!(matches!(
        h.prepare(PreparationPurpose::OwnerCommit).await,
        Err(PreparationRefusal::Conflict(_))
    ));
    assert_eq!(episode_state(&h).await, "pending");
    assert!(load_active_session(&h.db, BRANCH).await.unwrap().is_some());
    assert!(to(&directs(&h).await, RUN).is_empty());
    h.db.execute_script("DROP TRIGGER fail_episode_enqueue;")
        .await
        .unwrap();
    let prepared = h
        .prepare(PreparationPurpose::OwnerCommit)
        .await
        .expect("the owner keeps its bound resolution session");
    assert!(prepared.session.is_some());
    assert_eq!(episode_state(&h).await, "queued");
    assert_eq!(to(&directs(&h).await, RUN).len(), 1);
}
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn conflict_episode_changes_coordinates_once_and_rearms_after_proof() {
    use crate::orchestrator::conflict_wake as wake;
    let h = harness_or_skip!("episode_lifecycle");
    let paths = vec!["shared.txt".to_string()];
    wake::observe(
        &h.orch,
        &h.db,
        wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "source-1",
            base_head: "base-1",
            paths: &paths,
            detail: None,
        },
    )
    .await
    .unwrap();
    wake::observe(
        &h.orch,
        &h.db,
        wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "source-2",
            base_head: "base-2",
            paths: &paths,
            detail: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(episode_count(&h).await, 1);
    assert_eq!(to(&directs(&h).await, RUN).len(), 1);
    assert_eq!(episode_state(&h).await, "queued");
    let pushes = crate::orchestrator::attention_push::pending_deliverable_live(
        &h.db,
        JOB,
        crate::orchestrator::attention_push::Boundary::Event,
    )
    .await
    .unwrap();
    assert_eq!(pushes.len(), 1);
    crate::messages::transcript::insert_attention_push_events(
        &h.orch,
        RUN,
        None,
        &pushes,
        &["the conflict wake".to_string().into()],
        &[],
    )
    .await;
    let event = h.db.query_opt_text(
        "SELECT delivered_event_id FROM attention_pushes WHERE key LIKE 'direct:reconcile:conflict-episode:%'", (),
    ).await.unwrap().unwrap();
    assert_eq!(
        h.db.query_opt_i64("SELECT COUNT(*) FROM events WHERE id=?1", (event.clone(),))
            .await
            .unwrap(),
        Some(1)
    );
    assert!(
        crate::orchestrator::attention_push::pending_deliverable_live(
            &h.db,
            JOB,
            crate::orchestrator::attention_push::Boundary::Event,
        )
        .await
        .unwrap()
        .is_empty()
    );
    crate::orchestrator::attention_push::revert_delivery(&h.db, &event)
        .await
        .unwrap();
    assert_eq!(
        episode_state(&h).await,
        "queued",
        "failed launch returns the episode too"
    );
    let pushes = crate::orchestrator::attention_push::pending_deliverable_live(
        &h.db,
        JOB,
        crate::orchestrator::attention_push::Boundary::Event,
    )
    .await
    .unwrap();
    crate::messages::transcript::insert_attention_push_events(
        &h.orch,
        RUN,
        None,
        &pushes,
        &["retried conflict wake".to_string().into()],
        &[],
    )
    .await;
    assert_eq!(
        episode_state(&h).await,
        "delivered",
        "durable consumption, not enqueue, proves delivery"
    );
    wake::clean(
        &h.orch,
        &h.db,
        "proj-1",
        BRANCH,
        "resolved-source",
        "base-2",
    )
    .await
    .unwrap();
    assert!(wake::status(&h.db, "proj-1", BRANCH)
        .await
        .unwrap()
        .is_none());
    wake::observe(
        &h.orch,
        &h.db,
        wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "source-1",
            base_head: "base-1",
            paths: &paths,
            detail: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        episode_count(&h).await,
        2,
        "identical coordinates can recur"
    );
    assert_eq!(to(&directs(&h).await, RUN).len(), 2);
    let old = wake::begin(&h.db, "proj-1", BRANCH).await.unwrap();
    wake::resolved(&h.db, "proj-1", BRANCH).await.unwrap();
    wake::observe_ordered(
        &h.orch,
        &h.db,
        wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "stale",
            base_head: "stale",
            paths: &paths,
            detail: None,
        },
        old,
    )
    .await
    .unwrap();
    assert!(
        wake::status(&h.db, "proj-1", BRANCH)
            .await
            .unwrap()
            .is_none(),
        "terminal PR proof supersedes an in-flight observation"
    );
}
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn conflict_episode_order_rejects_stale_clean_and_stale_conflict() {
    use crate::orchestrator::conflict_wake as wake;
    let h = harness_or_skip!("episode_order");
    let paths = vec!["shared.txt".to_string()];
    let old = wake::begin(&h.db, "proj-1", BRANCH).await.unwrap();
    let current = wake::begin(&h.db, "proj-1", BRANCH).await.unwrap();
    wake::observe_ordered(
        &h.orch,
        &h.db,
        wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "current-source",
            base_head: "current-base",
            paths: &paths,
            detail: None,
        },
        current,
    )
    .await
    .unwrap();
    wake::clean_ordered(
        &h.orch,
        &h.db,
        "proj-1",
        BRANCH,
        "old-source",
        "old-base",
        old,
    )
    .await
    .unwrap();
    assert!(wake::status(&h.db, "proj-1", BRANCH)
        .await
        .unwrap()
        .is_some());
    let old_conflict = wake::begin(&h.db, "proj-1", BRANCH).await.unwrap();
    let clean = wake::begin(&h.db, "proj-1", BRANCH).await.unwrap();
    wake::clean_ordered(
        &h.orch,
        &h.db,
        "proj-1",
        BRANCH,
        "clean-source",
        "clean-base",
        clean,
    )
    .await
    .unwrap();
    wake::observe_ordered(
        &h.orch,
        &h.db,
        wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "old-source",
            base_head: "old-base",
            paths: &paths,
            detail: None,
        },
        old_conflict,
    )
    .await
    .unwrap();
    assert!(wake::status(&h.db, "proj-1", BRANCH)
        .await
        .unwrap()
        .is_none());
    assert_eq!(episode_count(&h).await, 1);
}
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn conflict_episode_finished_producer_and_closed_session_refusal() {
    use crate::orchestrator::conflict_wake as wake;
    let h = harness_or_skip!("episode_finished_producer");
    h.db.execute_script(format!(
        "INSERT INTO sessions(id,job_id,status,created_at,updated_at)
         VALUES ('owner-session','{JOB}','open',1,1);
         UPDATE jobs SET status='complete', current_session_id='owner-session' WHERE id='{JOB}';
         INSERT INTO merge_requests(id,job_id,project_id,issue_id,title,source_branch,target_branch,status,opened_at,updated_at)
         VALUES ('pr-owner','{JOB}','proj-1','issue-1','PR','{BRANCH}','main','open',1,1);"
    )).await.unwrap();
    wake::observe(
        &h.orch,
        &h.db,
        wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "source",
            base_head: "base",
            paths: &[],
            detail: Some("The provider reports a conflict; paths could not be computed."),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        h.db.query_opt_text("SELECT owner_job_id FROM branch_conflict_episodes", ())
            .await
            .unwrap()
            .as_deref(),
        Some(JOB)
    );
    let all = to(&directs(&h).await, RUN);
    assert_eq!(all.len(), 1);
    assert!(all[0].1.contains("provider reports"));
    assert!(all[0].1.contains("paths could not be computed"));
    assert_eq!(
        h.db.query_opt_text("SELECT current_session_id FROM jobs WHERE id=?1", (JOB,))
            .await
            .unwrap()
            .as_deref(),
        Some("owner-session")
    );
    assert_ne!(episode_state(&h).await, "delivered");
    let pushes = crate::orchestrator::attention_push::pending_deliverable_live(
        &h.db,
        JOB,
        crate::orchestrator::attention_push::Boundary::Event,
    )
    .await
    .unwrap();
    crate::messages::transcript::insert_attention_push_events(
        &h.orch,
        RUN,
        Some("owner-session"),
        &pushes,
        &[all[0].1.clone().into()],
        &[],
    )
    .await;
    assert_eq!(episode_state(&h).await, "delivered");
    assert_eq!(
        h.db.query_opt_i64(
            "SELECT COUNT(*) FROM events WHERE session_id='owner-session'",
            ()
        )
        .await
        .unwrap(),
        Some(1)
    );
    wake::resolved(&h.db, "proj-1", BRANCH).await.unwrap();
    h.db.execute("UPDATE sessions SET status='closed',terminal_reason='operator closed' WHERE id='owner-session'", ()).await.unwrap();
    wake::observe(
        &h.orch,
        &h.db,
        wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "source",
            base_head: "base",
            paths: &[],
            detail: None,
        },
    )
    .await
    .unwrap();
    let status = wake::status(&h.db, "proj-1", BRANCH)
        .await
        .unwrap()
        .unwrap();
    assert!(
        status.contains("cannot be resumed") && status.contains("session is closed"),
        "{status}"
    );
    assert_eq!(
        to(&directs(&h).await, RUN).len(),
        1,
        "a closed session never creates a replacement agent"
    );
}
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn conflict_episode_without_a_pr_keeps_the_branch_stand_in() {
    let h = harness_or_skip!("episode_stand_in");
    add_tasks(&h).await;
    h.db.execute("UPDATE jobs SET status='complete' WHERE id=?1", (JOB,))
        .await
        .unwrap();
    crate::orchestrator::conflict_wake::observe(
        &h.orch,
        &h.db,
        crate::orchestrator::conflict_wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "source",
            base_head: "base",
            paths: &["shared.txt".to_string()],
            detail: None,
        },
    )
    .await
    .unwrap();
    let owner =
        h.db.query_opt_text("SELECT owner_job_id FROM branch_conflict_episodes", ())
            .await
            .unwrap()
            .unwrap();
    assert_ne!(
        owner, JOB,
        "an ended owner without a PR retains the existing stand-in rule"
    );
    assert!([TASK, "job-prep-idle"].contains(&owner.as_str()), "{owner}");
    assert_eq!(episode_state(&h).await, "queued");
    assert_eq!(directs(&h).await.len(), 1);
}
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn conflict_episode_notifies_status_transitions_not_repeated_polls() {
    use crate::orchestrator::conflict_wake as wake;
    use cairn_core_base::services::testing::{CapturingEmitter, TestServicesBuilder};
    let h = harness_or_skip!("episode_status_invalidation");
    let emitter = Arc::new(CapturingEmitter::new());
    let orch = Orchestrator::builder(
        h.orch.db.clone(),
        Arc::new(
            TestServicesBuilder::new()
                .with_emitter(emitter.clone())
                .build(),
        ),
        h.orch.config_dir.clone(),
        crate::surface_testing::surface_ports(),
    )
    .fixture_compute_budgets()
    .jj_binary_path(&h.orch.jj_binary_path)
    .build();
    let notices = || {
        emitter
            .events_named("db-change")
            .into_iter()
            .filter(|event| event["table"] == "branch_conflict_episodes")
            .collect::<Vec<_>>()
    };
    wake::observe(
        &orch,
        &h.db,
        wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "source",
            base_head: "base",
            paths: &[],
            detail: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(notices().len(), 1);
    wake::observe(
        &orch,
        &h.db,
        wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "new-source",
            base_head: "new-base",
            paths: &[],
            detail: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        notices().len(),
        1,
        "an unchanged queued episode cannot create a refresh loop"
    );
    let pushes = crate::orchestrator::attention_push::pending_deliverable_live(
        &h.db,
        JOB,
        crate::orchestrator::attention_push::Boundary::Event,
    )
    .await
    .unwrap();
    crate::messages::transcript::insert_attention_push_events(
        &orch,
        RUN,
        None,
        &pushes,
        &["conflict".to_string().into()],
        &[],
    )
    .await;
    assert_eq!(notices().len(), 2, "consumption updates a mounted PR");
    wake::observe(
        &orch,
        &h.db,
        wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "new-source",
            base_head: "new-base",
            paths: &[],
            detail: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(notices().len(), 2);
    wake::clean(&orch, &h.db, "proj-1", BRANCH, "resolved", "base")
        .await
        .unwrap();
    assert_eq!(notices().len(), 3);
    assert!(notices()
        .iter()
        .all(|event| event["projectId"] == "proj-1" && event["branch"] == BRANCH));
}
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn overlapping_reads_of_an_undelivered_conflict_announce_nothing() {
    use crate::orchestrator::conflict_wake as wake;
    use cairn_core_base::services::testing::{CapturingEmitter, TestServicesBuilder};
    let h = harness_or_skip!("episode_overlapping_reads");
    let emitter = Arc::new(CapturingEmitter::new());
    let orch = Orchestrator::builder(
        h.orch.db.clone(),
        Arc::new(
            TestServicesBuilder::new()
                .with_emitter(emitter.clone())
                .build(),
        ),
        h.orch.config_dir.clone(),
        crate::surface_testing::surface_ports(),
    )
    .fixture_compute_budgets()
    .jj_binary_path(&h.orch.jj_binary_path)
    .build();
    fn observation() -> wake::Observation<'static> {
        wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "source",
            base_head: "base",
            paths: &[],
            detail: None,
        }
    }
    h.db.execute_script(format!(
        "UPDATE runs SET status='exited' WHERE job_id='{JOB}';"
    ))
    .await
    .unwrap();
    wake::observe(&orch, &h.db, observation()).await.unwrap();
    let settled = wake::owner_notice(&h.db, "proj-1", BRANCH)
        .await
        .unwrap()
        .unwrap();
    assert!(
        settled.reason.is_some(),
        "the owner could not be woken, and the row says why: {settled:?}"
    );

    h.db.execute_script(
        "CREATE TABLE episode_writes(delivery TEXT, reason TEXT);
         CREATE TRIGGER record_episode_writes AFTER UPDATE ON branch_conflict_episodes
         WHEN NEW.delivery IS NOT OLD.delivery OR NEW.reason IS NOT OLD.reason
         BEGIN INSERT INTO episode_writes VALUES (NEW.delivery, NEW.reason); END;",
    )
    .await
    .unwrap();
    let announced = || {
        emitter
            .events_named("db-change")
            .into_iter()
            .filter(|event| event["table"] == "branch_conflict_episodes")
            .count()
    };
    let before = announced();
    for _ in 0..5 {
        let reads: Vec<_> = (0..4)
            .map(|_| {
                let (orch, db) = (orch.clone(), h.db.clone());
                cairn_common::task::spawn(
                    async move { wake::observe(&orch, &db, observation()).await },
                )
            })
            .collect();
        for read in reads {
            read.await.unwrap().unwrap();
        }
    }
    let transient =
        h.db.query_opt_i64("SELECT COUNT(*) FROM episode_writes", ())
            .await
            .unwrap();
    assert_eq!(
        (transient, announced() - before),
        (Some(0), 0),
        "(in-between writes, announcements) from repeated reads of one unchanged episode"
    );
    assert_eq!(
        wake::owner_notice(&h.db, "proj-1", BRANCH).await.unwrap(),
        Some(settled)
    );
}
fn conflict_at(branch: &'static str) -> crate::orchestrator::conflict_wake::Observation<'static> {
    crate::orchestrator::conflict_wake::Observation {
        project_id: "proj-1",
        branch,
        source_head: "source",
        base_head: "base",
        paths: &[],
        detail: None,
    }
}
async fn nudges_during(future: impl std::future::Future<Output = ()>) -> i64 {
    use crate::merge_requests::merge_metrics::{measured, MergeAttempt};
    let attempt = MergeAttempt::begin(JOB);
    measured(attempt.clone(), future).await;
    attempt.record(Ok(()))["wake_requests"].as_i64().unwrap()
}
async fn count_episode_writes(h: &Harness) {
    h.db.execute_script(
        "CREATE TABLE episode_updates(id TEXT);
         CREATE TRIGGER count_episode_updates AFTER UPDATE ON branch_conflict_episodes
         BEGIN INSERT INTO episode_updates VALUES (NEW.id); END;",
    )
    .await
    .unwrap();
}
async fn episode_writes(h: &Harness) -> i64 {
    h.db.query_opt_i64("SELECT COUNT(*) FROM episode_updates", ())
        .await
        .unwrap()
        .unwrap()
}
async fn sweep_conflicts(h: &Harness) {
    crate::orchestrator::conflict_wake::sweep_undelivered_in(&h.orch, &h.db).await;
}
async fn seed_owner_session(h: &Harness, status: &str) {
    h.db.execute_script(format!(
        "INSERT INTO sessions(id,job_id,backend,status,created_at,updated_at)
           VALUES ('owner-session','{JOB}','claude','{status}',1,1);
         UPDATE jobs SET current_session_id='owner-session' WHERE id='{JOB}';
         UPDATE runs SET status='exited', session_id='owner-session' WHERE id='{RUN}';"
    ))
    .await
    .unwrap();
}
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn repeated_reads_of_a_settled_conflict_neither_nudge_nor_write() {
    use crate::merge_requests::{conflict_probe::CachedProbe, snapshot::ConflictObservation};
    use crate::orchestrator::conflict_wake as wake;
    let h = harness_or_skip!("episode_reads_are_inert");
    seed_owner_session(&h, "open").await;
    let read = || async {
        ConflictObservation {
            project_id: "proj-1".into(),
            repo_path: h.repo.to_string_lossy().into_owned(),
            branch: BRANCH.into(),
            target: "main".into(),
            source: h.tip(BRANCH),
            base: h.tip("main"),
            probe: CachedProbe::unknown("not computed".into()),
            provider_conflicting: true,
            ticket: wake::begin(&h.db, "proj-1", BRANCH).await.unwrap(),
            verified: Default::default(),
            verification_runs: Default::default(),
        }
        .settle(&h.orch, JOB)
        .await;
    };
    assert_eq!(
        nudges_during(read()).await,
        1,
        "the first read announces it"
    );
    count_episode_writes(&h).await;
    for state in ["queued", "undeliverable", "delivered"] {
        h.db.execute(
            "UPDATE branch_conflict_episodes SET delivery=?1, reason='kept'",
            (state,),
        )
        .await
        .unwrap();
        let written = episode_writes(&h).await;
        let nudged = nudges_during(async {
            for _ in 0..5 {
                read().await;
                wake::observe(&h.orch, &h.db, conflict_at(BRANCH))
                    .await
                    .unwrap();
            }
        })
        .await;
        assert_eq!(
            (nudged, episode_writes(&h).await - written),
            (0, 0),
            "(nudges, writes) from ten reads of a {state} episode"
        );
        assert_eq!(episode_state(&h).await, state);
    }
}
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn overlapping_first_reads_of_a_conflict_nudge_once() {
    use crate::orchestrator::conflict_wake as wake;
    let h = harness_or_skip!("episode_first_reads_overlap");
    seed_owner_session(&h, "open").await;
    let nudged = nudges_during(async {
        let reads = (0..6).map(|_| wake::observe(&h.orch, &h.db, conflict_at(BRANCH)));
        for read in futures_util::future::join_all(reads).await {
            read.unwrap();
        }
    })
    .await;
    assert_eq!(nudged, 1);
    assert_eq!(directs(&h).await.len(), 1);
}
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn the_sweep_announces_an_undeliverable_conflict_once_its_owner_can_run_again() {
    use crate::orchestrator::conflict_wake as wake;
    let h = harness_or_skip!("episode_reopened_owner");
    seed_owner_session(&h, "closed").await;
    wake::observe(&h.orch, &h.db, conflict_at(BRANCH))
        .await
        .unwrap();
    assert_eq!(episode_state(&h).await, "undeliverable");
    assert!(directs(&h).await.is_empty());
    count_episode_writes(&h).await;
    let refused = nudges_during(async {
        for _ in 0..3 {
            sweep_conflicts(&h).await;
        }
    })
    .await;
    assert_eq!((refused, episode_writes(&h).await), (0, 0));

    h.db.execute_script(format!(
        "INSERT INTO sessions(id,job_id,backend,parent_session_id,status,sequence,created_at,updated_at)
           VALUES ('reopened','{JOB}','claude','owner-session','open',2,2,2);
         UPDATE jobs SET current_session_id='reopened' WHERE id='{JOB}';"
    ))
    .await
    .unwrap();
    for (case, block, unblock) in [
        (
            "resolved issue",
            "UPDATE issues SET status='closed' WHERE id='issue-1'".to_string(),
            "UPDATE issues SET status='active' WHERE id='issue-1'".to_string(),
        ),
        (
            "merged pull request",
            format!(
                "INSERT INTO merge_requests(id,job_id,project_id,issue_id,title,source_branch,target_branch,status,opened_at,updated_at)
                 VALUES ('pr-owner','{JOB}','proj-1','issue-1','PR','{BRANCH}','main','merged',1,1)"
            ),
            "UPDATE merge_requests SET status='open' WHERE id='pr-owner'".to_string(),
        ),
    ] {
        h.db.execute(block, ()).await.unwrap();
        assert_eq!(nudges_during(sweep_conflicts(&h)).await, 0, "{case}");
        assert_eq!(episode_state(&h).await, "undeliverable", "{case}");
        h.db.execute(unblock, ()).await.unwrap();
    }
    assert_eq!(nudges_during(sweep_conflicts(&h)).await, 1);
    assert_ne!(episode_state(&h).await, "undeliverable");
    assert_eq!(directs(&h).await.len(), 1);
}
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn the_sweep_settles_a_conflict_whose_push_was_already_delivered() {
    use crate::orchestrator::conflict_wake as wake;
    let h = harness_or_skip!("episode_missed_receipt");
    seed_owner_session(&h, "open").await;
    wake::observe(&h.orch, &h.db, conflict_at(BRANCH))
        .await
        .unwrap();
    h.db.execute_script(format!(
        "UPDATE attention_pushes SET delivered_event_id='carried';
         UPDATE branch_conflict_episodes SET delivery='queued';
         UPDATE jobs SET head_turn='idle' WHERE id='{JOB}';"
    ))
    .await
    .unwrap();
    assert_eq!(nudges_during(sweep_conflicts(&h)).await, 0);
    assert_eq!(episode_state(&h).await, "delivered");
}
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn conflict_episode_close_retires_queued_notice_and_rejects_late_enqueue() {
    use crate::orchestrator::attention_push::{pending_deliverable_live, Boundary};
    use crate::orchestrator::conflict_wake as wake;
    let h = harness_or_skip!("episode_retire_queued");
    wake::observe(
        &h.orch,
        &h.db,
        wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "source",
            base_head: "base",
            paths: &[],
            detail: None,
        },
    )
    .await
    .unwrap();
    let (id, key) =
        h.db.query_one(
            "SELECT id,message_key FROM branch_conflict_episodes",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        pending_deliverable_live(&h.db, JOB, Boundary::Event)
            .await
            .unwrap()
            .len(),
        1
    );
    wake::clean(&h.orch, &h.db, "proj-1", BRANCH, "resolved", "base")
        .await
        .unwrap();
    assert!(pending_deliverable_live(&h.db, JOB, Boundary::Event)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        wake::enqueue_episode(&h.db, &id, JOB, "stale conflict", &key)
            .await
            .unwrap(),
        None,
        "a close that wins the transaction prevents a late enqueue"
    );
    assert_eq!(h.db.query_opt_i64(
        "SELECT COUNT(*) FROM attention_pushes WHERE key=?1 AND retired_at IS NOT NULL AND delivered_event_id IS NULL",
        (format!("direct:reconcile:{key}"),),
    ).await.unwrap(), Some(1), "retirement never fabricates consumption");
    wake::observe(
        &h.orch,
        &h.db,
        wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "source",
            base_head: "base",
            paths: &[],
            detail: None,
        },
    )
    .await
    .unwrap();
    let pending = pending_deliverable_live(&h.db, JOB, Boundary::Event)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1, "recurrence carries only the new episode");
    assert_ne!(pending[0].key, format!("direct:reconcile:{key}"));
    wake::resolved(&h.db, "proj-1", BRANCH).await.unwrap();
    assert!(
        pending_deliverable_live(&h.db, JOB, Boundary::Event)
            .await
            .unwrap()
            .is_empty(),
        "terminal PR closure retires queued notices too"
    );
}
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn conflict_episode_cached_child_session_does_not_wake_through_parent_hold() {
    let h = harness_or_skip!("episode_cached_parent_hold");
    h.commit(&h.branch_ws, BRANCH, "shared.txt", "original\nowner\n");
    h.advance_main("shared.txt", "original\nbase\n");
    h.db.execute_script(
        "CREATE TRIGGER fail_episode_enqueue BEFORE INSERT ON messages
         WHEN NEW.id LIKE 'reconcile:conflict-episode:%'
         BEGIN SELECT RAISE(ABORT, 'injected enqueue failure'); END;",
    )
    .await
    .unwrap();
    assert!(matches!(
        h.prepare(PreparationPurpose::OwnerCommit).await,
        Err(PreparationRefusal::Conflict(_))
    ));
    assert_eq!(episode_state(&h).await, "pending");
    h.db.execute_script(format!(
        "DROP TRIGGER fail_episode_enqueue;
         INSERT INTO jj_reconcile_items(intent_id,bookmark,status,updated_at,resolution_state,diagnostic_version)
         SELECT intent_id,'main','completed',2,'open',1 FROM jj_reconcile_items WHERE bookmark='{BRANCH}' LIMIT 1;"
    )).await.unwrap();
    assert!(matches!(
        h.prepare(PreparationPurpose::OwnerMerge).await,
        Err(PreparationRefusal::HeldByParentConflict(_))
    ));
    assert!(
        to(&directs(&h).await, RUN).is_empty(),
        "a cached child conflict cannot retry its wake while the parent holds it"
    );
    assert_eq!(episode_state(&h).await, "pending");
}

const REQUESTER: &str = "job-requester";

fn check_request(h: &Harness, named: &str, requester: &str) -> PreparationRequest {
    PreparationRequest::for_check_request(
        &h.orch,
        "proj-1",
        BRANCH,
        Some(JOB.to_string()),
        named.to_string(),
        Some(requester.to_string()),
    )
}

fn computed_allowances(h: &Harness) -> Vec<Option<Duration>> {
    replay_trace(&h.store)
        .into_iter()
        .filter_map(|observation| match observation {
            ReplayAdmissionObservation::Compute { allowance } => Some(allowance.duration()),
            _ => None,
        })
        .collect()
}

async fn held_check_notes(h: &Harness) -> Vec<String> {
    h.messages()
        .await
        .into_iter()
        .map(|(content, _)| content)
        .filter(|content| content.starts_with("[Check request without a verdict]"))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_check_requests_carry_computes_under_the_background_budget() {
    let mut h = harness_or_skip!("prep_check_request_budget");
    h.orch.automatic_compute_budget = cairn_core_base::jj::BACKGROUND_RECONCILE_BUDGET;
    h.commit(&h.branch_ws, BRANCH, "own.txt", "own\n");
    let base = h.advance_main("base.txt", "base\n");
    trace_replay(&h.store);
    let prepared = prepare_for_check_request(&h.orch, check_request(&h, "request 1", REQUESTER))
        .await
        .expect("the check request carries the branch");
    assert!(prepared.advanced);
    assert!(h.is_ancestor(&base, &prepared.head_after));
    assert_eq!(
        computed_allowances(&h),
        vec![Some(CHECK_REQUEST_COMPUTE_BUDGET)],
        "the detached computation had the background budget"
    );
    assert!(CHECK_REQUEST_COMPUTE_BUDGET > cairn_core_base::jj::BACKGROUND_RECONCILE_BUDGET);

    h.advance_main("base2.txt", "base\n");
    trace_replay(&h.store);
    h.prepare(PreparationPurpose::Check).await.unwrap();
    assert_eq!(
        computed_allowances(&h),
        vec![Some(cairn_core_base::jj::BACKGROUND_RECONCILE_BUDGET)]
    );
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_check_request_meets_a_future_cooldown_and_tries_again_once_it_ends() {
    let h = harness_or_skip!("prep_check_request_cooldown");
    h.commit(&h.branch_ws, BRANCH, "own.txt", "own\n");
    let base = h.advance_main("base.txt", "base\n");
    let head = h.tip(BRANCH);
    crate::orchestrator::base_advance::record_reconcile_timeout(
        &h.db,
        "proj-1",
        &h.store,
        BRANCH,
        &head,
        &base,
        "reconcile_timeout: injected",
    )
    .await
    .unwrap();

    let now = chrono::Utc::now().timestamp();
    let refusal = prepare_for_check_request(&h.orch, check_request(&h, "request 1", REQUESTER))
        .await
        .unwrap_err();
    let PreparationRefusal::OwnerTold {
        owner,
        refusal: held,
    } = &refusal
    else {
        panic!("a non-owner's cooldown says the owner was told: {refusal}");
    };
    let PreparationRefusal::Cooldown { retry_at, .. } = **held else {
        panic!("{held}");
    };
    assert!(
        retry_at > now,
        "the cooldown names a time ahead: {retry_at} <= {now}"
    );
    let text = refusal.to_string();
    assert!(text.contains(&unix_rfc3339(retry_at)), "{text}");
    assert!(text.contains(owner.as_str()), "{text}");
    assert!(
        !text.contains("The owner's `replay` action"),
        "a non-owner is not pointed at the owner's action: {text}"
    );
    let notes = held_check_notes(&h).await;
    assert_eq!(notes.len(), 1, "{notes:?}");
    assert!(notes[0].contains("request 1"), "{}", notes[0]);
    assert!(notes[0].contains(&unix_rfc3339(retry_at)), "{}", notes[0]);

    let own = prepare_for_check_request(&h.orch, check_request(&h, "request 2", JOB))
        .await
        .unwrap_err();
    assert!(
        matches!(own, PreparationRefusal::Cooldown { .. }),
        "the owner gets the cooldown itself: {own}"
    );
    prepare_for_check_request(&h.orch, check_request(&h, "request 3", REQUESTER))
        .await
        .unwrap_err();
    assert_eq!(held_check_notes(&h).await.len(), 1);

    h.db.execute(
        "UPDATE jj_reconcile_quarantines SET updated_at = updated_at - 7200",
        (),
    )
    .await
    .unwrap();
    let prepared = prepare_for_check_request(&h.orch, check_request(&h, "request 4", REQUESTER))
        .await
        .expect("after the cooldown the request tries again");
    assert!(prepared.advanced);
    assert!(h.is_ancestor(&base, &prepared.head_after));
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn concurrent_check_requests_share_one_preparation() {
    let h = harness_or_skip!("prep_check_request_shared");
    h.commit(&h.branch_ws, BRANCH, "own.txt", "own\n");
    h.advance_main("base.txt", "base\n");
    trace_replay(&h.store);
    starve_compute(&h.store, true);
    on_compute(
        &h.store,
        Box::new(|_| std::thread::sleep(Duration::from_millis(1500))),
    );
    let requests = ["rust-tests", "rust-lint", "migrations"].map(|suite| {
        let orch = h.orch.clone();
        let request = check_request(&h, suite, REQUESTER);
        cairn_common::task::spawn(async move { prepare_for_check_request(&orch, request).await })
    });
    let expected = CHECK_REQUEST_COMPUTE_BUDGET.max(h.orch.automatic_compute_budget);
    for request in requests {
        let refusal = request.await.unwrap().unwrap_err();
        let PreparationRefusal::OwnerTold { refusal: held, .. } = &refusal else {
            panic!("{refusal}");
        };
        let PreparationRefusal::TimedOut { budget, .. } = **held else {
            panic!("every suite shares the one timeout, not its cooldown: {held}");
        };
        assert_eq!(
            budget, expected,
            "the timeout names the budget it ran under"
        );
        assert!(
            refusal
                .to_string()
                .contains(&format!("exceeded its {}s budget", expected.as_secs())),
            "{refusal}"
        );
    }
    starve_compute(&h.store, false);
    assert_eq!(computed_allowances(&h).len(), 1, "one preparation ran");
    assert_eq!(
        held_check_notes(&h).await.len(),
        1,
        "the owner is told once"
    );
}

fn shared_key() -> SharedPreparationKey {
    ("proj-1".into(), BRANCH.into(), Some(JOB.into()))
}

fn refused(why: &str) -> Result<PreparedBranch, PreparationRefusal> {
    Err(PreparationRefusal::Repository(why.to_string()))
}

#[tokio::test]
async fn a_cancelled_sole_waiter_leaves_no_shared_preparation() {
    let shared = Arc::new(SharedPreparations::default());
    let waiter = {
        let shared = shared.clone();
        cairn_common::task::spawn(async move {
            shared_preparation(&shared, shared_key(), std::future::pending).await
        })
    };
    while shared.lock().unwrap().is_empty() {
        tokio::task::yield_now().await;
    }
    waiter.abort();
    assert!(waiter.await.unwrap_err().is_cancelled());
    assert!(
        shared.lock().unwrap().is_empty(),
        "the abandoned entry leaked"
    );
}

#[tokio::test]
async fn an_arrival_after_settlement_prepares_again() {
    let shared = SharedPreparations::default();
    let first = shared_preparation(&shared, shared_key(), || async { refused("first") }).await;
    assert!(shared.lock().unwrap().is_empty(), "a settled entry stayed");
    let second = shared_preparation(&shared, shared_key(), || async { refused("second") }).await;
    assert!(matches!(first, Err(PreparationRefusal::Repository(why)) if why == "first"));
    assert!(
        matches!(second, Err(PreparationRefusal::Repository(why)) if why == "second"),
        "the later arrival prepared again"
    );
}

fn review_capture(carry: CarryPolicy) -> PreparationRequest {
    PreparationRequest {
        capturing_review_of: Some(JOB.to_string()),
        carry_policy: carry,
        ..PreparationRequest::for_check("proj-1", BRANCH, Some(JOB.to_string()))
    }
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_handed_off_wave_declines_a_carry_that_leaves_its_patch_unchanged() {
    let h = harness_or_skip!("prep_declined_unchanged");
    let head = h.commit(&h.branch_ws, BRANCH, "own.txt", "mine\n");
    let judged = prepare_branch(&h.orch, review_capture(CarryPolicy::WhenPatchChanges))
        .await
        .unwrap_or_else(|refusal| panic!("a head on its base is judged as is: {refusal}"));
    assert_eq!(judged.head_after, head);
    assert!(!judged.advanced && judged.declined_carry.is_none());
    let onto = h.advance_main("incoming.txt", "theirs\n");

    let launch = crate::orchestrator::session::capture_launch_branch(
        &h.orch, &h.db, "proj-1", &h.repo, JOB, BRANCH, None,
    )
    .await
    .expect("a managed branch with a proven default-branch fork");
    assert_eq!(launch.base_ref, "main");
    assert_eq!(launch.base, judged.base_commit);
    assert_eq!(launch.head, head);
    assert_eq!(h.tip(BRANCH), head);

    let declined = prepare_branch(&h.orch, review_capture(CarryPolicy::WhenPatchChanges))
        .await
        .unwrap_or_else(|refusal| panic!("a disjoint base replays cleanly: {refusal}"));
    assert!(!declined.advanced);
    assert_eq!(declined.head_after, head);
    assert_eq!(h.tip(BRANCH), head, "a declined carry installs nothing");
    assert_eq!(
        (declined.base_commit.as_str(), declined.tree.as_str()),
        (judged.base_commit.as_str(), judged.tree.as_str()),
        "the head is judged at the coordinate its previous wave judged"
    );
    assert!(
        declined.pinned_base,
        "its base is deliberately behind the live base"
    );
    assert_eq!(
        declined
            .declined_carry
            .as_ref()
            .map(|declined| declined.onto_base.as_str()),
        Some(onto.as_str())
    );

    let carried = prepare_branch(&h.orch, review_capture(CarryPolicy::Always))
        .await
        .unwrap_or_else(|refusal| panic!("the carry installs before handoff: {refusal}"));
    assert!(carried.advanced && carried.declined_carry.is_none());
    assert_eq!(carried.base_commit, onto);
    assert_ne!(h.tip(BRANCH), head);
    assert_eq!(
        crate::orchestrator::session::capture_launch_branch(
            &h.orch,
            &h.db,
            "proj-1",
            &h.repo,
            JOB,
            BRANCH,
            Some(&head),
        )
        .await,
        Some(launch),
        "the captured preparation head wins over a later bookmark"
    );

    h.db.execute(
        "UPDATE jobs SET base_branch=?1 WHERE id=?2",
        (MAIN_LINE, JOB),
    )
    .await
    .unwrap();
    assert!(
        crate::orchestrator::session::capture_launch_branch(
            &h.orch, &h.db, "proj-1", &h.repo, JOB, BRANCH, None,
        )
        .await
        .is_none(),
        "an unrelated integration branch is ineligible even when it points at the same tip"
    );

    h.db.execute("UPDATE jobs SET base_branch=NULL WHERE id=?1", (JOB,))
        .await
        .unwrap();
    h.set_bookmark("main", &judged.base_commit);
    super::testing::git(&h.repo, &["remote", "add", "origin", "/fixture/origin"]);
    super::testing::git(&h.repo, &["update-ref", "refs/remotes/origin/main", &onto]);
    cairn_core_base::jj::import_git_with_remote_authority(&h.jj, &h.store, "main").unwrap();
    assert_eq!(h.tip("main"), judged.base_commit, "the local default lags");
    let behind = crate::orchestrator::session::capture_launch_branch(
        &h.orch, &h.db, "proj-1", &h.repo, JOB, BRANCH, None,
    )
    .await
    .unwrap();
    assert_eq!(behind.base, onto, "the launch forks from main@origin");
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_handed_off_wave_carries_when_the_base_changes_its_patch() {
    let h = harness_or_skip!("prep_declined_changed");
    let lines: Vec<String> = (1..=10).map(|n| n.to_string()).collect();
    let file = |edit: &dyn Fn(&mut Vec<String>)| {
        let mut lines = lines.clone();
        edit(&mut lines);
        lines
            .iter()
            .map(|line| format!("{line}\n"))
            .collect::<String>()
    };
    let start = h.advance_main("long.txt", &file(&|_| {}));
    h.set_bookmark(BRANCH, &start);
    let head = h.commit(
        &h.branch_ws,
        BRANCH,
        "long.txt",
        &file(&|lines| lines[9] = "ten".into()),
    );
    let onto = h.advance_main("long.txt", &file(&|lines| lines[6] = "seven".into()));

    let carried = prepare_branch(&h.orch, review_capture(CarryPolicy::WhenPatchChanges))
        .await
        .unwrap_or_else(|refusal| panic!("non-overlapping edits replay cleanly: {refusal}"));
    assert!(carried.advanced, "a changed patch carries");
    assert!(carried.declined_carry.is_none());
    assert_eq!(carried.base_commit, onto);
    assert_ne!(h.tip(BRANCH), head);
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_handed_off_wave_still_conflicts_and_carries_an_unreadable_comparison() {
    let h = harness_or_skip!("prep_declined_conflict");
    let head = h.commit(&h.branch_ws, BRANCH, "shared.txt", "original\nX\n");
    h.advance_main("shared.txt", "original\nA\n");
    match prepare_branch(&h.orch, review_capture(CarryPolicy::WhenPatchChanges)).await {
        Err(PreparationRefusal::Conflict(conflict)) => assert_eq!(conflict.head, head),
        Ok(_) => panic!("a conflicting base cannot be judged as handed off"),
        Err(refusal) => panic!("the conflict is reported: {refusal}"),
    }
    assert_eq!(h.tip(BRANCH), head);

    let h = harness_or_skip!("prep_declined_unreadable");
    let head = h.commit(&h.branch_ws, BRANCH, "own.txt", "mine\n");
    h.advance_main("incoming.txt", "theirs\n");
    patch_compare_budgets()
        .lock()
        .unwrap()
        .insert(h.store.clone(), Duration::ZERO);
    let carried = prepare_branch(&h.orch, review_capture(CarryPolicy::WhenPatchChanges))
        .await
        .unwrap_or_else(|refusal| panic!("a disjoint base replays cleanly: {refusal}"));
    assert!(carried.advanced, "an unreadable comparison carries");
    assert_ne!(h.tip(BRANCH), head);
    let recorded =
        h.db.query_text(
            "SELECT outcome FROM replay_comparisons WHERE bookmark = ?1 ORDER BY rowid DESC \
             LIMIT 1",
            (BRANCH.to_string(),),
        )
        .await
        .unwrap();
    assert_eq!(
        recorded.as_deref(),
        Some("unreadable"),
        "the install records the comparison that authorized it, not a later reading"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_base_that_moves_during_a_decline_is_prepared_again() {
    let h = harness_or_skip!("prep_declined_raced");
    let head = h.commit(&h.branch_ws, BRANCH, "shared.txt", "original\nX\n");
    h.advance_main("incoming.txt", "theirs\n");
    let (jj, main_ws, store) = (h.jj.clone(), h.main_ws.clone(), h.store.clone());
    let mut moved = false;
    on_compute(
        &h.store,
        Box::new(move |_| {
            if std::mem::replace(&mut moved, true) {
                return;
            }
            let _ = cairn_core_base::jj::update_stale(&jj, &main_ws);
            std::fs::write(main_ws.join("shared.txt"), "original\nA\n").unwrap();
            cairn_core_base::jj::seal(&jj, &main_ws, "edit shared.txt", None).unwrap();
            let tip = cairn_core_base::jj::bookmark_commit(&jj, &store, MAIN_LINE).unwrap();
            jj.run(
                &store,
                &[
                    "bookmark",
                    "set",
                    "main",
                    "-r",
                    &tip,
                    "--allow-backwards",
                    "--ignore-working-copy",
                ],
                "move main",
            )
            .unwrap();
        }),
    );
    match prepare_branch(&h.orch, review_capture(CarryPolicy::WhenPatchChanges)).await {
        Err(PreparationRefusal::Conflict(conflict)) => assert_eq!(conflict.head, head),
        Ok(prepared) => panic!(
            "a base that moved during the decline was judged clean: {:?}",
            prepared.declined_carry
        ),
        Err(refusal) => panic!("the moved base's conflict is reported: {refusal}"),
    }
    assert_eq!(h.tip(BRANCH), head);
}

#[tokio::test]
async fn preparation_futures_stay_small() {
    use crate::execution::checks::write_check_stack_headroom::assert_state;
    use crate::runs::branch::{CapturePurpose, RevisionAuthority, TypedRevision};

    // WHY: Debug future layouts differ by platform; these ceilings guard stack usage, not exact sizes.
    const CAPTURE_STATE: usize = 528;
    const PREPARE_FOR_CHECK_REQUEST_STATE: usize = 2368;
    const PREPARE_STATE: usize = 2304;
    const UNOBSERVED_STATE: usize = 2944;
    const PREPARE_IN_STATE: usize = 1216;
    const ATTEMPT_STATE: usize = 5760;
    let (_root, orch) = crate::execution::checks::requests::testing::row_fixture().await;
    let branch = "agent/proj-7-builder-0";
    let request = PreparationRequest::for_check_request(
        &orch,
        "p",
        branch,
        Some("j".to_string()),
        "size-only".to_string(),
        None,
    );
    let revision = TypedRevision {
        project_id: "p".into(),
        project_path: PathBuf::from("/unused"),
        default_branch: "main".into(),
        requested: branch.into(),
        authority: RevisionAuthority::Managed {
            branch: branch.into(),
            owner_job_id: Some("j".into()),
        },
    };
    assert_state(
        "capture_revision",
        CAPTURE_STATE,
        &crate::runs::branch::capture_revision(
            &orch,
            revision,
            PathBuf::from("/unused"),
            CapturePurpose::CheckRequest {
                named: "size-only".into(),
                requester_job_id: None,
            },
        ),
    );
    assert_state(
        "prepare_for_check_request",
        PREPARE_FOR_CHECK_REQUEST_STATE,
        &prepare_for_check_request(&orch, request.clone()),
    );
    assert_state(
        "prepare_branch",
        PREPARE_STATE,
        &prepare_branch(&orch, request.clone()),
    );
    assert_state(
        "prepare_branch_unobserved",
        UNOBSERVED_STATE,
        &prepare_branch_unobserved(&orch, request.clone()),
    );
    let db = orch.db.local.clone();
    let context = Context {
        orch: &orch,
        db: &db,
        shared_db: db.clone(),
        observation_ticket: std::sync::atomic::AtomicI64::new(0),
        jj: cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir),
        store: PathBuf::from("/unused"),
        repo_path: "/unused".into(),
        request: &request,
        compute_budget: orch.automatic_compute_budget,
        detached_budget: orch.automatic_compute_budget,
        owned: std::sync::Mutex::new(None),
        pinned: std::sync::Mutex::new(None),
        recorded: std::sync::atomic::AtomicBool::new(false),
        fenced_here: std::sync::Mutex::new(None),
        held_by_batch: std::sync::Mutex::new(None),
        compared: std::sync::Mutex::new(None),
        started: std::time::Instant::now(),
        cost: std::sync::Mutex::new(AttemptCost::default()),
    };
    assert_state("prepare_in", PREPARE_IN_STATE, &prepare_in(&context));
    assert_state(
        "Context::attempt",
        ATTEMPT_STATE,
        &context.attempt(1, Settlement::default()),
    );
}
