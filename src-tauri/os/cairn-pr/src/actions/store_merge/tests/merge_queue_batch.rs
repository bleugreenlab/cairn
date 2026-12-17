//! A merge-queue batch's sealed candidate, end to end on a store backed by a
//! bare origin: sealed in the project store's own Git repository, accepted by
//! execution's submission seam, published exactly as sealed, refused or stale
//! with origin untouched, and settled by landing recovery by exact identity.

use super::*;
use crate::actions::default_landing::{
    land_merge_queue_batch, merge_queue_pin_ref, merge_queue_testing::seal_members,
    pin_merge_queue_candidate, publication_outcome, BatchPublication,
};
use cairn_core::internal::orchestrator::merge_queue::seal::SealedCandidate;
use cairn_core::merge_requests::landing_journal::batch_publication_pending;
use cairn_db::storage::merge_queue as queue;

const PROJECT: &str = "proj-1";
const DISABLED: &str = r#"{"version":1,"state":"disabled"}"#;
const ENABLED: &str = r#"{"version":1,"state":"enabled","approval_enrollment_id":"phone"}"#;
const CONFIG: &str = "checks:
  lint:
    command: \"true\"
    when: review
landing:
  identifiers:
    migration: { kind: numbered-file, directory: migrations }
";

/// A project whose base carries the queue's config and one numbered
/// migration, with a disabled base-merge policy, a trusted contract, and a
/// real git client (recovery releases pins through it).
async fn fixture(bin: &str) -> MergeFixture {
    let fx = setup_clean_merge_seeded(
        bin,
        cairn_core::internal::services::RealGitClient,
        &[
            (".cairn/config.yaml", CONFIG),
            ("migrations/0001_init.sql", "SELECT 1;\n"),
        ],
    )
    .await;
    set_policy(&fx, DISABLED).await;
    cairn_core::projects::library_trust::trust_for_test(&fx.orch.db.local, PROJECT).await;
    fx.orch
        .db
        .local
        .execute_script(
            "INSERT INTO issues (id, project_id, number, title, status, progress, attention, created_at, updated_at)
               VALUES ('issue-a', 'proj-1', 11, 'A', 'active', 'idle', 'none', 1, 1),
                      ('issue-b', 'proj-1', 12, 'B', 'active', 'idle', 'none', 1, 1);",
        )
        .await
        .unwrap();
    fx
}

async fn set_policy(fx: &MergeFixture, policy: &str) {
    fx.orch
        .db
        .local
        .execute(
            "UPDATE projects SET human_base_merge_policy = ?1 WHERE id = ?2",
            params![policy, PROJECT],
        )
        .await
        .unwrap();
}

fn repo(fx: &MergeFixture) -> String {
    fx._proj.path().to_string_lossy().into_owned()
}

fn base(fx: &MergeFixture) -> String {
    cairn_core::internal::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap()
}

fn origin_main(fx: &MergeFixture) -> String {
    git_stdout(&fx.origin_path, &["rev-parse", "main"])
}

fn origin_tree(fx: &MergeFixture) -> String {
    git_stdout(&fx.origin_path, &["rev-parse", "main^{tree}"])
}

/// A member head: `parent` with `files` set, written into the project
/// repository through a side index, as an agent's branch head would be.
fn head_on(fx: &MergeFixture, parent: &str, files: &[(&str, &str)]) -> String {
    let repo = fx._proj.path();
    let index = tempfile::tempdir().unwrap();
    let index = index.path().join("index");
    let plumb = |args: &[&str], input: Option<&str>| -> String {
        use std::io::Write as _;
        let mut child = cairn_core::internal::env::git()
            .args(args)
            .env("GIT_INDEX_FILE", &index)
            .env("GIT_AUTHOR_NAME", "A")
            .env("GIT_AUTHOR_EMAIL", "a@e.com")
            .env("GIT_COMMITTER_NAME", "A")
            .env("GIT_COMMITTER_EMAIL", "a@e.com")
            .current_dir(repo)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input.unwrap_or_default().as_bytes())
            .unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success(), "git {args:?} failed");
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    };
    plumb(&["read-tree", parent], None);
    for (file, content) in files {
        let blob = plumb(&["hash-object", "-w", "--stdin"], Some(content));
        plumb(
            &[
                "update-index",
                "--add",
                "--cacheinfo",
                &format!("100644,{blob},{file}"),
            ],
            None,
        );
    }
    let tree = plumb(&["write-tree"], None);
    plumb(&["commit-tree", &tree, "-p", parent, "-m", "member"], None)
}

fn entry(issue: &str, head: &str) -> queue::NewEntry {
    queue::NewEntry {
        project_id: PROJECT.into(),
        issue_id: issue.into(),
        branch: format!("agent/{issue}"),
        head_sha: head.into(),
        authorization_ref: format!("auth-{issue}"),
        priority: queue::EntryPriority::Ordinary,
        risk_tier: queue::RiskTier::Ordinary,
        risk_reason: None,
        scope_json: None,
        reentry_of: None,
        fix_round: 0,
        publication_id: None,
        execution_id: None,
        node_id: None,
        submission_id: None,
        now_ms: 1,
    }
}

/// Check in one head per `(issue, files)`, batch them on `main`, seal them
/// in the project store's Git repository, and record the seal on the batch.
async fn sealed_batch(
    fx: &MergeFixture,
    members: &[(&str, &[(&str, &str)])],
) -> (queue::QueueBatch, SealedCandidate) {
    let db = &fx.orch.db.local;
    let base = base(fx);
    let mut heads = Vec::new();
    for (issue, files) in members {
        let head = head_on(fx, &base, files);
        let queue::CheckIn::Inserted(id) = queue::check_in(db, &entry(issue, &head)).await.unwrap()
        else {
            panic!("{issue} checks in");
        };
        heads.push((id, head));
    }
    let queue::BatchAssembly::Created(batch_id) = queue::create_batch(
        db,
        &queue::NewBatch {
            project_id: PROJECT.into(),
            pool: queue::Pool::H,
            purpose: queue::BatchPurpose::Ordinary,
            parent_batch_id: None,
            incident_ref: None,
            base_sha: base.clone(),
            entry_ids: heads.iter().map(|(id, _)| id.clone()).collect(),
            now_ms: 2,
        },
    )
    .await
    .unwrap() else {
        panic!("the batch assembles");
    };
    let members: Vec<(&str, &str)> = heads
        .iter()
        .map(|(id, head)| (id.as_str(), head.as_str()))
        .collect();
    let sealed = seal_members(&fx._proj.path().join(".git"), &base, &members);
    let batch = queue::get_batch(db, &batch_id).await.unwrap().unwrap();
    assert!(matches!(
        queue::seal_candidate(
            db,
            &batch_id,
            batch.claim_generation,
            &sealed.candidate_sha,
            &sealed.tree_oid,
            &sealed.sealed_json(),
            3,
        )
        .await
        .unwrap(),
        queue::Fenced::Applied { .. }
    ));
    let batch = queue::get_batch(db, &batch_id).await.unwrap().unwrap();
    (batch, sealed)
}

const TWO: &[(&str, &[(&str, &str)])] = &[
    ("issue-a", &[("a.rs", "a\n")]),
    ("issue-b", &[("b.rs", "b\n")]),
];

async fn land(
    fx: &MergeFixture,
    batch: &queue::QueueBatch,
    sealed: &SealedCandidate,
) -> BatchPublication {
    land_merge_queue_batch(&fx.orch, PROJECT, batch, sealed)
        .await
        .expect("the publication reaches an outcome")
}

fn pinned(fx: &MergeFixture, reference: &str) -> bool {
    cairn_core::internal::env::git()
        .args(["rev-parse", "--verify", "--quiet", reference])
        .current_dir(fx._proj.path())
        .status()
        .unwrap()
        .success()
}

/// Finding 3: a candidate sealed with `git commit-tree` into the project
/// store's Git repository, and pinned there, is accepted by the real
/// submission seam, whose tree check (`jj logical_tree_hash`) reads the
/// sealed tree with no import into the jj store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_candidate_sealed_in_the_store_is_accepted_by_execution_with_its_sealed_tree() {
    use cairn_core::internal::execution::checks::requests::{
        submit_merge_queue_batch, MergeQueueBatchSubmission, MergeQueueIsolation, SealedLane,
    };
    let Some(bin) = jj_bin() else { return };
    let fx = fixture(&bin).await;
    let (batch, sealed) = sealed_batch(&fx, TWO).await;
    assert_eq!(sealed.members.len(), 2);
    pin_merge_queue_candidate(&repo(&fx), &batch.id, &sealed.candidate_sha).unwrap();
    pin_merge_queue_candidate(&repo(&fx), &batch.id, &sealed.candidate_sha)
        .expect("pinning the same candidate again is a no-op");
    assert!(pin_merge_queue_candidate(&repo(&fx), &batch.id, &base(&fx)).is_err());
    assert_eq!(
        cairn_core::internal::jj::logical_tree_hash(&fx.jj, &fx.store, &sealed.candidate_sha)
            .unwrap(),
        sealed.tree_oid
    );
    let filed = submit_merge_queue_batch(
        &fx.orch,
        MergeQueueBatchSubmission {
            batch_id: batch.id.clone(),
            project_id: PROJECT.into(),
            candidate_sha: sealed.candidate_sha.clone(),
            tree_oid: sealed.tree_oid.clone(),
            recovery: false,
            isolation: MergeQueueIsolation::Shared,
            sealed_lanes: vec![SealedLane {
                lane_key: "lint".into(),
                suite: "lint".into(),
                selection: cairn_core::internal::execution::selection::RequestedSelection::Full,
                executor: None,
            }],
        },
    )
    .await
    .expect("execution accepts the sealed candidate");
    assert_eq!(filed.keys().collect::<Vec<_>>(), ["lint"]);
}

/// A two-member chain lands exactly: origin's and the store's `main` are the
/// candidate, its tree is the sealed tree, and the outcome is journaled.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_sealed_chain_lands_as_the_exact_candidate() {
    let Some(bin) = jj_bin() else { return };
    let fx = fixture(&bin).await;
    let base = base(&fx);
    let (batch, sealed) = sealed_batch(&fx, TWO).await;
    let BatchPublication::Landed {
        landed_sha,
        publication_id,
    } = land(&fx, &batch, &sealed).await
    else {
        panic!("the batch lands");
    };
    assert_eq!(landed_sha, sealed.candidate_sha);
    assert_eq!(origin_main(&fx), sealed.candidate_sha);
    assert_eq!(origin_tree(&fx), sealed.tree_oid);
    assert_eq!(
        git_stdout(
            &fx.origin_path,
            &["rev-parse", &format!("{}~2", sealed.candidate_sha)]
        ),
        base,
        "the chain is published as sealed, one commit per member"
    );
    assert_eq!(base_now(&fx), sealed.candidate_sha);
    assert!(publication_id.starts_with("mq-"));
    assert!(!pinned(
        &fx,
        &format!("refs/cairn/landing/{publication_id}")
    ));
    assert!(pinned(&fx, &merge_queue_pin_ref(&batch.id)));
    assert!(!batch_publication_pending(&fx.orch.db.local, &batch.id)
        .await
        .unwrap());
    let states = fx
        .orch
        .db
        .local
        .query_opt_text(
            "SELECT group_concat(state, ',') FROM (SELECT state FROM merge_attempt_events
              WHERE attempt_id = ?1 ORDER BY sequence)",
            params![publication_id.as_str()],
        )
        .await
        .unwrap();
    assert_eq!(states.as_deref(), Some("executing,succeeded"));
}

fn base_now(fx: &MergeFixture) -> String {
    base(fx)
}

/// Origin advanced past the base outside Cairn: the leased push is refused
/// and the batch is stale, with origin exactly where it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_batch_whose_origin_moved_is_stale_and_origin_is_unchanged() {
    let Some(bin) = jj_bin() else { return };
    let fx = fixture(&bin).await;
    let (batch, sealed) = sealed_batch(&fx, TWO).await;
    let moved = push_main_outside_cairn(&fx, "outside.rs");
    assert!(matches!(
        land(&fx, &batch, &sealed).await,
        BatchPublication::Stale(_)
    ));
    assert_eq!(origin_main(&fx), moved);
    assert!(!batch_publication_pending(&fx.orch.db.local, &batch.id)
        .await
        .unwrap());
}

/// A policy that requires approval by the time of the push refuses the
/// batch before anything is sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_policy_flip_after_sealing_refuses_the_batch_with_no_push() {
    let Some(bin) = jj_bin() else { return };
    let fx = fixture(&bin).await;
    let base = base(&fx);
    let (batch, sealed) = sealed_batch(&fx, TWO).await;
    set_policy(&fx, ENABLED).await;
    assert!(matches!(
        land(&fx, &batch, &sealed).await,
        BatchPublication::Refused(_)
    ));
    assert_eq!(origin_main(&fx), base);
    assert!(!batch_publication_pending(&fx.orch.db.local, &batch.id)
        .await
        .unwrap());
}

/// Hold `main`'s reservation from another task (reservations belong to the
/// task that takes them), so a landing started now waits on it, and check the
/// landing is waiting there (past every check made before it). Dropping the
/// answer releases the reservation.
async fn waiting_on_reservation<F: std::future::Future + Unpin>(
    fx: &MergeFixture,
    landing: &mut F,
) -> impl Sized {
    let (held_tx, held_rx) = tokio::sync::oneshot::channel::<()>();
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let (orch, store) = (fx.orch.clone(), fx.store.clone());
    cairn_common::task::spawn(async move {
        let hold = orch
            .reserve_branches(
                &store,
                &["main"],
                "test: hold main",
                std::time::Duration::from_secs(5),
            )
            .await
            .unwrap();
        let _ = held_tx.send(());
        let _ = released.await;
        drop(hold);
    });
    held_rx.await.unwrap();
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(500), landing)
            .await
            .is_err(),
        "the landing waits on the held reservation"
    );
    release
}

async fn batch_wait(fx: &MergeFixture, batch: &queue::QueueBatch) -> Option<queue::BatchWait> {
    queue::get_batch(&fx.orch.db.local, &batch.id)
        .await
        .unwrap()
        .unwrap()
        .wait
}

/// A policy that requires approval by the time the landing is admitted,
/// after it waited for the target's reservation, refuses the batch with
/// origin unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_policy_flip_while_the_landing_waits_refuses_the_batch_with_no_push() {
    let Some(bin) = jj_bin() else { return };
    let fx = fixture(&bin).await;
    let base = base(&fx);
    let (batch, sealed) = sealed_batch(&fx, TWO).await;
    let landing = land(&fx, &batch, &sealed);
    tokio::pin!(landing);
    let hold = waiting_on_reservation(&fx, &mut landing).await;
    set_policy(&fx, ENABLED).await;
    drop(hold);
    assert!(matches!(landing.await, BatchPublication::Refused(_)));
    assert_eq!(origin_main(&fx), base);
    assert_eq!(batch_wait(&fx, &batch).await, None);
}

/// A member withdrawn while the landing waits for the target's reservation
/// refuses the batch at admission with origin unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_withdrawal_while_the_landing_waits_refuses_the_batch_with_no_push() {
    let Some(bin) = jj_bin() else { return };
    let fx = fixture(&bin).await;
    let base = base(&fx);
    let (batch, sealed) = sealed_batch(&fx, TWO).await;
    let landing = land(&fx, &batch, &sealed);
    tokio::pin!(landing);
    let hold = waiting_on_reservation(&fx, &mut landing).await;
    let withdrawn = &sealed.members[1].entry_id;
    assert_eq!(
        queue::withdraw(
            &fx.orch.db.local,
            withdrawn,
            queue::WithdrawReason::FilerRequested,
            9
        )
        .await
        .unwrap(),
        queue::Withdrawal::Withdrawn {
            live_batch: Some(batch.id.clone())
        }
    );
    drop(hold);
    let BatchPublication::Refused(why) = landing.await else {
        panic!("a withdrawn member refuses the batch");
    };
    assert!(why.contains(withdrawn.as_str()), "{why}");
    assert_eq!(origin_main(&fx), base);
}

/// A withdrawal after the batch was admitted to publication is ordered after
/// it: the member stays, the withdrawal says its landing is in flight, and
/// the batch lands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_withdrawal_after_admission_is_ordered_after_the_publication() {
    let Some(bin) = jj_bin() else { return };
    let fx = fixture(&bin).await;
    let (batch, sealed) = sealed_batch(&fx, TWO).await;
    let (reached_tx, reached_rx) = std::sync::mpsc::channel::<()>();
    let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
    publication_barrier::set(&fx.store, move || {
        let _ = reached_tx.send(());
        let _ = go_rx.recv();
    });
    let withdrawing = {
        let (orch, entry) = (fx.orch.clone(), sealed.members[0].entry_id.clone());
        cairn_common::task::spawn(async move {
            tokio::task::spawn_blocking(move || reached_rx.recv())
                .await
                .unwrap()
                .unwrap();
            let withdrawal = queue::withdraw(
                &orch.db.local,
                &entry,
                queue::WithdrawReason::FilerRequested,
                9,
            )
            .await
            .unwrap();
            let _ = go_tx.send(());
            withdrawal
        })
    };
    let published = land(&fx, &batch, &sealed).await;
    publication_barrier::clear(&fx.store);
    assert_eq!(
        withdrawing.await.unwrap(),
        queue::Withdrawal::Publishing {
            batch_id: batch.id.clone()
        }
    );
    assert!(matches!(published, BatchPublication::Landed { .. }));
    assert_eq!(origin_main(&fx), sealed.candidate_sha);
    assert_eq!(
        batch_wait(&fx, &batch).await,
        Some(queue::BatchWait::Publishing)
    );
}

/// A member whose entry no longer names the head it was sealed from refuses
/// the batch before anything is sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_member_whose_head_changed_refuses_the_batch() {
    let Some(bin) = jj_bin() else { return };
    let fx = fixture(&bin).await;
    let base = base(&fx);
    let (batch, sealed) = sealed_batch(&fx, TWO).await;
    fx.orch
        .db
        .local
        .execute(
            "UPDATE merge_queue_entries SET head_sha = ?1 WHERE id = ?2",
            params!["f".repeat(40), sealed.members[1].entry_id.as_str()],
        )
        .await
        .unwrap();
    let BatchPublication::Refused(why) = land(&fx, &batch, &sealed).await else {
        panic!("a changed head refuses the batch");
    };
    assert!(why.contains(&sealed.members[1].entry_id), "{why}");
    assert_eq!(origin_main(&fx), base);
}

/// Origin took the candidate but its acknowledgement was lost: the outcome
/// is unknown and pending, recovery records it landed from origin's target,
/// and a second pass finds nothing to settle.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_lost_acknowledgement_is_recovered_as_landed_once() {
    use cairn_core::merge_requests::resolution::LandingRecovery;
    let Some(bin) = jj_bin() else { return };
    let fx = fixture(&bin).await;
    let (batch, sealed) = sealed_batch(&fx, TWO).await;
    publication_outcome::inject(
        &fx.store,
        publication_outcome::Injected::AcknowledgementLost,
    );
    let BatchPublication::Unknown { publication_id, .. } = land(&fx, &batch, &sealed).await else {
        panic!("a lost acknowledgement is an unknown outcome");
    };
    assert_eq!(origin_main(&fx), sealed.candidate_sha, "origin took it");
    assert!(pinned(&fx, &format!("refs/cairn/landing/{publication_id}")));
    assert!(batch_publication_pending(&fx.orch.db.local, &batch.id)
        .await
        .unwrap());

    let recovered = crate::actions::landing_record::reconcile_pending_landings(&fx.orch).await;
    assert_eq!(
        recovered,
        vec![LandingRecovery::Recorded(sealed.candidate_sha.clone())]
    );
    assert!(!batch_publication_pending(&fx.orch.db.local, &batch.id)
        .await
        .unwrap());
    assert!(!pinned(
        &fx,
        &format!("refs/cairn/landing/{publication_id}")
    ));
    assert!(
        crate::actions::landing_record::reconcile_pending_landings(&fx.orch)
            .await
            .is_empty(),
        "a settled publication is not settled again"
    );
}

/// An unknown outcome origin never took settles as not landed, and its pin
/// is released.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_unknown_publication_origin_never_took_settles_not_landed() {
    use cairn_core::merge_requests::resolution::LandingRecovery;
    let Some(bin) = jj_bin() else { return };
    let fx = fixture(&bin).await;
    let base = base(&fx);
    let (batch, sealed) = sealed_batch(&fx, TWO).await;
    publication_outcome::inject(&fx.store, publication_outcome::Injected::UnknownUnsent);
    let BatchPublication::Unknown { publication_id, .. } = land(&fx, &batch, &sealed).await else {
        panic!("the outcome is unknown");
    };
    assert_eq!(origin_main(&fx), base);
    let recovered = crate::actions::landing_record::reconcile_pending_landings(&fx.orch).await;
    assert!(
        matches!(recovered.as_slice(), [LandingRecovery::NotLanded(_)]),
        "{recovered:?}"
    );
    assert!(!pinned(
        &fx,
        &format!("refs/cairn/landing/{publication_id}")
    ));
    assert!(!batch_publication_pending(&fx.orch.db.local, &batch.id)
        .await
        .unwrap());
    assert_eq!(
        batch_wait(&fx, &batch).await,
        None,
        "settled not landed, the batch's admission is released in the same pass"
    );
}

/// Admit `batch` to publication as `attempt`, as a landing does just before
/// it journals its intent.
async fn admit(
    fx: &MergeFixture,
    batch: &queue::QueueBatch,
    sealed: &SealedCandidate,
    attempt: &str,
) {
    let members = sealed
        .members
        .iter()
        .map(|member| (member.entry_id.clone(), member.head_sha.clone()))
        .collect();
    assert!(matches!(
        queue::admit_publication(
            &fx.orch.db.local,
            &batch.id,
            attempt,
            members,
            std::sync::Arc::new(|_| Ok(())),
            8,
        )
        .await
        .unwrap(),
        queue::PublicationAdmission::Admitted { .. }
    ));
}

/// A crash after admission and before the intent was journaled: nothing was
/// pushed, recovery finds no attempt to settle, and still releases the batch,
/// so its members can be withdrawn again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_admission_a_crash_left_before_its_intent_is_released_by_recovery() {
    let Some(bin) = jj_bin() else { return };
    let fx = fixture(&bin).await;
    let (batch, sealed) = sealed_batch(&fx, TWO).await;
    admit(&fx, &batch, &sealed, &format!("mq-{}-crashed", batch.id)).await;
    let entry = &sealed.members[0].entry_id;
    let withdraw = || {
        queue::withdraw(
            &fx.orch.db.local,
            entry,
            queue::WithdrawReason::FilerRequested,
            9,
        )
    };
    assert!(matches!(
        withdraw().await.unwrap(),
        queue::Withdrawal::Publishing { .. }
    ));
    assert!(
        crate::actions::landing_record::reconcile_pending_landings(&fx.orch)
            .await
            .is_empty()
    );
    assert_eq!(batch_wait(&fx, &batch).await, None);
    assert_eq!(
        withdraw().await.unwrap(),
        queue::Withdrawal::Withdrawn {
            live_batch: Some(batch.id.clone())
        }
    );
}

/// A crash after the attempt settled without landing and before the batch was
/// released: recovery no longer finds the attempt pending, and releases the
/// batch from the attempt's settled journal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_admission_whose_attempt_settled_not_landed_is_released_by_recovery() {
    let Some(bin) = jj_bin() else { return };
    let fx = fixture(&bin).await;
    let (batch, sealed) = sealed_batch(&fx, TWO).await;
    push_main_outside_cairn(&fx, "outside.rs");
    assert!(matches!(
        land(&fx, &batch, &sealed).await,
        BatchPublication::Stale(_)
    ));
    let attempt = fx
        .orch
        .db
        .local
        .query_opt_text(
            "SELECT attempt_id FROM merge_attempt_events WHERE attempt_id LIKE ?1 LIMIT 1",
            params![format!("mq-{}-%", batch.id)],
        )
        .await
        .unwrap()
        .expect("the stale publication journaled its attempt");
    // The state a crash between that settlement and the release leaves.
    admit(&fx, &batch, &sealed, &attempt).await;
    assert_eq!(
        batch_wait(&fx, &batch).await,
        Some(queue::BatchWait::Publishing)
    );
    crate::actions::landing_record::reconcile_pending_landings(&fx.orch).await;
    assert_eq!(batch_wait(&fx, &batch).await, None);
}

/// A candidate whose members were bound by the seal lands with exactly the
/// sealed tree: the publication never prepares or binds again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_bound_candidate_lands_with_its_sealed_tree() {
    let Some(bin) = jj_bin() else { return };
    let fx = fixture(&bin).await;
    let (batch, sealed) = sealed_batch(
        &fx,
        &[
            ("issue-a", &[("migrations/NEXT_a.sql", "SELECT 'a';\n")]),
            ("issue-b", &[("migrations/NEXT_b.sql", "SELECT 'b';\n")]),
        ],
    )
    .await;
    assert!(matches!(
        land(&fx, &batch, &sealed).await,
        BatchPublication::Landed { .. }
    ));
    assert_eq!(origin_tree(&fx), sealed.tree_oid);
    let listed = git_stdout(
        &fx.origin_path,
        &["ls-tree", "--name-only", "main", "migrations/"],
    );
    assert_eq!(
        listed,
        "migrations/0001_init.sql\nmigrations/0002_a.sql\nmigrations/0003_b.sql"
    );
}
