//! The merge queue's driver end to end on a store backed by a bare origin:
//! real screening, sealing and publication, with execution, promotion, risk
//! and the outcome sink scripted. Each test drives `driver::tick` with an
//! explicit clock and asserts origin, the queue's rows and what was told.

use std::sync::Arc;

use super::*;
use crate::actions::default_landing::{
    land_merge_queue_batch, merge_queue_testing::seal_members, publication_outcome,
    BatchPublication,
};
use cairn_core::internal::orchestrator::merge_queue::driver::{
    self,
    testing::{self, Scripted},
    Effect, TickReport,
};
use cairn_core::internal::orchestrator::merge_queue::evidence::{
    ExactBaseEvidence, FailureIdentity, FailureKind,
};
use cairn_core::internal::orchestrator::merge_queue::ports::{EjectionKind, QueueOutcome};
use cairn_db::storage::merge_queue as queue;

const PROJECT: &str = "proj-1";
const DISABLED: &str = r#"{"version":1,"state":"disabled"}"#;
const ENABLED: &str = r#"{"version":1,"state":"enabled","approval_enrollment_id":"phone"}"#;
const CONFIG: &str = "mergeQueue:
  enabled: true
checks:
  lint:
    command: \"true\"
    when: review
    impact: [\"**\"]
    mergeQueue: { lane: heavy }
landing:
  identifiers:
    migration: { kind: numbered-file, directory: migrations }
";

async fn fixture_with(bin: &str, config: &str) -> (MergeFixture, Arc<Scripted>) {
    let fx = setup_clean_merge_seeded(
        bin,
        cairn_core_base::services::RealGitClient,
        &[
            (".cairn/config.yaml", config),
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
                      ('issue-b', 'proj-1', 12, 'B', 'active', 'idle', 'none', 1, 1),
                      ('issue-c', 'proj-1', 13, 'C', 'active', 'idle', 'none', 1, 1);",
        )
        .await
        .unwrap();
    let scripted = testing::install(&fx.orch);
    (fx, scripted)
}

async fn fixture(bin: &str) -> (MergeFixture, Arc<Scripted>) {
    fixture_with(bin, CONFIG).await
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

fn db(fx: &MergeFixture) -> &cairn_db::storage::LocalDb {
    &fx.orch.db.local
}

fn base(fx: &MergeFixture) -> String {
    cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").unwrap()
}

fn origin_main(fx: &MergeFixture) -> String {
    git_stdout(&fx.origin_path, &["rev-parse", "main"])
}

/// A head: `parent` with `files` set, as an agent's branch head would be.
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

/// Check a head on `parent` in for `issue`.
async fn check_in_on(
    fx: &MergeFixture,
    issue: &str,
    parent: &str,
    files: &[(&str, &str)],
    now_ms: i64,
) -> String {
    let head = head_on(fx, parent, files);
    let entry = queue::NewEntry {
        project_id: PROJECT.into(),
        issue_id: issue.into(),
        branch: format!("agent/{issue}"),
        head_sha: head,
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
        now_ms,
    };
    match queue::check_in(db(fx), &entry).await.unwrap() {
        queue::CheckIn::Inserted(id) => id,
        other => panic!("{issue} checks in: {other:?}"),
    }
}

async fn check_in(fx: &MergeFixture, issue: &str, files: &[(&str, &str)]) -> String {
    check_in_on(fx, issue, &base(fx), files, 1).await
}

async fn tick(fx: &MergeFixture, now_ms: i64) -> TickReport {
    driver::tick(&fx.orch, PROJECT, now_ms)
        .await
        .expect("the tick runs")
}

async fn live(fx: &MergeFixture) -> Vec<queue::QueueBatch> {
    queue::live_batches(db(fx), PROJECT).await.unwrap()
}

async fn entry(fx: &MergeFixture, id: &str) -> queue::QueueEntry {
    queue::get_entry(db(fx), id).await.unwrap().unwrap()
}

/// Settle every lane of `batch` with one observation at its candidate.
async fn settle(
    fx: &MergeFixture,
    scripted: &Scripted,
    batch: &queue::QueueBatch,
    failed: &[&str],
) {
    let candidate = batch.candidate_sha.clone().expect("the batch sealed");
    let lanes: Vec<String> = scripted.with(|script| {
        script
            .lanes
            .get(&batch.id)
            .map(|lanes| lanes.keys().cloned().collect())
            .unwrap_or_default()
    });
    assert!(!lanes.is_empty(), "the batch filed lanes");
    for lane in lanes {
        let observation = format!("obs-{}-{lane}", &batch.id[..8]);
        testing::record_observation(db(fx), PROJECT, &observation, &candidate, &lane, failed).await;
        scripted.settle(&batch.id, &lane, "succeeded", Some(&observation));
    }
}

fn delivered(report: &TickReport) -> Vec<String> {
    report
        .effects
        .iter()
        .filter_map(|effect| match effect {
            Effect::Delivered { dedupe_key } => Some(dedupe_key.clone()),
            _ => None,
        })
        .collect()
}

fn assembled(report: &TickReport) -> Vec<Vec<String>> {
    report
        .effects
        .iter()
        .filter_map(|effect| match effect {
            Effect::Assembled { members, .. } => Some(members.clone()),
            _ => None,
        })
        .collect()
}

fn lint_failure(test: &str) -> FailureIdentity {
    FailureIdentity {
        suite: "lint".into(),
        platform: "linux".into(),
        kind: FailureKind::Test { id: test.into() },
    }
}

/// Land `issue`'s head on the current tip outside the driver's own ticks,
/// as another batch of the queue would, leaving its batch publishing for
/// the driver to finish. Returns the new tip.
async fn land_beside(fx: &MergeFixture, issue: &str, files: &[(&str, &str)]) -> String {
    let tip = base(fx);
    let id = check_in_on(fx, issue, &tip, files, 5).await;
    let head = entry(fx, &id).await.head_sha;
    let queue::BatchAssembly::Created(batch_id) = queue::create_batch(
        db(fx),
        &queue::NewBatch {
            project_id: PROJECT.into(),
            pool: queue::Pool::H,
            purpose: queue::BatchPurpose::Ordinary,
            parent_batch_id: None,
            incident_ref: None,
            base_sha: tip.clone(),
            entry_ids: vec![id.clone()],
            now_ms: 5,
        },
    )
    .await
    .unwrap() else {
        panic!("the side batch assembles");
    };
    let sealed = seal_members(&fx._proj.path().join(".git"), &tip, &[(&id, &head)]);
    queue::seal_candidate(
        db(fx),
        &batch_id,
        0,
        &sealed.candidate_sha,
        &sealed.tree_oid,
        &sealed.sealed_json(),
        5,
    )
    .await
    .unwrap();
    queue::transition_batch(
        db(fx),
        &queue::BatchTransition {
            batch_id: batch_id.clone(),
            expected_generation: 1,
            to: queue::BatchState::Running,
            wait: Some(queue::BatchWait::AwaitingResults),
            reason: None,
            entries: Vec::new(),
            outbox: Vec::new(),
            incident: None,
            now_ms: 5,
        },
    )
    .await
    .unwrap();
    let batch = queue::get_batch(db(fx), &batch_id).await.unwrap().unwrap();
    assert!(matches!(
        land_merge_queue_batch(&fx.orch, PROJECT, &batch, &sealed)
            .await
            .unwrap(),
        BatchPublication::Landed { .. }
    ));
    base(fx)
}

/// Two heads form one batch, land as its exact candidate, and the landing's
/// follow-ups deliver in phase order: promotion, then the base advance, then
/// each head's receipt. A clean strict green grows the cap.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn two_heads_land_as_one_batch_with_follow_ups_in_phase_order() {
    let Some(bin) = jj_bin() else { return };
    let (fx, scripted) = fixture(&bin).await;
    let a = check_in(&fx, "issue-a", &[("a.rs", "a\n")]).await;
    let b = check_in_on(&fx, "issue-b", &base(&fx), &[("b.rs", "b\n")], 2).await;

    let first = tick(&fx, 1_000).await;
    assert_eq!(assembled(&first), vec![vec![a.clone(), b.clone()]]);
    let [batch] = live(&fx).await.try_into().unwrap();
    assert_eq!(batch.state, queue::BatchState::Running);
    assert_eq!(
        scripted.submitted(),
        vec![(batch.id.clone(), vec!["lint".to_string()], false)]
    );

    settle(&fx, &scripted, &batch, &[]).await;
    let second = tick(&fx, 2_000).await;
    let candidate = batch.candidate_sha.clone().unwrap();
    assert_eq!(origin_main(&fx), candidate);
    assert!(second.effects.contains(&Effect::Landed {
        batch_id: batch.id.clone(),
        landed_sha: candidate.clone(),
    }));
    let keys = delivered(&second);
    let position = |prefix: &str| {
        keys.iter()
            .position(|key| key.starts_with(prefix))
            .unwrap_or_else(|| panic!("{prefix} delivered: {keys:?}"))
    };
    assert!(position("promote:") < position("follow:"));
    assert!(position("follow:") < position("accepted:"));
    let outcomes = scripted.outcomes();
    assert_eq!(outcomes.len(), 2);
    for (entry_id, outcome) in &outcomes {
        assert!([&a, &b].contains(&entry_id));
        assert!(matches!(
            outcome,
            QueueOutcome::AcceptedLandingReceipt { landed_sha, .. } if *landed_sha == candidate
        ));
    }
    assert_eq!(scripted.with(|script| script.promoted.len()), 1);
    assert_eq!(entry(&fx, &a).await.state, queue::EntryState::Landed);
    assert_eq!(queue::batch_cap(db(&fx), PROJECT).await.unwrap(), Some(5));

    let quiet = tick(&fx, 3_000).await;
    assert!(delivered(&quiet).is_empty(), "nothing is delivered twice");
    assert_eq!(scripted.outcomes().len(), 2);
}

/// Another batch lands while one runs: the driver finishes the landed batch,
/// aborts the stale one, and reseals its head on the new tip in one tick,
/// keeping the head's first check-in.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_batch_on_a_moved_base_is_aborted_and_its_head_resealed_on_the_new_tip() {
    let Some(bin) = jj_bin() else { return };
    let (fx, _scripted) = fixture(&bin).await;
    let a = check_in(&fx, "issue-a", &[("a.rs", "a\n")]).await;
    tick(&fx, 1_000).await;
    let [stale] = live(&fx).await.try_into().unwrap();

    let moved = land_beside(&fx, "issue-b", &[("b.rs", "b\n")]).await;
    assert_ne!(moved, stale.base_sha);
    let report = tick(&fx, 2_000).await;
    assert!(report.effects.contains(&Effect::Aborted {
        batch_id: stale.id.clone(),
        reason: "stale".into(),
    }));
    assert!(report
        .effects
        .iter()
        .any(|effect| matches!(effect, Effect::Landed { landed_sha, .. } if *landed_sha == moved)));
    assert_eq!(assembled(&report), vec![vec![a.clone()]]);
    let [fresh] = live(&fx).await.try_into().unwrap();
    assert_eq!(fresh.base_sha, moved);
    assert_eq!(
        origin_main(&fx),
        moved,
        "the stale candidate never moved origin"
    );
    assert_eq!(entry(&fx, &a).await.first_checked_in_at_ms, 1);
    assert_eq!(
        queue::requeue_history(db(&fx), &a).await.unwrap()[0]
            .batch_reason
            .as_deref(),
        Some("stale")
    );
}

/// A head that conflicts with the base itself is ejected with a merge
/// conflict at the tip, never batched.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_head_conflicting_with_the_base_is_ejected_as_a_merge_conflict() {
    let Some(bin) = jj_bin() else { return };
    let (fx, scripted) = fixture(&bin).await;
    let fork = base(&fx);
    let tip = land_beside(&fx, "issue-b", &[("shared.rs", "theirs\n")]).await;
    let a = check_in_on(&fx, "issue-a", &fork, &[("shared.rs", "ours\n")], 1).await;
    let report = tick(&fx, 1_000).await;
    assert!(assembled(&report).is_empty());
    let a_row = entry(&fx, &a).await;
    assert_eq!(a_row.state, queue::EntryState::Ejected);
    assert_eq!(
        a_row.state_reason.as_deref(),
        Some(format!("merge_conflict:{tip}").as_str())
    );
    assert!(scripted.outcomes().iter().any(|(id, outcome)| id == &a
        && matches!(
            outcome,
            QueueOutcome::ConfirmedEjection { ejection: EjectionKind::MergeConflict, landed_sha, .. }
                if *landed_sha == tip
        )));
}

/// A red batch of one is its own witness: the head is ejected as a code
/// failure, the batch ends ejected, and the cap halves.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_solo_red_is_ejected_as_a_code_failure_and_halves_the_cap() {
    let Some(bin) = jj_bin() else { return };
    let (fx, scripted) = fixture(&bin).await;
    let tip = base(&fx);
    let a = check_in(&fx, "issue-a", &[("a.rs", "a\n")]).await;
    tick(&fx, 1_000).await;
    let [batch] = live(&fx).await.try_into().unwrap();
    scripted.with(|script| {
        script.exact_base.insert(
            (tip.clone(), "lint".into(), "linux".into()),
            ExactBaseEvidence::Strict {
                observation_id: "base".into(),
                failures: Default::default(),
            },
        );
    });
    settle(&fx, &scripted, &batch, &["t1"]).await;
    let report = tick(&fx, 2_000).await;
    assert!(report.effects.contains(&Effect::Red {
        batch_id: batch.id.clone()
    }));
    assert_eq!(origin_main(&fx), tip, "main never moves on a red");
    let a_row = entry(&fx, &a).await;
    assert_eq!(a_row.state, queue::EntryState::Ejected);
    assert!(a_row.incident_ref.is_some());
    assert!(scripted.outcomes().iter().any(|(id, outcome)| id == &a
        && matches!(
            outcome,
            QueueOutcome::ConfirmedEjection {
                ejection: EjectionKind::CodeFailure,
                ..
            }
        )));
    let ended = queue::get_batch(db(&fx), &batch.id).await.unwrap().unwrap();
    assert_eq!(ended.state, queue::BatchState::Ejected);
    assert_eq!(queue::batch_cap(db(&fx), PROJECT).await.unwrap(), Some(2));
}

/// A red the exact base already shows blames no one: the head waits for the
/// base to move, across ticks at the same tip.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_inherited_red_holds_its_head_until_the_base_moves() {
    let Some(bin) = jj_bin() else { return };
    let (fx, scripted) = fixture(&bin).await;
    let tip = base(&fx);
    let a = check_in(&fx, "issue-a", &[("a.rs", "a\n")]).await;
    tick(&fx, 1_000).await;
    let [batch] = live(&fx).await.try_into().unwrap();
    scripted.with(|script| {
        script.exact_base.insert(
            (tip.clone(), "lint".into(), "linux".into()),
            ExactBaseEvidence::Strict {
                observation_id: "base".into(),
                failures: [lint_failure("t1")].into_iter().collect(),
            },
        );
    });
    settle(&fx, &scripted, &batch, &["t1"]).await;
    tick(&fx, 2_000).await;
    let a_row = entry(&fx, &a).await;
    assert_eq!(
        (a_row.state, a_row.wait, a_row.wait_base_sha.as_deref()),
        (
            queue::EntryState::Queued,
            Some(queue::EntryWait::BaseRed),
            Some(tip.as_str())
        )
    );
    assert!(assembled(&tick(&fx, 3_000).await).is_empty());
    assert_eq!(queue::batch_cap(db(&fx), PROJECT).await.unwrap(), None);

    land_beside(&fx, "issue-b", &[("b.rs", "b\n")]).await;
    assert_eq!(assembled(&tick(&fx, 4_000).await), vec![vec![a]]);
}

/// A lane lost to infrastructure aborts the batch and backs its heads off
/// before readmitting them; it is never red and never sizes the cap.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_infrastructure_loss_backs_off_then_readmits() {
    let Some(bin) = jj_bin() else { return };
    let (fx, scripted) = fixture(&bin).await;
    let a = check_in(&fx, "issue-a", &[("a.rs", "a\n")]).await;
    tick(&fx, 1_000).await;
    let [batch] = live(&fx).await.try_into().unwrap();
    scripted.settle(&batch.id, "lint", "cancelled", None);
    tick(&fx, 2_000).await;
    let a_row = entry(&fx, &a).await;
    assert_eq!(a_row.wait, Some(queue::EntryWait::Infrastructure));
    let early = tick(&fx, 10_000).await;
    assert!(assembled(&early).is_empty());
    assert_eq!(early.next_wake_ms, Some(32_000));
    assert_eq!(assembled(&tick(&fx, 32_000).await), vec![vec![a]]);
    assert_eq!(queue::batch_cap(db(&fx), PROJECT).await.unwrap(), None);
}

/// Below its cap, a batch is held for the coalescing window from its oldest
/// check-in, then dispatched.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_batch_below_its_cap_coalesces_until_the_window_ends() {
    let Some(bin) = jj_bin() else { return };
    let config = CONFIG.replace(
        "  enabled: true\n",
        "  enabled: true\n  coalesceWindow: 1m\n",
    );
    let (fx, _scripted) = fixture_with(&bin, &config).await;
    let a = check_in(&fx, "issue-a", &[("a.rs", "a\n")]).await;
    let held = tick(&fx, 1_000).await;
    assert!(assembled(&held).is_empty());
    assert_eq!(held.next_wake_ms, Some(60_001));
    assert_eq!(
        entry(&fx, &a).await.wait,
        Some(queue::EntryWait::Coalescing)
    );
    assert_eq!(assembled(&tick(&fx, 60_001).await), vec![vec![a]]);
}

/// A closed base-merge policy blocks every head; nothing assembles.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_closed_policy_blocks_heads_and_assembles_nothing() {
    let Some(bin) = jj_bin() else { return };
    let (fx, scripted) = fixture(&bin).await;
    let a = check_in(&fx, "issue-a", &[("a.rs", "a\n")]).await;
    set_policy(&fx, ENABLED).await;
    assert!(assembled(&tick(&fx, 1_000).await).is_empty());
    assert_eq!(
        entry(&fx, &a).await.wait,
        Some(queue::EntryWait::PolicyBlocked)
    );
    assert!(scripted.submitted().is_empty());
    set_policy(&fx, DISABLED).await;
    assert_eq!(assembled(&tick(&fx, 2_000).await), vec![vec![a]]);
}

/// A lost acknowledgement leaves the batch publishing; once landing
/// recovery records it, the next tick lands it and tells each head once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_lost_acknowledgement_lands_once_on_the_next_tick() {
    let Some(bin) = jj_bin() else { return };
    let (fx, scripted) = fixture(&bin).await;
    check_in(&fx, "issue-a", &[("a.rs", "a\n")]).await;
    tick(&fx, 1_000).await;
    let [batch] = live(&fx).await.try_into().unwrap();
    settle(&fx, &scripted, &batch, &[]).await;
    publication_outcome::inject(
        &fx.store,
        publication_outcome::Injected::AcknowledgementLost,
    );
    let unknown = tick(&fx, 2_000).await;
    assert!(unknown.effects.contains(&Effect::Published {
        batch_id: batch.id.clone(),
        outcome: "unknown".into(),
    }));
    let [publishing] = live(&fx).await.try_into().unwrap();
    assert_eq!(publishing.wait, Some(queue::BatchWait::Publishing));
    assert!(scripted.outcomes().is_empty());

    crate::actions::landing_record::reconcile_pending_landings(&fx.orch).await;
    let landed = tick(&fx, 3_000).await;
    assert!(landed
        .effects
        .iter()
        .any(|effect| matches!(effect, Effect::Landed { .. })));
    tick(&fx, 4_000).await;
    assert_eq!(scripted.outcomes().len(), 1);
    assert_eq!(origin_main(&fx), batch.candidate_sha.unwrap());
}

/// Assemble a batch of `entry_id` on `tip` the way the driver does, and stop
/// there, as a crash would.
async fn assemble_on(fx: &MergeFixture, tip: &str, entry_id: &str) -> String {
    let queue::BatchAssembly::Created(batch) = queue::create_batch(
        db(fx),
        &queue::NewBatch {
            project_id: PROJECT.into(),
            pool: queue::Pool::H,
            purpose: queue::BatchPurpose::Ordinary,
            parent_batch_id: None,
            incident_ref: None,
            base_sha: tip.to_string(),
            entry_ids: vec![entry_id.to_string()],
            now_ms: 5,
        },
    )
    .await
    .unwrap() else {
        panic!("the batch assembles");
    };
    batch
}

/// A batch a crash left `queued` before it ran is adopted on the next tick:
/// one never sealed is sealed and filed, and one sealed with its lanes
/// already filed joins them and runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_batch_a_crash_left_queued_is_adopted_and_runs() {
    let Some(bin) = jj_bin() else { return };
    let (fx, scripted) = fixture(&bin).await;
    let tip = base(&fx);
    // Crashed after assembly, before sealing.
    let a = check_in(&fx, "issue-a", &[("a.rs", "a\n")]).await;
    let unsealed = assemble_on(&fx, &tip, &a).await;
    let report = tick(&fx, 1_000).await;
    assert!(report.effects.contains(&Effect::Submitted {
        batch_id: unsealed.clone()
    }));
    let row = queue::get_batch(db(&fx), &unsealed).await.unwrap().unwrap();
    assert_eq!(row.state, queue::BatchState::Running);
    assert!(row.candidate_sha.is_some());

    // Crashed after sealing and filing, before running.
    settle(&fx, &scripted, &row, &[]).await;
    tick(&fx, 2_000).await;
    let tip = base(&fx);
    let b = check_in_on(&fx, "issue-b", &tip, &[("b.rs", "b\n")], 3).await;
    let head = entry(&fx, &b).await.head_sha;
    let sealed_id = assemble_on(&fx, &tip, &b).await;
    let sealed = seal_members(&fx._proj.path().join(".git"), &tip, &[(&b, &head)]);
    queue::seal_candidate(
        db(&fx),
        &sealed_id,
        0,
        &sealed.candidate_sha,
        &sealed.tree_oid,
        &sealed.sealed_json(),
        5,
    )
    .await
    .unwrap();
    let observation = "obs-filed-before-crash";
    testing::record_observation(
        db(&fx),
        PROJECT,
        observation,
        &sealed.candidate_sha,
        "lint",
        &[],
    )
    .await;
    scripted.settle(&sealed_id, "lint", "succeeded", Some(observation));
    let report = tick(&fx, 4_000).await;
    assert!(report.effects.contains(&Effect::Submitted {
        batch_id: sealed_id.clone()
    }));
    assert_eq!(
        scripted.with(|script| script.lanes[&sealed_id]["lint"].observation_id.clone()),
        Some(observation.to_string()),
        "filing again joined the lane it had filed"
    );
    tick(&fx, 5_000).await;
    assert_eq!(origin_main(&fx), sealed.candidate_sha);
}

/// Two heads, a red the diff attributes to `b`: a survivor of `a` and a
/// probe of `b` start together. Returns the parent and those children.
async fn red_pair(
    fx: &MergeFixture,
    scripted: &Scripted,
) -> (
    String,
    String,
    queue::QueueBatch,
    queue::QueueBatch,
    queue::QueueBatch,
) {
    let tip = base(fx);
    let a = check_in(fx, "issue-a", &[("a.rs", "a\n")]).await;
    let b = check_in_on(fx, "issue-b", &tip, &[("b.rs", "b\n")], 2).await;
    tick(fx, 1_000).await;
    let [parent] = live(fx).await.try_into().unwrap();
    scripted.with(|script| {
        script.exact_base.insert(
            (tip.clone(), "lint".into(), "linux".into()),
            ExactBaseEvidence::Strict {
                observation_id: "base".into(),
                failures: Default::default(),
            },
        );
    });
    settle(fx, scripted, &parent, &["b::fails"]).await;
    tick(fx, 2_000).await;
    let children = queue::child_batches(db(fx), &parent.id).await.unwrap();
    let probe = children
        .iter()
        .find(|child| child.purpose == queue::BatchPurpose::RecoveryProbe)
        .expect("a probe of the suspect started")
        .clone();
    let survivor = children
        .iter()
        .find(|child| child.purpose == queue::BatchPurpose::Survivor)
        .expect("a survivor of the rest started")
        .clone();
    assert_eq!(
        queue::batch_members(db(fx), &probe.id).await.unwrap(),
        std::slice::from_ref(&b)
    );
    assert_eq!(
        queue::batch_members(db(fx), &survivor.id).await.unwrap(),
        std::slice::from_ref(&a)
    );
    (a, b, parent, survivor, probe)
}

fn ejected_at(scripted: &Scripted, entry_id: &str) -> Option<String> {
    scripted
        .outcomes()
        .into_iter()
        .find_map(|(id, outcome)| match outcome {
            QueueOutcome::ConfirmedEjection {
                ejection: EjectionKind::CodeFailure,
                landed_sha,
                ..
            } if id == entry_id => Some(landed_sha),
            _ => None,
        })
}

/// The survivor lands first and moves the base; the red parent and its
/// probe are not staled by that expected advance, and the suspect is
/// ejected once its probe reproduces, witnessed by the landed survivor.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_survivor_that_lands_first_lets_its_parent_finish_on_the_old_base() {
    let Some(bin) = jj_bin() else { return };
    let (fx, scripted) = fixture(&bin).await;
    let (a, b, parent, survivor, probe) = red_pair(&fx, &scripted).await;
    let survivor = queue::get_batch(db(&fx), &survivor.id)
        .await
        .unwrap()
        .unwrap();
    settle(&fx, &scripted, &survivor, &[]).await;
    tick(&fx, 3_000).await;
    let landed = survivor.candidate_sha.clone().unwrap();
    assert_eq!(origin_main(&fx), landed);
    assert_eq!(entry(&fx, &a).await.state, queue::EntryState::Landed);

    let quiet = tick(&fx, 4_000).await;
    assert!(
        !quiet
            .effects
            .iter()
            .any(|effect| matches!(effect, Effect::Aborted { reason, .. } if reason == "stale")),
        "{:?}",
        quiet.effects
    );
    assert_eq!(entry(&fx, &b).await.state, queue::EntryState::Batched);

    let probe = queue::get_batch(db(&fx), &probe.id).await.unwrap().unwrap();
    settle(&fx, &scripted, &probe, &["b::fails"]).await;
    tick(&fx, 5_000).await;
    assert_eq!(entry(&fx, &b).await.state, queue::EntryState::Ejected);
    assert_eq!(ejected_at(&scripted, &b), Some(landed.clone()));
    let parent = queue::get_batch(db(&fx), &parent.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(parent.state, queue::BatchState::Ejected);
    assert_eq!(origin_main(&fx), landed, "the suspect never reached main");
}

/// The probe reproduces first; the parent waits for its survivor, which
/// lands and convicts the suspect in the same tick.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_probe_that_reproduces_first_waits_for_the_survivor_to_land() {
    let Some(bin) = jj_bin() else { return };
    let (fx, scripted) = fixture(&bin).await;
    let (_a, b, _parent, survivor, probe) = red_pair(&fx, &scripted).await;
    let probe = queue::get_batch(db(&fx), &probe.id).await.unwrap().unwrap();
    settle(&fx, &scripted, &probe, &["b::fails"]).await;
    tick(&fx, 3_000).await;
    assert_eq!(entry(&fx, &b).await.state, queue::EntryState::Batched);
    assert_eq!(ejected_at(&scripted, &b), None);

    let survivor = queue::get_batch(db(&fx), &survivor.id)
        .await
        .unwrap()
        .unwrap();
    settle(&fx, &scripted, &survivor, &[]).await;
    tick(&fx, 4_000).await;
    let landed = survivor.candidate_sha.unwrap();
    assert_eq!(origin_main(&fx), landed);
    assert_eq!(ejected_at(&scripted, &b), Some(landed));
}

fn exact_lane(suite: &str) -> cairn_core::internal::execution::checks::requests::SealedLane {
    cairn_core::internal::execution::checks::requests::SealedLane {
        lane_key: suite.into(),
        suite: suite.into(),
        selection: cairn_core::internal::execution::selection::RequestedSelection::Full,
        executor: None,
    }
}

async fn request_state(fx: &MergeFixture, id: &str) -> Option<(String, String)> {
    let row = fx
        .orch
        .db
        .local
        .query_opt(
            "SELECT project_id, state FROM check_requests WHERE id = ?1",
            params![id],
            |row| {
                use cairn_db::storage::RowExt;
                Ok((row.text(0)?, row.text(1)?))
            },
        )
        .await
        .unwrap();
    row
}

/// Wait until request `id` is no longer open.
async fn settled_request(fx: &MergeFixture, id: &str) -> String {
    for _ in 0..300 {
        let (_, state) = request_state(fx, id).await.expect("the request exists");
        if !["accepted", "queued", "granted", "running"].contains(&state.as_str()) {
            return state;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    panic!("request {id} never settled");
}

/// The base's run is its project's: two projects sharing one database and
/// one base commit file two requests, and asking again joins its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn the_exact_base_run_is_filed_per_project_and_joined() {
    use cairn_core::internal::execution::checks::requests::{
        file_merge_queue_exact_base, ExactBaseFiling,
    };
    let Some(bin) = jj_bin() else { return };
    let (fx, _scripted) = fixture(&bin).await;
    let tip = base(&fx);
    db(&fx)
        .execute(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) \
             SELECT 'proj-2', workspace_id, 'Two', 'two', repo_path, 1, 1 FROM projects \
             WHERE id = ?1",
            params![PROJECT],
        )
        .await
        .unwrap();
    let filed = |project: &'static str| {
        let (orch, tip) = (fx.orch.clone(), tip.clone());
        async move {
            match file_merge_queue_exact_base(&orch, project, &tip, exact_lane("lint"))
                .await
                .expect("the base's run is filed")
            {
                ExactBaseFiling::Filed(id) => id,
                other => panic!("{other:?}"),
            }
        }
    };
    let one = filed(PROJECT).await;
    let two = filed("proj-2").await;
    assert_ne!(one, two);
    assert_eq!(request_state(&fx, &one).await.unwrap().0, PROJECT);
    assert_eq!(request_state(&fx, &two).await.unwrap().0, "proj-2");
    assert_eq!(filed(PROJECT).await, one, "asking again joins");
}

/// A run lost without an observation is filed again, up to the bound; then
/// filing answers that the attempts are spent, and files nothing more.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_lost_exact_base_run_is_retried_then_reported_spent() {
    use cairn_core::internal::execution::checks::requests::{
        file_merge_queue_exact_base, ExactBaseFiling, EXACT_BASE_ATTEMPTS,
    };
    let Some(bin) = jj_bin() else { return };
    let (fx, _scripted) = fixture(&bin).await;
    let tip = base(&fx);
    // A suite the base does not configure ends without an observation.
    let mut ids = Vec::new();
    for _ in 0..EXACT_BASE_ATTEMPTS {
        let ExactBaseFiling::Filed(id) =
            file_merge_queue_exact_base(&fx.orch, PROJECT, &tip, exact_lane("missing"))
                .await
                .unwrap()
        else {
            panic!("an attempt is left");
        };
        assert!(!ids.contains(&id), "each attempt is a new request");
        settled_request(&fx, &id).await;
        ids.push(id);
    }
    let spent = file_merge_queue_exact_base(&fx.orch, PROJECT, &tip, exact_lane("missing"))
        .await
        .unwrap();
    assert!(
        matches!(spent, ExactBaseFiling::Exhausted { attempts, .. } if attempts == EXACT_BASE_ATTEMPTS),
        "{spent:?}"
    );
    let filed = db(&fx)
        .query_opt_text(
            "SELECT CAST(COUNT(*) AS TEXT) FROM check_requests \
             WHERE merge_queue_batch_id LIKE 'base:%'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        filed.as_deref(),
        Some(EXACT_BASE_ATTEMPTS.to_string().as_str())
    );
}

/// An exact base whose attempts are spent cannot answer: recovery reads it
/// as unusable and judges the red rather than holding on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_base_that_cannot_answer_is_judged_without_it() {
    let Some(bin) = jj_bin() else { return };
    let (fx, scripted) = fixture(&bin).await;
    let tip = base(&fx);
    let a = check_in(&fx, "issue-a", &[("a.rs", "a\n")]).await;
    tick(&fx, 1_000).await;
    let [batch] = live(&fx).await.try_into().unwrap();
    settle(&fx, &scripted, &batch, &["t1"]).await;
    tick(&fx, 2_000).await;
    assert_eq!(
        entry(&fx, &a).await.state,
        queue::EntryState::Batched,
        "held for the base"
    );
    assert_eq!(
        scripted.with(|script| script.exact_base_requests.clone()),
        vec![(tip.clone(), "lint".to_string())]
    );
    scripted.with(|script| {
        script
            .exact_base_exhausted
            .insert((tip.clone(), "lint".into()))
    });
    tick(&fx, 3_000).await;
    assert_eq!(entry(&fx, &a).await.state, queue::EntryState::Ejected);
    assert_eq!(origin_main(&fx), tip);
}

mod supervisor;
