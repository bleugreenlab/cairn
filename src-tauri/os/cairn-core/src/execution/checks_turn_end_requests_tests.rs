//! A turn-end review wave driven end to end against a colocated fake
//! executor: [`run_turn_end_checks`] on a real jj-coordinated project whose
//! head declares three `when: review` checks and has no cached verdicts.
//!
//! What it pins is the request shape of a wave: every missed suite is its own
//! single-item request with its own affinity key, each suite's verdict is
//! recorded when its own request settles (not when the slowest sibling does),
//! and the wave's one attention delivery waits for every request.

use super::*;
use crate::fleet::{CellOutcome, CellRequest};
use cairn_common::executor_protocol::{
    CellExecutionMeta, ExecutorMessage, ProcessBatchItemOutcome,
};
use cairn_core_base::db::DbState;
use cairn_core_base::jj::tests::{git, git_stdout, init_project, jj_bin};
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{RowExt, SearchIndex};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

const JOB: &str = "job";
const BRANCH: &str = "agent/feature";
const SUITES: [&str; 3] = ["alpha", "beta", "gamma"];
const HELD: &str = "beta";
/// A deadlock guard, never an oracle: every wait below is for an event the
/// wave produces in milliseconds.
const DEADLINE: Duration = Duration::from_secs(60);

fn commit(repo: &Path, files: &[(&str, &str)], message: &str) -> String {
    for (path, content) in files {
        let path = repo.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    }
    git(repo, &["add", "-A"]);
    git(repo, &["commit", "-q", "-m", message]);
    git_stdout(repo, &["rev-parse", "HEAD"])
}

fn review_contract() -> String {
    let mut config = String::from("checks:\n");
    for suite in SUITES {
        config.push_str(&format!(
            "  {suite}:\n    command: echo {suite}\n    executor: {{requiredToolchains: [bun]}}\n    when: review\n    impact:\n      - \"**\"\n"
        ));
    }
    config
}

/// The colocated machine's answer to a one-item batch: the item ran and
/// exited zero.
fn passed_batch(request: &CellRequest, header: &str, generation: u64) -> CellOutcome {
    let toolchain = crate::execution::checks::check_toolchain_identity();
    let item = ProcessBatchItemOutcome {
        teardown: None,
        header: header.into(),
        body: String::new(),
        succeeded: true,
        suspended: false,
        images: Vec::new(),
        exit_code: Some(0),
        timed_out: false,
        started_at_unix_ms: 1,
        finished_at_unix_ms: 2,
        duration_ms: 1,
        peak_rss_bytes: None,
        peak_process: None,
        cpu: None,
        granted_units: None,
        disk_delta_bytes: None,
        sandbox_denials: Vec::new(),
        tracked_modifications: None,
        environment_fingerprint: String::new(),
        verdict_platform: None,
        verdict_arch: None,
        toolchain_fingerprint: Some(toolchain.into()),
        verdict_environment_hash: None,
        stop: None,
        build_jobs: None,
        unrecorded_cache_checkpoint: None,
        profile_refusal: None,
        withheld_login_provider: None,
        build_job_processes: None,
        operator_environment: None,
    };
    CellOutcome::Completed {
        request_id: request.request_id.clone(),
        attempt_id: request.attempt_id.clone(),
        exit_code: Some(0),
        output: serde_json::to_string(&[item]).unwrap(),
        timed_out: false,
        metadata: CellExecutionMeta {
            executor_protocol_version: None,
            warmth: None,
            load_context: None,
            executor_id: crate::fleet::COLOCATED_EXECUTOR_ID.into(),
            executor_device_id: "local-device".into(),
            executor_connection_generation: generation,
            cell_id: "cell".into(),
            cell_epoch: 1,
            started_at_unix_ms: 1,
            finished_at_unix_ms: 2,
            duration_ms: Some(1),
            commands_exited_at_unix_ms: None,
            peak_rss_bytes: None,
            peak_physical_footprint_bytes: None,
            peak_process: None,
            cpu: None,
            allocation: None,
            disk_delta_bytes: None,
            measurement_quality: None,
            environment_fingerprint: String::new(),
            verdict_platform: None,
            verdict_arch: None,
            verdict_environment_hash: None,
            sandbox: None,
            toolchain_fingerprint: Some(toolchain.into()),
            containment: None,
            stop: None,
            cell_origin: None,
            test_phase: None,
            build_job_processes: None,
        },
        mutation_delta: None,
        sandbox_denials: Vec::new(),
        tracked_modifications: None,
        node_scratch: None,
    }
}

/// What the machine saw of one granted request.
#[derive(Debug)]
struct Grant {
    suite: String,
    affinity_key: Option<String>,
    request_id: String,
    items: usize,
}

/// Observation rows per check name.
async fn observations(db: &LocalDb) -> BTreeMap<String, i64> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT check_name, COUNT(*) FROM check_result_observations
                     GROUP BY check_name",
                    (),
                )
                .await?;
            let mut found = BTreeMap::new();
            while let Some(row) = rows.next().await? {
                found.insert(row.text(0)?, row.i64(1)?);
            }
            Ok::<_, cairn_core_base::storage::DbError>(found)
        })
    })
    .await
    .unwrap()
}

/// The turn-check attention pushes written for the job: one per delivery.
async fn deliveries(db: &LocalDb) -> i64 {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT COUNT(*) FROM attention_pushes
                     WHERE recipient = ?1 AND key LIKE 'turn-checks:%'",
                    (JOB,),
                )
                .await?;
            rows.next().await?.unwrap().i64(0)
        })
    })
    .await
    .unwrap()
}

/// Three misses become three single-suite requests; alpha and gamma are
/// answered while beta's result is held. Each answered suite's verdict is
/// recorded while beta is still out, and the wave delivers once, only after
/// beta settles.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn each_missed_suite_is_its_own_request_recorded_as_it_settles_and_delivered_once() {
    let Some(bin) = jj_bin() else {
        return;
    };
    let home = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    let repo = project.path().to_path_buf();
    init_project(&repo);
    commit(
        &repo,
        &[(".cairn/config.yaml", review_contract().as_str())],
        "declare three review checks",
    );
    git(&repo, &["checkout", "-q", "-b", BRANCH]);
    commit(&repo, &[("feature.rs", "feature\n")], "the change");
    git(&repo, &["checkout", "-q", "main"]);

    let config_dir = home.path().to_path_buf();
    {
        let jj = cairn_core_base::jj::environment(&bin, &config_dir);
        let (config_dir, repo) = (config_dir.clone(), repo.clone());
        tokio::task::spawn_blocking(move || {
            cairn_core_base::jj::coordinate_repository(&jj, &config_dir, &repo)
        })
        .await
        .unwrap()
        .unwrap();
    }
    let local = LocalDb::open_migrated_for_test(config_dir.join("checks.db"))
        .await
        .unwrap();
    let repo_path = repo.to_string_lossy().into_owned();
    local
        .execute(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('ws','w',1,1)",
            (),
        )
        .await
        .unwrap();
    local
        .execute(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                 VALUES ('proj','ws','P','p',?1,'main',1,1)",
            (repo_path.as_str(),),
        )
        .await
        .unwrap();
    crate::projects::library_trust::trust_for_test(&local, "proj").await;
    local
        .execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('issue','proj',7,'I','active','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('exec','r','issue','proj','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,created_at,updated_at)
               VALUES('job','proj','issue','exec','running','builder','builder','agent/feature',1,1);",
        )
        .await
        .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(config_dir.join("search")).unwrap());
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(Arc::new(local), search)),
        Arc::new(TestServicesBuilder::new().build()),
        config_dir.clone(),
        crate::surface_testing::surface_ports(),
    )
    .fixture_compute_budgets()
    .jj_binary_path(bin.clone())
    .build();

    // The colocated machine claims every offer and reports each grant. It
    // answers every suite at once except beta, whose result it holds until
    // the test releases it.
    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_executor_with_toolchains(sender, &["bun"]);
    orch.fleet
        .announce_room_for_test(crate::fleet::COLOCATED_EXECUTOR_ID, generation);
    let fleet = orch.fleet.clone();
    let (grants_tx, mut grants) = mpsc::unbounded_channel::<Grant>();
    let (release_held, held_released) = oneshot::channel::<()>();
    let machine = cairn_common::task::spawn(async move {
        let answer = |request: &CellRequest, outcome: CellOutcome| {
            fleet.handle_executor_message(
                crate::fleet::COLOCATED_EXECUTOR_ID,
                generation,
                ExecutorMessage::Result {
                    request_id: request.request_id.clone(),
                    attempt_id: request.attempt_id.clone(),
                    outcome,
                },
            );
        };
        let mut granted = 0;
        let mut held = None;
        while granted < SUITES.len() {
            match executor.recv().await {
                Some(ExecutorMessage::Offer { entry_id, .. }) => {
                    fleet.handle_executor_message(
                        crate::fleet::COLOCATED_EXECUTOR_ID,
                        generation,
                        ExecutorMessage::Claim { entry_id },
                    );
                }
                Some(ExecutorMessage::Granted {
                    request,
                    batch: Some(batch),
                    ..
                }) => {
                    granted += 1;
                    grants_tx
                        .send(Grant {
                            suite: batch.items[0].header.clone(),
                            affinity_key: request.affinity_key.clone(),
                            request_id: request.request_id.clone(),
                            items: batch.items.len(),
                        })
                        .unwrap();
                    let outcome = passed_batch(&request, &batch.items[0].header, generation);
                    if batch.items[0].header == HELD {
                        held = Some((request, outcome));
                    } else {
                        answer(&request, outcome);
                    }
                }
                Some(_) => continue,
                None => panic!("the wave's checks are offered to the colocated executor"),
            }
        }
        held_released.await.unwrap();
        let (request, outcome) = held.expect("beta was granted");
        answer(&request, outcome);
        // Kept open so the executor stays attached while the wave finishes.
        executor
    });

    let attempt = request_turn_end_attempt(&orch, JOB).expect("persist the attempt");
    transition_turn_end_attempt(&orch, JOB, &attempt, "claimed", None).expect("claim it");
    let slot = orch
        .try_begin_turn_end_checks(JOB, &attempt)
        .expect("the slot is free");
    let wave = cairn_common::task::spawn(run_turn_end_checks(orch.clone(), JOB.to_string(), slot));

    // 1. Three misses, three separate single-item requests.
    let mut seen = Vec::new();
    for _ in SUITES {
        let grant = tokio::time::timeout(DEADLINE, grants.recv())
            .await
            .unwrap_or_else(|_| {
                panic!("every missed suite is granted while beta is held; saw {seen:?}")
            })
            .expect("the machine reports its grants");
        seen.push(grant);
    }
    for grant in &seen {
        assert_eq!(grant.items, 1, "one suite, one batch item: {grant:?}");
    }
    let suites: BTreeSet<_> = seen.iter().map(|grant| grant.suite.as_str()).collect();
    assert_eq!(suites, SUITES.into_iter().collect::<BTreeSet<_>>());
    assert!(
        seen.iter().all(|grant| grant.affinity_key.is_none()),
        "a check lane carries no cell affinity; the executor ranks cells by class: {seen:?}"
    );
    let request_ids: BTreeSet<_> = seen.iter().map(|grant| grant.request_id.as_str()).collect();
    assert_eq!(
        request_ids.len(),
        SUITES.len(),
        "distinct requests: {seen:?}"
    );

    // 2. Alpha's and gamma's verdicts land while beta's request is still out.
    let db = orch.db.local.clone();
    let answered = tokio::time::timeout(DEADLINE, async {
        loop {
            let found = observations(&db).await;
            if found.contains_key("alpha") && found.contains_key("gamma") {
                break found;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("each answered suite is recorded as its own request settles");
    assert!(
        !answered.contains_key(HELD),
        "beta has no verdict while its result is held: {answered:?}"
    );
    assert!(!wave.is_finished(), "the wave waits for beta");
    // 3. Nothing is delivered while a request is still out.
    assert_eq!(
        deliveries(&db).await,
        0,
        "no delivery before the last request settles"
    );

    release_held.send(()).unwrap();
    tokio::time::timeout(DEADLINE, wave)
        .await
        .expect("the wave finishes once beta settles")
        .unwrap();
    let _executor = machine.await.unwrap();

    let recorded = observations(&db).await;
    assert_eq!(
        recorded,
        SUITES
            .iter()
            .map(|suite| (suite.to_string(), 1))
            .collect::<BTreeMap<_, _>>(),
        "each suite is recorded exactly once"
    );
    assert_eq!(
        deliveries(&db).await,
        1,
        "the wave delivers once, after its last request"
    );
    let current = current_turn_end_attempt(&db, JOB)
        .await
        .unwrap()
        .expect("the attempt is current");
    assert_eq!(current.id, attempt);
    assert_eq!(current.state, "completed", "{:?}", current.reason);
}

/// [`review_contract`] with `gamma` base-relative over Rust files, the shape
/// of `rust-fmt`: its key names the changed `.rs` paths, so a wave that judged
/// its head against a newer base would key it differently.
fn base_relative_contract() -> String {
    let contract = review_contract().replace(
        "  gamma:\n    command: echo gamma\n    executor: {requiredToolchains: [bun]}\n    when: review\n    impact:\n      - \"**\"\n",
        "  gamma:\n    command: echo gamma\n    executor: {requiredToolchains: [bun]}\n    when: review\n    baseRelative: true\n    impact:\n      - \"**/*.rs\"\n",
    );
    assert!(contract.contains("baseRelative: true"), "{contract}");
    contract
}

/// A colocated machine that passes every lane it is granted and reports each
/// granted suite. It stays attached for the life of the test.
fn passing_machine(orch: &Orchestrator) -> mpsc::UnboundedReceiver<String> {
    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_executor_with_toolchains(sender, &["bun"]);
    orch.fleet
        .announce_room_for_test(crate::fleet::COLOCATED_EXECUTOR_ID, generation);
    let fleet = orch.fleet.clone();
    let (grants_tx, grants) = mpsc::unbounded_channel::<String>();
    cairn_common::task::spawn(async move {
        while let Some(message) = executor.recv().await {
            match message {
                ExecutorMessage::Offer { entry_id, .. } => {
                    fleet.handle_executor_message(
                        crate::fleet::COLOCATED_EXECUTOR_ID,
                        generation,
                        ExecutorMessage::Claim { entry_id },
                    );
                }
                ExecutorMessage::Granted {
                    request,
                    batch: Some(batch),
                    ..
                } => {
                    let suite = batch.items[0].header.clone();
                    let _ = grants_tx.send(suite.clone());
                    fleet.handle_executor_message(
                        crate::fleet::COLOCATED_EXECUTOR_ID,
                        generation,
                        ExecutorMessage::Result {
                            request_id: request.request_id.clone(),
                            attempt_id: request.attempt_id.clone(),
                            outcome: passed_batch(&request, &suite, generation),
                        },
                    );
                }
                _ => {}
            }
        }
    });
    grants
}

/// One turn-end wave of `job`, run to its end.
async fn run_wave(orch: &Orchestrator, job: &str) -> String {
    let attempt = request_turn_end_attempt(orch, job).expect("persist the attempt");
    transition_turn_end_attempt(orch, job, &attempt, "claimed", None).expect("claim it");
    let slot = orch
        .try_begin_turn_end_checks(job, &attempt)
        .expect("the slot is free");
    tokio::time::timeout(
        DEADLINE,
        run_turn_end_checks(orch.clone(), job.to_string(), slot),
    )
    .await
    .expect("the wave ends");
    attempt
}

/// What a wave recorded: the head it sealed, its lanes' input hashes, and its
/// reason.
async fn recorded_wave(
    db: &LocalDb,
    attempt: &str,
) -> (Option<String>, serde_json::Value, Option<String>) {
    let attempt = attempt.to_string();
    db.read(|conn| {
        let attempt = attempt.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT sealed_commit, json_extract(plan_json, '$.inputHashes'), reason
                       FROM turn_end_check_attempts WHERE id = ?1",
                    (attempt.as_str(),),
                )
                .await?;
            let row = rows.next().await?.expect("the attempt is recorded");
            Ok::<_, cairn_core_base::storage::DbError>((
                row.opt_text(0)?,
                row.opt_text(1)?
                    .map(|json| serde_json::from_str(&json).unwrap())
                    .unwrap_or(serde_json::Value::Null),
                row.opt_text(2)?,
            ))
        })
    })
    .await
    .unwrap()
}

fn drain(grants: &mut mpsc::UnboundedReceiver<String>) -> BTreeSet<String> {
    let mut seen = BTreeSet::new();
    while let Ok(suite) = grants.try_recv() {
        seen.insert(suite);
    }
    seen
}

/// The cairn/9102 shape, end to end through the real planner. A node's wave
/// settles; the node hands off and main advances by a change outside its
/// patch. Its next turn-end wave declines the carry, judges the same head with
/// the same lane input hashes, and submits nothing. A lane whose verdict a
/// restart cut is then the only one submitted, still on that head.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_handed_off_turn_end_judges_its_settled_head_from_the_ledger() {
    use crate::orchestrator::base_advance::preparation::testing::{harness, BRANCH, JOB};
    let Some(bin) = jj_bin() else {
        return;
    };
    let h = harness(&bin, "turn_end_handed_off_head").await;
    crate::projects::library_trust::trust_for_test(&h.db, "proj-1").await;
    std::fs::create_dir_all(h.branch_ws.join(".cairn")).unwrap();
    h.commit(
        &h.branch_ws,
        BRANCH,
        ".cairn/config.yaml",
        &base_relative_contract(),
    );
    let head = h.commit(&h.branch_ws, BRANCH, "feature.rs", "feature\n");
    let mut grants = passing_machine(&h.orch);

    let first = run_wave(&h.orch, JOB).await;
    let (sealed, settled_hashes, reason) = recorded_wave(&h.db, &first).await;
    assert_eq!(
        drain(&mut grants),
        SUITES.iter().map(|suite| suite.to_string()).collect(),
        "the first wave runs every lane: {reason:?}"
    );
    assert_eq!(sealed.as_deref(), Some(head.as_str()));

    h.db.execute_script(format!(
        "INSERT INTO artifacts (id, job_id, artifact_type, schema_version, data, version,
                                output_name, confirmed, created_at, updated_at)
           VALUES ('pr', '{JOB}', 'create-pr', 1, '{{}}', 1, 'create-pr', 1, 1, 1);"
    ))
    .await
    .unwrap();
    // Outside the patch, but selected by base-relative gamma: judged against
    // this base, gamma's change set would name it and its key would move.
    let onto = h.advance_main("incoming.rs", "fn theirs() {}\n");

    let declined = run_wave(&h.orch, JOB).await;
    assert_eq!(h.tip(BRANCH), head, "the handed-off head is not carried");
    let (sealed, hashes, reason) = recorded_wave(&h.db, &declined).await;
    assert_eq!(sealed.as_deref(), Some(head.as_str()));
    assert_eq!(
        hashes, settled_hashes,
        "every lane keys as on the settled wave"
    );
    assert!(
        drain(&mut grants).is_empty(),
        "a settled head submits nothing: {reason:?}"
    );
    let reason = reason.unwrap_or_default();
    assert!(
        reason.contains(&format!("Carry declined: onto main@{}", &onto[..12])),
        "{reason}"
    );

    // A restart cut beta's lane before it recorded anything at this head.
    h.db.execute_script(format!(
        "DELETE FROM check_result_observations WHERE check_name = '{HELD}';
         DELETE FROM check_result_cache WHERE check_name = '{HELD}';"
    ))
    .await
    .unwrap();
    let rearmed = run_wave(&h.orch, JOB).await;
    let (sealed, hashes, _) = recorded_wave(&h.db, &rearmed).await;
    assert_eq!(sealed.as_deref(), Some(head.as_str()));
    assert_eq!(hashes, settled_hashes);
    assert_eq!(
        drain(&mut grants),
        BTreeSet::from([HELD.to_string()]),
        "only the lane without a verdict runs, on the same head"
    );
    assert_eq!(h.tip(BRANCH), head);
}
