use super::*;
use crate::cache::testing::cache_db;
use crate::check_identity::check_toolchain_identity;
use cairn_config::project_source::ConfigRevision;
use cairn_core_base::storage::LocalDb;
use std::collections::HashMap;
use std::sync::Arc;

fn current_check_environment_fingerprint() -> String {
    cairn_checkenv::local_fingerprint(Vec::new())
}

fn frontend_head_verdicts(
    db: Arc<LocalDb>,
    tree_hash: &str,
    job_id: &str,
    commit_sha: &str,
) -> Vec<CheckResultCacheEntry> {
    let checks = HashMap::from([(
        "frontend".to_string(),
        serde_yaml::from_str(
            "command: bunx vitest run\nexecutor: {requiredToolchains: [bun, rust]}",
        )
        .unwrap(),
    )]);
    let input_hashes = HashMap::from([("frontend".to_string(), "ih-frontend".to_string())]);
    head_verdicts(
        db,
        "project-a",
        &checks,
        crate::cache::HeadVerdictKeys {
            base_lint: None,
            tree_hash,
            input_hashes: &input_hashes,
            job_id,
            commit_sha,
            base_commit: None,
            earlier_builds: &[],
            governing_revision: &ConfigRevision::InTreeCommit(commit_sha.into()),
            expected_toolchain: test_expected_toolchain(),
        },
        &HashMap::new(),
    )
    .unwrap()
    .into_iter()
    .map(|lane| lane.row)
    .collect()
}

fn reusable_observation_for(
    check_name: &str,
    input_hash: &str,
    environment_fingerprint: String,
) -> FreshCheckObservationWrite {
    FreshCheckObservationWrite {
        executor_protocol_version: None,
        manual_handle: None,
        publication_id: None,
        sealed_coordinate: crate::cache::SealedCheckCoordinate::new(
            "commit-source",
            ConfigRevision::InTreeCommit(("commit-source").into()),
            "tree-source",
            input_hash,
        ),
        id: format!("obs-{check_name}"),
        public_handle: format!("handle-{check_name}"),
        infra_reset_scopes: Vec::new(),
        nested_sandbox_lane: None,
        compile_diagnostic_json: None,
        failure_signature: None,
        placement_facts: None,
        substrate_shape: None,
        selection: None,
        deferred_count: 0,
        plan_audit_state: None,
        plan_audit_note: None,
        audit_findings: Vec::new(),
        phases: None,
        execution_warmth: None,
        cell_origin: None,
        build_jobs: None,
        project_id: "project-a".to_string(),
        commit_sha: "commit-source".to_string(),
        governing_revision: ConfigRevision::InTreeCommit("commit-source".into()),
        tree_hash: "tree-source".to_string(),
        check_name: check_name.to_string(),
        input_hash: input_hash.to_string(),
        environment_fingerprint,
        exit_code: 0,
        verdict: "passed".to_string(),
        failure_kind: None,
        complete: true,
        reusable: true,
        non_reusable_reason: None,
        parser_version: crate::check_identity::CHECK_PARSER_VERSION as i64,
        result_schema_version: crate::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64,
        ran_at: 100,
        duration_ms: 1,
        job_id: Some("job-a".to_string()),
        run_id: None,
        cadence: "write".to_string(),
        executor_id: None,
        executor_device_id: None,
        executor_connection_generation: None,
        executor_cell_id: None,
        executor_lease_epoch: None,
        executor_started_at_unix_ms: None,
        executor_finished_at_unix_ms: None,
        runner_build_id: Some(cairn_checkenv::implementation_identity().to_string()),
        check_semantics_id: Some(cairn_checkenv::check_semantics_identity().to_string()),
        toolchain_fingerprint: Some(test_expected_toolchain().to_string()),
        output_tail: "cached".to_string(),
        target_results_json: None,
        tests: Vec::new(),
        verdict_platform: Some(crate::check_identity::gating_platform().to_string()),
        verdict_arch: Some(std::env::consts::ARCH.to_string()),
        verdict_environment_hash: Some(test_verdict_environment(
            &cairn_checkenv::verdict_environment_hash(Vec::<String>::new(), |_| None),
        )),
    }
}

fn reusable_observation(environment_fingerprint: String) -> FreshCheckObservationWrite {
    reusable_observation_for("frontend", "ih-frontend", environment_fingerprint)
}

fn test_expected_toolchain() -> &'static str {
    check_toolchain_identity()
}

fn test_verdict_environment(declared: &str) -> String {
    cairn_checkenv::verdict_environment_with_runtime(
        declared,
        &cairn_checkenv::runtime_versions(["bun", "rustc"], Some(test_expected_toolchain())),
    )
}

#[tokio::test]
async fn heads_sharing_inputs_both_see_a_reusable_verdict() {
    let db = cache_db().await;
    record_fresh_check_observation(
        db.clone(),
        reusable_observation(current_check_environment_fingerprint()),
    )
    .unwrap();
    for (tree, job, commit) in [
        ("tree-source", "job-a", "commit-source"),
        ("tree-other", "job-b", "commit-other"),
    ] {
        let rows = frontend_head_verdicts(db.clone(), tree, job, commit);
        assert_eq!(rows.len(), 1, "{tree} must see the shared verdict");
        assert!(rows[0].passed);
    }
}

#[tokio::test]
async fn a_non_reusable_green_answers_only_the_head_that_produced_it() {
    let db = cache_db().await;
    let mut retried = reusable_observation(current_check_environment_fingerprint());
    retried.reusable = false;
    retried.non_reusable_reason = Some("passed only after a retry".to_string());
    record_fresh_check_observation(db.clone(), retried).unwrap();

    assert!(
        frontend_head_verdicts(db.clone(), "tree-other", "job-b", "commit-other").is_empty(),
        "reuse would execute this lane, so it holds no verdict on another head"
    );
    let own = frontend_head_verdicts(db, "tree-source", "job-a", "commit-source");
    assert_eq!(
        own.len(),
        1,
        "the producing head keeps its own diagnostic row"
    );
}

#[tokio::test]
async fn a_verdict_outside_the_platform_trust_set_answers_no_other_head() {
    let db = cache_db().await;
    let mut foreign = reusable_observation(current_check_environment_fingerprint());
    foreign.verdict_platform = Some("plan9".to_string());
    record_fresh_check_observation(db.clone(), foreign).unwrap();

    assert!(
        frontend_head_verdicts(db, "tree-other", "job-b", "commit-other").is_empty(),
        "a plan9 verdict is untrusted for a check gating on this host's platform"
    );
}

#[tokio::test]
async fn a_verdict_from_another_verdict_environment_answers_no_other_head() {
    let db = cache_db().await;
    let mut elsewhere = reusable_observation(current_check_environment_fingerprint());
    elsewhere.verdict_environment_hash = Some("another-environment".to_string());
    record_fresh_check_observation(db.clone(), elsewhere).unwrap();

    assert!(frontend_head_verdicts(db, "tree-other", "job-b", "commit-other").is_empty());
}

fn related_head_verdicts(
    db: Arc<LocalDb>,
    tree_hash: &str,
    commit_sha: &str,
    whole_suite: &HashMap<String, String>,
) -> Vec<(Option<String>, bool, Option<String>)> {
    let checks = HashMap::from([(
        "frontend".to_string(),
        serde_yaml::from_str(
            "command: bunx vitest related {changedFiles}\nexecutor: {requiredToolchains: [bun, rust]}",
        )
        .unwrap(),
    )]);
    let keyed = |hash: &str| HashMap::from([("frontend".to_string(), hash.to_string())]);
    head_verdicts(
        db,
        "project-a",
        &checks,
        crate::cache::HeadVerdictKeys {
            base_lint: None,
            tree_hash,
            input_hashes: &keyed("ih-expanded"),
            job_id: "job-a",
            commit_sha,
            base_commit: None,
            earlier_builds: &[crate::cache::BuildInputHashes {
                build: cairn_checkenv::check_semantics_identity().to_string(),
                input_hashes: keyed("ih-template"),
            }],
            governing_revision: &ConfigRevision::InTreeCommit(commit_sha.into()),
            expected_toolchain: test_expected_toolchain(),
        },
        whole_suite,
    )
    .unwrap()
    .into_iter()
    .map(|lane| {
        (
            lane.row.source_observation_id,
            lane.row.passed,
            lane.earlier_build,
        )
    })
    .collect()
}

fn related_observation(
    id: &str,
    input_hash: &str,
    passed: bool,
    ran_at: i64,
) -> FreshCheckObservationWrite {
    let mut row = reusable_observation_for(
        "frontend",
        input_hash,
        current_check_environment_fingerprint(),
    );
    row.id = id.to_string();
    row.public_handle = format!("handle-{id}");
    row.ran_at = ran_at;
    if !passed {
        row.exit_code = 1;
        row.verdict = "failed".to_string();
    }
    row
}

#[tokio::test]
async fn the_newest_answer_wins_across_the_expanded_and_template_keys() {
    let db = cache_db().await;
    let read = |whole_suite: &HashMap<String, String>| {
        related_head_verdicts(db.clone(), "tree-source", "commit-source", whole_suite)
    };
    let answer = |id: &str, passed: bool| vec![(Some(id.to_string()), passed, None)];
    let record = |id: &str, hash: &str, passed: bool, ran_at: i64| {
        record_fresh_check_observation(db.clone(), related_observation(id, hash, passed, ran_at))
            .unwrap();
    };
    record("expanded-green", "ih-expanded", true, 100);
    record("suite-tied", "ih-suite", true, 200);
    record("template-red", "ih-template", false, 200);
    let whole_suite = HashMap::from([("frontend".to_string(), "ih-suite".to_string())]);
    assert_eq!(
        read(&whole_suite),
        answer("template-red", false),
        "neither an older related green nor a tied whole-suite green hides the recorded red"
    );
    record("suite-green", "ih-suite", true, 300);
    assert_eq!(
        read(&whole_suite),
        answer("suite-green", true),
        "a strictly newer whole-suite green supersedes the template-keyed red"
    );
    record("expanded-newer", "ih-expanded", true, 400);
    assert_eq!(read(&whole_suite), answer("expanded-newer", true));
}

#[tokio::test]
async fn a_template_keyed_verdict_reuses_only_within_its_environment_and_platform() {
    type Change = fn(&mut FreshCheckObservationWrite);
    let cases: [(Change, bool); 3] = [
        (|_| {}, true),
        (
            |row| row.verdict_environment_hash = Some("another-environment".to_string()),
            false,
        ),
        (
            |row| row.verdict_platform = Some("plan9".to_string()),
            false,
        ),
    ];
    for (change, answers) in cases {
        let db = cache_db().await;
        let mut row = related_observation("template-green", "ih-template", true, 100);
        change(&mut row);
        record_fresh_check_observation(db.clone(), row).unwrap();
        let rows = related_head_verdicts(db, "tree-other", "commit-other", &HashMap::new());
        assert_eq!(!rows.is_empty(), answers);
    }
}

use crate::inputs::{ResolvedInputs, TreeSnapshot};
use crate::selection::{observed_verdict_environment_hash, plan_checks, CheckPlan};

const BUN_1_3_14: &str =
    "rustc=rustc 1.97.1 (8bab26f4f 2026-07-14)\nhost: x86_64-unknown-linux-gnu;bun=1.3.14";
const BUN_1_4_4: &str =
    "rustc=rustc 1.97.1 (8bab26f4f 2026-07-14)\nhost: x86_64-unknown-linux-gnu;bun=1.4.4";
const BUN_DECLARED: &str = "command: bun run test:api\nexecutor:\n  requiredToolchains: [bun]\n";
const RUSTC_DECLARED: &str =
    "command: cargo check --locked\nexecutor:\n  requiredToolchains: [rust]\n";

fn runtime_plan(yaml: &str, expected: &str) -> CheckPlan {
    let checks = HashMap::from([("lane".into(), serde_yaml::from_str(yaml).unwrap())]);
    let inputs = ResolvedInputs::resolve(&checks, &HashMap::new(), &TreeSnapshot::empty());
    plan_checks(&checks, &inputs, &[], expected).pop().unwrap()
}

fn green_measured_under(
    planned: &CheckPlan,
    id: &str,
    toolchain: &str,
    ran_at: i64,
) -> FreshCheckObservationWrite {
    let mut observation =
        reusable_observation_for(&planned.name, "input-runtime", format!("env-{id}"));
    observation.id = id.to_string();
    observation.public_handle = format!("handle-{id}");
    observation.ran_at = ran_at;
    observation.toolchain_fingerprint = Some(toolchain.to_string());
    observation.verdict_environment_hash = observed_verdict_environment_hash(
        planned,
        Some(cairn_checkenv::verdict_environment_hash(
            planned.verdict_environment_names.clone(),
            |name| std::env::var(name).ok(),
        )),
        Some(toolchain),
    );
    observation
}

async fn greens_a_bun_release_apart(yaml: &str) -> Arc<LocalDb> {
    let db = cache_db().await;
    let older = green_measured_under(&runtime_plan(yaml, BUN_1_3_14), "obs-1314", BUN_1_3_14, 100);
    let newer = green_measured_under(&runtime_plan(yaml, BUN_1_4_4), "obs-144", BUN_1_4_4, 200);
    record_fresh_check_observation(db.clone(), older).unwrap();
    record_fresh_check_observation(db.clone(), newer).unwrap();
    db
}

fn answered_by(db: &Arc<LocalDb>, yaml: &str, expected: &str) -> Option<String> {
    reusable_verdict_for_plan(
        db.clone(),
        "project-a",
        &ConfigRevision::InTreeCommit("commit-source".into()),
        &runtime_plan(yaml, expected),
        "input-runtime",
        &[],
    )
    .map(|reused| reused.source_observation_id)
}

#[tokio::test]
async fn a_bun_declared_check_is_answered_only_under_its_own_bun() {
    let db = greens_a_bun_release_apart(BUN_DECLARED).await;
    assert_eq!(
        answered_by(&db, BUN_DECLARED, BUN_1_3_14).as_deref(),
        Some("obs-1314")
    );
    assert_eq!(
        answered_by(
            &db,
            BUN_DECLARED,
            &BUN_1_4_4.replace("bun=1.4.4", "bun=1.3.13")
        ),
        None,
        "no Bun 1.3.13 run exists to answer for one"
    );
}

#[tokio::test]
async fn an_impact_slice_verdict_misses_when_its_measured_bun_differs() {
    let yaml = "command: bun run check:migrations\ntree: impact\nbaseRelative: true\nimpact: [migrations/**]\nexecutor:\n  requiredToolchains: [bun]\n";
    let db = cache_db().await;
    let plan = runtime_plan(yaml, BUN_1_4_4);
    let observed = green_measured_under(&plan, "slice-bun", BUN_1_3_14, 100);
    record_fresh_check_observation(db.clone(), observed).unwrap();
    assert_eq!(
        answered_by(&db, yaml, BUN_1_3_14).as_deref(),
        Some("slice-bun")
    );
    assert_eq!(answered_by(&db, yaml, BUN_1_4_4), None);
    assert_eq!(
        answered_by(
            &db,
            yaml,
            &BUN_1_3_14.replace("rustc 1.97.1", "rustc 1.99.1")
        )
        .as_deref(),
        Some("slice-bun"),
        "the slice's Rust version is not part of the migrations verdict",
    );
}

#[tokio::test]
async fn a_rustc_declared_check_is_not_separated_by_bun() {
    let db = greens_a_bun_release_apart(RUSTC_DECLARED).await;
    assert_eq!(
        answered_by(&db, RUSTC_DECLARED, BUN_1_3_14).as_deref(),
        Some("obs-144")
    );
    assert_eq!(
        answered_by(
            &db,
            RUSTC_DECLARED,
            &BUN_1_4_4.replace("rustc 1.97.1", "rustc 1.98.0")
        ),
        None,
        "its own instrument still separates it"
    );
}
