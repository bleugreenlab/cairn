use super::*;
use cairn_config::project_source::ConfigRevision;
use cairn_core_base::storage::LocalDb;
use std::sync::Arc;

pub fn observation(id: &str, commit: &str, environment: &str) -> FreshCheckObservationWrite {
    let mut observation = FreshCheckObservationWrite {
        executor_protocol_version: None,
        manual_handle: None,
        publication_id: None,
        sealed_coordinate: SealedCheckCoordinate::new(
            commit,
            ConfigRevision::InTreeCommit(commit.into()),
            format!("tree-{commit}"),
            "input-rust",
        ),
        id: id.to_string(),
        public_handle: format!("{id:0<24}"),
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
        commit_sha: commit.to_string(),
        governing_revision: ConfigRevision::InTreeCommit(commit.to_string()),
        tree_hash: format!("tree-{commit}"),
        check_name: "rust".to_string(),
        input_hash: "input-rust".to_string(),
        environment_fingerprint: environment.to_string(),
        verdict_platform: Some("linux".to_string()),
        verdict_arch: Some("x86_64".to_string()),
        verdict_environment_hash: Some(environment.to_string()),
        exit_code: 0,
        verdict: "passed".to_string(),
        failure_kind: None,
        complete: true,
        reusable: true,
        non_reusable_reason: None,
        parser_version: 1,
        result_schema_version: 1,
        ran_at: 100,
        duration_ms: 50,
        job_id: Some("job-1".to_string()),
        run_id: Some("run-1".to_string()),
        cadence: "write".to_string(),
        executor_id: Some("executor-1".to_string()),
        executor_device_id: Some("device-1".to_string()),
        executor_connection_generation: Some(2),
        executor_cell_id: Some("cell-1".to_string()),
        executor_lease_epoch: Some(3),
        executor_started_at_unix_ms: Some(90),
        executor_finished_at_unix_ms: Some(100),
        runner_build_id: Some(cairn_checkenv::implementation_identity().to_string()),
        check_semantics_id: Some(cairn_checkenv::check_semantics_identity().to_string()),
        toolchain_fingerprint: Some("tools-1".to_string()),
        output_tail: "ok".to_string(),
        target_results_json: None,
        tests: vec![CheckTestResultRow {
            test_id: "crate::passes".to_string(),
            status: "passed".to_string(),
            duration_ms: Some(10),
            attempt_count: Some(1),
            failure_excerpt: None,
            skip_reason: None,
            declaration_source: None,
            flaky: false,
            started_offset_ms: None,
            duration_approximate: false,
        }],
    };
    observation.sealed_coordinate = SealedCheckCoordinate::new(
        observation.commit_sha.clone(),
        observation.governing_revision.clone(),
        observation.tree_hash.clone(),
        observation.input_hash.clone(),
    );
    observation
}

pub fn many_passes_result(passing: usize) -> crate::check_parsers::ParsedCheckResult {
    use crate::check_parsers::{CheckFailure, CheckTestResult, ParsedCheckResult};
    let test = |id: &str, status: &str| CheckTestResult {
        id: id.to_string(),
        status: status.to_string(),
        duration_ms: Some(12),
        attempts: 1,
        retried: false,
        flaky: false,
        failure_message: None,
        skip_reason: None,
        skip_declaration: None,
        skip_declaration_source: None,
        started_offset_ms: Some(431_208),
    };
    let mut tests: Vec<CheckTestResult> = (0..passing)
        .map(|n| {
            test(
                &format!("cairn-core execution::checks::tests::passes_{n}"),
                "passed",
            )
        })
        .collect();
    tests.push(CheckTestResult {
        failure_message: Some("assertion failed".to_string()),
        ..test("cairn-core execution::cache::testing::breaks", "failed")
    });
    tests.push(CheckTestResult {
        attempts: 2,
        retried: true,
        flaky: true,
        ..test("cairn-core decide::flaky", "passed")
    });
    tests.push(CheckTestResult {
        skip_reason: Some("nested-sandbox-exec".to_string()),
        skip_declaration: Some("manifest".to_string()),
        ..test("cairn-core sandbox::nested", "skipped")
    });
    ParsedCheckResult {
        schema_version: 1,
        complete: true,
        selection: "full".to_string(),
        tests,
        undeclared_skips: 0,
        parser: "nextest".to_string(),
        passed: passing + 1,
        failed: 1,
        suite_failures: 0,
        skipped: 1,
        deferred: 0,
        failures: vec![CheckFailure {
            name: "cairn-core execution::cache::testing::breaks".to_string(),
            message: Some("assertion failed".to_string()),
        }],
        report: None,
        phases: None,
        unverified: None,
        lint_findings: None,
        target_triple: None,
        compile_diagnostics: Vec::new(),
        plan_audit: None,
        accounting: None,
        ingestion: None,
    }
}

pub async fn cache_db() -> Arc<LocalDb> {
    let db = cairn_core_base::storage::migrated_test_db("check-result-cache-test.db").await;
    db.execute_script(
        "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project-a', 'default', 'Project A', 'PA', '/tmp/project-a', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project-b', 'default', 'Project B', 'PB', '/tmp/project-b', 1, 1);
            ",
    )
    .await
    .unwrap();
    Arc::new(db)
}

pub fn fleet_scopes(commit: &str, digest: &str) -> InfraScopes {
    InfraScopes {
        head: infra_suppression_scope("job-test", commit),
        fleet: Some(infra_fleet_scope(digest)),
        environments: Vec::new(),
        platform_heads: Vec::new(),
        fleet_blind: Vec::new(),
        lane_breaker: false,
    }
}

pub fn die_against_fleet(
    db: &Arc<LocalDb>,
    check_name: &str,
    input_hash: &str,
    commit: &str,
    digest: &str,
    transient_within_grace: bool,
) -> bool {
    let claim = claim_check_execution(
        db.clone(),
        "project-a",
        check_name,
        input_hash,
        &fleet_scopes(commit, digest),
    )
    .unwrap();
    if matches!(claim, CheckExecutionClaim::Suppressed(_)) {
        return false;
    }
    let mut failure = failing_result("project-a", input_hash, check_name, Some("infrastructure"));
    failure.tree_hash = format!("tree-{commit}");
    failure.job_id = Some("job-test".to_string());
    failure.environment_fingerprint = infra_fleet_scope(digest);
    failure.transient_within_grace = transient_within_grace;
    store_check_result(db.clone(), failure).unwrap();
    true
}

pub fn failing_result(
    project_id: &str,
    hash: &str,
    check_name: &str,
    kind: Option<&str>,
) -> CheckResultCacheWrite {
    CheckResultCacheWrite {
        exit_code: 1,
        passed: false,
        output_tail: match kind {
            Some(kind) => format!("diagnostic for {kind}"),
            None => "assertion failed".to_string(),
        },
        failure_kind: kind.map(str::to_string),
        cached: Some(false),
        environment_fingerprint: infra_suppression_scope("job-test", "commit-test"),
        ..test_result(project_id, hash, check_name)
    }
}

pub fn test_result(project_id: &str, hash: &str, check_name: &str) -> CheckResultCacheWrite {
    CheckResultCacheWrite {
        project_id: project_id.to_string(),
        tree_hash: hash.to_string(),
        input_hash: hash.to_string(),
        check_name: check_name.to_string(),
        exit_code: 0,
        passed: true,
        output_tail: "ok".to_string(),
        duration_ms: 123,
        target_results_json: None,
        job_id: None,
        cached: None,
        failure_kind: None,
        executor_id: None,
        executor_device_id: None,
        executor_connection_generation: None,
        executor_cell_id: None,
        executor_lease_epoch: None,
        executor_started_at_unix_ms: None,
        executor_finished_at_unix_ms: None,
        toolchain_fingerprint: None,
        defined_by_commit_sha: Some(format!("commit-{hash}")),
        environment_fingerprint: String::new(),
        verdict_platform: None,
        verdict_arch: None,
        verdict_environment_hash: None,
        transient_within_grace: false,
    }
}
