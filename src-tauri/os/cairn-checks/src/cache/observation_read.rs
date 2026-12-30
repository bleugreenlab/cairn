use super::aliases::{check_aliases_sql, config_source_family_sql, ALIAS_ENVIRONMENT_KEY};
use super::observation::{
    CheckAuditFindingRow, CheckResultObservationProjection, CheckTestResultRow,
    ObservationTestCounts, ObservedCellOrigin,
};
use super::rows::{
    read_revision, revision_source, run_checkpoint_cache_db, CHECK_OBSERVATION_HANDLE_INDEX,
};
use crate::check_parsers::CheckPhases;
use cairn_config::project_source::ConfigRevision;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::params;
use std::sync::Arc;

const OBSERVATION_PHASE_COLUMNS: &str = "o.phase_setup_ms,o.phase_compile_ms,o.phase_test_ms,\
     o.phase_doctest_ms,o.phase_publish_ms,o.phase_origin,o.compiled_units,\
     o.phase_passes_json,o.execution_warmth,o.cell_origin_kind,\
     o.cell_origin_distance_files,o.cell_origin_distance_crates,o.build_jobs_json";

type ObservationMeasurements = (
    Option<CheckPhases>,
    Option<String>,
    Option<ObservedCellOrigin>,
    Option<cairn_common::executor_protocol::BuildJobs>,
);

fn observation_phases(
    row: &cairn_db::turso::Row,
    at: usize,
    class_age_at: usize,
) -> DbResult<ObservationMeasurements> {
    let millis = |offset: usize| -> DbResult<Option<u64>> {
        Ok(row
            .opt_i64(at + offset)?
            .and_then(|value| u64::try_from(value).ok()))
    };
    let phases = match (
        millis(0)?,
        millis(1)?,
        millis(2)?,
        millis(3)?,
        millis(4)?,
        row.opt_text(at + 5)?,
    ) {
        (
            Some(setup_ms),
            Some(compile_ms),
            Some(test_ms),
            doctest_ms,
            Some(publish_ms),
            Some(origin),
        ) => Some(CheckPhases {
            origin,
            setup_ms,
            compile_ms,
            test_ms,
            doctest_ms: doctest_ms.unwrap_or(0),
            publish_ms,
            compiled_units: millis(6)?,
            passes: row
                .opt_text(at + 7)?
                .and_then(|passes| serde_json::from_str(&passes).ok())
                .unwrap_or_default(),
        }),
        _ => None,
    };
    let cell_origin = row.opt_text(at + 9)?.map(|kind| -> DbResult<_> {
        Ok(ObservedCellOrigin {
            kind,
            distance_files: row.opt_i64(at + 10)?,
            distance_crates: row.opt_i64(at + 11)?,
            class_age_ms: row.opt_i64(class_age_at)?,
        })
    });
    let build_jobs = row
        .opt_text(at + 12)?
        .and_then(|json| serde_json::from_str(&json).ok());
    Ok((
        phases,
        row.opt_text(at + 8)?,
        cell_origin.transpose()?,
        build_jobs,
    ))
}

const OBSERVATION_TEST_COLUMNS: &str = "test_id,status,duration_ms,attempt_count,failure_excerpt,skip_reason,declaration_source,flaky,started_offset_ms";

// WHY: Turso pushes no predicate into a compound select, so the id filter sits in each arm; filtered
// outside, the union materializes every test row (16 s vs 75 ms).
const OBSERVATION_TEST_OUTCOMES: &str =
    "(SELECT test_id,status,duration_ms,attempt_count,failure_excerpt,skip_reason,
             declaration_source,flaky,started_offset_ms
        FROM check_test_results WHERE observation_id=?1
      UNION ALL
      SELECT test_id,'deferred',duration_ms,attempt_count,NULL,NULL,NULL,0,NULL
        FROM check_deferred_tests WHERE observation_id=?1) outcomes";

pub(super) fn observation_tests_sql() -> String {
    format!("SELECT {OBSERVATION_TEST_COLUMNS} FROM {OBSERVATION_TEST_OUTCOMES} ORDER BY test_id")
}

pub(super) async fn observation_outcomes(
    conn: &cairn_core_base::storage::TrackedConnection,
    id: &str,
) -> DbResult<Vec<CheckTestResultRow>> {
    let mut rows = conn.query(observation_tests_sql(), params![id]).await?;
    let mut tests = Vec::new();
    while let Some(row) = rows.next().await? {
        tests.push(observation_test_row(&row)?);
    }
    drop(rows);
    let passes = cairn_db::storage::check_passes::plain_passes_of(conn, id).await?;
    if !passes.is_empty() {
        tests.extend(
            passes
                .into_iter()
                .map(|pass| CheckTestResultRow::plain_pass(pass.test_id, pass.duration_ms)),
        );
        tests.sort_by(|a, b| a.test_id.cmp(&b.test_id));
    }
    Ok(tests)
}

async fn observation_test_page(
    conn: &cairn_core_base::storage::TrackedConnection,
    id: &str,
    status: Option<&str>,
    name: Option<&str>,
    limit: Option<usize>,
    offset: usize,
) -> DbResult<(Vec<CheckTestResultRow>, usize)> {
    let matching: Vec<CheckTestResultRow> = observation_outcomes(conn, id)
        .await?
        .into_iter()
        .filter(|test| status.is_none_or(|status| test.status == status))
        .filter(|test| name.is_none_or(|name| test.test_id.contains(name)))
        .collect();
    let total = matching.len();
    let mut page: Vec<CheckTestResultRow> = matching.into_iter().skip(offset).collect();
    if let Some(limit) = limit {
        page.truncate(limit);
    }
    Ok((page, total))
}

async fn observation_audit_findings(
    conn: &cairn_core_base::storage::TrackedConnection,
    id: &str,
) -> DbResult<(Vec<CheckAuditFindingRow>, usize)> {
    let mut rows = conn
        .query(
            "SELECT finding_id,status,rule,table_name,file,statement,issue,known_shape,excerpt
               FROM check_audit_findings WHERE observation_id=?1 AND status<>'reported'
              ORDER BY CASE status WHEN 'failed' THEN 0 WHEN 'stale' THEN 1 ELSE 2 END,
                       file, statement",
            params![id],
        )
        .await?;
    let mut findings = Vec::new();
    while let Some(row) = rows.next().await? {
        findings.push(CheckAuditFindingRow {
            finding_id: row.text(0)?,
            status: row.text(1)?,
            rule: row.text(2)?,
            table_name: row.text(3)?,
            file: row.text(4)?,
            statement: row.text(5)?,
            issue: row.opt_text(6)?,
            known_shape: row.opt_text(7)?,
            excerpt: row.opt_text(8)?,
        });
    }
    let mut count = conn
        .query(
            "SELECT COUNT(*) FROM check_audit_findings
              WHERE observation_id=?1 AND status='reported'",
            params![id],
        )
        .await?;
    let reported = match count.next().await? {
        Some(row) => row.i64(0)? as usize,
        None => 0,
    };
    Ok((findings, reported))
}

pub(super) fn observation_test_totals_sql() -> String {
    format!("SELECT status,COUNT(*),COUNT(skip_reason) FROM {OBSERVATION_TEST_OUTCOMES} GROUP BY status")
}

async fn observation_test_totals(
    conn: &cairn_core_base::storage::TrackedConnection,
    id: &str,
) -> DbResult<ObservationTestCounts> {
    let mut rows = conn
        .query(observation_test_totals_sql(), params![id])
        .await?;
    let mut counts = ObservationTestCounts::default();
    while let Some(row) = rows.next().await? {
        let count = row.i64(1)? as usize;
        match row.text(0)?.as_str() {
            "passed" => counts.passed = count,
            "failed" => counts.failed = count,
            "skipped" => {
                counts.skipped = count;
                counts.self_skipped = row.i64(2)? as usize;
            }
            "deferred" => counts.deferred = count,
            _ => {}
        }
    }
    drop(rows);
    counts.passed += cairn_db::storage::check_passes::plain_pass_count(conn, id).await?;
    Ok(counts)
}

fn observation_test_row(row: &cairn_db::turso::Row) -> DbResult<CheckTestResultRow> {
    Ok(CheckTestResultRow {
        test_id: row.text(0)?,
        status: row.text(1)?,
        duration_ms: row.opt_i64(2)?,
        attempt_count: row.opt_i64(3)?,
        failure_excerpt: row.opt_text(4)?,
        skip_reason: row.opt_text(5)?,
        declaration_source: row.opt_text(6)?,
        flaky: row.i64(7)? != 0,
        started_offset_ms: row.opt_i64(8)?,
        duration_approximate: false,
    })
}

fn compact_result(json: Option<String>) -> Option<crate::check_parsers::ParsedCheckResult> {
    json.and_then(|json| serde_json::from_str(&json).ok())
}

#[allow(clippy::too_many_arguments)]
pub fn get_check_result_observation(
    db: Arc<LocalDb>,
    project_id: &str,
    commit_sha: &str,
    check_name: &str,
    environment_fingerprint: &str,
    result_schema_version: i64,
    status: Option<&str>,
    name: Option<&str>,
    limit: Option<usize>,
    offset: usize,
) -> Result<Option<CheckResultObservationProjection>, String> {
    get_check_result_observation_at_revision(
        db,
        project_id,
        commit_sha,
        check_name,
        environment_fingerprint,
        result_schema_version,
        None,
        status,
        name,
        limit,
        offset,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn get_check_result_observation_at_revision(
    db: Arc<LocalDb>,
    project_id: &str,
    commit_sha: &str,
    check_name: &str,
    environment_fingerprint: &str,
    result_schema_version: i64,
    revision: Option<&ConfigRevision>,
    status: Option<&str>,
    name: Option<&str>,
    limit: Option<usize>,
    offset: usize,
) -> Result<Option<CheckResultObservationProjection>, String> {
    if let Some(revision) = revision {
        revision.validate_for_project(project_id)?;
    }
    let revision = revision.cloned();
    let keys = (
        project_id.to_string(),
        commit_sha.to_string(),
        check_name.to_string(),
        environment_fingerprint.to_string(),
        status.map(str::to_string),
        name.map(str::to_string),
    );
    run_checkpoint_cache_db(async move {
        db.read(|conn| {
            let keys = keys.clone();
            let revision = revision.clone();
            Box::pin(async move {
                let alias_family = config_source_family_sql("?6", "a.config_source");
                let source_family = config_source_family_sql("?6", "o.config_source");
                let aliases = check_aliases_sql(ALIAS_ENVIRONMENT_KEY, "");
                let mut rows = conn.query(
                    format!("SELECT a.disposition,a.tree_hash,a.input_hash,a.evaluated_at,
                            o.id,o.project_id,o.commit_sha,o.tree_hash,o.check_name,o.input_hash,
                            o.environment_fingerprint,o.exit_code,o.verdict,o.failure_kind,o.complete,
                            o.reusable,o.non_reusable_reason,o.parser_version,o.result_schema_version,
                            o.ran_at,o.duration_ms,o.job_id,o.run_id,o.cadence,o.executor_id,
                            o.executor_device_id,o.executor_connection_generation,o.executor_slot_id,
                            o.executor_lease_epoch,o.executor_started_at_unix_ms,
                            o.executor_finished_at_unix_ms,o.runner_build_id,o.toolchain_fingerprint,
                            o.output_tail,json_object('source',a.config_source,'commit',a.defined_by_commit_sha,'project',a.config_project_id,'store',a.config_store_sha),json_object('source',o.config_source,'commit',o.defined_by_commit_sha,'project',o.config_project_id,'store',o.config_store_sha),
                            o.verdict_platform,o.verdict_arch,o.selection,o.deferred_count,
                            {OBSERVATION_PHASE_COLUMNS},o.verdict_result_json,o.number,
                            o.plan_audit_state,o.plan_audit_note,o.nested_sandbox_lane,
                            o.cell_class_age_ms,o.executor_protocol_version
                       FROM {aliases} a
                       JOIN check_result_observations o ON o.id=a.source_observation_id
                      WHERE (?6 IS NULL
                             OR ({alias_family} AND {source_family} AND a.config_store_sha IS ?7))
                      ORDER BY a.evaluated_at DESC, o.ran_at DESC LIMIT 1"),
                    params![keys.0.as_str(),keys.1.as_str(),keys.2.as_str(),keys.3.as_str(),result_schema_version, revision.as_ref().map(revision_source), revision.as_ref().and_then(ConfigRevision::workspace_commit).map(|(_,s)|s)]
                ).await?;
                let Some(row) = rows.next().await? else { return Ok(None); };
                let observation_id = row.text(4)?;
                let (phases, execution_warmth, cell_origin, build_jobs) =
                    observation_phases(&row, 40, 58)?;
                let (audit_findings, audit_reported) =
                    observation_audit_findings(conn, &observation_id).await?;
                let mut projection = CheckResultObservationProjection {
                    disposition: row.text(0)?,
                    defined_by_commit_sha: read_revision(&row, 34)?.and_then(|r| r.in_tree_commit().map(str::to_owned)),
                    governing_revision: read_revision(&row, 34)?,
                    source_defined_by_commit_sha: read_revision(&row, 35)?.and_then(|r| r.in_tree_commit().map(str::to_owned)),
                    source_governing_revision: read_revision(&row, 35)?,
                    evaluated_tree_hash: row.text(1)?,
                    evaluated_input_hash: row.text(2)?, evaluated_at: row.i64(3)?,
                    observation_id: observation_id.clone(), project_id: row.text(5)?,
                    source_commit_sha: row.text(6)?, source_tree_hash: row.text(7)?,
                    check_name: row.text(8)?, source_input_hash: row.text(9)?,
                    environment_fingerprint: row.text(10)?, exit_code: row.i64(11)? as i32,
                    verdict: row.text(12)?, failure_kind: row.opt_text(13)?,
                    complete: row.i64(14)? != 0, reusable: row.i64(15)? != 0,
                    non_reusable_reason: row.opt_text(16)?, parser_version: row.i64(17)?,
                    result_schema_version: row.i64(18)?, ran_at: row.i64(19)?,
                    duration_ms: row.i64(20)?, job_id: row.opt_text(21)?, run_id: row.opt_text(22)?,
                    cadence: row.text(23)?, executor_id: row.opt_text(24)?,
                    executor_device_id: row.opt_text(25)?, executor_connection_generation: row.opt_i64(26)?,
                    executor_cell_id: row.opt_text(27)?, executor_lease_epoch: row.opt_i64(28)?,
                    executor_started_at_unix_ms: row.opt_i64(29)?,
                    executor_finished_at_unix_ms: row.opt_i64(30)?, runner_build_id: row.opt_text(31)?,
                    toolchain_fingerprint: row.opt_text(32)?,
                    verdict_platform: row.opt_text(36)?, verdict_arch: row.opt_text(37)?,
                    output_tail: row.text(33)?,
                    selection: row.opt_text(38)?, deferred_count: row.i64(39)?,
                    phases, execution_warmth, cell_origin, build_jobs,
                    nested_sandbox_lane: row.opt_text(57)?,
                    executor_protocol_version: row.opt_i64(59)?, tests: Vec::new(),
                    persisted_counts: observation_test_totals(conn, &observation_id).await?,
                    verdict_result: compact_result(row.opt_text(53)?),
                    number: row.opt_i64(54)?.and_then(|n| u64::try_from(n).ok()),
                    plan_audit_state: row.opt_text(55)?, plan_audit_note: row.opt_text(56)?,
                    audit_findings, audit_reported,
                    test_total: 0, test_offset: offset,
                };
                drop(rows);
                let (tests, total) = observation_test_page(
                    conn, &observation_id, keys.4.as_deref(), keys.5.as_deref(), limit, offset,
                ).await?;
                projection.tests = tests;
                projection.test_total = total;
                Ok(Some(projection))
            })
        }).await.map_err(|e| format!("Failed to load check observation: {e}"))
    })
}

pub(super) fn observation_by_handle_sql() -> String {
    observation_row_sql(&format!(
        "check_result_observations o INDEXED BY {CHECK_OBSERVATION_HANDLE_INDEX}
          WHERE o.project_id=?1 AND o.public_handle=?2 AND o.public_handle IS NOT NULL"
    ))
}

fn observation_by_id_sql() -> String {
    observation_row_sql("check_result_observations o WHERE o.project_id=?1 AND o.id=?2")
}

fn observation_row_sql(source: &str) -> String {
    format!(
        "SELECT o.id,o.project_id,o.commit_sha,o.tree_hash,o.check_name,o.input_hash,
                o.environment_fingerprint,o.exit_code,o.verdict,o.failure_kind,o.complete,
                o.reusable,o.non_reusable_reason,o.parser_version,o.result_schema_version,
                o.ran_at,o.duration_ms,o.job_id,o.run_id,o.cadence,o.executor_id,
                o.executor_device_id,o.executor_connection_generation,o.executor_slot_id,
                o.executor_lease_epoch,o.executor_started_at_unix_ms,
                o.executor_finished_at_unix_ms,o.runner_build_id,o.toolchain_fingerprint,
                o.output_tail,json_object('source',o.config_source,'commit',o.defined_by_commit_sha,'project',o.config_project_id,'store',o.config_store_sha),o.verdict_platform,o.verdict_arch,
                o.selection,o.deferred_count,{OBSERVATION_PHASE_COLUMNS},o.verdict_result_json,
                o.plan_audit_state,o.plan_audit_note,o.nested_sandbox_lane,o.number,
                o.cell_class_age_ms,o.executor_protocol_version
           FROM {source}"
    )
}

pub fn get_check_result_observation_by_handle(
    db: Arc<LocalDb>,
    project_id: &str,
    public_handle: &str,
) -> Result<Option<CheckResultObservationProjection>, String> {
    load_observation_row(db, observation_by_handle_sql(), project_id, public_handle)
}

pub fn get_check_result_observation_by_id(
    db: Arc<LocalDb>,
    project_id: &str,
    observation_id: &str,
) -> Result<Option<CheckResultObservationProjection>, String> {
    load_observation_row(db, observation_by_id_sql(), project_id, observation_id)
}

fn load_observation_row(
    db: Arc<LocalDb>,
    sql: String,
    project_id: &str,
    key: &str,
) -> Result<Option<CheckResultObservationProjection>, String> {
    let keys = (project_id.to_string(), key.to_string());
    run_checkpoint_cache_db(async move {
        db.read(|conn| {
            let keys = keys.clone();
            let sql = sql.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(sql, params![keys.0.as_str(), keys.1.as_str()])
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                let id = row.text(0)?;
                let (phases, execution_warmth, cell_origin, build_jobs) =
                    observation_phases(&row, 35, 53)?;
                let (audit_findings, audit_reported) =
                    observation_audit_findings(conn, &id).await?;
                let mut projection = CheckResultObservationProjection {
                    disposition: "fresh".into(),
                    defined_by_commit_sha: read_revision(&row, 30)?
                        .and_then(|r| r.in_tree_commit().map(str::to_owned)),
                    governing_revision: read_revision(&row, 30)?,
                    source_defined_by_commit_sha: read_revision(&row, 30)?
                        .and_then(|r| r.in_tree_commit().map(str::to_owned)),
                    source_governing_revision: read_revision(&row, 30)?,
                    evaluated_tree_hash: row.text(3)?,
                    evaluated_input_hash: row.text(5)?,
                    evaluated_at: row.i64(15)?,
                    observation_id: id.clone(),
                    project_id: row.text(1)?,
                    source_commit_sha: row.text(2)?,
                    source_tree_hash: row.text(3)?,
                    check_name: row.text(4)?,
                    source_input_hash: row.text(5)?,
                    environment_fingerprint: row.text(6)?,
                    exit_code: row.i64(7)? as i32,
                    verdict: row.text(8)?,
                    failure_kind: row.opt_text(9)?,
                    complete: row.i64(10)? != 0,
                    reusable: row.i64(11)? != 0,
                    non_reusable_reason: row.opt_text(12)?,
                    parser_version: row.i64(13)?,
                    result_schema_version: row.i64(14)?,
                    ran_at: row.i64(15)?,
                    duration_ms: row.i64(16)?,
                    job_id: row.opt_text(17)?,
                    run_id: row.opt_text(18)?,
                    cadence: row.text(19)?,
                    executor_id: row.opt_text(20)?,
                    executor_device_id: row.opt_text(21)?,
                    executor_connection_generation: row.opt_i64(22)?,
                    executor_cell_id: row.opt_text(23)?,
                    executor_lease_epoch: row.opt_i64(24)?,
                    executor_started_at_unix_ms: row.opt_i64(25)?,
                    executor_finished_at_unix_ms: row.opt_i64(26)?,
                    runner_build_id: row.opt_text(27)?,
                    toolchain_fingerprint: row.opt_text(28)?,
                    verdict_platform: row.opt_text(31)?,
                    verdict_arch: row.opt_text(32)?,
                    output_tail: row.text(29)?,
                    selection: row.opt_text(33)?,
                    deferred_count: row.i64(34)?,
                    phases,
                    execution_warmth,
                    cell_origin,
                    build_jobs,
                    nested_sandbox_lane: row.opt_text(51)?,
                    executor_protocol_version: row.opt_i64(54)?,
                    tests: Vec::new(),
                    persisted_counts: observation_test_totals(conn, &id).await?,
                    verdict_result: compact_result(row.opt_text(48)?),
                    number: row.opt_i64(52)?.and_then(|n| u64::try_from(n).ok()),
                    plan_audit_state: row.opt_text(49)?,
                    plan_audit_note: row.opt_text(50)?,
                    audit_findings,
                    audit_reported,
                    test_total: 0,
                    test_offset: 0,
                };
                drop(rows);
                projection.tests = observation_outcomes(conn, &id).await?;
                projection.test_total = projection.tests.len();
                Ok(Some(projection))
            })
        })
        .await
        .map_err(|e| format!("Failed to load check observation: {e}"))
    })
}

pub async fn get_check_observation_number_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_id: &str,
    observation_id: &str,
) -> DbResult<Option<u64>> {
    let mut rows = conn
        .query(
            "SELECT number FROM check_result_observations WHERE project_id=?1 AND id=?2",
            params![project_id, observation_id],
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(row.opt_i64(0)?.and_then(|n| u64::try_from(n).ok())),
        None => Ok(None),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservationMachine {
    pub executor_id: Option<String>,
    pub verdict_platform: Option<String>,
    pub verdict_arch: Option<String>,
    pub toolchain_fingerprint: Option<String>,
}

pub fn get_check_observation_machine(
    db: Arc<LocalDb>,
    project_id: &str,
    observation_id: &str,
) -> Result<Option<ObservationMachine>, String> {
    let keys = (project_id.to_string(), observation_id.to_string());
    run_checkpoint_cache_db(async move {
        db.read(|conn| {
            let keys = keys.clone();
            Box::pin(async move {
                let mut rows = conn.query(
                    "SELECT executor_id, verdict_platform, toolchain_fingerprint, verdict_arch FROM check_result_observations WHERE project_id=?1 AND id=?2",
                    params![keys.0.as_str(), keys.1.as_str()],
                ).await?;
                match rows.next().await? {
                    Some(row) => Ok(Some(ObservationMachine {
                        executor_id: row.opt_text(0)?,
                        verdict_platform: row.opt_text(1)?,
                        verdict_arch: row.opt_text(3)?,
                        toolchain_fingerprint: row.opt_text(2)?,
                    })),
                    None => Ok(None),
                }
            })
        }).await.map_err(|e| format!("Failed to load check observation machine: {e}"))
    })
}
