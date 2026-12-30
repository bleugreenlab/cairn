use super::infra::OBSERVED_INFRA_FAILURE_BOUND;
use cairn_config::project_source::ConfigRevision;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::params;
use std::sync::Arc;

// WHY: Turso keeps no table statistics, so lane lookups that do not name this index plan through a
// project_id-only index and walk the project's whole history (355 ms vs 2 ms).
pub const CHECK_RESULT_CACHE_KEY_INDEX: &str = "sqlite_autoindex_check_result_cache_1";

// WHY: Turso substitutes this partial index only when the WHERE clause restates `public_handle IS
// NOT NULL`; naming it without the clause is refused.
pub(super) const CHECK_OBSERVATION_HANDLE_INDEX: &str =
    "idx_check_result_observations_public_handle";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RowFamily {
    Verdict,
    InfraSuppression,
}

impl RowFamily {
    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::Verdict => "verdict",
            Self::InfraSuppression => "infra_suppression",
        }
    }

    pub(super) fn predicate(self, column: &str) -> String {
        format!("{column} = '{}'", self.as_str())
    }
}

pub fn verdict_row_predicate(column: &str) -> String {
    RowFamily::Verdict.predicate(column)
}

pub(super) fn passing_row_sql() -> String {
    format!(
        "SELECT project_id, tree_hash, input_hash, check_name, exit_code,
                passed, output_tail, duration_ms, ran_at, target_results_json,
                job_id, cached, failure_kind, executor_id, executor_device_id,
                executor_connection_generation, executor_slot_id, executor_lease_epoch,
                executor_started_at_unix_ms, executor_finished_at_unix_ms,
                toolchain_fingerprint, infra_failure_streak,
                json_object('source',config_source,'commit',defined_by_commit_sha,'project',config_project_id,'store',config_store_sha), source_observation_id, source_observation_evicted
           FROM check_result_cache INDEXED BY {CHECK_RESULT_CACHE_KEY_INDEX}
          WHERE project_id = ?1 AND check_name = ?2 AND input_hash = ?3
            AND {} AND passed = 1 AND failure_kind IS NULL",
        RowFamily::Verdict.predicate("row_family"),
    )
}

pub async fn check_result_for_observation_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_id: &str,
    check_name: &str,
    input_hash: &str,
    observation_id: &str,
) -> DbResult<Option<CheckResultCacheEntry>> {
    let sql = format!(
        "SELECT project_id, tree_hash, input_hash, check_name, exit_code,
                passed, output_tail, duration_ms, ran_at, target_results_json,
                job_id, cached, failure_kind, executor_id, executor_device_id,
                executor_connection_generation, executor_slot_id, executor_lease_epoch,
                executor_started_at_unix_ms, executor_finished_at_unix_ms,
                toolchain_fingerprint, infra_failure_streak,
                json_object('source',config_source,'commit',defined_by_commit_sha,'project',config_project_id,'store',config_store_sha), source_observation_id, source_observation_evicted
           FROM check_result_cache INDEXED BY {CHECK_RESULT_CACHE_KEY_INDEX}
          WHERE project_id = ?1 AND check_name = ?2 AND input_hash = ?3
            AND source_observation_id = ?4 AND {}
          ORDER BY ran_at DESC LIMIT 1",
        RowFamily::Verdict.predicate("row_family"),
    );
    let mut rows = conn
        .query(
            &sql,
            (
                project_id.to_string(),
                check_name.to_string(),
                input_hash.to_string(),
                observation_id.to_string(),
            ),
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(Some(row_to_check_result(&row)?)),
        None => Ok(None),
    }
}

impl CheckResultCacheEntry {
    pub fn standing_for_observation(
        project_id: &str,
        observation: crate::verdict::RecordedObservation<'_>,
    ) -> Self {
        Self {
            project_id: project_id.to_string(),
            tree_hash: observation.tree_hash.to_string(),
            input_hash: observation.input_hash.to_string(),
            check_name: observation.check_name.to_string(),
            exit_code: observation.exit_code,
            passed: observation.exit_code == 0 && observation.failure_kind.is_none(),
            output_tail: String::new(),
            duration_ms: 0,
            ran_at: 0,
            target_results_json: observation
                .verdict_result
                .and_then(|parsed| serde_json::to_string(parsed).ok()),
            job_id: None,
            cached: None,
            failure_kind: observation.failure_kind.map(str::to_string),
            infra_failure_streak: 0,
            executor_id: None,
            executor_device_id: None,
            executor_connection_generation: None,
            executor_cell_id: None,
            executor_lease_epoch: None,
            executor_started_at_unix_ms: None,
            executor_finished_at_unix_ms: None,
            toolchain_fingerprint: None,
            defined_by_commit_sha: None,
            governing_revision: None,
            source_observation_id: Some(observation.observation_id.to_string()),
            source_observation_evicted: false,
        }
    }
}

pub(super) fn revision_source(revision: &ConfigRevision) -> &'static str {
    match revision {
        ConfigRevision::InTreeCommit(_) => "in_tree",
        ConfigRevision::WorkspaceCommit { .. } => "workspace",
        ConfigRevision::InTreeCheckout => "checkout",
    }
}

pub(super) fn read_revision(
    row: &cairn_db::turso::Row,
    column: usize,
) -> DbResult<Option<ConfigRevision>> {
    let value: serde_json::Value = serde_json::from_str(&row.text(column)?)
        .map_err(|e| cairn_core_base::storage::DbError::internal(e.to_string()))?;
    ConfigRevision::from_storage(
        value["source"].as_str(),
        value["commit"].as_str(),
        value["project"].as_str(),
        value["store"].as_str(),
    )
    .map_err(cairn_core_base::storage::DbError::internal)
}

pub(super) fn row_to_check_result(
    row: &cairn_db::turso::Row,
) -> Result<CheckResultCacheEntry, cairn_core_base::storage::DbError> {
    Ok(CheckResultCacheEntry {
        project_id: row.text(0)?,
        tree_hash: row.text(1)?,
        input_hash: row.text(2)?,
        check_name: row.text(3)?,
        exit_code: row.i64(4)? as i32,
        passed: row.i64(5)? != 0,
        output_tail: row.text(6)?,
        duration_ms: row.i64(7)?,
        ran_at: row.i64(8)?,
        target_results_json: row.opt_text(9)?,
        job_id: row.opt_text(10)?,
        cached: row.opt_i64(11)?.map(|v| v != 0),
        failure_kind: row.opt_text(12)?,
        infra_failure_streak: row.opt_i64(21)?.unwrap_or(0),
        defined_by_commit_sha: read_revision(row, 22)?
            .and_then(|r| r.in_tree_commit().map(str::to_owned)),
        governing_revision: read_revision(row, 22)?,
        executor_id: row.opt_text(13)?,
        executor_device_id: row.opt_text(14)?,
        executor_connection_generation: row.opt_i64(15)?,
        executor_cell_id: row.opt_text(16)?,
        executor_lease_epoch: row.opt_i64(17)?,
        executor_started_at_unix_ms: row.opt_i64(18)?,
        executor_finished_at_unix_ms: row.opt_i64(19)?,
        toolchain_fingerprint: row.opt_text(20)?,
        source_observation_id: row.opt_text(23)?,
        source_observation_evicted: row.i64(24)? != 0,
    })
}

pub fn get_check_result(
    db: Arc<LocalDb>,
    project_id: &str,
    check_name: &str,
    input_hash: &str,
) -> Result<Option<CheckResultCacheEntry>, String> {
    let project_id = project_id.to_string();
    let check_name = check_name.to_string();
    let input_hash = input_hash.to_string();

    run_checkpoint_cache_db(async move {
        db.read(|conn| {
            let project_id = project_id.clone();
            let check_name = check_name.clone();
            let input_hash = input_hash.clone();
            Box::pin(async move {
                let sql = passing_row_sql();
                let mut rows = conn
                    .query(
                        &sql,
                        params![
                            project_id.as_str(),
                            check_name.as_str(),
                            input_hash.as_str()
                        ],
                    )
                    .await?;

                rows.next()
                    .await?
                    .map(|row| row_to_check_result(&row))
                    .transpose()
            })
        })
        .await
        .map_err(|e| format!("Failed to load check result cache row: {e}"))
    })
}

pub fn store_check_result(
    db: Arc<LocalDb>,
    mut result: CheckResultCacheWrite,
) -> Result<(), String> {
    result.target_results_json =
        crate::check_parsers::stored_result_json(result.target_results_json);
    let streak_op = result.infra_streak_op().as_param();
    let row_family = if result.is_infrastructure_failure() {
        RowFamily::InfraSuppression
    } else {
        RowFamily::Verdict
    };
    run_checkpoint_cache_db(async move {
        db.write(|conn| {
            let result = result.clone();
            Box::pin(async move {
                let ran_at = chrono::Utc::now().timestamp_millis();
                // WHY: verdicts share the head scope, so a `Hold` re-stamp must never move a row
                // between families.
                conn.execute(
                    &format!("
                    INSERT INTO check_result_cache (
                        project_id, tree_hash, input_hash, check_name, exit_code, passed,
                        output_tail, duration_ms, ran_at, target_results_json, job_id, cached,
                        failure_kind, executor_id, executor_device_id,
                        executor_connection_generation, executor_slot_id, executor_lease_epoch,
                        executor_started_at_unix_ms, executor_finished_at_unix_ms,
                        toolchain_fingerprint, defined_by_commit_sha, infra_failure_streak,
                        environment_fingerprint, verdict_platform, verdict_arch, verdict_environment_hash,
                        row_family, config_source
                    )
                    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13,
                            ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?23,
                            CASE WHEN ?22 IN (1, 2) THEN 1 ELSE 0 END, ?24, ?25, ?26, ?27, ?28, CASE WHEN ?23 IS NOT NULL THEN 'in_tree' END)
                    ON CONFLICT(project_id, check_name, input_hash, environment_fingerprint,
                                result_schema_version) DO UPDATE SET
                        tree_hash = excluded.tree_hash,
                        exit_code = excluded.exit_code,
                        passed = excluded.passed,
                        output_tail = excluded.output_tail,
                        duration_ms = excluded.duration_ms,
                        ran_at = CASE
                            WHEN excluded.cached = 1 THEN check_result_cache.ran_at
                            ELSE excluded.ran_at
                        END,
                        target_results_json = excluded.target_results_json,
                        job_id = excluded.job_id,
                        cached = excluded.cached,
                        source_observation_evicted = CASE
                            WHEN excluded.cached = 1 THEN check_result_cache.source_observation_evicted
                            ELSE 0
                        END,
                        failure_kind = excluded.failure_kind,
                        executor_id = excluded.executor_id,
                        executor_device_id = excluded.executor_device_id,
                        executor_connection_generation = excluded.executor_connection_generation,
                        executor_slot_id = excluded.executor_slot_id,
                        executor_lease_epoch = excluded.executor_lease_epoch,
                        executor_started_at_unix_ms = excluded.executor_started_at_unix_ms,
                        executor_finished_at_unix_ms = excluded.executor_finished_at_unix_ms,
                        toolchain_fingerprint = excluded.toolchain_fingerprint,
                        defined_by_commit_sha = excluded.defined_by_commit_sha,
                        config_source=excluded.config_source, config_project_id=NULL, config_store_sha=NULL,
                        infra_failure_streak = CASE
                            WHEN ?22 = 0 THEN 0
                            WHEN ?22 IN (1, 2) AND check_result_cache.infra_failure_streak < 1 THEN 1
                            WHEN ?22 = 2
                             AND (check_result_cache.job_id IS NOT excluded.job_id
                                  OR check_result_cache.tree_hash IS NOT excluded.tree_hash)
                             AND check_result_cache.infra_failure_streak < {OBSERVED_INFRA_FAILURE_BOUND}
                                THEN check_result_cache.infra_failure_streak + 1
                            ELSE check_result_cache.infra_failure_streak
                        END,
                        infra_escalated_at = CASE
                            WHEN ?22 = 0 THEN NULL
                            ELSE check_result_cache.infra_escalated_at
                        END,
                        verdict_platform = excluded.verdict_platform,
                        verdict_arch = excluded.verdict_arch,
                        verdict_environment_hash = excluded.verdict_environment_hash,
                        row_family = CASE
                            WHEN ?22 = -1 THEN check_result_cache.row_family
                            ELSE excluded.row_family
                        END
                    WHERE (check_result_cache.passed = 0 OR excluded.passed = 1)
                      AND (?22 <> -1 OR excluded.row_family = check_result_cache.row_family)
                    "),
                    params![
                        result.project_id.as_str(),
                        result.tree_hash.as_str(),
                        result.input_hash.as_str(),
                        result.check_name.as_str(),
                        result.exit_code as i64,
                        if result.passed { 1_i64 } else { 0_i64 },
                        result.output_tail.as_str(),
                        result.duration_ms,
                        ran_at,
                        result.target_results_json.as_deref(),
                        result.job_id.as_deref(),
                        result
                            .cached
                            .map(|cached| if cached { 1_i64 } else { 0_i64 }),
                        result.failure_kind.as_deref(),
                        result.executor_id.as_deref(),
                        result.executor_device_id.as_deref(),
                        result.executor_connection_generation,
                        result.executor_cell_id.as_deref(),
                        result.executor_lease_epoch,
                        result.executor_started_at_unix_ms,
                        result.executor_finished_at_unix_ms,
                        result.toolchain_fingerprint.as_deref(),
                        streak_op,
                        result.defined_by_commit_sha.as_deref(),
                        result.environment_fingerprint.as_str(),
                        result.verdict_platform.as_deref(), result.verdict_arch.as_deref(),
                        result.verdict_environment_hash.as_deref(),
                        row_family.as_str(),
                    ],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .map_err(|e| format!("Failed to store check result cache row: {e}"))
    })?;
    cairn_db::admission_hint::evidence_changed();
    Ok(())
}

#[cfg(any(test, feature = "test-utils"))]
pub fn list_check_results(
    db: Arc<LocalDb>,
    project_id: &str,
    tree_hash: &str,
) -> Result<Vec<CheckResultCacheEntry>, String> {
    let project_id = project_id.to_string();
    let tree_hash = tree_hash.to_string();
    run_checkpoint_cache_db(async move {
        db.read(|conn| {
            let project_id = project_id.clone();
            let tree_hash = tree_hash.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "
                        SELECT project_id, tree_hash, input_hash, check_name, exit_code,
                               passed, output_tail, duration_ms, ran_at, target_results_json,
                               job_id, cached, failure_kind, executor_id, executor_device_id,
                               executor_connection_generation, executor_slot_id, executor_lease_epoch,
                               executor_started_at_unix_ms, executor_finished_at_unix_ms,
                               toolchain_fingerprint, infra_failure_streak,
                               json_object('source',config_source,'commit',defined_by_commit_sha,'project',config_project_id,'store',config_store_sha), source_observation_id, source_observation_evicted
                        FROM check_result_cache
                        WHERE project_id = ?1 AND tree_hash = ?2
                        ORDER BY check_name ASC
                        ",
                        params![project_id.as_str(), tree_hash.as_str()],
                    )
                    .await?;
                let mut out = Vec::new();
                while let Some(row) = rows.next().await? {
                    out.push(row_to_check_result(&row)?);
                }
                Ok::<_, cairn_core_base::storage::DbError>(out)
            })
        })
        .await
        .map_err(|e| format!("Failed to list check result cache rows: {e}"))
    })
}

// WHY: a correlated NOT EXISTS form is quadratic here (108.7 s at 11k rows against ~80 ms windowed),
// and this runs on every source-touching commit's planning path.
pub fn list_latest_check_results_for_project(
    db: Arc<LocalDb>,
    project_id: &str,
) -> Result<Vec<CheckResultCacheEntry>, String> {
    let project_id = project_id.to_string();
    run_checkpoint_cache_db(async move {
        db.read(|conn| {
            let project_id = project_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "
                        SELECT c.project_id, c.tree_hash, c.input_hash, c.check_name, c.exit_code,
                               c.passed, c.output_tail, c.duration_ms, c.ran_at,
                               c.target_results_json, c.job_id, c.cached, c.failure_kind, c.executor_id,
                               c.executor_device_id, c.executor_connection_generation,
                               c.executor_slot_id, c.executor_lease_epoch,
                               c.executor_started_at_unix_ms, c.executor_finished_at_unix_ms,
                               c.toolchain_fingerprint, c.infra_failure_streak,
                               json_object('source',c.config_source,'commit',c.defined_by_commit_sha,'project',c.config_project_id,'store',c.config_store_sha), c.source_observation_id, c.source_observation_evicted
                        FROM (
                            SELECT r.*,
                                   ROW_NUMBER() OVER (
                                       PARTITION BY r.check_name
                                       ORDER BY r.ran_at DESC, r.tree_hash DESC
                                   ) AS recency_rank
                            FROM check_result_cache r
                            WHERE r.project_id = ?1
                        ) c
                        WHERE c.recency_rank = 1
                        ORDER BY c.check_name ASC
                        ",
                        params![project_id.as_str()],
                    )
                    .await?;
                let mut out = Vec::new();
                while let Some(row) = rows.next().await? {
                    out.push(row_to_check_result(&row)?);
                }
                Ok::<_, cairn_core_base::storage::DbError>(out)
            })
        })
        .await
        .map_err(|e| format!("Failed to list latest check result cache rows: {e}"))
    })
}

pub fn list_latest_passing_check_results_for_job(
    db: Arc<LocalDb>,
    job_id: &str,
) -> Result<Vec<CheckResultCacheEntry>, String> {
    let job_id = job_id.to_string();
    run_checkpoint_cache_db(async move {
        db.read(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "
                        SELECT c.project_id, c.tree_hash, c.input_hash, c.check_name, c.exit_code,
                               c.passed, c.output_tail, c.duration_ms, c.ran_at,
                               c.target_results_json, c.job_id, c.cached, c.failure_kind, c.executor_id,
                               c.executor_device_id, c.executor_connection_generation,
                               c.executor_slot_id, c.executor_lease_epoch,
                               c.executor_started_at_unix_ms, c.executor_finished_at_unix_ms,
                               c.toolchain_fingerprint, c.infra_failure_streak,
                               json_object('source',c.config_source,'commit',c.defined_by_commit_sha,'project',c.config_project_id,'store',c.config_store_sha), c.source_observation_id, c.source_observation_evicted
                        FROM (
                            SELECT r.*,
                                   ROW_NUMBER() OVER (
                                       PARTITION BY r.check_name
                                       ORDER BY r.ran_at DESC, r.tree_hash DESC, r.input_hash DESC
                                   ) AS recency_rank
                            FROM check_result_cache r
                            WHERE r.job_id = ?1 AND r.passed = 1
                        ) c
                        WHERE c.recency_rank = 1
                        ORDER BY c.check_name ASC
                        ",
                        params![job_id.as_str()],
                    )
                    .await?;
                let mut out = Vec::new();
                while let Some(row) = rows.next().await? {
                    out.push(row_to_check_result(&row)?);
                }
                Ok::<_, cairn_core_base::storage::DbError>(out)
            })
        })
        .await
        .map_err(|e| format!("Failed to list latest passing job check result cache rows: {e}"))
    })
}

pub fn list_check_results_for_executor_generation(
    db: Arc<LocalDb>,
    project_id: &str,
    executor_id: &str,
    generation: i64,
) -> Result<Vec<CheckResultCacheEntry>, String> {
    let project_id = project_id.to_string();
    let executor_id = executor_id.to_string();
    run_checkpoint_cache_db(async move {
        db.read(|conn| {
            let project_id = project_id.clone();
            let executor_id = executor_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT project_id, tree_hash, input_hash, check_name, exit_code,
                                passed, output_tail, duration_ms, ran_at, target_results_json,
                                job_id, cached, failure_kind, executor_id, executor_device_id,
                                executor_connection_generation, executor_slot_id, executor_lease_epoch,
                                executor_started_at_unix_ms, executor_finished_at_unix_ms,
                                toolchain_fingerprint, infra_failure_streak,
                                json_object('source',config_source,'commit',defined_by_commit_sha,'project',config_project_id,'store',config_store_sha), source_observation_id, source_observation_evicted
                         FROM check_result_cache
                         WHERE project_id = ?1 AND executor_id = ?2
                           AND executor_connection_generation = ?3
                         ORDER BY check_name, input_hash",
                        params![project_id.as_str(), executor_id.as_str(), generation],
                    )
                    .await?;
                let mut out = Vec::new();
                while let Some(row) = rows.next().await? {
                    out.push(row_to_check_result(&row)?);
                }
                Ok::<_, cairn_core_base::storage::DbError>(out)
            })
        })
        .await
        .map_err(|e| format!("Failed to list executor-attributed check results: {e}"))
    })
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckResultCacheEntry {
    pub project_id: String,
    pub tree_hash: String,
    pub input_hash: String,
    pub check_name: String,
    pub exit_code: i32,
    pub passed: bool,
    pub output_tail: String,
    pub duration_ms: i64,
    pub ran_at: i64,
    pub target_results_json: Option<String>,
    pub job_id: Option<String>,
    pub cached: Option<bool>,
    pub failure_kind: Option<String>,
    pub infra_failure_streak: i64,
    pub executor_id: Option<String>,
    pub executor_device_id: Option<String>,
    pub executor_connection_generation: Option<i64>,
    pub executor_cell_id: Option<String>,
    pub executor_lease_epoch: Option<i64>,
    pub executor_started_at_unix_ms: Option<i64>,
    pub executor_finished_at_unix_ms: Option<i64>,
    pub toolchain_fingerprint: Option<String>,
    pub defined_by_commit_sha: Option<String>,
    pub governing_revision: Option<ConfigRevision>,
    pub source_observation_id: Option<String>,
    pub source_observation_evicted: bool,
}

#[derive(Debug, Clone)]
pub struct CheckResultCacheWrite {
    pub project_id: String,
    pub tree_hash: String,
    pub input_hash: String,
    pub check_name: String,
    pub exit_code: i32,
    pub passed: bool,
    pub output_tail: String,
    pub duration_ms: i64,
    pub target_results_json: Option<String>,
    pub job_id: Option<String>,
    pub cached: Option<bool>,
    pub failure_kind: Option<String>,
    pub executor_id: Option<String>,
    pub executor_device_id: Option<String>,
    pub executor_connection_generation: Option<i64>,
    pub executor_cell_id: Option<String>,
    pub executor_lease_epoch: Option<i64>,
    pub executor_started_at_unix_ms: Option<i64>,
    pub executor_finished_at_unix_ms: Option<i64>,
    pub toolchain_fingerprint: Option<String>,
    pub defined_by_commit_sha: Option<String>,
    pub environment_fingerprint: String,
    pub verdict_platform: Option<String>,
    pub verdict_arch: Option<String>,
    pub verdict_environment_hash: Option<String>,
    pub transient_within_grace: bool,
}

pub fn run_checkpoint_cache_db<T>(
    future: impl std::future::Future<Output = Result<T, String>> + Send + 'static,
) -> Result<T, String>
where
    T: Send + 'static,
{
    cairn_core_base::storage::run_db_blocking(move || future)
}

pub fn missed_cache_checkpoints(
    items: &[cairn_common::executor_protocol::ProcessBatchItemOutcome],
) -> impl Iterator<Item = (&str, Option<i32>)> {
    items
        .iter()
        .filter(|item| item.unrecorded_cache_checkpoint.is_some())
        .map(|item| (item.header.as_str(), item.exit_code))
}
