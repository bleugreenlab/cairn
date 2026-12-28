use crate::check_parsers::{CheckPhases, ParsedCheckResult};
use crate::failure::CheckFailureKind;
use cairn_common::wire_vocabulary::{platforms_admit, PlatformSpec};
use cairn_config::project_settings::CheckCommand;
use cairn_config::project_source::ConfigRevision;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::storage::check_request_payloads;
use cairn_db::turso::{params, Value};
use std::collections::HashMap;
use std::sync::Arc;

// WHY: Turso keeps no table statistics, so lane lookups that do not name this index plan through a
// project_id-only index and walk the project's whole history (355 ms vs 2 ms).
pub const CHECK_RESULT_CACHE_KEY_INDEX: &str = "sqlite_autoindex_check_result_cache_1";

// WHY: Turso substitutes this partial index only when the WHERE clause restates `public_handle IS
// NOT NULL`; naming it without the clause is refused.
const CHECK_OBSERVATION_HANDLE_INDEX: &str = "idx_check_result_observations_public_handle";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RowFamily {
    Verdict,
    InfraSuppression,
}

impl RowFamily {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Verdict => "verdict",
            Self::InfraSuppression => "infra_suppression",
        }
    }

    fn predicate(self, column: &str) -> String {
        format!("{column} = '{}'", self.as_str())
    }
}

pub fn verdict_row_predicate(column: &str) -> String {
    RowFamily::Verdict.predicate(column)
}

pub async fn list_check_results_for_inputs_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_id: &str,
    checks: &std::collections::HashMap<String, cairn_config::project_settings::CheckCommand>,
    head: HeadVerdictKeys<'_>,
) -> DbResult<Vec<crate::verdict::LaneRow>> {
    let scope = infra_suppression_scope(head.job_id, head.commit_sha);
    let mut lanes: Vec<(&String, &String)> = head.input_hashes.iter().collect();
    lanes.sort();
    let sql = head_rows_sql();
    let mut out = Vec::new();
    for (check_name, _) in lanes {
        let platforms = checks
            .get(check_name)
            .map(crate::check_identity::verdict_platforms)
            .unwrap_or_default();
        let scope = OwnLaneScope {
            suppression: &scope,
            platforms: &platforms,
        };
        let mut rows = Vec::new();
        for input_hash in head.current_hashes(check_name) {
            rows.extend(
                own_lane_rows(conn, &sql, project_id, check_name, input_hash, head, scope).await?,
            );
        }
        let current = crate::verdict::select_lane_row(rows);
        let answered = current
            .as_ref()
            .is_some_and(|lane| crate::verdict::entry_existence(&lane.row).answers_the_lane());
        if answered
            || current.as_ref().is_some_and(|lane| {
                lane.row.failure_kind.as_deref()
                    == Some(crate::failure::CheckFailureKind::UnknownExecutorName.as_str())
            })
        {
            out.extend(current);
            continue;
        }
        let earlier = earlier_build_lane(conn, &sql, project_id, check_name, head, scope).await?;
        match (earlier, current) {
            (Some(mut earlier), current)
                if crate::verdict::entry_existence(&earlier.row).answers_the_lane() =>
            {
                earlier.newer_attempt = current
                    .map(|lane| lane.row)
                    .filter(|attempt| attempt.ran_at > earlier.row.ran_at);
                out.push(earlier);
            }
            (_, Some(current)) => out.push(current),
            (earlier, None) => out.extend(earlier),
        }
    }
    Ok(out)
}

#[derive(Clone, Copy)]
struct OwnLaneScope<'a> {
    suppression: &'a str,
    platforms: &'a [String],
}

impl OwnLaneScope<'_> {
    fn accepts_platform(self, platform: Option<&str>) -> bool {
        self.platforms.is_empty()
            || platform.is_none_or(|platform| {
                self.platforms
                    .iter()
                    .any(|trusted| trusted.eq_ignore_ascii_case(platform))
            })
    }
}

async fn own_lane_rows(
    conn: &cairn_core_base::storage::TrackedConnection,
    sql: &str,
    project_id: &str,
    check_name: &str,
    input_hash: &str,
    head: HeadVerdictKeys<'_>,
    scope: OwnLaneScope<'_>,
) -> DbResult<Vec<CheckResultCacheEntry>> {
    let mut rows = conn
        .query(
            sql,
            params![
                project_id,
                check_name,
                input_hash,
                head.tree_hash,
                scope.suppression
            ],
        )
        .await?;
    let mut lane = Vec::new();
    while let Some(row) = rows.next().await? {
        if !scope.accepts_platform(row.opt_text(25)?.as_deref()) {
            continue;
        }
        let entry = row_to_check_result(&row)?;
        let infrastructure = entry
            .failure_kind
            .as_deref()
            .and_then(crate::failure::CheckFailureKind::from_stored)
            .is_some_and(crate::failure::CheckFailureKind::is_infrastructure);
        if matches!(
            head.governing_revision,
            ConfigRevision::WorkspaceCommit { .. }
        ) && !infrastructure
            && entry.governing_revision.as_ref() != Some(head.governing_revision)
        {
            continue;
        }
        lane.push(entry);
    }
    drop(rows);
    let mut aliases = conn
        .query(
            &own_alias_rows_sql(),
            params![
                project_id,
                head.commit_sha,
                check_name,
                input_hash,
                head.tree_hash,
                crate::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64,
                revision_source(head.governing_revision),
                head.governing_revision
                    .workspace_commit()
                    .map(|(_, sha)| sha),
            ],
        )
        .await?;
    while let Some(row) = aliases.next().await? {
        if !scope.accepts_platform(row.opt_text(25)?.as_deref()) {
            continue;
        }
        let entry = row_to_check_result(&row)?;
        if !lane
            .iter()
            .any(|known| known.source_observation_id == entry.source_observation_id)
        {
            lane.push(entry);
        }
    }
    Ok(lane)
}

async fn earlier_build_lane(
    conn: &cairn_core_base::storage::TrackedConnection,
    sql: &str,
    project_id: &str,
    check_name: &str,
    head: HeadVerdictKeys<'_>,
    scope: OwnLaneScope<'_>,
) -> DbResult<Option<crate::verdict::LaneRow>> {
    use crate::verdict::{entry_existence, select_lane_row};
    let mut attempt = None;
    for (build, keyed) in head.earlier_build_hashes() {
        let mut rows = Vec::new();
        for input_hash in keyed
            .iter()
            .filter_map(|keys| keys.input_hashes.get(check_name))
        {
            rows.extend(
                own_lane_rows(conn, sql, project_id, check_name, input_hash, head, scope).await?,
            );
        }
        let Some(mut lane) = select_lane_row(rows) else {
            continue;
        };
        lane.earlier_build = Some(build.to_string());
        if entry_existence(&lane.row).answers_the_lane() {
            return Ok(Some(lane));
        }
        attempt.get_or_insert(lane);
    }
    Ok(attempt)
}

pub fn earlier_semantics_at_tree(
    db: Arc<LocalDb>,
    project_id: &str,
    tree_hash: &str,
    commit_sha: &str,
) -> Result<Vec<String>, String> {
    let (project_id, tree_hash, commit_sha) = (
        project_id.to_string(),
        tree_hash.to_string(),
        commit_sha.to_string(),
    );
    let judged = tree_hash.clone();
    let current = cairn_checkenv::check_semantics_identity().to_string();
    run_checkpoint_cache_db(async move {
        db.read(move |conn| {
            Box::pin(async move {
                let aliases = check_aliases_sql(
                    "project_id = ?1 AND commit_sha = ?3 AND tree_hash = ?2 AND disposition = 'fresh'",
                    "",
                );
                let mut rows = conn
                    .query(
                        &format!(
                            "SELECT DISTINCT source_observation_id
                               FROM check_result_cache INDEXED BY idx_check_result_cache_project_tree
                              WHERE project_id = ?1 AND tree_hash = ?2 AND {}
                                AND source_observation_id IS NOT NULL
                              UNION
                             SELECT source_observation_id FROM {aliases}",
                            RowFamily::Verdict.predicate("row_family"),
                        ),
                        params![project_id.as_str(), tree_hash.as_str(), commit_sha.as_str()],
                    )
                    .await?;
                let mut sources = Vec::new();
                while let Some(row) = rows.next().await? {
                    sources.push(row.text(0)?);
                }
                let mut builds: Vec<(String, i64)> = Vec::new();
                for source in sources {
                    let mut rows = conn
                        .query(
                            "SELECT COALESCE(check_semantics_id, runner_build_id), ran_at
                               FROM check_result_observations
                              WHERE id = ?1
                                AND COALESCE(check_semantics_id, runner_build_id) IS NOT NULL",
                            params![source.as_str()],
                        )
                        .await?;
                    let Some(row) = rows.next().await? else {
                        continue;
                    };
                    let (build, ran_at) = (row.text(0)?, row.i64(1)?);
                    if build == current {
                        continue;
                    }
                    match builds.iter_mut().find(|(known, _)| *known == build) {
                        Some((_, newest)) => *newest = (*newest).max(ran_at),
                        None => builds.push((build, ran_at)),
                    }
                }
                builds.sort_by(|left, right| right.1.cmp(&left.1).then(left.0.cmp(&right.0)));
                builds.truncate(EARLIER_SEMANTICS_LIMIT);
                Ok::<_, cairn_core_base::storage::DbError>(
                    builds.into_iter().map(|(build, _)| build).collect(),
                )
            })
        })
        .await
        .map_err(|error| format!("Failed to read the builds that judged {judged}: {error}"))
    })
}

pub const EARLIER_SEMANTICS_LIMIT: usize = 4;

fn numbered_placeholders(first: usize, n: usize) -> String {
    (0..n)
        .map(|index| format!("?{}", first + index))
        .collect::<Vec<_>>()
        .join(",")
}

fn passing_row_sql() -> String {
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

pub fn latest_lint_tree_findings(
    db: Arc<LocalDb>,
    project_id: &str,
    check_name: &str,
    parser: &str,
    input_hash: &str,
    verdict_platforms: &[String],
    workspace_provenance: bool,
) -> Result<Option<Vec<String>>, String> {
    if verdict_platforms.is_empty() {
        return Ok(None);
    }
    let (project_id, check_name, parser, input_hash, verdict_platforms) = (
        project_id.to_string(),
        check_name.to_string(),
        parser.to_string(),
        input_hash.to_string(),
        verdict_platforms.to_vec(),
    );
    run_checkpoint_cache_db(async move {
        db.read(move |conn| {
            Box::pin(async move {
                latest_lint_tree_findings_conn(
                    conn,
                    &project_id,
                    &check_name,
                    &parser,
                    &input_hash,
                    &verdict_platforms,
                    workspace_provenance,
                )
                .await
            })
        })
        .await
        .map_err(|e| format!("Failed to load recorded lint findings: {e}"))
    })
}

pub async fn latest_lint_tree_findings_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_id: &str,
    check_name: &str,
    parser: &str,
    input_hash: &str,
    verdict_platforms: &[String],
    workspace_provenance: bool,
) -> DbResult<Option<Vec<String>>> {
    use crate::check_parsers::ParsedCheckResult;
    if verdict_platforms.is_empty() {
        return Ok(None);
    }
    let mut values: Vec<Value> = vec![
        Value::Text(project_id.to_string()),
        Value::Text(check_name.to_string()),
        Value::Text(input_hash.to_string()),
    ];
    let (platform_predicate, platforms) =
        cairn_db::sql::verdict_platform_in("", verdict_platforms, 4);
    values.extend(platforms);
    let sql = format!(
        "SELECT target_results_json
           FROM check_result_cache INDEXED BY {CHECK_RESULT_CACHE_KEY_INDEX}
          WHERE project_id = ?1 AND check_name = ?2 AND input_hash = ?3
            AND {platform_predicate}
            AND {} AND failure_kind IS NULL AND target_results_json IS NOT NULL
            {}
          ORDER BY ran_at DESC",
        RowFamily::Verdict.predicate("row_family"),
        if workspace_provenance {
            "AND config_source = 'workspace' AND config_project_id = ?1"
        } else {
            ""
        },
    );
    let mut rows = conn.query(&sql, values).await?;
    while let Some(row) = rows.next().await? {
        let document = row.text(0)?;
        let Ok(parsed) = serde_json::from_str::<ParsedCheckResult>(&document) else {
            continue;
        };
        if matches!(parsed.selection.as_str(), "filtered" | "partial" | "empty") {
            continue;
        }
        if let Some(tree) = (parsed.parser == parser && parsed.complete)
            .then(|| parsed.lint_tree_findings())
            .flatten()
        {
            return Ok(Some(tree.to_vec()));
        }
    }
    Ok(None)
}

fn infra_rows_sql(scopes: usize) -> String {
    format!(
        "SELECT project_id, tree_hash, input_hash, check_name, exit_code,
                passed, output_tail, duration_ms, ran_at, target_results_json,
                job_id, cached, failure_kind, executor_id, executor_device_id,
                executor_connection_generation, executor_slot_id, executor_lease_epoch,
                executor_started_at_unix_ms, executor_finished_at_unix_ms,
                toolchain_fingerprint, infra_failure_streak, json_object('source',config_source,'commit',defined_by_commit_sha,'project',config_project_id,'store',config_store_sha),
                source_observation_id, source_observation_evicted, environment_fingerprint
           FROM check_result_cache INDEXED BY {CHECK_RESULT_CACHE_KEY_INDEX}
          WHERE project_id = ?1 AND check_name = ?2 AND input_hash = ?3
            AND {} AND environment_fingerprint IN ({})",
        RowFamily::InfraSuppression.predicate("row_family"),
        numbered_placeholders(4, scopes),
    )
}

fn claim_escalation_sql() -> String {
    format!(
        "UPDATE check_result_cache INDEXED BY {CHECK_RESULT_CACHE_KEY_INDEX}
            SET infra_escalated_at = ?5
          WHERE project_id = ?1 AND check_name = ?2 AND input_hash = ?3
            AND {} AND environment_fingerprint = ?6
            AND infra_failure_streak >= ?4
            AND infra_escalated_at IS NULL",
        RowFamily::InfraSuppression.predicate("row_family"),
    )
}

fn charge_streak_sql(scopes: usize) -> String {
    format!(
        "UPDATE check_result_cache INDEXED BY {CHECK_RESULT_CACHE_KEY_INDEX}
            SET infra_failure_streak = infra_failure_streak + 1
          WHERE project_id = ?1 AND check_name = ?2 AND input_hash = ?3
            AND {} AND environment_fingerprint IN ({})
            AND infra_failure_streak >= 1
            AND infra_failure_streak < ?4",
        RowFamily::InfraSuppression.predicate("row_family"),
        numbered_placeholders(5, scopes),
    )
}

fn reset_streak_sql(scopes: usize) -> String {
    format!(
        "UPDATE check_result_cache INDEXED BY {CHECK_RESULT_CACHE_KEY_INDEX}
            SET infra_failure_streak = 0, infra_escalated_at = NULL
          WHERE project_id = ?1 AND check_name = ?2 AND input_hash = ?3
            AND environment_fingerprint IN ({})
            AND {}",
        numbered_placeholders(4, scopes),
        RowFamily::InfraSuppression.predicate("row_family"),
    )
}

fn head_rows_sql() -> String {
    format!(
        "SELECT r.project_id, r.tree_hash, r.input_hash, r.check_name, r.exit_code,
                r.passed, r.output_tail, r.duration_ms, r.ran_at, r.target_results_json,
                r.job_id, r.cached, r.failure_kind, r.executor_id, r.executor_device_id,
                r.executor_connection_generation, r.executor_slot_id, r.executor_lease_epoch,
                r.executor_started_at_unix_ms, r.executor_finished_at_unix_ms,
                r.toolchain_fingerprint, r.infra_failure_streak, json_object('source',r.config_source,'commit',r.defined_by_commit_sha,'project',r.config_project_id,'store',r.config_store_sha), r.source_observation_id, r.source_observation_evicted,
                r.verdict_platform
           FROM check_result_cache r INDEXED BY {CHECK_RESULT_CACHE_KEY_INDEX}
          WHERE r.project_id = ?1 AND r.check_name = ?2 AND r.input_hash = ?3
            AND (({} AND r.tree_hash = ?4)
                 OR ({} AND r.environment_fingerprint = ?5))
          ORDER BY r.ran_at DESC, r.rowid DESC",
        RowFamily::Verdict.predicate("r.row_family"),
        RowFamily::InfraSuppression.predicate("r.row_family"),
    )
}

fn own_alias_rows_sql() -> String {
    let aliases = check_aliases_sql(
        "project_id = ?1 AND commit_sha = ?2 AND check_name = ?3
         AND input_hash = ?4 AND tree_hash = ?5 AND result_schema_version = ?6
         AND disposition = 'fresh'",
        "AND config_store_sha = ?8",
    );
    format!(
        "SELECT o.project_id, o.tree_hash, o.input_hash, o.check_name, o.exit_code,
                o.verdict = 'passed', o.output_tail, o.duration_ms, o.ran_at, o.verdict_result_json,
                o.job_id, 0, o.failure_kind, o.executor_id, o.executor_device_id,
                o.executor_connection_generation, o.executor_slot_id, o.executor_lease_epoch,
                o.executor_started_at_unix_ms, o.executor_finished_at_unix_ms,
                o.toolchain_fingerprint, NULL,
                json_object('source',o.config_source,'commit',o.defined_by_commit_sha,'project',o.config_project_id,'store',o.config_store_sha),
                o.id, 0, o.verdict_platform
           FROM {aliases} a
           JOIN check_result_observations o ON o.id = a.source_observation_id
          WHERE {}
          ORDER BY a.evaluated_at DESC, o.id",
        config_source_family_sql("?7", "a.config_source"),
    )
}

#[derive(Clone, Copy, Debug)]
pub struct HeadVerdictKeys<'a> {
    pub tree_hash: &'a str,
    pub input_hashes: &'a std::collections::HashMap<String, String>,
    pub job_id: &'a str,
    pub commit_sha: &'a str,
    pub base_commit: Option<&'a str>,
    pub base_lint: Option<&'a ReaderBaseKeys>,
    pub earlier_builds: &'a [BuildInputHashes],
    pub governing_revision: &'a ConfigRevision,
    pub expected_toolchain: &'a str,
}

impl<'a> HeadVerdictKeys<'a> {
    // WHY: Rows recorded before related lanes were keyed by their expanded command
    // carry the configured template's key. Those keys arrive as an extra entry under
    // the semantics that recorded them, which can be the current semantics.
    fn current_hashes(self, check_name: &str) -> Vec<&'a str> {
        self.input_hashes
            .get(check_name)
            .into_iter()
            .chain(
                self.earlier_builds
                    .iter()
                    .filter(|keys| keys.is_current())
                    .filter_map(|keys| keys.input_hashes.get(check_name)),
            )
            .map(String::as_str)
            .collect()
    }

    fn earlier_build_hashes(self) -> impl Iterator<Item = (&'a str, &'a [BuildInputHashes])> {
        self.earlier_builds
            .chunk_by(|left, right| left.build == right.build)
            .filter(|keyed| !keyed[0].is_current())
            .map(|keyed| (keyed[0].build.as_str(), keyed))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BuildInputHashes {
    pub build: String,
    pub input_hashes: std::collections::HashMap<String, String>,
}

impl BuildInputHashes {
    fn is_current(&self) -> bool {
        self.build == cairn_checkenv::check_semantics_identity()
    }
}

#[derive(Clone, Debug)]
pub struct OwnedHeadVerdictKeys {
    pub tree_hash: String,
    pub input_hashes: std::collections::HashMap<String, String>,
    pub job_id: String,
    pub commit_sha: String,
    pub base_commit: Option<String>,
    pub base_lint: Option<ReaderBaseKeys>,
    pub earlier_builds: Vec<BuildInputHashes>,
    pub governing_revision: ConfigRevision,
    pub expected_toolchain: String,
}

impl OwnedHeadVerdictKeys {
    pub fn keys(&self) -> HeadVerdictKeys<'_> {
        HeadVerdictKeys {
            tree_hash: &self.tree_hash,
            input_hashes: &self.input_hashes,
            job_id: &self.job_id,
            commit_sha: &self.commit_sha,
            base_commit: self.base_commit.as_deref(),
            base_lint: self.base_lint.as_ref(),
            earlier_builds: &self.earlier_builds,
            governing_revision: &self.governing_revision,
            expected_toolchain: &self.expected_toolchain,
        }
    }
}

impl From<HeadVerdictKeys<'_>> for OwnedHeadVerdictKeys {
    fn from(head: HeadVerdictKeys<'_>) -> Self {
        Self {
            tree_hash: head.tree_hash.to_string(),
            input_hashes: head.input_hashes.clone(),
            job_id: head.job_id.to_string(),
            commit_sha: head.commit_sha.to_string(),
            base_commit: head.base_commit.map(str::to_string),
            base_lint: head.base_lint.cloned(),
            earlier_builds: head.earlier_builds.to_vec(),
            governing_revision: head.governing_revision.clone(),
            expected_toolchain: head.expected_toolchain.to_string(),
        }
    }
}

fn revision_source(revision: &ConfigRevision) -> &'static str {
    match revision {
        ConfigRevision::InTreeCommit(_) => "in_tree",
        ConfigRevision::WorkspaceCommit { .. } => "workspace",
        ConfigRevision::InTreeCheckout => "checkout",
    }
}

fn read_revision(row: &cairn_db::turso::Row, column: usize) -> DbResult<Option<ConfigRevision>> {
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

fn row_to_check_result(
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

pub struct ReusableCheckLookup<'a> {
    pub project_id: &'a str,
    pub check_name: &'a str,
    pub input_hash: &'a str,
    pub verdict_platforms: &'a [String],
    pub executor_ids: Option<&'a [String]>,
    pub check_semantics_id: &'a str,
    pub verdict_environment_hash: &'a str,
    pub result_schema_version: i64,
    pub governing_revision: &'a ConfigRevision,
}

impl ReusableCheckLookup<'_> {
    fn is_answerable(&self) -> bool {
        !(self.verdict_platforms.is_empty()
            || self.executor_ids.is_some_and(<[String]>::is_empty)
            || self.check_semantics_id.is_empty()
            || self.verdict_environment_hash.is_empty()
            || self.result_schema_version <= 0)
    }
}

struct OwnedReusableCheckLookup {
    project_id: String,
    check_name: String,
    input_hash: String,
    verdict_platforms: Vec<String>,
    executor_ids: Option<Vec<String>>,
    check_semantics_id: String,
    verdict_environment_hash: String,
    result_schema_version: i64,
    governing_revision: ConfigRevision,
}

impl OwnedReusableCheckLookup {
    fn new(lookup: &ReusableCheckLookup<'_>) -> Self {
        Self {
            project_id: lookup.project_id.to_string(),
            check_name: lookup.check_name.to_string(),
            input_hash: lookup.input_hash.to_string(),
            verdict_platforms: lookup.verdict_platforms.to_vec(),
            executor_ids: lookup.executor_ids.map(<[String]>::to_vec),
            check_semantics_id: lookup.check_semantics_id.to_string(),
            verdict_environment_hash: lookup.verdict_environment_hash.to_string(),
            result_schema_version: lookup.result_schema_version,
            governing_revision: lookup.governing_revision.clone(),
        }
    }

    fn lookup(&self) -> ReusableCheckLookup<'_> {
        ReusableCheckLookup {
            project_id: &self.project_id,
            check_name: &self.check_name,
            input_hash: &self.input_hash,
            verdict_platforms: &self.verdict_platforms,
            executor_ids: self.executor_ids.as_deref(),
            check_semantics_id: &self.check_semantics_id,
            verdict_environment_hash: &self.verdict_environment_hash,
            result_schema_version: self.result_schema_version,
            governing_revision: &self.governing_revision,
        }
    }
}

pub fn get_reusable_check_result(
    db: Arc<LocalDb>,
    lookup: ReusableCheckLookup<'_>,
) -> Result<Option<ReusableCheckResult>, String> {
    if !lookup.is_answerable()
        || lookup
            .governing_revision
            .validate_for_project(lookup.project_id)
            .is_err()
    {
        return Ok(None);
    }
    let owned = OwnedReusableCheckLookup::new(&lookup);
    run_checkpoint_cache_db(async move {
        db.read(move |conn| {
            Box::pin(async move { get_reusable_check_result_conn(conn, owned.lookup()).await })
        })
        .await
        .map_err(|e| format!("Failed to load reusable check result: {e}"))
    })
}

pub fn get_exact_check_observation(
    db: Arc<LocalDb>,
    lookup: ReusableCheckLookup<'_>,
    commit: &str,
    tree_hash: &str,
) -> Result<Option<(bool, Option<String>)>, String> {
    if !lookup.is_answerable()
        || lookup
            .governing_revision
            .validate_for_project(lookup.project_id)
            .is_err()
    {
        return Ok(None);
    }
    let owned = OwnedReusableCheckLookup::new(&lookup);
    let (commit, tree_hash) = (commit.to_string(), tree_hash.to_string());
    run_checkpoint_cache_db(async move {
        db.read(move |conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT verdict, verdict_result_json, verdict_platform, executor_id,
                                json_object('source',config_source,'commit',defined_by_commit_sha,
                                            'project',config_project_id,'store',config_store_sha),
                                verdict_arch
                           FROM check_result_observations
                          WHERE project_id=?1 AND commit_sha=?2 AND check_name=?3
                            AND input_hash=?4 AND tree_hash=?5 AND result_schema_version=?6
                            AND check_semantics_id=?7 AND verdict_environment_hash=?8
                            AND complete=1 AND failure_kind IS NULL
                            AND (selection IS NULL OR selection NOT IN ('partial','filtered','empty','fast'))
                          ORDER BY ran_at DESC, rowid DESC",
                        params![
                            owned.project_id,
                            commit,
                            owned.check_name,
                            owned.input_hash,
                            tree_hash,
                            owned.result_schema_version,
                            owned.check_semantics_id,
                            owned.verdict_environment_hash
                        ],
                    )
                    .await?;
                while let Some(row) = rows.next().await? {
                    let arch = row.opt_text(5)?;
                    if !row.opt_text(2)?.is_some_and(|os| {
                        platforms_admit(&owned.verdict_platforms, &os, arch.as_deref())
                    })
                        || read_revision(&row, 4)?.as_ref() != Some(&owned.governing_revision)
                    {
                        continue;
                    }
                    if let Some(executors) = &owned.executor_ids {
                        if !row.opt_text(3)?.is_some_and(|id| executors.contains(&id)) {
                            continue;
                        }
                    }
                    return Ok(Some((row.text(0)? == "passed", row.opt_text(1)?)));
                }
                Ok(None)
            })
        })
        .await
        .map_err(|err| format!("Failed to load exact check observation: {err}"))
    })
}

fn reusable_check_result_sql(
    platforms: &[String],
    executors: Option<usize>,
    config_source: &str,
) -> String {
    let (platform_predicate, _) = cairn_db::sql::verdict_platform_in("o.", platforms, 7);
    let executor_predicate = match executors {
        Some(executors) => format!(
            "AND o.executor_id IN ({})",
            (0..executors)
                .map(|i| format!("?{}", i + 7 + platforms.len()))
                .collect::<Vec<_>>()
                .join(",")
        ),
        None => String::new(),
    };
    format!(
        "SELECT c.project_id,c.tree_hash,c.input_hash,c.check_name,c.exit_code,
                c.passed,c.output_tail,c.duration_ms,c.ran_at,c.target_results_json,
                c.job_id,c.cached,c.failure_kind,c.executor_id,c.executor_device_id,
                c.executor_connection_generation,c.executor_slot_id,c.executor_lease_epoch,
                c.executor_started_at_unix_ms,c.executor_finished_at_unix_ms,
                c.toolchain_fingerprint,c.infra_failure_streak,json_object('source',c.config_source,'commit',c.defined_by_commit_sha,'project',c.config_project_id,'store',c.config_store_sha),
                c.source_observation_id,c.source_observation_evicted,o.environment_fingerprint
           FROM check_result_cache c INDEXED BY {CHECK_RESULT_CACHE_KEY_INDEX}
           JOIN check_result_observations o ON o.id=c.source_observation_id
          WHERE c.project_id=?1 AND c.check_name=?2 AND c.input_hash=?3
            AND c.result_schema_version=?4 AND o.check_semantics_id=?5
            AND o.verdict_environment_hash=?6
            AND {platform_predicate}
            {executor_predicate}
            AND {} AND c.failure_kind IS NULL AND o.reusable=1
            AND o.complete=1 AND o.failure_kind IS NULL
            AND o.verdict IN ('passed','failed')
            AND ((o.config_source='in_tree' AND c.defined_by_commit_sha IS NOT NULL AND o.defined_by_commit_sha IS NOT NULL)
                 OR (o.config_source='workspace' AND c.config_source='workspace' AND o.config_project_id=c.project_id AND c.config_project_id=c.project_id))
            AND o.config_source = '{config_source}'
          ORDER BY o.ran_at DESC, o.rowid DESC LIMIT 1",
        RowFamily::Verdict.predicate("c.row_family"),
    )
}

pub async fn get_reusable_check_result_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    lookup: ReusableCheckLookup<'_>,
) -> DbResult<Option<ReusableCheckResult>> {
    if !lookup.is_answerable()
        || lookup
            .governing_revision
            .validate_for_project(lookup.project_id)
            .is_err()
    {
        return Ok(None);
    }
    let sql = reusable_check_result_sql(
        lookup.verdict_platforms,
        lookup.executor_ids.map(<[String]>::len),
        revision_source(lookup.governing_revision),
    );
    let mut values: Vec<Value> = vec![
        Value::Text(lookup.project_id.to_string()),
        Value::Text(lookup.check_name.to_string()),
        Value::Text(lookup.input_hash.to_string()),
        Value::Integer(lookup.result_schema_version),
        Value::Text(lookup.check_semantics_id.to_string()),
        Value::Text(lookup.verdict_environment_hash.to_string()),
    ];
    values.extend(
        lookup
            .verdict_platforms
            .iter()
            .map(|platform| Value::Text(platform.clone())),
    );
    values.extend(
        lookup
            .executor_ids
            .into_iter()
            .flatten()
            .map(|executor| Value::Text(executor.clone())),
    );
    let mut rows = conn.query(&sql, values).await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    Ok(Some(ReusableCheckResult {
        entry: row_to_check_result(&row)?,
        source_observation_id: row.text(23)?,
        environment_fingerprint: row.text(25)?,
    }))
}

pub const OBSERVED_INFRA_FAILURE_BOUND: i64 = 3;

pub fn infra_suppression_scope(job_id: &str, commit_sha: &str) -> String {
    format!("infra:{}:{job_id}:{commit_sha}", job_id.len())
}

pub fn infra_platform_head_scope(job_id: &str, commit_sha: &str, os: &str) -> String {
    format!("infra:platform:{os}:{}:{job_id}:{commit_sha}", job_id.len())
}

pub fn infra_env_scope(digest: &str) -> String {
    format!("infra:env:{digest}")
}

pub fn infra_fleet_scope(digest: &str) -> String {
    format!("{INFRA_FLEET_SCOPE_PREFIX}{digest}")
}

pub const INFRA_FLEET_SCOPE_PREFIX: &str = "infra:fleet:";

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, Copy)]
pub enum InfraRepairDomain {
    Head,
    HeadOnPlatform,
    Environment,
    Lane,
    Fleet,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct InfraScopes {
    pub head: String,
    pub fleet: Option<String>,
    pub environments: Vec<(String, String)>,
    pub platform_heads: Vec<(String, String)>,
    pub fleet_blind: Vec<String>,
    pub lane_breaker: bool,
}

impl InfraScopes {
    pub fn head_only(job_id: &str, commit_sha: &str) -> Self {
        Self {
            head: infra_suppression_scope(job_id, commit_sha),
            fleet: None,
            environments: Vec::new(),
            platform_heads: Vec::new(),
            fleet_blind: Vec::new(),
            lane_breaker: false,
        }
    }

    pub fn placement_facts(&self) -> String {
        crate::lane_breaker::placement_facts(
            self.fleet.as_deref(),
            &self
                .environments
                .iter()
                .map(|(_, scope)| scope.as_str())
                .collect::<Vec<_>>(),
        )
    }

    pub fn platform_heads_for(
        job_id: &str,
        commit_sha: &str,
        verdict_platforms: &[String],
    ) -> Vec<(String, String)> {
        let mut platforms: Vec<String> = verdict_platforms
            .iter()
            .map(|platform| platform.to_ascii_lowercase())
            .collect();
        platforms.sort();
        platforms.dedup();
        platforms
            .into_iter()
            .map(|os| {
                let scope = infra_platform_head_scope(job_id, commit_sha, &os);
                (os, scope)
            })
            .collect()
    }

    fn platform_head(&self, platform: Option<&str>) -> Option<String> {
        let platform = PlatformSpec::of(platform?);
        self.platform_heads
            .iter()
            .find(|(counted, _)| PlatformSpec::of(counted).covers(platform))
            .map(|(_, scope)| scope.clone())
    }

    pub fn all(&self) -> Vec<&str> {
        let mut scopes = vec![self.head.as_str()];
        if let Some(fleet) = self.fleet.as_deref() {
            scopes.push(fleet);
        }
        scopes.extend(self.environments.iter().map(|(_, scope)| scope.as_str()));
        scopes.extend(self.platform_heads.iter().map(|(_, scope)| scope.as_str()));
        scopes
    }

    pub fn verdict_scopes(&self, executor_id: Option<&str>, platform: Option<&str>) -> Vec<String> {
        let mut scopes = vec![self.head.clone()];
        if let Some(scope) = self.platform_head(platform) {
            scopes.push(scope);
        }
        if let Some(fleet) = self.fleet.clone() {
            scopes.push(fleet);
        }
        if let Some(scope) = executor_id.and_then(|id| {
            self.environments
                .iter()
                .find(|(executor, _)| executor == id)
                .map(|(_, scope)| scope.clone())
        }) {
            scopes.push(scope);
        }
        scopes
    }

    pub fn scope_for(
        &self,
        domain: InfraRepairDomain,
        executor_id: Option<&str>,
        platform: Option<&str>,
    ) -> String {
        match domain {
            InfraRepairDomain::Head | InfraRepairDomain::Lane => self.head.clone(),
            InfraRepairDomain::HeadOnPlatform => self
                .platform_head(platform)
                .unwrap_or_else(|| self.head.clone()),
            InfraRepairDomain::Fleet => self.fleet.clone().unwrap_or_else(|| self.head.clone()),
            InfraRepairDomain::Environment => executor_id
                .and_then(|id| {
                    self.environments
                        .iter()
                        .find(|(executor, _)| executor == id)
                        .map(|(_, scope)| scope.clone())
                })
                .unwrap_or_else(|| self.head.clone()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InfraStreakOp {
    OpenStreak,
    ChargeArm,
    Reset,
    Hold,
}

impl InfraStreakOp {
    fn as_param(self) -> i64 {
        match self {
            InfraStreakOp::ChargeArm => 2,
            InfraStreakOp::OpenStreak => 1,
            InfraStreakOp::Reset => 0,
            InfraStreakOp::Hold => -1,
        }
    }
}

impl CheckResultCacheWrite {
    pub fn is_infrastructure_failure(&self) -> bool {
        !self.passed
            && self
                .failure_kind
                .as_deref()
                .and_then(crate::failure::CheckFailureKind::from_stored)
                .is_some_and(crate::failure::CheckFailureKind::is_infrastructure)
    }

    pub fn infra_streak_op(&self) -> InfraStreakOp {
        if self.cached == Some(true) {
            return InfraStreakOp::Hold;
        }
        if self
            .failure_kind
            .as_deref()
            .and_then(crate::failure::CheckFailureKind::from_stored)
            .is_some_and(crate::failure::CheckFailureKind::attempted_nothing)
        {
            return InfraStreakOp::Hold;
        }
        if self.is_infrastructure_failure() {
            if self.transient_within_grace {
                return InfraStreakOp::Hold;
            }
            if self
                .environment_fingerprint
                .starts_with(INFRA_FLEET_SCOPE_PREFIX)
            {
                return InfraStreakOp::ChargeArm;
            }
            InfraStreakOp::OpenStreak
        } else {
            InfraStreakOp::Reset
        }
    }
}

async fn read_infra_scope_rows(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_id: &str,
    check_name: &str,
    input_hash: &str,
    scopes: &[&str],
) -> Result<Vec<(String, CheckResultCacheEntry)>, cairn_core_base::storage::DbError> {
    if scopes.is_empty() {
        return Ok(Vec::new());
    }
    let sql = infra_rows_sql(scopes.len());
    let mut values: Vec<cairn_db::turso::Value> = vec![
        project_id.to_string().into(),
        check_name.to_string().into(),
        input_hash.to_string().into(),
    ];
    values.extend(scopes.iter().map(|scope| (*scope).to_string().into()));
    let mut rows = conn.query(&sql, values).await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        out.push((row.text(25)?, row_to_check_result(&row)?));
    }
    Ok(out)
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SuppressedScope {
    pub scope: String,
    pub executor_id: Option<String>,
    pub platform: Option<String>,
    pub entry: CheckResultCacheEntry,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SuppressedCheck {
    pub domain: InfraRepairDomain,
    pub scopes: Vec<SuppressedScope>,
    pub fleet_blind: Vec<String>,
}

impl SuppressedCheck {
    pub fn evidence(&self) -> &CheckResultCacheEntry {
        &self
            .scopes
            .first()
            .expect("a suppression is always some scope's row")
            .entry
    }

    pub fn streak(&self) -> i64 {
        self.evidence().infra_failure_streak
    }

    pub fn lane_signature(&self) -> Option<&str> {
        (self.domain == InfraRepairDomain::Lane)
            .then(|| {
                self.scopes.first().and_then(|scope| {
                    scope
                        .scope
                        .strip_prefix(crate::lane_breaker::LANE_SCOPE_PREFIX)
                })
            })
            .flatten()
    }
}

async fn bounding_suppression(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_id: &str,
    check_name: &str,
    input_hash: &str,
    scopes: &InfraScopes,
    rows: &[(String, CheckResultCacheEntry)],
) -> Result<Option<SuppressedCheck>, cairn_core_base::storage::DbError> {
    if let Some(suppressed) = bounding_domain(scopes, rows) {
        return Ok(Some(suppressed));
    }
    if !scopes.lane_breaker {
        return Ok(None);
    }
    crate::lane_breaker::lane_trip_conn(
        conn,
        project_id,
        check_name,
        input_hash,
        Some(&scopes.placement_facts()),
    )
    .await
}

fn bounding_domain(
    scopes: &InfraScopes,
    rows: &[(String, CheckResultCacheEntry)],
) -> Option<SuppressedCheck> {
    let at_bound = |scope: &str| {
        rows.iter().find(|(candidate, entry)| {
            candidate == scope && entry.infra_failure_streak >= OBSERVED_INFRA_FAILURE_BOUND
        })
    };
    let single = |domain, scope: &str, entry: &CheckResultCacheEntry| SuppressedCheck {
        domain,
        scopes: vec![SuppressedScope {
            scope: scope.to_string(),
            executor_id: None,
            platform: None,
            entry: entry.clone(),
        }],
        fleet_blind: Vec::new(),
    };
    if let Some((scope, entry)) = at_bound(&scopes.head) {
        return Some(single(InfraRepairDomain::Head, scope, entry));
    }
    if let Some((scope, entry)) = scopes.fleet.as_deref().and_then(at_bound) {
        return Some(SuppressedCheck {
            fleet_blind: scopes.fleet_blind.clone(),
            ..single(InfraRepairDomain::Fleet, scope, entry)
        });
    }
    if !scopes.platform_heads.is_empty() {
        let per_platform: Vec<SuppressedScope> = scopes
            .platform_heads
            .iter()
            .filter_map(|(os, scope)| {
                at_bound(scope).map(|(_, entry)| SuppressedScope {
                    scope: scope.clone(),
                    executor_id: None,
                    platform: Some(os.clone()),
                    entry: entry.clone(),
                })
            })
            .collect();
        if per_platform.len() == scopes.platform_heads.len() {
            return Some(SuppressedCheck {
                domain: InfraRepairDomain::HeadOnPlatform,
                scopes: per_platform,
                fleet_blind: Vec::new(),
            });
        }
    }
    if scopes.environments.is_empty() {
        return None;
    }
    let per_machine: Vec<SuppressedScope> = scopes
        .environments
        .iter()
        .filter_map(|(executor_id, scope)| {
            at_bound(scope).map(|(_, entry)| SuppressedScope {
                scope: scope.clone(),
                executor_id: Some(executor_id.clone()),
                platform: None,
                entry: entry.clone(),
            })
        })
        .collect();
    (per_machine.len() == scopes.environments.len()).then_some(SuppressedCheck {
        domain: InfraRepairDomain::Environment,
        scopes: per_machine,
        fleet_blind: Vec::new(),
    })
}

fn avoided_environments(
    scopes: &InfraScopes,
    rows: &[(String, CheckResultCacheEntry)],
) -> Vec<String> {
    scopes
        .environments
        .iter()
        .filter(|(_, scope)| {
            rows.iter().any(|(candidate, entry)| {
                candidate == scope && entry.infra_failure_streak >= OBSERVED_INFRA_FAILURE_BOUND
            })
        })
        .map(|(executor_id, _)| executor_id.clone())
        .collect()
}

fn avoided_platforms(
    scopes: &InfraScopes,
    rows: &[(String, CheckResultCacheEntry)],
) -> Vec<String> {
    scopes
        .platform_heads
        .iter()
        .filter(|(_, scope)| {
            rows.iter().any(|(candidate, entry)| {
                candidate == scope && entry.infra_failure_streak >= OBSERVED_INFRA_FAILURE_BOUND
            })
        })
        .map(|(os, _)| os.clone())
        .collect()
}

pub fn get_suppressed_check_result(
    db: Arc<LocalDb>,
    project_id: &str,
    check_name: &str,
    input_hash: &str,
    scopes: &InfraScopes,
) -> Result<Option<SuppressedCheck>, String> {
    let project_id = project_id.to_string();
    let check_name = check_name.to_string();
    let input_hash = input_hash.to_string();
    let scopes = scopes.clone();

    run_checkpoint_cache_db(async move {
        db.read(|conn| {
            let project_id = project_id.clone();
            let check_name = check_name.clone();
            let input_hash = input_hash.clone();
            let scopes = scopes.clone();
            Box::pin(async move {
                let rows = read_infra_scope_rows(
                    conn,
                    &project_id,
                    &check_name,
                    &input_hash,
                    &scopes.all(),
                )
                .await?;
                bounding_suppression(conn, &project_id, &check_name, &input_hash, &scopes, &rows)
                    .await
            })
        })
        .await
        .map_err(|e| format!("Failed to read check suppression state: {e}"))
    })
}

pub fn claim_infra_escalation(
    db: Arc<LocalDb>,
    project_id: &str,
    check_name: &str,
    input_hash: &str,
    scope: &str,
) -> Result<bool, String> {
    let project_id = project_id.to_string();
    let check_name = check_name.to_string();
    let input_hash = input_hash.to_string();
    let scope = scope.to_string();

    run_checkpoint_cache_db(async move {
        db.write(|conn| {
            let project_id = project_id.clone();
            let check_name = check_name.clone();
            let input_hash = input_hash.clone();
            let scope = scope.clone();
            Box::pin(async move {
                let sql = claim_escalation_sql();
                let changed = conn
                    .execute(
                        &sql,
                        params![
                            project_id.as_str(),
                            check_name.as_str(),
                            input_hash.as_str(),
                            OBSERVED_INFRA_FAILURE_BOUND,
                            chrono::Utc::now().timestamp(),
                            scope.as_str()
                        ],
                    )
                    .await?;
                Ok(changed > 0)
            })
        })
        .await
        .map_err(|e| format!("Failed to claim check infrastructure escalation: {e}"))
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckExecutionClaim {
    Clear {
        avoid: Vec<String>,
        avoid_platforms: Vec<String>,
    },
    Suppressed(Box<SuppressedCheck>),
}

pub fn claim_check_execution(
    db: Arc<LocalDb>,
    project_id: &str,
    check_name: &str,
    input_hash: &str,
    scopes: &InfraScopes,
) -> Result<CheckExecutionClaim, String> {
    let project_id = project_id.to_string();
    let check_name = check_name.to_string();
    let input_hash = input_hash.to_string();
    let scopes = scopes.clone();

    run_checkpoint_cache_db(async move {
        db.write(|conn| {
            let project_id = project_id.clone();
            let check_name = check_name.clone();
            let input_hash = input_hash.clone();
            let scopes = scopes.clone();
            Box::pin(async move {
                let rows = read_infra_scope_rows(
                    conn,
                    &project_id,
                    &check_name,
                    &input_hash,
                    &scopes.all(),
                )
                .await?;
                if let Some(suppressed) = bounding_suppression(
                    conn,
                    &project_id,
                    &check_name,
                    &input_hash,
                    &scopes,
                    &rows,
                )
                .await?
                {
                    return Ok(CheckExecutionClaim::Suppressed(Box::new(suppressed)));
                }
                let avoid = avoided_environments(&scopes, &rows);
                let avoid_platforms = avoided_platforms(&scopes, &rows);
                let chargeable: Vec<String> = scopes
                    .all()
                    .into_iter()
                    .filter(|scope| Some(*scope) != scopes.fleet.as_deref())
                    .filter(|scope| {
                        !scopes.environments.iter().any(|(executor_id, candidate)| {
                            candidate == scope && avoid.contains(executor_id)
                        }) && !scopes.platform_heads.iter().any(|(os, candidate)| {
                            candidate == scope && avoid_platforms.contains(os)
                        })
                    })
                    .map(str::to_string)
                    .collect();
                if !chargeable.is_empty() {
                    let update_sql = charge_streak_sql(chargeable.len());
                    let mut values: Vec<cairn_db::turso::Value> = vec![
                        project_id.clone().into(),
                        check_name.clone().into(),
                        input_hash.clone().into(),
                        OBSERVED_INFRA_FAILURE_BOUND.into(),
                    ];
                    values.extend(chargeable.into_iter().map(Into::into));
                    conn.execute(&update_sql, values).await?;
                }
                Ok(CheckExecutionClaim::Clear {
                    avoid,
                    avoid_platforms,
                })
            })
        })
        .await
        .map_err(|e| format!("Failed to claim check execution: {e}"))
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
pub struct ReusableCheckResult {
    pub entry: CheckResultCacheEntry,
    pub source_observation_id: String,
    pub environment_fingerprint: String,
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckTestResultRow {
    pub test_id: String,
    pub status: String,
    pub duration_ms: Option<i64>,
    pub attempt_count: Option<i64>,
    pub failure_excerpt: Option<String>,
    pub skip_reason: Option<String>,
    pub declaration_source: Option<String>,
    pub flaky: bool,
    pub started_offset_ms: Option<i64>,
    pub duration_approximate: bool,
}

impl CheckTestResultRow {
    pub fn is_plain_pass(&self) -> bool {
        cairn_db::storage::check_passes::is_plain_pass(
            &self.status,
            self.attempt_count,
            self.flaky,
            self.failure_excerpt.as_deref(),
            self.skip_reason.as_deref(),
            self.declaration_source.as_deref(),
        )
    }

    pub fn plain_pass(test_id: String, duration_ms: Option<i64>) -> Self {
        Self {
            test_id,
            status: "passed".to_string(),
            duration_approximate: duration_ms.is_some(),
            duration_ms,
            attempt_count: None,
            failure_excerpt: None,
            skip_reason: None,
            declaration_source: None,
            flaky: false,
            started_offset_ms: None,
        }
    }

    fn as_stored(&self) -> Self {
        use cairn_db::storage::check_passes::{bucket_duration_ms, duration_bucket};
        if self.is_plain_pass() {
            Self::plain_pass(
                self.test_id.clone(),
                bucket_duration_ms(duration_bucket(self.duration_ms)),
            )
        } else {
            self.clone()
        }
    }
}

impl From<&crate::check_parsers::CheckTestResult> for CheckTestResultRow {
    fn from(test: &crate::check_parsers::CheckTestResult) -> Self {
        Self {
            test_id: test.id.clone(),
            status: test.status.clone(),
            duration_ms: test.duration_ms.map(|value| value as i64),
            attempt_count: Some(test.attempts as i64),
            failure_excerpt: test.failure_message.clone(),
            skip_reason: test.skip_reason.clone(),
            declaration_source: test.skip_declaration_source.clone(),
            flaky: test.flaky,
            started_offset_ms: test
                .started_offset_ms
                .and_then(|offset| i64::try_from(offset).ok()),
            duration_approximate: false,
        }
    }
}

#[allow(dead_code)]
#[derive(Debug, Clone)]
pub struct SealedCheckCoordinate {
    evaluated_commit: String,
    governing_revision: ConfigRevision,
    tree_hash: String,
    input_hash: String,
}

impl SealedCheckCoordinate {
    pub fn new(
        evaluated_commit: impl Into<String>,
        governing_revision: ConfigRevision,
        tree_hash: impl Into<String>,
        input_hash: impl Into<String>,
    ) -> Self {
        Self {
            evaluated_commit: evaluated_commit.into(),
            governing_revision,
            tree_hash: tree_hash.into(),
            input_hash: input_hash.into(),
        }
    }

    fn matches(&self, observation: &FreshCheckObservationWrite) -> bool {
        self.evaluated_commit == observation.commit_sha
            && self.governing_revision == observation.governing_revision
            && self.tree_hash == observation.tree_hash
            && self.input_hash == observation.input_hash
    }

    pub fn evaluated_commit(&self) -> &str {
        &self.evaluated_commit
    }
    pub fn governing_revision(&self) -> &ConfigRevision {
        &self.governing_revision
    }
    pub fn tree_hash(&self) -> &str {
        &self.tree_hash
    }
    pub fn input_hash(&self) -> &str {
        &self.input_hash
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckAuditFindingRow {
    pub finding_id: String,
    pub status: String,
    pub rule: String,
    pub table_name: String,
    pub file: String,
    pub statement: String,
    pub issue: Option<String>,
    pub known_shape: Option<String>,
    pub excerpt: Option<String>,
}

#[allow(dead_code)]
#[derive(Debug, Clone)]
pub struct FreshCheckObservationWrite {
    pub manual_handle: Option<String>,
    pub publication_id: Option<String>,
    pub sealed_coordinate: SealedCheckCoordinate,
    pub id: String,
    pub public_handle: String,
    pub project_id: String,
    pub commit_sha: String,
    pub governing_revision: ConfigRevision,
    pub tree_hash: String,
    pub check_name: String,
    pub input_hash: String,
    pub environment_fingerprint: String,
    pub verdict_platform: Option<String>,
    pub verdict_arch: Option<String>,
    pub verdict_environment_hash: Option<String>,
    pub exit_code: i32,
    pub verdict: String,
    pub failure_kind: Option<String>,
    pub complete: bool,
    pub reusable: bool,
    pub non_reusable_reason: Option<String>,
    pub parser_version: i64,
    pub result_schema_version: i64,
    pub ran_at: i64,
    pub duration_ms: i64,
    pub job_id: Option<String>,
    pub run_id: Option<String>,
    pub cadence: String,
    pub executor_id: Option<String>,
    pub executor_device_id: Option<String>,
    pub executor_connection_generation: Option<i64>,
    pub executor_cell_id: Option<String>,
    pub executor_lease_epoch: Option<i64>,
    pub executor_started_at_unix_ms: Option<i64>,
    pub executor_finished_at_unix_ms: Option<i64>,
    pub runner_build_id: Option<String>,
    pub check_semantics_id: Option<String>,
    pub toolchain_fingerprint: Option<String>,
    pub output_tail: String,
    pub target_results_json: Option<String>,
    pub selection: Option<String>,
    pub deferred_count: i64,
    pub plan_audit_state: Option<String>,
    pub plan_audit_note: Option<String>,
    pub audit_findings: Vec<CheckAuditFindingRow>,
    pub phases: Option<CheckPhases>,
    pub execution_warmth: Option<String>,
    pub cell_origin: Option<ObservedCellOrigin>,
    pub build_jobs: Option<cairn_common::executor_protocol::BuildJobs>,
    pub tests: Vec<CheckTestResultRow>,
    pub infra_reset_scopes: Vec<String>,
    pub failure_signature: Option<String>,
    pub compile_diagnostic_json: Option<String>,
    pub placement_facts: Option<String>,
    pub substrate_shape: Option<String>,
    pub nested_sandbox_lane: Option<String>,
    pub executor_protocol_version: Option<i64>,
}

impl FreshCheckObservationWrite {
    fn stored_rows(&self) -> Vec<&CheckTestResultRow> {
        let mut held = std::collections::HashSet::new();
        self.tests
            .iter()
            .filter(|test| held.insert((test.status == "deferred", test.test_id.as_str())))
            .collect()
    }

    fn stored_counts(&self) -> ObservationTestCounts {
        let mut counts = ObservationTestCounts::default();
        for test in self.stored_rows() {
            match test.status.as_str() {
                "passed" => counts.passed += 1,
                "failed" => counts.failed += 1,
                "skipped" => {
                    counts.skipped += 1;
                    counts.self_skipped += usize::from(test.skip_reason.is_some());
                }
                "deferred" => counts.deferred += 1,
                _ => {}
            }
        }
        counts
    }

    fn claiming_only_what_its_rows_carry(mut self, compact: Option<&str>) -> Self {
        use crate::check_evidence::{reconcile_evidence, EvidenceInputs};
        if !(self.complete || self.reusable) {
            return self;
        }
        let parsed = compact.and_then(|json| serde_json::from_str(json).ok());
        let stored = self.stored_counts();
        let evidence = reconcile_evidence(EvidenceInputs {
            parsed: parsed.as_ref(),
            failure_kind: self.failure_kind.as_deref(),
            expects_enumeration: None,
            persisted: Some(&stored),
            reused_from: None,
            retained_tally_mismatch: None,
        });
        if evidence.class.revokes_authority() {
            if self.reusable || self.non_reusable_reason.is_none() {
                let gap = evidence
                    .findings
                    .first()
                    .map(|finding| format!(": {finding}"))
                    .unwrap_or_default();
                self.non_reusable_reason =
                    Some(format!("evidence is {}{gap}", evidence.class.label()));
            }
            self.complete = false;
            self.reusable = false;
        }
        self
    }
}

#[derive(Debug, Clone)]
pub struct CachedCheckObservationWrite {
    pub manual_handle: Option<String>,
    pub project_id: String,
    pub commit_sha: String,
    pub governing_revision: ConfigRevision,
    pub tree_hash: String,
    pub check_name: String,
    pub input_hash: String,
    pub environment_fingerprint: String,
    pub result_schema_version: i64,
    pub source_observation_id: String,
    pub evaluated_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckResultObservationProjection {
    pub disposition: String,
    pub defined_by_commit_sha: Option<String>,
    pub source_defined_by_commit_sha: Option<String>,
    pub governing_revision: Option<ConfigRevision>,
    pub source_governing_revision: Option<ConfigRevision>,
    pub evaluated_tree_hash: String,
    pub evaluated_input_hash: String,
    pub evaluated_at: i64,
    pub observation_id: String,
    pub project_id: String,
    pub source_commit_sha: String,
    pub source_tree_hash: String,
    pub check_name: String,
    pub source_input_hash: String,
    pub environment_fingerprint: String,
    pub exit_code: i32,
    pub verdict: String,
    pub failure_kind: Option<String>,
    pub complete: bool,
    pub reusable: bool,
    pub non_reusable_reason: Option<String>,
    pub parser_version: i64,
    pub result_schema_version: i64,
    pub ran_at: i64,
    pub duration_ms: i64,
    pub job_id: Option<String>,
    pub run_id: Option<String>,
    pub cadence: String,
    pub executor_id: Option<String>,
    pub executor_device_id: Option<String>,
    pub executor_connection_generation: Option<i64>,
    pub executor_cell_id: Option<String>,
    pub executor_lease_epoch: Option<i64>,
    pub executor_started_at_unix_ms: Option<i64>,
    pub executor_finished_at_unix_ms: Option<i64>,
    pub runner_build_id: Option<String>,
    pub toolchain_fingerprint: Option<String>,
    pub verdict_platform: Option<String>,
    pub verdict_arch: Option<String>,
    pub output_tail: String,
    pub selection: Option<String>,
    pub deferred_count: i64,
    pub phases: Option<CheckPhases>,
    pub execution_warmth: Option<String>,
    pub cell_origin: Option<ObservedCellOrigin>,
    pub build_jobs: Option<cairn_common::executor_protocol::BuildJobs>,
    pub nested_sandbox_lane: Option<String>,
    pub executor_protocol_version: Option<i64>,
    pub tests: Vec<CheckTestResultRow>,
    pub persisted_counts: ObservationTestCounts,
    pub verdict_result: Option<crate::check_parsers::ParsedCheckResult>,
    pub number: Option<u64>,
    pub plan_audit_state: Option<String>,
    pub plan_audit_note: Option<String>,
    pub audit_findings: Vec<CheckAuditFindingRow>,
    pub audit_reported: usize,
    pub test_total: usize,
    pub test_offset: usize,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ObservationTestCounts {
    pub passed: usize,
    pub failed: usize,
    pub skipped: usize,
    pub deferred: usize,
    pub self_skipped: usize,
}

impl ObservationTestCounts {
    pub fn total(&self) -> usize {
        self.passed + self.failed + self.skipped + self.deferred
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservedCellOrigin {
    pub kind: String,
    pub distance_files: Option<i64>,
    pub distance_crates: Option<i64>,
    pub class_age_ms: Option<i64>,
}

impl ObservedCellOrigin {
    pub fn from_executor(origin: &cairn_common::executor_protocol::CellOrigin) -> Self {
        use cairn_common::executor_protocol::{CellProvenance, CellSeed};
        let (kind, distance) = match &origin.provenance {
            CellProvenance::Seeded {
                seed: CellSeed::Clone { distance, .. },
            } => ("clone", distance.as_ref()),
            CellProvenance::Seeded {
                seed: CellSeed::Catalog { .. },
            } => ("catalog", None),
            CellProvenance::Seeded {
                seed: CellSeed::Cold,
            } => ("cold", None),
            CellProvenance::Reused { distance } => ("reused", distance.as_ref()),
        };
        Self {
            kind: kind.to_string(),
            distance_files: distance.map(|distance| i64::from(distance.files)),
            distance_crates: distance.map(|distance| i64::from(distance.crates)),
            class_age_ms: origin.class_age_ms.and_then(|age| i64::try_from(age).ok()),
        }
    }
}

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

fn observation_tests_sql() -> String {
    format!("SELECT {OBSERVATION_TEST_COLUMNS} FROM {OBSERVATION_TEST_OUTCOMES} ORDER BY test_id")
}

async fn observation_outcomes(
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

fn observation_test_totals_sql() -> String {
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

fn result_answers_the_lane(
    passed: bool,
    failure_kind: Option<&str>,
    target_results_json: Option<&str>,
) -> bool {
    let parsed = target_results_json.and_then(|json| {
        serde_json::from_str::<crate::check_parsers::ParsedCheckResult>(json).ok()
    });
    crate::verdict::row_existence(
        passed,
        failure_kind,
        None,
        parsed
            .as_ref()
            .map(|parsed| parsed.verdict_facts())
            .as_ref(),
    )
    .answers_the_lane()
}

fn projected_verdict_row_sql() -> String {
    format!(
        "SELECT source_observation_id, passed, failure_kind, target_results_json
           FROM check_result_cache INDEXED BY {CHECK_RESULT_CACHE_KEY_INDEX}
          WHERE project_id = ?1 AND check_name = ?2 AND input_hash = ?3
            AND environment_fingerprint = ?4 AND result_schema_version = ?5
            AND {}",
        RowFamily::Verdict.predicate("row_family"),
    )
}

// WHY: Turso does not push outer filters through this union when it joins the observation table, so
// each arm carries the key predicates.
fn check_aliases_sql(predicate: &str, workspace_suffix: &str) -> String {
    format!(
        "(SELECT project_id,commit_sha,check_name,environment_fingerprint,result_schema_version,
            source_observation_id,tree_hash,input_hash,disposition,evaluated_at,defined_by_commit_sha,
            CASE WHEN defined_by_commit_sha IS NOT NULL THEN 'in_tree' END AS config_source,
            NULL AS config_project_id,NULL AS config_store_sha FROM check_result_commit_aliases
           WHERE {predicate}
         UNION ALL SELECT project_id,commit_sha,check_name,environment_fingerprint,result_schema_version,
            source_observation_id,tree_hash,input_hash,disposition,evaluated_at,NULL,'workspace',project_id,config_store_sha
           FROM check_result_workspace_aliases
          WHERE {predicate} {workspace_suffix})"
    )
}
const ALIAS_ENVIRONMENT_KEY: &str = "project_id = ?1 AND commit_sha = ?2 AND check_name = ?3
    AND environment_fingerprint = ?4 AND result_schema_version = ?5";

fn config_source_family_sql(param: &str, column: &str) -> String {
    format!(
        "(({param}='in_tree' AND {column} IS NOT 'workspace') \
          OR ({param}='workspace' AND {column}='workspace'))"
    )
}

fn aliased_observation_sql() -> String {
    let aliases = check_aliases_sql(ALIAS_ENVIRONMENT_KEY, "AND config_store_sha = ?7");
    format!(
        "SELECT o.id, o.verdict, o.failure_kind, o.input_hash
       FROM {aliases} a
       JOIN check_result_observations o ON o.id = a.source_observation_id
      WHERE {} AND a.config_store_sha IS ?7",
        config_source_family_sql("?6", "a.config_source"),
    )
}

struct ProjectedVerdict {
    source_observation_id: Option<String>,
    passed: bool,
    failure_kind: Option<String>,
    target_results_json: Option<String>,
}

async fn projected_verdict(
    conn: &cairn_core_base::storage::TrackedConnection,
    observation: &FreshCheckObservationWrite,
    input_hash: &str,
) -> DbResult<Option<ProjectedVerdict>> {
    let mut rows = conn
        .query(
            &projected_verdict_row_sql(),
            params![
                observation.project_id.as_str(),
                observation.check_name.as_str(),
                input_hash,
                observation.environment_fingerprint.as_str(),
                observation.result_schema_version
            ],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    Ok(Some(ProjectedVerdict {
        source_observation_id: row.opt_text(0)?,
        passed: row.i64(1)? != 0,
        failure_kind: row.opt_text(2)?,
        target_results_json: row.opt_text(3)?,
    }))
}

async fn projection_holds_an_answer(
    conn: &cairn_core_base::storage::TrackedConnection,
    observation: &FreshCheckObservationWrite,
) -> DbResult<bool> {
    Ok(
        projected_verdict(conn, observation, &observation.input_hash)
            .await?
            .is_some_and(|row| {
                result_answers_the_lane(
                    row.passed,
                    row.failure_kind.as_deref(),
                    row.target_results_json.as_deref(),
                )
            }),
    )
}

async fn alias_names_an_answer(
    conn: &cairn_core_base::storage::TrackedConnection,
    observation: &FreshCheckObservationWrite,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            &aliased_observation_sql(),
            params![
                observation.project_id.as_str(),
                observation.commit_sha.as_str(),
                observation.check_name.as_str(),
                observation.environment_fingerprint.as_str(),
                observation.result_schema_version,
                revision_source(&observation.governing_revision),
                observation
                    .governing_revision
                    .workspace_commit()
                    .map(|(_, s)| s)
            ],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(false);
    };
    let (id, verdict, failure_kind, input_hash) =
        (row.text(0)?, row.text(1)?, row.opt_text(2)?, row.text(3)?);
    drop(rows);
    let target_results_json = projected_verdict(conn, observation, &input_hash)
        .await?
        .filter(|row| row.source_observation_id.as_deref() == Some(id.as_str()))
        .and_then(|row| row.target_results_json);
    Ok(result_answers_the_lane(
        verdict == "passed",
        failure_kind.as_deref(),
        target_results_json.as_deref(),
    ))
}

// WHY: the observation number is drawn in its own transaction before the write; holding the
// project's counter row across the manifest write made concurrent lanes fail each other.
#[allow(dead_code)]
pub fn record_fresh_check_observation(
    db: Arc<LocalDb>,
    observation: FreshCheckObservationWrite,
) -> Result<HandleAttachment, ObservationWriteError> {
    observation
        .governing_revision
        .validate_for_project(&observation.project_id)
        .map_err(ObservationWriteError::Refused)?;
    if !observation.sealed_coordinate.matches(&observation) {
        return Err(ObservationWriteError::Refused(
            "check observation does not match its sealed check coordinate".to_string(),
        ));
    }
    let attachment = run_checkpoint_cache_db(async move {
        use cairn_db::storage::address_numbers::{reserve, Numbered};
        let number = match reserve(&db, Numbered::CheckObservation, &observation.project_id).await {
            Ok(number) => number,
            Err(error) => {
                return Ok(Err(ObservationWriteError::from_store(
                    "draw a check observation number",
                    error,
                )))
            }
        };
        Ok(write_fresh_check_observation(&db, observation, number).await)
    })
    .map_err(ObservationWriteError::Transient)??;
    cairn_db::admission_hint::evidence_changed();
    Ok(attachment)
}

async fn write_fresh_check_observation(
    db: &LocalDb,
    observation: FreshCheckObservationWrite,
    number: u64,
) -> Result<HandleAttachment, ObservationWriteError> {
    let compact = compact_verdict_result(observation.target_results_json.as_deref());
    let observation = observation.claiming_only_what_its_rows_carry(compact.as_deref());
    let stored_result =
        crate::check_parsers::stored_result_json(observation.target_results_json.clone());
    let written = db
        .write(|conn| {
            let observation = observation.clone();
            let compact = compact.clone();
            let stored_result = stored_result.clone();
            Box::pin(async move {
                // WHY: the trailing provenance travels as one value to stay under Turso's positional
                // bind limit.
                let phases = observation.phases.as_ref();
                let trailing_provenance = serde_json::json!({
                    "definedByCommitSha": observation.governing_revision.in_tree_commit(),
                    "configSource": revision_source(&observation.governing_revision),
                    "configProjectId": observation.governing_revision.workspace_commit().map(|(p,_)| p),
                    "configStoreSha": observation.governing_revision.workspace_commit().map(|(_,s)| s),
                    "publicHandle": observation.public_handle,
                    "publicationId": observation.publication_id,
                    "verdictResultJson": compact,
                    "verdictPlatform": observation.verdict_platform,
                    "verdictArch": observation.verdict_arch,
                    "verdictEnvironmentHash": observation.verdict_environment_hash,
                    "selection": observation.selection,
                    "deferredCount": observation.deferred_count,
                    "phaseSetupMs": phases.map(|p| p.setup_ms),
                    "phaseCompileMs": phases.map(|p| p.compile_ms),
                    "phaseTestMs": phases.map(|p| p.test_ms),
                    "phaseDoctestMs": phases.map(|p| p.doctest_ms),
                    "phasePublishMs": phases.map(|p| p.publish_ms),
                    "phaseOrigin": phases.map(|p| p.origin.as_str()),
                    "compiledUnits": phases.and_then(|p| p.compiled_units),
                    "phasePassesJson": phases
                        .map(|p| serde_json::to_string(&p.passes).unwrap_or_else(|_| "[]".to_string())),
                    "executionWarmth": observation.execution_warmth,
                    "cellOriginKind": observation.cell_origin.as_ref().map(|o| o.kind.as_str()),
                    "cellOriginDistanceFiles": observation.cell_origin.as_ref().and_then(|o| o.distance_files),
                    "cellOriginDistanceCrates": observation.cell_origin.as_ref().and_then(|o| o.distance_crates),
                    "cellClassAgeMs": observation.cell_origin.as_ref().and_then(|o| o.class_age_ms),
                    "buildJobs": observation.build_jobs.map(|jobs| jobs.jobs),
                    "buildJobsJson": observation.build_jobs
                        .and_then(|jobs| serde_json::to_string(&jobs).ok()),
                    "failureSignature": observation.failure_signature,
                    "compileDiagnosticJson": observation.compile_diagnostic_json,
                    "placementFacts": observation.placement_facts,
                    "substrateShape": observation.substrate_shape,
                    "planAuditState": observation.plan_audit_state,
                    "planAuditNote": observation.plan_audit_note,
                    "nestedSandboxLane": observation.nested_sandbox_lane,
                    "executorProtocolVersion": observation.executor_protocol_version,
                    "checkSemanticsId": observation.check_semantics_id,
                    "number": number,
                })
                .to_string();
                let mut existing = conn
                    .query(
                        "SELECT COUNT(*) FROM check_result_observations
                         WHERE id=?1 AND project_id=?2 AND commit_sha=?3 AND tree_hash=?4
                           AND check_name=?5 AND input_hash=?6 AND environment_fingerprint=?7
                           AND exit_code=?8 AND verdict=?9 AND failure_kind IS ?10
                           AND complete=?11 AND reusable=?12 AND non_reusable_reason IS ?13
                           AND parser_version=?14 AND result_schema_version=?15 AND ran_at=?16
                           AND duration_ms=?17 AND job_id IS ?18 AND run_id IS ?19 AND cadence=?20
                           AND executor_id IS ?21 AND executor_device_id IS ?22
                           AND executor_connection_generation IS ?23 AND executor_slot_id IS ?24
                           AND executor_lease_epoch IS ?25 AND executor_started_at_unix_ms IS ?26
                           AND executor_finished_at_unix_ms IS ?27 AND runner_build_id IS ?28
                           AND toolchain_fingerprint IS ?29 AND output_tail=?30
                           AND defined_by_commit_sha IS json_extract(?31,'$.definedByCommitSha')
                           AND config_source IS json_extract(?31,'$.configSource')
                           AND config_project_id IS json_extract(?31,'$.configProjectId')
                           AND config_store_sha IS json_extract(?31,'$.configStoreSha')
                           AND public_handle IS json_extract(?31,'$.publicHandle')
                           AND publication_id IS json_extract(?31,'$.publicationId')
                           AND verdict_result_json IS json_extract(?31,'$.verdictResultJson')
                           AND verdict_platform IS json_extract(?31,'$.verdictPlatform')
                           AND verdict_arch IS json_extract(?31,'$.verdictArch')
                           AND verdict_environment_hash IS json_extract(?31,'$.verdictEnvironmentHash')
                           AND selection IS json_extract(?31,'$.selection')
                           AND deferred_count = json_extract(?31,'$.deferredCount')
                           AND phase_setup_ms IS json_extract(?31,'$.phaseSetupMs')
                           AND phase_compile_ms IS json_extract(?31,'$.phaseCompileMs')
                           AND phase_test_ms IS json_extract(?31,'$.phaseTestMs')
                           AND phase_doctest_ms IS json_extract(?31,'$.phaseDoctestMs')
                           AND phase_publish_ms IS json_extract(?31,'$.phasePublishMs')
                           AND phase_origin IS json_extract(?31,'$.phaseOrigin')
                           AND compiled_units IS json_extract(?31,'$.compiledUnits')
                           AND phase_passes_json IS json_extract(?31,'$.phasePassesJson')
                           AND execution_warmth IS json_extract(?31,'$.executionWarmth')
                           AND cell_origin_kind IS json_extract(?31,'$.cellOriginKind')
                           AND cell_origin_distance_files IS json_extract(?31,'$.cellOriginDistanceFiles')
                           AND cell_origin_distance_crates IS json_extract(?31,'$.cellOriginDistanceCrates')
                           AND cell_class_age_ms IS json_extract(?31,'$.cellClassAgeMs')
                           AND build_jobs IS json_extract(?31,'$.buildJobs')
                           AND build_jobs_json IS json_extract(?31,'$.buildJobsJson')
                           AND failure_signature IS json_extract(?31,'$.failureSignature')
                           AND compile_diagnostic_json IS json_extract(?31,'$.compileDiagnosticJson')
                           AND placement_facts IS json_extract(?31,'$.placementFacts')
                           AND substrate_shape IS json_extract(?31,'$.substrateShape')
                           AND plan_audit_state IS json_extract(?31,'$.planAuditState')
                           AND plan_audit_note IS json_extract(?31,'$.planAuditNote')
                           AND nested_sandbox_lane IS json_extract(?31,'$.nestedSandboxLane')
                           AND executor_protocol_version IS json_extract(?31,'$.executorProtocolVersion')
                           AND check_semantics_id IS json_extract(?31,'$.checkSemanticsId')",
                        params![observation.id.as_str(), observation.project_id.as_str(),
                            observation.commit_sha.as_str(), observation.tree_hash.as_str(),
                            observation.check_name.as_str(), observation.input_hash.as_str(),
                            observation.environment_fingerprint.as_str(), observation.exit_code as i64,
                            observation.verdict.as_str(), observation.failure_kind.as_deref(),
                            i64::from(observation.complete), i64::from(observation.reusable),
                            observation.non_reusable_reason.as_deref(), observation.parser_version,
                            observation.result_schema_version, observation.ran_at, observation.duration_ms,
                            observation.job_id.as_deref(), observation.run_id.as_deref(),
                            observation.cadence.as_str(), observation.executor_id.as_deref(),
                            observation.executor_device_id.as_deref(), observation.executor_connection_generation,
                            observation.executor_cell_id.as_deref(), observation.executor_lease_epoch,
                            observation.executor_started_at_unix_ms, observation.executor_finished_at_unix_ms,
                            observation.runner_build_id.as_deref(), observation.toolchain_fingerprint.as_deref(),
                            observation.output_tail.as_str(), trailing_provenance.as_str()],
                    )
                    .await?;
                let exact_existing = existing.next().await?.expect("COUNT returns a row").i64(0)? == 1;
                let mut any_existing = conn
                    .query("SELECT COUNT(*) FROM check_result_observations WHERE id=?1", params![observation.id.as_str()])
                    .await?;
                let id_exists = any_existing.next().await?.expect("COUNT returns a row").i64(0)? == 1;
                if id_exists {
                    if !exact_existing {
                        return Err(cairn_core_base::storage::DbError::internal(format!(
                            "observation id {} already exists with different immutable fields",
                            observation.id
                        )));
                    }
                    let stored: Vec<CheckTestResultRow> =
                        observation_outcomes(conn, &observation.id).await?
                            .iter().map(CheckTestResultRow::as_stored).collect();
                    let mut expected: Vec<CheckTestResultRow> = observation
                        .stored_rows().into_iter().map(CheckTestResultRow::as_stored).collect();
                    expected.sort_by(|a, b| a.test_id.cmp(&b.test_id));
                    if stored != expected {
                        return Err(cairn_core_base::storage::DbError::internal(format!(
                            "observation id {} already exists with a different test manifest",
                            observation.id
                        )));
                    }
                    return attach_manual_check_observation_conn(conn, &observation.project_id,
                        observation.manual_handle.as_deref(), &observation.id, &observation.commit_sha,
                        &observation.tree_hash, &observation.input_hash, "fresh").await;
                }

                conn.execute(
                    "INSERT INTO check_result_observations (
                        id, project_id, commit_sha, tree_hash, check_name, input_hash,
                        environment_fingerprint, exit_code, verdict, failure_kind, complete,
                        reusable, non_reusable_reason, parser_version, result_schema_version,
                        ran_at, duration_ms, job_id, run_id, cadence, executor_id,
                        executor_device_id, executor_connection_generation, executor_slot_id,
                        executor_lease_epoch, executor_started_at_unix_ms,
                        executor_finished_at_unix_ms, runner_build_id, toolchain_fingerprint,
                        output_tail, defined_by_commit_sha, public_handle, verdict_platform,
                        verdict_arch, verdict_environment_hash, selection, deferred_count,
                        phase_setup_ms, phase_compile_ms, phase_test_ms, phase_doctest_ms,
                        phase_publish_ms, phase_origin, compiled_units, phase_passes_json,
                        execution_warmth, cell_origin_kind, cell_origin_distance_files,
                        cell_origin_distance_crates, build_jobs, build_jobs_json,
                        failure_signature, compile_diagnostic_json, placement_facts, substrate_shape, verdict_result_json, publication_id,
                        plan_audit_state, plan_audit_note, nested_sandbox_lane, number,
                        cell_class_age_ms, executor_protocol_version, config_source, config_project_id, config_store_sha,
                        check_semantics_id
                    ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,
                              ?16,?17,?18,?19,?20,?21,?22,?23,?24,?25,?26,?27,?28,?29,?30,
                              json_extract(?31,'$.definedByCommitSha'),
                              json_extract(?31,'$.publicHandle'),
                              json_extract(?31,'$.verdictPlatform'),
                              json_extract(?31,'$.verdictArch'),
                              json_extract(?31,'$.verdictEnvironmentHash'),
                              json_extract(?31,'$.selection'),
                              json_extract(?31,'$.deferredCount'),
                              json_extract(?31,'$.phaseSetupMs'),
                              json_extract(?31,'$.phaseCompileMs'),
                              json_extract(?31,'$.phaseTestMs'),
                              json_extract(?31,'$.phaseDoctestMs'),
                              json_extract(?31,'$.phasePublishMs'),
                              json_extract(?31,'$.phaseOrigin'),
                              json_extract(?31,'$.compiledUnits'),
                              json_extract(?31,'$.phasePassesJson'),
                              json_extract(?31,'$.executionWarmth'),
                              json_extract(?31,'$.cellOriginKind'),
                              json_extract(?31,'$.cellOriginDistanceFiles'),
                              json_extract(?31,'$.cellOriginDistanceCrates'),
                              json_extract(?31,'$.buildJobs'),
                              json_extract(?31,'$.buildJobsJson'),
                              json_extract(?31,'$.failureSignature'),
                              json_extract(?31,'$.compileDiagnosticJson'),
                              json_extract(?31,'$.placementFacts'),
                              json_extract(?31,'$.substrateShape'),
                              json_extract(?31,'$.verdictResultJson'),
                              json_extract(?31,'$.publicationId'),
                              json_extract(?31,'$.planAuditState'),
                              json_extract(?31,'$.planAuditNote'),
                              json_extract(?31,'$.nestedSandboxLane'),
                              json_extract(?31,'$.number'),
                              json_extract(?31,'$.cellClassAgeMs'),
                              json_extract(?31,'$.executorProtocolVersion'),
                              json_extract(?31,'$.configSource'),
                              json_extract(?31,'$.configProjectId'),
                              json_extract(?31,'$.configStoreSha'),
                              json_extract(?31,'$.checkSemanticsId'))
                       ON CONFLICT(id) DO NOTHING",
                    Vec::<cairn_db::turso::Value>::from([
                        observation.id.as_str().into(), observation.project_id.as_str().into(),
                        observation.commit_sha.as_str().into(), observation.tree_hash.as_str().into(),
                        observation.check_name.as_str().into(), observation.input_hash.as_str().into(),
                        observation.environment_fingerprint.as_str().into(), (observation.exit_code as i64).into(),
                        observation.verdict.as_str().into(), observation.failure_kind.as_deref().into(),
                        i64::from(observation.complete).into(), i64::from(observation.reusable).into(),
                        observation.non_reusable_reason.as_deref().into(), observation.parser_version.into(),
                        observation.result_schema_version.into(), observation.ran_at.into(),
                        observation.duration_ms.into(), observation.job_id.as_deref().into(),
                        observation.run_id.as_deref().into(), observation.cadence.as_str().into(),
                        observation.executor_id.as_deref().into(), observation.executor_device_id.as_deref().into(),
                        observation.executor_connection_generation.into(), observation.executor_cell_id.as_deref().into(),
                        observation.executor_lease_epoch.into(), observation.executor_started_at_unix_ms.into(),
                        observation.executor_finished_at_unix_ms.into(), observation.runner_build_id.as_deref().into(),
                        observation.toolchain_fingerprint.as_deref().into(), observation.output_tail.as_str().into(),
                        trailing_provenance.as_str().into()
                    ]),
                ).await?;
                // WHY: the schema's one-outcome-per-test triggers cannot see the pass set, so this
                // write refuses a deferred test that also has a plain pass.
                let deferred: std::collections::HashSet<&str> = observation.tests.iter()
                    .filter(|test| test.status == "deferred")
                    .map(|test| test.test_id.as_str())
                    .collect();
                let mut plain_passes = Vec::new();
                for test in observation.stored_rows() {
                    if test.is_plain_pass() {
                        if deferred.contains(test.test_id.as_str()) {
                            return Err(cairn_core_base::storage::DbError::internal(format!(
                                "observation {}: a deferred test cannot also have a result row: {}",
                                observation.id, test.test_id
                            )));
                        }
                        plain_passes.push((test.test_id.clone(), test.duration_ms));
                        continue;
                    }
                    if test.status == "deferred" {
                        conn.execute(
                            "INSERT INTO check_deferred_tests (
                                observation_id, test_id, duration_ms, attempt_count
                             ) VALUES (?1,?2,?3,?4)
                             ON CONFLICT(observation_id, test_id) DO NOTHING",
                            params![observation.id.as_str(), test.test_id.as_str(),
                                test.duration_ms, test.attempt_count],
                        ).await?;
                        continue;
                    }
                    conn.execute(
                        "INSERT INTO check_test_results (
                            observation_id, test_id, status, duration_ms, attempt_count,
                            failure_excerpt, skip_reason, declaration_source, flaky,
                            started_offset_ms
                         ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)
                         ON CONFLICT(observation_id, test_id) DO NOTHING",
                        params![observation.id.as_str(), test.test_id.as_str(), test.status.as_str(),
                            test.duration_ms, test.attempt_count, test.failure_excerpt.as_deref(),
                            test.skip_reason.as_deref(), test.declaration_source.as_deref(),
                            i64::from(test.flaky), test.started_offset_ms],
                    ).await?;
                }
                cairn_db::storage::check_passes::record_plain_passes(
                    conn, &observation.id, &observation.project_id, &observation.check_name,
                    &plain_passes,
                ).await?;
                for finding in &observation.audit_findings {
                    conn.execute(
                        "INSERT INTO check_audit_findings (
                            observation_id, finding_id, status, rule, table_name, file,
                            statement, issue, known_shape, excerpt
                         ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)
                         ON CONFLICT(observation_id, finding_id) DO NOTHING",
                        params![observation.id.as_str(), finding.finding_id.as_str(),
                            finding.status.as_str(), finding.rule.as_str(),
                            finding.table_name.as_str(), finding.file.as_str(),
                            finding.statement.as_str(), finding.issue.as_deref(),
                            finding.known_shape.as_deref(), finding.excerpt.as_deref()],
                    ).await?;
                }
                let answers = result_answers_the_lane(
                    observation.verdict == "passed",
                    observation.failure_kind.as_deref(),
                    observation.target_results_json.as_deref(),
                );
                if answers || !alias_names_an_answer(conn, &observation).await? {
                let alias_inserted = write_check_alias(conn, &CachedCheckObservationWrite {
                    manual_handle: None, project_id: observation.project_id.clone(), commit_sha: observation.commit_sha.clone(),
                    governing_revision: observation.governing_revision.clone(), tree_hash: observation.tree_hash.clone(),
                    check_name: observation.check_name.clone(), input_hash: observation.input_hash.clone(),
                    environment_fingerprint: observation.environment_fingerprint.clone(), result_schema_version: observation.result_schema_version,
                    source_observation_id: observation.id.clone(), evaluated_at: observation.ran_at,
                }, "fresh").await?;
                if alias_inserted != 1 {
                    return Err(cairn_core_base::storage::DbError::internal(
                        "fresh observation could not establish its commit alias",
                    ));
                }
                }
                if answers || !projection_holds_an_answer(conn, &observation).await? {
                conn.execute(
                        "INSERT INTO check_result_cache (
                            project_id, tree_hash, input_hash, check_name, environment_fingerprint,
                            result_schema_version, source_observation_id, exit_code, passed,
                            output_tail, duration_ms, ran_at, job_id, cached, failure_kind,
                            executor_id, executor_device_id, executor_connection_generation,
                            executor_slot_id, executor_lease_epoch, executor_started_at_unix_ms,
                            executor_finished_at_unix_ms, toolchain_fingerprint,
                            defined_by_commit_sha, verdict_platform, verdict_arch, verdict_environment_hash,
                            row_family, config_source, config_project_id, config_store_sha
                         ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,0,?14,
                                   ?15,?16,?17,?18,?19,?20,?21,?22,?23,?24,?25,?26,?27, json_extract(?28,'$.configSource'), json_extract(?28,'$.configProjectId'), json_extract(?28,'$.configStoreSha'))
                         ON CONFLICT(project_id, check_name, input_hash, environment_fingerprint,
                                     result_schema_version) DO UPDATE SET
                            tree_hash=excluded.tree_hash, source_observation_id=excluded.source_observation_id,
                            source_observation_evicted=0,
                            exit_code=excluded.exit_code, passed=excluded.passed, output_tail=excluded.output_tail,
                            duration_ms=excluded.duration_ms, ran_at=excluded.ran_at, job_id=excluded.job_id,
                            cached=0, failure_kind=excluded.failure_kind, executor_id=excluded.executor_id,
                            executor_device_id=excluded.executor_device_id,
                            executor_connection_generation=excluded.executor_connection_generation,
                            executor_slot_id=excluded.executor_slot_id,
                            executor_lease_epoch=excluded.executor_lease_epoch,
                            executor_started_at_unix_ms=excluded.executor_started_at_unix_ms,
                            executor_finished_at_unix_ms=excluded.executor_finished_at_unix_ms,
                            toolchain_fingerprint=excluded.toolchain_fingerprint,
                            defined_by_commit_sha=excluded.defined_by_commit_sha,
                            config_source=excluded.config_source, config_project_id=excluded.config_project_id, config_store_sha=excluded.config_store_sha,
                            verdict_platform=excluded.verdict_platform,
                            verdict_arch=excluded.verdict_arch,
                            verdict_environment_hash=excluded.verdict_environment_hash",
                        params![observation.project_id.as_str(), observation.tree_hash.as_str(),
                            observation.input_hash.as_str(), observation.check_name.as_str(),
                            observation.environment_fingerprint.as_str(), observation.result_schema_version,
                            observation.id.as_str(), observation.exit_code as i64,
                            i64::from(observation.verdict == "passed"), observation.output_tail.as_str(),
                            observation.duration_ms, observation.ran_at, observation.job_id.as_deref(),
                            observation.failure_kind.as_deref(), observation.executor_id.as_deref(),
                            observation.executor_device_id.as_deref(), observation.executor_connection_generation,
                            observation.executor_cell_id.as_deref(), observation.executor_lease_epoch,
                            observation.executor_started_at_unix_ms, observation.executor_finished_at_unix_ms,
                            observation.toolchain_fingerprint.as_deref(),
                            observation.governing_revision.in_tree_commit(),
                            observation.verdict_platform.as_deref(), observation.verdict_arch.as_deref(),
                            observation.verdict_environment_hash.as_deref(), RowFamily::Verdict.as_str(), trailing_provenance.as_str()],
                    ).await?;
                    let target_sql = format!(
                        "UPDATE check_result_cache SET source_observation_evicted=0, target_results_json=?1
                          WHERE project_id=?2 AND check_name=?3 AND input_hash=?4
                            AND environment_fingerprint=?5 AND result_schema_version=?6
                            AND source_observation_id=?7 AND {}",
                        RowFamily::Verdict.predicate("row_family"),
                    );
                    conn.execute(
                        &target_sql,
                        params![stored_result.as_deref(), observation.project_id.as_str(),
                            observation.check_name.as_str(), observation.input_hash.as_str(),
                            observation.environment_fingerprint.as_str(), observation.result_schema_version,
                            observation.id.as_str()],
                    ).await?;
                }
                if answers && observation.cadence != "main" {
                    if let Some(job) = observation.job_id.as_deref() {
                        retire_answered_conn(
                            conn, job, &observation.commit_sha, &observation.check_name,
                            observation.ran_at, observation.publication_id.as_deref(),
                        ).await?;
                    }
                }
                let infrastructure = observation
                    .failure_kind
                    .as_deref()
                    .and_then(crate::failure::CheckFailureKind::from_stored)
                    .is_some_and(crate::failure::CheckFailureKind::is_infrastructure);
                if !infrastructure && !observation.infra_reset_scopes.is_empty() {
                    let reset_sql = reset_streak_sql(observation.infra_reset_scopes.len());
                    let mut values: Vec<cairn_db::turso::Value> = vec![
                        observation.project_id.clone().into(),
                        observation.check_name.clone().into(),
                        observation.input_hash.clone().into(),
                    ];
                    values.extend(
                        observation
                            .infra_reset_scopes
                            .iter()
                            .map(|scope| scope.clone().into()),
                    );
                    conn.execute(&reset_sql, values).await?;
                }
                attach_manual_check_observation_conn(conn, &observation.project_id,
                    observation.manual_handle.as_deref(), &observation.id, &observation.commit_sha,
                    &observation.tree_hash, &observation.input_hash, "fresh").await
            })
        }).await;
    written.map_err(|error| {
        ObservationWriteError::from_store("Failed to record fresh check observation", error)
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HandleAttachment {
    NoHandle,
    Attached,
    AlreadyAttached,
    Unavailable { handle: String, reason: String },
}

pub use cairn_core_base::storage::check_lane_adoptions::ObservationWriteError;

#[allow(clippy::too_many_arguments)]
async fn attach_manual_check_observation_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_id: &str,
    handle: Option<&str>,
    observation_id: &str,
    commit_sha: &str,
    tree_hash: &str,
    input_hash: &str,
    disposition: &str,
) -> DbResult<HandleAttachment> {
    let Some(handle) = handle else {
        return Ok(HandleAttachment::NoHandle);
    };
    let outcome = check_request_payloads::outcome("check_requests");
    let changed = cairn_db::storage::check_request_writes::check_request_change_conn(
        conn,
        format!(
            "UPDATE check_requests
         SET observation_id=?3,commit_sha=?4,tree_hash=?5,input_hash=?6,disposition=?7
         WHERE project_id=?1 AND id=?2
           AND ({outcome} IS NULL OR
                (observation_id IS NULL AND commit_sha=?4 AND tree_hash=?5 AND input_hash=?6))
           AND (observation_id IS NULL OR observation_id=?3)
           AND (input_hash IS NULL OR input_hash=?6)
           AND EXISTS (SELECT 1 FROM check_result_observations
                        WHERE project_id=?1 AND id=?3 AND input_hash=?6
                          AND check_name=check_requests.suite)"
        ),
        params![
            project_id,
            handle,
            observation_id,
            commit_sha,
            tree_hash,
            input_hash,
            disposition
        ],
    )
    .await?;
    if changed == 1 {
        return Ok(HandleAttachment::Attached);
    }
    let mut existing = conn.query(
        "SELECT 1 FROM check_requests WHERE project_id=?1 AND id=?2 AND observation_id=?3 AND commit_sha=?4 AND tree_hash=?5 AND input_hash=?6",
        params![project_id, handle, observation_id, commit_sha, tree_hash, input_hash],
    ).await?;
    if existing.next().await?.is_some() {
        return Ok(HandleAttachment::AlreadyAttached);
    }
    drop(existing);
    let mut source = conn
        .query(
            "SELECT 1 FROM check_result_observations WHERE project_id=?1 AND id=?2",
            params![project_id, observation_id],
        )
        .await?;
    if source.next().await?.is_none() {
        return Err(cairn_core_base::storage::DbError::internal(format!(
            "persist manual check source for {handle}: observation {observation_id} is not in project {project_id}"
        )));
    }
    drop(source);
    let mut current = conn
        .query(
            "SELECT observation_id FROM check_requests WHERE project_id=?1 AND id=?2",
            params![project_id, handle],
        )
        .await?;
    let reason = match current.next().await? {
        None => "no check request has this handle in the project; it was retired or never filed"
            .to_string(),
        Some(row) => match row.opt_text(0)? {
            Some(other) => format!("the request is already answered by observation {other}"),
            None => "the request is already settled at a different coordinate".to_string(),
        },
    };
    Ok(HandleAttachment::Unavailable {
        handle: handle.to_string(),
        reason,
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn attach_manual_check_observation(
    db: &LocalDb,
    project_id: &str,
    handle: &str,
    observation_id: &str,
    commit_sha: &str,
    tree_hash: &str,
    input_hash: &str,
    disposition: &str,
) -> Result<HandleAttachment, ObservationWriteError> {
    let values = (
        project_id.to_string(),
        handle.to_string(),
        observation_id.to_string(),
        commit_sha.to_string(),
        tree_hash.to_string(),
        input_hash.to_string(),
        disposition.to_string(),
    );
    db.write(|conn| {
        let values = values.clone();
        Box::pin(async move {
            attach_manual_check_observation_conn(
                conn,
                &values.0,
                Some(&values.1),
                &values.2,
                &values.3,
                &values.4,
                &values.5,
                &values.6,
            )
            .await
        })
    })
    .await
    .map_err(|error| {
        ObservationWriteError::from_store(
            &format!("persist manual check source for {handle}"),
            error,
        )
    })
}

fn compact_verdict_result(json: Option<&str>) -> Option<String> {
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Summary {
        parser: String,
        #[serde(default)]
        complete: bool,
        #[serde(default)]
        selection: Option<String>,
        passed: usize,
        failed: usize,
        skipped: usize,
        #[serde(default)]
        deferred: usize,
        #[serde(default)]
        unverified: Option<String>,
        #[serde(default)]
        accounting: Option<serde_json::Value>,
        #[serde(default)]
        ingestion: Option<serde_json::Value>,
        #[serde(default)]
        report: Option<String>,
        #[serde(default)]
        lint_findings: Option<serde_json::Value>,
    }
    let summary: Summary = serde_json::from_str(json?).ok()?;
    let mut compact = serde_json::json!({
        "parser": summary.parser, "complete": summary.complete,
        "selection": summary.selection.unwrap_or_else(|| "unknown".into()),
        "passed": summary.passed, "failed": summary.failed,
        "skipped": summary.skipped, "deferred": summary.deferred,
        "unverified": summary.unverified, "failures": [],
    });
    if let Some(accounting) = summary.accounting {
        compact["accounting"] = accounting;
        compact["ingestion"] = summary.ingestion.unwrap_or(serde_json::Value::Null);
        compact["report"] = summary
            .report
            .as_deref()
            .and_then(|report| report.lines().next().map(str::to_string))
            .map_or(serde_json::Value::Null, serde_json::Value::String);
    } else if let Some(ingestion) = summary.ingestion {
        compact["ingestion"] = ingestion;
    }
    if let Some(findings) = summary.lint_findings.filter(|findings| !findings.is_null()) {
        compact["lintFindings"] = findings;
    }
    if let Some(report) = summary.report.as_deref() {
        if let Some(notice) = report
            .lines()
            .find(|line| line.starts_with("Check result transfer: "))
        {
            compact["report"] = notice.into();
        }
    }
    Some(compact.to_string())
}

#[cfg(test)]
pub fn compact_verdict_result_for_test(json: &str) -> Option<String> {
    compact_verdict_result(Some(json))
}

fn compact_result(json: Option<String>) -> Option<crate::check_parsers::ParsedCheckResult> {
    json.and_then(|json| serde_json::from_str(&json).ok())
}

async fn write_check_alias(
    conn: &cairn_core_base::storage::TrackedConnection,
    observation: &CachedCheckObservationWrite,
    disposition: &str,
) -> DbResult<u64> {
    let workspace = observation.governing_revision.workspace_commit();
    let (table, revision_column, revision_value) = match workspace {
        Some((_, sha)) => (
            "check_result_workspace_aliases",
            "config_store_sha",
            Some(sha),
        ),
        None => (
            "check_result_commit_aliases",
            "defined_by_commit_sha",
            observation.governing_revision.in_tree_commit(),
        ),
    };
    let revision_key = if workspace.is_some() {
        " AND config_store_sha=?6"
    } else {
        ""
    };
    if disposition == "fresh" {
        let mut values: Vec<Value> = vec![
            observation.project_id.clone().into(),
            observation.commit_sha.clone().into(),
            observation.check_name.clone().into(),
            observation.environment_fingerprint.clone().into(),
            observation.result_schema_version.into(),
        ];
        if workspace.is_some() {
            values.push(revision_value.into());
        }
        conn.execute(format!("DELETE FROM {table} WHERE project_id=?1 AND commit_sha=?2 AND check_name=?3 AND environment_fingerprint=?4 AND result_schema_version=?5{revision_key}"), values).await?;
    }
    conn.execute(format!("INSERT INTO {table} (project_id,commit_sha,check_name,environment_fingerprint,result_schema_version,
        source_observation_id,tree_hash,input_hash,disposition,evaluated_at,{revision_column})
        SELECT ?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11 WHERE EXISTS (
            SELECT 1 FROM check_result_observations WHERE id=?6 AND project_id=?1 AND check_name=?3
              AND environment_fingerprint=?4 AND result_schema_version=?5 AND input_hash=?8
              AND (?9='fresh' OR (reusable=1 AND config_source=?12)))
        ON CONFLICT DO NOTHING"), params![observation.project_id.as_str(), observation.commit_sha.as_str(), observation.check_name.as_str(),
        observation.environment_fingerprint.as_str(), observation.result_schema_version, observation.source_observation_id.as_str(),
        observation.tree_hash.as_str(), observation.input_hash.as_str(), disposition, observation.evaluated_at, revision_value,
        revision_source(&observation.governing_revision)]).await.map_err(Into::into)
}

#[allow(dead_code)]
pub fn record_cached_check_observation(
    db: Arc<LocalDb>,
    observation: CachedCheckObservationWrite,
) -> Result<HandleAttachment, ObservationWriteError> {
    observation
        .governing_revision
        .validate_for_project(&observation.project_id)
        .map_err(ObservationWriteError::Refused)?;
    let attachment = run_checkpoint_cache_db(async move {
        Ok(db
            .write(|conn| {
                let observation = observation.clone();
                Box::pin(async move {
                    let mut source = conn
                        .query(
                            "SELECT 1 FROM check_result_observations
                        WHERE id=?1 AND project_id=?2 AND check_name=?3 AND input_hash=?4
                          AND environment_fingerprint=?5 AND result_schema_version=?6
                          AND reusable=1 AND config_source=?7",
                            params![
                                observation.source_observation_id.as_str(),
                                observation.project_id.as_str(),
                                observation.check_name.as_str(),
                                observation.input_hash.as_str(),
                                observation.environment_fingerprint.as_str(),
                                observation.result_schema_version,
                                revision_source(&observation.governing_revision)
                            ],
                        )
                        .await?;
                    if source.next().await?.is_none() {
                        return Err(cairn_core_base::storage::DbError::internal(
                            "cached alias requires eligible source provenance",
                        ));
                    }
                    drop(source);
                    write_check_alias(conn, &observation, "cached").await?;
                    attach_manual_check_observation_conn(
                        conn,
                        &observation.project_id,
                        observation.manual_handle.as_deref(),
                        &observation.source_observation_id,
                        &observation.commit_sha,
                        &observation.tree_hash,
                        &observation.input_hash,
                        "cached",
                    )
                    .await
                })
            })
            .await
            .map_err(|error| {
                ObservationWriteError::from_store(
                    "Failed to record cached check observation",
                    error,
                )
            }))
    })
    .map_err(ObservationWriteError::Transient)??;
    cairn_db::admission_hint::evidence_changed();
    Ok(attachment)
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

fn observation_by_handle_sql() -> String {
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

#[cfg(test)]
fn get_exact_reusable_check_result(
    db: Arc<LocalDb>,
    project_id: &str,
    check_name: &str,
    input_hash: &str,
    environment: &str,
    result_schema_version: i64,
) -> Result<Option<CheckResultCacheEntry>, String> {
    get_reusable_check_result(
        db,
        ReusableCheckLookup {
            governing_revision: &ConfigRevision::InTreeCommit("test".into()),
            project_id,
            check_name,
            input_hash,
            verdict_platforms: &["linux".into()],
            executor_ids: None,
            check_semantics_id: cairn_checkenv::check_semantics_identity(),
            verdict_environment_hash: environment,
            result_schema_version,
        },
    )
    .map(|result| result.map(|result| result.entry))
}

#[cfg(test)]
fn get_reusable_check_observation_id(
    db: Arc<LocalDb>,
    project_id: &str,
    check_name: &str,
    input_hash: &str,
    environment: &str,
    result_schema_version: i64,
) -> Result<Option<String>, String> {
    get_reusable_check_result(
        db,
        ReusableCheckLookup {
            governing_revision: &ConfigRevision::InTreeCommit("test".into()),
            project_id,
            check_name,
            input_hash,
            verdict_platforms: &["linux".into()],
            executor_ids: None,
            check_semantics_id: cairn_checkenv::check_semantics_identity(),
            verdict_environment_hash: environment,
            result_schema_version,
        },
    )
    .map(|result| result.map(|result| result.source_observation_id))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobLogicalHeadError {
    Branchless { job_id: String, thread_owned: bool },
    MissingJob { job_id: String },
    Failed(String),
}

impl std::fmt::Display for JobLogicalHeadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Branchless {
                job_id,
                thread_owned: true,
            } => write!(
                f,
                "job {job_id} belongs to a thread, which runs on the project's base branch \
                 and owns no branch of its own, so it has no logical head to resolve"
            ),
            Self::Branchless {
                job_id,
                thread_owned: false,
            } => write!(
                f,
                "job {job_id} owns no branch, so it has no logical head to resolve"
            ),
            Self::MissingJob { job_id } => {
                write!(f, "job {job_id} was not found in the database that owns it")
            }
            Self::Failed(error) => write!(f, "{error}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobBranchCoordinate {
    pub branch: String,
    pub repository: String,
}

pub async fn job_branch_coordinate(
    db: &LocalDb,
    job_id: &str,
) -> Result<JobBranchCoordinate, JobLogicalHeadError> {
    let query_job_id = job_id.to_string();
    let row = db
        .read(move |conn| {
            let job_id = query_job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT j.branch, p.repo_path
                         FROM jobs j
                         LEFT JOIN projects p ON p.id = j.project_id
                         WHERE j.id = ?1
                         LIMIT 1",
                        (job_id.as_str(),),
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                Ok(Some((row.opt_text(0)?, row.opt_text(1)?)))
            })
        })
        .await
        .map_err(|error| JobLogicalHeadError::Failed(error.to_string()))?;
    let job_id = job_id.to_string();
    let Some((branch, repository)) = row else {
        return Err(JobLogicalHeadError::MissingJob { job_id });
    };
    let Some(branch) = branch else {
        let thread_owned = cairn_core_base::routing::job_owner(db, &job_id).await
            == cairn_core_base::routing::JobOwner::Thread;
        return Err(JobLogicalHeadError::Branchless {
            job_id,
            thread_owned,
        });
    };
    let repository = repository.ok_or_else(|| {
        JobLogicalHeadError::Failed(format!("job {job_id} has no project repository path"))
    })?;
    Ok(JobBranchCoordinate { branch, repository })
}

pub fn run_checkpoint_cache_db<T>(
    future: impl std::future::Future<Output = Result<T, String>> + Send + 'static,
) -> Result<T, String>
where
    T: Send + 'static,
{
    cairn_core_base::storage::run_db_blocking(move || future)
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;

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
        let mut failure =
            failing_result("project-a", input_hash, check_name, Some("infrastructure"));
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
}

pub fn missed_cache_checkpoints(
    items: &[cairn_common::executor_protocol::ProcessBatchItemOutcome],
) -> impl Iterator<Item = (&str, Option<i32>)> {
    items
        .iter()
        .filter(|item| item.unrecorded_cache_checkpoint.is_some())
        .map(|item| (item.header.as_str(), item.exit_code))
}

#[cfg(test)]
pub mod tests {
    pub use super::testing::*;
    use super::*;
    #[tokio::test]
    async fn check_lookups_seek_the_primary_key() {
        let db = cairn_core_base::storage::migrated_test_db("check-lookup-plan.db").await;
        for (label, sql, binds) in [
            ("head rows", head_rows_sql(), 5),
            (
                "reusable verdict",
                reusable_check_result_sql(&["linux".into(), "macos".into()], Some(1), "in_tree"),
                9,
            ),
            ("passing row", passing_row_sql(), 3),
            ("infra rows", infra_rows_sql(2), 5),
            ("claim escalation", claim_escalation_sql(), 6),
            ("charge streak", charge_streak_sql(2), 6),
            ("reset streak", reset_streak_sql(2), 5),
            ("projected verdict row", projected_verdict_row_sql(), 5),
        ] {
            let plan = query_plan(&db, sql, binds).await;
            assert!(
                plan.iter()
                    .any(|line| line.contains(CHECK_RESULT_CACHE_KEY_INDEX)
                        && line.contains("project_id=? AND check_name=? AND input_hash=?")),
                "{label}: seeks the key on all three lane columns: {plan:#?}"
            );
            assert!(
                !plan.iter().any(|line| line.starts_with("SCAN")),
                "{label}: scans nothing: {plan:#?}"
            );
        }
    }
    #[tokio::test]
    async fn observation_lookups_seek_their_index() {
        let db = cairn_core_base::storage::migrated_test_db("observation-lookup-plan.db").await;
        let handle = query_plan(&db, observation_by_handle_sql(), 2).await;
        assert!(
            handle
                .iter()
                .any(|line| line.contains(CHECK_OBSERVATION_HANDLE_INDEX)
                    && line.contains("project_id=? AND public_handle=?")),
            "by handle: seeks the handle index on both columns: {handle:#?}"
        );
        assert!(
            !handle.iter().any(|line| line.starts_with("SCAN")),
            "by handle: scans nothing: {handle:#?}"
        );

        for (label, sql, binds) in [
            ("manifest", observation_tests_sql(), 1),
            ("global counts", observation_test_totals_sql(), 1),
        ] {
            let plan = query_plan(&db, sql, binds).await;
            for table in ["check_test_results", "check_deferred_tests"] {
                assert!(
                    plan.iter()
                        .any(|line| line.starts_with(&format!("SEARCH {table} "))
                            && line.contains("observation_id=?")),
                    "{label}: seeks {table} by observation: {plan:#?}"
                );
                assert!(
                    !plan
                        .iter()
                        .any(|line| line.starts_with(&format!("SCAN {table}"))),
                    "{label}: never walks {table}: {plan:#?}"
                );
            }
        }
    }
    async fn query_plan(db: &LocalDb, sql: String, binds: usize) -> Vec<String> {
        db.read(move |conn| {
            let sql = sql.clone();
            Box::pin(async move {
                let bound = vec![Value::Text("x".into()); binds];
                let mut rows = conn
                    .query(&format!("EXPLAIN QUERY PLAN {sql}"), bound)
                    .await?;
                let mut plan = Vec::new();
                while let Some(row) = rows.next().await? {
                    plan.push(row.text(3)?);
                }
                Ok(plan)
            })
        })
        .await
        .unwrap()
    }
    #[tokio::test]
    async fn shared_publication_has_one_immutable_source() {
        let db = cache_db().await;
        let mut source = observation("publication-source", "commit-1", "env-a");
        source.publication_id = Some(uuid::Uuid::new_v4().to_string());
        record_fresh_check_observation(db.clone(), source.clone()).unwrap();
        record_fresh_check_observation(db.clone(), source.clone()).unwrap();
        let mut conflicting = source.clone();
        conflicting.id = "another-source".into();
        conflicting.public_handle = "another-public-handle".into();
        assert!(record_fresh_check_observation(db.clone(), conflicting).is_err());
        let rows = db
            .query_all(
                "SELECT id FROM check_result_observations WHERE publication_id IS NOT NULL",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(rows, vec!["publication-source".to_string()]);
    }
    #[tokio::test]
    async fn an_observation_write_never_holds_the_address_counter() {
        let db = cache_db().await;
        record_fresh_check_observation(db.clone(), observation("obs-first", "commit-1", "env-a"))
            .unwrap();

        let holder = db.connect().await.unwrap();
        holder.execute("BEGIN CONCURRENT", ()).await.unwrap();
        holder
            .execute(
                "UPDATE address_counters SET last = last + 1
                  WHERE kind = 'check_observation' AND scope = 'project-a'",
                (),
            )
            .await
            .unwrap();
        let parsed = many_passes_result(500);
        write_fresh_check_observation(&db, red_observation("obs-held", "env-b", &parsed), 40)
            .await
            .unwrap();
        holder.execute("COMMIT", ()).await.unwrap();
        drop(holder);

        record_fresh_check_observation(db.clone(), observation("obs-after", "commit-2", "env-a"))
            .unwrap();
        let numbers = db
            .query_all(
                "SELECT id || ':' || number FROM check_result_observations ORDER BY number",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(numbers, ["obs-first:1", "obs-after:3", "obs-held:40"]);
    }
    fn red_observation(
        id: &str,
        environment: &str,
        parsed: &crate::check_parsers::ParsedCheckResult,
    ) -> FreshCheckObservationWrite {
        let mut write = observation(id, &format!("commit-{id}"), environment);
        write.exit_code = 1;
        write.verdict = "failed".to_string();
        write.selection = Some(parsed.selection.clone());
        write.target_results_json = Some(serde_json::to_string(parsed).unwrap());
        write.tests = parsed.tests.iter().map(CheckTestResultRow::from).collect();
        write
    }
    #[tokio::test]
    async fn a_stored_verdict_keeps_counts_and_non_passes_but_no_plain_pass() {
        use crate::check_parsers::ParsedCheckResult;
        let db = cache_db().await;
        let parsed = many_passes_result(2_000);
        let full = serde_json::to_string(&parsed).unwrap();
        assert!(full.len() > 250_000, "{} bytes", full.len());
        record_fresh_check_observation(db.clone(), red_observation("obs-slim", "env-a", &parsed))
            .unwrap();
        let mut legacy = test_result("project-a", "input-legacy", "rust");
        legacy.target_results_json = Some(full);
        store_check_result(db.clone(), legacy).unwrap();

        for input in ["input-rust", "input-legacy"] {
            let stored = db
                .query_one(
                    "SELECT target_results_json FROM check_result_cache WHERE input_hash = ?1",
                    (input.to_string(),),
                    |row| row.text(0),
                )
                .await
                .unwrap();
            assert!(stored.len() < 2_048, "{input}: {} bytes", stored.len());
            assert!(
                !stored.contains("passes_"),
                "{input}: a plain pass was kept"
            );
            let kept: ParsedCheckResult = serde_json::from_str(&stored).unwrap();
            assert_eq!((kept.passed, kept.failed, kept.skipped), (2_001, 1, 1));
            assert_eq!(kept.failures, parsed.failures);
            let ids: Vec<&str> = kept.tests.iter().map(|test| test.id.as_str()).collect();
            assert_eq!(
                ids,
                [
                    "cairn-core execution::cache::testing::breaks",
                    "cairn-core decide::flaky",
                    "cairn-core sandbox::nested"
                ],
                "{input}"
            );
            assert_eq!(
                kept.verdict_facts(),
                parsed.verdict_facts(),
                "{input}: every verdict surface reads the same facts"
            );
        }
    }
    #[tokio::test]
    async fn verdicts_stored_before_and_after_the_slim_shape_are_both_served() {
        use crate::cached_result_slimming::{slim_cached_results, SlimmingBudget};
        use crate::check_parsers::ParsedCheckResult;
        let db = cache_db().await;
        let parsed = many_passes_result(300);
        let full = serde_json::to_string(&parsed).unwrap();
        for (id, environment) in [("obs-before", "env-before"), ("obs-after", "env-after")] {
            record_fresh_check_observation(db.clone(), red_observation(id, environment, &parsed))
                .unwrap();
        }
        db.execute(
            "UPDATE check_result_cache SET target_results_json = ?1
              WHERE source_observation_id = 'obs-before'",
            params![full.as_str()],
        )
        .await
        .unwrap();

        let parsed = &parsed;
        let served = |environment: &'static str| {
            let db = db.clone();
            async move {
                let hit = get_exact_reusable_check_result(
                    db,
                    "project-a",
                    "rust",
                    "input-rust",
                    environment,
                    1,
                )
                .unwrap()
                .unwrap_or_else(|| panic!("{environment}: the verdict is served"));
                let json = hit.target_results_json.unwrap();
                let result: ParsedCheckResult = serde_json::from_str(&json).unwrap();
                assert_eq!(
                    result.verdict_facts(),
                    parsed.verdict_facts(),
                    "{environment}"
                );
                assert_eq!(result.failures, parsed.failures, "{environment}");
                json.len()
            }
        };
        assert_eq!(served("env-before").await, full.len());
        assert!(served("env-after").await < 2_048);

        let walk = slim_cached_results(
            &db,
            SlimmingBudget {
                pause: std::time::Duration::ZERO,
                ..SlimmingBudget::PRODUCTION
            },
        )
        .await
        .unwrap();
        assert_eq!((walk.rewritten, walk.completed), (1, true));
        assert!(served("env-before").await < 2_048);
        assert!(served("env-after").await < 2_048);
    }
    #[tokio::test]
    async fn reusable_observation_rejects_divergent_sealed_coordinate() {
        let db = cache_db().await;
        let mut write = observation("obs-divergent", "commit-sealed", "env-a");
        write.tree_hash = "tree-from-dirty-checkout".to_string();

        record_fresh_check_observation(db.clone(), write.clone())
            .expect_err("mixed sealed and loose coordinates must not become reusable evidence");
        write.reusable = false;
        record_fresh_check_observation(db, write)
            .expect_err("diagnostic InTree writes must also match their seal");
    }
    #[tokio::test]
    async fn an_observation_keeps_where_its_minutes_went() {
        use crate::check_parsers::CheckPhasePass;
        let db = cache_db().await;
        let mut write = observation("obs-phases", "commit-phases", "env-phases");
        write.duration_ms = 571_214;
        write.execution_warmth = Some("repositoryOnly".to_string());
        write.cell_origin = Some(ObservedCellOrigin {
            kind: "clone".to_string(),
            distance_files: Some(12),
            distance_crates: Some(3),
            class_age_ms: Some(840_000),
        });
        write.phases = Some(CheckPhases {
            origin: "executor".to_string(),
            setup_ms: 12_000,
            compile_ms: 408_000,
            test_ms: 149_735,
            doctest_ms: 0,
            publish_ms: 1_479,
            compiled_units: Some(37),
            passes: vec![CheckPhasePass {
                name: "full".to_string(),
                wall_ms: 557_735,
                compile_ms: 408_000,
                test_ms: 149_735,
                compiled_units: 37,
                local_units: None,
                compiled_crates: vec!["cairn-core".to_string()],
                summary_ms: Some(144_635),
            }],
        });
        write.build_jobs = Some(cairn_common::executor_protocol::BuildJobs {
            jobs: 4,
            ..cairn_common::executor_protocol::BuildJobs::new(8)
        });
        record_fresh_check_observation(db.clone(), write.clone()).unwrap();
        record_fresh_check_observation(db.clone(), write.clone()).unwrap();
        let held_lanes = db
            .query_opt_i64(
                "SELECT COUNT(*) FROM check_result_observations WHERE build_jobs = 4",
                (),
            )
            .await
            .unwrap();
        assert_eq!(held_lanes, Some(1));

        let mut divergent = write.clone();
        divergent.phases.as_mut().unwrap().test_ms += 1;
        record_fresh_check_observation(db.clone(), divergent).unwrap_err();

        let compile_share = db
            .query_opt_i64(
                "SELECT 100 * SUM(phase_compile_ms) / SUM(duration_ms)
                   FROM check_result_observations
                  WHERE phase_compile_ms IS NOT NULL AND executor_id = 'executor-1'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(compile_share, Some(71));

        let by_handle =
            get_check_result_observation_by_handle(db.clone(), "project-a", &write.public_handle)
                .unwrap()
                .unwrap();
        assert_eq!(by_handle.phases, write.phases);
        assert_eq!(
            by_handle.execution_warmth.as_deref(),
            Some("repositoryOnly")
        );
        assert_eq!(by_handle.cell_origin, write.cell_origin);
        assert_eq!(by_handle.build_jobs, write.build_jobs);
        let mut wider = write.clone();
        wider.build_jobs = Some(cairn_common::executor_protocol::BuildJobs::new(8));
        record_fresh_check_observation(db.clone(), wider).unwrap_err();
        let mut moved_cell = write.clone();
        moved_cell.cell_origin.as_mut().unwrap().distance_files = Some(13);
        record_fresh_check_observation(db.clone(), moved_cell).unwrap_err();
        let by_commit = get_check_result_observation(
            db.clone(),
            "project-a",
            "commit-phases",
            "rust",
            "env-phases",
            1,
            None,
            None,
            Some(10),
            0,
        )
        .unwrap()
        .unwrap();
        assert_eq!(by_commit.phases, write.phases);
        assert_eq!(by_commit.build_jobs, write.build_jobs);

        let unmeasured = observation("obs-unmeasured", "commit-unmeasured", "env-phases");
        record_fresh_check_observation(db.clone(), unmeasured.clone()).unwrap();
        let read =
            get_check_result_observation_by_handle(db, "project-a", &unmeasured.public_handle)
                .unwrap()
                .unwrap();
        assert_eq!(read.build_jobs, None);
        assert_eq!(
            (read.phases, read.execution_warmth, read.cell_origin),
            (None, None, None)
        );
    }
    #[tokio::test]
    async fn an_audited_observation_keeps_its_state_and_findings_queryable() {
        let db = cache_db().await;
        let mut write = observation("obs-audit", "commit-audit", "env-audit");
        write.plan_audit_state = Some("not-evaluated".to_string());
        write.plan_audit_note = Some("the allowlist did not parse".to_string());
        write.audit_findings.push(CheckAuditFindingRow {
            finding_id: "a.rs|wide-scan|events|aa".to_string(),
            status: "failed".to_string(),
            rule: "wide-scan".to_string(),
            table_name: "events".to_string(),
            file: "a.rs".to_string(),
            statement: "aa".to_string(),
            issue: None,
            known_shape: None,
            excerpt: Some("Rewind; Next".to_string()),
        });
        write.audit_findings.push(CheckAuditFindingRow {
            finding_id: "b.rs|range-past-blob|events|bb".to_string(),
            status: "reported".to_string(),
            rule: "range-past-blob".to_string(),
            table_name: "events".to_string(),
            file: "b.rs".to_string(),
            statement: "bb".to_string(),
            issue: None,
            known_shape: None,
            excerpt: None,
        });
        record_fresh_check_observation(db.clone(), write.clone()).unwrap();
        record_fresh_check_observation(db.clone(), write.clone()).unwrap();

        let projection = get_check_result_observation_by_handle(
            db.clone(),
            &write.project_id,
            &write.public_handle,
        )
        .unwrap()
        .expect("the observation is addressable by handle");
        assert_eq!(
            projection.plan_audit_state.as_deref(),
            Some("not-evaluated")
        );
        assert_eq!(
            projection.plan_audit_note.as_deref(),
            Some("the allowlist did not parse")
        );
        assert_eq!(
            projection.audit_findings,
            vec![write.audit_findings[0].clone()]
        );
        assert_eq!(projection.audit_reported, 1);
    }
    #[tokio::test]
    async fn a_recorded_run_stores_rows_only_for_what_did_not_plainly_pass() {
        let db = cache_db().await;
        let mut write = observation("obs-split", "commit-split", "env-split");
        write.verdict = "failed".into();
        write.exit_code = 100;
        write.reusable = false;
        let row = |id: &str, status: &str| CheckTestResultRow {
            test_id: id.to_string(),
            status: status.to_string(),
            duration_ms: Some(400),
            attempt_count: Some(1),
            failure_excerpt: None,
            skip_reason: None,
            declaration_source: None,
            flaky: false,
            started_offset_ms: Some(7),
            duration_approximate: false,
        };
        let plain = 40;
        write.tests = (0..plain)
            .map(|n| row(&format!("crate::pass_{n:02}"), "passed"))
            .collect();
        let kept = [
            CheckTestResultRow {
                failure_excerpt: Some("boom".into()),
                ..row("crate::z_fails", "failed")
            },
            CheckTestResultRow {
                skip_reason: Some("jj-unavailable".into()),
                duration_ms: None,
                started_offset_ms: None,
                ..row("crate::z_skips", "skipped")
            },
            CheckTestResultRow {
                flaky: true,
                attempt_count: Some(2),
                ..row("crate::z_flaky", "passed")
            },
        ];
        write.tests.extend(kept.iter().cloned());
        record_fresh_check_observation(db.clone(), write.clone()).unwrap();

        let rows = db
            .query_opt_i64(
                "SELECT COUNT(*) FROM check_test_results WHERE observation_id='obs-split'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            rows,
            Some(kept.len() as i64),
            "M rows, none for a plain pass"
        );
        let set = db
            .query_opt_i64(
                "SELECT passed FROM check_observation_passes WHERE observation_id='obs-split'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(set, Some(plain as i64), "one row holds the N plain passes");

        let loaded =
            get_check_result_observation_by_handle(db.clone(), "project-a", &write.public_handle)
                .unwrap()
                .unwrap();
        assert_eq!(
            loaded.persisted_counts,
            ObservationTestCounts {
                passed: plain + 1,
                failed: 1,
                skipped: 1,
                deferred: 0,
                self_skipped: 1
            }
        );
        assert_eq!(loaded.tests.len(), plain + kept.len());
        for test in &loaded.tests {
            match kept.iter().find(|kept| kept.test_id == test.test_id) {
                Some(kept) => assert_eq!(test, kept),
                None => {
                    assert_eq!(test.status, "passed");
                    assert!(test.duration_approximate);
                    let duration = test.duration_ms.unwrap();
                    assert!((380..=420).contains(&duration), "{duration} ms");
                }
            }
        }
        let passed_page = get_check_result_observation(
            db.clone(),
            "project-a",
            "commit-split",
            &write.check_name,
            "env-split",
            write.result_schema_version,
            Some("passed"),
            Some("pass_1"),
            Some(5),
            2,
        )
        .unwrap()
        .unwrap();
        assert_eq!(passed_page.test_total, 10, "pass_10 to pass_19");
        let names: Vec<&str> = passed_page
            .tests
            .iter()
            .map(|t| t.test_id.as_str())
            .collect();
        assert_eq!(
            names,
            [
                "crate::pass_12",
                "crate::pass_13",
                "crate::pass_14",
                "crate::pass_15",
                "crate::pass_16"
            ]
        );

        record_fresh_check_observation(db.clone(), write).unwrap();
    }
    #[tokio::test]
    async fn a_fast_tier_observation_keeps_its_deferrals_out_of_test_results() {
        let db = cache_db().await;
        let mut write = observation("obs-fast", "commit-fast", "env-fast");
        write.selection = Some("fast".to_string());
        write.deferred_count = 1;
        write.tests.push(CheckTestResultRow {
            test_id: "crate::slow".to_string(),
            status: "deferred".to_string(),
            duration_ms: Some(1_001),
            attempt_count: Some(1),
            failure_excerpt: None,
            skip_reason: None,
            declaration_source: None,
            flaky: false,
            started_offset_ms: None,
            duration_approximate: false,
        });
        record_fresh_check_observation(db.clone(), write.clone()).unwrap();
        record_fresh_check_observation(db.clone(), write.clone()).unwrap();

        let in_results = db
            .query_opt_i64(
                "SELECT COUNT(*) FROM check_test_results WHERE observation_id='obs-fast' AND test_id='crate::slow'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(in_results, Some(0), "a deferral is not a test result");
        let passed = db
            .query_opt_i64(
                "SELECT passed FROM check_observation_passes WHERE observation_id='obs-fast'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(passed, Some(1), "the plain pass is in the pass set");

        let by_handle =
            get_check_result_observation_by_handle(db.clone(), "project-a", &write.public_handle)
                .unwrap()
                .expect("the observation is citable by its handle");
        assert_eq!(by_handle.selection.as_deref(), Some("fast"));
        assert_eq!(by_handle.deferred_count, 1);
        assert_eq!(by_handle.persisted_counts.passed, 1);
        assert_eq!(by_handle.persisted_counts.deferred, 1);
        assert_eq!(by_handle.persisted_counts.total(), 2);
        let statuses: Vec<_> = by_handle
            .tests
            .iter()
            .map(|t| (t.test_id.as_str(), t.status.as_str()))
            .collect();
        assert_eq!(
            statuses,
            vec![("crate::passes", "passed"), ("crate::slow", "deferred")]
        );

        let deferred_page = get_check_result_observation(
            db.clone(),
            "project-a",
            "commit-fast",
            "rust",
            "env-fast",
            1,
            Some("deferred"),
            None,
            Some(10),
            0,
        )
        .unwrap()
        .expect("the commit coordinate resolves");
        assert_eq!(deferred_page.persisted_counts, by_handle.persisted_counts);
        assert_eq!(deferred_page.test_total, 1);
        assert_eq!(deferred_page.tests[0].test_id, "crate::slow");

        let error = db
            .execute_script(
                "INSERT INTO check_test_results(observation_id, test_id, status, flaky)
                 VALUES ('obs-fast', 'crate::slow', 'passed', 0);",
            )
            .await
            .expect_err("a deferred test cannot also pass");
        assert!(error.to_string().contains("deferred"), "{error}");
    }
    async fn coordinate_db() -> Arc<LocalDb> {
        let db = cairn_core_base::storage::migrated_test_db("job-branch-coordinate-test.db").await;
        db.execute_script(
            "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project-a', 'default', 'Project A', 'PA', '/tmp/project-a', 1, 1);
            INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
             VALUES ('t-thread', 'project-a', 'topic', 'active', 'none', 1, 1);
            INSERT INTO jobs(id, project_id, branch, status, uri_segment, node_name,
                             created_at, updated_at)
             VALUES ('job-issue', 'project-a', 'cairn/1-builder', 'running', 'builder',
                     'builder', 1, 1);
            INSERT INTO jobs(id, project_id, thread_id, status, uri_segment, node_name,
                             created_at, updated_at)
             VALUES ('job-thread', 'project-a', 't-thread', 'running', 'thread',
                     'thread', 1, 1);
            ",
        )
        .await
        .unwrap();
        Arc::new(db)
    }
    #[tokio::test]
    async fn a_branch_owning_job_yields_its_coordinate() {
        let db = coordinate_db().await;

        let coordinate = job_branch_coordinate(&db, "job-issue")
            .await
            .expect("a job that owns a branch has a coordinate");
        assert_eq!(coordinate.branch, "cairn/1-builder");
        assert_eq!(coordinate.repository, "/tmp/project-a");
    }
    #[tokio::test]
    async fn a_thread_session_is_branchless_rather_than_missing() {
        let db = coordinate_db().await;

        let error = job_branch_coordinate(&db, "job-thread")
            .await
            .expect_err("a thread session owns no branch");
        assert_eq!(
            error,
            JobLogicalHeadError::Branchless {
                job_id: "job-thread".to_string(),
                thread_owned: true,
            }
        );
    }
    #[tokio::test]
    async fn a_branchless_job_without_an_owner_is_not_called_a_thread() {
        let db = coordinate_db().await;
        db.execute_script(
            "INSERT INTO jobs(id, project_id, status, uri_segment, node_name,
                              created_at, updated_at)
              VALUES ('job-orphan', 'project-a', 'running', 'node', 'node', 1, 1);",
        )
        .await
        .unwrap();

        let error = job_branch_coordinate(&db, "job-orphan")
            .await
            .expect_err("a job with no branch has no coordinate");
        assert_eq!(
            error,
            JobLogicalHeadError::Branchless {
                job_id: "job-orphan".to_string(),
                thread_owned: false,
            }
        );
    }
    #[tokio::test]
    async fn an_absent_job_is_named_as_missing() {
        let db = coordinate_db().await;

        let error = job_branch_coordinate(&db, "job-nowhere")
            .await
            .expect_err("no job carries this id");
        assert_eq!(
            error,
            JobLogicalHeadError::MissingJob {
                job_id: "job-nowhere".to_string(),
            }
        );
    }
    #[tokio::test]
    async fn a_rerun_lane_persists_its_flaky_and_repeat_failures_with_both_attempts() {
        use crate::check_evidence::{
            reconcile_evidence, rerun_fixture, EvidenceClass, EvidenceInputs,
        };
        let db = cache_db().await;
        let parsed = crate::check_parsers::parse_check_output(
            "bun run test:rust",
            &rerun_fixture::lane_output(&rerun_fixture::artifact(2)),
        )
        .unwrap();
        let mut write = observation("obs-rerun", "commit-rerun", "env-rerun");
        write.selection = Some("full".to_string());
        write.verdict = "failed".into();
        write.exit_code = 100;
        write.reusable = false;
        write.target_results_json = Some(serde_json::to_string(&parsed).unwrap());
        write.tests = parsed.tests.iter().map(CheckTestResultRow::from).collect();
        record_fresh_check_observation(db.clone(), write.clone()).unwrap();

        for (id, status, flaky) in [
            (rerun_fixture::FLAKY, "passed", 1),
            (rerun_fixture::FAILS, "failed", 0),
        ] {
            let stored = db
                .query_opt_i64(
                    "SELECT COUNT(*) FROM check_test_results WHERE observation_id='obs-rerun' AND test_id=?1 AND status=?2 AND flaky=?3 AND attempt_count=2",
                    (id, status, flaky),
                )
                .await
                .unwrap();
            assert_eq!(
                stored,
                Some(1),
                "{id} is stored {status}, flaky={flaky}, on attempt 2"
            );
        }
        let projection =
            get_check_result_observation_by_handle(db.clone(), "project-a", &write.public_handle)
                .unwrap()
                .unwrap();
        let evidence = reconcile_evidence(EvidenceInputs {
            parsed: projection.verdict_result.as_ref(),
            failure_kind: projection.failure_kind.as_deref(),
            expects_enumeration: Some(true),
            persisted: Some(&projection.persisted_counts),
            reused_from: None,
            retained_tally_mismatch: None,
        });
        assert_eq!(evidence.class, EvidenceClass::Accounted, "{evidence:#?}");
        assert!(evidence.findings.is_empty());
    }

    #[tokio::test]
    async fn an_observation_read_reconciles_its_accounting_against_the_stored_rows() {
        use crate::check_evidence::{reconcile_evidence, EvidenceClass, EvidenceInputs};
        let db = cache_db().await;
        let artifact = serde_json::json!({
            "schemaVersion": 1, "parser": "nextest", "complete": true, "selection": "full",
            "undeclaredSkips": 0,
            "tests": [
                {"id": "crate::passes", "status": "passed", "attempts": 1, "retried": false, "flaky": false},
                {"id": "crate::also", "status": "passed", "attempts": 1, "retried": false, "flaky": false},
            ],
            "accounting": {
                "version": 1,
                "inventory": {"state": "unavailable", "reason": "nextest enumerates at run time"},
                "passes": [{
                    "pass": "full", "processes": 1, "started": 2,
                    "enumerated": {"passed": 2, "failed": 0, "skipped": 0, "deferred": 0},
                    "unresolved": 0, "unresolvedIds": [],
                    "runner": {"source": "nextest-summary", "total": 2, "passed": 2, "failed": 0, "skipped": 0, "timedOut": 0},
                    "runnerReconciled": true
                }],
                "transfers": {"selfSkips": 0, "ledgerOnlySkips": 0, "tierOverlap": 0},
                "final": {"passed": 2, "failed": 0, "skipped": 0, "deferred": 0, "rows": 2, "duplicateIds": 0}
            }
        });
        let parsed = crate::check_parsers::parse_check_output(
            "bun run test:rust",
            &format!(
                "{}{artifact}",
                cairn_fleet::check_declaration::RESULT_ARTIFACT_JSON_MARKER
            ),
        )
        .unwrap();
        let row = |id: &str| CheckTestResultRow {
            test_id: id.to_string(),
            status: "passed".to_string(),
            duration_ms: Some(1),
            attempt_count: Some(1),
            failure_excerpt: None,
            skip_reason: None,
            declaration_source: None,
            flaky: false,
            started_offset_ms: None,
            duration_approximate: false,
        };
        let mut whole = observation("obs-accounted", "commit-accounted", "env-accounted");
        whole.selection = Some("full".to_string());
        whole.target_results_json = Some(serde_json::to_string(&parsed).unwrap());
        whole.tests = vec![row("crate::also"), row("crate::passes")];
        let mut short = observation("obs-short", "commit-short", "env-short");
        short.selection = whole.selection.clone();
        short.target_results_json = whole.target_results_json.clone();
        short.tests = vec![row("crate::passes")];
        let mut flipped = observation("obs-flipped", "commit-flipped", "env-flipped");
        flipped.selection = whole.selection.clone();
        flipped.target_results_json = whole.target_results_json.clone();
        flipped.tests = vec![
            CheckTestResultRow {
                status: "failed".to_string(),
                ..row("crate::also")
            },
            row("crate::passes"),
        ];
        for write in [&whole, &short, &flipped] {
            record_fresh_check_observation(db.clone(), write.clone()).unwrap();
        }

        let classify = |handle: &str| {
            let projection =
                get_check_result_observation_by_handle(db.clone(), "project-a", handle)
                    .unwrap()
                    .unwrap();
            let accounting = projection
                .verdict_result
                .as_ref()
                .and_then(|parsed| parsed.accounting.as_ref())
                .is_some();
            let evidence = reconcile_evidence(EvidenceInputs {
                parsed: projection.verdict_result.as_ref(),
                failure_kind: projection.failure_kind.as_deref(),
                expects_enumeration: None,
                persisted: Some(&projection.persisted_counts),
                reused_from: None,
                retained_tally_mismatch: None,
            });
            (accounting, evidence)
        };
        let (accounting, evidence) = classify(&whole.public_handle);
        assert!(accounting, "the compact column keeps the accounting");
        assert_eq!(evidence.class, EvidenceClass::Accounted, "{evidence:#?}");
        assert_eq!((evidence.ingested, evidence.persisted), (Some(2), Some(2)));

        let (_, evidence) = classify(&short.public_handle);
        assert_eq!(evidence.class, EvidenceClass::LostEvidence, "{evidence:#?}");
        assert_eq!((evidence.ingested, evidence.persisted), (Some(2), Some(1)));

        let (_, evidence) = classify(&flipped.public_handle);
        assert_eq!(evidence.class, EvidenceClass::Incomplete, "{evidence:#?}");
        assert_eq!((evidence.ingested, evidence.persisted), (Some(2), Some(2)));
        assert!(evidence
            .findings
            .iter()
            .any(|finding| finding.contains("status by status")));
    }
    #[tokio::test]
    async fn a_non_cairn_projects_printed_reports_persist_every_row() {
        use crate::check_evidence::{reconcile_evidence, EvidenceInputs};
        use crate::check_parsers::parse_check_output;
        let db = cache_db().await;
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES ('arb', 'default', 'arb', 'ARB', '/tmp/arb', 1, 1);",
        )
        .await
        .unwrap();
        let reports = [
            (
                "cargo-test",
                "cargo test --test schema",
                "running 2 tests\ntest the_committed_schema_is_the_derived_one ... ok\ntest the_schema_names_its_root_and_definitions ... ok\n\ntest result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.03s\n\n\n\nstderr:\n   Compiling arbiter v0.1.0 (/slot)\n     Running tests/schema.rs (target/debug/deps/schema-3f589f9331f9e383)\n",
            ),
            (
                "nextest",
                "cargo nextest run",
                "        PASS [   0.004s] (1/3) arbiter tests::a\n        PASS [   0.004s] (2/3) arbiter tests::b\n        FAIL [   0.004s] (3/3) arbiter tests::c\n     Summary [   0.010s] 3 tests run: 2 passed, 1 failed, 0 skipped\n        FAIL [   0.004s] (3/3) arbiter tests::c\nerror: test run failed\n",
            ),
            (
                "vitest",
                "bunx vitest run --reporter=verbose",
                " ✓ src/a.test.ts > a > works 1ms\n × src/a.test.ts > a > breaks 2ms\n   → expected 1 to be 2\n ↓ src/a.test.ts > a > later\n\n Test Files  1 failed (1)\n      Tests  1 failed | 1 passed | 1 skipped (3)\n",
            ),
        ];
        for (name, command, output) in reports {
            let parsed = parse_check_output(command, output).unwrap();
            assert!(parsed.complete && !parsed.tests.is_empty(), "{name}");
            let mut write =
                observation(&format!("obs-arb-{name}"), &format!("c-{name}"), "env-arb");
            write.project_id = "arb".to_string();
            write.check_name = name.to_string();
            write.exit_code = i32::from(parsed.failed > 0);
            write.verdict = if parsed.failed > 0 {
                "failed"
            } else {
                "passed"
            }
            .to_string();
            write.target_results_json = Some(serde_json::to_string(&parsed).unwrap());
            write.tests = parsed.tests.iter().map(CheckTestResultRow::from).collect();
            record_fresh_check_observation(db.clone(), write.clone()).unwrap();

            let projection =
                get_check_result_observation_by_handle(db.clone(), "arb", &write.public_handle)
                    .unwrap()
                    .unwrap();
            let stored: Vec<&str> = projection
                .tests
                .iter()
                .map(|t| t.test_id.as_str())
                .collect();
            let mut expected: Vec<&str> = parsed.tests.iter().map(|t| t.id.as_str()).collect();
            expected.sort();
            assert_eq!(stored, expected, "{name}: every test reads back");
            let evidence = reconcile_evidence(EvidenceInputs {
                parsed: projection.verdict_result.as_ref(),
                failure_kind: projection.failure_kind.as_deref(),
                expects_enumeration: None,
                persisted: Some(&projection.persisted_counts),
                reused_from: None,
                retained_tally_mismatch: None,
            });
            let rows = Some(parsed.tests.len());
            assert_eq!(
                (evidence.ingested, evidence.persisted),
                (rows, rows),
                "{name}"
            );
            assert!(evidence.findings.is_empty(), "{name}: {evidence:#?}");
            assert!(projection.complete && projection.reusable, "{name}");
        }
    }
    #[tokio::test]
    async fn rows_the_store_cannot_hold_revoke_the_authority_reuse_reads() {
        let db = cache_db().await;
        let claimed = r#"{"parser":"bun-test","complete":true,"selection":"unknown","passed":6,"failed":0,"skipped":0,"failures":[]}"#;
        let row = |id: String| CheckTestResultRow {
            test_id: id,
            status: "passed".to_string(),
            duration_ms: None,
            attempt_count: Some(1),
            failure_excerpt: None,
            skip_reason: None,
            declaration_source: None,
            flaky: false,
            started_offset_ms: None,
            duration_approximate: false,
        };
        let title = "seed guards > rejects unsafe configuration";
        let mut collided = observation("obs-collided", "commit-collided", "env-collided");
        collided.check_name = "api".to_string();
        collided.target_results_json = Some(claimed.to_string());
        collided.tests = (0..6).map(|_| row(title.to_string())).collect();
        let mut distinct = observation("obs-distinct", "commit-distinct", "env-distinct");
        distinct.check_name = "api".to_string();
        distinct.target_results_json = Some(claimed.to_string());
        distinct.tests = (1..=6).map(|n| row(format!("{title} (#{n})"))).collect();
        for write in [&collided, &distinct] {
            record_fresh_check_observation(db.clone(), write.clone()).unwrap();
        }

        let reusable = |environment: &str| {
            get_reusable_check_observation_id(
                db.clone(),
                "project-a",
                "api",
                "input-rust",
                environment,
                1,
            )
            .unwrap()
        };
        assert_eq!(reusable("env-collided"), None);
        assert_eq!(reusable("env-distinct").as_deref(), Some("obs-distinct"));

        let recorded = db
            .query_all(
                "SELECT complete, reusable, non_reusable_reason FROM check_result_observations
                  WHERE id='obs-collided'",
                (),
                |row| Ok((row.i64(0)?, row.i64(1)?, row.text(2)?)),
            )
            .await
            .unwrap();
        let (complete, reusable, reason) = recorded[0].clone();
        assert_eq!((complete, reusable), (0, 0));
        assert!(
            reason
                .starts_with("evidence is lost evidence: the store holds 1 rows; ingestion kept 6"),
            "{reason}"
        );

        record_fresh_check_observation(db.clone(), collided).unwrap();
    }
    async fn streak_of(db: &Arc<LocalDb>, hash: &str, check_name: &str) -> i64 {
        list_check_results(db.clone(), "project-a", hash)
            .unwrap()
            .into_iter()
            .find(|row| row.check_name == check_name)
            .expect("the triple must have a stored row")
            .infra_failure_streak
    }
    fn suppressed(db: &Arc<LocalDb>, check_name: &str, input_hash: &str) -> bool {
        get_suppressed_check_result(
            db.clone(),
            "project-a",
            check_name,
            input_hash,
            &InfraScopes::head_only("job-test", "commit-test"),
        )
        .unwrap()
        .is_some()
    }
    fn evaluate_infra_failure(db: &Arc<LocalDb>, check_name: &str, input_hash: &str) -> bool {
        match claim_check_execution(
            db.clone(),
            "project-a",
            check_name,
            input_hash,
            &InfraScopes::head_only("job-test", "commit-test"),
        )
        .unwrap()
        {
            CheckExecutionClaim::Suppressed(_) => false,
            CheckExecutionClaim::Clear { .. } => {
                store_check_result(
                    db.clone(),
                    failing_result("project-a", input_hash, check_name, Some("infrastructure")),
                )
                .unwrap();
                true
            }
        }
    }
    fn drive_to_bound(db: &Arc<LocalDb>, check_name: &str, input_hash: &str) {
        drive_scope_to_bound(db, check_name, input_hash, "job-test", "commit-test");
    }
    fn drive_scope_to_bound(
        db: &Arc<LocalDb>,
        check_name: &str,
        input_hash: &str,
        job_id: &str,
        commit_sha: &str,
    ) {
        for _ in 1..=OBSERVED_INFRA_FAILURE_BOUND {
            assert!(matches!(
                claim_check_execution(
                    db.clone(),
                    "project-a",
                    check_name,
                    input_hash,
                    &InfraScopes::head_only(job_id, commit_sha),
                )
                .unwrap(),
                CheckExecutionClaim::Clear { .. }
            ));
            let mut failure =
                failing_result("project-a", input_hash, check_name, Some("infrastructure"));
            failure.environment_fingerprint = infra_suppression_scope(job_id, commit_sha);
            store_check_result(db.clone(), failure).unwrap();
        }
    }
    fn drive_domain_to_bound(
        db: &Arc<LocalDb>,
        check_name: &str,
        input_hash: &str,
        scopes: &InfraScopes,
        write_scope: &str,
    ) {
        for _ in 1..=OBSERVED_INFRA_FAILURE_BOUND {
            assert!(matches!(
                claim_check_execution(db.clone(), "project-a", check_name, input_hash, scopes)
                    .unwrap(),
                CheckExecutionClaim::Clear { .. }
            ));
            let mut failure =
                failing_result("project-a", input_hash, check_name, Some("infrastructure"));
            failure.environment_fingerprint = write_scope.to_string();
            store_check_result(db.clone(), failure).unwrap();
        }
    }
    fn platform_scopes(platforms: &[&str]) -> InfraScopes {
        let platforms: Vec<String> = platforms.iter().map(|os| os.to_string()).collect();
        InfraScopes {
            platform_heads: InfraScopes::platform_heads_for("job-test", "commit-test", &platforms),
            ..InfraScopes::head_only("job-test", "commit-test")
        }
    }
    #[tokio::test]
    async fn stalls_are_bounded_per_platform() {
        let db = cache_db().await;
        let scopes = platform_scopes(&["linux", "macos"]);
        let macos = scopes.scope_for(InfraRepairDomain::HeadOnPlatform, None, Some("macos"));
        drive_domain_to_bound(&db, "rust", "input-a", &scopes, &macos);

        let claim =
            claim_check_execution(db.clone(), "project-a", "rust", "input-a", &scopes).unwrap();
        let CheckExecutionClaim::Clear {
            avoid_platforms, ..
        } = claim
        else {
            panic!("one bounded platform must not suppress the request: {claim:?}");
        };
        assert_eq!(avoid_platforms, vec!["macos".to_string()]);
        assert!(
            get_suppressed_check_result(db.clone(), "project-a", "rust", "input-a", &scopes)
                .unwrap()
                .is_none()
        );

        let linux = scopes.scope_for(InfraRepairDomain::HeadOnPlatform, None, Some("linux"));
        let mut failure = failing_result("project-a", "input-a", "rust", Some("infrastructure"));
        failure.environment_fingerprint = linux.clone();
        store_check_result(db.clone(), failure).unwrap();
        for _ in 1..OBSERVED_INFRA_FAILURE_BOUND {
            assert!(matches!(
                claim_check_execution(db.clone(), "project-a", "rust", "input-a", &scopes).unwrap(),
                CheckExecutionClaim::Clear { .. }
            ));
            let mut failure =
                failing_result("project-a", "input-a", "rust", Some("infrastructure"));
            failure.environment_fingerprint = linux.clone();
            store_check_result(db.clone(), failure).unwrap();
        }
        let CheckExecutionClaim::Suppressed(suppressed) =
            claim_check_execution(db.clone(), "project-a", "rust", "input-a", &scopes).unwrap()
        else {
            panic!("every platform bounded suppresses the request");
        };
        assert_eq!(suppressed.domain, InfraRepairDomain::HeadOnPlatform);
        let platforms: Vec<_> = suppressed
            .scopes
            .iter()
            .map(|scope| scope.platform.as_deref())
            .collect();
        assert_eq!(platforms, vec![Some("linux"), Some("macos")]);
    }
    #[test]
    fn a_qualified_platform_head_is_charged_only_by_its_architecture() {
        let scopes = platform_scopes(&["linux/x86_64", "macos"]);
        let charged =
            |platform| scopes.scope_for(InfraRepairDomain::HeadOnPlatform, None, Some(platform));
        assert_eq!(
            charged("linux/x86_64"),
            infra_platform_head_scope("job-test", "commit-test", "linux/x86_64")
        );
        assert_eq!(charged("linux/aarch64"), scopes.head);
        assert_eq!(
            charged("macos/aarch64"),
            infra_platform_head_scope("job-test", "commit-test", "macos")
        );
    }
    #[test]
    fn a_platform_head_is_charged_and_cleared_only_by_its_own_platform() {
        let head_only = InfraScopes::head_only("job-test", "commit-test");
        assert_eq!(
            head_only.scope_for(InfraRepairDomain::HeadOnPlatform, None, Some("macos")),
            head_only.head
        );
        let scopes = platform_scopes(&["linux", "macos"]);
        assert_eq!(
            scopes.scope_for(InfraRepairDomain::HeadOnPlatform, None, Some("windows")),
            scopes.head,
            "a platform the request does not count is not a counter to charge"
        );
        assert_eq!(
            scopes.verdict_scopes(None, Some("linux")),
            vec![
                scopes.head.clone(),
                infra_platform_head_scope("job-test", "commit-test", "linux"),
            ]
        );
    }
    fn machine_scopes(commit: &str, machines: &[(&str, &str)]) -> InfraScopes {
        InfraScopes {
            head: infra_suppression_scope("job-test", commit),
            fleet: Some(infra_fleet_scope("healthy-fleet")),
            environments: machines
                .iter()
                .map(|(id, digest)| ((*id).to_string(), infra_env_scope(digest)))
                .collect(),
            platform_heads: Vec::new(),
            fleet_blind: Vec::new(),
            lane_breaker: false,
        }
    }
    async fn fleet_streak(db: &Arc<LocalDb>, input_hash: &str, digest: &str) -> i64 {
        let scope = infra_fleet_scope(digest);
        let input_hash = input_hash.to_string();
        db.read(move |conn| {
            let scope = scope.clone();
            let input_hash = input_hash.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT infra_failure_streak FROM check_result_cache
                          WHERE input_hash = ?1 AND environment_fingerprint = ?2",
                        (input_hash.as_str(), scope.as_str()),
                    )
                    .await?;
                Ok(rows.next().await?.map_or(0, |row| row.i64(0).unwrap_or(0)))
            })
        })
        .await
        .unwrap()
    }
    #[tokio::test]
    async fn an_avoided_environment_stays_avoided_across_commits() {
        let db = cache_db().await;
        let fleet = |commit: &str| {
            machine_scopes(
                commit,
                &[("machine-a", "a-broken"), ("machine-b", "b-healthy")],
            )
        };
        drive_domain_to_bound(
            &db,
            "rust",
            "ih-rust",
            &fleet("commit-a"),
            &infra_env_scope("a-broken"),
        );

        for commit in ["commit-a", "commit-b"] {
            let claim =
                claim_check_execution(db.clone(), "project-a", "rust", "ih-rust", &fleet(commit))
                    .unwrap();
            let CheckExecutionClaim::Clear { avoid, .. } = claim else {
                panic!("{commit}: a healthy machine remains, so the check must still run");
            };
            assert_eq!(
                avoid,
                vec!["machine-a".to_string()],
                "{commit}: the broken machine stays avoided; a commit is not its repair"
            );
        }

        let repaired = machine_scopes(
            "commit-b",
            &[("machine-a", "a-repaired"), ("machine-b", "b-healthy")],
        );
        let claim = claim_check_execution(db, "project-a", "rust", "ih-rust", &repaired).unwrap();
        let CheckExecutionClaim::Clear { avoid, .. } = claim else {
            panic!("a repaired machine must be usable again");
        };
        assert!(
            avoid.is_empty(),
            "a changed repair identity hands the machine a fresh budget"
        );
    }
    #[tokio::test]
    async fn a_healthy_machines_verdict_does_not_certify_a_broken_one() {
        let db = cache_db().await;
        let fleet = machine_scopes(
            "commit-test",
            &[("machine-a", "a-broken"), ("machine-b", "b-healthy")],
        );
        drive_domain_to_bound(
            &db,
            "rust",
            "input-rust",
            &fleet,
            &infra_env_scope("a-broken"),
        );

        let cleared = fleet.verdict_scopes(Some("machine-b"), None);
        assert_eq!(
            cleared,
            vec![
                fleet.head.clone(),
                infra_fleet_scope("healthy-fleet"),
                infra_env_scope("b-healthy"),
            ],
            "a verdict clears this head, the capability set that took it, and the machine it ran on"
        );

        let mut pass = observation("obs-b-pass", "commit-test", "executor-environment");
        pass.job_id = Some("job-test".to_string());
        pass.infra_reset_scopes = cleared;
        record_fresh_check_observation(db.clone(), pass).unwrap();

        let claim = claim_check_execution(db, "project-a", "rust", "input-rust", &fleet).unwrap();
        let CheckExecutionClaim::Clear { avoid, .. } = claim else {
            panic!("the check still runs; it is one machine that is broken");
        };
        assert_eq!(
            avoid,
            vec!["machine-a".to_string()],
            "B passing must leave A's counter and its avoidance exactly where they were"
        );
    }
    #[tokio::test]
    async fn every_eligible_environment_suppressed_refuses_the_check() {
        let db = cache_db().await;
        let fleet = machine_scopes(
            "commit-test",
            &[("machine-a", "a-broken"), ("machine-b", "b-broken")],
        );
        drive_domain_to_bound(&db, "rust", "ih-rust", &fleet, &infra_env_scope("a-broken"));
        for _ in 1..=OBSERVED_INFRA_FAILURE_BOUND {
            let claim =
                claim_check_execution(db.clone(), "project-a", "rust", "ih-rust", &fleet).unwrap();
            assert!(matches!(claim, CheckExecutionClaim::Clear { .. }));
            let mut failure =
                failing_result("project-a", "ih-rust", "rust", Some("infrastructure"));
            failure.environment_fingerprint = infra_env_scope("b-broken");
            store_check_result(db.clone(), failure).unwrap();
        }

        let claim = claim_check_execution(db, "project-a", "rust", "ih-rust", &fleet).unwrap();
        let CheckExecutionClaim::Suppressed(suppressed) = claim else {
            panic!("with no clear machine left there is nowhere to place the check");
        };
        assert_eq!(suppressed.domain, InfraRepairDomain::Environment);
        let named: Vec<Option<String>> = suppressed
            .scopes
            .iter()
            .map(|scope| scope.executor_id.clone())
            .collect();
        assert_eq!(
            named,
            vec![Some("machine-a".to_string()), Some("machine-b".to_string())],
            "the refusal names every machine, because each one is a separate repair"
        );
    }
    #[tokio::test]
    async fn a_fleet_defect_stays_suppressed_across_commits_and_base_advances() {
        let db = cache_db().await;
        let digest = "no-windows-machine";
        for commit in ["commit-1", "commit-2", "commit-3"] {
            assert!(die_against_fleet(
                &db,
                "executor-windows-check",
                "ih-windows",
                commit,
                digest,
                false,
            ));
        }

        for commit in ["commit-a", "commit-b"] {
            let claim = claim_check_execution(
                db.clone(),
                "project-a",
                "executor-windows-check",
                "ih-windows",
                &fleet_scopes(commit, digest),
            )
            .unwrap();
            let CheckExecutionClaim::Suppressed(suppressed) = claim else {
                panic!("{commit} must not re-arm a defect no commit repairs");
            };
            assert_eq!(suppressed.domain, InfraRepairDomain::Fleet);
        }

        assert!(
            matches!(
                claim_check_execution(
                    db,
                    "project-a",
                    "executor-windows-check",
                    "ih-windows",
                    &fleet_scopes("commit-b", "one-windows-machine"),
                )
                .unwrap(),
                CheckExecutionClaim::Clear { .. }
            ),
            "a changed capability set must hand the check a fresh budget"
        );
    }
    #[tokio::test]
    async fn a_transient_failure_bounds_only_its_own_head() {
        let db = cache_db().await;
        let digest = "healthy-fleet";
        drive_domain_to_bound(
            &db,
            "rust",
            "ih-rust",
            &fleet_scopes("commit-a", digest),
            &infra_suppression_scope("job-test", "commit-a"),
        );

        let claim = claim_check_execution(
            db.clone(),
            "project-a",
            "rust",
            "ih-rust",
            &fleet_scopes("commit-a", digest),
        )
        .unwrap();
        let CheckExecutionClaim::Suppressed(suppressed) = claim else {
            panic!("the head that spent the budget must be refused");
        };
        assert_eq!(suppressed.domain, InfraRepairDomain::Head);

        assert!(
            matches!(
                claim_check_execution(
                    db,
                    "project-a",
                    "rust",
                    "ih-rust",
                    &fleet_scopes("commit-b", digest),
                )
                .unwrap(),
                CheckExecutionClaim::Clear { .. }
            ),
            "a transient failure leaves the fleet counter at zero, so the next head runs"
        );
    }
    #[tokio::test]
    async fn retries_of_one_commit_count_once_against_the_fleet() {
        let db = cache_db().await;
        let digest = "fedora-blind";
        for attempt in 0..5 {
            assert!(
                die_against_fleet(&db, "workspace-compile", "ih-ws", "commit-a", digest, false),
                "attempt {attempt} of one head is never refused by the fleet counter"
            );
        }
        assert_eq!(
            fleet_streak(&db, "ih-ws", digest).await,
            1,
            "five deaths of one head are one arm cycle"
        );
    }
    #[tokio::test]
    async fn three_commits_dying_against_one_fleet_suppress_it() {
        let db = cache_db().await;
        let digest = "no-windows-machine";
        for (index, commit) in ["commit-a", "commit-b", "commit-c"].iter().enumerate() {
            assert!(die_against_fleet(
                &db,
                "executor-windows-check",
                "ih-windows",
                commit,
                digest,
                false,
            ));
            if index + 1 < OBSERVED_INFRA_FAILURE_BOUND as usize {
                assert!(die_against_fleet(
                    &db,
                    "executor-windows-check",
                    "ih-windows",
                    commit,
                    digest,
                    false,
                ));
            }
            assert_eq!(
                fleet_streak(&db, "ih-windows", digest).await,
                (index + 1) as i64
            );
        }
        let claim = claim_check_execution(
            db,
            "project-a",
            "executor-windows-check",
            "ih-windows",
            &fleet_scopes("commit-d", digest),
        )
        .unwrap();
        let CheckExecutionClaim::Suppressed(suppressed) = claim else {
            panic!("three heads dying against one fleet must suppress the lane");
        };
        assert_eq!(suppressed.domain, InfraRepairDomain::Fleet);
        assert_eq!(suppressed.streak(), OBSERVED_INFRA_FAILURE_BOUND);
    }
    #[tokio::test]
    async fn a_transient_death_inside_its_grace_counts_toward_nothing() {
        let db = cache_db().await;
        let digest = "fedora-blind";
        for commit in ["commit-a", "commit-b", "commit-c", "commit-d"] {
            assert!(die_against_fleet(
                &db,
                "workspace-compile",
                "ih-ws",
                commit,
                digest,
                true,
            ));
        }
        assert_eq!(fleet_streak(&db, "ih-ws", digest).await, 0);
        assert!(get_suppressed_check_result(
            db.clone(),
            "project-a",
            "workspace-compile",
            "ih-ws",
            &fleet_scopes("commit-e", digest),
        )
        .unwrap()
        .is_none());
    }
    #[test]
    fn an_unaddressable_domain_narrows_to_the_head_scope() {
        let head_only = InfraScopes::head_only("job-test", "commit-test");
        let head = infra_suppression_scope("job-test", "commit-test");
        assert_eq!(
            head_only.scope_for(InfraRepairDomain::Fleet, None, None),
            head
        );
        assert_eq!(
            head_only.scope_for(InfraRepairDomain::Environment, Some("machine-a"), None),
            head
        );

        let with_machine = InfraScopes {
            environments: vec![("machine-a".to_string(), infra_env_scope("digest-a"))],
            ..head_only.clone()
        };
        assert_eq!(
            with_machine.scope_for(InfraRepairDomain::Environment, Some("machine-a"), None),
            infra_env_scope("digest-a")
        );
        assert_eq!(
            with_machine.scope_for(InfraRepairDomain::Environment, Some("machine-b"), None),
            head,
            "a machine this scope set does not address is not a counter to charge"
        );
    }
    #[tokio::test]
    async fn consecutive_infrastructure_failures_suppress_the_triple_at_the_bound() {
        let db = cache_db().await;
        for attempt in 1..=OBSERVED_INFRA_FAILURE_BOUND {
            assert!(
                evaluate_infra_failure(&db, "rust", "ih-rust"),
                "attempt {attempt} must still be admitted — stopping early would \
                 strip a transient failure of its retries"
            );
            assert_eq!(
                streak_of(&db, "ih-rust", "rust").await,
                attempt,
                "attempt {attempt} must advance the counter by exactly one"
            );
            assert_eq!(
                suppressed(&db, "rust", "ih-rust"),
                attempt >= OBSERVED_INFRA_FAILURE_BOUND,
                "suppression must begin at the bound and not before it"
            );
        }
        assert!(
            !evaluate_infra_failure(&db, "rust", "ih-rust"),
            "the evaluation after the bound must not execute"
        );

        assert!(get_check_result(db.clone(), "project-a", "rust", "ih-rust")
            .unwrap()
            .is_none());
    }
    #[tokio::test]
    async fn a_new_head_rearms_a_head_scoped_suppression() {
        let db = cache_db().await;
        drive_to_bound(&db, "rust", "ih-rust");

        assert!(matches!(
            claim_check_execution(
                db.clone(),
                "project-a",
                "rust",
                "ih-rust",
                &InfraScopes::head_only("job-test", "commit-after-repair"),
            )
            .unwrap(),
            CheckExecutionClaim::Clear { .. }
        ));
        assert!(
            get_suppressed_check_result(
                db.clone(),
                "project-a",
                "rust",
                "ih-rust",
                &InfraScopes::head_only("job-test", "commit-after-repair"),
            )
            .unwrap()
            .is_none(),
            "the repaired head must never inherit the old head's diagnostic"
        );

        let mut repaired = test_result("project-a", "tree-after-repair", "rust");
        repaired.input_hash = "ih-rust".to_string();
        store_check_result(db.clone(), repaired).unwrap();
        assert!(
            get_check_result(db, "project-a", "rust", "ih-rust")
                .unwrap()
                .is_some(),
            "the admitted lane must be able to replace suppression with a real verdict"
        );
    }
    #[tokio::test]
    async fn overlapping_heads_cannot_reset_or_overwrite_each_other() {
        let db = cache_db().await;
        drive_to_bound(&db, "rust", "ih-rust");

        assert!(matches!(
            claim_check_execution(
                db.clone(),
                "project-a",
                "rust",
                "ih-rust",
                &InfraScopes::head_only("job-test", "commit-new"),
            )
            .unwrap(),
            CheckExecutionClaim::Clear { .. }
        ));

        let mut late_old = failing_result("project-a", "ih-rust", "rust", Some("infrastructure"));
        late_old.output_tail = "old-head diagnostic".to_string();
        store_check_result(db.clone(), late_old).unwrap();

        for attempt in 1..=OBSERVED_INFRA_FAILURE_BOUND {
            if attempt > 1 {
                assert!(matches!(
                    claim_check_execution(
                        db.clone(),
                        "project-a",
                        "rust",
                        "ih-rust",
                        &InfraScopes::head_only("job-test", "commit-new"),
                    )
                    .unwrap(),
                    CheckExecutionClaim::Clear { .. }
                ));
            }
            let mut failure =
                failing_result("project-a", "ih-rust", "rust", Some("infrastructure"));
            failure.environment_fingerprint = infra_suppression_scope("job-test", "commit-new");
            failure.output_tail = "new-head diagnostic".to_string();
            store_check_result(db.clone(), failure).unwrap();
        }

        assert!(matches!(
            claim_check_execution(
                db.clone(),
                "project-a",
                "rust",
                "ih-rust",
                &InfraScopes::head_only("job-test", "commit-new"),
            )
            .unwrap(),
            CheckExecutionClaim::Suppressed(_)
        ));
        let new_head = get_suppressed_check_result(
            db.clone(),
            "project-a",
            "rust",
            "ih-rust",
            &InfraScopes::head_only("job-test", "commit-new"),
        )
        .unwrap()
        .unwrap();
        assert_eq!(new_head.evidence().output_tail, "new-head diagnostic");
        let old_head = get_suppressed_check_result(
            db,
            "project-a",
            "rust",
            "ih-rust",
            &InfraScopes::head_only("job-test", "commit-test"),
        )
        .unwrap()
        .unwrap();
        assert_eq!(old_head.evidence().output_tail, "old-head diagnostic");
    }
    fn list_for_head(
        db: Arc<LocalDb>,
        tree_hash: &str,
        lanes: &[(&str, &str)],
        job_id: &str,
        commit_sha: &str,
    ) -> Vec<CheckResultCacheEntry> {
        let input_hashes = lanes
            .iter()
            .map(|(name, hash)| (name.to_string(), hash.to_string()))
            .collect();
        let head = OwnedHeadVerdictKeys {
            base_lint: None,
            tree_hash: tree_hash.to_string(),
            input_hashes,
            job_id: job_id.to_string(),
            commit_sha: commit_sha.to_string(),
            base_commit: None,
            earlier_builds: Vec::new(),
            governing_revision: ConfigRevision::InTreeCommit(commit_sha.into()),
            expected_toolchain: String::new(),
        };
        run_checkpoint_cache_db(async move {
            db.read(move |conn| {
                Box::pin(async move {
                    list_check_results_for_inputs_conn(
                        conn,
                        "project-a",
                        &Default::default(),
                        head.keys(),
                    )
                    .await
                })
            })
            .await
            .map_err(|error| error.to_string())
        })
        .unwrap()
        .into_iter()
        .map(|lane| lane.row)
        .collect()
    }
    #[tokio::test]
    async fn head_listing_returns_a_verdict_carrying_a_real_environment_identity() {
        let db = cache_db().await;
        record_fresh_check_observation(db.clone(), observation("obs-1", "commit-1", "env-a"))
            .unwrap();

        let rows = list_for_head(
            db,
            "tree-commit-1",
            &[("rust", "input-rust")],
            "job-1",
            "commit-1",
        );
        assert_eq!(
            rows.iter()
                .map(|row| row.check_name.as_str())
                .collect::<Vec<_>>(),
            vec!["rust"],
            "the lane's own recorded verdict must reach the surface that renders it"
        );
        assert!(rows[0].passed);
    }
    #[tokio::test]
    async fn head_listing_shows_only_this_heads_infrastructure_row() {
        let db = cache_db().await;
        store_check_result(
            db.clone(),
            CheckResultCacheWrite {
                environment_fingerprint: infra_suppression_scope("job-1", "commit-1"),
                ..failing_result("project-a", "tree-commit-1", "mine", Some("infrastructure"))
            },
        )
        .unwrap();
        store_check_result(
            db.clone(),
            CheckResultCacheWrite {
                environment_fingerprint: infra_suppression_scope("job-2", "commit-2"),
                ..failing_result(
                    "project-a",
                    "tree-commit-1",
                    "theirs",
                    Some("infrastructure"),
                )
            },
        )
        .unwrap();

        let rows = list_for_head(
            db,
            "tree-commit-1",
            &[("mine", "tree-commit-1"), ("theirs", "tree-commit-1")],
            "job-1",
            "commit-1",
        );
        assert_eq!(
            rows.iter()
                .map(|row| row.check_name.as_str())
                .collect::<Vec<_>>(),
            vec!["mine"]
        );
    }
    #[tokio::test]
    async fn head_listing_holds_no_row_another_tree_wrote() {
        let db = cache_db().await;
        record_fresh_check_observation(db.clone(), observation("obs-1", "commit-1", "env-a"))
            .unwrap();

        assert!(list_for_head(
            db,
            "tree-commit-2",
            &[("rust", "input-rust")],
            "job-2",
            "commit-2",
        )
        .is_empty());
    }
    #[tokio::test]
    async fn head_listing_keeps_the_newest_of_one_checks_per_environment_verdicts() {
        let db = cache_db().await;
        record_fresh_check_observation(db.clone(), observation("obs-green", "commit-1", "env-a"))
            .unwrap();
        let mut red = observation("obs-red", "commit-1", "env-b");
        red.ran_at = 200;
        red.verdict = "failed".to_string();
        red.exit_code = 1;
        red.tests[0].status = "failed".to_string();
        record_fresh_check_observation(db.clone(), red).unwrap();

        let rows = list_for_head(
            db,
            "tree-commit-1",
            &[("rust", "input-rust")],
            "job-1",
            "commit-1",
        );
        assert_eq!(rows.len(), 1, "one lane renders one state");
        assert!(
            !rows[0].passed,
            "the newer red must not hide behind an older green from another environment"
        );
    }
    #[tokio::test]
    async fn two_concurrent_evaluations_at_the_bound_cannot_both_execute() {
        let db = cache_db().await;
        for _ in 1..OBSERVED_INFRA_FAILURE_BOUND {
            assert!(evaluate_infra_failure(&db, "rust", "ih-rust"));
        }
        assert_eq!(
            streak_of(&db, "ih-rust", "rust").await,
            OBSERVED_INFRA_FAILURE_BOUND - 1,
            "the triple must start one retry short of the bound"
        );

        let racers: Vec<_> = (0..2)
            .map(|_| {
                let db = db.clone();
                tokio::task::spawn_blocking(move || {
                    matches!(
                        claim_check_execution(
                            db,
                            "project-a",
                            "rust",
                            "ih-rust",
                            &InfraScopes::head_only("job-test", "commit-test"),
                        )
                        .unwrap(),
                        CheckExecutionClaim::Clear { .. }
                    )
                })
            })
            .collect();
        let mut admitted = 0i64;
        for racer in racers {
            if racer.await.unwrap() {
                admitted += 1;
            }
        }

        assert_eq!(
            admitted, 1,
            "exactly one of two simultaneous evaluations may spend the last retry"
        );
        assert_eq!(
            streak_of(&db, "ih-rust", "rust").await,
            OBSERVED_INFRA_FAILURE_BOUND,
            "the refused evaluation must not have advanced the counter past the bound"
        );
    }
    #[tokio::test]
    async fn concurrent_evaluations_of_a_healthy_triple_are_all_admitted() {
        let db = cache_db().await;
        let racers: Vec<_> = (0..OBSERVED_INFRA_FAILURE_BOUND + 3)
            .map(|_| {
                let db = db.clone();
                tokio::task::spawn_blocking(move || {
                    matches!(
                        claim_check_execution(
                            db,
                            "project-a",
                            "rust",
                            "ih-rust",
                            &InfraScopes::head_only("job-test", "commit-test"),
                        )
                        .unwrap(),
                        CheckExecutionClaim::Clear { .. }
                    )
                })
            })
            .collect();
        for racer in racers {
            assert!(
                racer.await.unwrap(),
                "a triple with no infrastructure history must never be refused"
            );
        }
    }
    #[tokio::test]
    async fn only_infrastructure_kinds_advance_the_counter() {
        let db = cache_db().await;
        for kind in ["infrastructure", "timed_out"] {
            let hash = format!("ih-{kind}");
            store_check_result(
                db.clone(),
                failing_result("project-a", &hash, "rust", Some(kind)),
            )
            .unwrap();
            assert_eq!(
                streak_of(&db, &hash, "rust").await,
                1,
                "{kind} is an infrastructure failure"
            );
        }
        for kind in [Some("killed"), None] {
            let hash = format!("ih-{}", kind.unwrap_or("ordinary"));
            store_check_result(db.clone(), failing_result("project-a", &hash, "rust", kind))
                .unwrap();
            assert_eq!(
                streak_of(&db, &hash, "rust").await,
                0,
                "{kind:?} is a verdict about the change, not about Cairn"
            );
        }
    }
    #[tokio::test]
    async fn a_genuine_verdict_clears_the_streak_and_the_escalation_stamp() {
        let db = cache_db().await;
        drive_to_bound(&db, "rust", "ih-rust");
        assert!(suppressed(&db, "rust", "ih-rust"));
        assert!(claim_infra_escalation(
            db.clone(),
            "project-a",
            "rust",
            "ih-rust",
            &infra_suppression_scope("job-test", "commit-test"),
        )
        .unwrap());

        store_check_result(
            db.clone(),
            failing_result("project-a", "ih-rust", "rust", None),
        )
        .unwrap();
        assert_eq!(streak_of(&db, "ih-rust", "rust").await, 0);
        assert!(!suppressed(&db, "rust", "ih-rust"));

        drive_to_bound(&db, "rust", "ih-rust");
        assert!(suppressed(&db, "rust", "ih-rust"));
        assert!(
            claim_infra_escalation(
                db.clone(),
                "project-a",
                "rust",
                "ih-rust",
                &infra_suppression_scope("job-test", "commit-test"),
            )
            .unwrap(),
            "a relapse after a genuine verdict is a new escalation, not a duplicate"
        );
    }
    #[tokio::test]
    async fn a_restamp_never_converts_a_verdict_into_a_suppression() {
        let db = cache_db().await;
        let scope = infra_suppression_scope("job-test", "commit-test");

        let mut red = failing_result("project-a", "input-rust", "rust", None);
        red.environment_fingerprint = scope.clone();
        store_check_result(db.clone(), red).unwrap();

        let mut restamp = failing_result("project-a", "input-rust", "rust", Some("infrastructure"));
        restamp.environment_fingerprint = scope.clone();
        restamp.cached = Some(true);
        restamp.output_tail = "a suppression trying to overwrite a verdict".to_string();
        store_check_result(db.clone(), restamp).unwrap();

        let stored = db
            .read(|conn| {
                let scope = scope.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT row_family, infra_failure_streak, output_tail
                               FROM check_result_cache
                              WHERE project_id='project-a' AND check_name='rust'
                                AND input_hash='input-rust' AND environment_fingerprint=?1",
                            (scope,),
                        )
                        .await?;
                    let mut values = Vec::new();
                    while let Some(row) = rows.next().await? {
                        values.push((row.text(0)?, row.i64(1)?, row.text(2)?));
                    }
                    Ok::<_, cairn_core_base::storage::DbError>(values)
                })
            })
            .await
            .unwrap();
        assert_eq!(
            stored,
            vec![("verdict".to_string(), 0, "assertion failed".to_string())],
            "the agent's own red must survive a suppression re-stamp untouched"
        );
    }
    #[tokio::test]
    async fn a_pass_clears_only_the_scopes_it_names() {
        let db = cache_db().await;
        drive_scope_to_bound(&db, "rust", "input-rust", "job-test", "commit-test");
        drive_scope_to_bound(&db, "rust", "input-rust", "job-other", "commit-other");

        let mut pass = observation("obs-pass-reset", "commit-test", "executor-environment");
        pass.job_id = Some("job-test".to_string());
        pass.infra_reset_scopes = vec![infra_suppression_scope("job-test", "commit-test")];
        record_fresh_check_observation(db.clone(), pass).unwrap();

        assert!(!get_suppressed_check_result(
            db.clone(),
            "project-a",
            "rust",
            "input-rust",
            &InfraScopes::head_only("job-test", "commit-test"),
        )
        .unwrap()
        .is_some());
        assert!(get_suppressed_check_result(
            db,
            "project-a",
            "rust",
            "input-rust",
            &InfraScopes::head_only("job-other", "commit-other"),
        )
        .unwrap()
        .is_some());
    }
    #[tokio::test]
    async fn a_new_input_hash_starts_fresh_at_zero() {
        let db = cache_db().await;
        drive_to_bound(&db, "rust", "ih-old");
        assert!(suppressed(&db, "rust", "ih-old"));
        assert!(
            !suppressed(&db, "rust", "ih-new"),
            "a triple with no history of its own is never suppressed"
        );

        store_check_result(
            db.clone(),
            failing_result("project-a", "ih-new", "rust", Some("infrastructure")),
        )
        .unwrap();
    }
    #[tokio::test]
    async fn an_unsuppressed_triple_never_escalates() {
        let db = cache_db().await;
        store_check_result(
            db.clone(),
            failing_result("project-a", "ih-rust", "rust", Some("infrastructure")),
        )
        .unwrap();
        assert!(!claim_infra_escalation(
            db.clone(),
            "project-a",
            "rust",
            "ih-rust",
            &infra_suppression_scope("job-test", "commit-test"),
        )
        .unwrap());
    }
    #[tokio::test]
    async fn a_cache_hit_restamp_holds_the_counter_still() {
        let db = cache_db().await;
        drive_to_bound(&db, "rust", "ih-rust");
        assert!(claim_infra_escalation(
            db.clone(),
            "project-a",
            "rust",
            "ih-rust",
            &infra_suppression_scope("job-test", "commit-test"),
        )
        .unwrap());

        db.execute_script("UPDATE check_result_cache SET source_observation_evicted = 1;")
            .await
            .unwrap();
        let mut restamp = failing_result("project-a", "tree-later", "rust", Some("infrastructure"));
        restamp.input_hash = "ih-rust".to_string();
        restamp.cached = Some(true);
        store_check_result(db.clone(), restamp.clone()).unwrap();
        assert!(
            list_check_results(db.clone(), "project-a", "tree-later").unwrap()[0]
                .source_observation_evicted
        );

        assert_eq!(
            streak_of(&db, "tree-later", "rust").await,
            OBSERVED_INFRA_FAILURE_BOUND,
            "a re-stamp is not an attempt"
        );
        assert!(suppressed(&db, "rust", "ih-rust"));
        assert!(
            !claim_infra_escalation(
                db.clone(),
                "project-a",
                "rust",
                "ih-rust",
                &infra_suppression_scope("job-test", "commit-test"),
            )
            .unwrap(),
            "a re-stamp must not reopen the escalation"
        );
        restamp.cached = Some(false);
        store_check_result(db.clone(), restamp).unwrap();
        assert!(
            !list_check_results(db, "project-a", "tree-later").unwrap()[0]
                .source_observation_evicted
        );
    }
    fn lane_failure(
        id: &str,
        ran_at: i64,
        cadence: &str,
        input: &str,
        signature: &str,
        facts: &str,
    ) -> FreshCheckObservationWrite {
        let mut failure = observation(id, &format!("commit-{id}"), "env-a");
        failure.input_hash = input.to_string();
        failure.ran_at = ran_at;
        failure.cadence = cadence.to_string();
        failure.exit_code = -1;
        failure.verdict = "failed".to_string();
        failure.failure_kind = Some("infrastructure".to_string());
        failure.complete = false;
        failure.reusable = false;
        failure.non_reusable_reason = Some("infrastructure".to_string());
        failure.result_schema_version = crate::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64;
        failure.output_tail =
            "Cairn: infrastructure\nFailing step:\nskip-ledger: unknown reason".to_string();
        failure.tests = Vec::new();
        failure.failure_signature = Some(signature.to_string());
        failure.placement_facts = Some(facts.to_string());
        failure.sealed_coordinate = SealedCheckCoordinate::new(
            &failure.commit_sha,
            failure.governing_revision.clone(),
            &failure.tree_hash,
            &failure.input_hash,
        );
        failure
    }
    #[tokio::test]
    async fn identical_review_infrastructure_reds_trip_the_lane_until_a_fact_moves() {
        let db = cache_db().await;
        let review = InfraScopes {
            lane_breaker: true,
            ..InfraScopes::head_only("job-test", "commit-test")
        };
        let facts = review.placement_facts();
        let held = |scopes: &InfraScopes, input: &str| {
            get_suppressed_check_result(db.clone(), "project-a", "rust", input, scopes).unwrap()
        };
        for (index, id) in ["r1", "r2"].into_iter().enumerate() {
            let failure = lane_failure(id, 100 + index as i64, "review", "in", "sig-a", &facts);
            record_fresh_check_observation(db.clone(), failure).unwrap();
        }
        let main = lane_failure("m1", 103, "main", "in", "sig-a", &facts);
        record_fresh_check_observation(db.clone(), main).unwrap();
        let other = lane_failure("o1", 104, "review", "in", "sig-b", &facts);
        record_fresh_check_observation(db.clone(), other).unwrap();
        assert!(
            held(&review, "in").is_none(),
            "two identical reds are not three"
        );

        let third = lane_failure("r3", 110, "review", "in", "sig-a", &facts);
        record_fresh_check_observation(db.clone(), third).unwrap();
        let tripped = held(&review, "in").expect("three identical review reds trip the lane");
        assert_eq!(tripped.domain, InfraRepairDomain::Lane);
        assert_eq!(tripped.streak(), 3);
        assert_eq!(tripped.lane_signature(), Some("sig-a"));
        assert_eq!(
            tripped.evidence().ran_at,
            110,
            "the newest failure stands for it"
        );
        assert!(
            matches!(
                claim_check_execution(db.clone(), "project-a", "rust", "in", &review).unwrap(),
                CheckExecutionClaim::Suppressed(_)
            ),
            "submission refuses a held lane, so no review wave can run it"
        );

        let manual = InfraScopes {
            lane_breaker: false,
            ..review.clone()
        };
        assert!(held(&manual, "in").is_none(), "a manual run is never held");
        assert!(held(&review, "in-new").is_none(), "a new input lifts it");
        let moved = InfraScopes {
            environments: vec![("machine-a".to_string(), infra_env_scope("repaired"))],
            ..review.clone()
        };
        assert!(
            held(&moved, "in").is_none(),
            "moved placement facts lift it"
        );
        let shown = |db: Arc<LocalDb>, restamped: bool| async move {
            db.read(move |conn| {
                Box::pin(async move {
                    crate::lane_breaker::held_lane_conn(conn, "project-a", "rust", "in", restamped)
                        .await
                })
            })
            .await
            .unwrap()
        };
        assert_eq!(
            shown(db.clone(), false).await.map(|held| held.streak()),
            Some(3),
            "the lane projection shows the hold under the facts it last failed under"
        );
        let elsewhere = lane_failure("r4", 115, "review", "in", "sig-a", "facts-b");
        record_fresh_check_observation(db.clone(), elsewhere).unwrap();
        assert!(shown(db.clone(), false).await.is_none());
        assert_eq!(
            shown(db.clone(), true).await.map(|held| held.streak()),
            Some(3)
        );
        assert!(
            held(&review, "in").is_some(),
            "and the wave, asking under the tripped facts, still holds it"
        );

        let mut verdict = observation("v1", "commit-v1", "env-a");
        verdict.input_hash = "in".to_string();
        verdict.sealed_coordinate = SealedCheckCoordinate::new(
            &verdict.commit_sha,
            verdict.governing_revision.clone(),
            &verdict.tree_hash,
            &verdict.input_hash,
        );
        verdict.ran_at = 120;
        verdict.reusable = false;
        verdict.result_schema_version = crate::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64;
        record_fresh_check_observation(db.clone(), verdict).unwrap();
        assert!(held(&review, "in").is_none(), "a genuine verdict lifts it");
        assert!(
            shown(db.clone(), true).await.is_none(),
            "and the projection says so"
        );
    }
    #[tokio::test]
    async fn a_failing_observation_stores_the_substrate_shape_it_concluded() {
        use crate::failure::SubstrateFailureShape;
        let db = cache_db().await;
        let mut preempted = lane_failure("p1", 100, "review", "in", "sig-p", "facts-a");
        preempted.failure_kind = Some("capacity".to_string());
        preempted.non_reusable_reason = Some("capacity".to_string());
        preempted.output_tail = "wording that names no shape".to_string();
        preempted.substrate_shape = Some(SubstrateFailureShape::CommandPreempted.stored().into());
        record_fresh_check_observation(db.clone(), preempted.clone()).unwrap();
        record_fresh_check_observation(db.clone(), preempted.clone())
            .expect("the identical record is idempotent");
        let mut reshaped = preempted.clone();
        reshaped.substrate_shape = Some(SubstrateFailureShape::Capacity.stored().into());
        assert!(
            record_fresh_check_observation(db.clone(), reshaped).is_err(),
            "the shape is one of the row's immutable fields"
        );

        let newest = db
            .read(|conn| {
                Box::pin(async move {
                    crate::lane_breaker::newest_review_failure_conn(
                        conn,
                        "project-a",
                        "rust",
                        "in",
                        "capacity",
                    )
                    .await
                })
            })
            .await
            .unwrap()
            .expect("the capacity failure is the newest");
        assert_eq!(
            newest.substrate_shape,
            Some(SubstrateFailureShape::CommandPreempted)
        );
        assert_eq!(newest.placement_facts.as_deref(), Some("facts-a"));
    }
    #[tokio::test]
    async fn the_lanes_nested_seatbelt_state_survives_the_store() {
        let db = cache_db().await;
        let lane = "unavailable (under the operator credential floor abababababab; launcher unconfined): refused (exit Some(71))";
        let mut recorded = observation("obs-nested", "commit-nested", "env-a");
        recorded.nested_sandbox_lane = Some(lane.to_string());
        let handle = recorded.public_handle.clone();
        record_fresh_check_observation(db.clone(), recorded.clone()).unwrap();
        record_fresh_check_observation(db.clone(), recorded).unwrap();
        let loaded = get_check_result_observation(
            db.clone(),
            "project-a",
            "commit-nested",
            "rust",
            "env-a",
            1,
            None,
            None,
            Some(100),
            0,
        )
        .unwrap()
        .expect("fresh alias");
        assert_eq!(loaded.nested_sandbox_lane.as_deref(), Some(lane));
        let permalink = get_check_result_observation_by_handle(db.clone(), "project-a", &handle)
            .unwrap()
            .expect("the handle resolves");
        assert_eq!(permalink.nested_sandbox_lane.as_deref(), Some(lane));

        let plain = observation("obs-plain", "commit-plain", "env-a");
        let handle = plain.public_handle.clone();
        record_fresh_check_observation(db.clone(), plain).unwrap();
        let permalink = get_check_result_observation_by_handle(db.clone(), "project-a", &handle)
            .unwrap()
            .expect("the handle resolves");
        assert_eq!(permalink.nested_sandbox_lane, None);
    }
    #[tokio::test]
    async fn fresh_observation_records_tests_alias_and_hot_identity_atomically() {
        let db = cache_db().await;
        let observation = observation("obs-1", "commit-1", "env-a");
        let public_handle = observation.public_handle.clone();
        record_fresh_check_observation(db.clone(), observation).unwrap();
        let loaded = get_check_result_observation(
            db.clone(),
            "project-a",
            "commit-1",
            "rust",
            "env-a",
            1,
            None,
            None,
            Some(100),
            0,
        )
        .unwrap()
        .expect("fresh alias");
        assert_eq!(loaded.disposition, "fresh");
        assert_eq!(loaded.observation_id, "obs-1");
        let permalink =
            get_check_result_observation_by_handle(db.clone(), "project-a", &public_handle)
                .unwrap()
                .expect("the public handle resolves the exact immutable row");
        assert_eq!(permalink.observation_id, "obs-1");
        assert_eq!(loaded.tests.len(), 1);
        assert_eq!(loaded.tests[0].test_id, "crate::passes");
        assert_eq!(
            get_reusable_check_observation_id(
                db.clone(),
                "project-a",
                "rust",
                "input-rust",
                "env-a",
                1
            )
            .unwrap()
            .as_deref(),
            Some("obs-1")
        );
        assert!(get_reusable_check_observation_id(
            db.clone(),
            "project-a",
            "rust",
            "input-rust",
            "env-b",
            1
        )
        .unwrap()
        .is_none());
        assert!(get_reusable_check_observation_id(
            db,
            "project-a",
            "rust",
            "input-rust",
            "env-a",
            2
        )
        .unwrap()
        .is_none());
    }
    #[tokio::test]
    async fn check_result_transfer_notice_and_every_outcome_survive_recording() {
        use crate::check_parsers::parse_check_output;
        let db = cache_db().await;
        let notice = "Check result transfer: 1 excerpts truncated; 102400 bytes dropped; result bound 4194304 bytes";
        let tests: Vec<_> = (0..300).map(|index| serde_json::json!({
            "id": format!("crate case::{index:05}"),
            "status": if index == 299 { "failed" } else { "passed" },
            "durationMs": index,
            "failureMessage": if index == 299 { Some("panic\n… 102400 bytes elided …\nassertion tail") } else { None }
        })).collect();
        let artifact = serde_json::json!({
            "schemaVersion": 1, "parser": "nextest", "complete": true,
            "selection": "full", "tests": tests, "report": notice
        });
        let parsed = parse_check_output(
            "bun run test:rust",
            &format!("CAIRN_CHECK_RESULT_JSON={artifact}"),
        )
        .unwrap();
        let mut write = observation("obs-transfer", "commit-transfer", "env-a");
        write.exit_code = 1;
        write.verdict = "failed".into();
        write.target_results_json = Some(serde_json::to_string(&parsed).unwrap());
        write.tests = parsed.tests.iter().map(CheckTestResultRow::from).collect();
        let handle = write.public_handle.clone();
        record_fresh_check_observation(db.clone(), write).unwrap();
        let loaded = get_check_result_observation_by_handle(db, "project-a", &handle)
            .unwrap()
            .unwrap();
        assert_eq!(loaded.tests.len(), 300);
        assert_eq!(loaded.persisted_counts.passed, 299);
        assert_eq!(loaded.persisted_counts.failed, 1);
        assert_eq!(
            loaded.verdict_result.as_ref().unwrap().transfer_notice(),
            Some(notice)
        );
        let mut stored: Vec<_> = loaded
            .tests
            .iter()
            .map(|row| (row.test_id.clone(), row.status.clone(), row.duration_ms))
            .collect();
        stored.sort();
        let mut expected: Vec<_> = parsed
            .tests
            .iter()
            .map(|row| CheckTestResultRow::from(row).as_stored())
            .map(|row| (row.test_id, row.status, row.duration_ms))
            .collect();
        expected.sort();
        assert_eq!(stored, expected);
        assert!(loaded.tests.iter().any(|row| row
            .failure_excerpt
            .as_deref()
            .is_some_and(|excerpt| excerpt.contains("bytes elided"))));
    }
    #[tokio::test]
    async fn global_observation_counts_name_self_skips_separately_from_ignored_rows() {
        let db = cache_db().await;
        let mut write = observation("obs-self-skips", "commit-self-skips", "env-a");
        let mut ignored = write.tests[0].clone();
        ignored.test_id = "crate::ignored".into();
        ignored.status = "skipped".into();
        write.tests[0].status = "skipped".into();
        write.tests[0].skip_reason = Some("team-schema-replay".into());
        write.tests.push(ignored);
        record_fresh_check_observation(db.clone(), write.clone()).unwrap();
        let by_handle =
            get_check_result_observation_by_handle(db.clone(), "project-a", &write.public_handle)
                .unwrap()
                .unwrap();
        let empty_page = get_check_result_observation(
            db,
            "project-a",
            "commit-self-skips",
            "rust",
            "env-a",
            1,
            Some("passed"),
            None,
            Some(1),
            100,
        )
        .unwrap()
        .unwrap();
        assert!(empty_page.tests.is_empty());
        assert_eq!(empty_page.test_total, 0);
        assert_eq!(empty_page.persisted_counts, by_handle.persisted_counts);
        assert_eq!(
            empty_page.persisted_counts,
            ObservationTestCounts {
                skipped: 2,
                self_skipped: 1,
                ..Default::default()
            }
        );
    }
    #[tokio::test]
    async fn observation_test_pages_are_stable_filtered_and_exhaustive() {
        let db = cache_db().await;
        let mut write = observation("obs-pages", "commit-pages", "env-a");
        write.tests = (0..251)
            .map(|index| CheckTestResultRow {
                test_id: format!("case::{index:04}"),
                status: if index % 3 == 0 { "failed" } else { "passed" }.to_string(),
                duration_ms: None,
                attempt_count: Some(1),
                failure_excerpt: None,
                skip_reason: None,
                declaration_source: None,
                flaky: false,
                started_offset_ms: None,
                duration_approximate: false,
            })
            .collect();
        record_fresh_check_observation(db.clone(), write).unwrap();

        let mut names = Vec::new();
        for offset in [0, 100, 200] {
            let page = get_check_result_observation(
                db.clone(),
                "project-a",
                "commit-pages",
                "rust",
                "env-a",
                1,
                None,
                None,
                Some(100),
                offset,
            )
            .unwrap()
            .unwrap();
            assert_eq!(page.test_total, 251);
            assert_eq!(page.test_offset, offset);
            names.extend(page.tests.into_iter().map(|test| test.test_id));
        }
        assert_eq!(names.len(), 251);
        let unique: std::collections::HashSet<_> = names.iter().collect();
        assert_eq!(unique.len(), 251, "page boundaries duplicated a test");
        assert!(
            names.windows(2).all(|pair| pair[0] < pair[1]),
            "pages must preserve stable test-name order"
        );

        let filtered = get_check_result_observation(
            db,
            "project-a",
            "commit-pages",
            "rust",
            "env-a",
            1,
            Some("failed"),
            Some("case::00"),
            Some(10),
            10,
        )
        .unwrap()
        .unwrap();
        assert_eq!(filtered.persisted_counts.passed, 167);
        assert_eq!(filtered.persisted_counts.failed, 84);
        assert_eq!(filtered.persisted_counts.total(), 251);
        assert_eq!(filtered.test_total, 34);
        assert_eq!(filtered.tests.len(), 10);
        assert!(filtered
            .tests
            .iter()
            .all(|test| test.status == "failed" && test.test_id.contains("case::00")));
    }
    #[tokio::test]
    async fn manual_handle_migration_compacts_valid_legacy_parses_and_skips_malformed_json() {
        use cairn_core_base::storage::{MigrationRunner, TURSO_MIGRATIONS};
        let root = tempfile::tempdir().unwrap();
        let db = LocalDb::open(root.path().join("manual-migration.db"))
            .await
            .unwrap();
        let position = TURSO_MIGRATIONS
            .iter()
            .position(|migration| migration.name() == "manual_check_handles")
            .unwrap();
        MigrationRunner::new(TURSO_MIGRATIONS[..position].to_vec())
            .run(&db)
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','default','P','proj','/unused',1,1);
             INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,duration_ms,cadence,output_tail)
               VALUES('valid','p','commit','tree','rust','valid','env',0,'passed',1,1,1,1,1,1,'manual','ok'),
                     ('invalid','p','commit','tree','rust','invalid','env',0,'passed',1,1,1,1,1,1,'manual','ok'),
                     ('missing','p','commit','tree','rust','missing','env',0,'passed',1,1,1,1,1,1,'manual','ok');"
        ).await.unwrap();
        let valid = serde_json::json!({
            "parser":"nextest","complete":true,"selection":"fast","passed":9,"failed":0,
            "skipped":0,"deferred":3,"failures":[],
            "tests":[{"output":"x".repeat(100_000)}],"unknownLargeField":"x".repeat(100_000),
        })
        .to_string();
        for (id, parse) in [
            ("valid", valid.as_str()),
            ("invalid", "{broken"),
            ("missing", "{}"),
        ] {
            db.execute(
                "INSERT INTO check_result_cache(project_id,tree_hash,input_hash,check_name,environment_fingerprint,result_schema_version,source_observation_id,exit_code,passed,output_tail,duration_ms,ran_at,target_results_json)
                 VALUES('p','tree',?1,'rust','env',1,?1,0,1,'ok',1,1,?2)",
                params![id,parse],
            ).await.unwrap();
        }
        MigrationRunner::new(vec![TURSO_MIGRATIONS[position]])
            .run(&db)
            .await
            .unwrap();
        let compact = db
            .query_one(
                "SELECT verdict_result_json FROM check_result_observations WHERE id='valid'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert!(compact.len() < 512, "{} bytes", compact.len());
        let parsed: crate::check_parsers::ParsedCheckResult =
            serde_json::from_str(&compact).unwrap();
        assert_eq!(
            parsed.fast_tier_label().as_deref(),
            Some("fast tier: 9 ran, 3 deferred")
        );
        assert!(db
            .query_one(
                "SELECT verdict_result_json FROM check_result_observations WHERE id='missing'",
                (),
                |row| row.opt_text(0),
            )
            .await
            .unwrap()
            .is_none());
        assert!(db
            .query_one(
                "SELECT verdict_result_json FROM check_result_observations WHERE id='invalid'",
                (),
                |row| row.opt_text(0)
            )
            .await
            .unwrap()
            .is_none());
        assert!(
            db.execute(
                "UPDATE check_result_observations SET output_tail='changed' WHERE id='valid'",
                ()
            )
            .await
            .is_err(),
            "the immutable ledger trigger must be restored after backfill"
        );
    }
    #[test]
    fn manual_verdict_summary_preserves_classification_without_the_manifest() {
        let json = serde_json::json!({
            "parser":"nextest","complete":true,"selection":"fast","passed":9,"failed":0,
            "skipped":2,"deferred":3,"unverified":null,"failures":[],
            "tests":[{"name":"large","output":"x".repeat(100_000)}],
            "report":"x".repeat(100_000),
        })
        .to_string();
        let compact = compact_verdict_result(Some(&json)).unwrap();
        assert!(compact.len() < 512, "{} bytes", compact.len());
        let parsed: crate::check_parsers::ParsedCheckResult =
            serde_json::from_str(&compact).unwrap();
        assert!(matches!(
            crate::verdict::verdict_evidence(true, Some(&parsed)),
            crate::verdict::VerdictEvidence::Verified
        ));
        let unverified = json.replace("\"unverified\":null", "\"unverified\":\"wrong runtime\"");
        let compact = compact_verdict_result(Some(&unverified)).unwrap();
        let parsed: crate::check_parsers::ParsedCheckResult =
            serde_json::from_str(&compact).unwrap();
        assert!(matches!(
            crate::verdict::verdict_evidence(true, Some(&parsed)),
            crate::verdict::VerdictEvidence::Unverified(_)
        ));
        assert!(compact_verdict_result(Some("{broken")).is_none());
    }
    #[tokio::test]
    async fn manual_fresh_handle_attaches_with_the_ledger_or_records_unattached() {
        let db = cache_db().await;
        db.execute_script(
            "INSERT INTO check_requests(id,project_id,accepted_at_ms,suite,consumer,requester_ref,priority,state,state_since_ms,updated_ms)
               VALUES('fresh-handle','project-a',1,'rust','requested','test','review_check','queued',1,1),('foreign-handle','project-b',1,'rust','requested','test','review_check','queued',1,1);",
        )
        .await
        .unwrap();
        let mut write = observation("manual-source", "commit-manual", "env-a");
        write.manual_handle = Some("fresh-handle".into());
        assert_eq!(
            record_fresh_check_observation(db.clone(), write.clone()).unwrap(),
            HandleAttachment::Attached
        );
        assert_eq!(
            record_fresh_check_observation(db.clone(), write).unwrap(),
            HandleAttachment::Attached,
            "re-recording against the open handle it already cites is idempotent"
        );
        let attached = db
            .query_one(
                format!(
                    "SELECT observation_id,commit_sha,disposition,{}
             FROM check_requests WHERE id='fresh-handle'",
                    check_request_payloads::outcome("check_requests"),
                ),
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.opt_text(3)?)),
            )
            .await
            .unwrap();
        assert_eq!(
            attached,
            (
                "manual-source".into(),
                "commit-manual".into(),
                "fresh".into(),
                None
            )
        );
        for (id, handle) in [
            ("foreign-handled", "foreign-handle"),
            ("retired-handled", "retired-handle"),
        ] {
            let mut unattached = observation(id, "commit-unattached", "env-a");
            unattached.manual_handle = Some(handle.into());
            let recorded = record_fresh_check_observation(db.clone(), unattached).unwrap();
            assert!(
                matches!(&recorded, HandleAttachment::Unavailable { handle: named, .. } if named == handle),
                "{recorded:?}"
            );
            assert_eq!(
                db.query_one(
                    "SELECT COUNT(*) FROM check_result_observations WHERE id=?1",
                    (id.to_string(),),
                    |row| row.i64(0),
                )
                .await
                .unwrap(),
                1,
                "the evidence commits without the handle"
            );
        }
        assert_eq!(
            db.query_one(
                "SELECT COUNT(*) FROM check_requests
                  WHERE id IN ('foreign-handle','retired-handle') AND observation_id IS NOT NULL",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap(),
            0,
            "no handle is created or rewritten"
        );
    }
    #[tokio::test]
    async fn settled_source_less_manual_response_accepts_only_exact_coordinate_evidence() {
        let db = cache_db().await;
        record_fresh_check_observation(
            db.clone(),
            observation("later-physical-source", "commit-1", "env-a"),
        )
        .unwrap();
        db.execute_script(
            "INSERT INTO check_requests(id,project_id,accepted_at_ms,suite,consumer,requester_ref,priority,state,state_since_ms,updated_ms,commit_sha,tree_hash,input_hash)
             VALUES('shutdown-handle','project-a',1,'rust','requested','test','review_check','queued',1,1,'commit-1','tree-commit-1','input-rust');
             INSERT INTO check_request_payloads(request_id,slot,payload_json)
             VALUES('shutdown-handle','outcome','{\"awaitingAdoption\":true}');",
        ).await.unwrap();
        for (project, commit, tree, input) in [
            ("project-b", "commit-1", "tree-commit-1", "input-rust"),
            ("project-a", "wrong-commit", "tree-commit-1", "input-rust"),
            ("project-a", "commit-1", "wrong-tree", "input-rust"),
            ("project-a", "commit-1", "tree-commit-1", "wrong-input"),
        ] {
            let attached = attach_manual_check_observation(
                &db,
                project,
                "shutdown-handle",
                "later-physical-source",
                commit,
                tree,
                input,
                "fresh",
            )
            .await;
            if project == "project-b" {
                assert!(attached.is_err(), "the source is not that project's");
            } else {
                assert!(
                    matches!(attached, Ok(HandleAttachment::Unavailable { .. })),
                    "{attached:?}"
                );
            }
        }
        assert_eq!(
            db.query_one(
                "SELECT observation_id FROM check_requests WHERE id='shutdown-handle'",
                (),
                |row| row.opt_text(0),
            )
            .await
            .unwrap(),
            None
        );
        attach_manual_check_observation(
            &db,
            "project-a",
            "shutdown-handle",
            "later-physical-source",
            "commit-1",
            "tree-commit-1",
            "input-rust",
            "fresh",
        )
        .await
        .unwrap();
        let saved = db
            .query_one(
                format!(
                    "SELECT observation_id,{} FROM check_requests WHERE id='shutdown-handle'",
                    check_request_payloads::outcome("check_requests"),
                ),
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(
            saved,
            (
                "later-physical-source".into(),
                "{\"awaitingAdoption\":true}".into()
            )
        );
    }
    #[tokio::test]
    async fn settled_manual_handle_replay_accepts_only_its_exact_association() {
        let db = cache_db().await;
        db.execute_script(
            "INSERT INTO check_requests(id,project_id,accepted_at_ms,suite,consumer,requester_ref,priority,state,state_since_ms,updated_ms)
             VALUES('settled-handle','project-a',1,'rust','requested','test','review_check','queued',1,1);",
        )
        .await
        .unwrap();
        let mut write = observation("settled-source", "commit-1", "env-a");
        write.manual_handle = Some("settled-handle".into());
        record_fresh_check_observation(db.clone(), write).unwrap();
        record_fresh_check_observation(
            db.clone(),
            observation("other-source", "commit-1", "env-a"),
        )
        .unwrap();
        db.write(|conn| {
            Box::pin(check_request_payloads::put(
                conn,
                "settled-handle",
                check_request_payloads::OUTCOME,
                r#"{"settled":true}"#,
            ))
        })
        .await
        .unwrap();

        assert_eq!(
            attach_manual_check_observation(
                &db,
                "project-a",
                "settled-handle",
                "settled-source",
                "commit-1",
                "tree-commit-1",
                "input-rust",
                "fresh",
            )
            .await
            .unwrap(),
            HandleAttachment::AlreadyAttached
        );
        for (project, source, commit, tree, input) in [
            (
                "project-a",
                "other-source",
                "commit-1",
                "tree-commit-1",
                "input-rust",
            ),
            (
                "project-a",
                "settled-source",
                "commit-2",
                "tree-commit-1",
                "input-rust",
            ),
            (
                "project-a",
                "settled-source",
                "commit-1",
                "different-tree",
                "input-rust",
            ),
            (
                "project-a",
                "settled-source",
                "commit-1",
                "tree-commit-1",
                "different-input",
            ),
            (
                "project-b",
                "settled-source",
                "commit-1",
                "tree-commit-1",
                "input-rust",
            ),
        ] {
            let attached = attach_manual_check_observation(
                &db,
                project,
                "settled-handle",
                source,
                commit,
                tree,
                input,
                "fresh",
            )
            .await;
            if project == "project-b" {
                assert!(attached.is_err(), "the source is not that project's");
            } else {
                assert!(
                    matches!(attached, Ok(HandleAttachment::Unavailable { .. })),
                    "a settled answer is never rewritten: {attached:?}"
                );
            }
        }
        let saved = db
            .query_one(
                format!(
                    "SELECT observation_id,{} FROM check_requests WHERE id='settled-handle'",
                    check_request_payloads::outcome("check_requests"),
                ),
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(
            saved,
            ("settled-source".into(), "{\"settled\":true}".into())
        );
    }
    #[tokio::test]
    async fn manual_cached_handle_attachment_keeps_the_exact_source() {
        let db = cache_db().await;
        record_fresh_check_observation(
            db.clone(),
            observation("source-first", "commit-1", "env-a"),
        )
        .unwrap();
        db.execute_script(
            "INSERT INTO check_requests(id,project_id,accepted_at_ms,suite,consumer,requester_ref,priority,state,state_since_ms,updated_ms)
               VALUES('cached-handle','project-a',1,'rust','requested','test','review_check','queued',1,1);",
        )
        .await
        .unwrap();
        record_cached_check_observation(
            db.clone(),
            CachedCheckObservationWrite {
                manual_handle: Some("cached-handle".into()),
                project_id: "project-a".into(),
                commit_sha: "commit-2".into(),
                governing_revision: ConfigRevision::InTreeCommit("commit-2".into()),
                tree_hash: "tree-commit-2".into(),
                check_name: "rust".into(),
                input_hash: "input-rust".into(),
                environment_fingerprint: "env-a".into(),
                result_schema_version: 1,
                source_observation_id: "source-first".into(),
                evaluated_at: 200,
            },
        )
        .unwrap();
        record_fresh_check_observation(
            db.clone(),
            observation("source-later", "commit-1", "env-a"),
        )
        .unwrap();
        let attached = db
            .query_one(
                format!(
                    "SELECT observation_id,commit_sha,tree_hash,disposition,{}
             FROM check_requests WHERE id='cached-handle'",
                    check_request_payloads::outcome("check_requests"),
                ),
                (),
                |row| {
                    Ok((
                        row.text(0)?,
                        row.text(1)?,
                        row.text(2)?,
                        row.text(3)?,
                        row.opt_text(4)?,
                    ))
                },
            )
            .await
            .unwrap();
        assert_eq!(
            attached,
            (
                "source-first".into(),
                "commit-2".into(),
                "tree-commit-2".into(),
                "cached".into(),
                None
            )
        );
    }
    #[tokio::test]
    async fn cache_hit_adds_alias_without_rewriting_source_provenance() {
        let db = cache_db().await;
        record_fresh_check_observation(db.clone(), observation("obs-1", "commit-1", "env-a"))
            .unwrap();
        record_cached_check_observation(
            db.clone(),
            CachedCheckObservationWrite {
                manual_handle: None,
                project_id: "project-a".to_string(),
                commit_sha: "commit-2".to_string(),
                governing_revision: ConfigRevision::InTreeCommit("commit-2".into()),
                tree_hash: "tree-commit-2".to_string(),
                check_name: "rust".to_string(),
                input_hash: "input-rust".to_string(),
                environment_fingerprint: "env-a".to_string(),
                result_schema_version: 1,
                source_observation_id: "obs-1".to_string(),
                evaluated_at: 200,
            },
        )
        .unwrap();
        let cached = get_check_result_observation(
            db.clone(),
            "project-a",
            "commit-2",
            "rust",
            "env-a",
            1,
            None,
            None,
            Some(100),
            0,
        )
        .unwrap()
        .expect("cached alias");
        assert_eq!(cached.disposition, "cached");
        assert_eq!(cached.evaluated_at, 200);
        assert_eq!(cached.ran_at, 100);
        assert_eq!(cached.executor_id.as_deref(), Some("executor-1"));

        let revision = |sha: &str| ConfigRevision::WorkspaceCommit {
            project_id: "project-a".into(),
            sha: sha.into(),
        };
        let original = revision("store-1");
        let mut source = observation("workspace-source", "same-code", "env-w");
        source.governing_revision = original.clone();
        source.sealed_coordinate = SealedCheckCoordinate::new(
            "same-code",
            original.clone(),
            source.tree_hash.clone(),
            source.input_hash.clone(),
        );
        record_fresh_check_observation(db.clone(), source.clone()).unwrap();
        assert!(db.execute("INSERT INTO check_result_commit_aliases (
            project_id,commit_sha,check_name,environment_fingerprint,result_schema_version,
            source_observation_id,tree_hash,input_hash,disposition,evaluated_at,defined_by_commit_sha)
            VALUES ('project-a','same-code','rust','env-w',1,'workspace-source',
                    'tree-same-code','input-rust','cached',200,'same-code')", ()).await.is_err());
        for (i, sha) in ["store-2", "store-3"].iter().enumerate() {
            let target = revision(sha);
            record_cached_check_observation(
                db.clone(),
                CachedCheckObservationWrite {
                    manual_handle: None,
                    project_id: "project-a".into(),
                    commit_sha: "same-code".into(),
                    governing_revision: target.clone(),
                    tree_hash: source.tree_hash.clone(),
                    check_name: "rust".into(),
                    input_hash: source.input_hash.clone(),
                    environment_fingerprint: "env-w".into(),
                    result_schema_version: 1,
                    source_observation_id: source.id.clone(),
                    evaluated_at: 200 + i as i64,
                },
            )
            .unwrap();
            let alias = get_check_result_observation_at_revision(
                db.clone(),
                "project-a",
                "same-code",
                "rust",
                "env-w",
                1,
                Some(&target),
                None,
                None,
                None,
                0,
            )
            .unwrap()
            .unwrap();
            assert_eq!(alias.governing_revision, Some(target));
            assert_eq!(alias.source_governing_revision, Some(original.clone()));
            assert_eq!(alias.source_commit_sha, "same-code");
        }
        for sha in ["store-2", "store-3"] {
            let target = revision(sha);
            let alias = get_check_result_observation_at_revision(
                db.clone(),
                "project-a",
                "same-code",
                "rust",
                "env-w",
                1,
                Some(&target),
                None,
                None,
                None,
                0,
            )
            .unwrap()
            .expect("both target revisions remain independently addressable");
            assert_eq!(alias.governing_revision, Some(target));
            assert_eq!(alias.observation_id, source.id);
        }
        let source_row = get_check_result_observation_by_id(db.clone(), "project-a", &source.id)
            .unwrap()
            .unwrap();
        assert_eq!(source_row.governing_revision, Some(original.clone()));
        assert!(source_row.defined_by_commit_sha.is_none());
        let platforms = vec!["linux".into()];
        let lookup = |revision| {
            get_reusable_check_result(
                db.clone(),
                ReusableCheckLookup {
                    project_id: "project-a",
                    check_name: "rust",
                    input_hash: &source.input_hash,
                    verdict_platforms: &platforms,
                    executor_ids: None,
                    check_semantics_id: cairn_checkenv::check_semantics_identity(),
                    verdict_environment_hash: "env-w",
                    result_schema_version: 1,
                    governing_revision: revision,
                },
            )
            .unwrap()
        };
        let another_workspace = revision("store-4");
        let in_tree = ConfigRevision::InTreeCommit("same-code".into());
        assert!(lookup(&another_workspace).is_some());
        assert!(lookup(&in_tree).is_none());
        source.governing_revision = revision("store-4");
        source.id = "workspace-mismatch".into();
        source.public_handle = "workspace-mismatch000000".into();
        source.reusable = false;
        assert!(record_fresh_check_observation(db.clone(), source.clone()).is_err());
        source.governing_revision = ConfigRevision::InTreeCheckout;
        assert!(record_fresh_check_observation(db, source).is_err());
    }
    #[tokio::test]
    async fn evaluated_defining_and_source_commits_round_trip_separately() {
        let db = cache_db().await;
        record_fresh_check_observation(db.clone(), observation("obs-1", "commit-1", "env-a"))
            .unwrap();
        record_cached_check_observation(
            db.clone(),
            CachedCheckObservationWrite {
                manual_handle: None,
                project_id: "project-a".to_string(),
                commit_sha: "commit-2".to_string(),
                governing_revision: ConfigRevision::InTreeCommit("commit-2".into()),
                tree_hash: "tree-commit-2".to_string(),
                check_name: "rust".to_string(),
                input_hash: "input-rust".to_string(),
                environment_fingerprint: "env-a".to_string(),
                result_schema_version: 1,
                source_observation_id: "obs-1".to_string(),
                evaluated_at: 200,
            },
        )
        .unwrap();

        let fresh = get_check_result_observation(
            db.clone(),
            "project-a",
            "commit-1",
            "rust",
            "env-a",
            1,
            None,
            None,
            Some(100),
            0,
        )
        .unwrap()
        .expect("fresh alias");
        assert_eq!(fresh.defined_by_commit_sha.as_deref(), Some("commit-1"));
        assert_eq!(
            fresh.source_defined_by_commit_sha.as_deref(),
            Some("commit-1")
        );

        let cached = get_check_result_observation(
            db.clone(),
            "project-a",
            "commit-2",
            "rust",
            "env-a",
            1,
            None,
            None,
            Some(100),
            0,
        )
        .unwrap()
        .expect("cached alias");
        assert_eq!(cached.source_commit_sha, "commit-1");
        assert_eq!(
            cached.defined_by_commit_sha.as_deref(),
            Some("commit-2"),
            "the alias records the definition the reuse was admitted under"
        );
        assert_eq!(
            cached.source_defined_by_commit_sha.as_deref(),
            Some("commit-1"),
            "the source observation keeps its own defining commit"
        );

        let row = list_check_results(db.clone(), "project-a", "tree-commit-1")
            .unwrap()
            .pop()
            .expect("a hot row for the evaluated tree");
        assert_eq!(row.check_name, "rust");
        assert_eq!(row.tree_hash, "tree-commit-1");
        assert_eq!(row.defined_by_commit_sha.as_deref(), Some("commit-1"));

        let mut workspace = observation("obs-workspace", "commit-2", "env-a");
        workspace.governing_revision = ConfigRevision::WorkspaceCommit {
            project_id: "project-a".into(),
            sha: "store-newer".into(),
        };
        workspace.sealed_coordinate = SealedCheckCoordinate::new(
            &workspace.commit_sha,
            workspace.governing_revision.clone(),
            &workspace.tree_hash,
            &workspace.input_hash,
        );
        workspace.ran_at = 300;
        record_fresh_check_observation(db.clone(), workspace).unwrap();
        let read_in_tree = |commit: &str| {
            get_check_result_observation_at_revision(
                db.clone(),
                "project-a",
                commit,
                "rust",
                "env-a",
                1,
                Some(&ConfigRevision::InTreeCommit(commit.into())),
                None,
                None,
                None,
                0,
            )
            .unwrap()
            .unwrap()
        };
        assert_eq!(read_in_tree("commit-2").observation_id, "obs-1");
        let mut folded = observation("obs-folded", "fold-code", "env-a");
        folded.governing_revision = ConfigRevision::InTreeCommit("before-fold".into());
        folded.sealed_coordinate = SealedCheckCoordinate::new(
            &folded.commit_sha,
            folded.governing_revision.clone(),
            &folded.tree_hash,
            &folded.input_hash,
        );
        record_fresh_check_observation(db.clone(), folded).unwrap();
        assert_eq!(
            read_in_tree("fold-code").governing_revision,
            Some(ConfigRevision::InTreeCommit("before-fold".into()))
        );
        db.execute("INSERT INTO check_result_commit_aliases
            (project_id,commit_sha,check_name,environment_fingerprint,result_schema_version,
             source_observation_id,tree_hash,input_hash,disposition,evaluated_at,defined_by_commit_sha)
            SELECT project_id,'legacy-code',check_name,environment_fingerprint,result_schema_version,
             source_observation_id,tree_hash,input_hash,disposition,evaluated_at,NULL
            FROM check_result_commit_aliases WHERE commit_sha='commit-2'", ()).await.unwrap();
        assert_eq!(read_in_tree("legacy-code").governing_revision, None);
    }
    #[tokio::test]
    async fn observation_row_alone_retains_durable_evaluation_metadata() {
        let db = cache_db().await;
        let mut write = observation("obs-durable", "commit-durable", "environment-durable");
        write.reusable = false;
        write.non_reusable_reason = Some("unsealed execution coordinate".to_string());
        record_fresh_check_observation(db.clone(), write).unwrap();

        let metadata = db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT commit_sha, tree_hash, input_hash, environment_fingerprint,
                            executor_id, executor_device_id, executor_connection_generation,
                            executor_slot_id, executor_lease_epoch, reusable, non_reusable_reason
                       FROM check_result_observations WHERE id='obs-durable'",
                            (),
                        )
                        .await?;
                    let row = rows.next().await?.expect("durable observation");
                    Ok::<_, cairn_core_base::storage::DbError>((
                        row.text(0)?,
                        row.text(1)?,
                        row.text(2)?,
                        row.text(3)?,
                        row.opt_text(4)?,
                        row.opt_text(5)?,
                        row.opt_i64(6)?,
                        row.opt_text(7)?,
                        row.opt_i64(8)?,
                        row.i64(9)? != 0,
                        row.opt_text(10)?,
                    ))
                })
            })
            .await
            .unwrap();

        assert_eq!(metadata.4.as_deref(), Some("executor-1"));
        assert_eq!(metadata.5.as_deref(), Some("device-1"));
        assert_eq!(metadata.6, Some(2));
        assert_eq!(metadata.7.as_deref(), Some("cell-1"));
        assert_eq!(metadata.8, Some(3));
        assert!(!metadata.9);
        assert_eq!(
            metadata.10.as_deref(),
            Some("unsealed execution coordinate")
        );
    }
    #[tokio::test]
    async fn infra_shaped_verdict_environment_cannot_cross_row_families() {
        let db = cache_db().await;
        let environment = infra_suppression_scope("job-evil", "commit-x");

        let mut verdict = observation("obs-evil-1", "commit-x", &environment);
        verdict.job_id = Some("job-evil".to_string());
        record_fresh_check_observation(db.clone(), verdict).unwrap();
        db.execute(
            "UPDATE check_result_cache
                SET infra_failure_streak=41, infra_escalated_at=123
              WHERE row_family='verdict' AND environment_fingerprint=?1",
            (environment.as_str(),),
        )
        .await
        .unwrap();

        drive_scope_to_bound(&db, "rust", "input-rust", "job-evil", "commit-x");
        assert!(get_suppressed_check_result(
            db.clone(),
            "project-a",
            "rust",
            "input-rust",
            &InfraScopes::head_only("job-evil", "commit-x"),
        )
        .unwrap()
        .is_some());

        let mut second_verdict = observation("obs-evil-2", "commit-x", &environment);
        second_verdict.job_id = Some("job-evil".to_string());
        second_verdict.infra_reset_scopes = vec![environment.clone()];
        second_verdict.ran_at = 200;
        record_fresh_check_observation(db.clone(), second_verdict).unwrap();

        let families = db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT row_family, infra_failure_streak, infra_escalated_at
                   FROM check_result_cache
                  WHERE project_id='project-a' AND check_name='rust' AND input_hash='input-rust'
                  ORDER BY row_family",
                            (),
                        )
                        .await?;
                    let mut values = Vec::new();
                    while let Some(row) = rows.next().await? {
                        values.push((row.text(0)?, row.i64(1)?, row.opt_i64(2)?));
                    }
                    Ok::<_, cairn_core_base::storage::DbError>(values)
                })
            })
            .await
            .unwrap();
        assert_eq!(
            families,
            vec![
                ("infra_suppression".to_string(), 0, None),
                ("verdict".to_string(), 41, Some(123)),
            ]
        );
        assert!(get_suppressed_check_result(
            db.clone(),
            "project-a",
            "rust",
            "input-rust",
            &InfraScopes::head_only("job-evil", "commit-x"),
        )
        .unwrap()
        .is_none());
        assert!(get_exact_reusable_check_result(
            db,
            "project-a",
            "rust",
            "input-rust",
            &environment,
            1
        )
        .unwrap()
        .is_some());
    }
    #[tokio::test]
    async fn a_row_without_definition_provenance_is_never_an_exact_hit() {
        let db = cache_db().await;
        record_fresh_check_observation(db.clone(), observation("obs-1", "commit-1", "env-a"))
            .unwrap();
        let hit = |db: Arc<LocalDb>| {
            get_exact_reusable_check_result(db, "project-a", "rust", "input-rust", "env-a", 1)
                .unwrap()
                .is_some()
        };
        assert!(hit(db.clone()), "a fully provenanced row is reusable");

        db.execute(
            "UPDATE check_result_cache SET defined_by_commit_sha = NULL, config_source = NULL WHERE check_name='rust'",
            (),
        )
        .await
        .unwrap();
        assert!(!hit(db.clone()), "a legacy hot row is not an exact hit");

        db.execute(
            "UPDATE check_result_cache SET defined_by_commit_sha = 'commit-1', config_source='in_tree' WHERE check_name='rust'",
            (),
        )
        .await
        .unwrap();
        assert!(hit(db.clone()));
        db.execute(
            "INSERT INTO check_result_observations (
                 id, project_id, commit_sha, tree_hash, check_name, input_hash,
                 environment_fingerprint, exit_code, verdict, complete, reusable,
                 parser_version, result_schema_version, ran_at, duration_ms, cadence,
                 output_tail
             ) VALUES ('obs-legacy','project-a','commit-0','tree-commit-0','rust','input-rust',
                       'env-a',0,'passed',1,1,1,1,1,1,'review','ok')",
            (),
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE check_result_cache SET source_observation_id = 'obs-legacy' WHERE check_name='rust'",
            (),
        )
        .await
        .unwrap();
        assert!(
            !hit(db.clone()),
            "an observation with no defining commit cannot be reused"
        );
    }
    #[tokio::test]
    async fn main_incident_source_is_atomic_with_the_canonical_observation() {
        let db = cache_db().await;
        let mut invalid = observation("main-invalid", "commit-invalid", "env-a");
        invalid.cadence = "main".into();
        invalid.tests[0].status = "unknown".into();
        assert!(record_fresh_check_observation(db.clone(), invalid).is_err());
        assert_eq!(
            db.query_one("SELECT COUNT(*) FROM main_incident_sources", (), |row| row
                .i64(0))
                .await
                .unwrap(),
            0
        );

        db.execute_batch(
            "CREATE TRIGGER reject_main_source BEFORE INSERT ON main_incident_sources
             BEGIN SELECT RAISE(ABORT,'source write failure'); END;",
        )
        .await
        .unwrap();
        let mut blocked = observation("main-source-blocked", "commit-blocked", "env-a");
        blocked.cadence = "main".into();
        assert!(record_fresh_check_observation(db.clone(), blocked).is_err());
        assert_eq!(
            db.query_one(
                "SELECT COUNT(*) FROM check_result_observations WHERE id='main-source-blocked'",
                (),
                |row| row.i64(0)
            )
            .await
            .unwrap(),
            0,
            "source failure must roll back canonical observation"
        );
        db.execute_batch("DROP TRIGGER reject_main_source;")
            .await
            .unwrap();

        let mut valid = observation("main-valid", "commit-valid", "env-a");
        valid.cadence = "main".into();
        record_fresh_check_observation(db.clone(), valid.clone()).unwrap();
        record_fresh_check_observation(db.clone(), valid).unwrap();
        let sources = crate::incident_sources::pending_sources(&db, 10, i64::MAX)
            .await
            .unwrap();
        assert_eq!(sources.len(), 1);
        assert_eq!(
            sources[0].draft.observation_id.as_deref(),
            Some("main-valid")
        );
        db.execute(
            "DELETE FROM check_result_observations WHERE id='main-valid'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            db.query_one(
                "SELECT COUNT(*) FROM check_result_observations WHERE id='main-valid'",
                (),
                |row| row.i64(0)
            )
            .await
            .unwrap(),
            1,
            "pending source retains its canonical observation"
        );
        crate::incident_sources::finish_source(
            &db,
            "project-a",
            "observation:main-valid",
            None,
            99,
        )
        .await
        .unwrap();
        db.execute(
            "DELETE FROM check_result_observations WHERE id='main-valid'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            db.query_one(
                "SELECT COUNT(*) FROM check_result_observations WHERE id='main-valid'",
                (),
                |row| row.i64(0)
            )
            .await
            .unwrap(),
            0,
            "processed source no longer holds retention"
        );
    }
    #[tokio::test]
    async fn invalid_test_row_rolls_back_entire_fresh_observation() {
        let db = cache_db().await;
        let mut invalid = observation("obs-invalid", "commit-invalid", "env-a");
        invalid.tests[0].status = "unknown".to_string();
        assert!(record_fresh_check_observation(db.clone(), invalid).is_err());
        assert!(get_check_result_observation(
            db.clone(),
            "project-a",
            "commit-invalid",
            "rust",
            "env-a",
            1,
            None,
            None,
            Some(100),
            0,
        )
        .unwrap()
        .is_none());
        assert!(get_reusable_check_observation_id(
            db,
            "project-a",
            "rust",
            "input-rust",
            "env-a",
            1,
        )
        .unwrap()
        .is_none());
    }
    #[tokio::test]
    async fn reused_observation_id_requires_exact_payload_without_extending_tests() {
        let db = cache_db().await;
        let original = observation("obs-1", "commit-1", "env-a");
        record_fresh_check_observation(db.clone(), original.clone()).unwrap();
        record_fresh_check_observation(db.clone(), original).unwrap();

        let mut conflicting = observation("obs-1", "commit-1", "env-a");
        conflicting.tests.push(CheckTestResultRow {
            test_id: "crate::must_not_appear".to_string(),
            status: "passed".to_string(),
            duration_ms: Some(2),
            attempt_count: Some(1),
            failure_excerpt: None,
            skip_reason: None,
            declaration_source: None,
            flaky: false,
            started_offset_ms: None,
            duration_approximate: false,
        });
        assert!(record_fresh_check_observation(db.clone(), conflicting).is_err());

        let loaded = get_check_result_observation(
            db,
            "project-a",
            "commit-1",
            "rust",
            "env-a",
            1,
            None,
            None,
            Some(100),
            0,
        )
        .unwrap()
        .expect("original observation remains visible");
        assert_eq!(loaded.tests.len(), 1);
        assert_eq!(loaded.tests[0].test_id, "crate::passes");
    }
    #[tokio::test]
    async fn later_fresh_observation_supersedes_alias_and_hot_projection() {
        let db = cache_db().await;
        record_fresh_check_observation(db.clone(), observation("obs-1", "commit-1", "env-a"))
            .unwrap();
        db.execute(
            "UPDATE check_result_cache SET source_observation_id=NULL, source_observation_evicted=1
              WHERE source_observation_id='obs-1'",
            (),
        )
        .await
        .unwrap();
        let retained = get_check_result(db.clone(), "project-a", "rust", "input-rust")
            .unwrap()
            .unwrap();
        assert!(retained.source_observation_evicted);
        assert!(retained.passed);
        let mut retry = observation("obs-2", "commit-1", "env-a");
        retry.ran_at = 200;
        retry.exit_code = 1;
        retry.verdict = "failed".to_string();
        retry.reusable = true;
        retry.output_tail = "retry result".to_string();
        record_fresh_check_observation(db.clone(), retry).unwrap();

        let observation_count = db
            .query_one(
                "SELECT COUNT(*) FROM check_result_observations WHERE id IN ('obs-1','obs-2')",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap();
        let alias_source = db
            .query_one(
                "SELECT source_observation_id FROM check_result_commit_aliases
                  WHERE project_id='project-a' AND commit_sha='commit-1' AND check_name='rust'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        let hot_source = db
            .query_one(
                "SELECT source_observation_id FROM check_result_cache
                  WHERE project_id='project-a' AND check_name='rust' AND input_hash='input-rust'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(observation_count, 2, "both immutable observations remain");
        assert_eq!(alias_source, "obs-2");
        assert_eq!(hot_source, "obs-2");
        let (evicted, passed) = db
            .query_one(
                "SELECT source_observation_evicted, passed FROM check_result_cache
                  WHERE project_id='project-a' AND check_name='rust' AND input_hash='input-rust'",
                (),
                |row| Ok((row.i64(0)?, row.i64(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(evicted, 0, "the retry's observation is live");
        assert_eq!(passed, 0);
    }
    #[tokio::test]
    async fn a_red_evaluations_result_stays_readable_after_a_later_green_on_its_key() {
        let db = cache_db().await;
        let mut red = observation("obs-red", "commit-1", "env-a");
        red.exit_code = 1;
        red.verdict = "failed".to_string();
        red.complete = false;
        red.selection = Some("full".to_string());
        red.reusable = false;
        red.non_reusable_reason = Some("incomplete result".to_string());
        red.tests = vec![CheckTestResultRow {
            test_id: "src/a.test.ts > a breaks".to_string(),
            status: "failed".to_string(),
            duration_ms: Some(3),
            attempt_count: Some(1),
            failure_excerpt: Some("AssertionError: expected 1 to be 2".to_string()),
            skip_reason: None,
            declaration_source: None,
            flaky: false,
            started_offset_ms: None,
            duration_approximate: false,
        }];
        record_fresh_check_observation(db.clone(), red).unwrap();
        let mut green = observation("obs-green", "commit-1", "env-a");
        green.ran_at = 200;
        record_fresh_check_observation(db.clone(), green).unwrap();

        let hot_source = db
            .query_one(
                "SELECT source_observation_id FROM check_result_cache
                  WHERE project_id='project-a' AND check_name='rust' AND input_hash='input-rust'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(hot_source, "obs-green");
        let (verdict, complete, selection, test_id, status, excerpt) = db
            .query_one(
                "SELECT o.verdict, o.complete, o.selection, t.test_id, t.status, t.failure_excerpt
                   FROM check_result_observations o
                   JOIN check_test_results t ON t.observation_id = o.id
                  WHERE o.id = 'obs-red'",
                (),
                |row| {
                    Ok((
                        row.text(0)?,
                        row.i64(1)?,
                        row.opt_text(2)?,
                        row.text(3)?,
                        row.text(4)?,
                        row.opt_text(5)?,
                    ))
                },
            )
            .await
            .unwrap();
        assert_eq!(
            (verdict.as_str(), complete, selection.as_deref()),
            ("failed", 0, Some("full"))
        );
        assert_eq!(
            (test_id.as_str(), status.as_str(), excerpt.as_deref()),
            (
                "src/a.test.ts > a breaks",
                "failed",
                Some("AssertionError: expected 1 to be 2")
            )
        );
    }
    fn record_infrastructure_death(db: &Arc<LocalDb>, id: &str, environment: &str, ran_at: i64) {
        let mut died = observation(id, "commit-1", environment);
        died.ran_at = ran_at;
        died.exit_code = 75;
        died.verdict = "failed".to_string();
        died.failure_kind = Some("infrastructure".to_string());
        died.reusable = false;
        died.non_reusable_reason = Some("infrastructure failure".to_string());
        died.output_tail = "cloud catalog lookup returned HTTP 404".to_string();
        died.tests.clear();
        record_fresh_check_observation(db.clone(), died).unwrap();
        store_check_result(
            db.clone(),
            CheckResultCacheWrite {
                input_hash: "input-rust".to_string(),
                environment_fingerprint: infra_suppression_scope("job-1", "commit-1"),
                ..failing_result("project-a", "tree-commit-1", "rust", Some("infrastructure"))
            },
        )
        .unwrap();
    }
    async fn pointers(db: &LocalDb, environment: &str) -> (String, String) {
        let alias = db
            .query_one(
                "SELECT source_observation_id FROM check_result_commit_aliases
                  WHERE project_id='project-a' AND commit_sha='commit-1' AND check_name='rust'
                    AND environment_fingerprint=?1",
                (environment.to_string(),),
                |row| row.text(0),
            )
            .await
            .unwrap();
        let hot = db
            .query_one(
                "SELECT source_observation_id FROM check_result_cache
                  WHERE project_id='project-a' AND check_name='rust' AND input_hash='input-rust'
                    AND environment_fingerprint=?1 AND row_family='verdict'",
                (environment.to_string(),),
                |row| row.text(0),
            )
            .await
            .unwrap();
        (alias, hot)
    }
    async fn assert_an_infrastructure_death_keeps(verdict: &str) {
        let db = cache_db().await;
        let mut answer = observation("obs-answer", "commit-1", "env-a");
        if verdict == "failed" {
            answer.exit_code = 1;
            answer.verdict = "failed".to_string();
            answer.tests[0].status = "failed".to_string();
            answer.output_tail = "assertion failed".to_string();
        }
        record_fresh_check_observation(db.clone(), answer).unwrap();
        record_infrastructure_death(&db, "obs-died", "env-a", 200);

        assert_eq!(
            db.query_one(
                "SELECT COUNT(*) FROM check_result_observations
                  WHERE id IN ('obs-answer','obs-died')",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap(),
            2,
            "{verdict}: both attempts stay recorded and citable"
        );
        assert_eq!(
            pointers(&db, "env-a").await,
            ("obs-answer".to_string(), "obs-answer".to_string()),
            "{verdict}: the attempt without a verdict must not displace the answer"
        );
        let sibling = db
            .query_one(
                "SELECT failure_kind FROM check_result_cache
                  WHERE project_id='project-a' AND check_name='rust' AND input_hash='input-rust'
                    AND environment_fingerprint=?1 AND row_family='infra_suppression'",
                (infra_suppression_scope("job-1", "commit-1"),),
                |row| row.opt_text(0),
            )
            .await
            .unwrap();
        assert_eq!(
            sibling.as_deref(),
            Some("infrastructure"),
            "{verdict}: the death is still recorded beside the answer, for the head that hit it"
        );
        let head = OwnedHeadVerdictKeys {
            base_lint: None,
            tree_hash: "tree-commit-1".to_string(),
            input_hashes: [("rust".to_string(), "input-rust".to_string())].into(),
            job_id: "job-1".to_string(),
            commit_sha: "commit-1".to_string(),
            base_commit: None,
            earlier_builds: Vec::new(),
            governing_revision: ConfigRevision::InTreeCommit("commit-1".into()),
            expected_toolchain: String::new(),
        };
        let reader = db.clone();
        let lanes = run_checkpoint_cache_db(async move {
            reader
                .read(move |conn| {
                    Box::pin(async move {
                        list_check_results_for_inputs_conn(
                            conn,
                            "project-a",
                            &Default::default(),
                            head.keys(),
                        )
                        .await
                    })
                })
                .await
                .map_err(|error| error.to_string())
        })
        .unwrap();
        assert_eq!(lanes.len(), 1, "{verdict}: one lane, one state");
        assert_eq!(lanes[0].row.passed, verdict == "passed");
        assert_eq!(
            lanes[0].row.failure_kind, None,
            "{verdict}: select_lane_row shows the answer"
        );
        let attempt = lanes[0]
            .newer_attempt
            .as_ref()
            .expect("the death is noted beside the answer");
        assert_eq!(attempt.failure_kind.as_deref(), Some("infrastructure"));
        crate::verdict::newer_attempt_note(&lanes[0]).unwrap();
        let reused =
            get_exact_reusable_check_result(db, "project-a", "rust", "input-rust", "env-a", 1)
                .unwrap()
                .expect("the answer stays reusable for these inputs");
        assert_eq!(reused.passed, verdict == "passed");
    }
    #[tokio::test]
    async fn an_infrastructure_death_keeps_the_red_it_did_not_judge() {
        assert_an_infrastructure_death_keeps("failed").await;
    }
    #[tokio::test]
    async fn an_infrastructure_death_keeps_a_legacy_alias_answer() {
        let db = cache_db().await;
        record_fresh_check_observation(db.clone(), observation("obs-answer", "commit-1", "env-a"))
            .unwrap();
        db.execute(
            "DELETE FROM check_result_commit_aliases
              WHERE project_id='project-a' AND commit_sha='commit-1' AND check_name='rust'",
            (),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO check_result_commit_aliases
                (project_id,commit_sha,check_name,environment_fingerprint,result_schema_version,
                 source_observation_id,tree_hash,input_hash,disposition,evaluated_at,defined_by_commit_sha)
             VALUES ('project-a','commit-1','rust','env-a',1,'obs-answer','tree-commit-1',
                     'input-rust','fresh',100,NULL)",
            (),
        )
        .await
        .unwrap();

        record_infrastructure_death(&db, "obs-died", "env-a", 200);

        assert_eq!(
            pointers(&db, "env-a").await,
            ("obs-answer".to_string(), "obs-answer".to_string()),
            "the attempt without a verdict must not displace a legacy alias's answer"
        );
        let provenance = db
            .query_one(
                "SELECT defined_by_commit_sha FROM check_result_commit_aliases
                  WHERE project_id='project-a' AND commit_sha='commit-1' AND check_name='rust'",
                (),
                |row| row.opt_text(0),
            )
            .await
            .unwrap();
        assert_eq!(
            provenance, None,
            "the legacy alias itself is left unchanged"
        );
    }
    #[tokio::test]
    async fn attempts_without_a_verdict_advance_until_an_answer_arrives() {
        let db = cache_db().await;
        record_infrastructure_death(&db, "obs-died-1", "env-a", 100);
        record_infrastructure_death(&db, "obs-died-2", "env-a", 200);
        assert_eq!(
            pointers(&db, "env-a").await,
            ("obs-died-2".to_string(), "obs-died-2".to_string()),
            "with no answer, the newest attempt stands alone"
        );

        let mut red = observation("obs-red", "commit-1", "env-a");
        red.ran_at = 300;
        red.exit_code = 1;
        red.verdict = "failed".to_string();
        red.tests[0].status = "failed".to_string();
        record_fresh_check_observation(db.clone(), red).unwrap();
        assert_eq!(
            pointers(&db, "env-a").await,
            ("obs-red".to_string(), "obs-red".to_string()),
            "an answer replaces the attempts before it"
        );
    }
    #[tokio::test]
    async fn a_death_in_another_environment_leaves_this_environments_answer_alone() {
        let db = cache_db().await;
        record_fresh_check_observation(db.clone(), observation("obs-green", "commit-1", "env-a"))
            .unwrap();
        record_infrastructure_death(&db, "obs-died", "env-b", 200);

        assert_eq!(
            pointers(&db, "env-a").await,
            ("obs-green".to_string(), "obs-green".to_string())
        );
        assert_eq!(
            pointers(&db, "env-b").await,
            ("obs-died".to_string(), "obs-died".to_string())
        );
    }
    #[tokio::test]
    async fn non_reusable_fresh_result_is_visible_but_cannot_be_reused() {
        let db = cache_db().await;
        let mut failed = observation("obs-failed", "commit-failed", "env-a");
        failed.exit_code = 1;
        failed.verdict = "failed".to_string();
        failed.reusable = false;
        failed.non_reusable_reason = Some("failed verdict".to_string());
        record_fresh_check_observation(db.clone(), failed).unwrap();

        let visible = list_check_results(db.clone(), "project-a", "tree-commit-failed").unwrap();
        assert_eq!(visible.len(), 1);
        assert!(!visible[0].passed);
        assert!(
            get_exact_reusable_check_result(db, "project-a", "rust", "input-rust", "env-a", 1,)
                .unwrap()
                .is_none()
        );
    }
    #[tokio::test]
    async fn complete_genuine_red_is_an_exact_reusable_verdict() {
        let db = cache_db().await;
        let mut failed = observation("obs-failed", "commit-failed", "env-a");
        failed.exit_code = 1;
        failed.verdict = "failed".to_string();
        failed.reusable = true;
        failed.output_tail = "assertion failed".to_string();
        record_fresh_check_observation(db.clone(), failed).unwrap();

        let hit =
            get_exact_reusable_check_result(db, "project-a", "rust", "input-rust", "env-a", 1)
                .unwrap()
                .expect("a complete genuine red is a verdict");
        assert!(!hit.passed);
        assert_eq!(hit.output_tail, "assertion failed");
    }
    #[tokio::test]
    async fn source_observations_and_aliases_are_immutable() {
        let db = cache_db().await;
        record_fresh_check_observation(db.clone(), observation("obs-1", "commit-1", "env-a"))
            .unwrap();
        assert!(db
            .execute(
                "UPDATE check_result_observations SET output_tail='changed' WHERE id='obs-1'",
                ()
            )
            .await
            .is_err());
        assert!(db.execute("UPDATE check_result_commit_aliases SET disposition='cached' WHERE source_observation_id='obs-1'", ()).await.is_err());
    }
    #[tokio::test]
    async fn deleting_a_project_cascades_observation_history() {
        let db = cache_db().await;
        record_fresh_check_observation(db.clone(), observation("obs-1", "commit-1", "env-a"))
            .unwrap();
        db.execute("DELETE FROM projects WHERE id='project-a'", ())
            .await
            .unwrap();
        assert!(get_check_result_observation(
            db.clone(),
            "project-a",
            "commit-1",
            "rust",
            "env-a",
            1,
            None,
            None,
            Some(100),
            0,
        )
        .unwrap()
        .is_none());
        assert!(get_reusable_check_observation_id(
            db,
            "project-a",
            "rust",
            "input-rust",
            "env-a",
            1,
        )
        .unwrap()
        .is_none());
    }
    #[tokio::test]
    async fn check_result_cache_round_trips_job_id_and_cached_stamp() {
        let db = cache_db().await;
        let mut write = test_result("project-a", "input-a", "rust");
        write.job_id = Some("job-1".to_string());
        write.cached = Some(false);
        store_check_result(db.clone(), write).unwrap();

        let row = get_check_result(db.clone(), "project-a", "rust", "input-a")
            .unwrap()
            .expect("stored result should be cached");
        assert_eq!(row.job_id.as_deref(), Some("job-1"));
        assert_eq!(row.cached, Some(false));

        let mut restamp = test_result("project-a", "tree-2", "rust");
        restamp.input_hash = "input-a".to_string();
        restamp.job_id = Some("job-1".to_string());
        restamp.cached = Some(true);
        store_check_result(db.clone(), restamp).unwrap();

        let row = get_check_result(db, "project-a", "rust", "input-a")
            .unwrap()
            .expect("restamped result should remain cached");
        assert_eq!(row.cached, Some(true));
    }
    #[tokio::test]
    async fn restamp_moves_tree_pointer_for_listing() {
        let db = cache_db().await;
        let mut r1 = test_result("project-a", "tree-1", "rust");
        r1.input_hash = "IH".to_string();
        store_check_result(db.clone(), r1).unwrap();
        assert_eq!(
            list_check_results(db.clone(), "project-a", "tree-1")
                .unwrap()
                .len(),
            1
        );

        let mut r2 = test_result("project-a", "tree-2", "rust");
        r2.input_hash = "IH".to_string();
        store_check_result(db.clone(), r2).unwrap();

        assert!(list_check_results(db.clone(), "project-a", "tree-1")
            .unwrap()
            .is_empty());
        let rows = list_check_results(db, "project-a", "tree-2").unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].check_name, "rust");
    }
    #[tokio::test]
    async fn store_check_result_replaces_red_with_later_red() {
        let db = cache_db().await;
        let mut initial = test_result("project-a", "input-a", "rust");
        initial.exit_code = 2;
        initial.passed = false;
        initial.output_tail = "first failure".to_string();
        store_check_result(db.clone(), initial).unwrap();

        let mut replacement = test_result("project-a", "input-a", "rust");
        replacement.exit_code = 1;
        replacement.passed = false;
        replacement.output_tail = "failed".to_string();
        replacement.duration_ms = 456;
        replacement.target_results_json = Some("{\"targets\":[]}".to_string());
        store_check_result(db.clone(), replacement).unwrap();

        assert!(get_check_result(db.clone(), "project-a", "rust", "input-a")
            .unwrap()
            .is_none());
        let row = list_check_results(db, "project-a", "input-a")
            .unwrap()
            .into_iter()
            .next()
            .expect("replacement should remain visible");
        assert_eq!(row.exit_code, 1);
        assert!(!row.passed);
        assert_eq!(row.output_tail, "failed");
        assert_eq!(row.duration_ms, 456);
        assert_eq!(row.target_results_json.as_deref(), Some("{\"targets\":[]}"));
    }
    async fn insert_row(
        db: &LocalDb,
        project_id: &str,
        tree_hash: &str,
        check_name: &str,
        passed: bool,
        output_tail: &str,
        ran_at: i64,
    ) {
        db.execute_script(format!(
            "INSERT INTO check_result_cache
               (project_id, tree_hash, input_hash, check_name, exit_code, passed,
                output_tail, duration_ms, ran_at)
             VALUES ('{project_id}', '{tree_hash}', '{tree_hash}', '{check_name}', {exit}, {passed},
                '{output_tail}', 10, {ran_at});",
            exit = if passed { 0 } else { 1 },
            passed = if passed { 1 } else { 0 },
        ))
        .await
        .unwrap();
    }
    #[tokio::test]
    async fn latest_per_check_picks_newest_tree_and_isolates_projects() {
        let db = cache_db().await;
        insert_row(&db, "project-a", "tree-old", "rust", false, "old fail", 100).await;
        insert_row(&db, "project-a", "tree-new", "rust", true, "new pass", 200).await;
        insert_row(&db, "project-a", "tree-new", "frontend", true, "fe", 150).await;
        insert_row(&db, "project-b", "tree-new", "rust", true, "other", 999).await;

        let rows = list_latest_check_results_for_project(db, "project-a").unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].check_name, "frontend");
        assert_eq!(rows[1].check_name, "rust");
        assert_eq!(rows[1].tree_hash, "tree-new");
    }
    #[tokio::test]
    async fn latest_per_check_breaks_ran_at_ties_deterministically() {
        let db = cache_db().await;
        insert_row(&db, "project-a", "tree-aaa", "rust", false, "a", 500).await;
        insert_row(&db, "project-a", "tree-bbb", "rust", true, "b", 500).await;

        let rows = list_latest_check_results_for_project(db, "project-a").unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].tree_hash, "tree-bbb");
    }
    async fn insert_job_row(
        db: &LocalDb,
        tree_hash: &str,
        check_name: &str,
        job_id: &str,
        passed: bool,
        ran_at: i64,
    ) {
        db.execute_script(format!(
            "INSERT INTO check_result_cache
               (project_id, tree_hash, input_hash, check_name, exit_code, passed,
                output_tail, duration_ms, ran_at, job_id)
             VALUES ('project-a', '{tree_hash}', '{tree_hash}', '{check_name}', {exit}, {passed},
                'out', 10, {ran_at}, '{job_id}');",
            exit = if passed { 0 } else { 1 },
            passed = if passed { 1 } else { 0 },
        ))
        .await
        .unwrap();
    }
    #[tokio::test]
    async fn latest_passing_for_job_ignores_a_newer_sibling_branch() {
        let db = cache_db().await;
        insert_job_row(&db, "tree-mine", "frontend", "job-mine", true, 100).await;
        insert_job_row(&db, "tree-sibling", "frontend", "job-sibling", true, 200).await;

        let rows = list_latest_passing_check_results_for_job(db, "job-mine").unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].tree_hash, "tree-mine",
            "a sibling job's newer tree must not become this job's baseline"
        );
    }
    #[tokio::test]
    async fn latest_passing_for_job_survives_a_newer_failure() {
        let db = cache_db().await;
        insert_job_row(&db, "tree-green", "frontend", "job-mine", true, 100).await;
        insert_job_row(&db, "tree-red", "frontend", "job-mine", false, 200).await;

        let rows = list_latest_passing_check_results_for_job(db, "job-mine").unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].tree_hash, "tree-green");
        assert!(rows[0].passed);
    }
    #[tokio::test]
    async fn latest_passing_for_job_picks_newest_green_per_check() {
        let db = cache_db().await;
        insert_job_row(&db, "tree-1", "frontend", "job-mine", true, 100).await;
        insert_job_row(&db, "tree-2", "frontend", "job-mine", true, 300).await;
        insert_job_row(&db, "tree-3", "rust", "job-mine", true, 200).await;

        let rows = list_latest_passing_check_results_for_job(db, "job-mine").unwrap();
        let observed: Vec<(&str, &str)> = rows
            .iter()
            .map(|r| (r.check_name.as_str(), r.tree_hash.as_str()))
            .collect();
        assert_eq!(observed, vec![("frontend", "tree-2"), ("rust", "tree-3")]);
    }
    #[tokio::test]
    async fn a_lane_keeps_the_verdict_over_a_newer_attempt_that_produced_none() {
        async fn frontend_lanes(db: &LocalDb) -> Vec<crate::verdict::LaneRow> {
            db.read(|conn| {
                Box::pin(async move {
                    let input_hashes = std::collections::HashMap::from([(
                        "frontend".to_string(),
                        "input".to_string(),
                    )]);
                    let governing = ConfigRevision::InTreeCommit("commit".into());
                    list_check_results_for_inputs_conn(
                        conn,
                        "project-a",
                        &Default::default(),
                        HeadVerdictKeys {
                            base_lint: None,
                            tree_hash: "tree",
                            input_hashes: &input_hashes,
                            job_id: "job-1",
                            commit_sha: "commit",
                            base_commit: None,
                            earlier_builds: &[],
                            governing_revision: &governing,
                            expected_toolchain: "",
                        },
                    )
                    .await
                })
            })
            .await
            .unwrap()
        }
        use cairn_db::storage::retention::{run_rules, Eviction, EvictorBudget, EvictorState};
        for (pass_at, infra_at) in [(100, 200), (200, 100)] {
            let db = cache_db().await;
            db.execute_script("INSERT INTO jobs (id,project_id,status,uri_segment,node_name,created_at,updated_at)
                VALUES ('job-1','project-a','running','b','b',1,1);")
                .await.unwrap();
            db.execute_script(format!(
                "
                INSERT INTO check_result_cache
                   (project_id, tree_hash, input_hash, check_name, exit_code, passed,
                    output_tail, duration_ms, ran_at, job_id, cached, failure_kind,
                    environment_fingerprint)
                 VALUES
                   ('project-a', 'tree', 'input', 'frontend', 0, 1, 'ok', 10, {pass_at},
                    'job-1', 0, NULL, 'env-local'),
                   ('project-a', 'tree', 'input', 'frontend', 1, 0,
                    'cloud catalog lookup returned HTTP 404', 10, {infra_at}, 'job-1', 0,
                    'infrastructure', 'env-fedora');
                "
            ))
            .await
            .unwrap();

            let report = run_rules(
                &db,
                chrono::Utc::now().timestamp(),
                EvictorBudget::PRODUCTION,
                &mut EvictorState::default(),
                &[Eviction::OldCheckCache],
            )
            .await;
            assert!(report.rules[0].error.is_none(), "{report}");
            let lanes = frontend_lanes(&db).await;
            assert_eq!(lanes.len(), 1);
            assert!(lanes[0].row.passed, "the pass answers the lane");
            assert_eq!(lanes[0].row.failure_kind, None);
            assert_eq!(
                lanes[0]
                    .newer_attempt
                    .as_ref()
                    .map(|attempt| attempt.ran_at),
                (infra_at > pass_at).then_some(infra_at),
                "only an attempt newer than the verdict is noted"
            );
            db.execute_script("UPDATE jobs SET status='complete' WHERE id='job-1';")
                .await
                .unwrap();
            let report = run_rules(
                &db,
                chrono::Utc::now().timestamp(),
                EvictorBudget::PRODUCTION,
                &mut EvictorState::default(),
                &[Eviction::OldCheckCache],
            )
            .await;
            assert!(report.rules[0].error.is_none(), "{report}");
            assert!(frontend_lanes(&db).await.is_empty());
        }
    }
    #[tokio::test]
    async fn pass_is_monotonic_and_preserves_provenance_against_late_red() {
        let db = cache_db().await;
        let mut pass = test_result("project-a", "input-monotonic", "rust");
        pass.executor_id = Some("executor-a".to_string());
        pass.executor_device_id = Some("device-a".to_string());
        pass.executor_connection_generation = Some(7);
        pass.executor_cell_id = Some("slot-a".to_string());
        pass.executor_lease_epoch = Some(9);
        pass.executor_started_at_unix_ms = Some(100);
        pass.executor_finished_at_unix_ms = Some(200);
        pass.toolchain_fingerprint = Some("rustc=test;bun=test".to_string());
        store_check_result(db.clone(), pass).unwrap();

        let mut red = test_result("project-a", "input-monotonic", "rust");
        red.passed = false;
        red.exit_code = 1;
        red.output_tail = "late failure".to_string();
        red.executor_id = Some("executor-b".to_string());
        store_check_result(db.clone(), red).unwrap();

        let row = get_check_result(db.clone(), "project-a", "rust", "input-monotonic")
            .unwrap()
            .expect("pass remains reusable");
        assert!(row.passed);
        assert_eq!(row.executor_id.as_deref(), Some("executor-a"));
        assert_eq!(row.executor_device_id.as_deref(), Some("device-a"));
        assert_eq!(row.executor_connection_generation, Some(7));
        assert_eq!(row.executor_cell_id.as_deref(), Some("slot-a"));
        assert_eq!(row.executor_lease_epoch, Some(9));
        assert_eq!(row.executor_started_at_unix_ms, Some(100));
        assert_eq!(row.executor_finished_at_unix_ms, Some(200));
        assert_eq!(
            row.toolchain_fingerprint.as_deref(),
            Some("rustc=test;bun=test")
        );

        let attributed =
            list_check_results_for_executor_generation(db, "project-a", "executor-a", 7).unwrap();
        assert_eq!(attributed.len(), 1);
        assert_eq!(attributed[0].input_hash, "input-monotonic");
    }
    #[tokio::test]
    async fn reusable_lookup_honors_declared_platform_and_returns_source_identity() {
        let db = cache_db().await;
        let source = observation("obs-trust", "commit-trust", "declared-env");
        record_fresh_check_observation(db.clone(), source).unwrap();

        let reused = get_reusable_check_result(
            db,
            ReusableCheckLookup {
                governing_revision: &ConfigRevision::InTreeCommit("test".into()),
                project_id: "project-a",
                check_name: "rust",
                input_hash: "input-rust",
                verdict_platforms: &["macos".into(), "linux".into()],
                executor_ids: None,
                check_semantics_id: cairn_checkenv::check_semantics_identity(),
                verdict_environment_hash: "declared-env",
                result_schema_version: 1,
            },
        )
        .unwrap()
        .expect("linux is in the declared trust set");
        assert_eq!(reused.source_observation_id, "obs-trust");
        assert_eq!(reused.environment_fingerprint, "declared-env");
    }
    #[tokio::test]
    async fn a_qualified_platform_is_answered_only_by_its_recorded_architecture() {
        for (recorded, qualified_answers) in [
            (Some("x86_64"), true),
            (Some("aarch64"), false),
            (None, false),
        ] {
            let db = cache_db().await;
            let mut source = observation("obs-arch", "commit-a", "declared-env");
            source.verdict_platform = Some("linux".into());
            source.verdict_arch = recorded.map(str::to_string);
            record_fresh_check_observation(db.clone(), source).unwrap();
            let revision = ConfigRevision::InTreeCommit("commit-a".into());
            let answers = |platforms: &[&str]| {
                let platforms: Vec<String> = platforms.iter().map(|p| p.to_string()).collect();
                let lookup = || ReusableCheckLookup {
                    governing_revision: &revision,
                    project_id: "project-a",
                    check_name: "rust",
                    input_hash: "input-rust",
                    verdict_platforms: &platforms,
                    executor_ids: None,
                    check_semantics_id: cairn_checkenv::check_semantics_identity(),
                    verdict_environment_hash: "declared-env",
                    result_schema_version: 1,
                };
                (
                    get_reusable_check_result(db.clone(), lookup())
                        .unwrap()
                        .is_some(),
                    get_exact_check_observation(db.clone(), lookup(), "commit-a", "tree-commit-a")
                        .unwrap()
                        .is_some(),
                )
            };
            assert_eq!(answers(&["linux"]), (true, true), "{recorded:?}");
            for platforms in [&["linux/x86_64"][..], &["linux/x86_64", "macos"]] {
                assert_eq!(
                    answers(platforms),
                    (qualified_answers, qualified_answers),
                    "{recorded:?} for {platforms:?}"
                );
            }
        }
    }

    async fn reused_by_key_and_exactly(
        runner_build: Option<&str>,
        semantics: Option<&str>,
    ) -> (Arc<LocalDb>, Option<String>, bool) {
        let db = cache_db().await;
        let mut source = observation("obs-build", "commit-a", "declared-env");
        source.environment_fingerprint = "older-executor-fingerprint".into();
        source.runner_build_id = runner_build.map(str::to_string);
        source.check_semantics_id = semantics.map(str::to_string);
        record_fresh_check_observation(db.clone(), source).unwrap();
        let revision = ConfigRevision::InTreeCommit("commit-a".into());
        let platforms = ["linux".to_string()];
        let lookup = || ReusableCheckLookup {
            governing_revision: &revision,
            project_id: "project-a",
            check_name: "rust",
            input_hash: "input-rust",
            verdict_platforms: &platforms,
            executor_ids: None,
            check_semantics_id: cairn_checkenv::check_semantics_identity(),
            verdict_environment_hash: "declared-env",
            result_schema_version: 1,
        };
        let by_key = get_reusable_check_result(db.clone(), lookup())
            .unwrap()
            .map(|reused| reused.source_observation_id);
        let exact = get_exact_check_observation(db.clone(), lookup(), "commit-a", "tree-commit-a")
            .unwrap()
            .is_some();
        (db, by_key, exact)
    }

    #[tokio::test]
    async fn another_build_with_the_same_check_semantics_answers() {
        let (_, by_key, exact) = reused_by_key_and_exactly(
            Some("source-v1:another-build"),
            Some(cairn_checkenv::check_semantics_identity()),
        )
        .await;
        assert_eq!(by_key.as_deref(), Some("obs-build"));
        assert!(exact, "the exact-head gate reads the same identity");
    }

    #[tokio::test]
    async fn the_same_build_under_other_check_semantics_does_not_answer() {
        let (_, by_key, exact) = reused_by_key_and_exactly(
            Some(cairn_checkenv::implementation_identity()),
            Some("semantics-v1:other"),
        )
        .await;
        assert_eq!(by_key, None);
        assert!(!exact);
    }

    #[tokio::test]
    async fn a_row_without_check_semantics_is_surfaced_only_through_its_build() {
        let (db, by_key, exact) =
            reused_by_key_and_exactly(Some("source-v1:legacy-build"), None).await;
        assert_eq!(by_key, None);
        assert!(!exact);
        assert_eq!(
            earlier_semantics_at_tree(db, "project-a", "tree-commit-a", "commit-a").unwrap(),
            vec!["source-v1:legacy-build".to_string()]
        );
    }

    #[tokio::test]
    async fn reusable_lookup_honors_a_requested_platform_and_machine() {
        let db = cache_db().await;
        let mut source = observation("obs-mac", "commit-mac", "declared-env");
        source.verdict_platform = Some("macos".into());
        source.executor_id = Some("executor-mac".into());
        record_fresh_check_observation(db.clone(), source).unwrap();
        let lookup = |platforms: &'static [&'static str], ids: Option<Vec<String>>| {
            let platforms: Vec<String> = platforms.iter().map(|p| p.to_string()).collect();
            get_reusable_check_result(
                db.clone(),
                ReusableCheckLookup {
                    governing_revision: &ConfigRevision::InTreeCommit("test".into()),
                    project_id: "project-a",
                    check_name: "rust",
                    input_hash: "input-rust",
                    verdict_platforms: &platforms,
                    executor_ids: ids.as_deref(),
                    check_semantics_id: cairn_checkenv::check_semantics_identity(),
                    verdict_environment_hash: "declared-env",
                    result_schema_version: 1,
                },
            )
            .unwrap()
            .map(|reused| reused.source_observation_id)
        };

        assert_eq!(
            lookup(&["linux", "macos"], None).as_deref(),
            Some("obs-mac")
        );
        assert_eq!(
            lookup(&["linux"], None),
            None,
            "a Linux request ignores macOS evidence"
        );
        assert_eq!(
            lookup(&["linux", "macos"], Some(vec!["executor-mac".into()])).as_deref(),
            Some("obs-mac")
        );
        assert_eq!(
            lookup(&["linux", "macos"], Some(vec!["executor-other".into()])),
            None,
            "a named machine is not answered by its sibling"
        );
        assert_eq!(
            lookup(&["linux", "macos"], Some(Vec::new())),
            None,
            "a name no machine carries admits nothing"
        );
    }
}

pub async fn resolve_job_logical_head(
    dbs: &cairn_core_base::db::DbState,
    jj_binary_path: &str,
    config_dir: &std::path::Path,
    job_id: &str,
) -> Result<String, JobLogicalHeadError> {
    let db = cairn_core_base::routing::owning_db_for_job(dbs, job_id)
        .await
        .map_err(|error| JobLogicalHeadError::Failed(error.to_string()))?;
    let JobBranchCoordinate { branch, repository } = job_branch_coordinate(&db, job_id).await?;
    let repository = std::path::PathBuf::from(repository);
    let coordinate_repository = {
        let jj_binary_path = jj_binary_path.to_owned();
        let config_dir = config_dir.to_path_buf();
        let project_repo = repository.clone();
        tokio::task::spawn_blocking(move || {
            let jj = cairn_core_base::jj::environment(&jj_binary_path, &config_dir);
            cairn_core_base::jj::coordinate_repository(&jj, &config_dir, &project_repo)
        })
        .await
        .map_err(|error| {
            JobLogicalHeadError::Failed(format!(
                "logical head coordinate repository task failed: {error}"
            ))
        })?
        .map_err(JobLogicalHeadError::Failed)?
    };
    cairn_vcs::resolve_coordinate(&coordinate_repository, &branch)
        .await
        .map_err(|error| {
            JobLogicalHeadError::Failed(format!("job branch '{branch}' is unresolvable: {error}"))
        })
}

pub type ReaderBaseKeys =
    std::collections::BTreeMap<String, crate::check_parsers::LintBaselineRecord>;

pub struct ReusedCheckVerdict {
    pub entry: crate::cache::CheckResultCacheEntry,
    pub source_observation_id: String,
    pub environment_fingerprint: String,
    pub number: u64,
}

pub async fn reusable_verdict_for_check_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_id: &str,
    governing_revision: &cairn_config::project_source::ConfigRevision,
    name: &str,
    check: &CheckCommand,
    input_hash: &str,
    expected_toolchain: &str,
) -> Option<ReusedCheckVerdict> {
    let runtime = crate::check_identity::verdict_runtime(check);
    if runtime.reuse_refusal().is_some() {
        return None;
    }
    let environment_hash = cairn_checkenv::verdict_environment_with_runtime(
        &cairn_checkenv::verdict_environment_hash(
            crate::check_identity::verdict_environment_names(check),
            |variable| std::env::var(variable).ok(),
        ),
        &crate::check_identity::expected_verdict_runtime(&runtime, expected_toolchain),
    );
    reusable_verdict_conn(
        conn,
        CheckReuseScope {
            project_id,
            governing_revision,
        },
        name,
        input_hash,
        &crate::check_identity::verdict_platforms(check),
        None,
        &environment_hash,
    )
    .await
}

#[derive(Clone, Copy)]
pub struct CheckReuseScope<'a> {
    pub project_id: &'a str,
    pub governing_revision: &'a cairn_config::project_source::ConfigRevision,
}

pub fn reusable_verdict(
    db: Arc<LocalDb>,
    scope: CheckReuseScope<'_>,
    check_name: &str,
    input_hash: &str,
    verdict_platforms: &[String],
    executor_ids: Option<&[String]>,
    verdict_environment_hash: &str,
) -> Option<ReusedCheckVerdict> {
    let CheckReuseScope {
        project_id,
        governing_revision,
    } = scope;
    let governing_revision = governing_revision.clone();
    let project_id = project_id.to_string();
    let check_name = check_name.to_string();
    let input_hash = input_hash.to_string();
    let verdict_platforms = verdict_platforms.to_vec();
    let executor_ids = executor_ids.map(<[String]>::to_vec);
    let verdict_environment_hash = verdict_environment_hash.to_string();
    crate::cache::run_checkpoint_cache_db(async move {
        db.read(move |conn| {
            Box::pin(async move {
                Ok(reusable_verdict_conn(
                    conn,
                    CheckReuseScope {
                        project_id: &project_id,
                        governing_revision: &governing_revision,
                    },
                    &check_name,
                    &input_hash,
                    &verdict_platforms,
                    executor_ids.as_deref(),
                    &verdict_environment_hash,
                )
                .await)
            })
        })
        .await
        .map_err(|error| error.to_string())
    })
    .ok()
    .flatten()
}

async fn reusable_verdict_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    scope: CheckReuseScope<'_>,
    check_name: &str,
    input_hash: &str,
    verdict_platforms: &[String],
    executor_ids: Option<&[String]>,
    verdict_environment_hash: &str,
) -> Option<ReusedCheckVerdict> {
    let CheckReuseScope {
        project_id,
        governing_revision,
    } = scope;
    let reused = crate::cache::get_reusable_check_result_conn(
        conn,
        ReusableCheckLookup {
            project_id,
            governing_revision,
            check_name,
            input_hash,
            verdict_platforms,
            executor_ids,
            check_semantics_id: cairn_checkenv::check_semantics_identity(),
            verdict_environment_hash,
            result_schema_version: crate::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64,
        },
    )
    .await
    .ok()
    .flatten()?;
    let number = crate::cache::get_check_observation_number_conn(
        conn,
        project_id,
        &reused.source_observation_id,
    )
    .await
    .ok()
    .flatten()?;
    Some(ReusedCheckVerdict {
        entry: reused.entry,
        source_observation_id: reused.source_observation_id,
        environment_fingerprint: reused.environment_fingerprint,
        number,
    })
}

pub fn head_verdicts(
    db: Arc<LocalDb>,
    project_id: &str,
    checks: &HashMap<String, CheckCommand>,
    head: crate::cache::HeadVerdictKeys<'_>,
    whole_suite: &HashMap<String, String>,
) -> Result<Vec<crate::verdict::LaneRow>, String> {
    let project_id = project_id.to_string();
    let checks = checks.clone();
    let head = crate::cache::OwnedHeadVerdictKeys::from(head);
    let whole_suite = whole_suite.clone();
    crate::cache::run_checkpoint_cache_db(async move {
        db.read(move |conn| {
            Box::pin(async move {
                head_verdicts_conn(conn, &project_id, &checks, head.keys(), &whole_suite).await
            })
        })
        .await
        .map_err(|error| format!("Failed to read head verdicts: {error}"))
    })
}

pub async fn head_verdicts_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_id: &str,
    checks: &HashMap<String, CheckCommand>,
    head: crate::cache::HeadVerdictKeys<'_>,
    whole_suite: &HashMap<String, String>,
) -> cairn_core_base::storage::DbResult<Vec<crate::verdict::LaneRow>> {
    use crate::verdict::{entry_existence, select_lane_row, LaneRow};
    let mut by_name: HashMap<String, LaneRow> =
        crate::cache::list_check_results_for_inputs_conn(conn, project_id, checks, head)
            .await?
            .into_iter()
            .map(|lane| (lane.row.check_name.clone(), lane))
            .collect();
    let workspace = matches!(
        head.governing_revision,
        cairn_config::project_source::ConfigRevision::WorkspaceCommit { .. }
    );
    for name in head.input_hashes.keys() {
        let Some(check) = checks.get(name) else {
            continue;
        };
        if by_name.get(name).is_some_and(|lane| {
            lane.row.failure_kind.as_deref() == Some(CheckFailureKind::UnknownExecutorName.as_str())
        }) {
            continue;
        }
        let current = head.current_hashes(name);
        let mut reused = Vec::new();
        for input_hash in &current {
            reused.extend(
                reusable_verdict_for_check_conn(
                    conn,
                    project_id,
                    head.governing_revision,
                    name,
                    check,
                    input_hash,
                    head.expected_toolchain,
                )
                .await
                .map(|reused| reused.entry),
            );
        }
        let subtracting = crate::lint_baseline::subtracts_base_findings(name);
        if reused.is_empty() && !subtracting {
            continue;
        }
        let own = by_name.remove(name);
        let earlier_build = own.as_ref().and_then(|own| own.earlier_build.clone());
        let mut candidates: Vec<_> = match own {
            Some(own) if earlier_build.is_some() && !reused.is_empty() => {
                reused.into_iter().chain(own.newer_attempt).collect()
            }
            Some(own) => std::iter::once(own.row)
                .chain(reused)
                .chain(own.newer_attempt)
                .collect(),
            None => reused,
        };
        if subtracting {
            let platforms = crate::check_identity::verdict_platforms(check);
            let reader = head
                .base_commit
                .map(|commit| crate::lint_baseline::ReaderBase {
                    commit,
                    keys: head.base_lint,
                });
            let mut judged = Vec::with_capacity(candidates.len());
            for row in candidates {
                judged.extend(
                    crate::verdict::judged_row_verdict_conn(
                        conn, project_id, name, &platforms, row, reader, workspace,
                    )
                    .await?
                    .map(|(row, _)| row),
                );
            }
            candidates = judged;
        }
        if let Some(mut lane) = select_lane_row(candidates) {
            lane.earlier_build =
                earlier_build.filter(|_| !current.contains(&lane.row.input_hash.as_str()));
            by_name.insert(name.clone(), lane);
        }
    }
    for (name, input_hash) in whole_suite {
        let Some(check) = checks.get(name) else {
            continue;
        };
        if crate::lint_baseline::subtracts_base_findings(name)
            || by_name.get(name).is_some_and(|lane| {
                (lane.row.passed && entry_existence(&lane.row).answers_the_lane())
                    || lane.row.failure_kind.as_deref()
                        == Some(CheckFailureKind::UnknownExecutorName.as_str())
            })
        {
            continue;
        }
        let Some(reused) = reusable_verdict_for_check_conn(
            conn,
            project_id,
            head.governing_revision,
            name,
            check,
            input_hash,
            head.expected_toolchain,
        )
        .await
        else {
            continue;
        };
        if !answers_a_scoped_lane(&reused.entry) {
            continue;
        }
        let own = by_name.remove(name);
        let earlier_build = own.as_ref().and_then(|lane| lane.earlier_build.clone());
        let candidates = own
            .into_iter()
            .flat_map(|lane| std::iter::once(lane.row).chain(lane.newer_attempt))
            .chain(std::iter::once(reused.entry));
        if let Some(mut lane) = select_lane_row(candidates) {
            lane.earlier_build = earlier_build.filter(|_| lane.row.input_hash != *input_hash);
            by_name.insert(name.clone(), lane);
        }
    }
    let mut rows: Vec<LaneRow> = by_name.into_values().collect();
    for lane in &mut rows {
        if lane.row.failure_kind.as_deref() == Some(CheckFailureKind::Infrastructure.as_str()) {
            lane.held = crate::lane_breaker::held_lane_conn(
                conn,
                project_id,
                &lane.row.check_name,
                &lane.row.input_hash,
                lane.row.cached == Some(true),
            )
            .await?;
        }
    }
    rows.sort_by(|left, right| left.row.check_name.cmp(&right.row.check_name));
    Ok(rows)
}

// WHY: A whole-suite run includes every test a scoped selection could choose,
// so only its verified green answers the scoped lane. Its red may come from a
// test outside the lane's selection, so it is never the lane's own red.
fn answers_a_scoped_lane(row: &crate::cache::CheckResultCacheEntry) -> bool {
    use crate::verdict::{entry_evidence, VerdictEvidence};
    if !row.passed || !matches!(entry_evidence(row), VerdictEvidence::Verified) {
        return false;
    }
    match row.target_results_json.as_deref() {
        None => true,
        Some(json) => serde_json::from_str::<ParsedCheckResult>(json)
            .is_ok_and(|parsed| !parsed.is_test_runner() || parsed.selection == "full"),
    }
}

pub async fn retire_answered_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job: &str,
    head: &str,
    lane: &str,
    ran_at: i64,
    publication: Option<&str>,
) -> DbResult<()> {
    conn.execute(
        "UPDATE check_compile_holds
         SET state='retired',retire_reason='fresh verdict recorded',updated_at_ms=MAX(updated_at_ms,?4)
         WHERE job_id=?1 AND check_name=?3 AND held_at_ms<=?4
           AND (source_publication_id IS NULL OR source_publication_id IS NOT ?5)
           AND ((state='held' AND sealed_commit=?2)
             OR (state='rearm_pending' AND successor_commit=?2))",
        params![job, head, lane, ran_at, publication],
    )
    .await?;
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckReuseDecision {
    pub reusable: bool,
    pub reason: Option<String>,
}

pub fn check_reuse_decision(
    command: &str,
    failure_kind: Option<CheckFailureKind>,
    parsed: Option<&ParsedCheckResult>,
) -> CheckReuseDecision {
    let reject = |reason: &str| CheckReuseDecision {
        reusable: false,
        reason: Some(reason.to_string()),
    };
    if failure_kind == Some(CheckFailureKind::Prerequisite) {
        return reject("a prerequisite step failed before the suite ran");
    }
    if failure_kind.is_some() {
        return reject("check ended with an infrastructure or process failure");
    }
    if parsed.is_some_and(|parsed| parsed.unverified.is_some()) {
        return reject("the run declared its own result unverified");
    }
    let Some(parsed) = parsed else {
        return if crate::check_parsers::is_test_runner_command(command) {
            reject("test runner did not produce a structured result")
        } else {
            CheckReuseDecision {
                reusable: true,
                reason: None,
            }
        };
    };
    if parsed.is_incomplete_lint() {
        return reject("lint did not run to completion");
    }
    if crate::check_parsers::is_lint_parser(&parsed.parser)
        && !parsed
            .lint_tree_findings()
            .is_some_and(|tree| tree.is_empty())
    {
        return reject(
            "the linted tree has findings, so its verdict depends on the base it was read against",
        );
    }
    if !parsed.is_test_runner() {
        return CheckReuseDecision {
            reusable: true,
            reason: None,
        };
    }
    if !parsed.complete {
        return reject("test result is incomplete or degraded");
    }
    if parsed.selection == "empty" || parsed.tests_run() == 0 {
        return reject("test selection was empty");
    }
    if parsed.undeclared_skips > 0 {
        return reject("test result contains undeclared skips");
    }
    if parsed
        .plan_audit
        .as_ref()
        .is_some_and(|audit| !audit.evaluated() && audit.selection == "full")
    {
        return reject("the plan audit did not evaluate this whole-suite run");
    }
    if parsed
        .tests
        .iter()
        .any(|test| test.retried || test.attempts > 1)
    {
        return reject("one or more tests required a retry");
    }
    if parsed.tests.iter().any(|test| test.flaky) {
        return reject("one or more tests were marked flaky");
    }
    CheckReuseDecision {
        reusable: true,
        reason: None,
    }
}

#[cfg(test)]
mod reuse_tests {
    use super::*;

    fn reusable_test_result() -> ParsedCheckResult {
        ParsedCheckResult {
            schema_version: 1,
            complete: true,
            selection: "full".to_string(),
            tests: vec![crate::check_parsers::CheckTestResult {
                id: "suite::passes".to_string(),
                status: "passed".to_string(),
                duration_ms: Some(1),
                attempts: 1,
                retried: false,
                flaky: false,
                failure_message: None,
                skip_reason: None,
                skip_declaration: None,
                skip_declaration_source: None,
                started_offset_ms: None,
            }],
            undeclared_skips: 0,
            parser: "nextest".to_string(),
            passed: 1,
            failed: 0,
            suite_failures: 0,
            phases: None,
            deferred: 0,
            report: None,
            skipped: 0,
            failures: Vec::new(),
            unverified: None,
            lint_findings: None,
            target_triple: None,
            compile_diagnostics: Vec::new(),
            plan_audit: None,
            accounting: None,
            ingestion: None,
        }
    }

    #[test]
    fn strict_reuse_policy_accepts_only_complete_stable_test_green() {
        let result = reusable_test_result();
        assert!(check_reuse_decision("bun run test:rust", None, Some(&result)).reusable);

        let mut incomplete = result.clone();
        incomplete.complete = false;
        assert!(!check_reuse_decision("bun run test:rust", None, Some(&incomplete)).reusable);

        let mut empty = result.clone();
        empty.selection = "empty".to_string();
        empty.passed = 0;
        assert!(!check_reuse_decision("bun run test:rust", None, Some(&empty)).reusable);

        let mut retried = result.clone();
        retried.tests[0].attempts = 2;
        retried.tests[0].retried = true;
        assert!(!check_reuse_decision("bun run test:rust", None, Some(&retried)).reusable);

        let mut flaky = result.clone();
        flaky.tests[0].flaky = true;
        assert!(!check_reuse_decision("bun run test:rust", None, Some(&flaky)).reusable);

        let mut undeclared = result;
        undeclared.undeclared_skips = 1;
        assert!(!check_reuse_decision("bun run test:rust", None, Some(&undeclared)).reusable);
    }

    #[test]
    fn complete_genuine_verdicts_reuse_but_infrastructure_never_does() {
        assert!(check_reuse_decision("bunx tsc --noEmit", None, None).reusable);
        assert!(
            !check_reuse_decision(
                "bunx tsc --noEmit",
                Some(CheckFailureKind::Infrastructure),
                None,
            )
            .reusable
        );
    }

    use crate::check_parsers::RUST_LINT_PARSER;
    use crate::failure::classify_check_failure;

    #[test]
    fn a_failed_prerequisite_step_is_a_red_that_is_never_reused() {
        let command = "bun run codex:pin:check";
        let output = "$ bun run scripts/ensure-sidecar.ts\n\
             Source sidecars missing for x86_64-unknown-linux-gnu — building them first\n\
             error[E0603]: function `unix_time_ms` is private\n\
             \x20   --> cairn-orch/src/executor_supervisor.rs:1483:31\n\
             error: could not compile `cairn-orch` due to 1 previous error\n\
             CAIRN_PREREQUISITE_EXIT: sidecar build exited 101 on fedora\n\
             Cause (verbatim):\n\
             error[E0603]: function `unix_time_ms` is private\n\
             error: script \"codex:pin:check\" exited with code 101";
        let classification =
            classify_check_failure(command, Some(101), false, false, None, output).unwrap();
        assert_eq!(classification.kind, CheckFailureKind::Prerequisite);
        let reuse = check_reuse_decision(command, Some(classification.kind), None);
        assert!(!reuse.reusable);
        let unmarked = output
            .lines()
            .take_while(|line| !line.starts_with("CAIRN_PREREQUISITE_EXIT"))
            .collect::<Vec<_>>()
            .join("\n");
        assert_eq!(
            classify_check_failure(command, Some(101), false, false, None, &unmarked),
            None
        );
        assert!(check_reuse_decision(command, None, None).reusable);
        assert_eq!(
            CheckFailureKind::from_stored(CheckFailureKind::Prerequisite.as_str()),
            Some(CheckFailureKind::Prerequisite)
        );
    }

    #[test]
    fn only_a_clean_trees_lint_verdict_is_reusable() {
        for (parser, command) in [
            (crate::check_parsers::ESLINT_PARSER, "bun run check:lint"),
            (RUST_LINT_PARSER, "bun run check:rust"),
        ] {
            assert_only_a_clean_tree_is_reusable(parser, command);
        }
    }

    fn assert_only_a_clean_tree_is_reusable(parser: &str, command: &str) {
        let lint = |tree: Option<Vec<String>>| ParsedCheckResult {
            schema_version: 1,
            complete: true,
            selection: "unknown".to_string(),
            tests: Vec::new(),
            undeclared_skips: 0,
            parser: parser.to_string(),
            passed: 0,
            failed: 0,
            suite_failures: 0,
            skipped: 0,
            deferred: 0,
            failures: Vec::new(),
            report: None,
            phases: None,
            unverified: None,
            lint_findings: Some(crate::check_parsers::LintFindings {
                tree,
                baseline: None,
            }),
            plan_audit: None,
            accounting: None,
            ingestion: None,
            target_triple: None,
            compile_diagnostics: Vec::new(),
        };
        assert!(
            check_reuse_decision(command, None, Some(&lint(Some(Vec::new())))).reusable,
            "{parser}"
        );
        let red_base = check_reuse_decision(
            command,
            None,
            Some(&lint(Some(vec![format!("{parser}|r|f|m")]))),
        );
        assert!(
            !red_base.reusable,
            "{parser}: a green over a red base is relative to it"
        );
        assert!(
            !check_reuse_decision(command, None, Some(&lint(None))).reusable,
            "{parser}: an unrecorded set cannot vouch for a clean tree"
        );
    }
}

#[cfg(test)]
mod head_verdict_tests;

pub fn reusable_verdict_for_plan(
    db: Arc<LocalDb>,
    project_id: &str,
    governing_revision: &cairn_config::project_source::ConfigRevision,
    plan: &crate::selection::CheckPlan,
    input_hash: &str,
    effective_env: &[(String, String)],
) -> Option<ReusedCheckVerdict> {
    if !plan.allows_key_reuse() {
        return None;
    }
    reusable_verdict(
        db,
        CheckReuseScope {
            project_id,
            governing_revision,
        },
        &plan.name,
        input_hash,
        &plan.verdict_platforms,
        plan.verdict_executor_ids.as_deref(),
        &crate::selection::effective_verdict_environment_hash(plan, effective_env),
    )
}
