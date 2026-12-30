use super::aliases::{check_aliases_sql, config_source_family_sql};
use super::infra::infra_suppression_scope;
use super::reuse::reusable_verdict_for_check_conn;
use super::rows::{
    revision_source, row_to_check_result, run_checkpoint_cache_db, CheckResultCacheEntry,
    RowFamily, CHECK_RESULT_CACHE_KEY_INDEX,
};
use crate::check_parsers::ParsedCheckResult;
use crate::failure::CheckFailureKind;
use cairn_config::project_settings::CheckCommand;
use cairn_config::project_source::ConfigRevision;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::params;
use std::collections::HashMap;
use std::sync::Arc;

pub type ReaderBaseKeys =
    std::collections::BTreeMap<String, crate::check_parsers::LintBaselineRecord>;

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

pub(super) fn head_rows_sql() -> String {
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
