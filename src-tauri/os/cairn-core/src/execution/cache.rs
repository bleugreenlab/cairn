//! Checkpoint cache query operations.
//!
//! Caching system for command results at checkpoint nodes to avoid
//! re-executing expensive operations.

use crate::authorization::normalize::normalize_command;
use crate::execution::check_parsers::CheckPhases;
use crate::orchestrator::Orchestrator;
use cairn_config::project_source::ConfigRevision;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::{params, Value};
use std::sync::Arc;

/// The PRIMARY KEY index of `check_result_cache`: `(project_id, check_name,
/// input_hash, environment_fingerprint, result_schema_version)`.
///
/// Lookups by `(project, check, input hash)` name it explicitly. Turso keeps
/// no table statistics, and without them it plans those lookups through a
/// secondary index that leads with `project_id` alone, walking every row the
/// project has: 355 ms per check against 2 ms through the key, measured on a
/// production database of 80k rows (cairn/5206). SQLite names a table's first
/// automatic index this way, and `check_lookups_seek_the_primary_key` fails if
/// the schema ever stops providing it.
pub(crate) const CHECK_RESULT_CACHE_KEY_INDEX: &str = "sqlite_autoindex_check_result_cache_1";

/// The partial unique index `(project_id, public_handle) WHERE public_handle IS
/// NOT NULL` on `check_result_observations`: the one path to the observation a
/// permalink handle names.
///
/// Turso substitutes a partial index only when the WHERE clause restates its
/// predicate; it does not infer `public_handle IS NOT NULL` from
/// `public_handle = ?`. Without the restated clause the lookup plans through
/// `project_id` alone and walks every observation the project has, and naming
/// the index without it is refused outright ("no query solution").
/// `observation_lookups_seek_their_index` pins the plan.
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

/// The SQL predicate selecting verdict rows (as opposed to infrastructure
/// suppression rows) of `check_result_cache` under `column`.
pub fn verdict_row_predicate(column: &str) -> String {
    RowFamily::Verdict.predicate(column)
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct CheckResultIdentity {
    pub project_id: String,
    pub check_name: String,
    pub input_hash: String,
}

/// One node head's OWN evaluations: the latest row per check written at this
/// head's tree for the check's input hash at it, plus infrastructure rows scoped
/// to this head. A check this build holds no answer for is answered by the
/// newest answer an earlier runner build recorded at the tree under the key it
/// made ([`HeadVerdictKeys::earlier_builds`]), marked with that build: a
/// rebuild re-keys every check, and the head's own evaluations must not vanish
/// with the old keys. Rows another tree wrote are deliberately absent; the
/// `/checks` projection admits those only through the engine's reuse predicate
/// ([`crate::execution::checks::head_verdicts`]), never through a weaker rule of
/// its own.
///
/// Two typed row families share `check_result_cache`:
///
/// * VERDICT rows, projected from an immutable observation. Their fingerprint is
///   the verdict environment identity that produced them — or `''` on rows
///   written before that identity existed.
/// * INFRASTRUCTURE rows, written by [`store_check_result`] purely for retry and
///   suppression diagnosis. The ones this listing shows are keyed by the
///   [`infra_suppression_scope`] string, which binds a row to the one job and
///   commit that hit the failure so a stumble on one head cannot render on
///   another.
///
/// What a head may SEE and what BOUNDS a check are no longer the same question.
/// A suppression may be bounded by a machine's repair identity or by the fleet's
/// capability set, neither of which any head owns — but whichever domain bounded
/// it, `record_suppressed_check` re-stamps a head-scoped row at each head's own
/// tree, so this listing needs no knowledge of the other domains.
///
/// The predicate below selects, per check and input hash, every verdict row at
/// this head's tree plus infrastructure rows belonging to this head. Family membership never
/// depends on the shape of an environment identity.
///
/// One input hash can hold several verdicts for one check, one per environment
/// that ran it, so the newest row wins and the caller gets one row per check
/// name. Each lookup seeks the table's primary key, named explicitly through
/// [`CHECK_RESULT_CACHE_KEY_INDEX`]. It reads on a connection the caller
/// already holds, so a projection's lookups share one transaction.
pub(crate) async fn list_check_results_for_inputs_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_id: &str,
    checks: &std::collections::HashMap<String, crate::config::project_settings::CheckCommand>,
    head: HeadVerdictKeys<'_>,
) -> DbResult<Vec<crate::execution::checks_status::LaneRow>> {
    let scope = infra_suppression_scope(head.job_id, head.commit_sha);
    let mut lanes: Vec<(&String, &String)> = head.input_hashes.iter().collect();
    lanes.sort();
    let sql = head_rows_sql();
    let mut out = Vec::new();
    for (check_name, input_hash) in lanes {
        let platforms = checks
            .get(check_name)
            .map(crate::execution::check_identity::verdict_platforms)
            .unwrap_or_default();
        let scope = OwnLaneScope {
            suppression: &scope,
            platforms: &platforms,
        };
        let rows =
            own_lane_rows(conn, &sql, project_id, check_name, input_hash, head, scope).await?;
        let current = crate::execution::checks_status::select_lane_row(rows);
        let answered = current.as_ref().is_some_and(|lane| {
            crate::execution::checks_status::entry_existence(&lane.row).answers_the_lane()
        });
        if answered
            || current.as_ref().is_some_and(|lane| {
                lane.row.failure_kind.as_deref()
                    == Some(
                        crate::execution::checks::CheckFailureKind::UnknownExecutorName.as_str(),
                    )
            })
        {
            out.extend(current);
            continue;
        }
        let earlier = earlier_build_lane(conn, &sql, project_id, check_name, head, scope).await?;
        match (earlier, current) {
            (Some(mut earlier), current)
                if crate::execution::checks_status::entry_existence(&earlier.row)
                    .answers_the_lane() =>
            {
                // This build's attempt that answered nothing stays visible
                // beside the earlier answer, as any newer attempt does.
                earlier.newer_attempt = current
                    .map(|lane| lane.row)
                    .filter(|attempt| attempt.ran_at > earlier.row.ran_at);
                out.push(earlier);
            }
            // Neither answered: this build's own attempt speaks for the lane.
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
        // Legacy own rows may lack an attestation. That does not make them
        // reusable; reuse requires its own platform and environment proof.
        self.platforms.is_empty()
            || platform.is_none_or(|platform| {
                self.platforms
                    .iter()
                    .any(|trusted| trusted.eq_ignore_ascii_case(platform))
            })
    }
}

/// The lane rows `head` holds at its own tree under one `(check, input hash)`.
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
            .and_then(crate::execution::checks::CheckFailureKind::from_stored)
            .is_some_and(crate::execution::checks::CheckFailureKind::is_infrastructure);
        // Equal code is not equal governing configuration. Another snapshot's
        // answer enters only through the reuse predicate, never as an own run.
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
                crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64,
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

/// What earlier runner builds recorded for one check at `head`'s own tree: the
/// newest build's answer, red or green alike, or, when none answered, the
/// newest build's attempt that produced no verdict.
///
/// A row matches only under the key that build made for this head, so it was
/// evaluated on these inputs, measured against this change, on this platform
/// and toolchain; only the build differs.
async fn earlier_build_lane(
    conn: &cairn_core_base::storage::TrackedConnection,
    sql: &str,
    project_id: &str,
    check_name: &str,
    head: HeadVerdictKeys<'_>,
    scope: OwnLaneScope<'_>,
) -> DbResult<Option<crate::execution::checks_status::LaneRow>> {
    use crate::execution::checks_status::{entry_existence, select_lane_row};
    let mut attempt = None;
    for build in head.earlier_builds {
        let Some(input_hash) = build.input_hashes.get(check_name) else {
            continue;
        };
        let rows =
            own_lane_rows(conn, sql, project_id, check_name, input_hash, head, scope).await?;
        let Some(mut lane) = select_lane_row(rows) else {
            continue;
        };
        lane.earlier_build = Some(build.build.clone());
        if entry_existence(&lane.row).answers_the_lane() {
            return Ok(Some(lane));
        }
        attempt.get_or_insert(lane);
    }
    Ok(attempt)
}

/// The check-semantics identities other than this build's under which a
/// verdict row at `tree_hash` was keyed, newest first, at most
/// [`EARLIER_SEMANTICS_LIMIT`].
///
/// A row recorded before observations carried the identity was keyed under its
/// runner build id in the same slot, so that id stands in for it: deriving
/// keys under it reproduces the key the row was stored by.
///
/// It seeks the cache by tree and fresh aliases by commit, then each source
/// observation by its key, so it never walks the observation history.
pub(crate) fn earlier_semantics_at_tree(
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

/// How many earlier check-semantics identities a head projection looks back
/// through. A head rarely outlives more than a few rebuilds that change check
/// semantics before it moves; each costs a key derivation and a lookup per lane
/// still unanswered.
pub(crate) const EARLIER_SEMANTICS_LIMIT: usize = 4;

/// `?first, ?first+1, …` for `n` numbered placeholders.
fn numbered_placeholders(first: usize, n: usize) -> String {
    (0..n)
        .map(|index| format!("?{}", first + index))
        .collect::<Vec<_>>()
        .join(",")
}

/// A passing verdict row for one `(check, input hash)` lane, in any
/// environment; the caller filters by environment.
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

/// The verdict row that projects observation `observation_id` of `check_name`
/// at `input_hash`, while the cache still holds it: a later run at the same
/// key replaces it.
pub(crate) async fn check_result_for_observation_conn(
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
    /// A row standing for `observation` once the cache no longer holds the one
    /// that projected it: its exit and its stored compact result, which
    /// carries the run's own declaration but no finding set.
    pub(crate) fn standing_for_observation(
        project_id: &str,
        observation: crate::execution::checks_status::RecordedObservation<'_>,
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

/// The newest recorded finding set a lint result `parser` wrote carries for one
/// `(check, input hash)` lane, of either verdict: the set describes the tree,
/// not the verdict computed from it, so a branch run's red over its base and
/// main's own whole-tree red record the same set for the same inputs. A row
/// that recorded no set (written before sets were, or past the cap) is passed
/// over rather than read as an empty one.
///
/// Only rows executed on one of `verdict_platforms` count, the platforms whose
/// answer is the check's verdict (tenet 1525). The input hash names the
/// orchestrator's platform, not the executor's, so a main lane on another
/// platform shares the key, and a finding that compiles only there (a cfg, a
/// type alias of a different width) would otherwise reach the subtraction. A
/// row with no recorded platform is not a baseline; nor is anything when
/// `verdict_platforms` is empty.
///
/// `workspace_provenance` admits only rows whose known Workspace provenance
/// names this project, so neither an InTree nor a legacy row of unknown
/// provenance can stand as a Workspace baseline. InTree lookups stay key-only.
pub(crate) fn latest_lint_tree_findings(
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

/// [`latest_lint_tree_findings`] on a connection the caller already holds, so
/// a projection judging its lint lanes reads their bases in its own
/// transaction.
pub(crate) async fn latest_lint_tree_findings_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_id: &str,
    check_name: &str,
    parser: &str,
    input_hash: &str,
    verdict_platforms: &[String],
    workspace_provenance: bool,
) -> DbResult<Option<Vec<String>>> {
    use crate::execution::check_parsers::ParsedCheckResult;
    if verdict_platforms.is_empty() {
        return Ok(None);
    }
    let mut values: Vec<Value> = vec![
        Value::Text(project_id.to_string()),
        Value::Text(check_name.to_string()),
        Value::Text(input_hash.to_string()),
    ];
    values.extend(
        verdict_platforms
            .iter()
            .map(|platform| Value::Text(platform.clone())),
    );
    let sql = format!(
        "SELECT target_results_json
           FROM check_result_cache INDEXED BY {CHECK_RESULT_CACHE_KEY_INDEX}
          WHERE project_id = ?1 AND check_name = ?2 AND input_hash = ?3
            AND verdict_platform IN ({})
            AND {} AND failure_kind IS NULL AND target_results_json IS NOT NULL
            {}
          ORDER BY ran_at DESC",
        numbered_placeholders(4, verdict_platforms.len()),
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
        // A scoped run's findings are a slice of the tree, never its baseline.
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

/// The infrastructure rows of one lane under `scopes` scope strings.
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

/// Latch one infrastructure scope's escalation once its streak reaches the
/// bound.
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

/// Charge one more observed failure to `scopes` scopes still under the bound.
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

/// Clear the streak and escalation of `scopes` scopes after a real verdict.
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

/// The newest own-evaluation row for one `(check, input hash)` lane of a head.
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

/// A fresh verdict survives replacement of the same input key in the reuse
/// cache. A reuse alias is not an own verdict: it still needs the reuse checks.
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

/// Everything [`list_check_results_for_inputs_conn`] needs to know about one head.
#[derive(Clone, Copy, Debug)]
pub(crate) struct HeadVerdictKeys<'a> {
    /// The head's sealed tree. Rows written at it are this head's own evaluations.
    pub tree_hash: &'a str,
    /// Check name → input hash at this head, from
    /// [`crate::execution::checks::check_input_hashes`].
    pub input_hashes: &'a std::collections::HashMap<String, String>,
    /// The head scope infrastructure rows are bound to.
    pub job_id: &'a str,
    pub commit_sha: &'a str,
    /// The merge base this head's lanes are judged against, when the reader
    /// knows it. A base-subtracting lane's row is judged against a base's
    /// recorded finding set at read time, this one's even when the row
    /// subtracted another (`lint_baseline::judge_recorded_row_conn`).
    pub base_commit: Option<&'a str>,
    /// `base_commit` keyed for each subtracting check, which a row that
    /// subtracted another base is judged against; `None` when the reader could
    /// not resolve the keys.
    pub base_lint: Option<&'a crate::execution::lint_baseline::ReaderBaseKeys>,
    /// The keys earlier runner builds made for this head's checks, newest
    /// build first. Each finds only what that build recorded at this tree;
    /// none is a key anything is reused by. Empty where the caller holds no
    /// tree to derive them from, such as a recorded wave plan.
    pub earlier_builds: &'a [BuildInputHashes],
    pub governing_revision: &'a ConfigRevision,
    /// The toolchain identity this head's checks expect to run under
    /// (`cairn_checkenv::expected_toolchain_identity_in` at its checkout). A
    /// verdict borrowed from another tree answers only if it was produced
    /// under the same versions of the check's runtime instruments.
    pub expected_toolchain: &'a str,
}

/// The input hashes an earlier build made for a head's checks
/// ([`crate::execution::checks::check_input_hashes_under_semantics`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BuildInputHashes {
    /// The check-semantics identity the hashes were made under, or a legacy
    /// row's runner build id ([`earlier_semantics_at_tree`]).
    pub build: String,
    pub input_hashes: std::collections::HashMap<String, String>,
}

/// [`HeadVerdictKeys`] holding its own copies, for a read whose future must own
/// what it reads by.
#[derive(Clone, Debug)]
pub(crate) struct OwnedHeadVerdictKeys {
    pub tree_hash: String,
    pub input_hashes: std::collections::HashMap<String, String>,
    pub job_id: String,
    pub commit_sha: String,
    pub base_commit: Option<String>,
    pub base_lint: Option<crate::execution::lint_baseline::ReaderBaseKeys>,
    pub earlier_builds: Vec<BuildInputHashes>,
    pub governing_revision: ConfigRevision,
    pub expected_toolchain: String,
}

impl OwnedHeadVerdictKeys {
    pub(crate) fn keys(&self) -> HeadVerdictKeys<'_> {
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

impl CheckResultIdentity {
    pub(crate) fn new(project_id: &str, check_name: &str, input_hash: &str) -> Self {
        Self {
            project_id: project_id.to_string(),
            check_name: check_name.to_string(),
            input_hash: input_hash.to_string(),
        }
    }
}

/// The immutable observation a run actually recorded, carried back from the write
/// so a caller reports the row it produced instead of re-deriving a key and
/// hoping a second lookup finds it.
///
/// Re-deriving is not a theoretical hazard. Legacy remote executors recorded an
/// empty environment fingerprint, which deliberately cannot match a requesting
/// machine's key. The recorder is the only reliable source of which row a run
/// wrote, including those diagnostic-only legacy rows.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct RecordedCheckObservation {
    pub id: String,
    /// The number the row took within its project: its citation,
    /// `check-observations/{number}`.
    pub number: u64,
    /// When the source observation actually ran (Unix milliseconds). Cached aliases
    /// carry the source instant so every citation describes the same evidence.
    pub ran_at: i64,
    /// The environment identity this observation and its commit alias are keyed
    /// by. Empty for legacy remote executors, whose rows remain addressable by id
    /// for diagnosis but cannot be reused.
    pub environment_fingerprint: String,
    /// The machine that produced the verdict: this run's, or for a reused
    /// verdict the source observation's.
    pub executor_id: Option<String>,
    /// Whether this observation may suppress a later execution of the same
    /// triple. False keeps red, incomplete, or fingerprint-less verdicts out of
    /// the reuse path while still returning them to whoever asked for them.
    pub reusable: bool,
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

/// Result of querying the checkpoint command cache for a job.
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckpointCacheResult {
    command: String,
    exit_code: i32,
    commit_sha: String,
    is_valid: bool,
    ran_at: i32,
}

/// Get a cached project-declared check result by project, check name, and the
/// per-check INPUT hash (the content identity of just that check's impact-matched
/// files). Keying on the input hash — rather than the whole sealed tree — is what
/// lets a commit that touched none of a check's inputs reuse the stored verdict.
pub(crate) fn get_check_result(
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

/// Load the most recent reusable verdict admitted by the project's declared trust set.
pub(crate) struct ReusableCheckLookup<'a> {
    pub project_id: &'a str,
    pub check_name: &'a str,
    pub input_hash: &'a str,
    pub verdict_platforms: &'a [String],
    /// When set, only observations these machines produced may answer. A
    /// request that named a machine wants that machine's answer, not a
    /// sibling's on the same platform.
    pub executor_ids: Option<&'a [String]>,
    /// The check-semantics identity a stored verdict must have been recorded
    /// under (`cairn_checkenv::check_semantics_identity`). A row recorded
    /// before the identity existed carries none and never answers.
    pub check_semantics_id: &'a str,
    pub verdict_environment_hash: &'a str,
    pub result_schema_version: i64,
    pub governing_revision: &'a ConfigRevision,
}

impl ReusableCheckLookup<'_> {
    /// Whether any row could satisfy this lookup. An empty trust set, executor
    /// list, or identity admits nothing, so the read is skipped.
    fn is_answerable(&self) -> bool {
        !(self.verdict_platforms.is_empty()
            || self.executor_ids.is_some_and(<[String]>::is_empty)
            || self.check_semantics_id.is_empty()
            || self.verdict_environment_hash.is_empty()
            || self.result_schema_version <= 0)
    }
}

/// [`ReusableCheckLookup`] holding its own copies, for a read whose future must
/// own what it reads by.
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

pub(crate) fn get_reusable_check_result(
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

/// An exact-head gate reads the immutable observation, never a cache row or alias
/// that could have been stamped onto this head by an evaluation elsewhere.
pub(crate) fn get_exact_check_observation(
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
                                            'project',config_project_id,'store',config_store_sha)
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
                    if !row
                        .opt_text(2)?
                        .is_some_and(|platform| owned.verdict_platforms.contains(&platform))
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

/// The newest reusable verdict for one lane, admitted by `platforms` trusted
/// verdict platforms and, when `executors` is set, only that many machines.
fn reusable_check_result_sql(
    platforms: usize,
    executors: Option<usize>,
    config_source: &str,
) -> String {
    let placeholders = (0..platforms)
        .map(|i| format!("?{}", i + 7))
        .collect::<Vec<_>>()
        .join(",");
    let executor_predicate = match executors {
        Some(executors) => format!(
            "AND o.executor_id IN ({})",
            (0..executors)
                .map(|i| format!("?{}", i + 7 + platforms))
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
            AND o.verdict_platform IN ({placeholders})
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

/// [`get_reusable_check_result`] on a connection the caller already holds.
pub(crate) async fn get_reusable_check_result_conn(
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
        lookup.verdict_platforms.len(),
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

/// Consecutive OBSERVED infrastructure failures one
/// `(project_id, check_name, input_hash)` triple may accumulate before Cairn
/// stops executing it.
///
/// An infrastructure failure is not a verdict, so [`get_check_result`] never
/// reuses its row — which means the triple re-executes on every subsequent
/// evaluation with nothing to stop it. Three attempts is enough to distinguish a
/// transient stumble (a slot that lost a race, a daemon mid-restart) from a
/// standing defect like the sccache adoption failure that struck three separate
/// times, and cheap enough that a genuinely transient failure still gets its
/// retries. It is a constant rather than a setting because an operator with a
/// broken toolchain needs the loop stopped, not a knob to tune.
///
/// **What this bounds, precisely: RETRIES taken after a failure has been
/// observed.** It is not a cap on the total number of times a command can run.
/// Evaluations that begin simultaneously, before any failure has been recorded,
/// are all admitted — at that instant nothing has come back and there is no
/// evidence to refuse them with, and refusing on suspicion would strip a healthy
/// check of its verdict and blame infrastructure for it (see
/// `concurrent_evaluations_of_a_healthy_triple_are_all_admitted`). So `K`
/// simultaneous first attempts cost `K` executions, after which the counter
/// governs and the triple converges on suppression rather than looping. Removing
/// that residue needs deduplication of identical concurrent work, not a stricter
/// counter: CAIRN-3271.
pub(crate) const OBSERVED_INFRA_FAILURE_BOUND: i64 = 3;

/// The scope grammar for infrastructure rows, in one place.
///
/// `check_result_cache.environment_fingerprint` answers two different questions
/// for an infrastructure row: which head may SEE it, and which counter BOUNDS a
/// retry. The head scope answers both, and only for a condition a new commit can
/// clear. The other two answer only the second, for failures no source commit
/// repairs. Every form is namespaced so all three share the column without ever
/// colliding, and the head form is byte-identical to what it has always been so
/// existing rows keep matching.
///
/// The head scope: this job at this commit.
pub(crate) fn infra_suppression_scope(job_id: &str, commit_sha: &str) -> String {
    format!("infra:{}:{job_id}:{commit_sha}", job_id.len())
}

/// The head scope on one platform: this job at this commit, as `os` runs it.
/// A command that stalls at a commit on one platform (a platform-specific
/// hang) says nothing about whether it finishes on another, so its counter
/// must not refuse the others. Namespaced so it can never collide with the
/// head form above, which stays byte-identical.
pub(crate) fn infra_platform_head_scope(job_id: &str, commit_sha: &str, os: &str) -> String {
    format!("infra:platform:{os}:{}:{job_id}:{commit_sha}", job_id.len())
}

/// One machine's current repair identity. It moves when that machine's measured
/// facts change or its operator declares it repaired — which is exactly when a
/// host defect observed on it is worth attempting again.
pub(crate) fn infra_env_scope(digest: &str) -> String {
    format!("infra:env:{digest}")
}

/// The capability set a check's selector can reach across the whole fleet. It
/// moves when a machine that changes the answer to "is there anywhere to run
/// this at all?" attaches, detaches, changes what it advertises, recovers its
/// telemetry, or is declared repaired. Repair epochs belong only to the
/// eligible machines, so an unrelated machine's repair re-arms nothing.
pub(crate) fn infra_fleet_scope(digest: &str) -> String {
    format!("{INFRA_FLEET_SCOPE_PREFIX}{digest}")
}

/// Every fleet-domain scope begins with this, so a store-wide sweep can tell a
/// fleet counter from the others without knowing any digest.
pub(crate) const INFRA_FLEET_SCOPE_PREFIX: &str = "infra:fleet:";

/// Which repair makes a suppressed check worth attempting again.
///
/// A domain earns its place only if we can compute an identity that MOVES when
/// its repair happens, and only if reaching the bound implies the right
/// consequence. These four do; a fifth would have to prove the same.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, Copy)]
pub(crate) enum InfraRepairDomain {
    /// A new commit. Cell races, lost links, capacity — conditions local to one
    /// attempt at one head, which must stay narrow and retryable elsewhere.
    Head,
    /// A new commit, counted per platform. A command that stops making
    /// progress at a commit does so as one platform runs it, so reaching the
    /// bound on one platform removes that platform from the request; only
    /// every platform bounded refuses it.
    HeadOnPlatform,
    /// Repairing one machine. Reaching the bound here means AVOID that machine,
    /// not refuse the check: somewhere else may still be healthy.
    Environment,
    /// Changing the input, the machines the lane can be placed on, or a genuine
    /// verdict landing for the input. Read from observations rather than
    /// counted, and only for review lanes: see [`crate::execution::lane_breaker`].
    /// Never a domain a failure is written under.
    Lane,
    /// Changing what the fleet can do at all. Reaching the bound here means
    /// refuse — there is nowhere to run.
    Fleet,
}

/// Every suppression counter one triple is live against at this moment.
///
/// Built by the caller that can see the fleet, and consumed by a cache layer
/// that never decides which domain a failure belongs to — it only learns about
/// a SET of scopes and reports which of them bounded the check.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct InfraScopes {
    pub(crate) head: String,
    /// Present when the fleet's capability identity for this check could be
    /// computed. Absent means the caller had no fleet view, not that the fleet
    /// is empty — an empty eligible set has its own stable digest.
    pub(crate) fleet: Option<String>,
    /// `(executor_id, scope)` for every machine currently eligible to run this
    /// check, sorted by executor id so an avoid set is deterministic.
    pub(crate) environments: Vec<(String, String)>,
    /// `(os, scope)` for every platform whose answer this request counts,
    /// sorted by platform. Empty when the request counts any platform, and
    /// then a stall is charged to the head scope.
    pub(crate) platform_heads: Vec<(String, String)>,
    /// The eligible machines that were measurement-blind when `fleet` was
    /// computed, by name. Their blindness is part of the fleet identity, so a
    /// fleet suppression read under it lifts the moment their telemetry is
    /// fresh again, and this is how its message names that repair.
    pub(crate) fleet_blind: Vec<String>,
    /// Whether the lane breaker ([`crate::execution::lane_breaker`]) holds this
    /// lane. Set only on the scopes a turn-end review wave reads, so a manual
    /// run and the write and main cadences are never held by it.
    pub(crate) lane_breaker: bool,
}

impl InfraScopes {
    /// The head domain alone. The honest scope set wherever no fleet view is
    /// available, and the resting state of every path that has not been widened.
    pub(crate) fn head_only(job_id: &str, commit_sha: &str) -> Self {
        Self {
            head: infra_suppression_scope(job_id, commit_sha),
            fleet: None,
            environments: Vec::new(),
            platform_heads: Vec::new(),
            fleet_blind: Vec::new(),
            lane_breaker: false,
        }
    }

    /// The digest of where this lane can be placed: the fleet scope and every
    /// eligible machine's scope, without the head scopes that name this job.
    /// Persisted on each failing observation, and compared by the dormant
    /// re-arm and the lane breaker to tell whether the machines moved.
    pub(crate) fn placement_facts(&self) -> String {
        crate::execution::lane_breaker::placement_facts(
            self.fleet.as_deref(),
            &self
                .environments
                .iter()
                .map(|(_, scope)| scope.as_str())
                .collect::<Vec<_>>(),
        )
    }

    /// One head scope per platform this request counts.
    pub(crate) fn platform_heads_for(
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
        let platform = platform?;
        self.platform_heads
            .iter()
            .find(|(os, _)| os.eq_ignore_ascii_case(platform))
            .map(|(_, scope)| scope.clone())
    }

    /// Every live scope, head first.
    pub(crate) fn all(&self) -> Vec<&str> {
        let mut scopes = vec![self.head.as_str()];
        if let Some(fleet) = self.fleet.as_deref() {
            scopes.push(fleet);
        }
        scopes.extend(self.environments.iter().map(|(_, scope)| scope.as_str()));
        scopes.extend(self.platform_heads.iter().map(|(_, scope)| scope.as_str()));
        scopes
    }

    /// The scopes a genuine VERDICT is evidence about, and so the only ones it
    /// may clear.
    ///
    /// A pass proves three things and no more: this head ran the check, the
    /// machine it ran on works for it, and the current capability set can
    /// satisfy its selector. It proves nothing whatsoever about a sibling
    /// machine, so a sibling's counter is never touched.
    pub(crate) fn verdict_scopes(
        &self,
        executor_id: Option<&str>,
        platform: Option<&str>,
    ) -> Vec<String> {
        let mut scopes = vec![self.head.clone()];
        // A verdict on one platform proves the command finishes there, and
        // nothing about another platform's stalls.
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

    /// The scope a failure classified into `domain` is written under.
    ///
    /// Both fallbacks are deliberate. An environment failure whose provenance
    /// does not name a live eligible executor belongs to a machine state this
    /// scope set cannot address, and a fleet failure with no computed capability
    /// identity has nothing durable to bind to. In each case the head domain is
    /// the narrow, always-correct answer.
    pub(crate) fn scope_for(
        &self,
        domain: InfraRepairDomain,
        executor_id: Option<&str>,
        platform: Option<&str>,
    ) -> String {
        match domain {
            // A lane trip is read from observations, never charged, so a
            // failure is never classified into it; the head is the narrow answer.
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

/// How one write moves a triple's consecutive-infrastructure-failure counter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InfraStreakOp {
    /// A completed infrastructure failure. It OPENS the streak (`0` → `1`) but
    /// does not advance one that is already open: every retry past the first is
    /// counted by [`claim_check_execution`] at the moment it is RESERVED, so
    /// counting it again on completion would charge one attempt twice.
    OpenStreak,
    /// A completed infrastructure failure charged to a FLEET scope. A fleet
    /// counter counts arm cycles that died, not attempts: it opens at `1` and
    /// advances only when this failure comes from a different head (job and
    /// tree) than the one that last charged it. Retrying one head against an
    /// unchanged fleet asks the same question again and is the same failure,
    /// so three retries inside one blind window are one, and only distinct
    /// heads dying against the same fleet reach the bound. The reservation
    /// never charges a fleet scope, because only here is the head known to be
    /// a new one.
    ChargeArm,
    /// A genuine verdict — a pass, or a red the agent's own change owns. The
    /// substrate demonstrably works, so the streak and its escalation stamp go.
    Reset,
    /// A cache-hit re-stamp, which reports an older verdict onto the current tree
    /// rather than executing anything, and so must move nothing.
    Hold,
}

impl InfraStreakOp {
    /// The bound parameter form. `CASE` on a bound integer keeps the whole
    /// decision in one place in Rust rather than reconstructing it in SQL.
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
    /// Whether this payload records an infrastructure failure.
    ///
    /// Two independent questions read it: which row family the row belongs to,
    /// and whether a fresh execution opens a streak. They are not the same
    /// question and must not be answered from each other.
    pub(crate) fn is_infrastructure_failure(&self) -> bool {
        !self.passed
            && self
                .failure_kind
                .as_deref()
                .and_then(crate::execution::checks::CheckFailureKind::from_stored)
                .is_some_and(crate::execution::checks::CheckFailureKind::is_infrastructure)
    }

    /// How this write moves the triple's counter. Derived from the payload rather
    /// than passed in by the caller, so no store site can forget to maintain it.
    pub(crate) fn infra_streak_op(&self) -> InfraStreakOp {
        if self.cached == Some(true) {
            return InfraStreakOp::Hold;
        }
        // A lane never offered to placement attempted nothing, so it neither
        // opens a streak nor proves the substrate healthy.
        if self
            .failure_kind
            .as_deref()
            .and_then(crate::execution::checks::CheckFailureKind::from_stored)
            .is_some_and(crate::execution::checks::CheckFailureKind::attempted_nothing)
        {
            return InfraStreakOp::Hold;
        }
        if self.is_infrastructure_failure() {
            // Recorded so the death is visible and the dormant re-arm can see
            // this head already met this fleet, but counted toward nothing:
            // the window clearing on its own is the normal outcome.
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

/// The infrastructure rows a triple holds under any of `scopes`, keyed by the
/// scope each one is bound to.
///
/// One read for every live counter, so a decision that spans several repair
/// domains is taken from a single snapshot rather than assembled from several.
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

/// One scope's stored evidence that a triple must not run.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct SuppressedScope {
    pub(crate) scope: String,
    /// The machine this scope bounds, for an environment-domain row.
    pub(crate) executor_id: Option<String>,
    /// The platform this scope bounds, for a head-on-platform row.
    pub(crate) platform: Option<String>,
    pub(crate) entry: CheckResultCacheEntry,
}

/// Why a triple was refused, carrying the rows that prove it.
///
/// The rows come back from the same read that took the decision, so a caller
/// reports the evidence it was refused ON rather than re-deriving a key and
/// hoping a second lookup finds the row.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SuppressedCheck {
    pub(crate) domain: InfraRepairDomain,
    /// Never empty: a suppression is always some scope's row. The environment
    /// domain carries one entry per eligible machine, so a message can name what
    /// each of them last did.
    pub(crate) scopes: Vec<SuppressedScope>,
    /// For a fleet-domain suppression, the eligible machines whose blindness
    /// is part of the identity it is bounded under: their telemetry turning
    /// fresh is a repair that lifts it. Empty for every other domain.
    pub(crate) fleet_blind: Vec<String>,
}

impl SuppressedCheck {
    /// The row a surface renders and re-stamps.
    pub(crate) fn evidence(&self) -> &CheckResultCacheEntry {
        &self
            .scopes
            .first()
            .expect("a suppression is always some scope's row")
            .entry
    }

    pub(crate) fn streak(&self) -> i64 {
        self.evidence().infra_failure_streak
    }

    /// The failure signature a lane-breaker suppression was tripped on.
    pub(crate) fn lane_signature(&self) -> Option<&str> {
        (self.domain == InfraRepairDomain::Lane)
            .then(|| {
                self.scopes.first().and_then(|scope| {
                    scope
                        .scope
                        .strip_prefix(crate::execution::lane_breaker::LANE_SCOPE_PREFIX)
                })
            })
            .flatten()
    }
}

/// The suppression bounding a triple: a spent counter in some repair domain,
/// else, for a review lane, a tripped lane breaker.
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
    crate::execution::lane_breaker::lane_trip_conn(
        conn,
        project_id,
        check_name,
        input_hash,
        Some(&scopes.placement_facts()),
    )
    .await
}

/// Which domain, if any, bounds this triple, given the rows its live scopes hold.
///
/// Ordered head, fleet, environment because the consequences narrow in that
/// order: this head is refused, the whole fleet is refused, or every machine
/// that could have taken the check is refused. A PARTIALLY bounded environment
/// set is deliberately not suppression: it is an avoid set, read separately.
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
    // Per platform, the way environments are per machine: a partly bounded
    // set narrows the request's platforms, and only a fully bounded one
    // refuses it.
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

/// The eligible machines whose own environment counters are spent, as executor
/// ids. Work may still be placed — just not here.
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

/// The platforms whose own head counters are spent for this triple. The
/// request may still run, just not on them.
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

/// The suppression bounding a triple right now, or `None` when it may still run.
///
/// This is the READ that renders a suppression, deliberately separate from
/// [`get_check_result`]: a hit there is a reusable VERDICT, while this is the
/// durable evidence that there is no verdict and no point looking for one.
/// Collapsing them would make a suppressed check look cached, which is the exact
/// lie the whole mechanism exists to avoid.
///
/// Whole rows come back because the caller needs two things from them: the
/// streak and the last infrastructure diagnostic (for the agent's message and
/// the operator's escalation), and every stored field, so a row can be
/// re-stamped onto the current tree and a suppressed check still appears in
/// tree-keyed listings instead of silently vanishing from the checklist.
pub(crate) fn get_suppressed_check_result(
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

/// Claim the single operator escalation a suppressed scope is allowed, returning
/// `true` for the caller that won it.
///
/// The conditional `UPDATE ... WHERE infra_escalated_at IS NULL` is what makes
/// exactly-once a fact the database enforces rather than an invariant inferred
/// from the counter: two cadences can evaluate the same triple concurrently, and
/// only one of them writes the stamp. The scope is the one the failure was
/// written under, so each repair domain escalates on its own terms.
pub(crate) fn claim_infra_escalation(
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

/// Whether a triple may execute right now — and, when it may and is already
/// infrastructure-failing, the reservation that makes it true for exactly one
/// caller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CheckExecutionClaim {
    /// Execute. Either the triple has no infrastructure history at all, or this
    /// caller reserved one of its bounded retries. `avoid` names the eligible
    /// machines whose own environment budgets are spent: the work may run, just
    /// not there. `avoid_platforms` names the platforms whose own head budgets
    /// are spent, which the request must drop from the platforms it counts.
    Clear {
        avoid: Vec<String>,
        avoid_platforms: Vec<String>,
    },
    /// Do not execute: the retry budget of a whole repair domain is spent, and
    /// the rows that prove it come back with the decision.
    Suppressed(Box<SuppressedCheck>),
}

/// Reserve one bounded retry for a triple, or report it suppressed.
///
/// This is the permission to execute, and the decision and the reservation share
/// one transaction on purpose. Asking with a plain read and then counting the
/// failure afterwards is not the same question: the write cadence and the
/// turn-end cadence can evaluate one triple concurrently, so at
/// `streak = BOUND - 1` both would observe "not suppressed", both would launch,
/// and the triple would cost `BOUND + 1` executions — more with more concurrent
/// evaluations. Deciding and reserving together makes the bound a fact the
/// database enforces rather than one inferred from a read that is already stale.
///
/// The reservation applies only to a scope with an OPEN streak (`>= 1`). A
/// healthy triple is not rationed: bounding executions at `streak = 0` would let
/// `BOUND` concurrent evaluations of a perfectly good check suppress it.
///
/// The fleet scope is read here but never charged: a fleet counter counts the
/// heads that died against it, which only the failure itself can say (see
/// [`InfraStreakOp::ChargeArm`]). Charging it per reservation is what turned
/// three re-arms of one dormant head inside one telemetry-blind minute into a
/// fleet-wide suppression (cairn/5671).
pub(crate) fn claim_check_execution(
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
                // Charge the retry to every scope that is still live for THIS
                // attempt. A bounded environment is excluded: the attempt is not
                // going there, so spending its budget again would charge a
                // machine for work it never received.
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

/// Store a project-declared check result keyed by `(project_id, check_name,
/// input_hash)`. The row retains the latest visible verdict until a pass exists;
/// once a pass exists, later failed attempts cannot demote that reusable evidence.
/// A pass may refresh another pass, including cache-hit tree/job re-stamping while
/// preserving the original executor provenance. This is a latest-row store, not
/// complete attempt history.
pub fn store_check_result(
    db: Arc<LocalDb>,
    mut result: CheckResultCacheWrite,
) -> Result<(), String> {
    result.target_results_json =
        crate::execution::check_parsers::stored_result_json(result.target_results_json);
    let streak_op = result.infra_streak_op().as_param();
    // Family is a property of the PAYLOAD, never of how the counter moves. A
    // re-stamp moves nothing (`Hold`) and is still an infrastructure row, so
    // reading the family off the streak op inserted every presentation row as a
    // verdict — a suppression rendering as a result about the agent's change.
    let row_family = if result.is_infrastructure_failure() {
        RowFamily::InfraSuppression
    } else {
        RowFamily::Verdict
    };
    run_checkpoint_cache_db(async move {
        db.write(|conn| {
            let result = result.clone();
            Box::pin(async move {
                // Unix MILLISECONDS, the one unit this column speaks. The
                // observation projection that writes every verdict row into the
                // same table records the observation's own millisecond instant,
                // and recency rankings compare the two families directly.
                let ran_at = chrono::Utc::now().timestamp_millis();
                // The head scope is shared by both families — verdicts are
                // written under it too — so a `Hold` re-stamp could otherwise
                // upsert onto a real red verdict and convert it into a
                // suppression. Invariant: a re-stamp reports an existing row and
                // never moves it between families.
                // `?22 = 2` is a fleet charge: it advances only when the row was
                // last charged by a different head, which the row's own
                // `job_id` and `tree_hash` record (the upsert compares them
                // before overwriting them with this head's).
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
    crate::execution::gates::sweep::notify_gate_evidence_changed();
    Ok(())
}

/// List every cached check result for a project at one sealed tree identity,
/// ordered by check name. Powers the `/checks` projection and the PR-node
/// `### Systematic checks` section, which render all of a tree's verdicts at once.
#[cfg(test)]
pub(crate) fn list_check_results(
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

/// List the MOST RECENT cached result per check name for a project, across every
/// sealed tree the project has ever run against. Where [`list_check_results`] is
/// keyed to one tree (the node/PR views, which show a single tree's verdicts),
/// this powers the project-settings Checks editor, which has no worktree in scope
/// and wants "how did each configured check last do".
///
/// One row per `check_name` is selected by ranking each check's rows by recency
/// (`ran_at`, tie-broken by `tree_hash`) and keeping the first. The tie-break
/// makes the pick deterministic when two trees share a `ran_at` second. Ordered
/// by check name for a stable render. Backed by
/// `idx_check_result_cache_project_check_recency`, whose column order matches the
/// partition and the ordering inside it.
///
/// This was an `NOT EXISTS` anti-join ("keep the row no newer row outranks"),
/// which is quadratic: SQLite could constrain the correlated inner scan only by
/// `project_id`, so it rescanned every project row once per project row. At the
/// 11,472 rows one real project had accumulated that is ~131M row visits, and it
/// measured 108.7 SECONDS against 45ms for a plain count of the same table
/// (CAIRN-3108). Because this runs inside the synchronous write-check planning
/// unit, that cost landed on the critical path of every source-touching commit.
/// The window form returns the identical rows in ~80ms. Keep it non-correlated.
///
/// One deliberate semantic difference: the anti-join returned BOTH rows when two
/// shared an exact (`ran_at`, `tree_hash`) — neither strictly outranks the other —
/// while `ROW_NUMBER` keeps one. Every caller keys by check name, so one row per
/// check is what they already assumed.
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

/// The most recent PASSING cached result per check name for one job.
///
/// This is the baseline selector for write-cadence check planning: "the last time
/// this check went green on THIS branch". Two properties matter and neither is
/// offered by [`list_latest_check_results_for_project`], which ranks rows across
/// the whole project regardless of job:
///
/// - **Job scoping.** A baseline tree is only a useful narrowing anchor if it sits
///   on the same branch lineage as the tree being planned. A row re-stamped by a
///   concurrently running sibling branch yields a delta that is the *symmetric
///   difference* of two unrelated trees — every file either branch touched — which
///   is routinely wider than the plain branch diff the narrowing was meant to beat.
/// - **Passing only.** Narrowing is anchored on a green verdict, so a failing row
///   must not displace the older green one it superseded. Ranking all rows and then
///   discarding a failing winner throws the branch's real baseline away and
///   collapses selection back to the full branch diff on every red run — exactly
///   when an agent is iterating and wants the tightest possible loop.
///
/// Non-correlated window form, for the reason spelled out on
/// [`list_latest_check_results_for_project`]: this runs inside the synchronous
/// write-check planning unit, on the critical path of every source-touching commit.
/// `idx_check_result_cache_job` constrains the scan to one job's rows.
pub(crate) fn list_latest_passing_check_results_for_job(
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

/// Return rows attributable to one executor connection generation. This is the
/// bulk invalidation and inspection seam; cache identity itself remains independent
/// of executor provenance.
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

/// Cached result for one project-declared check at one sealed tree identity.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckResultCacheEntry {
    pub(crate) project_id: String,
    pub(crate) tree_hash: String,
    /// Per-check input hash: the content identity of just this check's impact-
    /// matched files. The cache's real key (with project + check name).
    pub(crate) input_hash: String,
    pub(crate) check_name: String,
    pub(crate) exit_code: i32,
    pub(crate) passed: bool,
    pub(crate) output_tail: String,
    pub(crate) duration_ms: i64,
    pub(crate) ran_at: i64,
    pub(crate) target_results_json: Option<String>,
    pub(crate) job_id: Option<String>,
    pub(crate) cached: Option<bool>,
    /// Terminal classification of a FAILING check — `"timed_out"`,
    /// `"spawn_error"`, or `"killed"` — refining the binary `passed` verdict so
    /// abnormal deaths render as themselves. `None` for a pass, an ordinary
    /// non-zero exit, and legacy rows. See [`crate::execution::checks::CheckFailureKind`].
    pub(crate) failure_kind: Option<String>,
    /// Consecutive infrastructure failures recorded at this triple. `0` for a row
    /// whose latest evaluation produced a genuine verdict; at
    /// [`OBSERVED_INFRA_FAILURE_BOUND`] the triple is suppressed and no longer executed.
    pub(crate) infra_failure_streak: i64,
    pub(crate) executor_id: Option<String>,
    pub(crate) executor_device_id: Option<String>,
    pub(crate) executor_connection_generation: Option<i64>,
    pub(crate) executor_cell_id: Option<String>,
    pub(crate) executor_lease_epoch: Option<i64>,
    pub(crate) executor_started_at_unix_ms: Option<i64>,
    pub(crate) executor_finished_at_unix_ms: Option<i64>,
    pub(crate) toolchain_fingerprint: Option<String>,
    /// The commit whose `.cairn/config.yaml` declared the check this row's
    /// verdict came from. `None` on legacy rows written before provenance was
    /// recorded; such a row is diagnostic only and is never an exact reusable
    /// hit, because nothing proves which definition produced it.
    pub(crate) defined_by_commit_sha: Option<String>,
    pub(crate) governing_revision: Option<ConfigRevision>,
    /// The immutable observation a verdict row projects. `None` for an
    /// infrastructure row and for rows written before observations existed.
    pub(crate) source_observation_id: Option<String>,
    /// The source was unlinked by retention, not absent from legacy evidence.
    pub(crate) source_observation_evicted: bool,
}

/// A reusable hot-cache result and the immutable observation that produced it.
#[derive(Debug, Clone)]
pub(crate) struct ReusableCheckResult {
    pub(crate) entry: CheckResultCacheEntry,
    pub(crate) source_observation_id: String,
    pub(crate) environment_fingerprint: String,
}

/// Write payload for a check-result cache row.
#[derive(Debug, Clone)]
pub struct CheckResultCacheWrite {
    pub project_id: String,
    pub tree_hash: String,
    /// Per-check input hash — see [`CheckResultCacheEntry::input_hash`].
    pub input_hash: String,
    pub check_name: String,
    pub exit_code: i32,
    pub passed: bool,
    pub output_tail: String,
    pub duration_ms: i64,
    pub target_results_json: Option<String>,
    pub job_id: Option<String>,
    pub cached: Option<bool>,
    /// Terminal classification of a FAILING check — see
    /// [`CheckResultCacheEntry::failure_kind`].
    pub failure_kind: Option<String>,
    pub executor_id: Option<String>,
    pub executor_device_id: Option<String>,
    pub executor_connection_generation: Option<i64>,
    pub executor_cell_id: Option<String>,
    pub executor_lease_epoch: Option<i64>,
    pub executor_started_at_unix_ms: Option<i64>,
    pub executor_finished_at_unix_ms: Option<i64>,
    pub toolchain_fingerprint: Option<String>,
    /// The commit whose `.cairn/config.yaml` declared this check — see
    /// [`CheckResultCacheEntry::defined_by_commit_sha`].
    pub defined_by_commit_sha: Option<String>,
    /// Empty for legacy verdict rows; a head-scoped namespace for infrastructure
    /// breaker rows so overlapping jobs and commits cannot mutate each other.
    pub environment_fingerprint: String,
    pub verdict_platform: Option<String>,
    pub verdict_arch: Option<String>,
    pub verdict_environment_hash: Option<String>,
    /// A historical measurement-blind death recorded inside its grace: the
    /// row is recorded, so the death is visible and its head is remembered,
    /// but no counter moves. `false` for every verdict and every other death.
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
    /// When the test started, in milliseconds from the lane's timeline origin
    /// (the one `phases.origin` names). `None` for a test that never started,
    /// a deferral, and a runner that does not stamp starts.
    pub started_offset_ms: Option<i64>,
    /// `duration_ms` is a plain pass's duration read back from its bucket,
    /// within about 10% (`cairn_db::storage::check_passes`).
    pub duration_approximate: bool,
}

impl CheckTestResultRow {
    /// Whether this outcome is a plain pass, which the store keeps as its
    /// observation's pass set rather than as a row.
    pub(crate) fn is_plain_pass(&self) -> bool {
        cairn_db::storage::check_passes::is_plain_pass(
            &self.status,
            self.attempt_count,
            self.flaky,
            self.failure_excerpt.as_deref(),
            self.skip_reason.as_deref(),
            self.declaration_source.as_deref(),
        )
    }

    /// A plain pass as a reader gets it back: its id, passed, and its
    /// approximate duration; no start, no attempt count.
    pub(crate) fn plain_pass(test_id: String, duration_ms: Option<i64>) -> Self {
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

    /// This outcome as the store reads it back: a plain pass reduced to
    /// [`Self::plain_pass`] with its duration bucketed, anything else whole.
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

impl From<&crate::execution::check_parsers::CheckTestResult> for CheckTestResultRow {
    fn from(test: &crate::execution::check_parsers::CheckTestResult) -> Self {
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
    pub(super) fn new(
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

    pub(super) fn evaluated_commit(&self) -> &str {
        &self.evaluated_commit
    }
    pub(super) fn governing_revision(&self) -> &ConfigRevision {
        &self.governing_revision
    }
    pub(super) fn tree_hash(&self) -> &str {
        &self.tree_hash
    }
    pub(super) fn input_hash(&self) -> &str {
        &self.input_hash
    }
}

/// One plan-audit row of an observation.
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
    /// The commit whose content this execution evaluated.
    pub commit_sha: String,
    /// Immutable configuration that governed the executed check, independent of code.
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
    /// The implementation identity of the build that recorded it: provenance.
    pub runner_build_id: Option<String>,
    /// The check-semantics identity it was keyed under, which reuse matches.
    pub check_semantics_id: Option<String>,
    pub toolchain_fingerprint: Option<String>,
    pub output_tail: String,
    pub target_results_json: Option<String>,
    /// The population `tests` describes, as the producer's structured result
    /// declared it (`full`, `filtered`, `empty`, `fast`, `unknown`); `None` when
    /// the run produced no parse.
    pub selection: Option<String>,
    /// Tests the fast tier terminated at its per-test budget. Each one is also a
    /// `deferred` row in `tests`, persisted to `check_deferred_tests`.
    pub deferred_count: i64,
    /// The plan audit's state and, when it did not judge the run, why. `None`
    /// for a lane that carries no audit.
    pub plan_audit_state: Option<String>,
    pub plan_audit_note: Option<String>,
    /// Persisted to `check_audit_findings`.
    pub audit_findings: Vec<CheckAuditFindingRow>,
    /// Where the lane's wall clock went, when its runner measured it.
    pub phases: Option<CheckPhases>,
    /// The executor's `ExecutionWarmth`: what the cell held when the command
    /// started (`ExecutionWarmth::as_str`); `None` when it made no claim.
    pub execution_warmth: Option<String>,
    /// The executor's `CellOrigin` for the cell the command ran in.
    pub cell_origin: Option<ObservedCellOrigin>,
    /// The build jobs the executor gave the command, and what bounded them.
    pub build_jobs: Option<cairn_common::executor_protocol::BuildJobs>,
    pub tests: Vec<CheckTestResultRow>,
    /// The suppression scopes this verdict is evidence ABOUT, and the only ones
    /// a genuine verdict clears. A pass on one machine says nothing about a
    /// sibling machine's toolchain, so the producer — which knows where the run
    /// happened and what its selector could reach — names them rather than
    /// letting the cache infer a scope from the job id.
    pub infra_reset_scopes: Vec<String>,
    /// How a run that ended with a failure kind failed, normalized so attempts
    /// that failed the same way share it
    /// ([`crate::execution::lane_breaker::failure_signature`]). `None` for a
    /// verdict.
    pub failure_signature: Option<String>,
    /// Structured compiler evidence extracted before the display excerpt is cut.
    pub compile_diagnostic_json: Option<String>,
    /// Where a run that ended with a failure kind could have been placed
    /// ([`InfraScopes::placement_facts`]). `None` for a verdict.
    pub placement_facts: Option<String>,
    /// The substrate shape the runner concluded for a failure its own
    /// machinery produced (`SubstrateFailureShape::stored`). `None` for a
    /// verdict and for a failure the classifier read from the command's output.
    pub substrate_shape: Option<String>,
    /// The nested-Seatbelt state of the lane that ran, as the executor attested
    /// it for a macOS run
    /// (`SandboxCapabilityEvidence::check_lane_provenance`). `None` elsewhere.
    pub nested_sandbox_lane: Option<String>,
    /// The executor protocol the work was placed at
    /// (`CellExecutionMeta::executor_protocol_version`). Provenance only:
    /// never part of the reuse key. `None` when no executor accounted for
    /// the run.
    pub executor_protocol_version: Option<i64>,
}

impl FreshCheckObservationWrite {
    /// The rows this write stores, as the store will hold them: one row per
    /// identity in each table, the first written (both inserts are
    /// `ON CONFLICT DO NOTHING`).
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

    /// This observation as it may be recorded: complete and reusable only if
    /// the one evidence classification every reader applies
    /// ([`reconcile_evidence`](crate::execution::check_evidence::reconcile_evidence))
    /// grants that authority to the rows this write will store. The reuse
    /// predicate reads the stored `complete` and `reusable` columns, so a
    /// claim decided anywhere else could admit evidence its own page calls
    /// lost or incomplete. `compact` is the compact result this write stores.
    fn claiming_only_what_its_rows_carry(mut self, compact: Option<&str>) -> Self {
        use crate::execution::check_evidence::{reconcile_evidence, EvidenceInputs};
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
pub(crate) struct CachedCheckObservationWrite {
    pub manual_handle: Option<String>,
    pub project_id: String,
    /// The commit the reused verdict is being aliased ONTO.
    pub commit_sha: String,
    /// The commit whose `.cairn/config.yaml` declared the check at `commit_sha`
    /// — the definition this reuse was admitted under. The source observation
    /// keeps its own defining commit, untouched.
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
    /// The defining commit recorded at the EVALUATED commit's alias.
    pub defined_by_commit_sha: Option<String>,
    /// The defining commit recorded on the SOURCE observation, which may be a
    /// different commit when the verdict was reused.
    pub source_defined_by_commit_sha: Option<String>,
    /// Target configuration under which this evaluation or reuse was admitted.
    pub governing_revision: Option<ConfigRevision>,
    /// Original immutable evidence, never restamped to the reuse target's revision.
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
    /// The tier of the source observation; `None` on rows recorded before the
    /// column existed.
    pub selection: Option<String>,
    pub deferred_count: i64,
    /// The source observation's phase timings; `None` on rows recorded before
    /// they existed and on lanes whose runner does not measure them.
    pub phases: Option<CheckPhases>,
    pub execution_warmth: Option<String>,
    pub cell_origin: Option<ObservedCellOrigin>,
    pub build_jobs: Option<cairn_common::executor_protocol::BuildJobs>,
    /// The source observation's nested-Seatbelt lane state; `None` on rows
    /// recorded before it and on rows that are not macOS.
    pub nested_sandbox_lane: Option<String>,
    /// The executor protocol the source observation's work was placed at;
    /// `None` on rows recorded before it, which stay reusable as they were.
    pub executor_protocol_version: Option<i64>,
    pub tests: Vec<CheckTestResultRow>,
    /// Global counts, independent of the requested page and filters.
    pub persisted_counts: ObservationTestCounts,
    /// The observation's compact structured result (`verdict_result_json`):
    /// its parser, counts, and, when the producer wrote it, the evidence
    /// accounting the page reconciles against `persisted_counts`. Carries no
    /// per-test rows. `None` for a run that produced no parse.
    pub verdict_result: Option<crate::execution::check_parsers::ParsedCheckResult>,
    /// The source observation's number, so a reused verdict cites the execution
    /// it came from at `check-observations/{number}`.
    pub number: Option<u64>,
    /// The source observation's plan audit; `None` for a lane that carries none.
    pub plan_audit_state: Option<String>,
    pub plan_audit_note: Option<String>,
    /// Every finding but the report-only ones, which are only counted.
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
    /// Ledger-reported self-skips, which nextest normally reports as passes.
    pub self_skipped: usize,
}

impl ObservationTestCounts {
    pub fn total(&self) -> usize {
        self.passed + self.failed + self.skipped + self.deferred
    }
}

/// Where the cell a command ran in came from, as the executor's `CellOrigin`
/// reported it: the seed on the cell's first occupancy (`clone`, `catalog`,
/// `cold`) or `reused` after it, and the `CacheDistance` to the command's
/// commit when the executor measured one: from a clone's source, or from where
/// the command's class last completed in a reused cell.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservedCellOrigin {
    pub kind: String,
    pub distance_files: Option<i64>,
    pub distance_crates: Option<i64>,
    /// How long before the command its class last completed in the cell.
    pub class_age_ms: Option<i64>,
}

impl ObservedCellOrigin {
    pub(crate) fn from_executor(origin: &cairn_common::executor_protocol::CellOrigin) -> Self {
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

/// The observation columns [`observation_phases`] decodes, in its order.
const OBSERVATION_PHASE_COLUMNS: &str = "o.phase_setup_ms,o.phase_compile_ms,o.phase_test_ms,\
     o.phase_doctest_ms,o.phase_publish_ms,o.phase_origin,o.compiled_units,\
     o.phase_passes_json,o.execution_warmth,o.cell_origin_kind,\
     o.cell_origin_distance_files,o.cell_origin_distance_crates,o.build_jobs_json";

/// What [`observation_phases`] decodes: the phases when the row carries them,
/// and the executor's warmth, cell origin, and build jobs either way.
type ObservationMeasurements = (
    Option<CheckPhases>,
    Option<String>,
    Option<ObservedCellOrigin>,
    Option<cairn_common::executor_protocol::BuildJobs>,
);

/// Decode [`OBSERVATION_PHASE_COLUMNS`] starting at column `at`, and the
/// cell's class age (`o.cell_class_age_ms`) at column `class_age_at`.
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
    // A record this build cannot decode reads as unstated, never as a fault
    // in the verdict it rides beside.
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

/// The columns of [`OBSERVATION_TEST_OUTCOMES`] every per-test reader selects,
/// in the order [`observation_test_row`] decodes them.
const OBSERVATION_TEST_COLUMNS: &str = "test_id,status,duration_ms,attempt_count,failure_excerpt,skip_reason,declaration_source,flaky,started_offset_ms";

/// One observation's stored per-test rows, its id bound as `?1`: the result
/// rows united with the deferred tests as `status = 'deferred'`, so a deferred
/// test is visible as itself and no reader can count one as passed. Its plain
/// passes are not rows; [`observation_outcomes`] adds them.
///
/// The id filter sits inside each arm because Turso pushes no predicate into a
/// compound select. Filtered from outside, the union first materializes every
/// test row of every observation: 16 s for one observation's tests against
/// 75 ms through each table's key, on a production database of 3.3M test rows
/// (cairn/5304). `observation_lookups_seek_their_index` pins the plan.
const OBSERVATION_TEST_OUTCOMES: &str =
    "(SELECT test_id,status,duration_ms,attempt_count,failure_excerpt,skip_reason,
             declaration_source,flaky,started_offset_ms
        FROM check_test_results WHERE observation_id=?1
      UNION ALL
      SELECT test_id,'deferred',duration_ms,attempt_count,NULL,NULL,NULL,0,NULL
        FROM check_deferred_tests WHERE observation_id=?1) outcomes";

/// An observation's stored per-test rows, in test order.
fn observation_tests_sql() -> String {
    format!("SELECT {OBSERVATION_TEST_COLUMNS} FROM {OBSERVATION_TEST_OUTCOMES} ORDER BY test_id")
}

/// An observation's whole test manifest, in test order: its stored rows and its
/// plain passes. The two never name one test.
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

/// One page of an observation's manifest after the page's filters (an exact
/// status, a test-id substring), and how many tests passed the filters.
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

/// Status counts over the whole observation, before any page/name/status filter.
/// An observation's gating and allowlisted findings, and how many report-only
/// ones it has.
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

/// One per-test row selected as [`OBSERVATION_TEST_COLUMNS`].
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

/// Whether a recorded result answers its lane
/// ([`crate::execution::checks_status::LaneExistence::answers_the_lane`]),
/// classified by the rule every lane reader applies: from its exit verdict, its
/// stored failure kind, and its structured result when one was kept.
fn result_answers_the_lane(
    passed: bool,
    failure_kind: Option<&str>,
    target_results_json: Option<&str>,
) -> bool {
    let parsed = target_results_json.and_then(|json| {
        serde_json::from_str::<crate::execution::check_parsers::ParsedCheckResult>(json).ok()
    });
    crate::execution::checks_status::row_existence(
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

/// The verdict row at one projection key `(project, check, input hash,
/// environment, schema)`, seeking the table's primary key.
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

/// Put the key predicates in each arm: Turso does not push outer filters
/// through this union when it joins the observation table.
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

/// Whether `column`'s configuration source belongs to the family `param` names
/// (`'in_tree'` or `'workspace'`). InTree is every source that is not Workspace:
/// legacy rows whose defining commit is unknown carry a NULL source and remain
/// InTree coordinates, while Workspace is only ever an explicit source.
fn config_source_family_sql(param: &str, column: &str) -> String {
    format!(
        "(({param}='in_tree' AND {column} IS NOT 'workspace') \
          OR ({param}='workspace' AND {column}='workspace'))"
    )
}

/// The observation one commit alias names: its verdict, failure kind, and the
/// input hash it judged.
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

/// The verdict row at one projection key, when it exists.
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

/// Whether the hot projection row `observation` would replace holds an answer.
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

/// Whether the commit alias `observation` would replace names an answer. The
/// aliased observation's structured result is read from the verdict row that
/// still projects it; one a later observation has since displaced there is
/// classified by its exit verdict and failure kind alone.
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

/// Atomically persist an immutable fresh observation, its test manifest, commit
/// alias, and hot projection. Reuse remains gated by the immutable observation.
///
/// The alias and the projection are latest-evaluation pointers, and an attempt
/// that produced no verdict (an infrastructure death, a killed run, an empty or
/// incomplete selection) never moves one off an answer: it says nothing about
/// inputs another run already judged. Such an attempt is still recorded as its
/// own immutable observation; an infrastructure death also writes its
/// head-scoped infrastructure row, which lane readers choose between with the
/// answer it did not displace.
///
/// A request handle the write names is associated in the same transaction when
/// it can still take this observation. One that cannot (retired, or already
/// answered otherwise) does not stop the evidence from committing: the run
/// happened at a sealed coordinate, and the returned [`HandleAttachment`] says
/// what became of the handle.
///
/// The observation's address number is drawn before the write, in its own
/// transaction: the write holds the whole test manifest, and taking the
/// project's one counter row inside it made concurrent lanes fail each other
/// until a completed verdict exhausted its retries (cairn/7866).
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
    crate::execution::gates::sweep::notify_gate_evidence_changed();
    Ok(attachment)
}

/// The one transaction of [`record_fresh_check_observation`], inserting the
/// observation under the `number` already drawn for it. A re-recording of a
/// stored observation keeps the number it has.
async fn write_fresh_check_observation(
    db: &LocalDb,
    observation: FreshCheckObservationWrite,
    number: u64,
) -> Result<HandleAttachment, ObservationWriteError> {
    let compact = compact_verdict_result(observation.target_results_json.as_deref());
    let observation = observation.claiming_only_what_its_rows_carry(compact.as_deref());
    // The hot row keeps the result without its plain passes; the lane-answer
    // classification below reads only counts, so it may read either form.
    let stored_result = crate::execution::check_parsers::stored_result_json(
        observation.target_results_json.clone(),
    );
    let written = db
        .write(|conn| {
            let observation = observation.clone();
            let compact = compact.clone();
            let stored_result = stored_result.clone();
            Box::pin(async move {
                // Keep immutable equality and insertion under Turso's positional
                // bind limit by carrying the trailing provenance as one value.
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
                    // Both sides in the shape the store reads back, so an
                    // observation recorded before plain passes left the rows
                    // compares equal to its own re-recording.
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
                // A plain pass is not a row: it joins the observation's pass
                // set, one row for the whole run (cairn/7717). The schema's
                // one-outcome-per-test triggers cannot see the set, so the
                // write holds the rule for it.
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
                    // `check_test_results.status` cannot hold `deferred`, and must
                    // not: a deferral is not a test result. It has its own table.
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
                // A commit coordinate names the latest evaluation, not the
                // immutable evidence itself. An explicit retry at the same
                // coordinate supersedes this pointer while both source
                // observations remain immutable and independently citable,
                // unless the retry produced no verdict and the pointer holds one.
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
                        crate::execution::checks_base_compile::store::retire_answered_conn(
                            conn, job, &observation.commit_sha, &observation.check_name,
                            observation.ran_at, observation.publication_id.as_deref(),
                        ).await?;
                    }
                }
                let infrastructure = observation
                    .failure_kind
                    .as_deref()
                    .and_then(crate::execution::checks::CheckFailureKind::from_stored)
                    .is_some_and(crate::execution::checks::CheckFailureKind::is_infrastructure);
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

/// What a recording did with the request handle it names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HandleAttachment {
    /// The write names no handle.
    NoHandle,
    /// The handle now cites this observation.
    Attached,
    /// The handle already cited this exact observation and coordinate.
    AlreadyAttached,
    /// The handle can never take this observation: it was retired, or it is
    /// already answered otherwise. Its settled answer is left as it was.
    Unavailable { handle: String, reason: String },
}

/// Why a recording, its projection, or its claim settlement did not commit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ObservationWriteError {
    /// The store lost a race or ran out of time
    /// ([`DbError::is_transient`](cairn_core_base::storage::DbError::is_transient)), so
    /// the same write may still succeed.
    Transient(String),
    /// The write was refused: it contradicts what is already stored (an
    /// observation id naming different immutable evidence, a sealed
    /// coordinate it does not match), or the store rejected it outright.
    /// Repeating it can never succeed.
    Refused(String),
}

impl ObservationWriteError {
    pub(crate) fn from_store(context: &str, error: cairn_core_base::storage::DbError) -> Self {
        let message = format!("{context}: {error}");
        if error.is_transient() {
            Self::Transient(message)
        } else {
            Self::Refused(message)
        }
    }
}

impl From<cairn_core_base::storage::DbError> for ObservationWriteError {
    fn from(error: cairn_core_base::storage::DbError) -> Self {
        Self::from_store("check store", error)
    }
}

impl std::fmt::Display for ObservationWriteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Transient(message) | Self::Refused(message) => f.write_str(message),
        }
    }
}

impl From<ObservationWriteError> for String {
    fn from(error: ObservationWriteError) -> Self {
        error.to_string()
    }
}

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
    let changed = conn
        .execute(
            "UPDATE check_requests
         SET observation_id=?3,commit_sha=?4,tree_hash=?5,input_hash=?6,disposition=?7
         WHERE project_id=?1 AND id=?2
           AND (outcome_json IS NULL OR
                (observation_id IS NULL AND commit_sha=?4 AND tree_hash=?5 AND input_hash=?6))
           AND (observation_id IS NULL OR observation_id=?3)
           AND EXISTS (SELECT 1 FROM check_result_observations WHERE project_id=?1 AND id=?3)",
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
    // A replay can reach a handle whose response was already persisted.
    // Accept only the exact association; never rewrite a settled answer.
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

/// Attach a coalesced request once the publisher names its canonical source.
/// Fresh execution and cache reuse call the connection form inside their own
/// recorder transaction, so recording cannot leave those handles unassociated.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn attach_manual_check_observation(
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

/// Preserve only the facts the manual verdict classifier reads. Deserializing a
/// small projection skips the per-test arrays without allocating a second
/// manifest, and an absent or malformed parse stays absent.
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
        // Bounded at ingestion (named identities are capped), so the compact
        // column carries them whole: they are what the observation read
        // reconciles against the stored rows.
        #[serde(default)]
        accounting: Option<serde_json::Value>,
        #[serde(default)]
        ingestion: Option<serde_json::Value>,
        #[serde(default)]
        report: Option<String>,
        // A lint result's tree set and the base it subtracted: what judges
        // the observation again once the cache row projecting it is
        // replaced. Bounded by `MAX_LINT_TREE_FINDINGS`.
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
    // Only results that carry accounting or an ingestion record grow the
    // column, so a row recorded before them keeps its exact immutable shape on
    // re-record. The ingestion record is what tells a printed report's tally
    // with no kept rows from rows the store lost.
    if let Some(accounting) = summary.accounting {
        compact["accounting"] = accounting;
        compact["ingestion"] = summary.ingestion.unwrap_or(serde_json::Value::Null);
        // The first line says why a producer called itself incomplete.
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
    // Keep transfer losses even for producers without evidence accounting.
    // Existing compact rows retain their original shape unless they carry one.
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
pub(crate) fn compact_verdict_result_for_test(json: &str) -> Option<String> {
    compact_verdict_result(Some(json))
}

/// A stored compact result, decoded; one this build cannot read is none.
fn compact_result(
    json: Option<String>,
) -> Option<crate::execution::check_parsers::ParsedCheckResult> {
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

/// Record reuse at another commit without mutating either the source observation
/// or its original timestamp/provenance.
#[allow(dead_code)]
pub(crate) fn record_cached_check_observation(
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
    crate::execution::gates::sweep::notify_gate_evidence_changed();
    Ok(attachment)
}

/// One observation with a page of its tests; a `None` limit carries every
/// test past `offset`.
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

/// Workspace aliases include the exact target store revision. InTree keeps its
/// original coordinate (including folded definitions and unknown legacy aliases)
/// while excluding Workspace evidence; the defining SHA is provenance, not an
/// extra key on the pre-existing InTree relation.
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

/// The observation a permalink handle names, within one project.
fn observation_by_handle_sql() -> String {
    observation_row_sql(&format!(
        "check_result_observations o INDEXED BY {CHECK_OBSERVATION_HANDLE_INDEX}
          WHERE o.project_id=?1 AND o.public_handle=?2 AND o.public_handle IS NOT NULL"
    ))
}

/// The observation a row id names, within one project.
fn observation_by_id_sql() -> String {
    observation_row_sql("check_result_observations o WHERE o.project_id=?1 AND o.id=?2")
}

/// One observation row's columns, as [`load_observation_row`] reads them, from
/// `source` (a FROM clause with its WHERE, binding project id and key).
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

/// Load one immutable observation by the opaque public handle its permalink
/// carries; the internal UUID never renders.
pub fn get_check_result_observation_by_handle(
    db: Arc<LocalDb>,
    project_id: &str,
    public_handle: &str,
) -> Result<Option<CheckResultObservationProjection>, String> {
    load_observation_row(db, observation_by_handle_sql(), project_id, public_handle)
}

/// Load one immutable observation by its row id, for an address that carries
/// the raw id rather than the permalink handle.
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

/// The number a verdict citation names, read on a connection the caller
/// already holds.
pub(crate) async fn get_check_observation_number_conn(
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

/// The machine an observation was produced on and the platform its verdict
/// counts from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ObservationMachine {
    pub executor_id: Option<String>,
    pub verdict_platform: Option<String>,
    /// The toolchain the run measured, which names its runtime.
    pub toolchain_fingerprint: Option<String>,
}

pub(crate) fn get_check_observation_machine(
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
                    "SELECT executor_id, verdict_platform, toolchain_fingerprint FROM check_result_observations WHERE project_id=?1 AND id=?2",
                    params![keys.0.as_str(), keys.1.as_str()],
                ).await?;
                match rows.next().await? {
                    Some(row) => Ok(Some(ObservationMachine {
                        executor_id: row.opt_text(0)?,
                        verdict_platform: row.opt_text(1)?,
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

/// Why a job cannot supply a logical head coordinate.
///
/// A branchless job is a structural fact, not a database failure: a thread
/// session runs on the project's base branch and owns no branch of its own, by
/// design (see [`crate::threads`]). A caller that can offer its reader a way
/// forward has to tell that apart from a genuinely missing row, and one
/// formatted string could not — which is how a thread asking for a check was
/// told that a database row had failed to convert.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobLogicalHeadError {
    /// The job exists and carries no branch. `thread_owned` comes from the one
    /// canonical ownership answer ([`crate::threads::job_owner`], reading
    /// `jobs.thread_id`), so a thread reads as a thread rather than as an
    /// anonymous branchless row.
    Branchless { job_id: String, thread_owned: bool },
    /// No job with this id exists in the database that owns the id.
    MissingJob { job_id: String },
    /// The lookup itself failed, or the branch it found does not resolve.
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

/// A job's durable coordinate: the branch it owns, and the repository that
/// branch lives in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct JobBranchCoordinate {
    pub branch: String,
    pub repository: String,
}

/// Read a job's durable coordinate, or name precisely why it has none.
///
/// Separate from resolving that coordinate against the repository, because this
/// half is where the three cases part — owned, branchless, absent — and it is
/// answerable from the database alone.
pub(crate) async fn job_branch_coordinate(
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
        let thread_owned =
            crate::threads::job_owner(db, &job_id).await == crate::threads::JobOwner::Thread;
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

/// Resolve a job's current runner-owned logical head. The durable branch and
/// project repository are the complete coordinate; process cwd never participates.
pub async fn resolve_job_logical_head(
    orch: &Orchestrator,
    job_id: &str,
) -> Result<String, JobLogicalHeadError> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| JobLogicalHeadError::Failed(error.to_string()))?;
    let JobBranchCoordinate { branch, repository } = job_branch_coordinate(&db, job_id).await?;
    let repository = std::path::PathBuf::from(repository);
    let coordinate_repository = {
        let jj_binary_path = orch.jj_binary_path.clone();
        let config_dir = orch.config_dir.clone();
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

pub(crate) fn get_job_logical_head_sha(
    orch: &Orchestrator,
    job_id: &str,
) -> Result<String, String> {
    let orch = orch.clone();
    let job_id = job_id.to_string();
    run_checkpoint_cache_db(async move {
        resolve_job_logical_head(&orch, &job_id)
            .await
            .map_err(|error| error.to_string())
    })
}

/// Get the checkpoint cache result for a job.
/// Returns the cached CI/checkpoint command result if one exists.
pub fn get_checkpoint_cache_result_impl(
    orch: &Orchestrator,
    job_id: &str,
) -> Result<Option<CheckpointCacheResult>, String> {
    let db = run_checkpoint_cache_db({
        let dbs = orch.db.clone();
        let job_id = job_id.to_string();
        async move {
            cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?;
    let job_id = job_id.to_string();
    let job_id_for_head = job_id.clone();
    let row = run_checkpoint_cache_db(async move {
        db.read(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "
                        SELECT c.command, c.exit_code, c.commit_sha, c.is_dirty,
                               c.ran_at
                        FROM checkpoint_command_cache c
                        WHERE c.job_id = ?1
                        ORDER BY c.ran_at DESC
                        LIMIT 1
                        ",
                        (job_id.as_str(),),
                    )
                    .await?;

                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };

                Ok(Some((
                    row.text(0)?,
                    row.i64(1)? as i32,
                    row.text(2)?,
                    row.i64(3)?,
                    row.i64(4)? as i32,
                )))
            })
        })
        .await
        .map_err(|e| e.to_string())
    })?;

    let Some((command, exit_code, commit_sha, is_dirty, ran_at)) = row else {
        return Ok(None);
    };

    let current_sha = get_job_logical_head_sha(orch, &job_id_for_head).unwrap_or_default();
    let is_valid = commit_sha == current_sha && is_dirty == 0;

    Ok(Some(CheckpointCacheResult {
        command,
        exit_code,
        commit_sha: commit_sha[..7.min(commit_sha.len())].to_string(),
        is_valid,
        ran_at,
    }))
}

/// Run a cache read from synchronous code through
/// [`cairn_core_base::storage::run_db_blocking`]. One call is one thread and one
/// current-thread runtime, so a caller with several reads makes them all inside
/// a single call rather than one call each; async callers await the underlying
/// futures (such as [`resolve_job_logical_head`]) instead.
pub(crate) fn run_checkpoint_cache_db<T>(
    future: impl std::future::Future<Output = Result<T, String>> + Send + 'static,
) -> Result<T, String>
where
    T: Send + 'static,
{
    cairn_core_base::storage::run_db_blocking(move || future)
}

/// Fixtures this module's tests share with other modules' and crates' tests.
#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;

    /// A complete, reusable `rust` observation in `project-a`, ready for
    /// [`record_fresh_check_observation`]. Its handle is `id` zero-padded to
    /// 24 characters.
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

    /// A complete nextest result of `passing` plain passes plus one failure,
    /// one pass that needed a retry and was marked flaky, and one declared
    /// skip, as the runner hands it over: every test listed.
    pub fn many_passes_result(
        passing: usize,
    ) -> crate::execution::check_parsers::ParsedCheckResult {
        use crate::execution::check_parsers::{CheckFailure, CheckTestResult, ParsedCheckResult};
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

    /// One head (`job-test` at `commit`) evaluated once, its command dying
    /// against the fleet `digest`, the way the run path writes it: reserve,
    /// then store under the fleet scope at that head's own tree. Returns
    /// whether the reservation let it run.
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

    /// A failing write with an explicit classification, for the suppression
    /// tests. `kind` is the persisted `failure_kind` string.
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

    /// A passing write. The middle argument seeds both `tree_hash` and
    /// `input_hash` to the same value so tests that don't care about the
    /// distinction stay terse; tests that exercise the two independently set
    /// `input_hash` explicitly on the returned struct.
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

/// The items of a routed batch whose cache checkpoint the runner never
/// acknowledged while the batch ran, as the `(command, exit_code)` the
/// checkpoint callback would have carried.
pub fn missed_cache_checkpoints(
    items: &[cairn_common::executor_protocol::ProcessBatchItemOutcome],
) -> impl Iterator<Item = (&str, Option<i32>)> {
    items
        .iter()
        .filter(|item| item.unrecorded_cache_checkpoint.is_some())
        .map(|item| (item.header.as_str(), item.exit_code))
}

/// Record, from a routed batch's result, every cache checkpoint whose callback
/// the runner did not answer in time. The executor keeps the item's result
/// whatever the callback met, so this is the checkpoint's second chance, and a
/// missed callback costs nothing at all.
pub(crate) async fn record_missed_cache_checkpoints(
    orch: &Orchestrator,
    job_id: &str,
    items: &[cairn_common::executor_protocol::ProcessBatchItemOutcome],
) {
    for (command, exit_code) in missed_cache_checkpoints(items) {
        log::info!(
            "recording cache checkpoint for job {job_id} from its batch result; its callback was not answered"
        );
        record_cache_checkpoint(orch, job_id, command, exit_code).await;
    }
}

/// Cache a checkpoint command result if the executed command matches the job's checkpoint command.
/// This enables the checkpoint lookback optimization: when the programmatic checkpoint runs,
/// it can use this cached result instead of re-running the command.
pub async fn record_cache_checkpoint(
    orch: &Orchestrator,
    job_id: &str,
    command: &str,
    exit_code: Option<i32>,
) {
    // Check if this command matches the job's checkpoint command
    let checkpoint_cmd = match get_job_checkpoint_command(&orch.db.local, job_id).await {
        Some(cmd) => cmd,
        None => return, // No checkpoint command configured for this job
    };

    let normalized_checkpoint = normalize_command(&checkpoint_cmd);
    let normalized_executed = normalize_command(command);

    if normalized_checkpoint != normalized_executed {
        return; // Command doesn't match checkpoint command
    }

    let commit_sha = match resolve_job_logical_head(orch, job_id).await {
        Ok(sha) => sha,
        Err(_) => return,
    };
    let is_dirty = false;
    let now = chrono::Utc::now().timestamp() as i32;

    let cache_id = uuid::Uuid::new_v4().to_string();
    if let Err(e) = orch
        .db
        .local
        .write(|conn| {
            let cache_id = cache_id.clone();
            let job_id = job_id.to_string();
            let command = command.to_string();
            let normalized_executed = normalized_executed.clone();
            let commit_sha = commit_sha.clone();
            Box::pin(async move {
                conn.execute(
                    "DELETE FROM checkpoint_command_cache WHERE job_id = ?1",
                    (job_id.as_str(),),
                )
                .await?;
                conn.execute(
                    "
                    INSERT INTO checkpoint_command_cache (
                        id, job_id, command, normalized_command, exit_code,
                        commit_sha, is_dirty, ran_at, created_at
                    )
                    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                    ",
                    (
                        cache_id.as_str(),
                        job_id.as_str(),
                        command.as_str(),
                        normalized_executed.as_str(),
                        exit_code.unwrap_or(-1),
                        commit_sha.as_str(),
                        if is_dirty { 1 } else { 0 },
                        now,
                        now,
                    ),
                )
                .await?;
                Ok(())
            })
        })
        .await
    {
        log::warn!("Failed to cache checkpoint result: {}", e);
        return;
    }

    log::info!(
        "Cached checkpoint command result for job {}: exit={}, sha={}, dirty={}",
        &job_id[..8.min(job_id.len())],
        exit_code.unwrap_or(-1),
        &commit_sha[..7.min(commit_sha.len())],
        is_dirty
    );
}

async fn get_job_checkpoint_command(db: &LocalDb, job_id: &str) -> Option<String> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "
                    SELECT j.recipe_node_id, e.snapshot
                    FROM jobs j
                    LEFT JOIN executions e ON j.execution_id = e.id
                    WHERE j.id = ?1
                    LIMIT 1
                    ",
                    (job_id.as_str(),),
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            let Some(agent_node_id) = row.opt_text(0)? else {
                return Ok(None);
            };
            let Some(snapshot_json) = row.opt_text(1)? else {
                return Ok(None);
            };
            let snapshot: crate::models::ExecutionSnapshot =
                serde_json::from_str(&snapshot_json)
                    .map_err(|e| cairn_core_base::storage::DbError::Row(e.to_string()))?;

            // Find a standalone checkpoint node docked to this agent (parent_id)
            // and return its command for the CI lookback cache. Embedded
            // checkpoints no longer exist; only standalone command checkpoints.
            let checkpoint_node = snapshot.recipe.nodes.iter().find(|node| {
                node.parent_id.as_deref() == Some(agent_node_id.as_str())
                    && node.node_type.to_string() == "checkpoint"
            });
            Ok(checkpoint_node
                .and_then(|node| node.checkpoint_config.as_ref())
                .and_then(|config| config.command.clone()))
        })
    })
    .await
    .ok()
    .flatten()
}

#[cfg(test)]
pub(crate) mod tests {
    pub use super::testing::*;
    use super::*;
    /// Every statement that addresses one `(project, check, input hash)` lane of
    /// `check_result_cache`. Left to the planner, the two `/checks` lookups
    /// reached the table through an index on `project_id` alone and walked the
    /// project's whole history per check: 355 ms and 41 ms against 2 ms each
    /// through the key, roughly ten seconds of every poll on a 27-check project
    /// (cairn/5206). The engine's own lane reads and infrastructure-streak
    /// writes carry the identical predicate. Turso keeps no statistics, so an
    /// empty schema plans exactly as production does.
    #[tokio::test]
    async fn check_lookups_seek_the_primary_key() {
        let db = cairn_core_base::storage::migrated_test_db("check-lookup-plan.db").await;
        for (label, sql, binds) in [
            ("head rows", head_rows_sql(), 5),
            (
                "reusable verdict",
                reusable_check_result_sql(2, Some(1), "in_tree"),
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
    /// Every statement that reads one observation or its test manifest. The
    /// handle lookup reached the observation through `project_id` alone,
    /// walking every observation of the project, and each per-test read
    /// filtered the outcomes union from outside, which Turso answers by
    /// materializing every test row in the database first: 16 s per read on
    /// 3.3M rows against 75 ms through each table's key (cairn/5304).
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
    /// The detail column of `EXPLAIN QUERY PLAN` for `sql`, with each of its
    /// `binds` parameters bound to a placeholder.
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
    /// An observation's write takes its number as drawn and never writes the
    /// project's address counter, so a transaction holding that counter, as
    /// another lane's insert does, cannot fail it, however many tests it
    /// carries. Each recording draws a number of its own.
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
    /// `observation` carrying `parsed` as its structured result and per-test
    /// rows: a complete genuine red, reusable.
    fn red_observation(
        id: &str,
        environment: &str,
        parsed: &crate::execution::check_parsers::ParsedCheckResult,
    ) -> FreshCheckObservationWrite {
        let mut write = observation(id, &format!("commit-{id}"), environment);
        write.exit_code = 1;
        write.verdict = "failed".to_string();
        write.selection = Some(parsed.selection.clone());
        write.target_results_json = Some(serde_json::to_string(parsed).unwrap());
        write.tests = parsed.tests.iter().map(CheckTestResultRow::from).collect();
        write
    }
    /// Both writers of the hot row store the counts and every entry that is
    /// not a plain pass, and no passing entry: 2,000 passes listed one by one
    /// are about 300 KB of result, and what the row keeps fits in 2 KiB.
    #[tokio::test]
    async fn a_stored_verdict_keeps_counts_and_non_passes_but_no_plain_pass() {
        use crate::execution::check_parsers::ParsedCheckResult;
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
    /// A verdict an earlier build stored with every passing test listed and
    /// one stored slim are both served, before the existing-row rewrite and
    /// after it: the slim shape keeps `schemaVersion` 1 and the row its
    /// `result_schema_version`, so no cached verdict goes unserved.
    #[tokio::test]
    async fn verdicts_stored_before_and_after_the_slim_shape_are_both_served() {
        use crate::execution::cached_result_slimming::{slim_cached_results, SlimmingBudget};
        use crate::execution::check_parsers::ParsedCheckResult;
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
    /// A lane's phases land in their own columns, so one SQL query can divide
    /// minutes by phase; they read back on both observation paths, and a
    /// re-record that disagrees about them is refused like any other field.
    #[tokio::test]
    async fn an_observation_keeps_where_its_minutes_went() {
        use crate::execution::check_parsers::CheckPhasePass;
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

        // A lane whose runner measured nothing stores NULLs and reads `None`.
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
    /// A consumer that acts without a person reads the audit half from the row,
    /// so neither its state nor its findings may exist only as rendered text.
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

        // The page reads the audit through the projection, not the raw rows.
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
    /// A run's plain passes are its pass set, one row, and every other outcome
    /// is a row (cairn/7717): N plain passes and M other outcomes write M rows,
    /// and the observation reads back with every test and the same counts. The
    /// run is red, because the split does not depend on the verdict: a pass in
    /// a failed observation is in the set with its duration, and its failed
    /// row reads back whole (testing's rules for cairn/8866).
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
                // Whole, start offset and attempt count included.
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

        // Re-recording the identical run is idempotent against the stored shape.
        record_fresh_check_observation(db.clone(), write).unwrap();
    }
    /// A fast-tier observation persists its deferrals beside, never inside,
    /// `check_test_results`: no query over that table can count one as passed,
    /// every reader sees it through `check_test_outcomes`, and the observation
    /// row carries the tier and the tally.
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
        // Re-recording the identical observation is idempotent: the manifest
        // comparison reads deferrals back through the outcomes union too.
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

        // One terminal outcome per test: the schema refuses a result row for a
        // test the observation already deferred.
        let error = db
            .execute_script(
                "INSERT INTO check_test_results(observation_id, test_id, status, flaky)
                 VALUES ('obs-fast', 'crate::slow', 'passed', 0);",
            )
            .await
            .expect_err("a deferred test cannot also pass");
        assert!(error.to_string().contains("deferred"), "{error}");
    }
    /// One project with three jobs: an issue-owned job that owns a branch, a
    /// thread session that owns none, and (by omission) an id no job carries.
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
    /// A job that owns a branch yields the coordinate to resolve.
    #[tokio::test]
    async fn a_branch_owning_job_yields_its_coordinate() {
        let db = coordinate_db().await;

        let coordinate = job_branch_coordinate(&db, "job-issue")
            .await
            .expect("a job that owns a branch has a coordinate");
        assert_eq!(coordinate.branch, "cairn/1-builder");
        assert_eq!(coordinate.repository, "/tmp/project-a");
    }
    /// The bug this distinction exists for (CAIRN-4237): a thread session owns
    /// no branch BY DESIGN, and the query that filtered on `branch IS NOT NULL`
    /// could only report that structural fact as a missing row — so
    /// `cairn check run` from a thread died with "database row conversion
    /// failed", which reads as corruption.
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
    /// A branchless job that is not thread-owned is still a refusal, but it may
    /// not borrow a thread's explanation.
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
    /// A genuinely absent row stays an error, named as what it is.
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
    /// A lane whose runner reran two failures in the same build, from its
    /// output through ingestion to the store: the flaky pass and the repeat
    /// failure persist whole with both attempts, and the observation reads back
    /// accounted for.
    #[tokio::test]
    async fn a_rerun_lane_persists_its_flaky_and_repeat_failures_with_both_attempts() {
        use crate::execution::check_evidence::{
            reconcile_evidence, rerun_fixture, EvidenceClass, EvidenceInputs,
        };
        let db = cache_db().await;
        let parsed = crate::execution::check_parsers::parse_check_output(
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

    /// The observation read carries the compact result, accounting included,
    /// and the shared classification reconciles it against the stored rows. The
    /// second observation is the negative control: its writer was handed one
    /// row fewer than ingestion kept, which only the store comparison can see.
    #[tokio::test]
    async fn an_observation_read_reconciles_its_accounting_against_the_stored_rows() {
        use crate::execution::check_evidence::{reconcile_evidence, EvidenceClass, EvidenceInputs};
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
        let parsed = crate::execution::check_parsers::parse_check_output(
            "bun run test:rust",
            &format!(
                "{}{artifact}",
                crate::execution::check_parsers::RESULT_ARTIFACT_JSON_MARKER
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
        // Same row count as ingestion kept, one status different.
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
    /// Specimens arb 742c682b / b878ab1c (`cargo test`) and triome 631e1e04 /
    /// 14accab2 (vitest), on a project other than cairn: every row a printed
    /// report enumerates is stored under the observation and reads back, and the
    /// observation reads accounted for rather than lost.
    #[tokio::test]
    async fn a_non_cairn_projects_printed_reports_persist_every_row() {
        use crate::execution::check_evidence::{reconcile_evidence, EvidenceInputs};
        use crate::execution::check_parsers::parse_check_output;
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
    /// Specimens a282f65d / dbec1123 (api@aa6c0e2fd207): six cases under one
    /// title reached the writer as six rows of one identity, the store held
    /// one, and the observation was still recorded complete and reusable, so a
    /// later request reused what its own page called lost evidence. The writer
    /// records only the authority the evidence classification grants the rows
    /// it stores, and the reuse predicate reads exactly that.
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

        // A re-record of the same write normalizes the same way, so it is the
        // same immutable observation rather than a conflicting one.
        record_fresh_check_observation(db.clone(), collided).unwrap();
    }
    /// The stored counter for one triple. Read through the ordinary listing so the
    /// tests exercise the same column every surface reads.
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
    /// One full evaluation of a triple whose command infrastructure-fails:
    /// reserve the attempt, and only then "execute" and store. Returns whether
    /// the command would have run.
    ///
    /// Tests must drive the counter through this rather than through
    /// [`store_check_result`] alone. A retry is counted when it is RESERVED, so a
    /// test that only stores models an attempt that was never admitted — it can
    /// never observe the bound, which is exactly the hole that let concurrent
    /// cadences overshoot it.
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
    /// Spend a triple's entire retry budget, leaving it suppressed.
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
    /// Spend a triple's retry budget with several scopes live, storing each
    /// failure under `write_scope` — the one the classifier would have chosen for
    /// it. This is how a domain other than the head reaches its own bound.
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
    /// A stall bounds the platform it happened on: three macOS stalls at a
    /// commit leave a `[linux, macos]` request free to run on Linux, and only
    /// stalls on both suppress it.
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
        // The claim above reserved one attempt; finish it, then spend the rest.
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
    /// A stall with no platform scope to land on narrows to the head, and a
    /// verdict clears only the platform it was produced on.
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
    /// The cairn/4604 specimen: an evidence-classified host defect — a missing
    /// toolchain, a corrupt cache — on ONE machine.
    ///
    /// It must not re-arm on the next commit, because no commit repairs a
    /// machine. It must also not refuse the check, because another machine is
    /// healthy and a verdict from it beats a diagnostic from the broken one. So
    /// the check keeps running, and keeps running elsewhere.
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

        // Repair the machine and restart its executor, so its probes measure
        // something new — or declare the repair, which moves its epoch. Either
        // way the identity moves, and THAT is this domain's repair.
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
    /// A pass proves what it observed and nothing else. Machine B's green says
    /// the check works on B; it is not evidence that A's missing toolchain came
    /// back.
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
    /// When every machine that could take the check is spent, there is nowhere
    /// left to steer it, and the honest answer is to refuse it — naming each
    /// machine, so the reader knows what to repair.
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
    /// The cairn/4604 sequence, end to end. A defect no source commit can repair
    /// — a suite whose selector nothing in the fleet matches — reaches the bound
    /// at one commit, and neither the next commit nor a base-only head advance
    /// hands it three fresh attempts. Only the capability set changing does.
    #[tokio::test]
    async fn a_fleet_defect_stays_suppressed_across_commits_and_base_advances() {
        let db = cache_db().await;
        let digest = "no-windows-machine";
        // A fleet counter counts heads that died against it, so the bound is
        // three separate commits meeting the same fleet.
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

        // Enrolling a machine that matches the selector changes the capability
        // set, which IS this domain's repair.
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
    /// A transient condition must not spend a standing counter. A cell race or a
    /// lost link is about this attempt at this head, so the fleet counter never
    /// moves and the next commit — which is exactly this domain's repair — gets
    /// a full budget.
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
    /// cairn/5671's specimen. One head re-armed again and again against an
    /// unchanged fleet is asking one question, so it is one failure however
    /// many times it dies: three dormant re-arms inside one telemetry-blind
    /// minute must not suppress a lane fleet-wide.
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
    /// The other half of the rule: distinct heads dying against one fleet are
    /// distinct evidence, and three of them still reach the bound — the
    /// standing structural gap stays bounded.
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
            // A retry of the same head before the bound moves nothing.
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
    /// A death the runner judged transient and still inside its grace is
    /// recorded — the row exists, naming its head — and counts toward
    /// nothing, however many heads die in the window.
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
    /// Both fallbacks in [`InfraScopes::scope_for`]. A domain this scope set
    /// cannot address narrows to the head rather than inventing a counter: a
    /// fleet failure with no computed capability identity, and an environment
    /// failure whose provenance names no eligible machine, would otherwise bind
    /// to nothing at all.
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
    /// The bound itself. Each consecutive infrastructure failure moves the counter
    /// one step, and the triple becomes suppressed exactly AT the bound — not
    /// before it, which would strip a transient stumble of its retries.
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

        // Suppression is not a verdict: the reusable-result lookup still misses,
        // so nothing downstream can mistake it for a cached green.
        assert!(get_check_result(db.clone(), "project-a", "rust", "ih-rust")
            .unwrap()
            .is_none());
    }
    /// Reproduces CAIRN-3583: one head exhausts the infrastructure retry budget,
    /// then a fresh head with byte-identical check inputs arrives after repair.
    ///
    /// True of the HEAD domain and only of it. A new commit is the repair a
    /// transient failure is waiting for; it is not the repair for a broken
    /// machine or an unsatisfiable selector, and those keep their own counters.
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
    /// A late result from an older head cannot mutate the newer head's breaker.
    /// Each head scope spends its own retry budget and retains its own diagnostic
    /// even when claims and completions interleave.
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
    /// The specimen CAIRN-3823 was built from. A verdict recorded through the
    /// production writer carries the environment identity that produced it, and
    /// the surface that renders lanes must be able to see it. The predicate this
    /// replaced tested for the EMPTY fingerprint, so from the moment verdicts
    /// began carrying a real identity every lane on every node rendered
    /// `pending` over a store full of recorded green, and settle-waits declared
    /// those same lanes verdictless.
    /// Read one head's lanes the way the `/checks` projection does.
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
    /// An infrastructure row is diagnosis, not a verdict, and stays bound to the
    /// head that hit it: an unchanged tree on a new head must not render another
    /// head's stumble. Restoring the verdict families to this listing must not
    /// cost that scoping.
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
    /// The listing is this head's own evidence only. A row another tree wrote for
    /// the same input hash reaches `/checks` solely through the engine's reuse
    /// predicate (`checks::head_verdicts`), never through this query.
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
    /// One tree can hold one check's verdict from several environments at once,
    /// one per machine that ran it. A lane renders ONE state, so it renders the
    /// most recent evidence rather than whichever row a name-keyed map happened
    /// to keep last.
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
    /// The bound must hold when two cadences evaluate one triple at the same
    /// moment. This is precisely what a plain read cannot cover: at
    /// `BOUND - 1` both would observe "not suppressed", both would launch, and
    /// the triple would cost `BOUND + 1` executions. Reserving the attempt in
    /// the same statement that grants it is what lets only one through.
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
    /// A healthy triple is never rationed. This is not the bound being lax: at a
    /// streak of zero the database cannot yet distinguish healthy contention from
    /// a broken check, so a cumulative gate here would refuse a perfectly good
    /// check its verdict and render it `suppressed after 3 infrastructure
    /// failures` when nothing had failed — turning the kill switch into the
    /// outage. The cost of that choice is measured by
    /// [`concurrent_first_attempts_are_not_deduplicated_and_can_exceed_the_bound`]
    /// below, and the right fix for it is deduplication, not rationing
    /// (CAIRN-3271).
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
    /// Every infrastructure kind counts, and only infrastructure kinds do.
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
    /// The reset rule. A genuine verdict at the same input hash proves the
    /// substrate works, so it clears the counter AND the escalation stamp — a
    /// later relapse escalates again rather than failing silently.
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

        // An ORDINARY red is a genuine verdict too: the command ran and answered.
        store_check_result(
            db.clone(),
            failing_result("project-a", "ih-rust", "rust", None),
        )
        .unwrap();
        assert_eq!(streak_of(&db, "ih-rust", "rust").await, 0);
        assert!(!suppressed(&db, "rust", "ih-rust"));

        // Relapse: the cleared stamp means the operator hears about it again.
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
    /// A re-stamp reports a row that already exists; it must never move that row
    /// between families.
    ///
    /// The head scope is shared by both families — a verdict can legitimately be
    /// keyed by an infra-shaped environment identity — so without the guard a
    /// suppression re-stamp could land on a real red verdict and rewrite it into
    /// "Cairn declined to run this", hiding a genuine failure behind an
    /// infrastructure story.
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
    /// A pass carries an executor environment identity, while suppression carries
    /// the scopes the run was evidence about. The production observation writer
    /// must bridge those identities without clearing another head's independent
    /// breaker.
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
    /// The counter lives on the input-hash-keyed row, so a change to the check's
    /// inputs gets a full budget without any explicit un-suppression. This is why
    /// suppression can never outlive the thing it was about.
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
    /// An unsuppressed triple has nothing to escalate, however hard it is asked.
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
    /// A cache-hit re-stamp reports an older verdict onto a new tree. Nothing
    /// executed, so it must move neither the counter nor the escalation stamp —
    /// otherwise a suppressed check would un-suppress itself simply by being
    /// re-listed at each new commit.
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
    /// One infrastructure failure of `rust` as the runner records it: signed,
    /// carrying the placement facts it met, at the current result schema.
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
        failure.result_schema_version =
            crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64;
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
    /// cairn/5357. Three identical infrastructure reds of a review lane are a
    /// verdict about the lane: it is held in every review wave until its input,
    /// its placement facts, or a genuine verdict moves. Only review waves are
    /// held, and only review-cadence failures count.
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
        // A main-cadence red of the same shape is never counted.
        let main = lane_failure("m1", 103, "main", "in", "sig-a", &facts);
        record_fresh_check_observation(db.clone(), main).unwrap();
        // Nor is a review red that failed some other way.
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
                    crate::execution::lane_breaker::held_lane_conn(
                        conn,
                        "project-a",
                        "rust",
                        "in",
                        restamped,
                    )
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
        // A wave under other machines ran the lane and failed once: that
        // fresh red is not held. A later wave back under the tripped facts
        // only re-stamps the lane, and the projection reads that as held.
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
        verdict.result_schema_version =
            crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64;
        record_fresh_check_observation(db.clone(), verdict).unwrap();
        assert!(held(&review, "in").is_none(), "a genuine verdict lifts it");
        assert!(
            shown(db.clone(), true).await.is_none(),
            "and the projection says so"
        );
    }
    /// cairn/5921. The substrate shape the runner concluded is an immutable
    /// fact of the observation: it is stored, it is part of the row's identity
    /// (a re-record with another shape is refused), and the dormant re-arm's
    /// read returns it as the shape rather than as prose to be matched.
    #[tokio::test]
    async fn a_failing_observation_stores_the_substrate_shape_it_concluded() {
        use crate::execution::checks::SubstrateFailureShape;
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
                    crate::execution::lane_breaker::newest_review_failure_conn(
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
    /// The lane's nested-Seatbelt state is part of the immutable row: both
    /// readers return what was written, and a row without it reads as none.
    #[tokio::test]
    async fn the_lanes_nested_seatbelt_state_survives_the_store() {
        let db = cache_db().await;
        let lane = "unavailable (under the operator credential floor abababababab; launcher unconfined): refused (exit Some(71))";
        let mut recorded = observation("obs-nested", "commit-nested", "env-a");
        recorded.nested_sandbox_lane = Some(lane.to_string());
        let handle = recorded.public_handle.clone();
        record_fresh_check_observation(db.clone(), recorded.clone()).unwrap();
        // Recording the identical row again is idempotent: the field is part
        // of the immutable equality, not a reason to refuse.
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
        use crate::execution::check_parsers::parse_check_output;
        let db = cache_db().await;
        let notice = "Check result transfer: 1 excerpts truncated; 102400 bytes dropped; result bound 4194304 bytes";
        // Recording has no size-dependent branch after accepting a result.
        // Large-population budgeting belongs to the executor's in-memory tests;
        // this fixture protects row equality and loss reporting at persistence.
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
        // A plain pass's duration reads back at its bucket's centre.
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
        let parsed: crate::execution::check_parsers::ParsedCheckResult =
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
        let parsed: crate::execution::check_parsers::ParsedCheckResult =
            serde_json::from_str(&compact).unwrap();
        assert!(matches!(
            crate::execution::checks_status::verdict_evidence(true, Some(&parsed)),
            crate::execution::checks_status::VerdictEvidence::Verified
        ));
        let unverified = json.replace("\"unverified\":null", "\"unverified\":\"wrong runtime\"");
        let compact = compact_verdict_result(Some(&unverified)).unwrap();
        let parsed: crate::execution::check_parsers::ParsedCheckResult =
            serde_json::from_str(&compact).unwrap();
        assert!(matches!(
            crate::execution::checks_status::verdict_evidence(true, Some(&parsed)),
            crate::execution::checks_status::VerdictEvidence::Unverified(_)
        ));
        assert!(compact_verdict_result(Some("{broken")).is_none());
    }
    /// A handle that can take the observation is attached in the recording's
    /// own transaction. One that cannot (another project's, or one retention
    /// already deleted) leaves the evidence recorded and the handle untouched.
    #[tokio::test]
    async fn manual_fresh_handle_attaches_with_the_ledger_or_records_unattached() {
        let db = cache_db().await;
        db.execute_script(
            "INSERT INTO check_requests(id,project_id,accepted_at_ms,suite,consumer,requester_ref,priority,state,state_since_ms,updated_ms)
               VALUES('fresh-handle','project-a',1,'smoke','requested','test','review_check','queued',1,1),('foreign-handle','project-b',1,'smoke','requested','test','review_check','queued',1,1);",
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
                "SELECT observation_id,commit_sha,disposition,outcome_json
             FROM check_requests WHERE id='fresh-handle'",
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
            "INSERT INTO check_requests(id,project_id,accepted_at_ms,suite,consumer,requester_ref,priority,state,state_since_ms,updated_ms,commit_sha,tree_hash,input_hash,outcome_json)
             VALUES('shutdown-handle','project-a',1,'smoke','requested','test','review_check','queued',1,1,'commit-1','tree-commit-1','input-rust','{\"awaitingAdoption\":true}');",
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
                "SELECT observation_id,outcome_json FROM check_requests WHERE id='shutdown-handle'",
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
             VALUES('settled-handle','project-a',1,'smoke','requested','test','review_check','queued',1,1);",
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
        db.execute_script(
            "UPDATE check_requests SET outcome_json='{\"settled\":true}'
             WHERE id='settled-handle';",
        )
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
                "SELECT observation_id,outcome_json FROM check_requests WHERE id='settled-handle'",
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
               VALUES('cached-handle','project-a',1,'smoke','requested','test','review_check','queued',1,1);",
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
        // A later run at the same content must not change this request's answer.
        record_fresh_check_observation(
            db.clone(),
            observation("source-later", "commit-1", "env-a"),
        )
        .unwrap();
        let attached = db
            .query_one(
                "SELECT observation_id,commit_sha,tree_hash,disposition,outcome_json
             FROM check_requests WHERE id='cached-handle'",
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
        // Config revisions do not enter Workspace's reuse predicate, but the source family does.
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
        // A relaxed reuse predicate must never relax fresh-write seal equality.
        source.governing_revision = revision("store-4");
        source.id = "workspace-mismatch".into();
        source.public_handle = "workspace-mismatch000000".into();
        source.reusable = false;
        assert!(record_fresh_check_observation(db.clone(), source.clone()).is_err());
        source.governing_revision = ConfigRevision::InTreeCheckout;
        assert!(record_fresh_check_observation(db, source).is_err());
    }
    /// Three provenance values survive the round trip and stay distinguishable:
    /// the evaluated commit, the commit whose config declared the check at that
    /// coordinate, and the commit the reused verdict was produced at.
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

        // The hot row alone identifies one coherent commit: the check name, the
        // tree it was evaluated against, and the commit that defined it.
        let row = list_check_results(db.clone(), "project-a", "tree-commit-1")
            .unwrap()
            .pop()
            .expect("a hot row for the evaluated tree");
        assert_eq!(row.check_name, "rust");
        assert_eq!(row.tree_hash, "tree-commit-1");
        assert_eq!(row.defined_by_commit_sha.as_deref(), Some("commit-1"));

        // A newer Workspace answer at identical code cannot answer an InTree
        // resource read. InTree's historical alias coordinate still admits folds
        // and legacy unknown target provenance.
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
    /// A row whose defining commit was never recorded cannot prove which
    /// definition produced it, so it stays diagnostic-only on both sides of the
    /// join: the hot index row and the immutable observation behind it.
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

        // Restore the hot row and strip the observation instead: an immutable
        // legacy observation is equally unusable as reuse evidence.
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
        let sources = crate::execution::main_incidents_store::pending_sources(&db, 10, i64::MAX)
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
        crate::execution::main_incidents_store::finish_source(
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
        // The hot row holds only the latest evaluation of a key, its
        // `target_results_json` included. What each evaluation's structured
        // result said is its observation and per-test rows, which a later green
        // on the same key must leave readable.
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
    /// An attempt at `commit` in `environment` that ended without a verdict,
    /// written the way the run path writes an infrastructure death: its
    /// immutable observation, and its head-scoped infrastructure row.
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
    /// Which observation `commit-1`'s alias and the hot projection name in
    /// `environment`.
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
    /// A lane that judged its inputs and then died re-running them on the same
    /// machine keeps its verdict. Before, the death's observation took both the
    /// commit alias and the hot projection row, so a red became `died` to the
    /// merge gate (spending the operator's waiver on a head known red), a green
    /// stopped being reusable, and no reader could prefer the answer because
    /// it no longer existed.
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
        // With both rows standing, the lane readers have something to choose
        // between: the answer is shown and the death is noted beside it.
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
        crate::execution::checks_status::newer_attempt_note(&lanes[0]).unwrap();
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
    /// The migration keeps commit aliases whose defining commit is unknown as
    /// InTree coordinates. Such an alias naming an answer is still an answer at
    /// its coordinate: a fresh InTree attempt without a verdict there must not
    /// replace it.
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
    /// An answer still replaces an attempt that had none, and the newest of
    /// several attempts without one still stands for the lane until an answer
    /// arrives.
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
    /// Each environment keeps its own pointers: a death on one machine neither
    /// displaces nor is displaced by another machine's answer.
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
    /// A later commit with the SAME input hash but a new whole-tree hash re-stamps
    /// the single input-keyed row (upsert updates `tree_hash`) rather than adding
    /// a second row — so the tree-keyed listing follows the current tree.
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
    /// Insert a row with an explicit `ran_at`/`tree_hash` so recency and the
    /// tie-break are deterministic (the public `store_check_result` stamps
    /// `ran_at` with the wall clock, which can't order two same-second writes).
    async fn insert_row(
        db: &LocalDb,
        project_id: &str,
        tree_hash: &str,
        check_name: &str,
        passed: bool,
        output_tail: &str,
        ran_at: i64,
    ) {
        // `input_hash` is the cache key; here it mirrors `tree_hash` so each
        // distinct-tree insert stays a distinct row under the
        // `(project_id, check_name, input_hash)` primary key.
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
        // `rust` ran against an old failing tree, then a newer passing tree.
        insert_row(&db, "project-a", "tree-old", "rust", false, "old fail", 100).await;
        insert_row(&db, "project-a", "tree-new", "rust", true, "new pass", 200).await;
        // A second check, and a same-named check in another project that must not leak.
        insert_row(&db, "project-a", "tree-new", "frontend", true, "fe", 150).await;
        insert_row(&db, "project-b", "tree-new", "rust", true, "other", 999).await;

        let rows = list_latest_check_results_for_project(db, "project-a").unwrap();
        // One row per check name, ordered by name: frontend, then rust.
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].check_name, "frontend");
        assert_eq!(rows[1].check_name, "rust");
        // The `rust` verdict is the NEWER tree's pass, not the older fail.
        assert_eq!(rows[1].tree_hash, "tree-new");
    }
    #[tokio::test]
    async fn latest_per_check_breaks_ran_at_ties_deterministically() {
        let db = cache_db().await;
        // Same check at two trees with an IDENTICAL ran_at: the tie-break on
        // tree_hash keeps exactly one row (the lexicographically greater hash).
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
    /// The narrowing baseline for write-cadence planning must stay on the planning
    /// job's own branch. A sibling branch running the same check concurrently is the
    /// common case in a multi-agent workspace, and its tree is not an anchor on this
    /// lineage: diffing against it yields the symmetric difference of two unrelated
    /// trees, which drags every file the sibling touched into this branch's selector.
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
    /// Narrowing is anchored on a GREEN verdict, so a later red run must not displace
    /// the green one it superseded. Ranking all rows and discarding a failing winner
    /// throws the branch's real baseline away and collapses selection back to the full
    /// branch diff on every red run — precisely when an agent iterating on a failure
    /// wants the tightest loop.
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
    /// Among several green runs on one branch, the newest wins — that is the tightest
    /// sound anchor. Independent per check name.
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
    /// cairn://posts/453: a pass recorded on one machine, then a re-run on
    /// another that could not even fetch the commit. Both rows survive (their
    /// environments differ), and the newer one ended without a verdict, so the
    /// lane still reads as the pass, with the failed attempt noted beside it.
    /// The order they were recorded in does not change the answer.
    #[tokio::test]
    async fn a_lane_keeps_the_verdict_over_a_newer_attempt_that_produced_none() {
        // The head's lanes for `frontend` at `input` on `tree`, as `/checks`
        // and the checks wake read them.
        async fn frontend_lanes(db: &LocalDb) -> Vec<crate::execution::checks_status::LaneRow> {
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
    /// Reuse by key and the exact-head gate both read the stored verdict's
    /// check-semantics identity, never the build that recorded it.
    async fn reused_by_key_and_exactly(
        runner_build: Option<&str>,
        semantics: Option<&str>,
    ) -> (Arc<LocalDb>, Option<String>, bool) {
        let db = cache_db().await;
        let mut source = observation("obs-build", "commit-a", "declared-env");
        // An executor's own environment fingerprint, which admission never
        // compares: the coordinator that planned, keyed and parsed the run
        // stamps the check-semantics identity it is admitted by.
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

    /// A row recorded before the column existed never answers by key, but the
    /// head projection still finds it under the runner build id its key was
    /// made with.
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

    /// A request narrowed to one platform, or to one machine, reuses only what
    /// that platform or machine produced: asking for a Linux verdict must never
    /// be answered by a cached macOS one, and naming a machine must never be
    /// answered by its sibling.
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
