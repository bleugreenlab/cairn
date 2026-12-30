use super::rows::{
    read_revision, revision_source, row_to_check_result, run_checkpoint_cache_db,
    CheckResultCacheEntry, RowFamily, CHECK_RESULT_CACHE_KEY_INDEX,
};
use crate::check_parsers::ParsedCheckResult;
use crate::failure::CheckFailureKind;
use cairn_common::wire_vocabulary::platforms_admit;
use cairn_config::project_settings::CheckCommand;
use cairn_config::project_source::ConfigRevision;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::{params, Value};
use std::sync::Arc;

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

pub(super) fn reusable_check_result_sql(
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

#[derive(Debug, Clone)]
pub struct ReusableCheckResult {
    pub entry: CheckResultCacheEntry,
    pub source_observation_id: String,
    pub environment_fingerprint: String,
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
