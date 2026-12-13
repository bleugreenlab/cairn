//! Commit-addressable check observation resource.
//!
//! Persistence is intentionally accessed through `execution::cache`; resource
//! code owns only coordinate/query validation and presentation.

use cairn_common::query::{encode_query_params, QueryParam};
use cairn_core::internal::execution::cache::{
    get_check_result_observation_at_revision, get_check_result_observation_by_handle,
    get_check_result_observation_by_id, CheckResultObservationProjection,
};
use cairn_core::internal::execution::checks::requests;
use cairn_core::internal::execution::checks_status::{
    declared_observation_verdict, observation_verdict, ObservationVerdict,
};
use cairn_core::internal::mcp::handlers::branch::resolve_for_read;
use cairn_core::internal::mcp::handlers::run_context::project_id_by_key;
use cairn_core::internal::mcp::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;

use cairn_core::internal::execution::check_evidence::{
    reconcile_evidence, EvidenceClass, EvidenceInputs, EvidenceReconciliation,
};
use cairn_core::internal::resource_support::paging::{ReadLimits, RecordPage};

const DEFAULT_LIMIT: usize = 100;
const MAX_LIMIT: usize = 1000;
const RESULT_SCHEMA_VERSION: i64 =
    cairn_core::internal::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64;

#[derive(Debug, PartialEq, Eq)]
struct CheckResultsQuery {
    suite: String,
    environment: String,
    environment_fingerprint: String,
    status: Option<String>,
    name: Option<String>,
    /// `None`: every matching test past `offset`.
    limit: Option<usize>,
    offset: usize,
}

pub(super) async fn read_project_check_observation(
    orch: &Orchestrator,
    project: &str,
    handle: &str,
) -> Result<String, String> {
    use cairn_db::storage::address_numbers::{id_for_number, parse_number, Numbered};
    let uuid = request_handle(handle);
    let number = parse_number(handle);
    if uuid.is_none()
        && number.is_none()
        && (handle.len() != 24 || !handle.bytes().all(|byte| byte.is_ascii_hexdigit()))
    {
        return Err("Invalid check observation address: expected its number".to_string());
    }
    let db = orch.db.for_project(project).await;
    let project_id = match project_id_by_key(&db, project).await {
        Ok(project_id) => project_id,
        Err(error) => return Err(error),
    };
    // The number first; a legacy 24-hex handle or row UUID still opens the
    // same row, and the page names the mapping on its first line.
    if let Some(number) = number {
        let id =
            match id_for_number(&db, Numbered::CheckObservation, Some(&project_id), number).await {
                Ok(Some(id)) => id,
                Ok(None) => {
                    return cairn_platform::stack::off_frame(|| {
                        missing_numbered_observation(&db, project, &project_id, number)
                    })
                    .await
                }
                Err(error) => return Err(format!("Unable to read check observation: {error}")),
            };
        return match get_check_result_observation_by_id(db.clone(), &project_id, &id) {
            Ok(Some(observation)) => Ok(render_ledger_row(orch, &db, project, &observation)),
            Ok(None) => {
                cairn_platform::stack::off_frame(|| {
                    missing_numbered_observation(&db, project, &project_id, number)
                })
                .await
            }
            Err(error) => Err(format!("Unable to read check observation: {error}")),
        };
    }
    let legacy = |observation: &CheckResultObservationProjection| {
        let page = render_ledger_row(orch, &db, project, observation);
        match observation.number {
            Some(number) => format!(
                "{}\n\n{page}",
                cairn_db::storage::address_numbers::legacy_adjustment(
                    &format!("cairn://p/{project}/check-observations/{handle}"),
                    &cairn_uri::build_project_check_observation_uri(project, number),
                )
            ),
            None => page,
        }
    };
    let Some(uuid) = uuid else {
        return match get_check_result_observation_by_handle(db.clone(), &project_id, handle) {
            Ok(Some(observation)) => Ok(legacy(&observation)),
            Ok(None) => Err("Check observation not found".to_string()),
            Err(error) => Err(format!("Unable to read check observation: {error}")),
        };
    };
    // A UUID is either a raw observation row id or a check request id; only a
    // lookup tells which, and an address naming neither is simply not found.
    match get_check_result_observation_by_id(db.clone(), &project_id, &uuid) {
        Ok(Some(observation)) => return Ok(legacy(&observation)),
        Ok(None) => {}
        Err(error) => return Err(format!("Unable to read check observation: {error}")),
    }
    let request_db = match requests::request_db(orch, &project_id).await {
        Ok(db) => db,
        Err(error) => return Err(error),
    };
    match requests::load_request(&request_db, &project_id, &uuid).await {
        Ok(Some(row)) => Err(format!(
            "This is check request {}, not a ledger row. Read it at {}",
            row.number,
            row.uri(project)
        )),
        Ok(None) => Err("Check observation not found".to_string()),
        Err(error) => Err(error),
    }
}

async fn missing_numbered_observation(
    db: &cairn_db::storage::LocalDb,
    project: &str,
    project_id: &str,
    number: u64,
) -> Result<String, String> {
    use cairn_db::storage::address_numbers::{allocated_max, Numbered};
    match allocated_max(db, Numbered::CheckObservation, project_id).await {
        Ok(max) if number <= max => Err(format!(
            "Check observation {} was evicted by retention (windows: main 365d, review/manual 90d, write/other 30d).",
            cairn_uri::build_project_check_observation_uri(project, number)
        )),
        Ok(_) => Err("Check observation not found".to_string()),
        Err(error) => Err(format!("Unable to read check observation: {error}")),
    }
}

/// One ledger row as its permalink page, cited by its `check-observations`
/// handle; a row recorded before handles existed cites its commit coordinate.
fn render_ledger_row(
    orch: &Orchestrator,
    db: &std::sync::Arc<cairn_db::storage::LocalDb>,
    project: &str,
    observation: &CheckResultObservationProjection,
) -> String {
    let environment = if observation.environment_fingerprint.is_empty() {
        "unfingerprinted"
    } else {
        observation.environment_fingerprint.as_str()
    };
    let query = CheckResultsQuery {
        suite: observation.check_name.clone(),
        environment: environment.to_string(),
        environment_fingerprint: observation.environment_fingerprint.clone(),
        status: None,
        name: None,
        limit: Some(observation.test_total.max(1)),
        offset: 0,
    };
    let citation = observation
        .number
        .map(|number| cairn_uri::build_project_check_observation_uri(project, number));
    render_observation_page(
        project,
        &observation.source_commit_sha,
        &observation.source_commit_sha,
        &query,
        observation,
        citation.as_deref(),
        ran_on(orch, observation).as_deref(),
        Some(&judged_verdict(db, observation)),
    )
    .body
}

/// The lowercase hyphenated form of a 36-character UUID, or `None` for any
/// other shape. A check request id has this shape, but so does a raw
/// observation row id, so the shape alone never says which one an address
/// names; only a lookup does.  Ledger handles are 24 hex characters and never
/// take this shape.
pub(super) fn request_handle(handle: &str) -> Option<String> {
    if handle.len() != 36 {
        return None;
    }
    uuid::Uuid::try_parse(handle)
        .ok()
        .map(|uuid| uuid.hyphenated().to_string())
}

/// A check request's answer as resource lines: pending progress, a settled
/// verdict with its ledger citation when one was recorded, or why it has none.
/// Shared by the request resource and anything that renders one request.
pub(super) fn render_answer_lines(value: &serde_json::Value) -> Vec<String> {
    let text = |value: &serde_json::Value| value.as_str().map(str::to_string);
    let state = value["state"].as_str().unwrap_or("unknown");
    let mut lines = Vec::new();
    match state {
        "queued" | "running" | "parked" => {
            lines.push(format!("- State: {state} (pending, no verdict yet)"));
            if let Some(diagnostic) = text(&value["diagnostic"]) {
                lines.push(format!("- Progress: {diagnostic}"));
            }
            if let Some(executor) = text(&value["executor"]) {
                lines.push(format!("- Executor: {executor}"));
            }
            if let Some(since) = value["sinceUnixMs"].as_i64() {
                lines.push(format!("- Since: {}", millis_stamp(since)));
            }
            lines.push(String::new());
            lines.push("The check is still in flight. Read this resource again for its answer; once it settles, the recorded ledger observation is linked here.".into());
        }
        "complete" => {
            let result = &value["result"];
            let suite = text(&result["checkName"]).unwrap_or_default();
            lines.push("- State: complete".into());
            lines.push(format!("- Suite: {suite}"));
            let verdict = match (&result["noVerdict"], result["passed"].as_bool()) {
                _ if result["placementUnmet"].as_str().is_some() => format!(
                    "no verdict for the requested placement: {}",
                    result["placementUnmet"].as_str().unwrap_or_default()
                ),
                (no_verdict, _) if no_verdict.is_object() => format!(
                    "no verdict ({}): {}",
                    no_verdict["kind"].as_str().unwrap_or("unknown"),
                    no_verdict["cause"].as_str().unwrap_or("")
                ),
                (_, Some(true)) if result["verified"] == false => format!(
                    "unverified \u{2014} {}",
                    result["unverifiedReason"]
                        .as_str()
                        .unwrap_or("no verdict witness")
                ),
                (_, Some(true)) => "passed".into(),
                _ => "failed".into(),
            };
            lines.push(format!("- Verdict: {verdict}"));
            for (label, key) in [
                ("Disposition", "disposition"),
                ("Commit", "commitSha"),
                ("Tree", "treeHash"),
                ("Tier", "tier"),
                ("Selection", "selection"),
                ("Verdict platform", "verdictPlatform"),
                ("Runtime", "runtime"),
                ("Ran at", "ranAt"),
                ("Placement note", "placementNote"),
                ("Placement unmet", "placementUnmet"),
            ] {
                if let Some(value) = text(&result[key]).filter(|value| !value.is_empty()) {
                    lines.push(format!("- {label}: {value}"));
                }
            }
            if let Some(code) = result["exitCode"].as_i64() {
                lines.push(format!("- Exit code: {code}"));
            }
            if let Some(name) = text(&result["executor"]["name"]) {
                let os = text(&result["executor"]["os"]).unwrap_or_default();
                lines.push(format!("- Ran on: {name} ({os})"));
            }
            match text(&result["observationRef"]) {
                Some(reference) => lines.push(format!("- Ledger observation: {reference}")),
                None => lines.push(format!(
                    "- Ledger observation: none. {}",
                    text(&result["notRecorded"])
                        .unwrap_or_else(|| "This verdict was not recorded.".into())
                )),
            }
            if let (Some(_), Some(cause)) = (
                text(&result["observationRef"]),
                text(&result["notRecorded"]),
            ) {
                lines.push(format!("- Not recorded: {cause}"));
            }
            let output = text(&result["outputTail"]).unwrap_or_default();
            if !output.is_empty() {
                let fence = output_fence(&output);
                lines.push(String::new());
                lines.push("## Output tail".into());
                lines.push(String::new());
                lines.push(format!("{fence}\n{output}\n{fence}"));
            }
        }
        "conflictsWithBase" => {
            lines.push("- State: conflicts with base".into());
            for (label, key) in [
                ("Branch", "branch"),
                ("Head", "head"),
                ("Base branch", "baseBranch"),
                ("Base commit", "baseCommit"),
            ] {
                if let Some(value) = text(&value[key]) {
                    lines.push(format!("- {label}: {value}"));
                }
            }
            if let Some(paths) = value["paths"].as_array() {
                lines.push(format!(
                    "- Conflicting paths: {}",
                    paths
                        .iter()
                        .filter_map(|path| path.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
            }
            lines.push("- No test verdict: branch preparation conflicted with its base.".into());
        }
        "regenerationPending" => {
            let paths = value["paths"]
                .as_array()
                .map(|paths| {
                    paths
                        .iter()
                        .filter_map(|path| path.as_str())
                        .map(|path| format!("`{path}`"))
                        .collect::<Vec<_>>()
                        .join(", ")
                })
                .unwrap_or_default();
            lines.push(format!("- State: waiting on regeneration of {paths}"));
            for (label, key) in [
                ("Branch", "branch"),
                ("Head", "head"),
                ("Base branch", "baseBranch"),
                ("Base commit", "baseCommit"),
            ] {
                if let Some(value) = text(&value[key]) {
                    lines.push(format!("- {label}: {value}"));
                }
            }
            lines.push(
                "- No test verdict: the branch conflicts with its base only in declared \
                 regenerable paths. Its owner's replay takes the branch's bytes and regenerates \
                 them; check again once that settles (cairn:~/rebase shows it)."
                    .into(),
            );
        }
        "failed" => {
            lines.push("- State: failed".into());
            lines.push(format!(
                "- Error: {}",
                text(&value["error"]).unwrap_or_default()
            ));
        }
        "cancelled" => {
            lines.push("- State: cancelled (no verdict, not reusable)".into());
            lines.push(format!(
                "- Reason: {}",
                text(&value["reason"]).unwrap_or_default()
            ));
        }
        "lost" => {
            lines.push("- State: lost (no verdict; never a pass)".into());
            lines.push(format!(
                "- Evidence: {}",
                text(&value["evidence"]).unwrap_or_default()
            ));
        }
        other => {
            lines.push(format!("- State: {other}"));
            lines.push(format!("- Answer: {value}"));
        }
    }
    lines
}

fn parse_query(params: &[QueryParam], limits: ReadLimits) -> Result<CheckResultsQuery, String> {
    let mut suite = None;
    let mut environment = None;
    let mut status = None;
    let mut name = None;
    let mut limit = None;
    let mut offset = None;
    for param in params {
        let slot = match param.key.as_str() {
            "suite" => &mut suite,
            "environment" => &mut environment,
            "status" => &mut status,
            "name" => &mut name,
            _ => match param.key.as_str() {
                "limit" if limit.is_none() => {
                    let parsed = param.value.parse::<usize>().map_err(|_| {
                        "Query parameter 'limit' must be a positive integer".to_string()
                    })?;
                    if parsed == 0 || (limits == ReadLimits::Paged && parsed > MAX_LIMIT) {
                        return Err(format!(
                            "Query parameter 'limit' must be between 1 and {MAX_LIMIT}"
                        ));
                    }
                    limit = Some(parsed);
                    continue;
                }
                "offset" if offset.is_none() => {
                    offset = Some(param.value.parse::<usize>().map_err(|_| {
                        "Query parameter 'offset' must be a non-negative integer".to_string()
                    })?);
                    continue;
                }
                "limit" | "offset" => {
                    return Err(format!(
                        "Query parameter '{}' must be specified once",
                        param.key
                    ))
                }
                other => {
                    return Err(format!(
                        "Unsupported query parameter '{}' for project check results",
                        other
                    ))
                }
            },
        };
        if slot.is_some() || param.value.trim().is_empty() {
            return Err(format!(
                "Query parameter '{}' must be specified once with a non-empty value",
                param.key
            ));
        }
        *slot = Some(param.value.trim().to_string());
    }
    let suite = suite.ok_or_else(|| "Missing required query parameter 'suite'".to_string())?;
    let environment =
        environment.ok_or_else(|| "Missing required query parameter 'environment'".to_string())?;
    if let Some(value) = status.as_deref() {
        if !matches!(value, "passed" | "failed" | "skipped" | "deferred") {
            return Err(
                "Query parameter 'status' must be one of: passed, failed, skipped, deferred"
                    .to_string(),
            );
        }
    }
    let environment_fingerprint = if matches!(environment.as_str(), "current" | "unfingerprinted") {
        String::new()
    } else {
        environment.clone()
    };
    Ok(CheckResultsQuery {
        suite,
        environment,
        environment_fingerprint,
        status,
        name,
        limit: limits.limit(limit, DEFAULT_LIMIT, None),
        offset: offset.unwrap_or(0),
    })
}

pub(super) async fn read_project_check_results(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project: &str,
    revision: &str,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<String, String> {
    read_project_check_results_page(orch, request, project, revision, params, limits)
        .await
        .map(|page| page.body)
}

/// [`read_project_check_results`] as a page the read view continues in tests.
pub(super) async fn read_project_check_results_page(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project: &str,
    revision: &str,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<RecordPage, String> {
    let query = parse_query(params, limits)?;
    let db = orch.db.for_project(project).await;
    let project_id = project_id_by_key(&db, project).await?;
    let context = cairn_core::config::project_source_context::ProjectSourceContext::load_in(
        &db,
        &orch.config_dir,
        &project_id,
    )
    .await?;

    let resolution = resolve_for_read(orch, request, revision)
        .await
        .map_err(|error| format!("Unable to resolve requested revision '{revision}': {error}"))?;
    if resolution.project_id != project_id {
        return Err(format!("Requested revision '{revision}' resolved in a different project; refusing to substitute that commit"));
    }
    let mut query = query;
    // Pin Workspace HEAD once for both environment selection and alias lookup.
    let resolved_config = if context.is_workspace() || query.environment == "current" {
        Some(
            cairn_core::config::project_source::resolve(
                &context.source(),
                cairn_core::config::project_source::Revision::At {
                    commit: &resolution.commit_id,
                    reader: &cairn_core::config::tree_readers::ObjectRepoTree {
                        repo: resolution.object_repository_path.clone(),
                    },
                },
            )
            .map_err(|error| {
                format!(
                    "Unable to resolve suite '{}' at requested revision '{revision}': {error}",
                    query.suite
                )
            })?,
        )
    } else {
        None
    };
    let governing = if context.is_workspace() {
        resolved_config
            .as_ref()
            .expect("Workspace configuration resolved above")
            .governing
            .clone()
    } else {
        cairn_core::config::project_source::ConfigRevision::InTreeCommit(
            resolution.commit_id.clone(),
        )
    };
    if query.environment == "current" {
        let config = resolved_config.as_ref().and_then(|resolved| resolved.bytes.as_ref())
            .ok_or_else(|| format!("Unable to resolve suite '{}' at requested revision '{revision}': {} is unavailable", query.suite, cairn_core::config::project_source::CONFIG_REL_PATH))?;
        let settings: cairn_core::config::project_settings::ProjectSettingsFile = match serde_yaml::from_slice(config) {
            Ok(settings) => settings,
            Err(error) => return Err(format!("Unable to resolve suite '{}' at requested revision '{revision}': invalid {}: {error}", query.suite, cairn_core::config::project_source::CONFIG_REL_PATH)),
        };
        let Some(check) = settings
            .checks
            .as_ref()
            .and_then(|checks| checks.get(&query.suite))
        else {
            return Err(format!("Unable to resolve suite '{}' at requested revision '{revision}': suite is not configured", query.suite));
        };
        query.environment_fingerprint =
            cairn_core::internal::execution::check_identity::local_environment_identity(
                vec![
                    cairn_core::internal::execution::checks::check_toolchain_identity().to_string(),
                ],
                cairn_core::internal::execution::check_identity::verdict_environment_names(check),
            )
            .fingerprint;
    }

    match get_check_result_observation_at_revision(
        db.clone(),
        &project_id,
        &resolution.commit_id,
        &query.suite,
        &query.environment_fingerprint,
        RESULT_SCHEMA_VERSION,
        Some(&governing),
        query.status.as_deref(),
        query.name.as_deref(),
        query.limit,
        query.offset,
    ) {
        Ok(Some(observation)) => Ok(render_observation_page(
            project,
            revision,
            &resolution.commit_id,
            &query,
            &observation,
            None,
            ran_on(orch, &observation).as_deref(),
            Some(&judged_verdict(&db, &observation)),
        )),
        Ok(None) => Ok(RecordPage {
            body: render_miss(
                project,
                revision,
                &resolution.commit_id,
                &query.suite,
                &query.environment_fingerprint,
            ),
            noun: "tests",
            offset: query.offset,
            limit: query.limit,
            shown: 0,
            total: None,
            more: false,
            prelude_lines: None,
            unit_ends: None,
            continue_at: None,
        }),
        Err(error) => Err(format!("Unable to read check observation: {error}")),
    }
}

/// A check observation is a forensic record — it gets read next to app logs and
/// transcript turns — so its instants render on the host clock with the clock
/// named. A bare epoch integer told the reader nothing; an unlabelled stamp
/// would have invited them to read it on the wrong clock.
fn millis_stamp(millis: i64) -> String {
    cairn_core::internal::clock::stamp_millis_with_seconds(millis)
        .unwrap_or_else(|| millis.to_string())
}

/// The machine that ran an observation, as `name (os/arch)`, with the platform
/// this runner knows the machine by rather than the one the row records, so a
/// row labelled with the wrong platform reads as wrong beside it.
fn ran_on(orch: &Orchestrator, observation: &CheckResultObservationProjection) -> Option<String> {
    let executor_id = observation.executor_id.as_deref()?;
    let platform = orch.fleet.executor_platform(executor_id).map_or_else(
        || "platform not known to this runner".to_string(),
        |platform| platform.to_string(),
    );
    Some(format!(
        "{} ({platform})",
        orch.fleet.executor_name_for_text(executor_id)
    ))
}

fn verdict_platform_line(
    observation: &CheckResultObservationProjection,
    ran_on: Option<&str>,
) -> String {
    let label = match (
        observation.verdict_platform.as_deref(),
        observation.verdict_arch.as_deref(),
    ) {
        (Some(os), Some(arch)) => format!("{os}/{arch}"),
        (Some(os), None) => os.to_string(),
        (None, _) => "unrecorded".to_string(),
    };
    match ran_on {
        Some(machine) => format!("- Verdict platform: {label} · ran on {machine}"),
        None => format!("- Verdict platform: {label}"),
    }
}

/// The runtime the run measured, beside its platform: a check's runtime
/// instruments are part of its verdict environment, so two rows a Bun release
/// apart are different verdicts and the page says which one this is. Every
/// toolchain the run recorded is named, since the page shows what the run
/// measured rather than which of it the check declared; one the run was never
/// probed for (node, on a row older than its probe) is left out rather than
/// called unrecorded on every such row. Where that Node or Bun came from (the
/// executor's own pinned copy or the host's) is on the executor's page.
fn verdict_runtime_line(observation: &CheckResultObservationProjection) -> String {
    let runtime = observation
        .toolchain_fingerprint
        .as_deref()
        .map(cairn_checkenv::recorded_runtime)
        .unwrap_or_default();
    if runtime.is_empty() {
        return "- Runtime: unrecorded".to_string();
    }
    format!(
        "- Runtime: {}",
        cairn_core::internal::execution::check_identity::runtime_label(&runtime)
    )
}

#[cfg(test)]
fn render_observation(
    project: &str,
    revision: &str,
    commit: &str,
    query: &CheckResultsQuery,
    observation: &CheckResultObservationProjection,
    permalink: Option<&str>,
    ran_on: Option<&str>,
) -> String {
    render_observation_page(
        project,
        revision,
        commit,
        query,
        observation,
        permalink,
        ran_on,
        None,
    )
    .body
}

/// The plan audit the lane's headline counts, with each non-report-only finding
/// named by its identity and excerpt. Nothing for a lane that carries no audit.
fn plan_audit_lines(observation: &CheckResultObservationProjection) -> Vec<String> {
    let Some(state) = observation.plan_audit_state.as_deref() else {
        return Vec::new();
    };
    let mut lines = vec![
        String::new(),
        "## Plan audit".to_string(),
        String::new(),
        format!("- State: {state}"),
    ];
    if let Some(note) = observation.plan_audit_note.as_deref() {
        lines.push(format!("- Note: {note}"));
    }
    let mut tally: Vec<(&str, usize)> = Vec::new();
    for finding in &observation.audit_findings {
        match tally
            .iter_mut()
            .find(|(status, _)| *status == finding.status)
        {
            Some((_, count)) => *count += 1,
            None => tally.push((finding.status.as_str(), 1)),
        }
    }
    let mut counts: Vec<String> = tally
        .iter()
        .map(|(status, count)| format!("{count} {status}"))
        .collect();
    if observation.audit_reported > 0 {
        counts.push(format!(
            "{} reported (report-only, not listed)",
            observation.audit_reported
        ));
    }
    lines.push(format!(
        "- Findings: {}",
        if counts.is_empty() {
            "none".to_string()
        } else {
            counts.join(", ")
        }
    ));
    for finding in &observation.audit_findings {
        lines.push(format!(
            "- [{}] {} on {} · {} · statement {} · {}",
            finding.status,
            finding.rule,
            finding.table_name,
            finding.file,
            finding.statement,
            finding.issue.as_deref().unwrap_or("no issue")
        ));
        if let Some(shape) = finding.known_shape.as_deref() {
            lines.push(format!("  - Known shape: {shape}"));
        }
        if let Some(excerpt) = finding.excerpt.as_deref() {
            lines.push(String::new());
            lines.extend(excerpt.lines().map(|line| format!("    {line}")));
            lines.push(String::new());
        }
    }
    lines
}

/// An observation as a page of its tests: the observation's facts, then one
/// line per test on this page, then the retained output tail.
fn governing_revision_label(
    revision: Option<&cairn_config::project_source::ConfigRevision>,
) -> String {
    use cairn_config::project_source::ConfigRevision;
    match revision {
        Some(ConfigRevision::InTreeCommit(sha)) => format!("InTree commit `{sha}`"),
        Some(ConfigRevision::WorkspaceCommit { project_id, sha }) => {
            format!("Workspace project `{project_id}` store `{sha}`")
        }
        _ => "unknown (legacy provenance unavailable)".into(),
    }
}

/// An observation's verdict judged as every surface judges it
/// ([`observation_verdict`]), or as its run declared it when the store cannot
/// be read to judge it.
fn judged_verdict(
    db: &std::sync::Arc<cairn_db::storage::LocalDb>,
    observation: &CheckResultObservationProjection,
) -> ObservationVerdict {
    observation_verdict(db.clone(), &observation.project_id, observation.into()).unwrap_or_else(
        |error| {
            log::debug!(
                "observation {} judged as declared: {error}",
                observation.observation_id
            );
            declared_observation_verdict(&observation.project_id, observation.into())
        },
    )
}

/// `verdict` is the observation's judged verdict; `None` reads it as its run
/// declared it.
#[allow(clippy::too_many_arguments)]
fn render_observation_page(
    project: &str,
    revision: &str,
    commit: &str,
    query: &CheckResultsQuery,
    observation: &CheckResultObservationProjection,
    permalink: Option<&str>,
    ran_on: Option<&str>,
    verdict: Option<&ObservationVerdict>,
) -> RecordPage {
    let declared;
    let verdict = match verdict {
        Some(verdict) => verdict,
        None => {
            declared = declared_observation_verdict(&observation.project_id, observation.into());
            &declared
        }
    };
    let short_commit = commit.get(..12).unwrap_or(commit);
    let handle = format!("{}@{short_commit}", observation.check_name);
    let params = encode_query_params(&[
        QueryParam {
            key: "suite".into(),
            value: query.suite.clone(),
        },
        QueryParam {
            key: "environment".into(),
            value: query.environment.clone(),
        },
    ]);
    let coordinate = format!("cairn://p/{project}/check-results/{commit}?{params}");
    let citation = permalink.unwrap_or(&coordinate);
    // A cached alias answers this commit with an execution at another one; the
    // populations below are that execution's, never this request's.
    let reused_from = (observation.disposition == "cached").then(|| {
        let source = observation.number.map_or_else(
            || "its source observation has no number".to_string(),
            |number| cairn_uri::build_project_check_observation_uri(project, number),
        );
        format!(
            "the execution at {} ({source})",
            observation
                .source_commit_sha
                .get(..12)
                .unwrap_or(&observation.source_commit_sha)
        )
    });
    let (count_lines, evidence) = observation_evidence(observation, reused_from);
    let count_mismatch = evidence.class.revokes_authority();
    let mut body = vec![
        format!("# Check results: {}", observation.check_name),
        String::new(),
        format!("## {} observation", observation.disposition),
        String::new(),
        format!("- Project: {project}"),
        format!("- Requested revision: {revision}"),
        format!("- Resolved commit: {commit}"),
        // Evaluated code, target configuration and source execution are distinct
        // coordinates. An alias must never relabel the source's configuration.
        format!(
            "- Defined by commit: {}",
            observation.defined_by_commit_sha.as_deref().unwrap_or(
                if matches!(
                    observation.governing_revision,
                    Some(cairn_config::project_source::ConfigRevision::WorkspaceCommit { .. })
                ) {
                    "not applicable (Workspace configuration)"
                } else {
                    "unrecorded (legacy row)"
                }
            )
        ),
        format!(
            "- Governing configuration: {}",
            governing_revision_label(observation.governing_revision.as_ref())
        ),
        format!("- Evaluated tree: {}", observation.evaluated_tree_hash),
        format!("- Content hash: {}", observation.evaluated_input_hash),
        format!(
            "- Environment fingerprint: {}",
            observation.environment_fingerprint
        ),
        format!("- Citation: [{handle}]({citation})"),
        format!("- Source commit: {}", observation.source_commit_sha),
        format!(
            "- Source defined by commit: {}",
            observation
                .source_defined_by_commit_sha
                .as_deref()
                .unwrap_or(
                    if matches!(
                        observation.source_governing_revision,
                        Some(cairn_config::project_source::ConfigRevision::WorkspaceCommit { .. })
                    ) {
                        "not applicable (Workspace configuration)"
                    } else {
                        "unrecorded (legacy row)"
                    }
                )
        ),
        format!(
            "- Source governing configuration: {}",
            governing_revision_label(observation.source_governing_revision.as_ref())
        ),
        format!("- Source tree: {}", observation.source_tree_hash),
        format!("- Source content hash: {}", observation.source_input_hash),
        format!(
            "- Verdict: {} (exit {})",
            verdict.words, observation.exit_code
        ),
        verdict_platform_line(observation, ran_on),
        verdict_runtime_line(observation),
        format!("- Complete: {}", observation.complete && !count_mismatch),
        format!("- Reusable: {}", observation.reusable && !count_mismatch),
        format!(
            "- Parser/schema: {}/{}",
            observation.parser_version, observation.result_schema_version
        ),
        format!("- Evaluated at: {}", millis_stamp(observation.evaluated_at)),
        format!("- Ran at: {}", millis_stamp(observation.ran_at)),
        format!("- Duration: {} ms", observation.duration_ms),
        format!("- Cadence: {}", observation.cadence),
        format!(
            "- Selection: {}",
            observation
                .selection
                .as_deref()
                .unwrap_or("unrecorded (legacy row)")
        ),
    ];
    // The judged verdict's own lines sit under it: what the run recorded when
    // the judgement read now differs, and a lint row's findings.
    if let Some(at) = body.iter().position(|line| line.starts_with("- Verdict: ")) {
        let extra = verdict
            .recorded
            .iter()
            .map(|recorded| format!("- Recorded: {recorded}"))
            .chain(verdict.report.iter().map(|line| format!("  {line}")))
            .collect::<Vec<_>>();
        body.splice(at + 1..at + 1, extra);
    }
    body.extend(count_lines);
    if count_mismatch {
        body.push(format!(
            "- Recorded authority (overridden by count mismatch): complete={}, reusable={}",
            observation.complete, observation.reusable
        ));
    }
    // Deferrals are persisted separately from judged outcomes; the page keeps
    // that distinction even on observations whose enumeration is incomplete.
    if observation.selection.as_deref()
        == Some(cairn_core::internal::execution::check_parsers::FAST_TIER_SELECTION)
    {
        body.push(format!(
            "- Fast tier: {} deferred (ran past the per-test budget; not judged by this verdict)",
            observation.deferred_count
        ));
    }
    if let Some(phases) = &observation.phases {
        body.extend(phase_lines(phases, observation.duration_ms));
    }
    body.extend([
        String::new(),
        "## Evidence accounting".to_string(),
        String::new(),
    ]);
    body.extend(evidence.lines());
    if let Some(notice) = observation
        .verdict_result
        .as_ref()
        .and_then(|p| p.transfer_notice())
    {
        body.push(format!("- {notice}"));
    }
    body.push(String::new());
    if let Some(line) = cell_line(
        observation.execution_warmth.as_deref(),
        observation.cell_origin.as_ref(),
    ) {
        body.push(line);
    }
    if let Some(build_jobs) = observation.build_jobs {
        body.push(format!("- Build jobs: {}", build_jobs.describe()));
    }
    if let Some(lane) = observation.nested_sandbox_lane.as_deref() {
        body.push(nested_sandbox_lane_line(lane));
    }
    if let Some(generation) = observation.executor_connection_generation {
        body.push(format!("- Executor generation: {generation}"));
    }
    if let Some(protocol) = observation.executor_protocol_version {
        body.push(format!("- Executor protocol: v{protocol}"));
    }
    if let Some(epoch) = observation.executor_lease_epoch {
        body.push(format!("- Lease epoch: {epoch}"));
    }
    if let Some(started) = observation.executor_started_at_unix_ms {
        body.push(format!("- Executor started at: {}", millis_stamp(started)));
    }
    if let Some(finished) = observation.executor_finished_at_unix_ms {
        body.push(format!(
            "- Executor finished at: {}",
            millis_stamp(finished)
        ));
    }
    for (label, value) in [
        (
            "Non-authoritative reason",
            observation.non_reusable_reason.as_deref(),
        ),
        ("Failure kind", observation.failure_kind.as_deref()),
        ("Source run", observation.run_id.as_deref()),
        ("Source job", observation.job_id.as_deref()),
        ("Executor", observation.executor_id.as_deref()),
        ("Device", observation.executor_device_id.as_deref()),
        ("Cell", observation.executor_cell_id.as_deref()),
        ("Runner build", observation.runner_build_id.as_deref()),
        ("Toolchain", observation.toolchain_fingerprint.as_deref()),
    ] {
        if let Some(value) = value {
            body.push(format!("- {label}: {value}"));
        }
    }
    body.extend(plan_audit_lines(observation));
    let passed = observation
        .tests
        .iter()
        .filter(|test| test.status == "passed")
        .count();
    let failed = observation
        .tests
        .iter()
        .filter(|test| test.status == "failed")
        .count();
    let skipped = observation
        .tests
        .iter()
        .filter(|test| test.status == "skipped")
        .count();
    let deferred = observation
        .tests
        .iter()
        .filter(|test| test.status == "deferred")
        .count();
    let deferred = if deferred > 0 || observation.deferred_count > 0 {
        format!(", {deferred} deferred")
    } else {
        String::new()
    };
    body.extend([
        String::new(),
        "## Tests".to_string(),
        String::new(),
        format!(
            "{} passed, {} failed, {} skipped{deferred} on this page",
            passed, failed, skipped
        ),
        format!(
            "- Total: {} (matching current filters)",
            observation.test_total
        ),
        format!("- Offset: {}", observation.test_offset),
        match query.limit {
            Some(limit) => format!("- Limit: {limit}"),
            None => "- Limit: none".to_string(),
        },
    ]);
    let next_offset = observation
        .test_offset
        .saturating_add(observation.tests.len());
    if next_offset < observation.test_total {
        let mut params = vec![
            QueryParam {
                key: "suite".into(),
                value: query.suite.clone(),
            },
            QueryParam {
                key: "environment".into(),
                value: query.environment.clone(),
            },
        ];
        if let Some(status) = &query.status {
            params.push(QueryParam {
                key: "status".into(),
                value: status.clone(),
            });
        }
        if let Some(name) = &query.name {
            params.push(QueryParam {
                key: "name".into(),
                value: name.clone(),
            });
        }
        if let Some(limit) = query.limit {
            params.push(QueryParam {
                key: "limit".into(),
                value: limit.to_string(),
            });
        }
        params.push(QueryParam {
            key: "offset".into(),
            value: next_offset.to_string(),
        });
        body.push(format!(
            "- Next: cairn://p/{project}/check-results/{revision}?{}",
            encode_query_params(&params)
        ));
    } else {
        body.push("- Next: none".to_string());
    }
    // An element may itself hold several lines; count what the join renders.
    let prelude_lines = body.iter().map(|line| line.split('\n').count()).sum();
    for test in &observation.tests {
        let mut line = format!("- [{}] {}", test.status, test.test_id);
        // The start beside the duration is what dates a test against a host
        // event: `(663979 ms, started 52 m 10 s into the lane)`.
        let timing: Vec<String> = [
            test.duration_ms.map(|duration| {
                // A plain pass's duration is kept as a bucket about 10% wide.
                let about = if test.duration_approximate { "~" } else { "" };
                format!("{about}{duration} ms")
            }),
            test.started_offset_ms.map(|offset| {
                format!(
                    "started {} into the lane",
                    phase_span(u64::try_from(offset).unwrap_or(0))
                )
            }),
        ]
        .into_iter()
        .flatten()
        .collect();
        if !timing.is_empty() {
            line.push_str(&format!(" ({})", timing.join(", ")));
        }
        if test.flaky {
            line.push_str("; flaky");
        }
        if let Some(attempts) = test.attempt_count.filter(|attempts| *attempts > 1) {
            line.push_str(&format!("; {attempts} attempts"));
        }
        if let Some(reason) = test.skip_reason.as_deref() {
            line.push_str(&format!("; skip: {reason}"));
        }
        if let Some(source) = test.declaration_source.as_deref() {
            line.push_str(&format!("; declared by {source}"));
        }
        if let Some(failure) = test.failure_excerpt.as_deref() {
            line.push_str(&format!("; failure: {}", failure.replace('\n', " ")));
        }
        body.push(line);
    }
    // The retained output is often the only evidence a red carries: a script that
    // exits before reporting any test leaves its reason on stderr and nowhere else.
    let output = observation.output_tail.trim_end();
    if !output.is_empty() {
        let fence = output_fence(output);
        body.extend([
            String::new(),
            "## Output (tail)".to_string(),
            String::new(),
            format!("{fence}text"),
            output.to_string(),
            fence,
        ]);
    } else if observation.verdict == "passed" {
        body.extend([
            String::new(),
            "## Output (tail)".to_string(),
            String::new(),
            "No output tail retained. Retention clears passed output tails older than 7 days; an empty tail may also mean no output was recorded.".to_string(),
        ]);
    }
    RecordPage {
        body: body.join("\n"),
        noun: "tests",
        offset: observation.test_offset,
        limit: query.limit,
        shown: observation.tests.len(),
        total: Some(observation.test_total),
        more: false,
        prelude_lines: Some(prelude_lines),
        unit_ends: None,
        continue_at: None,
    }
}

/// The observation's count lines and its evidence reconciliation. A result
/// that carries accounting is reconciled from it, link by link; one recorded
/// before accounting falls back to comparing a retained nextest Summary with
/// the stored rows, and that comparison is one more input to the same
/// classification rather than a verdict of its own.
fn observation_evidence(
    observation: &CheckResultObservationProjection,
    reused_from: Option<String>,
) -> (Vec<String>, EvidenceReconciliation) {
    let parsed = observation.verdict_result.as_ref();
    let accounting = parsed.and_then(|parsed| parsed.accounting.as_ref());
    let (mut lines, retained_tally_mismatch) = if accounting.is_some() {
        (persisted_count_lines(observation), None)
    } else {
        observation_count_lines(observation)
    };
    let evidence = reconcile_evidence(EvidenceInputs {
        parsed,
        failure_kind: observation.failure_kind.as_deref(),
        expects_enumeration: None,
        persisted: Some(&observation.persisted_counts),
        reused_from,
        retained_tally_mismatch,
    });
    if let Some(accounting) = accounting {
        for pass in &accounting.passes {
            lines.push(match &pass.runner {
                Some(runner) => format!(
                    "- Runner-reported ({}, pass `{}`): {} total; {} passed, {} failed, {} skipped, {} timed out",
                    runner.source,
                    pass.pass,
                    runner.total,
                    runner.passed,
                    runner.failed,
                    runner.skipped,
                    runner.timed_out
                ),
                None => format!(
                    "- Runner witness unavailable for pass `{}`: the runner left no tally",
                    pass.pass
                ),
            });
        }
        lines.push(format!(
            "- Count reconciliation: {}",
            if evidence.class.revokes_authority() {
                "MISMATCH (see Evidence accounting). Enumeration is incomplete/non-authoritative; not reusable."
            } else if evidence.class == EvidenceClass::Accounted {
                "matched link by link (see Evidence accounting)"
            } else {
                "see Evidence accounting"
            }
        ));
    }
    (lines, evidence)
}

fn persisted_count_lines(observation: &CheckResultObservationProjection) -> Vec<String> {
    let counts = &observation.persisted_counts;
    vec![
        format!(
            "- Persisted outcomes (global): {} total; {} passed, {} failed, {} skipped, {} deferred",
            counts.total(), counts.passed, counts.failed, counts.skipped, counts.deferred
        ),
        format!(
            "- Self-skips: {} (ledger-reported; transferred from runner passes to persisted skips when reconciling)",
            counts.self_skipped
        ),
    ]
}

/// Compare a single nextest run with the global manifest, never with a page.
/// A composed tier's summaries may overlap, so even a retained single pass is
/// not a witness for the composition. Returns the lines and, on a mismatch,
/// the sentence that names it.
fn observation_count_lines(
    observation: &CheckResultObservationProjection,
) -> (Vec<String>, Option<String>) {
    let counts = &observation.persisted_counts;
    let mut lines = persisted_count_lines(observation);
    // Only nextest prints the Summary this compares; another runner's
    // observation without accounting has no retained tally at all.
    if let Some(parser) = observation
        .verdict_result
        .as_ref()
        .map(|parsed| parsed.parser.as_str())
        .filter(|parser| *parser != "nextest")
    {
        lines.push(format!(
            "- Runner witness unavailable: no runner tally was recorded for this {parser} result; using persisted counts"
        ));
        lines.push("- Count reconciliation: unavailable".into());
        return (lines, None);
    }
    let unavailable = if observation.selection.as_deref()
        == Some(cairn_core::internal::execution::check_parsers::FAST_TIER_SELECTION)
    {
        Some("composed fast tier; pass summaries are not a whole-lane tally")
    } else if observation.phases.as_ref().is_some_and(|phases| {
        phases
            .passes
            .iter()
            .filter(|pass| !matches!(pass.name.as_str(), "warmup" | "build"))
            .count()
            > 1
    }) {
        Some("multiple test passes; no unambiguous whole-lane tally")
    } else {
        None
    };
    let summary = cairn_core::internal::execution::check_parsers::nextest_summary_counts(
        &observation.output_tail,
    );
    if let Some(reason) = unavailable {
        lines.push(format!(
            "- Runner witness unavailable: {reason}; using persisted counts"
        ));
        lines.push("- Count reconciliation: unavailable".into());
        return (lines, None);
    }
    let Some(summary) = summary else {
        lines.push("- Runner witness unavailable: no single unambiguous nextest Summary retained; using persisted counts".into());
        lines.push("- Count reconciliation: unavailable".into());
        return (lines, None);
    };
    lines.push(format!(
        "- Runner-reported (nextest Summary): {} total; {} passed, {} failed, {} skipped, {} timed out",
        summary.run + summary.skipped, summary.passed, summary.failed, summary.skipped, summary.timed_out
    ));
    if observation.selection.as_deref() == Some("filtered") {
        lines.push("- Count reconciliation: unavailable (filtered selection; runner skips may include unselected tests outside the persisted manifest)".into());
        return (lines, None);
    }
    let matched = counts.passed.checked_add(counts.self_skipped) == Some(summary.passed)
        && Some(counts.failed) == summary.failed.checked_add(summary.timed_out)
        && counts.skipped.checked_sub(counts.self_skipped) == Some(summary.skipped)
        && counts.deferred == 0;
    if matched {
        lines.push("- Count reconciliation: matched after self-skip pass-to-skip transfers (counts only; not proof of test identity)".into());
        return (lines, None);
    }
    let mismatch = format!(
        "retained nextest Summary ({} total) disagrees with the stored rows ({} total) after {} self-skip pass-to-skip transfers",
        summary.run + summary.skipped,
        counts.total(),
        counts.self_skipped
    );
    lines.push(format!(
        "- Count reconciliation: MISMATCH after {} self-skip pass-to-skip transfers; runner total {}, persisted total {}. Enumeration is incomplete/non-authoritative; not reusable.",
        counts.self_skipped, summary.run + summary.skipped, counts.total()
    ));
    (lines, Some(mismatch))
}

/// A backtick fence longer than any backtick run inside the output, so tool
/// output that itself prints a fenced block cannot close this one early.
fn output_fence(output: &str) -> String {
    let longest_run = output
        .split(|character| character != '`')
        .map(str::len)
        .max()
        .unwrap_or(0);
    "`".repeat(longest_run.max(2) + 1)
}

fn render_miss(
    project: &str,
    revision: &str,
    commit: &str,
    suite: &str,
    environment: &str,
) -> String {
    format!(
        "# Check results: {suite}\n\n- Project: {project}\n- Requested revision: {revision}\n- Resolved commit: {commit}\n- Environment fingerprint: {environment}\n- Result schema: {RESULT_SCHEMA_VERSION}\n\n## Miss\n\nNo authoritative observation is recorded for this exact commit, suite, environment, and schema. Run the suite fresh; do not substitute a result from another commit or environment."
    )
}

/// The lane's nested-Seatbelt state as its executor attested it. A lane
/// without the capability ran its tests that need it as skips, never passes:
/// a check that requires it is placed on such a lane only when no capable
/// machine could take it, which is the fallback cairn/6339 retires.
fn nested_sandbox_lane_line(lane: &str) -> String {
    if lane.starts_with("unavailable") {
        format!(
            "- Nested Seatbelt (check lane): {lane}. Tests that need it were recorded skipped as nested-sandbox-exec, never passed; a check requiring it runs here only when placement waived the requirement because no capable machine could take it (cairn/6341, retired by cairn/6339)"
        )
    } else {
        format!("- Nested Seatbelt (check lane): {lane}")
    }
}

/// `- Cell: preparedWarmSlot · origin reused (12 files / 3 crates from the
/// commit) · class here 14 min before`: the executor's warmth, cell origin,
/// and how long before the lane its class last completed in the cell, under
/// the executor's own names, so a compile phase is read beside the cell state
/// that decides it.
fn cell_line(
    warmth: Option<&str>,
    origin: Option<&cairn_core::internal::execution::cache::ObservedCellOrigin>,
) -> Option<String> {
    let mut parts = Vec::new();
    if let Some(warmth) = warmth {
        parts.push(warmth.to_string());
    }
    if let Some(origin) = origin {
        let distance = match (origin.distance_files, origin.distance_crates) {
            (Some(files), Some(crates)) => {
                format!(" ({files} files / {crates} crates from the commit)")
            }
            _ => String::new(),
        };
        parts.push(format!("origin {}{distance}", origin.kind));
        if let Some(age) = origin.class_age_ms.and_then(|age| u64::try_from(age).ok()) {
            parts.push(format!("class here {} before", age_span(age)));
        }
    }
    (!parts.is_empty()).then(|| format!("- Cell: {}", parts.join(" · ")))
}

/// `40 s`, `14 min`, `3 h 5 min`: how long ago, at the precision it is read.
fn age_span(ms: u64) -> String {
    let seconds = ms / 1_000;
    let minutes = seconds / 60;
    match minutes {
        0 => format!("{seconds} s"),
        1..=59 => format!("{minutes} min"),
        _ => format!("{} h {} min", minutes / 60, minutes % 60),
    }
}

/// `12 s`, `6 m 48 s`, `450 ms`: a phase's length at the precision it is read.
fn phase_span(ms: u64) -> String {
    if ms < 1_000 {
        return format!("{ms} ms");
    }
    let seconds = (ms + 500) / 1_000;
    if seconds < 60 {
        format!("{seconds} s")
    } else {
        format!("{} m {} s", seconds / 60, seconds % 60)
    }
}

/// `- Phases: setup 12 s · compile 6 m 48 s (37 crates compiled) · test 2 m 25 s
/// · publish 4 s`, then the passes when the lane ran more than one. Whatever
/// of `duration_ms` the timeline does not cover is named, so a row whose
/// phases do not account for its duration says so.
fn phase_lines(
    phases: &cairn_core::internal::execution::check_parsers::CheckPhases,
    duration_ms: i64,
) -> Vec<String> {
    let compiled = match phases.compiled_units {
        Some(0) => " (nothing stale)".to_string(),
        Some(1) => " (1 crate compiled)".to_string(),
        Some(units) => format!(" ({units} crates compiled)"),
        None => String::new(),
    };
    let mut parts = vec![
        format!("setup {}", phase_span(phases.setup_ms)),
        format!("compile {}{compiled}", phase_span(phases.compile_ms)),
        format!("test {}", phase_span(phases.test_ms)),
    ];
    if phases.doctest_ms > 0 {
        parts.push(format!("doctest {}", phase_span(phases.doctest_ms)));
    }
    parts.push(format!("publish {}", phase_span(phases.publish_ms)));
    let measured = phases.setup_ms
        + phases.compile_ms
        + phases.test_ms
        + phases.doctest_ms
        + phases.publish_ms;
    let outside = u64::try_from(duration_ms)
        .unwrap_or(0)
        .saturating_sub(measured);
    if outside >= 1_000 {
        parts.push(format!("outside the timeline {}", phase_span(outside)));
    }
    let origin = if phases.origin == "executor" {
        ""
    } else {
        " (timed from the runner's start; the command's prelude is outside it)"
    };
    let mut lines = vec![format!("- Phases: {}{origin}", parts.join(" · "))];
    if phases.passes.len() > 1 {
        let passes: Vec<String> = phases
            .passes
            .iter()
            .map(|pass| {
                // Passes that run no test to a verdict (see lane-phases.ts).
                let run = if matches!(pass.name.as_str(), "warmup" | "build") {
                    "run"
                } else {
                    "test"
                };
                let summary = pass
                    .summary_ms
                    .map(|ms| format!(" (nextest {})", phase_span(ms)))
                    .unwrap_or_default();
                format!(
                    "{} compile {}, {run} {}{summary}",
                    pass.name,
                    phase_span(pass.compile_ms),
                    phase_span(pass.test_ms)
                )
            })
            .collect();
        lines.push(format!("- Passes: {}", passes.join(" · ")));
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;

    fn param(key: &str, value: &str) -> QueryParam {
        QueryParam {
            key: key.into(),
            value: value.into(),
        }
    }

    async fn request_fixture() -> (tempfile::TempDir, Orchestrator) {
        let db = cairn_core::internal::storage::migrated_test_db("check-request-resource.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','proj','/unused',1,1),('q','w','Q','other','/unused',1,1);
             INSERT INTO runs(id,project_id,status,created_at,updated_at)
               VALUES('run-1','p','running',1,1);",
        )
        .await
        .unwrap();
        let root = tempfile::tempdir().unwrap();
        let search = std::sync::Arc::new(
            cairn_core::internal::storage::SearchIndex::open_or_create(root.path().join("search"))
                .unwrap(),
        );
        let orch = Orchestrator::builder(
            std::sync::Arc::new(cairn_core::internal::db::DbState::new(
                std::sync::Arc::new(db),
                search,
            )),
            std::sync::Arc::new(
                cairn_core::internal::services::testing::TestServicesBuilder::new().build(),
            ),
            root.path().to_path_buf(),
            std::sync::Arc::new(crate::ResourcesHost),
        )
        .build();
        (root, orch)
    }

    #[tokio::test]
    async fn an_observation_opens_by_its_number_and_other_shapes_are_refused() {
        let (_root, orch) = request_fixture().await;
        let page = read_project_check_observation(&orch, "proj", "1")
            .await
            .unwrap_err();
        assert_eq!(page, "Check observation not found");
        seed_held_observation(&orch).await;
        let page = read_project_check_observation(&orch, "proj", "1")
            .await
            .unwrap();
        assert!(page.starts_with("# Check results: rust-tests"), "{page}");
        // A legacy 24-hex handle keeps its shape, and one naming no row is
        // not found.
        let page = read_project_check_observation(&orch, "proj", "0123456789abcdef01234567")
            .await
            .unwrap_err();
        assert_eq!(page, "Check observation not found");
        let page = read_project_check_observation(&orch, "proj", "not-a-handle")
            .await
            .unwrap_err();
        assert_eq!(
            page,
            "Invalid check observation address: expected its number"
        );
        // A 32-hex UUID spelling is neither shape: request ids are hyphenated.
        let simple = uuid::Uuid::new_v4().simple().to_string();
        let page = read_project_check_observation(&orch, "proj", &simple)
            .await
            .unwrap_err();
        assert_eq!(
            page,
            "Invalid check observation address: expected its number"
        );
    }

    /// The observation page leads with the judged verdict: a lint run that
    /// disowned its green reads `unverified — <reason>`, never `passed`, and
    /// once its base's set lands it reads the verdict that set gives, naming
    /// what the run recorded and the finding it adds. Judged from the stored
    /// result alone: no cache row projects this observation.
    #[tokio::test]
    async fn the_observation_page_leads_with_the_judged_verdict() {
        const REASON: &str = "no baseline for main tree base-tree (no recorded result carries a finding set for its inputs)";
        let platform = cairn_core::internal::execution::check_identity::gating_platform();
        let (_root, orch) = request_fixture().await;
        let db = orch.db.for_project("proj").await;
        let result = serde_json::json!({
            "parser": "rust-lint", "complete": true, "selection": "unknown",
            "passed": 0, "failed": 0, "skipped": 0, "deferred": 0, "failures": [],
            "unverified": REASON,
            "lintFindings": { "tree": ["clippy|type_complexity|port.rs|very complex type"],
                "baseline": { "base": "main", "commit": "base", "tree": "base-tree",
                    "inputHash": "base-input", "missing": "no recorded finding set" } }
        });
        db.execute(
            "INSERT INTO check_result_observations
               (id,public_handle,project_id,commit_sha,tree_hash,check_name,input_hash,
                environment_fingerprint,exit_code,verdict,complete,reusable,non_reusable_reason,
                parser_version,result_schema_version,ran_at,duration_ms,cadence,output_tail,
                verdict_result_json,verdict_platform)
             VALUES('obs-lint','a1b2c3d4e5f6a1b2c3d4e5f6','p','head','head-tree','rust-lint',
                'head-input','env',0,'passed',1,0,'the run declared its own result unverified',
                1,1,1000,1,'review','',?1,?2)",
            (result.to_string(), platform.to_string()),
        )
        .await
        .unwrap();
        let page = read_project_check_observation(&orch, "proj", "1")
            .await
            .unwrap();
        assert!(
            page.contains(&format!("- Verdict: unverified \u{2014} {REASON} (exit 0)")),
            "{page}"
        );

        db.execute(
            "INSERT INTO check_result_cache(project_id, tree_hash, input_hash, check_name,
                     environment_fingerprint, exit_code, passed, output_tail, duration_ms, ran_at,
                     target_results_json, verdict_platform)
             VALUES ('p', 'base-tree', 'base-input', 'rust-lint', 'env-base', 0, 1, '', 1, 2000,
                     ?1, ?2)",
            (
                serde_json::json!({
                    "schemaVersion": 1, "parser": "rust-lint", "complete": true,
                    "selection": "unknown", "passed": 0, "failed": 0, "skipped": 0,
                    "failures": [], "lintFindings": { "tree": [] }
                })
                .to_string(),
                platform.to_string(),
            ),
        )
        .await
        .unwrap();
        let page = read_project_check_observation(&orch, "proj", "1")
            .await
            .unwrap();
        assert!(page.contains("- Verdict: failed (exit 0)"), "{page}");
        assert!(
            page.contains(&format!(
                "- Recorded: unverified \u{2014} {REASON} (judged now against base base)"
            )),
            "{page}"
        );
        assert!(page.contains("port.rs type_complexity"), "{page}");
    }

    #[tokio::test]
    async fn missing_allocated_observations_report_retention_with_project_scoping() {
        use cairn_db::storage::address_numbers::{reserve, Numbered};
        let (_root, orch) = request_fixture().await;
        seed_held_observation(&orch).await;
        let db = orch.db.for_project("proj").await;
        db.execute_script(
            "UPDATE main_incident_sources SET processed_at = 1 WHERE observation_id IS NOT NULL;",
        )
        .await
        .unwrap();
        db.execute(
            "DELETE FROM check_result_observations WHERE id = ?1",
            (HELD_OBSERVATION.to_string(),),
        )
        .await
        .unwrap();
        // Reservations may leave gaps; the allocated range is intentionally
        // treated as previously issued without retaining per-row tombstones.
        assert_eq!(
            reserve(&db, Numbered::CheckObservation, "p").await.unwrap(),
            2
        );
        for number in ["1", "2"] {
            let page = read_project_check_observation(&orch, "proj", number)
                .await
                .unwrap_err();
            assert!(
                page.contains(&format!(
                    "cairn://p/proj/check-observations/{number} was evicted by retention"
                )),
                "{page}"
            );
            for window in ["main 365d", "review/manual 90d", "write/other 30d"] {
                assert!(page.contains(window), "{page}");
            }
        }
        for (project, number) in [("proj", "3"), ("other", "1")] {
            assert_eq!(
                read_project_check_observation(&orch, project, number)
                    .await
                    .unwrap_err(),
                "Check observation not found"
            );
        }
        assert!(read_project_check_observation(&orch, "proj", "0")
            .await
            .unwrap_err()
            .starts_with("Invalid"));
    }

    #[test]
    fn empty_passed_tail_explains_policy_without_claiming_it_was_scrubbed() {
        let mut observation = cached_observation();
        observation.output_tail.clear();
        let query =
            parse_query_paged(&[param("suite", "rust-tests"), param("environment", "env-1")])
                .unwrap();
        for verdict in ["passed", "failed"] {
            observation.verdict = verdict.into();
            let body = render_observation(
                "cairn",
                "main",
                "target-commit",
                &query,
                &observation,
                None,
                None,
            );
            if verdict == "passed" {
                assert!(
                    body.contains("Retention clears passed output tails older than 7 days"),
                    "{body}"
                );
                assert!(
                    body.contains("an empty tail may also mean no output was recorded"),
                    "{body}"
                );
                assert!(!body.contains("```text"), "{body}");
            } else {
                assert!(!body.contains("## Output (tail)"), "{body}");
            }
        }
    }

    const HELD_OBSERVATION: &str = "1f17d0d7-4fc7-46e6-b789-40b81e7866bf";
    const HELD_HANDLE: &str = "eac28997b54c433ca0f17791";

    /// A failed main-cadence ledger row, which also enqueues its incident source.
    async fn seed_held_observation(orch: &Orchestrator) {
        let db = orch.db.for_project("proj").await;
        db.execute_script(format!(
            "INSERT INTO check_result_observations
               (id,public_handle,project_id,commit_sha,tree_hash,check_name,input_hash,
                environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,
                result_schema_version,ran_at,duration_ms,cadence,output_tail)
             VALUES('{HELD_OBSERVATION}','{HELD_HANDLE}','p','commit-held','tree','rust-tests',
                'input','env',1,'failed',0,0,1,1,1000,1,'main','raw failure');"
        ))
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_uuid_resolves_by_lookup_never_by_shape() {
        let (_root, orch) = request_fixture().await;
        seed_held_observation(&orch).await;
        let request = uuid::Uuid::new_v4().to_string();
        orch.db
            .for_project("proj")
            .await
            .execute(
                "INSERT INTO check_requests(id,project_id,accepted_at_ms,suite,consumer,requester_ref,
                    priority,state,state_since_ms,updated_ms)
                 VALUES(?1,'p',1,'smoke','requested','test','review_check','queued',1,1)",
                (request.clone(),),
            )
            .await
            .unwrap();

        // A raw ledger row id renders the row, cited by its number, after the
        // line that maps the legacy address onto it.
        let adjusted = |legacy: &str| {
            format!(
                "Adjusted: `address` `cairn://p/proj/check-observations/{legacy}` → `cairn://p/proj/check-observations/1` (addressed by its number; the storage-id link still resolves to the same row).\n\n"
            )
        };
        let numbered = read_project_check_observation(&orch, "proj", "1")
            .await
            .unwrap();
        assert!(
            numbered.starts_with("# Check results: rust-tests"),
            "{numbered}"
        );
        assert!(
            numbered.contains("(cairn://p/proj/check-observations/1)"),
            "{numbered}"
        );
        let page = read_project_check_observation(&orch, "proj", HELD_OBSERVATION)
            .await
            .unwrap();
        assert_eq!(
            page.strip_prefix(&adjusted(HELD_OBSERVATION)),
            Some(numbered.as_str()),
            "{page}"
        );
        assert!(!page.contains("check-requests"), "{page}");
        // The row is the same one its legacy handle names.
        let by_handle = read_project_check_observation(&orch, "proj", HELD_HANDLE)
            .await
            .unwrap();
        assert_eq!(
            by_handle.strip_prefix(&adjusted(HELD_HANDLE)),
            Some(numbered.as_str()),
            "{by_handle}"
        );
        // Another project's row is not this project's.
        assert_eq!(
            read_project_check_observation(&orch, "other", HELD_OBSERVATION)
                .await
                .unwrap_err(),
            "Check observation not found"
        );

        // A check request id points at the request, which opens.
        let page = read_project_check_observation(&orch, "proj", &request)
            .await
            .unwrap_err();
        assert!(page.contains("cairn://p/proj/check-requests/1"), "{page}");
        let opened =
            super::super::check_requests::read_check_request(&orch, "proj", &request, false)
                .await
                .unwrap();
        assert!(!opened.contains("is unknown"), "{opened}");

        // A UUID naming neither is not found, never a redirect to nothing.
        let unknown = uuid::Uuid::new_v4().to_string();
        assert_eq!(
            read_project_check_observation(&orch, "proj", &unknown)
                .await
                .unwrap_err(),
            "Check observation not found"
        );
    }

    #[tokio::test]
    async fn the_stuck_source_footer_cites_an_observation_that_opens() {
        let (_root, orch) = request_fixture().await;
        seed_held_observation(&orch).await;
        let db = orch.db.for_project("proj").await;
        let now = 1 + 3600 + 1;
        let health = cairn_core::internal::execution::main_incidents_store::source_health(
            &db,
            Some("p"),
            None,
            now,
        )
        .await
        .unwrap();
        assert_eq!(health.stuck, 1);
        let text = health.to_string();
        let prefix = "held observation cairn://p/proj/check-observations/";
        let start = text.find(prefix).unwrap_or_else(|| panic!("{text}")) + prefix.len();
        let number: String = text[start..]
            .chars()
            .take_while(|c| c.is_ascii_digit())
            .collect();
        assert_eq!(number, "1", "{text}");
        let page = read_project_check_observation(&orch, "proj", &number)
            .await
            .unwrap();
        assert!(page.starts_with("# Check results: rust-tests"), "{page}");
        assert!(
            !text.contains(&format!("held observation `{HELD_OBSERVATION}`")),
            "{text}"
        );
    }

    #[test]
    fn request_answer_without_a_ledger_row_names_why() {
        let page = render_answer_lines(&serde_json::json!({"state":"complete","result":{
            "checkName":"lint","passed":false,"verified":true,"exitCode":1,
            "observationRef":null,"notRecorded":"ledger write failed","outputTail":""
        }}))
        .join("\n");
        assert!(
            page.contains("- Ledger observation: none. ledger write failed"),
            "{page}"
        );
    }

    fn parse_query_paged(params: &[QueryParam]) -> Result<CheckResultsQuery, String> {
        parse_query(params, ReadLimits::Paged)
    }

    /// Suite and environment are required. A model's page defaults to 100
    /// tests and names at most 1000; code gets every test unless it asks for
    /// fewer, and any number it asks for.
    #[test]
    fn query_requires_suite_and_environment() {
        let base = [param("suite", "rust"), param("environment", "fp")];
        let with = |limit: &str| {
            let mut params = base.to_vec();
            params.push(param("limit", limit));
            params
        };
        assert_eq!(parse_query_paged(&base).unwrap().limit, Some(DEFAULT_LIMIT));
        assert!(parse_query_paged(&with("1001")).is_err());
        assert_eq!(parse_query(&base, ReadLimits::Whole).unwrap().limit, None);
        assert_eq!(
            parse_query(&with("1001"), ReadLimits::Whole).unwrap().limit,
            Some(1001)
        );
        assert_eq!(
            parse_query_paged(&[]),
            Err("Missing required query parameter 'suite'".into())
        );
        assert_eq!(
            parse_query_paged(&[param("suite", "rust-tests")]),
            Err("Missing required query parameter 'environment'".into())
        );
        assert!(parse_query_paged(&[
            param("suite", "rust-tests"),
            param("environment", "fingerprint")
        ])
        .is_ok());
    }

    /// The parser's other tests hand it pre-split params; this one starts from
    /// the target string an agent writes, so a grammar that folds
    /// `&environment=` into the suite value fails here as "Missing environment".
    #[test]
    fn query_parses_from_the_raw_target_in_either_order() {
        for target in [
            "cairn://p/cairn/check-results/main?suite=rust-tests&environment=current",
            "cairn://p/cairn/check-results/main?environment=current&suite=rust-tests",
        ] {
            let split = cairn_common::query::split_target_query(target).unwrap();
            let query = parse_query_paged(&split.params).unwrap();
            assert_eq!(query.suite, "rust-tests", "{target}");
            assert_eq!(query.environment, "current", "{target}");
        }
    }

    #[test]
    fn query_rejects_unknown_and_duplicate_parameters() {
        assert!(parse_query_paged(&[
            param("suite", "rust"),
            param("environment", "fp"),
            param("fallback", "true")
        ])
        .unwrap_err()
        .contains("Unsupported"));
        assert!(parse_query_paged(&[
            param("suite", "rust"),
            param("suite", "api"),
            param("environment", "fp")
        ])
        .is_err());
    }

    #[test]
    fn miss_names_exact_coordinate_and_fresh_action() {
        let body = render_miss("cairn", "main", "abc123", "rust-tests", "env123");
        assert!(body.contains("Resolved commit: abc123"));
        assert!(body.contains("Environment fingerprint: env123"));
    }

    fn cached_observation() -> CheckResultObservationProjection {
        CheckResultObservationProjection {
            executor_protocol_version: None,
            disposition: "cached".into(),
            governing_revision: Some(cairn_config::project_source::ConfigRevision::InTreeCommit(
                "target-commit".into(),
            )),
            source_governing_revision: Some(
                cairn_config::project_source::ConfigRevision::InTreeCommit("source-commit".into()),
            ),
            defined_by_commit_sha: Some("target-commit".into()),
            source_defined_by_commit_sha: Some("source-commit".into()),
            evaluated_tree_hash: "target-tree".into(),
            evaluated_input_hash: "target-input".into(),
            evaluated_at: 1_754_246_321_000,
            observation_id: "obs-1".into(),
            project_id: "project-1".into(),
            source_commit_sha: "source-commit".into(),
            source_tree_hash: "source-tree".into(),
            check_name: "rust-tests".into(),
            source_input_hash: "source-input".into(),
            environment_fingerprint: "env-1".into(),
            exit_code: 1,
            verdict: "failed".into(),
            failure_kind: None,
            complete: true,
            reusable: false,
            non_reusable_reason: Some("red verdict".into()),
            parser_version: 2,
            result_schema_version: 1,
            ran_at: 1_754_246_320_000,
            duration_ms: 50,
            job_id: Some("job-1".into()),
            run_id: Some("run-1".into()),
            cadence: "review".into(),
            executor_id: Some("executor-1".into()),
            executor_device_id: Some("device-1".into()),
            executor_connection_generation: Some(3),
            executor_cell_id: Some("cell-1".into()),
            executor_lease_epoch: Some(4),
            executor_started_at_unix_ms: Some(90),
            executor_finished_at_unix_ms: Some(100),
            runner_build_id: Some("runner-1".into()),
            toolchain_fingerprint: Some("tools-1".into()),
            verdict_platform: Some("linux".into()),
            verdict_arch: Some("x86_64".into()),
            output_tail: "failed".into(),
            tests: vec![
                cairn_core::internal::execution::cache::CheckTestResultRow {
                    test_id: "crate::passes".into(),
                    status: "passed".into(),
                    duration_ms: Some(10),
                    attempt_count: Some(1),
                    failure_excerpt: None,
                    skip_reason: None,
                    declaration_source: None,
                    flaky: false,
                    started_offset_ms: Some(1_500),
                    duration_approximate: false,
                },
                cairn_core::internal::execution::cache::CheckTestResultRow {
                    test_id: "crate::fails".into(),
                    status: "failed".into(),
                    duration_ms: Some(20),
                    attempt_count: Some(2),
                    failure_excerpt: Some("assertion failed".into()),
                    skip_reason: None,
                    declaration_source: None,
                    flaky: true,
                    started_offset_ms: None,
                    duration_approximate: false,
                },
            ],
            selection: Some("full".into()),
            deferred_count: 0,
            phases: None,
            execution_warmth: None,
            cell_origin: None,
            build_jobs: None,
            nested_sandbox_lane: None,
            persisted_counts: cairn_core::internal::execution::cache::ObservationTestCounts {
                passed: 2,
                failed: 1,
                ..Default::default()
            },
            verdict_result: None,
            number: Some(7),
            plan_audit_state: None,
            plan_audit_note: None,
            audit_findings: Vec::new(),
            audit_reported: 0,
            test_total: 3,
            test_offset: 0,
        }
    }

    #[test]
    fn the_page_shows_the_plan_audit_the_headline_cites() {
        let mut observation = cached_observation();
        observation.plan_audit_state = Some("evaluated".into());
        observation.audit_reported = 264;
        observation.audit_findings = vec![
            cairn_core::internal::execution::cache::CheckAuditFindingRow {
                finding_id: "os/a.rs|wide-scan|events|6d4e2243e5f87ddd".into(),
                status: "failed".into(),
                rule: "wide-scan".into(),
                table_name: "events".into(),
                file: "os/a.rs".into(),
                statement: "6d4e2243e5f87ddd".into(),
                issue: None,
                known_shape: None,
                excerpt: Some(
                    "  1 OpenRead 0 38 0 table=events\n  2 Rewind 0 6 0 Rewind table events".into(),
                ),
            },
            cairn_core::internal::execution::cache::CheckAuditFindingRow {
                finding_id: "os/b.rs|wide-scan|agent_waits|0d49e84f6fbf10d8".into(),
                status: "allowlisted".into(),
                rule: "wide-scan".into(),
                table_name: "agent_waits".into(),
                file: "os/b.rs".into(),
                statement: "0d49e84f6fbf10d8".into(),
                issue: Some("cairn://p/cairn/6126".into()),
                known_shape: None,
                excerpt: None,
            },
        ];
        let page = counts_page(&observation);
        for line in [
            "- [failed] wide-scan on events · os/a.rs · statement 6d4e2243e5f87ddd · no issue",
            "      2 Rewind 0 6 0 Rewind table events",
            "- [allowlisted] wide-scan on agent_waits · os/b.rs · statement 0d49e84f6fbf10d8 · cairn://p/cairn/6126",
        ] {
            assert!(page.contains(line), "missing {line:?} in {page}");
        }
    }

    fn counts_page(observation: &CheckResultObservationProjection) -> String {
        let query = parse_query_paged(&[
            param("suite", "rust-tests"),
            param("environment", "env-1"),
            param("status", "failed"),
            param("name", "crate"),
            param("limit", "2"),
        ])
        .unwrap();
        render_observation(
            "cairn",
            "main",
            "target-commit",
            &query,
            observation,
            None,
            None,
        )
    }

    fn compact(
        value: serde_json::Value,
    ) -> cairn_core::internal::execution::check_parsers::ParsedCheckResult {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn stored_rows_short_of_the_accounting_revoke_the_shown_authority() {
        let mut observation = cached_observation();
        observation.reusable = true;
        observation.verdict_result = Some(compact(serde_json::json!({
            "parser": "vitest", "complete": true, "selection": "full",
            "passed": 3, "failed": 1, "skipped": 0, "failures": [],
            "ingestion": {"received": 4, "kept": 4},
            "accounting": {
                "version": 1,
                "inventory": {"state": "listed", "unit": "file", "count": 2, "unreported": 0, "unreportedIds": []},
                "passes": [{
                    "pass": "vitest", "processes": 1, "started": null,
                    "enumerated": {"passed": 3, "failed": 1, "skipped": 0, "deferred": 0},
                    "runner": {"source": "vitest-report", "total": 4, "passed": 3, "failed": 1, "skipped": 0, "timedOut": 0},
                    "runnerReconciled": true
                }],
                "final": {"passed": 3, "failed": 1, "skipped": 0, "deferred": 0, "rows": 4, "duplicateIds": 0}
            }
        })));
        // The fixture stores 2 passed + 1 failed: one row short of the 4 kept.
        let page = counts_page(&observation);
        assert!(page.contains("- Class: lost evidence"), "{page}");
        assert!(
            page.contains("- Runner-reported (vitest-report, pass `vitest`): 4 total"),
            "{page}"
        );
        assert!(page.contains("- Complete: false"), "{page}");
        assert!(page.contains("- Reusable: false"), "{page}");
        assert!(page.contains(
            "Recorded authority (overridden by count mismatch): complete=true, reusable=true"
        ));
        assert!(
            page.contains("- Expected inventory: listed: 2 files, 0 unreported"),
            "{page}"
        );
        // A cached alias says whose execution these populations are.
        assert!(
            page.contains("- Execution: reused from the execution at source-commi (cairn://p/cairn/check-observations/7) (not counted as a fresh execution)"),
            "{page}"
        );

        observation.persisted_counts.passed = 3;
        let page = counts_page(&observation);
        assert!(page.contains("- Class: accounted"), "{page}");
        assert!(
            page.contains("- Count reconciliation: matched link by link"),
            "{page}"
        );
        assert!(page.contains("- Reusable: true"), "{page}");
    }

    #[test]
    fn observation_renders_provenance_authority_and_every_test_name() {
        let observation = cached_observation();
        let query = parse_query_paged(&[
            param("suite", "rust-tests"),
            param("environment", "env-1"),
            param("limit", "2"),
        ])
        .unwrap();
        let body = render_observation(
            "cairn",
            "main",
            "target-commit",
            &query,
            &observation,
            None,
            None,
        );
        for expected in [
            "Citation: [rust-tests@target-commi](cairn://p/cairn/check-results/target-commit?suite=rust-tests&environment=env-1)",
            "Resolved commit: target-commit",
            "Defined by commit: target-commit",
            "Source commit: source-commit",
            "Source defined by commit: source-commit",
            "Non-authoritative reason: red verdict",
            "- [passed] crate::passes (10 ms, started 2 s into the lane)",
            "- [failed] crate::fails (20 ms); flaky",
        ] {
            assert!(body.contains(expected), "missing {expected:?} from {body}");
        }
        assert!(!body.contains("obs-1"), "internal UUID/key leaked: {body}");
        let mut workspace = observation;
        workspace.governing_revision = Some(
            cairn_config::project_source::ConfigRevision::WorkspaceCommit {
                project_id: "p".into(),
                sha: "target-store".into(),
            },
        );
        workspace.source_governing_revision = Some(
            cairn_config::project_source::ConfigRevision::WorkspaceCommit {
                project_id: "p".into(),
                sha: "source-store".into(),
            },
        );
        let render = |observation: &CheckResultObservationProjection| {
            render_observation(
                "cairn",
                "main",
                "target-commit",
                &query,
                observation,
                None,
                None,
            )
        };
        let page = render(&workspace);
        assert!(
            page.contains("- Governing configuration: Workspace project `p` store `target-store`")
        );
        assert!(page.contains(
            "- Source governing configuration: Workspace project `p` store `source-store`"
        ));
        workspace.source_governing_revision = None;
        assert!(render(&workspace).contains("- Source governing configuration: unknown"));
    }

    /// The runtime the row was produced under is named right under its
    /// platform, so a Bun 1.3.14 red and a Bun 1.4.4 green read as the two
    /// different verdicts they are.
    #[test]
    fn observation_names_its_runtime_beside_its_platform() {
        let mut observation = cached_observation();
        observation.toolchain_fingerprint = Some(
            "rustc=rustc 1.97.1 (8bab26f4f 2026-07-14)\nhost: x86_64-unknown-linux-gnu;bun=1.3.14"
                .into(),
        );
        let query =
            parse_query_paged(&[param("suite", "rust-tests"), param("environment", "env-1")])
                .unwrap();
        let render = |observation: &CheckResultObservationProjection| {
            render_observation(
                "cairn",
                "main",
                "target-commit",
                &query,
                observation,
                None,
                Some("bginf-sp1 (linux/x86_64)"),
            )
        };
        let body = render(&observation);
        assert!(
            body.contains(
                "- Verdict platform: linux/x86_64 · ran on bginf-sp1 (linux/x86_64)\n\
                 - Runtime: rustc 1.97.1 (8bab26f4f 2026-07-14), bun 1.3.14\n"
            ),
            "{body}"
        );
        observation.toolchain_fingerprint = Some(
            "rustc=rustc 1.97.1 (8bab26f4f 2026-07-14)\nhost: x86_64-unknown-linux-gnu;bun=1.4.4;node=18.19.1"
                .into(),
        );
        assert!(
            render(&observation).contains(
                "- Runtime: rustc 1.97.1 (8bab26f4f 2026-07-14), bun 1.4.4, node 18.19.1\n"
            ),
            "a run that measured node names it"
        );
    }

    #[test]
    fn observation_renders_where_its_minutes_went() {
        let mut observation = cached_observation();
        let query =
            parse_query_paged(&[param("suite", "rust-tests"), param("environment", "env-1")])
                .unwrap();
        let render = |observation: &CheckResultObservationProjection| {
            render_observation(
                "cairn",
                "main",
                "target-commit",
                &query,
                observation,
                None,
                None,
            )
        };
        observation.nested_sandbox_lane = Some(
            "unavailable (under the operator credential floor abababababab; launcher unconfined): refused (exit Some(71))"
                .into(),
        );
        let body = render(&observation);
        assert!(
            body.contains(
                "- Nested Seatbelt (check lane): unavailable (under the operator credential floor abababababab; launcher unconfined): refused (exit Some(71)). Tests that need it were recorded skipped as nested-sandbox-exec, never passed;"
            ),
            "{body}"
        );
        observation.nested_sandbox_lane =
            Some("available (under no credential floor; launcher unconfined): ok".into());
        let body = render(&observation);
        assert!(
            body.contains(
                "- Nested Seatbelt (check lane): available (under no credential floor; launcher unconfined): ok\n"
            ),
            "{body}"
        );
    }

    /// A script that exits before reporting a test leaves its reason only in the
    /// retained output, so the observation shows it.
    #[test]
    fn observation_renders_its_retained_output() {
        let mut observation = cached_observation();
        observation.tests.clear();
        observation.output_tail =
            "stderr:\n```\nExecutor protocol check could not evaluate\n".into();
        observation.verdict_result = Some(compact(serde_json::json!({
            "parser": "nextest", "complete": true, "passed": 2, "failed": 1,
            "skipped": 0, "failures": [],
            "report": "Check result transfer: 1 excerpts truncated; 102400 bytes dropped; result bound 4194304 bytes"
        })));
        let query =
            parse_query_paged(&[param("suite", "rust-tests"), param("environment", "env-1")])
                .unwrap();
        let body = render_observation(
            "cairn",
            "main",
            "target-commit",
            &query,
            &observation,
            None,
            None,
        );
        assert!(body.contains("Executor protocol check could not evaluate"));
        assert!(
            body.contains("- Check result transfer: 1 excerpts truncated; 102400 bytes dropped")
        );
        assert!(
            body.contains("````text"),
            "fence must outrun the output's own: {body}"
        );
    }
}
