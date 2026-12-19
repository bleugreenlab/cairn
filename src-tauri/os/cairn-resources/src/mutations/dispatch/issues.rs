//! Issue and comment resource mutation dispatch, relocated from dispatch.rs.

use super::super::{
    build_failure, payload_non_empty_str, payload_str, payload_trimmed_non_empty_str, payload_value,
};
use super::append_payload;
use cairn_common::adjustment::{self, Adjustment};
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::issues::mutations as issues;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_core::issues::comments;
use cairn_core::issues::criteria::{self, payload::ParsedSuccess};
use cairn_core::issues::filing_receipt;
use cairn_core_base::text_edits::text_replacement::TextReplacement;
use cairn_uri::CairnResource;

/// The `success` key (or a spelling with only its meaning) of an issue
/// create or patch, parsed; `None` when the payload names none.
fn parse_success(
    index: usize,
    item: &ChangeItem,
    payload: &serde_json::Value,
) -> ResourceMutationResult<Option<ParsedSuccess>> {
    let Some(map) = payload.as_object() else {
        return Ok(None);
    };
    cairn_core::issues::criteria::payload::take_success(map)
        .map_err(|error| build_failure(index, item, error))
}

fn prose_section(
    success: Option<&ParsedSuccess>,
    project: &str,
    adjustments: &mut Vec<Adjustment>,
) -> Option<String> {
    let prose = &success?.prose;
    if prose.is_empty() {
        return None;
    }
    adjustments.push(Adjustment::new(
        "payload.success",
        "prose",
        format!(
            "kept in the description under `## Success criteria`; metric names: cairn://p/{}/metrics",
            cairn_uri::canonical_project(project)
        ),
        "Cairn does not judge prose; use `success:[{metric, comparison, threshold, within}]` for a judged criterion",
    ));
    Some(format!("## Success criteria\n\n{}", prose.join("\n\n")))
}

fn with_criteria_adjustments(summary: String, adjusted: &[String]) -> String {
    if adjusted.is_empty() {
        return summary;
    }
    format!("{summary}\nAdjusted: {}", adjusted.join("; "))
}

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
    applied_data: &mut Option<serde_json::Value>,
) -> ResourceMutationResult<Option<String>> {
    let summary = match (resource, item.mode) {
        (CairnResource::ProjectIssues { project }, ChangeMode::Append) => {
            let payload = append_payload(index, item)?;
            let endorse = parse_endorse(index, item, payload)?;
            let title = payload_trimmed_non_empty_str(payload, "title", &[]).ok_or_else(|| {
                build_failure(
                    index,
                    item,
                    "payload.title is required and must be a non-empty string",
                )
            })?;
            if let Some(description) = payload.get("description") {
                if !description.is_string() {
                    return Err(build_failure(
                        index,
                        item,
                        "payload.description must be a string",
                    ));
                }
            }
            // The same shape gate the patch path takes, so "what may parent an
            // issue" reads identically whether the issue is being created under
            // a parent or adopted by one later.
            let parent = if let Some(parent) = payload.get("parent") {
                let Some(parent) = parent
                    .as_str()
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                else {
                    return Err(build_failure(
                        index,
                        item,
                        "payload.parent must be a non-empty string",
                    ));
                };
                Some(
                    issues::canonicalize_parent_uri(parent)
                        .map_err(|e| build_failure(index, item, e))?,
                )
            } else {
                None
            };
            let mut adjustments = Vec::new();
            let mut execution =
                parse_create_execution_spec(index, item, payload, &mut adjustments)?;
            let labels = parse_string_array_field(index, item, payload, "labels", &[])?;
            let bucket_items = parse_bucket_attachments(payload, false)
                .map_err(|error| build_failure(index, item, error))?;
            let success = parse_success(index, item, payload)?;
            if let Some(success) = success.as_ref().filter(|success| !success.value.is_empty()) {
                criteria::check_metric_names(orch, project, &success.value)
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
                criteria::precheck_create(orch, project, &success.value)
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
            }
            if let Some(spec) = execution.as_mut() {
                adjustments.extend(
                    cairn_core::internal::execution::gates::authoring::adjust_report_resolutions(
                        orch,
                        &mut spec.after,
                        "payload.execution.after",
                    )
                    .await,
                );
                spec.principal =
                    cairn_core::internal::execution::gates::cancellation::filing_actor(
                        orch, request,
                    )
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
                spec.creator = cairn_core::internal::execution::recipe_resolution::ResolutionCreator::of_request(
                    orch, request,
                )
                .await;
                // The `adopt` request is filed for the run filing the issue.
                if let Some(contribution) = spec.contribution.as_mut() {
                    contribution.filer = request.clone();
                }
            }
            let section = prose_section(success.as_ref(), project, &mut adjustments);
            let description = payload_str(payload, "description", &[]);
            let extended = section.as_deref().and_then(|section| {
                issues::append_description_section(description.unwrap_or_default(), section)
            });
            let description = extended.as_deref().or(description);
            let summary = if dry_run {
                match &execution {
                    Some(spec) => {
                        let resolution = issues::preview_create_recipe(
                            orch,
                            project,
                            title,
                            description,
                            labels.as_deref(),
                            parent.as_deref(),
                            spec,
                        )
                        .await
                        .map_err(|error| build_failure(index, item, error))?;
                        // A preview may read the PR on GitHub, and writes
                        // nothing: no row, no execution, no request.
                        let adopts = match &spec.contribution {
                            Some(contribution) => {
                                let checked = cairn_core::upstream_contributions::filing::check(
                                    orch,
                                    project,
                                    None,
                                    &contribution.named,
                                    spec.branch_target,
                                    spec.continuity.as_ref(),
                                )
                                .await
                                .map_err(|error| build_failure(index, item, error))?;
                                cairn_core::upstream_contributions::filing::check_recipe(
                                    orch,
                                    &checked.project_id,
                                    &resolution.recipe,
                                )
                                .await
                                .map_err(|error| build_failure(index, item, error))?;
                                format!("\n{}", checked.would_adopt())
                            }
                            None => String::new(),
                        };
                        // A preview reads the store, and writes nothing.
                        let ports = match &spec.cut {
                            Some(named) => {
                                let resolved = cairn_core::upstream_contributions::cut::resolve(
                                    orch,
                                    project,
                                    named,
                                    spec.branch_target,
                                    spec.continuity.as_ref(),
                                    spec.contribution.is_some(),
                                )
                                .await
                                .map_err(|error| build_failure(index, item, error))?;
                                cairn_core::upstream_contributions::cut::check_recipe(
                                    orch,
                                    &resolved.project_id,
                                    &resolution.recipe,
                                )
                                .await
                                .map_err(|error| build_failure(index, item, error))?;
                                // The launch the create would make, overrides
                                // and branch target applied.
                                cairn_core::internal::execution::filing::check_create_launch(
                                    orch,
                                    &resolved.project_id,
                                    &resolution.recipe,
                                    spec.launch_customization(),
                                    spec.branch_target,
                                    spec.continuity.clone(),
                                    Some(cairn_core::upstream_contributions::UpstreamKind::Cut),
                                )
                                .await
                                .map_err(|error| build_failure(index, item, error))?;
                                format!("\nWould start it {}", resolved.porting())
                            }
                            None => String::new(),
                        };
                        format!(
                            "Would create issue in project {project}: {title} and start an \
                             execution\n{}{adopts}{ports}",
                            resolution.line()
                        )
                    }
                    None => format!("Would create issue in project {project}: {title}"),
                }
            } else {
                let agent = cairn_core_base::run_context::authenticated_agent(&orch.db, request)
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
                let (author, appearance) = agent
                    .appearance(orch.services.clock.now())
                    .map_err(|error| build_failure(index, item, error))?;
                let authorship =
                    cairn_core_base::issues::authorship::IssueAuthorship::new(author, appearance)
                        .map_err(|error| build_failure(index, item, error.to_string()))?;
                let description = match description {
                    Some(description) => Some(
                        cairn_core::internal::durable_content::normalize_text(
                            orch,
                            request,
                            project,
                            description,
                        )
                        .await
                        .map_err(|error| build_failure(index, item, error))?,
                    ),
                    None => None,
                };
                let buckets = match bucket_items {
                    Some(items) if !items.is_empty() => {
                        if request.is_desktop_operator() {
                            return Err(build_failure(
                                index,
                                item,
                                "Refused: delegating a bucket is a thread's act; the operator grants access from a card. Nothing was filed.",
                            ));
                        }
                        Some(cairn_core::issues::mutations::BucketAttachments {
                            granter: agent.clone(),
                            items: items
                                .into_iter()
                                .filter_map(|(uri, mode)| mode.map(|mode| (uri, mode)))
                                .collect(),
                        })
                    }
                    _ => None,
                };
                let outcome = cairn_core::issues::mutations::create_issue_in_project_with(
                    orch,
                    project,
                    title.to_string(),
                    description,
                    labels,
                    execution,
                    parent,
                    // The calling run identifies the node filing this child, so
                    // a child issue records the node that spawned it
                    // (`docs/wakes.md`, "Child attention follows the spawning
                    // node"). Without this the child has no owner to route its
                    // questions, reviews, and messages back to.
                    request.run_id.clone(),
                    authorship,
                    buckets,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                let mut data = serde_json::json!({
                    "projectKey": outcome.project_key,
                    "number": outcome.number,
                    "uri": outcome.uri,
                });
                if !outcome.attached.is_empty() {
                    data["buckets"] = outcome
                        .attached
                        .iter()
                        .map(|attached| {
                            serde_json::json!({
                                "uri": attached.address,
                                "mode": attached.mode.short(),
                                "grants": attached.grant_ids,
                            })
                        })
                        .collect();
                }
                if let Some(execution) = &outcome.execution {
                    data["execution"] = execution.clone();
                }
                let receipt =
                    filing_receipt::look_up(orch, &outcome.project_key, &outcome.issue_id, &[])
                        .await;
                data["receipt"] = receipt.data();
                *applied_data = Some(data);
                let mut summary = outcome.summary;
                if let Some(fragment) = receipt.fragment() {
                    summary.push('\n');
                    summary.push_str(&fragment);
                }
                if endorse.is_some() {
                    let result =
                        match endorsement_issue(orch, &outcome.project_key, outcome.number).await {
                            Ok(issue) => cairn_core::issues::endorsement::set(
                                orch, request, &issue, endorse, None,
                            )
                            .await
                            .map_err(|error| error.to_string()),
                            Err(error) => Err(error),
                        };
                    if let Err(refusal) = result {
                        summary.push_str(&format!("\nnot endorsed: {refusal}"));
                    }
                }
                summary
            };
            // Checked before the create, so what is left to fail here is the
            // database; the issue stands either way and the reply says so.
            let summary = match success.filter(|success| !success.value.is_empty()) {
                None => summary,
                Some(success) => {
                    let number = applied_data
                        .as_ref()
                        .and_then(|data| data.get("number"))
                        .and_then(serde_json::Value::as_i64)
                        .map(|number| number as i32);
                    let lines = match number {
                        _ if dry_run => success
                            .value
                            .iter()
                            .map(|edit| format!("Would file a criterion on {}", edit.metric()))
                            .collect::<Vec<_>>()
                            .join("\n"),
                        Some(number) => cairn_core::issues::criteria::apply(
                            orch,
                            request,
                            project,
                            number,
                            success.value,
                            false,
                        )
                        .await
                        .map(|lines| lines.join("\n"))
                        .unwrap_or_else(|error| format!("success criteria not filed: {error}")),
                        None => "success criteria not filed: the new issue's number is unknown"
                            .to_string(),
                    };
                    with_criteria_adjustments(format!("{summary}\n{lines}"), &success.adjusted)
                }
            };
            adjustment::with_summary(summary, &adjustments)
        }
        (
            CairnResource::IssueComment {
                project,
                number,
                comment_seq,
            },
            ChangeMode::Patch,
        ) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| build_failure(index, item, "mode=patch requires payload"))?;
            let content = payload_non_empty_str(payload, "content", &[])
                .ok_or_else(|| build_failure(index, item, "payload.content is required"))?;
            if dry_run {
                format!("Would edit comment {comment_seq} on issue {project}/{number}")
            } else {
                // Route to the owning project's database (CAIRN-2132); a local
                // project resolves to the private DB, a shared one to its replica.
                let db = orch.db.for_project(project).await;
                let comment_id =
                    resolve_issue_comment_id(&db, index, item, project, *number, *comment_seq)
                        .await?;
                cairn_core_base::issues::comments::update(&db, &comment_id, content)
                    .await
                    .map_err(|error| build_failure(index, item, error.to_string()))?;
                format!("Edited comment {comment_seq} on issue {project}/{number}")
            }
        }
        (
            CairnResource::IssueComment {
                project,
                number,
                comment_seq,
            },
            ChangeMode::Delete,
        ) => {
            if dry_run {
                format!("Would delete comment {comment_seq} on issue {project}/{number}")
            } else {
                let db = orch.db.for_project(project).await;
                let comment_id =
                    resolve_issue_comment_id(&db, index, item, project, *number, *comment_seq)
                        .await?;
                cairn_core_base::issues::comments::delete(&db, &comment_id)
                    .await
                    .map_err(|error| build_failure(index, item, error.to_string()))?;
                format!("Deleted comment {comment_seq} on issue {project}/{number}")
            }
        }
        (CairnResource::Issue { project, number }, ChangeMode::Patch) => 'patch: {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| build_failure(index, item, "mode=patch requires payload"))?;
            if let Some(fixed_by) =
                parse_string_array_field(index, item, payload, "fixedBy", &["fixed_by"])?
            {
                if payload.as_object().is_some_and(|object| object.len() > 1) {
                    return Err(build_failure(
                        index,
                        item,
                        "fixedBy links fixes to a main incident and is sent alone; send the other keys as their own change. Nothing was applied.",
                    ));
                }
                break 'patch if dry_run {
                    format!(
                        "Would link {project}/{number}'s fixes to [{}]",
                        fixed_by.join(", ")
                    )
                } else {
                    cairn_core::issues::incident_fix::set(
                        orch, request, project, *number, &fixed_by,
                    )
                    .await
                    .map_err(|error| build_failure(index, item, error))?
                };
            }
            if let Some(title) = payload.get("title") {
                if !title.is_string() {
                    return Err(build_failure(index, item, "payload.title must be a string"));
                }
            }
            if let Some(description) = payload.get("description") {
                if !description.is_string() {
                    return Err(build_failure(
                        index,
                        item,
                        "payload.description must be a string",
                    ));
                }
            }
            let labels = parse_string_array_field(index, item, payload, "labels", &[])?;
            let bucket_items = parse_bucket_attachments(payload, true)
                .map_err(|error| build_failure(index, item, error))?;
            let endorse = parse_endorse(index, item, payload)?;
            let reason = match payload.get("reason") {
                None => None,
                Some(value) => Some(value.as_str().ok_or_else(|| {
                    build_failure(index, item, "payload.reason must be a string")
                })?),
            };
            let mut text_edit = parse_issue_text_edit(index, item, payload)?;
            let success = parse_success(index, item, payload)?;
            let mut adjustments = Vec::new();
            let section = prose_section(success.as_ref(), project, &mut adjustments);
            let success = success.filter(|success| !success.value.is_empty());
            if let Some(success) = &success {
                criteria::check_metric_names(orch, project, &success.value)
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
            }
            // `status` is the resolution the UI's IssueMenu sets. Only the two
            // settable resolutions are accepted here: `backlog` is a derived
            // state, not a value a user sets, so it is rejected like any other.
            let status = match payload.get("status") {
                None | Some(serde_json::Value::Null) => None,
                Some(value) => {
                    let status = value.as_str().ok_or_else(|| {
                        build_failure(index, item, "payload.status must be a string")
                    })?;
                    if !matches!(status, "merged" | "closed" | "done") {
                        return Err(build_failure(
                            index,
                            item,
                            format!(
                                "Invalid status '{status}'. Allowed values: merged, closed, done"
                            ),
                        ));
                    }
                    Some(status.to_string())
                }
            };
            let duplicate_of = parse_duplicate_of(index, item, payload, project, &mut adjustments)?;
            // `duplicate_of` closes the issue: sent alone it can mean nothing
            // else, and beside any other resolution it contradicts itself.
            let status = match (status, duplicate_of) {
                (None, Some(_)) => {
                    adjustments.push(cairn_common::adjustment::Adjustment::new(
                        "payload",
                        "duplicate_of without status",
                        "status: \"closed\"",
                        "duplicate_of closes the issue as a duplicate",
                    ));
                    Some("closed".to_string())
                }
                (Some(status), Some(_)) if status != "closed" => {
                    return Err(build_failure(
                        index,
                        item,
                        format!(
                            "duplicate_of closes the issue as a duplicate, so it goes with status \"closed\" (or no status), not \"{status}\"; nothing was changed"
                        ),
                    ));
                }
                (status, _) => status,
            };
            // Re-parenting: absent leaves the parent untouched, null/empty
            // orphans the issue, a string adopts it under that canonical issue
            // or thread URI. Only the URI's shape is decided here; which edge it
            // names, plus existence, same-project, and cycle checks, happen in
            // the txn through the same resolver the create path uses.
            let parent = match payload.get("parent") {
                None => None,
                Some(serde_json::Value::Null) => Some(None),
                Some(value) => {
                    let raw = value.as_str().ok_or_else(|| {
                        build_failure(
                            index,
                            item,
                            "payload.parent must be an issue or thread URI string, or null",
                        )
                    })?;
                    if raw.trim().is_empty() {
                        Some(None)
                    } else {
                        let canonical = issues::canonicalize_parent_uri(raw)
                            .map_err(|e| build_failure(index, item, e))?;
                        Some(Some(canonical))
                    }
                }
            };
            // `done` on an issue whose report still waits on its gate confirms
            // that report first, as the caller, so the resolution records it;
            // a caller who may not confirm is refused with who may.
            let confirmed_report = match status.as_deref() {
                Some("done") => confirm_report_for_done(orch, request, project, *number, dry_run)
                    .await
                    .map_err(|error| build_failure(index, item, error))?,
                _ => None,
            }
            .map(|report| {
                format!(
                    "{} {} ({}); the confirmation resolves the issue done.",
                    if dry_run {
                        "Would confirm report"
                    } else {
                        "Confirmed report"
                    },
                    report.title,
                    report.artifact_uri
                )
            });
            if dry_run {
                let mut details = Vec::new();
                if let Some(edit) = &text_edit {
                    let edited = issues::check_issue_text_edit(orch, project, *number, edit)
                        .await
                        .map_err(|error| build_failure(index, item, error))?;
                    for (field, _) in &edited.edits {
                        details.push(format!("{} edited in place", field.key()));
                    }
                    adjustments.extend(edited.adjustment);
                }
                if let Some(status) = status.as_deref() {
                    details.push(format!("status={status}"));
                }
                if let Some(owner) = duplicate_of {
                    details.push(format!("duplicate_of={project}/{owner}"));
                }
                match &parent {
                    None => {}
                    Some(None) => details.push("parent=cleared".to_string()),
                    Some(Some(uri)) => details.push(format!("parent={uri}")),
                }
                if let Some(items) = &bucket_items {
                    details.push(format!("{} bucket attachment(s)", items.len()));
                }
                let mut summary = if details.is_empty() {
                    format!("Would patch issue {project}/{number}")
                } else {
                    format!(
                        "Would patch issue {project}/{number} ({})",
                        details.join(", ")
                    )
                };
                if let Some(line) = &confirmed_report {
                    summary = format!("{line}\n{summary}");
                }
                if let Some(success) = success {
                    let lines = cairn_core::issues::criteria::apply(
                        orch,
                        request,
                        project,
                        *number,
                        success.value,
                        true,
                    )
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
                    summary = with_criteria_adjustments(
                        format!("{summary}\n{}", lines.join("\n")),
                        &success.adjusted,
                    );
                }
                adjustment::with_summary(summary, &adjustments)
            } else {
                // Criteria first: a patch that also resolves the issue freezes
                // what it just filed, never the other way round.
                let criteria = match success {
                    Some(success) => {
                        let lines = cairn_core::issues::criteria::apply(
                            orch,
                            request,
                            project,
                            *number,
                            success.value,
                            false,
                        )
                        .await
                        .map_err(|error| build_failure(index, item, error))?;
                        Some(with_criteria_adjustments(
                            lines.join("\n"),
                            &success.adjusted,
                        ))
                    }
                    None => None,
                };
                let title = payload_str(payload, "title", &[]).map(ToOwned::to_owned);
                let description = match payload_str(payload, "description", &[]) {
                    Some(description) => Some(
                        cairn_core::internal::durable_content::normalize_text(
                            orch,
                            request,
                            project,
                            description,
                        )
                        .await
                        .map_err(|error| build_failure(index, item, error))?,
                    ),
                    None => None,
                };
                // Inserted description text is normalized as a whole description
                // is, so the stored result matches what a full resend would store.
                // An edit naming no field is normalized too: it lands in the
                // description unless only the title contains old_string.
                if let Some(edit) = text_edit
                    .as_mut()
                    .filter(|edit| edit.field != Some(issues::IssueTextField::Title))
                {
                    edit.new = cairn_core::internal::durable_content::normalize_text(
                        orch, request, project, &edit.new,
                    )
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
                }
                let description_section = match section {
                    Some(section) => Some(
                        cairn_core::internal::durable_content::normalize_text(
                            orch, request, project, &section,
                        )
                        .await
                        .map_err(|error| build_failure(index, item, error))?,
                    ),
                    None => None,
                };
                let has_fields = title.is_some()
                    || description_section.is_some()
                    || description.is_some()
                    || labels.is_some()
                    || status.is_some()
                    || parent.is_some()
                    || text_edit.is_some();
                let mut reply = if has_fields
                    || (endorse.is_none()
                        && reason.is_none()
                        && criteria.is_none()
                        && bucket_items.is_none())
                {
                    issues::update_issue_by_project_number(
                        orch,
                        request,
                        project,
                        *number,
                        issues::IssuePatchFields {
                            title,
                            description,
                            description_section,
                            labels,
                            status,
                            duplicate_of,
                            parent,
                            text_edit,
                        },
                    )
                    .await
                    .map_err(|error| build_failure(index, item, error))?
                } else {
                    String::new()
                };
                if endorse.is_some() || reason.is_some() {
                    let endorsement = async {
                        let issue = endorsement_issue(orch, project, *number).await?;
                        cairn_core::issues::endorsement::set(orch, request, &issue, endorse, reason)
                            .await
                            .map_err(|error| error.to_string())
                    }
                    .await;
                    let line = match endorsement {
                        Ok(line) => line,
                        Err(error) if has_fields => format!("not endorsed: {error}"),
                        Err(error) => return Err(build_failure(index, item, error)),
                    };
                    if !reply.is_empty() {
                        reply.push('\n');
                    }
                    reply.push_str(&line);
                }
                if let Some(criteria) = criteria {
                    if !reply.is_empty() {
                        reply.push('\n');
                    }
                    reply.push_str(&criteria);
                }
                // WHY: after any re-parent above, so a delegation reads the new edge and the
                // old thread's grants have already lapsed.
                if let Some(items) = bucket_items.filter(|items| !items.is_empty()) {
                    if request.is_desktop_operator() {
                        return Err(build_failure(
                            index,
                            item,
                            "Refused: attaching a bucket is a thread's act; the operator grants access from a card.",
                        ));
                    }
                    let agent =
                        cairn_core_base::run_context::authenticated_agent(&orch.db, request)
                            .await
                            .map_err(|error| build_failure(index, item, error))?;
                    let lines = cairn_platform::stack::off_frame(|| {
                        cairn_core::issues::mutations::apply_bucket_attachments(
                            orch, project, *number, &agent, &items,
                        )
                    })
                    .await
                    .map_err(|error| {
                        let prior = if reply.is_empty() {
                            String::new()
                        } else {
                            format!(" (the rest of the patch applied: {reply})")
                        };
                        build_failure(index, item, format!("{error}{prior}"))
                    })?;
                    if !reply.is_empty() {
                        reply.push('\n');
                    }
                    reply.push_str(&lines);
                }
                // `confirm` is a retired key the dispatcher still accepts; the
                // reply says it was ignored rather than drop it without a word.
                if payload.get("confirm").is_some() {
                    reply.push_str(
                        "\n`confirm` is no longer needed: a resolution stops live work on the first call. It was ignored.",
                    );
                }
                let summary = match confirmed_report {
                    Some(line) => format!("{line}\n{reply}"),
                    None => reply,
                };
                adjustment::with_summary(summary, &adjustments)
            }
        }
        (CairnResource::Issue { project, number }, ChangeMode::Delete) => {
            // Resolve against the owning DB (CAIRN-2181): a team project's issue
            // row lives in its team replica, so the lookup must route there or a
            // team-project delete would falsely report "not found".
            let owning_db = orch.db.for_project(project).await;
            let issue_id = cairn_core::issues::relations::issue_id_for_project_number(
                &owning_db, project, *number,
            )
            .await
            .map_err(|error| build_failure(index, item, error.to_string()))?
            .ok_or_else(|| {
                build_failure(index, item, format!("Issue {project}/{number} not found"))
            })?;
            if dry_run {
                format!("Would delete issue {project}/{number}")
            } else {
                cairn_core::issues::delete::delete_issue(orch, &issue_id)
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
                format!("Deleted issue {project}/{number}")
            }
        }
        (CairnResource::Issue { project, number }, ChangeMode::Append) => {
            let payload = append_payload(index, item)?;
            let content = payload_non_empty_str(payload, "content", &[])
                .ok_or_else(|| build_failure(index, item, "payload.content is required"))?;
            if dry_run {
                format!(
                    "Would append {} chars as a comment to issue {project}/{number}",
                    content.len()
                )
            } else {
                comments::append_issue_comment(orch, request, project, *number, content)
                    .await
                    .map_err(|error| build_failure(index, item, error))?
            }
        }
        _ => return Ok(None),
    };
    Ok(Some(summary))
}

const COMMENTS_APPEND: &str =
    "a new comment is an append to the issue itself; /comments holds the stored ones";

/// An append to an issue's `/comments` asks for a new comment, which is an
/// append to the issue: the issue it means and the `Adjusted:` line saying so,
/// or `None` for any other write.
type BucketAttachment = (String, Option<cairn_common::bucket_place::BucketMode>);

fn parse_bucket_attachments(
    payload: &serde_json::Value,
    detach: bool,
) -> Result<Option<Vec<BucketAttachment>>, String> {
    let Some(value) = payload.get("buckets") else {
        return Ok(None);
    };
    let items = value
        .as_array()
        .ok_or("payload.buckets is an array of {uri, mode}")?;
    let mut parsed = Vec::new();
    for item in items {
        let uri = item
            .get("uri")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|uri| !uri.is_empty())
            .ok_or("each payload.buckets entry names a uri")?;
        let mode = item
            .get("mode")
            .and_then(serde_json::Value::as_str)
            .ok_or("each payload.buckets entry names a mode: ro, rw or append")?;
        let mode = match mode {
            "none" if detach => None,
            "none" => {
                return Err("mode none detaches a bucket from an existing issue; a new issue has nothing to detach".into())
            }
            other => Some(cairn_common::bucket_place::BucketMode::parse(other)?),
        };
        parsed.push((uri.to_string(), mode));
    }
    Ok(Some(parsed))
}

pub(super) fn comments_append_as_issue(
    index: usize,
    item: &ChangeItem,
    resource: &CairnResource,
) -> Option<(CairnResource, cairn_common::adjustment::Adjustment)> {
    let CairnResource::IssueComments { project, number } = resource else {
        return None;
    };
    if item.mode != ChangeMode::Append {
        return None;
    }
    let issue = CairnResource::Issue {
        project: project.clone(),
        number: *number,
    };
    let note = cairn_common::adjustment::Adjustment::new(
        format!("changes[{index}].target"),
        format!("`{}`", resource.to_uri()),
        format!("`{}`", issue.to_uri()),
        COMMENTS_APPEND,
    );
    Some((issue, note))
}

async fn endorsement_issue(
    orch: &Orchestrator,
    project: &str,
    number: i32,
) -> Result<cairn_core::models::Issue, String> {
    let db = orch.db.for_project(project).await;
    let id = cairn_core::issues::relations::issue_id_for_project_number(&db, project, number)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("Issue {project}/{number} not found"))?;
    cairn_core::issues::crud::get(&db, &id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("Issue {project}/{number} not found"))
}

/// The issue number of `project` a patch's `duplicate_of` names (or its
/// aliases `duplicateOf` and `duplicate`): an issue address, `PROJECT/N`, or a
/// bare `N` or `#N` read as an issue of this project. An alias or a bare
/// number is taken as meant and the reply says so; an issue of another
/// project is refused, since a duplicate names one of its own.
fn parse_duplicate_of(
    index: usize,
    item: &ChangeItem,
    payload: &serde_json::Value,
    project: &str,
    adjustments: &mut Vec<cairn_common::adjustment::Adjustment>,
) -> ResourceMutationResult<Option<i32>> {
    let sent: Vec<&str> = ["duplicate_of", "duplicateOf", "duplicate"]
        .into_iter()
        .filter(|key| payload.get(key).is_some_and(|value| !value.is_null()))
        .collect();
    let key = match sent.as_slice() {
        [] => return Ok(None),
        [key] => *key,
        _ => {
            return Err(build_failure(
                index,
                item,
                format!(
                    "the payload has {}, which are the same field; send it once, as duplicate_of",
                    sent.join(" and ")
                ),
            ))
        }
    };
    if key != "duplicate_of" {
        adjustments.push(cairn_common::adjustment::Adjustment::new(
            "payload",
            key,
            "duplicate_of",
            "the duplicate-closure key is duplicate_of",
        ));
    }
    let value = &payload[key];
    let refusal = || {
        build_failure(
            index,
            item,
            format!(
                "payload.{key} names the earlier issue this one duplicates: cairn://p/{project}/N, {project}/N, N or #N"
            ),
        )
    };
    let raw = match value {
        serde_json::Value::Number(number) => number.to_string(),
        serde_json::Value::String(text) => text.trim().to_string(),
        _ => return Err(refusal()),
    };
    let (named_project, number) = match raw
        .strip_prefix("cairn://p/")
        .unwrap_or(&raw)
        .split_once('/')
    {
        Some((named, number)) => (Some(named.to_string()), number.to_string()),
        None => (None, raw.trim_start_matches('#').to_string()),
    };
    let number: i32 = number.parse().map_err(|_| refusal())?;
    match named_project {
        Some(named) if named != project => Err(build_failure(
            index,
            item,
            format!(
                "payload.{key} names {named}/{number}, an issue of another project; a duplicate names an earlier issue of {project}"
            ),
        )),
        Some(_) => Ok(Some(number)),
        None => {
            adjustments.push(cairn_common::adjustment::Adjustment::new(
                "payload",
                format!("{key}: {raw}"),
                format!("cairn://p/{project}/{number}"),
                "a bare number names an issue of this issue's project",
            ));
            Ok(Some(number))
        }
    }
}

fn parse_endorse(
    index: usize,
    item: &ChangeItem,
    payload: &serde_json::Value,
) -> ResourceMutationResult<Option<bool>> {
    payload
        .get("endorse")
        .map(|value| {
            value
                .as_bool()
                .ok_or_else(|| build_failure(index, item, "endorse takes true or false"))
        })
        .transpose()
}

fn parse_string_array_field(
    index: usize,
    item: &ChangeItem,
    payload: &serde_json::Value,
    key: &str,
    aliases: &[&str],
) -> ResourceMutationResult<Option<Vec<String>>> {
    let value = payload_value(payload, key, aliases);
    let Some(value) = value else {
        return Ok(None);
    };
    let values = value.as_array().ok_or_else(|| {
        build_failure(
            index,
            item,
            format!("payload.{key} must be an array of non-empty strings"),
        )
    })?;
    let mut parsed = Vec::with_capacity(values.len());
    for value in values {
        let item_value = value
            .as_str()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                build_failure(
                    index,
                    item,
                    format!("payload.{key} must be an array of non-empty strings"),
                )
            })?;
        parsed.push(item_value.to_string());
    }
    Ok(Some(parsed))
}

/// Parse an issue patch's in-place text edit: `{old_string, new_string,
/// replace_all?, field?}`, where `field` is `description` or `title`. With no
/// `field`, the description takes the edit when it contains old_string, and
/// otherwise the title when only it does. It cannot share an item with a whole
/// value for the field it edits, since the two would disagree about what that
/// field ends up holding; other keys (`labels`, `status`, the other field)
/// combine freely, and a whole title leaves the description as the only field
/// a field-less edit can mean.
fn parse_issue_text_edit(
    index: usize,
    item: &ChangeItem,
    payload: &serde_json::Value,
) -> ResourceMutationResult<Option<issues::IssueTextEdit>> {
    let Some(edit) = TextReplacement::from_payload(payload)
        .map_err(|error| build_failure(index, item, error))?
    else {
        if let Some(key) = ["field", "replace_all"]
            .into_iter()
            .find(|key| payload.get(key).is_some())
        {
            return Err(build_failure(
                index,
                item,
                format!(
                    "payload.{key} only qualifies an in-place edit; send it with old_string and new_string"
                ),
            ));
        }
        return Ok(None);
    };
    let named = match payload.get("field") {
        None | Some(serde_json::Value::Null) => None,
        Some(value) => match value.as_str() {
            Some("description") => Some(issues::IssueTextField::Description),
            Some("title") => Some(issues::IssueTextField::Title),
            _ => {
                return Err(build_failure(
                    index,
                    item,
                    "payload.field must be \"description\" (the default) or \"title\": the issue text old_string/new_string edits",
                ))
            }
        },
    };
    let key = named.unwrap_or(issues::IssueTextField::Description).key();
    if payload.get(key).is_some() {
        return Err(build_failure(
            index,
            item,
            format!(
                "payload.{key} cannot be combined with old_string/new_string editing the {key}; \
                 send the whole {key} OR one targeted text replacement"
            ),
        ));
    }
    let field = named.or_else(|| {
        payload
            .get(issues::IssueTextField::Title.key())
            .map(|_| issues::IssueTextField::Description)
    });
    Ok(Some(issues::IssueTextEdit {
        field,
        old: edit.old.to_string(),
        new: edit.new.to_string(),
        replace_all: edit.replace_all,
    }))
}

/// Resolve a per-issue comment `seq` to its stable comment id, mapping a missing
/// issue or comment to a clean not-found failure. The member URI embeds the
/// issue number, so a seq that belongs to a different issue is rejected too.
async fn resolve_issue_comment_id(
    db: &cairn_core_base::storage::LocalDb,
    index: usize,
    item: &ChangeItem,
    project: &str,
    number: i32,
    comment_seq: i32,
) -> ResourceMutationResult<String> {
    let issue_id = cairn_core::issues::relations::issue_id_for_project_number(db, project, number)
        .await
        .map_err(|error| build_failure(index, item, error.to_string()))?
        .ok_or_else(|| build_failure(index, item, format!("Issue {project}/{number} not found")))?;
    cairn_core_base::issues::comments::id_for_issue_seq(db, &issue_id, comment_seq as i64)
        .await
        .map_err(|error| build_failure(index, item, error.to_string()))?
        .ok_or_else(|| {
            build_failure(
                index,
                item,
                format!("Comment {comment_seq} not found on issue {project}/{number}"),
            )
        })
}

/// Parse the optional `execution` key on an issue-create payload into a
/// create+start spec. Absent or null -> None (create only). `true` is an
/// empty spec: start, with Cairn choosing the recipe. Otherwise it must be an
/// object whose `recipe`, if set, is a string.
/// Confirm the report waiting on `project/number`'s gate, as the run this
/// request authenticated as, ahead of resolving the issue done. `None` when no
/// report waits. A resource write never carries operator authority, so outside
/// a run the confirmation is refused and names who may confirm.
async fn confirm_report_for_done(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project: &str,
    number: i32,
    dry_run: bool,
) -> Result<Option<cairn_core::internal::execution::report_resolution::PendingReport>, String> {
    use cairn_core::internal::execution::checkpoints::Confirmer;
    let db = orch.db.for_project(project).await;
    let Some(issue_id) =
        cairn_core::issues::relations::issue_id_for_project_number(&db, project, number)
            .await
            .map_err(|error| error.to_string())?
    else {
        return Ok(None);
    };
    let confirmer = match request.run_id.as_deref().filter(|run| !run.is_empty()) {
        Some(run_id) => Confirmer::AgentRun(run_id.to_string()),
        None => Confirmer::Unproven("resource write from outside a run"),
    };
    cairn_core::internal::execution::report_resolution::confirm_pending_report(
        orch, &issue_id, &confirmer, dry_run,
    )
    .await
    .map_err(|error| error.to_string())
}

/// The keys an issue filing's `execution` object takes, as the contract
/// declares them. The unknown-key gate, the shape refusal and the affordance
/// all read this one list.
fn execution_keys() -> Vec<&'static cairn_common::contract::KeySpec> {
    cairn_core::internal::resource_support::payload_keys::candidate_specs(
        cairn_uri::ResourceKind::ProjectIssues,
        ChangeMode::Append,
    )
    .into_iter()
    .flat_map(|spec| spec.optional.iter())
    .filter(|spec| spec.key == "execution")
    .filter_map(|spec| spec.nested.as_ref())
    .flat_map(|nested| nested.keys.iter())
    .collect()
}

/// The keys inside an issue filing's `execution` the contract does not declare,
/// refused: one dropped silently would start the work without the gate, branch
/// or overrides the caller meant. `place` is left to its own refusal.
fn unknown_execution_keys_refusal(
    execution: &serde_json::Map<String, serde_json::Value>,
) -> Option<String> {
    let declared: Vec<&str> = execution_keys()
        .into_iter()
        .flat_map(|spec| std::iter::once(spec.key).chain(spec.aliases.iter().copied()))
        .collect();
    let unknown: Vec<String> = execution
        .keys()
        .filter(|key| key.as_str() != "place" && !declared.contains(&key.as_str()))
        .map(
            |key| match cairn_common::adjustment::nearest(key, &declared) {
                Some(meant) => format!("`{key}` (did you mean `{meant}`?)"),
                None => format!("`{key}`"),
            },
        )
        .collect();
    (!unknown.is_empty()).then(|| {
        format!(
            "payload.execution has no key {}; it takes {}. Nothing was applied.",
            unknown.join(", "),
            declared.join(", ")
        )
    })
}

fn parse_create_execution_spec(
    index: usize,
    item: &ChangeItem,
    payload: &serde_json::Value,
    adjustments: &mut Vec<cairn_common::adjustment::Adjustment>,
) -> ResourceMutationResult<Option<issues::CreateExecutionSpec>> {
    let value = match payload.get("execution") {
        None | Some(serde_json::Value::Null) => return Ok(None),
        Some(serde_json::Value::Bool(true)) => {
            return Ok(Some(issues::CreateExecutionSpec::default()))
        }
        Some(value) => value,
    };
    let obj = value.as_object().ok_or_else(|| {
        build_failure(
            index,
            item,
            format!(
                "payload.execution must be true (start, Cairn chooses the recipe) or an object \
                 {}; omit it to create the issue without starting one",
                cairn_common::contract::object_shape(execution_keys())
            ),
        )
    })?;
    if let Some(refusal) =
        cairn_core::tenets::filing_tenet_keys_refusal(Some(value), "payload.execution.")
    {
        return Err(build_failure(index, item, refusal));
    }
    let str_field = |key: &str| -> ResourceMutationResult<Option<String>> {
        match obj.get(key) {
            None | Some(serde_json::Value::Null) => Ok(None),
            Some(value) => value.as_str().map(|s| Some(s.to_string())).ok_or_else(|| {
                build_failure(
                    index,
                    item,
                    format!("payload.execution.{key} must be a string"),
                )
            }),
        }
    };
    if obj.contains_key("backend") {
        return Err(build_failure(
            index,
            item,
            super::executions::RETIRED_EXECUTION_BACKEND.replace("payload.", "payload.execution."),
        ));
    }
    if let Some(refusal) = unknown_execution_keys_refusal(obj) {
        return Err(build_failure(index, item, refusal));
    }
    let recipe = str_field("recipe")?;
    let contract = super::executions::parse_execution_contract(
        index,
        item,
        Some(value),
        "payload.execution",
        recipe.as_deref(),
    )?;
    Ok(Some(issues::CreateExecutionSpec {
        contract,
        principal: None,
        recipe,
        branch_target: str_field("branch")?
            .map(|raw| {
                raw.parse().map_err(|error| {
                    build_failure(index, item, format!("payload.execution.branch: {error}"))
                })
            })
            .transpose()?,
        continuity: str_field("continuity")?
            .map(|raw| {
                raw.parse().map_err(|error| {
                    build_failure(
                        index,
                        item,
                        format!("payload.execution.continuity: {error}"),
                    )
                })
            })
            .transpose()?,
        creator: Default::default(),
        contribution: match obj.get("contribution") {
            None | Some(serde_json::Value::Null) => None,
            Some(value) => Some(
                cairn_core::upstream_contributions::filing::ContributionFiling {
                    named: cairn_core::upstream_contributions::filing::ContributionRef::parse(
                        value,
                    )
                    .map_err(|error| {
                        build_failure(
                            index,
                            item,
                            format!("payload.execution.contribution {error}"),
                        )
                    })?,
                    // The dispatch names the filing run once the spec is parsed.
                    filer: Default::default(),
                },
            ),
        },
        cut: match obj.get("cutFrom") {
            None | Some(serde_json::Value::Null) => None,
            Some(value) => Some(
                cairn_core::upstream_contributions::cut::CutSourceRef::parse_list(value).map_err(
                    |error| {
                        build_failure(index, item, format!("payload.execution.cutFrom {error}"))
                    },
                )?,
            ),
        },
        overrides_filed: obj.get("overrides").cloned(),
        overrides: super::executions::parse_launch_overrides(index, item, Some(value)).map_err(
            |mut failure| {
                // The key is `execution.overrides` here, not the top-level
                // `overrides` the collection append takes.
                failure.error = failure
                    .error
                    .replace("payload.overrides", "payload.execution.overrides");
                failure
            },
        )?,
        after: {
            super::executions::refuse_place(
                index,
                item,
                obj.get("place"),
                "payload.execution.place",
            )?;
            super::executions::parse_after_clauses(
                index,
                item,
                obj.get("after"),
                "payload.execution.after",
                adjustments,
            )?
        },
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core::internal::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{LocalDb, RowExt, SearchIndex};
    use std::sync::Arc;

    fn test_orchestrator(db: LocalDb) -> Orchestrator {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.keep();
        let config_dir = root.join("config");
        std::fs::create_dir_all(config_dir.join("agents")).unwrap();
        std::fs::create_dir_all(config_dir.join("recipes")).unwrap();
        let search_index = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
        let db_state = Arc::new(DbState::new(Arc::new(db), search_index));
        OrchestratorBuilder::new(
            db_state,
            Arc::new(TestServicesBuilder::new().build()),
            config_dir,
            crate::test_support::test_surface_ports(),
        )
        .build()
    }

    /// The shape refusal names exactly the declared `execution` keys, the
    /// parser reads every one of them (a wrong-typed value is refused naming
    /// it), and a key outside them is refused before anything is parsed.
    #[test]
    fn create_execution_reads_exactly_the_declared_keys() {
        let parse = |execution: serde_json::Value| {
            let item = ChangeItem {
                target: "cairn://p/proj/issues".into(),
                mode: ChangeMode::Append,
                payload: Some(serde_json::json!({ "title": "t", "execution": execution })),
            };
            parse_create_execution_spec(0, &item, item.payload.as_ref().unwrap(), &mut Vec::new())
                .map(|_| ())
                .map_err(|failure| failure.error)
        };
        let declared = execution_keys();
        assert!(!declared.is_empty());
        let refusal = parse(serde_json::json!(7)).unwrap_err();
        let shape = cairn_common::contract::object_shape(declared.iter().copied());
        assert!(
            refusal.contains(&format!("an object {shape};")),
            "{refusal}"
        );
        for spec in &declared {
            let mut execution = serde_json::Map::new();
            // `contribution` reads a bare PR number, so 7 is a value it takes.
            let wrong = match spec.key {
                "contribution" => serde_json::json!(true),
                _ => serde_json::json!(7),
            };
            execution.insert(spec.key.to_string(), wrong);
            let error = parse(serde_json::Value::Object(execution)).unwrap_err();
            assert!(
                error.contains(&format!("payload.execution.{}", spec.key)),
                "`{}` must be read: {error}",
                spec.key
            );
        }
        let stray = parse(serde_json::json!({ "lifecycle": "parallel" })).unwrap_err();
        assert!(stray.contains("has no key `lifecycle`"), "{stray}");
    }

    #[tokio::test]
    async fn create_and_patch_endorsement_grammar() {
        for mode in [ChangeMode::Append, ChangeMode::Patch] {
            let item = ChangeItem {
                target: "cairn://p/proj/issues".into(),
                mode,
                payload: Some(serde_json::json!({"endorse": null})),
            };
            let error = parse_endorse(0, &item, item.payload.as_ref().unwrap()).unwrap_err();
            assert!(error.error.contains("endorse takes true or false"));
        }
        let db = cairn_core_base::storage::migrated_test_db("endorsement-dispatch.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,next_issue_number,created_at,updated_at)
               VALUES('p','w','Project','proj','/tmp/repo',1,1,1);
             INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at)
               VALUES('thread','p','general','active','none',1,1),('other','p','other','active','none',1,1);
             INSERT INTO jobs(id,project_id,thread_id,node_name,status,uri_segment,created_at,updated_at)
               VALUES('session','p','thread','Thread','running','thread',1,1);
             INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at)
               VALUES('run','p','session','live',1,1);"
        ).await.unwrap();
        let orch = test_orchestrator(db);
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/tmp/repo".into(),
            run_id: Some("run".into()),
            tool: "write".into(),
            payload: serde_json::Value::Null,
            tool_use_id: None,
            origin: None,
            callback_id: None,
        };
        for (number, parent) in [
            (1, Some("cairn://p/proj/general")),
            (2, Some("cairn://p/proj/other")),
        ] {
            let mut payload = serde_json::json!({"title":"Target","endorse":true});
            if let Some(parent) = parent {
                payload["parent"] = serde_json::json!(parent);
            }
            let item = ChangeItem {
                target: "cairn://p/proj/issues".into(),
                mode: ChangeMode::Append,
                payload: Some(payload),
            };
            let mut data = None;
            let reply = dispatch(
                &orch,
                &request,
                0,
                &item,
                false,
                &CairnResource::ProjectIssues {
                    project: "proj".into(),
                },
                &mut data,
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(data.unwrap()["number"], number);
            assert_eq!(
                reply.matches("not endorsed:").count(),
                usize::from(number == 1),
                "{reply}"
            );
            let issue = endorsement_issue(&orch, "proj", number).await.unwrap();
            let active = orch.db.local.query_all(
                "SELECT issue_id FROM issue_endorsements WHERE issue_id=?1 AND ended_at IS NULL",
                [issue.id.clone()], |row| row.text(0),
            ).await.unwrap();
            assert_eq!(active.len(), usize::from(number == 2));
        }
        let own_resource = CairnResource::Issue {
            project: "proj".into(),
            number: 1,
        };
        for mixed in [false, true] {
            let payload = if mixed {
                serde_json::json!({"title":"Renamed own work","endorse":true})
            } else {
                serde_json::json!({"endorse":true})
            };
            let item = ChangeItem {
                target: "cairn://p/proj/1".into(),
                mode: ChangeMode::Patch,
                payload: Some(payload),
            };
            let result = dispatch(&orch, &request, 0, &item, false, &own_resource, &mut None).await;
            if mixed {
                let reply = result.unwrap().unwrap();
                assert_eq!(reply.matches("not endorsed:").count(), 1, "{reply}");
                let issue = endorsement_issue(&orch, "proj", 1).await.unwrap();
                assert_eq!(issue.title, "Renamed own work");
            } else {
                assert!(result.is_err());
            }
        }
        let resource = CairnResource::Issue {
            project: "proj".into(),
            number: 2,
        };
        for (payload, expected) in [
            (serde_json::json!({"endorse":true}), "already endorsed"),
            (serde_json::json!({"reason":"important"}), "reason"),
            (
                serde_json::json!({"status":"closed","endorse":true}),
                "there is no work left to endorse",
            ),
            (
                serde_json::json!({"endorse":false}),
                "its endorsements were already released",
            ),
        ] {
            let item = ChangeItem {
                target: "cairn://p/proj/2".into(),
                mode: ChangeMode::Patch,
                payload: Some(payload),
            };
            let result = dispatch(&orch, &request, 0, &item, false, &resource, &mut None).await;
            let text = result.unwrap().unwrap();
            assert!(text.contains(expected), "{text}");
            if expected == "there is no work left to endorse" {
                assert_eq!(text.matches("not endorsed:").count(), 1, "{text}");
                let issue = endorsement_issue(&orch, "proj", 2).await.unwrap();
                assert_eq!(issue.status.to_string(), "closed");
            }
        }
        let issue = endorsement_issue(&orch, "proj", 2).await.unwrap();
        assert!(orch
            .db
            .local
            .query_all(
                "SELECT issue_id FROM issue_endorsements WHERE issue_id=?1 AND ended_at IS NULL",
                [issue.id.clone()],
                |row| row.text(0),
            )
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn appending_children_to_both_thread_addresses_records_the_thread_edge() {
        let db = cairn_core_base::storage::migrated_test_db("thread-child-dispatch.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, next_issue_number, created_at, updated_at)
               VALUES('p','w','Project','proj','/tmp/repo',1,1,1);
             INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES('thread','p','general','active','none',1,1);
             INSERT INTO thread_address_aliases(project_id, name, thread_id, kind, created_at)
               VALUES('p','3404','thread','migrated_number',1);
             INSERT INTO jobs(id, project_id, thread_id, node_name, status, uri_segment, created_at, updated_at)
               VALUES('thread-session','p','thread','Thread','running','thread',1,1);
             INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at)
               VALUES('run-thread-session','p','thread-session','live',1,1);",
        )
        .await
        .unwrap();
        let orch = test_orchestrator(db);
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/tmp/repo".to_string(),
            run_id: Some("run-thread-session".to_string()),
            tool: "write".to_string(),
            payload: serde_json::Value::Null,
            tool_use_id: None,
            origin: None,
            callback_id: None,
        };

        for (title, parent) in [
            ("Name child", "cairn://p/proj/general"),
            ("Alias child", "cairn://p/proj/3404"),
        ] {
            let item = ChangeItem {
                target: "cairn://p/proj/issues".to_string(),
                mode: ChangeMode::Append,
                payload: Some(serde_json::json!({"title": title, "parent": parent})),
            };
            let mut applied_data = None;
            dispatch(
                &orch,
                &request,
                0,
                &item,
                false,
                &CairnResource::ProjectIssues {
                    project: "proj".to_string(),
                },
                &mut applied_data,
            )
            .await
            .unwrap();
        }

        let edges = orch
            .db
            .local
            .query_all(
                "SELECT parent_issue_id, parent_thread_id, parent_job_id FROM issues ORDER BY number",
                (),
                |row| Ok((row.opt_text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
            )
            .await
            .unwrap();
        assert_eq!(
            edges,
            vec![
                (None, Some("thread".into()), Some("thread-session".into())),
                (None, Some("thread".into()), Some("thread-session".into()))
            ]
        );
    }
}
