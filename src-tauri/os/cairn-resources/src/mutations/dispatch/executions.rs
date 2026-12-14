//! Execution collection/edit dispatch, relocated from dispatch.rs.

use super::super::{build_failure, payload_non_empty_str};
use cairn_core::internal::mcp::handlers::executions;
use cairn_core::internal::mcp::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_uri::CairnResource;

/// The refusal for an execution start that still names an execution-wide
/// provider: each node selects within its own allotment, so the way to run an
/// agent on one provider is to name that provider's model for it.
pub(super) const RETIRED_EXECUTION_BACKEND: &str = "payload.backend was retired: each node now selects a model within its allotment. To run an agent on one provider, name its model: overrides.agents.<agent>.models: [provider/model]; see docs/backends.md#model-selection";

/// `place` on a filing is gone: every filing joins the end of the run queue,
/// and the queue's own `move` is the one way to reorder. Refused by name so
/// a caller using the old key learns where ordering lives now.
pub(super) fn refuse_place(
    index: usize,
    item: &ChangeItem,
    value: Option<&serde_json::Value>,
    key: &str,
) -> ResourceMutationResult<()> {
    match value {
        None | Some(serde_json::Value::Null) => Ok(()),
        Some(_) => Err(build_failure(
            index,
            item,
            format!(
                "{key} was retired: a filing joins the end of the run queue. Reorder it with \
                 cairn:@/queue {{move:{{execution:URI,position:N}}}}, naming the \
                 execution or its issue by URI. Nothing changed."
            ),
        )),
    }
}

/// The keys an executions-collection append reads, parsed before anything is
/// resolved. The write gate admits only the contract's declared keys, and the
/// dispatch test holds this parse to reading every one of them.
struct FilingKeys<'a> {
    recipe: Option<&'a str>,
    branch_target: Option<cairn_core::models::BranchTarget>,
    continuity: Option<cairn_core::models::Continuity>,
    contribution: Option<cairn_core::upstream_contributions::filing::ContributionRef>,
    cut: Option<Vec<cairn_core::upstream_contributions::cut::CutSourceRef>>,
    overrides: Option<cairn_core::models::LaunchDeltas>,
    after: Vec<cairn_core::routes::TriggerClause>,
    intent: cairn_core::internal::execution::recipe::LaunchIntent,
}

fn parse_filing_keys<'a>(
    index: usize,
    item: &'a ChangeItem,
    adjustments: &mut Vec<cairn_common::adjustment::Adjustment>,
) -> ResourceMutationResult<FilingKeys<'a>> {
    let payload = item.payload.as_ref();
    let recipe = match payload.and_then(|p| p.get("recipe")) {
        Some(value) => Some(
            value
                .as_str()
                .ok_or_else(|| build_failure(index, item, "payload.recipe must be a string"))?,
        ),
        None => None,
    };
    let branch_target = match payload.and_then(|p| p.get("branch")) {
        Some(value) => {
            let raw = value
                .as_str()
                .ok_or_else(|| build_failure(index, item, "payload.branch must be a string"))?;
            Some(
                raw.parse::<cairn_core::models::BranchTarget>()
                    .map_err(|error| {
                        build_failure(index, item, format!("payload.branch: {error} (new|base)"))
                    })?,
            )
        }
        None => None,
    };
    let continuity = match payload.and_then(|p| p.get("continuity")) {
        Some(value) => {
            let raw = value
                .as_str()
                .ok_or_else(|| build_failure(index, item, "payload.continuity must be a string"))?;
            Some(
                raw.parse::<cairn_core::models::Continuity>()
                    .map_err(|error| {
                        build_failure(
                            index,
                            item,
                            format!("payload.continuity: {error} (auto|clean|<coordinate>)"),
                        )
                    })?,
            )
        }
        None => None,
    };
    let contribution = match payload.and_then(|p| p.get("contribution")) {
        None | Some(serde_json::Value::Null) => None,
        Some(value) => Some(
            cairn_core::upstream_contributions::filing::ContributionRef::parse(value).map_err(
                |error| build_failure(index, item, format!("payload.contribution {error}")),
            )?,
        ),
    };
    let cut = match payload.and_then(|p| p.get("cutFrom")) {
        None | Some(serde_json::Value::Null) => None,
        Some(value) => Some(
            cairn_core::upstream_contributions::cut::CutSourceRef::parse_list(value)
                .map_err(|error| build_failure(index, item, format!("payload.cutFrom {error}")))?,
        ),
    };
    let overrides = parse_launch_overrides(index, item, payload)?;
    let after = parse_after_clauses(
        index,
        item,
        payload.and_then(|p| p.get("after")),
        "payload.after",
        adjustments,
    )?;
    // CAIRN-4665: the default is the issue's next ATTEMPT, which
    // supersedes whichever execution owns the issue now. A caller that
    // wants a second opinion running beside the canonical one must
    // declare it, and gets an execution that never claims to be the
    // issue's implementation and is never fenced by a successor.
    let intent = match payload.and_then(|p| p.get("lifecycle")) {
        Some(value) => match value.as_str() {
            Some("parallel") => {
                cairn_core::internal::execution::recipe::LaunchIntent::ParallelAlternative
            }
            Some("canonical") => cairn_core::internal::execution::recipe::LaunchIntent::NewAttempt,
            _ => {
                return Err(build_failure(
                    index,
                    item,
                    "payload.lifecycle must be 'canonical' (the issue's next attempt, \
                     superseding the current one) or 'parallel' (a declared alternative)",
                ))
            }
        },
        None => cairn_core::internal::execution::recipe::LaunchIntent::NewAttempt,
    };
    refuse_place(
        index,
        item,
        payload.and_then(|p| p.get("place")),
        "payload.place",
    )?;
    Ok(FilingKeys {
        recipe,
        branch_target,
        continuity,
        contribution,
        cut,
        overrides,
        after,
        intent,
    })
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
    let mut adjustments = Vec::new();
    let summary = match (resource, item.mode) {
        (CairnResource::IssueExecutions { project, number }, ChangeMode::Append) => {
            let FilingKeys {
                recipe,
                branch_target,
                continuity,
                contribution,
                cut,
                overrides,
                mut after,
                intent,
            } = parse_filing_keys(index, item, &mut adjustments)?;
            use cairn_core::upstream_contributions::filing as contribution_filing;
            adjustments.extend(
                cairn_core::internal::execution::gates::authoring::adjust_report_resolutions(
                    orch,
                    &mut after,
                    "payload.after",
                )
                .await,
            );
            if let Some(original) = executions::resolved_filing(orch, project, *number)
                .await
                .map_err(|error| build_failure(index, item, error))?
            {
                // A continuation must not turn a stewarded PR into ordinary
                // work on a fresh issue and restore the recipe's publish step.
                if contribution.is_some() || original.stewards_contribution {
                    return Err(build_failure(
                        index,
                        item,
                        format!(
                            "{project}/{number} is {}; `contribution` is filed on an open issue \
                             (a stewarded PR's later rounds go on the issue that stewards it). \
                             File a new issue with `execution.contribution`. Nothing was filed.",
                            original.resolution
                        ),
                    ));
                }
                if cut.is_some() {
                    return Err(build_failure(
                        index,
                        item,
                        format!(
                            "{project}/{number} is {}; `cutFrom` is filed on an open issue. File \
                             a new issue with `execution.cutFrom`. Nothing was filed.",
                            original.resolution
                        ),
                    ));
                }
                let creator = cairn_core::internal::execution::recipe_resolution::ResolutionCreator::of_request(
                    orch, request,
                )
                .await;
                let mut filing = executions::resolve_filing(
                    orch,
                    project,
                    *number,
                    recipe,
                    creator,
                    item.payload
                        .as_ref()
                        .and_then(|p| p.get("overrides"))
                        .cloned(),
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                filing.principal =
                    cairn_core::internal::execution::gates::cancellation::filing_actor(
                        orch, request,
                    )
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
                executions::check_filing(
                    orch,
                    project,
                    *number,
                    &filing,
                    overrides.as_ref(),
                    branch_target,
                    Some(original.continuity.clone()),
                    None,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                let title = format!("{} (continues {project}/{number})", original.title);
                let description = format!("Continues cairn://p/{project}/{number}, which is {}. The original issue was not reopened.", original.resolution);
                if dry_run {
                    return Ok(Some(format!(
                        "Would file successor issue \"{title}\" and its execution from {}. The original was not reopened.\n{}",
                        original.start, filing.resolution.line()
                    )));
                }
                let agent = cairn_core::internal::mcp::handlers::run_context::authenticated_agent(
                    &orch.db, request,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                let (author, appearance) = agent
                    .appearance(orch.services.clock.now())
                    .map_err(|error| build_failure(index, item, error))?;
                let authorship = cairn_core::issues::crud::IssueAuthorship::new(author, appearance)
                    .map_err(|error| build_failure(index, item, error.to_string()))?;
                let outcome = cairn_core::internal::mcp::handlers::issues::create_issue_in_project(
                    orch,
                    project,
                    title,
                    Some(description),
                    None,
                    Some(
                        cairn_core::internal::mcp::handlers::issues::CreateExecutionSpec {
                            principal: filing.principal,
                            recipe: Some(filing.resolution.recipe),
                            creator: filing.creator,
                            overrides_filed: filing.overrides_filed,
                            overrides,
                            after,
                            branch_target,
                            continuity: Some(original.continuity),
                            contribution: None,
                            cut: None,
                        },
                    ),
                    original.parent,
                    // A successor keeps the original's parent, not an inferred
                    // parent from whoever happened to file the continuation.
                    None,
                    authorship,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                let adjustment = cairn_common::adjustment::Adjustment::new(
                    "target",
                    format!("cairn://p/{project}/{number}/executions"),
                    format!("{}; starts from {}", outcome.uri, original.start),
                    "the original issue is resolved and was not reopened",
                );
                let receipt = cairn_core::issues::filing_receipt::look_up(
                    orch,
                    &outcome.project_key,
                    &outcome.issue_id,
                    std::slice::from_ref(&original.issue_id),
                )
                .await;
                let mut data = serde_json::json!({
                    "projectKey": outcome.project_key,
                    "number": outcome.number,
                    "uri": outcome.uri,
                    "receipt": receipt.data(),
                });
                if let Some(execution) = &outcome.execution {
                    data["execution"] = execution.clone();
                }
                *applied_data = Some(data);
                let mut summary = format!("{adjustment}\n{}", outcome.summary);
                if let Some(fragment) = receipt.fragment() {
                    summary.push('\n');
                    summary.push_str(&fragment);
                }
                return Ok(Some(cairn_common::adjustment::with_summary(
                    summary,
                    &adjustments,
                )));
            }
            // A same-project thread filing work on an issue that hangs from
            // nothing adopts it, so the issue's attention (its plan gates, its
            // reviews, its failure) reaches the thread that asked for it, and
            // it takes its place in that thread's slice of the run queue. Only the trusted
            // acting thread qualifies; an issue with either kind of parent,
            // and every start that is not a thread's, is left as it is.
            let parents = super::threads::issue_parents(orch, project, *number)
                .await
                .map_err(|error| build_failure(index, item, error))?;
            let adopter = match &parents {
                Some(parents) if parents.is_unparented() => {
                    super::threads::acting_thread_in_project(orch, request, project).await
                }
                _ => None,
            };
            // With no recipe named, Cairn chooses; either way the recipe is
            // resolved before anything is written, so a refusal files nothing.
            let creator =
                cairn_core::internal::execution::recipe_resolution::ResolutionCreator::of_request(
                    orch, request,
                )
                .await;
            let mut filing = executions::resolve_filing(
                orch,
                project,
                *number,
                recipe,
                creator,
                item.payload
                    .as_ref()
                    .and_then(|p| p.get("overrides"))
                    .cloned(),
            )
            .await
            .map_err(|error| build_failure(index, item, error))?;
            filing.principal =
                cairn_core::internal::execution::gates::cancellation::filing_actor(orch, request)
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
            // A cut and a stewarded PR are exclusive: a cut ports fork
            // landings as new work, so it neither names a PR nor continues
            // the one its issue stewards.
            let explicit_contribution = contribution.is_some();
            let resolved_cut = match &cut {
                Some(named) => {
                    cairn_core::upstream_contributions::cut::refuse_stewarded_issue(
                        orch, project, *number,
                    )
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
                    Some(
                        cairn_core::upstream_contributions::cut::resolve(
                            orch,
                            project,
                            named,
                            branch_target,
                            continuity.as_ref(),
                            explicit_contribution,
                        )
                        .await
                        .map_err(|error| build_failure(index, item, error))?,
                    )
                }
                None => None,
            };
            let checked = match &resolved_cut {
                Some(_) => None,
                None => contribution_filing::prepare_round(
                    orch,
                    project,
                    *number,
                    contribution,
                    &filing.resolution.recipe,
                    overrides
                        .clone()
                        .map(cairn_core::models::LaunchCustomization::Deltas),
                    branch_target,
                    continuity.clone(),
                )
                .await
                .map_err(|error| build_failure(index, item, error))?,
            };
            if checked.is_some() {
                contribution_filing::check_round_after(orch, project, *number, &after)
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
            } else if adopter.is_some() || resolved_cut.is_some() {
                executions::check_filing(
                    orch,
                    project,
                    *number,
                    &filing,
                    overrides.as_ref(),
                    branch_target,
                    continuity.clone(),
                    resolved_cut
                        .as_ref()
                        .map(|_| cairn_core::upstream_contributions::UpstreamKind::Cut),
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
            }
            if dry_run {
                let adopts = match &adopter {
                    Some((_, name)) => format!(
                        "\nWould adopt {project}/{number} under thread {name} first: it has no \
                         parent."
                    ),
                    None => String::new(),
                };
                let stewards = match (&checked, &resolved_cut) {
                    (Some(checked), _) => format!("\n{}", checked.would_adopt()),
                    (None, Some(resolved)) => format!("\nWould start it {}", resolved.porting()),
                    (None, None) => String::new(),
                };
                format!(
                    "Would {} an execution for {project}/{number}{adopts}{stewards}\n{}",
                    if after.is_empty() && checked.is_none() {
                        "start"
                    } else {
                        "file a held"
                    },
                    filing.resolution.line()
                )
            } else {
                // Adopt before the launch: the run queue reads the issue's
                // thread for its slice, so the edge must be durable before the
                // execution joins the queue.
                let mut adopted = None;
                let mut adoption_note = String::new();
                let adopt_parent = async {
                    use cairn_core::internal::mcp::handlers::issues::adopt_unparented_issue_into_thread;
                    use cairn_core::issues::crud::ThreadAdoption;

                    let Some((thread_id, thread_name)) = &adopter else {
                        return Ok::<(), String>(());
                    };
                    match adopt_unparented_issue_into_thread(orch, project, *number, thread_id)
                        .await?
                    {
                        ThreadAdoption::Adopted(_) => {
                            adoption_note = format!(
                                "\nAdopted {project}/{number} under thread {thread_name}: it had no \
                                 parent, so its attention (plan gates, reviews, failures) now \
                                 reaches {thread_name}. Patch cairn://p/{project}/{number} \
                                 {{parent:...}} to move it."
                            );
                            adopted = Some(thread_name.clone());
                        }
                        ThreadAdoption::AlreadyParented(_) => {
                            adoption_note = format!(
                                "\n{project}/{number} gained a parent before {thread_name} could \
                                 adopt it; that parent stands."
                            );
                        }
                    }
                    Ok(())
                };
                let started = match checked {
                    Some(checked) => contribution_filing::file_after_claim(
                        orch,
                        request,
                        project,
                        *number,
                        checked,
                        filing,
                        continuity,
                        overrides,
                        intent,
                        after,
                        adopt_parent,
                    )
                    .await
                    .map(|started| started.account),
                    None => {
                        adopt_parent
                            .await
                            .map_err(|error| build_failure(index, item, error))?;
                        match resolved_cut {
                            Some(resolved) => {
                                let porting = resolved.porting();
                                executions::start_execution(
                                    orch,
                                    project,
                                    *number,
                                    filing,
                                    branch_target,
                                    continuity,
                                    overrides,
                                    intent,
                                    after,
                                    Some(cairn_core::upstream_contributions::UpstreamLaunch::Cut(
                                        resolved.cut,
                                    )),
                                )
                                .await
                                .map(|started| format!("{porting}\n{}", started.account))
                            }
                            None => {
                                executions::start_execution_from_collection(
                                    orch,
                                    project,
                                    *number,
                                    filing,
                                    branch_target,
                                    continuity,
                                    overrides,
                                    intent,
                                    after,
                                )
                                .await
                            }
                        }
                    }
                };
                match started {
                    Ok(summary) => format!("{summary}{adoption_note}"),
                    // The adoption records the thread's demonstrated ownership
                    // and stays: undoing it unconditionally could erase a
                    // parent someone set since, so the failure says it held.
                    Err(error) => {
                        let error = match adopted {
                            Some(thread_name) => format!(
                                "{error}\n{project}/{number} was adopted under thread \
                                 {thread_name} before the start failed and keeps that parent; \
                                 retrying adopts nothing twice."
                            ),
                            None => error,
                        };
                        return Err(build_failure(index, item, error));
                    }
                }
            }
        }
        (
            CairnResource::IssueExecution {
                project,
                number,
                exec_seq,
            },
            ChangeMode::Patch,
        ) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| build_failure(index, item, "mode=patch requires payload"))?;

            if payload.get("cancel").is_some() {
                validate_cancel_payload(payload)
                    .map_err(|error| build_failure(index, item, error))?;
                let summary = executions::cancel_execution(
                    orch, request, project, *number, *exec_seq, dry_run,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                return Ok(Some(summary));
            }

            if let Some(mut patch) = parse_gate_patch(index, item, payload, &mut adjustments)? {
                if let executions::GatePatch::Replace(clauses) = &mut patch {
                    adjustments.extend(cairn_core::internal::execution::gates::authoring::adjust_report_resolutions(
                        orch,
                        clauses,
                        "payload.after",
                    )
                    .await);
                }
                let summary = executions::patch_execution_gates(
                    orch, request, project, *number, *exec_seq, patch, dry_run,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                return Ok(Some(cairn_common::adjustment::with_summary(
                    summary,
                    &adjustments,
                )));
            }

            if payload.get("reevaluate").is_some() {
                let node_id =
                    payload_non_empty_str(payload, "reevaluate", &[]).ok_or_else(|| {
                        build_failure(
                            index,
                            item,
                            "payload.reevaluate must be the id of a blocked condition node",
                        )
                    })?;
                let summary = executions::reevaluate_execution_condition(
                    orch, project, *number, *exec_seq, node_id, dry_run,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                return Ok(Some(summary));
            }

            let agent = payload_non_empty_str(payload, "agent", &[]).ok_or_else(|| {
                build_failure(
                    index,
                    item,
                    "payload.agent is required and must be a non-empty string",
                )
            })?;
            let snapshot_patch = payload
                .get("snapshot")
                .ok_or_else(|| build_failure(index, item, "payload.snapshot is required"))?
                .clone();
            executions::edit_execution_agent(
                orch,
                request,
                project,
                *number,
                *exec_seq,
                agent,
                snapshot_patch,
                dry_run,
            )
            .await
            .map_err(|error| build_failure(index, item, error))?
        }
        _ => return Ok(None),
    };
    Ok(Some(cairn_common::adjustment::with_summary(
        summary,
        &adjustments,
    )))
}

/// Parse an `after` array of gate clause objects, refusing prose, malformed
/// clauses, and unknown facts at write time. Shared by
/// both launch doors and the gate patch, so one grammar is refused one way.
pub(super) fn parse_after_clauses(
    index: usize,
    item: &ChangeItem,
    value: Option<&serde_json::Value>,
    key: &str,
    adjustments: &mut Vec<cairn_common::adjustment::Adjustment>,
) -> ResourceMutationResult<Vec<cairn_core::routes::TriggerClause>> {
    cairn_core::internal::execution::gates::authoring::parse_authored_after(value, key, adjustments)
        .map_err(|error| build_failure(index, item, error))
}

/// The gate half of an execution patch: `{release: true}`
/// or `{after: [...]}`, one at a time, and never mixed with a snapshot edit or
/// a re-evaluation, so a write cannot half-apply.
fn parse_gate_patch(
    index: usize,
    item: &ChangeItem,
    payload: &serde_json::Value,
    adjustments: &mut Vec<cairn_common::adjustment::Adjustment>,
) -> ResourceMutationResult<Option<executions::GatePatch>> {
    let release = payload.get("release");
    let after = payload.get("after");
    if release.is_none() && after.is_none() {
        return Ok(None);
    }
    let gate_keys = [release, after].iter().filter(|key| key.is_some()).count();
    if ["agent", "snapshot", "reevaluate"]
        .iter()
        .any(|key| payload.get(key).is_some())
        || gate_keys > 1
    {
        return Err(build_failure(
            index,
            item,
            "payload.release and payload.after each stand alone; send {release:true} or {after:[...]} in separate changes",
        ));
    }
    if let Some(release) = release {
        return match release {
            serde_json::Value::Bool(true) => Ok(Some(executions::GatePatch::Release)),
            _ => Err(build_failure(
                index,
                item,
                "payload.release must be true; to keep an execution held, omit it",
            )),
        };
    }
    let after = match after {
        Some(serde_json::Value::Null) => Some(&serde_json::Value::Array(Vec::new())),
        other => other,
    };
    Ok(Some(executions::GatePatch::Replace(parse_after_clauses(
        index,
        item,
        after,
        "payload.after",
        adjustments,
    )?)))
}

/// Parse the optional `overrides` object shared by both launch doors: an append
/// to an issue's executions collection and the `execution` block on an
/// issue-create. Every refusal the grammar can raise lands here, at write time,
/// before an execution row exists — an override that cannot be honoured must not
/// become a run the caller then has to stop.
pub(super) fn parse_launch_overrides(
    index: usize,
    item: &ChangeItem,
    payload: Option<&serde_json::Value>,
) -> ResourceMutationResult<Option<cairn_core::models::LaunchDeltas>> {
    let Some(value) = payload
        .and_then(|payload| payload.get("overrides"))
        .filter(|value| !value.is_null())
    else {
        return Ok(None);
    };
    let deltas = cairn_core::models::LaunchDeltas::parse(value)
        .map_err(|error| build_failure(index, item, format!("payload.{error}")))?;
    Ok((!deltas.is_empty()).then_some(deltas))
}

fn validate_cancel_payload(payload: &serde_json::Value) -> Result<(), String> {
    match payload.as_object() {
        Some(fields) if fields.len() == 1 && fields.get("cancel") == Some(&serde_json::Value::Bool(true)) => Ok(()),
        _ => Err("Withdrawal takes only standalone {cancel:true}; false, malformed values and mixed actions are refused. Nothing changed.".into()),
    }
}

#[cfg(test)]
mod filing_keys_tests {
    use super::*;

    /// Every key the append declares is read: a wrong-typed value for it is
    /// refused naming it. The write gate refuses undeclared keys before
    /// dispatch, so the declared list is the whole accepted set.
    #[test]
    fn filing_reads_every_declared_append_key() {
        let spec = cairn_common::contract::mutation_spec(
            cairn_uri::ResourceKind::IssueExecutions,
            ChangeMode::Append,
        )
        .expect("the executions collection takes an append");
        let keys: Vec<_> = spec.required.iter().chain(spec.optional).collect();
        assert!(!keys.is_empty());
        for key in keys {
            let mut payload = serde_json::Map::new();
            // `contribution` reads a bare PR number, so 7 is a value it takes.
            let wrong = match key.key {
                "contribution" => serde_json::json!(true),
                _ => serde_json::json!(7),
            };
            payload.insert(key.key.to_string(), wrong);
            let item = ChangeItem {
                target: "cairn://p/proj/1/executions".into(),
                mode: ChangeMode::Append,
                payload: Some(serde_json::Value::Object(payload)),
            };
            let error = match parse_filing_keys(0, &item, &mut Vec::new()) {
                Ok(_) => panic!("`{}` must be read", key.key),
                Err(failure) => failure.error,
            };
            assert!(
                error.contains(&format!("payload.{}", key.key)),
                "`{}` must be read: {error}",
                key.key
            );
        }
    }
}

#[cfg(test)]
mod cancellation_payload_tests {
    #[test]
    fn cancellation_is_one_explicit_action() {
        use serde_json::json;
        assert!(super::validate_cancel_payload(&json!({"cancel": true})).is_ok());
        for payload in [
            json!({"cancel":false}),
            json!({"cancel":null}),
            json!({"cancel":"true"}),
            json!({"cancel":true,"after":[]}),
            json!({"cancel":true,"agent":"builder"}),
            json!({"cancel":true,"release":true}),
        ] {
            assert!(
                super::validate_cancel_payload(&payload).is_err(),
                "{payload}"
            );
        }
    }
}
