use super::super::build_failure;
use super::append_payload;
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_core::tenets::{Amendment, Proposal, Proposer, TenetOrigin, TenetStatus};
use cairn_uri::{build_project_tenets_uri, CairnResource};

const PATCH_KEYS: &[&str] = &[
    "withdraw",
    "retire",
    "dismiss",
    "statement",
    "rationale",
    "addition",
    "reason",
    "verdict",
    "comment",
    "parent",
    "root",
    "governs",
    "boundary_with",
    "reviewed",
];

const AMEND_KEYS: &[&str] = &["statement", "rationale", "addition"];

fn structure(
    index: usize,
    item: &ChangeItem,
    project: &str,
    payload: &serde_json::Value,
) -> ResourceMutationResult<cairn_core::tenets::Structure> {
    cairn_core::tenets::parse_structure(payload, project, "payload.")
        .map_err(|error| build_failure(index, item, error))
}

fn structure_note(payload: &serde_json::Value) -> Option<String> {
    let named: serde_json::Map<String, serde_json::Value> = cairn_core::tenets::STRUCTURE_KEYS
        .iter()
        .filter_map(|key| {
            payload
                .get(*key)
                .map(|value| (key.to_string(), value.clone()))
        })
        .collect();
    (!named.is_empty()).then(|| serde_json::Value::Object(named).to_string())
}

fn placement_summary(structure: &cairn_core::tenets::Structure) -> String {
    let mut parts = Vec::new();
    match (structure.parent, structure.root) {
        (Some(Some(parent)), _) => parts.push(format!("filed under #{parent}")),
        (_, Some(true)) => parts.push("proposed as a Root".to_string()),
        _ => {}
    }
    if let Some(governs) = structure.governs.as_ref().filter(|list| !list.is_empty()) {
        parts.push(format!(
            "governs {}",
            governs
                .iter()
                .map(cairn_core::tenets::Governs::label)
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    if let Some(list) = structure
        .boundary_with
        .as_ref()
        .filter(|list| !list.is_empty())
    {
        parts.push(format!(
            "balances {}",
            list.iter()
                .map(|boundary| format!("#{}", boundary.number))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    if parts.is_empty() {
        String::new()
    } else {
        format!(" It is {}.", parts.join("; "))
    }
}

#[allow(clippy::too_many_arguments)]
async fn place(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    project: &str,
    key: &str,
    payload: &serde_json::Value,
) -> ResourceMutationResult<String> {
    let structure = structure(index, item, project, payload)?;
    let reviewed = match payload.get("reviewed") {
        None | Some(serde_json::Value::Null) => false,
        Some(serde_json::Value::Bool(true)) => true,
        Some(_) => {
            return Err(build_failure(
                index,
                item,
                "payload.reviewed must be true: the tenet still holds after its parent changed",
            ))
        }
    };
    let reason = match payload.get("reason") {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(reason)) => Some(reason.clone()),
        Some(_) => {
            return Err(build_failure(
                index,
                item,
                "payload.reason must be a string",
            ))
        }
    };
    if dry_run {
        return Ok(format!(
            "Would place or annotate tenet {}/{key}",
            build_project_tenets_uri(project)
        ));
    }
    let (proposer, db, project_id) = proposer(orch, request, project, index, item).await?;
    let number = tenet_number(&db, &project_id, key, index, item).await?;
    let done = cairn_core::tenets::restructure(
        &db,
        orch.services.emitter.as_ref(),
        orch.services.clock.now(),
        &project_id,
        number,
        &proposer.thread_id,
        &proposer.principal,
        cairn_core::tenets::Restructure {
            structure,
            reviewed,
            reason,
        },
    )
    .await
    .map_err(|error| build_failure(index, item, error))?;
    let uri = cairn_core::tenets::tenet_uri(project, number);
    let mut parts = Vec::new();
    if !done.applied.is_empty() {
        parts.push(format!("Tenet {uri}: {}", done.applied.join("; ")));
    }
    if let Some((revision, root)) = done.awaiting_root {
        parts.push(format!(
            "Asked the operator to {} tenet {uri} (revision {revision}); its place stands until he answers",
            if root { "make a Root of" } else { "retire as a Root" }
        ));
    }
    Ok(format!("{}.", parts.join(". ")))
}

#[allow(clippy::too_many_arguments)]
async fn retire(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    project: &str,
    key: &str,
    payload: &serde_json::Value,
) -> ResourceMutationResult<String> {
    if payload.get("retire").and_then(|value| value.as_bool()) != Some(true) {
        return Err(build_failure(
            index,
            item,
            "payload.retire must be true: it asks the operator to end the tenet",
        ));
    }
    let reason = match payload.get("reason") {
        None | Some(serde_json::Value::Null) => "",
        Some(serde_json::Value::String(reason)) => reason.as_str(),
        Some(_) => {
            return Err(build_failure(
                index,
                item,
                "payload.reason must be a string",
            ))
        }
    };
    if dry_run {
        return Ok(format!(
            "Would ask the operator to retire tenet {}/{key}",
            build_project_tenets_uri(project)
        ));
    }
    let (proposer, db, project_id) = proposer(orch, request, project, index, item).await?;
    let number = tenet_number(&db, &project_id, key, index, item).await?;
    let revision = cairn_core::tenets::propose_retirement(
        &db,
        orch.services.emitter.as_ref(),
        orch.services.clock.now(),
        &project_id,
        number,
        &proposer.thread_id,
        &proposer.principal,
        reason,
    )
    .await
    .map_err(|error| build_failure(index, item, error))?;
    Ok(format!(
        "Asked the operator to retire tenet {} (revision {revision}); it stays in force until he answers.",
        cairn_core::tenets::tenet_uri(project, number)
    ))
}

async fn proposer(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project: &str,
    index: usize,
    item: &ChangeItem,
) -> ResourceMutationResult<(
    Proposer,
    std::sync::Arc<cairn_core_base::storage::LocalDb>,
    String,
)> {
    let agent = cairn_core_base::run_context::authenticated_agent(&orch.db, request)
        .await
        .map_err(|error| {
            build_failure(
                index,
                item,
                format!("proposing or withdrawing a tenet, or dismissing its evidence, is a thread's act and needs its authenticated run: {error}"),
            )
        })?;
    let (principal, _) = agent
        .appearance(orch.services.clock.now())
        .map_err(|error| build_failure(index, item, error))?;
    let db = orch.db.for_project(project).await;
    let proposer = Proposer::for_agent(&db, &agent, principal)
        .await
        .map_err(|error| build_failure(index, item, error))?;
    let project_id = cairn_core_base::run_context::project_id_by_key(&db, project)
        .await
        .map_err(|error| build_failure(index, item, error))?;
    if proposer.project_id != project_id {
        return Err(build_failure(
            index,
            item,
            "a thread proposes, withdraws, and dismisses evidence on tenets in its own project only",
        ));
    }
    Ok((proposer, db, project_id))
}

fn proposal(
    index: usize,
    item: &ChangeItem,
    payload: &serde_json::Value,
) -> ResourceMutationResult<Proposal> {
    let statement = payload
        .get("statement")
        .and_then(|value| value.as_str())
        .ok_or_else(|| {
            build_failure(
                index,
                item,
                "payload.statement must be a string: one sentence of how the project does things, for the operator to answer yes or no",
            )
        })?;
    let rationale = match payload.get("rationale") {
        None | Some(serde_json::Value::Null) => None,
        Some(value) => Some(
            value
                .as_str()
                .ok_or_else(|| {
                    build_failure(
                        index,
                        item,
                        "payload.rationale must be a string: why, the alternatives ruled out, and the canonical URIs where it was argued",
                    )
                })?
                .to_string(),
        ),
    };
    const SUPERSEDES_SHAPE: &str =
        "payload.supersedes must be a tenet number or a list of tenet numbers";
    let number = |value: &serde_json::Value| {
        value
            .as_i64()
            .filter(|number| *number > 0)
            .ok_or_else(|| build_failure(index, item, SUPERSEDES_SHAPE))
    };
    let supersedes = match payload.get("supersedes") {
        None | Some(serde_json::Value::Null) => Vec::new(),
        Some(serde_json::Value::Array(values)) => {
            values.iter().map(number).collect::<Result<Vec<_>, _>>()?
        }
        Some(value) => vec![number(value)?],
    };
    Ok(Proposal {
        statement: statement.to_string(),
        rationale,
        supersedes,
        origin: TenetOrigin::Standing,
    })
}

fn dismissal(
    index: usize,
    item: &ChangeItem,
    value: &serde_json::Value,
) -> ResourceMutationResult<cairn_core::tenets::evidence::Dismissal> {
    const SHAPE: &str = "payload.dismiss must be {source, reason}: the evidence row's source URI as the tenet's Evidence section lists it, and why the tenet stands";
    let map = value
        .as_object()
        .ok_or_else(|| build_failure(index, item, SHAPE))?;
    if map.keys().any(|key| key != "source" && key != "reason") {
        return Err(build_failure(index, item, SHAPE));
    }
    let text = |key: &str| {
        map.get(key)
            .and_then(|value| value.as_str())
            .map(str::to_string)
            .ok_or_else(|| build_failure(index, item, SHAPE))
    };
    Ok(cairn_core::tenets::evidence::Dismissal {
        source_uri: text("source")?,
        reason: text("reason")?,
    })
}

async fn tenet_number(
    db: &cairn_core_base::storage::LocalDb,
    project_id: &str,
    key: &str,
    index: usize,
    item: &ChangeItem,
) -> ResourceMutationResult<i64> {
    cairn_core::tenets::resolve_number(db, project_id, key)
        .await
        .map_err(|error| build_failure(index, item, error))?
        .ok_or_else(|| build_failure(index, item, format!("no tenet `{key}` in this project")))
}

#[allow(clippy::too_many_arguments)]
async fn dismiss(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    project: &str,
    key: &str,
    value: &serde_json::Value,
) -> ResourceMutationResult<String> {
    let dismissal = dismissal(index, item, value)?;
    if dry_run {
        return Ok(format!(
            "Would dismiss the evidence from {} on tenet {}/{key}",
            dismissal.source_uri.trim(),
            build_project_tenets_uri(project)
        ));
    }
    let (proposer, db, project_id) = proposer(orch, request, project, index, item).await?;
    let number = tenet_number(&db, &project_id, key, index, item).await?;
    let dismissed = cairn_core::tenets::evidence::dismiss(
        &db,
        orch.services.emitter.as_ref(),
        orch.services.clock.now(),
        &project_id,
        number,
        &proposer.thread_id,
        dismissal,
    )
    .await
    .map_err(|error| build_failure(index, item, error))?;
    let effect = match (dismissed.sign.as_str(), dismissed.already_counted) {
        ("contradicts", false) => "it no longer counts toward a contradiction wake",
        ("contradicts", true) | ("retires", true) => {
            "the wake that already counted it stands; it counts toward no later one"
        }
        ("retires", false) => "it no longer wakes the proposing thread",
        _ => "it carried no wake weight; the dismissal records that the judge misread",
    };
    Ok(format!(
        "Dismissed the {} evidence from {} on tenet {}: it stays on the record with your reason, and {effect}.",
        dismissed.sign,
        dismissed.source_uri,
        cairn_core::tenets::tenet_uri(project, dismissed.number)
    ))
}

fn amendment(
    index: usize,
    item: &ChangeItem,
    payload: &serde_json::Value,
) -> ResourceMutationResult<Amendment> {
    let text = |key: &str| -> ResourceMutationResult<Option<String>> {
        match payload.get(key) {
            None | Some(serde_json::Value::Null) => Ok(None),
            Some(value) => value
                .as_str()
                .map(|text| Some(text.to_string()))
                .ok_or_else(|| {
                    build_failure(
                        index,
                        item,
                        format!(
                            "payload.{key} must be a string; amend a tenet with {}",
                            cairn_core::tenets::AMEND_KEYS
                        ),
                    )
                }),
        }
    };
    Ok(Amendment {
        statement: text("statement")?,
        rationale: text("rationale")?,
        addition: text("addition")?,
        reason: text("reason")?.unwrap_or_default(),
    })
}

fn amended_summary(uri: &str, amended: &cairn_core::tenets::Amended) -> String {
    let mut parts = Vec::new();
    if let Some(revision) = amended.applied {
        parts.push(match (amended.status, amended.reworded) {
            (TenetStatus::Proposed, true) => format!(
                "Reworded pending tenet {uri} in place (revision {revision}); the operator answers the wording as it now reads"
            ),
            (TenetStatus::Proposed, false) => format!(
                "Amended the rationale of pending tenet {uri} (revision {revision})"
            ),
            _ => format!(
                "Amended the rationale of tenet {uri} (revision {revision}); no verdict needed"
            ),
        });
    }
    if let Some(revision) = amended.awaiting {
        let mut opened = format!(
            "Opened a rewording of approved tenet {uri} for the operator (revision {revision}); the approved wording stays in force until he answers"
        );
        if let Some(replaced) = amended.replaced {
            opened.push_str(&format!(
                ". It replaces the rewording at revision {replaced}, now withdrawn"
            ));
        }
        parts.push(opened);
    }
    format!(
        "{}. Every earlier revision stays readable at {uri}?revision=N.",
        parts.join(". ")
    )
}

#[allow(clippy::too_many_arguments)]
async fn amend(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    project: &str,
    key: &str,
    payload: &serde_json::Value,
) -> ResourceMutationResult<String> {
    let amendment = amendment(index, item, payload)?;
    if dry_run {
        return Ok(format!(
            "Would amend tenet {}/{key}",
            build_project_tenets_uri(project)
        ));
    }
    let db = orch.db.for_project(project).await;
    let project_id = cairn_core_base::run_context::project_id_by_key(&db, project)
        .await
        .map_err(|error| build_failure(index, item, error))?;
    let number = tenet_number(&db, &project_id, key, index, item).await?;
    let (proposer, db, project_id) = match proposer(orch, request, project, index, item).await {
        Ok(found) => found,
        Err(_) => {
            let proposing = cairn_core::tenets::get(&db, &project_id, number)
                .await
                .ok()
                .flatten()
                .map(|view| view.proposing_thread)
                .unwrap_or_else(|| "its proposing thread".into());
            return Err(build_failure(
                index,
                item,
                cairn_core::tenets::amend_non_proposer_refusal(number, &proposing),
            ));
        }
    };
    let amended = cairn_core::tenets::amend(
        &db,
        orch.services.emitter.as_ref(),
        orch.services.clock.now(),
        &project_id,
        number,
        &proposer.thread_id,
        &proposer.principal,
        amendment,
    )
    .await
    .map_err(|error| build_failure(index, item, error))?;
    Ok(amended_summary(
        &cairn_core::tenets::tenet_uri(project, number),
        &amended,
    ))
}

fn verdict_refusal(project: &str, key: &str) -> String {
    format!(
        "{} (tenet {}/{key})",
        cairn_core::tenets::AGENT_VERDICT_REFUSAL,
        build_project_tenets_uri(project)
    )
}

pub(super) fn retired_shape_refusal(resource: &CairnResource, item: &ChangeItem) -> Option<String> {
    if !matches!(resource, CairnResource::ProjectTenets { .. }) || item.mode != ChangeMode::Append {
        return None;
    }
    let payload = item.payload.as_ref()?.as_object()?;
    (payload.contains_key("question") || payload.contains_key("options"))
        .then(|| cairn_core::tenets::retired_proposal_shape_refusal("payload."))
}

pub(super) fn edit_refusal(resource: &CairnResource, item: &ChangeItem) -> Option<String> {
    if !matches!(resource, CairnResource::ProjectTenet { .. }) {
        return None;
    }
    match item.mode {
        ChangeMode::Append => None,
        ChangeMode::Patch => {
            let map = item.payload.as_ref()?.as_object()?;
            if map.contains_key("erratum") {
                return Some(cairn_core::tenets::ERRATUM_REFUSAL.to_string());
            }
            let unknown: Vec<String> = map
                .keys()
                .filter(|key| !PATCH_KEYS.contains(&key.as_str()))
                .cloned()
                .collect();
            (!unknown.is_empty()).then(|| cairn_core::tenets::unknown_keys_refusal(&unknown))
        }
        _ => Some(cairn_core::tenets::WHOLE_TENET_REFUSAL.to_string()),
    }
}

#[allow(clippy::too_many_arguments)]
async fn proposal_to_parent(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    project: &str,
    line: &super::threads::ReportingLine,
    proposal: &Proposal,
    placement: Option<String>,
    applied_data: &mut Option<serde_json::Value>,
) -> ResourceMutationResult<String> {
    let tenets = build_project_tenets_uri(project);
    if dry_run {
        return Ok(format!(
            "Would send this proposal to your parent {} as a message; no tenet would be proposed.",
            line.parent
        ));
    }
    let mut message = format!(
        "Tenet proposal from your child thread {}, delivered to you instead of proposed (tenet 1510): a child's parent proposes the tenets it wants. No tenet was proposed. If you agree, propose it under your own authority by appending {{statement, rationale, supersedes}} to {tenets}.\n\nStatement: {}",
        line.child,
        proposal.statement.trim()
    );
    if let Some(rationale) = proposal.rationale.as_deref() {
        message.push_str(&format!("\n\nRationale: {}", rationale.trim()));
    }
    if !proposal.supersedes.is_empty() {
        let named: Vec<String> = proposal
            .supersedes
            .iter()
            .map(|number| format!("{tenets}/{number}"))
            .collect();
        message.push_str(&format!("\n\nSupersedes: {}", named.join(", ")));
    }
    if let Some(placement) = placement {
        message.push_str(&format!("\n\nPlacement and annotations: {placement}"));
    }
    let uri = line
        .send_to_parent(orch, request, &message)
        .await
        .map_err(|error| build_failure(index, item, error))?;
    *applied_data = Some(serde_json::json!({ "message": uri }));
    Ok(format!(
        "Sent proposal to parent; no tenet was proposed. {uri} carries it to {}, which proposes it under its own authority if it agrees.",
        line.parent
    ))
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
        (CairnResource::ProjectTenets { project }, ChangeMode::Append) => {
            let payload = append_payload(index, item)?;
            let proposal = proposal(index, item, payload)?;
            let structure = structure(index, item, project, payload)?;
            if let Some(line) = super::threads::child_reporting_line(orch, request)
                .await
                .map_err(|error| build_failure(index, item, error))?
            {
                return proposal_to_parent(
                    orch,
                    request,
                    index,
                    item,
                    dry_run,
                    project,
                    &line,
                    &proposal,
                    structure_note(payload),
                    applied_data,
                )
                .await
                .map(Some);
            }
            if dry_run {
                format!("Would propose tenet: {}", proposal.statement.trim())
            } else {
                let placed = placement_summary(&structure);
                let (proposer, db, _) = proposer(orch, request, project, index, item).await?;
                let tenet = cairn_core::tenets::propose_structured(
                    &db,
                    orch.services.emitter.as_ref(),
                    orch.services.clock.now(),
                    &proposer,
                    proposal,
                    structure,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                let uri = cairn_core::tenets::tenet_uri(project, tenet.number);
                *applied_data = Some(serde_json::json!({ "tenet": uri }));
                format!(
                    "Proposed tenet {uri}: it awaits the operator's verdict. A pending proposal blocks only what it gates.{placed}"
                )
            }
        }
        (CairnResource::ProjectTenet { project, key }, ChangeMode::Patch) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| build_failure(index, item, "mode=patch requires payload"))?;
            if payload.get("verdict").is_some() {
                return Err(build_failure(index, item, verdict_refusal(project, key)));
            }
            let places = cairn_core::tenets::has_structure_keys(payload)
                || payload.get("reviewed").is_some();
            let retires = payload.get("retire").is_some();
            let amends = AMEND_KEYS.iter().any(|key| payload.get(*key).is_some())
                || (!places && !retires && payload.get("reason").is_some());
            let acts = ["withdraw", "dismiss", "retire"]
                .into_iter()
                .filter(|act| payload.get(*act).is_some())
                .count()
                + usize::from(amends)
                + usize::from(places);
            if acts > 1 {
                return Err(build_failure(
                    index,
                    item,
                    "withdraw, dismiss, retire, an amendment, and placement (`parent`, `root`, `governs`, `boundary_with`, `reviewed`) are separate acts; send each in its own patch",
                ));
            }
            if retires {
                let summary =
                    retire(orch, request, index, item, dry_run, project, key, payload).await?;
                return Ok(Some(summary));
            }
            if places {
                let summary =
                    place(orch, request, index, item, dry_run, project, key, payload).await?;
                return Ok(Some(summary));
            }
            if amends {
                let summary =
                    amend(orch, request, index, item, dry_run, project, key, payload).await?;
                return Ok(Some(summary));
            }
            if let Some(value) = payload.get("dismiss") {
                let summary =
                    dismiss(orch, request, index, item, dry_run, project, key, value).await?;
                return Ok(Some(summary));
            }
            if payload.get("withdraw").and_then(|value| value.as_bool()) != Some(true) {
                return Err(build_failure(
                    index,
                    item,
                    format!(
                        "payload.withdraw must be true, payload.dismiss {{source, reason}} names an evidence row that misreads the work, payload.retire with a reason asks the operator to end the tenet, or the patch amends the tenet with {}",
                        cairn_core::tenets::AMEND_KEYS
                    ),
                ));
            }
            if dry_run {
                format!(
                    "Would withdraw tenet {}/{key}",
                    build_project_tenets_uri(project)
                )
            } else {
                let (proposer, db, project_id) =
                    proposer(orch, request, project, index, item).await?;
                let number = tenet_number(&db, &project_id, key, index, item).await?;
                let withdrawal = cairn_core::tenets::withdraw(
                    &db,
                    orch.services.emitter.as_ref(),
                    orch.services.clock.now(),
                    &project_id,
                    number,
                    &proposer.thread_id,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                let uri = cairn_core::tenets::tenet_uri(project, withdrawal.tenet.number);
                match withdrawal.rewording {
                    Some(revision) if withdrawal.retirement => format!(
                        "Withdrew the retirement of tenet {uri} (revision {revision}); the tenet stays in force."
                    ),
                    Some(revision) => format!(
                        "Withdrew the rewording of tenet {uri} (revision {revision}); the approved wording stands."
                    ),
                    None => {
                        debug_assert_eq!(withdrawal.tenet.status, TenetStatus::Withdrawn);
                        format!("Withdrew tenet {uri}. To ask again, propose a new tenet.")
                    }
                }
            }
        }
        _ => return Ok(None),
    };
    Ok(Some(summary))
}
