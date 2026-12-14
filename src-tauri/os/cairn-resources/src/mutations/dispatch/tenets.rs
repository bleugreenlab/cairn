//! Tenet mutations: a thread proposes, amends its tenet in place, withdraws a
//! pending proposal or rewording, and dismisses evidence that misreads the
//! work; nothing here answers.
//!
//! A resource write carries no verified operator credential, and a request
//! with no run identity is indistinguishable from an agent shell that dropped
//! its own, so the verdict form is refused to every caller of this surface.
//! The operator answers through the desktop's authenticated invoke path, which
//! calls [`cairn_core::tenets::answer`] with the principal it verified.

use super::super::build_failure;
use super::append_payload;
use cairn_core::internal::mcp::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_core::tenets::{Amendment, Proposal, Proposer, TenetOrigin, TenetStatus};
use cairn_uri::{build_project_tenets_uri, CairnResource};

/// Payload keys a tenet patch may carry. Anything else is refused naming the
/// keys an amendment takes, rather than as a bare unknown key.
const PATCH_KEYS: &[&str] = &[
    "withdraw",
    "dismiss",
    "statement",
    "rationale",
    "addition",
    "reason",
    "verdict",
    "comment",
];

/// The keys of an amendment.
const AMEND_KEYS: &[&str] = &["statement", "rationale", "addition", "reason"];

/// The proposing run: its authenticated principal and its thread lineage, in
/// the database that owns `project`.
async fn proposer(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project: &str,
    index: usize,
    item: &ChangeItem,
) -> ResourceMutationResult<(
    Proposer,
    std::sync::Arc<cairn_core::internal::storage::LocalDb>,
    String,
)> {
    let agent = cairn_core::internal::mcp::handlers::run_context::authenticated_agent(&orch.db, request)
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
    let project_id =
        cairn_core::internal::mcp::handlers::run_context::project_id_by_key(&db, project)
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

/// `payload.dismiss` as a dismissal. Whether its reason says anything is the
/// domain's refusal, so every caller hears the same one.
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
    db: &cairn_core::internal::storage::LocalDb,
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

/// The proposing thread's `dismiss` of one evidence row.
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

/// `payload`'s amendment keys, each a string.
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

/// The reply to an amendment, naming what happened.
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

/// The proposing thread's amendment of its tenet. A run that acts for no
/// thread is refused naming the thread that can, as one acting for another
/// thread is.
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
    let project_id =
        cairn_core::internal::mcp::handlers::run_context::project_id_by_key(&db, project)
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

/// The refusal for a proposal in the retired `{question, options}` shape.
/// Runs before the contract gate so the caller hears that a tenet is now a
/// statement, not only that `question` and `options` are unknown keys.
pub(super) fn retired_shape_refusal(resource: &CairnResource, item: &ChangeItem) -> Option<String> {
    if !matches!(resource, CairnResource::ProjectTenets { .. }) || item.mode != ChangeMode::Append {
        return None;
    }
    let payload = item.payload.as_ref()?.as_object()?;
    (payload.contains_key("question") || payload.contains_key("options"))
        .then(|| cairn_core::tenets::retired_proposal_shape_refusal("payload."))
}

/// Why a write to a tenet is neither an act nor an amendment, and what to do
/// instead. Runs before the contract gate so the caller hears how a tenet is
/// changed, not only that it used an unknown key or mode: a replace or delete
/// of the whole tenet, the retired `erratum`, or any other key.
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

/// A child thread's tenet proposal (tenet 1510), validated as any proposal is
/// and then carried to its parent as a message with its statement, rationale
/// and supersedes, from the child's own run. No tenet is proposed: the parent
/// proposes it under its own authority if it agrees, and verdicts stay the
/// operator's. Under tenet 1463 this is the nearest correct act, where a
/// refusal would only make the child send the same message itself.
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
                    applied_data,
                )
                .await
                .map(Some);
            }
            if dry_run {
                format!("Would propose tenet: {}", proposal.statement.trim())
            } else {
                let (proposer, db, _) = proposer(orch, request, project, index, item).await?;
                let tenet = cairn_core::tenets::propose(
                    &db,
                    orch.services.emitter.as_ref(),
                    orch.services.clock.now(),
                    &proposer,
                    proposal,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                let uri = cairn_core::tenets::tenet_uri(project, tenet.number);
                *applied_data = Some(serde_json::json!({ "tenet": uri }));
                format!(
                    "Proposed tenet {uri}: it awaits the operator's verdict. A pending proposal blocks only what it gates."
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
            let amends = AMEND_KEYS.iter().any(|key| payload.get(*key).is_some());
            let acts = ["withdraw", "dismiss"]
                .into_iter()
                .filter(|act| payload.get(*act).is_some())
                .count()
                + usize::from(amends);
            if acts > 1 {
                return Err(build_failure(
                    index,
                    item,
                    "withdraw, dismiss, and an amendment are separate acts; send each in its own patch",
                ));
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
                        "payload.withdraw must be true, payload.dismiss {{source, reason}} names an evidence row that misreads the work, or the patch amends the tenet with {}",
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
