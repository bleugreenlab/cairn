use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::route_feedback::{
    self as feedback, NewRouteFeedback, RouteFeedbackRow,
};
use cairn_core_base::storage::{route_state, FactRow, LocalDb, RouteFiringRecord};
use cairn_uri::{build_thread_uri, parse_uri, CairnResource};
use serde_json::Value;

use super::decisions::decisions;
use super::engagement::project_id;
use super::readback::{journaled_payload, no_routing_to_label, rows_for};
use super::{current_routes, feedback_firings};

#[derive(Debug, Clone, PartialEq)]
pub enum Labeller {
    Thread { uri: String, project_key: String },
    Operator { principal_json: String },
}

impl Labeller {
    fn thread_uri(&self) -> Option<&str> {
        match self {
            Labeller::Thread { uri, .. } => Some(uri),
            Labeller::Operator { .. } => None,
        }
    }

    fn labelled_by(&self) -> String {
        match self {
            Labeller::Thread { uri, .. } => uri.clone(),
            Labeller::Operator { principal_json } => principal_json.clone(),
        }
    }
}

const RUN_LESS_LABEL_REFUSAL: &str = "Refused: this request speaks for no run and carries no operator credential, so it cannot label a decision routing. A chartered thread labels its own routings; the operator labels them from the desktop.";

pub async fn labeller(
    orch: &Orchestrator,
    request: &cairn_core::internal::callback::types::McpCallbackRequest,
) -> Result<Labeller, String> {
    if request.is_desktop_operator() {
        let origin = cairn_core::routes::installation_machine_origin(orch)?;
        return Ok(Labeller::Operator {
            principal_json: serde_json::to_string(&origin.author)
                .map_err(|error| error.to_string())?,
        });
    }
    if request.run_id.as_deref().is_none_or(str::is_empty) || request.speaks_for_no_run() {
        return Err(RUN_LESS_LABEL_REFUSAL.to_string());
    }
    let agent = cairn_core_base::run_context::authenticated_agent(&orch.db, request)
        .await
        .map_err(|error| {
            format!("Only a chartered thread or the operator can label a decision routing, and this write's run could not be resolved: {error}")
        })?;
    match parse_uri(&agent.home)
        .as_ref()
        .and_then(cairn_uri::thread_root)
    {
        Some((project, _)) => Ok(Labeller::Thread {
            uri: cairn_uri::canonicalize_uri_identity(&agent.home),
            project_key: project,
        }),
        None => Err(format!(
            "Only a chartered thread can label a decision routing; this write came from {}, which is a task or node, not a thread.",
            agent.home
        )),
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct LabelPayload {
    pub event: Value,
    pub verdict: String,
    pub to: Option<String>,
    pub note: Option<String>,
}

fn optional_text(payload: &Value, key: &str) -> Result<Option<String>, String> {
    match payload.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) if text.trim().is_empty() => Ok(None),
        Some(Value::String(text)) => Ok(Some(text.trim().to_string())),
        Some(_) => Err(format!("payload.{key} must be a string.")),
    }
}

impl LabelPayload {
    pub fn parse(payload: &Value) -> Result<Self, String> {
        let verdict = optional_text(payload, "verdict")?
            .ok_or("payload.verdict is required: not_mine or reroute.")?;
        let to = optional_text(payload, "to")?;
        match (verdict.as_str(), &to) {
            ("not_mine", Some(_)) => {
                return Err("payload.to is refused with verdict not_mine: not_mine disowns the delivery without naming an owner; use verdict reroute to name the thread that owns it.".into())
            }
            ("reroute", None) => {
                return Err("payload.to is required with verdict reroute: name the chartered thread that owns the message.".into())
            }
            ("not_mine" | "reroute", _) => {}
            (other, _) => {
                return Err(format!(
                    "payload.verdict '{other}' is not a verdict; use not_mine or reroute."
                ))
            }
        }
        Ok(Self {
            event: payload.get("event").cloned().unwrap_or(Value::Null),
            verdict,
            to,
            note: optional_text(payload, "note")?,
        })
    }
}

fn event_id(event: &Value) -> Result<(i64, Option<String>), String> {
    let refused = || {
        format!(
            "payload.event must be an event URI (cairn://p/PROJECT/events/ID) or its id; got {event}."
        )
    };
    match event {
        Value::Number(number) => number
            .as_i64()
            .filter(|id| *id > 0)
            .map(|id| (id, None))
            .ok_or_else(refused),
        Value::String(text) => {
            let text = text.trim();
            if let Ok(id) = text.parse::<i64>() {
                return (id > 0).then_some((id, None)).ok_or_else(refused);
            }
            match parse_uri(text) {
                Some(CairnResource::ProjectEvent { project, id }) => Ok((id, Some(project))),
                Some(CairnResource::WorkspaceEvent { .. }) => Err(
                    "Project-less event URIs cannot be labelled: feedback requires a project."
                        .into(),
                ),
                _ => Err(refused()),
            }
        }
        _ => Err(refused()),
    }
}

async fn labelled_fact(
    orch: &Orchestrator,
    project: &str,
    labeller: &Labeller,
    event: &Value,
) -> Result<(FactRow, String), String> {
    let (id, named_project) = event_id(event)?;
    let uri_named = match &named_project {
        Some(project) => crate::fact_row_uri(Some(project), id),
        None => format!("event {id}"),
    };
    let fact = cairn_core_base::storage::get_fact(&orch.db.local, id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("{uri_named} is not in this runner's event log."))?;
    let project_key = crate::project_key(orch, &fact).await.ok_or_else(|| {
        format!("{uri_named} belongs to no project, so it has no routing to label.")
    })?;
    if !project.eq_ignore_ascii_case(&project_key) {
        return Err(format!(
            "Event {id} belongs to project {project_key}, not writer project {project}."
        ));
    }
    if let Some(named) = named_project.filter(|named| !named.eq_ignore_ascii_case(&project_key)) {
        return Err(format!(
            "{uri_named} names project {named}, but event {id} belongs to project {project_key}."
        ));
    }
    if let Labeller::Thread {
        project_key: own, ..
    } = labeller
    {
        if !own.eq_ignore_ascii_case(&project_key) {
            return Err(format!(
                "Event {id} belongs to project {project_key}; a thread of project {own} cannot label it."
            ));
        }
    }
    if !matches!(
        fact.route_state.as_str(),
        route_state::RUNNING | route_state::DONE | route_state::FAILED | route_state::INTERRUPTED
    ) {
        return Err(format!(
            "{uri_named} was not dispatched by a decision route (state {}).",
            fact.route_state
        ));
    }
    Ok((fact, project_key))
}

async fn reroute_target(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    to: &str,
    labeller: &Labeller,
) -> Result<(String, String), String> {
    let parsed = parse_uri(to);
    let Some((project, home)) = parsed.as_ref().and_then(cairn_uri::thread_root) else {
        return Err(
            if parsed
                .as_ref()
                .and_then(cairn_uri::thread_home_path)
                .is_some()
            {
                format!("payload.to must name a thread itself, not one of its tasks; got {to}.")
            } else {
                format!(
                    "payload.to must be a thread URI such as cairn://p/{project_key}/t/THREAD; got {to}."
                )
            },
        );
    };
    if !project.eq_ignore_ascii_case(project_key) {
        return Err(format!(
            "payload.to names a thread of project {project}, but the event belongs to project {project_key}."
        ));
    }
    let uri = build_thread_uri(project_key, &home);
    if labeller.thread_uri() == Some(uri.as_str()) {
        return Err(format!(
            "A thread cannot re-route a message to itself; {uri} is the labelling thread."
        ));
    }
    let thread = cairn_core_base::threads::queries::by_home(db, project_id, &home)
        .await
        .map_err(|_| format!("{uri} is not a thread of project {project_key}."))?;
    if let Some(reason) = crate::decision::unroutable_reason(&thread) {
        return Err(reason.refusal(&uri));
    }
    Ok((thread.id, uri))
}

fn original_citations(firings: &[RouteFiringRecord], row: &RouteFeedbackRow) -> String {
    if let Some(decision) = decisions(firings).into_iter().find(|d| {
        d.route_id == row.route_id
            && d.decision_node == row.decision_node
            && d.question == row.question
            && !d.citations.is_empty()
    }) {
        return decision.citations.join(", ");
    }
    format!(
        "{} ({}, {}, rev {})",
        row.pick.as_deref().unwrap_or("no pick"),
        row.probability
            .map(|p| p.to_string())
            .unwrap_or_else(|| "-".into()),
        row.measured_by.as_deref().unwrap_or("-"),
        row.revision.as_deref().unwrap_or("-")
    )
}

pub async fn apply_label(
    orch: &Orchestrator,
    request: &cairn_core::internal::callback::types::McpCallbackRequest,
    project: &str,
    labeller: &Labeller,
    payload: &LabelPayload,
    dry_run: bool,
) -> Result<String, String> {
    let local = &orch.db.local;
    let now = orch.services.clock.now();
    let (fact, project_key) = labelled_fact(orch, project, labeller, &payload.event).await?;
    let event = crate::fact_row_uri(Some(&project_key), fact.id);
    let db = orch.db.for_project(&project_key).await;
    let project_id = project_id(&db, &project_key)
        .await?
        .ok_or_else(|| format!("Project {project_key} no longer exists."))?;
    let target = match payload.to.as_deref() {
        Some(to) => Some(reroute_target(&db, &project_id, &project_key, to, labeller).await?),
        None => None,
    };
    let raw = cairn_core_base::storage::list_firings_for_fact(local, fact.id)
        .await
        .map_err(|e| e.to_string())?;
    let routes = current_routes(orch, &fact, now).await?;
    let firings = feedback_firings(raw, &fact, &routes);
    let existing = feedback::list(
        local,
        &feedback::RouteFeedbackFilter {
            project_key: Some(project_key.clone()),
            event_id: Some(fact.id),
            ..Default::default()
        },
        0,
        None,
    )
    .await
    .map_err(|e| e.to_string())?;
    let produced = rows_for(&project_key, &fact, &firings, &routes, now);
    if produced.is_empty() && existing.is_empty() {
        return Err(no_routing_to_label(&event, &fact));
    }
    let own_delivery = labeller.thread_uri().is_some_and(|uri| {
        existing
            .iter()
            .any(|r| r.recipient_thread.as_deref() == Some(uri))
            || produced
                .iter()
                .any(|r| r.recipient_thread.as_deref() == Some(uri))
    });
    if !own_delivery && payload.verdict == "not_mine" {
        return Err(format!("Nothing to disown: {event} was not delivered to {}, so not_mine has no delivery to label. To record where it ended up, write verdict reroute with to naming the thread that handled it.", labeller.thread_uri().unwrap_or("the operator")));
    }
    let recipient = if own_delivery {
        labeller.thread_uri()
    } else {
        None
    };
    let side = recipient.unwrap_or("the refused side");
    let mut selected: Vec<_> = existing
        .iter()
        .filter(|r| r.recipient_thread.as_deref() == recipient)
        .cloned()
        .collect();
    let delivers = own_delivery
        && target.as_ref().is_some_and(|(_, uri)| {
            !selected
                .iter()
                .any(|r| r.reroute_to.as_deref() == Some(uri))
        });
    if dry_run {
        return Ok(format!(
            "Would label {event} for {side}: {}{}.",
            payload.verdict,
            if delivers {
                "; would deliver the original message"
            } else {
                ""
            }
        ));
    }
    for mut row in produced {
        if !own_delivery {
            row.recipient_thread = None;
        }
        if row.recipient_thread.as_deref() != recipient {
            continue;
        }
        let stored = feedback::ensure(local, row)
            .await
            .map_err(|e| e.to_string())?;
        if !selected.iter().any(|r| r.id == stored.id) {
            selected.push(stored);
        }
    }
    if !own_delivery {
        for retained in &existing {
            let row = feedback::ensure(
                local,
                NewRouteFeedback {
                    project_key: retained.project_key.clone(),
                    event_id: retained.event_id,
                    route_id: retained.route_id.clone(),
                    decision_node: retained.decision_node.clone(),
                    question: retained.question.clone(),
                    question_text: retained.question_text.clone(),
                    source: retained.source.clone(),
                    recipient_thread: None,
                    outcome: retained.outcome.clone(),
                    pick: retained.pick.clone(),
                    probability: retained.probability,
                    measured_by: retained.measured_by.clone(),
                    revision: retained.revision.clone(),
                    picks_json: retained.picks_json.clone(),
                    addresses_from: retained.addresses_from.clone(),
                    event_at: retained.event_at,
                    swept_at: now,
                },
            )
            .await
            .map_err(|e| e.to_string())?;
            if !selected.iter().any(|r| r.id == row.id) {
                selected.push(row);
            }
        }
    }
    if selected.is_empty() {
        return Err(format!(
            "{event} has no surviving decision snapshot to label."
        ));
    }
    let mut delivered = String::new();
    if delivers {
        if let (Some((target_id, target_uri)), Some(from), Some(row)) =
            (&target, labeller.thread_uri(), selected.first())
        {
            let original = match journaled_payload(&firings, &row.route_id, from) {
                Some(payload) => Ok(payload),
                None => cairn_core::routes::log::hydrate(orch, &fact)
                    .await
                    .map(|hydrated| {
                        hydrated
                            .fact
                            .fields
                            .get("text")
                            .or_else(|| hydrated.fact.fields.get("body"))
                            .and_then(Value::as_str)
                            .map(str::to_owned)
                            .or(hydrated.fact.summary)
                            .unwrap_or_else(|| fact.record_ref.clone())
                    }),
            };
            match original {
                Ok(text) => {
                    let attribution = if row.decision_node.is_empty() && row.question.is_empty() {
                        format!("Route delivery: {}", row.route_id)
                    } else {
                        format!("Decision: {}", original_citations(&firings, row))
                    };
                    let body = format!("Re-routed from {from} (event {event}): originally {attribution}\n\n{text}");
                    cairn_core::messages::send::append_thread_message(orch, request, &project_key, target_id, &body).await?;
                    delivered = format!(" Delivered the original message to {target_uri}.");
                }
                Err(error) => delivered = format!(" The original record could not be hydrated ({error}), so nothing was delivered to {target_uri}."),
            }
        }
    }
    feedback::set_labels(
        local,
        selected.iter().map(|row| row.id).collect(),
        feedback::RouteLabel {
            verdict: payload.verdict.clone(),
            reroute_to: target.as_ref().map(|(_, uri)| uri.clone()),
            note: payload.note.clone(),
            labelled_by: labeller.labelled_by(),
            labelled_at: now,
        },
    )
    .await
    .map_err(|e| e.to_string())?;
    Ok(format!(
        "Labelled {event} for {side}: {}.{delivered}",
        payload.verdict
    ))
}
