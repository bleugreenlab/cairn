//! Queue acts retain the operator approval boundary and are restricted to the
//! authenticated asking thread's own slice.
use super::super::{build_failure, target_resource_for_request};
use cairn_common::authorization::{
    ActDigest, AuthorityAction, AuthorityDecision, AuthorityMutation, AuthorityPlace,
    AuthorityRequest, AuthorityScope,
};
use cairn_core::authorization::prepare::Prepared;
use cairn_core::internal::authorization::authority_prompt::QueueMoveOwner;
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::execution::queue;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_core::internal::storage::RowExt;
use cairn_uri::CairnResource;

/// The thread asking for a queue act.
pub(crate) struct Asker {
    pub thread_id: String,
    pub thread_name: String,
}

/// Why no thread can ask.
enum NoAsker {
    /// No run, or a page: the write handler's own refusals apply, and the
    /// operator's path is Settings → Queue.
    Unauthenticated,
    /// A run that acts for no thread.
    NoThread,
    /// A project service's run, even one acting for a thread: unattended
    /// code, which the card ("alpha asks") does not describe.
    Service,
}

const NO_THREAD: &str = "Refused: queue acts across threads are a thread's to ask for, and \
     this run acts for no thread. Nothing changed.";

const SERVICE: &str = "Refused: a project service may not ask for queue acts, even acting for \
     a thread. The operator's card says a thread asked, and a grant to that thread does not \
     cover unattended code moving or starting work on a loop. Nothing changed.";

/// Why `request` cannot ask for a queue act as a thread, whichever thread it
/// would resolve to: no run (a page's row write included), or a project
/// service's run.
fn excluded(orch: &Orchestrator, request: &McpCallbackRequest) -> Option<NoAsker> {
    let no_run = request
        .run_id
        .as_deref()
        .filter(|run| !run.is_empty())
        .is_none();
    if no_run || request.row_write_origin().is_some() {
        return Some(NoAsker::Unauthenticated);
    }
    // Checked before the thread resolves: a delegated service run would
    // otherwise resolve to the thread it acts for and match that thread's
    // grant. Excluded on security's ruling (cairn/5942).
    if request
        .run_id
        .as_deref()
        .is_some_and(|run| orch.project_services.runs.get(run).is_some())
    {
        return Some(NoAsker::Service);
    }
    None
}

/// The thread a queue grant would bind for `request`, by id: what holds an
/// `ActingThread` grant when it is revoked (cairn/5998). The same exclusions
/// as [`asker`], then the run's own job's thread.
pub(crate) async fn asking_thread_id(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Option<String> {
    if excluded(orch, request).is_some() {
        return None;
    }
    super::threads::run_thread_id(orch, request).await
}

async fn asker(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project: &str,
) -> Result<Asker, NoAsker> {
    if let Some(refusal) = excluded(orch, request) {
        return Err(refusal);
    }
    super::threads::acting_thread(orch, request, project)
        .await
        .map(|(thread_id, thread_name)| Asker {
            thread_id,
            thread_name,
        })
        .ok_or(NoAsker::NoThread)
}

/// Where a move asks to go.
#[derive(Debug, Clone, PartialEq, Eq)]
enum MoveTo {
    /// A one-based place in the order a queue read shows.
    Position(usize),
    /// `"front"`: the earliest of the thread's own positions that takes no seat.
    Front,
    /// `takeSeat:"<execution or issue>"`: a direct swap with that own running
    /// entry, as written until resolved to its execution id.
    Swap(String),
}

#[derive(Debug, PartialEq, Eq)]
enum Act {
    /// `take_seat` permits the move to cost other entries their seats.
    Move {
        to: MoveTo,
        take_seat: bool,
    },
    Park,
    Unpark,
    Unpin(Vec<String>),
}

impl Act {
    fn verb(&self) -> &'static str {
        match self {
            Act::Move { .. } => "move",
            Act::Park => "park",
            Act::Unpark => "unpark",
            Act::Unpin(_) => "unpin",
        }
    }
}

const EXECUTION_FORMS: &str = "execution takes the execution's URI \
     (cairn://p/PROJECT/N/executions/SEQ), its issue (cairn://p/PROJECT/N or PROJECT/N) when that \
     issue has exactly one execution in the queue, or the execution's id.";

/// How a queue action's `execution` was written. Each form names one
/// execution; only the raw id needs no lookup.
#[derive(Debug, PartialEq, Eq)]
enum Named {
    Id(String),
    Execution {
        project: String,
        number: i32,
        seq: i32,
    },
    Issue {
        project: String,
        number: i32,
    },
}

impl Named {
    fn read(text: &str) -> Result<Self, String> {
        if text.starts_with("cairn:") {
            return match cairn_uri::parse_uri(text) {
                Some(CairnResource::IssueExecution {
                    project,
                    number,
                    exec_seq,
                }) => Ok(Self::Execution {
                    project,
                    number,
                    seq: exec_seq,
                }),
                Some(CairnResource::Issue { project, number }) => {
                    Ok(Self::Issue { project, number })
                }
                _ => Err(format!(
                    "Refused: {text} names no execution; {EXECUTION_FORMS} Nothing changed."
                )),
            };
        }
        // `PROJECT/N`, the short issue reference every reply prints. A raw id
        // never contains a slash.
        if let Some((project, number)) = text.split_once('/') {
            if let Some(number) = number.parse::<i32>().ok().filter(|n| *n > 0) {
                if !project.is_empty() && !project.contains(['/', ':']) {
                    return Ok(Self::Issue {
                        project: cairn_uri::canonical_project(project),
                        number,
                    });
                }
            }
        }
        Ok(Self::Id(text.to_owned()))
    }
}

/// The execution `text` names, and the `Adjusted:` line saying how a form other
/// than the raw id was read. An issue means its one execution in the queue;
/// with none or several there is nothing single to act on, so it is refused.
async fn resolve(
    orch: &Orchestrator,
    state: &queue::QueueState,
    key: &str,
    text: &str,
) -> Result<(String, Option<String>), String> {
    let (project, number, seq) = match Named::read(text)? {
        Named::Id(id) => return Ok((id, None)),
        Named::Execution {
            project,
            number,
            seq,
        } => (project, number, Some(seq)),
        Named::Issue { project, number } => (project, number, None),
    };
    let db = orch.db.for_project(&project).await;
    let project_id =
        cairn_core::internal::callback::run_context::project_id_by_key(&db, &project).await?;
    let executions = db
        .query_all(
            "SELECT e.id, e.seq FROM executions e JOIN issues i ON i.id = e.issue_id
             WHERE i.project_id = ?1 AND i.number = ?2 ORDER BY e.seq",
            (project_id, i64::from(number)),
            |row| Ok((row.text(0)?, row.i64(1)?)),
        )
        .await
        .map_err(|e| e.to_string())?;
    let uri = |seq: i64| cairn_uri::build_issue_execution_uri(&project, number, seq as i32);
    let field = format!("`payload.{key}`");
    if let Some(seq) = seq {
        let (id, _) = executions
            .into_iter()
            .find(|(_, s)| *s == i64::from(seq))
            .ok_or_else(|| {
                format!(
                    "Refused: {} was not found. Nothing changed.",
                    uri(seq.into())
                )
            })?;
        let adjusted = format!("Adjusted: {field} `{text}` \u{2192} execution id `{id}`.");
        return Ok((id, Some(adjusted)));
    }
    let issue = format!("{project}/{number}");
    let queued: Vec<(String, i64)> = executions
        .into_iter()
        .filter(|(id, _)| state.item(id).is_some())
        .collect();
    match queued.as_slice() {
        [(id, seq)] => Ok((
            id.clone(),
            Some(format!(
                "Adjusted: {field} `{text}` \u{2192} `{}` ({issue}'s one execution in the queue).",
                uri(*seq)
            )),
        )),
        [] => Err(format!(
            "Refused: {issue} has no execution in this runner's queue. Nothing changed."
        )),
        several => Err(format!(
            "Refused: {issue} has {} executions in this runner's queue: {}. Name one by its URI. \
             Nothing changed.",
            several.len(),
            several
                .iter()
                .map(|(_, seq)| uri(*seq))
                .collect::<Vec<_>>()
                .join(", ")
        )),
    }
}

/// The address an execution is named by in replies and on the operator's
/// card: its canonical URI, which an agent can recognise and name again.
async fn execution_name(orch: &Orchestrator, id: &str) -> String {
    for db in orch.db.all_dbs().await {
        let found = db
            .query_opt(
                "SELECT p.key, i.number, e.seq FROM executions e
                 JOIN issues i ON i.id = e.issue_id JOIN projects p ON p.id = i.project_id
                 WHERE e.id = ?1",
                (id.to_owned(),),
                |row| Ok((row.text(0)?, row.i64(1)?, row.i64(2)?)),
            )
            .await
            .ok()
            .flatten();
        if let Some((key, number, seq)) = found {
            return cairn_uri::build_issue_execution_uri(&key, number as i32, seq as i32);
        }
    }
    format!("execution {id}")
}

/// An issue as replies name it, `project/number`, wherever it lives.
async fn issue_ref(orch: &Orchestrator, issue_id: &str) -> String {
    for db in orch.db.all_dbs().await {
        let found = db
            .query_opt(
                "SELECT p.key, i.number FROM issues i JOIN projects p ON p.id = i.project_id
                 WHERE i.id = ?1",
                (issue_id.to_owned(),),
                |row| Ok((row.text(0)?, row.i64(1)?)),
            )
            .await
            .ok()
            .flatten();
        if let Some((key, number)) = found {
            return format!("{key}/{number}");
        }
    }
    format!("issue {issue_id}")
}

/// Each seat holder's issue as replies name it.
async fn holder_refs(
    orch: &Orchestrator,
    holders: &[queue::SeatHolder],
) -> Vec<(String, queue::SeatHolder)> {
    let mut out = Vec::with_capacity(holders.len());
    for holder in holders {
        out.push((issue_ref(orch, &holder.issue_id).await, holder.clone()));
    }
    out
}

/// The refusal of a move that would cost other entries their seats: who would
/// pay and what each is doing, the front of the mover's line, and the two ways
/// to take a seat on purpose.
fn seat_refusal(
    issue: &str,
    position: usize,
    holders: &[(String, queue::SeatHolder)],
    front: Option<usize>,
    from: Option<usize>,
) -> String {
    let names: Vec<&str> = holders.iter().map(|(name, _)| name.as_str()).collect();
    let mut text = match holders {
        [(name, holder)] => {
            let mut cost = format!(
                "Nothing moved. Taking position {position} would cost {name} its seat, and it is \
                 {}",
                holder.doing()
            );
            if holder.working() {
                cost.push_str(", so its work would stop at its next safe boundary");
            }
            cost
        }
        _ => {
            let each: Vec<String> = holders
                .iter()
                .map(|(name, holder)| format!("{name} ({})", holder.doing()))
                .collect();
            let mut cost = format!(
                "Nothing moved. Taking position {position} would cost {} their seats",
                queue::and_list(&each)
            );
            if holders.iter().any(|(_, holder)| holder.working()) {
                cost.push_str(", and running work would stop at its next safe boundary");
            }
            cost
        }
    };
    text.push('.');
    match front {
        Some(front) if from == Some(front) => text.push_str(&format!(
            " {issue} is already at position {front}, the front of your line without taking a \
             seat."
        )),
        Some(front) => text.push_str(&format!(
            " To put {issue} first in your line without taking a seat, move it to \
             position:\"front\" (now position {front})."
        )),
        None => {}
    }
    if let Some(first) = names.first() {
        text.push_str(&format!(
            " To take the seat on purpose, send the same move with takeSeat:true, or send \
             takeSeat:\"{first}\" with no position to swap seats with {first} directly."
        ));
    }
    text
}

/// The positions a reply offers after an own move: the front of the line, and
/// what each seat-taking position would cost.
async fn positions_note(orch: &Orchestrator, positions: Option<&queue::SlicePositions>) -> String {
    let Some(positions) = positions else {
        return String::new();
    };
    let mut note = String::new();
    if let Some(front) = positions.front() {
        note.push_str(&format!(
            " Front of your line: position {front} (or name position:\"front\")."
        ));
    }
    let mut paying = Vec::with_capacity(positions.seat_taking.len());
    for taking in &positions.seat_taking {
        let names = holder_refs(orch, &taking.holders)
            .await
            .into_iter()
            .map(|(name, _)| name)
            .collect();
        paying.push((taking.position, names));
    }
    if let Some(mut cost) = queue::seat_cost_phrase(&paying) {
        cost[..1].make_ascii_uppercase();
        note.push_str(&format!(
            " {cost}; a move takes a seat only with takeSeat:true, which stops running work at \
             its next safe boundary."
        ));
    }
    note
}

/// The refusal of a swap whose named entry holds no seat of the thread's own.
async fn swap_refusal(orch: &Orchestrator, named: &str, seats: &[queue::SeatHolder]) -> String {
    let named = execution_name(orch, named).await;
    let seats = holder_refs(orch, seats).await;
    let held = if seats.is_empty() {
        "None of your thread's other entries holds a seat.".to_owned()
    } else {
        let each: Vec<String> = seats
            .iter()
            .map(|(name, holder)| format!("{name} ({})", holder.doing()))
            .collect();
        format!(
            "Your thread's other entries holding seats: {}.",
            queue::and_list(&each)
        )
    };
    format!(
        "Refused: takeSeat names {named}, which is not one of your thread's other entries \
         holding a seat, so there is no seat to swap. {held} Nothing changed."
    )
}

/// A thread's name wherever it lives, or its id when no database has it.
async fn thread_name(orch: &Orchestrator, thread_id: &str) -> String {
    for db in orch.db.all_dbs().await {
        if let Ok(Some(name)) = db
            .query_opt_text(
                "SELECT name FROM threads WHERE id = ?1",
                (thread_id.to_owned(),),
            )
            .await
        {
            return name;
        }
    }
    thread_id.to_owned()
}

async fn owner_of(orch: &Orchestrator, item: &queue::QueueItem) -> QueueMoveOwner {
    QueueMoveOwner {
        thread_id: item.thread_id.clone(),
        thread_name: match item.thread_id.as_deref() {
            Some(thread) => thread_name(orch, thread).await,
            None => "no thread".to_owned(),
        },
    }
}

/// `which belongs to devops`, as replies say it.
fn belongs(owner: &QueueMoveOwner) -> String {
    match owner.thread_id {
        Some(_) => format!("which belongs to {}", owner.thread_name),
        None => "which belongs to no thread".to_owned(),
    }
}

/// Who can do for the asker what it may not do itself.
fn who_can(owner: &QueueMoveOwner) -> String {
    match owner.thread_id {
        Some(_) => format!("the {} thread or the operator", owner.thread_name),
        None => "the operator".to_owned(),
    }
}

const MOVE_SHAPE: &str = "move takes {execution, position} and may add askOperator and \
     takeSeat: position is a positive 1-based position or \"front\"; askOperator is true or \
     false; takeSeat is true, false, or the execution or issue of your own entry holding a seat \
     to swap seats with, which takes no position.";

fn execution_key(entry: &serde_json::Map<String, serde_json::Value>) -> Result<String, String> {
    entry
        .get("execution")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| format!("Queue actions require execution: {EXECUTION_FORMS}"))
}

fn parse_move(value: &serde_json::Value) -> Result<(Vec<String>, Act), String> {
    let entry = value.as_object().ok_or(MOVE_SHAPE)?;
    if let Some(key) = entry
        .keys()
        .find(|key| !["execution", "position", "askOperator", "takeSeat"].contains(&key.as_str()))
    {
        return Err(format!("move does not take {key}. {MOVE_SHAPE}"));
    }
    if entry
        .get("askOperator")
        .is_some_and(|ask| !ask.is_boolean())
    {
        return Err("move.askOperator must be true or false.".into());
    }
    let id = execution_key(entry)?;
    let position = || match entry.get("position") {
        Some(serde_json::Value::String(front)) if front == "front" => Ok(MoveTo::Front),
        Some(position) => position
            .as_u64()
            .filter(|n| *n > 0)
            .and_then(|n| usize::try_from(n).ok())
            .map(MoveTo::Position)
            .ok_or_else(|| {
                "move.position must be a positive 1-based position or \"front\".".to_owned()
            }),
        None => Err(format!("move requires position. {MOVE_SHAPE}")),
    };
    let (to, take_seat) = match entry.get("takeSeat") {
        None => (position()?, false),
        Some(serde_json::Value::Bool(take)) => (position()?, *take),
        Some(serde_json::Value::String(named)) if !named.is_empty() => {
            if entry.contains_key("position") || entry.contains_key("askOperator") {
                return Err(
                    "takeSeat naming an entry swaps seats with it, so the move takes \
                     no position and asks no one; send {move:{execution, takeSeat:\"...\"}}."
                        .into(),
                );
            }
            (MoveTo::Swap(named.clone()), true)
        }
        Some(_) => {
            return Err(
                "move.takeSeat must be true, false, or the execution or issue of \
                 your own entry holding a seat."
                    .into(),
            )
        }
    };
    Ok((vec![id], Act::Move { to, take_seat }))
}

fn parse(payload: &serde_json::Value) -> Result<(Vec<String>, Act), String> {
    let object = payload.as_object().filter(|o| o.len() == 1)
        .ok_or("Send exactly one of {move:{execution:EXECUTION,position:1}}, {park:{execution:EXECUTION}}, {unpark:{execution:EXECUTION}}, {unpin:[issue numbers]}, where EXECUTION is the execution's URI, its issue, or its id.")?;
    let (name, value) = object.iter().next().unwrap();
    if name == "move" {
        return parse_move(value);
    }

    if name == "unpin" {
        let numbers = value.as_array().filter(|v| !v.is_empty()).ok_or(
            "unpin requires a nonempty list of issue numbers, for example {unpin:[8214]}.",
        )?;
        let mut ids = Vec::new();
        for number in numbers {
            let number = number
                .as_u64()
                .filter(|n| *n > 0)
                .ok_or("unpin requires positive issue numbers.")?;
            let number = number.to_string();
            if ids.contains(&number) {
                return Err("Name each issue only once.".into());
            }
            ids.push(number);
        }
        return Ok((ids, Act::Unpin(Vec::new())));
    }
    let entry = value
        .as_object()
        .filter(|o| o.len() == 1)
        .ok_or("park and unpark name one execution and take nothing else.")?;
    let id = execution_key(entry)?;
    let act = match name.as_str() {
        "park" => Act::Park,
        "unpark" => Act::Unpark,
        _ => return Err("Unknown queue action; use move, park, unpark or unpin.".into()),
    };
    Ok((vec![id], act))
}

/// Whether a move asks the operator for its exact position when that position
/// needs approval. Without it, an own entry's move never asks: it takes the
/// nearest position that needs no approval, and says so.
fn asks_operator(payload: &serde_json::Value) -> bool {
    payload
        .get("move")
        .and_then(|entry| entry.get("askOperator"))
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
}

/// A queue act as the operator would approve it: the authority it needs, the
/// executions it names, the act, the `Adjusted:` line, and, for a move of an
/// entry outside the asker's slice, the thread that entry belongs to.
type QueueAct = (
    AuthorityRequest,
    Vec<String>,
    Act,
    Option<String>,
    Option<QueueMoveOwner>,
);

async fn request_for(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project: &str,
    payload: &serde_json::Value,
) -> Result<QueueAct, String> {
    let (mut ids, mut act) = parse(payload)?;
    let asker = asker(orch, request, project).await.map_err(|reason| match reason {
        NoAsker::Unauthenticated => "Denied: queue actions require an authenticated thread; the operator uses Settings → Queue.".to_string(),
        NoAsker::NoThread => NO_THREAD.to_string(),
        NoAsker::Service => SERVICE.to_string(),
    })?;

    let db = orch.db.for_project(project).await;
    let project_id =
        cairn_core::internal::callback::run_context::project_id_by_key(&db, project).await?;
    let state = queue::read(orch).await?;
    let mut adjusted = None;
    if !matches!(act, Act::Unpin(_)) {
        let key = format!("{}.execution", act.verb());
        let (id, note) = resolve(orch, &state, &key, &ids[0]).await?;
        ids = vec![id];
        adjusted = note;
    }
    if let Act::Move {
        to: MoveTo::Swap(named),
        ..
    } = &mut act
    {
        let (id, note) = resolve(orch, &state, "move.takeSeat", named).await?;
        *named = id;
        if let Some(note) = note {
            adjusted = Some(match adjusted {
                Some(first) => format!("{first}\n{note}"),
                None => note,
            });
        }
    }
    if matches!(act, Act::Unpin(_)) {
        let mut resolved = Vec::new();
        let mut memberships = Vec::new();
        for number in &ids {
            let issue_id = db
                .query_text(
                    "SELECT id FROM issues WHERE project_id=?1 AND number=?2",
                    (project_id.clone(), number.clone()),
                )
                .await
                .map_err(|e| e.to_string())?
                .ok_or_else(|| format!("Issue {project}/{number} was not found."))?;
            let issue_id_for_query = issue_id.clone();
            let protected = orch.db.local.read(move |conn| {
                let issue_id = issue_id_for_query.clone();
                Box::pin(async move {
                    let mut rows = conn.query(
                        "SELECT q.execution_id, q.membership_id FROM run_queue q JOIN queue_position_locks l ON l.execution_id=q.execution_id AND l.membership_id=q.membership_id WHERE q.issue_id=?1",
                        [issue_id.as_str()]).await?;
                    let mut ids = Vec::<(String, String)>::new();
                    while let Some(row) = rows.next().await? { ids.push((cairn_core::internal::storage::RowExt::text(&row, 0)?,cairn_core::internal::storage::RowExt::text(&row, 1)?)); }
                    Ok(ids)
                })
            }).await.map_err(|e| e.to_string())?;
            if protected.len() != 1 {
                return Err(format!("Issue {project}/{number} must name exactly one currently pinned execution; found {}.", protected.len()));
            }
            resolved.push(protected[0].0.clone());
            memberships.push(protected[0].1.clone());
        }
        ids = resolved;
        act = Act::Unpin(memberships);
    }
    let mut owner = None;
    for id in &ids {
        let item = state
            .item(id)
            .ok_or("Execution is not in this runner's queue.")?;
        if item.thread_id.as_deref() != Some(&asker.thread_id) {
            let foreign = owner_of(orch, item).await;
            if matches!(
                act,
                Act::Move {
                    to: MoveTo::Front | MoveTo::Swap(_),
                    ..
                }
            ) {
                return Err(format!(
                    "Refused: {}, {}, is not in your thread's slice, and position:\"front\" and \
                     a named takeSeat move only your own entries. Name a position to ask the \
                     operator to move it there. Nothing changed.",
                    execution_name(orch, id).await,
                    belongs(&foreign),
                ));
            }
            // A move of another thread's entry is asked of the operator;
            // park, unpark and unpin stay the owner's own acts.
            if !matches!(act, Act::Move { .. }) {
                return Err(format!(
                    "Refused: {}, {}, is not in your thread's slice, and a thread may {} only \
                     its own entries. Ask {} to {} it. Nothing changed.",
                    execution_name(orch, id).await,
                    belongs(&foreign),
                    act.verb(),
                    who_can(&foreign),
                    act.verb()
                ));
            }
            owner = Some(foreign);
        }
        if db
            .query_text(
                "SELECT project_id FROM issues WHERE id=?1",
                [item.issue_id.clone()],
            )
            .await
            .map_err(|error| error.to_string())?
            .as_deref()
            != Some(project_id.as_str())
        {
            return Err(
                "Refused: an agent may act only on executions in its own project's thread slice."
                    .into(),
            );
        }
        if matches!(act, Act::Move { .. }) && item.parked {
            return Err(match &owner {
                Some(owner) => format!(
                    "Refused: {}, {}, is parked, and only {} can unpark it. Nothing changed.",
                    execution_name(orch, id).await,
                    belongs(owner),
                    who_can(owner)
                ),
                None => "Execution is parked; unpark it before moving it.".into(),
            });
        }
    }
    let verb = act.verb();
    let mut names = Vec::with_capacity(ids.len());
    for id in &ids {
        names.push(execution_name(orch, id).await);
    }
    let mut summary = format!("{verb} {}", names.join(", "));
    if let Some(owner) = &owner {
        summary.push_str(&format!(", {},", belongs(owner)));
    }
    match &act {
        Act::Move {
            to: MoveTo::Position(position),
            ..
        } => summary.push_str(&format!(" to position {position}")),
        Act::Move {
            to: MoveTo::Front, ..
        } => summary.push_str(" to the front of its thread's line"),
        Act::Move {
            to: MoveTo::Swap(holder),
            ..
        } => summary.push_str(&format!(
            " into the seat {} holds",
            execution_name(orch, holder).await
        )),
        _ => {}
    }
    summary.push_str(&format!(" ({} asks)", asker.thread_name));
    let mut authority = AuthorityRequest::new(
        AuthorityScope::new(
            AuthorityPlace::ExecutionQueue {
                workspace_id: cairn_core::authorization::WORKSPACE_ID.into(),
            },
            AuthorityAction::Write,
        ),
        AuthorityMutation::Update,
        summary,
    )
    .with_acting_thread(&asker.thread_id)
    .with_act(match &act {
        Act::Move {
            to: MoveTo::Position(position),
            ..
        } => queue::move_digest(&ids[0], *position),
        // Own-slice only: never asked of the operator, so never granted.
        Act::Move { to, .. } => ActDigest::of("queue.move", |encoder| {
            let mut named = ids.clone();
            if let MoveTo::Swap(holder) = to {
                named.push(holder.clone());
            }
            encoder.sequence("executions", &named);
            encoder.sequence(
                "positions",
                &[if *to == MoveTo::Front {
                    "front"
                } else {
                    "swap"
                }
                .to_owned()],
            );
        }),
        _ => ActDigest::of(&format!("queue.{verb}"), |encoder| {
            encoder.sequence("executions", &ids);
            if let Act::Unpin(memberships) = &act {
                encoder.sequence("memberships", memberships);
            }
        }),
    });
    if let Act::Move {
        to: MoveTo::Position(position),
        ..
    } = act
    {
        let mut preview = queue::move_preview(&db, &state, &ids[0], position).await?;
        // The preview names the entry's own thread as the asker, which holds
        // only for an own entry; for another thread's, it names both.
        if let Some(owner) = &owner {
            preview.asking_thread = asker.thread_name.clone();
            preview.owner_thread = Some(owner.thread_name.clone());
        }
        authority.facts.queue_move = Some(preview);
    }
    Ok((authority, ids, act, adjusted, owner))
}

pub(crate) async fn queue_authority(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    item: &ChangeItem,
) -> Option<Prepared> {
    if item.mode != ChangeMode::Patch {
        return None;
    }
    let CairnResource::ProjectQueue { project } = target_resource_for_request(orch, request, item)
        .await
        .ok()?
    else {
        return None;
    };
    let payload = item.payload.as_ref()?;
    Some(match request_for(orch, request, &project, payload).await {
        // Another thread's entry: never an own-slice move, whatever it passes.
        Ok((authority, _, Act::Move { .. }, _, Some(_))) => Prepared::Authority(authority),
        // The front of the thread's own line, or a swap with its own seated
        // entry: an own-slice move that never needs approval.
        Ok((
            _,
            _,
            Act::Move {
                to: MoveTo::Front | MoveTo::Swap(_),
                ..
            },
            _,
            None,
        )) => return None,
        Ok((
            authority,
            ids,
            Act::Move {
                to: MoveTo::Position(position),
                ..
            },
            _,
            None,
        )) => {
            // An own entry's move asks only when it says so; otherwise the
            // door moves it, to the position or the nearest free one.
            if !asks_operator(payload) {
                return None;
            }
            let state = queue::read(orch).await.ok()?;
            let subject = state.item(&ids[0])?;
            // `position` is a shown place: an own-slice move when it is one of
            // the subject thread's free positions in this project.
            if let Some(destination) = state
                .free_positions(|item| item.thread_id == subject.thread_id)
                .contains(&position)
                .then(|| {
                    state
                        .items
                        .iter()
                        .filter(|item| !item.parked)
                        .nth(position - 1)
                })
                .flatten()
            {
                // A thread can parent work in several projects. Direct moves
                // share both the target project's identity and the thread.
                let db = orch.db.for_project(&project).await;
                let target_project =
                    cairn_core::internal::callback::run_context::project_id_by_key(&db, &project)
                        .await
                        .ok()?;
                if db
                    .query_text(
                        "SELECT project_id FROM issues WHERE id=?1",
                        [destination.issue_id.clone()],
                    )
                    .await
                    .ok()
                    .flatten()
                    .as_deref()
                    == Some(target_project.as_str())
                {
                    return None;
                }
            }
            Prepared::Authority(authority)
        }
        Ok((authority, ..)) => Prepared::Authority(authority),
        Err(error) => Prepared::Refused(error),
    })
}

/// The final check before a queue act persists, answering with the decision
/// that admitted it: the grant this consumes may differ from the one the gate
/// saw, and only the admitting grant says whether a move may claim.
async fn authorize(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    authority: &AuthorityRequest,
) -> Result<AuthorityDecision, String> {
    let actor = cairn_core::authorization::resolve_actor(orch, request)
        .await
        .ok_or("Denied: queue actions require an authenticated run.")?;
    let (decision, _) = cairn_core::authorization::authorize_recorded(&actor, authority).await?;
    match decision {
        AuthorityDecision::Direct | AuthorityDecision::AllowedByGrant { .. } => Ok(decision),
        AuthorityDecision::ApprovalRequired(reason) | AuthorityDecision::Forbidden(reason) => Err(
            cairn_core::authorization::refusal_message(authority, reason),
        ),
    }
}

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
) -> ResourceMutationResult<Option<String>> {
    let (CairnResource::ProjectQueue { project }, ChangeMode::Patch) = (resource, item.mode) else {
        return Ok(None);
    };
    let fail = |error: String| build_failure(index, item, error);
    let payload = item
        .payload
        .as_ref()
        .ok_or_else(|| fail("Queue action payload required.".into()))?;
    let (authority, ids, act, adjusted, owner) = request_for(orch, request, project, payload)
        .await
        .map_err(fail)?;
    let reply = |text: String| match &adjusted {
        Some(adjusted) => format!("{adjusted}\n{text}"),
        None => text,
    };
    if dry_run {
        return Ok(Some(reply(format!("Would {}", authority.summary))));
    }
    let asker = asker(orch, request, project)
        .await
        .map_err(|_| fail(NO_THREAD.into()))?;
    let db = orch.db.for_project(project).await;
    let project_id = cairn_core::internal::callback::run_context::project_id_by_key(&db, project)
        .await
        .map_err(fail)?;
    let actor = cairn_core::authorization::resolve_actor(orch, request)
        .await
        .ok_or_else(|| fail("Denied: queue actions require an authenticated run.".into()))?;
    use cairn_core::internal::execution::placement::protection::{Actor, Mutation};
    let queue_actor = Actor {
        provenance: serde_json::to_value(&actor.principal).map_err(|e| fail(e.to_string()))?,
        project_id: Some(project_id),
        thread_id: Some(asker.thread_id),
    };
    if let (
        Act::Move {
            to: MoveTo::Position(position),
            ..
        },
        Some(owner),
    ) = (&act, owner)
    {
        // Another thread's entry. Nothing moves until the operator approves
        // this exact act once: the asker has no own slot to hold meanwhile.
        let position = *position;
        let name = execution_name(orch, &ids[0]).await;
        let issue = authority
            .facts
            .queue_move
            .as_ref()
            .map_or(name.clone(), |preview| preview.issue_ref.clone());
        let decision = cairn_core::authorization::gate(&actor, &authority)
            .await
            .map_err(fail)?;
        let reason = match decision {
            AuthorityDecision::Forbidden(reason) => {
                return Err(fail(cairn_core::authorization::refusal_message(
                    &authority, reason,
                )))
            }
            AuthorityDecision::ApprovalRequired(reason) => reason,
            // Only the operator's single-use approval of this exact act
            // covers a queue move. It is applied as the owner's slice, so the
            // protection check confirms the entry is still the owner's.
            AuthorityDecision::Direct | AuthorityDecision::AllowedByGrant { .. } => {
                authorize(orch, request, &authority).await.map_err(fail)?;
                let change = queue::apply_override_with_delta(
                    orch,
                    Actor {
                        thread_id: owner.thread_id.clone(),
                        ..queue_actor
                    },
                    Mutation::Move {
                        execution_id: ids[0].clone(),
                        position,
                    },
                    None,
                )
                .await
                .map_err(fail)?;
                let moved = crate::queue::move_message(orch, &ids[0], &change).await;
                if let Some(thread) = owner.thread_id.as_deref() {
                    let line = format!(
                        "Queue: {} moved your entry {issue} with the operator's single-use approval. {moved}",
                        asker.thread_name
                    );
                    cairn_core::internal::authorization::permission::tell_queue_move_owner(
                        orch, thread, &line, &ids[0],
                    )
                    .await;
                }
                return Ok(Some(reply(format!(
                    "Moved {issue} ({}) with the operator's single-use approval. {moved}",
                    owner.thread_name
                ))));
            }
        };
        if request
            .payload
            .get("atomic")
            .and_then(|v| v.as_bool())
            .unwrap_or(false)
        {
            return Err(fail(format!(
                "The move of {issue}, {}, has no active approval, so it was not applied. Nothing \
                 has moved.",
                belongs(&owner)
            )));
        }
        use cairn_core::internal::authorization::{
            authority_prompt as authority, fence, permission,
        };
        use cairn_core::models::Fence;
        match fence::resolve_run_fence(orch, request).await {
            fence::RunFenceResolution::Resolved(_, Fence::Deny) => {
                return Err(fail(format!(
                    "Refused: {issue}, {}, is not in your thread's slice, and this run is \
                     noninteractive, so its move cannot be asked of the operator. Ask {} to move \
                     it. Nothing changed.",
                    belongs(&owner),
                    who_can(&owner)
                )))
            }
            fence::RunFenceResolution::Unavailable(error) => return Err(fail(error)),
            fence::RunFenceResolution::Ambient => {
                return Err(fail("Queue approval requires an authenticated run.".into()))
            }
            fence::RunFenceResolution::Resolved(_, _) => {}
        }
        let mut isolated = request.clone();
        isolated.payload = serde_json::json!({"changes":[{
            "target": item.target, "mode":"patch",
            "payload":{"move":{"execution":ids[0],"position":position}}
        }],"atomic":true});
        isolated.tool_use_id = Some(uuid::Uuid::new_v4().to_string());
        let mut ask = authority::queue_move_ask(&actor, isolated, &authority, reason);
        let short = owner.thread_name.clone();
        ask.queue_move_owner = Some(owner);
        permission::file_foreign_queue_move_ask(orch, &ask)
            .await
            .map_err(|error| fail(format!("{error}. Nothing has moved.")))?;
        return Ok(Some(reply(format!(
            "Asked the operator to move {issue} ({short}) to position {position}; nothing has \
             moved; the outcome will arrive as a wake."
        ))));
    }
    if let Act::Move { to, take_seat } = &act {
        let take_seat = *take_seat;
        let name = execution_name(orch, &ids[0]).await;
        let issue = issue_ref(
            orch,
            &queue::read(orch)
                .await
                .ok()
                .and_then(|state| state.item(&ids[0]).map(|item| item.issue_id.clone()))
                .unwrap_or_default(),
        )
        .await;
        let own_move = async |change: &queue::QueueChange| {
            let mut message = crate::queue::move_message(orch, &ids[0], change).await;
            if let Some(from) = change.from_position {
                message.push_str(&format!(" Previous position: {from}; no approval needed."));
            }
            reply(message)
        };
        let refuse = async |outcome: queue::SliceMove| -> String {
            match outcome {
                queue::SliceMove::WouldTakeSeat {
                    position,
                    holders,
                    positions,
                    from,
                } => seat_refusal(
                    &issue,
                    position,
                    &holder_refs(orch, &holders).await,
                    positions.front(),
                    from,
                ),
                queue::SliceMove::NotOwnSeat { seats } => {
                    let named = match to {
                        MoveTo::Swap(holder) => holder.as_str(),
                        _ => "",
                    };
                    swap_refusal(orch, named, &seats).await
                }
                _ => "Queue move could not be applied.".into(),
            }
        };
        let goal = match to {
            MoveTo::Position(position) => queue::SliceGoal::Position(*position),
            MoveTo::Front => queue::SliceGoal::Front,
            MoveTo::Swap(holder) => queue::SliceGoal::Swap(holder.clone()),
        };
        match queue::move_within_slice(
            orch,
            queue_actor.clone(),
            ids[0].clone(),
            goal,
            take_seat,
            queue::SliceFallback::Exact,
        )
        .await
        .map_err(fail)?
        {
            queue::SliceMove::Applied(change) => return Ok(Some(own_move(&change).await)),
            queue::SliceMove::AlreadyFront { position } => {
                return Ok(Some(reply(format!(
                    "Position {position} is already the front of your line without taking a \
                     seat, so {issue} stayed there; nothing was written or pinned."
                ))));
            }
            queue::SliceMove::NeedsApproval => {}
            refused => return Err(fail(refuse(refused).await)),
        }
        let MoveTo::Position(position) = *to else {
            return Err(fail("Queue move could not be applied.".into()));
        };
        let decision = cairn_core::authorization::gate(&actor, &authority)
            .await
            .map_err(fail)?;
        match decision {
            AuthorityDecision::Direct | AuthorityDecision::AllowedByGrant { .. } => {
                let authorized = authorize(orch, request, &authority).await.map_err(fail)?;
                let change = queue::apply_override_with_delta(
                    orch,
                    queue_actor,
                    Mutation::Move {
                        execution_id: ids[0].clone(),
                        position,
                    },
                    None,
                )
                .await
                .map_err(fail)?;
                let mut moved = crate::queue::move_message(orch, &ids[0], &change).await;
                if let AuthorityDecision::AllowedByGrant { grant_id, .. } = authorized {
                    moved.push_str(&format!(" Authorized under grant {grant_id}."));
                }
                return Ok(Some(reply(moved)));
            }
            AuthorityDecision::Forbidden(reason) => {
                return Err(fail(cairn_core::authorization::refusal_message(
                    &authority, reason,
                )))
            }
            AuthorityDecision::ApprovalRequired(reason) => {
                // Authority-free reordering is enforced again using fresh project
                // and thread facts while holding the queue lock, not this snapshot.
                if request
                    .payload
                    .get("atomic")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false)
                {
                    return Err(fail(format!(
                        "Position {position} needs the operator's approval and this write is \
                         atomic, so nothing moved. Add askOperator:true to the move to ask for it \
                         (the write then waits for the answer), or name a position one of your \
                         own entries holds."
                    )));
                }
                if !asks_operator(payload) {
                    // Not asked for: the nearest position that needs no
                    // approval, said plainly, and nothing filed.
                    let change = match queue::move_within_slice(
                        orch,
                        queue_actor,
                        ids[0].clone(),
                        queue::SliceGoal::Position(position),
                        take_seat,
                        queue::SliceFallback::Nearest,
                    )
                    .await
                    .map_err(fail)?
                    {
                        queue::SliceMove::Applied(change) => change,
                        refused => return Err(fail(refuse(refused).await)),
                    };
                    let free = change.retargeted.unwrap_or(position);
                    // A substitute never does more than the move asked: without
                    // takeSeat it takes no seat.
                    let nearest = if take_seat {
                        "the nearest position that needs none"
                    } else {
                        "the nearest that needs none and takes no seat"
                    };
                    let options = positions_note(orch, change.positions.as_ref()).await;
                    let ask = format!(
                        "To ask the operator for position {position}, patch {} with \
                         {{move:{{execution:\"{name}\",position:{position},askOperator:true}}}}.",
                        item.target
                    );
                    if change.from_position == Some(free) {
                        return Ok(Some(reply(format!(
                            "Position {position} needs the operator's approval, and {name} \
                             already holds position {free}, {nearest}, so nothing moved and \
                             nothing was asked.{options} {ask}"
                        ))));
                    }
                    let moved = own_move(&change).await;
                    return Ok(Some(format!(
                        "{moved} Position {position} needs the operator's approval, so the move \
                         took position {free} instead, {nearest}; nothing was asked.{options} \
                         {ask}"
                    )));
                }
                use cairn_core::internal::authorization::{authority_prompt as authority, fence};
                use cairn_core::models::Fence;
                match fence::resolve_run_fence(orch, request).await {
                    fence::RunFenceResolution::Resolved(_, Fence::Deny) => return Err(fail(format!(
                        "This run is noninteractive, so position {position} cannot be asked of the operator. Nothing changed."
                    ))),
                    fence::RunFenceResolution::Unavailable(error) => return Err(fail(error)),
                    fence::RunFenceResolution::Ambient => return Err(fail("Queue approval requires an authenticated run.".into())),
                    fence::RunFenceResolution::Resolved(_, _) => {}
                }
                let mut isolated = request.clone();
                isolated.payload = serde_json::json!({"changes":[{
                    "target": item.target, "mode":"patch",
                    "payload":{"move":{"execution":ids[0],"position":position}}
                }],"atomic":true});
                // Every ask owns a distinct tool identity, independent of the
                // provider call whose result has already been delivered.
                isolated.tool_use_id = Some(uuid::Uuid::new_v4().to_string());
                let ask = authority::queue_move_ask(&actor, isolated, &authority, reason);
                let change = match queue::move_within_slice(
                    orch,
                    queue_actor,
                    ids[0].clone(),
                    queue::SliceGoal::Position(position),
                    take_seat,
                    queue::SliceFallback::Ask(&ask),
                )
                .await
                .map_err(fail)?
                {
                    queue::SliceMove::Applied(change) => change,
                    refused => return Err(fail(refuse(refused).await)),
                };
                if !change.ask_filed {
                    return Ok(Some(own_move(&change).await));
                }
                let moved = crate::queue::move_message(orch, &ids[0], &change).await;
                let seat = if take_seat {
                    ""
                } else {
                    " and without taking a seat"
                };
                return Ok(Some(reply(format!(
                    "{moved} Asked the operator to move {name} to position {position}; meanwhile \
                     it holds the nearest position {} can take without approval{seat}. The \
                     outcome will arrive as a wake.",
                    asker.thread_name,
                ))));
            }
        }
    }
    authorize(orch, request, &authority).await.map_err(fail)?;
    let mutation = match act {
        Act::Move {
            to: MoveTo::Position(position),
            ..
        } => Mutation::Move {
            execution_id: ids[0].clone(),
            position,
        },
        // Front and swap moves always return from the own-slice branch above.
        Act::Move { .. } => return Err(fail("Queue move could not be applied.".into())),
        Act::Park => Mutation::Park {
            execution_id: ids[0].clone(),
            parked: true,
        },
        Act::Unpark => Mutation::Park {
            execution_id: ids[0].clone(),
            parked: false,
        },
        Act::Unpin(memberships) => Mutation::Unpin {
            execution_ids: ids.clone(),
            membership_ids: Some(memberships),
        },
    };
    queue::apply_override(orch, queue_actor, mutation)
        .await
        .map_err(fail)?;
    Ok(Some(reply(authority.summary)))
}

#[cfg(test)]
mod payload_tests {
    use super::{asks_operator, parse, Act, MoveTo, Named};
    use serde_json::json;

    #[test]
    fn execution_reads_as_an_execution_uri_an_issue_or_a_raw_id() {
        let issue = |project: &str, number| Named::Issue {
            project: project.into(),
            number,
        };
        assert_eq!(
            Named::read("cairn://p/Cairn/8214/executions/2").unwrap(),
            Named::Execution {
                project: "cairn".into(),
                number: 8214,
                seq: 2
            }
        );
        assert_eq!(
            Named::read("cairn://p/cairn/8214").unwrap(),
            issue("cairn", 8214)
        );
        assert_eq!(Named::read("Cairn/8214").unwrap(), issue("cairn", 8214));
        let id = "8f753730-5a2b-4c80-9f21-47a5d6b23910";
        assert_eq!(Named::read(id).unwrap(), Named::Id(id.into()));
        for not_one in ["cairn://p/cairn/queue", "cairn://p/cairn/8214/1/builder"] {
            let error = Named::read(not_one).unwrap_err();
            assert!(error.contains("names no execution"), "{error}");
        }
        for id_like in ["cairn/0", "/8214", "cairn/x"] {
            assert_eq!(Named::read(id_like).unwrap(), Named::Id(id_like.into()));
        }
    }

    #[test]
    fn each_action_is_one_execution_and_move_requires_a_positive_position() {
        let to = |to: MoveTo, take_seat: bool| (vec!["e".to_string()], Act::Move { to, take_seat });
        assert_eq!(
            parse(&json!({"move":{"execution":"e","position":1}})).unwrap(),
            to(MoveTo::Position(1), false)
        );
        assert_eq!(
            parse(&json!({"move":{"execution":"e","position":1,"askOperator":true}})).unwrap(),
            to(MoveTo::Position(1), false)
        );
        assert_eq!(
            parse(&json!({"move":{"execution":"e","position":"front"}})).unwrap(),
            to(MoveTo::Front, false)
        );
        assert_eq!(
            parse(&json!({"move":{"execution":"e","position":3,"takeSeat":true}})).unwrap(),
            to(MoveTo::Position(3), true)
        );
        assert_eq!(
            parse(
                &json!({"move":{"execution":"e","position":3,"takeSeat":false,"askOperator":true}})
            )
            .unwrap(),
            to(MoveTo::Position(3), false)
        );
        assert_eq!(
            parse(&json!({"move":{"execution":"e","takeSeat":"p/9106"}})).unwrap(),
            to(MoveTo::Swap("p/9106".into()), true)
        );
        assert!(asks_operator(
            &json!({"move":{"execution":"e","position":1,"askOperator":true}})
        ));
        assert!(!asks_operator(
            &json!({"move":{"execution":"e","position":1}})
        ));
        assert_eq!(
            parse(&json!({"park":{"execution":"e"}})).unwrap(),
            (vec!["e".into()], Act::Park)
        );
        assert_eq!(
            parse(&json!({"unpark":{"execution":"e"}})).unwrap(),
            (vec!["e".into()], Act::Unpark)
        );
        assert_eq!(
            parse(&json!({"unpin":[1,2]})).unwrap(),
            (vec!["1".into(), "2".into()], Act::Unpin(Vec::new()))
        );
        assert_eq!(
            parse(&json!({"unpin":8214})).unwrap_err(),
            "unpin requires a nonempty list of issue numbers, for example {unpin:[8214]}."
        );
        for payload in [
            json!({"unpin":[]}),
            json!({"unpin":[1,1]}),
            json!({"unpin":[0]}),
            json!({"unpin":["1"]}),
            json!({"move":{"execution":"e","position":0}}),
            json!({"move":{"execution":"e","position":-1}}),
            json!({"move":{"execution":"e","position":1},"park":{"execution":"e"}}),
            json!({"order":["e"]}),
            json!({"park":{"execution":""}}),
            json!({"move":{"execution":"e","position":1,"askOperator":"yes"}}),
            json!({"park":{"execution":"e","askOperator":true}}),
            json!({"park":{"execution":"e","takeSeat":true}}),
            json!({"move":{"execution":"e"}}),
            json!({"move":{"execution":"e","position":"back"}}),
            json!({"move":{"execution":"e","position":"1"}}),
            json!({"move":{"execution":"e","position":1,"takeSeat":""}}),
            json!({"move":{"execution":"e","position":1,"takeSeat":1}}),
            json!({"move":{"execution":"e","position":1,"takeSeat":"p/9"}}),
            json!({"move":{"execution":"e","takeSeat":"p/9","askOperator":true}}),
            json!({"move":{"execution":"e","position":1,"order":2}}),
        ] {
            assert!(parse(&payload).is_err(), "{payload}");
        }
    }
}

#[cfg(test)]
mod runtime_tests {
    use super::*;
    use cairn_common::authorization::{
        AuthorityConstraintSet, AuthorityLifetimeKind, AuthorityProvenance,
    };
    use cairn_core::authorization::{issue_grant, resolve_actor, GrantIssue};
    use cairn_core::internal::execution::placement::{
        projection::Owner,
        scorer::{combine, ComparisonEvidence, SCORER, VERSION},
    };
    use cairn_core::internal::execution::queue::testing::{seed_execution, seed_job, seed_project};
    use serde_json::{json, Value};

    fn item(payload: Value) -> ChangeItem {
        ChangeItem {
            target: "cairn://p/p/queue".into(),
            mode: ChangeMode::Patch,
            payload: Some(payload),
        }
    }

    async fn grant(orch: &Orchestrator, request: &McpCallbackRequest, payload: &Value) {
        let lifetime = if payload.get("move").is_some() {
            AuthorityLifetimeKind::Once
        } else {
            AuthorityLifetimeKind::Standing
        };
        seed_grant(orch, request, payload, lifetime, false).await;
    }

    async fn seed_grant(
        orch: &Orchestrator,
        request: &McpCallbackRequest,
        payload: &Value,
        lifetime: AuthorityLifetimeKind,
        legacy: bool,
    ) {
        let (mut authority, ..) = request_for(orch, request, "p", payload).await.unwrap();
        if legacy {
            authority.facts.queue_move = None;
        }
        let actor = resolve_actor(orch, request).await.unwrap();
        let turn_id = actor.context.turn_id.clone();
        let session_id = actor.context.session_id.clone();
        issue_grant(
            &orch.db.local,
            GrantIssue {
                constraints: AuthorityConstraintSet::for_approval(
                    &authority,
                    authority.bind_act().as_ref(),
                    lifetime,
                )
                .unwrap(),
                request: authority,
                principal: actor.principal,
                audience: actor.audience,
                lifetime,
                request_id: Some(uuid::Uuid::new_v4().to_string()),
                turn_id,
                session_id,
                expires_at: None,
                provenance: AuthorityProvenance {
                    issuer: "operator_prompt".into(),
                    ..Default::default()
                },
            },
        )
        .await
        .unwrap();
    }

    async fn apply(
        orch: &Orchestrator,
        request: &McpCallbackRequest,
        payload: Value,
    ) -> ResourceMutationResult<Option<String>> {
        dispatch(
            orch,
            request,
            0,
            &item(payload),
            false,
            &CairnResource::ProjectQueue {
                project: "p".into(),
            },
        )
        .await
    }

    #[tokio::test(start_paused = true)]
    async fn queue_move_ask_returns_applies_other_items_and_resolves_once() {
        use cairn_core::internal::authorization::permission;
        use cairn_mcp::handlers::write;
        for (scenario, approve, lifetime) in [
            ("refused", false, AuthorityLifetimeKind::Once),
            ("advance", true, AuthorityLifetimeKind::Once),
            ("turn", true, AuthorityLifetimeKind::Turn),
            ("ahead", true, AuthorityLifetimeKind::Once),
            ("started", true, AuthorityLifetimeKind::Once),
            ("finished", true, AuthorityLifetimeKind::Once),
            ("parked", true, AuthorityLifetimeKind::Once),
            ("closed", true, AuthorityLifetimeKind::Once),
            ("own-slot", true, AuthorityLifetimeKind::Once),
            ("expired", true, AuthorityLifetimeKind::Once),
            ("beyond-end", true, AuthorityLifetimeKind::Once),
            ("session", true, AuthorityLifetimeKind::Session),
            ("standing", true, AuthorityLifetimeKind::Standing),
        ] {
            let orch = crate::test_support::test_orchestrator(
                cairn_core::internal::storage::migrated_test_db("queue-nonblocking.db").await,
            );
            let db = &orch.db.local;
            seed_project(db).await;
            for (number, id) in [(1, "foreign"), (2, "a"), (3, "foreign-two"), (4, "b")] {
                seed_execution(db, number, id).await;
            }
            db.execute_script(
                "INSERT INTO threads(id,project_id,name,created_at,updated_at)
                 VALUES('queue-ask-own','p','queue-ask-own',1,1),('queue-ask-other','p','queue-ask-other',1,1);
                 UPDATE issues SET parent_thread_id='queue-ask-own' WHERE id IN ('i-a','i-b');
                 UPDATE issues SET parent_thread_id='queue-ask-other' WHERE id IN ('i-foreign','i-foreign-two');",
            ).await.unwrap();
            seed_job(db, "a", "asking", "running").await;
            db.execute_script(
                "UPDATE jobs SET thread_id='queue-ask-own',agent_config_id='builder',node_name='Thread',uri_segment='thread',current_session_id='s-asking' WHERE id='asking';
                 UPDATE runs SET issue_id='i-a',project_id='p' WHERE id='r-asking';
                 INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
                 VALUES('live-turn','s-asking','r-asking','asking',1,'running','initial',1,1);
                 UPDATE jobs SET current_turn_id='live-turn' WHERE id='asking';",
            ).await.unwrap();
            let mut snapshot: Value = serde_json::from_str(
                &crate::test_support::shipping_execution_snapshot_json("i-a", "p"),
            )
            .unwrap();
            snapshot["agents"]["builder"] =
                json!({"id":"builder","name":"Builder","description":"","prompt":"","fence":"ask"});
            db.execute(
                "UPDATE executions SET snapshot=?1 WHERE id='a'",
                [snapshot.to_string()],
            )
            .await
            .unwrap();
            // The interleaved line is full: a working foreign incumbent and
            // a foreign PR waiter. Neither own entry holds a seat to trade.
            seed_job(db, "foreign", "foreign-worker", "running").await;
            seed_job(db, "foreign-two", "foreign-review", "complete").await;
            db.execute_script(
                "INSERT INTO merge_requests
                   (id,job_id,project_id,issue_id,title,source_branch,target_branch,status,merge_method,opened_at,updated_at)
                 VALUES('foreign-pr','foreign-review','p','i-foreign-two','PR','review','main','open','squash',1,1);
                 INSERT INTO run_queue(execution_id,issue_id,rank,added_at,seat_place) VALUES
                   ('foreign','i-foreign',1,1,1),('a','i-a',2,1,0),
                   ('foreign-two','i-foreign-two',3,1,2),('b','i-b',4,1,0);",
            )
            .await
            .unwrap();
            cairn_core::internal::execution::queue::testing::seed_stored_status(db).await;
            orch.update_settings(cairn_core::models::UpdateSettings {
                max_concurrent_executions: Some(2),
                ..Default::default()
            })
            .unwrap();
            let before_fallback = queue::read(&orch).await.unwrap();
            assert!(before_fallback.runs("foreign") && before_fallback.runs("foreign-two"));
            assert!(!before_fallback.runs("a") && !before_fallback.runs("b"));
            let mut request = McpCallbackRequest {
                answer_bound_ms: None,
                thread_id: None,
                cwd: "/tmp".into(),
                run_id: Some("r-asking".into()),
                tool: "write".into(),
                payload: json!({"changes":[{
                    "target":"cairn://p/p/queue","mode":"patch",
                    "payload":{"move":{"execution":"b","position":3}}
                }],"atomic":true}),
                tool_use_id: Some("own-slot".into()),
                origin: None,
                callback_id: None,
            };
            // Shown order is foreign, foreign-two (the seated waiter), a, b:
            // place 3 shows the thread's own `a`, so this is an own trade.
            let result = write::handle_write(&orch, &request).await;
            let result: Value = serde_json::from_str(&result).unwrap();
            assert!(result.get("failures").is_none(), "{result}");
            let summary = result["applied"][0]["summary"].as_str().unwrap();
            assert!(
                summary.contains("Moved to position 3")
                    && summary.contains("it holds no seat")
                    && summary.contains("Previous position: 4; no approval needed")
                    && !summary.contains("asks"),
                "{summary}"
            );
            assert_eq!(
                queue::stored_rows(db)
                    .await
                    .unwrap()
                    .iter()
                    .map(|r| r.execution_id.as_str())
                    .collect::<Vec<_>>(),
                ["foreign", "b", "foreign-two", "a"]
            );
            assert_eq!(
                db.query_opt_i64("SELECT COUNT(*) FROM permission_requests", ())
                    .await
                    .unwrap(),
                Some(0)
            );

            // A noninteractive run is refused before any fallback mutation.
            snapshot["agents"]["builder"]["fence"] = "deny".into();
            db.execute(
                "UPDATE executions SET snapshot=?1 WHERE id='a'",
                [snapshot.to_string()],
            )
            .await
            .unwrap();
            request.tool_use_id = Some("noninteractive-cross-owner".into());
            request.payload = json!({"changes":[{"target":"cairn://p/p/queue","mode":"patch","payload":{"move":{"execution":"a","position":1,"askOperator":true}}}]});
            let denied: Value =
                serde_json::from_str(&write::handle_write(&orch, &request).await).unwrap();
            assert_eq!(denied["failures"].as_array().unwrap().len(), 1, "{denied}");
            assert_eq!(
                queue::stored_rows(db)
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|r| r.execution_id)
                    .collect::<Vec<_>>(),
                ["foreign", "b", "foreign-two", "a"]
            );
            assert_eq!(
                db.query_opt_i64("SELECT COUNT(*) FROM permission_requests", ())
                    .await
                    .unwrap(),
                Some(0)
            );
            snapshot["agents"]["builder"]["fence"] = "ask".into();
            db.execute(
                "UPDATE executions SET snapshot=?1 WHERE id='a'",
                [snapshot.to_string()],
            )
            .await
            .unwrap();

            if scenario == "refused" {
                // Force filing to fail inside the transaction after planning a
                // real fallback. No reorder or protection evidence may survive.
                let authn = cairn_core::authorization::resolve_actor(&orch, &request)
                    .await
                    .unwrap();
                let (authority, ..) = request_for(
                    &orch,
                    &request,
                    "p",
                    &json!({"move":{"execution":"a","position":1}}),
                )
                .await
                .unwrap();
                let decision = cairn_core::authorization::gate(&authn, &authority)
                    .await
                    .unwrap();
                let AuthorityDecision::ApprovalRequired(reason) = decision else {
                    panic!("{decision:?}")
                };
                let mut missing = request.clone();
                missing.run_id = Some("missing-run".into());
                let ask = cairn_core::internal::authorization::authority_prompt::queue_move_ask(
                    &authn, missing, &authority, reason,
                );
                let before = queue::stored_rows(db).await.unwrap();
                let overrides = db
                    .query_opt_i64("SELECT COUNT(*) FROM queue_overrides", ())
                    .await
                    .unwrap();
                let error = queue::move_within_slice(
                    &orch,
                    cairn_core::internal::execution::placement::protection::Actor {
                        project_id: Some("p".into()),
                        thread_id: Some("queue-ask-own".into()),
                        provenance: json!({}),
                    },
                    "a".into(),
                    queue::SliceGoal::Position(1),
                    false,
                    queue::SliceFallback::Ask(&ask),
                )
                .await
                .unwrap_err();
                assert!(error.contains("Queue ask run not found"), "{error}");
                assert_eq!(queue::stored_rows(db).await.unwrap(), before);
                assert_eq!(
                    db.query_opt_i64("SELECT COUNT(*) FROM queue_overrides", ())
                        .await
                        .unwrap(),
                    overrides
                );
                assert_eq!(
                    db.query_opt_i64("SELECT COUNT(*) FROM permission_requests", ())
                        .await
                        .unwrap(),
                    Some(0)
                );
            }

            // A foreign target asked for with askOperator files an ask, but
            // neither its own call nor the unrelated second item is held. The
            // fallback permutes only own slots, to the nearest free position:
            // b's place 3, or for a move down past the end a's own place 4.
            request.tool_use_id = Some("ask-and-edit".into());
            let requested = match scenario {
                "ahead" => 2,
                "beyond-end" => 99,
                _ => 1,
            };
            let interim = if scenario == "beyond-end" { 4 } else { 3 };
            let move_payload = json!({"target":"cairn://p/p/queue","mode":"patch","payload":{"move":{"execution":"a","position":requested,"askOperator":true}}});
            if matches!(scenario, "session" | "standing") {
                seed_grant(&orch, &request, &move_payload["payload"], lifetime, true).await;
            }
            request.payload = json!({"changes":[
                move_payload.clone(),
                {"target":"cairn://p/p/2","mode":"patch","payload":{"title":"Applied immediately"}}
            ]});
            let result = write::handle_write(&orch, &request).await;
            let result: Value = serde_json::from_str(&result).unwrap();
            assert!(result.get("failures").is_none(), "{result}");
            assert_eq!(result["applied"].as_array().unwrap().len(), 2, "{result}");
            let summary = result["applied"][0]["summary"].as_str().unwrap();
            assert!(
                // The receipt names where the list shows it: below both
                // foreign seats, though its stored rank is 2.
                summary.contains(&format!(
                    "Moved to position {interim}, 1st in line for a seat"
                )) && summary.contains(&format!("to position {requested}")),
                "{summary}"
            );
            assert_eq!(
                db.query_text("SELECT title FROM issues WHERE id='i-a'", ())
                    .await
                    .unwrap()
                    .as_deref(),
                Some("Applied immediately")
            );
            assert_eq!(
                queue::stored_rows(db)
                    .await
                    .unwrap()
                    .iter()
                    .map(|r| r.execution_id.as_str())
                    .collect::<Vec<_>>(),
                if scenario == "beyond-end" {
                    ["foreign", "b", "foreign-two", "a"]
                } else {
                    ["foreign", "a", "foreign-two", "b"]
                }
            );
            let fallback = queue::read(&orch).await.unwrap();
            for id in ["foreign", "foreign-two"] {
                let before = before_fallback.item(id).unwrap();
                let after = fallback.item(id).unwrap();
                assert_eq!((after.rank, after.runs), (before.rank, before.runs));
            }
            assert!(!fallback.runs("a"));
            let (ask_id, input) = db
                .query_opt(
                    "SELECT id,tool_input FROM permission_requests WHERE status='pending'",
                    (),
                    |row| Ok((row.text(0)?, row.text(1)?)),
                )
                .await
                .unwrap()
                .unwrap();
            let detail =
                cairn_core::internal::authorization::authority_prompt::parse_authority_detail(
                    &input,
                )
                .unwrap();
            assert!(detail.queue_move_ask);
            if scenario == "advance" {
                let preview = detail.authority.facts.queue_move.as_ref().unwrap();
                assert_eq!((preview.from, preview.to), (3, 1));
                assert_eq!(preview.asking_thread, "queue-ask-own");
                assert_eq!(preview.issue_ref, "p/2");
                assert_eq!(preview.displaced_threads.len(), 1);
                assert_eq!(preview.displaced_threads[0].thread, "queue-ask-other");
                assert_eq!(preview.displaced_threads[0].entries, 2);
            }
            assert_eq!(
                detail.request.payload["changes"].as_array().unwrap().len(),
                1
            );
            assert_ne!(detail.request.tool_use_id, request.tool_use_id);
            assert_eq!(
                db.query_opt_i64("SELECT COUNT(*) FROM turns", ())
                    .await
                    .unwrap(),
                Some(1)
            );
            assert_eq!(
                db.query_text("SELECT state FROM turns WHERE id='live-turn'", ())
                    .await
                    .unwrap()
                    .as_deref(),
                Some("running")
            );
            assert_eq!(
                db.query_opt(
                    "SELECT yield_reason FROM turns WHERE id='live-turn'",
                    (),
                    |row| row.opt_text(0)
                )
                .await
                .unwrap(),
                Some(None)
            );
            match scenario {
                "ahead" => {
                    queue::move_to(&orch, "a", 1).await.unwrap();
                }
                "started" => {
                    db.execute("UPDATE turns SET started_at=(SELECT created_at FROM permission_requests WHERE id=?1) WHERE id='live-turn'", [ask_id.clone()])
                        .await.unwrap();
                }
                "finished" => {
                    db.execute("UPDATE executions SET status='complete' WHERE id='a'", ())
                        .await
                        .unwrap();
                }
                "parked" => {
                    queue::set_parked(&orch, "a", true).await.unwrap();
                }
                "closed" => {
                    db.execute(
                        "UPDATE issues SET status='closed', closed_at=2 WHERE id='i-a'",
                        (),
                    )
                    .await
                    .unwrap();
                }
                "own-slot" => {
                    seed_job(db, "b", "own-worker", "running").await;
                    queue::testing::seed_stored_status(db).await;
                    queue::move_to(&orch, "b", 1).await.unwrap();
                    assert_eq!(
                        queue::read(&orch).await.unwrap().shown_position("b"),
                        Some(1)
                    );
                }
                _ => {}
            }
            let rows_before = queue::stored_rows(db).await.unwrap();
            let before = db
                .query_opt_i64("SELECT COUNT(*) FROM queue_overrides", ())
                .await
                .unwrap();
            let answer = || {
                permission::PermissionAnswer::from_operator(
                    if approve {
                        permission::PermissionDecision::Allow
                    } else {
                        permission::PermissionDecision::Deny
                    },
                    permission::testing::desktop_approval(),
                )
                .with_lifetime(Some(lifetime))
                .with_expiry((scenario == "expired").then_some(1))
            };
            if scenario == "advance" {
                let (left, right) = tokio::join!(
                    permission::resolve_permission_request(&orch, &ask_id, answer()),
                    permission::resolve_permission_request(&orch, &ask_id, answer())
                );
                assert_ne!(left.unwrap().duplicate, right.unwrap().duplicate);
            } else {
                let outcome = permission::resolve_permission_request(&orch, &ask_id, answer())
                    .await
                    .unwrap();
                assert!(!outcome.duplicate);
            }
            let rows = queue::stored_rows(db).await.unwrap();
            let (moved, expected_notice) = match scenario {
                "advance" | "turn" | "own-slot" | "session" | "standing" => {
                    (true, "now at position 1")
                }
                "expired" => (false, "could not take effect"),
                "beyond-end" => (false, "already at position 4"),
                "refused" => (false, "now at position 3"),
                "ahead" => (false, "already at position 1"),
                "started" => (false, "started running"),
                "finished" => (false, "execution finished"),
                "parked" => (false, "execution was parked"),
                "closed" => (false, "issue was closed"),
                _ => unreachable!(),
            };
            if matches!(scenario, "advance" | "turn" | "session" | "standing") {
                let after_answer = queue::read(&orch).await.unwrap();
                assert!(after_answer.runs("foreign") && after_answer.runs("a"));
                assert!(!after_answer.runs("foreign-two"));
                assert_eq!(
                    db.query_opt_text(
                        "SELECT execution_id FROM queue_seat_losses
                         WHERE old_group='external' ORDER BY loss_decision_id DESC LIMIT 1",
                        (),
                    )
                    .await
                    .unwrap()
                    .as_deref(),
                    Some("foreign-two"),
                );
            }
            if moved {
                let expected = if scenario == "own-slot" {
                    ["a", "foreign", "b", "foreign-two"]
                } else {
                    ["a", "foreign", "foreign-two", "b"]
                };
                assert_eq!(
                    rows.iter()
                        .map(|r| r.execution_id.as_str())
                        .collect::<Vec<_>>(),
                    expected
                );
            } else {
                // A refusal's read may reconcile a closed member, but an
                // approval skipped here must not perform any queue write.
                assert_eq!(rows, rows_before, "{scenario}");
            }
            let response = db
                .query_text(
                    "SELECT response FROM permission_requests WHERE id=?1",
                    [ask_id.clone()],
                )
                .await
                .unwrap()
                .unwrap();
            assert!(response.contains(expected_notice), "{scenario}: {response}");
            if approve && scenario != "expired" {
                assert_eq!(
                    db.query_opt_i64(
                        "SELECT COUNT(*) FROM authority_grants WHERE lifetime_anchor=?1 AND lifetime_kind='once' AND consumed_at IS NOT NULL",
                        [ask_id.clone()],
                    ).await.unwrap(),
                    Some(1),
                );
            }
            if scenario == "expired" {
                assert_eq!(db.query_opt_i64(
                    "SELECT COUNT(*) FROM authority_grants WHERE json_extract(provenance_json,'$.request_uri')=?1",
                    [ask_id.clone()],
                ).await.unwrap(), Some(0));
            }
            let after = db
                .query_opt_i64("SELECT COUNT(*) FROM queue_overrides", ())
                .await
                .unwrap();
            assert_eq!(after, before.map(|n| n + i64::from(moved)));
            assert_eq!(
                db.query_opt_i64(
                    "SELECT COUNT(*) FROM queued_messages WHERE id=?1",
                    [ask_id.clone()]
                )
                .await
                .unwrap(),
                Some(1)
            );
            let duplicate = permission::resolve_permission_request(&orch, &ask_id, answer())
                .await
                .unwrap();
            assert!(duplicate.duplicate);
            assert_eq!(
                db.query_opt_i64("SELECT COUNT(*) FROM queue_overrides", ())
                    .await
                    .unwrap(),
                after
            );
            assert_eq!(
                db.query_opt_i64(
                    "SELECT COUNT(*) FROM queued_messages WHERE id=?1",
                    [ask_id.clone()]
                )
                .await
                .unwrap(),
                Some(1)
            );
            assert_eq!(
                db.query_text("SELECT state FROM turns WHERE id='live-turn'", ())
                    .await
                    .unwrap()
                    .as_deref(),
                Some("running")
            );
            assert_eq!(
                db.query_opt(
                    "SELECT yield_reason FROM turns WHERE id='live-turn'",
                    (),
                    |row| row.opt_text(0)
                )
                .await
                .unwrap(),
                Some(None)
            );
            assert_eq!(
                db.query_opt_i64("SELECT COUNT(*) FROM turns", ())
                    .await
                    .unwrap(),
                Some(1)
            );
            if lifetime != AuthorityLifetimeKind::Once {
                let response = db
                    .query_text(
                        "SELECT response FROM permission_requests WHERE id=?1",
                        [ask_id.clone()],
                    )
                    .await
                    .unwrap()
                    .unwrap();
                assert!(response.contains("approved this move once"), "{response}");
            }
            if matches!(scenario, "own-slot" | "advance" | "session" | "standing") {
                // Restore a foreign target and submit the identical act from
                // the same run. A leftover Once grant would bypass the card.
                queue::move_to(&orch, "foreign", 1).await.unwrap();
                request.payload = json!({"changes":[move_payload]});
                request.tool_use_id = Some("identical-cross-thread-retry".into());
                let retried = write::handle_write(&orch, &request).await;
                assert!(retried.contains("Asked the operator"), "{retried}");
                assert_eq!(
                    db.query_opt_i64(
                        "SELECT COUNT(*) FROM permission_requests WHERE status='pending'",
                        ()
                    )
                    .await
                    .unwrap(),
                    Some(1)
                );
            }
            if scenario != "refused" {
                continue;
            }
            let exact = json!({"move":{"execution":"a","position":1}});
            grant(&orch, &request, &exact).await;
            let granted_reply = apply(&orch, &request, exact).await.unwrap().unwrap();
            assert!(
                granted_reply.contains("Moved to position 1")
                    && granted_reply.contains("Authorized under grant"),
                "{granted_reply}"
            );
            assert!(!granted_reply.contains("asks"), "{granted_reply}");
            queue::move_to(&orch, "foreign", 1).await.unwrap();

            // Exercise the same boundary with atomic:true: the ordinary
            // permission wait expires on the paused clock, without any fallback
            // move or unrelated second-item effect being committed.
            let before_order: Vec<_> = queue::stored_rows(db)
                .await
                .unwrap()
                .into_iter()
                .map(|r| r.execution_id)
                .collect();
            request.tool_use_id = Some("atomic-cross-owner".into());
            request.payload = json!({"atomic":true,"changes":[
                {"target":"cairn://p/p/queue","mode":"patch","payload":{"move":{"execution":"b","position":1,"askOperator":true}}},
                {"target":"cairn://p/p/2","mode":"patch","payload":{"title":"Must not apply"}}
            ]});
            let result = write::handle_write(&orch, &request).await;
            assert!(
                result.contains("Change suspended pending authority approval because atomic:true requires the whole batch to wait; nothing applies until approval is answered."),
                "{result}"
            );
            assert_eq!(
                queue::stored_rows(db)
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|r| r.execution_id)
                    .collect::<Vec<_>>(),
                before_order
            );
            assert_eq!(
                db.query_text("SELECT title FROM issues WHERE id='i-a'", ())
                    .await
                    .unwrap()
                    .as_deref(),
                Some("Applied immediately")
            );
            assert_eq!(
                db.query_opt_i64(
                    "SELECT COUNT(*) FROM permission_requests WHERE status='pending'",
                    ()
                )
                .await
                .unwrap(),
                Some(1)
            );
        }
    }

    /// A move of another thread's entry files one independent card naming the
    /// owner and moves nothing. Approved, it applies the exact move once as the
    /// owner's slice, claiming a waiter's seat, and tells the owning thread one
    /// passive line; denied, nothing moves and the asker hears where the entry
    /// stands. Parking another's entry, and asking from a noninteractive run,
    /// stay refused naming the owner.
    #[tokio::test(start_paused = true)]
    async fn a_move_of_another_threads_entry_asks_once_and_applies_only_on_approval() {
        use cairn_core::internal::authorization::{authority_prompt as authority, permission};
        use cairn_core::internal::orchestrator::attention_push::Wake;
        use cairn_mcp::handlers::write;
        for approve in [false, true] {
            let orch = crate::test_support::test_orchestrator(
                cairn_core::internal::storage::migrated_test_db("queue-foreign-move.db").await,
            );
            let db = &orch.db.local;
            seed_project(db).await;
            for (number, id) in [
                (1, "foreign"),
                (2, "a"),
                (3, "foreign-two"),
                (4, "b"),
                (5, "c"),
            ] {
                seed_execution(db, number, id).await;
            }
            db.execute_script(
                "INSERT INTO threads(id,project_id,name,created_at,updated_at)
                 VALUES('t-harness','p','harness',1,1),('t-devops','p','devops',1,1);
                 UPDATE issues SET parent_thread_id='t-harness' WHERE id IN ('i-a','i-b');
                 UPDATE issues SET parent_thread_id='t-devops' WHERE id IN ('i-foreign','i-foreign-two','i-c');
                 INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,created_at,updated_at)
                 VALUES('devops-session','t-devops','p','running','thread',1,1);",
            )
            .await
            .unwrap();
            seed_job(db, "a", "asking", "running").await;
            db.execute_script(
                "UPDATE jobs SET thread_id='t-harness',agent_config_id='builder',node_name='Thread',uri_segment='thread',current_session_id='s-asking' WHERE id='asking';
                 UPDATE runs SET issue_id='i-a',project_id='p' WHERE id='r-asking';
                 INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
                 VALUES('live-turn','s-asking','r-asking','asking',1,'running','initial',1,1);
                 UPDATE jobs SET current_turn_id='live-turn' WHERE id='asking';",
            )
            .await
            .unwrap();
            let mut snapshot: Value = serde_json::from_str(
                &crate::test_support::shipping_execution_snapshot_json("i-a", "p"),
            )
            .unwrap();
            let mut set_fence = |fence: &str| {
                snapshot["agents"]["builder"] = json!({"id":"builder","name":"Builder","description":"","prompt":"","fence":fence});
                snapshot.to_string()
            };
            db.execute(
                "UPDATE executions SET snapshot=?1 WHERE id='a'",
                [set_fence("deny")],
            )
            .await
            .unwrap();
            // A full line of two: devops's working entry and its PR waiter.
            // `c` is devops's too, ready to run but below the line.
            seed_job(db, "foreign", "foreign-worker", "running").await;
            seed_job(db, "foreign-two", "foreign-review", "complete").await;
            seed_job(db, "c", "c-work", "pending").await;
            db.execute_script(
                "INSERT INTO merge_requests
                   (id,job_id,project_id,issue_id,title,source_branch,target_branch,status,merge_method,opened_at,updated_at)
                 VALUES('foreign-pr','foreign-review','p','i-foreign-two','PR','review','main','open','squash',1,1);
                 INSERT INTO run_queue(execution_id,issue_id,rank,added_at,seat_place) VALUES
                   ('foreign','i-foreign',1,1,1),('a','i-a',2,1,0),
                   ('foreign-two','i-foreign-two',3,1,2),('b','i-b',4,1,0),('c','i-c',5,1,0);",
            )
            .await
            .unwrap();
            cairn_core::internal::execution::queue::testing::seed_stored_status(db).await;
            orch.update_settings(cairn_core::models::UpdateSettings {
                max_concurrent_executions: Some(2),
                ..Default::default()
            })
            .unwrap();
            let order = || async {
                queue::stored_rows(db)
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|r| r.execution_id)
                    .collect::<Vec<_>>()
            };
            let count = |sql: &'static str| async move {
                db.query_opt_i64(sql, ()).await.unwrap().unwrap_or(0)
            };
            let before = order().await;
            assert!(!queue::read(&orch).await.unwrap().runs("c"));
            let mut request = McpCallbackRequest {
                answer_bound_ms: None,
                thread_id: None,
                cwd: "/tmp".into(),
                run_id: Some("r-asking".into()),
                tool: "write".into(),
                payload: json!({}),
                tool_use_id: Some("park-foreign".into()),
                origin: None,
                callback_id: None,
            };

            // Parking another thread's entry stays refused, naming whose.
            let error = apply(&orch, &request, json!({"park":{"execution":"c"}}))
                .await
                .unwrap_err()
                .error;
            assert!(
                error.contains("which belongs to devops,")
                    && error.contains("Ask the devops thread or the operator to park it"),
                "{error}"
            );

            // A noninteractive run cannot ask, and is told whose entry it is.
            request.tool_use_id = Some("noninteractive-foreign".into());
            request.payload = json!({"changes":[{"target":"cairn://p/p/queue","mode":"patch","payload":{"move":{"execution":"c","position":1}}}]});
            let refused: Value =
                serde_json::from_str(&write::handle_write(&orch, &request).await).unwrap();
            let error = refused["failures"][0]["error"].as_str().unwrap_or_default();
            assert!(
                error.contains("noninteractive") && error.contains("belongs to devops"),
                "{refused}"
            );
            assert_eq!(count("SELECT COUNT(*) FROM permission_requests").await, 0);
            db.execute(
                "UPDATE executions SET snapshot=?1 WHERE id='a'",
                [set_fence("ask")],
            )
            .await
            .unwrap();

            // The ask: one card, nothing moved, the reply says so.
            request.tool_use_id = Some("foreign-ask".into());
            let result: Value =
                serde_json::from_str(&write::handle_write(&orch, &request).await).unwrap();
            assert!(result.get("failures").is_none(), "{result}");
            assert_eq!(
                result["applied"][0]["summary"].as_str().unwrap(),
                "Asked the operator to move p/5 (devops) to position 1; nothing has moved; the \
                 outcome will arrive as a wake."
            );
            assert_eq!(order().await, before);
            assert_eq!(count("SELECT COUNT(*) FROM queue_overrides").await, 0);
            assert_eq!(count("SELECT COUNT(*) FROM permission_requests").await, 1);
            let (ask_id, input) = db
                .query_opt(
                    "SELECT id,tool_input FROM permission_requests WHERE status='pending'",
                    (),
                    |row| Ok((row.text(0)?, row.text(1)?)),
                )
                .await
                .unwrap()
                .unwrap();
            let detail = authority::parse_authority_detail(&input).unwrap();
            assert!(detail.queue_move_ask);
            assert_eq!(
                detail.queue_move_owner,
                Some(QueueMoveOwner {
                    thread_id: Some("t-devops".into()),
                    thread_name: "devops".into(),
                })
            );
            let preview = detail.authority.facts.queue_move.as_ref().unwrap();
            assert_eq!(preview.asking_thread, "harness");
            assert_eq!(preview.owner_thread.as_deref(), Some("devops"));
            assert_eq!((preview.issue_ref.as_str(), preview.to), ("p/5", 1));

            // Answered "Always": a queue card still approves its act once.
            let answer = || {
                permission::PermissionAnswer::from_operator(
                    if approve {
                        permission::PermissionDecision::Allow
                    } else {
                        permission::PermissionDecision::Deny
                    },
                    permission::testing::desktop_approval(),
                )
                .with_lifetime(Some(AuthorityLifetimeKind::Standing))
            };
            let outcome = permission::resolve_permission_request(&orch, &ask_id, answer())
                .await
                .unwrap();
            assert!(!outcome.duplicate);
            let notice = db
                .query_text(
                    "SELECT content FROM queued_messages WHERE id=?1",
                    [ask_id.clone()],
                )
                .await
                .unwrap()
                .unwrap();
            let pushes_to_owner = || {
                count(
                    "SELECT COUNT(*) FROM attention_pushes
                     WHERE recipient='devops-session' AND key LIKE 'queue-moved-by-other:%'",
                )
            };
            if approve {
                assert_eq!(order().await[0], "c");
                // The approved act claims a seat, taken from the waiter, not
                // from running work (tenet 1519).
                let seated = queue::read(&orch).await.unwrap();
                assert!(seated.runs("c") && seated.runs("foreign") && !seated.runs("foreign-two"));
                assert_eq!(count("SELECT COUNT(*) FROM queue_overrides").await, 1);
                let audit: Value = serde_json::from_str(
                    &db.query_text(
                        "SELECT actor_json FROM queue_overrides WHERE execution_id='c'",
                        (),
                    )
                    .await
                    .unwrap()
                    .unwrap(),
                )
                .unwrap();
                assert_eq!(audit["run_id"], "r-asking", "the asker is recorded");
                assert!(
                    notice.contains("Queue move approved: the entry is now at position 1."),
                    "{notice}"
                );
                // The owner hears it once, passively, with who asked.
                assert_eq!(pushes_to_owner().await, 1);
                let (line, wake) = db
                    .query_opt(
                        "SELECT content_ref, wake FROM attention_pushes WHERE recipient='devops-session'",
                        (),
                        |row| Ok((row.text(0)?, row.text(1)?)),
                    )
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(wake, Wake::Passive.as_str());
                assert_eq!(
                    line,
                    "Queue: harness moved your entry p/5 to position 1 with the operator's single-use approval."
                );
            } else {
                assert_eq!(order().await, before);
                assert_eq!(count("SELECT COUNT(*) FROM queue_overrides").await, 0);
                assert!(
                    notice.contains("Queue move refused. The entry is now at position "),
                    "{notice}"
                );
                assert_eq!(pushes_to_owner().await, 0);
            }

            // A second answer has no effect: the move applied at most once.
            let overrides = count("SELECT COUNT(*) FROM queue_overrides").await;
            assert!(
                permission::resolve_permission_request(&orch, &ask_id, answer())
                    .await
                    .unwrap()
                    .duplicate
            );
            assert_eq!(
                count("SELECT COUNT(*) FROM queue_overrides").await,
                overrides
            );
            assert_eq!(pushes_to_owner().await, i64::from(approve));

            // The approval was spent: another move of the entry asks again.
            request.tool_use_id = Some("foreign-ask-again".into());
            request.payload = json!({"changes":[{"target":"cairn://p/p/queue","mode":"patch","payload":{"move":{"execution":"c","position":2}}}]});
            let order_before = order().await;
            let again: Value =
                serde_json::from_str(&write::handle_write(&orch, &request).await).unwrap();
            assert!(
                again["applied"][0]["summary"]
                    .as_str()
                    .is_some_and(|s| s.contains("nothing has moved")),
                "{again}"
            );
            assert_eq!(order().await, order_before);
            assert_eq!(
                count("SELECT COUNT(*) FROM permission_requests WHERE status='pending'").await,
                1
            );
        }
    }

    /// The filing reply's best position without approval and the move's own
    /// decision are one computation: a move to the hinted position, on an
    /// unchanged queue, applies without asking anyone. A move to a position
    /// that needs approval, sent without askOperator, takes the nearest one
    /// that needs none, names it, and files nothing with the operator.
    #[tokio::test]
    async fn the_filing_hint_needs_no_approval_and_a_move_past_it_asks_no_one() {
        let orch = crate::test_support::test_orchestrator(
            cairn_core::internal::storage::migrated_test_db("queue-hint.db").await,
        );
        let db = &orch.db.local;
        cairn_core::threads::db_store::use_test_path(
            "queue-hint-own",
            orch.config_dir.join("queue-hint-thread.db"),
        );
        seed_project(db).await;
        for (number, id) in [(1, "foreign"), (2, "sibling"), (3, "subject")] {
            seed_execution(db, number, id).await;
        }
        db.execute_script(
            "INSERT INTO threads(id,project_id,name,created_at,updated_at)
               VALUES('queue-hint-own','p','queue-hint-own',1,1),('queue-hint-other','p','queue-hint-other',1,1);
             UPDATE issues SET parent_thread_id='queue-hint-own' WHERE id IN ('i-sibling','i-subject');
             UPDATE issues SET parent_thread_id='queue-hint-other' WHERE id='i-foreign';",
        )
        .await
        .unwrap();
        // One seat, held by the other thread's working entry; both own
        // entries want one and wait in line behind it.
        seed_job(db, "foreign", "foreign-worker", "running").await;
        seed_job(db, "sibling", "sibling-job", "pending").await;
        seed_job(db, "subject", "asking", "pending").await;
        db.execute_script(
            "UPDATE jobs SET thread_id='queue-hint-own',node_name='Thread',uri_segment='thread' WHERE id='asking';
             UPDATE runs SET issue_id='i-subject',project_id='p' WHERE id='r-asking';
             INSERT INTO run_queue(execution_id,issue_id,rank,added_at,seat_place) VALUES
               ('foreign','i-foreign',1,1,1),('sibling','i-sibling',2,1,0),('subject','i-subject',3,1,0);",
        )
        .await
        .unwrap();
        queue::testing::seed_stored_status(db).await;
        orch.update_settings(cairn_core::models::UpdateSettings {
            max_concurrent_executions: Some(1),
            ..Default::default()
        })
        .unwrap();
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/tmp".into(),
            run_id: Some("r-asking".into()),
            tool: "write".into(),
            payload: json!({}),
            tool_use_id: None,
            origin: None,
            callback_id: None,
        };
        let order = || async {
            queue::stored_rows(db)
                .await
                .unwrap()
                .into_iter()
                .map(|row| row.execution_id)
                .collect::<Vec<_>>()
        };
        let asks = || async {
            db.query_opt_i64("SELECT COUNT(*) FROM permission_requests", ())
                .await
                .unwrap()
        };

        let filed = cairn_core::internal::execution::placement::filing::capture(
            &orch, "subject", "p", None,
        )
        .await
        .unwrap();
        assert_eq!(filed.front, Some(2), "{filed:?}");
        assert!(filed.seat_taking.is_empty(), "{filed:?}");
        assert!(
            filed
                .filing_line()
                .contains("it is at position 3, 2nd in line for a seat."),
            "{}",
            filed.filing_line()
        );

        let reply = apply(
            &orch,
            &request,
            json!({"move":{"execution":"subject","position":2}}),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            reply.starts_with("Moved to position 2, 1st in line for a seat")
                && reply.contains("no approval needed"),
            "{reply}"
        );
        assert_eq!(order().await, ["foreign", "subject", "sibling"]);
        assert_eq!(asks().await, Some(0));

        // Position 1 is the other thread's: the sibling takes position 2,
        // the nearest that needs no approval, and the reply says how to ask.
        let reply = apply(
            &orch,
            &request,
            json!({"move":{"execution":"sibling","position":1}}),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            reply.starts_with("Moved to position 2, 1st in line for a seat")
                && reply.contains(
                    "Position 1 needs the operator's approval, so the move took position 2 \
                     instead, the nearest that needs none and takes no seat; nothing was asked."
                )
                && reply.contains("position:1,askOperator:true"),
            "{reply}"
        );
        assert_eq!(order().await, ["foreign", "sibling", "subject"]);
        assert_eq!(asks().await, Some(0));

        // Already at the nearest free position: nothing moves or is asked.
        let overrides = db
            .query_opt_i64("SELECT COUNT(*) FROM queue_overrides", ())
            .await
            .unwrap();
        let reply = apply(
            &orch,
            &request,
            json!({"move":{"execution":"sibling","position":1}}),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            reply.contains("so nothing moved and nothing was asked"),
            "{reply}"
        );
        assert_eq!(order().await, ["foreign", "sibling", "subject"]);
        assert_eq!(asks().await, Some(0));
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM queue_overrides", ())
                .await
                .unwrap(),
            overrides
        );
    }

    /// One thread's running `r` (p/1, seat 1), another thread's running `f`
    /// (p/2, seat 2), then the first thread's waiting `w` (p/3) and `w2` (p/4).
    /// Two seats. The asking run is `r`'s, in a thread that may ask the
    /// operator.
    async fn seat_queue(name: &str) -> (Orchestrator, McpCallbackRequest) {
        let orch = crate::test_support::test_orchestrator(
            cairn_core::internal::storage::migrated_test_db(&format!("{name}.db")).await,
        );
        let db = &orch.db.local;
        let own = format!("{name}-own");
        cairn_core::threads::db_store::use_test_path(
            &own,
            orch.config_dir.join(format!("{name}-thread.db")),
        );
        seed_project(db).await;
        for (number, id) in [(1, "r"), (2, "f"), (3, "w"), (4, "w2")] {
            seed_execution(db, number, id).await;
        }
        db.execute_script(format!(
            "INSERT INTO threads(id,project_id,name,created_at,updated_at)
               VALUES('{own}','p','{own}',1,1),('{name}-other','p','{name}-other',1,1);
             UPDATE issues SET parent_thread_id='{own}' WHERE id IN ('i-r','i-w','i-w2');
             UPDATE issues SET parent_thread_id='{name}-other' WHERE id='i-f';"
        ))
        .await
        .unwrap();
        seed_job(db, "r", "asking", "running").await;
        seed_job(db, "f", "f-work", "running").await;
        seed_job(db, "w", "w-work", "pending").await;
        seed_job(db, "w2", "w2-work", "pending").await;
        db.execute_script(format!(
            "UPDATE jobs SET thread_id='{own}',agent_config_id='builder',node_name='Thread',uri_segment='thread',current_session_id='s-asking' WHERE id='asking';
             UPDATE runs SET issue_id='i-r',project_id='p' WHERE id='r-asking';
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
             VALUES('live-turn','s-asking','r-asking','asking',1,'running','initial',1,1);
             UPDATE jobs SET current_turn_id='live-turn' WHERE id='asking';
             INSERT INTO run_queue(execution_id,issue_id,rank,added_at,seat_place) VALUES
               ('r','i-r',1,1,1),('f','i-f',2,1,2),('w','i-w',3,1,0),('w2','i-w2',4,1,0);"
        ))
        .await
        .unwrap();
        let mut snapshot: Value = serde_json::from_str(
            &crate::test_support::shipping_execution_snapshot_json("i-r", "p"),
        )
        .unwrap();
        snapshot["agents"]["builder"] =
            json!({"id":"builder","name":"Builder","description":"","prompt":"","fence":"ask"});
        db.execute(
            "UPDATE executions SET snapshot=?1 WHERE id='r'",
            [snapshot.to_string()],
        )
        .await
        .unwrap();
        queue::testing::seed_stored_status(db).await;
        orch.update_settings(cairn_core::models::UpdateSettings {
            max_concurrent_executions: Some(2),
            ..Default::default()
        })
        .unwrap();
        let state = queue::read(&orch).await.unwrap();
        let shown: Vec<&str> = state
            .items
            .iter()
            .map(|item| item.execution_id.as_str())
            .collect();
        assert_eq!(shown, ["r", "f", "w", "w2"]);
        assert!(state.runs("r") && state.runs("f"));
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/tmp".into(),
            run_id: Some("r-asking".into()),
            tool: "write".into(),
            payload: json!({}),
            tool_use_id: None,
            origin: None,
            callback_id: None,
        };
        (orch, request)
    }

    async fn stored_order(db: &cairn_core::internal::storage::LocalDb) -> Vec<String> {
        queue::stored_rows(db)
            .await
            .unwrap()
            .into_iter()
            .map(|row| row.execution_id)
            .collect()
    }

    async fn count(db: &cairn_core::internal::storage::LocalDb, sql: &str) -> i64 {
        db.query_opt_i64(sql, ()).await.unwrap().unwrap_or(0)
    }

    /// A move never costs another entry its seat unless it says takeSeat. A
    /// move to a position held by the thread's own running entry is refused
    /// and changes nothing; with takeSeat:true it takes the seat and records
    /// the loss as deliberate; takeSeat naming the entry swaps the two.
    #[tokio::test]
    async fn an_own_move_takes_a_running_seat_only_with_take_seat() {
        let (orch, request) = seat_queue("queue-seat-refused").await;
        let db = &orch.db.local;
        let before = queue::stored_rows(db).await.unwrap();
        let error = apply(
            &orch,
            &request,
            json!({"move":{"execution":"w","position":1}}),
        )
        .await
        .unwrap_err()
        .error;
        assert!(
            error.starts_with(
                "Nothing moved. Taking position 1 would cost p/1 its seat, and it is running, \
                 so its work would stop at its next safe boundary."
            ) && error.contains("p/3 is already at position 3, the front of your line")
                && error.contains("takeSeat:true")
                && error.contains("takeSeat:\"p/1\""),
            "{error}"
        );
        assert_eq!(queue::stored_rows(db).await.unwrap(), before);
        assert_eq!(count(db, "SELECT COUNT(*) FROM queue_overrides").await, 0);
        assert_eq!(
            count(db, "SELECT COUNT(*) FROM permission_requests").await,
            0
        );
        assert!(queue::read(&orch).await.unwrap().runs("r"));

        // From further back the refusal points at the front of the line.
        let error = apply(
            &orch,
            &request,
            json!({"move":{"execution":"w2","position":1}}),
        )
        .await
        .unwrap_err()
        .error;
        assert!(
            error.contains("move it to position:\"front\" (now position 3)"),
            "{error}"
        );

        // On purpose: the seat changes hands and the receipt names whose.
        let reply = apply(
            &orch,
            &request,
            json!({"move":{"execution":"w","position":1,"takeSeat":true}}),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            reply.starts_with("Moved to position 1") && reply.contains("p/1 gave up its seat"),
            "{reply}"
        );
        let after = queue::read(&orch).await.unwrap();
        assert!(after.runs("w") && after.runs("f") && !after.runs("r"));
        assert_eq!(
            db.query_opt_text(
                "SELECT cause FROM queue_seat_losses WHERE execution_id='r'",
                ()
            )
            .await
            .unwrap()
            .as_deref(),
            Some("own_seat_taken")
        );

        // A swap names the entry that gives way; that entry takes the
        // mover's slot. One that holds no seat of the thread's is refused,
        // naming the ones that do.
        let (orch, request) = seat_queue("queue-seat-swap").await;
        let db = &orch.db.local;
        let error = apply(
            &orch,
            &request,
            json!({"move":{"execution":"w2","takeSeat":"p/2"}}),
        )
        .await
        .unwrap_err()
        .error;
        assert!(
            error.starts_with("Refused: takeSeat names cairn://p/p/2/executions/1")
                && error.contains("seats: p/1 (running)."),
            "{error}"
        );
        assert_eq!(count(db, "SELECT COUNT(*) FROM queue_overrides").await, 0);
        let reply = apply(
            &orch,
            &request,
            json!({"move":{"execution":"w2","takeSeat":"p/1"}}),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(reply.contains("p/1 gave up its seat"), "{reply}");
        assert_eq!(stored_order(db).await, ["w2", "f", "w", "r"]);
        let after = queue::read(&orch).await.unwrap();
        assert!(after.runs("w2") && after.runs("f") && !after.runs("r"));
        assert_eq!(
            db.query_opt_text(
                "SELECT cause FROM queue_seat_losses WHERE execution_id='r'",
                ()
            )
            .await
            .unwrap()
            .as_deref(),
            Some("own_seat_taken")
        );
    }

    /// A position that needs approval, sent without askOperator, takes the
    /// nearest position that needs none and takes no seat, though the nearest
    /// free one is a running seat; the reply offers the front and what each
    /// seat would cost. `"front"` and the filing hint's front agree, and an
    /// askOperator move holds a seat-free position while it waits.
    #[tokio::test]
    async fn a_substitute_or_front_position_never_takes_a_seat() {
        let (orch, request) = seat_queue("queue-seat-nearest").await;
        let db = &orch.db.local;
        // An unpinned entry already at the front: nothing is written or
        // pinned, and the reply says so.
        let before = queue::stored_rows(db).await.unwrap();
        let reply = apply(
            &orch,
            &request,
            json!({"move":{"execution":"w","position":"front"}}),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            reply.contains("Position 3 is already the front of your line")
                && reply.contains("nothing was written or pinned"),
            "{reply}"
        );
        assert_eq!(queue::stored_rows(db).await.unwrap(), before);
        assert_eq!(count(db, "SELECT COUNT(*) FROM queue_overrides").await, 0);
        assert_eq!(
            count(db, "SELECT COUNT(*) FROM queue_position_locks").await,
            0
        );
        let filed =
            cairn_core::internal::execution::placement::filing::capture(&orch, "w2", "p", None)
                .await
                .unwrap();
        assert_eq!(filed.front, Some(3), "{filed:?}");
        assert_eq!(filed.seat_taking, [(1, vec!["p/1".to_string()])]);
        assert!(
            filed.filing_line().contains(
                "Front of your line: position 3 (it takes no seat; or name \
                 position:\"front\"). Position 1 would cost your p/1 its seat"
            ),
            "{}",
            filed.filing_line()
        );

        // Position 2 is the other thread's. The nearest free position is 1,
        // p/1's running seat; the move takes 3 instead and asks no one.
        let reply = apply(
            &orch,
            &request,
            json!({"move":{"execution":"w2","position":2}}),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            reply.starts_with("Moved to position 3")
                && reply.contains(
                    "Position 2 needs the operator's approval, so the move took position 3 \
                     instead, the nearest that needs none and takes no seat; nothing was asked."
                )
                && reply.contains("Front of your line: position 3")
                && reply.contains("Position 1 would cost p/1 its seat")
                && reply.contains("position:2,askOperator:true"),
            "{reply}"
        );
        assert_eq!(stored_order(db).await, ["r", "f", "w2", "w"]);
        let state = queue::read(&orch).await.unwrap();
        assert!(state.runs("r") && state.runs("f"));
        assert_eq!(
            count(db, "SELECT COUNT(*) FROM permission_requests").await,
            0
        );
        assert_eq!(count(db, "SELECT COUNT(*) FROM queue_seat_losses").await, 0);

        // "front" on an entry already there moves nothing.
        let reply = apply(
            &orch,
            &request,
            json!({"move":{"execution":"w2","position":"front"}}),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            reply.contains("Position 3 is already the front of your line"),
            "{reply}"
        );

        // "front" from the back: ahead of every own waiting entry, behind
        // the own seat, nothing stopped, nothing asked, and pinned.
        let reply = apply(
            &orch,
            &request,
            json!({"move":{"execution":"w","position":"front"}}),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(reply.starts_with("Moved to position 3"), "{reply}");
        assert_eq!(stored_order(db).await, ["r", "f", "w", "w2"]);
        let state = queue::read(&orch).await.unwrap();
        assert!(state.runs("r") && state.runs("f"));
        assert_eq!(
            count(db, "SELECT COUNT(*) FROM permission_requests").await,
            0
        );
        assert_eq!(
            count(
                db,
                "SELECT COUNT(*) FROM queue_position_locks WHERE execution_id='w'"
            )
            .await,
            1
        );

        // askOperator: one ask, and meanwhile a position that takes no seat.
        let (orch, request) = seat_queue("queue-seat-ask").await;
        let db = &orch.db.local;
        let reply = apply(
            &orch,
            &request,
            json!({"move":{"execution":"w2","position":2,"askOperator":true}}),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            reply.starts_with("Moved to position 3")
                && reply.contains("Asked the operator to move")
                && reply.contains("without taking a seat"),
            "{reply}"
        );
        assert_eq!(
            count(
                db,
                "SELECT COUNT(*) FROM permission_requests WHERE status='pending'"
            )
            .await,
            1
        );
        let state = queue::read(&orch).await.unwrap();
        assert!(state.runs("r") && state.runs("f"));
        assert_eq!(count(db, "SELECT COUNT(*) FROM queue_seat_losses").await, 0);
    }

    /// `execution` takes the execution's URI or its issue as well as the raw
    /// id. An issue means its one queued execution and is refused when that is
    /// not exactly one; a URI or issue reply names how it was read.
    #[tokio::test]
    async fn queue_actions_name_an_execution_by_uri_issue_or_raw_id() {
        let orch = crate::test_support::test_orchestrator(
            cairn_core::internal::storage::migrated_test_db("thread-queue-forms.db").await,
        );
        let db = &orch.db.local;
        cairn_core::threads::db_store::use_test_path(
            "queue-forms-own",
            orch.config_dir.join("queue-forms-thread.db"),
        );
        seed_project(db).await;
        for (number, id) in [(1, "a"), (2, "b")] {
            seed_execution(db, number, id).await;
        }
        db.execute_script(
            "INSERT INTO threads(id,project_id,name,created_at,updated_at)
               VALUES('queue-forms-own','p','queue-forms-own',1,1);
             UPDATE issues SET parent_thread_id='queue-forms-own' WHERE id IN ('i-a','i-b');
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at,parent_thread_id)
               VALUES('i-idle','p',3,'I','active',1,1,'queue-forms-own');",
        )
        .await
        .unwrap();
        seed_job(db, "a", "asking", "pending").await;
        db.execute_script(
            "UPDATE jobs SET thread_id='queue-forms-own',node_name='Thread',uri_segment='thread' WHERE id='asking';
             UPDATE runs SET issue_id='i-a',project_id='p' WHERE id='r-asking';",
        )
        .await
        .unwrap();
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/tmp".into(),
            run_id: Some("r-asking".into()),
            tool: "write".into(),
            payload: json!({}),
            tool_use_id: None,
            origin: None,
            callback_id: None,
        };
        queue::read(&orch).await.unwrap();
        let rank = |id: &'static str| {
            let orch = orch.clone();
            async move { queue::read(&orch).await.unwrap().item(id).unwrap().rank }
        };
        let parked = |id: &'static str| {
            let orch = orch.clone();
            async move { queue::read(&orch).await.unwrap().item(id).unwrap().parked }
        };

        // A grant binds the resolved execution, so one issued for the raw id
        // covers every form that names the same execution and position.
        grant(
            &orch,
            &request,
            &json!({"move":{"execution":"b","position":1}}),
        )
        .await;
        grant(
            &orch,
            &request,
            &json!({"move":{"execution":"a","position":1}}),
        )
        .await;
        grant(&orch, &request, &json!({"park":{"execution":"a"}})).await;
        grant(&orch, &request, &json!({"unpark":{"execution":"a"}})).await;

        // The execution's canonical URI.
        let reply = apply(
            &orch,
            &request,
            json!({"move":{"execution":"cairn://p/p/2/executions/1","position":1}}),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            reply.starts_with(
                "Adjusted: `payload.move.execution` `cairn://p/p/2/executions/1` \u{2192} execution id `b`."
            ),
            "{reply}"
        );
        // Waiting with nothing due, b shows below the working entry a.
        assert!(
            reply.contains("Moved to position 2") && reply.contains("no approval needed"),
            "{reply}"
        );
        assert!(rank("b").await < rank("a").await);

        // The issue's URI and its short reference, each its one queued execution.
        for issue in ["cairn://p/p/1", "p/1"] {
            let reply = apply(
                &orch,
                &request,
                json!({"move":{"execution":issue,"position":1}}),
            )
            .await
            .unwrap()
            .unwrap();
            assert!(
                reply.starts_with(&format!(
                    "Adjusted: `payload.move.execution` `{issue}` \u{2192} `cairn://p/p/1/executions/1` (p/1's one execution in the queue)."
                )),
                "{reply}"
            );
            assert!(rank("a").await < rank("b").await);
        }

        // The raw id, unchanged: no Adjusted line.
        let reply = apply(
            &orch,
            &request,
            json!({"move":{"execution":"b","position":1}}),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            reply,
            "Moved to position 2; no seat changed hands. Previous position: 2; no approval needed."
        );
        assert!(rank("b").await < rank("a").await);

        // A sibling action: park by issue, unpark by execution URI.
        let reply = apply(&orch, &request, json!({"park":{"execution":"p/1"}}))
            .await
            .unwrap()
            .unwrap();
        assert!(
            reply.starts_with("Adjusted: `payload.park.execution` `p/1`"),
            "{reply}"
        );
        assert!(parked("a").await);
        let reply = apply(
            &orch,
            &request,
            json!({"unpark":{"execution":"cairn://p/p/1/executions/1"}}),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            reply.starts_with("Adjusted: `payload.unpark.execution`"),
            "{reply}"
        );
        assert!(!parked("a").await);

        let overrides = || async {
            db.query_opt_i64("SELECT COUNT(*) FROM queue_overrides", ())
                .await
                .unwrap()
        };
        let before = overrides().await;

        // An issue with no execution in the queue, for move and for park.
        for payload in [
            json!({"move":{"execution":"cairn://p/p/3","position":1}}),
            json!({"park":{"execution":"p/3"}}),
        ] {
            let error = apply(&orch, &request, payload).await.unwrap_err().error;
            assert!(
                error.contains("p/3 has no execution in this runner's queue"),
                "{error}"
            );
        }
        // An execution URI that addresses nothing.
        let error = apply(
            &orch,
            &request,
            json!({"move":{"execution":"cairn://p/p/2/executions/9","position":1}}),
        )
        .await
        .unwrap_err()
        .error;
        assert!(
            error.contains("cairn://p/p/2/executions/9 was not found"),
            "{error}"
        );
        assert_eq!(overrides().await, before, "a refusal changes nothing");

        // An issue with two executions in the queue is refused, naming both.
        db.execute_script(
            "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,lifecycle,released_at)
               VALUES('b-peer','recipe-default','i-b','p','running',1,2,'pending',1);",
        )
        .await
        .unwrap();
        queue::read(&orch).await.unwrap();
        let before = overrides().await;
        for payload in [
            json!({"move":{"execution":"cairn://p/p/2","position":1}}),
            json!({"park":{"execution":"p/2"}}),
        ] {
            let error = apply(&orch, &request, payload).await.unwrap_err().error;
            assert!(
                error.contains(
                    "p/2 has 2 executions in this runner's queue: cairn://p/p/2/executions/1, cairn://p/p/2/executions/2"
                ),
                "{error}"
            );
        }
        assert_eq!(overrides().await, before, "a refusal changes nothing");
    }

    #[tokio::test]
    async fn thread_queue_dispatch_resolves_named_protection_and_records_real_evidence() {
        let orch = crate::test_support::test_orchestrator(
            cairn_core::internal::storage::migrated_test_db("thread-queue-protection.db").await,
        );
        let db = &orch.db.local;
        cairn_core::threads::db_store::use_test_path(
            "queue-dispatch-own",
            orch.config_dir.join("queue-thread.db"),
        );
        seed_project(db).await;
        for (number, id) in [(1, "a"), (2, "b"), (3, "foreign")] {
            seed_execution(db, number, id).await;
        }
        db.execute_script(
            "INSERT INTO threads(id,project_id,name,created_at,updated_at)
               VALUES('queue-dispatch-own','p','queue-dispatch-own',1,1),('queue-dispatch-other','p','queue-dispatch-other',1,1);
             UPDATE issues SET parent_thread_id='queue-dispatch-own' WHERE id IN ('i-a','i-b');
             UPDATE issues SET parent_thread_id='queue-dispatch-other' WHERE id='i-foreign';",
        )
        .await
        .unwrap();
        seed_job(db, "a", "asking", "pending").await;
        db.execute_script(
            "UPDATE jobs SET thread_id='queue-dispatch-own',node_name='Thread',uri_segment='thread' WHERE id='asking';
             UPDATE runs SET issue_id='i-a',project_id='p' WHERE id='r-asking';"
        ).await.unwrap();
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            // Deliberately forged display context: the run's job owns authority.
            thread_id: Some("queue-dispatch-other".into()),
            cwd: "/tmp".into(),
            run_id: Some("r-asking".into()),
            tool: "write".into(),
            payload: json!({"actor":"operator","thread_id":"queue-dispatch-other"}),
            tool_use_id: None,
            origin: None,
            callback_id: None,
        };
        queue::read(&orch).await.unwrap();
        // The visible reason follows only this execution's current membership.
        db.execute_script(
            "INSERT INTO queue_placements(id,execution_id,membership_id,status,reason)
             SELECT 'resource-applied','a',membership_id,'applied','Ranked by pairwise v1'
             FROM run_queue WHERE execution_id='a';
             UPDATE queue_placement_jobs SET state='completed';
             UPDATE queue_placement_jobs SET id='resource-insertion',state='pending'
             WHERE kind='insertion' AND execution_id='a'
               AND membership_id=(SELECT membership_id FROM run_queue WHERE execution_id='a');",
        )
        .await
        .unwrap();
        for state in ["pending", "leased", "completed"] {
            db.execute(
                "UPDATE queue_placement_jobs SET state=?1 WHERE id='resource-insertion'",
                [state],
            )
            .await
            .unwrap();
            let view = crate::queue::view(&orch).await.unwrap();
            let a = view
                .items
                .iter()
                .find(|row| row.item.execution_id == "a")
                .unwrap();
            assert_eq!(
                a.placement_reason.as_deref(),
                Some(if state == "completed" {
                    "Ranked by pairwise v1"
                } else {
                    "ranking pending"
                })
            );
            let b = view
                .items
                .iter()
                .find(|row| row.item.execution_id == "b")
                .unwrap();
            assert_eq!(b.placement_reason, None);
            let rendered = crate::queue::render(&view);
            assert_eq!(rendered.contains("ranking pending"), state != "completed");
            assert_eq!(
                rendered.contains("Ranked by pairwise v1"),
                state == "completed"
            );
        }
        db.execute_script(
            "UPDATE queue_placement_jobs SET state='pending',membership_id='old-membership'
             WHERE id='resource-insertion';",
        )
        .await
        .unwrap();
        let view = crate::queue::view(&orch).await.unwrap();
        assert_eq!(
            view.items
                .iter()
                .find(|row| row.item.execution_id == "a")
                .unwrap()
                .placement_reason
                .as_deref(),
            Some("Ranked by pairwise v1")
        );
        db.execute_script(
            "UPDATE queue_placement_jobs SET kind='rescore',
             membership_id=(SELECT membership_id FROM run_queue WHERE execution_id='a')
             WHERE id='resource-insertion';",
        )
        .await
        .unwrap();
        let view = crate::queue::view(&orch).await.unwrap();
        assert_eq!(
            view.items
                .iter()
                .find(|row| row.item.execution_id == "a")
                .unwrap()
                .placement_reason
                .as_deref(),
            Some("Ranked by pairwise v1")
        );
        // Another thread's entry may not be parked; the refusal names whose.
        let foreign = json!({"park":{"execution":"foreign"}});
        let error = apply(&orch, &request, foreign).await.unwrap_err();
        assert!(
            error
                .error
                .contains("Ask the queue-dispatch-other thread or the operator to park it"),
            "{}",
            error.error
        );
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM queue_overrides", ())
                .await
                .unwrap(),
            Some(0)
        );

        // Put A before B without assuming the baseline's tie-breaking order.
        let move_a = json!({"move":{"execution":"a","position":1}});
        grant(&orch, &request, &move_a).await;
        apply(&orch, &request, move_a).await.unwrap();

        let owner = Owner {
            project_id: "p".into(),
            thread_id: Some("queue-dispatch-own".into()),
        };
        let snapshot = queue::placement_snapshot(&orch, &owner).await.unwrap();
        let a = &snapshot.texts["a"];
        let b = &snapshot.texts["b"];
        let (outcome, sums, margin, reason) = combine([0.8, 0.1, 0.1], [0.1, 0.8, 0.1]);
        let evidence = ComparisonEvidence {
            scorer: SCORER.into(),
            version: VERSION,
            context_version: snapshot.context.version.clone(),
            a: a.issue_id.clone(),
            b: b.issue_id.clone(),
            a_text_hash: a.text_hash.clone(),
            b_text_hash: b.text_hash.clone(),
            forward_input: snapshot.context.render(a, b),
            reverse_input: snapshot.context.render(b, a),
            forward: json!({"probabilities":[0.8,0.1,0.1]}),
            reverse: json!({"probabilities":[0.1,0.8,0.1]}),
            mapped_sums: Some(sums),
            margin: Some(margin),
            outcome,
            reason: reason.into(),
        };
        db.execute(
            "INSERT INTO queue_comparisons
             (id,project_id,owner_key,execution_id,membership_id,issue_a,issue_b,
              text_hash_a,text_hash_b,context_version,scorer,scorer_version,payload)
             SELECT 'actual-a-before-b','p',owner_key,execution_id,membership_id,
              ?1,?2,?3,?4,?5,?6,?7,?8 FROM run_queue WHERE execution_id='a'",
            cairn_db::turso::params![
                evidence.a.clone(),
                evidence.b.clone(),
                evidence.a_text_hash.clone(),
                evidence.b_text_hash.clone(),
                evidence.context_version.clone(),
                evidence.scorer.clone(),
                i64::from(evidence.version),
                serde_json::to_string(&evidence).unwrap()
            ],
        )
        .await
        .unwrap();

        let move_b = json!({"move":{"execution":"b","position":1}});
        grant(&orch, &request, &move_b).await;
        apply(&orch, &request, move_b).await.unwrap();
        let expected_actor =
            serde_json::to_value(resolve_actor(&orch, &request).await.unwrap().principal).unwrap();
        let audit: Value = serde_json::from_str(&db.query_text(
            "SELECT actor_json FROM queue_overrides WHERE execution_id='b' AND operation='move'", ()
        ).await.unwrap().unwrap()).unwrap();
        assert_eq!(audit, expected_actor);
        assert_eq!(audit["run_id"], "r-asking");
        let contradicted: Vec<String> = serde_json::from_str(&db.query_text(
            "SELECT comparison_ids_json FROM queue_overrides WHERE execution_id='b' AND operation='move'", ()
        ).await.unwrap().unwrap()).unwrap();
        assert_eq!(contradicted, vec!["actual-a-before-b"]);

        let unpin_a = json!({"unpin":[1]});
        grant(&orch, &request, &unpin_a).await;
        apply(&orch, &request, unpin_a.clone()).await.unwrap();
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM queue_position_locks WHERE execution_id='a'",
                ()
            )
            .await
            .unwrap(),
            Some(0)
        );
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM queue_position_locks WHERE execution_id='b'",
                ()
            )
            .await
            .unwrap(),
            Some(1)
        );
        assert!(apply(&orch, &request, unpin_a)
            .await
            .unwrap_err()
            .error
            .contains("found 0"));

        // Two current protected memberships of one issue must not be guessed at.
        db.execute_script(
            "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,lifecycle,released_at)
               VALUES('b-peer','recipe-default','i-b','p','running',1,2,'pending',1);",
        )
        .await
        .unwrap();
        queue::read(&orch).await.unwrap();
        let pin_peer = json!({"move":{"execution":"b-peer","position":1}});
        grant(&orch, &request, &pin_peer).await;
        apply(&orch, &request, pin_peer).await.unwrap();
        let before = db
            .query_opt_i64("SELECT COUNT(*) FROM queue_overrides", ())
            .await
            .unwrap();
        assert!(apply(&orch, &request, json!({"unpin":[2]}))
            .await
            .unwrap_err()
            .error
            .contains("found 2"));
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM queue_overrides", ())
                .await
                .unwrap(),
            before
        );

        // A prepared approval is not ownership: dispatch resolves the new parent.
        let move_peer = json!({"move":{"execution":"b-peer","position":2}});
        grant(&orch, &request, &move_peer).await;
        let stale_actor = cairn_core::internal::execution::placement::protection::Actor {
            provenance: expected_actor.clone(),
            project_id: Some("p".into()),
            thread_id: Some("queue-dispatch-own".into()),
        };
        let membership = db
            .query_text(
                "SELECT membership_id FROM run_queue WHERE execution_id='b-peer'",
                (),
            )
            .await
            .unwrap()
            .unwrap();
        let protected_before = db
            .query_text(
                "SELECT json_array(execution_id,project_id,owner_key,membership_id,actor_json,created_at,payload) FROM queue_position_locks WHERE execution_id='b-peer'",
                (),
            )
            .await
            .unwrap();
        db.execute_script(
            "UPDATE issues SET parent_thread_id='queue-dispatch-other' WHERE id='i-b';",
        )
        .await
        .unwrap();
        // Bypass dispatch with authority captured before reparenting: the shared
        // primitive must refresh ownership under its queue lock before any write.
        use cairn_core::internal::execution::placement::protection::Mutation;
        for mutation in [
            Mutation::Move {
                execution_id: "b-peer".into(),
                position: 2,
            },
            Mutation::Unpin {
                execution_ids: vec!["b-peer".into()],
                membership_ids: Some(vec![membership.clone()]),
            },
        ] {
            let error = queue::apply_override(&orch, stale_actor.clone(), mutation)
                .await
                .unwrap_err();
            assert!(error.contains("own project's thread slice"), "{error}");
            assert_eq!(
                db.query_opt_i64("SELECT COUNT(*) FROM queue_overrides", ())
                    .await
                    .unwrap(),
                before
            );
            assert_eq!(
                db.query_text(
                    "SELECT json_array(execution_id,project_id,owner_key,membership_id,actor_json,created_at,payload) FROM queue_position_locks WHERE execution_id='b-peer'",
                    ()
                )
                .await
                .unwrap(),
                protected_before
            );
            assert_eq!(
                db.query_text(
                    "SELECT membership_id FROM run_queue WHERE execution_id='b-peer'",
                    ()
                )
                .await
                .unwrap(),
                Some(membership.clone())
            );
        }
        let _ = move_peer;
        let error = apply(&orch, &request, json!({"park":{"execution":"b-peer"}}))
            .await
            .unwrap_err()
            .error;
        assert!(
            error.contains("which belongs to queue-dispatch-other"),
            "{error}"
        );
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM queue_overrides", ())
                .await
                .unwrap(),
            before
        );
    }
}
