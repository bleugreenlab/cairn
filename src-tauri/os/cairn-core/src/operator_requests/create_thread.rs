//! `create_thread`: an agent asks the operator for a thread, top-level or
//! child, and the thread exists only once the operator accepts (tenet 1527).
//!
//! Filing freezes the whole act (project, parent, name, charter, definition,
//! model, opening message) into the request's canonical target, so the act
//! binding names every field and acceptance creates exactly what the card
//! showed. Nothing about the thread exists before acceptance: no row, alias,
//! session, private store or announcement. Filing never waits; the verdict
//! wakes the requester.
//!
//! Acceptance dispatches the birth under this consumer's exclusion. The birth
//! ([`crate::threads::crud::birth_conn`]) and the attempt's settled report
//! commit in one transaction on the local database that holds both threads
//! and requests, so an attempt still acting after a restart proves no thread
//! was born, and recovery performs the same birth under the same claim. The
//! channel surface, the insert announcement and the opening message are
//! queued in that transaction as a `thread_birth` outbox item, delivered after
//! commit; a retry of them never births again.

use std::sync::Arc;

use async_trait::async_trait;
use cairn_common::protocol::CallbackRequest;
use cairn_common::requests::*;
use cairn_db::storage::requests as store;
use serde_json::{json, Value};

use super::registry::{ActorFacts, ConsumerReport, ExecutorTarget, RequestConsumer};
use super::AcceptedRequestContext;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbError, RowExt};

pub(crate) const ACTOR: &str = "threads.create";
const KIND: &str = "create_thread";
/// How long a charter may be: bounded so the card stays readable, and refused
/// past it rather than truncated.
pub const MAX_CHARTER_BYTES: usize = 32 * 1024;
const MAX_OPENING_BYTES: usize = 64 * 1024;
const RECOVERY_INTERVAL: std::time::Duration = std::time::Duration::from_secs(30);

/// The one sentence a filing replies with: what the agent's write did, in
/// the words the Thread role prompt, the delegation skill and the docs use.
pub fn filed_reply(request_uri: &str) -> String {
    format!(
        "The thread does not exist yet; request {request_uri} is with the operator, and the verdict will wake you."
    )
}

/// What a thread collection append asks for, before it is frozen.
pub struct ThreadAsk {
    pub project_key: String,
    /// The parent's home as the append addressed it; `None` for top level.
    pub parent: Option<cairn_uri::ThreadHome>,
    /// The parent's stable id, when the door already resolved it to check
    /// who may ask: freezing uses that thread and no other, refusing if its
    /// home has moved since rather than resolving the name again.
    pub parent_id: Option<String>,
    pub name: String,
    pub charter: String,
    pub definition: Option<String>,
    pub model: Option<crate::models::ModelSelection>,
    pub opening: Option<String>,
}

pub(crate) fn encode_act(act: &CreateThreadAct) -> Result<String, String> {
    serde_json::to_string(act).map_err(|error| format!("the thread act is unencodable: {error}"))
}

pub fn decode_act(target: Option<&str>) -> Result<CreateThreadAct, String> {
    let target = target.ok_or("a create_thread request names its frozen act")?;
    serde_json::from_str(target).map_err(|error| format!("the thread act is unreadable: {error}"))
}

/// Resolve and validate an ask into the act the card will show and the birth
/// will perform. Refuses, with the reason, anything the birth would refuse
/// now: a name that resolves (a former address included), a missing, closed
/// or nested parent, an unreadable definition, a model the catalog refuses.
pub async fn freeze(
    orch: &Orchestrator,
    request: &CallbackRequest,
    ask: ThreadAsk,
) -> Result<CreateThreadAct, String> {
    if ask.charter.trim().is_empty() {
        return Err("a requested thread needs its charter: payload.jurisdiction, which the operator reads on the card".into());
    }
    if ask.charter.len() > MAX_CHARTER_BYTES {
        return Err(format!(
            "the charter is {} bytes; a requested thread's charter is at most {MAX_CHARTER_BYTES} bytes, and it is never truncated",
            ask.charter.len()
        ));
    }
    match &ask.parent {
        Some(_) => cairn_uri::thread_name::validate_child_thread_name(&ask.name)?,
        None => cairn_uri::thread_name::validate_thread_name(&ask.name)?,
    }
    if let Some(definition) = ask.definition.as_deref() {
        crate::threads::resolve_thread_definition(Some(definition))?;
    }
    let db = orch.db.for_project(&ask.project_key).await;
    let (project_id, project_key) = project_by_key(&db, &ask.project_key).await?;
    let (parent_thread_id, parent_home) = match &ask.parent {
        None => (None, None),
        Some(home) => {
            let parent = match &ask.parent_id {
                Some(id) => cairn_core_base::threads::queries::get(&db, id)
                    .await
                    .map_err(|error| error.to_string())?
                    .ok_or("the parent thread no longer exists")?,
                None => cairn_core_base::threads::queries::by_home(&db, &project_id, home).await?,
            };
            let shown = cairn_core_base::threads::queries::home_of(&parent).path();
            if parent.project_id != project_id || shown != home.path() {
                return Err(format!(
                    "the parent thread {} moved to {shown} while this request was filed; ask again at its address",
                    home.path()
                ));
            }
            (Some(parent.id), Some(shown))
        }
    };
    let model = match ask.model {
        None => None,
        Some(requested) => {
            let provider = Some(requested.backend.as_str()).filter(|backend| !backend.is_empty());
            let resolved = crate::threads::crud::resolve_model_for_project(
                orch,
                Some(&project_id),
                provider,
                requested.model.as_str(),
            )
            .map_err(|error| error.to_string())?;
            Some(CreateThreadModel {
                backend: resolved.backend,
                model: resolved.model.to_string(),
            })
        }
    };
    let opening = match ask.opening.filter(|content| !content.trim().is_empty()) {
        None => None,
        Some(content) if content.len() > MAX_OPENING_BYTES => {
            return Err(format!(
                "the opening message is at most {MAX_OPENING_BYTES} bytes"
            ))
        }
        Some(content) => Some(
            crate::messages::send::freeze_opening(orch, request, &project_key, &content).await?,
        ),
    };
    let act = CreateThreadAct {
        project_id,
        project_key,
        parent_thread_id,
        parent_home,
        name: ask.name,
        charter: ask.charter,
        definition: ask.definition,
        model,
        opening,
        requester_thread_id: None,
    };
    available(orch, &act).await?;
    Ok(act)
}

pub(super) async fn project_by_key(
    db: &cairn_core_base::storage::LocalDb,
    key: &str,
) -> Result<(String, String), String> {
    db.query_opt(
        "SELECT id, key FROM projects WHERE lower(key) = lower(?1)",
        (key.to_string(),),
        |row| Ok((row.text(0)?, row.text(1)?)),
    )
    .await
    .map_err(|error| error.to_string())?
    .ok_or_else(|| format!("project {key} does not exist"))
}

/// Whether the act can be performed now exactly as frozen: the project and
/// its displayed key stand, the parent is the same open top-level thread at
/// the address the card showed, the address resolves to no thread (a former
/// address included), and the definition and model still resolve to what was
/// frozen. Nothing is followed or substituted; the reason says what moved.
async fn available(orch: &Orchestrator, act: &CreateThreadAct) -> Result<(), String> {
    let db = orch.db.for_project(&act.project_key).await;
    let (project_id, key) = project_by_key(&db, &act.project_key).await.map_err(|_| {
        format!(
            "project {} no longer exists under that key",
            act.project_key
        )
    })?;
    if project_id != act.project_id || !key.eq_ignore_ascii_case(&act.project_key) {
        return Err(format!(
            "project {} is no longer the project this request named",
            act.project_key
        ));
    }
    let home = match (&act.parent_thread_id, &act.parent_home) {
        (None, None) => cairn_uri::ThreadHome::top(act.name.clone()),
        (Some(parent_id), Some(shown)) => {
            let parent = cairn_core_base::threads::queries::get(&db, parent_id)
                .await
                .map_err(|error| error.to_string())?
                .ok_or_else(|| format!("the parent thread {shown} no longer exists"))?;
            if parent.project_id != act.project_id {
                return Err(format!(
                    "the parent thread {shown} moved to another project"
                ));
            }
            if parent.parent_thread_id.is_some() {
                return Err(format!(
                    "the parent thread {shown} is now itself a child thread, and child threads are one level deep"
                ));
            }
            if !parent.status.is_active() {
                return Err(crate::threads::crud::closed_parent_refusal(&parent.name));
            }
            let now = cairn_core_base::threads::queries::home_of(&parent).path();
            if &now != shown {
                return Err(format!(
                    "the parent thread was renamed from {shown} to {now}; the request named {shown}"
                ));
            }
            cairn_uri::ThreadHome::nested(now, act.name.clone())
        }
        _ => return Err("the frozen act names a parent id without its address".into()),
    };
    if let Some(resolved) =
        cairn_core_base::threads::address::resolve_thread_home(&db, &act.project_key, &home)
            .await
            .map_err(|error| error.to_string())?
    {
        let _ = resolved;
        return Err(format!(
            "{} already resolves to a thread, so the requested thread cannot take that address",
            cairn_uri::build_thread_uri(&act.project_key, &home)
        ));
    }
    if let Some(requester) = &act.requester_thread_id {
        let open = cairn_core_base::threads::queries::get(&db, requester)
            .await
            .map_err(|error| error.to_string())?
            .is_some_and(|thread| thread.status.is_active());
        if !open {
            return Err(
                "the thread that asked is closed or gone, so nothing would report to it".into(),
            );
        }
    }
    if let Some(definition) = act.definition.as_deref() {
        crate::threads::resolve_thread_definition(Some(definition))
            .map_err(|error| format!("the requested definition no longer resolves: {error}"))?;
    }
    if let Some(model) = &act.model {
        let resolved = crate::threads::crud::resolve_model_for_project(
            orch,
            Some(&act.project_id),
            Some(model.backend.as_str()),
            &model.model,
        )
        .map_err(|error| format!("the requested model is no longer available: {error}"))?;
        if resolved.backend != model.backend || resolved.model.as_str() != model.model {
            return Err(format!(
                "the requested model {}/{} now resolves to {}/{}",
                model.backend, model.model, resolved.backend, resolved.model
            ));
        }
    }
    Ok(())
}

/// File the request for a frozen act. Called only by the thread collection
/// appends, after their own authority checks; the generic `cairn://requests`
/// filing refuses this kind. Never waits: the verdict wakes the requester.
pub async fn file(
    orch: &Orchestrator,
    request: &CallbackRequest,
    mut act: CreateThreadAct,
) -> Result<FiledOperatorRequest, String> {
    let adapter = super::consumer(orch, RequestKind::CreateThread).await?;
    let super::Origin {
        uri: origin_uri,
        home: wake_destination,
        owner: owner_uri,
        run_id,
        principal,
        ..
    } = super::origin(orch, request).await?;
    // A thread asking (its session, or a task it spawned) is bound by id, so
    // a request it leaves behind when it closes is never carried out.
    act.requester_thread_id = match cairn_uri::parse_uri(&origin_uri)
        .as_ref()
        .and_then(cairn_uri::thread_root)
    {
        Some((project, home)) => {
            let db = orch.db.for_project(&project).await;
            cairn_core_base::threads::address::resolve_thread_home(&db, &project, &home)
                .await
                .map_err(|error| error.to_string())?
                .map(|resolved| resolved.thread_id)
        }
        None => None,
    };
    let target = encode_act(&act)?;
    adapter.facts(orch, None, Some(&target)).await?;
    let thread_uri = cairn_uri::build_thread_uri(&act.project_key, &thread_home(&act));
    let contribution = RequestContribution {
        id: String::new(),
        request_id: String::new(),
        origin_uri,
        run_id,
        principal,
        wake_destination,
        owner_uri,
        answered_by_call: false,
        rationale: format!("Asks for the thread {thread_uri}"),
        waiting: vec![],
        requirements: RequestRequirements::default(),
        minimum_target: None,
        normalized_target: json!({"act": act, "filing": {"target": target}}),
        active: true,
        satisfied_by_attempt: None,
        withdrawal: None,
        created_at: 0,
        filer_appearance: None,
    };
    let mut filed = store::file_address_request(
        &orch.db.local,
        &store::NormalizedRequest {
            workspace_id: crate::authorization::WORKSPACE_ID.into(),
            kind: RequestKind::CreateThread,
            target: Some(target),
            target_identity: act.address_key(),
            coalescing_key: Some(act.address_key()),
            contribution,
        },
        super::now(),
    )
    .await
    .map_err(|error| error.to_string())?;
    super::delivery::kick();
    filed.request = super::require_request(orch, &filed.request.id).await?;
    Ok(filed)
}

/// The requests an owner has asked for that have not yet settled: what its
/// seed and its child list show as pending, never as threads.
pub async fn pending_for(
    orch: &Orchestrator,
    origin_uri: &str,
) -> Result<Vec<(OperatorRequest, CreateThreadAct)>, String> {
    let mut out = Vec::new();
    for status in [
        RequestState::Open,
        RequestState::Accepted,
        RequestState::Acting,
    ] {
        let requests = store::list_requests(
            &orch.db.local,
            crate::authorization::WORKSPACE_ID,
            &RequestFilter {
                status: Some(status),
                kind: Some(RequestKind::CreateThread),
                requester: Some(origin_uri.to_string()),
                ..Default::default()
            },
            Some(50),
        )
        .await
        .map_err(|error| error.to_string())?;
        for request in requests {
            if let Ok(act) = decode_act(request.target.as_deref()) {
                out.push((request, act));
            }
        }
    }
    out.sort_by_key(|(request, _)| request.created_at);
    Ok(out)
}

/// The address the requested thread would have.
pub fn thread_home(act: &CreateThreadAct) -> cairn_uri::ThreadHome {
    match &act.parent_home {
        Some(parent) => cairn_uri::ThreadHome::nested(parent.clone(), act.name.clone()),
        None => cairn_uri::ThreadHome::top(act.name.clone()),
    }
}

fn receipt_id(attempt_id: &str) -> String {
    format!("{KIND}:{attempt_id}")
}

fn accepted_act(acceptance: &RequestAcceptance) -> Result<CreateThreadAct, String> {
    if acceptance.kind != RequestKind::CreateThread || acceptance.actor_id != ACTOR {
        return Err("wrong physical actor or kind for create_thread".into());
    }
    let act = decode_act(acceptance.target.as_deref())?;
    if acceptance.target_identity != act.address_key() {
        return Err("the acceptance names another thread address than its act".into());
    }
    Ok(act)
}

/// Why a birth did not happen: the act can no longer be performed as frozen
/// (settled, visibly, with nothing created), or something that may pass on a
/// retry (left acting for recovery, never turned into a terminal outcome).
enum NotBorn {
    Unavailable(String),
    Retry(String),
}

pub(crate) struct CreateThreadConsumer {
    gate: Arc<tokio::sync::Mutex<()>>,
}

/// Register the consumer; the orchestrator does this as it is built.
pub(crate) fn register(orch: &Orchestrator) -> Result<(), String> {
    orch.operator_requests
        .register(Arc::new(CreateThreadConsumer {
            gate: Arc::new(tokio::sync::Mutex::new(())),
        }))
}

/// The recovery sweep, started with the other background workers: its first
/// pass runs at once, so a birth a previous process claimed and did not
/// finish completes at startup without a new press.
pub(crate) fn spawn_recovery(orch: Orchestrator) {
    cairn_common::task::spawn(async move {
        let mut interval = tokio::time::interval(RECOVERY_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            interval.tick().await;
            if let Err(error) = recover(&orch).await {
                tracing::warn!(%error, "create_thread recovery retained unresolved claims");
            }
        }
    });
}

/// Finish every claimed birth a previous process left acting, under the same
/// exclusion dispatch holds. The birth and its report commit together, so an
/// acting attempt bore no thread: revalidate and perform the same birth under
/// the same claim.
pub(crate) async fn recover(orch: &Orchestrator) -> Result<(), String> {
    let adapter = orch.operator_requests.consumer(KIND)?;
    {
        let _gate = adapter.exclusion().await;
        let attempts = store::unresolved_claims(&orch.db.local, RequestKind::CreateThread)
            .await
            .map_err(|error| error.to_string())?;
        let mut first_error = None;
        for attempt in attempts
            .into_iter()
            .filter(|attempt| attempt.state == RequestState::Acting)
        {
            let result = async {
                let adapter = orch.operator_requests.consumer(KIND)?;
                let context = super::recover_claimed_request(
                    orch,
                    &attempt.authorization_event_id,
                    &attempt.acceptance,
                    adapter,
                )
                .await?;
                let act = accepted_act(context.acceptance())?;
                let recheck = context.recheck(orch).await;
                settle(orch, &context, &act, recheck).await
            }
            .await;
            if let Err(error) = result {
                first_error.get_or_insert(format!("attempt {}: {error}", attempt.id));
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

/// Test hooks for crates whose tests ask for threads through the doors:
/// the operator's acceptance or decline, and the outbox pass a running app
/// makes on its own.
#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use cairn_common::identity::*;
    use cairn_common::requests::*;

    use crate::orchestrator::Orchestrator;

    /// A verified desktop operator, as the desktop's credential proves one.
    pub fn operator() -> (PrincipalRef, AppearanceSnapshot) {
        let principal = PrincipalRef::Machine {
            device_id: "test-device".into(),
        };
        let verification = VerificationRecord::new(
            VerificationMethod::DesktopCredential,
            VerificationStatus::Verified,
            None,
            None,
            None,
            Some(CredentialRef::new("desktop_operator_credential").unwrap()),
            VerificationStrength::new("local_shared_secret").unwrap(),
            1,
            Vec::new(),
        )
        .unwrap();
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::AuthenticatedDesktop,
            Address::Desktop {
                device_id: "test-device".into(),
            },
            verification,
            1,
            None,
        )
        .unwrap();
        let appearance =
            AppearanceSnapshot::new(principal.clone(), evidence, vec![], None).unwrap();
        (principal, appearance)
    }

    /// The newest open `create_thread` request.
    pub async fn newest_open(orch: &Orchestrator) -> OperatorRequest {
        cairn_db::storage::requests::list_requests(
            &orch.db.local,
            crate::authorization::WORKSPACE_ID,
            &RequestFilter {
                status: Some(RequestState::Open),
                kind: Some(RequestKind::CreateThread),
                ..Default::default()
            },
            Some(1),
        )
        .await
        .unwrap()
        .into_iter()
        .next()
        .expect("an open create_thread request")
    }

    /// Deliver the request outbox once, as the running app's sweep does.
    pub async fn drain(orch: &Orchestrator) {
        crate::operator_requests::delivery::drain_once(orch)
            .await
            .unwrap();
    }

    /// Accept `request` as the operator, at the facts its card shows.
    pub async fn accept(orch: &Orchestrator, request: &OperatorRequest) -> Result<(), String> {
        let request = crate::operator_requests::get(orch, &request.id)
            .await?
            .ok_or("no such request")?;
        let version = request.facts.as_ref().ok_or("no facts")?.version;
        let (principal, appearance) = operator();
        match crate::operator_requests::accept(
            orch,
            &request.id,
            request.revision,
            version,
            &principal,
            &appearance,
        )
        .await?
        {
            AcceptOutcome::Accepted { .. } => Ok(()),
            AcceptOutcome::Changed { summary, .. } => Err(format!("changed: {summary}")),
        }
    }

    /// Accept the newest open request and deliver what that leaves, so the
    /// thread it asked for exists when this returns.
    pub async fn accept_newest(orch: &Orchestrator) {
        let request = newest_open(orch).await;
        accept(orch, &request).await.unwrap();
        drain(orch).await;
        drain(orch).await;
    }

    /// Decline `request` as the operator with `reason`.
    pub async fn decline(orch: &Orchestrator, request: &OperatorRequest, reason: &str) {
        let (principal, appearance) = operator();
        crate::operator_requests::decline(
            orch,
            &request.id,
            request.revision,
            reason,
            &principal,
            &appearance,
        )
        .await
        .unwrap();
    }
}

/// Perform the birth, or settle why it cannot happen. `recheck` is the
/// claim and snapshot recheck the caller just made.
async fn settle(
    orch: &Orchestrator,
    context: &AcceptedRequestContext,
    act: &CreateThreadAct,
    recheck: Result<(), String>,
) -> Result<(), String> {
    let outcome = match recheck {
        Err(why) => Err(NotBorn::Unavailable(why)),
        Ok(()) => birth(orch, context, act).await,
    };
    match outcome {
        Ok(()) => Ok(()),
        Err(NotBorn::Unavailable(why)) => {
            context
                .report(
                    orch,
                    &receipt_id(&context.acceptance().attempt_id),
                    ConsumerReport {
                        outcome: RequestAttemptOutcome::Failed,
                        document: json!({"phase": "before_birth", "error": why}),
                        settled: true,
                        built_commit: None,
                    },
                )
                .await
        }
        Err(NotBorn::Retry(why)) => Err(why),
    }
}

async fn birth(
    orch: &Orchestrator,
    context: &AcceptedRequestContext,
    act: &CreateThreadAct,
) -> Result<(), NotBorn> {
    let acceptance = context.acceptance().clone();
    let db = orch.db.for_project(&act.project_key).await;
    let input = crate::models::CreateThread {
        project_id: act.project_id.clone(),
        name: Some(act.name.clone()),
        jurisdiction: Some(act.charter.clone()),
        definition: act.definition.clone(),
        model: act.model.as_ref().map(|model| {
            crate::models::ModelSelection::new(model.backend.clone(), model.model.clone().into())
        }),
        parent_thread_id: act.parent_thread_id.clone(),
    };
    crate::threads::crud::validate_create(&input)
        .map_err(|error| NotBorn::Unavailable(error.to_string()))?;
    // Whether the model can be had was revalidated with the act; reading the
    // agent files for its host is setup, retried under the same claim.
    let host = crate::threads::crud::prepare_host(orch, &db, &input)
        .await
        .map_err(|error| NotBorn::Retry(error.to_string()))?;
    // The attempt's own id: a birth retried after a restart reopens the same
    // private store rather than leaving another behind.
    let id = acceptance.attempt_id.clone();
    let store_path = crate::threads::crud::prepare_store(&db, &id)
        .await
        .map_err(|error| NotBorn::Retry(error.to_string()))?;
    let request_id = acceptance
        .request_ids
        .first()
        .cloned()
        .ok_or_else(|| NotBorn::Unavailable("the acceptance names no request".into()))?;
    let claim = context.claim_id().to_string();
    let birth = crate::threads::crud::Birth {
        id: Some(id.clone()),
        refuse_former_address: true,
        host,
    };
    let now = super::now();
    let born = db
        .exclusive(|conn| {
            let (input, id, act, acceptance) =
                (input.clone(), id.clone(), act.clone(), acceptance.clone());
            let (birth, claim, request_id) = (birth.clone(), claim.clone(), request_id.clone());
            Box::pin(async move {
                fence_conn(conn, &act).await?;
                let thread =
                    crate::threads::crud::birth_conn(conn, &input, &id, now, &birth).await?;
                // The opening is the session's first input, handed over with
                // the birth itself: written once or not at all, and taken
                // from the push queue once by the session's first turn.
                if let Some(opening) = &act.opening {
                    let job = crate::threads::live_session_job_id_conn(conn, &thread.id)
                        .await?
                        .ok_or_else(|| DbError::Row("the new thread has no session".into()))?;
                    crate::messages::delivery::insert_opening_push_conn(
                        conn, &job, &thread.id, opening,
                    )
                    .await?;
                }
                let thread_uri = cairn_uri::build_thread_uri(
                    &act.project_key,
                    &cairn_core_base::threads::queries::home_of(&thread),
                );
                let evidence = json!({"thread": {"id": thread.id, "uri": thread_uri}});
                store::report_request_conn(
                    conn,
                    &acceptance.attempt_id,
                    &claim,
                    &receipt_id(&acceptance.attempt_id),
                    RequestAttemptOutcome::Done,
                    super::scrub_document(json!({"evidence": evidence, "builtCommit": null})),
                    true,
                    now,
                )
                .await?;
                store::enqueue_thread_birth_conn(
                    conn,
                    &request_id,
                    json!({
                        "thread_id": thread.id,
                        "project_key": act.project_key,
                        "opening": act.opening,
                    }),
                    now,
                )
                .await?;
                Ok(thread)
            })
        })
        .await;
    match born {
        Ok(_) => {
            super::delivery::kick();
            Ok(())
        }
        Err(error) => {
            crate::threads::crud::discard_store(&id, &store_path).await;
            Err(match error {
                // The birth's own refusals: a name taken, a parent closed.
                DbError::Row(why) => NotBorn::Unavailable(why),
                other => NotBorn::Retry(other.to_string()),
            })
        }
    }
}

/// The approved coordinates, checked inside the birth's own transaction so
/// nothing between the last validation and the commit can move them: the
/// project still has the key the card showed, the parent is the same open
/// top-level thread at the home the card showed, and the thread that asked
/// is still open. A difference refuses the birth with its reason.
async fn fence_conn(
    conn: &cairn_db::storage::TrackedConnection,
    act: &CreateThreadAct,
) -> cairn_core_base::storage::DbResult<()> {
    let key = conn
        .query(
            "SELECT key FROM projects WHERE id = ?1",
            cairn_db::turso::params![act.project_id.as_str()],
        )
        .await?
        .next()
        .await?
        .map(|row| row.text(0))
        .transpose()?;
    if !key.is_some_and(|key| key.eq_ignore_ascii_case(&act.project_key)) {
        return Err(DbError::Row(format!(
            "project {} is no longer the project this request named",
            act.project_key
        )));
    }
    if let (Some(parent_id), Some(shown)) = (&act.parent_thread_id, &act.parent_home) {
        let parent = cairn_core_base::threads::queries::get_conn(conn, parent_id).await?;
        let standing = parent.as_ref().is_some_and(|parent| {
            parent.parent_thread_id.is_none()
                && parent.status.is_active()
                && cairn_core_base::threads::queries::home_of(parent).path() == *shown
        });
        if !standing {
            return Err(DbError::Row(format!(
                "the parent thread {shown} was renamed, moved or closed after the request was accepted; nothing was created"
            )));
        }
    }
    if let Some(requester) = &act.requester_thread_id {
        let open = cairn_core_base::threads::queries::get_conn(conn, requester)
            .await?
            .is_some_and(|thread| thread.status.is_active());
        if !open {
            return Err(DbError::Row(
                "the thread that asked is closed or gone, so nothing would report to it".into(),
            ));
        }
    }
    Ok(())
}

/// The work a committed birth left for after its commit, from its outbox
/// item. Repeating it never births again and never delivers the opening twice:
/// the surface is ensured, the announcement only invalidates, and the opening
/// is already queued for the session by the birth, so this only nudges the
/// session to take it.
pub(crate) async fn deliver_birth(orch: &Orchestrator, payload: &Value) -> Result<(), String> {
    let thread_id = payload
        .get("thread_id")
        .and_then(Value::as_str)
        .ok_or("a thread birth names its thread")?;
    let project_key = payload
        .get("project_key")
        .and_then(Value::as_str)
        .ok_or("a thread birth names its project")?;
    let db = orch.db.for_project(project_key).await;
    let Some(thread) = cairn_core_base::threads::queries::get(&db, thread_id)
        .await
        .map_err(|error| error.to_string())?
    else {
        // Deleted since its birth: nothing is left to announce or greet.
        return Ok(());
    };
    if thread.parent_thread_id.is_none() {
        crate::channels::ensure_discord_thread_surface(orch, &db, &thread.project_id, &thread.name)
            .await?;
    }
    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::thread_db_change(&thread, "insert"),
    );
    if birth_opening(payload).is_some() && thread.status.is_active() {
        let job = crate::threads::ensure_thread_session(&db, &thread.id).await?;
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            crate::messages::delivery::nudge_job_for_urgency(
                &orch,
                &job,
                crate::messages::queued::DeliveryUrgency::Steer,
            )
            .map(|_| ())
        })
        .await
        .map_err(|error| error.to_string())??;
    }
    Ok(())
}

/// The frozen opening of a birth's outbox item, if it has one.
pub(crate) fn birth_opening(payload: &Value) -> Option<CreateThreadOpening> {
    payload
        .get("opening")
        .filter(|opening| !opening.is_null())
        .and_then(|opening| serde_json::from_value(opening.clone()).ok())
}

#[async_trait]
impl RequestConsumer for CreateThreadConsumer {
    fn kind(&self) -> &'static str {
        KIND
    }

    fn actor(&self) -> &'static str {
        ACTOR
    }

    async fn exclusion(&self) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        Some(self.gate.clone().lock_owned().await)
    }

    async fn availability(&self, _: &Orchestrator) -> Result<(), String> {
        Ok(())
    }

    /// The card is the frozen act; whether it can be performed now is the
    /// availability, so a taken name or a renamed parent disables Accept.
    async fn facts(
        &self,
        orch: &Orchestrator,
        _request_id: Option<&str>,
        target: Option<&str>,
    ) -> Result<ActorFacts, String> {
        let act = decode_act(target)?;
        available(orch, &act).await?;
        Ok(ActorFacts {
            document: serde_json::to_value(CreateThreadFacts { act })
                .map_err(|error| error.to_string())?,
            running_version: None,
            main_commit: None,
            candidate_commit: None,
            base_commit: None,
            policy_project_id: None,
            drain: None,
            fenced_command: None,
            upstream_contribution: None,
        })
    }

    /// At acceptance, at claim, and again on recovery: the act can still be
    /// performed exactly as frozen.
    async fn validate_snapshot(
        &self,
        orch: &Orchestrator,
        acceptance: &RequestAcceptance,
    ) -> Result<(), String> {
        let act = accepted_act(acceptance)?;
        available(orch, &act).await
    }

    async fn contains_commits(
        &self,
        _: &Orchestrator,
        _: &str,
        _: &[String],
    ) -> Result<(), String> {
        Err("create_thread has no commit requirements".into())
    }

    async fn executor_target(&self, _: &Orchestrator, _: &str) -> Result<ExecutorTarget, String> {
        Err("create_thread names no executor".into())
    }

    /// Only this consumer's pre-birth refusal reports through the generic
    /// path; a birth's success is reported inside its own transaction.
    async fn verify_report(
        &self,
        _: &Orchestrator,
        _: &AcceptedRequestContext,
        report: ConsumerReport,
    ) -> Result<ConsumerReport, String> {
        if report.outcome != RequestAttemptOutcome::Failed || !report.settled {
            return Err(
                "a create_thread success is reported only with the birth that is its evidence"
                    .into(),
            );
        }
        Ok(report)
    }

    async fn dispatch(
        &self,
        orch: &Orchestrator,
        context: &AcceptedRequestContext,
    ) -> Result<(), String> {
        // The primitive holds `exclusion` and has rechecked the claim and the
        // snapshot. A retryable failure leaves the attempt acting for
        // recovery: returning it would record an inconclusive outcome, which
        // a later birth could never upgrade.
        let act = accepted_act(context.acceptance())?;
        if let Err(error) = settle(orch, context, &act, Ok(())).await {
            tracing::warn!(attempt = %context.acceptance().attempt_id, %error, "create_thread birth left for recovery");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::testing::{accept, accept_newest, decline, drain, newest_open};
    use super::*;
    use crate::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::{CapturingEmitter, TestServicesBuilder};
    use cairn_core_base::storage::{LocalDb, SearchIndex};

    const CHARTER: &str = "Track p95 turn latency and drive it down.\n\n- report decisions to the parent\n- never page the operator\n";

    async fn fixture() -> (Orchestrator, Arc<CapturingEmitter>) {
        let emitter = Arc::new(CapturingEmitter::new());
        let root = tempfile::tempdir().unwrap().keep();
        let local = LocalDb::open_migrated_for_test(root.join("threads.db"))
            .await
            .unwrap();
        let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
        let orch = OrchestratorBuilder::new(
            Arc::new(DbState::new(Arc::new(local), search)),
            Arc::new(
                TestServicesBuilder::new()
                    .with_emitter(emitter.clone())
                    .build(),
            ),
            root,
            crate::surface_testing::surface_ports(),
        )
        .build();
        for statement in [
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('workspace','W',1,1)",
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('project','workspace','P','project','/tmp/threads',1,1)",
            "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('thread','project','devops',1,1)",
            "INSERT INTO issues(id,project_id,number,title,status,parent_thread_id,created_at,updated_at) VALUES('issue','project',1,'Ask','active','thread',1,1)",
            "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES('execution','recipe','issue','project','running',1,1)",
            "INSERT INTO jobs(id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES('job','execution','issue','project','Builder','running',1,1,'builder')",
            "INSERT INTO jobs(id,project_id,thread_id,node_name,status,created_at,updated_at,uri_segment) VALUES('thread-job','project','thread','Thread','running',1,1,'thread')",
            "INSERT INTO runs(id,project_id,issue_id,job_id,status,created_at,updated_at,start_mode) VALUES('run','project','issue','job','live',1,1,'resume')",
            "INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at,start_mode) VALUES('thread-run','project','thread-job','live',1,1,'resume')",
        ] {
            orch.db.local.execute(statement, ()).await.unwrap();
        }
        (orch, emitter)
    }

    fn callback(run: &str) -> CallbackRequest {
        CallbackRequest {
            run_id: Some(run.into()),
            ..Default::default()
        }
    }

    fn ask(name: &str, parent: Option<&str>, charter: &str) -> ThreadAsk {
        ThreadAsk {
            project_key: "project".into(),
            parent: parent.map(cairn_uri::ThreadHome::top),
            parent_id: None,
            name: name.into(),
            charter: charter.into(),
            definition: None,
            model: None,
            opening: None,
        }
    }

    async fn ask_for(
        orch: &Orchestrator,
        run: &str,
        ask: ThreadAsk,
    ) -> Result<FiledOperatorRequest, String> {
        let act = freeze(orch, &callback(run), ask).await?;
        file(orch, &callback(run), act).await
    }

    async fn count(orch: &Orchestrator, sql: &str) -> i64 {
        orch.db
            .local
            .query_opt(sql.to_string(), (), |row| row.i64(0))
            .await
            .unwrap()
            .unwrap()
    }

    async fn threads_named(orch: &Orchestrator, name: &str) -> i64 {
        count(
            orch,
            &format!("SELECT count(*) FROM threads WHERE name = '{name}'"),
        )
        .await
    }

    async fn stored(orch: &Orchestrator, id: &str) -> OperatorRequest {
        store::get_request(&orch.db.local, id)
            .await
            .unwrap()
            .unwrap()
    }

    /// A JSON path's text in the report of the attempt `requests.current_attempt`
    /// names, which is what `harness.thread-create-outcomes-recorded` reads.
    async fn current_report(orch: &Orchestrator, request: &str, path: &str) -> Option<String> {
        orch.db
            .local
            .query_opt_text(
                "SELECT json_extract(a.report_json, ?2) FROM requests r
                 JOIN request_attempts a ON a.id = r.current_attempt WHERE r.id = ?1",
                (request.to_string(), path.to_string()),
            )
            .await
            .unwrap()
    }

    async fn restart(orch: Orchestrator) -> Orchestrator {
        let db = orch.db.clone();
        let config = orch.config_dir.clone();
        drop(orch);
        OrchestratorBuilder::new(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            config,
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    #[tokio::test]
    async fn a_child_request_creates_nothing_until_accepted_then_exactly_the_thread() {
        let (orch, emitter) = fixture().await;
        let filed = ask_for(&orch, "thread-run", ask("latency", Some("devops"), CHARTER))
            .await
            .unwrap();
        assert!(filed.created);
        assert_eq!(
            filed_reply(&filed.request.uri),
            format!(
                "The thread does not exist yet; request {} is with the operator, and the verdict will wake you.",
                filed.request.uri
            )
        );
        assert_eq!(filed.request.state, RequestState::Open);
        // Nothing about the thread exists: no row, address, session or announcement.
        assert_eq!(threads_named(&orch, "latency").await, 0);
        assert_eq!(
            count(&orch, "SELECT count(*) FROM thread_address_aliases").await,
            0
        );
        assert_eq!(count(&orch, "SELECT count(*) FROM jobs").await, 2);
        assert!(emitter
            .events_named("db-change")
            .iter()
            .all(|event| event["table"] != "threads"));
        assert!(cairn_core_base::threads::address::resolve_thread_home(
            &orch.db.local,
            "project",
            &cairn_uri::ThreadHome::nested("devops", "latency"),
        )
        .await
        .unwrap()
        .is_none());
        let pending = pending_for(&orch, "cairn://p/project/devops")
            .await
            .unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].1.charter, CHARTER);

        accept_newest(&orch).await;
        let (parent, jurisdiction): (Option<String>, Option<String>) = orch
            .db
            .local
            .query_opt(
                "SELECT parent_thread_id, jurisdiction FROM threads WHERE name = 'latency'",
                (),
                |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(parent.as_deref(), Some("thread"));
        assert_eq!(jurisdiction.as_deref(), Some(CHARTER));
        let done = stored(&orch, &filed.request.id).await;
        assert_eq!(done.state, RequestState::Done);
        // The metric's done path, and the join to the thread it names.
        assert_eq!(
            current_report(&orch, &filed.request.id, "$.evidence.thread.uri")
                .await
                .as_deref(),
            Some("cairn://p/project/devops/latency")
        );
        let born = current_report(&orch, &filed.request.id, "$.evidence.thread.id")
            .await
            .unwrap();
        assert_eq!(
            count(
                &orch,
                &format!("SELECT count(*) FROM threads WHERE id = '{born}' AND name = 'latency'")
            )
            .await,
            1
        );
        let outcome = super::super::wait::render_outcome(&done);
        assert!(
            outcome.contains("the thread cairn://p/project/devops/latency now exists"),
            "{outcome}"
        );
        assert!(emitter
            .events_named("db-change")
            .iter()
            .any(|event| event["table"] == "threads" && event["action"] == "insert"));
        // Replaying the outbox births nothing more.
        drain(&orch).await;
        assert_eq!(threads_named(&orch, "latency").await, 1);
        assert!(pending_for(&orch, "cairn://p/project/devops")
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn a_declined_request_creates_nothing_and_wakes_the_requester_with_the_reason() {
        let (orch, _) = fixture().await;
        let filed = ask_for(
            &orch,
            "thread-run",
            ask("surprises", None, "A ranked list."),
        )
        .await
        .unwrap();
        let request = stored(&orch, &filed.request.id).await;
        decline(&orch, &request, "Fold it into devops.\nOne list is enough.").await;
        drain(&orch).await;
        assert_eq!(threads_named(&orch, "surprises").await, 0);
        let declined = stored(&orch, &filed.request.id).await;
        assert_eq!(declined.state, RequestState::Declined);
        let outcome = super::super::wait::render_outcome(&declined);
        assert!(
            outcome.contains("no thread was created")
                && outcome.contains("Fold it into devops.\nOne list is enough."),
            "{outcome}"
        );
        assert_eq!(
            count(
                &orch,
                "SELECT count(*) FROM request_outbox WHERE kind = 'wake' AND destination = 'cairn://p/project/devops'"
            )
            .await,
            1
        );
    }

    #[tokio::test]
    async fn one_live_request_holds_an_address_until_it_settles() {
        let (orch, _) = fixture().await;
        let first = ask_for(&orch, "thread-run", ask("latency", Some("devops"), CHARTER))
            .await
            .unwrap();
        // The same caller retrying the same act gets its request back.
        let again = ask_for(&orch, "thread-run", ask("latency", Some("devops"), CHARTER))
            .await
            .unwrap();
        assert!(!again.created);
        assert_eq!(again.request.id, first.request.id);
        assert_eq!(again.request.requesters.len(), 1);
        // A different charter, or another requester, is refused naming the first.
        let other = ask_for(
            &orch,
            "thread-run",
            ask("latency", Some("devops"), "Another charter"),
        )
        .await
        .unwrap_err();
        assert!(other.contains(&first.request.uri), "{other}");
        let elsewhere = ask_for(&orch, "run", ask("latency", Some("devops"), CHARTER))
            .await
            .unwrap_err();
        assert!(elsewhere.contains(&first.request.uri), "{elsewhere}");
        assert_eq!(
            count(
                &orch,
                "SELECT count(*) FROM requests WHERE kind = 'create_thread'"
            )
            .await,
            1
        );
        // A decline releases the address.
        decline(&orch, &stored(&orch, &first.request.id).await, "Not now").await;
        let fresh = ask_for(&orch, "thread-run", ask("latency", Some("devops"), CHARTER))
            .await
            .unwrap();
        assert_ne!(fresh.request.id, first.request.id);
    }

    #[tokio::test]
    async fn an_intervening_thread_fails_the_acceptance_and_a_resolving_name_is_refused() {
        let (orch, _) = fixture().await;
        let filed = ask_for(&orch, "thread-run", ask("latency", Some("devops"), CHARTER))
            .await
            .unwrap();
        accept(&orch, &newest_open(&orch).await).await.unwrap();
        // The operator creates the same address directly before dispatch.
        crate::threads::crud::create(
            &orch.db.local,
            crate::models::CreateThread {
                project_id: "project".into(),
                name: Some("latency".into()),
                jurisdiction: Some("the operator's own".into()),
                definition: None,
                model: None,
                parent_thread_id: Some("thread".into()),
            },
        )
        .await
        .unwrap();
        drain(&orch).await;
        drain(&orch).await;
        assert_eq!(threads_named(&orch, "latency").await, 1);
        let jurisdiction = orch
            .db
            .local
            .query_opt_text(
                "SELECT jurisdiction FROM threads WHERE name = 'latency'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(jurisdiction.as_deref(), Some("the operator's own"));
        let settled = stored(&orch, &filed.request.id).await;
        assert_ne!(settled.state, RequestState::Done);
        // Refused before the claim: the error is stored at `$.error`.
        assert!(current_report(&orch, &filed.request.id, "$.error")
            .await
            .is_some_and(|error| error.contains("already resolves")));
        let outcome = super::super::wait::render_outcome(&settled);
        assert!(
            outcome.contains("no thread was created") && outcome.contains("already resolves"),
            "{outcome}"
        );
        let refused = ask_for(&orch, "run", ask("latency", Some("devops"), CHARTER))
            .await
            .unwrap_err();
        assert!(
            refused.contains("already resolves") || refused.contains(&filed.request.uri),
            "{refused}"
        );
    }

    #[tokio::test]
    async fn an_accepted_request_survives_a_restart_and_births_once() {
        let (orch, _) = fixture().await;
        ask_for(&orch, "thread-run", ask("latency", Some("devops"), CHARTER))
            .await
            .unwrap();
        accept(&orch, &newest_open(&orch).await).await.unwrap();
        let orch = restart(orch).await;
        drain(&orch).await;
        drain(&orch).await;
        let orch = restart(orch).await;
        drain(&orch).await;
        recover(&orch).await.unwrap();
        assert_eq!(threads_named(&orch, "latency").await, 1);
        assert_eq!(
            count(
                &orch,
                "SELECT count(*) FROM request_attempts WHERE state = 'done'"
            )
            .await,
            1
        );
    }

    #[tokio::test]
    async fn a_claimed_birth_interrupted_by_a_restart_is_finished_once_by_recovery() {
        let (orch, _) = fixture().await;
        let filed = ask_for(&orch, "thread-run", ask("latency", Some("devops"), CHARTER))
            .await
            .unwrap();
        accept(&orch, &newest_open(&orch).await).await.unwrap();
        // The previous runner claimed the acceptance and stopped before the birth.
        let attempt = stored(&orch, &filed.request.id).await.attempts[0].clone();
        store::claim_request(
            &orch.db.local,
            &attempt.authorization_event_id,
            &attempt.acceptance,
            "claim-before-crash",
            super::super::now(),
        )
        .await
        .unwrap();
        let orch = restart(orch).await;
        // The dispatch intent never relaunches a claimed act.
        drain(&orch).await;
        assert_eq!(threads_named(&orch, "latency").await, 0);
        recover(&orch).await.unwrap();
        recover(&orch).await.unwrap();
        let orch = restart(orch).await;
        recover(&orch).await.unwrap();
        assert_eq!(threads_named(&orch, "latency").await, 1);
        let done = stored(&orch, &filed.request.id).await;
        assert_eq!(done.state, RequestState::Done);
        assert_eq!(done.attempts.len(), 1);
        assert_eq!(
            count(
                &orch,
                "SELECT count(*) FROM request_outbox WHERE kind = 'wake' AND destination = 'cairn://p/project/devops'"
            )
            .await,
            1
        );
    }

    /// A birth that recovery can no longer perform settles with its reason at
    /// `$.evidence.error`, creates nothing, and leaves the operator's thread be.
    #[tokio::test]
    async fn a_claimed_birth_whose_address_was_taken_settles_with_its_reason() {
        let (orch, _) = fixture().await;
        let filed = ask_for(&orch, "thread-run", ask("latency", Some("devops"), CHARTER))
            .await
            .unwrap();
        accept(&orch, &newest_open(&orch).await).await.unwrap();
        let attempt = stored(&orch, &filed.request.id).await.attempts[0].clone();
        store::claim_request(
            &orch.db.local,
            &attempt.authorization_event_id,
            &attempt.acceptance,
            "claim-before-crash",
            super::super::now(),
        )
        .await
        .unwrap();
        crate::threads::crud::create(
            &orch.db.local,
            crate::models::CreateThread {
                project_id: "project".into(),
                name: Some("latency".into()),
                jurisdiction: Some("the operator's own".into()),
                definition: None,
                model: None,
                parent_thread_id: Some("thread".into()),
            },
        )
        .await
        .unwrap();
        let orch = restart(orch).await;
        recover(&orch).await.unwrap();
        assert_eq!(threads_named(&orch, "latency").await, 1);
        assert!(current_report(&orch, &filed.request.id, "$.evidence.error")
            .await
            .is_some_and(|error| error.contains("already resolves")));
        assert_eq!(
            count(
                &orch,
                "SELECT count(*) FROM request_attempts WHERE state = 'acting'"
            )
            .await,
            0
        );
    }

    /// The window between the last validation and the birth's commit: the
    /// parent is renamed after the claim's recheck passed. The fence inside
    /// the birth transaction refuses it, so nothing is born at the new home
    /// and the request does not report success.
    #[tokio::test]
    async fn a_parent_renamed_after_validation_is_refused_inside_the_birth() {
        let (orch, _) = fixture().await;
        let filed = ask_for(&orch, "thread-run", ask("latency", Some("devops"), CHARTER))
            .await
            .unwrap();
        accept(&orch, &newest_open(&orch).await).await.unwrap();
        let attempt = stored(&orch, &filed.request.id).await.attempts[0].clone();
        store::claim_request(
            &orch.db.local,
            &attempt.authorization_event_id,
            &attempt.acceptance,
            "claim",
            super::super::now(),
        )
        .await
        .unwrap();
        let adapter = orch.operator_requests.consumer(KIND).unwrap();
        let context = super::super::recover_claimed_request(
            &orch,
            &attempt.authorization_event_id,
            &attempt.acceptance,
            adapter,
        )
        .await
        .unwrap();
        let act = accepted_act(context.acceptance()).unwrap();
        // Validation passed here; the rename lands before the transaction.
        orch.db
            .local
            .execute(
                "UPDATE threads SET name = 'devops-renamed' WHERE id = 'thread'",
                (),
            )
            .await
            .unwrap();
        settle(&orch, &context, &act, Ok(())).await.unwrap();
        assert_eq!(threads_named(&orch, "latency").await, 0);
        assert!(current_report(&orch, &filed.request.id, "$.evidence.error")
            .await
            .is_some_and(|error| error.contains("renamed, moved or closed")));
        assert_ne!(
            stored(&orch, &filed.request.id).await.state,
            RequestState::Done
        );
    }

    /// A request outlives nothing it was asked by: once the asking thread
    /// closes, the card cannot be accepted and nothing is created.
    #[tokio::test]
    async fn a_request_whose_asking_thread_closed_cannot_be_accepted() {
        let (orch, _) = fixture().await;
        let filed = ask_for(
            &orch,
            "thread-run",
            ask("surprises", None, "A ranked list."),
        )
        .await
        .unwrap();
        let act = decode_act(filed.request.target.as_deref()).unwrap();
        assert_eq!(act.requester_thread_id.as_deref(), Some("thread"));
        orch.db
            .local
            .execute(
                "UPDATE threads SET status = 'closed' WHERE id = 'thread'",
                (),
            )
            .await
            .unwrap();
        assert!(accept(&orch, &stored(&orch, &filed.request.id).await)
            .await
            .is_err());
        drain(&orch).await;
        assert_eq!(threads_named(&orch, "surprises").await, 0);
    }

    /// The child door authorizes one parent by id; freezing never swaps in a
    /// different thread that took that parent's old name meanwhile.
    #[tokio::test]
    async fn freezing_refuses_an_authorized_parent_that_moved_meanwhile() {
        let (orch, _) = fixture().await;
        orch.db
            .local
            .execute(
                "UPDATE threads SET name = 'devops-renamed' WHERE id = 'thread'",
                (),
            )
            .await
            .unwrap();
        orch.db
            .local
            .execute(
                "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('usurper','project','devops',2,2)",
                (),
            )
            .await
            .unwrap();
        let mut stale = ask("latency", Some("devops"), CHARTER);
        stale.parent_id = Some("thread".into());
        let refused = freeze(&orch, &callback("thread-run"), stale)
            .await
            .unwrap_err();
        assert!(refused.contains("moved to devops-renamed"), "{refused}");
    }

    #[tokio::test]
    async fn the_generic_filing_and_a_blank_or_oversized_charter_are_refused() {
        let (orch, _) = fixture().await;
        let generic = super::super::file(
            &orch,
            &callback("thread-run"),
            FileOperatorRequest {
                kind: RequestKind::CreateThread,
                act: None,
                target: None,
                rationale: "a thread please".into(),
                waiting: vec![],
                requirements: Default::default(),
            },
        )
        .await
        .unwrap_err();
        assert!(generic.contains("threads collection"), "{generic}");
        for charter in ["  \n".to_string(), "x".repeat(MAX_CHARTER_BYTES + 1)] {
            assert!(ask_for(
                &orch,
                "thread-run",
                ask("latency", Some("devops"), &charter)
            )
            .await
            .is_err());
        }
        assert_eq!(count(&orch, "SELECT count(*) FROM requests").await, 0);
    }
}
