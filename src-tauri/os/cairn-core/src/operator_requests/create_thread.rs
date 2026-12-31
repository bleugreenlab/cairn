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
#[doc(hidden)]
pub const KIND: &str = "create_thread";
pub const MAX_CHARTER_BYTES: usize = 32 * 1024;
const MAX_OPENING_BYTES: usize = 64 * 1024;
const RECOVERY_INTERVAL: std::time::Duration = std::time::Duration::from_secs(30);

pub fn filed_reply(request_uri: &str) -> String {
    format!(
        "The thread does not exist yet; request {request_uri} is with the operator, and the verdict will wake you."
    )
}

pub struct ThreadAsk {
    pub project_key: String,
    pub parent: Option<cairn_uri::ThreadHome>,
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

pub fn refuse_root(ask: &ThreadAsk) -> Result<(), String> {
    crate::threads::root::refuse_name(&ask.name)?;
    match &ask.parent {
        Some(parent) => crate::threads::root::refuse_parent_home(parent),
        None => Ok(()),
    }
}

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
    refuse_root(&ask)?;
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

pub fn thread_home(act: &CreateThreadAct) -> cairn_uri::ThreadHome {
    match &act.parent_home {
        Some(parent) => cairn_uri::ThreadHome::nested(parent.clone(), act.name.clone()),
        None => cairn_uri::ThreadHome::top(act.name.clone()),
    }
}

fn receipt_id(attempt_id: &str) -> String {
    format!("{KIND}:{attempt_id}")
}

#[doc(hidden)]
pub fn accepted_act(acceptance: &RequestAcceptance) -> Result<CreateThreadAct, String> {
    if acceptance.kind != RequestKind::CreateThread || acceptance.actor_id != ACTOR {
        return Err("wrong physical actor or kind for create_thread".into());
    }
    let act = decode_act(acceptance.target.as_deref())?;
    if acceptance.target_identity != act.address_key() {
        return Err("the acceptance names another thread address than its act".into());
    }
    Ok(act)
}

enum NotBorn {
    Unavailable(String),
    Retry(String),
}

pub(crate) struct CreateThreadConsumer {
    gate: Arc<tokio::sync::Mutex<()>>,
}

pub(crate) fn register(orch: &Orchestrator) -> Result<(), String> {
    orch.operator_requests
        .register(Arc::new(CreateThreadConsumer {
            gate: Arc::new(tokio::sync::Mutex::new(())),
        }))
}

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

#[doc(hidden)]
pub async fn recover(orch: &Orchestrator) -> Result<(), String> {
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

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use cairn_common::identity::*;
    use cairn_common::requests::*;

    use crate::orchestrator::Orchestrator;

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

    async fn all_open(orch: &Orchestrator) -> Vec<OperatorRequest> {
        cairn_db::storage::requests::list_requests(
            &orch.db.local,
            crate::authorization::WORKSPACE_ID,
            &RequestFilter {
                status: Some(RequestState::Open),
                kind: Some(RequestKind::CreateThread),
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap()
    }

    pub async fn newest_open(orch: &Orchestrator) -> OperatorRequest {
        all_open(orch)
            .await
            .into_iter()
            .next()
            .expect("an open create_thread request")
    }

    pub async fn open_named(orch: &Orchestrator, name: &str) -> OperatorRequest {
        all_open(orch)
            .await
            .into_iter()
            .find(|request| super::decode_act(request.target.as_deref()).unwrap().name == name)
            .unwrap_or_else(|| panic!("an open create_thread request for {name}"))
    }

    pub async fn drain(orch: &Orchestrator) {
        crate::operator_requests::delivery::drain_once(orch)
            .await
            .unwrap();
    }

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

    pub async fn accept_newest(orch: &Orchestrator) {
        let request = newest_open(orch).await;
        accept(orch, &request).await.unwrap();
        drain(orch).await;
        drain(orch).await;
    }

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

#[doc(hidden)]
pub async fn settle(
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
    let host = crate::threads::crud::prepare_host(orch, &db, &input)
        .await
        .map_err(|error| NotBorn::Retry(error.to_string()))?;
    let id = acceptance.attempt_id.clone();
    let request_id = acceptance
        .request_ids
        .first()
        .cloned()
        .ok_or_else(|| NotBorn::Unavailable("the acceptance names no request".into()))?;
    let claim = context.claim_id().to_string();
    let birth = crate::threads::crud::Birth {
        id: Some(id.clone()),
        refuse_former_address: true,
        root: false,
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
                if let Some(opening) = &act.opening {
                    let job = cairn_db::lineage::live_session_job_id_conn(conn, &thread.id)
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
        Err(DbError::Row(why)) => Err(NotBorn::Unavailable(why)),
        Err(other) => Err(NotBorn::Retry(other.to_string())),
    }
}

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
        return Ok(());
    };
    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::thread_db_change(&thread, "insert"),
    );
    crate::threads::route_initial_provider(orch, &thread.id).await;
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
            upstream_contribution_open: None,
        })
    }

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
        let act = accepted_act(context.acceptance())?;
        if let Err(error) = settle(orch, context, &act, Ok(())).await {
            tracing::warn!(attempt = %context.acceptance().attempt_id, %error, "create_thread birth left for recovery");
        }
        Ok(())
    }
}
