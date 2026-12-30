use std::sync::Arc;

use async_trait::async_trait;
use cairn_common::authorization::ActBinding;
use cairn_common::requests::*;
use cairn_db::storage::requests as store;
use serde_json::json;

use super::fenced_command::declared;
use super::registry::{self, ActorFacts, RequestConsumer};
use super::{consumer, now, publish};
use crate::orchestrator::Orchestrator;
use crate::publication_port::StartRequest;

#[doc(hidden)]
pub const WINDOW_CLOSED: &str = "the acceptance's chain window closed; accept the rebuild card";

pub(crate) const PUBLICATION_WINDOW_CLOSED: &str =
    "the acceptance's chain window closed before the release started; nothing was started. Accept the project's declared release to start it";

#[async_trait]
#[doc(hidden)]
pub trait ChainEffects: Send + Sync {
    async fn declaration_unchanged(
        &self,
        orch: &Orchestrator,
        act: &FencedCommandAct,
        declared: &DeclaredAct,
    ) -> Result<(), String>;
    async fn start_publication(
        &self,
        orch: &Orchestrator,
        project_id: &str,
        request: StartRequest,
    ) -> Result<String, String>;
    async fn started_by(
        &self,
        orch: &Orchestrator,
        start_key: &str,
    ) -> Result<Option<String>, String>;
}

#[doc(hidden)]
pub fn start_key(parent_attempt_id: &str, ordinal: u32) -> String {
    format!("chain:{parent_attempt_id}:{ordinal}")
}

pub(crate) struct Live;

#[async_trait]
impl ChainEffects for Live {
    async fn declaration_unchanged(
        &self,
        orch: &Orchestrator,
        act: &FencedCommandAct,
        declared: &DeclaredAct,
    ) -> Result<(), String> {
        declared::declaration_unchanged(orch, act, declared).await
    }

    async fn start_publication(
        &self,
        orch: &Orchestrator,
        project_id: &str,
        request: StartRequest,
    ) -> Result<String, String> {
        start_publication(orch, project_id, request).await
    }

    async fn started_by(
        &self,
        orch: &Orchestrator,
        start_key: &str,
    ) -> Result<Option<String>, String> {
        started_by(orch, start_key).await
    }
}

pub(crate) async fn start_publication(
    orch: &Orchestrator,
    project_id: &str,
    request: StartRequest,
) -> Result<String, String> {
    let started = orch.publications().start(orch, project_id, request).await?;
    publication_uri(orch, &started.publication).await
}

pub(crate) async fn started_by(
    orch: &Orchestrator,
    start_key: &str,
) -> Result<Option<String>, String> {
    match orch.publications().started_by(orch, start_key).await? {
        Some(started) => publication_uri(orch, &started.publication).await.map(Some),
        None => Ok(None),
    }
}

async fn publication_uri(
    orch: &Orchestrator,
    publication: &cairn_db::storage::publications::Publication,
) -> Result<String, String> {
    use cairn_core_base::storage::RowExt;
    let project_id = &publication.project_id;
    let unreadable = |error: String| {
        format!(
            "publication {} started, but its project's key is unreadable: {error}",
            publication.id
        )
    };
    let project_key = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| unreadable(error.to_string()))?
        .query_opt(
            "SELECT key FROM projects WHERE id = ?1",
            (project_id.to_string(),),
            |row| row.text(0),
        )
        .await
        .map_err(|error| unreadable(error.to_string()))?
        .ok_or_else(|| unreadable("the project is gone".into()))?;
    Ok(cairn_uri::build_project_publication_uri(
        &project_key,
        &publication.id,
    ))
}

enum Stop {
    Refuse(String),
    Retry(String),
}

#[doc(hidden)]
pub async fn process(
    orch: &Orchestrator,
    parent_attempt_id: &str,
    ordinal: u32,
) -> Result<(), String> {
    process_with(orch, parent_attempt_id, ordinal, &Live).await
}

#[doc(hidden)]
pub async fn process_with(
    orch: &Orchestrator,
    parent_attempt_id: &str,
    ordinal: u32,
    effects: &dyn ChainEffects,
) -> Result<(), String> {
    let db = &orch.db.local;
    let chain = store::get_chain(db, parent_attempt_id, ordinal)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("attempt {parent_attempt_id} has no chain {ordinal}"))?;
    if chain.state != store::ChainState::Pending {
        return Ok(());
    }
    let kind = match chain.kind {
        ChainKind::Publication => return publication(orch, &chain, effects).await,
        ChainKind::Rebuild => RequestKind::Rebuild,
    };
    let child = match &chain.child_request_id {
        Some(child) => child.clone(),
        None => file_child(orch, &chain).await?,
    };
    let adapter = match consumer(orch, kind).await {
        Ok(adapter) => adapter,
        Err(error) => return refuse(orch, &chain, error).await,
    };
    let done = store::done_attempts_since(db, kind, chain.created_at)
        .await
        .map_err(|error| error.to_string())?;
    for (attempt_id, built) in done {
        if adapter
            .contains_commits(orch, &built, std::slice::from_ref(&chain.commit))
            .await
            .is_ok()
        {
            store::settle_chain(
                db,
                &chain.parent_attempt_id,
                chain.ordinal,
                store::ChainSettlement::Satisfied { attempt_id },
                now(),
            )
            .await
            .map_err(|error| error.to_string())?;
            return Ok(());
        }
    }
    if chrono::Utc::now().timestamp_millis() >= chain.deadline_unix_ms {
        return refuse(orch, &chain, WINDOW_CLOSED.into()).await;
    }
    if store::kind_has_unresolved_attempt(db, kind)
        .await
        .map_err(|error| error.to_string())?
    {
        return Ok(());
    }
    match accept_child(orch, &chain, kind, &child, adapter).await {
        Ok(()) => Ok(()),
        Err(Stop::Refuse(reason)) => refuse(orch, &chain, reason).await,
        Err(Stop::Retry(error)) => Err(error),
    }
}

async fn publication(
    orch: &Orchestrator,
    chain: &store::RequestChain,
    effects: &dyn ChainEffects,
) -> Result<(), String> {
    let key = start_key(&chain.parent_attempt_id, chain.ordinal);
    if let Some(child_uri) = effects.started_by(orch, &key).await? {
        return settle_started(orch, chain, child_uri).await;
    }
    let parent = store::get_attempt(&orch.db.local, &chain.parent_attempt_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or("the chain's parent attempt is missing")?;
    let act = match parent.acceptance.fenced_command.as_ref() {
        Some(fenced) => &fenced.act,
        None => {
            return refuse(
                orch,
                chain,
                "the chain's parent is not a declared act".into(),
            )
            .await
        }
    };
    let Some(declared) = act.declaration.as_ref() else {
        return refuse(
            orch,
            chain,
            "the chain's parent is not a declared act".into(),
        )
        .await;
    };
    let element = declared
        .then
        .as_ref()
        .and_then(|then| then.0.get(chain.ordinal as usize));
    let Some(DeclaredThen::Publish(publish)) = element else {
        return refuse(
            orch,
            chain,
            format!("the parent's then[{}] names no publication", chain.ordinal),
        )
        .await;
    };
    if chrono::Utc::now().timestamp_millis() >= chain.deadline_unix_ms {
        return refuse(orch, chain, PUBLICATION_WINDOW_CLOSED.into()).await;
    }
    if let Err(reason) = effects.declaration_unchanged(orch, act, declared).await {
        return refuse(orch, chain, reason).await;
    }
    let request = StartRequest {
        kind: Some(publish.kind.clone()),
        commit: Some(chain.commit.clone()),
        version: Some(publish.version.clone()),
        act_id: Some(chain.parent_attempt_id.clone()),
        trigger: "accepted".into(),
        requested_by: Some("operator".into()),
        rehearsal: publish.rehearsal,
        start_key: Some(key.clone()),
        ..Default::default()
    };
    match effects
        .start_publication(orch, &act.project_id, request)
        .await
    {
        Ok(child_uri) => settle_started(orch, chain, child_uri).await,
        Err(reason) => match effects.started_by(orch, &key).await? {
            Some(child_uri) => settle_started(orch, chain, child_uri).await,
            None => refuse(orch, chain, reason).await,
        },
    }
}

async fn settle_started(
    orch: &Orchestrator,
    chain: &store::RequestChain,
    child_uri: String,
) -> Result<(), String> {
    store::settle_chain(
        &orch.db.local,
        &chain.parent_attempt_id,
        chain.ordinal,
        store::ChainSettlement::Started { child_uri },
        now(),
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

async fn refuse(
    orch: &Orchestrator,
    chain: &store::RequestChain,
    reason: String,
) -> Result<(), String> {
    store::settle_chain(
        &orch.db.local,
        &chain.parent_attempt_id,
        chain.ordinal,
        store::ChainSettlement::Refused(super::scrub_text(reason)),
        now(),
    )
    .await
    .map_err(|error| error.to_string())?;
    Ok(())
}

async fn file_child(orch: &Orchestrator, chain: &store::RequestChain) -> Result<String, String> {
    let install = orch.anon_device_manager.device_id();
    let parent = store::get_attempt(&orch.db.local, &chain.parent_attempt_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or("the chain's parent attempt is missing")?;
    let label = parent
        .acceptance
        .fenced_command
        .as_ref()
        .and_then(|fenced| fenced.act.declaration.as_ref())
        .map(|declared| declared.label.clone())
        .unwrap_or_else(|| parent.acceptance.kind.as_str().to_string());
    let input = store::NormalizedRequest {
        workspace_id: crate::authorization::WORKSPACE_ID.into(),
        kind: RequestKind::Rebuild,
        target: None,
        target_identity: install.clone(),
        coalescing_key: Some(format!("rebuild:{install}")),
        contribution: RequestContribution {
            id: String::new(),
            request_id: String::new(),
            origin_uri: String::new(),
            run_id: String::new(),
            principal: cairn_common::identity::PrincipalRef::Machine { device_id: install },
            wake_destination: String::new(),
            owner_uri: String::new(),
            answered_by_call: false,
            rationale: format!(
                "{label} landed {}; its acceptance chains into a rebuild of exactly that commit",
                chain.commit
            ),
            waiting: vec![],
            requirements: RequestRequirements::default(),
            minimum_target: None,
            normalized_target: json!({}),
            active: true,
            satisfied_by_attempt: None,
            withdrawal: None,
            created_at: 0,
            filer_appearance: None,
        },
    };
    store::file_chained_request(
        &orch.db.local,
        &chain.parent_attempt_id,
        chain.ordinal,
        &input,
        now(),
    )
    .await
    .map_err(|error| error.to_string())
}

async fn accept_child(
    orch: &Orchestrator,
    chain: &store::RequestChain,
    kind: RequestKind,
    child: &str,
    adapter: Arc<dyn RequestConsumer>,
) -> Result<(), Stop> {
    let db = &orch.db.local;
    let read = |error: cairn_db::storage::DbError| Stop::Retry(error.to_string());
    let parent = store::get_attempt(db, &chain.parent_attempt_id)
        .await
        .map_err(read)?
        .ok_or_else(|| Stop::Refuse("the chain's parent attempt is missing".into()))?;
    let parent = parent.acceptance;
    if !parent.meets_chained_floor(kind.verification_floor()) {
        return Err(Stop::Refuse(format!(
            "{} requires a stronger acceptance than its parent carried",
            kind.as_str()
        )));
    }
    let request = store::get_request(db, child)
        .await
        .map_err(read)?
        .ok_or_else(|| Stop::Refuse("the chained request is missing".into()))?;
    if request.state != RequestState::Open {
        return Err(Stop::Refuse(format!(
            "the chained request is {}, not open",
            request.state.as_str()
        )));
    }
    let published = publish(orch, &request, adapter.as_ref())
        .await
        .map_err(Stop::Refuse)?;
    if let Some(why) = published.unavailable {
        return Err(Stop::Refuse(why));
    }
    let request = store::get_request(db, child)
        .await
        .map_err(read)?
        .ok_or_else(|| Stop::Refuse("the chained request is missing".into()))?;
    let shown = request
        .facts
        .as_ref()
        .ok_or_else(|| Stop::Refuse("the chained request has no actor facts".into()))?;
    let facts: ActorFacts = serde_json::from_value(shown.document.clone())
        .map_err(|error| Stop::Refuse(format!("actor facts are unreadable: {error}")))?;
    let required: Vec<String> = request
        .requesters
        .iter()
        .filter(|entry| {
            entry.active
                && entry.satisfied_by_attempt.is_none()
                && request.member_request_ids.contains(&entry.request_id)
        })
        .flat_map(|entry| entry.requirements.commits.iter().cloned())
        .collect();
    adapter
        .contains_commits(orch, &chain.commit, &required)
        .await
        .map_err(|error| {
            Stop::Refuse(format!(
                "the rebuild card also asks for a commit the landed {} does not contain ({error}); accept the rebuild card",
                chain.commit
            ))
        })?;
    let mut ids = request.member_request_ids.clone();
    ids.sort();
    ids.dedup();
    let definition = registry::definition(kind.as_str()).map_err(Stop::Refuse)?;
    let envelope = RequestAcceptance {
        upstream_contribution: None,
        upstream_contribution_open: None,
        schema_version: 1,
        install_id: orch.anon_device_manager.device_id(),
        workspace_id: request.workspace_id.clone(),
        cohort_id: request.cohort_id.clone(),
        request_ids: ids,
        attempt_id: uuid::Uuid::new_v4().to_string(),
        actor_id: definition.actor.into(),
        kind,
        target: request.target.clone(),
        target_identity: request.target_identity.clone(),
        binding: ActBinding::fresh(&registry::act_digest(
            kind,
            request.target.as_deref(),
            None,
            None,
            None,
        )),
        facts_version: shown.version,
        shown_facts_version: None,
        rebound: vec![],
        revision: request.revision,
        candidate_commit: Some(chain.commit.clone()),
        base_commit: facts.base_commit.clone(),
        policy_project_id: facts.policy_project_id.clone(),
        drain: None,
        fenced_command: None,
        secret_slot: None,
        chained_from: Some(ChainedFrom {
            parent_attempt_id: parent.attempt_id.clone(),
            parent_authorization_event_id: chain_parent_event(orch, &chain.parent_attempt_id)
                .await?,
            parent_binding_digest: parent.binding.digest.clone(),
        }),
        carried_from: None,
        operator: parent.operator.clone(),
        appearance: parent.appearance.clone(),
        accepted_at: now(),
    };
    adapter
        .validate_snapshot(orch, &envelope)
        .await
        .map_err(Stop::Refuse)?;
    store::accept_chained_request(db, &envelope)
        .await
        .map_err(read)?;
    Ok(())
}

async fn chain_parent_event(orch: &Orchestrator, parent: &str) -> Result<String, Stop> {
    store::get_attempt(&orch.db.local, parent)
        .await
        .map_err(|error| Stop::Retry(error.to_string()))?
        .map(|attempt| attempt.authorization_event_id)
        .ok_or_else(|| Stop::Refuse("the chain's parent attempt is missing".into()))
}
