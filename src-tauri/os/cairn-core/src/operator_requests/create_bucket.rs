use std::sync::Arc;

use async_trait::async_trait;
use cairn_common::buckets::{BucketName, RetentionPolicy, Sensitivity};
use cairn_common::protocol::CallbackRequest;
use cairn_common::requests::*;
use cairn_db::storage::requests as store;
use serde_json::json;

use super::registry::{ActorFacts, ConsumerReport, ExecutorTarget, RequestConsumer};
use super::AcceptedRequestContext;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbError, RowExt};

pub(crate) const ACTOR: &str = "buckets.create";
const KIND: &str = "create_bucket";
const RECOVERY_INTERVAL: std::time::Duration = std::time::Duration::from_secs(30);

pub fn filed_reply(request_uri: &str) -> String {
    format!(
        "The bucket does not exist yet; request {request_uri} is with the operator, and the verdict will wake you."
    )
}

#[derive(Debug, Clone)]
pub struct BucketAsk {
    pub name: String,
    pub max_bytes: u64,
    pub retention: RetentionPolicy,
    pub sensitivity: Sensitivity,
    pub lineage: Option<String>,
}

pub(crate) fn encode_act(act: &CreateBucketAct) -> Result<String, String> {
    serde_json::to_string(act).map_err(|error| format!("the bucket act is unencodable: {error}"))
}

pub fn decode_act(target: Option<&str>) -> Result<CreateBucketAct, String> {
    let target = target.ok_or("a create_bucket request names its frozen act")?;
    serde_json::from_str(target).map_err(|error| format!("the bucket act is unreadable: {error}"))
}

fn taken(act: &CreateBucketAct) -> String {
    format!(
        "the thread {} already has a live bucket named {}",
        act.thread_home,
        act.name.as_str()
    )
}

pub async fn request_create(
    orch: &Orchestrator,
    request: &CallbackRequest,
    ask: BucketAsk,
) -> Result<FiledOperatorRequest, String> {
    let origin = super::origin(orch, request).await?;
    let Some(thread_id) = origin.acting_thread_id.clone() else {
        return Err(format!(
            "A bucket is owned by the thread that asks for it, from its own session or a task it spawned; {} acts for no thread (an issue's run never acts for its parent thread). Message the thread that should own the bucket and ask it to request one.",
            origin.home
        ));
    };
    let name = BucketName::parse(&ask.name)?;
    let (project, home) = cairn_uri::parse_uri(&origin.uri)
        .as_ref()
        .and_then(cairn_uri::thread_root)
        .ok_or_else(|| format!("{} is not a thread's address", origin.uri))?;
    let db = orch.db.for_project(&project).await;
    let (project_id, project_key) = super::create_thread::project_by_key(&db, &project).await?;
    let thread = cairn_core_base::threads::queries::get(&db, &thread_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or("the thread this run acts for no longer exists")?;
    if thread.project_id != project_id {
        return Err("the thread this run acts for moved to another project".into());
    }
    let agent = cairn_core_base::run_context::authenticated_agent(&orch.db, request).await?;
    let (requester_principal, requester_appearance) =
        agent.appearance(super::now().saturating_mul(1000))?;
    let act = CreateBucketAct {
        project_id,
        project_key,
        thread_id,
        thread_home: home.path(),
        name,
        max_bytes: ask.max_bytes,
        retention: ask.retention,
        sensitivity: ask.sensitivity,
        lineage: ask.lineage.filter(|lineage| !lineage.trim().is_empty()),
        requester_principal,
        requester_appearance,
    };
    act.validate()?;
    available(orch, &act).await?;
    let act = same_as_held(orch, act).await?;
    file(orch, origin, act).await
}

async fn same_as_held(
    orch: &Orchestrator,
    mut act: CreateBucketAct,
) -> Result<CreateBucketAct, String> {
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
                kind: Some(RequestKind::CreateBucket),
                ..Default::default()
            },
            Some(200),
        )
        .await
        .map_err(|error| error.to_string())?;
        let held = requests
            .iter()
            .filter(|request| request.target_identity == act.address_key())
            .find_map(|request| decode_act(request.target.as_deref()).ok());
        if let Some(held) = held {
            let mut ours = act.clone();
            ours.requester_appearance = held.requester_appearance.clone();
            if ours == held {
                act = ours;
            }
            break;
        }
    }
    Ok(act)
}

async fn available(orch: &Orchestrator, act: &CreateBucketAct) -> Result<(), String> {
    let db = orch.db.for_project(&act.project_key).await;
    let (project_id, _) = super::create_thread::project_by_key(&db, &act.project_key)
        .await
        .map_err(|_| {
            format!(
                "project {} no longer exists under that key",
                act.project_key
            )
        })?;
    if project_id != act.project_id {
        return Err(format!(
            "project {} is no longer the project this request named",
            act.project_key
        ));
    }
    let thread = cairn_core_base::threads::queries::get(&db, &act.thread_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("the thread {} no longer exists", act.thread_home))?;
    if thread.project_id != act.project_id {
        return Err(format!(
            "the thread {} moved to another project",
            act.thread_home
        ));
    }
    if !thread.status.is_active() {
        return Err(format!(
            "the thread {} is closed, and a closed thread is given no new bucket",
            act.thread_home
        ));
    }
    let live = db
        .query_opt(
            "SELECT 1 FROM buckets WHERE thread_id = ?1 AND name = ?2 AND deleted_at IS NULL",
            (act.thread_id.clone(), act.name.as_str().to_string()),
            |row| row.i64(0),
        )
        .await
        .map_err(|error| error.to_string())?;
    if live.is_some() {
        return Err(taken(act));
    }
    Ok(())
}

async fn file(
    orch: &Orchestrator,
    origin: super::Origin,
    act: CreateBucketAct,
) -> Result<FiledOperatorRequest, String> {
    let adapter = super::consumer(orch, RequestKind::CreateBucket).await?;
    let target = encode_act(&act)?;
    adapter.facts(orch, None, Some(&target)).await?;
    let contribution = RequestContribution {
        id: String::new(),
        request_id: String::new(),
        origin_uri: origin.uri,
        run_id: origin.run_id,
        principal: origin.principal,
        wake_destination: origin.home,
        owner_uri: origin.owner,
        answered_by_call: false,
        rationale: format!(
            "Asks for the bucket {} of thread {}",
            act.name.as_str(),
            act.thread_home
        ),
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
            kind: RequestKind::CreateBucket,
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

fn receipt_id(attempt_id: &str) -> String {
    format!("{KIND}:{attempt_id}")
}

fn accepted_act(acceptance: &RequestAcceptance) -> Result<CreateBucketAct, String> {
    if acceptance.kind != RequestKind::CreateBucket || acceptance.actor_id != ACTOR {
        return Err("wrong physical actor or kind for create_bucket".into());
    }
    let act = decode_act(acceptance.target.as_deref())?;
    if acceptance.target_identity != act.address_key() {
        return Err("the acceptance names another bucket address than its act".into());
    }
    Ok(act)
}

enum NotCreated {
    Unavailable(String),
    Retry(String),
}

pub(crate) struct CreateBucketConsumer {
    gate: Arc<tokio::sync::Mutex<()>>,
}

pub(crate) fn register(orch: &Orchestrator) -> Result<(), String> {
    orch.operator_requests
        .register(Arc::new(CreateBucketConsumer {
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
                tracing::warn!(%error, "create_bucket recovery retained unresolved claims");
            }
        }
    });
}

#[doc(hidden)]
pub async fn recover(orch: &Orchestrator) -> Result<(), String> {
    let adapter = orch.operator_requests.consumer(KIND)?;
    let _gate = adapter.exclusion().await;
    let attempts = store::unresolved_claims(&orch.db.local, RequestKind::CreateBucket)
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

async fn settle(
    orch: &Orchestrator,
    context: &AcceptedRequestContext,
    act: &CreateBucketAct,
    recheck: Result<(), String>,
) -> Result<(), String> {
    let outcome = match recheck {
        Err(why) => Err(NotCreated::Unavailable(why)),
        Ok(()) => create(orch, context, act).await,
    };
    match outcome {
        Ok(()) => Ok(()),
        Err(NotCreated::Unavailable(why)) => {
            context
                .report(
                    orch,
                    &receipt_id(&context.acceptance().attempt_id),
                    ConsumerReport {
                        outcome: RequestAttemptOutcome::Failed,
                        document: json!({"phase": "before_create", "error": why}),
                        settled: true,
                        built_commit: None,
                    },
                )
                .await
        }
        Err(NotCreated::Retry(why)) => Err(why),
    }
}

async fn create(
    orch: &Orchestrator,
    context: &AcceptedRequestContext,
    act: &CreateBucketAct,
) -> Result<(), NotCreated> {
    let acceptance = context.acceptance().clone();
    let request_id = acceptance
        .request_ids
        .first()
        .cloned()
        .ok_or_else(|| NotCreated::Unavailable("the acceptance names no request".into()))?;
    let encode = |value: Result<String, serde_json::Error>| {
        value.map_err(|error| NotCreated::Unavailable(error.to_string()))
    };
    let principal = encode(serde_json::to_string(&act.requester_principal))?;
    let appearance = encode(serde_json::to_string(&act.requester_appearance))?;
    let retention = encode(serde_json::to_string(&act.retention))?;
    let claim = context.claim_id().to_string();
    let now = super::now();
    let created_at = chrono::Utc::now().timestamp_millis();
    let db = orch.db.for_project(&act.project_key).await;
    let created = db
        .exclusive(|conn| {
            let (act, acceptance, claim, request_id) = (
                act.clone(),
                acceptance.clone(),
                claim.clone(),
                request_id.clone(),
            );
            let (principal, appearance, retention) =
                (principal.clone(), appearance.clone(), retention.clone());
            Box::pin(async move {
                fence_conn(conn, &act).await?;
                let id = acceptance.attempt_id.clone();
                conn.execute(
                    "INSERT INTO buckets
                       (id, project_id, thread_id, name, max_bytes, retention_policy_json,
                        sensitivity, lineage, created_by_principal_json,
                        created_by_appearance_json, approved_request_id, created_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
                    cairn_db::turso::params![
                        id.as_str(),
                        act.project_id.as_str(),
                        act.thread_id.as_str(),
                        act.name.as_str(),
                        act.max_bytes as i64,
                        retention,
                        act.sensitivity.as_str(),
                        act.lineage.clone(),
                        principal,
                        appearance,
                        request_id.as_str(),
                        created_at
                    ],
                )
                .await
                .map_err(|error| {
                    if error.to_string().to_ascii_lowercase().contains("unique") {
                        DbError::Row(taken(&act))
                    } else {
                        error.into()
                    }
                })?;
                let evidence = json!({"bucket": {
                    "id": id,
                    "name": act.name.as_str(),
                    "threadId": act.thread_id,
                }});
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
                Ok(())
            })
        })
        .await;
    match created {
        Ok(()) => {
            super::delivery::kick();
            Ok(())
        }
        Err(DbError::Row(why)) => Err(NotCreated::Unavailable(why)),
        Err(other) => Err(NotCreated::Retry(other.to_string())),
    }
}

async fn fence_conn(
    conn: &cairn_db::storage::TrackedConnection,
    act: &CreateBucketAct,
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
    let thread = cairn_core_base::threads::queries::get_conn(conn, &act.thread_id).await?;
    let standing = thread
        .as_ref()
        .is_some_and(|thread| thread.project_id == act.project_id && thread.status.is_active());
    if !standing {
        return Err(DbError::Row(format!(
            "the thread {} was closed, moved or deleted after the request was accepted; nothing was created",
            act.thread_home
        )));
    }
    let live = conn
        .query(
            "SELECT 1 FROM buckets WHERE thread_id = ?1 AND name = ?2 AND deleted_at IS NULL",
            cairn_db::turso::params![act.thread_id.as_str(), act.name.as_str()],
        )
        .await?
        .next()
        .await?
        .is_some();
    if live {
        return Err(DbError::Row(taken(act)));
    }
    Ok(())
}

#[async_trait]
impl RequestConsumer for CreateBucketConsumer {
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
        act.validate()?;
        available(orch, &act).await?;
        Ok(ActorFacts {
            document: serde_json::to_value(CreateBucketFacts { act })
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
        act.validate()?;
        available(orch, &act).await
    }

    async fn contains_commits(
        &self,
        _: &Orchestrator,
        _: &str,
        _: &[String],
    ) -> Result<(), String> {
        Err("create_bucket has no commit requirements".into())
    }

    async fn executor_target(&self, _: &Orchestrator, _: &str) -> Result<ExecutorTarget, String> {
        Err("create_bucket names no executor".into())
    }

    async fn verify_report(
        &self,
        _: &Orchestrator,
        _: &AcceptedRequestContext,
        report: ConsumerReport,
    ) -> Result<ConsumerReport, String> {
        if report.outcome != RequestAttemptOutcome::Failed || !report.settled {
            return Err(
                "a create_bucket success is reported only with the bucket that is its evidence"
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
            tracing::warn!(attempt = %context.acceptance().attempt_id, %error, "create_bucket left for recovery");
        }
        Ok(())
    }
}
