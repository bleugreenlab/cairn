//! `create_bucket`: a thread asks the operator for a durable bucket it will
//! own, and the bucket exists only once the operator accepts (tenet 1551).
//!
//! Filing freezes the whole act (project, owning thread by id, name, quota,
//! retention, sensitivity, lineage, and the requester's principal and
//! appearance) into the request's canonical target, so the card shows and
//! acceptance creates exactly one thing. Nothing about the bucket exists
//! before acceptance. Filing never waits; the verdict wakes the requester.
//!
//! Only the thread that will own the bucket asks for it: its own session or
//! a task it spawned, the same acting-thread rule that lets a thread ask for
//! its child threads. An issue run never acts for its parent thread.
//!
//! Acceptance inserts the `buckets` row and the attempt's settled report in
//! one transaction on the database that holds both, so an attempt still
//! acting after a restart proves no bucket was created, and recovery performs
//! the same insert under the same claim with the same id.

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

/// The one sentence a filing replies with.
pub fn filed_reply(request_uri: &str) -> String {
    format!(
        "The bucket does not exist yet; request {request_uri} is with the operator, and the verdict will wake you."
    )
}

/// What a thread asks for, before it is validated and frozen. The owning
/// thread is never part of the ask: it is the thread the calling run acts
/// for.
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

/// Ask the operator for a bucket owned by the thread the calling run acts
/// for. Refuses a caller that acts for no thread, an invalid name, quota or
/// retention, and a name a live bucket of that thread already holds; files
/// the frozen act otherwise, without waiting.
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
    // The origin of a thread's own run is that thread's canonical address.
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

/// The appearance frozen with an act carries the moment it was observed, so
/// asking again for the same bucket freezes an act that differs only in it.
/// When a live request already holds this address with an act equal in every
/// other field, the ask takes that request's appearance, so the store's own
/// same-caller check returns the standing request instead of refusing it.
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

/// Whether the act can be performed now exactly as frozen: the project still
/// has its key, the owning thread exists in it and is open, and no live
/// bucket of that thread has the name. The thread is matched by id, so a
/// renamed thread still owns what it asked for.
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

/// File the request for a frozen act, attributed to the run that asked.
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

/// Why a bucket was not created: the act can no longer be performed as
/// frozen (settled, visibly), or something that may pass on a retry (left
/// acting for recovery).
enum NotCreated {
    Unavailable(String),
    Retry(String),
}

pub(crate) struct CreateBucketConsumer {
    gate: Arc<tokio::sync::Mutex<()>>,
}

/// Register the consumer; the orchestrator does this as it is built.
pub(crate) fn register(orch: &Orchestrator) -> Result<(), String> {
    orch.operator_requests
        .register(Arc::new(CreateBucketConsumer {
            gate: Arc::new(tokio::sync::Mutex::new(())),
        }))
}

/// The recovery sweep, started with the other background workers: its first
/// pass runs at once, so a creation a previous process claimed and did not
/// finish completes at startup.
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

/// Finish every claimed creation a previous process left acting, under the
/// same exclusion dispatch holds. The insert and its report commit together,
/// so an acting attempt created no bucket.
pub(crate) async fn recover(orch: &Orchestrator) -> Result<(), String> {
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

/// Create the bucket, or settle why it cannot be created.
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
    // Bucket timestamps are milliseconds, the unit retention is measured in.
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
                // The attempt's own id, so a creation recovery finishes is
                // the same bucket the first dispatch would have made.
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

/// The approved coordinates, checked inside the creation's own transaction
/// so nothing between the last validation and the commit can move them: the
/// project still has the key the card showed, the owning thread is open in
/// it, and the name is still free among its live buckets.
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

    /// The card is the frozen act; whether it can be performed now is the
    /// availability, so a taken name or a closed thread disables Accept.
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

    /// Only the pre-creation refusal reports through the generic path; a
    /// creation's success is reported inside its own transaction.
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
        // A retryable failure leaves the attempt acting for recovery rather
        // than recording an inconclusive outcome no later creation upgrades.
        let act = accepted_act(context.acceptance())?;
        if let Err(error) = settle(orch, context, &act, Ok(())).await {
            tracing::warn!(attempt = %context.acceptance().attempt_id, %error, "create_bucket left for recovery");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::create_thread::testing::{accept, decline, drain};
    use super::*;
    use crate::orchestrator::OrchestratorBuilder;
    use cairn_common::identity::{AppearanceSnapshot, PrincipalRef, VerificationLevel};
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{LocalDb, SearchIndex};

    async fn fixture() -> Orchestrator {
        let root = tempfile::tempdir().unwrap().keep();
        let local = LocalDb::open_migrated_for_test(root.join("buckets.db"))
            .await
            .unwrap();
        let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
        let orch = OrchestratorBuilder::new(
            Arc::new(DbState::new(Arc::new(local), search)),
            Arc::new(TestServicesBuilder::new().build()),
            root,
            crate::surface_testing::surface_ports(),
        )
        .build();
        for statement in [
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('workspace','W',1,1)",
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('project','workspace','P','project','/tmp/buckets',1,1)",
            "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('thread','project','devops',1,1)",
            // An issue hanging from the thread: its run acts for no thread.
            "INSERT INTO issues(id,project_id,number,title,status,parent_thread_id,created_at,updated_at) VALUES('issue','project',1,'Ask','active','thread',1,1)",
            "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES('execution','recipe','issue','project','running',1,1)",
            "INSERT INTO jobs(id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES('job','execution','issue','project','Builder','running',1,1,'builder')",
            "INSERT INTO jobs(id,project_id,thread_id,node_name,status,created_at,updated_at,uri_segment) VALUES('thread-job','project','thread','Thread','running',1,1,'thread')",
            "INSERT INTO jobs(id,project_id,parent_job_id,node_name,status,created_at,updated_at,uri_segment) VALUES('task-job','project','thread-job','task','running',1,1,'survey')",
            "INSERT INTO runs(id,project_id,issue_id,job_id,status,created_at,updated_at,start_mode) VALUES('run','project','issue','job','live',1,1,'resume')",
            "INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at,start_mode) VALUES('thread-run','project','thread-job','live',1,1,'resume')",
            "INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at,start_mode) VALUES('task-run','project','task-job','live',1,1,'resume')",
        ] {
            orch.db.local.execute(statement, ()).await.unwrap();
        }
        orch
    }

    fn callback(run: &str) -> CallbackRequest {
        CallbackRequest {
            run_id: Some(run.into()),
            ..Default::default()
        }
    }

    fn ask(name: &str, max_bytes: u64) -> BucketAsk {
        BucketAsk {
            name: name.into(),
            max_bytes,
            retention: RetentionPolicy {
                superseded_blob_retention_days: 30,
            },
            sensitivity: Sensitivity::Confidential,
            lineage: Some("Nightly crawl of the docs site".into()),
        }
    }

    async fn count(orch: &Orchestrator, sql: &str) -> i64 {
        orch.db
            .local
            .query_opt(sql.to_string(), (), |row| row.i64(0))
            .await
            .unwrap()
            .unwrap()
    }

    async fn stored(orch: &Orchestrator, id: &str) -> OperatorRequest {
        store::get_request(&orch.db.local, id)
            .await
            .unwrap()
            .unwrap()
    }

    /// Accept `id` as the operator and deliver what that leaves.
    async fn accept_and_create(orch: &Orchestrator, id: &str) {
        accept(orch, &stored(orch, id).await).await.unwrap();
        drain(orch).await;
        drain(orch).await;
    }

    #[tokio::test]
    async fn a_request_creates_nothing_until_accepted_then_exactly_the_bucket() {
        let orch = fixture().await;
        let filed = request_create(&orch, &callback("thread-run"), ask("crawl", 5 << 30))
            .await
            .unwrap();
        assert!(filed.created);
        assert_eq!(filed.request.kind, RequestKind::CreateBucket);
        assert_eq!(filed.request.state, RequestState::Open);
        assert_eq!(
            filed.request.kind.verification_floor(),
            VerificationLevel::OperatorCredential
        );
        assert_eq!(count(&orch, "SELECT count(*) FROM buckets").await, 0);
        let act = decode_act(filed.request.target.as_deref()).unwrap();
        assert_eq!(act.thread_id, "thread");
        assert_eq!(act.thread_home, "devops");
        let facts: CreateBucketFacts = serde_json::from_value(
            filed.request.facts.clone().unwrap().document["document"].clone(),
        )
        .unwrap();
        assert_eq!(facts.act, act);

        accept_and_create(&orch, &filed.request.id).await;
        let (id, approved, principal, appearance, retention, sensitivity, max_bytes) = orch
            .db
            .local
            .query_opt(
                "SELECT id, approved_request_id, created_by_principal_json, created_by_appearance_json,
                        retention_policy_json, sensitivity, max_bytes
                   FROM buckets WHERE thread_id = 'thread' AND name = 'crawl'",
                (),
                |row| {
                    Ok((
                        row.text(0)?,
                        row.text(1)?,
                        row.text(2)?,
                        row.text(3)?,
                        row.text(4)?,
                        row.text(5)?,
                        row.i64(6)?,
                    ))
                },
            )
            .await
            .unwrap()
            .unwrap();
        let done = stored(&orch, &filed.request.id).await;
        assert_eq!(done.state, RequestState::Done);
        assert_eq!(approved, filed.request.id);
        assert_eq!(id, done.attempts[0].id);
        let principal: PrincipalRef = serde_json::from_str(&principal).unwrap();
        let appearance: AppearanceSnapshot = serde_json::from_str(&appearance).unwrap();
        assert_eq!(principal, act.requester_principal);
        assert_eq!(appearance, act.requester_appearance);
        assert_eq!(retention, r#"{"supersededBlobRetentionDays":30}"#);
        assert_eq!(sensitivity, "confidential");
        assert_eq!(max_bytes, 5 << 30);
        let outcome = super::super::wait::render_outcome(&done);
        assert!(
            outcome.contains("the bucket crawl of thread devops now exists"),
            "{outcome}"
        );

        // The bucket belongs to the thread by id, never by its name.
        orch.db
            .local
            .execute("UPDATE threads SET name = 'ops' WHERE id = 'thread'", ())
            .await
            .unwrap();
        assert_eq!(
            count(
                &orch,
                "SELECT count(*) FROM buckets WHERE thread_id = 'thread' AND name = 'crawl' AND deleted_at IS NULL"
            )
            .await,
            1
        );
    }

    #[tokio::test]
    async fn a_thread_task_asks_for_its_thread_and_an_issue_run_is_refused() {
        let orch = fixture().await;
        let filed = request_create(&orch, &callback("task-run"), ask("crawl", 1 << 30))
            .await
            .unwrap();
        let act = decode_act(filed.request.target.as_deref()).unwrap();
        assert_eq!(act.thread_id, "thread");

        let refused = request_create(&orch, &callback("run"), ask("other", 1 << 30))
            .await
            .unwrap_err();
        assert!(refused.contains("acts for no thread"), "{refused}");
        let generic = super::super::file(
            &orch,
            &callback("thread-run"),
            FileOperatorRequest {
                kind: RequestKind::CreateBucket,
                act: None,
                target: None,
                rationale: "a bucket please".into(),
                waiting: vec![],
                requirements: Default::default(),
            },
        )
        .await
        .unwrap_err();
        assert!(generic.contains("request_create"), "{generic}");
        for invalid in [ask("Crawl", 1 << 30), ask("crawl", 0)] {
            assert!(request_create(&orch, &callback("thread-run"), invalid)
                .await
                .is_err());
        }
        assert_eq!(
            count(
                &orch,
                "SELECT count(*) FROM requests WHERE kind = 'create_bucket'"
            )
            .await,
            1
        );
    }

    #[tokio::test]
    async fn one_open_request_holds_a_bucket_name_until_it_settles() {
        let orch = fixture().await;
        let first = request_create(&orch, &callback("thread-run"), ask("crawl", 1 << 30))
            .await
            .unwrap();
        // The retry freezes a later appearance; it still finds the same request.
        tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
        let again = request_create(&orch, &callback("thread-run"), ask("crawl", 1 << 30))
            .await
            .unwrap();
        assert!(!again.created);
        assert_eq!(again.request.id, first.request.id);
        let other = request_create(&orch, &callback("thread-run"), ask("crawl", 2 << 30))
            .await
            .unwrap_err();
        assert!(other.contains(&first.request.uri), "{other}");
        decline(&orch, &stored(&orch, &first.request.id).await, "Too big").await;
        drain(&orch).await;
        let declined = stored(&orch, &first.request.id).await;
        let outcome = super::super::wait::render_outcome(&declined);
        assert!(
            outcome.contains("no bucket was created") && outcome.contains("Too big"),
            "{outcome}"
        );
        assert_eq!(count(&orch, "SELECT count(*) FROM buckets").await, 0);
        let fresh = request_create(&orch, &callback("thread-run"), ask("crawl", 2 << 30))
            .await
            .unwrap();
        assert_ne!(fresh.request.id, first.request.id);
    }

    #[tokio::test]
    async fn a_live_name_is_refused_by_the_service_and_the_index() {
        let orch = fixture().await;
        let filed = request_create(&orch, &callback("thread-run"), ask("crawl", 1 << 30))
            .await
            .unwrap();
        accept_and_create(&orch, &filed.request.id).await;
        let refused = request_create(&orch, &callback("thread-run"), ask("crawl", 1 << 30))
            .await
            .unwrap_err();
        assert!(
            refused.contains("already has a live bucket named crawl"),
            "{refused}"
        );
        let raw = |id: &str| {
            format!(
                "INSERT INTO buckets(id,project_id,thread_id,name,max_bytes,retention_policy_json,sensitivity,created_by_principal_json,created_by_appearance_json,approved_request_id,created_at)
                 VALUES('{id}','project','thread','crawl',1,'{{}}','internal','{{}}','{{}}','r',1)"
            )
        };
        let duplicate = orch.db.local.execute(raw("raw"), ()).await.unwrap_err();
        assert!(
            duplicate.to_string().contains("idx_buckets_live_name")
                || duplicate
                    .to_string()
                    .to_ascii_lowercase()
                    .contains("unique"),
            "{duplicate}"
        );
        // A deleted bucket frees its name.
        orch.db
            .local
            .execute(
                "UPDATE buckets SET deleted_at = 2, deleted_by_principal_json = '{}', deleted_by_appearance_json = '{}'",
                (),
            )
            .await
            .unwrap();
        orch.db.local.execute(raw("raw"), ()).await.unwrap();
    }

    /// The name is taken between acceptance and creation: the fence inside
    /// the transaction refuses it and the request settles with the reason.
    #[tokio::test]
    async fn a_name_taken_after_acceptance_settles_without_a_second_bucket() {
        let orch = fixture().await;
        let filed = request_create(&orch, &callback("thread-run"), ask("crawl", 1 << 30))
            .await
            .unwrap();
        accept(&orch, &stored(&orch, &filed.request.id).await)
            .await
            .unwrap();
        orch.db
            .local
            .execute(
                "INSERT INTO buckets(id,project_id,thread_id,name,max_bytes,retention_policy_json,sensitivity,created_by_principal_json,created_by_appearance_json,approved_request_id,created_at)
                 VALUES('operator','project','thread','crawl',1,'{}','internal','{}','{}','r',1)",
                (),
            )
            .await
            .unwrap();
        drain(&orch).await;
        drain(&orch).await;
        recover(&orch).await.unwrap();
        assert_eq!(count(&orch, "SELECT count(*) FROM buckets").await, 1);
        let settled = stored(&orch, &filed.request.id).await;
        assert_ne!(settled.state, RequestState::Done);
        let outcome = super::super::wait::render_outcome(&settled);
        assert!(
            outcome.contains("no bucket was created")
                && outcome.contains("already has a live bucket"),
            "{outcome}"
        );
    }
}
