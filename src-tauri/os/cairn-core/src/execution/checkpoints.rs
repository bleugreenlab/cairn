use cairn_attention::wakes::GateOwner;
use cairn_common::authorization::{
    AuthorityAction, AuthorityAudience, AuthorityPlace, AuthorityPrincipal, AuthorityScope,
};
use cairn_common::identity::{AppearanceSnapshot, AppearanceTransport};
use cairn_db::turso::params;
use cairn_fleet::models::records as inference_records;

use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt, TrackedConnection};
pub use cairn_workflow::checkpoints::*;

#[derive(Debug, Clone)]
pub enum Confirmer {
    Operator(cairn_common::identity::PrincipalRef),
    RemoteOperator(Box<AppearanceSnapshot>),
    AgentRun(String),
    Unproven(&'static str),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfirmError {
    Refused(ConfirmRefusal),
    Unread(Box<UnreadVersion>),
    Superseded(String),
    Failed(String),
}

impl std::fmt::Display for ConfirmError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ConfirmError::Refused(refusal) => refusal.fmt(f),
            ConfirmError::Unread(unread) => unread.fmt(f),
            ConfirmError::Superseded(why) => f.write_str(why),
            ConfirmError::Failed(error) => f.write_str(error),
        }
    }
}

impl From<ConfirmError> for String {
    fn from(error: ConfirmError) -> Self {
        error.to_string()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfirmRefusal {
    pub gate_owner: GateOwner,
    pub may_confirm: String,
    pub reason: String,
}

impl std::fmt::Display for ConfirmRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Only {} may confirm this gated artifact. {} The gate is still pending.",
            self.may_confirm, self.reason
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnreadVersion {
    pub job_id: String,
    pub output_name: Option<String>,
    pub current_version: i64,
    pub current_data: String,
    pub vouched_version: Option<i64>,
    pub vouched_data: Option<String>,
    pub named: bool,
}

impl std::fmt::Display for UnreadVersion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let current = self.current_version;
        match (self.vouched_version, self.named) {
            (Some(vouched), true) if self.vouched_data.is_none() => write!(
                f,
                "You named v{vouched}, which this artifact does not have; it is now v{current}."
            )?,
            (Some(vouched), true) => write!(
                f,
                "You named v{vouched}, but this artifact is now v{current}."
            )?,
            (Some(vouched), false) => write!(
                f,
                "This artifact is now v{current}; you last read v{vouched}."
            )?,
            (None, _) => write!(
                f,
                "This artifact is now v{current}, and you have not read it."
            )?,
        }
        f.write_str(" Nothing was confirmed and the gate is still pending.")
    }
}

pub async fn confirm_gated_artifact(
    orch: &Orchestrator,
    job_id: &str,
    confirmer: &Confirmer,
    version: Option<i64>,
) -> Result<Confirmed, ConfirmError> {
    confirm_gated_artifact_as(
        orch,
        job_id,
        confirmer,
        ConfirmTarget {
            version,
            ..ConfirmTarget::default()
        },
    )
    .await
}

#[derive(Debug, Clone, Default)]
pub struct ConfirmTarget {
    pub version: Option<i64>,
    pub chain: Option<String>,
    pub artifact_id: Option<String>,
}

pub async fn confirm_gated_artifact_as(
    orch: &Orchestrator,
    job_id: &str,
    confirmer: &Confirmer,
    target: ConfirmTarget,
) -> Result<Confirmed, ConfirmError> {
    let appearance = match confirmer {
        Confirmer::RemoteOperator(appearance) => {
            if target.artifact_id.as_deref().is_none_or(str::is_empty) {
                return Err(ConfirmError::Superseded(
                    "Remote confirmation requires the artifactId of the displayed version".into(),
                ));
            }
            Some(appearance.as_ref())
        }
        _ => None,
    };
    let version = target.version;
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| ConfirmError::Failed(error.to_string()))?;
    match validate_confirmable(db.as_ref(), job_id)
        .await
        .map_err(ConfirmError::Failed)?
    {
        Confirmability::AlreadyConfirmed { at } => return Ok(Confirmed::Already { at }),
        Confirmability::Ungated => return Ok(Confirmed::Ungated),
        Confirmability::Pending(_) => {}
    }
    if let Err(error) = authorize(orch, &db, job_id, confirmer).await {
        if let ConfirmError::Refused(refusal) = &error {
            journal_refusal(orch, &db, job_id, confirmer, refusal).await?;
        }
        return Err(error);
    }

    let vouched = vouched_version(orch, &db, job_id, confirmer, version).await?;
    let head = gated_head(&db, job_id).await?;
    if target.chain.is_some() || target.artifact_id.is_some() {
        let Some(head) = &head else {
            return Err(ConfirmError::Failed(
                "Nothing is waiting on the artifact you confirmed. Nothing was confirmed.".into(),
            ));
        };
        let waiting = format!(
            "`{}` v{}",
            head.output_name.as_deref().unwrap_or(&head.artifact_type),
            head.version
        );
        if let Some(chain) = target.chain.as_deref() {
            if head.output_name.as_deref() != Some(chain) {
                return Err(ConfirmError::Failed(format!(
                    "`{chain}` is not what waits for confirmation now: {waiting} does. Read it before confirming it. Nothing was confirmed."
                )));
            }
        }
        if let Some(shown) = target.artifact_id.as_deref() {
            if head.id != shown {
                return Err(ConfirmError::Failed(format!(
                    "The version you were shown is no longer the one waiting for confirmation: {waiting} is. Nothing was confirmed."
                )));
            }
        }
    }
    let pinned = target.chain.is_some() || target.artifact_id.is_some();
    let expected = match (&head, vouched) {
        (Some(head), Some(vouched)) => {
            if vouched.version != i64::from(head.version) {
                return Err(unread(&db, head, vouched).await?);
            }
            Some(head.id.clone())
        }
        (Some(head), None) if pinned => Some(head.id.clone()),
        _ => None,
    };

    let artifact = match confirm_artifact(orch, &db, job_id, expected.as_deref(), appearance).await
    {
        Ok(artifact) => artifact,
        Err(error) => match (gated_head(&db, job_id).await?, vouched) {
            (Some(now), Some(vouched)) if Some(&now.id) != expected.as_ref() => {
                return Err(unread(&db, &now, vouched).await?)
            }
            _ => return Err(error),
        },
    };
    orch.notifier.artifact(&db, &artifact).await;
    crate::execution::gates::resume_gate::gate_changed(job_id);
    crate::execution::advancement::recompute_job(orch, job_id).map_err(ConfirmError::Failed)?;
    let version = artifact.version.into();
    match crate::execution::report_resolution::confirmed_report_waiting_on(
        &db,
        job_id,
        &artifact.id,
    )
    .await
    {
        Ok(children) if !children.is_empty() => {
            Ok(Confirmed::NowWaitingForChildren { version, children })
        }
        Ok(_) => Ok(Confirmed::Now { version }),
        Err(error) => {
            log::warn!(
                "Could not read issue resolution waits after confirming {}: {error}",
                artifact.id
            );
            Ok(Confirmed::Now { version })
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct Vouched {
    version: i64,
    named: bool,
}

async fn vouched_version(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    confirmer: &Confirmer,
    named: Option<i64>,
) -> Result<Option<Vouched>, ConfirmError> {
    if let Some(version) = named {
        return Ok(Some(Vouched {
            version,
            named: true,
        }));
    }
    let Confirmer::AgentRun(run_id) = confirmer else {
        return Ok(None);
    };
    let reader = cairn_core_base::run_context::authenticated_agent_for_run(&orch.db, run_id)
        .await
        .map_err(ConfirmError::Failed)?;
    let Some(head) = gated_head(db, job_id).await? else {
        return Ok(None);
    };
    let read = crate::execution::artifact_reads::last_read(
        db,
        &reader.job_id,
        job_id,
        head.output_name.as_deref(),
    )
    .await
    .map_err(ConfirmError::Failed)?;
    Ok(Some(Vouched {
        version: read.unwrap_or(0),
        named: false,
    }))
}

async fn gated_head(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<crate::models::Artifact>, ConfirmError> {
    let job_id = job_id.to_string();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move { gated_head_conn(conn, &job_id).await })
    })
    .await
    .map_err(|error| ConfirmError::Failed(error.to_string()))
}

async fn unread(
    db: &LocalDb,
    head: &crate::models::Artifact,
    vouched: Vouched,
) -> Result<ConfirmError, ConfirmError> {
    let job_id = head.job_id.clone().unwrap_or_default();
    let vouched_data = if vouched.version > 0 {
        let (job, chain, version) = (job_id.clone(), head.output_name.clone(), vouched.version);
        db.read(move |conn| {
            let (job, chain) = (job.clone(), chain.clone());
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT data FROM artifacts
                          WHERE job_id = ?1 AND output_name IS ?2 AND version = ?3",
                        params![job.as_str(), chain.as_deref(), version],
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Ok(Some(row.text(0)?)),
                    None => Ok(None),
                }
            })
        })
        .await
        .map_err(|error| ConfirmError::Failed(error.to_string()))?
    } else {
        None
    };
    Ok(ConfirmError::Unread(Box::new(UnreadVersion {
        job_id,
        output_name: head.output_name.clone(),
        current_version: head.version.into(),
        current_data: head.data.to_string(),
        vouched_version: (vouched.version > 0).then_some(vouched.version),
        vouched_data,
        named: vouched.named,
    })))
}

pub(crate) async fn confirm_artifact(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    vouched: Option<&str>,
    appearance: Option<&AppearanceSnapshot>,
) -> Result<crate::models::Artifact, ConfirmError> {
    let _turn = inference_records::profile_turn().await;
    if appearance.is_some()
        && !gated_head(db, job_id)
            .await?
            .is_some_and(|head| Some(head.id.as_str()) == vouched && !head.confirmed)
    {
        return Err(ConfirmError::Superseded(
            "The displayed artifact no longer awaits confirmation".into(),
        ));
    }
    let saved = orch.inference().before_confirm(orch, db, job_id).await?;
    let job_id_owned = job_id.to_string();
    let expected = match (saved.as_ref().map(|saved| saved.artifact_id.clone()), vouched) {
        (Some(saved), Some(vouched)) if saved != vouched => {
            return Err(ConfirmError::Superseded(format!(
                "the profile shows artifact {saved}, not the version you vouched for ({vouched}), so nothing was confirmed"
            )))
        }
        (saved, vouched) => saved.or(vouched.map(str::to_string)),
    };
    let (artifact, resumed) = db
        .write(|conn| {
            let (job_id, expected) = (job_id_owned.clone(), expected.clone());
            let appearance = appearance.cloned();
            Box::pin(async move {
                if appearance.is_some()
                    && !gated_head_conn(conn, &job_id).await?.is_some_and(|head| {
                        Some(head.id.as_str()) == expected.as_deref() && !head.confirmed
                    })
                {
                    return Err(cairn_core_base::storage::DbError::internal(
                        "The displayed artifact no longer awaits confirmation",
                    ));
                }
                let artifact =
                    confirm_latest_artifact_conn(conn, &job_id, expected.as_deref()).await?;
                crate::execution::review_verdicts::require_artifact_approval_conn(
                    conn, &job_id, &artifact,
                )
                .await?;

                let resumed = crate::execution::gates::resume_gate::claim_confirmed_conn(
                    conn, &job_id, &artifact,
                )
                .await?;
                crate::execution::report_resolution::note_confirmed_conn(
                    conn,
                    &artifact.id,
                    crate::execution::report_resolution::DoneVia::Confirmation,
                    appearance.as_ref(),
                )
                .await?;
                if let Some(appearance) = appearance {
                    record_remote_gate_decision(
                        conn,
                        &job_id,
                        &artifact.id,
                        "artifact_confirmed",
                        "confirm",
                        appearance,
                    )
                    .await?;
                }
                Ok((artifact, resumed))
            })
        })
        .await
        .map_err(|error| ConfirmError::Failed(error.to_string()))?;
    if let Some((record, result)) = resumed {
        crate::execution::gates::resume_gate::resume_confirmed(orch, record, result);
        if let Some(name) = artifact.output_name.as_deref() {
            if let Err(error) = crate::execution::artifact_revisions::deliver_artifact_revision(
                orch,
                job_id,
                name,
                &[],
            )
            .await
            {
                log::warn!(
                    "artifact revision: delivery on confirming {job_id}/{name} failed: {error}"
                );
            }
        }
    }
    if let Some(saved) = &saved {
        orch.inference().after_confirm(orch, saved).await;
    }
    Ok(artifact)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Confirmed {
    Now { version: i64 },
    NowWaitingForChildren { version: i64, children: Vec<String> },
    Already { at: i64 },
    Ungated,
}

pub async fn check_confirmation(
    orch: &Orchestrator,
    job_id: &str,
    confirmer: &Confirmer,
) -> Result<(), ConfirmError> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| ConfirmError::Failed(error.to_string()))?;
    authorize(orch, &db, job_id, confirmer).await
}

struct GateFacts {
    producer_root: String,
    owner: GateOwner,
    owner_label: Option<String>,
}

struct ConfirmerFacts {
    job_id: String,
    root: String,
    thread_session_of: Option<String>,
}

async fn authorize(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    confirmer: &Confirmer,
) -> Result<(), ConfirmError> {
    match confirmer {
        Confirmer::Operator(_) => return Ok(()),
        Confirmer::RemoteOperator(snapshot) => {
            return check_remote_appearance(snapshot).map_err(ConfirmError::Failed);
        }
        _ => {}
    }
    let gate = gate_facts(db, job_id).await?;
    let may_confirm = match (&gate.owner, &gate.owner_label) {
        (GateOwner::Operator, _) => "the operator".to_string(),
        (_, Some(label)) => format!("{label} (this issue's gate owner) or the operator"),
        (_, None) => "this issue's gate owner or the operator".to_string(),
    };
    let refuse = |reason: String| {
        Err(ConfirmError::Refused(ConfirmRefusal {
            gate_owner: gate.owner.clone(),
            may_confirm: may_confirm.clone(),
            reason,
        }))
    };
    let run_id = match confirmer {
        Confirmer::AgentRun(run_id) => run_id.as_str(),
        Confirmer::Unproven(carrier) => {
            return refuse(format!(
                "This {carrier} carries neither operator authority nor an authenticated agent run."
            ))
        }
        Confirmer::Operator(_) | Confirmer::RemoteOperator(_) => return Ok(()),
    };
    let caller = match confirmer_facts(orch, run_id).await {
        Ok(Some(caller)) => caller,
        Ok(None) | Err(_) => {
            return refuse("The confirming run is not an authenticated agent run.".to_string())
        }
    };
    if caller.root == gate.producer_root {
        return refuse(
            "The confirming run belongs to the chain that produced this artifact, and nobody confirms their own gate."
                .to_string(),
        );
    }
    let is_owner = match &gate.owner {
        GateOwner::Job(owner) => &caller.job_id == owner,
        GateOwner::Thread(owner) => caller.thread_session_of.as_ref() == Some(owner),
        GateOwner::Operator => false,
    };
    match (&gate.owner, is_owner) {
        (GateOwner::Operator, _) => refuse(
            "No thread or node coordinates this issue, so its gate waits on the operator."
                .to_string(),
        ),
        (_, false) => refuse("The confirming run is not this issue's gate owner.".to_string()),
        (_, true) => Ok(()),
    }
}

async fn gate_facts(db: &LocalDb, job_id: &str) -> Result<GateFacts, ConfirmError> {
    let job_id = job_id.to_string();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let producer_root = chain_root_conn(conn, &job_id)
                .await?
                .unwrap_or_else(|| job_id.clone());
            let mut rows = conn
                .query(
                    "SELECT COALESCE(j.issue_id, e.issue_id) FROM jobs j
                     LEFT JOIN executions e ON e.id = j.execution_id WHERE j.id = ?1",
                    params![producer_root.as_str()],
                )
                .await?;
            let issue_id = match rows.next().await? {
                Some(row) => row.opt_text(0)?,
                None => None,
            };
            drop(rows);
            let Some(issue_id) = issue_id else {
                return Ok(GateFacts {
                    producer_root,
                    owner: GateOwner::Operator,
                    owner_label: None,
                });
            };
            let (owner, owner_label) = gate_owner_conn(conn, &issue_id).await?;
            Ok(GateFacts {
                producer_root,
                owner,
                owner_label,
            })
        })
    })
    .await
    .map_err(|error| ConfirmError::Failed(error.to_string()))
}

#[doc(hidden)]
pub async fn gate_owner_conn(
    conn: &TrackedConnection,
    issue_id: &str,
) -> DbResult<(GateOwner, Option<String>)> {
    let owner = crate::orchestrator::wakes::gate_owner_for_child_conn(conn, issue_id).await?;
    let label = match &owner {
        GateOwner::Job(owner_job) => {
            cairn_db::lineage::home_uri_for_job_conn(conn, owner_job).await?
        }
        GateOwner::Thread(thread_id) => thread_uri_conn(conn, thread_id).await?,
        GateOwner::Operator => None,
    };
    Ok((owner, label))
}

async fn confirmer_facts(
    orch: &Orchestrator,
    run_id: &str,
) -> Result<Option<ConfirmerFacts>, String> {
    let agent = cairn_core_base::run_context::authenticated_agent_for_run(&orch.db, run_id).await?;
    let db = cairn_core_base::routing::routing_db_for_id(&orch.db, run_id)
        .await
        .map_err(|error| error.to_string())?;
    let job_id = agent.job_id.clone();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let Some(root) = chain_root_conn(conn, &job_id).await? else {
                return Ok(None);
            };
            let mut rows = conn
                .query(
                    &format!(
                        "SELECT CASE WHEN {} THEN j.thread_id END FROM jobs j WHERE j.id = ?1",
                        cairn_db::lineage::SESSION_JOB_SHAPE
                    ),
                    params![job_id.as_str()],
                )
                .await?;
            let thread_session_of = match rows.next().await? {
                Some(row) => row.opt_text(0)?,
                None => None,
            };
            Ok(Some(ConfirmerFacts {
                job_id: job_id.clone(),
                root,
                thread_session_of,
            }))
        })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn chain_root_conn(conn: &TrackedConnection, job_id: &str) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "WITH RECURSIVE up(id, parent, depth) AS (
                 SELECT id, parent_job_id, 0 FROM jobs WHERE id = ?1
                 UNION ALL
                 SELECT j.id, j.parent_job_id, up.depth + 1 FROM jobs j
                 JOIN up ON j.id = up.parent WHERE up.depth < 64
             )
             SELECT id FROM up WHERE parent IS NULL LIMIT 1",
            params![job_id],
        )
        .await?;
    cairn_core_base::storage::next_text(&mut rows, 0).await
}

async fn thread_uri_conn(conn: &TrackedConnection, thread_id: &str) -> DbResult<Option<String>> {
    Ok(cairn_db::lineage::home_for_thread_conn(conn, thread_id)
        .await?
        .map(|(project, home)| cairn_uri::build_thread_uri(&project, &home)))
}

async fn journal_refusal(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    confirmer: &Confirmer,
    refusal: &ConfirmRefusal,
) -> Result<(), ConfirmError> {
    let now = chrono::Utc::now().timestamp();
    let home = cairn_db::lineage::home_uri_for_job(db, job_id)
        .await
        .ok()
        .flatten();
    let (run_id, attribution, carrier) = match confirmer {
        Confirmer::AgentRun(run_id) => {
            let attribution =
                cairn_core_base::run_context::authenticated_agent_for_run(&orch.db, run_id)
                    .await
                    .ok()
                    .and_then(|agent| agent.appearance(now).ok());
            (Some(run_id.clone()), attribution, "agent run".to_string())
        }
        Confirmer::Unproven(carrier) => (None, None, (*carrier).to_string()),
        Confirmer::Operator(_) | Confirmer::RemoteOperator(_) => return Ok(()),
    };
    let who = attribution
        .as_ref()
        .and_then(|(actor, _)| match actor {
            cairn_common::identity::PrincipalRef::Agent { node, .. } => Some(node.clone()),
            _ => None,
        })
        .unwrap_or_else(|| format!("an unattributed {carrier}"));
    let event = cairn_db::storage::authority::NewAuthorizationEvent {
        scope: AuthorityScope::new(
            AuthorityPlace::Resource {
                canonical_uri: home.clone().unwrap_or_else(|| "cairn://db".to_string()),
            },
            AuthorityAction::Write,
        ),
        mutation: Some("update".to_string()),
        summary: format!(
            "Refused confirming the gated artifact of job {job_id} by {who}: {}",
            refusal.reason
        ),
        outcome: "forbidden".to_string(),
        reason: "artifact_confirmation_authority".to_string(),
        principal: AuthorityPrincipal {
            actor: attribution.as_ref().map(|(actor, _)| actor.clone()),
            ..Default::default()
        },
        audience: AuthorityAudience::workspace(crate::authorization::WORKSPACE_ID),
        run_id,
        request_uri: Some(home.unwrap_or_else(|| job_id.to_string())),
        grant_id: None,
        request_acceptance: None,
        slot_use: None,
        decision_actor: attribution.as_ref().map(|(actor, _)| actor.clone()),
        appearance_snapshot: attribution.map(|(_, appearance)| appearance),
        decided_at: now,
    };
    cairn_db::storage::authority::append_event(&orch.db.local, event)
        .await
        .map(|_| ())
        .map_err(|error| {
            ConfirmError::Failed(format!(
                "{refusal} The refusal could not be journaled: {error}"
            ))
        })
}

pub(crate) fn check_remote_appearance(appearance: &AppearanceSnapshot) -> Result<(), String> {
    if appearance.evidence().transport != AppearanceTransport::RemoteClient {
        return Err("Expected an authenticated remote GUI appearance".into());
    }
    Ok(())
}

pub(crate) async fn record_remote_gate_decision(
    conn: &TrackedConnection,
    job_id: &str,
    artifact_id: &str,
    reason: &str,
    mutation: &str,
    appearance: AppearanceSnapshot,
) -> DbResult<()> {
    let canonical_uri = cairn_db::lineage::home_uri_for_job_conn(conn, job_id)
        .await?
        .unwrap_or_else(|| "cairn://db".into());
    let event = cairn_db::storage::authority::NewAuthorizationEvent {
        scope: AuthorityScope::new(
            AuthorityPlace::Resource {
                canonical_uri: canonical_uri.clone(),
            },
            AuthorityAction::Write,
        ),
        mutation: Some("update".into()),
        summary: format!("{mutation} artifact {artifact_id} of job {job_id}"),
        outcome: "direct".into(),
        reason: reason.into(),
        principal: AuthorityPrincipal {
            actor: Some(appearance.principal().clone()),
            ..Default::default()
        },
        audience: AuthorityAudience::workspace(crate::authorization::WORKSPACE_ID),
        run_id: None,
        request_uri: Some(canonical_uri),
        grant_id: None,
        request_acceptance: None,
        slot_use: None,
        decision_actor: Some(appearance.principal().clone()),
        decided_at: chrono::Utc::now().timestamp(),
        appearance_snapshot: Some(appearance),
    };
    cairn_db::storage::authority::append_event_conn(conn, &event)
        .await
        .map(|_| ())
}

#[cfg(feature = "test-utils")]
pub async fn confirm_artifact_for_test(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
) -> Result<crate::models::Artifact, ConfirmError> {
    confirm_artifact(orch, db, job_id, None, None).await
}
