use crate::orchestrator::Orchestrator;
use cairn_common::protocol::CallbackRequest;
use cairn_core_base::resource_support::home::resolve_home_relative_against;
use cairn_fleet::project_services::authority;
use cairn_fleet::project_services::runs::ServiceRun;

pub async fn refuse(orch: &Orchestrator, request: &CallbackRequest) -> Option<String> {
    authority::refuse(
        orch,
        &orch.project_services.runs,
        request,
        resolve_home_relative_against,
    )
    .await
}

#[async_trait::async_trait]
impl authority::ServiceAuthorityHost for Orchestrator {
    async fn run_belongs_to_service(&self, run_id: &str) -> Result<bool, String> {
        run_belongs_to_a_service(self, run_id).await
    }

    async fn record_authority_event(&self, run: &ServiceRun, event: authority::AuthorityEvent<'_>) {
        match event {
            authority::AuthorityEvent::Target(target) => {
                super::note_target(self, run, target).await
            }
            authority::AuthorityEvent::Refused { tool, reason } => {
                super::note_refusal(self, run, tool, reason).await
            }
        }
    }
}

async fn run_belongs_to_a_service(orch: &Orchestrator, run_id: &str) -> Result<bool, String> {
    let Ok(db) = cairn_core_base::routing::routing_db_for_id(&orch.db, run_id).await else {
        return Ok(false);
    };
    let config = db
        .query_opt_text(
            "SELECT j.agent_config_id FROM runs r JOIN jobs j ON j.id = r.job_id WHERE r.id = ?1",
            cairn_db::turso::params![run_id],
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(config.as_deref() == Some(cairn_fleet::project_services::SERVICE_AGENT_CONFIG))
}

pub struct StandingLeaseActor {
    pub actor: crate::authorization::AuthorityActor,
    pub appearance: cairn_common::identity::AppearanceSnapshot,
    pub owner: String,
    pub thread_id: String,
    pub project_id: String,
    pub job_id: String,
}

pub struct CapacityLeaseAct<'a> {
    pub executor_id: &'a str,
    pub machine: &'a str,
    pub operation: cairn_common::authorization::LeaseOperation,
    pub lease_id: Option<&'a str>,
    pub capacity: cairn_common::authorization::LeaseCapacity,
    pub ttl_minutes: Option<u64>,
    pub reason: &'a str,
}

fn capacity_lease_scope(
    orch: &Orchestrator,
    executor_id: &str,
) -> cairn_common::authorization::AuthorityScope {
    use cairn_common::authorization::{AuthorityAction, AuthorityPlace, AuthorityScope};
    AuthorityScope::new(
        AuthorityPlace::Executor {
            runner_device_id: orch.anon_device_manager.device_id(),
            executor_id: executor_id.into(),
            device_id: cairn_fleet::management::executor_device_id(orch, executor_id),
        },
        AuthorityAction::Lease,
    )
}

pub fn capacity_lease_request(
    orch: &Orchestrator,
    actor: &crate::authorization::AuthorityActor,
    act: CapacityLeaseAct<'_>,
) -> cairn_common::authorization::AuthorityRequest {
    use cairn_common::authorization::{
        ActDigest, AuthorityMutation, AuthorityPlace, AuthorityRequest, LeaseOperation,
    };
    let scope = capacity_lease_scope(orch, act.executor_id);
    let AuthorityPlace::Executor {
        runner_device_id: runner,
        device_id: device,
        ..
    } = &scope.place
    else {
        unreachable!()
    };
    let digest = ActDigest::of("executor.capacity-lease", |enc| {
        enc.field("runner", runner);
        enc.field("executor", act.executor_id);
        enc.field("device", device);
        enc.field("actor", actor.principal.node_uri.as_deref().unwrap_or(""));
        enc.field("run", actor.context.run_id.as_deref().unwrap_or(""));
        enc.json("holder", &serde_json::json!(actor.context.actor));
        enc.field("scope", "capacity");
        enc.field("operation", act.operation.as_str());
        enc.field("lease", act.lease_id.unwrap_or(""));
        enc.json("capacity", &serde_json::json!(act.capacity));
        enc.json("ttlMinutes", &serde_json::json!(act.ttl_minutes));
        enc.field("reason", act.reason);
    });
    let quantity = |value: Option<u64>| value.map_or_else(|| "none".into(), |v| v.to_string());
    let ttl = act
        .ttl_minutes
        .map_or_else(|| "unchanged".into(), |ttl| format!("{ttl} minutes"));
    let mut request = AuthorityRequest::new(
        scope,
        match act.operation {
            LeaseOperation::Acquire => AuthorityMutation::Create,
            _ => AuthorityMutation::Update,
        },
        format!(
            "{} capacity lease on {}: cores {}, memoryBytes {}, TTL {} ({}): {}",
            act.operation.as_str(),
            act.machine,
            quantity(act.capacity.cores.map(u64::from)),
            quantity(act.capacity.memory_bytes),
            ttl,
            actor
                .principal
                .node_uri
                .as_deref()
                .unwrap_or("unidentified"),
            act.reason
        ),
    )
    .with_act(digest);
    request.facts.lease_capacity = Some(act.capacity);
    request.facts.lease_operation = Some(act.operation);
    request
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CapacityGrantApproval {
    pub executor_id: String,
    pub service_run_id: String,
    pub service_principal: String,
    pub max_cores: String,
    pub max_memory_bytes: String,
}

pub async fn mint_capacity_grant(
    orch: &Orchestrator,
    approval: CapacityGrantApproval,
    operator: cairn_common::identity::AppearanceSnapshot,
) -> Result<cairn_common::authorization::AuthorityGrant, String> {
    use crate::authorization::{issue_grant, GrantIssue};
    use cairn_common::authorization::{
        AuthorityConstraint, AuthorityConstraintSet, AuthorityLifetimeKind, AuthorityPlace,
        AuthorityPrincipal, AuthorityProvenance, LeaseCapacity,
    };
    use cairn_common::identity::PrincipalPosition;

    let CapacityGrantApproval {
        executor_id,
        service_run_id,
        service_principal,
        max_cores,
        max_memory_bytes,
    } = approval;
    let cores = (!max_cores.is_empty())
        .then(|| {
            max_cores
                .parse::<u32>()
                .ok()
                .filter(|n| *n > 0 && n.to_string() == max_cores)
                .ok_or("maxCores must be a positive decimal integer")
        })
        .transpose()?;
    let bytes = (!max_memory_bytes.is_empty())
        .then(|| {
            max_memory_bytes
                .parse::<i64>()
                .ok()
                .filter(|n| *n > 0 && n.to_string() == max_memory_bytes)
                .ok_or(
                    "maxMemoryBytes must be a positive decimal integer within the lease byte range",
                )
        })
        .transpose()?;
    if cores.is_none() && bytes.is_none() {
        return Err("approve at least one capacity bound".into());
    }
    operator.validate().map_err(|error| error.to_string())?;
    operator
        .principal()
        .validate_at(PrincipalPosition::DecisionActor)
        .map_err(|error| error.to_string())?;

    let (resolved, machine) = cairn_fleet::management::machine_of(orch, &executor_id)?;
    if resolved != executor_id {
        return Err("approval requires the stable executor ID, not its name".into());
    }
    let run = orch
        .project_services
        .runs
        .get(&service_run_id)
        .ok_or("the standing service run is no longer live")?;
    let (owner, _) = live_standing_service_identity(orch, &run, &service_run_id).await?;
    if owner != service_principal {
        return Err("the standing run does not match the approved service principal".into());
    }
    let capacity = LeaseCapacity {
        cores,
        memory_bytes: bytes.map(|n| n as u64),
    };
    let request = cairn_common::authorization::AuthorityRequest::new(
        capacity_lease_scope(orch, &executor_id),
        cairn_common::authorization::AuthorityMutation::Create,
        format!("Capacity grant on {machine} for {owner}"),
    );
    if !matches!(&request.scope.place, AuthorityPlace::Executor { device_id, .. } if !device_id.is_empty())
    {
        return Err("the executor has no verified device identity".into());
    }
    issue_grant(
        &orch.db.local,
        GrantIssue {
            request,
            principal: AuthorityPrincipal {
                actor: Some(cairn_common::identity::PrincipalRef::Agent {
                    node: owner.clone(),
                    run_id: None,
                }),
                ..Default::default()
            },
            audience: cairn_common::authorization::AuthorityAudience::workspace(
                crate::authorization::WORKSPACE_ID,
            ),
            lifetime: AuthorityLifetimeKind::Standing,
            request_id: None,
            turn_id: None,
            session_id: None,
            expires_at: None,
            provenance: AuthorityProvenance {
                issuer: "operator_capacity_grant".into(),
                decision_actor: Some(operator.principal().clone()),
                appearance_snapshot: Some(operator),
                node_uri: Some(owner),
                ..Default::default()
            },
            constraints: AuthorityConstraintSet::new(vec![AuthorityConstraint::LeaseCapacity {
                max_cores: capacity.cores,
                max_memory_bytes: capacity.memory_bytes,
            }]),
        },
    )
    .await
}

async fn live_standing_service_identity(
    orch: &Orchestrator,
    run: &ServiceRun,
    run_id: &str,
) -> Result<(String, String), String> {
    if !matches!(
        run.role,
        cairn_fleet::project_services::runs::ServiceRunRole::Standing
    ) {
        return Err("only a standing service can hold a service lease".into());
    }
    let thread_id = run
        .owner
        .thread_id()
        .ok_or("only a thread-owned service can hold a service lease")?;
    let record_id = run
        .lease_service_id
        .as_deref()
        .ok_or("the service has no stored lease identity")?;
    // WHY: Version 1 is immutable across updates and freshly minted after deletion.
    let owner = format!("cairn://service-principals/{thread_id}/{record_id}");
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &run.project_id)
        .await
        .map_err(|error| error.to_string())?;
    let job_id = cairn_db::storage::executor_leases::standing_service_job_id(&db, &owner, run_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or("the run ended, the owning thread closed, or the service was replaced or deleted")?;
    Ok((owner, job_id))
}

pub async fn standing_lease_actor(
    orch: &Orchestrator,
    request: &CallbackRequest,
) -> Result<Option<StandingLeaseActor>, String> {
    use cairn_common::authorization::{AuthorityAudience, AuthorityContext, AuthorityPrincipal};
    use cairn_common::identity::{
        Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, PrincipalRef,
        VerificationMethod, VerificationRecord, VerificationStatus, VerificationStrength,
    };
    use cairn_common::protocol::DispatchOrigin;

    let Some(run) = orch.project_services.runs.for_request(request) else {
        if matches!(request.origin, Some(DispatchOrigin::StandingService { .. })) {
            return Err("this standing service incarnation is no longer live".into());
        }
        if let Some(run_id) = request.run_id.as_deref() {
            if run_belongs_to_a_service(orch, run_id).await? {
                return Err("this service run is no longer live".into());
            }
        }
        return Ok(None);
    };
    let Some(DispatchOrigin::StandingService { run_id, generation }) = &request.origin else {
        return Err("only an authenticated standing service can hold a service lease".into());
    };
    if request.run_id.as_ref() != Some(run_id) || run.generation != *generation {
        return Err("the callback does not belong to this standing service incarnation".into());
    }
    let (owner, job_id) = live_standing_service_identity(orch, &run, run_id).await?;
    let thread_id = run
        .owner
        .thread_id()
        .ok_or("a lease service needs an owning thread")?;
    let durable = PrincipalRef::Agent {
        node: owner.clone(),
        run_id: None,
    };
    let principal = PrincipalRef::Agent {
        node: owner.clone(),
        run_id: Some(run_id.clone()),
    };
    let at = chrono::Utc::now().timestamp();
    let verification = VerificationRecord::new(
        VerificationMethod::NodeSession,
        VerificationStatus::Verified,
        None,
        None,
        Some(run_id.clone()),
        None,
        VerificationStrength::new("service-relay-bound").map_err(|error| error.to_string())?,
        at,
        Vec::new(),
    )
    .map_err(|error| error.to_string())?;
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::StandingServiceRelay,
        Address::Resource { node: run.home() },
        verification,
        at,
        None,
    )
    .map_err(|error| error.to_string())?;
    let appearance = AppearanceSnapshot::new(principal.clone(), evidence, Vec::new(), None)
        .map_err(|error| error.to_string())?;
    let audience = AuthorityAudience::workspace(crate::authorization::WORKSPACE_ID);
    Ok(Some(StandingLeaseActor {
        actor: crate::authorization::AuthorityActor {
            principal: AuthorityPrincipal {
                node_uri: Some(run.home()),
                run_id: Some(run_id.clone()),
                actor: Some(principal),
                ..Default::default()
            },
            context: AuthorityContext {
                audience: Some(audience.clone()),
                run_id: Some(run_id.clone()),
                actor: Some(durable),
                ..Default::default()
            },
            audience,
            db: orch.db.local.clone(),
        },
        appearance,
        owner,
        thread_id: thread_id.to_string(),
        project_id: run.project_id.clone(),
        job_id,
    }))
}
