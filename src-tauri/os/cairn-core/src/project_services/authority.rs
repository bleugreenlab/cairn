//! What a service's runs may do, and who may call a service.
//!
//! A service holds two kinds of run, both under its home
//! (`cairn://p/<project>/services/<id>`, or for a thread's service
//! `cairn://p/<project>/<thread>/services/<name>`) and both attributed to the
//! service's own Agent principal.
//!
//! A thread's service is callable only by its owning thread: the thread
//! itself, one of its tasks, or one of its pages ([`admit_caller`]). So the
//! thread every call acts for is the owner, and every delegation below is
//! bounded by the owning thread's own authority: a thread cannot mint a
//! service that outranks it.
//!
//! - The **standing** run is the incarnation used by startup code, timers, and
//!   background loops.
//! - A **delegated** run is minted for one call and finalized when the call
//!   ends. Its authority is the service's intersected with the caller's, and
//!   every Cairn request the service makes while serving that call carries it.
//!   For an agent caller in the same project that intersection is
//!   representable: project resources, under the service's `deny` fence, with
//!   every `run` batch verdict-only and nothing committed. A page caller's
//!   viewer grants never enter it: a page's call reaches its owning thread's
//!   database and may run code only as a page-call batch, which the run tool
//!   places under the page-call sandbox policy (no checkout, reads confined to
//!   the system, the interpreter, and its own scratch; see
//!   `docs/worktree-fence.md`).
//!
//! The intersection is enforced here, at the one dispatch door every tool call
//! passes (cairn-mcp's `dispatch::dispatch_tool`), and it is narrower than the
//! caller wherever narrowing was simpler than modelling: no `file:` writes, no
//! service control or service calls (no chains, no loops), no places outside
//! the project, no REPLs or workflow targets. One caller is not narrowed that
//! far: the thread that owns a service, calling it itself (its schedule, its
//! session, its tasks), also invokes its MCP tools, skill scripts, and executor
//! verbs ([`DelegatedScope::Owner`]), each logged, and never a prompt.

#[cfg(test)]
use serde_json::Value;

use crate::orchestrator::Orchestrator;
use crate::resource_support::home::resolve_home_relative_against;
use cairn_common::protocol::CallbackRequest;
use cairn_fleet::project_services::authority;
use cairn_fleet::project_services::runs::ServiceRun;
#[cfg(test)]
use cairn_fleet::project_services::runs::{DelegatedScope, ServiceRunRole};
#[cfg(test)]
use cairn_fleet::project_services::{
    protocol::CallerKind,
    runs::{admit_caller, delegation_for, BatchStop, BatchStopHost, ServiceRuns},
};

/// The refusal for a tool call from a service run, or `None` when it may
/// proceed (including every call that is not from a service run at all).
/// A refusal is also written to the service's log.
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

/// Whether `run_id`'s job is a service job. A run no database knows is not
/// one; the ownership fences answer for unknown runs.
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
            device_id: crate::fleet::management::executor_device_id(orch, executor_id),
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

    let (resolved, machine) = crate::fleet::leases::machine_of(orch, &executor_id)?;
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

#[cfg(test)]
fn classify(run: &ServiceRun, tool: &str, payload: &Value) -> Result<(), String> {
    authority::classify(run, tool, payload, resolve_home_relative_against)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn run(role: ServiceRunRole) -> ServiceRun {
        ServiceRun {
            project_id: "p".into(),
            project_key: "cairn".into(),
            owner: cairn_fleet::project_services::ServiceOwner::Project,
            service: "judge".into(),
            generation: 1,
            default_branch: "main".into(),
            lease_service_id: None,
            role,
        }
    }

    #[tokio::test]
    async fn lease_actor_is_the_stored_service_not_its_home_or_call() {
        use cairn_common::protocol::DispatchOrigin;

        let (orch, _config) =
            crate::fleet::service_placement_testing::tests::attached_orchestrator().await;
        let db = orch.db.local.clone();
        cairn_fleet::project_services::testing::seed_project(&db).await;
        let thread_id = "4e5bea8e-cddb-4afa-9423-17a8bdd99c78";
        let original = "ef7a3645-608e-41e2-8324-fc88dd54ef42";
        let replacement = "bb7e515f-50f3-4ccc-a69f-a221740b7e6e";
        db.execute(
            "INSERT INTO threads (id, project_id, name, status, created_at, updated_at)
             VALUES (?1, 'p', 'spanish', 'active', 1, 1)",
            cairn_db::turso::params![thread_id],
        )
        .await
        .unwrap();
        for (id, version) in [(original, 1_i64), (replacement, 2)] {
            db.execute(
                "INSERT INTO thread_services (id, project_id, thread_id, name, version, data, source_hash, created_at)
                 VALUES (?1, 'p', ?2, 'judge', ?3, '{}', 'hash', 1)",
                cairn_db::turso::params![id, thread_id, version],
            ).await.unwrap();
        }
        let standing = |name, record: &str, generation| {
            let mut standing = run(ServiceRunRole::Standing);
            standing.owner = cairn_fleet::project_services::ServiceOwner::Thread {
                id: thread_id.into(),
                home: cairn_uri::ThreadHome::top(name),
            };
            standing.lease_service_id = Some(record.into());
            standing.generation = generation;
            standing
        };
        let service_job = super::super::rows::ensure_service_job(
            &db,
            "p",
            &standing("spanish", original, 1).owner,
            "judge",
        )
        .await
        .unwrap();
        for id in ["standing-1", "standing-2", "standing-3"] {
            db.execute(
                "INSERT INTO runs (id, project_id, job_id, status, start_mode, created_at, updated_at)
                 VALUES (?1, 'p', ?2, 'live', 'service', 1, 1)",
                cairn_db::turso::params![id, service_job.as_str()],
            ).await.unwrap();
        }
        let request = |id: &str, generation| CallbackRequest {
            run_id: Some(id.into()),
            origin: Some(DispatchOrigin::StandingService {
                run_id: id.into(),
                generation,
            }),
            tool: "write".into(),
            payload: json!({"changes":[{"target":"cairn://executors/studio/lease","mode":"patch",
                "payload":{"action":"renew","leaseId":"lease-1"}}]}),
            ..Default::default()
        };
        orch.project_services
            .runs
            .insert("standing-1", standing("spanish", original, 1));
        let first = request("standing-1", 1);
        let owner = standing_lease_actor(&orch, &first)
            .await
            .unwrap()
            .unwrap()
            .owner;
        assert!(refuse(&orch, &first).await.is_none());
        let generic = CallbackRequest {
            origin: None,
            ..first.clone()
        };
        assert!(refuse(&orch, &generic).await.is_some());
        assert!(standing_lease_actor(&orch, &generic).await.is_err());

        db.execute(
            "UPDATE threads SET name = 'renamed' WHERE id = ?1",
            cairn_db::turso::params![thread_id],
        )
        .await
        .unwrap();
        orch.project_services
            .runs
            .insert("standing-2", standing("renamed", original, 2));
        let second = request("standing-2", 2);
        assert_eq!(
            standing_lease_actor(&orch, &second)
                .await
                .unwrap()
                .unwrap()
                .owner,
            owner
        );
        assert!(standing_lease_actor(&orch, &request("standing-2", 1))
            .await
            .is_err());

        db.execute(
            "DELETE FROM thread_services WHERE thread_id = ?1",
            cairn_db::turso::params![thread_id],
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO thread_services (id, project_id, thread_id, name, version, data, source_hash, created_at)
             VALUES (?1, 'p', ?2, 'judge', 1, '{}', 'hash', 1)",
            cairn_db::turso::params![replacement, thread_id],
        ).await.unwrap();
        assert!(standing_lease_actor(&orch, &second).await.is_err());
        orch.project_services
            .runs
            .insert("standing-3", standing("renamed", replacement, 3));
        let third = request("standing-3", 3);
        assert_ne!(
            standing_lease_actor(&orch, &third)
                .await
                .unwrap()
                .unwrap()
                .owner,
            owner
        );
        db.execute(
            "UPDATE threads SET status = 'closed' WHERE id = ?1",
            cairn_db::turso::params![thread_id],
        )
        .await
        .unwrap();
        assert!(standing_lease_actor(&orch, &third).await.is_err());
    }

    fn spanish() -> cairn_fleet::project_services::ServiceOwner {
        cairn_fleet::project_services::ServiceOwner::Thread {
            id: "t-1".into(),
            home: cairn_uri::ThreadHome::top("spanish"),
        }
    }

    /// A thread's service serves its thread, the thread's tasks, and the
    /// thread's pages; no other thread, issue node, or project.
    #[test]
    fn a_thread_service_admits_only_callers_acting_for_its_thread() {
        let owner = spanish();
        for acting_for in [
            "cairn://p/cairn/french/task/spanish",
            "cairn://p/other/spanish",
            "cairn://p/cairn/spanish/services/tutor",
            "not a uri",
        ] {
            admit_caller(&owner, "cairn", &caller(CallerKind::Agent, acting_for)).unwrap_err();
        }
    }

    /// A thread service's standing run reads only its own home, which sits
    /// beneath its thread.
    #[test]
    fn a_thread_services_standing_run_reaches_only_its_home() {
        let mut standing = run(ServiceRunRole::Standing);
        standing.owner = spanish();
        standing.service = "tutor".into();
        let read = |path: &str| classify(&standing, "read_batch", &json!({"paths": [path]}));
        assert!(read("cairn:~/status").is_ok());
        assert!(read("cairn://p/cairn/spanish/services/tutor/log").is_ok());
        for outside in [
            "cairn://p/cairn/spanish",
            "cairn://p/cairn/spanish/db?sql=SELECT 1",
            "cairn://p/cairn/spanish/services/other",
            "cairn://p/cairn/services/tutor",
        ] {
            assert!(read(outside).is_err(), "{outside}");
        }
        assert!(classify(
            &standing,
            "write",
            &json!({"changes": [{"target": "cairn://p/cairn/spanish/db/rows", "mode": "create"}]})
        )
        .is_err());
    }

    /// A thread's service may push a reading to a metric of its project, on
    /// its own account or inside its thread's call, and nothing more there:
    /// no definition, patch or other project's metric, and a project service
    /// not at all. Whether its thread owns the metric is the dispatch's check.
    #[test]
    fn a_thread_service_may_push_metric_readings_and_nothing_else_of_metrics() {
        let write = |run: &ServiceRun, target: &str, mode: &str| {
            classify(
                run,
                "write",
                &json!({"changes": [{"target": target, "mode": mode, "payload": {"value": 1}}]}),
            )
        };
        let mut standing = run(ServiceRunRole::Standing);
        standing.owner = spanish();
        standing.service = "tutor".into();
        let mut owner_call = run(ServiceRunRole::Delegated {
            caller_kind: CallerKind::Schedule,
            acting_for: "cairn://p/cairn/spanish".into(),
            scope: DelegatedScope::Owner {
                thread: cairn_uri::ThreadHome::top("spanish"),
            },
        });
        owner_call.owner = spanish();
        for thread_service in [&standing, &owner_call] {
            assert!(write(
                thread_service,
                "cairn:@/metrics/cloudflare.errors",
                "append"
            )
            .is_ok());
            assert!(write(thread_service, "cairn://p/cairn/metrics/x", "append").is_ok());
            for (target, mode) in [
                ("cairn:@/metrics/x", "patch"),
                ("cairn:@/metrics", "append"),
                ("cairn://p/other/metrics/x", "append"),
            ] {
                assert!(
                    write(thread_service, target, mode).is_err(),
                    "{mode} {target}"
                );
            }
        }
        // A push beside any other write is judged as that write.
        let mixed = classify(
            &standing,
            "write",
            &json!({"changes": [
                {"target": "cairn:@/metrics/x", "mode": "append"},
                {"target": "cairn://p/cairn/12/comments", "mode": "append"}
            ]}),
        );
        assert!(mixed.is_err());
        let project_standing = run(ServiceRunRole::Standing);
        assert!(write(&project_standing, "cairn:@/metrics/x", "append").is_err());
        assert!(write(&delegated(), "cairn:@/metrics/x", "append").is_err());
    }

    fn delegated() -> ServiceRun {
        run(ServiceRunRole::Delegated {
            caller_kind: CallerKind::Agent,
            acting_for: "cairn://p/cairn/12/1/builder".into(),
            scope: DelegatedScope::ProjectAgent { thread: None },
        })
    }

    fn caller(
        kind: CallerKind,
        acting_for: &str,
    ) -> cairn_fleet::project_services::protocol::CallerFrame {
        cairn_fleet::project_services::protocol::CallerFrame {
            kind,
            acting_for: acting_for.into(),
            agent: None,
            viewer: None,
            instrument: None,
        }
    }

    #[test]
    fn the_thread_a_call_acts_for_owns_its_data() {
        let project = cairn_fleet::project_services::ServiceOwner::Project;
        assert_eq!(
            delegation_for(&project, &caller(CallerKind::Page, "cairn://p/cairn/prep")),
            DelegatedScope::PageCall {
                thread: cairn_uri::ThreadHome::top("prep")
            }
        );
        assert_eq!(
            delegation_for(
                &project,
                &caller(CallerKind::Agent, "cairn://p/cairn/prep/task/scout")
            ),
            DelegatedScope::ProjectAgent {
                thread: Some(cairn_uri::ThreadHome::top("prep"))
            }
        );
        assert_eq!(
            delegation_for(
                &project,
                &caller(CallerKind::Agent, "cairn://p/cairn/12/1/builder")
            ),
            DelegatedScope::ProjectAgent { thread: None }
        );
        assert_eq!(
            delegation_for(&project, &caller(CallerKind::Schedule, "cairn://p/cairn")),
            DelegatedScope::ProjectAgent { thread: None },
            "a project's schedule keeps the project scope"
        );
        assert!(matches!(
            delegation_for(
                &project,
                &caller(CallerKind::Page, "cairn://p/cairn/12/1/builder")
            ),
            DelegatedScope::Empty { .. }
        ));
    }

    /// The owner scope invokes tool targets; the narrowed agent scope and a
    /// page's do not; nothing invokes a workflow, a response, or a REPL.
    #[test]
    fn only_the_owner_scope_runs_tool_targets() {
        let delegated_as = |scope: DelegatedScope| {
            let mut run = run(ServiceRunRole::Delegated {
                caller_kind: CallerKind::Schedule,
                acting_for: "cairn://p/cairn/spanish".into(),
                scope,
            });
            run.owner = spanish();
            run
        };
        let owner = delegated_as(DelegatedScope::Owner {
            thread: cairn_uri::ThreadHome::top("spanish"),
        });
        let agent = delegated_as(DelegatedScope::ProjectAgent {
            thread: Some(cairn_uri::ThreadHome::top("spanish")),
        });
        let page = delegated_as(DelegatedScope::PageCall {
            thread: cairn_uri::ThreadHome::top("spanish"),
        });
        let target = |target: &str| json!({"commands": [{"target": target}]});
        for allowed in [
            "cairn://mcp/cairn-bugs/list_reports",
            "cairn://skills/testing/scripts/run-coverage",
        ] {
            assert!(
                classify(&owner, "run", &target(allowed)).is_ok(),
                "{allowed}"
            );
            assert!(
                classify(&agent, "run", &target(allowed)).is_err(),
                "{allowed}"
            );
            assert!(
                classify(&page, "run", &target(allowed)).is_err(),
                "{allowed}"
            );
        }
        for refused in [
            "cairn://responses/summarize",
            "cairn://mcp/cairn-bugs",
            "cairn://executors/local",
            "cairn://executors/local/look",
            "cairn://p/cairn/spanish/procedures/collect",
        ] {
            assert!(
                classify(&owner, "run", &target(refused)).is_err(),
                "{refused}"
            );
        }
        assert!(classify(
            &owner,
            "run",
            &json!({"commands": [{"repl": "py", "code": "1"}]})
        )
        .is_err());
        assert!(classify(
            &owner,
            "read_batch",
            &json!({"paths": ["cairn://mcp/cairn-bugs"]})
        )
        .is_ok());
        assert!(classify(
            &agent,
            "read_batch",
            &json!({"paths": ["cairn://mcp/cairn-bugs"]})
        )
        .is_err());
        // The batch's executor chooses which machine serves a machine-service
        // call, so an owner's call may carry one.
        assert!(classify(
            &owner,
            "run",
            &json!({"executor": {"name": "local"}, "commands": [{"target": "cairn://mcp/axon/look"}]})
        )
        .is_ok());
    }

    fn page_call() -> ServiceRun {
        run(ServiceRunRole::Delegated {
            caller_kind: CallerKind::Page,
            acting_for: "cairn://p/cairn/prep".into(),
            scope: DelegatedScope::PageCall {
                thread: cairn_uri::ThreadHome::top("prep"),
            },
        })
    }

    #[test]
    fn a_page_call_reads_and_writes_its_owning_threads_database_and_nothing_else() {
        let page = page_call();
        assert!(page.is_page_call());
        assert!(!delegated().is_page_call());
        assert!(classify(
            &page,
            "read_batch",
            &json!({"paths": ["cairn://p/cairn/prep/db?sql=SELECT 1", "cairn://p/cairn/prep/db/attempts/7"]})
        )
        .is_ok());
        for (target, mode) in [
            ("cairn://p/cairn/prep/db", "patch"),
            ("cairn://p/cairn/prep/db/attempts/7", "patch"),
            ("cairn:@/prep/db/attempts/7", "delete"),
        ] {
            assert!(
                classify(
                    &page,
                    "write",
                    &json!({"changes": [{"target": target, "mode": mode}]})
                )
                .is_ok(),
                "{mode} {target}"
            );
        }
        for (target, mode) in [
            ("cairn://p/cairn/prep/db/schema", "create"),
            ("cairn://p/cairn/prep/messages", "append"),
            ("cairn://p/cairn/12", "append"),
        ] {
            assert!(
                classify(
                    &page,
                    "write",
                    &json!({"changes": [{"target": target, "mode": mode}]})
                )
                .is_err(),
                "{mode} {target}"
            );
        }
        for (tool, payload) in [
            ("read_batch", json!({"paths": ["cairn:@/issues"]})),
            (
                "read_batch",
                json!({"paths": ["cairn://p/cairn/other/db?sql=SELECT 1"]}),
            ),
            ("read_batch", json!({"paths": ["https://example.com"]})),
            ("read_batch", json!({"paths": ["cairn://p/cairn/12"]})),
            ("read_web", json!({})),
            ("check_run", json!({})),
        ] {
            classify(&page, tool, &payload).unwrap_err();
        }
    }

    #[derive(Default)]
    struct CountingStop(std::sync::atomic::AtomicUsize);

    impl BatchStop for CountingStop {
        fn stop(&self, _host: &dyn BatchStopHost) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// A delegated run's batches are held until they settle or the call ends;
    /// an ordinary run's are never held.
    #[tokio::test]
    async fn a_call_holds_its_batches_and_its_end_stops_what_is_in_flight() {
        let orch = crate::authorization::permission::testing::test_orchestrator().await;
        let runs = ServiceRuns::default();
        runs.insert("run-1", page_call());
        let settled = std::sync::Arc::new(CountingStop::default());
        let running = std::sync::Arc::new(CountingStop::default());
        assert!(runs.hold_batch("run-1", "settled", settled.clone()));
        assert!(runs.hold_batch("run-1", "running", running.clone()));
        // An ordinary (non-service) run holds nothing: its caller is told so.
        assert!(!runs.hold_batch("ordinary-run", "ignored", running.clone()));
        // One batch settled on its own, with a placement refusal.
        runs.release_batch(
            "run-1",
            "settled",
            Some(
                "This run could not execute: local: containment: PageCallFilesystemRead unmeasured"
                    .into(),
            ),
        );

        assert_eq!(runs.stop_batches(&orch, "run-1"), 1);
        assert_eq!(running.0.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(settled.0.load(std::sync::atomic::Ordering::SeqCst), 0);
        // The call has ended: a batch that reaches hold_batch now is refused.
        assert!(!runs.hold_batch("run-1", "late", running.clone()));
        assert_eq!(runs.stop_batches(&orch, "run-1"), 0, "stopped once");
        // The settled batch keeps its own refusal; the stopped one is logged
        // as stopped, never as "ran".
        assert_eq!(
            runs.take_batches("run-1"),
            vec![
                (
                    "settled".to_string(),
                    Some("This run could not execute: local: containment: PageCallFilesystemRead unmeasured".to_string())
                ),
                (
                    "running".to_string(),
                    Some("the call ended before it finished".to_string())
                ),
            ]
        );
        assert!(runs.take_batches("run-1").is_empty());
    }

    /// A page's call runs `command` and `code` items, and nothing that
    /// commits, picks a branch or a machine, invokes a tool, or holds a turn.
    #[test]
    fn a_page_call_runs_only_verdict_only_command_and_code_items() {
        let page = page_call();
        for admitted in [
            json!({"commands": [{"code": "print(1)", "interpreter": "python", "timeout": 20000}]}),
            json!({"commands": [{"code": "console.log(1)", "interpreter": "typescript", "description": "tests"}]}),
            json!({"commands": [{"command": "echo hi"}], "sequential": true, "stop_on_error": false}),
            json!({"commands": [{"command": "true", "timeout": null, "code": null}]}),
        ] {
            assert!(classify(&page, "run", &admitted).is_ok(), "{admitted}");
        }
        let refused = [
            json!({"commands": [{"command": "true"}], "commitMsg": "x"}),
            json!({"commands": [{"command": "true"}], "branch": "main"}),
            json!({"commands": [{"command": "true"}], "conflict_markers_reason": "x"}),
            json!({"commands": [{"target": "cairn://mcp/axon/look"}]}),
            json!({"commands": [{"target": "cairn://skills/testing/scripts/run-coverage"}]}),
            json!({"commands": [{"target": "cairn://workflows/release", "background": true}]}),
            json!({"commands": [{"code": "1", "interpreter": "python", "repl": "py"}]}),
            json!({"commands": [{"waitFor": {"duration": "1m"}}]}),
            json!({"commands": [{"command": "true", "background": true}]}),
            json!({"commands": [{"command": "true", "payload": {"args": []}}]}),
            json!({"commands": [{"description": "nothing to run"}]}),
            json!({"commands": [{"code": "disp(1)", "interpreter": "matlab"}]}),
            json!({"commands": [{"code": "1"}]}),
            json!({"commands": ["echo hi"]}),
        ];
        for payload in refused {
            classify(&page, "run", &payload).expect_err(&payload.to_string());
        }
    }

    #[test]
    fn an_agent_call_writes_its_own_threads_database_only() {
        let from_thread = run(ServiceRunRole::Delegated {
            caller_kind: CallerKind::Agent,
            acting_for: "cairn://p/cairn/prep".into(),
            scope: DelegatedScope::ProjectAgent {
                thread: Some(cairn_uri::ThreadHome::top("prep")),
            },
        });
        let write = |run: &ServiceRun, target: &str| {
            classify(
                run,
                "write",
                &json!({"changes": [{"target": target, "mode": "create"}]}),
            )
        };
        assert!(write(&from_thread, "cairn://p/cairn/prep/db/attempts").is_ok());
        assert!(write(&from_thread, "cairn://p/cairn/other/db/attempts").is_err());
        assert!(write(&delegated(), "cairn://p/cairn/prep/db/attempts").is_err());
    }

    #[test]
    fn standing_authority_reaches_only_its_home() {
        let standing = run(ServiceRunRole::Standing);
        assert!(classify(
            &standing,
            "read_batch",
            &json!({"paths": ["cairn://p/cairn/services/judge/log?limit=5", "cairn:~/status"]})
        )
        .is_ok());
        for outside in [
            "cairn://p/cairn/12",
            "cairn://p/cairn/services/judgement",
            "cairn://p/cairn/services/echo",
            "file:src/lib.rs",
            "https://example.com",
            // Home-relative, but attachments resolve to the project.
            "cairn:~/attachments",
        ] {
            classify(&standing, "read_batch", &json!({"paths": [outside]})).expect_err(outside);
        }
        for tool in ["write", "run", "read", "read_web", "watch"] {
            assert!(classify(&standing, tool, &json!({})).is_err(), "{tool}");
        }
    }

    #[test]
    fn delegated_reads_stay_inside_the_project_and_off_the_filesystem() {
        let call = delegated();
        assert!(classify(
            &call,
            "read_batch",
            &json!({"paths": ["cairn:@/issues", "cairn://p/cairn/12", "https://example.com"]})
        )
        .is_ok());
        for outside in [
            "cairn://p/other/1",
            "cairn://mcp/stripe",
            "cairn://db?sql=SELECT 1",
            "cairn://posts",
            "file:README.md",
            "file:/etc/hosts",
            "file:../x",
        ] {
            assert!(
                classify(&call, "read_batch", &json!({"paths": [outside]})).is_err(),
                "{outside}"
            );
        }
        // Other read doors are not a way around the per-target check.
        for tool in ["read", "read_web", "read_resource", "read_issue_resource"] {
            assert!(
                classify(&call, tool, &json!({"path": "cairn://p/other/1"})).is_err(),
                "{tool}"
            );
        }
    }

    #[test]
    fn delegated_writes_are_records_never_actors() {
        let call = delegated();
        for (target, mode) in [
            ("cairn://p/cairn/12", "append"),
            ("cairn:@/12/messages", "append"),
            ("cairn://p/cairn/prep/messages", "append"),
        ] {
            assert!(
                classify(
                    &call,
                    "write",
                    &json!({"changes": [{"target": target, "mode": mode}]})
                )
                .is_ok(),
                "{mode} {target}"
            );
        }
        for (target, mode) in [
            ("cairn:@/terminal/x", "create"),
            ("cairn://p/cairn/12/1/builder/terminal/x", "append"),
            ("cairn://p/cairn/12/1/builder/create-pr", "patch"),
            ("cairn://p/cairn/12/1/builder/tasks", "append"),
            ("cairn:@/issues", "append"),
            ("cairn://p/cairn/12", "patch"),
            ("cairn://p/cairn/12", "delete"),
            ("cairn://p/cairn/prep/db/schema", "create"),
            ("cairn://p/cairn/prep/db/attempts", "create"),
            ("cairn://p/cairn/prep/db/attempts/7", "patch"),
            ("cairn://p/cairn/prep/pages/ide", "create"),
        ] {
            assert!(
                classify(
                    &call,
                    "write",
                    &json!({"changes": [{"target": target, "mode": mode}]})
                )
                .is_err(),
                "{mode} {target}"
            );
        }
    }

    #[test]
    fn a_call_never_commits_or_chains() {
        let call = delegated();
        for target in [
            "file:src/lib.rs",
            "cairn:~/tasks",
            "cairn:@/services/echo",
            "cairn://p/cairn/services/judge",
            "cairn://p/other/1",
            "cairn://posts",
        ] {
            assert!(
                classify(&call, "write", &json!({"changes": [{"target": target}]})).is_err(),
                "{target}"
            );
        }
        assert!(classify(
            &call,
            "run",
            &json!({"commands": [{"command": "true"}], "commit_msg": "x"})
        )
        .is_err());
        for key in ["target", "repl", "waitFor"] {
            let mut item = json!({"code": "1"});
            item[key] = json!("x");
            assert!(
                classify(&call, "run", &json!({"commands": [item]})).is_err(),
                "{key}"
            );
        }
        assert!(classify(
            &call,
            "run",
            &json!({"commands": [{"code": "print(1)", "interpreter": "python"}]})
        )
        .is_ok());
        assert!(classify(&call, "check_run", &json!({})).is_err());
    }
}
