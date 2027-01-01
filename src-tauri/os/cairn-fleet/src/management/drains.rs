use super::*;
use crate::handle::*;
use cairn_db::storage::RowExt;

#[derive(Debug, Clone)]
pub struct ProvenOperator {
    pub(super) principal: cairn_common::identity::PrincipalRef,
    pub(super) appearance: cairn_common::identity::AppearanceSnapshot,
    pub(super) provenance: String,
}

impl ProvenOperator {
    pub fn from_appearance(
        appearance: cairn_common::identity::AppearanceSnapshot,
    ) -> Result<Self, String> {
        use cairn_common::identity::{AppearanceTransport, VerificationMethod, VerificationStatus};
        appearance.validate().map_err(|error| error.to_string())?;
        let evidence = appearance.evidence();
        let verification = &evidence.verification;
        let proven = verification.status() == VerificationStatus::Verified
            && match evidence.transport {
                AppearanceTransport::AuthenticatedOperator => {
                    verification.method() == VerificationMethod::JwtOperator
                }
                AppearanceTransport::AuthenticatedDesktop => {
                    verification.method() == VerificationMethod::DesktopCredential
                        && verification.credential_ref().map(|value| value.as_str())
                            == Some("desktop_operator_credential")
                }
                _ => false,
            };
        if !proven {
            return Err("drain management requires a credential-proven operator; an ordinary runner session is not operator authority".into());
        }
        Ok(Self {
            principal: appearance.principal().clone(),
            provenance: serde_json::to_string(&appearance).map_err(|error| error.to_string())?,
            appearance,
        })
    }

    pub fn label(&self) -> String {
        use cairn_common::identity::PrincipalRef;
        match &self.principal {
            PrincipalRef::Human {
                issuer, subject, ..
            } => format!("{subject} ({issuer})"),
            PrincipalRef::Machine { device_id } => format!("the desktop operator ({device_id})"),
            PrincipalRef::Agent { node, .. } => node.clone(),
            PrincipalRef::External { provider, id, .. } => format!("{id} ({provider})"),
        }
    }
}

pub struct RemovalActor {
    pub(super) principal: cairn_common::identity::PrincipalRef,
    pub(super) provenance: String,
    pub(super) operator: bool,
}
impl From<&ProvenOperator> for RemovalActor {
    fn from(actor: &ProvenOperator) -> Self {
        Self {
            principal: actor.principal.clone(),
            provenance: actor.provenance.clone(),
            operator: true,
        }
    }
}
impl From<&ThreadDrainActor> for RemovalActor {
    fn from(actor: &ThreadDrainActor) -> Self {
        Self {
            principal: actor.principal.clone(),
            provenance: "authenticated thread run; no operator clear authority".into(),
            operator: false,
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
impl ProvenOperator {
    pub fn principal_for_test(&self) -> &cairn_common::identity::PrincipalRef {
        &self.principal
    }

    pub fn provenance_for_test(&self) -> &str {
        &self.provenance
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
impl RemovalActor {
    pub fn without_clear_authority_for_test(
        principal: cairn_common::identity::PrincipalRef,
        provenance: &str,
    ) -> Self {
        Self {
            principal,
            provenance: provenance.into(),
            operator: false,
        }
    }
}

pub struct ThreadDrainActor {
    pub thread_id: String,
    pub(super) principal: cairn_common::identity::PrincipalRef,
}

pub async fn thread_drain_actor(
    orch: &dyn ManagementHost,
    request: &cairn_common::protocol::CallbackRequest,
) -> Result<ThreadDrainActor, String> {
    if !matches!(
        request.origin,
        None | Some(cairn_common::protocol::DispatchOrigin::RunCredential)
    ) || request.run_id.as_deref().is_none_or(str::is_empty)
        || request
            .run_id
            .as_deref()
            .is_some_and(|run| orch.is_service_run(run))
    {
        return Err("drain writes require an authenticated thread run; page, service and runless calls cannot own a drain".into());
    }
    let (context, db) =
        cairn_core_base::run_context::lookup_run_routed(orch.databases(), request).await?;
    let agent =
        cairn_core_base::run_context::authenticated_agent(orch.databases(), request).await?;
    let thread_id = owning_drain_thread(&db, &context.job_id).await?;
    let (principal, _) = agent.appearance(drain_timestamp_ms(orch.services().clock.now())?)?;
    Ok(ThreadDrainActor {
        thread_id,
        principal,
    })
}

#[doc(hidden)]
pub async fn owning_drain_thread(
    db: &cairn_db::storage::LocalDb,
    job_id: &str,
) -> Result<String, String> {
    let mut seen = std::collections::BTreeSet::new();
    let mut cursor = Some(job_id.to_owned());
    let mut nearest_issue = None;
    while let Some(id) = cursor {
        if !seen.insert(id.clone()) {
            return Err("cyclic job ancestry cannot establish a drain owner".into());
        }
        let row = db
            .query_opt(
                "SELECT thread_id,parent_job_id,issue_id,agent_config_id FROM jobs WHERE id=?1",
                (id,),
                |row| {
                    Ok((
                        row.opt_text(0)?,
                        row.opt_text(1)?,
                        row.opt_text(2)?,
                        row.opt_text(3)?,
                    ))
                },
            )
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| {
                "job ancestry is missing; no drain owner can be established".to_string()
            })?;
        if matches!(row.3.as_deref(), Some("service" | "action")) {
            return Err("a service or its delegated jobs cannot own a thread drain".into());
        }
        if let Some(thread) = row.0 {
            return Ok(thread);
        }
        if nearest_issue.is_none() {
            nearest_issue = row.2;
        }
        cursor = row.1;
    }
    let mut seen_issues = std::collections::BTreeSet::new();
    let mut issue = nearest_issue;
    while let Some(id) = issue {
        if !seen_issues.insert(id.clone()) {
            return Err("cyclic issue ancestry cannot establish a drain owner".into());
        }
        let (thread, parent) = db
            .query_opt(
                "SELECT parent_thread_id,parent_issue_id FROM issues WHERE id=?1",
                (id,),
                |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
            )
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| {
                "issue ancestry is missing; no drain owner can be established".to_string()
            })?;
        if let Some(thread) = thread {
            return Ok(thread);
        }
        issue = parent;
    }
    Err("this authenticated run has no owning thread; no drain changed".into())
}

#[doc(hidden)]
pub fn drain_timestamp_ms(seconds: i64) -> Result<i64, String> {
    seconds
        .checked_mul(1_000)
        .filter(|value| *value >= 0)
        .ok_or_else(|| "drain timestamp is outside the supported Unix millisecond range".into())
}

#[doc(hidden)]
pub fn drain_reason(reason: Option<&str>) -> Result<&str, String> {
    match reason {
        None => Ok("no reason supplied"),
        Some(reason) if reason.trim().is_empty() => {
            Err("a supplied drain reason must not be empty".into())
        }
        Some(reason) => Ok(reason),
    }
}

pub async fn set_thread_drain(
    orch: &dyn ManagementHost,
    reference: &str,
    enabled: bool,
    reason: Option<&str>,
    refs: &[String],
    request: &cairn_common::protocol::CallbackRequest,
) -> Result<DrainOutcome, String> {
    cairn_config::drain::validate_drain_refs(refs)?;
    let actor = thread_drain_actor(orch, request).await?;
    let executor_id = resolve_executor_reference(orch, reference)?;
    let reason = drain_reason(reason)?;
    let (before, remaining) = mutate_fleet(orch, |config| {
        let before = config.drains.records(&executor_id);
        if enabled {
            config.drains.impose_thread(
                &executor_id,
                &actor.thread_id,
                &actor.principal,
                reason,
                refs,
                drain_timestamp_ms(orch.services().clock.now())?,
            )?;
        } else {
            config.drains.clear_thread(&executor_id, &actor.thread_id)?;
        }
        Ok((before, config.drains.records(&executor_id)))
    })?;
    Ok(drain_outcome(orch, &executor_id, before, remaining))
}

pub async fn set_operator_drain(
    orch: &dyn ManagementHost,
    reference: &str,
    enabled: bool,
    reason: Option<&str>,
    expected_generation: Option<u64>,
    actor: &ProvenOperator,
) -> Result<DrainOutcome, String> {
    use cairn_config::drain::DrainOwner;
    if enabled && expected_generation.is_some() {
        return Err("expectedGeneration applies only to lifting".into());
    }
    let executor_id = resolve_executor_reference(orch, reference)?;
    let reason = drain_reason(reason)?;
    let (before, remaining) = mutate_fleet(orch, |config| {
        let before = config.drains.records(&executor_id);
        if enabled {
            config.drains.impose_operator(
                &executor_id,
                &actor.principal,
                reason,
                &[],
                drain_timestamp_ms(orch.services().clock.now())?,
            )?;
        } else {
            if before
                .iter()
                .any(|record| record.owner == DrainOwner::Operator)
            {
                let generation = expected_generation.ok_or(
                    "lifting the operator drain needs expectedGeneration, the generation you are lifting",
                )?;
                config
                    .drains
                    .clear_own_operator(&executor_id, &actor.principal, generation)?;
            }
            config.drains.clear_legacy_operator(&executor_id)?;
        }
        Ok((before, config.drains.records(&executor_id)))
    })?;
    let lifted = before
        .iter()
        .find(|record| record.owner == DrainOwner::Operator)
        .filter(|_| {
            !remaining
                .iter()
                .any(|record| record.owner == DrainOwner::Operator)
        })
        .map(|record| record.generation);
    if let Some(generation) = lifted {
        settle_moot_lift_requests(orch, &executor_id, generation, actor).await;
    }
    Ok(drain_outcome(orch, &executor_id, before, remaining))
}

#[doc(hidden)]
pub async fn settle_moot_lift_requests(
    orch: &dyn ManagementHost,
    executor_id: &str,
    generation: u64,
    actor: &ProvenOperator,
) {
    use cairn_common::requests::{RequestFilter, RequestKind, RequestState};
    let filter = RequestFilter {
        status: Some(RequestState::Open),
        kind: Some(RequestKind::LiftDrain),
        ..Default::default()
    };
    let open = match cairn_db::storage::requests::list_requests(
        &orch.databases().local,
        cairn_core_base::labels::crud::DEFAULT_WORKSPACE_ID,
        &filter,
        None,
    )
    .await
    {
        Ok(open) => open,
        Err(error) => {
            log::warn!(
                "listing lift_drain requests after a direct lift of {executor_id} failed: {error}"
            );
            return;
        }
    };
    let reason = format!(
        "The operator lifted this drain directly (generation {generation}); no lift is needed"
    );
    for (request, facts_version) in open.iter().filter_map(|request| {
        let facts = request.facts.as_ref()?;
        let drain = facts.document.get("drain")?;
        (request.target_identity == executor_id
            && drain.get("executor_id").and_then(|v| v.as_str()) == Some(executor_id)
            && drain.get("generation").and_then(|v| v.as_u64()) == Some(generation))
        .then_some((request, facts.version))
    }) {
        if let Err(error) = orch
            .decline_request_at_facts(
                &request.id,
                request.revision,
                facts_version,
                &reason,
                &actor.principal,
                &actor.appearance,
            )
            .await
        {
            log::warn!(
                "declining moot lift_drain request {} for {executor_id} failed: {error}",
                request.id
            );
        }
    }
}

pub fn clear_operator_legacy_drain(
    orch: &dyn ManagementHost,
    reference: &str,
    _actor: &ProvenOperator,
) -> Result<DrainOutcome, String> {
    let executor_id = resolve_executor_reference(orch, reference)?;
    let (before, remaining) = mutate_fleet(orch, |config| {
        let before = config.drains.records(&executor_id);
        config.drains.clear_legacy_operator(&executor_id)?;
        Ok((before, config.drains.records(&executor_id)))
    })?;
    Ok(drain_outcome(orch, &executor_id, before, remaining))
}

pub fn impose_runtime_drain(
    orch: &dyn ManagementHost,
    reference: &str,
    context: cairn_config::drain::RuntimeDrainContext,
    reason: Option<&str>,
) -> Result<cairn_config::drain::RuntimeDrainToken, String> {
    let executor_id = resolve_executor_reference(orch, reference)?;
    let reason = drain_reason(reason)?;
    let principal = cairn_common::identity::PrincipalRef::Machine {
        device_id: orch.runner_device_id().to_string(),
    };
    mutate_fleet(orch, |config| {
        config.drains.impose_runtime(
            &executor_id,
            context,
            &principal,
            reason,
            &[],
            drain_timestamp_ms(orch.services().clock.now())?,
        )
    })
}

pub fn release_runtime_drain(
    orch: &dyn ManagementHost,
    token: &cairn_config::drain::RuntimeDrainToken,
) -> Result<bool, String> {
    mutate_fleet(orch, |config| config.drains.release_runtime(token))
}

pub(super) fn drain_outcome(
    orch: &dyn ManagementHost,
    executor_id: &str,
    before: Vec<cairn_config::drain::DrainRecord>,
    remaining: Vec<cairn_config::drain::DrainRecord>,
) -> DrainOutcome {
    let blockers = orch.fleet().drain_blockers(executor_id);
    let enabled = !blockers.is_empty();
    let changed_records = before
        .iter()
        .filter(|record| !remaining.contains(record))
        .chain(remaining.iter().filter(|record| !before.contains(record)))
        .cloned()
        .collect();
    DrainOutcome {
        name: public_name(orch, executor_id),
        enabled,
        effective_effect: crate::admission_policy::effective_effect(&blockers),
        changed_records,
        remaining_records: remaining,
        application: crate::handle::DrainApplication::Published,
        residents: enabled
            .then(|| orch.fleet().drain_residents(executor_id))
            .flatten(),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DrainOutcome {
    pub name: String,
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_effect: Option<cairn_common::executor_protocol::ExecutorDrainAdmissionEffect>,
    pub changed_records: Vec<cairn_config::drain::DrainRecord>,
    pub remaining_records: Vec<cairn_config::drain::DrainRecord>,
    #[serde(flatten)]
    pub application: crate::handle::DrainApplication,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub residents: Option<crate::residency_store::DrainResidents>,
}

impl DrainOutcome {
    pub fn summary(&self) -> String {
        use cairn_common::executor_protocol::ExecutorDrainAdmissionEffect;
        let environments_only =
            self.effective_effect == Some(ExecutorDrainAdmissionEffect::RefuseNewEnvironments);
        let held = if !self.enabled {
            format!(
                "{} is no longer draining; new work is admitted again",
                self.name
            )
        } else if environments_only {
            format!(
                "{} still refuses new environments: only a runtime hold stands, such as a self-update, so work that needs a new environment there is refused while the next batch of a job whose environment is already there is admitted, and live resident work is left alone. It lifts when its runtime owner releases it",
                self.name
            )
        } else {
            format!(
                "{} is draining: new work is refused, including the next batch of a job whose environment is already there, and live resident work is left alone. It stays drained across reconnects and runner restarts until it is cleared",
                self.name
            )
        };
        let mut text = match &self.application {
            crate::handle::DrainApplication::Published => format!(
                "{held}. Committed state published; machine acknowledgment was not awaited."
            ),
            crate::handle::DrainApplication::Applied => format!("{held}."),
            crate::handle::DrainApplication::HeldWithoutMachine { reason } => format!(
                "{held}. The machine was not told because {reason}; the runner is holding this itself and will tell it when it attaches."
            ),
        };
        if let Some(residents) = self
            .residents
            .as_ref()
            .filter(|_| self.enabled && !environments_only)
        {
            text.push(' ');
            text.push_str(&residents.account());
        }
        text
    }
}
