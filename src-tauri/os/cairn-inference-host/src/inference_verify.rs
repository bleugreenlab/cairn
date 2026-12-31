mod claims;
mod ledger;
mod live;
mod measurement;

use cairn_core::internal::orchestrator::inference_records;
use cairn_core::internal::orchestrator::inference_records::{
    load_states, load_verification, load_verifications, Gate, VerificationRow,
};
use std::future::Future;
use std::pin::Pin;

use cairn_common::executor_protocol::DeploymentApiKey;
use cairn_db::turso::params;
use cairn_inference::control::{FailureCause, Phase, STOP_REPORT_BOUND_SECS};
use cairn_inference::verify::{self, ChatSample, DecideSample, EmbedSample, Stage};
use cairn_inference::{
    AcceleratorFamily, Address, Deployment, DeploymentId, InferenceProfile, InferenceProfileId,
    Inventory, MachineName, Network, ProfileOrigin, RecordSource, Server,
};

use cairn_core::internal::fleet::models::store::load_pins;
use cairn_core::internal::orchestrator::inference::{
    load_inventory, write_inventory, Authoring, Removals,
};
use cairn_core_base::storage::LocalDb;
use cairn_fleet::pools::{Pool, PoolKey};

pub use claims::begin;
use ledger::{end_as, finish, record, set_digest, set_stage, still_running, Measured};
pub use live::{answered, decide_questions, Live};
pub use measurement::served_context;
use measurement::{clamp_profile, measure};

pub type Pending<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub trait Act: Send + Sync {
    fn pin(&self, deployment: String, holder: String) -> Pending<'_, Result<String, String>>;
    fn unload(&self, deployment: String, holder: String) -> Pending<'_, Result<String, String>>;
    fn request(
        &self,
        deployment: String,
        model: String,
        pool: String,
        requester: String,
    ) -> Pending<'_, Result<String, String>>;
    fn unpin(&self, deployment: String, holder: String) -> Pending<'_, Result<String, String>>;
    fn get(&self, url: String, key: Option<DeploymentApiKey>) -> Pending<'_, Option<String>>;
    fn chat(
        &self,
        api_base: String,
        model: String,
        key: Option<DeploymentApiKey>,
    ) -> Pending<'_, Result<ChatSample, Failure>>;
    fn embed(
        &self,
        api_base: String,
        model: String,
        key: Option<DeploymentApiKey>,
    ) -> Pending<'_, Result<EmbedSample, Failure>>;
    fn decide(
        &self,
        api_base: String,
        model: String,
        key: Option<DeploymentApiKey>,
    ) -> Pending<'_, Result<DecideSample, Failure>>;
    fn sleep(&self, ms: u64) -> Pending<'_, ()>;
    fn now_ms(&self) -> i64;
    fn network(&self) -> Network;
    fn declare_capabilities(&self, _profile: &mut InferenceProfile) {}
    fn settled(&self, verification: String) -> Pending<'_, ()>;
    fn runs_changed(&self) -> Pending<'_, ()>;
    fn replay_settlements(&self) -> Pending<'_, ()>;
}

const KEPT: i64 = 20;
const POLL_MS: u64 = 5_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    pub reason: String,
    pub cause: FailureCause,
}

impl Failure {
    pub fn profile(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
            cause: FailureCause::Profile,
        }
    }

    pub fn infrastructure(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
            cause: FailureCause::Infrastructure,
        }
    }
}

#[doc(hidden)]
pub fn holder(id: &str) -> String {
    format!("verify:{id}")
}

fn deployment_id(profile: &InferenceProfileId, pool: &PoolKey) -> DeploymentId {
    DeploymentId::new(format!("verify-{profile}-{pool}"))
}

pub(crate) fn ordinary_deployment_id(profile: &InferenceProfileId, pool: &PoolKey) -> DeploymentId {
    DeploymentId::new(format!("{profile}-{pool}"))
}

#[doc(hidden)]
pub fn deployment_on(
    inventory: &Inventory,
    profile: &InferenceProfile,
    id: DeploymentId,
    pool: &Pool,
) -> Result<Deployment, String> {
    let k = profile.requirements.machines as usize;
    if pool.members.len() < k {
        return Err(format!(
            "profile {} runs on {k} machines and pool {} has {}",
            profile.id,
            pool.key,
            pool.members.len()
        ));
    }
    let machines: Vec<MachineName> = pool.machines().take(k).map(MachineName::from).collect();
    let api_port = inventory
        .port_for(&id, default_port(profile), &machines)
        .map_err(|problem| problem.to_string())?;
    Ok(Deployment {
        id,
        source: RecordSource::Cairn,
        profile: profile.id.clone(),
        head: machines[0].clone(),
        machines,
        api_port,
        api_path: "/v1".into(),
        health_path: profile
            .engine
            .server()
            .map_or(Server::Vllm.health_path(), Server::health_path)
            .into(),
        standby: false,
    })
}

pub(crate) fn identity_conflict(inventory: &Inventory, wanted: &Deployment) -> Option<String> {
    let existing = inventory.deployments.get(&wanted.id)?;
    (existing != wanted).then(|| {
        format!(
            "deployment {} is already recorded as profile {} on {} (head {}, port {}), which is not what this run would write; it is left as it is rather than overwritten",
            existing.id,
            existing.profile,
            existing
                .machines
                .iter()
                .map(|m| m.to_string())
                .collect::<Vec<_>>()
                .join("+"),
            existing.head,
            existing.api_port
        )
    })
}

#[derive(Debug, Clone)]
pub struct Planned {
    pub id: String,
    pub started_at: i64,
    pub profile: InferenceProfileId,
    pub pool: PoolKey,
    pub deployment: DeploymentId,
    pub head: Address,
    pub then_keep: Option<String>,
    pub run: Option<i64>,
    pub created_deployment: bool,
    pub replayed: bool,
}

fn default_port(profile: &InferenceProfile) -> u16 {
    profile
        .engine
        .server()
        .map_or(Server::Vllm.default_port(), Server::default_port)
}

async fn remove_deployment(db: &LocalDb, id: &DeploymentId) {
    let removal = Authoring::Patch {
        upsert: None,
        remove: Removals {
            deployments: vec![id.clone()],
            ..Removals::default()
        },
    };
    if let Err(error) = write_inventory(db, &removal).await {
        log::warn!("inference: deployment {id} its failed verification wrote stays: {error}");
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Passed,
    Failed(String),
    Cancelled(String),
    Clamped { reason: String, context: u64 },
}

#[doc(hidden)]
pub async fn phase(db: &LocalDb, deployment: &DeploymentId) -> Result<Option<Phase>, String> {
    Ok(load_states(db)
        .await?
        .get(deployment)
        .map(|row| row.phase.clone()))
}

async fn wait_for(
    db: &LocalDb,
    act: &dyn Act,
    deployment: &DeploymentId,
    bound_secs: u64,
    while_running: Option<&str>,
    done: impl Fn(&Phase) -> bool,
) -> Result<Option<Phase>, String> {
    let deadline = act.now_ms() + bound_secs as i64 * 1_000;
    loop {
        let current = phase(db, deployment).await?;
        if current.as_ref().is_some_and(&done) {
            return Ok(current);
        }
        if act.now_ms() >= deadline {
            return Ok(current);
        }
        if let Some(id) = while_running {
            if !still_running(db, id).await? {
                return Ok(current);
            }
        }
        act.sleep(POLL_MS).await;
    }
}

async fn release(db: &LocalDb, act: &dyn Act, plan: &Planned) -> Vec<String> {
    let mut problems = Vec::new();
    if let Err(why) = act
        .unload(plan.deployment.to_string(), holder(&plan.id))
        .await
    {
        problems.push(why);
    }
    let _ = wait_for(
        db,
        act,
        &plan.deployment,
        STOP_REPORT_BOUND_SECS,
        None,
        |p| !p.reserves(),
    )
    .await;
    problems
}

async fn keep(db: &LocalDb, act: &dyn Act, plan: &Planned, requester: &str) -> Vec<String> {
    hand_over(
        db,
        act,
        &plan.id,
        &plan.profile,
        &plan.deployment,
        &plan.pool,
        requester,
    )
    .await
}

async fn hand_over(
    db: &LocalDb,
    act: &dyn Act,
    id: &str,
    profile: &InferenceProfileId,
    deployment: &DeploymentId,
    pool: &PoolKey,
    requester: &str,
) -> Vec<String> {
    let model = load_inventory(db).await.and_then(|inventory| {
        inventory
            .profiles
            .get(profile)
            .map(|profile| profile.model.name.clone())
            .ok_or_else(|| "the profile is gone".to_string())
    });
    let requested = match model {
        Ok(model) => {
            act.request(
                deployment.to_string(),
                model,
                pool.to_string(),
                requester.to_string(),
            )
            .await
        }
        Err(why) => Err(why),
    };
    if let Err(why) = requested {
        let mut problems = vec![format!(
            "it could not be kept loaded for {requester}: {why}"
        )];
        if let Err(why) = act.unload(deployment.to_string(), holder(id)).await {
            problems.push(why);
        }
        let _ = wait_for(db, act, deployment, STOP_REPORT_BOUND_SECS, None, |p| {
            !p.reserves()
        })
        .await;
        return problems;
    }
    match act.unpin(deployment.to_string(), holder(id)).await {
        Ok(_) => Vec::new(),
        Err(why) => vec![why],
    }
}

async fn trial_admits(db: &LocalDb, plan: &Planned) -> Result<bool, String> {
    let inventory = load_inventory(db).await?;
    let (Some(profile), Some(deployment)) = (
        inventory.profiles.get(&plan.profile),
        inventory.deployments.get(&plan.deployment),
    ) else {
        return Ok(false);
    };
    Ok(Gate::load(db)
        .await?
        .trial_of(profile, deployment)
        .is_some_and(|pass| pass.id == plan.id))
}

async fn promoted_by(db: &LocalDb, plan: &Planned) -> Result<bool, String> {
    Ok(inference_records::load_owned(db)
        .await?
        .get(plan.profile.as_str())
        .is_none_or(|owned| owned.promoted.as_deref() == Some(plan.id.as_str())))
}

async fn add_afterwards(
    db: &LocalDb,
    id: &str,
    reason: Option<String>,
    problems: &[String],
) -> Result<(), String> {
    if problems.is_empty() {
        return Ok(());
    }
    let said = match reason {
        Some(reason) => format!("{reason}; afterwards: {}", problems.join("; ")),
        None => format!("passed; afterwards: {}", problems.join("; ")),
    };
    db.execute(
        "UPDATE inference_verifications SET reason = ?2 WHERE id = ?1",
        params![id, said],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("write inference_verifications: {error}"))
}

pub async fn run(db: &LocalDb, act: &dyn Act, plan: &Planned) -> Result<Outcome, String> {
    let generated = inference_records::load_owned(db)
        .await?
        .contains_key(plan.profile.as_str())
        || crate::inference_reverify::approved_candidate(db, plan.profile.as_str()).await?;
    let Some(claimed) = load_verification(db, &plan.id).await? else {
        return Err(format!("verification {} is gone", plan.id));
    };
    if claimed.outcome != "running" {
        return Ok(cancelled(db, act, plan).await);
    }
    let trial = claimed.generation_id.is_some();
    set_stage(db, &plan.id, Stage::Start).await?;
    if let Err(why) = act.pin(plan.deployment.to_string(), holder(&plan.id)).await {
        let failure = Failure::infrastructure(why.clone());
        if !finish(db, &plan.id, Some(failure), act.now_ms()).await? {
            return Ok(cancelled(db, act, plan).await);
        }
        if plan.run.is_some() && plan.created_deployment {
            remove_deployment(db, &plan.deployment).await;
        }
        act.settled(plan.id.clone()).await;
        act.runs_changed().await;
        return Ok(Outcome::Failed(why));
    }
    let mut measured = measure(db, act, plan).await;
    if !still_running(db, &plan.id).await? {
        return Ok(cancelled(db, act, plan).await);
    }
    if generated {
        if let Ok(m) = &measured {
            if let Some(kv) = m.kv.filter(|kv| m.context.is_some_and(|c| c > *kv)) {
                record(db, &plan.id, m).await?;
                measured = Err(Failure::profile(format!(
                    "it served, but its context of {} tokens is larger than the {kv}-token KV cache it measured; a generated draft is not revised by its verification, so it needs a revision whose context fits",
                    m.context.unwrap_or_default()
                )));
            }
        }
    }
    let keeping = match (&measured, &plan.then_keep) {
        (Ok(_), Some(requester)) => Some(requester.clone()),
        _ => None,
    };
    let problems = match keeping {
        Some(_) => Vec::new(),
        None => release(db, act, plan).await,
    };
    let (outcome, failure) = match measured {
        Ok(m) => {
            record(db, &plan.id, &m).await?;
            let clamp = m.kv.filter(|kv| m.context.is_some_and(|c| c > *kv));
            if let Some(kv) = clamp {
                if let Some(revised) = clamp_profile(db, &plan.profile, kv).await? {
                    set_digest(db, &plan.id, &revised).await?;
                }
            }
            (Outcome::Passed, None)
        }
        Err(failure) => match verify::kv_limit_from_failure(&failure.reason) {
            Some(kv) if !generated && clamp_profile(db, &plan.profile, kv).await?.is_some() => (
                Outcome::Clamped {
                    reason: failure.reason.clone(),
                    context: kv / 1024 * 1024,
                },
                Some(Failure::profile(failure.reason)),
            ),
            _ => (Outcome::Failed(failure.reason.clone()), Some(failure)),
        },
    };
    let reason = match (&failure, problems.is_empty()) {
        (failure, true) => failure.as_ref().map(|failure| failure.reason.clone()),
        (Some(failure), false) => Some(format!(
            "{}; afterwards: {}",
            failure.reason,
            problems.join("; ")
        )),
        (None, false) => Some(format!("passed; afterwards: {}", problems.join("; "))),
    };
    let stored = match failure {
        Some(failure) => {
            let failure = Failure {
                reason: reason.clone().unwrap_or_default(),
                cause: failure.cause,
            };
            finish(db, &plan.id, Some(failure), act.now_ms()).await?
        }
        None => {
            let stored = finish(db, &plan.id, None, act.now_ms()).await?;
            if stored && reason.is_some() {
                add_afterwards(db, &plan.id, None, &problems).await?;
            }
            stored
        }
    };
    if !stored {
        return Ok(cancelled(db, act, plan).await);
    }
    act.settled(plan.id.clone()).await;
    match keeping {
        Some(requester) if outcome == Outcome::Passed => {
            let (admitted, why) = if trial {
                (
                    trial_admits(db, plan).await?,
                    "its generation no longer awaits confirmation of this pass",
                )
            } else {
                (
                    promoted_by(db, plan).await?,
                    "its pass did not promote the generated profile",
                )
            };
            let handed = if admitted {
                keep(db, act, plan, &requester).await
            } else {
                let mut problems = vec![format!(
                    "it was not kept loaded for {requester}: {why} {}",
                    plan.profile
                )];
                problems.extend(release(db, act, plan).await);
                problems
            };
            add_afterwards(db, &plan.id, reason, &handed).await?;
        }
        _ => {}
    }
    if outcome != Outcome::Passed && plan.run.is_some() && plan.created_deployment {
        remove_deployment(db, &plan.deployment).await;
    }
    act.runs_changed().await;
    Ok(outcome)
}

async fn cancelled(db: &LocalDb, act: &dyn Act, plan: &Planned) -> Outcome {
    let _ = release(db, act, plan).await;
    if plan.run.is_some() && plan.created_deployment {
        remove_deployment(db, &plan.deployment).await;
    }
    act.settled(plan.id.clone()).await;
    act.runs_changed().await;
    let reason = load_verification(db, &plan.id)
        .await
        .ok()
        .flatten()
        .and_then(|row| row.reason)
        .unwrap_or_else(|| CANCELLED.to_string());
    Outcome::Cancelled(reason)
}

pub async fn cancel(db: &LocalDb, act: &dyn Act, id: &str, reason: &str) -> Result<String, String> {
    let row = load_verification(db, id).await?.ok_or_else(|| {
        format!("there is no verification {id}; cairn://inference/verifications lists them")
    })?;
    if !end_as(
        db,
        id,
        CANCELLED,
        Some(reason.to_string()),
        Some(FailureCause::Infrastructure),
        act.now_ms(),
    )
    .await?
    {
        let ended = load_verification(db, id)
            .await?
            .map_or(row.outcome, |row| row.outcome);
        return Err(format!(
            "verification {id} already ended {ended}; there is nothing to cancel"
        ));
    }
    let mut problems = Vec::new();
    if let Err(why) = act.unload(row.deployment.clone(), holder(id)).await {
        if phase(db, &DeploymentId::from(row.deployment.as_str()))
            .await?
            .is_some_and(|phase| phase.reserves())
        {
            problems.push(why);
        }
    }
    add_afterwards(db, id, Some(reason.to_string()), &problems).await?;
    act.runs_changed().await;
    let mut said = format!(
        "Cancelled verification {id} of profile {} on pool {}: {reason}. Its deployment {} is unloaded (its pin revoked and its stop sent, which ends a weight download in progress), so pool {} is free for another verification.",
        row.profile, row.pool, row.deployment, row.pool
    );
    if !problems.is_empty() {
        said.push_str(&format!(" Unloading it said: {}", problems.join("; ")));
    }
    Ok(said)
}

pub const CANCELLED: &str = "cancelled";

pub async fn may_cancel(db: &LocalDb, row: &VerificationRow, actor: &str) -> Result<bool, String> {
    if actor == crate::inference_overview::OPERATOR || actor == row.requested_by {
        return Ok(true);
    }
    if let Some(generation) = row.generation_id.as_deref() {
        if cairn_core::internal::orchestrator::inference_records::get_generation(db, generation)
            .await?
            .is_some_and(|generation| generation.node_uri == actor)
        {
            return Ok(true);
        }
    }
    let Some(run) = crate::inference_run::run_of_verification(db, row).await? else {
        return Ok(false);
    };
    Ok(crate::inference_run::get_run(db, run)
        .await?
        .is_some_and(|run| run.requested_by == actor))
}

pub async fn cancel_if_running(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    id: &str,
    reason: &str,
) -> Result<Option<String>, String> {
    if !still_running(&orch.db.local, id).await? {
        return Ok(None);
    }
    let live = Live::new(orch.clone())?;
    match cancel(&orch.db.local, &live, id, reason).await {
        Ok(said) => Ok(Some(said)),
        Err(_) if !still_running(&orch.db.local, id).await? => Ok(None),
        Err(why) => Err(why),
    }
}

pub async fn recover(db: &LocalDb, act: &dyn Act) -> Result<Vec<String>, String> {
    let rows = load_verifications(db).await?;
    let running: Vec<&VerificationRow> =
        rows.iter().filter(|row| row.outcome == "running").collect();
    let mut recovered = Vec::new();
    for row in &running {
        if !finish(
            db,
            &row.id,
            Some(Failure::infrastructure("orch restarted")),
            act.now_ms(),
        )
        .await?
        {
            continue;
        }
        let _ = act.unload(row.deployment.clone(), holder(&row.id)).await;
        if row.run_id.is_some() && row.created_deployment {
            remove_deployment(db, &DeploymentId::from(row.deployment.as_str())).await;
        }
        act.settled(row.id.clone()).await;
        recovered.push(row.id.clone());
    }
    let pins = load_pins(db).await?;
    for stored in pins.values() {
        let Some(id) = stored.pin.holder.strip_prefix("verify:") else {
            continue;
        };
        if rows
            .iter()
            .any(|row| row.id == id && row.outcome == "passed")
        {
            act.settled(id.to_string()).await;
        }
    }
    let owned = inference_records::load_owned(db).await?;
    for (deployment, stored) in pins {
        let Some(id) = stored.pin.holder.strip_prefix("verify:") else {
            continue;
        };
        let awaiting = rows.iter().find(|row| {
            row.id == id
                && row.outcome == "passed"
                && row.deployment == deployment.as_str()
                && row.run_id.is_some()
                && owned
                    .get(&row.profile)
                    .is_none_or(|owned| owned.promoted.as_deref() == Some(row.id.as_str()))
        });
        match awaiting {
            Some(row) => {
                let requester = crate::inference_run::requester(row.run_id.unwrap_or_default());
                let problems = hand_over(
                    db,
                    act,
                    &row.id,
                    &InferenceProfileId::from(row.profile.as_str()),
                    &deployment,
                    &PoolKey::from(row.pool.as_str()),
                    &requester,
                )
                .await;
                add_afterwards(db, &row.id, row.reason.clone(), &problems).await?;
            }
            None => {
                let _ = act.unload(deployment.to_string(), stored.pin.holder).await;
            }
        }
    }
    act.runs_changed().await;
    Ok(recovered)
}

pub fn candidates(
    inventory: &Inventory,
    model: &str,
    size: usize,
    family: Option<AcceleratorFamily>,
) -> Vec<InferenceProfileId> {
    let mut profiles: Vec<&InferenceProfile> = inventory
        .profiles
        .values()
        .filter(|r| r.model.name.trim().eq_ignore_ascii_case(model.trim()))
        .filter(|r| r.engine.is_runnable_form())
        .filter(|r| r.requirements.machines as usize <= size)
        .filter(|r| match (family, r.requirements.accelerator) {
            (Some(family), Some(accelerator)) => accelerator.family == family,
            _ => true,
        })
        .collect();
    let rank = |r: &InferenceProfile| match r.origin {
        ProfileOrigin::Imported { .. } => 0,
        ProfileOrigin::Authored => 1,
        ProfileOrigin::Generated { .. } => 2,
    };
    profiles.sort_by(|a, b| {
        rank(a)
            .cmp(&rank(b))
            .then_with(|| {
                let p = |r: &InferenceProfile| {
                    cairn_inference::fit::precision(r.quantization.as_deref().unwrap_or(""))
                };
                p(b).cmp(&p(a))
            })
            .then(a.requirements.machines.cmp(&b.requirements.machines))
            .then(a.id.cmp(&b.id))
    });
    profiles.into_iter().map(|r| r.id.clone()).collect()
}

#[allow(clippy::too_many_arguments)]
pub async fn verify_in_order(
    db: &LocalDb,
    act: &dyn Act,
    profiles: Vec<InferenceProfileId>,
    pool: &Pool,
    requested_by: &str,
    all: bool,
    then_keep: Option<&str>,
    first: Option<Planned>,
) -> Result<Vec<(String, Outcome)>, String> {
    let mut results = Vec::new();
    let mut first = first;
    for profile in profiles {
        let mut clamps = 0;
        loop {
            let mut plan = match first.take() {
                Some(plan) if plan.profile == profile => plan,
                _ => match begin(
                    db,
                    profile.as_str(),
                    pool,
                    &act.network(),
                    requested_by,
                    act.now_ms(),
                )
                .await
                {
                    Ok(plan) if plan.replayed => {
                        results.push((
                            plan.id.clone(),
                            Outcome::Failed(format!(
                                "verification {} of it is already running",
                                plan.id
                            )),
                        ));
                        break;
                    }
                    Ok(plan) => plan,
                    Err(why) => {
                        act.replay_settlements().await;
                        results.push((String::new(), Outcome::Failed(why)));
                        break;
                    }
                },
            };
            if let Some(requester) = then_keep {
                plan.then_keep = Some(requester.to_string());
            }
            let outcome = run(db, act, &plan).await?;
            results.push((plan.id.clone(), outcome.clone()));
            match outcome {
                Outcome::Cancelled(_) => return Ok(results),
                Outcome::Clamped { .. } if clamps == 0 => clamps += 1,
                Outcome::Passed if !all || plan.then_keep.is_some() => return Ok(results),
                _ => break,
            }
        }
    }
    Ok(results)
}

pub fn spawn_recovery(orch: cairn_core::internal::orchestrator::Orchestrator) {
    cairn_common::task::spawn(async move {
        let Ok(live) = Live::new(orch.clone()) else {
            return;
        };
        match recover(&orch.db.local, &live).await {
            Ok(recovered) if !recovered.is_empty() => log::info!(
                "inference: failed {} verification(s) left running by the last orch",
                recovered.len()
            ),
            Ok(_) => {}
            Err(error) => log::warn!("inference: verification recovery failed: {error}"),
        }
        if let Err(error) = crate::inference_reverify::recover(&orch.db.local).await {
            log::warn!("inference: re-verify recovery failed: {error}");
        }
        crate::inference_generate::settlement::replay(&orch).await;
        cairn_core::internal::orchestrator::inference_catalog::invalidate(&orch);
        if let Err(error) = crate::inference_run::reconcile(&orch).await {
            log::warn!("inference: reconciling runs at startup failed: {error}");
        }
        crate::inference_run::spawn_watch(orch.clone());
        crate::inference_generate::trial::spawn_sweep(orch.clone());
    });
}

pub async fn spawn(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    profiles: Vec<InferenceProfileId>,
    pool: Pool,
    requested_by: &str,
    all: bool,
    then_keep: Option<String>,
) -> Result<Planned, String> {
    let first = profiles
        .first()
        .ok_or_else(|| format!("no profile to verify on pool {}", pool.key))?
        .clone();
    crate::inference_generate::trial::settle(orch).await;
    let plan = match begin(
        &orch.db.local,
        first.as_str(),
        &pool,
        &orch.fleet.network(),
        requested_by,
        cairn_fleet::unix_time_ms() as i64,
    )
    .await
    {
        Ok(plan) => plan,
        Err(why) => {
            let owed = orch.clone();
            cairn_common::task::spawn(async move {
                crate::inference_generate::settlement::replay(&owed).await;
            });
            return Err(why);
        }
    };
    if plan.replayed {
        return Ok(plan);
    }
    let planned = plan.clone();
    let live = Live::new(orch.clone())?;
    let requested_by = requested_by.to_string();
    let db = orch.db.local.clone();
    cairn_common::task::spawn(async move {
        if let Err(error) = verify_in_order(
            &db,
            &live,
            profiles,
            &pool,
            &requested_by,
            all,
            then_keep.as_deref(),
            Some(plan),
        )
        .await
        {
            log::warn!(
                "inference: a verification on pool {} stopped: {error}",
                pool.key
            );
        }
    });
    Ok(planned)
}
