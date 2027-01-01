mod ledger;
mod plan;
mod probing;

use cairn_fleet::handle::ModelsFleetExt as _;
use cairn_fleet::models::records::{
    load_history, load_states, Gate, Heads, MachineReading, StateRow,
};
use cairn_fleet::models::settings::LoadRow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cairn_common::executor_protocol::{
    DeploymentOperation, DeploymentPhaseReport, DeploymentScript,
};
use cairn_inference::control::{
    self, FailureCause, Observation, Phase, Report, Request, START_TIMEOUT_SECS,
    STOPPED_HEALTH_WAIT_SECS, STOP_TIMEOUT_SECS,
};
use cairn_inference::render::{dedicated_rank_stop, rank_order};
use cairn_inference::{Addresses, Deployment, DeploymentId, Inventory, MachineName};

use crate::inference_generate::promotion::{self};
use cairn_core::internal::orchestrator::inference_keys;
use cairn_core::internal::orchestrator::inference_route;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;
use cairn_fleet::model_room::DeploymentReportReceived;
use cairn_fleet::models::inventory::load_inventory;

pub use ledger::start_progress;
use ledger::{
    record_footprint, record_late_exit, record_load, record_progress, record_timing, transition,
};
pub(crate) use plan::rendered_head;
use plan::{head_health, Plan};
pub use probing::{allocations_of, probe_unknown, tick, Probes};

pub const TICK: Duration = Duration::from_secs(5);
pub const PROBE_INTERVAL_MS: i64 = 30_000;
pub const SETTLE_MS: i64 = 60_000;
const LOADS_KEPT: i64 = 50;
#[doc(hidden)]
pub const PROBE_PREFIX: &str = "probe-";

fn now_ms() -> i64 {
    cairn_fleet::unix_time_ms() as i64
}

fn new_command_id(kind: &str) -> String {
    format!("{kind}-{}", uuid::Uuid::new_v4())
}

#[derive(Clone)]
enum Matching {
    Any,
    Command(String),
}

async fn apply(
    db: &LocalDb,
    inventory: &Inventory,
    id: &DeploymentId,
    observation: Observation,
    matching: Matching,
    command: Option<String>,
    now_ms: i64,
) -> Result<Option<Phase>, String> {
    let changed = transition(
        db,
        id,
        now_ms,
        Arc::new(move |current| {
            let Some(row) = current else {
                return (observation == Observation::Probed { healthy: true }).then_some((
                    Phase::Healthy {
                        since_ms: now_ms,
                        load_ms: None,
                    },
                    None,
                ));
            };
            match &matching {
                Matching::Any => {}
                Matching::Command(expected) => {
                    if row.command_id.as_deref() != Some(expected.as_str()) {
                        return None;
                    }
                }
            }
            let next = control::observe(&row.phase, observation.clone(), now_ms)?;
            let command_id = if next.command_in_flight() {
                command.clone().or_else(|| row.command_id.clone())
            } else if control::keeps_start_command(&row.phase, &next) {
                row.command_id.clone()
            } else {
                None
            };
            Some((next, command_id))
        }),
    )
    .await?;
    let Some((before, after)) = changed else {
        return Ok(None);
    };
    settle(db, inventory, id, before.as_ref(), &after.phase, now_ms).await?;
    Ok(Some(after.phase))
}

async fn settle(
    db: &LocalDb,
    inventory: &Inventory,
    id: &DeploymentId,
    before: Option<&Phase>,
    after: &Phase,
    now_ms: i64,
) -> Result<(), String> {
    log::info!(
        "inference: deployment {id} {} -> {}",
        before.map_or("(never acted on)", Phase::label),
        after.label()
    );
    if matches!(after, Phase::Healthy { .. }) {
        inference_route::renew(id);
    }
    if let (Some(before), Some(deployment)) = (before, inventory.deployments.get(id)) {
        if let Some(outcome) = control::finished_load(before, after) {
            record_load(db, deployment, before, outcome, now_ms).await?;
        }
    }
    if matches!(after, Phase::Stopped { .. }) {
        if let Err(why) = inference_keys::forget(id) {
            log::warn!("inference: deployment {id} stopped, and its API key was kept: {why}");
        }
    }
    Ok(())
}

const WITHDRAW_WAIT: Duration = Duration::from_secs(10);

// WHY: oMLX's graceful shutdown waits on its open requests with no timeout, so Cairn's
// calls are cut off before the server is asked to exit.
async fn withdraw_calls(id: &DeploymentId) {
    let withdrawal = inference_route::withdraw(id);
    let cut = withdrawal.in_flight();
    if cut == 0 {
        return;
    }
    let started = std::time::Instant::now();
    while withdrawal.in_flight() > 0 && started.elapsed() < WITHDRAW_WAIT {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    match withdrawal.in_flight() {
        0 => log::info!(
            "inference: deployment {id} withdrawn: {cut} call(s) to it cut off and closed in {}ms",
            started.elapsed().as_millis()
        ),
        open => log::warn!(
            "inference: deployment {id} withdrawn: {open} of the {cut} call(s) cut off were still open after {}s, so its stop is sent anyway and waits for them",
            WITHDRAW_WAIT.as_secs()
        ),
    }
}

fn machine_list(deployment: &Deployment) -> String {
    deployment
        .machines
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

#[doc(hidden)]
pub async fn request(
    db: &LocalDb,
    heads: &dyn Heads,
    id: &str,
    request: Request,
    now_ms: i64,
) -> Result<String, String> {
    let inventory = load_inventory(db).await?;
    let id = DeploymentId::new(id);
    let deployment = inventory
        .deployments
        .get(&id)
        .ok_or_else(|| {
            format!("there is no deployment {id}; cairn://inference/deployments lists them")
        })?
        .clone();
    let (key, unreadable) = match inference_keys::key(&id) {
        Ok(key) => (key, None),
        Err(why) => (None, Some(why)),
    };
    let dedicated = deployment
        .machines
        .iter()
        .any(|host| heads.has_inference_binding(host.as_str()));
    let (stop, workers) = if request == Request::Stop && dedicated {
        if !deployment
            .machines
            .iter()
            .all(|host| heads.has_inference_binding(host.as_str()))
        {
            return Err("a deployment cannot mix dedicated and legacy ranks".into());
        }
        let profile = inventory
            .profiles
            .get(&deployment.profile)
            .ok_or("missing deployment profile")?;
        let network = heads.network();
        let (head, serves) =
            head_health(&deployment, profile, &Addresses::new(&inventory, &network))?;
        let stop = DeploymentOperation::DedicatedHead {
            operation: Box::new(DeploymentOperation::Stop {
                script: dedicated_rank_stop(&deployment, 0),
                health_url: deployment.health_url(&head.address),
                timeout_secs: STOP_TIMEOUT_SECS,
                stopped_health_wait_secs: STOPPED_HEALTH_WAIT_SECS,
                api_key: key,
                serves,
            }),
        };
        let workers = rank_order(&deployment)
            .into_iter()
            .enumerate()
            .skip(1)
            .map(|(rank, machine)| (machine.clone(), dedicated_rank_stop(&deployment, rank)))
            .collect();
        (Some(stop), workers)
    } else {
        let plan = Plan::of_heads(&inventory, &deployment, heads, key)
            .await
            .map_err(|why| format!("Cairn cannot {} {id}: {why}", request.as_str()))?;
        (plan.stop_operation(), Vec::new())
    };
    if request == Request::Stop && stop.is_none() {
        return Err(format!(
            "Cairn cannot stop {id}: its profile {} has no stop command",
            deployment.profile
        ));
    }
    let stop_command = new_command_id("stop");
    let refused: Arc<Mutex<Option<String>>> = Arc::default();
    let changed = {
        let refused = Arc::clone(&refused);
        let stop_command = stop_command.clone();
        transition(
            db,
            &id,
            now_ms,
            Arc::new(move |current| {
                if dedicated
                    && request == Request::Start
                    && current.is_some_and(|row| matches!(row.phase, Phase::Failed { .. }))
                {
                    *refused.lock().unwrap() =
                        Some("the failed dedicated gang is still being reconciled".into());
                    return None;
                }
                match control::request(current.map(|row| &row.phase), request, now_ms) {
                    // WHY: the head takes an engine that refuses its health check for a stopped
                    // one, so a stop sent without the key would be reported done at once.
                    Ok(Phase::Stopping { .. }) if unreadable.is_some() => {
                        *refused.lock().unwrap() = unreadable.clone();
                        None
                    }
                    Ok(next) => {
                        *refused.lock().unwrap() = None;
                        let command =
                            matches!(next, Phase::Stopping { .. }).then(|| stop_command.clone());
                        Some((next, command))
                    }
                    Err(refusal) => {
                        *refused.lock().unwrap() = Some(refusal.0);
                        None
                    }
                }
            }),
        )
        .await?
    };
    let Some((before, after)) = changed else {
        let why = refused
            .lock()
            .unwrap()
            .take()
            .unwrap_or_else(|| "nothing changed".to_string());
        return Err(format!("Cairn did not {} {id}: {why}", request.as_str()));
    };
    settle(db, &inventory, &id, before.as_ref(), &after.phase, now_ms).await?;
    match &after.phase {
        Phase::Reserving { .. } => Ok(format!(
            "Deployment {id}: start requested. Placement reserves its footprint on its machines ({}) now, and sends the start to its head {} once each machine has the memory it needs. Read cairn://inference/deployments/{id} for its phase.",
            machine_list(&deployment),
            deployment.head
        )),
        Phase::Stopping { .. } => {
            let operation = stop.expect("checked above");
            withdraw_calls(&id).await;
            let result = stop_worker_scripts(heads, &id, workers.iter().map(|(machine, script)| (machine, script.as_str()))).await.and_then(|()| {
                heads.send(deployment.head.as_str(), &stop_command, id.as_str(), operation)
            });
            if let Err(why) = result {
                let reason = format!("the stop could not be sent: {why}");
                apply(
                    db,
                    &inventory,
                    &id,
                    Observation::NotSent {
                        reason: reason.clone(),
                    },
                    Matching::Command(stop_command),
                    None,
                    now_ms,
                )
                .await?;
                return Err(format!("Cairn did not stop {id}: {reason}"));
            }
            Ok(format!(
                "Deployment {id}: stop sent to its head {}; its memory on {} returns once its health check stops answering. Read cairn://inference/deployments/{id} for its phase.",
                deployment.head,
                machine_list(&deployment)
            ))
        }
        Phase::Stopped { .. } => Ok(format!(
            "Deployment {id}: its start had not been sent, so nothing ran; its machines are released."
        )),
        other => Ok(format!("Deployment {id}: {}", other.label())),
    }
}

fn report_of(phase: DeploymentPhaseReport) -> Report {
    match phase {
        DeploymentPhaseReport::Starting { .. } => Report::Starting,
        DeploymentPhaseReport::Healthy { ran_start, .. } => Report::Healthy { ran_start },
        DeploymentPhaseReport::Stopping => Report::Stopping,
        DeploymentPhaseReport::Stopped => Report::Stopped,
        DeploymentPhaseReport::Failed {
            reason,
            infrastructure,
        } => Report::Failed {
            reason,
            cause: if infrastructure {
                FailureCause::Infrastructure
            } else {
                FailureCause::Profile
            },
        },
    }
}

#[doc(hidden)]
pub async fn on_report(
    db: &LocalDb,
    report: DeploymentReportReceived,
    now_ms: i64,
) -> Result<bool, String> {
    let inventory = load_inventory(db).await?;
    let id = DeploymentId::new(report.deployment.as_str());
    if !inventory.deployments.get(&id).is_some_and(|deployment| {
        cairn_common::executor_protocol::executor_names_match(
            deployment.head.as_str(),
            &report.executor,
        )
    }) {
        return Ok(false);
    }
    let timing = match &report.phase {
        DeploymentPhaseReport::Healthy {
            ran_start: true,
            timing: Some(timing),
        } => Some(timing.clone()),
        _ => None,
    };
    let progress = match &report.phase {
        DeploymentPhaseReport::Starting {
            progress: Some(progress),
        } => Some(*progress),
        _ => None,
    };
    let command_id = report.command_id.clone();
    let (observation, matching) = if report.command_id.starts_with(PROBE_PREFIX) {
        (
            Observation::Probed {
                healthy: matches!(report.phase, DeploymentPhaseReport::Healthy { .. }),
            },
            Matching::Any,
        )
    } else {
        let phase = report_of(report.phase);
        if note_late_start_failure(db, &id, &report.command_id, &phase, now_ms).await? {
            return Ok(false);
        }
        (
            Observation::Report(phase),
            Matching::Command(report.command_id),
        )
    };
    let applied = apply(db, &inventory, &id, observation, matching, None, now_ms).await?;
    if let Some(timing) = timing {
        record_timing(db, &id, &command_id, &timing).await?;
    }
    if let Some(progress) = progress {
        record_progress(db, &id, &command_id, &progress).await?;
    }
    Ok(matches!(applied, Some(Phase::Stopped { .. })))
}

async fn note_late_start_failure(
    db: &LocalDb,
    id: &DeploymentId,
    command_id: &str,
    report: &Report,
    now_ms: i64,
) -> Result<bool, String> {
    let noted: Arc<Mutex<Option<(i64, String)>>> = Arc::default();
    {
        let noted = Arc::clone(&noted);
        let command_id = command_id.to_string();
        let report = report.clone();
        transition(
            db,
            id,
            now_ms,
            Arc::new(move |current| {
                let row = current?;
                if row.command_id.as_deref() != Some(command_id.as_str()) {
                    return None;
                }
                let reason = control::late_start_failure(&row.phase, &report)?;
                *noted.lock().unwrap() = Some((row.phase.since_ms(), reason.to_string()));
                Some((row.phase.clone(), None))
            }),
        )
        .await?;
    }
    let Some((healthy_since, reason)) = noted.lock().unwrap().take() else {
        return Ok(false);
    };
    log::warn!(
        "inference: deployment {id}'s start script ended badly after it was healthy; it stays healthy while its health check answers: {reason}"
    );
    record_late_exit(db, id, healthy_since, &reason).await?;
    Ok(true)
}

#[doc(hidden)]
pub async fn note_waiting(
    db: &LocalDb,
    id: &DeploymentId,
    on: String,
    now_ms: i64,
) -> Result<(), String> {
    let inventory = load_inventory(db).await?;
    apply(
        db,
        &inventory,
        id,
        Observation::Waiting { on },
        Matching::Any,
        None,
        now_ms,
    )
    .await
    .map(|_| ())
}

pub(crate) async fn note_withheld(
    db: &LocalDb,
    id: &DeploymentId,
    on: String,
    now_ms: i64,
) -> Result<(), String> {
    let inventory = load_inventory(db).await?;
    apply(
        db,
        &inventory,
        id,
        Observation::Withheld { on },
        Matching::Any,
        None,
        now_ms,
    )
    .await
    .map(|_| ())
}

pub(crate) async fn refuse(
    db: &LocalDb,
    id: &DeploymentId,
    reason: String,
    now_ms: i64,
) -> Result<(), String> {
    let inventory = load_inventory(db).await?;
    apply(
        db,
        &inventory,
        id,
        Observation::NotSent { reason },
        Matching::Any,
        None,
        now_ms,
    )
    .await
    .map(|_| ())
}

// WHY: this is the one place a container start leaves Cairn, so a generated profile's
// promotion gate is checked here, against the inventory snapshot the start is rendered
// from.
#[doc(hidden)]
pub async fn launch(
    db: &LocalDb,
    heads: &dyn Heads,
    id: &DeploymentId,
    now_ms: i64,
) -> Result<(), String> {
    let inventory = load_inventory(db).await?;
    let Some(deployment) = inventory.deployments.get(id) else {
        return Err(format!("there is no deployment {id}"));
    };
    let refusal = match Gate::load(db).await {
        Ok(gate) => gate.start_refusal(&inventory, deployment),
        Err(why) => Some(format!(
            "whether its profile may start could not be read: {why}"
        )),
    };
    if let Some(reason) = refusal {
        log::warn!("inference: refused to start {id}: {reason}");
        apply(
            db,
            &inventory,
            id,
            Observation::NotSent { reason },
            Matching::Any,
            None,
            now_ms,
        )
        .await?;
        return Ok(());
    }
    let key = match inference_keys::ensure(id) {
        Ok(key) => key,
        Err(why) => return note_waiting(db, id, why, now_ms).await,
    };
    let plan = match Plan::of_heads(&inventory, deployment, heads, Some(key)).await {
        Ok(plan) => plan,
        Err(why) => {
            apply(
                db,
                &inventory,
                id,
                Observation::NotSent { reason: why },
                Matching::Any,
                None,
                now_ms,
            )
            .await?;
            return Ok(());
        }
    };
    if plan.dedicated {
        let hosts: Vec<_> = deployment
            .machines
            .iter()
            .map(ToString::to_string)
            .collect();
        let ram = inventory
            .profiles
            .get(&deployment.profile)
            .and_then(|profile| match &profile.engine {
                cairn_inference::profile::Engine::Container(container) => {
                    container.host.startup_host_ram_bytes
                }
                _ => None,
            })
            .ok_or("dedicated ranks require a startup host-RAM declaration")?;
        if let Err(reason) = heads.reserve_startup(id.as_str(), &hosts, ram.get()) {
            note_waiting(db, id, reason, now_ms).await?;
            return Ok(());
        }
    }
    let history = load_history(db).await?;
    let command = new_command_id("start");
    let leftover = control::leftover(&allocations_of(
        &inventory,
        deployment,
        &heads.readings(),
        &history,
        None,
    ));
    let sent = apply(
        db,
        &inventory,
        id,
        Observation::StartSent { leftover },
        Matching::Any,
        Some(command.clone()),
        now_ms,
    )
    .await;
    match sent {
        Ok(Some(_)) => {}
        outcome => {
            if plan.dedicated {
                heads.release_startup(id.as_str());
            }
            return outcome.map(|_| ());
        }
    }
    log::info!("inference: starting {id} on {}", deployment.head);
    let worker_starts = futures_util::future::join_all(plan.workers.iter().map(|rank| async {
        let grants = new_command_id("worker-weights");
        let sources = match inventory.profiles.get(&deployment.profile) {
            Some(profile) => {
                crate::weight_peers::sources_for(
                    heads,
                    profile,
                    rank.machine.as_str(),
                    &starting_machines(db, &inventory, id).await,
                    &grants,
                    START_TIMEOUT_SECS,
                    u64::try_from(now_ms).unwrap_or(0),
                )
                .await
            }
            None => Vec::new(),
        };
        let result = heads
            .run_worker(
                rank.machine.as_str(),
                id.as_str(),
                DeploymentOperation::WorkerStart {
                    script: rank.start.clone(),
                    cleanup: DeploymentScript {
                        script: rank.stop.clone(),
                        timeout_secs: STOP_TIMEOUT_SECS,
                    },
                    peer_sources: sources,
                    timeout_secs: START_TIMEOUT_SECS,
                },
            )
            .await;
        heads.revoke_grants(&grants);
        result
    }))
    .await;
    if let Some(reason) = worker_starts.into_iter().find_map(Result::err) {
        if stop_workers(heads, id, &plan).await.is_ok() {
            heads.release_startup(id.as_str());
        }
        apply(
            db,
            &inventory,
            id,
            Observation::NotSent { reason },
            Matching::Command(command),
            None,
            now_ms,
        )
        .await?;
        return Ok(());
    }
    let peer_sources = match inventory.profiles.get(&deployment.profile) {
        Some(profile) => {
            crate::weight_peers::sources_for(
                heads,
                profile,
                deployment.head.as_str(),
                &starting_machines(db, &inventory, id).await,
                &command,
                START_TIMEOUT_SECS,
                u64::try_from(now_ms).unwrap_or(0),
            )
            .await
        }
        None => Vec::new(),
    };
    if !peer_sources.is_empty() {
        log::info!(
            "inference: {id} may take {} pinned file(s) from LAN peers",
            peer_sources
                .iter()
                .map(|source| &source.sha256)
                .collect::<BTreeSet<_>>()
                .len()
        );
    }
    if plan.dedicated {
        let states = load_states(db).await;
        if !states.as_ref().is_ok_and(|states| {
            states.get(id).is_some_and(|row| {
                row.command_id.as_deref() == Some(command.as_str())
                    && matches!(row.phase, Phase::Starting { .. })
            })
        }) {
            heads.revoke_grants(&command);
            return states.map(|_| ());
        }
    }
    if let Err(why) = heads.send(
        deployment.head.as_str(),
        &command,
        id.as_str(),
        plan.start_operation(peer_sources),
    ) {
        heads.revoke_grants(&command);
        if plan.dedicated && stop_workers(heads, id, &plan).await.is_ok() {
            heads.release_startup(id.as_str());
        }
        apply(
            db,
            &inventory,
            id,
            Observation::NotSent {
                reason: format!("the start could not be sent: {why}"),
            },
            Matching::Command(command),
            None,
            now_ms,
        )
        .await?;
    }
    Ok(())
}

async fn stop_workers(heads: &dyn Heads, id: &DeploymentId, plan: &Plan) -> Result<(), String> {
    stop_worker_scripts(
        heads,
        id,
        plan.workers
            .iter()
            .map(|rank| (&rank.machine, rank.stop.as_str())),
    )
    .await
}

async fn stop_worker_scripts<'a>(
    heads: &dyn Heads,
    id: &DeploymentId,
    workers: impl Iterator<Item = (&'a MachineName, &'a str)>,
) -> Result<(), String> {
    futures_util::future::join_all(workers.map(|(machine, script)| {
        heads.run_worker(
            machine.as_str(),
            id.as_str(),
            DeploymentOperation::WorkerStop {
                script: script.to_owned(),
                timeout_secs: STOP_TIMEOUT_SECS,
            },
        )
    }))
    .await
    .into_iter()
    .collect()
}

async fn starting_machines(
    db: &LocalDb,
    inventory: &Inventory,
    id: &DeploymentId,
) -> BTreeSet<String> {
    let Ok(states) = load_states(db).await else {
        return BTreeSet::new();
    };
    states
        .iter()
        .filter(|(other, row)| *other != id && matches!(row.phase, Phase::Starting { .. }))
        .filter_map(|(other, _)| inventory.deployments.get(other))
        .flat_map(|deployment| {
            deployment
                .machines
                .iter()
                .map(|machine| machine.as_str().to_string())
        })
        .collect()
}

#[derive(Debug, Clone, Default)]
pub struct ControlView {
    pub states: BTreeMap<DeploymentId, StateRow>,
    pub loads: BTreeMap<DeploymentId, Vec<LoadRow>>,
    pub readings: BTreeMap<String, MachineReading>,
}

pub async fn load_control_view(orch: &Orchestrator) -> Result<ControlView, String> {
    Ok(ControlView {
        states: load_states(&orch.db.local).await?,
        loads: load_history(&orch.db.local).await?,
        readings: orch.fleet.readings(),
    })
}

pub fn spawn_deployment_control(orch: Orchestrator) {
    cairn_fleet::containment::spawn_paired_linux_refresh(orch.fleet.clone(), orch.db.local.clone());
    cairn_common::task::spawn(async move {
        if let Err(error) = promotion::reconcile(&orch.db.local).await {
            log::warn!("inference: generated profiles could not be reconciled: {error}");
        }
        let mut reports = orch.fleet.subscribe_deployment_reports();
        let mut probes = Probes::default();
        let mut ticks = tokio::time::interval(TICK);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let heads: &dyn Heads = &orch.fleet;
        loop {
            tokio::select! {
                Some(report) = reports.recv() => {
                    if matches!(
                        report.phase,
                        DeploymentPhaseReport::Healthy { .. } | DeploymentPhaseReport::Failed { .. }
                    ) {
                        orch.fleet.revoke_start_grants(&report.command_id);
                    }
                    let deployment = report.deployment.clone();
                    match on_report(&orch.db.local, report, now_ms()).await {
                        Ok(true) => heads.release_startup(&deployment),
                        Ok(false) => {}
                        Err(error) => log::warn!("inference: a deployment report was not applied: {error}"),
                    }
                    orch.fleet.wake_model_pass();
                }
                _ = ticks.tick() => {
                    let now = now_ms();
                    if let Err(error) = probe_unknown(&orch.db.local, heads, &mut probes, now).await {
                        log::debug!("inference: could not probe unknown deployments: {error}");
                    }
                    if let Err(error) = tick(&orch.db.local, heads, &mut probes, now).await {
                        log::warn!("inference: a deployment control pass failed: {error}");
                    }
                }
            }
        }
    });
}
