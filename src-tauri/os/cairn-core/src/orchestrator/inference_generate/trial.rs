use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use cairn_inference::control::Phase;
use cairn_inference::verify::{benchmark, Benchmark};
use cairn_inference::{Deployment, DeploymentId, InferenceProfile, Inventory};
use cairn_models::types::catalog::{Modality, VerbKind};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::lifecycle::VERIFIED;
use super::promotion::Gate;
use super::{list_generations, GenerationRow};
use crate::fleet::models::settings::{duration_label, Ms};
use crate::fleet::models::{self};
use crate::orchestrator::inference::load_inventory;
use crate::orchestrator::inference_control::deployment_phases;
use crate::orchestrator::inference_verify::{load_verifications, VerificationRow};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;
use cairn_fleet::pools::PoolKey;

pub const SWEEP_EVERY: Duration = Duration::from_secs(30);

#[doc(hidden)]
pub const CONFIRMED_GRACE_MS: Ms = 10 * 60_000;

pub fn requester(generation: &str) -> String {
    format!("trial:{generation}")
}

fn now_ms() -> Ms {
    cairn_fleet::unix_time_ms() as Ms
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PlaygroundKind {
    Chat,
    Decide,
    Embed,
}

pub fn kind(profile: &InferenceProfile) -> Option<PlaygroundKind> {
    let verbs = cairn_inference::resolve_capabilities(profile, None).verbs;
    let exercised = [
        VerbKind::Complete,
        VerbKind::Session,
        VerbKind::Decide,
        VerbKind::Embed,
    ];
    if !exercised.iter().any(|verb| verbs.contains(verb)) {
        return None;
    }
    Some(match benchmark(profile, &verbs) {
        Benchmark::Chat => PlaygroundKind::Chat,
        Benchmark::Embed => PlaygroundKind::Embed,
        Benchmark::SystemOne => PlaygroundKind::Decide,
    })
}

pub fn accepts_image(profile: &InferenceProfile) -> bool {
    cairn_inference::resolve_capabilities(profile, None)
        .modalities
        .input
        .contains(&Modality::Image)
}

const IMAGE_LIMIT: usize = 10 << 20;
const MOST_OPTIONS: usize = 6;

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum PlaygroundInput {
    Chat {
        prompt: String,
        #[serde(default)]
        image: Option<String>,
    },
    Decide {
        text: String,
        question: String,
        #[serde(default)]
        options: Vec<String>,
    },
    Embed {
        a: String,
        b: String,
    },
}

impl PlaygroundInput {
    fn kind(&self) -> PlaygroundKind {
        match self {
            Self::Chat { .. } => PlaygroundKind::Chat,
            Self::Decide { .. } => PlaygroundKind::Decide,
            Self::Embed { .. } => PlaygroundKind::Embed,
        }
    }

    pub fn refusal(&self, kind: Option<PlaygroundKind>, images: bool) -> Option<String> {
        let Some(kind) = kind else {
            return Some("this profile serves nothing the playground can try".into());
        };
        if self.kind() != kind {
            return Some(format!(
                "this profile is tried with a {} prompt, not a {} one",
                kind.word(),
                self.kind().word()
            ));
        }
        match self {
            Self::Chat { prompt, image } => {
                if prompt.trim().is_empty() {
                    return Some("write a prompt".into());
                }
                match image {
                    Some(_) if !images => Some("this profile does not take images".into()),
                    Some(url) if !url.starts_with("data:image/") => {
                        Some("an image is sent as a data:image/ URL".into())
                    }
                    Some(url) if url.len() > IMAGE_LIMIT * 4 / 3 + 64 => {
                        Some("an image is at most 10 MiB".into())
                    }
                    _ => None,
                }
            }
            Self::Decide {
                text,
                question,
                options,
            } => {
                if text.trim().is_empty() || question.trim().is_empty() {
                    return Some("write the text and the question asked about it".into());
                }
                let named: BTreeSet<&str> = options.iter().map(|o| o.trim()).collect();
                if !options.is_empty()
                    && (options.len() < 2
                        || options.len() > MOST_OPTIONS
                        || named.contains("")
                        || named.len() != options.len())
                {
                    return Some(format!(
                        "a choice offers 2 to {MOST_OPTIONS} different options; none asks yes or no"
                    ));
                }
                None
            }
            Self::Embed { a, b } => {
                (a.trim().is_empty() || b.trim().is_empty()).then(|| "write both texts".to_string())
            }
        }
    }
}

impl PlaygroundKind {
    fn word(self) -> &'static str {
        match self {
            Self::Chat => "chat",
            Self::Decide => "decision",
            Self::Embed => "embedding",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PlaygroundReply {
    pub latency_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tokens_per_sec: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decision: Option<DecisionShown>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub embed: Option<EmbedShown>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DecisionShown {
    pub question: String,
    pub options: Vec<OptionShown>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OptionShown {
    pub label: String,
    pub p: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EmbedShown {
    pub width: usize,
    pub cosine: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum TrialState {
    Loaded,
    Loading,
    Stopped,
    Unavailable,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TrialStatus {
    pub state: TrialState,
    pub kind: Option<PlaygroundKind>,
    pub accepts_image: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idle_stop_at: Option<Ms>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idle_window: Option<String>,
    pub detail: String,
    pub model: String,
    pub pool: String,
}

#[derive(Debug, Clone, Copy, Default)]
#[doc(hidden)]
pub struct Activity {
    pub streaming: u32,
    pub last_end: Option<Ms>,
}

static ACTIVITY: Mutex<BTreeMap<String, Activity>> = Mutex::new(BTreeMap::new());

fn activity() -> MutexGuard<'static, BTreeMap<String, Activity>> {
    ACTIVITY.lock().unwrap_or_else(|error| error.into_inner())
}

#[doc(hidden)]
pub fn began(generation: &str) -> Result<(), String> {
    let mut table = activity();
    let entry = table.entry(generation.to_string()).or_default();
    if entry.streaming > 0 {
        return Err("a prompt is still running on this engine; wait for it or stop it".into());
    }
    entry.streaming += 1;
    Ok(())
}

#[doc(hidden)]
pub fn ended(generation: &str, at: Ms) {
    let mut table = activity();
    let entry = table.entry(generation.to_string()).or_default();
    entry.streaming = entry.streaming.saturating_sub(1);
    entry.last_end = Some(at);
}

#[doc(hidden)]
pub fn activity_of(generation: &str) -> Activity {
    activity().get(generation).copied().unwrap_or_default()
}

static STREAMS: Mutex<BTreeMap<String, Arc<AtomicBool>>> = Mutex::new(BTreeMap::new());

fn streams() -> MutexGuard<'static, BTreeMap<String, Arc<AtomicBool>>> {
    STREAMS.lock().unwrap_or_else(|error| error.into_inner())
}

pub fn due(now: Ms, idle_since: Ms, window: Ms, streaming: bool) -> bool {
    !streaming && now >= idle_since.saturating_add(window)
}

#[doc(hidden)]
pub fn idle_since(pass: &VerificationRow, requested: Option<Ms>, last_end: Option<Ms>) -> Ms {
    [
        Some(pass.finished_at.unwrap_or(pass.started_at)),
        requested,
        last_end,
    ]
    .into_iter()
    .flatten()
    .max()
    .unwrap_or_default()
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum Verdict {
    Keep,
    Leave,
    Stop(String),
}

#[derive(Debug, Clone, Copy)]
#[doc(hidden)]
pub struct Clock {
    pub now: Ms,
    pub window: Ms,
    pub idle_since: Ms,
    pub streaming: bool,
}

#[doc(hidden)]
pub fn verdict(
    gate: &Gate,
    inventory: &Inventory,
    generation: &GenerationRow,
    pass: &VerificationRow,
    deployment: &Deployment,
    clock: Clock,
    others_asked: bool,
) -> Verdict {
    let admitted = inventory
        .profiles
        .get(&deployment.profile)
        .and_then(|profile| gate.trial_of(profile, deployment))
        .is_some_and(|row| row.id == pass.id);
    if admitted {
        if due(clock.now, clock.idle_since, clock.window, clock.streaming) {
            return Verdict::Stop(format!(
                "no prompt for {}, the pool's idle window",
                duration_label((clock.window / 1_000).max(0) as u64)
            ));
        }
        return Verdict::Keep;
    }
    if gate.start_refusal(inventory, deployment).is_some() {
        return Verdict::Stop(if generation.is_open() {
            "its generation's draft is no longer what that trial passed".to_string()
        } else {
            format!("its generation ended {}", generation.state)
        });
    }
    let confirmed_lately = generation.state == VERIFIED
        && generation
            .finished_at
            .is_some_and(|at| clock.now - at <= CONFIRMED_GRACE_MS);
    if confirmed_lately && pass.run_id.is_none() && !others_asked {
        return Verdict::Stop(
            "its profile was confirmed with no run waiting to load it; asking for the model loads it again"
                .to_string(),
        );
    }
    Verdict::Leave
}

static SWEEP: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

pub async fn settle(orch: &Orchestrator) {
    match sweep(orch).await {
        Ok(stopped) => {
            for said in stopped {
                log::info!("inference: {said}");
            }
        }
        Err(error) => log::warn!("inference: a trial engine sweep failed: {error}"),
    }
}

async fn sweep(orch: &Orchestrator) -> Result<Vec<String>, String> {
    let _held = SWEEP.lock().await;
    let db = &orch.db.local;
    let now = now_ms();
    let inventory = load_inventory(db).await?;
    let gate = Gate::load(db).await?;
    let verifications: BTreeMap<String, VerificationRow> = load_verifications(db)
        .await?
        .into_iter()
        .map(|row| (row.id.clone(), row))
        .collect();
    let phases = deployment_phases(db).await?;
    let waiting = models::store::load_waiting(db).await?;
    let mut stops: BTreeMap<DeploymentId, (String, String)> = BTreeMap::new();
    let mut kept: BTreeSet<DeploymentId> = BTreeSet::new();
    for generation in list_generations(db).await? {
        let Some(pass) = generation
            .verification_id
            .as_deref()
            .and_then(|id| verifications.get(id))
            .filter(|row| row.outcome == "passed" && row.generation_id.is_some())
        else {
            continue;
        };
        let id = DeploymentId::from(pass.deployment.as_str());
        let Some(deployment) = inventory.deployments.get(&id) else {
            continue;
        };
        let mine = requester(&generation.id);
        let loaded = phases.get(&id).is_some_and(Phase::reserves)
            || waiting
                .iter()
                .any(|request| request.deployment == id && request.requester == mine);
        if !loaded {
            continue;
        }
        let since_pass = pass.finished_at.unwrap_or(pass.started_at);
        let others_asked = models::store::others_asked_since(db, &id, &mine, since_pass).await?;
        let requested = models::store::last_asked_by(db, &mine, &id).await?;
        let used = activity_of(&generation.id);
        let clock = Clock {
            now,
            window: models::idle_window(orch, &PoolKey::from(pass.pool.as_str())).await,
            idle_since: idle_since(pass, requested, used.last_end),
            streaming: used.streaming > 0,
        };
        match verdict(
            &gate,
            &inventory,
            &generation,
            pass,
            deployment,
            clock,
            others_asked,
        ) {
            Verdict::Keep | Verdict::Leave => {
                kept.insert(id);
            }
            Verdict::Stop(why) => {
                stops.entry(id).or_insert((mine, why));
            }
        }
    }
    let mut stopped = Vec::new();
    for (deployment, (by, why)) in stops {
        if kept.contains(&deployment) {
            continue;
        }
        match models::unload(orch, &deployment, &by).await {
            Ok(_) => stopped.push(format!("stopped trial engine {deployment}: {why}")),
            Err(error) => {
                log::debug!("inference: trial engine {deployment} was not stopped: {error}")
            }
        }
    }
    if !stopped.is_empty() {
        orch.notifier.emit_change("inference_generations");
    }
    Ok(stopped)
}

pub fn spawn_sweep(orch: Orchestrator) {
    cairn_common::task::spawn(async move {
        let mut ticks = tokio::time::interval(SWEEP_EVERY);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticks.tick().await;
            settle(&orch).await;
        }
    });
}

struct Card {
    generation: GenerationRow,
    pass: VerificationRow,
    profile: InferenceProfile,
    deployment: Deployment,
}

async fn card(db: &LocalDb, artifact_id: &str) -> Result<Card, String> {
    let generation = list_generations(db)
        .await?
        .into_iter()
        .find(|generation| generation.profile_artifact_id.as_deref() == Some(artifact_id))
        .ok_or("a newer draft has replaced this profile")?;
    if generation.profile_confirmed_at.is_some() {
        return Err("this profile was confirmed".into());
    }
    if !generation.is_open() {
        return Err(format!("its generation ended {}", generation.state));
    }
    let pass_id = generation
        .verification_id
        .clone()
        .filter(|id| generation.profile_verification_id.as_ref() == Some(id))
        .ok_or("a newer draft has replaced this profile")?;
    let pass = load_verifications(db)
        .await?
        .into_iter()
        .find(|row| row.id == pass_id && row.outcome == "passed")
        .ok_or("the trial this profile shows did not pass")?;
    let inventory = load_inventory(db).await?;
    let deployment = inventory
        .deployments
        .get(&DeploymentId::from(pass.deployment.as_str()))
        .cloned()
        .ok_or("its trial deployment is gone")?;
    let profile = inventory
        .profiles
        .get(&deployment.profile)
        .cloned()
        .ok_or("its draft profile is gone")?;
    if Gate::load(db)
        .await?
        .trial_of(&profile, &deployment)
        .is_none()
    {
        return Err("its draft has changed since the trial passed".into());
    }
    Ok(Card {
        generation,
        pass,
        profile,
        deployment,
    })
}

pub async fn status(orch: &Orchestrator, artifact_id: &str) -> Result<TrialStatus, String> {
    let db = &orch.db.local;
    let card = match card(db, artifact_id).await {
        Ok(card) => card,
        Err(why) => {
            return Ok(TrialStatus {
                state: TrialState::Unavailable,
                kind: None,
                accepts_image: false,
                idle_stop_at: None,
                idle_window: None,
                detail: why,
                model: String::new(),
                pool: String::new(),
            })
        }
    };
    let pool = PoolKey::from(card.pass.pool.as_str());
    let id = &card.deployment.id;
    let mine = requester(&card.generation.id);
    let window = models::idle_window(orch, &pool).await;
    let used = activity_of(&card.generation.id);
    let requested = models::store::last_asked_by(db, &mine, id).await?;
    let stop_at = idle_since(&card.pass, requested, used.last_end).saturating_add(window);
    let waiting = models::store::load_waiting(db)
        .await?
        .iter()
        .any(|request| &request.deployment == id && request.requester == mine);
    let words = duration_label((window / 1_000).max(0) as u64);
    let (state, detail) = match deployment_phases(db).await?.get(id) {
        Some(Phase::Healthy { .. }) => (
            TrialState::Loaded,
            format!("Engine loaded on {pool}; it stops after {words} without a prompt"),
        ),
        Some(Phase::Reserving { .. } | Phase::Starting { .. }) => (
            TrialState::Loading,
            format!("The engine is loading on {pool}"),
        ),
        _ if waiting => (
            TrialState::Loading,
            format!("Waiting for room on {pool} to load the engine"),
        ),
        _ => (
            TrialState::Stopped,
            "Engine stopped; a prompt loads it again".to_string(),
        ),
    };
    Ok(TrialStatus {
        state,
        kind: kind(&card.profile),
        accepts_image: accepts_image(&card.profile),
        idle_stop_at: (state == TrialState::Loaded).then_some(stop_at),
        idle_window: Some(words),
        detail,
        model: card.profile.model.name.to_string(),
        pool: pool.to_string(),
    })
}

pub const OUTPUT_EVENT: &str = "inference-trial-output";
pub const COMPLETE_EVENT: &str = "inference-trial-complete";

pub async fn prompt(
    orch: &Orchestrator,
    artifact_id: &str,
    input: PlaygroundInput,
) -> Result<String, String> {
    let card = card(&orch.db.local, artifact_id).await?;
    if let Some(why) = input.refusal(kind(&card.profile), accepts_image(&card.profile)) {
        return Err(why);
    }
    let stream_id = uuid::Uuid::new_v4().to_string();
    let cancel = Arc::new(AtomicBool::new(false));
    began(&card.generation.id)?;
    streams().insert(stream_id.clone(), Arc::clone(&cancel));
    let (orch, id) = (orch.clone(), stream_id.clone());
    tokio::task::spawn_blocking(move || {
        let outcome = answer(&orch, &id, &card, &input, &cancel);
        ended(&card.generation.id, now_ms());
        streams().remove(&id);
        let mut done = match outcome {
            Ok(reply) => serde_json::to_value(reply).unwrap_or_else(|_| json!({})),
            Err(error) => json!({ "error": error }),
        };
        done["streamId"] = Value::String(id);
        let _ = orch.services.emitter.emit(COMPLETE_EVENT, done);
    });
    Ok(stream_id)
}

pub fn cancel(stream_id: &str) -> bool {
    match streams().get(stream_id) {
        Some(flag) => {
            flag.store(true, Ordering::SeqCst);
            true
        }
        None => false,
    }
}

fn answer(
    orch: &Orchestrator,
    stream_id: &str,
    card: &Card,
    input: &PlaygroundInput,
    cancel: &Arc<AtomicBool>,
) -> Result<PlaygroundReply, String> {
    let emit = |payload: Value| {
        let _ = orch.services.emitter.emit(OUTPUT_EVENT, payload);
    };
    let model = card.profile.model.name.to_string();
    let route = crate::orchestrator::inference_route::ready_profile_blocking(
        orch,
        &model,
        card.profile.id.as_str(),
        &PoolKey::from(card.pass.pool.as_str()),
        &requester(&card.generation.id),
        || cancel.load(Ordering::SeqCst),
        |said| emit(json!({ "streamId": stream_id, "waiting": said })),
    )?;
    if route.deployment != card.deployment.id {
        return Err(format!(
            "placement served {model} from another deployment than its trial"
        ));
    }
    let started = Instant::now();
    let mut reply = crate::backends::inference::try_trial(
        orch.models_runtime().complete.as_ref(),
        &route,
        input,
        cancel,
        &mut |text| {
            if !cancel.load(Ordering::SeqCst) {
                emit(json!({ "streamId": stream_id, "text": text }));
            }
        },
    )?;
    reply.latency_ms = started.elapsed().as_millis() as u64;
    Ok(reply)
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn verification(id: &str, deployment: &str, profile: &InferenceProfile) -> VerificationRow {
    VerificationRow {
        id: id.into(),
        profile: "d".into(),
        profile_digest: crate::orchestrator::inference_verify::digest(profile),
        pool: "box".into(),
        deployment: deployment.into(),
        machines: vec!["box".into()],
        requested_by: "agent".into(),
        started_at: 0,
        finished_at: None,
        outcome: "passed".into(),
        stage: "done".into(),
        reason: None,
        load_ms: None,
        footprint: None,
        footprint_source: None,
        timing: None,
        context_tokens: None,
        endpoint_max_tokens: None,
        kv_tokens: None,
        ttft_ms: None,
        decode_tps: None,
        prefill_tps: None,
        embed_tps: None,
        decide_ms: None,
        engine_version: None,
        generation_id: None,
        run_id: None,
        created_deployment: false,
        cause: None,
    }
}
