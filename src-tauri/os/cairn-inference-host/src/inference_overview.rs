mod catalog;
mod sources;
mod views;

use cairn_core::internal::orchestrator::inference_records;
use cairn_core::internal::orchestrator::inference_records::VerificationRow;
use std::collections::{BTreeMap, BTreeSet};

use cairn_inference::{
    DeploymentId, Engine, InferenceProfile, InferenceProfileId, Inventory, ValidationError,
    WeightFile,
};
use serde::Serialize;

use crate::inference_control::{self};
use cairn_core::internal::fleet::models::{self, PinTarget};
use cairn_core::internal::orchestrator::inference::{Refusal, WriteError};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_fleet::pools::PoolKey;

pub(crate) use sources::server_label;
pub use sources::Sources;
use views::provenance;
pub use views::{
    DownloadProgress, InferenceLink, InferenceMachine, InferenceModel, InferenceOverview,
    InferencePool, LoadableModel, Loading, MachineFacts, ModelFacts, ModelProfile, PoolMemory,
    ProfileFit, ProfileLoadable, ProfileProvenance, Rates, RunningConfig, RunningDetail,
    RunningModel, RunningState, TryAnswer, UnloadIdle,
};

pub const OPERATOR: &str = "operator";

const FAILED_SHOWN_MS: i64 = 30 * 60_000;

async fn with_sources<T>(
    orch: &Orchestrator,
    with: impl FnOnce(&Sources<'_>) -> T,
) -> Result<T, String> {
    let db = &orch.db.local;
    let inventory =
        cairn_core::internal::orchestrator::inference_route::served_inventory(orch).await?;
    let phases = inference_records::deployment_phases(db).await?;
    let loads = inference_records::load_history(db).await?;
    let progress = inference_control::start_progress(db).await?;
    let models = models::view(orch).await?;
    let machines: BTreeMap<String, MachineFacts> = orch
        .fleet
        .executor_health(cairn_fleet::unix_time_ms())
        .iter()
        .map(|snapshot| (snapshot.public_name.clone(), MachineFacts::of(snapshot)))
        .collect();
    let engines = crate::inference_metrics::summaries();
    let measures = cairn_core::internal::orchestrator::inference_route::measures();
    let records = cairn_core::internal::orchestrator::inference::load_inventory(db).await?;
    let (verifications, stale) = current_verifications(
        cairn_core::internal::orchestrator::inference_records::load_verifications(db).await?,
        &records,
    );
    let gate = cairn_core::internal::orchestrator::inference_records::Gate::load(db).await?;
    let unpromoted = gate.unpromoted_profiles(&records);
    let regenerable = gate.regenerable_profiles(&records);
    let pins = cairn_core::internal::orchestrator::inference_pins::current();
    let candidates: BTreeSet<String> =
        cairn_core::internal::orchestrator::inference_records::load_moves(db)
            .await?
            .into_iter()
            .map(|m| m.candidate)
            .collect();
    let reverify: BTreeMap<String, crate::inference_reverify::ReverifyOffer> = records
        .profiles
        .values()
        .filter(|profile| !candidates.contains(profile.id.as_str()))
        .filter_map(|profile| {
            crate::inference_reverify::offer(&gate, &pins, profile)
                .map(|offer| (profile.id.to_string(), offer))
        })
        .collect();
    Ok(with(&Sources {
        inventory: &inventory,
        phases: &phases,
        loads: &loads,
        progress: &progress,
        models: &models,
        machines: &machines,
        engines: &engines,
        measures: &measures,
        verifications: &verifications,
        edited: &stale,
        unpromoted: &unpromoted,
        regenerable: &regenerable,
        pins: &pins,
        reverify: &reverify,
        candidates: &candidates,
        now: cairn_fleet::unix_time_ms() as i64,
    }))
}

#[doc(hidden)]
pub fn current_verifications(
    rows: Vec<VerificationRow>,
    records: &Inventory,
) -> (Vec<VerificationRow>, BTreeSet<String>) {
    let (current, stale): (Vec<_>, Vec<_>) = rows.into_iter().partition(|row| !row.stale(records));
    let vouched: BTreeSet<&str> = current.iter().map(|row| row.profile.as_str()).collect();
    let edited = stale
        .into_iter()
        .map(|row| row.profile)
        .filter(|profile| {
            !vouched.contains(profile.as_str())
                && records
                    .profiles
                    .contains_key(&InferenceProfileId::from(profile.as_str()))
        })
        .collect();
    (current, edited)
}

pub(crate) async fn run_choice(
    orch: &Orchestrator,
    pool: &PoolKey,
    model: &str,
    source: Option<&str>,
) -> Result<crate::inference_run::RunChoice, String> {
    with_sources(orch, |sources| sources.run_choice(pool, model, source)).await?
}

pub(crate) async fn ready_lines(
    orch: &Orchestrator,
    model: &str,
    source: Option<&str>,
) -> Result<Vec<(String, Option<String>)>, String> {
    with_sources(orch, |sources| sources.ready_lines(model, source)).await
}

pub async fn overview(orch: &Orchestrator) -> Result<InferenceOverview, String> {
    let mut overview = with_sources(orch, |sources| sources.overview()).await?;
    let generations = crate::inference_generate::generation_views(orch).await?;
    for model in &mut overview.models {
        model.generations = generations
            .iter()
            .filter(|generation| generation.row.model == model.name)
            .cloned()
            .collect();
    }
    Ok(overview)
}

pub async fn running_detail(
    orch: &Orchestrator,
    deployment: &str,
) -> Result<RunningDetail, String> {
    let id = DeploymentId::from(deployment);
    with_sources(orch, |sources| sources.running_detail(&id))
        .await?
        .ok_or_else(|| format!("there is no deployment {deployment}"))
}

pub async fn load(
    orch: &Orchestrator,
    pool: &str,
    model: &str,
    profile: Option<&str>,
) -> Result<String, String> {
    let key = PoolKey::from(pool);
    let verifies = with_sources(orch, |sources| match profile {
        Some(profile) => sources.exact_load(&key, model, profile),
        None => Ok(sources.load_verifies(&key, model)),
    })
    .await??;
    if let Some(profiles) = verifies {
        let detected = crate::inference_generate::detected_pool(orch, pool)?;
        let first = profiles
            .first()
            .map(ToString::to_string)
            .unwrap_or_default();
        let others = profiles.len().saturating_sub(1);
        let plan = crate::inference_verify::spawn(
            orch,
            profiles,
            detected,
            OPERATOR,
            false,
            Some(OPERATOR.to_string()),
        )
        .await?;
        let (id, head) = (plan.id, plan.head);
        return Ok(format!(
            "{model} has no deployment on {pool} yet, so loading verifies profile {first} there first (verification {id}, reaching its head at {head}){}; the first that passes stays loaded",
            match others {
                0 => String::new(),
                1 => ", then 1 more profile if it fails".to_string(),
                n => format!(", then {n} more profiles in turn if it fails"),
            }
        ));
    }
    let handle = models::request_profile(orch, model, profile, OPERATOR, &key).await?;
    let status = handle.status(orch).await?;
    Ok(format!("Request #{}: {}", handle.id, status.describe()))
}

pub async fn unload(orch: &Orchestrator, deployment: &str) -> Result<String, String> {
    let id = DeploymentId::from(deployment);
    let verification = models::store::load_pins(&orch.db.local)
        .await?
        .get(&id)
        .and_then(|stored| {
            stored
                .pin
                .holder
                .strip_prefix("verify:")
                .map(str::to_string)
        });
    if let Some(verification) = verification {
        let reason = format!("its deployment {deployment} was unloaded by the {OPERATOR}");
        if let Some(said) =
            crate::inference_verify::cancel_if_running(orch, &verification, &reason).await?
        {
            return Ok(said);
        }
    }
    models::unload(orch, &id, OPERATOR).await
}

pub async fn set_pinned(
    orch: &Orchestrator,
    deployment: &str,
    pinned: bool,
) -> Result<String, String> {
    let target = PinTarget::Deployment(DeploymentId::from(deployment));
    if pinned {
        return models::pin_outranking(orch, target, OPERATOR).await;
    }
    match models::release(orch, target, OPERATOR, true).await {
        Err(why) if why == models::NOTHING_PINNED => Ok(format!("{deployment} is not pinned")),
        said => said,
    }
}

pub async fn set_warm(
    orch: &Orchestrator,
    pool: &str,
    model: Option<&str>,
) -> Result<String, String> {
    models::set_preference(
        orch,
        &PoolKey::from(pool),
        Some(model.map(str::to_string)),
        None,
    )
    .await
}

pub async fn set_unload_idle(
    orch: &Orchestrator,
    pool: &str,
    minutes: Option<u64>,
) -> Result<String, String> {
    if minutes == Some(0) {
        return Err("unload idle is a positive number of minutes, or auto".into());
    }
    models::set_preference(
        orch,
        &PoolKey::from(pool),
        None,
        Some(minutes.map(|m| m * 60)),
    )
    .await
}

pub async fn try_prompt(
    orch: &Orchestrator,
    model: &str,
    prompt: &str,
) -> Result<TryAnswer, String> {
    let outcome = orch
        .complete_named(
            None,
            cairn_core::responses::ResponseCaller::Internal {
                label: "the Inference page's try".into(),
            },
            serde_json::json!({
                "model": format!("{}/{model}", cairn_models::types::catalog::INFERENCE_BACKEND_KEY),
                "prompt": prompt,
            }),
            &cairn_core::runs::batches::bounds::response_item_bound(Some(120_000)),
            None,
        )
        .await?;
    let tokens_per_sec = outcome
        .usage
        .output_tokens
        .filter(|_| outcome.latency_ms > 0)
        .map(|tokens| tokens as f64 * 1000.0 / outcome.latency_ms as f64);
    Ok(TryAnswer {
        text: outcome.text,
        tokens_per_sec,
    })
}

pub async fn register_model(
    orch: &Orchestrator,
    repo: &str,
) -> Result<crate::inference_models::RegisteredModel, String> {
    let hub = crate::inference_models::Web::new()?;
    crate::inference_models::register_detailed(&orch.db.local, &hub, repo.trim(), None).await
}

pub async fn search_models(
    query: &str,
) -> Result<Vec<crate::inference_models::SearchModel>, String> {
    crate::inference_models::search(&crate::inference_models::Web::new()?, query).await
}

pub async fn model_builds(base: &str) -> Result<Vec<crate::inference_models::Build>, String> {
    crate::inference_models::builds(&crate::inference_models::Web::new()?, base.trim()).await
}

pub async fn run_options(
    orch: &Orchestrator,
    model: &str,
    source: Option<&str>,
) -> Result<crate::inference_options::RunOptions, String> {
    crate::inference_options::run_options(orch, model, source).await
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StartedGeneration {
    pub generation_id: String,
    pub issue_uri: String,
}

pub async fn start_generation(
    orch: &Orchestrator,
    project_id: &str,
    model: &str,
    pool: &str,
    replacement: Option<&str>,
) -> Result<StartedGeneration, String> {
    let launched =
        crate::inference_generate::launch(orch, project_id, model, pool, replacement, None, None)
            .await?;
    Ok(StartedGeneration {
        generation_id: launched.generation.id,
        issue_uri: launched.issue_uri,
    })
}

pub async fn start_run(
    orch: &Orchestrator,
    project_id: Option<&str>,
    model: &str,
    pool: &str,
    source: Option<&str>,
) -> Result<crate::inference_run::RunView, String> {
    crate::inference_run::start(orch, model, pool, project_id, OPERATOR, source).await
}

pub async fn cancel_run(orch: &Orchestrator, id: i64) -> Result<String, String> {
    crate::inference_run::cancel(orch, id, OPERATOR).await
}

pub async fn runs(orch: &Orchestrator) -> Result<Vec<crate::inference_run::RunView>, String> {
    crate::inference_run::views(orch).await
}

pub async fn profile_yaml(orch: &Orchestrator, profile: &str) -> Result<String, String> {
    cairn_core::internal::orchestrator::inference::profile_yaml(&orch.db.local, profile).await
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProfileProblem {
    pub field: Option<String>,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SavedProfile {
    pub message: String,
    pub problems: Vec<ProfileProblem>,
}

fn problem_field(
    refusal: &Refusal,
    profile: Option<&InferenceProfile>,
    replacing: Option<&str>,
) -> Option<String> {
    use ValidationError as V;
    let problem = match refusal {
        Refusal::Unparsed(_) => return Some("yaml".into()),
        Refusal::Taken(_) => return Some("id".into()),
        Refusal::Said(_) => return None,
        Refusal::Invalid(problem) => problem,
    };
    let about = match problem {
        V::UnknownProfile { profile: id, .. } => {
            return (replacing == Some(id.as_str())).then(|| "id".into());
        }
        V::ProfileZeroMachines { profile }
        | V::UnpinnedWeights { profile }
        | V::BadWeightFile { profile, .. }
        | V::BadDraft { profile, .. }
        | V::BadImageDigest { profile, .. }
        | V::BadArtifact { profile, .. }
        | V::NativeSpansMachines { profile, .. }
        | V::EmptyStart { profile }
        | V::UnknownPlaceholder { profile, .. }
        | V::RanksMismatch { profile, .. }
        | V::UnpinnedSourceMount { profile, .. }
        | V::BadSourceCommit { profile, .. }
        | V::ProfileModelUnregistered { profile, .. }
        | V::MachineCount { profile, .. } => profile,
        _ => return None,
    };
    let profile = profile.filter(|profile| &profile.id == about)?;
    Some(match problem {
        V::BadImageDigest { .. } => "image".into(),
        V::UnpinnedWeights { .. } => "weights".into(),
        V::BadWeightFile { index, .. } => format!("weights.{index}"),
        V::UnknownPlaceholder { placeholder, .. } => {
            let braced = format!("{{{placeholder}}}");
            let env = match &profile.engine {
                Engine::Container(container) => Some(&container.env),
                Engine::Native(native) => Some(&native.env),
                Engine::Command { .. } => None,
            };
            if profile
                .engine
                .args()
                .iter()
                .any(|arg| arg.contains(&braced))
            {
                "args".into()
            } else if env.is_some_and(|env| env.values().any(|value| value.contains(&braced))) {
                "env".into()
            } else {
                "yaml".into()
            }
        }
        _ => "yaml".into(),
    })
}

#[doc(hidden)]
pub fn profile_problems(
    refusals: &[Refusal],
    yaml: &str,
    replacing: Option<&str>,
) -> Vec<ProfileProblem> {
    let profile: Option<InferenceProfile> = serde_yaml::from_str(yaml).ok();
    refusals
        .iter()
        .map(|refusal| {
            let field = problem_field(refusal, profile.as_ref(), replacing);
            let mut message = refusal.to_string();
            if let (Some(_), Some(profile)) = (&field, &profile) {
                if let Some(rest) = message.strip_prefix(&format!("profile {} ", profile.id)) {
                    message = rest.to_string();
                }
            }
            ProfileProblem { field, message }
        })
        .collect()
}

pub async fn save_profile(
    orch: &Orchestrator,
    replacing: Option<&str>,
    yaml: &str,
) -> Result<SavedProfile, String> {
    match cairn_core::internal::orchestrator::inference::save_profile(
        &orch.db.local,
        replacing,
        yaml,
    )
    .await
    {
        Ok(message) => Ok(SavedProfile {
            message,
            problems: Vec::new(),
        }),
        Err(WriteError::Refused(refusals)) => Ok(SavedProfile {
            message: "Refused; nothing was written.".into(),
            problems: profile_problems(&refusals, yaml, replacing),
        }),
        Err(WriteError::Failed(error)) => Err(error),
    }
}

pub async fn delete_profile(orch: &Orchestrator, profile: &str) -> Result<String, String> {
    Ok(
        cairn_core::internal::orchestrator::inference::delete_profile(&orch.db.local, profile)
            .await?,
    )
}

pub async fn weight_file(repo: &str, revision: &str, path: &str) -> Result<WeightFile, String> {
    let hub = crate::inference_models::Web::new()?;
    crate::inference_models::weight_file(&hub, repo.trim(), revision.trim(), path.trim()).await
}

pub async fn verify_profile(
    orch: &Orchestrator,
    profile: &str,
    pool: &str,
) -> Result<String, String> {
    let detected = crate::inference_generate::detected_pool(orch, pool)?;
    let plan = crate::inference_verify::spawn(
        orch,
        vec![InferenceProfileId::from(profile)],
        detected,
        OPERATOR,
        false,
        None,
    )
    .await?;
    Ok(format!(
        "Verifying {profile} on {pool} (verification {}), reaching its head at {}",
        plan.id, plan.head
    ))
}

pub async fn reverify_profile(
    orch: &Orchestrator,
    profile: &str,
    pool: &str,
    surface: &str,
) -> Result<String, String> {
    crate::inference_reverify::start(orch, profile, pool, surface, OPERATOR).await
}
