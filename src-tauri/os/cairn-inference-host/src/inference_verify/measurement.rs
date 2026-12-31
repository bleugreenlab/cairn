use cairn_core::internal::orchestrator::inference_records::{
    digest, load_history, requires_attributed_footprint,
};
use cairn_fleet::models::settings::FootprintSource;

use cairn_common::executor_protocol::DeploymentApiKey;
use cairn_inference::control::{FailureCause, Phase, START_REPORT_BOUND_SECS};
use cairn_inference::verify::{self, Benchmark, Speeds, Stage};
use cairn_inference::{
    unknown_address, Addresses, InferenceProfile, InferenceProfileId, Inventory,
};

use super::{
    phase, record, set_stage, still_running, wait_for, Act, Failure, Measured, Planned, POLL_MS,
};
use crate::inference_control::SETTLE_MS;
use cairn_core::internal::orchestrator::inference::{
    load_inventory, write_inventory, Authoring, Removals,
};
use cairn_core::internal::orchestrator::inference_keys::{self};
use cairn_core_base::storage::LocalDb;

#[doc(hidden)]
pub fn served_context(
    profile: &InferenceProfile,
    endpoint_max: Option<u64>,
) -> (Option<u64>, Option<String>) {
    let configured = verify::context_of(profile);
    let context = configured.or(endpoint_max);
    let cairn_inference::Engine::Native(cairn_inference::Native {
        context: Some(set), ..
    }) = &profile.engine
    else {
        return (context, None);
    };
    let unenforced = endpoint_max.filter(|reported| reported != set).map(|reported| {
        format!(
            "its configured context of {set} tokens is not enforced: the endpoint reports a maximum of {reported}"
        )
    });
    (context, unenforced)
}

pub(super) async fn clamp_profile(
    db: &LocalDb,
    profile: &InferenceProfileId,
    kv: u64,
) -> Result<Option<String>, String> {
    let inventory = load_inventory(db).await?;
    let Some(revised) = inventory
        .profiles
        .get(profile)
        .and_then(|r| verify::clamp_context(r, kv))
    else {
        return Ok(None);
    };
    let revised_digest = digest(&revised);
    let mut records = Inventory::default();
    records.insert_profile(revised);
    write_inventory(
        db,
        &Authoring::Patch {
            upsert: Some(records.to_yaml()),
            remove: Removals::default(),
        },
    )
    .await?;
    Ok(Some(revised_digest))
}

pub(super) async fn measure(
    db: &LocalDb,
    act: &dyn Act,
    plan: &Planned,
) -> Result<Measured, Failure> {
    let cairn = Failure::infrastructure;
    let started = plan.started_at;
    let reached = wait_for(
        db,
        act,
        &plan.deployment,
        START_REPORT_BOUND_SECS,
        Some(&plan.id),
        |p| match p {
            Phase::Healthy { since_ms, .. } => *since_ms >= started,
            Phase::Failed { at_ms, .. } => *at_ms >= started,
            _ => false,
        },
    )
    .await
    .map_err(cairn)?;
    let since = match reached {
        Some(Phase::Healthy { since_ms, .. }) if since_ms >= started => since_ms,
        Some(Phase::Failed {
            at_ms,
            reason,
            cause,
            ..
        }) if at_ms >= started => return Err(Failure { reason, cause }),
        other => {
            return Err(cairn(format!(
                "it was not healthy within {START_REPORT_BOUND_SECS}s; it was {}",
                other.as_ref().map_or("never acted on", Phase::label)
            )))
        }
    };
    set_stage(db, &plan.id, Stage::Health)
        .await
        .map_err(cairn)?;
    let inventory = load_inventory(db).await.map_err(cairn)?;
    let profile = inventory
        .profiles
        .get(&plan.profile)
        .ok_or_else(|| cairn("the profile is gone".into()))?
        .clone();
    let deployment = inventory
        .deployments
        .get(&plan.deployment)
        .ok_or_else(|| cairn("the deployment is gone".into()))?
        .clone();
    let address = Addresses::new(&inventory, &act.network())
        .from_orch(&deployment.head)
        .ok_or_else(|| cairn(format!("the head {}", unknown_address(&deployment.head))))?
        .address;
    let key = inference_keys::key(&plan.deployment).map_err(cairn)?;
    let mut measured = Measured {
        context: verify::context_of(&profile),
        ..Measured::default()
    };

    let attributed_only = requires_attributed_footprint(&profile);
    let footprint_by = since + SETTLE_MS + 60_000;
    loop {
        let load = load_history(db)
            .await
            .map_err(cairn)?
            .get(&plan.deployment)
            .and_then(|loads| {
                loads
                    .iter()
                    .find(|l| l.healthy && l.finished_at == since)
                    .cloned()
            });
        if let Some(load) = &load {
            measured.load_ms = load.load_ms;
            measured.timing = load.timing.clone();
            measured.footprint = load.footprint_evidence(attributed_only).cloned();
            measured.footprint_source = measured
                .footprint
                .as_ref()
                .and(load.footprint_source.or(Some(FootprintSource::GpuReading)));
        }
        if measured.footprint.is_some()
            || act.now_ms() >= footprint_by
            || !still_running(db, &plan.id).await.map_err(cairn)?
        {
            break;
        }
        act.sleep(POLL_MS).await;
    }

    let api_base = deployment.api_base(&address);
    if let Some(models) = act.get(format!("{api_base}/models"), key.clone()).await {
        measured.endpoint_max =
            cairn_inference::served::max_model_len(&models, &profile.served_name);
    }
    let (context, unenforced) = served_context(&profile, measured.endpoint_max);
    measured.context = context;
    if let Some(metrics) = act.get(deployment.metrics_url(&address), key.clone()).await {
        measured.kv = cairn_inference::metrics::kv_cache_tokens(&metrics);
    }
    let origin = api_base.trim_end_matches(&deployment.api_path).to_string();
    let version = act.get(format!("{origin}/version"), key.clone()).await;
    measured.version = version.and_then(|body| {
        serde_json::from_str::<serde_json::Value>(&body)
            .ok()?
            .get("version")?
            .as_str()
            .map(str::to_string)
    });
    record(db, &plan.id, &measured).await.map_err(cairn)?;
    if let Some(why) = unenforced {
        return Err(Failure::profile(why));
    }

    set_stage(db, &plan.id, Stage::Benchmark)
        .await
        .map_err(cairn)?;
    let mut effective = profile.clone();
    act.declare_capabilities(&mut effective);
    let verbs = cairn_inference::resolve_capabilities(&effective, Some(&inventory)).verbs;
    let kind = verify::benchmark(&effective, &verbs);
    let speeds = benchmark(act, kind, &profile, &api_base, key).await;
    measured.speeds = match speeds {
        Ok(speeds) => speeds,
        Err(failure) => return Err(benchmark_failure(db, plan, failure).await),
    };
    Ok(measured)
}

pub(super) async fn benchmark(
    act: &dyn Act,
    kind: Benchmark,
    profile: &InferenceProfile,
    api_base: &str,
    key: Option<DeploymentApiKey>,
) -> Result<Speeds, Failure> {
    let (api_base, model) = (api_base.to_string(), profile.served_name.clone());
    Ok(match kind {
        Benchmark::Embed => {
            let mut samples = Vec::new();
            for _ in 0..3 {
                samples.push(
                    act.embed(api_base.clone(), model.clone(), key.clone())
                        .await?,
                );
            }
            verify::embed_speeds(&samples).map_err(Failure::profile)?
        }
        Benchmark::Chat => {
            act.chat(api_base.clone(), model.clone(), key.clone())
                .await?;
            let mut samples = Vec::new();
            for _ in 0..3 {
                samples.push(
                    act.chat(api_base.clone(), model.clone(), key.clone())
                        .await?,
                );
            }
            verify::chat_speeds(&samples).map_err(Failure::profile)?
        }
        Benchmark::SystemOne => {
            act.decide(api_base.clone(), model.clone(), key.clone())
                .await?;
            let mut samples = Vec::new();
            for _ in 0..3 {
                samples.push(
                    act.decide(api_base.clone(), model.clone(), key.clone())
                        .await?,
                );
            }
            verify::decide_speeds(&samples).map_err(Failure::profile)?
        }
    })
}

async fn benchmark_failure(db: &LocalDb, plan: &Planned, failure: Failure) -> Failure {
    if failure.cause == FailureCause::Infrastructure {
        return failure;
    }
    match phase(db, &plan.deployment).await {
        Ok(Some(Phase::Failed {
            at_ms,
            reason,
            cause,
            ..
        })) if at_ms >= plan.started_at => Failure {
            reason: format!(
                "{}; its deployment failed meanwhile: {reason}",
                failure.reason
            ),
            cause,
        },
        Ok(Some(Phase::Stopping { since_ms } | Phase::Stopped { since_ms }))
            if since_ms >= plan.started_at =>
        {
            Failure::infrastructure(format!(
                "{}; its deployment was stopped meanwhile, so its engine did not fail on its own",
                failure.reason
            ))
        }
        _ => failure,
    }
}
