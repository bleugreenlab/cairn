use cairn_fleet::models::settings::LoadRow;
use std::collections::{BTreeMap, BTreeSet};

use cairn_inference::served::{self, EngineMeasure};
use cairn_inference::{DeploymentId, Engine, InferenceProfile};
use cairn_models::types::catalog::Modality;

use super::sources::{engine_label, same_model, ModelGroup};
use super::Sources;
use super::{
    provenance, InferenceLink, InferenceMachine, InferenceModel, InferenceOverview, InferencePool,
    ModelFacts, ModelProfile, ProfileFit, RunningConfig, RunningDetail, RunningModel, RunningState,
    UnloadIdle,
};
use cairn_core::internal::fleet::models::settings::SettingOrigin;
use cairn_core::internal::fleet::models::PoolView;

impl Sources<'_> {
    pub(super) fn model_blocked(&self, group: &ModelGroup<'_>) -> Option<String> {
        let placements: Vec<_> = self
            .models
            .deployments
            .iter()
            .filter(|placement| same_model(&placement.model, &group.name))
            .collect();
        if placements.iter().any(|placement| {
            placement.pool.is_some() || self.models.resident(&placement.deployment).is_some()
        }) {
            return None;
        }
        let placement = placements.first()?;
        let pooled = |machine: &str| {
            self.models
                .pools
                .iter()
                .any(|pool| pool.members.iter().any(|m| m.machine == machine))
        };
        let machines: Vec<&str> = self
            .inventory
            .deployments
            .get(&placement.deployment)
            .map(|record| record.machines.iter().map(|m| m.as_str()).collect())
            .unwrap_or_default();
        Some(match machines.iter().find(|machine| !pooled(machine)) {
            Some(machine) => format!("{machine} is in no pool"),
            None if machines.len() > 1 => format!("no link between {}", machines.join(" and ")),
            None => placement
                .refused
                .clone()
                .unwrap_or_else(|| "cannot run now".to_string()),
        })
    }

    pub(super) fn profile_fit(&self, profile: &InferenceProfile) -> Vec<ProfileFit> {
        let mut fits: BTreeMap<String, ProfileFit> = BTreeMap::new();
        for row in self.verifications.iter().filter(|row| {
            row.profile == profile.id.as_str() && row.outcome != crate::inference_verify::CANCELLED
        }) {
            if fits.contains_key(&row.pool) {
                continue;
            }
            let passed = row.outcome == "passed";
            fits.insert(
                row.pool.clone(),
                ProfileFit {
                    pool: row.pool.clone(),
                    fits: true,
                    memory_bytes: row
                        .footprint_evidence(Some(profile))
                        .filter(|_| passed)
                        .map(|footprint| footprint.values().sum()),
                    peak_bytes: row
                        .measured_load(self.loads.get(&DeploymentId::from(row.deployment.as_str())))
                        .and_then(LoadRow::peak_evidence)
                        .filter(|_| passed)
                        .map(|peak| peak.values().sum()),
                    load_ms: row
                        .timing
                        .as_ref()
                        .and_then(|timing| timing.engine_load_ms)
                        .or_else(|| self.profile_load_ms(profile, &row.pool))
                        .filter(|_| passed),
                    decode_tokens_per_sec: row.decode_tps.or(row.embed_tps).filter(|_| passed),
                    first_token_ms: row
                        .ttft_ms
                        .filter(|_| passed)
                        .and_then(|ms| u64::try_from(ms).ok()),
                    verified_at: row.finished_at.filter(|_| passed),
                    failed: (row.outcome == "failed")
                        .then(|| row.reason.clone().unwrap_or_else(|| "failed".to_string())),
                    verifying: row.outcome == "running",
                    predicted: false,
                },
            );
        }
        for id in self
            .inventory
            .deployments
            .values()
            .filter(|d| d.profile == profile.id)
            .map(|d| &d.id)
        {
            let Some(pool) = self.pool_of(id) else {
                continue;
            };
            let key = pool.key.to_string();
            if fits.contains_key(&key) {
                continue;
            }
            let (size, per_machine, predicted) = self.size(id);
            let fits_here = self.fits(pool, profile, per_machine);
            let loads = self.loads.get(id).filter(|loads| !loads.is_empty());
            if loads.is_none() && fits_here && !predicted {
                continue;
            }
            fits.insert(
                key.clone(),
                ProfileFit {
                    pool: key,
                    fits: fits_here,
                    memory_bytes: {
                        let settled = self.footprint(id);
                        if settled.is_empty() {
                            size
                        } else {
                            Some(settled.values().sum())
                        }
                    },
                    peak_bytes: loads
                        .into_iter()
                        .flatten()
                        .find_map(LoadRow::peak_evidence)
                        .map(|peak| peak.values().sum()),
                    load_ms: self.reference_load_ms(id),
                    decode_tokens_per_sec: None,
                    first_token_ms: None,
                    verified_at: None,
                    failed: loads
                        .and_then(|loads| loads.first())
                        .filter(|load| !load.healthy)
                        .and_then(|load| load.reason.clone()),
                    verifying: false,
                    predicted,
                },
            );
        }
        fits.into_values().collect()
    }

    pub(super) fn pool(&self, pool: &PoolView, groups: &[ModelGroup<'_>]) -> InferencePool {
        let deployments = self.deployments_of(pool);
        let running: Vec<RunningModel> = deployments
            .iter()
            .filter_map(|id| self.running(id))
            .collect();
        let loadable = self.loadable(pool, &deployments, &running, groups);
        let link = match (pool.members.as_slice(), pool.rate_gbps) {
            ([a, b], Some(gbps)) => Some(InferenceLink {
                machines: [a.machine.clone(), b.machine.clone()],
                bytes_per_sec: u64::from(gbps) * 1_000_000_000 / 8,
            }),
            _ => None,
        };
        InferencePool {
            id: pool.key.to_string(),
            machines: pool
                .members
                .iter()
                .map(|member| {
                    let facts = self.machines.get(member.machine.as_str());
                    InferenceMachine {
                        name: member.machine.clone(),
                        gpu: facts.and_then(|f| f.gpu.clone()),
                        memory_bytes: facts.and_then(|f| f.memory).map(|(total, _)| total),
                    }
                })
                .collect(),
            link,
            memory: self.pool_memory(pool, &running),
            running,
            warm: pool.warm_model.clone(),
            loadable,
            unload_idle: UnloadIdle {
                secs: pool.settings.idle.secs,
                auto: !matches!(pool.settings.idle.origin, SettingOrigin::Operator),
            },
        }
    }

    pub(super) fn model_list(
        &self,
        groups: &[ModelGroup<'_>],
        running: &[RunningModel],
    ) -> Vec<InferenceModel> {
        let in_use: BTreeSet<&str> = running
            .iter()
            .filter(|r| matches!(r.state, RunningState::Ready | RunningState::Loading))
            .map(|r| r.profile.as_str())
            .collect();
        groups
            .iter()
            .map(|group| {
                let facts = group.record.map(|model| &model.facts);
                let modalities = served::merge_modalities(group.profiles.iter().map(|profile| {
                    served::resolve_capabilities(profile, Some(self.inventory)).modalities
                }))
                .or_else(|| facts.and_then(|facts| facts.modalities.clone()))
                .unwrap_or_else(|| cairn_models::types::catalog::Modalities {
                    input: vec![Modality::Text],
                    output: vec![Modality::Text],
                });
                let measured_context = group
                    .profiles
                    .iter()
                    .flat_map(|profile| {
                        self.inventory
                            .deployments
                            .values()
                            .filter(move |d| d.profile == profile.id)
                    })
                    .filter_map(|d| self.measures.get(&d.id)?.context_length())
                    .max();
                InferenceModel {
                    maker: group
                        .name
                        .split_once('/')
                        .map(|(maker, _)| maker.to_string()),
                    name: group.name.clone(),
                    facts: ModelFacts {
                        inputs: modalities.input,
                        outputs: modalities.output,
                        parameters: facts.and_then(|f| f.parameters),
                        context_tokens: facts.and_then(|f| f.context).or(measured_context),
                    },
                    profiles: group
                        .profiles
                        .iter()
                        .map(|profile| ModelProfile {
                            id: profile.id.to_string(),
                            quantization: profile.quantization.clone(),
                            engine: engine_label(&profile.engine),
                            machines: profile.requirements.machines,
                            origin: profile.origin.label().to_string(),
                            provenance: provenance(&profile.origin),
                            in_use: in_use.contains(profile.id.as_str()),
                            verifiable: profile.engine.is_runnable_form(),
                            edited: self.edited.contains(profile.id.as_str()),
                            regenerable: self.regenerable.contains(profile.id.as_str()),
                            behind_pin: self.pins.lag(profile),
                            reverify: self.reverify.get(profile.id.as_str()).cloned(),
                            fit: self.profile_fit(profile),
                            loadable: self
                                .models
                                .pools
                                .iter()
                                .map(|pool| self.profile_offer(pool, &group.name, profile))
                                .collect(),
                        })
                        .collect(),
                    blocked: self.model_blocked(group),
                    generations: Vec::new(),
                }
            })
            .collect()
    }

    #[doc(hidden)]
    pub fn overview(&self) -> InferenceOverview {
        let groups = self.model_groups();
        let pools: Vec<InferencePool> = self
            .models
            .pools
            .iter()
            .map(|pool| self.pool(pool, &groups))
            .collect();
        let running: Vec<RunningModel> = pools
            .iter()
            .flat_map(|pool| pool.running.iter().cloned())
            .collect();
        InferenceOverview {
            models: self.model_list(&groups, &running),
            pools,
        }
    }

    #[doc(hidden)]
    pub fn running_detail(&self, deployment: &DeploymentId) -> Option<RunningDetail> {
        let record = self.inventory.deployments.get(deployment)?;
        let profile = self.inventory.profiles.get(&record.profile)?;
        let measure = self.measures.get(deployment);
        let runs = match &profile.engine {
            Engine::Container(container) => Some(container.image.clone()),
            Engine::Native(native) => Some(format!(
                "{} {} ({})",
                native.server.label(),
                native.artifact.version,
                native.artifact.url
            )),
            Engine::Command { description, .. } => description.clone(),
        };
        Some(RunningDetail {
            deployment: deployment.to_string(),
            model: profile.model.name.clone(),
            metrics: self.engines.get(deployment).copied(),
            config: RunningConfig {
                profile: profile.id.to_string(),
                engine: profile.engine.kind().to_string(),
                runs,
                context_tokens: measure.and_then(EngineMeasure::context_length),
                kv_cache_tokens: measure.and_then(|m| m.kv_cache_tokens),
                machines: record.machines.iter().map(ToString::to_string).collect(),
                port: record.api_port,
            },
        })
    }
}
