use cairn_core::internal::orchestrator::inference_records;
use cairn_core::internal::orchestrator::inference_records::VerificationRow;
use cairn_fleet::models::settings::LoadRow;
use std::collections::{BTreeMap, BTreeSet};

use cairn_common::executor_protocol::StartProgress;
use cairn_inference::control::Phase;
use cairn_inference::metrics::EngineSummary;
use cairn_inference::served::EngineMeasure;
use cairn_inference::{
    AcceleratorFamily, DeploymentId, Engine, InferenceProfile, InferenceProfileId, Inventory,
    MemoryPerMachine, Model,
};

use super::{
    DownloadProgress, LoadableModel, Loading, MachineFacts, PoolMemory, ProfileLoadable, Rates,
    RunningModel, RunningState, FAILED_SHOWN_MS,
};
use cairn_core::internal::fleet::models::requests::{Request, RequestState};
use cairn_core::internal::fleet::models::{ModelsView, PoolView};
use cairn_fleet::pools::PoolKey;

#[doc(hidden)]
pub struct Sources<'a> {
    pub inventory: &'a Inventory,
    pub phases: &'a BTreeMap<DeploymentId, Phase>,
    pub loads: &'a BTreeMap<DeploymentId, Vec<LoadRow>>,
    pub progress: &'a BTreeMap<DeploymentId, StartProgress>,
    pub models: &'a ModelsView,
    pub machines: &'a BTreeMap<String, MachineFacts>,
    pub engines: &'a BTreeMap<DeploymentId, EngineSummary>,
    pub measures: &'a BTreeMap<DeploymentId, EngineMeasure>,
    pub verifications: &'a [VerificationRow],
    pub edited: &'a BTreeSet<String>,
    pub unpromoted: &'a BTreeSet<String>,
    pub regenerable: &'a BTreeSet<String>,
    pub pins: &'a cairn_inference::engine_pins::EnginePins,
    pub reverify: &'a BTreeMap<String, crate::inference_reverify::ReverifyOffer>,
    pub candidates: &'a BTreeSet<String>,
    pub now: i64,
}

fn since(now: i64, at: i64) -> u64 {
    u64::try_from(now.saturating_sub(at)).unwrap_or(0)
}

pub(super) fn same_model(a: &str, b: &str) -> bool {
    a.trim().eq_ignore_ascii_case(b.trim())
}

pub(super) fn engine_label(engine: &Engine) -> String {
    match engine {
        Engine::Container(container) => container.server.label().to_string(),
        Engine::Native(native) => format!("{} (native)", native.server.label()),
        other => other.kind().to_string(),
    }
}

pub(crate) fn server_label(engine: &Engine) -> String {
    match engine {
        Engine::Container(container) => container.server.label().to_string(),
        Engine::Native(native) => native.server.label().to_string(),
        other => other.kind().to_string(),
    }
}

pub(super) struct ModelGroup<'a> {
    pub(super) name: String,
    pub(super) record: Option<&'a Model>,
    pub(super) profiles: Vec<&'a InferenceProfile>,
}

impl Sources<'_> {
    pub(super) fn model_of(&self, deployment: &DeploymentId) -> Option<&InferenceProfile> {
        let record = self.inventory.deployments.get(deployment)?;
        self.inventory.profiles.get(&record.profile)
    }

    pub(super) fn waiting(&self, deployment: &DeploymentId) -> Vec<&Request> {
        self.models
            .requests
            .iter()
            .map(|view| &view.request)
            .filter(|r| &r.deployment == deployment && r.state == RequestState::Waiting)
            .collect()
    }

    pub(super) fn reference_load_ms(&self, deployment: &DeploymentId) -> Option<u64> {
        cairn_fleet::models::settings::reference_load(self.loads.get(deployment)?)?.engine_load_ms()
    }

    pub(super) fn profile_load_ms(&self, profile: &InferenceProfile, pool: &str) -> Option<u64> {
        self.inventory
            .deployments
            .values()
            .filter(|d| d.profile == profile.id)
            .filter(|d| {
                self.pool_of(&d.id)
                    .is_some_and(|p| p.key.to_string() == pool)
            })
            .find_map(|d| self.reference_load_ms(&d.id))
    }

    pub(super) fn footprint(&self, deployment: &DeploymentId) -> BTreeMap<String, u64> {
        let attributed_only = self
            .inventory
            .deployments
            .get(deployment)
            .and_then(|deployment| self.inventory.profiles.get(&deployment.profile))
            .is_some_and(inference_records::requires_attributed_footprint);
        inference_records::last_footprint(self.loads.get(deployment), attributed_only)
    }

    pub(super) fn deployments_of(&self, pool: &PoolView) -> Vec<DeploymentId> {
        let mut ids: BTreeSet<DeploymentId> = self
            .models
            .deployments
            .iter()
            .filter(|placement| placement.pool.as_ref() == Some(&pool.key))
            .map(|placement| placement.deployment.clone())
            .collect();
        ids.extend(pool.residents.iter().map(|r| r.deployment.clone()));
        ids.into_iter()
            .filter(|id| self.inventory.deployments.contains_key(id))
            .collect()
    }

    pub(super) fn pool_of(&self, deployment: &DeploymentId) -> Option<&PoolView> {
        let key = self.models.placement(deployment)?.pool.as_ref()?;
        self.models.pools.iter().find(|pool| &pool.key == key)
    }

    pub(super) fn running(&self, deployment: &DeploymentId) -> Option<RunningModel> {
        let profile = self.model_of(deployment)?;
        let resident = self.models.resident(deployment);
        let waiting = self.waiting(deployment);
        let expected_ms = self.reference_load_ms(deployment);
        let progress = self.progress.get(deployment);
        let loading = |at: i64| Loading {
            elapsed_ms: since(self.now, at),
            expected_ms,
            waiting: waiting.len() as u32,
            step: progress.map(|progress| progress.step),
            download: progress.map(DownloadProgress::of),
        };
        let (state, loading, failed) = match self.phases.get(deployment) {
            Some(Phase::Healthy { .. }) => (RunningState::Ready, None, None),
            Some(Phase::Starting { requested_ms, .. }) => {
                (RunningState::Loading, Some(loading(*requested_ms)), None)
            }
            Some(Phase::Reserving { since_ms, .. }) => {
                (RunningState::Loading, Some(loading(*since_ms)), None)
            }
            Some(Phase::Stopping { .. }) => (RunningState::Stopping, None, None),
            Some(Phase::Failed { at_ms, reason, .. })
                if resident.is_none() && self.now - at_ms < FAILED_SHOWN_MS =>
            {
                (RunningState::Failed, None, Some(reason.clone()))
            }
            _ => {
                let first = resident
                    .map(|r| r.chosen_at)
                    .into_iter()
                    .chain(waiting.iter().map(|r| r.at))
                    .min()?;
                (RunningState::Loading, Some(loading(first)), None)
            }
        };
        let rates = self
            .engines
            .get(deployment)
            .map(|engine| Rates {
                requests_per_min: engine.requests_per_min,
                tokens_per_sec: engine.generated_tokens_per_sec,
            })
            .filter(|rates| rates.requests_per_min.is_some() || rates.tokens_per_sec.is_some());
        Some(RunningModel {
            deployment: deployment.to_string(),
            model: profile.model.name.clone(),
            profile: profile.id.to_string(),
            state,
            pinned: resident.is_some_and(|r| r.pin.is_some()),
            loading,
            failed,
            rates,
        })
    }

    pub(super) fn smallest_machine(&self, pool: &PoolView) -> Option<u64> {
        pool.members
            .iter()
            .filter_map(|m| self.machines.get(m.machine.as_str())?.memory)
            .map(|(total, _)| total)
            .min()
    }

    pub(super) fn size(&self, deployment: &DeploymentId) -> (Option<u64>, Option<u64>, bool) {
        let Some(record) = self.inventory.deployments.get(deployment) else {
            return (None, None, false);
        };
        let need = inference_records::need_of(
            self.inventory,
            record,
            self.loads.get(deployment),
            self.phases.get(deployment),
            |machine| Some(self.machines.get(machine)?.memory?.0),
        );
        let Ok(need) = need else {
            return (None, None, false);
        };
        let whole = (need.per_machine.len() == record.machines.len())
            .then(|| need.per_machine.values().sum());
        (
            whole,
            need.per_machine.values().max().copied(),
            need.predicted().is_some(),
        )
    }

    pub(super) fn declared_size(profile: &InferenceProfile) -> (Option<u64>, Option<u64>) {
        let per_machine = profile.requirements.memory.map(|memory| match memory {
            MemoryPerMachine::Unified { system } => system.0,
            MemoryPerMachine::Discrete { vram, .. } => vram.0,
        });
        (
            per_machine.map(|bytes| bytes * u64::from(profile.requirements.machines)),
            per_machine,
        )
    }

    pub(super) fn fits(
        &self,
        pool: &PoolView,
        profile: &InferenceProfile,
        per_machine: Option<u64>,
    ) -> bool {
        if profile.requirements.machines as usize > pool.members.len() {
            return false;
        }
        match (per_machine, self.smallest_machine(pool)) {
            (Some(needs), Some(has)) => needs <= has,
            _ => true,
        }
    }

    pub(super) fn pool_memory(
        &self,
        pool: &PoolView,
        running: &[RunningModel],
    ) -> Option<PoolMemory> {
        let busy: Vec<&DeploymentId> = running
            .iter()
            .filter(|r| matches!(r.state, RunningState::Ready | RunningState::Loading))
            .filter_map(|r| {
                self.inventory
                    .deployments
                    .get_key_value(&DeploymentId::from(r.deployment.as_str()))
                    .map(|(id, _)| id)
            })
            .collect();
        let mut memory: Option<PoolMemory> = None;
        for member in &pool.members {
            let name = member.machine.as_str();
            let Some(facts) = self.machines.get(name) else {
                continue;
            };
            let Some((total, free)) = facts.memory else {
                continue;
            };
            let used = total.saturating_sub(free);
            let holders: Vec<&&DeploymentId> = busy
                .iter()
                .filter(|id| {
                    self.inventory.deployments[**id]
                        .machines
                        .iter()
                        .any(|m| m.as_str() == name)
                })
                .collect();
            let attributed: Option<u64> = holders
                .iter()
                .map(|id| {
                    match cairn_fleet::model_room::deployment_held(&facts.engines, id.as_str()) {
                        cairn_fleet::model_room::Attributed::Held(bytes) => Some(bytes),
                        _ => None,
                    }
                })
                .sum();
            let model = if holders.is_empty() {
                0
            } else {
                attributed.or(facts.gpu_allocated_bytes).unwrap_or_else(|| {
                    holders
                        .iter()
                        .filter_map(|id| self.footprint(id).get(name).copied())
                        .sum()
                })
            }
            .min(used);
            let sum = memory.get_or_insert(PoolMemory {
                total_bytes: 0,
                model_bytes: 0,
                other_bytes: 0,
                free_bytes: 0,
            });
            sum.total_bytes += total;
            sum.model_bytes += model;
            sum.other_bytes += used - model;
            sum.free_bytes += free;
        }
        memory
    }

    pub(super) fn verification_of(&self, deployment: &DeploymentId) -> Option<&VerificationRow> {
        self.verifications.iter().find(|row| {
            row.deployment == deployment.as_str()
                && row.outcome != crate::inference_verify::CANCELLED
        })
    }

    pub(super) fn model_groups(&self) -> Vec<ModelGroup<'_>> {
        let mut groups: BTreeMap<String, ModelGroup<'_>> = BTreeMap::new();
        for model in self.inventory.models.values() {
            let entry = groups
                .entry(model.name.trim().to_ascii_lowercase())
                .or_insert_with(|| ModelGroup {
                    name: model.name.trim().to_string(),
                    record: None,
                    profiles: Vec::new(),
                });
            entry.name = model.name.trim().to_string();
            entry.record = Some(model);
        }
        for profile in self
            .inventory
            .profiles
            .values()
            .filter(|profile| !self.candidates.contains(profile.id.as_str()))
        {
            groups
                .entry(profile.model.name.trim().to_ascii_lowercase())
                .or_insert_with(|| ModelGroup {
                    name: profile.model.name.trim().to_string(),
                    record: None,
                    profiles: Vec::new(),
                })
                .profiles
                .push(profile);
        }
        groups.into_values().collect()
    }

    pub(super) fn loadable(
        &self,
        pool: &PoolView,
        deployments: &[DeploymentId],
        running: &[RunningModel],
        groups: &[ModelGroup<'_>],
    ) -> Vec<LoadableModel> {
        let mut offered: Vec<LoadableModel> = groups
            .iter()
            .filter(|group| !group.profiles.is_empty())
            .filter(|group| {
                !running
                    .iter()
                    .any(|r| r.state != RunningState::Failed && same_model(&r.model, &group.name))
            })
            .map(|group| self.offer(pool, deployments, group))
            .collect();
        offered.sort_by_key(|offer| (offer.blocked.is_some(), offer.verifies));
        offered
    }

    pub(super) fn family(&self, pool: &PoolView) -> Option<AcceleratorFamily> {
        pool.members
            .iter()
            .find_map(|m| self.machines.get(m.machine.as_str())?.family)
    }

    pub(super) fn verifiable_here<'s>(
        &'s self,
        pool: &PoolView,
        group: &ModelGroup<'_>,
    ) -> Vec<(&'s InferenceProfile, bool)> {
        crate::inference_verify::candidates(
            self.inventory,
            &group.name,
            pool.members.len(),
            self.family(pool),
        )
        .iter()
        .filter(|id| !self.unpromoted.contains(id.as_str()))
        .filter_map(|id| self.inventory.profiles.get(id))
        .filter(|profile| group.profiles.iter().any(|p| p.id == profile.id))
        .map(|profile| {
            let (_, per_machine) = Self::declared_size(profile);
            (profile, self.fits(pool, profile, per_machine))
        })
        .collect()
    }

    #[doc(hidden)]
    pub fn load_verifies(&self, pool: &PoolKey, model: &str) -> Option<Vec<InferenceProfileId>> {
        let pool = self.models.pools.iter().find(|p| &p.key == pool)?;
        let groups = self.model_groups();
        let group = groups.iter().find(|g| same_model(&g.name, model))?;
        if !self.offer(pool, &self.deployments_of(pool), group).verifies {
            return None;
        }
        Some(
            self.verifiable_here(pool, group)
                .into_iter()
                .filter(|(_, fits)| *fits)
                .map(|(profile, _)| profile.id.clone())
                .collect(),
        )
    }

    #[doc(hidden)]
    pub fn run_choice(
        &self,
        pool: &PoolKey,
        model: &str,
        source: Option<&str>,
    ) -> Result<crate::inference_run::RunChoice, String> {
        use crate::inference_run::RunChoice;
        let pool = self
            .models
            .pools
            .iter()
            .find(|p| &p.key == pool)
            .ok_or_else(|| format!("pool {pool} is not a detected inference pool"))?;
        let groups = self.model_groups();
        let Some(group) = groups.iter().find(|g| same_model(&g.name, model)) else {
            return Ok(RunChoice::Generate);
        };
        let built_from = |profile: &InferenceProfile| {
            source.is_none_or(|repo| {
                profile
                    .model
                    .weights
                    .iter()
                    .any(|weights| weights.repo.eq_ignore_ascii_case(repo))
            })
        };
        let group = &ModelGroup {
            name: group.name.clone(),
            record: group.record,
            profiles: group
                .profiles
                .iter()
                .copied()
                .filter(|profile| built_from(profile))
                .collect(),
        };
        if group.profiles.is_empty() {
            return Ok(RunChoice::Generate);
        }
        let passed_here = |profile: &str| {
            self.verifications.iter().any(|row| {
                row.profile == profile && row.pool == pool.key.as_str() && row.outcome == "passed"
            })
        };
        let offer = self.offer(pool, &self.deployments_of(pool), group);
        if let (Some(profile), None, false) = (&offer.profile, &offer.blocked, offer.verifies) {
            if passed_here(profile) {
                return Ok(RunChoice::Load {
                    profile: profile.clone(),
                });
            }
        }
        let verified = self
            .verifiable_here(pool, group)
            .into_iter()
            .filter(|(_, fits)| *fits)
            .find(|(profile, _)| passed_here(profile.id.as_str()));
        Ok(match verified {
            Some((profile, _)) => RunChoice::Materialize {
                profile: profile.id.to_string(),
            },
            None => RunChoice::Generate,
        })
    }

    #[doc(hidden)]
    pub fn ready_lines(&self, model: &str, source: Option<&str>) -> Vec<(String, Option<String>)> {
        use crate::inference_run::RunChoice;
        self.models
            .pools
            .iter()
            .map(|pool| {
                let line = match self.run_choice(&pool.key, model, source) {
                    Ok(RunChoice::Load { profile } | RunChoice::Materialize { profile }) => self
                        .inventory
                        .profiles
                        .get(&InferenceProfileId::from(profile.as_str()))
                        .map(|profile| self.profile_line(pool, profile)),
                    _ => None,
                };
                (pool.key.to_string(), line)
            })
            .collect()
    }

    pub(super) fn profile_line(&self, pool: &PoolView, profile: &InferenceProfile) -> String {
        let memory = self
            .profile_fit(profile)
            .into_iter()
            .find(|fit| fit.pool == pool.key.as_str())
            .and_then(|fit| fit.memory_bytes)
            .or(Self::declared_size(profile).0);
        [
            memory.map(crate::inference_options::gib),
            profile.quantization.clone(),
            Some(engine_label(&profile.engine)),
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(" · ")
    }

    pub(super) fn profile_offer(
        &self,
        pool: &PoolView,
        model: &str,
        profile: &InferenceProfile,
    ) -> ProfileLoadable {
        let group = ModelGroup {
            name: model.to_string(),
            record: None,
            profiles: vec![profile],
        };
        let offer = self.offer(pool, &self.deployments_of(pool), &group);
        ProfileLoadable {
            pool: pool.key.to_string(),
            blocked: if self.unpromoted.contains(profile.id.as_str()) {
                Some("generated draft is not promoted: it needs a passing verification".into())
            } else {
                offer.blocked
            },
            verifies: offer.verifies,
        }
    }

    #[doc(hidden)]
    pub fn exact_load(
        &self,
        pool: &PoolKey,
        model: &str,
        profile: &str,
    ) -> Result<Option<Vec<InferenceProfileId>>, String> {
        let pool = self
            .models
            .pools
            .iter()
            .find(|p| &p.key == pool)
            .ok_or("unknown inference pool")?;
        let profile = self
            .inventory
            .profiles
            .get(&InferenceProfileId::from(profile))
            .ok_or("unknown inference profile")?;
        if !same_model(&profile.model.name, model) {
            return Err("profile does not serve the selected model".into());
        }
        let offer = self.profile_offer(pool, model, profile);
        if let Some(why) = offer.blocked {
            return Err(why);
        }
        Ok(offer.verifies.then(|| vec![profile.id.clone()]))
    }

    pub(super) fn offer(
        &self,
        pool: &PoolView,
        deployments: &[DeploymentId],
        group: &ModelGroup<'_>,
    ) -> LoadableModel {
        let mut here: Vec<(&InferenceProfile, Option<u64>, Option<String>)> = deployments
            .iter()
            .filter_map(|id| Some((id, self.model_of(id)?)))
            .filter(|(_, profile)| group.profiles.iter().any(|p| p.id == profile.id))
            .filter(|(_, profile)| !self.unpromoted.contains(profile.id.as_str()))
            .filter(|(_, profile)| !self.edited.contains(profile.id.as_str()))
            .map(|(id, profile)| {
                let (size, per_machine, _) = self.size(id);
                let blocked = if !self.fits(pool, profile, per_machine) {
                    Some("won't fit".to_string())
                } else {
                    match self.verification_of(id).map(|row| row.outcome.as_str()) {
                        Some("running") => Some("verifying".to_string()),
                        Some("passed") | None => None,
                        Some(_) => Some("failed verify".to_string()),
                    }
                };
                (profile, size, blocked)
            })
            .collect();
        here.sort_by_key(|(_, _, blocked)| blocked.is_some());
        match here.into_iter().next() {
            Some((profile, size, blocked)) => LoadableModel {
                model: group.name.clone(),
                profile: Some(profile.id.to_string()),
                size_bytes: size,
                blocked,
                verifies: false,
            },
            None => self.unverified(pool, group),
        }
    }

    pub(super) fn unverified(&self, pool: &PoolView, group: &ModelGroup<'_>) -> LoadableModel {
        let verifiable = self.verifiable_here(pool, group);
        let (profile, verifies) = match verifiable.iter().find(|(_, fits)| *fits) {
            Some((profile, _)) => (Some(*profile), true),
            None => (verifiable.first().map(|(profile, _)| *profile), false),
        };
        LoadableModel {
            model: group.name.clone(),
            profile: profile.map(|p| p.id.to_string()),
            size_bytes: profile.and_then(|p| Self::declared_size(p).0),
            blocked: match (verifies, profile) {
                (true, _) => None,
                (false, Some(_)) => Some("won't fit".to_string()),
                (false, None) => Some(self.not_here(pool, group)),
            },
            verifies,
        }
    }

    pub(super) fn not_here(&self, pool: &PoolView, group: &ModelGroup<'_>) -> String {
        let members: BTreeSet<&str> = pool.members.iter().map(|m| m.machine.as_str()).collect();
        for placement in self
            .models
            .deployments
            .iter()
            .filter(|placement| same_model(&placement.model, &group.name))
        {
            let Some(record) = self.inventory.deployments.get(&placement.deployment) else {
                continue;
            };
            let machines: Vec<&str> = record.machines.iter().map(|m| m.as_str()).collect();
            if machines.len() > 1
                && machines.iter().any(|m| members.contains(m))
                && !machines.iter().all(|m| members.contains(m))
            {
                return format!("needs {} link", machines.join("+"));
            }
        }
        let size = pool.members.len() as u32;
        if let Some(fewest) = group
            .profiles
            .iter()
            .map(|profile| profile.requirements.machines)
            .min()
            .filter(|fewest| *fewest > size)
        {
            return format!("needs ×{fewest}");
        }
        "no deployment here".to_string()
    }
}
