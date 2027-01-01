use std::collections::{BTreeMap, BTreeSet};

use cairn_common::executor_protocol::MachineRole;
use cairn_inference::control::Phase;
use cairn_inference::{DeploymentId, Inventory};
use cairn_models_types::catalog::VerbKind;
use serde::{Deserialize, Serialize};

use super::pins::verification_holding;
use super::requests::{Hold, HoldCause, Request, RequestId, RequestState, Wait};
use super::settings::{relative, EffectiveSettings, Ms};
use crate::pools::{Pool, PoolKey};

pub const RESTOP_AFTER_MS: Ms = 60_000;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Acquirable {
    pub deployment: DeploymentId,
    pub model: String,
    pub machines: BTreeSet<String>,
    pub head: String,
    pub pool: Option<PoolKey>,
    pub refused: Option<String>,
    pub verbs: BTreeSet<VerbKind>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reserved_for: Option<String>,
    pub standby: bool,
}

impl Acquirable {
    fn overlaps(&self, machines: &BTreeSet<String>) -> bool {
        !self.machines.is_disjoint(machines)
    }

    pub fn open_to(&self, requester: &str) -> bool {
        self.reserved_for
            .as_deref()
            .is_none_or(|reserved| reserved == requester)
    }
}

pub fn catalog(
    inventory: &Inventory,
    pools: &[Pool],
    roles: &BTreeMap<String, MachineRole>,
) -> BTreeMap<DeploymentId, Acquirable> {
    inventory
        .deployments
        .values()
        .map(|deployment| {
            let machines: BTreeSet<String> = deployment
                .machines
                .iter()
                .map(|machine| machine.as_str().to_string())
                .collect();
            let profile = inventory.profiles.get(&deployment.profile);
            let model = profile
                .map(|profile| profile.model.name.to_string())
                .unwrap_or_else(|| deployment.profile.to_string());
            let pool = pools
                .iter()
                .find(|pool| !machines.is_empty() && machines.iter().all(|m| pool.has(m)));
            let refused = match profile {
                None => Some(format!("its profile {} is missing", deployment.profile)),
                Some(profile) if profile.requirements.machines as usize != machines.len() => {
                    Some(format!(
                        "its profile runs on {} machines and the deployment names {}",
                        profile.requirements.machines,
                        machines.len()
                    ))
                }
                Some(_) => machines
                    .iter()
                    .find_map(|machine| {
                        roles
                            .get(machine)
                            .filter(|role| !role.runs_inference_deployments())
                            .map(|role| (machine, role))
                    })
                    .map(|(machine, role)| {
                        format!(
                            "{machine} is {}, so it runs no inference deployment",
                            role.label()
                        )
                    })
                    .or_else(|| match pool {
                        Some(_) => None,
                        None if machines.len() > 1 => Some(format!(
                            "no fast link joins {}, so they are not one pool",
                            machines.iter().cloned().collect::<Vec<_>>().join(" and ")
                        )),
                        None => Some(format!(
                            "{} is in no detected pool: it is not attached or reports no GPU",
                            machines.iter().next().cloned().unwrap_or_default()
                        )),
                    }),
            };
            let acquirable = Acquirable {
                deployment: deployment.id.clone(),
                model,
                machines,
                head: deployment.head.as_str().to_string(),
                pool: refused
                    .is_none()
                    .then(|| pool.map(|p| p.key.clone()))
                    .flatten(),
                refused,
                verbs: profile
                    .map(|profile| {
                        cairn_inference::resolve_capabilities(profile, Some(inventory)).verbs
                    })
                    .unwrap_or_default(),
                reserved_for: None,
                standby: deployment.standby,
            };
            (deployment.id.clone(), acquirable)
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum Why {
    Adopted,
    Requested {
        request: RequestId,
        requester: String,
    },
    Pinned {
        holder: String,
    },
    PinReleased {
        holder: String,
    },
    Warm {
        idle_since: Ms,
    },
    Started {
        by: String,
    },
}

impl Why {
    pub fn describe(&self, since: Ms, now: Ms) -> String {
        let when = relative(since, now);
        match self {
            Self::Adopted => format!("adopted as it was running when placement started, {when}"),
            Self::Requested { request, requester } => {
                format!("{requester} requested it (request #{request}) {when}")
            }
            Self::Pinned { holder } => format!("pinned by {holder} {when}"),
            Self::PinReleased { holder } => {
                format!("kept when {holder}'s pin on it was released {when}")
            }
            Self::Warm { idle_since } => format!(
                "the pool's warm model, placed {when}: no batch work on the pool since {}",
                relative(*idle_since, now)
            ),
            Self::Started { by } => format!("started by {by} {when}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Resident {
    pub deployment: DeploymentId,
    pub model: String,
    pub pool: PoolKey,
    pub machines: BTreeSet<String>,
    pub chosen_at: Ms,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loading_since: Option<Ms>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub healthy_since: Option<Ms>,
    pub why: Why,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restarted: Option<Restart>,
}

impl Resident {
    pub fn chosen(acquirable: &Acquirable, pool: PoolKey, why: Why, now: Ms) -> Self {
        Self {
            deployment: acquirable.deployment.clone(),
            model: acquirable.model.clone(),
            pool,
            machines: acquirable.machines.clone(),
            chosen_at: now,
            loading_since: None,
            healthy_since: None,
            why,
            restarted: None,
        }
    }

    pub fn failure_behind(&self, at_ms: Ms, pin: Option<&Pin>) -> bool {
        let since = pin.map_or(self.chosen_at, |pin| pin.at.max(self.chosen_at));
        at_ms < since
            || self
                .restarted
                .as_ref()
                .is_some_and(|restart| at_ms <= restart.failed_at)
    }

    pub fn restart(&mut self, failed_at: Ms, reason: &str, by: Option<String>, now: Ms) {
        self.loading_since = None;
        self.healthy_since = None;
        self.restarted = Some(Restart {
            at: now,
            failed_at,
            reason: reason.to_string(),
            by,
        });
    }

    fn current_failure<'p>(
        &self,
        phase: Option<&'p Phase>,
        pin: Option<&Pin>,
    ) -> Option<(Ms, &'p str, bool)> {
        match phase {
            Some(Phase::Failed {
                at_ms,
                reason,
                was_healthy,
                ..
            }) if !self.failure_behind(*at_ms, pin) => Some((*at_ms, reason, *was_healthy)),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Restart {
    pub at: Ms,
    pub failed_at: Ms,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<String>,
}

impl Restart {
    pub fn describe(&self, now: Ms) -> String {
        let when = relative(self.at, now);
        let failed = relative(self.failed_at, now);
        match &self.by {
            None => format!(
                "restarted by placement {when}: its engine failed {failed} after it had been healthy ({})",
                self.reason
            ),
            Some(by) => format!(
                "started again by {by} {when} after it failed {failed} ({})",
                self.reason
            ),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum Left {
    Evicted { machines: Vec<String> },
    Displaced { by: DeploymentId },
    LoadFailed { reason: String },
    Lost { reason: String },
    Stopped { by: String },
    Removed,
    MachineLeased { machines: Vec<String> },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Departure {
    pub deployment: DeploymentId,
    pub model: String,
    pub pool: PoolKey,
    pub at: Ms,
    pub why: Left,
}

impl Departure {
    pub fn of(resident: &Resident, why: Left, at: Ms) -> Self {
        Self {
            deployment: resident.deployment.clone(),
            model: resident.model.clone(),
            pool: resident.pool.clone(),
            at,
            why,
        }
    }

    pub fn describe(&self, now: Ms) -> String {
        let when = relative(self.at, now);
        let model = &self.model;
        match &self.why {
            Left::Evicted { machines } => format!(
                "{model} was evicted {when}: work was refused for the room it held on {} while it was idle",
                machines.join(" and ")
            ),
            Left::Displaced { by } => format!("{model} gave its machines to {by} {when}"),
            Left::LoadFailed { reason } => format!("{model} failed to load {when}: {reason}"),
            Left::Lost { reason } => format!(
                "{model}'s engine failed {when} after it had been healthy, and nothing held it to start again: {reason}"
            ),
            Left::Stopped { by } => format!("{model} was stopped by {by} {when}"),
            Left::Removed => format!("{model}'s deployment left the inventory {when}"),
            Left::MachineLeased { machines } => format!(
                "{model} was evicted {when}: {} {} leased whole to one holder",
                machines.join(" and "),
                if machines.len() == 1 { "was" } else { "were" }
            ),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Pin {
    pub holder: String,
    pub at: Ms,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Preference {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warm_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_override_secs: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolClock {
    pub last_work_at: Ms,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warm_failed_at: Option<Ms>,
}

impl PoolClock {
    pub fn idle_since(&self) -> Ms {
        self.warm_failed_at
            .map_or(self.last_work_at, |failed| failed.max(self.last_work_at))
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Activity {
    pub running: BTreeSet<String>,
    pub refused: BTreeSet<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct State {
    pub residents: BTreeMap<DeploymentId, Resident>,
    pub clocks: BTreeMap<PoolKey, PoolClock>,
    pub released: BTreeSet<DeploymentId>,
}

pub fn stalled(
    pins: &BTreeMap<DeploymentId, Pin>,
    phases: &BTreeMap<DeploymentId, Phase>,
    residents: &BTreeMap<DeploymentId, Resident>,
) -> BTreeMap<DeploymentId, String> {
    pins.iter()
        .filter_map(|(id, pin)| match phases.get(id) {
            Some(Phase::Failed {
                at_ms,
                reason,
                was_healthy: false,
                ..
            }) => {
                let behind = residents
                    .get(id)
                    .map_or(*at_ms < pin.at, |r| r.failure_behind(*at_ms, Some(pin)));
                (!behind).then(|| (id.clone(), reason.clone()))
            }
            _ => None,
        })
        .collect()
}

fn adopted(acquirable: &Acquirable, phase: &Phase, now: Ms) -> Resident {
    let pool = acquirable
        .pool
        .clone()
        .unwrap_or_else(|| PoolKey::of(acquirable.machines.iter().map(String::as_str)));
    let mut resident = Resident::chosen(acquirable, pool, Why::Adopted, now);
    match phase {
        Phase::Healthy { .. } => resident.healthy_since = Some(now),
        Phase::Starting { since_ms, .. } => resident.loading_since = Some(*since_ms),
        _ => {}
    }
    resident
}

#[derive(Debug, Clone, Copy)]
pub struct Memory<'a> {
    pub needs: &'a BTreeMap<DeploymentId, BTreeMap<String, u64>>,
    pub capacity: &'a BTreeMap<String, u64>,
}

fn gib(bytes: u64) -> String {
    format!("{:.1} GiB", bytes as f64 / (1u64 << 30) as f64)
}

impl Memory<'_> {
    fn need(&self, id: &DeploymentId, machine: &str) -> Option<u64> {
        self.needs.get(id)?.get(machine).copied()
    }

    pub fn beside(
        &self,
        id: &DeploymentId,
        machines: &BTreeSet<String>,
        others: &[(&DeploymentId, &BTreeSet<String>)],
    ) -> Result<(), String> {
        let mut short = Vec::new();
        for machine in machines {
            let there: Vec<&DeploymentId> = others
                .iter()
                .filter(|(other, on)| *other != id && on.contains(machine))
                .map(|(other, _)| *other)
                .collect();
            if there.is_empty() {
                continue;
            }
            let names = there
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ");
            let Some(capacity) = self.capacity.get(machine.as_str()).copied() else {
                short.push(format!(
                    "{machine} has not reported how much of its memory models may take, so {id} is not placed beside {names} there"
                ));
                continue;
            };
            let Some(need) = self.need(id, machine) else {
                short.push(format!(
                    "{id}'s need on {machine} is unknown, so it is not placed beside {names} there"
                ));
                continue;
            };
            let mut held = 0u64;
            let mut unknown = Vec::new();
            for other in &there {
                match self.need(other, machine) {
                    Some(bytes) => held = held.saturating_add(bytes),
                    None => unknown.push(other.to_string()),
                }
            }
            if !unknown.is_empty() {
                short.push(format!(
                    "what {} holds on {machine} is unknown, so {id} is not placed beside it",
                    unknown.join(", ")
                ));
            } else if need.saturating_add(held) > capacity {
                short.push(format!(
                    "on {machine} {id} needs {} beside {names} holding {}, more than the {} models may take there",
                    gib(need),
                    gib(held),
                    gib(capacity)
                ));
            }
        }
        if short.is_empty() {
            Ok(())
        } else {
            Err(short.join("; "))
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Input<'a> {
    pub now: Ms,
    pub pools: &'a [Pool],
    pub catalog: &'a BTreeMap<DeploymentId, Acquirable>,
    pub phases: &'a BTreeMap<DeploymentId, Phase>,
    pub waiting: &'a [Request],
    pub demand: &'a BTreeMap<DeploymentId, Ms>,
    pub pins: &'a BTreeMap<DeploymentId, Pin>,
    pub preferences: &'a BTreeMap<PoolKey, Preference>,
    pub settings: &'a BTreeMap<PoolKey, EffectiveSettings>,
    pub activity: &'a Activity,
    pub memory: Memory<'a>,
    pub held: &'a BTreeSet<String>,
}

impl Input<'_> {
    pub fn settings_of(&self, pool: &PoolKey) -> EffectiveSettings {
        self.settings.get(pool).copied().unwrap_or_default()
    }

    fn phase(&self, id: &DeploymentId) -> Option<&Phase> {
        self.phases.get(id)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Plan {
    pub state: State,
    pub settled: Vec<(RequestId, RequestState)>,
    pub waits: BTreeMap<RequestId, Wait>,
    pub departures: Vec<Departure>,
    pub stops: Vec<DeploymentId>,
    pub starts: Vec<DeploymentId>,
    pub holds: BTreeMap<DeploymentId, Option<Hold>>,
    pub evictable_at: BTreeMap<DeploymentId, Option<Ms>>,
    pub withheld: BTreeMap<DeploymentId, String>,
}

struct Pass<'a> {
    input: Input<'a>,
    wanted: BTreeMap<DeploymentId, u32>,
}

impl Pass<'_> {
    fn hold(&self, resident: &Resident) -> Option<Hold> {
        let id = &resident.deployment;
        let hold = |because, until| {
            Some(Hold {
                deployment: id.clone(),
                model: resident.model.clone(),
                because,
                until,
            })
        };
        if let Some(pin) = self.input.pins.get(id) {
            return hold(
                HoldCause::Pinned {
                    holder: pin.holder.clone(),
                },
                None,
            );
        }
        if let Some(&requests) = self.wanted.get(id) {
            return hold(HoldCause::Wanted { requests }, None);
        }
        let settings = self.input.settings_of(&resident.pool);
        let Some(healthy_since) = resident.healthy_since else {
            return match resident.loading_since {
                Some(since) => hold(HoldCause::Loading, Some(since + settings.load_bound.ms())),
                None => None,
            };
        };
        let residency_end = healthy_since + settings.min_residency.ms();
        let idle_since = self
            .input
            .demand
            .get(id)
            .copied()
            .map_or(healthy_since, |d| d.max(healthy_since));
        let idle_end = idle_since + settings.idle.ms();
        let (because, until) = if residency_end >= idle_end {
            (HoldCause::Residency, residency_end)
        } else {
            (HoldCause::RecentRequest, idle_end)
        };
        (until > self.input.now).then(|| Hold {
            deployment: id.clone(),
            model: resident.model.clone(),
            because,
            until: Some(until),
        })
    }

    fn evictable_at(&self, resident: &Resident) -> Option<Ms> {
        let id = &resident.deployment;
        if self.input.pins.contains_key(id) || self.wanted.contains_key(id) {
            return None;
        }
        let settings = self.input.settings_of(&resident.pool);
        let Some(healthy_since) = resident.healthy_since else {
            return match resident.loading_since {
                Some(since) => {
                    let bound = since + settings.load_bound.ms();
                    (bound <= self.input.now).then_some(bound)
                }
                None => Some(resident.chosen_at),
            };
        };
        let residency_end = healthy_since + settings.min_residency.ms();
        let idle_since = self
            .input
            .demand
            .get(id)
            .copied()
            .map_or(healthy_since, |d| d.max(healthy_since));
        Some(residency_end.max(idle_since + settings.idle.ms()))
    }

    fn holds<'r>(&self, residents: impl IntoIterator<Item = &'r Resident>) -> Vec<Hold> {
        residents
            .into_iter()
            .filter_map(|resident| self.hold(resident))
            .collect()
    }
}

fn overlapping(
    residents: &BTreeMap<DeploymentId, Resident>,
    machines: &BTreeSet<String>,
) -> Vec<DeploymentId> {
    residents
        .values()
        .filter(|resident| !resident.machines.is_disjoint(machines))
        .map(|resident| resident.deployment.clone())
        .collect()
}

fn idlest_first(pass: &Pass<'_>, resident: &Resident) -> (Ms, Ms, DeploymentId) {
    (
        pass.evictable_at(resident).unwrap_or(Ms::MAX),
        resident.chosen_at,
        resident.deployment.clone(),
    )
}

pub fn verifying_on<'r, 'h>(
    id: &DeploymentId,
    machines: &BTreeSet<String>,
    residents: &'r BTreeMap<DeploymentId, Resident>,
    holder: impl Fn(&DeploymentId) -> Option<&'h str>,
) -> Option<(&'r Resident, &'h str)> {
    residents
        .values()
        .filter(|r| &r.deployment != id && !r.machines.is_disjoint(machines))
        .find_map(|r| Some((r, verification_holding(holder(&r.deployment)?)?)))
}

fn displaced(
    pass: &Pass<'_>,
    residents: &BTreeMap<DeploymentId, Resident>,
    acquirable: &Acquirable,
    may_go: impl Fn(&Resident) -> bool,
) -> Option<Vec<DeploymentId>> {
    let id = &acquirable.deployment;
    // WHY: a load beside a verification changes the speed and peak memory it is measuring.
    if verifying_on(id, &acquirable.machines, residents, |other| {
        pass.input.pins.get(other).map(|pin| pin.holder.as_str())
    })
    .is_some()
    {
        return None;
    }
    let mut staying: Vec<&Resident> = residents
        .values()
        .filter(|r| &r.deployment != id && !r.machines.is_disjoint(&acquirable.machines))
        .collect();
    let fits = |staying: &[&Resident]| {
        let others: Vec<(&DeploymentId, &BTreeSet<String>)> = staying
            .iter()
            .map(|r| (&r.deployment, &r.machines))
            .collect();
        pass.input
            .memory
            .beside(id, &acquirable.machines, &others)
            .is_ok()
    };
    if fits(&staying) {
        return Some(Vec::new());
    }
    let mut candidates: Vec<&Resident> = staying.iter().copied().filter(|r| may_go(r)).collect();
    candidates.sort_by_key(|r| idlest_first(pass, r));
    let mut gone = Vec::new();
    for candidate in candidates {
        staying.retain(|r| r.deployment != candidate.deployment);
        gone.push(candidate.deployment.clone());
        if fits(&staying) {
            return Some(gone);
        }
    }
    None
}

fn release(
    residents: &mut BTreeMap<DeploymentId, Resident>,
    ids: &[DeploymentId],
    why: impl Fn(&Resident) -> Left,
    departures: &mut Vec<Departure>,
    now: Ms,
) {
    for id in ids {
        if let Some(resident) = residents.remove(id) {
            departures.push(Departure::of(&resident, why(&resident), now));
        }
    }
}

pub fn plan_with_workspace_fence(
    state: &State,
    input: Input<'_>,
    fenced: &BTreeSet<String>,
) -> Plan {
    let blocked: BTreeSet<_> = input.held.union(fenced).cloned().collect();
    let now = input.now;
    let phase = |id: &DeploymentId| input.phase(id);
    let mut residents = state.residents.clone();
    let mut clocks = state.clocks.clone();
    let mut released = state.released.clone();
    let mut departures: Vec<Departure> = Vec::new();
    let mut settled: Vec<(RequestId, RequestState)> = Vec::new();

    released.retain(|id| {
        !residents.contains_key(id)
            && phase(id).is_some_and(|p| p.reserves() || matches!(p, Phase::Failed { .. }))
    });
    for (id, found) in input.phases {
        if !found.reserves()
            || matches!(found, Phase::Stopping { .. })
            || residents.contains_key(id)
            || released.contains(id)
        {
            continue;
        }
        if let Some(acquirable) = input.catalog.get(id) {
            residents.insert(id.clone(), adopted(acquirable, found, now));
        }
    }

    clocks.retain(|key, _| input.pools.iter().any(|pool| &pool.key == key));
    for pool in input.pools {
        let clock = clocks.entry(pool.key.clone()).or_insert(PoolClock {
            last_work_at: now,
            warm_failed_at: None,
        });
        if pool.machines().any(|machine| {
            input.activity.running.contains(machine) || input.activity.refused.contains(machine)
        }) {
            clock.last_work_at = now;
        }
    }

    let mut waiting: Vec<&Request> = input.waiting.iter().collect();
    waiting.sort_by_key(|r| (r.at, r.id));
    waiting.retain(|r| {
        let reason = match input.catalog.get(&r.deployment) {
            Some(_) if residents.contains_key(&r.deployment) => return true,
            Some(acquirable) if acquirable.pool.is_some() => return true,
            Some(acquirable) => format!(
                "{} cannot run: {}",
                r.deployment,
                acquirable.refused.as_deref().unwrap_or("it is in no pool")
            ),
            None => format!("{} is no longer a deployment", r.deployment),
        };
        settled.push((r.id, RequestState::Failed { at: now, reason }));
        false
    });

    residents.retain(|_, resident| {
        if resident.machines.is_empty() || !resident.machines.is_subset(fenced) {
            return true;
        }
        departures.push(Departure::of(
            resident,
            Left::Stopped {
                by: "workspace teardown".into(),
            },
            now,
        ));
        false
    });

    if !input.held.is_empty() {
        let leased: Vec<(DeploymentId, Vec<String>)> = residents
            .values()
            .filter(|r| !input.pins.contains_key(&r.deployment))
            .filter_map(|r| {
                let machines: Vec<String> = r.machines.intersection(input.held).cloned().collect();
                (!machines.is_empty()).then(|| (r.deployment.clone(), machines))
            })
            .collect();
        for (id, machines) in leased {
            if let Some(resident) = residents.remove(&id) {
                departures.push(Departure::of(
                    &resident,
                    Left::MachineLeased { machines },
                    now,
                ));
            }
        }
    }

    let held: BTreeSet<&DeploymentId> = waiting
        .iter()
        .map(|r| &r.deployment)
        .chain(input.pins.keys())
        .collect();
    let mut failed: Vec<(DeploymentId, String)> = Vec::new();
    let mut lost: Vec<(DeploymentId, String)> = Vec::new();
    let mut gone: Vec<DeploymentId> = Vec::new();
    for (id, resident) in residents.iter_mut() {
        if !input.catalog.contains_key(id) {
            gone.push(id.clone());
            continue;
        }
        match resident.current_failure(phase(id), input.pins.get(id)) {
            Some((_, reason, false)) => {
                failed.push((id.clone(), reason.to_string()));
                continue;
            }
            Some((at_ms, reason, true)) if held.contains(id) => {
                resident.restart(at_ms, reason, None, now);
                continue;
            }
            Some((_, reason, true)) => {
                lost.push((id.clone(), reason.to_string()));
                continue;
            }
            None => {}
        }
        match phase(id) {
            Some(Phase::Starting { since_ms, .. }) => {
                resident.loading_since.get_or_insert(*since_ms);
            }
            Some(Phase::Healthy { since_ms, .. }) => {
                resident.healthy_since.get_or_insert(*since_ms);
            }
            Some(Phase::Stopped { .. } | Phase::Stopping { .. } | Phase::Failed { .. }) => {
                if resident.healthy_since.is_some() {
                    resident.healthy_since = None;
                    resident.loading_since = None;
                }
            }
            Some(Phase::Reserving { .. }) | None => {}
        }
        if let (Some(since), None) = (resident.loading_since, resident.healthy_since) {
            let bound = input.settings_of(&resident.pool).load_bound;
            if since + bound.ms() <= now {
                failed.push((
                    id.clone(),
                    format!("it did not come healthy within the load bound of {bound}"),
                ));
            }
        }
    }
    release(
        &mut residents,
        &gone,
        |_| Left::Removed,
        &mut departures,
        now,
    );
    for (id, reason) in lost {
        if let Some(resident) = residents.remove(&id) {
            departures.push(Departure::of(&resident, Left::Lost { reason }, now));
        }
    }
    for (id, reason) in stalled(input.pins, input.phases, &residents) {
        if !failed.iter().any(|(f, _)| *f == id) {
            failed.push((id, reason));
        }
    }
    for (id, reason) in failed {
        if !input.pins.contains_key(&id) {
            if let Some(resident) = residents.remove(&id) {
                if matches!(resident.why, Why::Warm { .. }) {
                    if let Some(clock) = clocks.get_mut(&resident.pool) {
                        clock.warm_failed_at = Some(now);
                    }
                }
                departures.push(Departure::of(
                    &resident,
                    Left::LoadFailed {
                        reason: reason.clone(),
                    },
                    now,
                ));
            }
        }
        waiting.retain(|r| {
            if r.deployment != id {
                return true;
            }
            settled.push((
                r.id,
                RequestState::Failed {
                    at: now,
                    reason: format!("{id} failed to load: {reason}"),
                },
            ));
            false
        });
    }

    let mut pass = Pass {
        input,
        wanted: BTreeMap::new(),
    };
    for request in &waiting {
        *pass.wanted.entry(request.deployment.clone()).or_default() += 1;
    }

    let mut pinned: Vec<(&DeploymentId, &Pin)> = input.pins.iter().collect();
    pinned.sort_by_key(|(id, pin)| (pin.at, (*id).clone()));
    for (id, pin) in pinned {
        if residents.contains_key(id) {
            continue;
        }
        let Some((acquirable, pool)) = input
            .catalog
            .get(id)
            .and_then(|a| Some((a, a.pool.clone()?)))
        else {
            continue;
        };
        if !acquirable.machines.is_disjoint(&blocked) {
            continue;
        }
        let Some(in_the_way) = displaced(&pass, &residents, acquirable, |other| {
            !input.pins.contains_key(&other.deployment)
        }) else {
            continue;
        };
        release(
            &mut residents,
            &in_the_way,
            |_| Left::Displaced { by: id.clone() },
            &mut departures,
            now,
        );
        let mut resident = Resident::chosen(
            acquirable,
            pool,
            Why::Pinned {
                holder: pin.holder.clone(),
            },
            now,
        );
        resident.chosen_at = pin.at.min(now);
        if let Some((at_ms, reason, true)) = resident.current_failure(phase(id), Some(pin)) {
            resident.restart(at_ms, reason, None, now);
        }
        residents.insert(id.clone(), resident);
    }

    // WHY: a start by hand is recorded only as its resident, so a neighbour that has yet
    // to load is kept and its launch withheld, never released.
    let holder = |id: &DeploymentId| input.pins.get(id).map(|pin| pin.holder.as_str());
    let withheld: BTreeMap<DeploymentId, String> = residents
        .values()
        .filter(|r| {
            holder(&r.deployment)
                .and_then(verification_holding)
                .is_none()
                && !matches!(
                    phase(&r.deployment),
                    Some(Phase::Starting { .. } | Phase::Healthy { .. } | Phase::Stopping { .. })
                )
        })
        .filter_map(|r| {
            let (_, verification) = verifying_on(&r.deployment, &r.machines, &residents, holder)?;
            Some((r.deployment.clone(), verification.to_string()))
        })
        .collect();

    let mut reserved: BTreeMap<String, RequestId> = BTreeMap::new();
    let mut considered = BTreeSet::new();
    for request in &waiting {
        let id = &request.deployment;
        if residents.contains_key(id) || !considered.insert(id.clone()) {
            continue;
        }
        let Some((acquirable, pool)) = input
            .catalog
            .get(id)
            .and_then(|a| Some((a, a.pool.clone()?)))
        else {
            continue;
        };
        let needs = &acquirable.machines;
        if !needs.is_disjoint(&blocked) {
            continue;
        }
        if needs.iter().any(|m| reserved.contains_key(m)) {
            for machine in needs {
                reserved.entry(machine.clone()).or_insert(request.id);
            }
            continue;
        }
        if let Some(in_the_way) = displaced(&pass, &residents, acquirable, |other| {
            pass.hold(other).is_none()
        }) {
            release(
                &mut residents,
                &in_the_way,
                |_| Left::Displaced { by: id.clone() },
                &mut departures,
                now,
            );
            residents.insert(
                id.clone(),
                Resident::chosen(
                    acquirable,
                    pool,
                    Why::Requested {
                        request: request.id,
                        requester: request.requester.clone(),
                    },
                    now,
                ),
            );
        } else {
            for machine in needs {
                reserved.entry(machine.clone()).or_insert(request.id);
            }
        }
    }

    if !input.activity.refused.is_empty() {
        let mut chosen: BTreeSet<DeploymentId> = BTreeSet::new();
        for machine in &input.activity.refused {
            if residents
                .values()
                .any(|r| chosen.contains(&r.deployment) && r.machines.contains(machine))
            {
                continue;
            }
            if let Some(idlest) = residents
                .values()
                .filter(|r| {
                    r.machines.contains(machine)
                        && pass.hold(r).is_none()
                        && !withheld.contains_key(&r.deployment)
                })
                .min_by_key(|r| idlest_first(&pass, r))
            {
                chosen.insert(idlest.deployment.clone());
            }
        }
        let evicted: Vec<(DeploymentId, Vec<String>)> = chosen
            .into_iter()
            .map(|id| {
                let machines = residents[&id]
                    .machines
                    .intersection(&input.activity.refused)
                    .cloned()
                    .collect();
                (id, machines)
            })
            .collect();
        for (id, machines) in evicted {
            if let Some(resident) = residents.remove(&id) {
                departures.push(Departure::of(&resident, Left::Evicted { machines }, now));
            }
        }
    } else {
        for pool in input.pools {
            let Some(warm) = input
                .preferences
                .get(&pool.key)
                .and_then(|p| p.warm_model.as_deref())
            else {
                continue;
            };
            if pool.machines().any(|machine| blocked.contains(machine)) {
                continue;
            }
            let settings = input.settings_of(&pool.key);
            let clock = clocks[&pool.key];
            let wanted_here = waiting.iter().any(|r| {
                input
                    .catalog
                    .get(&r.deployment)
                    .is_some_and(|a| a.pool.as_ref() == Some(&pool.key))
            });
            if wanted_here || now - clock.idle_since() < settings.idle.ms() {
                continue;
            }
            let open = |id: &DeploymentId| {
                input
                    .catalog
                    .get(id)
                    .is_some_and(|a| a.reserved_for.is_none())
            };
            if residents.values().any(|r| {
                r.pool == pool.key && r.model.eq_ignore_ascii_case(warm) && open(&r.deployment)
            }) {
                continue;
            }
            let Some(acquirable) = input
                .catalog
                .values()
                .filter(|a| a.pool.as_ref() == Some(&pool.key) && a.reserved_for.is_none())
                .find(|a| a.model.eq_ignore_ascii_case(warm))
            else {
                continue;
            };
            let Some(in_the_way) = displaced(&pass, &residents, acquirable, |other| {
                pass.hold(other).is_none()
            }) else {
                continue;
            };
            release(
                &mut residents,
                &in_the_way,
                |_| Left::Displaced {
                    by: acquirable.deployment.clone(),
                },
                &mut departures,
                now,
            );
            residents.insert(
                acquirable.deployment.clone(),
                Resident::chosen(
                    acquirable,
                    pool.key.clone(),
                    Why::Warm {
                        idle_since: clock.idle_since(),
                    },
                    now,
                ),
            );
        }
    }

    let releasing: Vec<(&DeploymentId, &Acquirable)> = input
        .phases
        .iter()
        .filter(|(id, phase)| phase.reserves() && !residents.contains_key(*id))
        .filter_map(|(id, _)| Some((id, input.catalog.get(id)?)))
        .collect();
    let in_the_way_of = |id: &DeploymentId, machines: &BTreeSet<String>| -> Vec<DeploymentId> {
        let near: Vec<(&DeploymentId, &BTreeSet<String>)> = releasing
            .iter()
            .filter(|(_, other)| other.overlaps(machines))
            .map(|(other, acquirable)| (*other, &acquirable.machines))
            .collect();
        if near.is_empty() {
            return Vec::new();
        }
        let mut beside: Vec<(&DeploymentId, &BTreeSet<String>)> = residents
            .values()
            .filter(|r| &r.deployment != id && !r.machines.is_disjoint(machines))
            .map(|r| (&r.deployment, &r.machines))
            .collect();
        beside.extend(near.iter().copied());
        if input.memory.beside(id, machines, &beside).is_ok() {
            return Vec::new();
        }
        near.into_iter().map(|(other, _)| other.clone()).collect()
    };

    let mut waits = BTreeMap::new();
    for request in waiting {
        let id = &request.deployment;
        let needs = input
            .catalog
            .get(id)
            .map(|a| a.machines.clone())
            .unwrap_or_default();
        let wait = if let Some(resident) = residents.get(id) {
            match phase(id) {
                _ if withheld.contains_key(id) => Wait::Held {
                    by: pass.holds(residents.values().filter(|r| {
                        !r.machines.is_disjoint(&needs)
                            && holder(&r.deployment)
                                .and_then(verification_holding)
                                .is_some()
                    })),
                },
                Some(Phase::Healthy { .. }) => {
                    settled.push((request.id, RequestState::Ready { at: now }));
                    continue;
                }
                Some(Phase::Starting { since_ms, .. }) => {
                    let since = resident.loading_since.unwrap_or(*since_ms);
                    Wait::Loading {
                        since,
                        bound_at: since + input.settings_of(&resident.pool).load_bound.ms(),
                    }
                }
                Some(Phase::Reserving {
                    since_ms,
                    waiting_on,
                    ..
                }) => Wait::Fitting {
                    since: *since_ms,
                    waiting_on: waiting_on.clone(),
                },
                Some(Phase::Stopping { .. }) => Wait::Stopping,
                None | Some(Phase::Stopped { .. } | Phase::Failed { .. }) => {
                    let in_the_way = in_the_way_of(id, &needs);
                    if in_the_way.is_empty() {
                        Wait::Starting
                    } else {
                        Wait::Unloading {
                            deployments: in_the_way,
                        }
                    }
                }
            }
        } else if !needs.is_disjoint(&blocked) {
            Wait::MachineLeased {
                machines: needs.intersection(&blocked).cloned().collect(),
            }
        } else {
            let by = pass.holds(
                overlapping(&residents, &needs)
                    .iter()
                    .map(|other| &residents[other]),
            );
            let behind = needs
                .iter()
                .filter_map(|m| reserved.get(m))
                .find(|owner| **owner != request.id);
            match (behind, by.is_empty()) {
                (Some(&behind), true) => Wait::Queued {
                    behind,
                    deployment: input
                        .waiting
                        .iter()
                        .find(|r| r.id == behind)
                        .map(|r| r.deployment.clone())
                        .unwrap_or_else(|| id.clone()),
                },
                _ => Wait::Held { by },
            }
        };
        waits.insert(request.id, wait);
    }

    for departure in &departures {
        released.insert(departure.deployment.clone());
    }
    released.retain(|id| !residents.contains_key(id));
    let mut stops = Vec::new();
    for id in &released {
        let stop = match phase(id) {
            Some(Phase::Reserving { .. } | Phase::Starting { .. } | Phase::Healthy { .. }) => true,
            Some(Phase::Failed { at_ms, .. }) => now - at_ms >= RESTOP_AFTER_MS,
            Some(Phase::Stopped { .. } | Phase::Stopping { .. }) | None => false,
        };
        if stop && input.catalog.contains_key(id) {
            stops.push(id.clone());
        }
    }
    let mut starts = Vec::new();
    for (id, resident) in &residents {
        if !input.catalog.get(id).is_some_and(|a| a.pool.is_some()) {
            continue;
        }
        let start = match phase(id) {
            None | Some(Phase::Stopped { .. }) => true,
            Some(Phase::Failed { at_ms, .. }) => {
                resident.failure_behind(*at_ms, input.pins.get(id))
            }
            Some(_) => false,
        };
        if start
            && resident.machines.is_disjoint(fenced)
            && in_the_way_of(id, &resident.machines).is_empty()
        {
            starts.push(id.clone());
        }
    }

    let holds = residents
        .values()
        .map(|resident| (resident.deployment.clone(), pass.hold(resident)))
        .collect();
    let evictable_at = residents
        .values()
        .map(|resident| (resident.deployment.clone(), pass.evictable_at(resident)))
        .collect();
    Plan {
        state: State {
            residents,
            clocks,
            released,
        },
        settled,
        waits,
        departures,
        stops,
        starts,
        holds,
        evictable_at,
        withheld,
    }
}

pub fn declare_profile(
    profile: &mut cairn_inference::InferenceProfile,
    declared: &cairn_config::inference::InferenceProfileDeclaration,
) {
    if let Some(verbs) = &declared.verbs {
        profile.verbs = Some(verbs.clone());
    }
    if let (Some(input), Some(output)) = (&declared.input_modalities, &declared.output_modalities) {
        profile.modalities = Some(cairn_models_types::catalog::Modalities {
            input: input.clone(),
            output: output.clone(),
        });
    }
}

pub fn overlay_catalog_verbs(
    catalog: &mut BTreeMap<DeploymentId, Acquirable>,
    inventory: &Inventory,
    declarations: &BTreeMap<String, cairn_config::inference::InferenceProfileDeclaration>,
) {
    for (id, deployment) in catalog {
        let Some(profile) = inventory
            .deployments
            .get(id)
            .and_then(|record| inventory.profiles.get(&record.profile))
        else {
            continue;
        };
        if let Some(declared) = declarations.get(profile.id.as_str()) {
            let mut effective = profile.clone();
            declare_profile(&mut effective, declared);
            deployment.verbs =
                cairn_inference::resolve_capabilities(&effective, Some(inventory)).verbs;
        } else {
            deployment.verbs =
                cairn_inference::resolve_capabilities(profile, Some(inventory)).verbs;
        }
    }
}
