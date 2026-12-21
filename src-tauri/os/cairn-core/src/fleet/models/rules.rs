//! The rules placement runs local models by (tenets 1336, 1337): a pure
//! function of the model residents, the deployments placement may acquire on
//! the detected pools, the act side's phases, the requests, the pins, each
//! pool's warm preference and windows, and the batch activity placement saw on
//! the pools' machines since the last pass.
//!
//! A resident is a deployment placement holds on its gang's machines, which
//! reserve the model's measured footprint while it loads and run batches beside
//! it as room allows once it is healthy. A machine holds as many residents as
//! fit in what models may take of its memory ([`Memory`]): a deployment is
//! acquired beside the residents already there when its need and theirs fit
//! on every machine it shares with them, and otherwise displaces the idlest of
//! those that may give way, one at a time, until it fits. It displaces nothing
//! when even all of them going would leave it short, and a figure that is
//! unknown never reads as fitting, so a model whose footprint nothing measured
//! or stated has its machines to itself. A pass applies, in order:
//!
//! 1. A pin is a standing lease: a pinned deployment is acquired at once,
//!    displacing unpinned residents it does not fit beside, and is never idle.
//! 2. A request for a deployment that is not resident acquires it once it fits
//!    beside the residents on its machines, displacing those that can give
//!    their machines up. Requests are served first come, first served, and an
//!    earlier request's machines are reserved for it so a later one cannot
//!    overtake it onto part of a gang.
//! 3. On a machine that refused work for room the residents there hold, the
//!    idlest that can give its machines up is evicted: no lease, no pin, past
//!    its minimum residency and past its idle window since its last request.
//!    Another goes on a later pass if work is refused again.
//! 4. Otherwise a pool with no batch work and no waiting request for its idle
//!    window places its warm model, displacing residents that can give way.
//!
//! A resident whose engine fails after it had come healthy (the machine
//! rebooted, the engine crashed or stopped answering) is restarted when a pin
//! or a waiting request holds it, and otherwise lets its machines go; the next
//! request acquires it again. A load that never came healthy is not retried
//! on its own: it fails the requests waiting on it and, pinned, stands until
//! it is started again by hand.
//!
//! A resident gives its machines up only when nothing waits on it, it is not
//! pinned, not mid-load, its minimum residency has run and its idle window has
//! passed since its last request: so between two models that do not fit
//! together the loaded one keeps its machines until it goes idle, and the
//! other queues. There is no
//! arbitration by queue depth or age.
//!
//! Phases are the act side's ([`Phase`]), keyed by deployment. A deployment
//! missing from the map is unknown: the act side has never acted on it, and
//! placement neither starts nor stops it on that account. A deployment the act
//! side reports reserving, starting or healthy that placement neither holds nor
//! released (one found answering when placement started, one started by hand,
//! one back after a power cycle) is adopted as a resident. Placement stops only
//! what it released.

use std::collections::{BTreeMap, BTreeSet};

use cairn_common::executor_protocol::MachineRole;
use cairn_inference::control::Phase;
use cairn_inference::{DeploymentId, Inventory};
use cairn_models::types::catalog::VerbKind;
use serde::{Deserialize, Serialize};

use super::requests::{Hold, HoldCause, Request, RequestId, RequestState, Wait};
use super::settings::{relative, EffectiveSettings, Ms};
use cairn_fleet::pools::{Pool, PoolKey};

/// How long after a deployment placement released ended failed it is asked to
/// stop again, so a head that cannot be reached is not sent a stop on every
/// pass.
pub const RESTOP_AFTER_MS: Ms = 60_000;

/// A deployment, as placement may acquire it on the pools detected now.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Acquirable {
    pub deployment: DeploymentId,
    /// The real name of the model its profile serves.
    pub model: String,
    pub machines: BTreeSet<String>,
    pub head: String,
    /// The detected pool every machine of the gang is in, when it may run.
    pub pool: Option<PoolKey>,
    /// Why it may not run now, when it may not.
    pub refused: Option<String>,
    /// What its profile serves ([`cairn_inference::resolve_capabilities`]): a
    /// request for any other verb is never routed here.
    pub verbs: BTreeSet<VerbKind>,
    /// The one requester that may choose it, when only that requester may: a
    /// generation's trial engine (`trial:<generation>`), admitted only while
    /// its profile awaits confirmation. Placement serves a resident by model
    /// name whatever the gate says, so without this an ordinary request for
    /// the same model could land on an unconfirmed draft. It is never pinned,
    /// warmed or requested for anyone else.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reserved_for: Option<String>,
    /// The deployment record's standby: chosen for its model only while no
    /// other deployment of it can serve ([`super::requests::choose_deployment`]).
    pub standby: bool,
}

impl Acquirable {
    fn overlaps(&self, machines: &BTreeSet<String>) -> bool {
        !self.machines.is_disjoint(machines)
    }

    /// Whether `requester` may choose it.
    pub fn open_to(&self, requester: &str) -> bool {
        self.reserved_for
            .as_deref()
            .is_none_or(|reserved| reserved == requester)
    }
}

/// What placement may acquire: every deployment of `inventory`, placed on
/// the detected `pools`. A gang must lie wholly inside one pool, number the
/// machines its profile states, and avoid machines whose role runs no
/// deployment ([`MachineRole::runs_inference_deployments`], tenet 1176); one
/// machine is the degenerate gang.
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

/// Why a resident is resident.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum Why {
    /// Found reserving or answering when placement started, and kept.
    Adopted,
    /// A request acquired it.
    Requested {
        request: RequestId,
        requester: String,
    },
    /// A pin acquired it.
    Pinned { holder: String },
    /// Its pin was released or revoked, and it stayed.
    PinReleased { holder: String },
    /// Its pool was idle and it is the pool's warm model.
    Warm { idle_since: Ms },
    /// Started by hand on its deployment page.
    Started { by: String },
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

/// A model placement holds on its gang's machines.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Resident {
    pub deployment: DeploymentId,
    pub model: String,
    pub pool: PoolKey,
    pub machines: BTreeSet<String>,
    pub chosen_at: Ms,
    /// When the head was first seen starting it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loading_since: Option<Ms>,
    /// When it was first seen healthy: the start of its minimum residency.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub healthy_since: Option<Ms>,
    pub why: Why,
    /// Its latest start again after a failure, by placement or by hand.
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

    /// Whether a failure at `at_ms` is behind its current attempt: from before
    /// it was chosen or pinned, or one it was already started again from. A
    /// failure behind it is no reason to hold back its start.
    pub fn failure_behind(&self, at_ms: Ms, pin: Option<&Pin>) -> bool {
        let since = pin.map_or(self.chosen_at, |pin| pin.at.max(self.chosen_at));
        at_ms < since
            || self
                .restarted
                .as_ref()
                .is_some_and(|restart| at_ms <= restart.failed_at)
    }

    /// Start it again from the failure at `failed_at`: whatever comes back is
    /// a new load.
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

    /// The failure the act side reports for its current attempt, as `(at,
    /// reason, was_healthy)`, when there is one.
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

/// A resident started again after it failed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Restart {
    pub at: Ms,
    /// When the failure it was started again from happened.
    pub failed_at: Ms,
    pub reason: String,
    /// Who started it again by hand; `None` when placement did on its own.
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

/// Why a resident left.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum Left {
    /// Work was refused for the room it held on `machines`, and it was idle.
    Evicted {
        machines: Vec<String>,
    },
    /// Another resident took its machines: a pin, a request, the warm model.
    Displaced {
        by: DeploymentId,
    },
    LoadFailed {
        reason: String,
    },
    /// Its engine failed after it had been healthy, and no pin or waiting
    /// request held it to be started again.
    Lost {
        reason: String,
    },
    /// Stopped by hand.
    Stopped {
        by: String,
    },
    /// Its deployment left the inventory.
    Removed,
    /// A whole-machine lease took `machines` (docs/executor.md, "Machine
    /// leases"). Evicted at once, whatever its idle and residency windows say.
    MachineLeased {
        machines: Vec<String>,
    },
}

/// A resident leaving, and why.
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

/// A standing lease on one resident.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Pin {
    pub holder: String,
    pub at: Ms,
}

/// A pool's preferences: the model it places when idle, and its idle window
/// when the operator overrides the derived one.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Preference {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warm_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_override_secs: Option<u64>,
}

/// A pool's idle clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolClock {
    /// The last time batch work ran on, or was refused room on, the pool's
    /// machines.
    pub last_work_at: Ms,
    /// When the warm model last failed to load, so a warm model that will not
    /// load is retried at most once an idle window rather than every pass.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warm_failed_at: Option<Ms>,
}

impl PoolClock {
    pub fn idle_since(&self) -> Ms {
        self.warm_failed_at
            .map_or(self.last_work_at, |failed| failed.max(self.last_work_at))
    }
}

/// What placement saw on the pools' machines since the last pass.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Activity {
    /// Machines running batch work now.
    pub running: BTreeSet<String>,
    /// Machines that refused work for room a model resident holds, where
    /// nothing else would take it.
    pub refused: BTreeSet<String>,
}

/// What a pass carries to the next.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct State {
    pub residents: BTreeMap<DeploymentId, Resident>,
    pub clocks: BTreeMap<PoolKey, PoolClock>,
    /// Deployments placement let go that may still occupy their machines:
    /// what it asks the act side to stop, until they are stopped.
    pub released: BTreeSet<DeploymentId>,
}

/// A deployment the act side reports occupying its machines, adopted as it
/// stands: residency counts from now, so adopting it takes nothing away.
/// The pinned deployments whose failed load since the pin stands, each with
/// its reason: the pin keeps it resident, it is not retried until it is
/// started by hand, and every request for it fails. An engine that died after
/// it had come healthy is not among them, since placement restarts it.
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

/// What placement weighs residents sharing a machine by: each deployment's
/// need on each of its machines (its phase-correct footprint,
/// [`super::need_of`]), and what models may take of each machine's memory
/// ([`cairn_inference::fit::MachineHw::usable_bytes`]: Metal's wired limit on
/// Apple silicon, a share of a card's VRAM or a unified machine's memory
/// elsewhere). A deployment missing, or missing a machine, has an unknown need
/// there; a machine missing, an unknown capacity.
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

    /// `Ok` when `id`, on `machines`, fits beside `others` (each a deployment
    /// and its machines) on every machine it shares with one of them: its need
    /// and theirs within what models may take there. Otherwise why not,
    /// machine by machine. A machine it shares with none is no constraint
    /// here (the drain checks what is free there before it starts), and any
    /// unknown figure on a shared machine reads as not fitting.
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

/// Everything one pass reads besides the state it carries.
#[derive(Debug, Clone, Copy)]
pub struct Input<'a> {
    pub now: Ms,
    pub pools: &'a [Pool],
    pub catalog: &'a BTreeMap<DeploymentId, Acquirable>,
    pub phases: &'a BTreeMap<DeploymentId, Phase>,
    /// The waiting requests, which are planned.
    pub waiting: &'a [Request],
    /// When each deployment last answered a request
    /// ([`super::store::last_answered`]): the clock its idle window runs from.
    pub demand: &'a BTreeMap<DeploymentId, Ms>,
    pub pins: &'a BTreeMap<DeploymentId, Pin>,
    pub preferences: &'a BTreeMap<PoolKey, Preference>,
    /// Each pool's windows; a pool missing here runs the built-in ones.
    pub settings: &'a BTreeMap<PoolKey, EffectiveSettings>,
    pub activity: &'a Activity,
    /// What residents sharing a machine are weighed by.
    pub memory: Memory<'a>,
    /// Machines a whole-machine lease holds: no model stays or is placed
    /// there, pinned residents aside (a lease is refused while one stands).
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

/// What one pass decided.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Plan {
    pub state: State,
    /// Requests that stopped waiting, and how.
    pub settled: Vec<(RequestId, RequestState)>,
    /// What each request still waiting waits on.
    pub waits: BTreeMap<RequestId, Wait>,
    /// Residents that left on this pass.
    pub departures: Vec<Departure>,
    /// What the act side is asked for: every stop, then every start.
    pub stops: Vec<DeploymentId>,
    pub starts: Vec<DeploymentId>,
    /// Why each resident cannot give its machines up yet, or `None` when it
    /// can: what placement shows beside the room it holds.
    pub holds: BTreeMap<DeploymentId, Option<Hold>>,
    /// When each resident may be evicted for room if nothing changes
    /// ([`Pass::evictable_at`]).
    pub evictable_at: BTreeMap<DeploymentId, Option<Ms>>,
}

/// One pass's view, shared by the rules.
struct Pass<'a> {
    input: Input<'a>,
    /// Waiting requests per deployment.
    wanted: BTreeMap<DeploymentId, u32>,
}

impl Pass<'_> {
    /// Why `resident` cannot give its machines up, or `None` when it can.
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
                // Chosen but never loaded: nothing to protect.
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

    /// When `resident` may give its machines up if nothing changes: when its
    /// hold ends, or when the hold it had last ended. A resident idle for an
    /// hour reads the same instant on every pass, so publishing it changes
    /// nothing until something about the resident does. `None` while it is
    /// pinned, leased or loading.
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

/// The order residents give way in: the idlest first, the one that may be
/// evicted soonest ([`Pass::evictable_at`]), then the one chosen first.
fn idlest_first(pass: &Pass<'_>, resident: &Resident) -> (Ms, Ms, DeploymentId) {
    (
        pass.evictable_at(resident).unwrap_or(Ms::MAX),
        resident.chosen_at,
        resident.deployment.clone(),
    )
}

/// The residents `acquirable` displaces to fit on its machines: none when it
/// fits beside every resident there; otherwise, of those `may_go` lets give
/// way, the idlest first until it fits. `None` when it does not fit even with
/// all of them gone, which displaces nothing.
fn displaced(
    pass: &Pass<'_>,
    residents: &BTreeMap<DeploymentId, Resident>,
    acquirable: &Acquirable,
    may_go: impl Fn(&Resident) -> bool,
) -> Option<Vec<DeploymentId>> {
    let id = &acquirable.deployment;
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

/// Take `ids` out of `residents`, recording each departure as `why`.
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

pub(super) fn plan_with_workspace_fence(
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

    // What placement let go and the act side has since stopped is done with;
    // what the act side runs that placement neither holds nor let go is
    // adopted.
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

    // Batch work, running or refused room, restarts a pool's idle clock. A
    // pool seen for the first time starts its clock now, so placing its warm
    // model waits a whole window.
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
            // A resident serves requests whatever detection says now; only
            // acquiring a model anew needs a detected pool.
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

    // A leased machine is emptied at once: every unpinned resident there
    // leaves, whatever its idle and residency windows say. Ahead of the
    // restart step, so an engine that died on a held machine is not started
    // again there. The pin door and the lease door refuse each other, so a
    // pinned resident on a held machine is only one rehydrated across a
    // restart, and it stays.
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

    // What the act side reported about each resident since it was chosen. A
    // pin or a waiting request holds a resident whose engine died after it
    // came healthy, so it is started again; one nothing holds lets its
    // machines go.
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
            // The load is timed from the head receiving the start, not from
            // the wait for the gang to fit.
            Some(Phase::Starting { since_ms, .. }) => {
                resident.loading_since.get_or_insert(*since_ms);
            }
            Some(Phase::Healthy { since_ms, .. }) => {
                resident.healthy_since.get_or_insert(*since_ms);
            }
            Some(Phase::Stopped { .. } | Phase::Stopping { .. } | Phase::Failed { .. }) => {
                // Seen healthy, now gone: whatever comes back is a new load.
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
    // A pinned deployment's failed load since the pin fails the requests
    // waiting on it too, resident or not yet (placement just started); the
    // pin keeps it resident and it is not retried until started by hand.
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

    // Pins: a standing lease is acquired at once and displaces what it does
    // not fit beside, unless that is pinned too, which the pin door already
    // refused.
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
        // Placement taking up a pin it already held before it started (the
        // orch's own machine rebooted under the model): an engine that died
        // after it came healthy is started again, as for a resident.
        if let Some((at_ms, reason, true)) = resident.current_failure(phase(id), Some(pin)) {
            resident.restart(at_ms, reason, None, now);
        }
        residents.insert(id.clone(), resident);
    }

    // Requests, first come first served. Machines an earlier waiting request
    // is owed, and which request owes them.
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
        // A request for a model on a leased machine waits for the lease to
        // end; it reserves nothing meanwhile.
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
        // Work was refused for room on these machines and went nowhere: on
        // each, the idlest resident that can give way is evicted, and only
        // that one; if work is refused again, the next goes on a later pass.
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
                .filter(|r| r.machines.contains(machine) && pass.hold(r).is_none())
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
        // The warm preference: a pool with no batch work and no waiting
        // request for its idle window places its warm model.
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

    // Deployments placement released that still reserve their machines, which
    // a resident's start waits on when it does not fit beside them and the
    // residents there.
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

    // What each request still waiting waits on.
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

    // Converge: stop what placement released, then start what it holds.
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
    }
}
