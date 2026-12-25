use std::collections::{HashSet, VecDeque};

use cairn_common::pipe_health::{
    HoldPhase, PipeAdmission, PipeCapacity, PipeHealth, RECOVERED_AT_BYTES, RECOVERY_SAMPLES,
    RECOVERY_SPACING_MS,
};
use cairn_common::wire_vocabulary::Measurement;
use cairn_procmem::ProcessIdentity;
use serde::{Deserialize, Serialize};

use super::census::{family_delta, Attribution, FamilyDelta};
use cairn_core_base::storage::pipe_floor::Reclamation;

#[doc(hidden)]
pub const MAX_RELEASES_PER_ROUND: usize = 10;
#[doc(hidden)]
pub const MAX_ROUNDS_PER_ENGAGEMENT: usize = 4;
#[doc(hidden)]
pub const ROUND_COOLDOWN_MS: u64 = 60_000;
#[doc(hidden)]
pub const MAX_RELEASES_PER_WINDOW: usize = 3;
#[doc(hidden)]
pub const RELEASE_WINDOW_MS: u64 = 15_000;
pub(crate) const MAX_REFUSED_CANDIDATES: usize = 5;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct FloorNow {
    pub cleared: bool,
    pub phase: Option<HoldPhase>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct Candidate {
    pub run_id: String,
    pub job_id: Option<String>,
    pub session_id: Option<String>,
    pub family: String,
    pub leader: ProcessIdentity,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum RetireAttempt {
    Released,
    NotReleasable(String),
    Failed(String),
}

#[doc(hidden)]
pub trait ReleaseWorld {
    fn floor(&mut self) -> FloorNow;
    fn probe(&mut self) -> Result<PipeCapacity, String>;
    fn census(&mut self) -> Result<Attribution, String>;
    fn candidates(&mut self) -> Vec<Candidate>;
    fn retire(&mut self, candidate: &Candidate) -> RetireAttempt;
    fn await_exit(&mut self, leader: ProcessIdentity) -> bool;
    fn active_sessions(&mut self) -> usize;
    fn wait(&mut self, ms: u64);
    fn now_ms(&mut self) -> u64;
    fn record(&mut self, release: &ReleaseRecord);
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[doc(hidden)]
pub struct SurvivingProcess {
    pub pid: u32,
    pub family: String,
    pub pipe_fds: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct ReleaseRecord {
    pub seq: usize,
    pub candidate: Candidate,
    pub released_at_ms: u64,
    pub leader_exit_confirmed: bool,
    pub before: PipeCapacity,
    pub after: Option<PipeCapacity>,
    pub family_delta: Vec<FamilyDelta>,
    pub surviving_descendants: Vec<SurvivingProcess>,
    pub outcome: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct ExperimentResult {
    pub verdict: Reclamation,
    pub detail: String,
    pub releases: Vec<ReleaseRecord>,
}

struct RecoveryBar(PipeHealth);

impl RecoveryBar {
    fn latched() -> Self {
        Self(PipeHealth {
            degraded: true,
            ..PipeHealth::new(true)
        })
    }

    fn observe(&mut self, at: u64, reading: PipeCapacity) {
        self.0.observe(Measurement::measured(at, reading));
    }

    fn holds(&self, now: u64) -> bool {
        !self.0.degraded && self.0.assess(now).admission == PipeAdmission::Healthy
    }
}

enum Ending {
    Cleared,
    BarHeld,
    Expired,
    RoundCap,
    Ineffective {
        round: usize,
        // WHY: The weight delta, not the fresh-pipe reading, can disable releases for this build.
        weight: String,
    },
    PoolExhausted {
        // WHY: Count processes that can hold pipes, not turns on pooled threads.
        active: usize,
    },
    Stopped(String),
}

fn still_degraded(latest: Option<PipeCapacity>) -> String {
    match latest {
        Some(reading) => format!(
            "the host is still below the {RECOVERED_AT_BYTES} B recovery bar (latest fresh pipe {})",
            reading.describe()
        ),
        None => "the host is still degraded".into(),
    }
}

impl Ending {
    fn describe(&self, latest: Option<PipeCapacity>) -> String {
        match self {
            Self::Cleared => "the floor cleared on the monitor's own readings".into(),
            Self::BarHeld => format!(
                "{RECOVERY_SAMPLES} readings {} s apart reached {RECOVERED_AT_BYTES} B, the bar \
                 admission reopens on",
                RECOVERY_SPACING_MS / 1_000
            ),
            Self::Expired => "the hold is on expired evidence, not a degraded pipe".into(),
            Self::RoundCap => format!(
                "the cap of {MAX_ROUNDS_PER_ENGAGEMENT} rounds of {MAX_RELEASES_PER_ROUND} \
                 releases is reached and {}",
                still_degraded(latest)
            ),
            Self::Ineffective { round, weight } => format!(
                "round {round}'s {MAX_RELEASES_PER_ROUND} releases, every leader's exit \
                 confirmed, did not lower Cairn's pipe weight ({weight}), so releasing idle \
                 sessions does not free this host's pipe budget"
            ),
            Self::PoolExhausted { active } => format!(
                "no idle, unowned, unprotected session is left to release and {}, with {active} \
                 active session{} holding processes",
                still_degraded(latest),
                if *active == 1 { "" } else { "s" }
            ),
            Self::Stopped(why) => why.clone(),
        }
    }
}

fn mib(bytes: u64) -> String {
    format!("{:.1} MiB", bytes as f64 / (1024.0 * 1024.0))
}

fn weight_change(measured: bool, before: u64, after: u64) -> String {
    if measured {
        format!("{:.1}→{}", before as f64 / (1024.0 * 1024.0), mib(after))
    } else {
        format!("{before}→{after} pipe descriptors")
    }
}

fn describe_weight(measured: bool, before: u64, after: u64) -> String {
    let change = weight_change(measured, before, after);
    match (measured, after < before) {
        (true, true) => format!(
            "freed {} of Cairn's pipe buffers ({change})",
            mib(before - after)
        ),
        (true, false) => format!("freed none of Cairn's pipe buffers ({change})"),
        (false, _) => format!("Cairn held {change}"),
    }
}

#[doc(hidden)]
pub fn run_release_pass(
    world: &mut impl ReleaseWorld,
    initial: Attribution,
    window: &mut VecDeque<u64>,
) -> ExperimentResult {
    let mut releases: Vec<ReleaseRecord> = Vec::new();
    let mut tried: HashSet<String> = HashSet::new();
    let mut refused = 0usize;
    let measured = initial.pipe_buffers_measured;
    let initial_weight = initial.cairn_pipe_weight();
    let mut round = 1usize;
    let mut round_releases = 0usize;
    let mut round_start_weight = initial_weight;
    let mut round_start_comparable = initial.comparable();
    let mut survivors: HashSet<ProcessIdentity> = HashSet::new();
    let mut census = initial;
    let mut bar = RecoveryBar::latched();
    let mut latest: Option<PipeCapacity> = None;
    let mut pending: Option<PipeCapacity> = None;
    let ending = loop {
        let floor = world.floor();
        if floor.cleared {
            break Ending::Cleared;
        }
        if matches!(floor.phase, Some(HoldPhase::Stale) | None) {
            break Ending::Expired;
        }
        let reading = match pending.take() {
            Some(reading) => reading,
            None => match world.probe() {
                Ok(reading) => {
                    let at = world.now_ms();
                    bar.observe(at, reading);
                    reading
                }
                Err(error) => break Ending::Stopped(format!("a reading failed: {error}")),
            },
        };
        latest = Some(reading);
        if bar.holds(world.now_ms()) {
            break Ending::BarHeld;
        }
        if reading.accepted_bytes >= RECOVERED_AT_BYTES {
            world.wait(RECOVERY_SPACING_MS);
            continue;
        }
        if round_releases >= MAX_RELEASES_PER_ROUND {
            let weight = census.weight_including(&survivors);
            if !(round_start_comparable && census.comparable()) {
                break Ending::Stopped(format!(
                    "round {round}'s effect on Cairn's pipe weight cannot be judged: a census \
                     at its start or end was partial"
                ));
            }
            if weight >= round_start_weight {
                break Ending::Ineffective {
                    round,
                    weight: weight_change(measured, round_start_weight, weight),
                };
            }
            if round >= MAX_ROUNDS_PER_ENGAGEMENT {
                break Ending::RoundCap;
            }
            if world
                .candidates()
                .iter()
                .all(|candidate| tried.contains(&candidate.run_id))
            {
                break Ending::PoolExhausted {
                    active: world.active_sessions(),
                };
            }
            world.wait(ROUND_COOLDOWN_MS);
            // WHY: Weight changes during cooldown do not belong to either round.
            census = match world.census() {
                Ok(fresh) => fresh,
                Err(error) => {
                    break Ending::Stopped(format!("the census after the cooldown failed: {error}"))
                }
            };
            round += 1;
            round_releases = 0;
            refused = 0;
            round_start_weight = census.weight_including(&survivors);
            round_start_comparable = census.comparable();
            continue;
        }
        let now = world.now_ms();
        while window
            .front()
            .is_some_and(|at| now.saturating_sub(*at) >= RELEASE_WINDOW_MS)
        {
            window.pop_front();
        }
        if window.len() >= MAX_RELEASES_PER_WINDOW {
            let frees_at = window.front().copied().unwrap_or(now) + RELEASE_WINDOW_MS;
            world.wait(frees_at.saturating_sub(now).max(1));
            continue;
        }
        if refused >= MAX_REFUSED_CANDIDATES {
            break Ending::Stopped(format!(
                "{MAX_REFUSED_CANDIDATES} candidates were refused by their fences"
            ));
        }
        let mut candidates = world.candidates();
        candidates.sort_by_key(|candidate| {
            std::cmp::Reverse(census.session_pipe_weight(&candidate.run_id))
        });
        let Some(candidate) = candidates
            .into_iter()
            .find(|candidate| !tried.contains(&candidate.run_id))
        else {
            break Ending::PoolExhausted {
                active: world.active_sessions(),
            };
        };
        tried.insert(candidate.run_id.clone());
        let descendants: Vec<ProcessIdentity> = census
            .trees
            .get(&candidate.run_id)
            .map(|tree| {
                tree.iter()
                    .copied()
                    .filter(|process| *process != candidate.leader)
                    .collect()
            })
            .unwrap_or_default();
        match world.retire(&candidate) {
            RetireAttempt::Released => {}
            RetireAttempt::NotReleasable(_) => {
                refused += 1;
                continue;
            }
            RetireAttempt::Failed(error) => {
                log::warn!(
                    "pipe floor release pass stopped: releasing run {} failed: {error}",
                    candidate.run_id
                );
                break Ending::Stopped(format!(
                    "releasing run {} failed: {error}",
                    candidate.run_id
                ));
            }
        }
        let released_at_ms = world.now_ms();
        window.push_back(released_at_ms);
        round_releases += 1;
        let leader_exit_confirmed = world.await_exit(candidate.leader);
        let after = world.probe();
        if let Ok(reading) = &after {
            let at = world.now_ms();
            bar.observe(at, *reading);
        }
        let after_census = world.census();
        let (family_delta, surviving_descendants) = match &after_census {
            Ok(after_census) => (
                family_delta(&census, after_census),
                descendants
                    .iter()
                    .filter_map(|process| {
                        after_census
                            .processes
                            .get(process)
                            .map(|counted| SurvivingProcess {
                                pid: process.pid,
                                family: counted.family.clone(),
                                pipe_fds: counted.pipe_fds,
                            })
                    })
                    .collect(),
            ),
            Err(_) => (Vec::new(), Vec::new()),
        };
        if let Ok(after_census) = &after_census {
            survivors.extend(
                descendants
                    .iter()
                    .filter(|process| after_census.processes.contains_key(process)),
            );
        }
        let mut record = ReleaseRecord {
            seq: releases.len() + 1,
            candidate,
            released_at_ms,
            leader_exit_confirmed,
            before: reading,
            after: after.as_ref().ok().copied(),
            family_delta,
            surviving_descendants,
            outcome: "released".into(),
        };
        let stop = match (&after, &after_census) {
            (Err(error), _) => Some(format!("the after reading failed: {error}")),
            (_, Err(error)) => Some(format!("the after census failed: {error}")),
            _ if !leader_exit_confirmed => {
                Some("the leader's exit was not confirmed in time".to_string())
            }
            _ => None,
        };
        if let Some(reason) = &stop {
            record.outcome = format!("released; stopped: {reason}");
        }
        world.record(&record);
        releases.push(record);
        if let Ok(after_census) = after_census {
            census = after_census;
        }
        if let Some(reason) = stop {
            break Ending::Stopped(reason);
        }
        pending = after.ok();
    };
    let verdict = verdict(&ending, &releases);
    let why = ending.describe(latest);
    let detail = if verdict == Reclamation::Skipped {
        match ending {
            Ending::BarHeld => {
                format!("the host reached the recovery bar without a release: {why}")
            }
            Ending::Cleared => "the floor had already cleared".into(),
            _ => why,
        }
    } else {
        format!(
            "{}; {}; stopped: {why}",
            describe_releases(&releases),
            describe_weight(
                measured,
                initial_weight,
                census.weight_including(&survivors)
            )
        )
    };
    ExperimentResult {
        verdict,
        detail,
        releases,
    }
}

fn verdict(ending: &Ending, releases: &[ReleaseRecord]) -> Reclamation {
    let reopened = matches!(ending, Ending::Cleared | Ending::BarHeld);
    if releases.is_empty() && (reopened || matches!(ending, Ending::Expired)) {
        return Reclamation::Skipped;
    }
    if reopened {
        return Reclamation::Recovered;
    }
    if matches!(ending, Ending::Ineffective { .. }) {
        Reclamation::NotRecovered
    } else {
        Reclamation::Inconclusive
    }
}

pub(crate) fn describe_releases(releases: &[ReleaseRecord]) -> String {
    if releases.is_empty() {
        return "no releases".into();
    }
    let readings: Vec<String> = releases
        .iter()
        .map(|release| {
            format!(
                "{}→{}",
                release.before.accepted_bytes,
                release
                    .after
                    .map_or("?".to_string(), |after| after.describe())
            )
        })
        .collect();
    format!(
        "{} release{}, {}",
        releases.len(),
        if releases.len() == 1 { "" } else { "s" },
        readings.join(", ")
    )
}
