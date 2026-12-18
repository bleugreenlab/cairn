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

pub(crate) const MAX_RELEASES_PER_ROUND: usize = 10;
pub(crate) const MAX_ROUNDS_PER_ENGAGEMENT: usize = 4;
pub(crate) const ROUND_COOLDOWN_MS: u64 = 60_000;
pub(crate) const MAX_RELEASES_PER_WINDOW: usize = 3;
pub(crate) const RELEASE_WINDOW_MS: u64 = 15_000;
pub(crate) const MAX_REFUSED_CANDIDATES: usize = 5;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FloorNow {
    pub cleared: bool,
    pub phase: Option<HoldPhase>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Candidate {
    pub run_id: String,
    pub job_id: Option<String>,
    pub session_id: Option<String>,
    pub family: String,
    pub leader: ProcessIdentity,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum RetireAttempt {
    Released,
    NotReleasable(String),
    Failed(String),
}

pub(crate) trait ReleaseWorld {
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
pub(crate) struct SurvivingProcess {
    pub pid: u32,
    pub family: String,
    pub pipe_fds: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ReleaseRecord {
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
pub(crate) struct ExperimentResult {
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

pub(crate) fn run_release_pass(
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

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_procmem::identity::StartKey;

    struct Script {
        floor: Vec<FloorNow>,
        readings: VecDeque<u64>,
        candidates: Vec<Candidate>,
        refuse: HashSet<String>,
        fail: HashSet<String>,
        unconfirmed: HashSet<String>,
        active: usize,
        now: u64,
        tick_ms: u64,
        retired: Vec<String>,
        recorded: usize,
        weights: VecDeque<u64>,
        session_weights: std::collections::HashMap<String, u64>,
        partial_censuses: HashSet<usize>,
        censuses: usize,
        orphans: bool,
    }

    const DEGRADED: FloorNow = FloorNow {
        cleared: false,
        phase: Some(HoldPhase::Degraded),
    };

    fn candidate(run: &str, pid: u32) -> Candidate {
        Candidate {
            run_id: run.into(),
            job_id: Some(format!("job-{run}")),
            session_id: None,
            family: "claude-cli".into(),
            leader: ProcessIdentity {
                pid,
                start_time: StartKey(pid as u64, 0),
            },
        }
    }

    impl Script {
        fn new(readings: &[u64], candidates: usize) -> Self {
            Self {
                floor: vec![DEGRADED],
                readings: readings.iter().copied().collect(),
                candidates: (0..candidates)
                    .map(|index| candidate(&format!("run-{index}"), 100 + index as u32))
                    .collect(),
                refuse: HashSet::new(),
                fail: HashSet::new(),
                unconfirmed: HashSet::new(),
                active: 0,
                now: 1_000_000,
                tick_ms: 1_000,
                retired: Vec::new(),
                recorded: 0,
                weights: VecDeque::from([0]),
                session_weights: std::collections::HashMap::new(),
                partial_censuses: HashSet::new(),
                censuses: 0,
                orphans: false,
            }
        }

        fn falling(mut self, start: u64, step: u64, censuses: usize) -> Self {
            self.weights = (0..censuses as u64)
                .map(|index| start.saturating_sub(index * step))
                .collect();
            self
        }
    }

    impl ReleaseWorld for Script {
        fn floor(&mut self) -> FloorNow {
            if self.floor.len() > 1 {
                self.floor.remove(0)
            } else {
                self.floor[0]
            }
        }
        fn probe(&mut self) -> Result<PipeCapacity, String> {
            let bytes = self.readings.pop_front().ok_or("no reading scripted")?;
            Ok(PipeCapacity {
                accepted_bytes: bytes,
                at_least: false,
            })
        }
        fn census(&mut self) -> Result<Attribution, String> {
            let weight = if self.weights.len() > 1 {
                self.weights.pop_front().unwrap()
            } else {
                self.weights.front().copied().unwrap_or_default()
            };
            let sessions = self
                .candidates
                .iter()
                .filter(|candidate| !self.retired.contains(&candidate.run_id))
                .map(|candidate| super::super::census::SessionCount {
                    run_id: candidate.run_id.clone(),
                    session_id: None,
                    job_id: None,
                    family: candidate.family.clone(),
                    state: super::super::census::SessionState::Idle,
                    processes: 1,
                    pipe_fds: 4,
                    pipe_buffer_bytes: self
                        .session_weights
                        .get(&candidate.run_id)
                        .copied()
                        .unwrap_or_default(),
                })
                .collect();
            let mut attribution = Attribution {
                supported: true,
                partial: self.partial_censuses.contains(&self.censuses),
                pipe_buffers_measured: true,
                cairn_pairs: std::collections::HashMap::from([(0, weight as u32)]),
                sessions,
                ..Attribution::default()
            };
            self.censuses += 1;
            if self.orphans {
                for (index, candidate) in self.candidates.iter().enumerate() {
                    let child = ProcessIdentity {
                        pid: 10_000 + index as u32,
                        start_time: StartKey(1, 0),
                    };
                    let pipe = cairn_procmem::PipeEnd {
                        pair: 50_000 + index as u64,
                        buffer_bytes: 65_536,
                    };
                    if self.retired.contains(&candidate.run_id) {
                        attribution.processes.insert(
                            child,
                            super::super::census::CountedProcess {
                                family: "node".into(),
                                pipe_fds: 1,
                                pipes: vec![pipe],
                            },
                        );
                    } else {
                        attribution.cairn_pairs.insert(pipe.pair, pipe.buffer_bytes);
                        attribution
                            .trees
                            .insert(candidate.run_id.clone(), vec![candidate.leader, child]);
                    }
                }
            }
            Ok(attribution)
        }
        fn candidates(&mut self) -> Vec<Candidate> {
            self.candidates
                .iter()
                .filter(|candidate| !self.retired.contains(&candidate.run_id))
                .cloned()
                .collect()
        }
        fn retire(&mut self, candidate: &Candidate) -> RetireAttempt {
            if self.refuse.contains(&candidate.run_id) {
                return RetireAttempt::NotReleasable("a launch holds its job".into());
            }
            if self.fail.contains(&candidate.run_id) {
                return RetireAttempt::Failed("teardown failed".into());
            }
            self.retired.push(candidate.run_id.clone());
            RetireAttempt::Released
        }
        fn await_exit(&mut self, leader: ProcessIdentity) -> bool {
            !self.unconfirmed.iter().any(|run| {
                self.candidates
                    .iter()
                    .any(|c| &c.run_id == run && c.leader == leader)
            })
        }
        fn active_sessions(&mut self) -> usize {
            self.active
        }
        fn wait(&mut self, ms: u64) {
            self.now += ms;
        }
        fn now_ms(&mut self) -> u64 {
            self.now += self.tick_ms;
            self.now
        }
        fn record(&mut self, _: &ReleaseRecord) {
            self.recorded += 1;
        }
    }

    fn pass(script: &mut Script, window: &mut VecDeque<u64>) -> ExperimentResult {
        let initial = script.census().unwrap();
        run_release_pass(script, initial, window)
    }

    fn assert_rate_bound(times: &[u64]) {
        for pair in times.windows(MAX_RELEASES_PER_WINDOW + 1) {
            assert!(
                pair[MAX_RELEASES_PER_WINDOW] - pair[0] >= RELEASE_WINDOW_MS,
                "{} releases inside {} ms: {times:?}",
                MAX_RELEASES_PER_WINDOW + 1,
                RELEASE_WINDOW_MS
            );
        }
    }

    fn times(releases: &[ReleaseRecord]) -> Vec<u64> {
        releases
            .iter()
            .map(|release| release.released_at_ms)
            .collect()
    }

    #[test]
    fn a_host_that_needs_four_releases_gets_four_within_one_engagement() {
        let mut script = Script::new(&[512, 512, 512, 8_192, 1_024, 65_536, 65_536], 8);
        let result = pass(&mut script, &mut VecDeque::new());
        assert_eq!(result.verdict, Reclamation::Recovered, "{}", result.detail);
        assert_eq!(result.releases.len(), 4);
        assert_eq!(script.retired.len(), 4);
        assert_eq!(script.recorded, 4);
        assert_rate_bound(&times(&result.releases));
        assert!(
            script.readings.is_empty(),
            "the confirming reading was taken"
        );
    }

    #[test]
    fn a_flapping_host_is_not_declared_recovered() {
        let mut readings = vec![512];
        for _ in 0..MAX_RELEASES_PER_ROUND {
            readings.extend([65_536, 512]);
        }
        let mut script = Script::new(&readings, 40).falling(10 << 20, 1 << 16, 40);
        let result = pass(&mut script, &mut VecDeque::new());
        assert_ne!(result.verdict, Reclamation::Recovered, "{}", result.detail);
        assert_eq!(result.verdict, Reclamation::Inconclusive);
        assert_eq!(result.releases.len(), MAX_RELEASES_PER_ROUND);
        assert_rate_bound(&times(&result.releases));

        let mut between = Script::new(&[512, 8_192, 8_192, 65_536, 65_536], 5);
        let result = pass(&mut between, &mut VecDeque::new());
        assert_eq!(result.releases.len(), 3);
        assert_eq!(result.verdict, Reclamation::Recovered);
    }

    #[test]
    fn an_exhausted_idle_pool_says_so_naming_the_active_sessions() {
        let mut script = Script::new(&[512, 512, 2_048], 2);
        script.active = 20;
        let result = pass(&mut script, &mut VecDeque::new());
        assert_eq!(result.releases.len(), 2);
        assert_eq!(result.verdict, Reclamation::Inconclusive);
    }

    #[test]
    fn a_round_that_frees_none_of_cairns_pipes_is_not_recovered_and_one_more_is_never_made() {
        let mut script = Script::new(&[512; MAX_RELEASES_PER_ROUND + 1], 20);
        script.weights = VecDeque::from([8 << 20]);
        script.tick_ms = 10_000;
        let result = pass(&mut script, &mut VecDeque::new());
        assert_eq!(
            result.verdict,
            Reclamation::NotRecovered,
            "{}",
            result.detail
        );
        assert_eq!(result.releases.len(), MAX_RELEASES_PER_ROUND);
        assert_eq!(script.retired.len(), MAX_RELEASES_PER_ROUND);
        assert_eq!(script.recorded, MAX_RELEASES_PER_ROUND);
        assert!(
            result.detail.contains("freed none of Cairn's pipe buffers"),
            "{}",
            result.detail
        );

        let mut second = Script::new(&[512; 2 * MAX_RELEASES_PER_ROUND + 2], 30);
        second.weights = (0..=MAX_RELEASES_PER_ROUND as u64)
            .map(|index| (8 << 20) - index * (1 << 16))
            .collect();
        second.tick_ms = 10_000;
        let result = pass(&mut second, &mut VecDeque::new());
        assert_eq!(
            result.verdict,
            Reclamation::NotRecovered,
            "{}",
            result.detail
        );
        assert_eq!(result.releases.len(), 2 * MAX_RELEASES_PER_ROUND);
        assert!(result.detail.contains("round 2"), "{}", result.detail);
    }

    #[test]
    fn flat_readings_while_cairns_weight_falls_run_more_rounds_and_never_latch() {
        let releases = MAX_ROUNDS_PER_ENGAGEMENT * MAX_RELEASES_PER_ROUND;
        let mut script = Script::new(&vec![512; releases + MAX_ROUNDS_PER_ENGAGEMENT + 1], 50)
            .falling(10 << 20, 1 << 16, releases + 1);
        script.tick_ms = 10_000;
        let result = pass(&mut script, &mut VecDeque::new());
        assert_eq!(
            result.verdict,
            Reclamation::Inconclusive,
            "{}",
            result.detail
        );
        assert_eq!(result.releases.len(), releases);
        let times = times(&result.releases);
        assert_rate_bound(&times);
        for boundary in (MAX_RELEASES_PER_ROUND..releases).step_by(MAX_RELEASES_PER_ROUND) {
            assert!(
                times[boundary] - times[boundary - 1] >= ROUND_COOLDOWN_MS,
                "round boundary {boundary}: {times:?}"
            );
        }
        assert!(
            result
                .detail
                .contains("freed 2.5 MiB of Cairn's pipe buffers (10.0→7.5 MiB)")
                && result.detail.contains("rounds"),
            "{}",
            result.detail
        );
    }

    #[test]
    fn a_partial_census_at_either_end_of_a_round_never_latches() {
        for partial in [0, MAX_RELEASES_PER_ROUND] {
            let mut script = Script::new(&[512; MAX_RELEASES_PER_ROUND + 2], 20);
            script.weights = VecDeque::from([2 << 20]);
            script.partial_censuses.insert(partial);
            script.tick_ms = 10_000;
            let result = pass(&mut script, &mut VecDeque::new());
            assert_eq!(
                result.verdict,
                Reclamation::Inconclusive,
                "partial census {partial}: {}",
                result.detail
            );
            assert!(result.detail.contains("partial"), "{}", result.detail);
        }
    }

    #[test]
    fn the_next_round_is_judged_from_a_baseline_taken_after_the_cooldown() {
        const MIB: u64 = 1 << 20;
        let mut weights: Vec<u64> = (0..=MAX_RELEASES_PER_ROUND as u64)
            .map(|index| 8 * MIB - index * MIB / 10)
            .collect();
        weights.push(9 * MIB);
        weights.extend((1..=MAX_RELEASES_PER_ROUND as u64).map(|index| 9 * MIB - index * MIB / 10));
        let mut script = Script::new(&[512; 3 * MAX_RELEASES_PER_ROUND + 4], 40);
        script.weights = weights.into();
        script.tick_ms = 10_000;
        let result = pass(&mut script, &mut VecDeque::new());
        assert!(
            result.releases.len() > 2 * MAX_RELEASES_PER_ROUND,
            "round 3 ran: {}",
            result.detail
        );
        assert!(result.detail.contains("round 3"), "{}", result.detail);
    }

    #[test]
    fn an_orphan_that_keeps_its_pipes_is_not_counted_as_freed() {
        let mut script = Script::new(&[512; MAX_RELEASES_PER_ROUND + 2], 20);
        script.weights = VecDeque::from([1 << 20]);
        script.orphans = true;
        script.tick_ms = 10_000;
        let result = pass(&mut script, &mut VecDeque::new());
        assert_eq!(
            result.verdict,
            Reclamation::NotRecovered,
            "{}",
            result.detail
        );
        assert_eq!(result.releases.len(), MAX_RELEASES_PER_ROUND);
        assert!(result
            .releases
            .iter()
            .all(|release| release.surviving_descendants.len() == 1));
    }

    #[test]
    fn the_largest_holder_goes_first_and_relevance_breaks_ties() {
        let mut script = Script::new(&[512; 10], 4);
        script.session_weights = [
            ("run-0", 100),
            ("run-1", 300),
            ("run-2", 100),
            ("run-3", 200),
        ]
        .into_iter()
        .map(|(run, weight)| (run.to_string(), weight))
        .collect();
        let result = pass(&mut script, &mut VecDeque::new());
        assert_eq!(
            script.retired,
            vec!["run-1", "run-3", "run-0", "run-2"],
            "{}",
            result.detail
        );
    }

    #[test]
    fn no_more_than_three_releases_in_fifteen_seconds_across_engagements() {
        let mut window = VecDeque::new();
        let mut first = Script::new(&[512, 512, 512], 2);
        let first_result = pass(&mut first, &mut window);
        assert_eq!(first_result.releases.len(), 2);
        let mut second = Script::new(&[512, 512, 512, 512, 512], 2);
        second.now = first.now;
        let second_result = pass(&mut second, &mut window);
        assert_eq!(second_result.releases.len(), 2);
        let mut all = times(&first_result.releases);
        all.extend(times(&second_result.releases));
        assert_rate_bound(&all);
    }

    #[test]
    fn a_recovered_reading_is_confirmed_before_the_pass_ends() {
        let mut once = Script::new(&[512, 65_536, 65_536], 3);
        let result = pass(&mut once, &mut VecDeque::new());
        assert_eq!(result.verdict, Reclamation::Recovered);
        assert_eq!(once.retired.len(), 1);

        let mut healthy = Script::new(&[65_536, 65_536], 3);
        let result = pass(&mut healthy, &mut VecDeque::new());
        assert!(healthy.retired.is_empty(), "{:?}", healthy.retired);
        assert_eq!(result.verdict, Reclamation::Skipped);

        let mut cleared = Script::new(&[512, 512, 512], 3);
        cleared.floor = vec![
            DEGRADED,
            FloorNow {
                cleared: true,
                phase: None,
            },
        ];
        let result = pass(&mut cleared, &mut VecDeque::new());
        assert_eq!(cleared.retired.len(), 1);
        assert_eq!(result.verdict, Reclamation::Recovered);
    }

    #[test]
    fn a_fenced_candidate_costs_no_budget_and_refusals_are_bounded() {
        let mut script = Script::new(&[512; 20], 7);
        script.tick_ms = 10_000;
        script.refuse.insert("run-0".into());
        script.refuse.insert("run-1".into());
        let result = pass(&mut script, &mut VecDeque::new());
        assert_eq!(result.releases.len(), 5, "two refusals took no budget");
        assert_eq!(
            result
                .releases
                .iter()
                .map(|release| release.candidate.run_id.as_str())
                .collect::<Vec<_>>(),
            vec!["run-2", "run-3", "run-4", "run-5", "run-6"]
        );

        let mut stubborn = Script::new(&[512; 20], 7);
        for index in 0..7 {
            stubborn.refuse.insert(format!("run-{index}"));
        }
        let result = pass(&mut stubborn, &mut VecDeque::new());
        assert!(result.releases.is_empty());
        assert_eq!(result.verdict, Reclamation::Inconclusive);
    }

    #[test]
    fn an_unconfirmed_exit_or_a_failed_teardown_stops_the_pass() {
        let mut script = Script::new(&[512, 512, 512, 512], 3);
        script.unconfirmed.insert("run-0".into());
        let result = pass(&mut script, &mut VecDeque::new());
        assert_eq!(result.releases.len(), 1);
        assert!(!result.releases[0].leader_exit_confirmed);
        assert_eq!(result.verdict, Reclamation::Inconclusive);

        let mut failing = Script::new(&[512, 512], 3);
        failing.fail.insert("run-0".into());
        let result = pass(&mut failing, &mut VecDeque::new());
        assert!(result.releases.is_empty());
        assert_eq!(result.verdict, Reclamation::Inconclusive);
        assert!(
            result.detail.contains("teardown failed"),
            "{}",
            result.detail
        );
    }

    #[test]
    fn a_cleared_or_expired_floor_or_no_candidate_releases_nothing() {
        let mut cleared = Script::new(&[512], 1);
        cleared.floor = vec![FloorNow {
            cleared: true,
            phase: None,
        }];
        let result = pass(&mut cleared, &mut VecDeque::new());
        assert_eq!(result.verdict, Reclamation::Skipped);
        let mut stale = Script::new(&[512], 1);
        stale.floor = vec![FloorNow {
            cleared: false,
            phase: Some(HoldPhase::Stale),
        }];
        assert_eq!(
            pass(&mut stale, &mut VecDeque::new()).verdict,
            Reclamation::Skipped
        );
        let mut empty = Script::new(&[512], 0);
        let result = pass(&mut empty, &mut VecDeque::new());
        assert_eq!(result.verdict, Reclamation::Inconclusive);
    }

    #[test]
    fn descendants_alive_after_the_release_are_named() {
        use super::super::census::CountedProcess;
        let leader = candidate("run-0", 100).leader;
        let child = ProcessIdentity {
            pid: 101,
            start_time: StartKey(101, 0),
        };
        let mut initial = Attribution::default();
        initial.trees.insert("run-0".into(), vec![leader, child]);
        struct Orphaning(Script, ProcessIdentity);
        impl ReleaseWorld for Orphaning {
            fn floor(&mut self) -> FloorNow {
                self.0.floor()
            }
            fn probe(&mut self) -> Result<PipeCapacity, String> {
                self.0.probe()
            }
            fn census(&mut self) -> Result<Attribution, String> {
                let mut after = Attribution::default();
                after.processes.insert(
                    self.1,
                    CountedProcess {
                        family: "node".into(),
                        pipe_fds: 6,
                        pipes: Vec::new(),
                    },
                );
                Ok(after)
            }
            fn candidates(&mut self) -> Vec<Candidate> {
                self.0.candidates()
            }
            fn retire(&mut self, candidate: &Candidate) -> RetireAttempt {
                self.0.retire(candidate)
            }
            fn await_exit(&mut self, leader: ProcessIdentity) -> bool {
                self.0.await_exit(leader)
            }
            fn active_sessions(&mut self) -> usize {
                self.0.active_sessions()
            }
            fn wait(&mut self, ms: u64) {
                self.0.wait(ms)
            }
            fn now_ms(&mut self) -> u64 {
                self.0.now_ms()
            }
            fn record(&mut self, release: &ReleaseRecord) {
                self.0.record(release)
            }
        }
        let mut world = Orphaning(Script::new(&[512, 512], 1), child);
        let result = run_release_pass(&mut world, initial, &mut VecDeque::new());
        assert_eq!(
            result.releases[0].surviving_descendants,
            vec![SurvivingProcess {
                pid: 101,
                family: "node".into(),
                pipe_fds: 6
            }]
        );
    }
}
