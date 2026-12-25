use cairn_common::pipe_health::HoldPhase;
use cairn_common::pipe_health::PipeCapacity;
use cairn_core::internal::orchestrator::pipe_floor::census::Attribution;
use cairn_core::internal::orchestrator::pipe_floor::release::*;
use cairn_core_base::storage::pipe_floor::Reclamation;
use cairn_procmem::identity::StartKey;
use cairn_procmem::ProcessIdentity;
use std::collections::HashSet;
use std::collections::VecDeque;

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
            .map(
                |candidate| cairn_core::internal::orchestrator::pipe_floor::census::SessionCount {
                    run_id: candidate.run_id.clone(),
                    session_id: None,
                    job_id: None,
                    family: candidate.family.clone(),
                    state:
                        cairn_core::internal::orchestrator::pipe_floor::census::SessionState::Idle,
                    processes: 1,
                    pipe_fds: 4,
                    pipe_buffer_bytes: self
                        .session_weights
                        .get(&candidate.run_id)
                        .copied()
                        .unwrap_or_default(),
                },
            )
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
                        cairn_core::internal::orchestrator::pipe_floor::census::CountedProcess {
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
    let mut script = Script::new(&vec![512; releases + MAX_ROUNDS_PER_ENGAGEMENT + 1], 50).falling(
        10 << 20,
        1 << 16,
        releases + 1,
    );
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
    use cairn_core::internal::orchestrator::pipe_floor::census::CountedProcess;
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
