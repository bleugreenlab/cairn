use cairn_core::internal::agent_process::gc::ChosenIdle;
use cairn_core::internal::agent_process::gc::PipeBudgetEvictions;
use cairn_core::internal::orchestrator::pipe_floor::budget::*;
use cairn_core::internal::orchestrator::pipe_floor::census::Attribution;
use cairn_core::internal::orchestrator::pipe_floor::census::SessionCount;
use cairn_core::internal::orchestrator::pipe_floor::census::SessionState;
use cairn_core::internal::orchestrator::pipe_floor::release::RetireAttempt;
use cairn_core::internal::orchestrator::pipe_floor::PipeFloorShared;
use std::collections::HashMap;
use std::sync::atomic::Ordering;

struct World {
    idle: Vec<(String, u64)>,
    active: Vec<(String, u64)>,
    host: u64,
    refuse: Vec<String>,
    viewed: Vec<String>,
    protected: u64,
    weighed: Vec<String>,
    retired: Vec<String>,
    now: u64,
}

impl World {
    fn new(idle: usize, each: u64) -> Self {
        Self {
            idle: (0..idle)
                .map(|index| (format!("run-{index}"), each))
                .collect(),
            active: Vec::new(),
            host: 0,
            refuse: Vec::new(),
            viewed: Vec::new(),
            protected: 0,
            weighed: Vec::new(),
            retired: Vec::new(),
            now: 10 * HOUR_MS,
        }
    }
}

fn session(run: &str, state: SessionState, bytes: u64) -> SessionCount {
    SessionCount {
        run_id: run.to_string(),
        session_id: None,
        job_id: None,
        family: "claude-cli".into(),
        state,
        processes: 2,
        pipe_fds: 8,
        pipe_buffer_bytes: bytes,
    }
}

impl BudgetWorld for World {
    fn census(&mut self) -> Result<Attribution, String> {
        let idle = self
            .idle
            .iter()
            .filter(|(run, _)| !self.retired.contains(run))
            .map(|(run, bytes)| session(run, SessionState::Idle, *bytes));
        let active = self
            .active
            .iter()
            .map(|(run, bytes)| session(run, SessionState::Active, *bytes));
        Ok(Attribution {
            supported: true,
            pipe_buffers_measured: true,
            sessions: idle.chain(active).collect(),
            host_pipe_buffer_bytes: self.host,
            ..Attribution::default()
        })
    }
    fn plan(&mut self, weights: &HashMap<String, u64>, budget: u64) -> PipeBudgetEvictions {
        self.weighed = weights.keys().cloned().collect();
        let candidate_bytes = weights.values().sum::<u64>();
        let idle_bytes = candidate_bytes + self.protected;
        let mut runs: Vec<String> = weights.keys().cloned().collect();
        runs.sort_by_key(|run| run[4..].parse::<usize>().unwrap());
        let mut remaining = idle_bytes;
        let mut chosen = Vec::new();
        for run in runs {
            if remaining <= budget {
                break;
            }
            remaining -= weights[&run];
            chosen.push(run);
        }
        PipeBudgetEvictions {
            idle_count: weights.len(),
            idle_bytes,
            protected_bytes: self.protected,
            candidate_bytes,
            over_after: remaining.saturating_sub(budget),
            chosen: chosen
                .iter()
                .map(|run| {
                    let idle = ChosenIdle {
                        idle_secs: 600,
                        blocked: false,
                        viewed: self.viewed.contains(run),
                    };
                    (run.clone(), idle)
                })
                .collect(),
            runs: chosen,
        }
    }
    fn retire(&mut self, run_id: &str) -> RetireAttempt {
        if self.refuse.iter().any(|run| run == run_id) {
            return RetireAttempt::NotReleasable("a launch holds its job".into());
        }
        self.retired.push(run_id.to_string());
        RetireAttempt::Released
    }
    fn now_ms(&mut self) -> u64 {
        self.now
    }
}

const KIB: u64 = 1024;
const MIB: u64 = 1024 * KIB;

#[test]
fn the_budget_is_six_mib() {
    assert_eq!(IDLE_PIPE_BUDGET_BYTES, 6 * MIB);
}

#[test]
fn a_tick_retires_at_most_ten_and_the_next_finishes_the_trim() {
    let shared = PipeFloorShared::default();
    let mut world = World::new(80, 112 * KIB);
    let outcome = tick(&mut world, &shared).unwrap();
    assert_eq!(outcome.retired, MAX_RETIRES_PER_TICK);
    assert_eq!(tick(&mut world, &shared).unwrap().retired, 10);
    assert_eq!(tick(&mut world, &shared).unwrap().retired, 6);
    assert_eq!(tick(&mut world, &shared).unwrap().retired, 0);
    let report = shared.budget.report();
    assert!(report.idle_bytes <= IDLE_PIPE_BUDGET_BYTES, "{report:?}");
    assert_eq!(report.idle_count, 54);
    assert_eq!(report.retired_at_ms.len(), 26);
    assert_eq!(report.stuck, None);
    assert_eq!(&world.retired[..2], ["run-0", "run-1"]);
    assert!(
        render(&report).contains("26 retired in the last hour"),
        "{}",
        render(&report)
    );

    world.now += HOUR_MS;
    tick(&mut world, &shared).unwrap();
    assert!(shared.budget.report().retired_at_ms.is_empty());
}

#[test]
fn a_tick_waits_while_a_release_pass_holds_the_floor() {
    let shared = PipeFloorShared::default();
    let mut world = World::new(60, 112 * KIB);
    let held = shared.window.lock().unwrap();
    assert_eq!(tick(&mut world, &shared), None);
    assert!(world.retired.is_empty());
    drop(held);
    assert!(tick(&mut world, &shared).is_some());
}

#[test]
fn a_stuck_state_is_reported_once_as_it_begins_and_once_as_it_ends() {
    let shared = PipeFloorShared::default();
    let mut world = World::new(2, 64 * KIB);
    world.protected = 7 * MIB;
    let first = tick(&mut world, &shared).unwrap();
    assert_eq!(first.stuck_began, Some(Stuck::ProtectedOverBudget));
    assert_eq!(first.retired, 2, "every candidate still goes");
    let second = tick(&mut world, &shared).unwrap();
    assert_eq!((second.stuck_began, second.stuck_ended), (None, None));
    assert!(render(&shared.budget.report()).contains("stuck: protected idle sessions"));
    world.protected = 0;
    let third = tick(&mut world, &shared).unwrap();
    assert_eq!(third.stuck_ended, Some(Stuck::ProtectedOverBudget));
    assert_eq!(third.stuck_began, None);

    let shared = PipeFloorShared::default();
    let mut world = World::new(80, 112 * KIB);
    world.refuse = (0..80).map(|index| format!("run-{index}")).collect();
    assert_eq!(
        tick(&mut world, &shared).unwrap().stuck_began,
        Some(Stuck::AllRefused)
    );
    assert_eq!(tick(&mut world, &shared).unwrap().stuck_began, None);
}

#[test]
fn a_tick_reports_active_and_host_headroom() {
    let shared = PipeFloorShared::default();
    let mut world = World::new(2, 64 * KIB);
    world.active = (0..3)
        .map(|index| (format!("active-{index}"), 280 * KIB))
        .collect();
    world.host = 9 * MIB;
    assert_eq!(tick(&mut world, &shared).unwrap().retired, 0);
    let report = shared.budget.report();
    assert_eq!(report.active_count, 3);
    assert_eq!(report.active_bytes, 840 * KIB);
    assert_eq!(report.host_bytes, 9 * MIB);
    assert!(
        world.weighed.iter().all(|run| run.starts_with("run-")),
        "active sessions are never weighed: {:?}",
        world.weighed
    );
    let line = render(&report);
    assert!(line.contains("3 active sessions hold 0.8 MiB"), "{line}");
    assert!(line.contains("host pipe buffers 9.0 MiB"), "{line}");
    assert!(!line.contains("protected"), "{line}");
}

#[test]
fn a_retire_reports_each_victims_bonuses_and_the_pools_split() {
    let shared = PipeFloorShared::default();
    let mut world = World::new(80, 112 * KIB);
    world.protected = MIB;
    let outcome = tick(&mut world, &shared).unwrap();
    assert_eq!(outcome.retired, 10);
    let line = outcome.retire_line.unwrap();
    assert!(line.contains("freeing 1146880 B"), "{line}");
    assert!(
        line.contains("idle sessions held 10223616 B of 6291456 B"),
        "{line}"
    );
    assert!(
        line.contains("(protected 1048576 B, evictable 9175040 B)"),
        "{line}"
    );
    assert!(line.contains("run-0 (idle 600s, 114688 B)"), "{line}");
    let report = shared.budget.report();
    assert_eq!(report.protected_bytes, MIB);
    assert_eq!(report.candidate_bytes, 70 * 112 * KIB);
    assert_eq!(report.idle_bytes, MIB + 70 * 112 * KIB);
    assert!(render(&report).contains("(protected 1.0 MiB)"));

    let viewed = ChosenIdle {
        idle_secs: 7,
        blocked: false,
        viewed: true,
    };
    assert_eq!(
        describe_victim("run-0", Some(&viewed), 280 * KIB),
        "run-0 (idle 7s, 286720 B, viewed)"
    );
    let both = ChosenIdle {
        blocked: true,
        ..viewed
    };
    assert_eq!(
        describe_victim("run-1", Some(&both), 10),
        "run-1 (idle 7s, 10 B, blocked, viewed)"
    );
    assert_eq!(describe_victim("run-2", None, 10), "run-2 (idle ?, 10 B)");
}

#[test]
fn a_lost_claim_leaves_the_winners_claim_held() {
    let state = BudgetState::default();
    let held = state.claim().expect("the first claim wins");
    assert!(state.claim().is_none());
    assert!(state.claim().is_none());
    assert!(state.in_flight.load(Ordering::Acquire), "still held");
    drop(held);
    assert!(state.claim().is_some());
}

#[test]
fn an_unmeasured_or_partial_census_does_nothing() {
    struct Partial(World);
    impl BudgetWorld for Partial {
        fn census(&mut self) -> Result<Attribution, String> {
            Ok(Attribution {
                partial: true,
                ..self.0.census()?
            })
        }
        fn plan(&mut self, weights: &HashMap<String, u64>, budget: u64) -> PipeBudgetEvictions {
            self.0.plan(weights, budget)
        }
        fn retire(&mut self, run_id: &str) -> RetireAttempt {
            self.0.retire(run_id)
        }
        fn now_ms(&mut self) -> u64 {
            self.0.now_ms()
        }
    }
    let shared = PipeFloorShared::default();
    let mut partial = Partial(World::new(60, 112 * KIB));
    assert_eq!(tick(&mut partial, &shared), None);
    assert!(partial.0.retired.is_empty());
    assert!(!shared.budget.report().measured);

    struct Unmeasured(World);
    impl BudgetWorld for Unmeasured {
        fn census(&mut self) -> Result<Attribution, String> {
            Ok(Attribution {
                pipe_buffers_measured: false,
                ..self.0.census()?
            })
        }
        fn plan(&mut self, weights: &HashMap<String, u64>, budget: u64) -> PipeBudgetEvictions {
            self.0.plan(weights, budget)
        }
        fn retire(&mut self, run_id: &str) -> RetireAttempt {
            self.0.retire(run_id)
        }
        fn now_ms(&mut self) -> u64 {
            self.0.now_ms()
        }
    }
    let shared = PipeFloorShared::default();
    let mut world = Unmeasured(World::new(60, 112 * KIB));
    assert_eq!(tick(&mut world, &shared), None);
    assert!(world.0.retired.is_empty());
    assert!(!shared.budget.report().measured);
}
