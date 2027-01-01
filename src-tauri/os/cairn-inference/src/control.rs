use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::{Deserialize, Serialize};

use crate::machine::MachineName;
use crate::profile::{InferenceProfile, MemoryPerMachine};

pub const START_TIMEOUT_SECS: u64 = 1_800;
pub const STOP_TIMEOUT_SECS: u64 = 600;
pub const STOPPED_HEALTH_WAIT_SECS: u64 = 120;
pub const FIT_WAIT_SECS: u64 = 900;
pub const REPORT_SLACK_SECS: u64 = 120;
pub const START_REPORT_BOUND_SECS: u64 = START_TIMEOUT_SECS + STOP_TIMEOUT_SECS + REPORT_SLACK_SECS;
pub const STOP_REPORT_BOUND_SECS: u64 =
    STOP_TIMEOUT_SECS + STOPPED_HEALTH_WAIT_SECS + REPORT_SLACK_SECS;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "camelCase")]
pub enum Phase {
    Stopped {
        since_ms: i64,
    },
    Reserving {
        since_ms: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        waiting_on: Option<String>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        withheld: bool,
    },
    Starting {
        since_ms: i64,
        requested_ms: i64,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        leftover: Leftover,
    },
    Healthy {
        since_ms: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        load_ms: Option<u64>,
    },
    Stopping {
        since_ms: i64,
    },
    Failed {
        at_ms: i64,
        reason: String,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        was_healthy: bool,
        #[serde(default, skip_serializing_if = "FailureCause::is_profile")]
        cause: FailureCause,
    },
}

// WHY: classified where the failure is observed, never parsed back out of its reason text.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum FailureCause {
    #[default]
    Profile,
    Infrastructure,
}

impl FailureCause {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Profile => "profile",
            Self::Infrastructure => "infrastructure",
        }
    }

    pub fn parse(stored: &str) -> Self {
        match stored {
            "infrastructure" => Self::Infrastructure,
            _ => Self::Profile,
        }
    }

    pub fn is_profile(&self) -> bool {
        *self == Self::Profile
    }
}

impl Phase {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Stopped { .. } => "stopped",
            Self::Reserving { .. } => "reserving",
            Self::Starting { .. } => "starting",
            Self::Healthy { .. } => "healthy",
            Self::Stopping { .. } => "stopping",
            Self::Failed { .. } => "failed",
        }
    }

    pub fn reserves(&self) -> bool {
        matches!(
            self,
            Self::Reserving { .. }
                | Self::Starting { .. }
                | Self::Healthy { .. }
                | Self::Stopping { .. }
        )
    }

    pub fn since_ms(&self) -> i64 {
        match self {
            Self::Stopped { since_ms }
            | Self::Reserving { since_ms, .. }
            | Self::Starting { since_ms, .. }
            | Self::Healthy { since_ms, .. }
            | Self::Stopping { since_ms } => *since_ms,
            Self::Failed { at_ms, .. } => *at_ms,
        }
    }

    pub fn command_in_flight(&self) -> bool {
        matches!(self, Self::Starting { .. } | Self::Stopping { .. })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Request {
    Start,
    Stop,
}

impl Request {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Start => "start",
            Self::Stop => "stop",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal(pub String);

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Refusal {}

pub fn request(current: Option<&Phase>, request: Request, now_ms: i64) -> Result<Phase, Refusal> {
    match (request, current) {
        (Request::Start, None | Some(Phase::Stopped { .. } | Phase::Failed { .. })) => {
            Ok(Phase::Reserving {
                since_ms: now_ms,
                waiting_on: None,
                withheld: false,
            })
        }
        (Request::Start, Some(Phase::Reserving { .. } | Phase::Starting { .. })) => {
            Err(Refusal("it is already starting".into()))
        }
        (Request::Start, Some(Phase::Healthy { .. })) => {
            Err(Refusal("it is already healthy".into()))
        }
        (Request::Start, Some(Phase::Stopping { .. })) => Err(Refusal(
            "it is stopping; start it again once it has stopped".into(),
        )),
        (Request::Stop, Some(Phase::Stopping { .. })) => {
            Err(Refusal("it is already stopping".into()))
        }
        (Request::Stop, Some(Phase::Reserving { .. })) => Ok(Phase::Stopped { since_ms: now_ms }),
        // WHY: never a no-op, even when stopped, since the deployment may have been started
        // outside Cairn.
        (Request::Stop, _) => Ok(Phase::Stopping { since_ms: now_ms }),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Report {
    Starting,
    Healthy { ran_start: bool },
    Stopping,
    Stopped,
    Failed { reason: String, cause: FailureCause },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Observation {
    StartSent { leftover: Leftover },
    NotSent { reason: String },
    Report(Report),
    Probed { healthy: bool },
    Lost { reason: String },
    Waiting { on: String },
    Withheld { on: String },
    Overdue { reason: String },
}

pub fn observe(current: &Phase, observation: Observation, now_ms: i64) -> Option<Phase> {
    use Observation as O;
    match (current, observation) {
        (Phase::Reserving { since_ms, .. }, O::StartSent { leftover }) => Some(Phase::Starting {
            since_ms: now_ms,
            requested_ms: *since_ms,
            leftover,
        }),
        (
            Phase::Reserving {
                since_ms,
                waiting_on,
                withheld,
            },
            O::Waiting { on },
        ) => {
            let changed = *withheld || waiting_on.as_deref() != Some(on.as_str());
            changed.then_some(Phase::Reserving {
                since_ms: if *withheld { now_ms } else { *since_ms },
                waiting_on: Some(on),
                withheld: false,
            })
        }
        (
            Phase::Reserving {
                since_ms,
                waiting_on,
                withheld,
            },
            O::Withheld { on },
        ) => {
            let changed = !*withheld || waiting_on.as_deref() != Some(on.as_str());
            changed.then_some(Phase::Reserving {
                since_ms: *since_ms,
                waiting_on: Some(on),
                withheld: true,
            })
        }
        (
            Phase::Reserving { .. } | Phase::Starting { .. } | Phase::Stopping { .. },
            O::NotSent { reason } | O::Overdue { reason },
        ) => Some(Phase::Failed {
            at_ms: now_ms,
            reason,
            was_healthy: false,
            cause: FailureCause::Infrastructure,
        }),
        (Phase::Reserving { .. }, O::Probed { healthy: true }) => Some(Phase::Healthy {
            since_ms: now_ms,
            load_ms: None,
        }),
        (Phase::Starting { since_ms, .. }, O::Report(Report::Healthy { ran_start })) => {
            Some(Phase::Healthy {
                since_ms: now_ms,
                load_ms: ran_start.then(|| now_ms.saturating_sub(*since_ms).max(0) as u64),
            })
        }
        (Phase::Starting { since_ms, .. }, O::Probed { healthy: true }) => Some(Phase::Healthy {
            since_ms: now_ms,
            load_ms: Some(now_ms.saturating_sub(*since_ms).max(0) as u64),
        }),
        (Phase::Starting { .. } | Phase::Healthy { .. }, O::Lost { reason }) => {
            Some(Phase::Failed {
                at_ms: now_ms,
                reason,
                was_healthy: matches!(current, Phase::Healthy { .. }),
                cause: FailureCause::Profile,
            })
        }
        (
            Phase::Starting { .. } | Phase::Stopping { .. },
            O::Report(Report::Failed { reason, cause }),
        ) => Some(Phase::Failed {
            at_ms: now_ms,
            reason,
            was_healthy: false,
            cause,
        }),
        (Phase::Stopping { .. }, O::Report(Report::Stopped)) => {
            Some(Phase::Stopped { since_ms: now_ms })
        }
        (Phase::Stopped { .. } | Phase::Failed { .. }, O::Probed { healthy: true }) => {
            Some(Phase::Healthy {
                since_ms: now_ms,
                load_ms: None,
            })
        }
        (Phase::Healthy { .. }, O::Probed { healthy: false }) => Some(Phase::Failed {
            at_ms: now_ms,
            reason: "it stopped answering its health check".into(),
            was_healthy: true,
            cause: FailureCause::Profile,
        }),
        _ => None,
    }
}

pub fn keeps_start_command(before: &Phase, after: &Phase) -> bool {
    matches!(
        (before, after),
        (Phase::Starting { .. }, Phase::Healthy { .. })
    )
}

pub fn late_start_failure<'a>(current: &Phase, report: &'a Report) -> Option<&'a str> {
    match (current, report) {
        (Phase::Healthy { .. }, Report::Failed { reason, .. }) => Some(reason),
        _ => None,
    }
}

pub const LOADED_SHARE: (u64, u64) = (1, 2);
pub const GONE_SHARE: (u64, u64) = (1, 10);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EngineIdentity {
    pub pid: u32,
    pub launched: String,
}

pub type Leftover = BTreeMap<MachineName, Option<EngineIdentity>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Allocation {
    pub held_bytes: Option<u64>,
    pub footprint_bytes: Option<u64>,
    pub engine: Option<EngineIdentity>,
    pub engine_unlisted: bool,
}

impl Allocation {
    fn unloaded(&self) -> bool {
        self.engine_unlisted
            || matches!(
                (self.held_bytes, self.footprint_bytes),
                (Some(held), Some(footprint)) if held < share(footprint, LOADED_SHARE)
            )
    }

    fn replaces(&self, previous: &Option<EngineIdentity>) -> bool {
        matches!((&self.engine, previous), (Some(engine), Some(previous)) if engine != previous)
    }
}

pub fn leftover(allocations: &BTreeMap<MachineName, Allocation>) -> Leftover {
    allocations
        .iter()
        .filter(|(_, allocation)| !allocation.unloaded())
        .map(|(machine, allocation)| (machine.clone(), allocation.engine.clone()))
        .collect()
}

fn share(bytes: u64, (num, den): (u64, u64)) -> u64 {
    bytes / den * num
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AllocationWatch {
    peaks: BTreeMap<MachineName, u64>,
    replaced: BTreeSet<MachineName>,
}

impl AllocationWatch {
    pub fn observe_start(
        &mut self,
        allocations: &BTreeMap<MachineName, Allocation>,
        leftover: &Leftover,
    ) -> Option<String> {
        let mut own = allocations.clone();
        own.retain(|machine, allocation| {
            let Some(previous) = leftover.get(machine) else {
                return true;
            };
            if allocation.unloaded() || allocation.replaces(previous) {
                self.replaced.insert(machine.clone());
            }
            self.replaced.contains(machine)
        });
        self.observe(&own)
    }

    pub fn observe(&mut self, allocations: &BTreeMap<MachineName, Allocation>) -> Option<String> {
        for (machine, allocation) in allocations {
            let (Some(held), Some(footprint)) = (allocation.held_bytes, allocation.footprint_bytes)
            else {
                continue;
            };
            if footprint == 0 {
                continue;
            }
            if held >= share(footprint, LOADED_SHARE) {
                let peak = self.peaks.entry(machine.clone()).or_default();
                *peak = (*peak).max(held);
                continue;
            }
            if let Some(peak) = self.peaks.get(machine) {
                if held < share(footprint, GONE_SHARE) {
                    return Some(format!(
                        "its engine is gone: the memory it held on {machine} fell to {} after reaching {} (its footprint is {})",
                        gib(held),
                        gib(*peak),
                        gib(footprint)
                    ));
                }
            }
        }
        None
    }
}

pub fn overdue(phase: &Phase, now_ms: i64) -> Option<String> {
    let elapsed_s = |since: i64| (now_ms.saturating_sub(since).max(0) / 1_000) as u64;
    match phase {
        Phase::Reserving {
            since_ms,
            waiting_on,
            withheld: false,
        } if elapsed_s(*since_ms) > FIT_WAIT_SECS => Some(format!(
            "the start was not sent within {} minutes{}",
            FIT_WAIT_SECS / 60,
            waiting_on
                .as_deref()
                .map(|on| format!(": {on}"))
                .unwrap_or_default()
        )),
        Phase::Starting { since_ms, .. } if elapsed_s(*since_ms) > START_REPORT_BOUND_SECS => {
            Some(format!(
                "the head did not report on the start within {} minutes",
                START_REPORT_BOUND_SECS / 60
            ))
        }
        Phase::Stopping { since_ms } if elapsed_s(*since_ms) > STOP_REPORT_BOUND_SECS => {
            Some(format!(
                "the head did not report on the stop within {} minutes",
                STOP_REPORT_BOUND_SECS / 60
            ))
        }
        _ => None,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LoadOutcome {
    Healthy { load_ms: u64 },
    Failed { reason: String },
}

pub fn finished_load(before: &Phase, after: &Phase) -> Option<LoadOutcome> {
    match (before, after) {
        (
            Phase::Starting { .. },
            Phase::Healthy {
                load_ms: Some(load_ms),
                ..
            },
        ) => Some(LoadOutcome::Healthy { load_ms: *load_ms }),
        (Phase::Reserving { .. } | Phase::Starting { .. }, Phase::Failed { reason, .. }) => {
            Some(LoadOutcome::Failed {
                reason: reason.clone(),
            })
        }
        _ => None,
    }
}

pub fn gib(bytes: u64) -> String {
    format!("{:.1} GiB", bytes as f64 / (1u64 << 30) as f64)
}

pub fn stated_need(profile: &InferenceProfile) -> Option<u64> {
    match profile.requirements.memory? {
        MemoryPerMachine::Unified { system } => Some(system.0),
        MemoryPerMachine::Discrete { vram, .. } => Some(vram.0),
    }
}

pub fn shares_memory_with_batches(profile: &InferenceProfile) -> bool {
    !matches!(
        profile.requirements.memory,
        Some(MemoryPerMachine::Discrete { .. })
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const T0: i64 = 1_000_000;

    fn reserving() -> Phase {
        Phase::Reserving {
            since_ms: T0,
            waiting_on: None,
            withheld: false,
        }
    }

    fn starting() -> Phase {
        Phase::Starting {
            since_ms: T0 + 5_000,
            requested_ms: T0,
            leftover: Leftover::new(),
        }
    }

    #[test]
    fn a_start_reserves_then_sends_then_measures_the_load() {
        let phase = request(None, Request::Start, T0).unwrap();
        assert_eq!(phase, reserving());
        assert!(phase.reserves());
        let phase = observe(
            &phase,
            Observation::StartSent {
                leftover: Leftover::new(),
            },
            T0 + 5_000,
        )
        .unwrap();
        assert_eq!(phase, starting());
        assert_eq!(
            observe(&phase, Observation::Report(Report::Starting), T0 + 6_000),
            None,
            "a report of the phase it is already in changes nothing"
        );
        let healthy = observe(
            &phase,
            Observation::Report(Report::Healthy { ran_start: true }),
            T0 + 65_000,
        )
        .unwrap();
        assert_eq!(
            healthy,
            Phase::Healthy {
                since_ms: T0 + 65_000,
                load_ms: Some(60_000)
            },
            "the load is timed from the command, not from the wait to fit"
        );
        assert_eq!(
            finished_load(&phase, &healthy),
            Some(LoadOutcome::Healthy { load_ms: 60_000 })
        );
    }

    #[test]
    fn a_model_already_answering_is_adopted_without_a_measured_load() {
        let healthy = observe(
            &starting(),
            Observation::Report(Report::Healthy { ran_start: false }),
            T0 + 6_000,
        )
        .unwrap();
        assert_eq!(
            healthy,
            Phase::Healthy {
                since_ms: T0 + 6_000,
                load_ms: None
            }
        );
        assert_eq!(finished_load(&starting(), &healthy), None);
        let adopted = observe(&reserving(), Observation::Probed { healthy: true }, T0 + 1).unwrap();
        assert!(matches!(adopted, Phase::Healthy { load_ms: None, .. }));
    }

    #[test]
    fn a_failed_start_reports_its_reason_and_frees_the_machines() {
        let failed = observe(
            &starting(),
            Observation::Report(Report::Failed {
                reason: "the start command exited 127: not found".into(),
                cause: FailureCause::Profile,
            }),
            T0 + 7_000,
        )
        .unwrap();
        assert_eq!(failed.label(), "failed");
        assert!(!failed.reserves());
        assert!(matches!(
            failed,
            Phase::Failed {
                cause: FailureCause::Profile,
                ..
            }
        ));
        assert_eq!(
            finished_load(&starting(), &failed),
            Some(LoadOutcome::Failed {
                reason: "the start command exited 127: not found".into()
            })
        );
        observe(
            &reserving(),
            Observation::NotSent {
                reason: "the head is not attached".into(),
            },
            T0 + 1,
        )
        .unwrap();
        assert_eq!(
            request(Some(&failed), Request::Start, T0 + 9)
                .unwrap()
                .label(),
            "reserving"
        );
    }

    #[test]
    fn a_stop_stops_and_a_stopped_deployment_frees_its_machines() {
        let healthy = Phase::Healthy {
            since_ms: T0,
            load_ms: Some(1),
        };
        let stopping = request(Some(&healthy), Request::Stop, T0 + 10).unwrap();
        assert_eq!(stopping, Phase::Stopping { since_ms: T0 + 10 });
        assert!(
            stopping.reserves(),
            "a stopping model still holds its memory"
        );
        assert_eq!(
            request(Some(&stopping), Request::Stop, T0 + 11),
            Err(Refusal("it is already stopping".into()))
        );
        assert_eq!(
            request(Some(&stopping), Request::Start, T0 + 11)
                .unwrap_err()
                .0,
            "it is stopping; start it again once it has stopped"
        );
        let stopped = observe(&stopping, Observation::Report(Report::Stopped), T0 + 20).unwrap();
        assert_eq!(stopped, Phase::Stopped { since_ms: T0 + 20 });
        assert!(!stopped.reserves());
    }

    #[test]
    fn a_stop_is_allowed_from_stopped_and_sends_nothing_from_reserving() {
        let stopped = Phase::Stopped { since_ms: T0 };
        assert_eq!(
            request(Some(&stopped), Request::Stop, T0 + 1)
                .unwrap()
                .label(),
            "stopping",
            "a stop must really stop, whatever Cairn believed"
        );
        assert_eq!(
            request(Some(&reserving()), Request::Stop, T0 + 1).unwrap(),
            Phase::Stopped { since_ms: T0 + 1 }
        );
        assert!(request(Some(&starting()), Request::Start, T0).is_err());
        assert!(request(
            Some(&Phase::Healthy {
                since_ms: T0,
                load_ms: None
            }),
            Request::Start,
            T0
        )
        .is_err());
    }

    #[test]
    fn probes_catch_a_model_that_came_back_or_went_away() {
        let stopped = Phase::Stopped { since_ms: T0 };
        let back = observe(&stopped, Observation::Probed { healthy: true }, T0 + 1).unwrap();
        assert!(
            back.reserves(),
            "a model back after a power cycle holds its machines"
        );
        assert_eq!(
            observe(&stopped, Observation::Probed { healthy: false }, T0 + 1),
            None
        );
        let gone = observe(&back, Observation::Probed { healthy: false }, T0 + 2).unwrap();
        assert_eq!(
            gone,
            Phase::Failed {
                at_ms: T0 + 2,
                reason: "it stopped answering its health check".into(),
                was_healthy: true,
                cause: FailureCause::Profile,
            }
        );
        assert_eq!(
            observe(&back, Observation::Probed { healthy: true }, T0 + 3),
            None
        );
    }

    #[test]
    fn health_answering_before_the_start_script_ends_is_healthy() {
        let healthy = observe(
            &starting(),
            Observation::Probed { healthy: true },
            T0 + 5_000 + 401_000,
        )
        .unwrap();
        assert_eq!(
            healthy,
            Phase::Healthy {
                since_ms: T0 + 406_000,
                load_ms: Some(401_000)
            },
            "the load is timed to health answering, not to the script's warm-up ending"
        );
        assert_eq!(
            finished_load(&starting(), &healthy),
            Some(LoadOutcome::Healthy { load_ms: 401_000 })
        );
        assert!(keeps_start_command(&starting(), &healthy));
        assert_eq!(
            observe(
                &starting(),
                Observation::Probed { healthy: false },
                T0 + 6_000
            ),
            None,
            "a model still loading does not answer yet"
        );

        let late = Report::Failed {
            reason: "the start command exited 1 after its health check had answered".into(),
            cause: FailureCause::Profile,
        };
        assert_eq!(
            observe(&healthy, Observation::Report(late.clone()), T0 + 500_000),
            None
        );
        assert_eq!(
            late_start_failure(&healthy, &late),
            Some("the start command exited 1 after its health check had answered")
        );
        assert_eq!(late_start_failure(&starting(), &late), None);
    }

    #[test]
    fn an_engine_lost_while_starting_or_healthy_fails_and_frees_its_machines() {
        let lost = || Observation::Lost {
            reason: "its engine is gone".into(),
        };
        let failed = observe(&starting(), lost(), T0 + 9_000).unwrap();
        assert_eq!(
            failed,
            Phase::Failed {
                at_ms: T0 + 9_000,
                reason: "its engine is gone".into(),
                was_healthy: false,
                cause: FailureCause::Profile,
            },
            "a load that never came healthy"
        );
        assert_eq!(
            finished_load(&starting(), &failed),
            Some(LoadOutcome::Failed {
                reason: "its engine is gone".into()
            })
        );
        let healthy = Phase::Healthy {
            since_ms: T0,
            load_ms: Some(1),
        };
        let failed = observe(&healthy, lost(), T0 + 9_000).unwrap();
        assert!(
            matches!(
                failed,
                Phase::Failed {
                    was_healthy: true,
                    ..
                }
            ),
            "an engine that died under a serving model"
        );
        assert_eq!(
            finished_load(&healthy, &failed),
            None,
            "its load already finished healthy"
        );
        for phase in [reserving(), Phase::Stopping { since_ms: T0 }] {
            assert_eq!(observe(&phase, lost(), T0 + 1), None, "{phase:?}");
        }
    }

    fn allocations(
        readings: &[(&str, Option<u64>, Option<u64>)],
    ) -> BTreeMap<MachineName, Allocation> {
        readings
            .iter()
            .map(|(machine, held, footprint)| {
                (
                    MachineName::from(*machine),
                    Allocation {
                        held_bytes: held.map(|gib| gib << 30),
                        footprint_bytes: footprint.map(|gib| gib << 30),
                        engine: None,
                        engine_unlisted: false,
                    },
                )
            })
            .collect()
    }

    #[test]
    fn gpu_memory_that_collapses_after_loading_means_the_engine_is_gone() {
        let mut watch = AllocationWatch::default();
        let fp = Some(100);
        assert_eq!(
            watch.observe(&allocations(&[("sp1", Some(0), fp), ("sp2", Some(0), fp)])),
            None
        );
        assert_eq!(
            watch.observe(&allocations(&[("sp1", Some(30), fp), ("sp2", Some(5), fp)])),
            None
        );
        assert_eq!(
            watch.observe(&allocations(&[
                ("sp1", Some(82), fp),
                ("sp2", Some(82), fp)
            ])),
            None
        );
        assert_eq!(
            watch.observe(&allocations(&[("sp1", Some(40), fp), ("sp2", None, fp)])),
            None
        );
        watch
            .observe(&allocations(&[("sp1", Some(0), fp), ("sp2", Some(82), fp)]))
            .expect("sp1 fell from 82 GiB to nothing");
    }

    #[test]
    fn a_start_counts_loaded_memory_unless_it_may_be_the_previous_engines() {
        let gpu = |held| allocations(&[("sp1", Some(held), Some(100))]);
        let run = |held, pid| {
            let mut engine = gpu(held);
            engine.values_mut().for_each(|allocation| {
                allocation.engine = Some(EngineIdentity {
                    pid,
                    launched: "Tue Dec 1 10:44:27 2026".into(),
                })
            });
            engine
        };
        let mut unlisted = allocations(&[("sp1", None, Some(100))]);
        unlisted
            .values_mut()
            .for_each(|allocation| allocation.engine_unlisted = true);

        for (name, at_launch, samples, lost) in [
            ("cold", gpu(0), vec![gpu(82), gpu(0)], true),
            ("unlisted", unlisted, vec![run(82, 2), run(0, 2)], true),
            ("old gpu", gpu(82), vec![gpu(82), gpu(0), gpu(0)], false),
            (
                "old gpu, then new",
                gpu(82),
                vec![gpu(82), gpu(0), gpu(82), gpu(0)],
                true,
            ),
            ("old engine", run(82, 1), vec![run(82, 1), run(0, 1)], false),
            (
                "new engine at once",
                run(82, 1),
                vec![run(82, 2), run(0, 2)],
                true,
            ),
        ] {
            let leftover = leftover(&at_launch);
            let mut watch = AllocationWatch::default();
            let (last, earlier) = samples.split_last().unwrap();
            for sample in earlier {
                assert_eq!(watch.observe_start(sample, &leftover), None, "{name}");
            }
            assert_eq!(
                watch.observe_start(last, &leftover).is_some(),
                lost,
                "{name}"
            );
        }
    }

    #[test]
    fn gpu_memory_with_no_footprint_or_no_load_says_nothing() {
        let mut watch = AllocationWatch::default();
        assert_eq!(
            watch.observe(&allocations(&[("sp1", Some(90), None)])),
            None
        );
        let mut watch = AllocationWatch::default();
        assert_eq!(
            watch.observe(&allocations(&[("sp1", Some(20), Some(100))])),
            None
        );
        assert_eq!(
            watch.observe(&allocations(&[("sp1", Some(0), Some(100))])),
            None,
            "it never got far enough to have lost anything"
        );
    }

    #[test]
    fn reports_for_no_command_in_flight_change_nothing() {
        let healthy = Phase::Healthy {
            since_ms: T0,
            load_ms: None,
        };
        assert_eq!(
            observe(&healthy, Observation::Report(Report::Stopped), T0 + 1),
            None
        );
        assert_eq!(
            observe(
                &Phase::Stopped { since_ms: T0 },
                Observation::Report(Report::Failed {
                    reason: "x".into(),
                    cause: FailureCause::Profile,
                }),
                T0 + 1
            ),
            None
        );
    }

    #[test]
    fn waiting_records_what_it_waits_on_once() {
        let waiting = observe(
            &reserving(),
            Observation::Waiting {
                on: "sp1 has 2.0 GiB free and needs 100.0 GiB".into(),
            },
            T0 + 1,
        )
        .unwrap();
        assert_eq!(
            observe(
                &waiting,
                Observation::Waiting {
                    on: "sp1 has 2.0 GiB free and needs 100.0 GiB".into()
                },
                T0 + 2
            ),
            None
        );
        assert_eq!(
            waiting.since_ms(),
            T0,
            "waiting keeps the reservation's start"
        );
    }

    #[test]
    fn a_withheld_start_is_not_timed_until_it_may_go() {
        let withheld = |from: &Phase, now| {
            observe(
                from,
                Observation::Withheld {
                    on: "verification v1".into(),
                },
                now,
            )
        };
        let held = withheld(&reserving(), T0 + 1_000).unwrap();
        assert_eq!(withheld(&held, T0 + 6_000), None, "written once");
        let bound = (FIT_WAIT_SECS as i64 + 1) * 1_000;
        let late = T0 + 100 * bound;
        let stored: Phase = serde_json::from_str(&serde_json::to_string(&held).unwrap()).unwrap();
        assert_eq!(
            overdue(&stored, late),
            None,
            "however long nothing touches it"
        );
        let resumed = observe(
            &stored,
            Observation::Waiting {
                on: "memory".into(),
            },
            late,
        )
        .unwrap();
        assert_eq!(resumed.since_ms(), late, "its limit starts here");
        assert_eq!(overdue(&resumed, late + 1_000), None);
        assert!(overdue(&resumed, late + bound).is_some());
        assert_eq!(withheld(&starting(), late), None);
    }

    #[test]
    fn every_command_in_flight_is_bounded() {
        let s = 1_000;
        assert_eq!(overdue(&reserving(), T0 + (FIT_WAIT_SECS as i64) * s), None);
        let fit_overdue = overdue(
            &Phase::Reserving {
                since_ms: T0,
                waiting_on: Some("sp2 has 1.0 GiB free and needs 9.0 GiB".into()),
                withheld: false,
            },
            T0 + (FIT_WAIT_SECS as i64 + 1) * s,
        )
        .unwrap();
        assert!(fit_overdue.ends_with(": sp2 has 1.0 GiB free and needs 9.0 GiB"));
        let starting_bound = START_REPORT_BOUND_SECS as i64 * s;
        assert_eq!(overdue(&starting(), T0 + 5_000 + starting_bound), None);
        assert!(overdue(&starting(), T0 + 5_000 + starting_bound + s).is_some());
        let stopping_bound = STOP_REPORT_BOUND_SECS as i64 * s;
        assert!(overdue(&Phase::Stopping { since_ms: T0 }, T0 + stopping_bound + s).is_some());
        assert_eq!(
            overdue(
                &Phase::Healthy {
                    since_ms: T0,
                    load_ms: None
                },
                i64::MAX
            ),
            None
        );
        observe(
            &starting(),
            Observation::Overdue {
                reason: "late".into(),
            },
            T0,
        )
        .unwrap();
    }

    #[test]
    fn a_failure_is_classified_by_what_observed_it() {
        let cause = |phase: Option<Phase>| match phase {
            Some(Phase::Failed { cause, .. }) => cause,
            other => panic!("not failed: {other:?}"),
        };
        let reason = || "r".to_string();
        for unsent in [
            Observation::NotSent { reason: reason() },
            Observation::Overdue { reason: reason() },
        ] {
            assert_eq!(
                cause(observe(&reserving(), unsent.clone(), T0 + 1)),
                FailureCause::Infrastructure,
                "a start never sent or never reported says nothing of the profile: {unsent:?}"
            );
        }
        assert_eq!(
            cause(observe(
                &starting(),
                Observation::Lost { reason: reason() },
                T0 + 1
            )),
            FailureCause::Profile,
            "an engine that died under its load"
        );
        for reported in [FailureCause::Profile, FailureCause::Infrastructure] {
            assert_eq!(
                cause(observe(
                    &starting(),
                    Observation::Report(Report::Failed {
                        reason: reason(),
                        cause: reported,
                    }),
                    T0 + 1
                )),
                reported,
                "the head's own classification stands"
            );
        }
    }

    #[test]
    fn the_phase_round_trips_through_its_stored_form() {
        for phase in [
            Phase::Stopped { since_ms: 1 },
            reserving(),
            starting(),
            Phase::Healthy {
                since_ms: 2,
                load_ms: Some(3),
            },
            Phase::Stopping { since_ms: 4 },
            Phase::Failed {
                at_ms: 5,
                reason: "r".into(),
                was_healthy: false,
                cause: FailureCause::Profile,
            },
            Phase::Failed {
                at_ms: 6,
                reason: "r".into(),
                was_healthy: true,
                cause: FailureCause::Profile,
            },
            Phase::Failed {
                at_ms: 7,
                reason: "r".into(),
                was_healthy: false,
                cause: FailureCause::Infrastructure,
            },
        ] {
            let json = serde_json::to_string(&phase).unwrap();
            assert_eq!(
                serde_json::from_str::<Phase>(&json).unwrap(),
                phase,
                "{json}"
            );
        }
    }
}
