use cairn_common::executor_protocol::{
    CellExecutionMeta, CrowdedKills, MemoryKillEvent, ProcessDemandBasis, TestPhaseEvidence,
};

const KILL_TOTAL_MARGIN_DIVISOR: u64 = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SlotTree {
    pub jobs: u32,
    pub tree_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ProcessDemand {
    pub peak_bytes: u64,
    pub name: Option<String>,
    pub suite: Option<String>,
    pub measured_on: Option<String>,
    pub kills_here: Option<SuiteKills>,
    pub basis: ProcessDemandBasis,
}

impl ProcessDemand {
    pub fn demand_bytes(&self) -> u64 {
        cairn_common::executor_protocol::with_measured_headroom(self.peak_bytes)
    }

    pub fn max(left: Option<Self>, right: Option<Self>) -> Option<Self> {
        match (left, right) {
            (None, other) | (other, None) => other,
            (Some(left), Some(right)) => {
                let kills = match (left.kills_here.clone(), right.kills_here.clone()) {
                    (Some(a), Some(b)) => Some(if a.alone >= b.alone { a } else { b }),
                    (a, b) => a.or(b),
                };
                let mut larger = if right.peak_bytes > left.peak_bytes
                    || (right.peak_bytes == left.peak_bytes
                        && right.basis.proved_compile().is_some()
                        && left.basis.is_class_prior()
                        && left.basis.proved_compile().is_none())
                {
                    right
                } else {
                    left
                };
                larger.kills_here = kills;
                Some(larger)
            }
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SuiteKills {
    pub event: Option<MemoryKillEvent>,
    pub alone: u32,
    pub machine_total_bytes: u64,
    pub memory_brake: Option<bool>,
    pub crowded: Option<CrowdedKills>,
}

impl SuiteKills {
    pub fn fold(mut self, kill: &SuiteKill, killed_at_unix_ms: u64) -> Self {
        if self
            .event
            .is_some_and(|held| held.killed_at_unix_ms > killed_at_unix_ms)
        {
            return self;
        }
        if kill.event.is_some_and(|event| {
            self.event
                .is_none_or(|held| event.killed_at_unix_ms >= held.killed_at_unix_ms)
        }) {
            self.event = kill.event;
        }
        match (kill.admission.alone(), kill.machine_total_bytes) {
            (true, Some(total)) => {
                let same_regime = self.alone > 0
                    && same_machine_total(self.machine_total_bytes, total)
                    && self.memory_brake == Some(kill.admission.memory_brake);
                self.alone = if same_regime { self.alone + 1 } else { 1 };
                self.machine_total_bytes = total;
                self.memory_brake = Some(kill.admission.memory_brake);
            }
            (true, None) => {}
            (false, _) => {
                let prior = self.crowded.take();
                let most_co_resident = match (
                    prior.as_ref().and_then(|prior| prior.most_co_resident),
                    kill.admission.co_resident_commands,
                ) {
                    (Some(held), Some(now)) => Some(held.max(now)),
                    (held, now) => held.or(now),
                };
                self.crowded = Some(CrowdedKills {
                    count: prior.as_ref().map_or(0, |prior| prior.count) + 1,
                    most_co_resident,
                    memory_brake: kill.admission.memory_brake,
                    last_killed_at_unix_ms: prior
                        .map_or(0, |prior| prior.last_killed_at_unix_ms)
                        .max(killed_at_unix_ms),
                });
            }
        }
        self
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct KillAdmission {
    pub co_resident_commands: Option<u32>,
    pub memory_brake: bool,
}

impl KillAdmission {
    pub fn of(metadata: &CellExecutionMeta, machine: MachineAdmission) -> Self {
        Self {
            co_resident_commands: co_resident_commands(metadata, machine.batch_siblings),
            memory_brake: machine.memory_brake,
        }
    }

    fn alone(&self) -> bool {
        self.co_resident_commands == Some(0)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MachineAdmission {
    pub memory_brake: bool,
    pub batch_siblings: u32,
}

fn co_resident_commands(metadata: &CellExecutionMeta, batch_siblings: u32) -> Option<u32> {
    metadata.load_context.as_ref().map(|load| {
        load.co_resident_compile_jobs
            .saturating_add(load.co_resident_light_jobs)
            .saturating_add(batch_siblings)
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SuiteKill {
    pub event: Option<MemoryKillEvent>,
    pub machine_total_bytes: Option<u64>,
    pub admission: KillAdmission,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ProcessEvidence {
    pub unreadable_memory: Vec<cairn_common::executor_protocol::MemoryEvidenceFailure>,
    pub demand: Option<ProcessDemand>,
    // WHY: the macOS sampler attributes no peak to one process, so its peak is
    // the tree's, which grows with build width and never decides process fit.
    pub unattributed: Option<ProcessDemand>,
    pub unmeasured_compile: bool,
    pub test_phase: Option<TestPhaseEvidence>,
    pub slot_tree: Option<SlotTree>,
}

impl ProcessEvidence {
    pub fn max(left: Self, right: Self) -> Self {
        let slot_tree = match (left.slot_tree, right.slot_tree) {
            (Some(left), Some(right)) if left.jobs == right.jobs => Some(SlotTree {
                jobs: left.jobs,
                tree_bytes: left.tree_bytes.max(right.tree_bytes),
            }),
            _ => None,
        };
        let mut unreadable_memory = left.unreadable_memory.clone();
        for failure in &right.unreadable_memory {
            if !unreadable_memory.contains(failure) {
                unreadable_memory.push(failure.clone());
            }
        }
        Self {
            unreadable_memory,
            slot_tree,
            demand: ProcessDemand::max(left.demand, right.demand),
            unattributed: ProcessDemand::max(left.unattributed, right.unattributed),
            unmeasured_compile: left.unmeasured_compile || right.unmeasured_compile,
            test_phase: match (left.test_phase, right.test_phase) {
                (Some(left), Some(right)) => Some(TestPhaseEvidence {
                    peak_bytes: left.peak_bytes.max(right.peak_bytes),
                    bytes_per_concurrent_test: left
                        .bytes_per_concurrent_test
                        .max(right.bytes_per_concurrent_test),
                }),
                _ => None,
            },
        }
    }

    pub fn is_empty(&self) -> bool {
        self.demand.is_none() && self.unattributed.is_none()
    }
}

fn same_machine_total(killed_at_total: u64, total_bytes: u64) -> bool {
    total_bytes.abs_diff(killed_at_total) <= killed_at_total / KILL_TOTAL_MARGIN_DIVISOR
}
