use cairn_common::executor_protocol::{
    CellExecutionMeta, CrowdedKills, MemoryKillEvent, ProcessDemandBasis, TestPhaseEvidence,
};

use std::collections::BTreeMap;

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

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SoloOomEvidence {
    pub count: u32,
    pub jobs: u32,
    pub capacity_bytes: u64,
    pub memory_brake: bool,
    pub machine_total_bytes: Option<u64>,
    pub bound_bytes: Option<u64>,
    pub memory_budget_bytes: Option<u64>,
    pub victim_bytes: Option<u64>,
    pub tree_bytes: Option<u64>,
    pub process: Option<ProcessSample>,
    pub killed_at_unix_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ProcessSample {
    pub name: String,
    pub bytes: u64,
    pub observed_at_unix_ms: u64,
}

impl SoloOomEvidence {
    pub(crate) fn superseded_by(&self, newer: &ProcessSample) -> bool {
        self.process.as_ref().is_some_and(|at_kill| {
            newer.observed_at_unix_ms > self.killed_at_unix_ms
                && newer.name == at_kill.name
                && newer.bytes <= at_kill.bytes - at_kill.bytes.div_ceil(KILL_TOTAL_MARGIN_DIVISOR)
        })
    }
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
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub slot_trees: BTreeMap<u32, u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub solo_ooms: Vec<SoloOomEvidence>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub representative_suite_process: Option<ProcessSample>,
}

impl ProcessEvidence {
    pub fn slot_tree_for(&self, jobs: u32) -> Option<SlotTree> {
        self.slot_trees
            .get(&jobs)
            .map(|&tree_bytes| SlotTree { jobs, tree_bytes })
            .or_else(|| self.slot_tree.filter(|tree| tree.jobs == jobs))
    }

    pub fn matching_solo_oom(
        &self,
        jobs: u32,
        machine_total_bytes: Option<u64>,
        bound_bytes: Option<u64>,
        memory_budget_bytes: Option<u64>,
        memory_brake: bool,
    ) -> Option<SoloOomEvidence> {
        self.solo_ooms
            .iter()
            .filter(|kill| {
                kill.count > 0
                    && kill.jobs == jobs
                    && kill.capacity_bytes > 0
                    && kill.machine_total_bytes == machine_total_bytes
                    && kill.bound_bytes == bound_bytes
                    && kill.memory_budget_bytes == memory_budget_bytes
                    && kill.memory_brake == memory_brake
            })
            .max_by_key(|kill| (kill.count, kill.killed_at_unix_ms))
            .cloned()
    }

    pub fn max(left: Self, right: Self) -> Self {
        let slot_tree = match (left.slot_tree, right.slot_tree) {
            (Some(left), Some(right)) if left.jobs == right.jobs => Some(SlotTree {
                jobs: left.jobs,
                tree_bytes: left.tree_bytes.max(right.tree_bytes),
            }),
            _ => None,
        };
        let slot_trees = left
            .slot_trees
            .keys()
            .chain(left.slot_tree.as_ref().map(|tree| &tree.jobs))
            .filter_map(|&jobs| {
                Some((
                    jobs,
                    left.slot_tree_for(jobs)?
                        .tree_bytes
                        .max(right.slot_tree_for(jobs)?.tree_bytes),
                ))
            })
            .collect();
        let mut solo_ooms = left.solo_ooms;
        for kill in right.solo_ooms {
            if !solo_ooms.contains(&kill) {
                solo_ooms.push(kill);
            }
        }
        let mut unreadable_memory = left.unreadable_memory.clone();
        for failure in &right.unreadable_memory {
            if !unreadable_memory.contains(failure) {
                unreadable_memory.push(failure.clone());
            }
        }
        Self {
            unreadable_memory,
            slot_tree,
            slot_trees,
            solo_ooms,
            representative_suite_process: None,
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
