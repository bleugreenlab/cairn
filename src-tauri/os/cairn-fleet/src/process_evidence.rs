use cairn_common::executor_protocol::{
    CellExecutionMeta, CrowdedKills, MemoryKillEvent, ProcessDemandBasis, TestPhaseEvidence,
};

const KILL_TOTAL_MARGIN_DIVISOR: u64 = 16;

/// A suite's tree as measured on one machine at the compile slot width that
/// machine grants (cairn/7303): the jobs, and the tree peak runs at that
/// width reached, rising at once and decaying slowly within the width.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SlotTree {
    pub jobs: u32,
    pub tree_bytes: u64,
}

/// The largest single process a request's work is known to hold, and where
/// that was learned.
///
/// Unlike a process tree's total this does not grow with build width, so a
/// measurement from any machine of the same platform is as true on this one,
/// and the largest is taken rather than a median: nothing beside one process
/// can inflate its own working set, so it needs no saturation quarantine.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ProcessDemand {
    /// The largest single process measured, or an out-of-memory victim's size,
    /// before headroom.
    pub peak_bytes: u64,
    pub name: Option<String>,
    /// The suite whose evidence set the number, when its did rather than the
    /// identity's own, as a reader names it (`rust-tests`, `class:cargoTest`).
    pub suite: Option<String>,
    /// The machine context (`device:executor`) the deciding number came from.
    pub measured_on: Option<String>,
    /// Kills of this suite in this machine context.
    pub kills_here: Option<SuiteKills>,
    /// Whether the number was measured on this platform, borrowed from
    /// another, or is the project's class prior.
    pub basis: ProcessDemandBasis,
}

impl ProcessDemand {
    /// What one process of the work is charged: the measurement with the
    /// measured-reservation headroom.
    pub fn demand_bytes(&self) -> u64 {
        cairn_common::executor_protocol::with_measured_headroom(self.peak_bytes)
    }

    /// The larger of two demands, keeping the kill count of whichever has
    /// one: a batch must fit its heaviest item, and a suite killed here is
    /// killed here whichever item it was.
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

/// A suite's out-of-memory kills in one machine context.
///
/// No count of these decides fit. A kill whose command started with nothing
/// else admitted is not proof that its victim was alone when it died, and no
/// executor yet reports whether the host or a cgroup ran out, so cairn/6496's
/// two-kill exclusion has no evidence to stand on and is suspended until
/// executor telemetry can establish both at the kill. What a kill decides is
/// its victim's floor (`kill_floor`); crowded kills are named beside a size
/// misfit so a reader does not take them for the machine's answer.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SuiteKills {
    /// The newest kill as reported, with its recorded cause.
    pub event: Option<MemoryKillEvent>,
    /// Kills whose command started alone, at `machine_total_bytes`, under
    /// `memory_brake`: start-load history. A kill at another total, or under
    /// another brake state, started the count again.
    pub alone: u32,
    pub machine_total_bytes: u64,
    /// Whether the machine's memory brake existed at the alone kills. `None`
    /// for kills the ledger counted before it recorded their admission, all
    /// of which predate the brake.
    pub memory_brake: Option<bool>,
    pub crowded: Option<CrowdedKills>,
}

impl SuiteKills {
    /// Fold one kill in. A kill older than the newest event already held is a
    /// late delivery and changes nothing.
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
            // Alone, but the machine's size was unread: nothing to count it
            // against, as before.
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

/// What admission held on the machine when one of a suite's processes was
/// killed there.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct KillAdmission {
    /// Commands that shared the machine with the victim when its command
    /// started, batch siblings included. `None` where no load was stated,
    /// which is never read as alone.
    pub co_resident_commands: Option<u32>,
    /// Whether the machine's memory brake existed: its stall instrument had
    /// measured, so it could hold new work.
    pub memory_brake: bool,
}

impl KillAdmission {
    /// The admission one completion ran under.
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

/// What the runner knows of a machine's admission beside one completion that
/// the completion's own metadata does not say.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MachineAdmission {
    pub memory_brake: bool,
    /// Items of the same parallel batch that ran beside this one.
    pub batch_siblings: u32,
}

/// The commands that shared the machine with `metadata`'s when it started,
/// from the load the executor stated plus `batch_siblings`, which the load
/// cannot see. Work admitted after the start is invisible here, which is why
/// an alone reading is only as good as the brake that kept such work off.
fn co_resident_commands(metadata: &CellExecutionMeta, batch_siblings: u32) -> Option<u32> {
    metadata.load_context.as_ref().map(|load| {
        load.co_resident_compile_jobs
            .saturating_add(load.co_resident_light_jobs)
            .saturating_add(batch_siblings)
    })
}

/// One out-of-memory kill as the suite ledger folds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SuiteKill {
    pub event: Option<MemoryKillEvent>,
    pub machine_total_bytes: Option<u64>,
    pub admission: KillAdmission,
}

/// What is known about one process of a request's work, split by whether it
/// can be judged as one process.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ProcessEvidence {
    pub unreadable_memory: Vec<cairn_common::executor_protocol::MemoryEvidenceFailure>,
    /// The largest single process measured: a peak the sampler named, or an
    /// out-of-memory victim, which is one process by construction. Carries
    /// this machine's kills of the suite.
    pub demand: Option<ProcessDemand>,
    /// The largest peak recorded with no process named. The macOS sampler
    /// attributes no peak to one process, so what it records is the process
    /// tree's, which grows with build width; it may inform a reservation but
    /// never the single-process fit. Kept so placement can say what it
    /// declined to judge.
    pub unattributed: Option<ProcessDemand>,
    /// The work compiles the project's Rust and no single process of it, of
    /// its suite, or of any of the project's Rust compiles was measured on
    /// any platform: placement offers it the largest machines first.
    pub unmeasured_compile: bool,
    /// The suite's test phase as measured on this very machine context, and
    /// nowhere else: a test phase measured elsewhere ran at another width on
    /// another volume, and an unmeasured one keeps the whole-suite charge.
    pub test_phase: Option<TestPhaseEvidence>,
    /// The suite's tree at the compile slot width this very machine context
    /// grants, and nowhere else: another machine's tree was measured at its
    /// own width (the measured reservation charge).
    pub slot_tree: Option<SlotTree>,
}

impl ProcessEvidence {
    /// A batch's evidence: the heaviest item on each side. Its test phase and
    /// its slot tree stand only where both sides measured them, because the
    /// one figure must cover whichever item is running.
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

/// Whether `total_bytes` is still the machine its kills happened on.
fn same_machine_total(killed_at_total: u64, total_bytes: u64) -> bool {
    total_bytes.abs_diff(killed_at_total) <= killed_at_total / KILL_TOTAL_MARGIN_DIVISOR
}
