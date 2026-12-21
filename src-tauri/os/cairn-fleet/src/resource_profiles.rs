use super::placement_facts::MemoryFit;
use super::profile_reads::{Lookup, Writing};
use crate::check_declaration::MemoryClass;
pub use crate::process_evidence::{
    KillAdmission, MachineAdmission, ProcessDemand, ProcessEvidence, SlotTree, SuiteKill,
    SuiteKills,
};
#[cfg(test)]
use cairn_common::executor_protocol::BuildJobProcesses;
use cairn_common::executor_protocol::{
    CellCommandClass, CellExecutionMeta, CellProvenance, CellSeed, CommandResourceIdentity,
    CommandStop, ContentionEstimate, ContentionEvidence, ContentionFallback, CrowdedKills,
    DurationEstimate, DurationEvidence, DurationFallback, ExecutionLoadContext, ExecutionWarmth,
    ExecutorCapabilities, MeasurementQuality, MemoryCeiling, MemoryKill, MemoryKillCause,
    MemoryKillEvent, ProcessDemandBasis, ReservationFallback, ReservationRationale, SlotPrice,
    TestPhaseEvidence, TestPhaseMeasurement, DURATION_PROFILE_STALE_AFTER_MS,
    DURATION_SAMPLE_WINDOW, MEASURED_RESERVATION_HEADROOM_PERCENT, MIN_CONFIDENT_DURATION_SAMPLES,
    MIN_CONFIDENT_RESERVATION_SAMPLES,
};
use cairn_common::executor_protocol::{
    PlacementRejectionReason, ProcessBatch, ResourceReservation, ResourceReservationSource,
};
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;
use std::sync::Arc;

const MIN_CONFIDENT_SAMPLES: u64 = MIN_CONFIDENT_RESERVATION_SAMPLES;
const HEADROOM_PERCENT: u32 = MEASURED_RESERVATION_HEADROOM_PERCENT;
/// How far a lower peak pulls the memory high-water mark down: one
/// thirty-second of the gap, so one light run is never mistaken for the
/// command getting cheaper.
const PEAK_DECAY_DIVISOR: u64 = 32;
const MIN_CONTENTION_SAMPLES: usize = 3;
/// A command reservation must leave room for the operating system, executor,
/// and measurement noise. Peaks at or above this share describe saturation.
const MEMORY_QUARANTINE_NUMERATOR: u64 = 9;
const MEMORY_QUARANTINE_DENOMINATOR: u64 = 10;
pub use cairn_common::executor_protocol::memory_reservation_cap;

/// Whether a peak is large enough against this budget that it describes the
/// machine's saturation rather than one command.
fn memory_peak_quarantined(peak_bytes: u64, memory_budget_bytes: Option<u64>) -> bool {
    memory_budget_bytes.is_some_and(|budget| {
        peak_bytes.saturating_mul(MEMORY_QUARANTINE_DENOMINATOR)
            >= budget.saturating_mul(MEMORY_QUARANTINE_NUMERATOR)
    })
}

impl MemoryFit {
    /// The fit of a batch, which must hold its heaviest item: any item that
    /// exceeds decides it (the one measured furthest past the cap), and an item
    /// nothing is known about leaves the rest of the batch unknown.
    pub fn of_batch(items: impl IntoIterator<Item = Self>) -> Self {
        items
            .into_iter()
            .reduce(|left, right| match (left, right) {
                (Self::Exceeds(held), Self::Exceeds(next)) => {
                    Self::Exceeds(match next.estimate_bytes > held.estimate_bytes {
                        true => next,
                        false => held,
                    })
                }
                (Self::Exceeds(held), _) | (_, Self::Exceeds(held)) => Self::Exceeds(held),
                (Self::Unknown, _) | (_, Self::Unknown) => Self::Unknown,
                (Self::Holds, Self::Holds) => Self::Holds,
            })
            .unwrap_or_default()
    }
}

#[derive(Clone, Debug)]
pub struct ProfileContext {
    pub executor_class: String,
    pub os: String,
    pub arch: String,
    pub toolchain_fingerprint: String,
}

async fn load_contention_profile(
    db: Arc<LocalDb>,
    executor_class: &str,
    load: &ExecutionLoadContext,
) -> Result<Option<ContentionProfile>, String> {
    let lookup = Lookup::new(
        &db,
        format!(
            "contention\u{1f}{executor_class}\u{1f}{}\u{1f}{}",
            load.co_resident_compile_jobs, load.co_resident_light_jobs
        ),
    );
    if let Some(hit) = lookup.hit() {
        return Ok(hit);
    }
    let executor_class = executor_class.to_string();
    let load = load.clone();
    let read = db.read(|conn| Box::pin(async move {
        let mut rows = conn.query(
            "SELECT sample_count, updated_at_unix_ms, recent_multiplier_millis FROM command_contention_profiles WHERE executor_class=?1 AND compile_jobs=?2 AND light_jobs=?3",
            params![executor_class, load.co_resident_compile_jobs as i64, load.co_resident_light_jobs as i64],
        ).await?;
        match rows.next().await? {
            Some(row) => Ok(Some(ContentionProfile {
                sample_count: row.get::<i64>(0)? as u64,
                updated_at_unix_ms: row.get::<i64>(1)? as u64,
                recent_multiplier_millis: decode_window(&row.get::<String>(2)?),
            })),
            None => Ok(None),
        }
    })).await.map_err(|error| error.to_string());
    lookup.keep(&read);
    read
}

async fn record_contention(
    db: Arc<LocalDb>,
    context: &ProfileContext,
    load: &ExecutionLoadContext,
    finished: u64,
    multiplier_millis: u64,
) -> Result<(), String> {
    let _written = Writing::apart_from_needs(&db);
    // Borrowed, not consumed: an array's by-value iterator held across these
    // awaits nests deep enough in 1.99's std that proving the transport's
    // invoke future Send overflows the trait-recursion limit (E0275).
    for key in [context.executor_class.as_str(), "*"].iter() {
        let key = key.to_string();
        let load = load.clone();
        db.write(move |conn| {
            let key = key.clone();
            let load = load.clone();
            Box::pin(async move {
            let mut rows = conn.query(
                "SELECT sample_count, recent_multiplier_millis FROM command_contention_profiles WHERE executor_class=?1 AND compile_jobs=?2 AND light_jobs=?3",
                params![key.clone(), load.co_resident_compile_jobs as i64, load.co_resident_light_jobs as i64],
            ).await?;
            let (count, mut window) = match rows.next().await? {
                Some(row) => (row.get::<i64>(0)? as u64, decode_window(&row.get::<String>(1)?)),
                None => (0, Vec::new()),
            };
            window.push(multiplier_millis);
            while window.len() > DURATION_SAMPLE_WINDOW { window.remove(0); }
            let encoded = serde_json::to_string(&window).unwrap_or_else(|_| "[]".into());
            conn.execute(
                "INSERT INTO command_contention_profiles (executor_class, compile_jobs, light_jobs, sample_count, updated_at_unix_ms, recent_multiplier_millis) VALUES (?1,?2,?3,?4,?5,?6) ON CONFLICT(executor_class, compile_jobs, light_jobs) DO UPDATE SET sample_count=excluded.sample_count, updated_at_unix_ms=excluded.updated_at_unix_ms, recent_multiplier_millis=excluded.recent_multiplier_millis",
                params![key, load.co_resident_compile_jobs as i64, load.co_resident_light_jobs as i64,
                    count.saturating_add(1).min(10_000) as i64, finished as i64, encoded],
            ).await?;
            Ok(())
            })
        }).await.map_err(|error| error.to_string())?;
    }

    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ContentionProfile {
    sample_count: u64,
    updated_at_unix_ms: u64,
    recent_multiplier_millis: Vec<u64>,
}

/// The largest stall share priced or divided out. The multiplier `1/(1-f)` has
/// no bound as the stall nears total, and a ranking needs a finite price; past
/// nine-tenths stalled a machine is already priced at ten times its run.
pub const HOST_STALL_PRICED_CEILING_MILLIS: u32 = 900;

/// `t * f/(1-f)`: what a stall share `f` adds to a run that takes `t` on the
/// same machine unstalled. The one curve for host stall: placement adds it to
/// a prediction and [`destalled_ms`] takes it back out of an observation, so a
/// stall is charged once, from the reading current when the work is placed.
pub fn stall_penalty_ms(run_ms: u64, full_millis: u32) -> u64 {
    let full_millis = full_millis.min(HOST_STALL_PRICED_CEILING_MILLIS);
    u64::try_from(u128::from(run_ms) * u128::from(full_millis) / u128::from(1_000 - full_millis))
        .unwrap_or(u64::MAX)
}

/// `d * (1-f)`: the unstalled duration of a run observed to take `d` under a
/// stall share `f`, the inverse of [`stall_penalty_ms`].
fn destalled_ms(observed_ms: u64, full_millis: u32) -> u64 {
    let full_millis = full_millis.min(HOST_STALL_PRICED_CEILING_MILLIS);
    observed_ms.saturating_mul(u64::from(1_000 - full_millis)) / 1_000
}

/// The host stall a run began under, as the learner reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StartingStall {
    /// The machine has no stall reading: macOS, a kernel without PSI, an
    /// executor too old to record one. The count-only model takes the run as
    /// it came, as it always has; unmeasured is never priced as unstalled.
    Unmeasured,
    /// The machine measures stall but its reading was too old to be the
    /// machine at the start, so the run's own speed cannot be separated out.
    Stale,
    /// Thousandths of wall time fully stalled, the worse of memory and
    /// storage, as placement prices it.
    Measured(u32),
}

impl StartingStall {
    fn of(load: &ExecutionLoadContext) -> Self {
        if load.host_stall_stale {
            return Self::Stale;
        }
        match (
            load.io_pressure_full_millis,
            load.memory_pressure_full_millis,
        ) {
            (None, None) => Self::Unmeasured,
            (io, memory) => Self::Measured(io.unwrap_or(0).max(memory.unwrap_or(0))),
        }
    }

    /// The observation with the stall taken out, or `None` when it cannot be.
    fn destall(self, observed_ms: u64) -> Option<u64> {
        match self {
            Self::Unmeasured => Some(observed_ms),
            Self::Stale => None,
            Self::Measured(full_millis) => Some(destalled_ms(observed_ms, full_millis)),
        }
    }
}

/// Whether a successful run that begins under `load` becomes a sample of this
/// machine's own speed for a command it has no confident duration for. The
/// rule [`observe_completed`] applies, and the one placement asks before it
/// spends a lane exploring a machine: a run beside other work measures the
/// baseline times a slowdown nothing has separated yet, and a run whose stall
/// reading was stale cannot have the stall divided out.
pub fn teaches_baseline(load: &ExecutionLoadContext) -> bool {
    load.co_resident_compile_jobs == 0
        && load.co_resident_light_jobs == 0
        && StartingStall::of(load) != StartingStall::Stale
}

pub fn contention_prior(load: &ExecutionLoadContext) -> ContentionEstimate {
    ContentionEstimate {
        co_resident_compile_jobs: load.co_resident_compile_jobs,
        co_resident_light_jobs: load.co_resident_light_jobs,
        multiplier_millis: 1_000_u32
            .saturating_add(load.co_resident_compile_jobs.saturating_mul(600))
            .saturating_add(load.co_resident_light_jobs.saturating_mul(100)),
        source: ContentionEvidence::Prior,
        sample_count: 0,
        fallback: Some(ContentionFallback::NoGlobalCurve),
    }
}

pub async fn resolve_contention(
    db: Arc<LocalDb>,
    context: &ProfileContext,
    load: &ExecutionLoadContext,
    now_unix_ms: u64,
) -> ContentionEstimate {
    let mut lookup_failed = false;
    for (key, source, fallback) in [
        (
            context.executor_class.as_str(),
            ContentionEvidence::Machine,
            None,
        ),
        (
            "*",
            ContentionEvidence::Global,
            Some(ContentionFallback::NoMachineCurve),
        ),
    ] {
        match load_contention_profile(db.clone(), key, load).await {
            Ok(Some(profile))
                if profile.recent_multiplier_millis.len() >= MIN_CONTENTION_SAMPLES
                    && now_unix_ms.saturating_sub(profile.updated_at_unix_ms)
                        <= DURATION_PROFILE_STALE_AFTER_MS =>
            {
                return ContentionEstimate {
                    co_resident_compile_jobs: load.co_resident_compile_jobs,
                    co_resident_light_jobs: load.co_resident_light_jobs,
                    multiplier_millis: upper_median(&profile.recent_multiplier_millis)
                        .clamp(1_000, u32::MAX as u64)
                        as u32,
                    source,
                    sample_count: profile.sample_count,
                    fallback,
                };
            }
            Ok(_) => {}
            Err(_) => lookup_failed = true,
        }
    }
    let mut prior = contention_prior(load);
    if lookup_failed {
        prior.fallback = Some(ContentionFallback::ProfileLookupFailed);
    }
    prior
}

impl ProfileContext {
    /// All four keys, as a memoized lookup names the context it read for.
    fn lookup_key(&self) -> String {
        format!(
            "{}\u{1e}{}\u{1e}{}\u{1e}{}",
            self.executor_class, self.os, self.arch, self.toolchain_fingerprint
        )
    }

    /// The context key in one readable line, for the rationale a placement
    /// decision carries. A profile learned on one platform never speaks for
    /// another, and this is what makes that visible without a second lookup.
    pub fn describe(&self) -> String {
        let toolchains = self.toolchain_fingerprint.replace('\u{1f}', ", ");
        format!(
            "{} on {}/{} with toolchains [{toolchains}]",
            self.executor_class, self.os, self.arch
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedResourceProfile {
    pub reservation: ResourceReservation,
    pub learned_estimate: Option<cairn_common::executor_protocol::LearnedResourceEstimate>,
    /// How this number came to be this number.
    pub rationale: ReservationRationale,
    /// How long this work is predicted to run on this machine at the warmth it
    /// was resolved for. Read-only with respect to admission: nothing reserves
    /// against a duration, and it exists so placement can rank machines by when
    /// they would answer rather than by how unloaded they look.
    pub duration: DurationEstimate,
    /// Whether the measured memory demand sits under this machine's
    /// single-request share ([`memory_reservation_cap`]). `reservation`
    /// carries the whole demand either way (cairn/8084); placement reads this
    /// to prefer a machine that holds the work within that share, and to say
    /// so when none does. This is an ordering label, never an input to
    /// reservation sizing: charges are computed from measurements and kill
    /// floors before this label is derived.
    pub memory_fit: MemoryFit,
    /// Raw inputs retained independently of the planning ceiling policy.
    pub memory_fit_demand_bytes: Option<u64>,
    pub memory_fit_floor_bytes: Option<u64>,
    /// The largest single process this work is known to hold, which placement
    /// judges against what each machine can give one process, and any larger
    /// peak that names no process.
    pub process_evidence: ProcessEvidence,
}

impl ResolvedResourceProfile {
    /// Stamp the reservation with the most this work has been measured to
    /// hold, which admission charges a running command until its tree grows
    /// into it: the larger of the tree peak this machine measured (set by
    /// [`resolve_reservation`]) and the largest single process measured of this
    /// work on any platform, with headroom.
    ///
    /// Where this machine measured the work's suite at its compile slot
    /// width, `slot_width` ([`SlotTree`]), that tree is the figure
    /// (cairn/7303): every compile here runs at that one width, so the tree it
    /// reached there is what the next one needs, and a whole-tree peak learned
    /// at whatever elastic width an earlier run was granted says nothing more.
    /// The figure then sets the reservation's memory as well as its peak, with
    /// a kill's floor under it, and the rationale names the slot. A tree
    /// measured at any other width is not read: the machine's width changed,
    /// and until a run at the new width teaches it the work keeps its
    /// whole-peak figure, which errs high.
    ///
    /// Measured, never declared (tenet 946). A class prior (a command class's
    /// peak, or the project's largest rustc) is not a measurement of this
    /// work, so it does not count; nor
    /// does a borrowed tree peak, which scales with the width of the machine
    /// that measured it rather than with this one.
    ///
    /// The suite's test phase as measured on this machine rides beside it, so
    /// the executor can step a running lane down to it once the lane's own
    /// output shows that phase; without one the lane keeps this charge.
    ///
    /// Charged whole (cairn/8084), never held to the single-request share
    /// ([`memory_reservation_cap`]): a compile measured above that share still
    /// uses what it measured, and charging it less is how two compiles that
    /// only fit one at a time were admitted together. Only the
    /// measured-reservation headroom above a measurement that fits this
    /// machine stops at its whole budget ([`charged_measurement`]). Work whose
    /// measured demand is above the whole budget is never admitted here: the
    /// executor's budget refuses it rather than run it and refuse everything
    /// else while it does (cairn/6498's 24 GiB Mac).
    pub fn charge_measured_peak(&mut self, memory_budget_bytes: Option<u64>, slot_width: u32) {
        let (slot, measured) = self.measured_figure(memory_budget_bytes, slot_width);
        self.reservation.measured_peak_bytes = measured;
        self.reservation.test_phase = self.process_evidence.test_phase;
        let Some(tree) = slot else {
            return;
        };
        if self.reservation.source == ResourceReservationSource::Declared {
            return;
        }
        let measured = measured.unwrap_or(tree.tree_bytes);
        let floor = self.rationale.memory_kill.as_ref().map_or(0, kill_floor);
        self.reservation.memory_bytes = measured.max(floor);
        // A kill above what was measured is a floor the killed run never
        // reached its peak under, so it stays unmeasured, as
        // `floored_by_kill` leaves it.
        self.reservation.source = match floor > measured {
            true => ResourceReservationSource::Unmeasured,
            false => ResourceReservationSource::Learned,
        };
        self.rationale.slot_price = Some(SlotPrice {
            jobs: tree.jobs,
            tree_bytes: tree.tree_bytes,
        });
        self.memory_fit_demand_bytes = Some(measured);
        self.memory_fit_floor_bytes = self.rationale.memory_kill.as_ref().map(kill_floor);
        self.memory_fit = MemoryFit::of(Some(measured.max(floor)), memory_budget_bytes);
        if let MemoryFit::Exceeds(ceiling) = &mut self.memory_fit {
            ceiling.killed_here = self.rationale.memory_kill;
        }
    }

    /// Stamp a caller-stated reservation with what the work was measured to
    /// hold, as [`Self::charge_measured_peak`] figures it. The caller's
    /// memory, source and test phase stand: a statement is not replaced by a
    /// slot price, and a test phase measured here never steps a stated charge
    /// down. But a statement does not hide a measurement either (tenet 946): a
    /// compile stated at 4 GiB whose `rustc` was measured at 23 GiB is charged
    /// the measurement wherever its reservation is, by the executor's own
    /// admission, a shared host's ledger, and the commitment inventory that
    /// ledger is rebuilt from after a runner restart. A figure the caller
    /// stated is never lowered.
    pub fn stamp_measured_peak(&mut self, memory_budget_bytes: Option<u64>, slot_width: u32) {
        stamp_measured_reservation(
            &mut self.reservation,
            &self.process_evidence,
            memory_budget_bytes,
            slot_width,
        );
    }

    /// Charge work that nothing of itself has measured the single process its
    /// class prior holds, when that is more than it is charged already, up to
    /// `share_ceiling_bytes`: the machine's single-request share, which is
    /// where every prior stops (cairn/8490).
    ///
    /// Placement judged such work on that process ([`ProcessEvidence::demand`]
    /// with [`ProcessDemandBasis::ClassPrior`]) and then charged it the
    /// cold-start floor, so an agent's first `cargo test` placed on an
    /// estimated 39 GiB rustc was charged 2 GiB and a workspace lane was
    /// admitted beside it on a machine with room for one. The estimate and the
    /// charge are one number now.
    ///
    /// Only where the work has no evidence of its own: a class prior arises
    /// only for an identity no platform measured a process of, and a profile
    /// here, the fleet's borrowed tree peak of this identity, or a caller's
    /// statement each speaks for the work instead, however small (cairn/7870).
    /// The share keeps the prior's charge from filtering a machine. Process
    /// fit can still refuse a prior whose closure is proved heavy.
    pub fn charge_class_prior(&mut self, share_ceiling_bytes: Option<u64>) {
        let Some(demand) = self
            .process_evidence
            .demand
            .as_ref()
            .filter(|demand| demand.basis.is_class_prior() && demand.peak_bytes > 0)
        else {
            return;
        };
        let own_evidence = self.reservation.source != ResourceReservationSource::Unmeasured
            || self.rationale.sample_count > 0
            || self.rationale.fallback == Some(ReservationFallback::FleetPrior);
        if own_evidence {
            return;
        }
        let process_bytes = demand.demand_bytes();
        let charged_bytes =
            share_ceiling_bytes.map_or(process_bytes, |share| process_bytes.min(share));
        if charged_bytes <= self.reservation.memory_charge_bytes() {
            return;
        }
        self.reservation.memory_bytes = charged_bytes;
        self.rationale.class_prior = Some(cairn_common::executor_protocol::ClassPriorCharge {
            process_bytes,
            charged_bytes,
            suite: demand.suite.clone(),
            measured_on: demand.measured_on.as_deref().map(|context| {
                context
                    .rsplit_once(':')
                    .map_or(context, |(_, executor)| executor)
                    .to_string()
            }),
        });
    }

    /// What this work's memory figure stands on, in the words a waiting
    /// request's account gives beside the memory it needs: its own
    /// measurement, its submitter's statement, a class prior and whose (the
    /// narrow class's, or the heavy class's for a Rust compile nothing proves
    /// narrow), or nothing at all.
    pub fn memory_basis(&self) -> String {
        let basis = self.resolved_memory_basis();
        let Some(stated) = &self.rationale.stated_admission else {
            return basis;
        };
        let resolved = if self.reservation.source == ResourceReservationSource::Learned
            || self.reservation.measured_peak_bytes.is_some()
        {
            "learned"
        } else {
            "resolved"
        };
        match stated.describe_memory(resolved) {
            Some(figure) => format!("priced on {figure}; {basis}"),
            None => basis,
        }
    }

    /// [`Self::memory_basis`] before any caller's statement.
    fn resolved_memory_basis(&self) -> String {
        if let Some(charge) = &self.rationale.class_prior {
            let suite = charge.suite.as_deref().unwrap_or("its class");
            let prior = if is_narrow_suite(suite) {
                "the narrow class prior"
            } else if self
                .process_evidence
                .demand
                .as_ref()
                .and_then(|demand| demand.name.as_deref())
                == Some(RUST_COMPILER_PROCESS)
            {
                "the heavy class prior"
            } else {
                "its class prior"
            };
            return format!(
                "priced on {prior} ({suite}'s peak); nothing of this command was measured"
            );
        }
        if self.reservation.source == ResourceReservationSource::Declared {
            "priced on the reservation its submitter stated".to_string()
        } else if self.reservation.source == ResourceReservationSource::Learned
            || self.reservation.measured_peak_bytes.is_some()
        {
            "priced on its own measurement".to_string()
        } else {
            "priced on the cold-start floor; nothing of this command was measured".to_string()
        }
    }

    /// The slot tree this machine measured at `slot_width`, if any, and the
    /// most the work was measured to hold here: that tree, or else the
    /// reservation's own peak, against the largest single process measured
    /// ([`measured_peak_bytes`]).
    fn measured_figure(
        &self,
        memory_budget_bytes: Option<u64>,
        slot_width: u32,
    ) -> (Option<SlotTree>, Option<u64>) {
        measured_figure(
            &self.reservation,
            &self.process_evidence,
            memory_budget_bytes,
            slot_width,
        )
    }
}

/// Stamp a stated reservation from resolved evidence and one machine's facts.
/// This boundary needs no profile store, clock, or host-group configuration.
pub fn stamp_measured_reservation(
    reservation: &mut ResourceReservation,
    evidence: &ProcessEvidence,
    memory_budget_bytes: Option<u64>,
    slot_width: u32,
) {
    let (_, measured) = measured_figure(reservation, evidence, memory_budget_bytes, slot_width);
    reservation.measured_peak_bytes = reservation.measured_peak_bytes.max(measured);
}

fn measured_figure(
    reservation: &ResourceReservation,
    evidence: &ProcessEvidence,
    memory_budget_bytes: Option<u64>,
    slot_width: u32,
) -> (Option<SlotTree>, Option<u64>) {
    let slot = evidence.slot_tree.filter(|tree| tree.jobs == slot_width);
    let own_tree_peak = match slot {
        Some(tree) => Some(tree.tree_bytes),
        None => reservation.measured_peak_bytes,
    };
    (
        slot,
        measured_peak_bytes(own_tree_peak, evidence, memory_budget_bytes),
    )
}

/// What a measurement is charged on a machine with `memory_budget_bytes`: the
/// measurement with the measured-reservation headroom, the headroom stopping
/// at the whole budget when the measurement under it fits there. Work measured
/// to fit a machine is never priced off it by its margin; the measurement
/// itself is never reduced, and one already past the budget keeps its headroom,
/// since nothing about this machine can hold it either way.
fn charged_measurement(measured_bytes: u64, memory_budget_bytes: Option<u64>) -> u64 {
    let priced = with_headroom(measured_bytes);
    match memory_budget_bytes {
        Some(budget) if measured_bytes <= budget => priced.min(budget),
        _ => priced,
    }
}

/// The larger of this machine's own tree peak and the measured largest
/// process, charged as [`charged_measurement`] says, or `None` when neither
/// was measured.
fn measured_peak_bytes(
    own_tree_peak: Option<u64>,
    evidence: &ProcessEvidence,
    memory_budget_bytes: Option<u64>,
) -> Option<u64> {
    let process = evidence
        .demand
        .as_ref()
        .filter(|demand| !matches!(demand.basis, ProcessDemandBasis::ClassPrior { .. }))
        .map(|demand| charged_measurement(demand.peak_bytes, memory_budget_bytes));
    match (own_tree_peak, process) {
        (Some(tree), Some(process)) => Some(tree.max(process)),
        (tree, process) => tree.or(process),
    }
}

/// The key a suite's evidence is learned under: a configured check's name,
/// else the command class, within the project. `None` for an unclassified
/// command, which is exactly the case nothing is known about: learning one
/// interactive shell's rustc under `other` would refuse every unclassified
/// command on a small machine.
pub fn suite_key(
    project_id: &str,
    identity: Option<&CommandResourceIdentity>,
    class: CellCommandClass,
) -> Option<String> {
    match identity.and_then(|identity| identity.suite.as_deref()) {
        Some(suite) => Some(format!("{project_id}/{suite}")),
        None if class == CellCommandClass::Other => None,
        None => Some(format!(
            "{project_id}/{CLASS_SUITE_PREFIX}{}",
            class.as_str()
        )),
    }
}

/// The identity an agent's ad-hoc command is learned under, so the command
/// speaks for itself after one run instead of borrowing its command class's
/// largest peak forever. A batch item and a terminal's declared command mint
/// the same identity from the same text, so a terminal is judged on what a
/// batch of its command measured. `None` for a command no class names: no
/// class suite stands in for one, so nothing would be gained over the profile
/// table's growth.
///
/// In a plain `cargo` invocation everything from the first bare `--` on is
/// the test binary's arguments (filters, `--exact`, `--nocapture`), which do
/// not change what is compiled, so such runs differing only there share one
/// identity. Anything else keeps its whole command line: a shell line can
/// carry a second command after `--` (`cargo test -p a -- x && cargo test -p
/// core`), and folding it into `cargo test -p a` would price an unmeasured
/// large compile as an already-measured small one, or let the large run
/// contaminate the small one's rise-only peak. Whitespace is normalized. The
/// suite is left unset, so the identity's suite is its command class.
pub fn ad_hoc_identity(
    project_id: &str,
    command: &str,
    class: CellCommandClass,
) -> Option<CommandResourceIdentity> {
    use sha2::{Digest, Sha256};
    if class == CellCommandClass::Other {
        return None;
    }
    const SHELL_SYNTAX: &[char] = &[';', '|', '&', '<', '>', '`', '$', '(', ')', '\n', '\r'];
    let tokens: Vec<&str> = command.split_whitespace().collect();
    let plain_cargo = tokens.first() == Some(&"cargo") && !command.contains(SHELL_SYNTAX);
    let compiled = match tokens.iter().position(|token| *token == "--") {
        Some(at) if plain_cargo => &tokens[..at],
        _ => &tokens[..],
    };
    let normalized = compiled.join(" ");
    let mut hasher = Sha256::new();
    for field in ["ad-hoc-command-v1", project_id, normalized.as_str()] {
        hasher.update(field.len().to_be_bytes());
        hasher.update(field.as_bytes());
    }
    Some(CommandResourceIdentity {
        version: cairn_common::executor_protocol::COMMAND_RESOURCE_IDENTITY_VERSION,
        // The prefix is what retention ages these out by: unlike a configured
        // check's, their number follows whatever agents type.
        key: format!(
            "{}{:x}",
            cairn_db::storage::retention::AD_HOC_COMMAND_KEY_PREFIX,
            hasher.finalize()
        ),
        suite: None,
    })
}

/// The identity of an item whose caller stated its class (cairn/8888): its
/// command, a digest of its stdin (inline python's body arrives there), and
/// the stated class, so identical code stating the same class is learned as
/// one command and a different body or class is another. Its suite is its
/// stated class's, which learns only the largest single process a run
/// measured.
pub fn stated_identity(
    project_id: &str,
    command: &str,
    stdin: Option<&str>,
    class: CellCommandClass,
) -> Option<CommandResourceIdentity> {
    use sha2::{Digest, Sha256};
    if class == CellCommandClass::Other {
        return None;
    }
    let normalized = command.split_whitespace().collect::<Vec<_>>().join(" ");
    let stdin_digest = stdin
        .map(|stdin| format!("{:x}", Sha256::digest(stdin.as_bytes())))
        .unwrap_or_default();
    let mut hasher = Sha256::new();
    for field in [
        "stated-command-v1",
        project_id,
        normalized.as_str(),
        stdin_digest.as_str(),
        class.as_str(),
    ] {
        hasher.update(field.len().to_be_bytes());
        hasher.update(field.as_bytes());
    }
    Some(CommandResourceIdentity {
        version: cairn_common::executor_protocol::COMMAND_RESOURCE_IDENTITY_VERSION,
        key: format!(
            "{}{:x}",
            cairn_db::storage::retention::AD_HOC_COMMAND_KEY_PREFIX,
            hasher.finalize()
        ),
        suite: None,
    })
}

/// What marks the narrow half of a configured check's split profile, on both
/// its identity key and its suite.
const NARROW_CLASS_SUFFIX: &str = ":narrow";

/// The narrow identity of a configured check (`narrowMemoryClass` in
/// docs/checks.md): its own key and suite, marked. Keyed on the class, never on
/// what a run selects, so every narrow run of the check shares one profile.
pub fn narrow_identity(identity: &CommandResourceIdentity) -> CommandResourceIdentity {
    let heavy = heavy_identity(identity);
    CommandResourceIdentity {
        key: format!("{}{NARROW_CLASS_SUFFIX}", heavy.key),
        suite: heavy
            .suite
            .map(|suite| format!("{suite}{NARROW_CLASS_SUFFIX}")),
        ..heavy
    }
}

/// The check's own identity, which its heavy runs are placed and learned by.
fn heavy_identity(identity: &CommandResourceIdentity) -> CommandResourceIdentity {
    let unmarked = |value: &str| {
        value
            .strip_suffix(NARROW_CLASS_SUFFIX)
            .unwrap_or(value)
            .to_string()
    };
    CommandResourceIdentity {
        key: unmarked(&identity.key),
        suite: identity.suite.as_deref().map(unmarked),
        ..identity.clone()
    }
}

/// The identity a configured check's completed run teaches: the class its
/// runner declared compiling, whichever class placement chose. A run placed
/// narrow that widened teaches the heavy profile, so the narrow one is never
/// raised by a whole-workspace compile, and a heavy-placed run the runner kept
/// narrow teaches the narrow one. A run that declares nothing is heavy. An
/// identity with no suite is an agent's ad-hoc command and is never remapped.
pub fn learning_identity(
    placed: &CommandResourceIdentity,
    declared: Option<MemoryClass>,
) -> CommandResourceIdentity {
    if placed.suite.is_none() {
        return placed.clone();
    }
    match declared {
        Some(MemoryClass::Narrow) => narrow_identity(placed),
        Some(MemoryClass::Heavy) | None => heavy_identity(placed),
    }
}

/// The identity and suite a completed item teaches, from the ones it was
/// placed under and the result `output` it returned.
pub fn learned_as(
    project_id: &str,
    placed: Option<&CommandResourceIdentity>,
    placed_suite: Option<&str>,
    class: CellCommandClass,
    output: &str,
) -> (Option<CommandResourceIdentity>, Option<String>) {
    match placed {
        Some(placed) if placed.suite.is_some() => {
            let identity = learning_identity(
                placed,
                crate::check_declaration::declared_memory_class(output),
            );
            let suite = suite_key(project_id, Some(&identity), class);
            (Some(identity), suite)
        }
        _ => (placed.cloned(), placed_suite.map(str::to_owned)),
    }
}

/// The class suite an agent's ad hoc compile of `class` is placed and learned
/// under when its selection provably avoids the heavy crates
/// (`narrow_compile`): `class:<class>:narrow`, so neither the class's
/// cairn-core compiles nor its narrow ones stand in for the other.
pub fn narrow_class_suite_key(project_id: &str, class: CellCommandClass) -> String {
    format!(
        "{project_id}/{CLASS_SUITE_PREFIX}{}{NARROW_CLASS_SUFFIX}",
        class.as_str()
    )
}

/// Whether a suite, keyed or as a reader names it, is a narrow class's: a
/// configured check's narrow half or an ad hoc compile's narrow class suite.
fn is_narrow_suite(suite: &str) -> bool {
    suite.ends_with(NARROW_CLASS_SUFFIX)
}

/// What marks a suite keyed by command class rather than by a check's name.
const CLASS_SUITE_PREFIX: &str = "class:";

/// Whether `suite_key` names a command class rather than a configured check.
fn is_class_suite(suite_key: &str) -> bool {
    suite_display(suite_key).starts_with(CLASS_SUITE_PREFIX)
}

/// A suite key as a reader names it: without its project.
fn suite_display(suite_key: &str) -> String {
    suite_key
        .split_once('/')
        .map_or(suite_key, |(_, suite)| suite)
        .to_string()
}

/// The largest single process `identity` and its suite are known to hold on
/// this platform.
///
/// The identity's own number is the largest any context of the same os and
/// architecture measured, raised by any out-of-memory victim's size there. A
/// configured check's suite always joins it: a tiered lane is one suite whose
/// identity moves with its configuration, and any of its runs may compile the
/// whole closure. A command-class suite only stands in for an identity that
/// has measured nothing on any platform, since a class spans unrelated
/// commands, and an identity measured once on any machine then speaks for
/// itself. A class suite's number is not a measurement of this work, so it
/// stands in as a class prior: placement defers a machine too small for it
/// rather than refusing it, and the first run there measures the identity.
///
/// A peak with no process named is never a single-process demand: the macOS
/// sampler cannot attribute its peak to one process, so the number it records
/// is the tree's, and judging it as one process refused the only macOS machine
/// a suite it had just completed there (cairn/6310). Such a peak is returned
/// as `unattributed`, for the reservation and the record; pricing a borrowed
/// tree peak is cairn/6263's.
///
/// A platform that has measured nothing is not left blind (cairn/6312). A
/// cold identity on a platform whose sampler, executor build or machines had
/// never measured it was placed with no single-process demand at all, and
/// the measurement that would have refused it was the kernel's kill. So when
/// this platform has no named number, the identity's and its suite's largest
/// named number on any other platform stands in, marked with the platform it
/// came from; and when no platform has one, a Rust compile (`class`) stands
/// on the project's largest measured rustc across its suites, a class prior
/// that placement defers small machines on rather than refusing them. Only
/// when the project has measured no rustc anywhere is a Rust compile left
/// without a number, and then `unmeasured_compile` says so.
///
/// An ad hoc compile placed under a narrow class suite
/// ([`narrow_class_suite_key`]) and measured nowhere stands on narrow
/// compiles instead: the larger of its class suite's peak and the largest
/// named process any of the project's narrow suites measured (a configured
/// check's `:narrow` half, such as `rust-tests:narrow`, or another class's
/// narrow suite). Only when no narrow compile has measured anything does it
/// fall to the project's largest rustc like any other compile, so a narrow
/// class is never priced below what was measured of it and never priced on
/// nothing.
pub async fn resolve_process_demand(
    db: Arc<LocalDb>,
    identity: Option<&CommandResourceIdentity>,
    suite_key: Option<&str>,
    class: CellCommandClass,
    proved_compile: Option<&str>,
    context: &ProfileContext,
) -> ProcessEvidence {
    let mut unreadable_memory = Vec::new();
    let (own, own_elsewhere) = match identity {
        Some(identity) => memory_lookup(
            load_identity_process_peak(db.clone(), identity, context).await,
            "identity_process_peak",
            &mut unreadable_memory,
        ),
        None => (ProcessEvidence::default(), None),
    };
    let suite = match suite_key {
        Some(key) => memory_lookup(
            load_suite_evidence(db.clone(), key, context).await,
            "suite_evidence",
            &mut unreadable_memory,
        ),
        None => None,
    };
    let class_suite = suite_key.is_some_and(is_class_suite);
    let measured_nowhere = own.is_empty() && own_elsewhere.is_none();
    let suite_applies = !class_suite || measured_nowhere;
    let kills_here = suite.as_ref().and_then(|suite| suite.kills_here.clone());
    let suite_peak = suite
        .as_ref()
        .filter(|_| suite_applies)
        .and_then(|suite| suite.peak.clone())
        .map(|(bytes, name, measured_on)| ProcessDemand {
            peak_bytes: bytes,
            name,
            suite: suite_key.map(suite_display),
            measured_on: Some(measured_on),
            kills_here: None,
            basis: match class_suite {
                true => ProcessDemandBasis::ClassPrior {
                    platform: None,
                    compiles: None,
                },
                false => ProcessDemandBasis::ThisPlatform,
            },
        });
    // The suite's row keeps one peak, a measurement or a victim, with its
    // name; unnamed, it cannot be told from a tree's total, so it is one.
    let (suite_named, suite_unattributed) = match suite_peak {
        Some(peak) if peak.name.is_some() => (Some(peak), None),
        unattributed => (None, unattributed),
    };
    let unattributed = ProcessDemand::max(own.unattributed, suite_unattributed);
    let mut demand = ProcessDemand::max(own.demand, suite_named);
    if demand.is_none() {
        let suite_elsewhere = suite
            .as_ref()
            .filter(|_| suite_applies)
            .and_then(|suite| suite.elsewhere.clone())
            .map(|(bytes, name, measured_on, platform)| ProcessDemand {
                peak_bytes: bytes,
                name: Some(name),
                suite: suite_key.map(suite_display),
                measured_on: Some(measured_on),
                kills_here: None,
                basis: match class_suite {
                    true => ProcessDemandBasis::ClassPrior {
                        platform: Some(platform),
                        compiles: None,
                    },
                    false => ProcessDemandBasis::OtherPlatform { platform },
                },
            });
        demand = ProcessDemand::max(own_elsewhere, suite_elsewhere);
    }
    let project_id = suite_key
        .and_then(|key| key.split_once('/'))
        .map(|(project_id, _)| project_id);
    let narrow_class = class_suite && suite_key.is_some_and(is_narrow_suite);
    if narrow_class && measured_nowhere && class.compiles_rust() {
        if let Some(project_id) = project_id {
            let narrow = memory_lookup(
                load_class_prior(db.clone(), project_id, context, PriorScope::Narrow).await,
                "narrow_class_prior",
                &mut unreadable_memory,
            );
            demand = ProcessDemand::max(demand, narrow);
        }
    }
    if demand.is_none() && class.compiles_rust() {
        if let Some(project_id) = project_id {
            demand = memory_lookup(
                load_class_prior(db.clone(), project_id, context, PriorScope::Heavy).await,
                "class_prior",
                &mut unreadable_memory,
            );
        }
    }
    let unmeasured_compile = demand.is_none() && class.compiles_rust();
    match (&mut demand, kills_here) {
        (Some(demand), kills) => demand.kills_here = kills,
        (None, Some(kills)) => {
            demand = Some(ProcessDemand {
                peak_bytes: 0,
                name: None,
                suite: suite_key.map(suite_display),
                measured_on: Some(context.executor_class.clone()),
                kills_here: Some(kills),
                basis: ProcessDemandBasis::ThisPlatform,
            })
        }
        (None, None) => {}
    }
    if let Some(ProcessDemand {
        basis: ProcessDemandBasis::ClassPrior { compiles, .. },
        ..
    }) = &mut demand
    {
        *compiles = proved_compile.map(str::to_owned);
    }
    // A class suite's test phase and slot tree were measured of whichever
    // commands of the class happened to run, so they never price this work:
    // a 30 GiB tree of one `cargo test` would otherwise refuse a small `cargo
    // test -p` at the executor's memory bound however small its own
    // measurement. A configured suite's figures are the suite's own, and
    // always apply.
    let own = suite.filter(|_| !class_suite);
    let identity_phase =
        match identity.filter(|_| class_suite && class == CellCommandClass::CargoTest) {
            Some(identity) => memory_lookup(
                load_suite_evidence(db, &test_phase_key(identity), context).await,
                "identity_test_phase",
                &mut unreadable_memory,
            )
            .and_then(|evidence| evidence.test_phase),
            None => None,
        };
    ProcessEvidence {
        unreadable_memory,
        demand,
        unattributed,
        unmeasured_compile,
        test_phase: own
            .as_ref()
            .and_then(|suite| suite.test_phase)
            .or(identity_phase),
        slot_tree: own.and_then(|suite| suite.slot_tree),
    }
}

/// Failed reads retain their provenance without replacing successful evidence
/// from independent sites or changing the site's conservative fallback.
fn memory_lookup<T: Default>(
    result: Result<T, String>,
    query: &str,
    failures: &mut Vec<cairn_common::executor_protocol::MemoryEvidenceFailure>,
) -> T {
    match result {
        Ok(value) => value,
        Err(error) => {
            let lower = error.to_ascii_lowercase();
            let error_class = if lower.contains("no such column") || lower.contains("no such table")
            {
                "schema"
            } else {
                "store"
            };
            failures.push(cairn_common::executor_protocol::MemoryEvidenceFailure {
                query: query.into(),
                error_class: error_class.into(),
                error: error.chars().take(512).collect(),
            });
            T::default()
        }
    }
}

/// The name the Linux sampler and the kernel give the Rust compiler, which
/// marks a peak as one of the project's Rust compiles whatever suite it ran
/// under.
const RUST_COMPILER_PROCESS: &str = "rustc";

/// Another platform as a reader of `context`'s machine names it: its
/// architecture, or its system and architecture when the system differs.
fn platform_label(os: &str, arch: &str, context: &ProfileContext) -> String {
    if os == context.os {
        arch.to_string()
    } else {
        format!("{os} {arch}")
    }
}

/// What one suite has measured: on this platform, its largest process with
/// its name and the context that measured it, and its kills in this
/// context; elsewhere, its largest named process with the context and the
/// platform that measured it.
#[derive(Clone)]
struct SuiteEvidence {
    peak: Option<(u64, Option<String>, String)>,
    kills_here: Option<SuiteKills>,
    elsewhere: Option<(u64, String, String, String)>,
    /// Its test phase in this machine context.
    test_phase: Option<TestPhaseEvidence>,
    /// Its tree at this machine context's compile slot width.
    slot_tree: Option<SlotTree>,
}

/// The identity's evidence on this platform, and its largest single process
/// measured on any other.
async fn load_identity_process_peak(
    db: Arc<LocalDb>,
    identity: &CommandResourceIdentity,
    context: &ProfileContext,
) -> Result<(ProcessEvidence, Option<ProcessDemand>), String> {
    let lookup = Lookup::new(
        &db,
        format!(
            "identity_process_peak\u{1f}{}\u{1f}{}\u{1f}{}",
            identity.version,
            identity.key,
            context.lookup_key()
        ),
    );
    if let Some(hit) = lookup.hit() {
        return Ok(hit);
    }
    let identity = identity.clone();
    let context = context.clone();
    let read = db.read(|conn| {
        let identity = identity.clone();
        let context = context.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT executor_class, upper_process_peak_bytes, process_peak_name, oom_victim_rss_bytes, os, arch
                     FROM command_resource_profiles
                     WHERE identity_version=?1 AND command_identity=?2",
                    params![identity.version as i64, identity.key],
                )
                .await?;
            let mut evidence = ProcessEvidence::default();
            let mut elsewhere: Option<ProcessDemand> = None;
            while let Some(row) = rows.next().await? {
                let measured_on = row.get::<String>(0)?;
                let measured = row.get::<Option<i64>>(1)?.map(|value| value as u64);
                let name = row.get::<Option<String>>(2)?;
                let victim = row.get::<Option<i64>>(3)?.map(|value| value as u64);
                let os = row.get::<String>(4)?;
                let arch = row.get::<String>(5)?;
                let basis = if os == context.os && arch == context.arch {
                    ProcessDemandBasis::ThisPlatform
                } else {
                    ProcessDemandBasis::OtherPlatform {
                        platform: platform_label(&os, &arch, &context),
                    }
                };
                let at = |peak_bytes, name| {
                    Some(ProcessDemand {
                        peak_bytes,
                        name,
                        suite: None,
                        measured_on: Some(measured_on.clone()),
                        kills_here: None,
                        basis: basis.clone(),
                    })
                };
                // A victim is one process whether or not it was named; a
                // measured peak is one only when its process was.
                let (single, unattributed) = match name {
                    Some(_) => (measured.max(victim), None),
                    None => (victim, measured),
                };
                if !basis.is_this_platform() {
                    // Another platform lends only a single process: a tree's
                    // total there says even less here than it does there.
                    if let Some(peak) = single {
                        elsewhere = ProcessDemand::max(elsewhere, at(peak, name));
                    }
                    continue;
                }
                if let Some(peak) = single {
                    evidence.demand = ProcessDemand::max(evidence.demand, at(peak, name));
                }
                if let Some(peak) = unattributed {
                    evidence.unattributed =
                        ProcessDemand::max(evidence.unattributed, at(peak, None));
                }
            }
            Ok((evidence, elsewhere))
        })
    })
    .await
    .map_err(|error| error.to_string());
    lookup.keep(&read);
    read
}

pub(crate) fn test_phase_key(identity: &CommandResourceIdentity) -> String {
    format!("test-phase:{}:{}", identity.version, identity.key)
}

async fn load_suite_evidence(
    db: Arc<LocalDb>,
    suite_key: &str,
    context: &ProfileContext,
) -> Result<Option<SuiteEvidence>, String> {
    let lookup = Lookup::new(
        &db,
        format!(
            "suite_evidence\u{1f}{suite_key}\u{1f}{}",
            context.lookup_key()
        ),
    );
    if let Some(hit) = lookup.hit() {
        return Ok(hit);
    }
    let suite_key = suite_key.to_string();
    let context = context.clone();
    let read = db
        .read(|conn| {
            let suite_key = suite_key.clone();
            let context = context.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT executor_class, upper_process_peak_bytes, process_peak_name,
                            oom_kill_count, oom_machine_total_bytes, os, arch,
                            oom_kill_memory_brake, oom_crowded_kill_count,
                            oom_crowded_most_co_resident, oom_crowded_memory_brake,
                            oom_crowded_killed_at_unix_ms, upper_test_phase_peak_bytes,
                            upper_test_phase_bytes_per_test, slot_jobs, slot_tree_peak_bytes
                     FROM suite_memory_evidence
                     WHERE suite_key=?1",
                        params![suite_key],
                    )
                    .await?;
                let mut evidence = SuiteEvidence {
                    peak: None,
                    kills_here: None,
                    elsewhere: None,
                    test_phase: None,
                    slot_tree: None,
                };
                let mut any = false;
                while let Some(row) = rows.next().await? {
                    any = true;
                    let executor_class = row.get::<String>(0)?;
                    let os = row.get::<String>(5)?;
                    let arch = row.get::<String>(6)?;
                    if os != context.os || arch != context.arch {
                        let peak = row.get::<Option<i64>>(1)?.map(|value| value as u64);
                        if let (Some(peak), Some(name)) = (peak, row.get::<Option<String>>(2)?) {
                            if evidence
                                .elsewhere
                                .as_ref()
                                .is_none_or(|(held, ..)| peak > *held)
                            {
                                evidence.elsewhere = Some((
                                    peak,
                                    name,
                                    executor_class,
                                    platform_label(&os, &arch, &context),
                                ));
                            }
                        }
                        continue;
                    }
                    if let Some(peak) = row.get::<Option<i64>>(1)?.map(|value| value as u64) {
                        if evidence
                            .peak
                            .as_ref()
                            .is_none_or(|(held, _, _)| peak > *held)
                        {
                            evidence.peak =
                                Some((peak, row.get::<Option<String>>(2)?, executor_class.clone()));
                        }
                    }
                    if executor_class == context.executor_class {
                        let kills = suite_kills_from_row(&row, 3)?;
                        if kills.alone > 0 || kills.crowded.is_some() {
                            evidence.kills_here = Some(kills);
                        }
                        let peak = row.get::<Option<i64>>(12)?;
                        let per_test = row.get::<Option<i64>>(13)?;
                        if let (Some(peak), Some(per_test)) = (peak, per_test) {
                            evidence.test_phase = Some(TestPhaseEvidence {
                                peak_bytes: peak.max(0) as u64,
                                bytes_per_concurrent_test: per_test.max(0) as u64,
                            });
                        }
                        evidence.slot_tree =
                            match (row.get::<Option<i64>>(14)?, row.get::<Option<i64>>(15)?) {
                                (Some(jobs), Some(tree)) if jobs > 0 && tree > 0 => {
                                    Some(SlotTree {
                                        jobs: u32::try_from(jobs).unwrap_or(u32::MAX),
                                        tree_bytes: tree as u64,
                                    })
                                }
                                _ => None,
                            };
                    }
                }
                Ok(any.then_some(evidence))
            })
        })
        .await
        .map_err(|error| error.to_string());
    lookup.keep(&read);
    read
}

/// The kill columns of a `suite_memory_evidence` row, from `first`:
/// `oom_kill_count, oom_machine_total_bytes`, then two columns this reader
/// skips (`os, arch`), then `oom_kill_memory_brake, oom_crowded_kill_count,
/// oom_crowded_most_co_resident, oom_crowded_memory_brake,
/// oom_crowded_killed_at_unix_ms`.
fn suite_kills_from_row(
    row: &cairn_db::turso::Row,
    first: usize,
) -> Result<SuiteKills, cairn_db::turso::Error> {
    let alone = row.get::<i64>(first)?.max(0) as u32;
    let total = row.get::<Option<i64>>(first + 1)?;
    let crowded_count = row.get::<i64>(first + 5)?.max(0) as u32;
    Ok(SuiteKills {
        event: None,
        alone: if total.is_some() { alone } else { 0 },
        machine_total_bytes: total.map_or(0, |total| total.max(0) as u64),
        memory_brake: row.get::<Option<i64>>(first + 4)?.map(|brake| brake != 0),
        crowded: (crowded_count > 0)
            .then(|| -> Result<_, cairn_db::turso::Error> {
                Ok(CrowdedKills {
                    count: crowded_count,
                    most_co_resident: row
                        .get::<Option<i64>>(first + 6)?
                        .map(|commands| commands.max(0) as u32),
                    memory_brake: row
                        .get::<Option<i64>>(first + 7)?
                        .is_some_and(|brake| brake != 0),
                    last_killed_at_unix_ms: row
                        .get::<Option<i64>>(first + 8)?
                        .map_or(0, |at| at.max(0) as u64),
                })
            })
            .transpose()?,
    })
}

/// Which of the project's suites a class prior is drawn from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PriorScope {
    /// Every suite, by its rustc: the price of a compile nothing proves
    /// narrow, whatever it builds.
    Heavy,
    /// Only the narrow suites (`…:narrow`), by their largest named process,
    /// whichever process that was: what a provably narrow compile has been
    /// measured to hold.
    Narrow,
}

/// The class prior for a Rust compile of `project_id` that nothing has
/// measured on any platform: the largest rustc any of the project's suites
/// measured, or lost to the kernel, on any machine, or under
/// [`PriorScope::Narrow`] the largest named process of its narrow suites. A
/// largest rather than a typical number, because what it guards against is a
/// kill.
///
/// Only suites that sampled their process within
/// [`MEMORY_EVIDENCE_STALE_AFTER_MS`] of the scope's newest sample compete
/// (`process_peak_at_unix_ms`; a completion that sampled nothing does not
/// count, or a warm no-op of a small suite could push a large one out), so a
/// suite the project retired, whose
/// figure no completion can lower again, stops pricing compiles a week after
/// the active suites move on. The window is relative to the newest row, not to
/// the clock: the newest row always qualifies, so evidence that exists never
/// reads as none, and a project that has been quiet for weeks keeps the
/// largest figure of its last active week rather than the freshest row, which
/// could be a small crate's.
async fn load_class_prior(
    db: Arc<LocalDb>,
    project_id: &str,
    context: &ProfileContext,
    scope: PriorScope,
) -> Result<Option<ProcessDemand>, String> {
    let lookup = Lookup::new(
        &db,
        format!(
            "class_prior\u{1f}{scope:?}\u{1f}{project_id}\u{1f}{}",
            context.lookup_key()
        ),
    );
    if let Some(hit) = lookup.hit() {
        return Ok(hit);
    }
    let prefix = format!("{project_id}/");
    let context = context.clone();
    let read = db
        .read(|conn| {
            let prefix = prefix.clone();
            let context = context.clone();
            Box::pin(async move {
                let mut rows = match scope {
                    PriorScope::Heavy => {
                        conn.query(
                            "WITH scope AS (
                               SELECT suite_key, executor_class, os, arch, upper_process_peak_bytes,
                                   process_peak_name,
                                   COALESCE(process_peak_at_unix_ms, updated_at_unix_ms) AS sampled_at
                               FROM suite_memory_evidence
                               WHERE substr(suite_key, 1, ?2) = ?1 AND process_peak_name = ?3
                                 AND upper_process_peak_bytes IS NOT NULL)
                             SELECT suite_key, executor_class, os, arch, upper_process_peak_bytes,
                                 process_peak_name
                             FROM scope
                             WHERE sampled_at >= (SELECT MAX(sampled_at) FROM scope) - ?4
                             ORDER BY upper_process_peak_bytes DESC
                             LIMIT 1",
                            params![
                                prefix.clone(),
                                prefix.len() as i64,
                                RUST_COMPILER_PROCESS,
                                MEMORY_EVIDENCE_STALE_AFTER_MS as i64
                            ],
                        )
                        .await?
                    }
                    PriorScope::Narrow => {
                        conn.query(
                            "WITH scope AS (
                               SELECT suite_key, executor_class, os, arch, upper_process_peak_bytes,
                                   process_peak_name,
                                   COALESCE(process_peak_at_unix_ms, updated_at_unix_ms) AS sampled_at
                               FROM suite_memory_evidence
                               WHERE substr(suite_key, 1, ?2) = ?1
                                 AND substr(suite_key, length(suite_key) - ?4 + 1) = ?3
                                 AND process_peak_name IS NOT NULL
                                 AND upper_process_peak_bytes IS NOT NULL)
                             SELECT suite_key, executor_class, os, arch, upper_process_peak_bytes,
                                 process_peak_name
                             FROM scope
                             WHERE sampled_at >= (SELECT MAX(sampled_at) FROM scope) - ?5
                             ORDER BY upper_process_peak_bytes DESC
                             LIMIT 1",
                            params![
                                prefix.clone(),
                                prefix.len() as i64,
                                NARROW_CLASS_SUFFIX,
                                NARROW_CLASS_SUFFIX.len() as i64,
                                MEMORY_EVIDENCE_STALE_AFTER_MS as i64
                            ],
                        )
                        .await?
                    }
                };
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                let suite_key = row.get::<String>(0)?;
                let os = row.get::<String>(2)?;
                let arch = row.get::<String>(3)?;
                Ok(Some(ProcessDemand {
                    peak_bytes: row.get::<i64>(4)?.max(0) as u64,
                    name: row.get::<Option<String>>(5)?,
                    suite: Some(suite_display(&suite_key)),
                    measured_on: Some(row.get::<String>(1)?),
                    kills_here: None,
                    basis: ProcessDemandBasis::ClassPrior {
                        platform: (os != context.os || arch != context.arch)
                            .then(|| platform_label(&os, &arch, &context)),
                        compiles: None,
                    },
                }))
            })
        })
        .await
        .map_err(|error| error.to_string());
    lookup.keep(&read);
    read
}

/// Fold one completion into its suite's evidence in this machine context:
/// the largest single process it held, its build-job processes when it ran
/// enough of them to speak for a typical job, and, for an out-of-memory kill,
/// the victim's size and the kill, read alone or crowded by `machine`'s
/// admission ([`SuiteKills`]).
///
/// Every completion with a suite teaches this, measured identity or not: an
/// agent's batch carries no command identity, and its suite is the only
/// place its evidence can live. The peak does not decay: warm runs say
/// nothing about the cold compile, and one process's working set depends on
/// the code, not on how busy the machine was. It falls only when the code
/// did, as runs built from nothing on newer `source` show
/// ([`PEAK_SUPERSEDED_AFTER`]), or as a week of whole compiles on newer
/// source shows ([`PEAK_AGED_AFTER_COMPILES`]); a class suite's falls only
/// by the week, since its runs are whichever commands of the class happened
/// to run. The kills are not: a
/// successful run of the suite here is the machine's later answer that it can
/// hold it, and clears them. Compile-class work must also measure enough job
/// processes to represent its width-dependent demand; a warm no-op cannot
/// release its kill policy.
#[allow(clippy::too_many_arguments)]
pub async fn observe_suite(
    db: Arc<LocalDb>,
    suite_key: Option<&str>,
    class: CellCommandClass,
    context: &ProfileContext,
    metadata: &CellExecutionMeta,
    kind: CompletionKind,
    machine: MachineAdmission,
    source: CompletedSource,
) {
    let Some(suite_key) = suite_key else { return };
    if kind == CompletionKind::SelectedNothing {
        return;
    }
    let peak_source = PeakSource::of(metadata, class, kind, source);
    let mut peak = metadata
        .peak_process
        .as_ref()
        .map(|peak| (peak.bytes, peak.name.clone()));
    let mut kills = KillsSeen::Neither;
    if let Some(CommandStop::OomKilled {
        rss_bytes,
        machine_total_bytes,
        process_name,
        bound_bytes,
        pid,
        ..
    }) = &metadata.stop
    {
        if let Some(victim) = rss_bytes {
            if peak.as_ref().is_none_or(|(held, _)| victim > held) {
                peak = Some((*victim, process_name.clone()));
            }
        }
        kills = KillsSeen::Killed(SuiteKill {
            event: Some(MemoryKillEvent {
                pid: Some(*pid),
                victim_resident_bytes: *rss_bytes,
                killed_at_unix_ms: metadata.finished_at_unix_ms,
                bound_bytes: *bound_bytes,
                cause: if bound_bytes.is_some() {
                    MemoryKillCause::ExecutorCgroup
                } else {
                    MemoryKillCause::Unknown
                },
            }),
            machine_total_bytes: *machine_total_bytes,
            admission: KillAdmission::of(metadata, machine),
        });
    } else if kind == CompletionKind::Succeeded
        && (!class.is_compile_class()
            || metadata
                .build_job_processes
                .is_some_and(|jobs| jobs.speaks_for_a_typical_job()))
    {
        kills = KillsSeen::CleanRun;
    }
    let _ = record_suite_evidence(
        db,
        suite_key,
        context,
        metadata.finished_at_unix_ms,
        peak,
        kills,
        None,
        metadata.test_phase,
        slot_sample(metadata),
        peak_source,
    )
    .await;
}

/// One run's tree at the compile slot width it was granted (cairn/7303): the
/// build jobs its cargo was told and its tree peak. `None` where the executor
/// stated no build jobs or measured no tree.
///
/// The jobs are what the executor set where the command left them unset; a
/// run whose command set its own ([`BuildJobs::command_sets_jobs`]) ran at a
/// width nothing can prove, and is not sampled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotSample {
    pub jobs: u32,
    pub tree_bytes: u64,
    /// Whether the run was cold. Only a cold run may set the figure of a
    /// width this machine has not measured the suite at, so a warm rebuild of
    /// a few crates is never the first figure a new width charges.
    pub cold: bool,
}

pub fn slot_sample(metadata: &CellExecutionMeta) -> Option<SlotSample> {
    let build_jobs = metadata.allocation.as_ref()?.build_jobs?;
    // A command that set its own jobs, or whose caller stated its admission
    // for nested work, did not provably run at `jobs`.
    if build_jobs.command_sets_jobs.is_some() || build_jobs.caller_stated.is_some() {
        return None;
    }
    Some(SlotSample {
        jobs: build_jobs.jobs.max(1),
        tree_bytes: metadata.peak_rss_bytes?,
        cold: matches!(
            metadata.warmth,
            Some(ExecutionWarmth::Cold | ExecutionWarmth::RepositoryOnly)
        ),
    })
}

/// What one observation says about a suite's kills here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KillsSeen {
    Killed(SuiteKill),
    /// The suite ran to success here: whatever killed it before no longer
    /// does, and its kills here are forgotten.
    CleanRun,
    Neither,
}

/// Forget every suite's kills on `executor_id`, whatever machine context it
/// was in, and the solo-kill ceiling its command profiles hold: the
/// operator's `repaired`, the word for what no run of the machine has had the
/// chance to show. Returns the suites cleared.
pub async fn forget_kills_on(db: &LocalDb, executor_id: &str) -> Result<u64, String> {
    let _written = Writing::of(db);
    // A context is `device:executor`; the device can be unknown to a runner
    // the machine is not connected to, so the executor's half identifies it.
    let suffix = format!(":{executor_id}");
    let cleared = db
        .execute(
            format!(
                "UPDATE suite_memory_evidence SET {FORGET_SUITE_KILLS}
                 WHERE substr(executor_class, -?2) = ?1
                   AND (oom_kill_count > 0 OR oom_crowded_kill_count > 0)"
            ),
            (suffix.clone(), suffix.len() as i64),
        )
        .await
        .map_err(|error| format!("Failed to forget the machine's suite kills: {error}"))?;
    db.execute(
        "UPDATE command_resource_profiles SET oom_alone_machine_bytes = NULL
         WHERE substr(executor_class, -?2) = ?1 AND oom_alone_machine_bytes IS NOT NULL",
        (suffix.clone(), suffix.len() as i64),
    )
    .await
    .map_err(|error| format!("Failed to forget the machine's solo kills: {error}"))?;
    Ok(cleared)
}

/// The assignments that empty a suite row's kill ledger.
const FORGET_SUITE_KILLS: &str = "oom_kill_count = 0, oom_machine_total_bytes = NULL,
     oom_kill_memory_brake = NULL, oom_crowded_kill_count = 0,
     oom_crowded_most_co_resident = NULL, oom_crowded_memory_brake = NULL,
     oom_crowded_killed_at_unix_ms = NULL, oom_event_json = NULL";

/// One out-of-memory kill of a suite's process outside any completion: a
/// resident's, which the executor reports on its health rather than on a
/// result. Its victim's size and name are learned when the executor read
/// them. A resident states no load at its start, so its kill is never read as
/// alone: it counts as crowded, with `memory_brake` the machine's brake state.
///
/// Idempotent by `(machine context, killed_at_unix_ms, pid)`: the machine
/// re-reports a kill on every snapshot for a day, and a runner that restarts
/// reads it again.
pub async fn observe_suite_kill(
    db: Arc<LocalDb>,
    suite_key: &str,
    context: &ProfileContext,
    kill: &cairn_common::executor_protocol::OomKillReport,
    machine_total_bytes: Option<u64>,
    memory_brake: bool,
) {
    let victim = kill
        .footprint_bytes
        .map(|bytes| (bytes, kill.process_name.clone()));
    if victim.is_none() && machine_total_bytes.is_none() {
        return;
    }
    let _ = record_suite_evidence(
        db,
        suite_key,
        context,
        kill.killed_at_unix_ms,
        victim,
        KillsSeen::Killed(SuiteKill {
            event: Some(MemoryKillEvent {
                pid: Some(kill.pid),
                victim_resident_bytes: kill.footprint_bytes,
                killed_at_unix_ms: kill.killed_at_unix_ms,
                bound_bytes: None,
                cause: MemoryKillCause::Unknown,
            }),
            machine_total_bytes,
            admission: KillAdmission {
                co_resident_commands: None,
                memory_brake,
            },
        }),
        Some(kill.pid),
        None,
        None,
        // A resident's kill dates no source and built nothing: its victim
        // can raise the suite's figure and never lower it, and as a kill it
        // starts the platform's streak over.
        PeakSource {
            killed: true,
            ..PeakSource::default()
        },
    )
    .await;
}

/// How old a resident kill may be and still be learned. An executor keeps its
/// last kills by count, not age, so it may report one for days; the runner
/// learns only kills younger than this, measured against now.
pub const RESIDENT_KILL_LEARNING_HORIZON_MS: u64 = 24 * 60 * 60 * 1_000;

/// How long a learned resident kill's identity is kept: twice the learning
/// horizon, so every kill still young enough to be learned keeps its identity
/// and is never counted again, and pruning removes only identities older than
/// anything the runner would replay.
const RESIDENT_KILL_IDENTITY_KEPT_MS: u64 = 2 * RESIDENT_KILL_LEARNING_HORIZON_MS;

/// Fold one observation into the suite's row in this machine context. A
/// test phase raises the row's test-phase peak and per-test figure, never
/// lowering either: a warm run says nothing about the cold one. A slot
/// sample at the row's width raises its slot tree at once and lowers it by
/// [`PEAK_DECAY_DIVISOR`] of the gap, so one outlier does not hold it for
/// ever; a cold sample at another width replaces it, because the machine now
/// grants that width.
/// The largest process rises here too, and falls only through
/// [`fold_process_peak`].
#[allow(clippy::too_many_arguments)]
async fn record_suite_evidence(
    db: Arc<LocalDb>,
    suite_key: &str,
    context: &ProfileContext,
    finished_at_unix_ms: u64,
    peak: Option<(u64, Option<String>)>,
    kills: KillsSeen,
    resident_kill: Option<u32>,
    test_phase: Option<TestPhaseMeasurement>,
    slot: Option<SlotSample>,
    peak_source: PeakSource,
) -> Result<(), String> {
    let _written = Writing::teaching(&db, super::profile_reads::suite_scopes(suite_key));
    if peak.is_none() && kills == KillsSeen::Neither && test_phase.is_none() && slot.is_none() {
        return Ok(());
    }
    let suite_key = suite_key.to_string();
    let context = context.clone();
    db.write(move |conn| {
        let suite_key = suite_key.clone();
        let context = context.clone();
        let peak = peak.clone();
        Box::pin(async move {
            // A resident kill is re-reported on every health snapshot until it
            // ages out of the machine's record; its stored identity is what
            // keeps it counted once, across runner restarts too.
            if let Some(pid) = resident_kill {
                let inserted = conn
                    .execute(
                        "INSERT INTO resident_kills_learned (executor_class, killed_at_unix_ms, pid)
                         VALUES (?1, ?2, ?3) ON CONFLICT DO NOTHING",
                        params![
                            context.executor_class.clone(),
                            finished_at_unix_ms as i64,
                            pid as i64
                        ],
                    )
                    .await?;
                if inserted == 0 {
                    return Ok(());
                }
                conn.execute(
                    "DELETE FROM resident_kills_learned WHERE executor_class=?1 AND killed_at_unix_ms < ?2",
                    params![
                        context.executor_class.clone(),
                        finished_at_unix_ms.saturating_sub(RESIDENT_KILL_IDENTITY_KEPT_MS) as i64
                    ],
                )
                .await?;
            }
            let key = params![
                suite_key.clone(),
                context.executor_class.clone(),
                context.os.clone(),
                context.arch.clone()
            ];
            let (held, policy_observed_at) = {
                let mut rows = conn
                    .query(
                        "SELECT oom_kill_count, oom_machine_total_bytes, 0, 0,
                                oom_kill_memory_brake, oom_crowded_kill_count,
                                oom_crowded_most_co_resident, oom_crowded_memory_brake,
                                oom_crowded_killed_at_unix_ms, oom_event_json, oom_policy_observed_at_unix_ms
                         FROM suite_memory_evidence
                         WHERE suite_key=?1 AND executor_class=?2 AND os=?3 AND arch=?4",
                        key,
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => {
                        let mut kills = suite_kills_from_row(&row, 0)?;
                        kills.event = row.get::<Option<String>>(9)?.and_then(|json| serde_json::from_str(&json).ok());
                        (kills, row.get::<i64>(10)?.max(0) as u64)
                    },
                    None => (SuiteKills::default(), 0),
                }
            };
            let mut new_kill = true;
            if let KillsSeen::Killed(kill) = kills {
                if let Some(event) = kill.event {
                    let json = serde_json::to_string(&event).expect("kill event serializes");
                    new_kill = conn.execute("INSERT INTO memory_kill_events (scope_kind, scope_key, executor_class, os, arch, toolchain_fingerprint, killed_at_unix_ms, event_json) VALUES ('suite',?1,?2,?3,?4,?5,?6,?7) ON CONFLICT DO NOTHING",
                        params![suite_key.clone(), context.executor_class.clone(), context.os.clone(), context.arch.clone(), context.toolchain_fingerprint.clone(), event.killed_at_unix_ms as i64, json]).await? > 0;
                }
            }
            // Persist clean-first watermarks too: a delayed older kill report
            // must not resurrect policy even when no peak was measured.
            let policy_at = if kills == KillsSeen::Neither { policy_observed_at } else { policy_observed_at.max(finished_at_unix_ms) };
            // Distinct victims can share a census timestamp. Replay identity,
            // not time equality, deduplicates kills; a clean run must be later.
            let ledger = match kills {
                KillsSeen::Killed(kill) if new_kill && finished_at_unix_ms >= policy_observed_at => held.fold(&kill, finished_at_unix_ms),
                KillsSeen::CleanRun if finished_at_unix_ms > policy_observed_at => SuiteKills::default(),
                _ => held,
            };
            let event_json = ledger.event.map(|event| serde_json::to_string(&event).expect("kill event serializes"));
            let crowded = ledger.crowded.as_ref();
            let (peak_bytes, peak_name) = match &peak {
                Some((bytes, name)) => (Some(*bytes as i64), name.clone()),
                None => (None, None),
            };
            conn.execute(
                r#"INSERT INTO suite_memory_evidence (suite_key, executor_class, os, arch, upper_process_peak_bytes, process_peak_name, oom_kill_count, oom_machine_total_bytes, updated_at_unix_ms, oom_kill_memory_brake, oom_crowded_kill_count, oom_crowded_most_co_resident, oom_crowded_memory_brake, oom_crowded_killed_at_unix_ms, upper_test_phase_peak_bytes, upper_test_phase_bytes_per_test, oom_event_json, oom_policy_observed_at_unix_ms, slot_jobs, slot_tree_peak_bytes, process_peak_at_unix_ms)
                   VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, CASE WHEN ?21 THEN ?19 ELSE NULL END, CASE WHEN ?21 THEN ?20 ELSE NULL END, CASE WHEN ?5 IS NULL THEN NULL ELSE ?9 END)
                   ON CONFLICT(suite_key, executor_class, os, arch) DO UPDATE SET
                     process_peak_at_unix_ms=CASE WHEN ?5 IS NULL THEN suite_memory_evidence.process_peak_at_unix_ms ELSE MAX(COALESCE(suite_memory_evidence.process_peak_at_unix_ms, 0), ?9) END,
                     upper_process_peak_bytes=CASE WHEN ?5 IS NULL THEN suite_memory_evidence.upper_process_peak_bytes WHEN suite_memory_evidence.upper_process_peak_bytes IS NULL OR ?5 >= suite_memory_evidence.upper_process_peak_bytes THEN ?5 ELSE suite_memory_evidence.upper_process_peak_bytes END,
                     process_peak_name=CASE WHEN ?5 IS NOT NULL AND (suite_memory_evidence.upper_process_peak_bytes IS NULL OR ?5 >= suite_memory_evidence.upper_process_peak_bytes) THEN COALESCE(?6, suite_memory_evidence.process_peak_name) ELSE suite_memory_evidence.process_peak_name END,
                     oom_kill_count=?7,
                     oom_machine_total_bytes=?8,
                     updated_at_unix_ms=MAX(suite_memory_evidence.updated_at_unix_ms, ?9),
                     oom_kill_memory_brake=?10,
                     oom_crowded_kill_count=?11,
                     oom_crowded_most_co_resident=?12,
                     oom_crowded_memory_brake=?13,
                     oom_crowded_killed_at_unix_ms=?14,
                     upper_test_phase_peak_bytes=CASE WHEN ?15 IS NULL THEN suite_memory_evidence.upper_test_phase_peak_bytes WHEN suite_memory_evidence.upper_test_phase_peak_bytes IS NULL OR ?15 > suite_memory_evidence.upper_test_phase_peak_bytes THEN ?15 ELSE suite_memory_evidence.upper_test_phase_peak_bytes END,
                     upper_test_phase_bytes_per_test=CASE WHEN ?16 IS NULL THEN suite_memory_evidence.upper_test_phase_bytes_per_test WHEN suite_memory_evidence.upper_test_phase_bytes_per_test IS NULL OR ?16 > suite_memory_evidence.upper_test_phase_bytes_per_test THEN ?16 ELSE suite_memory_evidence.upper_test_phase_bytes_per_test END,
                     oom_event_json=?17,
                     oom_policy_observed_at_unix_ms=?18,
                     slot_tree_peak_bytes=CASE
                       WHEN ?19 IS NULL THEN suite_memory_evidence.slot_tree_peak_bytes
                       WHEN suite_memory_evidence.slot_jobs = ?19 THEN CASE
                         WHEN ?20 >= COALESCE(suite_memory_evidence.slot_tree_peak_bytes, 0) THEN ?20
                         ELSE suite_memory_evidence.slot_tree_peak_bytes - (suite_memory_evidence.slot_tree_peak_bytes - ?20) / ?22 END
                       WHEN ?21 THEN ?20
                       ELSE suite_memory_evidence.slot_tree_peak_bytes END,
                     slot_jobs=CASE
                       WHEN ?19 IS NULL THEN suite_memory_evidence.slot_jobs
                       WHEN suite_memory_evidence.slot_jobs = ?19 THEN ?19
                       WHEN ?21 THEN ?19
                       ELSE suite_memory_evidence.slot_jobs END"#,
                // Passed as a Vec: in a debug build an `execute` over an array
                // of more than twenty parameters costs its caller a 32 KiB
                // poll frame, which a check's placement path cannot spare.
                params![
                    suite_key.clone(),
                    context.executor_class.clone(),
                    context.os.clone(),
                    context.arch.clone(),
                    peak_bytes,
                    peak_name,
                    ledger.alone as i64,
                    (ledger.alone > 0).then_some(ledger.machine_total_bytes as i64),
                    finished_at_unix_ms as i64,
                    ledger.memory_brake.map(i64::from),
                    crowded.map_or(0, |crowded| crowded.count as i64),
                    crowded.and_then(|crowded| crowded.most_co_resident.map(i64::from)),
                    crowded.map(|crowded| i64::from(crowded.memory_brake)),
                    crowded.map(|crowded| crowded.last_killed_at_unix_ms as i64),
                    test_phase.map(|phase| phase.peak_bytes as i64),
                    test_phase.map(|phase| phase.bytes_per_concurrent_test() as i64),
                    event_json,
                    policy_at as i64,
                    slot.map(|slot| i64::from(slot.jobs)),
                    slot.map(|slot| slot.tree_bytes as i64),
                    i64::from(slot.is_some_and(|slot| slot.cold)),
                    PEAK_DECAY_DIVISOR as i64
                ]
                .into_iter()
                .collect::<cairn_db::turso::Result<Vec<_>>>()?,
            )
            .await?;
            // A kill that reported no size still starts the streak and the
            // age over: it is new evidence whatever it measured.
            let reading = match peak {
                Some((bytes, name)) => Some(peak_source.reading(bytes, name)),
                None if peak_source.killed => Some(peak_source.reading(0, None)),
                None => None,
            };
            if let Some(reading) = reading {
                fold_process_peak(conn, PeakRows::Suite(&suite_key), &context, &reading).await?;
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

/// How many completions built from nothing must each report a smaller
/// largest process than a platform's standing figure, on source newer than
/// that figure was measured on, before the largest of what they reported
/// replaces it (cairn/6262).
///
/// Five, from the fleet's own numbers. Machines of one platform agree on a
/// cold compile's largest rustc to within about 3% (the cairn rust-tests
/// suite read 28.0 to 29.0 GiB across four Linux machines on 2026-11-17), so
/// the largest of five is the code's figure rather than one run's luck. The
/// heaviest suite completes from nothing about twice a day on its busiest
/// platform (19 such rust-tests runs on linux x86_64 in ten days), so a
/// genuine shrink is believed within about three days.
///
/// The same streak retires a recorded out-of-memory victim: a victim stands
/// in the platform's figure beside the measured peaks, every kill starts the
/// streak over, and a completed streak clears the platform's victims with
/// the figure it lowers. A kill is evidence about the code that ran then;
/// five clean runs built from nothing since are the evidence now.
///
/// The streak is never applied to a class suite: five cold runs of a small
/// command of the class say nothing about the large one. A class suite falls
/// only by age ([`PEAK_AGED_AFTER_COMPILES`]).
pub const PEAK_SUPERSEDED_AFTER: u32 = 5;

/// How long memory evidence nothing refreshed still speaks: a class prior
/// draws only on suites observed within this of the newest observation, and a
/// largest process nothing re-reached for this long can fall by age. A week,
/// the same span after which a duration profile stops speaking, kept as its
/// own constant so the two policies can move apart.
const MEMORY_EVIDENCE_STALE_AFTER_MS: u64 = 7 * 24 * 60 * 60 * 1_000;

/// How many whole compiles on newer source must report a smaller largest
/// process than a platform's standing figure, across at least
/// [`MEMORY_EVIDENCE_STALE_AFTER_MS`] and with at least one of them built
/// from nothing, before the largest of what they reported replaces it
/// (cairn/9271).
///
/// The streak of [`PEAK_SUPERSEDED_AFTER`] runs built from nothing is slow,
/// or never completes, for a figure whose work rarely starts from nothing,
/// and a class suite's figure could never fall at all. A whole compile is one
/// that compiled through and, for a Rust compile, cleared the job census,
/// whatever the cell's warmth: a warm no-op or a one-crate rebuild fails the
/// census and never counts. Ten is twice the streak, because a warm reading
/// speaks less than a cold one; the one built from nothing keeps the new
/// figure from falling below a cold whole compile of the newer source. On
/// Linux the heaviest suite completes from nothing about twice a day, so a
/// week holds about fourteen, and on a busy fleet the largest whole compile
/// of a class over a week includes its heavy members. A quiet project never
/// gathers ten, and its figure stands.
const PEAK_AGED_AFTER_COMPILES: u32 = 10;

/// What the runner knows about the source a completion ran, for the
/// supersession rule.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CompletedSource {
    /// The committer time of the commit the work ran, in milliseconds, read
    /// from the runner's own store ([`source_committed_at`]). `None` where it
    /// could not be dated, and an undated completion lowers nothing.
    pub committed_at_unix_ms: Option<u64>,
    /// Whether the command began on the cell its warmth describes. A batch
    /// item after the first, or one running beside other items, began on
    /// whatever they built, though it carries the batch's warmth.
    pub began_on_the_cell: bool,
}

/// What one completion's largest process can say about the source it ran.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct PeakSource {
    tree_committed_at_unix_ms: Option<u64>,
    built_from_nothing: bool,
    /// It compiled its whole work, warm or not ([`compiled_the_work`]).
    compiled: bool,
    finished_at_unix_ms: u64,
    /// The kernel killed the work for memory.
    killed: bool,
}

impl PeakSource {
    fn of(
        metadata: &CellExecutionMeta,
        class: CellCommandClass,
        kind: CompletionKind,
        source: CompletedSource,
    ) -> Self {
        Self {
            tree_committed_at_unix_ms: source.committed_at_unix_ms,
            built_from_nothing: source.began_on_the_cell
                && built_from_nothing(metadata, class, kind),
            compiled: compiled_the_work(metadata, class, kind),
            finished_at_unix_ms: metadata.finished_at_unix_ms,
            killed: matches!(metadata.stop, Some(CommandStop::OomKilled { .. })),
        }
    }

    fn reading(self, bytes: u64, name: Option<String>) -> PeakReading {
        PeakReading {
            bytes,
            name,
            tree_committed_at_unix_ms: self.tree_committed_at_unix_ms,
            built_from_nothing: self.built_from_nothing,
            compiled: self.compiled,
            finished_at_unix_ms: self.finished_at_unix_ms,
            killed: self.killed,
        }
    }
}

/// Whether a completion compiled its whole work from nothing, so that its
/// largest process is the largest its source holds: the executor says no
/// retained cell had done this work class, the cell was not cloned from a
/// sibling's build products, and it compiled the work ([`compiled_the_work`]).
fn built_from_nothing(
    metadata: &CellExecutionMeta,
    class: CellCommandClass,
    kind: CompletionKind,
) -> bool {
    let unprepared = matches!(
        metadata.warmth,
        Some(ExecutionWarmth::Cold | ExecutionWarmth::RepositoryOnly)
    );
    let cloned = matches!(
        metadata
            .cell_origin
            .as_ref()
            .map(|origin| &origin.provenance),
        Some(CellProvenance::Seeded {
            seed: CellSeed::Clone { .. }
        })
    );
    unprepared && !cloned && compiled_the_work(metadata, class, kind)
}

/// Whether a completion compiled its whole work, whatever it began on: the
/// compile ran to its end (the run succeeded, or its tests started) and, for
/// a Rust compile, it ran enough build jobs to be the work rather than a
/// fragment of it, the bar a clean run clears to release kills. The census is
/// the item's own, so a later batch item that compiled counts too.
///
/// The job floor is a Rust compile's alone: cargo's incremental build can
/// rebuild a crate or two on an otherwise cold cell and so measure a
/// fragment. Other work (a formatter, a typecheck, a test runner, the
/// frontend bundle) may never run eight processes past the census floor at
/// all, and held to it could never lower a peak a since-fixed run once set.
fn compiled_the_work(
    metadata: &CellExecutionMeta,
    class: CellCommandClass,
    kind: CompletionKind,
) -> bool {
    let compiled_through = kind == CompletionKind::Succeeded || metadata.test_phase.is_some();
    let whole_work = !class.compiles_rust()
        || metadata
            .build_job_processes
            .is_some_and(|jobs| jobs.speaks_for_a_typical_job());
    compiled_through && whole_work
}

/// One completion's largest process, as the supersession rule reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PeakReading {
    bytes: u64,
    name: Option<String>,
    tree_committed_at_unix_ms: Option<u64>,
    built_from_nothing: bool,
    compiled: bool,
    finished_at_unix_ms: u64,
    killed: bool,
}

/// A platform's largest process and its streak toward being superseded, read
/// across the platform's rows.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct PlatformPeak {
    /// The largest measured peak or recorded victim of the platform's rows.
    standing: Option<u64>,
    /// The newest source the standing figure was measured on; `None` where
    /// nothing that raised it was dated.
    standing_tree_at: Option<u64>,
    /// Completions built from nothing on newer source that reported less.
    from_nothing: u32,
    /// Whole compiles on newer source that reported less, warm or not.
    compiled: u32,
    /// When the first completion on newer source that reported less
    /// finished: the start of the figure's age.
    since: Option<u64>,
    /// The largest process any completion on newer source reported since the
    /// streak began, built from nothing or not.
    lower: Option<(u64, Option<String>)>,
    lower_tree_at: Option<u64>,
}

/// What one reading does to its platform's figure.
#[derive(Debug, Clone, PartialEq, Eq)]
enum PeakStep {
    /// It is the platform's largest, or a kill: the streak starts over from
    /// its source.
    Raised,
    /// Smaller, on newer source: folded into the streak, counted toward
    /// the streak only when built from nothing, and toward age only when it
    /// compiled its whole work.
    Lower { counts: bool, compiled: bool },
    /// It completed the streak or the age: the platform's figure is now
    /// `bytes`, as of the newest source the streak saw.
    Superseded {
        bytes: u64,
        name: Option<String>,
        tree_at: u64,
        by: Supersession,
    },
    /// Smaller, on source no newer than the figure's, or undated: it says
    /// nothing about whether the code shrank.
    Unrelated,
}

/// Which rule superseded a platform's figure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Supersession {
    /// [`PEAK_SUPERSEDED_AFTER`] runs built from nothing.
    FromNothing,
    /// A week of [`PEAK_AGED_AFTER_COMPILES`] whole compiles.
    Aged,
}

impl PlatformPeak {
    /// Read one more of the platform's rows into the figure: the largest
    /// standing and lower figures, the newest sources, the summed counts, and
    /// the oldest start of the age.
    fn fold(&mut self, row: Self) {
        self.standing = self.standing.max(row.standing);
        self.standing_tree_at = self.standing_tree_at.max(row.standing_tree_at);
        self.from_nothing = self.from_nothing.saturating_add(row.from_nothing);
        self.compiled = self.compiled.saturating_add(row.compiled);
        self.since = match (self.since, row.since) {
            (Some(held), Some(since)) => Some(held.min(since)),
            (held, since) => held.or(since),
        };
        if let Some((bytes, name)) = row.lower {
            if self.lower.as_ref().is_none_or(|(held, _)| bytes > *held) {
                self.lower = Some((bytes, name));
            }
        }
        self.lower_tree_at = self.lower_tree_at.max(row.lower_tree_at);
    }

    /// A reading at least the standing figure raises it, as it always has.
    /// A smaller one speaks only for source newer than the figure's: an older
    /// tree may simply predate whatever grew. A run built from nothing on
    /// newer source counts; a warm one there can still raise the figure the
    /// streak would settle on, since it may have rebuilt the largest unit,
    /// but its silence about the units it did not rebuild proves nothing.
    /// A kill starts the streak over whatever its size: it is new evidence,
    /// and the clean runs before it cannot retire it.
    ///
    /// The figure also falls by age: once [`PEAK_AGED_AFTER_COMPILES`] whole
    /// compiles on newer source, at least one built from nothing, have
    /// reported less across [`MEMORY_EVIDENCE_STALE_AFTER_MS`], it falls to
    /// the largest of what they reported. Only age applies where `streak` is
    /// false, a class suite's figure.
    fn step(&self, reading: &PeakReading, streak: bool) -> PeakStep {
        if reading.killed
            || self
                .standing
                .is_none_or(|standing| reading.bytes >= standing)
        {
            return PeakStep::Raised;
        }
        let Some(tree_at) = reading.tree_committed_at_unix_ms else {
            return PeakStep::Unrelated;
        };
        if self
            .standing_tree_at
            .is_some_and(|standing| tree_at <= standing)
        {
            return PeakStep::Unrelated;
        }
        let from_nothing = self.from_nothing + u32::from(reading.built_from_nothing);
        let compiled = self.compiled + u32::from(reading.compiled);
        // The week runs from one whole compile to another: a reading that
        // compiled nothing can neither start it nor finish it.
        let finished = reading.finished_at_unix_ms;
        let since = match self.since {
            Some(since) if reading.compiled => Some(since.min(finished)),
            None if reading.compiled => Some(finished),
            held => held,
        };
        let by = if streak && reading.built_from_nothing && from_nothing >= PEAK_SUPERSEDED_AFTER {
            Supersession::FromNothing
        } else if reading.compiled
            && compiled >= PEAK_AGED_AFTER_COMPILES
            && from_nothing >= 1
            && since.is_some_and(|since| {
                finished.saturating_sub(since) >= MEMORY_EVIDENCE_STALE_AFTER_MS
            })
        {
            Supersession::Aged
        } else {
            return PeakStep::Lower {
                counts: reading.built_from_nothing,
                compiled: reading.compiled,
            };
        };
        let (bytes, name) = match &self.lower {
            Some((held, name)) if *held > reading.bytes => (*held, name.clone()),
            _ => (reading.bytes, reading.name.clone()),
        };
        PeakStep::Superseded {
            bytes,
            name,
            tree_at: self.lower_tree_at.map_or(tree_at, |at| at.max(tree_at)),
            by,
        }
    }
}

/// The rows one largest-process figure is kept in: a suite's, or a command
/// identity's.
#[derive(Clone, Copy)]
enum PeakRows<'a> {
    Suite(&'a str),
    Identity(&'a CommandResourceIdentity),
}

impl PeakRows<'_> {
    fn table(self) -> &'static str {
        match self {
            Self::Suite(_) => "suite_memory_evidence",
            Self::Identity(_) => "command_resource_profiles",
        }
    }

    /// A row's part of the platform's standing figure. A suite folds its
    /// victims into its measured peak; an identity keeps them in their own
    /// column, which its reader charges beside the peak.
    fn standing(self) -> &'static str {
        match self {
            Self::Suite(_) => "upper_process_peak_bytes",
            Self::Identity(_) => {
                "CASE WHEN oom_victim_rss_bytes > COALESCE(upper_process_peak_bytes, 0)
                      THEN oom_victim_rss_bytes ELSE upper_process_peak_bytes END"
            }
        }
    }

    /// The predicate naming the platform's rows, and its parameters.
    fn platform(self, context: &ProfileContext) -> (&'static str, Vec<cairn_db::turso::Value>) {
        use cairn_db::turso::Value;
        let platform = [
            Value::Text(context.os.clone()),
            Value::Text(context.arch.clone()),
        ];
        match self {
            Self::Suite(key) => (
                "suite_key=?1 AND os=?2 AND arch=?3",
                [Value::Text(key.to_string())]
                    .into_iter()
                    .chain(platform)
                    .collect(),
            ),
            Self::Identity(identity) => (
                "command_identity=?1 AND os=?2 AND arch=?3 AND identity_version=?4",
                [Value::Text(identity.key.clone())]
                    .into_iter()
                    .chain(platform)
                    .chain([Value::Integer(i64::from(identity.version))])
                    .collect(),
            ),
        }
    }

    /// The predicate naming this machine context's row, and its parameters.
    fn here(self, context: &ProfileContext) -> (String, Vec<cairn_db::turso::Value>) {
        use cairn_db::turso::Value;
        let (platform, mut values) = self.platform(context);
        let next = values.len() + 1;
        values.push(Value::Text(context.executor_class.clone()));
        let here = match self {
            Self::Suite(_) => format!("{platform} AND executor_class=?{next}"),
            Self::Identity(_) => {
                values.push(Value::Text(context.toolchain_fingerprint.clone()));
                format!(
                    "{platform} AND executor_class=?{next} AND toolchain_fingerprint=?{}",
                    next + 1
                )
            }
        };
        (here, values)
    }

    fn describe(self) -> String {
        match self {
            Self::Suite(key) => format!("suite {}", suite_display(key)),
            Self::Identity(identity) => format!("command {}", identity.key),
        }
    }

    /// Whether the built-from-nothing streak may supersede these rows'
    /// figure. A class suite's runs are whichever commands of the class ran,
    /// so it falls only by age.
    fn streak_applies(self) -> bool {
        match self {
            Self::Suite(key) => !is_class_suite(key),
            Self::Identity(_) => true,
        }
    }
}

/// Fold one completion's largest process into its platform's streak, in the
/// write that already recorded it on this machine context's row (so a raise
/// is already there), and supersede the platform's figure when the streak
/// or the age is complete: every row of the platform above the new figure is
/// lowered to it, an identity's recorded victims are retired, and every row's
/// streak and age start over.
async fn fold_process_peak(
    conn: &cairn_core_base::storage::TrackedConnection,
    rows: PeakRows<'_>,
    context: &ProfileContext,
    reading: &PeakReading,
) -> cairn_core_base::storage::DbResult<PeakStep> {
    use cairn_db::turso::Value;
    let table = rows.table();
    let standing = rows.standing();
    let (platform, platform_values) = rows.platform(context);
    let mut held = PlatformPeak::default();
    {
        let mut found = conn
            .query(
                format!(
                    "SELECT {standing}, peak_tree_committed_at_unix_ms,
                            lower_from_nothing, lower_process_peak_bytes,
                            lower_process_peak_name, lower_tree_committed_at_unix_ms,
                            lower_compiled, lower_since_unix_ms
                     FROM {table} WHERE {platform}"
                ),
                platform_values.clone(),
            )
            .await?;
        let unsigned = |value: Option<i64>| value.map(|value| value.max(0) as u64);
        let count = |value: i64| u32::try_from(value.max(0)).unwrap_or(u32::MAX);
        while let Some(row) = found.next().await? {
            held.fold(PlatformPeak {
                standing: unsigned(row.get::<Option<i64>>(0)?),
                standing_tree_at: unsigned(row.get::<Option<i64>>(1)?),
                from_nothing: count(row.get::<i64>(2)?),
                lower: unsigned(row.get::<Option<i64>>(3)?)
                    .map(|bytes| (bytes, row.get::<Option<String>>(4).ok().flatten())),
                lower_tree_at: unsigned(row.get::<Option<i64>>(5)?),
                compiled: count(row.get::<i64>(6)?),
                since: unsigned(row.get::<Option<i64>>(7)?),
            });
        }
    }
    let step = held.step(reading, rows.streak_applies());
    let (here, here_values) = rows.here(context);
    let at = |values: &Vec<Value>, offset: usize| values.len() + offset;
    let restart = format!(
        "UPDATE {table} SET lower_from_nothing = 0, lower_process_peak_bytes = NULL,
             lower_process_peak_name = NULL, lower_tree_committed_at_unix_ms = NULL,
             lower_compiled = 0, lower_since_unix_ms = NULL
         WHERE {platform} AND (lower_from_nothing > 0 OR lower_process_peak_bytes IS NOT NULL
             OR lower_compiled > 0 OR lower_since_unix_ms IS NOT NULL)"
    );
    let stand_on = |tree_at: u64| {
        let mut values = here_values.clone();
        let sql = format!(
            "UPDATE {table} SET peak_tree_committed_at_unix_ms =
                 MAX(COALESCE(peak_tree_committed_at_unix_ms, 0), ?{})
             WHERE {here}",
            at(&values, 1)
        );
        values.push(Value::Integer(tree_at as i64));
        (sql, values)
    };
    match &step {
        PeakStep::Raised => {
            conn.execute(restart.as_str(), platform_values.clone())
                .await?;
            if let Some(tree_at) = reading.tree_committed_at_unix_ms {
                let (sql, values) = stand_on(tree_at);
                conn.execute(sql.as_str(), values).await?;
            }
        }
        PeakStep::Lower { counts, compiled } => {
            let mut values = here_values.clone();
            let (counted, bytes, name, tree, whole, finished) = (
                at(&values, 1),
                at(&values, 2),
                at(&values, 3),
                at(&values, 4),
                at(&values, 5),
                at(&values, 6),
            );
            let sql = format!(
                "UPDATE {table} SET
                     lower_from_nothing = lower_from_nothing + ?{counted},
                     lower_process_peak_name = CASE
                         WHEN lower_process_peak_bytes IS NULL OR ?{bytes} > lower_process_peak_bytes
                         THEN ?{name} ELSE lower_process_peak_name END,
                     lower_process_peak_bytes = MAX(COALESCE(lower_process_peak_bytes, 0), ?{bytes}),
                     lower_tree_committed_at_unix_ms =
                         MAX(COALESCE(lower_tree_committed_at_unix_ms, 0), ?{tree}),
                     lower_compiled = lower_compiled + ?{whole},
                     lower_since_unix_ms = CASE WHEN ?{whole} = 1
                         THEN MIN(COALESCE(lower_since_unix_ms, ?{finished}), ?{finished})
                         ELSE lower_since_unix_ms END
                 WHERE {here}"
            );
            values.extend([
                Value::Integer(i64::from(*counts)),
                Value::Integer(reading.bytes as i64),
                reading.name.clone().map_or(Value::Null, Value::Text),
                Value::Integer(reading.tree_committed_at_unix_ms.unwrap_or(0) as i64),
                Value::Integer(i64::from(*compiled)),
                Value::Integer(reading.finished_at_unix_ms as i64),
            ]);
            conn.execute(sql.as_str(), values).await?;
        }
        PeakStep::Superseded {
            bytes,
            name,
            tree_at,
            by,
        } => {
            let mut values = platform_values.clone();
            let (to, named) = (at(&values, 1), at(&values, 2));
            // A smaller figure keeps the standing one's name when its own
            // runs named none: an unnamed peak reads as a tree's total, and
            // a supersession must not turn a refusal into a mere price.
            let sql = format!(
                "UPDATE {table} SET upper_process_peak_bytes = ?{to},
                     process_peak_name = COALESCE(?{named}, process_peak_name)
                 WHERE {platform} AND upper_process_peak_bytes > ?{to}"
            );
            values.extend([
                Value::Integer(*bytes as i64),
                name.clone().map_or(Value::Null, Value::Text),
            ]);
            conn.execute(sql.as_str(), values).await?;
            // Every kill on the platform predates the streak and the age,
            // since a kill starts both over, so their runs speak for all of
            // them.
            if let PeakRows::Identity(_) = rows {
                conn.execute(
                    format!(
                        "UPDATE {table} SET oom_victim_rss_bytes = NULL,
                             oom_killed_at_unix_ms = NULL, oom_event_json = NULL
                         WHERE {platform} AND oom_victim_rss_bytes IS NOT NULL"
                    )
                    .as_str(),
                    platform_values.clone(),
                )
                .await?;
            }
            conn.execute(restart.as_str(), platform_values.clone())
                .await?;
            let (sql, values) = stand_on(*tree_at);
            conn.execute(sql.as_str(), values).await?;
            tracing::info!(
                scope = %rows.describe(),
                platform = %format!("{} {}", context.os, context.arch),
                from_bytes = held.standing.unwrap_or(0),
                to_bytes = *bytes,
                by = ?by,
                "largest process superseded"
            );
        }
        PeakStep::Unrelated => {}
    }
    Ok(step)
}

/// The committer time of `commit` in the runner's store for the project, in
/// milliseconds. A commit's time never changes, so each is read from the
/// store once; one the store cannot resolve is not remembered, since it may
/// arrive there later.
pub async fn source_committed_at(store: Option<&std::path::Path>, commit: &str) -> Option<u64> {
    use std::collections::HashMap;
    use std::sync::{LazyLock, Mutex};
    static DATED: LazyLock<Mutex<HashMap<String, u64>>> = LazyLock::new(Default::default);
    const MOST_REMEMBERED: usize = 4_096;
    let store = store?;
    let commit = commit.trim();
    if commit.is_empty() {
        return None;
    }
    let remembered = DATED
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(commit)
        .copied();
    if remembered.is_some() {
        return remembered;
    }
    let stamp = cairn_vcs::commit_stamp(store, commit, None).await.ok()?;
    let at = u64::try_from(stamp.committed_at)
        .ok()?
        .saturating_mul(1_000);
    let mut dated = DATED
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if dated.len() >= MOST_REMEMBERED {
        dated.clear();
    }
    dated.insert(commit.to_string(), at);
    Some(at)
}

/// The conservative safety prior for a work class that has never been measured
/// on this machine.
///
/// This is a floor chosen so that a cold start does not overcommit a host, and
/// it is marked [`ResourceReservationSource::Unmeasured`] precisely so nothing
/// downstream mistakes it for evidence. It replaces an anonymous 512 MiB that
/// was applied to a `cargo test` suite and a `tsc --noEmit` alike: one of those
/// numbers was a fiction and the other was merely wrong, and neither said which.
///
/// The classes are the ones the fleet already distinguishes
/// ([`CellCommandClass`]), so a prior is attached to a name the rest of the
/// system already uses rather than to a new taxonomy. Every value here is a
/// starting point that the learned profile displaces after
/// [`MIN_CONFIDENT_SAMPLES`] observations.
pub fn cold_start_prior(
    class: CellCommandClass,
    capabilities: &ExecutorCapabilities,
) -> ResourceReservation {
    const MIB: u64 = 1024 * 1024;
    const GIB: u64 = 1024 * MIB;
    // A Rust compilation front is the memory-hungriest thing this fleet runs and
    // writes a target directory measured in gigabytes; a type-check holds a
    // program in memory but writes almost nothing; a browser-less unit suite is
    // modest on both. `Other` keeps the historical floor, because an unclassified
    // command is exactly the case nothing is known about.
    let (memory, disk) = match class {
        // A release build is a Rust compile of the whole app, so it starts
        // from the same figures until its own profile has been learned.
        CellCommandClass::CargoTest
        | CellCommandClass::CargoClippy
        | CellCommandClass::CargoCheck
        | CellCommandClass::ReleaseBuild => (2 * GIB, 4 * GIB),
        CellCommandClass::Build => (1536 * MIB, 2 * GIB),
        CellCommandClass::Typecheck => (1536 * MIB, 512 * MIB),
        CellCommandClass::Vitest => (GIB, GIB),
        CellCommandClass::Other => (512 * MIB, GIB),
    };
    // A prior is not a measurement of this work, so it claims no more of a
    // machine than its single-request share. A small machine does not make
    // the operating system and executor disappear.
    let memory = capabilities
        .memory_budget_bytes
        .map_or(memory, |budget| memory.min(memory_reservation_cap(budget)));
    let disk = capabilities
        .disk_budget_bytes
        .map_or(disk, |budget| disk.min(budget));
    ResourceReservation {
        stated: None,
        memory_bytes: memory,
        disk_growth_bytes: disk,
        // One unit is the cold-start prior for every class. Deriving more from a
        // CPU percentage would turn an observation about how hard a machine was
        // pushed into a claim about how many lanes this work needs, which is a
        // different question with no evidence behind it yet.
        concurrency_units: 1,
        source: ResourceReservationSource::Unmeasured,
        measured_peak_bytes: None,
        test_phase: None,
        admission: Default::default(),
    }
}

/// What the rest of the fleet has measured one command doing, one high-water
/// mark per machine context that has seen it enough times to speak.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FleetEvidence {
    /// Upper peak resident bytes, one entry per contributing context.
    peaks: Vec<u64>,
    /// Upper disk growth, one entry per contributing context.
    disks: Vec<u64>,
}

/// The prior for a command this machine has never measured, taken from the
/// machines that have.
///
/// The cold-start case is the permissive one, and on a large machine it is
/// permissive to the point of being no brake at all: a class prior cannot tell a
/// workspace build from a type-check, so eight unprofiled cargo builds offered
/// to a fresh 121 GiB machine each reserved two gigabytes, fit trivially, and
/// took the machine down (CAIRN-4365). The fleet already knew what those
/// commands cost — the same identities carried hundreds of samples between 11
/// and 15 gigabytes on three other machines — and nothing consulted them.
///
/// Memory and disk demand travel between machines; speed does not. A compiler
/// holds roughly the same working set wherever it runs, which is why this
/// borrows a reservation and [`resolve_duration`] deliberately borrows nothing:
/// how fast a machine is is exactly the thing another machine cannot tell you.
///
/// The statistic is the median of the per-context high-water marks, not their
/// maximum. Each contributing number is already an upper, so their median is the
/// typical worst case rather than a typical case — and it gives one poisoned
/// context a single vote, the same reason [`resolve_duration`] predicts from a
/// median. A maximum would let one observation taken on a saturated machine
/// (64 GiB for a command whose fleet-wide floor is 2.4) become every other
/// machine's opening reservation.
fn fleet_prior(
    evidence: &FleetEvidence,
    class_prior: &ResourceReservation,
    memory_budget_bytes: Option<u64>,
) -> Option<ResourceReservation> {
    let memory = fleet_memory_demand(evidence, memory_budget_bytes)?;
    // Another machine's tree, measured at its own width, is a prior here and
    // not this machine's measurement, so it stays under the single-request
    // share that every prior does. A measurement taken here is charged whole.
    let memory =
        memory_budget_bytes.map_or(memory, |budget| memory.min(memory_reservation_cap(budget)));
    // A prior is a floor. Borrowed evidence may raise the class prior and never
    // lower it, so a fleet that happens to have run this command on idle
    // machines cannot talk a host into admitting more than a cold start allows.
    let memory_bytes = memory.max(class_prior.memory_bytes);
    if memory_bytes <= class_prior.memory_bytes {
        return None;
    }
    // Same floor rule as memory above: borrowed disk evidence may raise the
    // class prior and never lower it, and no evidence at all leaves it standing.
    let disk_growth_bytes = if evidence.disks.is_empty() {
        class_prior.disk_growth_bytes
    } else {
        with_headroom(upper_median(&evidence.disks)).max(class_prior.disk_growth_bytes)
    };
    Some(ResourceReservation {
        stated: None,
        memory_bytes,
        disk_growth_bytes,
        concurrency_units: class_prior.concurrency_units,
        // Borrowed, therefore still unmeasured HERE. This is what keeps the
        // executor's cold-work brake applying to it and keeps every downstream
        // reader from mistaking another machine's history for this one's.
        source: ResourceReservationSource::Unmeasured,
        measured_peak_bytes: None,
        test_phase: None,
        admission: Default::default(),
    })
}

/// What the rest of the fleet measured this command needing, with headroom and
/// before this machine's cap, or `None` when nothing was measured or the
/// borrowed peak is quarantined here.
fn fleet_memory_demand(evidence: &FleetEvidence, memory_budget_bytes: Option<u64>) -> Option<u64> {
    if evidence.peaks.is_empty() {
        return None;
    }
    let borrowed_peak = upper_median(&evidence.peaks);
    // The quarantine that guards a machine's own observations guards a borrowed
    // one for the same reason and with more force: a peak that would consume
    // this machine describes some other machine's saturation, or a machine this
    // command has no business running on. Either way it is not this machine's
    // prior, and letting it through would refuse the work here forever.
    if memory_peak_quarantined(borrowed_peak, memory_budget_bytes) {
        return None;
    }
    Some(with_headroom(borrowed_peak))
}

/// The conservative duration a work class is assumed to take on a machine that
/// has never run it.
///
/// A class prior, never a machine-speed constant. Every machine gets the same
/// number for the same class, which is precisely what makes it useless for
/// deciding between two unmeasured machines — and that is the point. Absent
/// evidence, placement must not manufacture a reason to prefer one host over
/// another; the queue forecast and the deterministic tiebreaks decide instead,
/// and the record says the run leg was [`DurationEvidence::Unmeasured`].
///
/// The values are ordered by what these classes actually are: a Rust
/// compilation front is minutes, a bundler or a type-check is under a minute, an
/// unclassified command is assumed short because nothing is known about it and
/// over-predicting would keep work off machines that have never been tried.
pub fn duration_prior(class: CellCommandClass) -> u64 {
    const SECOND: u64 = 1_000;
    match class {
        CellCommandClass::CargoTest
        | CellCommandClass::CargoClippy
        | CellCommandClass::CargoCheck
        | CellCommandClass::ReleaseBuild => 300 * SECOND,
        CellCommandClass::Build => 60 * SECOND,
        CellCommandClass::Typecheck | CellCommandClass::Vitest => 30 * SECOND,
        CellCommandClass::Other => 10 * SECOND,
    }
}

/// The labeled class prior, dressed as the estimate every caller reads.
pub fn unmeasured_duration(
    class: CellCommandClass,
    context: &ProfileContext,
    identity: Option<&CommandResourceIdentity>,
    warmth: ExecutionWarmth,
    fallback: DurationFallback,
) -> DurationEstimate {
    DurationEstimate {
        predicted_ms: duration_prior(class),
        source: DurationEvidence::Unmeasured,
        sample_count: 0,
        profile_key: identity.map(|identity| identity.key.clone()),
        profile_context: context.describe(),
        warmth,
        updated_at_unix_ms: None,
        fallback: Some(fallback),
    }
}

/// How long this command is predicted to run on this machine at this warmth.
///
/// Predicts from the median of a bounded recent window rather than from a
/// high-water mark, because ranking and reserving want opposite things from the
/// same observations. A reservation must cover the worst case it has seen or it
/// stops being a safety margin; a prediction must describe the typical case or
/// one bad afternoon — a machine that swapped, a network mount that stalled —
/// becomes that machine's permanent answer and quietly removes it from the
/// fleet. The median gives the outlier one vote out of the window's size, and
/// the window's bound is what eventually retires it altogether.
pub async fn resolve_duration(
    db: Arc<LocalDb>,
    identity: Option<&CommandResourceIdentity>,
    context: &ProfileContext,
    warmth: ExecutionWarmth,
    class: CellCommandClass,
    now_unix_ms: u64,
) -> DurationEstimate {
    let Some(identity) = identity else {
        return unmeasured_duration(
            class,
            context,
            None,
            warmth,
            DurationFallback::NoCommandIdentity,
        );
    };
    let prior = |fallback| unmeasured_duration(class, context, Some(identity), warmth, fallback);
    let profile = match load_duration_profile(db, identity, context, warmth).await {
        Ok(Some(profile)) => profile,
        Ok(None) => return prior(DurationFallback::NoProfileRecorded),
        Err(_) => return prior(DurationFallback::ProfileLookupFailed),
    };
    if profile.recent_ms.len() < MIN_CONFIDENT_DURATION_SAMPLES as usize {
        return prior(DurationFallback::BelowConfidenceFloor);
    }
    // Silence is not evidence of continuity. A profile whose newest observation
    // predates the age limit describes a machine that may have been reinstalled,
    // re-toolchained, or filled up since, so it stops speaking and says why.
    if now_unix_ms.saturating_sub(profile.updated_at_unix_ms) > DURATION_PROFILE_STALE_AFTER_MS {
        return prior(DurationFallback::ProfileTooOld);
    }
    DurationEstimate {
        predicted_ms: upper_median(&profile.recent_ms),
        source: DurationEvidence::Learned,
        sample_count: profile.sample_count,
        profile_key: Some(identity.key.clone()),
        profile_context: context.describe(),
        warmth,
        updated_at_unix_ms: Some(profile.updated_at_unix_ms),
        fallback: None,
    }
}

/// What this machine had learned to expect of one run of `identity` as the run
/// began: its learned speed alone here, times the learned slowdown for the
/// co-resident work it started beside, plus the stall it started under. These
/// are the terms placement predicts with, recomputed from the run's own
/// starting readings, so the run's result can say how far past its prediction
/// it went. `None` unless the speed is learned: a class prior is a starting
/// point, not an expectation a run can fall short of.
///
/// The caller reads it before the run is folded in, so a run is never measured
/// against a profile it has already moved.
pub async fn learned_expectation(
    db: Arc<LocalDb>,
    identity: &CommandResourceIdentity,
    context: &ProfileContext,
    metadata: &CellExecutionMeta,
) -> Option<u64> {
    let warmth = metadata.warmth?;
    let started = metadata.started_at_unix_ms;
    let alone = resolve_duration(
        db.clone(),
        Some(identity),
        context,
        warmth,
        CellCommandClass::Other,
        started,
    )
    .await;
    if !alone.is_learned() || alone.predicted_ms == 0 {
        return None;
    }
    let load = metadata.load_context.clone().unwrap_or_default();
    let contention = resolve_contention(db, context, &load, started).await;
    let crowded = u64::try_from(
        u128::from(alone.predicted_ms) * u128::from(contention.multiplier_millis) / 1_000,
    )
    .unwrap_or(u64::MAX);
    let stall = match StartingStall::of(&load) {
        StartingStall::Measured(full_millis) => stall_penalty_ms(crowded, full_millis),
        StartingStall::Unmeasured | StartingStall::Stale => 0,
    };
    Some(crowded.saturating_add(stall))
}

/// The upper median of a non-empty window. Integer throughout: a prediction in
/// whole milliseconds is already finer than anything downstream compares on.
fn upper_median(samples: &[u64]) -> u64 {
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    sorted[sorted.len() / 2]
}

/// The rationale for a reservation the caller stated itself.
pub fn declared_rationale(
    context: &ProfileContext,
    prior: ResourceReservation,
) -> ReservationRationale {
    ReservationRationale {
        stated_admission: None,
        declared_concurrency_units: Some(prior.concurrency_units),
        profile_key: None,
        profile_context: context.describe(),
        sample_count: 0,
        upper_peak_rss_bytes: None,
        upper_disk_growth_bytes: None,
        upper_duration_ms: None,
        prior,
        headroom_percent: HEADROOM_PERCENT,
        fallback: Some(ReservationFallback::CallerDeclared),
        memory_kill: None,
        slot_price: None,
        class_prior: None,
        unreadable_memory: Vec::new(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ResourceProfile {
    sample_count: u64,
    upper_peak_rss_bytes: Option<u64>,
    upper_disk_delta_bytes: Option<u64>,
    upper_duration_ms: Option<u64>,
    /// The out-of-memory kills this context has recorded, kept apart from the
    /// peak because the saturation quarantine must never read them.
    memory_kill: Option<MemoryKill>,
}

/// The retained window a duration prediction is computed from, plus how much
/// history stands behind it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DurationProfile {
    sample_count: u64,
    updated_at_unix_ms: u64,
    /// Oldest first, bounded by [`DURATION_SAMPLE_WINDOW`].
    recent_ms: Vec<u64>,
}

/// What a duration lookup needs beyond the profile key: which class stands in
/// when nothing is learned, what state the machine is in, and the instant
/// staleness is judged against.
#[derive(Clone, Copy)]
pub struct DurationContext {
    pub class: CellCommandClass,
    pub warmth: ExecutionWarmth,
    pub now_unix_ms: u64,
}

/// How one resolution came to its number, in the shape every caller reads.
fn profile_rationale(
    identity: Option<&CommandResourceIdentity>,
    context: &ProfileContext,
    prior: &ResourceReservation,
    profile: Option<&ResourceProfile>,
    fallback: Option<ReservationFallback>,
) -> ReservationRationale {
    ReservationRationale {
        stated_admission: None,
        // A learned profile speaks for memory, disk, and duration only. Any
        // declared concurrency is re-applied over this by the caller, which
        // is also what records it here.
        declared_concurrency_units: None,
        profile_key: identity.map(|identity| identity.key.clone()),
        profile_context: context.describe(),
        sample_count: profile.map_or(0, |profile| profile.sample_count),
        upper_peak_rss_bytes: profile.and_then(|profile| profile.upper_peak_rss_bytes),
        upper_disk_growth_bytes: profile.and_then(|profile| profile.upper_disk_delta_bytes),
        upper_duration_ms: profile.and_then(|profile| profile.upper_duration_ms),
        prior: prior.clone(),
        headroom_percent: HEADROOM_PERCENT,
        fallback,
        memory_kill: profile.and_then(|profile| profile.memory_kill),
        slot_price: None,
        class_prior: None,
        unreadable_memory: Vec::new(),
    }
}

pub async fn resolve_reservation(
    db: Arc<LocalDb>,
    identity: Option<&CommandResourceIdentity>,
    context: &ProfileContext,
    prior: ResourceReservation,
    memory_budget_bytes: Option<u64>,
    duration_context: DurationContext,
) -> ResolvedResourceProfile {
    let duration = resolve_duration(
        db.clone(),
        identity,
        context,
        duration_context.warmth,
        duration_context.class,
        duration_context.now_unix_ms,
    )
    .await;
    let Some(identity) = identity else {
        return ResolvedResourceProfile {
            reservation: prior.clone(),
            learned_estimate: None,
            rationale: profile_rationale(
                None,
                context,
                &prior,
                None,
                Some(ReservationFallback::NoCommandIdentity),
            ),
            duration,
            memory_fit: MemoryFit::Unknown,
            memory_fit_demand_bytes: None,
            memory_fit_floor_bytes: None,
            process_evidence: ProcessEvidence::default(),
        };
    };
    // A store that could not be read and a work class that has never run are
    // both "no learned number", and they call for different responses: one is a
    // cold start, the other is a fault worth seeing on the decision record.
    let local = load_profile(db.clone(), identity, context).await;
    // The fleet is consulted only where this machine cannot speak for its own
    // memory, which is the only place a borrowed number could change an
    // answer: it is cold, thinly evidenced, or its peak was quarantined as
    // saturation. The last is the machine too small for the command: its tree
    // grew until it filled the machine, so the quarantine rightly discards the
    // peak as demand, and without the fleet's measurement the work fell back to
    // its class prior and an unknown fit, which is how a whole-suite pass
    // measured at 20+ GiB elsewhere kept landing on a 12 GiB host. A machine
    // that has measured this command past the confidence floor, under its own
    // budget, speaks for itself and pays for no extra query.
    let cold_here = !matches!(
        &local,
        Ok(Some(profile)) if profile.sample_count >= MIN_CONFIDENT_SAMPLES
            && !profile
                .upper_peak_rss_bytes
                .is_some_and(|peak| memory_peak_quarantined(peak, memory_budget_bytes))
    );
    let mut unreadable_memory = Vec::new();
    let fleet_evidence = match cold_here {
        false => None,
        true => memory_lookup(
            load_fleet_evidence(db, identity, context).await.map(Some),
            "fleet_prior",
            &mut unreadable_memory,
        ),
    };
    let borrowed = fleet_evidence
        .as_ref()
        .and_then(|evidence| fleet_prior(evidence, &prior, memory_budget_bytes));
    // A borrowed process-tree peak prices the work here and never decides its
    // fit. A tree's total grows with the build width the machine that measured
    // it granted, so a peak taken on a 32-core machine lands at about 70% of
    // any large machine's size and refused both Sparks a lane that peaked at
    // 15 GiB (cairn/6089). Whether this machine can hold the work at all is
    // the largest single process's question, which placement asks of
    // `process_evidence`; the tree's fit here speaks only for a peak this
    // machine measured itself, at the width it grants.
    let fit_for = |demand: Option<u64>| MemoryFit::of(demand, memory_budget_bytes);
    // The prior is settled before anything explains itself, so every rationale
    // below reports the number this resolution actually stood on.
    let prior = borrowed.clone().unwrap_or(prior);
    let rationale = |fallback: Option<ReservationFallback>, profile: Option<&ResourceProfile>| {
        let mut rationale = profile_rationale(Some(identity), context, &prior, profile, fallback);
        rationale.unreadable_memory = unreadable_memory.clone();
        rationale
    };
    // A borrowed prior explains the number whenever it is the number. Saying
    // only "no profile recorded" here would describe the absence and hide the
    // evidence that filled it.
    let cold_fallback = |otherwise| match borrowed.is_some() {
        true => ReservationFallback::FleetPrior,
        false => otherwise,
    };
    let profile = match local {
        Ok(Some(profile)) => profile,
        Ok(None) => {
            return ResolvedResourceProfile {
                reservation: prior.clone(),
                learned_estimate: None,
                rationale: rationale(
                    Some(cold_fallback(ReservationFallback::NoProfileRecorded)),
                    None,
                ),
                duration,
                memory_fit: MemoryFit::Unknown,
                memory_fit_demand_bytes: None,
                memory_fit_floor_bytes: None,
                process_evidence: ProcessEvidence::default(),
            };
        }
        Err(_) => {
            return ResolvedResourceProfile {
                reservation: prior.clone(),
                learned_estimate: None,
                rationale: rationale(Some(ReservationFallback::ProfileLookupFailed), None),
                duration,
                memory_fit: MemoryFit::Unknown,
                memory_fit_demand_bytes: None,
                memory_fit_floor_bytes: None,
                process_evidence: ProcessEvidence::default(),
            };
        }
    };
    let below_floor = profile.sample_count < MIN_CONFIDENT_SAMPLES;
    let memory_quarantined = profile
        .upper_peak_rss_bytes
        .is_some_and(|peak| memory_peak_quarantined(peak, memory_budget_bytes));
    let mut reservation = reservation_for_profile(
        &profile,
        prior.clone(),
        memory_budget_bytes,
        memory_quarantined,
    );
    // This machine's own tree peak, never a borrowed one and never one the
    // saturation quarantine discarded: what admission charges a running
    // command until its tree has grown into it.
    reservation.measured_peak_bytes =
        measured_memory_demand(&profile, memory_quarantined, memory_budget_bytes);
    let resolved = ResolvedResourceProfile {
        reservation: reservation.clone(),
        learned_estimate: Some(cairn_common::executor_protocol::LearnedResourceEstimate {
            sample_count: profile.sample_count,
            upper_duration_ms: profile.upper_duration_ms,
            upper_peak_rss_bytes: profile.upper_peak_rss_bytes,
            upper_disk_growth_bytes: profile.upper_disk_delta_bytes,
        }),
        rationale: rationale(
            if memory_quarantined {
                Some(ReservationFallback::MemoryObservationQuarantined)
            } else if below_floor {
                // Thin local evidence and a borrowed prior both reach this
                // branch, and which one set the number is the useful fact.
                Some(match reservation.source {
                    ResourceReservationSource::Learned => ReservationFallback::BelowConfidenceFloor,
                    _ => cold_fallback(ReservationFallback::BelowConfidenceFloor),
                })
            } else {
                None
            },
            Some(&profile),
        ),
        duration,
        // This machine's own measurement only. A quarantined own peak measured
        // this machine's saturation, so it says nothing about fit and leaves
        // it unknown.
        memory_fit_demand_bytes: measured_memory_demand(
            &profile,
            memory_quarantined,
            memory_budget_bytes,
        ),
        memory_fit_floor_bytes: None,
        memory_fit: fit_for(measured_memory_demand(
            &profile,
            memory_quarantined,
            memory_budget_bytes,
        )),
        process_evidence: ProcessEvidence::default(),
    };
    floored_by_kill(resolved, profile.memory_kill, memory_budget_bytes)
}

/// What a kill proved this command needs on this machine: the larger of the
/// historical victim maximum and the latest event's own victim. A kernel
/// victim is a process lower bound; the bound it was killed under is not a
/// process size, so neither a unit's `memory.max` nor the machine's total
/// enters the floor.
fn kill_floor(kill: &MemoryKill) -> u64 {
    kill.victim_resident_bytes.max(
        kill.event
            .and_then(|event| event.victim_resident_bytes)
            .unwrap_or(0),
    )
}

/// Raise a resolution to what an out-of-memory kill on this machine proved.
///
/// The commands that get killed are exactly the ones whose process-tree peak
/// nears the machine's budget, so the saturation quarantine discards that peak
/// and, without this, the work is charged its class prior: a 2 GiB claim for a
/// compile that has already died at 3.4 GiB fits a machine with 2.5 GiB free.
/// A victim's own resident size is one process's number, which nothing beside
/// it can inflate, so the floor is applied after the quarantine and never
/// through it.
///
/// A floor lowers nothing and never claims a fit: it is a lower bound, so one
/// under the cap leaves `memory_fit` as the rest of the evidence set it, and
/// one over the cap is a ceiling that names the kill. The reservation it sets
/// stays `Unmeasured`, because the killed run never reached its peak; that is
/// also what makes the executor hold the claim against its available memory
/// while the work is resident, which is the brake a second compile beside it
/// needs.
fn floored_by_kill(
    mut resolved: ResolvedResourceProfile,
    kill: Option<MemoryKill>,
    memory_budget_bytes: Option<u64>,
) -> ResolvedResourceProfile {
    let Some(kill) = kill else {
        return resolved;
    };
    // One process's own number, charged whole: a floor held under the
    // single-request share is a claim the killed compile already proved short.
    let floor = kill_floor(&kill);
    resolved.memory_fit_floor_bytes = Some(floor);
    if floor > resolved.reservation.memory_bytes {
        resolved.reservation.memory_bytes = floor;
        resolved.reservation.source = ResourceReservationSource::Unmeasured;
    }
    if let MemoryFit::Exceeds(ceiling) = MemoryFit::of(Some(floor), memory_budget_bytes) {
        let measured_past_it = matches!(
            resolved.memory_fit,
            MemoryFit::Exceeds(held) if held.estimate_bytes > floor
        );
        if !measured_past_it {
            resolved.memory_fit = MemoryFit::Exceeds(MemoryCeiling {
                killed_here: Some(kill),
                ..ceiling
            });
        }
    }
    resolved
}

/// What one completed execution may teach the learners.
///
/// A profile is keyed by the configured lane, not by what the lane did on a
/// given run, so the run's outcome is the only thing that can say whether its
/// measurements describe that work class. Deciding it once, here, is what keeps
/// every learner taking the same view of the same run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompletionKind {
    /// Exited 0 and did the work its identity names: teaches everything.
    Succeeded,
    /// Non-zero exit, kill, or timeout. Its peak memory and disk growth were
    /// real demand, but its duration measures how fast this machine fails.
    Failed,
    /// Exited 0 having declared an empty selection: says nothing about the
    /// work class, including its memory.
    SelectedNothing,
}

impl CompletionKind {
    /// Classify a completion from whether it succeeded and what it printed.
    ///
    /// Failure wins over an empty selection: a nextest run that exits 4 because
    /// its filterset matched nothing still compiled what it selected, and that
    /// memory demand is worth keeping. The empty-selection signal is the
    /// runner's structured result and nothing else, so a run that merely prints
    /// "nothing to run" without declaring it still counts as work.
    pub fn classify(succeeded: bool, output: &str) -> Self {
        if !succeeded {
            Self::Failed
        } else if crate::check_declaration::declared_empty_selection(output) {
            Self::SelectedNothing
        } else {
            Self::Succeeded
        }
    }
}

/// Fold one real completion into what this machine has learned.
///
/// The only writer, and it guards against two kinds of contamination. A reused
/// check-result observation must never reach it, because its duration belongs to
/// the execution that originally produced it, on whatever machine that was;
/// recording it would teach the fleet that a cache hit is how fast that machine
/// runs the suite. And a run that failed or selected nothing must not teach the
/// predictor, because a lane that answered in 250 ms by testing nothing, or died
/// four seconds in, is not a sample of how long the lane takes. Mixing either in
/// gives a window two modes, and its median then lands in whichever mode happens
/// to hold the majority. The warmth rule below is the same principle applied to
/// the machine's state rather than to the run's outcome.
pub async fn observe_completed(
    db: Arc<LocalDb>,
    identity: Option<&CommandResourceIdentity>,
    class: CellCommandClass,
    context: &ProfileContext,
    metadata: &CellExecutionMeta,
    kind: CompletionKind,
    source: CompletedSource,
) {
    let Some(identity) = identity else { return };
    // A no-op is the most frequent lane on every machine. Recorded, each one
    // would also decay the memory high-water mark toward the footprint of a
    // script that only decided to do nothing.
    if kind == CompletionKind::SelectedNothing {
        return;
    }
    if class == CellCommandClass::CargoTest
        && identity.suite.is_none()
        && kind == CompletionKind::Succeeded
    {
        if let Some(phase) = metadata.test_phase {
            let _ = record_suite_evidence(
                db.clone(),
                &test_phase_key(identity),
                context,
                metadata.finished_at_unix_ms,
                None,
                KillsSeen::Neither,
                None,
                Some(phase),
                None,
                PeakSource::of(metadata, class, kind, source),
            )
            .await;
        }
    }
    let Some(quality) = metadata.measurement_quality.as_ref() else {
        return;
    };
    let duration = (kind == CompletionKind::Succeeded
        && quality.duration != MeasurementQuality::Unavailable)
        .then_some(metadata.duration_ms)
        .flatten();
    let memory = (quality.memory != MeasurementQuality::Unavailable)
        .then_some(metadata.peak_rss_bytes)
        .flatten();
    let disk = (quality.disk != MeasurementQuality::Unavailable)
        .then_some(metadata.disk_delta_bytes)
        .flatten();
    if duration.is_none() && memory.is_none() && disk.is_none() {
        return;
    }
    // A duration only becomes evidence about speed once the executor says what
    // state the machine was in when it ran. An execution that makes no warmth
    // claim is still charged against the reservation profile — memory demand does
    // not depend on knowing why — but it teaches the predictor nothing, because
    // filing it under a guessed warmth is how warm and cold runs contaminate each
    // other.
    //
    // Speed is learned with the host's stall divided out, by the reading the
    // run began under: a baseline and a contention curve describe the machine
    // and its co-resident work, and the stall is priced separately from the
    // reading current when work is placed. Learned raw, a stalled run would be
    // charged twice, once inside the curve and again by the price.
    //
    // A compile that set its own build jobs ran at a width nothing priced (a
    // literal narrower than its slot, or alone), so its duration says nothing
    // about the command at the width it is placed at, alone or beside work.
    // The marker is the whole batch's, so it bars only the items it can
    // describe: compiles, and unclassified work not known to compile nothing.
    // A test runner or typecheck beside the cargo item learns as usual.
    let sets_own_jobs = (class.is_compile_class() || class == CellCommandClass::Other)
        && metadata
            .allocation
            .as_ref()
            .and_then(|allocation| allocation.build_jobs)
            .is_some_and(|jobs| jobs.command_sets_jobs.is_some());
    if let (false, Some(duration), Some(warmth), Some(load)) = (
        sets_own_jobs,
        duration,
        metadata.warmth,
        metadata.load_context.as_ref(),
    ) {
        if let Some(duration) = StartingStall::of(load).destall(duration) {
            learn_speed(
                db.clone(),
                identity,
                context,
                warmth,
                metadata,
                load,
                duration,
            )
            .await;
        }
    }
    let _ = update_profile_with(
        db,
        identity,
        context,
        metadata.finished_at_unix_ms,
        memory,
        disk,
        // The reservation's duration high-water mark stays the run as it
        // came: it covers the worst case seen, stall included.
        duration,
        // A success here is the machine holding the command, which is the
        // one thing that disproves "it cannot run here at all".
        kind == CompletionKind::Succeeded,
        PEAK_DECAY_DIVISOR,
        // The largest single process rises and never decays: a warm run
        // says nothing about the cold compile, and nothing beside a process
        // inflates its working set. It falls only when runs built from
        // nothing, or a week of whole compiles, on newer source show the
        // code shrank.
        metadata.peak_process.as_ref(),
        PeakSource::of(metadata, class, kind, source),
    )
    .await;
}

/// Fold one de-stalled duration into the machine's baseline, when it ran
/// alone, or into its contention curve, when it ran beside work and the
/// baseline is already known.
async fn learn_speed(
    db: Arc<LocalDb>,
    identity: &CommandResourceIdentity,
    context: &ProfileContext,
    warmth: ExecutionWarmth,
    metadata: &CellExecutionMeta,
    load: &ExecutionLoadContext,
    duration: u64,
) {
    let finished = metadata.finished_at_unix_ms;
    if teaches_baseline(load) {
        let _ = record_duration(db.clone(), identity, context, warmth, finished, duration).await;
        let _ = record_contention(db, context, load, finished, 1_000).await;
        return;
    }
    let baseline = resolve_duration(
        db.clone(),
        Some(identity),
        context,
        warmth,
        CellCommandClass::Other,
        finished,
    )
    .await;
    if baseline.is_learned() && baseline.predicted_ms > 0 {
        let multiplier = duration.saturating_mul(1_000) / baseline.predicted_ms;
        let _ = record_contention(db, context, load, finished, multiplier.max(1_000)).await;
    }
}

/// Record an out-of-memory kill of `identity` on this machine context.
///
/// [`observe_completed`] still folds the killed run's process-tree peak into
/// the profile, and for a killed command that peak is the one the saturation
/// quarantine discards. The victim's own resident size is kept beside it as a
/// floor ([`floored_by_kill`]) so the kill reaches the next placement of the
/// same command here.
///
/// Start-load occupancy cannot diagnose the cause at death. Keep the bound
/// supplied by this completion and retain an unknown cause when it is missing.
pub async fn observe_memory_kill(
    db: Arc<LocalDb>,
    identity: Option<&CommandResourceIdentity>,
    context: &ProfileContext,
    metadata: &CellExecutionMeta,
) {
    let Some(identity) = identity else { return };
    let Some(CommandStop::OomKilled {
        rss_bytes: victim_resident_bytes,
        bound_bytes,
        pid,
        ..
    }) = &metadata.stop
    else {
        return;
    };
    let _ = record_memory_kill(
        db,
        identity,
        context,
        MemoryKill {
            victim_resident_bytes: victim_resident_bytes.unwrap_or(0),
            killed_at_unix_ms: metadata.finished_at_unix_ms,
            alone_on_machine_bytes: None,
            event: Some(MemoryKillEvent {
                pid: Some(*pid),
                victim_resident_bytes: *victim_resident_bytes,
                killed_at_unix_ms: metadata.finished_at_unix_ms,
                bound_bytes: *bound_bytes,
                cause: if bound_bytes.is_some() {
                    MemoryKillCause::ExecutorCgroup
                } else {
                    MemoryKillCause::Unknown
                },
            }),
        },
    )
    .await;
}

/// Retain exact events independently of the historical victim floor. Only a
/// newer event replaces the latest-event projection. The floor rises with
/// each kill and is retired only by the streak or the age that supersedes a
/// largest process ([`PEAK_SUPERSEDED_AFTER`], [`PEAK_AGED_AFTER_COMPILES`]),
/// both of which the kill starts over.
async fn record_memory_kill(
    db: Arc<LocalDb>,
    identity: &CommandResourceIdentity,
    context: &ProfileContext,
    kill: MemoryKill,
) -> Result<(), String> {
    let _written = Writing::teaching(&db, vec![super::profile_reads::identity_scope(identity)]);
    let identity = identity.clone();
    let context = context.clone();
    db.write(move |conn| {
        let identity = identity.clone();
        let context = context.clone();
        Box::pin(async move {
            if let Some(event) = kill.event {
                let json = serde_json::to_string(&event).expect("kill event serializes");
                conn.execute("INSERT INTO memory_kill_events (scope_kind, scope_key, executor_class, os, arch, toolchain_fingerprint, killed_at_unix_ms, event_json) VALUES ('command',?1,?2,?3,?4,?5,?6,?7) ON CONFLICT DO NOTHING",
                    params![format!("{}:{}", identity.version, identity.key), context.executor_class.clone(), context.os.clone(), context.arch.clone(), context.toolchain_fingerprint.clone(), event.killed_at_unix_ms as i64, json]).await?;
            }
            conn.execute(
                r#"INSERT INTO command_resource_profiles (identity_version, command_identity, executor_class, os, arch, toolchain_fingerprint, sample_count, updated_at_unix_ms, confidence_millis, oom_victim_rss_bytes, oom_killed_at_unix_ms, oom_alone_machine_bytes, oom_event_json)
                   VALUES (?1,?2,?3,?4,?5,?6,0,?7,0,?8,?7,NULL,?9)
                   ON CONFLICT(identity_version, command_identity, executor_class, os, arch, toolchain_fingerprint) DO UPDATE SET
                     updated_at_unix_ms=MAX(command_resource_profiles.updated_at_unix_ms, excluded.updated_at_unix_ms),
                     oom_victim_rss_bytes=MAX(COALESCE(command_resource_profiles.oom_victim_rss_bytes, 0), excluded.oom_victim_rss_bytes),
                     oom_killed_at_unix_ms=MAX(COALESCE(command_resource_profiles.oom_killed_at_unix_ms, 0), excluded.oom_killed_at_unix_ms),
                     oom_alone_machine_bytes=NULL,
                     oom_event_json=CASE WHEN excluded.oom_killed_at_unix_ms > COALESCE(command_resource_profiles.oom_killed_at_unix_ms, 0) THEN excluded.oom_event_json ELSE command_resource_profiles.oom_event_json END"#,
                params![
                    identity.version as i64,
                    identity.key.clone(),
                    context.executor_class.clone(),
                    context.os.clone(),
                    context.arch.clone(),
                    context.toolchain_fingerprint.clone(),
                    kill.killed_at_unix_ms as i64,
                    kill.victim_resident_bytes as i64,
                    kill.event.and_then(|event| serde_json::to_string(&event).ok())
                ],
            )
            .await?;
            fold_process_peak(
                conn,
                PeakRows::Identity(&identity),
                &context,
                &PeakSource {
                    killed: true,
                    ..PeakSource::default()
                }
                .reading(kill.victim_resident_bytes, None),
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

/// The memory demand this machine's own profile measured, as a reservation
/// charges it before the machine's cap: the raw high-water mark while evidence
/// is thin, with headroom once it is confident, and nothing at all for a
/// quarantined peak.
fn measured_memory_demand(
    profile: &ResourceProfile,
    memory_quarantined: bool,
    memory_budget_bytes: Option<u64>,
) -> Option<u64> {
    if memory_quarantined {
        return None;
    }
    let peak = profile.upper_peak_rss_bytes?;
    Some(match profile.sample_count < MIN_CONFIDENT_SAMPLES {
        true => peak,
        false => charged_measurement(peak, memory_budget_bytes),
    })
}

fn reservation_for_profile(
    profile: &ResourceProfile,
    prior: ResourceReservation,
    memory_budget_bytes: Option<u64>,
    memory_quarantined: bool,
) -> ResourceReservation {
    let measured_memory = measured_memory_demand(profile, memory_quarantined, memory_budget_bytes);
    let learned_disk = profile.upper_disk_delta_bytes.map(with_headroom);
    let (memory_bytes, disk_growth_bytes) = if profile.sample_count < MIN_CONFIDENT_SAMPLES {
        // Thin evidence cannot justify predictive headroom, but it is still a
        // measured high-water mark and admission must not ignore it. Preserve
        // the larger of the prior and the raw observation until enough samples
        // exist to apply the learned estimate with headroom.
        (
            measured_memory.map_or(prior.memory_bytes, |value| prior.memory_bytes.max(value)),
            profile
                .upper_disk_delta_bytes
                .map_or(prior.disk_growth_bytes, |value| {
                    prior.disk_growth_bytes.max(value)
                }),
        )
    } else {
        (
            measured_memory.unwrap_or(prior.memory_bytes),
            learned_disk.unwrap_or(prior.disk_growth_bytes),
        )
    };
    // A measurement taken on this machine is charged whole (cairn/8084); the
    // prior it may fall back to already sits under the single-request share.
    ResourceReservation {
        stated: None,
        memory_bytes,
        disk_growth_bytes,
        concurrency_units: prior.concurrency_units,
        // Measured only when a measurement is what set the memory number. Below
        // the confidence floor, and whenever a peak is quarantined, the prior
        // can be the larger of the two and hold the reservation on its own — and
        // a prior returned as `Learned` is a guess wearing evidence's clothes.
        // Downstream this is load-bearing rather than cosmetic: the executor
        // holds resident UNMEASURED claims against its available-memory floor,
        // so mislabeling turns that brake off for exactly the work it exists for.
        source: match memory_bytes > prior.memory_bytes {
            true => ResourceReservationSource::Learned,
            false => prior.source,
        },
        measured_peak_bytes: None,
        test_phase: None,
        admission: Default::default(),
    }
}

/// Seed one context's memory profile, for placement tests outside this module.
/// [`observe_completed`] stays the only production writer.
#[cfg(any(test, feature = "test-utils"))]
pub async fn seed_memory_profile_for_test(
    db: Arc<LocalDb>,
    identity: &CommandResourceIdentity,
    context: &ProfileContext,
    peak_rss_bytes: u64,
) {
    for finished in 1..=MIN_CONFIDENT_SAMPLES {
        update_profile(
            db.clone(),
            identity,
            context,
            finished,
            Some(peak_rss_bytes),
            Some(1024 * 1024),
            Some(1_000),
        )
        .await
        .unwrap();
    }
}

/// One completion of `identity` on `context` written to the profile store, for
/// tests outside this module: exactly one write, so exactly one publication of
/// moved needs.
#[cfg(any(test, feature = "test-utils"))]
pub async fn record_completion_for_test(
    db: Arc<LocalDb>,
    identity: &CommandResourceIdentity,
    context: &ProfileContext,
    peak_rss_bytes: u64,
) {
    update_profile(
        db,
        identity,
        context,
        1,
        Some(peak_rss_bytes),
        Some(1024 * 1024),
        Some(1_000),
    )
    .await
    .unwrap();
}

/// A completion the kernel's out-of-memory killer ended, for tests outside this
/// module: `victim_resident_bytes` is the killed process's size, and
/// `co_resident_compile_jobs` is what else of Cairn's was compiling there when
/// it started.
#[cfg(any(test, feature = "test-utils"))]
pub fn oom_killed_for_test(
    victim_resident_bytes: u64,
    machine_total_bytes: Option<u64>,
    co_resident_compile_jobs: u32,
    finished_at_unix_ms: u64,
) -> CellExecutionMeta {
    CellExecutionMeta {
        executor_protocol_version: None,
        commands_exited_at_unix_ms: None,
        warmth: Some(ExecutionWarmth::PreparedWarmSlot),
        load_context: Some(ExecutionLoadContext {
            co_resident_compile_jobs,
            ..ExecutionLoadContext::default()
        }),
        environment_fingerprint: String::new(),
        executor_id: "executor".into(),
        executor_device_id: "device".into(),
        executor_connection_generation: 1,
        cell_id: "slot".into(),
        cell_epoch: 1,
        started_at_unix_ms: finished_at_unix_ms.saturating_sub(1_263_640),
        finished_at_unix_ms,
        duration_ms: Some(1_263_640),
        peak_rss_bytes: Some(victim_resident_bytes),
        peak_physical_footprint_bytes: None,
        peak_process: None,
        cpu: None,
        allocation: None,
        disk_delta_bytes: None,
        measurement_quality: Some(
            cairn_common::executor_protocol::ExecutionMeasurementQuality {
                duration: MeasurementQuality::Authoritative,
                memory: MeasurementQuality::Sampled,
                disk: MeasurementQuality::Unavailable,
                memory_platform: Some("linux".into()),
                disk_boundary: "cell".into(),
            },
        ),
        verdict_platform: None,
        verdict_arch: None,
        verdict_environment_hash: None,
        sandbox: None,
        toolchain_fingerprint: None,
        containment: None,
        stop: Some(CommandStop::OomKilled {
            pid: 1_940_747,
            rss_bytes: Some(victim_resident_bytes),
            machine_total_bytes,
            process_name: None,
            bound_bytes: None,
        }),
        cell_origin: None,
        test_phase: None,
        build_job_processes: None,
    }
}

fn with_headroom(value: u64) -> u64 {
    cairn_common::executor_protocol::with_measured_headroom(value)
}

async fn load_profile(
    db: Arc<LocalDb>,
    identity: &CommandResourceIdentity,
    context: &ProfileContext,
) -> Result<Option<ResourceProfile>, String> {
    let lookup = Lookup::new(
        &db,
        format!(
            "profile\u{1f}{}\u{1f}{}\u{1f}{}",
            identity.version,
            identity.key,
            context.lookup_key()
        ),
    );
    if let Some(hit) = lookup.hit() {
        return Ok(hit);
    }
    let identity = identity.clone();
    let context = context.clone();
    let read = db.read(|conn| {
        let identity = identity.clone();
        let context = context.clone();
        Box::pin(async move {
            let mut rows = conn.query(
                "SELECT sample_count, upper_peak_rss_bytes, upper_disk_delta_bytes, upper_duration_ms,
                        oom_victim_rss_bytes, oom_killed_at_unix_ms, oom_alone_machine_bytes, oom_event_json
                 FROM command_resource_profiles
                 WHERE identity_version=?1 AND command_identity=?2 AND executor_class=?3
                   AND os=?4 AND arch=?5 AND toolchain_fingerprint=?6",
                params![identity.version as i64, identity.key, context.executor_class,
                    context.os, context.arch, context.toolchain_fingerprint],
            ).await?;
            match rows.next().await? {
                Some(row) => Ok(Some(ResourceProfile {
                    sample_count: row.get::<i64>(0)? as u64,
                    upper_peak_rss_bytes: row.get::<Option<i64>>(1)?.map(|value| value as u64),
                    upper_disk_delta_bytes: row.get::<Option<i64>>(2)?.map(|value| value as u64),
                    upper_duration_ms: row.get::<Option<i64>>(3)?.map(|value| value as u64),
                    memory_kill: match (row.get::<Option<i64>>(4)?, row.get::<Option<i64>>(5)?) {
                        (Some(victim), Some(killed_at)) => Some(MemoryKill {
                            victim_resident_bytes: victim as u64,
                            killed_at_unix_ms: killed_at as u64,
                            alone_on_machine_bytes: None,
                            event: row.get::<Option<String>>(7)?.and_then(|json| serde_json::from_str(&json).ok()),
                        }),
                        _ => None,
                    },
                })),
                None => Ok(None),
            }
        })
    }).await.map_err(|error| error.to_string());
    lookup.keep(&read);
    read
}

/// Every OTHER machine context's high-water marks for one command identity.
///
/// The exclusion is the whole point: this answers "what does this command cost
/// elsewhere", and a machine's own row is not elsewhere. A context is excluded
/// only on an exact match of all four keys, so a machine that was re-toolchained
/// contributes its own pre-toolchain history — which is the strongest evidence
/// any prior could have.
///
/// Only contexts past the confidence floor contribute. A single observation
/// elsewhere is as thin as a single observation here, and borrowing it would
/// spread one machine's bad afternoon across the fleet.
async fn load_fleet_evidence(
    db: Arc<LocalDb>,
    identity: &CommandResourceIdentity,
    context: &ProfileContext,
) -> Result<FleetEvidence, String> {
    let lookup = Lookup::new(
        &db,
        format!(
            "fleet_evidence\u{1f}{}\u{1f}{}\u{1f}{}",
            identity.version,
            identity.key,
            context.lookup_key()
        ),
    );
    if let Some(hit) = lookup.hit() {
        return Ok(hit);
    }
    let identity = identity.clone();
    let context = context.clone();
    let read = db
        .read(|conn| {
            let identity = identity.clone();
            let context = context.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT upper_peak_rss_bytes, upper_disk_delta_bytes
                 FROM command_resource_profiles
                 WHERE identity_version=?1 AND command_identity=?2 AND sample_count>=?3
                   AND NOT (executor_class=?4 AND os=?5 AND arch=?6 AND toolchain_fingerprint=?7)",
                        params![
                            identity.version as i64,
                            identity.key,
                            MIN_CONFIDENT_SAMPLES as i64,
                            context.executor_class,
                            context.os,
                            context.arch,
                            context.toolchain_fingerprint
                        ],
                    )
                    .await?;
                let mut evidence = FleetEvidence::default();
                while let Some(row) = rows.next().await? {
                    if let Some(peak) = row.get::<Option<i64>>(0)? {
                        evidence.peaks.push(peak as u64);
                    }
                    if let Some(disk) = row.get::<Option<i64>>(1)? {
                        evidence.disks.push(disk as u64);
                    }
                }
                Ok(evidence)
            })
        })
        .await
        .map_err(|error| error.to_string());
    lookup.keep(&read);
    read
}

async fn load_duration_profile(
    db: Arc<LocalDb>,
    identity: &CommandResourceIdentity,
    context: &ProfileContext,
    warmth: ExecutionWarmth,
) -> Result<Option<DurationProfile>, String> {
    let lookup = Lookup::new(
        &db,
        format!(
            "duration_profile\u{1f}{}\u{1f}{}\u{1f}{}\u{1f}{}",
            identity.version,
            identity.key,
            context.lookup_key(),
            warmth.as_str()
        ),
    );
    if let Some(hit) = lookup.hit() {
        return Ok(hit);
    }
    let identity = identity.clone();
    let context = context.clone();
    let read = db
        .read(|conn| {
            let identity = identity.clone();
            let context = context.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT sample_count, updated_at_unix_ms, recent_duration_ms
                 FROM command_duration_profiles
                 WHERE identity_version=?1 AND command_identity=?2 AND executor_class=?3
                   AND os=?4 AND arch=?5 AND toolchain_fingerprint=?6 AND warmth=?7",
                        params![
                            identity.version as i64,
                            identity.key,
                            context.executor_class,
                            context.os,
                            context.arch,
                            context.toolchain_fingerprint,
                            warmth.as_str()
                        ],
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Ok(Some(DurationProfile {
                        sample_count: row.get::<i64>(0)? as u64,
                        updated_at_unix_ms: row.get::<i64>(1)? as u64,
                        recent_ms: decode_window(&row.get::<String>(2)?),
                    })),
                    None => Ok(None),
                }
            })
        })
        .await
        .map_err(|error| error.to_string());
    lookup.keep(&read);
    read
}

/// A window that cannot be decoded is an empty window, not a zero-length run.
/// The caller reads too few samples and falls back to the labeled prior, which
/// is the honest response to a store that has stopped making sense.
fn decode_window(encoded: &str) -> Vec<u64> {
    serde_json::from_str::<Vec<u64>>(encoded).unwrap_or_default()
}

/// Append one observation to the retained window, evicting the oldest.
///
/// Read-modify-write inside the transaction rather than in SQL: the window is a
/// bounded ordered list, and expressing "append, then drop the head if it grew
/// past the bound" in portable SQL costs more than it buys. `LocalDb::write`
/// re-runs this closure when a concurrent writer conflicts, so the read and the
/// write it derives always describe the same snapshot.
async fn record_duration(
    db: Arc<LocalDb>,
    identity: &CommandResourceIdentity,
    context: &ProfileContext,
    warmth: ExecutionWarmth,
    finished: u64,
    duration_ms: u64,
) -> Result<(), String> {
    let _written = Writing::apart_from_needs(&db);
    let identity = identity.clone();
    let context = context.clone();
    db.write(move |conn| {
        let identity = identity.clone();
        let context = context.clone();
        Box::pin(async move {
            let key = params![identity.version as i64, identity.key.clone(), context.executor_class.clone(),
                context.os.clone(), context.arch.clone(), context.toolchain_fingerprint.clone(), warmth.as_str()];
            let mut rows = conn.query(
                "SELECT sample_count, updated_at_unix_ms, recent_duration_ms
                 FROM command_duration_profiles
                 WHERE identity_version=?1 AND command_identity=?2 AND executor_class=?3
                   AND os=?4 AND arch=?5 AND toolchain_fingerprint=?6 AND warmth=?7",
                key,
            ).await?;
            let existing = rows.next().await?;
            let (sample_count, newest, mut window) = match existing {
                Some(row) => (
                    row.get::<i64>(0)? as u64,
                    row.get::<i64>(1)? as u64,
                    decode_window(&row.get::<String>(2)?),
                ),
                None => (0, 0, Vec::new()),
            };
            window.push(duration_ms);
            while window.len() > DURATION_SAMPLE_WINDOW {
                window.remove(0);
            }
            let encoded = serde_json::to_string(&window).unwrap_or_else(|_| "[]".into());
            conn.execute(
                "INSERT INTO command_duration_profiles (identity_version, command_identity, executor_class, os, arch, toolchain_fingerprint, warmth, sample_count, updated_at_unix_ms, recent_duration_ms)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)
                 ON CONFLICT(identity_version, command_identity, executor_class, os, arch, toolchain_fingerprint, warmth) DO UPDATE SET
                   sample_count=excluded.sample_count,
                   updated_at_unix_ms=excluded.updated_at_unix_ms,
                   recent_duration_ms=excluded.recent_duration_ms",
                params![identity.version as i64, identity.key.clone(), context.executor_class.clone(),
                    context.os.clone(), context.arch.clone(), context.toolchain_fingerprint.clone(), warmth.as_str(),
                    sample_count.saturating_add(1).min(10_000) as i64,
                    newest.max(finished) as i64,
                    encoded],
            ).await?;
            Ok(())
        })
    }).await.map_err(|error| error.to_string())
}

#[cfg(any(test, feature = "test-utils"))]
async fn update_profile(
    db: Arc<LocalDb>,
    identity: &CommandResourceIdentity,
    context: &ProfileContext,
    finished: u64,
    memory: Option<u64>,
    disk: Option<u64>,
    duration: Option<u64>,
) -> Result<(), String> {
    update_profile_with(
        db,
        identity,
        context,
        finished,
        memory,
        disk,
        duration,
        false,
        PEAK_DECAY_DIVISOR,
        None,
        PeakSource::default(),
    )
    .await
}

/// [`update_profile`], also clearing a solo out-of-memory kill when this
/// completion `held` the command, that is, succeeded on this machine, and
/// pulling a higher peak down by `peak_decay_divisor` of the gap.
#[allow(clippy::too_many_arguments)]
async fn update_profile_with(
    db: Arc<LocalDb>,
    identity: &CommandResourceIdentity,
    context: &ProfileContext,
    finished: u64,
    memory: Option<u64>,
    disk: Option<u64>,
    duration: Option<u64>,
    held: bool,
    peak_decay_divisor: u64,
    peak_process: Option<&cairn_common::executor_protocol::PeakProcess>,
    peak_source: PeakSource,
) -> Result<(), String> {
    let _written = Writing::teaching(&db, vec![super::profile_reads::identity_scope(identity)]);
    let identity = identity.clone();
    let context = context.clone();
    let process_bytes = peak_process.map(|peak| peak.bytes as i64);
    let process_name = peak_process.and_then(|peak| peak.name.clone());
    db.write(|conn| {
        let identity = identity.clone();
        let context = context.clone();
        let process_name = process_name.clone();
        Box::pin(async move {
            conn.execute(
                r#"INSERT INTO command_resource_profiles (identity_version, command_identity, executor_class, os, arch, toolchain_fingerprint, sample_count, updated_at_unix_ms, upper_peak_rss_bytes, upper_disk_delta_bytes, upper_duration_ms, confidence_millis, upper_process_peak_bytes, process_peak_name)
                   VALUES (?1,?2,?3,?4,?5,?6,1,?7,?8,?9,?10,200,?13,?14)
                   ON CONFLICT(identity_version, command_identity, executor_class, os, arch, toolchain_fingerprint) DO UPDATE SET
                     sample_count=MIN(command_resource_profiles.sample_count + 1, 10000),
                     updated_at_unix_ms=MAX(command_resource_profiles.updated_at_unix_ms, excluded.updated_at_unix_ms),
                     upper_peak_rss_bytes=CASE WHEN excluded.upper_peak_rss_bytes IS NULL THEN command_resource_profiles.upper_peak_rss_bytes WHEN command_resource_profiles.upper_peak_rss_bytes IS NULL OR excluded.upper_peak_rss_bytes >= command_resource_profiles.upper_peak_rss_bytes THEN excluded.upper_peak_rss_bytes ELSE command_resource_profiles.upper_peak_rss_bytes - ((command_resource_profiles.upper_peak_rss_bytes - excluded.upper_peak_rss_bytes) / ?12) END,
                     upper_disk_delta_bytes=CASE WHEN excluded.upper_disk_delta_bytes IS NULL THEN command_resource_profiles.upper_disk_delta_bytes WHEN command_resource_profiles.upper_disk_delta_bytes IS NULL OR excluded.upper_disk_delta_bytes >= command_resource_profiles.upper_disk_delta_bytes THEN excluded.upper_disk_delta_bytes ELSE command_resource_profiles.upper_disk_delta_bytes - ((command_resource_profiles.upper_disk_delta_bytes - excluded.upper_disk_delta_bytes) / 32) END,
                     upper_duration_ms=CASE WHEN excluded.upper_duration_ms IS NULL THEN command_resource_profiles.upper_duration_ms WHEN command_resource_profiles.upper_duration_ms IS NULL OR excluded.upper_duration_ms >= command_resource_profiles.upper_duration_ms THEN excluded.upper_duration_ms ELSE command_resource_profiles.upper_duration_ms - ((command_resource_profiles.upper_duration_ms - excluded.upper_duration_ms) / 32) END,
                     confidence_millis=MIN(1000, (MIN(command_resource_profiles.sample_count + 1, 10000) * 1000) / 5),
                     oom_alone_machine_bytes=CASE WHEN ?11 = 1 THEN NULL ELSE command_resource_profiles.oom_alone_machine_bytes END,
                     upper_process_peak_bytes=CASE WHEN ?13 IS NULL THEN command_resource_profiles.upper_process_peak_bytes WHEN command_resource_profiles.upper_process_peak_bytes IS NULL OR ?13 >= command_resource_profiles.upper_process_peak_bytes THEN ?13 ELSE command_resource_profiles.upper_process_peak_bytes END,
                     process_peak_name=CASE WHEN ?13 IS NOT NULL AND (command_resource_profiles.upper_process_peak_bytes IS NULL OR ?13 >= command_resource_profiles.upper_process_peak_bytes) THEN COALESCE(?14, command_resource_profiles.process_peak_name) ELSE command_resource_profiles.process_peak_name END"#,
                params![identity.version as i64, identity.key.clone(), context.executor_class.clone(), context.os.clone(), context.arch.clone(), context.toolchain_fingerprint.clone(), finished as i64, memory.map(|value| value as i64), disk.map(|value| value as i64), duration.map(|value| value as i64), held as i64, peak_decay_divisor.max(1) as i64, process_bytes, process_name.clone()],
            ).await?;
            if let Some(bytes) = process_bytes {
                fold_process_peak(
                    conn,
                    PeakRows::Identity(&identity),
                    &context,
                    &peak_source.reading(bytes as u64, process_name),
                )
                .await?;
            }
            Ok(())
        })
    }).await.map_err(|error| error.to_string())
}

#[cfg(test)]
mod process_peak_tests {
    use super::*;
    use cairn_common::executor_protocol::PeakProcess;

    const GIB: u64 = 1 << 30;

    fn context(executor_class: &str) -> ProfileContext {
        ProfileContext {
            executor_class: executor_class.into(),
            os: "linux".into(),
            arch: "x86_64".into(),
            toolchain_fingerprint: "rust".into(),
        }
    }

    fn identity(key: &str) -> CommandResourceIdentity {
        CommandResourceIdentity {
            version: 1,
            key: key.into(),
            suite: Some("rust-tests".into()),
        }
    }

    #[tokio::test]
    async fn unreadable_memory_queries_preserve_independent_evidence() {
        let db = Arc::new(
            cairn_core_base::storage::migrated_test_db("unreadable-memory-queries.db").await,
        );
        let here = context("device:executor");
        let id = identity("unreadable");
        let prior = ResourceReservation {
            memory_bytes: 2 * GIB,
            ..ResourceReservation::default()
        };
        let duration = DurationContext {
            class: CellCommandClass::CargoTest,
            warmth: ExecutionWarmth::Cold,
            now_unix_ms: 10,
        };
        let empty = resolve_process_demand(
            db.clone(),
            Some(&id),
            Some("cairn/rust-tests"),
            CellCommandClass::CargoTest,
            None,
            &here,
        )
        .await;
        assert!(empty.unreadable_memory.is_empty());
        assert!(empty.unmeasured_compile);

        observe_completed(
            db.clone(),
            Some(&id),
            CellCommandClass::CargoTest,
            &here,
            &completed(8 * GIB, 1),
            CompletionKind::Succeeded,
            CompletedSource::default(),
        )
        .await;
        record_memory_kill(
            db.clone(),
            &id,
            &here,
            MemoryKill {
                victim_resident_bytes: 9 * GIB,
                killed_at_unix_ms: 2,
                alone_on_machine_bytes: None,
                event: None,
            },
        )
        .await
        .unwrap();
        observe_suite(
            db.clone(),
            Some("cairn/rust-tests"),
            CellCommandClass::CargoTest,
            &here,
            &completed(12 * GIB, 1),
            CompletionKind::Succeeded,
            MachineAdmission::default(),
            CompletedSource::default(),
        )
        .await;

        for (table, column, query) in [
            (
                "command_resource_profiles",
                "process_peak_name",
                "identity_process_peak",
            ),
            (
                "suite_memory_evidence",
                "slot_tree_peak_bytes",
                "suite_evidence",
            ),
            (
                "suite_memory_evidence",
                "upper_process_peak_bytes",
                "class_prior",
            ),
            (
                "command_resource_profiles",
                "upper_disk_delta_bytes",
                "fleet_prior",
            ),
        ] {
            let sql = format!("ALTER TABLE {table} RENAME COLUMN {column} TO unavailable_column");
            drop(Writing::of(&db));
            db.write(move |conn| {
                let sql = sql.clone();
                Box::pin(async move {
                    conn.execute(&sql, ()).await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
            let failures = if query == "fleet_prior" {
                let resolved = resolve_reservation(
                    db.clone(),
                    Some(&id),
                    &here,
                    prior.clone(),
                    Some(64 * GIB),
                    duration,
                )
                .await;
                assert_eq!(resolved.reservation.memory_bytes, prior.memory_bytes);
                assert_eq!(
                    resolved.reservation.source,
                    ResourceReservationSource::Unmeasured
                );
                resolved.rationale.unreadable_memory
            } else {
                let (identity, suite) = if query == "class_prior" {
                    (None, "cold/rust-tests")
                } else {
                    (Some(&id), "cairn/rust-tests")
                };
                let evidence = resolve_process_demand(
                    db.clone(),
                    identity,
                    Some(suite),
                    CellCommandClass::CargoTest,
                    None,
                    &here,
                )
                .await;
                if query == "identity_process_peak" {
                    assert_eq!(evidence.demand.as_ref().unwrap().peak_bytes, 12 * GIB);
                } else if query == "suite_evidence" {
                    assert_eq!(evidence.demand.as_ref().unwrap().peak_bytes, 9 * GIB);
                    assert_eq!(
                        evidence.slot_tree, None,
                        "an unreadable slot tree prices nothing"
                    );
                    let resolved = resolve_reservation(
                        db.clone(),
                        Some(&id),
                        &here,
                        prior.clone(),
                        Some(64 * GIB),
                        duration,
                    )
                    .await;
                    assert!(
                        resolved.reservation.memory_bytes >= 9 * GIB,
                        "successful kill floor remains"
                    );
                    assert!(resolved.rationale.memory_kill.is_some());
                    assert!(
                        resolved.rationale.unreadable_memory.is_empty(),
                        "missing slot columns do not fail fleet tree/disk reads"
                    );
                } else {
                    assert!(evidence.unmeasured_compile);
                    assert!(evidence.demand.is_none());
                }
                evidence.unreadable_memory
            };
            let failure = failures
                .iter()
                .find(|failure| failure.query == query)
                .unwrap_or_else(|| panic!("{query} was hidden: {failures:?}"));
            assert_eq!(failure.error_class, "schema");
            assert!(failure.error.contains(column), "{failure:?}");
            let sql = format!("ALTER TABLE {table} RENAME COLUMN unavailable_column TO {column}");
            drop(Writing::of(&db));
            db.write(move |conn| {
                let sql = sql.clone();
                Box::pin(async move {
                    conn.execute(&sql, ()).await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
        }
    }

    fn completed(peak: u64, finished_at_unix_ms: u64) -> CellExecutionMeta {
        CellExecutionMeta {
            stop: None,
            peak_process: Some(PeakProcess {
                bytes: peak,
                name: Some("rustc".into()),
            }),
            ..oom_killed_for_test(GIB, None, 0, finished_at_unix_ms)
        }
    }

    /// A suite's figure on a machine is the tree a cold run reached at the
    /// machine's compile slot width (cairn/7303). Within that width it rises
    /// at once and falls a thirty-second of the gap, so one outlier does not
    /// hold it for ever; a warm run cannot be a width's first figure, and a
    /// cold run at a new width replaces the old. No other machine reads it.
    #[tokio::test]
    async fn a_suites_tree_is_learned_at_its_slot_width() {
        use cairn_common::executor_protocol::{BuildJobs, ExecutionAllocation, NoCapReason};
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("slot-evidence.db").await);
        let suite = suite_key(
            "cairn",
            Some(&identity("rust-tests-w")),
            CellCommandClass::CargoTest,
        );
        let spark = context("bginf-sp1:bginf-sp1");
        let run = |jobs: u32, tree: u64, warmth: ExecutionWarmth| CellExecutionMeta {
            peak_rss_bytes: Some(tree),
            warmth: Some(warmth),
            allocation: Some(
                ExecutionAllocation::uncapped(jobs, NoCapReason::CapNotImplemented, None, 1)
                    .with_build_jobs(BuildJobs::new(jobs)),
            ),
            ..completed(27 * GIB, 1)
        };
        let observe = |meta: CellExecutionMeta| {
            let db = db.clone();
            let suite = suite.clone();
            let spark = spark.clone();
            async move {
                observe_suite(
                    db,
                    suite.as_deref(),
                    CellCommandClass::CargoTest,
                    &spark,
                    &meta,
                    CompletionKind::Succeeded,
                    MachineAdmission::default(),
                    CompletedSource::default(),
                )
                .await;
            }
        };
        let learned = |machine: &str| {
            let db = db.clone();
            let suite = suite.clone();
            let context = context(machine);
            async move {
                resolve_process_demand(
                    db,
                    None,
                    suite.as_deref(),
                    CellCommandClass::CargoTest,
                    None,
                    &context,
                )
                .await
                .slot_tree
            }
        };
        let slot = |jobs, tree_bytes| Some(SlotTree { jobs, tree_bytes });
        let warm = ExecutionWarmth::PreparedWarmSlot;
        observe(run(10, 20 * GIB, warm)).await;
        assert_eq!(
            learned("bginf-sp1:bginf-sp1").await,
            None,
            "a warm run is never a width's first figure"
        );
        observe(run(10, 40 * GIB, ExecutionWarmth::Cold)).await;
        assert_eq!(learned("bginf-sp1:bginf-sp1").await, slot(10, 40 * GIB));
        observe(run(10, 8 * GIB, warm)).await;
        assert_eq!(
            learned("bginf-sp1:bginf-sp1").await,
            slot(10, 40 * GIB - 32 * GIB / 32),
            "a lighter run lowers it a thirty-second of the gap"
        );
        observe(run(10, 45 * GIB, warm)).await;
        assert_eq!(learned("bginf-sp1:bginf-sp1").await, slot(10, 45 * GIB));
        observe(run(20, 30 * GIB, warm)).await;
        assert_eq!(
            learned("bginf-sp1:bginf-sp1").await,
            slot(10, 45 * GIB),
            "a warm run at another width teaches nothing"
        );
        observe(run(20, 547 * GIB / 10, ExecutionWarmth::Cold)).await;
        assert_eq!(
            learned("bginf-sp1:bginf-sp1").await,
            slot(20, 547 * GIB / 10)
        );
        assert_eq!(learned("fedora:fedora").await, None);
    }

    /// A run whose command pinned its own build jobs (one, under a 20-job
    /// grant) ran at a width nothing can prove, so it teaches its suite no
    /// slot figure.
    /// A completion whose caller stated its admission ran nested work at a
    /// width nothing priced, so its tree teaches no slot either (cairn/8888).
    #[test]
    fn a_run_whose_caller_stated_its_admission_teaches_no_slot() {
        use cairn_common::executor_protocol::{
            BuildJobs, ExecutionAllocation, NoCapReason, StatedAdmission,
        };
        let stated = CellExecutionMeta {
            peak_rss_bytes: Some(15 * GIB),
            warmth: Some(ExecutionWarmth::Cold),
            allocation: Some(
                ExecutionAllocation::uncapped(20, NoCapReason::CapNotImplemented, None, 1)
                    .with_build_jobs(BuildJobs {
                        caller_stated: Some(StatedAdmission {
                            class: Some(CellCommandClass::ReleaseBuild),
                            memory_bytes: Some(18 * GIB),
                            exclusive: true,
                            companion_group: None,
                        }),
                        ..BuildJobs::new(20)
                    }),
            ),
            ..completed(15 * GIB, 1)
        };
        assert_eq!(slot_sample(&stated), None);
    }

    #[tokio::test]
    async fn a_run_that_set_its_own_jobs_teaches_no_slot() {
        use cairn_common::executor_protocol::{
            BuildJobs, ExecutionAllocation, JobsSetBy, NoCapReason,
        };
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("pinned-jobs.db").await);
        let suite = suite_key(
            "cairn",
            Some(&identity("rust-tests-p")),
            CellCommandClass::CargoTest,
        );
        let spark = context("bginf-sp1:bginf-sp1");
        let pinned = CellExecutionMeta {
            peak_rss_bytes: Some(28 * GIB),
            warmth: Some(ExecutionWarmth::Cold),
            allocation: Some(
                ExecutionAllocation::uncapped(20, NoCapReason::CapNotImplemented, None, 1)
                    .with_build_jobs(BuildJobs {
                        command_sets_jobs: Some(JobsSetBy::Environment),
                        ..BuildJobs::new(20)
                    }),
            ),
            ..completed(27 * GIB, 1)
        };
        assert_eq!(slot_sample(&pinned), None);
        observe_suite(
            db.clone(),
            suite.as_deref(),
            CellCommandClass::CargoTest,
            &spark,
            &pinned,
            CompletionKind::Succeeded,
            MachineAdmission::default(),
            CompletedSource::default(),
        )
        .await;
        let evidence = resolve_process_demand(
            db,
            None,
            suite.as_deref(),
            CellCommandClass::CargoTest,
            None,
            &spark,
        )
        .await;
        assert_eq!(evidence.slot_tree, None);
    }

    /// A compile is priced once, at its machine's compile slot width
    /// (cairn/7303). Where the machine measured the suite's tree at its slot
    /// width, that tree is the figure, whatever whole-tree peak was learned
    /// at the elastic widths before; asking again prices nothing new. A tree
    /// from another width is not read, a kill floors the figure, and a tree
    /// above the single-request share is charged whole (cairn/8084).
    #[test]
    fn a_compile_is_priced_once_at_its_slot_width() {
        let spark = context("bginf-sp1:bginf-sp1");
        let class_prior = ResourceReservation {
            memory_bytes: 2 * GIB,
            ..ResourceReservation::default()
        };
        let budget = 100 * GIB;
        let resolved = |tree_bytes| ResolvedResourceProfile {
            reservation: ResourceReservation {
                memory_bytes: 73 * GIB,
                measured_peak_bytes: Some(73 * GIB),
                source: ResourceReservationSource::Learned,
                ..ResourceReservation::default()
            },
            learned_estimate: None,
            rationale: profile_rationale(
                None,
                &spark,
                &class_prior,
                None,
                Some(ReservationFallback::FleetPrior),
            ),
            duration: unmeasured_duration(
                CellCommandClass::CargoTest,
                &spark,
                None,
                ExecutionWarmth::default(),
                DurationFallback::NoCommandIdentity,
            ),
            memory_fit: MemoryFit::Unknown,
            memory_fit_demand_bytes: None,
            memory_fit_floor_bytes: None,
            process_evidence: ProcessEvidence {
                slot_tree: Some(SlotTree {
                    jobs: 10,
                    tree_bytes,
                }),
                ..ProcessEvidence::default()
            },
        };
        for tree in [40 * GIB, 90 * GIB] {
            for floor in [None, Some(45 * GIB), Some(120 * GIB)] {
                let prepare = || {
                    let mut profile = resolved(tree);
                    profile.rationale.memory_kill = floor.map(|victim_resident_bytes| MemoryKill {
                        victim_resident_bytes,
                        killed_at_unix_ms: 1,
                        alone_on_machine_bytes: None,
                        event: None,
                    });
                    profile
                };
                let need = |reservation: &ResourceReservation| {
                    cairn_common::executor_protocol::Need::of(
                        reservation,
                        CellCommandClass::CargoTest,
                        cairn_common::wire_vocabulary::CellAdmissionKind::Command,
                        false,
                        cairn_common::pipe_health::PipeFloorWork::Process,
                        true,
                        None,
                        cairn_common::executor_protocol::CompileSlots {
                            slots: 1,
                            width: 10,
                        },
                    )
                };
                let mut baseline = prepare();
                baseline.charge_measured_peak(Some(budget), 10);
                let expected = serde_json::to_vec(&baseline.reservation).unwrap();
                let expected_need = need(&baseline.reservation);
                for label in [
                    MemoryFit::Unknown,
                    MemoryFit::of(Some(GIB), Some(budget)),
                    MemoryFit::of(Some(200 * GIB), Some(budget)),
                ] {
                    let mut profile = prepare();
                    profile.memory_fit = label;
                    let _ = profile.memory_fit.ceiling();
                    profile.charge_measured_peak(Some(budget), 10);
                    let _ = profile.memory_fit.ceiling();
                    assert_eq!(
                        serde_json::to_vec(&profile.reservation).unwrap(),
                        expected,
                        "tree={tree}, floor={floor:?}, label={label:?}",
                    );
                    assert_eq!(need(&profile.reservation), expected_need);
                }
            }
        }
        let mut priced = resolved(40 * GIB);
        priced.charge_measured_peak(Some(budget), 10);
        assert_eq!(priced.reservation.memory_charge_bytes(), 40 * GIB);
        assert_eq!(
            priced.reservation.source,
            ResourceReservationSource::Learned
        );
        assert_eq!(
            priced.rationale.slot_price,
            Some(SlotPrice {
                jobs: 10,
                tree_bytes: 40 * GIB
            })
        );
        assert_eq!(priced.memory_fit, MemoryFit::Holds);
        let mut again = priced.clone();
        again.charge_measured_peak(Some(budget), 10);
        assert_eq!(again.reservation, priced.reservation);

        let mut stale = resolved(40 * GIB);
        stale.charge_measured_peak(Some(budget), 8);
        assert_eq!(
            stale.reservation.memory_charge_bytes(),
            73 * GIB,
            "a tree from another width is not this machine's figure now"
        );
        assert_eq!(stale.rationale.slot_price, None);

        let mut killed = resolved(40 * GIB);
        killed.rationale.memory_kill = Some(MemoryKill {
            victim_resident_bytes: 45 * GIB,
            killed_at_unix_ms: 1,
            alone_on_machine_bytes: None,
            event: None,
        });
        killed.charge_measured_peak(Some(budget), 10);
        assert_eq!(killed.reservation.memory_bytes, 45 * GIB);
        assert_eq!(
            killed.reservation.source,
            ResourceReservationSource::Unmeasured
        );

        let mut whole = resolved(90 * GIB);
        whole.charge_measured_peak(Some(budget), 10);
        assert_eq!(whole.reservation.memory_bytes, 90 * GIB);
        assert_eq!(whole.reservation.memory_charge_bytes(), 90 * GIB);
        assert!(matches!(whole.memory_fit, MemoryFit::Exceeds(_)));

        // A kill floor above the share is charged whole as well.
        let mut killed_large = resolved(40 * GIB);
        killed_large.rationale.memory_kill = Some(MemoryKill {
            victim_resident_bytes: 95 * GIB,
            killed_at_unix_ms: 1,
            alone_on_machine_bytes: None,
            event: None,
        });
        killed_large.charge_measured_peak(Some(budget), 10);
        assert_eq!(killed_large.reservation.memory_bytes, 95 * GIB);
    }

    /// A caller-stated reservation keeps its memory, source and test phase,
    /// and is charged the largest process measured of the work: never a class
    /// prior, and never lowered below a peak it stated.
    #[test]
    fn a_stated_reservation_is_charged_its_measured_process() {
        let spark = context("bginf-sp1:bginf-sp1");
        let stated = ResourceReservation {
            memory_bytes: 4 * GIB,
            source: ResourceReservationSource::Declared,
            ..ResourceReservation::default()
        };
        let resolved = |basis, test_phase| ResolvedResourceProfile {
            reservation: stated.clone(),
            learned_estimate: None,
            rationale: declared_rationale(&spark, stated.clone()),
            duration: unmeasured_duration(
                CellCommandClass::CargoTest,
                &spark,
                None,
                ExecutionWarmth::default(),
                DurationFallback::NoCommandIdentity,
            ),
            memory_fit: MemoryFit::Unknown,
            memory_fit_demand_bytes: None,
            memory_fit_floor_bytes: None,
            process_evidence: ProcessEvidence {
                demand: Some(ProcessDemand {
                    peak_bytes: 23 * GIB,
                    name: Some("rustc".into()),
                    suite: None,
                    measured_on: Some("refuge:refuge".into()),
                    kills_here: None,
                    basis,
                }),
                slot_tree: Some(SlotTree {
                    jobs: 10,
                    tree_bytes: 30 * GIB,
                }),
                test_phase,
                ..ProcessEvidence::default()
            },
        };
        let phase = TestPhaseEvidence {
            peak_bytes: GIB,
            bytes_per_concurrent_test: GIB / 8,
        };
        let mut measured = resolved(ProcessDemandBasis::ThisPlatform, Some(phase));
        measured.stamp_measured_peak(Some(100 * GIB), 10);
        assert_eq!(measured.reservation.memory_bytes, 4 * GIB);
        assert_eq!(
            measured.reservation.source,
            ResourceReservationSource::Declared
        );
        assert_eq!(measured.reservation.test_phase, None);
        assert_eq!(measured.rationale.slot_price, None);
        // The slot tree measured here (30 GiB) is above the process with
        // headroom, and is the figure.
        assert_eq!(measured.reservation.memory_charge_bytes(), 30 * GIB);

        let mut prior = resolved(
            ProcessDemandBasis::ClassPrior {
                platform: None,
                compiles: None,
            },
            None,
        );
        prior.stamp_measured_peak(Some(100 * GIB), 8);
        assert_eq!(prior.reservation.measured_peak_bytes, None);

        let mut higher = resolved(ProcessDemandBasis::ThisPlatform, None);
        higher.reservation.measured_peak_bytes = Some(80 * GIB);
        higher.stamp_measured_peak(Some(100 * GIB), 10);
        assert_eq!(higher.reservation.measured_peak_bytes, Some(80 * GIB));
    }

    #[tokio::test]
    async fn ad_hoc_test_tail_does_not_price_other_commands() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("ad-hoc-test-tail.db").await);
        let here = context("fedora:fedora");
        let class = CellCommandClass::CargoTest;
        let narrow = narrow_class_suite_key("cairn", class);
        let command = ad_hoc_identity("cairn", "bun run test:rust -p cairn-common", class).unwrap();
        let other = ad_hoc_identity("cairn", "bun run test:rust -p cairn-config", class).unwrap();
        let meta = CellExecutionMeta {
            test_phase: Some(TestPhaseMeasurement {
                entered_at_unix_ms: 1,
                peak_bytes: GIB,
                concurrent_tests: 1,
            }),
            ..completed(6 * GIB, 2)
        };
        observe_completed(
            db.clone(),
            Some(&command),
            class,
            &here,
            &meta,
            CompletionKind::Succeeded,
            CompletedSource::default(),
        )
        .await;
        for (identity, executor, expected) in [
            (&command, here, Some(GIB)),
            (&command, context("bbs:bbs"), None),
            (&other, context("fedora:fedora"), None),
        ] {
            let evidence = resolve_process_demand(
                db.clone(),
                Some(identity),
                Some(&narrow),
                class,
                None,
                &executor,
            )
            .await;
            use cairn_common::executor_protocol::{lane_memory_charge, LanePhase};

            let mut resolved = resolve_reservation(
                db.clone(),
                Some(identity),
                &executor,
                ResourceReservation {
                    memory_bytes: 6 * GIB,
                    ..ResourceReservation::default()
                },
                None,
                DurationContext {
                    class,
                    warmth: ExecutionWarmth::Cold,
                    now_unix_ms: meta.finished_at_unix_ms,
                },
            )
            .await;
            resolved.process_evidence = evidence;
            resolved.charge_measured_peak(None, 2);
            let reservation = resolved.reservation;
            assert_eq!(
                reservation.test_phase.map(|phase| phase.peak_bytes),
                expected
            );
            let whole = reservation.memory_charge_bytes();
            let charge = |phase| lane_memory_charge(&reservation, phase, None).0;
            assert_eq!(charge(None), whole);
            let tail = charge(Some(LanePhase::Test {
                since_unix_ms: 1,
                tests: 1,
            }));
            assert_eq!(tail < whole, expected.is_some());
            assert_eq!(charge(Some(LanePhase::Compile)), whole);
        }
    }

    /// A completion teaches its identity and its suite the largest single
    /// process, which only rises: a warm run after the cold compile does not
    /// lower it.
    #[tokio::test]
    async fn the_largest_process_is_learned_and_only_rises() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("process-peak-rises.db").await);
        let fedora = context("fedora:fedora");
        let id = identity("rust-tests-a");
        let suite = suite_key("cairn", Some(&id), CellCommandClass::CargoTest);
        // The test phase rises too, its two figures independently: the
        // second lane's tree was smaller but ran fewer tests at once.
        for (peak, at, test_peak, concurrent_tests) in
            [(10 * GIB, 1, 4 * GIB, 8), (4 * GIB, 2, 3 * GIB, 2)]
        {
            let meta = CellExecutionMeta {
                test_phase: Some(TestPhaseMeasurement {
                    entered_at_unix_ms: at,
                    peak_bytes: test_peak,
                    concurrent_tests,
                }),
                ..completed(peak, at)
            };
            observe_suite(
                db.clone(),
                suite.as_deref(),
                CellCommandClass::CargoTest,
                &fedora,
                &meta,
                CompletionKind::Succeeded,
                MachineAdmission::default(),
                CompletedSource::default(),
            )
            .await;
            observe_completed(
                db.clone(),
                Some(&id),
                CellCommandClass::CargoTest,
                &fedora,
                &meta,
                CompletionKind::Succeeded,
                CompletedSource::default(),
            )
            .await;
        }
        let demand = resolve_process_demand(
            db.clone(),
            Some(&id),
            suite.as_deref(),
            CellCommandClass::CargoTest,
            None,
            &fedora,
        )
        .await
        .demand
        .unwrap();
        assert_eq!(demand.peak_bytes, 10 * GIB);
        assert_eq!(demand.name.as_deref(), Some("rustc"));
        assert_eq!(demand.measured_on.as_deref(), Some("fedora:fedora"));
        let test_phase = |machine: &str| {
            let db = db.clone();
            let suite = suite.clone();
            let context = context(machine);
            async move {
                resolve_process_demand(
                    db,
                    None,
                    suite.as_deref(),
                    CellCommandClass::CargoTest,
                    None,
                    &context,
                )
                .await
                .test_phase
            }
        };
        assert_eq!(
            test_phase("fedora:fedora").await,
            Some(TestPhaseEvidence {
                peak_bytes: 4 * GIB,
                bytes_per_concurrent_test: 3 * GIB / 2,
            })
        );
        assert_eq!(
            test_phase("bbs:bbs").await,
            None,
            "a test phase measured on fedora does not speak for another machine"
        );
    }

    /// A tiered lane's never-seen identity is judged on its suite, measured
    /// on another machine of the same platform: the free kill every new
    /// identity used to get on each small machine.
    #[tokio::test]
    async fn a_never_seen_identity_inherits_its_suites_process() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("process-peak-suite.db").await);
        let fedora = context("fedora:fedora");
        let seen = identity("rust-tests-a");
        let suite = suite_key("cairn", Some(&seen), CellCommandClass::CargoTest);
        observe_suite(
            db.clone(),
            suite.as_deref(),
            CellCommandClass::CargoTest,
            &fedora,
            &completed(10 * GIB, 1),
            CompletionKind::Succeeded,
            MachineAdmission::default(),
            CompletedSource::default(),
        )
        .await;
        let unseen = identity("rust-tests-b");
        let demand = resolve_process_demand(
            db.clone(),
            Some(&unseen),
            suite.as_deref(),
            CellCommandClass::CargoTest,
            None,
            &context("bgsrv-ub-device:bgsrv-ub"),
        )
        .await
        .demand
        .unwrap();
        assert_eq!(demand.peak_bytes, 10 * GIB);
        assert_eq!(demand.basis, ProcessDemandBasis::ThisPlatform);
        // cairn/6312: another platform's compiler is borrowed rather than
        // leaving this one blind, and says where it came from.
        let mac = ProfileContext {
            os: "macos".into(),
            arch: "aarch64".into(),
            ..fedora
        };
        let borrowed = resolve_process_demand(
            db,
            Some(&unseen),
            suite.as_deref(),
            CellCommandClass::CargoTest,
            None,
            &mac,
        )
        .await
        .demand
        .expect("another platform's compiler stands in");
        assert_eq!(borrowed.peak_bytes, 10 * GIB);
        assert_eq!(
            borrowed.basis,
            ProcessDemandBasis::OtherPlatform {
                platform: "linux x86_64".into()
            }
        );
    }

    /// cairn/6312's order of evidence for a platform that has measured
    /// nothing: the identity's largest named peak on any other platform,
    /// then the project's largest rustc as a class prior, and only then
    /// nothing, said as such, and only for a Rust compile.
    #[tokio::test]
    async fn an_unmeasured_platform_borrows_then_falls_to_the_class_prior() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("process-peak-borrow.db").await);
        let ub = context("bgsrv-ub-device:bgsrv-ub");
        let spark = ProfileContext {
            arch: "aarch64".into(),
            ..context("bginf-sp1-device:bginf-sp1")
        };
        let compile = CommandResourceIdentity {
            suite: Some("workspace-compile".into()),
            ..identity("workspace-compile-a")
        };
        let compile_suite = suite_key("cairn", Some(&compile), CellCommandClass::CargoCheck);
        let resolve = |identity: CommandResourceIdentity, class| {
            let db = db.clone();
            let suite = suite_key("cairn", Some(&identity), class);
            let ub = ub.clone();
            async move {
                resolve_process_demand(db, Some(&identity), suite.as_deref(), class, None, &ub)
                    .await
            }
        };

        let nothing = resolve(compile.clone(), CellCommandClass::CargoCheck).await;
        assert_eq!(nothing.demand, None);
        assert!(
            nothing.unmeasured_compile,
            "a Rust compile measured nowhere"
        );
        let vitest = CommandResourceIdentity {
            suite: None,
            ..identity("vitest")
        };
        assert!(
            !resolve(vitest.clone(), CellCommandClass::Vitest)
                .await
                .unmeasured_compile,
            "only a Rust compile is owed a prior"
        );

        // Another suite of the project measured a rustc: the class prior.
        observe_suite(
            db.clone(),
            Some("cairn/rust-tests"),
            CellCommandClass::CargoTest,
            &ub,
            &completed(9 * GIB, 1),
            CompletionKind::Succeeded,
            MachineAdmission::default(),
            CompletedSource::default(),
        )
        .await;
        let prior = resolve(compile.clone(), CellCommandClass::CargoCheck)
            .await
            .demand
            .expect("the class prior");
        assert_eq!(prior.peak_bytes, 9 * GIB);
        assert_eq!(prior.suite.as_deref(), Some("rust-tests"));
        assert_eq!(
            prior.basis,
            ProcessDemandBasis::ClassPrior {
                platform: None,
                compiles: None
            }
        );
        assert_eq!(
            resolve(vitest, CellCommandClass::Vitest).await.demand,
            None,
            "a class prior is for Rust compiles"
        );

        // The work itself measured on aarch64 outranks any prior.
        for (id, peak) in [(&compile, 12 * GIB)] {
            observe_completed(
                db.clone(),
                Some(id),
                CellCommandClass::CargoTest,
                &spark,
                &completed(peak, 2),
                CompletionKind::Succeeded,
                CompletedSource::default(),
            )
            .await;
        }
        observe_suite(
            db.clone(),
            compile_suite.as_deref(),
            CellCommandClass::CargoTest,
            &spark,
            &completed(10 * GIB, 2),
            CompletionKind::Succeeded,
            MachineAdmission::default(),
            CompletedSource::default(),
        )
        .await;
        let borrowed = resolve(compile.clone(), CellCommandClass::CargoCheck)
            .await
            .demand
            .expect("borrowed from aarch64");
        assert_eq!(borrowed.peak_bytes, 12 * GIB, "the largest on any platform");
        assert_eq!(
            borrowed.measured_on.as_deref(),
            Some("bginf-sp1-device:bginf-sp1")
        );
        assert_eq!(
            borrowed.basis,
            ProcessDemandBasis::OtherPlatform {
                platform: "aarch64".into()
            }
        );

        // And a measurement on this platform outranks a larger one elsewhere.
        observe_suite(
            db.clone(),
            compile_suite.as_deref(),
            CellCommandClass::CargoTest,
            &context("bbs-device:bbs"),
            &completed(8 * GIB, 3),
            CompletionKind::Succeeded,
            MachineAdmission::default(),
            CompletedSource::default(),
        )
        .await;
        let here = resolve(compile, CellCommandClass::CargoCheck)
            .await
            .demand
            .unwrap();
        assert_eq!(here.peak_bytes, 8 * GIB);
        assert_eq!(here.basis, ProcessDemandBasis::ThisPlatform);
    }

    /// A command class spans unrelated commands, so its suite only stands
    /// in for an identity that has measured nothing.
    #[tokio::test]
    async fn a_class_suite_stands_in_only_for_an_unmeasured_identity() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("process-peak-class.db").await);
        let fedora = context("fedora:fedora");
        let class = suite_key("cairn", None, CellCommandClass::CargoTest);
        assert_eq!(suite_key("cairn", None, CellCommandClass::Other), None);
        observe_suite(
            db.clone(),
            class.as_deref(),
            CellCommandClass::CargoTest,
            &fedora,
            &completed(10 * GIB, 1),
            CompletionKind::Failed,
            MachineAdmission::default(),
            CompletedSource::default(),
        )
        .await;
        let stand_in = resolve_process_demand(
            db.clone(),
            None,
            class.as_deref(),
            CellCommandClass::CargoTest,
            None,
            &fedora,
        )
        .await
        .demand
        .expect("an unmeasured command's class speaks for it");
        assert_eq!(stand_in.peak_bytes, 10 * GIB);
        assert_eq!(
            stand_in.basis,
            ProcessDemandBasis::ClassPrior {
                platform: None,
                compiles: None
            },
            "a class's peak is not a measurement of this command"
        );
        let windows = ProfileContext {
            os: "windows".into(),
            ..context("bgsrv-win-device:bgsrv-win")
        };
        let borrowed = resolve_process_demand(
            db.clone(),
            None,
            class.as_deref(),
            CellCommandClass::CargoTest,
            None,
            &windows,
        )
        .await
        .demand
        .expect("another platform's class peak stands in");
        assert_eq!(
            borrowed.basis,
            ProcessDemandBasis::ClassPrior {
                platform: Some("linux x86_64".into()),
                compiles: None,
            }
        );
        let small = CommandResourceIdentity {
            suite: None,
            ..identity("cargo-test-p-small")
        };
        observe_completed(
            db.clone(),
            Some(&small),
            CellCommandClass::CargoTest,
            &fedora,
            &completed(GIB, 2),
            CompletionKind::Succeeded,
            CompletedSource::default(),
        )
        .await;
        assert_eq!(
            resolve_process_demand(
                db,
                Some(&small),
                class.as_deref(),
                CellCommandClass::CargoTest,
                None,
                &fedora,
            )
            .await
            .demand
            .map(|demand| demand.peak_bytes),
            Some(GIB)
        );
    }

    /// cairn/8582: an unmeasured ad hoc compile proved narrow stands on what
    /// narrow compiles measured, never on cairn-core's rustc once one has; a
    /// compile not proved narrow keeps the heavy class; and a command that
    /// measured itself ignores both.
    #[tokio::test]
    async fn an_unmeasured_narrow_compile_stands_on_narrow_compiles() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("process-peak-narrow.db").await);
        let fedora = context("fedora:fedora");
        let class = CellCommandClass::CargoTest;
        let heavy_suite = suite_key("cairn", None, class).unwrap();
        let narrow_suite = narrow_class_suite_key("cairn", class);
        assert_eq!(narrow_suite, "cairn/class:cargoTest:narrow");
        let observe = |suite: String, peak: u64| {
            let (db, fedora) = (db.clone(), fedora.clone());
            async move {
                observe_suite(
                    db,
                    Some(&suite),
                    class,
                    &fedora,
                    &completed(peak, 1),
                    CompletionKind::Succeeded,
                    MachineAdmission::default(),
                    CompletedSource::default(),
                )
                .await;
            }
        };
        let resolve = |command: &str, suite: String| {
            let (db, fedora) = (db.clone(), fedora.clone());
            let identity = ad_hoc_identity("cairn", command, class).unwrap();
            async move {
                let demand =
                    resolve_process_demand(db, Some(&identity), Some(&suite), class, None, &fedora)
                        .await
                        .demand
                        .expect("a compile is priced on something");
                (demand.peak_bytes, demand.suite, demand.basis)
            }
        };
        let prior = ProcessDemandBasis::ClassPrior {
            platform: None,
            compiles: None,
        };
        observe(heavy_suite.clone(), 30 * GIB).await;

        // No narrow compile has measured anything: the heavy prior stands.
        assert_eq!(
            resolve("cargo test -p cairn-common", narrow_suite.clone()).await,
            (30 * GIB, Some("class:cargoTest".into()), prior.clone())
        );

        // The configured check's narrow half measured: that is the prior.
        observe("cairn/rust-tests:narrow".into(), 5 * GIB).await;
        assert_eq!(
            resolve(
                "bun run test:rust -p cairn-config --test x",
                narrow_suite.clone()
            )
            .await,
            (5 * GIB, Some("rust-tests:narrow".into()), prior.clone())
        );
        // A build and a test share the compile fallback, not their identity.
        assert_eq!(
            resolve("cargo build -p cairn-common", narrow_suite.clone()).await,
            (5 * GIB, Some("rust-tests:narrow".into()), prior.clone())
        );
        assert_ne!(
            ad_hoc_identity("cairn", "cargo build -p cairn-common", class),
            ad_hoc_identity(
                "cairn",
                "cargo build -p cairn-common && bun run build",
                class
            )
        );
        // Not proved narrow: cairn-core's figure.
        assert_eq!(
            resolve("cargo test -p cairn-core", heavy_suite.clone())
                .await
                .0,
            30 * GIB
        );

        for command in [
            "cd src-tauri && cargo test -p cairn-common",
            "CARGO_BUILD_JOBS=4 bun run test:rust -p cairn-config -E 'test(foo)'",
        ] {
            assert_eq!(resolve(command, narrow_suite.clone()).await.0, 5 * GIB);
        }
        assert_eq!(
            resolve("cargo test --workspace", heavy_suite.clone())
                .await
                .0,
            30 * GIB
        );

        // A larger narrow compile raises the narrow prior, never past it.
        observe(narrow_suite.clone(), 6 * GIB).await;
        assert_eq!(
            resolve("cargo test -p cairn-common", narrow_suite.clone())
                .await
                .0,
            6 * GIB
        );

        // Measured once, the command speaks for itself.
        observe_completed(
            db.clone(),
            Some(&ad_hoc_identity("cairn", "cargo test -p cairn-common", class).unwrap()),
            CellCommandClass::CargoTest,
            &fedora,
            &completed(GIB, 2),
            CompletionKind::Succeeded,
            CompletedSource::default(),
        )
        .await;
        assert_eq!(
            resolve("cargo test -p cairn-common", narrow_suite).await,
            (GIB, None, ProcessDemandBasis::ThisPlatform)
        );
    }

    /// An ad-hoc Rust compile is keyed by what it compiles: its test binary's
    /// arguments and its spacing do not move it, its packages and its project
    /// do. Any classified command is minted one, since its class suite would
    /// otherwise stand in for it; an unclassified command is not.
    #[test]
    fn an_ad_hoc_compile_is_its_command_without_its_test_arguments() {
        let key = |project: &str, command: &str| {
            ad_hoc_identity(project, command, CellCommandClass::CargoTest).map(|id| id.key)
        };
        let codec = key("cairn", "cargo test -p cairn-codec --lib -- a::b");
        assert!(codec.is_some());
        assert_eq!(
            codec,
            key("cairn", "cargo  test -p cairn-codec --lib -- c::d --exact")
        );
        assert_eq!(codec, key("cairn", "cargo test -p cairn-codec --lib"));
        assert_ne!(
            codec,
            key("cairn", "cargo test -p cairn-core --lib -- a::b")
        );
        assert_ne!(
            codec,
            key("other", "cargo test -p cairn-codec --lib -- a::b")
        );
        assert_ne!(
            key("cairn", "bun run test:rust -p cairn-codec -- a::b"),
            key("cairn", "bun run test:rust -p cairn-codec -- c::d"),
            "only a plain cargo invocation's `--` is known to start test arguments"
        );
        ad_hoc_identity("cairn", "cargo check -p x", CellCommandClass::CargoCheck)
            .expect("a compile is minted one");
        ad_hoc_identity("cairn", "bunx vitest run", CellCommandClass::Vitest)
            .expect("a classified command is minted one");
        assert_eq!(
            ad_hoc_identity("cairn", "ls -la", CellCommandClass::Other),
            None
        );
    }

    /// A compound shell line is not the plain cargo command it starts with,
    /// whichever is measured first: the small one's number never prices the
    /// unmeasured compound line, and the compound line's large one never
    /// raises the small one.
    #[tokio::test]
    async fn a_compound_shell_line_is_not_the_cargo_command_it_starts_with() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("process-peak-compound.db").await);
        let fedora = context("fedora:fedora");
        let class = suite_key("cairn", None, CellCommandClass::CargoTest);
        observe_suite(
            db.clone(),
            class.as_deref(),
            CellCommandClass::CargoTest,
            &fedora,
            &completed(30 * GIB, 1),
            CompletionKind::Failed,
            MachineAdmission::default(),
            CompletedSource::default(),
        )
        .await;
        let mint =
            |command| ad_hoc_identity("cairn", command, CellCommandClass::CargoTest).unwrap();
        let resolve = |identity: CommandResourceIdentity| {
            let (db, class, fedora) = (db.clone(), class.clone(), fedora.clone());
            async move {
                resolve_process_demand(
                    db,
                    Some(&identity),
                    class.as_deref(),
                    CellCommandClass::CargoTest,
                    None,
                    &fedora,
                )
                .await
                .demand
                .unwrap()
            }
        };
        let observe = |identity: CommandResourceIdentity, peak| {
            let (db, fedora) = (db.clone(), fedora.clone());
            async move {
                observe_completed(
                    db,
                    Some(&identity),
                    CellCommandClass::CargoTest,
                    &fedora,
                    &completed(peak, 2),
                    CompletionKind::Succeeded,
                    CompletedSource::default(),
                )
                .await;
            }
        };

        // The small command measured first.
        let small = mint("cargo test -p cairn-codec --lib -- a");
        let compound =
            mint("cargo test -p cairn-codec --lib -- a && cargo test -p cairn-core --lib");
        observe(small.clone(), 2 * GIB / 5).await;
        let unmeasured = resolve(compound).await;
        assert_eq!(
            (unmeasured.peak_bytes, unmeasured.basis),
            (
                30 * GIB,
                ProcessDemandBasis::ClassPrior {
                    platform: None,
                    compiles: None
                }
            ),
            "the compound line stands on its class, not on the small command"
        );

        // The compound line measured first.
        let compound = mint("cargo test -p cairn-db --lib -- b; cargo test -p cairn-core --lib");
        let small = mint("cargo test -p cairn-db --lib -- b");
        observe(compound, 28 * GIB).await;
        observe(small.clone(), GIB / 2).await;
        assert_eq!(
            resolve(small).await.peak_bytes,
            GIB / 2,
            "the small command keeps its own number"
        );
    }

    /// A command measured once on Linux speaks for itself on Windows, where
    /// its class has a far larger peak: the class only stands in for a
    /// command measured nowhere.
    #[tokio::test]
    async fn a_command_measured_on_linux_speaks_for_itself_on_windows() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("process-peak-ad-hoc.db").await);
        let fedora = context("fedora:fedora");
        let windows = ProfileContext {
            os: "windows".into(),
            ..context("bgsrv-win-device:bgsrv-win")
        };
        let class = suite_key("cairn", None, CellCommandClass::CargoTest);
        observe_suite(
            db.clone(),
            class.as_deref(),
            CellCommandClass::CargoTest,
            &windows,
            &completed(30 * GIB, 1),
            CompletionKind::Succeeded,
            MachineAdmission::default(),
            CompletedSource::default(),
        )
        .await;
        let small = ad_hoc_identity(
            "cairn",
            "cargo test -p cairn-codec --lib",
            CellCommandClass::CargoTest,
        )
        .unwrap();
        let suite = suite_key("cairn", Some(&small), CellCommandClass::CargoTest);
        assert_eq!(suite, class, "an ad-hoc identity's suite is its class");
        observe_completed(
            db.clone(),
            Some(&small),
            CellCommandClass::CargoTest,
            &fedora,
            &completed(2 * GIB / 5, 2),
            CompletionKind::Succeeded,
            CompletedSource::default(),
        )
        .await;
        let demand = resolve_process_demand(
            db,
            Some(&small),
            suite.as_deref(),
            CellCommandClass::CargoTest,
            None,
            &windows,
        )
        .await
        .demand
        .expect("measured on Linux");
        assert_eq!(demand.peak_bytes, 2 * GIB / 5);
        assert_eq!(
            demand.basis,
            ProcessDemandBasis::OtherPlatform {
                platform: "linux x86_64".into()
            }
        );
    }

    /// A kill while the victim ran alone teaches the suite its victim's size
    /// and counts against this machine at its total; a kill at another total
    /// starts the count again.
    #[tokio::test]
    async fn kills_are_counted_per_machine_total() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("process-peak-kills.db").await);
        let ub = context("bgsrv-ub-device:bgsrv-ub");
        let id = identity("rust-tests-a");
        let suite = suite_key("cairn", Some(&id), CellCommandClass::CargoTest);
        let total = 13_000_000_000;
        let kill = |victim, total, at| {
            let mut meta = oom_killed_for_test(victim, Some(total), 0, at);
            if let Some(CommandStop::OomKilled { process_name, .. }) = &mut meta.stop {
                *process_name = Some("rustc".into());
            }
            meta
        };
        for at in [1, 2] {
            observe_suite(
                db.clone(),
                suite.as_deref(),
                CellCommandClass::CargoTest,
                &ub,
                &kill(3 * GIB, total, at),
                CompletionKind::Failed,
                MachineAdmission::default(),
                CompletedSource::default(),
            )
            .await;
        }
        let demand = resolve_process_demand(
            db.clone(),
            Some(&id),
            suite.as_deref(),
            CellCommandClass::CargoTest,
            None,
            &ub,
        )
        .await
        .demand
        .unwrap();
        let counted = |demand: &ProcessDemand| {
            demand
                .kills_here
                .as_ref()
                .map(|kills| (kills.alone, kills.machine_total_bytes))
        };
        assert_eq!(counted(&demand), Some((2, total)));
        assert_eq!(demand.peak_bytes, 3 * GIB);
        observe_suite(
            db.clone(),
            suite.as_deref(),
            CellCommandClass::CargoTest,
            &ub,
            &kill(GIB, 2 * total, 3),
            CompletionKind::Failed,
            MachineAdmission::default(),
            CompletedSource::default(),
        )
        .await;
        let demand = resolve_process_demand(
            db,
            Some(&id),
            suite.as_deref(),
            CellCommandClass::CargoTest,
            None,
            &ub,
        )
        .await
        .demand
        .unwrap();
        assert_eq!(counted(&demand), Some((1, 2 * total)));
        assert_eq!(demand.peak_bytes, 3 * GIB, "the largest victim stands");
    }

    /// A kill of `victim` bytes at `at`, with `co_resident` compile commands
    /// beside it at its start.
    fn rustc_killed(victim: u64, total: u64, co_resident: u32, at: u64) -> CellExecutionMeta {
        let mut meta = oom_killed_for_test(victim, Some(total), co_resident, at);
        if let Some(CommandStop::OomKilled { process_name, .. }) = &mut meta.stop {
            *process_name = Some("rustc".into());
        }
        meta
    }

    async fn kills_on(
        db: Arc<LocalDb>,
        suite: &str,
        context: &ProfileContext,
    ) -> Option<SuiteKills> {
        resolve_process_demand(
            db,
            None,
            Some(suite),
            CellCommandClass::CargoTest,
            None,
            context,
        )
        .await
        .demand
        .and_then(|demand| demand.kills_here)
    }

    /// cairn/6496: a kill while other commands shared the machine is
    /// recorded apart from the alone kills, with the most commands beside a
    /// victim and the brake state at the latest; it never joins the count
    /// that ends fit. A later successful run of the suite here clears both.
    #[tokio::test]
    async fn crowded_kills_are_kept_apart_and_a_clean_run_clears_every_kill() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("suite-kills-crowded.db").await);
        let sp1 = context("bginf-sp1-device:bginf-sp1");
        let suite = "cairn/rust-tests";
        let total = 130_663_231_488;
        let observe = |meta: CellExecutionMeta, kind, memory_brake| {
            let db = db.clone();
            let sp1 = sp1.clone();
            async move {
                observe_suite(
                    db,
                    Some(suite),
                    CellCommandClass::CargoTest,
                    &sp1,
                    &meta,
                    kind,
                    MachineAdmission {
                        memory_brake,
                        batch_siblings: 0,
                    },
                    CompletedSource::default(),
                )
                .await
            }
        };
        // A representative success may arrive before an older kill report.
        let representative = |at| CellExecutionMeta {
            build_job_processes: Some(BuildJobProcesses {
                processes: 8,
                largest_bytes: GIB,
                typical_bytes: GIB / 2,
            }),
            ..completed(GIB, at)
        };
        observe(representative(5), CompletionKind::Succeeded, true).await;
        observe(rustc_killed(GIB, total, 0, 4), CompletionKind::Failed, true).await;
        assert_eq!(
            kills_on(db.clone(), suite, &sp1).await,
            None,
            "a clean-first watermark suppresses old kill policy"
        );
        for (co_resident, at) in [(18, 10), (6, 20)] {
            observe(
                rustc_killed(20 * GIB, total, co_resident, at),
                CompletionKind::Failed,
                false,
            )
            .await;
        }
        observe(completed(GIB, 25), CompletionKind::Succeeded, true).await;
        assert!(
            kills_on(db.clone(), suite, &sp1).await.is_some(),
            "a warm success without census does not release policy"
        );
        observe(
            rustc_killed(19 * GIB, total, 0, 30),
            CompletionKind::Failed,
            true,
        )
        .await;
        let kills = kills_on(db.clone(), suite, &sp1).await.expect("kills here");
        assert_eq!(kills.alone, 1, "only the alone kill counts");
        assert_eq!(kills.memory_brake, Some(true));
        assert_eq!(
            kills.crowded,
            Some(CrowdedKills {
                count: 2,
                most_co_resident: Some(18),
                memory_brake: false,
                last_killed_at_unix_ms: 20,
            })
        );

        observe(
            CellExecutionMeta {
                stop: None,
                build_job_processes: Some(BuildJobProcesses {
                    processes: 8,
                    largest_bytes: 21 * GIB,
                    typical_bytes: GIB,
                }),
                peak_process: Some(cairn_common::executor_protocol::PeakProcess {
                    bytes: 21 * GIB,
                    name: Some("rustc".into()),
                }),
                ..oom_killed_for_test(GIB, None, 0, 40)
            },
            CompletionKind::Succeeded,
            true,
        )
        .await;
        assert_eq!(kills_on(db.clone(), suite, &sp1).await, None);
        observe(
            rustc_killed(20 * GIB, total, 0, 35),
            CompletionKind::Failed,
            true,
        )
        .await;
        assert_eq!(
            kills_on(db.clone(), suite, &sp1).await,
            None,
            "late kill cannot resurrect a released generation"
        );
        let peak = resolve_process_demand(
            db,
            None,
            Some(suite),
            CellCommandClass::CargoTest,
            None,
            &sp1,
        )
        .await
        .demand
        .map(|demand| demand.peak_bytes);
        assert_eq!(
            peak,
            Some(21 * GIB),
            "the peak is rise-only; only the kills clear"
        );
    }

    #[tokio::test]
    async fn clean_release_requires_a_census_only_for_compile_classes() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("suite-clean-classes.db").await);
        let host = context("device:executor");
        for class in [CellCommandClass::CargoCheck, CellCommandClass::Vitest] {
            let suite = format!("cairn/{}", class.as_str());
            let observe = |meta: CellExecutionMeta, kind| {
                let db = db.clone();
                let host = host.clone();
                let suite = suite.clone();
                async move {
                    observe_suite(
                        db,
                        Some(&suite),
                        class,
                        &host,
                        &meta,
                        kind,
                        MachineAdmission::default(),
                        CompletedSource::default(),
                    )
                    .await;
                }
            };
            // No measurement exists yet, but the clean watermark must survive
            // a delayed kill report for noncompile work.
            let mut clean = completed(GIB, 5);
            clean.peak_process = None;
            observe(clean.clone(), CompletionKind::Succeeded).await;
            observe(rustc_killed(GIB, 16 * GIB, 0, 4), CompletionKind::Failed).await;
            assert_eq!(
                kills_on(db.clone(), &suite, &host).await.is_some(),
                class.is_compile_class(),
            );
            observe(rustc_killed(GIB, 16 * GIB, 0, 10), CompletionKind::Failed).await;
            clean.finished_at_unix_ms = 20;
            observe(clean.clone(), CompletionKind::SelectedNothing).await;
            assert!(kills_on(db.clone(), &suite, &host).await.is_some());
            observe(clean.clone(), CompletionKind::Succeeded).await;
            assert_eq!(
                kills_on(db.clone(), &suite, &host).await.is_some(),
                class.is_compile_class(),
            );
            clean.finished_at_unix_ms = 30;
            clean.build_job_processes = Some(BuildJobProcesses {
                processes: 8,
                largest_bytes: GIB,
                typical_bytes: GIB / 2,
            });
            observe(clean, CompletionKind::Succeeded).await;
            assert!(kills_on(db.clone(), &suite, &host).await.is_none());
        }
    }

    /// Batch siblings share the machine though the load at the start does
    /// not show them, so a kill beside them is crowded.
    #[tokio::test]
    async fn a_kill_beside_batch_siblings_is_crowded() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("suite-kills-siblings.db").await);
        let ub = context("bgsrv-ub-device:bgsrv-ub");
        observe_suite(
            db.clone(),
            Some("cairn/rust-tests"),
            CellCommandClass::CargoTest,
            &ub,
            &rustc_killed(3 * GIB, 13_000_000_000, 0, 1),
            CompletionKind::Failed,
            MachineAdmission {
                memory_brake: true,
                batch_siblings: 2,
            },
            CompletedSource::default(),
        )
        .await;
        let kills = kills_on(db, "cairn/rust-tests", &ub).await.unwrap();
        assert_eq!(kills.alone, 0);
        assert_eq!(kills.crowded.unwrap().most_co_resident, Some(2));
    }

    /// An alone kill under another brake state than the count's starts the
    /// count again, and a row counted before the ledger stamped a brake state
    /// reads with none.
    #[tokio::test]
    async fn alone_kills_count_only_under_the_brake_state_they_happened_in() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("suite-kills-brake.db").await);
        let ub = context("bgsrv-ub-device:bgsrv-ub");
        let total = 13_000_000_000;
        for (memory_brake, at) in [(false, 1), (false, 2), (true, 3)] {
            observe_suite(
                db.clone(),
                Some("cairn/rust-tests"),
                CellCommandClass::CargoTest,
                &ub,
                &rustc_killed(3 * GIB, total, 0, at),
                CompletionKind::Failed,
                MachineAdmission {
                    memory_brake,
                    batch_siblings: 0,
                },
                CompletedSource::default(),
            )
            .await;
        }
        let kills = kills_on(db.clone(), "cairn/rust-tests", &ub).await.unwrap();
        assert_eq!((kills.alone, kills.memory_brake), (1, Some(true)));

        // A row the ledger counted before it recorded admission.
        drop(Writing::of(&db));
        db.execute(
            "INSERT INTO suite_memory_evidence (suite_key, executor_class, os, arch, oom_kill_count, oom_machine_total_bytes, updated_at_unix_ms)
             VALUES ('cairn/class:cargoTest', ?1, ?2, ?3, 3, ?4, 1)",
            (
                ub.executor_class.clone(),
                ub.os.clone(),
                ub.arch.clone(),
                total as i64,
            ),
        )
        .await
        .unwrap();
        let legacy = kills_on(db, "cairn/class:cargoTest", &ub).await.unwrap();
        assert_eq!((legacy.alone, legacy.memory_brake), (3, None));
    }

    /// The operator's `repaired` forgets every kill the machine holds, in
    /// any device context, and no other machine's.
    #[tokio::test]
    async fn repaired_forgets_the_machines_kills_and_only_its() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("suite-kills-repaired.db").await);
        let sp1 = context("bginf-sp1-device:bginf-sp1");
        let sp2 = context("bginf-sp2-device:bginf-sp2");
        for machine in [&sp1, &sp2] {
            for at in [1, 2] {
                observe_suite(
                    db.clone(),
                    Some("cairn/rust-tests"),
                    CellCommandClass::CargoTest,
                    machine,
                    &rustc_killed(3 * GIB, 130_000_000_000, 0, at),
                    CompletionKind::Failed,
                    MachineAdmission::default(),
                    CompletedSource::default(),
                )
                .await;
            }
        }
        assert_eq!(forget_kills_on(&db, "bginf-sp1").await.unwrap(), 1);
        assert_eq!(kills_on(db.clone(), "cairn/rust-tests", &sp1).await, None);
        assert_eq!(
            kills_on(db, "cairn/rust-tests", &sp2)
                .await
                .map(|kills| kills.alone),
            Some(2)
        );
    }

    /// cairn/6310's specimen: the macOS sampler names no process, so the
    /// 15.6 GiB it recorded for a whole suite is the tree's, and it is never
    /// a single-process demand, from the identity's row or the suite's. The
    /// same holds for an unnamed peak on Linux: the rule is about the
    /// measurement, not the platform.
    #[tokio::test]
    #[allow(clippy::single_element_loop)]
    async fn an_unnamed_peak_is_unattributed_never_a_single_process() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("process-peak-unnamed.db").await);
        let peak = 16_751_935_488;
        let unnamed = CellExecutionMeta {
            peak_process: Some(PeakProcess {
                bytes: peak,
                name: None,
            }),
            ..completed(peak, 1)
        };
        for host in [context("fedora:fedora")] {
            let id = identity("rust-tests-whole");
            let suite = suite_key("cairn", Some(&id), CellCommandClass::CargoTest);
            observe_suite(
                db.clone(),
                suite.as_deref(),
                CellCommandClass::CargoTest,
                &host,
                &unnamed,
                CompletionKind::Succeeded,
                MachineAdmission::default(),
                CompletedSource::default(),
            )
            .await;
            observe_completed(
                db.clone(),
                Some(&id),
                CellCommandClass::CargoTest,
                &host,
                &unnamed,
                CompletionKind::Succeeded,
                CompletedSource::default(),
            )
            .await;
            let evidence = resolve_process_demand(
                db.clone(),
                Some(&id),
                suite.as_deref(),
                CellCommandClass::CargoTest,
                None,
                &host,
            )
            .await;
            assert_eq!(evidence.demand, None, "{}: no single process", host.os);
            let tree = evidence.unattributed.expect("the tree's peak is kept");
            assert_eq!(tree.peak_bytes, peak);
            assert_eq!(
                tree.measured_on.as_deref(),
                Some(host.executor_class.as_str())
            );
        }
    }

    const DAY_MS: u64 = 86_400_000;

    /// A completion that compiled its whole work in a fresh cell.
    fn from_nothing(peak: u64, at: u64) -> CellExecutionMeta {
        CellExecutionMeta {
            warmth: Some(ExecutionWarmth::Cold),
            build_job_processes: Some(BuildJobProcesses {
                processes: 40,
                largest_bytes: peak,
                typical_bytes: GIB,
            }),
            ..completed(peak, at)
        }
    }

    /// A warm completion that compiled its whole work: its job census clears
    /// the floor.
    fn warm_compile(peak: u64, at: u64) -> CellExecutionMeta {
        CellExecutionMeta {
            warmth: Some(ExecutionWarmth::PreparedWarmSlot),
            ..from_nothing(peak, at)
        }
    }

    /// A warm completion that rebuilt a crate or two: its job census falls
    /// short of the floor.
    fn warm_no_op(peak: u64, at: u64) -> CellExecutionMeta {
        CellExecutionMeta {
            build_job_processes: Some(BuildJobProcesses {
                processes: BuildJobProcesses::TYPICAL_FROM_PROCESSES - 1,
                largest_bytes: peak,
                typical_bytes: GIB,
            }),
            ..warm_compile(peak, at)
        }
    }

    fn dated(committed_at_unix_ms: u64) -> CompletedSource {
        CompletedSource {
            committed_at_unix_ms: Some(committed_at_unix_ms),
            began_on_the_cell: true,
        }
    }

    /// Teach one completion to the suite and the identity, as dispatch does.
    async fn learn(
        db: &Arc<LocalDb>,
        machine: &ProfileContext,
        id: &CommandResourceIdentity,
        meta: &CellExecutionMeta,
        source: CompletedSource,
    ) {
        learn_as(db, machine, id, CellCommandClass::CargoTest, meta, source).await;
    }

    async fn learn_as(
        db: &Arc<LocalDb>,
        machine: &ProfileContext,
        id: &CommandResourceIdentity,
        class: CellCommandClass,
        meta: &CellExecutionMeta,
        source: CompletedSource,
    ) {
        let suite = suite_key("cairn", Some(id), class);
        observe_suite(
            db.clone(),
            suite.as_deref(),
            class,
            machine,
            meta,
            CompletionKind::Succeeded,
            MachineAdmission::default(),
            source,
        )
        .await;
        observe_completed(
            db.clone(),
            Some(id),
            class,
            machine,
            meta,
            CompletionKind::Succeeded,
            source,
        )
        .await;
    }

    /// The single process placement judges `id` on, on `machine`.
    async fn judged_on(
        db: &Arc<LocalDb>,
        machine: &ProfileContext,
        id: &CommandResourceIdentity,
    ) -> u64 {
        let suite = suite_key("cairn", Some(id), CellCommandClass::CargoTest);
        resolve_process_demand(
            db.clone(),
            Some(id),
            suite.as_deref(),
            CellCommandClass::CargoTest,
            None,
            machine,
        )
        .await
        .demand
        .unwrap()
        .peak_bytes
    }

    fn reading(bytes: u64, tree_at: Option<u64>, built_from_nothing: bool) -> PeakReading {
        PeakReading {
            bytes,
            name: Some("rustc".into()),
            tree_committed_at_unix_ms: tree_at,
            built_from_nothing,
            compiled: built_from_nothing,
            finished_at_unix_ms: 0,
            killed: false,
        }
    }

    /// A smaller reading on source newer than [`standing_at_30`]'s, finished
    /// at `finished`.
    fn whole(bytes: u64, finished: u64, built_from_nothing: bool, compiled: bool) -> PeakReading {
        PeakReading {
            bytes,
            name: Some("rustc".into()),
            tree_committed_at_unix_ms: Some(DAY_MS + finished),
            built_from_nothing,
            compiled,
            finished_at_unix_ms: finished,
            killed: false,
        }
    }

    fn standing_at_30() -> PlatformPeak {
        PlatformPeak {
            standing: Some(30 * GIB),
            standing_tree_at: Some(DAY_MS),
            ..PlatformPeak::default()
        }
    }

    /// Step each reading in turn from [`standing_at_30`], folding a smaller
    /// one in as `fold_process_peak` does, and return the step that
    /// superseded the figure, or the last one.
    fn last_step(readings: impl IntoIterator<Item = PeakReading>, streak: bool) -> PeakStep {
        let mut held = standing_at_30();
        let mut step = PeakStep::Unrelated;
        for reading in readings {
            step = held.step(&reading, streak);
            match step {
                PeakStep::Lower { counts, compiled } => held.fold(PlatformPeak {
                    from_nothing: u32::from(counts),
                    compiled: u32::from(compiled),
                    since: compiled.then_some(reading.finished_at_unix_ms),
                    lower: Some((reading.bytes, reading.name.clone())),
                    lower_tree_at: reading.tree_committed_at_unix_ms,
                    ..PlatformPeak::default()
                }),
                PeakStep::Superseded { .. } => break,
                _ => {}
            }
        }
        step
    }

    /// cairn/9271: a figure nothing re-reached for a week falls to the
    /// largest reading of that week once enough whole compiles, one built
    /// from nothing, reported less, whether or not the streak applies. The
    /// largest may be a warm reading that rebuilt the largest unit.
    #[test]
    fn a_figure_ages_out_after_a_week_of_whole_compiles_with_one_from_nothing() {
        let base = 10 * DAY_MS;
        let n = u64::from(PEAK_AGED_AFTER_COMPILES);
        let span = 8 * DAY_MS / (n - 1);
        let readings = || {
            [
                whole(22 * GIB, base, false, true),
                whole(20 * GIB, base + span, true, true),
            ]
            .into_iter()
            .chain((2..n).map(move |k| whole(18 * GIB, base + k * span, false, true)))
        };
        for streak in [true, false] {
            assert_eq!(
                last_step(readings(), streak),
                PeakStep::Superseded {
                    bytes: 22 * GIB,
                    name: Some("rustc".into()),
                    tree_at: DAY_MS + base + (n - 1) * span,
                    by: Supersession::Aged,
                },
                "streak applies: {streak}"
            );
        }
    }

    /// Each of age's three terms is needed: a week, ten whole compiles, and
    /// one of them built from nothing. Warm runs below the job census never
    /// count, however many there are and however long they span.
    #[test]
    fn aging_needs_a_week_ten_whole_compiles_and_one_from_nothing() {
        let base = 10 * DAY_MS;
        let n = u64::from(PEAK_AGED_AFTER_COMPILES);
        let over = |days: u64, from_nothing_at: Option<u64>| {
            (0..n).map(move |k| {
                whole(
                    20 * GIB,
                    base + k * days * DAY_MS / (n - 1),
                    Some(k) == from_nothing_at,
                    true,
                )
            })
        };
        assert!(matches!(
            last_step(over(8, Some(0)), false),
            PeakStep::Superseded { .. }
        ));
        assert!(
            matches!(last_step(over(6, Some(0)), false), PeakStep::Lower { .. }),
            "ten whole compiles inside a week age nothing"
        );
        assert!(
            matches!(last_step(over(8, None), false), PeakStep::Lower { .. }),
            "a week of warm compiles with none built from nothing ages nothing"
        );
        assert!(
            matches!(
                last_step(over(8, None).take(n as usize - 1), false),
                PeakStep::Lower { .. }
            ),
            "nine whole compiles age nothing"
        );
        let no_ops = (0..200u64).map(|k| {
            let cold = k % 50 == 0;
            whole(20 * GIB, base + k * 30 * DAY_MS / 199, cold, cold)
        });
        assert!(
            matches!(last_step(no_ops, false), PeakStep::Lower { .. }),
            "a month of warm no-ops beside a few runs built from nothing ages nothing"
        );

        // A reading that compiled nothing neither finishes the week nor
        // starts it.
        let no_op = |finished| whole(20 * GIB, finished, false, false);
        let early = over(1, Some(0)).chain([no_op(base + 8 * DAY_MS)]);
        assert!(
            matches!(last_step(early, false), PeakStep::Lower { .. }),
            "ten whole compiles in a day, then a no-op a week later"
        );
        let late = [no_op(base)]
            .into_iter()
            .chain(over(1, Some(0)).map(|reading| PeakReading {
                finished_at_unix_ms: reading.finished_at_unix_ms + 8 * DAY_MS,
                ..reading
            }));
        assert!(
            matches!(last_step(late, false), PeakStep::Lower { .. }),
            "a no-op, then ten whole compiles in a day a week later"
        );
    }

    /// cairn/6262: the rule on its own. A reading at least the standing
    /// figure raises it; a smaller one says nothing unless its source is
    /// newer than the figure's; a warm one on newer source folds into the
    /// streak without counting; the streak completes on the
    /// `PEAK_SUPERSEDED_AFTER`th run built from nothing, at the largest
    /// reading the streak saw.
    #[test]
    fn a_peak_is_superseded_only_by_enough_runs_built_from_nothing_on_newer_source() {
        let held = PlatformPeak {
            standing: Some(10 * GIB),
            standing_tree_at: Some(DAY_MS),
            ..PlatformPeak::default()
        };
        assert_eq!(
            held.step(&reading(4 * GIB, None, true), true),
            PeakStep::Unrelated,
            "an undated run says nothing about newer source"
        );
        assert_eq!(
            held.step(&reading(4 * GIB, Some(DAY_MS), true), true),
            PeakStep::Unrelated,
            "the figure's own source is not newer than itself"
        );
        let almost = PlatformPeak {
            from_nothing: PEAK_SUPERSEDED_AFTER - 1,
            lower: Some((5 * GIB, Some("rustc".into()))),
            lower_tree_at: Some(3 * DAY_MS),
            ..held.clone()
        };
        // An unknown standing source (a figure learned before sources were
        // dated) is older than any dated one.
        let undated = PlatformPeak {
            standing_tree_at: None,
            ..almost
        };
        assert!(matches!(
            undated.step(&reading(4 * GIB, Some(1), true), true),
            PeakStep::Superseded { .. }
        ));
    }

    /// What counts as built from nothing: a fresh, unprepared cell that ran
    /// its compile to the end with enough build jobs, and only for a command
    /// that began on that cell.
    #[test]
    fn only_a_whole_compile_on_a_fresh_cell_is_built_from_nothing() {
        use cairn_common::executor_protocol::CellOrigin;
        let cold = from_nothing(4 * GIB, 1);
        let built_as = |class, meta: &CellExecutionMeta, kind, source| {
            PeakSource::of(meta, class, kind, source).built_from_nothing
        };
        let built = |meta: &CellExecutionMeta, kind, source| {
            built_as(CellCommandClass::CargoTest, meta, kind, source)
        };
        assert!(built(&cold, CompletionKind::Succeeded, dated(1)));
        assert!(
            !built(
                &cold,
                CompletionKind::Succeeded,
                CompletedSource {
                    began_on_the_cell: false,
                    ..dated(1)
                }
            ),
            "a later batch item began on what the first built"
        );
        assert!(
            !built(&cold, CompletionKind::Failed, dated(1)),
            "a failure before its tests may have stopped short of the largest unit"
        );
        let tested = CellExecutionMeta {
            test_phase: Some(TestPhaseMeasurement {
                entered_at_unix_ms: 1,
                peak_bytes: GIB,
                concurrent_tests: 1,
            }),
            ..cold.clone()
        };
        assert!(
            built(&tested, CompletionKind::Failed, dated(1)),
            "a lane whose tests failed compiled everything first"
        );
        let warm = CellExecutionMeta {
            warmth: Some(ExecutionWarmth::PreparedWarmSlot),
            ..cold.clone()
        };
        assert!(!built(&warm, CompletionKind::Succeeded, dated(1)));
        let cloned = CellExecutionMeta {
            cell_origin: Some(CellOrigin {
                cell_id: "slot-7".into(),
                provenance: CellProvenance::Seeded {
                    seed: CellSeed::Clone {
                        source_cell_id: "slot-3".into(),
                        source_holder: None,
                        source_commit: "abc".into(),
                        distance: None,
                        cloned_at_unix_ms: 0,
                        clone_ms: 0,
                    },
                },
                warmth: Some(ExecutionWarmth::Cold),
                class_age_ms: None,
            }),
            ..cold.clone()
        };
        assert!(
            !built(&cloned, CompletionKind::Succeeded, dated(1)),
            "a clone carries its sibling's build products"
        );
        let fragment = CellExecutionMeta {
            build_job_processes: Some(BuildJobProcesses {
                processes: 3,
                largest_bytes: GIB,
                typical_bytes: GIB,
            }),
            ..cold.clone()
        };
        assert!(!built(&fragment, CompletionKind::Succeeded, dated(1)));

        // Only a Rust compile is held to the job floor: an incremental cargo
        // build can measure a fragment of an otherwise cold cell, where a
        // formatter or the frontend bundle may never run eight job processes.
        let censusless = CellExecutionMeta {
            build_job_processes: None,
            ..cold
        };
        for class in [
            CellCommandClass::CargoCheck,
            CellCommandClass::CargoTest,
            CellCommandClass::CargoClippy,
            CellCommandClass::ReleaseBuild,
        ] {
            for meta in [&fragment, &censusless] {
                assert!(
                    !built_as(class, meta, CompletionKind::Succeeded, dated(1)),
                    "{class:?} is held to the job floor"
                );
            }
        }
        for class in [
            CellCommandClass::Other,
            CellCommandClass::Build,
            CellCommandClass::Typecheck,
            CellCommandClass::Vitest,
        ] {
            for meta in [&fragment, &censusless] {
                assert!(
                    built_as(class, meta, CompletionKind::Succeeded, dated(1)),
                    "{class:?} is not held to the job floor"
                );
            }
            assert!(
                !built_as(class, &warm, CompletionKind::Succeeded, dated(1)),
                "{class:?} must still be cold"
            );
            assert!(
                !built_as(class, &cloned, CompletionKind::Succeeded, dated(1)),
                "{class:?} must still be uncloned"
            );
            assert!(
                !built_as(class, &censusless, CompletionKind::Failed, dated(1)),
                "{class:?} must still run to its end"
            );
        }
    }

    /// cairn/8620: rust-fmt's `rustfmt --check` once peaked near 20 GiB on a
    /// quadratic diff, and its fixed run peaks near 105 MiB, a single process
    /// below the census floor. Work that is not a Rust compile supersedes its
    /// peak after the streak of cold runs on newer source, in the suite's
    /// rows and the identity's alike; a Rust compile that measured only a
    /// fragment of its job processes still cannot.
    #[tokio::test]
    async fn only_a_rust_compile_is_held_to_the_job_floor_to_lower_a_peak() {
        let db = Arc::new(
            cairn_core_base::storage::migrated_test_db("process-peak-class-floor.db").await,
        );
        let fedora = context("fedora:fedora");
        let fixed = 105 << 20;
        let cold = |peak, census, at| CellExecutionMeta {
            warmth: Some(ExecutionWarmth::Cold),
            build_job_processes: census,
            ..completed(peak, at)
        };
        let fragment = Some(BuildJobProcesses {
            processes: BuildJobProcesses::TYPICAL_FROM_PROCESSES - 1,
            largest_bytes: fixed.max(BuildJobProcesses::FLOOR_BYTES),
            typical_bytes: BuildJobProcesses::FLOOR_BYTES,
        });
        for (class, check, census, settles_at) in [
            (CellCommandClass::Other, "rust-fmt", None, fixed),
            (
                CellCommandClass::CargoTest,
                "rust-tests",
                fragment,
                20 * GIB,
            ),
        ] {
            let id = CommandResourceIdentity {
                version: 1,
                key: format!("{check}-floor"),
                suite: Some(check.into()),
            };
            let source = |at| dated(DAY_MS + at);
            learn_as(
                &db,
                &fedora,
                &id,
                class,
                &cold(20 * GIB, census, 1),
                source(0),
            )
            .await;
            for at in 2..2 + u64::from(PEAK_SUPERSEDED_AFTER) {
                learn_as(
                    &db,
                    &fedora,
                    &id,
                    class,
                    &cold(fixed, census, at),
                    source(at),
                )
                .await;
            }
            let suite = suite_key("cairn", Some(&id), class);
            for (rows, identity, suite) in [
                ("identity", Some(&id), None),
                ("suite", None, suite.as_deref()),
            ] {
                let judged =
                    resolve_process_demand(db.clone(), identity, suite, class, None, &fedora)
                        .await
                        .demand
                        .unwrap()
                        .peak_bytes;
                assert_eq!(judged, settles_at, "{check}'s {rows} rows");
            }
        }
    }

    /// cairn/6262's acceptance: a suite whose largest process fell is offered
    /// to a small machine again after enough runs built from nothing
    /// elsewhere on its platform, with no manual write. bgsrv-ub's own row
    /// keeps the old figure until then, and is lowered with the rest.
    #[tokio::test]
    async fn a_suite_whose_largest_process_fell_is_judged_on_the_new_figure() {
        let db = Arc::new(
            cairn_core_base::storage::migrated_test_db("process-peak-superseded.db").await,
        );
        let (fedora, bbs, ub) = (
            context("fedora:fedora"),
            context("bbs:bbs"),
            context("bgsrv-ub:bgsrv-ub"),
        );
        let id = identity("rust-tests-whole");
        let big = 103 * GIB / 10;
        learn(
            &db,
            &ub,
            &id,
            &completed(10 * GIB, 1),
            CompletedSource::default(),
        )
        .await;
        learn(&db, &fedora, &id, &from_nothing(big, 2), dated(DAY_MS)).await;
        assert_eq!(judged_on(&db, &ub, &id).await, big);

        // Older source that never had the large unit says nothing.
        for at in 3..3 + u64::from(PEAK_SUPERSEDED_AFTER) {
            learn(
                &db,
                &bbs,
                &id,
                &from_nothing(4 * GIB, at),
                dated(DAY_MS / 2),
            )
            .await;
        }
        assert_eq!(judged_on(&db, &ub, &id).await, big);

        // The split lands. Runs built from nothing on it report less; a warm
        // one that happened to rebuild a larger unit raises the figure they
        // settle on without counting toward it.
        let after_split = [9 * GIB / 2, 24 * GIB / 5, 21 * GIB / 5, 23 * GIB / 5];
        for (n, peak) in after_split.into_iter().enumerate() {
            let machine = if n % 2 == 0 { &fedora } else { &bbs };
            let at = 10 + n as u64;
            learn(
                &db,
                machine,
                &id,
                &from_nothing(peak, at),
                dated(2 * DAY_MS + at),
            )
            .await;
        }
        learn(
            &db,
            &bbs,
            &id,
            &completed(49 * GIB / 10, 20),
            dated(2 * DAY_MS + 20),
        )
        .await;
        assert_eq!(
            judged_on(&db, &ub, &id).await,
            big,
            "one run short of the streak, the old figure stands"
        );
        learn(
            &db,
            &fedora,
            &id,
            &from_nothing(22 * GIB / 5, 21),
            dated(2 * DAY_MS + 21),
        )
        .await;
        assert_eq!(judged_on(&db, &ub, &id).await, 49 * GIB / 10);
        assert_eq!(judged_on(&db, &fedora, &id).await, 49 * GIB / 10);

        // Another platform's figure is its own.
        let spark = ProfileContext {
            arch: "aarch64".into(),
            ..context("bginf-sp1:bginf-sp1")
        };
        learn(&db, &spark, &id, &from_nothing(big, 30), dated(DAY_MS)).await;
        assert_eq!(judged_on(&db, &spark, &id).await, big);
        assert_eq!(judged_on(&db, &ub, &id).await, 49 * GIB / 10);
    }

    /// A reading at least the standing figure restarts the streak, and the
    /// next one must come from source newer than the reading that raised it.
    #[tokio::test]
    async fn a_raise_starts_the_streak_over_from_its_source() {
        let db = Arc::new(
            cairn_core_base::storage::migrated_test_db("process-peak-raise-restarts.db").await,
        );
        let fedora = context("fedora:fedora");
        let id = identity("rust-tests-raise");
        learn(&db, &fedora, &id, &from_nothing(10 * GIB, 1), dated(DAY_MS)).await;
        for at in 2..2 + u64::from(PEAK_SUPERSEDED_AFTER - 1) {
            learn(
                &db,
                &fedora,
                &id,
                &from_nothing(4 * GIB, at),
                dated(2 * DAY_MS),
            )
            .await;
        }
        learn(
            &db,
            &fedora,
            &id,
            &from_nothing(11 * GIB, 10),
            dated(3 * DAY_MS),
        )
        .await;
        learn(
            &db,
            &fedora,
            &id,
            &from_nothing(4 * GIB, 11),
            dated(2 * DAY_MS),
        )
        .await;
        assert_eq!(
            judged_on(&db, &fedora, &id).await,
            11 * GIB,
            "the streak before the raise is gone, and older source than the raise's counts for nothing"
        );
        for at in 12..12 + u64::from(PEAK_SUPERSEDED_AFTER - 1) {
            learn(
                &db,
                &fedora,
                &id,
                &from_nothing(4 * GIB, at),
                dated(4 * DAY_MS),
            )
            .await;
        }
        assert_eq!(judged_on(&db, &fedora, &id).await, 11 * GIB);
        learn(
            &db,
            &fedora,
            &id,
            &from_nothing(4 * GIB, 20),
            dated(4 * DAY_MS),
        )
        .await;
        assert_eq!(judged_on(&db, &fedora, &id).await, 4 * GIB);
    }

    /// A completion the kernel killed at `victim`, taught in dispatch's
    /// order: the kill, the suite, then the identity, whose own peak names no
    /// process, so the victim reaches it only through the kill.
    async fn killed_on(
        db: &Arc<LocalDb>,
        machine: &ProfileContext,
        id: &CommandResourceIdentity,
        victim: u64,
        at: u64,
        source: CompletedSource,
    ) {
        let mut meta = oom_killed_for_test(victim, Some(15 * GIB), 0, at);
        if let Some(CommandStop::OomKilled { process_name, .. }) = meta.stop.as_mut() {
            *process_name = Some("rustc".into());
        }
        let suite = suite_key("cairn", Some(id), CellCommandClass::CargoTest);
        observe_memory_kill(db.clone(), Some(id), machine, &meta).await;
        observe_suite(
            db.clone(),
            suite.as_deref(),
            CellCommandClass::CargoTest,
            machine,
            &meta,
            CompletionKind::Failed,
            MachineAdmission::default(),
            source,
        )
        .await;
        observe_completed(
            db.clone(),
            Some(id),
            CellCommandClass::CargoTest,
            machine,
            &meta,
            CompletionKind::Failed,
            source,
        )
        .await;
    }

    async fn kill_floor_on(
        db: &Arc<LocalDb>,
        machine: &ProfileContext,
        id: &CommandResourceIdentity,
    ) -> Option<u64> {
        load_profile(db.clone(), id, machine)
            .await
            .unwrap()
            .and_then(|profile| profile.memory_kill)
            .map(|kill| kill_floor(&kill))
    }

    /// cairn/8150: a kill's victim is retired by the streak that supersedes
    /// a largest process. agy-pin's rustc was killed on bgsrv-ub3 and kept
    /// it off bgsrv-ub2 after the code that was killed was gone; clean runs
    /// built from nothing on fedora and bbs, the same platform, retire it
    /// for every machine of the platform, and a kill after them is in force
    /// at once.
    #[tokio::test]
    async fn a_kill_is_retired_by_clean_runs_built_from_nothing_on_other_machines() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("kill-retired.db").await);
        let (ub3, ub2, fedora, bbs) = (
            context("bgsrv-ub3-device:bgsrv-ub3"),
            context("bgsrv-ub2-device:bgsrv-ub2"),
            context("fedora-device:fedora"),
            context("bbs-device:bbs"),
        );
        let id = identity("agy-pin");
        let victim = 955 * GIB / 100;
        killed_on(&db, &ub3, &id, victim, 1, dated(DAY_MS)).await;
        assert_eq!(judged_on(&db, &ub2, &id).await, victim);
        assert_eq!(kill_floor_on(&db, &ub3, &id).await, Some(victim));

        let clean = [2 * GIB, 21 * GIB / 10, 2 * GIB, 19 * GIB / 10, 2 * GIB];
        for (n, peak) in clean.into_iter().enumerate() {
            assert_eq!(
                judged_on(&db, &ub2, &id).await,
                victim,
                "{n} clean runs leave the kill in force"
            );
            let machine = if n % 2 == 0 { &fedora } else { &bbs };
            let at = 10 + n as u64;
            learn(
                &db,
                machine,
                &id,
                &from_nothing(peak, at),
                dated(2 * DAY_MS + at),
            )
            .await;
        }
        assert_eq!(
            judged_on(&db, &ub2, &id).await,
            21 * GIB / 10,
            "the clean runs' figure is the demand"
        );
        assert_eq!(
            kill_floor_on(&db, &ub3, &id).await,
            None,
            "the victim's floor on the machine that was killed is retired too"
        );

        killed_on(&db, &ub3, &id, 7 * GIB, 30, dated(3 * DAY_MS)).await;
        assert_eq!(
            judged_on(&db, &ub2, &id).await,
            7 * GIB,
            "a kill after the clean runs is in force at once"
        );
        assert_eq!(kill_floor_on(&db, &ub3, &id).await, Some(7 * GIB));
    }

    /// A kill starts the streak over: clean runs before it cannot retire it,
    /// however many there are once the runs after it are added.
    #[tokio::test]
    async fn clean_runs_before_a_kill_never_retire_it() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("kill-restarts-streak.db").await);
        let (ub3, fedora) = (
            context("bgsrv-ub3-device:bgsrv-ub3"),
            context("fedora-device:fedora"),
        );
        let id = identity("claude-contract");
        let clean = |at: u64, tree_at: u64| {
            let (db, fedora, id) = (db.clone(), fedora.clone(), id.clone());
            async move {
                learn(
                    &db,
                    &fedora,
                    &id,
                    &from_nothing(2 * GIB, at),
                    dated(tree_at),
                )
                .await
            }
        };
        killed_on(&db, &ub3, &id, 8 * GIB, 1, dated(DAY_MS)).await;
        for at in 10..13 {
            clean(at, 2 * DAY_MS + at).await;
        }
        killed_on(&db, &ub3, &id, 9 * GIB, 20, dated(3 * DAY_MS)).await;
        assert_eq!(judged_on(&db, &fedora, &id).await, 9 * GIB);
        for at in 21..21 + u64::from(PEAK_SUPERSEDED_AFTER - 1) {
            clean(at, 3 * DAY_MS + at).await;
        }
        assert_eq!(
            judged_on(&db, &fedora, &id).await,
            9 * GIB,
            "one run short of a streak since the kill, it stands"
        );
        assert_eq!(kill_floor_on(&db, &ub3, &id).await, Some(9 * GIB));
        clean(30, 3 * DAY_MS + 30).await;
        assert_eq!(judged_on(&db, &fedora, &id).await, 2 * GIB);
        assert_eq!(kill_floor_on(&db, &ub3, &id).await, None);
    }

    /// A class suite's runs are whichever commands of the class ran, so five
    /// small runs built from nothing say nothing about the large one: the
    /// streak never lowers its figure. A week of whole compiles of the class
    /// does, and the heavy prior follows it down.
    #[tokio::test]
    async fn a_class_suites_largest_process_falls_only_by_age() {
        let db = Arc::new(
            cairn_core_base::storage::migrated_test_db("process-peak-class-suite.db").await,
        );
        let fedora = context("fedora:fedora");
        let class = suite_key("cairn", None, CellCommandClass::CargoTest);
        let observe = |meta: CellExecutionMeta, source| {
            let (db, fedora, class) = (db.clone(), fedora.clone(), class.clone());
            async move {
                observe_suite(
                    db,
                    class.as_deref(),
                    CellCommandClass::CargoTest,
                    &fedora,
                    &meta,
                    CompletionKind::Succeeded,
                    MachineAdmission::default(),
                    source,
                )
                .await
            }
        };
        let class_figure = || {
            let (db, fedora, class) = (db.clone(), fedora.clone(), class.clone());
            async move {
                resolve_process_demand(
                    db,
                    None,
                    class.as_deref(),
                    CellCommandClass::CargoTest,
                    None,
                    &fedora,
                )
                .await
                .demand
                .unwrap()
                .peak_bytes
            }
        };
        observe(from_nothing(10 * GIB, 1), dated(DAY_MS)).await;
        for at in 2..2 + u64::from(PEAK_SUPERSEDED_AFTER) {
            observe(from_nothing(GIB, at), dated(2 * DAY_MS)).await;
        }
        assert_eq!(class_figure().await, 10 * GIB, "the streak never applies");
        for at in 10..10 + u64::from(PEAK_AGED_AFTER_COMPILES - PEAK_SUPERSEDED_AFTER - 1) {
            observe(warm_compile(3 * GIB, at), dated(2 * DAY_MS)).await;
        }
        assert_eq!(class_figure().await, 10 * GIB);
        observe(warm_compile(2 * GIB, 8 * DAY_MS), dated(3 * DAY_MS)).await;
        assert_eq!(class_figure().await, 3 * GIB, "a week of whole compiles");
        let compile = ad_hoc_identity(
            "cairn",
            "cargo check -p cairn-core",
            CellCommandClass::CargoCheck,
        )
        .unwrap();
        let prior = resolve_process_demand(
            db.clone(),
            Some(&compile),
            suite_key("cairn", Some(&compile), CellCommandClass::CargoCheck).as_deref(),
            CellCommandClass::CargoCheck,
            None,
            &fedora,
        )
        .await
        .demand
        .unwrap();
        assert_eq!(
            (prior.peak_bytes, prior.suite.as_deref()),
            (3 * GIB, Some("class:cargoTest")),
            "the heavy prior follows the class suite down"
        );
    }

    /// A kill the executor reported with no size, of a process it never
    /// sampled, still starts a class suite's age over: one more whole compile
    /// after it cannot complete a week begun before it.
    #[tokio::test]
    async fn a_kill_without_a_size_starts_a_class_suites_age_over() {
        let db = Arc::new(
            cairn_core_base::storage::migrated_test_db("process-peak-unsized-kill.db").await,
        );
        let fedora = context("fedora:fedora");
        let class = suite_key("cairn", None, CellCommandClass::CargoClippy);
        let observe = |meta: CellExecutionMeta, kind, source| {
            let (db, fedora, class) = (db.clone(), fedora.clone(), class.clone());
            async move {
                observe_suite(
                    db,
                    class.as_deref(),
                    CellCommandClass::CargoClippy,
                    &fedora,
                    &meta,
                    kind,
                    MachineAdmission::default(),
                    source,
                )
                .await
            }
        };
        let ok = CompletionKind::Succeeded;
        observe(from_nothing(10 * GIB, 1), ok, dated(DAY_MS)).await;
        observe(from_nothing(3 * GIB, 2), ok, dated(2 * DAY_MS)).await;
        for at in 3..2 + u64::from(PEAK_AGED_AFTER_COMPILES - 1) {
            observe(warm_compile(3 * GIB, at), ok, dated(2 * DAY_MS)).await;
        }
        let mut killed = oom_killed_for_test(GIB, Some(15 * GIB), 0, 3 * DAY_MS);
        if let Some(CommandStop::OomKilled { rss_bytes, .. }) = killed.stop.as_mut() {
            *rss_bytes = None;
        }
        assert_eq!(killed.peak_process, None);
        observe(killed, CompletionKind::Failed, CompletedSource::default()).await;
        observe(warm_compile(3 * GIB, 8 * DAY_MS), ok, dated(3 * DAY_MS)).await;
        let demand = resolve_process_demand(
            db.clone(),
            None,
            class.as_deref(),
            CellCommandClass::CargoClippy,
            None,
            &fedora,
        )
        .await
        .demand
        .unwrap();
        assert_eq!(
            demand.peak_bytes,
            10 * GIB,
            "the week began before the kill, so it cannot lower the figure"
        );
    }

    /// Identity-only and suite-only process demand for `id` on `machine`.
    async fn figures(
        db: &Arc<LocalDb>,
        machine: &ProfileContext,
        id: &CommandResourceIdentity,
    ) -> [u64; 2] {
        let suite = suite_key("cairn", Some(id), CellCommandClass::CargoTest);
        let mut figures = [0; 2];
        for (slot, (identity, suite)) in [(Some(id), None), (None, suite.as_deref())]
            .into_iter()
            .enumerate()
        {
            figures[slot] = resolve_process_demand(
                db.clone(),
                identity,
                suite,
                CellCommandClass::CargoTest,
                None,
                machine,
            )
            .await
            .demand
            .unwrap()
            .peak_bytes;
        }
        figures
    }

    /// cairn/9271: a sustained reduction lowers both a suite's figure and a
    /// command identity's by age, never before the week is out, and a warm
    /// run that rebuilt only a crate or two never lowers the price of a real
    /// compile, however many of them run.
    #[tokio::test]
    async fn a_sustained_reduction_lowers_a_figure_by_age_and_a_warm_no_op_never_does() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("process-peak-aged.db").await);
        let fedora = context("fedora:fedora");
        let base = 10 * DAY_MS;
        let n = u64::from(PEAK_AGED_AFTER_COMPILES);
        let span = 6 * DAY_MS / (n - 1);
        type Run = fn(u64, u64) -> CellExecutionMeta;
        let warm_runs: [(&str, Run, u64); 2] = [
            ("rust-tests-aged", warm_compile, 22 * GIB),
            ("rust-tests-no-op", warm_no_op, 30 * GIB),
        ];
        for (check, warm, settles_at) in warm_runs {
            let id = CommandResourceIdentity {
                version: 1,
                key: check.into(),
                suite: Some(check.into()),
            };
            learn(&db, &fedora, &id, &from_nothing(30 * GIB, 1), dated(DAY_MS)).await;
            learn(
                &db,
                &fedora,
                &id,
                &from_nothing(20 * GIB, base),
                dated(base),
            )
            .await;
            for k in 1..n {
                let at = base + k * span;
                learn(&db, &fedora, &id, &warm((20 + k % 3) * GIB, at), dated(at)).await;
            }
            assert_eq!(
                figures(&db, &fedora, &id).await,
                [30 * GIB; 2],
                "{check}: inside a week the figure stands"
            );
            let at = base + 8 * DAY_MS;
            learn(&db, &fedora, &id, &warm(20 * GIB, at), dated(at)).await;
            assert_eq!(figures(&db, &fedora, &id).await, [settles_at; 2], "{check}");
        }
    }

    /// A kill starts the age over, so the week before it cannot lower the
    /// figure; a week after it can, and retires the victim with the figure.
    #[tokio::test]
    async fn a_kill_inside_the_week_starts_the_age_over() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("process-peak-aged-kill.db").await);
        let (fedora, ub3) = (
            context("fedora-device:fedora"),
            context("bgsrv-ub3-device:bgsrv-ub3"),
        );
        let id = identity("rust-tests-aged-kill");
        let base = 10 * DAY_MS;
        let compile = |day: u64, cold: bool| {
            let (db, fedora, id) = (db.clone(), fedora.clone(), id.clone());
            async move {
                let at = base + day * DAY_MS;
                let peak = (20 + day % 3) * GIB;
                let meta = if cold {
                    from_nothing(peak, at)
                } else {
                    warm_compile(peak, at)
                };
                learn(&db, &fedora, &id, &meta, dated(at)).await;
            }
        };
        learn(&db, &fedora, &id, &from_nothing(30 * GIB, 1), dated(DAY_MS)).await;
        compile(0, true).await;
        for day in 1..=5 {
            compile(day, false).await;
        }
        let killed_at = base + 5 * DAY_MS + DAY_MS / 2;
        killed_on(&db, &ub3, &id, 25 * GIB, killed_at, dated(killed_at)).await;
        for day in 6..=9 {
            compile(day, false).await;
        }
        assert_eq!(
            judged_on(&db, &fedora, &id).await,
            30 * GIB,
            "ten whole compiles across nine days, but the kill started the age over"
        );
        assert_eq!(kill_floor_on(&db, &ub3, &id).await, Some(25 * GIB));
        compile(10, true).await;
        for day in 11..=15 {
            compile(day, false).await;
        }
        assert_eq!(judged_on(&db, &fedora, &id).await, 22 * GIB);
        assert_eq!(
            kill_floor_on(&db, &ub3, &id).await,
            None,
            "an aged supersession retires the victim"
        );
    }

    /// cairn/9271: a retired suite, whose figure nothing can lower again,
    /// stops pricing an unmeasured compile once the project's newest evidence
    /// is a week past it, under the heavy and the narrow prior alike. Evidence
    /// that is only old, with nothing newer, still prices at its largest,
    /// never at its freshest.
    #[tokio::test]
    async fn a_retired_suite_yields_the_class_prior_to_fresh_suites() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("class-prior-fresh.db").await);
        let fedora = context("fedora:fedora");
        let observe = |suite: &'static str, peak: u64, at: u64| {
            let (db, fedora) = (db.clone(), fedora.clone());
            async move {
                observe_suite(
                    db,
                    Some(suite),
                    CellCommandClass::CargoTest,
                    &fedora,
                    &completed(peak, at),
                    CompletionKind::Succeeded,
                    MachineAdmission::default(),
                    CompletedSource::default(),
                )
                .await;
            }
        };
        let priors = || {
            let (db, fedora) = (db.clone(), fedora.clone());
            async move {
                let mut priors = Vec::new();
                for (command, class, suite) in [
                    (
                        "cargo check -p cairn-core",
                        CellCommandClass::CargoCheck,
                        None,
                    ),
                    (
                        "cargo test -p cairn-common",
                        CellCommandClass::CargoTest,
                        Some(narrow_class_suite_key("cairn", CellCommandClass::CargoTest)),
                    ),
                ] {
                    let identity = ad_hoc_identity("cairn", command, class).unwrap();
                    let suite = suite.or_else(|| suite_key("cairn", Some(&identity), class));
                    let demand = resolve_process_demand(
                        db.clone(),
                        Some(&identity),
                        suite.as_deref(),
                        class,
                        None,
                        &fedora,
                    )
                    .await
                    .demand
                    .expect("a compile is priced on something");
                    assert_eq!(
                        demand.basis,
                        ProcessDemandBasis::ClassPrior {
                            platform: None,
                            compiles: None
                        }
                    );
                    priors.push((demand.peak_bytes, demand.suite.unwrap_or_default()));
                }
                priors
            }
        };
        let prior = |peak: u64, suite: &str| (peak, suite.to_string());
        observe("cairn/source-scans", 30 * GIB, 1).await;
        observe("cairn/source-scans:narrow", 8 * GIB, 1).await;
        observe("cairn/uri-wasm", GIB / 2, 3).await;
        observe("cairn/uri-wasm:narrow", GIB / 2, 3).await;
        assert_eq!(
            priors().await,
            [
                prior(30 * GIB, "source-scans"),
                prior(8 * GIB, "source-scans:narrow")
            ],
            "only old evidence: its largest, not its freshest"
        );
        // A week later the small suites run again but sample no process: a
        // warm no-op that teaches only its test phase. Activity without a
        // sampled process does not make their rows the newest.
        for suite in ["cairn/uri-wasm", "cairn/uri-wasm:narrow"] {
            observe_suite(
                db.clone(),
                Some(suite),
                CellCommandClass::CargoTest,
                &fedora,
                &CellExecutionMeta {
                    peak_process: None,
                    test_phase: Some(TestPhaseMeasurement {
                        entered_at_unix_ms: 8 * DAY_MS,
                        peak_bytes: GIB / 4,
                        concurrent_tests: 1,
                    }),
                    ..completed(GIB / 2, 8 * DAY_MS)
                },
                CompletionKind::Succeeded,
                MachineAdmission::default(),
                CompletedSource::default(),
            )
            .await;
        }
        assert_eq!(
            priors().await,
            [
                prior(30 * GIB, "source-scans"),
                prior(8 * GIB, "source-scans:narrow")
            ],
            "a completion that sampled no process refreshes nothing"
        );

        observe("cairn/rust-tests", 20 * GIB, 8 * DAY_MS).await;
        observe("cairn/rust-tests:narrow", 5 * GIB, 8 * DAY_MS).await;
        assert_eq!(
            priors().await,
            [
                prior(20 * GIB, "rust-tests"),
                prior(5 * GIB, "rust-tests:narrow")
            ],
            "a week past the retired suites, the fresh ones price"
        );

        observe("cairn/source-scans", 30 * GIB, 2 * DAY_MS).await;
        observe("cairn/source-scans:narrow", 8 * GIB, 2 * DAY_MS).await;
        assert_eq!(
            priors().await,
            [
                prior(30 * GIB, "source-scans"),
                prior(8 * GIB, "source-scans:narrow")
            ],
            "inside the week, the larger figure still prices"
        );
    }
}

#[cfg(test)]
mod memory_class_tests {
    use super::*;

    fn heavy() -> CommandResourceIdentity {
        CommandResourceIdentity {
            version: 1,
            key: "abc123".into(),
            suite: Some("rust-tests".into()),
        }
    }

    #[test]
    fn a_run_teaches_the_class_its_runner_declared_not_the_one_it_was_placed_by() {
        let narrow = narrow_identity(&heavy());
        assert_eq!(narrow.key, "abc123:narrow");
        assert_eq!(narrow.suite.as_deref(), Some("rust-tests:narrow"));
        assert_eq!(narrow_identity(&narrow), narrow, "marking is idempotent");
        assert_eq!(heavy_identity(&narrow), heavy());

        for placed in [heavy(), narrow.clone()] {
            assert_eq!(
                learning_identity(&placed, Some(MemoryClass::Narrow)),
                narrow
            );
            // A narrow-placed run that widened, and a run that declares
            // nothing, teach the heavy profile.
            assert_eq!(
                learning_identity(&placed, Some(MemoryClass::Heavy)),
                heavy()
            );
            assert_eq!(learning_identity(&placed, None), heavy());
        }

        // An agent's ad-hoc command has no suite and is never remapped.
        let ad_hoc = CommandResourceIdentity {
            suite: None,
            ..heavy()
        };
        assert_eq!(
            learning_identity(&ad_hoc, Some(MemoryClass::Narrow)),
            ad_hoc
        );

        let output = "CAIRN_CHECK_RESULT_JSON={\"schemaVersion\":1,\"memoryClass\":\"narrow\"}";
        assert_eq!(
            learned_as(
                "p",
                Some(&heavy()),
                Some("p/rust-tests"),
                CellCommandClass::CargoTest,
                output
            ),
            (Some(narrow), Some("p/rust-tests:narrow".to_string()))
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::executor_protocol::ExecutionMeasurementQuality;

    /// A duration lookup the reservation tests do not care about the answer to.
    fn test_duration_context() -> DurationContext {
        DurationContext {
            class: CellCommandClass::Other,
            warmth: ExecutionWarmth::Cold,
            now_unix_ms: 0,
        }
    }

    fn capabilities() -> ExecutorCapabilities {
        ExecutorCapabilities {
            os: "linux".into(),
            arch: "x86_64".into(),
            logical_cores: 8,
            concurrency_capacity: None,
            toolchains: vec!["rust".into()],
            projects_served: Vec::new(),
            disk_budget_bytes: None,
            memory_budget_bytes: None,
            sandbox: None,
            toolchain_detection: None,
            build_prerequisites: None,
            containment: None,
            page_call_programs: None,
            github_credential: None,
            publish_isolation: None,
            windows_isolation: None,
            machine_services: Vec::new(),
            credential_floor_service_residents: false,
            resident_output_end: false,
            terminal_command_hold: false,
            service_recovery: false,
            service_bounds: None,
            fence_unavailable: None,
        }
    }

    /// An unschedulable safety margin is not a safety margin: a prior larger
    /// than the machine could never be admitted at all.
    #[test]
    fn a_prior_never_exceeds_what_the_machine_has() {
        let small = ExecutorCapabilities {
            memory_budget_bytes: Some(256 * 1024 * 1024),
            disk_budget_bytes: Some(512 * 1024 * 1024),
            ..capabilities()
        };
        let prior = cold_start_prior(CellCommandClass::CargoTest, &small);
        assert_eq!(prior.memory_bytes, 192 * 1024 * 1024);
        assert_eq!(prior.disk_growth_bytes, 512 * 1024 * 1024);
    }

    /// "Never run here" and "the store could not be read" are both "no learned
    /// number", and they call for different responses. The rationale keeps them
    /// apart on the decision record.
    #[tokio::test]
    async fn a_cold_start_names_which_kind_of_nothing_it_found() {
        let db = Arc::new(
            cairn_core_base::storage::migrated_test_db("resource-profile-rationale.db").await,
        );
        let context = ProfileContext {
            executor_class: "device:executor".into(),
            os: "linux".into(),
            arch: "x86_64".into(),
            toolchain_fingerprint: "rust".into(),
        };
        let prior = cold_start_prior(CellCommandClass::CargoClippy, &capabilities());

        let anonymous = resolve_reservation(
            db.clone(),
            None,
            &context,
            prior.clone(),
            None,
            test_duration_context(),
        )
        .await;
        assert_eq!(
            anonymous.rationale.fallback,
            Some(ReservationFallback::NoCommandIdentity)
        );
        assert_eq!(anonymous.reservation, prior);

        let identity = CommandResourceIdentity {
            version: 1,
            key: "check:rust".into(),
            suite: None,
        };
        let unseen = resolve_reservation(
            db.clone(),
            Some(&identity),
            &context,
            prior.clone(),
            None,
            test_duration_context(),
        )
        .await;
        assert_eq!(
            unseen.rationale.fallback,
            Some(ReservationFallback::NoProfileRecorded)
        );
        assert_eq!(unseen.rationale.profile_key.as_deref(), Some("check:rust"));

        update_profile(
            db.clone(),
            &identity,
            &context,
            10,
            Some(100),
            Some(200),
            Some(30),
        )
        .await
        .unwrap();
        let thin = resolve_reservation(
            db,
            Some(&identity),
            &context,
            prior.clone(),
            None,
            test_duration_context(),
        )
        .await;
        assert_eq!(
            thin.rationale.fallback,
            Some(ReservationFallback::BelowConfidenceFloor),
            "one observation cannot displace the prior, and the record says why"
        );
        assert_eq!(thin.rationale.sample_count, 1);
        assert_eq!(thin.reservation.memory_bytes, prior.memory_bytes);
    }

    /// A profile is keyed by the machine context it was learned on, so one
    /// platform's observation is never READ AS this platform's measurement.
    ///
    /// That is a claim about evidence, not about ignorance, and the difference
    /// matters: the same observation may still stand in as a labeled PRIOR here
    /// (see `a_cold_machine_borrows_the_fleets_evidence_without_calling_it_measured`),
    /// because how much memory a compiler holds travels between machines even
    /// though how fast one runs does not. What must never happen is the borrowed
    /// number arriving as this machine's learned profile — so the keyed lookup
    /// below stays exact, and the borrowing goes through its own path.
    #[tokio::test]
    async fn a_profile_learned_on_one_platform_does_not_answer_for_another() {
        let db = Arc::new(
            cairn_core_base::storage::migrated_test_db("resource-profile-context.db").await,
        );
        let identity = CommandResourceIdentity {
            version: 1,
            key: "check:rust".into(),
            suite: None,
        };
        let linux = ProfileContext {
            executor_class: "device:executor".into(),
            os: "linux".into(),
            arch: "x86_64".into(),
            toolchain_fingerprint: "rust".into(),
        };
        let macos = ProfileContext {
            os: "macos".into(),
            arch: "aarch64".into(),
            ..linux.clone()
        };
        for _ in 0..6 {
            update_profile(
                db.clone(),
                &identity,
                &linux,
                10,
                Some(100),
                Some(200),
                Some(30),
            )
            .await
            .unwrap();
        }
        assert!(load_profile(db.clone(), &identity, &linux)
            .await
            .unwrap()
            .is_some());
        assert!(
            load_profile(db, &identity, &macos).await.unwrap().is_none(),
            "an arm64 macOS host has learned nothing from an x86 Linux run"
        );
    }

    /// Concurrency is not a learnable quantity, at any sample count.
    ///
    /// An observation records how many cores a command used when nothing was in
    /// its way; it is not a statement about how many lanes the command requires.
    /// The learner must therefore be unable to move this number in either
    /// direction, however much evidence it accumulates — whoever declared it is
    /// the only party that can change it (CAIRN-3345).
    #[test]
    fn no_amount_of_evidence_can_make_concurrency_a_learned_number() {
        for concurrency_units in [1, 16] {
            let prior = ResourceReservation {
                stated: None,
                memory_bytes: 100,
                disk_growth_bytes: 200,
                concurrency_units,
                source: ResourceReservationSource::Unmeasured,
                measured_peak_bytes: None,
                test_phase: None,
                admission: Default::default(),
            };
            for sample_count in [1, MIN_CONFIDENT_SAMPLES] {
                let reservation = reservation_for_profile(
                    &ResourceProfile {
                        sample_count,
                        upper_peak_rss_bytes: Some(10_000),
                        upper_disk_delta_bytes: Some(20_000),
                        upper_duration_ms: Some(480_000),
                        memory_kill: None,
                    },
                    prior.clone(),
                    None,
                    false,
                );
                assert_eq!(
                    reservation.concurrency_units, concurrency_units,
                    "{sample_count} observations must not restate the caller's lane demand"
                );
            }
        }
    }

    /// Under the confidence floor an observation raises the prior to its raw
    /// high-water mark, but cannot add predictive headroom until enough samples
    /// support that extrapolation.
    #[test]
    fn a_thin_profile_uses_raw_high_water_without_headroom() {
        let prior = ResourceReservation {
            stated: None,
            memory_bytes: 100,
            disk_growth_bytes: 200,
            concurrency_units: 1,
            source: ResourceReservationSource::Unmeasured,
            measured_peak_bytes: None,
            test_phase: None,
            admission: Default::default(),
        };
        for sample_count in 0..MIN_CONFIDENT_SAMPLES {
            let smaller = reservation_for_profile(
                &ResourceProfile {
                    sample_count,
                    upper_peak_rss_bytes: Some(1),
                    upper_disk_delta_bytes: Some(2),
                    upper_duration_ms: Some(3),
                    memory_kill: None,
                },
                prior.clone(),
                None,
                false,
            );
            assert_eq!(smaller.memory_bytes, prior.memory_bytes);
            assert_eq!(smaller.disk_growth_bytes, prior.disk_growth_bytes);

            let larger = reservation_for_profile(
                &ResourceProfile {
                    sample_count,
                    upper_peak_rss_bytes: Some(1_000),
                    upper_disk_delta_bytes: Some(2_000),
                    upper_duration_ms: Some(3),
                    memory_kill: None,
                },
                prior.clone(),
                None,
                false,
            );
            assert_eq!(larger.memory_bytes, 1_000);
            assert_eq!(larger.disk_growth_bytes, 2_000);
        }
    }

    #[test]
    fn confident_profile_has_explicit_headroom() {
        let reservation = reservation_for_profile(
            &ResourceProfile {
                sample_count: 5,
                upper_peak_rss_bytes: Some(100),
                upper_disk_delta_bytes: Some(200),
                upper_duration_ms: Some(300),
                memory_kill: None,
            },
            ResourceReservation::default(),
            None,
            false,
        );
        assert_eq!(reservation.disk_growth_bytes, 250);
    }

    const GIB: u64 = 1024 * 1024 * 1024;

    fn class_prior() -> ResourceReservation {
        ResourceReservation {
            stated: None,
            memory_bytes: 2 * GIB,
            disk_growth_bytes: 4 * GIB,
            concurrency_units: 1,
            source: ResourceReservationSource::Unmeasured,
            measured_peak_bytes: None,
            test_phase: None,
            admission: Default::default(),
        }
    }

    /// A borrowed prior is the median of what other machines measured, never
    /// their maximum. Each contributing number is already a high-water mark, so
    /// their median is a typical WORST case — which is what a reservation wants
    /// — and one context measured under saturation gets a single vote instead of
    /// setting every other machine's opening reservation.
    #[test]
    fn a_fleet_prior_takes_the_median_of_other_machines_high_water_marks() {
        let evidence = FleetEvidence {
            peaks: vec![11 * GIB, 13 * GIB, 15 * GIB, 15 * GIB, 64 * GIB],
            disks: vec![4 * GIB, 8 * GIB, 12 * GIB],
        };
        let borrowed = fleet_prior(&evidence, &class_prior(), Some(103 * GIB))
            .expect("three machines past the confidence floor is evidence");
        assert_eq!(borrowed.disk_growth_bytes, with_headroom(8 * GIB));
        assert_eq!(borrowed.concurrency_units, class_prior().concurrency_units);
    }

    /// A prior is a floor. Machines that all happened to run this command
    /// cheaply cannot talk a host into admitting more than a cold start allows.
    #[test]
    fn a_fleet_prior_never_lowers_the_class_floor() {
        let evidence = FleetEvidence {
            peaks: vec![100 * 1024 * 1024, 120 * 1024 * 1024],
            disks: Vec::new(),
        };
        assert_eq!(fleet_prior(&evidence, &class_prior(), None), None);
    }

    /// The quarantine that guards a machine's own observations guards a borrowed
    /// one with more force. A peak that would consume this machine describes
    /// somewhere else's saturation, or a machine this command has no business
    /// running on; adopting it as a prior would refuse the work here forever.
    #[test]
    fn a_borrowed_peak_that_would_consume_this_machine_is_refused() {
        let evidence = FleetEvidence {
            peaks: vec![60 * GIB],
            disks: Vec::new(),
        };
        let roomy = fleet_prior(&evidence, &class_prior(), Some(103 * GIB))
            .expect("a machine with room for it can hold this prior");
        assert_eq!(roomy.memory_bytes, with_headroom(60 * GIB));
        assert_eq!(
            fleet_prior(&evidence, &class_prior(), Some(64 * GIB)),
            None,
            "a prior that would take nine tenths of the host is not this host's prior"
        );
    }

    /// The bglab-sp1 case end to end: a machine with no history of its own, a
    /// fleet with plenty of it, and a reservation that reflects the second
    /// without ever claiming to be the first (CAIRN-4365).
    #[tokio::test]
    async fn a_cold_machine_borrows_the_fleets_evidence_without_calling_it_measured() {
        let db = Arc::new(
            cairn_core_base::storage::migrated_test_db("resource-profile-fleet-prior.db").await,
        );
        let identity = CommandResourceIdentity {
            version: 1,
            key: "test:rust".into(),
            suite: None,
        };
        let context = |executor_class: &str, os: &str, arch: &str| ProfileContext {
            executor_class: executor_class.into(),
            os: os.into(),
            arch: arch.into(),
            toolchain_fingerprint: "rust".into(),
        };
        // A brand-new linux/aarch64 machine, the first of its platform in the
        // fleet, so not one profile anywhere shares its context.
        let sp1 = context("sp1:sp1", "linux", "aarch64");
        for (elsewhere, peak) in [
            (context("local:colocated", "macos", "aarch64"), 11 * GIB),
            (context("bbs:bbs", "linux", "x86_64"), 15 * GIB),
            (context("fedora:fedora", "linux", "x86_64"), 13 * GIB),
        ] {
            for _ in 0..MIN_CONFIDENT_SAMPLES {
                update_profile(
                    db.clone(),
                    &identity,
                    &elsewhere,
                    10,
                    Some(peak),
                    Some(4 * GIB),
                    Some(300_000),
                )
                .await
                .unwrap();
            }
        }

        let prior = cold_start_prior(CellCommandClass::CargoTest, &capabilities());
        let resolved = resolve_reservation(
            db,
            Some(&identity),
            &sp1,
            prior.clone(),
            Some(103 * GIB),
            test_duration_context(),
        )
        .await;

        assert_eq!(
            resolved.rationale.fallback,
            Some(ReservationFallback::FleetPrior),
            "the record has to name where a number this large came from"
        );
        assert_eq!(
            resolved.reservation.memory_bytes,
            with_headroom(13 * GIB),
            "the median of what three other machines measured, with the usual headroom"
        );
        assert_eq!(
            resolved.reservation.source,
            ResourceReservationSource::Unmeasured,
            "another machine's history is not this machine's measurement"
        );
        assert!(
            resolved.learned_estimate.is_none(),
            "nothing was learned here, and the record must not imply otherwise"
        );
        assert!(
            !resolved.duration.is_learned(),
            "memory demand travels between machines; speed does not, and this \
             machine still has no idea how fast it runs this command"
        );
    }

    /// A prior that holds the number is not a measurement, whatever raised it.
    ///
    /// The executor holds resident UNMEASURED claims against its available
    /// memory, so this label is load-bearing rather than cosmetic: a prior
    /// returned as `Learned` switches that brake off for exactly the work it
    /// exists to brake.
    #[test]
    fn a_prior_that_holds_the_number_is_not_reported_as_measured() {
        let prior = ResourceReservation {
            stated: None,
            memory_bytes: 1_000,
            disk_growth_bytes: 200,
            concurrency_units: 1,
            source: ResourceReservationSource::Unmeasured,
            measured_peak_bytes: None,
            test_phase: None,
            admission: Default::default(),
        };
        let profile = |upper_peak_rss_bytes| ResourceProfile {
            sample_count: 50,
            upper_peak_rss_bytes,
            upper_disk_delta_bytes: Some(20),
            upper_duration_ms: Some(30),
            memory_kill: None,
        };

        let thin = reservation_for_profile(
            &ResourceProfile {
                sample_count: 1,
                ..profile(Some(10))
            },
            prior.clone(),
            None,
            false,
        );
        assert_eq!(thin.memory_bytes, prior.memory_bytes);
        assert_eq!(
            thin.source,
            ResourceReservationSource::Unmeasured,
            "one observation smaller than the prior did not set this number"
        );

        let quarantined =
            reservation_for_profile(&profile(Some(10_000)), prior.clone(), None, true);
        assert_eq!(
            quarantined.source,
            ResourceReservationSource::Unmeasured,
            "a quarantined peak leaves the prior standing, and a prior is not evidence"
        );

        let measured = reservation_for_profile(&profile(Some(10_000)), prior, None, false);
        assert_eq!(measured.source, ResourceReservationSource::Learned);
    }

    /// Two observations of one profile at once both count. Looped, from OS
    /// threads.
    #[test]
    fn concurrent_observations_increment_without_lost_updates() {
        let runtime = cairn_core_base::storage::race_runtime();
        let db = Arc::new(runtime.block_on(cairn_core_base::storage::migrated_test_db(
            "resource-profile-concurrency.db",
        )));
        let context = ProfileContext {
            executor_class: "device:executor".into(),
            os: "test-os".into(),
            arch: "test-arch".into(),
            toolchain_fingerprint: "toolchain".into(),
        };
        let metadata = CellExecutionMeta {
            executor_protocol_version: None,
            commands_exited_at_unix_ms: None,
            warmth: None,
            load_context: None,
            executor_id: "executor".into(),
            executor_device_id: "device".into(),
            executor_connection_generation: 1,
            cell_id: "slot".into(),
            cell_epoch: 1,
            started_at_unix_ms: 1,
            finished_at_unix_ms: 2,
            duration_ms: Some(10),
            peak_rss_bytes: Some(100),
            peak_physical_footprint_bytes: None,
            peak_process: None,
            cpu: None,
            allocation: None,
            disk_delta_bytes: Some(20),
            measurement_quality: None,
            environment_fingerprint: String::new(),
            verdict_platform: None,
            verdict_arch: None,
            verdict_environment_hash: None,
            sandbox: None,
            toolchain_fingerprint: None,
            containment: None,
            stop: None,
            cell_origin: None,
            test_phase: None,
            build_job_processes: None,
        };
        for round in 0..20 {
            let identity = CommandResourceIdentity {
                version: 1,
                key: format!("identity-{round}"),
                suite: None,
            };
            let (rt, db, identity, context, metadata) =
                (&runtime, &db, &identity, &context, &metadata);
            for observed in cairn_core_base::storage::race_on_threads((0..2).map(|_| {
                move || {
                    rt.block_on(update_profile(
                        db.clone(),
                        identity,
                        context,
                        metadata.finished_at_unix_ms,
                        metadata.peak_rss_bytes,
                        metadata.disk_delta_bytes,
                        metadata.duration_ms,
                    ))
                }
            })) {
                observed.unwrap();
            }
            let profile = runtime
                .block_on(load_profile(db.clone(), identity, context))
                .unwrap()
                .unwrap();
            assert_eq!(profile.sample_count, 2, "round {round}");
            assert_eq!(profile.upper_peak_rss_bytes, Some(100));
        }
    }

    #[tokio::test]
    async fn unavailable_disk_still_learns_duration_and_memory() {
        let db = Arc::new(
            cairn_core_base::storage::migrated_test_db("resource-profile-unavailable-disk.db")
                .await,
        );
        let identity = CommandResourceIdentity {
            version: 1,
            key: "check-resource".into(),
            suite: None,
        };
        let context = ProfileContext {
            executor_class: "device:executor".into(),
            os: "test-os".into(),
            arch: "test-arch".into(),
            toolchain_fingerprint: "toolchain".into(),
        };
        let metadata = CellExecutionMeta {
            executor_protocol_version: None,
            commands_exited_at_unix_ms: None,
            warmth: None,
            load_context: None,
            executor_id: "executor".into(),
            executor_device_id: "device".into(),
            executor_connection_generation: 1,
            cell_id: "slot".into(),
            cell_epoch: 1,
            started_at_unix_ms: 1,
            finished_at_unix_ms: 11,
            duration_ms: Some(10),
            peak_rss_bytes: Some(100),
            peak_physical_footprint_bytes: None,
            peak_process: None,
            cpu: None,
            allocation: None,
            disk_delta_bytes: None,
            measurement_quality: Some(ExecutionMeasurementQuality {
                duration: MeasurementQuality::Authoritative,
                memory: MeasurementQuality::Sampled,
                disk: MeasurementQuality::Unavailable,
                memory_platform: Some("test".into()),
                disk_boundary: "unavailable".into(),
            }),
            environment_fingerprint: String::new(),
            verdict_platform: None,
            verdict_arch: None,
            verdict_environment_hash: None,
            sandbox: None,
            toolchain_fingerprint: None,
            containment: None,
            stop: None,
            cell_origin: None,
            test_phase: None,
            build_job_processes: None,
        };

        observe_completed(
            db.clone(),
            Some(&identity),
            CellCommandClass::CargoTest,
            &context,
            &metadata,
            CompletionKind::Succeeded,
            CompletedSource::default(),
        )
        .await;
        observe_completed(
            db.clone(),
            Some(&identity),
            CellCommandClass::CargoTest,
            &context,
            &metadata,
            CompletionKind::Succeeded,
            CompletedSource::default(),
        )
        .await;
        let profile = load_profile(db.clone(), &identity, &context)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(profile.sample_count, 2);
        assert_eq!(profile.upper_duration_ms, Some(10));
        assert_eq!(profile.upper_peak_rss_bytes, Some(100));
        assert_eq!(profile.upper_disk_delta_bytes, None);

        let resolved = resolve_reservation(
            db,
            Some(&identity),
            &context,
            ResourceReservation {
                stated: None,
                memory_bytes: 1_000,
                disk_growth_bytes: 2_000,
                concurrency_units: 1,
                source: ResourceReservationSource::Unmeasured,
                measured_peak_bytes: None,
                test_phase: None,
                admission: Default::default(),
            },
            None,
            test_duration_context(),
        )
        .await;
        assert_eq!(resolved.reservation.disk_growth_bytes, 2_000);
        let estimate = resolved.learned_estimate.unwrap();
        assert_eq!(estimate.upper_duration_ms, Some(10));
        assert_eq!(estimate.upper_disk_growth_bytes, None);
    }

    /// A peak that nearly equals the machine's entire budget describes host
    /// saturation, not one command in isolation. The raw evidence stays visible
    /// in the rationale while admission falls back to the platform prior.
    #[tokio::test]
    async fn a_near_machine_total_memory_peak_is_quarantined_with_a_labeled_prior() {
        const GIB: u64 = 1024 * 1024 * 1024;
        let db = Arc::new(
            cairn_core_base::storage::migrated_test_db("resource-profile-memory-quarantine.db")
                .await,
        );
        let identity = CommandResourceIdentity {
            version: 1,
            key: "check:rust".into(),
            suite: None,
        };
        let context = ProfileContext {
            executor_class: "device:executor".into(),
            os: "linux".into(),
            arch: "x86_64".into(),
            toolchain_fingerprint: "rust".into(),
        };
        for finished in 1..=MIN_CONFIDENT_SAMPLES {
            update_profile(
                db.clone(),
                &identity,
                &context,
                finished,
                Some(99 * GIB),
                Some(GIB),
                Some(1_000),
            )
            .await
            .unwrap();
        }
        let prior = ResourceReservation {
            stated: None,
            memory_bytes: 2 * GIB,
            disk_growth_bytes: 4 * GIB,
            concurrency_units: 1,
            source: ResourceReservationSource::Unmeasured,
            measured_peak_bytes: None,
            test_phase: None,
            admission: Default::default(),
        };
        let resolved = resolve_reservation(
            db,
            Some(&identity),
            &context,
            prior.clone(),
            Some(100 * GIB),
            test_duration_context(),
        )
        .await;

        assert_eq!(resolved.reservation.memory_bytes, prior.memory_bytes);
        assert_eq!(
            resolved.rationale.fallback,
            Some(ReservationFallback::MemoryObservationQuarantined)
        );
        assert_eq!(resolved.rationale.upper_peak_rss_bytes, Some(99 * GIB));
    }

    /// The budget of the ~12 GiB host in cairn/4931's specimen B. Three quarters
    /// of it is exactly the 8,282,086,656 bytes that host reported as a cargo
    /// test's "required" memory, which was the clamp and not the measurement.
    const SPECIMEN_BUDGET: u64 = 11_042_782_208;
    const SPECIMEN_CAP: u64 = 8_282_086_656;

    async fn ceiling_for_local_peak(
        name: &str,
        samples: u64,
        peak: u64,
    ) -> ResolvedResourceProfile {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db(name).await);
        let identity = CommandResourceIdentity {
            version: 1,
            key: "test:rust".into(),
            suite: None,
        };
        let context = ProfileContext {
            executor_class: "bgsrv-ub:bgsrv-ub".into(),
            os: "linux".into(),
            arch: "x86_64".into(),
            toolchain_fingerprint: "rust".into(),
        };
        for finished in 1..=samples {
            update_profile(
                db.clone(),
                &identity,
                &context,
                finished,
                Some(peak),
                Some(GIB),
                Some(1_000),
            )
            .await
            .unwrap();
        }
        resolve_reservation(
            db,
            Some(&identity),
            &context,
            cold_start_prior(CellCommandClass::CargoTest, &capabilities()),
            Some(SPECIMEN_BUDGET),
            test_duration_context(),
        )
        .await
    }

    /// A measured demand above the single-request share is charged whole
    /// (cairn/8084) and says it is above the share, which is what lets
    /// placement prefer a machine that holds it within one. Its headroom
    /// stops at the budget: 8.5 GiB measured on this ~10.3 GiB machine, which
    /// ran it, is charged the whole budget and not priced off the machine.
    #[tokio::test]
    async fn a_measured_demand_above_the_cap_is_stated_and_charged_whole() {
        let peak = 8 * GIB;
        let resolved = ceiling_for_local_peak(
            "resource-profile-ceiling-measured.db",
            MIN_CONFIDENT_SAMPLES,
            peak,
        )
        .await;
        assert_eq!(resolved.reservation.memory_bytes, with_headroom(peak));
        assert!(resolved.reservation.memory_bytes > SPECIMEN_CAP);
        assert_eq!(
            resolved.memory_fit,
            MemoryFit::Exceeds(MemoryCeiling {
                estimate_bytes: with_headroom(peak),
                ceiling_bytes: SPECIMEN_CAP,
                killed_here: None,
            })
        );

        let near = 8 * GIB + GIB / 2;
        let resolved = ceiling_for_local_peak(
            "resource-profile-ceiling-near-budget.db",
            MIN_CONFIDENT_SAMPLES,
            near,
        )
        .await;
        assert_eq!(resolved.reservation.memory_bytes, SPECIMEN_BUDGET);
        assert_eq!(resolved.reservation.memory_charge_bytes(), SPECIMEN_BUDGET);
    }

    /// A prior is not a measurement, whatever it holds, and one that fits under
    /// the cap by construction never says the machine is too small.
    #[tokio::test]
    async fn a_number_the_prior_set_is_not_a_ceiling() {
        let unmeasured = ceiling_for_local_peak("resource-profile-ceiling-prior.db", 0, GIB).await;
        assert_eq!(
            unmeasured.rationale.fallback,
            Some(ReservationFallback::NoProfileRecorded)
        );
        assert_eq!(unmeasured.memory_fit, MemoryFit::Unknown);

        let thin_and_small =
            ceiling_for_local_peak("resource-profile-ceiling-thin.db", 1, 512 * 1024 * 1024).await;
        assert_eq!(
            thin_and_small.reservation.memory_bytes,
            cold_start_prior(CellCommandClass::CargoTest, &capabilities()).memory_bytes
        );
        assert_eq!(
            thin_and_small.memory_fit,
            MemoryFit::Holds,
            "a measured peak under the cap is evidence the machine can hold it"
        );
    }

    /// A machine with no history of its own is charged what the fleet
    /// measured, clamped to its cap, and the borrowed process-tree total does
    /// not decide its fit: that total grew with the width the measuring
    /// machine granted, which is how both Sparks were passed over for a lane
    /// that peaked at 15 GiB. The largest single process decides fit.
    #[tokio::test]
    async fn a_borrowed_tree_peak_prices_the_work_and_never_decides_its_fit() {
        let db = Arc::new(
            cairn_core_base::storage::migrated_test_db("resource-profile-ceiling-borrowed.db")
                .await,
        );
        let identity = CommandResourceIdentity {
            version: 1,
            key: "test:rust".into(),
            suite: None,
        };
        let context = |executor_class: &str| ProfileContext {
            executor_class: executor_class.into(),
            os: "linux".into(),
            arch: "x86_64".into(),
            toolchain_fingerprint: "rust".into(),
        };
        for elsewhere in ["bbs:bbs", "fedora:fedora"] {
            for finished in 1..=MIN_CONFIDENT_SAMPLES {
                update_profile(
                    db.clone(),
                    &identity,
                    &context(elsewhere),
                    finished,
                    Some(8 * GIB),
                    Some(GIB),
                    Some(1_000),
                )
                .await
                .unwrap();
            }
        }
        let resolved = resolve_reservation(
            db,
            Some(&identity),
            &context("bgsrv-ub:bgsrv-ub"),
            cold_start_prior(CellCommandClass::CargoTest, &capabilities()),
            Some(SPECIMEN_BUDGET),
            test_duration_context(),
        )
        .await;
        assert_eq!(resolved.reservation.memory_bytes, SPECIMEN_CAP);
        assert_eq!(resolved.memory_fit, MemoryFit::Unknown);
        assert_eq!(
            resolved.reservation.measured_peak_bytes, None,
            "a borrowed tree peak is another machine's width, not a measured peak here"
        );
    }

    fn process_demand(peak_bytes: u64, basis: ProcessDemandBasis) -> ProcessEvidence {
        ProcessEvidence {
            demand: Some(ProcessDemand {
                peak_bytes,
                name: Some("rustc".into()),
                suite: None,
                measured_on: None,
                kills_here: None,
                basis,
            }),
            ..ProcessEvidence::default()
        }
    }

    /// What admission charges a running command is measured, never declared:
    /// the larger of this machine's own tree peak and the largest process of
    /// this work measured on any platform; the largest process alone when the
    /// tree peak was quarantined or borrowed (and so is absent); never a class
    /// prior; and nothing when nothing was measured.
    #[test]
    fn the_measured_peak_is_the_larger_measurement_and_never_a_prior() {
        let here = process_demand(9 * GIB, ProcessDemandBasis::ThisPlatform);
        assert_eq!(
            measured_peak_bytes(Some(4 * GIB), &here, None),
            Some(with_headroom(9 * GIB))
        );
        assert_eq!(
            measured_peak_bytes(Some(20 * GIB), &here, None),
            Some(20 * GIB)
        );
        assert_eq!(
            measured_peak_bytes(None, &here, None),
            Some(with_headroom(9 * GIB)),
            "a quarantined or borrowed tree peak leaves the largest process standing"
        );
        let elsewhere = process_demand(
            9 * GIB,
            ProcessDemandBasis::OtherPlatform {
                platform: "aarch64".into(),
            },
        );
        assert_eq!(
            measured_peak_bytes(None, &elsewhere, None),
            Some(with_headroom(9 * GIB))
        );
        let prior = process_demand(
            9 * GIB,
            ProcessDemandBasis::ClassPrior {
                platform: None,
                compiles: None,
            },
        );
        assert_eq!(measured_peak_bytes(None, &prior, None), None);
        assert_eq!(
            measured_peak_bytes(None, &ProcessEvidence::default(), None),
            None
        );
    }

    /// A measurement is charged whole (cairn/8084), and only its headroom
    /// stops at the machine's budget, when the measurement under it fits
    /// there: never below the measurement, never at the single-request share.
    #[test]
    fn headroom_stops_at_the_budget_and_the_measurement_never_does() {
        let budget = 10 * GIB;
        assert_eq!(
            charged_measurement(7 * GIB, Some(budget)),
            with_headroom(7 * GIB),
            "8.75 GiB is above the 7.5 GiB share and under the budget: charged as measured"
        );
        assert!(charged_measurement(7 * GIB, Some(budget)) > memory_reservation_cap(budget));
        assert_eq!(charged_measurement(9 * GIB, Some(budget)), budget);
        assert_eq!(charged_measurement(budget, Some(budget)), budget);
        assert_eq!(
            charged_measurement(budget + 1, Some(budget)),
            with_headroom(budget + 1),
            "a measurement past the budget keeps its headroom"
        );
        assert_eq!(charged_measurement(9 * GIB, None), with_headroom(9 * GIB));
    }

    /// A stamped peak is the measurement, whatever the machine (cairn/8084).
    /// cairn/6498 held it to the single-request share because a 30.9 GiB rustc
    /// borrowed from Linux, stamped on a 24 GiB Mac, was admitted there and
    /// refused everything while it ran. The executor's budget now holds the
    /// stamp, so such work is refused on a machine it does not fit instead of
    /// admitted at a figure it never used.
    #[tokio::test]
    async fn a_stamped_peak_is_charged_whole() {
        let mut resolved = ceiling_for_local_peak(
            "resource-profile-stamped-peak-cap.db",
            MIN_CONFIDENT_SAMPLES,
            GIB,
        )
        .await;
        let borrowed = process_demand(
            30 * GIB,
            ProcessDemandBasis::OtherPlatform {
                platform: "linux".into(),
            },
        );
        resolved.process_evidence = borrowed.clone();
        resolved.reservation.measured_peak_bytes = None;
        let mut unsized_machine = resolved.clone();
        resolved.charge_measured_peak(Some(SPECIMEN_BUDGET), 8);
        assert_eq!(
            resolved.reservation.measured_peak_bytes,
            Some(with_headroom(30 * GIB))
        );
        assert!(resolved.reservation.memory_charge_bytes() > SPECIMEN_BUDGET);
        unsized_machine.charge_measured_peak(None, 8);
        assert_eq!(
            unsized_machine.reservation.measured_peak_bytes,
            measured_peak_bytes(None, &borrowed, None)
        );
    }

    /// cairn/5472's first specimen: bgsrv-ub had run the whole suite past the
    /// confidence floor with every peak filling the machine, so its own profile
    /// was confident and quarantined at once, and the 20+ GiB the rest of the
    /// fleet measured for the same command was never read: the work was charged
    /// its class prior and its fit was unknown. A quarantined peak does not
    /// speak for this machine's memory, and neither does the fleet's tree
    /// total; the protection this machine needs comes from the largest single
    /// process, which placement judges (`process_fit_tests`).
    #[tokio::test]
    async fn a_quarantined_machine_is_not_judged_by_the_fleets_tree_total() {
        let db = Arc::new(
            cairn_core_base::storage::migrated_test_db("resource-profile-quarantined-borrows.db")
                .await,
        );
        let identity = CommandResourceIdentity {
            version: 1,
            key: "test:rust".into(),
            suite: None,
        };
        let context = |executor_class: &str| ProfileContext {
            executor_class: executor_class.into(),
            os: "linux".into(),
            arch: "x86_64".into(),
            toolchain_fingerprint: "rust".into(),
        };
        for (executor_class, peak) in [
            ("bbs:bbs", 22 * GIB),
            ("fedora:fedora", 22 * GIB),
            ("bgsrv-ub:bgsrv-ub", SPECIMEN_BUDGET),
        ] {
            for finished in 1..=MIN_CONFIDENT_SAMPLES {
                update_profile(
                    db.clone(),
                    &identity,
                    &context(executor_class),
                    finished,
                    Some(peak),
                    Some(GIB),
                    Some(1_000),
                )
                .await
                .unwrap();
            }
        }
        let resolved = resolve_reservation(
            db,
            Some(&identity),
            &context("bgsrv-ub:bgsrv-ub"),
            cold_start_prior(CellCommandClass::CargoTest, &capabilities()),
            Some(SPECIMEN_BUDGET),
            test_duration_context(),
        )
        .await;
        assert_eq!(
            resolved.rationale.fallback,
            Some(ReservationFallback::MemoryObservationQuarantined),
            "its own peak is still not a demand"
        );
        assert_eq!(resolved.memory_fit, MemoryFit::Unknown);
    }

    /// bgsrv-ub, the 12.1 GiB host of cairn/5416's specimens.
    const SPECIMEN_TOTAL: u64 = 13_000_000_000;
    /// The `rustc` the kernel killed beside another compile: 3.4 GiB.
    const CROWDED_VICTIM: u64 = 3_650_722_201;

    fn killed_here() -> (CommandResourceIdentity, ProfileContext) {
        (
            CommandResourceIdentity {
                version: 1,
                key: "test:rust".into(),
                suite: None,
            },
            ProfileContext {
                executor_class: "bgsrv-ub:bgsrv-ub".into(),
                os: "linux".into(),
                arch: "x86_64".into(),
                toolchain_fingerprint: "rust".into(),
            },
        )
    }

    async fn resolve_killed(
        db: Arc<LocalDb>,
        identity: &CommandResourceIdentity,
        context: &ProfileContext,
    ) -> ResolvedResourceProfile {
        resolve_reservation(
            db,
            Some(identity),
            context,
            cold_start_prior(CellCommandClass::CargoTest, &capabilities()),
            Some(SPECIMEN_BUDGET),
            test_duration_context(),
        )
        .await
    }

    /// cairn/5416's first specimen. The tree's peak at the kill nears the whole
    /// budget, so the quarantine discards it and the work fell back to its 2
    /// GiB class prior, which fit the 2.5 GiB the machine had free. The
    /// victim's own size survives the quarantine and is what the next placement
    /// is charged.
    #[tokio::test]
    async fn a_kill_beside_other_work_floors_the_demand_the_quarantine_discarded() {
        let db = Arc::new(
            cairn_core_base::storage::migrated_test_db("resource-profile-oom-crowded.db").await,
        );
        let (identity, context) = killed_here();
        let mut killed = oom_killed_for_test(CROWDED_VICTIM, Some(SPECIMEN_TOTAL), 1, 10);
        killed.peak_rss_bytes = Some(SPECIMEN_BUDGET);
        observe_memory_kill(db.clone(), Some(&identity), &context, &killed).await;
        observe_completed(
            db.clone(),
            Some(&identity),
            CellCommandClass::CargoTest,
            &context,
            &killed,
            CompletionKind::Failed,
            CompletedSource::default(),
        )
        .await;

        let profile = load_profile(db.clone(), &identity, &context)
            .await
            .unwrap()
            .expect("the kill wrote the demand row");
        assert_eq!(profile.sample_count, 1, "the kill is not a second sample");

        let resolved = resolve_killed(db, &identity, &context).await;
        assert_eq!(
            resolved.rationale.fallback,
            Some(ReservationFallback::MemoryObservationQuarantined),
            "the tree's peak is still quarantined"
        );
        assert_eq!(resolved.reservation.memory_bytes, CROWDED_VICTIM);
        assert_eq!(
            resolved.reservation.source,
            ResourceReservationSource::Unmeasured,
            "a run that died growing measured a floor, not an upper bound"
        );
        assert_eq!(
            resolved.memory_fit,
            MemoryFit::Unknown,
            "a floor under the cap is not proof the machine holds the command"
        );
    }

    /// The suite ledger keeps the newest event with its recorded cause and
    /// ignores a late delivery of an older one; a kill's floor is the larger
    /// of the historical victim maximum and the event's own victim.
    #[test]
    fn suite_ledger_keeps_the_newest_event_and_floors_on_the_largest_victim() {
        let event = |at, victim, bound: Option<u64>| MemoryKillEvent {
            pid: Some(1),
            victim_resident_bytes: Some(victim),
            killed_at_unix_ms: at,
            bound_bytes: bound,
            cause: if bound.is_some() {
                MemoryKillCause::ExecutorCgroup
            } else {
                MemoryKillCause::Unknown
            },
        };
        let kill = |event| SuiteKill {
            event: Some(event),
            machine_total_bytes: Some(64 * GIB),
            admission: KillAdmission {
                co_resident_commands: Some(0),
                memory_brake: true,
            },
        };
        let unit = event(2, 3 * GIB, Some(46 * GIB));
        let ledger = SuiteKills::default()
            .fold(&kill(event(1, GIB, None)), 1)
            .fold(&kill(unit), 2);
        assert_eq!(ledger.event, Some(unit));
        assert_eq!(ledger.alone, 2);
        assert_eq!(
            ledger.clone().fold(&kill(event(1, 9 * GIB, None)), 1),
            ledger,
            "late delivery of an older kill changes nothing"
        );
        let floor = |historical| {
            kill_floor(&MemoryKill {
                victim_resident_bytes: historical,
                killed_at_unix_ms: 2,
                alone_on_machine_bytes: None,
                event: Some(unit),
            })
        };
        assert_eq!(floor(GIB), 3 * GIB);
        assert_eq!(floor(5 * GIB), 5 * GIB);
    }

    /// Start-time isolation does not establish a host-sized demand. Exact
    /// events remain separate when a later kill has a smaller victim.
    #[tokio::test]
    async fn start_alone_unit_kill_retains_victim_and_exact_events_not_host_floor() {
        let db = Arc::new(
            cairn_core_base::storage::migrated_test_db("resource-profile-oom-alone.db").await,
        );
        let (identity, context) = killed_here();
        let victim = 6_871_947_673;
        for (at, rss, bound) in [
            (10, victim, Some(8 * GIB)),
            (20, victim / 2, None),
            (20, victim / 2, None),
        ] {
            let mut meta = oom_killed_for_test(rss, Some(SPECIMEN_TOTAL), 0, at);
            if let Some(CommandStop::OomKilled { bound_bytes, .. }) = meta.stop.as_mut() {
                *bound_bytes = bound;
            }
            observe_memory_kill(db.clone(), Some(&identity), &context, &meta).await;
        }
        let resolved = resolve_killed(db.clone(), &identity, &context).await;
        assert!(!matches!(resolved.memory_fit, MemoryFit::Exceeds(_)));
        assert_eq!(resolved.reservation.memory_bytes, victim);
        let kill = resolved.rationale.memory_kill.unwrap();
        assert_eq!(kill.alone_on_machine_bytes, None);
        assert_eq!(kill.victim_resident_bytes, victim);
        let event = kill.event.unwrap();
        assert_eq!(event.victim_resident_bytes, Some(victim / 2));
        assert_eq!(event.killed_at_unix_ms, 20);
        assert_eq!(event.cause, MemoryKillCause::Unknown);
        assert_eq!(event.bound_bytes, None);
        let events = db.read(|conn| Box::pin(async move {
            let mut rows = conn.query("SELECT event_json FROM memory_kill_events WHERE scope_kind='command' ORDER BY killed_at_unix_ms", ()).await?;
            let mut events = Vec::new();
            while let Some(row) = rows.next().await? { events.push(row.get::<String>(0)?); }
            Ok(events)
        })).await.unwrap();
        assert_eq!(events.len(), 2);
        let first: MemoryKillEvent = serde_json::from_str(&events[0]).unwrap();
        assert_eq!(first.victim_resident_bytes, Some(victim));
        assert_eq!(first.bound_bytes, Some(8 * GIB));
        assert_eq!(first.cause, MemoryKillCause::ExecutorCgroup);
    }

    /// An item of a parallel batch ran beside its siblings, whatever the load
    /// context taken at the batch's start says; and a run the kernel did not
    /// kill records nothing.
    #[tokio::test]
    async fn only_an_out_of_memory_kill_with_nothing_beside_it_is_alone() {
        let db = Arc::new(
            cairn_core_base::storage::migrated_test_db("resource-profile-oom-siblings.db").await,
        );
        let (identity, context) = killed_here();
        let mut not_killed = oom_killed_for_test(CROWDED_VICTIM, Some(SPECIMEN_TOTAL), 0, 5);
        not_killed.stop = None;
        observe_memory_kill(db.clone(), Some(&identity), &context, &not_killed).await;
        assert!(load_profile(db.clone(), &identity, &context)
            .await
            .unwrap()
            .is_none());

        observe_memory_kill(
            db.clone(),
            Some(&identity),
            &context,
            &oom_killed_for_test(CROWDED_VICTIM, Some(SPECIMEN_TOTAL), 0, 10),
        )
        .await;
        let kill = load_profile(db, &identity, &context)
            .await
            .unwrap()
            .unwrap()
            .memory_kill
            .unwrap();
        assert_eq!(kill.victim_resident_bytes, CROWDED_VICTIM);
        assert_eq!(kill.alone_on_machine_bytes, None);
    }

    fn duration_context() -> ProfileContext {
        ProfileContext {
            executor_class: "device:executor".into(),
            os: "linux".into(),
            arch: "x86_64".into(),
            toolchain_fingerprint: "rust".into(),
        }
    }

    fn duration_identity() -> CommandResourceIdentity {
        CommandResourceIdentity {
            version: 1,
            key: "check:rust".into(),
            suite: None,
        }
    }

    /// A completion the executor measured, at a stated warmth.
    fn completion(
        warmth: Option<ExecutionWarmth>,
        finished: u64,
        duration_ms: u64,
    ) -> CellExecutionMeta {
        CellExecutionMeta {
            executor_protocol_version: None,
            commands_exited_at_unix_ms: None,
            warmth,
            load_context: Some(ExecutionLoadContext::default()),
            environment_fingerprint: String::new(),
            executor_id: "executor".into(),
            executor_device_id: "device".into(),
            executor_connection_generation: 1,
            cell_id: "slot".into(),
            cell_epoch: 1,
            started_at_unix_ms: finished.saturating_sub(duration_ms),
            finished_at_unix_ms: finished,
            duration_ms: Some(duration_ms),
            peak_rss_bytes: Some(100),
            peak_physical_footprint_bytes: None,
            peak_process: None,
            cpu: None,
            allocation: None,
            disk_delta_bytes: Some(20),
            measurement_quality: Some(ExecutionMeasurementQuality {
                duration: MeasurementQuality::Authoritative,
                memory: MeasurementQuality::Sampled,
                disk: MeasurementQuality::Sampled,
                memory_platform: Some("test".into()),
                disk_boundary: "cell".into(),
            }),
            verdict_platform: None,
            verdict_arch: None,
            verdict_environment_hash: None,
            sandbox: None,
            toolchain_fingerprint: None,
            containment: None,
            stop: None,
            cell_origin: None,
            test_phase: None,
            build_job_processes: None,
        }
    }

    /// The failure this whole stratification exists to prevent: an incremental
    /// compile against a populated target directory and a full one against an
    /// empty one are different work, and a single averaged number describes
    /// neither. A machine that has just built this tree must not be predicted at
    /// its cold-start speed, nor an empty one at its warm speed.
    #[tokio::test]
    async fn warm_and_cold_observations_of_one_command_never_mix() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("duration-warmth.db").await);
        let identity = duration_identity();
        let context = duration_context();

        for finished in 1..=3 {
            observe_completed(
                db.clone(),
                Some(&identity),
                CellCommandClass::CargoTest,
                &context,
                &completion(Some(ExecutionWarmth::Cold), finished, 300_000),
                CompletionKind::Succeeded,
                CompletedSource::default(),
            )
            .await;
            observe_completed(
                db.clone(),
                Some(&identity),
                CellCommandClass::CargoTest,
                &context,
                &completion(Some(ExecutionWarmth::PreparedWarmSlot), finished, 20_000),
                CompletionKind::Succeeded,
                CompletedSource::default(),
            )
            .await;
        }

        let cold = resolve_duration(
            db.clone(),
            Some(&identity),
            &context,
            ExecutionWarmth::Cold,
            CellCommandClass::CargoTest,
            10,
        )
        .await;
        let warm = resolve_duration(
            db.clone(),
            Some(&identity),
            &context,
            ExecutionWarmth::PreparedWarmSlot,
            CellCommandClass::CargoTest,
            10,
        )
        .await;
        assert_eq!(cold.predicted_ms, 300_000);
        assert_eq!(warm.predicted_ms, 20_000);
        assert!(cold.is_learned() && warm.is_learned());
        assert_eq!(cold.warmth, ExecutionWarmth::Cold);
        assert_eq!(warm.warmth, ExecutionWarmth::PreparedWarmSlot);

        // The reservation half saw every one of those six executions: memory
        // demand does not depend on what was already on disk, so splitting it by
        // warmth would only make the high-water mark cover less.
        let profile = load_profile(db, &identity, &context)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(profile.sample_count, 6);
    }

    /// A compile that set its own build jobs, bounded or alone, ran at a width
    /// nothing priced: it teaches the machine's speed nothing, while the
    /// reservation still keeps its duration high-water mark. The marker is the
    /// batch's, so a non-compile item beside it still learns its speed.
    #[tokio::test]
    async fn a_run_that_set_its_own_jobs_teaches_no_speed() {
        use cairn_common::executor_protocol::{
            BuildJobs, ExecutionAllocation, JobsSetBy, NoCapReason,
        };
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("duration-own-jobs.db").await);
        let identity = duration_identity();
        let context = duration_context();
        for (finished, set_by) in [
            (1, JobsSetBy::Environment),
            (2, JobsSetBy::Flag),
            (3, JobsSetBy::Environment),
        ] {
            let marked = CellExecutionMeta {
                allocation: Some(
                    ExecutionAllocation::uncapped(14, NoCapReason::CapNotImplemented, None, 1)
                        .with_build_jobs(BuildJobs {
                            command_sets_jobs: Some(set_by),
                            ..BuildJobs::new(14)
                        }),
                ),
                ..completion(Some(ExecutionWarmth::Cold), finished, 900_000)
            };
            observe_completed(
                db.clone(),
                Some(&identity),
                CellCommandClass::CargoTest,
                &context,
                &marked,
                CompletionKind::Succeeded,
                CompletedSource::default(),
            )
            .await;
        }
        let speed = resolve_duration(
            db.clone(),
            Some(&identity),
            &context,
            ExecutionWarmth::Cold,
            CellCommandClass::CargoTest,
            10,
        )
        .await;
        assert!(!speed.is_learned(), "{speed:?}");
        let profile = load_profile(db.clone(), &identity, &context)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(profile.sample_count, 3);
        assert_eq!(profile.upper_duration_ms, Some(900_000));

        // A Vitest item of the same batch carries the cargo sibling's marker.
        let vitest = CommandResourceIdentity {
            version: 1,
            key: "vitest".into(),
            suite: None,
        };
        for finished in 1..=3 {
            let beside = CellExecutionMeta {
                allocation: Some(
                    ExecutionAllocation::uncapped(14, NoCapReason::CapNotImplemented, None, 1)
                        .with_build_jobs(BuildJobs {
                            command_sets_jobs: Some(JobsSetBy::Flag),
                            ..BuildJobs::new(14)
                        }),
                ),
                ..completion(Some(ExecutionWarmth::Cold), finished, 40_000)
            };
            observe_completed(
                db.clone(),
                Some(&vitest),
                CellCommandClass::Vitest,
                &context,
                &beside,
                CompletionKind::Succeeded,
                CompletedSource::default(),
            )
            .await;
        }
        let speed = resolve_duration(
            db,
            Some(&vitest),
            &context,
            ExecutionWarmth::Cold,
            CellCommandClass::Vitest,
            10,
        )
        .await;
        assert!(speed.is_learned(), "{speed:?}");
        assert_eq!(speed.predicted_ms, 40_000);
    }

    /// A duration profile describes one machine on one platform. Reading a
    /// Linux observation as evidence about a macOS host is how a fleet predicts
    /// speeds nobody ever measured.
    #[tokio::test]
    async fn a_duration_learned_in_one_context_does_not_answer_for_another() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("duration-context.db").await);
        let identity = duration_identity();
        let here = duration_context();
        for finished in 1..=3 {
            observe_completed(
                db.clone(),
                Some(&identity),
                CellCommandClass::CargoTest,
                &here,
                &completion(Some(ExecutionWarmth::Cold), finished, 50_000),
                CompletionKind::Succeeded,
                CompletedSource::default(),
            )
            .await;
        }

        for elsewhere in [
            ProfileContext {
                os: "macos".into(),
                ..here.clone()
            },
            ProfileContext {
                arch: "aarch64".into(),
                ..here.clone()
            },
            ProfileContext {
                toolchain_fingerprint: "rust,node".into(),
                ..here.clone()
            },
            ProfileContext {
                executor_class: "other-device:executor".into(),
                ..here.clone()
            },
        ] {
            let estimate = resolve_duration(
                db.clone(),
                Some(&identity),
                &elsewhere,
                ExecutionWarmth::Cold,
                CellCommandClass::CargoTest,
                10,
            )
            .await;
            assert_eq!(
                estimate.source,
                DurationEvidence::Unmeasured,
                "{elsewhere:?} inherited a prediction it never earned"
            );
            assert_eq!(estimate.fallback, Some(DurationFallback::NoProfileRecorded));
        }
    }

    /// The specimen: one forty-minute run on a machine that was swapping must
    /// not become that machine's answer for the next hour. A median over a
    /// bounded window rejects it, and later observations push it out entirely.
    #[tokio::test]
    async fn one_extreme_observation_never_becomes_the_prediction() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("duration-outlier.db").await);
        let identity = duration_identity();
        let context = duration_context();
        let predict = |db: Arc<LocalDb>,
                       identity: CommandResourceIdentity,
                       context: ProfileContext| async move {
            resolve_duration(
                db,
                Some(&identity),
                &context,
                ExecutionWarmth::Cold,
                CellCommandClass::CargoTest,
                100,
            )
            .await
        };

        for finished in 1..=2 {
            observe_completed(
                db.clone(),
                Some(&identity),
                CellCommandClass::CargoTest,
                &context,
                &completion(Some(ExecutionWarmth::Cold), finished, 60_000),
                CompletionKind::Succeeded,
                CompletedSource::default(),
            )
            .await;
        }
        observe_completed(
            db.clone(),
            Some(&identity),
            CellCommandClass::CargoTest,
            &context,
            &completion(Some(ExecutionWarmth::Cold), 3, 2_400_000),
            CompletionKind::Succeeded,
            CompletedSource::default(),
        )
        .await;
        let with_outlier = predict(db.clone(), identity.clone(), context.clone()).await;
        assert_eq!(
            with_outlier.predicted_ms, 60_000,
            "the median holds the line at the two representative runs"
        );

        // Enough later observations to advance the window past the outlier. The
        // sample count keeps rising, so the profile does not forget that it has
        // history -- only that the outlier is no longer part of it.
        for finished in 4..=(4 + DURATION_SAMPLE_WINDOW as u64) {
            observe_completed(
                db.clone(),
                Some(&identity),
                CellCommandClass::CargoTest,
                &context,
                &completion(Some(ExecutionWarmth::Cold), finished, 55_000),
                CompletionKind::Succeeded,
                CompletedSource::default(),
            )
            .await;
        }
        let displaced = predict(db.clone(), identity.clone(), context.clone()).await;
        assert_eq!(displaced.predicted_ms, 55_000);
        assert!(
            displaced.sample_count > DURATION_SAMPLE_WINDOW as u64,
            "the window is bounded; the history behind it is not"
        );
        let stored = load_duration_profile(db, &identity, &context, ExecutionWarmth::Cold)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.recent_ms.len(), DURATION_SAMPLE_WINDOW);
        assert!(
            !stored.recent_ms.contains(&2_400_000),
            "the outlier aged out by sample count, not by clock"
        );
    }

    /// Every way a lookup can come back with nothing is a labeled prior that
    /// names which nothing it found. None of them is silence, and none of them
    /// is a number presented as a measurement.
    #[tokio::test]
    async fn every_absent_duration_is_a_named_prior() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("duration-absences.db").await);
        let identity = duration_identity();
        let context = duration_context();

        let anonymous = resolve_duration(
            db.clone(),
            None,
            &context,
            ExecutionWarmth::Cold,
            CellCommandClass::CargoTest,
            10,
        )
        .await;
        assert_eq!(
            anonymous.fallback,
            Some(DurationFallback::NoCommandIdentity)
        );
        assert_eq!(
            anonymous.predicted_ms,
            duration_prior(CellCommandClass::CargoTest)
        );
        assert_eq!(anonymous.sample_count, 0);

        let unseen = resolve_duration(
            db.clone(),
            Some(&identity),
            &context,
            ExecutionWarmth::Cold,
            CellCommandClass::Typecheck,
            10,
        )
        .await;
        assert_eq!(unseen.fallback, Some(DurationFallback::NoProfileRecorded));
        assert_eq!(
            unseen.predicted_ms,
            duration_prior(CellCommandClass::Typecheck),
            "the prior is a class prior, so it differs by class and not by machine"
        );

        for finished in 1..=(MIN_CONFIDENT_DURATION_SAMPLES - 1) {
            observe_completed(
                db.clone(),
                Some(&identity),
                CellCommandClass::CargoTest,
                &context,
                &completion(Some(ExecutionWarmth::Cold), finished, 1_000),
                CompletionKind::Succeeded,
                CompletedSource::default(),
            )
            .await;
        }
        let thin = resolve_duration(
            db.clone(),
            Some(&identity),
            &context,
            ExecutionWarmth::Cold,
            CellCommandClass::CargoTest,
            10,
        )
        .await;
        assert_eq!(thin.fallback, Some(DurationFallback::BelowConfidenceFloor));
        assert_eq!(thin.source, DurationEvidence::Unmeasured);
        assert_ne!(
            thin.predicted_ms, 1_000,
            "under the floor a median cannot reject an outlier, so it is not consulted"
        );

        observe_completed(
            db.clone(),
            Some(&identity),
            CellCommandClass::CargoTest,
            &context,
            &completion(
                Some(ExecutionWarmth::Cold),
                MIN_CONFIDENT_DURATION_SAMPLES,
                1_000,
            ),
            CompletionKind::Succeeded,
            CompletedSource::default(),
        )
        .await;
        let learned = resolve_duration(
            db.clone(),
            Some(&identity),
            &context,
            ExecutionWarmth::Cold,
            CellCommandClass::CargoTest,
            10,
        )
        .await;
        assert_eq!(learned.source, DurationEvidence::Learned);
        assert_eq!(learned.predicted_ms, 1_000);

        // Silence is not evidence of continuity: a machine's toolchain, caches,
        // and disk all move, and a prediction older than the age limit is
        // describing a machine that no longer exists.
        let stale = resolve_duration(
            db,
            Some(&identity),
            &context,
            ExecutionWarmth::Cold,
            CellCommandClass::CargoTest,
            MIN_CONFIDENT_DURATION_SAMPLES + DURATION_PROFILE_STALE_AFTER_MS + 1,
        )
        .await;
        assert_eq!(stale.fallback, Some(DurationFallback::ProfileTooOld));
        assert_eq!(stale.source, DurationEvidence::Unmeasured);
    }

    /// An execution that makes no warmth claim is charged against the
    /// reservation profile -- memory demand does not depend on knowing why --
    /// but teaches the predictor nothing. Filing it under a guessed warmth is
    /// exactly how warm and cold profiles contaminate each other.
    #[tokio::test]
    async fn an_execution_without_a_warmth_claim_teaches_the_predictor_nothing() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("duration-unclaimed.db").await);
        let identity = duration_identity();
        let context = duration_context();
        for finished in 1..=5 {
            observe_completed(
                db.clone(),
                Some(&identity),
                CellCommandClass::CargoTest,
                &context,
                &completion(None, finished, 42_000),
                CompletionKind::Succeeded,
                CompletedSource::default(),
            )
            .await;
        }

        assert_eq!(
            load_profile(db.clone(), &identity, &context)
                .await
                .unwrap()
                .unwrap()
                .sample_count,
            5
        );
        for warmth in [
            ExecutionWarmth::Cold,
            ExecutionWarmth::RepositoryOnly,
            ExecutionWarmth::PreparedWarmSlot,
        ] {
            assert!(
                load_duration_profile(db.clone(), &identity, &context, warmth)
                    .await
                    .unwrap()
                    .is_none(),
                "an unattributable duration must not land in any warmth's profile"
            );
        }
    }

    /// A window the store can no longer parse is an empty window, not a
    /// zero-length run. The caller then reads too few samples and falls back to
    /// the labeled prior, which is the honest answer to a store that has stopped
    /// making sense.
    #[test]
    fn an_undecodable_window_is_empty_rather_than_instantaneous() {
        assert!(decode_window("not json").is_empty());
    }

    #[tokio::test]
    async fn contention_curve_falls_back_from_machine_to_global_to_labeled_prior() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("contention-fallback.db").await);
        let load = ExecutionLoadContext {
            co_resident_compile_jobs: 2,
            co_resident_light_jobs: 0,
            cpu_utilization_millis: Some(700),
            io_pressure_full_millis: None,
            memory_pressure_full_millis: None,
            host_stall_stale: false,
        };
        let target = duration_context();
        assert_eq!(
            resolve_contention(db.clone(), &target, &load, 10)
                .await
                .source,
            ContentionEvidence::Prior
        );

        let other = ProfileContext {
            executor_class: "other:executor".into(),
            ..target.clone()
        };
        for finished in 1..=MIN_CONTENTION_SAMPLES as u64 {
            record_contention(db.clone(), &other, &load, finished, 1_500)
                .await
                .unwrap();
        }
        let global = resolve_contention(db.clone(), &target, &load, 10).await;
        assert_eq!(
            (global.source, global.multiplier_millis),
            (ContentionEvidence::Global, 1_500)
        );

        for finished in 4..=(3 + MIN_CONTENTION_SAMPLES as u64) {
            record_contention(db.clone(), &target, &load, finished, 1_900)
                .await
                .unwrap();
        }
        let machine = resolve_contention(db, &target, &load, 10).await;
        assert_eq!(
            (machine.source, machine.multiplier_millis),
            (ContentionEvidence::Machine, 1_900)
        );
    }

    const MARKER: &str = "CAIRN_CHECK_RESULT_JSON=";

    /// What a runner script prints when it decides there is nothing to check.
    fn no_op_output() -> String {
        format!(
            "ℹ️  none of the 3 changed file(s) belong to a cargo crate — nothing to run.\n{MARKER}{}",
            r#"{"schemaVersion":1,"parser":"nextest","complete":true,"selection":"empty","tests":[],"undeclaredSkips":0}"#
        )
    }

    fn full_run_output() -> String {
        format!(
            "Summary [ 400.000s] 3227 tests run: 3227 passed\n{MARKER}{}",
            r#"{"schemaVersion":1,"parser":"nextest","complete":true,"selection":"full","tests":[],"undeclaredSkips":0}"#
        )
    }

    fn loaded(meta: CellExecutionMeta) -> CellExecutionMeta {
        CellExecutionMeta {
            load_context: Some(ExecutionLoadContext {
                co_resident_compile_jobs: 2,
                co_resident_light_jobs: 0,
                cpu_utilization_millis: None,
                io_pressure_full_millis: None,
                memory_pressure_full_millis: None,
                host_stall_stale: false,
            }),
            ..meta
        }
    }

    #[test]
    fn a_completion_is_classified_by_its_exit_first_and_its_declared_selection_second() {
        let filtered = full_run_output().replace("\"full\"", "\"filtered\"");
        let cases = [
            (true, "ok".to_string(), CompletionKind::Succeeded),
            (true, no_op_output(), CompletionKind::SelectedNothing),
            (true, full_run_output(), CompletionKind::Succeeded),
            (true, filtered, CompletionKind::Succeeded),
            // A nextest filterset that matched nothing exits 4 and still compiled
            // what it selected; its memory is worth keeping.
            (false, no_op_output(), CompletionKind::Failed),
            (
                true,
                format!("{MARKER}{{\"schemaVersion\":1,\"selection\":"),
                CompletionKind::Succeeded,
            ),
            // Only the structured declaration counts, never the prose.
            (
                true,
                "ℹ️  nothing to run.".to_string(),
                CompletionKind::Succeeded,
            ),
        ];
        for (succeeded, output, expected) in cases {
            assert_eq!(
                CompletionKind::classify(succeeded, &output),
                expected,
                "succeeded={succeeded} output={output:?}"
            );
        }
    }

    /// A build that died four seconds in measured how fast this machine fails,
    /// not how long the suite takes. Its memory peak was real demand, though,
    /// and the reservation keeps it.
    #[tokio::test]
    async fn a_failed_completion_never_teaches_the_predictor() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("duration-failed.db").await);
        let identity = duration_identity();
        let context = duration_context();
        let warmth = ExecutionWarmth::PreparedWarmSlot;
        for finished in 1..=3 {
            observe_completed(
                db.clone(),
                Some(&identity),
                CellCommandClass::CargoTest,
                &context,
                &completion(Some(warmth), finished, 400_000),
                CompletionKind::Succeeded,
                CompletedSource::default(),
            )
            .await;
        }
        let before = load_duration_profile(db.clone(), &identity, &context, warmth)
            .await
            .unwrap()
            .unwrap();

        for finished in 4..=8 {
            let mut failed = completion(Some(warmth), finished, 4_000);
            failed.peak_rss_bytes = Some(500);
            observe_completed(
                db.clone(),
                Some(&identity),
                CellCommandClass::CargoTest,
                &context,
                &failed,
                CompletionKind::Failed,
                CompletedSource::default(),
            )
            .await;
        }

        assert_eq!(
            load_duration_profile(db.clone(), &identity, &context, warmth)
                .await
                .unwrap()
                .unwrap(),
            before,
            "a failure must not enter the duration window"
        );
        let predicted = resolve_duration(
            db.clone(),
            Some(&identity),
            &context,
            warmth,
            CellCommandClass::CargoTest,
            10,
        )
        .await;
        assert_eq!(predicted.predicted_ms, 400_000);
        let profile = load_profile(db, &identity, &context)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(profile.sample_count, 8, "memory was learned from every run");
        assert_eq!(profile.upper_peak_rss_bytes, Some(500));
        assert_eq!(
            profile.upper_duration_ms,
            Some(400_000),
            "the duration high-water mark does not decay toward a failure"
        );
    }

    /// A lane that tested nothing is not a sample of anything about the work
    /// class, including its memory: recorded, each would decay the high-water
    /// mark toward the footprint of a script deciding to do nothing.
    #[tokio::test]
    async fn a_lane_that_selected_nothing_teaches_nothing() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("duration-no-op.db").await);
        let identity = duration_identity();
        let context = duration_context();
        let warmth = ExecutionWarmth::PreparedWarmSlot;
        let idle = ExecutionLoadContext::default();
        for finished in 1..=3 {
            observe_completed(
                db.clone(),
                Some(&identity),
                CellCommandClass::CargoTest,
                &context,
                &completion(Some(warmth), finished, 400_000),
                CompletionKind::Succeeded,
                CompletedSource::default(),
            )
            .await;
        }
        let snapshot = |db: Arc<LocalDb>| {
            let identity = identity.clone();
            let context = context.clone();
            let idle = idle.clone();
            async move {
                (
                    load_duration_profile(db.clone(), &identity, &context, warmth)
                        .await
                        .unwrap(),
                    load_profile(db.clone(), &identity, &context).await.unwrap(),
                    load_contention_profile(db.clone(), &context.executor_class, &idle)
                        .await
                        .unwrap(),
                    load_contention_profile(db, "*", &idle).await.unwrap(),
                )
            }
        };
        let before = snapshot(db.clone()).await;
        assert!(before.0.is_some() && before.1.is_some() && before.2.is_some());

        for finished in 4..=13 {
            let mut no_op = completion(Some(warmth), finished, 250);
            no_op.peak_rss_bytes = Some(1);
            observe_completed(
                db.clone(),
                Some(&identity),
                CellCommandClass::CargoTest,
                &context,
                &no_op,
                CompletionKind::SelectedNothing,
                CompletedSource::default(),
            )
            .await;
        }

        assert_eq!(snapshot(db).await, before);
    }

    /// Contention divides a loaded run's duration by the idle baseline, so a
    /// failure under load would record how much slower failing is than
    /// succeeding. It records nothing; a success under the same load does.
    #[tokio::test]
    async fn a_failed_run_under_load_records_no_contention_sample() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("contention-failed.db").await);
        let identity = duration_identity();
        let context = duration_context();
        let warmth = ExecutionWarmth::PreparedWarmSlot;
        for finished in 1..=3 {
            observe_completed(
                db.clone(),
                Some(&identity),
                CellCommandClass::CargoTest,
                &context,
                &completion(Some(warmth), finished, 400_000),
                CompletionKind::Succeeded,
                CompletedSource::default(),
            )
            .await;
        }
        let under_load = loaded(completion(Some(warmth), 4, 4_000));
        let load = under_load.load_context.clone().unwrap();
        observe_completed(
            db.clone(),
            Some(&identity),
            CellCommandClass::CargoTest,
            &context,
            &under_load,
            CompletionKind::Failed,
            CompletedSource::default(),
        )
        .await;
        for key in [context.executor_class.as_str(), "*"] {
            assert!(
                load_contention_profile(db.clone(), key, &load)
                    .await
                    .unwrap()
                    .is_none(),
                "{key}: a failure under load is not a slowdown sample"
            );
        }

        observe_completed(
            db.clone(),
            Some(&identity),
            CellCommandClass::CargoTest,
            &context,
            &loaded(completion(Some(warmth), 5, 800_000)),
            CompletionKind::Succeeded,
            CompletedSource::default(),
        )
        .await;
        let machine = load_contention_profile(db, &context.executor_class, &load)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(machine.recent_multiplier_millis, vec![2_000]);
    }

    fn under_stall(
        mut meta: CellExecutionMeta,
        co_resident_compile_jobs: u32,
        io_pressure_full_millis: Option<u32>,
    ) -> CellExecutionMeta {
        meta.load_context = Some(ExecutionLoadContext {
            co_resident_compile_jobs,
            io_pressure_full_millis,
            ..ExecutionLoadContext::default()
        });
        meta
    }

    /// The stall a run began under is divided out of what it teaches, by the
    /// curve placement prices stall with, so a machine is charged for it once:
    /// from the reading current when work is placed. At bbs's 10-15 reading
    /// (23% of the time fully stalled on I/O), three idle 10 s runs teach a
    /// 7.7 s baseline, which a placement at the same stall prices back to
    /// 10 s. The same runs on a machine with no stall reading teach 10 s: the
    /// count-only model, unchanged, and unmeasured never read as unstalled.
    #[tokio::test]
    async fn a_stalled_run_teaches_the_speed_the_machine_has_unstalled() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("duration-destalled.db").await);
        let identity = duration_identity();
        let warmth = ExecutionWarmth::PreparedWarmSlot;
        let measuring = duration_context();
        let unmeasuring = ProfileContext {
            executor_class: "mac-device:mac".into(),
            os: "macos".into(),
            ..duration_context()
        };
        for finished in 1..=3 {
            for (context, stall) in [(&measuring, Some(230)), (&unmeasuring, None)] {
                observe_completed(
                    db.clone(),
                    Some(&identity),
                    CellCommandClass::CargoTest,
                    context,
                    &under_stall(completion(Some(warmth), finished, 10_000), 0, stall),
                    CompletionKind::Succeeded,
                    CompletedSource::default(),
                )
                .await;
            }
        }
        let stalled = resolve_duration(
            db.clone(),
            Some(&identity),
            &measuring,
            warmth,
            CellCommandClass::CargoTest,
            10,
        )
        .await;
        let unmeasured = resolve_duration(
            db.clone(),
            Some(&identity),
            &unmeasuring,
            warmth,
            CellCommandClass::CargoTest,
            10,
        )
        .await;
        assert!(stalled.is_learned() && unmeasured.is_learned());
        assert_eq!(stalled.predicted_ms, 7_700);
        assert_eq!(unmeasured.predicted_ms, 10_000);
        assert_eq!(
            stalled.predicted_ms + stall_penalty_ms(stalled.predicted_ms, 230),
            10_000,
            "priced at the stall it was learned under, it is the run it was"
        );
        let profile = load_profile(db.clone(), &identity, &measuring)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            profile.upper_duration_ms,
            Some(10_000),
            "the reservation covers the run as it came, stall included"
        );

        // Beside two cargo lanes at the same stall, a 20 s run: 15.4 s of it
        // was the lanes, a 2x slowdown, and the rest was the disk.
        observe_completed(
            db.clone(),
            Some(&identity),
            CellCommandClass::CargoTest,
            &measuring,
            &under_stall(completion(Some(warmth), 4, 20_000), 2, Some(230)),
            CompletionKind::Succeeded,
            CompletedSource::default(),
        )
        .await;
        let load = ExecutionLoadContext {
            co_resident_compile_jobs: 2,
            ..ExecutionLoadContext::default()
        };
        let machine = load_contention_profile(db, &measuring.executor_class, &load)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(machine.recent_multiplier_millis, vec![2_000]);
    }

    /// A run that began on a stale stall reading cannot have the stall divided
    /// out, so it teaches no speed: neither a baseline nor a slowdown. Its
    /// memory was real demand, and the reservation keeps it.
    #[tokio::test]
    async fn a_run_begun_on_a_stale_stall_reading_teaches_no_speed() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("duration-stale-stall.db").await);
        let identity = duration_identity();
        let context = duration_context();
        let warmth = ExecutionWarmth::PreparedWarmSlot;
        for finished in 1..=3 {
            let mut meta = completion(Some(warmth), finished, 10_000);
            meta.load_context = Some(ExecutionLoadContext {
                host_stall_stale: true,
                ..ExecutionLoadContext::default()
            });
            observe_completed(
                db.clone(),
                Some(&identity),
                CellCommandClass::CargoTest,
                &context,
                &meta,
                CompletionKind::Succeeded,
                CompletedSource::default(),
            )
            .await;
        }
        assert!(
            load_duration_profile(db.clone(), &identity, &context, warmth)
                .await
                .unwrap()
                .is_none()
        );
        assert!(load_contention_profile(
            db.clone(),
            &context.executor_class,
            &ExecutionLoadContext::default()
        )
        .await
        .unwrap()
        .is_none());
        let profile = load_profile(db, &identity, &context)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(profile.sample_count, 3);
    }

    /// The rule exploration asks before spending a lane: only a run alone on
    /// the machine, on a current stall reading, becomes a baseline sample. A
    /// stall is divided out, so it does not disqualify the run.
    /// A run's expectation is the speed learned alone, priced for the work it
    /// began beside, and nothing at all before that speed is learned or when
    /// the run made no warmth claim.
    #[tokio::test]
    async fn a_runs_expectation_is_its_learned_speed_priced_for_its_start() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("duration-expectation.db").await);
        let identity = duration_identity();
        let context = duration_context();
        let warmth = ExecutionWarmth::PreparedWarmSlot;
        let starting = |load: ExecutionLoadContext| {
            let mut meta = completion(Some(warmth), 10, 1);
            meta.started_at_unix_ms = 10;
            meta.load_context = Some(load);
            meta
        };
        let alone = ExecutionLoadContext::default();
        assert_eq!(
            learned_expectation(db.clone(), &identity, &context, &starting(alone.clone())).await,
            None,
            "nothing learned yet"
        );
        for finished in 1..=3 {
            observe_completed(
                db.clone(),
                Some(&identity),
                CellCommandClass::CargoTest,
                &context,
                &completion(Some(warmth), finished, 30_000),
                CompletionKind::Succeeded,
                CompletedSource::default(),
            )
            .await;
        }
        assert_eq!(
            learned_expectation(db.clone(), &identity, &context, &starting(alone)).await,
            Some(30_000)
        );
        let beside_two_compiles = ExecutionLoadContext {
            co_resident_compile_jobs: 2,
            ..ExecutionLoadContext::default()
        };
        let prior = contention_prior(&beside_two_compiles).multiplier_millis;
        assert_eq!(
            learned_expectation(
                db.clone(),
                &identity,
                &context,
                &starting(beside_two_compiles)
            )
            .await,
            Some(30_000 * u64::from(prior) / 1_000),
            "priced by the slowdown placement prices that load with"
        );
        let mut unclaimed = starting(ExecutionLoadContext::default());
        unclaimed.warmth = None;
        assert_eq!(
            learned_expectation(db, &identity, &context, &unclaimed).await,
            None
        );
    }
}

/// What a batch's items stated about their admission, over the whole batch:
/// one request is one admission, so the floor and the hold cover every item.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatedBatchAdmission {
    /// The items' floors: the largest of a sequential batch's, whose items
    /// run one at a time, and the sum of a parallel batch's.
    pub floor_bytes: Option<u64>,
    pub exclusive: bool,
    /// The companion group an exclusive item admits beside it.
    pub companion_group: Option<u64>,
    /// The heaviest class an item stated.
    pub stated_class: Option<cairn_common::executor_protocol::CellCommandClass>,
    /// The heaviest class an item's command classifies as on its own.
    pub classified: cairn_common::executor_protocol::CellCommandClass,
    /// The items that stated something, by index.
    pub items: Vec<usize>,
}

impl StatedBatchAdmission {
    /// The batch's statement, or `None` when no item stated anything.
    pub fn of(batch: &ProcessBatch) -> Option<Self> {
        use cairn_common::executor_protocol::CellCommandClass;
        let stated: Vec<(usize, cairn_common::executor_protocol::StatedAdmission)> = batch
            .items
            .iter()
            .enumerate()
            .filter_map(|(index, item)| {
                item.stated_admission
                    .filter(|stated| !stated.is_empty())
                    .map(|stated| (index, stated))
            })
            .collect();
        if stated.is_empty() {
            return None;
        }
        let floors = stated.iter().filter_map(|(_, stated)| stated.memory_bytes);
        let floor_bytes = if batch.sequential {
            floors.max()
        } else {
            floors.reduce(u64::saturating_add)
        };
        Some(Self {
            floor_bytes,
            exclusive: stated.iter().any(|(_, stated)| stated.exclusive),
            companion_group: stated.iter().find_map(|(_, stated)| stated.companion_group),
            stated_class: stated
                .iter()
                .filter_map(|(_, stated)| stated.class)
                .reduce(CellCommandClass::heavier),
            classified: batch
                .items
                .iter()
                .map(|item| item.inferred_command_class())
                .fold(CellCommandClass::Other, CellCommandClass::heavier),
            items: stated.iter().map(|(index, _)| *index).collect(),
        })
    }

    /// Apply the statement over a fully resolved figure: the floor raises its
    /// memory and is recorded beside it, and nothing it states becomes a
    /// measurement (tenet 946).
    pub fn apply(&self, resolved: &mut ResolvedResourceProfile) {
        use cairn_common::executor_protocol::{
            StatedAdmissionRationale, StatedMemorySetBy, StatedReservation,
        };
        let resolved_bytes = resolved.reservation.memory_charge_bytes();
        let memory_set_by = match self.floor_bytes {
            Some(floor) if floor > resolved_bytes => {
                resolved.reservation.memory_bytes = resolved.reservation.memory_bytes.max(floor);
                StatedMemorySetBy::Floor
            }
            _ => StatedMemorySetBy::Resolved,
        };
        resolved.reservation.stated = Some(StatedReservation {
            floor_bytes: self.floor_bytes,
            exclusive: self.exclusive,
            companion_group: self.companion_group,
        });
        resolved.rationale.stated_admission = Some(StatedAdmissionRationale {
            classified: self.classified,
            stated_class: self.stated_class,
            floor_bytes: self.floor_bytes,
            resolved_bytes,
            memory_set_by,
            exclusive: self.exclusive,
            items: self.items.clone(),
        });
    }
}

/// What a run's result says about the admission it ran under (cairn/8888),
/// read from the completion's measured peak against the reservation the
/// machine admitted it at, or `None` when there is nothing to say:
///
/// - how long it waited for `machine` to be alone, when it did;
/// - for work nothing stated and nothing classified, whose measured peak was
///   at least four times its reservation and at least 4 GiB, the exact
///   `admission` to state next time;
/// - for a stated floor more than four times the measured peak, the measured
///   figure, so the statement is corrected rather than copied forward.
pub fn admission_feedback(
    admission: Option<&StatedBatchAdmission>,
    class: cairn_common::executor_protocol::CellCommandClass,
    reservation: &ResourceReservation,
    metadata: &cairn_common::executor_protocol::CellExecutionMeta,
    machine: &str,
    placement_waited_ms: u64,
) -> Option<String> {
    const GIB: u64 = 1 << 30;
    const LINE_FACTOR: u64 = 4;
    let mut lines = Vec::new();
    if let Some(floor) = admission.and_then(|admission| admission.floor_bytes) {
        if placement_waited_ms >= 1_000 {
            lines.push(format!(
                "Waited {} for a machine with room for its {} stated memory floor.",
                spoken_duration(placement_waited_ms),
                cairn_common::executor_protocol::describe_gib(floor)
            ));
        }
    }
    let waited_ms = alone_waited_ms(metadata).unwrap_or(0);
    if waited_ms >= 1_000 {
        lines.push(format!(
            "Waited {} for {machine} to be alone before starting: its caller stated exclusive admission, and work admitted before it had to end first. The wait was not charged to any item's timeout.",
            spoken_duration(waited_ms)
        ));
    }
    let peak = metadata.peak_rss_bytes.unwrap_or(0);
    let charged = reservation.memory_charge_bytes();
    let gib = |bytes: u64| cairn_common::executor_protocol::describe_gib(bytes);
    // The floor to state: the peak with about 15% margin, a whole GiB.
    let suggest = |bytes: u64| (bytes.saturating_mul(115) / 100).div_ceil(GIB).max(1);
    match admission {
        None if class == cairn_common::executor_protocol::CellCommandClass::Other
            && peak >= 4 * GIB
            && peak >= charged.saturating_mul(LINE_FACTOR) =>
        {
            let rustc = metadata
                .peak_process
                .as_ref()
                .and_then(|process| process.name.as_deref())
                == Some("rustc");
            let statement = if rustc {
                format!(
                    "admission: {{class: \"releaseBuild\", memory: \"{}GiB\"}}",
                    suggest(peak)
                )
            } else {
                format!("admission: {{memory: \"{}GiB\"}}", suggest(peak))
            };
            let class_note = if rustc {
                " Its largest process was rustc, so name the cargo class it runs (releaseBuild for a release build)."
            } else {
                ""
            };
            lines.push(format!(
                "This batch measured a {} peak but ran under a {} reservation: its command classifies as `other`, so Cairn could not see what it runs. State `{statement}` beside `commands` next time.{class_note}",
                gib(peak),
                gib(charged)
            ));
        }
        Some(admission) => {
            if let Some(floor) = admission
                .floor_bytes
                .filter(|floor| peak > 0 && *floor > peak.saturating_mul(LINE_FACTOR))
            {
                lines.push(format!(
                    "Its stated memory floor of {} is more than four times the {} it measured; state about `memory: \"{}GiB\"` next time rather than copying this one forward.",
                    gib(floor),
                    gib(peak),
                    suggest(peak)
                ));
            }
        }
        None => {}
    }
    (!lines.is_empty()).then(|| lines.join("\n"))
}

/// How long a completed command waited, after its cell was ready, for its
/// machine to be alone, when its caller stated exclusive admission and it did.
pub fn alone_waited_ms(
    metadata: &cairn_common::executor_protocol::CellExecutionMeta,
) -> Option<u64> {
    metadata
        .allocation
        .as_ref()
        .and_then(|allocation| allocation.build_jobs)
        .and_then(|jobs| jobs.alone_waited_ms)
}

/// `3 m 12 s`, `40 s`.
fn spoken_duration(ms: u64) -> String {
    let seconds = ms / 1_000;
    match (seconds / 3_600, seconds / 60 % 60, seconds % 60) {
        (0, 0, s) => format!("{s} s"),
        (0, m, s) => format!("{m} m {s} s"),
        (h, m, _) => format!("{h} h {m} m"),
    }
}

/// A machine whose admission budget is below a caller's stated memory floor
/// can never take the work, however idle it is: a hard rejection, so a batch
/// no eligible machine can hold is refused at once rather than left to wait
/// out its ceiling.
pub fn stated_floor_rejection(
    budget_bytes: Option<u64>,
    demand: &ResourceReservation,
) -> Option<PlacementRejectionReason> {
    let floor_bytes = demand.stated.and_then(|stated| stated.floor_bytes)?;
    let budget_bytes = budget_bytes?;
    (floor_bytes > budget_bytes).then_some(PlacementRejectionReason::StatedFloorExceedsBudget {
        floor_bytes,
        budget_bytes,
    })
}
