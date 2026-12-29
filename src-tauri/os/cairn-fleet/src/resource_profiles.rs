use super::placement_facts::MemoryFit;
use super::profile_reads::{Lookup, Writing};
use crate::check_declaration::MemoryClass;
use crate::process_evidence::ProcessSample;
pub use crate::process_evidence::{
    KillAdmission, MachineAdmission, ProcessDemand, ProcessEvidence, SlotTree, SoloOomEvidence,
    SuiteKill, SuiteKills,
};
#[cfg(test)]
use cairn_common::executor_protocol::BuildJobProcesses;
use cairn_common::executor_protocol::{
    CellCommandClass, CellExecutionMeta, CellProvenance, CellSeed, CommandResourceIdentity,
    CommandStop, ContentionEstimate, ContentionEvidence, ContentionFallback, CrowdedKills,
    DurationEstimate, DurationEvidence, DurationFallback, ExecutionLoadContext, ExecutionWarmth,
    MeasurementQuality, MemoryCeiling, MemoryKill, MemoryKillCause, MemoryKillEvent,
    ProcessDemandBasis, ReservationFallback, ReservationRationale, SlotPrice, TestPhaseEvidence,
    TestPhaseMeasurement, DURATION_PROFILE_STALE_AFTER_MS, DURATION_SAMPLE_WINDOW,
    MEASURED_RESERVATION_HEADROOM_PERCENT, MIN_CONFIDENT_DURATION_SAMPLES,
    MIN_CONFIDENT_RESERVATION_SAMPLES,
};
use cairn_common::executor_protocol::{
    PlacementRejectionReason, ProcessBatch, ResourceReservation, ResourceReservationSource,
};
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;
use std::collections::BTreeMap;
use std::sync::Arc;

const MIN_CONFIDENT_SAMPLES: u64 = MIN_CONFIDENT_RESERVATION_SAMPLES;
const HEADROOM_PERCENT: u32 = MEASURED_RESERVATION_HEADROOM_PERCENT;
// WHY: a thirty-second of the gap, so one light run is never read as the
// command getting cheaper.
const PEAK_DECAY_DIVISOR: u64 = 32;
const MIN_CONTENTION_SAMPLES: usize = 3;
const MEMORY_QUARANTINE_NUMERATOR: u64 = 9;
const MEMORY_QUARANTINE_DENOMINATOR: u64 = 10;
pub use cairn_common::executor_protocol::memory_reservation_cap;

fn memory_peak_quarantined(peak_bytes: u64, memory_budget_bytes: Option<u64>) -> bool {
    memory_budget_bytes.is_some_and(|budget| {
        peak_bytes.saturating_mul(MEMORY_QUARANTINE_DENOMINATOR)
            >= budget.saturating_mul(MEMORY_QUARANTINE_NUMERATOR)
    })
}

impl MemoryFit {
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
    // WHY: borrowed, not by value: an array's by-value iterator held across
    // these awaits overflows the trait-recursion limit proving the transport's
    // invoke future Send (E0275).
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

// WHY: `1/(1-f)` is unbounded as the stall nears total, and a ranking needs a
// finite price; at nine-tenths a machine is already priced at ten times its run.
pub const HOST_STALL_PRICED_CEILING_MILLIS: u32 = 900;

pub fn stall_penalty_ms(run_ms: u64, full_millis: u32) -> u64 {
    let full_millis = full_millis.min(HOST_STALL_PRICED_CEILING_MILLIS);
    u64::try_from(u128::from(run_ms) * u128::from(full_millis) / u128::from(1_000 - full_millis))
        .unwrap_or(u64::MAX)
}

fn destalled_ms(observed_ms: u64, full_millis: u32) -> u64 {
    let full_millis = full_millis.min(HOST_STALL_PRICED_CEILING_MILLIS);
    observed_ms.saturating_mul(u64::from(1_000 - full_millis)) / 1_000
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StartingStall {
    Unmeasured,
    Stale,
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

    fn destall(self, observed_ms: u64) -> Option<u64> {
        match self {
            Self::Unmeasured => Some(observed_ms),
            Self::Stale => None,
            Self::Measured(full_millis) => Some(destalled_ms(observed_ms, full_millis)),
        }
    }
}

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
    fn lookup_key(&self) -> String {
        format!(
            "{}\u{1e}{}\u{1e}{}\u{1e}{}",
            self.executor_class, self.os, self.arch, self.toolchain_fingerprint
        )
    }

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
    pub rationale: ReservationRationale,
    pub duration: DurationEstimate,
    pub memory_fit: MemoryFit,
    pub memory_fit_demand_bytes: Option<u64>,
    pub memory_fit_floor_bytes: Option<u64>,
    pub process_evidence: ProcessEvidence,
}

impl ResolvedResourceProfile {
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

    pub fn charge_narrow_remeasurement(
        &mut self,
        effective_capacity_bytes: Option<u64>,
        cargo_width: u32,
        cpu_width: u32,
        caller_floor_bytes: u64,
    ) {
        if self.rationale.stated_admission.is_some() {
            return;
        }
        let floor = caller_floor_bytes
            .max(self.memory_fit_floor_bytes.unwrap_or(0))
            .max(self.rationale.memory_kill.as_ref().map_or(0, kill_floor));
        if let Some(charge) = narrow_remeasurement_charge(
            &self.reservation,
            &self.process_evidence,
            effective_capacity_bytes,
            cargo_width,
            cpu_width,
            floor,
        ) {
            self.reservation.memory_bytes = charge;
            self.reservation.measured_peak_bytes = None;
            self.reservation.source = ResourceReservationSource::Unmeasured;
            self.memory_fit_demand_bytes = None;
            self.memory_fit = MemoryFit::Unknown;
        }
    }

    pub fn stamp_measured_peak(&mut self, memory_budget_bytes: Option<u64>, slot_width: u32) {
        stamp_measured_reservation(
            &mut self.reservation,
            &self.process_evidence,
            memory_budget_bytes,
            slot_width,
        );
    }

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

pub fn narrow_remeasurement_charge(
    reservation: &ResourceReservation,
    evidence: &ProcessEvidence,
    effective_capacity_bytes: Option<u64>,
    cargo_width: u32,
    cpu_width: u32,
    floor_bytes: u64,
) -> Option<u64> {
    let capacity = effective_capacity_bytes?;
    let process = evidence.representative_suite_process.as_ref()?;
    if cargo_width != 1
        || cpu_width <= 1
        || process.bytes == 0
        || process.name.is_empty()
        || reservation.source == ResourceReservationSource::Declared
        || !evidence.unreadable_memory.is_empty()
        || evidence.slot_tree_for(cargo_width).is_some()
        || !(evidence
            .slot_tree
            .is_some_and(|tree| tree.jobs > cargo_width)
            || evidence.slot_trees.keys().any(|&jobs| jobs > cargo_width))
        || reservation.memory_charge_bytes() <= capacity
    {
        return None;
    }
    let charge = with_headroom(process.bytes).max(floor_bytes);
    (charge <= capacity).then_some(charge)
}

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
    let slot = evidence.slot_tree_for(slot_width);
    let own_tree_peak = match slot {
        Some(tree) => Some(tree.tree_bytes),
        None => reservation.measured_peak_bytes,
    };
    (
        slot,
        measured_peak_bytes(own_tree_peak, evidence, memory_budget_bytes),
    )
}

fn charged_measurement(measured_bytes: u64, memory_budget_bytes: Option<u64>) -> u64 {
    let priced = with_headroom(measured_bytes);
    match memory_budget_bytes {
        Some(budget) if measured_bytes <= budget => priced.min(budget),
        _ => priced,
    }
}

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
        key: format!(
            "{}{:x}",
            cairn_db::storage::retention::AD_HOC_COMMAND_KEY_PREFIX,
            hasher.finalize()
        ),
        suite: None,
    })
}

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

const NARROW_CLASS_SUFFIX: &str = ":narrow";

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

pub fn narrow_class_suite_key(project_id: &str, class: CellCommandClass) -> String {
    format!(
        "{project_id}/{CLASS_SUITE_PREFIX}{}{NARROW_CLASS_SUFFIX}",
        class.as_str()
    )
}

fn is_narrow_suite(suite: &str) -> bool {
    suite.ends_with(NARROW_CLASS_SUFFIX)
}

const CLASS_SUITE_PREFIX: &str = "class:";

fn is_class_suite(suite_key: &str) -> bool {
    suite_display(suite_key).starts_with(CLASS_SUITE_PREFIX)
}

fn suite_display(suite_key: &str) -> String {
    suite_key
        .split_once('/')
        .map_or(suite_key, |(_, suite)| suite)
        .to_string()
}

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
        slot_trees: own
            .as_ref()
            .map_or_else(BTreeMap::new, |suite| suite.slot_trees.clone()),
        representative_suite_process: own
            .as_ref()
            .and_then(|suite| suite.representative_process.clone()),
        solo_ooms: own.map_or_else(Vec::new, |suite| suite.solo_ooms),
        slot_tree: None,
    }
}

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

const RUST_COMPILER_PROCESS: &str = "rustc";

fn platform_label(os: &str, arch: &str, context: &ProfileContext) -> String {
    if os == context.os {
        arch.to_string()
    } else {
        format!("{os} {arch}")
    }
}

#[derive(Clone)]
struct SuiteEvidence {
    peak: Option<(u64, Option<String>, String)>,
    kills_here: Option<SuiteKills>,
    elsewhere: Option<(u64, String, String, String)>,
    test_phase: Option<TestPhaseEvidence>,
    slot_trees: BTreeMap<u32, u64>,
    solo_ooms: Vec<SoloOomEvidence>,
    representative_process: Option<ProcessSample>,
}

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
                let (single, unattributed) = match name {
                    Some(_) => (measured.max(victim), None),
                    None => (victim, measured),
                };
                if !basis.is_this_platform() {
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
                            upper_test_phase_bytes_per_test, slot_trees_json, solo_oom_cleared_at_unix_ms,
                            latest_non_oom_process_json
                     FROM suite_memory_evidence
                     WHERE suite_key=?1",
                        params![suite_key.clone()],
                    )
                    .await?;
                let mut evidence = SuiteEvidence {
                    peak: None,
                    kills_here: None,
                    elsewhere: None,
                    test_phase: None,
                    slot_trees: BTreeMap::new(),
                    solo_ooms: Vec::new(),
                    representative_process: None,
                };
                let mut any = false;
                let mut cleared_at = None;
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
                    let sample = row.get::<Option<String>>(16)?
                        .and_then(|json| serde_json::from_str::<(String, ProcessSample)>(&json).ok())
                        .filter(|(toolchain, _)| toolchain == &context.toolchain_fingerprint)
                        .map(|(_, sample)| sample);
                    if let Some(sample) = sample {
                        if evidence.representative_process.as_ref().is_none_or(|held| {
                            (sample.observed_at_unix_ms, sample.bytes) > (held.observed_at_unix_ms, held.bytes)
                        }) {
                            evidence.representative_process = Some(sample);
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
                        evidence.slot_trees = serde_json::from_str(&row.get::<String>(14)?)
                            .expect("suite slot trees written as JSON");
                        cleared_at = Some(row.get::<i64>(15)?);
                    }
                }
                if let Some(cleared_at) = cleared_at {
                        let executor_id = context.executor_class.rsplit_once(':')
                            .map_or(context.executor_class.as_str(), |(_, id)| id);
                        let mut repair = conn.query(
                            "SELECT memory_kills_cleared_at_unix_ms FROM executor_repairs
                             WHERE executor_id=?1",
                            params![executor_id],
                        ).await?;
                        let cleared_at = match repair.next().await? {
                            Some(row) => cleared_at.max(row.get::<i64>(0)?),
                            None => cleared_at,
                        };
                        let mut kills = conn.query(
                            "SELECT solo_oom_json FROM memory_kill_events
                             WHERE scope_kind='suite' AND scope_key=?1 AND executor_class=?2
                               AND os=?3 AND arch=?4 AND toolchain_fingerprint=?5
                               AND killed_at_unix_ms>?6 AND solo_oom_json IS NOT NULL
                             ORDER BY killed_at_unix_ms DESC",
                            params![suite_key.clone(), context.executor_class.clone(), context.os.clone(),
                                context.arch.clone(), context.toolchain_fingerprint.clone(), cleared_at],
                        ).await?;
                        let mut solo = BTreeMap::<_, SoloOomEvidence>::new();
                        while let Some(kill_row) = kills.next().await? {
                            let Ok(kill) = serde_json::from_str::<SoloOomEvidence>(&kill_row.get::<String>(0)?) else {
                                continue;
                            };
                            if evidence.representative_process.as_ref().is_some_and(|sample| kill.superseded_by(sample)) {
                                continue;
                            }
                            solo.entry((
                                kill.jobs,
                                kill.machine_total_bytes,
                                kill.bound_bytes,
                                kill.memory_budget_bytes,
                                kill.memory_brake,
                            ))
                                .and_modify(|held| held.count = held.count.saturating_add(1))
                                .or_insert(kill);
                        }
                        evidence.solo_ooms = solo.into_values().collect();
                }
                Ok(any.then_some(evidence))
            })
        })
        .await
        .map_err(|error| error.to_string());
    lookup.keep(&read);
    read
}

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PriorScope {
    Heavy,
    Narrow,
}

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
    observe_suite_with_budget(
        db, suite_key, class, context, metadata, kind, machine, source, None,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
pub async fn observe_suite_with_budget(
    db: Arc<LocalDb>,
    suite_key: Option<&str>,
    class: CellCommandClass,
    context: &ProfileContext,
    metadata: &CellExecutionMeta,
    kind: CompletionKind,
    machine: MachineAdmission,
    source: CompletedSource,
    memory_budget_bytes: Option<u64>,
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
    let mut solo_oom = None;
    if let Some(CommandStop::OomKilled {
        rss_bytes,
        machine_total_bytes,
        process_name,
        bound_bytes,
        pid,
        victim_unidentified,
        ..
    }) = &metadata.stop
    {
        if let Some(victim) = rss_bytes {
            if peak.as_ref().is_none_or(|(held, _)| victim > held) {
                peak = Some((*victim, process_name.clone()));
            }
        }
        let admission = KillAdmission::of(metadata, machine);
        if class.compiles_rust() && admission.co_resident_commands == Some(0) {
            let capacity_bytes = [*bound_bytes, memory_budget_bytes]
                .into_iter()
                .flatten()
                .filter(|&bytes| bytes > 0)
                .min();
            if let (Some(jobs), Some(capacity_bytes)) = (observed_jobs(metadata), capacity_bytes) {
                solo_oom = Some(SoloOomEvidence {
                    count: 1,
                    jobs,
                    capacity_bytes,
                    memory_brake: admission.memory_brake,
                    machine_total_bytes: *machine_total_bytes,
                    bound_bytes: *bound_bytes,
                    memory_budget_bytes,
                    victim_bytes: *rss_bytes,
                    tree_bytes: metadata.peak_rss_bytes,
                    process: observed_process(metadata),
                    killed_at_unix_ms: metadata.finished_at_unix_ms,
                });
            }
        }
        kills = KillsSeen::Killed(SuiteKill {
            event: Some(MemoryKillEvent {
                pid: (!victim_unidentified).then_some(*pid),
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
            admission,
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
        solo_oom,
        (!matches!(kills, KillsSeen::Killed(_))
            && metadata
                .build_job_processes
                .is_some_and(|jobs| jobs.speaks_for_a_typical_job()))
        .then(|| observed_process(metadata))
        .flatten(),
    )
    .await;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotSample {
    pub jobs: u32,
    pub tree_bytes: u64,
    pub cold: bool,
}

fn observed_process(metadata: &CellExecutionMeta) -> Option<ProcessSample> {
    let peak = metadata
        .peak_process
        .as_ref()
        .filter(|peak| peak.bytes > 0)?;
    Some(ProcessSample {
        name: peak.name.as_ref().filter(|name| !name.is_empty())?.clone(),
        bytes: peak.bytes,
        observed_at_unix_ms: metadata.finished_at_unix_ms,
    })
}

fn observed_jobs(metadata: &CellExecutionMeta) -> Option<u32> {
    let jobs = metadata.allocation.as_ref()?.build_jobs?;
    (jobs.jobs > 0 && jobs.command_sets_jobs.is_none() && jobs.caller_stated.is_none())
        .then_some(jobs.jobs)
}

pub fn slot_sample(metadata: &CellExecutionMeta) -> Option<SlotSample> {
    Some(SlotSample {
        jobs: observed_jobs(metadata)?,
        tree_bytes: metadata.peak_rss_bytes?,
        cold: matches!(
            metadata.warmth,
            Some(ExecutionWarmth::Cold | ExecutionWarmth::RepositoryOnly)
        ),
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KillsSeen {
    Killed(SuiteKill),
    CleanRun,
    Neither,
}

pub async fn forget_kills_on(db: &LocalDb, executor_id: &str) -> Result<u64, String> {
    let _written = Writing::of(db);
    let executor_id = executor_id.to_string();
    let cleared_at = chrono::Utc::now().timestamp_millis();
    db.write(move |conn| {
        let executor_id = executor_id.clone();
        Box::pin(async move {
            let suffix = format!(":{executor_id}");
            conn.execute(
                "INSERT INTO executor_repairs (executor_id, repaired_at, memory_kills_cleared_at_unix_ms)
                 VALUES (?1, 0, ?2)
                 ON CONFLICT(executor_id) DO UPDATE SET memory_kills_cleared_at_unix_ms =
                     MAX(executor_repairs.memory_kills_cleared_at_unix_ms, excluded.memory_kills_cleared_at_unix_ms)",
                params![executor_id, cleared_at],
            ).await?;
            let cleared = conn.execute(
                &format!(
                    "UPDATE suite_memory_evidence SET {FORGET_SUITE_KILLS}
                     WHERE substr(executor_class, -?2) = ?1
                       AND (oom_kill_count > 0 OR oom_crowded_kill_count > 0)"
                ),
                params![suffix.clone(), suffix.len() as i64],
            ).await?;
            conn.execute(
                "UPDATE command_resource_profiles SET oom_alone_machine_bytes = NULL
                 WHERE substr(executor_class, -?2) = ?1 AND oom_alone_machine_bytes IS NOT NULL",
                params![suffix.clone(), suffix.len() as i64],
            ).await?;
            Ok(cleared)
        })
    }).await.map_err(|error| format!("Failed to forget the machine's kills: {error}"))
}

const FORGET_SUITE_KILLS: &str = "oom_kill_count = 0, oom_machine_total_bytes = NULL,
     oom_kill_memory_brake = NULL, oom_crowded_kill_count = 0,
     oom_crowded_most_co_resident = NULL, oom_crowded_memory_brake = NULL,
     oom_crowded_killed_at_unix_ms = NULL, oom_event_json = NULL";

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
                pid: (!kill.victim_unidentified).then_some(kill.pid),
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
        PeakSource {
            killed: true,
            ..PeakSource::default()
        },
        None,
        None,
    )
    .await;
}

pub const RESIDENT_KILL_LEARNING_HORIZON_MS: u64 = 24 * 60 * 60 * 1_000;

const RESIDENT_KILL_IDENTITY_KEPT_MS: u64 = 2 * RESIDENT_KILL_LEARNING_HORIZON_MS;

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
    solo_oom: Option<SoloOomEvidence>,
    latest_process: Option<ProcessSample>,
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
        let solo_oom = solo_oom.clone();
        let latest_process = latest_process.clone();
        Box::pin(async move {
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
            let (held, policy_observed_at, mut slots, cleared_at, held_process) = {
                let mut rows = conn
                    .query(
                        "SELECT oom_kill_count, oom_machine_total_bytes, 0, 0,
                                oom_kill_memory_brake, oom_crowded_kill_count,
                                oom_crowded_most_co_resident, oom_crowded_memory_brake,
                                oom_crowded_killed_at_unix_ms, oom_event_json, oom_policy_observed_at_unix_ms,
                                slot_trees_json, solo_oom_cleared_at_unix_ms, latest_non_oom_process_json
                         FROM suite_memory_evidence
                         WHERE suite_key=?1 AND executor_class=?2 AND os=?3 AND arch=?4",
                        key,
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => {
                        let mut kills = suite_kills_from_row(&row, 0)?;
                        kills.event = row.get::<Option<String>>(9)?.and_then(|json| serde_json::from_str(&json).ok());
                        (
                            kills,
                            row.get::<i64>(10)?.max(0) as u64,
                            serde_json::from_str::<BTreeMap<u32, u64>>(&row.get::<String>(11)?)
                                .expect("suite slot trees written as JSON"),
                            row.get::<i64>(12)?,
                            row.get::<Option<String>>(13)?,
                        )
                    },
                    None => (SuiteKills::default(), 0, BTreeMap::new(), 0, None),
                }
            };
            let mut new_kill = true;
            if let KillsSeen::Killed(kill) = kills {
                if let Some(event) = kill.event {
                    let json = serde_json::to_string(&event).expect("kill event serializes");
                    let solo_json = solo_oom.map(|kill| serde_json::to_string(&kill).expect("solo kill serializes"));
                    new_kill = conn.execute("INSERT INTO memory_kill_events (scope_kind, scope_key, executor_class, os, arch, toolchain_fingerprint, killed_at_unix_ms, event_json, solo_oom_json) VALUES ('suite',?1,?2,?3,?4,?5,?6,?7,?8) ON CONFLICT DO NOTHING",
                        params![suite_key.clone(), context.executor_class.clone(), context.os.clone(), context.arch.clone(), context.toolchain_fingerprint.clone(), event.killed_at_unix_ms as i64, json, solo_json]).await? > 0;
                }
            }
            let policy_at = if kills == KillsSeen::Neither { policy_observed_at } else { policy_observed_at.max(finished_at_unix_ms) };
            let ledger = match kills {
                KillsSeen::Killed(kill) if new_kill && finished_at_unix_ms >= policy_observed_at => held.fold(&kill, finished_at_unix_ms),
                KillsSeen::CleanRun if finished_at_unix_ms > policy_observed_at => SuiteKills::default(),
                _ => held,
            };
            let cleared_at = if kills == KillsSeen::CleanRun {
                cleared_at.max(finished_at_unix_ms as i64)
            } else {
                cleared_at
            };
            if let Some(slot) = slot.filter(|slot| slot.tree_bytes > 0) {
                match slots.get_mut(&slot.jobs) {
                    Some(held) if slot.tree_bytes >= *held => *held = slot.tree_bytes,
                    Some(held) => *held -= (*held - slot.tree_bytes) / PEAK_DECAY_DIVISOR,
                    None if slot.cold => { slots.insert(slot.jobs, slot.tree_bytes); }
                    None => {}
                }
            }
            let slot_json = serde_json::to_string(&slots).expect("slot trees serialize");
            let held_sample = held_process.as_ref()
                .and_then(|json| serde_json::from_str::<(String, ProcessSample)>(json).ok());
            let latest_process = latest_process
                .filter(|sample| held_sample.as_ref().is_none_or(|(_, held)| {
                    sample.observed_at_unix_ms > held.observed_at_unix_ms
                }))
                .map(|sample| serde_json::to_string(&(&context.toolchain_fingerprint, sample))
                    .expect("process sample serializes"))
                .or(held_process);
            let event_json = ledger.event.map(|event| serde_json::to_string(&event).expect("kill event serializes"));
            let crowded = ledger.crowded.as_ref();
            let (peak_bytes, peak_name) = match &peak {
                Some((bytes, name)) => (Some(*bytes as i64), name.clone()),
                None => (None, None),
            };
            conn.execute(
                r#"INSERT INTO suite_memory_evidence (suite_key, executor_class, os, arch, upper_process_peak_bytes, process_peak_name, oom_kill_count, oom_machine_total_bytes, updated_at_unix_ms, oom_kill_memory_brake, oom_crowded_kill_count, oom_crowded_most_co_resident, oom_crowded_memory_brake, oom_crowded_killed_at_unix_ms, upper_test_phase_peak_bytes, upper_test_phase_bytes_per_test, oom_event_json, oom_policy_observed_at_unix_ms, slot_trees_json, solo_oom_cleared_at_unix_ms, latest_non_oom_process_json, process_peak_at_unix_ms)
                   VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, CASE WHEN ?5 IS NULL THEN NULL ELSE ?9 END)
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
                     slot_trees_json=?19,
                     solo_oom_cleared_at_unix_ms=?20,
                     latest_non_oom_process_json=?21"#,
                // WHY: a Vec, because in a debug build an `execute` over an array of
                // more than twenty parameters costs a 32 KiB poll frame.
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
                    slot_json,
                    cleared_at,
                    latest_process
                ]
                .into_iter()
                .collect::<cairn_db::turso::Result<Vec<_>>>()?,
            )
            .await?;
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

// WHY: measured: machines of one platform agree on a cold compile's largest
// rustc within about 3%, and the heaviest suite builds from nothing about
// twice a day, so five believes a genuine shrink within about three days.
pub const PEAK_SUPERSEDED_AFTER: u32 = 5;

const MEMORY_EVIDENCE_STALE_AFTER_MS: u64 = 7 * 24 * 60 * 60 * 1_000;

// WHY: twice the streak, because a warm reading speaks less than a cold one;
// a busy week holds about fourteen whole compiles of the heaviest suite.
const PEAK_AGED_AFTER_COMPILES: u32 = 10;
const CLASS_PEAK_BUCKET_MS: u64 = 60 * 60 * 1_000;
const CLASS_PEAK_HISTORY_MS: u64 = 5 * 24 * CLASS_PEAK_BUCKET_MS;
const CLASS_PEAK_MIN_SPAN_MS: u64 = 3 * 24 * CLASS_PEAK_BUCKET_MS;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CompletedSource {
    pub committed_at_unix_ms: Option<u64>,
    pub began_on_the_cell: bool,
    pub representative_class_compile: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct PeakSource {
    tree_committed_at_unix_ms: Option<u64>,
    built_from_nothing: bool,
    compiled: bool,
    representative_class_compile: bool,
    finished_at_unix_ms: u64,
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
            representative_class_compile: source.representative_class_compile,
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
            representative_class_compile: self.representative_class_compile,
            finished_at_unix_ms: self.finished_at_unix_ms,
            killed: self.killed,
        }
    }
}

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

#[derive(Debug, Clone, PartialEq, Eq)]
struct PeakReading {
    bytes: u64,
    name: Option<String>,
    tree_committed_at_unix_ms: Option<u64>,
    built_from_nothing: bool,
    compiled: bool,
    representative_class_compile: bool,
    finished_at_unix_ms: u64,
    killed: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct PlatformPeak {
    standing: Option<u64>,
    standing_tree_at: Option<u64>,
    from_nothing: u32,
    compiled: u32,
    since: Option<u64>,
    lower: Option<(u64, Option<String>)>,
    lower_tree_at: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum PeakStep {
    Raised,
    Lower {
        counts: bool,
        compiled: bool,
    },
    Superseded {
        bytes: u64,
        name: Option<String>,
        tree_at: u64,
        by: Supersession,
    },
    UnsizedKill,
    Unrelated,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Supersession {
    FromNothing,
    Aged,
}

impl PlatformPeak {
    fn fold(&mut self, row: Self) {
        if row.standing > self.standing {
            self.standing = row.standing;
            self.standing_tree_at = row.standing_tree_at;
        } else if row.standing.is_some() && row.standing == self.standing {
            self.standing_tree_at = self.standing_tree_at.max(row.standing_tree_at);
        }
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

    fn step(&self, reading: &PeakReading, policy: PeakPolicy) -> PeakStep {
        if self
            .standing
            .is_none_or(|standing| reading.bytes >= standing)
        {
            return PeakStep::Raised;
        }
        if reading.killed {
            return if reading.bytes == 0 {
                PeakStep::UnsizedKill
            } else {
                PeakStep::Lower {
                    counts: false,
                    compiled: false,
                }
            };
        }
        if matches!(policy, PeakPolicy::RollingClass { cutoff } if
            !reading.representative_class_compile || !reading.compiled
                || reading.finished_at_unix_ms < cutoff)
        {
            return PeakStep::Unrelated;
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
        let (streak, min_span) = match policy {
            PeakPolicy::Legacy { streak } => (streak, MEMORY_EVIDENCE_STALE_AFTER_MS),
            PeakPolicy::RollingClass { .. } => (true, CLASS_PEAK_MIN_SPAN_MS),
        };
        let from_nothing = self
            .from_nothing
            .saturating_add(u32::from(reading.built_from_nothing));
        let compiled = self.compiled.saturating_add(u32::from(reading.compiled));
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
            && since.is_some_and(|since| finished.saturating_sub(since) >= min_span)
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

#[derive(Clone, Copy)]
enum PeakPolicy {
    Legacy { streak: bool },
    RollingClass { cutoff: u64 },
}

type ClassCompileBuckets = BTreeMap<u64, ClassCompileBucket>;

#[derive(Clone, serde::Deserialize, serde::Serialize)]
struct ClassCompileBucket {
    first_finished: u64,
    cold: u32,
    compiled: u32,
    bytes: u64,
    name: Option<String>,
    tree_at: u64,
}

impl ClassCompileBucket {
    fn record(buckets: &mut ClassCompileBuckets, reading: &PeakReading) {
        let finished = reading.finished_at_unix_ms;
        let tree_at = reading.tree_committed_at_unix_ms.unwrap_or_default();
        let bucket = buckets
            .entry(finished / CLASS_PEAK_BUCKET_MS)
            .or_insert_with(|| Self {
                first_finished: finished,
                cold: 0,
                compiled: 0,
                bytes: reading.bytes,
                name: reading.name.clone(),
                tree_at,
            });
        bucket.first_finished = bucket.first_finished.min(finished);
        bucket.cold =
            (bucket.cold + u32::from(reading.built_from_nothing)).min(PEAK_SUPERSEDED_AFTER);
        bucket.compiled = (bucket.compiled + 1).min(PEAK_AGED_AFTER_COMPILES);
        if reading.bytes > bucket.bytes {
            bucket.bytes = reading.bytes;
            bucket.name.clone_from(&reading.name);
        }
        bucket.tree_at = bucket.tree_at.max(tree_at);
    }

    fn into_peak(self) -> PlatformPeak {
        PlatformPeak {
            from_nothing: self.cold,
            compiled: self.compiled,
            since: Some(self.first_finished),
            lower: Some((self.bytes, self.name)),
            lower_tree_at: Some(self.tree_at),
            ..PlatformPeak::default()
        }
    }
}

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

    fn standing(self) -> &'static str {
        match self {
            Self::Suite(_) => "upper_process_peak_bytes",
            Self::Identity(_) => {
                "CASE WHEN oom_victim_rss_bytes > COALESCE(upper_process_peak_bytes, 0)
                      THEN oom_victim_rss_bytes ELSE upper_process_peak_bytes END"
            }
        }
    }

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

    fn rolls_class_history(self) -> bool {
        let Self::Suite(key) = self else { return false };
        matches!(
            key.split_once('/').map_or(key, |(_, suite)| suite),
            "class:cargoClippy" | "class:cargoTest"
        )
    }

    fn streak_applies(self) -> bool {
        match self {
            Self::Suite(key) => !is_class_suite(key),
            Self::Identity(_) => true,
        }
    }
}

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
    let rolls_class_history = rows.rolls_class_history();
    let mut class_history = Vec::new();
    let mut here_buckets = ClassCompileBuckets::new();
    let mut latest = reading.finished_at_unix_ms;
    let bucket_columns = if rolls_class_history {
        ", lower_compile_buckets_json, updated_at_unix_ms, executor_class"
    } else {
        ""
    };
    {
        let mut found = conn
            .query(
                format!(
                    "SELECT {standing}, peak_tree_committed_at_unix_ms,
                            lower_from_nothing, lower_process_peak_bytes,
                            lower_process_peak_name, lower_tree_committed_at_unix_ms,
                            lower_compiled, lower_since_unix_ms{bucket_columns}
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
            if rolls_class_history {
                latest = latest.max(row.get::<i64>(9)?.max(0) as u64);
                if let Some(encoded) = row.get::<Option<String>>(8)? {
                    let buckets =
                        serde_json::from_str::<ClassCompileBuckets>(&encoded).unwrap_or_default();
                    if row.get::<String>(10)? == context.executor_class {
                        here_buckets = buckets;
                    } else {
                        class_history.push(buckets);
                    }
                }
            }
        }
    }
    let policy = if rolls_class_history {
        let cutoff = latest.saturating_sub(CLASS_PEAK_HISTORY_MS);
        // WHY: drop a straddling bucket as a unit rather than letting its expired maximum into the cohort.
        here_buckets.retain(|_, bucket| bucket.first_finished >= cutoff);
        for bucket in class_history
            .iter()
            .flat_map(|buckets| buckets.values())
            .chain(here_buckets.values())
            .filter(|bucket| bucket.first_finished >= cutoff)
        {
            held.fold(bucket.clone().into_peak());
        }
        PeakPolicy::RollingClass { cutoff }
    } else {
        PeakPolicy::Legacy {
            streak: rows.streak_applies(),
        }
    };
    let step = held.step(reading, policy);
    let (here, here_values) = rows.here(context);
    let at = |values: &Vec<Value>, offset: usize| values.len() + offset;
    let (reset_buckets, has_buckets) = if rolls_class_history {
        (
            ", lower_compile_buckets_json = NULL",
            " OR lower_compile_buckets_json IS NOT NULL",
        )
    } else {
        ("", "")
    };
    let restart = format!(
        "UPDATE {table} SET lower_from_nothing = 0, lower_process_peak_bytes = NULL,
             lower_process_peak_name = NULL, lower_tree_committed_at_unix_ms = NULL,
             lower_compiled = 0, lower_since_unix_ms = NULL{reset_buckets}
         WHERE {platform} AND (lower_from_nothing > 0 OR lower_process_peak_bytes IS NOT NULL
             OR lower_compiled > 0 OR lower_since_unix_ms IS NOT NULL{has_buckets})"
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
        PeakStep::Raised | PeakStep::UnsizedKill => {
            conn.execute(restart.as_str(), platform_values.clone())
                .await?;
            if let Some(tree_at) = reading
                .tree_committed_at_unix_ms
                .filter(|_| matches!(step, PeakStep::Raised))
            {
                let (sql, values) = stand_on(tree_at);
                conn.execute(sql.as_str(), values).await?;
            }
        }
        PeakStep::Lower { .. } if rolls_class_history && !reading.killed => {
            ClassCompileBucket::record(&mut here_buckets, reading);
            let mut values = here_values.clone();
            let sql = format!(
                "UPDATE {table} SET lower_compile_buckets_json = ?{} WHERE {here}",
                at(&values, 1)
            );
            values.push(Value::Text(
                serde_json::to_string(&here_buckets).expect("compile buckets serialize"),
            ));
            conn.execute(sql.as_str(), values).await?;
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
            let mut values = here_values.clone();
            let (to, named, tree) = (at(&values, 1), at(&values, 2), at(&values, 3));
            let sql = format!(
                "UPDATE {table} SET upper_process_peak_bytes = ?{to},
                     process_peak_name = COALESCE(?{named}, process_peak_name),
                     peak_tree_committed_at_unix_ms = ?{tree}
                 WHERE ({platform} AND upper_process_peak_bytes >= ?{to}) OR ({here})"
            );
            values.extend([
                Value::Integer(*bytes as i64),
                name.clone().map_or(Value::Null, Value::Text),
                Value::Integer(*tree_at as i64),
            ]);
            conn.execute(sql.as_str(), values).await?;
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

pub fn cold_start_prior(
    class: CellCommandClass,
    pricing: &crate::reservation_plan::PricingFacts,
) -> ResourceReservation {
    const MIB: u64 = 1024 * 1024;
    const GIB: u64 = 1024 * MIB;
    let (memory, disk) = match class {
        CellCommandClass::CargoTest
        | CellCommandClass::CargoClippy
        | CellCommandClass::CargoCheck
        | CellCommandClass::ReleaseBuild => (2 * GIB, 4 * GIB),
        CellCommandClass::Build => (1536 * MIB, 2 * GIB),
        CellCommandClass::Typecheck => (1536 * MIB, 512 * MIB),
        CellCommandClass::Vitest => (GIB, GIB),
        CellCommandClass::Other => (512 * MIB, GIB),
    };
    let memory = pricing
        .memory_budget_bytes
        .map_or(memory, |budget| memory.min(memory_reservation_cap(budget)));
    let disk = pricing
        .disk_budget_bytes
        .map_or(disk, |budget| disk.min(budget));
    ResourceReservation {
        stated: None,
        memory_bytes: memory,
        disk_growth_bytes: disk,
        concurrency_units: 1,
        source: ResourceReservationSource::Unmeasured,
        measured_peak_bytes: None,
        cargo_worker_demand_bytes: None,
        test_phase: None,
        admission: Default::default(),
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FleetEvidence {
    peaks: Vec<u64>,
    disks: Vec<u64>,
}

fn fleet_prior(
    evidence: &FleetEvidence,
    class_prior: &ResourceReservation,
    memory_budget_bytes: Option<u64>,
) -> Option<ResourceReservation> {
    let memory = fleet_memory_demand(evidence, memory_budget_bytes)?;
    let memory =
        memory_budget_bytes.map_or(memory, |budget| memory.min(memory_reservation_cap(budget)));
    let memory_bytes = memory.max(class_prior.memory_bytes);
    if memory_bytes <= class_prior.memory_bytes {
        return None;
    }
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
        source: ResourceReservationSource::Unmeasured,
        measured_peak_bytes: None,
        cargo_worker_demand_bytes: None,
        test_phase: None,
        admission: Default::default(),
    })
}

fn fleet_memory_demand(evidence: &FleetEvidence, memory_budget_bytes: Option<u64>) -> Option<u64> {
    if evidence.peaks.is_empty() {
        return None;
    }
    let borrowed_peak = upper_median(&evidence.peaks);
    if memory_peak_quarantined(borrowed_peak, memory_budget_bytes) {
        return None;
    }
    Some(with_headroom(borrowed_peak))
}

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

fn upper_median(samples: &[u64]) -> u64 {
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    sorted[sorted.len() / 2]
}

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
    memory_kill: Option<MemoryKill>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct DurationProfile {
    sample_count: u64,
    updated_at_unix_ms: u64,
    recent_ms: Vec<u64>,
}

#[derive(Clone, Copy)]
pub struct DurationContext {
    pub class: CellCommandClass,
    pub warmth: ExecutionWarmth,
    pub now_unix_ms: u64,
}

fn profile_rationale(
    identity: Option<&CommandResourceIdentity>,
    context: &ProfileContext,
    prior: &ResourceReservation,
    profile: Option<&ResourceProfile>,
    fallback: Option<ReservationFallback>,
) -> ReservationRationale {
    ReservationRationale {
        stated_admission: None,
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
    let local = load_profile(db.clone(), identity, context).await;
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
    let fit_for = |demand: Option<u64>| MemoryFit::of(demand, memory_budget_bytes);
    let prior = borrowed.clone().unwrap_or(prior);
    let rationale = |fallback: Option<ReservationFallback>, profile: Option<&ResourceProfile>| {
        let mut rationale = profile_rationale(Some(identity), context, &prior, profile, fallback);
        rationale.unreadable_memory = unreadable_memory.clone();
        rationale
    };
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

fn kill_floor(kill: &MemoryKill) -> u64 {
    kill.victim_resident_bytes.max(
        kill.event
            .and_then(|event| event.victim_resident_bytes)
            .unwrap_or(0),
    )
}

fn floored_by_kill(
    mut resolved: ResolvedResourceProfile,
    kill: Option<MemoryKill>,
    memory_budget_bytes: Option<u64>,
) -> ResolvedResourceProfile {
    let Some(kill) = kill else {
        return resolved;
    };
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompletionKind {
    Succeeded,
    Failed,
    SelectedNothing,
}

impl CompletionKind {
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
                None,
                None,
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
        duration,
        kind == CompletionKind::Succeeded,
        PEAK_DECAY_DIVISOR,
        metadata.peak_process.as_ref(),
        PeakSource::of(metadata, class, kind, source),
    )
    .await;
}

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
        victim_unidentified,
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
                pid: (!victim_unidentified).then_some(*pid),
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
    ResourceReservation {
        stated: None,
        memory_bytes,
        disk_growth_bytes,
        concurrency_units: prior.concurrency_units,
        // WHY: the executor holds resident Unmeasured claims against its
        // available-memory floor, so a prior labelled Learned disables that brake.
        source: match memory_bytes > prior.memory_bytes {
            true => ResourceReservationSource::Learned,
            false => prior.source,
        },
        measured_peak_bytes: None,
        cargo_worker_demand_bytes: None,
        test_phase: None,
        admission: Default::default(),
    }
}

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
        cgroup_memory_peak_bytes: None,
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
            victim_unidentified: false,
        }),
        cell_origin: None,
        checkout_commit: None,
        test_phase: None,
        build_job_processes: None,
        checkout_settlement: None,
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

fn decode_window(encoded: &str) -> Vec<u64> {
    serde_json::from_str::<Vec<u64>>(encoded).unwrap_or_default()
}

// WHY: LocalDb::write re-runs the closure on a write conflict, so the window's
// read-modify-write always describes one snapshot.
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
            ("suite_memory_evidence", "slot_trees_json", "suite_evidence"),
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
                        evidence.slot_tree_for(1),
                        None,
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
        let learned = |machine: &str, width| {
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
                .slot_tree_for(width)
            }
        };
        let slot = |jobs, tree_bytes| Some(SlotTree { jobs, tree_bytes });
        let warm = ExecutionWarmth::PreparedWarmSlot;
        observe(run(10, 20 * GIB, warm)).await;
        assert_eq!(
            learned("bginf-sp1:bginf-sp1", 10).await,
            None,
            "a warm run is never a width's first figure"
        );
        observe(run(10, 40 * GIB, ExecutionWarmth::Cold)).await;
        assert_eq!(learned("bginf-sp1:bginf-sp1", 10).await, slot(10, 40 * GIB));
        observe(run(10, 8 * GIB, warm)).await;
        assert_eq!(
            learned("bginf-sp1:bginf-sp1", 10).await,
            slot(10, 40 * GIB - 32 * GIB / 32),
            "a lighter run lowers it a thirty-second of the gap"
        );
        observe(run(10, 45 * GIB, warm)).await;
        assert_eq!(learned("bginf-sp1:bginf-sp1", 10).await, slot(10, 45 * GIB));
        observe(run(20, 30 * GIB, warm)).await;
        assert_eq!(
            learned("bginf-sp1:bginf-sp1", 10).await,
            slot(10, 45 * GIB),
            "a warm run at another width teaches nothing"
        );
        observe(run(20, 547 * GIB / 10, ExecutionWarmth::Cold)).await;
        assert_eq!(
            learned("bginf-sp1:bginf-sp1", 20).await,
            slot(20, 547 * GIB / 10)
        );
        assert_eq!(learned("bginf-sp1:bginf-sp1", 10).await, slot(10, 45 * GIB));
        assert_eq!(learned("fedora:fedora", 20).await, None);
    }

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
        assert_eq!(evidence.slot_tree_for(20), None);
    }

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
                cargo_worker_demand_bytes: None,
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

        let mut narrower = resolved(90 * GIB);
        narrower.process_evidence.slot_trees.insert(8, 45 * GIB);
        narrower.charge_measured_peak(Some(60 * GIB), 8);
        assert_eq!(narrower.reservation.memory_charge_bytes(), 45 * GIB);
        assert_eq!(narrower.memory_fit, MemoryFit::Holds);

        let mut retry = resolved(20 * GIB);
        let small_bound = 10 * GIB + 3 * GIB / 4;
        retry.process_evidence.representative_suite_process = Some(ProcessSample {
            name: "rustc".into(),
            bytes: 8 * GIB,
            observed_at_unix_ms: 2,
        });
        retry.charge_measured_peak(Some(small_bound), 1);
        assert!(retry.reservation.memory_charge_bytes() > small_bound);
        let mut declared = retry.clone();
        declared.reservation.source = ResourceReservationSource::Declared;
        declared.charge_narrow_remeasurement(Some(small_bound), 1, 8, 0);
        assert!(declared.reservation.memory_charge_bytes() > small_bound);
        let mut no_proof = retry.clone();
        no_proof.process_evidence.slot_tree = None;
        no_proof.charge_narrow_remeasurement(Some(small_bound), 1, 8, 0);
        assert!(no_proof.reservation.memory_charge_bytes() > small_bound);
        let mut floor = retry.clone();
        floor.charge_narrow_remeasurement(Some(small_bound), 1, 8, small_bound + 1);
        assert!(floor.reservation.memory_charge_bytes() > small_bound);
        retry.charge_narrow_remeasurement(Some(small_bound), 1, 8, 0);
        assert_eq!(
            retry.reservation.memory_charge_bytes(),
            with_headroom(8 * GIB)
        );
        assert_eq!(
            retry.reservation.source,
            ResourceReservationSource::Unmeasured
        );
        assert_eq!(retry.reservation.measured_peak_bytes, None);
        assert_eq!(retry.memory_fit, MemoryFit::Unknown);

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

    #[tokio::test]
    async fn the_largest_process_is_learned_and_only_rises() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("process-peak-rises.db").await);
        let fedora = context("fedora:fedora");
        let id = identity("rust-tests-a");
        let suite = suite_key("cairn", Some(&id), CellCommandClass::CargoTest);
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

        assert_eq!(
            resolve("cargo test -p cairn-common", narrow_suite.clone()).await,
            (30 * GIB, Some("class:cargoTest".into()), prior.clone())
        );

        observe("cairn/rust-tests:narrow".into(), 5 * GIB).await;
        assert_eq!(
            resolve(
                "bun run test:rust -p cairn-config --test x",
                narrow_suite.clone()
            )
            .await,
            (5 * GIB, Some("rust-tests:narrow".into()), prior.clone())
        );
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

        observe(narrow_suite.clone(), 6 * GIB).await;
        assert_eq!(
            resolve("cargo test -p cairn-common", narrow_suite.clone())
                .await
                .0,
            6 * GIB
        );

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

    #[tokio::test]
    async fn solo_ooms_keep_their_own_regime_and_survive_as_audit_evidence_after_recovery() {
        use cairn_common::executor_protocol::{BuildJobs, ExecutionAllocation, NoCapReason};

        let db = Arc::new(cairn_core_base::storage::migrated_test_db("suite-oom-regimes.db").await);
        let host = context("machine-device:machine");
        let suite = "cairn/rust-tests";
        let at_width = |mut metadata: CellExecutionMeta, jobs| {
            metadata.allocation = Some(
                ExecutionAllocation::uncapped(jobs, NoCapReason::CapNotImplemented, None, 1)
                    .with_build_jobs(BuildJobs::new(jobs)),
            );
            metadata
        };
        let kill = |at, jobs, victim, bound, co_resident| {
            let mut metadata = at_width(rustc_killed(victim, 16 * GIB, co_resident, at), jobs);
            metadata.peak_rss_bytes = Some(10 * GIB + GIB / 2);
            metadata.peak_process = completed(8 * GIB, at).peak_process;
            if let Some(CommandStop::OomKilled { bound_bytes, .. }) = &mut metadata.stop {
                *bound_bytes = bound;
            }
            metadata
        };
        let observe = |metadata, kind, budget| {
            let db = db.clone();
            let host = host.clone();
            async move {
                observe_suite_with_budget(
                    db,
                    Some(suite),
                    CellCommandClass::CargoTest,
                    &host,
                    &metadata,
                    kind,
                    MachineAdmission::default(),
                    CompletedSource::default(),
                    budget,
                )
                .await
            }
        };
        let resolve = || {
            resolve_process_demand(
                db.clone(),
                None,
                Some(suite),
                CellCommandClass::CargoTest,
                None,
                &host,
            )
        };
        let cap = 10 * GIB + 3 * GIB / 4;
        let first = kill(10, 2, 8 * GIB, Some(cap), 0);
        observe(first.clone(), CompletionKind::Failed, Some(12 * GIB)).await;
        observe(first, CompletionKind::Failed, Some(12 * GIB)).await;
        observe(
            kill(20, 2, 4 * GIB, Some(cap), 0),
            CompletionKind::Failed,
            Some(12 * GIB),
        )
        .await;
        observe(
            kill(30, 3, 3 * GIB, Some(12 * GIB), 0),
            CompletionKind::Failed,
            None,
        )
        .await;
        observe(
            kill(40, 2, 6 * GIB, Some(cap), 1),
            CompletionKind::Failed,
            None,
        )
        .await;
        observe(kill(50, 2, 6 * GIB, None, 0), CompletionKind::Failed, None).await;

        let evidence = resolve().await;
        let matching = evidence
            .matching_solo_oom(2, Some(16 * GIB), Some(cap), Some(12 * GIB), false)
            .unwrap();
        assert_eq!(matching.count, 2);
        assert_eq!(matching.killed_at_unix_ms, 20);
        assert_eq!(matching.victim_bytes, Some(4 * GIB));
        assert_eq!(matching.tree_bytes, Some(10 * GIB + GIB / 2));
        assert_eq!(matching.bound_bytes, Some(cap));
        assert_eq!(matching.process.unwrap().bytes, 8 * GIB);
        assert_eq!(
            evidence
                .matching_solo_oom(3, Some(16 * GIB), Some(12 * GIB), None, false)
                .unwrap()
                .count,
            1
        );
        assert!(evidence
            .matching_solo_oom(1, Some(16 * GIB), Some(cap), Some(12 * GIB), false)
            .is_none());
        assert!(evidence
            .matching_solo_oom(2, Some(16 * GIB), Some(cap + 1), Some(12 * GIB), false)
            .is_none());
        assert!(evidence
            .matching_solo_oom(2, Some(16 * GIB), Some(cap), Some(12 * GIB), true)
            .is_none());
        assert!(evidence
            .matching_solo_oom(2, Some(16 * GIB), None, Some(12 * GIB), false)
            .is_none());
        assert!(evidence
            .matching_solo_oom(2, Some(17 * GIB), Some(cap), Some(12 * GIB), false)
            .is_none());
        assert!(evidence
            .matching_solo_oom(2, Some(16 * GIB), Some(cap), Some(13 * GIB), false)
            .is_none());

        let mut clean = at_width(completed(4 * GIB, 25), 2);
        clean.build_job_processes = Some(BuildJobProcesses {
            processes: 8,
            largest_bytes: 4 * GIB,
            typical_bytes: 2 * GIB,
        });
        let peer = context("peer-device:peer");
        observe_suite_with_budget(
            db.clone(),
            Some(suite),
            CellCommandClass::CargoTest,
            &peer,
            &clean,
            CompletionKind::Succeeded,
            MachineAdmission::default(),
            CompletedSource::default(),
            Some(16 * GIB),
        )
        .await;
        assert!(resolve()
            .await
            .matching_solo_oom(2, Some(16 * GIB), Some(cap), Some(12 * GIB), false)
            .is_none());
        assert!(resolve()
            .await
            .matching_solo_oom(3, Some(16 * GIB), Some(12 * GIB), None, false)
            .is_some());

        clean.finished_at_unix_ms = 35;
        observe(clean, CompletionKind::Succeeded, Some(cap)).await;
        observe(
            kill(34, 2, 7 * GIB, Some(cap), 0),
            CompletionKind::Failed,
            None,
        )
        .await;
        assert!(resolve().await.solo_ooms.is_empty());

        observe(
            kill(60, 2, 7 * GIB, Some(cap), 0),
            CompletionKind::Failed,
            Some(12 * GIB),
        )
        .await;
        assert!(resolve()
            .await
            .matching_solo_oom(2, Some(16 * GIB), Some(cap), Some(12 * GIB), false)
            .is_some());
        forget_kills_on(&db, "machine").await.unwrap();
        observe(
            kill(61, 2, 7 * GIB, Some(cap), 0),
            CompletionKind::Failed,
            None,
        )
        .await;
        assert!(resolve().await.solo_ooms.is_empty());
        let audited = db
            .query_all(
                "SELECT killed_at_unix_ms FROM memory_kill_events WHERE scope_key=?1
               AND solo_oom_json IS NOT NULL ORDER BY killed_at_unix_ms",
                (suite,),
                |row| Ok(row.get::<i64>(0)?),
            )
            .await
            .unwrap();
        assert_eq!(audited, vec![10, 20, 30, 34, 60, 61]);
    }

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

    fn warm_compile(peak: u64, at: u64) -> CellExecutionMeta {
        CellExecutionMeta {
            warmth: Some(ExecutionWarmth::PreparedWarmSlot),
            ..from_nothing(peak, at)
        }
    }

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

    fn representative(committed_at_unix_ms: u64) -> CompletedSource {
        CompletedSource {
            representative_class_compile: true,
            ..dated(committed_at_unix_ms)
        }
    }

    fn dated(committed_at_unix_ms: u64) -> CompletedSource {
        CompletedSource {
            committed_at_unix_ms: Some(committed_at_unix_ms),
            began_on_the_cell: true,
            representative_class_compile: false,
        }
    }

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
            representative_class_compile: false,
            finished_at_unix_ms: 0,
            killed: false,
        }
    }

    fn whole(bytes: u64, finished: u64, built_from_nothing: bool, compiled: bool) -> PeakReading {
        PeakReading {
            bytes,
            name: Some("rustc".into()),
            tree_committed_at_unix_ms: Some(DAY_MS + finished),
            built_from_nothing,
            compiled,
            representative_class_compile: false,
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

    fn last_step(readings: impl IntoIterator<Item = PeakReading>, streak: bool) -> PeakStep {
        let mut held = standing_at_30();
        let mut step = PeakStep::Unrelated;
        for reading in readings {
            step = held.step(&reading, PeakPolicy::Legacy { streak });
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

    #[test]
    fn a_peak_is_superseded_only_by_enough_runs_built_from_nothing_on_newer_source() {
        let held = PlatformPeak {
            standing: Some(10 * GIB),
            standing_tree_at: Some(DAY_MS),
            ..PlatformPeak::default()
        };
        assert_eq!(
            held.step(
                &reading(4 * GIB, None, true),
                PeakPolicy::Legacy { streak: true }
            ),
            PeakStep::Unrelated,
            "an undated run says nothing about newer source"
        );
        assert_eq!(
            held.step(
                &reading(4 * GIB, Some(DAY_MS), true),
                PeakPolicy::Legacy { streak: true }
            ),
            PeakStep::Unrelated,
            "the figure's own source is not newer than itself"
        );
        let almost = PlatformPeak {
            from_nothing: PEAK_SUPERSEDED_AFTER - 1,
            lower: Some((5 * GIB, Some("rustc".into()))),
            lower_tree_at: Some(3 * DAY_MS),
            ..held.clone()
        };
        let undated = PlatformPeak {
            standing_tree_at: None,
            ..almost
        };
        assert!(matches!(
            undated.step(
                &reading(4 * GIB, Some(1), true),
                PeakPolicy::Legacy { streak: true }
            ),
            PeakStep::Superseded { .. }
        ));
    }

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

        let spark = ProfileContext {
            arch: "aarch64".into(),
            ..context("bginf-sp1:bginf-sp1")
        };
        learn(&db, &spark, &id, &from_nothing(big, 30), dated(DAY_MS)).await;
        assert_eq!(judged_on(&db, &spark, &id).await, big);
        assert_eq!(judged_on(&db, &ub, &id).await, 49 * GIB / 10);
    }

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

    #[tokio::test]
    async fn heavy_cargo_class_peaks_follow_recent_representative_compiles() {
        let db = Arc::new(
            cairn_core_base::storage::migrated_test_db("process-peak-class-suite.db").await,
        );
        for class in [CellCommandClass::CargoTest, CellCommandClass::CargoClippy] {
            let heavy = suite_key("cairn", None, class).unwrap();
            let narrow = narrow_class_suite_key("cairn", class);
            let observe = |key: &str, machine: &str, meta: CellExecutionMeta, source| {
                let (db, key, machine) = (db.clone(), key.to_owned(), context(machine));
                async move {
                    observe_suite(
                        db,
                        Some(&key),
                        class,
                        &machine,
                        &meta,
                        CompletionKind::Succeeded,
                        MachineAdmission::default(),
                        source,
                    )
                    .await
                }
            };
            let on = |meta, source| observe(&heavy, "fedora:fedora", meta, source);
            let class_figure = || {
                let (db, key) = (db.clone(), heavy.clone());
                async move {
                    let demand = resolve_process_demand(
                        db,
                        None,
                        Some(&key),
                        class,
                        None,
                        &context("fedora:fedora"),
                    )
                    .await
                    .demand
                    .unwrap();
                    assert!(demand.basis.is_class_prior());
                    demand.peak_bytes
                }
            };

            on(from_nothing(30 * GIB, 1), dated(1)).await;
            on(from_nothing(29 * GIB, DAY_MS), representative(2)).await;
            for i in 0..u64::from(PEAK_AGED_AFTER_COMPILES) {
                let at = 2 * DAY_MS + i * DAY_MS;
                on(from_nothing(GIB, at), dated(3)).await;
                on(warm_no_op(GIB, at + 1), representative(3)).await;
                on(from_nothing(GIB, at + 2), representative(1)).await;
                observe(
                    &narrow,
                    "fedora:fedora",
                    from_nothing(GIB, at + 3),
                    representative(3),
                )
                .await;
            }
            assert_eq!(class_figure().await, 30 * GIB);

            let at = 13 * DAY_MS;
            on(from_nothing(4 * GIB, at), representative(4)).await;
            on(from_nothing(3 * GIB, at + 1), representative(4)).await;
            observe(
                &heavy,
                "second:second",
                from_nothing(3 * GIB, at + DAY_MS),
                representative(4),
            )
            .await;
            on(from_nothing(2 * GIB, at + 2 * DAY_MS), representative(4)).await;
            assert_eq!(class_figure().await, 30 * GIB);
            on(
                from_nothing(2 * GIB, at + 2 * DAY_MS + 1),
                representative(4),
            )
            .await;
            assert_eq!(class_figure().await, 4 * GIB);

            let at = 17 * DAY_MS;
            on(from_nothing(3 * GIB, at), representative(5)).await;
            for i in 1..u64::from(PEAK_AGED_AFTER_COMPILES) {
                on(warm_compile(2 * GIB, at + i), representative(5)).await;
            }
            assert_eq!(
                class_figure().await,
                4 * GIB,
                "ten compiles still need a spread"
            );
            on(warm_compile(2 * GIB, at + 3 * DAY_MS), representative(5)).await;
            assert_eq!(class_figure().await, 3 * GIB);
        }
    }

    #[test]
    fn standing_timestamp_comes_from_rows_at_the_platform_peak() {
        let row = |bytes, tree_at| PlatformPeak {
            standing: Some(bytes),
            standing_tree_at: Some(tree_at),
            ..PlatformPeak::default()
        };
        for rows in [[row(4, 30), row(33, 10)], [row(33, 10), row(4, 30)]] {
            let mut held = PlatformPeak::default();
            for row in rows {
                held.fold(row);
            }
            assert_eq!((held.standing, held.standing_tree_at), (Some(33), Some(10)));
            held.fold(row(33, 20));
            assert_eq!(held.standing_tree_at, Some(20));
        }
    }

    #[test]
    fn a_kill_at_or_above_standing_is_raised() {
        let held = standing_at_30();
        for bytes in [30 * GIB, 31 * GIB] {
            let mut reading = whole(bytes, 2, true, true);
            reading.killed = true;
            assert_eq!(
                held.step(&reading, PeakPolicy::Legacy { streak: false }),
                PeakStep::Raised
            );
            assert_eq!(
                PlatformPeak::default().step(&reading, PeakPolicy::Legacy { streak: false }),
                PeakStep::Raised
            );
        }
    }

    #[tokio::test]
    async fn below_standing_class_kills_preserve_age_and_bound_the_replacement() {
        for (kill, clean, expected) in [(4, 21, 21), (10, 2, 10), (33, 21, 33)] {
            let db = Arc::new(
                cairn_core_base::storage::migrated_test_db("class-kill-supersession.db").await,
            );
            let observe = |machine: &'static str, meta, kind, tree| {
                let db = db.clone();
                async move {
                    observe_suite(
                        db,
                        Some("cairn/class:cargoTest"),
                        CellCommandClass::CargoTest,
                        &context(machine),
                        &meta,
                        kind,
                        MachineAdmission::default(),
                        representative(tree),
                    )
                    .await
                }
            };
            let evidence = |machine: &'static str| {
                let db = db.clone();
                async move {
                    db.write(move |conn| {
                        Box::pin(async move {
                            let mut rows = conn
                                .query(
                                    "SELECT upper_process_peak_bytes, peak_tree_committed_at_unix_ms,
                                            lower_process_peak_bytes, lower_compile_buckets_json
                                     FROM suite_memory_evidence
                                     WHERE suite_key='cairn/class:cargoTest' AND executor_class=?1",
                                    params![machine],
                                )
                                .await?;
                            let row = rows.next().await?.unwrap();
                            Ok((
                                row.get::<i64>(0)?,
                                row.get::<Option<i64>>(1)?,
                                row.get::<Option<i64>>(2)?,
                                row.get::<Option<String>>(3)?,
                            ))
                        })
                    })
                    .await
                    .unwrap()
                }
            };
            let fedora = "fedora:fedora";
            let small = "bgsrv-ub3:bgsrv-ub3";
            let ok = CompletionKind::Succeeded;
            observe(fedora, from_nothing(33 * GIB, 1), ok, 1).await;
            observe(fedora, from_nothing(clean * GIB, 2), ok, 2).await;
            for at in 3..=u64::from(PEAK_AGED_AFTER_COMPILES) {
                observe(fedora, warm_compile(clean * GIB, at), ok, 2).await;
            }
            let before = evidence(fedora).await;
            assert_eq!(
                (before.0, before.1, before.2),
                (33 * GIB as i64, Some(1), None)
            );
            let buckets: ClassCompileBuckets =
                serde_json::from_str(before.3.as_deref().unwrap()).unwrap();
            let bucket = buckets.values().next().unwrap();
            assert_eq!(
                (bucket.cold, bucket.compiled, bucket.bytes),
                (1, 9, clean * GIB)
            );
            observe(
                small,
                oom_killed_for_test(kill * GIB, Some(64 * GIB), 0, DAY_MS),
                CompletionKind::Failed,
                4,
            )
            .await;
            if kill < 33 {
                assert_eq!(evidence(fedora).await, before);
                assert_eq!(
                    evidence(small).await,
                    ((kill * GIB) as i64, None, Some((kill * GIB) as i64), None)
                );
            } else {
                assert_eq!(
                    evidence(fedora).await,
                    (33 * GIB as i64, Some(1), None, None)
                );
                assert_eq!(
                    evidence(small).await,
                    (33 * GIB as i64, Some(4), None, None)
                );
            }
            observe(fedora, warm_compile(clean * GIB, 3 * DAY_MS + 2), ok, 3).await;
            assert_eq!(evidence(fedora).await.0, (expected * GIB) as i64);
            if kill < 33 {
                assert_eq!(evidence(fedora).await.1, Some(4));
            }
        }
    }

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
        observe(from_nothing(3 * GIB, 2), ok, representative(2 * DAY_MS)).await;
        for at in 3..=u64::from(PEAK_AGED_AFTER_COMPILES) {
            observe(warm_compile(3 * GIB, at), ok, representative(2 * DAY_MS)).await;
        }
        let mut killed = oom_killed_for_test(GIB, Some(15 * GIB), 0, 3 * DAY_MS);
        if let Some(CommandStop::OomKilled { rss_bytes, .. }) = killed.stop.as_mut() {
            *rss_bytes = None;
        }
        assert_eq!(killed.peak_process, None);
        observe(killed, CompletionKind::Failed, CompletedSource::default()).await;
        observe(
            warm_compile(3 * GIB, 4 * DAY_MS),
            ok,
            representative(3 * DAY_MS),
        )
        .await;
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
            "the qualifying cohort began before the kill, so it cannot lower the figure"
        );
    }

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
        killed_on(&db, &ub3, &id, 31 * GIB, killed_at, dated(killed_at)).await;
        for day in 6..=9 {
            compile(day, false).await;
        }
        assert_eq!(
            judged_on(&db, &fedora, &id).await,
            31 * GIB,
            "the above-standing kill started the age over"
        );
        assert_eq!(kill_floor_on(&db, &ub3, &id).await, Some(31 * GIB));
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
            assert_eq!(
                learning_identity(&placed, Some(MemoryClass::Heavy)),
                heavy()
            );
            assert_eq!(learning_identity(&placed, None), heavy());
        }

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
    use cairn_common::executor_protocol::{ExecutionMeasurementQuality, ExecutorCapabilities};

    fn test_duration_context() -> DurationContext {
        DurationContext {
            class: CellCommandClass::Other,
            warmth: ExecutionWarmth::Cold,
            now_unix_ms: 0,
        }
    }

    fn capabilities() -> ExecutorCapabilities {
        ExecutorCapabilities {
            cross_linux_targets: Vec::new(),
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
            command_cgroups: None,
            fence_unavailable: None,
            isolated_bucket_projections: false,
            memory_limited_cargo_jobs: false,
            external_program_residents: false,
            node: None,
        }
    }

    #[test]
    fn a_prior_never_exceeds_what_the_machine_has() {
        let small = ExecutorCapabilities {
            memory_budget_bytes: Some(256 * 1024 * 1024),
            disk_budget_bytes: Some(512 * 1024 * 1024),
            ..capabilities()
        };
        let prior = cold_start_prior(
            CellCommandClass::CargoTest,
            &crate::reservation_plan::PricingFacts::from(&small),
        );
        assert_eq!(prior.memory_bytes, 192 * 1024 * 1024);
        assert_eq!(prior.disk_growth_bytes, 512 * 1024 * 1024);
    }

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
        let prior = cold_start_prior(
            CellCommandClass::CargoClippy,
            &crate::reservation_plan::PricingFacts::from(&capabilities()),
        );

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
                cargo_worker_demand_bytes: None,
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

    #[test]
    fn a_thin_profile_uses_raw_high_water_without_headroom() {
        let prior = ResourceReservation {
            stated: None,
            memory_bytes: 100,
            disk_growth_bytes: 200,
            concurrency_units: 1,
            source: ResourceReservationSource::Unmeasured,
            measured_peak_bytes: None,
            cargo_worker_demand_bytes: None,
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
            cargo_worker_demand_bytes: None,
            test_phase: None,
            admission: Default::default(),
        }
    }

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

    #[test]
    fn a_fleet_prior_never_lowers_the_class_floor() {
        let evidence = FleetEvidence {
            peaks: vec![100 * 1024 * 1024, 120 * 1024 * 1024],
            disks: Vec::new(),
        };
        assert_eq!(fleet_prior(&evidence, &class_prior(), None), None);
    }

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

        let prior = cold_start_prior(
            CellCommandClass::CargoTest,
            &crate::reservation_plan::PricingFacts::from(&capabilities()),
        );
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

    #[test]
    fn a_prior_that_holds_the_number_is_not_reported_as_measured() {
        let prior = ResourceReservation {
            stated: None,
            memory_bytes: 1_000,
            disk_growth_bytes: 200,
            concurrency_units: 1,
            source: ResourceReservationSource::Unmeasured,
            measured_peak_bytes: None,
            cargo_worker_demand_bytes: None,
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
            cgroup_memory_peak_bytes: None,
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
            checkout_commit: None,
            test_phase: None,
            build_job_processes: None,
            checkout_settlement: None,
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
            cgroup_memory_peak_bytes: None,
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
            checkout_commit: None,
            test_phase: None,
            build_job_processes: None,
            checkout_settlement: None,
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
                cargo_worker_demand_bytes: None,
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
            cargo_worker_demand_bytes: None,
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
            cold_start_prior(
                CellCommandClass::CargoTest,
                &crate::reservation_plan::PricingFacts::from(&capabilities()),
            ),
            Some(SPECIMEN_BUDGET),
            test_duration_context(),
        )
        .await
    }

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
            cold_start_prior(
                CellCommandClass::CargoTest,
                &crate::reservation_plan::PricingFacts::from(&capabilities())
            )
            .memory_bytes
        );
        assert_eq!(
            thin_and_small.memory_fit,
            MemoryFit::Holds,
            "a measured peak under the cap is evidence the machine can hold it"
        );
    }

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
            cold_start_prior(
                CellCommandClass::CargoTest,
                &crate::reservation_plan::PricingFacts::from(&capabilities()),
            ),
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
            cold_start_prior(
                CellCommandClass::CargoTest,
                &crate::reservation_plan::PricingFacts::from(&capabilities()),
            ),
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

    const SPECIMEN_TOTAL: u64 = 13_000_000_000;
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
            cold_start_prior(
                CellCommandClass::CargoTest,
                &crate::reservation_plan::PricingFacts::from(&capabilities()),
            ),
            Some(SPECIMEN_BUDGET),
            test_duration_context(),
        )
        .await
    }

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
            cgroup_memory_peak_bytes: None,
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
            checkout_commit: None,
            test_phase: None,
            build_job_processes: None,
            checkout_settlement: None,
        }
    }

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

        let profile = load_profile(db, &identity, &context)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(profile.sample_count, 6);
    }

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
            (false, no_op_output(), CompletionKind::Failed),
            (
                true,
                format!("{MARKER}{{\"schemaVersion\":1,\"selection\":"),
                CompletionKind::Succeeded,
            ),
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatedBatchAdmission {
    pub floor_bytes: Option<u64>,
    pub exclusive: bool,
    pub stated_class: Option<cairn_common::executor_protocol::CellCommandClass>,
    pub classified: cairn_common::executor_protocol::CellCommandClass,
    pub items: Vec<usize>,
}

impl StatedBatchAdmission {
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

pub fn alone_waited_ms(
    metadata: &cairn_common::executor_protocol::CellExecutionMeta,
) -> Option<u64> {
    metadata
        .allocation
        .as_ref()
        .and_then(|allocation| allocation.build_jobs)
        .and_then(|jobs| jobs.alone_waited_ms)
}

fn spoken_duration(ms: u64) -> String {
    let seconds = ms / 1_000;
    match (seconds / 3_600, seconds / 60 % 60, seconds % 60) {
        (0, 0, s) => format!("{s} s"),
        (0, m, s) => format!("{m} m {s} s"),
        (h, m, _) => format!("{h} h {m} m"),
    }
}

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
