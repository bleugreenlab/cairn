use super::{run_db, run_db_borrowed};
use crate::agent_process::gc::SpawnRoom;
use crate::orchestrator::Orchestrator;
use crate::resume_timing::ResumeTimingEvent;
use cairn_core_base::storage::{
    HostMemoryEnvelope, LaneBudget, LaneShortfall, RowExt, RuntimeResourceCapacity, SpawnWindow,
};
use cairn_session::agent_process::gc::{memory_reserve, DEFAULT_SPAWN_RSS};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

#[doc(hidden)]
pub const WORKSPACE: &str = "private-runtime";

const MEMORY_EVICTION_COOLDOWN: Duration = Duration::from_secs(30);

pub const BOOT_RAMP_HORIZON: Duration = Duration::from_secs(10 * 60);
pub(crate) const BOOT_RAMP_WINDOW: u32 = 4;
#[doc(hidden)]
pub const BOOT_RAMP_WARMING_TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PrivateLaneBudget {
    pub ceiling: Option<u32>,
    pub memory: Option<HostMemoryEnvelope>,
    pub measured_at: i64,
}

pub const PRIVATE_LANE_STREAMS: u32 = 128;

impl PrivateLaneBudget {
    pub fn capacity(&self) -> RuntimeResourceCapacity {
        RuntimeResourceCapacity {
            resident_process_units: self.ceiling.unwrap_or(u32::MAX),
            logical_stream_units: PRIVATE_LANE_STREAMS,
        }
    }
}

fn host_memory(orch: &Orchestrator) -> Option<crate::agent_process::memory::SystemMemory> {
    match orch.warm_gc.as_ref() {
        Some(gc) => gc.system_memory(),
        None => orch.host_memory.system_memory(),
    }
}

pub(crate) fn host_memory_envelope(orch: &Orchestrator) -> Option<HostMemoryEnvelope> {
    host_memory(orch).map(|system| HostMemoryEnvelope {
        available_bytes: system.available,
        reserve_bytes: memory_reserve(system.total),
        unmeasured_claim_bytes: DEFAULT_SPAWN_RSS,
    })
}

pub(crate) fn private_lane_budget(orch: &Orchestrator) -> PrivateLaneBudget {
    PrivateLaneBudget {
        ceiling: orch.get_settings().private_dedicated_process_capacity,
        memory: host_memory_envelope(orch),
        measured_at: chrono::Utc::now().timestamp(),
    }
}

#[derive(Debug, Clone)]
struct LaneDecision {
    budget: PrivateLaneBudget,
    shortfall: Option<LaneShortfall>,
}

struct WarmingSpawn {
    lane: String,
    request_id: String,
    leased_at: Instant,
    reports_first_output: bool,
}

#[derive(Default)]
struct BootRamp {
    warming: HashMap<String, WarmingSpawn>,
    held_since: HashMap<String, Instant>,
    held: u64,
    longest_hold: Duration,
    ended: bool,
}

#[derive(Default)]
pub struct PrivateLaneLedger {
    decisions: Mutex<HashMap<(String, String), LaneDecision>>,
    memory_evictions: Mutex<HashMap<String, Instant>>,
    boot_ramp: Mutex<BootRamp>,
    ramp_admission: Mutex<()>,
    passes: LaneSingleFlight,
    #[cfg(any(test, feature = "test-utils"))]
    room_requests: Mutex<Vec<bool>>,
}

#[derive(Default)]
pub(crate) struct LaneSingleFlight {
    flights: Mutex<Flights>,
    ended: Condvar,
}

#[derive(Default)]
struct Flights {
    running: HashMap<(String, String), bool>,
    starts: usize,
}

impl LaneSingleFlight {
    fn lock(&self) -> std::sync::MutexGuard<'_, Flights> {
        self.flights
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn enter(&self, workspace: &str, lane: &str) -> Option<LanePass<'_>> {
        let key = (workspace.to_string(), lane.to_string());
        let mut flights = self.lock();
        if let Some(rerun) = flights.running.get_mut(&key) {
            *rerun = true;
            return None;
        }
        flights.running.insert(key.clone(), false);
        Some(LanePass {
            flight: self,
            key,
            ended: false,
        })
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn wait_idle(&self, limit: Duration) {
        let flights = self.lock();
        let _ = self.ended.wait_timeout_while(flights, limit, |flights| {
            !flights.running.is_empty() || flights.starts > 0
        });
    }
}

pub(crate) struct StartInFlight(Arc<PrivateLaneLedger>);

impl Drop for StartInFlight {
    fn drop(&mut self) {
        let flight = &self.0.passes;
        let mut flights = flight.lock();
        flights.starts = flights.starts.saturating_sub(1);
        drop(flights);
        flight.ended.notify_all();
    }
}

#[doc(hidden)]
pub struct LanePass<'a> {
    flight: &'a LaneSingleFlight,
    key: (String, String),
    ended: bool,
}

impl LanePass<'_> {
    pub(crate) fn again(&mut self) -> bool {
        let mut flights = self.flight.lock();
        if let Some(rerun) = flights.running.get_mut(&self.key) {
            if *rerun {
                *rerun = false;
                return true;
            }
        }
        flights.running.remove(&self.key);
        self.ended = true;
        drop(flights);
        self.flight.ended.notify_all();
        false
    }
}

impl Drop for LanePass<'_> {
    fn drop(&mut self) {
        if !self.ended {
            self.flight.lock().running.remove(&self.key);
            self.flight.ended.notify_all();
        }
    }
}

impl PrivateLaneLedger {
    #[doc(hidden)]
    pub fn enter_pass(&self, workspace: &str, lane: &str) -> Option<LanePass<'_>> {
        self.passes.enter(workspace, lane)
    }

    pub(crate) fn start_in_flight(self: &Arc<Self>) -> StartInFlight {
        self.passes.lock().starts += 1;
        StartInFlight(self.clone())
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn wait_for_passes(&self) {
        self.passes.wait_idle(Duration::from_secs(30));
    }

    #[cfg(any(test, feature = "test-utils"))]
    fn note_room_request(&self) {
        let free = self.ramp_admission.try_lock().is_ok();
        self.room_requests.lock().unwrap().push(free);
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn room_requests(&self) -> Vec<bool> {
        self.room_requests.lock().unwrap().clone()
    }

    pub(crate) fn lock_ramp_admission(&self) -> std::sync::MutexGuard<'_, ()> {
        self.ramp_admission
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn ramp(&self) -> Option<std::sync::MutexGuard<'_, BootRamp>> {
        self.boot_ramp.lock().ok()
    }

    pub(crate) fn spawn_window(&self) -> SpawnWindow {
        SpawnWindow {
            warming: self.ramp().map_or(0, |ramp| ramp.warming.len() as u64),
            window: BOOT_RAMP_WINDOW,
        }
    }

    #[doc(hidden)]
    pub fn begin_warming(&self, run_id: &str, lane: &str, request_id: &str, urgent: bool) {
        let Some(mut ramp) = self.ramp() else {
            return;
        };
        let now = Instant::now();
        if let Some(since) = ramp.held_since.remove(request_id) {
            ramp.held += 1;
            ramp.longest_hold = ramp.longest_hold.max(now.duration_since(since));
        }
        ramp.warming.insert(
            run_id.to_string(),
            WarmingSpawn {
                lane: lane.to_string(),
                request_id: request_id.to_string(),
                leased_at: now,
                reports_first_output: false,
            },
        );
        let warming = ramp.warming.len();
        drop(ramp);
        let mut event = ResumeTimingEvent::new("boot_ramp_lease");
        event.run_id = Some(run_id);
        event.count = Some(warming);
        event.mode = Some(if urgent { "urgent" } else { "ordinary" });
        event.emit();
    }

    pub(crate) fn expect_first_output(&self, run_id: &str) {
        if let Some(spawn) = self
            .ramp()
            .as_mut()
            .and_then(|ramp| ramp.warming.get_mut(run_id))
        {
            spawn.reports_first_output = true;
        }
    }

    #[doc(hidden)]
    pub fn release_warming(&self, run_id: &str, mode: &str) -> Option<String> {
        let spawn = self.ramp()?.warming.remove(run_id)?;
        let mut event = ResumeTimingEvent::new("boot_ramp_release").elapsed(spawn.leased_at);
        event.run_id = Some(run_id);
        event.mode = Some(mode);
        event.emit();
        Some(spawn.lane)
    }

    fn release_unless_awaiting_output(&self, run_id: &str) {
        let awaiting = self.ramp().is_some_and(|ramp| {
            ramp.warming
                .get(run_id)
                .is_some_and(|spawn| spawn.reports_first_output)
        });
        if !awaiting {
            self.release_warming(run_id, "active");
        }
    }

    fn note_ramp_hold(&self, request_id: &str) {
        if let Some(mut ramp) = self.ramp() {
            ramp.held_since
                .entry(request_id.to_string())
                .or_insert_with(Instant::now);
        }
    }

    fn warming_spawns(&self) -> Vec<(String, String, Instant)> {
        self.ramp().map_or_else(Vec::new, |ramp| {
            ramp.warming
                .iter()
                .map(|(run, spawn)| (run.clone(), spawn.request_id.clone(), spawn.leased_at))
                .collect()
        })
    }

    fn end_boot_ramp(&self) {
        let Some(mut ramp) = self.ramp() else {
            return;
        };
        if ramp.ended {
            return;
        }
        ramp.ended = true;
        let still_warming = ramp.warming.len();
        ramp.warming.clear();
        ramp.held_since.clear();
        log::info!(
            "boot ramp ended: it held {} background launch(es), the longest for {}s; {still_warming} spawn(s) were still warming",
            ramp.held,
            ramp.longest_hold.as_secs()
        );
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn warming_runs(&self) -> HashSet<String> {
        self.ramp()
            .map(|ramp| ramp.warming.keys().cloned().collect())
            .unwrap_or_default()
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn backdate_warming(&self, run_id: &str, by: Duration) {
        if let Some(spawn) = self
            .ramp()
            .as_mut()
            .and_then(|ramp| ramp.warming.get_mut(run_id))
        {
            spawn.leased_at = spawn.leased_at.checked_sub(by).expect("backdated instant");
        }
    }

    pub(crate) fn record(
        &self,
        workspace: &str,
        lane: &str,
        budget: PrivateLaneBudget,
        shortfall: Option<LaneShortfall>,
    ) {
        if let Ok(mut decisions) = self.decisions.lock() {
            decisions.insert(
                (workspace.to_string(), lane.to_string()),
                LaneDecision { budget, shortfall },
            );
        }
    }

    fn decision(&self, workspace: &str, lane: &str) -> Option<LaneDecision> {
        self.decisions
            .lock()
            .ok()?
            .get(&(workspace.to_string(), lane.to_string()))
            .cloned()
    }

    fn claim_memory_eviction(&self, lane: &str, now: Instant) -> bool {
        let Ok(mut evictions) = self.memory_evictions.lock() else {
            return false;
        };
        if evictions
            .get(lane)
            .is_some_and(|last| now.duration_since(*last) < MEMORY_EVICTION_COOLDOWN)
        {
            return false;
        }
        evictions.insert(lane.to_string(), now);
        true
    }
}

pub fn boot_ramp_active(orch: &Orchestrator) -> bool {
    chrono::Utc::now().timestamp()
        < orch
            .boot_at
            .saturating_add(BOOT_RAMP_HORIZON.as_secs() as i64)
}

pub(super) fn boot_ramp_window(orch: &Orchestrator) -> Option<SpawnWindow> {
    if !boot_ramp_active(orch) {
        orch.private_lanes.end_boot_ramp();
        return None;
    }
    let now = Instant::now();
    for (run_id, request_id, leased_at) in orch.private_lanes.warming_spawns() {
        if now.duration_since(leased_at) >= BOOT_RAMP_WARMING_TIMEOUT {
            log::warn!(
                "boot ramp: run {run_id} produced no output {}s after its lease; it no longer counts as warming",
                now.duration_since(leased_at).as_secs()
            );
            orch.private_lanes.release_warming(&run_id, "timeout");
            continue;
        }
        let launch_live = run_db({
            let db = orch.db.local.clone();
            async move {
                cairn_core_base::storage::get_admission_request(&db, &request_id)
                    .await
                    .map_err(|error| error.to_string())
            }
        })
        .map(|request| {
            request.is_some_and(|request| {
                matches!(request.state.as_str(), "leased" | "starting" | "active")
            })
        });
        if launch_live == Ok(false) {
            orch.private_lanes.release_warming(&run_id, "ended");
        }
    }
    Some(orch.private_lanes.spawn_window())
}

pub(super) fn settle_warming_start(
    orch: &Orchestrator,
    run_id: &str,
    started: &Result<bool, String>,
) {
    match started {
        Ok(true) => orch.private_lanes.release_unless_awaiting_output(run_id),
        Ok(false) | Err(_) => {
            orch.private_lanes.release_warming(run_id, "ended");
        }
    }
}

pub(super) fn note_ramp_hold(orch: &Orchestrator, head_request_id: &str) {
    orch.private_lanes.note_ramp_hold(head_request_id);
}

pub fn spawn_reports_first_output(orch: &Orchestrator, run_id: &str) {
    orch.private_lanes.expect_first_output(run_id);
}

pub fn spawn_produced_first_output(orch: &Orchestrator, run_id: &str) {
    if let Some(lane) = orch.private_lanes.release_warming(run_id, "first_output") {
        super::ordinary_admission::promote_private_lane(orch, &lane);
    }
}

pub(super) fn make_room_for_head(orch: &Orchestrator, lane: &str, shortfall: &LaneShortfall) {
    #[cfg(any(test, feature = "test-utils"))]
    orch.private_lanes.note_room_request();
    let evicted = match shortfall {
        LaneShortfall::Memory {
            head_estimate_bytes,
            ..
        } => {
            if !orch
                .private_lanes
                .claim_memory_eviction(lane, Instant::now())
            {
                return;
            }
            orch.collect_warm(SpawnRoom::Bytes(*head_estimate_bytes))
        }
        LaneShortfall::Units { .. } => {
            let holders = match lane_unit_holders(orch, lane) {
                Ok(holders) => holders,
                Err(error) => {
                    log::warn!(
                        "ordinary admission lane {lane} could not list unit holders: {error}"
                    );
                    return;
                }
            };
            orch.evict_one_warm_unit(&holders).into_iter().collect()
        }
        LaneShortfall::Streams { .. }
        | LaneShortfall::Ramp { .. }
        | LaneShortfall::StartupRecovery
        | LaneShortfall::PipeHealth { .. }
        | LaneShortfall::MemoryUnmeasured { .. }
        | LaneShortfall::HostOffline { .. } => Vec::new(),
    };
    if !evicted.is_empty() {
        log::info!(
            "ordinary admission lane {lane} evicted {} warm process(es) for its queue head ({shortfall:?})",
            evicted.len()
        );
    }
}

fn lane_unit_holders(orch: &Orchestrator, lane: &str) -> Result<HashSet<String>, String> {
    let db = orch.db.local.clone();
    let lane = lane.to_string();
    run_db(async move {
        db.query_all(
            "SELECT launch_key FROM runtime_admission_requests WHERE workspace_key=?1 AND resource_lane=?2 AND state='active'",
            (WORKSPACE.to_string(), lane),
            |row| row.text(0),
        )
        .await
        .map(|keys| {
            keys.into_iter()
                .filter_map(|key| cairn_core_base::storage::launch_run_id(&key).map(str::to_string))
                .collect()
        })
        .map_err(|error| error.to_string())
    })
}

pub async fn private_lane_budgets(
    orch: &Orchestrator,
) -> cairn_core_base::storage::DbResult<Vec<LaneBudget>> {
    private_lane_budgets_from(
        &orch.db.local,
        &orch.private_lanes,
        orch.get_settings().private_dedicated_process_capacity,
        orch.boot_at,
    )
    .await
}

pub async fn private_lane_budgets_from(
    db: &cairn_core_base::storage::LocalDb,
    ledger: &PrivateLaneLedger,
    current_ceiling: Option<u32>,
    boot_at: i64,
) -> cairn_core_base::storage::DbResult<Vec<LaneBudget>> {
    let occupancy = cairn_core_base::storage::lane_occupancy(db, WORKSPACE).await?;
    let boot_ramp = (chrono::Utc::now().timestamp()
        < boot_at.saturating_add(BOOT_RAMP_HORIZON.as_secs() as i64))
    .then(|| ledger.spawn_window());
    let host_in_flight =
        cairn_core_base::storage::host_in_flight_bytes(db, DEFAULT_SPAWN_RSS).await?;
    Ok(occupancy
        .into_iter()
        .map(|lane| {
            let decision = ledger.decision(WORKSPACE, &lane.lane);
            lane_budget(lane, decision, host_in_flight, current_ceiling, boot_ramp)
        })
        .collect())
}

fn lane_budget(
    lane: cairn_core_base::storage::LaneOccupancy,
    decision: Option<LaneDecision>,
    host_in_flight: u64,
    current_ceiling: Option<u32>,
    boot_ramp: Option<SpawnWindow>,
) -> LaneBudget {
    let memory = decision
        .as_ref()
        .and_then(|decision| decision.budget.memory);
    let unmeasured = memory.map_or(DEFAULT_SPAWN_RSS, |memory| memory.unmeasured_claim_bytes);
    LaneBudget {
        in_flight_bytes: host_in_flight,
        ceiling: decision
            .as_ref()
            .map_or(current_ceiling, |decision| decision.budget.ceiling),
        memory,
        measured_at: decision
            .as_ref()
            .map(|decision| decision.budget.measured_at),
        per_process_bytes: lane.typical_claim_bytes.unwrap_or(unmeasured),
        shortfall: decision
            .and_then(|decision| decision.shortfall)
            .filter(|_| lane.queued > 0),
        lane: lane.lane,
        active_units: lane.active_units,
        queued: lane.queued,
        boot_ramp,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallLaneBudget {
    pub budget: LaneBudget,
    pub admitted: bool,
}

pub(crate) async fn call_lane_budgets_from(
    db: &cairn_core_base::storage::LocalDb,
    ledger: &PrivateLaneLedger,
) -> cairn_core_base::storage::DbResult<Vec<CallLaneBudget>> {
    let workspace = cairn_core_base::storage::CALL_ADMISSION_WORKSPACE;
    let occupancy = cairn_core_base::storage::lane_occupancy(db, workspace).await?;
    let host_in_flight =
        cairn_core_base::storage::host_in_flight_bytes(db, DEFAULT_SPAWN_RSS).await?;
    Ok(occupancy
        .into_iter()
        .map(|lane| {
            let decision = ledger.decision(workspace, &lane.lane);
            let admitted = decision
                .as_ref()
                .is_some_and(|decision| decision.shortfall.is_none());
            CallLaneBudget {
                budget: lane_budget(lane, decision, host_in_flight, None, None),
                admitted,
            }
        })
        .collect())
}

pub async fn call_lane_budgets(
    orch: &Orchestrator,
) -> cairn_core_base::storage::DbResult<Vec<CallLaneBudget>> {
    call_lane_budgets_from(&orch.db.local, &orch.private_lanes).await
}

fn gib(bytes: u64) -> String {
    format!("{:.1} GiB", bytes as f64 / (1u64 << 30) as f64)
}

pub fn describe_lane(budget: &LaneBudget, now: i64) -> String {
    let bound = match budget.ceiling {
        Some(ceiling) => format!(", operator ceiling {ceiling}"),
        None => ", no unit ceiling".to_string(),
    };
    lane_line(&budget.lane, &bound, budget, now)
}

pub fn describe_call_lane(budget: &LaneBudget, now: i64) -> String {
    let bound = match (budget.measured_at, budget.ceiling, budget.memory) {
        (None, _, _) => String::new(),
        (Some(_), Some(cap), Some(_)) => format!(", fan-out cap {cap}"),
        (Some(_), Some(bound), None) => format!(", at most {bound} while memory is unmeasured"),
        (Some(_), None, _) => ", no count bound".to_string(),
    };
    lane_line(
        &format!("{} ephemeral calls", budget.lane),
        &bound,
        budget,
        now,
    )
}

fn lane_line(name: &str, bound: &str, budget: &LaneBudget, now: i64) -> String {
    let mut line = format!(
        "{name}: {} active, {} queued",
        budget.active_units, budget.queued
    );
    line.push_str(bound);
    if let Some(ramp) = budget.boot_ramp {
        line.push_str(&format!(
            ", boot ramp: {} of {} warming",
            ramp.warming, ramp.window
        ));
    }
    match (budget.memory, budget.headroom_bytes(), budget.measured_at) {
        (Some(memory), Some(headroom), _) => {
            line.push_str(&format!(
                "; memory headroom {} above a {} reserve",
                gib(headroom),
                gib(memory.reserve_bytes)
            ));
            if budget.in_flight_bytes > 0 {
                line.push_str(&format!(
                    " ({} held for spawns in flight)",
                    gib(budget.in_flight_bytes)
                ));
            }
        }
        (_, _, Some(_)) => {
            line.push_str("; host memory unmeasured, so memory does not brake admission")
        }
        (_, _, None) => line.push_str("; no admission pass has measured memory yet"),
    }
    if let Some(measured_at) = budget.measured_at {
        line.push_str(&format!(
            ", measured {}s ago",
            now.saturating_sub(measured_at).max(0)
        ));
    }
    line
}

pub fn describe_shortfall(shortfall: &LaneShortfall) -> String {
    match shortfall {
        LaneShortfall::Memory {
            available_bytes,
            reserve_bytes,
            in_flight_bytes,
            head_estimate_bytes,
            interactive_room_bytes,
        } => {
            let mut clause = format!(
                "it needs about {} and only {} is free above the {} reserve",
                gib(*head_estimate_bytes),
                gib(available_bytes
                    .saturating_sub(*reserve_bytes)
                    .saturating_sub(*in_flight_bytes)),
                gib(*reserve_bytes)
            );
            if *interactive_room_bytes > 0 {
                clause.push_str(&format!(
                    ", of which it leaves {} for ordinary sessions",
                    gib(*interactive_room_bytes)
                ));
            }
            clause
        }
        LaneShortfall::Units { active, ceiling } => {
            format!(
                "the operator ceiling of {ceiling} resident processes is full ({active} active)"
            )
        }
        LaneShortfall::Streams { active, ceiling } => {
            format!("the stream ceiling of {ceiling} is full ({active} active)")
        }
        LaneShortfall::Ramp { warming, window } => format!(
            "the boot ramp starts background launches only while fewer than {window} spawns are warming up ({warming} are)"
        ),
        LaneShortfall::StartupRecovery => {
            "the host is still finishing startup recovery, and its agent callback gateway refuses calls until it does".to_string()
        }
        LaneShortfall::PipeHealth { assessment } => format!(
            "this host refuses new processes, whatever memory is free ({})",
            assessment.describe()
        ),
        LaneShortfall::MemoryUnmeasured { in_flight_requests } => format!(
            "this host's memory cannot be measured, so the lane starts one launch at a time ({in_flight_requests} starting)"
        ),
        LaneShortfall::HostOffline { since, held, .. } => format!(
            "{}; {held} launch(es) that need it are waiting",
            describe_network_wait(*since)
        ),
    }
}

pub(crate) fn describe_network_wait(since_unix_s: i64) -> String {
    let since = chrono::DateTime::from_timestamp(since_unix_s, 0)
        .map(|at| at.with_timezone(&chrono::Local).format("%H:%M").to_string())
        .unwrap_or_else(|| since_unix_s.to_string());
    format!("it is waiting for this machine's network, which has had no connection since {since}")
}

pub(crate) fn render_launch_line(
    projection: &cairn_core_base::storage::ProviderAdmissionRecord,
) -> Option<String> {
    use cairn_core_base::storage::RuntimeAdmissionState as State;
    let lane_name = &projection.resource_lane;
    match projection.state {
        Some(State::Queued) => {
            if let Some(reason) = &projection.launch_wait_reason {
                return Some(format!("Launch: waiting. {reason}\n"));
            }
            let mut line = match (projection.position, projection.behind_count) {
                (Some(position), Some(behind)) => format!(
                    "Launch: queued for a session slot on {lane_name}, position {position} of {}",
                    position + behind
                ),
                _ => format!("Launch: queued for a session slot on {lane_name}"),
            };
            line.push_str(".\n");
            if projection.reason
                == Some(cairn_core_base::storage::RuntimeAdmissionReason::WaitingForStartupRecovery)
            {
                line.push_str(&format!(
                    "Waiting because {}.\n",
                    describe_shortfall(&LaneShortfall::StartupRecovery)
                ));
            }
            if let Some(since_ms) = projection.network_wait_since_unix_ms {
                line.push_str(&format!(
                    "Waiting because {}.\n",
                    describe_network_wait(since_ms / 1_000)
                ));
            }
            Some(line)
        }
        Some(State::Leased | State::Starting) => Some(format!(
            "Launch: admitted on {lane_name}; its process is starting.\n"
        )),
        _ => None,
    }
}

pub async fn describe_job_launch(orch: &Orchestrator, job_id: &str) -> Option<String> {
    let published = crate::runtime_admission::published_provider_admission(orch)
        .await
        .ok()?;
    let projection = published
        .snapshot
        .records
        .iter()
        .find(|record| record.owner.job_id.as_deref() == Some(job_id))?;
    if projection.state.is_none() {
        return Some(
            "Launch: provider admission authority unavailable; live state is unknown.\n".into(),
        );
    }
    render_launch_line(projection)
}

pub fn promote_private_lanes_blocking(orch: &Orchestrator) {
    super::ordinary_admission::launch_owed_successors(orch);
    let db = orch.db.local.clone();
    let lanes = match run_db(async move {
        db.query_all(
            "SELECT DISTINCT resource_lane FROM runtime_admission_requests WHERE workspace_key=?1 AND state IN ('queued','leased','starting','active')",
            (WORKSPACE.to_string(),),
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())
    }) {
        Ok(lanes) => lanes,
        Err(error) => {
            log::warn!("ordinary admission could not list private lanes: {error}");
            return;
        }
    };
    for lane in lanes {
        if let Err(error) = super::ordinary_admission::promote_private_lane_blocking(orch, &lane) {
            log::warn!("ordinary admission lane {lane} stopped promoting: {error}");
        }
    }
}

pub(crate) fn promote_private_lanes(orch: &Orchestrator) {
    let promoter = orch.clone();
    orch.spawn_blocking_detached(move || promote_private_lanes_blocking(&promoter));
}

pub fn withdraw_orphaned_ordinary_admissions(orch: &Orchestrator) -> usize {
    let queued = match run_db_borrowed(async {
        cairn_core_base::storage::list_queued_ordinary_launches(&orch.db.local)
            .await
            .map_err(|error| error.to_string())
    }) {
        Ok(queued) => queued,
        Err(error) => {
            log::warn!("ordinary admission could not list queued launches: {error}");
            return 0;
        }
    };
    let mut withdrawn = 0;
    for launch in queued {
        if run_settled(orch, &launch.run_id) != Some(true) {
            continue;
        }
        let retired = matches!(
            run_db_borrowed(async {
                orch.db
                    .local
                    .write(|conn| {
                        let run_id = launch.run_id.clone();
                        Box::pin(async move {
                            let withdrawn =
                                cairn_core_base::storage::withdraw_queued_ordinary_admission(
                                    conn,
                                    &run_id,
                                    "run settled before admission",
                                    chrono::Utc::now().timestamp(),
                                )
                                .await?;
                            if let Some(withdrawn) = &withdrawn {
                                crate::orchestrator::attention_push::return_withdrawn_delivery_conn(
                                    conn, withdrawn,
                                )
                                .await;
                            }
                            Ok(withdrawn.is_some())
                        })
                    })
                    .await
                    .map_err(|error| error.to_string())
            }),
            Ok(true)
        );
        if retired {
            orch.db.local.provider_admission_changed();
            withdrawn += 1;
        }
    }
    if withdrawn > 0 {
        log::info!("ordinary admission withdrew {withdrawn} queued request(s) whose run had already settled");
    }
    withdrawn
}

pub(super) fn run_settled(orch: &Orchestrator, run_id: &str) -> Option<bool> {
    let status = run_db_borrowed(async {
        let owning = cairn_core_base::routing::owning_db_for_run(&orch.db, run_id)
            .await
            .map_err(|error| error.to_string())?;
        owning
            .query_opt_text("SELECT status FROM runs WHERE id=?1", (run_id.to_string(),))
            .await
            .map_err(|error| error.to_string())
    })
    .ok()?;
    Some(!status.is_some_and(|status| matches!(status.as_str(), "starting" | "live")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn concurrent_triggers_on_a_lane_run_one_pass_and_exactly_one_more() {
        let flight = LaneSingleFlight::default();
        let mut pass = flight.enter("w", "lane").expect("the first trigger runs");
        for _ in 0..10 {
            assert!(flight.enter("w", "lane").is_none());
        }
        let other = flight.enter("w", "other").expect("lanes are independent");
        let call = flight
            .enter("calls", "lane")
            .expect("workspaces are independent");
        drop((other, call));
        assert!(pass.again(), "triggers during the pass earn one more run");
        assert!(!pass.again(), "and only one");
        assert!(
            flight.enter("w", "lane").is_some(),
            "the ended pass freed the lane"
        );
    }

    #[test]
    fn a_dropped_pass_frees_its_lane() {
        let flight = LaneSingleFlight::default();
        let pass = flight.enter("w", "lane").unwrap();
        assert!(flight.enter("w", "lane").is_none());
        drop(pass);
        assert!(flight.enter("w", "lane").is_some());
    }

    #[test]
    fn a_trigger_racing_the_end_of_a_pass_is_never_lost() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::{Arc, Barrier};
        for _ in 0..2_000 {
            let flight = Arc::new(LaneSingleFlight::default());
            let served = Arc::new(AtomicUsize::new(0));
            let barrier = Arc::new(Barrier::new(2));
            let mut pass = flight.enter("w", "lane").unwrap();
            let trigger = {
                let (flight, served, barrier) = (flight.clone(), served.clone(), barrier.clone());
                std::thread::spawn(move || {
                    barrier.wait();
                    if let Some(mut own) = flight.enter("w", "lane") {
                        served.fetch_add(1, Ordering::SeqCst);
                        while own.again() {}
                    }
                })
            };
            barrier.wait();
            while pass.again() {
                served.fetch_add(1, Ordering::SeqCst);
            }
            trigger.join().unwrap();
            assert_eq!(
                served.load(Ordering::SeqCst),
                1,
                "the trigger was served once"
            );
        }
    }
}
