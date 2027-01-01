use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use tokio::sync::{mpsc, watch};

use super::sweep::SweepReport;
use crate::models::{Execution, ExecutionGateCensus, Issue};
use crate::orchestrator::Orchestrator;
use cairn_core_base::services::Clock;

pub const STALL_AFTER_S: i64 = 300;

const STALL_REPEAT_S: i64 = 300;

const WATCHDOG_TICK: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Trigger {
    Boot,
    Tick,
    Nudge,
}

impl Trigger {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Boot => "boot",
            Self::Tick => "tick",
            Self::Nudge => "nudge",
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct SweepLoopConfig {
    pub debounce: Duration,
    pub max_sleep: Duration,
}

impl Default for SweepLoopConfig {
    fn default() -> Self {
        Self {
            debounce: Duration::from_millis(250),
            max_sleep: Duration::from_secs(60),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PassSummary {
    pub passes_completed: u64,
    pub trigger: Option<Trigger>,
    pub line: String,
    pub failed: bool,
}

pub struct SweepPulse {
    installed: AtomicBool,
    boot_at: AtomicI64,
    last_started_at: AtomicI64,
    last_completed_at: AtomicI64,
    last_duration_ms: AtomicU64,
    passes_started: AtomicU64,
    passes_completed: AtomicU64,
    evaluated: Mutex<HashMap<String, i64>>,
    passes: watch::Sender<PassSummary>,
    report_drain_running: AtomicBool,
}

impl Default for SweepPulse {
    fn default() -> Self {
        Self::new()
    }
}

impl SweepPulse {
    pub fn new() -> Self {
        Self {
            installed: AtomicBool::new(false),
            boot_at: AtomicI64::new(0),
            last_started_at: AtomicI64::new(0),
            last_completed_at: AtomicI64::new(0),
            last_duration_ms: AtomicU64::new(0),
            passes_started: AtomicU64::new(0),
            passes_completed: AtomicU64::new(0),
            evaluated: Mutex::new(HashMap::new()),
            passes: watch::channel(PassSummary::default()).0,
            report_drain_running: AtomicBool::new(false),
        }
    }

    pub(crate) fn mark_installed(&self, now: i64) {
        self.boot_at.store(now, Ordering::Relaxed);
        self.installed.store(true, Ordering::Release);
    }

    fn pass_started(&self, now: i64) {
        self.last_started_at.store(now, Ordering::Relaxed);
        self.passes_started.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn pass_completed(&self, now: i64, duration: Duration, summary: PassSummary) {
        self.last_completed_at.store(now, Ordering::Relaxed);
        self.last_duration_ms
            .store(duration_ms(duration), Ordering::Relaxed);
        let passes_completed = self.passes_completed.fetch_add(1, Ordering::AcqRel) + 1;
        self.passes.send_replace(PassSummary {
            passes_completed,
            ..summary
        });
    }

    pub fn passes_started(&self) -> u64 {
        self.passes_started.load(Ordering::Relaxed)
    }

    pub fn passes_completed(&self) -> u64 {
        self.passes_completed.load(Ordering::Acquire)
    }

    pub fn subscribe(&self) -> watch::Receiver<PassSummary> {
        self.passes.subscribe()
    }

    fn progress_at(&self) -> Option<i64> {
        if !self.installed.load(Ordering::Acquire) {
            return None;
        }
        match self.last_completed_at.load(Ordering::Relaxed) {
            0 => Some(self.boot_at.load(Ordering::Relaxed)),
            completed => Some(completed),
        }
    }

    pub fn stalled_since(&self, now: i64) -> Option<i64> {
        stalled_since_at(now, self.progress_at())
    }

    fn readings(&self) -> StallReadings {
        StallReadings {
            progress_at: self.progress_at(),
            last_pass_ms: self.last_duration_ms.load(Ordering::Relaxed),
        }
    }

    fn evaluated(&self) -> std::sync::MutexGuard<'_, HashMap<String, i64>> {
        self.evaluated
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn note_evaluated(&self, execution_id: &str, now: i64) {
        self.evaluated().insert(execution_id.to_string(), now);
    }

    pub(crate) fn retain_evaluated(&self, held: &HashSet<String>) {
        self.evaluated().retain(|id, _| held.contains(id));
    }

    pub fn evaluated_at(&self, execution_id: &str) -> Option<i64> {
        self.evaluated().get(execution_id).copied()
    }

    pub fn stamp(&self, execution_id: &str, census: &mut ExecutionGateCensus) {
        if census.held {
            census.evaluated_at = self.evaluated_at(execution_id);
        }
    }

    pub fn stamp_issue(&self, issue: &mut Issue) {
        for held in &mut issue.held_executions {
            self.stamp(&held.execution_id, &mut held.census);
        }
    }

    pub fn stamp_executions<'a>(&self, executions: impl IntoIterator<Item = &'a mut Execution>) {
        for execution in executions {
            if let Some(census) = execution.gate_census.as_mut() {
                self.stamp(&execution.id, census);
            }
        }
    }
}

fn duration_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn stalled_since_at(now: i64, progress_at: Option<i64>) -> Option<i64> {
    progress_at.filter(|at| now - at > STALL_AFTER_S)
}

pub(crate) async fn run_gate_sweep_loop(
    orch: Orchestrator,
    mut nudges: mpsc::UnboundedReceiver<()>,
    config: SweepLoopConfig,
) {
    orch.sweep_pulse.mark_installed(orch.services.clock.now());
    log::info!("execution gate sweep loop started");
    let mut trigger = Trigger::Boot;
    let mut open = true;
    loop {
        pass(&orch, trigger).await;
        let bound = sleep_bound(&orch, config.max_sleep).await;
        trigger = if open {
            tokio::select! {
                nudge = nudges.recv() => match nudge {
                    Some(()) => {
                        tokio::time::sleep(config.debounce).await;
                        while nudges.try_recv().is_ok() {}
                        Trigger::Nudge
                    }
                    None => {
                        open = false;
                        log::warn!(
                            "execution gate sweep lost its nudge channel; sweeping on the timer"
                        );
                        tokio::time::sleep(bound).await;
                        Trigger::Tick
                    }
                },
                _ = tokio::time::sleep(bound) => Trigger::Tick,
            }
        } else {
            tokio::time::sleep(bound).await;
            Trigger::Tick
        };
    }
}

async fn sleep_bound(orch: &Orchestrator, max_sleep: Duration) -> Duration {
    let now = orch.services.clock.now();
    match super::sweep::next_gate_due_after(orch, now).await {
        Some(due) => Duration::from_secs(u64::try_from(due - now).unwrap_or(0)).min(max_sleep),
        None => max_sleep,
    }
}

async fn pass(orch: &Orchestrator, trigger: Trigger) {
    let pulse = &orch.sweep_pulse;
    pulse.pass_started(orch.services.clock.now());
    let started = Instant::now();
    spawn_report_drain(orch);
    let outcome = super::sweep::sweep(orch).await;
    let duration = started.elapsed();
    let summary = match outcome {
        Ok(report) => {
            let line = pass_line(trigger, &report, duration);
            log::info!("{line}");
            PassSummary {
                trigger: Some(trigger),
                line,
                ..PassSummary::default()
            }
        }
        Err(error) => {
            let line = format!(
                "execution gate sweep pass failed trigger={} duration_ms={} error={error}",
                trigger.as_str(),
                duration_ms(duration)
            );
            log::error!("{line}");
            PassSummary {
                trigger: Some(trigger),
                line,
                failed: true,
                ..PassSummary::default()
            }
        }
    };
    pulse.pass_completed(orch.services.clock.now(), duration, summary);
}

fn spawn_report_drain(orch: &Orchestrator) {
    struct Running(Arc<SweepPulse>);
    impl Drop for Running {
        fn drop(&mut self) {
            self.0.report_drain_running.store(false, Ordering::Release);
        }
    }
    if orch
        .sweep_pulse
        .report_drain_running
        .swap(true, Ordering::AcqRel)
    {
        return;
    }
    let running = Running(orch.sweep_pulse.clone());
    let drain = orch.clone();
    orch.spawn_detached(async move {
        let _running = running;
        crate::execution::report_resolution::drain_all(&drain).await;
    });
}

pub fn pass_line(trigger: Trigger, report: &SweepReport, duration: Duration) -> String {
    format!(
        "execution gate sweep pass trigger={} duration_ms={} evaluated={} candidates={} \
         released={} foreclosed={} clauses={} settle_wait_ms={} settle_lock_ms={} facts_ms={} \
         act_ms={} act_records={} act_resumes={} act_resume_ms={} act_displacements={}",
        trigger.as_str(),
        duration_ms(duration),
        report.evaluated,
        report.candidates,
        report.released.len(),
        report.foreclosed.len(),
        clause_tally(&report.clauses),
        report.queue.wait_ms,
        report.queue.lock_ms,
        report.queue.facts_ms,
        report.queue.act_ms,
        report.queue.act_records,
        report.queue.act_resumes,
        report.queue.act_resume_ms,
        report.queue.act_displacements,
    )
}

fn clause_tally(clauses: &BTreeMap<(String, &'static str), usize>) -> String {
    if clauses.is_empty() {
        return "-".to_string();
    }
    let mut facts: Vec<(&str, Vec<String>)> = Vec::new();
    for ((fact, outcome), count) in clauses {
        let entry = format!("{outcome}={count}");
        match facts.last_mut() {
            Some((last, entries)) if *last == fact.as_str() => entries.push(entry),
            _ => facts.push((fact.as_str(), vec![entry])),
        }
    }
    facts
        .into_iter()
        .map(|(fact, entries)| format!("{fact}:{}", entries.join(",")))
        .collect::<Vec<_>>()
        .join(";")
}

#[derive(Debug, Clone)]
pub struct StallReadings {
    pub progress_at: Option<i64>,
    pub last_pass_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StallEvent {
    Onset { since: i64 },
    Repeat { since: i64 },
    Recovered { lasted_s: i64 },
}

#[derive(Debug, Default)]
pub struct StallMonitor {
    stall: Option<(i64, i64)>,
}

impl StallMonitor {
    pub fn observe(&mut self, now: i64, readings: &StallReadings) -> Option<StallEvent> {
        match (stalled_since_at(now, readings.progress_at), self.stall) {
            (Some(since), None) => {
                self.stall = Some((since, now));
                Some(StallEvent::Onset { since })
            }
            (Some(since), Some((_, reported))) => {
                if now - reported >= STALL_REPEAT_S {
                    self.stall = Some((since, now));
                    Some(StallEvent::Repeat { since })
                } else {
                    None
                }
            }
            (None, Some((since, _))) => {
                self.stall = None;
                Some(StallEvent::Recovered {
                    lasted_s: now - since,
                })
            }
            (None, None) => None,
        }
    }
}

fn stall_line(event: StallEvent, readings: &StallReadings) -> String {
    match event {
        StallEvent::Onset { since } | StallEvent::Repeat { since } => {
            format!(
                "execution gate sweep stalled since={} last_pass_ms={}",
                crate::clock::stamp(since).unwrap_or_else(|| since.to_string()),
                readings.last_pass_ms,
            )
        }
        StallEvent::Recovered { lasted_s } => {
            format!("execution gate sweep recovered stalled_for_s={lasted_s}")
        }
    }
}

pub(crate) fn spawn_sweep_watchdog(pulse: Arc<SweepPulse>, clock: Arc<dyn Clock>) {
    let spawned = std::thread::Builder::new()
        .name("gate-sweep-watchdog".to_string())
        .spawn(move || {
            let mut monitor = StallMonitor::default();
            loop {
                std::thread::sleep(WATCHDOG_TICK);
                let readings = pulse.readings();
                let Some(event) = monitor.observe(clock.now(), &readings) else {
                    continue;
                };
                let line = stall_line(event, &readings);
                match event {
                    StallEvent::Recovered { .. } => log::info!("{line}"),
                    _ => log::error!("{line}"),
                }
            }
        });
    if let Err(error) = spawned {
        log::error!("could not start the gate sweep watchdog: {error}");
    }
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod testing {
    use super::*;

    pub async fn pass(orch: &Orchestrator, trigger: Trigger) {
        super::pass(orch, trigger).await;
    }

    pub async fn run_gate_sweep_loop(
        orch: Orchestrator,
        nudges: mpsc::UnboundedReceiver<()>,
        config: SweepLoopConfig,
    ) {
        super::run_gate_sweep_loop(orch, nudges, config).await;
    }

    pub fn mark_installed(pulse: &SweepPulse, now: i64) {
        pulse.mark_installed(now);
    }
}
