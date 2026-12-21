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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::gates::sweep::testing::{env, execution, file, resolve_issue, Env};
    use serde_json::json;

    fn readings(progress_at: Option<i64>) -> StallReadings {
        StallReadings {
            progress_at,
            last_pass_ms: 7,
        }
    }

    fn merged_after(number: i32) -> serde_json::Value {
        json!([{"fact": "issue_resolution", "issue": format!("cairn://p/prj/{number}"), "resolution": "merged"}])
    }

    fn start_loop(env: &Env, config: SweepLoopConfig) -> mpsc::UnboundedSender<()> {
        let (tx, rx) = mpsc::unbounded_channel();
        cairn_common::task::spawn(run_gate_sweep_loop(env.orch.clone(), rx, config));
        tx
    }

    async fn passes(env: &Env, passes: u64) -> PassSummary {
        let mut rx = env.orch.sweep_pulse.subscribe();
        let summary = tokio::time::timeout(
            Duration::from_secs(5),
            rx.wait_for(|summary| summary.passes_completed >= passes),
        )
        .await
        .unwrap_or_else(|_| panic!("no pass {passes} within 5s"))
        .unwrap()
        .clone();
        summary
    }

    #[test]
    fn the_monitor_reports_onset_repeat_and_recovery_once_each() {
        let mut monitor = StallMonitor::default();
        let progress = Some(1_000);
        assert_eq!(monitor.observe(1_000 + 299, &readings(progress)), None);
        assert_eq!(monitor.observe(1_000 + 300, &readings(progress)), None);
        assert_eq!(
            monitor.observe(1_000 + 360, &readings(progress)),
            Some(StallEvent::Onset { since: 1_000 })
        );
        assert_eq!(monitor.observe(1_000 + 361, &readings(progress)), None);
        assert_eq!(
            monitor.observe(1_000 + 360 + 299, &readings(progress)),
            None
        );
        assert_eq!(
            monitor.observe(1_000 + 360 + 300, &readings(progress)),
            Some(StallEvent::Repeat { since: 1_000 })
        );
        assert_eq!(
            monitor.observe(1_000 + 360 + 301, &readings(progress)),
            None
        );
        assert_eq!(
            monitor.observe(1_000 + 700, &readings(Some(1_000 + 699))),
            Some(StallEvent::Recovered { lasted_s: 700 })
        );
        assert_eq!(
            monitor.observe(1_000 + 701, &readings(Some(1_000 + 699))),
            None
        );
        let mut idle = StallMonitor::default();
        assert_eq!(idle.observe(1_000_000, &readings(None)), None);
    }

    #[test]
    fn the_pass_line_carries_every_count_and_the_clause_tally() {
        let mut report = SweepReport {
            released: vec!["a".to_string()],
            foreclosed: vec!["g".to_string()],
            evaluated: 5,
            candidates: 2,
            ..SweepReport::default()
        };
        report
            .clauses
            .insert(("issue_resolution".to_string(), "no_evidence"), 3);
        report
            .clauses
            .insert(("issue_resolution".to_string(), "satisfied"), 1);
        report
            .clauses
            .insert(("pr_state".to_string(), "foreclosed"), 1);
        assert_eq!(
            pass_line(Trigger::Nudge, &report, Duration::from_millis(12)),
            "execution gate sweep pass trigger=nudge duration_ms=12 evaluated=5 candidates=2 \
             released=1 foreclosed=1 \
             clauses=issue_resolution:no_evidence=3,satisfied=1;pr_state:foreclosed=1 \
             settle_wait_ms=0 settle_lock_ms=0 facts_ms=0 act_ms=0 act_records=0 act_resumes=0 \
             act_resume_ms=0 act_displacements=0"
        );
        let timed = SweepReport {
            queue: crate::execution::queue::SettleTimings {
                wait_ms: 1,
                lock_ms: 9,
                facts_ms: 8,
                act_ms: 30,
                act_records: 2,
                act_resumes: 3,
                act_resume_ms: 25,
                act_displacements: 1,
            },
            ..SweepReport::default()
        };
        assert_eq!(
            pass_line(Trigger::Tick, &timed, Duration::ZERO),
            "execution gate sweep pass trigger=tick duration_ms=0 evaluated=0 candidates=0 \
             released=0 foreclosed=0 clauses=- settle_wait_ms=1 settle_lock_ms=9 facts_ms=8 \
             act_ms=30 act_records=2 act_resumes=3 act_resume_ms=25 act_displacements=1"
        );
    }

    #[tokio::test]
    async fn a_merge_while_holds_are_pending_releases_them_within_one_pass() {
        let env = env("pulse-merge.db").await;
        file(&env, 2, merged_after(1)).await.unwrap();
        file(&env, 3, merged_after(1)).await.unwrap();
        assert_eq!(execution(&env, 2).await.1, "held");
        assert_eq!(execution(&env, 3).await.1, "held");

        let nudge = start_loop(&env, SweepLoopConfig::default());
        let boot = passes(&env, 1).await;
        assert_eq!(boot.trigger, Some(Trigger::Boot));

        crate::issues::status::update_status(
            &env.orch,
            "i1",
            "merged",
            crate::issues::status::ResolutionActor::Agent,
        )
        .await
        .unwrap();
        nudge.send(()).unwrap();
        let after = passes(&env, 2).await;
        assert_eq!(after.trigger, Some(Trigger::Nudge), "{}", after.line);
        assert_eq!(execution(&env, 2).await.1, "running");
        assert_eq!(execution(&env, 3).await.1, "running");
    }

    async fn report_awaiting_confirmation(env: &Env, number: i32) -> String {
        use crate::models::{
            ExecutionSnapshot, RecipeFile, RecipeSnapshot, TriggerContext, TriggerType,
        };
        let recipe = RecipeFile::from_yaml(crate::execution::report_resolution::REPORT_RECIPE_YAML)
            .unwrap()
            .into_recipe(None, Some("p".to_string()));
        let snapshot = ExecutionSnapshot::new(
            RecipeSnapshot {
                id: recipe.id.clone(),
                name: recipe.name.clone(),
                description: recipe.description.clone(),
                trigger: recipe.trigger.clone(),
                nodes: recipe.nodes.clone(),
                edges: recipe.edges.clone(),
            },
            Default::default(),
            Default::default(),
            TriggerContext {
                issue_id: Some(format!("i{number}")),
                project_id: "p".to_string(),
                trigger_type: TriggerType::Manual,
                event_payload: None,
                initiated_via: None,
            },
        );
        let [(node_id, report_name)] = <[_; 1]>::try_from(
            crate::execution::report_resolution::report_terminals(&snapshot),
        )
        .unwrap();
        let (execution_id, job_id) = (format!("report-{number}"), format!("reporter-{number}"));
        env.db
            .execute(
                "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot, lifecycle)
                   VALUES(?1, 'report', ?2, 'p', 'running', 1, 1, ?3, 'canonical')",
                (
                    execution_id.clone(),
                    format!("i{number}"),
                    snapshot.to_json().unwrap(),
                ),
            )
            .await
            .unwrap();
        env.db
            .execute(
                "INSERT INTO jobs(id, execution_id, project_id, issue_id, node_name, recipe_node_id, status, uri_segment, created_at, updated_at)
                   VALUES(?1, ?2, 'p', ?3, 'Reporter', ?4, 'complete', 'reporter', 1, 1)",
                (job_id.clone(), execution_id, format!("i{number}"), node_id),
            )
            .await
            .unwrap();
        env.db
            .execute(
                "INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
                   VALUES(?1, ?2, ?3, '{\"result\":\"measured\"}', 1, ?3, 0, 1, 1)",
                (format!("report-artifact-{number}"), job_id.clone(), report_name),
            )
            .await
            .unwrap();
        job_id
    }

    #[tokio::test]
    async fn a_confirmed_report_releases_its_waiter_without_holding_the_sweep_through_its_resolution(
    ) {
        let env = env("pulse-report-done.db").await;
        let reporter = report_awaiting_confirmation(&env, 1).await;
        let done_after_1 =
            json!([{"fact": "issue_resolution", "issue": "cairn://p/prj/1", "resolution": "done"}]);
        file(&env, 2, done_after_1).await.unwrap();
        file(&env, 3, merged_after(4)).await.unwrap();
        assert_eq!(execution(&env, 2).await.1, "held");
        assert_eq!(execution(&env, 3).await.1, "held");

        crate::execution::checkpoints::confirm_artifact(&env.orch, &env.db, &reporter, None, None)
            .await
            .unwrap();
        env.db
            .execute(
                "UPDATE executions SET status = 'complete' WHERE id = 'report-1'",
                (),
            )
            .await
            .unwrap();

        let in_flight = crate::issues::crud::lock_resolution(&env.db, "i1").await;
        resolve_issue(&env, 4, "merged").await;
        tokio::time::timeout(Duration::from_secs(5), pass(&env.orch, Trigger::Tick))
            .await
            .expect("a sweep pass never waits on an issue's resolution cascade");
        assert_eq!(
            execution(&env, 3).await.1,
            "running",
            "another issue's gate releases while 1 is still resolving"
        );
        assert_eq!(execution(&env, 2).await.1, "held", "1 is not done yet");

        let confirmed_at = env
            .db
            .query_opt_i64(
                "SELECT report_resolution_at FROM executions WHERE id = 'report-1'",
                (),
            )
            .await
            .unwrap()
            .expect("the confirmation recorded its intent");
        drop(in_flight);
        tokio::time::timeout(Duration::from_secs(5), async {
            while env
                .db
                .query_opt_text("SELECT status FROM issues WHERE id = 'i1'", ())
                .await
                .unwrap()
                .as_deref()
                != Some("done")
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the confirmed report resolves its issue done");
        let settled =
            crate::issues::resolution_tests::settled_event(&env.orch, "i1", Duration::from_secs(5))
                .await
                .expect("the settlement records its event");
        assert_eq!(settled["requested_at_ms"], confirmed_at * 1000);
        pass(&env.orch, Trigger::Nudge).await;
        assert_eq!(
            execution(&env, 2).await.1,
            "running",
            "the next pass after the resolution releases its waiter"
        );
    }

    #[test]
    fn a_loop_with_no_completed_pass_counts_from_its_start() {
        let pulse = SweepPulse::new();
        assert_eq!(pulse.stalled_since(10_000), None);
        pulse.mark_installed(1_000);
        assert_eq!(pulse.stalled_since(1_300), None);
        assert_eq!(pulse.stalled_since(1_301), Some(1_000));
    }
}
