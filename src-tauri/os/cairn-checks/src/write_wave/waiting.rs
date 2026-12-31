use super::*;

#[doc(hidden)]
pub const WRITE_CHECK_INLINE_WAIT: std::time::Duration =
    std::time::Duration::from_millis(cairn_common::write_contract::WRITE_CHECK_INLINE_WAIT_MS);

#[derive(Clone, Copy, Debug)]
#[doc(hidden)]
pub struct InlineWaitBounds {
    pub start: std::time::Duration,
    pub total: std::time::Duration,
}

pub const WRITE_CHECK_INLINE_WAIT_BOUNDS: InlineWaitBounds = InlineWaitBounds {
    start: std::time::Duration::from_millis(
        cairn_common::write_contract::WRITE_CHECK_START_WAIT_MS,
    ),
    total: WRITE_CHECK_INLINE_WAIT,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InlineWaitOutcome {
    Served,
    PendingNotStarted,
    PendingRunning,
    PendingAtBound,
}

impl InlineWaitOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Served => "served",
            Self::PendingNotStarted => "pending_not_started",
            Self::PendingRunning => "pending_running",
            Self::PendingAtBound => "pending_at_bound",
        }
    }
}

pub fn classify_expired_wait(admitted: bool, stage: WaveStage) -> InlineWaitOutcome {
    match (admitted, stage) {
        (false, _) => InlineWaitOutcome::PendingNotStarted,
        (true, WaveStage::Running) => InlineWaitOutcome::PendingRunning,
        (true, _) => InlineWaitOutcome::PendingAtBound,
    }
}

pub struct PendingWave {
    pub outcome: InlineWaitOutcome,
    pub waited: std::time::Duration,
    pub progress: WaveProgress,
}

#[doc(hidden)]
pub async fn await_write_check_wave<G, F, D, DF>(
    guard: G,
    bounds: InlineWaitBounds,
    mut progress: tokio::sync::watch::Receiver<WaveProgress>,
    wave: F,
    deliver_late: D,
) -> Option<String>
where
    G: Send + 'static,
    F: std::future::Future<Output = Option<String>> + Send + 'static,
    D: FnOnce(String) -> DF + Send + 'static,
    DF: std::future::Future<Output = ()> + Send + 'static,
{
    let span = tracing::info_span!(
        target: "profiler",
        "write_check_inline_wait",
        outcome = "caller_dropped",
        stage = tracing::field::Empty,
        executor = tracing::field::Empty,
        admitted = tracing::field::Empty,
        start_bound_ms = whole_ms(bounds.start),
        total_bound_ms = whole_ms(bounds.total),
        suite_count = tracing::field::Empty,
        fixer_count = tracing::field::Empty,
        planning_ms = tracing::field::Empty,
        time_to_dispatch_ms = tracing::field::Empty,
        time_to_first_admission_ms = tracing::field::Empty,
        lane_count = tracing::field::Empty,
        max_lane_queue_ms = tracing::field::Empty,
        max_lane_exec_ms = tracing::field::Empty,
        slowest_lane = tracing::field::Empty,
        slowest_lane_queue_ms = tracing::field::Empty,
        slowest_lane_exec_ms = tracing::field::Empty,
        record_ms = tracing::field::Empty,
    );
    let (offer, mut inline) = tokio::sync::oneshot::channel::<OfferedOutcome>();
    cairn_common::task::spawn(async move {
        let outcome = cairn_common::task::spawn(async move {
            let _guard = guard;
            wave.await
        })
        .await;
        hand_off_wave_outcome(offer, settled_wave_summary(outcome), deliver_late).await;
    });
    let started = tokio::time::Instant::now();
    let mut clock = InlineWaitClock {
        started_unix_ms: unix_time_ms_for_checks(),
        first_admission: None,
    };
    let mut admitted = progress.borrow_and_update().admitted;
    if admitted {
        clock.first_admission = Some(std::time::Duration::ZERO);
    }
    let mut watching = true;
    let settled = loop {
        let bound = if admitted { bounds.total } else { bounds.start };
        tokio::select! {
            biased;
            offered = &mut inline => break Some(offered),
            changed = progress.changed(), if watching => {
                watching = changed.is_ok();
                admitted = progress.borrow_and_update().admitted;
                if admitted && clock.first_admission.is_none() {
                    clock.first_admission = Some(started.elapsed());
                }
            }
            () = tokio::time::sleep_until(started + bound) => break None,
        }
    };
    let last = progress.borrow().clone();
    match settled {
        Some(Ok(offered)) => {
            record_inline_wait(
                &span,
                InlineWaitOutcome::Served.as_str(),
                &last,
                admitted,
                &clock,
            );
            log::debug!(
                "when:write checks answered inline after {}ms",
                started.elapsed().as_millis()
            );
            claim_offered_outcome(offered)
        }
        Some(Err(_)) => {
            record_inline_wait(&span, "wave_lost", &last, admitted, &clock);
            None
        }
        None => {
            inline.close();
            if let Ok(offered) = inline.try_recv() {
                record_inline_wait(
                    &span,
                    InlineWaitOutcome::Served.as_str(),
                    &last,
                    admitted,
                    &clock,
                );
                return claim_offered_outcome(offered);
            }
            let pending = PendingWave {
                outcome: classify_expired_wait(admitted, last.stage),
                waited: started.elapsed(),
                progress: last,
            };
            record_inline_wait(
                &span,
                pending.outcome.as_str(),
                &pending.progress,
                admitted,
                &clock,
            );
            let why = pending_wave_reason(&pending, unix_time_ms_for_checks());
            log::info!(
                "when:write checks pending after {}s ({}): {why}",
                pending.waited.as_secs(),
                pending.outcome.as_str()
            );
            Some(pending_write_checks_summary(&why))
        }
    }
}

pub struct InlineWaitClock {
    pub started_unix_ms: u64,
    pub first_admission: Option<std::time::Duration>,
}

pub fn record_inline_wait(
    span: &tracing::Span,
    outcome: &str,
    progress: &WaveProgress,
    admitted: bool,
    clock: &InlineWaitClock,
) {
    span.record("outcome", outcome);
    span.record("stage", progress.stage.as_str());
    if let Some(executor) = progress.executor.as_deref() {
        span.record("executor", executor);
    }
    span.record("admitted", admitted);
    record_wave_phases(span, progress, clock, unix_time_ms_for_checks());
}

fn record_wave_phases(
    span: &tracing::Span,
    progress: &WaveProgress,
    clock: &InlineWaitClock,
    now_unix_ms: u64,
) {
    let phases = &progress.phases;
    if let Some(count) = phases.suite_count {
        span.record("suite_count", count as u64);
    }
    if let Some(count) = phases.fixer_count {
        span.record("fixer_count", count as u64);
    }
    if let Some(planning_ms) = phases.planning_ms {
        span.record("planning_ms", planning_ms);
    }
    if let Some(dispatched) = phases.dispatch_started_unix_ms {
        span.record(
            "time_to_dispatch_ms",
            dispatched.saturating_sub(clock.started_unix_ms),
        );
    }
    let first_admission = phases
        .admitted_unix_ms
        .map(|admitted| admitted.saturating_sub(clock.started_unix_ms))
        .or(clock.first_admission.map(whole_ms));
    if let Some(first_admission) = first_admission {
        span.record("time_to_first_admission_ms", first_admission);
    }
    let lanes = phases.lane_timings(now_unix_ms);
    if !lanes.is_empty() {
        span.record("lane_count", lanes.len() as u64);
        let max_queue = lanes.iter().map(|lane| lane.queue_ms).max();
        let max_exec = lanes.iter().map(|lane| lane.exec_ms).max();
        span.record("max_lane_queue_ms", max_queue.unwrap_or(0));
        span.record("max_lane_exec_ms", max_exec.unwrap_or(0));
        if let Some(slowest) = lanes
            .iter()
            .max_by_key(|lane| lane.queue_ms.saturating_add(lane.exec_ms))
        {
            span.record("slowest_lane", slowest.name);
            span.record("slowest_lane_queue_ms", slowest.queue_ms);
            span.record("slowest_lane_exec_ms", slowest.exec_ms);
        }
    }
    if let Some(record_ms) = phases.record_ms {
        span.record("record_ms", record_ms);
    }
}

pub fn whole_ms(duration: std::time::Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

#[doc(hidden)]
pub type OfferedOutcome = (Option<String>, tokio::sync::oneshot::Sender<()>);

// WHY: A successful send only buffers the summary; cancellation before receipt must still trigger late delivery.
#[doc(hidden)]
pub async fn hand_off_wave_outcome<D, DF>(
    offer: tokio::sync::oneshot::Sender<OfferedOutcome>,
    summary: Option<String>,
    deliver_late: D,
) where
    D: FnOnce(String) -> DF,
    DF: std::future::Future<Output = ()>,
{
    let (receipt, received) = tokio::sync::oneshot::channel::<()>();
    let claimed = match offer.send((summary.clone(), receipt)) {
        Ok(()) => received.await.is_ok(),
        Err(_) => false,
    };
    if !claimed {
        if let Some(summary) = summary {
            deliver_late(summary).await;
        }
    }
}

pub fn claim_offered_outcome((summary, receipt): OfferedOutcome) -> Option<String> {
    let _ = receipt.send(());
    summary
}

pub fn settled_wave_summary(
    outcome: Result<Option<String>, tokio::task::JoinError>,
) -> Option<String> {
    match outcome {
        Ok(summary) => summary,
        Err(error) => {
            log::error!("when:write check wave ended abnormally: {error}");
            Some(format!(
                "Checks: \u{2717} the write-check wave ended abnormally ({error}). The commit is \
                 unaffected; no verdict was recorded for it. Read cairn:~/checks for the branch's current verdicts."
            ))
        }
    }
}
