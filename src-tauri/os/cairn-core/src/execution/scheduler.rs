use chrono::{DateTime, Utc};

use crate::orchestrator::Orchestrator;

const MAX_SLEEP: std::time::Duration = std::time::Duration::from_secs(60);
#[doc(hidden)]
pub const NO_PROGRESS_RETRY: std::time::Duration = std::time::Duration::from_secs(5);

async fn run_scheduler_loop(orch: Orchestrator) {
    log::info!("Scheduler started");
    use crate::attention_host::StoreContainment;
    use crate::orchestrator::wakes::live;
    use cairn_attention::wakes::rebuild::current_boot;
    let live_wakes = live::LiveWakeResolver::default();
    let containment = std::sync::Arc::new(StoreContainment::new(&orch));

    loop {
        live_wakes.kick(&orch, current_boot(), containment.clone());
        let wake_schedules = crate::orchestrator::wakes::load_active_wake_schedules(&orch.db.local)
            .await
            .unwrap_or_else(|error| {
                log::error!("Failed to load wake schedules: {error}");
                Vec::new()
            });
        let mut provider_holds = Vec::new();
        for db in orch.db.all_dbs().await {
            if let Err(error) =
                cairn_attention::wakes::provider_limits::supersede_orphaned_provider_limit_holds(
                    &db,
                    Utc::now().timestamp(),
                )
                .await
            {
                log::error!("Failed to retire orphaned provider limit holds: {error}");
            }
            match cairn_attention::wakes::provider_limits::load_active_provider_limit_holds(&db)
                .await
            {
                Ok(holds) => provider_holds.extend(holds),
                Err(error) => log::error!("Failed to load provider limit holds: {error}"),
            }
        }
        sort_oldest_first(&mut provider_holds);
        let now = Utc::now();

        let next_wake_due = wake_schedules
            .iter()
            .filter_map(|schedule| {
                if schedule.due_at(now.timestamp()).is_some() {
                    Some(now.timestamp())
                } else {
                    schedule.next_due_at(now.timestamp())
                }
            })
            .filter_map(|timestamp| DateTime::<Utc>::from_timestamp(timestamp, 0))
            .min();
        let next_measure_due = cairn_attention::wakes::measures::next_measure_due(&orch.db.local)
            .await
            .unwrap_or_else(|error| {
                log::error!("Failed to load the next wake measure: {error}");
                None
            })
            .map(|due| due.max(now.timestamp()))
            .and_then(|due| DateTime::<Utc>::from_timestamp(due, 0));
        let next_metric_due = cairn_attention::wakes::metrics::next_metric_wake(
            &crate::attention_host::measurements(&orch),
            now.timestamp_millis(),
        )
        .await
        .map(|due| due.max(now.timestamp_millis()))
        .and_then(DateTime::<Utc>::from_timestamp_millis);
        let next_criterion_due =
            crate::issues::criteria::next_criterion_due(&orch, now.timestamp_millis())
                .await
                .map(|due| due.max(now.timestamp_millis()))
                .and_then(DateTime::<Utc>::from_timestamp_millis);
        let soonest = next_wake_due
            .into_iter()
            .chain(next_measure_due)
            .chain(next_metric_due)
            .chain(next_criterion_due)
            .chain(provider_holds.iter().filter_map(|hold| {
                hold.next_due_at()
                    .and_then(|at| DateTime::<Utc>::from_timestamp(at, 0))
            }))
            .min();
        let sleep_dur = match soonest {
            Some(fire) => (fire - now)
                .to_std()
                .unwrap_or(std::time::Duration::ZERO)
                .min(MAX_SLEEP),
            None => MAX_SLEEP,
        };
        let supply_changed = orch.supply_changed();
        let supply_woke = tokio::select! {
            _ = tokio::time::sleep(sleep_dur) => false,
            _ = cairn_attention::wakes::metrics::scheduler_wake().notified() => false,
            _ = supply_changed.notified() => {
                tokio::time::sleep(SUPPLY_CHANGE_DEBOUNCE).await;
                crate::orchestrator::wakes::release_holds_on_supply_change(
                    &orch,
                    Utc::now().timestamp(),
                )
                .await;
                true
            }
        };

        let retry_delay = fire_due(
            &orch,
            &wake_schedules,
            if supply_woke {
                &[]
            } else {
                provider_holds.as_slice()
            },
            Utc::now(),
        )
        .await;
        if !retry_delay.is_zero() {
            tokio::time::sleep(retry_delay).await;
        }
    }
}

const SUPPLY_CHANGE_DEBOUNCE: std::time::Duration = std::time::Duration::from_secs(2);

fn sort_oldest_first(holds: &mut [cairn_attention::wakes::provider_limits::ProviderLimitHold]) {
    holds.sort_by(|left, right| {
        (left.created_at, left.id.as_str()).cmp(&(right.created_at, right.id.as_str()))
    });
}

async fn fire_due(
    orch: &Orchestrator,
    wake_schedules: &[crate::orchestrator::wakes::WakeSchedule],
    provider_holds: &[cairn_attention::wakes::provider_limits::ProviderLimitHold],
    wake: DateTime<Utc>,
) -> std::time::Duration {
    let mut retry_delay = std::time::Duration::ZERO;
    for schedule in wake_schedules {
        if schedule.due_at(wake.timestamp()).is_none() {
            continue;
        }
        match crate::orchestrator::wakes::fire_wake_schedule(orch, schedule, wake.timestamp()).await
        {
            Ok(true) => {}
            Ok(false) => retry_delay = retry_delay.max(NO_PROGRESS_RETRY),
            Err(error) => {
                log::error!("Failed to fire wake schedule '{}': {}", schedule.id, error);
                retry_delay = MAX_SLEEP;
            }
        }
    }
    match cairn_attention::wakes::measures::fire_due_measures(
        &crate::attention_host::measurements(orch),
        wake.timestamp(),
    )
    .await
    {
        Ok(false) => {}
        Ok(true) => retry_delay = retry_delay.max(NO_PROGRESS_RETRY),
        Err(error) => {
            log::error!("Failed to fire wake measures: {error}");
            retry_delay = MAX_SLEEP;
        }
    }
    let now_ms = wake.timestamp_millis();
    if cairn_attention::wakes::metrics::next_metric_wake(
        &crate::attention_host::measurements(orch),
        now_ms,
    )
    .await
    .is_some_and(|due| due <= now_ms)
        && !cairn_attention::wakes::metrics::fire_due_metrics(
            &crate::attention_host::measurements(orch),
            now_ms,
        )
        .await
    {
        retry_delay = MAX_SLEEP;
    }
    if crate::issues::criteria::next_criterion_due(orch, now_ms)
        .await
        .is_some_and(|due| due <= now_ms)
        && !crate::issues::criteria::fire_due_criteria(orch, now_ms).await
    {
        retry_delay = MAX_SLEEP;
    }
    for hold in provider_holds {
        if hold.due_at(wake.timestamp()).is_none() {
            continue;
        }
        match crate::orchestrator::wakes::resolve_provider_limit_hold(orch, hold, wake.timestamp())
            .await
        {
            Ok(true) => {}
            Ok(false) => retry_delay = retry_delay.max(NO_PROGRESS_RETRY),
            Err(error) => {
                log::error!("Failed to resolve provider hold '{}': {error}", hold.id);
                retry_delay = MAX_SLEEP;
            }
        }
    }
    retry_delay
}

pub(crate) fn spawn_scheduler(orch: Orchestrator) {
    crate::execution::gates::sweep::install_sweep_notifier(orch.clone());
    crate::execution::gates::pulse::spawn_sweep_watchdog(
        orch.sweep_pulse.clone(),
        orch.services.clock.clone(),
    );
    cairn_common::task::spawn(run_scheduler_loop(orch));
}

#[cfg(feature = "test-utils")]
pub async fn fire_due_for_test(
    orch: &Orchestrator,
    wake_schedules: &[crate::orchestrator::wakes::WakeSchedule],
    provider_holds: &[cairn_attention::wakes::provider_limits::ProviderLimitHold],
    wake: DateTime<Utc>,
) -> std::time::Duration {
    fire_due(orch, wake_schedules, provider_holds, wake).await
}
