use cairn_config::library::LibraryRoots;

use chrono::{DateTime, Datelike, Days, Duration, LocalResult, NaiveDate, TimeZone, Timelike, Utc};
use chrono_tz::Tz;

use crate::config::recipes as config_recipes;
use crate::config::ConfigResult;
use crate::models::{
    RecipeNode, RecipeTrigger, ScheduleAt, ScheduleConfig, ScheduleEvery, SchedulePeriod,
    TriggerType,
};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};

const MAX_SLEEP: std::time::Duration = std::time::Duration::from_secs(60);
#[doc(hidden)]
pub const NO_PROGRESS_RETRY: std::time::Duration = std::time::Duration::from_secs(5);

#[doc(hidden)]
pub struct ScheduledRecipe {
    pub id: String,
    pub name: String,
    pub project_id: String,
    pub project_key: String,
    pub schedule_config: ScheduleConfig,
}

#[doc(hidden)]
pub fn calculate_next_fire(
    config: &ScheduleConfig,
    timezone: &Tz,
    last_execution: Option<i64>,
) -> Option<DateTime<Utc>> {
    let now = Utc::now();
    let now_tz = now.with_timezone(timezone);

    match &config.every {
        ScheduleEvery::Period(period) => {
            let at = config.at.as_ref()?;
            calculate_period_next_fire(period, at, &now_tz, timezone)
        }
        ScheduleEvery::Interval(interval) => {
            calculate_interval_next_fire(interval, &now, last_execution)
        }
    }
}

#[doc(hidden)]
pub fn calculate_period_next_fire(
    period: &SchedulePeriod,
    at: &ScheduleAt,
    now_tz: &DateTime<Tz>,
    timezone: &Tz,
) -> Option<DateTime<Utc>> {
    match period {
        SchedulePeriod::Hour => {
            let mut date = now_tz.date_naive();
            let mut hour = now_tz.hour();
            let mut next = resolve_local_datetime(timezone, date, hour, at.minute)?;

            if next <= *now_tz {
                if hour == 23 {
                    date = date.checked_add_days(Days::new(1))?;
                    hour = 0;
                } else {
                    hour += 1;
                }
                next = resolve_local_datetime(timezone, date, hour, at.minute)?;
            }

            Some(next.with_timezone(&Utc))
        }
        SchedulePeriod::Day => {
            let mut date = now_tz.date_naive();
            let mut next = resolve_local_datetime(timezone, date, at.hour, at.minute)?;

            if next <= *now_tz {
                date = date.checked_add_days(Days::new(1))?;
                next = resolve_local_datetime(timezone, date, at.hour, at.minute)?;
            }

            Some(next.with_timezone(&Utc))
        }
        SchedulePeriod::Weekday => {
            let mut date = now_tz.date_naive();
            loop {
                let next = resolve_local_datetime(timezone, date, at.hour, at.minute)?;
                let weekday = next.weekday().num_days_from_monday();
                if weekday < 5 && next > *now_tz {
                    return Some(next.with_timezone(&Utc));
                }
                date = date.checked_add_days(Days::new(1))?;
            }
        }
        SchedulePeriod::Week => {
            let target_weekday = at.day.unwrap_or(1);

            let current_weekday = now_tz.weekday().num_days_from_sunday();
            let mut days_until = if target_weekday > current_weekday {
                target_weekday - current_weekday
            } else if target_weekday == current_weekday {
                0
            } else {
                7 - current_weekday + target_weekday
            };

            let mut date = now_tz
                .date_naive()
                .checked_add_days(Days::new(days_until as u64))?;
            let mut next = resolve_local_datetime(timezone, date, at.hour, at.minute)?;

            if next <= *now_tz {
                days_until += 7;
                date = now_tz
                    .date_naive()
                    .checked_add_days(Days::new(days_until as u64))?;
                next = resolve_local_datetime(timezone, date, at.hour, at.minute)?;
            }

            Some(next.with_timezone(&Utc))
        }
        SchedulePeriod::Month => {
            let target_day = at.day.unwrap_or(1);
            let mut date = date_in_month(now_tz.year(), now_tz.month(), target_day)?;
            let mut next = resolve_local_datetime(timezone, date, at.hour, at.minute)?;

            if next <= *now_tz {
                let (year, month) = next_month(now_tz.year(), now_tz.month());
                date = date_in_month(year, month, target_day)?;
                next = resolve_local_datetime(timezone, date, at.hour, at.minute)?;
            }

            Some(next.with_timezone(&Utc))
        }
    }
}

fn resolve_local_datetime(
    timezone: &Tz,
    date: NaiveDate,
    hour: u32,
    minute: u32,
) -> Option<DateTime<Tz>> {
    match timezone.with_ymd_and_hms(date.year(), date.month(), date.day(), hour, minute, 0) {
        LocalResult::Single(dt) => Some(dt),
        LocalResult::Ambiguous(earliest, _) => Some(earliest),
        LocalResult::None => {
            let local = date.and_hms_opt(hour, minute, 0)?;
            (1..=180).find_map(|minutes| {
                let candidate = local + Duration::minutes(minutes);
                timezone.from_local_datetime(&candidate).earliest()
            })
        }
    }
}

fn date_in_month(year: i32, month: u32, target_day: u32) -> Option<NaiveDate> {
    let last_day = last_day_of_month(year, month)?;
    NaiveDate::from_ymd_opt(year, month, target_day.min(last_day))
}

fn last_day_of_month(year: i32, month: u32) -> Option<u32> {
    let (next_year, next_month) = next_month(year, month);
    let first_of_next = NaiveDate::from_ymd_opt(next_year, next_month, 1)?;
    Some(first_of_next.pred_opt()?.day())
}

fn next_month(year: i32, month: u32) -> (i32, u32) {
    if month == 12 {
        (year + 1, 1)
    } else {
        (year, month + 1)
    }
}

#[doc(hidden)]
pub fn calculate_interval_next_fire(
    interval: &crate::models::ScheduleInterval,
    now: &DateTime<Utc>,
    last_execution: Option<i64>,
) -> Option<DateTime<Utc>> {
    let total_seconds = (interval.days as i64 * 86400)
        + (interval.hours as i64 * 3600)
        + (interval.minutes as i64 * 60);

    if total_seconds == 0 {
        return None;
    }

    let base_time = if let Some(last) = last_execution {
        DateTime::<Utc>::from_timestamp(last, 0)?
    } else {
        *now
    };

    let next = base_time + Duration::seconds(total_seconds);

    if next <= *now {
        Some(*now + Duration::seconds(total_seconds))
    } else {
        Some(next)
    }
}

#[doc(hidden)]
pub fn get_timezone() -> Tz {
    iana_time_zone::get_timezone()
        .ok()
        .and_then(|timezone| timezone.parse().ok())
        .unwrap_or(chrono_tz::UTC)
}

async fn load_scheduled_recipes(orch: &Orchestrator) -> Vec<ScheduledRecipe> {
    let mut result = Vec::new();
    let config_dir = &orch.config_dir;

    if let Ok(ws_recipes) = config_recipes::list_recipes(&LibraryRoots::workspace(config_dir)) {
        for recipe_result in ws_recipes {
            if let ConfigResult::Ok(fr) = recipe_result {
                if fr.recipe.trigger == RecipeTrigger::Schedule
                    && fr.recipe.child_recipe_id.is_none()
                {
                    log::warn!(
                        "scheduler: skipping workspace-scoped scheduled recipe '{}' \
                         — a scheduled fire needs a project home",
                        fr.recipe.id
                    );
                }
            }
        }
    }

    for (project_id, project_key) in load_projects(&orch.db.local).await {
        let roots = match orch.library_roots_async(Some(&project_id)).await {
            Ok(roots) => roots,
            Err(error) => {
                log::warn!("scheduler: skipping project {project_id}'s scheduled recipes: {error}");
                continue;
            }
        };
        let Ok(proj_recipes) = config_recipes::list_recipes(&roots) else {
            continue;
        };
        for recipe_result in proj_recipes {
            let ConfigResult::Ok(fr) = recipe_result else {
                continue;
            };
            if fr.recipe.trigger != RecipeTrigger::Schedule
                || fr.recipe.child_recipe_id.is_some()
                || !fr.is_project_scoped()
            {
                continue;
            }
            let Some(schedule_config) = schedule_config_of(&fr.recipe.nodes) else {
                continue;
            };
            result.push(ScheduledRecipe {
                id: fr.recipe.id,
                name: fr.recipe.name,
                project_id: project_id.clone(),
                project_key: project_key.clone(),
                schedule_config,
            });
        }
    }

    result
}

fn schedule_config_of(nodes: &[RecipeNode]) -> Option<ScheduleConfig> {
    nodes.iter().find_map(|node| {
        node.trigger_config.as_ref().and_then(|tc| {
            (tc.trigger_type == RecipeTrigger::Schedule)
                .then(|| tc.schedule_config.clone())
                .flatten()
        })
    })
}

async fn load_projects(db: &LocalDb) -> Vec<(String, String)> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn.query("SELECT id, key FROM projects", ()).await?;
            let mut projects = Vec::new();
            while let Some(row) = rows.next().await? {
                projects.push((row.text(0)?, row.text(1)?));
            }
            Ok(projects)
        })
    })
    .await
    .unwrap_or_default()
}

#[doc(hidden)]
pub async fn last_scheduled_fire(orch: &Orchestrator, recipe: &ScheduledRecipe) -> Option<i64> {
    let db = orch.db.for_project(&recipe.project_key).await;
    // WHY: scheduled executions carry a NULL project_id and local projects share
    // the private database, so the issue join scopes recipe ids (filenames) to
    // their project.
    db.query_opt_i64(
        "SELECT MAX(e.started_at) FROM executions e \
         JOIN issues i ON i.id = e.issue_id \
         WHERE e.recipe_id = ?1 AND e.triggered_by = 'schedule' AND i.project_id = ?2",
        (recipe.id.clone(), recipe.project_id.clone()),
    )
    .await
    .ok()
    .flatten()
}

#[doc(hidden)]
pub fn due_at(
    next_fires: &[(ScheduledRecipe, DateTime<Utc>)],
    wake: DateTime<Utc>,
) -> Vec<&ScheduledRecipe> {
    next_fires
        .iter()
        .filter(|(_, fire)| *fire <= wake)
        .map(|(recipe, _)| recipe)
        .collect()
}

async fn run_scheduler_loop(orch: Orchestrator) {
    log::info!("Recipe scheduler started");
    use crate::orchestrator::wakes::{current_boot, live, StoreContainment};
    let live_wakes = live::LiveWakeResolver::default();
    let containment = std::sync::Arc::new(StoreContainment::new(&orch));

    loop {
        live_wakes.kick(&orch, current_boot(), containment.clone());
        let timezone = get_timezone();
        let recipes = load_scheduled_recipes(&orch).await;
        let wake_schedules = crate::orchestrator::wakes::load_active_wake_schedules(&orch.db.local)
            .await
            .unwrap_or_else(|error| {
                log::error!("Failed to load wake schedules: {error}");
                Vec::new()
            });
        let mut provider_holds = Vec::new();
        for db in orch.db.all_dbs().await {
            if let Err(error) = crate::orchestrator::wakes::supersede_orphaned_provider_limit_holds(
                &db,
                Utc::now().timestamp(),
            )
            .await
            {
                log::error!("Failed to retire orphaned provider limit holds: {error}");
            }
            match crate::orchestrator::wakes::load_active_provider_limit_holds(&db).await {
                Ok(holds) => provider_holds.extend(holds),
                Err(error) => log::error!("Failed to load provider limit holds: {error}"),
            }
        }
        sort_oldest_first(&mut provider_holds);
        let now = Utc::now();

        let mut next_fires: Vec<(ScheduledRecipe, DateTime<Utc>)> = Vec::new();
        for recipe in recipes {
            let last = last_scheduled_fire(&orch, &recipe).await;
            if let Some(next) = calculate_next_fire(&recipe.schedule_config, &timezone, last) {
                next_fires.push((recipe, next));
            }
        }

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
        let next_measure_due =
            crate::orchestrator::wakes::measures::next_measure_due(&orch.db.local)
                .await
                .unwrap_or_else(|error| {
                    log::error!("Failed to load the next wake measure: {error}");
                    None
                })
                .map(|due| due.max(now.timestamp()))
                .and_then(|due| DateTime::<Utc>::from_timestamp(due, 0));
        let next_metric_due =
            crate::orchestrator::wakes::metrics::next_metric_wake(&orch, now.timestamp_millis())
                .await
                .map(|due| due.max(now.timestamp_millis()))
                .and_then(DateTime::<Utc>::from_timestamp_millis);
        let next_criterion_due =
            crate::issues::criteria::next_criterion_due(&orch, now.timestamp_millis())
                .await
                .map(|due| due.max(now.timestamp_millis()))
                .and_then(DateTime::<Utc>::from_timestamp_millis);
        let soonest = next_fires
            .iter()
            .map(|(_, fire)| *fire)
            .chain(next_wake_due)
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
            _ = crate::orchestrator::wakes::metrics::scheduler_wake().notified() => false,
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
            &next_fires,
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

fn sort_oldest_first(holds: &mut [crate::orchestrator::wakes::ProviderLimitHold]) {
    holds.sort_by(|left, right| {
        (left.created_at, left.id.as_str()).cmp(&(right.created_at, right.id.as_str()))
    });
}

async fn fire_due(
    orch: &Orchestrator,
    next_fires: &[(ScheduledRecipe, DateTime<Utc>)],
    wake_schedules: &[crate::orchestrator::wakes::WakeSchedule],
    provider_holds: &[crate::orchestrator::wakes::ProviderLimitHold],
    wake: DateTime<Utc>,
) -> std::time::Duration {
    let mut retry_delay = std::time::Duration::ZERO;
    for recipe in due_at(next_fires, wake) {
        log::info!(
            "Firing scheduled recipe '{}' for project {}",
            recipe.id,
            recipe.project_key
        );
        if let Err(error) = fire_scheduled_recipe(orch, recipe).await {
            log::error!("Failed to fire scheduled recipe '{}': {}", recipe.id, error);
            retry_delay = MAX_SLEEP;
        }
    }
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
    match crate::orchestrator::wakes::measures::fire_due_measures(orch, wake.timestamp()).await {
        Ok(false) => {}
        Ok(true) => retry_delay = retry_delay.max(NO_PROGRESS_RETRY),
        Err(error) => {
            log::error!("Failed to fire wake measures: {error}");
            retry_delay = MAX_SLEEP;
        }
    }
    let now_ms = wake.timestamp_millis();
    if crate::orchestrator::wakes::metrics::next_metric_wake(orch, now_ms)
        .await
        .is_some_and(|due| due <= now_ms)
        && !crate::orchestrator::wakes::metrics::fire_due_metrics(orch, now_ms).await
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

async fn fire_scheduled_recipe(
    orch: &Orchestrator,
    recipe: &ScheduledRecipe,
) -> Result<(), String> {
    let roots = orch.library_roots_async(Some(&recipe.project_id)).await?;
    match config_recipes::get_recipe(&roots, &recipe.id) {
        Ok(Some(fr)) if fr.recipe.trigger == RecipeTrigger::Schedule => {}
        Ok(_) => return Ok(()),
        Err(e) => return Err(format!("failed to reload recipe '{}': {e}", recipe.id)),
    }

    let now = Utc::now().timestamp();
    let stamp = crate::clock::stamp(now).unwrap_or_else(|| now.to_string());
    let title = format!("{} — {}", recipe.name, stamp);
    let description = format!(
        "Scheduled run of recipe '{}' ({}).",
        recipe.name,
        describe_schedule(&recipe.schedule_config)
    );

    let outcome = crate::issues::mutations::create_issue_in_project(
        orch,
        &recipe.project_key,
        title,
        Some(description),
        None,
        None,
        None,
        None,
        cairn_core_base::issues::authorship::installation_machine_authorship(
            orch.anon_device_manager.device_id(),
            orch.services.clock.now(),
        )
        .map_err(|error| error.to_string())?,
    )
    .await?;

    crate::execution::recipe::start_recipe_execution_and_advance(
        orch,
        &outcome.issue_id,
        Some(&recipe.id),
        &recipe.project_id,
        None,
        None,
        None,
        None,
        TriggerType::Schedule,
        crate::execution::recipe::LaunchIntent::NewAttempt,
        &[],
    )
    .await?;

    orch.wake_for_issue(&outcome.issue_id).await;
    Ok(())
}

fn describe_schedule(config: &ScheduleConfig) -> String {
    match &config.every {
        ScheduleEvery::Period(period) => {
            let period_label = match period {
                SchedulePeriod::Hour => "every hour",
                SchedulePeriod::Day => "every day",
                SchedulePeriod::Weekday => "every weekday",
                SchedulePeriod::Week => "every week",
                SchedulePeriod::Month => "every month",
            };
            match &config.at {
                Some(at) => format!("{period_label} at {:02}:{:02}", at.hour, at.minute),
                None => period_label.to_string(),
            }
        }
        ScheduleEvery::Interval(interval) => {
            let mut parts = Vec::new();
            if interval.days > 0 {
                parts.push(format!("{}d", interval.days));
            }
            if interval.hours > 0 {
                parts.push(format!("{}h", interval.hours));
            }
            if interval.minutes > 0 {
                parts.push(format!("{}m", interval.minutes));
            }
            if parts.is_empty() {
                "on an interval".to_string()
            } else {
                format!("every {}", parts.join(" "))
            }
        }
    }
}

pub(crate) fn spawn_recipe_scheduler(orch: Orchestrator) {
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
    next_fires: &[(ScheduledRecipe, DateTime<Utc>)],
    wake_schedules: &[crate::orchestrator::wakes::WakeSchedule],
    provider_holds: &[crate::orchestrator::wakes::ProviderLimitHold],
    wake: DateTime<Utc>,
) -> std::time::Duration {
    fire_due(orch, next_fires, wake_schedules, provider_holds, wake).await
}

#[cfg(feature = "test-utils")]
pub async fn fire_scheduled_recipe_for_test(
    orch: &Orchestrator,
    recipe: &ScheduledRecipe,
) -> Result<(), String> {
    fire_scheduled_recipe(orch, recipe).await
}
