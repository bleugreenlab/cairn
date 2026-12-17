//! Live recipe scheduler.
//!
//! Owned by the always-on hosts (`cairn-runner` and `cairn-server`), never the
//! thin desktop app. Each scheduled fire creates a fresh issue and starts the
//! recipe as that issue's execution, stamped `triggered_by = schedule`, so every
//! scheduled run gets the normal visibility surface (issue list, execution
//! timeline, attention).
//!
//! The engine:
//! - Loads schedule-triggered recipes from YAML files (workspace + per-project).
//! - Computes each recipe's next fire time from its [`ScheduleConfig`], resolved
//!   against the OS timezone at fire time so wall-clock schedules track DST.
//! - Uses a bounded sleep (`min(soonest_fire - now, 60s)`): waking at the cap
//!   just recomputes, so recipe create/edit/delete is picked up within a minute
//!   with no cross-crate plumbing; waking at the fire instant fires.
//! - Dedupes restart-safely off the executions table itself
//!   (`MAX(started_at) WHERE recipe_id = ? AND triggered_by = 'schedule'`) —
//!   no separate marker table or migration.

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

/// Upper bound on a single loop sleep. Waking at the cap recomputes all next-fire
/// times, so recipe create/edit/delete lands within a minute without a poke
/// channel back into core.
const MAX_SLEEP: std::time::Duration = std::time::Duration::from_secs(60);
const NO_PROGRESS_RETRY: std::time::Duration = std::time::Duration::from_secs(5);

/// A schedule-triggered recipe resolved to everything the loop needs to fire it.
struct ScheduledRecipe {
    id: String,
    name: String,
    /// Owning project id — resolves the execution's owning database.
    project_id: String,
    /// Owning project key — resolves the issue-creation owning database.
    project_key: String,
    schedule_config: ScheduleConfig,
}

// ===========================================================================
// Next-fire math (ported verbatim from the pre-runner-split engine)
// ===========================================================================

/// Calculate the next fire time for a schedule configuration.
fn calculate_next_fire(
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

/// Calculate next fire time for a period-based schedule.
fn calculate_period_next_fire(
    period: &SchedulePeriod,
    at: &ScheduleAt,
    now_tz: &DateTime<Tz>,
    timezone: &Tz,
) -> Option<DateTime<Utc>> {
    match period {
        SchedulePeriod::Hour => {
            // Run at :MM past every hour
            let mut date = now_tz.date_naive();
            let mut hour = now_tz.hour();
            let mut next = resolve_local_datetime(timezone, date, hour, at.minute)?;

            // If we're past this minute in the current hour, move to next hour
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
            // Run at HH:MM every day
            let mut date = now_tz.date_naive();
            let mut next = resolve_local_datetime(timezone, date, at.hour, at.minute)?;

            // If we're past this time today, move to tomorrow in local calendar
            // space. Adding an absolute 24-hour duration would drift wall-clock
            // schedules across DST transitions.
            if next <= *now_tz {
                date = date.checked_add_days(Days::new(1))?;
                next = resolve_local_datetime(timezone, date, at.hour, at.minute)?;
            }

            Some(next.with_timezone(&Utc))
        }
        SchedulePeriod::Weekday => {
            // Run at HH:MM Monday through Friday.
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
            // Run at HH:MM on specific day of week
            let target_weekday = at.day.unwrap_or(1); // 0=Sun, 1=Mon, etc.

            // Find next occurrence of target weekday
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
            // Run at HH:MM on specific day of month
            let target_day = at.day.unwrap_or(1);
            let mut date = date_in_month(now_tz.year(), now_tz.month(), target_day)?;
            let mut next = resolve_local_datetime(timezone, date, at.hour, at.minute)?;

            // If we're past this time this month, move to next month in local
            // calendar space to preserve the requested wall-clock time across
            // DST transitions.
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
        // During fall-back, pick the first occurrence of the requested wall time
        // so a schedule fires once for that local clock label.
        LocalResult::Ambiguous(earliest, _) => Some(earliest),
        // During spring-forward, the requested wall time may not exist. Move
        // forward to the first valid local minute after the gap.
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

/// Calculate next fire time for an interval-based schedule.
fn calculate_interval_next_fire(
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
        // First execution - schedule for now + interval
        *now
    };

    let next = base_time + Duration::seconds(total_seconds);

    // If next is in the past, calculate from now
    if next <= *now {
        Some(*now + Duration::seconds(total_seconds))
    } else {
        Some(next)
    }
}

/// Get the OS timezone as a named IANA timezone.
fn get_timezone() -> Tz {
    iana_time_zone::get_timezone()
        .ok()
        .and_then(|timezone| timezone.parse().ok())
        .unwrap_or(chrono_tz::UTC)
}

// ===========================================================================
// Loading, dedupe, and the fire path
// ===========================================================================

/// Load all schedule-triggered recipes that have a project home.
///
/// Workspace-scoped scheduled recipes are skipped with a warning: a scheduled
/// fire creates an issue, and an issue needs a project. Per-project recipes are
/// discovered by walking each project's repo path (from the private `projects`
/// table — team projects whose repo path is only known to a replica are a known
/// limitation, see the module's issue).
async fn load_scheduled_recipes(orch: &Orchestrator) -> Vec<ScheduledRecipe> {
    let mut result = Vec::new();
    let config_dir = &orch.config_dir;

    // Workspace-scoped scheduled recipes have no project home — warn and skip.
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

    // Per-project scheduled recipes: one issue + execution per fire.
    for (project_id, project_key) in load_projects(&orch.db.local).await {
        // One project whose source cannot be resolved loses its schedules, not
        // every other project's.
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

/// Extract the schedule config from a recipe's schedule-trigger node.
fn schedule_config_of(nodes: &[RecipeNode]) -> Option<ScheduleConfig> {
    nodes.iter().find_map(|node| {
        node.trigger_config.as_ref().and_then(|tc| {
            (tc.trigger_type == RecipeTrigger::Schedule)
                .then(|| tc.schedule_config.clone())
                .flatten()
        })
    })
}

/// Read `(id, key)` for every project in the private database.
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

/// Timestamp of this recipe's most recent scheduled fire, from the executions
/// table in the project's owning database. This both seeds interval schedules
/// and makes firing restart-safe.
async fn last_scheduled_fire(orch: &Orchestrator, recipe: &ScheduledRecipe) -> Option<i64> {
    let db = orch.db.for_project(&recipe.project_key).await;
    // Scope to the owning project via the issue join: every scheduled execution
    // is issue-attached with `project_id` NULL, and all local projects share the
    // private DB, so an unscoped `recipe_id` match would let same-named recipes
    // in different projects (recipe ids are filenames — `nightly`, `daily`, …)
    // read each other's last fire and suppress or delay one another.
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

/// The recipes in a computed batch whose fire instant is at or before `wake`.
/// Firing the whole due set — not just the single soonest recipe — is what keeps
/// recipes tied at the same instant (e.g. two dailies both at 09:00) from
/// starving each other: firing only the first would leave the rest to recompute
/// from a now-later clock and slip to their next period, every cycle.
fn due_at(
    next_fires: &[(ScheduledRecipe, DateTime<Utc>)],
    wake: DateTime<Utc>,
) -> Vec<&ScheduledRecipe> {
    next_fires
        .iter()
        .filter(|(_, fire)| *fire <= wake)
        .map(|(recipe, _)| recipe)
        .collect()
}

/// The scheduler loop. Each iteration recomputes every recipe's next fire time,
/// then sleeps `min(soonest_fire - now, 60s)`. A capped wake just recomputes
/// (picking up recipe edits); a wake at the fire instant fires the due recipe.
///
/// Restart-safe and double-fire-safe via the executions-table dedupe in
/// [`last_scheduled_fire`]: a fired schedule writes an execution row whose
/// `started_at` moves the next computed fire into the future.
async fn run_scheduler_loop(orch: Orchestrator) {
    log::info!("Recipe scheduler started");

    loop {
        // Resolve the OS timezone each iteration so wall-clock schedules track
        // timezone changes and DST transitions.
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

        // Compute every recipe's next fire time up front and keep the WHOLE
        // batch, not just the soonest — recipes tied at the same instant must all
        // fire on the same wake (see `due_at`).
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
        // Metrics are admitted here and read by their own tasks, so a slow
        // query never holds this loop (`wakes::metrics`).
        let next_metric_due =
            crate::orchestrator::wakes::metrics::next_metric_wake(&orch, now.timestamp_millis())
                .await
                .map(|due| due.max(now.timestamp_millis()))
                .and_then(DateTime::<Utc>::from_timestamp_millis);
        // Success criteria are judged in this same loop, by their deadlines
        // (`issues::criteria`).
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
            // A metric defined or changed, an evaluation finished, or a
            // budget freed: recompute rather than wait out the sleep.
            _ = crate::orchestrator::wakes::metrics::scheduler_wake().notified() => false,
            _ = supply_changed.notified() => {
                // One account change is usually several writes (a sign-in
                // then its first usage reading), so they settle first and
                // are answered once.
                tokio::time::sleep(SUPPLY_CHANGE_DEBOUNCE).await;
                crate::orchestrator::wakes::release_holds_on_supply_change(
                    &orch,
                    Utc::now().timestamp(),
                )
                .await;
                true
            }
        };

        // A capped wake (soonest still in the future) yields an empty due set
        // and just recomputes on the next iteration. A supply wake still fires
        // whatever came due meanwhile: a recipe whose instant passed during
        // the debounce would otherwise compute its next occurrence from now
        // and lose this one. Its hold snapshot is stale, and the supply pass
        // has already asked every hold, so holds sit that firing out.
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
            // A due fire can succeed without consuming its occurrence (for
            // example, a thread with no run yet). Yield before reloading even
            // when it did not fail, or the next due time can remain "now".
            tokio::time::sleep(retry_delay).await;
        }
    }
}

/// How long a burst of credential-store writes settles before held work asks
/// whether it changed anything.
const SUPPLY_CHANGE_DEBOUNCE: std::time::Duration = std::time::Duration::from_secs(2);

/// Holds are asked oldest first, across every database, so when a free fleet
/// slot can take only some of them the longest-held work goes first.
fn sort_oldest_first(holds: &mut [crate::orchestrator::wakes::ProviderLimitHold]) {
    holds.sort_by(|left, right| {
        (left.created_at, left.id.as_str()).cmp(&(right.created_at, right.id.as_str()))
    });
}

/// Fire every recipe, wake schedule, wake measure and provider hold due at
/// `wake`. Returns
/// the minimum delay before trying again after an error or a no-op.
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

/// Create a fresh issue for one scheduled fire and start the recipe as that
/// issue's execution, stamped `triggered_by = schedule`.
async fn fire_scheduled_recipe(
    orch: &Orchestrator,
    recipe: &ScheduledRecipe,
) -> Result<(), String> {
    // Re-verify the recipe still schedules — it may have been edited during the
    // bounded sleep. A recipe whose trigger changed (or which vanished) is
    // silently dropped this cycle; the next load reflects the edit.
    let roots = orch.library_roots_async(Some(&recipe.project_id)).await?;
    match config_recipes::get_recipe(&roots, &recipe.id) {
        Ok(Some(fr)) if fr.recipe.trigger == RecipeTrigger::Schedule => {}
        Ok(_) => return Ok(()),
        Err(e) => return Err(format!("failed to reload recipe '{}': {e}", recipe.id)),
    }

    // Human-readable fire time on the host clock, named so the issue title reads
    // the same way every other Cairn timestamp does.
    let now = Utc::now().timestamp();
    let stamp = crate::clock::stamp(now).unwrap_or_else(|| now.to_string());
    let title = format!("{} — {}", recipe.name, stamp);
    let description = format!(
        "Scheduled run of recipe '{}' ({}).",
        recipe.name,
        describe_schedule(&recipe.schedule_config)
    );

    // Canonical issue-creation path (durable issue + embed/sync/db-change side
    // effects). `execution: None` — the execution is started below through the
    // trigger-typed path so it is stamped `schedule`, not `manual`.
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

    // A scheduled run takes the recipe exactly as authored: nothing is present
    // at the trigger to have asked for a delta.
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
        // The scheduler just created this issue, so there is no prior attempt to
        // supersede; `NewAttempt` is a no-op on a fresh issue's lineage.
        crate::execution::recipe::LaunchIntent::NewAttempt,
        &[],
    )
    .await?;

    // Wake any in-flight `watch` on the issue, mirroring the executions-collection
    // start path.
    orch.wake_for_issue(&outcome.issue_id).await;
    Ok(())
}

/// Render a short human description of a schedule for the issue body.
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

/// Spawn the scheduler as a detached background loop. Called by the always-on
/// hosts (runner and non-inert server), never the thin desktop app.
///
/// The gate sweep loop and its watchdog start here rather than with the
/// orchestrator: a host that does not run the scheduler cannot run
/// executions, so it cannot release one either. The two loops are
/// independent: neither waits on the other.
pub(crate) fn spawn_recipe_scheduler(orch: Orchestrator) {
    crate::execution::gates::sweep::install_sweep_notifier(orch.clone());
    crate::execution::gates::pulse::spawn_sweep_watchdog(
        orch.sweep_pulse.clone(),
        orch.services.clock.clone(),
    );
    cairn_common::task::spawn(run_scheduler_loop(orch));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{ScheduleAt, ScheduleInterval, SchedulePeriod};

    #[test]
    fn test_calculate_interval_next_fire() {
        let now = Utc::now();
        let interval = ScheduleInterval {
            days: 0,
            hours: 0,
            minutes: 30,
        };

        let next = calculate_interval_next_fire(&interval, &now, None);
        assert!(next.is_some());
        let next = next.unwrap();
        assert!(next > now);
        assert!(next - now < Duration::minutes(31));
    }

    #[test]
    fn test_calculate_period_next_fire_hour() {
        let timezone = chrono_tz::UTC;
        let now = Utc::now().with_timezone(&timezone);
        let at = ScheduleAt {
            day: None,
            hour: 0,
            minute: 30,
        };

        let next = calculate_period_next_fire(&SchedulePeriod::Hour, &at, &now, &timezone);
        assert!(next.is_some());
        let next = next.unwrap();
        assert!(next > Utc::now());
    }

    #[test]
    fn daily_period_preserves_wall_clock_time_across_spring_dst() {
        let timezone = chrono_tz::America::Los_Angeles;
        let now = timezone
            .with_ymd_and_hms(2026, 3, 7, 10, 0, 0)
            .single()
            .unwrap();
        let at = ScheduleAt {
            day: None,
            hour: 9,
            minute: 0,
        };

        let next = calculate_period_next_fire(&SchedulePeriod::Day, &at, &now, &timezone)
            .unwrap()
            .with_timezone(&timezone);

        assert_eq!(next.year(), 2026);
        assert_eq!(next.month(), 3);
        assert_eq!(next.day(), 8);
        assert_eq!(next.hour(), 9);
        assert_eq!(next.minute(), 0);
    }

    #[test]
    fn weekly_period_preserves_wall_clock_time_across_fall_dst() {
        let timezone = chrono_tz::America::New_York;
        let now = timezone
            .with_ymd_and_hms(2026, 10, 31, 10, 0, 0)
            .single()
            .unwrap();
        let at = ScheduleAt {
            day: Some(0),
            hour: 9,
            minute: 0,
        };

        let next = calculate_period_next_fire(&SchedulePeriod::Week, &at, &now, &timezone)
            .unwrap()
            .with_timezone(&timezone);

        assert_eq!(next.year(), 2026);
        assert_eq!(next.month(), 11);
        assert_eq!(next.day(), 1);
        assert_eq!(next.hour(), 9);
        assert_eq!(next.minute(), 0);
    }

    #[test]
    fn weekly_period_uses_today_when_target_time_is_future() {
        let timezone = chrono_tz::America::Los_Angeles;
        let now = timezone
            .with_ymd_and_hms(2026, 6, 7, 8, 0, 0)
            .single()
            .unwrap();
        let at = ScheduleAt {
            day: Some(0),
            hour: 9,
            minute: 0,
        };

        let next = calculate_period_next_fire(&SchedulePeriod::Week, &at, &now, &timezone)
            .unwrap()
            .with_timezone(&timezone);

        assert_eq!(next.year(), 2026);
        assert_eq!(next.month(), 6);
        assert_eq!(next.day(), 7);
        assert_eq!(next.hour(), 9);
        assert_eq!(next.minute(), 0);
    }

    #[test]
    fn weekday_period_skips_weekend() {
        let timezone = chrono_tz::America::Los_Angeles;
        let now = timezone
            .with_ymd_and_hms(2026, 7, 3, 10, 0, 0)
            .single()
            .unwrap();
        let at = ScheduleAt {
            day: None,
            hour: 9,
            minute: 30,
        };

        let next = calculate_period_next_fire(&SchedulePeriod::Weekday, &at, &now, &timezone)
            .unwrap()
            .with_timezone(&timezone);

        assert_eq!(next.year(), 2026);
        assert_eq!(next.month(), 7);
        assert_eq!(next.day(), 6);
        assert_eq!(next.hour(), 9);
        assert_eq!(next.minute(), 30);
    }

    // ---- Fire path -------------------------------------------------------

    const SCHEDULE_RECIPE_YAML: &str = r#"cairnVersion: 1
name: Nightly
trigger: schedule
nodes:
- id: trigger-1
  type: trigger
  name: Trigger
  position: 0@0
  config:
    triggerType: schedule
    scope: issue
- id: builder-1
  type: agent
  name: Builder
  position: 0@100
  config:
    agent: build
edges:
- from: trigger-1@control-out
  to: builder-1@control-in
  type: control
- from: trigger-1@context-out
  to: builder-1@context-in
  type: context
"#;

    const BUILD_AGENT_MD: &str =
        "---\nname: Build\ndescription: builds\ntools: mcp__cairn__read\nmodels: [md]\n---\nDo work.\n";

    fn orchestrator_with_config(db: LocalDb, config_dir: std::path::PathBuf) -> Orchestrator {
        use crate::orchestrator::OrchestratorBuilder;
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::SearchIndex;
        use std::sync::Arc;

        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        let db_state = Arc::new(DbState::new(Arc::new(db), search));
        let services = Arc::new(TestServicesBuilder::new().build());
        OrchestratorBuilder::new(
            db_state,
            services,
            config_dir,
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    /// The scheduler's supply wake hangs off the credential store's change
    /// listener. If adding an account did not notify it, a node held for a
    /// provider limit would wait for its reset although an account that can
    /// serve it now exists.
    #[tokio::test]
    async fn adding_an_account_notifies_supply_changed() {
        use crate::credentials::{ApiProvider, ProviderAuth};

        let db = cairn_core_base::storage::migrated_test_db("scheduler-supply-changed.db").await;
        let config_dir = tempfile::tempdir().unwrap().keep().join("config");
        std::fs::create_dir_all(&config_dir).unwrap();
        let orch = orchestrator_with_config(db, config_dir);
        let supply_changed = orch.supply_changed();

        orch.add_account(
            ApiProvider::Anthropic,
            "Added".to_string(),
            ProviderAuth::ApiKey {
                value: "sk-ant-test".to_string(),
            },
            None,
        )
        .unwrap();

        tokio::time::timeout(std::time::Duration::from_secs(1), supply_changed.notified())
            .await
            .expect("adding an account wakes the supply release pass");
    }

    fn daily_config() -> ScheduleConfig {
        ScheduleConfig {
            every: ScheduleEvery::Period(SchedulePeriod::Day),
            at: Some(ScheduleAt {
                day: None,
                hour: 9,
                minute: 0,
            }),
            allow_catchup: false,
            catchup_window_hours: 0,
        }
    }

    fn scheduled_recipe(id: &str, key: &str, project_id: &str) -> ScheduledRecipe {
        ScheduledRecipe {
            id: id.to_string(),
            name: id.to_string(),
            project_id: project_id.to_string(),
            project_key: key.to_string(),
            schedule_config: daily_config(),
        }
    }

    /// Two recipes tied at the same fire instant are BOTH due at a wake at or
    /// after that instant — the fix for the single-`soonest` starvation bug.
    /// Neither is due before the instant.
    #[test]
    fn due_at_fires_every_tied_recipe() {
        let fire = Utc::now();
        let batch = vec![
            (scheduled_recipe("a", "proj", "p"), fire),
            (scheduled_recipe("b", "proj", "p"), fire),
        ];

        let due = due_at(&batch, fire + Duration::seconds(1));
        assert_eq!(due.len(), 2, "both tied recipes fire on the same wake");

        assert!(
            due_at(&batch, fire - Duration::seconds(1)).is_empty(),
            "nothing fires before its instant"
        );
    }

    #[tokio::test]
    async fn a_due_schedule_without_a_run_cannot_spin() {
        let db = cairn_core_base::storage::migrated_test_db("scheduler-no-run.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','PROJ','/tmp',1,1);
             INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at)
               VALUES('thread','p','general','active','none',1,1);",
        )
        .await
        .unwrap();
        let orch = orchestrator_with_config(db, tempfile::tempdir().unwrap().keep());
        let schedule = crate::orchestrator::wakes::create_wake_schedule(
            &orch.db.local,
            "thread",
            300_000,
            "check later",
            "agent",
        )
        .await
        .unwrap();
        let now = DateTime::from_timestamp(schedule.anchor_at, 0).unwrap();
        for _ in 0..2 {
            let schedules = crate::orchestrator::wakes::load_active_wake_schedules(&orch.db.local)
                .await
                .unwrap();
            assert!(schedules[0].due_at(now.timestamp()).is_some());
            let retry_delay = fire_due(&orch, &[], &schedules, &[], now).await;
            assert_eq!(retry_delay, NO_PROGRESS_RETRY);
            assert!(
                !crate::orchestrator::wakes::fire_wake_schedule(
                    &orch,
                    &schedules[0],
                    now.timestamp(),
                )
                .await
                .unwrap(),
                "the due occurrence is still waiting for its first run"
            );
        }
        assert_eq!(
            orch.db
                .local
                .query_opt_i64("SELECT COUNT(*) FROM runs", ())
                .await
                .unwrap(),
            Some(0)
        );
    }

    /// Same-id scheduled recipes in different local projects (both routing to the
    /// private DB) must read their OWN last fire, not each other's — the fix for
    /// the cross-project interval-dedupe collision.
    #[tokio::test]
    async fn last_scheduled_fire_is_scoped_per_project() {
        let db = cairn_core_base::storage::migrated_test_db("scheduler-dedupe.db").await;
        db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES('pa', 'w', 'A', 'PROJA', '/tmp/a', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES('pb', 'w', 'B', 'PROJB', '/tmp/b', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
             VALUES('ia', 'pa', 1, 'A', 'active', 'active', 'none', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
             VALUES('ib', 'pb', 1, 'B', 'active', 'active', 'none', 1, 1);
            INSERT INTO executions(id, recipe_id, issue_id, status, started_at, triggered_by)
             VALUES('ea', 'nightly', 'ia', 'running', 1000, 'schedule');
            INSERT INTO executions(id, recipe_id, issue_id, status, started_at, triggered_by)
             VALUES('eb', 'nightly', 'ib', 'running', 2000, 'schedule');
            ",
        )
        .await
        .unwrap();

        let orch = orchestrator_with_config(db, tempfile::tempdir().unwrap().keep());

        let ra = scheduled_recipe("nightly", "PROJA", "pa");
        let rb = scheduled_recipe("nightly", "PROJB", "pb");
        assert_eq!(last_scheduled_fire(&orch, &ra).await, Some(1000));
        assert_eq!(last_scheduled_fire(&orch, &rb).await, Some(2000));
    }

    /// A single fire creates a fresh issue, starts its execution stamped
    /// `triggered_by = 'schedule'` with the issue attached, creates jobs, and —
    /// via the executions-table dedupe — pushes the next computed fire into the
    /// future so the same schedule never double-fires.
    #[tokio::test]
    async fn fire_creates_issue_and_schedule_execution() {
        let db = cairn_core_base::storage::migrated_test_db("scheduler-fire.db").await;

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let config_dir = root.join("config");
        std::fs::create_dir_all(config_dir.join("agents")).unwrap();
        std::fs::create_dir_all(config_dir.join("recipes")).unwrap();
        std::fs::write(config_dir.join("agents/build.md"), BUILD_AGENT_MD).unwrap();
        std::fs::write(
            config_dir.join("recipes/nightly.yaml"),
            SCHEDULE_RECIPE_YAML,
        )
        .unwrap();
        let project_dir = root.join("project");
        std::fs::create_dir_all(&project_dir).unwrap();

        db.execute_script(format!(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES('p', 'w', 'Project', 'proj', '{}', 1, 1);
            ",
            project_dir.display()
        ))
        .await
        .unwrap();

        let orch = orchestrator_with_config(db, config_dir);
        let recipe = ScheduledRecipe {
            id: "nightly".to_string(),
            name: "Nightly".to_string(),
            project_id: "p".to_string(),
            project_key: "proj".to_string(),
            schedule_config: daily_config(),
        };

        fire_scheduled_recipe(&orch, &recipe).await.unwrap();

        // A new issue exists.
        let issue_count = orch
            .db
            .local
            .query_opt_i64("SELECT COUNT(*) FROM issues", ())
            .await
            .unwrap();
        assert_eq!(issue_count, Some(1));

        // An execution exists with the issue attached and the schedule stamp.
        let (exec_issue, triggered_by) = orch
            .db
            .local
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query("SELECT issue_id, triggered_by FROM executions", ())
                        .await?;
                    let row = rows.next().await?.expect("one execution row");
                    Ok((row.opt_text(0)?, row.text(1)?))
                })
            })
            .await
            .unwrap();
        assert!(
            exec_issue.is_some(),
            "scheduled execution carries an issue_id"
        );
        assert_eq!(triggered_by, "schedule");

        // Jobs were created from the recipe's agent node.
        let job_count = orch
            .db
            .local
            .query_opt_i64("SELECT COUNT(*) FROM jobs", ())
            .await
            .unwrap();
        assert!(job_count.unwrap_or(0) >= 1, "the agent node produced a job");

        // No double fire: the executions-table dedupe now returns a last-fired
        // time, and the next computed fire is strictly in the future.
        let last = last_scheduled_fire(&orch, &recipe).await;
        assert!(last.is_some(), "the fire is recorded for dedupe");
        let next = calculate_next_fire(&recipe.schedule_config, &get_timezone(), last)
            .expect("a next fire time");
        assert!(
            next > Utc::now(),
            "the schedule does not immediately re-fire"
        );
    }
}
