use cairn_common::executor_protocol::ExecutorListenerAdvertisement;

use super::text::{age, bytes};

pub(crate) fn render_blocked_questions(
    blocked: &[cairn_fleet::purpose::BlockedQuestion],
    journal_error: Option<&str>,
) -> String {
    if blocked.is_empty() && journal_error.is_none() {
        return String::new();
    }
    let mut out = format!("## Blocked questions ({})\n\n", blocked.len());
    if !blocked.is_empty() {
        out.push_str(
            "Each question below will not dispatch its next answer while an earlier one may still be running. Each settles on the evidence named, never on a timer or a restart. Only an operator can authorize the overlap instead, from the fleet view in the app.\n\n",
        );
    }
    for question in blocked {
        out.push_str(&format!("### {}\n", question.question));
        out.push_str(&format!(
            "- Item: request {} attempt {}, retired {} ago {}\n",
            question.request_id, question.attempt_id, question.retired_ago, question.phase
        ));
        out.push_str(&format!("- Machine: {}\n", question.placement));
        out.push_str(&format!("- Cause: {}\n", question.cause));
        out.push_str(&format!("- Confirmation: {}\n", question.confirmation));
        out.push_str(&format!("- Settles when: {}\n\n", question.settles_when));
    }
    if let Some(error) = journal_error {
        out.push_str(&format!(
            "Debts are not durable right now ({error}): a runner restart would forget them.\n\n"
        ));
    }
    out
}

pub(crate) fn render_session_admission(
    sessions: &[cairn_db::storage::LaneBudget],
    calls: &[cairn_core::internal::execution::jobs::CallLaneBudget],
    now_unix_secs: i64,
) -> String {
    let mut out = String::from(
        "\n## Session admission\n\nPrivate agent sessions on this runner are admitted against measured host memory, keeping free the same reserve the warm-process collector keeps. An operator ceiling, when set, also bounds each lane. Ephemeral calls draw on the same memory but yield to sessions: a call is admitted only while it leaves room above the reserve for the session launches queued here.\n\n",
    );
    if sessions.is_empty() && calls.is_empty() {
        out.push_str("No session or call lane holds queued or running work.\n");
        return out;
    }
    for lane in sessions {
        out.push_str(&format!(
            "- {}\n",
            cairn_core::internal::execution::jobs::describe_lane(lane, now_unix_secs)
        ));
        if let Some(shortfall) = &lane.shortfall {
            out.push_str(&format!(
                "  - Queue head waiting because {}.\n",
                cairn_core::internal::execution::jobs::describe_shortfall(shortfall)
            ));
        }
    }
    for call in calls {
        out.push_str(&format!(
            "- {}\n",
            cairn_core::internal::execution::jobs::describe_call_lane(&call.budget, now_unix_secs)
        ));
        if let Some(shortfall) = &call.budget.shortfall {
            out.push_str(&format!(
                "  - Last decision: held its queue head because {}.\n",
                cairn_core::internal::execution::jobs::describe_shortfall(shortfall)
            ));
        } else if call.admitted {
            out.push_str("  - Last decision: admitted its queue head.\n");
        }
    }
    out
}

pub(crate) fn pipe_floor_line(
    assessment: &cairn_common::pipe_health::PipeHealthAssessment,
) -> String {
    use cairn_common::pipe_health::{
        HoldPhase, PipeAdmission, DEGRADED_BELOW_BYTES, RECOVERED_AT_BYTES, RECOVERY_SAMPLES,
    };
    let headline = match (assessment.admission, assessment.hold_phase()) {
        (PipeAdmission::Healthy, _) if assessment.degraded_latch => "admitting",
        (PipeAdmission::Healthy, _) => "admitting (measured)",
        (PipeAdmission::Unmeasured, _) => "admitting with a gap (not currently measured)",
        (PipeAdmission::StaleHold, _) => "refusing new processes (bounded stale hold)",
        (_, Some(HoldPhase::Recovering)) => {
            "refusing new processes (recovering; pipe healthy again)"
        }
        _ => "refusing new processes (degraded)",
    };
    let mut line = format!(
        "- New-work admission (fresh pipes): {headline}. {}",
        assessment.describe()
    );
    if !matches!(assessment.admission, PipeAdmission::Healthy) || assessment.degraded_latch {
        line.push_str(&format!(
            ". Degrades below {DEGRADED_BELOW_BYTES} B; recovers after {RECOVERY_SAMPLES} spaced readings of at least {RECOVERED_AT_BYTES} B"
        ));
    }
    if let Some(failure) = &assessment.last_failure {
        line.push_str(&format!(". Latest attempt failed: {failure}"));
    }
    line.push('\n');
    line
}

pub(super) fn executor_pipe_floor(
    host: &cairn_common::executor_protocol::HostHealth,
    captured_at_unix_ms: u64,
) -> cairn_common::pipe_health::PipeHealthAssessment {
    match host.pipe_health.as_ref() {
        Some(evidence) => evidence.assess(captured_at_unix_ms),
        None => cairn_common::pipe_health::PipeHealthAssessment::not_reported(
            "this executor posted no fresh-pipe evidence (it may predate the probe)",
        ),
    }
}

pub(crate) fn render_runner_pipe_floor(
    assessment: &cairn_common::pipe_health::PipeHealthAssessment,
) -> String {
    format!(
        "\n## Runner host process floor\n\nNew agent processes on this runner's host (sessions, process-backed calls, new Codex app-servers) are admitted against its fresh-pipe capacity, independently of memory.\n\n{}",
        pipe_floor_line(assessment)
    )
}

pub(crate) fn render_listener_identity(listener: Option<&ExecutorListenerAdvertisement>) -> String {
    match listener {
        Some(listener) => format!(
            "\n## Executor listener\n\n- Endpoints: {}\n- Certificate SHA-256: {}\n",
            listener.endpoints.join(", "),
            listener.cert_sha256.join(", ")
        ),
        None => "\n## Executor listener\n\nNot configured; this runner accepts no resident remote executors.\n".to_string(),
    }
}

pub(crate) fn render_runner_scratch(
    report: &cairn_core::scratch::residences::Report,
    captured_at_unix_ms: u64,
) -> String {
    use cairn_core::scratch::residences::{
        Footprint, Owner, UNOWNED_QUIET_OUTSIDE_PRESSURE, UNOWNED_SIZE_FLOOR,
    };
    let stamp = |unix_ms: u64| {
        cairn_core::internal::clock::stamp_millis_with_seconds(unix_ms as i64)
            .unwrap_or_else(|| "an unknown time".to_string())
    };
    let footprint_text = |footprint: &Footprint| {
        format!(
            "{}, frees at least {}",
            bytes(footprint.logical_bytes),
            bytes(footprint.exclusive_bytes)
        )
    };
    let mut out = String::from(
        "## Runner scratch\n- `scratch/` in the runner's Cairn home: each job's residence (its agent's working directory, removed when its node ends) and anything else agents made beside one. A node's `$TMPDIR` is its node scratch replica, counted under Storage\n",
    );
    match &report.census {
        None => out.push_str("- Not measured yet: the first maintenance pass has not finished\n"),
        Some(census) => {
            let mut live = (0_usize, 0_u64, 0_u64);
            let mut ended = 0_usize;
            let mut unowned = (0_usize, 0_u64, 0_u64);
            for entry in &census.entries {
                let footprint = entry.footprint.unwrap_or_default();
                let tally = match entry.owner {
                    Owner::Live { .. } => &mut live,
                    Owner::Unowned => &mut unowned,
                    Owner::Ended { .. } => {
                        ended += 1;
                        continue;
                    }
                };
                tally.0 += 1;
                tally.1 = tally.1.saturating_add(footprint.logical_bytes);
                tally.2 = tally.2.saturating_add(footprint.exclusive_bytes);
            }
            out.push_str(&format!(
                "- Measured {}: {} live ({}, frees at least {}) · {} unowned ({}, frees at least {}) · {} ended awaiting removal\n",
                age(captured_at_unix_ms.saturating_sub(census.measured_at_unix_ms)),
                live.0,
                bytes(live.1),
                bytes(live.2),
                unowned.0,
                bytes(unowned.1),
                bytes(unowned.2),
                ended,
            ));
            let largest = |wanted: fn(&Owner) -> bool| {
                let mut entries = census
                    .entries
                    .iter()
                    .filter(|entry| wanted(&entry.owner) && entry.footprint.is_some())
                    .collect::<Vec<_>>();
                entries.sort_by(|a, b| {
                    let (a, b) = (a.footprint.unwrap(), b.footprint.unwrap());
                    b.exclusive_bytes
                        .cmp(&a.exclusive_bytes)
                        .then(b.logical_bytes.cmp(&a.logical_bytes))
                });
                entries.truncate(5);
                entries
            };
            let unowned_largest = largest(|owner| matches!(owner, Owner::Unowned));
            if !unowned_largest.is_empty() {
                out.push_str(&format!(
                    "- Unowned, reclaimed once nothing has been written for seven days, and sooner under disk pressure (largest first, after 24h; 1h at the critical line); one freeing under {} is never taken:\n",
                    bytes(UNOWNED_SIZE_FLOOR)
                ));
                for entry in unowned_largest {
                    let footprint = entry.footprint.unwrap_or_default();
                    let due = footprint
                        .newest_write_unix_ms
                        .saturating_add(UNOWNED_QUIET_OUTSIDE_PRESSURE.as_millis() as u64);
                    let due = if footprint.exclusive_bytes < UNOWNED_SIZE_FLOOR {
                        "never taken: frees under the size floor".to_string()
                    } else if due <= captured_at_unix_ms {
                        "due at the next measuring pass".to_string()
                    } else {
                        format!("due {}", stamp(due))
                    };
                    out.push_str(&format!(
                        "  - `{}`: {}, last written {} ({}), {due}\n",
                        entry.name,
                        footprint_text(&footprint),
                        age(captured_at_unix_ms.saturating_sub(footprint.newest_write_unix_ms)),
                        stamp(footprint.newest_write_unix_ms),
                    ));
                }
            }
            let live_largest = largest(|owner| matches!(owner, Owner::Live { .. }));
            if !live_largest.is_empty() {
                out.push_str("- Largest live, never taken:\n");
                for entry in live_largest {
                    out.push_str(&format!(
                        "  - `{}`: {}\n",
                        entry.name,
                        footprint_text(&entry.footprint.unwrap_or_default())
                    ));
                }
            }
        }
    }
    if !report.removals.is_empty() {
        out.push_str("- Removed as their node ended, newest last:\n");
        for removal in report.removals.iter().rev().take(5).rev() {
            out.push_str(&format!(
                "  - `{}` {}: {}, {}\n",
                removal.name,
                age(captured_at_unix_ms.saturating_sub(removal.at_unix_ms)),
                footprint_text(&removal.footprint),
                removal.why
            ));
        }
    }
    if !report.quiet_removals.is_empty() {
        let tally = &report.quiet_reclaimed;
        out.push_str(&format!(
            "- Reclaimed after seven quiet days, newest last ({} since the runner started: {}, frees at least {}):\n",
            tally.count,
            bytes(tally.logical_bytes),
            bytes(tally.exclusive_bytes),
        ));
        for removal in report.quiet_removals.iter().rev().take(5).rev() {
            out.push_str(&format!(
                "  - `{}` removed {}: {}, last written {}\n",
                removal.name,
                stamp(removal.at_unix_ms),
                footprint_text(&removal.footprint),
                stamp(removal.footprint.newest_write_unix_ms),
            ));
        }
    }
    if let Some(pass) = &report.pressure {
        out.push_str(&format!(
            "- Last pressure pass {}: band {:?}, asked {}, credited {} from {} unowned entr{}; free {} → {}; kept {} live ({}), {} unowned written inside the quiet floor ({}) and {} unowned freeing under {} each ({})\n",
            age(captured_at_unix_ms.saturating_sub(pass.at_unix_ms)),
            pass.band,
            bytes(pass.asked_bytes),
            bytes(pass.credited_bytes),
            pass.removed.len(),
            if pass.removed.len() == 1 { "y" } else { "ies" },
            bytes(pass.free_bytes_before),
            bytes(pass.free_bytes_after),
            pass.kept_live.count,
            bytes(pass.kept_live.logical_bytes),
            pass.kept_quiet.count,
            bytes(pass.kept_quiet.logical_bytes),
            pass.kept_small.count,
            bytes(UNOWNED_SIZE_FLOOR),
            bytes(pass.kept_small.logical_bytes),
        ));
        for removal in &pass.removed {
            out.push_str(&format!(
                "  - Took `{}`: {}\n",
                removal.name,
                footprint_text(&removal.footprint)
            ));
        }
    }
    out
}

pub(crate) fn render_compile_cache_fitness(sentences: &[String]) -> String {
    if sentences.is_empty() {
        return String::new();
    }
    let mut out = String::from("\n## Compile cache\n\n");
    for sentence in sentences {
        out.push_str("- ");
        out.push_str(sentence);
        out.push('\n');
    }
    out
}

pub(crate) fn render_placement_work(
    totals: cairn_fleet::counters::PlacementCounts,
    last_minute: Option<cairn_fleet::counters::CountedWindow>,
    captured_at_unix_ms: u64,
) -> String {
    let mut out = String::from("\n## Placement work\n\n");
    match last_minute {
        Some(window) => out.push_str(&format!(
            "- Last minute (closed {} ago): {}\n",
            age(captured_at_unix_ms.saturating_sub(window.ended_at_unix_ms)),
            window.sentence()
        )),
        None => {
            out.push_str("- Last minute: not yet closed; the first closes a minute after start\n")
        }
    }
    out.push_str(&format!(
        "- Since start: {} placement passes, {} fit evaluations, {} offers, {} refusals, {} reservations, {} needs worked out, {} room announcements\n",
        totals.placement_passes,
        totals.fit_evaluations,
        totals.offers,
        totals.refusals,
        totals.reservations,
        totals.needs_worked_out,
        totals.announcements
    ));
    out
}

pub(crate) fn render_runner_events(
    window: &Result<cairn_fleet::runner_events::RunnerEventsWindow, String>,
    journal: &cairn_fleet::runner_events::JournalState,
    executor_name: impl Fn(&str) -> String,
    captured_at_unix_ms: u64,
    degraded_reason: Option<&str>,
) -> String {
    use cairn_fleet::runner_events::{RECENT_EVENTS_SHOWN, RETENTION_MS, RETENTION_ROWS};
    const CAUSE_SHOWN_CHARS: usize = 240;
    let stamp = |at: u64| {
        cairn_core::internal::clock::stamp_millis_with_seconds(at as i64)
            .unwrap_or_else(|| "an unknown time".to_string())
    };
    let mut out = String::from("\n## Runner events (last hour)\n\n");
    if let Some(reason) = degraded_reason {
        out.push_str(&format!("Runner degraded: {reason}\n\n"));
    }
    let window = match window {
        Ok(window) => window,
        Err(error) => {
            out.push_str(&format!(
                "Unavailable: could not read the runner event journal ({error}).\n"
            ));
            return out;
        }
    };
    let total: u64 = window.counts.iter().map(|(_, count)| count).sum();
    if total == 0 {
        out.push_str("No runner events in the last hour.\n");
    } else {
        let counts: Vec<String> = window
            .counts
            .iter()
            .map(|(kind, count)| format!("{count} {kind}"))
            .collect();
        out.push_str(&format!("{}.\n", counts.join(", ")));
        for refusal in &window.protocol_refusals {
            out.push_str(&format!(
                "{} {} refused on protocol: expected {}, received {}.\n",
                refusal.machines,
                if refusal.machines == 1 {
                    "machine"
                } else {
                    "machines"
                },
                refusal.expected,
                refusal.received,
            ));
        }
        out.push('\n');
        for event in &window.recent {
            let mut line = format!("- {} {}", stamp(event.occurred_at_ms), event.kind);
            if let Some(executor_id) = &event.executor_id {
                line.push(' ');
                line.push_str(&executor_name(executor_id));
            }
            if let Some(generation) = event.generation {
                line.push_str(&format!(" gen {generation}"));
            }
            if let Some(cause) = &event.cause {
                let shown: String = cause.chars().take(CAUSE_SHOWN_CHARS).collect();
                let ellipsis = if shown.len() < cause.len() { "…" } else { "" };
                line.push_str(&format!(": {shown}{ellipsis}"));
            }
            if let Some(lanes) = window.lanes_lost.get(&event.id).filter(|lanes| **lanes > 0) {
                line.push_str(&format!(
                    "; {lanes} check {} ended on this generation",
                    if *lanes == 1 { "lane" } else { "lanes" }
                ));
            }
            out.push_str(&line);
            out.push('\n');
        }
        if total > window.recent.len() as u64 {
            out.push_str(&format!(
                "\nShowing the newest {} of {total}.\n",
                window.recent.len().min(RECENT_EVENTS_SHOWN)
            ));
        }
    }
    let oldest = window
        .oldest_retained_ms
        .map(|at| format!("oldest row {}", stamp(at)))
        .unwrap_or_else(|| "the table is empty".to_string());
    let gap = match &window.last_gap {
        Some(gap) => format!(
            "last gap {}, {} rows, {}",
            gap.detail["reason"].as_str().unwrap_or("unknown"),
            gap.detail["count"].as_u64().unwrap_or(0),
            stamp(gap.occurred_at_ms)
        ),
        None => "no gap recorded".to_string(),
    };
    out.push_str(&format!(
        "\nRetained {} days or {} rows; {oldest}; {gap}.\n",
        RETENTION_MS / (24 * 60 * 60 * 1_000),
        cairn_common::executor_protocol::describe_count(RETENTION_ROWS),
    ));
    if !journal.attached {
        out.push_str("The journal is not attached: events are held in memory only.\n");
    }
    if journal.dropped > 0 {
        out.push_str(&format!(
            "{} events dropped and not yet recorded as a gap.\n",
            journal.dropped
        ));
    }
    if let Some(error) = &journal.last_error {
        out.push_str(&format!("Journal writer: {error}.\n"));
    }
    out.push_str(&format!(
        "Full history: `cairn://db?sql=SELECT occurred_at_ms, kind, executor_id, generation, cause, detail_json FROM runner_events WHERE occurred_at_ms >= {} ORDER BY occurred_at_ms DESC`\n",
        window.since_ms.min(captured_at_unix_ms)
    ));
    out
}
