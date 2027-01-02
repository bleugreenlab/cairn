use cairn_common::executor_protocol::{
    BindingEvent, DeclineReason, DiskDecline, DiskReliefOutlook, ExecutorInspection,
    PlacementDecision, PlacementOutcome, PlacementPrediction, PlacementReason, PlacementSyncCost,
    ReservationRationale, MIN_CONFIDENT_RESERVATION_SAMPLES,
};
use cairn_fleet::rollout_runtime::duration_ms;

use super::cells::render_cache_distance;
use super::placement_journal::JournaledPlacement;
use super::text::{age, bytes, reading};

pub(crate) fn render_placements(executor: &ExecutorInspection) -> String {
    let mut out = format!("# Executor {} placement decisions\n\n", executor.name);
    if executor.recent_placements.is_empty() {
        out.push_str(
            "- No placement decision in the runner's recent window named this machine.\n\n",
        );
        return out;
    }
    let routine = executor
        .recent_placements
        .iter()
        .filter(|decision| is_routine_placement(decision))
        .count();
    if routine > 0 {
        out.push_str(&format!(
            "- {routine} routine {} (pinned, home, or sole candidate)\n",
            if routine == 1 {
                "placement"
            } else {
                "placements"
            }
        ));
        let requests = executor
            .recent_placements
            .iter()
            .filter(|decision| is_routine_placement(decision))
            .map(|decision| {
                format!(
                    "[`{}`](cairn://executors/{}?view=placement&request={})",
                    decision.request_id, executor.name, decision.request_id
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        out.push_str(&format!("  - Requests: {requests}\n"));
    }
    for decision in executor
        .recent_placements
        .iter()
        .filter(|decision| !is_routine_placement(decision))
    {
        let asked = placement_ask(decision);
        let outcome = match (&decision.outcome, describe_binding(decision)) {
            (_, Some(binding)) => binding,
            (PlacementOutcome::Selected(selection), None) => format!(
                "chose {} because {}",
                selection.executor_name,
                selection.reason.as_str()
            ),
            (PlacementOutcome::Refused { diagnostic }, None) => format!("refused: {diagnostic}"),
            (PlacementOutcome::Waiting { diagnostic }, None) => format!("waiting: {diagnostic}"),
        };
        out.push_str(&format!(
            "- Request `{}` ({}, asked for {asked}): {outcome}\n  - Detail: cairn://executors/{}?view=placement&request={}\n",
            decision.request_id,
            decision.mobility.as_str(),
            executor.name,
            decision.request_id,
        ));
        out.push_str(&run_batch_line(&decision.request_id));
    }
    out.push('\n');
    out
}

fn is_routine_placement(decision: &PlacementDecision) -> bool {
    if decision.binding_elided > 0
        || decision
            .binding
            .iter()
            .any(|event| matches!(event, BindingEvent::Declined { .. }))
    {
        return false;
    }
    matches!(
        &decision.outcome,
        PlacementOutcome::Selected(selection)
            if matches!(
                selection.reason,
                PlacementReason::Pinned
                    | PlacementReason::Warm
                    | PlacementReason::ColocatedHome
                    | PlacementReason::OnlyCandidate
            )
    )
}

fn describe_binding(decision: &PlacementDecision) -> Option<String> {
    if decision.binding.is_empty() {
        return None;
    }
    let mut steps: Vec<String> = Vec::new();
    if decision.binding_elided > 0 {
        steps.push(format!("{} earlier steps", decision.binding_elided));
    }
    for event in &decision.binding {
        match event {
            BindingEvent::Offered { executor_name, .. } => steps.push(executor_name.clone()),
            BindingEvent::Claimed { .. } => {
                if let Some(last) = steps.last_mut() {
                    last.push_str(" (claimed)");
                }
            }
            BindingEvent::Declined { reason, disk, .. } => {
                if let Some(last) = steps.last_mut() {
                    last.push_str(&format!(
                        " (declined: {}{})",
                        decline_reason_word(*reason),
                        disk.as_ref()
                            .map(|disk| format!(", {}", disk_outlook_word(&disk.outlook)))
                            .unwrap_or_default()
                    ));
                }
            }
            BindingEvent::Lost { .. } => {
                if let Some(last) = steps.last_mut() {
                    last.push_str(" (claim lost)");
                }
            }
            BindingEvent::GenerationEnded { .. } => {
                if let Some(last) = steps.last_mut() {
                    last.push_str(" (link ended)");
                }
            }
        }
    }
    Some(format!("chose {}", steps.join(", then ")))
}

fn disk_outlook_word(outlook: &DiskReliefOutlook) -> &'static str {
    match outlook {
        DiskReliefOutlook::InFlight => "sweep in flight",
        DiskReliefOutlook::Relieved => "new growth since a relieved pass",
        DiskReliefOutlook::Unrelieved { .. } => "pressure unrelieved, waiting will not help",
        DiskReliefOutlook::CleanupFailed => "storage cleanup failed",
        DiskReliefOutlook::NotAttempted => "no pressure pass yet",
        DiskReliefOutlook::Deferred => "pressure pass yielded, next one continues",
    }
}

fn disk_decline_line(disk: &DiskDecline) -> String {
    let held = match disk.outlook {
        DiskReliefOutlook::Unrelieved { held_bytes } => {
            format!(" ({} held by policy)", bytes(held_bytes))
        }
        _ => String::new(),
    };
    format!(
        "{} free against a {} floor; {}{held}",
        bytes(disk.free_bytes),
        bytes(disk.floor_bytes),
        disk_outlook_word(&disk.outlook)
    )
}

fn decline_reason_word(reason: DeclineReason) -> &'static str {
    match reason {
        DeclineReason::Capacity => "capacity",
        DeclineReason::Pressure => "host pressure",
        DeclineReason::Disk => "disk",
        DeclineReason::Constraint => "constraint",
        DeclineReason::Unknown => "unstated",
        DeclineReason::ProjectProvisioning => "project provisioning hold",
        DeclineReason::BuildVolumeAbsent => "build volume absent",
    }
}

pub(crate) fn render_placement(
    executor: &ExecutorInspection,
    request_id: &str,
    journal: Option<&JournaledPlacement>,
) -> String {
    let recent = executor
        .recent_placements
        .iter()
        .find(|decision| decision.request_id == request_id);
    let journaled = journal.and_then(|journal| journal.found.as_ref());
    let Some(decision) = recent.or(journaled.map(|journaled| &journaled.decision)) else {
        return placement_not_found(executor, request_id, journal);
    };
    let mut out = format!(
        "# Executor {} placement `{}`\n\n",
        executor.name, decision.request_id
    );
    if let (None, Some(journaled)) = (recent, journaled) {
        out.push_str(&format!(
            "- From the queue journal: the runner's recent window no longer holds this decision; read from entry `{}` sequence {}, recorded {}, and its figures are as of then{}\n",
            journaled.entry_id,
            journaled.sequence,
            age(executor
                .captured_at_unix_ms
                .saturating_sub(journaled.recorded_at_unix_ms)),
            match journaled.unchanged_evaluations {
                0 => String::new(),
                n => format!("; {n} evaluation(s) before it repeated an already-journaled decision and were not written"),
            }
        ));
    }
    if let Some(journal) = journal.filter(|journal| journal.unreadable > 0) {
        out.push_str(&format!(
            "- {} newer journal decision row(s) could not be decoded; this is the newest readable matching decision, not proof that no newer decision exists.\n",
            journal.unreadable
        ));
    }
    out.push_str(&format!(
        "- Attempt `{}` of request `{}`\n",
        decision.attempt_id, decision.request_id
    ));
    let retired_role_rejections = match (recent, journaled) {
        (None, Some(journaled)) => journaled.retired_role_rejections.as_slice(),
        _ => &[],
    };
    render_placement_detail(&mut out, decision, retired_role_rejections);
    out.push_str(&run_batch_line(&decision.request_id));
    out
}

fn placement_not_found(
    executor: &ExecutorInspection,
    request_id: &str,
    journal: Option<&JournaledPlacement>,
) -> String {
    let name = &executor.name;
    let searched = match journal {
        None => "in the runner's recent window".to_string(),
        Some(JournaledPlacement {
            error: Some(error), ..
        }) => format!(
            "in the runner's recent window, and the queue journal could not be read ({error})"
        ),
        Some(JournaledPlacement { unreadable: 0, .. }) => {
            "in the runner's recent window or the queue journal".to_string()
        }
        Some(JournaledPlacement { unreadable, .. }) => format!(
            "in the runner's recent window or the queue journal; {unreadable} journaled decision row(s) for the request could not be parsed, so an older decision may exist unread"
        ),
    };
    format!(
        "No placement decision for request `{request_id}` names executor `{name}` {searched}. Read cairn://executors/{name}?view=placements for the available request ids.\n"
    )
}

fn run_batch_line(request_id: &str) -> String {
    use cairn_core::internal::runs::batches::detached;
    match detached::live_owner(request_id).and_then(|owner| owner.home) {
        Some(home) if !detached::home_has_batches(&home) => format!(
            "  - Run batch: `{}`, which reads its whole lifecycle\n",
            detached::batch_uri_under(&home, None, request_id)
        ),
        Some(home) => {
            let batch =
                detached::batch_uri_under(&home, detached::live_number(request_id), request_id);
            format!(
                "  - Run batch: `{batch}`, which reads its whole lifecycle; cancel it with `write({{changes:[{{target:\"{batch}\",mode:\"patch\",payload:{{action:\"cancel\"}}}}]}})`\n"
            )
        }
        None => String::new(),
    }
}

fn placement_ask(decision: &PlacementDecision) -> String {
    let selector = decision
        .selector
        .as_ref()
        .filter(|selector| !selector.is_empty());
    match (selector, &decision.pinned_executor_id) {
        (Some(selector), Some(_)) if decision.pin_warmth => format!(
            "{}, preferring the machine holding its working tree",
            selector.describe()
        ),
        (None, Some(_)) if decision.pin_warmth => {
            "any executor, preferring the machine holding its working tree".to_string()
        }
        (Some(selector), Some(_)) => format!(
            "pinned to the machine holding its working tree, and {}",
            selector.describe()
        ),
        (None, Some(_)) => "pinned to the machine holding its working tree".to_string(),
        (Some(selector), None) => selector.describe(),
        (None, None) => "any executor".to_string(),
    }
}

pub(super) fn render_placement_detail(
    out: &mut String,
    decision: &PlacementDecision,
    retired_role_rejections: &[usize],
) {
    let asked = placement_ask(decision);
    out.push_str(&format!(
        "- Request `{}` ({}, asked for {asked})\n",
        decision.request_id,
        decision.mobility.as_str()
    ));
    match &decision.outcome {
        PlacementOutcome::Selected(selection) => {
            out.push_str(&format!(
                "  - Chose {} because {}\n",
                selection.executor_name,
                selection.reason.as_str()
            ));
            out.push_str(&format!(
                "  - Cache distance: {}\n",
                render_cache_distance(
                    selection.cache_distance.as_ref(),
                    decision.decided_at_unix_ms
                )
            ));
            if let Some(tie_break) = &selection.tie_break {
                out.push_str(&format!(
                    "  - Tie-break: {} ({})\n",
                    tie_break.deciding_reason,
                    tie_break.candidates.join(", ")
                ));
            }
            out.push_str(&format!(
                "  - CPU: {}\n",
                reading(
                    &selection.readings.cpu,
                    decision.decided_at_unix_ms,
                    |cpu| {
                        format!(
                            "{:.0}% busy across {} cores",
                            cpu.utilization * 100.0,
                            cpu.logical_cores
                        )
                    }
                )
            ));
            out.push_str(&format!(
                "  - Memory: {}\n",
                reading(
                    &selection.readings.memory,
                    decision.decided_at_unix_ms,
                    |memory| {
                        format!(
                            "{} available of {}",
                            bytes(memory.available_bytes),
                            bytes(memory.total_bytes)
                        )
                    }
                )
            ));
            out.push_str(&format!(
                "  - Volume: {}\n",
                reading(
                    &selection.readings.volume,
                    decision.decided_at_unix_ms,
                    |volume| {
                        format!(
                            "{} free of {}",
                            bytes(volume.free_bytes),
                            bytes(volume.total_bytes)
                        )
                    }
                )
            ));
            out.push_str(&format!(
                "  - Reserved: {} memory, {} disk, {} concurrency ({:?}); {}\n",
                bytes(selection.reservation.memory_bytes),
                bytes(selection.reservation.disk_growth_bytes),
                selection.reservation.concurrency_units,
                selection.reservation.source,
                describe_rationale(&selection.reservation_rationale)
            ));
            if let Some(demand) = &selection.process_demand {
                out.push_str(&format!("  - Single process: {}\n", demand.describe()));
            }
            if let Some(waiver) = &selection.process_fit_waived {
                out.push_str(&format!("  - Single-process fit: {}\n", waiver.describe()));
            }
            if let Some(waiver) = &selection.nested_sandbox_waived {
                out.push_str(&format!("  - Nested Seatbelt: {}\n", waiver.describe()));
            }
            out.push_str(&format!(
                "  - Repository sync: {}\n",
                match selection.sync_cost {
                    PlacementSyncCost::Known { bytes: value } =>
                        format!("{} of objects to send", bytes(value)),
                    PlacementSyncCost::Unknown => "not estimable".to_string(),
                }
            ));
            if let Some(coordinate) = &selection.object_transfer {
                out.push_str(&format!(
                    "  - Objects travel as request {} attempt {} on connection generation {}\n",
                    coordinate.request_id, coordinate.attempt_id, coordinate.connection_generation
                ));
            }
            out.push_str(&format!("  - {}\n", selection.observation_reuse.describe()));
            if let Some(prediction) = &selection.prediction {
                render_prediction(out, "Predicted", prediction);
            }
        }
        PlacementOutcome::Refused { diagnostic } => {
            out.push_str(&format!("  - Refused: {diagnostic}\n"));
        }
        PlacementOutcome::Waiting { diagnostic } => {
            out.push_str(&format!("  - Waiting: {diagnostic}\n"));
        }
    }
    if let Some(winner) = &decision.unpinned_winner {
        out.push_str(&format!(
            "  - Without the execution-home constraints: {} because {}\n",
            winner.executor_name,
            winner.reason.as_str()
        ));
        if let Some(prediction) = &winner.prediction {
            render_prediction(out, "    Predicted", prediction);
        }
    }
    if !decision.binding.is_empty() {
        out.push_str("  - Binding:\n");
        if decision.binding_elided > 0 {
            out.push_str(&format!(
                "    - {} earlier offer/decline steps: see the entry's journal rows\n",
                decision.binding_elided
            ));
        }
        for event in &decision.binding {
            let line = match event {
                BindingEvent::Offered {
                    executor_name,
                    generation,
                    at_unix_ms,
                    ..
                } => format!(
                    "    - at {at_unix_ms}: offered to {executor_name} on connection generation {generation}\n"
                ),
                BindingEvent::Claimed {
                    executor_id,
                    at_unix_ms,
                    ..
                } => format!("    - at {at_unix_ms}: claimed by {executor_id}\n"),
                BindingEvent::Declined {
                    executor_id,
                    reason,
                    detail,
                    disk,
                    at_unix_ms,
                } => format!(
                    "    - at {at_unix_ms}: declined by {executor_id} ({}){}{}\n",
                    decline_reason_word(*reason),
                    detail
                        .as_deref()
                        .map(|detail| format!(": {detail}"))
                        .unwrap_or_default(),
                    disk.as_ref()
                        .map(|disk| format!(" — {}", disk_decline_line(disk)))
                        .unwrap_or_default()
                ),
                BindingEvent::Lost {
                    executor_id,
                    at_unix_ms,
                } => format!(
                    "    - at {at_unix_ms}: claim from {executor_id} arrived after the entry moved on\n"
                ),
                BindingEvent::GenerationEnded {
                    executor_id,
                    generation,
                    at_unix_ms,
                } => format!(
                    "    - at {at_unix_ms}: connection generation {generation} on {executor_id} ended\n"
                ),
            };
            out.push_str(&line);
        }
    }
    for (index, rejection) in decision.rejected.iter().enumerate() {
        let mut reason = rejection.reason.describe();
        if retired_role_rejections.contains(&index) {
            reason = reason.replace("this request is reviewChecks", "this request is mergeQueue");
        }
        out.push_str(&format!(
            "  - Passed over {}: {}{}\n",
            rejection.executor_name,
            reason,
            rejection
                .prediction
                .as_ref()
                .and_then(|prediction| prediction.reliability.as_ref())
                .map(|reliability| format!(" — Priced: {}", reliability.describe()))
                .unwrap_or_default()
        ));
        for failure in &rejection.unreadable_memory {
            out.push_str(&format!("    - {}\n", failure.describe()));
        }
        for blocker in &rejection.drain_blockers {
            let reason = if blocker.refs.is_empty() {
                blocker.reason.clone()
            } else {
                format!("{} (refs: {})", blocker.reason, blocker.refs.join(", "))
            };
            out.push_str(&format!("    - Admission blocker: {}; reason: {}; generation: {}; incarnation: {}; estimate: {}\n", blocker.owner, reason, blocker.generation, blocker.incarnation.as_deref().unwrap_or("none"), blocker.estimate.as_deref().unwrap_or("not applicable")));
        }
        if let Some(prediction) = &rejection.prediction {
            render_prediction(out, "    Predicted", prediction);
        }
    }
    out.push('\n');
}

fn render_prediction(out: &mut String, label: &str, prediction: &PlacementPrediction) {
    out.push_str(&format!(
        "  - {label}: {} to a verdict\n",
        duration_ms(prediction.predicted_verdict_ms)
    ));
    out.push_str(&format!(
        "    - Queue: {}\n",
        match prediction.queue.predicted_ms() {
            Some(value) => format!("{} · {}", duration_ms(value), prediction.queue.describe()),
            None => prediction.queue.describe(),
        }
    ));
    out.push_str(&format!(
        "    - Run: {} base, {} after contention · {}\n",
        duration_ms(prediction.base_run_ms),
        duration_ms(prediction.adjusted_run_ms),
        prediction.run.describe()
    ));
    out.push_str(&format!(
        "    - Contention: {}{}\n",
        prediction.contention.describe(),
        match prediction.contention.sample_count {
            0 => String::new(),
            1 => " (1 sample)".to_string(),
            count => format!(" ({count} samples)"),
        }
    ));
    out.push_str(&format!("    - Cache: {}\n", prediction.warmth.describe()));
    if let Some(reliability) = &prediction.reliability {
        out.push_str(&format!("    - Priced: {}\n", reliability.describe()));
    }
    if let Some(memory) = &prediction.memory_pressure {
        out.push_str(&format!("    - Memory: {}\n", memory.describe("memory")));
    }
    if let Some(io) = &prediction.io_pressure {
        out.push_str(&format!("    - I/O: {}\n", io.describe("I/O")));
    }
    if let Some(decline) = prediction.declined_here {
        out.push_str(&format!(
            "    - Declined here: {}\n",
            cairn_common::executor_protocol::describe_prior_decline(decline)
        ));
    }
    out.push_str(&format!(
        "    - Preparation: {}\n",
        prediction.preparation.describe()
    ));
    out.push_str(&format!(
        "    - Profile: `{}` on {}\n",
        prediction
            .run
            .profile_key
            .as_deref()
            .unwrap_or("no command identity"),
        prediction.run.profile_context
    ));
}

pub(super) fn describe_rationale(rationale: &ReservationRationale) -> String {
    let declared = match rationale.declared_concurrency_units {
        Some(1) => Some("1 concurrency unit declared by the caller".to_string()),
        Some(units) => Some(format!("{units} concurrency units declared by the caller")),
        None => None,
    };
    let evidence = match rationale.sample_count {
        0 => "no observation yet".to_string(),
        1 => "1 observation".to_string(),
        count => format!("{count} observations"),
    };
    let confidence = if rationale.sample_count > 0
        && rationale.sample_count < MIN_CONFIDENT_RESERVATION_SAMPLES
    {
        format!(
            " (low confidence: under {MIN_CONFIDENT_RESERVATION_SAMPLES} observations, the safety prior still governs)"
        )
    } else {
        String::new()
    };
    let key = rationale
        .profile_key
        .as_deref()
        .unwrap_or("no command identity");
    let fallback = rationale
        .fallback
        .map(|fallback| format!(", fell back because {}", fallback.as_str()))
        .unwrap_or_default();
    let killed = rationale
        .memory_kill
        .map(|kill| {
            let bound = kill
                .event
                .map_or_else(|| "bound unknown".into(), |event| event.describe_bound());
            format!(
                "; historical maximum kill-victim floor {}; latest retained kill event: {bound}; aggregate pressure is not proof of host misfit; a representative clean run reassesses kill policy, while measured process and effective memory bounds still apply",
                bytes(kill.victim_resident_bytes)
            )
        })
        .unwrap_or_default();
    let priced = rationale
        .slot_price
        .as_ref()
        .map(|price| {
            format!(
                "; memory priced at its compile slot: the tree measured here at {} build jobs, {}",
                price.jobs,
                bytes(price.tree_bytes),
            )
        })
        .unwrap_or_default();
    let class_prior = rationale
        .class_prior
        .as_ref()
        .map(|charge| format!("; {}", charge.describe()))
        .unwrap_or_default();
    let unreadable = rationale
        .unreadable_memory
        .iter()
        .map(|failure| format!("; {}", failure.describe()))
        .collect::<String>();
    let learned = format!(
        "memory/disk learned from {evidence}{confidence} of `{key}` on {} with {}% headroom over a {} prior{fallback}{killed}{priced}{class_prior}{unreadable}",
        rationale.profile_context,
        rationale.headroom_percent,
        bytes(rationale.prior.memory_bytes)
    );
    match declared {
        Some(declared) => format!("{declared}; {learned}"),
        None => learned,
    }
}
