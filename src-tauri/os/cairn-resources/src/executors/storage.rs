pub(super) mod holdings;
pub(super) mod pressure;
pub(super) mod volumes;

use cairn_common::executor_protocol::{ExecutorInspection, MachineRole, SkippedEntry};
use cairn_fleet::rollout_runtime::duration_ms;

use super::cells::render_quarantine_census;
use super::text::{age, bytes, plural, reading, span};
use pressure::render_storage_pressure;
use volumes::{inode_verdict_reason, render_storage};

fn render_cell_target_budget(
    budget: &cairn_common::executor_protocol::CellTargetBudgetReport,
) -> String {
    let divisor = budget.cells.max(1);
    let cells = if budget.cells == 0 {
        "1 sizing cell (empty pool)".to_owned()
    } else {
        format!(
            "{divisor} materialized build cell{}",
            if divisor == 1 { "" } else { "s" }
        )
    };
    let share = if budget.capacity.is_some() {
        "bounded target share"
    } else {
        "reported budget; capacity bounds unreported"
    };
    let mut out = format!(
        "- Cell target sizing: {} informational equal share ({share} across {cells}; not a per-cell limit; cold-build floor {}, informational)\n",
        bytes(budget.budget_bytes),
        bytes(budget.floor_bytes),
    );
    if budget.capacity.is_some() && budget.budget_bytes < budget.floor_bytes {
        out.push_str(&format!(
            "- Target sizing: equal share below the cold-build floor for {divisor} cells; informational share {}\n",
            bytes(budget.budget_bytes),
        ));
    }
    match &budget.capacity {
        None => out.push_str("- Target capacity: capacity not yet measured or reported; concurrent-lane fit unknown\n"),
        Some(capacity) => {
            out.push_str(&format!(
                "- Target capacity: {} target share, {} conservative outside-target and unaccounted estimate (last accounting walk)\n",
                bytes(capacity.target_share_bytes),
                bytes(capacity.outside_bytes),
            ));
            if !capacity.lanes_fit(budget.floor_bytes) {
                out.push_str(&format!(
                    "- Target capacity insufficient: volume cannot hold one cold build per concurrent compile lane ({} lanes at {} each, {} target share; configured compile lanes); budget escalation suspended; only stale incremental sessions collected by the budget pass\n",
                    capacity.concurrent_lanes,
                    bytes(budget.floor_bytes),
                    bytes(capacity.target_share_bytes),
                ));
            } else {
                out.push_str("- Budget maintenance: opportunistic pooled shortage from an uncontended accounting walk; stale sessions, then link outputs across eligible cells, then cold-cell incremental and whole-target fallback\n");
            }
        }
    }
    out
}

pub(super) fn render_object_mirror(executor: &ExecutorInspection) -> String {
    let Some(counters) = &executor.object_mirror else {
        return String::new();
    };
    let tally = |codes: &std::collections::BTreeMap<String, u64>| {
        if codes.is_empty() {
            "none".to_string()
        } else {
            codes
                .iter()
                .map(|(code, count)| format!("{code} {count}"))
                .collect::<Vec<_>>()
                .join(", ")
        }
    };
    let builds = match (counters.build_ms_p50, counters.build_ms_p95) {
        (Some(p50), Some(p95)) => format!("p50 {p50} ms, p95 {p95} ms"),
        _ => "none yet".to_string(),
    };
    format!(
        "## Object mirror\n- Grants issued: {}\n- Served: {} ({} built, {} coalesced, {} cached), {} bytes\n- Pack builds: {builds}\n- Refused: {}\n- Fallbacks to the runner: {}\n- Journal rows dropped: {}; failed writes: {}\n\n",
        counters.issued,
        counters.served,
        counters.built,
        counters.coalesced,
        counters.cached,
        counters.bytes,
        tally(&counters.refused),
        tally(&counters.fallbacks),
        tally(&counters.dropped),
        counters.write_failed,
    )
}

pub(crate) fn render_executor_storage(executor: &ExecutorInspection) -> String {
    let mut out = format!("# Executor {} storage\n\n", executor.name);
    out.push_str(&render_storage_block(executor));
    out.push_str(&render_quarantine_census(
        executor.health.quarantines.as_ref(),
        executor.captured_at_unix_ms,
    ));
    out
}

pub(super) fn render_storage_block(executor: &ExecutorInspection) -> String {
    let health = &executor.health;
    let mut out = String::new();
    if health.role == MachineRole::ServicesOnly {
        out.push_str(&render_services_only_storage(executor));
    } else {
        out.push_str(&render_storage(executor));
    }
    let reclamation = health.disk.reclamation.as_ref();
    let custodial = match reclamation {
        Some(reclamation) if reclamation.is_outstanding() => "Degraded",
        Some(_) => "Ok",
        None => "Unreported",
    };
    let skipped = health.disk.cleanup_skipped_entries.unwrap_or(0);
    let partial = match skipped {
        0 => String::new(),
        count => format!(
            ", partial: {count} skipped ({})",
            inline_skip_paths(&health.disk.cleanup_skipped, count)
        ),
    };
    let sweep = if health.disk.cleanup_blocked {
        format!(
            "{:?} with error — admission blocked",
            health.disk.sweep_status
        )
    } else {
        format!("{:?}", health.disk.sweep_status)
    };
    out.push_str(&format!(
        "- Verdict: volume {:?}{}, custody {custodial}, sweep {sweep}{partial}\n",
        health.disk.status,
        inode_verdict_reason(health.disk.status, &health.machine)
    ));
    if health.disk.cleanup_blocked {
        out.push_str(&format!(
            "- Cleanup blocking admission: {}{}\n",
            health
                .disk
                .cleanup_last_error
                .as_deref()
                .unwrap_or("no error recorded"),
            health
                .disk
                .cleanup_failing_path
                .as_deref()
                .map(|path| format!(" (failing path `{path}`)"))
                .unwrap_or_default()
        ));
    }
    out.push_str(&render_storage_pressure(executor));
    if skipped > 0 {
        out.push_str("- Sweep skipped:\n");
        for entry in &health.disk.cleanup_skipped {
            out.push_str(&format!(
                "  - `{}` ({:?}, {:?})\n",
                entry.path, entry.operation, entry.reason
            ));
        }
        let unlisted = skipped.saturating_sub(health.disk.cleanup_skipped.len());
        if unlisted > 0 {
            out.push_str(&format!("  - and {unlisted} more not listed\n"));
        }
    }
    if let Some(reclamation) = reclamation.filter(|reclamation| reclamation.is_outstanding()) {
        out.push_str(&format!(
            "- Reclamation alarms: {} outstanding\n",
            reclamation.outstanding
        ));
        for alarm in &reclamation.alarms {
            let age = executor
                .captured_at_unix_ms
                .saturating_sub(alarm.first_permanent_unix_ms);
            out.push_str(&format!(
                "  - `{}` — stuck {}, {} after {} attempts, {:?}; last error: {}\n",
                alarm.path,
                duration_ms(age),
                bytes(alarm.bytes),
                alarm.attempts,
                alarm.verification,
                alarm.last_error
            ));
            if !alarm.survivors.is_empty() {
                out.push_str(&format!("    survivors: {}\n", alarm.survivors));
            }
        }
        out.push_str(
            "  - Cairn has not modified these paths. Reclaiming them is destructive and requires operator confirmation.\n",
        );
    } else if reclamation.is_none() {
        out.push_str(
            "- Reclamation alarms: not reported by this executor (absence is not a clean bill of health)\n",
        );
    }
    if let Some(cadence) = health.disk.accounting_cadence.as_ref() {
        if let Some(interval_ms) = cadence.interval_ms {
            out.push_str(&format!(
                "- Storage accounting cadence: every {}{}\n",
                duration_ms(interval_ms),
                cadence
                    .last_pass_duration_ms
                    .map(|pass| format!(", last pass {}", duration_ms(pass)))
                    .unwrap_or_default()
            ));
        }
    }
    out.push_str(&render_volume_discards(executor));
    if let Some(budget) = &health.disk.cell_target_budget {
        out.push_str(&render_cell_target_budget(budget));
    }
    out
}

fn is_resident_scratch(cell: &cairn_common::executor_protocol::PersistentCellState) -> bool {
    cell.residency.as_ref().is_some_and(|residency| {
        matches!(
            residency.holder,
            cairn_common::executor_protocol::ResidencyHolder::Service { .. }
        )
    })
}

fn render_services_only_storage(executor: &ExecutorInspection) -> String {
    let health = &executor.health;
    let captured = executor.captured_at_unix_ms;
    let mut out = String::from("## Storage\n");
    out.push_str(&format!(
        "- Volume: {} — {:?}\n",
        reading(&health.machine.volume, captured, |volume| format!(
            "{} free of {}",
            bytes(volume.free_bytes),
            bytes(volume.total_bytes)
        )),
        health.disk.status,
    ));
    let (resident, leftover): (Vec<_>, Vec<_>) = executor
        .occupancy
        .cells
        .iter()
        .partition(|cell| is_resident_scratch(cell));
    let sum = |cells: &[&cairn_common::executor_protocol::PersistentCellState]| {
        cells
            .iter()
            .fold(0_u64, |total, cell| total.saturating_add(cell.size_bytes))
    };
    out.push_str(&format!(
        "- Storage: resident scratch only (services only keeps no build cells, dependency catalog or managed objects): {} across {}\n",
        bytes(sum(&resident)),
        plural(resident.len(), "resident", "residents"),
    ));
    let mut left = Vec::new();
    if !leftover.is_empty() {
        left.push(format!(
            "{}: {}",
            plural(leftover.len(), "build cell", "build cells"),
            bytes(sum(&leftover))
        ));
    }
    if let Some(accounting) = health.machine.disk_accounting.value() {
        let categories = &accounting.categories;
        let catalog = categories
            .external_caches
            .catalog_staging_bytes
            .saturating_add(categories.external_caches.catalog_generations_bytes);
        let tool_caches = categories
            .external_managed_caches_bytes
            .saturating_sub(catalog);
        for (name, size) in [
            ("dependency catalog", catalog),
            ("managed objects", categories.managed_objects_bytes),
            ("tool caches", tool_caches),
            ("warm caches", categories.warm_caches_bytes),
            ("quarantines", categories.quarantines_bytes),
            ("discards pending deletion", categories.discards_bytes),
        ] {
            if size > 0 {
                left.push(format!("{name}: {}", bytes(size)));
            }
        }
    }
    if !left.is_empty() {
        out.push_str("- Left from before this machine was services only (the storage ladder's idle retention reclaims these; nothing new is made here):\n");
        for line in left {
            out.push_str(&format!("  - {line}\n"));
        }
    }
    out
}

pub(crate) fn render_pending_build_root(
    configured: Option<&std::path::Path>,
    in_effect: Option<&str>,
) -> String {
    let configured = configured.map(|path| path.to_string_lossy().into_owned());
    if configured.as_deref() == in_effect {
        return String::new();
    }
    format!(
        "- Build root change pending: configured {}, in effect {} until the runner restarts\n",
        configured.as_deref().unwrap_or("the home"),
        in_effect.unwrap_or("the home"),
    )
}

fn render_volume_discards(executor: &ExecutorInspection) -> String {
    use cairn_common::executor_protocol::{VolumeDiscardOwner, VolumeDiscardRefusalKind};
    let Some(report) = executor.health.disk.volume_discards.as_ref() else {
        return "- Volume discards: not reported by this executor (on Linux the host's own fstrim.timer still trims its volumes)\n".into();
    };
    if report.owner == VolumeDiscardOwner::Platform {
        return "- Volume discards: left to the operating system's filesystem, which discards on its own\n".into();
    }
    let captured = executor.captured_at_unix_ms;
    let mut out = String::from(
        "- Volume discards: owned by this executor, in bounded ranges while it is idle, in place of the host's fstrim.timer\n",
    );
    if report.volumes.is_empty() {
        out.push_str("  - No pass has started yet; the first begins at the next idle window\n");
    }
    for volume in &report.volumes {
        let mut parts = Vec::new();
        match &volume.last_pass {
            Some(pass) => parts.push(format!(
                "last trimmed {}, {} discarded in {} of trimming over {}",
                age(captured.saturating_sub(pass.finished_at_unix_ms)),
                bytes(pass.trimmed_bytes),
                duration_ms(pass.busy_ms),
                span(
                    pass.finished_at_unix_ms
                        .saturating_sub(pass.started_at_unix_ms)
                ),
            )),
            None => parts.push("no pass has reached the end yet".to_string()),
        }
        if let Some(progress) = &volume.in_progress {
            parts.push(format!(
                "pass started {} at {} of {}, {} discarded so far, resuming at the next idle window",
                age(captured.saturating_sub(progress.started_at_unix_ms)),
                bytes(progress.next_offset_bytes),
                bytes(progress.total_bytes),
                bytes(progress.trimmed_bytes),
            ));
        }
        if let Some(refusal) = &volume.refusal {
            let (kind, again) = match refusal.kind {
                VolumeDiscardRefusalKind::NotPermitted => {
                    ("NOT PERMITTED", "at the next attach or in")
                }
                VolumeDiscardRefusalKind::Unsupported => ("unsupported", "in"),
                VolumeDiscardRefusalKind::Failed => ("failed", "in"),
            };
            let retry = if refusal.retry_after_unix_ms <= captured {
                "retry eligible; pending the next idle opportunity".to_string()
            } else {
                format!(
                    "asks again {again} {}",
                    span(refusal.retry_after_unix_ms - captured),
                )
            };
            parts.push(format!(
                "{kind} {}: {} ({retry})",
                age(captured.saturating_sub(refusal.at_unix_ms)),
                refusal.detail,
            ));
        } else if let Some(due) = volume.next_due_unix_ms {
            parts.push(format!(
                "next pass due in {}",
                span(due.saturating_sub(captured))
            ));
        }
        out.push_str(&format!("  - `{}`: {}\n", volume.path, parts.join("; ")));
    }
    out
}

fn inline_skip_paths(skipped: &[SkippedEntry], count: usize) -> String {
    const INLINE_SKIP_PATHS: usize = 3;
    let mut paths = skipped
        .iter()
        .take(INLINE_SKIP_PATHS)
        .map(|entry| format!("`{}`", entry.path))
        .collect::<Vec<_>>();
    if count > paths.len() {
        paths.push("…".to_string());
    }
    paths.join(", ")
}
