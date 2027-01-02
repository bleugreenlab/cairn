use cairn_common::executor_protocol::ExecutorInspection;

use super::text::{age, bytes};

pub(super) fn render_pool_slots(executor: &ExecutorInspection) -> String {
    let occupancy = &executor.occupancy;
    let mut out = String::from("## Pool slots\n");
    if occupancy.cells.is_empty() {
        out.push_str("No cached slot state.\n");
    }
    for cell in &occupancy.cells {
        let head = render_cell_head(cell);
        let lifecycle = serde_json::to_value(&cell.lifecycle)
            .ok()
            .and_then(|value| value.as_str().map(str::to_string))
            .unwrap_or_else(|| "unknown".into());
        let footprint = executor
            .slots
            .iter()
            .find(|slot| slot.project_id == cell.project_id && slot.cell_id == cell.cell_id)
            .and_then(|slot| Some((slot.measured_bytes?, slot.measured_at_unix_ms?)))
            .map_or_else(
                || format!("~{} estimate", bytes(cell.size_bytes)),
                |(measured, at)| {
                    format!(
                        "{} measured {}",
                        bytes(measured),
                        age(executor.captured_at_unix_ms.saturating_sub(at))
                    )
                },
            );
        out.push_str(&format!(
            "- {}: project {}, head {}, {}, {}, last used {}; last distance: {}\n",
            cell.cell_id,
            slot_project_name(cell),
            head,
            lifecycle,
            footprint,
            age(executor
                .captured_at_unix_ms
                .saturating_sub(cell.last_used_unix_ms)),
            render_cache_distance(cell.last_distance.as_ref(), executor.captured_at_unix_ms)
        ));
        if let Some(reason) = cell.active_quarantine_reason() {
            out.push_str(&format!("  - Quarantine: {}\n", reason.replace('\n', " ")));
        }
        if let Some(seed) = &cell.seeded_from {
            out.push_str(&format!("  - Seeded: {}\n", seed.describe()));
        }
        if let Some(key) = &cell.last_affinity_key {
            out.push_str(&format!("  - Affinity: {key}\n"));
        }
        if let Some(budget) = &executor.health.disk.cell_target_budget {
            if let Some(usage) = budget
                .usages
                .iter()
                .find(|usage| usage.project_id == cell.project_id && usage.cell_id == cell.cell_id)
            {
                out.push_str(&format!(
                    "  - Target: {}, informational equal share {}, measured {}; incremental {} in {} universes\n",
                    bytes(usage.target_bytes),
                    bytes(budget.budget_bytes),
                    age(executor
                        .captured_at_unix_ms
                        .saturating_sub(usage.at_unix_ms)),
                    bytes(usage.incremental_bytes),
                    usage.incremental_universes,
                ));
            } else {
                out.push_str(&format!(
                    "  - Target: not yet measured in an idle pass, informational equal share {}\n",
                    bytes(budget.budget_bytes),
                ));
            }
            if let Some(trim) = budget
                .trims
                .iter()
                .find(|trim| trim.project_id == cell.project_id && trim.cell_id == cell.cell_id)
            {
                out.push_str(&format!(
                    "  - Last target trim: {} reclaimed {}, rung {}, {} stale sessions collected, {} universes collected; incremental logical bytes removed {}; logical bytes staged {}\n",
                    bytes(trim.removed_bytes),
                    age(executor.captured_at_unix_ms.saturating_sub(trim.at_unix_ms)),
                    trim.rung.as_deref().unwrap_or("unmeasured"),
                    trim.stale_sessions_collected,
                    trim.incremental_universes_collected,
                    trim.incremental_bytes_removed.map(bytes).unwrap_or_else(|| "unmeasured".into()),
                    trim.staged_bytes.map(bytes).unwrap_or_else(|| "unmeasured".into()),
                ));
                if let Some(loss) = &trim.last_incremental_loss {
                    out.push_str(&format!(
                        "  - Last incremental loss: {} logical bytes, rung {}, {}\n",
                        bytes(loss.bytes),
                        loss.rung,
                        age(executor.captured_at_unix_ms.saturating_sub(loss.at_unix_ms)),
                    ));
                }
            }
        }
        if let Some(transition) = occupancy.cell_transitions.iter().find(|transition| {
            transition.project_id == cell.project_id && transition.cell_id == cell.cell_id
        }) {
            out.push_str(&format!(
                "  - Record being written: {}, started {}\n",
                transition.kind.label(),
                age(executor
                    .captured_at_unix_ms
                    .saturating_sub(transition.since_unix_ms))
            ));
        }
    }
    out.push('\n');
    out
}

fn short_commit(commit: &str) -> String {
    commit.chars().take(8).collect()
}

pub(super) fn render_cache_distance(
    measurement: Option<&cairn_common::cache_distance::MeasuredDistance>,
    now: u64,
) -> String {
    let Some(measurement) = measurement else {
        return "unmeasured".into();
    };
    let distance = &measurement.distance;
    format!(
        "{} files / {} crates ({} transitive) / {} JS workspaces to {}, {}",
        distance.files,
        distance.crates,
        distance.crates_transitive,
        distance.js_workspaces,
        short_commit(&measurement.target_commit),
        age(now.saturating_sub(measurement.measured_at_unix_ms))
    )
}

pub(super) fn render_cell_head(
    cell: &cairn_common::executor_protocol::PersistentCellState,
) -> String {
    let recorded = cell.last_sealed_commit.as_deref();
    let Some(observed) = &cell.observed_head else {
        return recorded.map_or_else(
            || "unmeasured".into(),
            |commit| format!("{} (recorded)", short_commit(commit)),
        );
    };
    let named = observed
        .commit
        .as_deref()
        .map_or_else(|| "unreadable".into(), short_commit);
    if !observed.resolvable {
        let failure = observed
            .failure
            .as_deref()
            .and_then(|failure| failure.lines().find(|line| !line.trim().is_empty()))
            .unwrap_or("does not resolve");
        return format!("{named} UNRESOLVABLE: {}", failure.trim());
    }
    match recorded {
        Some(commit) if observed.commit.as_deref() != Some(commit) => {
            format!("{named} (recorded {})", short_commit(commit))
        }
        _ => named,
    }
}

pub(super) fn slot_project_name(
    cell: &cairn_common::executor_protocol::PersistentCellState,
) -> String {
    if let Some(key) = cell
        .occupancy
        .command
        .as_ref()
        .and_then(|command| command.owner.as_ref())
        .and_then(|owner| owner.project_key.as_ref())
    {
        return key.clone();
    }
    let path = cell.path.replace('\\', "/");
    let parts = path.split('/').collect::<Vec<_>>();
    parts
        .windows(3)
        .find(|parts| parts[0] == "build-slots" && parts[1] != ".authority")
        .map(|parts| parts[1].to_string())
        .unwrap_or_else(|| "name unavailable".into())
}

pub(super) fn render_fenced_per_call_cells(
    cells: &[cairn_common::executor_protocol::PersistentCellState],
    captured_at_unix_ms: u64,
) -> String {
    let mut fenced = cells
        .iter()
        .filter_map(|cell| {
            let draining = cell.occupancy.draining.as_ref()?;
            let owner = draining.ownership.per_call_owner.as_deref()?;
            Some((owner, cell, draining))
        })
        .collect::<Vec<_>>();
    if fenced.is_empty() {
        return String::new();
    }
    fenced.sort_by(|left, right| {
        left.0
            .cmp(right.0)
            .then_with(|| left.1.cell_id.cmp(&right.1.cell_id))
    });
    let mut out = String::from("\n## Fenced per-call cells\n");
    for (owner, cell, draining) in fenced {
        let pids = draining
            .ownership
            .items
            .iter()
            .flat_map(|item| &item.attempts)
            .flat_map(|attempt| &attempt.processes)
            .map(|process| process.pid.to_string())
            .collect::<Vec<_>>();
        let alive = if pids.is_empty() {
            "no recorded process left; waiting on what a scan of its directory finds".to_string()
        } else {
            format!("pids {} recorded alive", pids.join(", "))
        };
        let directory = draining
            .ownership
            .per_call_dir_name()
            .and_then(|name| {
                let scratch = cairn_common::executor_paths::cell_scratch_dir(
                    std::path::Path::new(&cell.authority_path),
                )?;
                Some(format!(
                    "{}/{}/{name}",
                    cairn_common::executor_paths::SCRATCH_TREES_DIR,
                    scratch.file_name()?.to_string_lossy()
                ))
            })
            .unwrap_or_else(|| "its per-call directory".into());
        out.push_str(&format!(
            "- `{owner}`: {} (project {}), request {}, released {}; its tree did not fully end: {alive}. The cell takes no work until they are gone; `{directory}` goes with them, or to the storage ladder first under disk pressure\n",
            cell.cell_id,
            slot_project_name(cell),
            draining.ownership.request_id,
            age(captured_at_unix_ms.saturating_sub(draining.released_at_unix_ms)),
        ));
    }
    out
}

pub(super) fn render_repository_faults(
    faults: &[cairn_common::executor_protocol::RepositoryFaultReport],
    captured_at_unix_ms: u64,
) -> String {
    if faults.is_empty() {
        return String::new();
    }
    let mut out = String::from("\n## Shared repository faults\n");
    for fault in faults {
        let met = match &fault.cell_id {
            Some(cell_id) => format!("met by a claim on {cell_id}"),
            None => "found by the storage sweep's ref audit".to_string(),
        };
        out.push_str(&format!(
            "- `{}` ({met}, {}): {}. Every claim against this repository fails until it is repaired, and none quarantines a slot; refs under `refs/cairn/` the executor repairs itself, so what stands here is someone else's to fix.\n",
            fault.repository,
            age(captured_at_unix_ms.saturating_sub(fault.observed_at_unix_ms)),
            fault.fault,
        ));
    }
    out
}

pub(super) fn render_removed_cairn_refs(
    removed: &[cairn_common::executor_protocol::RemovedCairnRefReport],
    captured_at_unix_ms: u64,
) -> String {
    if removed.is_empty() {
        return String::new();
    }
    let mut out = String::from("\n## Cairn refs removed\n");
    out.push_str(
        "Refs under `refs/cairn/` git could not resolve, deleted where they lay by the walk that met them. Each preserved nothing, and no slot was quarantined for any. Newest last, since the executor started.\n",
    );
    for reference in removed {
        let met = match &reference.cell_id {
            Some(cell_id) => format!("met by a claim on {cell_id}"),
            None => "found by the storage sweep's ref audit".to_string(),
        };
        out.push_str(&format!(
            "- `{}` in `{}`: {} ({met}, {})\n",
            reference.reference,
            reference.repository,
            reference.defect,
            age(captured_at_unix_ms.saturating_sub(reference.removed_at_unix_ms)),
        ));
    }
    out
}

pub(super) fn render_quarantine_census(
    census: Option<&cairn_common::executor_protocol::QuarantineCensus>,
    captured_at_unix_ms: u64,
) -> String {
    let Some(census) = census.filter(|census| census.records > 0 || census.trees > 0) else {
        return String::new();
    };
    let mut out = String::from("\n## Quarantines by cause\n");
    out.push_str(&format!(
        "- {} quarantine records on disk ({} quarantined trees), counted {}; each is held for the forensic window, then reclaimed\n",
        census.records,
        census.trees,
        age(captured_at_unix_ms.saturating_sub(census.counted_at_unix_ms)),
    ));
    for cause in &census.causes {
        out.push_str(&format!(
            "- {} × {}: newest {} ({}): {}\n",
            cause.count,
            cause.cause,
            age(captured_at_unix_ms.saturating_sub(cause.newest_at_unix_ms)),
            cause.newest_cell_id,
            cause.newest_reason,
        ));
    }
    let listed = census.causes.iter().map(|cause| cause.count).sum::<u64>();
    if listed < census.records {
        out.push_str(&format!(
            "- {} more under causes not listed\n",
            census.records - listed
        ));
    }
    out
}
