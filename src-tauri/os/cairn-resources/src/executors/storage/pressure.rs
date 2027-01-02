use cairn_common::executor_protocol::{
    ExecutorInspection, MachineRole, OccupancyLineageReport, OccupancyRule, OccupiedTreeSkip,
    QuarantineTargetStrip, StoragePressureOutcome, StoragePressureReport, StorageReclaimRung,
    StorageRungReclaim, StorageWithheld, StorageWithheldReason,
};

use super::volumes::device_name;
use crate::executors::text::{age, bytes, refresh_duration};

fn lane_floor_line(executor: &ExecutorInspection) -> Option<String> {
    let disk = &executor.health.disk;
    let lane = disk.lane_disk_floor?;
    let machine = &executor.health.machine;
    let free = match &machine.build_volume {
        Some(build) => build.value(),
        None => machine.volume.value(),
    }
    .map(|volume| volume.free_bytes)
    .filter(|free| *free < lane.floor_bytes)?;
    let pass = match disk.pressure.as_ref() {
        None => "no pass has run".to_string(),
        Some(pressure) => format!(
            "the last pass, {}, was {:?}",
            age(executor
                .captured_at_unix_ms
                .saturating_sub(pressure.at_unix_ms)),
            pressure.outcome
        ),
    };
    let band = if free > lane.pressure_line_bytes {
        format!(
            " and above the {} pressure line, so only idle build output is reclaimed for it",
            bytes(lane.pressure_line_bytes)
        )
    } else {
        String::new()
    };
    Some(format!(
        "- Lane floor: free {} is below the {} a {} lane needs{band}; {pass}\n",
        bytes(free),
        bytes(lane.floor_bytes),
        lane.command_class.as_str(),
    ))
}

pub(super) fn render_storage_pressure(executor: &ExecutorInspection) -> String {
    let disk = &executor.health.disk;
    let captured = executor.captured_at_unix_ms;
    let mut out = lane_floor_line(executor).unwrap_or_default();
    match disk.pressure.as_ref() {
        Some(pressure) => {
            let by_rung = |rung: StorageReclaimRung| {
                pressure
                    .reclaimed_by_rung
                    .iter()
                    .find(|entry| entry.rung == rung)
                    .copied()
                    .unwrap_or(StorageRungReclaim {
                        rung,
                        bytes: 0,
                        count: 0,
                    })
            };
            let total = pressure
                .reclaimed_by_rung
                .iter()
                .fold(0_u64, |sum, entry| sum.saturating_add(entry.bytes));
            let retired = by_rung(StorageReclaimRung::RetiredCells);
            let retired_homes = by_rung(StorageReclaimRung::RetiredHomes);
            if executor.health.role == MachineRole::ServicesOnly {
                let gave = [
                    ("retired executor homes", StorageReclaimRung::RetiredHomes),
                    ("retired trees", StorageReclaimRung::RetiredTrees),
                    ("catalog staging", StorageReclaimRung::CatalogStaging),
                    ("managed caches", StorageReclaimRung::ManagedCaches),
                    ("quarantine targets", StorageReclaimRung::QuarantineTargets),
                    ("resident scratch", StorageReclaimRung::IdleCellScratch),
                    ("idle targets", StorageReclaimRung::IdleTargets),
                    ("retired cells", StorageReclaimRung::RetiredCells),
                ]
                .into_iter()
                .map(|(label, rung)| (label, by_rung(rung).bytes))
                .filter(|(_, size)| *size > 0)
                .map(|(label, size)| format!("{label} {}", bytes(size)))
                .collect::<Vec<_>>();
                out.push_str(&format!(
                    "- Last pressure pass {}: band {:?}, asked {}, reclaimed {}{} — {:?}\n",
                    age(captured.saturating_sub(pressure.at_unix_ms)),
                    pressure.band,
                    bytes(pressure.target_bytes),
                    bytes(total),
                    if gave.is_empty() {
                        String::new()
                    } else {
                        format!(" ({})", gave.join(" · "))
                    },
                    pressure.outcome,
                ));
            } else {
                out.push_str(&format!(
                "- Last pressure pass {}: band {:?}, asked {}, reclaimed {} ({}retired trees {} · catalog staging {} · managed caches {} · quarantine targets {} · idle cell scratch {} · idle targets {} · {} cells retired {}) — {:?}{}\n",
                age(captured.saturating_sub(pressure.at_unix_ms)),
                pressure.band,
                bytes(pressure.target_bytes),
                bytes(total),
                if retired_homes.bytes > 0 {
                    format!("retired executor homes {} · ", bytes(retired_homes.bytes))
                } else {
                    String::new()
                },
                bytes(by_rung(StorageReclaimRung::RetiredTrees).bytes),
                bytes(by_rung(StorageReclaimRung::CatalogStaging).bytes),
                bytes(by_rung(StorageReclaimRung::ManagedCaches).bytes),
                bytes(by_rung(StorageReclaimRung::QuarantineTargets).bytes),
                bytes(by_rung(StorageReclaimRung::IdleCellScratch).bytes),
                bytes(by_rung(StorageReclaimRung::IdleTargets).bytes),
                retired.count,
                bytes(retired.bytes),
                pressure.outcome,
                pressure
                    .rearm_below_free_bytes
                    .map(|rearm| format!(
                        "; {} held by policy; next pressure pass when free < {}{} or after the housekeeping interval",
                        bytes(pressure.held_bytes),
                        bytes(rearm),
                        if leased_cells(pressure).is_some() {
                            ", when enough of the space in cells in use goes idle,"
                        } else {
                            ""
                        }
                    ))
                    .unwrap_or_default()
            ));
            }
            if let cairn_common::executor_protocol::StoragePressureCause::WriteSaturation {
                device,
                arm,
                busy_permille,
                write_bytes_per_sec,
                mean_write_ms,
                full_avg60_millis,
            } = &pressure.cause
            {
                let figures = [
                    full_avg60_millis
                        .map(|millis| format!("{:.1}% full avg60", f64::from(millis) / 10.0)),
                    busy_permille.map(|busy| format!("{}% busy", busy / 10)),
                    write_bytes_per_sec.map(|rate| format!("{} MB/s written", rate / 1_000_000)),
                    mean_write_ms.map(|mean| format!("mean write {}", refresh_duration(mean))),
                ]
                .into_iter()
                .flatten()
                .collect::<Vec<_>>()
                .join(", ");
                out.push_str(&format!(
                    "- Pressure cause: the build volume {} is write-saturated ({} arm: {figures}); the pass reclaimed toward a fifth of the volume free, above the byte lines\n",
                    device_name(device),
                    arm.label(),
                ));
            }
            for withheld in &pressure.withheld {
                out.push_str(&format!("- Not reclaimed: {}\n", withheld_line(withheld)));
            }
            if let Some(lever) = next_action_line(pressure) {
                out.push_str(&lever);
            }
            for skip in &pressure.occupied_skips {
                out.push_str(&format!(
                    "- Skipped: `{}` {}\n",
                    skip.path,
                    occupied_skip_reason(skip)
                ));
            }
        }
        None if disk.pressure_free_bytes > 0 => {
            out.push_str("- Last pressure pass: none since this executor started\n")
        }
        None => {}
    }
    if !disk.quarantine_targets_stripped.is_empty() {
        out.push_str("- Quarantine build output stripped under pressure:\n");
        for strip in &disk.quarantine_targets_stripped {
            out.push_str(&format!(
                "  - `{}` {} {}{}\n",
                strip.path,
                bytes(strip.bytes),
                age(captured.saturating_sub(strip.at_unix_ms)),
                not_consulted_clause(strip)
            ));
        }
    }
    if let Some(lineage) = &disk.occupancy_lineage {
        out.push_str(&occupancy_lineage_line(lineage));
    }
    out
}

fn withheld_bytes(
    pressure: &StoragePressureReport,
    reason: StorageWithheldReason,
) -> Option<&StorageWithheld> {
    pressure
        .withheld
        .iter()
        .find(|withheld| withheld.reason == reason && (withheld.bytes > 0 || withheld.unmeasured))
}

fn leased_cells(pressure: &StoragePressureReport) -> Option<&StorageWithheld> {
    withheld_bytes(pressure, StorageWithheldReason::LeasedCells)
}

fn lower_bound(withheld: &StorageWithheld) -> String {
    if withheld.unmeasured {
        format!("at least {}", bytes(withheld.bytes))
    } else {
        bytes(withheld.bytes)
    }
}

fn next_action_line(pressure: &StoragePressureReport) -> Option<String> {
    if pressure.outcome != StoragePressureOutcome::Unrelieved {
        return None;
    }
    let caches =
        withheld_bytes(pressure, StorageWithheldReason::CachesOwnerRetained).map(|caches| {
            format!(
                "{} in external caches (CI targets, the asset cache, the sccache store)",
                lower_bound(caches)
            )
        });
    match (leased_cells(pressure), caches) {
        (Some(_), Some(caches)) => Some(format!(
            "- Next action: the operator can trim {caches}, which the executor never deletes; the executor also runs another pass early if enough of the space in cells in use goes idle\n"
        )),
        (Some(_), None) => Some(
            "- Next action: none for the operator here; the executor also runs another pass early if enough of the space in cells in use goes idle\n"
                .to_string(),
        ),
        (None, Some(caches)) => Some(format!(
            "- Next action: {caches} is the lever left; the executor never deletes them, so trimming them is the operator's\n"
        )),
        (None, None) => None,
    }
}

fn withheld_line(withheld: &StorageWithheld) -> String {
    let count = |one: &str, many: &str| {
        format!(
            "{} {}",
            withheld.count,
            if withheld.count == 1 { one } else { many }
        )
    };
    let size = if withheld.unmeasured {
        "an unmeasured amount".to_string()
    } else {
        bytes(withheld.bytes)
    };
    match withheld.reason {
        StorageWithheldReason::ForensicWindow => format!(
            "{size} in {} inside the forensic window; released when the window expires",
            count("quarantine", "quarantines")
        ),
        StorageWithheldReason::FencedCells => format!(
            "{size} in {} fenced behind processes from an ended epoch, which the executor will not signal because nothing proves it launched them; released when they exit, so ending them is the operator's (each cell's Quarantine line under Pool slots names them)",
            count("cell", "cells")
        ),
        StorageWithheldReason::LeasedCells => format!(
            "{} in {} in use when the pass reached build output; released when their work ends",
            lower_bound(withheld),
            count("cell", "cells")
        ),
        StorageWithheldReason::CachesInUse => format!(
            "{size} in {} in use (written in the last ten minutes, or held by a build, a reader, or a publication); released when that use ends",
            count("managed cache", "managed caches")
        ),
        StorageWithheldReason::CachesKept => format!(
            "{size} in {} the pass did not take (its ask was met first, or the pressure band's floor kept them); the critical band reaches below the floor",
            count("managed cache", "managed caches")
        ),
        StorageWithheldReason::CachesOwnerRetained => format!(
            "{size} in {} whose writers keep their own retention (CI targets, the asset cache, the sccache store), {}; the executor accounts them but never deletes them, so trimming them is their owner's or the operator's",
            count("managed cache root", "managed cache roots"),
            if withheld.unmeasured {
                "not yet sized by an accounting walk"
            } else {
                "as of the last accounting walk"
            }
        ),
    }
}

fn occupied_skip_reason(skip: &OccupiedTreeSkip) -> String {
    let who = |pid: u32| match (&skip.process, &skip.executable) {
        (Some(name), Some(executable)) => format!("pid {pid} ({name}, {executable})"),
        (Some(name), None) => format!("pid {pid} ({name})"),
        (None, Some(executable)) => format!("pid {pid} ({executable})"),
        (None, None) => format!("pid {pid}"),
    };
    let held = skip.held_path.as_deref().unwrap_or("inside it");
    match (skip.rule, skip.pid) {
        (Some(OccupancyRule::Cwd), Some(pid)) => format!(
            "occupied by {}: working directory inside it; released when it leaves or exits",
            who(pid)
        ),
        (Some(OccupancyRule::Executable), Some(pid)) => format!(
            "occupied by {}: running executable {held}; released when it exits",
            who(pid)
        ),
        (Some(OccupancyRule::OpenFile), Some(pid)) => format!(
            "occupied by {}: open file {held}; released when it closes or exits",
            who(pid)
        ),
        (Some(OccupancyRule::WithheldInLineage), Some(pid)) => format!(
            "occupancy unknown: {} withholds its descriptors and runs in the executor's own {}; released when it exits",
            who(pid),
            skip.container.as_deref().unwrap_or("lineage")
        ),
        (Some(OccupancyRule::WithheldContainerUnreadable), Some(pid)) => format!(
            "occupancy unknown: {} withholds its descriptors and its lineage container could not be read; released when it exits",
            who(pid)
        ),
        (Some(OccupancyRule::LineageUnknown), Some(pid)) => format!(
            "occupancy unknown: {} withholds its descriptors and the executor's own lineage could not be read; released when it exits or the executor can read its lineage",
            who(pid)
        ),
        (Some(OccupancyRule::ReadFailed), Some(pid)) => format!(
            "occupancy unknown: the holdings of {} could not be read; released when it exits",
            who(pid)
        ),
        (Some(OccupancyRule::ProcessTableUnreadable), _) => {
            "occupancy unknown: the process table could not be read; released when it can be"
                .into()
        }
        (Some(OccupancyRule::PlatformUnsupported), _) => {
            "occupancy unknown: this platform cannot say which processes hold files, so this rung never strips here"
                .into()
        }
        (None, Some(pid)) if !skip.unknown => format!("occupied by pid {pid}"),
        (None, Some(pid)) => format!("occupancy unknown: pid {pid}'s holdings could not be read"),
        _ => "occupancy unknown".into(),
    }
}

fn not_consulted_clause(strip: &QuarantineTargetStrip) -> String {
    if strip.withheld_outside_lineage.is_empty() {
        return String::new();
    }
    let named = strip
        .withheld_outside_lineage
        .iter()
        .map(|process| {
            let name = process
                .name
                .as_deref()
                .map(|name| format!(" {name}"))
                .unwrap_or_default();
            match &process.executable {
                Some(executable) => {
                    format!(
                        "pid {}{name} ({executable}, {})",
                        process.pid, process.container
                    )
                }
                None => format!("pid {}{name} ({})", process.pid, process.container),
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    let more = match strip.withheld_outside_lineage_truncated {
        0 => String::new(),
        more => format!(" and {more} more"),
    };
    format!(
        "; not consulted: {named}{more}, withheld by the kernel, and outside the executor's lineage or in another cell's command cgroup"
    )
}

fn occupancy_lineage_line(lineage: &OccupancyLineageReport) -> String {
    if let Some(why) = &lineage.unknown {
        return format!(
            "- Occupancy lineage: unknown ({why}); any process whose holdings the kernel withholds makes a quarantine's occupancy unknown\n"
        );
    }
    let earlier = lineage
        .containers
        .iter()
        .filter(|container| Some(*container) != lineage.current.as_ref())
        .map(String::as_str)
        .collect::<Vec<_>>();
    let current = lineage.current.as_deref().unwrap_or("unread");
    let earlier = if earlier.is_empty() {
        String::new()
    } else {
        format!("; earlier launches this boot: {}", earlier.join(", "))
    };
    format!(
        "- Occupancy lineage: {current}{earlier} (a withheld process outside these is not consulted; inside them it makes occupancy unknown)\n"
    )
}
