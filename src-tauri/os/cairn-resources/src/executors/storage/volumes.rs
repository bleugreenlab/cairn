use cairn_common::executor_protocol::{ExecutorInspection, StallInstrument};
use cairn_common::wire_vocabulary::Measurement;

use super::holdings::{render_former_build_roots, render_holdings};
use crate::executors::text::{age, bytes, reading, refresh_duration};

pub(super) fn render_storage(executor: &ExecutorInspection) -> String {
    let health = &executor.health;
    let disk = &health.disk;
    let machine = &health.machine;
    let captured = executor.captured_at_unix_ms;
    let mut out = String::from("## Storage\n");
    let line_source = |fraction: Option<u32>| match fraction {
        Some(permille) => format!(" ({}% of volume)", permille / 10),
        None => String::new(),
    };
    let thresholds = if disk.pressure_free_bytes > 0 {
        format!(
            " (pressure line {}{}, critical {}{}, admission floor {})",
            bytes(disk.pressure_free_bytes),
            line_source(disk.pressure_line_fraction_permille),
            bytes(disk.critical_free_bytes),
            line_source(disk.critical_line_fraction_permille),
            bytes(disk.watermark_bytes)
        )
    } else {
        " (thresholds not reported by this executor)".to_string()
    };
    let free_of = |volume: &cairn_common::executor_protocol::MachineVolume| {
        format!(
            "{} free of {}{}, {}",
            bytes(volume.free_bytes),
            bytes(volume.total_bytes),
            percent_full(volume)
                .map(|full| format!(", {full}% full"))
                .unwrap_or_default(),
            inode_text(volume)
        )
    };
    let build_present = health
        .build_volume
        .as_ref()
        .is_some_and(|report| !report.is_absent());
    if let Some(report) = &health.build_volume {
        out.push_str(&build_root_line(
            report,
            machine.build_volume.as_ref(),
            captured,
            &format!("{:?}{thresholds}", disk.status),
        ));
        if let (true, Some(accounting), Some(volume)) = (
            build_present,
            &machine.build_disk_accounting,
            &machine.build_volume,
        ) {
            render_holdings(
                &mut out,
                "on the build volume",
                accounting,
                volume,
                None,
                false,
                captured,
            );
        }
    }
    if build_present {
        out.push_str(&format!(
            "- Volume: {} — the home: the runner, its database and the machine authority; every admission still needs its {} floor\n",
            reading(&machine.volume, captured, free_of),
            bytes(disk.watermark_bytes),
        ));
    } else {
        out.push_str(&format!(
            "- Volume: {} — {:?}{thresholds}\n",
            reading(&machine.volume, captured, free_of),
            disk.status,
        ));
    }
    if let Some(host_temp) = &machine.host_temp {
        out.push_str(&host_temp_line(host_temp, captured));
    }
    out.push_str(&storage_guard_lines(
        machine.storage_guard.as_ref(),
        captured,
    ));
    out.push_str(&device_line(
        disk.device.as_ref(),
        &health.host.io_pressure,
        captured,
    ));
    if let Some(recommendation) = write_saturation_recommendation(health, captured) {
        out.push_str(&format!("- Recommendation: {}\n", recommendation.text));
    }
    render_holdings(
        &mut out,
        "",
        &machine.disk_accounting,
        &machine.volume,
        machine.restored_holdings.as_ref(),
        !machine.former_build_roots.is_empty(),
        captured,
    );
    render_former_build_roots(&mut out, &machine.former_build_roots, captured);
    out
}

fn inode_text(volume: &cairn_common::executor_protocol::MachineVolume) -> String {
    use cairn_common::executor_protocol::describe_count;
    match (volume.free_inodes, volume.total_inodes, volume.inode_line()) {
        (Some(free), Some(total), Some(line)) => format!(
            "inodes {} free of {} (floor {}){}",
            describe_count(free),
            describe_count(total),
            describe_count(line),
            if free < line { ", UNDER ITS LINE" } else { "" }
        ),
        _ => "inodes not limited".to_string(),
    }
}

pub(super) fn inode_verdict_reason(
    status: cairn_common::executor_protocol::DiskHealthStatus,
    machine: &cairn_common::executor_protocol::MachineTelemetry,
) -> String {
    use cairn_common::executor_protocol::{describe_count, DiskHealthStatus};
    if !matches!(status, DiskHealthStatus::Pressured | DiskHealthStatus::Full) {
        return String::new();
    }
    let volumes = match machine.build_volume.as_ref() {
        Some(build) => vec![
            ("build volume", build.value()),
            ("home volume", machine.volume.value()),
        ],
        None => vec![("volume", machine.volume.value())],
    };
    volumes
        .into_iter()
        .find_map(|(name, volume)| {
            let (free, line) = volume?.inodes_short()?;
            Some(format!(
                " ({name} under its inode line: {} free, floor {})",
                describe_count(free),
                describe_count(line)
            ))
        })
        .unwrap_or_default()
}

fn host_temp_line(
    measurement: &Measurement<cairn_common::executor_protocol::HostTempVolume>,
    captured: u64,
) -> String {
    use cairn_common::executor_protocol::{describe_count, FREE_DISK_WATERMARK_BYTES};
    let Some(temp) = measurement.value() else {
        return format!(
            "- Host temp: {}\n",
            reading(measurement, captured, |_| String::new())
        );
    };
    let identity = match &temp.filesystem {
        Some(filesystem) => format!("{} ({filesystem} {})", temp.path, bytes(temp.total_bytes)),
        None => format!("{} ({})", temp.path, bytes(temp.total_bytes)),
    };
    const UNATTRIBUTED: &str = "Its holders are unattributed: fenced Cairn work can write here beside the host's other users.";
    let volume = temp.volume();
    match (
        volume.free_inodes,
        volume.total_inodes,
        volume.inodes_short(),
    ) {
        (Some(0), Some(total), _) => {
            return format!(
                "- Host temp: {identity} is out of inodes: 0 free of {}. {UNATTRIBUTED}\n",
                describe_count(total)
            );
        }
        (Some(free), Some(total), Some(_)) => {
            return format!(
                "- Host temp: {identity} is nearly out of inodes: {} free of {}. {UNATTRIBUTED}\n",
                describe_count(free),
                describe_count(total)
            );
        }
        _ => {}
    }
    if temp.free_bytes < FREE_DISK_WATERMARK_BYTES {
        return format!(
            "- Host temp: {identity} is nearly out of space: {} free. {UNATTRIBUTED}\n",
            bytes(temp.free_bytes)
        );
    }
    format!(
        "- Host temp: {identity}: {} — the host's shared temp; fenced Cairn work can write here and its holders are unattributed\n",
        reading(measurement, captured, |temp| format!(
            "{} free, {}",
            bytes(temp.free_bytes),
            inode_text(&temp.volume())
        ))
    )
}

fn storage_guard_lines(
    report: Option<&cairn_common::executor_protocol::StorageGuardReport>,
    captured: u64,
) -> String {
    use cairn_common::executor_protocol::GuardAdmission;
    let Some(report) = report else {
        return "- Storage guard: not reported by this executor\n".into();
    };
    let idle = report.registrations == 0;
    let mut out = if idle {
        format!(
            "- Storage guard: idle — samples every {} only while work is registered, so these are its last readings\n",
            refresh_duration(report.sample_period_ms)
        )
    } else {
        format!(
            "- Storage guard: {} registration{}, sampling every {}; a reading older than {} holds admission\n",
            report.registrations,
            if report.registrations == 1 { "" } else { "s" },
            refresh_duration(report.sample_period_ms),
            refresh_duration(report.freshness_ms)
        )
    };
    let lag = captured.saturating_sub(report.observed_at_unix_ms);
    match (&report.inventory_error, report.inventory_age_ms) {
        (Some(error), _) => out.push_str(&format!("  - Volume inventory failed: {error}\n")),
        (None, None) => out.push_str("  - Volume inventory: not yet taken\n"),
        _ => {}
    }
    if report.volumes.is_empty() {
        out.push_str("  - No volume sampled yet\n");
    }
    for volume in &report.volumes {
        let mut roots = volume.roots.join(", ");
        if volume.roots_omitted > 0 {
            roots.push_str(&format!(" and {} more", volume.roots_omitted));
        }
        let admission = match volume.admission {
            GuardAdmission::Open => "admission open",
            GuardAdmission::Closed => "admission CLOSED",
            GuardAdmission::Unknown if idle => "no fresh sample; admission takes one first",
            GuardAdmission::Unknown => "admission held: no fresh sample",
        };
        let space = match (volume.free_bytes, volume.total_bytes) {
            (Some(free), Some(total)) => format!("{} free of {}", bytes(free), bytes(total)),
            _ => "free space not sampled".into(),
        };
        let floor = volume
            .threshold_bytes
            .map(|floor| {
                format!(
                    ", floor {}{}",
                    bytes(floor),
                    volume
                        .resume_bytes
                        .map(|resume| format!(" (reopens at {})", bytes(resume)))
                        .unwrap_or_default()
                )
            })
            .unwrap_or_default();
        let reserved = if volume.reserved_bytes > 0 {
            format!(", {} reserved", bytes(volume.reserved_bytes))
        } else {
            String::new()
        };
        let sample = match volume.sample_age_ms {
            Some(sample_age) => format!(
                "sampled {}{}{}",
                age(sample_age.saturating_add(lag)),
                volume
                    .sample_gap_ms
                    .map(|gap| format!(", gap {}", refresh_duration(gap)))
                    .unwrap_or_default(),
                volume
                    .scheduling_delay_ms
                    .filter(|delay| *delay > 0)
                    .map(|delay| format!(", {} late", refresh_duration(delay)))
                    .unwrap_or_default()
            ),
            None => "never sampled".into(),
        };
        let error = volume
            .error
            .as_ref()
            .map(|error| format!("; last probe failed: {error}"))
            .unwrap_or_default();
        out.push_str(&format!(
            "  - {roots}: {admission}; {space}{floor}{reserved}; {sample}{error}\n"
        ));
    }
    out
}

fn percent_full(volume: &cairn_common::executor_protocol::MachineVolume) -> Option<u64> {
    (volume.total_bytes > 0).then(|| {
        (u128::from(volume.total_bytes.saturating_sub(volume.free_bytes)) * 100
            / u128::from(volume.total_bytes)) as u64
    })
}

pub(in crate::executors) fn device_load_text(
    load: &cairn_common::executor_protocol::DeviceLoad,
) -> String {
    let mean = if load.stalled {
        format!(
            "stalled: nothing completed in {} while busy throughout",
            refresh_duration(load.window_ms)
        )
    } else {
        match load.mean_write_ms {
            Some(mean) => format!("mean write {}", refresh_duration(mean)),
            None => "no writes completed".to_string(),
        }
    };
    format!(
        "{}% busy, {} MB/s written, {mean} ({} window)",
        load.busy_permille / 10,
        load.write_bytes_per_sec / 1_000_000,
        refresh_duration(load.window_ms)
    )
}

pub(super) fn device_name(device: &cairn_common::executor_protocol::VolumeDevice) -> String {
    match &device.model {
        Some(model) => format!("{} ({model})", device.name),
        None => device.name.clone(),
    }
}

fn device_line(
    device: Option<&cairn_common::executor_protocol::VolumeDevice>,
    io: &Measurement<cairn_common::executor_protocol::IoPressure>,
    captured: u64,
) -> String {
    let Some(device) = device else {
        return "- Device: unmeasured — the build volume's block device was not resolved (off Linux, or an unreadable mount table); its write instrument cannot engage\n".to_string();
    };
    let rotation = match device.rotational {
        Some(true) => "rotational",
        Some(false) => "non-rotational",
        None => "rotation unknown",
    };
    let identity = [
        Some(device.name.clone()),
        device.model.clone(),
        Some(device.transport.label().to_string()),
        Some(rotation.to_string()),
    ]
    .into_iter()
    .flatten()
    .collect::<Vec<_>>()
    .join(", ");
    let load = match io
        .value()
        .and_then(|pressure| pressure.build_device.as_ref())
    {
        Some(load) => format!(
            "{}, measured {}",
            device_load_text(load),
            age(io.age_ms(captured))
        ),
        None => "load not yet measured".to_string(),
    };
    format!("- Device: {identity}; {load}\n")
}

const WRITE_SATURATION_RECOMMENDATION_WINDOW_MS: u64 = 24 * 60 * 60 * 1_000;

pub(in crate::executors) struct WriteSaturationRecommendation {
    pub(in crate::executors) flag: String,
    pub(in crate::executors) text: String,
}

pub(in crate::executors) fn write_saturation_recommendation(
    health: &cairn_common::executor_protocol::ExecutorHealthSnapshot,
    captured: u64,
) -> Option<WriteSaturationRecommendation> {
    use cairn_common::executor_protocol::StoragePressureCause;
    let device = health.disk.device.as_ref()?;
    if device.rotational != Some(false) {
        return None;
    }
    let recently = health
        .host
        .disk_write_arms
        .last_pressured_unix_ms
        .is_some_and(|at| captured.saturating_sub(at) <= WRITE_SATURATION_RECOMMENDATION_WINDOW_MS);
    let cause = health
        .disk
        .pressure
        .as_ref()
        .map(|pass| &pass.cause)
        .filter(|cause| matches!(cause, StoragePressureCause::WriteSaturation { .. }));
    if !recently && cause.is_none() {
        return None;
    }
    let volume = health
        .machine
        .build_volume
        .as_ref()
        .and_then(|volume| volume.value())
        .or_else(|| health.machine.volume.value());
    let full = volume.and_then(percent_full);
    let live = health
        .host
        .io_pressure
        .value()
        .and_then(|pressure| pressure.build_device.clone());
    let (busy, rate) = match (&live, cause) {
        (Some(load), _) if load.busy_permille > 0 => {
            (Some(load.busy_permille), Some(load.write_bytes_per_sec))
        }
        (
            _,
            Some(StoragePressureCause::WriteSaturation {
                busy_permille,
                write_bytes_per_sec,
                ..
            }),
        ) => (*busy_permille, *write_bytes_per_sec),
        _ => (None, None),
    };
    let load = match (rate, busy) {
        (Some(rate), Some(busy)) => format!(
            " ({} MB/s sustained at {}% busy)",
            rate / 1_000_000,
            busy / 10
        ),
        _ => String::new(),
    };
    let fullness = full
        .map(|full| format!(" at {full}% full"))
        .unwrap_or_default();
    Some(WriteSaturationRecommendation {
        flag: match full {
            Some(full) => format!("{}, {full}% full", device.name),
            None => device.name.clone(),
        },
        text: format!(
            "the build volume {} {} write-saturated{fullness}{load}. Consumer drives with a shrinking SLC cache (QLC) collapse like this near full: keep this volume under about 80% full, or move the build root to a TLC or enterprise device.",
            device_name(device),
            if health
                .host
                .stall(StallInstrument::DiskWrite)
                .holds(captured)
            {
                "is"
            } else {
                "was recently"
            },
        ),
    })
}

fn build_root_line(
    report: &cairn_common::executor_protocol::BuildVolumeReport,
    volume: Option<&Measurement<cairn_common::executor_protocol::MachineVolume>>,
    captured: u64,
    verdict: &str,
) -> String {
    use cairn_common::executor_protocol::BuildVolumeState;
    let since = age(captured.saturating_sub(report.since_unix_ms));
    match &report.state {
        BuildVolumeState::Present { mount_point } => {
            let free = volume.map_or_else(
                || "free space not reported".to_string(),
                |volume| {
                    reading(volume, captured, |volume| {
                        format!(
                            "{} free of {}, {}",
                            bytes(volume.free_bytes),
                            bytes(volume.total_bytes),
                            inode_text(volume)
                        )
                    })
                },
            );
            let returned = if report.readopted_cells > 0 {
                format!(
                    "; {} held cells adopted again when it last returned",
                    report.readopted_cells
                )
            } else {
                String::new()
            };
            format!(
                "- Build root: {} — present on volume {}: {free} — {verdict}{returned}\n",
                report.root,
                mount_point
                    .as_deref()
                    .unwrap_or("(mount point not reported)"),
            )
        }
        BuildVolumeState::Absent { reason } => format!(
            "- Build root: {} — ABSENT for {since}: {reason}; this machine accepts no work that needs a cell until it returns; {} cells suspended\n",
            report.root,
            report.suspended_cells.len(),
        ),
    }
}
