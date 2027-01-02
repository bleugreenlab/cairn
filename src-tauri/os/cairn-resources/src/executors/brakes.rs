use cairn_common::executor_protocol::{
    CpuArm, DiskWriteArm, ExecutorRuntimePolicy, HostHealth, LoweredCpu, LoweredWaitHold,
    StallBlindness, StallGauge, StallInstrument, StallInstrumentHealth, StallInstrumentPolicy,
    StallInstrumentState, MACHINE_SAMPLE_BLIND_AFTER_MS,
};
use cairn_common::wire_vocabulary::{Measurement, MeasurementReading};

use super::storage::volumes::device_load_text;
use super::text::{age, reading, refresh_duration};

// WHY: Blindness is judged against the clock, not read off the reported state: the state only
// advances when the sampler runs, and a sampler that has stopped cannot report that it stopped.
pub(super) fn stall_brake_summary(
    gauge: StallGauge,
    health: &StallInstrumentHealth,
    blindness: Option<StallBlindness>,
    policy: StallInstrumentPolicy,
    captured_at_unix_ms: u64,
) -> String {
    let held = if gauge.instrument() == StallInstrument::DiskWrite {
        "compile-class"
    } else {
        "non-interactive"
    };
    let Some(measured_at) = health.measured_at_unix_ms else {
        return match gauge {
            StallGauge::DiskWrite(DiskWriteArm::Latency) => {
                "unmeasured — this arm reads a non-rotational build device only".to_string()
            }
            StallGauge::Cpu(CpuArm::LoweredWait) => {
                "not measured on this executor — it reads lowered work on a colocated macOS executor only".to_string()
            }
            _ => "never measured on this machine — the brake cannot engage".to_string(),
        };
    };
    let age_ms = captured_at_unix_ms.saturating_sub(measured_at);
    match blindness {
        Some(StallBlindness::SamplerBlind { age_ms, .. }) => {
            return format!(
                "BLIND — last reading {}, past the {}s bound; {held} admission is held",
                age(age_ms),
                MACHINE_SAMPLE_BLIND_AFTER_MS / 1_000
            );
        }
        Some(StallBlindness::InstrumentFault {
            age_ms,
            sampler_age_ms,
            ..
        }) => {
            return format!(
                "FAULT — last reading {}, past the {}s bound, while the machine sampler is current (CPU measured {}); this instrument is broken, not the machine, and does not hold admission",
                age(age_ms),
                MACHINE_SAMPLE_BLIND_AFTER_MS / 1_000,
                age(sampler_age_ms)
            );
        }
        None => {}
    }
    let percent = |value: f64| match gauge {
        StallGauge::Memory | StallGauge::DiskWrite(DiskWriteArm::Stall) => {
            format!("{:.1}%", value * 100.0)
        }
        StallGauge::Cpu(_) => format!("{:.0}%", value * 100.0),
        StallGauge::DiskWrite(DiskWriteArm::Latency) => format!("{value:.0} ms"),
    };
    let reading = match (health.reading, gauge) {
        (Some(value), StallGauge::Cpu(CpuArm::Utilization)) => percent(value),
        (Some(value), StallGauge::Cpu(CpuArm::LoweredWait)) => {
            format!("{} of lowered demand waiting", percent(value))
        }
        (Some(value), StallGauge::Memory) => format!("{} full (avg10)", percent(value)),
        (Some(value), StallGauge::DiskWrite(DiskWriteArm::Stall)) => {
            format!("{} full (avg60)", percent(value))
        }
        (Some(value), StallGauge::DiskWrite(DiskWriteArm::Latency)) => {
            format!("{} mean write", percent(value))
        }
        (None, _) => "unreported".to_string(),
    };
    let seconds = |ms: u64| format!("{} s", ms / 1_000);
    let entry = format!(
        "enters ≥{} for {}",
        percent(policy.entry),
        seconds(policy.entry_window_ms)
    );
    let clear = format!(
        "clears ≤{} for {}",
        percent(policy.clear),
        seconds(policy.clear_window_ms)
    );
    match health.state {
        StallInstrumentState::Pressured => {
            let verb = match gauge {
                StallGauge::Cpu(_) => "pressured",
                StallGauge::Memory | StallGauge::DiskWrite(DiskWriteArm::Stall) => "stalled",
                StallGauge::DiskWrite(DiskWriteArm::Latency) => "slow",
            };
            let since = health
                .state_since_unix_ms
                .map(|since| format!(" for {}", age(captured_at_unix_ms.saturating_sub(since))))
                .unwrap_or_default();
            format!(
                "{verb} at {reading}{since} — holding new {held} work (measured {}; {entry}, {clear})",
                age(age_ms)
            )
        }
        _ => format!("accepting at {reading} (measured {}; {entry})", age(age_ms)),
    }
}

pub(super) fn outside_cpu_text(value: &str) -> String {
    value
        .chars()
        .take(200)
        .map(|character| match character {
            '`' => '\'',
            character if character.is_control() => ' ',
            character => character,
        })
        .collect()
}

pub(super) fn render_outside_cpu(
    outside: &Measurement<cairn_common::executor_protocol::OutsideCpu>,
    cpu: &Measurement<cairn_common::executor_protocol::CpuPressure>,
    captured_at_unix_ms: u64,
) -> String {
    match &outside.reading {
        MeasurementReading::Unavailable { reason, detail } => {
            let detail = detail
                .as_deref()
                .map(|detail| format!(" ({detail})"))
                .unwrap_or_default();
            format!("unreadable: {}{detail}", reason.describe())
        }
        MeasurementReading::Measured { value } => {
            let mut out = format!(
                "{:.1} cores ({:.1} user, {:.1} system) over {:.1}s; measured {}",
                value.total_cores,
                value.user_cores,
                value.system_cores,
                value.window_ms as f64 / 1_000.0,
                age(captured_at_unix_ms.saturating_sub(outside.measured_at_unix_ms)),
            );
            if cpu
                .measured_at_unix_ms
                .abs_diff(outside.measured_at_unix_ms)
                <= value.window_ms
            {
                if let Some(cpu) = cpu.value() {
                    let residual = cpu.utilization * cpu.logical_cores as f64
                        - value.cairn_cores
                        - value.total_cores;
                    if residual.is_finite() {
                        out.push_str(&format!(
                            "; ~{:.1} host cores unattributed (other accounts/kernel, exited processes or window timing)",
                            residual.max(0.0),
                        ));
                    }
                }
            }
            if let Some(pid) = value.runner_pid {
                out.push_str(&format!(
                    "; runner descendants (runner pid {pid}): {} processes, {:.1} cores",
                    value.runner_processes, value.runner_cores,
                ));
            }
            if value.unreadable_processes > 0 || value.enumeration_incomplete {
                out.push_str(&format!(
                    "; partial: {} processes unreadable{}",
                    value.unreadable_processes,
                    if value.enumeration_incomplete {
                        ", process enumeration incomplete"
                    } else {
                        ""
                    },
                ));
            }
            out.push_str(". Readable processes only, not host CPU minus Cairn: other accounts and kernel work may be missing. Processes that exited inside the window are not counted; newly observed processes need a baseline; threads are attributed to their process.\n");
            for process in &value.top {
                let nice = process
                    .nice
                    .map(|nice| nice.to_string())
                    .unwrap_or_else(|| "unreadable".into());
                let qos = process
                    .qos
                    .as_deref()
                    .map(|qos| format!(", QoS {qos}"))
                    .unwrap_or_default();
                let argv = process
                    .argv
                    .as_deref()
                    .map(|argv| format!("; argv `{}`", outside_cpu_text(argv)))
                    .unwrap_or_default();
                let scheduling = process
                    .scheduling_class
                    .as_deref()
                    .map(|class| format!(", scheduling {class}"))
                    .unwrap_or_default();
                let gaps = if process.detail_unreadable.is_empty() {
                    String::new()
                } else {
                    format!("; unreadable: {}", process.detail_unreadable.join(", "))
                };
                out.push_str(&format!(
                    "  - `{}` (pid {}, parent {}, nice {nice}{qos}{scheduling}): {:.1} cores ({:.1} user, {:.1} system){}{argv}{gaps}\n",
                    outside_cpu_text(&process.command), process.pid, process.parent_pid,
                    process.cores, process.user_cores, process.system_cores,
                    if process.runner_child { "; runner descendant" } else { "" },
                ));
            }
            out.trim_end().to_string()
        }
    }
}

pub(super) fn render_lowered_work(
    lowered: &Measurement<LoweredCpu>,
    captured_at_unix_ms: u64,
) -> String {
    if let MeasurementReading::Unavailable {
        reason: cairn_common::wire_vocabulary::MeasurementGap::UnsupportedPlatform,
        detail: Some(detail),
    } = &lowered.reading
    {
        return format!("not measured ({detail})");
    }
    reading(lowered, captured_at_unix_ms, |lowered| {
        let (Some(running), Some(waiting), Some(share)) = (
            lowered.running_cores(),
            lowered.waiting_threads(),
            lowered.wait_share(),
        ) else {
            return "none running".to_string();
        };
        if lowered.trees == 0 {
            return "none running".to_string();
        }
        format!(
            "{running:.1} cores running, {waiting:.1} threads waiting runnable across {} {} ({:.0}% of its demand waits){}",
            lowered.trees,
            if lowered.trees == 1 { "tree" } else { "trees" },
            share * 100.0,
            lowered
                .performance_share()
                .map(|share| format!("; {:.0}% of its CPU on performance cores", share * 100.0))
                .unwrap_or_default()
        )
    })
}

pub(super) fn cpu_brake_summary(
    host: &HostHealth,
    cpu: &Measurement<cairn_common::executor_protocol::CpuPressure>,
    outside: &Measurement<cairn_common::executor_protocol::OutsideCpu>,
    policy: &ExecutorRuntimePolicy,
    captured_at_unix_ms: u64,
) -> String {
    let arms = host.cpu_arms();
    let combined = arms.combined();
    let blindness = arms.blindness(captured_at_unix_ms);
    let utilization = StallGauge::Cpu(CpuArm::Utilization);
    let attribution = if arms.holding_arm(captured_at_unix_ms) == Some(CpuArm::Utilization) {
        cairn_common::executor_protocol::describe_cpu_attribution(cpu, outside, captured_at_unix_ms)
            .map(|detail| format!("; {detail}"))
            .unwrap_or_default()
    } else {
        String::new()
    };
    let utilization_line = stall_brake_summary(
        utilization,
        &arms.utilization,
        blindness.filter(|blind| blind.holds()),
        policy.stall_policy(utilization),
        captured_at_unix_ms,
    );
    if arms.lowered_wait.state == StallInstrumentState::Unknown {
        let summary = stall_brake_summary(
            utilization,
            &combined,
            blindness,
            policy.stall_policy(utilization),
            captured_at_unix_ms,
        );
        return format!("{summary}{attribution}");
    }
    let lowered_wait = StallGauge::Cpu(CpuArm::LoweredWait);
    let wait_line = stall_brake_summary(
        lowered_wait,
        &arms.lowered_wait,
        blindness.filter(|blind| !blind.holds()),
        policy.stall_policy(lowered_wait),
        captured_at_unix_ms,
    );
    let holding = arms.holding_arm(captured_at_unix_ms);
    let head = match blindness {
        Some(StallBlindness::SamplerBlind { .. }) => {
            "BLIND — the machine sampler has stopped; non-interactive admission is held".to_string()
        }
        _ if holding.is_some() => {
            let reason = (holding == Some(CpuArm::LoweredWait))
                .then(|| {
                    LoweredWaitHold::of(
                        arms.lowered_wait.reading.unwrap_or(0.0),
                        host.lowered_cpu.value(),
                        cpu.value(),
                        policy.stall_policy(lowered_wait),
                    )
                })
                .map(|hold| format!(": {}", hold.describe()))
                .unwrap_or_default();
            format!(
                "pressured{} — holding new non-interactive work{reason}",
                holding
                    .map(|arm| format!(" ({} arm)", arm.label()))
                    .unwrap_or_default()
            )
        }
        Some(StallBlindness::InstrumentFault { .. }) => {
            "accepting (lowered-wait arm stopped reading — not holding)".to_string()
        }
        _ => "accepting".to_string(),
    };
    format!(
        "{head}{attribution}\n  - Utilisation arm: {utilization_line}\n  - Lowered-wait arm: {wait_line}"
    )
}

pub(super) fn disk_write_brake_summary(
    host: &HostHealth,
    policy: &ExecutorRuntimePolicy,
    captured_at_unix_ms: u64,
) -> String {
    let arms = &host.disk_write_arms;
    let classify = |health: &StallInstrumentHealth| {
        StallBlindness::classify(
            StallInstrument::DiskWrite,
            health,
            &host.cpu_admission,
            captured_at_unix_ms,
        )
    };
    let instrument = host
        .stall_blindness(captured_at_unix_ms)
        .into_iter()
        .find(|blindness| blindness.instrument() == StallInstrument::DiskWrite);
    let instrument_sampler_blind = instrument.is_some_and(StallBlindness::holds);
    let arm_line = |arm: DiskWriteArm| {
        let gauge = StallGauge::DiskWrite(arm);
        let blindness = classify(arms.arm(arm));
        if let Some(StallBlindness::SamplerBlind { age_ms, .. }) = blindness {
            if !instrument_sampler_blind {
                return format!(
                    "BLIND — last reading {}, past the {}s bound; the other arm is current, so this arm holds nothing",
                    age(age_ms),
                    MACHINE_SAMPLE_BLIND_AFTER_MS / 1_000
                );
            }
        }
        stall_brake_summary(
            gauge,
            arms.arm(arm),
            blindness,
            policy.stall_policy(gauge),
            captured_at_unix_ms,
        )
    };
    let combined = arms.combined();
    let measured_arms: Vec<DiskWriteArm> = DiskWriteArm::ALL
        .into_iter()
        .filter(|arm| arms.arm(*arm).state != StallInstrumentState::Unknown)
        .collect();
    let stopped_arms: Vec<&str> = measured_arms
        .iter()
        .filter(|arm| classify(arms.arm(**arm)).is_some())
        .map(|arm| arm.label())
        .collect();
    let head = if combined.state == StallInstrumentState::Unknown {
        "never measured on this machine (no build device resolved, or no PSI) — the brake cannot engage"
            .to_string()
    } else if instrument_sampler_blind {
        "BLIND — the machine sampler has stopped; compile-class admission is held".to_string()
    } else if instrument.is_some() && stopped_arms.len() == measured_arms.len() {
        "instrument fault — not holding; it stopped reading while the machine sampler is current"
            .to_string()
    } else if combined.holds(captured_at_unix_ms) {
        let tripped = arms
            .pressured_arm()
            .map(|arm| format!(" ({} arm)", arm.label()))
            .unwrap_or_default();
        format!(
            "pressured{tripped} — holding new compile-class work; spill-eligible work places elsewhere"
        )
    } else if stopped_arms.is_empty() {
        "accepting".to_string()
    } else {
        format!(
            "accepting ({} arm stopped reading — not holding)",
            stopped_arms.join(" and ")
        )
    };
    format!(
        "{head}\n  - Write stall arm: {}\n  - Write latency arm: {}",
        arm_line(DiskWriteArm::Stall),
        arm_line(DiskWriteArm::Latency)
    )
}

pub(super) fn render_memory_pressure(
    pressure: &cairn_common::executor_protocol::MemoryPressure,
) -> String {
    let share = |millis: u32| format!("{:.1}%", f64::from(millis) / 10.0);
    format!(
        "{} of time fully stalled (10 s), {} (60 s)",
        share(pressure.full_avg10_millis),
        share(pressure.full_avg60_millis)
    )
}

pub(super) fn render_io_pressure(pressure: &cairn_common::executor_protocol::IoPressure) -> String {
    let share = |millis: u32| format!("{:.1}%", f64::from(millis) / 10.0);
    let mut line = format!(
        "{} of time fully stalled (10 s), {} (60 s)",
        share(pressure.full_avg10_millis),
        share(pressure.full_avg60_millis)
    );
    if let Some(device) = &pressure.slowest_device {
        line.push_str(&match device.mean_write_ms {
            Some(mean) => format!(
                "; slowest device {} mean write {}, {} I/Os in flight",
                device.device,
                refresh_duration(mean),
                device.in_flight
            ),
            None => format!(
                "; {} stalled: no I/O completed in {} while busy throughout, {} I/Os in flight",
                device.device,
                refresh_duration(device.window_ms),
                device.in_flight
            ),
        });
    }
    if let Some(load) = &pressure.build_device {
        line.push_str(&format!(
            "; build device {} {}",
            load.device,
            device_load_text(load)
        ));
    }
    line
}
