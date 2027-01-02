use cairn_common::wire_vocabulary::{Measurement, MeasurementReading};

pub(super) fn held(ms: u64) -> String {
    age(ms).trim_end_matches(" ago").to_string()
}

pub(super) fn reading<T>(
    measurement: &Measurement<T>,
    captured_at_unix_ms: u64,
    render: impl Fn(&T) -> String,
) -> String {
    match &measurement.reading {
        MeasurementReading::Measured { value } => format!(
            "{} (measured {})",
            render(value),
            age(captured_at_unix_ms.saturating_sub(measurement.measured_at_unix_ms))
        ),
        MeasurementReading::Unavailable { reason, detail } => {
            let named = format!("unavailable: {}", reason.describe());
            match detail {
                Some(detail) => format!("{named} ({detail})"),
                None => named.to_string(),
            }
        }
    }
}

pub(super) fn duration_words(ms: u64) -> String {
    let minutes = ms / 60_000;
    match minutes {
        0 => format!("{}s", ms / 1_000),
        1..60 => format!("{minutes}m"),
        _ => format!("{}h {}m", minutes / 60, minutes % 60),
    }
}

pub(super) fn refresh_duration(ms: u64) -> String {
    if ms >= 1_000 {
        format!("{:.1} s", ms as f64 / 1_000.0)
    } else {
        format!("{ms} ms")
    }
}

pub(super) fn age(ms: u64) -> String {
    if ms < 1_000 {
        return format!("{ms}ms ago");
    }
    let seconds = ms / 1_000;
    if seconds < 60 {
        return format!("{seconds}s ago");
    }
    let minutes = seconds / 60;
    if minutes < 60 {
        return format!("{minutes}m ago");
    }
    format!("{}h ago", minutes / 60)
}

pub(super) fn span(ms: u64) -> String {
    let minutes = ms / 60_000;
    if minutes < 60 {
        return format!("{minutes}m");
    }
    let hours = minutes / 60;
    if hours < 48 {
        return format!("{hours}h");
    }
    format!("{}d", hours / 24)
}

pub(super) fn bytes(value: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut size = value as f64;
    let mut unit = 0;
    while size >= 1024.0 && unit + 1 < UNITS.len() {
        size /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{value} B")
    } else {
        format!("{size:.1} {}", UNITS[unit])
    }
}

pub(super) fn one_line(detail: &str) -> String {
    let joined = detail
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join(" — ");
    if joined.is_empty() {
        "no detail reported".to_string()
    } else {
        joined
    }
}

pub(super) fn list_or(values: &[String], empty: &str) -> String {
    if values.is_empty() {
        empty.to_string()
    } else {
        values.join(", ")
    }
}

pub(super) fn plural(count: usize, one: &str, many: &str) -> String {
    if count == 1 {
        format!("{count} {one}")
    } else {
        format!("{count} {many}")
    }
}
