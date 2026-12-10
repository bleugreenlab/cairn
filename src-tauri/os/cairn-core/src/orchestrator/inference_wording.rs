//! How Cairn words an inference measurement wherever it shows one: a
//! duration, a byte count, and how a model's start divided its time. The
//! inference resources render with it, and so does the notice a verification
//! settles with, so an operator reads one phrasing for one measurement.

use cairn_common::executor_protocol::StartTiming;

/// A duration in the coarsest units that still say it: seconds, then minutes
/// and seconds, then hours and minutes.
/// A duration in milliseconds, to the second.
pub fn duration(ms: u64) -> String {
    let s = ms / 1_000;
    if s < 60 {
        format!("{s}s")
    } else if s < 3_600 {
        format!("{}m {}s", s / 60, s % 60)
    } else {
        format!("{}h {}m", s / 3_600, (s % 3_600) / 60)
    }
}

/// A byte count in decimal units, one decimal place above a kilobyte.
/// Bytes in decimal units, as a download is usually read: `16.8 GB`.
pub fn bytes(count: u64) -> String {
    let value = count as f64;
    match count {
        0..=999 => format!("{count} B"),
        1_000..=999_999 => format!("{:.1} kB", value / 1e3),
        1_000_000..=999_999_999 => format!("{:.1} MB", value / 1e6),
        _ => format!("{:.1} GB", value / 1e9),
    }
}

/// How a start that took `total_ms` from start to healthy divided, as its head
/// clocked it: the engine load first, since that alone is the load time, then
/// any weight download, named as the one-time cost it is, then the rest. A
/// start that was not split says so rather than passing its total off as a
/// load time. The one wording for a start's timing wherever Cairn shows one.
pub fn startup_phrase(total_ms: u64, timing: Option<&StartTiming>) -> String {
    let total = duration(total_ms);
    let Some(timing) = timing else {
        return format!(
            "{total} from start to healthy, not split into weight download and engine load, so not a load time"
        );
    };
    let engine = timing.engine_load_ms.map_or_else(
        || "engine load not reported".to_string(),
        |ms| {
            format!(
                "engine load {} (the load time: start to healthy with the weights already on the machines)",
                duration(ms)
            )
        },
    );
    let cached = timing.weights.cached;
    let weights = if timing.weights.transferred > 0 || timing.download_ms > 0 {
        let also = if cached > 0 {
            format!("; {} were already there", bytes(cached))
        } else {
            String::new()
        };
        format!(
            "weight download {} in {}, one-time: a first download onto the machines, not part of a load{also}",
            bytes(timing.weights.transferred),
            duration(timing.download_ms),
        )
    } else if cached > 0 {
        format!(
            "no weight download ({} already on the machines)",
            bytes(cached)
        )
    } else {
        "no weight download".to_string()
    };
    format!(
        "{engine}; {weights}; other preparation {}; {total} from start to healthy in all",
        duration(timing.prepare_ms),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::executor_protocol::WeightTotals;

    #[test]
    fn a_start_names_its_engine_load_as_the_load_time_and_its_download_as_one_time() {
        let first = StartTiming {
            total_ms: 162_000,
            download_ms: 140_000,
            prepare_ms: 9_000,
            engine_load_ms: Some(13_000),
            weights: WeightTotals {
                transferred: 5_136_696_107,
                ..Default::default()
            },
            ..StartTiming::default()
        };
        assert_eq!(
            startup_phrase(162_000, Some(&first)),
            "engine load 13s (the load time: start to healthy with the weights already on the machines); \
             weight download 5.1 GB in 2m 20s, one-time: a first download onto the machines, not part of a load; \
             other preparation 9s; 2m 42s from start to healthy in all"
        );

        let reload = StartTiming {
            total_ms: 14_000,
            prepare_ms: 1_000,
            engine_load_ms: Some(13_000),
            weights: WeightTotals {
                cached: 5_136_696_107,
                ..Default::default()
            },
            ..StartTiming::default()
        };
        assert_eq!(
            startup_phrase(14_000, Some(&reload)),
            "engine load 13s (the load time: start to healthy with the weights already on the machines); \
             no weight download (5.1 GB already on the machines); other preparation 1s; 14s from start to healthy in all"
        );

        assert_eq!(
            startup_phrase(524_000, None),
            "8m 44s from start to healthy, not split into weight download and engine load, so not a load time"
        );
    }
}
