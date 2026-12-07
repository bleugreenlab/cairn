//! How Cairn words an inference measurement wherever it shows one: a
//! duration, a byte count, and how a model's start divided its time. The
//! inference resources render with it, and so does the notice a verification
//! settles with, so an operator reads one phrasing for one measurement.

use cairn_common::executor_protocol::{
    StartTiming, WeightFetchSource, WeightReuseTotals, WeightSourceTotals,
};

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
    let reused = reuse_phrase(&timing.weights.reused);
    let from_peer = timing
        .weights
        .by_source
        .iter()
        .any(|totals| matches!(totals.source, WeightFetchSource::Peer { .. }));
    let weights = if from_peer {
        let also = if cached > 0 {
            format!("; {} were already there", bytes(cached))
        } else {
            String::new()
        };
        let parts: Vec<String> = timing.weights.by_source.iter().map(source_phrase).collect();
        let also = match &reused {
            Some(reused) => format!("{also}; {reused}"),
            None => also,
        };
        format!("{}, one-time: not part of a load{also}", parts.join("; "))
    } else if timing.weights.transferred > 0 || timing.download_ms > 0 {
        let mut also = if cached > 0 {
            format!("; {} were already there", bytes(cached))
        } else {
            String::new()
        };
        if let Some(reused) = &reused {
            also.push_str(&format!("; {reused}"));
        }
        format!(
            "weight download {} in {}, one-time: a first download onto the machines, not part of a load{also}",
            bytes(timing.weights.transferred),
            duration(timing.download_ms),
        )
    } else if let Some(reused) = &reused {
        let also = if cached > 0 {
            format!("; {} already in place", bytes(cached))
        } else {
            String::new()
        };
        format!("no weight download ({reused}{also})")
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

/// What a start placed from elsewhere on its machine: `reused 35.2 GB from
/// /Users/dev/models/Qwen4-35B-A3B-oQ4e-mtp (7 files, verified and placed in
/// 28s)`. `None` when it reused nothing.
fn reuse_phrase(reused: &[WeightReuseTotals]) -> Option<String> {
    if reused.is_empty() {
        return None;
    }
    let files: u32 = reused.iter().map(|dir| dir.files).sum();
    let total: u64 = reused.iter().map(|dir| dir.bytes).sum();
    let ms = reused.iter().map(|dir| dir.ms).max().unwrap_or(0);
    let dirs: Vec<&str> = reused.iter().map(|dir| dir.dir.as_str()).collect();
    Some(format!(
        "reused {} from {} ({} file{}, verified and placed in {})",
        bytes(total),
        dirs.join(" and "),
        files,
        if files == 1 { "" } else { "s" },
        duration(ms)
    ))
}

/// What one source supplied to a start: `weights copied from local (13
/// files, 28.6 GB in 2m 5s, 229.0 MB/s)`. A peer is named by its public
/// machine name only.
fn source_phrase(totals: &WeightSourceTotals) -> String {
    let files = if totals.files == 1 {
        "1 file".to_string()
    } else {
        format!("{} files", totals.files)
    };
    let rate = totals
        .bytes
        .saturating_mul(1_000)
        .checked_div(totals.ms)
        .map_or(String::new(), |per_second| {
            format!(", {}/s", bytes(per_second))
        });
    let measured = format!(
        "{files}, {} in {}{rate}",
        bytes(totals.bytes),
        duration(totals.ms)
    );
    match &totals.source {
        WeightFetchSource::Peer { holder } => format!("weights copied from {holder} ({measured})"),
        WeightFetchSource::HuggingFace => format!("downloaded from Hugging Face ({measured})"),
        _ => format!("fetched ({measured})"),
    }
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

        let peer = |files, bytes, ms| WeightSourceTotals {
            source: WeightFetchSource::Peer {
                holder: "local".into(),
            },
            files,
            bytes,
            ms,
        };
        let copied = StartTiming {
            total_ms: 140_000,
            download_ms: 125_000,
            prepare_ms: 2_000,
            engine_load_ms: Some(13_000),
            weights: WeightTotals {
                transferred: 28_600_000_000,
                files_fetched: 13,
                by_source: vec![peer(13, 28_600_000_000, 125_000)],
                ..Default::default()
            },
            ..StartTiming::default()
        };
        assert_eq!(
            startup_phrase(140_000, Some(&copied)),
            "engine load 13s (the load time: start to healthy with the weights already on the machines); \
             weights copied from local (13 files, 28.6 GB in 2m 5s, 228.8 MB/s), one-time: not part of a load; \
             other preparation 2s; 2m 20s from start to healthy in all"
        );

        let mixed = StartTiming {
            weights: WeightTotals {
                by_source: vec![
                    peer(12, 26_000_000_000, 110_000),
                    WeightSourceTotals {
                        source: WeightFetchSource::HuggingFace,
                        files: 1,
                        bytes: 2_600_000_000,
                        ms: 60_000,
                    },
                ],
                ..Default::default()
            },
            ..copied
        };
        assert!(startup_phrase(140_000, Some(&mixed)).contains(
            "weights copied from local (12 files, 26.0 GB in 1m 50s, 236.4 MB/s); \
             downloaded from Hugging Face (1 file, 2.6 GB in 1m 0s, 43.3 MB/s), one-time"
        ));

        let local = StartTiming {
            total_ms: 45_000,
            prepare_ms: 19_000,
            engine_load_ms: Some(26_000),
            weights: WeightTotals {
                cached: 220_062,
                reused: vec![WeightReuseTotals {
                    dir: "/Users/dev/models/Qwen4-35B-A3B-oQ4e-mtp".into(),
                    files: 7,
                    bytes: 35_215_477_491,
                    ms: 18_000,
                }],
                ..Default::default()
            },
            ..StartTiming::default()
        };
        assert_eq!(
            startup_phrase(45_000, Some(&local)),
            "engine load 26s (the load time: start to healthy with the weights already on the machines); \
             no weight download (reused 35.2 GB from /Users/dev/models/Qwen4-35B-A3B-oQ4e-mtp (7 files, verified and placed in 18s); 220.1 kB already in place); \
             other preparation 19s; 45s from start to healthy in all"
        );

        assert_eq!(
            startup_phrase(524_000, None),
            "8m 44s from start to healthy, not split into weight download and engine load, so not a load time"
        );
    }
}
