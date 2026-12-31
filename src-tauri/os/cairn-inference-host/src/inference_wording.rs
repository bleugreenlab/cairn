use cairn_common::executor_protocol::{
    StartTiming, WeightFetchSource, WeightReuseTotals, WeightSourceTotals,
};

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

pub fn bytes(count: u64) -> String {
    let value = count as f64;
    match count {
        0..=999 => format!("{count} B"),
        1_000..=999_999 => format!("{:.1} kB", value / 1e3),
        1_000_000..=999_999_999 => format!("{:.1} MB", value / 1e6),
        _ => format!("{:.1} GB", value / 1e9),
    }
}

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
