pub use cairn_common::duration::parse_duration_ms;

pub fn human_duration(ms: u64) -> String {
    let seconds = ms / 1_000;
    match seconds {
        0..=59 => format!("{seconds}s"),
        60..=3_599 => format!("{}m {}s", seconds / 60, seconds % 60),
        _ => format!("{}h {}m", seconds / 3_600, (seconds % 3_600) / 60),
    }
}

#[cfg(test)]
mod tests {
    use super::parse_duration_ms;

    #[test]
    fn preserves_duration_parse_errors() {
        parse_duration_ms("3").unwrap_err();
        parse_duration_ms("3w").unwrap_err();
        parse_duration_ms("ms").unwrap_err();
        parse_duration_ms("18446744073709551615d").unwrap_err();
    }
}
