pub fn parse_duration_ms(value: &str) -> Result<u64, String> {
    let unit_start = value
        .find(|c: char| !c.is_ascii_digit())
        .ok_or("duration needs ms, s, m, h, or d")?;
    let amount: u64 = value[..unit_start]
        .parse()
        .map_err(|_| "invalid duration")?;
    let multiplier = match &value[unit_start..] {
        "ms" => 1,
        "s" => 1_000,
        "m" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        _ => return Err("duration needs ms, s, m, h, or d".into()),
    };
    amount
        .checked_mul(multiplier)
        .ok_or_else(|| "duration too large".into())
}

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
