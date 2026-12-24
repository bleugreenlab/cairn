use serde::Deserialize;
use serde_json::Value;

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

pub fn timeout_ms<T: TryFrom<u64>>(value: &Value) -> Result<Option<T>, String> {
    let ms = match value {
        Value::Null => return Ok(None),
        Value::String(value) => parse_duration_ms(value)?,
        value => value
            .as_u64()
            .ok_or("expected integer milliseconds or a duration such as \"90s\"")?,
    };
    T::try_from(ms)
        .map(Some)
        .map_err(|_| "duration too large".into())
}

pub fn deserialize_timeout<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: TryFrom<u64>,
{
    timeout_ms(&Value::deserialize(deserializer)?).map_err(serde::de::Error::custom)
}

pub fn format_timeout_ms(ms: u64) -> String {
    for (unit, size) in [("d", 86_400_000), ("h", 3_600_000), ("min", 60_000)] {
        if ms >= size && ms.is_multiple_of(size) {
            return format!("{} {unit}", ms / size);
        }
    }
    let seconds = ms / 1_000;
    let millis = ms % 1_000;
    if millis == 0 {
        format!("{seconds} s")
    } else {
        let fraction = format!("{millis:03}");
        format!("{seconds}.{} s", fraction.trim_end_matches('0'))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timeout_labels_preserve_the_bound() {
        for (ms, label) in [
            (0, "0 s"),
            (1, "0.001 s"),
            (900, "0.9 s"),
            (3_600, "3.6 s"),
            (900_000, "15 min"),
            (3_600_000, "1 h"),
        ] {
            assert_eq!(format_timeout_ms(ms), label);
        }
    }
}
