use cairn_core::internal::backends::claude::parse_claude_reset_boundary as parse;
use chrono::{TimeZone, Timelike};

#[test]
fn recorded_reset_resolves_in_the_declared_zone() {
    assert_eq!(
        parse(
            "You've hit your session limit · resets 2:40pm (America/New_York)",
            1788545269
        ),
        Some(1788547200)
    );
    assert_eq!(
        parse(
            "You've hit your session limit · resets 2:40pm (America/Los_Angeles)",
            1788545269
        ),
        Some(1788558000)
    );
    assert_eq!(
        parse(
            "You've hit your usage limit · resets 14:40 (America/New_York)",
            1788545269
        ),
        Some(1788547200)
    );
}

#[test]
fn missing_zone_uses_host_wall_clock() {
    let now = chrono::Local
        .with_ymd_and_hms(2026, 9, 4, 10, 0, 0)
        .single()
        .unwrap();
    let result = parse(
        "You've hit your session limit · resets 11am",
        now.timestamp(),
    )
    .unwrap();
    let local = chrono::Local.timestamp_opt(result, 0).single().unwrap();
    assert_eq!(local.date_naive(), now.date_naive());
    assert_eq!(local.hour(), 11);
}

#[test]
fn elapsed_reset_rolls_to_the_next_day_and_noon_midnight_are_distinct() {
    let now = chrono::Utc
        .with_ymd_and_hms(2026, 9, 4, 14, 0, 0)
        .unwrap()
        .timestamp();
    assert_eq!(
        parse("You've hit your session limit · resets 12am (UTC)", now),
        Some(
            chrono::Utc
                .with_ymd_and_hms(2026, 9, 5, 0, 0, 0)
                .unwrap()
                .timestamp()
        )
    );
    assert_eq!(
        parse("You've hit your session limit · resets 12pm (UTC)", now),
        Some(
            chrono::Utc
                .with_ymd_and_hms(2026, 9, 5, 12, 0, 0)
                .unwrap()
                .timestamp()
        )
    );
}

#[test]
fn arbitrary_prose_invalid_clock_and_unknown_zone_are_uncertainty() {
    for text in [
        "You've hit your usage limit",
        "An arbitrary error resets 2:40pm (America/New_York)",
        "You've hit your session limit · resets 25:00 (UTC)",
        "You've hit your session limit · resets 0pm (UTC)",
        "You've hit your session limit · resets 1:5pm (UTC)",
        "You've hit your session limit · resets 2pm (Unknown/Zone)",
        "You've hit your session limit · resets 2pm (UTC) extra",
    ] {
        assert_eq!(parse(text, 1788545269), None, "{text}");
    }
}

#[test]
fn ambiguous_reset_uses_next_occurrence_and_skipped_time_is_unknown() {
    let now = chrono::Utc
        .with_ymd_and_hms(2026, 11, 1, 5, 45, 0)
        .unwrap()
        .timestamp();
    assert_eq!(
        parse(
            "You've hit your session limit · resets 1:30am (America/New_York)",
            now
        ),
        Some(
            chrono::Utc
                .with_ymd_and_hms(2026, 11, 1, 6, 30, 0)
                .unwrap()
                .timestamp()
        )
    );
    let now = chrono::Utc
        .with_ymd_and_hms(2026, 3, 8, 6, 0, 0)
        .unwrap()
        .timestamp();
    assert_eq!(
        parse(
            "You've hit your session limit · resets 2:30am (America/New_York)",
            now
        ),
        None
    );
}
