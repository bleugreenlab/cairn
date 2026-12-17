use chrono::{DateTime, Offset, TimeZone, Utc};
use chrono_tz::Tz;
use std::sync::OnceLock;

pub fn host() -> &'static HostClock {
    static HOST: OnceLock<HostClock> = OnceLock::new();
    HOST.get_or_init(HostClock::local)
}

pub fn date(timestamp: i64) -> Option<String> {
    host().date(timestamp)
}

pub fn stamp(timestamp: i64) -> Option<String> {
    host().stamp(timestamp)
}

pub fn stamp_millis(millis: i64) -> Option<String> {
    host().stamp_millis(millis)
}

pub fn stamp_with_seconds(timestamp: i64) -> Option<String> {
    host().stamp_with_seconds(timestamp)
}

pub fn turn_stamp(
    timestamp: i64,
    previous_local_date: Option<chrono::NaiveDate>,
) -> Option<(String, chrono::NaiveDate)> {
    host().turn_stamp(timestamp, previous_local_date)
}

pub fn stamp_millis_with_seconds(millis: i64) -> Option<String> {
    host().stamp_millis_with_seconds(millis)
}

pub fn age(timestamp: i64) -> String {
    host().age(timestamp, Utc::now().timestamp())
}

pub fn age_millis(millis: i64) -> String {
    host().age_millis(millis, Utc::now().timestamp_millis())
}

#[derive(Clone, Debug)]
pub struct HostClock {
    timezone_name: String,
    timezone: Tz,
}

impl HostClock {
    pub fn local() -> Self {
        let timezone_name = iana_time_zone::get_timezone().unwrap_or_else(|_| "UTC".to_string());
        let timezone = timezone_name.parse().unwrap_or(chrono_tz::UTC);
        Self {
            timezone_name,
            timezone,
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn fixed(timezone_name: &str) -> Self {
        Self {
            timezone_name: timezone_name.to_string(),
            timezone: timezone_name.parse().expect("valid test timezone"),
        }
    }

    pub fn timezone_name(&self) -> &str {
        &self.timezone_name
    }

    fn at(&self, timestamp: i64) -> Option<DateTime<Tz>> {
        Some(DateTime::from_timestamp(timestamp, 0)?.with_timezone(&self.timezone))
    }

    fn at_millis(&self, millis: i64) -> Option<DateTime<Tz>> {
        Some(DateTime::from_timestamp_millis(millis)?.with_timezone(&self.timezone))
    }

    pub fn local_date(&self, timestamp: i64) -> Option<chrono::NaiveDate> {
        Some(self.at(timestamp)?.date_naive())
    }

    pub fn date(&self, timestamp: i64) -> Option<String> {
        Some(self.at(timestamp)?.format("%Y-%m-%d").to_string())
    }

    pub fn stamp(&self, timestamp: i64) -> Option<String> {
        Some(self.at(timestamp)?.format("%Y-%m-%d %H:%M %Z").to_string())
    }

    pub fn stamp_millis(&self, millis: i64) -> Option<String> {
        Some(
            self.at_millis(millis)?
                .format("%Y-%m-%d %H:%M %Z")
                .to_string(),
        )
    }

    pub fn stamp_with_seconds(&self, timestamp: i64) -> Option<String> {
        Some(
            self.at(timestamp)?
                .format("%Y-%m-%d %H:%M:%S %Z")
                .to_string(),
        )
    }

    pub fn stamp_millis_with_seconds(&self, millis: i64) -> Option<String> {
        Some(
            self.at_millis(millis)?
                .format("%Y-%m-%d %H:%M:%S %Z")
                .to_string(),
        )
    }

    pub fn initial_turn_prefix(&self, now: DateTime<Utc>) -> String {
        let local = now.with_timezone(&self.timezone);
        let offset_seconds = local.offset().fix().local_minus_utc();
        format!(
            "[{} ({}, {})]",
            local.format("%a %Y-%m-%d %H:%M %Z"),
            self.timezone_name,
            format_utc_offset(offset_seconds),
        )
    }

    pub fn resume_prefix(&self, now: DateTime<Utc>, previous_end: Option<i64>) -> String {
        let local = now.with_timezone(&self.timezone);
        let elapsed = previous_end
            .map(|ended_at| now.timestamp().saturating_sub(ended_at))
            .filter(|seconds| *seconds >= 60);
        match elapsed {
            Some(seconds) => format!(
                "[{} — resumed after {}]",
                local.format("%a %H:%M %Z"),
                format_elapsed(seconds)
            ),
            None => format!("[{} — resumed]", local.format("%a %H:%M %Z")),
        }
    }

    fn rolling_stamp(
        &self,
        timestamp: i64,
        previous_local_date: Option<chrono::NaiveDate>,
        same_day: &str,
        new_day: &str,
    ) -> Option<(String, chrono::NaiveDate)> {
        let local = self.at(timestamp)?;
        let date = local.date_naive();
        let rolled_over = previous_local_date.is_some_and(|previous| previous != date);
        let stamp = local
            .format(if rolled_over { new_day } else { same_day })
            .to_string();
        Some((stamp, date))
    }

    pub fn message_stamp(
        &self,
        timestamp: i64,
        previous_local_date: Option<chrono::NaiveDate>,
    ) -> Option<(String, chrono::NaiveDate)> {
        self.rolling_stamp(
            timestamp,
            previous_local_date,
            "%H:%M:%S %Z",
            "%Y-%m-%d %H:%M:%S %Z",
        )
    }

    pub fn age(&self, timestamp: i64, now: i64) -> String {
        match self.stamp(timestamp) {
            Some(stamp) => format!("{} ({stamp})", relative(now.saturating_sub(timestamp))),
            None => UNPLACEABLE_INSTANT.to_string(),
        }
    }

    pub fn age_millis(&self, millis: i64, now_millis: i64) -> String {
        match self.stamp_millis(millis) {
            Some(stamp) => format!(
                "{} ({stamp})",
                relative(now_millis.saturating_sub(millis) / 1_000)
            ),
            None => UNPLACEABLE_INSTANT.to_string(),
        }
    }

    pub fn turn_stamp(
        &self,
        timestamp: i64,
        previous_local_date: Option<chrono::NaiveDate>,
    ) -> Option<(String, chrono::NaiveDate)> {
        self.rolling_stamp(
            timestamp,
            previous_local_date,
            "%H:%M %Z",
            "%Y-%m-%d %H:%M %Z",
        )
    }
}

const UNPLACEABLE_INSTANT: &str = "unknown time";

fn relative(elapsed_seconds: i64) -> String {
    if elapsed_seconds < 0 {
        format!("in {}", format_elapsed(elapsed_seconds.saturating_neg()))
    } else {
        format!("{} ago", format_elapsed(elapsed_seconds))
    }
}

fn format_utc_offset(offset_seconds: i32) -> String {
    let sign = if offset_seconds < 0 { '-' } else { '+' };
    let total_minutes = offset_seconds.unsigned_abs() / 60;
    let hours = total_minutes / 60;
    let minutes = total_minutes % 60;
    if minutes == 0 {
        format!("UTC{sign}{hours}")
    } else {
        format!("UTC{sign}{hours}:{minutes:02}")
    }
}

pub fn format_elapsed(seconds: i64) -> String {
    let minutes = seconds / 60;
    let days = minutes / (24 * 60);
    let hours = (minutes / 60) % 24;
    let minutes = minutes % 60;
    let mut parts = Vec::new();
    if days > 0 {
        parts.push(format!("{days}d"));
    }
    if hours > 0 {
        parts.push(format!("{hours}h"));
    }
    if minutes > 0 || parts.is_empty() {
        parts.push(format!("{minutes}m"));
    }
    parts.join(" ")
}

pub fn parse_time_bound(
    clock: &HostClock,
    key: &str,
    raw: &str,
    end_of_day: bool,
) -> Result<i64, String> {
    if let Ok(value) = raw.parse::<i64>() {
        return Ok(if value > 1_000_000_000_000 {
            value / 1000
        } else {
            value
        });
    }
    if let Ok(time) = DateTime::parse_from_rfc3339(raw) {
        return Ok(time.timestamp());
    }
    if let Ok(date) = chrono::NaiveDate::parse_from_str(raw, "%Y-%m-%d") {
        let boundary = if end_of_day {
            date.succ_opt()
        } else {
            Some(date)
        };
        if let Some(boundary) = boundary {
            if let Some(midnight) = boundary.and_hms_opt(0, 0, 0) {
                let first = clock
                    .timezone
                    .from_local_datetime(&midnight)
                    .earliest()
                    .or_else(|| chrono_tz::GapInfo::new(&midnight, &clock.timezone)?.end);
                if let Some(time) = first {
                    let bound = time.timestamp() - i64::from(end_of_day);
                    if clock.local_date(bound) == Some(date) {
                        return Ok(bound);
                    }
                }
            }
        }
    }
    Err(format!(
        "Invalid {key} '{raw}': give epoch seconds, a YYYY-MM-DD date, or an RFC 3339 time"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_time_bound_parses_each_accepted_form() {
        let clock = HostClock::fixed("UTC");
        const DAY: i64 = 1_796_169_600;
        assert_eq!(
            parse_time_bound(&clock, "since", "1796169600", false),
            Ok(DAY)
        );
        assert_eq!(
            parse_time_bound(&clock, "since", "1796169600000", false),
            Ok(DAY)
        );
        assert_eq!(
            parse_time_bound(&clock, "since", "2026-12-02", false),
            Ok(DAY)
        );
        assert_eq!(
            parse_time_bound(&clock, "until", "2026-12-02", true),
            Ok(DAY + 86_399)
        );
        assert_eq!(
            parse_time_bound(&clock, "since", "2026-12-01T16:00:00-08:00", false),
            Ok(DAY)
        );
        let refusal = parse_time_bound(&clock, "until", "yesterday", true).unwrap_err();
        assert_eq!(
            refusal,
            "Invalid until 'yesterday': give epoch seconds, a YYYY-MM-DD date, or an RFC 3339 time"
        );
    }
    #[test]
    fn date_bounds_follow_local_days_including_daylight_saving() {
        for (zone, day, start, next, hours) in [
            (
                "America/Los_Angeles",
                "2026-12-04",
                "2026-12-04T00:00:00-08:00",
                "2026-12-05T00:00:00-08:00",
                24,
            ),
            (
                "America/Los_Angeles",
                "2026-03-08",
                "2026-03-08T00:00:00-08:00",
                "2026-03-09T00:00:00-07:00",
                23,
            ),
            (
                "America/Los_Angeles",
                "2026-11-01",
                "2026-11-01T00:00:00-07:00",
                "2026-11-02T00:00:00-08:00",
                25,
            ),
            (
                "America/Santiago",
                "2026-09-06",
                "2026-09-06T01:00:00-03:00",
                "2026-09-07T00:00:00-03:00",
                23,
            ),
            (
                "America/Santiago",
                "2026-09-05",
                "2026-09-05T00:00:00-04:00",
                "2026-09-06T01:00:00-03:00",
                24,
            ),
        ] {
            let clock = HostClock::fixed(zone);
            let first = DateTime::parse_from_rfc3339(start).unwrap().timestamp();
            let last = DateTime::parse_from_rfc3339(next).unwrap().timestamp() - 1;
            assert_eq!(parse_time_bound(&clock, "since", day, false), Ok(first));
            assert_eq!(parse_time_bound(&clock, "until", day, true), Ok(last));
            assert_eq!(last - first + 1, hours * 3600);
            for at in [first, last] {
                assert_eq!(clock.date(at).as_deref(), Some(day));
                assert_eq!(
                    parse_time_bound(&clock, "since", &at.to_string(), false),
                    Ok(at)
                );
            }
            assert_eq!(parse_time_bound(&clock, "since", start, false), Ok(first));
        }
    }

    fn utc(timestamp: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(timestamp, 0).unwrap()
    }

    #[test]
    fn pins_initial_turn_and_resume_formats() {
        let clock = HostClock::fixed("America/Los_Angeles");
        let now = utc(1_752_381_600);
        assert_eq!(
            clock.initial_turn_prefix(now),
            "[Sat 2025-07-12 21:40 PDT (America/Los_Angeles, UTC-7)]"
        );
        assert_eq!(
            clock.resume_prefix(now, Some(now.timestamp() - (3 * 3600 + 12 * 60))),
            "[Sat 21:40 PDT — resumed after 3h 12m]"
        );
        assert_eq!(
            clock.resume_prefix(now, Some(now.timestamp() - 59)),
            "[Sat 21:40 PDT — resumed]"
        );
    }

    #[test]
    fn message_stamp_adds_date_only_on_local_day_rollover() {
        let clock = HostClock::fixed("America/Los_Angeles");
        let first = utc(1_752_387_599);
        let second = utc(1_752_387_601);
        let next_day = utc(1_752_391_200);
        let (first_stamp, date) = clock.message_stamp(first.timestamp(), None).unwrap();
        let (second_stamp, date) = clock.message_stamp(second.timestamp(), Some(date)).unwrap();
        let (next_stamp, _) = clock
            .message_stamp(next_day.timestamp(), Some(date))
            .unwrap();
        assert_eq!(first_stamp, "23:19:59 PDT");
        assert_eq!(second_stamp, "23:20:01 PDT");
        assert_eq!(next_stamp, "2025-07-13 00:20:00 PDT");
    }

    #[test]
    fn every_renderer_labels_its_zone_and_agrees_on_the_instant() {
        let clock = HostClock::fixed("America/Los_Angeles");
        let at = 1_752_381_600;
        assert_eq!(clock.stamp(at).unwrap(), "2025-07-12 21:40 PDT");
        assert_eq!(
            clock.stamp_millis(at * 1000).unwrap(),
            "2025-07-12 21:40 PDT"
        );
        assert_eq!(
            clock.stamp_with_seconds(at).unwrap(),
            "2025-07-12 21:40:00 PDT"
        );
        assert_eq!(clock.turn_stamp(at, None).unwrap().0, "21:40 PDT");
        assert_eq!(
            clock.stamp_millis_with_seconds(at * 1000).unwrap(),
            "2025-07-12 21:40:00 PDT"
        );
        assert_eq!(clock.date(at).unwrap(), "2025-07-12");
    }

    #[test]
    fn turn_stamp_adds_the_date_on_the_first_turn_of_a_new_local_day() {
        let clock = HostClock::fixed("America/Los_Angeles");
        let before_midnight = 1_752_474_000;
        let after_midnight = 1_752_479_100;

        let (first, date) = clock.turn_stamp(before_midnight, None).unwrap();
        let (second, date) = clock.turn_stamp(before_midnight + 60, Some(date)).unwrap();
        let (third, date) = clock.turn_stamp(after_midnight, Some(date)).unwrap();
        let (fourth, _) = clock.turn_stamp(after_midnight + 60, Some(date)).unwrap();

        assert_eq!(first, "23:20 PDT");
        assert_eq!(second, "23:21 PDT");
        assert_eq!(third, "2025-07-14 00:45 PDT");
        assert_eq!(
            fourth, "00:46 PDT",
            "only the turn that crosses says the date"
        );
    }

    #[test]
    fn turn_stamp_marks_the_rollover_when_the_stream_runs_backwards() {
        let clock = HostClock::fixed("America/Los_Angeles");
        let (newest, date) = clock.turn_stamp(1_752_479_100, None).unwrap();
        let (older, _) = clock.turn_stamp(1_752_474_000, Some(date)).unwrap();
        assert_eq!(newest, "00:45 PDT");
        assert_eq!(older, "2025-07-13 23:20 PDT");
    }

    #[test]
    fn a_turn_header_and_a_resume_marker_read_the_same_hour() {
        let clock = HostClock::fixed("America/Los_Angeles");
        let at = 1_752_381_600;
        let (turn_header, _) = clock.turn_stamp(at, None).unwrap();
        assert_eq!(turn_header, "21:40 PDT");
        assert!(
            clock.resume_prefix(utc(at), None).contains(&turn_header),
            "the resume marker reads the same labelled hour as the turn header"
        );
    }

    #[test]
    fn age_leads_with_the_span_and_keeps_the_labelled_anchor() {
        let clock = HostClock::fixed("America/Los_Angeles");
        let at = 1_752_381_600;
        assert_eq!(
            clock.age(at, at + 3 * 3600 + 12 * 60),
            "3h 12m ago (2025-07-12 21:40 PDT)"
        );
        assert_eq!(
            clock.age(at, at + 40 * 86400),
            "40d ago (2025-07-12 21:40 PDT)"
        );
    }

    #[test]
    fn a_future_instant_reads_forward_rather_than_ago() {
        let clock = HostClock::fixed("America/Los_Angeles");
        let at = 1_752_381_600;
        assert_eq!(
            clock.age(at, at - (2 * 3600 + 5 * 60)),
            "in 2h 5m (2025-07-12 21:40 PDT)"
        );
    }

    #[test]
    fn age_millis_agrees_with_age_on_the_same_instant() {
        let clock = HostClock::fixed("America/Los_Angeles");
        let at = 1_752_381_600;
        let now = at + 7200;
        assert_eq!(
            clock.age_millis(at * 1000, now * 1000),
            clock.age(at, now),
            "2h ago (2025-07-12 21:40 PDT)"
        );
    }

    #[test]
    fn an_unplaceable_instant_says_so_instead_of_printing_its_epoch() {
        let clock = HostClock::fixed("America/Los_Angeles");
        assert_eq!(clock.age(i64::MAX, 0), "unknown time");
        assert_eq!(clock.age_millis(i64::MAX, 0), "unknown time");
    }

    #[test]
    fn winter_instants_carry_the_standard_time_abbreviation() {
        let clock = HostClock::fixed("America/Los_Angeles");
        assert_eq!(clock.stamp(1_736_971_920).unwrap(), "2025-01-15 12:12 PST");
    }

    #[test]
    fn a_utc_host_says_utc() {
        let clock = HostClock::fixed("UTC");
        assert_eq!(clock.stamp(1_752_381_600).unwrap(), "2025-07-13 04:40 UTC");
    }

    #[test]
    fn a_zone_without_an_abbreviation_labels_with_its_offset() {
        let clock = HostClock::fixed("Asia/Dubai");
        assert_eq!(clock.stamp(1_752_381_600).unwrap(), "2025-07-13 08:40 +04");
    }

    #[test]
    fn out_of_range_instants_render_nothing_rather_than_a_wrong_time() {
        let clock = HostClock::fixed("America/Los_Angeles");
        assert_eq!(clock.stamp(i64::MAX), None);
        assert_eq!(clock.stamp_millis_with_seconds(i64::MAX), None);
    }
}
