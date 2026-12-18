//! The database's storage budget, and the history window it sets.
//!
//! Pure but for [`used_bytes`]: no clock. The budget is on used pages,
//! `(page_count - freelist_count) * page_size`, which is exact and costs two
//! pragmas. Free pages a deletion leaves are reused by later writes, so they
//! are not counted; returning them to the disk is compaction's work, not this
//! module's.
//!
//! Below [`PRESSURE_AT_PERMILLE`] of the budget the history window is the
//! configured hot window (`archive.hotWindowDays`). From there to the budget it
//! narrows linearly to [`FLOOR_SECS`], and stays at the floor past it. The pack
//! pass and the packed-history eviction both take the window from here, so
//! under pressure a resolved execution is packed and then archived out of the
//! database sooner, oldest first, by itself. Nothing refuses a write, and
//! nothing asks a person: the window is the whole response.

use crate::storage::{DbResult, LocalDb};

/// `archive.dbBudgetGb` is in decimal gigabytes.
const GB: u64 = 1_000_000_000;
const DAY_S: i64 = 86_400;

/// The share of the budget, in thousandths, at which the window starts to
/// narrow.
pub const PRESSURE_AT_PERMILLE: u64 = 800;
/// The narrowest the window gets: a week. A configured window shorter than
/// this is never widened to it.
pub const FLOOR_SECS: i64 = 7 * DAY_S;

/// The window history is held to, and why.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HistoryWindow {
    /// How long a resolved scope stays in the database, in seconds.
    pub window_secs: i64,
    /// The used bytes the window was set from, if they could be read.
    pub used_bytes: Option<u64>,
    pub budget_bytes: u64,
    /// Used bytes are at or past [`PRESSURE_AT_PERMILLE`] of the budget.
    pub pressure: bool,
}

impl std::fmt::Display for HistoryWindow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let gb = |bytes: u64| bytes as f64 / GB as f64;
        let days = self.window_secs as f64 / DAY_S as f64;
        match self.used_bytes {
            Some(used) => write!(
                f,
                "window {days:.1} d, {:.2} of {:.0} GB used{}",
                gb(used),
                gb(self.budget_bytes),
                if self.pressure { " (pressure)" } else { "" }
            ),
            None => write!(f, "window {days:.1} d, used bytes unread"),
        }
    }
}

/// The window for a database holding `used` bytes against `budget_bytes`, when
/// the configured hot window is `configured_secs`. An unread `used` leaves the
/// configured window: pressure is only ever applied on a measurement.
pub fn history_window(configured_secs: i64, used: Option<u64>, budget_bytes: u64) -> HistoryWindow {
    let floor = FLOOR_SECS.min(configured_secs);
    let unpressed = HistoryWindow {
        window_secs: configured_secs,
        used_bytes: used,
        budget_bytes,
        pressure: false,
    };
    let Some(used) = used else {
        return unpressed;
    };
    let budget = u128::from(budget_bytes.max(1));
    let start = budget * u128::from(PRESSURE_AT_PERMILLE) / 1000;
    let used128 = u128::from(used);
    if used128 < start {
        return unpressed;
    }
    let span = (budget - start).max(1);
    let into = (used128 - start).min(span);
    let narrowing = u128::try_from(configured_secs - floor).unwrap_or(0) * into / span;
    HistoryWindow {
        window_secs: configured_secs - i64::try_from(narrowing).unwrap_or(configured_secs - floor),
        pressure: true,
        ..unpressed
    }
}

/// The database's used bytes: `(page_count - freelist_count) * page_size`.
pub async fn used_bytes(db: &LocalDb) -> DbResult<u64> {
    let pragma = |name: &'static str| async move {
        db.query_opt_i64(format!("PRAGMA {name}"), ())
            .await
            .map(|value| value.unwrap_or(0).max(0) as u64)
    };
    let page_size = pragma("page_size").await?;
    let page_count = pragma("page_count").await?;
    let freelist = pragma("freelist_count").await?;
    Ok(page_count
        .saturating_sub(freelist)
        .saturating_mul(page_size))
}

/// [`history_window`] for `db` now.
pub async fn current_window(
    db: &LocalDb,
    configured_secs: i64,
    budget_bytes: u64,
) -> HistoryWindow {
    let used = match used_bytes(db).await {
        Ok(used) => Some(used),
        Err(error) => {
            log::warn!("storage budget: used bytes unread, window unpressed: {error}");
            None
        }
    };
    history_window(configured_secs, used, budget_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    const MONTH: i64 = 30 * DAY_S;
    const BUDGET: u64 = 30 * GB;

    fn window_at(used: u64) -> HistoryWindow {
        history_window(MONTH, Some(used), BUDGET)
    }

    #[test]
    fn under_eighty_percent_the_configured_window_holds() {
        for used in [0, GB, 23 * GB, BUDGET * 8 / 10 - 1] {
            let window = window_at(used);
            assert_eq!(window.window_secs, MONTH, "{used}");
            assert!(!window.pressure, "{used}");
        }
    }

    /// Pressure engages at 80% by itself and narrows the window toward the
    /// floor, reaching it at the budget and never going under it past the
    /// budget. The window is the only response: the type carries no notice,
    /// alarm or refusal to raise.
    #[test]
    fn pressure_engages_at_eighty_percent_and_narrows_to_the_floor() {
        let engaged = window_at(BUDGET * 8 / 10);
        assert!(engaged.pressure);
        assert_eq!(engaged.window_secs, MONTH);

        let halfway = window_at(BUDGET * 9 / 10);
        assert!(halfway.pressure);
        assert_eq!(halfway.window_secs, (MONTH + FLOOR_SECS) / 2);

        let mut last = MONTH;
        for tenth in 0..=20 {
            let used = BUDGET * 8 / 10 + BUDGET / 50 * tenth / 2;
            let window = window_at(used);
            assert!(window.window_secs <= last, "narrows monotonically");
            assert!(window.window_secs >= FLOOR_SECS, "never under the floor");
            last = window.window_secs;
        }
        assert_eq!(window_at(BUDGET).window_secs, FLOOR_SECS);
        assert_eq!(window_at(BUDGET * 3).window_secs, FLOOR_SECS);
    }

    #[test]
    fn an_unread_size_or_a_short_configured_window_is_never_narrowed_or_widened() {
        assert_eq!(history_window(MONTH, None, BUDGET).window_secs, MONTH);
        assert!(!history_window(MONTH, None, BUDGET).pressure);
        let short = 3 * DAY_S;
        assert_eq!(
            history_window(short, Some(BUDGET * 2), BUDGET).window_secs,
            short
        );
    }
}
