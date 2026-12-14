//! The merge queue coordinator's pure core (docs/checks.md, "Merge queue").
//!
//! The queue's durable state lives in `cairn_db::storage::merge_queue`. This
//! module decides what that state should become: which checked-in heads form
//! the next batch in each pool ([`planner`]), how the ordinary Pool H batch
//! size adapts ([`BatchSizing`]), and which heads combine textually onto the
//! exact base ([`screen`]). None of it performs a transition, files a check or
//! publishes; the effect driver that does is wired separately, behind the
//! project's opt-in.

pub mod planner;
pub mod screen;

/// Bounds on the ordinary Pool H batch-size cap. Runtime policy, validated
/// when loaded; the persisted cap is clamped into it on every use, so a
/// tightened policy takes effect without touching stored state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchSizing {
    pub initial: u32,
    pub floor: u32,
    pub ceiling: u32,
}

impl Default for BatchSizing {
    fn default() -> Self {
        Self {
            initial: 4,
            floor: 1,
            ceiling: 6,
        }
    }
}

/// What a settled batch says about the batch size. Only an ordinary batch's
/// own outcome moves the cap: infrastructure loss, flake-only reds, recovery
/// probes, forced solo runs and stale or externally superseded batches are
/// [`SizingSignal::None`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SizingSignal {
    /// An original, deterministic red: halve, rounding down.
    DeterministicRed,
    /// A clean green: grow by one.
    CleanGreen,
    None,
}

impl BatchSizing {
    pub fn validate(&self) -> Result<(), String> {
        if self.floor == 0 {
            return Err("merge queue batch floor must be at least 1".into());
        }
        if !(self.floor <= self.initial && self.initial <= self.ceiling) {
            return Err(format!(
                "merge queue batch sizing needs floor <= initial <= ceiling, got {} <= {} <= {}",
                self.floor, self.initial, self.ceiling
            ));
        }
        Ok(())
    }

    /// The cap in force: the persisted one clamped into these bounds, or the
    /// initial cap when none was persisted.
    pub fn current(&self, persisted: Option<i64>) -> u32 {
        match persisted {
            Some(cap) => {
                let cap = u32::try_from(cap.max(0)).unwrap_or(u32::MAX);
                cap.clamp(self.floor, self.ceiling)
            }
            None => self.initial,
        }
    }

    /// The cap after one settled batch.
    pub fn next(&self, cap: u32, signal: SizingSignal) -> u32 {
        let cap = cap.clamp(self.floor, self.ceiling);
        match signal {
            SizingSignal::DeterministicRed => (cap / 2).max(self.floor),
            SizingSignal::CleanGreen => cap.saturating_add(1).min(self.ceiling),
            SizingSignal::None => cap,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizing_halves_on_red_grows_on_green_and_stays_in_bounds() {
        let sizing = BatchSizing::default();
        sizing.validate().unwrap();
        assert_eq!(sizing.current(None), 4);
        assert_eq!(sizing.current(Some(40)), 6);
        assert_eq!(sizing.current(Some(-3)), 1);
        assert_eq!(sizing.next(4, SizingSignal::DeterministicRed), 2);
        assert_eq!(sizing.next(5, SizingSignal::DeterministicRed), 2);
        assert_eq!(sizing.next(1, SizingSignal::DeterministicRed), 1);
        assert_eq!(sizing.next(4, SizingSignal::CleanGreen), 5);
        assert_eq!(sizing.next(6, SizingSignal::CleanGreen), 6);
        assert_eq!(sizing.next(3, SizingSignal::None), 3);
        assert!(BatchSizing {
            initial: 7,
            floor: 1,
            ceiling: 6
        }
        .validate()
        .is_err());
    }
}
