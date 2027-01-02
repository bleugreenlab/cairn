use std::time::Duration;

use cairn_common::process_identity::ms_since_boot;

// WHY: std's Instant stops while a Linux machine sleeps, which would lengthen every limit. A machine that cannot say how long it has run has no Tick, and each caller treats that as the limit having passed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Tick(i64);

impl Tick {
    pub(crate) fn now() -> Option<Self> {
        ms_since_boot().map(Self)
    }

    pub(crate) fn elapsed(self) -> Option<Duration> {
        let ms = Self::now()?.0.checked_sub(self.0)?;
        u64::try_from(ms).ok().map(Duration::from_millis)
    }

    #[cfg(test)]
    pub(crate) fn shifted(self, ms: i64) -> Self {
        Self(self.0 + ms)
    }
}
