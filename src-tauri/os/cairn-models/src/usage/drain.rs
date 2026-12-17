use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};

use cairn_models_types::drain::{DrainFit, Watermark};

pub const REFIT_INTERVAL_SECS: i64 = 15 * 60;

#[derive(Debug, Clone)]
struct Held {
    fit: Arc<DrainFit>,
    watermark: Watermark,
    checked_at: i64,
}

#[derive(Debug, Default)]
pub struct DrainBook {
    held: RwLock<Option<Held>>,
    refitting: AtomicBool,
}

pub struct RefitSlot(Arc<DrainBook>);

impl Drop for RefitSlot {
    fn drop(&mut self) {
        self.0.refitting.store(false, Ordering::Release);
    }
}

impl DrainBook {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn fit(&self) -> Option<Arc<DrainFit>> {
        self.held.read().ok()?.as_ref().map(|held| held.fit.clone())
    }

    pub fn watermark(&self) -> Option<Watermark> {
        self.held.read().ok()?.as_ref().map(|held| held.watermark)
    }

    pub fn due(&self, now: i64) -> bool {
        self.held
            .read()
            .ok()
            .and_then(|held| held.as_ref().map(|held| held.checked_at))
            .is_none_or(|checked_at| now - checked_at >= REFIT_INTERVAL_SECS)
    }

    pub fn claim(self: &Arc<Self>) -> Option<RefitSlot> {
        self.refitting
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .ok()
            .map(|_| RefitSlot(self.clone()))
    }

    pub fn store(&self, fit: DrainFit, watermark: Watermark, at: i64) -> Arc<DrainFit> {
        let fit = Arc::new(fit);
        if let Ok(mut held) = self.held.write() {
            *held = Some(Held {
                fit: fit.clone(),
                watermark,
                checked_at: at,
            });
        }
        fit
    }

    pub fn unchanged(&self, at: i64) {
        if let Ok(mut held) = self.held.write() {
            if let Some(held) = held.as_mut() {
                held.checked_at = at;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_refit_is_due_when_empty_then_once_per_interval_and_single_flight() {
        let book = Arc::new(DrainBook::new());
        assert!(book.due(0));
        assert!(book.fit().is_none());
        let slot = book.claim().unwrap();
        assert!(book.claim().is_none(), "one refit at a time");
        let watermark = Watermark {
            reading_id: 7,
            rollup_bucket: 3600,
            rollup_events: 9,
        };
        book.store(DrainFit::default(), watermark, 1_000);
        drop(slot);
        assert!(book.claim().is_some(), "the slot frees on drop");
        assert_eq!(book.watermark(), Some(watermark));
        assert!(!book.due(1_000 + REFIT_INTERVAL_SECS - 1));
        assert!(book.due(1_000 + REFIT_INTERVAL_SECS));
        book.unchanged(5_000);
        assert!(!book.due(5_000 + 1));
        assert!(book.fit().is_some());
    }
}
