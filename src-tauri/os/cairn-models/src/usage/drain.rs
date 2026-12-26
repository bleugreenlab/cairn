use std::sync::{Arc, RwLock};
use tokio::sync::{Mutex, MutexGuard};

use cairn_models_types::drain::Watermark;

use crate::supply::SupplyModel;

pub const REFIT_INTERVAL_SECS: i64 = 15 * 60;

#[derive(Debug, Clone)]
struct Held {
    model: Arc<SupplyModel>,
    watermark: Watermark,
    checked_at: i64,
}

#[derive(Debug, Default)]
pub struct DrainBook {
    held: RwLock<Option<Held>>,
    refitting: Mutex<()>,
}

impl DrainBook {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn model(&self) -> Option<Arc<SupplyModel>> {
        self.held
            .read()
            .ok()?
            .as_ref()
            .map(|held| held.model.clone())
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

    pub fn claim(&self) -> Option<MutexGuard<'_, ()>> {
        self.refitting.try_lock().ok()
    }

    pub async fn wait_for_refit(&self) -> MutexGuard<'_, ()> {
        self.refitting.lock().await
    }

    pub fn store(&self, model: SupplyModel, watermark: Watermark, at: i64) -> Arc<SupplyModel> {
        let model = Arc::new(model);
        if let Ok(mut held) = self.held.write() {
            *held = Some(Held {
                model: model.clone(),
                watermark,
                checked_at: at,
            });
        }
        model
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
        assert!(book.model().is_none());
        let slot = book.claim().unwrap();
        assert!(book.claim().is_none(), "one refit at a time");
        let watermark = Watermark {
            reading_id: 7,
            rollup_bucket: 3600,
            rollup_events: 9,
            ..Default::default()
        };
        book.store(
            SupplyModel {
                drain: Arc::new(Default::default()),
                sizes: Default::default(),
            },
            watermark,
            1_000,
        );
        drop(slot);
        assert!(book.claim().is_some(), "the slot frees on drop");
        assert_eq!(book.watermark(), Some(watermark));
        assert!(!book.due(1_000 + REFIT_INTERVAL_SECS - 1));
        assert!(book.due(1_000 + REFIT_INTERVAL_SECS));
        book.unchanged(5_000);
        assert!(!book.due(5_000 + 1));
        assert!(book.model().is_some());
    }
}
