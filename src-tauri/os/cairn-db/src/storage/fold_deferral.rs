use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::{timeout_at, Instant};

// WHY: splitting a clone of the production database took 51 to 95 s, and a fold that lands
// before the split ends stalls for longer than the split itself, so the cap sits well past it.
pub const FOLD_DEFERRAL_CAP: Duration = Duration::from_secs(300);

type Held = watch::Sender<BTreeMap<u64, Instant>>;

pub(super) struct FoldDeferrals(Arc<Held>);

impl Default for FoldDeferrals {
    fn default() -> Self {
        Self(Arc::new(watch::channel(BTreeMap::new()).0))
    }
}

impl FoldDeferrals {
    pub(super) fn defer(&self, cap: Duration) -> FoldDeferral {
        let mut id = 0;
        self.0.send_modify(|held| {
            id = held.last_key_value().map_or(0, |(last, _)| last + 1);
            held.insert(id, Instant::now() + cap);
        });
        FoldDeferral {
            id,
            held: self.0.clone(),
        }
    }

    pub(super) fn active(&self) -> bool {
        let now = Instant::now();
        self.0.borrow().values().any(|until| *until > now)
    }

    pub(super) async fn settled(&self) {
        let mut held = self.0.subscribe();
        loop {
            let last = held.borrow_and_update().values().max().copied();
            let Some(until) = last.filter(|until| *until > Instant::now()) else {
                return;
            };
            let _ = timeout_at(until, held.changed()).await;
        }
    }
}

#[must_use = "folds resume as soon as this is dropped"]
pub struct FoldDeferral {
    id: u64,
    held: Arc<Held>,
}

impl std::fmt::Debug for FoldDeferral {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FoldDeferral")
            .field("id", &self.id)
            .finish()
    }
}

impl Drop for FoldDeferral {
    fn drop(&mut self) {
        self.held.send_modify(|held| {
            held.remove(&self.id);
        });
    }
}
