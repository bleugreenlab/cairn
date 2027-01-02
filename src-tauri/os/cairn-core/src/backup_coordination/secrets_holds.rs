use std::collections::BTreeMap;
use std::sync::Mutex;

use crate::notifications::{Hold, HoldSource};

pub const SECRETS_HOLD_SOURCE: &str = "secret_store_backup";

#[derive(Default)]
pub struct SecretsHolds {
    refresh: tokio::sync::Mutex<()>,
    holds: Mutex<BTreeMap<String, Hold>>,
}

impl HoldSource for SecretsHolds {
    fn name(&self) -> &'static str {
        SECRETS_HOLD_SOURCE
    }

    fn holds(&self, _project_id: &str) -> Vec<Hold> {
        self.holds.lock().unwrap().values().cloned().collect()
    }
}

impl SecretsHolds {
    pub async fn refreshing(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.refresh.lock().await
    }

    pub fn open_destinations(&self) -> Vec<String> {
        self.holds.lock().unwrap().keys().cloned().collect()
    }

    pub fn set(&self, id: &str, open: Option<Hold>) -> bool {
        let mut holds = self.holds.lock().unwrap();
        let Some(mut hold) = open else {
            return holds.remove(id).is_some();
        };
        if let Some(held) = holds.get(id) {
            hold.opened_at = held.opened_at;
        }
        if holds.get(id) == Some(&hold) {
            return false;
        }
        holds.insert(id.to_string(), hold);
        true
    }
}
