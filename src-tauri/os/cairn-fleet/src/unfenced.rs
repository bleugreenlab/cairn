use std::path::Path;

use serde::{Deserialize, Serialize};

pub const SETTING: &str = "cairn://settings/unfencedExecutors";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnfencedMachine {
    pub executor_id: String,
    pub name: String,
    pub gap: String,
}

impl UnfencedMachine {
    pub fn note(&self) -> String {
        format!(
            "**No sandbox:** **{}** can't fence commands ({}), and the operator allows that there in {SETTING}.",
            self.name, self.gap
        )
    }
}

pub fn forget(config_dir: &Path, executor_id: &str) {
    let forgotten = cairn_config::settings::mutate_unfenced_executors(config_dir, |entries| {
        entries.retain(|entry| entry.executor_id != executor_id);
        Ok(())
    });
    if let Err(error) = forgotten {
        tracing::warn!(
            %error,
            executor_id,
            "could not drop the removed machine's unfencedExecutors entry; a new enrollment does not match it"
        );
    }
}
