mod live_secrets;

use std::sync::atomic::{AtomicU64, Ordering};

use cairn_common::security::registry::{ExportInventoryError, ExportMatchSeed, ExportMatcher};
use cairn_common::workspace_teardown::export::{ExportError, SecretLocator};
use serde_json::{Map, Value};

use crate::orchestrator::Orchestrator;

// WHY: the one way a live credential leaves the engine for an export. The seed answers only whether
// text contains a value, and gives none of them back.
pub async fn live_credentials(
    orch: &Orchestrator,
    lenient: bool,
) -> Result<ExportScrubSeed, ExportError> {
    let seed = if lenient {
        ExportScrubSeed::lenient()
    } else {
        ExportScrubSeed::default()
    };
    live_secrets::collect(orch, seed).await
}

#[derive(Default)]
#[doc(hidden)]
pub struct ExportScrubSeed {
    seed: ExportMatchSeed,
    lenient: bool,
}

impl ExportScrubSeed {
    pub(crate) fn lenient() -> Self {
        Self {
            seed: ExportMatchSeed::default(),
            lenient: true,
        }
    }

    pub(crate) fn add_credential(
        &mut self,
        locator: &SecretLocator,
        value: &[u8],
    ) -> Result<(), ExportError> {
        if self.lenient {
            return self.add_sensitive(value);
        }
        self.seed
            .add_credential(value)
            .map_err(|error| match error {
                ExportInventoryError::Unmatchable => ExportError::Scrub {
                    locator: Some(locator.clone()),
                },
                ExportInventoryError::Limit => ExportError::scrub(),
            })
    }

    #[doc(hidden)]
    pub fn add_sensitive(&mut self, value: &[u8]) -> Result<(), ExportError> {
        self.seed
            .add_sensitive(value)
            .map_err(|_| ExportError::scrub())
    }

    #[doc(hidden)]
    pub fn finish(self) -> Result<ExportScrub, ExportError> {
        Ok(ExportScrub {
            matcher: self.seed.finish().map_err(|_| ExportError::scrub())?,
            replacements: AtomicU64::new(0),
        })
    }
}

pub struct ExportScrub {
    matcher: ExportMatcher,
    replacements: AtomicU64,
}

impl ExportScrub {
    pub fn text(&self, value: String) -> String {
        let observed = self.matcher.observe(value);
        let count = observed
            .detections()
            .entries()
            .iter()
            .map(|entry| entry.count as u64)
            .sum();
        self.replacements.fetch_add(count, Ordering::Relaxed);
        observed.into_inner()
    }

    #[doc(hidden)]
    pub fn is_unchanged(&self, value: &str) -> bool {
        self.matcher
            .observe(value.to_owned())
            .detections()
            .is_empty()
    }

    pub fn replacements(&self) -> u64 {
        self.replacements.load(Ordering::Relaxed)
    }

    pub fn json(&self, value: Value) -> Value {
        match value {
            Value::String(text) => Value::String(self.text(text)),
            Value::Array(items) => {
                Value::Array(items.into_iter().map(|item| self.json(item)).collect())
            }
            Value::Object(fields) => {
                let mut clean = Map::new();
                for (key, item) in fields {
                    let base = self.text(key);
                    let mut key = base.clone();
                    let mut suffix = 2;
                    while clean.contains_key(&key) {
                        key = format!("{base} ({suffix})");
                        suffix += 1;
                    }
                    clean.insert(key, self.json(item));
                }
                Value::Object(clean)
            }
            other => other,
        }
    }

    pub fn checked_json(&self, value: Value) -> Result<String, ExportError> {
        let clean = self.json(value);
        let rendered = serde_json::to_string_pretty(&clean).map_err(|_| ExportError::scrub())?;
        self.check_rendered(rendered)
    }

    pub fn check_rendered(&self, rendered: String) -> Result<String, ExportError> {
        if self.is_unchanged(&rendered) {
            Ok(rendered)
        } else {
            Err(ExportError::scrub())
        }
    }
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod testing {
    use super::*;

    pub fn lenient_seed() -> ExportScrubSeed {
        ExportScrubSeed::lenient()
    }

    pub fn add_credential(
        seed: &mut ExportScrubSeed,
        locator: &SecretLocator,
        value: &[u8],
    ) -> Result<(), ExportError> {
        seed.add_credential(locator, value)
    }

    pub fn checked_json(scrub: &ExportScrub, value: Value) -> Result<String, ExportError> {
        scrub.checked_json(value)
    }
}
