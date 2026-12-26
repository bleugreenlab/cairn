use serde::Serialize;
use std::sync::{Arc, RwLock};

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum ExpectedRelease {
    At(i64),
    Text(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hold {
    pub id: String,
    pub project_id: Option<String>,
    pub reason: String,
    pub expected_release: Option<ExpectedRelease>,
    pub override_label: Option<String>,
    pub source_uri: Option<String>,
    pub opened_at: i64,
    pub released_at: Option<i64>,
}

pub trait HoldSource: Send + Sync {
    fn name(&self) -> &'static str;
    fn holds(&self, project_id: &str) -> Vec<Hold>;
    fn override_hold(&self, _hold_id: &str) -> Result<(), String> {
        Err(format!("{} offers no override", self.name()))
    }
}

#[derive(Default)]
pub struct HoldRegistry {
    sources: RwLock<Vec<Arc<dyn HoldSource>>>,
}

impl HoldRegistry {
    #[doc(hidden)]
    pub fn register(&self, source: Arc<dyn HoldSource>) {
        if let Ok(mut sources) = self.sources.write() {
            sources.retain(|existing| existing.name() != source.name());
            sources.push(source);
        }
    }

    pub fn holds_for(&self, project_id: &str) -> Vec<(&'static str, Hold)> {
        let Ok(sources) = self.sources.read() else {
            return Vec::new();
        };
        sources
            .iter()
            .flat_map(|source| {
                let name = source.name();
                source
                    .holds(project_id)
                    .into_iter()
                    .filter(|hold| {
                        hold.project_id
                            .as_deref()
                            .is_none_or(|owner| owner == project_id)
                    })
                    .map(move |hold| (name, hold))
            })
            .collect()
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn override_hold_for_test(&self, source: &str, hold_id: &str) -> Result<(), String> {
        self.override_hold(source, hold_id)
    }

    pub(crate) fn override_hold(&self, source: &str, hold_id: &str) -> Result<(), String> {
        let found = self.sources.read().ok().and_then(|sources| {
            sources
                .iter()
                .find(|candidate| candidate.name() == source)
                .cloned()
        });
        match found {
            Some(source) => source.override_hold(hold_id),
            None => Err(format!("no hold source named {source}")),
        }
    }
}
