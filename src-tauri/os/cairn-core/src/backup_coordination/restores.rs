use std::collections::BTreeMap;
use std::sync::Mutex;

use cairn_core_base::backup::now_ms;
use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum RestoreKind {
    Restore,
    Verify,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum RestoreState {
    Running,
    Ok,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RestoreStatus {
    pub id: String,
    pub kind: RestoreKind,
    pub stream: &'static str,
    pub subject: String,
    pub snapshot_id: String,
    pub into: Option<String>,
    pub state: RestoreState,
    pub report: Option<String>,
    pub error: Option<String>,
    pub started_at: i64,
    pub finished_at: Option<i64>,
}

#[derive(Default)]
pub struct Restores(Mutex<BTreeMap<String, RestoreStatus>>);

impl Restores {
    pub fn record(&self, status: RestoreStatus) {
        self.0.lock().unwrap().insert(status.id.clone(), status);
    }

    pub fn settle(&self, id: &str, outcome: Result<String, String>) {
        if let Some(status) = self.0.lock().unwrap().get_mut(id) {
            status.finished_at = Some(now_ms());
            match outcome {
                Ok(report) => {
                    status.state = RestoreState::Ok;
                    status.report = Some(report);
                }
                Err(error) => {
                    status.state = RestoreState::Failed;
                    status.error = Some(error);
                }
            }
        }
    }

    pub fn all(&self) -> Vec<RestoreStatus> {
        let mut all: Vec<RestoreStatus> = self.0.lock().unwrap().values().cloned().collect();
        all.sort_by_key(|status| std::cmp::Reverse(status.started_at));
        all
    }

    pub fn get(&self, id: &str) -> Option<RestoreStatus> {
        self.0.lock().unwrap().get(id).cloned()
    }
}
