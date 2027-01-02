use std::path::PathBuf;
use std::sync::Mutex;

use cairn_common::installation_move::MovedSnapshot;
use cairn_core_base::backup::now_ms;
use serde::Serialize;
use tokio::sync::watch;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum ExportState {
    Running,
    Finished,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Exported {
    #[serde(flatten)]
    pub snapshot: MovedSnapshot,
    pub instance_id: String,
    pub path: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ExportStatus {
    pub move_id: String,
    pub state: ExportState,
    pub started_at: i64,
    pub finished_at: Option<i64>,
    pub exported: Option<Exported>,
    pub error: Option<String>,
}

pub struct MoveExports {
    newest: Mutex<Option<ExportStatus>>,
    cancel: watch::Sender<bool>,
    step: tokio::sync::Mutex<()>,
}

impl Default for MoveExports {
    fn default() -> Self {
        Self {
            newest: Mutex::new(None),
            cancel: watch::channel(false).0,
            step: tokio::sync::Mutex::new(()),
        }
    }
}

impl MoveExports {
    pub fn status(&self) -> Option<ExportStatus> {
        self.newest.lock().unwrap().clone()
    }

    // WHY: held by everything that changes the move's record or acts on what it says, so a reservation
    // or an approval cannot finish after the move was abandoned.
    pub async fn step(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.step.lock().await
    }

    pub fn refuse_running(&self) -> Result<(), String> {
        match self.status() {
            Some(status) if status.state == ExportState::Running => Err(
                "An export is still running. Wait for it, then approve the copy it makes".into(),
            ),
            _ => Ok(()),
        }
    }

    pub fn stop(&self) {
        self.cancel.send_replace(true);
    }

    pub fn begin(&self, move_id: String) -> (ExportStatus, Option<watch::Receiver<bool>>) {
        let mut newest = self.newest.lock().unwrap();
        if let Some(running) = newest
            .as_ref()
            .filter(|status| status.state == ExportState::Running)
        {
            return (running.clone(), None);
        }
        // WHY: an abandon that failed partway stopped the last export, and that must not stop this one.
        self.cancel.send_replace(false);
        let started = newest
            .insert(ExportStatus {
                move_id,
                state: ExportState::Running,
                started_at: now_ms(),
                finished_at: None,
                exported: None,
                error: None,
            })
            .clone();
        (started, Some(self.cancel.subscribe()))
    }

    pub fn settle(&self, outcome: Result<Exported, String>) {
        if let Some(status) = self.newest.lock().unwrap().as_mut() {
            status.finished_at = Some(now_ms());
            match outcome {
                Ok(exported) => {
                    status.state = ExportState::Finished;
                    status.exported = Some(exported);
                }
                Err(error) => {
                    status.state = ExportState::Failed;
                    status.error = Some(error);
                }
            }
        }
    }
}
