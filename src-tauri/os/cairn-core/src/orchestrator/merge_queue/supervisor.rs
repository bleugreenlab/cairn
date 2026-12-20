//! The merge queue's supervisor (docs/checks.md, "Merge queue"): one
//! [`driver::run`] per project whose settings at the default tip let the
//! queue run.
//!
//! Each pass reaps drivers that stopped, enumerates every project, and starts
//! a driver for one that opted in while every port is installed and main's
//! backstop is wired. A project's settings are re-read only when its default
//! tip moves, so an unchanged project costs one bookmark read per pass.
//! Reasons are logged only when they change, never per pass.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use cairn_db::storage::RowExt;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use super::driver;
use super::ports::{self, MissingPort};
use super::scope::{queue_settings_at, SettingsReadError};
use crate::config::project_settings::MergeQueueSettings;
use crate::orchestrator::Orchestrator;

/// How often the supervisor looks at every project.
pub const SCAN_INTERVAL: Duration = Duration::from_secs(30);
/// How long shutdown waits for running drivers to return.
const DRIVER_DRAIN: Duration = Duration::from_secs(10);
/// The logged state of a project with a running driver.
const RUNNING: &str = "running";

impl Orchestrator {
    /// Start the merge queue's supervisor. Execution hosts only, once startup
    /// recovery is ready.
    pub fn spawn_merge_queue_supervisor(&self, shutdown: watch::Receiver<bool>) -> JoinHandle<()> {
        cairn_common::task::spawn(run(self.clone(), shutdown, SCAN_INTERVAL))
    }

    /// Whether a merge queue driver runs for `project_id`.
    pub fn merge_queue_driver_running(&self, project_id: &str) -> bool {
        self.merge_queue_ports().driver_running(project_id)
    }
}

/// Scan every `interval` until `shutdown`, then wait briefly for the drivers,
/// which watch the same signal.
pub async fn run(orch: Orchestrator, mut shutdown: watch::Receiver<bool>, interval: Duration) {
    let mut supervisor = Supervisor::default();
    loop {
        if *shutdown.borrow() {
            break;
        }
        supervisor.scan(&orch, &shutdown).await;
        tokio::select! {
            _ = tokio::time::sleep(interval) => {}
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
        }
    }
    supervisor.join_drivers(DRIVER_DRAIN).await;
}

/// What one pass found.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ScanReport {
    /// Projects whose driver this pass started.
    pub started: Vec<String>,
    /// Projects whose driver was already running.
    pub running: Vec<String>,
    /// Projects that opted in but may not run yet, with why.
    pub blocked: Vec<(String, Vec<MissingPort>)>,
    /// Projects whose settings could not be read, with why.
    pub unreadable: Vec<(String, String)>,
}

struct Project {
    id: String,
    repo_path: String,
    default_branch: String,
}

/// The supervisor's memory between passes.
#[derive(Default)]
pub struct Supervisor {
    drivers: HashMap<String, JoinHandle<Result<(), String>>>,
    /// Each project's last-read default tip and the settings it carried.
    tips: HashMap<String, (String, Result<MergeQueueSettings, String>)>,
    /// The state last logged per project, so a reason is logged once.
    last_logged: HashMap<String, String>,
    /// The last error each project's driver stopped with.
    last_exit: HashMap<String, String>,
    enumeration_failure: Option<String>,
}

impl Supervisor {
    /// One pass over every project.
    pub async fn scan(
        &mut self,
        orch: &Orchestrator,
        shutdown: &watch::Receiver<bool>,
    ) -> ScanReport {
        let mut report = ScanReport::default();
        self.reap().await;
        let projects = self.projects(orch).await;
        let listed: HashSet<&str> = projects.iter().map(|project| project.id.as_str()).collect();
        self.tips.retain(|id, _| listed.contains(id.as_str()));
        self.last_logged
            .retain(|id, _| listed.contains(id.as_str()));
        self.last_exit.retain(|id, _| listed.contains(id.as_str()));
        for project in &projects {
            self.consider(orch, shutdown, project, &mut report).await;
        }
        report
    }

    /// Take every finished driver's result.
    async fn reap(&mut self) {
        let finished: Vec<String> = self
            .drivers
            .iter()
            .filter(|(_, handle)| handle.is_finished())
            .map(|(id, _)| id.clone())
            .collect();
        for id in finished {
            let Some(handle) = self.drivers.remove(&id) else {
                continue;
            };
            match handle.await {
                Ok(Ok(())) => {
                    log::debug!("merge queue {id}: driver stopped");
                    self.last_exit.remove(&id);
                }
                Ok(Err(error)) => {
                    if self.last_exit.get(&id) != Some(&error) {
                        log::info!("merge queue {id}: driver stopped: {error}");
                        self.last_exit.insert(id.clone(), error);
                    }
                }
                Err(error) => {
                    let error = format!("driver task ended abnormally: {error}");
                    if self.last_exit.get(&id) != Some(&error) {
                        log::warn!("merge queue {id}: {error}");
                        self.last_exit.insert(id.clone(), error);
                    }
                }
            }
        }
    }

    /// Every project with a repository and a default branch, across every
    /// database. A database that cannot be read is skipped for this pass.
    async fn projects(&mut self, orch: &Orchestrator) -> Vec<Project> {
        let mut projects = Vec::new();
        let mut failure = None;
        for db in orch.db.all_dbs().await {
            let rows = db
                .query_all(
                    "SELECT id, repo_path, default_branch FROM projects WHERE repo_path != '' AND default_branch IS NOT NULL",
                    (),
                    |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
                )
                .await;
            match rows {
                Ok(rows) => {
                    projects.extend(rows.into_iter().map(|(id, repo_path, default_branch)| {
                        Project {
                            id,
                            repo_path,
                            default_branch,
                        }
                    }))
                }
                Err(error) => failure = Some(error.to_string()),
            }
        }
        if failure != self.enumeration_failure {
            if let Some(error) = &failure {
                log::warn!("merge queue supervisor: a project database is unreadable: {error}");
            }
            self.enumeration_failure = failure;
        }
        projects
    }

    async fn consider(
        &mut self,
        orch: &Orchestrator,
        shutdown: &watch::Receiver<bool>,
        project: &Project,
        report: &mut ScanReport,
    ) {
        let id = &project.id;
        // The handle covers the window between spawning a driver and its
        // claim; the claim covers a driver something else started.
        if self.drivers.contains_key(id) || orch.merge_queue_ports().driver_running(id) {
            report.running.push(id.clone());
            return;
        }
        let settings = match self.settings(orch, project).await {
            Ok(settings) => settings,
            Err(error) => {
                if self.note(id, &error) {
                    log::info!("merge queue {id}: not running, its settings do not read: {error}");
                }
                report.unreadable.push((id.clone(), error));
                return;
            }
        };
        if !settings.enabled {
            self.last_logged.remove(id);
            return;
        }
        if let Err(missing) = ports::capabilities(orch, &settings) {
            let reason = missing
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join("; ");
            if self.note(id, &reason) {
                if missing == [MissingPort::Backstop] {
                    log::debug!("merge queue {id}: waiting: {reason}");
                } else {
                    log::info!("merge queue {id}: not running: {reason}");
                }
            }
            report.blocked.push((id.clone(), missing));
            return;
        }
        if *shutdown.borrow() {
            return;
        }
        let handle =
            cairn_common::task::spawn(driver::run(orch.clone(), id.clone(), shutdown.clone()));
        self.drivers.insert(id.clone(), handle);
        if self.note(id, RUNNING) {
            log::info!("merge queue {id}: driver started");
        }
        report.started.push(id.clone());
    }

    /// The project's queue settings at its default tip, read again only when
    /// the tip moved. A Git read failure is not remembered: the next pass
    /// reads the same tip again.
    async fn settings(
        &mut self,
        orch: &Orchestrator,
        project: &Project,
    ) -> Result<MergeQueueSettings, String> {
        let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
        let store =
            cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(&project.repo_path));
        let branch = project.default_branch.clone();
        let tip = tokio::task::spawn_blocking(move || {
            cairn_core_base::jj::default_base_commit(&jj, &store, &branch)
        })
        .await
        .map_err(|error| format!("read the default bookmark: {error}"))??
        .ok_or_else(|| format!("the store has no `{}` bookmark", project.default_branch))?;
        if let Some((cached, settings)) = self.tips.get(&project.id) {
            if *cached == tip {
                return settings.clone();
            }
        }
        let git_dir = PathBuf::from(&project.repo_path).join(".git");
        let at = tip.clone();
        let settings = tokio::task::spawn_blocking(move || queue_settings_at(&git_dir, &at))
            .await
            .map_err(|error| format!("read the queue's settings: {error}"))?;
        match settings {
            Err(SettingsReadError::Git(error)) => {
                self.tips.remove(&project.id);
                Err(error)
            }
            settings => {
                let settings = settings.map_err(|error| error.message().to_string());
                self.tips
                    .insert(project.id.clone(), (tip, settings.clone()));
                settings
            }
        }
    }

    /// Record `state` as `id`'s logged state; true when it changed.
    fn note(&mut self, id: &str, state: &str) -> bool {
        if self.last_logged.get(id).map(String::as_str) == Some(state) {
            return false;
        }
        self.last_logged.insert(id.to_string(), state.to_string());
        true
    }

    /// Wait up to `limit` for every driver to return.
    pub async fn join_drivers(&mut self, limit: Duration) {
        let drivers: Vec<_> = self.drivers.drain().collect();
        let joined = tokio::time::timeout(
            limit,
            futures_util::future::join_all(drivers.into_iter().map(|(_, handle)| handle)),
        )
        .await;
        if joined.is_err() {
            log::info!("merge queue supervisor: drivers still running at shutdown");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::test_repo::Repo;
    use super::*;

    #[test]
    fn settings_at_a_tip_read_the_one_config_file() {
        let repo = Repo::new();
        let bare = repo.commit("seed.rs", "base\n");
        assert_eq!(
            queue_settings_at(&repo.git_dir(), &bare),
            Ok(MergeQueueSettings::default())
        );

        let enabled = repo.commit(
            ".cairn/config.yaml",
            "mergeQueue:\n  enabled: true\n  noticeThread: devops\n",
        );
        let settings = queue_settings_at(&repo.git_dir(), &enabled).unwrap();
        assert!(settings.enabled);
        assert_eq!(settings.notice_thread.as_deref(), Some("devops"));

        let typo = repo.commit(".cairn/config.yaml", "mergeQueue:\n  enabeld: true\n");
        let Err(SettingsReadError::Invalid(error)) = queue_settings_at(&repo.git_dir(), &typo)
        else {
            panic!("a typo is a config that does not load");
        };
        assert!(error.contains("enabeld"), "{error}");

        assert!(matches!(
            queue_settings_at(&repo.git_dir(), "0000000000000000000000000000000000000000"),
            Err(SettingsReadError::Git(_))
        ));
    }
}
