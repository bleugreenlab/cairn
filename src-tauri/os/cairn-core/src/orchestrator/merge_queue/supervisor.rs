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

pub const SCAN_INTERVAL: Duration = Duration::from_secs(30);
const DRIVER_DRAIN: Duration = Duration::from_secs(10);
const RUNNING: &str = "running";

impl Orchestrator {
    pub fn spawn_merge_queue_supervisor(&self, shutdown: watch::Receiver<bool>) -> JoinHandle<()> {
        cairn_common::task::spawn(run(self.clone(), shutdown, SCAN_INTERVAL))
    }

    pub fn merge_queue_driver_running(&self, project_id: &str) -> bool {
        self.merge_queue_ports().driver_running(project_id)
    }
}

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

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ScanReport {
    pub started: Vec<String>,
    pub running: Vec<String>,
    pub blocked: Vec<(String, Vec<MissingPort>)>,
    pub unreadable: Vec<(String, String)>,
}

struct Project {
    id: String,
    repo_path: String,
    default_branch: String,
}

#[derive(Default)]
pub struct Supervisor {
    drivers: HashMap<String, JoinHandle<Result<(), String>>>,
    tips: HashMap<String, (String, Result<MergeQueueSettings, String>)>,
    last_logged: HashMap<String, String>,
    last_exit: HashMap<String, String>,
    enumeration_failure: Option<String>,
}

impl Supervisor {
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

    fn note(&mut self, id: &str, state: &str) -> bool {
        if self.last_logged.get(id).map(String::as_str) == Some(state) {
            return false;
        }
        self.last_logged.insert(id.to_string(), state.to_string());
        true
    }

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
