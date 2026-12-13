//! [`LocalSessionHost`]: sessions run as children of this process.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cairn_platform::services::process::{ChildProcess, ProcessSpawner, SpawnConfig, SpawnPriority};

use crate::interface::session::{Cli, CodexModels, SessionError, SessionHost};
use crate::interface::LOCAL_HOST;
use crate::managed::{InstallProgress, ManagedTool, ManagedTools};
use crate::session::codex::{home, models};

/// The [`SessionHost`] for sessions whose processes run on this machine:
/// every CLI is the managed copy Cairn installed, spawned through the host's
/// [`ProcessSpawner`], and Codex runs in the `CODEX_HOME` the host names.
pub struct LocalSessionHost {
    process: Arc<dyn ProcessSpawner>,
    codex_home: PathBuf,
    managed: ManagedTools,
}

impl LocalSessionHost {
    /// Spawn through `process`, and keep Codex's home at `codex_home` (which
    /// must be the host's own, never the user's `~/.codex`; see [`home`]).
    /// Each CLI resolves to the one `managed` installs; a CLI on the `PATH`
    /// is never consulted.
    pub fn new(
        process: Arc<dyn ProcessSpawner>,
        codex_home: impl Into<PathBuf>,
        managed: ManagedTools,
    ) -> Self {
        Self {
            process,
            codex_home: codex_home.into(),
            managed,
        }
    }

    pub fn codex_home(&self) -> &Path {
        &self.codex_home
    }

    /// The managed CLIs this host launches.
    pub fn managed(&self) -> &ManagedTools {
        &self.managed
    }
}

impl SessionHost for LocalSessionHost {
    fn name(&self) -> &str {
        LOCAL_HOST
    }

    fn resolve_cli(&self, cli: Cli) -> Result<String, SessionError> {
        self.resolve_cli_waiting(cli, &mut |_| {}, &|| true)
    }

    fn resolve_cli_waiting(
        &self,
        cli: Cli,
        on_wait: &mut dyn FnMut(InstallProgress),
        still_wanted: &dyn Fn() -> bool,
    ) -> Result<String, SessionError> {
        resolve_managed(self.managed.get(cli), on_wait, still_wanted)
    }

    /// Every Claude process and Codex app-server, per run or pooled, starts
    /// here. It inherits this runner's environment, so whatever credential
    /// that holds is removed here, after the launch's own overlay
    /// (`cairn_common::auth::FORBIDDEN_LAUNCH_ENV`). And it runs below this
    /// runner, which every agent's tool calls go through
    /// ([`SpawnPriority::Agent`]).
    fn spawn(&self, mut config: SpawnConfig) -> Result<Box<dyn ChildProcess>, String> {
        config.env_remove.extend(
            cairn_common::auth::FORBIDDEN_LAUNCH_ENV
                .iter()
                .map(|name| name.to_string()),
        );
        self.process.spawn(config.priority(SpawnPriority::Agent))
    }

    fn prepare_codex_home(&self, models: CodexModels<'_>) -> Result<String, SessionError> {
        if let CodexModels::Refresh { login } = models {
            let codex_path = self.resolve_cli(Cli::Codex)?;
            models::refresh_codex_model_cache(
                &codex_path,
                &self.codex_home,
                login,
                &HashMap::new(),
            )
            .map_err(SessionError::Setup)?;
        }
        home::write_codex_config(&self.codex_home).map_err(SessionError::Setup)
    }

    /// The managed `agy` the operator installed. Never installed here, never
    /// an `agy` on the `PATH`, and never the operator's own install.
    #[cfg(not(windows))]
    fn resolve_agy(&self) -> Result<String, SessionError> {
        resolve_managed(&self.managed.agy, &mut |_| {}, &|| true)
    }

    #[cfg(not(windows))]
    fn prepare_agy(&self, home: &str, residence: &str) -> Result<(), SessionError> {
        crate::session::agy::launch::prepare_dirs(Path::new(home), Path::new(residence))
            .map_err(SessionError::Setup)
    }

    fn place_file(&self, dir: &str, name: &str, contents: &[u8]) -> Result<String, String> {
        let dir = Path::new(dir);
        std::fs::create_dir_all(dir)
            .map_err(|e| format!("Failed to create directory {dir:?}: {e}"))?;
        let path = dir.join(name);
        std::fs::write(&path, contents)
            .map_err(|e| format!("Failed to write file {path:?}: {e}"))?;
        log::debug!("Placed {:?} ({} bytes)", path, contents.len());
        Ok(path.to_string_lossy().into_owned())
    }
}

/// `tool`'s active release, or the install the operator started, waited on.
/// Every session, sign-in and usage probe resolves here, and none of them
/// installs: a tool with nothing on disk refuses as not installed.
fn resolve_managed(
    tool: &Arc<ManagedTool>,
    on_wait: &mut dyn FnMut(InstallProgress),
    still_wanted: &dyn Fn() -> bool,
) -> Result<String, SessionError> {
    tool.resolve_waiting(on_wait, still_wanted)
        .map(|resolved| resolved.path.to_string_lossy().into_owned())
        .map_err(|error| {
            // An abandoned wait is not a failed install: nothing for the
            // transcript to report as one.
            if error.is_cancelled() {
                SessionError::Setup(error.to_string())
            } else {
                SessionError::CliInstallFailed(error.to_string())
            }
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::managed::ManagedTools;
    use cairn_platform::services::process::RecordingProcessSpawner;

    #[test]
    fn every_session_process_is_spawned_at_agent_priority() {
        let recorder = RecordingProcessSpawner::new();
        let home = tempfile::tempdir().unwrap();
        let host = LocalSessionHost::new(
            Arc::new(recorder.clone()),
            home.path(),
            ManagedTools::for_host(),
        );
        host.spawn(SpawnConfig::new("claude")).unwrap();
        assert_eq!(recorder.spawned()[0].priority, SpawnPriority::Agent);
    }

    /// A session CLI writes its own home (Claude's `~/.claude`, agy's
    /// `~/.gemini/antigravity-cli`, where agy persists the conversations
    /// `--conversation` resumes). The batch fence refuses those writes, so a
    /// session process must never be spawned fenced: measured, agy under the
    /// fence keeps no conversation and every resume answers `not found`.
    #[test]
    fn session_processes_are_never_spawned_fenced() {
        let recorder = RecordingProcessSpawner::new();
        let home = tempfile::tempdir().unwrap();
        let host = LocalSessionHost::new(
            Arc::new(recorder.clone()),
            home.path(),
            ManagedTools::for_host(),
        );
        host.spawn(SpawnConfig::new("agy")).unwrap();
        assert!(!recorder.spawned()[0].confinement.is_fenced());
    }
}
