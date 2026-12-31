use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cairn_platform::services::process::{ChildProcess, ProcessSpawner, SpawnConfig, SpawnPriority};

use crate::accounts::CredentialAccess;
use crate::interface::session::{Cli, CodexModels, SessionError, SessionHost};
use crate::interface::LOCAL_HOST;
use crate::managed::{InstallProgress, ManagedTool, ManagedTools};
use crate::session::codex::{home, models};

type AgyProfileUnlock = fn(&str, CredentialAccess) -> Result<(), SessionError>;

pub struct LocalSessionHost {
    process: Arc<dyn ProcessSpawner>,
    codex_home: PathBuf,
    managed: ManagedTools,
    agy_profile_unlock: Option<AgyProfileUnlock>,
}

impl LocalSessionHost {
    pub fn new(
        process: Arc<dyn ProcessSpawner>,
        codex_home: impl Into<PathBuf>,
        managed: ManagedTools,
    ) -> Self {
        Self {
            process,
            codex_home: codex_home.into(),
            managed,
            agy_profile_unlock: None,
        }
    }

    pub fn with_agy_profile_unlock(mut self, unlock: AgyProfileUnlock) -> Self {
        self.agy_profile_unlock = Some(unlock);
        self
    }

    pub fn codex_home(&self) -> &Path {
        &self.codex_home
    }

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

    #[cfg(not(windows))]
    fn resolve_agy(&self) -> Result<String, SessionError> {
        resolve_managed(&self.managed.agy, &mut |_| {}, &|| true)
    }

    #[cfg(not(windows))]
    fn prepare_agy(&self, home: &str, residence: &str) -> Result<(), SessionError> {
        crate::session::agy::launch::prepare_legacy_dirs(
            Path::new(home),
            Path::new(residence),
            cairn_common::paths::os_home_dir().as_deref(),
        )
        .map_err(SessionError::Setup)
    }

    fn prepare_isolated_agy(
        &self,
        account_id: &str,
        home: &str,
        residence: &str,
        access: CredentialAccess,
    ) -> Result<(), SessionError> {
        let unlock = self.agy_profile_unlock.ok_or_else(|| {
            SessionError::Setup("Isolated Antigravity accounts are unavailable on this host".into())
        })?;
        let resolved = cairn_common::paths::resolve_agy_profile_home(account_id)
            .map_err(SessionError::Setup)?;
        if resolved != Path::new(home) {
            return Err(SessionError::Setup(
                "Antigravity profile home does not match its account".into(),
            ));
        }
        unlock(account_id, access)?;
        crate::session::agy::launch::prepare_residence(Path::new(residence))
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

fn resolve_managed(
    tool: &Arc<ManagedTool>,
    on_wait: &mut dyn FnMut(InstallProgress),
    still_wanted: &dyn Fn() -> bool,
) -> Result<String, SessionError> {
    tool.resolve_waiting(on_wait, still_wanted)
        .map(|resolved| resolved.path.to_string_lossy().into_owned())
        .map_err(|error| {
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
