//! Orchestrator settings and keybinds operations.

use crate::config::keybinds::{self, KeySequence, KeybindsFile};
use crate::config::settings;
use crate::models::{ChannelsConfig, Settings, UpdateSettings};

use super::Orchestrator;

/// [`Orchestrator::sandbox_deny_read`] for a configuration directory, for
/// callers that hold the directory rather than the orchestrator (search's
/// file source, which applies it at ingest).
pub(crate) fn sandbox_deny_read_paths(config_dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut paths = settings::load_sandbox_deny_read(config_dir);
    let credential = crate::authorization::protected::operator_credential_path(config_dir);
    if !paths.contains(&credential) {
        paths.push(credential);
    }
    paths
}

// Keep token resolution behind this closure: on macOS, merely reading a stored
// token can open a keychain authorization dialog and block headless runners.
fn validate_telegram_channel_update(
    channels: Option<&ChannelsConfig>,
    token: impl FnOnce() -> Result<Option<crate::security::BrokeredSecret>, String>,
) -> Result<(), String> {
    let Some(channels) = channels else {
        return Ok(());
    };
    let Some(token) = token()? else {
        return Ok(());
    };

    if let Some(error) = crate::channels::telegram_identity_error_for_brokered_token(
        &channels.telegram.chat_id,
        &channels.telegram.allow_from,
        &token,
    ) {
        return Err(error);
    }
    Ok(())
}

impl Orchestrator {
    /// The workspace settings in `settings.yaml`, read and parsed again only
    /// when the file has changed since the last read.
    pub fn get_settings(&self) -> Settings {
        let path = settings::get_settings_path(&self.config_dir);
        self.settings_memo
            .get((), &[path], || {
                settings::load_settings_snapshot(&self.config_dir)
            })
            .unwrap_or_else(|error| {
                log::info!("Using default settings: {error}");
                settings::SettingsFile::default().to_settings()
            })
    }

    /// The providers this workspace has installed, in catalog order.
    ///
    /// Every prospective surface — model discovery, the responses catalog,
    /// picker presence — asks here rather than asking which providers Cairn
    /// supports. Reading *persisted* data (a job's model, a session's backend)
    /// asks `backends::catalog::is_supported` instead, so disabling a provider
    /// changes what can be chosen next without making history unreadable.
    pub fn enabled_providers(&self) -> Vec<String> {
        self.get_settings().enabled_providers
    }

    /// Whether this workspace has installed `backend`.
    pub fn provider_enabled(&self, backend: &str) -> bool {
        self.enabled_providers().iter().any(|key| key == backend)
    }

    /// Record which providers this workspace has installed, if it has not
    /// answered that question yet.
    ///
    /// Runs at startup, where the identity store is loaded and can say which
    /// backends the workspace's accounts serve — evidence `settings.yaml`
    /// cannot see on its own. Idempotent: once the answer is on disk, this
    /// never revisits it.
    pub fn migrate_enabled_providers(&self) -> Result<Option<Vec<String>>, String> {
        let mut credentialed: Vec<String> = self
            .get_credential_store()
            .map(|store| {
                store
                    .accounts
                    .iter()
                    .flat_map(|account| account.compatible_backends())
                    .collect()
            })
            .unwrap_or_default();
        // agy holds its own sign-in, which Cairn never reads (tenet 1472).
        // Its private home exists only once agy has run in it, which is the
        // workspace's evidence that it uses Antigravity.
        if agy_home_in_use(&cairn_common::paths::agy_home()) {
            credentialed.push(crate::backends::agy::AGY_BACKEND_KEY.to_string());
        }
        let migrated = settings::migrate_enabled_providers(&self.config_dir, &credentialed)?;
        if let Some(enabled) = &migrated {
            log::info!("Recorded installed providers for this workspace: {enabled:?}");
        }
        let retired = settings::retire_built_in_providers(&self.config_dir)?;
        if !retired.is_empty() {
            log::info!("Built-in providers left enabledProviders: {retired:?}");
        }
        if migrated.is_some() || !retired.is_empty() {
            let _ = self.services.emitter.emit(
                "config-changed",
                serde_json::json!({"entity_type": "settings"}),
            );
        }
        Ok(migrated)
    }

    /// Move a workspace configured against the retired compiled web-provider
    /// catalogs onto pack providers: stored keys move to the pack credential
    /// namespace and a selected bundled provider pack is installed, so search
    /// and fetch keep working with no click. A no-op once done, and a no-op
    /// before the desktop has recorded where the app's packs live.
    pub fn migrate_web_providers(&self) {
        let Some(resource_dir) = cairn_packs::source_dir(&self.config_dir) else {
            return;
        };
        let report = crate::web_providers::migrate_workspace(
            &cairn_core_base::services::RealGitClient,
            &cairn_core_base::services::RealFileSystem,
            &self.config_dir,
            &resource_dir,
        );
        for account in &report.keys_moved {
            log::info!("web providers: moved the key at {account} to its pack credential");
        }
        for pack in &report.installed {
            log::info!("web providers: installed `{pack}`, which this workspace had selected");
        }
        for skipped in &report.skipped {
            log::info!("web providers: left alone: {skipped}");
        }
        if report.changed() {
            self.emit_pack_registry_change();
        }
    }

    /// Write down the conversion of the retired desktop-automation toggles into
    /// machine-service selections, if it has not been written yet, and log what
    /// did not carry over exactly. Idempotent.
    pub fn migrate_desktop_automation(&self) -> Result<(), String> {
        let Some(notes) = crate::workspace::bundle::migrate_desktop_automation(
            &cairn_core_base::services::RealGitClient,
            &cairn_core_base::services::RealFileSystem,
            &self.config_dir,
        )?
        else {
            return Ok(());
        };
        log::info!("Converted buildSlots.desktopAutomation into buildSlots.machineServices");
        for note in notes {
            log::info!("desktop automation conversion: {note}");
        }
        Ok(())
    }

    /// Convert this workspace's tier grid into pools and a ladder, if it has
    /// not been converted yet, and log what did not carry over exactly.
    ///
    /// Runs at startup after the installed-provider set is recorded, since
    /// only installed providers' cells become ladder entries. Idempotent: once
    /// `models` is on disk this never revisits it. Also rewrites numeric
    /// ladder levels as band membership, and removes the per-model efforts
    /// earlier versions stored on ladder entries.
    pub fn migrate_models(&self) -> Result<Option<Vec<String>>, String> {
        let enabled = self.enabled_providers();
        let migrated = settings::migrate_models(&self.config_dir, &enabled)?;
        if let Some(notes) = &migrated {
            log::info!("Converted this workspace's model tiers to pools and a ladder");
            for note in notes {
                log::info!("model tier conversion: {note}");
            }
        }
        // A project's tier overrides convert in memory whenever they are read
        // (`effective_models`), against the workspace grid, which retiring
        // archives rather than loses. A project's config source is never
        // written to: these are the notes its conversion would give.
        let workspace_grid = settings::workspace_legacy_grid(&self.config_dir)?;
        for project in self.local_project_sources() {
            let project_id = &project.project_id;
            let file =
                cairn_config::project_settings::load_project_settings_read_only(&project.source());
            if file.models.is_some() {
                continue;
            }
            if let Some((_, notes)) = cairn_config::project_settings::convert_project_tiers(
                &file,
                &workspace_grid,
                &enabled,
            ) {
                log::info!(
                    "Project {project_id}'s model tiers convert to a models overlay in memory; its .cairn/config.yaml is left as written"
                );
                for note in notes {
                    log::info!("model tier conversion ({project_id}): {note}");
                }
            }
        }
        let retired = settings::retire_tier_keys(&self.config_dir)?;
        if retired {
            log::info!("Removed the retired tier grid from this workspace's settings");
        }
        let levels_retired = settings::retire_ladder_levels(&self.config_dir)?;
        if levels_retired {
            log::info!(
                "Converted this workspace's ladder levels to band membership; the old block is kept in {}",
                settings::RETIRED_LEVELS_FILE
            );
        }
        let efforts_retired = settings::retire_rung_efforts(&self.config_dir)?;
        if efforts_retired {
            log::info!(
                "Removed per-model efforts from this workspace's ladder; effort now comes from each launch's task, else its provider's default"
            );
        }
        if migrated.is_some() || retired || levels_retired || efforts_retired {
            let _ = self.services.emitter.emit(
                "config-changed",
                serde_json::json!({"entity_type": "settings"}),
            );
        }
        Ok(migrated)
    }

    /// The resolved config source of every project with a checkout on this
    /// machine. A project whose source cannot be resolved is skipped with its
    /// reason logged, never read from its checkout by default.
    fn local_project_sources(
        &self,
    ) -> Vec<crate::config::project_source_context::ProjectSourceContext> {
        let db = self.db.local.clone();
        let projects = cairn_db::storage::run_db_blocking(move || async move {
            cairn_core_base::projects::crud::list_db(&db)
                .await
                .map_err(|error| error.to_string())
        })
        .unwrap_or_default();
        projects
            .into_iter()
            .filter_map(|project| {
                let context =
                    crate::config::project_source_context::ProjectSourceContext::load_in_blocking(
                        &self.db.local,
                        &self.config_dir,
                        &project.id,
                    )
                    .inspect_err(|error| {
                        log::debug!(
                            "model tier conversion skips project {}: {error}",
                            project.id
                        )
                    })
                    .ok()?;
                context.checkout.exists().then_some(context)
            })
            .collect()
    }

    /// The OS-sandbox read denylist for executor cells: the configured
    /// `sandboxDenyRead` (or the narrow built-in default of external secret
    /// stores), plus the desktop operator credential.
    ///
    /// The credential is appended unconditionally rather than added to the
    /// default list, because the default list is *replaced* wholesale when
    /// `sandboxDenyRead` is configured. A denylist entry an operator can
    /// remove by editing settings would be one an agent could remove by
    /// getting one settings write approved, which is the reverse of the
    /// dependency this credential is supposed to have.
    pub fn sandbox_deny_read(&self) -> Vec<std::path::PathBuf> {
        sandbox_deny_read_paths(&self.config_dir)
    }

    /// Update settings with partial input.
    pub fn update_settings(&self, input: UpdateSettings) -> Result<Settings, String> {
        self.with_embedding_settings_fence_sync(input, |input| {
            self.update_settings_under_fence(input)
        })
    }

    fn with_embedding_settings_fence_sync(
        &self,
        input: UpdateSettings,
        apply: impl FnOnce(UpdateSettings) -> Result<Settings, String>,
    ) -> Result<Settings, String> {
        let _transition = if input.embedding_model.is_some() {
            Some(self.embed_space.lock.try_lock().map_err(|_| {
                "An embedding model transition is committing. Try again.".to_string()
            })?)
        } else {
            None
        };
        apply(input)
    }

    /// Acquire the embedding transition fence before the workspace settings lock.
    pub async fn with_embedding_settings_fence<T>(
        &self,
        embedding_edit: bool,
        apply: impl FnOnce() -> T,
    ) -> T {
        let _transition = if embedding_edit {
            Some(self.embed_space.lock.lock().await)
        } else {
            None
        };
        apply()
    }

    /// Apply preferences after entering the embedding fence if the patch edits the model.
    pub fn update_settings_under_fence(&self, input: UpdateSettings) -> Result<Settings, String> {
        validate_telegram_channel_update(input.channels.as_ref(), || {
            crate::security::broker::web_provider_key(
                "channel/telegram",
                "BOT_TOKEN",
                "validate Telegram channel settings",
            )
        })?;
        let before = self.get_settings();
        self.refuse_unserved_model_settings(&input, &before)?;
        let embedding_edit = input.embedding_model.is_some();
        let current = settings::update_settings(&self.config_dir, input, &self.provider_names())?;
        if embedding_edit {
            self.pause_workspace_embeddings();
        }
        if current.private_dedicated_process_capacity != before.private_dedicated_process_capacity {
            self.db.local.provider_admission_changed();
        }

        // A provider just enabled has no models yet: discover them now, not at
        // the next periodic refresh, so it can be chosen at once.
        let added: Vec<String> = current
            .enabled_providers
            .iter()
            .filter(|key| !before.enabled_providers.contains(key))
            .cloned()
            .collect();
        if !added.is_empty() {
            self.spawn_provider_model_catalog_refresh(added);
        }

        if embedding_edit && current.embedding_model.is_some() {
            let orch = self.clone();
            self.spawn_detached(async move {
                if let Err(error) = orch
                    .activate_requested_embedding(crate::embeddings::Trigger::SettingsChange)
                    .await
                {
                    log::warn!("embedding setup: {error}");
                }
            });
        }

        // A changed cap seats held queue entries or unseats the lowest ones.
        // A changed paced bound starts held paced work, or stops new starts.
        if current.max_concurrent_executions != before.max_concurrent_executions
            || current.max_paced_executions != before.max_paced_executions
        {
            let orch = self.clone();
            super::spawn_onto(
                self.runtime.as_ref(),
                async move {
                    if let Err(error) = crate::execution::queue::settle(&orch).await {
                        log::warn!("queue: settling after a cap change failed: {error}");
                    }
                },
                || log::warn!("queue: could not schedule settlement after a cap change"),
            );
        }

        self.reconcile_subscription_periods();

        let orch = self.clone();
        self.spawn_detached(async move {
            if let Err(error) =
                crate::operator_requests::settings_change::close_stale_document_drafts(&orch).await
            {
                tracing::warn!(%error, "Could not close stale workspace settings drafts");
            }
        });

        // Emit config-changed event
        let _ = self.services.emitter.emit(
            "config-changed",
            serde_json::json!({"entity_type": "settings"}),
        );

        Ok(current)
    }

    /// Get current keybinds from file.
    pub fn get_keybinds(&self) -> KeybindsFile {
        keybinds::load_keybinds(&self.config_dir)
    }

    /// Set a single keybind.
    pub fn set_keybind(&self, action: &str, sequence: KeySequence) -> Result<KeybindsFile, String> {
        let mut file = keybinds::load_keybinds(&self.config_dir);
        file.set_keybind(action, sequence)?;
        keybinds::save_keybinds(&self.config_dir, &file)?;

        let _ = self.services.emitter.emit(
            "config-changed",
            serde_json::json!({"entity_type": "keybinds"}),
        );

        Ok(file)
    }

    /// Reset a single keybind to default.
    pub fn reset_keybind(&self, action: &str) -> Result<KeybindsFile, String> {
        let mut file = keybinds::load_keybinds(&self.config_dir);
        file.remove_keybind(action)?;
        keybinds::save_keybinds(&self.config_dir, &file)?;

        let _ = self.services.emitter.emit(
            "config-changed",
            serde_json::json!({"entity_type": "keybinds"}),
        );

        Ok(file)
    }

    /// Reset all keybinds to defaults.
    pub fn reset_all_keybinds(&self) -> Result<KeybindsFile, String> {
        let mut file = keybinds::load_keybinds(&self.config_dir);
        file.reset();
        keybinds::save_keybinds(&self.config_dir, &file)?;

        let _ = self.services.emitter.emit(
            "config-changed",
            serde_json::json!({"entity_type": "keybinds"}),
        );

        Ok(file)
    }

    /// Save a complete keybinds file.
    pub fn save_keybinds(&self, file: &KeybindsFile) -> Result<(), String> {
        keybinds::save_keybinds(&self.config_dir, file)?;

        let _ = self.services.emitter.emit(
            "config-changed",
            serde_json::json!({"entity_type": "keybinds"}),
        );

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_update_without_channels_does_not_request_telegram_token() {
        validate_telegram_channel_update(None, || {
            panic!("Telegram token lookup must be lazy when channels are absent")
        })
        .unwrap();
    }

    #[test]
    fn settings_update_with_channels_preserves_token_lookup_failure() {
        let error = "Keychain unavailable: unlock the login keychain".to_string();
        let result = validate_telegram_channel_update(Some(&ChannelsConfig::default()), || {
            Err(error.clone())
        });
        assert_eq!(result, Err(error));
    }

    #[test]
    fn settings_update_with_channels_requests_telegram_token() {
        let mut requested = false;

        validate_telegram_channel_update(Some(&ChannelsConfig::default()), || {
            requested = true;
            Ok(None)
        })
        .unwrap();

        assert!(requested);
    }
}

/// Whether agy has run in Cairn's private agy `home`: the directory exists
/// and holds anything at all.
fn agy_home_in_use(home: &std::path::Path) -> bool {
    std::fs::read_dir(home).is_ok_and(|mut entries| entries.next().is_some())
}

#[cfg(test)]
mod agy_home_tests {
    #[test]
    fn only_a_home_agy_has_run_in_counts() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join("agy-home");
        assert!(!super::agy_home_in_use(&home));
        std::fs::create_dir_all(&home).unwrap();
        assert!(!super::agy_home_in_use(&home));
        std::fs::create_dir_all(home.join(".gemini")).unwrap();
        assert!(super::agy_home_in_use(&home));
    }
}
