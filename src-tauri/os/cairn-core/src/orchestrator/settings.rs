use crate::config::settings;
use crate::models::{ChannelsConfig, Settings, UpdateSettings};
use cairn_config::keybinds::{self, KeySequence, KeybindsFile};

use super::Orchestrator;

pub(crate) mod provider_enablement;

// WHY: the operator credential is appended unconditionally because a configured
// `sandboxDenyRead` replaces the default list wholesale, and an entry an operator can
// remove by editing settings is one an agent could remove with one approved settings
// write.
pub fn sandbox_deny_read_paths(config_dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut paths = settings::load_sandbox_deny_read(config_dir);
    let credential = crate::authorization::protected::operator_credential_path(config_dir);
    if !paths.contains(&credential) {
        paths.push(credential);
    }
    paths
}

// WHY: token resolution stays behind the closure so a settings save that touches no channel
// does not fail when the secret store cannot be read.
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

    pub fn enabled_providers(&self) -> Vec<String> {
        self.get_settings().enabled_providers
    }

    pub fn provider_enabled(&self, backend: &str) -> bool {
        self.enabled_providers().iter().any(|key| key == backend)
    }

    pub fn migrate_role_model_pins(&self) -> Result<(), String> {
        let changed = cairn_config::agent_pins::migrate_role_model_pins(&self.config_dir)?;
        if !changed.is_empty() {
            crate::config::commit_and_maybe_push(
                &changed,
                "cairn: carry model pins to core agent roles",
                Some(&self.config_dir),
            );
        }
        crate::notifications::upgrade::migrate(self)
    }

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
        // WHY: agy holds its own sign-in, which Cairn never reads; its private home
        // exists only once agy has run in it.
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

    pub(crate) fn adopt_web_provider_credentials(&self) {
        let Some(resource_dir) = cairn_packs::source_dir(&self.config_dir) else {
            return;
        };
        let report = crate::web_providers::migrate_credentials(&self.config_dir, &resource_dir);
        for account in &report.keys_moved {
            log::info!("web providers: moved the key at {account} to its pack credential");
        }
        for skipped in &report.skipped {
            log::info!("web providers: left alone: {skipped}");
        }
        if report.changed() {
            self.emit_pack_registry_change();
        }
    }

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

    pub fn migrate_models(&self) -> Result<Option<Vec<String>>, String> {
        let enabled = self.enabled_providers();
        let migrated = settings::migrate_models(&self.config_dir, &enabled)?;
        if let Some(notes) = &migrated {
            log::info!("Converted this workspace's model tiers to pools and a ladder");
            for note in notes {
                log::info!("model tier conversion: {note}");
            }
        }
        let workspace_grid = settings::workspace_legacy_grid(&self.config_dir)?;
        for project in self.local_project_sources() {
            let project_id = &project.project_id;
            let file = match project
                .live_config(&self.config_dir)
                .and_then(|config| config.settings())
            {
                Ok(file) => file,
                Err(error) => {
                    log::warn!("model tier conversion ({project_id}): {error}");
                    continue;
                }
            };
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

    fn local_project_sources(
        &self,
    ) -> Vec<cairn_core_base::project_source_context::ProjectSourceContext> {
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
                    cairn_core_base::project_source_context::ProjectSourceContext::load_in_blocking(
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

    pub fn sandbox_deny_read(&self) -> Vec<std::path::PathBuf> {
        sandbox_deny_read_paths(&self.config_dir)
    }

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

    pub fn update_settings_under_fence(&self, input: UpdateSettings) -> Result<Settings, String> {
        self.update_settings_under_fence_with(input, None, |input| {
            settings::update_settings(&self.config_dir, input, &self.provider_names()).map(Some)
        })
    }

    fn update_settings_under_fence_with(
        &self,
        input: UpdateSettings,
        attribution: Option<serde_json::Value>,
        persist: impl FnOnce(UpdateSettings) -> Result<Option<Settings>, String>,
    ) -> Result<Settings, String> {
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
        let Some(current) = persist(input)? else {
            return Ok(before);
        };
        if embedding_edit {
            self.pause_workspace_embeddings();
        }
        if current.private_dedicated_process_capacity != before.private_dedicated_process_capacity {
            self.db.local.provider_admission_changed();
        }

        let added: Vec<String> = current
            .enabled_providers
            .iter()
            .filter(|key| !before.enabled_providers.contains(key))
            .cloned()
            .collect();
        for removed in before
            .enabled_providers
            .iter()
            .filter(|key| !current.enabled_providers.contains(key))
        {
            self.forget_provider_models(removed);
        }
        if !added.is_empty() {
            self.spawn_provider_model_catalog_refresh(added);
        }

        if embedding_edit && current.embedding_model.is_some() {
            let orch = self.clone();
            self.spawn_detached(async move {
                if let Err(error) = orch
                    .activate_requested_embedding(cairn_embeddings::Trigger::SettingsChange)
                    .await
                {
                    log::warn!("embedding setup: {error}");
                }
            });
        }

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

        let mut event = serde_json::json!({"entity_type": "settings"});
        if let Some(attribution) = attribution {
            event["attribution"] = attribution;
        }
        let _ = self.services.emitter.emit("config-changed", event);

        Ok(current)
    }

    pub fn get_keybinds(&self) -> KeybindsFile {
        keybinds::load_keybinds(&self.config_dir)
    }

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
        let error = "Secret store unavailable: its data key cannot be read".to_string();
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
