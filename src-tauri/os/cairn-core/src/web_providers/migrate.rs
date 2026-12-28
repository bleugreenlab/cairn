use super::oauth::{adopt_legacy_record, LegacyRecordAdoption};

use std::path::Path;

use cairn_packs::provider::{self, CredentialKind, Slot};
use cairn_packs::PackItemKind;
use cairn_platform::services::{FileSystem, GitClient};

use crate::security::broker::{adopt_legacy_key, LegacyKeyAdoption};

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct MigrationReport {
    pub keys_moved: Vec<String>,
    pub oauth_moved: Vec<String>,
    pub installed: Vec<String>,
    pub skipped: Vec<String>,
}

impl MigrationReport {
    pub fn changed(&self) -> bool {
        !self.keys_moved.is_empty() || !self.oauth_moved.is_empty() || !self.installed.is_empty()
    }
}

pub fn migrate_credentials(config_dir: &Path, resource_dir: &Path) -> MigrationReport {
    let mut report = MigrationReport::default();
    let servers = crate::config::mcp_servers::load_workspace_mcp_servers(config_dir);
    for manifest in cairn_packs::discover_available_packs(resource_dir) {
        let credentials = match provider::load_pack_credentials(&manifest.root, &manifest.id) {
            Ok(credentials) => credentials,
            Err(error) => {
                log::warn!(
                    "web providers: bundled pack `{}` skipped: {error}",
                    manifest.id
                );
                continue;
            }
        };
        for credential in credentials {
            let var = match &credential.kind {
                CredentialKind::Secret { var } => var,
                CredentialKind::OAuth { .. } => {
                    for slot in &credential.accessors {
                        let legacy = format!("{}/{}", slot.as_str(), manifest.id);
                        match adopt_legacy_record(&legacy, &credential, &manifest.id) {
                            Ok(LegacyRecordAdoption::Moved) => report.oauth_moved.push(legacy),
                            Ok(LegacyRecordAdoption::Absent | LegacyRecordAdoption::Superseded) => {}
                            Err(error) => log::warn!(
                                "web providers: could not move the OAuth record at {legacy}: {error}"
                            ),
                        }
                    }
                    continue;
                }
            };
            let account = format!("{}/{var}", manifest.id);
            if servers
                .get(&manifest.id)
                .is_some_and(|server| server.referenced_vars().contains(var))
            {
                report.skipped.push(format!(
                    "{account}: the MCP server `{}` uses it",
                    manifest.id
                ));
                continue;
            }
            match adopt_legacy_key(&manifest.id, &manifest.id, &credential.name, var) {
                Ok(LegacyKeyAdoption::Moved) => report.keys_moved.push(account),
                Ok(LegacyKeyAdoption::Absent | LegacyKeyAdoption::Superseded) => {}
                Err(error) => {
                    log::warn!("web providers: could not move the key at {account}: {error}")
                }
            }
        }
    }
    report
}

pub fn migrate_workspace(
    git: &dyn GitClient,
    fs: &dyn FileSystem,
    config_dir: &Path,
    resource_dir: &Path,
) -> MigrationReport {
    let mut report = MigrationReport::default();
    for slot in Slot::ALL {
        let Some(name) = super::active_name(config_dir, slot) else {
            continue;
        };
        if super::builtin_default(slot) == Some(name.as_str())
            || cairn_packs::lock::read_lock(config_dir, &name).is_some()
        {
            continue;
        }
        let Some(manifest) = cairn_packs::available_pack(resource_dir, &name) else {
            continue;
        };
        if !matches!(
            provider::load_pack_provider(&manifest.root, &name, slot),
            Ok(Some(_))
        ) {
            continue;
        }
        if cairn_packs::lock::is_uninstalled(config_dir, &name) {
            report
                .skipped
                .push(format!("{name}: uninstalled by the operator"));
            continue;
        }
        // WHY: A session token can write slot selection, but cannot authorize installing a machine service.
        if manifest
            .items()
            .iter()
            .any(|item| item.kind == PackItemKind::Service)
        {
            log::warn!(
                "web providers: `{}` names pack `{name}`, which carries a machine service; \
                 installing it is the operator's act, so it is left for the Library",
                super::scalar_key(slot)
            );
            report
                .skipped
                .push(format!("{name}: carries a machine service"));
            continue;
        }
        match cairn_packs::sync_one_pack(git, fs, resource_dir, config_dir, &name) {
            Ok(_) => report.installed.push(name),
            Err(error) => log::warn!("web providers: could not install `{name}`: {error}"),
        }
    }
    report
}
