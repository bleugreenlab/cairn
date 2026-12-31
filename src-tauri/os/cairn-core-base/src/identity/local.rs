use super::GitIdentity;
use cairn_models::accounts::*;
use std::path::Path;

pub fn credential_store_from_git_config(config_dir: &Path) -> CredentialStore {
    empty_store_from_git_config(config_dir)
}

pub fn provider_metadata_from_git_config(config_dir: &Path) -> ProviderMetadata {
    ProviderMetadata::from(empty_store_from_git_config(config_dir))
}

fn empty_store_from_git_config<S>(config_dir: &Path) -> CredentialStore<S> {
    let name = git_config_value("user.name").unwrap_or_default();
    let email = git_config_value("user.email").unwrap_or_default();

    CredentialStore {
        config_dir: config_dir.to_path_buf(),
        user_id: format!("local-{}", uuid::Uuid::new_v4()),
        accounts: vec![],
        git_identities: vec![GitIdentity {
            id: format!("gi_{}", uuid::Uuid::new_v4()),
            label: "Default".to_string(),
            name,
            email,
            sort_order: 0,
        }],
        project_overrides: Default::default(),
        retired_logins: Vec::new(),
    }
}

fn git_config_value(key: &str) -> Option<String> {
    cairn_common::git_command::git()
        .args(["config", "--global", key])
        .output()
        .ok()
        .and_then(|output| {
            if output.status.success() {
                let value = String::from_utf8_lossy(&output.stdout).trim().to_string();
                if value.is_empty() {
                    None
                } else {
                    Some(value)
                }
            } else {
                None
            }
        })
}
