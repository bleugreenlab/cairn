use serde::{Deserialize, Serialize};
use std::path::Path;

use super::crypto::{decrypt_credential, encrypt_credential, get_machine_id};
use super::{
    AccountOverrides, AccountSource, ActualTargetKind, ApiProvider, CredentialStore, CustomHeader,
    CustomModelPolicy, CustomProtocol, CustomSampling, GitIdentity, ProviderAccount, ProviderAuth,
    RetiredLogin,
};
use std::ops::Not;

pub const CREDENTIALS_FILENAME: &str = "credentials.yaml";
const LEGACY_FILENAME: &str = "identity.yaml";
const CREDENTIAL_STORE_LEASE: &str = "identity-store";

// WHY: the store lease is best-effort, so writers sharing one staged path could
// interleave bytes and rename a corrupt store into place.
static STAGE_SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn default_custom_max_output_tokens() -> i64 {
    super::DEFAULT_CUSTOM_MAX_OUTPUT_TOKENS
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct IdentityFileV1 {
    pub user_id: String,
    email: String,
    name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    claude_auth: Option<ClaudeAuthFile>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    codex_auth: Option<CodexAuthFile>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    github_token: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ClaudeAuthFile {
    OAuthToken { encrypted: String },
    ApiKey { encrypted: String },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum CodexAuthFile {
    OAuthToken { encrypted: String },
    ApiKey { encrypted: String },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CredentialStoreFile {
    version: u32,
    pub user_id: String,
    #[serde(default)]
    git_identities: Vec<GitIdentityFile>,
    #[serde(default)]
    accounts: Vec<AccountFile>,
    #[serde(default, skip_serializing_if = "std::collections::HashMap::is_empty")]
    project_overrides: std::collections::HashMap<String, AccountOverrides>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    retired_logins: Vec<RetiredLogin>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GitIdentityFile {
    id: String,
    label: String,
    name: String,
    email: String,
    sort_order: i32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProviderFile {
    Current(ApiProvider),
    RetiredBginf,
}

const RETIRED_BGINF_PROVIDER: &str = "bginf";

impl Serialize for ProviderFile {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Current(provider) => provider.serialize(serializer),
            Self::RetiredBginf => serializer.serialize_str(RETIRED_BGINF_PROVIDER),
        }
    }
}

impl<'de> Deserialize<'de> for ProviderFile {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::IntoDeserializer;
        let id = String::deserialize(deserializer)?;
        if id == RETIRED_BGINF_PROVIDER {
            return Ok(Self::RetiredBginf);
        }
        ApiProvider::deserialize(id.as_str().into_deserializer()).map(Self::Current)
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AccountFile {
    id: String,
    label: String,
    api_provider: ProviderFile,
    source: SourceFile,
    auth: AuthFile,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    project_id: Option<String>,
    sort_order: i32,
    created_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_used_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    email: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    plan: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    plan_choice: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    health: Option<super::ProviderAccountHealth>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum SourceFile {
    Configured,
    LocalCli,
    Server,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type")]
enum AuthFile {
    #[serde(rename = "api_key")]
    ApiKey { encrypted: String },
    #[serde(rename = "oauth_token", alias = "o_auth_token")]
    OAuthToken { encrypted: String },
    #[serde(rename = "base_url")]
    BaseUrl { url: String },
    #[serde(rename = "actual_target", rename_all = "camelCase")]
    ActualTarget {
        kind: ActualTargetKind,
        base_url: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        encrypted_api_key: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cluster_id: Option<String>,
    },
    #[serde(rename = "custom_endpoint", rename_all = "camelCase")]
    CustomEndpoint {
        base_url: String,
        protocol: CustomProtocol,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        encrypted_api_key: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        header_names: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        encrypted_header_values: Option<String>,
        models: CustomModelPolicy,
        #[serde(default, skip_serializing_if = "CustomSampling::is_empty")]
        sampling: CustomSampling,
        #[serde(default = "default_custom_max_output_tokens")]
        max_output_tokens: i64,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        embeddings: Vec<crate::CustomEmbeddingModel>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        images: Option<Box<cairn_models_types::image::ImageCapabilities>>,
    },
    #[serde(rename = "local_cli")]
    LocalCli,
    #[serde(rename = "agy_profile", rename_all = "camelCase")]
    AgyProfile { host_id: String },
    #[serde(rename = "claude_profile", rename_all = "camelCase")]
    ClaudeProfile {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        encrypted_oauth: Option<String>,
    },
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct VersionProbe {
    #[serde(default)]
    version: Option<u32>,
}

fn file_entry_exists(path: &Path) -> Result<bool, String> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(format!("Failed to inspect credential store: {error}")),
    }
}

pub fn load_credential_store(config_dir: &Path) -> Result<Option<CredentialStore>, String> {
    let canonical = config_dir.join(CREDENTIALS_FILENAME);
    if file_entry_exists(&canonical)? {
        let (store, needs_write) = decode_store(config_dir, &canonical)?;
        if !needs_write {
            return Ok(Some(store));
        }
    } else if !file_entry_exists(&config_dir.join(LEGACY_FILENAME))? {
        return Ok(None);
    }
    let lease = store_lease(config_dir);
    read_credential_store(config_dir, lease.is_some())
}

pub fn read_credential_snapshot(config_dir: &Path) -> Result<Option<CredentialStore>, String> {
    let canonical = config_dir.join(CREDENTIALS_FILENAME);
    if file_entry_exists(&canonical)? {
        let (store, needs_write) = decode_store(config_dir, &canonical)?;
        if !needs_write {
            return Ok(Some(store));
        }
    } else if !file_entry_exists(&config_dir.join(LEGACY_FILENAME))? {
        return Ok(None);
    }
    Err("The credential store must finish migration before use in a settings draft".into())
}

pub fn read_credential_store_for_export(
    config_dir: &Path,
) -> Result<Option<CredentialStore>, String> {
    use std::io::Read;
    const MAX_BYTES: usize = 4 * 1024 * 1024;
    for name in [CREDENTIALS_FILENAME, LEGACY_FILENAME] {
        let path = config_dir.join(name);
        if file_entry_exists(&path)? {
            let mut content = String::new();
            std::fs::File::open(path)
                .and_then(|file| {
                    file.take((MAX_BYTES + 1) as u64)
                        .read_to_string(&mut content)
                })
                .map_err(|_| "Could not read the credential store".to_string())?;
            if content.len() > MAX_BYTES {
                return Err("Credential store exceeds export inventory bounds".into());
            }
            return decode_store_content(config_dir, &content).map(|(store, _)| Some(store));
        }
    }
    Ok(None)
}

fn read_credential_store(
    config_dir: &Path,
    leased: bool,
) -> Result<Option<CredentialStore>, String> {
    let canonical = config_dir.join(CREDENTIALS_FILENAME);
    let legacy = config_dir.join(LEGACY_FILENAME);
    if file_entry_exists(&canonical)? {
        let (store, needs_write) = decode_store(config_dir, &canonical)?;
        if needs_write {
            if let Err(error) = write_credential_store(config_dir, &store) {
                log::warn!("Failed to persist credential format migration: {error}");
            }
        }
        return Ok(Some(store));
    }
    if !file_entry_exists(&legacy)? {
        return Ok(None);
    }
    if !leased {
        return Err("Cannot migrate identity.yaml without the credential store lease".into());
    }
    let (store, _) = decode_store(config_dir, &legacy)?;
    write_credential_store(config_dir, &store)?;
    if let Err(error) = std::fs::remove_file(&legacy) {
        log::warn!("Migrated credentials but could not remove identity.yaml: {error}");
    }
    Ok(Some(store))
}

fn decode_store(config_dir: &Path, path: &Path) -> Result<(CredentialStore, bool), String> {
    let content = std::fs::read_to_string(path)
        .map_err(|e| format!("Failed to read credential file: {}", e))?;

    decode_store_content(config_dir, &content)
}

fn decode_store_content(
    config_dir: &Path,
    content: &str,
) -> Result<(CredentialStore, bool), String> {
    let probe: VersionProbe = serde_yaml::from_str(content)
        .map_err(|e| format!("Failed to parse credential file: {}", e))?;

    let machine_id = get_machine_id();

    match probe.version {
        Some(2) => {
            let file: CredentialStoreFile = serde_yaml::from_str(content)
                .map_err(|e| format!("Failed to parse v2 credential file: {}", e))?;
            let (mut store, retired) = store_from_v2_file(file, &machine_id)?;
            store.config_dir = config_dir.to_path_buf();
            Ok((store, retired))
        }
        None | Some(1) => {
            let file: IdentityFileV1 = serde_yaml::from_str(content)
                .map_err(|e| format!("Failed to parse v1 credential file: {}", e))?;
            let mut store = migrate_v1_to_store(file, &machine_id)?;
            store.config_dir = config_dir.to_path_buf();

            Ok((store, true))
        }
        Some(v) => Err(format!("Unknown credential file version: {}", v)),
    }
}

pub fn save_credential_store(config_dir: &Path, store: &CredentialStore) -> Result<(), String> {
    let _lease = store_lease(config_dir);
    write_credential_store(config_dir, store)
}

pub fn update_credential_store<T, E: From<String>>(
    config_dir: &Path,
    fallback: Option<CredentialStore>,
    mutate: impl FnOnce(&mut CredentialStore) -> Result<T, E>,
) -> Result<(T, CredentialStore), E> {
    let lease = store_lease(config_dir)
        .ok_or_else(|| "Could not lock the credential store for update".to_string())?;
    let mut store = read_credential_store(config_dir, true)?
        .or(fallback)
        .ok_or_else(|| "No credential store to update".to_string())?;
    let outcome = mutate(&mut store)?;
    write_credential_store(config_dir, &store)?;
    drop(lease);
    Ok((outcome, store))
}

pub(crate) fn update_credential_store_if_changed<T>(
    config_dir: &Path,
    cached: Option<CredentialStore>,
    fallback: impl FnOnce() -> CredentialStore,
    mutate: impl FnOnce(&mut CredentialStore) -> Result<(T, bool), String>,
) -> Result<(T, Option<CredentialStore>), String> {
    let _lease = super::lease::acquire_credential_lease(
        config_dir,
        CREDENTIAL_STORE_LEASE,
        super::lease::DEFAULT_LEASE_WAIT,
    )
    .map_err(|_| "Cannot lock the credential store".to_string())?;
    let mut store = read_credential_snapshot(config_dir)
        .map_err(|_| "Cannot read the current credential store".to_string())?
        .or(cached)
        .unwrap_or_else(fallback);
    let (outcome, changed) = mutate(&mut store)?;
    if changed {
        write_credential_store(config_dir, &store)?;
    }
    Ok((outcome, changed.then_some(store)))
}

fn store_lease(config_dir: &Path) -> Option<super::lease::CredentialLease> {
    match super::lease::acquire_credential_lease(
        config_dir,
        CREDENTIAL_STORE_LEASE,
        super::lease::DEFAULT_LEASE_WAIT,
    ) {
        Ok(lease) => Some(lease),
        Err(e) => {
            log::warn!("Could not acquire the credential store lease: {e}");
            None
        }
    }
}

fn write_credential_store(config_dir: &Path, store: &CredentialStore) -> Result<(), String> {
    let machine_id = get_machine_id();
    let file = store_to_v2_file(store, &machine_id)?;

    std::fs::create_dir_all(config_dir)
        .map_err(|e| format!("Failed to create config directory: {}", e))?;

    let yaml =
        serde_yaml::to_string(&file).map_err(|e| format!("Failed to serialize identity: {}", e))?;
    let content = format!("# Cairn Credentials (v2)\n{}", yaml);

    let path = config_dir.join(CREDENTIALS_FILENAME);
    let staged = config_dir.join(format!(
        "{CREDENTIALS_FILENAME}.{}.{}.tmp",
        std::process::id(),
        STAGE_SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
    ));
    let mut options = std::fs::OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options
        .open(&staged)
        .map_err(|e| format!("Failed to open credential staging file: {e}"))?;
    use std::io::Write as _;
    let written = file.write_all(content.as_bytes());
    drop(file);
    if let Err(e) = written {
        let _ = std::fs::remove_file(&staged);
        return Err(format!("Failed to write credential file: {e}"));
    }

    if let Err(e) = std::fs::rename(&staged, &path) {
        let _ = std::fs::remove_file(&staged);
        return Err(format!("Failed to write credential file: {}", e));
    }

    Ok(())
}

pub fn credential_store_exists(config_dir: &Path) -> bool {
    config_dir.join(CREDENTIALS_FILENAME).exists() || config_dir.join(LEGACY_FILENAME).exists()
}

fn migrate_v1_to_store(file: IdentityFileV1, machine_id: &str) -> Result<CredentialStore, String> {
    let mut accounts = Vec::new();
    let mut retired_logins = Vec::new();
    let now = chrono::Utc::now().timestamp();

    match file.claude_auth {
        Some(ClaudeAuthFile::OAuthToken { .. }) => retired_logins.push(RetiredLogin {
            label: "Anthropic".to_string(),
            auth_type: "oauth_token".to_string(),
            retired_at: now,
        }),
        Some(ClaudeAuthFile::ApiKey { encrypted }) => accounts.push(ProviderAccount {
            id: format!("acc_{}", uuid::Uuid::new_v4()),
            label: "Anthropic".to_string(),
            api_provider: ApiProvider::Anthropic,
            source: AccountSource::Configured,
            auth: ProviderAuth::ApiKey {
                value: decrypt_credential(&encrypted, machine_id)?,
            },
            project_id: None,
            sort_order: 0,
            created_at: now,
            last_used_at: None,
            email: None,
            plan: None,
            plan_choice: None,
            health: None,
        }),
        None => {}
    }

    if let Some(codex_file) = file.codex_auth {
        let auth = match codex_file {
            CodexAuthFile::OAuthToken { encrypted } => ProviderAuth::OAuthToken {
                value: decrypt_credential(&encrypted, machine_id)?,
            },
            CodexAuthFile::ApiKey { encrypted } => ProviderAuth::ApiKey {
                value: decrypt_credential(&encrypted, machine_id)?,
            },
        };
        accounts.push(ProviderAccount {
            id: format!("acc_{}", uuid::Uuid::new_v4()),
            label: "OpenAI".to_string(),
            api_provider: ApiProvider::OpenAI,
            source: AccountSource::Configured,
            auth,
            project_id: None,
            sort_order: 0,
            created_at: now,
            last_used_at: None,
            email: None,
            plan: None,
            plan_choice: None,
            health: None,
        });
    }

    if let Some(encrypted) = file.github_token {
        let token = decrypt_credential(&encrypted, machine_id)?;
        accounts.push(ProviderAccount {
            id: format!("acc_{}", uuid::Uuid::new_v4()),
            label: "GitHub".to_string(),
            api_provider: ApiProvider::GitHub,
            source: AccountSource::Configured,
            auth: ProviderAuth::ApiKey { value: token },
            project_id: None,
            sort_order: 0,
            created_at: now,
            last_used_at: None,
            email: None,
            plan: None,
            plan_choice: None,
            health: None,
        });
    }

    Ok(CredentialStore {
        user_id: file.user_id,
        accounts,
        git_identities: vec![GitIdentity {
            id: format!("gi_{}", uuid::Uuid::new_v4()),
            label: "Default".to_string(),
            name: file.name,
            email: file.email,
            sort_order: 0,
        }],
        project_overrides: Default::default(),
        retired_logins,
        config_dir: std::path::PathBuf::new(),
    })
}

fn store_from_v2_file(
    file: CredentialStoreFile,
    machine_id: &str,
) -> Result<(CredentialStore, bool), String> {
    let mut accounts = Vec::new();
    let mut retired_logins = file.retired_logins;
    let already_retired = retired_logins.len();
    let mut dropped_openai_ambient = false;
    let mut dropped_retired_provider = false;
    let now = chrono::Utc::now().timestamp();

    for acc_file in file.accounts {
        let api_provider = match acc_file.api_provider {
            ProviderFile::Current(provider) => provider,
            ProviderFile::RetiredBginf => {
                log::info!(
                    "credentials: dropped an account for retired provider {}",
                    RETIRED_BGINF_PROVIDER
                );
                dropped_retired_provider = true;
                continue;
            }
        };
        match (&api_provider, &acc_file.auth, &acc_file.source) {
            (ApiProvider::Agy, AuthFile::AgyProfile { .. }, SourceFile::Configured) => {}
            (ApiProvider::Agy, _, _) | (_, AuthFile::AgyProfile { .. }, _) => continue,
            _ => {}
        }
        let is_anthropic = api_provider == ApiProvider::Anthropic;
        let retired_shape = match &acc_file.auth {
            _ if acc_file.source == SourceFile::LocalCli => Some("local_cli"),
            AuthFile::LocalCli => Some("local_cli"),
            AuthFile::OAuthToken { .. } if is_anthropic => Some("oauth_token"),
            _ => None,
        };
        if let Some(auth_type) = retired_shape {
            if is_anthropic {
                retired_logins.push(RetiredLogin {
                    label: acc_file.label,
                    auth_type: auth_type.to_string(),
                    retired_at: now,
                });
            } else {
                dropped_openai_ambient = true;
            }
            continue;
        }

        let auth = match acc_file.auth {
            AuthFile::ApiKey { encrypted } => ProviderAuth::ApiKey {
                value: decrypt_credential(&encrypted, machine_id)?,
            },
            AuthFile::OAuthToken { encrypted } => ProviderAuth::OAuthToken {
                value: decrypt_credential(&encrypted, machine_id)?,
            },
            AuthFile::BaseUrl { url } => ProviderAuth::BaseUrl { url },
            AuthFile::ActualTarget {
                kind,
                base_url,
                encrypted_api_key,
                cluster_id,
            } => ProviderAuth::ActualTarget {
                kind,
                base_url,
                api_key: encrypted_api_key
                    .map(|encrypted| decrypt_credential(&encrypted, machine_id))
                    .transpose()?,
                cluster_id,
            },
            AuthFile::CustomEndpoint {
                base_url,
                protocol,
                encrypted_api_key,
                header_names,
                encrypted_header_values,
                models,
                sampling,
                max_output_tokens,
                embeddings,
                images,
            } => {
                let values: Vec<String> = match &encrypted_header_values {
                    Some(sealed) => serde_json::from_str(&decrypt_credential(sealed, machine_id)?)
                        .map_err(|error| format!("custom endpoint headers unreadable: {error}"))?,
                    None => Vec::new(),
                };
                if values.len() != header_names.len() {
                    return Err(format!(
                        "custom endpoint '{base_url}' has {} header names and {} header values",
                        header_names.len(),
                        values.len()
                    ));
                }
                ProviderAuth::CustomEndpoint {
                    base_url,
                    protocol,
                    api_key: encrypted_api_key
                        .map(|encrypted| decrypt_credential(&encrypted, machine_id))
                        .transpose()?,
                    headers: header_names
                        .into_iter()
                        .zip(values)
                        .map(|(name, value)| CustomHeader { name, value })
                        .collect(),
                    models,
                    sampling,
                    max_output_tokens,
                    embeddings,
                    images,
                }
            }
            AuthFile::AgyProfile { host_id } => ProviderAuth::AgyProfile { host_id },
            AuthFile::ClaudeProfile { encrypted_oauth } => ProviderAuth::ClaudeProfile {
                oauth: encrypted_oauth
                    .map(|encrypted| decrypt_credential(&encrypted, machine_id))
                    .transpose()?,
            },
            AuthFile::LocalCli => continue,
        };
        accounts.push(ProviderAccount {
            id: acc_file.id,
            label: acc_file.label,
            api_provider,
            source: match acc_file.source {
                SourceFile::Server => AccountSource::Server,
                SourceFile::Configured | SourceFile::LocalCli => AccountSource::Configured,
            },
            auth,
            project_id: acc_file.project_id,
            sort_order: acc_file.sort_order,
            created_at: acc_file.created_at,
            last_used_at: acc_file.last_used_at,
            email: acc_file.email,
            plan: acc_file.plan,
            plan_choice: acc_file.plan_choice,
            health: acc_file.health,
        });
    }

    let git_identities = file
        .git_identities
        .into_iter()
        .map(|gi| GitIdentity {
            id: gi.id,
            label: gi.label,
            name: gi.name,
            email: gi.email,
            sort_order: gi.sort_order,
        })
        .collect();

    let migrated = dropped_openai_ambient
        || dropped_retired_provider
        || retired_logins.len() > already_retired;
    Ok((
        CredentialStore {
            user_id: file.user_id,
            accounts,
            git_identities,
            project_overrides: file.project_overrides,
            retired_logins,
            config_dir: std::path::PathBuf::new(),
        },
        migrated,
    ))
}

fn store_to_v2_file(
    store: &CredentialStore,
    machine_id: &str,
) -> Result<CredentialStoreFile, String> {
    let mut accounts = Vec::new();

    for account in &store.accounts {
        if (account.api_provider == ApiProvider::Agy
            || matches!(account.auth, ProviderAuth::AgyProfile { .. }))
            && !account.serves_backend("agy")
        {
            return Err("Antigravity requires a local profile, not a stored credential".into());
        }
        let auth = match &account.auth {
            ProviderAuth::AgyProfile { host_id } => AuthFile::AgyProfile {
                host_id: host_id.clone(),
            },
            ProviderAuth::ApiKey { value } => AuthFile::ApiKey {
                encrypted: encrypt_credential(value, machine_id)?,
            },
            ProviderAuth::OAuthToken { value } => AuthFile::OAuthToken {
                encrypted: encrypt_credential(value, machine_id)?,
            },
            ProviderAuth::BaseUrl { url } => AuthFile::BaseUrl { url: url.clone() },
            ProviderAuth::ActualTarget {
                kind,
                base_url,
                api_key,
                cluster_id,
            } => AuthFile::ActualTarget {
                kind: *kind,
                base_url: base_url.clone(),
                encrypted_api_key: api_key
                    .as_deref()
                    .map(|value| encrypt_credential(value, machine_id))
                    .transpose()?,
                cluster_id: cluster_id.clone(),
            },
            ProviderAuth::CustomEndpoint {
                base_url,
                protocol,
                api_key,
                headers,
                models,
                sampling,
                max_output_tokens,
                embeddings,
                images,
            } => AuthFile::CustomEndpoint {
                base_url: base_url.clone(),
                protocol: *protocol,
                encrypted_api_key: api_key
                    .as_deref()
                    .map(|value| encrypt_credential(value, machine_id))
                    .transpose()?,
                header_names: headers.iter().map(|header| header.name.clone()).collect(),
                encrypted_header_values: headers
                    .is_empty()
                    .not()
                    .then(|| {
                        let values: Vec<&str> =
                            headers.iter().map(|header| header.value.as_str()).collect();
                        let json = serde_json::to_string(&values).map_err(|error| {
                            format!("custom endpoint headers unserializable: {error}")
                        })?;
                        encrypt_credential(&json, machine_id)
                    })
                    .transpose()?,
                models: models.clone(),
                sampling: sampling.clone(),
                max_output_tokens: *max_output_tokens,
                embeddings: embeddings.clone(),
                images: images.clone(),
            },
            ProviderAuth::ClaudeProfile { oauth } => AuthFile::ClaudeProfile {
                encrypted_oauth: oauth
                    .as_deref()
                    .map(|value| encrypt_credential(value, machine_id))
                    .transpose()?,
            },
        };

        accounts.push(AccountFile {
            id: account.id.clone(),
            label: account.label.clone(),
            api_provider: ProviderFile::Current(account.api_provider),
            source: match account.source {
                AccountSource::Configured => SourceFile::Configured,
                AccountSource::Server => SourceFile::Server,
            },
            auth,
            project_id: account.project_id.clone(),
            sort_order: account.sort_order,
            created_at: account.created_at,
            last_used_at: account.last_used_at,
            email: account.email.clone(),
            plan: account.plan.clone(),
            plan_choice: account.plan_choice.clone(),
            health: account.health.clone(),
        });
    }

    let git_identities = store
        .git_identities
        .iter()
        .map(|gi| GitIdentityFile {
            id: gi.id.clone(),
            label: gi.label.clone(),
            name: gi.name.clone(),
            email: gi.email.clone(),
            sort_order: gi.sort_order,
        })
        .collect();

    Ok(CredentialStoreFile {
        version: 2,
        user_id: store.user_id.clone(),
        git_identities,
        accounts,
        project_overrides: store.project_overrides.clone(),
        retired_logins: store.retired_logins.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn roundtrip_saved<T>(
        dir: &TempDir,
        save: impl FnOnce(&Path) -> Result<(), String>,
        load: impl FnOnce(&Path) -> Result<Option<T>, String>,
    ) -> T {
        save(dir.path()).unwrap();
        load(dir.path()).unwrap().unwrap()
    }

    fn configured_account(
        id: &str,
        label: &str,
        api_provider: ApiProvider,
        auth: ProviderAuth,
        sort_order: i32,
        created_at: i64,
        last_used_at: Option<i64>,
    ) -> ProviderAccount {
        ProviderAccount {
            id: id.to_string(),
            label: label.to_string(),
            api_provider,
            source: AccountSource::Configured,
            auth,
            project_id: None,
            sort_order,
            created_at,
            last_used_at,
            email: None,
            plan: None,
            plan_choice: None,
            health: None,
        }
    }

    fn api_key_account(
        id: &str,
        label: &str,
        api_provider: ApiProvider,
        value: &str,
        sort_order: i32,
        created_at: i64,
        last_used_at: Option<i64>,
    ) -> ProviderAccount {
        configured_account(
            id,
            label,
            api_provider,
            ProviderAuth::ApiKey {
                value: value.to_string(),
            },
            sort_order,
            created_at,
            last_used_at,
        )
    }

    fn git_identity(
        id: &str,
        label: &str,
        name: &str,
        email: &str,
        sort_order: i32,
    ) -> GitIdentity {
        GitIdentity {
            id: id.to_string(),
            label: label.to_string(),
            name: name.to_string(),
            email: email.to_string(),
            sort_order,
        }
    }

    fn credential_store(
        user_id: &str,
        accounts: Vec<ProviderAccount>,
        git_identities: Vec<GitIdentity>,
    ) -> CredentialStore {
        CredentialStore {
            user_id: user_id.to_string(),
            accounts,
            git_identities,
            project_overrides: Default::default(),
            retired_logins: Vec::new(),
            config_dir: std::path::PathBuf::new(),
        }
    }

    #[test]
    fn agy_registry_is_host_local_and_credential_free() {
        let mut store = credential_store("local-user", Vec::new(), Vec::new());
        let id = format!("acc_{}", uuid::Uuid::new_v4());
        let info = store
            .register_agy_profile(id.clone(), " Alice@example.com ", Some("ultra".into()), 1)
            .unwrap();
        assert_eq!(info.auth_type, "agy_profile");
        assert_eq!(info.email.as_deref(), Some("Alice@example.com"));
        assert!(store
            .register_agy_profile(
                format!("acc_{}", uuid::Uuid::new_v4()),
                "alice@EXAMPLE.COM",
                None,
                2,
            )
            .is_err());
        store.project_overrides.insert(
            "project".into(),
            store.provider_account_overrides("agy", &id).unwrap(),
        );

        let here = get_machine_id();
        let saved = store_to_v2_file(&store, &here).unwrap();
        let json = serde_json::to_string(&saved).unwrap();
        let public = serde_json::to_string(&info).unwrap();
        assert!(json.contains(&here));
        assert!(!public.contains(&here));
        assert!(!public.contains("apiKey"));
        let (remote, _) = store_from_v2_file(
            serde_json::from_str(&json.replace(&here, "other-host")).unwrap(),
            &here,
        )
        .unwrap();
        assert!(!remote.routes_any(crate::RoutedProvider::Agy, Some("project")));

        let (mut local, _) =
            store_from_v2_file(serde_json::from_str(&json).unwrap(), &here).unwrap();
        assert_eq!(
            local.routed_project_override(crate::RoutedProvider::Agy, Some("project")),
            Some(id.as_str())
        );
        assert!(local.accounts.iter().any(|account| account.id == id));
        assert!(!local.routes_any(crate::RoutedProvider::Agy, Some("project")));
        assert!(local
            .eligible_routed_accounts(
                crate::RoutedProvider::Agy,
                Some("project"),
                Some(&id),
                None,
                None,
                2
            )
            .into_iter()
            .next()
            .is_none());
        assert!(local
            .eligible_routed_api_key_fallback(crate::RoutedProvider::Agy, None, None, None, 2)
            .is_none());
        local.remove_account(&id).unwrap();
        assert_eq!(
            local.routed_project_override(crate::RoutedProvider::Agy, Some("project")),
            None
        );

        for auth in [
            ProviderAuth::ApiKey {
                value: "fake".into(),
            },
            ProviderAuth::OAuthToken {
                value: "fake".into(),
            },
        ] {
            local.add_account(ApiProvider::Agy, "Invalid".into(), auth, None, 2);
            assert!(store_to_v2_file(&local, &here).is_err());
            local.accounts.clear();
        }
    }

    #[test]
    fn an_account_signed_in_on_another_machine_survives_a_save_here() {
        let dir = TempDir::new().unwrap();
        let id = format!("acc_{}", uuid::Uuid::new_v4());
        let mut store = credential_store("user", Vec::new(), Vec::new());
        store
            .register_agy_profile(id.clone(), "owner@example.test", None, 1)
            .unwrap();
        store.accounts[0].auth = ProviderAuth::AgyProfile {
            host_id: "the-mac".into(),
        };
        save_credential_store(dir.path(), &store).unwrap();

        for _ in 0..2 {
            let loaded = load_credential_store(dir.path()).unwrap().unwrap();
            let account = &loaded.accounts[0];
            assert!(
                matches!(&account.auth, ProviderAuth::AgyProfile { host_id } if host_id == "the-mac")
            );
            assert_eq!(
                account.hold().unwrap().kind,
                crate::AccountHoldKind::SignedInElsewhere
            );
            assert!(
                account.health.is_none(),
                "the state is never saved as a hold"
            );
            assert!(!loaded.routes_any(crate::RoutedProvider::Agy, None));
            save_credential_store(dir.path(), &loaded).unwrap();
        }

        let mut back = load_credential_store(dir.path()).unwrap().unwrap();
        back.accounts[0].auth = ProviderAuth::AgyProfile {
            host_id: get_machine_id(),
        };
        assert!(back.accounts[0].hold().is_none());
    }

    #[test]
    fn test_v2_save_and_load_roundtrip() {
        let dir = TempDir::new().unwrap();

        let store = credential_store(
            "local-test-123",
            vec![api_key_account(
                "acc_1",
                "Test Anthropic",
                ApiProvider::Anthropic,
                "sk-ant-test-key",
                0,
                1000,
                None,
            )],
            vec![git_identity(
                "gi_1",
                "Personal",
                "Test User",
                "test@example.com",
                0,
            )],
        );
        let loaded = roundtrip_saved(
            &dir,
            |path| save_credential_store(path, &store),
            load_credential_store,
        );

        assert_eq!(loaded.accounts.len(), 1);
        match &loaded.accounts[0].auth {
            ProviderAuth::ApiKey { value } => assert_eq!(value, "sk-ant-test-key"),
            other => panic!("Expected ApiKey, got {:?}", other),
        }
    }

    #[test]
    fn test_v2_base_url_roundtrip_is_plaintext() {
        let dir = TempDir::new().unwrap();
        let url = "http://localhost:11434";
        let store = credential_store(
            "local-ollama",
            vec![configured_account(
                "acc_ollama",
                "Local Ollama",
                ApiProvider::Ollama,
                ProviderAuth::BaseUrl {
                    url: url.to_string(),
                },
                0,
                1000,
                None,
            )],
            vec![],
        );

        let loaded = roundtrip_saved(
            &dir,
            |path| save_credential_store(path, &store),
            load_credential_store,
        );
        assert!(matches!(
            &loaded.accounts[0].auth,
            ProviderAuth::BaseUrl { url: loaded_url } if loaded_url == url
        ));

        let raw = std::fs::read_to_string(dir.path().join(CREDENTIALS_FILENAME)).unwrap();
        assert!(raw.contains("type: base_url"), "got: {raw}");
    }

    #[test]
    fn an_actual_relay_target_encrypts_only_its_credential_on_disk() {
        let dir = TempDir::new().unwrap();
        let store = credential_store(
            "local-actual",
            vec![configured_account(
                "acc_actual",
                "Actual Relay",
                ApiProvider::Actual,
                ProviderAuth::ActualTarget {
                    kind: ActualTargetKind::Relay,
                    base_url: "https://api.actual.inc".to_string(),
                    api_key: Some("ac_live_supersecret".to_string()),
                    cluster_id: Some("cluster-7".to_string()),
                },
                0,
                1000,
                None,
            )],
            vec![],
        );

        let loaded = roundtrip_saved(
            &dir,
            |path| save_credential_store(path, &store),
            load_credential_store,
        );
        let ProviderAuth::ActualTarget {
            kind,
            base_url,
            api_key,
            cluster_id,
        } = &loaded.accounts[0].auth
        else {
            panic!(
                "expected an Actual target, got {:?}",
                loaded.accounts[0].auth
            );
        };
        assert_eq!(*kind, ActualTargetKind::Relay);
        assert_eq!(base_url, "https://api.actual.inc");
        assert_eq!(api_key.as_deref(), Some("ac_live_supersecret"));
        assert_eq!(cluster_id.as_deref(), Some("cluster-7"));

        let raw = std::fs::read_to_string(dir.path().join(CREDENTIALS_FILENAME)).unwrap();
        assert!(raw.contains("type: actual_target"), "got: {raw}");
        assert!(
            !raw.contains("ac_live_supersecret"),
            "the relay credential must not be written in plaintext: {raw}"
        );
        assert!(raw.contains("encryptedApiKey:"), "got: {raw}");
        assert!(raw.contains("clusterId: cluster-7"), "got: {raw}");
    }

    #[test]
    fn test_v2_credentials_encrypted_on_disk() {
        let dir = TempDir::new().unwrap();
        let secret = "sk-ant-my-secret-token";

        let store = credential_store(
            "test",
            vec![api_key_account(
                "acc_1",
                "Test",
                ApiProvider::Anthropic,
                secret,
                0,
                0,
                None,
            )],
            vec![],
        );

        save_credential_store(dir.path(), &store).unwrap();

        let raw = std::fs::read_to_string(dir.path().join(CREDENTIALS_FILENAME)).unwrap();
        assert!(!raw.contains(secret), "Secret should be encrypted on disk");
        assert!(raw.contains("version: 2"), "Should be v2 format");
    }

    #[test]
    fn claude_profile_tokens_are_encrypted_on_disk_and_round_trip() {
        let dir = TempDir::new().unwrap();
        let oauth = r#"{"accessToken":"at-SENTINEL","refreshToken":"rt-SENTINEL"}"#;
        let mut store = credential_store("test", vec![], vec![]);
        store.accounts.push(ProviderAccount {
            id: "acc_profile".into(),
            label: "Claude".into(),
            api_provider: ApiProvider::Anthropic,
            source: AccountSource::Configured,
            auth: ProviderAuth::ClaudeProfile {
                oauth: Some(oauth.into()),
            },
            project_id: None,
            sort_order: 0,
            created_at: 0,
            last_used_at: None,
            email: None,
            plan: None,
            plan_choice: None,
            health: None,
        });
        save_credential_store(dir.path(), &store).unwrap();

        let raw = std::fs::read_to_string(dir.path().join(CREDENTIALS_FILENAME)).unwrap();
        assert!(raw.contains("encryptedOauth"), "{raw}");
        assert!(!raw.contains("SENTINEL"), "tokens must be encrypted: {raw}");

        let loaded = load_credential_store(dir.path()).unwrap().unwrap();
        assert!(matches!(
            &loaded.accounts[0].auth,
            ProviderAuth::ClaudeProfile { oauth: Some(json) } if json == oauth
        ));
    }

    #[test]
    fn legacy_anthropic_logins_are_retired_on_load_and_pruned_from_disk() {
        let dir = TempDir::new().unwrap();
        let machine_id = get_machine_id();
        let encrypted = encrypt_credential("sk-ant-setup-token", &machine_id).unwrap();
        let content = format!(
            r#"# Cairn Credentials (v2)
version: 2
userId: test-user
gitIdentities: []
accounts:
  - id: local_cli_anthropic
    label: Claude Code
    apiProvider: anthropic
    source: local_cli
    auth:
      type: local_cli
    sortOrder: 0
    createdAt: 0
  - id: acc_token
    label: Max subscription
    apiProvider: anthropic
    source: configured
    auth:
      type: oauth_token
      encrypted: {encrypted}
    sortOrder: 1
    createdAt: 0
  - id: acc_profile
    label: work@example.com
    apiProvider: anthropic
    source: configured
    auth:
      type: claude_profile
    sortOrder: 2
    createdAt: 0
"#
        );
        std::fs::write(dir.path().join(CREDENTIALS_FILENAME), content).unwrap();

        let store = load_credential_store(dir.path()).unwrap().unwrap();
        assert_eq!(
            store
                .accounts
                .iter()
                .map(|a| a.id.as_str())
                .collect::<Vec<_>>(),
            vec!["acc_profile"]
        );
        assert_eq!(
            store
                .retired_logins
                .iter()
                .map(|r| (r.label.as_str(), r.auth_type.as_str()))
                .collect::<Vec<_>>(),
            vec![
                ("Claude Code", "local_cli"),
                ("Max subscription", "oauth_token"),
            ]
        );

        let reloaded = load_credential_store(dir.path()).unwrap().unwrap();
        assert_eq!(reloaded.accounts.len(), 1);
        assert_eq!(reloaded.retired_logins.len(), 2);
        let raw = std::fs::read_to_string(dir.path().join(CREDENTIALS_FILENAME)).unwrap();
        assert!(!raw.contains("type: local_cli"), "got: {raw}");
        assert!(!raw.contains("source: local_cli"), "got: {raw}");
        assert!(!raw.contains("type: oauth_token"), "got: {raw}");
    }

    #[test]
    fn a_retired_bginf_account_is_dropped_on_load_and_pruned_from_disk() {
        let dir = TempDir::new().unwrap();
        let machine_id = get_machine_id();
        let token = encrypt_credential("ctl-token", &machine_id).unwrap();
        let key = encrypt_credential("gh-token", &machine_id).unwrap();
        let content = format!(
            r#"version: 2
userId: test-user
gitIdentities: []
accounts:
  - id: acc_ctl
    label: bginf ctl
    apiProvider: bginf
    source: configured
    auth:
      type: api_key
      encrypted: {token}
    sortOrder: 0
    createdAt: 0
  - id: acc_gh
    label: GitHub
    apiProvider: github
    source: configured
    auth:
      type: api_key
      encrypted: {key}
    sortOrder: 0
    createdAt: 0
"#
        );
        std::fs::write(dir.path().join(CREDENTIALS_FILENAME), content).unwrap();

        let store = load_credential_store(dir.path()).unwrap().unwrap();
        assert_eq!(
            store
                .accounts
                .iter()
                .map(|a| a.id.as_str())
                .collect::<Vec<_>>(),
            vec!["acc_gh"]
        );
        assert!(store.retired_logins.is_empty());
        let raw = std::fs::read_to_string(dir.path().join(CREDENTIALS_FILENAME)).unwrap();
        assert!(
            !raw.contains("bginf"),
            "the pruned store is written back: {raw}"
        );
        assert!(serde_yaml::from_str::<ProviderFile>("nonsense").is_err());
    }

    #[test]
    fn a_loaded_store_knows_the_root_it_came_from() {
        let dir = TempDir::new().unwrap();
        let store = credential_store("test", vec![], vec![]);
        save_credential_store(dir.path(), &store).unwrap();

        let loaded = load_credential_store(dir.path()).unwrap().unwrap();
        assert_eq!(loaded.config_dir, dir.path());
    }

    #[test]
    fn an_image_endpoint_keeps_its_declared_capabilities_on_disk() {
        let declared = cairn_models_types::image::ImageCapabilities::openai_gpt_image();
        let auth = ProviderAuth::custom_endpoint(
            "https://api.openai.com/v1",
            CustomProtocol::OpenAiImages,
            Some("sk-secret-value"),
            &[],
            CustomModelPolicy::Explicit {
                ids: vec!["gpt-image-2".into()],
            },
            CustomSampling::default(),
            crate::DEFAULT_CUSTOM_MAX_OUTPUT_TOKENS,
        )
        .unwrap()
        .with_image_capabilities(declared.clone());
        let store = CredentialStore {
            user_id: "local-1".to_string(),
            accounts: vec![configured_account(
                "acc_openai",
                "OpenAI Images",
                ApiProvider::Custom,
                auth,
                0,
                0,
                None,
            )],
            git_identities: vec![],
            project_overrides: Default::default(),
            retired_logins: vec![],
            config_dir: std::path::PathBuf::new(),
        };
        let yaml = serde_yaml::to_string(&store_to_v2_file(&store, "m").unwrap()).unwrap();
        let (restored, _) = store_from_v2_file(serde_yaml::from_str(&yaml).unwrap(), "m").unwrap();
        assert_eq!(
            restored.accounts[0].auth.image_capabilities(),
            Some(declared)
        );
    }

    #[test]
    fn a_custom_endpoint_round_trips_with_its_secrets_sealed() {
        let machine = "test-machine";
        let auth = ProviderAuth::custom_endpoint(
            "http://10.10.10.83:8000",
            CustomProtocol::OpenAiChatCompletions,
            Some("sk-secret-value"),
            &[
                ("x-tenant".to_string(), "tenant-secret".to_string()),
                ("x-route".to_string(), "route-secret".to_string()),
            ],
            CustomModelPolicy::Explicit {
                ids: vec!["qwen3.8-27b".into()],
            },
            CustomSampling {
                repetition_penalty: Some(1.1),
                ..Default::default()
            },
            65_536,
        )
        .unwrap()
        .with_embedding_models(vec![crate::CustomEmbeddingModel {
            id: "qwen/qwen3-embedding-4b".into(),
            dims: 2560,
            widths: Default::default(),
        }])
        .unwrap();
        let account = configured_account(
            "acc_spark",
            "DGX Spark",
            ApiProvider::Custom,
            auth,
            0,
            0,
            None,
        );
        let store = CredentialStore {
            user_id: "local-1".to_string(),
            accounts: vec![account],
            git_identities: vec![],
            project_overrides: Default::default(),
            retired_logins: vec![],
            config_dir: std::path::PathBuf::new(),
        };

        let file = store_to_v2_file(&store, machine).unwrap();
        let yaml = serde_yaml::to_string(&file).unwrap();
        assert!(!yaml.contains("sk-secret-value"), "{yaml}");
        assert!(!yaml.contains("tenant-secret"), "{yaml}");
        assert!(!yaml.contains("route-secret"), "{yaml}");
        assert!(yaml.contains("x-tenant"), "{yaml}");

        let parsed: CredentialStoreFile = serde_yaml::from_str(&yaml).unwrap();
        let (restored, _) = store_from_v2_file(parsed, machine).unwrap();
        let restored = &restored.accounts[0];
        let ProviderAuth::CustomEndpoint {
            base_url,
            protocol,
            api_key,
            headers,
            models,
            sampling,
            max_output_tokens,
            embeddings,
            images,
        } = &restored.auth
        else {
            panic!("expected a custom endpoint");
        };
        assert_eq!(embeddings[0].dims, 2560);
        assert_eq!(*images, None);
        assert_eq!(base_url, "http://10.10.10.83:8000/v1");
        assert_eq!(*protocol, CustomProtocol::OpenAiChatCompletions);
        assert_eq!(api_key.as_deref(), Some("sk-secret-value"));
        assert_eq!(
            headers,
            &[
                CustomHeader {
                    name: "x-tenant".into(),
                    value: "tenant-secret".into()
                },
                CustomHeader {
                    name: "x-route".into(),
                    value: "route-secret".into()
                },
            ]
        );
        assert_eq!(
            models,
            &CustomModelPolicy::Explicit {
                ids: vec!["qwen3.8-27b".into()]
            }
        );
        assert_eq!(sampling.repetition_penalty, Some(1.1));
        assert_eq!(*max_output_tokens, 65_536);
    }

    #[test]
    fn a_tampered_custom_endpoint_refuses_to_load() {
        let machine = "test-machine";
        let account = configured_account(
            "acc_spark",
            "DGX Spark",
            ApiProvider::Custom,
            ProviderAuth::custom_endpoint(
                "http://host:8000/v1",
                CustomProtocol::OpenAiChatCompletions,
                None,
                &[("x-tenant".to_string(), "tenant-secret".to_string())],
                CustomModelPolicy::Discover,
                CustomSampling::default(),
                super::default_custom_max_output_tokens(),
            )
            .unwrap(),
            0,
            0,
            None,
        );
        let store = CredentialStore {
            user_id: "local-1".to_string(),
            accounts: vec![account],
            git_identities: vec![],
            project_overrides: Default::default(),
            retired_logins: vec![],
            config_dir: std::path::PathBuf::new(),
        };
        let mut file = store_to_v2_file(&store, machine).unwrap();
        if let AuthFile::CustomEndpoint { header_names, .. } = &mut file.accounts[0].auth {
            header_names.push("x-injected".to_string());
        }
        store_from_v2_file(file, machine).expect_err("mismatched pairing");
    }

    #[test]
    fn test_v2_openai_local_cli_accounts_are_ignored_on_load() {
        let dir = TempDir::new().unwrap();
        let content = r#"# Cairn Credentials (v2)
version: 2
userId: test-user
gitIdentities: []
accounts:
  - id: local_cli_openai
    label: Local CLI
    apiProvider: openai
    source: local_cli
    auth:
      type: local_cli
    sortOrder: 0
    createdAt: 0
"#;
        std::fs::write(dir.path().join(CREDENTIALS_FILENAME), content).unwrap();

        let store = load_credential_store(dir.path()).unwrap().unwrap();
        assert!(store.accounts.is_empty());
        assert!(store.retired_logins.is_empty());
    }

    #[test]
    fn test_load_credential_store_nonexistent_returns_none() {
        let dir = TempDir::new().unwrap();
        let result = load_credential_store(dir.path()).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_v2_oauth_token_alias_on_disk() {
        let dir = TempDir::new().unwrap();
        let machine_id = get_machine_id();
        let encrypted = encrypt_credential("my-oauth-token", &machine_id).unwrap();

        let content = format!(
            r#"# Cairn Credentials (v2)
version: 2
userId: test-user
gitIdentities: []
accounts:
  - id: acc_1
    label: Test
    apiProvider: openai
    source: configured
    auth:
      type: o_auth_token
      encrypted: {encrypted}
    sortOrder: 0
    createdAt: 1000
"#
        );
        std::fs::write(dir.path().join(CREDENTIALS_FILENAME), content).unwrap();

        let store = load_credential_store(dir.path())
            .expect("Failed to parse o_auth_token alias")
            .expect("Store should not be None");
        assert_eq!(store.accounts.len(), 1);
        match &store.accounts[0].auth {
            ProviderAuth::OAuthToken { value } => assert_eq!(value, "my-oauth-token"),
            other => panic!("Expected OAuthToken, got {:?}", other),
        }
    }
    #[test]
    fn test_v1_migration_preserves_credentials() {
        let dir = TempDir::new().unwrap();

        let machine_id = get_machine_id();
        let v1_file = IdentityFileV1 {
            user_id: "local-v1-user".into(),
            email: "v1@example.com".into(),
            name: "V1 User".into(),
            claude_auth: Some(ClaudeAuthFile::ApiKey {
                encrypted: encrypt_credential("sk-ant-v1-key", &machine_id).unwrap(),
            }),
            codex_auth: Some(CodexAuthFile::OAuthToken {
                encrypted: encrypt_credential("codex-oauth-json", &machine_id).unwrap(),
            }),
            github_token: Some(encrypt_credential("ghp_test_token", &machine_id).unwrap()),
        };
        let yaml = serde_yaml::to_string(&v1_file).unwrap();
        let content = format!("# Cairn User Identity\n{}", yaml);
        std::fs::write(dir.path().join(CREDENTIALS_FILENAME), content).unwrap();

        let store = load_credential_store(dir.path()).unwrap().unwrap();

        assert_eq!(store.git_identities.len(), 1);
        assert_eq!(store.git_identities[0].email, "v1@example.com");

        assert_eq!(store.accounts.len(), 3);

        let anthropic = store
            .accounts
            .iter()
            .find(|a| a.api_provider == ApiProvider::Anthropic)
            .unwrap();
        match &anthropic.auth {
            ProviderAuth::ApiKey { value } => assert_eq!(value, "sk-ant-v1-key"),
            other => panic!("Expected ApiKey, got {:?}", other),
        }

        let openai = store
            .accounts
            .iter()
            .find(|a| a.api_provider == ApiProvider::OpenAI)
            .unwrap();
        match &openai.auth {
            ProviderAuth::OAuthToken { value } => assert_eq!(value, "codex-oauth-json"),
            other => panic!("Expected OAuthToken, got {:?}", other),
        }

        let github = store
            .accounts
            .iter()
            .find(|a| a.api_provider == ApiProvider::GitHub)
            .unwrap();
        match &github.auth {
            ProviderAuth::ApiKey { value } => assert_eq!(value, "ghp_test_token"),
            other => panic!("Expected ApiKey, got {:?}", other),
        }

        let raw = std::fs::read_to_string(dir.path().join(CREDENTIALS_FILENAME)).unwrap();
        assert!(raw.contains("version: 2"));
    }
}

#[cfg(test)]
mod migration_tests {
    use super::*;
    use tempfile::TempDir;

    fn legacy_v2(dir: &Path, token: &str) -> Vec<u8> {
        let encrypted = encrypt_credential(token, &get_machine_id()).unwrap();
        let yaml = format!(
            r#"version: 2
userId: local-stable
gitIdentities:
  - id: gi-stable
    label: Work
    name: Author
    email: author@example.com
    sortOrder: 2
accounts:
  - id: account-stable
    label: Work
    apiProvider: openai
    source: configured
    auth:
      type: oauth_token
      encrypted: {encrypted}
    projectId: project-stable
    sortOrder: 3
    createdAt: 100
projectOverrides:
  project-stable:
    openaiAccountId: account-stable
"#
        );
        std::fs::write(dir.join(LEGACY_FILENAME), &yaml).unwrap();
        yaml.into_bytes()
    }

    #[test]
    fn migrates_existing_accounts_and_attribution_without_rekeying_or_reidentifying() {
        let dir = TempDir::new().unwrap();
        legacy_v2(dir.path(), "rotating-oauth-secret");
        let store = load_credential_store(dir.path()).unwrap().unwrap();
        assert_eq!(store.user_id, "local-stable");
        assert_eq!(store.git_identities[0].email, "author@example.com");
        assert_eq!(store.accounts[0].id, "account-stable");
        assert_eq!(
            store.accounts[0].project_id.as_deref(),
            Some("project-stable")
        );
        assert_eq!(
            store.project_overrides["project-stable"]
                .openai_account_id
                .as_deref(),
            Some("account-stable")
        );
        assert_eq!(
            store.accounts[0].auth.credential_value(),
            Some("rotating-oauth-secret")
        );
        assert!(!dir.path().join(LEGACY_FILENAME).exists());
        let bytes = std::fs::read_to_string(dir.path().join(CREDENTIALS_FILENAME)).unwrap();
        assert!(!bytes.contains("rotating-oauth-secret"));
        let reloaded = load_credential_store(dir.path()).unwrap().unwrap();
        assert_eq!(reloaded.accounts[0].id, "account-stable");
        assert_eq!(
            reloaded.accounts[0].auth.credential_value(),
            Some("rotating-oauth-secret")
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(dir.path().join(CREDENTIALS_FILENAME))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );
        }
    }

    #[test]
    fn migrates_v1_filename_and_format_together() {
        let dir = TempDir::new().unwrap();
        let encrypted = encrypt_credential("legacy-openai-key", &get_machine_id()).unwrap();
        std::fs::write(
            dir.path().join(LEGACY_FILENAME),
            format!(
                r#"userId: v1-user
name: Original Author
email: original@example.com
codexAuth:
  type: api_key
  encrypted: {encrypted}
"#
            ),
        )
        .unwrap();
        let store = load_credential_store(dir.path()).unwrap().unwrap();
        assert_eq!(store.user_id, "v1-user");
        assert_eq!(store.git_identities[0].name, "Original Author");
        assert_eq!(
            store.resolve_auth(None, None).codex_auth.unwrap().value(),
            "legacy-openai-key"
        );
        assert!(!dir.path().join(LEGACY_FILENAME).exists());
        let yaml: serde_yaml::Value = serde_yaml::from_str(
            &std::fs::read_to_string(dir.path().join(CREDENTIALS_FILENAME)).unwrap(),
        )
        .unwrap();
        assert_eq!(yaml["version"].as_u64(), Some(2));
    }

    #[test]
    fn invalid_canonical_store_does_not_resurrect_legacy_credentials() {
        let dir = TempDir::new().unwrap();
        let original = legacy_v2(dir.path(), "spent-token");
        std::fs::write(dir.path().join(CREDENTIALS_FILENAME), "version: 999\n").unwrap();
        assert!(load_credential_store(dir.path()).is_err());
        assert_eq!(
            std::fs::read(dir.path().join(LEGACY_FILENAME)).unwrap(),
            original
        );
    }

    #[test]
    fn invalid_legacy_store_is_left_intact() {
        let dir = TempDir::new().unwrap();
        let original = b"version: 999\n";
        std::fs::write(dir.path().join(LEGACY_FILENAME), original).unwrap();
        assert!(load_credential_store(dir.path()).is_err());
        assert_eq!(
            std::fs::read(dir.path().join(LEGACY_FILENAME)).unwrap(),
            original
        );
        assert!(!dir.path().join(CREDENTIALS_FILENAME).exists());
    }

    #[test]
    fn migration_and_updates_share_one_store_lease() {
        let dir = TempDir::new().unwrap();
        legacy_v2(dir.path(), "before-refresh");
        let mut threads = Vec::new();
        for index in 0..8 {
            let path = dir.path().to_path_buf();
            threads.push(std::thread::spawn(move || {
                update_credential_store(&path, None, |store| -> Result<(), String> {
                    store
                        .project_overrides
                        .insert(format!("project-{index}"), AccountOverrides::default());
                    Ok(())
                })
                .unwrap();
            }));
        }
        for thread in threads {
            thread.join().unwrap();
        }
        let store = load_credential_store(dir.path()).unwrap().unwrap();
        assert_eq!(store.project_overrides.len(), 9);
        assert!(!dir.path().join(LEGACY_FILENAME).exists());
        assert_eq!(
            store.accounts[0].auth.credential_value(),
            Some("before-refresh")
        );
    }

    #[test]
    fn failed_mutation_does_not_replace_the_published_token() {
        let dir = TempDir::new().unwrap();
        legacy_v2(dir.path(), "current-token");
        load_credential_store(dir.path()).unwrap();
        let before = std::fs::read(dir.path().join(CREDENTIALS_FILENAME)).unwrap();
        let result: Result<((), CredentialStore), String> =
            update_credential_store(dir.path(), None, |store| {
                store.accounts.clear();
                Err("reject mutation".into())
            });
        assert!(result.is_err());
        assert_eq!(
            std::fs::read(dir.path().join(CREDENTIALS_FILENAME)).unwrap(),
            before
        );
    }
    #[test]
    fn migration_without_a_lease_does_not_publish_or_remove_the_source() {
        let dir = TempDir::new().unwrap();
        let before = legacy_v2(dir.path(), "current-token");
        assert!(read_credential_store(dir.path(), false).is_err());
        assert_eq!(
            std::fs::read(dir.path().join(LEGACY_FILENAME)).unwrap(),
            before
        );
        assert!(!dir.path().join(CREDENTIALS_FILENAME).exists());
    }

    #[cfg(unix)]
    #[test]
    fn dangling_canonical_entry_does_not_fall_back_to_a_legacy_token() {
        let dir = TempDir::new().unwrap();
        let before = legacy_v2(dir.path(), "spent-token");
        std::os::unix::fs::symlink("missing-store", dir.path().join(CREDENTIALS_FILENAME)).unwrap();
        assert!(load_credential_store(dir.path()).is_err());
        assert_eq!(
            std::fs::read(dir.path().join(LEGACY_FILENAME)).unwrap(),
            before
        );
    }

    #[test]
    fn ordinary_reads_do_not_wait_for_a_writer_lease() {
        let dir = TempDir::new().unwrap();
        legacy_v2(dir.path(), "published-token");
        load_credential_store(dir.path()).unwrap();
        let lease = store_lease(dir.path()).unwrap();
        let path = dir.path().to_path_buf();
        let (tx, rx) = std::sync::mpsc::channel();
        let reader = std::thread::spawn(move || {
            tx.send(load_credential_store(&path)).unwrap();
        });
        let result = rx.recv_timeout(std::time::Duration::from_secs(2));
        drop(lease);
        reader.join().unwrap();
        let store = result
            .expect("read must complete while the writer lease is held")
            .unwrap()
            .unwrap();
        assert_eq!(
            store.accounts[0].auth.credential_value(),
            Some("published-token")
        );
    }
}
