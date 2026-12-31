use serde::{Deserialize, Serialize};
use std::path::Path;

use super::crypto::decrypt_credential;
#[cfg(any(test, feature = "test-utils"))]
use super::crypto::{encrypt_credential, get_machine_id};
use super::{
    AccountOverrides, AccountSource, ActualTargetKind, ApiProvider, CredentialStore, CustomHeader,
    CustomModelPolicy, CustomProtocol, CustomSampling, GitIdentity, ProviderAccount, ProviderAuth,
    RetiredLogin,
};
#[cfg(any(test, feature = "test-utils"))]
use std::ops::Not;

pub(crate) use cairn_common::auth::LEGACY_IDENTITY_FILE as LEGACY_FILENAME;
pub use cairn_common::auth::{
    LEGACY_PROVIDER_CREDENTIALS_FILE as CREDENTIALS_FILENAME,
    PROVIDER_METADATA_FILE as PROVIDER_METADATA_FILENAME,
};
pub(crate) const CREDENTIAL_STORE_LEASE: &str = "identity-store";

use cairn_common::auth::PROVIDER_MIGRATION_FILE;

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

pub(crate) fn credential_file_version(content: &str) -> Result<Option<u32>, String> {
    serde_yaml::from_str::<VersionProbe>(content)
        .map(|probe| probe.version)
        .map_err(|e| format!("Failed to parse credential file: {e}"))
}

pub(crate) fn file_entry_exists(path: &Path) -> Result<bool, String> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(format!("Failed to inspect credential store: {error}")),
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub fn load_credential_store(config_dir: &Path) -> Result<Option<CredentialStore>, String> {
    let _lease = store_lease(config_dir)
        .ok_or_else(|| "Could not lock the legacy credential store".to_string())?;
    read_credential_store(config_dir)
}

#[cfg(any(test, feature = "test-utils"))]
fn read_credential_store(config_dir: &Path) -> Result<Option<CredentialStore>, String> {
    refuse_legacy_after_cutover(config_dir)?;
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
    let (store, _) = decode_store(config_dir, &legacy)?;
    write_credential_store(config_dir, &store)?;
    if let Err(error) = std::fs::remove_file(&legacy) {
        log::warn!("Migrated credentials but could not remove identity.yaml: {error}");
    }
    Ok(Some(store))
}

#[cfg(any(test, feature = "test-utils"))]
fn decode_store(config_dir: &Path, path: &Path) -> Result<(CredentialStore, bool), String> {
    let content = std::fs::read_to_string(path)
        .map_err(|e| format!("Failed to read credential file: {}", e))?;

    decode_store_content(config_dir, &content)
}

#[cfg(any(test, feature = "test-utils"))]
fn decode_store_content(
    config_dir: &Path,
    content: &str,
) -> Result<(CredentialStore, bool), String> {
    decode_legacy_content(config_dir, content, &get_machine_id())
}

pub(crate) fn decode_legacy_content(
    config_dir: &Path,
    content: &str,
    machine_id: &str,
) -> Result<(CredentialStore, bool), String> {
    match credential_file_version(content)? {
        Some(2) => {
            let file: CredentialStoreFile = serde_yaml::from_str(content)
                .map_err(|e| format!("Failed to parse v2 credential file: {}", e))?;
            let (mut store, retired) = store_from_v2_file(file, machine_id)?;
            store.config_dir = config_dir.to_path_buf();
            Ok((store, retired))
        }
        None | Some(1) => {
            let file: IdentityFileV1 = serde_yaml::from_str(content)
                .map_err(|e| format!("Failed to parse v1 credential file: {}", e))?;
            let mut store = migrate_v1_to_store(file, machine_id)?;
            store.config_dir = config_dir.to_path_buf();

            Ok((store, true))
        }
        Some(v) => Err(format!("Unknown credential file version: {}", v)),
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub fn save_credential_store(config_dir: &Path, store: &CredentialStore) -> Result<(), String> {
    let _lease = store_lease(config_dir)
        .ok_or_else(|| "Could not lock the credential store for save".to_string())?;
    write_credential_store(config_dir, store)
}

#[cfg(any(test, feature = "test-utils"))]
pub fn update_credential_store<T, E: From<String>>(
    config_dir: &Path,
    fallback: Option<CredentialStore>,
    mutate: impl FnOnce(&mut CredentialStore) -> Result<T, E>,
) -> Result<(T, CredentialStore), E> {
    let lease = store_lease(config_dir)
        .ok_or_else(|| "Could not lock the credential store for update".to_string())?;
    let mut store = read_credential_store(config_dir)?
        .or(fallback)
        .ok_or_else(|| "No credential store to update".to_string())?;
    let outcome = mutate(&mut store)?;
    write_credential_store(config_dir, &store)?;
    drop(lease);
    Ok((outcome, store))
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

#[cfg(any(test, feature = "test-utils"))]
fn refuse_legacy_after_cutover(config_dir: &Path) -> Result<(), String> {
    if file_entry_exists(&config_dir.join(PROVIDER_METADATA_FILENAME))?
        || file_entry_exists(&config_dir.join(PROVIDER_MIGRATION_FILE))?
    {
        return Err(
            "Legacy credentials are no longer available after sealed provider migration starts"
                .into(),
        );
    }
    Ok(())
}

#[cfg(any(test, feature = "test-utils"))]
fn write_credential_store(config_dir: &Path, store: &CredentialStore) -> Result<(), String> {
    refuse_legacy_after_cutover(config_dir)?;
    let canonical = config_dir.join(CREDENTIALS_FILENAME);
    if file_entry_exists(&canonical)? {
        let content = std::fs::read_to_string(canonical)
            .map_err(|_| "Could not read the current credential file".to_string())?;
        let probe: VersionProbe = serde_yaml::from_str(&content)
            .map_err(|_| "Could not parse the current credential file".to_string())?;
        if !matches!(probe.version, None | Some(1 | 2)) {
            return Err("Cannot overwrite an unsupported credential file".into());
        }
    }
    let machine_id = get_machine_id();
    let file = store_to_v2_file(store, &machine_id)?;

    let yaml =
        serde_yaml::to_string(&file).map_err(|e| format!("Failed to serialize identity: {}", e))?;
    write_credential_file(config_dir, CREDENTIALS_FILENAME, yaml.as_bytes())
}

pub(crate) fn write_credential_file(
    config_dir: &Path,
    name: &str,
    content: &[u8],
) -> Result<(), String> {
    std::fs::create_dir_all(config_dir)
        .map_err(|e| format!("Failed to create config directory: {e}"))?;
    let path = config_dir.join(name);
    let staged = config_dir.join(format!(
        "{name}.{}.{}.tmp",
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
    let written = file.write_all(content).and_then(|()| file.sync_all());
    drop(file);
    if let Err(e) = written {
        let _ = std::fs::remove_file(&staged);
        return Err(format!("Failed to write credential file: {e}"));
    }

    if let Err(e) = std::fs::rename(&staged, &path) {
        let _ = std::fs::remove_file(&staged);
        return Err(format!("Failed to write credential file: {}", e));
    }
    sync_directory(config_dir)
}

fn sync_directory(_directory: &Path) -> Result<(), String> {
    #[cfg(unix)]
    std::fs::File::open(_directory)
        .and_then(|directory| directory.sync_all())
        .map_err(|e| format!("Failed to sync credential directory: {e}"))?;
    Ok(())
}

pub(crate) fn remove_credential_file(config_dir: &Path, name: &str) -> Result<(), String> {
    match std::fs::remove_file(config_dir.join(name)) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
            Err(format!("Failed to remove {name}: {error}"))
        }
        _ => sync_directory(config_dir),
    }
}

pub(crate) const METADATA_VERSION: u32 = 3;

#[derive(Serialize, Deserialize)]
struct ProviderMetadataFile {
    version: u32,
    #[serde(flatten)]
    metadata: super::ProviderMetadata,
}

pub fn read_provider_metadata(
    config_dir: &Path,
) -> Result<Option<super::ProviderMetadata>, String> {
    if provider_move_finished(config_dir)? {
        return read_metadata_file(config_dir).map(Some);
    }
    for name in [
        CREDENTIALS_FILENAME,
        LEGACY_FILENAME,
        PROVIDER_MIGRATION_FILE,
    ] {
        if file_entry_exists(&config_dir.join(name))? {
            return Err("Provider credentials have not finished migration".into());
        }
    }
    Ok(None)
}

pub(crate) fn provider_marker_is_current(config_dir: &Path) -> bool {
    std::fs::read_to_string(config_dir.join(CREDENTIALS_FILENAME))
        .ok()
        .and_then(|text| credential_file_version(&text).ok())
        .flatten()
        == Some(METADATA_VERSION)
}

// WHY: the migration record is written before anything is sealed and removed only once the
// version 3 marker is durable, so metadata with no record beside it means the move finished.
// Any other `credentials.yaml` found then was put back by an older build: its logins may already
// be spent, so it is never read.
pub(crate) fn provider_move_finished(config_dir: &Path) -> Result<bool, String> {
    Ok(provider_marker_is_current(config_dir)
        || (!file_entry_exists(&config_dir.join(PROVIDER_MIGRATION_FILE))?
            && file_entry_exists(&config_dir.join(PROVIDER_METADATA_FILENAME))?))
}

pub(crate) fn restore_marker_under_lease(config_dir: &Path) -> Result<bool, String> {
    if provider_marker_is_current(config_dir) || !provider_move_finished(config_dir)? {
        return Ok(false);
    }
    read_metadata_file(config_dir)?;
    if file_entry_exists(&config_dir.join(CREDENTIALS_FILENAME))? {
        log::warn!(
            "An older Cairn wrote {CREDENTIALS_FILENAME} after its logins were sealed; the sealed \
             logins stay in use and that file is replaced"
        );
    }
    write_provider_refusal_marker(config_dir)?;
    Ok(true)
}

pub fn restore_provider_marker(config_dir: &Path) -> Result<bool, String> {
    if provider_marker_is_current(config_dir) || !provider_move_finished(config_dir)? {
        return Ok(false);
    }
    let _lease = store_lease(config_dir)
        .ok_or_else(|| "Could not lock provider account metadata".to_string())?;
    restore_marker_under_lease(config_dir)
}

pub(crate) fn read_metadata_file(config_dir: &Path) -> Result<super::ProviderMetadata, String> {
    let content = std::fs::read_to_string(config_dir.join(PROVIDER_METADATA_FILENAME))
        .map_err(|_| "Could not read provider account metadata".to_string())?;
    let mut file: ProviderMetadataFile = serde_yaml::from_str(&content)
        .map_err(|_| "Invalid provider account metadata".to_string())?;
    if file.version != METADATA_VERSION {
        return Err("Unsupported provider account metadata version".into());
    }
    file.metadata.config_dir = config_dir.to_path_buf();
    Ok(file.metadata)
}

pub fn update_provider_metadata<T>(
    config_dir: &Path,
    initialize: impl FnOnce() -> Result<super::ProviderMetadata, String>,
    mutate: impl FnOnce(&mut super::ProviderMetadata) -> Result<(T, bool), String>,
) -> Result<T, String> {
    let _lease = store_lease(config_dir)
        .ok_or_else(|| "Could not lock provider account metadata".to_string())?;
    restore_marker_under_lease(config_dir)?;
    let current = read_provider_metadata(config_dir)?;
    let fresh = current.is_none();
    let mut metadata = match current {
        Some(metadata) => metadata,
        None => initialize()?,
    };
    let (outcome, changed) = mutate(&mut metadata)?;
    if changed {
        write_provider_metadata(config_dir, metadata)?;
        if fresh {
            write_provider_refusal_marker(config_dir)?;
        }
    }
    Ok(outcome)
}

pub(crate) fn write_provider_metadata(
    config_dir: &Path,
    metadata: super::ProviderMetadata,
) -> Result<(), String> {
    let bytes = serde_yaml::to_string(&ProviderMetadataFile {
        version: METADATA_VERSION,
        metadata,
    })
    .map_err(|_| "Could not serialize provider account metadata".to_string())?;
    write_credential_file(config_dir, PROVIDER_METADATA_FILENAME, bytes.as_bytes())
}

pub(crate) fn write_provider_refusal_marker(config_dir: &Path) -> Result<(), String> {
    write_credential_file(config_dir, CREDENTIALS_FILENAME, b"version: 3\n")
}

pub(crate) fn legacy_account_scopes(
    content: &str,
) -> Result<std::collections::BTreeSet<String>, String> {
    let invalid = || "Cannot inspect legacy provider accounts".to_string();
    let mut scopes = std::collections::BTreeSet::new();
    let mut add = |provider, account: &str| match provider {
        ApiProvider::Anthropic | ApiProvider::OpenAI => {
            scopes.insert(crate::account_lease_scope(provider, account));
        }
        _ => {}
    };
    match credential_file_version(content).map_err(|_| invalid())? {
        None | Some(1) => {
            let file: IdentityFileV1 = serde_yaml::from_str(content).map_err(|_| invalid())?;
            if matches!(file.claude_auth, Some(ClaudeAuthFile::ApiKey { .. })) {
                add(
                    ApiProvider::Anthropic,
                    &v1_record_id("acc", "anthropic", &file.user_id),
                );
            }
            if file.codex_auth.is_some() {
                add(
                    ApiProvider::OpenAI,
                    &v1_record_id("acc", "openai", &file.user_id),
                );
            }
        }
        Some(2) => {
            let file: CredentialStoreFile = serde_yaml::from_str(content).map_err(|_| invalid())?;
            for account in file.accounts {
                if let ProviderFile::Current(provider) = account.api_provider {
                    add(provider, &account.id);
                }
            }
        }
        Some(_) => return Err(invalid()),
    }
    Ok(scopes)
}

// WHY: a v1 file carries no record IDs, and an interrupted import decodes it again,
// so each ID must follow from the record's role and owner and never from a credential,
// which can rotate between attempts. Changing this derivation orphans imported records.
fn v1_record_id(prefix: &str, role: &str, user_id: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    for part in ["cairn-identity-v1-record", prefix, role, user_id] {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part.as_bytes());
    }
    let digest: [u8; 32] = hasher.finalize().into();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    format!(
        "{prefix}_{}",
        uuid::Builder::from_custom_bytes(bytes).into_uuid()
    )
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
            id: v1_record_id("acc", "anthropic", &file.user_id),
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
            id: v1_record_id("acc", "openai", &file.user_id),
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
            id: v1_record_id("acc", "github", &file.user_id),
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

    let git_identity_id = v1_record_id("gi", "default", &file.user_id);
    Ok(CredentialStore {
        user_id: file.user_id,
        accounts,
        git_identities: vec![GitIdentity {
            id: git_identity_id,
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

#[cfg(any(test, feature = "test-utils"))]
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
mod tests;

#[cfg(test)]
mod provider_migration_fixture_tests;

#[cfg(test)]
mod migration_tests;
