//! Non-secret storage intent; no backend activation or credential resolution.
use serde::{Deserialize, Deserializer, Serialize};
use std::path::Path;
use url::{Host, Url};
pub const DEFAULT_LOCAL_CACHE_MAX_BYTES: u64 = 1 << 30;
pub const MAX_LOCAL_CACHE_BYTES: u64 = 1 << 40;

// Length bounds on a proposed backend's text fields ([`backend_from_json`]).
// Far above any real S3 value, they keep a proposed backend's descriptor within
// [`MAX_DESCRIPTOR_BYTES`]. Saved settings are not held to them, so a file that
// loaded before still loads; an over-long in-force descriptor is approved in
// its digest form instead.
const MAX_ENDPOINT_BYTES: usize = 255;
const MAX_REGION_BYTES: usize = 64;
const MAX_BUCKET_BYTES: usize = 255;
const MAX_PREFIX_BYTES: usize = 256;
const MAX_PROJECT_BYTES: usize = 64;

/// The longest a valid section's descriptor can be. Two of them and a
/// sentence fit an operator act's 4096-byte summary.
pub const MAX_DESCRIPTOR_BYTES: usize = 1800;
const _: () = assert!(2 * MAX_DESCRIPTOR_BYTES + 200 < 4096);

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct StorageSettings {
    pub backend: StorageBackendSettings,
    /// Continuous backup. Takes effect only with an S3 backend; absent means
    /// [`BackupSettings::default`].
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backup: Option<BackupSettings>,
}

/// `storage.backup`: what is backed up to the S3 backend, how often, and how
/// many snapshots are kept.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BackupSettings {
    pub enabled: bool,
    pub db: DbBackupSettings,
    pub jj: JjBackupSettings,
    pub retention: BackupRetention,
    /// Free space the volume must keep beyond the compacted copy's estimate.
    pub min_free_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DbBackupSettings {
    pub interval: BackupInterval,
    /// Always true: an uncompacted upload is not offered. The key stays so the
    /// choice is explicit in the file.
    pub compact: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct JjBackupSettings {
    pub interval: BackupInterval,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct BackupRetention {
    pub hourly: u32,
    pub daily: u32,
    pub weekly: u32,
    pub minimum: u32,
}

/// A whole number of seconds, written as `<n><s|m|h|d>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct BackupInterval(pub u64);

pub const MIN_BACKUP_INTERVAL_SECS: u64 = 60 * 60;
pub const DEFAULT_BACKUP_MIN_FREE_BYTES: u64 = 10 << 30;

impl Default for BackupSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            db: DbBackupSettings {
                interval: BackupInterval(24 * 60 * 60),
                compact: true,
            },
            jj: JjBackupSettings {
                interval: BackupInterval(6 * 60 * 60),
            },
            retention: BackupRetention {
                hourly: 24,
                daily: 14,
                weekly: 8,
                minimum: 2,
            },
            min_free_bytes: DEFAULT_BACKUP_MIN_FREE_BYTES,
        }
    }
}

impl BackupInterval {
    pub fn as_secs(self) -> u64 {
        self.0
    }

    pub fn parse(text: &str) -> Result<Self, String> {
        let invalid =
            || "invalid storage.backup interval (use <n>s, <n>m, <n>h or <n>d)".to_string();
        let text = text.trim();
        let split = text
            .find(|c: char| !c.is_ascii_digit())
            .ok_or_else(invalid)?;
        let (number, unit) = text.split_at(split);
        let number: u64 = number.parse().map_err(|_| invalid())?;
        let scale = match unit {
            "s" => 1,
            "m" => 60,
            "h" => 60 * 60,
            "d" => 24 * 60 * 60,
            _ => return Err(invalid()),
        };
        number.checked_mul(scale).map(Self).ok_or_else(invalid)
    }
}

impl std::fmt::Display for BackupInterval {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let secs = self.0;
        match secs {
            0 => write!(f, "0s"),
            s if s % 86_400 == 0 => write!(f, "{}d", s / 86_400),
            s if s % 3_600 == 0 => write!(f, "{}h", s / 3_600),
            s if s % 60 == 0 => write!(f, "{}m", s / 60),
            s => write!(f, "{s}s"),
        }
    }
}

impl Serialize for BackupInterval {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.to_string())
    }
}

/// A byte count written as an integer or `<n><B|KiB|MiB|GiB|TiB>`.
fn parse_bytes(value: &serde_yaml::Value) -> Result<u64, String> {
    let invalid = || "invalid storage.backup.minFreeBytes".to_string();
    if let Some(bytes) = value.as_u64() {
        return Ok(bytes);
    }
    let text = value.as_str().ok_or_else(invalid)?.trim();
    let split = text
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(text.len());
    let (number, unit) = text.split_at(split);
    let number: u64 = number.parse().map_err(|_| invalid())?;
    let scale: u64 = match unit.trim() {
        "" | "B" => 1,
        "KiB" => 1 << 10,
        "MiB" => 1 << 20,
        "GiB" => 1 << 30,
        "TiB" => 1 << 40,
        _ => return Err(invalid()),
    };
    number.checked_mul(scale).ok_or_else(invalid)
}

impl BackupSettings {
    pub fn validate(&self) -> Result<(), String> {
        for interval in [self.db.interval, self.jj.interval] {
            if interval.as_secs() < MIN_BACKUP_INTERVAL_SECS {
                return Err("invalid storage.backup interval (minimum 1h)".into());
            }
        }
        if !self.db.compact {
            return Err("invalid storage.backup.db.compact (only true is supported)".into());
        }
        if self.retention.minimum < 2 {
            return Err("invalid storage.backup.retention.minimum (at least 2)".into());
        }
        Ok(())
    }
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum StorageBackendSettings {
    #[default]
    Local,
    #[serde(rename_all = "camelCase")]
    S3 {
        endpoint: String,
        region: String,
        bucket: String,
        path_style: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        prefix: Option<String>,
        local_cache_max_bytes: u64,
        credentials: CredentialSlotRef,
    },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CredentialSlotRef {
    pub slot: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawStorage {
    backend: StorageBackendSettings,
    #[serde(default)]
    backup: Option<RawBackup>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct RawBackup {
    enabled: Option<bool>,
    db: Option<RawDbBackup>,
    jj: Option<RawJjBackup>,
    retention: Option<RawRetention>,
    min_free_bytes: Option<serde_yaml::Value>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDbBackup {
    interval: Option<String>,
    compact: Option<bool>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawJjBackup {
    interval: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRetention {
    hourly: Option<u32>,
    daily: Option<u32>,
    weekly: Option<u32>,
    minimum: Option<u32>,
}
impl RawBackup {
    fn resolve(self) -> Result<BackupSettings, String> {
        let mut settings = BackupSettings::default();
        if let Some(enabled) = self.enabled {
            settings.enabled = enabled;
        }
        if let Some(db) = self.db {
            if let Some(interval) = db.interval {
                settings.db.interval = BackupInterval::parse(&interval)?;
            }
            if let Some(compact) = db.compact {
                settings.db.compact = compact;
            }
        }
        if let Some(interval) = self.jj.and_then(|jj| jj.interval) {
            settings.jj.interval = BackupInterval::parse(&interval)?;
        }
        if let Some(retention) = self.retention {
            let current = settings.retention;
            settings.retention = BackupRetention {
                hourly: retention.hourly.unwrap_or(current.hourly),
                daily: retention.daily.unwrap_or(current.daily),
                weekly: retention.weekly.unwrap_or(current.weekly),
                minimum: retention.minimum.unwrap_or(current.minimum),
            };
        }
        if let Some(value) = self.min_free_bytes {
            settings.min_free_bytes = parse_bytes(&value)?;
        }
        settings.validate()?;
        Ok(settings)
    }
}
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
enum RawBackend {
    Local {},
    #[serde(rename_all = "camelCase")]
    S3 {
        endpoint: String,
        region: String,
        bucket: String,
        #[serde(default = "path_style_default")]
        path_style: bool,
        #[serde(default)]
        prefix: Option<String>,
        #[serde(default = "cache_default")]
        local_cache_max_bytes: u64,
        credentials: CredentialSlotRef,
    },
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawCredentials {
    slot: String,
    project: Option<String>,
}
fn path_style_default() -> bool {
    true
}
fn cache_default() -> u64 {
    DEFAULT_LOCAL_CACHE_MAX_BYTES
}

// Suppress serde's unexpected-value and unknown-field diagnostics: these inputs
// can contain mistakenly pasted secrets, including in mapping keys.
fn safe_raw<'de, D: Deserializer<'de>, T: serde::de::DeserializeOwned>(
    d: D,
    field: &'static str,
) -> Result<T, D::Error> {
    let value = serde_yaml::Value::deserialize(d).map_err(|_| serde::de::Error::custom(field))?;
    serde_yaml::from_value(value)
        .map_err(|error| serde::de::Error::custom(safe_error_field(&error.to_string(), field)))
}
fn safe_error_field(error: &str, fallback: &'static str) -> &'static str {
    for field in [
        "invalid storage.backend.credentials.slot",
        "invalid storage.backend.credentials.project",
        "invalid storage.backend.endpoint",
        "invalid storage.backend.region",
        "invalid storage.backend.bucket",
        "invalid storage.backend.prefix",
        "invalid storage.backend.localCacheMaxBytes",
        "invalid storage.backup interval",
        "invalid storage.backup.db.compact",
        "invalid storage.backup.retention.minimum",
        "invalid storage.backup.minFreeBytes",
        "invalid storage.backup schema",
    ] {
        if error.contains(field) {
            return field;
        }
    }
    fallback
}
impl<'de> Deserialize<'de> for StorageSettings {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let raw: RawStorage = safe_raw(d, "invalid storage.backend schema")?;
        let backup = raw
            .backup
            .map(RawBackup::resolve)
            .transpose()
            .map_err(serde::de::Error::custom)?;
        Ok(Self {
            backend: raw.backend,
            backup,
        })
    }
}
impl<'de> Deserialize<'de> for BackupSettings {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let raw: RawBackup = safe_raw(d, "invalid storage.backup schema")?;
        raw.resolve().map_err(serde::de::Error::custom)
    }
}
impl<'de> Deserialize<'de> for CredentialSlotRef {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let raw: RawCredentials =
            safe_raw(d, "invalid storage.backend.credentials slot/project schema")?;
        let result = Self {
            slot: raw.slot,
            project: raw.project,
        };
        result.validate().map_err(serde::de::Error::custom)?;
        Ok(result)
    }
}
impl<'de> Deserialize<'de> for StorageBackendSettings {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let raw: RawBackend = safe_raw(d, "invalid storage.backend fields or credentials")?;
        let mut result = match raw {
            RawBackend::Local {} => Self::Local,
            RawBackend::S3 {
                endpoint,
                region,
                bucket,
                path_style,
                prefix,
                local_cache_max_bytes,
                credentials,
            } => Self::S3 {
                endpoint,
                region,
                bucket,
                path_style,
                prefix,
                local_cache_max_bytes,
                credentials,
            },
        };
        result.normalize().map_err(serde::de::Error::custom)?;
        Ok(result)
    }
}
impl CredentialSlotRef {
    pub fn validate(&self) -> Result<(), String> {
        let segments: Vec<_> = self.slot.split('.').collect();
        if !(1..=4).contains(&segments.len())
            || segments.iter().any(|s| {
                s.is_empty()
                    || s.len() > 32
                    || !s.as_bytes()[0].is_ascii_lowercase()
                    || !s
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            })
            || cairn_common::identity::CredentialRef::new(&self.slot).is_err()
            || segments.iter().any(|s| {
                [
                    "secret",
                    "token",
                    "password",
                    "access-key",
                    "accesskey",
                    "private-key",
                ]
                .iter()
                .any(|marker| s.contains(marker))
            })
        {
            return Err("invalid storage.backend.credentials.slot".into());
        }
        if let Some(project) = &self.project {
            if project.is_empty()
                || cairn_uri::canonical_project(project) != *project
                || !project
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
                || !project.as_bytes()[0].is_ascii_alphanumeric()
            {
                return Err("invalid storage.backend.credentials.project".into());
            }
        }
        Ok(())
    }
}
impl StorageSettings {
    pub fn validate(&self) -> Result<(), String> {
        if let Some(backup) = &self.backup {
            backup.validate()?;
        }
        self.backend.clone().normalize()
    }
    /// The backup settings in force: the configured ones, or the defaults.
    pub fn backup(&self) -> BackupSettings {
        self.backup.clone().unwrap_or_default()
    }
    /// Whether backups run: an S3 backend and `storage.backup.enabled`.
    pub fn backup_active(&self) -> bool {
        matches!(self.backend, StorageBackendSettings::S3 { .. }) && self.backup().enabled
    }
    pub fn normalized(&self) -> Result<Self, String> {
        let mut result = self.clone();
        result.backend.normalize()?;
        if let Some(backup) = &result.backup {
            backup.validate()?;
        }
        Ok(result)
    }
}
fn dns_label(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 63
        && value.as_bytes()[0].is_ascii_alphanumeric()
        && value.as_bytes()[value.len() - 1].is_ascii_alphanumeric()
        && value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}
impl StorageBackendSettings {
    fn normalize(&mut self) -> Result<(), String> {
        let Self::S3 {
            endpoint,
            region,
            bucket,
            path_style,
            prefix,
            local_cache_max_bytes,
            credentials,
        } = self
        else {
            return Ok(());
        };
        let url = Url::parse(endpoint).map_err(|_| "invalid storage.backend.endpoint")?;
        // Reject authored paths before URL dot-segment normalization hides them.
        let authority = endpoint
            .split_once("://")
            .map(|(_, rest)| rest)
            .unwrap_or("");
        let suffix = authority.find('/').map(|i| &authority[i..]).unwrap_or("");
        if !matches!(url.scheme(), "http" | "https")
            || url.host().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || authority.split('/').next().unwrap_or("").contains('@')
            || url.query().is_some()
            || url.fragment().is_some()
            || !matches!(suffix, "" | "/")
            || endpoint
                .chars()
                .any(|c| c.is_whitespace() || c.is_control() || c == '\\')
        {
            return Err("invalid storage.backend.endpoint".into());
        }
        // Region and bucket grammars match what the SigV4 signer and S3Backend
        // accept, so validated settings are always constructible.
        if region.is_empty()
            || !region
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        {
            return Err("invalid storage.backend.region".into());
        }
        if bucket.is_empty()
            || matches!(bucket.as_str(), "." | "..")
            || !bucket
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-'))
        {
            return Err("invalid storage.backend.bucket".into());
        }
        if !*path_style
            && (!dns_label(bucket)
                || !matches!(url.host(), Some(Host::Domain(host)) if host.split('.').all(dns_label)))
        {
            return Err("invalid storage.backend.bucket or endpoint for virtual hosting".into());
        }
        if let Some(value) = prefix {
            let normalized = value.strip_suffix('/').unwrap_or(value);
            if normalized.is_empty()
                || normalized
                    .split('/')
                    .any(|s| s.is_empty() || s == "." || s == "..")
                || normalized.chars().any(|c| c.is_control() || c == '\\')
            {
                return Err("invalid storage.backend.prefix".into());
            }
            *value = normalized.to_string();
        }
        if *local_cache_max_bytes > MAX_LOCAL_CACHE_BYTES {
            return Err("invalid storage.backend.localCacheMaxBytes (maximum 1 TiB)".into());
        }
        credentials.validate()?;
        *endpoint = url.origin().ascii_serialization();
        Ok(())
    }
}
/// Missing storage is local; malformed storage is always an error.
pub fn load_storage_settings(config_dir: &Path) -> Result<StorageSettings, String> {
    load_saved_storage(config_dir).settings
}

fn storage_from_root(root: &serde_yaml::Mapping) -> Result<StorageSettings, String> {
    match root.get("storage") {
        None => Ok(StorageSettings::default()),
        Some(value) => serde_yaml::from_value(value.clone()).map_err(|error| {
            safe_error_field(&error.to_string(), "invalid storage.backend schema").into()
        }),
    }
}

fn sha256_hex(text: &[u8]) -> String {
    use sha2::Digest;
    hex::encode(sha2::Sha256::digest(text))
}

/// The saved `storage:` as the floor and the write both see it: the parsed
/// settings, and a digest of its exact value that tells two unreadable files
/// (or two spellings of one setting) apart.
#[derive(Debug, Clone, PartialEq)]
pub struct SavedStorage {
    pub settings: Result<StorageSettings, String>,
    digest: String,
    /// The `storage` value, when the file itself parsed.
    raw: Option<Option<serde_yaml::Value>>,
}

impl SavedStorage {
    fn from_root(root: &serde_yaml::Mapping) -> Self {
        let raw = root.get("storage").cloned();
        Self {
            settings: storage_from_root(root),
            digest: storage_digest(raw.as_ref()),
            raw: Some(raw),
        }
    }

    fn unparsed(error: &str, bytes: &[u8]) -> Self {
        let mut text = b"file:".to_vec();
        text.extend_from_slice(bytes);
        Self {
            settings: Err(error.to_string()),
            digest: sha256_hex(&text),
            raw: None,
        }
    }

    /// How the operator act names this state when it does not parse.
    fn unreadable(&self) -> String {
        format!("unreadable sha256={}", self.digest)
    }
}

fn storage_digest(raw: Option<&serde_yaml::Value>) -> String {
    let text = match raw {
        None => "absent".to_string(),
        Some(value) => format!("value:{}", serde_yaml::to_string(value).unwrap_or_default()),
    };
    sha256_hex(text.as_bytes())
}

/// [`load_storage_settings`] with the digest a compare-and-set checks.
pub fn load_saved_storage(config_dir: &Path) -> SavedStorage {
    let content = match std::fs::read(crate::settings::get_settings_path(config_dir)) {
        Ok(content) => content,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return SavedStorage::from_root(&serde_yaml::Mapping::new())
        }
        Err(_) => return SavedStorage::unparsed("failed to read storage settings", b""),
    };
    let Ok(root) = serde_yaml::from_slice::<serde_yaml::Value>(&content) else {
        return SavedStorage::unparsed("invalid settings YAML", &content);
    };
    match root {
        serde_yaml::Value::Null => SavedStorage::from_root(&serde_yaml::Mapping::new()),
        serde_yaml::Value::Mapping(root) => SavedStorage::from_root(&root),
        _ => SavedStorage::unparsed("invalid settings root", &content),
    }
}

/// A client's `storage.backend`, validated and normalized, with an error that
/// names the field and never repeats the input. Its text fields are held to
/// the proposal length bounds.
pub fn backend_from_json(value: serde_json::Value) -> Result<StorageBackendSettings, String> {
    let backend: StorageBackendSettings = serde_json::from_value(value).map_err(|error| {
        safe_error_field(&error.to_string(), "invalid storage.backend schema").to_string()
    })?;
    if let StorageBackendSettings::S3 {
        endpoint,
        region,
        bucket,
        prefix,
        credentials,
        ..
    } = &backend
    {
        for (field, value, bound) in [
            ("endpoint", Some(endpoint), MAX_ENDPOINT_BYTES),
            ("region", Some(region), MAX_REGION_BYTES),
            ("bucket", Some(bucket), MAX_BUCKET_BYTES),
            ("prefix", prefix.as_ref(), MAX_PREFIX_BYTES),
            (
                "credentials.project",
                credentials.project.as_ref(),
                MAX_PROJECT_BYTES,
            ),
        ] {
            if value.is_some_and(|value| value.len() > bound) {
                return Err(format!(
                    "invalid storage.backend.{field} (at most {bound} bytes)"
                ));
            }
        }
    }
    Ok(backend)
}

/// A client's `storage.backup`, validated, with an error that names the field
/// and never repeats the input.
pub fn backup_from_json(value: serde_json::Value) -> Result<BackupSettings, String> {
    serde_json::from_value(value).map_err(|error| {
        safe_error_field(&error.to_string(), "invalid storage.backup schema").to_string()
    })
}

/// One proposed edit of a `storage:` section as the operator floor sees it:
/// whether it needs local user verification, and the descriptors of the
/// in-force and proposed section the operator approves.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageEdit {
    pub raises: bool,
    pub from: String,
    pub to: String,
}

/// `value` with every byte outside RFC 3986 unreserved written as `%XX`, so
/// no value can contain a separator, an `=`, a `%` of its own, `;` or `->`.
fn descriptor_value(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            encoded.push(byte as char);
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    encoded
}

/// `%00` stands for an absent optional value; an encoded real value never
/// contains it, because a literal `%` is written `%25`.
fn descriptor_optional(value: Option<&str>) -> String {
    value.map_or_else(|| "%00".to_string(), descriptor_value)
}

/// An in-force descriptor as the act carries it: itself when it fits
/// [`MAX_DESCRIPTOR_BYTES`], otherwise its SHA-256 and length, which still
/// binds it. Only `from` takes this form: the state already in force. `to`
/// names what comes into force and is always verbatim; one too long for the
/// act's summary is refused at encoding, and saving the over-long half first
/// replaces it.
fn bounded(descriptor: String) -> String {
    if descriptor.len() <= MAX_DESCRIPTOR_BYTES {
        descriptor
    } else {
        format!(
            "digest sha256={} bytes={}",
            sha256_hex(descriptor.as_bytes()),
            descriptor.len()
        )
    }
}

/// The canonical text of a backend for the operator to approve: every field
/// a backend edit is compared on, at the precision it is compared at, in a
/// fixed order. `localCacheMaxBytes` is absent because it never raises.
pub fn backend_descriptor(backend: &StorageBackendSettings) -> String {
    match backend {
        StorageBackendSettings::Local => "local".into(),
        StorageBackendSettings::S3 {
            endpoint,
            region,
            bucket,
            path_style,
            prefix,
            credentials,
            ..
        } => format!(
            "s3 endpoint={} region={} bucket={} prefix={} pathStyle={path_style} slot={} project={}",
            descriptor_value(endpoint),
            descriptor_value(region),
            descriptor_value(bucket),
            descriptor_optional(prefix.as_deref()),
            descriptor_value(&credentials.slot),
            descriptor_optional(credentials.project.as_deref()),
        ),
    }
}

/// The canonical text of a backup section: exact seconds and bytes, never
/// the `1d` or `20GiB` display forms.
pub fn backup_descriptor(backup: &BackupSettings) -> String {
    let BackupRetention {
        hourly,
        daily,
        weekly,
        minimum,
    } = backup.retention;
    format!(
        "enabled={} interval=db:{}/jj:{} retention={hourly}/{daily}/{weekly}/{minimum} minFree={}",
        backup.enabled,
        backup.db.interval.as_secs(),
        backup.jj.interval.as_secs(),
        backup.min_free_bytes,
    )
}

/// The descriptor a save from an unreadable file approves: the section it
/// writes, and what comes into force with it. When the write would make the
/// file parse, the other half becomes live too, so it is named; otherwise the
/// file stays unreadable.
fn from_unreadable(current: &SavedStorage, section: &StorageSection, to: String) -> String {
    let result = current.raw.as_ref().and_then(|raw| {
        let mut root = serde_yaml::Mapping::new();
        if let Some(raw) = raw {
            root.insert("storage".into(), raw.clone());
        }
        apply_section(&mut root, section).ok()?;
        storage_from_root(&root).ok()
    });
    match (result, section) {
        (Some(result), StorageSection::Backend(_)) => {
            format!("{to}; backup {}", backup_descriptor(&result.backup()))
        }
        (Some(result), StorageSection::Backup(_)) => {
            format!("{to}; backend {}", backend_descriptor(&result.backend))
        }
        (None, _) => format!("{to}; storage unreadable"),
    }
}

/// A backend edit raises on any change to where data is stored or which slot
/// signs for it, and on an unreadable current file; a change to the local
/// cache budget alone, or no change, does not.
pub fn backend_edit(current: &SavedStorage, next: &StorageBackendSettings) -> StorageEdit {
    let to = backend_descriptor(next);
    match &current.settings {
        Err(_) => StorageEdit {
            raises: true,
            from: current.unreadable(),
            to: from_unreadable(current, &StorageSection::Backend(next.clone()), to),
        },
        Ok(settings) => {
            let from = backend_descriptor(&settings.backend);
            StorageEdit {
                raises: from != to,
                from: bounded(from),
                to,
            }
        }
    }
}

/// A backup edit raises when it reduces recovery depth: turning backups off,
/// lowering any retention count, lengthening an interval, raising the free
/// space floor, or replacing an unreadable file. Every comparison is against
/// the effective section, so an absent `backup:` compares as the defaults.
pub fn backup_edit(current: &SavedStorage, next: &BackupSettings) -> StorageEdit {
    let to = backup_descriptor(next);
    let Ok(settings) = &current.settings else {
        return StorageEdit {
            raises: true,
            from: current.unreadable(),
            to: from_unreadable(current, &StorageSection::Backup(next.clone()), to),
        };
    };
    let was = settings.backup();
    let (old, new) = (was.retention, next.retention);
    let raises = (was.enabled && !next.enabled)
        || new.hourly < old.hourly
        || new.daily < old.daily
        || new.weekly < old.weekly
        || new.minimum < old.minimum
        || next.db.interval > was.db.interval
        || next.jj.interval > was.jj.interval
        || next.min_free_bytes > was.min_free_bytes;
    StorageEdit {
        raises,
        from: bounded(backup_descriptor(&was)),
        to,
    }
}

/// One section of `storage:` to write.
#[derive(Debug, Clone)]
pub enum StorageSection {
    Backend(StorageBackendSettings),
    Backup(BackupSettings),
}

/// The refusal when `storage:` changed after the edit was classified.
pub const STORAGE_CHANGED: &str = "Storage settings changed; review and save again";

/// Replace `section`'s key in `root`'s `storage`, leaving everything else as
/// it is. A backup written where no backend is configured also writes the
/// effective `backend: local`.
fn apply_section(root: &mut serde_yaml::Mapping, section: &StorageSection) -> Result<(), String> {
    let (key, value) = match section.clone() {
        StorageSection::Backend(mut backend) => {
            backend.normalize()?;
            ("backend", serde_yaml::to_value(backend))
        }
        StorageSection::Backup(backup) => {
            backup.validate()?;
            ("backup", serde_yaml::to_value(backup))
        }
    };
    let value = value.map_err(|_| "failed to serialize storage settings")?;
    let storage = root
        .entry("storage".into())
        .or_insert_with(|| serde_yaml::Value::Mapping(Default::default()));
    if !storage.is_mapping() {
        *storage = serde_yaml::Value::Mapping(Default::default());
    }
    let storage = storage.as_mapping_mut().expect("storage is a mapping");
    if key == "backup" && !storage.contains_key("backend") {
        storage.insert(
            "backend".into(),
            serde_yaml::to_value(StorageBackendSettings::Local)
                .map_err(|_| "failed to serialize storage settings")?,
        );
    }
    storage.insert(key.into(), value);
    Ok(())
}

/// Write one section of `storage:` only if the saved `storage` value is still
/// exactly `expected`'s (by digest, so one unreadable file never stands for
/// another), so the floor decision and the write see the same state. Only
/// that section's key is replaced: the other half of `storage:` and every
/// other key keep their text, even when they do not parse.
pub fn update_storage_settings(
    config_dir: &Path,
    expected: &SavedStorage,
    section: StorageSection,
) -> Result<(), String> {
    // Validate before touching the file, so invalid input leaves it as it is.
    apply_section(&mut serde_yaml::Mapping::new(), &section)?;
    let mut refused = None;
    let written = crate::settings::mutate_workspace_settings(
        config_dir,
        "cairn: update storage settings",
        |root| {
            if SavedStorage::from_root(root).digest != expected.digest {
                refused = Some(STORAGE_CHANGED);
                return Err(STORAGE_CHANGED.to_string());
            }
            apply_section(root, &section)
        },
    );
    // The settings writer's own errors can quote the file; storage refusals
    // never repeat what the file holds.
    written.map_err(|error| match refused {
        Some(refusal) => refusal.to_string(),
        None if error == "failed to serialize storage settings" => error,
        None => "the settings file could not be read or written".to_string(),
    })
}
/// Persist only root storage; None restores omission and the effective local default.
pub fn set_storage_settings(
    config_dir: &Path,
    settings: Option<&StorageSettings>,
) -> Result<(), String> {
    let settings = settings.map(StorageSettings::normalized).transpose()?;
    crate::settings::mutate_workspace_settings(
        config_dir,
        "cairn: update storage settings",
        |root| {
            if let Some(settings) = settings {
                root.insert(
                    "storage".into(),
                    serde_yaml::to_value(settings)
                        .map_err(|_| "failed to serialize storage settings")?,
                );
            } else {
                root.remove("storage");
            }
            Ok(())
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};
    fn s3() -> Value {
        json!({"backend":{"kind":"s3","endpoint":"http://S3.bglab.lan:9000/","region":"bglab","bucket":"cairn","credentials":{"slot":"s3.cairn"}}})
    }
    fn parse(value: Value) -> Result<StorageSettings, serde_json::Error> {
        serde_json::from_value(value)
    }
    #[test]
    fn storage_defaults_roundtrip_and_normalize() {
        let settings = parse(s3()).unwrap();
        if let StorageBackendSettings::S3 {
            endpoint,
            path_style,
            local_cache_max_bytes,
            ..
        } = &settings.backend
        {
            assert_eq!(endpoint, "http://s3.bglab.lan:9000");
            assert!(*path_style);
            assert_eq!(*local_cache_max_bytes, DEFAULT_LOCAL_CACHE_MAX_BYTES);
        } else {
            panic!("expected S3")
        }
        assert_eq!(
            parse(serde_json::to_value(&settings).unwrap()).unwrap(),
            settings
        );
        let mut scoped = s3();
        scoped["backend"]["credentials"]["project"] = json!("project-id");
        scoped["backend"]["prefix"] = json!("namespace/nested/");
        scoped["backend"]["localCacheMaxBytes"] = json!(MAX_LOCAL_CACHE_BYTES);
        let scoped = parse(scoped).unwrap();
        assert_eq!(
            serde_json::to_value(scoped).unwrap()["backend"]["prefix"],
            "namespace/nested"
        );
        assert_eq!(
            parse(json!({"backend":{"kind":"local"}})).unwrap(),
            StorageSettings::default()
        );
    }
    #[test]
    fn storage_rejects_invalid_fields_and_secret_material_without_echo() {
        for yaml in [
            "backend: {kind: local, DO_NOT_ECHO: one, DO_NOT_ECHO: two}",
            "backend: {kind: s3, credentials: {slot: DO_NOT_ECHO, slot: duplicate}}",
        ] {
            let error = serde_yaml::from_str::<StorageSettings>(yaml)
                .unwrap_err()
                .to_string();
            assert!(!error.contains("DO_NOT_ECHO"));
        }
        for (field, bad) in [
            ("endpoint", json!("https://user:DO_NOT_ECHO@example.com")),
            ("endpoint", json!("http://example.com/path")),
            ("endpoint", json!("http://example.com/a/..")),
            ("endpoint", json!("http://example.com?DO_NOT_ECHO")),
            ("endpoint", json!("http://example.com#DO_NOT_ECHO")),
            ("endpoint", json!("file:///DO_NOT_ECHO")),
            ("endpoint", json!("http:///DO_NOT_ECHO")),
            ("endpoint", json!(" http://example.com")),
            ("region", json!("bad region")),
            ("region", json!("us:east")),
            ("region", json!("DO_NOT_ECHO/x")),
            ("region", json!("")),
            ("bucket", json!("")),
            ("bucket", json!("a/b")),
            ("bucket", json!("my_bucket")),
            ("bucket", json!("DO_NOT_ECHO_x")),
            ("bucket", json!(".")),
            ("bucket", json!("..")),
            ("prefix", json!("../DO_NOT_ECHO")),
            ("prefix", json!("/namespace")),
            ("prefix", json!("a//b")),
            ("prefix", json!("a/./b")),
            ("prefix", json!("a\\b")),
            ("localCacheMaxBytes", json!(MAX_LOCAL_CACHE_BYTES + 1)),
            ("localCacheMaxBytes", json!(-1)),
            ("kind", json!("DO_NOT_ECHO")),
            ("accessKeyId", json!("DO_NOT_ECHO")),
        ] {
            let mut value = s3();
            value["backend"][field] = bad;
            let error = parse(value).unwrap_err().to_string();
            assert!(!error.contains("DO_NOT_ECHO"), "{field}: {error}");
        }
        for (field, good) in [
            ("region", "us-east-1"),
            ("region", "Garage_Region.2"),
            ("bucket", "My.Bucket-1"),
            ("bucket", "..."),
        ] {
            let mut value = s3();
            value["backend"][field] = json!(good);
            assert!(parse(value).is_ok(), "{field}: {good}");
        }
        for slot in [
            "AKIAIOSFODNN7EXAMPLE",
            "secret.value",
            "s3.secret-key",
            "s3.session-token",
            "token.value",
            "s3.secretAccessKey",
            "0123456789abcdef0123456789abcdef",
            "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ4In0.signature",
            "a.b.c.d.e",
            "s3.bad/slot",
            "",
            "s3.DO_NOT_ECHO",
        ] {
            let mut value = s3();
            value["backend"]["credentials"]["slot"] = json!(slot);
            assert!(parse(value).is_err(), "{slot}");
        }
        for project in ["", "../path", "UPPER", "a/b", "a b"] {
            let mut value = s3();
            value["backend"]["credentials"]["project"] = json!(project);
            assert!(parse(value).is_err());
        }
        for key in [
            "accessKeyId",
            "secretAccessKey",
            "sessionToken",
            "DO_NOT_ECHO",
        ] {
            let mut value = s3();
            value["backend"]["credentials"][key] = json!("DO_NOT_ECHO");
            assert!(!parse(value)
                .unwrap_err()
                .to_string()
                .contains("DO_NOT_ECHO"));
        }
        let mut value = s3();
        value["unknown"] = json!(true);
        assert!(parse(value).is_err());
        assert!(parse(json!({"backend":{"kind":"local","endpoint":"DO_NOT_ECHO"}})).is_err());
    }
    #[test]
    fn backup_settings_default_parse_validate_and_round_trip() {
        let settings = parse(s3()).unwrap();
        assert_eq!(settings.backup, None);
        assert_eq!(settings.backup(), BackupSettings::default());
        assert!(settings.backup_active());
        assert!(
            !StorageSettings::default().backup_active(),
            "local never backs up"
        );

        let mut value = s3();
        value["backup"] = json!({
            "enabled": true,
            "db": {"interval": "12h", "compact": true},
            "jj": {"interval": "90m"},
            "retention": {"hourly": 0, "daily": 7, "weekly": 4, "minimum": 3},
            "minFreeBytes": "20GiB"
        });
        let parsed = parse(value).unwrap();
        let backup = parsed.backup.clone().unwrap();
        assert_eq!(backup.db.interval.as_secs(), 12 * 3600);
        assert_eq!(backup.jj.interval.as_secs(), 90 * 60);
        assert_eq!(backup.retention.minimum, 3);
        assert_eq!(backup.min_free_bytes, 20 << 30);
        let written = serde_json::to_value(&parsed).unwrap();
        assert_eq!(written["backup"]["jj"]["interval"], "90m");
        assert_eq!(parse(written).unwrap(), parsed);

        let mut off = s3();
        off["backup"] = json!({"enabled": false});
        assert!(!parse(off).unwrap().backup_active());

        for (backup, field) in [
            (json!({"db": {"interval": "30m"}}), "interval"),
            (json!({"jj": {"interval": "soon"}}), "interval"),
            (json!({"db": {"compact": false}}), "compact"),
            (json!({"retention": {"minimum": 1}}), "minimum"),
            (json!({"minFreeBytes": "lots"}), "minFreeBytes"),
            (json!({"DO_NOT_ECHO": 1}), "storage"),
        ] {
            let mut value = s3();
            value["backup"] = backup;
            let error = parse(value).unwrap_err().to_string();
            assert!(error.contains(field), "{field}: {error}");
            assert!(!error.contains("DO_NOT_ECHO"), "{error}");
        }
    }
    fn s3_backend(edit: impl FnOnce(&mut Value)) -> StorageBackendSettings {
        let mut value = s3();
        edit(&mut value["backend"]);
        parse(value).unwrap().backend
    }

    /// The saved state of a file whose `storage` is `value` (absent for `None`).
    fn saved(value: Option<Value>) -> SavedStorage {
        let mut root = serde_yaml::Mapping::new();
        if let Some(value) = value {
            root.insert("storage".into(), serde_yaml::to_value(value).unwrap());
        }
        SavedStorage::from_root(&root)
    }

    fn with_backup(backup: Value) -> SavedStorage {
        let mut value = s3();
        value["backup"] = backup;
        saved(Some(value))
    }

    fn backup(value: Value) -> BackupSettings {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn backend_edits_raise_on_every_location_or_slot_change() {
        let current = saved(Some(s3()));
        for (field, value) in [
            ("endpoint", json!("https://other.example.com")),
            ("region", json!("us-east-1")),
            ("bucket", json!("other")),
            ("prefix", json!("nested")),
            ("pathStyle", json!(false)),
        ] {
            let next = s3_backend(|backend| backend[field] = value);
            assert!(backend_edit(&current, &next).raises, "{field}");
        }
        for (field, value) in [("slot", json!("s3.other")), ("project", json!("demo"))] {
            let next = s3_backend(|backend| backend["credentials"][field] = value);
            assert!(backend_edit(&current, &next).raises, "credentials.{field}");
        }
        let cache = s3_backend(|backend| backend["localCacheMaxBytes"] = json!(0));
        assert!(!backend_edit(&current, &cache).raises);
        let same = current.settings.as_ref().unwrap().backend.clone();
        let edit = backend_edit(&current, &same);
        assert!(!edit.raises);
        assert_eq!(edit.from, edit.to);
        let local = backend_edit(&current, &StorageBackendSettings::Local);
        assert!(local.raises);
        assert_eq!(local.to, "local");
        let to_s3 = backend_edit(&saved(None), &same);
        assert!(to_s3.raises);
        assert_eq!(to_s3.from, "local");
        let broken = saved(Some(json!({"backend": {"kind": "unknown"}})));
        let unreadable = backend_edit(&broken, &StorageBackendSettings::Local);
        assert!(unreadable.raises);
        assert!(unreadable.from.starts_with("unreadable sha256="));
        assert_eq!(
            backend_descriptor(&same),
            "s3 endpoint=http%3A%2F%2Fs3.bglab.lan%3A9000 region=bglab bucket=cairn \
             prefix=%00 pathStyle=true slot=s3.cairn project=%00"
        );
    }

    #[test]
    fn backup_edits_raise_only_when_they_reduce_recovery_depth() {
        let defaults = saved(Some(s3()));
        let base = BackupSettings::default();
        let with = |edit: &dyn Fn(&mut Value)| {
            let mut value = serde_json::to_value(&base).unwrap();
            edit(&mut value);
            backup(value)
        };
        for (label, raises, next) in [
            ("off", true, with(&|v| v["enabled"] = json!(false))),
            (
                "hourly lowered",
                true,
                with(&|v| v["retention"]["hourly"] = json!(23)),
            ),
            (
                "daily lowered",
                true,
                with(&|v| v["retention"]["daily"] = json!(13)),
            ),
            (
                "weekly lowered",
                true,
                with(&|v| v["retention"]["weekly"] = json!(7)),
            ),
            (
                "db lengthened",
                true,
                with(&|v| v["db"]["interval"] = json!("9999d")),
            ),
            (
                "jj lengthened",
                true,
                with(&|v| v["jj"]["interval"] = json!("7h")),
            ),
            (
                "minFree raised",
                true,
                with(&|v| v["minFreeBytes"] = json!("4TiB")),
            ),
            (
                "hourly raised",
                false,
                with(&|v| v["retention"]["hourly"] = json!(48)),
            ),
            (
                "daily raised",
                false,
                with(&|v| v["retention"]["daily"] = json!(30)),
            ),
            (
                "weekly raised",
                false,
                with(&|v| v["retention"]["weekly"] = json!(9)),
            ),
            (
                "minimum raised",
                false,
                with(&|v| v["retention"]["minimum"] = json!(3)),
            ),
            (
                "db shortened",
                false,
                with(&|v| v["db"]["interval"] = json!("12h")),
            ),
            (
                "jj shortened",
                false,
                with(&|v| v["jj"]["interval"] = json!("1h")),
            ),
            (
                "minFree lowered",
                false,
                with(&|v| v["minFreeBytes"] = json!(0)),
            ),
            ("unchanged", false, base.clone()),
            (
                "mixed",
                true,
                with(&|v| {
                    v["jj"]["interval"] = json!("1h");
                    v["retention"]["daily"] = json!(1);
                }),
            ),
        ] {
            assert_eq!(backup_edit(&defaults, &next).raises, raises, "{label}");
        }
        // The minimum is already at its floor of 2 in the defaults; lower it
        // from a configured 3.
        let three = with_backup(json!({"retention": {"minimum": 3}}));
        assert!(backup_edit(&three, &base).raises, "minimum lowered from 3");
        let off = with_backup(json!({"enabled": false}));
        assert!(!backup_edit(&off, &base).raises, "enabling never raises");
        // An absent `backup:` and the explicit defaults are the same state.
        let explicit = with_backup(serde_json::to_value(&base).unwrap());
        assert_eq!(backup_edit(&explicit, &base), backup_edit(&defaults, &base));
        assert!(backup_edit(&saved(Some(json!({"backend": {}}))), &base).raises);
        assert_eq!(
            backup_descriptor(&base),
            "enabled=true interval=db:86400/jj:21600 retention=24/14/8/2 minFree=10737418240"
        );
    }

    /// The test grammar: `local`, or `s3` and seven `key=value` pairs in fixed
    /// order, each value percent-decoded, `%00` for absent.
    fn parse_backend_descriptor(text: &str) -> Option<Vec<Option<String>>> {
        if text == "local" {
            return Some(Vec::new());
        }
        let mut words = text.split(' ');
        (words.next()? == "s3").then_some(())?;
        let keys = [
            "endpoint",
            "region",
            "bucket",
            "prefix",
            "pathStyle",
            "slot",
            "project",
        ];
        let mut values = Vec::new();
        for key in keys {
            let (name, value) = words.next()?.split_once('=')?;
            (name == key).then_some(())?;
            if value == "%00" {
                values.push(None);
                continue;
            }
            let mut bytes = Vec::new();
            let mut raw = value.bytes();
            while let Some(byte) = raw.next() {
                if byte == b'%' {
                    let hex = [raw.next()?, raw.next()?];
                    bytes.push(u8::from_str_radix(std::str::from_utf8(&hex).ok()?, 16).ok()?);
                } else {
                    (byte.is_ascii_alphanumeric() || b"-._~".contains(&byte)).then_some(())?;
                    bytes.push(byte);
                }
            }
            values.push(Some(String::from_utf8(bytes).ok()?));
        }
        words.next().is_none().then_some(values)
    }

    #[test]
    fn backend_descriptors_are_injective_and_parse_back() {
        let prefixes = [
            None,
            Some("a b"),
            Some("x=y"),
            Some("p -> s3 endpoint=evil"),
            Some("%41"),
            Some("A"),
            Some("%00"),
            Some("a/b"),
            Some("q\"r"),
            Some("caf\u{e9}"),
        ];
        let mut configs = vec![StorageBackendSettings::Local];
        for prefix in prefixes {
            for project in [None, Some("demo")] {
                for path_style in [true, false] {
                    for slot in ["s3.cairn", "s3.cairn-b"] {
                        configs.push(StorageBackendSettings::S3 {
                            endpoint: "https://s3.example.com".into(),
                            region: "r".into(),
                            bucket: "b".into(),
                            path_style,
                            prefix: prefix.map(str::to_string),
                            local_cache_max_bytes: 0,
                            credentials: CredentialSlotRef {
                                slot: slot.into(),
                                project: project.map(str::to_string),
                            },
                        });
                    }
                }
            }
        }
        // An empty prefix never validates, but its descriptor still differs
        // from an absent one.
        let mut empty = configs[1].clone();
        if let StorageBackendSettings::S3 { prefix, .. } = &mut empty {
            *prefix = Some(String::new());
        }
        configs.push(empty);
        let mut seen = std::collections::HashMap::new();
        for config in &configs {
            let text = backend_descriptor(config);
            assert!(!text.contains(" -> "), "{text}");
            let parsed = parse_backend_descriptor(&text).expect(&text);
            if let StorageBackendSettings::S3 {
                prefix,
                credentials,
                ..
            } = config
            {
                assert_eq!(parsed[3], prefix.clone(), "{text}");
                assert_eq!(parsed[6], credentials.project.clone(), "{text}");
                assert_eq!(parsed[5].as_deref(), Some(credentials.slot.as_str()));
            }
            if let Some(other) = seen.insert(text.clone(), config) {
                panic!("{other:?} and {config:?} share {text}");
            }
        }
    }

    #[test]
    fn a_worst_case_descriptor_stays_within_the_act_text_bound() {
        let host = vec!["a".repeat(63); 3].join(".") + "." + &"b".repeat(40);
        let mut worst = s3()["backend"].clone();
        worst["endpoint"] = json!(format!("https://{host}:65535"));
        worst["region"] = json!("r".repeat(MAX_REGION_BYTES));
        worst["bucket"] = json!("b".repeat(MAX_BUCKET_BYTES));
        worst["prefix"] = json!(" ".repeat(MAX_PREFIX_BYTES));
        worst["credentials"]["slot"] = json!(vec!["s".repeat(32); 4].join("."));
        worst["credentials"]["project"] = json!("p".repeat(MAX_PROJECT_BYTES));
        let longest = backend_from_json(worst).unwrap();
        let text = backend_descriptor(&longest);
        assert!(text.is_ascii());
        assert!(text.len() <= MAX_DESCRIPTOR_BYTES, "{}", text.len());
        let backup = BackupSettings {
            min_free_bytes: u64::MAX,
            ..BackupSettings::default()
        };
        assert!(backup_descriptor(&backup).len() <= MAX_DESCRIPTOR_BYTES);
        // A proposal one byte past each bound is refused.
        for (field, bad) in [
            ("region", json!("r".repeat(MAX_REGION_BYTES + 1))),
            ("bucket", json!("b".repeat(MAX_BUCKET_BYTES + 1))),
            ("prefix", json!(" ".repeat(MAX_PREFIX_BYTES + 1))),
            (
                "endpoint",
                json!(format!(
                    "https://{}.example.com",
                    vec!["a".repeat(63); 4].join(".")
                )),
            ),
        ] {
            let mut value = s3()["backend"].clone();
            value[field] = bad;
            assert!(backend_from_json(value).is_err(), "{field}");
        }
        let mut value = s3()["backend"].clone();
        value["credentials"]["project"] = json!("p".repeat(MAX_PROJECT_BYTES + 1));
        assert!(backend_from_json(value).is_err());
    }

    /// Saved settings are not held to the proposal bounds: an installation
    /// whose prefix was valid before still loads, and a change away from it
    /// is approved against its digest form, which fits the act.
    #[test]
    fn an_existing_long_prefix_still_loads_and_its_change_is_approvable() {
        let mut long = s3();
        long["backend"]["prefix"] = json!("%".repeat(1500));
        assert!(parse(long.clone()).is_ok(), "boot grammar is unchanged");
        assert!(backend_from_json(long["backend"].clone()).is_err());
        let current = saved(Some(long));
        let edit = backend_edit(&current, &StorageBackendSettings::Local);
        assert!(edit.raises);
        assert!(edit.from.starts_with("digest sha256="), "{}", edit.from);
        assert!(edit.from.len() <= MAX_DESCRIPTOR_BYTES);
        assert_eq!(edit.to, "local");
    }

    /// `to` names what comes into force, so it is never a digest, even when
    /// the other half a save brings into force is an over-long saved backend.
    #[test]
    fn the_proposed_side_is_always_verbatim() {
        let mut long = s3();
        long["backend"]["prefix"] = json!("%".repeat(1500));
        long["backup"] = json!({"retention": {"minimum": 1}});
        let current = saved(Some(long.clone()));
        assert!(current.settings.is_err());
        let edit = backup_edit(&current, &BackupSettings::default());
        assert!(!edit.to.starts_with("digest "), "{}", edit.to);
        let backend =
            backend_descriptor(&parse(json!({"backend": long["backend"]})).unwrap().backend);
        assert!(edit.to.ends_with(&format!("; backend {backend}")));
        assert!(edit.to.len() > MAX_DESCRIPTOR_BYTES);
        let edit = backend_edit(&saved(Some(s3())), &StorageBackendSettings::Local);
        assert!(!edit.to.starts_with("digest "));
    }

    /// Two unreadable files are two states: each is named by its digest, and
    /// a write expecting one refuses the other.
    #[test]
    fn unreadable_states_are_told_apart() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path();
        let path = crate::settings::get_settings_path(dir);
        std::fs::write(&path, "storage: {backend: {kind: unknown}}\n").unwrap();
        let first = load_saved_storage(dir);
        std::fs::write(&path, "storage: {backend: {kind: other}}\n").unwrap();
        let second = load_saved_storage(dir);
        assert!(first.settings.is_err() && second.settings.is_err());
        let local = StorageBackendSettings::Local;
        assert_ne!(
            backend_edit(&first, &local).from,
            backend_edit(&second, &local).from
        );
        let before = std::fs::read(&path).unwrap();
        assert_eq!(
            update_storage_settings(dir, &first, StorageSection::Backend(local.clone()))
                .unwrap_err(),
            STORAGE_CHANGED
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);
        update_storage_settings(dir, &second, StorageSection::Backend(local)).unwrap();
        assert!(load_storage_settings(dir).is_ok());
    }

    /// A one-section save from an unreadable file names what comes into force
    /// with it: the other half when the result parses, otherwise that the file
    /// stays unreadable.
    #[test]
    fn a_save_from_an_unreadable_file_names_the_other_half_it_brings_into_force() {
        let mut broken_backup = s3();
        broken_backup["backup"] = json!({"retention": {"minimum": 1}});
        let current = saved(Some(broken_backup));
        assert!(current.settings.is_err());
        let edit = backup_edit(&current, &BackupSettings::default());
        assert!(edit.raises);
        let backend = backend_descriptor(&parse(s3()).unwrap().backend);
        assert_eq!(
            edit.to,
            format!(
                "{}; backend {backend}",
                backup_descriptor(&BackupSettings::default())
            )
        );

        let current = saved(Some(json!({"backend": {"kind": "unknown"}, "backup": {}})));
        let edit = backup_edit(&current, &BackupSettings::default());
        assert!(edit.to.ends_with("; storage unreadable"), "{}", edit.to);

        let current = saved(Some(json!({"backend": {"kind": "unknown"}})));
        let edit = backend_edit(&current, &StorageBackendSettings::Local);
        assert_eq!(
            edit.to,
            format!(
                "local; backup {}",
                backup_descriptor(&BackupSettings::default())
            )
        );
    }

    #[test]
    fn compare_and_set_writes_one_section_and_refuses_a_changed_file() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path();
        let path = crate::settings::get_settings_path(dir);
        std::fs::write(
            &path,
            "foreign: keep\nstorage:\n  backend: {kind: local}\n  backup: {minFreeBytes: 20GiB}\n",
        )
        .unwrap();
        let current = load_saved_storage(dir);
        let backend = parse(s3()).unwrap().backend;
        update_storage_settings(dir, &current, StorageSection::Backend(backend.clone())).unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(
            text.contains("20GiB"),
            "the other half keeps its text: {text}"
        );
        assert!(text.contains("foreign: keep"));
        let saved = load_storage_settings(dir).unwrap();
        assert_eq!(saved.backend, backend);
        assert_eq!(saved.backup().min_free_bytes, 20 << 30);

        // The file moved on since `current` was read.
        let before = std::fs::read(&path).unwrap();
        assert_eq!(
            update_storage_settings(
                dir,
                &current,
                StorageSection::Backup(BackupSettings::default())
            )
            .unwrap_err(),
            STORAGE_CHANGED
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);

        // Invalid input leaves the file byte-identical and is never echoed.
        let mut invalid = backend.clone();
        if let StorageBackendSettings::S3 { credentials, .. } = &mut invalid {
            credentials.slot = "DO_NOT_ECHO".into();
        }
        let error = update_storage_settings(
            dir,
            &load_saved_storage(dir),
            StorageSection::Backend(invalid),
        )
        .unwrap_err();
        assert!(!error.contains("DO_NOT_ECHO"));
        assert_eq!(std::fs::read(&path).unwrap(), before);

        // A backup save with no storage key writes the effective local backend.
        std::fs::write(&path, "foreign: keep\n").unwrap();
        let off = BackupSettings {
            enabled: false,
            ..BackupSettings::default()
        };
        update_storage_settings(dir, &load_saved_storage(dir), StorageSection::Backup(off))
            .unwrap();
        let saved = load_storage_settings(dir).unwrap();
        assert_eq!(saved.backend, StorageBackendSettings::Local);
        assert!(!saved.backup().enabled);

        // The unreadable other half is kept as written.
        std::fs::write(
            &path,
            "storage:\n  backend: {kind: unknown, DO_NOT_ECHO: 1}\n  backup: {enabled: true}\n",
        )
        .unwrap();
        let unreadable = load_saved_storage(dir);
        assert!(unreadable.settings.is_err());
        let off = BackupSettings {
            enabled: false,
            ..BackupSettings::default()
        };
        update_storage_settings(dir, &unreadable, StorageSection::Backup(off)).unwrap();
        assert!(std::fs::read_to_string(&path)
            .unwrap()
            .contains("DO_NOT_ECHO"));
        update_storage_settings(
            dir,
            &load_saved_storage(dir),
            StorageSection::Backend(StorageBackendSettings::Local),
        )
        .unwrap();
        let fixed = load_storage_settings(dir).unwrap();
        assert!(!fixed.backup().enabled);
    }

    #[test]
    fn backup_settings_deserialize_without_echo() {
        let parsed = backup(json!({"db": {"interval": "12h"}, "minFreeBytes": "1GiB"}));
        assert_eq!(parsed.db.interval.as_secs(), 12 * 3600);
        assert_eq!(parsed.min_free_bytes, 1 << 30);
        let written = serde_json::to_value(&parsed).unwrap();
        assert_eq!(backup(written), parsed);
        for bad in [
            json!({"DO_NOT_ECHO": 1}),
            json!({"db": {"interval": "DO_NOT_ECHO"}}),
            json!({"minFreeBytes": "DO_NOT_ECHO"}),
            json!("DO_NOT_ECHO"),
        ] {
            let error = serde_json::from_value::<BackupSettings>(bad)
                .unwrap_err()
                .to_string();
            assert!(!error.contains("DO_NOT_ECHO"), "{error}");
        }
    }

    #[test]
    fn storage_virtual_host_and_cache_bounds() {
        for (endpoint, bucket, valid) in [
            ("https://s3.example.com", "cairn", true),
            ("http://127.0.0.1:9000", "cairn", false),
            ("http://[::1]:9000", "cairn", false),
            ("https://s3.example.com", "bucket.with.dots", false),
            ("https://s3.example.com", "UPPER", false),
            ("https://s3.example.com", "-bucket", false),
        ] {
            let mut value = s3();
            value["backend"]["pathStyle"] = json!(false);
            value["backend"]["endpoint"] = json!(endpoint);
            value["backend"]["bucket"] = json!(bucket);
            value["backend"]["localCacheMaxBytes"] = json!(0);
            assert_eq!(parse(value).is_ok(), valid);
        }
    }
    #[test]
    fn storage_surgical_and_general_saves_preserve_semantic_yaml() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path();
        assert_eq!(
            load_storage_settings(dir).unwrap(),
            StorageSettings::default()
        );
        let path = crate::settings::get_settings_path(dir);
        std::fs::write(
            &path,
            "foreign:\n  nested: [one, two]\narchive:\n  path: /cold\n",
        )
        .unwrap();
        let before: serde_yaml::Value =
            serde_yaml::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        let settings = parse(s3()).unwrap();
        set_storage_settings(dir, Some(&settings)).unwrap();
        assert_eq!(load_storage_settings(dir).unwrap(), settings);
        crate::settings::save_settings(dir, &crate::settings::load_settings(dir)).unwrap();
        assert_eq!(load_storage_settings(dir).unwrap(), settings);
        let after: serde_yaml::Value =
            serde_yaml::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(before["foreign"], after["foreign"]);
        assert_eq!(before["archive"], after["archive"]);
        let mut invalid = settings.clone();
        if let StorageBackendSettings::S3 { credentials, .. } = &mut invalid.backend {
            credentials.slot = "DO_NOT_ECHO".into();
        }
        let contents = std::fs::read(&path).unwrap();
        assert!(set_storage_settings(dir, Some(&invalid)).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), contents);
        set_storage_settings(dir, Some(&StorageSettings::default())).unwrap();
        assert!(std::fs::read_to_string(&path)
            .unwrap()
            .contains("kind: local"));
        set_storage_settings(dir, None).unwrap();
        assert!(!std::fs::read_to_string(&path).unwrap().contains("storage:"));
        std::fs::write(&path, "storage: {backend: {kind: unknown}}\nforeign: keep\nlogRetentionDays: 41\nsandboxDenyRead: [custom-sensitive]\nbrowserNetworkSensitiveNames: [custom-token]\n").unwrap();
        assert_eq!(crate::settings::load_settings(dir).log_retention_days, 41);
        assert!(crate::settings::load_sandbox_deny_read(dir)
            .contains(&std::path::PathBuf::from("custom-sensitive")));
        assert!(crate::settings::load_browser_network_sensitive_names(dir)
            .contains(&"custom-token".to_string()));
        crate::settings::save_settings(dir, &crate::settings::load_settings(dir)).unwrap();
        assert!(load_storage_settings(dir).is_err());
        let preserved: serde_yaml::Value =
            serde_yaml::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(
            preserved["storage"]["backend"]["kind"].as_str(),
            Some("unknown")
        );
        assert_eq!(preserved["foreign"].as_str(), Some("keep"));
        for malformed in [
            "storage: null",
            "storage: {backend: {kind: unknown}}",
            "storage: [DO_NOT_ECHO]",
            "storage: {",
        ] {
            std::fs::write(&path, malformed).unwrap();
            assert!(load_storage_settings(dir).is_err());
        }
        assert!(serde_yaml::from_str::<crate::settings::SettingsFile>(
            "storage: {backend: {kind: unknown}}"
        )
        .is_ok());
    }
}
