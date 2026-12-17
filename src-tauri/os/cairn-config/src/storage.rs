//! Non-secret storage intent; no backend activation or credential resolution.
use serde::{Deserialize, Deserializer, Serialize};
use std::path::Path;
use url::{Host, Url};
pub const DEFAULT_LOCAL_CACHE_MAX_BYTES: u64 = 1 << 30;
pub const MAX_LOCAL_CACHE_BYTES: u64 = 1 << 40;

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
    let content = match std::fs::read_to_string(crate::settings::get_settings_path(config_dir)) {
        Ok(content) => content,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(StorageSettings::default()),
        Err(_) => return Err("failed to read storage settings".into()),
    };
    let root: serde_yaml::Value =
        serde_yaml::from_str(&content).map_err(|_| "invalid settings YAML")?;
    if root.is_null() {
        return Ok(StorageSettings::default());
    }
    let root = root.as_mapping().ok_or("invalid settings root")?;
    match root.get("storage") {
        None => Ok(StorageSettings::default()),
        Some(value) => serde_yaml::from_value(value.clone()).map_err(|error| {
            safe_error_field(&error.to_string(), "invalid storage.backend schema").into()
        }),
    }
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
