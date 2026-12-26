use serde::{Deserialize, Deserializer, Serialize};
use std::path::Path;
use url::{Host, Url};
pub const DEFAULT_LOCAL_CACHE_MAX_BYTES: u64 = 1 << 30;
pub const MAX_LOCAL_CACHE_BYTES: u64 = 1 << 40;

const MAX_ENDPOINT_BYTES: usize = 255;
const MAX_REGION_BYTES: usize = 64;
const MAX_BUCKET_BYTES: usize = 255;
const MAX_PREFIX_BYTES: usize = 256;
const MAX_PROJECT_BYTES: usize = 64;

const MAX_LABEL_BYTES: usize = 64;
const MAX_PATH_BYTES: usize = 512;

pub const MAX_DESCRIPTOR_BYTES: usize = 1800;
const _: () = assert!(2 * MAX_DESCRIPTOR_BYTES + 200 < 4096);
pub const MAX_DESTINATION_DESCRIPTOR_BYTES: usize = 2 * MAX_DESCRIPTOR_BYTES;
const _: () = assert!(MAX_DESTINATION_DESCRIPTOR_BYTES < 4096);

pub const DEFAULT_DESTINATION_ID: &str = "default";
pub const DEFAULT_DESTINATION_LABEL: &str = "Storage bucket";
pub const MOVE_PENDING: &str =
    "Restart Cairn to finish the storage move before changing backup destinations";
pub const NO_DEFAULT_DESTINATION: &str =
    "There is no default backup destination; change its schedule as a destination";

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StorageSettings {
    pub backend: StorageBackendSettings,
    pub backups: BackupDestinations,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BackupDestinations {
    Legacy(Option<BackupSettings>),
    Listed(Vec<BackupDestination>),
}

impl Default for BackupDestinations {
    fn default() -> Self {
        Self::Legacy(None)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BackupDestination {
    pub id: String,
    pub label: String,
    pub target: DestinationTarget,
    #[serde(flatten)]
    pub schedule: BackupSettings,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum DestinationTarget {
    S3(S3Location),
    Directory { path: String },
}

impl DestinationTarget {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::S3(_) => "s3",
            Self::Directory { .. } => "directory",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct S3Location {
    pub endpoint: String,
    pub region: String,
    pub bucket: String,
    pub path_style: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    pub credentials: CredentialSlotRef,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocationField {
    Backend,
    Destination,
}

impl LocationField {
    fn base(self) -> &'static str {
        match self {
            Self::Backend => "storage.backend",
            Self::Destination => "storage.backups[]",
        }
    }

    fn invalid(self, field: &str) -> String {
        format!("invalid {}.{field}", self.base())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BackupSettings {
    pub enabled: bool,
    pub db: DbBackupSettings,
    pub jj: JjBackupSettings,
    pub secrets: SecretsBackupSettings,
    pub retention: BackupRetention,
    pub min_free_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DbBackupSettings {
    pub interval: BackupInterval,
    pub compact: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct JjBackupSettings {
    pub interval: BackupInterval,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SecretsBackupSettings {
    pub interval: BackupInterval,
    pub keep: u32,
}

impl Default for SecretsBackupSettings {
    fn default() -> Self {
        Self {
            interval: BackupInterval(24 * 60 * 60),
            keep: 30,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct BackupRetention {
    pub hourly: u32,
    pub daily: u32,
    pub weekly: u32,
    pub minimum: u32,
}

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
            secrets: SecretsBackupSettings::default(),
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
        for interval in [self.db.interval, self.jj.interval, self.secrets.interval] {
            if interval.as_secs() < MIN_BACKUP_INTERVAL_SECS {
                return Err("invalid storage.backup interval (minimum 1h)".into());
            }
        }
        if !(1..=365).contains(&self.secrets.keep) {
            return Err("invalid storage.backup.secrets.keep (between 1 and 365)".into());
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
        #[serde(flatten)]
        location: S3Location,
        local_cache_max_bytes: u64,
    },
}

impl StorageBackendSettings {
    pub fn location(&self) -> Option<&S3Location> {
        match self {
            Self::S3 { location, .. } => Some(location),
            Self::Local => None,
        }
    }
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
    #[serde(default)]
    backups: Option<serde_yaml::Value>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct RawDestination {
    id: String,
    label: String,
    target: RawTarget,
    enabled: Option<bool>,
    db: Option<RawDbBackup>,
    jj: Option<RawJjBackup>,
    secrets: Option<RawSecretsBackup>,
    retention: Option<RawRetention>,
    min_free_bytes: Option<serde_yaml::Value>,
}
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
enum RawTarget {
    #[serde(rename_all = "camelCase")]
    S3 {
        endpoint: String,
        region: String,
        bucket: String,
        #[serde(default = "path_style_default")]
        path_style: bool,
        #[serde(default)]
        prefix: Option<String>,
        credentials: RawCredentials,
    },
    Directory {
        path: String,
    },
}
impl RawDestination {
    fn resolve(self) -> Result<BackupDestination, String> {
        let schedule = RawBackup {
            enabled: self.enabled,
            db: self.db,
            jj: self.jj,
            secrets: self.secrets,
            retention: self.retention,
            min_free_bytes: self.min_free_bytes,
        }
        .resolve()?;
        let target = match self.target {
            RawTarget::S3 {
                endpoint,
                region,
                bucket,
                path_style,
                prefix,
                credentials,
            } => DestinationTarget::S3(S3Location {
                endpoint,
                region,
                bucket,
                path_style,
                prefix,
                credentials: CredentialSlotRef {
                    slot: credentials.slot,
                    project: credentials.project,
                },
            }),
            RawTarget::Directory { path } => DestinationTarget::Directory { path },
        };
        let mut destination = BackupDestination {
            id: self.id,
            label: self.label,
            target,
            schedule,
        };
        destination.normalize()?;
        Ok(destination)
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct RawBackup {
    enabled: Option<bool>,
    db: Option<RawDbBackup>,
    jj: Option<RawJjBackup>,
    secrets: Option<RawSecretsBackup>,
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
struct RawSecretsBackup {
    interval: Option<String>,
    keep: Option<u32>,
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
        if let Some(secrets) = self.secrets {
            if let Some(interval) = secrets.interval {
                settings.secrets.interval = BackupInterval::parse(&interval)?;
            }
            if let Some(keep) = secrets.keep {
                settings.secrets.keep = keep;
            }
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

// WHY: serde's diagnostics can echo mistakenly pasted secrets, even in mapping
// keys, so errors name fixed fields only.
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
        "invalid storage.backups (remove storage.backup)",
        "invalid storage.backups[].id (duplicate)",
        "invalid storage.backups[] target (duplicate)",
        "invalid storage.backups[].credentials.slot (one slot, two origins)",
        "invalid storage.backups[].credentials.slot",
        "invalid storage.backups[].credentials.project",
        "invalid storage.backups[].endpoint",
        "invalid storage.backups[].region",
        "invalid storage.backups[].bucket",
        "invalid storage.backups[].prefix",
        "invalid storage.backups[].id",
        "invalid storage.backups[].label",
        "invalid storage.backups[].path",
        "invalid storage.backups schema",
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
        let backups = match (raw.backup, raw.backups) {
            (Some(_), Some(_)) => {
                return Err(serde::de::Error::custom(
                    "invalid storage.backups (remove storage.backup)",
                ))
            }
            (None, Some(list)) => BackupDestinations::Listed(
                destinations_from_value(list).map_err(serde::de::Error::custom)?,
            ),
            (backup, None) => BackupDestinations::Legacy(
                backup
                    .map(RawBackup::resolve)
                    .transpose()
                    .map_err(serde::de::Error::custom)?,
            ),
        };
        Ok(Self {
            backend: raw.backend,
            backups,
        })
    }
}
impl Serialize for StorageSettings {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = s.serialize_map(None)?;
        map.serialize_entry("backend", &self.backend)?;
        match &self.backups {
            BackupDestinations::Legacy(None) => {}
            BackupDestinations::Legacy(Some(backup)) => map.serialize_entry("backup", backup)?,
            BackupDestinations::Listed(list) => map.serialize_entry("backups", list)?,
        }
        map.end()
    }
}
impl<'de> Deserialize<'de> for BackupDestination {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let raw: RawDestination = safe_raw(d, "invalid storage.backups schema")?;
        raw.resolve().map_err(serde::de::Error::custom)
    }
}
fn destinations_from_value(value: serde_yaml::Value) -> Result<Vec<BackupDestination>, String> {
    let list: Vec<BackupDestination> = serde_yaml::from_value(value).map_err(|error| {
        safe_error_field(&error.to_string(), "invalid storage.backups schema").to_string()
    })?;
    validate_destinations(&list)?;
    Ok(list)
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
                location: S3Location {
                    endpoint,
                    region,
                    bucket,
                    path_style,
                    prefix,
                    credentials,
                },
                local_cache_max_bytes,
            },
        };
        result.normalize().map_err(serde::de::Error::custom)?;
        Ok(result)
    }
}
impl CredentialSlotRef {
    pub fn validate(&self) -> Result<(), String> {
        self.validate_at(LocationField::Backend)
    }

    fn validate_at(&self, field: LocationField) -> Result<(), String> {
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
            return Err(field.invalid("credentials.slot"));
        }
        if let Some(project) = &self.project {
            if project.is_empty()
                || cairn_uri::canonical_project(project) != *project
                || !project
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
                || !project.as_bytes()[0].is_ascii_alphanumeric()
            {
                return Err(field.invalid("credentials.project"));
            }
        }
        Ok(())
    }
}
impl StorageSettings {
    pub fn validate(&self) -> Result<(), String> {
        self.backups.validate()?;
        self.backend.clone().normalize()
    }

    pub fn backup(&self) -> BackupSettings {
        match &self.backups {
            BackupDestinations::Legacy(backup) => backup.clone().unwrap_or_default(),
            BackupDestinations::Listed(list) => list
                .iter()
                .find(|destination| destination.id == DEFAULT_DESTINATION_ID)
                .map(|destination| destination.schedule.clone())
                .unwrap_or_default(),
        }
    }

    pub fn is_listed(&self) -> bool {
        matches!(self.backups, BackupDestinations::Listed(_))
    }

    pub fn destinations(&self, booted: &StorageBackendSettings) -> Vec<BackupDestination> {
        match &self.backups {
            BackupDestinations::Listed(list) => list.clone(),
            BackupDestinations::Legacy(backup) => booted
                .location()
                .map(|location| {
                    legacy_destination(location.clone(), backup.clone().unwrap_or_default())
                })
                .into_iter()
                .collect(),
        }
    }

    pub fn any_destination_enabled(&self, booted: &StorageBackendSettings) -> bool {
        self.destinations(booted)
            .iter()
            .any(|destination| destination.schedule.enabled)
    }

    pub fn normalized(&self) -> Result<Self, String> {
        let mut result = self.clone();
        result.backend.normalize()?;
        result.backups.validate()?;
        Ok(result)
    }
}

fn legacy_destination(location: S3Location, schedule: BackupSettings) -> BackupDestination {
    BackupDestination {
        id: DEFAULT_DESTINATION_ID.into(),
        label: DEFAULT_DESTINATION_LABEL.into(),
        target: DestinationTarget::S3(location),
        schedule,
    }
}

impl BackupDestinations {
    fn validate(&self) -> Result<(), String> {
        match self {
            Self::Legacy(None) => Ok(()),
            Self::Legacy(Some(backup)) => backup.validate(),
            Self::Listed(list) => {
                for destination in list {
                    destination.clone().normalize()?;
                }
                validate_destinations(list)
            }
        }
    }
}

pub fn valid_destination_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    (1..=32).contains(&bytes.len())
        && bytes[0].is_ascii_lowercase()
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

impl BackupDestination {
    pub fn normalize(&mut self) -> Result<(), String> {
        if !valid_destination_id(&self.id) {
            return Err("invalid storage.backups[].id".into());
        }
        if self.label.is_empty()
            || self.label.len() > MAX_LABEL_BYTES
            || self.label.chars().any(char::is_control)
        {
            return Err("invalid storage.backups[].label".into());
        }
        match &mut self.target {
            DestinationTarget::S3(location) => location.normalize(LocationField::Destination)?,
            DestinationTarget::Directory { path } => {
                let lexical = Path::new(path.as_str());
                if !lexical.is_absolute()
                    || path.len() > MAX_PATH_BYTES
                    || path.chars().any(char::is_control)
                    || lexical.components().any(|component| {
                        matches!(
                            component,
                            std::path::Component::CurDir | std::path::Component::ParentDir
                        )
                    })
                {
                    return Err("invalid storage.backups[].path".into());
                }
            }
        }
        self.schedule.validate()
    }
}

fn validate_destinations(list: &[BackupDestination]) -> Result<(), String> {
    let mut ids = std::collections::BTreeSet::new();
    let mut targets = std::collections::BTreeSet::new();
    let mut slots: std::collections::BTreeMap<(String, Option<String>), String> =
        Default::default();
    for destination in list {
        if !ids.insert(destination.id.as_str()) {
            return Err("invalid storage.backups[].id (duplicate)".into());
        }
        let target = match &destination.target {
            DestinationTarget::S3(location) => {
                let origin = location.request_origin()?;
                let slot = (
                    location.credentials.slot.clone(),
                    location.credentials.project.clone(),
                );
                if slots.entry(slot).or_insert_with(|| origin.clone()) != &origin {
                    return Err(
                        "invalid storage.backups[].credentials.slot (one slot, two origins)".into(),
                    );
                }
                format!(
                    "s3 {} {} {}",
                    location.endpoint,
                    location.bucket,
                    location.prefix.as_deref().unwrap_or("")
                )
            }
            DestinationTarget::Directory { path } => format!("directory {path}"),
        };
        if !targets.insert(target) {
            return Err("invalid storage.backups[] target (duplicate)".into());
        }
    }
    Ok(())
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
            location,
            local_cache_max_bytes,
        } = self
        else {
            return Ok(());
        };
        location.normalize(LocationField::Backend)?;
        if *local_cache_max_bytes > MAX_LOCAL_CACHE_BYTES {
            return Err("invalid storage.backend.localCacheMaxBytes (maximum 1 TiB)".into());
        }
        Ok(())
    }
}
impl S3Location {
    pub fn request_origin(&self) -> Result<String, String> {
        let mut url =
            Url::parse(&self.endpoint).map_err(|_| "invalid storage endpoint".to_string())?;
        if !self.path_style {
            let host = url
                .host_str()
                .ok_or("invalid storage endpoint")?
                .to_string();
            url.set_host(Some(&format!("{}.{host}", self.bucket)))
                .map_err(|_| "invalid storage bucket host".to_string())?;
        }
        Ok(url.origin().ascii_serialization())
    }

    pub fn normalize(&mut self, field: LocationField) -> Result<(), String> {
        let Self {
            endpoint,
            region,
            bucket,
            path_style,
            prefix,
            credentials,
        } = self;
        let url = Url::parse(endpoint).map_err(|_| field.invalid("endpoint"))?;
        // WHY: Url::parse resolves dot-segments, so the authored path is checked
        // in the raw text.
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
            return Err(field.invalid("endpoint"));
        }
        // WHY: these grammars match what the SigV4 signer and S3Backend accept.
        if region.is_empty()
            || !region
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        {
            return Err(field.invalid("region"));
        }
        if bucket.is_empty()
            || matches!(bucket.as_str(), "." | "..")
            || !bucket
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-'))
        {
            return Err(field.invalid("bucket"));
        }
        if !*path_style
            && (!dns_label(bucket)
                || !matches!(url.host(), Some(Host::Domain(host)) if host.split('.').all(dns_label)))
        {
            return Err(format!(
                "{} or endpoint for virtual hosting",
                field.invalid("bucket")
            ));
        }
        if let Some(value) = prefix {
            let normalized = value.strip_suffix('/').unwrap_or(value);
            if normalized.is_empty()
                || normalized
                    .split('/')
                    .any(|s| s.is_empty() || s == "." || s == "..")
                || normalized.chars().any(|c| c.is_control() || c == '\\')
            {
                return Err(field.invalid("prefix"));
            }
            *value = normalized.to_string();
        }
        credentials.validate_at(field)?;
        *endpoint = url.origin().ascii_serialization();
        Ok(())
    }
}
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

#[derive(Debug, Clone, PartialEq)]
pub struct SavedStorage {
    pub settings: Result<StorageSettings, String>,
    digest: String,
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

    pub fn digest(&self) -> &str {
        &self.digest
    }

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

fn location_bounds(location: &S3Location, field: LocationField) -> Result<(), String> {
    for (name, value, bound) in [
        ("endpoint", Some(&location.endpoint), MAX_ENDPOINT_BYTES),
        ("region", Some(&location.region), MAX_REGION_BYTES),
        ("bucket", Some(&location.bucket), MAX_BUCKET_BYTES),
        ("prefix", location.prefix.as_ref(), MAX_PREFIX_BYTES),
        (
            "credentials.project",
            location.credentials.project.as_ref(),
            MAX_PROJECT_BYTES,
        ),
    ] {
        if value.is_some_and(|value| value.len() > bound) {
            return Err(format!("{} (at most {bound} bytes)", field.invalid(name)));
        }
    }
    Ok(())
}

pub fn backend_from_json(value: serde_json::Value) -> Result<StorageBackendSettings, String> {
    let backend: StorageBackendSettings = serde_json::from_value(value).map_err(|error| {
        safe_error_field(&error.to_string(), "invalid storage.backend schema").to_string()
    })?;
    if let Some(location) = backend.location() {
        location_bounds(location, LocationField::Backend)?;
    }
    Ok(backend)
}

pub fn destination_from_json(value: serde_json::Value) -> Result<BackupDestination, String> {
    let destination: BackupDestination = serde_json::from_value(value).map_err(|error| {
        safe_error_field(&error.to_string(), "invalid storage.backups schema").to_string()
    })?;
    match &destination.target {
        DestinationTarget::S3(location) => location_bounds(location, LocationField::Destination)?,
        DestinationTarget::Directory { path }
            if !Path::new(path).is_absolute()
                || path.len() > MAX_PATH_BYTES
                || path.chars().any(char::is_control) =>
        {
            return Err("invalid storage.backups[].path".into());
        }
        DestinationTarget::Directory { .. } => {}
    }
    Ok(destination)
}

pub fn backup_wire_value(backup: &BackupSettings) -> serde_json::Value {
    serde_json::json!({
        "enabled": backup.enabled,
        "db": backup.db,
        "jj": backup.jj,
        "secrets": backup.secrets,
        "retention": backup.retention,
        "minFreeBytes": backup.min_free_bytes.to_string(),
    })
}

pub fn backup_from_json(value: serde_json::Value) -> Result<BackupSettings, String> {
    serde_json::from_value(value).map_err(|error| {
        safe_error_field(&error.to_string(), "invalid storage.backup schema").to_string()
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageEdit {
    pub raises: bool,
    pub from: String,
    pub to: String,
}

pub fn descriptor_value(value: &str) -> String {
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

const ABSENT_DESCRIPTOR_VALUE: &str = "%00";

fn descriptor_optional(value: Option<&str>) -> String {
    value.map_or_else(|| ABSENT_DESCRIPTOR_VALUE.to_string(), descriptor_value)
}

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

fn location_descriptor(location: &S3Location) -> String {
    format!(
        "s3 endpoint={} region={} bucket={} prefix={} pathStyle={} slot={} project={}",
        descriptor_value(&location.endpoint),
        descriptor_value(&location.region),
        descriptor_value(&location.bucket),
        descriptor_optional(location.prefix.as_deref()),
        location.path_style,
        descriptor_value(&location.credentials.slot),
        descriptor_optional(location.credentials.project.as_deref()),
    )
}

pub fn backend_descriptor(backend: &StorageBackendSettings) -> String {
    match backend.location() {
        None => "local".into(),
        Some(location) => location_descriptor(location),
    }
}

pub fn target_descriptor(target: &DestinationTarget) -> String {
    match target {
        DestinationTarget::S3(location) => location_descriptor(location),
        DestinationTarget::Directory { path } => {
            format!("directory path={}", descriptor_value(path))
        }
    }
}

pub fn destination_descriptor(destination: &BackupDestination) -> String {
    format!(
        "id={} label={} target=({}) {}",
        descriptor_value(&destination.id),
        descriptor_value(&destination.label),
        target_descriptor(&destination.target),
        backup_descriptor(&destination.schedule),
    )
}

pub fn backup_descriptor(backup: &BackupSettings) -> String {
    let BackupRetention {
        hourly,
        daily,
        weekly,
        minimum,
    } = backup.retention;
    format!(
        "enabled={} interval=db:{}/jj:{}/secrets:{} retention={hourly}/{daily}/{weekly}/{minimum} secretsKeep={} minFree={}",
        backup.enabled,
        backup.db.interval.as_secs(),
        backup.jj.interval.as_secs(),
        backup.secrets.interval.as_secs(),
        backup.secrets.keep,
        backup.min_free_bytes,
    )
}

fn preview_storage_section(
    saved: &SavedStorage,
    section: &StorageSection,
) -> Result<serde_yaml::Mapping, String> {
    let raw = saved
        .raw
        .as_ref()
        .ok_or("the settings file could not be read or written")?;
    let mut root = serde_yaml::Mapping::new();
    if let Some(raw) = raw {
        root.insert("storage".into(), raw.clone());
    }
    apply_section(&mut root, section)?;
    Ok(root)
}

fn from_unreadable(current: &SavedStorage, section: &StorageSection, to: String) -> String {
    let result =
        preview_storage_section(current, section).and_then(|root| storage_from_root(&root));
    match (result.ok(), section) {
        (Some(result), StorageSection::Backend(_)) => {
            format!("{to}; backup {}", backup_descriptor(&result.backup()))
        }
        (Some(result), _) => {
            format!("{to}; backend {}", backend_descriptor(&result.backend))
        }
        (None, _) => format!("{to}; storage unreadable"),
    }
}

fn readable_bytes(bytes: u64) -> String {
    for (unit, shift) in [("TiB", 40), ("GiB", 30), ("MiB", 20), ("KiB", 10)] {
        if bytes >= 1 << shift && bytes.is_multiple_of(1 << shift) {
            return format!("{} {unit}", bytes >> shift);
        }
    }
    format!("{bytes} B")
}

// WHY: one rule decides whether a schedule edit raises its floor and what the
// reduce act's summary says; an edit raises exactly when this is non-empty.
pub fn schedule_reductions(was: &BackupSettings, next: &BackupSettings) -> Vec<String> {
    let mut out = Vec::new();
    if was.enabled && !next.enabled {
        out.push("disable backups".to_string());
    }
    let (old, new) = (was.retention, next.retention);
    for (name, old, new) in [
        ("hourly", old.hourly, new.hourly),
        ("daily", old.daily, new.daily),
        ("weekly", old.weekly, new.weekly),
    ] {
        if new < old {
            out.push(format!("keep {new} {name}, was {old}"));
        }
    }
    if new.minimum < old.minimum {
        out.push(format!(
            "keep at least {} snapshots, was {}",
            new.minimum, old.minimum
        ));
    }
    for (name, old, new) in [
        ("database", was.db.interval, next.db.interval),
        ("jj stores", was.jj.interval, next.jj.interval),
        (
            "sealed secret store",
            was.secrets.interval,
            next.secrets.interval,
        ),
    ] {
        if new > old {
            out.push(format!("{name} every {new}, was {old}"));
        }
    }
    if next.secrets.keep < was.secrets.keep {
        out.push(format!(
            "keep {} sealed secret store backups, was {}",
            next.secrets.keep, was.secrets.keep
        ));
    }
    if next.min_free_bytes > was.min_free_bytes {
        out.push(format!(
            "keep {} free, was {}",
            readable_bytes(next.min_free_bytes),
            readable_bytes(was.min_free_bytes)
        ));
    }
    out
}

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
    StorageEdit {
        raises: !schedule_reductions(&was, next).is_empty(),
        from: bounded(backup_descriptor(&was)),
        to,
    }
}

pub fn backup_save_refusal(current: &SavedStorage) -> Option<&'static str> {
    match &current.settings {
        Ok(StorageSettings {
            backups: BackupDestinations::Listed(list),
            ..
        }) if !list.iter().any(|d| d.id == DEFAULT_DESTINATION_ID) => Some(NO_DEFAULT_DESTINATION),
        _ => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum DestinationEditKind {
    Add,
    Retarget,
    Reduce,
    Plain,
    Remove,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DestinationEdit {
    pub kind: DestinationEditKind,
    pub id: String,
    pub label: String,
    pub from: String,
    pub to: String,
    pub from_target: Option<String>,
    pub to_target: Option<String>,
    pub from_schedule: Option<BackupSettings>,
    pub to_schedule: Option<BackupSettings>,
}

impl DestinationEdit {
    pub fn raises(&self) -> bool {
        self.kind != DestinationEditKind::Plain
    }

    pub fn storage_edit(&self) -> StorageEdit {
        StorageEdit {
            raises: self.raises(),
            from: self.from.clone(),
            to: self.to.clone(),
        }
    }
}

fn bounded_destination(descriptor: String) -> String {
    if descriptor.len() <= MAX_DESTINATION_DESCRIPTOR_BYTES {
        descriptor
    } else {
        bounded(descriptor)
    }
}

// WHY: a legacy file's `default` destination is the booted backend's bucket.
// Until a saved move is restarted into, the bucket a save would write as
// `default` is not the one in force, so the operator could sign for one and
// get the other.
fn move_pending(settings: &StorageSettings, booted: &StorageBackendSettings) -> Result<(), String> {
    if !settings.is_listed() && backend_descriptor(&settings.backend) != backend_descriptor(booted)
    {
        return Err(MOVE_PENDING.into());
    }
    Ok(())
}

pub fn destination_edit(
    current: &SavedStorage,
    booted: &StorageBackendSettings,
    next: &BackupDestination,
) -> Result<DestinationEdit, String> {
    let to = destination_descriptor(next);
    let to_target = Some(target_descriptor(&next.target));
    let Ok(settings) = &current.settings else {
        return Ok(DestinationEdit {
            kind: DestinationEditKind::Retarget,
            id: next.id.clone(),
            label: next.label.clone(),
            from: current.unreadable(),
            to: from_unreadable(current, &StorageSection::Destination(next.clone()), to),
            from_target: None,
            to_target,
            from_schedule: None,
            to_schedule: Some(next.schedule.clone()),
        });
    };
    move_pending(settings, booted)?;
    let previous = settings
        .destinations(booted)
        .into_iter()
        .find(|destination| destination.id == next.id);
    let Some(previous) = previous else {
        if next.id == DEFAULT_DESTINATION_ID {
            return Err("The id default names the storage bucket's own destination".into());
        }
        return Ok(DestinationEdit {
            kind: DestinationEditKind::Add,
            id: next.id.clone(),
            label: next.label.clone(),
            from: "absent".into(),
            to,
            from_target: None,
            to_target,
            from_schedule: None,
            to_schedule: Some(next.schedule.clone()),
        });
    };
    let from_target = target_descriptor(&previous.target);
    let kind = if Some(&from_target) != to_target.as_ref() {
        DestinationEditKind::Retarget
    } else if schedule_reductions(&previous.schedule, &next.schedule).is_empty() {
        DestinationEditKind::Plain
    } else {
        DestinationEditKind::Reduce
    };
    Ok(DestinationEdit {
        kind,
        id: next.id.clone(),
        label: next.label.clone(),
        from: bounded_destination(destination_descriptor(&previous)),
        to,
        from_target: Some(bounded(from_target)),
        to_target,
        from_schedule: Some(previous.schedule),
        to_schedule: Some(next.schedule.clone()),
    })
}

pub fn destination_remove_edit(
    current: &SavedStorage,
    booted: &StorageBackendSettings,
    id: &str,
) -> Result<DestinationEdit, String> {
    if !valid_destination_id(id) {
        return Err("invalid storage.backups[].id".into());
    }
    let Ok(settings) = &current.settings else {
        return Ok(DestinationEdit {
            kind: DestinationEditKind::Remove,
            id: id.to_string(),
            label: id.to_string(),
            from: current.unreadable(),
            to: "removed".into(),
            from_target: None,
            to_target: None,
            from_schedule: None,
            to_schedule: None,
        });
    };
    move_pending(settings, booted)?;
    let previous = settings
        .destinations(booted)
        .into_iter()
        .find(|destination| destination.id == id)
        .ok_or_else(|| format!("No backup destination has the id {id}"))?;
    Ok(DestinationEdit {
        kind: DestinationEditKind::Remove,
        id: previous.id.clone(),
        label: previous.label.clone(),
        from: bounded_destination(destination_descriptor(&previous)),
        to: "removed".into(),
        from_target: Some(bounded(target_descriptor(&previous.target))),
        to_target: None,
        from_schedule: Some(previous.schedule),
        to_schedule: None,
    })
}

#[derive(Debug, Clone)]
pub enum StorageSection {
    Backend(StorageBackendSettings),
    Backup(BackupSettings),
    Destination(BackupDestination),
    RemoveDestination(String),
}

impl StorageSection {
    pub fn from_json(key: &str, value: serde_json::Value) -> Result<Self, String> {
        match key {
            "backend" => backend_from_json(value).map(Self::Backend),
            "backup" => {
                let backup = backup_from_json(value)?;
                backup.validate()?;
                Ok(Self::Backup(backup))
            }
            _ => Err(format!("Unknown storage setting: {key}")),
        }
    }

    pub fn edit_against(&self, current: &SavedStorage) -> Result<StorageEdit, String> {
        match self {
            Self::Backend(next) => Ok(backend_edit(current, next)),
            Self::Backup(next) => {
                if let Some(refused) = backup_save_refusal(current) {
                    return Err(refused.into());
                }
                Ok(backup_edit(current, next))
            }
            _ => Err("Destination edits require destination classification".into()),
        }
    }
}

pub const STORAGE_CHANGED: &str = "Storage settings changed; review and save again";

const SERIALIZE_FAILED: &str = "failed to serialize storage settings";

fn validate_section(section: &StorageSection) -> Result<(), String> {
    match section.clone() {
        StorageSection::Backend(mut backend) => backend.normalize(),
        StorageSection::Backup(backup) => backup.validate(),
        StorageSection::Destination(mut destination) => destination.normalize(),
        StorageSection::RemoveDestination(id) => valid_destination_id(&id)
            .then_some(())
            .ok_or_else(|| "invalid storage.backups[].id".to_string()),
    }
}

fn to_yaml<T: Serialize>(value: &T) -> Result<serde_yaml::Value, String> {
    serde_yaml::to_value(value).map_err(|_| SERIALIZE_FAILED.to_string())
}

// WHY: the first destination save turns a legacy file into a list, so the
// `default` destination it held implicitly (the saved backend's bucket and
// the legacy schedule) is written out before anything else changes.
fn materialized(storage: &serde_yaml::Mapping) -> Result<Vec<BackupDestination>, String> {
    if let Some(list) = storage.get("backups") {
        return destinations_from_value(list.clone());
    }
    let backend: StorageBackendSettings = match storage.get("backend") {
        Some(value) => serde_yaml::from_value(value.clone()).map_err(|error| {
            safe_error_field(&error.to_string(), "invalid storage.backend schema").to_string()
        })?,
        None => StorageBackendSettings::Local,
    };
    let schedule: BackupSettings = match storage.get("backup") {
        Some(value) => serde_yaml::from_value(value.clone()).map_err(|error| {
            safe_error_field(&error.to_string(), "invalid storage.backup schema").to_string()
        })?,
        None => BackupSettings::default(),
    };
    Ok(backend
        .location()
        .map(|location| legacy_destination(location.clone(), schedule))
        .into_iter()
        .collect())
}

fn apply_section(root: &mut serde_yaml::Mapping, section: &StorageSection) -> Result<(), String> {
    validate_section(section)?;
    let storage = root
        .entry("storage".into())
        .or_insert_with(|| serde_yaml::Value::Mapping(Default::default()));
    if !storage.is_mapping() {
        *storage = serde_yaml::Value::Mapping(Default::default());
    }
    let storage = storage.as_mapping_mut().expect("storage is a mapping");
    if !matches!(section, StorageSection::Backend(_)) && !storage.contains_key("backend") {
        storage.insert("backend".into(), to_yaml(&StorageBackendSettings::Local)?);
    }
    match section {
        StorageSection::Backend(backend) => {
            let mut backend = backend.clone();
            backend.normalize()?;
            storage.insert("backend".into(), to_yaml(&backend)?);
            return Ok(());
        }
        StorageSection::Backup(backup) if !storage.contains_key("backups") => {
            storage.insert("backup".into(), to_yaml(backup)?);
            return Ok(());
        }
        _ => {}
    }
    let mut list = materialized(storage)?;
    match section {
        StorageSection::Backend(_) => unreachable!("a backend save returned above"),
        StorageSection::Backup(backup) => {
            let default = list
                .iter_mut()
                .find(|destination| destination.id == DEFAULT_DESTINATION_ID)
                .ok_or(NO_DEFAULT_DESTINATION)?;
            default.schedule = backup.clone();
        }
        StorageSection::Destination(destination) => {
            let mut destination = destination.clone();
            destination.normalize()?;
            match list.iter_mut().find(|known| known.id == destination.id) {
                Some(known) => *known = destination,
                None if destination.id == DEFAULT_DESTINATION_ID => {
                    return Err("The id default names the storage bucket's own destination".into())
                }
                None => list.push(destination),
            }
        }
        StorageSection::RemoveDestination(id) => {
            let before = list.len();
            list.retain(|destination| destination.id != *id);
            if list.len() == before {
                return Err(format!("No backup destination has the id {id}"));
            }
        }
    }
    validate_destinations(&list)?;
    storage.remove("backup");
    storage.insert("backups".into(), to_yaml(&list)?);
    Ok(())
}

pub fn check_storage_update(
    config_dir: &Path,
    expected: &SavedStorage,
    section: &StorageSection,
) -> Result<(), String> {
    let saved = load_saved_storage(config_dir);
    if saved.digest != expected.digest {
        return Err(STORAGE_CHANGED.into());
    }
    preview_storage_section(&saved, section).map(|_| ())
}

pub fn update_storage_settings(
    config_dir: &Path,
    expected: &SavedStorage,
    section: StorageSection,
) -> Result<(), String> {
    validate_section(&section)?;
    let mut refused: Option<String> = None;
    let written = crate::settings::mutate_workspace_settings(
        config_dir,
        "cairn: update storage settings",
        |root| {
            if SavedStorage::from_root(root).digest != expected.digest {
                refused = Some(STORAGE_CHANGED.to_string());
                return Err(STORAGE_CHANGED.to_string());
            }
            apply_section(root, &section).inspect_err(|error| refused = Some(error.clone()))
        },
    );
    // WHY: the settings writer's errors can quote the file; storage refusals
    // never repeat what it holds, and `apply_section` names fixed fields only.
    written.map_err(|error| match refused {
        Some(refusal) => refusal,
        None if error == SERIALIZE_FAILED => error,
        None => "the settings file could not be read or written".to_string(),
    })
}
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
            location,
            local_cache_max_bytes,
        } = &settings.backend
        {
            assert_eq!(location.endpoint, "http://s3.bglab.lan:9000");
            assert!(location.path_style);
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
        assert_eq!(settings.backups, BackupDestinations::Legacy(None));
        assert_eq!(settings.backup(), BackupSettings::default());
        assert!(settings.any_destination_enabled(&settings.backend));
        let local = StorageSettings::default();
        assert!(
            !local.any_destination_enabled(&local.backend),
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
        let backup = parsed.backup();
        assert_eq!(backup.db.interval.as_secs(), 12 * 3600);
        assert_eq!(backup.jj.interval.as_secs(), 90 * 60);
        assert_eq!(backup.retention.minimum, 3);
        assert_eq!(backup.min_free_bytes, 20 << 30);
        let written = serde_json::to_value(&parsed).unwrap();
        assert_eq!(written["backup"]["jj"]["interval"], "90m");
        assert_eq!(parse(written).unwrap(), parsed);

        let mut off = s3();
        off["backup"] = json!({"enabled": false});
        let off = parse(off).unwrap();
        assert!(!off.any_destination_enabled(&off.backend));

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
                "sealed backup interval lengthened",
                true,
                with(&|v| v["secrets"]["interval"] = json!("2d")),
            ),
            (
                "sealed backup retention lowered",
                true,
                with(&|v| v["secrets"]["keep"] = json!(29)),
            ),
            (
                "sealed backup retention raised",
                false,
                with(&|v| v["secrets"]["keep"] = json!(31)),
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
        let three = with_backup(json!({"retention": {"minimum": 3}}));
        assert!(backup_edit(&three, &base).raises, "minimum lowered from 3");
        let off = with_backup(json!({"enabled": false}));
        assert!(!backup_edit(&off, &base).raises, "enabling never raises");
        let explicit = with_backup(serde_json::to_value(&base).unwrap());
        assert_eq!(backup_edit(&explicit, &base), backup_edit(&defaults, &base));
        assert!(backup_edit(&saved(Some(json!({"backend": {}}))), &base).raises);
        assert_eq!(
            backup_descriptor(&base),
            "enabled=true interval=db:86400/jj:21600/secrets:86400 retention=24/14/8/2 secretsKeep=30 minFree=10737418240"
        );
    }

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
            if value == ABSENT_DESCRIPTOR_VALUE {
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
                            location: S3Location {
                                endpoint: "https://s3.example.com".into(),
                                region: "r".into(),
                                bucket: "b".into(),
                                path_style,
                                prefix: prefix.map(str::to_string),
                                credentials: CredentialSlotRef {
                                    slot: slot.into(),
                                    project: project.map(str::to_string),
                                },
                            },
                            local_cache_max_bytes: 0,
                        });
                    }
                }
            }
        }
        let mut empty = configs[1].clone();
        if let StorageBackendSettings::S3 { location, .. } = &mut empty {
            location.prefix = Some(String::new());
        }
        configs.push(empty);
        let mut seen = std::collections::HashMap::new();
        for config in &configs {
            let text = backend_descriptor(config);
            assert!(!text.contains(" -> "), "{text}");
            let parsed = parse_backend_descriptor(&text).expect(&text);
            if let Some(location) = config.location() {
                assert_eq!(parsed[3], location.prefix.clone(), "{text}");
                assert_eq!(parsed[6], location.credentials.project.clone(), "{text}");
                assert_eq!(
                    parsed[5].as_deref(),
                    Some(location.credentials.slot.as_str())
                );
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

        let mut invalid = backend.clone();
        if let StorageBackendSettings::S3 { location, .. } = &mut invalid {
            location.credentials.slot = "DO_NOT_ECHO".into();
        }
        let error = update_storage_settings(
            dir,
            &load_saved_storage(dir),
            StorageSection::Backend(invalid),
        )
        .unwrap_err();
        assert!(!error.contains("DO_NOT_ECHO"));
        assert_eq!(std::fs::read(&path).unwrap(), before);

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
        if let StorageBackendSettings::S3 { location, .. } = &mut invalid.backend {
            location.credentials.slot = "DO_NOT_ECHO".into();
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

    fn folder(id: &str, path: &str) -> Value {
        json!({"id": id, "label": format!("Folder {id}"),
               "target": {"kind": "directory", "path": path}})
    }

    fn bucket(id: &str, bucket: &str, slot: &str, endpoint: &str) -> Value {
        json!({"id": id, "label": "NAS", "target": {"kind": "s3", "endpoint": endpoint,
               "region": "r", "bucket": bucket, "credentials": {"slot": slot}}})
    }

    fn destination(value: Value) -> BackupDestination {
        destination_from_json(value).unwrap()
    }

    #[test]
    fn a_legacy_file_reads_as_one_default_destination_and_a_list_round_trips() {
        let mut legacy = s3();
        legacy["backend"]["prefix"] = json!("cairn/prod");
        legacy["backup"] = json!({"retention": {"daily": 30}});
        let legacy = parse(legacy).unwrap();
        let found = legacy.destinations(&legacy.backend);
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].id, DEFAULT_DESTINATION_ID);
        assert_eq!(found[0].schedule.retention.daily, 30);
        let DestinationTarget::S3(location) = &found[0].target else {
            panic!("default is the bucket")
        };
        assert_eq!(location.bucket, "cairn");
        assert_eq!(location.prefix.as_deref(), Some("cairn/prod"));
        let local = parse(json!({"backend": {"kind": "local"}, "backup": {}})).unwrap();
        assert!(local.destinations(&local.backend).is_empty());

        let mut both = s3();
        both["backup"] = json!({});
        both["backups"] = json!([]);
        let error = parse(both).unwrap_err().to_string();
        assert!(
            error.contains("invalid storage.backups (remove storage.backup)"),
            "{error}"
        );

        let mut listed = json!({"backend": {"kind": "local"}});
        listed["backups"] = json!([
            folder("nas", "/Volumes/nas/cairn"),
            bucket("offsite", "b", "s3.offsite", "https://s3.example.com"),
        ]);
        let listed = parse(listed).unwrap();
        assert!(listed.is_listed());
        assert_eq!(listed.destinations(&StorageBackendSettings::Local).len(), 2);
        assert_eq!(listed.backup(), BackupSettings::default(), "no default");
        let written = serde_json::to_value(&listed).unwrap();
        assert!(written.get("backup").is_none());
        assert_eq!(written["backups"][0]["target"]["kind"], "directory");
        assert_eq!(written["backups"][0]["db"]["interval"], "1d");
        assert_eq!(parse(written).unwrap(), listed);
    }

    #[test]
    fn a_destination_list_refuses_duplicates_and_bad_fields_without_echo() {
        let list = |entries: Vec<Value>| {
            parse(json!({"backend": {"kind": "local"}, "backups": entries}))
                .map(|_| ())
                .map_err(|error| error.to_string())
        };
        let endpoint = "https://s3.example.com";
        for (entries, expected) in [
            (
                vec![folder("a", "/one"), folder("a", "/two")],
                "id (duplicate)",
            ),
            (
                vec![folder("a", "/one"), folder("b", "/one")],
                "target (duplicate)",
            ),
            (
                vec![
                    bucket("a", "x", "s3.one", endpoint),
                    bucket("b", "x", "s3.two", endpoint),
                ],
                "target (duplicate)",
            ),
            (
                vec![
                    bucket("a", "x", "s3.one", endpoint),
                    bucket("b", "y", "s3.one", "https://other.example.com"),
                ],
                "one slot, two origins",
            ),
            (vec![folder("Bad", "/one")], "backups[].id"),
            (vec![folder("a", "relative/DO_NOT_ECHO")], "backups[].path"),
            (vec![folder("a", "/a/../DO_NOT_ECHO")], "backups[].path"),
            (
                vec![bucket("a", "x", "DO_NOT_ECHO", endpoint)],
                "backups[].credentials.slot",
            ),
            (
                vec![bucket("a", "x", "s3.one", "http://DO_NOT_ECHO/x")],
                "backups[].endpoint",
            ),
            (
                vec![json!({"id": "a", "label": "x", "DO_NOT_ECHO": 1,
                            "target": {"kind": "directory", "path": "/a"}})],
                "backups schema",
            ),
        ] {
            let error = list(entries).unwrap_err();
            assert!(error.contains(expected), "{expected}: {error}");
            assert!(!error.contains("DO_NOT_ECHO"), "{error}");
        }
        let mut labelled = folder("a", "/one");
        labelled["label"] = json!("x\nDO_NOT_ECHO");
        assert!(!list(vec![labelled]).unwrap_err().contains("DO_NOT_ECHO"));
        assert!(list(vec![
            bucket("a", "x", "s3.one", endpoint),
            bucket("b", "y", "s3.one", endpoint),
        ])
        .is_ok());
    }

    #[test]
    fn destination_edits_classify_every_field_change() {
        let local = StorageBackendSettings::Local;
        let mut value = json!({"backend": {"kind": "local"}});
        value["backups"] = json!([
            folder("nas", "/Volumes/nas"),
            bucket("off", "b", "s3.off", "https://s3.example.com"),
        ]);
        let current = saved(Some(value));
        let kind = |next: Value| destination_edit(&current, &local, &destination(next)).unwrap();
        let added = kind(folder("usb", "/Volumes/usb"));
        assert_eq!(added.kind, DestinationEditKind::Add);
        assert_eq!(added.from, "absent");
        assert!(added.raises());
        assert!(destination_edit(
            &current,
            &local,
            &destination(folder("default", "/Volumes/x"))
        )
        .is_err());
        assert_eq!(
            kind(folder("nas", "/Volumes/nas2")).kind,
            DestinationEditKind::Retarget
        );
        for (field, value) in [
            ("endpoint", json!("https://other.example.com")),
            ("region", json!("eu")),
            ("bucket", json!("c")),
            ("prefix", json!("p")),
            ("pathStyle", json!(false)),
        ] {
            let mut next = bucket("off", "b", "s3.off", "https://s3.example.com");
            next["target"][field] = value;
            assert_eq!(kind(next).kind, DestinationEditKind::Retarget, "{field}");
        }
        for (field, value) in [("slot", json!("s3.other")), ("project", json!("demo"))] {
            let mut next = bucket("off", "b", "s3.off", "https://s3.example.com");
            next["target"]["credentials"][field] = value;
            assert_eq!(kind(next).kind, DestinationEditKind::Retarget, "{field}");
        }
        for (edit, expected) in [
            (json!({"enabled": false}), DestinationEditKind::Reduce),
            (
                json!({"retention": {"daily": 7}}),
                DestinationEditKind::Reduce,
            ),
            (
                json!({"db": {"interval": "2d"}}),
                DestinationEditKind::Reduce,
            ),
            (
                json!({"minFreeBytes": "20GiB"}),
                DestinationEditKind::Reduce,
            ),
            (
                json!({"retention": {"daily": 30}}),
                DestinationEditKind::Plain,
            ),
            (json!({"label": "Renamed"}), DestinationEditKind::Plain),
        ] {
            let mut next = folder("nas", "/Volumes/nas");
            for (key, value) in edit.as_object().unwrap() {
                next[key] = value.clone();
            }
            assert_eq!(kind(next).kind, expected, "{edit}");
        }
        let mut reduced = folder("nas", "/Volumes/nas");
        reduced["enabled"] = json!(false);
        reduced["retention"] = json!({"daily": 7});
        reduced["db"] = json!({"interval": "2d"});
        reduced["minFreeBytes"] = json!("20GiB");
        let edit = kind(reduced);
        assert_eq!(
            schedule_reductions(
                edit.from_schedule.as_ref().unwrap(),
                edit.to_schedule.as_ref().unwrap()
            ),
            [
                "disable backups",
                "keep 7 daily, was 14",
                "database every 2d, was 1d",
                "keep 20 GiB free, was 10 GiB",
            ]
        );

        let removed = destination_remove_edit(&current, &local, "nas").unwrap();
        assert_eq!(removed.kind, DestinationEditKind::Remove);
        assert!(removed.raises());
        assert_eq!(removed.to, "removed");
        assert!(removed
            .from
            .starts_with("id=nas label=Folder%20nas target=(directory path=%2FVolumes%2Fnas)"));
        assert!(destination_remove_edit(&current, &local, "absent").is_err());
        assert!(destination_remove_edit(&current, &local, "Bad id").is_err());

        let broken = saved(Some(json!({"backend": {"kind": "unknown"}})));
        let unreadable =
            destination_edit(&broken, &local, &destination(folder("nas", "/x"))).unwrap();
        assert!(unreadable.raises());
        assert!(unreadable.from.starts_with("unreadable sha256="));
    }

    #[test]
    fn a_legacy_destination_save_waits_for_a_pending_move() {
        let current = saved(Some(s3()));
        let booted = StorageBackendSettings::Local;
        let next = destination(folder("nas", "/Volumes/nas"));
        assert_eq!(
            destination_edit(&current, &booted, &next).unwrap_err(),
            MOVE_PENDING
        );
        assert_eq!(
            destination_remove_edit(&current, &booted, "default").unwrap_err(),
            MOVE_PENDING
        );
        let booted = parse(s3()).unwrap().backend;
        let default = destination_edit(&current, &booted, &next).unwrap();
        assert_eq!(default.kind, DestinationEditKind::Add);
        let mut retargeted = destination(bucket(
            "default",
            "other",
            "s3.cairn",
            "http://s3.bglab.lan:9000",
        ));
        retargeted.label = DEFAULT_DESTINATION_LABEL.into();
        assert_eq!(
            destination_edit(&current, &booted, &retargeted)
                .unwrap()
                .kind,
            DestinationEditKind::Retarget
        );
    }

    #[test]
    fn the_first_destination_save_materializes_the_legacy_default() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path();
        let path = crate::settings::get_settings_path(dir);
        std::fs::write(
            &path,
            "foreign: keep\nstorage:\n  backend: {kind: s3, endpoint: 'http://s3.bglab.lan:9000', \
             region: bglab, bucket: cairn, credentials: {slot: s3.cairn}}\n  \
             backup: {minFreeBytes: 20GiB}\n",
        )
        .unwrap();
        let current = load_saved_storage(dir);
        let nas = destination(folder("nas", "/Volumes/nas"));
        update_storage_settings(dir, &current, StorageSection::Destination(nas.clone())).unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains("foreign: keep"));
        assert!(!text.contains("\n  backup:"), "{text}");
        let settings = load_storage_settings(dir).unwrap();
        let list = settings.destinations(&StorageBackendSettings::Local);
        assert_eq!(
            list.iter().map(|d| d.id.as_str()).collect::<Vec<_>>(),
            ["default", "nas"]
        );
        assert_eq!(list[0].schedule.min_free_bytes, 20 << 30);
        assert_eq!(settings.backup().min_free_bytes, 20 << 30);

        assert_eq!(
            update_storage_settings(dir, &current, StorageSection::Destination(nas.clone()))
                .unwrap_err(),
            STORAGE_CHANGED
        );

        let off = BackupSettings {
            enabled: false,
            ..BackupSettings::default()
        };
        update_storage_settings(dir, &load_saved_storage(dir), StorageSection::Backup(off))
            .unwrap();
        let settings = load_storage_settings(dir).unwrap();
        assert!(!settings.backup().enabled);
        assert!(settings.is_listed());

        update_storage_settings(
            dir,
            &load_saved_storage(dir),
            StorageSection::RemoveDestination("default".into()),
        )
        .unwrap();
        let current = load_saved_storage(dir);
        assert_eq!(backup_save_refusal(&current), Some(NO_DEFAULT_DESTINATION));
        assert_eq!(
            update_storage_settings(
                dir,
                &current,
                StorageSection::Backup(BackupSettings::default())
            )
            .unwrap_err(),
            NO_DEFAULT_DESTINATION
        );
        assert!(update_storage_settings(
            dir,
            &load_saved_storage(dir),
            StorageSection::Destination(destination(folder("default", "/x")))
        )
        .is_err());
        assert!(update_storage_settings(
            dir,
            &load_saved_storage(dir),
            StorageSection::Destination(destination(folder("other", "/Volumes/nas")))
        )
        .unwrap_err()
        .contains("duplicate"));
    }

    #[test]
    fn destination_descriptors_are_injective_and_the_worst_case_fits() {
        let mut seen = std::collections::HashMap::new();
        for label in ["a b", "a=b", "x) id=y", "a\"b", "caf\u{e9}"] {
            for path in ["/a b", "/a)", "/x target=(s3"] {
                let mut value = folder("nas", path);
                value["label"] = json!(label);
                let text = destination_descriptor(&destination(value));
                assert!(text.is_ascii());
                assert_eq!(text.matches('(').count(), 1, "{text}");
                assert_eq!(text.matches(')').count(), 1, "{text}");
                assert!(seen.insert(text.clone(), (label, path)).is_none(), "{text}");
            }
        }
        let schedule = json!({"enabled": false, "db": {"interval": "18446744073709551615s"},
            "jj": {"interval": "18446744073709551615s"}, "minFreeBytes": u64::MAX,
            "retention": {"hourly": u32::MAX, "daily": u32::MAX, "weekly": u32::MAX,
                          "minimum": u32::MAX}});
        let with_schedule = |mut value: Value| {
            for (key, field) in schedule.as_object().unwrap() {
                value[key] = field.clone();
            }
            value["id"] = json!("a".repeat(32));
            value["label"] = json!(" ".repeat(MAX_LABEL_BYTES));
            destination(value)
        };
        let directory = with_schedule(folder("a", &format!("/{}", " ".repeat(MAX_PATH_BYTES - 1))));
        let host = vec!["a".repeat(63); 3].join(".") + "." + &"b".repeat(40);
        let mut bucket_value = bucket(
            "a",
            &"b".repeat(MAX_BUCKET_BYTES),
            "s",
            &format!("https://{host}:65535"),
        );
        bucket_value["target"]["region"] = json!("r".repeat(MAX_REGION_BYTES));
        bucket_value["target"]["prefix"] = json!(" ".repeat(MAX_PREFIX_BYTES));
        bucket_value["target"]["credentials"]["slot"] = json!(vec!["s".repeat(32); 4].join("."));
        bucket_value["target"]["credentials"]["project"] = json!("p".repeat(MAX_PROJECT_BYTES));
        let s3_destination = with_schedule(bucket_value);
        for worst in [directory, s3_destination] {
            let text = destination_descriptor(&worst);
            assert!(text.is_ascii());
            assert!(
                text.len() <= MAX_DESTINATION_DESCRIPTOR_BYTES,
                "{}",
                text.len()
            );
            assert!(target_descriptor(&worst.target).len() <= MAX_DESCRIPTOR_BYTES);
        }
        let mut long = folder("a", &format!("/{}", "p".repeat(MAX_PATH_BYTES)));
        assert!(destination_from_json(long.clone()).is_err());
        long["label"] = json!("l".repeat(MAX_LABEL_BYTES + 1));
        assert!(destination_from_json(long).is_err());
        let mut prefix = bucket("a", "b", "s", "https://s3.example.com");
        prefix["target"]["prefix"] = json!("p".repeat(MAX_PREFIX_BYTES + 1));
        assert!(destination_from_json(prefix)
            .unwrap_err()
            .contains("backups[].prefix"));
    }
}
