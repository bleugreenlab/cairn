use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use cairn_config::served_api::{ServedApiSettings, ServedApiTls};
use cairn_config::settings::{load_settings_file, with_settings_revision};
use serde::{Deserialize, Deserializer};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::{decide_bind, flag, write_settings, REBIND_DRAIN};
use crate::orchestrator::Orchestrator;
use crate::security::Sanitizer;

const STALE: &str = "Served API settings changed; read the section and propose again";

type DiffRow = (Vec<String>, Option<Value>, Option<Value>);

pub struct SettingsCandidate {
    pub value: Value,
    pub from_digest: String,
    pub diff: Vec<DiffRow>,
    pub consequences: Vec<String>,
    pub requires_luv: bool,
    settings: ServedApiSettings,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ListenerPatch {
    #[serde(default, deserialize_with = "present")]
    bind: Option<Option<String>>,
    #[serde(default, deserialize_with = "present")]
    tls: Option<Option<ServedApiTls>>,
    #[serde(default, deserialize_with = "present")]
    load_wait_secs: Option<Option<u64>>,
}

fn present<'de, T: Deserialize<'de>, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Option<T>>, D::Error> {
    Option::deserialize(deserializer).map(Some)
}

fn display_string(value: &str) -> Result<(), String> {
    if value.chars().any(|ch| {
        ch.is_control() || matches!(ch, '\u{061c}' | '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
    }) {
        return Err("Served API fields cannot contain control or direction-changing characters".into());
    }
    let mut sanitized = value.to_owned();
    Sanitizer::exact().text_in_place(&mut sanitized);
    if sanitized != value {
        return Err("Served API settings cannot contain credentials".into());
    }
    Ok(())
}

fn safe_settings(settings: &ServedApiSettings) -> Result<(), String> {
    if let Some(bind) = &settings.bind {
        display_string(bind)?;
    }
    if let Some(tls) = &settings.tls {
        for path in [&tls.cert_path, &tls.key_path] {
            display_string(path)?;
            if path.contains("-----BEGIN") {
                return Err("Served API TLS accepts absolute file paths only".into());
            }
        }
    }
    Ok(())
}

fn saved(config_dir: &Path) -> Result<ServedApiSettings, String> {
    let settings = load_settings_file(config_dir)
        .map_err(|_| "Could not read saved Served API settings")?
        .served_api
        .unwrap_or_default();
    safe_settings(&settings)?;
    Ok(settings)
}

fn projection(
    settings: &ServedApiSettings,
    fixed: Option<&str>,
) -> Result<(Value, String), String> {
    if let Some(fixed) = fixed {
        display_string(fixed)?;
    }
    let value = json!({
        "bind": settings.bind,
        "tls": settings.tls,
        "loadWaitSecs": settings.load_wait_secs,
        "fixedByFlag": fixed,
    });
    let digest = format!("{:x}", Sha256::digest(value.to_string().as_bytes()));
    Ok((value, digest))
}

pub fn settings_snapshot(orch: &Orchestrator) -> Result<(Value, String), String> {
    with_settings_revision(&orch.config_dir, None, || {
        projection(&saved(&orch.config_dir)?, flag().as_deref())
    })
}

fn canonical_file(path: &str, field: &str) -> Result<PathBuf, String> {
    if !Path::new(path).is_absolute() {
        return Err(format!("Served API {field} must name an absolute path"));
    }
    let resolved = std::fs::canonicalize(path)
        .map_err(|_| format!("Served API {field} could not be resolved on the runner"))?;
    let meta = resolved
        .metadata()
        .map_err(|_| format!("Served API {field} could not be inspected on the runner"))?;
    if !meta.is_file() {
        return Err(format!("Served API {field} must name a regular file"));
    }
    Ok(resolved)
}

fn checked_key(key: &Path, roots: &[PathBuf]) -> Result<(), String> {
    use cairn_core_base::backup::destination::{check_resolved_roots, resolve_protected_roots};

    let roots = resolve_protected_roots(roots)
        .map_err(|_| "Cannot verify Served API keyPath: a protected root is unresolved")?;
    check_resolved_roots(key, &roots)
        .map_err(|_| "Served API keyPath overlaps an agent-reachable or protected root".into())
}

fn resolved_string(path: PathBuf) -> Result<String, String> {
    let path = path
        .into_os_string()
        .into_string()
        .map_err(|_| "A resolved Served API TLS path is not valid Unicode")?;
    display_string(&path)?;
    Ok(path)
}

fn normalize(settings: &mut ServedApiSettings, roots: &[PathBuf]) -> Result<(), String> {
    safe_settings(settings)?;
    settings
        .validate()
        .map_err(|_| "Invalid Served API settings: use an address:port and a positive load wait")?;
    if let Some(tls) = &mut settings.tls {
        let key = canonical_file(&tls.key_path, "keyPath")?;
        checked_key(&key, roots)?;
        let cert = canonical_file(&tls.cert_path, "certPath")?;
        if cert == key {
            return Err("Served API certPath and keyPath must name separate files".into());
        }
        tls.cert_path = resolved_string(cert)?;
        tls.key_path = resolved_string(key)?;
    }
    Ok(())
}

async fn protected_roots(orch: &Orchestrator, needed: bool) -> Result<Vec<PathBuf>, String> {
    if !needed {
        return Ok(Vec::new());
    }
    let mut roots =
        cairn_core_base::backup::destination::live_roots(&orch.db, &orch.config_dir).await?;
    roots.push(std::env::temp_dir());
    Ok(roots)
}

fn row(diff: &mut Vec<DiffRow>, path: &[&str], before: Value, after: Value) {
    if before != after {
        diff.push((
            path.iter().map(|part| (*part).to_string()).collect(),
            (!before.is_null()).then_some(before),
            (!after.is_null()).then_some(after),
        ));
    }
}

fn consequences(
    current: &ServedApiSettings,
    next: &ServedApiSettings,
    fixed: Option<&str>,
) -> Vec<String> {
    let before = decide_bind(fixed, current.bind.as_deref());
    let effective = decide_bind(fixed, next.bind.as_deref());
    let tls = if next.tls.is_some() { "on" } else { "off" };
    let mut lines = vec![match effective.as_deref() {
        None => format!("Listener off. TLS setting: {tls}."),
        Some(bind) => {
            let reach = match bind.parse::<SocketAddr>() {
                Ok(address) if address.ip().is_loopback() => "local connections only",
                Ok(_) => "accepts connections from outside this machine, subject to network and firewall access",
                Err(_) => "invalid effective address; the listener cannot bind",
            };
            format!("Effective bind: {bind} ({reach}). TLS: {tls}.")
        }
    }];
    if let Some(fixed) = fixed {
        lines.push(format!("The startup flag --served-api-listen overrides the saved bind with {fixed}; changing only the saved bind does not rebind the running listener."));
    }
    lines.push(format!(
        "Model load wait: {} seconds.",
        next.load_wait().as_secs()
    ));
    let running_configuration_changes =
        before != effective || (effective.is_some() && current.tls != next.tls);
    if running_configuration_changes {
        if before.is_some() {
            lines.push(format!("The old listener stops accepting new connections and waits up to {} seconds for in-flight requests; requests still running can finish on their own.", REBIND_DRAIN.as_secs()));
        }
        if effective.is_some() {
            lines.push("The runner attempts to bind the new listener configuration and retries if it cannot start.".into());
        }
    }
    lines
}

impl SettingsCandidate {
    pub async fn load(
        orch: &Orchestrator,
        value: Value,
        from_digest: Option<&str>,
    ) -> Result<Self, String> {
        if !value.is_object() {
            return Err("Served API changes must be an object".into());
        }
        let patch: ListenerPatch = serde_json::from_value(value).map_err(|_| {
            "Served API accepts only bind, tls (certPath and keyPath), and loadWaitSecs"
        })?;
        let current = saved(&orch.config_dir)?;
        let fixed = flag();
        let (_, digest) = projection(&current, fixed.as_deref())?;
        if from_digest.is_some_and(|expected| expected != digest) {
            return Err(STALE.into());
        }
        let mut next = ServedApiSettings {
            bind: patch.bind.unwrap_or_else(|| current.bind.clone()),
            tls: patch.tls.unwrap_or_else(|| current.tls.clone()),
            load_wait_secs: patch.load_wait_secs.unwrap_or(current.load_wait_secs),
        };
        let roots = protected_roots(orch, next.tls.is_some()).await?;
        normalize(&mut next, &roots)?;
        let value = json!({"bind":next.bind,"tls":next.tls,"loadWaitSecs":next.load_wait_secs});
        let current_value = json!(current);
        let mut diff = Vec::new();
        row(
            &mut diff,
            &["servedApi", "bind"],
            current_value["bind"].clone(),
            value["bind"].clone(),
        );
        for field in ["certPath", "keyPath"] {
            row(
                &mut diff,
                &["servedApi", "tls", field],
                current_value["tls"][field].clone(),
                value["tls"][field].clone(),
            );
        }
        row(
            &mut diff,
            &["servedApi", "loadWaitSecs"],
            current_value["loadWaitSecs"].clone(),
            value["loadWaitSecs"].clone(),
        );
        Ok(Self {
            value,
            from_digest: digest,
            diff,
            consequences: consequences(&current, &next, fixed.as_deref()),
            requires_luv: current.bind != next.bind
                || (current.tls.is_some() && next.tls.is_none()),
            settings: next,
        })
    }

    pub async fn apply(self, orch: &Orchestrator) -> Result<(), String> {
        let roots = protected_roots(orch, self.settings.tls.is_some()).await?;
        self.commit(&orch.config_dir, &roots)
    }

    fn commit(self, config_dir: &Path, roots: &[PathBuf]) -> Result<(), String> {
        with_settings_revision(config_dir, None, || {
            let current = saved(config_dir)?;
            let fixed = super::FLAG
                .read()
                .unwrap_or_else(|error| error.into_inner());
            let (_, digest) = projection(&current, fixed.as_deref())?;
            if digest != self.from_digest {
                return Err(STALE.into());
            }
            let mut checked = self.settings.clone();
            normalize(&mut checked, roots)?;
            if checked != self.settings {
                return Err("Served API TLS paths have changed; propose the settings again".into());
            }
            if checked != current {
                write_settings(config_dir, &checked)?;
            }
            Ok(())
        })
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    use super::*;

    pub const STALE: &str = super::STALE;

    pub fn settings_candidate(
        settings: ServedApiSettings,
        value: Value,
        from_digest: String,
    ) -> SettingsCandidate {
        SettingsCandidate {
            settings,
            value,
            from_digest,
            diff: Vec::new(),
            consequences: Vec::new(),
            requires_luv: false,
        }
    }

    pub fn commit(
        candidate: SettingsCandidate,
        config_dir: &Path,
        roots: &[PathBuf],
    ) -> Result<(), String> {
        candidate.commit(config_dir, roots)
    }

    pub fn saved(config_dir: &Path) -> Result<ServedApiSettings, String> {
        super::saved(config_dir)
    }

    pub fn projection(
        settings: &ServedApiSettings,
        fixed: Option<&str>,
    ) -> Result<(Value, String), String> {
        super::projection(settings, fixed)
    }

    pub fn canonical_file(path: &str, field: &str) -> Result<PathBuf, String> {
        super::canonical_file(path, field)
    }

    pub fn checked_key(key: &Path, roots: &[PathBuf]) -> Result<(), String> {
        super::checked_key(key, roots)
    }

    pub fn normalize(settings: &mut ServedApiSettings, roots: &[PathBuf]) -> Result<(), String> {
        super::normalize(settings, roots)
    }

    pub fn consequences(
        current: &ServedApiSettings,
        next: &ServedApiSettings,
        fixed: Option<&str>,
    ) -> Vec<String> {
        super::consequences(current, next, fixed)
    }

    pub async fn live_roots_from(
        orch: &Orchestrator,
        fleet_home: &Path,
    ) -> Result<Vec<PathBuf>, String> {
        cairn_core_base::backup::destination::live_roots_from(
            &orch.db,
            &orch.config_dir,
            fleet_home,
        )
        .await
    }
}
