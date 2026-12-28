// WHY: a keychain service of its own rather than `config::secrets`, which is the MCP
// `${VAR}` store, whose every write advances an MCP credential witness.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, OnceLock};

use base64::Engine as _;
use cairn_common::executor_protocol::DeploymentApiKey;
use cairn_common::security::registry::{registry, SecretGuard};
use cairn_common::security::secret::{SecretCategory, SecretId, SecretMaterial};
use cairn_inference::DeploymentId;
use rand::RngCore as _;

enum Known {
    Absent,
    Held {
        key: DeploymentApiKey,
        _registered: Option<SecretGuard<'static>>,
    },
}

fn known() -> MutexGuard<'static, HashMap<String, Known>> {
    static KNOWN: OnceLock<Mutex<HashMap<String, Known>>> = OnceLock::new();
    KNOWN
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(|error| error.into_inner())
}

fn account(id: &DeploymentId) -> String {
    id.to_string()
}

fn entry(account: &str) -> Result<keyring::Entry, String> {
    #[cfg(any(test, feature = "test-utils"))]
    crate::security::secret_store_migration::mock_keychain::install();
    keyring::Entry::new(
        &format!(
            "computer.cairn.inference-deployment.{}",
            cairn_common::paths::env_str()
        ),
        account,
    )
    .map_err(|error| format!("could not open the keychain entry: {error}"))
}

fn held(id: &DeploymentId, key: DeploymentApiKey) -> Known {
    let registered = registry()
        .register(
            SecretId::new(format!("inference-deployment:{id}")),
            SecretCategory::InferenceDeploymentKey,
            format!("inference deployment {id}"),
            SecretMaterial::from_string(key.expose().to_string()),
        )
        .ok();
    Known::Held {
        key,
        _registered: registered,
    }
}

pub(crate) fn key(id: &DeploymentId) -> Option<DeploymentApiKey> {
    let account = account(id);
    let mut known = known();
    match known.get(&account) {
        Some(Known::Held { key, .. }) => return Some(key.clone()),
        Some(Known::Absent) => return None,
        None => {}
    }
    let stored = entry(&account).and_then(|entry| match entry.get_password() {
        Ok(value) => Ok(Some(value)),
        Err(keyring::Error::NoEntry) => Ok(None),
        Err(error) => Err(format!("could not read it from the keychain: {error}")),
    });
    match stored {
        Ok(Some(value)) => {
            let key = DeploymentApiKey::new(value);
            known.insert(account, held(id, key.clone()));
            Some(key)
        }
        Ok(None) => {
            known.insert(account, Known::Absent);
            None
        }
        Err(why) => {
            log::warn!("inference: deployment {id}'s API key is unknown: {why}");
            None
        }
    }
}

fn mint() -> DeploymentApiKey {
    let mut bytes = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    DeploymentApiKey::new(format!(
        "cairn-inference-{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
    ))
}

pub(crate) fn ensure(id: &DeploymentId) -> Result<DeploymentApiKey, String> {
    if let Some(key) = key(id) {
        return Ok(key);
    }
    let key = mint();
    let account = account(id);
    entry(&account)?
        .set_password(key.expose())
        .map_err(|error| format!("could not keep it in the keychain: {error}"))?;
    known().insert(account, held(id, key.clone()));
    Ok(key)
}

pub(crate) fn forget(id: &DeploymentId) -> Result<(), String> {
    let account = account(id);
    let deleted = entry(&account)?.delete_credential();
    known().insert(account, Known::Absent);
    match deleted {
        Ok(()) | Err(keyring::Error::NoEntry) => Ok(()),
        Err(error) => Err(format!("could not delete it from the keychain: {error}")),
    }
}

pub(crate) trait Keyed {
    fn keyed(self, key: Option<&DeploymentApiKey>) -> Self;
}

impl Keyed for reqwest::RequestBuilder {
    fn keyed(self, key: Option<&DeploymentApiKey>) -> Self {
        match key {
            Some(key) => self.header(reqwest::header::AUTHORIZATION, key.bearer()),
            None => self,
        }
    }
}
