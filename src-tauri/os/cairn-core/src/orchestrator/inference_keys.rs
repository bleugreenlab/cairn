use std::sync::{Mutex, MutexGuard, PoisonError};

use base64::Engine as _;
use cairn_common::executor_protocol::DeploymentApiKey;
use cairn_inference::DeploymentId;
use cairn_secret_store::{Family, Locator, Provenance, Scope, SlotKind, SlotValue, SlotWrite, Via};
use rand::RngCore as _;
use zeroize::Zeroizing;

use crate::security::broker::{store as slots, CredentialSource};

const FIELD: &str = "key";

fn changing() -> MutexGuard<'static, ()> {
    static CHANGING: Mutex<()> = Mutex::new(());
    CHANGING.lock().unwrap_or_else(PoisonError::into_inner)
}

fn source(id: &DeploymentId) -> CredentialSource {
    CredentialSource::InferenceDeployment {
        deployment_id: id.to_string(),
    }
}

pub(crate) fn label(deployment: &str) -> String {
    format!("API key for inference deployment {deployment}")
}

pub(crate) fn locator(deployment: &str) -> Result<Locator, String> {
    Locator::new(Family::Inference, Scope::Workspace, deployment, FIELD)
        .map_err(|error| error.to_string())
}

pub(crate) fn slot(
    deployment: &str,
    key: Zeroizing<String>,
    provenance: Provenance,
) -> Result<SlotWrite, String> {
    Ok(SlotWrite {
        locator: locator(deployment)?,
        kind: SlotKind::Secret,
        label: label(deployment),
        provenance,
        audience: None,
        value: SlotValue::single(FIELD, key),
    })
}

// WHY: an error is never "no key": a running engine may hold the key that could not be read, and
// a request without it reads as an engine that has stopped.
pub fn key(id: &DeploymentId) -> Result<Option<DeploymentApiKey>, String> {
    locator(id.as_str())
        .and_then(|at| {
            slots::resolve_at(&at, &source(id), FIELD, "inference request")
                .map_err(|error| error.to_string())
        })
        .map(|found| found.map(|key| DeploymentApiKey::new(key.expose().to_string())))
        .map_err(|why| format!("deployment {id}'s API key could not be read: {why}"))
}

fn mint() -> Zeroizing<String> {
    let mut bytes = Zeroizing::new([0u8; 32]);
    rand::rngs::OsRng.fill_bytes(&mut *bytes);
    Zeroizing::new(format!(
        "cairn-inference-{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(*bytes)
    ))
}

pub fn ensure(id: &DeploymentId) -> Result<DeploymentApiKey, String> {
    let _changing = changing();
    if let Some(key) = key(id)? {
        return Ok(key);
    }
    let minted = mint();
    slots::from_this_machine(Via::Minted)
        .and_then(|provenance| slot(id.as_str(), minted.clone(), provenance))
        .and_then(|write| slots::put(&source(id), write, &[]).map_err(|error| error.to_string()))
        .map_err(|why| format!("deployment {id}'s API key could not be stored: {why}"))?;
    Ok(DeploymentApiKey::new(minted.to_string()))
}

pub fn forget(id: &DeploymentId) -> Result<(), String> {
    let _changing = changing();
    slots::delete(&locator(id.as_str())?, &[])
        .map(|_| ())
        .map_err(|error| error.to_string())
}

pub trait Keyed {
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

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    pub fn static_group(server: &str) -> Result<String, String> {
        crate::config::secrets::place(server).map(|place| place.static_group())
    }
}
