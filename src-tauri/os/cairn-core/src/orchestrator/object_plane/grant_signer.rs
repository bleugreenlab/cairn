//! Installation-local signing authority for the object plane.
use std::sync::Mutex;

use cairn_common::identity::PrincipalRef;
use cairn_common::object_grant::{
    ObjectGrantSigner, ObjectGrantToken, UnsignedObjectGrant, VerifyingKey, GRANT_PURPOSE,
    GRANT_TTL_SECS,
};
use cairn_common::pq::sig;
use cairn_secret_store::{Family, Locator, Provenance, Scope, SlotKind, SlotValue, SlotWrite, Via};
use zeroize::Zeroizing;

use crate::security::broker::{store, CredentialSource};

enum Purpose {
    ObjectGrant,
}

impl Purpose {
    const fn name(self) -> &'static str {
        match self {
            Self::ObjectGrant => GRANT_PURPOSE,
        }
    }
}

const SEED: &str = "seed";
const PREVIOUS: &str = "previous";
const PURPOSE: &str = Purpose::ObjectGrant.name();

#[derive(Default)]
pub(crate) struct GrantSigner {
    current: Mutex<Option<KeySet>>,
    // Sealed-store I/O never holds the lock used by mint.
    mutation: Mutex<()>,
}

struct KeySet {
    active: ObjectGrantSigner,
    previous: Option<(VerifyingKey, i64)>,
}

impl GrantSigner {
    pub(crate) fn keys(&self, issuer: &PrincipalRef) -> Result<Vec<VerifyingKey>, String> {
        if let Some(keys) = self.current.lock().unwrap().as_ref().map(KeySet::verifiers) {
            return Ok(keys);
        }
        let _mutation = self.mutation.lock().unwrap();
        self.initialize(issuer)?;
        Ok(self.current.lock().unwrap().as_ref().unwrap().verifiers())
    }

    pub(crate) fn rotate(&self, issuer: &PrincipalRef) -> Result<(), String> {
        let _mutation = self.mutation.lock().unwrap();
        self.initialize(issuer)?;
        let old = {
            let held = self.current.lock().unwrap();
            let current = held.as_ref().unwrap();
            if current
                .previous
                .as_ref()
                .is_some_and(|(_, until)| *until > now())
            {
                return Err(
                    "The previous object-grant key is still within its rotation window".into(),
                );
            }
            current.active.verifying_key()
        };
        let next = persist(issuer, Some(old))?;
        *self.current.lock().unwrap() = Some(next);
        Ok(())
    }

    /// Called with the mutation lock, but without holding the signing lock.
    fn initialize(&self, issuer: &PrincipalRef) -> Result<(), String> {
        if self.current.lock().unwrap().is_none() {
            let loaded = load_or_create(issuer)?;
            *self.current.lock().unwrap() = Some(loaded);
        }
        Ok(())
    }

    pub(super) fn mint(
        &self,
        expected_kid: &str,
        grant: UnsignedObjectGrant,
    ) -> Option<ObjectGrantToken> {
        let held = self.current.lock().unwrap();
        let active = &held.as_ref()?.active;
        if active.kid() != expected_kid {
            return None;
        }
        active.mint(grant).ok()
    }
}

impl KeySet {
    fn verifiers(&self) -> Vec<VerifyingKey> {
        let mut keys = vec![self.active.verifying_key()];
        if let Some((key, _)) = self.previous.as_ref().filter(|(_, until)| *until > now()) {
            keys.push(key.clone());
        }
        keys
    }
}

pub(super) fn now() -> i64 {
    super::unix_time_ms().saturating_div(1000) as i64
}

fn locator() -> Locator {
    Locator::new(Family::Account, Scope::Workspace, PURPOSE, SEED)
        .expect("the object signing slot has a fixed, valid locator")
}

fn source(field: &str) -> CredentialSource {
    CredentialSource::SecretSlot {
        scope: "ws".into(),
        name: PURPOSE.into(),
        field: field.into(),
    }
}

fn load_or_create(issuer: &PrincipalRef) -> Result<KeySet, String> {
    let Some(meta) = store::lookup(&locator()).map_err(|e| e.to_string())? else {
        return persist(issuer, None);
    };
    let store::SlotFields::Resolved { values, .. } = store::resolve_fields(
        &meta.slot_ref,
        &[SEED, PREVIOUS],
        Some(meta.generation),
        &source,
        PURPOSE,
    )
    .map_err(|e| e.to_string())?
    else {
        return Err("The object-grant signing slot changed during resolution".into());
    };
    let seed = values
        .get(SEED)
        .ok_or("The object-grant signing seed is missing")?;
    let seed = Zeroizing::new(
        hex::decode(seed.expose()).map_err(|_| "Invalid object-grant seed encoding")?,
    );
    let active = ObjectGrantSigner::from_seed(&seed).map_err(|e| e.to_string())?;
    let previous = values
        .get(PREVIOUS)
        .map(|value| {
            serde_json::from_str(value.expose()).map_err(|_| "Invalid object-grant rotation record")
        })
        .transpose()?;
    Ok(KeySet { active, previous })
}

fn persist(issuer: &PrincipalRef, old: Option<VerifyingKey>) -> Result<KeySet, String> {
    let seed = sig::generate_seed().map_err(|e| e.to_string())?;
    let active = ObjectGrantSigner::from_seed(seed.as_ref()).map_err(|e| e.to_string())?;
    let at = now();
    let previous = old.map(|key| (key, at + 2 * GRANT_TTL_SECS));
    let mut value = SlotValue::single(SEED, Zeroizing::new(hex::encode(seed.as_ref())));
    if let Some(previous) = &previous {
        value = value.with(
            PREVIOUS,
            Zeroizing::new(serde_json::to_string(previous).map_err(|e| e.to_string())?),
        );
    }
    store::put_fields(
        &source,
        SlotWrite {
            locator: locator(),
            kind: SlotKind::Secret,
            label: "Object-grant signing key".into(),
            provenance: Provenance {
                requester: None,
                supplier: Some(issuer.clone()),
                supplier_appearance: None,
                writer: issuer.clone(),
                supplied_at: at,
                via: Via::Minted,
            },
            audience: None,
            value,
        },
        &[],
    )
    .map_err(|e| e.to_string())?;
    Ok(KeySet { active, previous })
}
