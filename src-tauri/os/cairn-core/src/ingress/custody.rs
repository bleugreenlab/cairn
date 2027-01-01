use std::{
    collections::HashMap,
    sync::{Mutex, OnceLock},
};

use cairn_common::security::{
    registry::{registry, RegistrationRefused, SecretGuard},
    secret::{SecretCategory, SecretId, SecretMaterial},
};
use cairn_core_base::storage::LocalDb;
use cairn_secret_store::{
    Family, Locator, Presence, Provenance, Scope, SlotKind, SlotValue, SlotWrite, Via,
};
use zeroize::Zeroizing;

use crate::security::broker::{store as slots, CredentialSource};

const FIELD: &str = "secret";

fn guards() -> &'static Mutex<HashMap<String, SecretGuard<'static>>> {
    static GUARDS: OnceLock<Mutex<HashMap<String, SecretGuard<'static>>>> = OnceLock::new();
    GUARDS.get_or_init(Mutex::default)
}

pub fn credential_ref(endpoint_id: &str) -> String {
    format!("ingress-endpoint:{endpoint_id}")
}

fn source(endpoint_id: &str) -> CredentialSource {
    CredentialSource::IngressEndpoint {
        endpoint_id: endpoint_id.to_string(),
    }
}

pub(crate) fn locator(endpoint_id: &str) -> Result<Locator, String> {
    Locator::new(Family::Ingress, Scope::Workspace, endpoint_id, FIELD)
        .map_err(|error| error.to_string())
}

pub(crate) fn slot(
    endpoint_id: &str,
    secret: &str,
    provenance: Provenance,
) -> Result<SlotWrite, String> {
    Ok(SlotWrite {
        locator: locator(endpoint_id)?,
        kind: SlotKind::Secret,
        label: format!("Webhook secret for endpoint {endpoint_id}"),
        provenance,
        audience: None,
        value: SlotValue::single(FIELD, Zeroizing::new(secret.to_string())),
    })
}

pub fn store(endpoint_id: &str, secret: &str) -> Result<(), String> {
    slots::put(
        &source(endpoint_id),
        slot(endpoint_id, secret, slots::from_this_machine(Via::Minted)?)?,
        &[],
    )
    .map(|_| ())
    .map_err(|error| error.to_string())
}

pub fn hold_provider_secret(endpoint_id: &str, secret: &str) {
    match registry().register(
        SecretId::new(credential_ref(endpoint_id)),
        SecretCategory::IngressEndpointSecret,
        format!("ingress endpoint {endpoint_id}"),
        SecretMaterial::from_string(secret.to_string()),
    ) {
        Ok(guard) => {
            guards()
                .lock()
                .expect("ingress custody poisoned")
                .insert(endpoint_id.to_string(), guard);
        }
        Err(RegistrationRefused::BelowThreshold) => log::warn!(
            "ingress endpoint {endpoint_id}'s secret is too short or repetitive to scrub for"
        ),
        Err(RegistrationRefused::Empty) => {
            log::warn!("ingress endpoint {endpoint_id} was given an empty secret")
        }
    }
}

pub fn forget(endpoint_id: &str) -> Result<(), String> {
    guards()
        .lock()
        .expect("ingress custody poisoned")
        .remove(endpoint_id);
    slots::delete(&locator(endpoint_id)?, &[])
        .map(|_| ())
        .map_err(|error| error.to_string())
}

pub fn held(endpoint_id: &str) -> Result<bool, String> {
    slots::presence(&locator(endpoint_id)?)
        .map(|presence| presence == Presence::Present)
        .map_err(|error| error.to_string())
}

pub fn reveal_for_copy(endpoint_id: &str) -> Result<Option<Zeroizing<String>>, String> {
    crate::security::broker::ingress_secret(endpoint_id, "operator copy")
}

pub async fn restore(db: &LocalDb) {
    let mut changes = crate::security::secret_store::changes();
    loop {
        changes.borrow_and_update();
        match register_stored(db).await {
            Ok(()) => return,
            Err(error) => {
                log::warn!("ingress endpoint secrets are not registered for scrubbing yet: {error}")
            }
        }
        if changes.changed().await.is_err() {
            return;
        }
    }
}

async fn register_stored(db: &LocalDb) -> Result<(), String> {
    for endpoint in cairn_core_base::ingress::active_endpoints(db).await? {
        if endpoint.provider != "first-party" {
            crate::security::broker::ingress_secret(&endpoint.id, "startup registration")?;
        }
    }
    Ok(())
}

#[cfg(any(test, feature = "test-utils"))]
pub fn is_registered(endpoint_id: &str) -> bool {
    guards()
        .lock()
        .expect("ingress custody poisoned")
        .contains_key(endpoint_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::security::secret_store::open_for_test;

    fn revealed(id: &str) -> Option<String> {
        reveal_for_copy(id)
            .unwrap()
            .map(|secret| secret.to_string())
    }

    #[test]
    fn a_secret_round_trips_rotation_replaces_and_revoke_deletes() {
        open_for_test();
        let id = "src_custody_roundtrip";
        for secret in [
            "Zr8pQ1x-generated-secret-value-one",
            "Kq2vW9y-generated-secret-value-two",
        ] {
            store(id, secret).unwrap();
            assert!(held(id).unwrap());
            assert_eq!(revealed(id).as_deref(), Some(secret));
        }
        forget(id).unwrap();
        assert!(!held(id).unwrap());
        assert_eq!(revealed(id), None);
    }

    #[test]
    fn a_provider_secret_is_registered_but_not_held_or_stored() {
        open_for_test();
        let id = "src_custody_provider";
        hold_provider_secret(id, "Pw3kX8m-provider-signing-secret-value");
        assert!(is_registered(id));
        assert!(!held(id).unwrap());
        assert_eq!(revealed(id), None);
        forget(id).unwrap();
        assert!(!is_registered(id));
    }

    #[test]
    fn a_stored_secret_is_scrubbed_from_output() {
        open_for_test();
        let secret = "Hn4tR7s-generated-secret-value-scrub";
        store("src_custody_scrub", secret).unwrap();
        let mut found = cairn_common::security::registry::Detections::new();
        let scrubbed = registry()
            .snapshot()
            .scrub_str(&format!("the body said {secret}"), &mut found)
            .expect("the secret is found");
        assert!(!scrubbed.contains(secret), "{scrubbed}");
    }
}
