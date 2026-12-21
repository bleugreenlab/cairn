use std::sync::atomic::{AtomicU64, Ordering};

use cairn_common::identity::PrincipalRef;
use cairn_common::security::registry::{ExportMatchSeed, ExportMatcher};
use cairn_common::workspace_teardown::export::ExportError;
use serde::Serialize;
use serde_json::{Map, Value};

#[derive(Default)]
pub(crate) struct ExportScrubSeed(ExportMatchSeed);

impl ExportScrubSeed {
    pub(crate) fn add_credential(&mut self, value: &[u8]) -> Result<(), ExportError> {
        self.0.add_credential(value).map_err(|_| ExportError::Scrub)
    }

    pub(crate) fn add_sensitive(&mut self, value: &[u8]) -> Result<(), ExportError> {
        self.0.add_sensitive(value).map_err(|_| ExportError::Scrub)
    }

    pub(crate) fn finish(self) -> Result<ExportScrub, ExportError> {
        Ok(ExportScrub {
            matcher: self.0.finish().map_err(|_| ExportError::Scrub)?,
            replacements: AtomicU64::new(0),
        })
    }
}

pub(crate) struct ExportScrub {
    matcher: ExportMatcher,
    replacements: AtomicU64,
}

impl ExportScrub {
    pub(crate) fn text(&self, value: String) -> String {
        let observed = self.matcher.observe(value);
        let count = observed
            .detections()
            .entries()
            .iter()
            .map(|entry| entry.count as u64)
            .sum();
        self.replacements.fetch_add(count, Ordering::Relaxed);
        observed.into_inner()
    }

    pub(crate) fn is_unchanged(&self, value: &str) -> bool {
        self.matcher
            .observe(value.to_owned())
            .detections()
            .is_empty()
    }

    pub(crate) fn replacements(&self) -> u64 {
        self.replacements.load(Ordering::Relaxed)
    }

    pub(crate) fn json(&self, value: Value) -> Value {
        match value {
            Value::String(text) => Value::String(self.text(text)),
            Value::Array(items) => {
                Value::Array(items.into_iter().map(|item| self.json(item)).collect())
            }
            Value::Object(fields) => {
                let mut clean = Map::new();
                for (key, item) in fields {
                    let base = self.text(key);
                    let mut key = base.clone();
                    let mut suffix = 2;
                    while clean.contains_key(&key) {
                        key = format!("{base} ({suffix})");
                        suffix += 1;
                    }
                    clean.insert(key, self.json(item));
                }
                Value::Object(clean)
            }
            other => other,
        }
    }

    pub(crate) fn checked_json(&self, value: Value) -> Result<String, ExportError> {
        let clean = self.json(value);
        let rendered = serde_json::to_string_pretty(&clean).map_err(|_| ExportError::Scrub)?;
        self.check_rendered(rendered)
    }

    pub(crate) fn check_rendered(&self, rendered: String) -> Result<String, ExportError> {
        if self.is_unchanged(&rendered) {
            Ok(rendered)
        } else {
            Err(ExportError::Scrub)
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReceiptProjection {
    pub principal: PrincipalRef,
    pub method: ReceiptMethod,
    pub verified_at: i64,
    pub revocations: Vec<ReceiptRevocation>,
    pub leftovers: Vec<ReceiptLeftover>,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReceiptMethod {
    DeviceOwnerAuthentication,
    MacSecureEnclaveUserPresence,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReceiptRevocation {
    pub credential: cairn_common::identity::CredentialRef,
    pub revoked: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReceiptLeftover {
    pub locator: String,
    pub reason: String,
}

pub fn scrub_receipt(
    receipt: ReceiptProjection,
    known_sensitive: &[&[u8]],
) -> Result<String, ExportError> {
    let value = serde_json::to_value(receipt).map_err(|_| ExportError::Scrub)?;
    let mut seed = ExportScrubSeed::default();
    for secret in known_sensitive {
        seed.add_sensitive(secret).map_err(|_| ExportError::Scrub)?;
    }
    seed.finish()
        .map_err(|_| ExportError::Scrub)?
        .checked_json(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    #[test]
    fn historical_secret_and_digest_are_scrubbed_without_removing_provenance() {
        let secret = "fixture-ç\\n-secret-2049";
        let digest = format!("{:x}", Sha256::digest(secret));
        let mut seed = ExportScrubSeed::default();
        seed.add_sensitive(secret.as_bytes()).unwrap();
        let scrub = seed.finish().unwrap();
        let value = serde_json::json!({
            (secret): digest.to_ascii_uppercase(),
            (digest.as_str()): "second",
            "principal": { "id": "9a98e9d3fe9dd59c5bf40b844434a3db" }
        });
        let safe = scrub.checked_json(value).unwrap();
        let decoded: Value = serde_json::from_str(&safe).unwrap();
        let a = &decoded["[REDACTED]"];
        let b = &decoded["[REDACTED] (2)"];
        assert!((a == "second" && b == "[REDACTED]") || (b == "second" && a == "[REDACTED]"));
        assert_eq!(
            decoded["principal"]["id"],
            "9a98e9d3fe9dd59c5bf40b844434a3db"
        );
        assert!(!safe.contains(&digest));
        let receipt = scrub_receipt(
            ReceiptProjection {
                principal: PrincipalRef::Machine {
                    device_id: "owner-device".into(),
                },
                method: ReceiptMethod::DeviceOwnerAuthentication,
                verified_at: 42,
                revocations: Vec::new(),
                leftovers: vec![ReceiptLeftover {
                    locator: secret.into(),
                    reason: digest.clone(),
                }],
            },
            &[secret.as_bytes()],
        )
        .unwrap();
        let decoded: Value = serde_json::from_str(&receipt).unwrap();
        assert_eq!(decoded["verifiedAt"], 42);
        assert_eq!(decoded["leftovers"][0]["locator"], "[REDACTED]");
        assert_eq!(decoded["leftovers"][0]["reason"], "[REDACTED]");
        assert!(receipt.contains("owner-device"));
    }
}
