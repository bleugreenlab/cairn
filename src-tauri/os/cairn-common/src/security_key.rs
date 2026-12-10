//! Protected native-to-runner security-key data. These carriers must never be
//! returned to a webview, included in generic resources, or logged as JSON.

use serde::{Deserialize, Serialize};

/// The application's relying party, independent of the isolated hardware gate.
pub const RP_ID: &str = "approvals.cairn.computer";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeyAlgorithm {
    Es256,
    Ed25519,
}

/// Public coordinates extracted from a validated COSE enrollment key.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "algorithm", rename_all = "snake_case", deny_unknown_fields)]
pub enum PublicKey {
    Es256 { x: [u8; 32], y: [u8; 32] },
    Ed25519 { x: [u8; 32] },
}

impl PublicKey {
    pub fn algorithm(&self) -> KeyAlgorithm {
        match self {
            Self::Es256 { .. } => KeyAlgorithm::Es256,
            Self::Ed25519 { .. } => KeyAlgorithm::Ed25519,
        }
    }
}

impl std::fmt::Debug for PublicKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PublicKey")
            .field("algorithm", &self.algorithm())
            .finish_non_exhaustive()
    }
}

/// Protocol provenance is asserted by the strict native HID adapter, not signed
/// by the authenticator. The runner still rejects anything but CTAP2.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Protocol {
    Ctap2,
    Ctap1,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Attachment {
    CrossPlatform,
    Platform,
    Unknown,
}

/// Raw evidence, not verification. Length and flags are checked by the runner.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Assertion {
    pub credential_id: Vec<u8>,
    pub authenticator_data: Vec<u8>,
    pub signature: Vec<u8>,
    pub protocol: Protocol,
    pub attachment: Attachment,
}

impl std::fmt::Debug for Assertion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Assertion")
            .field("protocol", &self.protocol)
            .field("attachment", &self.attachment)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("Unsupported or malformed security-key COSE public key")]
pub struct InvalidPublicKey;

impl PublicKey {
    /// The canonical COSE_Key persisted after native enrollment. Only public
    /// coordinates are encoded; no private-key parameter is admitted.
    pub fn to_cose(&self) -> Vec<u8> {
        use serde_cbor::Value;
        let integer = Value::Integer;
        let mut fields = std::collections::BTreeMap::new();
        match self {
            Self::Es256 { x, y } => {
                fields.insert(integer(1), integer(2));
                fields.insert(integer(3), integer(-7));
                fields.insert(integer(-1), integer(1));
                fields.insert(integer(-2), Value::Bytes(x.to_vec()));
                fields.insert(integer(-3), Value::Bytes(y.to_vec()));
            }
            Self::Ed25519 { x } => {
                fields.insert(integer(1), integer(1));
                fields.insert(integer(3), integer(-8));
                fields.insert(integer(-1), integer(6));
                fields.insert(integer(-2), Value::Bytes(x.to_vec()));
            }
        }
        // This bounded map contains only integers and byte strings; its
        // serializer has no fallible user-provided implementation.
        serde_cbor::to_vec(&Value::Map(fields)).expect("bounded public COSE key")
    }

    /// Read only the canonical representation Cairn itself writes. The exact
    /// re-encoding check also refuses duplicate map keys and trailing data.
    pub fn from_cose(bytes: &[u8]) -> Result<Self, InvalidPublicKey> {
        use serde_cbor::Value;
        if bytes.len() > 128 {
            return Err(InvalidPublicKey);
        }
        let Value::Map(mut fields) = serde_cbor::from_slice(bytes).map_err(|_| InvalidPublicKey)?
        else {
            return Err(InvalidPublicKey);
        };
        fn number(
            fields: &mut std::collections::BTreeMap<Value, Value>,
            key: i128,
        ) -> Result<i128, InvalidPublicKey> {
            match fields.remove(&Value::Integer(key)) {
                Some(Value::Integer(value)) => Ok(value),
                _ => Err(InvalidPublicKey),
            }
        }
        fn coordinate(
            fields: &mut std::collections::BTreeMap<Value, Value>,
            key: i128,
        ) -> Result<[u8; 32], InvalidPublicKey> {
            match fields.remove(&Value::Integer(key)) {
                Some(Value::Bytes(value)) => value.try_into().map_err(|_| InvalidPublicKey),
                _ => Err(InvalidPublicKey),
            }
        }
        let kind = number(&mut fields, 1)?;
        let algorithm = number(&mut fields, 3)?;
        let curve = number(&mut fields, -1)?;
        let x = coordinate(&mut fields, -2)?;
        let key = match (kind, algorithm, curve) {
            (2, -7, 1) => Self::Es256 {
                x,
                y: coordinate(&mut fields, -3)?,
            },
            (1, -8, 6) => Self::Ed25519 { x },
            _ => return Err(InvalidPublicKey),
        };
        if !fields.is_empty() || key.to_cose() != bytes {
            return Err(InvalidPublicKey);
        }
        Ok(key)
    }
}

/// Runner to native: the makeCredential an enrollment issued. `exclude` holds
/// raw credential ids of the scope's active keys; it never leaves the native
/// transport.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegistrationChallenge {
    pub ceremony_id: String,
    pub client_data_hash: [u8; 32],
    pub user_handle: [u8; 16],
    pub exclude: Vec<Vec<u8>>,
    /// The one deadline for the whole enrollment, possession included.
    pub expires_at_ms: i64,
}

impl std::fmt::Debug for RegistrationChallenge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RegistrationChallenge")
            .field("ceremony_id", &self.ceremony_id)
            .field("excluded", &self.exclude.len())
            .field("expires_at_ms", &self.expires_at_ms)
            .finish_non_exhaustive()
    }
}

/// The attestation statement format a registration carried.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AttestationFormat {
    #[serde(rename = "none")]
    None,
    #[serde(rename = "packed")]
    Packed,
    #[serde(rename = "fido-u2f")]
    FidoU2f,
    #[serde(rename = "other")]
    Other,
}

/// Native to runner: a makeCredential result as the strict native transport
/// parsed it. Evidence, not verification: the runner rechecks every field it
/// can and establishes possession with a separate assertion before the key
/// authorizes anything. The attestation is captured, never verified.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Registration {
    pub credential_id: Vec<u8>,
    pub public_key: PublicKey,
    pub aaguid: [u8; 16],
    pub attestation_format: AttestationFormat,
    /// SHA-256 over the length-prefixed certificate chain, when one came.
    pub attestation_chain_sha256: Option<[u8; 32]>,
    pub rp_id_hash: [u8; 32],
    pub user_present: bool,
    pub user_verified: bool,
    pub counter: u32,
    pub protocol: Protocol,
    pub attachment: Attachment,
}

impl std::fmt::Debug for Registration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Registration")
            .field("public_key", &self.public_key)
            .field("attestation_format", &self.attestation_format)
            .field("protocol", &self.protocol)
            .field("attachment", &self.attachment)
            .finish_non_exhaustive()
    }
}

/// Runner to native: the possession assertion an enrollment requires before
/// its key becomes active. `credential_id` is the only allowed credential.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PossessionChallenge {
    pub ceremony_id: String,
    pub client_data_hash: [u8; 32],
    pub credential_id: Vec<u8>,
    /// The registration's deadline, unchanged.
    pub expires_at_ms: i64,
}

impl std::fmt::Debug for PossessionChallenge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PossessionChallenge")
            .field("ceremony_id", &self.ceremony_id)
            .field("expires_at_ms", &self.expires_at_ms)
            .finish_non_exhaustive()
    }
}

/// Runner to native: the one user-present assertion a verified act needs.
/// `client_data_hash` is the runner's hash of the act's domain-separated
/// encoding; the native side signs it as given and never computes one.
/// `allow_credentials` holds raw credential ids of the scope's active keys and
/// never leaves the native transport.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActChallenge {
    pub ceremony_id: String,
    pub client_data_hash: [u8; 32],
    pub allow_credentials: Vec<Vec<u8>>,
    pub expires_at_ms: i64,
}

impl std::fmt::Debug for ActChallenge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActChallenge")
            .field("ceremony_id", &self.ceremony_id)
            .field("allowed", &self.allow_credentials.len())
            .field("expires_at_ms", &self.expires_at_ms)
            .finish_non_exhaustive()
    }
}

/// Native to runner: the assertion answering an [`ActChallenge`], carried as
/// a verified act's `securityKey` argument beside the act's own arguments.
/// Evidence only; the runner verifies it against the hash it issued.
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ActAssertion {
    pub ceremony_id: String,
    pub assertion: Assertion,
}

impl std::fmt::Debug for ActAssertion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActAssertion")
            .field("ceremony_id", &self.ceremony_id)
            .field("assertion", &self.assertion)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_cose_has_only_the_expected_public_parameters() {
        for key in [
            PublicKey::Es256 {
                x: [1; 32],
                y: [2; 32],
            },
            PublicKey::Ed25519 { x: [3; 32] },
        ] {
            let bytes = key.to_cose();
            assert_eq!(PublicKey::from_cose(&bytes).unwrap(), key);
            for end in 0..bytes.len() {
                assert!(PublicKey::from_cose(&bytes[..end]).is_err());
            }
            let mut trailing = bytes.clone();
            trailing.push(0);
            assert!(PublicKey::from_cose(&trailing).is_err());
            let serde_cbor::Value::Map(mut fields) = serde_cbor::from_slice(&bytes).unwrap() else {
                unreachable!()
            };
            fields.insert(
                serde_cbor::Value::Integer(-4),
                serde_cbor::Value::Bytes(vec![7; 32]),
            );
            assert!(PublicKey::from_cose(&serde_cbor::to_vec(&fields).unwrap()).is_err());
        }
        assert!(PublicKey::from_cose(&[0; 129]).is_err());
    }
}
