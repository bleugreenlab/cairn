//! The wire contract between the desktop's Mac Secure Enclave signer and the
//! runner that verifies it (docs/security/mac-key-assertion.md).
//!
//! A Mac key is a P-256 and an ML-DSA-65 key pair generated together in this
//! Mac's Secure Enclave under `.userPresence`. Every signature the runner
//! accepts is a pair over [`assertion_message`], one from each half, both
//! required. Signatures and public keys are raw evidence here, never
//! verification: the runner checks them against the enrolled key.

use serde::{Deserialize, Serialize};

use crate::security_key::PublicKey;

/// The domain every Mac key signature opens with.
pub const ASSERTION_DOMAIN: &[u8] = b"cairn.mac_key_assertion.v1\0";
/// An uncompressed SEC1 (X9.63) P-256 public key.
pub const P256_PUBLIC_KEY_LEN: usize = 65;
pub const MLDSA65_PUBLIC_KEY_LEN: usize = 1952;
pub const MLDSA65_SIGNATURE_LEN: usize = 3309;
/// The bound on a DER ECDSA P-256 signature.
pub const P256_SIGNATURE_MAX_LEN: usize = 72;

/// The bytes both halves sign: [`ASSERTION_DOMAIN`], the key's registry id
/// and the ceremony id, each as a big-endian `u32` length and its bytes, then
/// the 32-byte client-data hash the runner issued for the ceremony. P-256
/// signs it as ECDSA over its SHA-256; ML-DSA-65 signs it whole, as pure
/// ML-DSA with the empty context, because the runner's verifier exposes no
/// context and the domain already separates it.
pub fn assertion_message(key_id: &str, ceremony_id: &str, client_data_hash: &[u8; 32]) -> Vec<u8> {
    let mut out =
        Vec::with_capacity(ASSERTION_DOMAIN.len() + 8 + key_id.len() + ceremony_id.len() + 32);
    out.extend_from_slice(ASSERTION_DOMAIN);
    for field in [key_id, ceremony_id] {
        let len = u32::try_from(field.len()).expect("registry and ceremony ids are short");
        out.extend_from_slice(&len.to_be_bytes());
        out.extend_from_slice(field.as_bytes());
    }
    out.extend_from_slice(client_data_hash);
    out
}

/// The P-256 half as the shared COSE decoder stores it, from CryptoKit's
/// `x963Representation`. Whether the point is on the curve is the
/// verifier's question, not this conversion's.
pub fn p256_from_x963(bytes: &[u8]) -> Option<PublicKey> {
    if bytes.len() != P256_PUBLIC_KEY_LEN || bytes[0] != 4 {
        return None;
    }
    Some(PublicKey::Es256 {
        x: bytes[1..33].try_into().ok()?,
        y: bytes[33..].try_into().ok()?,
    })
}

/// Both public halves, as the desktop read them from the freshly generated
/// Enclave keys.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublicKeys {
    /// `x963Representation`: 65 bytes.
    pub p256: Vec<u8>,
    /// `rawRepresentation`: 1952 bytes.
    pub mldsa65: Vec<u8>,
}

impl std::fmt::Debug for PublicKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PublicKeys").finish_non_exhaustive()
    }
}

/// One signature from each half over the same [`assertion_message`]. The
/// desktop returns both or neither.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Signatures {
    /// DER-encoded ECDSA.
    pub p256: Vec<u8>,
    pub mldsa65: Vec<u8>,
}

impl std::fmt::Debug for Signatures {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Signatures").finish_non_exhaustive()
    }
}

/// Runner to desktop: the ceremony one Mac key signature answers. `key_id`
/// is the enrolled key the runner bound the ceremony to; for an enrollment it
/// is the id the runner minted for the key about to be created.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Challenge {
    pub ceremony_id: String,
    pub key_id: String,
    pub client_data_hash: [u8; 32],
    pub expires_at_ms: i64,
}

impl Challenge {
    /// The bytes the desktop signs for this challenge.
    pub fn message(&self) -> Vec<u8> {
        assertion_message(&self.key_id, &self.ceremony_id, &self.client_data_hash)
    }
}

/// Desktop to runner: the signatures for one act ceremony.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Assertion {
    pub ceremony_id: String,
    pub key_id: String,
    pub signatures: Signatures,
}

/// Desktop to runner: a freshly generated key pair and its possession proof
/// over the enrollment challenge.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Enrollment {
    pub ceremony_id: String,
    pub key_id: String,
    pub public_keys: PublicKeys,
    pub signatures: Signatures,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_message_is_the_documented_layout() {
        let message = assertion_message("mk_1", "skc_22", &[0xab; 32]);
        let mut expected = b"cairn.mac_key_assertion.v1\0".to_vec();
        expected.extend_from_slice(&[0, 0, 0, 4]);
        expected.extend_from_slice(b"mk_1");
        expected.extend_from_slice(&[0, 0, 0, 6]);
        expected.extend_from_slice(b"skc_22");
        expected.extend_from_slice(&[0xab; 32]);
        assert_eq!(message, expected);
    }

    #[test]
    fn only_an_uncompressed_point_converts() {
        let mut x963 = vec![4];
        x963.extend_from_slice(&[1; 32]);
        x963.extend_from_slice(&[2; 32]);
        assert_eq!(
            p256_from_x963(&x963),
            Some(PublicKey::Es256 {
                x: [1; 32],
                y: [2; 32]
            })
        );
        x963[0] = 2;
        assert_eq!(p256_from_x963(&x963), None);
        assert_eq!(p256_from_x963(&x963[..64]), None);
    }
}
