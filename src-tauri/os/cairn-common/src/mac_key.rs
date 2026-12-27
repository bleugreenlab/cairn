use serde::{Deserialize, Serialize};

use crate::security_key::PublicKey;

pub const ASSERTION_DOMAIN: &[u8] = b"cairn.mac_key_assertion.v1\0";
pub const P256_PUBLIC_KEY_LEN: usize = 65;
pub const MLDSA65_PUBLIC_KEY_LEN: usize = 1952;
pub const MLDSA65_SIGNATURE_LEN: usize = 3309;
pub const P256_SIGNATURE_MAX_LEN: usize = 72;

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

pub fn p256_from_x963(bytes: &[u8]) -> Option<PublicKey> {
    if bytes.len() != P256_PUBLIC_KEY_LEN || bytes[0] != 4 {
        return None;
    }
    Some(PublicKey::Es256 {
        x: bytes[1..33].try_into().ok()?,
        y: bytes[33..].try_into().ok()?,
    })
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublicKeys {
    pub p256: Vec<u8>,
    pub mldsa65: Vec<u8>,
}

impl std::fmt::Debug for PublicKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PublicKeys").finish_non_exhaustive()
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Signatures {
    pub p256: Vec<u8>,
    pub mldsa65: Vec<u8>,
}

impl std::fmt::Debug for Signatures {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Signatures").finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Challenge {
    pub ceremony_id: String,
    pub key_id: String,
    pub client_data_hash: [u8; 32],
    pub expires_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote: Option<crate::remote_approval::Shown>,
}

impl Challenge {
    pub fn message(&self) -> Vec<u8> {
        assertion_message(&self.key_id, &self.ceremony_id, &self.client_data_hash)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Assertion {
    pub ceremony_id: String,
    pub key_id: String,
    pub signatures: Signatures,
}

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
