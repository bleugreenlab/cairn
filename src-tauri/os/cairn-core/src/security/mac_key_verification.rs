//! Cryptographic checks for a Mac Secure Enclave key's signature pair.
//! Success is not authority: the caller must atomically recheck enrolment,
//! scope and expiry and consume the single-use ceremony with the effect's
//! claim. There is no counter; that consumption is the replay defence.
//!
//! A verified pair shows possession of the enrolled key and a fresh signature
//! over the issued challenge. It does not show that the private keys live in
//! the Enclave or that `.userPresence` gates them: that is the enrolment
//! contract, accepted on trust on first use.

use cairn_common::mac_key::{self, Signatures, MLDSA65_PUBLIC_KEY_LEN, P256_SIGNATURE_MAX_LEN};
use cairn_common::pq::sig::{self, SigAlg};
use cairn_common::security_key::PublicKey;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Rejected {
    #[error("The signature names another Mac key than the one enrolled")]
    Key,
    #[error("The Mac key's P-256 signature is invalid")]
    P256,
    #[error("The Mac key's ML-DSA-65 signature is invalid")]
    MlDsa65,
}

/// The enrolled public halves of one Mac key.
pub struct EnrolledMacKey<'a> {
    pub key_id: &'a str,
    pub p256: &'a PublicKey,
    pub mldsa65: &'a [u8],
}

/// Verify both halves over the assertion message for `ceremony_id` and the
/// runner-issued `expected_hash`. `presented_key_id` is what the desktop
/// claims it signed with; it must be the enrolled key's.
pub fn verify(
    key: &EnrolledMacKey<'_>,
    presented_key_id: &str,
    ceremony_id: &str,
    expected_hash: &[u8; 32],
    signatures: &Signatures,
) -> Result<(), Rejected> {
    if presented_key_id != key.key_id {
        return Err(Rejected::Key);
    }
    let message = mac_key::assertion_message(key.key_id, ceremony_id, expected_hash);
    verify_p256(key.p256, &message, &signatures.p256)?;
    verify_mldsa65(key.mldsa65, &message, &signatures.mldsa65)
}

fn verify_p256(key: &PublicKey, message: &[u8], signature: &[u8]) -> Result<(), Rejected> {
    use p256::ecdsa::signature::Verifier;
    let PublicKey::Es256 { x, y } = key else {
        return Err(Rejected::P256);
    };
    if signature.len() > P256_SIGNATURE_MAX_LEN {
        return Err(Rejected::P256);
    }
    let mut sec1 = [0u8; 65];
    sec1[0] = 4;
    sec1[1..33].copy_from_slice(x);
    sec1[33..].copy_from_slice(y);
    let key = p256::ecdsa::VerifyingKey::from_sec1_bytes(&sec1).map_err(|_| Rejected::P256)?;
    let signature = p256::ecdsa::Signature::from_der(signature).map_err(|_| Rejected::P256)?;
    key.verify(message, &signature).map_err(|_| Rejected::P256)
}

fn verify_mldsa65(key: &[u8], message: &[u8], signature: &[u8]) -> Result<(), Rejected> {
    if key.len() != MLDSA65_PUBLIC_KEY_LEN {
        return Err(Rejected::MlDsa65);
    }
    sig::verify(SigAlg::MlDsa65, key, message, signature).map_err(|_| Rejected::MlDsa65)
}

/// Whether `p256` is a point on the curve, checked once at enrolment so a
/// key that could never verify is never stored.
pub fn valid_p256(p256: &PublicKey) -> bool {
    let PublicKey::Es256 { x, y } = p256 else {
        return false;
    };
    let mut sec1 = [0u8; 65];
    sec1[0] = 4;
    sec1[1..33].copy_from_slice(x);
    sec1[33..].copy_from_slice(y);
    p256::ecdsa::VerifyingKey::from_sec1_bytes(&sec1).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::mac_key::p256_from_x963;

    /// One real signing by CryptoKit's `SecureEnclave.P256.Signing` and
    /// `SecureEnclave.MLDSA65` keys, produced by `scripts/mac-key-spike.swift`.
    fn fixture() -> serde_json::Value {
        serde_json::from_str(include_str!("mac_key_cryptokit_fixture.json")).unwrap()
    }

    fn bytes(value: &serde_json::Value) -> Vec<u8> {
        hex::decode(value.as_str().unwrap()).unwrap()
    }

    /// CryptoKit's ML-DSA-65 signature is pure ML-DSA with the empty context
    /// (not HashML-DSA, not a context string), so aws-lc-rs verifies it, and
    /// its message is exactly the documented assertion layout.
    #[test]
    fn a_cryptokit_secure_enclave_signing_verifies_here() {
        let f = fixture();
        let key_id = f["keyId"].as_str().unwrap();
        let ceremony = f["ceremonyId"].as_str().unwrap();
        let hash: [u8; 32] = bytes(&f["clientDataHash"]).try_into().unwrap();
        assert_eq!(
            mac_key::assertion_message(key_id, ceremony, &hash),
            bytes(&f["message"])
        );
        let p256 = p256_from_x963(&bytes(&f["p256PublicKeyX963"])).unwrap();
        assert!(valid_p256(&p256));
        let mldsa65 = bytes(&f["mldsa65PublicKey"]);
        let key = EnrolledMacKey {
            key_id,
            p256: &p256,
            mldsa65: &mldsa65,
        };
        let signatures = Signatures {
            p256: bytes(&f["p256SignatureDer"]),
            mldsa65: bytes(&f["mldsa65Signature"]),
        };
        verify(&key, key_id, ceremony, &hash, &signatures).unwrap();

        // Every half is required, bound to the hash, ceremony and key.
        let mut forged = signatures.clone();
        forged.p256[10] ^= 1;
        assert_eq!(
            verify(&key, key_id, ceremony, &hash, &forged),
            Err(Rejected::P256)
        );
        let mut forged = signatures.clone();
        forged.mldsa65[10] ^= 1;
        assert_eq!(
            verify(&key, key_id, ceremony, &hash, &forged),
            Err(Rejected::MlDsa65)
        );
        for missing in [
            Signatures {
                p256: signatures.p256.clone(),
                mldsa65: Vec::new(),
            },
            Signatures {
                p256: Vec::new(),
                mldsa65: signatures.mldsa65.clone(),
            },
        ] {
            assert!(verify(&key, key_id, ceremony, &hash, &missing).is_err());
        }
        let mut other_hash = hash;
        other_hash[0] ^= 1;
        assert_eq!(
            verify(&key, key_id, ceremony, &other_hash, &signatures),
            Err(Rejected::P256)
        );
        assert_eq!(
            verify(
                &key,
                key_id,
                "skc_00000000000000000000000000000000",
                &hash,
                &signatures
            ),
            Err(Rejected::P256)
        );
        assert_eq!(
            verify(
                &key,
                "mk_ffffffffffffffffffffffffffffffff",
                ceremony,
                &hash,
                &signatures
            ),
            Err(Rejected::Key)
        );
        // The right signatures under another enrolled key are refused.
        let other = p256::ecdsa::SigningKey::from_slice(&[7; 32]).unwrap();
        let point = other.verifying_key().to_encoded_point(false);
        let other = p256_from_x963(point.as_bytes()).unwrap();
        let wrong_key = EnrolledMacKey {
            key_id,
            p256: &other,
            mldsa65: &mldsa65,
        };
        assert_eq!(
            verify(&wrong_key, key_id, ceremony, &hash, &signatures),
            Err(Rejected::P256)
        );
        let seed = sig::generate_seed().unwrap();
        let other_pq = sig::SigningKey::from_seed(SigAlg::MlDsa65, seed.as_ref())
            .unwrap()
            .public_key();
        let wrong_key = EnrolledMacKey {
            key_id,
            p256: &p256,
            mldsa65: &other_pq,
        };
        assert_eq!(
            verify(&wrong_key, key_id, ceremony, &hash, &signatures),
            Err(Rejected::MlDsa65)
        );
    }
}
