//! ML-DSA-65 and Ed25519 signatures, through aws-lc-rs.
//!
//! aws-lc-rs signs and verifies pure ML-DSA with an **empty context string**
//! only; its API takes none. Every Cairn format that needs separation between
//! purposes carries it in the signed message's domain tag instead (see
//! [`super::keyset::Purpose::domain`]), which is the same separation FIPS 204's
//! context provides, since the context is itself prefix bytes of the message
//! ML-DSA signs.

use aws_lc_rs::signature::{self, KeyPair, UnparsedPublicKey, VerificationAlgorithm};
use zeroize::Zeroizing;

/// A signature algorithm a Cairn keyset can bind a key to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SigAlg {
    Ed25519,
    MlDsa65,
}

impl SigAlg {
    pub const ALL: [SigAlg; 2] = [SigAlg::Ed25519, SigAlg::MlDsa65];

    /// The name carried in a signature entry's `alg` field.
    pub const fn name(self) -> &'static str {
        match self {
            SigAlg::Ed25519 => "Ed25519",
            SigAlg::MlDsa65 => "ML-DSA-65",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|alg| alg.name() == name)
    }

    pub const fn public_key_len(self) -> usize {
        match self {
            SigAlg::Ed25519 => 32,
            SigAlg::MlDsa65 => 1952,
        }
    }

    pub const fn signature_len(self) -> usize {
        match self {
            SigAlg::Ed25519 => 64,
            SigAlg::MlDsa65 => 3309,
        }
    }

    fn verification(self) -> &'static dyn VerificationAlgorithm {
        match self {
            SigAlg::Ed25519 => &signature::ED25519,
            SigAlg::MlDsa65 => &signature::ML_DSA_65,
        }
    }
}

impl std::fmt::Display for SigAlg {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.name())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SigError {
    #[error("an {alg} public key is {expected} bytes, this one is {found}")]
    PublicKeyLength {
        alg: SigAlg,
        expected: usize,
        found: usize,
    },
    #[error("an {alg} signature is {expected} bytes, this one is {found}")]
    SignatureLength {
        alg: SigAlg,
        expected: usize,
        found: usize,
    },
    #[error("the {alg} signature does not verify")]
    Invalid { alg: SigAlg },
    #[error("a signing seed is {SEED_LEN} bytes, this one is {found}")]
    SeedLength { found: usize },
    #[error("the {alg} key could not be constructed from its seed")]
    KeyRejected { alg: SigAlg },
    #[error("the {alg} signing operation failed")]
    SignFailed { alg: SigAlg },
    #[error("the system random source failed")]
    Random,
}

/// Verify `signature` over `message` under a raw `public_key`.
pub fn verify(
    alg: SigAlg,
    public_key: &[u8],
    message: &[u8],
    signature: &[u8],
) -> Result<(), SigError> {
    if public_key.len() != alg.public_key_len() {
        return Err(SigError::PublicKeyLength {
            alg,
            expected: alg.public_key_len(),
            found: public_key.len(),
        });
    }
    if signature.len() != alg.signature_len() {
        return Err(SigError::SignatureLength {
            alg,
            expected: alg.signature_len(),
            found: signature.len(),
        });
    }
    UnparsedPublicKey::new(alg.verification(), public_key)
        .verify(message, signature)
        .map_err(|_| SigError::Invalid { alg })
}

/// Both algorithms derive their key pair from a 32-byte seed (FIPS 204's ξ for
/// ML-DSA, RFC 8032's secret key for Ed25519), so a secret key is stored as
/// its seed and nothing else.
pub const SEED_LEN: usize = 32;

/// A fresh signing seed from the system random source.
pub fn generate_seed() -> Result<Zeroizing<[u8; SEED_LEN]>, SigError> {
    let mut seed = Zeroizing::new([0_u8; SEED_LEN]);
    aws_lc_rs::rand::fill(seed.as_mut()).map_err(|_| SigError::Random)?;
    Ok(seed)
}

/// A private key able to sign, constructed from its seed.
pub struct SigningKey {
    inner: Inner,
}

enum Inner {
    Ed25519(signature::Ed25519KeyPair),
    MlDsa65(signature::PqdsaKeyPair),
}

impl SigningKey {
    pub fn from_seed(alg: SigAlg, seed: &[u8]) -> Result<Self, SigError> {
        if seed.len() != SEED_LEN {
            return Err(SigError::SeedLength { found: seed.len() });
        }
        let inner = match alg {
            SigAlg::Ed25519 => signature::Ed25519KeyPair::from_seed_unchecked(seed)
                .map(Inner::Ed25519)
                .map_err(|_| SigError::KeyRejected { alg })?,
            SigAlg::MlDsa65 => {
                signature::PqdsaKeyPair::from_seed(&signature::ML_DSA_65_SIGNING, seed)
                    .map(Inner::MlDsa65)
                    .map_err(|_| SigError::KeyRejected { alg })?
            }
        };
        Ok(Self { inner })
    }

    pub fn alg(&self) -> SigAlg {
        match self.inner {
            Inner::Ed25519(_) => SigAlg::Ed25519,
            Inner::MlDsa65(_) => SigAlg::MlDsa65,
        }
    }

    pub fn public_key(&self) -> Vec<u8> {
        match &self.inner {
            Inner::Ed25519(pair) => pair.public_key().as_ref().to_vec(),
            Inner::MlDsa65(pair) => pair.public_key().as_ref().to_vec(),
        }
    }

    /// Sign `message`. ML-DSA signing is hedged (randomized), so two
    /// signatures over one message differ and both verify.
    pub fn sign(&self, message: &[u8]) -> Result<Vec<u8>, SigError> {
        match &self.inner {
            Inner::Ed25519(pair) => Ok(pair.sign(message).as_ref().to_vec()),
            Inner::MlDsa65(pair) => {
                let alg = SigAlg::MlDsa65;
                let mut signature = vec![0_u8; alg.signature_len()];
                let written = pair
                    .sign(message, &mut signature)
                    .map_err(|_| SigError::SignFailed { alg })?;
                signature.truncate(written);
                Ok(signature)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `fixtures/pq/ml-dsa-65-acvp.json`: the FIPS 204 ACVP cases aws-lc-rs
    /// can express (key generation from a seed, and the pure external
    /// interface with an empty context).
    fn acvp() -> serde_json::Value {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../fixtures/pq/ml-dsa-65-acvp.json"
        );
        serde_json::from_str(&std::fs::read_to_string(path).expect("ACVP fixture"))
            .expect("ACVP fixture parses")
    }

    fn bytes(value: &serde_json::Value) -> Vec<u8> {
        hex::decode(value.as_str().expect("hex string")).expect("hex")
    }

    #[test]
    fn ml_dsa_65_key_generation_matches_fips_204_acvp() {
        let fixture = acvp();
        let tests = fixture["keyGen"]["tests"].as_array().expect("keyGen tests");
        assert!(!tests.is_empty());
        for case in tests {
            let key = SigningKey::from_seed(SigAlg::MlDsa65, &bytes(&case["seed"])).unwrap();
            assert_eq!(
                key.public_key(),
                bytes(&case["pk"]),
                "ACVP keyGen tcId {}",
                case["tcId"]
            );
        }
    }

    #[test]
    fn ml_dsa_65_verification_matches_fips_204_acvp() {
        let fixture = acvp();
        let accepted = fixture["sigGen"]["tests"].as_array().expect("sigGen tests");
        assert!(!accepted.is_empty());
        for case in accepted {
            verify(
                SigAlg::MlDsa65,
                &bytes(&case["pk"]),
                &bytes(&case["message"]),
                &bytes(&case["signature"]),
            )
            .unwrap_or_else(|error| panic!("ACVP sigGen tcId {}: {error}", case["tcId"]));
        }
        let judged = fixture["sigVer"]["tests"].as_array().expect("sigVer tests");
        assert!(!judged.is_empty());
        for case in judged {
            let verdict = verify(
                SigAlg::MlDsa65,
                &bytes(&case["pk"]),
                &bytes(&case["message"]),
                &bytes(&case["signature"]),
            );
            assert_eq!(
                verdict.is_ok(),
                case["testPassed"].as_bool().unwrap(),
                "ACVP sigVer tcId {} ({})",
                case["tcId"],
                case["reason"]
            );
        }
    }

    #[test]
    fn each_algorithm_round_trips_and_refuses_a_changed_message() {
        for alg in SigAlg::ALL {
            let seed = generate_seed().unwrap();
            let key = SigningKey::from_seed(alg, seed.as_ref()).unwrap();
            assert_eq!(key.alg(), alg);
            let public_key = key.public_key();
            assert_eq!(public_key.len(), alg.public_key_len());
            let signature = key.sign(b"cairn").unwrap();
            assert_eq!(signature.len(), alg.signature_len());
            verify(alg, &public_key, b"cairn", &signature).unwrap();
            assert_eq!(
                verify(alg, &public_key, b"cairm", &signature),
                Err(SigError::Invalid { alg })
            );
            // The same seed is the same key.
            let again = SigningKey::from_seed(alg, seed.as_ref()).unwrap();
            assert_eq!(again.public_key(), public_key);
        }
    }

    #[test]
    fn lengths_are_checked_before_any_parsing() {
        assert!(matches!(
            verify(SigAlg::MlDsa65, &[0; 32], b"m", &[0; 3309]),
            Err(SigError::PublicKeyLength { .. })
        ));
        assert!(matches!(
            verify(SigAlg::Ed25519, &[0; 32], b"m", &[0; 3309]),
            Err(SigError::SignatureLength { .. })
        ));
        assert!(matches!(
            SigningKey::from_seed(SigAlg::Ed25519, &[0; 31]),
            Err(SigError::SeedLength { found: 31 })
        ));
        assert_eq!(SigAlg::from_name("ML-DSA-65"), Some(SigAlg::MlDsa65));
        assert_eq!(SigAlg::from_name("ml-dsa-65"), None);
    }
}
