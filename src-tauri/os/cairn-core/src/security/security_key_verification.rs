//! Cryptographic checks for native CTAP2 evidence. Success is not authority:
//! the caller must atomically recheck enrollment, scope, expiry, counter and
//! projection and consume the single-use ceremony with the effect's claim.

use cairn_common::security_key::{Assertion, Attachment, KeyAlgorithm, Protocol, PublicKey, RP_ID};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Rejected {
    #[error("The security key did not use the required native CTAP2 transport")]
    Transport,
    #[error("The assertion does not match the enrolled credential")]
    Credential,
    #[error("The assertion has unsupported authenticator data")]
    AuthenticatorData,
    #[error("The assertion names another relying party")]
    RelyingParty,
    #[error("The security key did not report user presence")]
    Presence,
    #[error("The assertion algorithm does not match the enrolled key")]
    Algorithm,
    #[error("The security-key signature is invalid")]
    Signature,
    #[error("The security-key signature counter did not advance")]
    Counter,
}

/// Candidate checked outside a database transaction. Its counter is deliberately
/// not committed here: concurrent completions must arbitrate in storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckedAssertion {
    counter: u32,
    user_verified: bool,
    algorithm: KeyAlgorithm,
}

impl CheckedAssertion {
    pub fn counter(self) -> u32 {
        self.counter
    }

    pub fn user_verified(self) -> bool {
        self.user_verified
    }

    pub fn algorithm(self) -> KeyAlgorithm {
        self.algorithm
    }
}

/// Zero means the authenticator provides no counter. It never lowers a stored
/// high-water mark. Increasing jumps are valid because internal credential
/// filtering and other relying parties may also advance a shared counter.
pub fn check_counter(stored: u32, presented: u32) -> Result<(), Rejected> {
    if presented != 0 && presented <= stored {
        return Err(Rejected::Counter);
    }
    Ok(())
}

/// `expected_hash` comes only from the runner's issued ceremony. There is no
/// client-supplied hash or "verified" flag to trust, and no browser origin claim.
pub fn verify(
    credential_id: &[u8],
    key: &PublicKey,
    enrolled_algorithm: KeyAlgorithm,
    expected_hash: &[u8; 32],
    assertion: &Assertion,
) -> Result<CheckedAssertion, Rejected> {
    if assertion.protocol != Protocol::Ctap2 || assertion.attachment != Attachment::CrossPlatform {
        return Err(Rejected::Transport);
    }
    if credential_id.is_empty()
        || credential_id.len() > 1023
        || assertion.credential_id != credential_id
    {
        return Err(Rejected::Credential);
    }
    if key.algorithm() != enrolled_algorithm {
        return Err(Rejected::Algorithm);
    }
    // No attested data or extensions are requested for an assertion. Refuse
    // their flags even if a truncated response happens to have 37 bytes.
    let data: &[u8; 37] = assertion
        .authenticator_data
        .as_slice()
        .try_into()
        .map_err(|_| Rejected::AuthenticatorData)?;
    if data[32] & (0x40 | 0x80) != 0 {
        return Err(Rejected::AuthenticatorData);
    }
    if data[..32] != Sha256::digest(RP_ID.as_bytes())[..] {
        return Err(Rejected::RelyingParty);
    }
    if data[32] & 0x01 == 0 {
        return Err(Rejected::Presence);
    }
    let mut message = [0u8; 69];
    message[..37].copy_from_slice(data);
    message[37..].copy_from_slice(expected_hash);
    match key {
        PublicKey::Es256 { x, y } => {
            use p256::ecdsa::signature::Verifier;
            let mut sec1 = [0u8; 65];
            sec1[0] = 4;
            sec1[1..33].copy_from_slice(x);
            sec1[33..].copy_from_slice(y);
            let key = p256::ecdsa::VerifyingKey::from_sec1_bytes(&sec1)
                .map_err(|_| Rejected::Signature)?;
            let signature = p256::ecdsa::Signature::from_der(&assertion.signature)
                .map_err(|_| Rejected::Signature)?;
            key.verify(&message, &signature)
                .map_err(|_| Rejected::Signature)?;
        }
        PublicKey::Ed25519 { x } => {
            let key =
                ed25519_dalek::VerifyingKey::from_bytes(x).map_err(|_| Rejected::Signature)?;
            let signature = ed25519_dalek::Signature::from_slice(&assertion.signature)
                .map_err(|_| Rejected::Signature)?;
            key.verify_strict(&message, &signature)
                .map_err(|_| Rejected::Signature)?;
        }
    }
    Ok(CheckedAssertion {
        counter: u32::from_be_bytes(data[33..37].try_into().expect("fixed counter slice")),
        user_verified: data[32] & 0x04 != 0,
        algorithm: enrolled_algorithm,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assertion() -> Assertion {
        let mut data = Sha256::digest(RP_ID.as_bytes()).to_vec();
        data.push(0x01);
        data.extend_from_slice(&17u32.to_be_bytes());
        Assertion {
            credential_id: vec![0x55; 32],
            authenticator_data: data,
            signature: Vec::new(),
            protocol: Protocol::Ctap2,
            attachment: Attachment::CrossPlatform,
        }
    }

    #[test]
    fn real_signatures_bind_the_issued_hash_and_enforce_assertion_boundaries() {
        use p256::ecdsa::signature::Signer;
        let es = p256::ecdsa::SigningKey::from_slice(&[7; 32]).unwrap();
        let point = es.verifying_key().to_encoded_point(false);
        let ed = ed25519_dalek::SigningKey::from_bytes(&[9; 32]);
        let hash = [0x42; 32];
        for key in [
            PublicKey::Es256 {
                x: point.x().unwrap().as_slice().try_into().unwrap(),
                y: point.y().unwrap().as_slice().try_into().unwrap(),
            },
            PublicKey::Ed25519 {
                x: ed.verifying_key().to_bytes(),
            },
        ] {
            let sign = |a: &mut Assertion, signed_hash: &[u8; 32]| {
                let mut message = a.authenticator_data.clone();
                message.extend_from_slice(signed_hash);
                a.signature = match key {
                    PublicKey::Es256 { .. } => {
                        let signature: p256::ecdsa::Signature = es.sign(&message);
                        signature.to_der().as_bytes().to_vec()
                    }
                    PublicKey::Ed25519 { .. } => ed25519_dalek::Signer::sign(&ed, &message)
                        .to_bytes()
                        .to_vec(),
                };
            };
            let mut valid = assertion();
            sign(&mut valid, &hash);
            let check =
                |a: &Assertion| verify(&valid.credential_id, &key, key.algorithm(), &hash, a);
            let checked = check(&valid).unwrap();
            assert_eq!(checked.counter(), 17);
            assert!(!checked.user_verified());
            assert_eq!(checked.algorithm(), key.algorithm());

            for wrong_hash in [[0; 32], Sha256::digest(b"").into(), [0x43; 32]] {
                let mut wrong = valid.clone();
                sign(&mut wrong, &wrong_hash);
                assert_eq!(check(&wrong), Err(Rejected::Signature));
            }
            let mut wrong = valid.clone();
            wrong.credential_id[0] ^= 1;
            assert_eq!(check(&wrong), Err(Rejected::Credential));
            for protocol in [Protocol::Ctap1, Protocol::Unknown] {
                wrong = valid.clone();
                wrong.protocol = protocol;
                assert_eq!(check(&wrong), Err(Rejected::Transport));
            }
            for attachment in [Attachment::Platform, Attachment::Unknown] {
                wrong = valid.clone();
                wrong.attachment = attachment;
                assert_eq!(check(&wrong), Err(Rejected::Transport));
            }
            for flag in [0x40, 0x80, 0xc0] {
                wrong = valid.clone();
                wrong.authenticator_data[32] |= flag;
                sign(&mut wrong, &hash);
                assert_eq!(check(&wrong), Err(Rejected::AuthenticatorData));
            }
            wrong = valid.clone();
            wrong.authenticator_data[32] = 0;
            sign(&mut wrong, &hash);
            assert_eq!(check(&wrong), Err(Rejected::Presence));
            wrong = valid.clone();
            wrong.authenticator_data[0] ^= 1;
            sign(&mut wrong, &hash);
            assert_eq!(check(&wrong), Err(Rejected::RelyingParty));
            wrong = valid.clone();
            wrong.authenticator_data.push(0);
            assert_eq!(check(&wrong), Err(Rejected::AuthenticatorData));
            wrong = valid.clone();
            wrong.signature.clear();
            assert_eq!(check(&wrong), Err(Rejected::Signature));
            wrong = valid.clone();
            wrong.authenticator_data[32] |= 0x04;
            sign(&mut wrong, &hash);
            assert!(check(&wrong).unwrap().user_verified());
            let other = match key.algorithm() {
                KeyAlgorithm::Es256 => KeyAlgorithm::Ed25519,
                KeyAlgorithm::Ed25519 => KeyAlgorithm::Es256,
            };
            assert_eq!(
                verify(&valid.credential_id, &key, other, &hash, &valid),
                Err(Rejected::Algorithm)
            );
        }
        for (stored, presented, accepted) in [
            (0, 0, true),
            (17, 0, true),
            (17, 1, false),
            (17, 17, false),
            (17, 21, true),
        ] {
            assert_eq!(check_counter(stored, presented).is_ok(), accepted);
        }
    }
}
