use sha2::{Digest, Sha256};

use crate::wire::PinnedKey;

const DOMAIN: &[u8] = b"cairn-box-setup-approval-keys-v1";

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ApprovalKeysRefused {
    #[error("There is no approval key")]
    Empty,
    #[error("An approval key is listed twice")]
    Duplicate,
}

fn frame(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend((bytes.len() as u64).to_be_bytes());
    out.extend(bytes);
}

fn encode(key: &PinnedKey) -> Vec<u8> {
    let mut out = Vec::new();
    match key {
        PinnedKey::Mac {
            key_id,
            p256,
            mldsa65,
        } => {
            frame(&mut out, b"mac");
            frame(&mut out, key_id.as_bytes());
            frame(&mut out, &p256.to_cose());
            frame(&mut out, mldsa65);
        }
        PinnedKey::SecurityKey { credential_id, key } => {
            frame(&mut out, b"security_key");
            frame(&mut out, credential_id);
            frame(&mut out, &key.to_cose());
        }
    }
    out
}

// WHY: the stick carries this, so whoever holds only the orchestrator's certificate key cannot choose the keys a box accepts approvals from. The order of the keys means nothing, so they are sorted.
pub fn approval_keys_digest(
    installation_id: &str,
    keys: &[PinnedKey],
) -> Result<[u8; 32], ApprovalKeysRefused> {
    if keys.is_empty() {
        return Err(ApprovalKeysRefused::Empty);
    }
    let mut encoded: Vec<_> = keys.iter().map(encode).collect();
    encoded.sort_unstable();
    if encoded.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(ApprovalKeysRefused::Duplicate);
    }
    let mut out = Vec::new();
    frame(&mut out, DOMAIN);
    frame(&mut out, installation_id.as_bytes());
    for key in &encoded {
        frame(&mut out, key);
    }
    Ok(Sha256::digest(&out).into())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use cairn_common::security_key::PublicKey;

    pub(crate) fn security_key(byte: u8) -> PinnedKey {
        PinnedKey::SecurityKey {
            credential_id: vec![byte; 32],
            key: PublicKey::Ed25519 { x: [byte; 32] },
        }
    }

    fn mac(key_id: &str, mldsa65: u8) -> PinnedKey {
        PinnedKey::Mac {
            key_id: key_id.into(),
            p256: PublicKey::Es256 {
                x: [3; 32],
                y: [4; 32],
            },
            mldsa65: vec![mldsa65; 1952],
        }
    }

    #[test]
    fn the_digest_covers_the_installation_and_every_part_of_every_key_but_not_their_order() {
        let digest = |keys: &[PinnedKey]| approval_keys_digest("installation", keys).unwrap();
        let both = [mac("mac-1", 1), security_key(1)];
        let reordered = [security_key(1), mac("mac-1", 1)];
        assert_eq!(digest(&both), digest(&reordered));

        let mut other_credential = security_key(1);
        if let PinnedKey::SecurityKey { credential_id, .. } = &mut other_credential {
            credential_id[0] = 2;
        }
        let different = [
            vec![mac("mac-1", 1)],
            vec![security_key(1)],
            vec![mac("mac-1", 1), security_key(2)],
            vec![mac("mac-2", 1), security_key(1)],
            vec![mac("mac-1", 2), security_key(1)],
            vec![mac("mac-1", 1), other_credential],
            vec![mac("mac-1", 1), security_key(1), security_key(2)],
        ];
        for keys in different {
            assert_ne!(digest(&keys), digest(&both));
        }
        assert_ne!(
            approval_keys_digest("another", &both).unwrap(),
            digest(&both)
        );
    }

    #[test]
    fn no_key_or_a_repeated_key_has_no_digest() {
        assert_eq!(
            approval_keys_digest("installation", &[]),
            Err(ApprovalKeysRefused::Empty)
        );
        assert_eq!(
            approval_keys_digest(
                "installation",
                &[security_key(1), mac("mac-1", 1), security_key(1)]
            ),
            Err(ApprovalKeysRefused::Duplicate)
        );
    }
}
