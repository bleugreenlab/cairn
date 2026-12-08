//! HPKE (RFC 9180) base mode, single-shot, over the X-Wing KEM: hybrid key
//! agreement for sealing a message to a recipient's long-lived public key.
//!
//! - KEM: X-Wing (ML-KEM-768 + X25519, SHA3-256 combiner, draft-06), HPKE
//!   KEM id `0x647a`. X-Wing is HPKE's KEM directly: its 32-byte output is
//!   the HPKE `shared_secret`, its 1,120-byte ciphertext is `enc`.
//! - KDF: HKDF-SHA256. AEAD: ChaCha20-Poly1305.
//!
//! A recipient's private key is the 32-byte X-Wing seed. Decapsulation refuses
//! a ciphertext whose X25519 share is non-contributory (an all-zero shared
//! secret), which is what the TypeScript twin (`api/src/lib/pq/xwing-hpke.ts`,
//! on noble) does, so neither side opens what the other refuses.
//!
//! The relay's `sealed-v3` bodies (`cairn-core` `ingress::seal`) are the first
//! user; the companion protocol's `Sealed` frame reuses this module when built.

use chacha20poly1305::{
    aead::{Aead, KeyInit, Payload},
    ChaCha20Poly1305, Nonce,
};
use hkdf::Hkdf;
use sha2::{Digest, Sha256};
use x_wing::{
    Ciphertext, DecapsulationKey, DecapsulationKeyRejectNonContrib, Decapsulator, EncapsulationKey,
    KeyExport, TryDecapsulate,
};
use zeroize::{Zeroize, Zeroizing};

pub const XWING_KEM_ID: u16 = 0x647a;
pub const HKDF_SHA256_KDF_ID: u16 = 0x0001;
pub const CHACHA20POLY1305_AEAD_ID: u16 = 0x0003;

pub const SEED_BYTES: usize = 32;
pub const PUBLIC_KEY_BYTES: usize = x_wing::ENCAPSULATION_KEY_SIZE;
pub const ENC_BYTES: usize = x_wing::CIPHERTEXT_SIZE;
/// Encapsulation randomness: 32 bytes for ML-KEM, then 32 for X25519.
pub const ENCAPSULATION_RANDOMNESS_BYTES: usize = x_wing::ENCAPSULATION_RANDOMNESS_SIZE;
pub const KEY_ID_BYTES: usize = 8;
/// The ChaCha20-Poly1305 tag every ciphertext ends with.
pub const TAG_BYTES: usize = 16;

const MODE_BASE: u8 = 0x00;
const NK: usize = 32;
const NN: usize = 12;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum HpkeError {
    #[error("not a usable X-Wing public key")]
    InvalidPublicKey,
    #[error("the encapsulation is not {ENC_BYTES} bytes")]
    MalformedEnc,
    #[error("the encapsulation was refused")]
    Decapsulation,
    #[error("the ciphertext did not open")]
    Open,
}

/// `"HPKE" || kem_id || kdf_id || aead_id`, for HKDF-SHA256 and
/// ChaCha20-Poly1305.
fn suite_id(kem_id: u16) -> [u8; 10] {
    let mut id = *b"HPKE\0\0\0\0\0\0";
    id[4..6].copy_from_slice(&kem_id.to_be_bytes());
    id[6..8].copy_from_slice(&HKDF_SHA256_KDF_ID.to_be_bytes());
    id[8..10].copy_from_slice(&CHACHA20POLY1305_AEAD_ID.to_be_bytes());
    id
}

fn labeled_ikm(suite: &[u8], label: &[u8], ikm: &[u8]) -> Zeroizing<Vec<u8>> {
    Zeroizing::new([b"HPKE-v1".as_slice(), suite, label, ikm].concat())
}

fn labeled_expand<const L: usize>(
    prk: &Hkdf<Sha256>,
    suite: &[u8],
    label: &[u8],
    info: &[u8],
) -> [u8; L] {
    let length = u16::try_from(L).expect("an HPKE output length fits in two bytes");
    let labeled_info = [
        length.to_be_bytes().as_slice(),
        b"HPKE-v1",
        suite,
        label,
        info,
    ]
    .concat();
    let mut out = [0u8; L];
    prk.expand(&labeled_info, &mut out)
        .expect("key and nonce lengths are far below HKDF-SHA256's limit");
    out
}

/// The base-mode key schedule (RFC 9180 section 5.1, no PSK): the AEAD key and
/// base nonce. `kem_id` is a parameter only so RFC 9180 A.2 (DHKEM X25519, id
/// `0x0020`) can be checked with its shared secret injected; sealing always
/// uses [`XWING_KEM_ID`].
pub fn key_schedule_base(
    kem_id: u16,
    shared_secret: &[u8],
    info: &[u8],
) -> (Zeroizing<[u8; NK]>, [u8; NN]) {
    let suite = suite_id(kem_id);
    let (psk_id_hash, _) =
        Hkdf::<Sha256>::extract(Some(&[]), &labeled_ikm(&suite, b"psk_id_hash", &[]));
    let (info_hash, _) =
        Hkdf::<Sha256>::extract(Some(&[]), &labeled_ikm(&suite, b"info_hash", info));
    let context = [[MODE_BASE].as_slice(), &psk_id_hash, &info_hash].concat();
    let (_, secret) =
        Hkdf::<Sha256>::extract(Some(shared_secret), &labeled_ikm(&suite, b"secret", &[]));
    (
        Zeroizing::new(labeled_expand::<NK>(&secret, &suite, b"key", &context)),
        labeled_expand::<NN>(&secret, &suite, b"base_nonce", &context),
    )
}

/// Move the KEM's shared secret into memory that is wiped on drop, wiping the
/// original. Copying through a slice keeps this independent of whether the
/// crate's array type implements `Zeroize` itself.
fn wiped_on_drop(mut shared_secret: x_wing::SharedKey) -> Zeroizing<[u8; 32]> {
    let mut kept = Zeroizing::new([0u8; 32]);
    kept.copy_from_slice(&shared_secret);
    shared_secret.as_mut_slice().zeroize();
    kept
}

/// The X-Wing public key a 32-byte seed expands to.
pub fn public_key(seed: &[u8; SEED_BYTES]) -> [u8; PUBLIC_KEY_BYTES] {
    DecapsulationKey::from(*seed)
        .encapsulation_key()
        .to_bytes()
        .into()
}

/// A key id: the first eight bytes of SHA-256 of the public key.
pub fn key_id(public_key: &[u8]) -> [u8; KEY_ID_BYTES] {
    let digest = Sha256::digest(public_key);
    let mut id = [0u8; KEY_ID_BYTES];
    id.copy_from_slice(&digest[..KEY_ID_BYTES]);
    id
}

/// Seal `plaintext` to an X-Wing public key, returning `(enc, ciphertext)`.
/// `randomness` must be fresh uniform bytes for every seal; it is a parameter
/// so the shared fixtures can be reproduced.
pub fn seal_base(
    public_key: &[u8],
    info: &[u8],
    aad: &[u8],
    plaintext: &[u8],
    randomness: &[u8; ENCAPSULATION_RANDOMNESS_BYTES],
) -> Result<(Vec<u8>, Vec<u8>), HpkeError> {
    let recipient =
        EncapsulationKey::try_from(public_key).map_err(|_| HpkeError::InvalidPublicKey)?;
    let (enc, shared_secret) = recipient.encapsulate_deterministic(&(*randomness).into());
    let shared_secret = wiped_on_drop(shared_secret);
    let (key, base_nonce) = key_schedule_base(XWING_KEM_ID, shared_secret.as_slice(), info);
    let ciphertext = ChaCha20Poly1305::new(key.as_slice().into())
        .encrypt(
            Nonce::from_slice(&base_nonce),
            Payload {
                msg: plaintext,
                aad,
            },
        )
        .map_err(|_| HpkeError::Open)?;
    Ok((enc.to_vec(), ciphertext))
}

/// Open a [`seal_base`] result with the recipient's seed.
pub fn open_base(
    seed: &[u8; SEED_BYTES],
    enc: &[u8],
    info: &[u8],
    aad: &[u8],
    ciphertext: &[u8],
) -> Result<Vec<u8>, HpkeError> {
    let enc = Ciphertext::try_from(enc).map_err(|_| HpkeError::MalformedEnc)?;
    let shared_secret = wiped_on_drop(
        DecapsulationKeyRejectNonContrib::from(*seed)
            .try_decapsulate(&enc)
            .map_err(|_| HpkeError::Decapsulation)?,
    );
    let (key, base_nonce) = key_schedule_base(XWING_KEM_ID, shared_secret.as_slice(), info);
    ChaCha20Poly1305::new(key.as_slice().into())
        .decrypt(
            Nonce::from_slice(&base_nonce),
            Payload {
                msg: ciphertext,
                aad,
            },
        )
        .map_err(|_| HpkeError::Open)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    fn fixture(name: &str) -> Value {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../../fixtures/pq")
            .join(name);
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
    }

    fn bytes(value: &Value) -> Vec<u8> {
        hex::decode(value.as_str().unwrap()).unwrap()
    }

    #[test]
    fn x_wing_draft_vectors() {
        let vectors = fixture("xwing-draft-06.json");
        let vectors = vectors["vectors"].as_array().unwrap();
        assert!(!vectors.is_empty());
        for vector in vectors {
            let seed: [u8; SEED_BYTES] = bytes(&vector["seed"]).try_into().unwrap();
            let pk = public_key(&seed);
            assert_eq!(pk.as_slice(), bytes(&vector["pk"]));
            let eseed: [u8; ENCAPSULATION_RANDOMNESS_BYTES] =
                bytes(&vector["eseed"]).try_into().unwrap();
            let (ct, ss) = EncapsulationKey::try_from(pk.as_slice())
                .unwrap()
                .encapsulate_deterministic(&eseed.into());
            assert_eq!(ct.as_slice(), bytes(&vector["ct"]));
            assert_eq!(ss.as_slice(), bytes(&vector["ss"]));
            let decapsulated = DecapsulationKeyRejectNonContrib::from(seed)
                .try_decapsulate(&ct)
                .unwrap();
            assert_eq!(decapsulated, ss);
        }
    }

    #[test]
    fn rfc_9180_a2_key_schedule() {
        let a2 = fixture("hpke-rfc9180-a2.json");
        let kem_id = u16::try_from(a2["kem_id"].as_u64().unwrap()).unwrap();
        let (key, base_nonce) =
            key_schedule_base(kem_id, &bytes(&a2["shared_secret"]), &bytes(&a2["info"]));
        assert_eq!(key.as_slice(), bytes(&a2["key"]));
        assert_eq!(base_nonce.as_slice(), bytes(&a2["base_nonce"]));
        let encryption = &a2["encryption"];
        let ct = ChaCha20Poly1305::new(key.as_slice().into())
            .encrypt(
                Nonce::from_slice(&base_nonce),
                Payload {
                    msg: &bytes(&encryption["pt"]),
                    aad: &bytes(&encryption["aad"]),
                },
            )
            .unwrap();
        assert_eq!(ct, bytes(&encryption["ct"]));
    }

    #[test]
    fn round_trip_binds_info_and_aad() {
        let seed = [9u8; SEED_BYTES];
        let pk = public_key(&seed);
        let (enc, ct) = seal_base(&pk, b"cairn.test", b"aad", b"hello", &[3u8; 64]).unwrap();
        assert_eq!(enc.len(), ENC_BYTES);
        assert_eq!(ct.len(), 5 + TAG_BYTES);
        assert_eq!(
            open_base(&seed, &enc, b"cairn.test", b"aad", &ct).unwrap(),
            b"hello"
        );
        assert_eq!(
            open_base(&seed, &enc, b"cairn.other", b"aad", &ct),
            Err(HpkeError::Open)
        );
        assert_eq!(
            open_base(&seed, &enc, b"cairn.test", b"aae", &ct),
            Err(HpkeError::Open)
        );
        assert_eq!(
            open_base(&seed, &enc[1..], b"cairn.test", b"aad", &ct),
            Err(HpkeError::MalformedEnc)
        );
    }

    /// The shared must-refuse vectors: a ciphertext whose X25519 share is a
    /// low-order point yields an all-zero X25519 secret and is refused at
    /// decapsulation. The TypeScript side runs the same file.
    #[test]
    fn every_low_order_x25519_share_is_refused() {
        let base = &fixture("xwing-draft-06.json")["vectors"][0];
        let refuse = fixture("xwing-low-order-shares.json");
        let seed: [u8; SEED_BYTES] = bytes(&base["seed"]).try_into().unwrap();
        let ct = bytes(&base["ct"]);
        let offset = usize::try_from(refuse["x25519ShareOffset"].as_u64().unwrap()).unwrap();
        assert_eq!(offset, ENC_BYTES - 32);
        let unmodified = Ciphertext::try_from(ct.as_slice()).unwrap();
        assert!(DecapsulationKeyRejectNonContrib::from(seed)
            .try_decapsulate(&unmodified)
            .is_ok());
        let shares = refuse["shares"].as_array().unwrap();
        assert_eq!(shares.len(), 7);
        for share in shares {
            let mut enc = ct.clone();
            enc[offset..].copy_from_slice(&bytes(share));
            assert_eq!(
                open_base(&seed, &enc, b"i", b"a", &[0u8; TAG_BYTES]),
                Err(HpkeError::Decapsulation),
                "share {share}"
            );
        }
    }

    #[test]
    fn a_wrong_length_public_key_is_refused() {
        assert_eq!(
            seal_base(&[0u8; 32], b"i", b"a", b"m", &[5u8; 64]),
            Err(HpkeError::InvalidPublicKey)
        );
    }
}
