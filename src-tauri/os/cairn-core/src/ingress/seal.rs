//! Opening relay bodies: every format the api has sealed an event in, and the
//! keys the install opens them with.
//!
//! - `sealed-v1`: base64 of `ephemeralPublicKey || crypto_box` to the
//!   channel's X25519 key, nonce `SHA-256(ephemeral || recipient)[0..24]`.
//!   No longer written; read until stored rows age out.
//! - `sealed-v2`: base64 of `0x02 || crypto_box_seal` to the X25519 key.
//! - `sealed-v3`: hybrid. HPKE base mode over X-Wing
//!   ([`cairn_common::pq::xwing_hpke`]) with `info = "cairn.relay.sealed-v3"`
//!   and the row's plaintext columns as AAD ([`relay_aad`]); base64 of
//!   `0x03 || key_id (8) || enc (1120) || ciphertext || tag`.
//!
//! A body sealed to a key this install does not hold is a
//! [`OpenError::KeyMismatch`]; anything else that fails is
//! [`OpenError::Malformed`]. For v3 the distinction is exact: the body names
//! its key's id, and the install looks it up in its [`SealingKeyset`]. The
//! api's twin is `api/src/ingress/seal.ts`, held to the same
//! `fixtures/pq/relay-sealed-v3.json`.

use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use cairn_common::pq::xwing_hpke::{self, ENC_BYTES, KEY_ID_BYTES, SEED_BYTES, TAG_BYTES};
use crypto_box::{aead::Aead, PublicKey, SalsaBox, SecretKey};
use rand::RngCore;
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

const SEALED_V2_VERSION: u8 = 0x02;
const SEALED_V3_VERSION: u8 = 0x03;
const SEALED_V3_INFO: &[u8] = b"cairn.relay.sealed-v3";

/// Why a sealed body did not open.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpenError {
    /// Sealed to a key this install does not hold.
    KeyMismatch,
    /// Damaged, tampered, or not the format it claims.
    Malformed(String),
}

fn decode(encrypted_b64: &str) -> Result<Vec<u8>, OpenError> {
    BASE64
        .decode(encrypted_b64)
        .map_err(|error| OpenError::Malformed(format!("Invalid base64: {error}")))
}

fn x25519_secret(secret_key_b64: &str) -> Result<SecretKey, OpenError> {
    let bytes =
        Zeroizing::new(BASE64.decode(secret_key_b64).map_err(|error| {
            OpenError::Malformed(format!("Invalid secret key base64: {error}"))
        })?);
    SecretKey::from_slice(&bytes)
        .map_err(|_| OpenError::Malformed("Invalid secret key format".into()))
}

fn utf8(opened: Vec<u8>) -> Result<String, OpenError> {
    String::from_utf8(opened)
        .map_err(|error| OpenError::Malformed(format!("Invalid UTF-8: {error}")))
}

/// Generate a new X25519 relay keypair: `(public_key_base64, secret_key_base64)`.
pub fn generate_keypair() -> (String, Zeroizing<String>) {
    let secret_key = SecretKey::generate(&mut crypto_box::aead::OsRng);
    let secret_bytes = Zeroizing::new(secret_key.to_bytes());
    (
        BASE64.encode(secret_key.public_key().as_bytes()),
        Zeroizing::new(BASE64.encode(secret_bytes.as_ref())),
    )
}

pub fn public_key_for_private(private_key_b64: &str) -> Result<String, String> {
    let secret = x25519_secret(private_key_b64).map_err(|_| "Invalid secret key".to_string())?;
    Ok(BASE64.encode(secret.public_key().as_bytes()))
}

/// Open a `sealed-v1` body with the X25519 secret key.
pub fn open_sealed_v1(encrypted_b64: &str, secret_key_b64: &str) -> Result<String, OpenError> {
    let encrypted = decode(encrypted_b64)?;
    let secret_key = x25519_secret(secret_key_b64)?;
    let Some((ephemeral, ciphertext)) = encrypted.split_first_chunk::<32>() else {
        return Err(OpenError::Malformed("Encrypted payload too short".into()));
    };
    let ephemeral = PublicKey::from(*ephemeral);
    let nonce: [u8; 24] = Sha256::new()
        .chain_update(ephemeral.as_bytes())
        .chain_update(secret_key.public_key().as_bytes())
        .finalize()[..24]
        .try_into()
        .expect("a SHA-256 digest is longer than a nonce");
    let opened = SalsaBox::new(&ephemeral, &secret_key)
        .decrypt((&nonce).into(), ciphertext)
        .map_err(|_| OpenError::KeyMismatch)?;
    utf8(opened)
}

/// Open a `sealed-v2` body with the X25519 secret key.
pub fn open_sealed_v2(encrypted_b64: &str, secret_key_b64: &str) -> Result<String, OpenError> {
    let encrypted = decode(encrypted_b64)?;
    let Some((&SEALED_V2_VERSION, sealed)) = encrypted.split_first() else {
        return Err(OpenError::Malformed(
            "Not a sealed-v2 body: the version byte is not 0x02".into(),
        ));
    };
    let opened = x25519_secret(secret_key_b64)?
        .unseal(sealed)
        .map_err(|_| OpenError::KeyMismatch)?;
    utf8(opened)
}

/// The `relay_events` columns a `sealed-v3` body is bound to. The channel id
/// is the install's own, never one the relay names: binding what the install
/// expects is what makes a row moved between channels fail to open.
#[derive(Debug, Clone, Copy)]
pub struct RelayAad<'a> {
    pub channel_id: &'a str,
    pub endpoint_id: Option<&'a str>,
    pub delivery_id: Option<&'a str>,
    pub event_type: &'a str,
}

/// Each field as a big-endian u32 byte length and its UTF-8 bytes, in the
/// order `channel_id, endpoint_id, delivery_id, event_type`; an absent
/// endpoint or delivery is empty.
pub fn relay_aad(aad: RelayAad<'_>) -> Vec<u8> {
    let mut out = Vec::new();
    for field in [
        aad.channel_id,
        aad.endpoint_id.unwrap_or(""),
        aad.delivery_id.unwrap_or(""),
        aad.event_type,
    ] {
        let length = u32::try_from(field.len()).expect("a relay column is far below 4 GiB");
        out.extend_from_slice(&length.to_be_bytes());
        out.extend_from_slice(field.as_bytes());
    }
    out
}

/// A fresh X-Wing seed, base64: the install's sealing private key.
pub fn generate_sealing_seed() -> Zeroizing<String> {
    let mut seed = Zeroizing::new([0u8; SEED_BYTES]);
    rand::rngs::OsRng.fill_bytes(seed.as_mut());
    Zeroizing::new(BASE64.encode(seed.as_ref()))
}

fn seed_bytes(seed_b64: &str) -> Option<Zeroizing<[u8; SEED_BYTES]>> {
    let decoded = Zeroizing::new(BASE64.decode(seed_b64).ok()?);
    Some(Zeroizing::new(decoded.as_slice().try_into().ok()?))
}

/// The base64 X-Wing public key a base64 seed expands to.
pub fn sealing_public_key(seed_b64: &str) -> Result<String, String> {
    let seed = seed_bytes(seed_b64).ok_or("Invalid sealing seed")?;
    Ok(BASE64.encode(xwing_hpke::public_key(&seed)))
}

/// The hex key id of a base64 X-Wing public key, as the api echoes it.
pub fn sealing_key_id_hex(public_key_b64: &str) -> Result<String, String> {
    let public_key = BASE64
        .decode(public_key_b64)
        .map_err(|error| format!("Invalid sealing key base64: {error}"))?;
    Ok(hex::encode(xwing_hpke::key_id(&public_key)))
}

/// The sealing keys an install holds, by key id: the registered key and a
/// pending one a registration left behind when the api accepted it but the
/// install did not record that. A body naming neither is a key mismatch.
#[derive(Default)]
pub struct SealingKeyset {
    keys: Vec<([u8; KEY_ID_BYTES], Zeroizing<[u8; SEED_BYTES]>)>,
}

impl std::fmt::Debug for SealingKeyset {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SealingKeyset")
            .field(
                "key_ids",
                &self
                    .keys
                    .iter()
                    .map(|(id, _)| hex::encode(id))
                    .collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl SealingKeyset {
    /// The keyset of these base64 seeds; one that does not decode is skipped.
    pub fn from_seeds<'a>(seeds: impl IntoIterator<Item = &'a str>) -> Self {
        let keys = seeds
            .into_iter()
            .filter_map(seed_bytes)
            .map(|seed| (xwing_hpke::key_id(&xwing_hpke::public_key(&seed)), seed))
            .collect();
        Self { keys }
    }

    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    fn seed(&self, key_id: &[u8]) -> Option<&[u8; SEED_BYTES]> {
        self.keys
            .iter()
            .find(|(id, _)| id.as_slice() == key_id)
            .map(|(_, seed)| &**seed)
    }
}

/// Open a `sealed-v3` body with whichever of the install's keys it names.
pub fn open_sealed_v3(
    encrypted_b64: &str,
    keyset: &SealingKeyset,
    aad: RelayAad<'_>,
) -> Result<String, OpenError> {
    let encrypted = decode(encrypted_b64)?;
    let header = 1 + KEY_ID_BYTES + ENC_BYTES;
    if encrypted.first() != Some(&SEALED_V3_VERSION) || encrypted.len() < header + TAG_BYTES {
        return Err(OpenError::Malformed(
            "Not a sealed-v3 body: wrong version byte or too short".into(),
        ));
    }
    let seed = keyset
        .seed(&encrypted[1..1 + KEY_ID_BYTES])
        .ok_or(OpenError::KeyMismatch)?;
    let opened = xwing_hpke::open_base(
        seed,
        &encrypted[1 + KEY_ID_BYTES..header],
        SEALED_V3_INFO,
        &relay_aad(aad),
        &encrypted[header..],
    )
    .map_err(|error| OpenError::Malformed(format!("the sealed-v3 body did not open: {error}")))?;
    utf8(opened)
}

/// Seal `plaintext` in the v1 format, so tests can feed the consumer real
/// ciphertext.
#[cfg(test)]
pub(crate) fn seal_v1_for_test(plaintext: &str, public_key_b64: &str) -> String {
    let recipient = PublicKey::from(
        <[u8; 32]>::try_from(BASE64.decode(public_key_b64).unwrap().as_slice()).unwrap(),
    );
    let ephemeral = SecretKey::generate(&mut crypto_box::aead::OsRng);
    let nonce: [u8; 24] = Sha256::new()
        .chain_update(ephemeral.public_key().as_bytes())
        .chain_update(recipient.as_bytes())
        .finalize()[..24]
        .try_into()
        .unwrap();
    let sealed = SalsaBox::new(&recipient, &ephemeral)
        .encrypt((&nonce).into(), plaintext.as_bytes())
        .unwrap();
    let mut out = ephemeral.public_key().as_bytes().to_vec();
    out.extend_from_slice(&sealed);
    BASE64.encode(out)
}

/// Seal `plaintext` in the v2 format the api writes.
#[cfg(test)]
pub(crate) fn seal_v2_for_test(plaintext: &str, public_key_b64: &str) -> String {
    let recipient = PublicKey::from(
        <[u8; 32]>::try_from(BASE64.decode(public_key_b64).unwrap().as_slice()).unwrap(),
    );
    let sealed = recipient
        .seal(&mut crypto_box::aead::OsRng, plaintext.as_bytes())
        .unwrap();
    let mut out = vec![SEALED_V2_VERSION];
    out.extend_from_slice(&sealed);
    BASE64.encode(out)
}

/// Seal `plaintext` in the v3 format the api writes: the runner's test
/// producer, and the source of the `rust` interop vector.
#[cfg(test)]
pub(crate) fn seal_v3_for_test(
    plaintext: &str,
    sealing_public_key_b64: &str,
    aad: RelayAad<'_>,
    randomness: &[u8; xwing_hpke::ENCAPSULATION_RANDOMNESS_BYTES],
) -> String {
    let public_key = BASE64.decode(sealing_public_key_b64).unwrap();
    let (enc, ciphertext) = xwing_hpke::seal_base(
        &public_key,
        SEALED_V3_INFO,
        &relay_aad(aad),
        plaintext.as_bytes(),
        randomness,
    )
    .unwrap();
    let mut out = vec![SEALED_V3_VERSION];
    out.extend_from_slice(&xwing_hpke::key_id(&public_key));
    out.extend_from_slice(&enc);
    out.extend_from_slice(&ciphertext);
    BASE64.encode(out)
}

/// A fresh random-randomness v3 seal, for tests that need no fixed bytes.
#[cfg(test)]
pub(crate) fn seal_v3_random_for_test(
    plaintext: &str,
    sealing_public_key_b64: &str,
    aad: RelayAad<'_>,
) -> String {
    let mut randomness = [0u8; xwing_hpke::ENCAPSULATION_RANDOMNESS_BYTES];
    rand::rngs::OsRng.fill_bytes(&mut randomness);
    seal_v3_for_test(plaintext, sealing_public_key_b64, aad, &randomness)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    fn legacy_fixture(name: &str) -> Value {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures")
            .join(name);
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
    }

    fn v3_fixture() -> Value {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../../fixtures/pq/relay-sealed-v3.json");
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
    }

    fn wire_aad(aad: &Value) -> RelayAad<'_> {
        RelayAad {
            channel_id: aad["channel_id"].as_str().unwrap(),
            endpoint_id: aad["endpoint_id"].as_str(),
            delivery_id: aad["delivery_id"].as_str(),
            event_type: aad["event_type"].as_str().unwrap(),
        }
    }

    fn fixture_keyset(fixture: &Value) -> SealingKeyset {
        let seed = hex::decode(fixture["recipientSeed"].as_str().unwrap()).unwrap();
        SealingKeyset::from_seeds([BASE64.encode(seed).as_str()])
    }

    #[test]
    fn v1_rejects_short_ciphertext() {
        let secret_key = BASE64.encode([0u8; 32]);
        assert!(matches!(
            open_sealed_v1(&BASE64.encode([1, 2, 3, 4]), &secret_key),
            Err(OpenError::Malformed(_))
        ));
    }

    #[test]
    fn the_v1_and_v2_fixtures_still_open_with_one_install_key() {
        let v1 = legacy_fixture("relay-sealed-box.json");
        let v2 = legacy_fixture("relay-sealed-box-v2.json");
        assert_eq!(v1["recipientSecretKey"], v2["recipientSecretKey"]);
        let key = v1["recipientSecretKey"].as_str().unwrap();
        assert_eq!(
            open_sealed_v1(v1["ciphertext"].as_str().unwrap(), key).unwrap(),
            v1["plaintext"].as_str().unwrap()
        );
        assert_eq!(
            open_sealed_v2(v2["ciphertext"].as_str().unwrap(), key).unwrap(),
            v2["plaintext"].as_str().unwrap()
        );
        assert!(open_sealed_v2(v1["ciphertext"].as_str().unwrap(), key).is_err());
        assert!(open_sealed_v1(v2["ciphertext"].as_str().unwrap(), key).is_err());
    }

    #[test]
    fn a_v1_or_v2_body_for_another_key_is_a_key_mismatch() {
        let (public_key, _) = generate_keypair();
        let (_, other_secret) = generate_keypair();
        assert_eq!(
            open_sealed_v2(&seal_v2_for_test("{}", &public_key), &other_secret),
            Err(OpenError::KeyMismatch)
        );
        assert_eq!(
            open_sealed_v1(&seal_v1_for_test("{}", &public_key), &other_secret),
            Err(OpenError::KeyMismatch)
        );
    }

    /// The api seals with noble, the runner opens with RustCrypto.
    #[test]
    fn opens_the_typescript_sealed_v3_vector() {
        let fixture = v3_fixture();
        let vector = &fixture["typescript"];
        assert_eq!(
            open_sealed_v3(
                vector["ciphertext"].as_str().unwrap(),
                &fixture_keyset(&fixture),
                wire_aad(&vector["aad"]),
            )
            .unwrap(),
            vector["plaintext"].as_str().unwrap()
        );
    }

    /// The `rust` vector is this producer's own output: its deterministic seal
    /// of the vector's inputs is exactly the committed body, which
    /// `api/src/ingress/seal.test.ts` opens with `openV3`.
    #[test]
    fn the_rust_sealed_v3_vector_is_this_producers_output() {
        let fixture = v3_fixture();
        let seed = hex::decode(fixture["recipientSeed"].as_str().unwrap()).unwrap();
        let public_key = sealing_public_key(&BASE64.encode(&seed)).unwrap();
        assert_eq!(public_key, fixture["recipientPublicKey"].as_str().unwrap());
        assert_eq!(
            hex::encode(xwing_hpke::key_id(&BASE64.decode(&public_key).unwrap())),
            fixture["keyId"].as_str().unwrap()
        );
        let vector = &fixture["rust"];
        let randomness: [u8; 64] = hex::decode(vector["encapsulationRandomness"].as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap();
        let sealed = seal_v3_for_test(
            vector["plaintext"].as_str().unwrap(),
            &public_key,
            wire_aad(&vector["aad"]),
            &randomness,
        );
        assert_eq!(sealed, vector["ciphertext"].as_str().unwrap(), "{sealed}");
    }

    #[test]
    fn tampering_with_any_aad_column_fails_to_open() {
        let fixture = v3_fixture();
        let vector = &fixture["typescript"];
        let keyset = fixture_keyset(&fixture);
        let body = vector["ciphertext"].as_str().unwrap();
        let aad = wire_aad(&vector["aad"]);
        for tampered in [
            RelayAad {
                channel_id: "ch-other",
                ..aad
            },
            RelayAad {
                endpoint_id: Some("src_other"),
                ..aad
            },
            RelayAad {
                endpoint_id: None,
                ..aad
            },
            RelayAad {
                delivery_id: Some("delivery-other"),
                ..aad
            },
            RelayAad {
                event_type: "push",
                ..aad
            },
        ] {
            assert!(
                matches!(
                    open_sealed_v3(body, &keyset, tampered),
                    Err(OpenError::Malformed(_))
                ),
                "{tampered:?}"
            );
        }
    }

    #[test]
    fn a_v3_body_naming_another_key_is_a_key_mismatch_and_a_pending_key_opens() {
        let fixture = v3_fixture();
        let vector = &fixture["typescript"];
        let body = vector["ciphertext"].as_str().unwrap();
        let aad = wire_aad(&vector["aad"]);
        let other = generate_sealing_seed();
        assert_eq!(
            open_sealed_v3(body, &SealingKeyset::from_seeds([other.as_str()]), aad),
            Err(OpenError::KeyMismatch)
        );
        let seed = BASE64.encode(hex::decode(fixture["recipientSeed"].as_str().unwrap()).unwrap());
        let both = SealingKeyset::from_seeds([other.as_str(), seed.as_str()]);
        assert!(open_sealed_v3(body, &both, aad).is_ok());
    }

    #[test]
    fn a_damaged_v3_body_with_the_right_key_id_is_malformed_not_a_mismatch() {
        let fixture = v3_fixture();
        let vector = &fixture["typescript"];
        let mut body = BASE64
            .decode(vector["ciphertext"].as_str().unwrap())
            .unwrap();
        *body.last_mut().unwrap() ^= 1;
        assert!(matches!(
            open_sealed_v3(
                &BASE64.encode(body),
                &fixture_keyset(&fixture),
                wire_aad(&vector["aad"])
            ),
            Err(OpenError::Malformed(_))
        ));
    }
}
