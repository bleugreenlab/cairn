//! The data key and the AEAD under it. The one home of XChaCha20-Poly1305 in
//! the workspace.

use base64::{engine::general_purpose::STANDARD, Engine};
use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use hkdf::Hkdf;
use rand::RngCore;
use sha2::Sha256;
use zeroize::Zeroizing;

const DEK_LEN: usize = 32;
const NONCE_LEN: usize = 24;

/// The data-encryption key: 32 random bytes, the only secret the platform
/// holds for the store.
///
/// No `Debug`, no `Display`, no `serde`. It zeroizes on drop, clones included.
#[derive(Clone)]
pub struct Dek(Zeroizing<[u8; DEK_LEN]>);

impl Dek {
    /// A fresh key from the operating system's random source.
    pub fn generate() -> Self {
        let mut bytes = Zeroizing::new([0u8; DEK_LEN]);
        rand::rngs::OsRng.fill_bytes(bytes.as_mut());
        Self(bytes)
    }

    /// The key as custody stores it: base64 text.
    pub(crate) fn to_text(&self) -> Zeroizing<String> {
        Zeroizing::new(STANDARD.encode(self.0.as_ref()))
    }

    pub(crate) fn from_text(text: &str) -> Option<Self> {
        let decoded = Zeroizing::new(STANDARD.decode(text.trim()).ok()?);
        if decoded.len() != DEK_LEN {
            return None;
        }
        let mut bytes = Zeroizing::new([0u8; DEK_LEN]);
        bytes.copy_from_slice(&decoded);
        Some(Self(bytes))
    }
}

/// The keys derived from one data key, and the non-secret id that names it.
pub(crate) struct Keys {
    value: Zeroizing<[u8; 32]>,
    manifest: Zeroizing<[u8; 32]>,
    pub key_id: String,
}

impl Keys {
    pub fn derive(dek: &Dek) -> Self {
        let hkdf = Hkdf::<Sha256>::new(None, dek.0.as_ref());
        let mut id = [0u8; 16];
        hkdf.expand(b"cairn-secret-store/v1/key-id", &mut id)
            .expect("16 bytes is a valid HKDF length");
        let key_id = format!("k_{}", hex::encode(id));
        let expand = |purpose: &str| {
            let mut key = Zeroizing::new([0u8; 32]);
            let info = format!("cairn-secret-store/v1/{purpose}/{key_id}");
            hkdf.expand(info.as_bytes(), key.as_mut())
                .expect("32 bytes is a valid HKDF length");
            key
        };
        Self {
            value: expand("value"),
            manifest: expand("manifest"),
            key_id,
        }
    }

    pub fn seal_value(&self, aad: &[u8], plaintext: &[u8]) -> String {
        seal(&self.value, aad, plaintext)
    }

    pub fn open_value(&self, aad: &[u8], sealed: &str) -> Option<Zeroizing<Vec<u8>>> {
        open(&self.value, aad, sealed)
    }

    /// A tag over `aad` alone: the AEAD of an empty message.
    pub fn manifest_tag(&self, aad: &[u8]) -> String {
        seal(&self.manifest, aad, b"")
    }

    pub fn manifest_matches(&self, aad: &[u8], tag: &str) -> bool {
        open(&self.manifest, aad, tag).is_some_and(|plaintext| plaintext.is_empty())
    }
}

fn cipher(key: &[u8; 32]) -> XChaCha20Poly1305 {
    XChaCha20Poly1305::new_from_slice(key).expect("a 32-byte key is valid")
}

fn seal(key: &[u8; 32], aad: &[u8], plaintext: &[u8]) -> String {
    let mut nonce = [0u8; NONCE_LEN];
    rand::rngs::OsRng.fill_bytes(&mut nonce);
    let ciphertext = cipher(key)
        .encrypt(
            XNonce::from_slice(&nonce),
            Payload {
                msg: plaintext,
                aad,
            },
        )
        .expect("XChaCha20-Poly1305 encryption does not fail for in-memory input");
    let mut out = Vec::with_capacity(NONCE_LEN + ciphertext.len());
    out.extend_from_slice(&nonce);
    out.extend_from_slice(&ciphertext);
    STANDARD.encode(out)
}

fn open(key: &[u8; 32], aad: &[u8], sealed: &str) -> Option<Zeroizing<Vec<u8>>> {
    let bytes = STANDARD.decode(sealed).ok()?;
    if bytes.len() < NONCE_LEN {
        return None;
    }
    let (nonce, ciphertext) = bytes.split_at(NONCE_LEN);
    cipher(key)
        .decrypt(
            XNonce::from_slice(nonce),
            Payload {
                msg: ciphertext,
                aad,
            },
        )
        .ok()
        .map(Zeroizing::new)
}
