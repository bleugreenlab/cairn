use base64::{engine::general_purpose::STANDARD, Engine};
use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use hkdf::Hkdf;
use rand::RngCore;
use sha2::Sha256;
use zeroize::Zeroizing;

use crate::escrow::{EscrowKind, IssuedBy};

pub(crate) const DEK_LEN: usize = 32;
const NONCE_LEN: usize = 24;

// WHY: no Debug, Display or serde on the data key.
#[derive(Clone)]
pub struct Dek(Zeroizing<[u8; DEK_LEN]>);

impl Dek {
    pub fn generate() -> Self {
        let mut bytes = Zeroizing::new([0u8; DEK_LEN]);
        rand::rngs::OsRng.fill_bytes(bytes.as_mut());
        Self(bytes)
    }

    pub(crate) fn to_text(&self) -> Zeroizing<String> {
        Zeroizing::new(STANDARD.encode(self.0.as_ref()))
    }

    pub(crate) fn from_text(text: &str) -> Option<Self> {
        let decoded = Zeroizing::new(STANDARD.decode(text.trim()).ok()?);
        Self::from_bytes(&decoded)
    }

    pub(crate) fn from_bytes(bytes: &[u8]) -> Option<Self> {
        if bytes.len() != DEK_LEN {
            return None;
        }
        let mut key = Zeroizing::new([0u8; DEK_LEN]);
        key.copy_from_slice(bytes);
        Some(Self(key))
    }

    pub(crate) fn bytes(&self) -> &[u8; DEK_LEN] {
        &self.0
    }
}

pub(crate) struct Keys {
    dek: Dek,
    value: Zeroizing<[u8; 32]>,
    manifest: Zeroizing<[u8; 32]>,
    escrow_meta: Zeroizing<[u8; 32]>,
    backup_envelope: Zeroizing<[u8; 32]>,
    box_setup: Zeroizing<[u8; 32]>,
    never_started: Zeroizing<[u8; 32]>,
    pub key_id: String,
}

impl Keys {
    pub fn derive(dek: &Dek) -> Self {
        let hkdf = Hkdf::<Sha256>::new(None, dek.0.as_ref());
        let mut id = [0u8; 16];
        hkdf.expand(b"cairn-secret-store/v1/key-id", &mut id)
            .expect("16 bytes is a valid HKDF length");
        let key_id = format!("k_{}", hex::encode(id));
        let expand = |info: String| {
            let mut key = Zeroizing::new([0u8; 32]);
            hkdf.expand(info.as_bytes(), key.as_mut())
                .expect("32 bytes is a valid HKDF length");
            key
        };
        Self {
            dek: dek.clone(),
            value: expand(format!("cairn-secret-store/v1/value/{key_id}")),
            manifest: expand(format!("cairn-secret-store/v1/manifest/{key_id}")),
            escrow_meta: expand(format!("cairn-secret-store/v2/escrow-meta/{key_id}")),
            backup_envelope: expand(format!("cairn-secret-store/backup-envelope/v1/{key_id}")),
            box_setup: expand(format!("cairn-secret-store/box-setup/v1/{key_id}")),
            never_started: expand(format!(
                "cairn-secret-store/installation-move-never-started/v1/{key_id}"
            )),
            key_id,
        }
    }

    pub fn dek(&self) -> &Dek {
        &self.dek
    }

    pub fn seal_value(&self, aad: &[u8], plaintext: &[u8]) -> String {
        seal(&self.value, aad, plaintext)
    }

    pub fn open_value(&self, aad: &[u8], sealed: &str) -> Option<Zeroizing<Vec<u8>>> {
        open(&self.value, aad, sealed)
    }

    pub fn seal_backup_envelope(&self, aad: &[u8], plaintext: &[u8]) -> String {
        seal(&self.backup_envelope, aad, plaintext)
    }

    pub fn open_backup_envelope(&self, aad: &[u8], sealed: &str) -> Option<Zeroizing<Vec<u8>>> {
        open(&self.backup_envelope, aad, sealed)
    }

    pub fn seal_box_setup(&self, plaintext: &[u8]) -> String {
        seal(&self.box_setup, self.key_id.as_bytes(), plaintext)
    }

    pub fn open_box_setup(&self, sealed: &str) -> Option<Zeroizing<Vec<u8>>> {
        open(&self.box_setup, self.key_id.as_bytes(), sealed)
    }

    pub fn manifest_tag(&self, aad: &[u8]) -> String {
        seal(&self.manifest, aad, b"")
    }

    pub fn manifest_matches(&self, aad: &[u8], tag: &str) -> bool {
        open(&self.manifest, aad, tag).is_some_and(|plaintext| plaintext.is_empty())
    }

    pub fn never_started_tag(&self, statement: &[u8]) -> String {
        seal(&self.never_started, statement, b"")
    }

    pub fn never_started_matches(&self, statement: &[u8], tag: &str) -> bool {
        open(&self.never_started, statement, tag).is_some_and(|plaintext| plaintext.is_empty())
    }

    pub fn seal_issuer(&self, kind: EscrowKind, issued_by: &IssuedBy) -> String {
        let plaintext = serde_json::to_vec(issued_by).expect("an issuer always serializes");
        seal(&self.escrow_meta, &self.issuer_aad(kind), &plaintext)
    }

    pub fn open_issuer(&self, kind: EscrowKind, sealed: &str) -> Option<IssuedBy> {
        let plaintext = open(&self.escrow_meta, &self.issuer_aad(kind), sealed)?;
        serde_json::from_slice(&plaintext).ok()
    }

    fn issuer_aad(&self, kind: EscrowKind) -> Vec<u8> {
        [self.key_id.as_bytes(), kind.as_str().as_bytes()].concat()
    }
}

fn cipher(key: &[u8; 32]) -> XChaCha20Poly1305 {
    XChaCha20Poly1305::new_from_slice(key).expect("a 32-byte key is valid")
}

pub(crate) fn seal(key: &[u8; 32], aad: &[u8], plaintext: &[u8]) -> String {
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

pub(crate) fn open(key: &[u8; 32], aad: &[u8], sealed: &str) -> Option<Zeroizing<Vec<u8>>> {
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
