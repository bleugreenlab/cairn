use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use chacha20poly1305::{
    aead::{Aead, KeyInit},
    ChaCha20Poly1305, Nonce,
};
use rand::RngCore;
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

pub use crate::credentials::crypto::get_machine_id;

const VERSION: u8 = 0x01;

const RELAY_KEY_DOMAIN: &[u8] = b"cairn-relay-key-v1";
pub(crate) const WEBHOOK_SECRET_DOMAIN: &[u8] = b"cairn-webhook-secret-v1";
pub(crate) const APP_PRIVATE_KEY_DOMAIN: &[u8] = b"cairn-github-app-key-v1";
pub(crate) const RELAY_SECRET_DOMAIN: &[u8] = b"cairn-relay-secret-v1";

fn derive_storage_key(machine_id: &str, domain: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(machine_id.as_bytes());
    hasher.update(domain);
    hasher.finalize().into()
}

pub(crate) fn encrypt_at_rest(
    plaintext: &str,
    machine_id: &str,
    domain: &[u8],
) -> Result<String, String> {
    let key = derive_storage_key(machine_id, domain);
    let cipher = ChaCha20Poly1305::new_from_slice(&key)
        .map_err(|e| format!("Failed to create cipher: {e}"))?;

    let mut nonce_bytes = [0u8; 12];
    rand::rngs::OsRng.fill_bytes(&mut nonce_bytes);
    let nonce = Nonce::from_slice(&nonce_bytes);

    let ciphertext = cipher
        .encrypt(nonce, plaintext.as_bytes())
        .map_err(|e| format!("Encryption failed: {e}"))?;

    let mut out = Vec::with_capacity(1 + 12 + ciphertext.len());
    out.push(VERSION);
    out.extend_from_slice(&nonce_bytes);
    out.extend_from_slice(&ciphertext);
    Ok(BASE64.encode(&out))
}

pub(crate) fn decrypt_at_rest(
    value: &str,
    machine_id: &str,
    domain: &[u8],
) -> Result<String, String> {
    if value.contains("-----BEGIN") {
        return Ok(value.to_string());
    }

    let Ok(bytes) = BASE64.decode(value) else {
        return Ok(value.to_string());
    };

    if bytes.first() == Some(&VERSION) && bytes.len() >= 29 {
        decrypt_chacha20(&bytes, machine_id, domain)
    } else {
        Ok(value.to_string())
    }
}

fn decrypt_chacha20(bytes: &[u8], machine_id: &str, domain: &[u8]) -> Result<String, String> {
    if bytes.len() < 29 {
        return Err("Encrypted data too short for ChaCha20 format".to_string());
    }
    let nonce_bytes: [u8; 12] = bytes[1..13].try_into().map_err(|_| "Invalid nonce")?;
    let ciphertext = &bytes[13..];

    let key = derive_storage_key(machine_id, domain);
    let cipher = ChaCha20Poly1305::new_from_slice(&key)
        .map_err(|e| format!("Failed to create cipher: {e}"))?;

    let plaintext = cipher
        .decrypt(Nonce::from_slice(&nonce_bytes), ciphertext)
        .map_err(|_| "Decryption failed: authentication error or wrong machine".to_string())?;
    String::from_utf8(plaintext).map_err(|e| format!("Invalid UTF-8: {e}"))
}

pub fn encrypt_private_key(private_key: &str, machine_id: &str) -> Result<String, String> {
    encrypt_at_rest(private_key, machine_id, RELAY_KEY_DOMAIN)
}

pub fn decrypt_private_key(
    encrypted_b64: &str,
    machine_id: &str,
) -> Result<Zeroizing<String>, String> {
    let encrypted = BASE64
        .decode(encrypted_b64)
        .map_err(|e| format!("Invalid base64: {e}"))?;

    if encrypted.is_empty() {
        return Err("Empty encrypted data".to_string());
    }

    if encrypted[0] == VERSION && encrypted.len() >= 29 {
        decrypt_chacha20(&encrypted, machine_id, RELAY_KEY_DOMAIN).map(Zeroizing::new)
    } else {
        // WHY: Relay key storage also accepts the legacy XOR encoding.
        let key = derive_storage_key(machine_id, RELAY_KEY_DOMAIN);
        let decrypted: Zeroizing<Vec<u8>> = Zeroizing::new(
            encrypted
                .iter()
                .enumerate()
                .map(|(i, b)| b ^ key[i % 32])
                .collect(),
        );
        std::str::from_utf8(&decrypted)
            .map(|text| Zeroizing::new(text.to_owned()))
            .map_err(|e| format!("Invalid UTF-8: {e}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_under_app_key_domain() {
        let pt = "-----BEGIN RSA PRIVATE KEY-----\nMII...\n-----END RSA PRIVATE KEY-----";
        let machine = "machine-A";
        let enc = encrypt_at_rest(pt, machine, APP_PRIVATE_KEY_DOMAIN).unwrap();
        assert!(!enc.contains("BEGIN RSA"));
        let dec = decrypt_at_rest(&enc, machine, APP_PRIVATE_KEY_DOMAIN).unwrap();
        assert_eq!(dec, pt);
    }

    #[test]
    fn wrong_machine_fails_to_decrypt() {
        let enc = encrypt_at_rest("secret", "machine-A", RELAY_SECRET_DOMAIN).unwrap();
        decrypt_at_rest(&enc, "machine-B", RELAY_SECRET_DOMAIN).unwrap_err();
    }

    #[test]
    fn wrong_domain_fails_to_decrypt() {
        let enc = encrypt_at_rest("secret", "machine-A", WEBHOOK_SECRET_DOMAIN).unwrap();
        decrypt_at_rest(&enc, "machine-A", APP_PRIVATE_KEY_DOMAIN).unwrap_err();
    }

    #[test]
    fn legacy_plaintext_pem_passes_through() {
        let pem = "-----BEGIN PRIVATE KEY-----\nabc\n-----END PRIVATE KEY-----";
        let out = decrypt_at_rest(pem, "any-machine", APP_PRIVATE_KEY_DOMAIN).unwrap();
        assert_eq!(out, pem);
    }

    #[test]
    fn legacy_plaintext_non_base64_passes_through() {
        let secret = "relay-secret-with-dashes_and_underscores";
        let out = decrypt_at_rest(secret, "any-machine", RELAY_SECRET_DOMAIN).unwrap();
        assert_eq!(out, secret);
    }

    #[test]
    fn relay_private_key_chacha_roundtrip() {
        let enc = encrypt_private_key("relay-priv", "machine-A").unwrap();
        assert_eq!(
            decrypt_private_key(&enc, "machine-A").unwrap().as_str(),
            "relay-priv"
        );
    }

    #[test]
    fn relay_private_key_legacy_xor_roundtrip() {
        let machine = "machine-A";
        let key = derive_storage_key(machine, RELAY_KEY_DOMAIN);
        let pt = "legacy-relay-key";
        let xor: Vec<u8> = pt
            .as_bytes()
            .iter()
            .enumerate()
            .map(|(i, b)| b ^ key[i % 32])
            .collect();
        let legacy = BASE64.encode(&xor);
        assert_eq!(decrypt_private_key(&legacy, machine).unwrap().as_str(), pt);
    }
}
