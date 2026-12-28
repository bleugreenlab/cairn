use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use chacha20poly1305::{
    aead::{Aead, KeyInit},
    ChaCha20Poly1305, Nonce,
};
use rand::RngCore;
use sha2::{Digest, Sha256};

const IDENTITY_KEY_DOMAIN: &[u8] = b"cairn-identity-v1";
const MACHINE_MARKER_DOMAIN: &[u8] = b"cairn-machine-marker-v1\0";
pub const MACHINE_MARKER_PREFIX: &str = "machine:";

const FORMAT_VERSION: u8 = 0x01;
const NONCE_LEN: usize = 12;
const TAG_LEN: usize = 16;
const MIN_ENCRYPTED_LEN: usize = 1 + NONCE_LEN + TAG_LEN;

pub(crate) fn encrypt_credential(plaintext: &str, machine_id: &str) -> Result<String, String> {
    let derived_key = derive_key(machine_id);
    let cipher = ChaCha20Poly1305::new_from_slice(&derived_key)
        .map_err(|e| format!("Failed to create cipher: {}", e))?;

    let mut nonce_bytes = [0u8; NONCE_LEN];
    rand::rngs::OsRng.fill_bytes(&mut nonce_bytes);
    let nonce = Nonce::from_slice(&nonce_bytes);

    let ciphertext = cipher
        .encrypt(nonce, plaintext.as_bytes())
        .map_err(|e| format!("Encryption failed: {}", e))?;

    let mut output = Vec::with_capacity(1 + NONCE_LEN + ciphertext.len());
    output.push(FORMAT_VERSION);
    output.extend_from_slice(&nonce_bytes);
    output.extend_from_slice(&ciphertext);

    Ok(BASE64.encode(&output))
}

pub(crate) fn decrypt_credential(encrypted_b64: &str, machine_id: &str) -> Result<String, String> {
    let encrypted = BASE64
        .decode(encrypted_b64)
        .map_err(|e| format!("Invalid base64: {}", e))?;

    if encrypted.len() < MIN_ENCRYPTED_LEN {
        return Err("Encrypted data too short".to_string());
    }

    if encrypted[0] != FORMAT_VERSION {
        return Err("Unknown encryption format version".to_string());
    }

    let nonce_bytes: [u8; NONCE_LEN] = encrypted[1..1 + NONCE_LEN]
        .try_into()
        .map_err(|_| "Invalid nonce")?;
    let ciphertext = &encrypted[1 + NONCE_LEN..];

    let derived_key = derive_key(machine_id);
    let cipher = ChaCha20Poly1305::new_from_slice(&derived_key)
        .map_err(|e| format!("Failed to create cipher: {}", e))?;

    let nonce = Nonce::from_slice(&nonce_bytes);
    let plaintext = cipher
        .decrypt(nonce, ciphertext)
        .map_err(|_| "Decryption failed: authentication error or wrong machine".to_string())?;

    String::from_utf8(plaintext).map_err(|e| format!("Invalid UTF-8: {}", e))
}

fn derive_key(machine_id: &str) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(machine_id.as_bytes());
    hasher.update(IDENTITY_KEY_DOMAIN);
    hasher.finalize().into()
}

pub fn get_machine_id() -> String {
    read_machine_id().unwrap_or_else(|| {
        let hostname = hostname::get()
            .map(|h| h.to_string_lossy().to_string())
            .unwrap_or_else(|_| "unknown-host".to_string());
        format!("{}-{}", hostname, whoami::username())
    })
}

pub fn read_machine_id() -> Option<String> {
    static KNOWN: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    if let Some(id) = KNOWN.get() {
        return Some(id.clone());
    }
    let id = probe_machine_id()?;
    Some(KNOWN.get_or_init(|| id).clone())
}

// WHY: the raw machine id derives this store's encryption key, so records name a
// machine only by this digest.
pub fn machine_marker(machine_id: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(MACHINE_MARKER_DOMAIN);
    hasher.update(machine_id.as_bytes());
    let digest: [u8; 32] = hasher.finalize().into();
    let hex: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    format!("{MACHINE_MARKER_PREFIX}{hex}")
}

fn probe_machine_id() -> Option<String> {
    #[cfg(target_os = "macos")]
    {
        if let Ok(output) = cairn_common::spawn::command("ioreg")
            .args(["-rd1", "-c", "IOPlatformExpertDevice"])
            .output()
        {
            let stdout = String::from_utf8_lossy(&output.stdout);
            for line in stdout.lines() {
                if line.contains("IOPlatformUUID") {
                    if let Some(uuid) = line.split('"').nth(3) {
                        return Some(uuid.to_string());
                    }
                }
            }
        }
    }

    #[cfg(target_os = "linux")]
    {
        if let Ok(id) = std::fs::read_to_string("/etc/machine-id") {
            let id = id.trim();
            if !id.is_empty() {
                return Some(id.to_string());
            }
        }
    }

    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_wrong_machine_id_fails() {
        let plaintext = "secret-token";
        let encrypted = encrypt_credential(plaintext, "machine-1").unwrap();

        let result = decrypt_credential(&encrypted, "machine-2");
        assert!(result.is_err());
    }

    #[test]
    fn test_tampering_detected() {
        let encrypted = encrypt_credential("token", "machine").unwrap();
        let mut bytes = BASE64.decode(&encrypted).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0x01;
        let tampered = BASE64.encode(&bytes);

        assert!(decrypt_credential(&tampered, "machine").is_err());
    }

    #[test]
    fn stored_identity_credentials_keep_their_original_key_domain() {
        assert_eq!(
            derive_key("compatibility-machine"),
            [
                10, 161, 145, 113, 240, 219, 11, 71, 239, 134, 141, 241, 206, 70, 158, 210, 234,
                99, 246, 196, 204, 56, 249, 67, 150, 184, 5, 145, 41, 117, 84, 79
            ]
        );
    }
}
