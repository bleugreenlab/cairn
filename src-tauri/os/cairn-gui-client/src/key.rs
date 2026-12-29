use aws_lc_rs::rand::SystemRandom;
use aws_lc_rs::signature::{
    EcdsaKeyPair, KeyPair, UnparsedPublicKey, ECDSA_P256_SHA256_ASN1,
    ECDSA_P256_SHA256_ASN1_SIGNING,
};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeyBacking {
    PrivateFile,
    OsBacked,
}

impl KeyBacking {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PrivateFile => "private_file",
            Self::OsBacked => "os_backed",
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum KeyError {
    #[error("the runner requires an OS-backed device key and this host has none available")]
    OsBackedUnavailable,
    #[error("the device key is unusable: {0}")]
    Unusable(String),
    #[error("the device key no longer matches its enrollment")]
    PublicKeyMismatch,
}

pub trait DeviceKey: Send + Sync {
    fn backing(&self) -> KeyBacking;
    fn public_key(&self) -> [u8; 65];
    fn sign(&self, message: &[u8]) -> Result<Vec<u8>, KeyError>;
}

pub trait KeyLoader: Send + Sync {
    fn load(&self, material: &KeyMaterial) -> Result<Box<dyn DeviceKey>, KeyError>;
}

pub struct HostKeys;

impl KeyLoader for HostKeys {
    fn load(&self, material: &KeyMaterial) -> Result<Box<dyn DeviceKey>, KeyError> {
        load_key(material)
    }
}

// WHY: a Secure Enclave key copied from another Mac still loads and reports its public key; only
// signing with it fails.
pub(crate) fn prove(key: &dyn DeviceKey) -> Result<(), KeyError> {
    const PROBE: &[u8] = b"cairn-device-key-probe-v1";
    let signature = key.sign(PROBE)?;
    UnparsedPublicKey::new(&ECDSA_P256_SHA256_ASN1, key.public_key())
        .verify(PROBE, &signature)
        .map_err(|_| KeyError::Unusable("it does not sign for its own public key".into()))
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeyMaterial {
    File { pkcs8: String },
    Tpm { salt: String, auth: String },
    SecureEnclave { wrapped: String },
}

impl std::fmt::Debug for KeyMaterial {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::File { .. } => f.write_str("KeyMaterial::File"),
            Self::Tpm { .. } => f.write_str("KeyMaterial::Tpm"),
            Self::SecureEnclave { .. } => f.write_str("KeyMaterial::SecureEnclave"),
        }
    }
}

#[cfg(target_os = "linux")]
mod tpm;

struct FileKey {
    pair: EcdsaKeyPair,
}

impl FileKey {
    fn from_pkcs8(pkcs8: &[u8]) -> Result<Self, KeyError> {
        let pair = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, pkcs8)
            .map_err(|error| KeyError::Unusable(error.to_string()))?;
        Ok(Self { pair })
    }
}

impl DeviceKey for FileKey {
    fn backing(&self) -> KeyBacking {
        KeyBacking::PrivateFile
    }

    fn public_key(&self) -> [u8; 65] {
        let mut key = [0u8; 65];
        key.copy_from_slice(self.pair.public_key().as_ref());
        key
    }

    fn sign(&self, message: &[u8]) -> Result<Vec<u8>, KeyError> {
        self.pair
            .sign(&SystemRandom::new(), message)
            .map(|signature| signature.as_ref().to_vec())
            .map_err(|error| KeyError::Unusable(error.to_string()))
    }
}

pub fn create_key(permitted: KeyBacking) -> Result<(Box<dyn DeviceKey>, KeyMaterial), KeyError> {
    match permitted {
        KeyBacking::OsBacked => create_os_backed_key(),
        KeyBacking::PrivateFile => {
            let pkcs8 =
                EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &SystemRandom::new())
                    .map_err(|error| KeyError::Unusable(error.to_string()))?;
            let key = FileKey::from_pkcs8(pkcs8.as_ref())?;
            Ok((
                Box::new(key),
                KeyMaterial::File {
                    pkcs8: URL_SAFE_NO_PAD.encode(pkcs8.as_ref()),
                },
            ))
        }
    }
}

#[cfg(target_os = "linux")]
fn create_os_backed_key() -> Result<(Box<dyn DeviceKey>, KeyMaterial), KeyError> {
    let mut salt = [0u8; 32];
    let mut auth = [0u8; 32];
    aws_lc_rs::rand::fill(&mut salt).map_err(|error| KeyError::Unusable(error.to_string()))?;
    aws_lc_rs::rand::fill(&mut auth).map_err(|error| KeyError::Unusable(error.to_string()))?;
    let public = tpm::derive_public_key(&mut tpm::Device::open()?, &salt, &auth)?;
    Ok((
        Box::new(tpm::TpmKey { salt, auth, public }),
        KeyMaterial::Tpm {
            salt: URL_SAFE_NO_PAD.encode(salt),
            auth: URL_SAFE_NO_PAD.encode(auth),
        },
    ))
}

#[cfg(not(target_os = "linux"))]
fn create_os_backed_key() -> Result<(Box<dyn DeviceKey>, KeyMaterial), KeyError> {
    Err(KeyError::OsBackedUnavailable)
}

#[cfg(target_os = "linux")]
fn load_tpm_key(salt: &str, auth: &str) -> Result<Box<dyn DeviceKey>, KeyError> {
    let decode = |value: &str| -> Result<[u8; 32], KeyError> {
        URL_SAFE_NO_PAD
            .decode(value)
            .ok()
            .and_then(|bytes| <[u8; 32]>::try_from(bytes).ok())
            .ok_or_else(|| KeyError::Unusable("the stored TPM key material is malformed".into()))
    };
    let (salt, auth) = (decode(salt)?, decode(auth)?);
    let public = tpm::derive_public_key(&mut tpm::Device::open()?, &salt, &auth)?;
    Ok(Box::new(tpm::TpmKey { salt, auth, public }))
}

#[cfg(not(target_os = "linux"))]
fn load_tpm_key(_salt: &str, _auth: &str) -> Result<Box<dyn DeviceKey>, KeyError> {
    Err(KeyError::OsBackedUnavailable)
}

fn load_key(material: &KeyMaterial) -> Result<Box<dyn DeviceKey>, KeyError> {
    match material {
        KeyMaterial::Tpm { salt, auth } => load_tpm_key(salt, auth),
        KeyMaterial::SecureEnclave { .. } => Err(KeyError::OsBackedUnavailable),
        KeyMaterial::File { pkcs8 } => {
            let bytes = URL_SAFE_NO_PAD
                .decode(pkcs8)
                .map_err(|error| KeyError::Unusable(error.to_string()))?;
            Ok(Box::new(FileKey::from_pkcs8(&bytes)?))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_key_signs_der_ecdsa_the_runner_verifies_and_reloads_to_the_same_key() {
        let (key, material) = create_key(KeyBacking::PrivateFile).unwrap();
        assert_eq!(key.backing(), KeyBacking::PrivateFile);
        let signature = key.sign(b"message").unwrap();
        UnparsedPublicKey::new(&ECDSA_P256_SHA256_ASN1, key.public_key())
            .verify(b"message", &signature)
            .unwrap();
        assert_eq!(key.public_key()[0], 4);
        let reloaded = load_key(&material).unwrap();
        assert_eq!(reloaded.public_key(), key.public_key());
    }

    #[cfg(not(target_os = "linux"))]
    #[test]
    fn an_os_backed_requirement_is_refused_without_an_os_backed_key() {
        assert!(matches!(
            create_key(KeyBacking::OsBacked),
            Err(KeyError::OsBackedUnavailable)
        ));
    }
}
