use cairn_common::pq::keyset::{self, DetachedSignatures, Purpose, TrustedKey};

#[derive(Debug, thiserror::Error)]
pub enum IsoRefused {
    #[error("The signature file can't be read")]
    Signature,
    #[error("This installer isn't signed by Cairn: {0}")]
    NotSigned(#[from] keyset::Refusal),
}

// WHY: the bytes are kept from verification to writing, so the file they came from cannot change in between.
pub struct VerifiedIso {
    bytes: Vec<u8>,
    version: String,
}

impl VerifiedIso {
    pub fn verify(
        bytes: Vec<u8>,
        signature: &[u8],
        target: &str,
        version: &str,
        keys: &[TrustedKey],
    ) -> Result<Self, IsoRefused> {
        let signature: DetachedSignatures =
            serde_json::from_slice(signature).map_err(|_| IsoRefused::Signature)?;
        keyset::verify_detached(
            keys,
            Purpose::CairnosIso,
            target,
            version,
            &bytes,
            &signature,
        )?;
        Ok(Self {
            bytes,
            version: version.to_owned(),
        })
    }

    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn version(&self) -> &str {
        &self.version
    }

    #[cfg(test)]
    pub(crate) fn unsigned(bytes: Vec<u8>) -> Self {
        Self {
            bytes,
            version: "test".into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::pq::release_keys;

    #[test]
    fn an_unsigned_or_misnamed_installer_is_refused_with_the_keys_this_app_ships() {
        let keys: Vec<_> = release_keys::for_purpose(Purpose::CairnosIso)
            .copied()
            .collect();
        let signature = |purpose: &str| {
            serde_json::json!({
                "format": keyset::DETACHED_FORMAT,
                "purpose": purpose,
                "target": "stable/amd64",
                "version": "1",
                "signatures": [],
            })
            .to_string()
        };
        for (signature, version) in [
            ("{}".to_owned(), "1"),
            (signature("release"), "1"),
            (signature("cairnos-iso"), "2"),
            (signature("cairnos-iso"), "1"),
        ] {
            assert!(VerifiedIso::verify(
                b"iso".to_vec(),
                signature.as_bytes(),
                "stable/amd64",
                version,
                &keys
            )
            .is_err());
        }
    }
}
