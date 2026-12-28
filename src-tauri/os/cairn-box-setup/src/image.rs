use std::collections::BTreeMap;
use std::io::{self, Read};

use cairn_common::pq::{
    keyset::{verify_detached, DetachedSignatures, Purpose, TrustedKey},
    release_keys,
};
use serde::Deserialize;
use sha2::{Digest, Sha256};

const RELEASE_FORMAT: &str = "cairnos-oci-digest-manifest-v1";
const MAX_SEQUENCE: u64 = (1 << 53) - 1;
const OCI_MANIFEST: &str = "application/vnd.oci.image.manifest.v1+json";
const OCI_CONFIG: &str = "application/vnd.oci.image.config.v1+json";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Channel {
    Stable,
    Dev,
}

impl Channel {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Stable => "stable",
            Self::Dev => "dev",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Architecture {
    Amd64,
    Arm64,
}

impl Architecture {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Amd64 => "amd64",
            Self::Arm64 => "arm64",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ImagePin {
    pub sequence: u64,
    pub digest: [u8; 32],
}

#[derive(Clone, Copy, Debug)]
pub enum SequencePolicy {
    Install { expected: ImagePin },
    Update { high_water: ImagePin },
}

#[derive(Debug, thiserror::Error)]
pub enum ImageError {
    #[error("invalid Cairnos digest manifest: {0}")]
    Release(#[source] serde_json::Error),
    #[error("invalid Cairnos digest manifest field: {0}")]
    ReleaseField(&'static str),
    #[error("invalid Cairnos detached signature document: {0}")]
    SignatureDocument(#[source] serde_json::Error),
    #[error("Cairnos signature verification refused: {0}")]
    Signature(#[from] cairn_common::pq::keyset::Refusal),
    #[error("Cairnos release does not match the paired digest and sequence")]
    UnexpectedImage,
    #[error("Cairnos release is below or conflicts with the update high-water mark")]
    Rollback,
    #[error("platform manifest does not match the signed digest")]
    PlatformDigest,
    #[error("invalid OCI {0}: {1}")]
    OciJson(&'static str, #[source] serde_json::Error),
    #[error("invalid Cairnos OCI image: {0}")]
    Oci(&'static str),
    #[error("insufficient staging memory: need {required} bytes, have {available}")]
    InsufficientMemory { required: u64, available: u64 },
    #[error("could not allocate memory for OCI blob {0}")]
    Allocation(String),
    #[error("could not read OCI blob {0}: {1}")]
    BlobIo(String, #[source] io::Error),
    #[error("OCI blob {0} does not match its descriptor's digest or size")]
    BlobMismatch(String),
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ReleaseDocument {
    format: String,
    channel: String,
    version: String,
    architecture: String,
    sequence: u64,
    digest: String,
    issued_at: String,
}

#[derive(Debug)]
pub struct VerifiedRelease {
    channel: Channel,
    architecture: Architecture,
    version: String,
    digest_ref: String,
    pin: ImagePin,
}

pub fn verify_release(
    signed_bytes: &[u8],
    signature_bytes: &[u8],
    channel: Channel,
    architecture: Architecture,
    policy: SequencePolicy,
) -> Result<VerifiedRelease, ImageError> {
    verify_with_keys(
        release_keys::KEYS,
        signed_bytes,
        signature_bytes,
        channel,
        architecture,
        policy,
    )
}

fn verify_with_keys(
    keys: &[TrustedKey],
    signed_bytes: &[u8],
    signature_bytes: &[u8],
    channel: Channel,
    architecture: Architecture,
    policy: SequencePolicy,
) -> Result<VerifiedRelease, ImageError> {
    let doc: ReleaseDocument = serde_json::from_slice(signed_bytes).map_err(ImageError::Release)?;
    if doc.format != RELEASE_FORMAT {
        return Err(ImageError::ReleaseField("format"));
    }
    if doc.channel != channel.as_str() {
        return Err(ImageError::ReleaseField("channel"));
    }
    if doc.architecture != architecture.as_str() {
        return Err(ImageError::ReleaseField("architecture"));
    }
    if doc.version.is_empty() || doc.version.contains('\0') {
        return Err(ImageError::ReleaseField("version"));
    }
    if !(1..=MAX_SEQUENCE).contains(&doc.sequence) {
        return Err(ImageError::ReleaseField("sequence"));
    }
    if !matches!(doc.issued_at.as_bytes().get(10), Some(b'T' | b't'))
        || !doc.issued_at.ends_with('Z')
        || chrono::DateTime::parse_from_rfc3339(&doc.issued_at).is_err()
    {
        return Err(ImageError::ReleaseField("issuedAt"));
    }
    let digest = sha256_ref(&doc.digest).ok_or(ImageError::ReleaseField("digest"))?;
    let detached: DetachedSignatures =
        serde_json::from_slice(signature_bytes).map_err(ImageError::SignatureDocument)?;
    let target = format!("{}/{}", channel.as_str(), architecture.as_str());
    verify_detached(
        keys,
        Purpose::CairnosOci,
        &target,
        &doc.version,
        signed_bytes,
        &detached,
    )?;

    let pin = ImagePin {
        sequence: doc.sequence,
        digest,
    };
    match policy {
        SequencePolicy::Install { expected } if pin != expected => {
            return Err(ImageError::UnexpectedImage);
        }
        SequencePolicy::Update { high_water }
            if pin.sequence < high_water.sequence
                || (pin.sequence == high_water.sequence && pin.digest != high_water.digest) =>
        {
            return Err(ImageError::Rollback);
        }
        _ => {}
    }
    Ok(VerifiedRelease {
        channel,
        architecture,
        version: doc.version,
        digest_ref: doc.digest,
        pin,
    })
}

fn sha256_ref(value: &str) -> Option<[u8; 32]> {
    let hex = value.strip_prefix("sha256:")?;
    if hex.len() != 64
        || !hex
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return None;
    }
    let mut digest = [0; 32];
    hex::decode_to_slice(hex, &mut digest).ok()?;
    Some(digest)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PlatformManifest {
    schema_version: u64,
    media_type: Option<String>,
    artifact_type: Option<String>,
    subject: Option<serde_json::Value>,
    config: Descriptor,
    layers: Vec<Descriptor>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Descriptor {
    media_type: String,
    digest: String,
    size: u64,
}

#[derive(Deserialize)]
struct PlatformConfig {
    architecture: String,
    os: String,
}

pub struct VerifiedImage {
    release: VerifiedRelease,
    platform_manifest: Vec<u8>,
    blobs: BTreeMap<String, Vec<u8>>,
}

impl VerifiedRelease {
    pub fn channel(&self) -> Channel {
        self.channel
    }

    pub fn architecture(&self) -> Architecture {
        self.architecture
    }

    pub fn version(&self) -> &str {
        &self.version
    }

    pub fn sequence(&self) -> u64 {
        self.pin.sequence
    }

    pub fn digest(&self) -> &[u8; 32] {
        &self.pin.digest
    }

    pub fn digest_ref(&self) -> &str {
        &self.digest_ref
    }

    pub fn stage<R: Read>(
        self,
        platform_manifest: Vec<u8>,
        available_staging_bytes: u64,
        mut open_blob: impl FnMut(&str) -> io::Result<R>,
    ) -> Result<VerifiedImage, ImageError> {
        if Sha256::digest(&platform_manifest)[..] != self.pin.digest {
            return Err(ImageError::PlatformDigest);
        }
        let manifest: PlatformManifest = serde_json::from_slice(&platform_manifest)
            .map_err(|err| ImageError::OciJson("platform manifest", err))?;
        if manifest.schema_version != 2
            || manifest
                .media_type
                .as_deref()
                .is_some_and(|ty| ty != OCI_MANIFEST)
            || manifest.artifact_type.is_some()
            || manifest.subject.is_some()
            || manifest.config.media_type != OCI_CONFIG
            || manifest.layers.is_empty()
            || manifest.layers.iter().any(|layer| {
                !matches!(
                    layer.media_type.as_str(),
                    "application/vnd.oci.image.layer.v1.tar"
                        | "application/vnd.oci.image.layer.v1.tar+gzip"
                        | "application/vnd.oci.image.layer.v1.tar+zstd"
                )
            })
        {
            return Err(ImageError::Oci(
                "expected a platform image manifest with OCI rootfs layers",
            ));
        }

        let config_ref = manifest.config.digest.clone();
        let mut required = platform_manifest.len() as u64;
        let mut descriptors = BTreeMap::new();
        for descriptor in std::iter::once(manifest.config).chain(manifest.layers) {
            let digest = sha256_ref(&descriptor.digest)
                .ok_or(ImageError::Oci("invalid descriptor digest"))?;
            if let Some((size, _)) = descriptors.get(&descriptor.digest) {
                if *size != descriptor.size {
                    return Err(ImageError::Oci("conflicting descriptor sizes"));
                }
                continue;
            }
            required = required
                .checked_add(descriptor.size)
                .ok_or(ImageError::Oci("staging size overflow"))?;
            descriptors.insert(descriptor.digest, (descriptor.size, digest));
        }
        if required > available_staging_bytes {
            return Err(ImageError::InsufficientMemory {
                required,
                available: available_staging_bytes,
            });
        }

        let mut blobs = BTreeMap::new();
        for (reference, (size, digest)) in descriptors {
            let bytes = read_blob(&mut open_blob, &reference, size, digest)?;
            blobs.insert(reference, bytes);
        }
        let config: PlatformConfig = serde_json::from_slice(&blobs[&config_ref])
            .map_err(|err| ImageError::OciJson("image config", err))?;
        if config.os != "linux" || config.architecture != self.architecture.as_str() {
            return Err(ImageError::Oci(
                "config does not match the selected Linux architecture",
            ));
        }
        Ok(VerifiedImage {
            release: self,
            platform_manifest,
            blobs,
        })
    }
}

fn read_blob<R: Read>(
    open_blob: &mut impl FnMut(&str) -> io::Result<R>,
    reference: &str,
    size: u64,
    digest: [u8; 32],
) -> Result<Vec<u8>, ImageError> {
    let mut reader =
        open_blob(reference).map_err(|err| ImageError::BlobIo(reference.into(), err))?;
    let size = usize::try_from(size).map_err(|_| ImageError::Allocation(reference.into()))?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(size)
        .map_err(|_| ImageError::Allocation(reference.into()))?;
    bytes.resize(size, 0);
    if let Err(err) = reader.read_exact(&mut bytes) {
        return Err(if err.kind() == io::ErrorKind::UnexpectedEof {
            ImageError::BlobMismatch(reference.into())
        } else {
            ImageError::BlobIo(reference.into(), err)
        });
    }
    let mut trailing = [0];
    let count = loop {
        match reader.read(&mut trailing) {
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            result => break result.map_err(|err| ImageError::BlobIo(reference.into(), err))?,
        }
    };
    if count != 0 || Sha256::digest(&bytes)[..] != digest {
        return Err(ImageError::BlobMismatch(reference.into()));
    }
    Ok(bytes)
}

impl VerifiedImage {
    pub fn release(&self) -> &VerifiedRelease {
        &self.release
    }

    pub fn platform_manifest(&self) -> &[u8] {
        &self.platform_manifest
    }

    pub fn blobs(&self) -> impl ExactSizeIterator<Item = (&str, &[u8])> {
        self.blobs
            .iter()
            .map(|(reference, bytes)| (reference.as_str(), bytes.as_slice()))
    }
}

#[cfg(test)]
#[path = "image_tests.rs"]
pub(crate) mod tests;
