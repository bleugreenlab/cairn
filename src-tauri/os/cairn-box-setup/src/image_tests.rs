use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use cairn_common::pq::{
    keyset::{sign, Subject, DETACHED_FORMAT},
    sig::{SigAlg, SigningKey},
};
use serde_json::{json, Value};

fn reference(bytes: &[u8]) -> String {
    format!("sha256:{}", hex::encode(Sha256::digest(bytes)))
}

fn test_signer(alg: SigAlg, kid: &'static str, seed: u8) -> (SigningKey, TrustedKey) {
    let signing = SigningKey::from_seed(alg, &[seed; 32]).unwrap();
    let key = TrustedKey {
        kid,
        alg,
        purpose: Purpose::CairnosOci,
        public_key: Box::leak(STANDARD.encode(signing.public_key()).into_boxed_str()),
    };
    (signing, key)
}

struct Fixture {
    platform: Vec<u8>,
    blobs: BTreeMap<String, Vec<u8>>,
    release: Value,
    pin: ImagePin,
    signers: [(SigningKey, TrustedKey); 2],
}

impl Fixture {
    fn new(config_architecture: &str) -> Self {
        let config = serde_json::to_vec(&json!({
            "architecture": config_architecture, "os": "linux",
        }))
        .unwrap();
        let layer = b"example layer bytes".to_vec();
        let config_ref = reference(&config);
        let layer_ref = reference(&layer);
        let platform = serde_json::to_vec(&json!({
            "schemaVersion": 2,
            "mediaType": OCI_MANIFEST,
            "config": {"mediaType": OCI_CONFIG, "digest": config_ref, "size": config.len()},
            "layers": [{
                "mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
                "digest": layer_ref, "size": layer.len(),
            }],
        }))
        .unwrap();
        let digest_ref = reference(&platform);
        let pin = ImagePin {
            sequence: 7,
            digest: sha256_ref(&digest_ref).unwrap(),
        };
        let release = json!({
            "format": RELEASE_FORMAT, "channel": "stable", "version": "0.1.0",
            "architecture": "amd64", "sequence": pin.sequence, "digest": digest_ref,
            "issuedAt": "2026-12-27T12:34:56Z",
        });
        Self {
            platform,
            blobs: BTreeMap::from([(config_ref, config), (layer_ref, layer)]),
            release,
            pin,
            signers: [
                test_signer(SigAlg::Ed25519, "test-ed", 1),
                test_signer(SigAlg::MlDsa65, "test-pq", 2),
            ],
        }
    }

    fn detached(&self, bytes: &[u8]) -> DetachedSignatures {
        let target = "stable/amd64";
        let version = "0.1.0";
        let subject = Subject::for_artifact(target, version, bytes);
        DetachedSignatures {
            format: DETACHED_FORMAT.into(),
            target: target.into(),
            version: version.into(),
            purpose: Purpose::CairnosOci.name().into(),
            signatures: self
                .signers
                .iter()
                .map(|(key, trust)| sign(key, trust.kid, trust.purpose, &subject).unwrap())
                .collect(),
        }
    }

    fn verify(
        &self,
        bytes: &[u8],
        detached: &DetachedSignatures,
        channel: Channel,
        architecture: Architecture,
        policy: SequencePolicy,
    ) -> Result<VerifiedRelease, ImageError> {
        let keys = [self.signers[0].1, self.signers[1].1];
        verify_with_keys(
            &keys,
            bytes,
            &serde_json::to_vec(detached).unwrap(),
            channel,
            architecture,
            policy,
        )
    }

    fn signed(&self) -> VerifiedRelease {
        let bytes = serde_json::to_vec_pretty(&self.release).unwrap();
        self.verify(
            &bytes,
            &self.detached(&bytes),
            Channel::Stable,
            Architecture::Amd64,
            SequencePolicy::Install { expected: self.pin },
        )
        .unwrap()
    }

    fn open(&self, digest: &str) -> io::Result<&[u8]> {
        self.blobs
            .get(digest)
            .map(Vec::as_slice)
            .ok_or(io::ErrorKind::NotFound.into())
    }

    fn staging_bytes(&self) -> u64 {
        (self.platform.len() + self.blobs.values().map(Vec::len).sum::<usize>()) as u64
    }
    fn staged(&self) -> VerifiedImage {
        self.signed()
            .stage(self.platform.clone(), self.staging_bytes(), |digest| {
                self.open(digest)
            })
            .unwrap()
    }
}

pub(crate) fn verified_image_fixture() -> VerifiedImage {
    Fixture::new("amd64").staged()
}

#[test]
fn exact_hybrid_signature_scope_and_sequence_are_required() {
    let f = Fixture::new("amd64");
    let bytes = serde_json::to_vec_pretty(&f.release).unwrap();
    let mut detached = f.detached(&bytes);
    let install = SequencePolicy::Install { expected: f.pin };
    let verify = |bytes: &[u8], detached: &_, policy| {
        f.verify(
            bytes,
            detached,
            Channel::Stable,
            Architecture::Amd64,
            policy,
        )
    };
    let reformatted = serde_json::to_vec(&f.release).unwrap();
    assert!(matches!(
        verify(&reformatted, &detached, install),
        Err(ImageError::Signature(_))
    ));
    assert!(matches!(
        f.verify(
            &bytes,
            &detached,
            Channel::Dev,
            Architecture::Amd64,
            install
        ),
        Err(ImageError::ReleaseField("channel"))
    ));
    assert!(matches!(
        f.verify(
            &bytes,
            &detached,
            Channel::Stable,
            Architecture::Arm64,
            install
        ),
        Err(ImageError::ReleaseField("architecture"))
    ));
    for pin in [
        ImagePin {
            sequence: f.pin.sequence + 1,
            ..f.pin
        },
        ImagePin {
            digest: [9; 32],
            ..f.pin
        },
    ] {
        assert!(matches!(
            verify(&bytes, &detached, SequencePolicy::Install { expected: pin }),
            Err(ImageError::UnexpectedImage)
        ));
        assert!(matches!(
            verify(
                &bytes,
                &detached,
                SequencePolicy::Update { high_water: pin }
            ),
            Err(ImageError::Rollback)
        ));
    }
    assert!(verify(
        &bytes,
        &detached,
        SequencePolicy::Update { high_water: f.pin }
    )
    .is_ok());
    detached.target = "dev/amd64".into();
    assert!(matches!(
        verify(&bytes, &detached, install),
        Err(ImageError::Signature(_))
    ));
    detached.target = "stable/amd64".into();
    detached.signatures.pop();
    assert!(matches!(
        verify(&bytes, &detached, install),
        Err(ImageError::Signature(_))
    ));
}

#[test]
fn release_schema_rejects_extra_duplicate_missing_and_invalid_fields() {
    let f = Fixture::new("amd64");
    let valid = serde_json::to_string(&f.release).unwrap();
    let mut missing = f.release.clone();
    missing.as_object_mut().unwrap().remove("version");
    let mut bad = vec![
        format!("{{\"channel\":\"stable\",{}", &valid[1..]),
        format!("{{\"extra\":0,{}", &valid[1..]),
        missing.to_string(),
    ];
    for (field, value) in [
        ("sequence", json!(0)),
        ("sequence", json!(MAX_SEQUENCE + 1)),
        ("sequence", json!(7.0)),
        ("issuedAt", json!("2026-12-27T12:34:56+00:00")),
        ("issuedAt", json!("2026-13-27T12:34:56Z")),
        ("version", json!("\0")),
        ("digest", json!(format!("sha256:{}", "A".repeat(64)))),
    ] {
        let mut release = f.release.clone();
        release[field] = value;
        bad.push(release.to_string());
    }
    for invalid in bad {
        let bytes = invalid.as_bytes();
        assert!(
            matches!(
                f.verify(
                    bytes,
                    &f.detached(bytes),
                    Channel::Stable,
                    Architecture::Amd64,
                    SequencePolicy::Install { expected: f.pin }
                ),
                Err(ImageError::Release(_) | ImageError::ReleaseField(_))
            ),
            "{invalid}"
        );
    }
}

#[test]
fn stages_exact_owned_manifest_and_closure_at_budget() {
    let f = Fixture::new("amd64");
    let image = f.staged();
    assert_eq!(image.release().digest(), &f.pin.digest);
    assert_eq!(image.release().sequence(), f.pin.sequence);
    assert_eq!(image.platform_manifest(), f.platform);
    assert_eq!(
        image.blobs().collect::<Vec<_>>(),
        f.blobs
            .iter()
            .map(|(d, b)| (d.as_str(), b.as_slice()))
            .collect::<Vec<_>>()
    );
}

#[test]
fn refuses_bad_manifest_or_budget_before_opening_blobs() {
    let f = Fixture::new("amd64");
    let unopened = |_: &str| -> io::Result<&'static [u8]> { panic!("unexpected blob read") };
    let mut changed = f.platform.clone();
    changed.push(b' ');
    assert!(matches!(
        f.signed().stage(changed, u64::MAX, unopened),
        Err(ImageError::PlatformDigest)
    ));
    assert!(matches!(
        f.signed()
            .stage(f.platform.clone(), f.staging_bytes() - 1, unopened),
        Err(ImageError::InsufficientMemory { .. })
    ));

    let mut index = Fixture::new("amd64");
    index.platform = serde_json::to_vec(&json!({
        "schemaVersion": 2, "mediaType": "application/vnd.oci.image.index.v1+json",
        "manifests": []
    }))
    .unwrap();
    let digest_ref = reference(&index.platform);
    index.pin.digest = sha256_ref(&digest_ref).unwrap();
    index.release["digest"] = json!(digest_ref);
    assert!(matches!(
        index
            .signed()
            .stage(index.platform.clone(), u64::MAX, unopened),
        Err(ImageError::OciJson(..) | ImageError::Oci(_))
    ));
}

#[test]
fn refuses_missing_short_long_corrupt_and_wrong_platform_blobs() {
    let f = Fixture::new("amd64");
    let layer_ref = reference(b"example layer bytes");
    assert!(matches!(
        f.signed()
            .stage(f.platform.clone(), f.staging_bytes(), |digest| {
                if digest == layer_ref {
                    Err(io::ErrorKind::NotFound.into())
                } else {
                    f.open(digest)
                }
            }),
        Err(ImageError::BlobIo(..))
    ));
    for bad in [
        b"example layer byte".as_slice(),
        b"example layer bytes!".as_slice(),
        b"Example layer bytes".as_slice(),
    ] {
        assert!(matches!(
            f.signed()
                .stage(f.platform.clone(), f.staging_bytes(), |digest| {
                    if digest == layer_ref {
                        Ok(bad)
                    } else {
                        f.open(digest)
                    }
                }),
            Err(ImageError::BlobMismatch(_))
        ));
    }
    let wrong = Fixture::new("arm64");
    assert!(matches!(
        wrong
            .signed()
            .stage(wrong.platform.clone(), wrong.staging_bytes(), |digest| {
                wrong.open(digest)
            }),
        Err(ImageError::Oci(_))
    ));
}
