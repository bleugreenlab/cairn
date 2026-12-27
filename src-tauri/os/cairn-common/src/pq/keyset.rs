use base64::Engine;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha512};

use super::sig::{self, SigAlg, SigError};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Purpose {
    Release,
    ExecutorManifest,
    LibraryIndex,
    CairnosOci,
    CairnosIso,
}

impl Purpose {
    pub const ALL: [Purpose; 5] = [
        Purpose::Release,
        Purpose::ExecutorManifest,
        Purpose::LibraryIndex,
        Purpose::CairnosOci,
        Purpose::CairnosIso,
    ];

    pub const fn name(self) -> &'static str {
        match self {
            Purpose::Release => "release",
            Purpose::ExecutorManifest => "executor-manifest",
            Purpose::LibraryIndex => "library-index",
            Purpose::CairnosOci => "cairnos-oci",
            Purpose::CairnosIso => "cairnos-iso",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|purpose| purpose.name() == name)
    }

    // WHY: aws-lc-rs only supports an empty ML-DSA context, so the message prefix separates purposes.
    pub const fn domain(self) -> &'static [u8] {
        match self {
            Purpose::Release => b"cairn.release.v1\0",
            Purpose::ExecutorManifest => b"cairn.executor-manifest.v1\0",
            Purpose::LibraryIndex => b"cairn.library-index.v1\0",
            Purpose::CairnosOci => b"cairn.cairnos-oci.v1\0",
            Purpose::CairnosIso => b"cairn.cairnos-iso.v1\0",
        }
    }

    // WHY: Tauri verifies the desktop's classical minisign half separately.
    pub const fn required(self) -> &'static [SigAlg] {
        match self {
            Purpose::Release => &[SigAlg::MlDsa65],
            Purpose::ExecutorManifest
            | Purpose::LibraryIndex
            | Purpose::CairnosOci
            | Purpose::CairnosIso => &[SigAlg::Ed25519, SigAlg::MlDsa65],
        }
    }
}

impl std::fmt::Display for Purpose {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.name())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TrustedKey {
    pub kid: &'static str,
    pub alg: SigAlg,
    pub purpose: Purpose,
    pub public_key: &'static str,
}

impl TrustedKey {
    pub fn public_key_bytes(&self) -> Result<Vec<u8>, Refusal> {
        base64::engine::general_purpose::STANDARD
            .decode(self.public_key)
            .map_err(|_| Refusal::MalformedTrustedKey { kid: self.kid })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignatureEntry {
    pub alg: String,
    pub kid: String,
    pub sig: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Subject {
    pub target: String,
    pub version: String,
    pub sha512: [u8; 64],
}

impl Subject {
    pub fn for_artifact(target: &str, version: &str, artifact: &[u8]) -> Self {
        Self {
            target: target.to_owned(),
            version: version.to_owned(),
            sha512: Sha512::digest(artifact).into(),
        }
    }

    pub fn message(&self, purpose: Purpose) -> Result<Vec<u8>, Refusal> {
        for (field, value) in [("target", &self.target), ("version", &self.version)] {
            if value.is_empty() || value.contains('\0') {
                return Err(Refusal::MalformedSubject { field });
            }
        }
        let domain = purpose.domain();
        let mut message =
            Vec::with_capacity(domain.len() + self.target.len() + self.version.len() + 2 + 64);
        message.extend_from_slice(domain);
        message.extend_from_slice(self.target.as_bytes());
        message.push(0);
        message.extend_from_slice(self.version.as_bytes());
        message.push(0);
        message.extend_from_slice(&self.sha512);
        Ok(message)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Refusal {
    #[error("the {field} a release signature binds must be non-empty and hold no NUL byte")]
    MalformedSubject { field: &'static str },
    #[error(
        "no valid {alg} signature from a key trusted for {purpose}{}",
        unknown_suffix(unknown)
    )]
    Missing {
        alg: SigAlg,
        purpose: Purpose,
        unknown: Vec<String>,
    },
    #[error("key {kid} is trusted for {trusted}, not {wanted}")]
    WrongPurpose {
        kid: String,
        trusted: Purpose,
        wanted: Purpose,
    },
    #[error("key {kid} is an {trusted} key, but its signature claims {claimed}")]
    AlgorithmMismatch {
        kid: String,
        trusted: SigAlg,
        claimed: String,
    },
    #[error("the signature from key {kid} is not base64")]
    MalformedSignature { kid: String },
    #[error("the signature from key {kid} does not verify: {source}")]
    BadSignature { kid: String, source: SigError },
    #[error("compiled-in key {kid} is not valid base64")]
    MalformedTrustedKey { kid: &'static str },
    #[error("{reason}")]
    MalformedDocument { reason: String },
}

fn unknown_suffix(unknown: &[String]) -> String {
    if unknown.is_empty() {
        String::new()
    } else {
        format!(
            " (signed only by untrusted key ids: {})",
            unknown.join(", ")
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Verified {
    pub kids: Vec<&'static str>,
}

// WHY: Skip unknown kids for overlapping key rotation, but refuse an invalid signature from a trusted kid even if another signature verifies.
pub fn verify(
    keys: &[TrustedKey],
    purpose: Purpose,
    subject: &Subject,
    signatures: &[SignatureEntry],
) -> Result<Verified, Refusal> {
    let message = subject.message(purpose)?;
    let mut kids = Vec::new();
    let mut unknown = Vec::new();
    for entry in signatures {
        let Some(key) = keys.iter().find(|key| key.kid == entry.kid) else {
            unknown.push(entry.kid.clone());
            continue;
        };
        if key.purpose != purpose {
            return Err(Refusal::WrongPurpose {
                kid: entry.kid.clone(),
                trusted: key.purpose,
                wanted: purpose,
            });
        }
        if entry.alg != key.alg.name() {
            return Err(Refusal::AlgorithmMismatch {
                kid: entry.kid.clone(),
                trusted: key.alg,
                claimed: entry.alg.clone(),
            });
        }
        let signature = base64::engine::general_purpose::STANDARD
            .decode(&entry.sig)
            .map_err(|_| Refusal::MalformedSignature {
                kid: entry.kid.clone(),
            })?;
        sig::verify(key.alg, &key.public_key_bytes()?, &message, &signature).map_err(|source| {
            Refusal::BadSignature {
                kid: entry.kid.clone(),
                source,
            }
        })?;
        if !kids.contains(&key.kid) {
            kids.push(key.kid);
        }
    }
    for alg in purpose.required() {
        let vouched = kids
            .iter()
            .any(|kid| keys.iter().any(|key| key.kid == *kid && key.alg == *alg));
        if !vouched {
            return Err(Refusal::Missing {
                alg: *alg,
                purpose,
                unknown,
            });
        }
    }
    Ok(Verified { kids })
}

pub const LATEST_JSON_FIELD: &str = "cairnSignatures";

pub fn latest_json_signatures(entry: &serde_json::Value) -> Result<Vec<SignatureEntry>, Refusal> {
    match entry.get(LATEST_JSON_FIELD) {
        None => Ok(Vec::new()),
        Some(value) => {
            serde_json::from_value(value.clone()).map_err(|error| Refusal::MalformedDocument {
                reason: format!("`{LATEST_JSON_FIELD}` is not a list of signatures: {error}"),
            })
        }
    }
}

pub const DETACHED_FORMAT: &str = "cairn-detached-signature-v1";

// WHY: Bind to the caller's expected target and version, not merely the sidecar's claims.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DetachedSignatures {
    pub format: String,
    pub purpose: String,
    pub target: String,
    pub version: String,
    pub signatures: Vec<SignatureEntry>,
}

pub fn verify_detached(
    keys: &[TrustedKey],
    purpose: Purpose,
    target: &str,
    version: &str,
    artifact: &[u8],
    detached: &DetachedSignatures,
) -> Result<Verified, Refusal> {
    if detached.format != DETACHED_FORMAT {
        return Err(Refusal::MalformedDocument {
            reason: format!(
                "detached signature format is `{}`, expected `{DETACHED_FORMAT}`",
                detached.format
            ),
        });
    }
    if detached.purpose != purpose.name() {
        return Err(Refusal::MalformedDocument {
            reason: format!(
                "detached signature is for `{}`, expected `{purpose}`",
                detached.purpose
            ),
        });
    }
    if detached.target != target || detached.version != version {
        return Err(Refusal::MalformedDocument {
            reason: format!(
                "detached signature names {} {}, expected {target} {version}",
                detached.target, detached.version
            ),
        });
    }
    verify(
        keys,
        purpose,
        &Subject::for_artifact(target, version, artifact),
        &detached.signatures,
    )
}

pub fn sign(
    key: &sig::SigningKey,
    kid: &str,
    purpose: Purpose,
    subject: &Subject,
) -> Result<SignatureEntry, SignError> {
    let message = subject.message(purpose).map_err(SignError::Subject)?;
    let signature = key.sign(&message).map_err(SignError::Sign)?;
    Ok(SignatureEntry {
        alg: key.alg().name().to_owned(),
        kid: kid.to_owned(),
        sig: base64::engine::general_purpose::STANDARD.encode(signature),
    })
}

#[derive(Debug, thiserror::Error)]
pub enum SignError {
    #[error(transparent)]
    Subject(Refusal),
    #[error(transparent)]
    Sign(SigError),
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::pq::sig::SigningKey;

    pub(crate) fn test_key(
        kid: &'static str,
        alg: SigAlg,
        purpose: Purpose,
    ) -> (SigningKey, TrustedKey) {
        let seed = sig::generate_seed().unwrap();
        let signing = SigningKey::from_seed(alg, seed.as_ref()).unwrap();
        let public_key: &'static str = Box::leak(
            base64::engine::general_purpose::STANDARD
                .encode(signing.public_key())
                .into_boxed_str(),
        );
        (
            signing,
            TrustedKey {
                kid,
                alg,
                purpose,
                public_key,
            },
        )
    }

    fn subject() -> Subject {
        Subject::for_artifact("darwin-aarch64", "0.15.0", b"bundle bytes")
    }

    #[test]
    fn the_signed_message_is_the_documented_layout() {
        let subject = subject();
        let message = subject.message(Purpose::Release).unwrap();
        let mut expected = b"cairn.release.v1\0darwin-aarch64\x000.15.0\0".to_vec();
        expected.extend_from_slice(&Sha512::digest(b"bundle bytes"));
        assert_eq!(message, expected);
        assert!(subject
            .message(Purpose::ExecutorManifest)
            .unwrap()
            .starts_with(b"cairn.executor-manifest.v1\0darwin-aarch64\0"));
        for (target, version) in [("", "1"), ("t", ""), ("a\0b", "1"), ("t", "1\0")] {
            assert!(matches!(
                Subject::for_artifact(target, version, b"").message(Purpose::Release),
                Err(Refusal::MalformedSubject { .. })
            ));
        }
    }

    #[test]
    fn cairnos_subjects_bind_distinct_domains() {
        let subject = subject();
        for (purpose, domain) in [
            (Purpose::CairnosOci, b"cairn.cairnos-oci.v1\0".as_slice()),
            (Purpose::CairnosIso, b"cairn.cairnos-iso.v1\0".as_slice()),
        ] {
            let message = subject.message(purpose).unwrap();
            assert!(message.starts_with(domain));
            for other in Purpose::ALL.into_iter().filter(|other| *other != purpose) {
                assert_ne!(message, subject.message(other).unwrap());
            }
        }
    }

    #[test]
    fn cairnos_subjects_require_both_algorithms() {
        for purpose in [Purpose::CairnosOci, Purpose::CairnosIso] {
            let subject = subject();
            let (ed, ed_key) = test_key("ed", SigAlg::Ed25519, purpose);
            let (pq, pq_key) = test_key("pq", SigAlg::MlDsa65, purpose);
            let keys = [ed_key, pq_key];
            let entries = [
                sign(&ed, "ed", purpose, &subject).unwrap(),
                sign(&pq, "pq", purpose, &subject).unwrap(),
            ];
            verify(&keys, purpose, &subject, &entries).unwrap();
            for (half, missing) in [
                (&entries[..1], SigAlg::MlDsa65),
                (&entries[1..], SigAlg::Ed25519),
            ] {
                assert!(matches!(
                    verify(&keys, purpose, &subject, half),
                    Err(Refusal::Missing { alg, .. }) if alg == missing
                ));
            }
        }
    }

    #[test]
    fn cairnos_keys_cannot_cross_purposes() {
        let subject = subject();
        for origin in Purpose::ALL {
            let (signing, key) = test_key("pq", SigAlg::MlDsa65, origin);
            let entry = sign(&signing, key.kid, origin, &subject).unwrap();
            for wanted in Purpose::ALL.into_iter().filter(|wanted| {
                *wanted != origin
                    && (matches!(origin, Purpose::CairnosOci | Purpose::CairnosIso)
                        || matches!(wanted, Purpose::CairnosOci | Purpose::CairnosIso))
            }) {
                assert!(matches!(
                    verify(&[key], wanted, &subject, std::slice::from_ref(&entry)),
                    Err(Refusal::WrongPurpose { trusted, wanted: refused, .. })
                        if trusted == origin && refused == wanted
                ));
                let relabeled = TrustedKey {
                    purpose: wanted,
                    ..key
                };
                assert!(matches!(
                    verify(&[relabeled], wanted, &subject, std::slice::from_ref(&entry)),
                    Err(Refusal::BadSignature { .. })
                ));
            }
        }
    }

    #[test]
    fn a_release_verifies_under_its_ml_dsa_key() {
        let (signing, trusted) = test_key("r-pq", SigAlg::MlDsa65, Purpose::Release);
        let keys = [trusted];
        let entry = sign(&signing, "r-pq", Purpose::Release, &subject()).unwrap();
        assert_eq!(entry.alg, "ML-DSA-65");
        let verified = verify(&keys, Purpose::Release, &subject(), &[entry]).unwrap();
        assert_eq!(verified.kids, vec!["r-pq"]);
    }

    #[test]
    fn a_missing_signature_is_refused() {
        let (_, trusted) = test_key("r-pq", SigAlg::MlDsa65, Purpose::Release);
        assert!(matches!(
            verify(&[trusted], Purpose::Release, &subject(), &[]),
            Err(Refusal::Missing {
                alg: SigAlg::MlDsa65,
                ..
            })
        ));
    }

    #[test]
    fn a_signature_for_another_version_or_target_or_artifact_is_refused() {
        let (signing, trusted) = test_key("r-pq", SigAlg::MlDsa65, Purpose::Release);
        let keys = [trusted];
        for other in [
            Subject::for_artifact("darwin-aarch64", "0.14.9", b"bundle bytes"),
            Subject::for_artifact("windows-x86_64", "0.15.0", b"bundle bytes"),
            Subject::for_artifact("darwin-aarch64", "0.15.0", b"tampered bytes"),
        ] {
            let entry = sign(&signing, "r-pq", Purpose::Release, &other).unwrap();
            assert!(matches!(
                verify(&keys, Purpose::Release, &subject(), &[entry]),
                Err(Refusal::BadSignature { .. })
            ));
        }
    }

    #[test]
    fn an_unknown_kid_alone_is_refused_and_beside_a_trusted_one_is_skipped() {
        let (signing, trusted) = test_key("r-pq", SigAlg::MlDsa65, Purpose::Release);
        let (stranger, _) = test_key("r-pq-next", SigAlg::MlDsa65, Purpose::Release);
        let keys = [trusted];
        let unknown = sign(&stranger, "r-pq-next", Purpose::Release, &subject()).unwrap();
        let refusal = verify(
            &keys,
            Purpose::Release,
            &subject(),
            std::slice::from_ref(&unknown),
        )
        .unwrap_err();
        assert!(
            matches!(&refusal, Refusal::Missing { unknown, .. } if unknown == &["r-pq-next"]),
            "{refusal:?}"
        );
        assert!(refusal.to_string().contains("r-pq-next"));
        let known = sign(&signing, "r-pq", Purpose::Release, &subject()).unwrap();
        verify(&keys, Purpose::Release, &subject(), &[unknown, known]).unwrap();
    }

    #[test]
    fn a_valid_signature_from_the_other_purposes_kid_is_refused() {
        let (executor, executor_key) = test_key("x-pq", SigAlg::MlDsa65, Purpose::ExecutorManifest);
        let (release, release_key) = test_key("r-pq", SigAlg::MlDsa65, Purpose::Release);
        let keys = [release_key, executor_key];
        let entry = sign(&executor, "x-pq", Purpose::ExecutorManifest, &subject()).unwrap();
        assert!(matches!(
            verify(&keys, Purpose::Release, &subject(), &[entry]),
            Err(Refusal::WrongPurpose {
                trusted: Purpose::ExecutorManifest,
                wanted: Purpose::Release,
                ..
            })
        ));
        let forged = sign(&executor, "x-pq", Purpose::Release, &subject()).unwrap();
        assert!(matches!(
            verify(&keys, Purpose::Release, &subject(), &[forged]),
            Err(Refusal::WrongPurpose { .. })
        ));
        let entry = sign(&release, "r-pq", Purpose::ExecutorManifest, &subject()).unwrap();
        assert!(matches!(
            verify(&keys, Purpose::ExecutorManifest, &subject(), &[entry]),
            Err(Refusal::WrongPurpose { .. })
        ));
    }

    #[test]
    fn the_domain_tag_separates_purposes_without_the_keyset() {
        let (signing, trusted) = test_key("k", SigAlg::MlDsa65, Purpose::Release);
        let as_manifest = sign(&signing, "k", Purpose::ExecutorManifest, &subject()).unwrap();
        assert!(matches!(
            verify(&[trusted], Purpose::Release, &subject(), &[as_manifest]),
            Err(Refusal::BadSignature { .. })
        ));
    }

    #[test]
    fn library_index_keys_cannot_cross_purposes() {
        let subject = subject();
        for other in [Purpose::Release, Purpose::ExecutorManifest] {
            for (trusted, wanted) in [
                (Purpose::LibraryIndex, other),
                (other, Purpose::LibraryIndex),
            ] {
                let (signer, key) = test_key("test", SigAlg::MlDsa65, trusted);
                let signature = sign(&signer, key.kid, trusted, &subject).unwrap();
                assert!(matches!(
                    verify(&[key], wanted, &subject, &[signature]),
                    Err(Refusal::WrongPurpose { .. })
                ));
            }
        }
    }

    #[test]
    fn an_executor_manifest_needs_both_halves() {
        let (ed, ed_key) = test_key("x-ed", SigAlg::Ed25519, Purpose::ExecutorManifest);
        let (pq, pq_key) = test_key("x-pq", SigAlg::MlDsa65, Purpose::ExecutorManifest);
        let keys = [ed_key, pq_key];
        let purpose = Purpose::ExecutorManifest;
        let ed_entry = sign(&ed, "x-ed", purpose, &subject()).unwrap();
        let pq_entry = sign(&pq, "x-pq", purpose, &subject()).unwrap();
        assert!(matches!(
            verify(&keys, purpose, &subject(), std::slice::from_ref(&ed_entry)),
            Err(Refusal::Missing {
                alg: SigAlg::MlDsa65,
                ..
            })
        ));
        assert!(matches!(
            verify(&keys, purpose, &subject(), std::slice::from_ref(&pq_entry)),
            Err(Refusal::Missing {
                alg: SigAlg::Ed25519,
                ..
            })
        ));
        let verified = verify(&keys, purpose, &subject(), &[ed_entry, pq_entry]).unwrap();
        assert_eq!(verified.kids, vec!["x-ed", "x-pq"]);
    }

    #[test]
    fn the_keysets_algorithm_wins_over_the_entrys_claim() {
        let (signing, trusted) = test_key("r-pq", SigAlg::MlDsa65, Purpose::Release);
        let mut entry = sign(&signing, "r-pq", Purpose::Release, &subject()).unwrap();
        entry.alg = "Ed25519".into();
        assert!(matches!(
            verify(&[trusted], Purpose::Release, &subject(), &[entry]),
            Err(Refusal::AlgorithmMismatch { .. })
        ));
    }

    #[test]
    fn a_detached_document_binds_the_expected_target_and_version() {
        let (ed, ed_key) = test_key("x-ed", SigAlg::Ed25519, Purpose::ExecutorManifest);
        let (pq, pq_key) = test_key("x-pq", SigAlg::MlDsa65, Purpose::ExecutorManifest);
        let keys = [ed_key, pq_key];
        let purpose = Purpose::ExecutorManifest;
        let target = "x86_64-unknown-linux-gnu";
        let manifest = br#"{"protocolVersion":77}"#;
        let subject = Subject::for_artifact(target, "77", manifest);
        let detached = DetachedSignatures {
            format: DETACHED_FORMAT.into(),
            purpose: purpose.name().into(),
            target: target.into(),
            version: "77".into(),
            signatures: vec![
                sign(&ed, "x-ed", purpose, &subject).unwrap(),
                sign(&pq, "x-pq", purpose, &subject).unwrap(),
            ],
        };
        verify_detached(&keys, purpose, target, "77", manifest, &detached).unwrap();
        assert!(matches!(
            verify_detached(&keys, purpose, target, "77", b"{}", &detached),
            Err(Refusal::BadSignature { .. })
        ));
        assert!(matches!(
            verify_detached(
                &keys,
                purpose,
                "aarch64-apple-darwin",
                "77",
                manifest,
                &detached
            ),
            Err(Refusal::MalformedDocument { .. })
        ));
        assert!(matches!(
            verify_detached(&keys, Purpose::Release, target, "77", manifest, &detached),
            Err(Refusal::MalformedDocument { .. })
        ));
        let round_trip: DetachedSignatures =
            serde_json::from_str(&serde_json::to_string(&detached).unwrap()).unwrap();
        assert_eq!(round_trip, detached);
    }

    #[test]
    fn a_latest_json_entry_without_the_field_carries_no_signatures() {
        let entry = serde_json::json!({"url": "u", "signature": "s"});
        assert!(latest_json_signatures(&entry).unwrap().is_empty());
        let entry = serde_json::json!({"cairnSignatures": "nope"});
        assert!(matches!(
            latest_json_signatures(&entry),
            Err(Refusal::MalformedDocument { .. })
        ));
        let entry = serde_json::json!({"cairnSignatures": [{"alg": "ML-DSA-65", "kid": "k", "sig": "AA=="}]});
        assert_eq!(latest_json_signatures(&entry).unwrap()[0].kid, "k");
    }

    #[test]
    fn a_corrupt_signature_from_a_trusted_kid_refuses_the_whole_document() {
        let (signing, trusted) = test_key("r-pq", SigAlg::MlDsa65, Purpose::Release);
        let good = sign(&signing, "r-pq", Purpose::Release, &subject()).unwrap();
        let mut bad = good.clone();
        bad.sig = "not base64!".into();
        assert!(matches!(
            verify(&[trusted], Purpose::Release, &subject(), &[good, bad]),
            Err(Refusal::MalformedSignature { .. })
        ));
    }
}
