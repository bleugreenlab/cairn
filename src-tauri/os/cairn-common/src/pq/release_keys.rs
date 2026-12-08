//! The keys Cairn trusts to sign its own releases, compiled into every build
//! that verifies one (`docs/security/post-quantum.md`, rule 4). The desktop
//! updater, the orchestrator's executor-manifest check and `cairn-release-sign
//! verify` all read this one list.
//!
//! Each purpose rotates on its own: a successor key is appended here and ships
//! in a release signed by the current key, and only a later release is signed
//! by the successor. The ceremony, and where each secret is held, is "Release
//! signing keys" in `docs/releases.md`.

use super::keyset::{Purpose, TrustedKey};
use super::sig::SigAlg;

// Retired ids, never to be reused. Neither key ever signed anything:
// cairn-release-pq-1 was generated where agent batches could read its secret,
// and cairn-release-pq-2's secret was never backed up.
pub const KEYS: &[TrustedKey] = &[
    TrustedKey {
        kid: "cairn-release-pq-3",
        alg: SigAlg::MlDsa65,
        purpose: Purpose::Release,
        public_key: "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",
    },
];

/// The compiled keyset, narrowed to one purpose.
pub fn for_purpose(purpose: Purpose) -> impl Iterator<Item = &'static TrustedKey> {
    KEYS.iter().filter(move |key| key.purpose == purpose)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_compiled_key_is_well_formed_and_named_once() {
        for key in KEYS {
            let bytes = key.public_key_bytes().unwrap();
            assert_eq!(bytes.len(), key.alg.public_key_len(), "{}", key.kid);
            assert_eq!(
                KEYS.iter().filter(|other| other.kid == key.kid).count(),
                1,
                "kid {} is listed twice",
                key.kid
            );
        }
    }

    /// A desktop build without a release ML-DSA key would refuse every update,
    /// and the release gate (`cairn-release-sign verify-release`) would refuse
    /// to publish one signed by a key missing here.
    #[test]
    fn the_release_purpose_has_an_ml_dsa_key() {
        assert!(
            for_purpose(Purpose::Release).any(|key| key.alg == SigAlg::MlDsa65),
            "no ML-DSA-65 release key is compiled in: run the release key ceremony \
             (docs/releases.md, \"Release signing keys\") and add its public half here"
        );
    }
}
