use std::sync::{Arc, Mutex};

use base64::Engine;
use sha2::{Digest, Sha256};

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, Error, SignatureScheme};

#[derive(Clone, Debug)]
pub struct Pins {
    fingerprints: Arc<Vec<String>>,
    spki: bool,
    observed: Arc<Mutex<Option<String>>>,
}

impl Pins {
    pub fn new(fingerprints: &[String]) -> Result<Self, String> {
        if fingerprints.is_empty() {
            return Err("no runner certificate fingerprint is pinned".to_string());
        }
        let mut normalized = Vec::with_capacity(fingerprints.len());
        for fingerprint in fingerprints {
            let candidate: String = fingerprint
                .chars()
                .filter(|c| !c.is_whitespace() && *c != ':')
                .flat_map(char::to_lowercase)
                .collect();
            if candidate.len() != 64 || !candidate.chars().all(|c| c.is_ascii_hexdigit()) {
                return Err(format!(
                    "pinned runner certificate fingerprint is not a SHA-256 digest: {fingerprint}"
                ));
            }
            normalized.push(candidate);
        }
        Ok(Self {
            fingerprints: Arc::new(normalized),
            spki: false,
            observed: Arc::new(Mutex::new(None)),
        })
    }

    // WHY: BlobServing advertises the base64 SHA-256 of the public key, not the
    // runner link's hexadecimal hash of the whole certificate.
    pub fn for_spki(pin: &str) -> Result<Self, String> {
        let digest = base64::engine::general_purpose::STANDARD
            .decode(pin)
            .map_err(|_| "invalid peer SPKI pin")?;
        if digest.len() != 32 {
            return Err("invalid peer SPKI pin length".into());
        }
        Ok(Self {
            fingerprints: Arc::new(vec![pin.into()]),
            spki: true,
            observed: Arc::new(Mutex::new(None)),
        })
    }

    pub fn with_own_refusals(&self) -> Self {
        Self {
            observed: Arc::default(),
            ..self.clone()
        }
    }

    pub fn take_refused(&self) -> Option<String> {
        self.observed.lock().ok().and_then(|mut slot| slot.take())
    }

    pub fn expected(&self) -> String {
        self.fingerprints.join(",")
    }
}

pub use crate::executor_protocol::certificate_fingerprint as fingerprint;

// WHY: The pin is the whole trust decision, replacing roots, names and expiry:
// one runner is reached by hostname, tailnet address or LAN IP, and a pinned key
// does not become a different key when a date passes.
pub fn client_config(pins: &Pins) -> Result<Arc<ClientConfig>, String> {
    // WHY: Both aws-lc-rs and ring are enabled in this dependency graph, so
    // `ClientConfig::builder()` cannot choose a provider and panics; aws-lc-rs
    // matches the runner side.
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let verifier = PinnedServerVerifier {
        pins: pins.clone(),
        provider: provider.clone(),
    };
    let config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|error| format!("build pinned TLS config: {error}"))?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(verifier))
        .with_no_client_auth();
    Ok(Arc::new(config))
}

#[derive(Debug)]
struct PinnedServerVerifier {
    pins: Pins,
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for PinnedServerVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        let observed = if self.pins.spki {
            let cert = rustls::server::ParsedCertificate::try_from(end_entity)?;
            base64::engine::general_purpose::STANDARD
                .encode(Sha256::digest(cert.subject_public_key_info().as_ref()))
        } else {
            fingerprint(end_entity.as_ref())
        };
        if self.pins.fingerprints.contains(&observed) {
            return Ok(ServerCertVerified::assertion());
        }
        if let Ok(mut slot) = self.pins.observed.lock() {
            *slot = Some(observed.clone());
        }
        Err(Error::General(format!(
            "runner certificate is not pinned: expected {}, presented {observed}",
            self.pins.expected()
        )))
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn verifier(pins: &Pins) -> PinnedServerVerifier {
        PinnedServerVerifier {
            pins: pins.clone(),
            provider: Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
        }
    }

    fn verify(pins: &Pins, certificate: &[u8]) -> Result<ServerCertVerified, Error> {
        verifier(pins).verify_server_cert(
            &CertificateDer::from(certificate.to_vec()),
            &[],
            &ServerName::try_from("runner.example").unwrap(),
            &[],
            UnixTime::since_unix_epoch(std::time::Duration::from_secs(1)),
        )
    }

    #[test]
    fn the_exact_pinned_certificate_is_accepted() {
        let certificate = b"a runner certificate";
        let pins = Pins::new(&[fingerprint(certificate)]).expect("pins");
        assert!(verify(&pins, certificate).is_ok());
        assert_eq!(pins.take_refused(), None);
    }

    #[test]
    fn a_near_miss_is_refused_and_names_what_was_presented() {
        let pinned = b"a runner certificate";
        let imposter = b"b runner certificate";
        let pins = Pins::new(&[fingerprint(pinned)]).expect("pins");

        verify(&pins, imposter).expect_err("an unpinned certificate must be refused");
        assert_eq!(
            pins.take_refused().as_deref(),
            Some(&fingerprint(imposter)[..])
        );
        assert_eq!(pins.take_refused(), None, "reading it clears it");
    }

    #[test]
    fn any_pinned_fingerprint_is_accepted() {
        let old = b"the outgoing certificate";
        let new = b"the incoming certificate";
        let pins = Pins::new(&[fingerprint(old), fingerprint(new)]).expect("pins");
        assert!(verify(&pins, old).is_ok());
        assert!(verify(&pins, new).is_ok());
    }

    #[test]
    fn fingerprints_are_normalized_and_validated() {
        let canonical = "a".repeat(64);
        let noisy = "AA:AA:AA:AA:AA:AA:AA:AA:AA:AA:AA:AA:AA:AA:AA:AA:AA:AA:AA:AA:AA:AA:AA:AA:AA:AA:AA:AA:AA:AA:AA:AA";
        assert_eq!(
            Pins::new(&[noisy.to_string()]).expect("pins").expected(),
            canonical
        );
        assert!(Pins::new(&[]).is_err());
        assert!(Pins::new(&["a".repeat(63)]).is_err());
        assert!(Pins::new(&["z".repeat(64)]).is_err());
    }
}
