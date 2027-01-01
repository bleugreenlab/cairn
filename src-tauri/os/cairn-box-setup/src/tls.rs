use std::sync::Arc;
use std::time::Duration;

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{self, CryptoProvider};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::{DigitallySignedStruct, DistinguishedName, Error, SignatureScheme};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_rustls::TlsStream;

use crate::PairingError;

pub type Fingerprint = [u8; 32];
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const ALPN: &[u8] = b"cairn.box-setup.v1";

pub struct Identity {
    certificate: CertificateDer<'static>,
    private_key: PrivateKeyDer<'static>,
}

impl Identity {
    pub fn new(certificate: CertificateDer<'static>, private_key: PrivateKeyDer<'static>) -> Self {
        Self {
            certificate,
            private_key,
        }
    }

    pub fn fingerprint(&self) -> Fingerprint {
        fingerprint(&self.certificate)
    }
}

fn fingerprint(certificate: &CertificateDer<'_>) -> Fingerprint {
    Sha256::digest(certificate.as_ref()).into()
}

fn provider() -> Arc<CryptoProvider> {
    let mut provider = crypto::aws_lc_rs::default_provider();
    provider.kx_groups = vec![crypto::aws_lc_rs::kx_group::X25519MLKEM768];
    Arc::new(provider)
}

#[derive(Debug)]
struct VerifyPeer {
    provider: Arc<CryptoProvider>,
    pins: Option<Vec<Fingerprint>>,
}

impl VerifyPeer {
    fn check_certificate(&self, cert: &CertificateDer<'_>) -> Result<(), Error> {
        if self
            .pins
            .as_ref()
            .is_some_and(|pins| !pins.contains(&fingerprint(cert)))
        {
            return Err(Error::InvalidCertificate(
                rustls::CertificateError::ApplicationVerificationFailure,
            ));
        }
        Ok(())
    }

    fn verify_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        sig: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        crypto::verify_tls13_signature(
            message,
            cert,
            sig,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

impl ServerCertVerifier for VerifyPeer {
    fn verify_server_cert(
        &self,
        cert: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        self.check_certificate(cert)?;
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _: &[u8],
        _: &CertificateDer<'_>,
        _: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        Err(Error::General("Setup requires TLS 1.3".into()))
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        sig: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        self.verify_signature(message, cert, sig)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.schemes()
    }
}

impl ClientCertVerifier for VerifyPeer {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        cert: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: UnixTime,
    ) -> Result<ClientCertVerified, Error> {
        self.check_certificate(cert)?;
        Ok(ClientCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _: &[u8],
        _: &CertificateDer<'_>,
        _: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        Err(Error::General("Setup requires TLS 1.3".into()))
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        sig: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        self.verify_signature(message, cert, sig)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.schemes()
    }
}

pub(crate) async fn connect<S: AsyncRead + AsyncWrite + Unpin>(
    io: S,
    identity: &Identity,
    pins: Option<Vec<Fingerprint>>,
) -> Result<TlsStream<S>, PairingError> {
    let provider = provider();
    let mut config = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(VerifyPeer { provider, pins }))
        .with_client_auth_cert(
            vec![identity.certificate.clone()],
            identity.private_key.clone_key(),
        )?;
    config.resumption = rustls::client::Resumption::disabled();
    config.alpn_protocols = vec![ALPN.to_vec()];
    let stream = tokio::time::timeout(
        HANDSHAKE_TIMEOUT,
        tokio_rustls::TlsConnector::from(Arc::new(config)).connect(
            ServerName::try_from("box-setup.invalid").expect("static DNS name"),
            io,
        ),
    )
    .await
    .map_err(|_| PairingError::Timeout)??;
    finish(stream.into())
}

pub(crate) async fn accept<S: AsyncRead + AsyncWrite + Unpin>(
    io: S,
    identity: &Identity,
    pins: Vec<Fingerprint>,
) -> Result<TlsStream<S>, PairingError> {
    let provider = provider();
    let mut config = rustls::ServerConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_client_cert_verifier(Arc::new(VerifyPeer {
            provider,
            pins: Some(pins),
        }))
        .with_single_cert(
            vec![identity.certificate.clone()],
            identity.private_key.clone_key(),
        )?;
    config.send_tls13_tickets = 0;
    config.alpn_protocols = vec![ALPN.to_vec()];
    let stream = tokio::time::timeout(
        HANDSHAKE_TIMEOUT,
        tokio_rustls::TlsAcceptor::from(Arc::new(config)).accept(io),
    )
    .await
    .map_err(|_| PairingError::Timeout)??;
    finish(stream.into())
}

fn finish<S>(stream: TlsStream<S>) -> Result<TlsStream<S>, PairingError> {
    let connection = stream.get_ref().1;
    if connection.alpn_protocol() != Some(ALPN)
        || connection
            .negotiated_key_exchange_group()
            .map(|group| group.name())
            != Some(rustls::NamedGroup::X25519MLKEM768)
    {
        return Err(PairingError::Protocol);
    }
    peer_fingerprint(&stream)?;
    Ok(stream)
}

pub(crate) fn peer_fingerprint<S>(stream: &TlsStream<S>) -> Result<Fingerprint, PairingError> {
    let certificates = stream
        .get_ref()
        .1
        .peer_certificates()
        .ok_or(PairingError::Protocol)?;
    certificates
        .first()
        .map(fingerprint)
        .ok_or(PairingError::Protocol)
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::pairing::tests::{identity, stick_box};

    #[derive(Debug)]
    struct Presents(Arc<rustls::sign::CertifiedKey>);

    impl rustls::client::ResolvesClientCert for Presents {
        fn resolve(
            &self,
            _: &[&[u8]],
            _: &[SignatureScheme],
        ) -> Option<Arc<rustls::sign::CertifiedKey>> {
            Some(self.0.clone())
        }

        fn has_certs(&self) -> bool {
            true
        }
    }

    #[tokio::test]
    async fn a_peer_without_the_pinned_certificate_and_its_key_is_sent_nothing() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let orchestrator = identity();
        let other = identity();
        for (certificate, key) in [(&other, &other), (&orchestrator, &other)] {
            let endpoint = stick_box(&orchestrator);
            let presented = rustls::sign::CertifiedKey::new(
                vec![certificate.certificate.clone()],
                crypto::aws_lc_rs::sign::any_supported_type(&key.private_key).unwrap(),
            );
            let provider = provider();
            let mut config = rustls::ClientConfig::builder_with_provider(provider.clone())
                .with_protocol_versions(&[&rustls::version::TLS13])
                .unwrap()
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(VerifyPeer {
                    provider,
                    pins: None,
                }))
                .with_client_cert_resolver(Arc::new(Presents(Arc::new(presented))));
            config.alpn_protocols = vec![ALPN.to_vec()];
            let (io, box_io) = tokio::io::duplex(4096);
            let attacker = async {
                let mut received = Vec::new();
                let connected = tokio_rustls::TlsConnector::from(Arc::new(config))
                    .connect(ServerName::try_from("box-setup.invalid").unwrap(), io)
                    .await;
                if let Ok(mut stream) = connected {
                    let _ = stream.write_all(&[2, 1]).await;
                    let _ = stream.flush().await;
                    let _ = stream.read_to_end(&mut received).await;
                }
                received
            };
            let (received, accepted) = tokio::join!(attacker, endpoint.accept(box_io));
            assert!(received.is_empty());
            assert!(accepted.is_err());
        }
    }

    fn any_server() -> rustls::ConfigBuilder<rustls::ClientConfig, rustls::client::WantsClientCert>
    {
        let provider = provider();
        rustls::ClientConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(VerifyPeer {
                provider,
                pins: None,
            }))
    }

    fn presenting(key: &Identity) -> rustls::ClientConfig {
        any_server()
            .with_client_auth_cert(vec![key.certificate.clone()], key.private_key.clone_key())
            .unwrap()
    }

    #[tokio::test]
    async fn a_peer_without_a_certificate_or_the_right_protocol_name_is_sent_nothing() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let orchestrator = identity();
        let mut no_certificate = any_server().with_no_client_auth();
        no_certificate.alpn_protocols = vec![ALPN.to_vec()];
        let no_name = presenting(&orchestrator);
        let mut other_name = presenting(&orchestrator);
        other_name.alpn_protocols = vec![b"h2".to_vec()];
        for config in [no_certificate, no_name, other_name] {
            let endpoint = stick_box(&orchestrator);
            let (io, box_io) = tokio::io::duplex(4096);
            let peer = async {
                let mut received = Vec::new();
                let connected = tokio_rustls::TlsConnector::from(Arc::new(config))
                    .connect(ServerName::try_from("box-setup.invalid").unwrap(), io)
                    .await;
                if let Ok(mut stream) = connected {
                    let _ = stream.write_all(&[2, 1]).await;
                    let _ = stream.flush().await;
                    let _ = stream.read_to_end(&mut received).await;
                }
                received
            };
            let (received, accepted) = tokio::join!(peer, endpoint.accept(box_io));
            assert!(received.is_empty());
            assert!(accepted.is_err());
        }
    }

    #[tokio::test]
    async fn a_second_connection_never_resumes_the_first_or_sends_early_data() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let box_key = identity();
        let orchestrator = identity();
        let mut config = presenting(&orchestrator);
        config.alpn_protocols = vec![ALPN.to_vec()];
        config.enable_early_data = true;
        let config = Arc::new(config);
        for _ in 0..2 {
            let (io, box_io) = tokio::io::duplex(4096);
            let connector = tokio_rustls::TlsConnector::from(config.clone());
            let (client, server) = tokio::join!(
                connector.connect(ServerName::try_from("box-setup.invalid").unwrap(), io),
                accept(box_io, &box_key, vec![orchestrator.fingerprint()])
            );
            let (mut client, mut server) = (client.unwrap(), server.unwrap());
            server.write_all(b"x").await.unwrap();
            server.flush().await.unwrap();
            assert_eq!(client.read_u8().await.unwrap(), b'x');
            let connection = client.get_ref().1;
            assert!(connection.handshake_kind().is_some());
            assert_ne!(
                connection.handshake_kind(),
                Some(rustls::HandshakeKind::Resumed)
            );
            assert!(!connection.is_early_data_accepted());
        }
    }

    #[tokio::test]
    async fn no_setup_transport_without_hybrid_tls_13() {
        let box_key = identity();
        let client_key = identity();
        for version in [&rustls::version::TLS12, &rustls::version::TLS13] {
            let (client_io, box_io) = tokio::io::duplex(4096);
            let mut provider = crypto::aws_lc_rs::default_provider();
            provider.kx_groups = vec![crypto::aws_lc_rs::kx_group::X25519];
            let provider = Arc::new(provider);
            let mut config = rustls::ClientConfig::builder_with_provider(provider.clone())
                .with_protocol_versions(&[version])
                .unwrap()
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(VerifyPeer {
                    provider,
                    pins: None,
                }))
                .with_client_auth_cert(
                    vec![client_key.certificate.clone()],
                    client_key.private_key.clone_key(),
                )
                .unwrap();
            config.alpn_protocols = vec![ALPN.to_vec()];
            let attempt = tokio_rustls::TlsConnector::from(Arc::new(config)).connect(
                ServerName::try_from("box-setup.invalid").unwrap(),
                client_io,
            );
            let (client, server) = tokio::join!(
                attempt,
                accept(box_io, &box_key, vec![client_key.fingerprint()])
            );
            assert!(client.is_err());
            assert!(server.is_err());
        }
    }
}
