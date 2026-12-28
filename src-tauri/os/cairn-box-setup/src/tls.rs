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
    pins: Option<Vec<Fingerprint>>,
) -> Result<TlsStream<S>, PairingError> {
    let provider = provider();
    let mut config = rustls::ServerConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_client_cert_verifier(Arc::new(VerifyPeer { provider, pins }))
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

pub(crate) fn exporters<S>(stream: &TlsStream<S>) -> Result<([u8; 16], [u8; 32]), PairingError> {
    let export = |stream: &TlsStream<S>, sid, label: &[u8]| match stream {
        TlsStream::Client(client) => client.get_ref().1.export_keying_material(sid, label, None),
        TlsStream::Server(server) => server.get_ref().1.export_keying_material(sid, label, None),
    };
    let sid = export(stream, [0u8; 16], b"EXPORTER-cairn-box-setup-sid-v1")?;
    let label = b"EXPORTER-cairn-box-setup-v1";
    let context = match stream {
        TlsStream::Client(client) => client
            .get_ref()
            .1
            .export_keying_material([0u8; 32], label, None),
        TlsStream::Server(server) => server
            .get_ref()
            .1
            .export_keying_material([0u8; 32], label, None),
    }?;
    Ok((sid, context))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn identity() -> Identity {
        let cert = rcgen::generate_simple_self_signed(vec!["box-setup.invalid".into()]).unwrap();
        Identity::new(
            cert.cert.der().clone(),
            rustls::pki_types::PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der()).into(),
        )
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
            let (client, server) = tokio::join!(attempt, accept(box_io, &box_key, None));
            assert!(client.is_err());
            assert!(server.is_err());
        }
    }
}
