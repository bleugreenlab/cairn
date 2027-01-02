use tokio::io::{AsyncRead, AsyncWrite};

use crate::address::BoxAddress;
use crate::reach::{dial, Unreached};

// WHY: the session's TLS ends at the orchestrator and the box, so this carries only ciphertext. It takes a checked address and no other instruction, so an orchestrator cannot use the Mac to reach anything else.
pub async fn relay<S>(mut orchestrator: S, to: &BoxAddress) -> Result<(), Unreached>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut to_box = dial(to).await?;
    if let Err(error) = tokio::io::copy_bidirectional(&mut orchestrator, &mut to_box).await {
        log::debug!("the box setup relay ended: {}", error.kind());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll};

    use cairn_box_setup::{pair, BoxPairing, Identity, PairingError, StickToken};
    use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer};
    use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, ReadBuf};
    use tokio::net::TcpListener;

    const SETUP: &str = "bxs_0123456789abcdef0123456789abcdef";

    fn identity() -> Identity {
        let keys = rcgen::generate_simple_self_signed(vec!["box-setup.invalid".into()]).unwrap();
        Identity::new(
            CertificateDer::from(keys.cert.der().to_vec()),
            PrivatePkcs8KeyDer::from(keys.signing_key.serialize_der()).into(),
        )
    }

    struct Watched {
        inner: DuplexStream,
        carried: Arc<Mutex<Vec<u8>>>,
    }

    impl AsyncRead for Watched {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            let before = buf.filled().len();
            let result = Pin::new(&mut self.inner).poll_read(cx, buf);
            self.carried
                .lock()
                .unwrap()
                .extend_from_slice(&buf.filled()[before..]);
            result
        }
    }

    impl AsyncWrite for Watched {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            self.carried.lock().unwrap().extend_from_slice(bytes);
            Pin::new(&mut self.inner).poll_write(cx, bytes)
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_flush(cx)
        }

        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_shutdown(cx)
        }
    }

    fn holds(carried: &[u8], secret: &[u8]) -> bool {
        carried.windows(secret.len()).any(|window| window == secret)
    }

    #[tokio::test]
    async fn the_box_pairs_with_the_orchestrator_and_the_mac_sees_only_ciphertext() {
        const SAID: &[u8] = b"the hardware summary";
        let orchestrator = identity();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let to = BoxAddress::unchecked(listener.local_addr().unwrap());
        let token = StickToken::new([0x5a; 32]);
        let expected = token.digest();
        let pairing = BoxPairing::new(
            identity(),
            SETUP,
            &token,
            vec![orchestrator.fingerprint()],
            [0; 32],
        )
        .unwrap();
        let box_side = cairn_common::task::spawn(async move {
            let mut paired = pairing
                .accept(listener.accept().await.unwrap().0)
                .await
                .unwrap();
            paired.write_all(SAID).await.unwrap();
            paired.flush().await.unwrap();
            paired.read_u8().await.unwrap()
        });
        let (near, far) = tokio::io::duplex(64 * 1024);
        let carried = Arc::new(Mutex::new(Vec::new()));
        let watched = Watched {
            inner: far,
            carried: carried.clone(),
        };
        let relaying = cairn_common::task::spawn(async move { relay(watched, &to).await });
        let (mut paired, ()) = pair(near, &orchestrator, |offer| async move {
            if offer.token_digest == expected {
                Ok(())
            } else {
                Err(PairingError::Refused)
            }
        })
        .await
        .unwrap();
        let mut said = [0; SAID.len()];
        paired.read_exact(&mut said).await.unwrap();
        assert_eq!(said, SAID);
        paired.write_u8(9).await.unwrap();
        paired.flush().await.unwrap();
        assert_eq!(box_side.await.unwrap(), 9);
        drop(paired);
        relaying.await.unwrap().unwrap();

        let carried = carried.lock().unwrap();
        assert!(carried.len() > 1000);
        for secret in [&[0x5a; 32][..], SETUP.as_bytes(), SAID] {
            assert!(!holds(&carried, secret));
        }
    }

    #[tokio::test]
    async fn a_mac_that_answers_for_the_box_is_never_given_the_token() {
        let token = StickToken::new([0x5a; 32]);
        let pairing = BoxPairing::new(
            identity(),
            SETUP,
            &token,
            vec![identity().fingerprint()],
            [0; 32],
        )
        .unwrap();
        let (near, far) = tokio::io::duplex(64 * 1024);
        let stranger = identity();
        let asked = pair(near, &stranger, |_| async { Ok::<_, PairingError>(()) });
        let (orchestrator, answered) = tokio::join!(asked, pairing.accept(far));
        assert!(orchestrator.is_err() && answered.is_err());
    }

    #[tokio::test]
    async fn a_box_that_is_not_there_is_reported_and_nothing_is_carried() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let to = BoxAddress::unchecked(listener.local_addr().unwrap());
        drop(listener);
        let (near, _far) = tokio::io::duplex(16);
        assert_eq!(relay(near, &to).await, Err(Unreached::BusyOrUnreachable));
    }
}
