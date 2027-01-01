use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as SyncMutex};
use std::task::{Context as TaskContext, Poll};
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::sync::{Mutex, Semaphore};
use tokio_rustls::TlsStream;
use zeroize::Zeroizing;

use crate::tls::{self, HANDSHAKE_TIMEOUT};
use crate::{Fingerprint, Identity, PairingError};

pub const RESUME_IDLE: Duration = Duration::from_secs(7200);
pub const SETUP_ID_BYTES: usize = 36;
const VERSION: u8 = 2;
const PAIR: u8 = 1;
const RESUME: u8 = 2;
const ACCEPTED: u8 = 1;
const REFUSED: u8 = 2;
const OFFER_BYTES: usize = SETUP_ID_BYTES + 32;
const MAX_CONNECTIONS: usize = 4;

// WHY: no Debug or Display, so a token cannot reach a log through its holder.
pub struct StickToken(Zeroizing<[u8; 32]>);

impl StickToken {
    pub fn new(bytes: [u8; 32]) -> Self {
        Self(Zeroizing::new(bytes))
    }

    pub fn generate() -> Result<Self, PairingError> {
        let mut bytes = Zeroizing::new([0; 32]);
        getrandom::fill(bytes.as_mut()).map_err(|_| PairingError::Random)?;
        Ok(Self(bytes))
    }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    pub fn digest(&self) -> [u8; 32] {
        Sha256::digest(self.0.as_ref()).into()
    }
}

// WHY: no Debug, so the token's hash cannot reach a log.
#[derive(Clone, PartialEq, Eq)]
pub struct Offer {
    pub setup_id: String,
    pub token_digest: [u8; 32],
    pub box_pin: Fingerprint,
}

#[derive(Clone, Copy, Debug)]
pub struct ResumePin {
    pub peer: Fingerprint,
    observed: Instant,
    idle_when_observed: Duration,
}

impl ResumePin {
    // WHY: idle time is kept beside the Instant, not subtracted from it, because the result can precede the monotonic clock's origin just after a reboot.
    pub fn from_stored(peer: Fingerprint, idle: Duration) -> Self {
        Self {
            peer,
            observed: Instant::now(),
            idle_when_observed: idle,
        }
    }

    pub fn idle(&self) -> Option<Duration> {
        Instant::now()
            .checked_duration_since(self.observed)?
            .checked_add(self.idle_when_observed)
    }
}

#[derive(Clone)]
struct LivePin {
    peer: Fingerprint,
    activity: Arc<SyncMutex<Instant>>,
    approval_session_claimed: Arc<AtomicBool>,
}

impl LivePin {
    fn new(peer: Fingerprint) -> Self {
        Self {
            peer,
            activity: Arc::new(SyncMutex::new(Instant::now())),
            approval_session_claimed: Arc::default(),
        }
    }

    fn record_activity(&self) {
        *self
            .activity
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Instant::now();
    }

    fn snapshot(&self) -> ResumePin {
        ResumePin {
            peer: self.peer,
            observed: *self
                .activity
                .lock()
                .unwrap_or_else(|error| error.into_inner()),
            idle_when_observed: Duration::ZERO,
        }
    }
}

pub struct Paired<S> {
    stream: TlsStream<S>,
    pin: LivePin,
    pub(crate) box_certificate: Option<Fingerprint>,
    pub(crate) channel: Arc<()>,
    pub(crate) abandoned: bool,
}

fn abandoned() -> io::Error {
    io::Error::new(
        io::ErrorKind::BrokenPipe,
        "the box stopped waiting for an answer on this connection",
    )
}

impl<S> Paired<S> {
    fn orchestrator(stream: TlsStream<S>, peer: Fingerprint) -> Self {
        Self {
            stream,
            pin: LivePin::new(peer),
            box_certificate: None,
            channel: Arc::new(()),
            abandoned: false,
        }
    }

    pub fn pin(&self) -> ResumePin {
        self.pin.snapshot()
    }

    pub(crate) fn claim_approval_session(&self) -> bool {
        !self
            .pin
            .approval_session_claimed
            .swap(true, Ordering::SeqCst)
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncRead for Paired<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.abandoned {
            return Poll::Ready(Err(abandoned()));
        }
        let before = buf.filled().len();
        let result = Pin::new(&mut self.stream).poll_read(cx, buf);
        if matches!(result, Poll::Ready(Ok(()))) && buf.filled().len() > before {
            self.pin.record_activity();
        }
        result
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncWrite for Paired<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.abandoned {
            return Poll::Ready(Err(abandoned()));
        }
        let result = Pin::new(&mut self.stream).poll_write(cx, bytes);
        if matches!(result, Poll::Ready(Ok(n)) if n != 0) {
            self.pin.record_activity();
        }
        result
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

pub struct BoxPairing {
    identity: Identity,
    offer: Zeroizing<[u8; OFFER_BYTES]>,
    pins: Vec<Fingerprint>,
    connections: Semaphore,
    paired: Mutex<Option<LivePin>>,
}

impl BoxPairing {
    pub fn new(
        identity: Identity,
        setup_id: &str,
        token: &StickToken,
        pins: Vec<Fingerprint>,
    ) -> Result<Self, PairingError> {
        if !(1..=2).contains(&pins.len()) || !is_setup_id(setup_id.as_bytes()) {
            return Err(PairingError::Protocol);
        }
        let mut offer = Zeroizing::new([0; OFFER_BYTES]);
        offer[..SETUP_ID_BYTES].copy_from_slice(setup_id.as_bytes());
        offer[SETUP_ID_BYTES..].copy_from_slice(token.as_bytes());
        Ok(Self {
            identity,
            offer,
            pins,
            connections: Semaphore::new(MAX_CONNECTIONS),
            paired: Mutex::new(None),
        })
    }

    pub async fn accept<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        io: S,
    ) -> Result<Paired<S>, PairingError> {
        let _connection = self
            .connections
            .try_acquire()
            .map_err(|_| PairingError::Busy)?;
        let pins = {
            let paired = self.paired.try_lock().map_err(|_| PairingError::Busy)?;
            paired
                .as_ref()
                .map_or_else(|| self.pins.clone(), |pin| vec![pin.peer])
        };
        tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
            // WHY: accept returns only after the orchestrator's certificate and signature are checked, so nothing is written to a peer that is not pinned.
            let mut stream = tls::accept(io, &self.identity, pins).await?;
            let peer = tls::peer_fingerprint(&stream)?;
            let request = read::<2, _>(&mut stream).await?;
            let mut paired = self.paired.try_lock().map_err(|_| PairingError::Busy)?;
            if paired.as_ref().is_some_and(|pin| pin.peer != peer) {
                return Err(PairingError::Protocol);
            }
            match (parse_request(request)?, paired.as_ref()) {
                (Request::Resume, Some(pin)) => {
                    check_idle(pin.snapshot())?;
                    send(&mut stream, &[ACCEPTED]).await?;
                }
                (Request::Resume, None) => {
                    send(&mut stream, &[REFUSED]).await?;
                    return Err(PairingError::Refused);
                }
                // WHY: a paired box offers its token again to the orchestrator it is pinned to, because that orchestrator may have lost the connection before it heard the outcome.
                (Request::Pair, _) => {
                    send(&mut stream, self.offer.as_ref()).await?;
                    match read::<1, _>(&mut stream).await? {
                        [ACCEPTED] => {}
                        [REFUSED] => return Err(PairingError::Refused),
                        _ => return Err(PairingError::Protocol),
                    }
                }
            }
            let pin = paired.get_or_insert_with(|| LivePin::new(peer)).clone();
            pin.record_activity();
            Ok(Paired {
                stream,
                pin,
                box_certificate: Some(self.identity.fingerprint()),
                channel: Arc::new(()),
                abandoned: false,
            })
        })
        .await
        .map_err(|_| PairingError::Timeout)?
    }
}

// WHY: admit must have made its decision durable before it returns, because the box is told "accepted" straight afterwards. It is dropped at the deadline, so an unfinished write must be able to complete on its own.
pub async fn pair<S, T, E, F, Admitted>(
    io: S,
    identity: &Identity,
    admit: F,
) -> Result<(Paired<S>, T), E>
where
    S: AsyncRead + AsyncWrite + Unpin,
    E: From<PairingError>,
    F: FnOnce(Offer) -> Admitted,
    Admitted: Future<Output = Result<T, E>>,
{
    tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
        let mut stream = tls::connect(io, identity, None).await?;
        let box_pin = tls::peer_fingerprint(&stream)?;
        send(&mut stream, &[VERSION, PAIR]).await?;
        let offer = parse_offer(
            &Zeroizing::new(read::<OFFER_BYTES, _>(&mut stream).await?),
            box_pin,
        )?;
        match admit(offer).await {
            Ok(admitted) => {
                send(&mut stream, &[ACCEPTED]).await?;
                Ok((Paired::orchestrator(stream, box_pin), admitted))
            }
            Err(error) => {
                let _ = send(&mut stream, &[REFUSED]).await;
                Err(error)
            }
        }
    })
    .await
    .unwrap_or_else(|_| Err(PairingError::Timeout.into()))
}

pub async fn resume<S: AsyncRead + AsyncWrite + Unpin>(
    io: S,
    identity: &Identity,
    pin: ResumePin,
) -> Result<Paired<S>, PairingError> {
    check_idle(pin)?;
    tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
        let mut stream = tls::connect(io, identity, Some(vec![pin.peer])).await?;
        send(&mut stream, &[VERSION, RESUME]).await?;
        match read::<1, _>(&mut stream).await? {
            [ACCEPTED] => Ok(Paired::orchestrator(stream, pin.peer)),
            [REFUSED] => Err(PairingError::Refused),
            _ => Err(PairingError::Protocol),
        }
    })
    .await
    .map_err(|_| PairingError::Timeout)?
}

fn check_idle(pin: ResumePin) -> Result<(), PairingError> {
    match pin.idle() {
        Some(idle) if idle < RESUME_IDLE => Ok(()),
        _ => Err(PairingError::Timeout),
    }
}

async fn send<S: AsyncWrite + Unpin>(stream: &mut S, bytes: &[u8]) -> Result<(), PairingError> {
    stream.write_all(bytes).await?;
    stream.flush().await?;
    Ok(())
}

async fn read<const N: usize, S: AsyncRead + Unpin>(
    stream: &mut S,
) -> Result<[u8; N], PairingError> {
    let mut bytes = [0; N];
    stream.read_exact(&mut bytes).await?;
    Ok(bytes)
}

#[derive(Debug, PartialEq, Eq)]
enum Request {
    Pair,
    Resume,
}

fn parse_request(request: [u8; 2]) -> Result<Request, PairingError> {
    match request {
        [VERSION, PAIR] => Ok(Request::Pair),
        [VERSION, RESUME] => Ok(Request::Resume),
        _ => Err(PairingError::Protocol),
    }
}

fn is_setup_id(bytes: &[u8]) -> bool {
    bytes.len() == SETUP_ID_BYTES
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'_')
}

fn parse_offer(bytes: &[u8; OFFER_BYTES], box_pin: Fingerprint) -> Result<Offer, PairingError> {
    let (setup_id, token) = bytes.split_at(SETUP_ID_BYTES);
    if !is_setup_id(setup_id) {
        return Err(PairingError::Protocol);
    }
    Ok(Offer {
        setup_id: setup_id.iter().map(|byte| char::from(*byte)).collect(),
        token_digest: Sha256::digest(token).into(),
        box_pin,
    })
}

#[cfg(test)]
#[path = "pairing_tests.rs"]
pub(crate) mod tests;
