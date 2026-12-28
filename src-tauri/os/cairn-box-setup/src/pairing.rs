use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as SyncMutex};
use std::task::{Context as TaskContext, Poll};
use std::time::Instant;

use pake_cpace::{CPace, ChannelIdentifier, NetworkEncoder, Packet, BIG_Y_BYTES};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::sync::{Mutex, Semaphore};
use tokio_rustls::TlsStream;
use zeroize::{Zeroize, Zeroizing};

use crate::session::{self, RESUME_IDLE};
use crate::tls::{self, HANDSHAKE_TIMEOUT};
use crate::{
    BootCodes, ConsoleCode, Fingerprint, Identity, PairingError, StickAttempts, TypedAttempts,
};

const VERSION: u8 = 1;
const CODE: u8 = 1;
const STICK: u8 = 2;
const RESUME: u8 = 3;
const ORCHESTRATOR: u8 = 1;
const BOX: u8 = 2;
const ALREADY_PAIRED: u8 = 3;
const MESSAGE_BYTES: usize = 1 + BIG_Y_BYTES;
const MAX_CONNECTIONS: usize = 4;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PairingMode {
    Code,
    Stick,
}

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
}

pub enum PairingSecret<'a> {
    Code {
        code: &'a ConsoleCode,
        attempts: &'a mut TypedAttempts,
    },
    Stick {
        token: &'a StickToken,
        attempts: &'a mut StickAttempts,
    },
}

#[derive(Clone, Copy, Debug)]
pub struct ResumePin {
    pub peer: Fingerprint,
    pub last_activity: Instant,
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
            last_activity: *self
                .activity
                .lock()
                .unwrap_or_else(|error| error.into_inner()),
        }
    }
}

pub struct Paired<S> {
    stream: TlsStream<S>,
    pin: LivePin,
    pub(crate) box_context: Option<(Fingerprint, PairingMode)>,
    pub(crate) channel: Arc<()>,
}

impl<S> Paired<S> {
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

enum BoxSecret {
    Code(BootCodes),
    Stick {
        token: StickToken,
        pins: Vec<Fingerprint>,
        attempts: StickAttempts,
    },
}

pub struct BoxPairing {
    identity: Identity,
    connections: Semaphore,
    state: Mutex<BoxState>,
}

struct BoxState {
    secret: BoxSecret,
    paired: Option<LivePin>,
}

impl BoxPairing {
    pub fn code(identity: Identity, codes: BootCodes) -> Self {
        Self::new(identity, BoxSecret::Code(codes))
    }

    pub fn stick(
        identity: Identity,
        token: StickToken,
        pins: Vec<Fingerprint>,
    ) -> Result<Self, PairingError> {
        if !(1..=2).contains(&pins.len()) {
            return Err(PairingError::Protocol);
        }
        Ok(Self::new(
            identity,
            BoxSecret::Stick {
                token,
                pins,
                attempts: StickAttempts::default(),
            },
        ))
    }

    fn new(identity: Identity, secret: BoxSecret) -> Self {
        Self {
            identity,
            connections: Semaphore::new(MAX_CONNECTIONS),
            state: Mutex::new(BoxState {
                secret,
                paired: None,
            }),
        }
    }

    pub async fn display_new_code<T>(
        &self,
        display: impl FnOnce(&ConsoleCode) -> T,
    ) -> Result<T, PairingError> {
        let mut state = self.state.lock().await;
        if state.paired.is_some() {
            return Err(PairingError::AlreadyPaired);
        }
        match &mut state.secret {
            BoxSecret::Code(codes) => Ok(display(codes.issue()?)),
            BoxSecret::Stick { .. } => Err(PairingError::Protocol),
        }
    }

    pub async fn rearm_from_console(&self) -> Result<(), PairingError> {
        let mut state = self.state.lock().await;
        if state.paired.is_some() {
            return Err(PairingError::AlreadyPaired);
        }
        match &mut state.secret {
            BoxSecret::Code(codes) => Ok(codes.rearm_at(Instant::now())?),
            BoxSecret::Stick { .. } => Err(PairingError::Protocol),
        }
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
            let state = self.state.try_lock().map_err(|_| PairingError::Busy)?;
            match (state.paired.as_ref(), &state.secret) {
                (Some(pin), _) => Some(vec![pin.peer]),
                (None, BoxSecret::Stick { pins, .. }) => Some(pins.clone()),
                (None, BoxSecret::Code(_)) => None,
            }
        };
        tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
            let mut stream = tls::accept(io, &self.identity, pins).await?;
            let peer = tls::peer_fingerprint(&stream)?;
            let header = read::<3, _>(&mut stream).await?;
            let mut state = self.state.try_lock().map_err(|_| PairingError::Busy)?;
            match (parse_header(header)?, state.paired.as_ref()) {
                (Request::Resume, Some(pin)) if peer == pin.peer => {
                    check_idle(pin.snapshot())?;
                    send(&mut stream, &[VERSION]).await?;
                }
                (Request::Pair(..), Some(pin)) if peer == pin.peer => {
                    read::<MESSAGE_BYTES, _>(&mut stream).await?;
                    send(&mut stream, &[ALREADY_PAIRED; MESSAGE_BYTES]).await?;
                    return Err(PairingError::AlreadyPaired);
                }
                (Request::Pair(mode, length), None) => {
                    let a = read::<MESSAGE_BYTES, _>(&mut stream).await?;
                    let context = Context::new(&stream, peer, self.identity.fingerprint())?;
                    let password = match (&state.secret, mode) {
                        (BoxSecret::Code(codes), PairingMode::Code) => {
                            let code = codes.code_at(Instant::now())?;
                            if code.digits().len() != usize::from(length) {
                                return Err(PairingError::Protocol);
                            }
                            code.digits()
                        }
                        (BoxSecret::Stick { token, pins, .. }, PairingMode::Stick)
                            if pins.contains(&peer) =>
                        {
                            token.0.as_ref()
                        }
                        _ => return Err(PairingError::Protocol),
                    };
                    let cpace = context.cpace::<BOX>(mode, length, password)?;
                    let (message, _) =
                        CPace::responder_process_message::<RoleMessage<ORCHESTRATOR>>(a.to_vec())
                            .map_err(|_| PairingError::Authentication)?;
                    let b = cpace.message().to_vec();
                    let negotiation = message
                        .finish(cpace)
                        .map_err(|_| PairingError::Authentication)?;
                    let expiry = match &mut state.secret {
                        BoxSecret::Code(codes) => Some(codes.charge_before_b(Instant::now())?),
                        BoxSecret::Stick { attempts, .. } => {
                            attempts.budget().charge()?;
                            None
                        }
                    };
                    send(&mut stream, &b).await?;
                    let proof = read::<64, _>(&mut stream).await?;
                    let response = negotiation.tag();
                    let result = negotiation.verify_tag(&proof);
                    let _key = Zeroizing::new(result.map_err(|_| PairingError::Authentication)?);
                    if expiry.is_some_and(|deadline| Instant::now() >= deadline) {
                        return Err(crate::SessionError::CodeExpired.into());
                    }
                    send(&mut stream, &response).await?;
                    match &mut state.secret {
                        BoxSecret::Code(codes) => codes.paired(),
                        BoxSecret::Stick { token, .. } => token.0.zeroize(),
                    }
                }
                _ => return Err(PairingError::Protocol),
            }
            let pin = state
                .paired
                .get_or_insert_with(|| LivePin::new(peer))
                .clone();
            pin.record_activity();
            let mode = match &state.secret {
                BoxSecret::Code(_) => PairingMode::Code,
                BoxSecret::Stick { .. } => PairingMode::Stick,
            };
            Ok(Paired {
                stream,
                pin,
                box_context: Some((self.identity.fingerprint(), mode)),
                channel: Arc::new(()),
            })
        })
        .await
        .map_err(|_| PairingError::Timeout)?
    }
}

pub async fn pair<S: AsyncRead + AsyncWrite + Unpin>(
    io: S,
    identity: &Identity,
    secret: PairingSecret<'_>,
) -> Result<Paired<S>, PairingError> {
    let (mode, length, password, mut budget) = match secret {
        PairingSecret::Code { code, attempts } => (
            PairingMode::Code,
            code.digits().len() as u8,
            code.digits(),
            attempts.budget(),
        ),
        PairingSecret::Stick { token, attempts } => {
            (PairingMode::Stick, 0, token.0.as_ref(), attempts.budget())
        }
    };
    budget.check()?;
    let mut proof_sent = false;
    let result = tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
        let mut stream = tls::connect(io, identity, None).await?;
        let peer = tls::peer_fingerprint(&stream)?;
        let context = Context::new(&stream, identity.fingerprint(), peer)?;
        let cpace = context.cpace::<ORCHESTRATOR>(mode, length, password)?;
        send(&mut stream, &[VERSION, mode.byte(), length]).await?;
        send(&mut stream, cpace.message()).await?;
        let b = read::<MESSAGE_BYTES, _>(&mut stream).await?;
        if b[0] == ALREADY_PAIRED {
            return Err(PairingError::AlreadyPaired);
        }
        let (negotiation, _) = cpace
            .initiator_process_message::<RoleMessage<BOX>>(b.to_vec())
            .map_err(|_| PairingError::Authentication)?;
        if negotiation.own_message()[1..] == negotiation.other_message()[1..] {
            return Err(PairingError::Authentication);
        }
        budget.charge()?;
        proof_sent = true;
        send(&mut stream, &negotiation.tag()).await?;
        let proof = read::<64, _>(&mut stream)
            .await
            .map_err(|_| PairingError::Unconfirmed)?;
        let _key = Zeroizing::new(
            negotiation
                .verify_tag(&proof)
                .map_err(|_| PairingError::Authentication)?,
        );
        Ok(Paired {
            stream,
            pin: LivePin::new(peer),
            box_context: None,
            channel: Arc::new(()),
        })
    })
    .await;
    result.unwrap_or(Err(if proof_sent {
        PairingError::Unconfirmed
    } else {
        PairingError::Timeout
    }))
}

pub async fn resume<S: AsyncRead + AsyncWrite + Unpin>(
    io: S,
    identity: &Identity,
    pin: ResumePin,
) -> Result<Paired<S>, PairingError> {
    check_idle(pin)?;
    tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
        let mut stream = tls::connect(io, identity, Some(vec![pin.peer])).await?;
        send(&mut stream, &[VERSION, RESUME, 0]).await?;
        if read::<1, _>(&mut stream).await? != [VERSION] {
            return Err(PairingError::Protocol);
        }
        Ok(Paired {
            stream,
            pin: LivePin::new(pin.peer),
            box_context: None,
            channel: Arc::new(()),
        })
    })
    .await
    .map_err(|_| PairingError::Timeout)?
}

fn check_idle(pin: ResumePin) -> Result<(), PairingError> {
    let age = Instant::now()
        .checked_duration_since(pin.last_activity)
        .ok_or(PairingError::Timeout)?;
    if age >= RESUME_IDLE {
        Err(PairingError::Timeout)
    } else {
        Ok(())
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

enum Request {
    Pair(PairingMode, u8),
    Resume,
}

fn parse_header(header: [u8; 3]) -> Result<Request, PairingError> {
    match header {
        [VERSION, CODE, length] => {
            session::validate_length(length)?;
            Ok(Request::Pair(PairingMode::Code, length))
        }
        [VERSION, STICK, 0] => Ok(Request::Pair(PairingMode::Stick, 0)),
        [VERSION, RESUME, 0] => Ok(Request::Resume),
        _ => Err(PairingError::Protocol),
    }
}

impl PairingMode {
    fn byte(self) -> u8 {
        match self {
            Self::Code => CODE,
            Self::Stick => STICK,
        }
    }

    fn name(self) -> &'static [u8] {
        match self {
            Self::Code => b"code",
            Self::Stick => b"stick",
        }
    }
}

struct Context {
    sid: [u8; 16],
    exporter: [u8; 32],
    orchestrator: Fingerprint,
    box_certificate: Fingerprint,
}

impl Context {
    fn new<S>(
        stream: &TlsStream<S>,
        orchestrator: Fingerprint,
        box_certificate: Fingerprint,
    ) -> Result<Self, PairingError> {
        let (sid, exporter) = tls::exporters(stream)?;
        Ok(Self {
            sid,
            exporter,
            orchestrator,
            box_certificate,
        })
    }

    fn cpace<const ROLE: u8>(
        &self,
        mode: PairingMode,
        length: u8,
        secret: &[u8],
    ) -> Result<CPace, PairingError> {
        let length = [length];
        let extra_context: &[&[u8]] = &[
            b"cairn.box-setup.v1",
            mode.name(),
            &self.exporter,
            &self.orchestrator,
            &self.box_certificate,
            &length,
        ];
        let channel = ChannelIdentifier {
            id_a: b"cairn orchestrator",
            id_b: b"cairn box",
            extra_context,
        };
        CPace::new(&self.sid, secret, &channel, &RoleMessage::<ROLE>)
            .map_err(|_| PairingError::Authentication)
    }
}

// WHY: cpace confirms a key with a MAC over the sender's message alone, so without a role byte a peer that reflects message A can also reflect its proof.
struct RoleMessage<const ROLE: u8>;

impl<const ROLE: u8> NetworkEncoder for RoleMessage<ROLE> {
    fn network_encode_with(&self, point: &Packet) -> Vec<u8> {
        [&[ROLE], point.as_slice()].concat()
    }

    fn network_decode_from(message: &[u8]) -> Result<(Self, Packet), pake_cpace::Error> {
        match message {
            [role, point @ ..] if *role == ROLE => point
                .try_into()
                .map(|point| (Self, point))
                .map_err(|_| pake_cpace::Error::InvalidMsgSize),
            _ => Err(pake_cpace::Error::InvalidMsgSize),
        }
    }
}

#[cfg(test)]
#[path = "pairing_tests.rs"]
mod tests;
