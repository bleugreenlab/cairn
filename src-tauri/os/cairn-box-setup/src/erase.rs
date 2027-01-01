use std::future::Future;
use std::io;
use std::time::{Duration, Instant};

use cairn_common::operator_act::{
    canonical_cairnos_erase, check_cairnos_erase_inventory, encode_cairnos_install, CairnosDisk,
    CairnosInstall,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::approval::{
    ApprovalError, ApprovalSession, Authorized, ChallengePurpose, SignedApproval,
};
use crate::image::VerifiedImage;
use crate::wire::{receive_after, FromBox, Sequence};
use crate::{Paired, PairingError};

pub const ERASE_COUNTDOWN: Duration = Duration::from_secs(30);
const PROCEED_TIMEOUT: Duration = Duration::from_secs(10);
const READY: u8 = 0x51;
const PROCEED: u8 = 0x52;
const CANCEL: u8 = 0x53;

#[derive(Debug, thiserror::Error)]
pub enum EraseError {
    #[error(transparent)]
    Approval(#[from] ApprovalError),
    #[error("The staged image is not the image named by the signed install act")]
    Image,
    #[error("The disk descriptors no longer match the signed install act")]
    Disks,
    #[error("Erase was cancelled or the orchestrator did not give live permission")]
    Cancelled,
    #[error("The box stopped waiting after it said it was ready; nothing was erased, and this connection must be dropped")]
    Unanswered,
    #[error(transparent)]
    Sequence(#[from] PairingError),
    #[error("Could not generate a fresh proceed challenge")]
    Random,
    #[error("The box setup connection or disk operation failed")]
    Io(#[from] io::Error),
}

pub trait ExclusiveDisk {
    fn read_descriptor(&mut self) -> io::Result<CairnosDisk<'_>>;
}

pub trait DiskAccess {
    type Exclusive: ExclusiveDisk;

    fn open_exclusive(&mut self, approved: &CairnosDisk<'_>) -> io::Result<Self::Exclusive>;
    fn inventory_serials(&mut self) -> io::Result<Vec<String>>;
}

#[must_use]
pub struct ErasePermit<D> {
    image: VerifiedImage,
    disks: Vec<D>,
}

impl<D: ExclusiveDisk> ErasePermit<D> {
    pub fn erase(
        mut self,
        write: impl FnOnce(&VerifiedImage, &mut [D]) -> io::Result<()>,
    ) -> io::Result<()> {
        write(&self.image, &mut self.disks)
    }
}

impl ApprovalSession {
    pub fn issue_install_challenge<S>(
        &mut self,
        paired: &Paired<S>,
        image: &VerifiedImage,
    ) -> Result<[u8; 32], ApprovalError> {
        self.check_connection(paired)?;
        self.issue_challenge(&paired.channel, image_challenge(image))
    }
}

fn image_challenge(image: &VerifiedImage) -> ChallengePurpose {
    let release = image.release();
    ChallengePurpose::Install {
        digest: *release.digest(),
        sequence: release.sequence(),
    }
}

pub struct EraseChannel<'a, S> {
    pub paired: &'a mut Paired<S>,
    pub sequence: &'a mut Sequence,
}

// WHY: on Cancelled the connection still works, so the box may report a removed stick on it. On Unanswered it does not, because the orchestrator may have recorded proceed.
pub async fn authorize_erase<S, D, C>(
    session: &mut ApprovalSession,
    channel: EraseChannel<'_, S>,
    act: &CairnosInstall<'_>,
    signed: SignedApproval<'_>,
    image: VerifiedImage,
    disks: &mut D,
    cancelled: C,
) -> Result<ErasePermit<D::Exclusive>, EraseError>
where
    S: AsyncRead + AsyncWrite + Unpin,
    D: DiskAccess,
    C: Future<Output = ()>,
{
    let EraseChannel { paired, sequence } = channel;
    session.check_connection(paired)?;
    let deadline = session.consume_challenge(
        &paired.channel,
        act.target.box_challenge,
        image_challenge(&image),
    )?;
    let audience = session.audience(&act.target, signed.installation_id)?;
    let encoded = encode_cairnos_install(
        act,
        audience,
        signed.act_challenge,
        &disks.inventory_serials()?,
    )
    .map_err(ApprovalError::from)?;
    session.verify(&encoded, signed.ceremony_id, signed.proof)?;
    let release = image.release();
    if release.digest() != act.image_digest
        || release.sequence() != act.image_sequence
        || release.version() != act.image_version
        || release.channel().as_str() != act.image_channel
        || release.architecture().as_str() != act.image_architecture
    {
        return Err(EraseError::Image);
    }

    if deadline.saturating_duration_since(Instant::now()) <= ERASE_COUNTDOWN {
        return Err(ApprovalError::Challenge.into());
    }
    let proceeded = tokio::select! {
        biased;
        () = cancelled => Err(EraseError::Cancelled),
        result = live_proceed(paired, sequence, deadline) => result,
    };
    if paired.abandoned {
        return Err(EraseError::Unanswered);
    }
    proceeded?;
    let mut opened: Vec<_> = act
        .erase
        .iter()
        .map(|disk| disks.open_exclusive(disk))
        .collect::<io::Result<_>>()?;
    let live: Vec<_> = opened
        .iter_mut()
        .map(ExclusiveDisk::read_descriptor)
        .collect::<io::Result<_>>()?;
    let expected = canonical_cairnos_erase(act.erase).map_err(ApprovalError::from)?;
    let actual = canonical_cairnos_erase(&live).map_err(|_| EraseError::Disks)?;
    let serials = disks.inventory_serials()?;
    if actual != expected || check_cairnos_erase_inventory(&live, &serials).is_err() {
        return Err(EraseError::Disks);
    }
    if Instant::now() >= deadline {
        return Err(ApprovalError::Challenge.into());
    }
    session.authorized = Some(Authorized::Install);
    Ok(ErasePermit {
        image,
        disks: opened,
    })
}

// WHY: it is dropped when the countdown is cancelled, so leaving without an answer has to be recorded here.
struct Asking<'a, S> {
    paired: &'a mut Paired<S>,
    answered: bool,
}

impl<S> Drop for Asking<'_, S> {
    fn drop(&mut self) {
        self.paired.abandoned |= !self.answered;
    }
}

async fn live_proceed<S: AsyncRead + AsyncWrite + Unpin>(
    paired: &mut Paired<S>,
    sequence: &mut Sequence,
    deadline: Instant,
) -> Result<(), EraseError> {
    tokio::time::sleep(ERASE_COUNTDOWN).await;
    let remaining = deadline
        .saturating_duration_since(Instant::now())
        .min(PROCEED_TIMEOUT);
    if remaining.is_zero() {
        return Err(EraseError::Cancelled);
    }
    let mut ready = [0; 33];
    ready[0] = READY;
    getrandom::fill(&mut ready[1..]).map_err(|_| EraseError::Random)?;
    sequence.ready()?;
    let mut asking = Asking {
        paired,
        answered: false,
    };
    let mut response = [0; 33];
    tokio::time::timeout(remaining, async {
        asking.paired.write_all(&ready).await?;
        asking.paired.flush().await?;
        asking.paired.read_exact(&mut response).await
    })
    .await
    .map_err(|_| EraseError::Unanswered)??;
    let proceed = match response[0] {
        PROCEED => true,
        CANCEL => false,
        _ => return Err(EraseError::Unanswered),
    };
    if response[1..] != ready[1..] {
        return Err(EraseError::Unanswered);
    }
    asking.answered = true;
    sequence.decided(proceed)?;
    if proceed {
        Ok(())
    } else {
        Err(EraseError::Cancelled)
    }
}

#[must_use]
pub struct EraseReady<'a, S> {
    paired: &'a mut Paired<S>,
    sequence: &'a mut Sequence,
    response: [u8; 33],
}

#[must_use]
pub enum BeforeErase<'a, S> {
    Ready(EraseReady<'a, S>),
    StickRemoved,
}

// WHY: a message starts with the high byte of a length of at most 64 KiB, which is always zero, so it cannot be taken for a ready signal.
const _: () = assert!(crate::wire::MAX_MESSAGE_BYTES < 1 << 24);

pub async fn await_erase_ready<'a, S: AsyncRead + AsyncWrite + Unpin>(
    paired: &'a mut Paired<S>,
    sequence: &'a mut Sequence,
) -> Result<BeforeErase<'a, S>, EraseError> {
    if paired.box_certificate.is_some() {
        return Err(EraseError::Cancelled);
    }
    let mut response = [0; 33];
    response[0] = paired.read_u8().await?;
    if response[0] != READY {
        let message: FromBox = receive_after(response[0], paired).await?;
        sequence.from_box(&message)?;
        return match message {
            FromBox::StickRemoved {} => Ok(BeforeErase::StickRemoved),
            _ => Err(PairingError::Protocol.into()),
        };
    }
    paired.read_exact(&mut response[1..]).await?;
    sequence.ready()?;
    Ok(BeforeErase::Ready(EraseReady {
        paired,
        sequence,
        response,
    }))
}

impl<S: AsyncRead + AsyncWrite + Unpin> EraseReady<'_, S> {
    pub async fn decide(mut self, proceed: bool) -> Result<(), EraseError> {
        self.response[0] = if proceed { PROCEED } else { CANCEL };
        self.paired.write_all(&self.response).await?;
        self.paired.flush().await?;
        self.sequence.decided(proceed)?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "erase_tests.rs"]
mod tests;
