use std::future::Future;
use std::io;
use std::time::Duration;

use cairn_common::operator_act::{
    check_cairnos_erase_inventory, encode_cairnos_install, ordered_cairnos_disks, CairnosDisk,
    CairnosDiskUse, CairnosInstall,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::approval::{
    time_left, ApprovalError, ApprovalSession, Authorized, ChallengePurpose, SignedApproval,
};
use crate::clock::Tick;
use crate::image::VerifiedImage;
use crate::pairing::Held;
use crate::wire::{receive_after, FromBox, Sequence};
use crate::{Paired, PairingError};

pub const ERASE_COUNTDOWN: Duration = Duration::from_secs(30);
const PROCEED_TIMEOUT: Duration = Duration::from_secs(10);
// WHY: the orchestrator's answer must still cross the network after it is recorded, before the box's own PROCEED_TIMEOUT.
const RECORD_WINDOW: Duration = Duration::from_secs(6);
// WHY: once the box says it is ready the orchestrator may record proceed, and an approval that ran out after that would strand the setup. So the box is ready only if its whole wait and the disk checks still fit.
const LEFT_WHEN_READY: Duration = Duration::from_secs(60);
const READY: u8 = 0x51;
const PROCEED: u8 = 0x52;
const CANCEL: u8 = 0x53;

#[derive(Debug, thiserror::Error)]
pub enum EraseError {
    #[error(transparent)]
    Approval(#[from] ApprovalError),
    #[error("The staged image is not the image named by the signed install act")]
    Image,
    #[error("The disks changed after the install was approved. Nothing was erased, and the install needs a new approval")]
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

// WHY: the order disks arrive in is not signed, so each one carries the use its operator approved.
pub struct ApprovedDisk<D> {
    pub disk_use: CairnosDiskUse,
    pub disk: D,
}

#[must_use]
pub struct ErasePermit<D> {
    image: VerifiedImage,
    disks: Vec<ApprovedDisk<D>>,
}

impl<D: ExclusiveDisk> ErasePermit<D> {
    pub fn erase(
        mut self,
        write: impl FnOnce(&VerifiedImage, &mut [ApprovedDisk<D>]) -> io::Result<()>,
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

fn open_approved<D: DiskAccess>(
    disks: &mut D,
    erase: &[CairnosDisk<'_>],
) -> Result<Vec<ApprovedDisk<D::Exclusive>>, EraseError> {
    let approved = ordered_cairnos_disks(erase).map_err(ApprovalError::from)?;
    let mut opened = approved
        .iter()
        .map(|approved| {
            Ok(ApprovedDisk {
                disk_use: approved.use_,
                disk: disks.open_exclusive(approved)?,
            })
        })
        .collect::<io::Result<Vec<_>>>()?;
    for (opened, approved) in opened.iter_mut().zip(&approved) {
        if opened.disk.read_descriptor()? != *approved {
            return Err(EraseError::Disks);
        }
    }
    check_cairnos_erase_inventory(&approved, &disks.inventory_serials()?)
        .map_err(|_| EraseError::Disks)?;
    Ok(opened)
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
    let issued = session.consume_challenge(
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

    if time_left(issued) < ERASE_COUNTDOWN + LEFT_WHEN_READY {
        return Err(ApprovalError::Challenge.into());
    }
    // WHY: set first, so it also holds if this future is dropped after the ready signal.
    session.no_permit = true;
    let proceeded = tokio::select! {
        biased;
        () = cancelled => Err(EraseError::Cancelled),
        result = live_proceed(paired, sequence, issued) => result,
    };
    if paired.abandoned {
        return Err(EraseError::Unanswered);
    }
    session.no_permit = proceeded.is_ok();
    let _held = proceeded?;
    let opened = open_approved(disks, act.erase)?;
    if time_left(issued).is_zero() {
        return Err(ApprovalError::Challenge.into());
    }
    session.authorized = Some(Authorized::Install);
    session.no_permit = false;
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
    issued: Tick,
) -> Result<Held, EraseError> {
    tokio::time::sleep(ERASE_COUNTDOWN).await;
    if time_left(issued) < LEFT_WHEN_READY {
        return Err(ApprovalError::Challenge.into());
    }
    let held = paired.hold().ok_or(ApprovalError::ConnectionReplaced)?;
    let mut ready = [0; 33];
    ready[0] = READY;
    getrandom::fill(&mut ready[1..]).map_err(|_| EraseError::Random)?;
    sequence.ready()?;
    let mut asking = Asking {
        paired,
        answered: false,
    };
    let mut response = [0; 33];
    tokio::time::timeout(PROCEED_TIMEOUT, async {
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
        Ok(held)
    } else {
        Err(EraseError::Cancelled)
    }
}

#[must_use]
pub struct EraseReady<'a, S> {
    paired: &'a mut Paired<S>,
    sequence: &'a mut Sequence,
    response: [u8; 33],
    answer_by: AnswerBy,
}

#[derive(Clone, Copy, Debug)]
pub struct AnswerBy {
    asked: Option<Tick>,
    within: Duration,
}

impl AnswerBy {
    pub fn within(within: Duration) -> Self {
        Self {
            asked: Tick::now(),
            within,
        }
    }

    pub fn passed(&self) -> bool {
        self.asked
            .and_then(Tick::elapsed)
            .is_none_or(|elapsed| elapsed >= self.within)
    }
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
    let answer_by = AnswerBy::within(RECORD_WINDOW);
    paired.read_exact(&mut response[1..]).await?;
    sequence.ready()?;
    Ok(BeforeErase::Ready(EraseReady {
        paired,
        sequence,
        response,
        answer_by,
    }))
}

impl<S: AsyncRead + AsyncWrite + Unpin> EraseReady<'_, S> {
    // WHY: this crate cannot see the orchestrator's record, so the pairing host wraps this in its own type, where `record` is always the durable change for this connection's setup. Here `record` runs first. If it fails nothing is answered, because the record may still have been written, and the box erases nothing without an answer.
    pub async fn proceed<E, F, Recorded>(self, record: F) -> Result<(), E>
    where
        E: From<EraseError>,
        F: FnOnce(AnswerBy) -> Recorded,
        Recorded: Future<Output = Result<(), E>>,
    {
        record(self.answer_by).await?;
        self.answer(true).await.map_err(E::from)
    }

    pub async fn cancel(self) -> Result<(), EraseError> {
        self.answer(false).await
    }

    async fn answer(mut self, proceed: bool) -> Result<(), EraseError> {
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
