use std::future::Future;
use std::io;
use std::time::{Duration, Instant};

use cairn_common::operator_act::{
    canonical_cairnos_erase, check_cairnos_erase_inventory, encode_cairnos_install, CairnosDisk,
    CairnosInstall,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::approval::{ApprovalError, ApprovalSession, ChallengePurpose, SignedApproval};
use crate::image::VerifiedImage;
use crate::Paired;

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

pub async fn authorize_erase<S, D, C>(
    session: &mut ApprovalSession,
    paired: &mut Paired<S>,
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
    tokio::select! {
        biased;
        () = cancelled => return Err(EraseError::Cancelled),
        result = live_proceed(paired, deadline) => result?,
    }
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
    Ok(ErasePermit {
        image,
        disks: opened,
    })
}

async fn live_proceed<S: AsyncRead + AsyncWrite + Unpin>(
    paired: &mut Paired<S>,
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
    tokio::time::timeout(remaining, async {
        paired.write_all(&ready).await?;
        paired.flush().await?;
        let mut response = [0; 33];
        paired.read_exact(&mut response).await?;
        ready[0] = PROCEED;
        if response != ready {
            return Err(EraseError::Cancelled);
        }
        Ok(())
    })
    .await
    .unwrap_or(Err(EraseError::Cancelled))
}

#[must_use]
pub struct EraseReady<'a, S> {
    paired: &'a mut Paired<S>,
    response: [u8; 33],
}

pub async fn await_erase_ready<S: AsyncRead + AsyncWrite + Unpin>(
    paired: &mut Paired<S>,
) -> Result<EraseReady<'_, S>, EraseError> {
    if paired.box_certificate.is_some() {
        return Err(EraseError::Cancelled);
    }
    let mut response = [0; 33];
    paired.read_exact(&mut response).await?;
    if response[0] != READY {
        return Err(EraseError::Cancelled);
    }
    Ok(EraseReady { paired, response })
}

impl<S: AsyncRead + AsyncWrite + Unpin> EraseReady<'_, S> {
    pub async fn decide(mut self, proceed: bool) -> Result<(), EraseError> {
        self.response[0] = if proceed { PROCEED } else { CANCEL };
        self.paired.write_all(&self.response).await?;
        self.paired.flush().await?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "erase_tests.rs"]
mod tests;
