use std::collections::HashSet;
use std::io::{self, Read, Seek, Write};
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};

use async_trait::async_trait;
use cairn_box_setup::act::{Proposal, SetupAct};
use cairn_box_setup::announce::plain;
use cairn_box_setup::contract::{
    act_text, agent_brief, BoxReport, ClosedReason, Connected, Download, SetupState, SetupStatus,
};
use cairn_box_setup::seed::Seed;
use cairn_box_setup::wire::{Reported, StageRefusal};
use cairn_common::owner_only;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncWrite};

use crate::address::{parse, AddressRefused, BoxAddress, OwnNetwork};
use crate::iso::VerifiedIso;
use crate::media::{erase_seed, read_seed, Media};
use crate::reach::{keep_trying, Try, Unreached};
use crate::relay::relay;

const REMEMBERED: usize = 32;

pub trait Carrier: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Carrier for T {}

#[async_trait]
pub trait Orchestrator: Send + Sync {
    async fn make_stick(&self) -> Result<Seed, String>;
    async fn pair(&self, id: &str, address: SocketAddr, relay: bool) -> Result<Connected, String>;
    async fn resume(&self, id: &str, address: SocketAddr, relay: bool)
        -> Result<Connected, String>;
    async fn ask_for_removal(&self, id: &str) -> Result<(), String>;
    async fn cancel(&self, id: &str) -> Result<(), String>;
    async fn status(&self, id: &str) -> Result<SetupStatus, String>;
    // WHY: None when the orchestrator runs on this machine or offers no stream, so there is nothing for this machine to carry.
    async fn relay_stream(&self, id: &str) -> Result<Option<Box<dyn Carrier>>, String>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Medium {
    Stick,
    Image,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Kept {
    setup_id: String,
    stick_id: String,
    medium: Medium,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    listen: bool,
    setups: Vec<Kept>,
}

// WHY: this file holds only ids. The token exists on the stick and, as a hash, on the orchestrator.
pub struct Setups {
    path: PathBuf,
    record: Record,
}

#[derive(Debug, thiserror::Error)]
pub enum ConnectError {
    #[error(transparent)]
    Address(#[from] AddressRefused),
    #[error(transparent)]
    Unreached(#[from] Unreached),
    #[error("{0}")]
    Refused(String),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DiskView {
    pub model: String,
    pub serial: Option<String>,
    pub size_bytes: u64,
    pub can_erase: bool,
    pub holds: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum ReportView {
    Install {
        model: String,
        cores: u32,
        memory_bytes: u64,
        route_tested: bool,
        disks: Vec<DiskView>,
    },
    Join {
        image_version: String,
        system_disk: String,
        route_tested: bool,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(
    tag = "state",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum DownloadView {
    Running {
        received_bytes: u64,
        total_bytes: u64,
    },
    Refused {
        reason: StageRefusal,
    },
    Ready,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct View {
    pub id: String,
    pub stick_id: String,
    pub medium: Medium,
    pub state: SetupState,
    pub closed_reason: Option<ClosedReason>,
    pub may_have_erased: bool,
    pub another_box_tried: bool,
    pub approval_keys_changed: bool,
    pub removal_asked: bool,
    pub removed_when_asked: bool,
    pub expires_at_ms: i64,
    pub report: Option<ReportView>,
    pub download: Option<DownloadView>,
    pub box_name: Option<String>,
    pub approval: Option<Approval>,
    pub countdown_ms_left: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum Approval {
    Ready { text: String },
    Refused { reason: String },
}

fn shown(text: &Reported) -> String {
    plain(text.unverified())
}

impl From<&BoxReport> for ReportView {
    fn from(report: &BoxReport) -> Self {
        match report {
            BoxReport::Join { installed } => Self::Join {
                image_version: shown(&installed.image_version),
                system_disk: shown(&installed.system_disk),
                route_tested: installed.route_tested,
            },
            BoxReport::Install { hardware } => Self::Install {
                model: shown(&hardware.model),
                cores: hardware.cores,
                memory_bytes: hardware.memory_bytes,
                route_tested: hardware.route_tested,
                disks: hardware
                    .disks
                    .iter()
                    .map(|disk| DiskView {
                        model: shown(&disk.model),
                        serial: disk.serial.as_ref().map(shown),
                        size_bytes: disk.size_bytes,
                        can_erase: disk.serial.as_ref().is_some_and(|serial| {
                            !serial.unverified().trim().is_empty()
                                && hardware
                                    .disks
                                    .iter()
                                    .filter(|other| other.serial.as_ref() == Some(serial))
                                    .count()
                                    == 1
                        }),
                        holds: disk
                            .partitions
                            .iter()
                            .filter_map(|partition| {
                                partition.label.as_ref().or(partition.filesystem.as_ref())
                            })
                            .map(shown)
                            .collect(),
                    })
                    .collect(),
            },
        }
    }
}

impl View {
    fn new(kept: &Kept, status: &SetupStatus) -> Self {
        let approval = status
            .proposal
            .as_ref()
            .filter(|_| status.state == SetupState::Paired)
            .map(|proposal| match draft(status, proposal) {
                Ok((_, text)) => Approval::Ready { text },
                Err(reason) => Approval::Refused { reason },
            });
        Self {
            id: status.setup_id.clone(),
            stick_id: kept.stick_id.clone(),
            medium: kept.medium,
            state: status.state,
            closed_reason: status.closed_reason,
            may_have_erased: status.may_have_erased(),
            another_box_tried: status.another_box_tried_the_stick,
            approval_keys_changed: status.approval_keys_changed,
            removal_asked: status.stick_removal_asked,
            removed_when_asked: status.stick_removed_when_asked,
            expires_at_ms: status.expires_at_ms,
            report: status.report.as_ref().map(ReportView::from),
            download: status.download.as_ref().map(|download| match download {
                Download::Running {
                    received_bytes,
                    total_bytes,
                } => DownloadView::Running {
                    received_bytes: *received_bytes,
                    total_bytes: *total_bytes,
                },
                Download::Refused { reason } => DownloadView::Refused { reason: *reason },
                Download::Ready { .. } => DownloadView::Ready,
            }),
            box_name: status
                .proposal
                .as_ref()
                .map(|proposal| plain(&proposal.box_name)),
            approval,
            countdown_ms_left: status.countdown_ms_left,
        }
    }
}

fn draft(status: &SetupStatus, proposal: &Proposal) -> Result<(SetupAct, String), String> {
    let act = status
        .draft_act(proposal)
        .map_err(|error| error.to_string())?;
    let text = act_text(&act, &status.installation_id).map_err(|error| error.to_string())?;
    Ok((act, text))
}

impl Setups {
    pub fn load(home: &Path) -> io::Result<Self> {
        let path = home.join("clients").join("box-setup.json");
        let record = match owner_only::read(&path)? {
            None => Record::default(),
            Some(bytes) => serde_json::from_slice(&bytes)?,
        };
        Ok(Self { path, record })
    }

    fn save(&self) -> Result<(), String> {
        serde_json::to_vec(&self.record)
            .map_err(io::Error::from)
            .and_then(|bytes| owner_only::replace(&self.path, &bytes))
            .map_err(|error| format!("Cairn could not save its list of setup sticks: {error}"))
    }

    pub fn may_listen(&self) -> bool {
        self.record.listen
    }

    pub fn allow_listening(&mut self) -> Result<(), String> {
        self.record.listen = true;
        self.save()
    }

    pub fn stick_ids(&self) -> HashSet<String> {
        self.record
            .setups
            .iter()
            .map(|kept| kept.stick_id.clone())
            .collect()
    }

    pub fn ids(&self) -> Vec<String> {
        self.record
            .setups
            .iter()
            .map(|kept| kept.setup_id.clone())
            .collect()
    }

    fn kept(&self, id: &str) -> Result<&Kept, String> {
        self.record
            .setups
            .iter()
            .find(|kept| kept.setup_id == id)
            .ok_or_else(|| "This Mac didn't start that setup".to_owned())
    }

    pub fn owns(&self, id: &str) -> Result<(), String> {
        self.kept(id).map(drop)
    }

    pub fn forget(&mut self, id: &str) -> Result<(), String> {
        self.record.setups.retain(|kept| kept.setup_id != id);
        self.save()
    }

    pub fn view(&self, status: &SetupStatus) -> Result<View, String> {
        Ok(View::new(self.kept(&status.setup_id)?, status))
    }

    pub fn made(&mut self, made: Made) -> Result<(), String> {
        if self.record.setups.len() >= REMEMBERED {
            self.record.setups.remove(0);
        }
        self.record.setups.push(Kept {
            setup_id: made.setup_id,
            stick_id: made.stick_id,
            medium: made.medium,
        });
        self.save()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Made {
    pub setup_id: String,
    pub stick_id: String,
    pub medium: Medium,
}

// WHY: a token that may have reached a half-written stick is retired, so a failed or cancelled write never leaves one that works.
pub async fn make<F>(
    orchestrator: &dyn Orchestrator,
    installer: Option<VerifiedIso>,
    medium: Medium,
    write: F,
) -> Result<Made, String>
where
    F: FnOnce(Media) -> Result<(), String> + Send + 'static,
{
    let seed = orchestrator.make_stick().await?;
    let made = Made {
        setup_id: seed.setup_id.clone(),
        stick_id: seed.stick_id.clone(),
        medium,
    };
    let wrote = tokio::task::spawn_blocking(move || {
        let media = match installer {
            Some(iso) => Media::installer(iso, &seed),
            None => Media::seed_only(&seed),
        }
        .map_err(|error| error.to_string())?;
        write(media)
    })
    .await
    .unwrap_or_else(|_| Err("Writing ended unexpectedly".into()));
    if let Err(error) = wrote {
        return Err(match orchestrator.cancel(&made.setup_id).await {
            Ok(()) => error,
            Err(_) => format!(
                "{error}. Its one-use code could not be cancelled and stops working within 24 hours"
            ),
        });
    }
    Ok(made)
}

// WHY: the stick itself names its setup, and only the orchestrator knows whether that setup is over. A stick made on another Mac, or one whose setup can't be looked up, is left alone.
pub async fn erase_finished<D>(
    orchestrator: &dyn Orchestrator,
    mut disk: D,
    length: u64,
) -> Result<(), String>
where
    D: Read + Write + Seek + Send + 'static,
{
    let ended = |_| "That ended unexpectedly".to_owned();
    let (mut disk, setup_id, installation_id) = tokio::task::spawn_blocking(move || {
        let seed =
            read_seed(&mut disk, length).map_err(|error| format!("{error}. Nothing was erased"))?;
        Ok::<_, String>((disk, seed.setup_id.clone(), seed.installation_id.clone()))
    })
    .await
    .map_err(ended)??;
    let status = orchestrator.status(&setup_id).await.map_err(|error| {
        format!(
            "Cairn can't tell whether that stick's setup is over, so nothing was erased: {error}"
        )
    })?;
    if status.setup_id != setup_id || status.installation_id != installation_id {
        return Err("That stick was made by another Cairn. Nothing was erased".into());
    }
    if !status.state.is_over() {
        return Err("That stick's setup isn't over. Nothing was erased".into());
    }
    tokio::task::spawn_blocking(move || {
        erase_seed(&mut disk, length).map_err(|error| error.to_string())
    })
    .await
    .map_err(ended)?
}

pub async fn connect(
    orchestrator: &dyn Orchestrator,
    id: &str,
    address: &str,
) -> Result<(), ConnectError> {
    let own = OwnNetwork::read().map_err(|error| ConnectError::Refused(error.to_string()))?;
    connect_from(orchestrator, id, parse(address)?, &|address, executors| {
        BoxAddress::check(address, &own, executors)
    })
    .await
}

type Check<'a> =
    dyn Fn(SocketAddr, &[IpAddr]) -> Result<BoxAddress, AddressRefused> + Send + Sync + 'a;

async fn connect_from(
    orchestrator: &dyn Orchestrator,
    id: &str,
    address: SocketAddr,
    check: &Check<'_>,
) -> Result<(), ConnectError> {
    check(address, &[])?;
    let status = orchestrator
        .status(id)
        .await
        .map_err(ConnectError::Refused)?;
    let first = status.state == SetupState::Waiting;
    keep_trying(|| attempt(orchestrator, id, address, first, check)).await
}

async fn ask(
    orchestrator: &dyn Orchestrator,
    id: &str,
    address: SocketAddr,
    first: bool,
    relay: bool,
) -> Result<Connected, String> {
    if first {
        orchestrator.pair(id, address, relay).await
    } else {
        orchestrator.resume(id, address, relay).await
    }
}

async fn attempt(
    orchestrator: &dyn Orchestrator,
    id: &str,
    address: SocketAddr,
    first: bool,
    check: &Check<'_>,
) -> Try<(), ConnectError> {
    let refused = |error: String| Try::Stop(ConnectError::Refused(error));
    let executors = match ask(orchestrator, id, address, first, false).await {
        Ok(Connected::Connected) => return Try::Done(()),
        Ok(Connected::Busy) => return Try::Again,
        Ok(Connected::OwnMachine) => return Try::Stop(AddressRefused::Executor.into()),
        Ok(Connected::Unreachable { executor_addresses }) => executor_addresses,
        Err(error) => return refused(error),
    };
    let to = match check(address, &executors) {
        Ok(to) => to,
        Err(error) => return Try::Stop(error.into()),
    };
    let carrier = match orchestrator.relay_stream(id).await {
        Ok(Some(carrier)) => carrier,
        Ok(None) => return Try::Again,
        Err(error) => return refused(error),
    };
    // WHY: the relay lives as long as the box's session, so it outlives this attempt once the orchestrator is connected.
    let mut carrying = cairn_common::task::spawn(async move { relay(carrier, &to).await });
    tokio::select! {
        answered = ask(orchestrator, id, address, first, true) => match answered {
            Ok(Connected::Connected) => Try::Done(()),
            Ok(Connected::OwnMachine) => {
                carrying.abort();
                Try::Stop(AddressRefused::Executor.into())
            }
            Ok(_) => {
                carrying.abort();
                Try::Again
            }
            Err(error) => {
                carrying.abort();
                refused(error)
            }
        },
        ended = &mut carrying => match ended {
            Ok(Err(Unreached::LocalNetworkBlocked)) => {
                Try::Stop(Unreached::LocalNetworkBlocked.into())
            }
            _ => Try::Again,
        },
    }
}

// WHY: the text the operator was looking at is compared with the act drafted now, so a proposal changed in between is never signed unseen.
pub fn act_to_sign(status: &SetupStatus, seen: &str) -> Result<(SetupAct, String), String> {
    let proposal = status
        .proposal
        .as_ref()
        .ok_or("There is nothing to approve yet")?;
    let (act, text) = draft(status, proposal)?;
    if text != seen {
        return Err("What you were shown has changed. Read it again before you approve".into());
    }
    Ok((act, text))
}

pub fn brief(status: &SetupStatus) -> Result<String, String> {
    status
        .report
        .as_ref()
        .map(agent_brief)
        .ok_or_else(|| "The box hasn't described itself yet".into())
}

#[cfg(test)]
#[path = "setups_tests.rs"]
mod tests;
