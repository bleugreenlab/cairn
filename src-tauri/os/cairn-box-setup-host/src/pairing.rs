use std::time::Duration;

use cairn_box_setup::erase::{await_erase_ready, BeforeErase, EraseReady};
use cairn_box_setup::wire::{self, FromBox, Sequence, ToBox};
use cairn_box_setup::{pair, resume, Identity, Offer, Paired, ResumePin};
use cairn_common::cairnos_act::PAIRED_LIFETIME;
use cairn_db::storage::box_setups::{BoxSetup, SetupState};
use cairn_secret_store::box_setup_custody::CustodyError;
use tokio::io::{AsyncRead, AsyncWrite};

use crate::host::{approved_act, Host, HostError};

// WHY: only a completed pairing or resume makes one, and the next connection ends it, so a report cannot be credited to a box that did not send it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionLink {
    pub(crate) setup_id: String,
    pub(crate) connection: Option<u64>,
}

impl SessionLink {
    fn to(row: &BoxSetup) -> Self {
        Self {
            setup_id: row.id.clone(),
            connection: row.connection,
        }
    }

    pub fn setup_id(&self) -> &str {
        &self.setup_id
    }
}

// WHY: the stream stays private, so a handler cannot answer proceed on it except through ReadyToErase, which records it first.
pub struct Session<S> {
    pub(crate) link: SessionLink,
    pub(crate) paired: Paired<S>,
    pub(crate) sequence: Sequence,
}

#[must_use]
pub enum BeforeProceed<'a, S> {
    Ready(ReadyToErase<'a, S>),
    StickRemoved,
}

#[must_use]
pub struct ReadyToErase<'a, S> {
    ready: EraseReady<'a, S>,
    link: &'a SessionLink,
}

impl<S: AsyncRead + AsyncWrite + Unpin> ReadyToErase<'_, S> {
    pub async fn proceed(self, host: &Host) -> Result<(), HostError> {
        let link = self.link;
        self.ready
            .proceed(|answer_by| host.record_proceed(link, answer_by))
            .await
    }

    pub async fn cancel(self) -> Result<(), HostError> {
        Ok(self.ready.cancel().await?)
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> Session<S> {
    pub fn link(&self) -> &SessionLink {
        &self.link
    }

    pub async fn send(&mut self, message: &ToBox) -> Result<(), HostError> {
        self.sequence.to_box(message)?;
        Ok(wire::send(&mut self.paired, message).await?)
    }

    pub async fn receive(&mut self) -> Result<FromBox, HostError> {
        let message = wire::receive(&mut self.paired).await?;
        self.sequence.from_box(&message)?;
        Ok(message)
    }

    pub async fn await_erase_ready(&mut self) -> Result<BeforeProceed<'_, S>, HostError> {
        let link = &self.link;
        Ok(
            match await_erase_ready(&mut self.paired, &mut self.sequence).await? {
                BeforeErase::Ready(ready) => BeforeProceed::Ready(ReadyToErase { ready, link }),
                BeforeErase::StickRemoved => BeforeProceed::StickRemoved,
            },
        )
    }
}

impl<S> Session<S> {
    fn new(row: &BoxSetup, paired: Paired<S>) -> Self {
        Self {
            link: SessionLink::to(row),
            paired,
            sequence: sequence_from(row),
        }
    }
}

fn sequence_from(row: &BoxSetup) -> Sequence {
    let install = approved_act(row).is_some_and(|act| act.is_install());
    match row.state {
        SetupState::Proceeding | SetupState::Installed => Sequence::resumed_after_proceed(),
        SetupState::Ticketed if install => Sequence::resumed_after_proceed(),
        SetupState::Ticketed | SetupState::Approved => Sequence::resumed_after_join_approval(),
        SetupState::Waiting | SetupState::Paired | SetupState::Joined | SetupState::Closed => {
            Sequence::paired()
        }
    }
}

pub(crate) fn await_new_approval(next: &mut BoxSetup) {
    next.state = SetupState::Paired;
    next.box_challenge = None;
    next.box_challenge_for = None;
    next.act_json = None;
    next.ceremony_id = None;
    next.executor_id = None;
    next.replaces_executor_id = None;
    next.removal_json = None;
}

fn connected(next: &mut BoxSetup, now_ms: i64) {
    next.connected_at_ms = Some(now_ms);
    next.connection = Some(next.revision + 1);
    next.box_challenge = None;
    next.box_challenge_for = None;
}

impl Host {
    pub async fn pair<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        id: &str,
        io: S,
        identity: &Identity,
    ) -> Result<Session<S>, HostError> {
        let _connecting = self.connect(id)?;
        self.current(id).await?;
        let (paired, row) = pair(io, identity, |offer| self.admit(id, offer)).await?;
        Ok(Session::new(&row, paired))
    }

    pub(crate) async fn admit(&self, id: &str, offer: Offer) -> Result<BoxSetup, HostError> {
        loop {
            let row = self.current(id).await?;
            let (setup, digest) = (id.to_owned(), offer.token_digest);
            let known = offer.setup_id == id
                && self
                    .custody(move |tx| {
                        Ok(tx
                            .get(&setup)
                            .and_then(|held| held.token.as_ref())
                            .is_some_and(|token| token.matches(&digest)))
                    })
                    .await?;
            if !known {
                self.current(id).await?;
                return Err(HostError::WrongToken);
            }
            let admitted = match row.box_pin {
                None => {
                    let now = self.now()?.wall_ms;
                    self.change(&row, |next| {
                        connected(next, now);
                        next.state = SetupState::Paired;
                        next.box_pin = Some(offer.box_pin);
                        next.expires_at_ms = now + PAIRED_LIFETIME.as_millis() as i64;
                    })
                    .await
                }
                Some(pin) if pin == offer.box_pin => self.reconnected(&row).await,
                Some(_) if row.other_box_tried => Err(HostError::StickUsed),
                Some(_) => self
                    .change(&row, |next| next.other_box_tried = true)
                    .await
                    .and(Err(HostError::StickUsed)),
            };
            match admitted {
                Err(HostError::Custody(CustodyError::Stale)) => continue,
                admitted => return admitted,
            }
        }
    }

    pub async fn resume<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        id: &str,
        io: S,
        identity: &Identity,
    ) -> Result<Session<S>, HostError> {
        let _connecting = self.connect(id)?;
        let (row, idle_ms) = self.current_and_idle(id).await?;
        let peer = row.box_pin.ok_or(HostError::WrongStep(row.state))?;
        let pin = ResumePin::from_stored(peer, Duration::from_millis(idle_ms));
        let paired = resume(io, identity, pin).await?;
        let row = self.reconnected(&row).await?;
        Ok(Session::new(&row, paired))
    }

    // WHY: the box's challenge belonged to the old connection, so an approval it never acted on must be asked for again; a join it accepted or an install past proceed stands.
    async fn reconnected(&self, row: &BoxSetup) -> Result<BoxSetup, HostError> {
        let now = self.now()?.wall_ms;
        self.change(row, |next| {
            connected(next, now);
            if next.state == SetupState::Approved && !next.approval_accepted {
                await_new_approval(next);
            }
        })
        .await
    }
}
