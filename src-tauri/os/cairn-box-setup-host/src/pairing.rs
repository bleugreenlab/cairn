use std::time::Duration;

use cairn_box_setup::wire::Sequence;
use cairn_box_setup::{pair, resume, Identity, Offer, Paired, ResumePin};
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

pub struct Session<S> {
    pub link: SessionLink,
    pub paired: Paired<S>,
    pub sequence: Sequence,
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
                next.state = SetupState::Paired;
                next.act_json = None;
                next.ceremony_id = None;
                next.executor_id = None;
                next.replaces_executor_id = None;
                next.removal_json = None;
            }
        })
        .await
    }
}
