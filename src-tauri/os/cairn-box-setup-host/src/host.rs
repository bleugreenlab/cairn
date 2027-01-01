use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use cairn_box_setup::act::SetupAct;
use cairn_box_setup::{Fingerprint, PairingError, StickToken, RESUME_IDLE};
use cairn_common::operator_act::{Audience, Challenge, OperatorActType};
use cairn_common::security_key::RP_ID;
use cairn_db::storage::box_setups::{
    self, BoxSetup, ChallengeFor, ClosedReason, DoesNotFit, SetupState,
};
use cairn_db::storage::security_key_ceremonies::{
    self as ceremonies, CeremonyContext, CeremonyId, CeremonyState,
};
use cairn_db::storage::security_keys::SecurityKeyScope;
use cairn_db::storage::LocalDb;
use cairn_secret_store::box_setup_custody::{
    BoxSetupCustody, Custody, CustodyError, Ended, Moment, TokenDigest,
};

use crate::grant::{
    GrantIssuer, GrantRefused, GrantRequest, RemovalOrder, Replacement, Ticket, TICKET_LIFETIME,
};
use crate::pairing::SessionLink;

pub const APPROVE_COMMAND: &str = "box_setup_approve";
const STICK_LIFETIME_MS: i64 = 24 * 60 * 60 * 1000;
const REMOVAL_WINDOW_MS: i64 = 60 * 1000;
const MAX_OPEN_SETUPS: usize = 16;

#[derive(Debug, thiserror::Error)]
pub enum HostError {
    #[error(transparent)]
    Custody(CustodyError),
    #[error("The box setup record could not be read or written: {0}")]
    Record(String),
    #[error(transparent)]
    Pairing(#[from] PairingError),
    #[error("This box setup is no longer open")]
    NotOpen(Option<ClosedReason>),
    #[error("This box setup is already connecting to a box or making its ticket")]
    Busy,
    #[error("This connection to the box was replaced by a later one")]
    ConnectionReplaced,
    #[error("This box setup is not ready for that step")]
    WrongStep(SetupState),
    #[error("Too many box setups are open; cancel one first")]
    TooMany,
    #[error("The box did not present this setup stick's token")]
    WrongToken,
    #[error("This setup stick was already used, by a copy of it or by your own box before it restarted; make a new stick")]
    StickUsed,
    #[error("This setup stick was used twice, by a copy of it or by your own box after a restart; make a new stick before approving")]
    OtherBoxTried,
    #[error("The approval does not match this box setup")]
    ApprovalMismatch,
    #[error("This cannot be recorded for the box setup: {0}")]
    DoesNotFit(#[from] DoesNotFit),
    #[error("Erasing may have started, so this setup can no longer be cancelled")]
    TooLate,
    #[error(transparent)]
    Grant(#[from] GrantRefused),
}

impl From<CustodyError> for HostError {
    fn from(error: CustodyError) -> Self {
        match error {
            CustodyError::NotOpen => Self::NotOpen(None),
            other => Self::Custody(other),
        }
    }
}

pub(crate) fn record(error: impl std::fmt::Display) -> HostError {
    HostError::Record(error.to_string())
}

pub(crate) fn approved_act(row: &BoxSetup) -> Option<SetupAct> {
    serde_json::from_str(row.act_json.as_deref()?).ok()
}

fn kind(act: &SetupAct) -> ChallengeFor {
    if act.is_install() {
        ChallengeFor::Install
    } else {
        ChallengeFor::Join
    }
}

// WHY: no Debug, because it carries the token.
pub struct StickSeed {
    pub setup_id: String,
    pub stick_id: String,
    pub token: StickToken,
    pub installation_id: String,
    pub orchestrator_pins: Vec<Fingerprint>,
    pub expires_at_ms: i64,
}

#[derive(Clone, Debug)]
pub struct Approval {
    pub act: SetupAct,
    pub ceremony_id: String,
    pub executor_id: String,
    pub removal: Option<RemovalOrder>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Status {
    pub state: SetupState,
    pub closed_reason: Option<ClosedReason>,
    pub another_box_tried_the_stick: bool,
    pub stick_removed_when_asked: bool,
    pub expires_at_ms: i64,
}

impl Status {
    pub fn warning(&self) -> Option<&'static str> {
        if !self.another_box_tried_the_stick {
            return None;
        }
        Some(match self.state {
            SetupState::Waiting | SetupState::Paired | SetupState::Approved => {
                "Another machine tried this setup stick. Make a new stick before you go on."
            }
            SetupState::Proceeding
            | SetupState::Installed
            | SetupState::Ticketed
            | SetupState::Joined
            | SetupState::Closed => {
                "Another machine tried this setup stick. If the machine that joined is not the one you set up, remove it."
            }
        })
    }
}

pub(crate) struct Inner {
    db: Arc<LocalDb>,
    custody: Arc<BoxSetupCustody>,
    scope: SecurityKeyScope,
    grants: Arc<dyn GrantIssuer>,
    connecting: Mutex<HashSet<String>>,
    #[cfg(test)]
    pub(crate) between_reads: Mutex<Option<Pause>>,
    #[cfg(test)]
    pub(crate) between_writes: Mutex<Option<Pause>>,
}

#[cfg(test)]
pub(crate) type Pause = (
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
);

#[derive(Clone)]
pub struct Host {
    pub(crate) inner: Arc<Inner>,
}

#[cfg(test)]
async fn pause(at: &Mutex<Option<Pause>>) {
    let pause = at
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .take();
    if let Some((reached, go_on)) = pause {
        let _ = reached.send(());
        let _ = go_on.await;
    }
}

pub(crate) struct Connecting {
    host: Host,
    id: String,
}

impl Drop for Connecting {
    fn drop(&mut self) {
        self.host.connecting().remove(&self.id);
    }
}

impl Host {
    pub fn new(
        db: Arc<LocalDb>,
        custody: Arc<BoxSetupCustody>,
        scope: SecurityKeyScope,
        grants: Arc<dyn GrantIssuer>,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                db,
                custody,
                scope,
                grants,
                connecting: Mutex::new(HashSet::new()),
                #[cfg(test)]
                between_reads: Mutex::new(None),
                #[cfg(test)]
                between_writes: Mutex::new(None),
            }),
        }
    }

    fn connecting(&self) -> std::sync::MutexGuard<'_, HashSet<String>> {
        self.inner
            .connecting
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn connect(&self, id: &str) -> Result<Connecting, HostError> {
        if !self.connecting().insert(id.to_owned()) {
            return Err(HostError::Busy);
        }
        Ok(Connecting {
            host: self.clone(),
            id: id.to_owned(),
        })
    }

    pub(crate) fn now(&self) -> Result<Moment, HostError> {
        Ok(self.inner.custody.now()?)
    }

    pub(crate) async fn custody<T: Send + 'static>(
        &self,
        apply: impl FnOnce(
                &mut cairn_secret_store::box_setup_custody::CustodyTransaction<'_>,
            ) -> Result<T, CustodyError>
            + Send
            + 'static,
    ) -> Result<T, HostError> {
        let custody = self.inner.custody.clone();
        tokio::task::spawn_blocking(move || custody.transact(apply))
            .await
            .map_err(record)?
            .map_err(HostError::from)
    }

    pub(crate) async fn stored(&self, id: &str) -> Result<BoxSetup, HostError> {
        box_setups::get(&self.inner.db, id)
            .await
            .map_err(record)?
            .ok_or(HostError::NotOpen(None))
    }

    async fn forget(&self, id: &str) -> Result<(), HostError> {
        let setup = id.to_owned();
        self.custody(move |tx| Ok(tx.remove(&setup))).await?;
        Ok(())
    }

    pub(crate) async fn close(
        &self,
        row: &BoxSetup,
        reason: ClosedReason,
    ) -> Result<HostError, HostError> {
        self.close_if(row, |_| true, reason).await
    }

    async fn close_if(
        &self,
        row: &BoxSetup,
        still: impl FnOnce(&Custody) -> bool + Send + 'static,
        reason: ClosedReason,
    ) -> Result<HostError, HostError> {
        self.change_if(row, still, |next| next.close(reason))
            .await?;
        self.forget(&row.id).await?;
        Ok(HostError::NotOpen(Some(reason)))
    }

    // WHY: it closes a setup whose two records disagree, and only if neither moved since they were read; otherwise the disagreement may be another change in progress.
    async fn discard(
        &self,
        row: &BoxSetup,
        held: Option<u64>,
        reason: ClosedReason,
    ) -> Result<Option<HostError>, HostError> {
        let setup = row.id.clone();
        let now_held = self
            .custody(move |tx| Ok(tx.get(&setup).map(|held| held.revision())))
            .await?;
        if now_held != held
            || !box_setups::close(&self.inner.db, &row.id, row.revision, reason)
                .await
                .map_err(record)?
        {
            return Ok(None);
        }
        self.forget(&row.id).await?;
        Ok(Some(HostError::NotOpen(Some(reason))))
    }

    pub async fn current(&self, id: &str) -> Result<BoxSetup, HostError> {
        Ok(self.current_and_idle(id).await?.0)
    }

    pub(crate) async fn current_and_idle(&self, id: &str) -> Result<(BoxSetup, u64), HostError> {
        loop {
            let setup = id.to_owned();
            let held = self.custody(move |tx| Ok(tx.get(&setup).cloned())).await?;
            #[cfg(test)]
            pause(&self.inner.between_reads).await;
            let row = self.stored(id).await?;
            if matches!(row.state, SetupState::Closed | SetupState::Joined) {
                if held.is_some() {
                    self.forget(id).await?;
                }
                return Err(HostError::NotOpen(row.closed_reason));
            }
            let revision = held.as_ref().map(Custody::revision);
            let latest = match &held {
                None => Err(ClosedReason::CustodyLost),
                Some(held) => match held.ended() {
                    Some(Ended::HostRestarted) => Err(ClosedReason::HostRestarted),
                    Some(Ended::Expired) => Err(ClosedReason::Expired),
                    Some(Ended::ClockWentBack) => Err(ClosedReason::ClockWentBack),
                    None => serde_json::from_str::<BoxSetup>(&held.change)
                        .ok()
                        .filter(|latest| latest.id == row.id && latest.revision == held.revision())
                        .map(|latest| (latest, held.active()))
                        .ok_or(ClosedReason::RecordMismatch),
                },
            };
            let checked = match latest {
                Err(reason) => Err(reason),
                Ok((latest, _)) if row.revision.checked_add(1) == revision => {
                    match box_setups::advance(&self.inner.db, &latest).await {
                        Ok(true) => continue,
                        Ok(false) if self.stored(id).await? != row => continue,
                        Ok(false) => Err(ClosedReason::RecordMismatch),
                        Err(error) if error.is_constraint() => Err(ClosedReason::ChangeRefused),
                        Err(error) => return Err(record(error)),
                    }
                }
                Ok((latest, active)) if latest == row => Ok(active),
                Ok(_) => Err(ClosedReason::RecordMismatch),
            };
            let active = match checked {
                Ok(active) => active,
                Err(reason) => match self.discard(&row, revision, reason).await? {
                    Some(closed) => return Err(closed),
                    None => continue,
                },
            };
            let idle = self
                .now()?
                .since(active)
                .and_then(|idle| u64::try_from(idle).ok());
            let reason = match idle {
                None => ClosedReason::ClockWentBack,
                Some(idle)
                    if row.box_pin.is_some() && u128::from(idle) >= RESUME_IDLE.as_millis() =>
                {
                    ClosedReason::Idle
                }
                Some(idle) => return Ok((row, idle)),
            };
            let unchanged = move |held: &Custody| held.active() == active;
            match self.close_if(&row, unchanged, reason).await {
                Ok(closed) => return Err(closed),
                Err(HostError::Custody(CustodyError::Stale)) => continue,
                Err(error) => return Err(error),
            }
        }
    }

    async fn current_session(&self, link: &SessionLink) -> Result<BoxSetup, HostError> {
        let row = self.current(&link.setup_id).await?;
        if link.connection.is_none() || row.connection != link.connection {
            return Err(HostError::ConnectionReplaced);
        }
        Ok(row)
    }

    pub async fn status(&self, id: &str) -> Result<Status, HostError> {
        let row = match self.current(id).await {
            Ok(row) => row,
            Err(HostError::NotOpen(_)) => self.stored(id).await?,
            Err(error) => return Err(error),
        };
        Ok(Status {
            state: row.state,
            closed_reason: row.closed_reason,
            another_box_tried_the_stick: row.other_box_tried,
            stick_removed_when_asked: row.removal_seen_at_ms.is_some(),
            expires_at_ms: row.expires_at_ms,
        })
    }

    pub(crate) async fn change(
        &self,
        row: &BoxSetup,
        edit: impl FnOnce(&mut BoxSetup),
    ) -> Result<BoxSetup, HostError> {
        self.change_if(row, |_| true, edit).await
    }

    // WHY: it runs in its own task, so a caller dropped at a deadline cannot leave the change half made.
    async fn change_if(
        &self,
        row: &BoxSetup,
        still: impl FnOnce(&Custody) -> bool + Send + 'static,
        edit: impl FnOnce(&mut BoxSetup),
    ) -> Result<BoxSetup, HostError> {
        let expected = row.revision;
        let mut next = row.clone();
        edit(&mut next);
        next.revision = expected + 1;
        next.check()?;
        let change = serde_json::to_string(&next).map_err(record)?;
        let host = self.clone();
        let before = row.clone();
        tokio::spawn(async move {
            let (id, paired) = (next.id.clone(), next.box_pin.is_some());
            let over = matches!(next.state, SetupState::Closed | SetupState::Joined);
            host.custody(move |tx| {
                tx.advance(&id, expected, change, |held| {
                    if !still(held) {
                        return Err(CustodyError::Stale);
                    }
                    held.paired = paired;
                    if over {
                        held.token = None;
                    }
                    Ok(())
                })
            })
            .await?;
            #[cfg(test)]
            pause(&host.inner.between_writes).await;
            let advanced = match box_setups::advance(&host.inner.db, &next).await {
                Err(error) if error.is_constraint() => {
                    let refused = host
                        .discard(&before, Some(next.revision), ClosedReason::ChangeRefused)
                        .await?;
                    return Err(refused.unwrap_or_else(|| record(error)));
                }
                advanced => advanced.map_err(record)?,
            };
            if !advanced {
                let stored = host.stored(&next.id).await?;
                if stored.state == SetupState::Closed && next.state != SetupState::Closed {
                    return Err(HostError::NotOpen(stored.closed_reason));
                }
                if stored.revision < next.revision {
                    return Err(record("the change was not applied"));
                }
            }
            Ok(next)
        })
        .await
        .map_err(record)?
    }

    async fn open(&self, setup: &BoxSetup, token: TokenDigest) -> Result<(), HostError> {
        let open = box_setups::open(&self.inner.db).await.map_err(record)?;
        let mut live = 0;
        for row in &open {
            if self.current(&row.id).await.is_ok() {
                live += 1;
            }
        }
        if live >= MAX_OPEN_SETUPS {
            return Err(HostError::TooMany);
        }
        let change = serde_json::to_string(setup).map_err(record)?;
        let (id, expires) = (setup.id.clone(), setup.expires_at_ms);
        let recorded: HashSet<_> = open.into_iter().map(|row| row.id).collect();
        self.custody(move |tx| {
            for held in tx.ids() {
                let ended = tx.get(&held).is_some_and(|held| held.ended().is_some());
                if ended && !recorded.contains(&held) {
                    tx.remove(&held);
                }
            }
            tx.open(&id, Custody::opened(expires, token, change))
        })
        .await?;
        box_setups::insert(&self.inner.db, setup)
            .await
            .map_err(record)
    }

    pub async fn make_stick(
        &self,
        orchestrator_pins: Vec<Fingerprint>,
    ) -> Result<StickSeed, HostError> {
        if !(1..=2).contains(&orchestrator_pins.len()) {
            return Err(HostError::Pairing(PairingError::Protocol));
        }
        let now = self.now()?.wall_ms;
        let stick_id = CeremonyId::mint().as_str().replace("skc_", "stk_");
        let setup = BoxSetup::new(stick_id.clone(), now, now + STICK_LIFETIME_MS);
        let token = StickToken::generate()?;
        self.open(&setup, TokenDigest::new(token.digest())).await?;
        Ok(StickSeed {
            setup_id: setup.id,
            stick_id,
            token,
            installation_id: self.inner.scope.installation_id().to_owned(),
            orchestrator_pins,
            expires_at_ms: setup.expires_at_ms,
        })
    }

    pub async fn cancel(&self, id: &str) -> Result<(), HostError> {
        loop {
            let row = self.current(id).await?;
            if !matches!(
                row.state,
                SetupState::Waiting | SetupState::Paired | SetupState::Approved
            ) {
                return Err(HostError::TooLate);
            }
            match self.close(&row, ClosedReason::Cancelled).await {
                Ok(_) => return Ok(()),
                Err(HostError::Custody(CustodyError::Stale)) => {}
                Err(error) => return Err(error),
            }
        }
    }

    pub async fn record_activity(&self, link: &SessionLink) -> Result<(), HostError> {
        loop {
            let row = self.current_session(link).await?;
            match self
                .custody(move |tx| tx.record_activity(&row.id, row.revision))
                .await
            {
                Err(HostError::Custody(CustodyError::Stale)) => {}
                recorded => return recorded,
            }
        }
    }

    pub async fn ask_for_stick_removal(&self, id: &str) -> Result<(), HostError> {
        let row = self.current(id).await?;
        if row.state != SetupState::Paired || row.removal_asked_at_ms.is_some() {
            return Err(HostError::WrongStep(row.state));
        }
        let now = self.now()?;
        self.change(&row, |next| {
            next.removal_asked_at_ms = Some(now.wall_ms);
            next.removal_asked_boot_ms = Some(now.boot_ms);
        })
        .await?;
        Ok(())
    }

    pub async fn challenged(
        &self,
        link: &SessionLink,
        kind: ChallengeFor,
        challenge: [u8; 32],
    ) -> Result<(), HostError> {
        loop {
            let row = self.current_session(link).await?;
            if row.state != SetupState::Paired {
                return Err(HostError::WrongStep(row.state));
            }
            let recorded = self
                .change(&row, |next| {
                    next.box_challenge = Some(challenge);
                    next.box_challenge_for = Some(kind);
                })
                .await;
            match recorded {
                Err(HostError::Custody(CustodyError::Stale)) => {}
                recorded => return recorded.map(drop),
            }
        }
    }

    pub async fn stick_removal_reported(&self, link: &SessionLink) -> Result<(), HostError> {
        loop {
            let row = self.current_session(link).await?;
            if !matches!(row.state, SetupState::Paired | SetupState::Approved) {
                return Err(HostError::WrongStep(row.state));
            }
            let now = self.now()?;
            let asked = row.removal_asked_at_ms.zip(row.removal_asked_boot_ms);
            let as_asked = row.removal_seen_at_ms.is_none()
                && asked
                    .and_then(|(wall_ms, boot_ms)| now.since(Moment { wall_ms, boot_ms }))
                    .is_some_and(|waited| waited <= REMOVAL_WINDOW_MS);
            let recorded = if as_asked {
                self.change(&row, |next| next.removal_seen_at_ms = Some(now.wall_ms))
                    .await
                    .map(drop)
            } else {
                self.close(&row, ClosedReason::RemovalMismatch)
                    .await
                    .and_then(Err)
            };
            match recorded {
                Err(HostError::Custody(CustodyError::Stale)) => {}
                recorded => return recorded,
            }
        }
    }

    fn act_matches(&self, row: &BoxSetup, act: &SetupAct) -> bool {
        let target = act.target();
        target.setup_id == row.id && Some(target.box_pin) == row.box_pin
    }

    async fn spent(
        &self,
        row: &BoxSetup,
        act: &SetupAct,
        ceremony_id: &str,
    ) -> Result<bool, HostError> {
        let Some(id) = CeremonyId::parse(ceremony_id) else {
            return Ok(false);
        };
        let Some(ceremony) = ceremonies::get(&self.inner.db, &self.inner.scope, &id)
            .await
            .map_err(record)?
        else {
            return Ok(false);
        };
        let act_type = if act.is_install() {
            OperatorActType::CairnosInstall
        } else {
            OperatorActType::CairnosJoin
        };
        let issued_for_it = ceremony.context
            == CeremonyContext::OperatorAct {
                act_type,
                version: u32::from(cairn_common::operator_act::VERSION),
                command: APPROVE_COMMAND.into(),
            };
        // WHY: the ceremony stores only the act's hash, so its setup, pin and role are checked by encoding this act again under that ceremony's own challenge.
        let Ok(nonce) = id.as_str().as_bytes()[4..].try_into() else {
            return Ok(false);
        };
        let (Ok(issued_at_ms), Ok(expires_at_ms)) = (
            u64::try_from(ceremony.created_at_ms),
            u64::try_from(ceremony.expires_at_ms),
        ) else {
            return Ok(false);
        };
        let encoded = act.encode(
            Audience {
                installation_id: self.inner.scope.installation_id(),
                rp_id: RP_ID,
            },
            Challenge {
                nonce,
                issued_at_ms,
                expires_at_ms,
            },
        );
        Ok(ceremony.state == CeremonyState::Consumed
            && issued_for_it
            && self.act_matches(row, act)
            && encoded.is_ok_and(|act| act.client_data_hash() == ceremony.client_data_hash))
    }

    async fn spent_act(&self, row: &BoxSetup) -> Result<(SetupAct, String), HostError> {
        if let (Some(act), Some(ceremony)) = (approved_act(row), row.ceremony_id.clone()) {
            if self.spent(row, &act, &ceremony).await? {
                return Ok((act, ceremony));
            }
        }
        self.close(row, ClosedReason::ApprovalMismatch).await?;
        Err(HostError::ApprovalMismatch)
    }

    pub async fn check_proposal(&self, id: &str, act: &SetupAct) -> Result<BoxSetup, HostError> {
        let row = self.current(id).await?;
        if row.state != SetupState::Paired {
            return Err(HostError::WrongStep(row.state));
        }
        if row.other_box_tried {
            return Err(HostError::OtherBoxTried);
        }
        if row.removal_seen_at_ms.is_none() {
            return Err(HostError::WrongStep(row.state));
        }
        if !self.act_matches(&row, act)
            || row.box_challenge != Some(act.target().box_challenge)
            || row.box_challenge_for != Some(kind(act))
        {
            return Err(HostError::ApprovalMismatch);
        }
        Ok(row)
    }

    pub async fn approved(&self, id: &str, approval: Approval) -> Result<(), HostError> {
        let row = self.check_proposal(id, &approval.act).await?;
        let replaces = approval.act.target().replaces.clone();
        if replaces.is_some() != approval.removal.is_some()
            || !self
                .spent(&row, &approval.act, &approval.ceremony_id)
                .await?
        {
            return Err(HostError::ApprovalMismatch);
        }
        let act = serde_json::to_string(&approval.act).map_err(record)?;
        let removal = approval
            .removal
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(record)?;
        self.change(&row, |next| {
            next.state = SetupState::Approved;
            next.act_json = Some(act);
            next.ceremony_id = Some(approval.ceremony_id);
            next.executor_id = Some(approval.executor_id);
            next.replaces_executor_id = replaces;
            next.removal_json = removal;
        })
        .await?;
        Ok(())
    }

    pub async fn record_proceed(&self, link: &SessionLink) -> Result<(), HostError> {
        let row = self.current_session(link).await?;
        if row.state != SetupState::Approved {
            return Err(HostError::WrongStep(row.state));
        }
        if row.other_box_tried {
            return Err(HostError::OtherBoxTried);
        }
        if !self.spent_act(&row).await?.0.is_install() {
            return Err(HostError::WrongStep(row.state));
        }
        self.change(&row, |next| {
            next.state = SetupState::Proceeding;
        })
        .await?;
        Ok(())
    }

    pub async fn join_accepted(&self, link: &SessionLink) -> Result<(), HostError> {
        let row = self.current_session(link).await?;
        let join = approved_act(&row).is_some_and(|act| !act.is_install());
        if row.state != SetupState::Approved || !join || row.approval_accepted {
            return Err(HostError::WrongStep(row.state));
        }
        self.change(&row, |next| next.approval_accepted = true)
            .await?;
        Ok(())
    }

    // WHY: a box that reconnects after finishing repeats its report, because it cannot know whether the first one arrived.
    pub async fn install_reported(&self, link: &SessionLink) -> Result<(), HostError> {
        let row = self.current_session(link).await?;
        let install = approved_act(&row).is_some_and(|act| act.is_install());
        match row.state {
            SetupState::Proceeding => {}
            SetupState::Installed | SetupState::Ticketed if install => return Ok(()),
            state => return Err(HostError::WrongStep(state)),
        }
        self.change(&row, |next| {
            next.state = SetupState::Installed;
        })
        .await?;
        Ok(())
    }

    // WHY: the setup is ticketed before the grant is asked for, so a cancel either lands first or is refused; it can never succeed beside a removal or grant.
    pub async fn ticket(&self, link: &SessionLink) -> Result<Ticket, HostError> {
        let _issuing = self.connect(&link.setup_id)?;
        let row = self.current_session(link).await?;
        if !matches!(
            row.state,
            SetupState::Approved | SetupState::Installed | SetupState::Ticketed
        ) {
            return Err(HostError::WrongStep(row.state));
        }
        if row.state == SetupState::Approved && row.other_box_tried {
            return Err(HostError::OtherBoxTried);
        }
        let (act, approval_ceremony_id) = self.spent_act(&row).await?;
        if row.state == SetupState::Approved && !row.approval_accepted {
            return Err(HostError::WrongStep(row.state));
        }
        let replaces = match (&act.target().replaces, &row.removal_json) {
            (None, None) => None,
            (Some(executor_id), Some(removal)) => Some(Replacement {
                executor_id: executor_id.clone(),
                removal: serde_json::from_str(removal).map_err(record)?,
            }),
            _ => return Err(HostError::ApprovalMismatch),
        };
        let request = GrantRequest {
            setup_id: row.id.clone(),
            executor_id: row.executor_id.clone().ok_or(HostError::ApprovalMismatch)?,
            expected_device_id: None,
            display_name: act.target().box_name.clone(),
            approval_ceremony_id,
            lifetime: TICKET_LIFETIME,
            replaces,
        };
        let before = row.state;
        let row = if before == SetupState::Ticketed {
            row
        } else {
            self.change(&row, |next| {
                next.state = SetupState::Ticketed;
            })
            .await?
        };
        let issued = self.inner.grants.issue(request).await;
        // WHY: only a refused removal proves nothing was changed, so any other failure stays ticketed and is asked for again.
        if matches!(issued, Err(GrantRefused::RemovalRefused(_))) && before != SetupState::Ticketed
        {
            self.change(&row, |next| next.state = before).await?;
        }
        Ok(issued?)
    }

    pub async fn joined(&self, id: &str) -> Result<(), HostError> {
        let row = self.current(id).await?;
        if row.state != SetupState::Ticketed {
            return Err(HostError::WrongStep(row.state));
        }
        self.change(&row, |next| {
            next.state = SetupState::Joined;
        })
        .await?;
        self.forget(id).await
    }
}
