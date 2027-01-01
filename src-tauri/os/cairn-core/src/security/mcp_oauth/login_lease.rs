use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use cairn_common::installation_move::ordinary_start_refusal;
use cairn_secret_store::lease::{
    acquire_credential_lease, CredentialLease, LeaseError, DEFAULT_LEASE_WAIT,
};
use cairn_secret_store::unsaved_renewal::{self, Spending};
use cairn_secret_store::{Family, Locator, Scope};
use sha2::{Digest, Sha256};

use super::store::AUTH_FIELD;
use crate::config::secrets::{credential_key, place};
use crate::security::broker::{self, store as slots};
use crate::security::secret_store;

const SIGN_IN_SCOPE: &str = "mcp-oauth-sign-in";

pub(crate) struct LoginLease {
    lease: CredentialLease,
    home: PathBuf,
    login: String,
}

// WHY: hashed, because a lease file's name flattens punctuation and two logins could share one.
fn lease_scope(locator: &Locator) -> String {
    let scope = match &locator.scope {
        Scope::Workspace => "workspace".to_string(),
        Scope::Project(id) => format!("project:{id}"),
    };
    let identity = format!("{scope}\n{}", locator.owner);
    format!("mcp-oauth-{}", hex::encode(Sha256::digest(identity)))
}

fn login_name(locator: &Locator) -> String {
    match &locator.scope {
        Scope::Workspace => locator.owner.clone(),
        Scope::Project(id) => format!("{} (project {id})", locator.owner),
    }
}

fn slot(key: &str) -> Result<Locator, String> {
    place(key)?.oauth(AUTH_FIELD)
}

// WHY: a slot names its project by id, and a key names it by where its checkout is now.
fn key_of(locator: &Locator) -> Result<String, String> {
    let checkout = match &locator.scope {
        Scope::Workspace => None,
        Scope::Project(id) => Some(
            broker::slot::checkout_of(id)?
                .ok_or_else(|| format!("The project of {} is not known", login_name(locator)))?,
        ),
    };
    Ok(credential_key(
        &locator.owner,
        checkout.as_deref().map(std::path::Path::new),
    ))
}

fn logins() -> Result<BTreeMap<String, Locator>, String> {
    Ok(slots::list_every_scope(Family::McpOAuth)
        .map_err(|error| error.to_string())?
        .into_iter()
        .map(|slot| (lease_scope(&slot.locator), slot.locator))
        .collect())
}

fn refuse_while_moving(home: &std::path::Path) -> Result<(), String> {
    ordinary_start_refusal(home).map_or(Ok(()), Err)
}

impl LoginLease {
    pub(crate) fn at(locator: &Locator, wait: Duration) -> Result<Self, String> {
        let home = secret_store::home()?;
        let login = login_name(locator);
        let lease = acquire_credential_lease(&home, &lease_scope(locator), wait).map_err(
            |error| match error {
                LeaseError::Busy { .. } => {
                    format!("The sign-in for {login} is in use by another renewal or sign-in; try again in a moment")
                }
                LeaseError::Unusable { reason, .. } => {
                    format!("The sign-in for {login} cannot be locked: {reason}")
                }
            },
        )?;
        Ok(Self { lease, home, login })
    }

    pub(crate) fn of(key: &str) -> Result<Self, String> {
        Self::at(&slot(key)?, DEFAULT_LEASE_WAIT)
    }

    // WHY: read under the lease, so a drain that takes every lease after the move record is written
    // proves that no renewal is still in progress.
    pub(crate) fn refuse_while_moving(&self) -> Result<(), String> {
        refuse_while_moving(&self.home)
    }

    pub(crate) fn begin_spend(&self) -> Result<Spending, String> {
        unsaved_renewal::begin(&self.lease, &self.login).map_err(|error| {
            format!(
                "The renewal of {} was not started, because it could not be recorded first: {error}",
                self.login
            )
        })
    }

    pub(crate) fn forget_unsaved(&self) {
        if let Err(error) = unsaved_renewal::clear(&self.lease) {
            log::warn!(
                "the settled sign-in for {} is still recorded as unsaved: {error}",
                self.login
            );
        }
    }
}

pub(crate) async fn off_the_runtime<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<T, String> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| format!("The sign-in store did not answer: {error}"))?
}

// WHY: a first sign-in has no slot for a drain to list, so everything that can create one also
// holds this lease, which the drain takes before it lists.
fn creating_lease(wait: Duration) -> Result<CredentialLease, String> {
    acquire_credential_lease(&secret_store::home()?, SIGN_IN_SCOPE, wait)
        .map_err(|_| "Another sign-in is finishing; try again in a moment".to_string())
}

pub(crate) struct NewLogin {
    _creating: CredentialLease,
    pub(crate) lease: LoginLease,
}

impl NewLogin {
    pub(crate) fn begin(key: &str) -> Result<Self, String> {
        let creating = creating_lease(DEFAULT_LEASE_WAIT)?;
        let lease = LoginLease::of(key)?;
        lease.refuse_while_moving()?;
        Ok(Self {
            _creating: creating,
            lease,
        })
    }
}

pub(crate) struct Relocation {
    _creating: CredentialLease,
    from: LoginLease,
    to: LoginLease,
}

impl Relocation {
    pub(crate) fn begin(from: &str, to: &str) -> Result<Self, String> {
        let creating = creating_lease(DEFAULT_LEASE_WAIT)?;
        let from_first = lease_scope(&slot(from)?) < lease_scope(&slot(to)?);
        let (from, to) = if from_first {
            let from = LoginLease::of(from)?;
            (from, LoginLease::of(to)?)
        } else {
            let to = LoginLease::of(to)?;
            (LoginLease::of(from)?, to)
        };
        from.refuse_while_moving()?;
        Ok(Self {
            _creating: creating,
            from,
            to,
        })
    }

    // WHY: a moved login keeps the doubt about its last renewal, under the name a later renewal
    // will clear.
    pub(crate) fn carry_unsaved(&self) -> Result<(), String> {
        if unsaved_renewal::is_recorded(&self.from.lease) {
            drop(self.to.begin_spend()?);
        }
        Ok(())
    }

    pub(crate) fn source_removed(&self) {
        self.from.forget_unsaved();
    }
}

// WHY: one ordinary renewal settles the doubt. Either a new token is saved, or the provider refuses the
// old one and the login has to be made again. What is still in doubt afterwards is returned by name.
pub async fn retry_unsaved_renewals() -> Result<Vec<String>, String> {
    let home = secret_store::home()?;
    let doubtful: Vec<String> = unsaved_renewal::outstanding(&home)?
        .into_iter()
        .filter_map(|unsaved| match unsaved {
            unsaved_renewal::Outstanding::Login(renewal) => Some(renewal.scope),
            unsaved_renewal::Outstanding::Unreadable { .. } => None,
        })
        .collect();
    if doubtful.is_empty() {
        return Ok(Vec::new());
    }
    let keys = off_the_runtime(move || {
        let mut logins = logins()?;
        Ok(doubtful
            .iter()
            .filter_map(|scope| logins.remove(scope))
            .filter_map(|login| key_of(&login).ok())
            .collect::<Vec<_>>())
    })
    .await?;
    for key in keys {
        super::store::renew_now(&key).await;
    }
    Ok(unsaved_renewal::outstanding(&home)?
        .iter()
        .map(ToString::to_string)
        .collect())
}

pub fn drain_renewals(wait: Duration) -> Result<(), String> {
    let home = secret_store::home()?;
    if refuse_while_moving(&home).is_ok() {
        return Err("renewals are not stopped, so waiting for them proves nothing".into());
    }
    drop(creating_lease(wait)?);
    for locator in logins()?.values() {
        drop(LoginLease::at(locator, wait)?);
    }
    let unsaved = unsaved_renewal::outstanding(&home)?;
    if unsaved.is_empty() {
        return Ok(());
    }
    let names: Vec<_> = unsaved.iter().map(ToString::to_string).collect();
    Err(format!(
        "A renewed sign-in may not have been saved for: {}",
        names.join(", ")
    ))
}
