pub(crate) use cairn_config::mcp_servers::credential_key;
use cairn_config::mcp_servers::PROJECT_CREDENTIAL_PREFIX as PROJECT_PREFIX;
use cairn_packs::server_config::CredentialGeneration;
use cairn_secret_store::lease::DEFAULT_LEASE_WAIT;
use cairn_secret_store::{
    Family, GroupGeneration, Locator, Presence, Scope, SlotKind, SlotValue, SlotWrite, Via,
};
use zeroize::Zeroizing;

use crate::security::broker::{self, store, CredentialSource};
use crate::security::mcp_oauth::login_lease::LoginLease;

pub(crate) const VALUE_FIELD: &str = "value";
pub(crate) const STATIC_GROUPS: &str = "mcp-static/";
pub(crate) const OAUTH_GROUPS: &str = "mcp-oauth/";

const PACK_PREFIX: &str = "pack:";
const CHANNEL_PREFIX: &str = "channel/";

#[doc(hidden)]
pub fn server_of_credential_key(key: &str) -> &str {
    key.rsplit('/').next().unwrap_or(key)
}

pub fn pack_credential_key(pack: &str, credential: &str) -> String {
    format!("{PACK_PREFIX}{pack}/{credential}")
}

pub(crate) fn project_part(key: &str) -> Option<(&str, &str)> {
    key.strip_prefix(PROJECT_PREFIX)?.rsplit_once('/')
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Place {
    family: Family,
    scope: Scope,
    owner: String,
}

impl Place {
    // WHY: a slot names its project by id because the key's checkout path does not survive
    // moving the installation to another machine, while the sealed file moves byte for byte.
    pub(crate) fn resolve(
        key: &str,
        project_at: impl Fn(&str) -> Result<Option<String>, String>,
    ) -> Result<Option<Self>, String> {
        let place = |family, scope, owner: &str| Self {
            family,
            scope,
            owner: owner.to_string(),
        };
        if key.starts_with(PROJECT_PREFIX) {
            let Some((path, server)) = project_part(key) else {
                return Ok(None);
            };
            return match project_at(path)? {
                Some(id) => {
                    let scope = Scope::project(id).map_err(|error| error.to_string())?;
                    Ok(Some(place(Family::Mcp, scope, server)))
                }
                None => Ok(None),
            };
        }
        Ok(Some(
            match (
                key.strip_prefix(PACK_PREFIX),
                key.strip_prefix(CHANNEL_PREFIX),
            ) {
                (Some(owner), _) => place(Family::Pack, Scope::Workspace, owner),
                (_, Some(owner)) => place(Family::Channel, Scope::Workspace, owner),
                _ => place(Family::Mcp, Scope::Workspace, key),
            },
        ))
    }

    pub(crate) fn unknown_project(key: &str) -> Self {
        Self {
            family: Family::Mcp,
            scope: Scope::Workspace,
            owner: key.to_string(),
        }
    }

    fn of(key: &str) -> Result<Self, String> {
        Self::resolve(key, broker::slot::project_at)?
            .ok_or_else(|| format!("The project of MCP credential `{key}` is not known"))
    }

    pub(crate) fn value(&self, var: &str, kind: SlotKind) -> Result<Locator, String> {
        let family = match kind {
            SlotKind::Secret => self.family,
            SlotKind::Configuration => Family::McpConfig,
        };
        Locator::new(family, self.scope.clone(), &self.owner, var)
            .map_err(|error| error.to_string())
    }

    pub(crate) fn oauth(&self, field: &str) -> Result<Locator, String> {
        Locator::new(Family::McpOAuth, self.scope.clone(), self.name(), field)
            .map_err(|error| error.to_string())
    }

    fn name(&self) -> String {
        match self.family {
            Family::Pack => format!("{PACK_PREFIX}{}", self.owner),
            Family::Channel => format!("{CHANNEL_PREFIX}{}", self.owner),
            _ => self.owner.clone(),
        }
    }

    fn group(&self, prefix: &str) -> String {
        let scope = match &self.scope {
            Scope::Workspace => "workspace".to_string(),
            Scope::Project(id) => format!("project:{id}"),
        };
        format!("{prefix}{scope}/{}", self.name())
    }

    pub(crate) fn static_group(&self) -> String {
        self.group(STATIC_GROUPS)
    }

    pub(crate) fn oauth_group(&self) -> String {
        self.group(OAUTH_GROUPS)
    }
}

pub(crate) fn place(key: &str) -> Result<Place, String> {
    Place::of(key)
}

pub(crate) fn value_label(key: &str, var: &str) -> String {
    format!("{var} for {key}")
}

fn set(key: &str, var: &str, value: &str, kind: SlotKind) -> Result<(), String> {
    let place = Place::of(key)?;
    let source = CredentialSource::McpVar {
        credential_key: key.to_string(),
        var: var.to_string(),
    };
    let write = SlotWrite {
        locator: place.value(var, kind)?,
        kind,
        label: value_label(key, var),
        provenance: store::from_this_machine(Via::Settings)?,
        audience: None,
        value: SlotValue::single(VALUE_FIELD, Zeroizing::new(value.to_string())),
    };
    store::put(&source, write, &[&place.static_group()])
        .map(|_| ())
        .map_err(|error| error.to_string())
}

fn delete(key: &str, var: &str, kind: SlotKind) -> Result<(), String> {
    let place = Place::of(key)?;
    store::delete(&place.value(var, kind)?, &[&place.static_group()])
        .map(|_| ())
        .map_err(|error| error.to_string())
}

fn is_present(key: &str, var: &str, kind: SlotKind) -> Result<bool, String> {
    store::presence(&Place::of(key)?.value(var, kind)?)
        .map(|presence| presence == Presence::Present)
        .map_err(|error| error.to_string())
}

pub fn set_config_value(server: &str, var: &str, value: &str) -> Result<(), String> {
    set(server, var, value, SlotKind::Configuration)
}

pub fn delete_config_value(server: &str, var: &str) -> Result<(), String> {
    delete(server, var, SlotKind::Configuration)
}

pub fn set_secret(server: &str, var: &str, value: &str) -> Result<(), String> {
    set(server, var, value, SlotKind::Secret)
}

pub fn has_secret(server: &str, var: &str) -> Result<bool, String> {
    is_present(server, var, SlotKind::Secret)
}

pub fn delete_secret(server: &str, var: &str) -> Result<(), String> {
    delete(server, var, SlotKind::Secret)
}

pub fn has_stored_value(server: &str, var: &str) -> Result<bool, String> {
    Ok(has_secret(server, var)? || is_present(server, var, SlotKind::Configuration)?)
}

// WHY: run while the project row still exists; a slot named by a deleted project's id could
// never be found again.
pub fn forget_project(project_id: &str) -> Result<(), String> {
    let scope = Scope::project(project_id).map_err(|error| error.to_string())?;
    let mut owned = Vec::new();
    for family in [Family::Mcp, Family::McpConfig, Family::McpOAuth] {
        owned.extend(store::list(family, &scope).map_err(|error| error.to_string())?);
    }
    for slot in owned {
        let login = (slot.locator.family == Family::McpOAuth)
            .then(|| LoginLease::at(&slot.locator, DEFAULT_LEASE_WAIT))
            .transpose()?;
        store::delete(&slot.locator, &[]).map_err(|error| error.to_string())?;
        if let Some(login) = login {
            login.forget_unsaved();
        }
    }
    Ok(())
}

#[cfg(any(test, feature = "test-utils"))]
pub fn get_secret(server: &str, var: &str) -> Result<Option<String>, String> {
    broker::stored_text_for_test(server, var, SlotKind::Secret)
}

#[cfg(any(test, feature = "test-utils"))]
pub fn get_config_value(server: &str, var: &str) -> Result<Option<String>, String> {
    broker::stored_text_for_test(server, var, SlotKind::Configuration)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StaticWitness {
    Absent,
    Stable(CredentialGeneration),
    Unavailable(String),
}

pub(crate) fn generation(group: GroupGeneration) -> CredentialGeneration {
    CredentialGeneration {
        incarnation: group.incarnation,
        counter: group.counter,
    }
}

pub fn static_witness(server: &str) -> StaticWitness {
    let found = Place::of(server).and_then(|place| {
        store::group_generation(&place.static_group()).map_err(|error| error.to_string())
    });
    match found {
        Ok(Some(group)) => StaticWitness::Stable(generation(group)),
        Ok(None) => StaticWitness::Absent,
        Err(error) => StaticWitness::Unavailable(error),
    }
}

pub fn establish_static_witness(server: &str) -> StaticWitness {
    let established = Place::of(server).and_then(|place| {
        store::ensure_group(&place.static_group()).map_err(|error| error.to_string())
    });
    match established {
        Ok(group) => StaticWitness::Stable(generation(group)),
        Err(error) => StaticWitness::Unavailable(error),
    }
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod testing {
    use super::*;

    #[derive(Debug, PartialEq, Eq)]
    pub struct Place(super::Place);

    impl Place {
        pub fn resolve(
            key: &str,
            project_at: impl Fn(&str) -> Result<Option<String>, String>,
        ) -> Result<Option<Self>, String> {
            super::Place::resolve(key, project_at).map(|place| place.map(Self))
        }

        pub fn name(&self) -> String {
            self.0.name()
        }
    }

    pub fn hold_login(key: &str, wait: std::time::Duration) -> Result<impl Sized, String> {
        LoginLease::at(&super::Place::of(key)?.oauth("auth")?, wait)
    }
}
