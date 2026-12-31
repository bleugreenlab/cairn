use cairn_models::session::mcp::McpServer;
use sha2::{Digest, Sha256};

use crate::backends::session_login::LoginRefusal;
use crate::backends::{RuntimeHostKind, RuntimeHostRequirement};
use crate::credentials::{
    ApiProvider, CodexAuth, CredentialAccess, LoginError, ProviderAuth, SecretRef,
};
use crate::orchestrator::Orchestrator;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PoolIneligible {
    Windows,
    ExecutorPlaced,
    NoLineageSocket,
    UnknownAuth,
}

impl PoolIneligible {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Windows => "windows",
            Self::ExecutorPlaced => "executor_placed",
            Self::NoLineageSocket => "no_lineage_socket",
            Self::UnknownAuth => "unknown_auth",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CodexPlacement {
    Pooled { server_instance_key: String },
    Dedicated { reason: PoolIneligible },
}

impl From<CodexPlacement> for crate::backends::OrdinaryPlacement {
    fn from(placement: CodexPlacement) -> Self {
        match placement {
            CodexPlacement::Pooled {
                server_instance_key,
            } => Self {
                server_instance_key: Some(server_instance_key),
                pool_ineligible_reason: None,
            },
            CodexPlacement::Dedicated { reason } => Self {
                server_instance_key: None,
                pool_ineligible_reason: Some(reason.as_str()),
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PlacementFacts {
    pub(crate) unix: bool,
    pub(crate) serves_lineage_roots: bool,
    pub(crate) runner_resident: bool,
    pub(crate) pool_key: Option<String>,
}

pub(crate) fn decide(facts: PlacementFacts) -> CodexPlacement {
    let reason = if !facts.unix {
        PoolIneligible::Windows
    } else if !facts.runner_resident {
        PoolIneligible::ExecutorPlaced
    } else if !facts.serves_lineage_roots {
        PoolIneligible::NoLineageSocket
    } else {
        match facts.pool_key {
            Some(server_instance_key) => {
                return CodexPlacement::Pooled {
                    server_instance_key,
                }
            }
            None => PoolIneligible::UnknownAuth,
        }
    };
    CodexPlacement::Dedicated { reason }
}

pub(crate) fn codex_placement(
    orch: &Orchestrator,
    auth: Option<&CodexAuth<SecretRef>>,
    host: &RuntimeHostRequirement,
    access: CredentialAccess,
) -> Result<CodexPlacement, LoginRefusal> {
    let attachment = super::backend_impl::pooled_mcp_attachment(orch);
    let pool_key = match auth.map(|auth| (auth, pool_key_with(orch, auth, &attachment, access))) {
        None => None,
        Some((_, Ok(key))) => Some(key),
        Some((auth, Err(error @ LoginError::Unavailable(_)))) => {
            return Err(LoginRefusal {
                account_id: login_account(orch, auth),
                error,
            })
        }
        Some((_, Err(error))) => {
            log::warn!("No Codex pool for this launch: {error}");
            None
        }
    };
    let unix = cfg!(unix);
    let runner_resident = !matches!(
        host,
        RuntimeHostRequirement::ResidentOn(RuntimeHostKind::Executor)
    );
    #[cfg(any(test, feature = "test-utils"))]
    let (unix, runner_resident) = test_host::facts(orch).unwrap_or((unix, runner_resident));
    Ok(decide(PlacementFacts {
        unix,
        serves_lineage_roots: orch.run_bearers.serves_lineage_roots(),
        runner_resident,
        pool_key,
    }))
}

pub(super) fn login_account(orch: &Orchestrator, auth: &CodexAuth<SecretRef>) -> Option<String> {
    let slot = match auth {
        CodexAuth::ManagedLogin { account_id } => return Some(account_id.clone()),
        CodexAuth::ApiKey(slot) => slot,
    };
    let metadata = orch.provider_metadata().ok().flatten()?;
    metadata
        .accounts
        .iter()
        .find(|account| {
            account.api_provider == ApiProvider::OpenAI
                && matches!(&account.auth, ProviderAuth::ApiKey { value } if value == slot)
        })
        .map(|account| account.id.clone())
}

// WHY: Admission tests override host facts to exercise Windows and executor placement on a Unix runner.
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod test_host {
    use crate::orchestrator::Orchestrator;
    use std::collections::HashMap;
    use std::sync::{LazyLock, Mutex};

    static FACTS: LazyLock<Mutex<HashMap<usize, (bool, bool)>>> = LazyLock::new(Default::default);

    fn key(orch: &Orchestrator) -> usize {
        std::sync::Arc::as_ptr(&orch.db) as *const () as usize
    }

    #[doc(hidden)]
    pub struct Override(usize);

    impl Drop for Override {
        fn drop(&mut self) {
            FACTS
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(&self.0);
        }
    }

    #[doc(hidden)]
    pub fn set(orch: &Orchestrator, unix: bool, runner_resident: bool) -> Override {
        let key = key(orch);
        FACTS
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(key, (unix, runner_resident));
        Override(key)
    }

    pub(super) fn facts(orch: &Orchestrator) -> Option<(bool, bool)> {
        FACTS
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&key(orch))
            .copied()
    }
}

#[doc(hidden)]
pub fn pool_key(
    orch: &Orchestrator,
    auth: &CodexAuth<SecretRef>,
    access: CredentialAccess,
) -> Result<String, LoginError> {
    pool_key_with(
        orch,
        auth,
        &super::backend_impl::pooled_mcp_attachment(orch),
        access,
    )
}

fn pool_key_with(
    orch: &Orchestrator,
    auth: &CodexAuth<SecretRef>,
    attachment: &McpServer,
    access: CredentialAccess,
) -> Result<String, LoginError> {
    let mut hasher = Sha256::new();
    for part in [
        auth_identity(orch, auth, access)?,
        super::cairn_codex_home().to_string_lossy().into_owned(),
        format!("{attachment:?}"),
    ] {
        hasher.update(part.as_bytes());
        hasher.update([0]);
    }
    let fingerprint = hex::encode(&hasher.finalize()[..12]);
    let release = orch
        .models_runtime()
        .managed
        .codex
        .installed()
        .map(|installed| installed.version);
    Ok(super::pool::versioned_key(
        &format!("codex:{fingerprint}"),
        release.as_deref(),
    ))
}

// WHY: a sign-in to a different ChatGPT account is refused or gets its own Cairn
// account, so the Cairn account alone says whose login a pooled server holds. An API
// key can be replaced inside its slot, and a running server keeps the key it signed
// in with, so a key is known by its digest rather than by its slot.
fn auth_identity(
    orch: &Orchestrator,
    auth: &CodexAuth<SecretRef>,
    access: CredentialAccess,
) -> Result<String, LoginError> {
    match auth {
        CodexAuth::ManagedLogin { account_id } => Ok(format!("account:{account_id}")),
        CodexAuth::ApiKey(slot) => orch
            .resolve_provider_api_key_with_access(
                ApiProvider::OpenAI,
                slot,
                "Codex placement",
                access,
            )
            .map(|key| key_identity(key.expose())),
    }
}

fn key_identity(key: &str) -> String {
    format!("apikey:{}", hex::encode(Sha256::digest(key.as_bytes())))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn eligible() -> PlacementFacts {
        PlacementFacts {
            unix: true,
            serves_lineage_roots: true,
            runner_resident: true,
            pool_key: Some("codex:abc@codex-1".to_string()),
        }
    }

    #[test]
    fn each_ineligible_fact_routes_dedicated_with_its_reason() {
        assert_eq!(
            decide(eligible()),
            CodexPlacement::Pooled {
                server_instance_key: "codex:abc@codex-1".to_string()
            }
        );
        type FactMutator = fn(&mut PlacementFacts);
        let cases: [(FactMutator, PoolIneligible); 4] = [
            (|f| f.unix = false, PoolIneligible::Windows),
            (
                |f| f.runner_resident = false,
                PoolIneligible::ExecutorPlaced,
            ),
            (
                |f| f.serves_lineage_roots = false,
                PoolIneligible::NoLineageSocket,
            ),
            (|f| f.pool_key = None, PoolIneligible::UnknownAuth),
        ];
        for (unset, reason) in cases {
            let mut facts = eligible();
            unset(&mut facts);
            assert_eq!(decide(facts), CodexPlacement::Dedicated { reason });
        }
    }

    #[test]
    fn a_replaced_key_has_a_new_identity_that_does_not_show_the_key() {
        let key = key_identity("sk-secret");
        assert!(!key.contains("sk-secret"));
        assert_ne!(key, key_identity("sk-replaced"));
    }
}
