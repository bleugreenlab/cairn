//! Where an ordinary Codex session runs: as a thread on this runner's shared
//! app-server pool, or in a Codex process of its own.
//!
//! One descriptor, decided by [`codex_placement`], answers both what admission
//! reserves for a launch and how the launch starts, so the two never disagree
//! about the class. A session shares a server only where every condition the
//! pool's credential needs holds: the shim reaches the runner through the
//! lineage socket (so no credential sits in the shared server's environment),
//! the session is resident on this runner, and its auth identity is known, so
//! it joins only a server signed in as that identity. Every agent Cairn spawns
//! attaches over stdio (`config::mcp_setup`), so transport is not a condition.

use cairn_models::codex::tokens::parse_codex_oauth_tokens;
use cairn_models::session::mcp::McpServer;
use sha2::{Digest, Sha256};

use crate::backends::{RuntimeHostKind, RuntimeHostRequirement};
use crate::credentials::CodexAuth;
use crate::orchestrator::Orchestrator;

/// Why a session runs in a Codex process of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PoolIneligible {
    /// No lineage socket exists on this platform.
    Windows,
    /// The session runs on an executor, which has no pool of its own.
    ExecutorPlaced,
    /// This runner is not serving its lineage socket.
    NoLineageSocket,
    /// The credential names no account, so no server can be known to be
    /// signed in as it.
    UnknownAuth,
}

impl PoolIneligible {
    /// The stable name recorded on the launch.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Windows => "windows",
            Self::ExecutorPlaced => "executor_placed",
            Self::NoLineageSocket => "no_lineage_socket",
            Self::UnknownAuth => "unknown_auth",
        }
    }
}

/// Where one ordinary Codex session runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CodexPlacement {
    /// A thread on the pooled server keyed `server_instance_key`.
    Pooled { server_instance_key: String },
    /// A Codex process of its own, for `reason`.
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

/// The facts a placement is decided from, gathered by [`codex_placement`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PlacementFacts {
    pub(crate) unix: bool,
    pub(crate) serves_lineage_roots: bool,
    pub(crate) runner_resident: bool,
    /// The pool key, when the auth identity is known.
    pub(crate) pool_key: Option<String>,
}

/// Decide a placement from its facts.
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

/// Where a session on `auth`, resident as `host` says, runs if launched now.
/// `None` auth is a launch whose credential is not resolved, which is never
/// pooled.
pub(crate) fn codex_placement(
    orch: &Orchestrator,
    auth: Option<&CodexAuth>,
    host: &RuntimeHostRequirement,
) -> CodexPlacement {
    let attachment = super::backend_impl::pooled_mcp_attachment(orch);
    let unix = cfg!(unix);
    let runner_resident = !matches!(
        host,
        RuntimeHostRequirement::ResidentOn(RuntimeHostKind::Executor)
    );
    #[cfg(test)]
    let (unix, runner_resident) = test_host::facts(orch).unwrap_or((unix, runner_resident));
    decide(PlacementFacts {
        unix,
        serves_lineage_roots: orch.run_bearers.serves_lineage_roots(),
        runner_resident,
        pool_key: auth
            .filter(|auth| auth_identity(auth).is_some())
            .map(|auth| pool_key_with(orch, auth, &attachment)),
    })
}

// WHY: a unix runner is never a Windows host or an executor, so admission tests
// set those two placement facts here to reach their routes.
#[cfg(test)]
pub(crate) mod test_host {
    use crate::orchestrator::Orchestrator;
    use std::collections::HashMap;
    use std::sync::{LazyLock, Mutex};

    static FACTS: LazyLock<Mutex<HashMap<usize, (bool, bool)>>> = LazyLock::new(Default::default);

    fn key(orch: &Orchestrator) -> usize {
        std::sync::Arc::as_ptr(&orch.db) as *const () as usize
    }

    pub(crate) struct Override(usize);

    impl Drop for Override {
        fn drop(&mut self) {
            FACTS
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(&self.0);
        }
    }

    pub(crate) fn set(orch: &Orchestrator, unix: bool, runner_resident: bool) -> Override {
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

/// The key of the pooled server `auth` is served on. Distinct identities, Codex
/// releases, hardened homes or MCP attachments never share a server; a thread's
/// cwd, model, effort, instructions and sandbox are its own and are not part
/// of it. The key is a digest, so no credential reaches a snapshot or a log.
pub(crate) fn pool_key(orch: &Orchestrator, auth: &CodexAuth) -> String {
    pool_key_with(
        orch,
        auth,
        &super::backend_impl::pooled_mcp_attachment(orch),
    )
}

fn pool_key_with(orch: &Orchestrator, auth: &CodexAuth, attachment: &McpServer) -> String {
    // A credential that names no account is keyed by its own value, so it
    // shares a server with nothing but itself.
    let identity = auth_identity(auth).unwrap_or_else(|| match auth {
        CodexAuth::OAuthToken(json) | CodexAuth::ApiKey(json) => {
            format!("opaque:{}", hex::encode(Sha256::digest(json.as_bytes())))
        }
    });
    let mut hasher = Sha256::new();
    for part in [
        identity,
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
    super::pool::versioned_key(&format!("codex:{fingerprint}"), release.as_deref())
}

/// The account a credential signs in as: a ChatGPT account id, or a digest of
/// an API key. `None` for a subscription whose tokens name no account.
fn auth_identity(auth: &CodexAuth) -> Option<String> {
    match auth {
        CodexAuth::OAuthToken(json) => parse_codex_oauth_tokens(json)
            .ok()?
            .chatgpt_account_id
            .map(|account| format!("chatgpt:{account}")),
        CodexAuth::ApiKey(key) => Some(format!(
            "apikey:{}",
            hex::encode(Sha256::digest(key.as_bytes()))
        )),
    }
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

    /// A session pools only when every condition holds, and each one that
    /// fails names itself.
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
    fn a_subscription_is_known_by_its_chatgpt_account_and_a_key_by_its_digest() {
        let subscription = CodexAuth::OAuthToken(
            serde_json::json!({"tokens": {
                "id_token": "id", "access_token": "at", "account_id": "chatgpt-7"
            }})
            .to_string(),
        );
        assert_eq!(
            auth_identity(&subscription).as_deref(),
            Some("chatgpt:chatgpt-7")
        );
        let key = auth_identity(&CodexAuth::ApiKey("sk-secret".to_string())).unwrap();
        assert!(key.starts_with("apikey:") && !key.contains("sk-secret"));
        let unnamed = CodexAuth::OAuthToken(
            serde_json::json!({"tokens": {"id_token": "id", "access_token": "at"}}).to_string(),
        );
        assert_eq!(auth_identity(&unnamed), None);
    }
}
