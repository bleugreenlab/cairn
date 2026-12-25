use cairn_models::codex::tokens::parse_codex_oauth_tokens;
use cairn_models::session::mcp::McpServer;
use sha2::{Digest, Sha256};

use crate::backends::{RuntimeHostKind, RuntimeHostRequirement};
use crate::credentials::CodexAuth;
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
    auth: Option<&CodexAuth>,
    host: &RuntimeHostRequirement,
) -> CodexPlacement {
    let attachment = super::backend_impl::pooled_mcp_attachment(orch);
    let unix = cfg!(unix);
    let runner_resident = !matches!(
        host,
        RuntimeHostRequirement::ResidentOn(RuntimeHostKind::Executor)
    );
    #[cfg(any(test, feature = "test-utils"))]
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
pub fn pool_key(orch: &Orchestrator, auth: &CodexAuth) -> String {
    pool_key_with(
        orch,
        auth,
        &super::backend_impl::pooled_mcp_attachment(orch),
    )
}

fn pool_key_with(orch: &Orchestrator, auth: &CodexAuth, attachment: &McpServer) -> String {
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
