use cairn_common::security::{SecretCategory, SecretId};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RotationHook {
    pub provider: &'static str,
    pub configured_at: &'static str,
    pub guidance: &'static str,
    pub revocation_suffices: bool,
}

pub fn rotation_hook(secret_id: &SecretId, category: Option<SecretCategory>) -> RotationHook {
    let id = secret_id.as_str();

    if id.starts_with("github-app:") {
        return RotationHook {
            provider: "github",
            configured_at: "Settings \u{2192} Integrations \u{2192} GitHub App",
            guidance:
                "Generate a new private key for the GitHub App and delete the disclosed one in \
                 the App's settings. Every installation token already minted from the old key \
                 stays valid until it expires, so revoke the installation's tokens too if the \
                 App's settings offer it.",
            revocation_suffices: false,
        };
    }
    if id.starts_with("github-installation:") {
        return RotationHook {
            provider: "github",
            configured_at: "Settings \u{2192} Integrations \u{2192} GitHub App",
            guidance: "An installation token is short-lived and Cairn leases it for exactly the \
                 deadline GitHub gave it, so revoking the lease and waiting out that deadline \
                 ends it. Rotate the App's private key as well if the disclosure could have \
                 reached it.",
            revocation_suffices: true,
        };
    }
    if id.starts_with("mcp-oauth:") {
        return RotationHook {
            provider: "mcp-server",
            configured_at: "Settings \u{2192} MCP servers",
            guidance: "Disconnect and re-authorize the server so the OAuth grant is re-issued. \
                 Revoking Cairn's copy does not revoke the token at the authorization server.",
            revocation_suffices: false,
        };
    }
    if id.starts_with("mcp-server:") {
        return RotationHook {
            provider: "mcp-server",
            configured_at: "Settings \u{2192} MCP servers",
            guidance:
                "Issue a new key at the upstream service, then replace the value Cairn resolves \
                 \u{2014} in the secret field for a stored value, or in the environment for a \
                 `${VAR}` the server declares. Cairn expands the reference per call, so the new \
                 value takes effect on the next round without a restart.",
            revocation_suffices: false,
        };
    }
    if id.starts_with("ingress-endpoint:") {
        return RotationHook {
            provider: "webhook-endpoint",
            configured_at: "Settings \u{2192} GitHub and Git \u{2192} Event endpoints",
            guidance: "Rotate the endpoint, then give the sender the new secret. The old secret \
                 may still be accepted for 24 hours after a rotation; to stop it at once, revoke \
                 the endpoint and make a new one.",
            revocation_suffices: false,
        };
    }
    if id.starts_with("inference-deployment:") {
        return RotationHook {
            provider: "inference-deployment",
            configured_at: "none \u{2014} minted when the deployment starts",
            guidance:
                "Stop the deployment, then start it again once it has stopped. Cairn forgets \
                 the key when the deployment stops and gives the next start a new one; the \
                 running engine accepts the disclosed key until then.",
            revocation_suffices: false,
        };
    }
    if id.starts_with("pack-credential:") {
        return RotationHook {
            provider: "pack-credential",
            configured_at: "the Library, on the providing pack's credential",
            guidance:
                "Issue a new key at the service the pack's provider calls, revoke the disclosed \
                 one there, and store the replacement on the pack's credential. The provider \
                 reads it on its next request.",
            revocation_suffices: false,
        };
    }
    if id.starts_with("pack-oauth:") {
        return RotationHook {
            provider: "pack-oauth",
            configured_at: "the Library, on the providing pack's credential",
            guidance: "Sign the credential out and connect it again so the authorization \
                 server issues a new grant, and revoke the old grant at that service. \
                 Revoking Cairn's copy does not revoke the token there.",
            revocation_suffices: false,
        };
    }
    if id.starts_with("web-provider:") {
        return RotationHook {
            provider: "web-provider",
            configured_at: "Settings \u{2192} Channels",
            guidance: "Issue a new token at the service, revoke the disclosed one there, and \
                 store the replacement.",
            revocation_suffices: false,
        };
    }
    if id.starts_with("model-backend:") {
        return RotationHook {
            provider: "model-backend",
            configured_at: "Settings \u{2192} Accounts",
            guidance:
                "Revoke the disclosed API key at the model provider and sign in again, or store \
                 a replacement key. A backend key is injected into the agent process's own \
                 environment, so revoking the lease governs re-issuance only \u{2014} a process \
                 already holding it is unaffected until it restarts.",
            revocation_suffices: false,
        };
    }
    if id.starts_with("secret-slot:") {
        return RotationHook {
            provider: "secret-slot",
            configured_at: "a secret_slot request card, filed again with rotate: true",
            guidance:
                "Issue a new credential at the service the slot's consumer reaches (the storage \
                 endpoint or the MCP server the slot is bound to), revoke the disclosed one \
                 there, and store the replacement on a Replace card. The slot keeps its \
                 reference and its consumer reads the new generation on its next use.",
            revocation_suffices: false,
        };
    }
    if id == "account-device" {
        return RotationHook {
            provider: "cairn-cloud",
            configured_at: "Settings \u{2192} Account",
            guidance: "Sign this device out of the Cairn account and sign back in.",
            revocation_suffices: false,
        };
    }
    if id.starts_with("batch-capability:") {
        return RotationHook {
            provider: "cairn-runner",
            configured_at: "none \u{2014} minted per batch",
            guidance:
                "A per-batch executor relay capability is authorized only for the batch that \
                 minted it and is released when that batch ends, so it is already dead. No \
                 operator action is required.",
            revocation_suffices: true,
        };
    }
    if id.starts_with("run-mcp-bearer:") {
        return RotationHook {
            provider: "cairn-runner",
            configured_at: "none \u{2014} minted per run",
            guidance:
                "A run's MCP bearer is validated by this runner alone, against the lease it was \
                 minted into, so revoking that lease ends it everywhere. It is also revoked when \
                 its run finalizes and dropped when the runner restarts. No operator action is \
                 required.",
            revocation_suffices: true,
        };
    }
    if id.starts_with("codex-pool-mcp-bearer:") {
        return RotationHook {
            provider: "cairn-runner",
            configured_at: "none \u{2014} minted per pooled Codex server",
            guidance:
                "A pooled Codex server's MCP bearer is validated by this runner alone and speaks \
                 only for the calls live on that one server. Revoking its lease ends it; it is \
                 also revoked when the server closes and dropped when the runner restarts. No \
                 operator action is required.",
            revocation_suffices: true,
        };
    }
    if id.starts_with("callback:") || category == Some(SecretCategory::CallbackCredential) {
        return RotationHook {
            provider: "cairn-runner",
            configured_at: "none \u{2014} minted per run",
            guidance:
                "The MCP callback credential is minted by this runner and re-minted on restart. \
                 Restarting the runner ends the disclosed one.",
            revocation_suffices: false,
        };
    }

    RotationHook {
        provider: "unknown",
        configured_at: "unknown",
        guidance:
            "Cairn has no rotation guidance for this credential producer. Identify where the \
             value is issued and rotate it there; treat the credential as live until you have.",
        revocation_suffices: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::security::broker::CredentialSource;

    fn every_source() -> Vec<CredentialSource> {
        let all = vec![
            CredentialSource::McpVar {
                credential_key: "linear".to_string(),
                var: "LINEAR_API_KEY".to_string(),
            },
            CredentialSource::McpOAuth {
                credential_key: "linear".to_string(),
            },
            CredentialSource::WebProvider {
                provider: "discord".to_string(),
                var: "DISCORD_BOT_TOKEN".to_string(),
            },
            CredentialSource::PackCredential {
                pack: "tavily".to_string(),
                credential: "api-key".to_string(),
                var: "TAVILY_API_KEY".to_string(),
            },
            CredentialSource::PackOAuth {
                pack: "example".to_string(),
                credential: "login".to_string(),
            },
            CredentialSource::GitHubApp { app_id: 1 },
            CredentialSource::GitHubInstallation { installation_id: 2 },
            CredentialSource::ModelBackend {
                provider: "anthropic".to_string(),
                account_id: "acct".to_string(),
            },
            CredentialSource::AccountDevice,
            CredentialSource::RunMcpBearer {
                run_id: "run".to_string(),
                node_uri: "cairn://p/CAIRN/1/1/builder".to_string(),
                serial: 0,
            },
            CredentialSource::CodexPoolMcpBearer {
                server_id: "codex-pool-0".to_string(),
                serial: 1,
            },
            CredentialSource::SecretSlot {
                scope: "ws".to_string(),
                name: "s3.cairn".to_string(),
                field: "secretAccessKey".to_string(),
            },
            CredentialSource::IngressEndpoint {
                endpoint_id: "src_1".to_string(),
            },
            CredentialSource::InferenceDeployment {
                deployment_id: "d-1".to_string(),
            },
        ];
        for source in &all {
            match source {
                CredentialSource::McpVar { .. }
                | CredentialSource::McpOAuth { .. }
                | CredentialSource::WebProvider { .. }
                | CredentialSource::PackCredential { .. }
                | CredentialSource::PackOAuth { .. }
                | CredentialSource::GitHubApp { .. }
                | CredentialSource::GitHubInstallation { .. }
                | CredentialSource::ModelBackend { .. }
                | CredentialSource::AccountDevice
                | CredentialSource::RunMcpBearer { .. }
                | CredentialSource::CodexPoolMcpBearer { .. }
                | CredentialSource::SecretSlot { .. }
                | CredentialSource::IngressEndpoint { .. }
                | CredentialSource::InferenceDeployment { .. } => {}
            }
        }
        all
    }

    #[test]
    fn every_credential_producer_has_rotation_guidance() {
        for source in every_source() {
            let hook = rotation_hook(&source.secret_id(), None);
            assert_ne!(
                hook.provider, "unknown",
                "{:?} resolves to no rotation guidance, so an incident about it would tell \
                 the operator nothing",
                source
            );
        }
    }

    #[test]
    fn an_unknown_producer_says_so_rather_than_claiming_safety() {
        let hook = rotation_hook(&SecretId::new("something-new:1"), None);
        assert_eq!(hook.provider, "unknown");
        assert!(!hook.revocation_suffices);
    }

    #[test]
    fn only_provider_bounded_credentials_claim_revocation_suffices() {
        for id in [
            "model-backend:anthropic:acct",
            "mcp-server:linear:LINEAR_API_KEY",
            "web-provider:discord:DISCORD_BOT_TOKEN",
            "pack-oauth:example/login",
            "github-app:1",
            "account-device",
        ] {
            assert!(
                !rotation_hook(&SecretId::new(id), None).revocation_suffices,
                "{id} claims revocation is enough, but its provider still accepts the value"
            );
        }
        assert!(rotation_hook(&SecretId::new("github-installation:2"), None).revocation_suffices);
    }
}
