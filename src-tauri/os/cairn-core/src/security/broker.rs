use std::collections::{BTreeSet, HashMap};

use cairn_common::authorization::{AuthorityAction, AuthorityPlace, AuthorityScope, ToolKind};
use zeroize::Zeroizing;

use crate::config::mcp_servers::McpServerConfig;

use super::registry::{registry, SecretGuard};
use super::secret::{BrokeredSecret, SecretCategory, SecretId, SecretMaterial};

fn workspace_id() -> String {
    crate::authorization::WORKSPACE_ID.to_string()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Declared {
    Secret,
    Configuration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CredentialSource {
    McpVar {
        credential_key: String,
        var: String,
    },
    McpOAuth {
        credential_key: String,
    },
    WebProvider {
        provider: String,
        var: String,
    },
    PackCredential {
        pack: String,
        credential: String,
        var: String,
    },
    PackOAuth {
        pack: String,
        credential: String,
    },
    GitHubApp {
        app_id: i64,
    },
    GitHubInstallation {
        installation_id: i64,
    },
    ModelBackend {
        provider: String,
        account_id: String,
    },
    AccountDevice,
    RunMcpBearer {
        run_id: String,
        node_uri: String,
        serial: u64,
    },
    CodexPoolMcpBearer {
        server_id: String,
        serial: u64,
    },
    // WHY: named by scope and name, not by store reference, because a first
    // supply registers its values before the store has minted one.
    SecretSlot {
        scope: String,
        name: String,
        field: String,
    },
    IngressEndpoint {
        endpoint_id: String,
    },
    InferenceDeployment {
        deployment_id: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LeasedValueEnds {
    WithItsLease,
    AtProviderExpiry,
    Unknown,
}

const GITHUB_PROVIDER: &str = "github";

const CAIRN_CLOUD_PROVIDER: &str = "cairn-cloud";

impl CredentialSource {
    pub fn scope(&self) -> AuthorityScope {
        let place = match self {
            Self::McpVar { credential_key, .. } | Self::McpOAuth { credential_key } => {
                AuthorityPlace::Tool {
                    workspace_id: workspace_id(),
                    kind: ToolKind::McpServer,
                    canonical_name: credential_key.clone(),
                }
            }
            Self::WebProvider { provider, .. } => AuthorityPlace::ExternalAccount {
                provider: provider.clone(),
                account_id: provider.clone(),
            },
            Self::PackCredential {
                pack, credential, ..
            }
            | Self::PackOAuth { pack, credential } => AuthorityPlace::ExternalAccount {
                provider: pack.clone(),
                account_id: credential.clone(),
            },
            Self::GitHubApp { app_id } => AuthorityPlace::ExternalAccount {
                provider: GITHUB_PROVIDER.to_string(),
                account_id: format!("app/{app_id}"),
            },
            Self::GitHubInstallation { installation_id } => AuthorityPlace::ExternalAccount {
                provider: GITHUB_PROVIDER.to_string(),
                account_id: format!("installation/{installation_id}"),
            },
            Self::ModelBackend {
                provider,
                account_id,
            } => AuthorityPlace::ExternalAccount {
                provider: provider.clone(),
                account_id: account_id.clone(),
            },
            Self::AccountDevice => AuthorityPlace::ExternalAccount {
                provider: CAIRN_CLOUD_PROVIDER.to_string(),
                account_id: "device".to_string(),
            },
            Self::RunMcpBearer { node_uri, .. } => AuthorityPlace::Resource {
                canonical_uri: node_uri.clone(),
            },
            // WHY: a pool bearer may act as any run with a call on its server, so it is
            // bounded at the workspace; the MCP endpoint narrows each request to one run.
            Self::CodexPoolMcpBearer { .. } => AuthorityPlace::Workspace {
                workspace_id: workspace_id(),
            },
            // WHY: a slot's authority is its own `SecretSlot` grant, which `slot` checks
            // on every use; this scope is only registration provenance.
            Self::SecretSlot { .. } => AuthorityPlace::Workspace {
                workspace_id: workspace_id(),
            },
            Self::IngressEndpoint { endpoint_id } => AuthorityPlace::ExternalAccount {
                provider: "ingress".to_string(),
                account_id: endpoint_id.clone(),
            },
            Self::InferenceDeployment { deployment_id } => AuthorityPlace::ExternalAccount {
                provider: "inference".to_string(),
                account_id: deployment_id.clone(),
            },
        };
        AuthorityScope::new(place, AuthorityAction::Run)
    }

    pub(super) fn secret_id(&self) -> SecretId {
        SecretId::new(match self {
            Self::McpVar {
                credential_key,
                var,
            } => format!("mcp-server:{credential_key}:{var}"),
            Self::McpOAuth { credential_key } => format!("mcp-oauth:{credential_key}"),
            Self::WebProvider { provider, var } => format!("web-provider:{provider}:{var}"),
            Self::PackCredential {
                pack,
                credential,
                var,
            } => format!("pack-credential:{pack}/{credential}:{var}"),
            Self::PackOAuth { pack, credential } => format!("pack-oauth:{pack}/{credential}"),
            Self::GitHubApp { app_id } => format!("github-app:{app_id}"),
            Self::GitHubInstallation { installation_id } => {
                format!("github-installation:{installation_id}")
            }
            Self::ModelBackend {
                provider,
                account_id,
            } => format!("model-backend:{provider}:{account_id}"),
            Self::AccountDevice => "account-device".to_string(),
            Self::RunMcpBearer { run_id, serial, .. } => {
                format!("run-mcp-bearer:{run_id}:{serial}")
            }
            Self::CodexPoolMcpBearer { server_id, serial } => {
                format!("codex-pool-mcp-bearer:{server_id}:{serial}")
            }
            Self::SecretSlot { scope, name, field } => {
                format!("secret-slot:{scope}/{name}:{field}")
            }
            Self::IngressEndpoint { endpoint_id } => {
                crate::ingress::custody::credential_ref(endpoint_id)
            }
            Self::InferenceDeployment { deployment_id } => {
                format!("inference-deployment:{deployment_id}")
            }
        })
    }

    pub(super) fn leased_value_ends(&self) -> LeasedValueEnds {
        match self {
            Self::RunMcpBearer { .. } | Self::CodexPoolMcpBearer { .. } => {
                LeasedValueEnds::WithItsLease
            }
            // WHY: GitHub honours these until their own expiry, whatever this process revokes.
            Self::GitHubApp { .. } | Self::GitHubInstallation { .. } => {
                LeasedValueEnds::AtProviderExpiry
            }
            Self::McpVar { .. }
            | Self::McpOAuth { .. }
            | Self::WebProvider { .. }
            | Self::PackCredential { .. }
            | Self::PackOAuth { .. }
            | Self::ModelBackend { .. }
            | Self::AccountDevice
            | Self::SecretSlot { .. }
            | Self::IngressEndpoint { .. }
            | Self::InferenceDeployment { .. } => LeasedValueEnds::Unknown,
        }
    }

    fn category(&self) -> SecretCategory {
        match self {
            Self::McpVar { .. } => SecretCategory::ConfiguredMcp,
            Self::McpOAuth { .. } | Self::PackOAuth { .. } => SecretCategory::OAuthToken,
            Self::WebProvider { .. } | Self::PackCredential { .. } | Self::SecretSlot { .. } => {
                SecretCategory::ProviderKey
            }
            Self::GitHubApp { .. } => SecretCategory::ProviderSigningKey,
            Self::GitHubInstallation { .. } => SecretCategory::ProviderToken,
            Self::ModelBackend { .. } => SecretCategory::ModelBackendKey,
            Self::AccountDevice => SecretCategory::AccountToken,
            Self::RunMcpBearer { .. } | Self::CodexPoolMcpBearer { .. } => {
                SecretCategory::CallbackCredential
            }
            Self::IngressEndpoint { .. } => SecretCategory::IngressEndpointSecret,
            Self::InferenceDeployment { .. } => SecretCategory::InferenceDeploymentKey,
        }
    }
}

pub struct BrokeredMcpConfig {
    resolved: McpServerConfig,
    secret_in_listed_field: Option<&'static str>,
}

impl BrokeredMcpConfig {
    pub fn resolved_for_connect(&self) -> &McpServerConfig {
        &self.resolved
    }

    pub fn transport(&self) -> &str {
        &self.resolved.transport
    }

    // WHY: a short secret is never registered for scrubbing, so only the substitution itself knows
    // that a field a process listing shows now holds one.
    pub fn secret_in_listed_field(&self) -> Option<&'static str> {
        self.secret_in_listed_field
    }
}

pub(super) fn register(
    source: &CredentialSource,
    declared: Declared,
    purpose: &str,
    value: String,
) -> Result<SecretId, Unregistered> {
    if declared == Declared::Secret {
        hold(source, purpose, value)?.retain_for_process();
    }
    Ok(source.secret_id())
}

pub(super) fn hold(
    source: &CredentialSource,
    purpose: &str,
    value: String,
) -> Result<SecretGuard<'static>, Unregistered> {
    let secret_id = source.secret_id();
    let scope = source.scope();
    debug_assert_eq!(
        scope.action,
        AuthorityAction::Run,
        "the broker resolves credentials for use; reveal is not an authority it can mint"
    );
    let provenance = format!("{} ({purpose})", scope.shorthand());
    registry()
        .register(
            secret_id.clone(),
            source.category(),
            provenance,
            SecretMaterial::from_string(value),
        )
        .map_err(|error| Unregistered {
            id: secret_id,
            error: error.to_string(),
        })
}

pub(super) struct Unregistered {
    pub id: SecretId,
    pub error: String,
}

impl Unregistered {
    pub(super) fn logged(self) -> SecretId {
        log::warn!(
            "credential {} not registered for scrubbing: {}",
            self.id,
            self.error
        );
        self.id
    }
}

fn stored_secret(
    credential_key: &str,
    var: &str,
    source: &CredentialSource,
    purpose: &str,
) -> Result<Option<BrokeredSecret>, String> {
    stored_value(
        credential_key,
        var,
        cairn_secret_store::SlotKind::Secret,
        source,
        purpose,
    )
}

fn stored_value(
    credential_key: &str,
    var: &str,
    kind: cairn_secret_store::SlotKind,
    source: &CredentialSource,
    purpose: &str,
) -> Result<Option<BrokeredSecret>, String> {
    let locator = crate::config::secrets::place(credential_key)?.value(var, kind)?;
    store::resolve_at(
        &locator,
        source,
        crate::config::secrets::VALUE_FIELD,
        purpose,
    )
    .map_err(|error| error.to_string())
}

#[cfg(any(test, feature = "test-utils"))]
pub(crate) fn stored_text_for_test(
    credential_key: &str,
    var: &str,
    kind: cairn_secret_store::SlotKind,
) -> Result<Option<String>, String> {
    let source = CredentialSource::McpVar {
        credential_key: credential_key.to_string(),
        var: var.to_string(),
    };
    Ok(stored_value(credential_key, var, kind, &source, "test")?
        .map(|value| value.expose().to_string()))
}

fn resolve_mcp_var(
    credential_key: &str,
    authored: &McpServerConfig,
    overrides: &HashMap<String, String>,
    var: &str,
    purpose: &str,
) -> Result<Option<String>, String> {
    Ok(
        resolve_declared_mcp_var(credential_key, authored, overrides, var, purpose)?
            .map(|(value, _)| value),
    )
}

fn resolve_declared_mcp_var(
    credential_key: &str,
    authored: &McpServerConfig,
    overrides: &HashMap<String, String>,
    var: &str,
    purpose: &str,
) -> Result<Option<(String, Declared)>, String> {
    if slot::parse_reference(var).is_some() {
        return Err(format!(
            "`${{{var}}}` is a secret slot and resolves only under its grant"
        ));
    }
    let source = CredentialSource::McpVar {
        credential_key: credential_key.to_string(),
        var: var.to_string(),
    };
    let (value, declared) = match overrides.get(var).filter(|value| !value.is_empty()) {
        Some(value) => (value.clone(), Declared::Secret),
        None => {
            use cairn_secret_store::SlotKind;
            for kind in [SlotKind::Secret, SlotKind::Configuration] {
                let stored = stored_value(credential_key, var, kind, &source, purpose)
                    .map_err(|cause| format!("Cannot resolve MCP variable `{var}`: {cause}"))?;
                if let Some(stored) = stored {
                    let declared = match kind {
                        SlotKind::Secret => Declared::Secret,
                        SlotKind::Configuration => Declared::Configuration,
                    };
                    return Ok(Some((stored.expose().to_string(), declared)));
                }
            }
            let Ok(value) = std::env::var(var) else {
                return Ok(None);
            };
            let declared = if authored.declares_secret(var) {
                Declared::Secret
            } else {
                Declared::Configuration
            };
            (value, declared)
        }
    };
    register(&source, declared, purpose, value.clone()).unwrap_or_else(Unregistered::logged);
    Ok(Some((value, declared)))
}

pub async fn mcp_server(
    credential_key: &str,
    authored: &McpServerConfig,
    overrides: &HashMap<String, String>,
    purpose: &str,
) -> Result<BrokeredMcpConfig, String> {
    let referenced = authored.referenced_vars();
    for declared in &authored.secrets {
        if !referenced.contains(declared) {
            log::warn!(
                "MCP server `{credential_key}` declares `{declared}` a credential, but no \
                 ${{{declared}}} reference exists in its configuration. That declaration \
                 protects nothing."
            );
        }
    }
    let slots = slot::resolve_mcp(credential_key, authored, purpose).await?;
    let mut values = HashMap::new();
    let mut secrets = BTreeSet::new();
    for var in &referenced {
        let (value, declared) = match slots.get(var) {
            Some(value) => (value.to_string(), Declared::Secret),
            None => resolve_declared_mcp_var(credential_key, authored, overrides, var, purpose)
                .map_err(|cause| format!("Refusing MCP server `{credential_key}`: {cause}"))?
                .unwrap_or((String::new(), Declared::Configuration)),
        };
        if declared == Declared::Secret && !value.is_empty() {
            secrets.insert(var.clone());
        }
        values.insert(var.clone(), value);
    }
    let resolved = authored.expand_vars(&|var| values.get(var).cloned().unwrap_or_default());
    Ok(BrokeredMcpConfig {
        resolved,
        secret_in_listed_field: authored.listed_field_referencing(&secrets),
    })
}

pub fn mcp_secret_is_set(credential_key: &str, var: &str) -> Result<bool, String> {
    crate::config::secrets::has_secret(credential_key, var)
}

pub fn mcp_var_is_set(
    credential_key: &str,
    authored: &McpServerConfig,
    var: &str,
) -> Result<bool, String> {
    if slot::parse_reference(var).is_some() {
        return Err(format!(
            "`${{{var}}}` is a slot reference, answered by slot readiness"
        ));
    }
    Ok(resolve_mcp_var(
        credential_key,
        authored,
        &HashMap::new(),
        var,
        "mcp readiness probe",
    )?
    .is_some_and(|value| !value.trim().is_empty()))
}

pub async fn mcp_oauth_token(
    credential_key: &str,
    presented_to: &str,
    purpose: &str,
) -> Result<Option<BrokeredSecret>, String> {
    let Some(value) = crate::security::mcp_oauth::store::get_valid_access_token(
        credential_key,
        Some(presented_to),
    )
    .await?
    else {
        return Ok(None);
    };
    let source = CredentialSource::McpOAuth {
        credential_key: credential_key.to_string(),
    };
    register(&source, Declared::Secret, purpose, value.clone())
        .unwrap_or_else(Unregistered::logged);
    Ok(Some(BrokeredSecret::registered(value, source.secret_id())))
}

pub fn pack_credential(
    pack: &str,
    credential: &str,
    var: &str,
    purpose: &str,
) -> Result<Option<BrokeredSecret>, String> {
    let credential_key = crate::config::secrets::pack_credential_key(pack, credential);
    let source = CredentialSource::PackCredential {
        pack: pack.to_string(),
        credential: credential.to_string(),
        var: var.to_string(),
    };
    Ok(stored_secret(&credential_key, var, &source, purpose)?
        .filter(|key| !key.expose().trim().is_empty()))
}

pub async fn pack_oauth_token(
    pack: &str,
    credential: &str,
    purpose: &str,
) -> Result<Option<BrokeredSecret>, String> {
    let account = crate::web_providers::oauth::account(pack, credential);
    let Some(value) =
        crate::security::mcp_oauth::store::get_valid_access_token(&account, None).await?
    else {
        return Ok(None);
    };
    let source = CredentialSource::PackOAuth {
        pack: pack.to_string(),
        credential: credential.to_string(),
    };
    register(&source, Declared::Secret, purpose, value.clone())
        .unwrap_or_else(Unregistered::logged);
    Ok(Some(BrokeredSecret::registered(value, source.secret_id())))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LegacyKeyAdoption {
    Absent,
    Moved,
    Superseded,
}

pub(crate) fn adopt_legacy_key(
    owner: &str,
    pack: &str,
    credential: &str,
    var: &str,
) -> Result<LegacyKeyAdoption, String> {
    const PURPOSE: &str = "web provider key adoption";
    let legacy = crate::config::secrets::credential_key(owner, None);
    let source = CredentialSource::WebProvider {
        provider: owner.to_string(),
        var: var.to_string(),
    };
    let Some(value) = stored_secret(&legacy, var, &source, PURPOSE)? else {
        return Ok(LegacyKeyAdoption::Absent);
    };
    let target = crate::config::secrets::pack_credential_key(pack, credential);
    let outcome = match pack_credential(pack, credential, var, PURPOSE)? {
        Some(_) => LegacyKeyAdoption::Superseded,
        None if value.expose().trim().is_empty() => LegacyKeyAdoption::Superseded,
        None => {
            crate::config::secrets::set_secret(&target, var, value.expose())?;
            LegacyKeyAdoption::Moved
        }
    };
    crate::config::secrets::delete_secret(&legacy, var)?;
    Ok(outcome)
}

pub fn web_provider_key(
    provider: &str,
    var: &str,
    purpose: &str,
) -> Result<Option<BrokeredSecret>, String> {
    let credential_key = crate::config::secrets::credential_key(provider, None);
    let source = CredentialSource::WebProvider {
        provider: provider.to_string(),
        var: var.to_string(),
    };
    Ok(stored_secret(&credential_key, var, &source, purpose)?
        .filter(|key| !key.expose().trim().is_empty()))
}

pub(crate) fn ingress_secret(
    endpoint_id: &str,
    purpose: &str,
) -> Result<Option<Zeroizing<String>>, String> {
    let locator = crate::ingress::custody::locator(endpoint_id)?;
    let source = CredentialSource::IngressEndpoint {
        endpoint_id: endpoint_id.to_string(),
    };
    store::resolve_at(&locator, &source, &locator.field, purpose)
        .map(|found| found.map(|secret| Zeroizing::new(secret.expose().to_string())))
        .map_err(|error| error.to_string())
}

pub mod github {
    use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
    use reqwest::header::{HeaderMap, HeaderValue, ACCEPT, AUTHORIZATION, USER_AGENT};
    use serde::{Deserialize, Serialize};

    use crate::security::lease::{leases, CredentialLease, LeaseTerms};
    use cairn_common::security::LeaseAudience;
    use cairn_core_base::services::{HttpClient, HttpMethod, HttpResponse, RedirectTarget};
    use cairn_core_base::storage::LocalDb;

    use super::CredentialSource;

    pub const API_BASE: &str = "https://api.github.com";
    const API_HOST: &str = "api.github.com";

    // WHY: GitHub refuses an app JWT that lives longer than ten minutes.
    const APP_JWT_LIFETIME_SECONDS: i64 = 10 * 60;

    const REFRESH_MARGIN_SECONDS: i64 = 300;

    fn audience() -> LeaseAudience {
        LeaseAudience::https(API_HOST)
    }

    fn now() -> i64 {
        chrono::Utc::now().timestamp()
    }

    fn base_headers() -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            ACCEPT,
            HeaderValue::from_static("application/vnd.github+json"),
        );
        headers.insert(USER_AGENT, HeaderValue::from_static("Cairn"));
        headers.insert(
            "X-GitHub-Api-Version",
            HeaderValue::from_static("2022-11-28"),
        );
        headers
    }

    fn authenticated_headers(lease: &CredentialLease, url: &str) -> Result<HeaderMap, String> {
        let parsed =
            reqwest::Url::parse(url).map_err(|error| format!("unusable GitHub URL: {error}"))?;
        if parsed.scheme() != "https" {
            return Err(format!(
                "refusing to send a GitHub credential over {}",
                parsed.scheme()
            ));
        }
        let host = parsed
            .host_str()
            .ok_or_else(|| "GitHub URL has no host to authenticate to".to_string())?;

        let presented = lease
            .present(&LeaseAudience::https(host))
            .map_err(|denied| format!("GitHub credential unusable: {denied}"))?;
        let mut headers = base_headers();
        headers.insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {}", presented.expose()))
                .map_err(|error| error.to_string())?,
        );
        Ok(headers)
    }

    const MAX_REDIRECTS: usize = 5;

    async fn send(
        http: &dyn HttpClient,
        lease: &CredentialLease,
        method: HttpMethod,
        url: &str,
        body: serde_json::Value,
    ) -> Result<HttpResponse, String> {
        let mut current = RedirectTarget::new(url);
        let mut credentialed = true;

        for _ in 0..=MAX_REDIRECTS {
            let headers = if credentialed {
                authenticated_headers(lease, current.as_str())?
            } else {
                base_headers()
            };
            let url = current.as_str();
            let sent = match method {
                HttpMethod::Get => http.get(url, headers).await,
                HttpMethod::Post => http.post(url, body.clone(), headers).await,
                HttpMethod::Put => http.put(url, body.clone(), headers).await,
                HttpMethod::Patch => http.patch(url, body.clone(), headers).await,
                HttpMethod::Delete => http.delete(url, headers).await,
            };
            let response = match sent {
                Ok(response) => {
                    if credentialed {
                        crate::github::reachability::note_answered();
                    }
                    response
                }
                Err(error) => {
                    let unreachable = credentialed
                        .then(|| {
                            crate::github::reachability::ForgeUnreachable::from_kind(error.kind)
                        })
                        .flatten();
                    return Err(match unreachable {
                        Some(unreachable) => {
                            log::warn!("GitHub request failed in transport: {}", error.detail);
                            crate::github::reachability::note_unreachable(&unreachable);
                            unreachable.sentence()
                        }
                        None => error.detail,
                    });
                }
            };

            let target = response.redirect_target().cloned();
            let Some(target) = target else {
                return Ok(response);
            };
            if method != HttpMethod::Get {
                return Err(format!(
                    "refusing to follow a redirect on a {} to {}",
                    method.label(),
                    current.summary()
                ));
            }

            let next = reqwest::Url::parse(current.as_str())
                .and_then(|base| base.join(target.as_str()))
                .map_err(|error| format!("unusable redirect from GitHub: {error}"))?;
            if next.scheme() != "https" {
                return Err(format!(
                    "refusing to follow a GitHub redirect to {}",
                    next.scheme()
                ));
            }
            credentialed = credentialed && next.host_str() == Some(API_HOST);
            current = RedirectTarget::new(next);
        }

        Err(format!(
            "too many redirects from GitHub for {}",
            current.summary()
        ))
    }

    #[derive(Debug, Serialize)]
    struct JwtClaims {
        iat: i64,
        exp: i64,
        iss: i64,
    }

    pub struct AppAuthority {
        app_id: i64,
        jwt: CredentialLease,
    }

    impl AppAuthority {
        pub fn app_id(&self) -> i64 {
            self.app_id
        }

        pub async fn get(&self, http: &dyn HttpClient, url: &str) -> Result<HttpResponse, String> {
            send(
                http,
                &self.jwt,
                HttpMethod::Get,
                url,
                serde_json::Value::Null,
            )
            .await
        }

        pub async fn patch(
            &self,
            http: &dyn HttpClient,
            url: &str,
            body: serde_json::Value,
        ) -> Result<HttpResponse, String> {
            send(http, &self.jwt, HttpMethod::Patch, url, body).await
        }

        pub async fn delete(
            &self,
            http: &dyn HttpClient,
            url: &str,
        ) -> Result<HttpResponse, String> {
            send(
                http,
                &self.jwt,
                HttpMethod::Delete,
                url,
                serde_json::Value::Null,
            )
            .await
        }
    }

    pub(crate) fn app_authority_from_key(
        app_id: i64,
        private_key: &str,
    ) -> Result<AppAuthority, String> {
        let source = CredentialSource::GitHubApp { app_id };
        let issued = now();
        let expires_at = issued + APP_JWT_LIFETIME_SECONDS;

        if let Some(jwt) = leases().live(&source, &audience(), issued + REFRESH_MARGIN_SECONDS) {
            return Ok(AppAuthority { app_id, jwt });
        }

        let claims = JwtClaims {
            // WHY: GitHub rejects a JWT whose `iat` is in its future, so back-date it
            // to absorb clock skew.
            iat: issued - 60,
            exp: expires_at,
            iss: app_id,
        };
        let key = EncodingKey::from_rsa_pem(private_key.as_bytes())
            .map_err(|error| format!("Invalid private key: {error}"))?;
        let jwt = encode(&Header::new(Algorithm::RS256), &claims, &key)
            .map_err(|error| format!("Failed to generate JWT: {error}"))?;

        let jwt = leases().issue(
            LeaseTerms {
                source: &source,
                audience: audience(),
                expires_at,
                purpose: "github app authentication",
            },
            jwt,
        );
        Ok(AppAuthority { app_id, jwt })
    }

    pub async fn app_authority(db: &LocalDb) -> Result<AppAuthority, String> {
        let (app_id, private_key) = crate::github::credentials::app_signing_key(db).await?;
        app_authority_from_key(app_id, &private_key)
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum SendOnceError {
        NotSent(String),
        Unknown(String),
    }

    // WHY: `ForgeUnreachable` says nothing changed on GitHub, which is false for a request that
    // may have arrived before its answer was lost.
    fn send_once_error(error: cairn_core_base::services::HttpError) -> SendOnceError {
        use cairn_core_base::services::TransportKind;
        let unreachable = crate::github::reachability::ForgeUnreachable::from_kind(error.kind);
        if let Some(unreachable) = &unreachable {
            log::warn!("GitHub request failed in transport: {}", error.detail);
            crate::github::reachability::note_unreachable(unreachable);
        }
        match (error.kind, unreachable) {
            (
                TransportKind::Connect | TransportKind::Resolve | TransportKind::NoRoute,
                Some(unreachable),
            ) => SendOnceError::NotSent(unreachable.sentence()),
            (_, Some(unreachable)) => SendOnceError::Unknown(format!(
                "the connection to GitHub failed before it answered ({})",
                unreachable.cause
            )),
            (_, None) => SendOnceError::Unknown(
                "the connection to GitHub failed before it answered".to_string(),
            ),
        }
    }

    pub struct InstallationAuthority {
        app: AppAuthority,
        installation_id: i64,
    }

    impl InstallationAuthority {
        pub fn installation_id(&self) -> i64 {
            self.installation_id
        }

        pub fn app_id(&self) -> i64 {
            self.app.app_id
        }

        pub async fn get(&self, http: &dyn HttpClient, url: &str) -> Result<HttpResponse, String> {
            self.send(http, HttpMethod::Get, url, serde_json::Value::Null)
                .await
        }

        pub async fn post(
            &self,
            http: &dyn HttpClient,
            url: &str,
            body: serde_json::Value,
        ) -> Result<HttpResponse, String> {
            self.send(http, HttpMethod::Post, url, body).await
        }

        pub async fn put(
            &self,
            http: &dyn HttpClient,
            url: &str,
            body: serde_json::Value,
        ) -> Result<HttpResponse, String> {
            self.send(http, HttpMethod::Put, url, body).await
        }

        pub async fn put_once(
            &self,
            http: &dyn HttpClient,
            url: &str,
            body: serde_json::Value,
        ) -> Result<HttpResponse, SendOnceError> {
            let token = self.token(http).await.map_err(SendOnceError::NotSent)?;
            let headers = authenticated_headers(&token, url).map_err(SendOnceError::NotSent)?;
            let response = http
                .put_once(url, body, headers)
                .await
                .map_err(send_once_error)?;
            crate::github::reachability::note_answered();
            Ok(response)
        }

        pub async fn patch(
            &self,
            http: &dyn HttpClient,
            url: &str,
            body: serde_json::Value,
        ) -> Result<HttpResponse, String> {
            self.send(http, HttpMethod::Patch, url, body).await
        }

        pub async fn delete(
            &self,
            http: &dyn HttpClient,
            url: &str,
        ) -> Result<HttpResponse, String> {
            self.send(http, HttpMethod::Delete, url, serde_json::Value::Null)
                .await
        }

        async fn send(
            &self,
            http: &dyn HttpClient,
            method: HttpMethod,
            url: &str,
            body: serde_json::Value,
        ) -> Result<HttpResponse, String> {
            let token = self.token(http).await?;
            send(http, &token, method, url, body).await
        }

        async fn token(&self, http: &dyn HttpClient) -> Result<CredentialLease, String> {
            let source = CredentialSource::GitHubInstallation {
                installation_id: self.installation_id,
            };
            if let Some(live) = leases().live(&source, &audience(), now() + REFRESH_MARGIN_SECONDS)
            {
                return Ok(live);
            }

            let url = format!(
                "{API_BASE}/app/installations/{}/access_tokens",
                self.installation_id
            );
            let response = send(
                http,
                &self.app.jwt,
                HttpMethod::Post,
                &url,
                serde_json::json!({}),
            )
            .await?;
            if !response.is_success() {
                return Err(format!(
                    "GitHub API error: {} - {}",
                    response.status,
                    response.text()
                ));
            }
            let minted: InstallationTokenResponse = response.json()?;
            // WHY: an unreadable expiry falls back to GitHub's documented one-hour
            // token lifetime; `now` would refuse the token and `never` would defeat the lease.
            let expires_at = chrono::DateTime::parse_from_rfc3339(&minted.expires_at)
                .map(|at| at.timestamp())
                .unwrap_or_else(|_| now() + 3600);

            Ok(leases().issue(
                LeaseTerms {
                    source: &source,
                    audience: audience(),
                    expires_at,
                    purpose: "github installation api call",
                },
                minted.token,
            ))
        }
    }

    #[derive(Debug, Deserialize)]
    struct InstallationTokenResponse {
        token: String,
        expires_at: String,
    }

    pub async fn installation_authority(
        db: &LocalDb,
        owner: &str,
    ) -> Result<InstallationAuthority, String> {
        let (_, installation_id) = crate::github::credentials::installation_identity(db, owner)
            .await
            .map_err(|error| error.to_string())?;
        Ok(InstallationAuthority {
            app: app_authority(db).await?,
            installation_id,
        })
    }

    #[cfg(test)]
    pub(crate) fn installation_authority_from_key(
        app_id: i64,
        installation_id: i64,
        private_key: &str,
    ) -> Result<InstallationAuthority, String> {
        Ok(InstallationAuthority {
            app: app_authority_from_key(app_id, private_key)?,
            installation_id,
        })
    }

    pub fn revoke_all() -> usize {
        leases().revoke_audience(&audience())
    }

    pub fn revoke_installation(installation_id: i64) -> usize {
        leases().revoke_source(&CredentialSource::GitHubInstallation { installation_id })
    }
}

pub mod slot {
    use std::collections::BTreeMap;
    use std::sync::{Arc, OnceLock};

    use cairn_common::authorization::{
        AuthorityAction, AuthorityDecision, AuthorityMutation, AuthorityPrincipal,
        AuthorityRequest, AuthorityScope, SlotConsumer, SlotUse, SlotUseRecord,
    };
    use cairn_common::secret_slot::{HttpOrigin, SlotScope};
    use cairn_core_base::object_storage::{s3_origin, S3Target};
    use cairn_db::storage::secret_slots;
    use cairn_secret_store::{
        Family, Locator, Provenance, SecretBackend, SecretRef, SlotKind, SlotMeta, SlotValue,
        SlotWrite, Unavailable,
    };
    use zeroize::Zeroizing;

    use super::{store, BrokeredSecret, CredentialSource, Declared};
    use crate::config::mcp_servers::{McpServerConfig, NotReady};
    use cairn_core_base::storage::LocalDb;

    static AUTHORITY: OnceLock<Arc<LocalDb>> = OnceLock::new();

    const STORE_OPEN_POLL: std::time::Duration = std::time::Duration::from_millis(500);

    pub const STORE_FIELD: &str = "value";

    pub fn install(db: Arc<LocalDb>) {
        let _ = AUTHORITY.set(db);
    }

    fn authority() -> Option<Arc<LocalDb>> {
        AUTHORITY.get().cloned()
    }

    pub fn refusal(name: &str) -> String {
        format!(
            "This consumer cannot use secret slot {name}. File a secret_slot request naming this consumer and audience; the operator decides."
        )
    }

    fn unavailable(name: &str, error: &Unavailable) -> String {
        log::warn!("secret slot {name} refused: the secret store is unavailable: {error}");
        unavailable_reason(name, error)
    }

    fn unavailable_reason(name: &str, error: &Unavailable) -> String {
        format!("The secret store cannot answer for secret slot {name}: {error}")
    }

    pub fn locator(scope: &SlotScope, name: &str) -> Result<Locator, String> {
        let scope = match scope {
            SlotScope::Workspace => cairn_secret_store::Scope::Workspace,
            SlotScope::Project { project_id } => {
                cairn_secret_store::Scope::project(project_id.clone())
                    .map_err(|error| error.to_string())?
            }
        };
        Locator::new(Family::Operator, scope, name, STORE_FIELD).map_err(|error| error.to_string())
    }

    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
    pub struct SlotReference {
        pub project: bool,
        pub name: String,
        pub field: String,
    }

    pub fn parse_reference(var: &str) -> Option<Result<SlotReference, String>> {
        let rest = var.strip_prefix("slot:")?;
        let (project, rest) = match rest.strip_prefix("project/") {
            Some(rest) => (true, rest),
            None => (false, rest),
        };
        Some(match rest.split_once('/') {
            Some((name, field))
                if cairn_common::secret_slot::valid_slot_name(name)
                    && cairn_common::secret_slot::valid_field_name(field) =>
            {
                Ok(SlotReference {
                    project,
                    name: name.to_string(),
                    field: field.to_string(),
                })
            }
            _ => Err(format!(
                "`${{{var}}}` is not a slot reference: use ${{slot:<name>/<field>}} or ${{slot:project/<name>/<field>}}"
            )),
        })
    }

    pub fn mcp_consumer(credential_key: &str, authored: &McpServerConfig) -> SlotConsumer {
        SlotConsumer::McpServer {
            canonical_name: credential_key.to_string(),
            fingerprint: cairn_packs::server_config::fingerprint_mcp_config(
                crate::authorization::WORKSPACE_ID,
                None,
                credential_key,
                "use",
                Some(authored),
            ),
        }
    }

    pub fn mcp_audience(authored: &McpServerConfig) -> Result<Option<HttpOrigin>, String> {
        if authored.transport == "stdio" {
            return Ok(None);
        }
        let url = authored
            .url
            .as_deref()
            .ok_or("a remote MCP server names no URL")?;
        HttpOrigin::of_url(url).map(Some)
    }

    pub struct SlotValues {
        values: BTreeMap<String, BrokeredSecret>,
    }

    impl SlotValues {
        pub fn field(&self, field: &str) -> Option<&BrokeredSecret> {
            self.values.get(field)
        }
    }

    fn source(scope: &SlotScope, name: &str, field: &str) -> CredentialSource {
        CredentialSource::SecretSlot {
            scope: scope.key(),
            name: name.to_string(),
            field: field.to_string(),
        }
    }

    pub(crate) fn register_supplied(
        scope: &SlotScope,
        name: &str,
        field: &str,
        value: &str,
    ) -> Result<(), String> {
        super::register(
            &source(scope, name, field),
            Declared::Secret,
            "secret_slot supply",
            value.to_string(),
        )
        .map(|_| ())
        .map_err(|refused| refused.error)
    }

    pub(crate) fn store_fields(
        scope: &SlotScope,
        name: &str,
        label: &str,
        audience: Option<&HttpOrigin>,
        provenance: Provenance,
        fields: &[(String, Zeroizing<String>)],
    ) -> Result<SlotMeta, String> {
        // WHY: an open secret_slot card for this slot now reads as replacing a stored value.
        crate::operator_requests::republish::signal(
            crate::operator_requests::republish::FactsInput::SecretSlots,
        );
        let value = fields
            .iter()
            .fold(SlotValue::empty(), |value, (field, text)| {
                value.with(field.clone(), text.clone())
            });
        let write = SlotWrite {
            locator: locator(scope, name)?,
            kind: SlotKind::Secret,
            label: label.to_string(),
            provenance,
            audience: audience.map(ToString::to_string),
            value,
        };
        store::put_fields(&|field| source(scope, name, field), write, &[])
            .map_err(|error| error.to_string())
    }

    #[doc(hidden)]
    pub fn stored(scope: &SlotScope, name: &str) -> Result<Option<SlotMeta>, String> {
        store::lookup(&locator(scope, name)?).map_err(|error| error.to_string())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn resolve(
        db: &Arc<LocalDb>,
        scope: &SlotScope,
        name: &str,
        fields: &[String],
        consumer: SlotConsumer,
        audience: Option<HttpOrigin>,
        run_id: Option<&str>,
        purpose: &str,
    ) -> Result<SlotValues, String> {
        let backend = store::backend().map_err(|error| unavailable(name, &error))?;
        resolve_in(
            &*backend,
            db,
            scope,
            name,
            fields,
            &[],
            consumer,
            audience,
            run_id,
            purpose,
        )
        .await
        .map_err(|error| error.to_string())
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum SlotUseError {
        Refused(String),
        StoreUnavailable(String),
    }

    impl std::fmt::Display for SlotUseError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match self {
                Self::Refused(text) | Self::StoreUnavailable(text) => f.write_str(text),
            }
        }
    }

    pub(crate) enum Bound {
        To {
            consumer: SlotConsumer,
            audience: Option<HttpOrigin>,
        },
        Recorded,
    }

    #[derive(Clone, Copy)]
    pub(crate) enum Asking<'a> {
        Probe,
        Pinned(&'a Pin),
        Use {
            principal: &'a AuthorityPrincipal,
            record: Option<&'a SlotUseRecord>,
        },
        RefusalOnly {
            principal: &'a AuthorityPrincipal,
            record: &'a SlotUseRecord,
        },
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub(crate) struct Pin {
        pub grant_id: String,
        pub generation: u64,
    }

    #[derive(Debug, PartialEq, Eq)]
    pub(crate) enum Refused {
        Unavailable(String),
        Absent,
        Denied(String),
    }

    #[doc(hidden)]
    #[non_exhaustive]
    pub struct Admitted {
        pub meta: SlotMeta,
        pub row: secret_slots::SecretSlotRow,
        pub consumer: SlotConsumer,
        pub audience: Option<HttpOrigin>,
        pub grant_id: String,
        pub request: AuthorityRequest,
    }

    impl Admitted {
        pub(crate) fn pin(&self) -> Pin {
            Pin {
                grant_id: self.grant_id.clone(),
                generation: self.meta.generation,
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn admit(
        backend: &dyn SecretBackend,
        db: &Arc<LocalDb>,
        scope: &SlotScope,
        name: &str,
        fields: &[String],
        bound: Bound,
        asking: Asking<'_>,
        purpose: &str,
    ) -> Result<Admitted, Refused> {
        let deny = |cause: String| {
            match asking {
                Asking::Use { .. } => {
                    log::warn!("secret slot {name} refused for {purpose}: {cause}")
                }
                Asking::Probe | Asking::Pinned(_) | Asking::RefusalOnly { .. } => {
                    log::debug!("secret slot {name} not admitted for {purpose}: {cause}")
                }
            }
            Refused::Denied(refusal(name))
        };
        let locator = locator(scope, name).map_err(deny)?;
        let meta = backend
            .lookup(&locator)
            .map_err(|error| {
                Refused::Unavailable(match asking {
                    Asking::Use { .. } | Asking::Pinned(_) => unavailable(name, &error),
                    Asking::Probe | Asking::RefusalOnly { .. } => unavailable_reason(name, &error),
                })
            })?
            .ok_or(Refused::Absent)?;
        let row = secret_slots::get_slot(db, crate::authorization::WORKSPACE_ID, scope, name)
            .await
            .map_err(|e| deny(format!("slot row unreadable: {e}")))?
            .ok_or_else(|| deny("never supplied".into()))?;
        if meta.slot_ref.as_str() != row.slot_ref {
            return Err(deny(
                "the store holds no slot under the supplied reference".into(),
            ));
        }
        for field in fields {
            if !row.fields.iter().any(|known| known.name == *field) {
                return Err(deny(format!("no field {field}")));
            }
        }
        let (consumer, audience) = match bound {
            Bound::To { consumer, audience } => (consumer, audience),
            Bound::Recorded => recorded_binding(db, &row.grant_id).await.map_err(deny)?,
        };
        let request = AuthorityRequest::new(
            AuthorityScope::new(
                cairn_common::authorization::AuthorityPlace::SecretSlot {
                    workspace_id: crate::authorization::WORKSPACE_ID.to_string(),
                    slot_ref: row.slot_ref.clone(),
                    scope: scope.key(),
                    name: name.to_string(),
                },
                AuthorityAction::Run,
            ),
            AuthorityMutation::Update,
            format!("use secret slot {name} ({purpose})"),
        )
        .with_slot_use(SlotUse {
            consumer: consumer.clone(),
            audience: audience.clone(),
            generation: meta.generation,
        });
        // WHY: boxed because every slot use awaits `admit`, and holding the journal
        // futures inline grows each caller's future enough to overflow deep stacks.
        let decision = match asking {
            Asking::Use { principal, record } => {
                Box::pin(crate::authorization::slot_use(
                    db,
                    &request,
                    principal.clone(),
                    record.cloned(),
                ))
                .await
            }
            Asking::Probe | Asking::Pinned(_) => {
                crate::authorization::slot_grant(db, &request).await
            }
            Asking::RefusalOnly { principal, record } => {
                let decision = crate::authorization::slot_grant(db, &request).await;
                if let Some(refused) = decision.as_ref().ok().filter(|d| !d.is_allowed()) {
                    if let Err(error) = Box::pin(crate::authorization::journal_slot(
                        db,
                        &request,
                        principal,
                        refused,
                        Some(record.clone()),
                        chrono::Utc::now().timestamp_millis(),
                    ))
                    .await
                    {
                        log::warn!("secret slot {name}: a refusal was not journaled: {error}");
                    }
                }
                decision
            }
        }
        .map_err(deny)?;
        let AuthorityDecision::AllowedByGrant { grant_id, .. } = decision else {
            return Err(deny(
                "no grant binds this consumer, audience and generation".into(),
            ));
        };
        if let Asking::Pinned(pin) = asking {
            if grant_id != pin.grant_id || meta.generation != pin.generation {
                return Err(deny(
                    "the grant this operation opened under no longer admits it".into(),
                ));
            }
        }
        Ok(Admitted {
            meta,
            row,
            consumer,
            audience,
            grant_id,
            request,
        })
    }

    async fn recorded_binding(
        db: &LocalDb,
        grant_id: &str,
    ) -> Result<(SlotConsumer, Option<HttpOrigin>), String> {
        crate::authorization::get_grant(db, grant_id)
            .await?
            .ok_or("the slot's grant is gone")?
            .constraints
            .constraints
            .into_iter()
            .find_map(|constraint| match constraint {
                cairn_common::authorization::AuthorityConstraint::SlotBinding {
                    consumer,
                    audience,
                    ..
                } => Some((consumer, audience)),
                _ => None,
            })
            .ok_or_else(|| "the slot's grant binds no consumer".to_string())
    }

    pub(crate) fn store_unavailable() -> Option<String> {
        crate::security::secret_store::unavailable()
    }

    pub(crate) async fn filled(
        db: &Arc<LocalDb>,
        scope: &SlotScope,
        name: &str,
    ) -> Result<Option<Admitted>, String> {
        let backend = store::backend().map_err(|error| unavailable_reason(name, &error))?;
        match admit(
            &*backend,
            db,
            scope,
            name,
            &[],
            Bound::Recorded,
            Asking::Probe,
            "slot presence",
        )
        .await
        {
            Ok(admitted) => Ok(Some(admitted)),
            Err(Refused::Unavailable(reason)) => Err(reason),
            Err(Refused::Absent | Refused::Denied(_)) => Ok(None),
        }
    }

    #[allow(clippy::too_many_arguments)]
    #[doc(hidden)]
    pub async fn resolve_in(
        backend: &dyn SecretBackend,
        db: &Arc<LocalDb>,
        scope: &SlotScope,
        name: &str,
        fields: &[String],
        optional: &[String],
        consumer: SlotConsumer,
        audience: Option<HttpOrigin>,
        run_id: Option<&str>,
        purpose: &str,
    ) -> Result<SlotValues, SlotUseError> {
        let principal = AuthorityPrincipal {
            run_id: run_id.map(str::to_string),
            ..Default::default()
        };
        let admitted = admit(
            backend,
            db,
            scope,
            name,
            fields,
            Bound::To { consumer, audience },
            Asking::Use {
                principal: &principal,
                record: None,
            },
            purpose,
        )
        .await
        .map_err(|refused| use_error(name, purpose, refused))?;
        unseal(backend, scope, name, fields, optional, &admitted, purpose)
    }

    pub(crate) fn use_error(name: &str, purpose: &str, refused: Refused) -> SlotUseError {
        match refused {
            Refused::Unavailable(reason) => SlotUseError::StoreUnavailable(reason),
            Refused::Denied(reason) => SlotUseError::Refused(reason),
            Refused::Absent => {
                log::warn!("secret slot {name} refused for {purpose}: the store holds no slot");
                SlotUseError::Refused(refusal(name))
            }
        }
    }

    pub(crate) fn unseal(
        backend: &dyn SecretBackend,
        scope: &SlotScope,
        name: &str,
        fields: &[String],
        optional: &[String],
        admitted: &Admitted,
        purpose: &str,
    ) -> Result<SlotValues, SlotUseError> {
        let Admitted { meta, row, .. } = admitted;
        let refuse = |cause: String| {
            log::warn!("secret slot {name} refused for {purpose}: {cause}");
            SlotUseError::Refused(refusal(name))
        };
        let declared = |field: &String| row.fields.iter().any(|known| known.name == *field);
        let wanted: Vec<&str> = fields
            .iter()
            .chain(
                optional
                    .iter()
                    .filter(|field| declared(field) && !fields.contains(field)),
            )
            .map(String::as_str)
            .collect();
        // WHY: only an admitted caller reaches this unseal, so a store failure here
        // may carry the store's reason without becoming an oracle.
        match store::resolve_with(
            backend,
            &meta.slot_ref,
            &wanted,
            Some(meta.generation),
            &|field| source(scope, name, field),
            purpose,
            cairn_secret_store::CredentialAccess::PromptAllowed,
        )
        .map_err(|error| SlotUseError::StoreUnavailable(unavailable(name, &error)))?
        {
            store::SlotFields::Absent => Err(refuse("the slot left the store".into())),
            store::SlotFields::Moved { generation } => Err(refuse(format!(
                "rotated to generation {generation} after generation {} was authorized",
                meta.generation
            ))),
            store::SlotFields::Resolved { values, .. } => {
                if let Some(field) = fields.iter().find(|field| !values.contains_key(*field)) {
                    return Err(refuse(format!("field {field} is absent")));
                }
                Ok(SlotValues { values })
            }
        }
    }

    const S3_ACCESS_KEY: &str = "accessKeyId";
    const S3_SECRET_KEY: &str = "secretAccessKey";
    const S3_SESSION_TOKEN: &str = "sessionToken";

    #[doc(hidden)]
    pub enum StoreSource {
        Global,
        #[cfg(any(test, feature = "test-utils"))]
        Fixed(Arc<dyn SecretBackend>),
    }

    impl StoreSource {
        fn backend(&self) -> Result<Arc<dyn SecretBackend>, Unavailable> {
            match self {
                Self::Global => store::backend(),
                #[cfg(any(test, feature = "test-utils"))]
                Self::Fixed(backend) => Ok(backend.clone()),
            }
        }
    }

    pub async fn s3_binding(
        db: Arc<LocalDb>,
        credentials: &cairn_config::storage::CredentialSlotRef,
        target: &S3Target,
    ) -> Result<Arc<SlotS3Binding>, String> {
        s3_binding_in(StoreSource::Global, db, credentials, target)
            .await
            .map(Arc::new)
    }

    #[doc(hidden)]
    pub async fn s3_binding_in(
        store: StoreSource,
        db: Arc<LocalDb>,
        credentials: &cairn_config::storage::CredentialSlotRef,
        target: &S3Target,
    ) -> Result<SlotS3Binding, String> {
        let scope = match &credentials.project {
            None => SlotScope::Workspace,
            Some(project) => SlotScope::Project {
                project_id: project_id(&db, project).await?,
            },
        };
        Ok(SlotS3Binding {
            db,
            scope,
            name: credentials.slot.clone(),
            origin: s3_origin(target)?,
            region: target.region.clone(),
            bucket: target.bucket.clone(),
            path_style: target.path_style,
            store,
        })
    }

    async fn project_id(db: &LocalDb, project: &str) -> Result<String, String> {
        db.query_opt(
            "SELECT id FROM projects WHERE id=?1 OR lower(key)=?1 LIMIT 1".to_string(),
            (project.to_string(),),
            |row| cairn_core_base::storage::RowExt::text(row, 0),
        )
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("storage credentials name project {project}, which is not known"))
    }

    pub struct SlotS3Binding {
        db: Arc<LocalDb>,
        scope: SlotScope,
        name: String,
        origin: HttpOrigin,
        region: String,
        bucket: String,
        path_style: bool,
        store: StoreSource,
    }

    impl SlotS3Binding {
        pub(crate) async fn validate_destination_slot(&self) -> Result<(), String> {
            let backend = self.backend().map_err(|error| error.to_string())?;
            self.admit_use(&*backend, Asking::Probe, "backup destination settings")
                .await
                .map(|_| ())
                .map_err(|error| match error {
                    Refused::Unavailable(reason) => reason,
                    Refused::Absent | Refused::Denied(_) => refusal(&self.name),
                })
        }

        pub fn name(&self) -> &str {
            &self.name
        }

        fn key_in<'a>(&self, url: &'a url::Url) -> Option<&'a str> {
            let path = url.path();
            if self.path_style {
                match path.strip_prefix(&format!("/{}", self.bucket)) {
                    Some("") => Some(""),
                    Some(rest) if rest.starts_with('/') => Some(&rest[1..]),
                    _ => None,
                }
            } else {
                Some(path.strip_prefix('/').unwrap_or(path))
            }
        }

        fn object_key(&self, url: &url::Url) -> Option<String> {
            self.key_in(url)
                .filter(|key| !key.is_empty())
                .map(percent_decoded)
        }

        fn out_of_bounds(&self, url: &url::Url, presign: bool) -> Option<&'static str> {
            let Some(key) = self.key_in(url) else {
                return Some("the request is for another bucket");
            };
            if presign && key.is_empty() {
                return Some("a presigned URL must name one object");
            }
            if presign && url.query().is_some() {
                return Some("a presigned URL may not carry a query");
            }
            None
        }

        fn check_target(
            &self,
            url: &url::Url,
            region: &str,
            presign: bool,
            purpose: &str,
        ) -> Result<(), cairn_storage::signing::SignerError> {
            use cairn_storage::signing::SignerError;
            let name = &self.name;
            if let Some(cause) = self.out_of_bounds(url, presign) {
                log::warn!("secret slot {name} refused for {purpose}: {cause}");
                return Err(SignerError::Denied(refusal(name)));
            }
            // WHY: `of_url`'s error quotes the URL, which can name an object key, so only
            // the origin is logged.
            let Ok(origin) = HttpOrigin::of_url(url.as_str()) else {
                log::warn!(
                    "secret slot {name} refused for {purpose}: the request has no http(s) origin"
                );
                return Err(SignerError::Denied(refusal(name)));
            };
            if origin != self.origin {
                log::warn!(
                    "secret slot {name} refused for {purpose}: the request goes to {origin}, not {}",
                    self.origin
                );
                return Err(SignerError::Denied(refusal(name)));
            }
            if region != self.region {
                log::warn!(
                    "secret slot {name} refused for {purpose}: the request is scoped to another region"
                );
                return Err(SignerError::Denied(refusal(name)));
            }
            Ok(())
        }

        fn backend(&self) -> Result<Arc<dyn SecretBackend>, cairn_storage::signing::SignerError> {
            self.store.backend().map_err(|error| {
                cairn_storage::signing::SignerError::Unavailable(unavailable(&self.name, &error))
            })
        }

        async fn admit_use(
            &self,
            backend: &dyn SecretBackend,
            asking: Asking<'_>,
            purpose: &str,
        ) -> Result<Admitted, Refused> {
            admit(
                backend,
                &self.db,
                &self.scope,
                &self.name,
                &[S3_ACCESS_KEY.to_string(), S3_SECRET_KEY.to_string()],
                Bound::To {
                    consumer: SlotConsumer::StorageBackend,
                    audience: Some(self.origin.clone()),
                },
                asking,
                purpose,
            )
            .await
        }

        fn unseal_keys(
            &self,
            backend: &dyn SecretBackend,
            admitted: &Admitted,
            purpose: &str,
        ) -> Result<SlotValues, SlotUseError> {
            unseal(
                backend,
                &self.scope,
                &self.name,
                &[S3_ACCESS_KEY.to_string(), S3_SECRET_KEY.to_string()],
                &[S3_SESSION_TOKEN.to_string()],
                admitted,
                purpose,
            )
        }

        fn with_credentials<T>(
            &self,
            values: &SlotValues,
            sign: impl FnOnce(
                &cairn_storage::signing::SigningCredentials<'_>,
            ) -> Result<T, cairn_storage::signing::SignerError>,
        ) -> Result<T, cairn_storage::signing::SignerError> {
            let field = |field: &str| values.field(field).map(BrokeredSecret::expose);
            let (Some(access), Some(secret)) = (field(S3_ACCESS_KEY), field(S3_SECRET_KEY)) else {
                return Err(cairn_storage::signing::SignerError::Denied(refusal(
                    &self.name,
                )));
            };
            sign(&cairn_storage::signing::SigningCredentials::new(
                access,
                secret,
                field(S3_SESSION_TOKEN),
            )?)
        }
    }

    fn percent_decoded(encoded: &str) -> String {
        let bytes = encoded.as_bytes();
        let mut out = Vec::with_capacity(bytes.len());
        let mut i = 0;
        while i < bytes.len() {
            let hex = |b: u8| (b as char).to_digit(16);
            match (bytes[i], bytes.get(i + 1), bytes.get(i + 2)) {
                (b'%', Some(&hi), Some(&lo)) if hex(hi).is_some() && hex(lo).is_some() => {
                    out.push((hex(hi).unwrap() * 16 + hex(lo).unwrap()) as u8);
                    i += 3;
                }
                (byte, ..) => {
                    out.push(byte);
                    i += 1;
                }
            }
        }
        String::from_utf8_lossy(&out).into_owned()
    }

    pub mod storage_use;

    #[doc(hidden)]
    pub mod presigned {
        use std::sync::Mutex;
        use std::time::{Duration, SystemTime};

        use cairn_common::secret_slot::SlotScope;
        use cairn_storage::signing::{PresignedUrl, SignerError};

        use crate::security::registry::{registry, SecretGuard};
        use crate::security::{SecretCategory, SecretId, SecretMaterial};

        #[doc(hidden)]
        pub const GRACE: Duration = Duration::from_secs(60);

        static HELD: Mutex<Vec<(SystemTime, SecretGuard<'static>)>> = Mutex::new(Vec::new());

        #[doc(hidden)]
        pub fn id(scope: &SlotScope, name: &str) -> SecretId {
            SecretId::new(format!("s3-presigned:{}/{name}", scope.key()))
        }

        pub(super) fn hold(
            scope: &SlotScope,
            name: &str,
            url: &PresignedUrl,
        ) -> Result<(), SignerError> {
            prune(SystemTime::now());
            let exposed = url.expose()?;
            let signature = exposed
                .query_pairs()
                .find(|(key, _)| key == "X-Amz-Signature")
                .map(|(_, value)| value.into_owned())
                .ok_or(SignerError::InvalidRequest("presigned query"))?;
            let id = id(scope, name);
            let guard = registry()
                .register(
                    id.clone(),
                    SecretCategory::ProviderToken,
                    format!("storage_backend presign ({})", scope.key()),
                    SecretMaterial::from_string(signature),
                )
                .map_err(|error| {
                    log::warn!("presigned URL signature for {id} not registered: {error}");
                    SignerError::InvalidRequest("presigned signature cannot be held for scrubbing")
                })?;
            let dead_at = url.expires_at() + GRACE;
            let mut held = HELD.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            held.push((dead_at, guard));
            let latest = held
                .iter()
                .filter(|(_, guard)| *guard.id() == id)
                .map(|(dead_at, _)| *dead_at)
                .max()
                .unwrap_or(dead_at);
            registry().set_expiry(
                &id,
                latest
                    .duration_since(SystemTime::UNIX_EPOCH)
                    .ok()
                    .map(|since| since.as_secs() as i64),
            );
            Ok(())
        }

        #[doc(hidden)]
        pub fn prune(now: SystemTime) {
            HELD.lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .retain(|(dead_at, _)| *dead_at > now);
        }
    }

    async fn project_of(db: &LocalDb, credential_key: &str) -> Result<String, String> {
        let path = credential_key
            .strip_prefix("project/")
            .and_then(|rest| rest.rsplit_once('/'))
            .map(|(path, _)| path)
            .ok_or("a project slot is referenced only by a project MCP server")?;
        project_id_at(db, path)
            .await?
            .ok_or_else(|| "the project of this MCP server is not known".to_string())
    }

    // WHY: a test build has no installation of its own, and the one database a test process
    // installs may outlive the test that made it.
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn installation_id() -> Result<String, String> {
        Ok("test-installation".into())
    }

    #[cfg(not(any(test, feature = "test-utils")))]
    pub(crate) fn installation_id() -> Result<String, String> {
        static ID: OnceLock<String> = OnceLock::new();
        if let Some(id) = ID.get() {
            return Ok(id.clone());
        }
        let db = authority().ok_or("this installation's id has not been opened yet")?;
        let id = cairn_core_base::storage::run_db_blocking(move || async move {
            cairn_core_base::account::device::installation_device_id(&db).await
        })
        .map_err(|error| format!("this installation's id could not be read: {error}"))?;
        Ok(ID.get_or_init(|| id).clone())
    }

    // WHY: `repo_path` has no unique constraint, and taking the first match could hand one
    // project another's credentials.
    async fn project_id_at(db: &LocalDb, path: &str) -> Result<Option<String>, String> {
        only_project(path, project_ids_at(db, path).await?)
    }

    async fn project_ids_at(db: &LocalDb, path: &str) -> Result<Vec<String>, String> {
        db.query_all(
            "SELECT id FROM projects WHERE repo_path=?1 ORDER BY id".to_string(),
            (path.to_string(),),
            |row| cairn_core_base::storage::RowExt::text(row, 0),
        )
        .await
        .map_err(|e| e.to_string())
    }

    fn only_project(path: &str, mut ids: Vec<String>) -> Result<Option<String>, String> {
        match ids.len() {
            0 | 1 => Ok(ids.pop()),
            _ => Err(shared_checkout(path)),
        }
    }

    pub(crate) fn shared_checkout(path: &str) -> String {
        format!(
            "More than one project uses the checkout {path}, so its credentials cannot be told apart until only one does"
        )
    }

    pub(crate) fn project_at(path: &str) -> Result<Option<String>, String> {
        only_project(path, projects_at(path)?)
    }

    pub(crate) fn projects_at(path: &str) -> Result<Vec<String>, String> {
        let db = authority().ok_or("The project list has not been opened yet")?;
        cairn_core_base::storage::run_db_blocking(
            move || async move { project_ids_at(&db, path).await },
        )
    }

    pub(crate) fn checkout_of(project_id: &str) -> Result<Option<String>, String> {
        let db = authority().ok_or("The project list has not been opened yet")?;
        cairn_core_base::storage::run_db_blocking(move || async move {
            cairn_core_base::run_context::project_path(&db, project_id).await
        })
    }

    #[cfg(not(any(test, feature = "test-utils")))]
    pub(crate) fn endpoint_is_live(endpoint_id: &str) -> Result<bool, String> {
        let db = authority().ok_or("The endpoint list has not been opened yet")?;
        cairn_core_base::storage::run_db_blocking(move || async move {
            Ok(crate::ingress::get_endpoint(&db, endpoint_id)
                .await?
                .is_some_and(|endpoint| endpoint.is_active()))
        })
    }

    struct McpSlot {
        scope: SlotScope,
        name: String,
        audience: Option<HttpOrigin>,
        vars: Vec<(String, String)>,
    }

    impl McpSlot {
        fn fields(&self) -> Vec<String> {
            self.vars.iter().map(|(_, field)| field.clone()).collect()
        }
    }

    async fn mcp_slots(
        db: Option<&Arc<LocalDb>>,
        credential_key: &str,
        authored: &McpServerConfig,
    ) -> Result<Option<(Arc<LocalDb>, Vec<McpSlot>)>, (String, String)> {
        let mut wanted: BTreeMap<(bool, String), Vec<(String, String)>> = BTreeMap::new();
        for var in authored.referenced_vars() {
            if let Some(reference) = parse_reference(&var) {
                let reference = reference.map_err(|error| (var.clone(), error))?;
                wanted
                    .entry((reference.project, reference.name.clone()))
                    .or_default()
                    .push((var.clone(), reference.field));
            }
        }
        if wanted.is_empty() {
            return Ok(None);
        }
        let Some(db) = db else {
            let (_, name) = wanted.keys().next().expect("nonempty");
            log::warn!("secret slot {name} refused: the broker has no grant store");
            return Err((name.clone(), refusal(name)));
        };
        let mut slots = Vec::with_capacity(wanted.len());
        for ((project, name), vars) in wanted {
            let refuse = |cause: String| {
                log::warn!("secret slot {name} refused: {cause}");
                (name.clone(), refusal(&name))
            };
            let audience = mcp_audience(authored).map_err(refuse)?;
            let scope = if project {
                SlotScope::Project {
                    project_id: project_of(db, credential_key).await.map_err(refuse)?,
                }
            } else {
                SlotScope::Workspace
            };
            slots.push(McpSlot {
                scope,
                name,
                audience,
                vars,
            });
        }
        Ok(Some((db.clone(), slots)))
    }

    pub(super) async fn resolve_mcp(
        credential_key: &str,
        authored: &McpServerConfig,
        purpose: &str,
    ) -> Result<std::collections::HashMap<String, Zeroizing<String>>, String> {
        let mut out = std::collections::HashMap::new();
        let Some((db, slots)) = mcp_slots(authority().as_ref(), credential_key, authored)
            .await
            .map_err(|(_, refusal)| refusal)?
        else {
            return Ok(out);
        };
        let consumer = mcp_consumer(credential_key, authored);
        for slot in slots {
            let values = resolve(
                &db,
                &slot.scope,
                &slot.name,
                &slot.fields(),
                consumer.clone(),
                slot.audience,
                None,
                purpose,
            )
            .await?;
            for (var, field) in slot.vars {
                let secret = values.field(&field).ok_or_else(|| refusal(&slot.name))?;
                out.insert(var, Zeroizing::new(secret.expose().to_string()));
            }
        }
        Ok(out)
    }

    pub fn mcp_readiness(
        credential_key: &str,
        authored: &McpServerConfig,
    ) -> Result<Vec<String>, NotReady> {
        readiness_in(store::backend(), authority(), credential_key, authored)
    }

    #[doc(hidden)]
    pub fn readiness_in(
        backend: Result<Arc<dyn SecretBackend>, Unavailable>,
        db: Option<Arc<LocalDb>>,
        credential_key: &str,
        authored: &McpServerConfig,
    ) -> Result<Vec<String>, NotReady> {
        if !authored
            .referenced_vars()
            .iter()
            .any(|var| parse_reference(var).is_some())
        {
            return Ok(Vec::new());
        }
        cairn_core_base::storage::run_db_blocking(move || async move {
            Ok(mcp_readiness_async(backend, db.as_ref(), credential_key, authored).await)
        })
        .unwrap_or_else(|error| Err(NotReady::CredentialUnavailable { error }))
    }

    async fn mcp_readiness_async(
        backend: Result<Arc<dyn SecretBackend>, Unavailable>,
        db: Option<&Arc<LocalDb>>,
        credential_key: &str,
        authored: &McpServerConfig,
    ) -> Result<Vec<String>, NotReady> {
        let Some((db, slots)) = mcp_slots(db, credential_key, authored)
            .await
            .map_err(|(slot, error)| NotReady::SlotRefused { slot, error })?
        else {
            return Ok(Vec::new());
        };
        let consumer = mcp_consumer(credential_key, authored);
        let mut missing = Vec::new();
        for slot in slots {
            let backend = backend
                .as_ref()
                .map_err(|error| NotReady::CredentialUnavailable {
                    error: unavailable_reason(&slot.name, error),
                })?;
            match admit(
                &**backend,
                &db,
                &slot.scope,
                &slot.name,
                &slot.fields(),
                Bound::To {
                    consumer: consumer.clone(),
                    audience: slot.audience.clone(),
                },
                Asking::Probe,
                "mcp readiness probe",
            )
            .await
            {
                Ok(_) => {}
                Err(Refused::Absent) => missing.extend(slot.vars.into_iter().map(|(var, _)| var)),
                Err(Refused::Unavailable(error)) => {
                    return Err(NotReady::CredentialUnavailable { error })
                }
                Err(Refused::Denied(error)) => {
                    return Err(NotReady::SlotRefused {
                        slot: slot.name,
                        error,
                    })
                }
            }
        }
        Ok(missing)
    }

    pub async fn register_stored(db: &LocalDb) -> usize {
        let rows = match secret_slots::list_slots(db, crate::authorization::WORKSPACE_ID).await {
            Ok(rows) => rows,
            Err(error) => {
                log::warn!("stored secret slots could not be listed for scrubbing: {error}");
                return 0;
            }
        };
        if rows.is_empty() {
            return 0;
        }
        let backend = loop {
            match store::backend() {
                Ok(backend) => break backend,
                Err(_) => tokio::time::sleep(STORE_OPEN_POLL).await,
            }
        };
        let mut registered = 0;
        for row in rows {
            let Ok(slot) = SecretRef::parse(&row.slot_ref) else {
                log::warn!("secret slot {} has an unreadable reference", row.name);
                continue;
            };
            let fields: Vec<&str> = row.fields.iter().map(|field| field.name.as_str()).collect();
            match store::resolve_with(
                &*backend,
                &slot,
                &fields,
                None,
                &|field| source(&row.scope, &row.name, field),
                "startup registration",
                cairn_secret_store::CredentialAccess::PromptAllowed,
            ) {
                Ok(store::SlotFields::Resolved { values, .. }) => registered += values.len(),
                Ok(_) => {}
                Err(error) => {
                    log::warn!("secret slot {} unreadable for scrubbing: {error}", row.name)
                }
            }
        }
        registered
    }
}

pub mod account {
    use super::{register, CredentialSource, Declared, Unregistered};

    pub fn device_credential(value: &str) {
        register(
            &CredentialSource::AccountDevice,
            Declared::Secret,
            "cairn account device credential",
            value.to_string(),
        )
        .unwrap_or_else(Unregistered::logged);
    }
}

pub mod backend {
    use crate::security::lease::{leases, LeaseTerms};
    use cairn_common::security::LeaseAudience;

    use super::{CredentialSource, Declared};

    pub const CLAUDE_ROLE: &str = "claude-agent";
    pub const CODEX_ROLE: &str = "codex-agent";

    // WHY: short enough that a rotated key propagates within the hour, long
    // enough that a busy runner does not re-read the identity store per spawn.
    const LEASE_SECONDS: i64 = 3600;

    pub fn agent_credential(
        provider: &str,
        account_id: &str,
        role: &str,
        value: &str,
    ) -> Result<String, String> {
        let source = CredentialSource::ModelBackend {
            provider: provider.to_string(),
            account_id: account_id.to_string(),
        };
        let audience = LeaseAudience::process(role);
        let now = chrono::Utc::now().timestamp();

        let lease = match leases().live(&source, &audience, now) {
            Some(live) => live,
            None => leases().issue(
                LeaseTerms {
                    source: &source,
                    audience: audience.clone(),
                    expires_at: now + LEASE_SECONDS,
                    purpose: "agent process credential",
                },
                value.to_string(),
            ),
        };

        let presented = lease
            .present(&audience)
            .map_err(|denied| format!("backend credential unusable: {denied}"))?;
        Ok(presented.expose().to_string())
    }

    pub fn revoke_role(role: &str) -> usize {
        leases().revoke_audience(&LeaseAudience::process(role))
    }

    pub fn register_injected(provider: &str, account_id: &str, value: &str) {
        super::register(
            &CredentialSource::ModelBackend {
                provider: provider.to_string(),
                account_id: account_id.to_string(),
            },
            Declared::Secret,
            "agent process credential (unleased injection)",
            value.to_string(),
        )
        .unwrap_or_else(super::Unregistered::logged);
    }
}

pub mod store {
    use std::collections::BTreeMap;
    use std::sync::{Arc, OnceLock};

    use cairn_secret_store::{
        BrokerKey, CredentialAccess, Expected, Family, GroupGeneration, LegacySource, Locator,
        MigrationObserver, Presence, Provenance, SealedFileStore, SecretBackend, SecretRef,
        SlotKind, SlotMeta, SlotValue, SlotWrite, StoreError, Unavailable, Unsealed, Via,
    };

    use super::{register, CredentialSource, Declared, Unregistered};
    use crate::security::BrokeredSecret;

    fn broker_key() -> &'static BrokerKey {
        static KEY: OnceLock<BrokerKey> = OnceLock::new();
        KEY.get_or_init(BrokerKey::new)
    }

    pub(super) fn backend() -> Result<Arc<dyn SecretBackend>, Unavailable> {
        crate::security::secret_store::backend()
            .ok_or_else(|| Unavailable::new("the secret store has not been opened yet"))
    }

    pub(crate) fn visit_export_secrets(
        backend: &dyn SecretBackend,
        mut visit: impl FnMut(
            &SlotMeta,
            &[u8],
        ) -> Result<(), cairn_common::workspace_teardown::ExportError>,
    ) -> Result<(), cairn_common::workspace_teardown::ExportError> {
        use cairn_common::workspace_teardown::ExportError;
        use cairn_secret_store::SlotState;

        let mut slots = 0;
        for &family in Family::ALL {
            for meta in backend
                .list(family, None)
                .map_err(|_| ExportError::scrub())?
            {
                if meta.kind != SlotKind::Secret || meta.state == SlotState::Unrecoverable {
                    continue;
                }
                slots += 1;
                if slots > 4096 {
                    return Err(ExportError::scrub());
                }
                let unsealed = backend
                    .unseal_slot(broker_key(), &meta.slot_ref)
                    .map_err(|_| ExportError::scrub())?
                    .ok_or(ExportError::scrub())?;
                for field in unsealed.value.field_names() {
                    let value = unsealed.value.field(field).ok_or(ExportError::scrub())?;
                    if declared(meta.kind, field, value) != Declared::Secret {
                        continue;
                    }
                    visit(&meta, value.as_bytes())?;
                    if family == Family::Provider && field == cairn_models::accounts::OAUTH_FIELD {
                        if let Ok(tokens) =
                            cairn_models::codex::tokens::parse_codex_oauth_tokens(value)
                        {
                            tokens
                                .visit_secret_values(|_, token| visit(&meta, token.as_bytes()))?;
                        } else if let Ok(oauth) =
                            cairn_models::claude::tokens::ClaudeOAuth::parse(value)
                        {
                            oauth.visit_secret_values(|token| visit(&meta, token.as_bytes()))?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    // WHY: a slot can seal its token's expiry beside it. A timestamp is no secret and is too short to
    // scrub for, and the workspace export refuses to run over a secret it cannot scrub.
    fn declared(kind: SlotKind, field: &str, value: &str) -> Declared {
        match kind {
            SlotKind::Secret if field == "expires_at" && value.parse::<i64>().is_ok() => {
                Declared::Configuration
            }
            SlotKind::Secret => Declared::Secret,
            SlotKind::Configuration => Declared::Configuration,
        }
    }

    pub fn presence(locator: &Locator) -> Result<Presence, Unavailable> {
        backend()?.presence(locator)
    }

    pub(crate) fn list(
        family: cairn_secret_store::Family,
        scope: &cairn_secret_store::Scope,
    ) -> Result<Vec<SlotMeta>, Unavailable> {
        backend()?.list(family, Some(scope))
    }

    pub(crate) fn list_every_scope(
        family: cairn_secret_store::Family,
    ) -> Result<Vec<SlotMeta>, Unavailable> {
        backend()?.list(family, None)
    }

    pub fn lookup(locator: &Locator) -> Result<Option<SlotMeta>, Unavailable> {
        backend()?.lookup(locator)
    }

    pub fn group_generation(group: &str) -> Result<Option<GroupGeneration>, Unavailable> {
        backend()?.group_generation(group)
    }

    pub fn ensure_group(group: &str) -> Result<GroupGeneration, StoreError> {
        backend()?.ensure_group(group)
    }

    pub(crate) fn from_this_machine(via: Via) -> Result<Provenance, String> {
        super::slot::installation_id().map(|id| from_installation(id, via))
    }

    pub(crate) fn from_installation(device_id: String, via: Via) -> Provenance {
        let machine = cairn_common::identity::PrincipalRef::Machine { device_id };
        Provenance {
            requester: None,
            supplier: (via != Via::Migration).then(|| machine.clone()),
            supplier_appearance: None,
            writer: machine,
            supplied_at: chrono::Utc::now().timestamp(),
            via,
        }
    }

    pub(crate) fn migrate(
        store: &SealedFileStore,
        source: &dyn LegacySource,
        retry_failed: bool,
        changed: &dyn Fn(),
    ) -> Result<(), StoreError> {
        struct Observer<'a>(&'a dyn Fn());

        impl MigrationObserver for Observer<'_> {
            fn sealing(&self, write: &SlotWrite) {
                register_fields(
                    &|field| match write.locator.family {
                        Family::Inference => CredentialSource::InferenceDeployment {
                            deployment_id: write.locator.owner.clone(),
                        },
                        _ => CredentialSource::SecretSlot {
                            scope: "migration".into(),
                            name: format!("{}/{}", write.locator.owner, write.locator.field),
                            field: field.to_string(),
                        },
                    },
                    write,
                );
            }

            fn changed(&self) {
                (self.0)();
            }
        }

        store.migrate(broker_key(), source, retry_failed, &Observer(changed))
    }

    pub fn put(
        source: &CredentialSource,
        write: SlotWrite,
        groups: &[&str],
    ) -> Result<SlotMeta, StoreError> {
        put_fields(&|_| source.clone(), write, groups)
    }

    pub fn put_fields(
        source_of: &dyn Fn(&str) -> CredentialSource,
        write: SlotWrite,
        groups: &[&str],
    ) -> Result<SlotMeta, StoreError> {
        let stored = put_with(&*backend()?, source_of, write, groups);
        crate::security::secret_store::nudge_migration();
        stored
    }

    pub(crate) fn put_fields_if(
        source_of: &dyn Fn(&str) -> CredentialSource,
        write: SlotWrite,
        groups: &[&str],
        expected: &Expected,
    ) -> Result<Option<SlotMeta>, StoreError> {
        register_fields(source_of, &write);
        backend()?.put_if(write, groups, expected)
    }

    pub fn delete(locator: &Locator, groups: &[&str]) -> Result<bool, StoreError> {
        let forgotten = crate::security::secret_store::forget_original(locator)?;
        let deleted = backend()?.delete(locator, groups);
        crate::security::secret_store::nudge_migration();
        deleted.map(|deleted| deleted || forgotten)
    }

    pub enum SlotFields {
        Absent,
        Moved {
            generation: u64,
        },
        Resolved {
            generation: u64,
            values: BTreeMap<String, BrokeredSecret>,
        },
    }

    pub fn resolve(
        source: &CredentialSource,
        slot: &SecretRef,
        field: &str,
        purpose: &str,
    ) -> Result<Option<BrokeredSecret>, Unavailable> {
        resolve_one(&*backend()?, source, slot, field, purpose)
    }

    pub(crate) fn resolve_at(
        locator: &Locator,
        source: &CredentialSource,
        field: &str,
        purpose: &str,
    ) -> Result<Option<BrokeredSecret>, Unavailable> {
        let backend = backend()?;
        match backend.lookup(locator)? {
            Some(meta) => resolve_one(&*backend, source, &meta.slot_ref, field, purpose),
            None => Ok(None),
        }
    }

    pub(crate) fn readable(locator: &Locator) -> Result<bool, Unavailable> {
        Ok(lookup(locator)?
            .is_some_and(|meta| meta.state == cairn_secret_store::SlotState::Present))
    }

    // WHY: for a slot a database row names. `None` means the store is open and holds no readable
    // value there, so it needs re-entry; a store that cannot answer, or a value still being moved,
    // is `Err` and never reads as missing.
    pub(crate) fn read_named(
        locator: &Locator,
        fields: &[&str],
        source_of: &dyn Fn(&str) -> CredentialSource,
        purpose: &str,
    ) -> Result<Option<BTreeMap<String, BrokeredSecret>>, Unavailable> {
        read_named_with_access(
            locator,
            fields,
            source_of,
            purpose,
            CredentialAccess::PromptAllowed,
        )
    }

    pub(crate) fn read_named_with_access(
        locator: &Locator,
        fields: &[&str],
        source_of: &dyn Fn(&str) -> CredentialSource,
        purpose: &str,
        access: CredentialAccess,
    ) -> Result<Option<BTreeMap<String, BrokeredSecret>>, Unavailable> {
        read_named_from(&*backend()?, locator, fields, source_of, purpose, access)
    }

    fn read_named_from(
        backend: &dyn SecretBackend,
        locator: &Locator,
        fields: &[&str],
        source_of: &dyn Fn(&str) -> CredentialSource,
        purpose: &str,
        access: CredentialAccess,
    ) -> Result<Option<BTreeMap<String, BrokeredSecret>>, Unavailable> {
        let Some(meta) = backend.lookup_with_access(locator, access)? else {
            return Ok(None);
        };
        if meta.state == cairn_secret_store::SlotState::Unrecoverable {
            return Ok(None);
        }
        let read = resolve_with(
            backend,
            &meta.slot_ref,
            fields,
            None,
            source_of,
            purpose,
            access,
        )?;
        Ok(match read {
            SlotFields::Resolved { values, .. } => Some(values),
            SlotFields::Absent | SlotFields::Moved { .. } => None,
        })
    }

    pub fn resolve_fields(
        slot: &SecretRef,
        fields: &[&str],
        generation: Option<u64>,
        source_of: &dyn Fn(&str) -> CredentialSource,
        purpose: &str,
    ) -> Result<SlotFields, Unavailable> {
        resolve_with(
            &*backend()?,
            slot,
            fields,
            generation,
            source_of,
            purpose,
            CredentialAccess::PromptAllowed,
        )
    }

    fn put_with(
        backend: &dyn SecretBackend,
        source_of: &dyn Fn(&str) -> CredentialSource,
        write: SlotWrite,
        groups: &[&str],
    ) -> Result<SlotMeta, StoreError> {
        register_fields(source_of, &write);
        backend.put(write, groups)
    }

    fn register_fields(source_of: &dyn Fn(&str) -> CredentialSource, write: &SlotWrite) {
        for name in write.value.field_names() {
            if let Some(value) = write.value.field(name) {
                register(
                    &source_of(name),
                    declared(write.kind, name, value),
                    "secret store write",
                    value.to_string(),
                )
                .unwrap_or_else(Unregistered::logged);
            }
        }
    }

    fn resolve_one(
        backend: &dyn SecretBackend,
        source: &CredentialSource,
        slot: &SecretRef,
        field: &str,
        purpose: &str,
    ) -> Result<Option<BrokeredSecret>, Unavailable> {
        let read = resolve_with(
            backend,
            slot,
            &[field],
            None,
            &|_| source.clone(),
            purpose,
            CredentialAccess::PromptAllowed,
        )?;
        Ok(match read {
            SlotFields::Resolved { mut values, .. } => values.remove(field),
            SlotFields::Absent | SlotFields::Moved { .. } => None,
        })
    }

    pub(super) fn resolve_with(
        backend: &dyn SecretBackend,
        slot: &SecretRef,
        fields: &[&str],
        generation: Option<u64>,
        source_of: &dyn Fn(&str) -> CredentialSource,
        purpose: &str,
        access: CredentialAccess,
    ) -> Result<SlotFields, Unavailable> {
        let Some(unsealed) = backend.unseal_slot_with_access(broker_key(), slot, access)? else {
            return Ok(SlotFields::Absent);
        };
        let held = unsealed.meta.generation;
        if generation.is_some_and(|wanted| wanted != held) {
            return Ok(SlotFields::Moved { generation: held });
        }
        Ok(SlotFields::Resolved {
            generation: held,
            values: brokered_fields(&unsealed, fields, source_of, purpose),
        })
    }

    fn brokered_fields(
        unsealed: &Unsealed,
        fields: &[&str],
        source_of: &dyn Fn(&str) -> CredentialSource,
        purpose: &str,
    ) -> BTreeMap<String, BrokeredSecret> {
        let mut values = BTreeMap::new();
        for field in fields {
            let Some(value) = unsealed.value.field(field) else {
                continue;
            };
            let id = register(
                &source_of(field),
                declared(unsealed.meta.kind, field, value),
                purpose,
                value.to_string(),
            )
            .unwrap_or_else(Unregistered::logged);
            values.insert(
                field.to_string(),
                BrokeredSecret::registered(value.to_string(), id),
            );
        }
        values
    }

    #[cfg(test)]
    pub(crate) fn text_for_test(
        backend: &dyn SecretBackend,
        slot: &SecretRef,
        field: &str,
    ) -> Option<String> {
        backend
            .unseal_slot(broker_key(), slot)
            .unwrap()?
            .value
            .field(field)
            .map(str::to_string)
    }

    #[derive(Default)]
    pub struct BrokerAccountSecrets {
        injected: Option<Arc<dyn SecretBackend>>,
    }

    impl BrokerAccountSecrets {
        #[cfg(any(test, feature = "test-utils"))]
        pub fn over(backend: Arc<dyn SecretBackend>) -> Self {
            Self {
                injected: Some(backend),
            }
        }

        fn backend(&self) -> Result<Arc<dyn SecretBackend>, Unavailable> {
            self.injected.clone().map_or_else(backend, Ok)
        }

        fn nudge_migration(&self) {
            if self.injected.is_none() {
                crate::security::secret_store::nudge_migration();
            }
        }
    }

    pub(crate) struct BrokerAccountTokens;

    pub(crate) fn token_locator(
        kind: cairn_core_base::account::TokenKind,
        device_id: &str,
    ) -> Result<Locator, String> {
        Locator::new(
            cairn_secret_store::Family::Account,
            cairn_secret_store::Scope::Workspace,
            device_id,
            kind.field(),
        )
        .map_err(|error| error.to_string())
    }

    pub(crate) fn token_slot(
        kind: cairn_core_base::account::TokenKind,
        device_id: &str,
        token: &cairn_core_base::account::StoredToken,
        provenance: Provenance,
    ) -> Result<SlotWrite, String> {
        use zeroize::Zeroizing;

        let mut value = SlotValue::single("token", Zeroizing::new(token.token.clone()));
        if let Some(at) = token.expires_at {
            value = value.with("expires_at", Zeroizing::new(at.to_string()));
        }
        Ok(SlotWrite {
            locator: token_locator(kind, device_id)?,
            kind: SlotKind::Secret,
            label: match kind {
                cairn_core_base::account::TokenKind::Account => "Cairn account sign-in",
                cairn_core_base::account::TokenKind::Anonymous => "Anonymous device token",
            }
            .into(),
            provenance,
            audience: None,
            value,
        })
    }

    impl cairn_core_base::account::AccountTokens for BrokerAccountTokens {
        fn load(
            &self,
            kind: cairn_core_base::account::TokenKind,
            device_id: &str,
        ) -> Result<Option<cairn_core_base::account::StoredToken>, String> {
            let values = read_named(
                &token_locator(kind, device_id)?,
                &["token", "expires_at"],
                &|_| CredentialSource::AccountDevice,
                "cairn cloud authentication",
            )
            .map_err(|error| error.to_string())?;
            Ok(values.and_then(|values| {
                Some(cairn_core_base::account::StoredToken {
                    token: values.get("token")?.expose().to_owned(),
                    expires_at: values
                        .get("expires_at")
                        .and_then(|at| at.expose().parse().ok()),
                })
            }))
        }

        fn save(
            &self,
            kind: cairn_core_base::account::TokenKind,
            device_id: &str,
            token: &cairn_core_base::account::StoredToken,
        ) -> Result<(), String> {
            let write = token_slot(kind, device_id, token, from_this_machine(Via::Refresh)?)?;
            put(&CredentialSource::AccountDevice, write, &[])
                .map(|_| ())
                .map_err(|error| error.to_string())
        }

        fn forget_except(
            &self,
            kind: cairn_core_base::account::TokenKind,
            keep: Option<&str>,
        ) -> Result<(), String> {
            let held = list(
                cairn_secret_store::Family::Account,
                &cairn_secret_store::Scope::Workspace,
            )
            .map_err(|error| error.to_string())?;
            for meta in held {
                if meta.locator.field == kind.field() && Some(meta.locator.owner.as_str()) != keep {
                    delete(&meta.locator, &[]).map_err(|error| error.to_string())?;
                }
            }
            Ok(())
        }
    }

    pub(crate) struct BrokerInstallationSecrets {
        pub(crate) issuer: String,
    }

    impl BrokerInstallationSecrets {
        fn locator(&self) -> Result<Locator, String> {
            Locator::new(
                cairn_secret_store::Family::Account,
                cairn_secret_store::Scope::Workspace,
                &self.issuer,
                "anonymous-installation",
            )
            .map_err(|error| error.to_string())
        }

        fn source(&self, field: &str) -> CredentialSource {
            CredentialSource::SecretSlot {
                scope: "ws".into(),
                name: format!("anonymous-installation:{}", self.issuer),
                field: field.into(),
            }
        }
    }

    impl cairn_core_base::account::anon_device::InstallationSecrets for BrokerInstallationSecrets {
        fn load(
            &self,
        ) -> Result<Option<cairn_core_base::account::anon_device::InstallationCredential>, String>
        {
            let Some(meta) = lookup(&self.locator()?).map_err(|error| error.to_string())? else {
                return Ok(None);
            };
            let fields = ["seed", "device_id", "token", "expires_at"];
            match resolve_fields(
                &meta.slot_ref,
                &fields,
                None,
                &|field| self.source(field),
                "installation enrollment",
            )
            .map_err(|error| error.to_string())?
            {
                SlotFields::Resolved { values, .. } => {
                    let field = |name| values.get(name).map(|secret| secret.expose().to_owned());
                    Ok(Some(
                        cairn_core_base::account::anon_device::InstallationCredential {
                            seed: field("seed").ok_or("Missing sealed installation key")?,
                            device_id: field("device_id"),
                            token: field("token"),
                            expires_at: field("expires_at")
                                .and_then(|value| value.parse().ok())
                                .unwrap_or(0),
                        },
                    ))
                }
                _ => Err("Installation secret changed during read; try again".into()),
            }
        }

        fn save(
            &self,
            credential: &cairn_core_base::account::anon_device::InstallationCredential,
        ) -> Result<(), String> {
            use cairn_common::identity::PrincipalRef;
            use cairn_secret_store::Via;
            use zeroize::Zeroizing;

            let mut value = SlotValue::single("seed", Zeroizing::new(credential.seed.clone()));
            if let Some(id) = &credential.device_id {
                value = value.with("device_id", Zeroizing::new(id.clone()));
            }
            if let Some(token) = &credential.token {
                value = value.with("token", Zeroizing::new(token.clone())).with(
                    "expires_at",
                    Zeroizing::new(credential.expires_at.to_string()),
                );
            }
            let writer = PrincipalRef::Machine {
                device_id: super::slot::installation_id()?,
            };
            put_fields(
                &|field| self.source(field),
                SlotWrite {
                    locator: self.locator()?,
                    kind: SlotKind::Secret,
                    label: "Anonymous installation credential".into(),
                    provenance: Provenance {
                        requester: None,
                        supplier: None,
                        supplier_appearance: None,
                        writer,
                        supplied_at: chrono::Utc::now().timestamp(),
                        via: Via::Minted,
                    },
                    audience: Some(self.issuer.clone()),
                    value,
                },
                &[],
            )
            .map_err(|error| error.to_string())?;
            Ok(())
        }
    }

    fn account_source(provider: &str, account_id: &str) -> CredentialSource {
        CredentialSource::ModelBackend {
            provider: provider.to_string(),
            account_id: account_id.to_string(),
        }
    }

    fn check_account_locator(locator: &Locator) -> Result<(), StoreError> {
        if *locator == cairn_models::accounts::provider_locator(&locator.owner)? {
            return Ok(());
        }
        Err(StoreError::Invalid(
            "this slot does not hold a provider account's credential".into(),
        ))
    }

    fn account_write(
        locator: Locator,
        label: String,
        value: SlotValue,
        provenance: Provenance,
    ) -> SlotWrite {
        SlotWrite {
            locator,
            kind: SlotKind::Secret,
            label,
            provenance,
            audience: None,
            value,
        }
    }

    impl cairn_models::accounts::AccountSecrets for BrokerAccountSecrets {
        fn open_without_prompting(&self) -> Result<(), Unavailable> {
            self.backend()?.open_without_prompting()
        }

        fn resolve(
            &self,
            slot: &SecretRef,
            field: &str,
            provider: &str,
            account_id: &str,
            purpose: &str,
        ) -> Result<Option<BrokeredSecret>, Unavailable> {
            self.resolve_with_access(
                slot,
                field,
                provider,
                account_id,
                purpose,
                CredentialAccess::PromptAllowed,
            )
        }

        fn put(
            &self,
            provider: &str,
            locator: Locator,
            label: String,
            value: SlotValue,
            provenance: Provenance,
        ) -> Result<SlotMeta, StoreError> {
            check_account_locator(&locator)?;
            let source = account_source(provider, &locator.owner);
            let stored = put_with(
                &*self.backend()?,
                &|_| source.clone(),
                account_write(locator, label, value, provenance),
                &[],
            );
            self.nudge_migration();
            stored
        }

        fn read_slot(
            &self,
            slot: &SecretRef,
            fields: &[&str],
            provider: &str,
            account_id: &str,
            purpose: &str,
        ) -> Result<Option<cairn_models::accounts::AccountSlotSnapshot>, Unavailable> {
            self.read_slot_with_access(
                slot,
                fields,
                provider,
                account_id,
                purpose,
                CredentialAccess::PromptAllowed,
            )
        }

        fn read_slot_with_access(
            &self,
            slot: &SecretRef,
            fields: &[&str],
            provider: &str,
            account_id: &str,
            purpose: &str,
            access: CredentialAccess,
        ) -> Result<Option<cairn_models::accounts::AccountSlotSnapshot>, Unavailable> {
            let own = cairn_models::accounts::provider_locator(account_id)
                .map_err(|error| Unavailable::new(error.to_string()))?;
            let Some(unsealed) =
                self.backend()?
                    .unseal_slot_with_access(broker_key(), slot, access)?
            else {
                return Ok(None);
            };
            if unsealed.meta.locator != own {
                return Err(Unavailable::new(format!(
                    "provider account {account_id} names a slot that is not its own"
                )));
            }
            let source = account_source(provider, account_id);
            let values = brokered_fields(&unsealed, fields, &|_| source.clone(), purpose);
            Ok(Some((Expected::from(&unsealed.meta), values)))
        }

        fn lookup(&self, locator: &Locator) -> Result<Option<SlotMeta>, Unavailable> {
            check_account_locator(locator).map_err(|error| Unavailable::new(error.to_string()))?;
            self.backend()?.lookup(locator)
        }

        fn ready_to_replace(
            &self,
            locator: &Locator,
            expected: &Expected,
        ) -> Result<bool, StoreError> {
            check_account_locator(locator)?;
            self.backend()?.ready_to_replace(locator, expected)
        }

        fn remove_if(&self, locator: &Locator, expected: &Expected) -> Result<bool, StoreError> {
            check_account_locator(locator)?;
            let removed = self.backend()?.delete_if(locator, &[], expected);
            self.nudge_migration();
            removed
        }

        fn put_if(
            &self,
            provider: &str,
            locator: Locator,
            label: String,
            value: SlotValue,
            provenance: Provenance,
            expected: &Expected,
        ) -> Result<Option<SlotMeta>, StoreError> {
            check_account_locator(&locator)?;
            let source = account_source(provider, &locator.owner);
            let write = account_write(locator, label, value, provenance);
            register_fields(&|_| source.clone(), &write);
            self.backend()?.put_if(write, &[], expected)
        }
    }

    #[cfg(test)]
    mod tests {
        use std::time::Duration;

        use cairn_common::identity::PrincipalRef;
        use cairn_secret_store::custody::MemoryCustody;
        use cairn_secret_store::{Dek, Family, Scope, SealedFileStore, Via};
        use zeroize::Zeroizing;

        use super::*;
        use crate::security::registry;

        fn is_registered(id: &str) -> bool {
            registry()
                .metadata()
                .iter()
                .any(|entry| entry.id.as_str() == id)
        }

        fn source(account: &str) -> CredentialSource {
            CredentialSource::ModelBackend {
                provider: "anthropic".into(),
                account_id: account.into(),
            }
        }

        fn write(account: &str, value: &str, kind: SlotKind) -> SlotWrite {
            let machine = PrincipalRef::Machine {
                device_id: "dev_test".into(),
            };
            SlotWrite {
                locator: Locator::new(Family::Provider, Scope::Workspace, account, "apiKey")
                    .unwrap(),
                kind,
                label: "API key".into(),
                provenance: Provenance {
                    requester: None,
                    supplier: Some(machine.clone()),
                    supplier_appearance: None,
                    writer: machine,
                    supplied_at: 0,
                    via: Via::Settings,
                },
                audience: None,
                value: SlotValue::single("apiKey", Zeroizing::new(value.to_string())),
            }
        }

        #[test]
        fn export_visits_a_secret_in_every_family() {
            let home = tempfile::tempdir().unwrap();
            let store = SealedFileStore::open(
                home.path(),
                Arc::new(MemoryCustody::new()),
                Duration::from_secs(10),
            );
            let mut expected = std::collections::BTreeSet::new();
            for &family in Family::ALL {
                let value = format!("fixture-value-in-{family:?}");
                let mut slot = write("export-family-fixture", &value, SlotKind::Secret);
                slot.locator =
                    Locator::new(family, Scope::Workspace, "export-family-fixture", "apiKey")
                        .unwrap();
                store.put(slot, &[]).unwrap();
                expected.insert(value.into_bytes());
            }
            let mut visited = Vec::new();
            visit_export_secrets(&store, |_, value| {
                visited.push(value.to_vec());
                Ok(())
            })
            .unwrap();
            assert_eq!(visited.len(), Family::ALL.len());
            assert!(
                visited
                    .into_iter()
                    .collect::<std::collections::BTreeSet<_>>()
                    == expected
            );
        }

        #[test]
        fn a_stored_secret_is_registered_on_write_and_on_resolve() {
            let home = tempfile::tempdir().unwrap();
            let store = SealedFileStore::open(
                home.path(),
                Arc::new(MemoryCustody::new()),
                Duration::from_secs(10),
            );
            let account = "acct-broker-store-write";
            let meta = put_with(
                &store,
                &|_| source(account),
                write(account, "sk-ant-broker-store-9Qw2Er7Ty4", SlotKind::Secret),
                &[],
            )
            .unwrap();
            let id = format!("model-backend:anthropic:{account}");
            assert!(is_registered(&id), "registered before it was sealed");

            let resolved = resolve_one(&store, &source(account), &meta.slot_ref, "apiKey", "test")
                .unwrap()
                .unwrap();
            assert_eq!(resolved.expose(), "sk-ant-broker-store-9Qw2Er7Ty4");
            assert_eq!(resolved.id().as_str(), id);
            assert!(
                resolve_one(&store, &source(account), &meta.slot_ref, "other", "test")
                    .unwrap()
                    .is_none()
            );
        }

        fn isolated() -> (
            tempfile::TempDir,
            Arc<SealedFileStore>,
            BrokerAccountSecrets,
        ) {
            let home = tempfile::tempdir().unwrap();
            let store = Arc::new(SealedFileStore::open(
                home.path(),
                Arc::new(MemoryCustody::new()),
                Duration::from_secs(10),
            ));
            let secrets = BrokerAccountSecrets::over(store.clone());
            (home, store, secrets)
        }

        #[test]
        fn injected_account_secrets_share_nothing_with_another_home() {
            use cairn_models::accounts::{provider_locator, AccountSecrets};

            let (_first_home, _, first) = isolated();
            let (_second_home, _, second) = isolated();
            let account = "acct-broker-same-id";
            let at = provider_locator(account).unwrap();
            let template = write(account, "fixture-injected-key-4Rk7", SlotKind::Secret);
            let held = first
                .put(
                    "anthropic",
                    at.clone(),
                    template.label,
                    template.value,
                    template.provenance,
                )
                .unwrap();
            assert_eq!(first.lookup(&at).unwrap(), Some(held.clone()));
            assert_eq!(second.lookup(&at).unwrap(), None);
            assert!(second
                .resolve(&held.slot_ref, "apiKey", "anthropic", account, "test")
                .unwrap()
                .is_none());
            assert!(is_registered(&format!("model-backend:anthropic:{account}")));
        }

        fn login(access: &str, refresh: &str) -> SlotValue {
            SlotValue::single("access", Zeroizing::new(access.to_string()))
                .with("renewal", Zeroizing::new(refresh.to_string()))
        }

        #[test]
        fn a_rotation_replaces_only_the_exact_login_it_read() {
            use cairn_models::accounts::AccountSecrets;

            let (_home, _, secrets) = isolated();
            let account = "acct-broker-rotation";
            let at = cairn_models::accounts::provider_locator(account).unwrap();
            let from = write(account, "unused", SlotKind::Secret).provenance;
            let read = |slot: &SecretRef| {
                secrets
                    .read_slot(
                        slot,
                        &["access", "renewal", "missing"],
                        "anthropic",
                        account,
                        "test",
                    )
                    .unwrap()
                    .map(|(version, values)| {
                        let values: Vec<_> = values
                            .iter()
                            .map(|(name, secret)| (name.clone(), secret.expose().to_string()))
                            .collect();
                        (version, values)
                    })
            };
            let publish = |access: &str, refresh: &str, expected: &Expected| {
                secrets
                    .put_if(
                        "anthropic",
                        at.clone(),
                        "Login".into(),
                        login(access, refresh),
                        from.clone(),
                        expected,
                    )
                    .unwrap()
            };
            let sign_in = |access: &str, refresh: &str| {
                secrets
                    .put(
                        "anthropic",
                        at.clone(),
                        "Login".into(),
                        login(access, refresh),
                        from.clone(),
                    )
                    .unwrap()
            };
            let pair = |access: &str, refresh: &str| {
                vec![
                    ("access".to_string(), access.to_string()),
                    ("renewal".to_string(), refresh.to_string()),
                ]
            };

            let first = sign_in("fixture-access-one-7Hq2", "fixture-refresh-one-7Hq2");
            let (started, values) = read(&first.slot_ref).unwrap();
            assert_eq!(started, Expected::from(&first));
            assert_eq!(
                values,
                pair("fixture-access-one-7Hq2", "fixture-refresh-one-7Hq2")
            );
            assert!(secrets.ready_to_replace(&at, &started).unwrap());
            assert_eq!(
                read(&first.slot_ref).unwrap().0,
                started,
                "the preflight rotates nothing"
            );

            let second = publish(
                "fixture-access-two-8Jw3",
                "fixture-refresh-two-8Jw3",
                &started,
            )
            .expect("the login it read is still current");
            assert_eq!(second.slot_ref, first.slot_ref);
            assert_eq!(second.generation, first.generation + 1);

            assert!(!secrets.ready_to_replace(&at, &started).unwrap());
            assert!(publish(
                "fixture-access-late-9Kx4",
                "fixture-refresh-late-9Kx4",
                &started
            )
            .is_none());
            assert_eq!(
                read(&second.slot_ref).unwrap(),
                (
                    Expected::from(&second),
                    pair("fixture-access-two-8Jw3", "fixture-refresh-two-8Jw3")
                )
            );
            let registered = registry()
                .metadata()
                .into_iter()
                .find(|entry| entry.id.as_str() == format!("model-backend:anthropic:{account}"))
                .unwrap();
            assert_eq!(
                registered.values, 6,
                "every token is scrubbed, even a superseded one"
            );

            assert!(!secrets.remove_if(&at, &started).unwrap());
            assert!(secrets.remove_if(&at, &Expected::from(&second)).unwrap());
            assert!(read(&second.slot_ref).is_none());
            let recreated = sign_in("fixture-access-new-1Lz5", "fixture-refresh-new-1Lz5");
            assert_eq!(recreated.generation, started.generation);
            assert!(!secrets.ready_to_replace(&at, &started).unwrap());
            assert!(
                publish(
                    "fixture-access-late-9Kx4",
                    "fixture-refresh-late-9Kx4",
                    &started
                )
                .is_none(),
                "a new sign-in restarts at the same generation under another ref"
            );
        }

        #[test]
        fn a_no_prompt_read_of_a_closed_store_asks_no_holder_and_returns_no_value() {
            use cairn_models::accounts::{provider_locator, AccountSecrets};

            const KEY: &str = "fixture-no-prompt-key-8Vd3";
            let home = tempfile::tempdir().unwrap();
            let custody = Arc::new(MemoryCustody::new());
            let open =
                || SealedFileStore::open(home.path(), custody.clone(), Duration::from_secs(10));
            let account = "acct-broker-no-prompt";
            let mut slot = write(account, KEY, SlotKind::Secret);
            slot.locator = provider_locator(account).unwrap();
            let held = open().put(slot, &[]).unwrap();

            custody.set_unavailable(Some("the keychain is locked"));
            let store = Arc::new(open());
            assert_ne!(store.state(), cairn_secret_store::StoreState::Ready);
            custody.set_unavailable(None);
            let secrets = BrokerAccountSecrets::over(store);
            let id = format!("model-backend:anthropic:{account}");
            let resolve = |access| {
                secrets.resolve_with_access(
                    &held.slot_ref,
                    "apiKey",
                    "anthropic",
                    account,
                    "test",
                    access,
                )
            };
            let read = |access| {
                secrets.read_slot_with_access(
                    &held.slot_ref,
                    &["apiKey"],
                    "anthropic",
                    account,
                    "test",
                    access,
                )
            };

            let asked = custody.loads();
            let refused = [
                resolve(CredentialAccess::NoPrompt).map(|_| ()).unwrap_err(),
                read(CredentialAccess::NoPrompt).map(|_| ()).unwrap_err(),
            ];
            assert_eq!(custody.loads(), asked, "nobody was asked for the key");
            assert!(!format!("{refused:?}").contains(KEY));
            assert!(!is_registered(&id));

            let allowed = resolve(CredentialAccess::PromptAllowed).unwrap().unwrap();
            assert_eq!(allowed.expose(), KEY);
            assert_eq!(custody.loads(), asked + 1, "an explicit read may ask");

            let (version, values) = read(CredentialAccess::NoPrompt).unwrap().unwrap();
            assert_eq!(custody.loads(), asked + 1);
            assert_eq!(version, Expected::from(&held));
            assert_eq!(values["apiKey"].expose(), KEY);
            assert_eq!(values["apiKey"].id().as_str(), id);
            assert!(is_registered(&id));
        }

        #[test]
        fn a_named_read_tells_a_closed_store_from_a_value_that_needs_re_entry() {
            const PASSWORD: &str = "fixture-named-password-6Hc2";
            let home = tempfile::tempdir().unwrap();
            let custody = Arc::new(MemoryCustody::new());
            let open =
                || SealedFileStore::open(home.path(), custody.clone(), Duration::from_secs(10));
            let at = |name: &str| {
                Locator::new(Family::Account, Scope::Workspace, name, "apiKey").unwrap()
            };
            let [held, lost, missing] = ["named-held", "named-lost", "named-missing"].map(at);
            let mut slot = write("named-held", PASSWORD, SlotKind::Secret);
            slot.locator = held.clone();
            let from = slot.provenance.clone();
            let first = open();
            first.put(slot, &[]).unwrap();
            first
                .write(|tx| {
                    tx.put_unrecoverable(&lost, SlotKind::Secret, "lost".into(), from);
                    Ok(())
                })
                .unwrap();

            custody.set_unavailable(Some("the keychain is locked"));
            let store = open();
            assert_ne!(store.state(), cairn_secret_store::StoreState::Ready);
            custody.set_unavailable(None);
            let read = |locator: &Locator, access| {
                read_named_from(
                    &store,
                    locator,
                    &["apiKey"],
                    &|_| source("named-read"),
                    "test",
                    access,
                )
                .map(|values| values.map(|values| values["apiKey"].expose().to_string()))
            };

            let asked = custody.loads();
            for locator in [&held, &lost, &missing] {
                assert!(read(locator, CredentialAccess::NoPrompt).is_err());
            }
            assert_eq!(custody.loads(), asked, "nobody was asked for the key");

            let allowed = read(&held, CredentialAccess::PromptAllowed).unwrap();
            assert_eq!(allowed.as_deref(), Some(PASSWORD));
            assert_eq!(custody.loads(), asked + 1);

            let again = read(&held, CredentialAccess::NoPrompt).unwrap();
            assert_eq!(again.as_deref(), Some(PASSWORD));
            for locator in [&lost, &missing] {
                assert_eq!(read(locator, CredentialAccess::NoPrompt).unwrap(), None);
            }
            assert_eq!(custody.loads(), asked + 1);
        }

        #[test]
        fn a_slot_that_is_not_the_accounts_own_is_refused_before_it_is_registered() {
            use cairn_models::accounts::{provider_locator, AccountSecrets};

            let (_home, store, secrets) = isolated();
            let account = "acct-broker-own-slot";
            let own = provider_locator(account).unwrap();
            let elsewhere =
                |family, scope, field: &str| Locator::new(family, scope, account, field).unwrap();
            let foreign = [
                (provider_locator("acct-broker-other-slot").unwrap(), true),
                (
                    elsewhere(Family::Account, Scope::Workspace, &own.field),
                    false,
                ),
                (
                    elsewhere(Family::Provider, Scope::Workspace, "another-field"),
                    false,
                ),
                (
                    elsewhere(
                        Family::Provider,
                        Scope::project("project-fixture").unwrap(),
                        &own.field,
                    ),
                    false,
                ),
            ];
            for (at, is_an_account) in foreign {
                let mut slot = write(account, "fixture-foreign-key-5Tn8", SlotKind::Secret);
                slot.locator = at.clone();
                let from = slot.provenance.clone();
                let held = store.put(slot, &[]).unwrap();
                let version = Expected::from(&held);

                assert!(secrets
                    .resolve(&held.slot_ref, "apiKey", "anthropic", account, "test")
                    .is_err());
                assert!(secrets
                    .read_slot(&held.slot_ref, &["apiKey"], "anthropic", account, "test")
                    .is_err());
                assert!(secrets
                    .read_slot_with_access(
                        &held.slot_ref,
                        &["apiKey"],
                        "anthropic",
                        account,
                        "test",
                        CredentialAccess::NoPrompt,
                    )
                    .is_err());
                assert!(!is_registered(&format!(
                    "model-backend:anthropic:{account}"
                )));

                if is_an_account {
                    assert_eq!(secrets.lookup(&at).unwrap(), Some(held));
                    continue;
                }
                assert!(secrets.lookup(&at).is_err());
                let value =
                    || SlotValue::single("apiKey", Zeroizing::new("fixture-new-key-6Wp9".into()));
                let label = || "API key".to_string();
                let refused = [
                    secrets
                        .put("anthropic", at.clone(), label(), value(), from.clone())
                        .map(|_| ()),
                    secrets
                        .put_if("anthropic", at.clone(), label(), value(), from, &version)
                        .map(|_| ()),
                    secrets.ready_to_replace(&at, &version).map(|_| ()),
                    secrets.remove_if(&at, &version).map(|_| ()),
                ];
                for outcome in refused {
                    assert!(
                        matches!(outcome, Err(StoreError::Invalid(_))),
                        "{outcome:?}"
                    );
                }
                assert_eq!(store.lookup(&at).unwrap(), Some(held));
                assert!(!is_registered(&format!(
                    "model-backend:anthropic:{account}"
                )));
            }
        }

        #[test]
        fn configuration_slots_resolve_without_registering() {
            let home = tempfile::tempdir().unwrap();
            let store = SealedFileStore::open(
                home.path(),
                Arc::new(MemoryCustody::new()),
                Duration::from_secs(10),
            );
            let account = "acct-broker-store-config";
            let meta = put_with(
                &store,
                &|_| source(account),
                write(
                    account,
                    "/Users/someone/Applications/tool",
                    SlotKind::Configuration,
                ),
                &[],
            )
            .unwrap();
            let resolved = resolve_one(&store, &source(account), &meta.slot_ref, "apiKey", "test")
                .unwrap()
                .unwrap();
            assert_eq!(resolved.expose(), "/Users/someone/Applications/tool");
            assert!(!is_registered(&format!(
                "model-backend:anthropic:{account}"
            )));
        }

        #[test]
        fn a_locked_store_refuses_and_registers_nothing() {
            let home = tempfile::tempdir().unwrap();
            let custody = Arc::new(MemoryCustody::holding(Dek::generate()));
            custody.stall();
            let store =
                SealedFileStore::open(home.path(), custody.clone(), Duration::from_millis(50));
            let account = "acct-broker-store-locked";
            let slot =
                SecretRef::parse("secret-store/sl_0123456789abcdef0123456789abcdef").unwrap();
            assert!(resolve_one(&store, &source(account), &slot, "apiKey", "test").is_err());
            assert!(matches!(
                put_with(
                    &store,
                    &|_| source(account),
                    write(account, "sk-ant-never-stored-3Fg6Hj8Kl1", SlotKind::Secret),
                    &[]
                ),
                Err(StoreError::Unavailable(_))
            ));
            custody.release();
        }
    }
}

#[cfg(test)]
mod tests;
