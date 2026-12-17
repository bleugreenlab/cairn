//! The credential broker: the one place a stored credential becomes plaintext.
//!
//! # Why a broker rather than an accessor
//!
//! Before this module, any code that wanted a configured MCP token called the
//! keychain accessor directly and got a `String`. A `String` is `Debug`, it is
//! `Serialize`, it is `Clone`, and nothing about it says "this is a credential".
//! That is how resolved credentials ended up expanded into a config struct that
//! was then serialized into a durable database row, and how an environment-
//! resolved token reached an external server without ever being registered for
//! scrubbing.
//!
//! Everything credential-shaped now goes through here, and the broker does three
//! things no accessor can:
//!
//! 1. **It registers before it returns.** A value is a scrub target from the
//!    instant it exists, so there is no window in which plaintext is live and
//!    unprotected.
//! 2. **It hands back a carrier, not a `String`.** [`BrokeredSecret`] and
//!    [`BrokeredMcpConfig`] have no `Debug`, no `Display`, no `serde`, and no
//!    `Clone`. A resolved credential cannot be logged or persisted by accident;
//!    reaching the plaintext takes a named call at the injection point.
//! 3. **It names the authority being exercised.** Every resolution mints a
//!    CAIRN-3803 [`AuthorityScope`] from the *resolved target*, never from
//!    caller-supplied text, and always at [`AuthorityAction::Run`].
//!
//! # Use is not reveal
//!
//! Credential use and credential reveal are distinct authorities, and here that
//! distinction is structural rather than documentary: every scope this module
//! mints carries [`AuthorityAction::Run`], and there is no entry point that
//! mints [`AuthorityAction::Read`]. "Read the value" is not a request the broker
//! knows how to answer, so no policy change or grant can turn one into a reveal.
//!
//! `purpose` is audit metadata. It is recorded with the resolution and is never
//! consulted to decide anything.
//!
//! # The declared-secret signal
//!
//! `${VAR}` interpolation in an MCP server config reaches `command`, `args`,
//! `url`, and `headers` as well as `env`, so the process-environment fallback
//! routinely resolves ordinary configuration — `args: ["${HOME}/Documents"]`
//! resolves a home directory, which clears the registry's length and variety
//! thresholds comfortably.
//!
//! Registering that would be worse than leaving it unscrubbed. A registered
//! value makes every model-authored write mentioning it *refused* at the
//! inbound crossing, behind a deliberately generic refusal the agent cannot
//! diagnose and will retry into. Over-redaction costs a mangled string;
//! over-registration costs the agent's ability to write.
//!
//! So the broker does not guess from the bytes. It asks whether the value was
//! *declared* to be a credential, and there are exactly two ways to declare one:
//!
//! - **By storage.** A value in the OS keychain's secret namespace is there
//!   because a human typed it into a secret field. Choosing that store is the
//!   declaration, and it is never second-guessed: a stored secret is protected
//!   whatever its bytes happen to look like.
//!
//!   The keychain has a second, explicitly non-credential namespace, written
//!   only by the pack setup affordance for a variable its pack declared
//!   `kind: path` (see [`crate::config::secrets::set_config_value`]). A
//!   Dock-launched app can read no other store, so a pack server's executable
//!   path has to live in the keychain too — but registering the user's own
//!   install directory would refuse every model-authored write that mentions
//!   it. The namespace carries that distinction durably, so it means the same
//!   thing on every read rather than depending on what the filesystem says at
//!   the moment of the read.
//! - **By configuration.** A server's `secrets:` list names the `${VAR}`s that
//!   carry credentials. This is what brings an environment-resolved token —
//!   a developer's exported `LINEAR_API_KEY` — back under the registry, which a
//!   better length heuristic could never do.
//!
//! An undeclared environment value resolves and expands exactly as before, and
//! is not registered.

use std::collections::HashMap;

use cairn_common::authorization::{AuthorityAction, AuthorityPlace, AuthorityScope, ToolKind};
use zeroize::Zeroizing;

use crate::config::mcp_servers::McpServerConfig;

use super::registry::registry;
use super::secret::{BrokeredSecret, SecretCategory, SecretId, SecretMaterial};

/// The workspace every brokered credential is scoped to.
///
/// Cairn is single-workspace today; the constant is the same one the
/// authorization normalizers use, so a brokered scope and an approved grant
/// speak about the same place.
fn workspace_id() -> String {
    crate::authorization::WORKSPACE_ID.to_string()
}

/// Whether a reference names a credential, and therefore whether the resolved
/// value becomes a scrub target. See the module docs on the declared-secret
/// signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Declared {
    /// A credential. Registered for scrubbing before it is returned.
    Secret,
    /// Ordinary configuration that happens to be interpolated — a path, a host,
    /// a flag. Resolved and expanded, never registered.
    Configuration,
}

/// Which store holds a credential, and under what key.
///
/// Non-secret by construction: every field names a location, never a value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CredentialSource {
    /// A `${VAR}` referenced by a configured MCP server, resolved from the
    /// keychain and then the process environment.
    McpVar {
        /// The scoped credential key (`linear`, `project/{path}/linear`).
        credential_key: String,
        var: String,
    },
    /// The OAuth access token for a configured MCP server.
    McpOAuth { credential_key: String },
    /// A channel token (Discord, Telegram), stored at `{provider}/{var}`.
    WebProvider { provider: String, var: String },
    /// A credential a pack declares for its own providers, stored under
    /// [`crate::config::secrets::pack_credential_key`].
    PackCredential {
        pack: String,
        credential: String,
        var: String,
    },
    /// The access token of a pack's `oauth` credential, held in the OAuth
    /// store at [`crate::web_providers::oauth::account`].
    PackOAuth { pack: String, credential: String },
    /// The GitHub App's RSA private key. Cairn signs with it and never sends
    /// it: see [`github`].
    GitHubApp { app_id: i64 },
    /// A GitHub App installation access token — what the signature buys, and
    /// what actually travels to GitHub.
    GitHubInstallation { installation_id: i64 },
    /// A model backend's API key or OAuth token, by provider and account.
    ModelBackend {
        provider: String,
        account_id: String,
    },
    /// This desktop's own account credential for the Cairn API.
    AccountDevice,
    /// A bearer the orchestrator minted for one run's agent to present to its
    /// streamable-HTTP MCP endpoint (`callback::run_bearer`). `serial` distinguishes
    /// the bearers of one run, so each registers its own scrubbing identity.
    RunMcpBearer {
        run_id: String,
        node_uri: String,
        serial: u64,
    },
    /// The bearer a pooled Codex app-server's `cairn-cmd` presents: scoped to
    /// that one server's calls, each attributed to its own run by the MCP
    /// endpoint (`callback::run_bearer::bind_request_to_pool_thread`).
    CodexPoolMcpBearer { server_id: String, serial: u64 },
    /// One field of a secret slot the operator supplied on a `secret_slot`
    /// card, resolved by [`slot`] for the consumer its grant binds. Named by
    /// the slot's scope and name rather than its store reference: a first
    /// supply registers its values before the store has minted one.
    SecretSlot {
        /// The scope's key: `ws` or `project:<id>`.
        scope: String,
        name: String,
        field: String,
    },
}

/// The provider name every GitHub credential is scoped under.
const GITHUB_PROVIDER: &str = "github";

/// The provider name Cairn's own cloud credentials are scoped under.
const CAIRN_CLOUD_PROVIDER: &str = "cairn-cloud";

impl CredentialSource {
    /// The place and action this resolution exercises.
    ///
    /// Derived from the resolved target rather than supplied by the caller: a
    /// scope a caller can name is a scope a caller can widen. The action is
    /// always [`AuthorityAction::Run`] — see the module docs on use versus
    /// reveal.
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
            // A run bearer acts as its run's node and nothing wider.
            Self::RunMcpBearer { node_uri, .. } => AuthorityPlace::Resource {
                canonical_uri: node_uri.clone(),
            },
            // A pool bearer may act as any run with a call on its server, so
            // the place it names is the bound on that: the workspace. The
            // endpoint narrows each request to one call's run.
            Self::CodexPoolMcpBearer { .. } => AuthorityPlace::Workspace {
                workspace_id: workspace_id(),
            },
            // A slot's authority is the grant at its own `SecretSlot` place,
            // which `slot` adjudicates on every use. Here the scope is only
            // registration provenance, and nothing leases a slot.
            Self::SecretSlot { .. } => AuthorityPlace::Workspace {
                workspace_id: workspace_id(),
            },
        };
        AuthorityScope::new(place, AuthorityAction::Run)
    }

    /// Stable non-secret identity for the registry and detection reports. Names
    /// the producer, never the value.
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
        })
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
        }
    }
}

/// An MCP server configuration with every `${VAR}` resolved.
///
/// The reason this is a distinct type rather than an `McpServerConfig` is that
/// `McpServerConfig` is `Debug`, `Serialize`, and `Clone` — it is the *authored*
/// configuration type, and it has to be all three to live in `settings.yaml`.
/// An expanded config carries resolved credentials in `env`, `headers`, `url`,
/// and `args`, so wearing those impls is what let one get serialized into a
/// durable continuation row.
///
/// This carrier has none of them. It cannot be persisted, cloned into a
/// long-lived struct, or formatted; it can only be handed to a transport.
pub struct BrokeredMcpConfig {
    resolved: McpServerConfig,
}

impl BrokeredMcpConfig {
    /// The resolved configuration, for handing to an MCP transport.
    ///
    /// The deliberate exposure, and the one place an expanded config regains
    /// `Debug`/`Serialize`. The borrow is for connecting; storing it, logging
    /// it, or serializing it puts resolved credentials somewhere durable.
    pub fn resolved_for_connect(&self) -> &McpServerConfig {
        &self.resolved
    }

    /// The transport name (`stdio`, `http`, `sse`).
    ///
    /// Narrowly exposed because it is structurally an enum, not a value a
    /// credential can hide in, and rendering "which transport is this server"
    /// should not require handing out the whole resolved config.
    pub fn transport(&self) -> &str {
        &self.resolved.transport
    }
}

/// Where a resolved MCP variable came from. Decides the declared-secret signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Origin {
    /// A value the operator typed into the settings UI's secret field on the way
    /// to storing it. Declared by the act of typing it there.
    Override,
    /// The OS keychain's secret namespace. Declared by the choice of store.
    Keychain,
    /// The OS keychain's declared-configuration namespace, written only by the
    /// pack setup affordance for a variable its pack declared `kind: path`.
    /// Not a credential, by the same choice of store.
    KeychainConfig,
    /// The process environment. Declared only if the server config says so.
    Environment,
}

/// Register a resolved credential and record the authority it was resolved
/// under. Returns the non-secret identity the value is registered under.
///
/// The single registration path. Every store-backed resolver in this module
/// funnels through it, and so does [`super::lease`] when it issues a lease, so
/// "was this registered before it was returned?" has one answer instead of one
/// per call site.
///
/// A refusal is returned rather than swallowed, so each caller decides what an
/// unprotected credential means for it: most still use it and log the refusal
/// ([`Unregistered::logged`]); a secret slot's supply refuses to store it.
pub(super) fn register(
    source: &CredentialSource,
    declared: Declared,
    purpose: &str,
    value: String,
) -> Result<SecretId, Unregistered> {
    let secret_id = source.secret_id();
    if declared == Declared::Configuration {
        return Ok(secret_id);
    }
    let scope = source.scope();
    debug_assert_eq!(
        scope.action,
        AuthorityAction::Run,
        "the broker resolves credentials for use; reveal is not an authority it can mint"
    );
    // Provenance is the audit record: the CAIRN-3803 scope shorthand plus the
    // caller's stated purpose. Both are non-secret, and the purpose is carried
    // for an operator reading the inventory, never consulted to decide
    // anything.
    let provenance = format!("{} ({purpose})", scope.shorthand());
    match registry().register(
        secret_id.clone(),
        source.category(),
        provenance,
        SecretMaterial::from_string(value),
    ) {
        Ok(guard) => {
            // Held for the life of the process. A credential can appear in
            // observed output at any later moment — an MCP server may echo it
            // in a result long after the call that resolved it — so releasing
            // on scope exit would unregister while output carrying the value is
            // still in flight.
            guard.retain_for_process();
            Ok(secret_id)
        }
        Err(error) => Err(Unregistered {
            id: secret_id,
            error: error.to_string(),
        }),
    }
}

/// A registration the registry refused (a value too short or too repetitive to
/// scrub for safely): observed output is not protected against it.
pub(super) struct Unregistered {
    pub id: SecretId,
    pub error: String,
}

impl Unregistered {
    /// Log the refusal and carry on with the id, for a caller that uses the
    /// credential whether or not it could be registered. Loud and non-secret,
    /// because an operator needs to know observed output is not covered.
    pub(super) fn logged(self) -> SecretId {
        log::warn!(
            "credential {} not registered for scrubbing: {}",
            self.id,
            self.error
        );
        self.id
    }
}

/// Read one MCP `${VAR}` from the OS keychain.
///
/// The only caller of the keychain accessor in the codebase; a source-structure
/// test keeps it that way, because a second caller is a second place a
/// credential becomes an unregistered `String`.
fn keychain(credential_key: &str, var: &str) -> Result<Option<String>, String> {
    crate::config::secrets::get_secret(credential_key, var)
}

/// Read one MCP `${VAR}` from the keychain's declared-configuration namespace.
///
/// Separate from [`keychain`] because the namespace a value was written to IS
/// its declaration — see [`crate::config::secrets::set_config_value`] for why
/// that has to be durable rather than sniffed from the value.
fn keychain_config(credential_key: &str, var: &str) -> Result<Option<String>, String> {
    crate::config::secrets::get_config_value(credential_key, var)
}

const MCP_VALUE_TTL: std::time::Duration = std::time::Duration::from_secs(15);

type McpValue = Option<(String, Origin)>;

struct CachedMcpValue {
    value: Option<(Zeroizing<String>, Origin)>,
    expires: std::time::Instant,
}

#[derive(Default)]
struct McpValueCache {
    values: HashMap<(String, String), CachedMcpValue>,
    epochs: HashMap<String, u64>,
}

fn mcp_values() -> &'static std::sync::Mutex<McpValueCache> {
    static CACHE: std::sync::OnceLock<std::sync::Mutex<McpValueCache>> = std::sync::OnceLock::new();
    CACHE.get_or_init(Default::default)
}

/// Invalidates before and after a mutation, including one that fails part way.
/// The odd epoch also prevents a racing reader from caching an intermediate value.
pub(crate) struct McpValueMutation<'a>(&'a str);

fn advance_mcp_epoch(server: &str) {
    let mut cache = mcp_values().lock().unwrap_or_else(|e| e.into_inner());
    *cache.epochs.entry(server.to_string()).or_default() += 1;
    cache.values.retain(|(key, _), _| key != server);
}

pub(crate) fn invalidate_mcp_values(server: &str) -> McpValueMutation<'_> {
    advance_mcp_epoch(server);
    McpValueMutation(server)
}

impl Drop for McpValueMutation<'_> {
    fn drop(&mut self) {
        advance_mcp_epoch(self.0);
    }
}

fn cached_mcp_value(server: &str, var: &str) -> Result<McpValue, String> {
    let key = (server.to_string(), var.to_string());
    let epoch = {
        let mut cache = mcp_values().lock().unwrap_or_else(|e| e.into_inner());
        cache
            .values
            .retain(|_, entry| entry.expires > std::time::Instant::now());
        if let Some(entry) = cache.values.get(&key) {
            return Ok(entry
                .value
                .as_ref()
                .map(|(value, origin)| (value.to_string(), *origin)));
        }
        *cache.epochs.get(server).unwrap_or(&0)
    };
    // Only absence permits the next store. Errors are never cached here.
    let value = match keychain(server, var)? {
        Some(value) => Some((value, Origin::Keychain)),
        None => match keychain_config(server, var)? {
            Some(value) => Some((value, Origin::KeychainConfig)),
            None => std::env::var(var)
                .ok()
                .map(|value| (value, Origin::Environment)),
        },
    };
    let mut cache = mcp_values().lock().unwrap_or_else(|e| e.into_inner());
    if epoch % 2 == 0 && *cache.epochs.get(server).unwrap_or(&0) == epoch {
        cache.values.insert(
            key,
            CachedMcpValue {
                value: value
                    .as_ref()
                    .map(|(value, origin)| (Zeroizing::new(value.clone()), *origin)),
                expires: std::time::Instant::now() + MCP_VALUE_TTL,
            },
        );
    }
    Ok(value)
}

/// Resolve one `${VAR}` for a configured MCP server: settings-UI override, then
/// the OS keychain, then the process environment.
///
/// This is the single resolution chain. Connect-time expansion, the readiness
/// probe, and the settings-save connection test all reach a `${VAR}` through
/// here, so there is one definition of what a reference resolves to and one
/// place that decides whether the result is registered.
fn resolve_mcp_var(
    credential_key: &str,
    authored: &McpServerConfig,
    overrides: &HashMap<String, String>,
    var: &str,
    purpose: &str,
) -> Result<Option<String>, String> {
    // A slot reference resolves only through `slot`, under its grant; it never
    // reaches an override, the keychain's MCP namespace or the environment.
    if slot::parse_reference(var).is_some() {
        return Err(format!(
            "`${{{var}}}` is a secret slot and resolves only under its grant"
        ));
    }
    let resolved = match overrides.get(var).filter(|value| !value.is_empty()) {
        Some(value) => Some((value.clone(), Origin::Override)),
        None => cached_mcp_value(credential_key, var)
            .map_err(|cause| format!("Cannot resolve MCP variable `{var}`: {cause}"))?,
    };
    let Some((value, origin)) = resolved else {
        return Ok(None);
    };
    let declared = match origin {
        Origin::Override | Origin::Keychain => Declared::Secret,
        Origin::KeychainConfig => Declared::Configuration,
        Origin::Environment if authored.declares_secret(var) => Declared::Secret,
        Origin::Environment => Declared::Configuration,
    };
    let source = CredentialSource::McpVar {
        credential_key: credential_key.to_string(),
        var: var.to_string(),
    };
    register(&source, declared, purpose, value.clone()).unwrap_or_else(Unregistered::logged);
    Ok(Some(value))
}

/// Expand a configured MCP server's `${VAR}` references for connecting.
///
/// `overrides` carries values the operator typed in the settings UI but has not
/// stored yet, so a connection test exercises what is about to be saved. Pass an
/// empty map everywhere else.
///
/// `purpose` is audit metadata: it is recorded with the registration and is
/// never security input.
///
/// A `${slot:<name>/<field>}` reference resolves through [`slot`] under the
/// grant its supply minted, before anything else is read; a refused slot
/// refuses the whole server and never falls back to the environment.
pub async fn mcp_server(
    credential_key: &str,
    authored: &McpServerConfig,
    overrides: &HashMap<String, String>,
    purpose: &str,
) -> Result<BrokeredMcpConfig, String> {
    // A declaration that names nothing protects nothing, and the operator has no
    // way to tell: the whole value of the field is their belief that the
    // credential is scrubbed. A typo in `secrets:` would otherwise parse, save,
    // fingerprint, and silently do nothing.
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
    for var in &referenced {
        if let Some(value) = slots.get(var) {
            values.insert(var.clone(), value.to_string());
            continue;
        }
        let value = resolve_mcp_var(credential_key, authored, overrides, var, purpose)
            .map_err(|cause| format!("Refusing MCP server `{credential_key}`: {cause}"))?;
        values.insert(var.clone(), value.unwrap_or_default());
    }
    let resolved = authored.expand_vars(&|var| values.get(var).cloned().unwrap_or_default());
    Ok(BrokeredMcpConfig { resolved })
}

/// Whether the secret namespace contains this key, without config/env fallback.
/// A status probe still registers material it reads, and retains unavailability.
pub fn mcp_secret_is_set(credential_key: &str, var: &str) -> Result<bool, String> {
    let Some(value) = keychain(credential_key, var)? else {
        return Ok(false);
    };
    let source = CredentialSource::McpVar {
        credential_key: credential_key.to_string(),
        var: var.to_string(),
    };
    register(&source, Declared::Secret, "mcp secret status", value)
        .unwrap_or_else(Unregistered::logged);
    Ok(true)
}

/// Whether `var` resolves to a non-empty value for this server.
///
/// The readiness probe. It resolves through the same chain as connecting, so a
/// server reported ready is a server whose credentials actually resolve — and a
/// value materialized here is registered on the same terms as one materialized
/// at connect. A `${slot:...}` reference is not a variable: its readiness is
/// [`slot::mcp_readiness`].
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

/// A currently-valid OAuth access token for a configured MCP server, refreshing
/// it when the stored one has expired.
///
/// The token is registered before it is returned, which matters more here than
/// for a static `${VAR}`: an OAuth bearer is attached to every request to a
/// server Cairn does not control, and a server that echoes its own
/// `Authorization` header back in an error body would otherwise put a live token
/// straight into a tool result.
///
/// `presented_to` is the server URL the token will be sent to; a stored token
/// whose resource does not cover it is refused rather than returned (see
/// [`crate::security::mcp_oauth::store::get_valid_access_token`]).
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

/// A credential a pack declares, for that pack's provider to send.
///
/// Registered before it is returned, so the value is a scrub target before it
/// is put in a header: a provider that quotes a rejected key in its error body
/// would otherwise hand it straight to the agent reading the result. Returns
/// `None` when nothing is stored or the stored value is blank.
pub fn pack_credential(
    pack: &str,
    credential: &str,
    var: &str,
    purpose: &str,
) -> Result<Option<BrokeredSecret>, String> {
    let credential_key = crate::config::secrets::pack_credential_key(pack, credential);
    let Some(value) = keychain(&credential_key, var)?.filter(|key| !key.trim().is_empty()) else {
        return Ok(None);
    };
    let source = CredentialSource::PackCredential {
        pack: pack.to_string(),
        credential: credential.to_string(),
        var: var.to_string(),
    };
    register(&source, Declared::Secret, purpose, value.clone())
        .unwrap_or_else(Unregistered::logged);
    Ok(Some(BrokeredSecret::registered(value, source.secret_id())))
}

/// The access token of a pack's `oauth` credential, refreshed when the store
/// holds a refresh token. Registered before it is returned, so a provider that
/// echoes its `Authorization` header in an error body cannot hand a live token
/// to the agent reading the result. `None` when not authorized.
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

/// What [`adopt_legacy_key`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LegacyKeyAdoption {
    /// No legacy value was stored; nothing changed.
    Absent,
    /// The legacy value now lives in the pack account and the old entry is gone.
    Moved,
    /// The pack account already held a value; the old entry was deleted.
    Superseded,
}

/// Move a key stored under a compiled provider's account (`{owner}/{var}`) to
/// the pack credential account, deleting the old entry once the new one holds
/// a value. One stored truth: after this, nothing reads the old account.
///
/// The value is moved keychain to keychain inside the broker and never
/// returned, which is why this lives here rather than with its caller.
pub(crate) fn adopt_legacy_key(
    owner: &str,
    pack: &str,
    credential: &str,
    var: &str,
) -> Result<LegacyKeyAdoption, String> {
    let legacy = crate::config::secrets::credential_key(owner, None);
    let Some(value) = keychain(&legacy, var)? else {
        return Ok(LegacyKeyAdoption::Absent);
    };
    let target = crate::config::secrets::pack_credential_key(pack, credential);
    let outcome = match keychain(&target, var)?.filter(|v| !v.trim().is_empty()) {
        Some(_) => LegacyKeyAdoption::Superseded,
        None if value.trim().is_empty() => LegacyKeyAdoption::Superseded,
        None => {
            crate::config::secrets::set_secret(&target, var, &value)?;
            LegacyKeyAdoption::Moved
        }
    };
    crate::config::secrets::delete_secret(&legacy, var)?;
    Ok(outcome)
}

/// A channel token (Discord, Telegram) stored at `{provider}/{var}`.
///
/// Returns `None` when no token is stored or the stored value is blank, which
/// is the "not configured" case rather than a failure. Web-service providers
/// read [`pack_credential`] or [`pack_oauth_token`] instead.
pub fn web_provider_key(
    provider: &str,
    var: &str,
    purpose: &str,
) -> Result<Option<BrokeredSecret>, String> {
    let credential_key = crate::config::secrets::credential_key(provider, None);
    let Some(value) = keychain(&credential_key, var)?.filter(|key| !key.trim().is_empty()) else {
        return Ok(None);
    };
    let source = CredentialSource::WebProvider {
        provider: provider.to_string(),
        var: var.to_string(),
    };
    register(&source, Declared::Secret, purpose, value.clone())
        .unwrap_or_else(Unregistered::logged);
    Ok(Some(BrokeredSecret::registered(value, source.secret_id())))
}

/// GitHub App authentication, performed by the broker rather than handed out.
///
/// # The operation the broker performs
///
/// GitHub App authentication is a two-step exchange, and the two steps have
/// very different blast radii. The RSA private key authenticates Cairn *as the
/// application*: one signature mints a token for any repository the app is
/// installed on, it does not expire, and revoking it means generating a new key
/// on the app. The installation token it buys is scoped to one installation and
/// expires in an hour.
///
/// Before this module both steps ran in the caller's hands: `get_credentials_
/// for_owner` returned a struct with the private key in a `String` field, every
/// GitHub API function took it by reference, and model-callable handlers were
/// among the callers. The exchange has moved in here, so the key is read,
/// signed with, and dropped without crossing this module's boundary. A caller
/// gets a [`HeaderMap`] — the operation's result — and there is no entry point
/// that returns the key or the token as a `String`.
///
/// # What replaced the token cache
///
/// The old code kept installation tokens in a process-global `HashMap` with no
/// revocation: signing out of GitHub left every minted token live in memory
/// until it expired on its own. Tokens are now leases
/// ([`crate::security::lease`]), which is the same cache with a deadline, an
/// audience, and a revocation — so [`revoke_all`] is a thing disconnect can
/// call and mean.
pub mod github {
    use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
    use reqwest::header::{HeaderMap, HeaderValue, ACCEPT, AUTHORIZATION, USER_AGENT};
    use serde::{Deserialize, Serialize};

    use crate::security::lease::{leases, CredentialLease, LeaseAudience, LeaseTerms};
    use crate::services::{HttpClient, HttpMethod, HttpResponse, RedirectTarget};
    use crate::storage::LocalDb;

    use super::CredentialSource;

    pub const API_BASE: &str = "https://api.github.com";
    const API_HOST: &str = "api.github.com";

    /// How long an app JWT is signed for. GitHub caps this at ten minutes.
    const APP_JWT_LIFETIME_SECONDS: i64 = 10 * 60;

    /// Re-mint a lease this long before it expires, so a credential is never
    /// first found to be stale by the provider rejecting it.
    const REFRESH_MARGIN_SECONDS: i64 = 300;

    /// The one audience any GitHub credential may be presented to.
    ///
    /// Used to *mint* a lease. Presenting one derives its audience from the URL
    /// of the request being sent instead — see [`authenticated_headers`].
    fn audience() -> LeaseAudience {
        LeaseAudience::https(API_HOST)
    }

    fn now() -> i64 {
        chrono::Utc::now().timestamp()
    }

    /// The non-credential headers every GitHub request carries.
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

    /// Attach a leased bearer to the headers for a request addressed to `url`.
    ///
    /// The deliberate exposure, and the only one in this module: a lease's
    /// plaintext becomes a header value and nothing else.
    ///
    /// The audience comes from the URL rather than from [`audience`], and that
    /// is the whole point of the function. Presenting to a constant the same
    /// module supplies is a check that cannot fail; presenting to the host the
    /// request will actually be sent to is a check that can. A lease minted for
    /// `api.github.com` is refused for a request addressed anywhere else, and
    /// refused for a plain-`http` URL, which would put the bearer on the wire
    /// in cleartext.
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
            .map_err(|denied| {
                // Non-secret: names the lease, both audiences, and the deadline.
                format!("GitHub credential unusable: {denied}")
            })?;
        let mut headers = base_headers();
        headers.insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {}", presented.expose()))
                .map_err(|error| error.to_string())?,
        );
        Ok(headers)
    }

    /// How many redirects the broker will follow before giving up.
    ///
    /// Small on purpose. GitHub's own redirects are a single hop — a renamed
    /// repository, or a log download pointing at storage — so a longer chain is
    /// a loop or a server misbehaving, not a case worth serving.
    const MAX_REDIRECTS: usize = 5;

    /// Send one authenticated request, deciding every redirect explicitly.
    ///
    /// Credential and destination are bound in a single call: the URL a request
    /// is sent to is the same URL whose host unlocked the lease.
    ///
    /// This is why the authorities below expose request methods rather than a
    /// `headers()` accessor. A `HeaderMap` handed back to a caller is a bearer
    /// that has *already* passed its audience check and can then be attached to
    /// any URL at all — which makes the check a formality and the audience a
    /// comment. Nothing in this module returns one.
    ///
    /// # Why redirects are handled here
    ///
    /// A redirect is the same hole from the other side. The transport does not
    /// follow them (see [`crate::services::RealHttpClient`]) precisely because
    /// following one is the decision to resend a credential to a URL that
    /// nothing checked — an audience validated against the URL a caller named
    /// means nothing if the transport then repeats the request somewhere else.
    /// So the decision is made here, under one rule: **a credential is attached
    /// only to a URL that has just passed [`authenticated_headers`]**, the first
    /// hop and every later one alike.
    ///
    /// Three behaviours follow from that rule:
    ///
    /// - A redirect that stays on GitHub over HTTPS is revalidated and followed
    ///   with the credential. This is how a renamed repository still resolves.
    /// - A redirect that leaves GitHub is followed *without* the credential, and
    ///   once dropped it is never re-attached, even if a later hop points back
    ///   at GitHub. This is what makes workflow log downloads work: GitHub
    ///   answers `/logs` with a redirect to blob storage carrying its own signed
    ///   token, and sending a GitHub bearer there would hand a storage provider
    ///   an installation credential.
    /// - A redirect to plain `http` is refused outright. That is the case a
    ///   library's own stripping misses, because the usual test compares host
    ///   and port and a downgrade changes neither.
    ///
    /// Only a GET is followed. A redirected write would either replay its body
    /// against a server that did not accept the first one or silently degrade to
    /// a GET, and neither is a thing to do quietly with a mutation.
    ///
    /// # The target is itself a capability
    ///
    /// The URL a provider redirects to can carry its authorization in its query
    /// string — GitHub's log download points at blob storage with a `?sig=`
    /// token that is the whole credential for that object. So the current
    /// destination is held as a [`RedirectTarget`] rather than a `String` for
    /// the whole loop, including the caller's own first URL. Keeping one type
    /// throughout means there is no point in this function where a bare URL is
    /// sitting in scope waiting to be interpolated into a message, which is how
    /// the leak would come back.
    async fn send(
        http: &dyn HttpClient,
        lease: &CredentialLease,
        method: HttpMethod,
        url: &str,
        body: serde_json::Value,
    ) -> Result<HttpResponse, String> {
        let mut current = RedirectTarget::new(url);
        // Goes false when a hop leaves GitHub, and never goes back.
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
            // The one place GitHub API calls are made, so the one place an
            // unreachable forge is told apart from an answer. Any response,
            // whatever its status, is GitHub answering. A transport failure is
            // the forge being unreachable only for the network's own kinds; a
            // TLS or proxy failure stays the error it is, for a person.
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
                            // The raw chain can hold a URL; it is logged,
                            // never put in a reply.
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

    /// Authority to act as the GitHub App itself.
    ///
    /// Carries a lease over a signed JWT, never the key that signed it. No
    /// `Debug`, no `serde`, no `Clone` beyond what the lease itself allows.
    pub struct AppAuthority {
        app_id: i64,
        jwt: CredentialLease,
    }

    impl AppAuthority {
        pub fn app_id(&self) -> i64 {
            self.app_id
        }

        /// Send a GET authenticated as the app.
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

        /// Send a PATCH authenticated as the app.
        pub async fn patch(
            &self,
            http: &dyn HttpClient,
            url: &str,
            body: serde_json::Value,
        ) -> Result<HttpResponse, String> {
            send(http, &self.jwt, HttpMethod::Patch, url, body).await
        }

        /// Send a DELETE authenticated as the app.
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

    /// Sign an app JWT and lease it.
    ///
    /// Split from [`app_authority`] so the signing step is reachable in tests
    /// with a fixture key: the store read is what the source-structure ban
    /// keeps in this module, and it lives in the caller.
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
            // GitHub rejects a JWT whose `iat` is in its future; back-date to
            // absorb clock skew between this machine and theirs.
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

    /// Authenticate as the GitHub App.
    ///
    /// Reads the stored signing key, signs, and drops it. The key does not
    /// leave this function.
    pub async fn app_authority(db: &LocalDb) -> Result<AppAuthority, String> {
        let (app_id, private_key) = crate::github::credentials::app_signing_key(db).await?;
        // Registered as well as signed with: the key never travels, but a
        // provider that echoed it into an error body would otherwise put it
        // straight into observed output.
        super::register(
            &CredentialSource::GitHubApp { app_id },
            super::Declared::Secret,
            "github app signing key",
            private_key.to_string(),
        )
        .unwrap_or_else(super::Unregistered::logged);
        app_authority_from_key(app_id, &private_key)
    }

    /// Authority to act as one GitHub App installation.
    ///
    /// Carries the app's signed JWT, never the key that signed it, and mints
    /// the installation token from that signature on demand. Two leases deep,
    /// and the store-held credential is behind both.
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

        /// Send a GET authenticated as this installation.
        pub async fn get(&self, http: &dyn HttpClient, url: &str) -> Result<HttpResponse, String> {
            self.send(http, HttpMethod::Get, url, serde_json::Value::Null)
                .await
        }

        /// Send a POST authenticated as this installation.
        pub async fn post(
            &self,
            http: &dyn HttpClient,
            url: &str,
            body: serde_json::Value,
        ) -> Result<HttpResponse, String> {
            self.send(http, HttpMethod::Post, url, body).await
        }

        /// Send a PUT authenticated as this installation.
        pub async fn put(
            &self,
            http: &dyn HttpClient,
            url: &str,
            body: serde_json::Value,
        ) -> Result<HttpResponse, String> {
            self.send(http, HttpMethod::Put, url, body).await
        }

        /// Send a PATCH authenticated as this installation.
        pub async fn patch(
            &self,
            http: &dyn HttpClient,
            url: &str,
            body: serde_json::Value,
        ) -> Result<HttpResponse, String> {
            self.send(http, HttpMethod::Patch, url, body).await
        }

        /// Send a DELETE authenticated as this installation.
        pub async fn delete(
            &self,
            http: &dyn HttpClient,
            url: &str,
        ) -> Result<HttpResponse, String> {
            self.send(http, HttpMethod::Delete, url, serde_json::Value::Null)
                .await
        }

        /// Mint or reuse the installation's token lease, then send.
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
            // A token whose expiry we cannot read is a token we cannot lease
            // honestly. Treating an unparseable deadline as "expires now" would
            // refuse it immediately, and as "never" would defeat the lease, so
            // fall back to GitHub's documented one-hour lifetime.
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

    /// Authority for the installation covering `owner`, falling back to the
    /// default installation.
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

    /// An installation authority built from a signing key already in hand.
    ///
    /// Exists so tests can exercise GitHub request handling against a mock
    /// transport with a fixture key and no credential store. Production always
    /// arrives through [`installation_authority`], which reads the stored key
    /// and drops it.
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

    /// Revoke every live lease presentable to GitHub. Returns how many.
    ///
    /// What disconnecting the GitHub App should mean: not just that the stored
    /// key is gone, but that every token already minted from it stops working
    /// in this process, whoever is holding one.
    pub fn revoke_all() -> usize {
        leases().revoke_audience(&audience())
    }

    /// Revoke live leases derived from one installation. Returns how many.
    pub fn revoke_installation(installation_id: i64) -> usize {
        leases().revoke_source(&CredentialSource::GitHubInstallation { installation_id })
    }
}

/// Secret slots: credentials the operator supplied on a `secret_slot` card,
/// usable only by the consumer the supply bound them to.
///
/// # Where a slot lives
///
/// In the sealed secret store, as one store slot at [`locator`]: family
/// `operator`, the slot's scope, its name as the owner, and the fixed field
/// [`STORE_FIELD`], with every field the card named sealed into its one value.
/// The store mints the slot's reference and owns its only generation; the grant
/// the supply minted binds that reference and that generation.
///
/// # The binding is checked at every use
///
/// A use reads the slot's metadata from the store first. A locked or unreadable
/// store answers every caller with the store's own reason, before any grant is
/// read, so that answer says nothing about grants. The use's facts are then
/// built from the call site itself (which entry point is running and, for an
/// MCP server, its configuration identity now; where the request is going; the
/// generation the store holds) and [`crate::authorization::slot_use`] decides
/// whether the standing grant the supply minted covers exactly that. Only an
/// allowed use unseals, and only at the generation it was allowed for. Past the
/// store's availability, a refused use returns one fixed sentence whatever the
/// cause, so the refusal is no oracle; the journal records the real cause.
///
/// # Where the grant store comes from
///
/// Resolution happens in MCP expansion, which has no database in hand, so the
/// runner installs its private database here once at start ([`install`]).
/// Without it, every slot reference is refused rather than resolved.
pub mod slot {
    use std::collections::BTreeMap;
    use std::sync::{Arc, OnceLock};

    use cairn_common::authorization::{
        AuthorityAction, AuthorityDecision, AuthorityMutation, AuthorityPrincipal,
        AuthorityRequest, AuthorityScope, SlotConsumer, SlotUse, SlotUseRecord,
    };
    use cairn_common::secret_slot::{HttpOrigin, SlotScope};
    use cairn_db::storage::secret_slots;
    use cairn_secret_store::{
        Family, Locator, Provenance, SecretBackend, SecretRef, SlotKind, SlotMeta, SlotValue,
        SlotWrite, Unavailable,
    };
    use zeroize::Zeroizing;

    use super::{store, BrokeredSecret, CredentialSource, Declared};
    use crate::config::mcp_servers::{McpServerConfig, NotReady};
    use crate::storage::LocalDb;

    static AUTHORITY: OnceLock<Arc<LocalDb>> = OnceLock::new();

    /// How long [`register_stored`] waits for the store to open beside
    /// startup before giving up on registering ahead of first use.
    const STORE_OPEN_POLL: std::time::Duration = std::time::Duration::from_millis(500);

    /// The field every slot's store locator names. A slot's own fields are
    /// sealed together inside its one value, so the locator needs no field of
    /// its own.
    pub const STORE_FIELD: &str = "value";

    /// Give the broker the database its slot grants live in. Called once at
    /// runner start; a second call is ignored.
    pub fn install(db: Arc<LocalDb>) {
        let _ = AUTHORITY.set(db);
    }

    fn authority() -> Option<Arc<LocalDb>> {
        AUTHORITY.get().cloned()
    }

    /// The one sentence every refused use returns, whatever its cause.
    pub fn refusal(name: &str) -> String {
        format!(
            "This consumer cannot use secret slot {name}. File a secret_slot request naming this consumer and audience; the operator decides."
        )
    }

    /// The answer when the store cannot answer at all: its own reason. Given
    /// before any grant is read, so every caller gets the same one.
    fn unavailable(name: &str, error: &Unavailable) -> String {
        log::warn!("secret slot {name} refused: the secret store is unavailable: {error}");
        unavailable_reason(name, error)
    }

    fn unavailable_reason(name: &str, error: &Unavailable) -> String {
        format!("The secret store cannot answer for secret slot {name}: {error}")
    }

    /// Where a slot sits in the secret store. One slot per (scope, name), which
    /// the `secret_slots` table's unique index matches.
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

    /// One `${slot:...}` reference in an MCP configuration.
    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
    pub struct SlotReference {
        pub project: bool,
        pub name: String,
        pub field: String,
    }

    /// Parse a `${VAR}` name as a slot reference: `slot:<name>/<field>` or
    /// `slot:project/<name>/<field>`. `None` for a variable that is not one;
    /// `Some(Err)` for one that is malformed.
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

    /// The consumer an MCP server is when it uses a slot: its credential key
    /// and the identity of its authored configuration. The identity hashes the
    /// `${slot:...}` text as written, so rotation never changes it, while any
    /// edit to the server does.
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

    /// Where an MCP server sends what it is given: a remote server's URL
    /// origin, or no audience for a local process.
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

    /// A slot's resolved fields, each registered before it was returned.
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

    /// Register a value the operator is supplying, before it is stored. A
    /// value the registry refuses is refused here, so it is never stored
    /// unprotected.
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

    /// Store a slot's fields in one write. The store creates the slot (a fresh
    /// reference at generation 1) or rotates it (the same reference, the next
    /// generation); the metadata it returns carries both. A locked or
    /// unavailable store refuses with its own reason.
    pub(crate) fn store_fields(
        scope: &SlotScope,
        name: &str,
        label: &str,
        audience: Option<&HttpOrigin>,
        provenance: Provenance,
        fields: &[(String, Zeroizing<String>)],
    ) -> Result<SlotMeta, String> {
        // Another card for this slot now replaces a stored value.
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

    /// A slot's metadata, from the store alone: no plaintext, no grant. `None`
    /// when the store holds no slot at its locator.
    pub(crate) fn stored(scope: &SlotScope, name: &str) -> Result<Option<SlotMeta>, String> {
        store::lookup(&locator(scope, name)?).map_err(|error| error.to_string())
    }

    /// Resolve `fields` of the slot `name` in `scope` for `consumer`, sending
    /// to `audience`. Refused unless the slot's standing grant binds exactly
    /// this consumer, audience and the generation the store holds now.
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

    /// Why a use of a slot resolved nothing. Its text is what the caller is
    /// told: the one [`refusal`] sentence, or the store's own reason.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum SlotUseError {
        /// This consumer may not use the slot, whatever the cause.
        Refused(String),
        /// The store could not answer: the same for every caller.
        StoreUnavailable(String),
    }

    impl std::fmt::Display for SlotUseError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match self {
                Self::Refused(text) | Self::StoreUnavailable(text) => f.write_str(text),
            }
        }
    }

    /// Which consumer and audience [`admit`] asks about.
    pub(crate) enum Bound {
        /// This consumer, sending to this audience: a use, or a probe of one.
        To {
            consumer: SlotConsumer,
            audience: Option<HttpOrigin>,
        },
        /// Whatever the slot's last supply bound: whether the slot is filled.
        Recorded,
    }

    /// Whether [`admit`] is answering an actual use, which is journaled, a use
    /// under a grant already journaled ([`Pin`]), or a probe that uses
    /// nothing.
    #[derive(Clone, Copy)]
    pub(crate) enum Asking<'a> {
        Probe,
        /// Admitted only by the same grant at the same generation as `Pin`,
        /// whose decision an operation's opening row already journaled. Not
        /// journaled again.
        Pinned(&'a Pin),
        Use {
            principal: &'a AuthorityPrincipal,
            record: Option<&'a SlotUseRecord>,
        },
        /// A probe that journals the decision only when it refuses: what a
        /// refused storage session asks when its refusal row is due, so a
        /// grant found live writes no allowed row ahead of the opening that
        /// will use it.
        RefusalOnly {
            principal: &'a AuthorityPrincipal,
            record: &'a SlotUseRecord,
        },
    }

    /// The grant and generation an operation's journaled opening admitted.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub(crate) struct Pin {
        pub grant_id: String,
        pub generation: u64,
    }

    /// Why [`admit`] did not admit.
    #[derive(Debug, PartialEq, Eq)]
    pub(crate) enum Refused {
        /// The store could not answer: its own reason, the same for every
        /// caller, given before any grant is read.
        Unavailable(String),
        /// The store holds no slot at its locator.
        Absent,
        /// The store holds it and this consumer may not use it: the one
        /// [`refusal`] sentence, never which check failed.
        Denied(String),
    }

    /// A slot admitted for a consumer: the store's metadata for the generation
    /// the grant binds, the slot's row, and the binding admitted.
    pub(crate) struct Admitted {
        pub meta: SlotMeta,
        pub row: secret_slots::SecretSlotRow,
        pub consumer: SlotConsumer,
        pub audience: Option<HttpOrigin>,
        /// The grant that admitted the use.
        pub grant_id: String,
        /// The request the grant was checked against, which a use's later
        /// journal rows repeat.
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

    /// The one definition of "this consumer may use this slot", shared by the
    /// use path, readiness and the card's "filled" fact. In order: the
    /// store's metadata (a store that cannot answer answers alike for every
    /// caller), the slot's row and the reference it records, the fields, and
    /// a live standing grant binding exactly this consumer, audience and the
    /// generation the store holds now. It reads metadata only and never
    /// unseals.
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
        // A supply that wrote the store but died before its transaction leaves
        // the store ahead of every grant, so the slot is refused until it is
        // supplied again.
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
        // The journal writes are boxed: every secret-slot use in the app awaits
        // this function, and held inline their futures enlarge each caller's
        // enough to overflow the stack of deep callers.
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

    /// The consumer and audience the grant a slot's last supply minted binds.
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

    /// Why the sealed store cannot answer now, or `None` when it can.
    pub(crate) fn store_unavailable() -> Option<String> {
        crate::security::secret_store::unavailable()
    }

    /// The slot `name` in `scope` as its last supply bound it, when that
    /// binding is admitted now. `Err` only when the store cannot answer.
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

    /// [`resolve`] against a given store: [`admit`], journaled, and only then
    /// the unseal, refused if the slot has moved past the generation
    /// authorized.
    ///
    /// `fields` must all be declared by the slot, or the use is refused;
    /// each of `optional` is resolved too when the slot declares it, and is
    /// otherwise simply absent from the values.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn resolve_in(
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

    /// [`admit`]'s refusal as a use's error.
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

    /// Unseal `fields` (and each of `optional` the slot declares) of the
    /// generation `admitted` authorized, refused if the slot has moved past
    /// it. Only an admitted use reaches this.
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
        // Only an admitted caller reaches the unseal, so a store failure here
        // (a value that needs entering again) may carry the store's reason.
        match store::resolve_with(
            backend,
            &meta.slot_ref,
            &wanted,
            Some(meta.generation),
            &|field| source(scope, name, field),
            purpose,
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

    /// Where a storage backend sends its S3 requests: the endpoint, bucket
    /// and region its configuration names, and whether the bucket rides in
    /// the path or the host.
    pub struct S3Target {
        pub endpoint: url::Url,
        pub bucket: String,
        pub region: String,
        pub path_style: bool,
    }

    const S3_ACCESS_KEY: &str = "accessKeyId";
    const S3_SECRET_KEY: &str = "secretAccessKey";
    const S3_SESSION_TOKEN: &str = "sessionToken";

    /// Which secret store a binding resolves through: the process's, looked
    /// up on every call because it opens beside startup, or (in tests) a
    /// given one.
    pub(crate) enum StoreSource {
        Global,
        #[cfg(test)]
        Fixed(Arc<dyn SecretBackend>),
    }

    impl StoreSource {
        fn backend(&self) -> Result<Arc<dyn SecretBackend>, Unavailable> {
            match self {
                Self::Global => store::backend(),
                #[cfg(test)]
                Self::Fixed(backend) => Ok(backend.clone()),
            }
        }
    }

    /// The secret slot a storage backend signs with, bound to the one origin
    /// `target` sends to.
    ///
    /// Nothing is looked up, granted or unsealed here, and the binding signs
    /// nothing itself: it has no [`cairn_storage::signing::S3RequestSigner`]
    /// impl. Signing happens through a [`storage_use::StorageUse`] the binding
    /// opens for one purpose and cause, so no request is signed without the
    /// purpose it is journaled under. There is no other source of keys: no
    /// environment, no file, no fallback.
    pub async fn s3_binding(
        db: Arc<LocalDb>,
        credentials: &cairn_config::storage::CredentialSlotRef,
        target: &S3Target,
    ) -> Result<Arc<SlotS3Binding>, String> {
        s3_binding_in(StoreSource::Global, db, credentials, target)
            .await
            .map(Arc::new)
    }

    pub(crate) async fn s3_binding_in(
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

    /// The project a storage configuration names, by id or by key, as the
    /// slot's scope records it (the id).
    async fn project_id(db: &LocalDb, project: &str) -> Result<String, String> {
        db.query_opt(
            "SELECT id FROM projects WHERE id=?1 OR lower(key)=?1 LIMIT 1".to_string(),
            (project.to_string(),),
            |row| crate::storage::RowExt::text(row, 0),
        )
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("storage credentials name project {project}, which is not known"))
    }

    /// The one origin a storage backend's requests go to: the endpoint's for
    /// path-style buckets, the bucket's own host under it for virtual-hosted
    /// ones. Each is a different audience; neither covers the other.
    pub fn s3_origin(target: &S3Target) -> Result<HttpOrigin, String> {
        let mut url = target.endpoint.clone();
        if !target.path_style {
            let host = url
                .host_str()
                .ok_or("the storage endpoint names no host")?
                .to_string();
            url.set_host(Some(&format!("{}.{host}", target.bucket)))
                .map_err(|_| "the storage bucket does not make a host name".to_string())?;
        }
        HttpOrigin::of_url(url.as_str())
            .map_err(|_| "the storage endpoint is not an http(s) origin".to_string())
    }

    /// [`s3_binding`]'s binding. Holds no credential: only where the slot is,
    /// and the origin, region and bucket it may sign for.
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
        /// The slot's name.
        pub fn name(&self) -> &str {
            &self.name
        }

        /// The object key `url`'s path names in the configured bucket
        /// (still percent-encoded, `""` for the bucket itself), or `None`
        /// when the path is in another bucket.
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

        /// The object `url` names, decoded, or `None` for a bucket-level
        /// request.
        fn object_key(&self, url: &url::Url) -> Option<String> {
            self.key_in(url)
                .filter(|key| !key.is_empty())
                .map(percent_decoded)
        }

        /// Why `url` is outside what this binding may sign for, if it is: on
        /// a path-style endpoint another bucket shares the origin, so the
        /// path must sit in the configured bucket. A presigned URL is a
        /// bearer credential, so it must also name exactly one object, with
        /// no query (a bucket listing or subresource is never presigned).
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

        /// Refuse a request to any origin or region but the bound one, and
        /// one outside the bucket, before the store, the grant or the
        /// database is read.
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
            // `of_url`'s error quotes the URL, which can name an object key,
            // so only the origin is ever logged.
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

        /// [`admit`] for this binding's consumer and origin.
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

        /// [`unseal`] of the keys for the generation `admitted` authorized.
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

        /// Run `sign` with credentials borrowed from `values` for the call.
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

    /// A URL path segment with its `%XX` escapes decoded. Object keys are
    /// percent-encoded exactly once on the wire.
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

    /// Presigned URLs stay scrubbed for as long as they authorize anything.
    ///
    /// A URL is a bearer credential only through its `X-Amz-Signature`, so
    /// that (64 lowercase hex characters, which survive percent-encoding,
    /// reordering and quoting) is what is registered, not the whole URL. Each
    /// is held until its expiry plus a clock-skew grace, then released, so
    /// the held set stays bounded by the URLs still alive.
    pub(crate) mod presigned {
        use std::sync::Mutex;
        use std::time::{Duration, SystemTime};

        use cairn_common::secret_slot::SlotScope;
        use cairn_storage::signing::{PresignedUrl, SignerError};

        use crate::security::registry::{registry, SecretGuard};
        use crate::security::{SecretCategory, SecretId, SecretMaterial};

        /// How long past its expiry a URL stays scrubbed: a server whose
        /// clock runs behind still honours it for that long.
        pub(crate) const GRACE: Duration = Duration::from_secs(60);

        static HELD: Mutex<Vec<(SystemTime, SecretGuard<'static>)>> = Mutex::new(Vec::new());

        pub(crate) fn id(scope: &SlotScope, name: &str) -> SecretId {
            SecretId::new(format!("s3-presigned:{}/{name}", scope.key()))
        }

        /// Register `url`'s signature until it is dead, pruning the dead.
        /// Fails closed: a URL that is already expired, carries no signature,
        /// or whose signature the registry refuses is an error, and the
        /// caller drops it rather than hand out an unprotected bearer URL.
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

        /// Release every signature whose URL (with its grace) is dead at `now`.
        pub(crate) fn prune(now: SystemTime) {
            HELD.lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .retain(|(dead_at, _)| *dead_at > now);
        }
    }

    /// The project a project-scoped MCP server's credential key names, by its
    /// repository path.
    async fn project_of(db: &LocalDb, credential_key: &str) -> Result<String, String> {
        let path = credential_key
            .strip_prefix("project/")
            .and_then(|rest| rest.rsplit_once('/'))
            .map(|(path, _)| path.to_string())
            .ok_or("a project slot is referenced only by a project MCP server")?;
        db.query_opt(
            "SELECT id FROM projects WHERE repo_path=?1 LIMIT 1".to_string(),
            (path,),
            |row| crate::storage::RowExt::text(row, 0),
        )
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "the project of this MCP server is not known".to_string())
    }

    /// One slot an MCP configuration references, placed: its scope and name,
    /// the audience the server sends to, and each `(variable, field)` naming
    /// one of its fields.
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

    /// Every slot an MCP configuration references, placed for its use, with
    /// the grant store they are checked against. `None` when it references
    /// none, so a configuration without slots never reaches the grant store.
    /// `Err` is the slot (or the malformed reference) and the refusal a use of
    /// them gets before any slot is read.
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

    /// Resolve every `${slot:...}` an MCP configuration references, by its
    /// variable name. Empty when it references none.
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

    /// What an MCP server's slot references mean for its readiness: the
    /// variables of slots the store does not hold (missing, like any unset
    /// variable), or why it cannot connect: the store's own reason when the
    /// store cannot answer, else the one refusal sentence for a slot it holds
    /// that [`admit`] refuses this server. It asks exactly what the connect
    /// will, through the same rule, and never unseals.
    ///
    /// Synchronous because readiness is: it crosses the one sync-to-async
    /// database bridge and reads the slot's row and grants fresh on every
    /// call. Nothing is cached, so a revoked grant or a replaced slot is seen
    /// by the next reading.
    pub fn mcp_readiness(
        credential_key: &str,
        authored: &McpServerConfig,
    ) -> Result<Vec<String>, NotReady> {
        readiness_in(store::backend(), authority(), credential_key, authored)
    }

    /// [`mcp_readiness`] against a given store and grant store.
    pub(crate) fn readiness_in(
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
        crate::storage::run_db_blocking(move || async move {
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

    /// Register every stored slot's values, so output that echoes one is
    /// scrubbed before any consumer has used it in this process. Registration
    /// is not use: no grant is consulted and nothing is returned. The store
    /// opens beside startup, so this waits for it (the caller bounds the wait).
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

/// This desktop's own account credentials.
pub mod account {
    use super::{register, CredentialSource, Declared, Unregistered};

    /// Register this device's account credential.
    ///
    /// Registration rather than a lease, and the difference is where the
    /// revocation already lives: the JWT is re-read from the private database
    /// at every use, so signing out — which deletes the row — already stops it
    /// being handed out. What was missing was scrubbing. The device JWT is the
    /// credential behind every authenticated call this desktop makes, and until
    /// now it could appear verbatim in observed output.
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

/// Model backend credentials, leased to the agent process that reads them.
///
/// # The case the broker cannot make disappear
///
/// Everywhere else in this module the goal is that plaintext never leaves: the
/// broker signs, or performs the call, and hands back a result. That is not
/// available here. The Claude and Codex CLIs read their credential out of their
/// own process environment, and no amount of brokering changes what a program
/// Cairn did not write expects to find in `ANTHROPIC_API_KEY`. Once the value is
/// in that environment the consuming process holds it, and the blast radius is
/// whatever that process can reach.
///
/// So this module does not claim to remove the exposure. It does two things
/// that were not being done at all:
///
/// 1. **Registers before injecting.** Until now a backend key reached the agent
///    environment without ever becoming a scrub target, so an agent that ran
///    `env` — or a CLI that echoed its configuration into an error — put the
///    operator's own API key straight into the transcript. Registration closes
///    that, and it is the larger of the two wins.
/// 2. **Records the exposure as a lease.** An injection that used to be
///    invisible now appears in the lease inventory with an audience naming the
///    process role and a deadline. An operator can see that the exposure exists
///    and when it was made.
///
/// The deadline here bounds *re-issuance*, not the consuming process's
/// possession: expiry means Cairn re-reads the identity store rather than
/// handing out the same cached value, so a rotated key propagates within the
/// window. It does not reach into a running agent and take anything back, and
/// nothing in this module pretends otherwise.
pub mod backend {
    use crate::security::lease::{leases, LeaseAudience, LeaseTerms};

    use super::{CredentialSource, Declared};

    /// The process role a Claude agent's credential is leased to.
    pub const CLAUDE_ROLE: &str = "claude-agent";
    /// The process role a Codex agent's credential is leased to.
    pub const CODEX_ROLE: &str = "codex-agent";

    /// How long a backend credential lease is reused before the identity store
    /// is read again. Short enough that a rotated key propagates within the
    /// hour, long enough that a busy runner is not re-reading per spawn.
    const LEASE_SECONDS: i64 = 3600;

    /// Register a model backend credential and lease it to the agent process
    /// about to read it, returning the value for that process's environment.
    ///
    /// `provider` and `account_id` name the account in the audit record;
    /// neither is a secret. `role` is the process audience, and presenting to
    /// anything else is refused.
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

        // The deliberate exposure, and the reason this function returns a
        // `String` where the rest of the broker refuses to: an environment
        // variable is a string, and this is the boundary where that becomes
        // true.
        let presented = lease
            .present(&audience)
            .map_err(|denied| format!("backend credential unusable: {denied}"))?;
        Ok(presented.expose().to_string())
    }

    /// Revoke every backend credential leased to one process role.
    pub fn revoke_role(role: &str) -> usize {
        leases().revoke_audience(&LeaseAudience::process(role))
    }

    /// Register a credential that is injected without a lease.
    ///
    /// For a credential whose delivery Cairn does not control well enough to
    /// lease — one written into a file a CLI reads, rather than handed over at
    /// a call site. Registration still applies, so the value is scrubbed from
    /// observed output even where the lease's audience check has nothing to
    /// bind to.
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

/// The secret store, brokered.
///
/// Metadata (`presence`, `lookup`, group generations) needs no plaintext and
/// registers nothing. A value leaves the store only through [`resolve`], which
/// unseals with this process's one [`BrokerKey`] and registers what it unseals
/// before returning it. [`put`] registers an incoming secret before sealing
/// it, so a value is a scrub target from the moment Cairn holds it.
///
/// Nothing here is reachable from an agent's tool call: the writers are
/// desktop mutation routes, Cairn's own minting and refresh code, and the
/// migrator. A structural test keeps `store::put` out of tool dispatch.
pub mod store {
    use std::collections::BTreeMap;
    use std::sync::{Arc, OnceLock};

    use cairn_secret_store::{
        BrokerKey, Locator, Presence, Provenance, SecretBackend, SecretRef, SlotKind, SlotMeta,
        SlotValue, SlotWrite, StoreError, Unavailable,
    };

    use super::{register, CredentialSource, Declared, Unregistered};
    use crate::security::BrokeredSecret;

    /// This process's capability to unseal. The only construction in the
    /// workspace; see `cairn_secret_store::BrokerKey`.
    fn broker_key() -> &'static BrokerKey {
        static KEY: OnceLock<BrokerKey> = OnceLock::new();
        KEY.get_or_init(BrokerKey::new)
    }

    pub(super) fn backend() -> Result<Arc<dyn SecretBackend>, Unavailable> {
        crate::security::secret_store::backend()
            .ok_or_else(|| Unavailable::new("the secret store has not been opened yet"))
    }

    fn declared(kind: SlotKind) -> Declared {
        match kind {
            SlotKind::Secret => Declared::Secret,
            SlotKind::Configuration => Declared::Configuration,
        }
    }

    pub fn presence(locator: &Locator) -> Result<Presence, Unavailable> {
        backend()?.presence(locator)
    }

    pub fn lookup(locator: &Locator) -> Result<Option<SlotMeta>, Unavailable> {
        backend()?.lookup(locator)
    }

    pub fn group_generation(group: &str) -> Result<u64, Unavailable> {
        backend()?.group_generation(group)
    }

    /// Create or rotate a slot, bumping each named witness group in the same
    /// write. `source` names the credential for registration.
    pub fn put(
        source: &CredentialSource,
        write: SlotWrite,
        groups: &[&str],
    ) -> Result<SlotMeta, StoreError> {
        put_fields(&|_| source.clone(), write, groups)
    }

    /// [`put`] for a slot whose fields are separate credentials: each field
    /// registers under `source_of(field)` before it is sealed.
    pub fn put_fields(
        source_of: &dyn Fn(&str) -> CredentialSource,
        write: SlotWrite,
        groups: &[&str],
    ) -> Result<SlotMeta, StoreError> {
        put_with(&*backend()?, source_of, write, groups)
    }

    pub fn delete(locator: &Locator, groups: &[&str]) -> Result<bool, StoreError> {
        backend()?.delete(locator, groups)
    }

    /// What a read of a slot's fields found.
    pub enum SlotFields {
        /// No slot has this reference.
        Absent,
        /// The slot holds another generation than the one asked for. Nothing
        /// was registered or returned.
        Moved { generation: u64 },
        /// The requested fields the slot holds, each registered, with the
        /// generation they belong to.
        Resolved {
            generation: u64,
            values: BTreeMap<String, BrokeredSecret>,
        },
    }

    /// One field of a slot, registered under `source` before it is returned.
    /// An unavailable store is an error, never an absent value.
    pub fn resolve(
        source: &CredentialSource,
        slot: &SecretRef,
        field: &str,
        purpose: &str,
    ) -> Result<Option<BrokeredSecret>, Unavailable> {
        resolve_one(&*backend()?, source, slot, field, purpose)
    }

    /// Several fields of one slot from a single unseal, so every value belongs
    /// to the one generation returned. Each registers under `source_of(field)`
    /// before anything is returned. With `generation`, a slot at any other
    /// generation is [`SlotFields::Moved`] and nothing is registered.
    pub fn resolve_fields(
        slot: &SecretRef,
        fields: &[&str],
        generation: Option<u64>,
        source_of: &dyn Fn(&str) -> CredentialSource,
        purpose: &str,
    ) -> Result<SlotFields, Unavailable> {
        resolve_with(&*backend()?, slot, fields, generation, source_of, purpose)
    }

    fn put_with(
        backend: &dyn SecretBackend,
        source_of: &dyn Fn(&str) -> CredentialSource,
        write: SlotWrite,
        groups: &[&str],
    ) -> Result<SlotMeta, StoreError> {
        let declared = declared(write.kind);
        for name in write.value.field_names() {
            if let Some(value) = write.value.field(name) {
                register(
                    &source_of(name),
                    declared,
                    "secret store write",
                    value.to_string(),
                )
                .unwrap_or_else(Unregistered::logged);
            }
        }
        backend.put(write, groups)
    }

    fn resolve_one(
        backend: &dyn SecretBackend,
        source: &CredentialSource,
        slot: &SecretRef,
        field: &str,
        purpose: &str,
    ) -> Result<Option<BrokeredSecret>, Unavailable> {
        Ok(
            match resolve_with(backend, slot, &[field], None, &|_| source.clone(), purpose)? {
                SlotFields::Resolved { mut values, .. } => values.remove(field),
                SlotFields::Absent | SlotFields::Moved { .. } => None,
            },
        )
    }

    /// The one unseal-and-register path: every plaintext the store gives up
    /// passes through here.
    pub(super) fn resolve_with(
        backend: &dyn SecretBackend,
        slot: &SecretRef,
        fields: &[&str],
        generation: Option<u64>,
        source_of: &dyn Fn(&str) -> CredentialSource,
        purpose: &str,
    ) -> Result<SlotFields, Unavailable> {
        let Some(unsealed) = backend.unseal_slot(broker_key(), slot)? else {
            return Ok(SlotFields::Absent);
        };
        let held = unsealed.meta.generation;
        if generation.is_some_and(|wanted| wanted != held) {
            return Ok(SlotFields::Moved { generation: held });
        }
        let declared = declared(unsealed.meta.kind);
        let mut values = BTreeMap::new();
        for field in fields {
            let Some(value) = unsealed.value.field(field) else {
                continue;
            };
            let id = register(&source_of(field), declared, purpose, value.to_string())
                .unwrap_or_else(Unregistered::logged);
            values.insert(
                field.to_string(),
                BrokeredSecret::registered(value.to_string(), id),
            );
        }
        Ok(SlotFields::Resolved {
            generation: held,
            values,
        })
    }

    /// The broker as the provider-account resolver for the crates below
    /// `cairn-core`. Installed at startup by `security::secret_store::start`.
    pub struct BrokerAccountSecrets;

    impl cairn_models::accounts::AccountSecrets for BrokerAccountSecrets {
        fn resolve(
            &self,
            slot: &SecretRef,
            field: &str,
            provider: &str,
            account_id: &str,
            purpose: &str,
        ) -> Result<Option<BrokeredSecret>, Unavailable> {
            let source = CredentialSource::ModelBackend {
                provider: provider.to_string(),
                account_id: account_id.to_string(),
            };
            resolve(&source, slot, field, purpose)
        }

        fn put(
            &self,
            provider: &str,
            locator: Locator,
            label: String,
            value: SlotValue,
            provenance: Provenance,
        ) -> Result<SlotMeta, StoreError> {
            let source = CredentialSource::ModelBackend {
                provider: provider.to_string(),
                account_id: locator.owner.clone(),
            };
            let write = SlotWrite {
                locator,
                kind: SlotKind::Secret,
                label,
                provenance,
                audience: None,
                value,
            };
            put(&source, write, &[])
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
mod tests {
    use super::*;
    use crate::config::secrets::mock_keychain::install as use_mock_keychain;
    use crate::security::{registry, Sanitizer};

    fn authored(secrets: &[&str]) -> McpServerConfig {
        serde_json::from_value(serde_json::json!({ "secrets": secrets })).unwrap()
    }

    fn is_registered(id: &str) -> bool {
        registry()
            .metadata()
            .iter()
            .any(|entry| entry.id.as_str() == id)
    }

    #[test]
    fn unavailable_keychain_refuses_even_with_an_environment_value() {
        use_mock_keychain();
        let server = "broker-unavailable-env";
        let var = "CAIRN_TEST_UNAVAILABLE_KEYCHAIN_TOKEN";
        // SAFETY: this test alone owns this unique name, which is never removed.
        unsafe { std::env::set_var(var, "must-not-reach-the-server") };
        let service = format!("computer.cairn.mcp.{}", cairn_common::paths::env_str());
        let gate = crate::config::secrets::mock_keychain::block_reads(
            &service,
            &format!("{server}/{var}"),
        );
        let witnessed =
            std::thread::spawn(move || crate::config::secrets::has_witnessed_value(server, var));
        let settings_status = std::thread::spawn(move || mcp_secret_is_set(server, var));
        let provider_key = std::thread::spawn(move || web_provider_key(server, var, "test"));
        let mut config = authored(&[var]);
        config.env.insert(var.to_string(), format!("${{{var}}}"));
        match futures_util::FutureExt::now_or_never(mcp_server(
            server,
            &config,
            &HashMap::new(),
            "test",
        ))
        .expect("expansion without a slot completes at once")
        {
            Ok(_) => panic!("an unavailable keychain must not connect using the environment"),
            Err(error) => error,
        };
        assert!(witnessed
            .join()
            .unwrap()
            .unwrap_err()
            .contains("Keychain unavailable"));
        assert!(settings_status
            .join()
            .unwrap()
            .unwrap_err()
            .contains("Keychain unavailable"));
        assert!(
            matches!(provider_key.join().unwrap(), Err(cause) if cause.contains("Keychain unavailable"))
        );
        assert!(!is_registered(&format!("mcp-server:{server}:{var}")));
        gate.release();
    }

    #[test]
    fn cairn_mutation_invalidates_a_pending_resolution_before_it_can_fill_the_cache() {
        use_mock_keychain();
        let (server, var) = (
            "broker-pending-mutation",
            "CAIRN_TEST_PENDING_MUTATION_TOKEN",
        );
        crate::config::secrets::set_secret(server, var, "before-mutation-token").unwrap();
        let service = format!("computer.cairn.mcp.{}", cairn_common::paths::env_str());
        let gate = crate::config::secrets::mock_keychain::block_reads(
            &service,
            &format!("{server}/{var}"),
        );
        let caller = std::thread::spawn(move || {
            resolve_mcp_var(server, &authored(&[]), &HashMap::new(), var, "test")
        });
        assert!(gate.wait_for_reads(1, std::time::Duration::from_secs(5)));
        crate::config::secrets::set_secret(server, var, "after-mutation-token").unwrap();
        assert!(caller.join().unwrap().unwrap_err().contains("changed"));
        assert!(resolve_mcp_var(server, &authored(&[]), &HashMap::new(), var, "test").is_err());
        gate.release();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            if let Ok(value) = resolve_mcp_var(server, &authored(&[]), &HashMap::new(), var, "test")
            {
                assert_eq!(value.as_deref(), Some("after-mutation-token"));
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "invalidated backend did not recover"
            );
            std::thread::yield_now();
        }
    }

    #[test]
    fn mcp_value_cache_is_memory_only_expires_and_mutations_invalidate() {
        use_mock_keychain();
        let (server, var) = (
            "broker-cache-invalidation",
            "CAIRN_TEST_CACHE_INVALIDATION_TOKEN",
        );
        let config = authored(&[]);
        let resolve = || resolve_mcp_var(server, &config, &HashMap::new(), var, "test").unwrap();
        let secrets = crate::config::secrets::set_secret;
        secrets(server, var, "cache-first-token").unwrap();
        assert_eq!(resolve().as_deref(), Some("cache-first-token"));
        let service = format!("computer.cairn.mcp.{}", cairn_common::paths::env_str());
        // An external edit is invisible only until the process-local TTL.
        keyring::Entry::new(&service, &format!("{server}/{var}"))
            .unwrap()
            .set_password("external-second-token")
            .unwrap();
        assert_eq!(resolve().as_deref(), Some("cache-first-token"));
        {
            let mut cache = mcp_values().lock().unwrap();
            let entry = cache.values.get_mut(&(server.into(), var.into())).unwrap();
            assert!(entry.expires <= std::time::Instant::now() + MCP_VALUE_TTL);
            // Advance this entry past its deadline without a wall-clock sleep.
            entry.expires = std::time::Instant::now();
        }
        assert_eq!(resolve().as_deref(), Some("external-second-token"));
        secrets(server, var, "cairn-third-token").unwrap();
        assert_eq!(resolve().as_deref(), Some("cairn-third-token"));
        crate::config::secrets::delete_secret(server, var).unwrap();
        assert_eq!(resolve(), None);
        crate::config::secrets::set_config_value(server, var, "/opt/cache-test").unwrap();
        assert_eq!(resolve().as_deref(), Some("/opt/cache-test"));
        crate::config::secrets::delete_config_value(server, var).unwrap();
        assert_eq!(resolve(), None);
    }

    /// The gap CAIRN-3822 deliberately left open: an environment-resolved
    /// credential the config declares is now a scrub target.
    #[test]
    fn a_declared_environment_value_is_registered() {
        use_mock_keychain();
        let (server, var) = ("broker-declared-server", "CAIRN_TEST_DECLARED_TOKEN");
        let value = "env-Rt48Km19Zc03Qb";
        // SAFETY: a process-unique variable name, set once and never removed, so
        // no concurrent test observes a different value for it.
        unsafe { std::env::set_var(var, value) };

        let resolved = resolve_mcp_var(server, &authored(&[var]), &HashMap::new(), var, "test");
        assert_eq!(resolved.unwrap().as_deref(), Some(value));
        assert!(is_registered(&format!("mcp-server:{server}:{var}")));

        let mut sanitizer = Sanitizer::exact();
        assert!(!sanitizer
            .text(&format!("the server echoed {value}"))
            .contains(value));
    }

    /// And the reason that signal has to be declared rather than inferred: an
    /// undeclared environment value is ordinary configuration, and registering
    /// it would make every model-authored write mentioning it refused.
    #[test]
    fn an_undeclared_environment_value_resolves_without_being_registered() {
        use_mock_keychain();
        let (server, var) = ("broker-plain-server", "CAIRN_TEST_UNDECLARED_PATH");
        let value = "/Users/somebody/Documents";
        // SAFETY: as above.
        unsafe { std::env::set_var(var, value) };

        let resolved = resolve_mcp_var(server, &authored(&[]), &HashMap::new(), var, "test");
        assert_eq!(
            resolved.unwrap().as_deref(),
            Some(value),
            "expansion must still work"
        );
        assert!(
            !is_registered(&format!("mcp-server:{server}:{var}")),
            "an undeclared environment value must not become a process-global scrub target"
        );
    }

    /// A value the pack setup affordance stored is configuration, and stays
    /// configuration across the whole life of the thing it points at.
    ///
    /// This is the case that rules out inferring the distinction from the
    /// filesystem. Registration is process-lifetime and cannot be undone, so a
    /// single resolution taken while the file was absent would pin the user's
    /// install path as a scrub target for the rest of the process — refusing
    /// every model-authored write that mentions it — and it would never recover
    /// when the file came back. The declaration lives in the namespace the
    /// value was written to, so none of these moments differ.
    #[test]
    fn a_declared_configuration_value_is_never_registered_whatever_the_disk_says() {
        use_mock_keychain();
        let dir = tempfile::tempdir().unwrap();
        let executable = dir.path().join("matlab-mcp-server");
        let (server, var) = ("broker-path-server", "MATLAB_MCP_SERVER");
        let value = executable.to_string_lossy().to_string();
        let id = format!("mcp-server:{server}:{var}");
        crate::config::secrets::set_config_value(server, var, &value).unwrap();

        let resolve = || resolve_mcp_var(server, &authored(&[]), &HashMap::new(), var, "test");

        // Configured before the binary is installed — an ordinary order of
        // events, and the one that used to poison the value permanently.
        assert_eq!(resolve().unwrap().as_deref(), Some(value.as_str()));
        assert!(!is_registered(&id), "absent target: still not a credential");

        // Installed.
        std::fs::write(&executable, b"#!/bin/sh\n").unwrap();
        assert_eq!(resolve().unwrap().as_deref(), Some(value.as_str()));
        assert!(
            !is_registered(&id),
            "present target: still not a credential"
        );

        // Gone mid-upgrade, then back.
        std::fs::remove_file(&executable).unwrap();
        assert_eq!(resolve().unwrap().as_deref(), Some(value.as_str()));
        assert!(
            !is_registered(&id),
            "vanished target: still not a credential"
        );
        std::fs::write(&executable, b"#!/bin/sh\n").unwrap();
        assert_eq!(resolve().unwrap().as_deref(), Some(value.as_str()));
        assert!(
            !is_registered(&id),
            "restored target: still not a credential"
        );
    }

    /// The other half of that invariant: a value in the ordinary secret store
    /// is protected whatever its bytes look like. A token that happens to name
    /// a real file, or a credential that is literally a path, is still a
    /// credential — the user put it in the secret field, and nothing about the
    /// value gets to overrule that.
    #[test]
    fn a_stored_secret_is_protected_even_when_it_looks_like_a_path() {
        use_mock_keychain();
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("looks-like-config");
        std::fs::write(&file, b"x").unwrap();
        let (server, var) = ("broker-pathy-secret-server", "PATHY_TOKEN");
        let value = file.to_string_lossy().to_string();
        crate::config::secrets::set_secret(server, var, &value).unwrap();

        resolve_mcp_var(server, &authored(&[]), &HashMap::new(), var, "test").unwrap();
        assert!(
            is_registered(&format!("mcp-server:{server}:{var}")),
            "the secret store's declaration must never be second-guessed"
        );
    }

    /// The secret namespace is read first, so a leftover credential can never
    /// be silently downgraded by a later configuration write under the same
    /// name. (`store_pack_mcp_value` clears the other side on write; this is
    /// the belt to that suspenders.)
    #[test]
    fn a_secret_wins_over_a_configuration_value_of_the_same_name() {
        use_mock_keychain();
        let (server, var) = ("broker-both-server", "CONTESTED");
        crate::config::secrets::set_secret(server, var, "secret-Zx91Qw82Lm").unwrap();
        crate::config::secrets::set_config_value(server, var, "/opt/thing").unwrap();

        let resolved = resolve_mcp_var(server, &authored(&[]), &HashMap::new(), var, "test");
        assert_eq!(resolved.unwrap().as_deref(), Some("secret-Zx91Qw82Lm"));
        assert!(is_registered(&format!("mcp-server:{server}:{var}")));
    }

    /// The stored value, an override, then the stored value again from the
    /// cache all register under one id. Every one of them was handed to a
    /// server that may echo it later, so none may stop being scrubbed when a
    /// different value registers under the same id.
    #[test]
    fn an_override_and_a_cache_hit_keep_every_resolved_value_scrubbed() {
        use_mock_keychain();
        let (server, var) = ("broker-rotation-server", "ROTATION_TOKEN");
        let stored = "stored-Rq83Lx27Vb";
        let typed = "typed-Mw46Tz19Kc";
        crate::config::secrets::set_secret(server, var, stored).unwrap();
        let overrides = HashMap::from([(var.to_string(), typed.to_string())]);
        let resolve = |overrides: &HashMap<String, String>| {
            resolve_mcp_var(server, &authored(&[]), overrides, var, "test")
                .unwrap()
                .unwrap()
        };

        assert_eq!(resolve(&HashMap::new()), stored);
        assert_eq!(resolve(&overrides), typed);
        assert_eq!(resolve(&HashMap::new()), stored);

        let mut sanitizer = Sanitizer::exact();
        let late_echo = format!("late echo: {stored} and {typed}");
        let echoed = sanitizer.text(&late_echo);
        assert!(!echoed.contains(stored), "stored value leaked: {echoed}");
        assert!(!echoed.contains(typed), "override value leaked: {echoed}");
    }

    /// A pack credential is registered before it is returned, and blank means
    /// unset rather than an empty key in a header.
    #[test]
    fn a_pack_credential_is_scrubbed_before_use_and_blank_is_unset() {
        use_mock_keychain();
        let (pack, credential, var) = ("broker-pack", "api-key", "BROKER_PACK_KEY");
        let key = crate::config::secrets::pack_credential_key(pack, credential);
        assert_eq!(key, "pack:broker-pack/api-key");
        assert!(pack_credential(pack, credential, var, "test")
            .unwrap()
            .is_none());

        crate::config::secrets::set_secret(&key, var, "   ").unwrap();
        assert!(pack_credential(pack, credential, var, "test")
            .unwrap()
            .is_none());

        let value = "pk-Qe71Ws38Ux";
        crate::config::secrets::set_secret(&key, var, value).unwrap();
        let resolved = pack_credential(pack, credential, var, "test")
            .unwrap()
            .unwrap();
        assert_eq!(resolved.expose(), value);
        let echo = format!("provider said: bad key {value}");
        let mut sanitizer = Sanitizer::exact();
        let scrubbed = sanitizer.text(&echo);
        assert!(!scrubbed.contains(value), "{scrubbed}");
    }

    /// A pack OAuth token is registered for scrubbing the moment it is read,
    /// before any provider can echo it back.
    #[tokio::test]
    async fn a_pack_oauth_token_is_scrubbed_before_use() {
        use_mock_keychain();
        let (pack, credential) = ("broker-oauth-pack", "login");
        assert!(pack_oauth_token(pack, credential, "test")
            .await
            .unwrap()
            .is_none());
        let token = "oa-Ty62Nb17Kc";
        crate::security::mcp_oauth::store::save(
            &crate::web_providers::oauth::account(pack, credential),
            &crate::security::mcp_oauth::store::StoredAuth {
                issuer: None,
                resource: String::new(),
                authorization_endpoint: "https://login.test/a".into(),
                token_endpoint: "https://login.test/t".into(),
                registration_endpoint: None,
                revocation_endpoint: None,
                client_id: "c".into(),
                client_secret: None,
                access_token: token.into(),
                refresh_token: None,
                expires_at: None,
                scopes: Vec::new(),
                needs_scopes: Vec::new(),
                rejected_at: None,
            },
        )
        .unwrap();
        let resolved = pack_oauth_token(pack, credential, "test")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resolved.expose(), token);
        assert!(is_registered("pack-oauth:broker-oauth-pack/login"));
        let mut sanitizer = Sanitizer::exact();
        let echo = format!("Authorization: Bearer {token}");
        let scrubbed = sanitizer.text(&echo);
        assert!(!scrubbed.contains(token), "{scrubbed}");
    }

    /// The legacy account is emptied once the pack account holds the value, and
    /// a value already in the pack account is never overwritten.
    #[test]
    fn a_legacy_provider_key_moves_once_and_never_overwrites() {
        use_mock_keychain();
        let (owner, var) = ("broker-legacy", "BROKER_LEGACY_KEY");
        let target = crate::config::secrets::pack_credential_key(owner, "api-key");
        assert_eq!(
            adopt_legacy_key(owner, owner, "api-key", var).unwrap(),
            LegacyKeyAdoption::Absent
        );
        crate::config::secrets::set_secret(owner, var, "old-Ka82").unwrap();
        assert_eq!(
            adopt_legacy_key(owner, owner, "api-key", var).unwrap(),
            LegacyKeyAdoption::Moved
        );
        assert!(!crate::config::secrets::has_secret(owner, var).unwrap());
        assert!(crate::config::secrets::has_secret(&target, var).unwrap());

        crate::config::secrets::set_secret(owner, var, "stale-Zp19").unwrap();
        assert_eq!(
            adopt_legacy_key(owner, owner, "api-key", var).unwrap(),
            LegacyKeyAdoption::Superseded
        );
        assert!(!crate::config::secrets::has_secret(owner, var).unwrap());
        let kept = pack_credential(owner, "api-key", var, "test")
            .unwrap()
            .unwrap();
        assert_eq!(kept.expose(), "old-Ka82");
    }

    /// The scope names the server the credential actually belongs to, so an
    /// audit record cannot attribute one server's token to another.
    #[test]
    fn the_scope_names_the_resolved_target() {
        let source = CredentialSource::McpVar {
            credential_key: "linear".into(),
            var: "API_KEY".into(),
        };
        assert!(
            source.scope().shorthand().contains("linear"),
            "{}",
            source.scope().shorthand()
        );
    }

    /// Each producer gets its own registry identity, so a detection report can
    /// say which credential leaked. Two producers sharing an id would make one
    /// registration silently replace the other's stored forms.
    #[test]
    fn every_credential_source_has_its_own_identity() {
        let sources = [
            CredentialSource::WebProvider {
                provider: "tavily".into(),
                var: "TAVILY_API_KEY".into(),
            },
            CredentialSource::PackCredential {
                pack: "tavily".into(),
                credential: "api-key".into(),
                var: "TAVILY_API_KEY".into(),
            },
            CredentialSource::GitHubApp { app_id: 42 },
            CredentialSource::GitHubInstallation {
                installation_id: 42,
            },
            CredentialSource::ModelBackend {
                provider: "anthropic".into(),
                account_id: "someone@example.com".into(),
            },
            CredentialSource::AccountDevice,
        ];
        let ids: std::collections::HashSet<_> = sources
            .iter()
            .map(|source| source.secret_id().as_str().to_string())
            .collect();
        assert_eq!(
            ids.len(),
            sources.len(),
            "credential sources must not share a registry identity: {ids:?}"
        );
    }

    mod github_operations {
        use super::*;
        use crate::security::lease::LeaseAudience;
        use crate::services::testing::MockHttpClient;
        use crate::services::HttpResponse;

        const TEST_KEY: &str = include_str!("../../tests/fixtures/test_rsa_key.pem");

        /// Assert that nothing addressed outside `https://api.github.com`
        /// carried a credential.
        ///
        /// The shared assertion for every redirect test below, because the
        /// property under test is always the same one: a request that did not
        /// pass the audience check must not be an authenticated request.
        fn assert_no_credential_left_github(http: &MockHttpClient) {
            for request in http.requests() {
                if request.url.starts_with("https://api.github.com") {
                    continue;
                }
                assert!(
                    !request.is_authenticated(),
                    "a credential was sent to {} — {:?}",
                    request.url,
                    request.authorization(),
                );
            }
        }

        /// The signed JWT is leased, and the lease is a scrub target — so an
        /// app signature echoed back by a provider does not reach observed
        /// output. Signing inside the broker is what keeps the RSA key from
        /// ever being the thing a caller holds.
        #[test]
        fn a_signed_app_jwt_is_leased_and_scrubbed() {
            let app = github::app_authority_from_key(918_273, TEST_KEY).unwrap();
            assert_eq!(app.app_id(), 918_273);

            let lease = crate::security::lease::leases()
                .live(
                    &CredentialSource::GitHubApp { app_id: 918_273 },
                    &LeaseAudience::https("api.github.com"),
                    chrono::Utc::now().timestamp(),
                )
                .expect("the signature is leased");
            let jwt = {
                let presented = lease
                    .present(&LeaseAudience::https("api.github.com"))
                    .expect("a fresh signature is presentable");
                presented.expose().to_string()
            };

            let mut sanitizer = crate::security::Sanitizer::exact();
            assert!(!sanitizer.text(&format!("echoed {jwt}")).contains(&jwt));
        }

        /// A redirect that leaves GitHub is followed *without* the credential.
        ///
        /// This is the workflow-log shape, and the reason the redirect handling
        /// exists at all: GitHub answers `/logs` with a redirect to blob
        /// storage that carries its own signed token. Before the transport
        /// stopped following redirects, this hop was taken by reqwest with
        /// whatever headers it had been handed, and whether the installation
        /// bearer went along was decided by a dependency's heuristic rather
        /// than by anything in this repository.
        #[tokio::test]
        async fn a_redirect_off_github_is_followed_without_the_credential() {
            let http = MockHttpClient::new()
                .respond_to(
                    "api.github.com/repos/o/r/actions/runs/7/logs",
                    HttpResponse::redirect(
                        302,
                        "https://productionresultssa.blob.core.windows.net/actions/7?sig=signed",
                    ),
                )
                .respond_to(
                    "blob.core.windows.net",
                    HttpResponse::new(200, b"log bytes".to_vec()),
                );

            let app = github::app_authority_from_key(515_151, TEST_KEY).unwrap();
            let response = app
                .get(
                    &http,
                    "https://api.github.com/repos/o/r/actions/runs/7/logs",
                )
                .await
                .expect("the redirect is followed to storage");

            // The redirect was followed, so the caller still gets its logs.
            assert_eq!(response.status, 200);
            assert_eq!(response.body, b"log bytes");

            let requests = http.requests();
            assert_eq!(requests.len(), 2, "one hop to GitHub, one to storage");
            assert!(
                requests[0].is_authenticated(),
                "the request to GitHub authenticates"
            );
            assert!(
                !requests[1].is_authenticated(),
                "the request to storage must carry no credential"
            );
            assert_no_credential_left_github(&http);
        }

        /// A redirect target's signed query never reaches observed output.
        ///
        /// The second half of the redirect problem, and the subtler half. The
        /// bearer is not the only credential in play once a hop leaves GitHub:
        /// the *target itself* carries one, because storage providers sign a
        /// URL's query and that signature is the entire authorization for the
        /// object. Dropping the `Authorization` header and then printing the
        /// URL would trade one credential for another.
        ///
        /// The chain here redirects to itself so the hop limit is exhausted,
        /// which is the path that formats the current destination into an
        /// error. The sentinel must appear in neither that error nor the
        /// `Debug` of the response that carried it — `{:?}` on a response is at
        /// least as likely a route into a log as a hand-written message.
        #[tokio::test]
        async fn a_redirect_targets_signature_never_reaches_an_error() {
            const SENTINEL: &str = "s1gnatur3-that-must-not-appear";

            let signed = format!("https://storage.example.com/actions/7?sig={SENTINEL}");
            let http = MockHttpClient::new()
                .respond_to(
                    "api.github.com/repos/o/r/actions/runs/7/logs",
                    HttpResponse::redirect(302, &signed),
                )
                // Storage redirects to itself, so the loop runs out of hops
                // while its destination is the signed URL.
                .respond_to("storage.example.com", HttpResponse::redirect(302, &signed));

            let app = github::app_authority_from_key(515_155, TEST_KEY).unwrap();
            let Err(error) = app
                .get(
                    &http,
                    "https://api.github.com/repos/o/r/actions/runs/7/logs",
                )
                .await
            else {
                panic!("an endless redirect chain must not resolve");
            };

            assert!(
                !error.contains(SENTINEL),
                "a signed redirect target reached an error: {error}"
            );
            assert!(
                error.contains("storage.example.com"),
                "the host is still named, so the error says where: {error}"
            );

            // The same value must not escape through the response it arrived
            // on, which is why `RedirectTarget` overrides `Debug` rather than
            // deriving it.
            let carrier = format!("{:?}", HttpResponse::redirect(302, &signed));
            assert!(
                !carrier.contains(SENTINEL),
                "a signed redirect target reached a Debug rendering: {carrier}"
            );

            assert_no_credential_left_github(&http);
        }

        /// A same-host downgrade to plain `http` is refused.
        ///
        /// The case a library's own header-stripping misses: the usual test for
        /// "is this redirect cross-origin" compares host and port, and a
        /// downgrade changes neither, so the bearer would have gone out in
        /// cleartext to the same host it was minted for.
        #[tokio::test]
        async fn a_redirect_downgrading_to_plain_http_is_refused() {
            let http = MockHttpClient::new().respond_to(
                "https://api.github.com/app/installations",
                HttpResponse::redirect(302, "http://api.github.com/app/installations"),
            );

            let app = github::app_authority_from_key(515_152, TEST_KEY).unwrap();
            let Err(_) = app
                .get(&http, "https://api.github.com/app/installations")
                .await
            else {
                panic!("a downgrade to cleartext must not be followed");
            };

            let requests = http.requests();
            assert_eq!(requests.len(), 1, "the downgraded hop is never sent");
            assert!(
                requests
                    .iter()
                    .all(|request| !request.url.starts_with("http:")),
                "nothing was sent over cleartext"
            );
            assert_no_credential_left_github(&http);
        }

        /// A redirect that stays on GitHub over HTTPS is revalidated and
        /// followed with the credential, so a renamed repository still
        /// resolves. Refusing every redirect would be safe and would also
        /// silently break this.
        #[tokio::test]
        async fn a_redirect_within_github_is_revalidated_and_followed() {
            let http = MockHttpClient::new()
                .respond_to(
                    "/repos/old/name",
                    HttpResponse::redirect(301, "https://api.github.com/repos/new/name"),
                )
                .respond_to(
                    "/repos/new/name",
                    HttpResponse::new(200, br#"{"full_name":"new/name"}"#.to_vec()),
                );

            let app = github::app_authority_from_key(515_153, TEST_KEY).unwrap();
            let response = app
                .get(&http, "https://api.github.com/repos/old/name")
                .await
                .expect("a rename still resolves");
            assert_eq!(response.status, 200);

            let requests = http.requests();
            assert_eq!(requests.len(), 2);
            assert_eq!(requests[1].url, "https://api.github.com/repos/new/name");
            assert!(
                requests[1].is_authenticated(),
                "a hop that passed the audience check again may authenticate"
            );
        }

        /// A redirected write is refused rather than replayed or quietly
        /// degraded to a GET.
        #[tokio::test]
        async fn a_redirect_on_a_write_is_refused() {
            let http = MockHttpClient::new().respond_to(
                "/app/hook/config",
                HttpResponse::redirect(307, "https://api.github.com/elsewhere"),
            );

            let app = github::app_authority_from_key(515_154, TEST_KEY).unwrap();
            let Err(_) = app
                .patch(
                    &http,
                    "https://api.github.com/app/hook/config",
                    serde_json::json!({"url": "https://example.com"}),
                )
                .await
            else {
                panic!("a mutation must not be replayed at a redirect target");
            };
            assert_eq!(http.requests().len(), 1, "the redirect is not followed");
        }

        /// The audience check has to be a real check, which means the host it
        /// compares against comes from the request being sent rather than from
        /// a constant the same module supplies. A request addressed anywhere
        /// but GitHub is refused *before* it goes out, and the mock transport
        /// proves the refusal happened first by never being called.
        #[tokio::test]
        async fn an_authority_refuses_a_request_addressed_elsewhere() {
            let app = github::app_authority_from_key(424_242, TEST_KEY).unwrap();
            let http = MockHttpClient::new();

            let Err(error) = app
                .get(&http, "https://attacker.example.com/app/installations")
                .await
            else {
                panic!("a GitHub credential must not be sent to another host");
            };
            assert!(error.contains("unusable"), "{error}");
            assert!(
                !error.contains("Bearer"),
                "the refusal must not carry the credential: {error}"
            );
        }

        /// A GitHub URL over plain `http` would put the bearer on the wire in
        /// cleartext. Refused for the same reason and in the same place.
        #[tokio::test]
        async fn an_authority_refuses_to_authenticate_over_plain_http() {
            use crate::services::testing::MockHttpClient;

            let app = github::app_authority_from_key(424_243, TEST_KEY).unwrap();
            let http = MockHttpClient::new();

            let Err(error) = app
                .get(&http, "http://api.github.com/app/installations")
                .await
            else {
                panic!("a GitHub credential must not be sent in cleartext");
            };
            assert!(error.contains("refusing to send"), "{error}");
        }

        /// An invalid key fails at the signing step, inside the broker, rather
        /// than travelling to a call site as a `String` that fails later.
        #[test]
        fn an_unusable_signing_key_fails_in_the_broker() {
            let Err(_) = github::app_authority_from_key(1, "not a pem") else {
                panic!("an unusable signing key must not yield an authority");
            };
        }

        /// What "remove this installation" has to mean inside the process:
        /// a token minted earlier stops working, not just the stored key.
        #[test]
        fn revoking_an_installation_stops_a_token_already_minted() {
            let installation_id = 5_150;
            let source = CredentialSource::GitHubInstallation { installation_id };
            let audience = LeaseAudience::https("api.github.com");
            let token = crate::security::lease::leases().issue(
                crate::security::lease::LeaseTerms {
                    source: &source,
                    audience: audience.clone(),
                    expires_at: chrono::Utc::now().timestamp() + 3600,
                    purpose: "revocation test",
                },
                "ghs-Rv71Dm35Kp09Ez".to_string(),
            );
            assert!(token.present(&audience).is_ok());

            assert_eq!(github::revoke_installation(installation_id), 1);
            assert!(
                token.present(&audience).is_err(),
                "a token already handed out must stop working when its installation is removed"
            );
        }
    }

    /// Compile-time proof that a brokered credential cannot be formatted,
    /// serialized, or cloned into an un-zeroized copy. Mirrors the probes on
    /// `SecretMaterial`; see `security::secret` for how they work.
    mod no_leaking_impls {
        macro_rules! absence_probe {
            ($module:ident, $target:ty, $bound:path, $test:ident, $message:literal) => {
                mod $module {
                    use std::marker::PhantomData;

                    pub struct Probe<T>(PhantomData<T>);

                    pub trait Absent {
                        fn implements() -> bool {
                            false
                        }
                    }
                    impl<T> Absent for Probe<T> {}

                    impl<T: $bound> Probe<T> {
                        fn implements() -> bool {
                            true
                        }
                    }

                    #[test]
                    fn $test() {
                        assert!(!Probe::<$target>::implements(), $message);
                        assert!(Probe::<String>::implements(), "probe is inert");
                    }
                }
            };
        }

        absence_probe!(
            secret_debug,
            crate::security::BrokeredSecret,
            std::fmt::Debug,
            brokered_secret_has_no_debug,
            "BrokeredSecret must not be formattable"
        );
        absence_probe!(
            secret_serialize,
            crate::security::BrokeredSecret,
            serde::Serialize,
            brokered_secret_has_no_serde,
            "BrokeredSecret must not be serializable"
        );
        absence_probe!(
            secret_clone,
            crate::security::BrokeredSecret,
            Clone,
            brokered_secret_cannot_be_cloned,
            "BrokeredSecret must not be cloneable into an un-zeroized copy"
        );
        absence_probe!(
            config_debug,
            crate::security::broker::BrokeredMcpConfig,
            std::fmt::Debug,
            brokered_config_has_no_debug,
            "an expanded MCP config must not be formattable"
        );
        absence_probe!(
            config_serialize,
            crate::security::broker::BrokeredMcpConfig,
            serde::Serialize,
            brokered_config_has_no_serde,
            "an expanded MCP config must not be serializable into a durable row"
        );
        absence_probe!(
            config_clone,
            crate::security::broker::BrokeredMcpConfig,
            Clone,
            brokered_config_cannot_be_cloned,
            "an expanded MCP config must not be cloneable into a persisted struct"
        );
    }
}
