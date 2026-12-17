//! Served-API client keys, and the principal and remote grants a key stands
//! for.
//!
//! A key authenticates a client record; it is not the client (tenet 1334). The
//! record's immutable id names the client's `External` principal, its name is
//! an alias for people, and the key is kept only as `hex(sha256(trimmed key))`,
//! bgllm's scheme, so a key imported by hash keeps working unchanged. Local
//! models need only a live key. A remote provider needs a standing grant on
//! that provider's account bound to the client's principal.
//!
//! Revoking a client is the operator's alone ([`revoke_as_operator`]): it cuts
//! the client off and revokes the grants it holds, which is undoing the
//! operator's decision for another principal. No write over the agent
//! callback can prove it comes from the operator, so the operator's door is
//! the `revoke_served_api_client` invoke behind [`OPERATOR_CLIENT_SURFACE`].

use std::collections::HashMap;
use std::sync::Arc;

use cairn_common::authorization::{
    AuthorityAction, AuthorityAudience, AuthorityConstraintSet, AuthorityGrant, AuthorityLifetime,
    AuthorityLifetimeKind, AuthorityMutation, AuthorityPlace, AuthorityPrincipal,
    AuthorityProvenance, AuthorityRequest, AuthorityScope,
};
use cairn_common::identity::{
    Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, CredentialRef,
    PrincipalRef, VerificationMethod, VerificationRecord, VerificationStatus, VerificationStrength,
};
use cairn_db::storage::served_api::{self as store, ServedApiClient};
use sha2::{Digest, Sha256};

use crate::authorization::{self, WORKSPACE_ID};
use cairn_core_base::storage::LocalDb;

/// The principal provider and verification issuer every served-API client
/// carries.
pub const API_ISSUER: &str = "cairn-api";
/// The address service the models API appears through.
pub const MODELS_SERVICE: &str = "models";
/// The address service Cairn's MCP surface appears through: `/mcp`,
/// `/api/mcp`, and the CLI and SDKs that post to it.
pub const MCP_SERVICE: &str = "mcp";
/// The prefix of a key Cairn mints.
pub const KEY_PREFIX: &str = "cak-";
/// Where the operator lists and revokes served-API clients. Named once so the
/// refusal, the affordance and the page cannot drift apart.
pub const OPERATOR_CLIENT_SURFACE: &str =
    "Settings → Grants → API clients in the Cairn desktop app";

fn now_secs() -> i64 {
    chrono::Utc::now().timestamp()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The stored form of a key: lowercase hex SHA-256 of the trimmed key.
pub fn key_hash(key: &str) -> String {
    hex(&Sha256::digest(key.trim().as_bytes()))
}

/// A hash as an import supplies it, lowercased, or why it is not one.
pub fn imported_hash(hash: &str) -> Result<String, String> {
    let hash = hash.trim().to_ascii_lowercase();
    if hash.len() == 64 && hash.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        Ok(hash)
    } else {
        Err("keyHash must be a hex SHA-256 digest (64 hex characters)".into())
    }
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .fold(0u8, |difference, (l, r)| difference | (l ^ r))
            == 0
}

fn new_client_id() -> String {
    format!("cli_{}", hex(&rand::random::<[u8; 8]>()))
}

pub fn validate_name(name: &str) -> Result<String, String> {
    let name = name.trim();
    if name.is_empty() || name.len() > 64 {
        return Err("a client name is 1 to 64 characters".into());
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    {
        return Err(format!(
            "client name {name:?} may use only letters, digits, '-', '_' and '.'"
        ));
    }
    Ok(name.to_string())
}

/// The client's principal: stable ids only, never its name.
pub fn principal(client: &ServedApiClient) -> PrincipalRef {
    PrincipalRef::External {
        provider: API_ISSUER.to_string(),
        namespace: client.workspace_id.clone(),
        id: client.id.clone(),
    }
}

/// How the client appeared on one request: its principal, through `service`
/// ([`MODELS_SERVICE`] or [`MCP_SERVICE`]), verified by its own credential.
/// The credential ref names the record, never the key or its hash.
pub fn appearance(
    client: &ServedApiClient,
    service: &str,
    at: i64,
) -> Result<AppearanceSnapshot, String> {
    let verification = VerificationRecord::new(
        VerificationMethod::ApiClientCredential,
        VerificationStatus::Verified,
        Some(API_ISSUER.to_string()),
        Some(client.id.clone()),
        None,
        Some(
            CredentialRef::new(format!("served-api-client:{}", client.id))
                .map_err(|error| error.to_string())?,
        ),
        VerificationStrength::new("client-key").map_err(|error| error.to_string())?,
        at,
        Vec::new(),
    )
    .map_err(|error| error.to_string())?;
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::ServedApi,
        Address::ServedApi {
            service: service.to_string(),
        },
        verification,
        at,
        None,
    )
    .map_err(|error| error.to_string())?;
    AppearanceSnapshot::new(principal(client), evidence, Vec::new(), None)
        .map_err(|error| error.to_string())
}

/// The live client a presented key belongs to, read afresh on every call so a
/// revoke takes effect on the next one. The row is found by the hash's UNIQUE
/// index and its stored hash compared again in constant time.
pub async fn authenticate(
    db: &LocalDb,
    presented: &str,
) -> Result<Option<ServedApiClient>, String> {
    let presented = presented.trim();
    if presented.is_empty() {
        return Ok(None);
    }
    let hash = key_hash(presented);
    let found = store::find_served_api_client_by_hash(db, WORKSPACE_ID, &hash)
        .await
        .map_err(|error| format!("could not read served-API clients: {error}"))?;
    Ok(found.filter(|client| {
        constant_time_eq(client.key_hash.as_bytes(), hash.as_bytes()) && client.revoked_at.is_none()
    }))
}

pub async fn list(db: &LocalDb) -> Result<Vec<ServedApiClient>, String> {
    store::list_served_api_clients(db, WORKSPACE_ID)
        .await
        .map_err(|error| format!("could not read served-API clients: {error}"))
}

pub async fn find(db: &LocalDb, id: &str) -> Result<Option<ServedApiClient>, String> {
    Ok(list(db).await?.into_iter().find(|client| client.id == id))
}

fn insert_error(error: impl std::fmt::Display) -> String {
    let text = error.to_string();
    if text.contains("UNIQUE") || text.contains("unique") {
        "that key is already registered, or a live key already has that client name".into()
    } else {
        format!("could not record the client: {text}")
    }
}

/// Record a new client named `name` with a fresh key. The key is returned once
/// and never stored. Doors mint through [`mint_client`], which also hides the
/// key from transcripts and grants what the client was minted with.
pub async fn mint(db: &LocalDb, name: &str) -> Result<(ServedApiClient, String), String> {
    let name = validate_name(name)?;
    let key = format!("{KEY_PREFIX}{}", hex(&rand::random::<[u8; 24]>()));
    let client = ServedApiClient {
        id: new_client_id(),
        workspace_id: WORKSPACE_ID.to_string(),
        name,
        key_hash: key_hash(&key),
        key_hint: Some(key[key.len() - 4..].to_string()),
        source: "minted".to_string(),
        created_at: now_secs(),
        revoked_at: None,
        revoked_by: None,
    };
    store::insert_served_api_clients(db, vec![client.clone()])
        .await
        .map_err(insert_error)?;
    Ok((client, key))
}

/// The workspace's OpenRouter account, which a client's remote use spends.
pub fn remote_account(orch: &crate::orchestrator::Orchestrator) -> Result<String, String> {
    crate::backends::openrouter::openrouter_api_account(orch)
        .map(|(account, _)| account)
        .ok_or_else(|| "remote use spends the workspace's OpenRouter account, and none is configured; add one at cairn://models/accounts first".to_string())
}

/// Mint a client with what it may do beyond Cairn's own models: remote use
/// of `remote_account` (the workspace's OpenRouter account) and the
/// correspondent profile. Every door that mints calls this. The key is
/// registered with the scrubber, so no transcript or streamed reply ever
/// carries it, and is returned once; Cairn keeps only its hash.
pub async fn mint_client(
    db: &LocalDb,
    name: &str,
    remote_account: Option<&str>,
    correspond: bool,
    provenance: AuthorityProvenance,
) -> Result<(ServedApiClient, String), String> {
    let (client, key) = mint(db, name).await?;
    crate::security::broker::backend::register_injected(API_ISSUER, &client.id, &key);
    if let Some(account) = remote_account {
        grant_remote(
            db,
            &client,
            super::REMOTE_PROVIDER,
            account,
            provenance.clone(),
        )
        .await?;
    }
    if correspond {
        grant_correspondence(db, &client, provenance).await?;
    }
    Ok((client, key))
}

/// A client the operator minted at [`OPERATOR_CLIENT_SURFACE`], with its key,
/// which the page shows once.
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MintedClient {
    pub client: ClientSummary,
    pub key: String,
}

/// The operator's mint from [`OPERATOR_CLIENT_SURFACE`]. Minting there is the
/// operator's own decision, so it asks nobody, and the key goes back to the
/// page rather than to a key file. `operator` is the label the runner derived
/// from the verified invoke identity.
pub async fn mint_as_operator(
    orch: &crate::orchestrator::Orchestrator,
    name: &str,
    remote: bool,
    operator: &str,
) -> Result<MintedClient, String> {
    let account = remote.then(|| remote_account(orch)).transpose()?;
    let db = &orch.db.local;
    let (client, key) = mint_client(
        db,
        name,
        account.as_deref(),
        false,
        AuthorityProvenance {
            issuer: "operator_served_api".to_string(),
            decision_actor: None,
            appearance_snapshot: None,
            approver: None,
            request_uri: None,
            node_uri: None,
            rationale: Some(format!("minted by {operator} at {OPERATOR_CLIENT_SURFACE}")),
            delegated_from: Vec::new(),
        },
    )
    .await?;
    let last = last_requests(db).await?;
    Ok(MintedClient {
        client: summary(db, &client, &last).await?,
        key,
    })
}

/// Where a minted key is handed to the operator: an owner-only file under the
/// config directory, `served-api/keys/<client id>.key`.
///
/// Not the write's result: the key is registered with the scrubber, which
/// redacts it in every transcript and streamed reply, so a key returned there
/// would reach only the model. The file is the operator's to read, hand to
/// the client, and delete.
pub fn write_key_file(
    config_dir: &std::path::Path,
    client: &ServedApiClient,
    key: &str,
) -> Result<std::path::PathBuf, String> {
    use std::io::Write as _;
    let dir = config_dir.join("served-api").join("keys");
    std::fs::create_dir_all(&dir).map_err(|error| format!("create {}: {error}", dir.display()))?;
    let path = dir.join(format!("{}.key", client.id));
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(0o600);
    }
    let mut file = options
        .open(&path)
        .map_err(|error| format!("create {}: {error}", path.display()))?;
    writeln!(file, "{key}").map_err(|error| format!("write {}: {error}", path.display()))?;
    Ok(path)
}

/// One client to import by its key's hash.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportedKey {
    pub name: String,
    pub key_hash: String,
}

/// Import clients by key hash, all or none. `origin` names where the keys
/// were issued (`bgllm`).
/// Each imported key's validated name and hash, in order: refused when the
/// import names no key, a name or hash is malformed, or one key appears twice.
pub fn validate_import<'k>(
    keys: impl IntoIterator<Item = &'k ImportedKey>,
) -> Result<Vec<(String, String)>, String> {
    let mut validated: Vec<(String, String)> = Vec::new();
    for key in keys {
        let name = validate_name(&key.name)?;
        let hash = imported_hash(&key.key_hash).map_err(|error| format!("{name}: {error}"))?;
        if validated
            .iter()
            .any(|(seen_name, seen_hash)| *seen_hash == hash || *seen_name == name)
        {
            return Err(format!("{name} appears twice in the import"));
        }
        validated.push((name, hash));
    }
    if validated.is_empty() {
        return Err("import names no key".into());
    }
    Ok(validated)
}

pub async fn import(
    db: &LocalDb,
    origin: &str,
    keys: Vec<ImportedKey>,
) -> Result<Vec<ServedApiClient>, String> {
    let mut clients = Vec::new();
    for (name, hash) in validate_import(&keys)? {
        clients.push(ServedApiClient {
            id: new_client_id(),
            workspace_id: WORKSPACE_ID.to_string(),
            name,
            key_hash: hash,
            key_hint: None,
            source: format!("imported:{origin}"),
            created_at: now_secs(),
            revoked_at: None,
            revoked_by: None,
        });
    }
    store::insert_served_api_clients(db, clients.clone())
        .await
        .map_err(insert_error)?;
    Ok(clients)
}

/// Revoke `client`'s key and every remote grant bound to it, recording `by`.
/// The key's revoke is conditional on the client being live, and the grants
/// are revoked only by the call that won it, so of two racing revokes one
/// revokes and the other is told `false` having changed nothing.
pub async fn revoke(db: &LocalDb, client: &ServedApiClient, by: &str) -> Result<bool, String> {
    let revoked = store::revoke_served_api_client(db, &client.id, now_secs(), by)
        .await
        .map_err(|error| format!("could not revoke the client: {error}"))?;
    if !revoked {
        return Ok(false);
    }
    for grant in standing_grants(db, client).await? {
        authorization::revoke_grant(db, &grant.id, Some(by)).await?;
    }
    Ok(true)
}

/// One client as the operator's [`OPERATOR_CLIENT_SURFACE`] lists it. A key
/// hash is never part of it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ClientSummary {
    pub id: String,
    pub name: String,
    /// `minted`, or `imported:<origin>`.
    pub source: String,
    /// The last four characters of a key Cairn minted.
    pub key_hint: Option<String>,
    pub created_at: i64,
    pub revoked_at: Option<i64>,
    pub revoked_by: Option<String>,
    /// The scope of each live grant that lets the client use a remote
    /// provider; empty when it is local-only.
    pub remote: Vec<String>,
    /// Whether it holds the correspondent profile: read rendered resources,
    /// watch, and post messages over Cairn's MCP surface.
    pub correspond: bool,
    /// The scope of every live grant bound to it.
    pub grants: Vec<String>,
    /// Epoch seconds of its last request through the served API.
    pub last_request_at: Option<i64>,
}

/// Each client's last request, epoch seconds by client id.
async fn last_requests(db: &LocalDb) -> Result<HashMap<String, i64>, String> {
    Ok(store::last_model_request_by_client(db)
        .await
        .map_err(|error| format!("could not read served-API requests: {error}"))?
        .into_iter()
        .map(|(id, ms)| (id, ms / 1000))
        .collect())
}

async fn summary(
    db: &LocalDb,
    client: &ServedApiClient,
    last: &HashMap<String, i64>,
) -> Result<ClientSummary, String> {
    let grants = standing_grants(db, client).await?;
    Ok(ClientSummary {
        id: client.id.clone(),
        name: client.name.clone(),
        source: client.source.clone(),
        key_hint: client.key_hint.clone(),
        created_at: client.created_at,
        revoked_at: client.revoked_at,
        revoked_by: client.revoked_by.clone(),
        remote: grants
            .iter()
            .filter(|grant| is_remote(grant))
            .map(|grant| grant.scope.shorthand())
            .collect(),
        correspond: holds_correspondence(&grants),
        grants: grants.iter().map(|grant| grant.scope.shorthand()).collect(),
        last_request_at: last.get(&client.id).copied(),
    })
}

/// Every client, revoked ones included, as the operator's page lists them.
pub async fn summaries(db: &LocalDb) -> Result<Vec<ClientSummary>, String> {
    let last = last_requests(db).await?;
    let mut out = Vec::new();
    for client in list(db).await? {
        out.push(summary(db, &client, &last).await?);
    }
    Ok(out)
}

/// Why the operator's client revoke did not happen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientRevokeRefusal {
    NotFound,
    /// Revoked before the operator asked, or by a revoke that won the race.
    AlreadyRevoked,
    Storage(String),
}

impl std::fmt::Display for ClientRevokeRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ClientRevokeRefusal::NotFound => write!(f, "No served-API client has that id."),
            ClientRevokeRefusal::AlreadyRevoked => write!(
                f,
                "That client is already revoked; a revoked client holds no grants to change."
            ),
            ClientRevokeRefusal::Storage(error) => write!(f, "{error}"),
        }
    }
}

/// The operator's revoke of client `id`: its key and every grant bound to it.
/// The client is re-read first, so one revoked since the page was drawn is
/// reported rather than revoked again. `operator` is the label the runner
/// derived from the verified invoke identity, never a name the caller
/// supplied.
pub async fn revoke_as_operator(
    db: &LocalDb,
    id: &str,
    operator: &str,
) -> Result<ClientSummary, ClientRevokeRefusal> {
    let client = find(db, id)
        .await
        .map_err(ClientRevokeRefusal::Storage)?
        .ok_or(ClientRevokeRefusal::NotFound)?;
    if client.revoked_at.is_some() {
        return Err(ClientRevokeRefusal::AlreadyRevoked);
    }
    if !revoke(db, &client, operator)
        .await
        .map_err(ClientRevokeRefusal::Storage)?
    {
        return Err(ClientRevokeRefusal::AlreadyRevoked);
    }
    let client = find(db, id)
        .await
        .map_err(ClientRevokeRefusal::Storage)?
        .ok_or(ClientRevokeRefusal::NotFound)?;
    let last = last_requests(db)
        .await
        .map_err(ClientRevokeRefusal::Storage)?;
    summary(db, &client, &last)
        .await
        .map_err(ClientRevokeRefusal::Storage)
}

/// The operator's grant or withdrawal of client `id`'s correspondent profile
/// from [`OPERATOR_CLIENT_SURFACE`]. Granting is the operator's own decision, so it
/// asks nobody; withdrawing revokes the grants as `operator`, the label the
/// runner derived from the verified invoke identity.
pub async fn set_correspondence_as_operator(
    db: &LocalDb,
    id: &str,
    correspond: bool,
    operator: &str,
) -> Result<ClientSummary, ClientRevokeRefusal> {
    let client = find(db, id)
        .await
        .map_err(ClientRevokeRefusal::Storage)?
        .ok_or(ClientRevokeRefusal::NotFound)?;
    if client.revoked_at.is_some() {
        return Err(ClientRevokeRefusal::AlreadyRevoked);
    }
    if correspond {
        grant_correspondence(
            db,
            &client,
            AuthorityProvenance {
                issuer: "operator_served_api".to_string(),
                decision_actor: None,
                appearance_snapshot: None,
                approver: None,
                request_uri: None,
                node_uri: None,
                rationale: Some(format!(
                    "granted by {operator} at {OPERATOR_CLIENT_SURFACE}"
                )),
                delegated_from: Vec::new(),
            },
        )
        .await
        .map_err(ClientRevokeRefusal::Storage)?;
    } else {
        withdraw_correspondence(db, &client, operator)
            .await
            .map_err(ClientRevokeRefusal::Storage)?;
    }
    let last = last_requests(db)
        .await
        .map_err(ClientRevokeRefusal::Storage)?;
    summary(db, &client, &last)
        .await
        .map_err(ClientRevokeRefusal::Storage)
}

/// The authority remote use spends: running on `provider`'s `account_id`.
pub fn remote_scope(provider: &str, account_id: &str) -> AuthorityScope {
    AuthorityScope::new(
        AuthorityPlace::ExternalAccount {
            provider: provider.to_string(),
            account_id: account_id.to_string(),
        },
        AuthorityAction::Run,
    )
}

/// What an enrolled outside agent reads with: rendered `cairn://` resources
/// across the workspace. For a client it never covers storage (`cairn://db`),
/// files, the web, or MCP servers; admission refuses those whatever it holds.
pub fn read_scope() -> AuthorityScope {
    AuthorityScope::new(
        AuthorityPlace::Workspace {
            workspace_id: WORKSPACE_ID.to_string(),
        },
        AuthorityAction::Read,
    )
}

/// What an enrolled outside agent posts messages with: an append of
/// `{content}` to an issue's, node's, task's or thread's `/messages`.
pub fn messages_scope() -> AuthorityScope {
    AuthorityScope::new(
        AuthorityPlace::Messages {
            workspace_id: WORKSPACE_ID.to_string(),
        },
        AuthorityAction::Write,
    )
}

fn is_remote(grant: &AuthorityGrant) -> bool {
    matches!(grant.scope.place, AuthorityPlace::ExternalAccount { .. })
}

fn is_correspondence(grant: &AuthorityGrant) -> bool {
    grant.scope == read_scope() || grant.scope == messages_scope()
}

fn holds_correspondence(grants: &[AuthorityGrant]) -> bool {
    [read_scope(), messages_scope()]
        .iter()
        .all(|scope| grants.iter().any(|grant| grant.scope == *scope))
}

/// The live remote-use grants bound to `client`.
pub async fn remote_grants(
    db: &LocalDb,
    client: &ServedApiClient,
) -> Result<Vec<AuthorityGrant>, String> {
    Ok(standing_grants(db, client)
        .await?
        .into_iter()
        .filter(is_remote)
        .collect())
}

/// The live correspondent grants bound to `client`.
pub async fn correspondence_grants(
    db: &LocalDb,
    client: &ServedApiClient,
) -> Result<Vec<AuthorityGrant>, String> {
    Ok(standing_grants(db, client)
        .await?
        .into_iter()
        .filter(is_correspondence)
        .collect())
}

/// The live standing grants bound to `client`, whatever they cover.
pub async fn standing_grants(
    db: &LocalDb,
    client: &ServedApiClient,
) -> Result<Vec<AuthorityGrant>, String> {
    let principal = principal(client);
    let now = now_secs();
    Ok(authorization::list_grants(db, 10_000)
        .await?
        .into_iter()
        .filter(|grant| {
            matches!(grant.lifetime, AuthorityLifetime::Standing)
                && grant.principal.actor.as_ref() == Some(&principal)
                && !grant.is_spent(now)
        })
        .collect())
}

/// Grant `client` remote use of `provider`'s `account_id`: a standing grant
/// on that account bound to the client's principal.
pub async fn grant_remote(
    db: &LocalDb,
    client: &ServedApiClient,
    provider: &str,
    account_id: &str,
    provenance: AuthorityProvenance,
) -> Result<AuthorityGrant, String> {
    grant_standing(
        db,
        client,
        remote_scope(provider, account_id),
        format!("served-API client {} uses {provider}", client.name),
        provenance,
    )
    .await
}

/// Grant `client` the correspondent profile: [`read_scope`] and
/// [`messages_scope`], each a standing grant bound to its principal. A grant
/// it already holds is kept, not issued twice.
pub async fn grant_correspondence(
    db: &LocalDb,
    client: &ServedApiClient,
    provenance: AuthorityProvenance,
) -> Result<Vec<AuthorityGrant>, String> {
    let mut grants = Vec::new();
    for (scope, what) in [
        (read_scope(), "reads rendered resources"),
        (messages_scope(), "posts messages"),
    ] {
        grants.push(
            grant_standing(
                db,
                client,
                scope,
                format!("served-API client {} {what}", client.name),
                provenance.clone(),
            )
            .await?,
        );
    }
    Ok(grants)
}

/// Withdraw `client`'s correspondent profile, revoking each of its grants as
/// `by`. Returns how many were revoked.
pub async fn withdraw_correspondence(
    db: &LocalDb,
    client: &ServedApiClient,
    by: &str,
) -> Result<usize, String> {
    let grants = correspondence_grants(db, client).await?;
    for grant in &grants {
        authorization::revoke_grant(db, &grant.id, Some(by)).await?;
    }
    Ok(grants.len())
}

async fn grant_standing(
    db: &LocalDb,
    client: &ServedApiClient,
    scope: AuthorityScope,
    summary: String,
    provenance: AuthorityProvenance,
) -> Result<AuthorityGrant, String> {
    if let Some(existing) = standing_grants(db, client)
        .await?
        .into_iter()
        .find(|grant| grant.scope == scope)
    {
        return Ok(existing);
    }
    authorization::issue_grant(
        db,
        authorization::GrantIssue {
            request: AuthorityRequest::new(scope, AuthorityMutation::Update, summary),
            principal: AuthorityPrincipal {
                actor: Some(principal(client)),
                ..Default::default()
            },
            audience: AuthorityAudience::workspace(WORKSPACE_ID),
            lifetime: AuthorityLifetimeKind::Standing,
            request_id: None,
            turn_id: None,
            session_id: None,
            expires_at: None,
            provenance,
            constraints: AuthorityConstraintSet::default(),
        },
    )
    .await
}

/// The actor a client's requests are authorized as.
pub fn actor(db: Arc<LocalDb>, client: &ServedApiClient) -> authorization::AuthorityActor {
    authorization::served_api_actor(db, principal(client))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// bgllm's `hash_key`: lowercase hex SHA-256 of the UTF-8 key, here
    /// checked against the published SHA-256 test vector for "abc". The
    /// presented key is trimmed first, as bgllm's proxy trims it.
    #[test]
    fn the_hash_is_bgllms_and_ignores_surrounding_space() {
        assert_eq!(
            key_hash("abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(key_hash(" abc \n"), key_hash("abc"));
    }

    #[test]
    fn an_imported_hash_is_64_hex_and_lowercased() {
        assert_eq!(imported_hash(&"AB".repeat(32)).unwrap(), "ab".repeat(32));
        assert!(imported_hash("abc").is_err());
        assert!(imported_hash(&"zz".repeat(32)).is_err());
    }

    #[tokio::test]
    async fn a_minted_or_imported_key_authenticates_until_revoked() {
        let db = cairn_core_base::storage::migrated_test_db("served-api-auth.db").await;
        let (dig, key) = mint(&db, "dig").await.unwrap();
        assert_eq!(dig.key_hint.as_deref(), Some(&key[key.len() - 4..]));
        let imported = import(
            &db,
            "bgllm",
            vec![ImportedKey {
                name: "sitrep".into(),
                key_hash: key_hash("sk-sitrep-old").to_uppercase(),
            }],
        )
        .await
        .unwrap();
        assert_eq!(imported[0].key_hint, None);

        let found = authenticate(&db, &format!("  {key}\n"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(found.id, dig.id);
        let found = authenticate(&db, "sk-sitrep-old").await.unwrap().unwrap();
        assert_eq!(found.name, "sitrep");
        assert!(authenticate(&db, "nope").await.unwrap().is_none());
        assert!(authenticate(&db, "").await.unwrap().is_none());

        // A duplicate import is refused whole.
        assert!(import(
            &db,
            "bgllm",
            vec![ImportedKey {
                name: "other".into(),
                key_hash: key_hash("sk-sitrep-old"),
            }],
        )
        .await
        .is_err());

        assert!(revoke(&db, &dig, "operator").await.unwrap());
        assert!(authenticate(&db, &key).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn remote_use_is_a_standing_grant_bound_to_the_client() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("served-api-grant.db").await);
        let (dig, _) = mint(&db, "dig").await.unwrap();
        let (sitrep, _) = mint(&db, "sitrep").await.unwrap();
        let scope = remote_scope("openrouter", "acc_or");
        let decision = authorization::served_api_use(&actor(db.clone(), &dig), &scope)
            .await
            .unwrap();
        assert!(!decision.is_allowed());

        let grant = grant_remote(
            &db,
            &dig,
            "openrouter",
            "acc_or",
            AuthorityProvenance {
                issuer: "served_api_client".into(),
                decision_actor: None,
                appearance_snapshot: None,
                approver: None,
                request_uri: None,
                node_uri: None,
                rationale: None,
                delegated_from: Vec::new(),
            },
        )
        .await
        .unwrap();
        let decision = authorization::served_api_use(&actor(db.clone(), &dig), &scope)
            .await
            .unwrap();
        assert_eq!(
            decision,
            cairn_common::authorization::AuthorityDecision::AllowedByGrant {
                grant_id: grant.id.clone(),
                reason: cairn_common::authorization::AuthorityReason::ServedApiRemoteUse,
            }
        );
        // Another client is not covered by dig's grant.
        assert!(
            !authorization::served_api_use(&actor(db.clone(), &sitrep), &scope)
                .await
                .unwrap()
                .is_allowed()
        );
        // Revoking the client revokes its grant.
        revoke(&db, &dig, "operator").await.unwrap();
        assert!(remote_grants(&db, &dig).await.unwrap().is_empty());
    }

    fn provenance() -> AuthorityProvenance {
        AuthorityProvenance {
            issuer: "served_api_client".into(),
            decision_actor: None,
            appearance_snapshot: None,
            approver: None,
            request_uri: None,
            node_uri: None,
            rationale: None,
            delegated_from: Vec::new(),
        }
    }

    /// The operator's revoke cuts off the key and its grants once, records the
    /// label it was handed, and reports a client revoked since or never there.
    #[tokio::test]
    async fn the_operator_revokes_a_client_and_its_grants_once() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("served-api-op-revoke.db").await);
        let (dig, key) = mint(&db, "dig").await.unwrap();
        let grant = grant_remote(&db, &dig, "openrouter", "acc_or", provenance())
            .await
            .unwrap();

        let listed = summaries(&db).await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].remote, vec![grant.scope.shorthand()]);
        assert_eq!(listed[0].revoked_at, None);

        let after = revoke_as_operator(&db, &dig.id, "the desktop operator")
            .await
            .unwrap();
        assert!(after.revoked_at.is_some());
        assert_eq!(after.revoked_by.as_deref(), Some("the desktop operator"));
        assert!(after.remote.is_empty(), "its grants went with it");
        assert!(authenticate(&db, &key).await.unwrap().is_none());
        let grant = authorization::get_grant(&db, &grant.id)
            .await
            .unwrap()
            .unwrap();
        assert!(grant.revoked_at.is_some());

        assert_eq!(
            revoke_as_operator(&db, &dig.id, "the desktop operator").await,
            Err(ClientRevokeRefusal::AlreadyRevoked)
        );
        assert_eq!(
            revoke_as_operator(&db, "cli_nobody", "the desktop operator").await,
            Err(ClientRevokeRefusal::NotFound)
        );
    }

    /// The correspondent profile is exactly two standing grants bound to the
    /// client, granted once however often it is asked for, answered by
    /// `client_grant` for that client alone, and revoked with the client.
    #[tokio::test]
    async fn correspondence_is_two_standing_grants_revoked_with_the_client() {
        use cairn_common::authorization::AuthorityReason;
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("served-api-correspond.db").await);
        let (dig, _) = mint(&db, "dig").await.unwrap();
        let (sitrep, _) = mint(&db, "sitrep").await.unwrap();
        let reason = AuthorityReason::ApiClientCorrespondence;
        assert!(
            !authorization::client_grant(&actor(db.clone(), &dig), &messages_scope(), reason)
                .await
                .unwrap()
                .is_allowed()
        );
        grant_correspondence(&db, &dig, provenance()).await.unwrap();
        let grants = grant_correspondence(&db, &dig, provenance()).await.unwrap();
        assert_eq!(correspondence_grants(&db, &dig).await.unwrap().len(), 2);
        let shorthands: Vec<String> = grants.iter().map(|g| g.scope.shorthand()).collect();
        assert_eq!(
            shorthands,
            ["workspace/default:read", "workspace/default/messages:write"]
        );
        for scope in [read_scope(), messages_scope()] {
            assert!(
                authorization::client_grant(&actor(db.clone(), &dig), &scope, reason)
                    .await
                    .unwrap()
                    .is_allowed()
            );
            assert!(
                !authorization::client_grant(&actor(db.clone(), &sitrep), &scope, reason)
                    .await
                    .unwrap()
                    .is_allowed()
            );
        }
        let listed = summaries(&db).await.unwrap();
        let summary = listed.iter().find(|s| s.id == dig.id).unwrap();
        assert!(summary.correspond);
        assert!(
            summary.remote.is_empty(),
            "correspondence is not remote use"
        );

        revoke(&db, &dig, "operator").await.unwrap();
        assert!(correspondence_grants(&db, &dig).await.unwrap().is_empty());
    }

    /// A revoke that loses the race to another changes nothing: the grants are
    /// the winner's to revoke, under the winner's name.
    #[tokio::test]
    async fn a_revoke_of_a_client_no_longer_live_revokes_nothing() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("served-api-lost-race.db").await);
        let (dig, _) = mint(&db, "dig").await.unwrap();
        // The stale copy a loser would hold, read before the winner revoked.
        let stale = dig.clone();
        store::revoke_served_api_client(&db, &dig.id, 1, "winner")
            .await
            .unwrap();
        let grant = grant_remote(&db, &dig, "openrouter", "acc_or", provenance())
            .await
            .unwrap();

        assert!(!revoke(&db, &stale, "loser").await.unwrap());
        let grant = authorization::get_grant(&db, &grant.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(grant.revoked_at, None, "the loser revoked nothing");
    }

    #[tokio::test]
    async fn a_minted_key_reaches_the_operator_through_an_owner_only_file() {
        let db = cairn_core_base::storage::migrated_test_db("served-api-keyfile.db").await;
        let config = tempfile::tempdir().unwrap();
        let (client, key) = mint(&db, "open-webui").await.unwrap();
        let path = write_key_file(config.path(), &client, &key).unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap().trim(), key);
        assert!(path.ends_with(format!("served-api/keys/{}.key", client.id)));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        // A second write never overwrites a key file.
        assert!(write_key_file(config.path(), &client, "other").is_err());
    }

    #[test]
    fn a_clients_appearance_names_its_record_not_its_key() {
        let client = ServedApiClient {
            id: "cli_0011223344556677".into(),
            workspace_id: "default".into(),
            name: "dig".into(),
            key_hash: key_hash("k"),
            key_hint: None,
            source: "minted".into(),
            created_at: 1,
            revoked_at: None,
            revoked_by: None,
        };
        let snapshot = appearance(&client, MCP_SERVICE, 5).unwrap();
        let json = serde_json::to_string(&snapshot).unwrap();
        assert!(json.contains("served-api-client:cli_0011223344556677"));
        assert!(json.contains("\"mcp\""), "{json}");
        assert!(!json.contains(&client.key_hash));
        assert!(!json.contains("dig"));
    }
}
