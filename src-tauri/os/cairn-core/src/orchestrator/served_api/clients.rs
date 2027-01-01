use std::collections::HashMap;
use std::fs;
use std::io::{ErrorKind, Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cairn_common::authorization::{
    AuthorityAction, AuthorityAudience, AuthorityConstraintSet, AuthorityGrant,
    AuthorityLifetimeKind, AuthorityMutation, AuthorityPlace, AuthorityPrincipal,
    AuthorityProvenance, AuthorityRequest, AuthorityScope,
};
use cairn_common::identity::{
    Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, CredentialRef,
    PrincipalRef, VerificationMethod, VerificationRecord, VerificationStatus, VerificationStrength,
};
use cairn_db::storage::authority::NewAuthorizationEvent;
use cairn_db::storage::served_api::{self as store, ClientMinter, ServedApiClient};
use sha2::{Digest, Sha256};

use crate::authorization::{self, WORKSPACE_ID};
use cairn_core_base::storage::LocalDb;

pub const API_ISSUER: &str = "cairn-api";
pub const MODELS_SERVICE: &str = "models";
pub const MCP_SERVICE: &str = "mcp";
pub const KEY_PREFIX: &str = "cak-";
pub const OPERATOR_CLIENT_SURFACE: &str =
    "Settings → Grants → API clients in the Cairn desktop app";

fn now_secs() -> i64 {
    chrono::Utc::now().timestamp()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub fn key_hash(key: &str) -> String {
    hex(&Sha256::digest(key.trim().as_bytes()))
}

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
    validate_client_name(name, false)
}

fn validate_client_name(name: &str, allow_host_separator: bool) -> Result<String, String> {
    let name = name.trim();
    if name.is_empty() || name.len() > 64 {
        return Err("a client name is 1 to 64 characters".into());
    }
    if !name.chars().all(|c| {
        c.is_ascii_alphanumeric()
            || matches!(c, '-' | '_' | '.')
            || (allow_host_separator && c == '@')
    }) {
        let extra = if allow_host_separator { " and '@'" } else { "" };
        return Err(format!(
            "client name {name:?} may use only letters, digits, '-', '_', '.'{extra}"
        ));
    }
    Ok(name.to_string())
}

pub fn principal(client: &ServedApiClient) -> PrincipalRef {
    PrincipalRef::External {
        provider: API_ISSUER.to_string(),
        namespace: client.workspace_id.clone(),
        id: client.id.clone(),
    }
}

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

pub async fn mint(db: &LocalDb, name: &str) -> Result<(ServedApiClient, String), String> {
    mint_for(db, name, None).await
}

async fn mint_for(
    db: &LocalDb,
    name: &str,
    minter: Option<&ClientMinter>,
) -> Result<(ServedApiClient, String), String> {
    let (client, key) = new_minted_client(validate_name(name)?, "minted");
    store::insert_minted_client(db, &client, minter)
        .await
        .map_err(insert_error)?;
    Ok((client, key))
}

fn generate_key() -> String {
    format!("{KEY_PREFIX}{}", hex(&rand::random::<[u8; 24]>()))
}

fn new_minted_client(name: String, source: &str) -> (ServedApiClient, String) {
    let key = generate_key();
    let client = ServedApiClient {
        id: new_client_id(),
        workspace_id: WORKSPACE_ID.to_string(),
        name,
        key_hash: key_hash(&key),
        key_hint: Some(key[key.len() - 4..].to_string()),
        source: source.to_string(),
        created_at: now_secs(),
        revoked_at: None,
        revoked_by: None,
    };
    (client, key)
}

pub fn remote_account(orch: &crate::orchestrator::Orchestrator) -> Result<String, String> {
    crate::backends::openrouter::openrouter_api_account(orch)?
        .map(|(account, _)| account)
        .ok_or_else(|| "remote use spends the workspace's OpenRouter account, and none is configured; add one at cairn://models/accounts first".to_string())
}

pub async fn mint_client(
    db: &LocalDb,
    name: &str,
    remote_account: Option<&str>,
    correspond: bool,
    provenance: AuthorityProvenance,
    minter: Option<&ClientMinter>,
) -> Result<(ServedApiClient, String), String> {
    let (client, key) = mint_for(db, name, minter).await?;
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

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MintedClient {
    pub client: ClientSummary,
    pub key: String,
}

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
        None,
    )
    .await?;
    let last = last_requests(db).await?;
    Ok(MintedClient {
        client: summary(db, &client, &last).await?,
        key,
    })
}

pub fn write_key_file(
    config_dir: &Path,
    client: &ServedApiClient,
    key: &str,
) -> Result<PathBuf, String> {
    let dir = config_dir.join("served-api").join("keys");
    fs::create_dir_all(&dir).map_err(|error| format!("create {}: {error}", dir.display()))?;
    let path = client_key_path(&dir, client);
    persist_key_file(stage_key_file(&dir, key)?, &path, false)?;
    Ok(path)
}

fn client_key_path(dir: &Path, client: &ServedApiClient) -> PathBuf {
    dir.join(format!("{}.key", client.id))
}

fn stage_key_file(dir: &Path, key: &str) -> Result<tempfile::NamedTempFile, String> {
    let mut file = tempfile::NamedTempFile::new_in(dir)
        .map_err(|error| format!("create key file in {}: {error}", dir.display()))?;
    writeln!(file, "{key}")
        .and_then(|()| file.as_file().sync_all())
        .map_err(|error| format!("write key file in {}: {error}", dir.display()))?;
    Ok(file)
}

fn persist_key_file(
    file: tempfile::NamedTempFile,
    path: &Path,
    replace: bool,
) -> Result<(), String> {
    if replace {
        file.persist(path)
    } else {
        file.persist_noclobber(path)
    }
    .map(|_| ())
    .map_err(|error| format!("save {}: {}", path.display(), error.error))
}

const LOCAL_ENROLLMENT_SOURCE: &str = "local-enrollment";

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LocalEnrollment {
    pub client: ClientSummary,
    pub key_file: PathBuf,
}

fn local_enroller(provenance: &AuthorityProvenance) -> Result<&PrincipalRef, String> {
    match (&provenance.decision_actor, &provenance.appearance_snapshot) {
        (Some(actor @ PrincipalRef::Machine { .. }), Some(appearance))
            if appearance.principal() == actor
                && appearance.evidence().verification.status() == VerificationStatus::Verified =>
        {
            Ok(actor)
        }
        _ => Err("local enrollment requires a verified installation principal".into()),
    }
}

fn local_agent(agent: &str) -> Result<&str, String> {
    match agent {
        "claude" | "codex" | "agy" => Ok(agent),
        _ => Err("unknown local enrollment agent".into()),
    }
}

fn local_key_dir(home: &Path, create: bool) -> Result<PathBuf, String> {
    let dir = home.join("clients");
    if create {
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt as _;
            builder.mode(0o700);
        }
        match builder.create(&dir) {
            Ok(()) => (),
            Err(error) if error.kind() == ErrorKind::AlreadyExists => (),
            Err(error) => return Err(format!("create {}: {error}", dir.display())),
        }
    }
    match fs::symlink_metadata(&dir) {
        Ok(metadata) if metadata.is_dir() => Ok(dir),
        Ok(_) => Err(format!("{} is not a directory", dir.display())),
        Err(error) if !create && error.kind() == ErrorKind::NotFound => Ok(dir),
        Err(error) => Err(format!("inspect {}: {error}", dir.display())),
    }
}

fn enrollment_key_matches(path: &Path, client: &ServedApiClient) -> Result<bool, String> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() => metadata,
        Ok(_) => return Err(format!("{} is not a regular key file", path.display())),
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(format!("inspect {}: {error}", path.display())),
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
        if metadata.permissions().mode() & 0o777 != 0o600 || metadata.nlink() != 1 {
            return Ok(false);
        }
    }
    if metadata.len() > 128 {
        return Ok(false);
    }
    let mut options = fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let mut key = Vec::new();
    options
        .open(path)
        .and_then(|file| file.take(129).read_to_end(&mut key))
        .map_err(|error| format!("read {}: {error}", path.display()))?;
    Ok(std::str::from_utf8(&key)
        .is_ok_and(|key| constant_time_eq(key_hash(key).as_bytes(), client.key_hash.as_bytes())))
}

fn local_enrollment_event(
    client: &ServedApiClient,
    summary: String,
    mutation: AuthorityMutation,
    provenance: AuthorityProvenance,
) -> NewAuthorizationEvent {
    NewAuthorizationEvent {
        scope: AuthorityScope::new(
            AuthorityPlace::Resource {
                canonical_uri: format!("cairn://clients/{}", client.id),
            },
            AuthorityAction::Write,
        ),
        mutation: Some(mutation.as_str().to_string()),
        summary,
        outcome: "direct".into(),
        reason: "within_existing_authority".into(),
        principal: AuthorityPrincipal {
            actor: provenance.decision_actor.clone(),
            ..Default::default()
        },
        audience: AuthorityAudience::workspace(WORKSPACE_ID),
        run_id: None,
        request_uri: provenance.request_uri,
        grant_id: None,
        decision_actor: provenance.decision_actor,
        appearance_snapshot: provenance.appearance_snapshot,
        request_acceptance: None,
        slot_use: None,
        decided_at: now_secs(),
    }
}

pub async fn enroll_local(
    db: &LocalDb,
    home: &Path,
    agent: &str,
    default_name: &str,
    requested_name: Option<&str>,
    provenance: AuthorityProvenance,
) -> Result<LocalEnrollment, String> {
    local_enroller(&provenance)?;
    let agent = local_agent(agent)?;
    let live = store::local_enrollments(db, WORKSPACE_ID, agent, true)
        .await
        .map_err(|error| format!("could not read local enrollment: {error}"))?
        .pop();
    let name = match (requested_name, &live) {
        (Some(name), _) => validate_client_name(name, true)?,
        (None, Some(client)) => client.name.clone(),
        (None, None) => validate_client_name(default_name, true)?,
    };
    let dir = local_key_dir(home, true)?;
    let (mut client, initial_key) = match live {
        Some(client) => (client, None),
        None => {
            let (client, key) = new_minted_client(name.clone(), LOCAL_ENROLLMENT_SOURCE);
            store::insert_local_enrollment(db, &client, agent, &provenance)
                .await
                .map_err(insert_error)?;
            (client, Some(key))
        }
    };
    let key_file = client_key_path(&dir, &client);
    let existing_key_valid = initial_key.is_none() && enrollment_key_matches(&key_file, &client)?;
    if existing_key_valid && name != client.name {
        if !store::rename_local_enrollment(db, &client.id, &name)
            .await
            .map_err(insert_error)?
        {
            return Err("local enrollment was revoked".into());
        }
        client.name = name.clone();
    }
    if let Some(key) = initial_key {
        crate::security::broker::backend::register_injected(API_ISSUER, &client.id, &key);
        persist_key_file(stage_key_file(&dir, &key)?, &key_file, false)?;
    } else if !existing_key_valid {
        let key = generate_key();
        let file = stage_key_file(&dir, &key)?;
        let old_hash = std::mem::replace(&mut client.key_hash, key_hash(&key));
        client.key_hint = Some(key[key.len() - 4..].to_string());
        client.name = name;
        let event = local_enrollment_event(
            &client,
            format!("Rotated key for local {agent} enrollment {}", client.id),
            AuthorityMutation::Update,
            provenance.clone(),
        );
        if !store::rotate_local_enrollment(db, client.clone(), old_hash, event)
            .await
            .map_err(insert_error)?
        {
            return Err("local enrollment changed before key rotation; retry enrollment".into());
        }
        crate::security::broker::backend::register_injected(API_ISSUER, &client.id, &key);
        persist_key_file(file, &key_file, true)?;
    }
    let client = find(db, &client.id)
        .await?
        .filter(|client| client.revoked_at.is_none())
        .ok_or("local enrollment was revoked")?;
    let granted = grant_correspondence(db, &client, provenance).await;
    if let Some(revoked) = find(db, &client.id)
        .await?
        .filter(|client| client.revoked_at.is_some())
    {
        revoke_client_grants(
            db,
            &revoked,
            revoked.revoked_by.as_deref().unwrap_or("operator"),
        )
        .await?;
        return Err("local enrollment was revoked".into());
    }
    granted?;
    Ok(LocalEnrollment {
        client: summary(db, &client, &last_requests(db).await?).await?,
        key_file,
    })
}

pub async fn unenroll_local(
    db: &LocalDb,
    home: &Path,
    agent: &str,
    provenance: AuthorityProvenance,
) -> Result<(), String> {
    local_enroller(&provenance)?;
    let agent = local_agent(agent)?;
    let by = "this Cairn installation";
    let enrollments = store::local_enrollments(db, WORKSPACE_ID, agent, false)
        .await
        .map_err(|error| format!("could not read local enrollment: {error}"))?;
    for client in &enrollments {
        if !revoke(db, client, by).await? {
            revoke_client_grants(db, client, by).await?;
        }
    }
    let dir = local_key_dir(home, false)?;
    for client in &enrollments {
        let path = client_key_path(&dir, client);
        match fs::remove_file(&path) {
            Ok(()) => (),
            Err(error) if error.kind() == ErrorKind::NotFound => (),
            Err(error) => return Err(format!("remove {}: {error}", path.display())),
        }
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportedKey {
    pub name: String,
    pub key_hash: String,
}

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

pub async fn revoke(db: &LocalDb, client: &ServedApiClient, by: &str) -> Result<bool, String> {
    revoke_requested(db, client, by, None).await
}

pub async fn revoke_requested(
    db: &LocalDb,
    client: &ServedApiClient,
    by: &str,
    requested_by: Option<PrincipalRef>,
) -> Result<bool, String> {
    store::revoke_served_api_client(
        db,
        store::ClientRevocation {
            client_id: client.id.clone(),
            workspace_id: WORKSPACE_ID.to_string(),
            principal: principal(client),
            revoked_at: now_secs(),
            revoked_by: by.to_string(),
            requested_by,
        },
    )
    .await
    .map_err(|error| format!("could not revoke the client: {error}"))
}

async fn revoke_client_grants(
    db: &LocalDb,
    client: &ServedApiClient,
    by: &str,
) -> Result<(), String> {
    for grant in standing_grants(db, client).await? {
        authorization::revoke_grant(db, &grant.id, Some(by)).await?;
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ClientSummary {
    pub id: String,
    pub name: String,
    pub source: String,
    pub key_hint: Option<String>,
    pub created_at: i64,
    pub revoked_at: Option<i64>,
    pub revoked_by: Option<String>,
    pub remote: Vec<String>,
    pub correspond: bool,
    pub grants: Vec<String>,
    pub last_request_at: Option<i64>,
    pub enroller: Option<PrincipalRef>,
    pub enrollment_appearance: Option<AppearanceSnapshot>,
}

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
    let provenance = if client.source == LOCAL_ENROLLMENT_SOURCE {
        store::enrollment_provenance(db, &client.id)
            .await
            .map_err(|error| format!("could not read enrollment provenance: {error}"))?
    } else {
        None
    };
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
        enroller: provenance
            .as_ref()
            .and_then(|event| event.decision_actor.clone()),
        enrollment_appearance: provenance.and_then(|event| event.appearance_snapshot),
    })
}

pub async fn summaries(db: &LocalDb) -> Result<Vec<ClientSummary>, String> {
    let last = last_requests(db).await?;
    let mut out = Vec::new();
    for client in list(db).await? {
        out.push(summary(db, &client, &last).await?);
    }
    Ok(out)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientRevokeRefusal {
    NotFound,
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
        let granted = grant_correspondence(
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
        .await;
        if let Err(error) = granted {
            let revoked = find(db, id)
                .await
                .map_err(ClientRevokeRefusal::Storage)?
                .is_some_and(|client| client.revoked_at.is_some());
            return Err(if revoked {
                ClientRevokeRefusal::AlreadyRevoked
            } else {
                ClientRevokeRefusal::Storage(error)
            });
        }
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

pub fn remote_scope(provider: &str, account_id: &str) -> AuthorityScope {
    AuthorityScope::new(
        AuthorityPlace::ExternalAccount {
            provider: provider.to_string(),
            account_id: account_id.to_string(),
        },
        AuthorityAction::Run,
    )
}

pub fn read_scope() -> AuthorityScope {
    AuthorityScope::new(
        AuthorityPlace::Workspace {
            workspace_id: WORKSPACE_ID.to_string(),
        },
        AuthorityAction::Read,
    )
}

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

pub async fn standing_grants(
    db: &LocalDb,
    client: &ServedApiClient,
) -> Result<Vec<AuthorityGrant>, String> {
    authorization::live_standing_grants_for_external_principal(db, &principal(client)).await
}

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
    authorization::issue_client_grant(
        db,
        &client.id,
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
    .await?
    .ok_or_else(|| {
        format!(
            "client {} is revoked, so nothing was granted to it",
            client.name
        )
    })
}

pub fn actor(db: Arc<LocalDb>, client: &ServedApiClient) -> authorization::AuthorityActor {
    authorization::served_api_actor(db, principal(client))
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    use super::*;

    pub async fn grant_standing(
        db: &LocalDb,
        client: &ServedApiClient,
        scope: AuthorityScope,
        summary: String,
        provenance: AuthorityProvenance,
    ) -> Result<AuthorityGrant, String> {
        super::grant_standing(db, client, scope, summary, provenance).await
    }
}
