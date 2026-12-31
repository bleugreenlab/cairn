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

#[cfg(test)]
mod tests {
    use super::*;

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
        assert!(
            !authorization::served_api_use(&actor(db.clone(), &sitrep), &scope)
                .await
                .unwrap()
                .is_allowed()
        );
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

    #[tokio::test]
    async fn oldest_standing_grant_survives_spent_workspace_history() {
        use crate::callback::api_client;
        use crate::orchestrator::attention_delivery::testing::test_orchestrator;

        let db = Arc::new(
            cairn_core_base::storage::migrated_test_db("served-api-oldest-grant.db").await,
        );
        let (client, _) = mint(&db, "dig").await.unwrap();
        let scope = messages_scope();
        let old = grant_standing(&db, &client, scope.clone(), "original".into(), provenance())
            .await
            .unwrap();

        db.execute_script(
            "UPDATE authority_grants SET created_at=1;
             WITH RECURSIVE n(x) AS (SELECT 2 UNION ALL SELECT x+1 FROM n WHERE x<501)
             INSERT INTO authority_grants
                (id, scope_key, place_kind, action, scope_json, constraints_json,
                 principal_json, audience_json, workspace_id, lifetime_kind,
                 provenance_json, created_at, revoked_at)
             SELECT 'spent-'||x, scope_key, place_kind, action, scope_json, constraints_json,
                    principal_json, audience_json, workspace_id, lifetime_kind,
                    provenance_json, x, x
             FROM authority_grants CROSS JOIN n WHERE created_at=1;",
        )
        .await
        .unwrap();

        let listed = standing_grants(&db, &client).await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].id, old.id);

        let orch = test_orchestrator(db.clone());
        let origin = api_client::origin(&client).unwrap();
        assert!(api_client::holds(&orch, &origin, &scope).await);

        let existing = grant_standing(&db, &client, scope.clone(), "repeat".into(), provenance())
            .await
            .unwrap();
        assert_eq!(existing.id, old.id);
        let stored =
            cairn_db::storage::authority::candidate_grants(&db, WORKSPACE_ID, &scope.shorthand())
                .await
                .unwrap();
        assert_eq!(stored.len(), 501);
    }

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

    #[tokio::test]
    async fn a_revoked_client_takes_no_new_grant_and_is_revoked_once() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("served-api-lost-race.db").await);
        let (dig, _) = mint(&db, "dig").await.unwrap();
        let stale = dig.clone();
        assert!(revoke(&db, &dig, "winner").await.unwrap());
        assert!(
            grant_remote(&db, &stale, "openrouter", "acc_or", provenance())
                .await
                .is_err()
        );
        assert!(grant_correspondence(&db, &stale, provenance())
            .await
            .is_err());
        assert!(standing_grants(&db, &dig).await.unwrap().is_empty());
        assert!(!revoke(&db, &stale, "loser").await.unwrap());
        let dig = find(&db, &dig.id).await.unwrap().unwrap();
        assert_eq!(dig.revoked_by.as_deref(), Some("winner"));
    }

    #[test]
    fn a_grant_racing_a_revoke_never_outlives_the_client() {
        let runtime = cairn_core_base::storage::race_runtime();
        let db = runtime.block_on(cairn_core_base::storage::migrated_test_db(
            "served-api-grant-race.db",
        ));
        for round in 0..20 {
            let (client, _) = runtime
                .block_on(mint(&db, &format!("dig-{round}")))
                .unwrap();
            let (rt, db, client) = (&runtime, &db, &client);
            let revoked = cairn_core_base::storage::race_on_threads([true, false].map(|revokes| {
                move || {
                    if revokes {
                        rt.block_on(revoke(db, client, "operator")).unwrap()
                    } else {
                        let _ = rt.block_on(grant_remote(
                            db,
                            client,
                            "openrouter",
                            "acc_or",
                            provenance(),
                        ));
                        false
                    }
                }
            }));
            assert_eq!(revoked, [true, false], "round {round}");
            assert!(
                rt.block_on(standing_grants(db, client)).unwrap().is_empty(),
                "round {round}"
            );
        }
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
        assert!(write_key_file(config.path(), &client, "other").is_err());
    }

    fn enrollment_provenance() -> AuthorityProvenance {
        let machine = PrincipalRef::Machine {
            device_id: "fixture-machine".into(),
        };
        let verification = VerificationRecord::new(
            VerificationMethod::SourceCredential,
            VerificationStatus::Verified,
            Some("cairn".into()),
            Some("fixture-machine".into()),
            None,
            Some(CredentialRef::new("installation-operator").unwrap()),
            VerificationStrength::new("installation-secret").unwrap(),
            1,
            Vec::new(),
        )
        .unwrap();
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::LocalInvoke,
            Address::Invoke {
                origin: Some("cairn-cli".into()),
            },
            verification,
            1,
            None,
        )
        .unwrap();
        AuthorityProvenance {
            decision_actor: Some(machine.clone()),
            appearance_snapshot: Some(
                AppearanceSnapshot::new(machine, evidence, Vec::new(), None).unwrap(),
            ),
            ..provenance()
        }
    }

    #[tokio::test]
    async fn local_enrollment_reuses_renames_and_rotates_one_correspondent() {
        let db = cairn_core_base::storage::migrated_test_db("local-enrollment.db").await;
        let home = tempfile::tempdir().unwrap();
        let proof = enrollment_provenance();
        assert!(
            enroll_local(&db, home.path(), "claude", "bad", None, provenance())
                .await
                .is_err()
        );
        let first = enroll_local(
            &db,
            home.path(),
            "claude",
            "claude-code@fixture",
            None,
            proof.clone(),
        )
        .await
        .unwrap();
        let first_key = fs::read_to_string(&first.key_file).unwrap();
        assert_eq!(first.client.enroller, proof.decision_actor);
        assert_eq!(
            first.client.enrollment_appearance,
            proof.appearance_snapshot
        );
        assert!(first.key_file.starts_with(home.path().join("clients")));
        assert!(first.client.correspond);
        assert_eq!(first.client.grants.len(), 2);
        assert!(first.client.remote.is_empty());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            assert_eq!(
                fs::metadata(&first.key_file).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        let original = authenticate(&db, &first_key).await.unwrap().unwrap();
        let mut grants = standing_grants(&db, &original).await.unwrap();
        grants.sort_by(|a, b| a.id.cmp(&b.id));
        assert!(grants.iter().any(|grant| grant.scope == read_scope()));
        assert!(grants.iter().any(|grant| grant.scope == messages_scope()));

        let repeat = enroll_local(
            &db,
            home.path(),
            "claude",
            "claude-code@fixture",
            Some("renamed"),
            proof.clone(),
        )
        .await
        .unwrap();
        assert_eq!(repeat.client.id, first.client.id);
        assert_eq!(repeat.client.name, "renamed");
        assert_eq!(repeat.key_file, first.key_file);
        assert_eq!(fs::read_to_string(&repeat.key_file).unwrap(), first_key);
        assert_eq!(repeat.client.created_at, first.client.created_at);
        assert_eq!(list(&db).await.unwrap().len(), 1);
        let plain_retry = enroll_local(
            &db,
            home.path(),
            "claude",
            "claude-code@fixture",
            None,
            proof.clone(),
        )
        .await
        .unwrap();
        assert_eq!(plain_retry.client.name, "renamed");
        assert_eq!(plain_retry.key_file, first.key_file);
        assert!(
            cairn_db::storage::authority::list_events(&db, WORKSPACE_ID, 100)
                .await
                .unwrap()
                .iter()
                .all(|event| !event.summary.starts_with("Rotated key"))
        );

        fs::remove_file(&first.key_file).unwrap();
        let recovered = enroll_local(
            &db,
            home.path(),
            "claude",
            "claude-code@fixture",
            Some("renamed"),
            proof.clone(),
        )
        .await
        .unwrap();
        assert_eq!(recovered.client.id, first.client.id);
        assert_eq!(recovered.key_file, first.key_file);
        assert!(authenticate(&db, &first_key).await.unwrap().is_none());
        let recovered_key = fs::read_to_string(&recovered.key_file).unwrap();
        let recovered_client = authenticate(&db, &recovered_key).await.unwrap().unwrap();
        assert_eq!(recovered_client.id, original.id);
        let mut recovered_grants = standing_grants(&db, &recovered_client).await.unwrap();
        recovered_grants.sort_by(|a, b| a.id.cmp(&b.id));
        assert_eq!(recovered_grants, grants);
        let events = cairn_db::storage::authority::list_events(&db, WORKSPACE_ID, 100)
            .await
            .unwrap();
        let rotations: Vec<_> = events
            .iter()
            .filter(|event| event.summary.starts_with("Rotated key"))
            .collect();
        assert_eq!(rotations.len(), 1);
        assert!(rotations[0].summary.contains(&original.id));
        assert_eq!(rotations[0].decision_actor, proof.decision_actor);
        assert_eq!(rotations[0].appearance_snapshot, proof.appearance_snapshot);

        let revoked = revoke_as_operator(&db, &original.id, "Settings")
            .await
            .unwrap();
        assert_eq!(revoked.enroller, proof.decision_actor);
        assert!(authenticate(&db, &recovered_key).await.unwrap().is_none());
        let again = enroll_local(
            &db,
            home.path(),
            "claude",
            "claude-code@fixture",
            Some("renamed"),
            proof.clone(),
        )
        .await
        .unwrap();
        assert_ne!(again.client.id, original.id);
        unenroll_local(&db, home.path(), "claude", proof)
            .await
            .unwrap();
        assert!(!recovered.key_file.exists());
        assert!(!again.key_file.exists());
    }

    #[tokio::test]
    async fn local_uninstall_revokes_before_cleanup_and_retries_only_owned_files() {
        let db = cairn_core_base::storage::migrated_test_db("local-uninstall.db").await;
        let home = tempfile::tempdir().unwrap();
        let proof = enrollment_provenance();
        let (manual, manual_key) = mint(&db, "manual").await.unwrap();
        let manual_file = write_key_file(home.path(), &manual, &manual_key).unwrap();
        assert!(enroll_local(
            &db,
            home.path(),
            "codex",
            "codex",
            Some("manual"),
            proof.clone()
        )
        .await
        .is_err());
        let codex = enroll_local(&db, home.path(), "codex", "codex", None, proof.clone())
            .await
            .unwrap();
        let claude = enroll_local(&db, home.path(), "claude", "claude", None, proof.clone())
            .await
            .unwrap();
        let codex_key = fs::read_to_string(&codex.key_file).unwrap();
        let claude_key = fs::read_to_string(&claude.key_file).unwrap();
        fs::remove_file(&codex.key_file).unwrap();
        fs::create_dir(&codex.key_file).unwrap();
        assert!(unenroll_local(&db, home.path(), "codex", proof.clone())
            .await
            .is_err());
        assert!(authenticate(&db, &codex_key).await.unwrap().is_none());
        let revoked = find(&db, &codex.client.id).await.unwrap().unwrap();
        assert!(revoked.revoked_at.is_some());
        assert_eq!(
            revoked.revoked_by.as_deref(),
            Some("this Cairn installation")
        );

        fs::remove_dir(&codex.key_file).unwrap();
        fs::write(&codex.key_file, &codex_key).unwrap();
        unenroll_local(&db, home.path(), "codex", proof.clone())
            .await
            .unwrap();
        unenroll_local(&db, home.path(), "codex", proof)
            .await
            .unwrap();
        assert!(!codex.key_file.exists());
        assert_eq!(fs::read_to_string(&manual_file).unwrap().trim(), manual_key);
        assert!(authenticate(&db, &manual_key).await.unwrap().is_some());
        assert_eq!(fs::read_to_string(&claude.key_file).unwrap(), claude_key);
        assert!(authenticate(&db, &claude_key).await.unwrap().is_some());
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
