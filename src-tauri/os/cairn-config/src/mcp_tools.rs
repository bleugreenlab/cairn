use cairn_packs::server_config::{
    fingerprint_catalog_binding, CatalogBinding, CATALOG_BINDING_VERSION,
    MCP_CONFIG_FINGERPRINT_ALGORITHM, MCP_CONFIG_FINGERPRINT_ENCODING_VERSION,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

use crate::catalog_lock::CatalogGuard;

// WHY: Tool definitions are untrusted external content, not trusted prompt instructions.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpToolDef {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub input_schema: serde_json::Value,
}

#[derive(Debug, Clone, Default)]
pub struct McpToolCatalog {
    // WHY: absence means unknown; never fabricate a protocol binding.
    pub protocol_version: Option<String>,
    pub tools: Vec<McpToolDef>,
    pub ttl_ms: Option<u64>,
    pub cache_scope: Option<String>,
}

const STORE_FILENAME: &str = "mcp_tools.json";
pub const DEFAULT_TTL_MS: u64 = 5 * 60 * 1_000;
pub const MIN_TTL_MS: u64 = 5 * 60 * 1_000;
pub const MAX_TTL_MS: u64 = 24 * 60 * 60 * 1_000;
pub const MAX_CATALOG_TOOLS: usize = 256;
pub const MAX_CATALOG_BYTES: usize = 256 * 1_024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CatalogOrigin {
    pub server: String,
    pub ownership_scope: String,
    pub owner: String,
    pub transport: String,
    pub endpoint: String,
    pub protocol_version: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CatalogRecord {
    pub binding_version: u32,
    pub binding: CatalogBinding,
    pub binding_digest: String,
    pub origin: CatalogOrigin,
    pub tools: Vec<McpToolDef>,
    pub content_hash: String,
    pub ttl_ms: u64,
    pub server_ttl_ms: Option<u64>,
    pub cache_scope: Option<String>,
    pub fetched_at_ms: u64,
    pub expires_at_ms: u64,
    pub withdrawn: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogRejection {
    Missing,
    Unreadable,
    BindingMismatch { field: &'static str },
    ContentHashMismatch,
    Expired,
    Withdrawn,
    BoundsExceeded,
    CredentialUpdating,
}

#[derive(Debug, Clone)]
pub enum CatalogVerdict {
    Verified(Box<CatalogRecord>),
    Rejected(CatalogRejection),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogContext {
    pub ownership_scope: String,
    pub project_id: Option<String>,
    pub owner: String,
    pub config_identity: cairn_common::authorization::McpConfigFingerprint,
    pub credential_key: String,
    pub credential_context: cairn_packs::server_config::CatalogCredentialContext,
}

impl CatalogContext {
    pub fn binding(&self, protocol_version: &str) -> CatalogBinding {
        CatalogBinding {
            binding_version: CATALOG_BINDING_VERSION,
            ownership_scope: self.ownership_scope.clone(),
            project_id: self.project_id.clone(),
            owner: self.owner.clone(),
            config_identity: self.config_identity.clone(),
            credential_key: self.credential_key.clone(),
            credential_context: self.credential_context.clone(),
            protocol_version: protocol_version.to_string(),
            method: "tools/list".to_string(),
            authorization_revision: cairn_common::authorization::AUTHORITY_MODEL_VERSION,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub enum ToolScope<'a> {
    Workspace,
    Project(&'a Path),
}

impl ToolScope<'_> {
    pub fn identity(self) -> String {
        match self {
            Self::Workspace => "workspace".into(),
            Self::Project(path) => format!("project:{}", path.to_string_lossy()),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct McpToolStore {
    #[serde(default)]
    workspace: HashMap<String, Value>,
    #[serde(default)]
    projects: HashMap<String, HashMap<String, Value>>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    withdrawals: HashMap<String, u64>,
}

fn withdrawal_key(scope: ToolScope<'_>, server: &str) -> String {
    format!("{}\u{0}{server}", scope.identity())
}

pub fn withdrawal_epoch(
    config_dir: &Path,
    scope: ToolScope<'_>,
    server: &str,
) -> Result<u64, String> {
    Ok(load(config_dir)?
        .withdrawals
        .get(&withdrawal_key(scope, server))
        .copied()
        .unwrap_or(0))
}

impl McpToolStore {
    fn entry(&self, scope: ToolScope<'_>, server: &str) -> Option<&Value> {
        match scope {
            ToolScope::Workspace => self.workspace.get(server),
            ToolScope::Project(path) => self.projects.get(&project_key(path))?.get(server),
        }
    }

    fn insert(&mut self, scope: ToolScope<'_>, server: &str, value: Value) {
        match scope {
            ToolScope::Workspace => {
                self.workspace.insert(server.into(), value);
            }
            ToolScope::Project(path) => {
                self.projects
                    .entry(project_key(path))
                    .or_default()
                    .insert(server.into(), value);
            }
        }
    }
}

fn store_path(config_dir: &Path) -> PathBuf {
    config_dir.join(STORE_FILENAME)
}

fn project_key(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

fn load(config_dir: &Path) -> Result<McpToolStore, String> {
    let content = match std::fs::read(store_path(config_dir)) {
        Ok(content) => content,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(McpToolStore::default()),
        Err(e) => return Err(format!("Failed to read MCP tool store: {e}")),
    };
    serde_json::from_slice(&content).map_err(|e| format!("Unreadable MCP tool store: {e}"))
}

fn save(config_dir: &Path, store: &McpToolStore) -> Result<(), String> {
    std::fs::create_dir_all(config_dir)
        .map_err(|e| format!("Failed to create config directory: {e}"))?;
    let json = serde_json::to_vec(store)
        .map_err(|e| format!("Failed to serialize MCP tool store: {e}"))?;
    std::fs::write(store_path(config_dir), json)
        .map_err(|e| format!("Failed to write MCP tool store: {e}"))
}

fn is_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

fn valid_binding(binding: &CatalogBinding, scope: ToolScope<'_>) -> bool {
    binding.binding_version == CATALOG_BINDING_VERSION
        && binding.ownership_scope == scope.identity()
        && binding.project_id.as_ref().is_none_or(|id| !id.is_empty())
        && (!matches!(scope, ToolScope::Project(_)) || binding.project_id.is_some())
        && (binding.owner == "user"
            || binding
                .owner
                .strip_prefix("pack:")
                .is_some_and(|id| !id.is_empty()))
        && binding.config_identity.algorithm == MCP_CONFIG_FINGERPRINT_ALGORITHM
        && binding.config_identity.encoding_version == MCP_CONFIG_FINGERPRINT_ENCODING_VERSION
        && is_digest(&binding.config_identity.digest)
        && !binding.credential_key.is_empty()
        && !binding.protocol_version.is_empty()
        && binding.authorization_revision == cairn_common::authorization::AUTHORITY_MODEL_VERSION
        && binding.method == "tools/list"
        && binding
            .credential_context
            .oauth
            .signed_in()
            .is_none_or(|oauth| {
                oauth
                    .issuer
                    .as_ref()
                    .is_some_and(|issuer| !issuer.is_empty())
                    && !oauth.resource.is_empty()
                    && !oauth.client_id.is_empty()
            })
}

fn valid_origin(
    origin: &CatalogOrigin,
    binding: &CatalogBinding,
    scope: ToolScope<'_>,
    server: &str,
) -> bool {
    !server.is_empty()
        && origin.server == server
        && origin.ownership_scope == binding.ownership_scope
        && origin.owner == binding.owner
        && matches!(
            origin.transport.as_str(),
            "stdio" | "http" | "sse" | "machine-service"
        )
        && !origin.endpoint.is_empty()
        && origin.protocol_version == binding.protocol_version
        && binding.credential_key
            == crate::mcp_servers::credential_key(
                server,
                match scope {
                    ToolScope::Workspace => None,
                    ToolScope::Project(path) => Some(path),
                },
            )
}

fn canonical_json(value: Value) -> Value {
    match value {
        Value::Object(map) => {
            let sorted: std::collections::BTreeMap<_, _> = map.into_iter().collect();
            Value::Object(
                sorted
                    .into_iter()
                    .map(|(k, v)| (k, canonical_json(v)))
                    .collect(),
            )
        }
        Value::Array(values) => Value::Array(values.into_iter().map(canonical_json).collect()),
        value => value,
    }
}

fn content_hash(tools: &[McpToolDef]) -> Result<String, String> {
    let value = serde_json::to_value(tools).map_err(|e| e.to_string())?;
    let bytes = serde_json::to_vec(&canonical_json(value)).map_err(|e| e.to_string())?;
    let mut digest = Sha256::new();
    digest.update(b"cairn.mcp.catalog-content.v1\0");
    digest.update(bytes);
    Ok(format!("{:x}", digest.finalize()))
}

fn bounded_value(record: &CatalogRecord) -> Result<Value, CatalogRejection> {
    if record.tools.len() > MAX_CATALOG_TOOLS {
        return Err(CatalogRejection::BoundsExceeded);
    }
    let value = serde_json::to_value(record).map_err(|_| CatalogRejection::Unreadable)?;
    if serde_json::to_vec(&value)
        .map_err(|_| CatalogRejection::Unreadable)?
        .len()
        > MAX_CATALOG_BYTES
    {
        return Err(CatalogRejection::BoundsExceeded);
    }
    Ok(value)
}

pub struct CatalogCapture<'a> {
    pub before: &'a CatalogBinding,
    pub after: &'a CatalogBinding,
    pub origin: CatalogOrigin,
    pub fetched_at_ms: u64,
    pub withdrawal_epoch: u64,
}

pub fn record_catalog(
    _guard: &CatalogGuard,
    config_dir: &Path,
    scope: ToolScope<'_>,
    server: &str,
    catalog: &McpToolCatalog,
    capture: CatalogCapture<'_>,
) -> Result<CatalogRecord, String> {
    if !valid_binding(capture.before, scope)
        || !valid_binding(capture.after, scope)
        || fingerprint_catalog_binding(capture.before) != fingerprint_catalog_binding(capture.after)
        || !valid_origin(&capture.origin, capture.before, scope, server)
        || catalog.protocol_version.as_deref() != Some(capture.before.protocol_version.as_str())
    {
        return Err("Catalog capture has unknown or disagreeing binding/origin witnesses".into());
    }
    if catalog.tools.len() > MAX_CATALOG_TOOLS {
        return Err("Catalog exceeds local tool bound".into());
    }
    let ttl_ms = effective_ttl(catalog.ttl_ms)
        .ok_or("Catalog TTL is outside the representable cacheable range")?;
    let expires_at_ms = capture.fetched_at_ms.saturating_add(ttl_ms);
    let record = CatalogRecord {
        binding_version: CATALOG_BINDING_VERSION,
        binding: capture.before.clone(),
        binding_digest: fingerprint_catalog_binding(capture.before),
        origin: capture.origin,
        content_hash: content_hash(&catalog.tools)?,
        tools: catalog.tools.clone(),
        ttl_ms,
        server_ttl_ms: catalog.ttl_ms,
        cache_scope: catalog.cache_scope.clone(),
        fetched_at_ms: capture.fetched_at_ms,
        expires_at_ms,
        withdrawn: None,
    };
    let value = bounded_value(&record).map_err(|e| format!("Invalid catalog: {e:?}"))?;
    let mut store = load(config_dir)?;
    let withdrawals = store
        .withdrawals
        .get(&withdrawal_key(scope, server))
        .copied()
        .unwrap_or(0);
    if withdrawals != capture.withdrawal_epoch {
        return Err("the server was removed while its catalog was being fetched".into());
    }
    store.insert(scope, server, value);
    save(config_dir, &store)?;
    Ok(record)
}

fn effective_ttl(server_ttl_ms: Option<u64>) -> Option<u64> {
    let ttl = server_ttl_ms.unwrap_or(DEFAULT_TTL_MS);
    i64::try_from(ttl).ok()?;
    (ttl >= MIN_TTL_MS).then_some(ttl.min(MAX_TTL_MS))
}

fn mismatched_field(actual: &CatalogBinding, expected: &CatalogBinding) -> &'static str {
    if actual.ownership_scope != expected.ownership_scope {
        "scope"
    } else if actual.project_id != expected.project_id {
        "project_id"
    } else if actual.owner != expected.owner {
        "owner"
    } else if actual.config_identity != expected.config_identity {
        "config"
    } else if actual.credential_key != expected.credential_key {
        "credential_key"
    } else if actual.credential_context != expected.credential_context {
        "credential"
    } else if actual.protocol_version != expected.protocol_version {
        "protocol"
    } else if actual.method != expected.method {
        "method"
    } else {
        "authorization_revision"
    }
}

fn verify_value_with(
    value: &Value,
    scope: ToolScope<'_>,
    server: &str,
    expected_for: impl Fn(&str) -> Option<CatalogBinding>,
    now_ms: u64,
) -> Result<CatalogRecord, CatalogRejection> {
    if serde_json::to_vec(value)
        .map_err(|_| CatalogRejection::Unreadable)?
        .len()
        > MAX_CATALOG_BYTES
        || value
            .get("tools")
            .and_then(Value::as_array)
            .is_some_and(|tools| tools.len() > MAX_CATALOG_TOOLS)
    {
        return Err(CatalogRejection::BoundsExceeded);
    }
    let record: CatalogRecord =
        serde_json::from_value(value.clone()).map_err(|_| CatalogRejection::Unreadable)?;
    if record.binding_version != CATALOG_BINDING_VERSION
        || !valid_binding(&record.binding, scope)
        || !valid_origin(&record.origin, &record.binding, scope, server)
    {
        return Err(CatalogRejection::Unreadable);
    }
    let expected = expected_for(&record.binding.protocol_version)
        .ok_or(CatalogRejection::BindingMismatch { field: "protocol" })?;
    let expected = &expected;
    if !valid_binding(expected, scope) {
        return Err(CatalogRejection::Unreadable);
    }
    let actual_digest = fingerprint_catalog_binding(&record.binding);
    if actual_digest != record.binding_digest {
        return Err(CatalogRejection::Unreadable);
    }
    if actual_digest != fingerprint_catalog_binding(expected) {
        return Err(CatalogRejection::BindingMismatch {
            field: mismatched_field(&record.binding, expected),
        });
    }
    if content_hash(&record.tools).map_err(|_| CatalogRejection::Unreadable)? != record.content_hash
    {
        return Err(CatalogRejection::ContentHashMismatch);
    }
    if !(MIN_TTL_MS..=MAX_TTL_MS).contains(&record.ttl_ms)
        || Some(record.ttl_ms) != effective_ttl(record.server_ttl_ms)
        || record.fetched_at_ms.saturating_add(record.ttl_ms) != record.expires_at_ms
    {
        return Err(CatalogRejection::Unreadable);
    }
    if record.withdrawn.is_some() {
        return Err(CatalogRejection::Withdrawn);
    }
    if now_ms < record.fetched_at_ms || now_ms >= record.expires_at_ms {
        return Err(CatalogRejection::Expired);
    }
    Ok(record)
}

pub fn verify_catalog(
    config_dir: &Path,
    scope: ToolScope<'_>,
    server: &str,
    context: &CatalogContext,
    supported_protocols: &[String],
    now_ms: u64,
) -> CatalogVerdict {
    let result = (|| {
        if server.is_empty() {
            return Err(CatalogRejection::Unreadable);
        }
        let store = load(config_dir).map_err(|_| CatalogRejection::Unreadable)?;
        let value = store
            .entry(scope, server)
            .ok_or(CatalogRejection::Missing)?;
        verify_value_with(
            value,
            scope,
            server,
            |protocol| {
                supported_protocols
                    .iter()
                    .any(|supported| supported == protocol)
                    .then(|| context.binding(protocol))
            },
            now_ms,
        )
    })();
    match result {
        Ok(record) => CatalogVerdict::Verified(Box::new(record)),
        Err(reason) => CatalogVerdict::Rejected(reason),
    }
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", tag = "state")]
pub enum CatalogInspection {
    Missing,
    Unreadable,
    #[serde(rename_all = "camelCase")]
    Recorded {
        origin: CatalogOrigin,
        fetched_at_ms: u64,
        expires_at_ms: u64,
        content_hash: String,
        tool_count: usize,
        cache_scope: Option<String>,
    },
}

pub fn inspect_catalog(config_dir: &Path, scope: ToolScope<'_>, server: &str) -> CatalogInspection {
    let Ok(store) = load(config_dir) else {
        return CatalogInspection::Unreadable;
    };
    let Some(value) = store.entry(scope, server) else {
        return CatalogInspection::Missing;
    };
    match serde_json::from_value::<CatalogRecord>(value.clone()) {
        Ok(record)
            if record.binding_version == CATALOG_BINDING_VERSION
                && content_hash(&record.tools).as_deref() == Ok(record.content_hash.as_str()) =>
        {
            CatalogInspection::Recorded {
                origin: record.origin,
                fetched_at_ms: record.fetched_at_ms,
                expires_at_ms: record.expires_at_ms,
                content_hash: record.content_hash,
                tool_count: record.tools.len(),
                cache_scope: record.cache_scope,
            }
        }
        _ => CatalogInspection::Unreadable,
    }
}

pub fn remove_server(config_dir: &Path, scope: ToolScope<'_>, server: &str) -> Result<(), String> {
    let guard = crate::catalog_lock::acquire()?;
    withdraw(&guard, config_dir, scope, server)
}

pub fn withdraw_and_unregister(
    config_dir: &Path,
    scope: ToolScope<'_>,
    server: &str,
    unregister: impl FnOnce() -> Result<(), String>,
) -> Result<(), String> {
    let guard = crate::catalog_lock::acquire()?;
    withdraw(&guard, config_dir, scope, server)?;
    unregister()
}

fn withdraw(
    _guard: &CatalogGuard,
    config_dir: &Path,
    scope: ToolScope<'_>,
    server: &str,
) -> Result<(), String> {
    let mut store = load(config_dir)?;
    match scope {
        ToolScope::Workspace => {
            store.workspace.remove(server);
        }
        ToolScope::Project(path) => {
            if let Some(servers) = store.projects.get_mut(&project_key(path)) {
                servers.remove(server);
            }
        }
    }
    let count = store
        .withdrawals
        .entry(withdrawal_key(scope, server))
        .or_insert(0);
    *count = count
        .checked_add(1)
        .ok_or("MCP catalog withdrawal count is exhausted")?;
    save(config_dir, &store)
}

#[cfg(test)]
#[path = "mcp_tools_tests.rs"]
mod tests;
