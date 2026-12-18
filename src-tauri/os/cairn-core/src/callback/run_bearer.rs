use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use rand::RngCore;
use sha2::{Digest, Sha256};

use cairn_models::session::mcp::{McpServer, McpTransport};

use crate::orchestrator::Orchestrator;
use crate::security::broker::CredentialSource;
use crate::security::lease::{
    leases, CredentialLease, LeaseAudience, LeaseDenied, LeaseId, LeaseTerms, Presented,
};

pub fn bearer_for_attachment(
    orch: &Orchestrator,
    attachment: &McpServer,
    run_id: &str,
    node_uri: &str,
) -> Result<RunBearer, String> {
    orch.run_bearers
        .mint(run_id, node_uri, attachment_audience(attachment)?)
        .map_err(|refusal| refusal.to_string())
}

pub fn bearer_for_pool(
    orch: &Orchestrator,
    attachment: &McpServer,
    server_id: &str,
) -> Result<RunBearer, String> {
    Ok(orch
        .run_bearers
        .mint_pool(server_id, attachment_audience(attachment)?))
}

#[cfg(windows)]
pub const STDIO_CREDENTIAL_ENV: &str = "CAIRN_MCP_SECRET";

#[cfg(unix)]
pub fn callback_socket_path(config_dir: &std::path::Path) -> std::path::PathBuf {
    cairn_common::lineage::socket_path(config_dir, "runner")
}

fn attachment_destination(attachment: &McpServer) -> Result<&str, String> {
    match &attachment.transport {
        McpTransport::Http { url, .. } => Ok(url),
        McpTransport::Stdio { env, .. } => env
            .get("CAIRN_CALLBACK_URL")
            .map(String::as_str)
            .ok_or_else(|| "a stdio MCP attachment names no CAIRN_CALLBACK_URL".to_string()),
    }
}

fn attachment_audience(attachment: &McpServer) -> Result<LeaseAudience, String> {
    audience_for_url(attachment_destination(attachment)?)
}

pub fn mcp_credential_env(
    attachment: &McpServer,
    bearer: &RunBearer,
) -> Result<Option<(&'static str, String)>, String> {
    match &attachment.transport {
        McpTransport::Http { .. } => {
            Err("Cairn attaches its own agents over stdio only".to_string())
        }
        #[cfg(unix)]
        McpTransport::Stdio { .. } => {
            let _ = bearer;
            Ok(None)
        }
        #[cfg(windows)]
        McpTransport::Stdio { .. } => {
            let presented = bearer
                .present(&attachment_audience(attachment)?)
                .map_err(|denied| format!("run bearer not presentable: {denied}"))?;
            Ok(Some((STDIO_CREDENTIAL_ENV, presented.expose().to_string())))
        }
    }
}

pub fn service_credential(bearer: &RunBearer, audience: &LeaseAudience) -> Result<String, String> {
    let presented = bearer
        .present(audience)
        .map_err(|denied| format!("run bearer not presentable: {denied}"))?;
    Ok(presented.expose().to_string())
}

pub fn relay_audience(executor_id: &str) -> LeaseAudience {
    LeaseAudience::process(format!("executor-relay:{executor_id}"))
}

// WHY: Codex stamps a thread even on non-pooled calls; discard it so that it cannot reattribute the authenticated run.
pub fn bind_request_to_run(
    request: &mut crate::callback::types::McpCallbackRequest,
    run_id: &str,
) -> Result<(), String> {
    request.thread_id = None;
    match request
        .run_id
        .as_deref()
        .filter(|claimed| !claimed.is_empty())
    {
        Some(claimed) if claimed != run_id => Err(format!(
            "this credential speaks for run {run_id}, and the request claims run {claimed}"
        )),
        _ => {
            request.run_id = Some(run_id.to_string());
            Ok(())
        }
    }
}

pub const POOLED_CODEX_RUN_SENTINEL: &str = "codex-pooled-app-server";

pub fn bind_request_to_pool_thread(
    pools: &crate::backends::codex::pool::CodexAppServerPool,
    bearers: &RunBearerBook,
    request: &mut crate::callback::types::McpCallbackRequest,
    server_id: &str,
) -> Result<(), String> {
    let Some(thread_id) = request
        .thread_id
        .as_deref()
        .filter(|thread| !thread.is_empty())
    else {
        return Err(format!(
            "this credential speaks for the calls on pooled Codex server {server_id}, and the \
             request names none of its threads"
        ));
    };
    let Some(binding) = pools.binding_for_server_thread(server_id, thread_id) else {
        return Err(format!(
            "thread {thread_id} is not a live call on pooled Codex server {server_id}"
        ));
    };
    if bearers.run_is_revoked(&binding.run_id) {
        return Err(format!(
            "thread {thread_id} belongs to run {}, which has finalized",
            binding.run_id
        ));
    }
    match request
        .run_id
        .as_deref()
        .filter(|claimed| !claimed.is_empty() && *claimed != POOLED_CODEX_RUN_SENTINEL)
    {
        Some(claimed) if claimed != binding.run_id => Err(format!(
            "thread {thread_id} belongs to run {}, and the request claims run {claimed}",
            binding.run_id
        )),
        _ => {
            request.run_id = Some(binding.run_id);
            Ok(())
        }
    }
}

pub fn bind_request(
    orch: &Orchestrator,
    request: &mut crate::callback::types::McpCallbackRequest,
    scope: &BearerScope,
) -> Result<(), String> {
    match scope {
        BearerScope::Run(run_id) => bind_request_to_run(request, run_id),
        BearerScope::CodexPool(server_id) => {
            bind_request_to_pool_thread(&orch.codex_pool, &orch.run_bearers, request, server_id)
        }
    }
}

pub(crate) const RUN_LESS_TOOLS: &[&str] = &[
    "read_batch",
    "read_resource",
    "read_issue_resource",
    "watch",
    "process_info",
];

fn lone_append(
    request: &crate::callback::types::McpCallbackRequest,
) -> Option<(cairn_uri::CairnResource, &serde_json::Value)> {
    if request.tool != "write" {
        return None;
    }
    let batch = request.payload.as_object()?;
    let unset = |key: &str, value: &serde_json::Value| {
        key == "changes"
            || key == cairn_common::protocol::CALLBACK_ORIGIN_KEY
            || value.is_null()
            || (key != "commit_msg" && *value == serde_json::Value::Bool(false))
    };
    if !batch.iter().all(|(key, value)| unset(key, value)) {
        return None;
    }
    let [change] = batch.get("changes")?.as_array()?.as_slice() else {
        return None;
    };
    let change = change.as_object()?;
    if change
        .keys()
        .any(|key| !matches!(key.as_str(), "target" | "mode" | "payload"))
        || change.get("mode")?.as_str()? != "append"
    {
        return None;
    }
    let target = cairn_uri::parse_uri(change.get("target")?.as_str()?)?;
    Some((target, change.get("payload")?))
}

pub(crate) fn lone_content_append(
    request: &crate::callback::types::McpCallbackRequest,
) -> Option<cairn_uri::CairnResource> {
    let (target, payload) = lone_append(request)?;
    let payload = payload.as_object()?;
    (payload.len() == 1 && payload.get("content").is_some_and(|c| c.is_string())).then_some(target)
}

pub fn is_message_collection(target: &cairn_uri::CairnResource) -> bool {
    use cairn_uri::CairnResource as R;
    match target {
        R::IssueMessages { .. } | R::NodeMessages { .. } | R::TaskMessages { .. } => true,
        R::Thread { path, .. } => matches!(
            path.iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
                .as_slice(),
            ["messages"] | ["task", _, "messages"]
        ),
        _ => false,
    }
}

fn hold_run_less(
    request: &mut crate::callback::types::McpCallbackRequest,
    holder: &str,
    also_admits: impl Fn(&crate::callback::types::McpCallbackRequest) -> bool,
) -> Result<(), String> {
    request.thread_id = None;
    if let Some(claimed) = request
        .run_id
        .as_deref()
        .filter(|claimed| !claimed.is_empty())
    {
        return Err(format!(
            "{holder} speaks for no run, and the request claims run {claimed}"
        ));
    }
    let admitted = RUN_LESS_TOOLS.contains(&request.tool.as_str())
        || lone_content_append(request).is_some_and(|target| is_message_collection(&target))
        || also_admits(request);
    if !admitted {
        return Err(format!(
            "{holder} speaks for no run: it can read cairn:// resources, watch, and post a \
             message to a /messages collection, not make this `{}` call. Make it from a Cairn \
             run, or as the operator in the desktop app",
            request.tool
        ));
    }
    request.run_id = None;
    request.origin = Some(cairn_common::protocol::DispatchOrigin::UnverifiedLocal);
    Ok(())
}

pub fn hold_to_machine_credential(
    request: &mut crate::callback::types::McpCallbackRequest,
) -> Result<(), String> {
    hold_run_less(request, "the machine credential", |_| false)
}

pub fn hold_to_run_less_process(
    request: &mut crate::callback::types::McpCallbackRequest,
) -> Result<(), String> {
    hold_run_less(request, "this process", |request| {
        lone_append(request).is_some_and(|(target, payload)| {
            matches!(target, cairn_uri::CairnResource::DevLaunchTicket)
                && payload
                    .as_object()
                    .is_some_and(|payload| payload.is_empty())
        })
    })
}

const AGENT_MCP_ROLE: &str = "agent-mcp";

const BEARER_LIFETIME_SECS: i64 = 30 * 24 * 60 * 60;

const TOMBSTONE_RETENTION_SECS: i64 = 24 * 60 * 60;

// WHY: The scrub registry is process-wide, so independent books must never reuse a registration identity.
static BEARER_SERIAL: AtomicU64 = AtomicU64::new(0);

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

pub fn audience_for_host(host: &str) -> LeaseAudience {
    let host = strip_port(host.trim());
    let unbracketed = host.trim_start_matches('[').trim_end_matches(']');
    let loopback = unbracketed.eq_ignore_ascii_case("localhost")
        || unbracketed
            .parse::<IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    if loopback {
        LeaseAudience::process(AGENT_MCP_ROLE)
    } else {
        LeaseAudience::https(host)
    }
}

pub fn audience_for_url(public_url: &str) -> Result<LeaseAudience, String> {
    let parsed = url::Url::parse(public_url)
        .map_err(|error| format!("MCP public URL {public_url:?} is not a URL: {error}"))?;
    let host = parsed
        .host_str()
        .ok_or_else(|| format!("MCP public URL {public_url:?} names no host"))?;
    Ok(audience_for_host(host))
}

fn strip_port(host: &str) -> &str {
    if let Some(rest) = host.strip_prefix('[') {
        return rest.split(']').next().unwrap_or(rest);
    }
    match host.rsplit_once(':') {
        Some((name, port))
            if !name.contains(':')
                && !port.is_empty()
                && port.bytes().all(|b| b.is_ascii_digit()) =>
        {
            name
        }
        _ => host,
    }
}

fn digest(token: &str) -> [u8; 32] {
    Sha256::digest(token.as_bytes()).into()
}

pub(crate) fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    left.iter()
        .zip(right)
        .fold(0u8, |difference, (l, r)| difference | (l ^ r))
        == 0
}

fn format_time(at: i64) -> String {
    chrono::DateTime::from_timestamp(at, 0)
        .map(|time| time.to_rfc3339())
        .unwrap_or_else(|| at.to_string())
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum BearerScope {
    Run(String),
    CodexPool(String),
}

impl BearerScope {
    pub fn run_id(&self) -> Option<&str> {
        match self {
            Self::Run(run_id) => Some(run_id),
            Self::CodexPool(_) => None,
        }
    }

    pub fn label(&self) -> String {
        match self {
            Self::Run(run_id) => format!("run {run_id}"),
            Self::CodexPool(server_id) => format!("pooled Codex server {server_id}"),
        }
    }
}

#[derive(Clone)]
pub struct RunBearer {
    scope: BearerScope,
    lease: CredentialLease,
}

impl std::fmt::Debug for RunBearer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunBearer")
            .field("scope", &self.scope)
            .field("lease", self.lease.id())
            .finish()
    }
}

impl RunBearer {
    pub fn scope(&self) -> &BearerScope {
        &self.scope
    }

    pub fn lease_id(&self) -> &LeaseId {
        self.lease.id()
    }

    pub fn audience(&self) -> &LeaseAudience {
        self.lease.audience()
    }

    pub fn present(&self, audience: &LeaseAudience) -> Result<Presented<'_>, LeaseDenied> {
        self.lease.present(audience)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedBearer {
    pub scope: BearerScope,
    pub lease_id: LeaseId,
}

impl VerifiedBearer {
    pub fn run_id(&self) -> Option<&str> {
        self.scope.run_id()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BearerRefusal {
    #[error(
        "no bearer token: Cairn's MCP endpoint serves a run that presents its bearer in an \
         `Authorization: Bearer` header"
    )]
    Missing,
    #[error("the Authorization header is not a `Bearer <token>` credential")]
    Malformed,
    #[error(
        "this bearer was not issued by this Cairn orchestrator: it belongs to a run on another \
         host, or to one from before this orchestrator restarted. Tool calls are served only \
         by the process that spawned the run"
    )]
    Unknown,
    #[error("{holder} {reason}{}; its bearer is revoked", at.map(|at| format!(" at {}", format_time(at))).unwrap_or_default())]
    Revoked {
        holder: String,
        at: Option<i64>,
        reason: String,
    },
    #[error("this bearer is bound to {bound} and was presented to {presented}")]
    Audience { bound: String, presented: String },
    #[error("the bearer for {holder} expired at {}", format_time(*at))]
    Expired { holder: String, at: i64 },
    #[error("this bearer speaks for {holder}, not one run, and this endpoint serves runs alone")]
    NotARun { holder: String },
}

struct Entry {
    scope: BearerScope,
    lease: CredentialLease,
    revoked: Option<Revocation>,
}

#[derive(Clone)]
struct Revocation {
    at: i64,
    reason: String,
}

#[derive(Default)]
struct BookState {
    entries: HashMap<[u8; 32], Entry>,
    revoked_runs: HashMap<String, Revocation>,
    #[cfg(unix)]
    roots: HashMap<BearerScope, Vec<cairn_common::lineage::RootGuard<BearerScope>>>,
}

#[derive(Default)]
pub struct RunBearerBook {
    state: Mutex<BookState>,
    #[cfg(unix)]
    lineage: cairn_common::lineage::LineageRoots<BearerScope>,
    callback_socket_live: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    clock_ahead: std::sync::atomic::AtomicI64,
}

pub struct RootRegistration {
    #[cfg(unix)]
    pending: Option<(cairn_common::lineage::PendingRoot<BearerScope>, BearerScope)>,
}

impl RootRegistration {
    pub fn none() -> Self {
        Self {
            #[cfg(unix)]
            pending: None,
        }
    }
}

impl RunBearerBook {
    fn now(&self) -> i64 {
        #[cfg(test)]
        return now() + self.clock_ahead.load(Ordering::Relaxed);
        #[cfg(not(test))]
        now()
    }

    #[cfg(test)]
    pub(crate) fn advance_clock(&self, by: std::time::Duration) {
        self.clock_ahead
            .fetch_add(by.as_secs() as i64, Ordering::Relaxed);
    }

    pub fn mint(
        &self,
        run_id: &str,
        node_uri: &str,
        audience: LeaseAudience,
    ) -> Result<RunBearer, BearerRefusal> {
        let mut bytes = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut bytes);
        let token = URL_SAFE_NO_PAD.encode(bytes);
        self.mint_token(
            run_id,
            node_uri,
            audience,
            self.now() + BEARER_LIFETIME_SECS,
            token,
        )
    }

    pub fn mint_expiring(
        &self,
        run_id: &str,
        node_uri: &str,
        audience: LeaseAudience,
        lifetime: std::time::Duration,
    ) -> Result<RunBearer, BearerRefusal> {
        let mut bytes = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut bytes);
        let token = URL_SAFE_NO_PAD.encode(bytes);
        let lifetime = (lifetime.as_secs() as i64).clamp(1, BEARER_LIFETIME_SECS);
        self.mint_token(run_id, node_uri, audience, self.now() + lifetime, token)
    }

    pub fn mint_pool(&self, server_id: &str, audience: LeaseAudience) -> RunBearer {
        let mut bytes = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut bytes);
        let token = URL_SAFE_NO_PAD.encode(bytes);
        let source = CredentialSource::CodexPoolMcpBearer {
            server_id: server_id.to_string(),
            serial: BEARER_SERIAL.fetch_add(1, Ordering::Relaxed),
        };
        let lease = leases().issue(
            LeaseTerms {
                source: &source,
                audience,
                expires_at: self.now() + BEARER_LIFETIME_SECS,
                purpose: "pooled Codex MCP bearer",
            },
            token.clone(),
        );
        let scope = BearerScope::CodexPool(server_id.to_string());
        log::info!(
            "MCP bearer {} minted for {} ({})",
            lease.id(),
            scope.label(),
            lease.audience().label()
        );
        let mut state = self.state.lock().expect("run bearer book poisoned");
        state.entries.insert(
            digest(&token),
            Entry {
                scope: scope.clone(),
                lease: lease.clone(),
                revoked: None,
            },
        );
        RunBearer { scope, lease }
    }

    fn mint_token(
        &self,
        run_id: &str,
        node_uri: &str,
        audience: LeaseAudience,
        expires_at: i64,
        token: String,
    ) -> Result<RunBearer, BearerRefusal> {
        let at = self.now();
        let mut state = self.state.lock().expect("run bearer book poisoned");
        if let Some(revocation) = state.revoked_runs.get(run_id) {
            return Err(BearerRefusal::Revoked {
                holder: format!("run {run_id}"),
                at: Some(revocation.at),
                reason: revocation.reason.clone(),
            });
        }
        let token_digest = digest(&token);
        let source = CredentialSource::RunMcpBearer {
            run_id: run_id.to_string(),
            node_uri: node_uri.to_string(),
            serial: BEARER_SERIAL.fetch_add(1, Ordering::Relaxed),
        };
        let lease = leases().issue(
            LeaseTerms {
                source: &source,
                audience,
                expires_at,
                purpose: "agent MCP bearer",
            },
            token,
        );
        log::info!(
            "MCP bearer {} minted for run {} ({})",
            lease.id(),
            run_id,
            lease.audience().label()
        );

        state.entries.retain(|_, entry| match &entry.revoked {
            Some(revocation) => revocation.at > at - TOMBSTONE_RETENTION_SECS,
            None => entry.lease.expires_at() > at - TOMBSTONE_RETENTION_SECS,
        });
        state
            .revoked_runs
            .retain(|_, revocation| revocation.at > at - TOMBSTONE_RETENTION_SECS);
        state.entries.insert(
            token_digest,
            Entry {
                scope: BearerScope::Run(run_id.to_string()),
                lease: lease.clone(),
                revoked: None,
            },
        );
        Ok(RunBearer {
            scope: BearerScope::Run(run_id.to_string()),
            lease,
        })
    }

    pub fn pending_root(&self, attachment: &McpServer, scope: BearerScope) -> RootRegistration {
        #[cfg(unix)]
        {
            RootRegistration {
                pending: matches!(attachment.transport, McpTransport::Stdio { .. })
                    .then(|| (self.lineage.pending(), scope)),
            }
        }
        #[cfg(not(unix))]
        {
            let _ = (attachment, scope);
            RootRegistration::none()
        }
    }

    pub fn mark_callback_socket_live(&self) {
        self.callback_socket_live
            .store(true, std::sync::atomic::Ordering::Release);
    }

    pub fn serves_lineage_roots(&self) -> bool {
        cfg!(unix)
            && self
                .callback_socket_live
                .load(std::sync::atomic::Ordering::Acquire)
    }

    pub fn record_root(&self, registration: RootRegistration, pid: Option<u32>) {
        #[cfg(unix)]
        {
            let Some((pending, scope)) = registration.pending else {
                return;
            };
            let Some(pid) = pid else {
                log::error!(
                    "no lineage root recorded for {}: the process has no pid",
                    scope.label()
                );
                return;
            };
            let guard = match pending.record(pid, scope.clone()) {
                Ok(guard) => guard,
                Err(error) => {
                    log::error!(
                        "no lineage root recorded for {} (pid {pid}): {error}; its callbacks will \
                         be refused",
                        scope.label()
                    );
                    return;
                }
            };
            let mut state = self.state.lock().expect("run bearer book poisoned");
            if scope
                .run_id()
                .is_some_and(|run_id| state.revoked_runs.contains_key(run_id))
            {
                drop(guard);
                return;
            }
            log::info!("lineage root pid {pid} recorded for {}", scope.label());
            state.roots.entry(scope).or_default().push(guard);
        }
        #[cfg(not(unix))]
        {
            let _ = (registration, pid);
        }
    }

    #[cfg(unix)]
    pub fn attest(&self, peer: &cairn_common::lineage::Peer) -> Result<BearerScope, String> {
        let scope = self
            .lineage
            .attest(peer, cairn_common::lineage::DEFAULT_PENDING_WAIT)
            .map_err(|refusal| refusal.to_string())?;
        if let Some(run_id) = scope.run_id() {
            if self.run_is_revoked(run_id) {
                return Err(format!("run {run_id} has finalized"));
            }
        }
        Ok(scope)
    }

    // WHY: Drop lineage roots under the book lock before publishing revocation so a new connection cannot be admitted in between.
    #[cfg(unix)]
    fn drop_roots(state: &mut BookState, scope: &BearerScope) {
        drop(state.roots.remove(scope));
    }

    pub fn run_is_revoked(&self, run_id: &str) -> bool {
        self.state
            .lock()
            .expect("run bearer book poisoned")
            .revoked_runs
            .contains_key(run_id)
    }

    pub fn verify(
        &self,
        token: &str,
        presented_to: &LeaseAudience,
    ) -> Result<VerifiedBearer, BearerRefusal> {
        let at = self.now();
        let state = self.state.lock().expect("run bearer book poisoned");
        let entry = state
            .entries
            .get(&digest(token))
            .ok_or(BearerRefusal::Unknown)?;
        if let Some(revocation) = &entry.revoked {
            return Err(BearerRefusal::Revoked {
                holder: entry.scope.label(),
                at: Some(revocation.at),
                reason: revocation.reason.clone(),
            });
        }
        let verdict = match entry.lease.present_at(presented_to, at) {
            Ok(presented) if constant_time_eq(presented.expose().as_bytes(), token.as_bytes()) => {
                Ok(VerifiedBearer {
                    scope: entry.scope.clone(),
                    lease_id: entry.lease.id().clone(),
                })
            }
            Ok(_) => Err(BearerRefusal::Unknown),
            Err(LeaseDenied::Audience {
                bound, presented, ..
            }) => Err(BearerRefusal::Audience { bound, presented }),
            Err(LeaseDenied::Expired { expired_at, .. }) => Err(BearerRefusal::Expired {
                holder: entry.scope.label(),
                at: expired_at,
            }),
            Err(LeaseDenied::Revoked { .. }) => Err(BearerRefusal::Revoked {
                holder: entry.scope.label(),
                at: None,
                reason: "had its credential revoked".to_string(),
            }),
        };
        verdict
    }

    pub fn revoke_run(&self, run_id: &str, reason: &str) -> usize {
        let at = self.now();
        let mut state = self.state.lock().expect("run bearer book poisoned");
        #[cfg(unix)]
        Self::drop_roots(&mut state, &BearerScope::Run(run_id.to_string()));
        state
            .revoked_runs
            .entry(run_id.to_string())
            .or_insert_with(|| Revocation {
                at,
                reason: reason.to_string(),
            });
        Self::revoke_scope(
            &mut state,
            &BearerScope::Run(run_id.to_string()),
            at,
            reason,
        )
    }

    pub fn revoke_pool(&self, server_id: &str, reason: &str) -> usize {
        let mut state = self.state.lock().expect("run bearer book poisoned");
        let scope = BearerScope::CodexPool(server_id.to_string());
        #[cfg(unix)]
        Self::drop_roots(&mut state, &scope);
        Self::revoke_scope(&mut state, &scope, self.now(), reason)
    }

    fn revoke_scope(state: &mut BookState, scope: &BearerScope, at: i64, reason: &str) -> usize {
        let mut revoked = 0;
        for entry in state.entries.values_mut() {
            if &entry.scope != scope || entry.revoked.is_some() {
                continue;
            }
            entry.lease.revoke();
            entry.revoked = Some(Revocation {
                at,
                reason: reason.to_string(),
            });
            log::info!(
                "MCP bearer {} for {} revoked: {}",
                entry.lease.id(),
                scope.label(),
                reason
            );
            revoked += 1;
        }
        revoked
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::security::Sanitizer;

    const NODE: &str = "cairn://p/CAIRN/4804/2/builder";

    fn token_of(bearer: &RunBearer) -> String {
        let Ok(presented) = bearer.present(bearer.audience()) else {
            panic!("a fresh bearer is presentable to its own audience");
        };
        presented.expose().to_string()
    }

    fn local() -> LeaseAudience {
        audience_for_host("127.0.0.1:3849")
    }

    #[test]
    fn a_service_credential_verifies_at_its_callback_and_is_refused_elsewhere() {
        let book = RunBearerBook::default();
        let callback = "http://127.0.0.1:3849/api/mcp";
        let bearer = book
            .mint("run-s", NODE, audience_for_url(callback).unwrap())
            .unwrap();
        let token = service_credential(&bearer, &local()).unwrap();
        assert_eq!(
            book.verify(&token, &local()).unwrap().run_id(),
            Some("run-s")
        );
        assert!(service_credential(&bearer, &audience_for_host("elsewhere.example")).is_err());

        book.revoke_run("run-s", "call ended");
        assert!(
            service_credential(&bearer, &local()).is_err(),
            "a revoked bearer must not be handed to a service"
        );
    }

    #[test]
    fn a_relay_bearer_and_a_loopback_bearer_are_each_refused_at_the_other() {
        let book = RunBearerBook::default();
        let relayed = book
            .mint("run-r", NODE, relay_audience("machine-b"))
            .unwrap();
        let token = service_credential(&relayed, &relay_audience("machine-b")).unwrap();
        assert_eq!(
            book.verify(&token, &relay_audience("machine-b"))
                .unwrap()
                .run_id(),
            Some("run-r")
        );
        assert!(matches!(
            book.verify(&token, &local()),
            Err(BearerRefusal::Audience { .. })
        ));
        assert!(matches!(
            book.verify(&token, &relay_audience("machine-c")),
            Err(BearerRefusal::Audience { .. })
        ));
        assert!(service_credential(&relayed, &local()).is_err());

        let looped = book.mint("run-l", NODE, local()).unwrap();
        let token = service_credential(&looped, &local()).unwrap();
        assert!(matches!(
            book.verify(&token, &relay_audience("machine-b")),
            Err(BearerRefusal::Audience { .. })
        ));
    }

    #[test]
    fn a_bound_request_names_its_run_alone() {
        let mut request = crate::callback::types::McpCallbackRequest::default();
        bind_request_to_run(&mut request, "run-a").unwrap();
        assert_eq!(request.run_id.as_deref(), Some("run-a"));
        let mut claimed = crate::callback::types::McpCallbackRequest {
            run_id: Some("run-b".into()),
            ..Default::default()
        };
        assert!(bind_request_to_run(&mut claimed, "run-a").is_err());
        let mut threaded = crate::callback::types::McpCallbackRequest {
            thread_id: Some("t".into()),
            ..Default::default()
        };
        bind_request_to_run(&mut threaded, "run-a").unwrap();
        assert_eq!(threaded.run_id.as_deref(), Some("run-a"));
        assert_eq!(threaded.thread_id, None);
    }

    #[test]
    fn each_bearer_names_only_its_own_run() {
        let book = RunBearerBook::default();
        let a = book.mint("run-a", NODE, local()).unwrap();
        let b = book.mint("run-b", NODE, local()).unwrap();
        assert_eq!(
            book.verify(&token_of(&a), &local()).unwrap().run_id(),
            Some("run-a")
        );
        assert_eq!(
            book.verify(&token_of(&b), &local()).unwrap().run_id(),
            Some("run-b")
        );
    }

    #[test]
    fn a_revoked_bearer_is_refused_naming_its_run_and_why() {
        let book = RunBearerBook::default();
        let bearer = book.mint("run-a", NODE, local()).unwrap();
        let token = token_of(&bearer);
        let second = book.mint("run-a", NODE, local()).unwrap();
        let other = book.mint("run-b", NODE, local()).unwrap();

        assert_eq!(book.revoke_run("run-a", "finalized (exited)"), 2);
        assert_eq!(book.revoke_run("run-a", "finalized (exited)"), 0);

        let refusal = book.verify(&token, &local()).unwrap_err();
        let BearerRefusal::Revoked { holder, at, reason } = &refusal else {
            panic!("expected a revoked refusal, got {refusal:?}");
        };
        assert_eq!(holder, "run run-a");
        assert!(at.is_some());
        assert_eq!(reason, "finalized (exited)");
        let message = refusal.to_string();
        assert!(
            message.contains("run run-a finalized (exited) at "),
            "{message}"
        );
        assert!(!message.contains(&token));
        assert!(second.present(second.audience()).is_err());
        assert!(book.verify(&token_of(&other), &local()).is_ok());
    }

    #[test]
    fn a_run_revoked_before_a_mint_refuses_it() {
        let book = RunBearerBook::default();
        assert_eq!(book.revoke_run("run-empty", "finalized (exited)"), 0);
        assert!(book.run_is_revoked("run-empty"));
        let refusal = book.mint("run-empty", NODE, local()).unwrap_err();
        assert!(
            matches!(&refusal, BearerRefusal::Revoked { holder, reason, .. }
                if holder == "run run-empty" && reason == "finalized (exited)"),
            "{refusal:?}"
        );

        let first = book.mint("run-busy", NODE, local()).unwrap();
        let token = token_of(&first);
        book.revoke_run("run-busy", "finalized (crashed)");
        assert!(book.mint("run-busy", NODE, local()).is_err());
        assert!(matches!(
            book.verify(&token, &local()),
            Err(BearerRefusal::Revoked { .. })
        ));
        assert!(!book.run_is_revoked("run-other"));
        assert!(book.mint("run-other", NODE, local()).is_ok());
    }

    #[test]
    fn a_bearer_this_book_never_minted_is_unknown() {
        let predecessor = RunBearerBook::default();
        let successor = RunBearerBook::default();
        let bearer = predecessor.mint("run-a", NODE, local()).unwrap();
        let refusal = successor.verify(&token_of(&bearer), &local()).unwrap_err();
        assert_eq!(refusal, BearerRefusal::Unknown);
        assert_eq!(
            successor.verify("not-a-token", &local()).unwrap_err(),
            BearerRefusal::Unknown
        );
    }

    #[test]
    fn a_bearer_is_refused_at_a_host_it_was_not_minted_for() {
        let book = RunBearerBook::default();
        let public = audience_for_url("https://orch.tail1234.ts.net/mcp").unwrap();
        let bearer = book.mint("run-a", NODE, public.clone()).unwrap();
        let token = token_of(&bearer);

        assert!(book
            .verify(&token, &audience_for_host("orch.tail1234.ts.net"))
            .is_ok());
        for elsewhere in ["127.0.0.1:3849", "evil.example.com"] {
            let refusal = book
                .verify(&token, &audience_for_host(elsewhere))
                .unwrap_err();
            assert!(
                matches!(refusal, BearerRefusal::Audience { .. }),
                "{elsewhere}: {refusal:?}"
            );
        }
    }

    #[test]
    fn an_expired_bearer_is_refused() {
        let book = RunBearerBook::default();
        let token = "expired-bearer-Wq84Zm19Kd62Lp37".to_string();
        book.mint_token("run-a", NODE, local(), now() - 1, token.clone())
            .unwrap();
        let refusal = book.verify(&token, &local()).unwrap_err();
        assert!(
            matches!(&refusal, BearerRefusal::Expired { holder, .. } if holder == "run run-a"),
            "{refusal:?}"
        );
    }

    #[test]
    fn a_pool_bearer_speaks_for_its_server_and_dies_with_it() {
        let book = RunBearerBook::default();
        let pool = book.mint_pool("codex-pool-7", local());
        let run = book.mint("run-a", NODE, local()).unwrap();
        let token = token_of(&pool);

        let verified = book.verify(&token, &local()).unwrap();
        assert_eq!(
            verified.scope,
            BearerScope::CodexPool("codex-pool-7".into())
        );
        assert_eq!(verified.run_id(), None);

        book.revoke_run("codex-pool-7", "finalized (exited)");
        assert!(book.verify(&token, &local()).is_ok());

        assert_eq!(book.revoke_pool("codex-pool-7", "server closed"), 1);
        book.verify(&token, &local()).unwrap_err();
        assert!(book.verify(&token_of(&run), &local()).is_ok());
    }

    #[test]
    fn only_the_windows_stdio_shim_carries_a_bearer_in_its_environment() {
        let book = RunBearerBook::default();
        let stdio = crate::config::mcp_setup::stdio_attachment(
            "/usr/bin/cairn-cmd",
            3849,
            None,
            "dev",
            None,
            "info",
        );
        let bearer = book
            .mint("run-a", NODE, attachment_audience(&stdio).unwrap())
            .unwrap();
        let stdio_credential = mcp_credential_env(&stdio, &bearer).unwrap();
        #[cfg(unix)]
        assert!(
            stdio_credential.is_none(),
            "the stdio shim reaches the lineage socket and carries no credential"
        );
        #[cfg(windows)]
        {
            let (var, value) = stdio_credential.unwrap();
            assert_eq!(var, STDIO_CREDENTIAL_ENV);
            assert_eq!(
                book.verify(&value, &local()).unwrap().run_id(),
                Some("run-a")
            );
        }

        let http = McpServer {
            name: "cairn".to_string(),
            transport: McpTransport::Http {
                url: "http://127.0.0.1:3849/mcp".to_string(),
                bearer_env: Some("FIXTURE_MCP_TOKEN".to_string()),
            },
            required_tools: Vec::new(),
        };
        mcp_credential_env(&http, &bearer).unwrap_err();
    }

    fn machine_request(tool: &str) -> crate::callback::types::McpCallbackRequest {
        crate::callback::types::McpCallbackRequest {
            tool: tool.into(),
            ..Default::default()
        }
    }

    #[test]
    fn the_machine_credential_claims_no_run_and_reaches_only_its_tools() {
        for tool in RUN_LESS_TOOLS {
            let mut request = machine_request(tool);
            hold_to_machine_credential(&mut request).unwrap();
            assert!(
                request.is_unverified_local(),
                "an admitted request carries the mark that labels and limits it"
            );
        }
        for tool in ["write", "run", "check_run", "read", "read_web", "anything"] {
            hold_to_machine_credential(&mut machine_request(tool)).unwrap_err();
        }

        let mut claiming = machine_request("read_batch");
        claiming.run_id = Some("run-a".into());
        hold_to_machine_credential(&mut claiming).unwrap_err();

        let mut threaded = machine_request("read_batch");
        threaded.thread_id = Some("thread-a".into());
        hold_to_machine_credential(&mut threaded).unwrap();
        assert_eq!(
            threaded.thread_id, None,
            "a run-less caller borrows no thread"
        );

        let mut empty = machine_request("read_batch");
        empty.run_id = Some(String::new());
        hold_to_machine_credential(&mut empty).unwrap();
        assert_eq!(empty.run_id, None);
    }

    fn write_request(
        target: &str,
        payload: serde_json::Value,
    ) -> crate::callback::types::McpCallbackRequest {
        let mut request = machine_request("write");
        request.payload = serde_json::json!({
            "changes": [{"target": target, "mode": "append", "payload": payload}]
        });
        request
    }

    #[test]
    fn the_machine_credential_writes_only_a_message() {
        let content = || serde_json::json!({"content": "hello"});
        for target in [
            "cairn://p/cairn/5949/messages",
            "cairn://p/cairn/5949/1/builder/messages",
            "cairn://p/cairn/5949/1/builder/task/review/messages",
            "cairn://p/cairn/security/messages",
            "cairn://p/cairn/security/task/review/messages",
        ] {
            hold_to_machine_credential(&mut write_request(target, content()))
                .unwrap_or_else(|refusal| panic!("{target}: {refusal}"));
        }
        for target in [
            "cairn://self-rebuild",
            "cairn://p/cairn/messages",
            "cairn://p/cairn/security",
            "cairn://p/cairn/security/db/messages",
            "file:src/lib.rs",
        ] {
            assert!(
                hold_to_machine_credential(&mut write_request(target, content())).is_err(),
                "{target}"
            );
        }
        let messages = "cairn://p/cairn/5949/1/builder/messages";
        for payload in [
            serde_json::json!({"content": "hello", "escalate": true}),
            serde_json::json!({"content": 1}),
            serde_json::json!({}),
        ] {
            assert!(
                hold_to_machine_credential(&mut write_request(messages, payload.clone())).is_err(),
                "{payload}"
            );
        }
        let mut committing = write_request(messages, content());
        committing.payload["commit_msg"] = "nope".into();
        assert!(hold_to_machine_credential(&mut committing).is_err());
    }

    #[test]
    fn a_run_less_process_may_also_ask_for_a_launch_ticket() {
        let ticket = || write_request("cairn://dev/launch-ticket", serde_json::json!({}));
        hold_to_run_less_process(&mut ticket()).unwrap();
        assert!(hold_to_machine_credential(&mut ticket()).is_err());
        assert!(hold_to_run_less_process(&mut write_request(
            "cairn://p/cairn/5949",
            serde_json::json!({"content": "x"})
        ))
        .is_err());
        assert!(hold_to_run_less_process(&mut machine_request("run")).is_err());
    }

    #[test]
    fn a_pool_request_must_name_one_of_its_own_threads() {
        let pools = crate::backends::codex::pool::CodexAppServerPool::default();
        let book = RunBearerBook::default();
        let mut threadless = crate::callback::types::McpCallbackRequest {
            run_id: Some(POOLED_CODEX_RUN_SENTINEL.into()),
            ..Default::default()
        };
        bind_request_to_pool_thread(&pools, &book, &mut threadless, "codex-pool-x").unwrap_err();
        let mut foreign = crate::callback::types::McpCallbackRequest {
            thread_id: Some("thread-elsewhere".into()),
            ..Default::default()
        };
        bind_request_to_pool_thread(&pools, &book, &mut foreign, "codex-pool-x").unwrap_err();
    }

    fn live_pooled_server() -> (
        std::sync::Arc<crate::backends::codex::pool::CodexAppServerPool>,
        std::sync::Arc<crate::backends::codex::pool::PooledAppServer>,
        crossbeam_channel::Sender<serde_json::Value>,
    ) {
        let pools =
            std::sync::Arc::new(crate::backends::codex::pool::CodexAppServerPool::default());
        let (server, stream) = crate::backends::codex::pool::testing::live_server(&pools);
        (pools, server, stream)
    }

    fn pool_thread_request(thread: &str) -> crate::callback::types::McpCallbackRequest {
        crate::callback::types::McpCallbackRequest {
            run_id: Some(POOLED_CODEX_RUN_SENTINEL.into()),
            thread_id: Some(thread.into()),
            ..Default::default()
        }
    }

    #[test]
    fn a_pool_request_is_attributed_to_its_thread_s_run() {
        let (pools, server, _stream) = live_pooled_server();
        let book = RunBearerBook::default();
        let _call =
            crate::backends::codex::pool::testing::attach_call(&server, "thread-a", "run-a", None);

        let mut own = pool_thread_request("thread-a");
        bind_request_to_pool_thread(&pools, &book, &mut own, server.id()).unwrap();
        assert_eq!(own.run_id.as_deref(), Some("run-a"));

        let mut forged = pool_thread_request("thread-a");
        forged.run_id = Some("run-b".into());
        bind_request_to_pool_thread(&pools, &book, &mut forged, server.id()).unwrap_err();

        let mut elsewhere = pool_thread_request("thread-a");
        assert!(
            bind_request_to_pool_thread(&pools, &book, &mut elsewhere, "codex-pool-other").is_err(),
            "a bearer for another server speaks for none of this one's threads"
        );
    }

    #[test]
    fn a_pool_request_for_a_finalized_run_is_refused() {
        let (pools, server, _stream) = live_pooled_server();
        let book = RunBearerBook::default();
        use crate::backends::codex::pool::testing::attach_call;
        let _ended = attach_call(&server, "thread-ended", "run-ended", None);
        let _other = attach_call(&server, "thread-other", "run-other", None);

        book.revoke_run("run-ended", "finalized (exited)");

        let mut late = pool_thread_request("thread-ended");
        bind_request_to_pool_thread(&pools, &book, &mut late, server.id()).unwrap_err();
        assert_eq!(
            late.run_id.as_deref(),
            Some(POOLED_CODEX_RUN_SENTINEL),
            "a refused request attributes nothing"
        );

        let mut neighbour = pool_thread_request("thread-other");
        bind_request_to_pool_thread(&pools, &book, &mut neighbour, server.id()).unwrap();
        assert_eq!(neighbour.run_id.as_deref(), Some("run-other"));
    }

    #[test]
    fn a_pool_request_for_a_released_thread_is_refused() {
        let (pools, server, _stream) = live_pooled_server();
        let book = RunBearerBook::default();
        use crate::backends::codex::pool::testing::attach_call;
        let (released, _notifications) =
            attach_call(&server, "thread-released", "run-released", None);
        let _other = attach_call(&server, "thread-other", "run-other", None);

        released.release();

        let mut late = pool_thread_request("thread-released");
        bind_request_to_pool_thread(&pools, &book, &mut late, server.id()).unwrap_err();
        let mut neighbour = pool_thread_request("thread-other");
        bind_request_to_pool_thread(&pools, &book, &mut neighbour, server.id()).unwrap();
        assert_eq!(neighbour.run_id.as_deref(), Some("run-other"));
    }

    #[test]
    fn bearers_appear_in_the_lease_inventory_until_revoked() {
        let book = RunBearerBook::default();
        let bearer = book.mint("run-inventory", NODE, local()).unwrap();
        let row = |id: &LeaseId| {
            leases()
                .inventory()
                .into_iter()
                .find(|record| &record.id == id)
                .expect("the bearer's lease is in the inventory")
        };
        let active = row(bearer.lease_id());
        assert_eq!(active.status, "active");
        assert!(active.scope.contains("4804"), "{}", active.scope);

        book.revoke_run("run-inventory", "finalized (exited)");
        let after = leases()
            .inventory()
            .into_iter()
            .find(|record| &record.id == bearer.lease_id());
        assert!(
            after
                .as_ref()
                .is_none_or(|record| record.status == "revoked"),
            "{:?}",
            after.map(|record| record.status)
        );
    }

    #[test]
    fn a_minted_token_is_scrubbed_and_never_debug_printed() {
        let book = RunBearerBook::default();
        let bearer = book.mint("run-a", NODE, local()).unwrap();
        let token = token_of(&bearer);
        let mut sanitizer = Sanitizer::exact();
        let header = format!("Authorization: Bearer {token}");
        let scrubbed = sanitizer.text(&header);
        assert!(!scrubbed.contains(&token), "{scrubbed}");

        let verified = book.verify(&token, &local()).unwrap();
        assert!(!format!("{verified:?}").contains(&token));
    }

    #[test]
    fn audiences_derive_from_hosts_with_or_without_ports() {
        let loopback = LeaseAudience::process(AGENT_MCP_ROLE);
        for host in [
            "127.0.0.1",
            "127.0.0.1:3849",
            "localhost:3849",
            "[::1]:3849",
            "::1",
        ] {
            assert_eq!(audience_for_host(host), loopback, "{host}");
        }
        assert_eq!(
            audience_for_host("Orch.Tail1234.ts.net:443"),
            LeaseAudience::https("orch.tail1234.ts.net")
        );
        assert_eq!(
            audience_for_url("http://127.0.0.1:3849/mcp").unwrap(),
            loopback
        );
        assert!(audience_for_url("not a url").is_err());
    }
}
