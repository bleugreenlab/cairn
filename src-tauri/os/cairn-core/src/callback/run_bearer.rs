use cairn_core_base::callback_binding::{bind_request_to_run, constant_time_eq};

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
    leases, CredentialLease, LeaseDenied, LeaseId, LeaseTerms, Presented,
};
use cairn_common::security::LeaseAudience;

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

#[doc(hidden)]
pub fn attachment_audience(attachment: &McpServer) -> Result<LeaseAudience, String> {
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
            request.origin = Some(cairn_common::protocol::DispatchOrigin::RunCredential);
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
    }?;
    place_in_job_folder(orch, request)
}

// WHY: every Claude and Codex process starts in one folder, so where a call's process started says
// nothing about whose call it is. Only the run its credential is bound to names the job.
fn place_in_job_folder(
    orch: &Orchestrator,
    request: &mut crate::callback::types::McpCallbackRequest,
) -> Result<(), String> {
    if !cairn_common::agent_start::is_folder(std::path::Path::new(&request.cwd)) {
        return Ok(());
    }
    let run_id = request
        .run_id
        .clone()
        .ok_or("this call is bound to no run, so Cairn cannot tell which job it is for")?;
    let job_id = cairn_core_base::storage::run_db_blocking({
        let (db, run_id) = (orch.db.local.clone(), run_id.clone());
        move || async move {
            db.query_opt_text("SELECT job_id FROM runs WHERE id = ?1", (run_id,))
                .await
                .map_err(|error| error.to_string())
        }
    })
    .map_err(|error| format!("could not read the job of run {run_id}: {error}"))?
    .filter(|job_id| !job_id.is_empty())
    .ok_or_else(|| format!("run {run_id} has no job, so Cairn cannot tell which folder it uses"))?;
    request.cwd = crate::scratch::ensure_job_scratch_dir(&job_id, None)
        .to_string_lossy()
        .into_owned();
    Ok(())
}

#[doc(hidden)]
pub const AGENT_MCP_ROLE: &str = "agent-mcp";

const BEARER_LIFETIME_SECS: i64 = 30 * 24 * 60 * 60;

const TOMBSTONE_RETENTION_SECS: i64 = 24 * 60 * 60;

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
    #[cfg(any(test, feature = "test-utils"))]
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
        #[cfg(any(test, feature = "test-utils"))]
        return now() + self.clock_ahead.load(Ordering::Relaxed);
        #[cfg(not(any(test, feature = "test-utils")))]
        now()
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn advance_clock(&self, by: std::time::Duration) {
        self.clock_ahead
            .fetch_add(by.as_secs() as i64, Ordering::Relaxed);
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn mint_token_for_test(
        &self,
        run_id: &str,
        node_uri: &str,
        audience: LeaseAudience,
        expires_at: i64,
        token: String,
    ) -> Result<RunBearer, BearerRefusal> {
        self.mint_token(run_id, node_uri, audience, expires_at, token)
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
