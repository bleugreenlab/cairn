use crate::callback::types::{ChangePayload, McpCallbackRequest};
use crate::orchestrator::Orchestrator;
use crate::runs::tool_use_correlation::{
    try_claim_available_tool_use_id, try_claim_tool_use_id, Claim,
};
use cairn_core_base::storage::{LocalDb, RowExt};

tokio::task_local! {
    // WHY: Nested writes scope their own input so a stored preview cannot inherit the identity of the outer apply call.
    pub static DELIVERY_INPUT: serde_json::Value;
}

tokio::task_local! {
    static DELIVERY_CALL: std::sync::Arc<tokio::sync::OnceCell<DeliveryCall>>;
    static SERVING_WRITE: ();
}

pub async fn scope_delivery<F: std::future::Future>(future: F) -> F::Output {
    DELIVERY_CALL
        .scope(std::sync::Arc::new(tokio::sync::OnceCell::new()), future)
        .await
}

pub async fn scope_write<F: std::future::Future>(future: F) -> F::Output {
    let nested = SERVING_WRITE.try_with(|_| ()).is_ok();
    let future = SERVING_WRITE.scope((), future);
    if nested || DELIVERY_CALL.try_with(|_| ()).is_err() {
        scope_delivery(future).await
    } else {
        future.await
    }
}

pub fn delivery_identity(
    request: &McpCallbackRequest,
    home_uri: &str,
) -> Option<serde_json::Value> {
    DELIVERY_INPUT
        .try_with(|input| change_identity(input, home_uri))
        .unwrap_or_else(|_| change_identity(&request.payload, home_uri))
}

#[cfg(feature = "test-utils")]
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, OnceLock,
};

#[cfg(feature = "test-utils")]
pub struct SettlementGate {
    entered: AtomicBool,
    released: AtomicBool,
    changed: tokio::sync::Notify,
}

#[cfg(feature = "test-utils")]
impl SettlementGate {
    fn new() -> Self {
        Self {
            entered: AtomicBool::new(false),
            released: AtomicBool::new(false),
            changed: tokio::sync::Notify::new(),
        }
    }

    pub async fn entered(&self) {
        while !self.entered.load(Ordering::Acquire) {
            self.changed.notified().await;
        }
    }

    pub fn release(&self) {
        self.released.store(true, Ordering::Release);
        self.changed.notify_waiters();
    }

    async fn hold(&self) {
        self.entered.store(true, Ordering::Release);
        self.changed.notify_waiters();
        while !self.released.load(Ordering::Acquire) {
            self.changed.notified().await;
        }
    }
}

#[cfg(feature = "test-utils")]
type SettlementGates = Mutex<std::collections::HashMap<(String, String), Arc<SettlementGate>>>;

#[cfg(feature = "test-utils")]
static SETTLEMENT_GATES: OnceLock<SettlementGates> = OnceLock::new();

#[cfg(feature = "test-utils")]
pub fn gate_settled_delivery(run_id: &str, tool_use_id: &str) -> Arc<SettlementGate> {
    let gate = Arc::new(SettlementGate::new());
    SETTLEMENT_GATES
        .get_or_init(Default::default)
        .lock()
        .unwrap()
        .insert(
            (run_id.to_string(), tool_use_id.to_string()),
            Arc::clone(&gate),
        );
    gate
}

#[cfg(feature = "test-utils")]
async fn hold_settled_delivery(call: &WriteCall) {
    let gate = SETTLEMENT_GATES
        .get_or_init(Default::default)
        .lock()
        .unwrap()
        .remove(&(call.run_id.clone(), call.id.clone()));
    if let Some(gate) = gate {
        gate.hold().await;
    }
}

#[cfg(not(feature = "test-utils"))]
async fn hold_settled_delivery(_call: &WriteCall) {}

#[cfg(feature = "test-utils")]
static FAILING_LEDGER_READS: OnceLock<Mutex<std::collections::HashSet<(String, String)>>> =
    OnceLock::new();

#[cfg(feature = "test-utils")]
pub fn fail_ledger_reads(run_id: &str, tool_use_id: &str) -> LedgerReadFailure {
    let key = (run_id.to_string(), tool_use_id.to_string());
    FAILING_LEDGER_READS
        .get_or_init(Default::default)
        .lock()
        .unwrap()
        .insert(key.clone());
    LedgerReadFailure(key)
}

#[cfg(feature = "test-utils")]
pub struct LedgerReadFailure((String, String));

#[cfg(feature = "test-utils")]
impl Drop for LedgerReadFailure {
    fn drop(&mut self) {
        if let Some(keys) = FAILING_LEDGER_READS.get() {
            keys.lock().unwrap().remove(&self.0);
        }
    }
}

#[cfg(feature = "test-utils")]
fn injected_read_failure(call: &WriteCall) -> Result<(), String> {
    let failing = FAILING_LEDGER_READS.get().is_some_and(|keys| {
        keys.lock()
            .unwrap()
            .contains(&(call.run_id.clone(), call.id.clone()))
    });
    if failing {
        return Err("read the write-replay ledger: injected read failure".to_string());
    }
    Ok(())
}

#[cfg(not(feature = "test-utils"))]
fn injected_read_failure(_call: &WriteCall) -> Result<(), String> {
    Ok(())
}

pub async fn invoking_write_call(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> DeliveryCall {
    if let Ok(call) = DELIVERY_CALL.try_with(|cell| cell.get().cloned()) {
        if let Some(call) = call {
            return call;
        }
        let cell = DELIVERY_CALL.with(std::sync::Arc::clone);
        return cell
            .get_or_init(|| resolve_write_call(orch, request))
            .await
            .clone();
    }
    resolve_write_call(orch, request).await
}

pub(crate) type DeliveryCall = Result<Option<WriteCall>, IdentityUnavailable>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdentityUnavailable(String);

impl std::fmt::Display for IdentityUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl IdentityUnavailable {
    pub fn message(&self) -> String {
        format!(
            "Not applied: Cairn could not establish which call this write delivery belongs to ({self}), so it could not tell whether an earlier delivery of it already took effect. Nothing was applied by this delivery; sending the same write again is safe."
        )
    }
}

async fn resolve_write_call(orch: &Orchestrator, request: &McpCallbackRequest) -> DeliveryCall {
    let Some(run_id) = request.run_id.clone() else {
        return Ok(None);
    };
    let unavailable = |what: &str, error: String| IdentityUnavailable(format!("{what}: {error}"));
    let (ctx, db) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request)
        .await
        .map_err(|error| unavailable("its run could not be resolved", error))?;
    let home_uri = match cairn_core_base::run_context::resolve_home_uri_by_run_id(&db, &ctx.run_id)
        .await
        .map_err(|error| unavailable("its run's home could not be read", error.to_string()))?
    {
        Ok(home_uri) => home_uri,
        Err(reason) => {
            log::debug!("write for run {run_id} has no home ({reason}); it cannot be guarded against replay, and any carried tool-use id is ignored");
            return Ok(None);
        }
    };
    let expected = delivery_identity(request, &home_uri);
    let input_digest = expected.as_ref().map(input_digest);
    let alias = CallAlias {
        callback_id: request
            .callback_id
            .clone()
            .filter(|id| cairn_uri::is_valid_write_id(id)),
        descriptor: expected.as_ref().and_then(descriptor_of),
    };
    // WHY: A cell child must not claim a top-level provider write with identical input.
    if crate::callback::delivery::serving_inline_child() {
        return Ok(fallback_call(run_id, input_digest, alias));
    }
    let carried = request.tool_use_id.clone().map(|id| WriteCall {
        run_id: run_id.clone(),
        id,
        source: IdentitySource::Carried,
        input_digest: input_digest.clone(),
        alias: alias.clone(),
    });
    let turn_id = orch.process_state.get_current_turn_id(&run_id);
    let transcript = match (turn_id, expected.as_ref()) {
        (Some(turn_id), Some(expected)) => {
            let matches = |name: &str, input: &serde_json::Value| {
                is_this_writes_call(name, input, expected, &home_uri)
            };
            let claim = if carried.is_some() {
                try_claim_available_tool_use_id(&db, &ctx.run_id, &turn_id, matches).await
            } else {
                try_claim_tool_use_id(&db, &ctx.run_id, &turn_id, matches).await
            };
            Some(claim.map_err(|error| {
                unavailable(
                    "the transcript's open calls could not be read",
                    error.to_string(),
                )
            })?)
        }
        _ => None,
    };
    Ok(match transcript {
        Some(Claim::One(id)) => {
            if let Some(asserted) = &carried {
                if asserted.id != id {
                    log::warn!("write identity mismatch for run {run_id}: carried tool_use_id {} disagrees with transcript {id}; using transcript", asserted.id);
                }
            }
            Some(WriteCall {
                run_id,
                id,
                source: IdentitySource::Transcript,
                input_digest,
                alias,
            })
        }
        Some(Claim::Ambiguous(count)) => {
            log::warn!("write for run {run_id} matches {count} indistinguishable open write calls; retaining carried identity if available");
            carried
        }
        _ => carried.or_else(|| fallback_call(run_id, input_digest, alias)),
    })
}

#[cfg(feature = "test-utils")]
pub async fn fallback_key_for_test(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Option<(String, Option<String>)> {
    resolve_write_call(orch, request)
        .await
        .ok()
        .flatten()
        .filter(|call| call.is_fallback())
        .map(|call| (call.id, call.input_digest))
}

fn fallback_call(
    run_id: String,
    input_digest: Option<String>,
    alias: CallAlias,
) -> Option<WriteCall> {
    let (Some(callback_id), Some(_)) = (alias.callback_id.as_deref(), input_digest.as_ref()) else {
        log::debug!("write for run {run_id} found no unanswered `write` call of its own in the transcript and carries no callback id; it cannot be guarded against replay");
        return None;
    };
    Some(WriteCall {
        id: format!("{FALLBACK_KEY_PREFIX}{callback_id}"),
        run_id,
        source: IdentitySource::Fallback,
        input_digest,
        alias,
    })
}

fn descriptor_of(identity: &serde_json::Value) -> Option<String> {
    let items: Vec<[&str; 2]> = identity
        .get("changes")?
        .as_array()?
        .iter()
        .map(|item| {
            let field = |key: &str| {
                item.get(key)
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default()
            };
            [field("target"), field("mode")]
        })
        .collect();
    serde_json::to_string(&items).ok()
}

const FILE_REPLAY_LEASE: std::time::Duration = std::time::Duration::from_secs(30);

#[doc(hidden)]
pub fn wall_clock_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

const STILL_COMPLETING: &str = "A prior delivery of this write is still completing; replay ownership could not be acquired safely.";

pub(crate) const INPUT_DIFFERS: &str = "Not applied: this write's tool-use id already has a recorded result for a different input, so that result cannot answer this call. Nothing was applied by this delivery. Read the targets before sending the write again as a new call.";

#[doc(hidden)]
pub const INPUT_UNVERIFIED: &str = "Not applied: this write's tool-use id already has a recorded result that Cairn cannot match to this input (the result was recorded before Cairn kept input digests, or this input is not a well-formed change batch), so it cannot answer this call and this delivery cannot safely apply under the same id. Nothing was applied by this delivery. Read the targets before sending the write again as a new call.";

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum Refusal {
    Differs,
    Unverified,
    LedgerUnavailable(String),
}

impl Refusal {
    pub fn message(&self) -> String {
        match self {
            Self::Differs => INPUT_DIFFERS.to_string(),
            Self::Unverified => INPUT_UNVERIFIED.to_string(),
            Self::LedgerUnavailable(error) => format!(
                "Not applied: the write-replay ledger could not be read or written ({error}), so Cairn could not tell whether an earlier delivery of this call already took effect. Nothing was applied by this delivery; sending the same write again is safe."
            ),
        }
    }
}

pub async fn answer_file_replay(
    db: &LocalDb,
    call: &WriteCall,
    changes: &[cairn_common::contract::ChangeItem],
) -> String {
    let refuse = |refusal: Refusal| {
        crate::callback::write_report::refused_delivery(changes, &refusal.message())
    };
    // WHY: Resource claims set the finalized column before their pending marker is replaced; the ownership wait alone would return the marker.
    match ledger_row(db, call).await {
        Err(error) => return refuse(Refusal::LedgerUnavailable(error)),
        Ok(Some(row)) if is_pending(&row.report) => {
            note_retransmission(call);
            let deadline = tokio::time::Instant::now() + RESOURCE_CLAIM_WAIT;
            return match await_settled_report(db, call, deadline).await {
                Some(ResourceClaim::Replayed(report)) => mark_as_replay(&report),
                Some(ResourceClaim::Refused(refusal)) => refuse(refusal),
                Some(
                    ResourceClaim::Claimed
                    | ResourceClaim::Stalled
                    | ResourceClaim::Unrecorded { .. },
                )
                | None => STILL_COMPLETING.to_string(),
            };
        }
        Ok(_) => {}
    }
    match await_file_replay_or_takeover(db, call).await {
        FileReplayClaim::Replayed(report) => mark_as_replay(&report),
        FileReplayClaim::TakenOver { owner, report } => {
            if finalize_owned_report(db, call, &owner, &report).await {
                return mark_as_replay(&report);
            }
            STILL_COMPLETING.to_string()
        }
        FileReplayClaim::Refused(refusal) => refuse(refusal),
        FileReplayClaim::Stalled => STILL_COMPLETING.to_string(),
    }
}

pub(crate) async fn await_file_replay_or_takeover(
    db: &LocalDb,
    call: &WriteCall,
) -> FileReplayClaim {
    await_file_replay_or_takeover_with_lease(db, call, FILE_REPLAY_LEASE, wall_clock_ms).await
}

async fn await_file_replay_or_takeover_with_lease(
    db: &LocalDb,
    call: &WriteCall,
    lease: std::time::Duration,
    now_ms: impl Fn() -> i64,
) -> FileReplayClaim {
    let poll_interval = std::cmp::max(
        std::time::Duration::from_millis(10),
        std::cmp::min(std::time::Duration::from_millis(50), lease / 4),
    );
    loop {
        if let Err(error) = injected_read_failure(call) {
            return FileReplayClaim::Refused(Refusal::LedgerUnavailable(error));
        }
        let row = match db.read(|conn| {
            let run_id = call.run_id.clone(); let tool_use_id = call.id.clone();
            Box::pin(async move {
                let mut rows = conn.query("SELECT report, finalized, owner_token, claimed_at, input_digest FROM write_replay_ledger WHERE run_id=?1 AND tool_use_id=?2", cairn_db::turso::params![run_id, tool_use_id]).await?;
                Ok(match rows.next().await? { Some(row) => Some((row.text(0)?, row.i64(1)? != 0, row.opt_text(2)?, row.opt_i64(3)?, row.opt_text(4)?)), None => None })
            })
        }).await {
            Ok(row) => row,
            Err(error) => {
                return FileReplayClaim::Refused(Refusal::LedgerUnavailable(format!(
                    "read the write-replay ledger: {error}"
                )))
            }
        };
        let Some((report, finalized, old_owner, claimed_at, input_digest)) = row else {
            return FileReplayClaim::Stalled;
        };
        let row = LedgerRow {
            report,
            input_digest,
        };
        if let Err(refusal) = call.verdict(&row) {
            return FileReplayClaim::Refused(refusal);
        }
        let report = row.report;
        if finalized {
            return FileReplayClaim::Replayed(report);
        }
        let (Some(old_owner), Some(claimed_at)) = (old_owner, claimed_at) else {
            return FileReplayClaim::Stalled;
        };
        let now = now_ms();
        let lease_millis = i64::try_from(lease.as_millis()).unwrap_or(i64::MAX);
        if now.saturating_sub(claimed_at) < lease_millis {
            tokio::time::sleep(poll_interval).await;
            continue;
        }
        let owner = ReplayOwner {
            token: uuid::Uuid::new_v4().to_string(),
        };
        match db.execute("UPDATE write_replay_ledger SET owner_token=?5, claimed_at=?6 WHERE run_id=?1 AND tool_use_id=?2 AND finalized=0 AND owner_token=?3 AND claimed_at=?4 AND claimed_at <= ?7",
            cairn_db::turso::params![call.run_id.clone(), call.id.clone(), old_owner, claimed_at, owner.token.clone(), now, now.saturating_sub(lease_millis)]).await {
            Ok(1) => return FileReplayClaim::TakenOver { owner, report },
            Ok(_) => continue,
            Err(error) => { log::warn!("failed to take over stalled write replay: {error}"); return FileReplayClaim::Stalled; }
        }
    }
}

pub(crate) async fn finalize_owned_report(
    db: &LocalDb,
    call: &WriteCall,
    owner: &ReplayOwner,
    report: &str,
) -> bool {
    match db.execute("UPDATE write_replay_ledger SET report=?4, finalized=1, owner_token=NULL WHERE run_id=?1 AND tool_use_id=?2 AND finalized=0 AND owner_token=?3",
        cairn_db::turso::params![call.run_id.clone(), call.id.clone(), owner.token.clone(), report.to_string()]).await {
        Ok(1) => true,
        Ok(_) => false,
        Err(error) => { log::warn!("failed to finalize owned write-replay entry: {error}"); false }
    }
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct ReplayOwner {
    token: String,
}

#[doc(hidden)]
pub enum FileReplayClaim {
    Replayed(String),
    TakenOver { owner: ReplayOwner, report: String },
    Refused(Refusal),
    Stalled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum IdentitySource {
    Carried,
    Transcript,
    Fallback,
}

#[derive(Debug, Clone, Default)]
#[doc(hidden)]
pub struct CallAlias {
    callback_id: Option<String>,
    descriptor: Option<String>,
}

pub(crate) const FALLBACK_KEY_PREFIX: &str = "cb:";

#[derive(Debug, Clone)]
pub struct WriteCall {
    run_id: String,
    id: String,
    source: IdentitySource,
    input_digest: Option<String>,
    alias: CallAlias,
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
impl WriteCall {
    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn source(&self) -> IdentitySource {
        self.source
    }

    pub fn input_digest(&self) -> Option<&str> {
        self.input_digest.as_deref()
    }
}

impl WriteCall {
    fn verdict(&self, row: &LedgerRow) -> Result<(), Refusal> {
        match (self.source, &self.input_digest, &row.input_digest) {
            (_, Some(mine), Some(recorded)) if mine == recorded => Ok(()),
            (_, Some(_), Some(_)) => Err(Refusal::Differs),
            (IdentitySource::Transcript, Some(_), None) => Ok(()),
            _ => Err(Refusal::Unverified),
        }
    }

    pub fn tool_use_id(&self) -> &str {
        &self.id
    }

    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn has_input_digest_for_test(&self) -> bool {
        self.input_digest.is_some()
    }

    pub fn is_fallback(&self) -> bool {
        self.source == IdentitySource::Fallback
    }

    pub fn stalled_error(&self, waited: std::time::Duration) -> String {
        let waited = if waited < std::time::Duration::from_secs(1) {
            format!("{} ms", waited.as_millis())
        } else {
            format!("{} seconds", waited.as_secs())
        };
        let mut error = format!(
            "A previous delivery claimed this resource write but did not settle within {waited}. Nothing was applied again because the first delivery may already have produced side effects."
        );
        let number = crate::callback::delivery::current_delivery()
            .and_then(|delivery| delivery.snapshot().call_number);
        let client_id = self.alias.callback_id.as_deref();
        if let Some(path) = crate::callback::calls::write_path(client_id, number, &self.id) {
            error.push_str(&format!(
                " Read `cairn:~/{path}` for its outcome before repeating any part of this write."
            ));
        }
        error
    }

    pub fn register_found(&self, orch: &Orchestrator) -> WriteRegistration {
        orch.write_stops.enter(
            &self.run_id,
            &self.id,
            crate::callback::delivery::current_delivery().unwrap_or_default(),
        )
    }
}

#[derive(Clone)]
pub struct WriteReplayProbe {
    db: std::sync::Arc<LocalDb>,
    call: WriteCall,
}

impl std::fmt::Debug for WriteReplayProbe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriteReplayProbe")
            .field("call", &self.call)
            .finish_non_exhaustive()
    }
}

impl WriteReplayProbe {
    pub fn new(db: std::sync::Arc<LocalDb>, call: WriteCall) -> Self {
        Self { db, call }
    }

    pub(crate) async fn published_under_guard(
        &self,
        _guard: &crate::orchestrator::JjStoreGuard,
    ) -> Result<bool, String> {
        recorded_report_checked(&self.db, &self.call)
            .await
            .map(|report| report.is_some())
            .map_err(|error| Refusal::LedgerUnavailable(error).message())
    }
}

pub fn is_this_writes_call(
    name: &str,
    input: &serde_json::Value,
    expected: &serde_json::Value,
    home_uri: &str,
) -> bool {
    (name == "write" || name.ends_with("__write"))
        && change_identity(input, home_uri).is_some_and(|identity| &identity == expected)
}

#[doc(hidden)]
pub fn change_identity(input: &serde_json::Value, home_uri: &str) -> Option<serde_json::Value> {
    let mut input = input.clone();
    if input.get("from").is_some() {
        cairn_common::protocol::strip_client_injected_arguments(&mut input);
        if let Some(fields) = input.as_object_mut() {
            fields.remove(cairn_common::protocol::CALLBACK_ORIGIN_KEY);
        }
        return Some(input);
    }
    cairn_common::change_validation::normalize_change_value(&mut input);
    let mut payload = serde_json::from_value::<ChangePayload>(input).ok()?;
    for item in &mut payload.changes {
        if let Some(resolved) =
            cairn_core_base::resource_support::home::resolve_home_relative_against(
                home_uri,
                &item.target,
            )
        {
            item.target = resolved;
        }
    }
    serde_json::to_value(payload).ok()
}

#[doc(hidden)]
pub fn input_digest(identity: &serde_json::Value) -> String {
    fn canonical(value: &serde_json::Value) -> serde_json::Value {
        match value {
            serde_json::Value::Object(map) => {
                let mut entries: Vec<_> = map.iter().collect();
                entries.sort_by(|a, b| a.0.cmp(b.0));
                serde_json::Value::Object(
                    entries
                        .into_iter()
                        .map(|(key, value)| (key.clone(), canonical(value)))
                        .collect(),
                )
            }
            serde_json::Value::Array(items) => {
                serde_json::Value::Array(items.iter().map(canonical).collect())
            }
            other => other.clone(),
        }
    }
    use sha2::Digest;
    hex::encode(sha2::Sha256::digest(
        canonical(identity).to_string().as_bytes(),
    ))
}

pub const RESOURCE_PENDING: &str = "__cairn_write_resource_pending__";

pub async fn checkpoint_blocking_report(
    db: &LocalDb,
    call: &WriteCall,
    ordinary_claim: LedgerClaim,
    report: &str,
) -> Result<(), String> {
    let checkpoint = if ordinary_claim == LedgerClaim::Claimed {
        report.to_string()
    } else {
        format!("{RESOURCE_PENDING}\n{report}")
    };
    let updated = db.execute(
        "UPDATE write_replay_ledger SET report=?3 WHERE run_id=?1 AND tool_use_id=?2 AND (report=?4 OR ?5=1) AND input_digest IS ?6",
        cairn_db::turso::params![
            call.run_id.clone(), call.id.clone(), checkpoint.clone(), RESOURCE_PENDING,
            i64::from(ordinary_claim == LedgerClaim::Claimed), call.input_digest.clone(),
        ],
    ).await.map_err(|e| e.to_string())?;
    let saved = updated == 1
        || db.execute(
            "INSERT OR IGNORE INTO write_replay_ledger(run_id,tool_use_id,report,created_at,input_digest) VALUES(?1,?2,?3,?4,?5)",
            cairn_db::turso::params![
                call.run_id.clone(), call.id.clone(), checkpoint,
                chrono::Utc::now().timestamp_millis(), call.input_digest.clone(),
            ],
        ).await.map_err(|e| e.to_string())? == 1;
    if saved {
        Ok(())
    } else {
        Err("Could not checkpoint the blocking write report".to_string())
    }
}

pub async fn update_blocking_checkpoint(
    db: &LocalDb,
    call: &WriteCall,
    ordinary_claim: LedgerClaim,
    report: &str,
) -> Result<(), String> {
    let saved = if ordinary_claim == LedgerClaim::Claimed {
        db.execute(
            "UPDATE write_replay_ledger SET report=?3 WHERE run_id=?1 AND tool_use_id=?2",
            cairn_db::turso::params![call.run_id.clone(), call.id.clone(), report.to_string()],
        )
        .await
        .map_err(|e| e.to_string())?
            == 1
    } else {
        db.execute(
            "UPDATE write_replay_ledger SET report=?3
             WHERE run_id=?1 AND tool_use_id=?2 AND substr(report, 1, length(?4)) = ?4",
            cairn_db::turso::params![
                call.run_id.clone(),
                call.id.clone(),
                format!("{RESOURCE_PENDING}\n{report}"),
                RESOURCE_PENDING,
            ],
        )
        .await
        .map_err(|e| e.to_string())?
            == 1
    };
    if saved {
        Ok(())
    } else {
        Err("Could not update the blocking write checkpoint with the tasks it created".to_string())
    }
}

pub(crate) async fn complete_blocking_report(
    db: &LocalDb,
    run_id: &str,
    tool_use_id: &str,
    blocking: cairn_core_base::resource_support::blocking::BlockingResult,
) -> Result<String, String> {
    let original = db
        .query_opt_text(
            "SELECT report FROM write_replay_ledger WHERE run_id=?1 AND tool_use_id=?2",
            cairn_db::turso::params![run_id, tool_use_id],
        )
        .await
        .map_err(|e| e.to_string())?;
    replace_blocking_payload(original.as_deref(), blocking)
}

pub fn blocking_checkpoint_report(report: &str) -> Option<&str> {
    let report = report
        .strip_prefix(RESOURCE_PENDING)
        .unwrap_or(report)
        .trim_start();
    (!report.is_empty()).then_some(report)
}

#[doc(hidden)]
pub fn replace_blocking_payload(
    original: Option<&str>,
    blocking: cairn_core_base::resource_support::blocking::BlockingResult,
) -> Result<String, String> {
    let original = original.and_then(blocking_checkpoint_report);
    let (mut report, suffix) = match original {
        Some(original) => {
            let mut stream =
                serde_json::Deserializer::from_str(original).into_iter::<serde_json::Value>();
            let report = stream
                .next()
                .ok_or("Missing blocking write report")?
                .map_err(|e| format!("Invalid blocking write report: {e}"))?;
            if !report
                .get("applied")
                .is_some_and(serde_json::Value::is_array)
            {
                return Err("Blocking write report has no applied array".to_string());
            }
            (report, &original[stream.byte_offset()..])
        }
        None => (
            serde_json::to_value(crate::callback::write_report::empty_change_report(
                Vec::new(),
                Vec::new(),
                None,
                false,
                false,
            ))
            .map_err(|e| e.to_string())?,
            "",
        ),
    };
    report["blocking"] = serde_json::to_value(blocking).map_err(|e| e.to_string())?;
    Ok(format!(
        "{}{suffix}",
        serde_json::to_string(&report).map_err(|e| e.to_string())?
    ))
}

#[doc(hidden)]
pub enum ResourceClaim {
    Claimed,
    Replayed(String),
    Refused(Refusal),
    Stalled,
    Unrecorded {
        reason: String,
        // WHY: A timed-out insert can still land; the cutoff prevents settlement from touching a later claim.
        admitted_by_ms: i64,
    },
}

#[doc(hidden)]
pub const RESOURCE_CLAIM_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

pub fn collision_wait(remaining: Option<std::time::Duration>) -> std::time::Duration {
    remaining.map_or(RESOURCE_CLAIM_WAIT, |left| left.min(RESOURCE_CLAIM_WAIT))
}

pub async fn claim_resource_call(
    db: &LocalDb,
    call: &WriteCall,
    remaining: Option<std::time::Duration>,
) -> ResourceClaim {
    claim_resource_call_with_timeout(db, call, collision_wait(remaining)).await
}

fn note_retransmission(call: &WriteCall) {
    if let Some(delivery) = crate::callback::delivery::current_delivery() {
        delivery.note_retransmission(&call.id);
    }
}

async fn claim_resource_call_with_timeout(
    db: &LocalDb,
    call: &WriteCall,
    timeout: std::time::Duration,
) -> ResourceClaim {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        match try_record_report(db, call, RESOURCE_PENDING).await {
            Ok(LedgerClaim::Claimed) => return ResourceClaim::Claimed,
            Ok(LedgerClaim::NotClaimed) => note_retransmission(call),
            Err(error) => return ResourceClaim::Refused(Refusal::LedgerUnavailable(error)),
        }
        if let Some(claim) = await_settled_report(db, call, deadline).await {
            return claim;
        }
        if tokio::time::Instant::now() >= deadline {
            return ResourceClaim::Stalled;
        }
    }
}

const FALLBACK_CLAIM_BOUND: std::time::Duration = std::time::Duration::from_secs(2);

pub async fn write_outcome_fallback_claim(
    db: &LocalDb,
    call: &WriteCall,
    remaining: Option<std::time::Duration>,
) -> ResourceClaim {
    let started = tokio::time::Instant::now();
    let bound = remaining.map_or(FALLBACK_CLAIM_BOUND, |left| left.min(FALLBACK_CLAIM_BOUND));
    let admitted_by_ms = chrono::Utc::now().timestamp_millis()
        + i64::try_from(bound.as_millis()).unwrap_or(i64::MAX / 2);
    let unrecorded = |reason: String| ResourceClaim::Unrecorded {
        reason,
        admitted_by_ms,
    };
    match tokio::time::timeout(bound, try_record_report(db, call, RESOURCE_PENDING)).await {
        Ok(Ok(LedgerClaim::Claimed)) => ResourceClaim::Claimed,
        Ok(Ok(LedgerClaim::NotClaimed)) => {
            note_retransmission(call);
            let left = remaining.map(|left| left.saturating_sub(started.elapsed()));
            let deadline = tokio::time::Instant::now() + collision_wait(left);
            await_settled_report(db, call, deadline)
                .await
                .unwrap_or_else(|| unrecorded("its row vanished".to_string()))
        }
        Ok(Err(error)) => unrecorded(error),
        Err(_) => unrecorded(format!(
            "the outcome record was not written within {} ms",
            bound.as_millis()
        )),
    }
}

pub(crate) async fn seal_unrecorded_row(
    db: &LocalDb,
    call: &WriteCall,
    admitted_by_ms: i64,
    report: &str,
) -> bool {
    try_seal_unrecorded_row(db, call, admitted_by_ms, report, FALLBACK_CLAIM_BOUND)
        .await
        .unwrap_or(false)
}

pub(crate) async fn seal_unrecorded_within(
    db: &std::sync::Arc<LocalDb>,
    call: &WriteCall,
    admitted_by_ms: i64,
    report: &str,
    answer_deadline: Option<tokio::time::Instant>,
) -> bool {
    let bound = answer_deadline
        .map(|deadline| deadline.saturating_duration_since(tokio::time::Instant::now()))
        .map_or(FALLBACK_CLAIM_BOUND, |left| left.min(FALLBACK_CLAIM_BOUND));
    if !bound.is_zero() {
        if let Some(sealed) = try_seal_unrecorded_row(db, call, admitted_by_ms, report, bound).await
        {
            return sealed;
        }
    }
    spawn_unrecorded_seal(db.clone(), call.clone(), admitted_by_ms, report.to_string());
    false
}

fn spawn_unrecorded_seal(
    db: std::sync::Arc<LocalDb>,
    call: WriteCall,
    admitted_by_ms: i64,
    report: String,
) {
    match tokio::runtime::Handle::try_current() {
        Ok(runtime) => {
            cairn_common::task::spawn_on(&runtime, async move {
                seal_unrecorded_row(&db, &call, admitted_by_ms, &report).await;
            });
        }
        Err(_) => log::warn!(
            "an unrecorded write ended outside a runtime; a row its claim may have left stays pending"
        ),
    }
}

async fn try_seal_unrecorded_row(
    db: &LocalDb,
    call: &WriteCall,
    admitted_by_ms: i64,
    report: &str,
    bound: std::time::Duration,
) -> Option<bool> {
    let update = db.execute(
        "UPDATE write_replay_ledger SET report=?3
         WHERE run_id=?1 AND tool_use_id=?2 AND substr(report, 1, length(?4)) = ?4 AND created_at <= ?5",
        cairn_db::turso::params![
            call.run_id.clone(),
            call.id.clone(),
            report.to_string(),
            RESOURCE_PENDING,
            admitted_by_ms
        ],
    );
    match tokio::time::timeout(bound, update).await {
        Ok(Ok(1)) => Some(true),
        Ok(Ok(_)) => Some(false),
        Ok(Err(error)) => {
            log::info!(
                "an unrecorded write could not settle a row its claim may have left: {error}"
            );
            Some(false)
        }
        Err(_) => {
            log::info!(
                "an unrecorded write could not settle a row its claim may have left within {} ms",
                bound.as_millis()
            );
            None
        }
    }
}

async fn await_settled_report(
    db: &LocalDb,
    call: &WriteCall,
    deadline: tokio::time::Instant,
) -> Option<ResourceClaim> {
    loop {
        let row = match ledger_row(db, call).await {
            Ok(Some(row)) => row,
            Ok(None) => return None,
            Err(error) => return Some(ResourceClaim::Refused(Refusal::LedgerUnavailable(error))),
        };
        if let Err(refusal) = call.verdict(&row) {
            return Some(ResourceClaim::Refused(refusal));
        }
        if !is_pending(&row.report) {
            return Some(ResourceClaim::Replayed(row.report));
        }
        if tokio::time::Instant::now() >= deadline {
            return Some(ResourceClaim::Stalled);
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

pub async fn recorded_write_report(
    db: &LocalDb,
    run_id: &str,
    tool_use_id: &str,
    recorded_input: &serde_json::Value,
) -> Option<String> {
    let home_uri = cairn_core_base::run_context::lookup_home_uri_by_run_id(db, run_id)
        .await
        .ok()?;
    let call = WriteCall {
        run_id: run_id.to_string(),
        id: tool_use_id.to_string(),
        source: IdentitySource::Carried,
        input_digest: Some(input_digest(&change_identity(recorded_input, &home_uri)?)),
        alias: CallAlias::default(),
    };
    replayable_report_checked(db, &call)
        .await
        .ok()
        .flatten()
        .filter(|report| !is_pending(report))
}

#[cfg(feature = "test-utils")]
pub async fn record_write_report_for_test(
    db: &LocalDb,
    run_id: &str,
    tool_use_id: &str,
    input: &serde_json::Value,
    report: &str,
) {
    let home_uri = cairn_core_base::run_context::lookup_home_uri_by_run_id(db, run_id)
        .await
        .expect("the run has a home");
    let identity = change_identity(input, &home_uri).expect("the input is a change batch");
    let call = WriteCall {
        run_id: run_id.to_string(),
        id: tool_use_id.to_string(),
        source: IdentitySource::Carried,
        input_digest: Some(input_digest(&identity)),
        alias: CallAlias::default(),
    };
    assert_eq!(
        try_record_report(db, &call, report).await,
        Ok(LedgerClaim::Claimed)
    );
}

pub async fn replayable_report_checked(
    db: &LocalDb,
    call: &WriteCall,
) -> Result<Option<String>, String> {
    let row = ledger_row(db, call)
        .await
        .map_err(|error| Refusal::LedgerUnavailable(error).message())?;
    match row {
        Some(row) => call
            .verdict(&row)
            .map(|()| Some(row.report))
            .map_err(|refusal| refusal.message()),
        None => Ok(None),
    }
}

pub async fn recorded_report_checked(
    db: &LocalDb,
    call: &WriteCall,
) -> Result<Option<String>, String> {
    ledger_row(db, call)
        .await
        .map(|row| row.map(|row| row.report))
}

struct LedgerRow {
    report: String,
    input_digest: Option<String>,
}

async fn ledger_row(db: &LocalDb, call: &WriteCall) -> Result<Option<LedgerRow>, String> {
    injected_read_failure(call)?;
    let (run_id, tool_use_id) = (call.run_id.clone(), call.id.clone());
    db.read(|conn| {
        let (run_id, tool_use_id) = (run_id.clone(), tool_use_id.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT report, input_digest FROM write_replay_ledger
                     WHERE run_id = ?1 AND tool_use_id = ?2",
                    cairn_db::turso::params![run_id, tool_use_id],
                )
                .await?;
            match rows.next().await? {
                Some(row) => Ok(Some(LedgerRow {
                    report: row.text(0)?,
                    input_digest: row.opt_text(1)?,
                })),
                None => Ok(None),
            }
        })
    })
    .await
    .map_err(|error| format!("read the write-replay ledger: {error}"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LedgerClaim {
    Claimed,
    NotClaimed,
}

pub async fn record_report(db: &LocalDb, call: &WriteCall, report: &str) -> LedgerClaim {
    try_record_report(db, call, report)
        .await
        .unwrap_or_else(|error| {
            log::warn!("failed to record write-replay ledger entry: {error}");
            LedgerClaim::NotClaimed
        })
}

async fn try_record_report(
    db: &LocalDb,
    call: &WriteCall,
    report: &str,
) -> Result<LedgerClaim, String> {
    let (run_id, tool_use_id, report) = (call.run_id.clone(), call.id.clone(), report.to_string());
    let now = chrono::Utc::now().timestamp_millis();
    let inserted = db
        .execute(
            "INSERT OR IGNORE INTO write_replay_ledger(run_id, tool_use_id, report, created_at, input_digest, callback_id, descriptor)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            cairn_db::turso::params![run_id, tool_use_id, report.clone(), now, call.input_digest.clone(), call.alias.callback_id.clone(), call.alias.descriptor.clone()],
        )
        .await
        .map_err(|error| format!("record the write-replay ledger: {error}"))?;
    if inserted != 1 {
        return Ok(LedgerClaim::NotClaimed);
    }
    if let Some(delivery) = crate::callback::delivery::current_delivery() {
        delivery.note_recorded(&call.id);
    }
    if report != RESOURCE_PENDING {
        hold_settled_delivery(call).await;
    }
    Ok(LedgerClaim::Claimed)
}

pub async fn finalize_report(db: &LocalDb, call: &WriteCall, report: &str) {
    let (run_id, tool_use_id, report) = (call.run_id.clone(), call.id.clone(), report.to_string());
    if let Err(error) = db
        .execute(
            "UPDATE write_replay_ledger SET report = ?3
             WHERE run_id = ?1 AND tool_use_id = ?2",
            cairn_db::turso::params![run_id, tool_use_id, report],
        )
        .await
    {
        log::warn!("failed to finalize write-replay ledger entry: {error}");
    } else {
        hold_settled_delivery(call).await;
    }
}

pub fn mark_as_replay(report: &str) -> String {
    let Ok(mut value) = serde_json::from_str::<serde_json::Value>(report) else {
        return report.to_string();
    };
    let Some(object) = value.as_object_mut() else {
        return report.to_string();
    };
    object.insert(
        "replayed".to_string(),
        serde_json::Value::String(
            "This write was delivered more than once. The report below is the one the first \
             delivery produced; nothing was applied a second time."
                .to_string(),
        ),
    );
    serde_json::to_string(&value).unwrap_or_else(|_| report.to_string())
}

pub const NOT_REACHED: &str = "not applied: the write was stopped before this item";
const NOT_CONFIRMED: &str =
    "not confirmed: the write was stopped while this item ran; read its target before retrying";
const NOT_COMMITTED: &str =
    "not applied: the write was stopped before its file changes were committed";

type Deliveries = std::collections::HashMap<
    (String, String),
    Vec<std::sync::Arc<crate::callback::delivery::Delivery>>,
>;

pub fn stopped_unclaimed_report(
    payload: &ChangePayload,
    applied: &[crate::callback::write_report::AppliedChange],
    failures: &[crate::callback::write_report::ChangeFailure],
    atomic: bool,
) -> String {
    use crate::callback::target::{target_family, TargetFamily};
    let file_items: std::collections::HashSet<usize> = payload
        .changes
        .iter()
        .enumerate()
        .filter(|(_, item)| matches!(target_family(&item.target), Ok(TargetFamily::File)))
        .map(|(index, _)| index)
        .collect();
    let applied: Vec<_> = applied
        .iter()
        .filter(|change| !file_items.contains(&change.index))
        .cloned()
        .collect();
    let partial_success = !applied.is_empty() && !failures.is_empty();
    let report = crate::callback::write_report::empty_change_report(
        applied,
        failures.to_vec(),
        None,
        partial_success,
        atomic,
    );
    use crate::callback::delivery::ItemState;
    let Ok(mut value) = serde_json::to_value(&report) else {
        return String::new();
    };
    let items: Vec<(String, String)> = payload
        .changes
        .iter()
        .map(|item| {
            (
                item.target.clone(),
                crate::callback::write_report::mode_name(item.mode).to_string(),
            )
        })
        .collect();
    mark_unsettled(&mut value, &items, |index| {
        if file_items.contains(&index) {
            (ItemState::NotApplied, NOT_COMMITTED.to_string())
        } else {
            (ItemState::NotStarted, NOT_REACHED.to_string())
        }
    });
    serde_json::to_string(&value).unwrap_or_default()
}

#[derive(Default)]
pub struct WriteStops {
    deliveries: std::sync::Mutex<Deliveries>,
}

pub struct WriteRegistration {
    stops: std::sync::Arc<WriteStops>,
    key: (String, String),
    delivery: std::sync::Arc<crate::callback::delivery::Delivery>,
}

impl Drop for WriteRegistration {
    fn drop(&mut self) {
        let mut deliveries = self.stops.deliveries();
        if let Some(entries) = deliveries.get_mut(&self.key) {
            if let Some(position) = entries
                .iter()
                .position(|entry| std::sync::Arc::ptr_eq(entry, &self.delivery))
            {
                entries.swap_remove(position);
            }
            if entries.is_empty() {
                deliveries.remove(&self.key);
            }
        }
    }
}

impl WriteStops {
    fn deliveries(&self) -> std::sync::MutexGuard<'_, Deliveries> {
        self.deliveries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    #[doc(hidden)]
    pub fn enter(
        self: &std::sync::Arc<Self>,
        run_id: &str,
        tool_use_id: &str,
        delivery: std::sync::Arc<crate::callback::delivery::Delivery>,
    ) -> WriteRegistration {
        let key = (run_id.to_string(), tool_use_id.to_string());
        self.deliveries()
            .entry(key.clone())
            .or_default()
            .push(delivery.clone());
        WriteRegistration {
            stops: self.clone(),
            key,
            delivery,
        }
    }

    pub(crate) fn raise(&self, run_id: &str) -> usize {
        let deliveries = self.deliveries();
        let mut raised = 0;
        for ((run, _), entries) in deliveries.iter() {
            if run == run_id {
                for delivery in entries {
                    delivery.raise_stop();
                    raised += 1;
                }
            }
        }
        raised
    }

    pub fn is_raised(&self, run_id: &str, tool_use_id: &str) -> bool {
        self.deliveries()
            .get(&(run_id.to_string(), tool_use_id.to_string()))
            .is_some_and(|entries| entries.iter().any(|delivery| delivery.stop_requested()))
    }

    pub(crate) fn serves_run(&self, run_id: &str) -> bool {
        self.deliveries().keys().any(|(run, _)| run == run_id)
    }

    pub(crate) fn is_applying(&self, run_id: &str, tool_use_id: &str) -> bool {
        self.deliveries()
            .contains_key(&(run_id.to_string(), tool_use_id.to_string()))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommitPhase {
    Interpreting,
    Committing,
    Resolved,
}

pub struct ResourceWriteProgress {
    db: std::sync::Arc<LocalDb>,
    call: WriteCall,
    items: Vec<(String, String)>,
    file_items: std::collections::HashSet<usize>,
    atomic: bool,
    delivery: std::sync::Arc<crate::callback::delivery::Delivery>,
    applied: Vec<crate::callback::write_report::AppliedChange>,
    failures: Vec<crate::callback::write_report::ChangeFailure>,
    commit: Option<crate::callback::write_report::CommitReport>,
    phase: CommitPhase,
    in_flight: Option<usize>,
    armed: bool,
    recorded: bool,
    admitted_by_ms: i64,
    answer_deadline: Option<tokio::time::Instant>,
}

impl ResourceWriteProgress {
    pub fn claimed(
        orch: &Orchestrator,
        call: &WriteCall,
        payload: &ChangePayload,
        atomic: bool,
    ) -> Self {
        use crate::callback::target::{target_family, TargetFamily};
        Self {
            db: orch.db.local.clone(),
            call: call.clone(),
            items: payload
                .changes
                .iter()
                .map(|item| {
                    (
                        item.target.clone(),
                        crate::callback::write_report::mode_name(item.mode).to_string(),
                    )
                })
                .collect(),
            file_items: payload
                .changes
                .iter()
                .enumerate()
                .filter(|(_, item)| matches!(target_family(&item.target), Ok(TargetFamily::File)))
                .map(|(index, _)| index)
                .collect(),
            atomic,
            delivery: crate::callback::delivery::current_delivery().unwrap_or_default(),
            applied: Vec::new(),
            failures: Vec::new(),
            commit: None,
            phase: CommitPhase::Interpreting,
            in_flight: None,
            armed: true,
            recorded: true,
            admitted_by_ms: i64::MAX,
            answer_deadline: None,
        }
        .fed()
    }

    pub fn unrecorded(
        orch: &Orchestrator,
        call: &WriteCall,
        payload: &ChangePayload,
        atomic: bool,
        admitted_by_ms: i64,
        answer_deadline: Option<tokio::time::Instant>,
    ) -> Self {
        let mut progress = Self::claimed(orch, call, payload, atomic);
        progress.recorded = false;
        progress.admitted_by_ms = admitted_by_ms;
        progress.answer_deadline = answer_deadline;
        progress
    }

    async fn seal_unrecorded(&self, report: &str) {
        if seal_unrecorded_within(
            &self.db,
            &self.call,
            self.admitted_by_ms,
            report,
            self.answer_deadline,
        )
        .await
        {
            self.delivery.note_recorded(&self.call.id);
        }
    }

    fn fed(self) -> Self {
        self.feed();
        self
    }

    fn feed(&self) {
        use crate::callback::delivery::ItemState;
        let delivery = &self.delivery;
        delivery.note_items(self.items.len());
        let committed = self.phase == CommitPhase::Resolved;
        for change in &self.applied {
            let file = self.file_items.contains(&change.index);
            if !file || committed {
                delivery.note_item(change.index, ItemState::Applied);
            }
            if !file {
                delivery.note_detail(change.index, &change.summary);
            }
        }
        for failure in &self.failures {
            delivery.note_item(failure.index, ItemState::Failed);
        }
        match self.in_flight {
            Some(index) => delivery.note_dispatched(&[index]),
            None => delivery.note_returned(),
        }
        if self.phase == CommitPhase::Committing {
            for &index in &self.file_items {
                if !self.failures.iter().any(|failure| failure.index == index) {
                    delivery.note_item(index, ItemState::Running);
                }
            }
        }
        if let Some(sha) = self
            .commit
            .as_ref()
            .and_then(|commit| commit.sha.as_deref())
        {
            delivery.note_commit(sha);
        }
    }

    #[must_use]
    pub fn begin(
        &mut self,
        index: usize,
        admitted: &[usize],
        applied: &[crate::callback::write_report::AppliedChange],
        failures: &[crate::callback::write_report::ChangeFailure],
    ) -> bool {
        if !self.delivery.admit(admitted) {
            return false;
        }
        self.applied = applied.to_vec();
        self.failures = failures.to_vec();
        self.in_flight = Some(index);
        self.feed();
        true
    }

    pub fn exclude_branch_items(&mut self, indices: &[usize]) {
        self.file_items.retain(|index| !indices.contains(index));
    }

    pub async fn settled(
        &mut self,
        applied: &[crate::callback::write_report::AppliedChange],
        failures: &[crate::callback::write_report::ChangeFailure],
    ) {
        self.applied = applied.to_vec();
        self.failures = failures.to_vec();
        self.in_flight = None;
        self.feed();
        if !self.recorded {
            return;
        }
        let partial = self.report(false);
        if let Err(error) =
            update_blocking_checkpoint(&self.db, &self.call, LedgerClaim::NotClaimed, &partial)
                .await
        {
            log::warn!("could not checkpoint a resource write's progress: {error}");
        }
    }

    #[must_use]
    pub fn committing(
        &mut self,
        applied: &[crate::callback::write_report::AppliedChange],
        failures: &[crate::callback::write_report::ChangeFailure],
    ) -> bool {
        let committed: Vec<usize> = self
            .file_items
            .iter()
            .copied()
            .filter(|index| !failures.iter().any(|failure| failure.index == *index))
            .collect();
        if !self.delivery.admit(&committed) {
            return false;
        }
        self.applied = applied.to_vec();
        self.failures = failures.to_vec();
        self.in_flight = None;
        self.phase = CommitPhase::Committing;
        self.feed();
        true
    }

    pub async fn resolved(
        &mut self,
        applied: &[crate::callback::write_report::AppliedChange],
        failures: &[crate::callback::write_report::ChangeFailure],
        commit: Option<crate::callback::write_report::CommitReport>,
    ) {
        self.applied = applied.to_vec();
        self.failures = failures.to_vec();
        self.commit = commit;
        self.phase = CommitPhase::Resolved;
        self.feed();
        if !self.recorded {
            return;
        }
        let partial = self.report(false);
        if let Err(error) =
            update_blocking_checkpoint(&self.db, &self.call, LedgerClaim::NotClaimed, &partial)
                .await
        {
            log::warn!("could not checkpoint a mixed write's commit: {error}");
        }
    }

    pub async fn finish(&mut self, report: &str) {
        if self.recorded {
            finalize_report(&self.db, &self.call, report).await;
        } else {
            self.seal_unrecorded(report).await;
        }
        self.disarm();
    }

    fn report(&self, stopped: bool) -> String {
        let committed = self.phase == CommitPhase::Resolved;
        let applied: Vec<_> = self
            .applied
            .iter()
            .filter(|change| committed || !self.file_items.contains(&change.index))
            .cloned()
            .collect();
        let partial_success = !applied.is_empty() && !self.failures.is_empty();
        let report = crate::callback::write_report::empty_change_report(
            applied,
            self.failures.clone(),
            self.commit.clone(),
            partial_success,
            self.atomic,
        );
        let Ok(mut value) = serde_json::to_value(&report) else {
            return String::new();
        };
        if stopped {
            use crate::callback::delivery::ItemState;
            mark_unsettled(&mut value, &self.items, |index| {
                if self.file_items.contains(&index) {
                    match self.phase {
                        CommitPhase::Interpreting => {
                            (ItemState::NotApplied, NOT_COMMITTED.to_string())
                        }
                        CommitPhase::Committing | CommitPhase::Resolved => {
                            (ItemState::Unconfirmed, NOT_CONFIRMED.to_string())
                        }
                    }
                } else if Some(index) == self.in_flight {
                    (ItemState::Unconfirmed, NOT_CONFIRMED.to_string())
                } else {
                    (ItemState::NotStarted, NOT_REACHED.to_string())
                }
            });
        }
        serde_json::to_string(&value).unwrap_or_default()
    }

    pub async fn seal_stopped(
        &mut self,
        applied: &[crate::callback::write_report::AppliedChange],
        failures: &[crate::callback::write_report::ChangeFailure],
    ) -> String {
        self.applied = applied.to_vec();
        self.failures = failures.to_vec();
        let in_flight = self.in_flight.take();
        self.armed = false;
        self.feed();
        self.note_stopped(in_flight);
        let report = self.report(true);
        if self.recorded {
            finalize_report(&self.db, &self.call, &report).await;
        } else {
            self.seal_unrecorded(&report).await;
        }
        report
    }

    fn note_stopped(&self, in_flight: Option<usize>) {
        use crate::callback::delivery::ItemState;
        let delivery = &self.delivery;
        if let Some(index) = in_flight {
            delivery.note_item(index, ItemState::Unconfirmed);
        }
        let committed = self.phase != CommitPhase::Interpreting;
        for &index in &self.file_items {
            let snapshot = delivery.snapshot();
            if matches!(
                snapshot.items.get(index),
                Some(ItemState::NotStarted | ItemState::Running)
            ) {
                delivery.note_item(
                    index,
                    if committed {
                        ItemState::Unconfirmed
                    } else {
                        ItemState::NotApplied
                    },
                );
            }
        }
        delivery.note_remaining(ItemState::Running, ItemState::Unconfirmed);
    }

    pub fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for ResourceWriteProgress {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let report = self.report(true);
        let (db, call) = (self.db.clone(), self.call.clone());
        let (recorded, admitted_by_ms) = (self.recorded, self.admitted_by_ms);
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                cairn_common::task::spawn_on(&runtime, async move {
                    if recorded {
                        seal_if_pending(&db, &call.run_id, &call.id, &report).await
                    } else {
                        seal_unrecorded_row(&db, &call, admitted_by_ms, &report).await;
                    }
                });
            }
            Err(_) => log::warn!(
                "a resource write was dropped outside a runtime; its replay row stays pending"
            ),
        }
    }
}

pub(crate) async fn seal_if_pending(db: &LocalDb, run_id: &str, tool_use_id: &str, report: &str) {
    let sealed = db
        .execute(
            "UPDATE write_replay_ledger SET report=?3
             WHERE run_id=?1 AND tool_use_id=?2 AND substr(report, 1, length(?4)) = ?4",
            cairn_db::turso::params![
                run_id.to_string(),
                tool_use_id.to_string(),
                report.to_string(),
                RESOURCE_PENDING,
            ],
        )
        .await;
    if let Err(error) = sealed {
        log::warn!("could not seal a resource write's replay row: {error}");
    }
}

fn mark_unsettled(
    report: &mut serde_json::Value,
    items: &[(String, String)],
    outcome: impl Fn(usize) -> (crate::callback::delivery::ItemState, String),
) {
    let settled: std::collections::HashSet<u64> = ["applied", "failures", "unsettled"]
        .iter()
        .filter_map(|key| report.get(*key).and_then(serde_json::Value::as_array))
        .flatten()
        .filter_map(|entry| entry.get("index").and_then(serde_json::Value::as_u64))
        .collect();
    let Some(object) = report.as_object_mut() else {
        return;
    };
    let mut added = Vec::new();
    for (index, (target, mode)) in items.iter().enumerate() {
        if settled.contains(&(index as u64)) {
            continue;
        }
        let (state, note) = outcome(index);
        added.push(serde_json::json!({
            "index": index,
            "target": target,
            "mode": mode,
            "state": state,
            "note": note,
        }));
    }
    if added.is_empty() {
        return;
    }
    let unsettled = object
        .entry("unsettled")
        .or_insert_with(|| serde_json::Value::Array(Vec::new()));
    if let Some(unsettled) = unsettled.as_array_mut() {
        unsettled.extend(added);
    }
    let applied = object
        .get("applied")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|applied| !applied.is_empty());
    if applied {
        object.insert("partial_success".to_string(), serde_json::Value::Bool(true));
    }
}

pub(crate) fn unsettled_write_report(row: &str, input: &serde_json::Value) -> String {
    unsettled_report(row, input, |_| {
        (
            crate::callback::delivery::ItemState::Unconfirmed,
            NOT_CONFIRMED.to_string(),
        )
    })
}

pub(crate) fn restart_write_report(row: &str, input: &serde_json::Value) -> String {
    let changes = input
        .get("changes")
        .and_then(serde_json::Value::as_array)
        .cloned()
        .unwrap_or_default();
    unsettled_report(row, input, |index| {
        (
            crate::callback::delivery::ItemState::Unconfirmed,
            changes
                .get(index)
                .map(restart_item_phrase)
                .unwrap_or_else(|| NOT_CONFIRMED.to_string()),
        )
    })
}

fn restart_item_phrase(change: &serde_json::Value) -> String {
    let target = change
        .get("target")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    if !super::target::recorded_target_is_rebase(target) {
        return format!(
            "not confirmed: Cairn restarted while this item ran; read `{target}` before retrying it"
        );
    }
    let request = match change
        .pointer("/payload/action")
        .and_then(serde_json::Value::as_str)
    {
        Some("replay") => "the replay",
        Some("fast-forward-from-origin") => "the fast-forward",
        Some("merge-origin") => "the merge",
        _ => "it",
    };
    format!("not confirmed: re-read `{target}` before requesting {request} again")
}

fn unsettled_report(
    row: &str,
    input: &serde_json::Value,
    outcome: impl Fn(usize) -> (crate::callback::delivery::ItemState, String),
) -> String {
    let mut report = blocking_checkpoint_report(row)
        .and_then(|body| {
            serde_json::Deserializer::from_str(body)
                .into_iter::<serde_json::Value>()
                .next()
                .and_then(Result::ok)
        })
        .filter(serde_json::Value::is_object)
        .unwrap_or_else(|| serde_json::json!({ "applied": [] }));
    let items: Vec<(String, String)> = input
        .get("changes")
        .and_then(serde_json::Value::as_array)
        .map(|changes| {
            changes
                .iter()
                .map(|change| {
                    let field = |key: &str| {
                        change
                            .get(key)
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or_default()
                            .to_string()
                    };
                    (field("target"), field("mode"))
                })
                .collect()
        })
        .unwrap_or_default();
    mark_unsettled(&mut report, &items, outcome);
    serde_json::to_string(&report).unwrap_or_else(|_| row.to_string())
}

pub(crate) fn report_was_stopped(report: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(report)
        .ok()
        .and_then(|value| {
            value
                .get("unsettled")
                .and_then(serde_json::Value::as_array)
                .map(|unsettled| !unsettled.is_empty())
        })
        .unwrap_or(false)
}

pub fn is_pending(row: &str) -> bool {
    row.starts_with(RESOURCE_PENDING)
}

#[cfg(feature = "test-utils")]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ItemPhase {
    BeforeDispatch,
    AfterDispatch,
}

#[cfg(feature = "test-utils")]
type ItemGates =
    Mutex<std::collections::HashMap<(String, String, usize, ItemPhase), Arc<SettlementGate>>>;

#[cfg(feature = "test-utils")]
static ITEM_GATES: OnceLock<ItemGates> = OnceLock::new();

#[cfg(feature = "test-utils")]
pub fn gate_resource_item(
    run_id: &str,
    tool_use_id: &str,
    index: usize,
    phase: ItemPhase,
) -> Arc<SettlementGate> {
    let gate = Arc::new(SettlementGate::new());
    ITEM_GATES
        .get_or_init(Default::default)
        .lock()
        .unwrap()
        .insert(
            (run_id.to_string(), tool_use_id.to_string(), index, phase),
            Arc::clone(&gate),
        );
    gate
}

#[cfg(feature = "test-utils")]
pub async fn hold_unclaimed_resource_item(run_id: &str, index: usize, phase: ItemPhase) {
    hold_item(run_id, "", index, phase).await;
}

#[cfg(feature = "test-utils")]
pub async fn hold_resource_item(call: &WriteCall, index: usize, phase: ItemPhase) {
    hold_item(&call.run_id, &call.id, index, phase).await;
}

#[cfg(feature = "test-utils")]
async fn hold_item(run_id: &str, tool_use_id: &str, index: usize, phase: ItemPhase) {
    let gate = ITEM_GATES
        .get_or_init(Default::default)
        .lock()
        .unwrap()
        .remove(&(run_id.to_string(), tool_use_id.to_string(), index, phase));
    if let Some(gate) = gate {
        gate.hold().await;
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;
    use serde_json::json;

    pub async fn identity_orch() -> (Orchestrator, tempfile::TempDir) {
        let db = cairn_core_base::storage::migrated_test_db("write-delivery-identity.db").await;
        for sql in [
            "INSERT INTO workspaces (id,name,created_at,updated_at) VALUES ('w','W',1,1)",
            "INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)",
            "INSERT INTO threads (id,project_id,name,status,attention,created_at,updated_at) VALUES ('t','p','design','active','none',1,1)",
            "INSERT INTO jobs (id,thread_id,project_id,node_name,agent_config_id,status,created_at,updated_at,uri_segment) VALUES ('j','t','p','thread','thread','running',1,1,'thread')",
            "INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at) VALUES('s','j','claude','open',1,1,1)",
            "INSERT INTO runs (id,project_id,job_id,status,created_at,updated_at) VALUES ('r','p','j','live',1,1)",
            "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES('turn','s','r','j',1,'running','initial',1,1)",
        ] { db.execute(sql, ()).await.unwrap(); }
        let dir = tempfile::tempdir().unwrap();
        let index = std::sync::Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(dir.path().join("idx")).unwrap(),
        );
        let orch = Orchestrator::builder(
            std::sync::Arc::new(cairn_core_base::db::DbState::new(
                std::sync::Arc::new(db),
                index,
            )),
            std::sync::Arc::new(
                cairn_core_base::services::testing::TestServicesBuilder::new().build(),
            ),
            dir.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        orch.process_state.processes.lock().unwrap().register(
            "r".into(),
            crate::agent_process::process::RunHandle::test_handle(Some("s"), Some("j")),
        );
        orch.process_state.set_current_turn_id("r", Some("turn"));
        (orch, dir)
    }

    pub fn identity_request(id: Option<&str>) -> McpCallbackRequest {
        McpCallbackRequest {
            run_id: Some("r".into()),
            tool_use_id: id.map(str::to_owned),
            tool: "write".into(),
            payload: json!({"changes":[{"target":"cairn:~/todos","mode":"append","payload":{"todos":[{"content":"save"}]}}]}),
            ..Default::default()
        }
    }

    pub async fn identity_event(orch: &Orchestrator, request: &McpCallbackRequest, id: &str) {
        let data =
            json!({"toolUses":[{"id":id,"name":"write","input":request.payload}]}).to_string();
        orch.db.local.execute(
            "INSERT INTO events (id,run_id,turn_id,event_type,data,timestamp,sequence,created_at) VALUES (?1,'r','turn','assistant',?2,1,1,1)",
            cairn_db::turso::params![uuid::Uuid::new_v4().to_string(), data],
        ).await.unwrap();
    }

    pub fn delivered(source: IdentitySource, digest: Option<&str>) -> WriteCall {
        WriteCall {
            run_id: "run-1".to_string(),
            id: "toolu-1".to_string(),
            source,
            input_digest: digest.map(str::to_owned),
            alias: CallAlias::default(),
        }
    }

    pub fn refusal_of(answer: &str) -> String {
        let delivered = cairn_common::delivery::change_result_text(answer);
        assert!(delivered.is_error, "{answer}");
        let report: serde_json::Value = serde_json::from_str(answer).unwrap();
        assert!(report.get("replayed").is_none(), "{answer}");
        assert_eq!(report["applied"], json!([]));
        report["failures"][0]["error"].as_str().unwrap().to_string()
    }

    pub fn key(run_id: &str, id: &str) -> WriteCall {
        WriteCall {
            run_id: run_id.to_string(),
            id: id.to_string(),
            source: IdentitySource::Carried,
            input_digest: None,
            alias: CallAlias::default(),
        }
    }

    pub async fn stored(db: &LocalDb, call: &WriteCall) -> Option<String> {
        ledger_row(db, call).await.unwrap().map(|row| row.report)
    }

    pub fn report(status: &str) -> String {
        json!({
            "applied": [],
            "commit": { "status": status, "sha": "abc123", "pr_number": null, "message": null }
        })
        .to_string()
    }

    pub async fn await_file_replay_or_takeover(db: &LocalDb, call: &WriteCall) -> FileReplayClaim {
        super::await_file_replay_or_takeover(db, call).await
    }

    pub async fn await_file_replay_or_takeover_with_lease(
        db: &LocalDb,
        call: &WriteCall,
        lease: std::time::Duration,
        now_ms: impl Fn() -> i64,
    ) -> FileReplayClaim {
        super::await_file_replay_or_takeover_with_lease(db, call, lease, now_ms).await
    }

    pub async fn finalize_owned_report(
        db: &LocalDb,
        call: &WriteCall,
        owner: &ReplayOwner,
        report: &str,
    ) -> bool {
        super::finalize_owned_report(db, call, owner, report).await
    }

    pub async fn complete_blocking_report(
        db: &LocalDb,
        run_id: &str,
        tool_use_id: &str,
        blocking: cairn_core_base::resource_support::blocking::BlockingResult,
    ) -> Result<String, String> {
        super::complete_blocking_report(db, run_id, tool_use_id, blocking).await
    }

    pub async fn claim_resource_call_with_timeout(
        db: &LocalDb,
        call: &WriteCall,
        timeout: std::time::Duration,
    ) -> ResourceClaim {
        super::claim_resource_call_with_timeout(db, call, timeout).await
    }

    pub async fn seal_unrecorded_row(
        db: &LocalDb,
        call: &WriteCall,
        admitted_by_ms: i64,
        report: &str,
    ) -> bool {
        super::seal_unrecorded_row(db, call, admitted_by_ms, report).await
    }

    pub async fn seal_unrecorded_within(
        db: &std::sync::Arc<LocalDb>,
        call: &WriteCall,
        admitted_by_ms: i64,
        report: &str,
        answer_deadline: Option<tokio::time::Instant>,
    ) -> bool {
        super::seal_unrecorded_within(db, call, admitted_by_ms, report, answer_deadline).await
    }

    pub async fn await_settled_report(
        db: &LocalDb,
        call: &WriteCall,
        deadline: tokio::time::Instant,
    ) -> Option<ResourceClaim> {
        super::await_settled_report(db, call, deadline).await
    }

    pub fn fallback_call(
        run_id: String,
        input_digest: Option<String>,
        alias: CallAlias,
    ) -> Option<WriteCall> {
        super::fallback_call(run_id, input_digest, alias)
    }

    pub fn call_as(run_id: &str, id: &str, digest: &str) -> WriteCall {
        WriteCall {
            run_id: run_id.to_string(),
            id: id.to_string(),
            ..delivered(IdentitySource::Carried, Some(digest))
        }
    }

    pub fn callback_alias(callback_id: Option<&str>) -> CallAlias {
        CallAlias {
            callback_id: callback_id.map(str::to_owned),
            descriptor: None,
        }
    }

    pub fn replay_owner(token: String) -> ReplayOwner {
        ReplayOwner { token }
    }

    pub async fn stored_digest(db: &LocalDb, call: &WriteCall) -> Option<String> {
        ledger_row(db, call).await.unwrap().unwrap().input_digest
    }
}
