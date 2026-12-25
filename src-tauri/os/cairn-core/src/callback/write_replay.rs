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

fn wall_clock_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

const STILL_COMPLETING: &str = "A prior delivery of this write is still completing; replay ownership could not be acquired safely.";

pub(crate) const INPUT_DIFFERS: &str = "Not applied: this write's tool-use id already has a recorded result for a different input, so that result cannot answer this call. Nothing was applied by this delivery. Read the targets before sending the write again as a new call.";

pub(crate) const INPUT_UNVERIFIED: &str = "Not applied: this write's tool-use id already has a recorded result that Cairn cannot match to this input (the result was recorded before Cairn kept input digests, or this input is not a well-formed change batch), so it cannot answer this call and this delivery cannot safely apply under the same id. Nothing was applied by this delivery. Read the targets before sending the write again as a new call.";

#[derive(Debug, Clone, PartialEq, Eq)]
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
    changes: &[crate::callback::types::ChangeItem],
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
pub(crate) struct ReplayOwner {
    token: String,
}

pub(crate) enum FileReplayClaim {
    Replayed(String),
    TakenOver { owner: ReplayOwner, report: String },
    Refused(Refusal),
    Stalled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IdentitySource {
    Carried,
    Transcript,
    Fallback,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct CallAlias {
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

    pub(crate) fn outcome_id(&self) -> Option<&str> {
        self.alias
            .callback_id
            .as_deref()
            .filter(|id| cairn_uri::is_valid_write_id(id))
            .or_else(|| Some(self.id.as_str()).filter(|id| cairn_uri::is_valid_write_id(id)))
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
        if let Some(id) = self.outcome_id() {
            error.push_str(&format!(
                " Read `cairn:~/writes/{id}` for its outcome before repeating any part of this write."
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

pub(crate) fn change_identity(
    input: &serde_json::Value,
    home_uri: &str,
) -> Option<serde_json::Value> {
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
            crate::resource_support::home::resolve_home_relative_against(home_uri, &item.target)
        {
            item.target = resolved;
        }
    }
    serde_json::to_value(payload).ok()
}

fn input_digest(identity: &serde_json::Value) -> String {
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
    blocking: crate::resource_support::blocking::BlockingResult,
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

fn replace_blocking_payload(
    original: Option<&str>,
    blocking: crate::resource_support::blocking::BlockingResult,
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

pub(crate) const RESOURCE_CLAIM_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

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

    #[cfg(test)]
    pub(super) fn delivered(source: IdentitySource, digest: Option<&str>) -> WriteCall {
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
}

#[cfg(test)]
mod tests {
    use super::testing::*;
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn missing_metadata_keeps_transcript_retry() {
        let (orch, _dir) = identity_orch().await;
        let request = identity_request(None);
        let insert = async {
            tokio::time::sleep(std::time::Duration::from_millis(75)).await;
            identity_event(&orch, &request, "fallback").await;
        };
        let resolve = scope_delivery(invoking_write_call(&orch, &request));
        let (call, ()) = tokio::join!(resolve, insert);
        assert_eq!(call.unwrap().unwrap().id, "fallback");
    }

    #[tokio::test]
    async fn sibling_writes_and_unidentified_deliveries_keep_separate_choices() {
        let (orch, _dir) = identity_orch().await;
        for id in ["first", "second"] {
            let request = identity_request(Some(id));
            scope_write(async {
                assert_eq!(
                    invoking_write_call(&orch, &request)
                        .await
                        .unwrap()
                        .unwrap()
                        .id,
                    id
                );
            })
            .await;
        }
        tokio::time::pause();
        let request = identity_request(None);
        scope_delivery(async {
            scope_write(async {
                assert!(invoking_write_call(&orch, &request)
                    .await
                    .unwrap()
                    .is_none());
            })
            .await;
            identity_event(&orch, &request, "too-late").await;
            assert!(invoking_write_call(&orch, &request)
                .await
                .unwrap()
                .is_none());
        })
        .await;
        scope_write(async {
            assert_eq!(
                invoking_write_call(&orch, &request)
                    .await
                    .unwrap()
                    .unwrap()
                    .id,
                "too-late"
            );
        })
        .await;
    }

    fn file_edit() -> serde_json::Value {
        json!({
            "target": "file:src/lib.rs",
            "mode": "patch",
            "payload": { "old_string": "anchor", "new_string": "inserted\nanchor" }
        })
    }

    const HOME_URI: &str = "cairn://p/cairn/3264/1/builder";

    #[test]
    fn a_resolved_resource_target_does_not_change_a_batchs_identity() {
        let as_the_model_wrote_it = json!({
            "changes": [file_edit(), {
                "target": "cairn:~/todos",
                "mode": "patch",
                "payload": { "updates": [] }
            }],
            "commit_msg": "insert before the anchor"
        });
        let as_the_host_received_it = json!({
            "changes": [file_edit(), {
                "target": "cairn://p/cairn/3264/1/builder/todos",
                "mode": "patch",
                "payload": { "updates": [] }
            }],
            "commit_msg": "insert before the anchor"
        });
        assert_eq!(
            change_identity(&as_the_model_wrote_it, HOME_URI),
            change_identity(&as_the_host_received_it, HOME_URI)
        );
        assert!(change_identity(&as_the_model_wrote_it, HOME_URI).is_some());
        for (written, resolved) in [
            ("cairn:~?status=active", format!("{HOME_URI}?status=active")),
            (
                "cairn:@?status=active",
                "cairn://p/cairn?status=active".to_string(),
            ),
        ] {
            let mut model = as_the_model_wrote_it.clone();
            let mut host = as_the_host_received_it.clone();
            model["changes"][1]["target"] = json!(written);
            host["changes"][1]["target"] = json!(resolved);
            assert_eq!(
                change_identity(&model, HOME_URI),
                change_identity(&host, HOME_URI)
            );
        }
    }

    #[test]
    fn batches_that_edit_differently_have_different_identities() {
        let base = json!({ "changes": [file_edit()], "commit_msg": "one" });
        let other_file = json!({
            "changes": [{
                "target": "file:src/other.rs",
                "mode": "patch",
                "payload": { "old_string": "anchor", "new_string": "inserted\nanchor" }
            }],
            "commit_msg": "one"
        });
        let other_message = json!({ "changes": [file_edit()], "commit_msg": "two" });

        assert_ne!(
            change_identity(&base, HOME_URI),
            change_identity(&other_file, HOME_URI)
        );
        assert_ne!(
            change_identity(&base, HOME_URI),
            change_identity(&other_message, HOME_URI)
        );
    }

    #[test]
    fn resource_only_batches_have_distinct_identities() {
        let payload = json!({
            "changes": [{
                "target": "cairn://p/cairn/3264",
                "mode": "append",
                "payload": { "content": "a comment" }
            }]
        });
        let other = json!({
            "changes": [{
                "target": "cairn://p/cairn/3264",
                "mode": "append",
                "payload": { "content": "a different comment" }
            }]
        });
        assert!(change_identity(&payload, HOME_URI).is_some());
        assert_ne!(
            change_identity(&payload, HOME_URI),
            change_identity(&other, HOME_URI)
        );
    }

    #[test]
    fn only_a_matching_write_invocation_is_this_deliverys_call() {
        let payload = json!({ "changes": [file_edit()], "commit_msg": "one" });
        let expected = change_identity(&payload, HOME_URI).unwrap();

        assert!(is_this_writes_call(
            "mcp__cairn__write",
            &payload,
            &expected,
            HOME_URI
        ));
        let mut agy_input = payload.clone();
        agy_input["toolSummary"] = json!("Apply the edit");
        let event = json!({"toolUses":[{
            "id":"agy-write", "name":"mcp__cairn__write", "input":agy_input
        }]})
        .to_string();
        assert_eq!(
            crate::runs::tool_use_correlation::claim_from_events(
                &[event],
                &std::collections::HashSet::new(),
                |name, input| is_this_writes_call(name, input, &expected, HOME_URI),
            ),
            Claim::One("agy-write".into())
        );
        assert!(!is_this_writes_call("run", &payload, &expected, HOME_URI));
        assert!(!is_this_writes_call(
            "write",
            &json!({ "changes": [file_edit()], "commit_msg": "two" }),
            &expected,
            HOME_URI
        ));
    }

    #[test]
    fn a_replayed_report_is_marked_and_otherwise_unchanged() {
        let recorded = json!({
            "applied": [{ "index": 0, "target": "file:src/lib.rs", "mode": "patch",
                          "kind": "file", "summary": "~file:src/lib.rs" }],
            "commit": { "status": "committed", "sha": "abc123", "pr_number": null, "message": null }
        })
        .to_string();

        let marked: serde_json::Value = serde_json::from_str(&mark_as_replay(&recorded)).unwrap();
        assert!(marked["replayed"].is_string());
        assert_eq!(marked["commit"]["sha"], "abc123");
        assert_eq!(marked["applied"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn an_unmarkable_report_is_returned_verbatim() {
        assert_eq!(mark_as_replay("not json"), "not json");
        assert_eq!(mark_as_replay("[1,2,3]"), "[1,2,3]");
    }

    async fn ledger_db(name: &str) -> (LocalDb, WriteCall) {
        let db = cairn_core_base::storage::migrated_test_db(name).await;
        db.execute(
            "INSERT INTO runs(id, status, created_at, updated_at) VALUES ('run-1', 'running', 1, 1)",
            (),
        )
        .await
        .unwrap();
        (db, delivered(IdentitySource::Carried, Some("digest-1")))
    }

    fn one_item() -> Vec<crate::callback::types::ChangeItem> {
        serde_json::from_value::<ChangePayload>(
            json!({"changes": [file_edit()], "commit_msg": "m"}),
        )
        .unwrap()
        .changes
    }

    fn assert_refused(answer: &str, refusal: Refusal) {
        assert_eq!(refusal_of(answer), refusal.message());
    }

    const LEDGER_UNAVAILABLE: &str =
        "Not applied: the write-replay ledger could not be read or written";

    async fn insert_legacy_row(db: &LocalDb, report: &str) {
        db.execute(
            "INSERT INTO write_replay_ledger(run_id, tool_use_id, report, created_at) VALUES ('run-1', 'toolu-1', ?1, 1)",
            cairn_db::turso::params![report.to_string()],
        )
        .await
        .unwrap();
    }

    #[test]
    fn input_digest_ignores_key_order_but_not_content() {
        let mut forward = serde_json::Map::new();
        forward.insert("a".into(), json!(1));
        forward.insert("b".into(), json!({"y": 2, "x": [ {"q": 1, "p": 2} ]}));
        let mut backward = serde_json::Map::new();
        backward.insert("b".into(), json!({"x": [ {"p": 2, "q": 1} ], "y": 2}));
        backward.insert("a".into(), json!(1));
        assert_eq!(
            input_digest(&serde_json::Value::Object(forward.clone())),
            input_digest(&serde_json::Value::Object(backward))
        );
        forward.insert("a".into(), json!(2));
        assert_ne!(
            input_digest(&serde_json::Value::Object(forward)),
            input_digest(&json!({"a": 1, "b": {"y": 2, "x": [{"q": 1, "p": 2}]}}))
        );
    }

    #[tokio::test]
    async fn a_carried_id_replays_only_the_input_that_recorded_it() {
        let (db, call) = ledger_db("write-replay-digest.db").await;
        assert_eq!(replayable_report_checked(&db, &call).await, Ok(None));
        assert_eq!(
            record_report(&db, &call, &report("committed")).await,
            LedgerClaim::Claimed
        );
        assert_eq!(
            replayable_report_checked(&db, &call).await,
            Ok(Some(report("committed")))
        );
        let replayed = answer_file_replay(&db, &call, &one_item()).await;
        assert!(replayed.contains("delivered more than once"), "{replayed}");
        assert_eq!(status_of(&replayed), "committed");
        assert!(matches!(
            claim_resource_call_with_timeout(&db, &call, std::time::Duration::ZERO).await,
            ResourceClaim::Replayed(_)
        ));

        for (other, refusal) in [
            (
                delivered(IdentitySource::Carried, Some("digest-2")),
                Refusal::Differs,
            ),
            (
                delivered(IdentitySource::Carried, None),
                Refusal::Unverified,
            ),
        ] {
            assert_refused(
                &answer_file_replay(&db, &other, &one_item()).await,
                refusal.clone(),
            );
            assert!(matches!(
                claim_resource_call_with_timeout(&db, &other, std::time::Duration::ZERO).await,
                ResourceClaim::Refused(refused) if refused == refusal
            ));
            assert_eq!(
                replayable_report_checked(&db, &other).await,
                Err(refusal.message())
            );
            assert_eq!(
                record_report(&db, &other, &report("other")).await,
                LedgerClaim::NotClaimed
            );
        }
        assert_eq!(status_of(&stored(&db, &call).await.unwrap()), "committed");
    }

    #[tokio::test]
    async fn a_legacy_row_is_refused_to_a_carried_id_and_replayed_to_the_transcript() {
        let (db, carried) = ledger_db("write-replay-legacy.db").await;
        insert_legacy_row(&db, &report("legacy")).await;
        let refusal = refusal_of(&answer_file_replay(&db, &carried, &one_item()).await);
        assert_eq!(refusal, INPUT_UNVERIFIED);
        assert!(!refusal.contains("different input"), "{refusal}");
        assert!(matches!(
            claim_resource_call_with_timeout(&db, &carried, std::time::Duration::ZERO).await,
            ResourceClaim::Refused(Refusal::Unverified)
        ));
        let transcript = delivered(IdentitySource::Transcript, Some("digest-1"));
        let replayed = answer_file_replay(&db, &transcript, &one_item()).await;
        assert_eq!(status_of(&replayed), "legacy");
        assert!(replayed.contains("delivered more than once"));
    }

    #[tokio::test]
    async fn the_reader_shows_only_the_report_recorded_for_the_events_own_input() {
        let (orch, _dir) = identity_orch().await;
        let db = &orch.db.local;
        let request = identity_request(Some("X"));
        scope_delivery(async {
            let call = invoking_write_call(&orch, &request).await.unwrap().unwrap();
            assert_eq!(
                record_report(db, &call, &report("saved")).await,
                LedgerClaim::Claimed
            );
        })
        .await;
        assert_eq!(
            recorded_write_report(db, "r", "X", &request.payload).await,
            Some(report("saved"))
        );
        let mut other = request.payload.clone();
        other["changes"][0]["payload"]["todos"][0]["content"] = json!("other");
        assert_eq!(recorded_write_report(db, "r", "X", &other).await, None);
        db.execute(
            "INSERT INTO write_replay_ledger(run_id, tool_use_id, report, created_at) VALUES ('r', 'legacy', ?1, 1)",
            cairn_db::turso::params![report("legacy")],
        )
        .await
        .unwrap();
        assert_eq!(
            recorded_write_report(db, "r", "legacy", &request.payload).await,
            None
        );
    }

    #[tokio::test]
    async fn an_unavailable_ledger_refuses_a_redelivery_retryably() {
        let (db, call) = ledger_db("write-replay-unavailable.db").await;
        assert_eq!(
            record_report(&db, &call, &report("committed")).await,
            LedgerClaim::Claimed
        );
        db.execute(
            "ALTER TABLE write_replay_ledger RENAME TO unavailable_write_replay_ledger",
            (),
        )
        .await
        .unwrap();
        let claim =
            claim_resource_call_with_timeout(&db, &call, std::time::Duration::from_secs(1)).await;
        assert!(
            matches!(
                &claim,
                ResourceClaim::Refused(Refusal::LedgerUnavailable(_))
            ),
            "a failed claim insert must refuse"
        );
        assert!(matches!(
            await_settled_report(&db, &call, tokio::time::Instant::now()).await,
            Some(ResourceClaim::Refused(Refusal::LedgerUnavailable(_)))
        ));
        let refusal = refusal_of(&answer_file_replay(&db, &call, &one_item()).await);
        assert!(refusal.starts_with(LEDGER_UNAVAILABLE), "{refusal}");
        assert!(
            refusal.contains(
                "Nothing was applied by this delivery; sending the same write again is safe."
            ),
            "{refusal}"
        );
        assert!(matches!(
            await_file_replay_or_takeover(&db, &call).await,
            FileReplayClaim::Refused(Refusal::LedgerUnavailable(_))
        ));
    }

    #[tokio::test]
    async fn a_present_row_that_cannot_be_read_refuses_the_claim() {
        let (db, _) = ledger_db("write-replay-read-failure.db").await;
        // WHY: The injected read failure is process-wide; a shared fixture key would fault sibling tests.
        db.execute(
            "INSERT INTO runs(id, status, created_at, updated_at) VALUES ('run-read-failure', 'running', 1, 1)",
            (),
        )
        .await
        .unwrap();
        let call = WriteCall {
            run_id: "run-read-failure".to_string(),
            id: "toolu-read-failure".to_string(),
            ..delivered(IdentitySource::Carried, Some("digest-1"))
        };
        assert!(matches!(
            claim_resource_call(&db, &call, None).await,
            ResourceClaim::Claimed
        ));
        finalize_report(&db, &call, &report("settled")).await;
        {
            let _failing = fail_ledger_reads(&call.run_id, &call.id);
            assert!(matches!(
                claim_resource_call_with_timeout(&db, &call, std::time::Duration::from_secs(1))
                    .await,
                ResourceClaim::Refused(Refusal::LedgerUnavailable(_))
            ));
            let refusal = refusal_of(&answer_file_replay(&db, &call, &one_item()).await);
            assert!(refusal.starts_with(LEDGER_UNAVAILABLE), "{refusal}");
        }
        assert!(matches!(
            claim_resource_call(&db, &call, None).await,
            ResourceClaim::Replayed(stored) if stored == report("settled")
        ));
    }

    #[tokio::test]
    async fn a_legacy_pending_row_waits_only_on_the_transcript_path() {
        let (db, carried) = ledger_db("write-replay-legacy-pending.db").await;
        insert_legacy_row(&db, RESOURCE_PENDING).await;
        assert!(matches!(
            claim_resource_call_with_timeout(&db, &carried, std::time::Duration::from_secs(5))
                .await,
            ResourceClaim::Refused(Refusal::Unverified)
        ));
        let transcript = delivered(IdentitySource::Transcript, Some("digest-1"));
        assert!(matches!(
            claim_resource_call_with_timeout(&db, &transcript, std::time::Duration::ZERO).await,
            ResourceClaim::Stalled
        ));
    }

    #[tokio::test]
    async fn a_transcript_identity_never_replays_a_row_known_to_be_another_inputs() {
        let (orch, _dir) = identity_orch().await;
        let first = identity_request(Some("A"));
        scope_delivery(async {
            let call = invoking_write_call(&orch, &first).await.unwrap().unwrap();
            assert_eq!(call.source, IdentitySource::Carried);
            assert_eq!(
                record_report(&orch.db.local, &call, &report("input one")).await,
                LedgerClaim::Claimed
            );
        })
        .await;
        let mut second = identity_request(None);
        second.payload = json!({"changes":[{"target":"cairn:~/todos","mode":"append","payload":{"todos":[{"content":"other"}]}}]});
        identity_event(&orch, &second, "A").await;
        scope_delivery(async {
            let call = invoking_write_call(&orch, &second).await.unwrap().unwrap();
            assert_eq!(
                (call.id.as_str(), call.source),
                ("A", IdentitySource::Transcript)
            );
            assert_refused(
                &answer_file_replay(&orch.db.local, &call, &one_item()).await,
                Refusal::Differs,
            );
            assert!(matches!(
                claim_resource_call_with_timeout(&orch.db.local, &call, std::time::Duration::ZERO)
                    .await,
                ResourceClaim::Refused(Refusal::Differs)
            ));
        })
        .await;
        scope_delivery(async {
            let call = invoking_write_call(&orch, &first).await.unwrap().unwrap();
            assert_eq!(
                status_of(&answer_file_replay(&orch.db.local, &call, &one_item()).await),
                "input one"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn the_same_provider_id_is_independent_in_different_authenticated_runs() {
        let (db, _) = ledger_db("write-replay-run-scope.db").await;
        db.execute(
            "INSERT INTO runs(id, status, created_at, updated_at) VALUES ('run-2', 'running', 1, 1)",
            (),
        )
        .await
        .unwrap();
        for (run_id, digest, status) in [
            ("run-1", "digest-one", "first"),
            ("run-2", "digest-two", "second"),
        ] {
            let mut request = McpCallbackRequest {
                tool_use_id: Some("shared-provider-id".into()),
                ..Default::default()
            };
            cairn_core_base::callback_binding::bind_request_to_run(&mut request, run_id).unwrap();
            let call = WriteCall {
                run_id: request.run_id.unwrap(),
                id: request.tool_use_id.unwrap(),
                source: IdentitySource::Carried,
                input_digest: Some(digest.into()),
                alias: CallAlias::default(),
            };
            assert!(matches!(
                claim_resource_call(&db, &call, None).await,
                ResourceClaim::Claimed
            ));
            let own_report = report(status);
            finalize_report(&db, &call, &own_report).await;
            match claim_resource_call(&db, &call, None).await {
                ResourceClaim::Replayed(stored) => assert_eq!(stored, own_report),
                _ => panic!("each authenticated run must replay only its own report"),
            }
        }
        assert_eq!(
            db.query_one(
                "SELECT COUNT(*) FROM write_replay_ledger WHERE tool_use_id='shared-provider-id'",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap(),
            2
        );
    }

    #[tokio::test]
    async fn racing_resource_claims_for_different_inputs_admit_one() {
        let (db, _) = ledger_db("write-replay-digest-race.db").await;
        let db = std::sync::Arc::new(db);
        let claims = ["digest-a", "digest-b"].map(|digest| {
            let db = std::sync::Arc::clone(&db);
            let call = delivered(IdentitySource::Carried, Some(digest));
            cairn_common::task::spawn(async move {
                claim_resource_call_with_timeout(&db, &call, std::time::Duration::from_secs(5))
                    .await
            })
        });
        let mut claimed = 0;
        let mut refused = 0;
        for claim in claims {
            match claim.await.unwrap() {
                ResourceClaim::Claimed => claimed += 1,
                ResourceClaim::Refused(Refusal::Differs) => refused += 1,
                _ => panic!("a different input must be claimed or refused"),
            }
        }
        assert_eq!((claimed, refused), (1, 1));
        assert!(is_pending(
            &stored(&db, &key("run-1", "toolu-1")).await.unwrap()
        ));
    }

    #[tokio::test]
    async fn checked_write_replay_lookup_distinguishes_absent_published_and_unreadable() {
        let (db, call) = ledger_db("write-replay-checked.db").await;
        assert_eq!(recorded_report_checked(&db, &call).await.unwrap(), None);
        let saved = report("committed");
        assert_eq!(
            record_report(&db, &call, &saved).await,
            LedgerClaim::Claimed
        );
        assert_eq!(
            recorded_report_checked(&db, &call).await.unwrap(),
            Some(saved),
        );

        db.execute(
            "ALTER TABLE write_replay_ledger RENAME TO unavailable_write_replay_ledger",
            (),
        )
        .await
        .unwrap();
        recorded_report_checked(&db, &call).await.unwrap_err();
    }

    fn status_of(report: &str) -> String {
        serde_json::from_str::<serde_json::Value>(report).unwrap()["commit"]["status"]
            .as_str()
            .unwrap()
            .to_string()
    }

    async fn pending_report(
        db: &LocalDb,
        call: &WriteCall,
        report: &str,
        claimed_at: i64,
    ) -> ReplayOwner {
        let owner = ReplayOwner {
            token: uuid::Uuid::new_v4().to_string(),
        };
        db.execute(
            "INSERT INTO write_replay_ledger(run_id, tool_use_id, report, created_at, owner_token, finalized, claimed_at, input_digest) VALUES (?1, ?2, ?3, ?4, ?5, 0, ?4, ?6)",
            cairn_db::turso::params![call.run_id.clone(), call.id.clone(), report.to_string(), claimed_at, owner.token.clone(), call.input_digest.clone()],
        )
        .await
        .unwrap();
        owner
    }

    #[tokio::test]
    async fn a_failed_publication_is_replayed_as_unpublished_not_as_committed() {
        let (db, call) = ledger_db("write-replay-finalize.db").await;

        assert_eq!(
            record_report(&db, &call, &report("committed")).await,
            LedgerClaim::Claimed
        );
        finalize_report(&db, &call, &report("sealed locally; unpublished")).await;

        let replayed = stored(&db, &call)
            .await
            .expect("a byte-identical redelivery finds the row");
        assert_eq!(status_of(&replayed), "sealed locally; unpublished");
    }

    #[tokio::test]
    async fn a_resource_redelivery_waits_for_the_claimants_settled_report() {
        let (db, call) = ledger_db("write-resource-replay-wait.db").await;
        let db = std::sync::Arc::new(db);
        assert!(matches!(
            claim_resource_call_with_timeout(&db, &call, std::time::Duration::from_secs(1)).await,
            ResourceClaim::Claimed
        ));

        let competing_db = std::sync::Arc::clone(&db);
        let competing_call = call.clone();
        let competing = cairn_common::task::spawn(async move {
            claim_resource_call_with_timeout(
                &competing_db,
                &competing_call,
                std::time::Duration::from_secs(1),
            )
            .await
        });

        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(
            !competing.is_finished(),
            "the redelivery must wait while the first delivery is pending"
        );
        let settled = json!({ "applied": [{ "index": 0 }] }).to_string();
        finalize_report(&db, &call, &settled).await;

        match competing.await.unwrap() {
            ResourceClaim::Replayed(report) => assert_eq!(report, settled),
            _ => panic!("the redelivery did not receive the settled report"),
        }
    }

    #[tokio::test]
    async fn blocking_checkpoint_preserves_metadata_without_settling_a_resource_claim() {
        let (db, call) = ledger_db("blocking-checkpoint.db").await;
        assert!(matches!(
            claim_resource_call(&db, &call, None).await,
            ResourceClaim::Claimed
        ));
        let original = json!({
            "applied": [{"index": 0, "summary": "saved"}],
            "failures": [{"index": 1, "error": "refused"}],
            "commit": {"sha": "abc"}, "partial_success": true
        });
        let suffix = "\n<system-reminder>checks still pending</system-reminder>";
        let prior = format!("{original}{suffix}");
        checkpoint_blocking_report(&db, &call, LedgerClaim::NotClaimed, &prior)
            .await
            .unwrap();
        assert!(matches!(
            claim_resource_call_with_timeout(&db, &call, std::time::Duration::ZERO).await,
            ResourceClaim::Stalled
        ));
        let saved = stored(&db, &call).await.unwrap();
        assert_eq!(blocking_checkpoint_report(&saved), Some(prior.as_str()));
        let child = r#"{"applied":[],"blocking":{"text":"Delegated task 'inner' suspended; the parent run will resume from the real child result(s)."}} "#;
        let result =
            complete_blocking_report(&db, &call.run_id, &call.id, child.to_string().into())
                .await
                .unwrap();
        assert!(result.ends_with(suffix));
        let mut decoded: serde_json::Value = serde_json::Deserializer::from_str(&result)
            .into_iter()
            .next()
            .unwrap()
            .unwrap();
        assert_eq!(decoded["blocking"]["text"], child);
        decoded.as_object_mut().unwrap().remove("blocking");
        assert_eq!(decoded, original);
        finalize_report(&db, &call, &result).await;
        assert!(
            matches!(claim_resource_call(&db, &call, None).await, ResourceClaim::Replayed(report) if report == result)
        );
    }

    #[tokio::test]
    async fn blocking_checkpoint_retains_file_claim_and_inserts_missing_ledger() {
        let (db, call) = ledger_db("blocking-file-checkpoint.db").await;
        let prior = report("committed");
        assert_eq!(
            record_report(&db, &call, &prior).await,
            LedgerClaim::Claimed
        );
        let updated =
            json!({"applied": [], "commit": {"sha": "abc"}, "partial_success": true}).to_string();
        checkpoint_blocking_report(&db, &call, LedgerClaim::Claimed, &updated)
            .await
            .unwrap();
        assert_eq!(stored(&db, &call).await.as_deref(), Some(updated.as_str()));
        let other = delivered(IdentitySource::Carried, Some("digest-other"));
        assert!(
            checkpoint_blocking_report(&db, &other, LedgerClaim::Claimed, &prior)
                .await
                .is_err()
        );
        assert_eq!(stored(&db, &call).await.as_deref(), Some(updated.as_str()));

        let (db, call) = ledger_db("blocking-missing-checkpoint.db").await;
        checkpoint_blocking_report(&db, &call, LedgerClaim::NotClaimed, &updated)
            .await
            .unwrap();
        let saved = stored(&db, &call).await.unwrap();
        assert_eq!(blocking_checkpoint_report(&saved), Some(updated.as_str()));
        assert_eq!(
            ledger_row(&db, &call).await.unwrap().unwrap().input_digest,
            call.input_digest
        );
        assert!(
            checkpoint_blocking_report(&db, &call, LedgerClaim::NotClaimed, &prior)
                .await
                .is_err()
        );
        assert_eq!(stored(&db, &call).await.as_deref(), Some(saved.as_str()));
    }

    #[test]
    fn blocking_completion_keeps_child_data_opaque_without_a_prior_report() {
        let child = r#"{"applied":[],"blocking":{"text":"Prompt suspended"}}"#;
        let encoded = replace_blocking_payload(None, child.to_string().into()).unwrap();
        let report: serde_json::Value = serde_json::from_str(&encoded).unwrap();
        assert_eq!(report["blocking"]["text"], child);
        assert_eq!(report["applied"], json!([]));
        assert!(replace_blocking_payload(Some("not a report"), child.to_string().into()).is_err());
    }

    #[tokio::test]
    async fn a_competing_delivery_neither_claims_nor_overwrites_the_first_record() {
        let (db, call) = ledger_db("write-replay-competing.db").await;

        assert_eq!(
            record_report(&db, &call, &report("committed")).await,
            LedgerClaim::Claimed
        );
        assert_eq!(
            record_report(&db, &call, &report("amended")).await,
            LedgerClaim::NotClaimed,
            "the second delivery must not claim a row it did not insert"
        );

        assert_eq!(status_of(&stored(&db, &call).await.unwrap()), "committed");
    }

    fn fallback(callback: &str, digest: &str) -> WriteCall {
        fallback_call(
            "run-1".to_string(),
            Some(digest.to_string()),
            CallAlias {
                callback_id: Some(callback.to_string()),
                descriptor: None,
            },
        )
        .expect("a callback id and a digest make a fallback key")
    }

    #[tokio::test]
    async fn rows_from_before_the_outcome_alias_still_replay() {
        let (db, call) = ledger_db("write-replay-pre-alias.db").await;
        db.execute(
            "INSERT INTO write_replay_ledger(run_id, tool_use_id, report, created_at, input_digest)
             VALUES ('run-1', 'toolu-1', ?1, 1, 'digest-1'), ('run-1', 'toolu-pending', ?2, 1, 'digest-1')",
            cairn_db::turso::params![report("saved"), RESOURCE_PENDING],
        )
        .await
        .unwrap();
        assert!(matches!(
            claim_resource_call_with_timeout(&db, &call, std::time::Duration::ZERO).await,
            ResourceClaim::Replayed(stored) if status_of(&stored) == "saved"
        ));
        assert!(matches!(
            claim_resource_call_with_timeout(
                &db,
                &delivered(IdentitySource::Carried, Some("digest-2")),
                std::time::Duration::ZERO
            )
            .await,
            ResourceClaim::Refused(Refusal::Differs)
        ));
        assert!(is_pending(
            &stored(&db, &key("run-1", "toolu-pending")).await.unwrap()
        ));
    }

    async fn hold_writer(
        db: std::sync::Arc<LocalDb>,
        release: std::sync::Arc<tokio::sync::Notify>,
    ) -> tokio::task::JoinHandle<()> {
        let held = std::sync::Arc::new(tokio::sync::Notify::new());
        let task = {
            let held = held.clone();
            cairn_common::task::spawn(async move {
                db.exclusive(|_| {
                    let (held, release) = (held.clone(), release.clone());
                    Box::pin(async move {
                        held.notify_one();
                        release.notified().await;
                        Ok(())
                    })
                })
                .await
                .unwrap();
            })
        };
        held.notified().await;
        task
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_expired_fallback_claim_is_unrecorded_and_names_no_record() {
        let (db, _) = ledger_db("write-fallback-expired.db").await;
        let db = std::sync::Arc::new(db);
        let call = fallback("cb-expired", "digest-1");
        assert_eq!(call.id, "cb:cb-expired");
        let release = std::sync::Arc::new(tokio::sync::Notify::new());
        let holder = hold_writer(db.clone(), release.clone()).await;

        let delivery = crate::callback::delivery::Delivery::new();
        let claim = crate::callback::delivery::serve_delivery(delivery.clone(), async {
            write_outcome_fallback_claim(&db, &call, Some(std::time::Duration::from_millis(50)))
                .await
        })
        .await;
        assert!(
            matches!(&claim, ResourceClaim::Unrecorded { reason, .. } if reason.contains("50 ms")),
            "an insert held past its bound is unrecorded"
        );
        release.notify_one();
        holder.await.unwrap();

        let late = stored(&db, &call).await;
        assert!(late.as_deref().is_none_or(is_pending), "{late:?}");
        assert_eq!(delivery.snapshot().recorded_key, None);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_unrecorded_seal_answers_inside_the_bound_and_settles_detached() {
        use std::time::Duration;
        let (db, _) = ledger_db("write-fallback-seal-bound.db").await;
        let db = std::sync::Arc::new(db);
        let call = fallback("cb-slow", "digest-1");
        assert!(matches!(
            write_outcome_fallback_claim(&db, &call, None).await,
            ResourceClaim::Claimed
        ));
        let release = std::sync::Arc::new(tokio::sync::Notify::new());
        let holder = hold_writer(db.clone(), release.clone()).await;

        for left in [Duration::ZERO, Duration::from_millis(150)] {
            let started = tokio::time::Instant::now();
            let sealed = seal_unrecorded_within(
                &db,
                &call,
                i64::MAX,
                &report("sealed"),
                Some(started + left),
            )
            .await;
            assert!(!sealed, "nothing settled inline while the writer is held");
            assert!(
                started.elapsed() < left + Duration::from_millis(500),
                "{left:?}: {:?}",
                started.elapsed()
            );
        }

        release.notify_one();
        holder.await.unwrap();
        let settled = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if stored(&db, &call)
                    .await
                    .is_some_and(|row| !is_pending(&row))
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        assert!(settled.is_ok(), "the detached seal settles the row");
        assert_eq!(status_of(&stored(&db, &call).await.unwrap()), "sealed");
    }

    #[tokio::test]
    async fn a_fallback_retransmission_waits_no_longer_than_its_answer_time() {
        use std::time::Duration;
        let (db, _) = ledger_db("write-fallback-retx-bound.db").await;
        let call = fallback("cb-busy", "digest-1");
        assert!(matches!(
            write_outcome_fallback_claim(&db, &call, None).await,
            ResourceClaim::Claimed
        ));
        let started = tokio::time::Instant::now();
        let retry =
            write_outcome_fallback_claim(&db, &call, Some(Duration::from_millis(300))).await;
        assert!(matches!(retry, ResourceClaim::Stalled));
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "{:?}",
            started.elapsed()
        );
        assert_eq!(collision_wait(None), RESOURCE_CLAIM_WAIT);
        assert_eq!(
            collision_wait(Some(Duration::from_secs(90))),
            RESOURCE_CLAIM_WAIT
        );
        let error = call.stalled_error(Duration::from_millis(300));
        assert!(
            error.contains("within 300 ms") && error.contains("`cairn:~/writes/cb-busy`"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn an_unrecorded_write_settles_only_the_row_its_own_claim_could_have_left() {
        use std::time::Duration;
        let (db, _) = ledger_db("write-fallback-orphan.db").await;
        let call = fallback("cb-orphan", "digest-1");
        assert!(matches!(
            write_outcome_fallback_claim(&db, &call, None).await,
            ResourceClaim::Claimed
        ));
        assert!(
            !seal_unrecorded_row(&db, &call, 0, &report("later")).await,
            "a row stamped after the claim's bound is a later delivery's"
        );
        assert!(stored(&db, &call).await.as_deref().is_some_and(is_pending));
        assert!(seal_unrecorded_row(&db, &call, i64::MAX, &report("sealed")).await);
        assert!(
            !seal_unrecorded_row(&db, &call, i64::MAX, &report("again")).await,
            "a settled row is final"
        );
        assert_eq!(status_of(&stored(&db, &call).await.unwrap()), "sealed");

        let started = tokio::time::Instant::now();
        let retry = write_outcome_fallback_claim(&db, &call, Some(Duration::from_secs(10))).await;
        assert!(matches!(&retry, ResourceClaim::Replayed(stored) if status_of(stored) == "sealed"));
        assert!(started.elapsed() < Duration::from_secs(1));
        assert!(
            !seal_unrecorded_row(&db, &fallback("cb-none", "digest-1"), i64::MAX, "{}").await,
            "no row, nothing settled"
        );
    }

    #[tokio::test]
    async fn a_fallback_collision_is_answered_as_a_correlated_claims() {
        let (db, _) = ledger_db("write-fallback-collision.db").await;
        let call = fallback("cb-again", "digest-1");
        assert!(matches!(
            write_outcome_fallback_claim(&db, &call, None).await,
            ResourceClaim::Claimed
        ));
        finalize_report(&db, &call, &report("saved")).await;
        for retransmission in [
            write_outcome_fallback_claim(&db, &call, None).await,
            claim_resource_call_with_timeout(&db, &call, std::time::Duration::ZERO).await,
        ] {
            assert!(
                matches!(&retransmission, ResourceClaim::Replayed(stored) if status_of(stored) == "saved")
            );
        }
        let other = fallback("cb-again", "digest-2");
        for refused in [
            write_outcome_fallback_claim(&db, &other, None).await,
            claim_resource_call_with_timeout(&db, &other, std::time::Duration::ZERO).await,
        ] {
            assert!(matches!(refused, ResourceClaim::Refused(Refusal::Differs)));
        }
    }

    #[tokio::test]
    async fn identical_calls_with_their_own_callback_ids_stay_distinct() {
        let (db, _) = ledger_db("write-fallback-distinct.db").await;
        let (first, second) = (fallback("cb-a", "digest-1"), fallback("cb-b", "digest-1"));
        assert_ne!(first.id, second.id);
        for call in [&first, &second] {
            assert!(matches!(
                write_outcome_fallback_claim(&db, call, None).await,
                ResourceClaim::Claimed
            ));
        }
    }

    #[tokio::test]
    async fn only_a_run_owned_call_with_a_callback_id_takes_a_fallback_key() {
        let alias = |callback: Option<&str>| CallAlias {
            callback_id: callback.map(str::to_owned),
            descriptor: None,
        };
        assert!(fallback_call("r".into(), Some("d".into()), alias(None)).is_none());
        assert!(fallback_call("r".into(), None, alias(Some("cb-1"))).is_none());

        let (orch, _dir) = identity_orch().await;
        let mut runless = identity_request(None);
        runless.callback_id = Some("cb-1".to_string());
        runless.run_id = None;
        assert_eq!(
            scope_delivery(invoking_write_call(&orch, &runless))
                .await
                .map(|call| call.map(|call| call.id)),
            Ok(None)
        );
        let mut owned = runless.clone();
        owned.run_id = Some("r".to_string());
        assert_eq!(
            scope_delivery(invoking_write_call(&orch, &owned))
                .await
                .map(|call| call.map(|call| call.id)),
            Ok(Some("cb:cb-1".to_string()))
        );
    }

    #[tokio::test]
    async fn a_stale_file_claimant_cannot_overwrite_its_takeover() {
        let (db, call) = ledger_db("write-replay-owned-takeover.db").await;
        let stale = pending_report(&db, &call, &report("sealed"), 0).await;

        let (takeover, pending) = match await_file_replay_or_takeover_with_lease(
            &db,
            &call,
            std::time::Duration::from_millis(20),
            wall_clock_ms,
        )
        .await
        {
            FileReplayClaim::TakenOver { owner, report } => (owner, report),
            _ => panic!("stalled claim was not taken over"),
        };
        assert_eq!(status_of(&pending), "sealed");
        assert!(
            !finalize_owned_report(&db, &call, &stale, &report("stale-failure")).await,
            "the replaced token must not finalize"
        );
        assert!(finalize_owned_report(&db, &call, &takeover, &report("settled")).await);
        assert_eq!(status_of(&stored(&db, &call).await.unwrap()), "settled");
    }
}
