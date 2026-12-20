//! Verifying a profile on a pool: load it, check its health, benchmark it, and
//! record what it measured, its memory per machine, load time and speed, or
//! the stage it failed at and why.
//!
//! A verification runs as a background task and returns its id at once. It
//! writes the profile as deployment `verify-<profile>-<pool>` on the first
//! machines of a pool placement detects, and pins that deployment for
//! `verify:<id>`: placement acquires it as it acquires any pinned model,
//! displacing the unpinned residents on its machines, reserving its room and
//! draining batches as for any load. A pool another holder has pinned is
//! refused, naming them. A verification on its own ends with the deployment
//! unloaded (its pin revoked and it stopped); placement's own rules bring the
//! pool's models back (a request reacquires one, an idle pool places its warm
//! model).
//!
//! A load of a model with no deployment on the pool verifies first and keeps
//! what passes: the requester's request for the deployment is recorded while
//! the verification's pin still holds it, then the pin is released, so the
//! model stays resident and serving, its idle clock running as for any load,
//! and is never stopped and started again. A load whose verification fails
//! ends unloaded like any other.
//!
//! A generation's draft verification is kept the same way when an operator's
//! run of its model (`orchestrator::inference_run`) wants it loaded. That
//! intent is read from the database when the verification claims its pool,
//! never taken from whoever starts it, and the deployment is then written
//! under its final ordinary id (`<profile>-<pool>`) rather than
//! `verify-<profile>-<pool>`: the id keys its API key, phase, load history,
//! pins and leases, so it is chosen once and never renamed. A kept pass is
//! recorded and settled (its revision promoted) before anything is handed
//! over, and only a promoted pass is handed to an ordinary request; one that
//! is not promoted is unloaded.
//!
//! Settlement ([`Act::settled`]) is the orchestrator's: it promotes or ends
//! the generation, refreshes what the model catalog offers, and tells the
//! generation's bound agent how its verification ended, pass or fail.
//!
//! A start that fails because the context does not fit the KV cache (vLLM
//! names the cache's size) is recorded, the profile is revised in place with
//! its context clamped to that size, and the revision is verified next. A pass
//! whose measured cache is smaller than the profile's context clamps it too.
//! Cairn never changes a host's drivers: a driver or runtime mismatch is the
//! recorded reason, not something fixed.
//!
//! A verification left running when the orch stops is failed at the next boot
//! with "orch restarted", and its deployment is unloaded.
//!
//! A running verification can be cancelled ([`cancel`]): by its requester, its
//! generation's requester or the operator on its own resource, and by Cairn
//! whenever the run or generation that started it ends without keeping its
//! draft. Cancelling ends its row `cancelled` with the reason and unloads its
//! deployment at once (the pin revoked and its stop sent, which aborts a start
//! still fetching weights), so the pool is free for the next verification as
//! soon as the call returns. The background task notices at its next poll and
//! stops without writing anything further.
//!
//! Every failed or cancelled verification records whose failure it was
//! ([`FailureCause`]), classified where it is produced: a failure of the
//! profile's own (its engine exited, errored, ran out of memory, answered
//! wrongly) or of the infrastructure's (placement refused or never started it,
//! a weight transfer broke, the server answering was not its deployment's,
//! the orch restarted, or someone cancelled it). A generation's draft
//! revision whose verification failed for the infrastructure may be claimed
//! again unchanged; one the profile failed needs a new revision.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use cairn_common::executor_protocol::{DeploymentApiKey, StartTiming};
use cairn_db::turso::params;
use cairn_inference::control::{
    FailureCause, Phase, START_REPORT_BOUND_SECS, STOP_REPORT_BOUND_SECS,
};
use cairn_inference::verify::{
    self, Benchmark, ChatSample, DecideSample, EmbedSample, Speeds, Stage,
};
use cairn_inference::{
    unknown_address, AcceleratorFamily, Address, Addresses, Deployment, DeploymentId,
    InferenceProfile, InferenceProfileId, Inventory, MachineName, Network, ProfileOrigin,
    RecordSource, Server,
};
use sha2::{Digest, Sha256};

use super::inference::{
    load_inventory, prepare_inventory_write, save_rows_in, write_inventory, Authoring, Removals,
    RowChange, INVENTORY,
};
use super::inference_control::{
    load_history, load_states, rendered_head, requires_attributed_footprint, FootprintSource,
    SETTLE_MS,
};
use super::inference_generate::promotion::{self, Admission, Binding, Gate};
use super::inference_keys::{self, Keyed as _};
use crate::fleet::models::{self, store::load_pins, PinTarget};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_fleet::pools::{Pool, PoolKey};

pub type Pending<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Everything a verification does to the world.
pub trait Act: Send + Sync {
    /// Pin `deployment` for `holder`: placement acquires it, displacing the
    /// unpinned residents on its machines.
    fn pin(&self, deployment: String, holder: String) -> Pending<'_, Result<String, String>>;
    /// Unload `deployment` for `holder`: revoke its pin and stop it.
    fn unload(&self, deployment: String, holder: String) -> Pending<'_, Result<String, String>>;
    /// Request `model` on `pool` for `requester`, as a load does; refused
    /// unless placement leases `deployment` for it.
    fn request(
        &self,
        deployment: String,
        model: String,
        pool: String,
        requester: String,
    ) -> Pending<'_, Result<String, String>>;
    /// Release `holder`'s pin on `deployment`, leaving it resident.
    fn unpin(&self, deployment: String, holder: String) -> Pending<'_, Result<String, String>>;
    /// A GET's body, `None` when it did not answer successfully. Every
    /// request to the engine carries its deployment's `key`.
    fn get(&self, url: String, key: Option<DeploymentApiKey>) -> Pending<'_, Option<String>>;
    fn chat(
        &self,
        api_base: String,
        model: String,
        key: Option<DeploymentApiKey>,
    ) -> Pending<'_, Result<ChatSample, Failure>>;
    fn embed(
        &self,
        api_base: String,
        model: String,
        key: Option<DeploymentApiKey>,
    ) -> Pending<'_, Result<EmbedSample, Failure>>;
    /// One fixed System One decision, posted to `{api_base}/systemone`.
    fn decide(
        &self,
        api_base: String,
        model: String,
        key: Option<DeploymentApiKey>,
    ) -> Pending<'_, Result<DecideSample, Failure>>;
    fn sleep(&self, ms: u64) -> Pending<'_, ()>;
    fn now_ms(&self) -> i64;
    /// How the attached machines are reached now.
    fn network(&self) -> Network;
    /// Apply serving settings to the copy used to select the benchmark.
    fn declare_capabilities(&self, _profile: &mut InferenceProfile) {}
    /// Everything that follows once verification `verification`'s outcome is
    /// stored: promotion, the generation's ending, the catalog, and the bound
    /// agent's result. Never raises; the outcome stands either way.
    fn settled(&self, verification: String) -> Pending<'_, ()>;
    /// A run may have moved on: a verification's deployment was handed over
    /// or let go.
    fn runs_changed(&self) -> Pending<'_, ()>;
    /// A start was refused after it may have claimed and failed a
    /// verification: deliver whatever settlement is still owed.
    fn replay_settlements(&self) -> Pending<'_, ()>;
}

const KEPT: i64 = 20;
const POLL_MS: u64 = 5_000;

/// Why a verification failed, and whose failure it was.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    pub reason: String,
    pub cause: FailureCause,
}

impl Failure {
    pub fn profile(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
            cause: FailureCause::Profile,
        }
    }

    pub fn infrastructure(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
            cause: FailureCause::Infrastructure,
        }
    }
}

/// A benchmark request that failed: the infrastructure's when the server on
/// the deployment's port refused the key Cairn minted for it, since that
/// server is not the one this deployment started; the profile's otherwise.
fn request_failed(what: &str, error: reqwest::Error) -> Failure {
    let reason = format!("the {what} benchmark request failed: {error}");
    match error.status() {
        Some(status)
            if status == reqwest::StatusCode::UNAUTHORIZED
                || status == reqwest::StatusCode::FORBIDDEN =>
        {
            Failure::infrastructure(format!(
                "{reason}; the server on its port refused the key Cairn gave this deployment, so it is not the server this deployment started"
            ))
        }
        _ => Failure::profile(reason),
    }
}

fn holder(id: &str) -> String {
    format!("verify:{id}")
}

fn deployment_id(profile: &InferenceProfileId, pool: &PoolKey) -> DeploymentId {
    DeploymentId::new(format!("verify-{profile}-{pool}"))
}

/// The ordinary deployment of `profile` on `pool`: what a run keeps loaded,
/// and what a run of a verified profile with no deployment there writes.
pub(crate) fn ordinary_deployment_id(profile: &InferenceProfileId, pool: &PoolKey) -> DeploymentId {
    DeploymentId::new(format!("{profile}-{pool}"))
}

/// `profile` deployed as `id` on the first machines of `pool` it needs, on a
/// port no other deployment of `inventory` on those machines listens on: the
/// one it already has when it is recorded, so a claim written again keeps it.
pub(crate) fn deployment_on(
    inventory: &Inventory,
    profile: &InferenceProfile,
    id: DeploymentId,
    pool: &Pool,
) -> Result<Deployment, String> {
    let k = profile.requirements.machines as usize;
    if pool.members.len() < k {
        return Err(format!(
            "profile {} runs on {k} machines and pool {} has {}",
            profile.id,
            pool.key,
            pool.members.len()
        ));
    }
    let machines: Vec<MachineName> = pool.machines().take(k).map(MachineName::from).collect();
    let api_port = inventory
        .port_for(&id, default_port(profile), &machines)
        .map_err(|problem| problem.to_string())?;
    Ok(Deployment {
        id,
        source: RecordSource::Cairn,
        profile: profile.id.clone(),
        head: machines[0].clone(),
        machines,
        api_port,
        api_path: "/v1".into(),
        health_path: profile
            .engine
            .server()
            .map_or(Server::Vllm.health_path(), Server::health_path)
            .into(),
        standby: false,
    })
}

/// Why writing `wanted` would overwrite a different deployment already
/// recorded under its id; `None` when none is recorded or it is identical.
pub(crate) fn identity_conflict(inventory: &Inventory, wanted: &Deployment) -> Option<String> {
    let existing = inventory.deployments.get(&wanted.id)?;
    (existing != wanted).then(|| {
        format!(
            "deployment {} is already recorded as profile {} on {} (head {}, port {}), which is not what this run would write; it is left as it is rather than overwritten",
            existing.id,
            existing.profile,
            existing
                .machines
                .iter()
                .map(|m| m.to_string())
                .collect::<Vec<_>>()
                .join("+"),
            existing.head,
            existing.api_port
        )
    })
}

/// The sha256 of a profile's canonical JSON.
pub fn digest(profile: &InferenceProfile) -> String {
    Sha256::digest(verify::canonical(profile).as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// One stored verification.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct VerificationRow {
    pub id: String,
    pub profile: String,
    pub profile_digest: String,
    pub pool: String,
    pub deployment: String,
    pub machines: Vec<String>,
    pub requested_by: String,
    pub started_at: i64,
    pub finished_at: Option<i64>,
    pub outcome: String,
    pub stage: String,
    pub reason: Option<String>,
    pub load_ms: Option<i64>,
    pub footprint: Option<BTreeMap<String, u64>>,
    /// What `footprint` was read from, as its load recorded it
    /// ([`FootprintSource`]); `None` before sources were recorded.
    pub footprint_source: Option<String>,
    /// How the load it measured spent its time, when its head split it.
    pub timing: Option<StartTiming>,
    /// The context the profile configures, confirmed enforced; the endpoint's
    /// own maximum when the profile configures none.
    pub context_tokens: Option<i64>,
    /// The longest context the endpoint reported (`/v1/models`
    /// `max_model_len`), whatever the profile configures.
    pub endpoint_max_tokens: Option<i64>,
    pub kv_tokens: Option<i64>,
    pub ttft_ms: Option<i64>,
    pub decode_tps: Option<f64>,
    pub prefill_tps: Option<f64>,
    pub embed_tps: Option<f64>,
    /// The median time a whole decision took, for a profile benchmarked
    /// over its decision wire.
    pub decide_ms: Option<i64>,
    pub engine_version: Option<String>,
    /// The generation whose draft revision this is the one claim of.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub generation_id: Option<String>,
    /// The run that wants what passes kept loaded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<i64>,
    /// Whether this claim wrote its deployment record, rather than finding an
    /// identical one already there.
    pub created_deployment: bool,
    /// Whose failure it was, for one that failed or was cancelled; `None`
    /// while it runs, for a pass, and for one recorded before causes were,
    /// which reads as the profile's.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cause: Option<FailureCause>,
}

impl VerificationRow {
    /// Whether it ended without a pass for a reason outside its profile, so
    /// the draft revision it verified may be verified again unchanged.
    pub fn infrastructure_failure(&self) -> bool {
        self.outcome != "running"
            && self.outcome != "passed"
            && self.cause == Some(FailureCause::Infrastructure)
    }

    /// The load this verification measured, while it remains in load history.
    pub fn measured_load<'a>(
        &self,
        loads: Option<&'a Vec<super::inference_control::LoadRow>>,
    ) -> Option<&'a super::inference_control::LoadRow> {
        loads?.iter().find(|load| {
            load.profile == self.profile
                && load.finished_at >= self.started_at
                && self.finished_at.is_some_and(|end| load.finished_at <= end)
        })
    }

    /// Its footprint, when that is evidence of `profile`'s need: on an Apple
    /// profile only one read from its engine
    /// ([`requires_attributed_footprint`]). Another is a legacy machine-wide
    /// reading the controller has since superseded.
    pub fn footprint_evidence(
        &self,
        profile: Option<&InferenceProfile>,
    ) -> Option<&BTreeMap<String, u64>> {
        let attributed =
            self.footprint_source.as_deref() == Some(FootprintSource::EngineTree.as_str());
        self.footprint
            .as_ref()
            .filter(|_| attributed || !profile.is_some_and(requires_attributed_footprint))
    }

    /// Whether its profile has changed since it ran.
    pub fn stale(&self, inventory: &Inventory) -> bool {
        inventory
            .profiles
            .get(&InferenceProfileId::from(self.profile.as_str()))
            .is_none_or(|profile| digest(profile) != self.profile_digest)
    }
}

const COLUMNS: &str =
    "id, profile_id, profile_digest, pool_id, deployment_id, machines_json, requested_by,
    started_at, finished_at, outcome, stage, reason, load_ms, footprint_json, context_tokens,
    kv_tokens, ttft_ms, decode_tps, prefill_tps, embed_tps, engine_version, generation_id, run_id,
    created_deployment, footprint_source, endpoint_max_tokens, timing_json, decide_ms, cause";

fn row_of(row: &cairn_db::turso::Row) -> Result<VerificationRow, cairn_db::storage::DbError> {
    Ok(VerificationRow {
        id: row.text(0)?,
        profile: row.text(1)?,
        profile_digest: row.text(2)?,
        pool: row.text(3)?,
        deployment: row.text(4)?,
        machines: serde_json::from_str(&row.text(5)?).unwrap_or_default(),
        requested_by: row.text(6)?,
        started_at: row.i64(7)?,
        finished_at: row.opt_i64(8)?,
        outcome: row.text(9)?,
        stage: row.text(10)?,
        reason: row.opt_text(11)?,
        load_ms: row.opt_i64(12)?,
        footprint: row
            .opt_text(13)?
            .and_then(|json| serde_json::from_str(&json).ok()),
        context_tokens: row.opt_i64(14)?,
        kv_tokens: row.opt_i64(15)?,
        ttft_ms: row.opt_i64(16)?,
        decode_tps: row.opt_f64(17)?,
        prefill_tps: row.opt_f64(18)?,
        embed_tps: row.opt_f64(19)?,
        decide_ms: row.opt_i64(27)?,
        engine_version: row.opt_text(20)?,
        generation_id: row.opt_text(21)?,
        run_id: row.opt_i64(22)?,
        created_deployment: row.i64(23)? != 0,
        footprint_source: row.opt_text(24)?,
        endpoint_max_tokens: row.opt_i64(25)?,
        timing: row
            .opt_text(26)?
            .and_then(|json| serde_json::from_str(&json).ok()),
        cause: row.opt_text(28)?.map(|cause| FailureCause::parse(&cause)),
    })
}

/// One stored verification.
pub async fn load_verification(db: &LocalDb, id: &str) -> Result<Option<VerificationRow>, String> {
    db.query_opt(
        format!("SELECT {COLUMNS} FROM inference_verifications WHERE id = ?1"),
        params![id],
        row_of,
    )
    .await
    .map_err(|error| format!("read inference_verifications: {error}"))
}

/// Every stored verification, newest first.
pub async fn load_verifications(db: &LocalDb) -> Result<Vec<VerificationRow>, String> {
    db.query_all(
        format!("SELECT {COLUMNS} FROM inference_verifications ORDER BY started_at DESC, id DESC"),
        (),
        row_of,
    )
    .await
    .map_err(|error| format!("read inference_verifications: {error}"))
}

async fn set_stage(db: &LocalDb, id: &str, stage: Stage) -> Result<(), String> {
    db.execute(
        "UPDATE inference_verifications SET stage = ?2 WHERE id = ?1 AND outcome = 'running'",
        params![id, stage.as_str()],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("write inference_verifications: {error}"))
}

/// Store verification `id`'s outcome unless it already ended (a cancel got
/// there first); whether this stored it. A pass is `None`; a failure is
/// `Some` of why and whose it was.
async fn finish(db: &LocalDb, id: &str, failure: Option<Failure>, at: i64) -> Result<bool, String> {
    match failure {
        None => end_as(db, id, "passed", None, None, at).await,
        Some(failure) => {
            end_as(
                db,
                id,
                "failed",
                Some(failure.reason),
                Some(failure.cause),
                at,
            )
            .await
        }
    }
}

async fn end_as(
    db: &LocalDb,
    id: &str,
    outcome: &str,
    reason: Option<String>,
    cause: Option<FailureCause>,
    at: i64,
) -> Result<bool, String> {
    db.execute(
        "UPDATE inference_verifications SET outcome = ?2, reason = ?3, finished_at = ?4,
                stage = CASE WHEN ?2 = 'passed' THEN 'done' ELSE stage END, cause = ?5
          WHERE id = ?1 AND outcome = 'running'",
        params![id, outcome, reason, at, cause.map(FailureCause::as_str)],
    )
    .await
    .map(|changed| changed > 0)
    .map_err(|error| format!("write inference_verifications: {error}"))
}

/// Whether verification `id` is still running: nothing has ended or
/// cancelled it.
async fn still_running(db: &LocalDb, id: &str) -> Result<bool, String> {
    Ok(load_verification(db, id)
        .await?
        .is_some_and(|row| row.outcome == "running"))
}

/// The context a verification records for `profile`, whose endpoint reported
/// `endpoint_max`, and why the verification fails when the profile's own is
/// not what is served. The configured context is the context; the endpoint's
/// maximum stands in only for a profile that configures none, and never
/// overwrites one. A context Cairn enforces through the server's settings
/// rather than a flag ([`cairn_inference::Native::context`]) must be what the
/// endpoint reports: another maximum means the profile's budget is not held.
/// An endpoint that reports no maximum says nothing either way.
fn served_context(
    profile: &InferenceProfile,
    endpoint_max: Option<u64>,
) -> (Option<u64>, Option<String>) {
    let configured = verify::context_of(profile);
    let context = configured.or(endpoint_max);
    let cairn_inference::Engine::Native(cairn_inference::Native {
        context: Some(set), ..
    }) = &profile.engine
    else {
        return (context, None);
    };
    let unenforced = endpoint_max.filter(|reported| reported != set).map(|reported| {
        format!(
            "its configured context of {set} tokens is not enforced: the endpoint reports a maximum of {reported}"
        )
    });
    (context, unenforced)
}

/// What was measured, written as it is learned.
#[derive(Debug, Default)]
struct Measured {
    load_ms: Option<u64>,
    timing: Option<StartTiming>,
    footprint: Option<BTreeMap<String, u64>>,
    footprint_source: Option<FootprintSource>,
    context: Option<u64>,
    endpoint_max: Option<u64>,
    kv: Option<u64>,
    version: Option<String>,
    speeds: Speeds,
}

async fn record(db: &LocalDb, id: &str, m: &Measured) -> Result<(), String> {
    db.execute(
        "UPDATE inference_verifications SET load_ms = ?2, footprint_json = ?3, context_tokens = ?4,
                kv_tokens = ?5, ttft_ms = ?6, decode_tps = ?7, prefill_tps = ?8, embed_tps = ?9,
                engine_version = ?10, footprint_source = ?11, endpoint_max_tokens = ?12,
                timing_json = ?13, decide_ms = ?14
          WHERE id = ?1 AND outcome = 'running'",
        params![
            id,
            m.load_ms.map(|v| v as i64),
            m.footprint
                .as_ref()
                .map(|f| serde_json::to_string(f).expect("footprints serialize")),
            m.context.map(|v| v as i64),
            m.kv.map(|v| v as i64),
            m.speeds.ttft_ms.map(|v| v.round() as i64),
            m.speeds.decode_tps,
            m.speeds.prefill_tps,
            m.speeds.embed_tps,
            m.version.clone(),
            m.footprint_source.map(FootprintSource::as_str),
            m.endpoint_max.map(|v| v as i64),
            m.timing
                .as_ref()
                .map(|t| serde_json::to_string(t).expect("timings serialize")),
            m.speeds.decide_ms.map(|v| v.round() as i64)
        ],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("write inference_verifications: {error}"))
}

/// What one verification is of.
#[derive(Debug, Clone)]
pub struct Planned {
    pub id: String,
    /// When it began: a phase older than this belongs to an earlier run of the
    /// same deployment and says nothing about this one.
    pub started_at: i64,
    pub profile: InferenceProfileId,
    pub pool: PoolKey,
    pub deployment: DeploymentId,
    /// Where its head is reached, as the plan was rendered.
    pub head: Address,
    /// Who the deployment stays loaded for once it passes: the operator's
    /// load that started it, or the run its claim recorded; `None` unloads it
    /// after measuring.
    pub then_keep: Option<String>,
    /// The run its claim recorded as wanting what passes kept loaded.
    pub run: Option<i64>,
    /// Whether its claim wrote the deployment record, so a failure removes
    /// only what it wrote.
    pub created_deployment: bool,
    /// It is a generation draft revision's one claim, already running, that a
    /// repeated start returned rather than starting another.
    pub replayed: bool,
}

/// The port `profile`'s engine prefers.
fn default_port(profile: &InferenceProfile) -> u16 {
    profile
        .engine
        .server()
        .map_or(Server::Vllm.default_port(), Server::default_port)
}

/// The running row a verification claims its pool with, the deployment rows
/// it writes, and the generation state it binds, all written together.
#[derive(Clone)]
struct Claim {
    id: String,
    profile: String,
    digest: String,
    pool: String,
    deployment: String,
    machines_json: String,
    requested_by: String,
    started_at: i64,
    changes: Vec<RowChange>,
    binding: Option<Binding>,
    /// The re-verify whose candidate this claim verifies.
    reverify: Option<String>,
    /// The run that wants what passes kept loaded.
    run: Option<i64>,
    created_deployment: bool,
}

/// What claiming a pool came to.
enum Claimed {
    New,
    /// Another verification runs on the pool.
    Busy(String),
    /// The draft revision's one claim was taken first; this is it.
    Replay(String),
    /// The generation, or the re-verify, is no longer bound as it was
    /// checked.
    Unbound,
}

/// The running verification whose machines include `machine`, if one is.
/// A whole-machine lease is refused while one runs there
/// ([`crate::fleet::models::hold_machine`]).
pub(crate) async fn running_on_machine(
    db: &LocalDb,
    machine: &str,
) -> Result<Option<String>, String> {
    let rows = db
        .query_all(
            "SELECT id, machines_json FROM inference_verifications WHERE outcome = 'running'",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| format!("read running verifications: {error}"))?;
    Ok(rows.into_iter().find_map(|(id, machines)| {
        serde_json::from_str::<Vec<String>>(&machines)
            .ok()?
            .iter()
            .any(|m| m == machine)
            .then_some(id)
    }))
}

/// Why `pool` may not be verified now because a whole-machine lease holds a
/// member. Read under [`INVENTORY`], which a lease acquire also holds across
/// its verification check and its row's insert, so the two exclude each other.
async fn leased_member(db: &LocalDb, pool: &Pool) -> Result<Option<String>, String> {
    let leases = cairn_db::storage::executor_leases::active_all(db)
        .await
        .map_err(|error| format!("read machine leases: {error}"))?;
    Ok(leases
        .into_iter()
        .find(|lease| {
            matches!(lease.scope, cairn_db::storage::executor_leases::LeaseScope::Whole)
                && pool.has(lease.executor_name.as_str())
        })
        .map(|lease| {
            format!(
                "pool {} has {} leased whole to {} (lease {}); verification needs the pool to itself, so it waits for the lease to end",
                pool.key, lease.executor_name, lease.holder_node_uri, lease.id
            )
        }))
}

/// Insert `claim`'s running row and its deployment unless a verification is
/// already running on its pool, and trim the profile's history on the pool to
/// [`KEPT`] rows. A generation draft's claim also binds the generation's one
/// verification of this revision, conditionally on its being still exactly
/// as checked, in the same transaction; nothing is written when it is not.
/// Two claims of one idle pool each read it idle under their own snapshot,
/// so the read alone admits both; the partial unique index over running rows
/// per pool makes the later commit conflict and re-run this closure, which
/// then finds the earlier claim.
async fn claim_pool(db: &LocalDb, claim: Claim) -> Result<Claimed, String> {
    db.write(move |conn| {
        let claim = claim.clone();
        Box::pin(async move {
            let mut running = conn
                .query(
                    "SELECT id FROM inference_verifications
                      WHERE pool_id = ?1 AND outcome = 'running' LIMIT 1",
                    params![claim.pool.clone()],
                )
                .await?;
            if let Some(row) = running.next().await? {
                return Ok(Claimed::Busy(row.text(0)?));
            }
            drop(running);
            if let Some(binding) = &claim.binding {
                // A revision has one verification, unless the one it had
                // failed for the infrastructure: that one said nothing about
                // the revision, so it is claimed again unchanged.
                let bound = conn
                    .execute(
                        "UPDATE inference_generations SET verification_id = ?1
                          WHERE id = ?2 AND state = 'running' AND draft_profile = ?3
                            AND draft_revision = ?4 AND draft_digest = ?5
                            AND (verification_id IS NULL OR verification_id IN (
                                 SELECT id FROM inference_verifications
                                  WHERE outcome IN ('failed', 'cancelled')
                                    AND cause = 'infrastructure'))",
                        params![
                            claim.id.clone(),
                            binding.generation.clone(),
                            binding.profile.clone(),
                            binding.revision,
                            binding.profile_digest.clone()
                        ],
                    )
                    .await?;
                if bound == 0 {
                    let mut current = conn
                        .query(
                            "SELECT verification_id FROM inference_generations WHERE id = ?1",
                            params![binding.generation.clone()],
                        )
                        .await?;
                    let existing = match current.next().await? {
                        Some(row) => row.opt_text(0)?,
                        None => None,
                    };
                    return Ok(existing.map_or(Claimed::Unbound, Claimed::Replay));
                }
            }
            // A re-verify's candidate is verified only while its re-verify is
            // under way, and a governed profile's re-verify admits one claim.
            if let Some(reverify) = &claim.reverify {
                let bound = conn
                    .execute(
                        "UPDATE inference_pin_moves SET verification_id = ?1
                          WHERE id = ?2 AND candidate_id = ?3 AND pool_id = ?4
                            AND state = 'verifying'
                            AND (governed = 0 OR verification_id IS NULL)",
                        params![
                            claim.id.clone(),
                            reverify.clone(),
                            claim.profile.clone(),
                            claim.pool.clone()
                        ],
                    )
                    .await?;
                if bound == 0 {
                    return Ok(Claimed::Unbound);
                }
            }
            save_rows_in(conn, claim.changes.clone(), claim.started_at, None).await?;
            conn.execute(
                "INSERT INTO inference_verifications
                   (id, profile_id, profile_digest, pool_id, deployment_id, machines_json,
                    requested_by, started_at, outcome, stage, generation_id, run_id,
                    created_deployment)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'running', 'render', ?9, ?10, ?11)",
                params![
                    claim.id.clone(),
                    claim.profile.clone(),
                    claim.digest,
                    claim.pool.clone(),
                    claim.deployment,
                    claim.machines_json,
                    claim.requested_by,
                    claim.started_at,
                    claim.binding.as_ref().map(|b| b.generation.clone()),
                    claim.run,
                    i64::from(claim.created_deployment)
                ],
            )
            .await?;
            if let Some(run) = claim.run {
                conn.execute(
                    "UPDATE inference_runs SET verification_id = ?2, updated_at = ?3
                      WHERE id = ?1 AND outcome IS NULL",
                    params![run, claim.id.clone(), claim.started_at],
                )
                .await?;
            }
            conn.execute(
                "DELETE FROM inference_verifications
                  WHERE profile_id = ?1 AND pool_id = ?2 AND outcome != 'running'
                    AND id NOT IN (SELECT id FROM inference_verifications
                                    WHERE profile_id = ?1 AND pool_id = ?2
                                    ORDER BY started_at DESC LIMIT ?3)",
                params![claim.profile, claim.pool, KEPT],
            )
            .await?;
            Ok(Claimed::New)
        })
    })
    .await
    .map_err(|error| format!("write inference_verifications: {error}"))
}

/// Who a claim's pass is kept loaded for. A generation draft's trial is kept
/// for the profile card awaiting the operator's confirmation
/// ([`super::inference_generate::trial`]); a run waiting on the generation
/// adopts it once the profile is confirmed, since the trial already runs
/// under the run's ordinary id. Any other claim is kept for the run it
/// recorded, if any.
fn keeper(generation: Option<&str>, run: Option<i64>) -> Option<String> {
    match generation {
        Some(generation) => Some(super::inference_generate::trial::requester(generation)),
        None => run.map(super::inference_run::requester),
    }
}

/// The plan of a draft revision's claim that is already running, returned to
/// a repeated start.
fn replayed(
    inventory: &Inventory,
    claim: &VerificationRow,
    network: &Network,
) -> Result<Planned, String> {
    let deployment = inventory
        .deployments
        .get(&DeploymentId::from(claim.deployment.as_str()))
        .ok_or_else(|| {
            format!(
                "verification {} is running, and its deployment {} is gone",
                claim.id, claim.deployment
            )
        })?;
    let head = rendered_head(inventory, deployment, network)
        .map_err(|problem| format!("verification {} is running: {problem}", claim.id))?;
    Ok(Planned {
        id: claim.id.clone(),
        started_at: claim.started_at,
        profile: InferenceProfileId::from(claim.profile.as_str()),
        pool: PoolKey::from(claim.pool.as_str()),
        deployment: deployment.id.clone(),
        head,
        then_keep: keeper(claim.generation_id.as_deref(), claim.run_id),
        run: claim.run_id,
        created_deployment: claim.created_deployment,
        replayed: true,
    })
}

/// Refuse a verification that cannot start, write its deployment and its row,
/// and return what to run. Every way a verification starts comes through
/// here, so this is where a generation's draft is held to its one claim per
/// revision: the snapshot checked is the snapshot claimed and rendered, read
/// and claimed under the inventory lock so nothing replaces it in between,
/// and a refusal writes nothing. A machine it would use whose address is
/// unknown is refused before anything is written. A repeated start of a draft
/// revision whose one claim is running returns that claim.
pub async fn begin(
    db: &LocalDb,
    profile_id: &str,
    pool: &Pool,
    network: &Network,
    requested_by: &str,
    now: i64,
) -> Result<Planned, String> {
    let pool_id = &pool.key;
    let held = INVENTORY.lock().await;
    let inventory = load_inventory(db).await?;
    let profile = inventory
        .profiles
        .get(&InferenceProfileId::from(profile_id))
        .ok_or_else(|| {
            format!("there is no profile {profile_id}; cairn://inference/profiles lists them")
        })?
        .clone();
    if !profile.engine.is_runnable_form() {
        return Err(format!(
            "profile {profile_id} is a {} profile; verification measures container and native profiles",
            profile.engine.kind()
        ));
    }
    let k = profile.requirements.machines as usize;
    if pool.members.len() < k {
        return Err(format!(
            "profile {profile_id} runs on {k} machines and pool {pool_id} has {}",
            pool.members.len()
        ));
    }
    let (binding, reverify) = match Gate::load(db)
        .await?
        .verification_admission(&profile, pool_id.as_str())?
    {
        Admission::Ordinary => (None, None),
        Admission::Draft(binding) => (Some(binding), None),
        Admission::Reverify(id) => (None, Some(id)),
        Admission::Replay(claim) => return replayed(&inventory, &claim, network),
    };
    if let Some(why) = leased_member(db, pool).await? {
        return Err(why);
    }
    let id = uuid::Uuid::new_v4().to_string();
    for (pinned, stored) in load_pins(db).await? {
        let on_pool = inventory
            .deployments
            .get(&pinned)
            .is_some_and(|d| d.machines.iter().any(|m| pool.has(m.as_str())));
        if !on_pool {
            continue;
        }
        let holder = &stored.pin.holder;
        if holder.starts_with("verify:") {
            return Err(format!(
                "pool {pool_id} is already being verified ({holder}); wait for it to finish"
            ));
        }
        return Err(format!(
            "pool {pool_id} is pinned by {holder} ({}); verification needs the pool to itself, so it waits for that pin to be released",
            stored.model
        ));
    }
    let machines: Vec<MachineName> = pool.machines().take(k).map(MachineName::from).collect();
    if let Some(problem) = Addresses::new(&inventory, network).unreachable(&machines[0], &machines)
    {
        return Err(format!(
            "profile {profile_id} cannot be verified on pool {pool_id}: {problem}"
        ));
    }
    // A run that wants this draft loaded is read here, from the database,
    // under the inventory lock the claim is written under: its trial runs
    // under the final ordinary id, chosen now and never renamed, which the
    // ordinary load confirming its profile starts afresh.
    let run = match &binding {
        Some(binding) => {
            super::inference_run::active_for_generation(db, &binding.generation).await?
        }
        None => None,
    };
    let id_here = match &run {
        Some(_) => ordinary_deployment_id(&profile.id, pool_id),
        None => deployment_id(&profile.id, pool_id),
    };
    let deployment = deployment_on(&inventory, &profile, id_here, pool)?;
    if run.is_some() {
        if let Some(conflict) = identity_conflict(&inventory, &deployment) {
            return Err(format!(
                "profile {profile_id} cannot be verified on pool {pool_id} for its run: {conflict}; nothing was written"
            ));
        }
    }
    let created_deployment = !inventory.deployments.contains_key(&deployment.id);
    let binding_generation = binding.as_ref().map(|binding| binding.generation.clone());
    let mut records = Inventory::default();
    records.insert_deployment(deployment.clone());
    let (changes, _) = prepare_inventory_write(
        db,
        &inventory,
        &Authoring::Patch {
            upsert: Some(records.to_yaml()),
            remove: Removals::default(),
        },
        &held,
    )
    .await?;
    let claim = Claim {
        id: id.clone(),
        profile: profile.id.to_string(),
        digest: digest(&profile),
        pool: pool_id.to_string(),
        deployment: deployment.id.to_string(),
        machines_json: serde_json::to_string(
            &machines.iter().map(|m| m.to_string()).collect::<Vec<_>>(),
        )
        .expect("machine names serialize"),
        requested_by: requested_by.to_string(),
        started_at: now,
        changes,
        binding,
        reverify,
        run,
        created_deployment,
    };
    match claim_pool(db, claim).await? {
        Claimed::New => {}
        Claimed::Busy(running) => {
            return Err(format!(
                "pool {pool_id} is already being verified (verification {running}); wait for it to finish"
            ))
        }
        Claimed::Replay(claimed) => {
            let claim = load_verifications(db)
                .await?
                .into_iter()
                .find(|row| row.id == claimed && row.outcome == "running")
                .ok_or_else(|| {
                    format!(
                        "profile {profile_id} cannot be verified: this revision already had its one verification, {claimed}, and the profile caused its failure; write a revised draft"
                    )
                })?;
            return replayed(&load_inventory(db).await?, &claim, network);
        }
        Claimed::Unbound => {
            return Err(format!(
                "profile {profile_id} cannot be verified: its generation or re-verify changed while the verification was being claimed; nothing was written"
            ))
        }
    }
    drop(held);
    let head = match rendered_head(&inventory, &deployment, network) {
        Ok(head) => head,
        Err(problem) => {
            let reason = format!("it cannot be rendered into scripts for its head: {problem}");
            finish(db, &id, Some(Failure::profile(reason.clone())), now).await?;
            if run.is_some() && created_deployment {
                remove_deployment(db, &deployment.id).await;
            }
            // The orchestrator's settlement (the agent's result, the catalog)
            // follows from the caller's replay of what is owed.
            promotion::settled(db, &id).await;
            return Err(format!(
                "verification {id} failed at render, before anything was stopped: {reason}"
            ));
        }
    };
    Ok(Planned {
        id,
        started_at: now,
        profile: profile.id,
        pool: pool_id.clone(),
        deployment: deployment.id,
        head,
        then_keep: keeper(binding_generation.as_deref(), run),
        run,
        created_deployment,
        replayed: false,
    })
}

/// Remove deployment `id`'s record, written by a claim whose verification
/// failed. Logs rather than raises: the verification's outcome stands.
async fn remove_deployment(db: &LocalDb, id: &DeploymentId) {
    let removal = Authoring::Patch {
        upsert: None,
        remove: Removals {
            deployments: vec![id.clone()],
            ..Removals::default()
        },
    };
    if let Err(error) = write_inventory(db, &removal).await {
        log::warn!("inference: deployment {id} its failed verification wrote stays: {error}");
    }
}

/// How one verification ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Passed,
    Failed(String),
    /// It was cancelled while it ran, for this reason; [`cancel`] stored and
    /// settled it, and nothing after it in the same sequence runs.
    Cancelled(String),
    /// It failed because the context did not fit; the profile was clamped and
    /// should be verified again.
    Clamped {
        reason: String,
        context: u64,
    },
}

async fn phase(db: &LocalDb, deployment: &DeploymentId) -> Result<Option<Phase>, String> {
    Ok(load_states(db)
        .await?
        .get(deployment)
        .map(|row| row.phase.clone()))
}

/// Poll `deployment`'s phase until `done`, the bound passes, or, with
/// `while_running`, that verification stops running (it was cancelled).
async fn wait_for(
    db: &LocalDb,
    act: &dyn Act,
    deployment: &DeploymentId,
    bound_secs: u64,
    while_running: Option<&str>,
    done: impl Fn(&Phase) -> bool,
) -> Result<Option<Phase>, String> {
    let deadline = act.now_ms() + bound_secs as i64 * 1_000;
    loop {
        let current = phase(db, deployment).await?;
        if current.as_ref().is_some_and(&done) {
            return Ok(current);
        }
        if act.now_ms() >= deadline {
            return Ok(current);
        }
        if let Some(id) = while_running {
            if !still_running(db, id).await? {
                return Ok(current);
            }
        }
        act.sleep(POLL_MS).await;
    }
}

/// Let the verification's deployment go: unload it and wait for it to stop
/// holding its machines. What went wrong, if anything.
async fn release(db: &LocalDb, act: &dyn Act, plan: &Planned) -> Vec<String> {
    let mut problems = Vec::new();
    if let Err(why) = act
        .unload(plan.deployment.to_string(), holder(&plan.id))
        .await
    {
        problems.push(why);
    }
    let _ = wait_for(
        db,
        act,
        &plan.deployment,
        STOP_REPORT_BOUND_SECS,
        None,
        |p| !p.reserves(),
    )
    .await;
    problems
}

/// Keep a passed verification's deployment loaded for `requester`: record
/// their request for it while the verification's pin still holds it, then
/// release the pin, so it is never stopped and started again. A request that
/// cannot be recorded leaves it to be unloaded as a verification on its own
/// is. What went wrong, if anything.
async fn keep(db: &LocalDb, act: &dyn Act, plan: &Planned, requester: &str) -> Vec<String> {
    hand_over(
        db,
        act,
        &plan.id,
        &plan.profile,
        &plan.deployment,
        &plan.pool,
        requester,
    )
    .await
}

/// [`keep`] for verification `id` of `profile` on `pool`, whose pin holds
/// `deployment`.
async fn hand_over(
    db: &LocalDb,
    act: &dyn Act,
    id: &str,
    profile: &InferenceProfileId,
    deployment: &DeploymentId,
    pool: &PoolKey,
    requester: &str,
) -> Vec<String> {
    let model = load_inventory(db).await.and_then(|inventory| {
        inventory
            .profiles
            .get(profile)
            .map(|profile| profile.model.name.clone())
            .ok_or_else(|| "the profile is gone".to_string())
    });
    let requested = match model {
        Ok(model) => {
            act.request(
                deployment.to_string(),
                model,
                pool.to_string(),
                requester.to_string(),
            )
            .await
        }
        Err(why) => Err(why),
    };
    if let Err(why) = requested {
        let mut problems = vec![format!(
            "it could not be kept loaded for {requester}: {why}"
        )];
        if let Err(why) = act.unload(deployment.to_string(), holder(id)).await {
            problems.push(why);
        }
        let _ = wait_for(db, act, deployment, STOP_REPORT_BOUND_SECS, None, |p| {
            !p.reserves()
        })
        .await;
        return problems;
    }
    match act.unpin(deployment.to_string(), holder(id)).await {
        Ok(_) => Vec::new(),
        Err(why) => vec![why],
    }
}

/// Whether `plan`'s pass is still the trial its generation's profile card
/// awaits confirmation of ([`Gate::trial_of`]): only then is its engine
/// handed to the card.
async fn trial_admits(db: &LocalDb, plan: &Planned) -> Result<bool, String> {
    let inventory = load_inventory(db).await?;
    let (Some(profile), Some(deployment)) = (
        inventory.profiles.get(&plan.profile),
        inventory.deployments.get(&plan.deployment),
    ) else {
        return Ok(false);
    };
    Ok(Gate::load(db)
        .await?
        .trial_of(profile, deployment)
        .is_some_and(|pass| pass.id == plan.id))
}

/// Whether a pass of a generation's draft promoted it: only a promoted pass
/// is handed to an ordinary request. A profile no generation owns has nothing
/// to promote.
async fn promoted_by(db: &LocalDb, plan: &Planned) -> Result<bool, String> {
    Ok(promotion::load_owned(db)
        .await?
        .get(plan.profile.as_str())
        .is_none_or(|owned| owned.promoted.as_deref() == Some(plan.id.as_str())))
}

/// Rewrite verification `id`'s stored reason with what went wrong after its
/// outcome was stored.
async fn add_afterwards(
    db: &LocalDb,
    id: &str,
    reason: Option<String>,
    problems: &[String],
) -> Result<(), String> {
    if problems.is_empty() {
        return Ok(());
    }
    let said = match reason {
        Some(reason) => format!("{reason}; afterwards: {}", problems.join("; ")),
        None => format!("passed; afterwards: {}", problems.join("; ")),
    };
    db.execute(
        "UPDATE inference_verifications SET reason = ?2 WHERE id = ?1",
        params![id, said],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("write inference_verifications: {error}"))
}

/// Run one verification to its end, then settle it.
///
/// One that is not kept is unloaded, then its outcome stored and settled. One
/// that is kept (for a load, or a run) has its pass stored and settled first,
/// while its pin still holds the pool, and only then is handed to an ordinary
/// request; a generated profile that is not promoted is unloaded instead,
/// never left resident unpromoted.
///
/// A generation draft's claim is a trial. Its pass promotes nothing until the
/// operator confirms the profile Cairn renders from it, but its engine is
/// kept loaded for that profile's card while it awaits confirmation
/// ([`super::inference_generate::trial`]), handed over only while the gate
/// still admits it as that trial. Confirming with a run waiting adopts the
/// kept engine; otherwise the trial module stops it.
///
/// A generation's draft is never revised by its own verification: clamping its
/// context would change the revision this claim is for and its profile
/// shows. A draft whose context does not fit its cache fails, naming the cache
/// it measured, so the generation can write a revision that fits. The same
/// holds for the candidate of a generated profile's re-verify, which is
/// exactly the surface its re-verify recorded.
pub async fn run(db: &LocalDb, act: &dyn Act, plan: &Planned) -> Result<Outcome, String> {
    let generated = promotion::load_owned(db)
        .await?
        .contains_key(plan.profile.as_str())
        || super::inference_reverify::approved_candidate(db, plan.profile.as_str()).await?;
    let Some(claimed) = load_verification(db, &plan.id).await? else {
        return Err(format!("verification {} is gone", plan.id));
    };
    if claimed.outcome != "running" {
        return Ok(cancelled(db, act, plan).await);
    }
    let trial = claimed.generation_id.is_some();
    set_stage(db, &plan.id, Stage::Start).await?;
    if let Err(why) = act.pin(plan.deployment.to_string(), holder(&plan.id)).await {
        // Placement refused to hold the pool for it: nothing ran.
        let failure = Failure::infrastructure(why.clone());
        if !finish(db, &plan.id, Some(failure), act.now_ms()).await? {
            return Ok(cancelled(db, act, plan).await);
        }
        if plan.run.is_some() && plan.created_deployment {
            remove_deployment(db, &plan.deployment).await;
        }
        act.settled(plan.id.clone()).await;
        act.runs_changed().await;
        return Ok(Outcome::Failed(why));
    }
    let mut measured = measure(db, act, plan).await;
    // A cancel ended it while it measured: whatever measuring came to (most
    // often a load that stopped answering because the cancel stopped it) is
    // not its outcome.
    if !still_running(db, &plan.id).await? {
        return Ok(cancelled(db, act, plan).await);
    }
    if generated {
        if let Ok(m) = &measured {
            if let Some(kv) = m.kv.filter(|kv| m.context.is_some_and(|c| c > *kv)) {
                record(db, &plan.id, m).await?;
                measured = Err(Failure::profile(format!(
                    "it served, but its context of {} tokens is larger than the {kv}-token KV cache it measured; a generated draft is not revised by its verification, so it needs a revision whose context fits",
                    m.context.unwrap_or_default()
                )));
            }
        }
    }
    let keeping = match (&measured, &plan.then_keep) {
        (Ok(_), Some(requester)) => Some(requester.clone()),
        _ => None,
    };
    let problems = match keeping {
        Some(_) => Vec::new(),
        None => release(db, act, plan).await,
    };
    let (outcome, failure) = match measured {
        Ok(m) => {
            record(db, &plan.id, &m).await?;
            let clamp = m.kv.filter(|kv| m.context.is_some_and(|c| c > *kv));
            if let Some(kv) = clamp {
                // The pass measured the cache the clamp is cut to, so it is
                // the measured fit of the revised profile, not a stale one.
                if let Some(revised) = clamp_profile(db, &plan.profile, kv).await? {
                    set_digest(db, &plan.id, &revised).await?;
                }
            }
            (Outcome::Passed, None)
        }
        Err(failure) => match verify::kv_limit_from_failure(&failure.reason) {
            Some(kv) if !generated && clamp_profile(db, &plan.profile, kv).await?.is_some() => (
                Outcome::Clamped {
                    reason: failure.reason.clone(),
                    context: kv / 1024 * 1024,
                },
                Some(Failure::profile(failure.reason)),
            ),
            _ => (Outcome::Failed(failure.reason.clone()), Some(failure)),
        },
    };
    let reason = match (&failure, problems.is_empty()) {
        (failure, true) => failure.as_ref().map(|failure| failure.reason.clone()),
        (Some(failure), false) => Some(format!(
            "{}; afterwards: {}",
            failure.reason,
            problems.join("; ")
        )),
        (None, false) => Some(format!("passed; afterwards: {}", problems.join("; "))),
    };
    let stored = match failure {
        Some(failure) => {
            let failure = Failure {
                reason: reason.clone().unwrap_or_default(),
                cause: failure.cause,
            };
            finish(db, &plan.id, Some(failure), act.now_ms()).await?
        }
        None => {
            let stored = finish(db, &plan.id, None, act.now_ms()).await?;
            if stored && reason.is_some() {
                add_afterwards(db, &plan.id, None, &problems).await?;
            }
            stored
        }
    };
    if !stored {
        return Ok(cancelled(db, act, plan).await);
    }
    act.settled(plan.id.clone()).await;
    match keeping {
        Some(requester) if outcome == Outcome::Passed => {
            let (admitted, why) = if trial {
                (
                    trial_admits(db, plan).await?,
                    "its generation no longer awaits confirmation of this pass",
                )
            } else {
                (
                    promoted_by(db, plan).await?,
                    "its pass did not promote the generated profile",
                )
            };
            let handed = if admitted {
                keep(db, act, plan, &requester).await
            } else {
                let mut problems = vec![format!(
                    "it was not kept loaded for {requester}: {why} {}",
                    plan.profile
                )];
                problems.extend(release(db, act, plan).await);
                problems
            };
            add_afterwards(db, &plan.id, reason, &handed).await?;
        }
        // Kept only once measured, which is a pass.
        _ => {}
    }
    if outcome != Outcome::Passed && plan.run.is_some() && plan.created_deployment {
        remove_deployment(db, &plan.deployment).await;
    }
    act.runs_changed().await;
    Ok(outcome)
}

/// The task's side of a cancel [`cancel`] already stored and unloaded: unload
/// again (which changes nothing unless the task pinned its deployment after
/// the cancel unloaded it) and wait for the stop, then remove the deployment
/// record its claim wrote for a run and settle it, as a failure is settled.
/// Settling after the stop is what lets an ended generation's draft be
/// removed, which is refused while its engine still occupies the machines.
async fn cancelled(db: &LocalDb, act: &dyn Act, plan: &Planned) -> Outcome {
    let _ = release(db, act, plan).await;
    if plan.run.is_some() && plan.created_deployment {
        remove_deployment(db, &plan.deployment).await;
    }
    act.settled(plan.id.clone()).await;
    act.runs_changed().await;
    let reason = load_verification(db, &plan.id)
        .await
        .ok()
        .flatten()
        .and_then(|row| row.reason)
        .unwrap_or_else(|| CANCELLED.to_string());
    Outcome::Cancelled(reason)
}

/// Cancel running verification `id` for `reason`: end it `cancelled` and
/// unload its deployment (its pin revoked, a request waiting on it cancelled,
/// and its stop sent, which aborts a start still fetching weights), so its
/// pool takes another verification as soon as this returns. Its background
/// task notices at its next poll, waits for the stop and settles it
/// ([`cancelled`]). A verification that already ended is refused, naming how.
pub async fn cancel(db: &LocalDb, act: &dyn Act, id: &str, reason: &str) -> Result<String, String> {
    let row = load_verification(db, id).await?.ok_or_else(|| {
        format!("there is no verification {id}; cairn://inference/verifications lists them")
    })?;
    // Whoever cancelled it, the profile did not fail: its revision may be
    // verified again.
    if !end_as(
        db,
        id,
        CANCELLED,
        Some(reason.to_string()),
        Some(FailureCause::Infrastructure),
        act.now_ms(),
    )
    .await?
    {
        let ended = load_verification(db, id)
            .await?
            .map_or(row.outcome, |row| row.outcome);
        return Err(format!(
            "verification {id} already ended {ended}; there is nothing to cancel"
        ));
    }
    let mut problems = Vec::new();
    if let Err(why) = act.unload(row.deployment.clone(), holder(id)).await {
        // Nothing was pinned, waiting or running: it was cancelled before
        // placement acted on it.
        if phase(db, &DeploymentId::from(row.deployment.as_str()))
            .await?
            .is_some_and(|phase| phase.reserves())
        {
            problems.push(why);
        }
    }
    add_afterwards(db, id, Some(reason.to_string()), &problems).await?;
    act.runs_changed().await;
    let mut said = format!(
        "Cancelled verification {id} of profile {} on pool {}: {reason}. Its deployment {} is unloaded (its pin revoked and its stop sent, which ends a weight download in progress), so pool {} is free for another verification.",
        row.profile, row.pool, row.deployment, row.pool
    );
    if !problems.is_empty() {
        said.push_str(&format!(" Unloading it said: {}", problems.join("; ")));
    }
    Ok(said)
}

/// The outcome a cancelled verification is stored with.
pub const CANCELLED: &str = "cancelled";

/// Whether `actor` may cancel verification `row`: whoever requested it, the
/// agent bound to the generation whose draft it verifies, whoever requested
/// the run that started that generation, or the operator.
pub async fn may_cancel(db: &LocalDb, row: &VerificationRow, actor: &str) -> Result<bool, String> {
    if actor == super::inference_overview::OPERATOR || actor == row.requested_by {
        return Ok(true);
    }
    if let Some(generation) = row.generation_id.as_deref() {
        if super::inference_generate::get_generation(db, generation)
            .await?
            .is_some_and(|generation| generation.node_uri == actor)
        {
            return Ok(true);
        }
    }
    let Some(run) = super::inference_run::run_of_verification(db, row).await? else {
        return Ok(false);
    };
    Ok(super::inference_run::get_run(db, run)
        .await?
        .is_some_and(|run| run.requested_by == actor))
}

/// [`cancel`] verification `id` if it is still running, from a path that ends
/// what started it; `None` when it had already ended.
pub async fn cancel_if_running(
    orch: &super::Orchestrator,
    id: &str,
    reason: &str,
) -> Result<Option<String>, String> {
    if !still_running(&orch.db.local, id).await? {
        return Ok(None);
    }
    let live = Live::new(orch.clone())?;
    match cancel(&orch.db.local, &live, id, reason).await {
        Ok(said) => Ok(Some(said)),
        // It ended on its own between the read and the cancel.
        Err(_) if !still_running(&orch.db.local, id).await? => Ok(None),
        Err(why) => Err(why),
    }
}

async fn set_digest(db: &LocalDb, id: &str, digest: &str) -> Result<(), String> {
    db.execute(
        "UPDATE inference_verifications SET profile_digest = ?2 WHERE id = ?1",
        params![id, digest],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("write inference_verifications: {error}"))
}

/// Clamp the profile's context in place; the revised profile's digest when it
/// changed.
async fn clamp_profile(
    db: &LocalDb,
    profile: &InferenceProfileId,
    kv: u64,
) -> Result<Option<String>, String> {
    let inventory = load_inventory(db).await?;
    let Some(revised) = inventory
        .profiles
        .get(profile)
        .and_then(|r| verify::clamp_context(r, kv))
    else {
        return Ok(None);
    };
    let revised_digest = digest(&revised);
    let mut records = Inventory::default();
    records.insert_profile(revised);
    write_inventory(
        db,
        &Authoring::Patch {
            upsert: Some(records.to_yaml()),
            remove: Removals::default(),
        },
    )
    .await?;
    Ok(Some(revised_digest))
}

/// Measure `plan`'s deployment. Each failure is classified where it arises:
/// a failed start carries the cause its phase recorded; a start never acted on
/// within the bound, a profile or deployment that went away, a head with no
/// address and Cairn's own storage errors are the infrastructure's; an
/// unenforced context and a wrong benchmark answer are the profile's.
async fn measure(db: &LocalDb, act: &dyn Act, plan: &Planned) -> Result<Measured, Failure> {
    let cairn = Failure::infrastructure;
    // Only a phase this run produced counts: the deployment id is reused
    // across runs, and placement starts it on its own pass once its machines
    // have room, so until then the stored phase is the previous run's.
    let started = plan.started_at;
    let reached = wait_for(
        db,
        act,
        &plan.deployment,
        START_REPORT_BOUND_SECS,
        Some(&plan.id),
        |p| match p {
            Phase::Healthy { since_ms, .. } => *since_ms >= started,
            Phase::Failed { at_ms, .. } => *at_ms >= started,
            _ => false,
        },
    )
    .await
    .map_err(cairn)?;
    let since = match reached {
        Some(Phase::Healthy { since_ms, .. }) if since_ms >= started => since_ms,
        Some(Phase::Failed {
            at_ms,
            reason,
            cause,
            ..
        }) if at_ms >= started => return Err(Failure { reason, cause }),
        // The head reports a start's own failure well inside this bound, so
        // a start still unreported here is one placement or the head never
        // got to.
        other => {
            return Err(cairn(format!(
                "it was not healthy within {START_REPORT_BOUND_SECS}s; it was {}",
                other.as_ref().map_or("never acted on", Phase::label)
            )))
        }
    };
    set_stage(db, &plan.id, Stage::Health)
        .await
        .map_err(cairn)?;
    let inventory = load_inventory(db).await.map_err(cairn)?;
    let profile = inventory
        .profiles
        .get(&plan.profile)
        .ok_or_else(|| cairn("the profile is gone".into()))?
        .clone();
    let deployment = inventory
        .deployments
        .get(&plan.deployment)
        .ok_or_else(|| cairn("the deployment is gone".into()))?
        .clone();
    let address = Addresses::new(&inventory, &act.network())
        .from_orch(&deployment.head)
        .ok_or_else(|| cairn(format!("the head {}", unknown_address(&deployment.head))))?
        .address;
    let key = inference_keys::key(&plan.deployment);
    let mut measured = Measured {
        context: verify::context_of(&profile),
        ..Measured::default()
    };

    let attributed_only = requires_attributed_footprint(&profile);
    let footprint_by = since + SETTLE_MS + 60_000;
    loop {
        let load = load_history(db)
            .await
            .map_err(cairn)?
            .get(&plan.deployment)
            .and_then(|loads| {
                loads
                    .iter()
                    .find(|l| l.healthy && l.finished_at == since)
                    .cloned()
            });
        if let Some(load) = &load {
            measured.load_ms = load.load_ms;
            measured.timing = load.timing.clone();
            measured.footprint = load.footprint_evidence(attributed_only).cloned();
            measured.footprint_source = measured
                .footprint
                .as_ref()
                .and(load.footprint_source.or(Some(FootprintSource::GpuReading)));
        }
        if measured.footprint.is_some()
            || act.now_ms() >= footprint_by
            || !still_running(db, &plan.id).await.map_err(cairn)?
        {
            break;
        }
        act.sleep(POLL_MS).await;
    }

    let api_base = deployment.api_base(&address);
    if let Some(models) = act.get(format!("{api_base}/models"), key.clone()).await {
        measured.endpoint_max =
            cairn_inference::served::max_model_len(&models, &profile.served_name);
    }
    let (context, unenforced) = served_context(&profile, measured.endpoint_max);
    measured.context = context;
    if let Some(metrics) = act.get(deployment.metrics_url(&address), key.clone()).await {
        measured.kv = cairn_inference::metrics::kv_cache_tokens(&metrics);
    }
    let origin = api_base.trim_end_matches(&deployment.api_path).to_string();
    let version = act.get(format!("{origin}/version"), key.clone()).await;
    measured.version = version.and_then(|body| {
        serde_json::from_str::<serde_json::Value>(&body)
            .ok()?
            .get("version")?
            .as_str()
            .map(str::to_string)
    });
    record(db, &plan.id, &measured).await.map_err(cairn)?;
    if let Some(why) = unenforced {
        return Err(Failure::profile(why));
    }

    set_stage(db, &plan.id, Stage::Benchmark)
        .await
        .map_err(cairn)?;
    let mut effective = profile.clone();
    act.declare_capabilities(&mut effective);
    let verbs = cairn_inference::resolve_capabilities(&effective, Some(&inventory)).verbs;
    let kind = verify::benchmark(&effective, &verbs);
    let speeds = benchmark(act, kind, &profile, &api_base, key).await;
    measured.speeds = match speeds {
        Ok(speeds) => speeds,
        Err(failure) => return Err(benchmark_failure(db, plan, failure).await),
    };
    Ok(measured)
}

/// The profile's benchmark against its healthy endpoint.
async fn benchmark(
    act: &dyn Act,
    kind: Benchmark,
    profile: &InferenceProfile,
    api_base: &str,
    key: Option<DeploymentApiKey>,
) -> Result<Speeds, Failure> {
    let (api_base, model) = (api_base.to_string(), profile.served_name.clone());
    Ok(match kind {
        Benchmark::Embed => {
            let mut samples = Vec::new();
            for _ in 0..3 {
                samples.push(
                    act.embed(api_base.clone(), model.clone(), key.clone())
                        .await?,
                );
            }
            verify::embed_speeds(&samples).map_err(Failure::profile)?
        }
        Benchmark::Chat => {
            act.chat(api_base.clone(), model.clone(), key.clone())
                .await?;
            let mut samples = Vec::new();
            for _ in 0..3 {
                samples.push(
                    act.chat(api_base.clone(), model.clone(), key.clone())
                        .await?,
                );
            }
            verify::chat_speeds(&samples).map_err(Failure::profile)?
        }
        Benchmark::SystemOne => {
            act.decide(api_base.clone(), model.clone(), key.clone())
                .await?;
            let mut samples = Vec::new();
            for _ in 0..3 {
                samples.push(
                    act.decide(api_base.clone(), model.clone(), key.clone())
                        .await?,
                );
            }
            verify::decide_speeds(&samples).map_err(Failure::profile)?
        }
    })
}

/// A benchmark failure, with what its deployment's own phase says about it.
/// A deployment that failed meanwhile names its failure and that failure's
/// cause (the engine exited and stopped answering: the profile's); one that
/// was stopped meanwhile was stopped by placement or the operator, so the
/// benchmark lost its engine to the infrastructure. Otherwise the failure
/// stands as the request classified it.
async fn benchmark_failure(db: &LocalDb, plan: &Planned, failure: Failure) -> Failure {
    if failure.cause == FailureCause::Infrastructure {
        return failure;
    }
    match phase(db, &plan.deployment).await {
        Ok(Some(Phase::Failed {
            at_ms,
            reason,
            cause,
            ..
        })) if at_ms >= plan.started_at => Failure {
            reason: format!(
                "{}; its deployment failed meanwhile: {reason}",
                failure.reason
            ),
            cause,
        },
        Ok(Some(Phase::Stopping { since_ms } | Phase::Stopped { since_ms }))
            if since_ms >= plan.started_at =>
        {
            Failure::infrastructure(format!(
                "{}; its deployment was stopped meanwhile, so its engine did not fail on its own",
                failure.reason
            ))
        }
        _ => failure,
    }
}

/// Fail every verification a stopped orch left running, and undo what it
/// held. A pass that was stored and settled but not yet handed to its run's
/// request is not a running verification: its deployment is handed over now
/// if its pass promoted it, and unloaded otherwise.
pub async fn recover(db: &LocalDb, act: &dyn Act) -> Result<Vec<String>, String> {
    let rows = load_verifications(db).await?;
    let running: Vec<&VerificationRow> =
        rows.iter().filter(|row| row.outcome == "running").collect();
    let mut recovered = Vec::new();
    for row in &running {
        if !finish(
            db,
            &row.id,
            Some(Failure::infrastructure("orch restarted")),
            act.now_ms(),
        )
        .await?
        {
            continue;
        }
        let _ = act.unload(row.deployment.clone(), holder(&row.id)).await;
        if row.run_id.is_some() && row.created_deployment {
            remove_deployment(db, &DeploymentId::from(row.deployment.as_str())).await;
        }
        act.settled(row.id.clone()).await;
        recovered.push(row.id.clone());
    }
    let pins = load_pins(db).await?;
    // A pass stored before the crash is settled first (settling repeats
    // nothing), so a promotion it earned decides its handover below.
    for stored in pins.values() {
        let Some(id) = stored.pin.holder.strip_prefix("verify:") else {
            continue;
        };
        if rows
            .iter()
            .any(|row| row.id == id && row.outcome == "passed")
        {
            act.settled(id.to_string()).await;
        }
    }
    let owned = promotion::load_owned(db).await?;
    for (deployment, stored) in pins {
        let Some(id) = stored.pin.holder.strip_prefix("verify:") else {
            continue;
        };
        let awaiting = rows.iter().find(|row| {
            row.id == id
                && row.outcome == "passed"
                && row.deployment == deployment.as_str()
                && row.run_id.is_some()
                && owned
                    .get(&row.profile)
                    .is_none_or(|owned| owned.promoted.as_deref() == Some(row.id.as_str()))
        });
        match awaiting {
            Some(row) => {
                let requester = super::inference_run::requester(row.run_id.unwrap_or_default());
                let problems = hand_over(
                    db,
                    act,
                    &row.id,
                    &InferenceProfileId::from(row.profile.as_str()),
                    &deployment,
                    &PoolKey::from(row.pool.as_str()),
                    &requester,
                )
                .await;
                add_afterwards(db, &row.id, row.reason.clone(), &problems).await?;
            }
            None => {
                let _ = act.unload(deployment.to_string(), stored.pin.holder).await;
            }
        }
    }
    act.runs_changed().await;
    Ok(recovered)
}

/// The profiles of `model` (its real name, case-insensitive) to try on a pool
/// of `size` machines of `family` hardware, imported first, then generated,
/// more precise before less and fewer machines first.
pub fn candidates(
    inventory: &Inventory,
    model: &str,
    size: usize,
    family: Option<AcceleratorFamily>,
) -> Vec<InferenceProfileId> {
    let mut profiles: Vec<&InferenceProfile> = inventory
        .profiles
        .values()
        .filter(|r| r.model.name.trim().eq_ignore_ascii_case(model.trim()))
        .filter(|r| r.engine.is_runnable_form())
        .filter(|r| r.requirements.machines as usize <= size)
        .filter(|r| match (family, r.requirements.accelerator) {
            (Some(family), Some(accelerator)) => accelerator.family == family,
            _ => true,
        })
        .collect();
    let rank = |r: &InferenceProfile| match r.origin {
        ProfileOrigin::Imported { .. } => 0,
        ProfileOrigin::Authored => 1,
        ProfileOrigin::Generated { .. } => 2,
    };
    profiles.sort_by(|a, b| {
        rank(a)
            .cmp(&rank(b))
            .then_with(|| {
                let p = |r: &InferenceProfile| {
                    cairn_inference::fit::precision(r.quantization.as_deref().unwrap_or(""))
                };
                p(b).cmp(&p(a))
            })
            .then(a.requirements.machines.cmp(&b.requirements.machines))
            .then(a.id.cmp(&b.id))
    });
    profiles.into_iter().map(|r| r.id.clone()).collect()
}

/// Verify `profiles` in order on `pool`, each once more after a clamp, until
/// one passes (or every one, with `all`, unless what passes is kept loaded,
/// for `then_keep` or for the run a claim recorded). Each verification is its
/// own row.
#[allow(clippy::too_many_arguments)]
pub async fn verify_in_order(
    db: &LocalDb,
    act: &dyn Act,
    profiles: Vec<InferenceProfileId>,
    pool: &Pool,
    requested_by: &str,
    all: bool,
    then_keep: Option<&str>,
    first: Option<Planned>,
) -> Result<Vec<(String, Outcome)>, String> {
    let mut results = Vec::new();
    let mut first = first;
    for profile in profiles {
        let mut clamps = 0;
        loop {
            let mut plan = match first.take() {
                Some(plan) if plan.profile == profile => plan,
                _ => match begin(
                    db,
                    profile.as_str(),
                    pool,
                    &act.network(),
                    requested_by,
                    act.now_ms(),
                )
                .await
                {
                    Ok(plan) if plan.replayed => {
                        results.push((
                            plan.id.clone(),
                            Outcome::Failed(format!(
                                "verification {} of it is already running",
                                plan.id
                            )),
                        ));
                        break;
                    }
                    Ok(plan) => plan,
                    Err(why) => {
                        act.replay_settlements().await;
                        results.push((String::new(), Outcome::Failed(why)));
                        break;
                    }
                },
            };
            if let Some(requester) = then_keep {
                plan.then_keep = Some(requester.to_string());
            }
            let outcome = run(db, act, &plan).await?;
            results.push((plan.id.clone(), outcome.clone()));
            match outcome {
                // Cancelling one verification of a sequence cancels the
                // sequence: whoever cancelled it wants the pool back.
                Outcome::Cancelled(_) => return Ok(results),
                Outcome::Clamped { .. } if clamps == 0 => clamps += 1,
                Outcome::Passed if !all || plan.then_keep.is_some() => return Ok(results),
                _ => break,
            }
        }
    }
    Ok(results)
}

/// The decision benchmark's fixed questions about [`verify::decide_state`]:
/// a yes-or-no and a choice, the smallest set that exercises both shapes.
fn decide_questions() -> Vec<cairn_models::wire::decisions::wire::WireQuestion> {
    use cairn_models::wire::decisions::wire::{WireChoice, WireQuestion};
    let choice = |value: &str| WireChoice {
        value: value.into(),
        description: None,
    };
    vec![
        WireQuestion::Predicate {
            name: "marks_a_path".into(),
            instructions: "Does the passage say a cairn marks a path?".into(),
        },
        WireQuestion::Choice {
            name: "material".into(),
            instructions: "What is a cairn made of?".into(),
            choices: vec![choice("stone"), choice("wood"), choice("cloth")],
        },
    ]
}

/// How many of `questions` `reply` answered: an answer of a shape the wire
/// recognises under the question's name. A refusal answers nothing.
fn answered(
    questions: &[cairn_models::wire::decisions::wire::WireQuestion],
    reply: &cairn_models::wire::systemone::wire::SystemOneResponse,
) -> usize {
    use cairn_models::wire::decisions::wire::WireQuestion;
    use cairn_models::wire::systemone::wire::SystemOneAnswer;
    questions
        .iter()
        .filter(|question| {
            let (WireQuestion::Predicate { name, .. }
            | WireQuestion::Choice { name, .. }
            | WireQuestion::Score { name, .. }) = question;
            matches!(
                reply.answers.get(name),
                Some(
                    SystemOneAnswer::Noul { .. }
                        | SystemOneAnswer::Choice { .. }
                        | SystemOneAnswer::Score { .. }
                )
            )
        })
        .count()
}

/// The live world: placement and HTTP.
pub struct Live {
    pub orch: super::Orchestrator,
    pub client: reqwest::Client,
}

impl Live {
    pub fn new(orch: super::Orchestrator) -> Result<Self, String> {
        let client = cairn_tls::client_builder()
            .timeout(Duration::from_secs(300))
            .build()
            .map_err(|error| format!("could not build an HTTP client: {error}"))?;
        Ok(Self { orch, client })
    }
}

impl Act for Live {
    fn pin(&self, deployment: String, holder: String) -> Pending<'_, Result<String, String>> {
        Box::pin(async move {
            models::pin(
                &self.orch,
                PinTarget::Deployment(DeploymentId::new(deployment)),
                &holder,
            )
            .await
        })
    }

    fn unload(&self, deployment: String, holder: String) -> Pending<'_, Result<String, String>> {
        Box::pin(async move {
            models::unload(&self.orch, &DeploymentId::new(deployment), &holder).await
        })
    }

    fn request(
        &self,
        deployment: String,
        model: String,
        pool: String,
        requester: String,
    ) -> Pending<'_, Result<String, String>> {
        Box::pin(async move {
            let inventory = load_inventory(&self.orch.db.local).await?;
            let profile = &inventory
                .deployments
                .get(&DeploymentId::from(deployment.as_str()))
                .ok_or("the verified deployment is gone")?
                .profile;
            let handle = models::request_profile(
                &self.orch,
                &model,
                Some(profile.as_str()),
                &requester,
                &PoolKey::from(pool.as_str()),
            )
            .await?;
            if handle.deployment.as_str() != deployment {
                let _ = models::cancel(&self.orch, handle.id, &requester).await;
                return Err(format!(
                    "placement leased {} for {model}, not {deployment}",
                    handle.deployment
                ));
            }
            Ok(handle.status(&self.orch).await?.describe())
        })
    }

    fn unpin(&self, deployment: String, holder: String) -> Pending<'_, Result<String, String>> {
        Box::pin(async move {
            let target = PinTarget::Deployment(DeploymentId::new(deployment.clone()));
            match models::release(&self.orch, target, &holder, false).await {
                // Someone revoked it already: it is resident all the same.
                Err(why) if why == models::NOTHING_PINNED => {
                    Ok(format!("{deployment} is not pinned"))
                }
                said => said,
            }
        })
    }

    fn get(&self, url: String, key: Option<DeploymentApiKey>) -> Pending<'_, Option<String>> {
        Box::pin(async move {
            let response = self
                .client
                .get(&url)
                .keyed(key.as_ref())
                .timeout(Duration::from_secs(10))
                .send()
                .await
                .ok()?;
            if !response.status().is_success() {
                return None;
            }
            response.text().await.ok()
        })
    }

    fn chat(
        &self,
        api_base: String,
        model: String,
        key: Option<DeploymentApiKey>,
    ) -> Pending<'_, Result<ChatSample, Failure>> {
        Box::pin(async move {
            use futures_util::StreamExt;
            let body = serde_json::json!({
                "model": model,
                "messages": [{"role": "user", "content": verify::chat_prompt()}],
                "max_tokens": 256,
                "temperature": 0,
                "stream": true,
                "stream_options": {"include_usage": true},
            });
            let started = std::time::Instant::now();
            let response = self
                .client
                .post(format!("{api_base}/chat/completions"))
                .keyed(key.as_ref())
                .json(&body)
                .send()
                .await
                .and_then(reqwest::Response::error_for_status)
                .map_err(|error| request_failed("chat", error))?;
            let mut stream = response.bytes_stream();
            let mut buffer = String::new();
            let mut first: Option<f64> = None;
            let mut usage: Option<(u64, u64)> = None;
            let mut chunks = 0u64;
            while let Some(bytes) = stream.next().await {
                let bytes = bytes
                    .map_err(|error| Failure::profile(format!("the chat stream broke: {error}")))?;
                buffer.push_str(&String::from_utf8_lossy(&bytes));
                while let Some(end) = buffer.find('\n') {
                    let line: String = buffer.drain(..=end).collect();
                    let Some(data) = line.trim().strip_prefix("data:") else {
                        continue;
                    };
                    let Ok(event) = serde_json::from_str::<serde_json::Value>(data.trim()) else {
                        continue;
                    };
                    let delta = &event["choices"][0]["delta"];
                    let produced = ["content", "reasoning_content", "reasoning"]
                        .iter()
                        .any(|key| delta[key].as_str().is_some_and(|s| !s.is_empty()));
                    if produced {
                        chunks += 1;
                        first.get_or_insert(started.elapsed().as_secs_f64() * 1000.0);
                    }
                    if let (Some(p), Some(c)) = (
                        event["usage"]["prompt_tokens"].as_u64(),
                        event["usage"]["completion_tokens"].as_u64(),
                    ) {
                        usage = Some((p, c));
                    }
                }
            }
            let total = started.elapsed().as_secs_f64() * 1000.0;
            let (prompt_tokens, completion_tokens) = usage.unwrap_or((0, chunks));
            Ok(ChatSample {
                ttft_ms: first.unwrap_or(total),
                total_ms: total,
                prompt_tokens,
                completion_tokens,
            })
        })
    }

    fn embed(
        &self,
        api_base: String,
        model: String,
        key: Option<DeploymentApiKey>,
    ) -> Pending<'_, Result<EmbedSample, Failure>> {
        Box::pin(async move {
            let started = std::time::Instant::now();
            let answer: serde_json::Value = self
                .client
                .post(format!("{api_base}/embeddings"))
                .keyed(key.as_ref())
                .json(&serde_json::json!({"model": model, "input": verify::embed_batch()}))
                .send()
                .await
                .and_then(reqwest::Response::error_for_status)
                .map_err(|error| request_failed("embeddings", error))?
                .json()
                .await
                .map_err(|error| {
                    Failure::profile(format!("the embeddings answer is not JSON: {error}"))
                })?;
            let total_ms = started.elapsed().as_secs_f64() * 1000.0;
            let vectors = answer["data"].as_array().cloned().unwrap_or_default();
            let dims: BTreeSet<usize> = vectors
                .iter()
                .map(|v| v["embedding"].as_array().map_or(0, Vec::len))
                .collect();
            if vectors.len() != verify::embed_batch().len() || dims.len() != 1 || dims.contains(&0)
            {
                return Err(Failure::profile(format!(
                    "the embeddings answer held {} vectors of dimensions {dims:?} for {} inputs",
                    vectors.len(),
                    verify::embed_batch().len()
                )));
            }
            Ok(EmbedSample {
                total_ms,
                tokens: answer["usage"]["prompt_tokens"].as_u64().unwrap_or(0),
            })
        })
    }

    fn decide(
        &self,
        api_base: String,
        model: String,
        key: Option<DeploymentApiKey>,
    ) -> Pending<'_, Result<DecideSample, Failure>> {
        Box::pin(async move {
            use cairn_models::wire::systemone::http;
            let questions = decide_questions();
            let body = http::build_body(
                &model,
                verify::decide_state().into(),
                &questions,
                &http::SystemOneOptions::default(),
            );
            let started = std::time::Instant::now();
            let text = self
                .client
                .post(format!("{api_base}/systemone"))
                .keyed(key.as_ref())
                .json(&body)
                .send()
                .await
                .and_then(reqwest::Response::error_for_status)
                .map_err(|error| request_failed("decision", error))?
                .text()
                .await
                .map_err(|error| {
                    Failure::profile(format!("the decision answer broke off: {error}"))
                })?;
            let total_ms = started.elapsed().as_secs_f64() * 1000.0;
            let reply = http::read(&text).map_err(|error| Failure::profile(error.to_string()))?;
            Ok(DecideSample {
                total_ms,
                asked: questions.len(),
                answered: answered(&questions, &reply),
            })
        })
    }

    fn sleep(&self, ms: u64) -> Pending<'_, ()> {
        Box::pin(tokio::time::sleep(Duration::from_millis(ms)))
    }

    fn now_ms(&self) -> i64 {
        cairn_fleet::unix_time_ms() as i64
    }

    fn network(&self) -> Network {
        self.orch.fleet.network()
    }

    fn declare_capabilities(&self, profile: &mut InferenceProfile) {
        let settings = crate::config::settings::load_inference(&self.orch.config_dir);
        if let Some(declared) = settings.profiles.get(profile.id.as_str()) {
            super::inference_route::declare_profile(profile, declared);
        }
    }

    fn settled(&self, verification: String) -> Pending<'_, ()> {
        Box::pin(async move {
            super::inference_generate::settlement::settle(&self.orch, &verification).await;
        })
    }

    fn runs_changed(&self) -> Pending<'_, ()> {
        Box::pin(async move {
            super::inference_catalog::invalidate(&self.orch);
            super::inference_run::spawn_reconcile(&self.orch);
        })
    }

    fn replay_settlements(&self) -> Pending<'_, ()> {
        Box::pin(async move { super::inference_generate::settlement::replay(&self.orch).await })
    }
}

/// Fail what a previous orch left running, once at boot, hand over a kept
/// pass a crash interrupted, deliver every settlement still owed, and pick up
/// every unfinished run.
pub fn spawn_recovery(orch: super::Orchestrator) {
    cairn_common::task::spawn(async move {
        let Ok(live) = Live::new(orch.clone()) else {
            return;
        };
        match recover(&orch.db.local, &live).await {
            Ok(recovered) if !recovered.is_empty() => log::info!(
                "inference: failed {} verification(s) left running by the last orch",
                recovered.len()
            ),
            Ok(_) => {}
            Err(error) => log::warn!("inference: verification recovery failed: {error}"),
        }
        if let Err(error) = super::inference_reverify::recover(&orch.db.local).await {
            log::warn!("inference: re-verify recovery failed: {error}");
        }
        super::inference_generate::settlement::replay(&orch).await;
        super::inference_catalog::invalidate(&orch);
        if let Err(error) = super::inference_run::reconcile(&orch).await {
            log::warn!("inference: reconciling runs at startup failed: {error}");
        }
        super::inference_run::spawn_watch(orch.clone());
        super::inference_generate::trial::spawn_sweep(orch.clone());
    });
}

/// Start verifying `profiles` on `pool` in the background, the first planned
/// now so a refusal is answered at once; return the first verification's
/// plan. With `then_keep`, the first that passes stays loaded for them.
pub async fn spawn(
    orch: &super::Orchestrator,
    profiles: Vec<InferenceProfileId>,
    pool: Pool,
    requested_by: &str,
    all: bool,
    then_keep: Option<String>,
) -> Result<Planned, String> {
    let first = profiles
        .first()
        .ok_or_else(|| format!("no profile to verify on pool {}", pool.key))?
        .clone();
    // A trial engine its card no longer awaits (a revised draft's) is
    // stopped before a verification can claim its deployment.
    super::inference_generate::trial::settle(orch).await;
    let plan = match begin(
        &orch.db.local,
        first.as_str(),
        &pool,
        &orch.fleet.network(),
        requested_by,
        cairn_fleet::unix_time_ms() as i64,
    )
    .await
    {
        Ok(plan) => plan,
        Err(why) => {
            let owed = orch.clone();
            cairn_common::task::spawn(async move {
                super::inference_generate::settlement::replay(&owed).await;
            });
            return Err(why);
        }
    };
    if plan.replayed {
        return Ok(plan);
    }
    let planned = plan.clone();
    let live = Live::new(orch.clone())?;
    let requested_by = requested_by.to_string();
    let db = orch.db.local.clone();
    cairn_common::task::spawn(async move {
        if let Err(error) = verify_in_order(
            &db,
            &live,
            profiles,
            &pool,
            &requested_by,
            all,
            then_keep.as_deref(),
            Some(plan),
        )
        .await
        {
            log::warn!(
                "inference: a verification on pool {} stopped: {error}",
                pool.key
            );
        }
    });
    Ok(planned)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fleet::models::rules::Pin;
    use crate::fleet::models::store::{delete_pin, save_pin, StoredPin};
    use crate::orchestrator::inference::{save_profile, WriteError};
    use crate::orchestrator::inference_generate::{insert_generation, GenerationRow};
    use std::sync::Mutex;

    const PROFILE: &str = r#"
models:
  - {name: chat/Model}
  - name: Qwen/Qwen3-Embedding-4B
    facts: {verbs: [embed], modalities: {input: [text], output: [embeddings]}}
  - {name: decide/Model}
profiles:
  - id: embed
    model:
      name: Qwen/Qwen3-Embedding-4B
      weights: [{repo: Qwen/Qwen3-Embedding-4B-GGUF, revision: f4602530db1d980e16da9d7d3a70294cf5c190be, path: Qwen3-Embedding-4B-Q8_0.gguf, sha256: b60ae5ce2dd6a0b77f82cadf21def1f310a3e10cde380ad0081b07a9d416949d}]
    servedName: Qwen/Qwen3-Embedding-4B
    quantization: q8_0
    engine:
      kind: container
      image: ghcr.io/ggml-org/llama.cpp@sha256:afdc5265d1cfc729ad3ebaac59fd60e5d15c3b7aef455d7dc16bc1dccbc4dc64
      server: llamaCpp
      args: [-m, "{weights}", --port, "{port}", -c, "40960"]
      mounts: [{from: {kind: hfCache}, to: /models, readOnly: true}]
      host: {networkHost: true}
    requirements: {machines: 1}
  - id: chat
    model:
      name: chat/Model
      weights: [{repo: chat/Model, revision: abc, path: m.safetensors, sha256: b60ae5ce2dd6a0b77f82cadf21def1f310a3e10cde380ad0081b07a9d416949d}]
    servedName: chat/Model
    verbs: [complete]
    engine:
      kind: container
      image: x@sha256:afdc5265d1cfc729ad3ebaac59fd60e5d15c3b7aef455d7dc16bc1dccbc4dc64
      server: vllm
      args: [vllm, serve, "{model}", --port, "{port}", --max-model-len, "262144"]
      host: {networkHost: true}
    requirements: {machines: 1}
  - id: decide
    model:
      name: decide/Model
      weights: [{repo: decide/Model, revision: abc, path: m.safetensors, sha256: b60ae5ce2dd6a0b77f82cadf21def1f310a3e10cde380ad0081b07a9d416949d}]
    servedName: decide/Model
    verbs: [decide]
    decideWire: systemone
    decideMeasuredBy: native
    engine:
      kind: container
      image: x@sha256:afdc5265d1cfc729ad3ebaac59fd60e5d15c3b7aef455d7dc16bc1dccbc4dc64
      server: vllm
      args: [serve, "{model}", --port, "{port}"]
      host: {networkHost: true}
    requirements: {machines: 1}
  - id: logprobs
    model:
      name: decide/Model
      weights: [{repo: decide/Model, revision: abc, path: m.safetensors, sha256: b60ae5ce2dd6a0b77f82cadf21def1f310a3e10cde380ad0081b07a9d416949d}]
    servedName: decide/Model
    verbs: [decide]
    decideWire: openai-chat
    engine:
      kind: container
      image: x@sha256:afdc5265d1cfc729ad3ebaac59fd60e5d15c3b7aef455d7dc16bc1dccbc4dc64
      server: vllm
      args: [vllm, serve, "{model}", --port, "{port}"]
      host: {networkHost: true}
    requirements: {machines: 1}
  - id: old
    model: {name: chat/Model}
    servedName: old
    engine: {kind: command, start: ./old.sh, stop: ./stop-old.sh}
    requirements: {machines: 1}
deployments:
  - {id: old, profile: old, machines: [box], head: box, apiPort: 9000, apiPath: /v1, healthPath: /v1/models}
machines:
  - {name: box, address: 10.0.0.9}
"#;

    /// The pool the profiles are verified on: `box`, on its own.
    fn solo() -> Pool {
        Pool::of_one("box")
    }

    /// A world where placement acts at once, through the same stored phases
    /// and pins the act side writes: a pinned deployment comes up on
    /// placement's next pass (the next sleep), an unloaded one stops and its
    /// pin is gone.
    pub(crate) struct Fake<'a> {
        db: &'a LocalDb,
        pub(crate) calls: Mutex<Vec<String>>,
        /// A pinned deployment's start never finishes (its weights are still
        /// downloading), and the operator cancels its verification on the
        /// first poll that finds it starting.
        cancel_while_starting: Mutex<bool>,
        /// The verification whose start is in progress, to be cancelled.
        starting: Mutex<Option<String>>,
        /// What that cancel answered.
        cancel_said: Mutex<Option<Result<String, String>>>,
        /// The reasons the next loads fail with, in order, and whose each is.
        failures: Mutex<Vec<(String, FailureCause)>>,
        /// The next chat request is answered by another deployment's server,
        /// which refuses this one's key, as `Live` classifies it.
        foreign_server: Mutex<Option<Failure>>,
        now: Mutex<i64>,
        /// Placement refuses a pin with this.
        refuse_pin: Mutex<Option<String>>,
        /// The pinned deployment placement starts on its next pass.
        pending: Mutex<Option<String>>,
        /// Placement refuses a request with this.
        refuse_request: Mutex<Option<String>>,
        /// The KV cache the engine's metrics report, in tokens.
        kv_tokens: Mutex<u64>,
        /// Settlement does nothing: a pass promotes nothing.
        skip_settle: Mutex<bool>,
        /// The engine is a decision server: it answers System One and
        /// refuses chat and embeddings, as oMLX's does. Otherwise it serves
        /// no System One.
        decide_only: Mutex<bool>,
        /// How many questions each decision answers.
        decide_answers: Mutex<usize>,
        /// The decisions asked of it.
        decisions: Mutex<u32>,
    }

    impl<'a> Fake<'a> {
        fn new(db: &'a LocalDb) -> Self {
            Self {
                db,
                calls: Mutex::default(),
                cancel_while_starting: Mutex::default(),
                starting: Mutex::default(),
                cancel_said: Mutex::default(),
                failures: Mutex::default(),
                foreign_server: Mutex::default(),
                now: Mutex::new(1_000_000),
                refuse_pin: Mutex::default(),
                pending: Mutex::default(),
                refuse_request: Mutex::default(),
                kv_tokens: Mutex::new(100_000),
                skip_settle: Mutex::default(),
                decide_only: Mutex::default(),
                decide_answers: Mutex::new(2),
                decisions: Mutex::default(),
            }
        }

        async fn set(&self, deployment: &str, phase: Phase) {
            let json = serde_json::to_string(&phase).unwrap();
            self.db
                .execute(
                    "INSERT INTO inference_deployment_state (deployment_id, phase_json, command_id, updated_at)
                     VALUES (?1, ?2, NULL, 0)
                     ON CONFLICT(deployment_id) DO UPDATE SET phase_json = excluded.phase_json",
                    params![deployment, json],
                )
                .await
                .unwrap();
        }

        fn calls(&self) -> Vec<String> {
            self.calls.lock().unwrap().clone()
        }

        /// Record `holder`'s pin on `deployment`, as placement's pin does.
        async fn save_pin(&self, deployment: &str, holder: &str) {
            let inventory = load_inventory(self.db).await.unwrap();
            let model = inventory
                .deployments
                .get(&DeploymentId::from(deployment))
                .and_then(|d| inventory.profiles.get(&d.profile))
                .map(|profile| profile.model.name.clone())
                .unwrap_or_default();
            save_pin(
                self.db,
                &DeploymentId::from(deployment),
                &StoredPin {
                    model,
                    pin: Pin {
                        holder: holder.to_string(),
                        at: self.now_ms(),
                    },
                },
            )
            .await
            .unwrap();
        }

        /// The deployment loads: healthy now, or failed with the next queued
        /// reason.
        async fn come_up(&self, deployment: String) {
            let now = self.now_ms();
            let failure = {
                let mut failures = self.failures.lock().unwrap();
                (!failures.is_empty()).then(|| failures.remove(0))
            };
            match failure {
                Some((reason, cause)) => {
                    self.set(
                        &deployment,
                        Phase::Failed {
                            at_ms: now,
                            reason,
                            was_healthy: false,
                            cause,
                        },
                    )
                    .await
                }
                None => {
                    self.set(
                        &deployment,
                        Phase::Healthy {
                            since_ms: now,
                            load_ms: Some(42_000),
                        },
                    )
                    .await;
                    self.db
                                .execute(
                                    "INSERT INTO inference_deployment_loads
                                       (deployment_id, profile_id, requested_at, finished_at, outcome, load_ms, footprint_json, timing_json)
                                     VALUES (?1, 'r', ?2, ?2, 'healthy', 42000, '{\"box\":9663676416}',
                                             '{\"totalMs\":42000,\"downloadMs\":30000,\"prepareMs\":2000,\"engineLoadMs\":10000,\"weights\":{\"transferred\":0,\"cached\":0,\"filesFetched\":0,\"filesCached\":0}}')",
                                    params![deployment, now],
                                )
                                .await
                                .unwrap();
                }
            }
        }
    }

    impl Act for Fake<'_> {
        fn pin(&self, deployment: String, holder: String) -> Pending<'_, Result<String, String>> {
            Box::pin(async move {
                self.calls
                    .lock()
                    .unwrap()
                    .push(format!("pin {deployment} {holder}"));
                if let Some(why) = self.refuse_pin.lock().unwrap().clone() {
                    return Err(why);
                }
                self.save_pin(&deployment, &holder).await;
                if *self.cancel_while_starting.lock().unwrap() {
                    let now = self.now_ms();
                    self.set(
                        &deployment,
                        Phase::Starting {
                            since_ms: now,
                            requested_ms: now,
                        },
                    )
                    .await;
                    *self.starting.lock().unwrap() =
                        holder.strip_prefix("verify:").map(str::to_string);
                } else {
                    *self.pending.lock().unwrap() = Some(deployment);
                }
                Ok("pinned".into())
            })
        }

        fn unload(
            &self,
            deployment: String,
            holder: String,
        ) -> Pending<'_, Result<String, String>> {
            Box::pin(async move {
                self.calls
                    .lock()
                    .unwrap()
                    .push(format!("unload {deployment} {holder}"));
                delete_pin(self.db, &DeploymentId::from(deployment.as_str()))
                    .await
                    .unwrap();
                self.set(
                    &deployment,
                    Phase::Stopped {
                        since_ms: self.now_ms(),
                    },
                )
                .await;
                Ok("unloaded".into())
            })
        }

        fn request(
            &self,
            deployment: String,
            model: String,
            pool: String,
            requester: String,
        ) -> Pending<'_, Result<String, String>> {
            Box::pin(async move {
                self.calls
                    .lock()
                    .unwrap()
                    .push(format!("request {deployment} {model} {pool} {requester}"));
                match self.refuse_request.lock().unwrap().clone() {
                    Some(why) => Err(why),
                    None => Ok("requested".into()),
                }
            })
        }

        fn unpin(&self, deployment: String, holder: String) -> Pending<'_, Result<String, String>> {
            Box::pin(async move {
                self.calls
                    .lock()
                    .unwrap()
                    .push(format!("unpin {deployment} {holder}"));
                delete_pin(self.db, &DeploymentId::from(deployment.as_str()))
                    .await
                    .unwrap();
                Ok("released".into())
            })
        }

        fn get(&self, url: String, _key: Option<DeploymentApiKey>) -> Pending<'_, Option<String>> {
            let kv = *self.kv_tokens.lock().unwrap();
            Box::pin(async move {
                if url.ends_with("/v1/models") {
                    Some(r#"{"data":[{"id":"x","max_model_len":262144}]}"#.into())
                } else if url.ends_with("/metrics") {
                    Some(format!(
                        "vllm:cache_config_info{{kv_cache_size_tokens=\"{kv}\"}} 1\n"
                    ))
                } else if url.ends_with("/version") {
                    Some(r#"{"version":"0.32.0"}"#.into())
                } else {
                    None
                }
            })
        }

        fn chat(
            &self,
            _api_base: String,
            _model: String,
            _key: Option<DeploymentApiKey>,
        ) -> Pending<'_, Result<ChatSample, Failure>> {
            let refused = *self.decide_only.lock().unwrap();
            let foreign = self.foreign_server.lock().unwrap().take();
            Box::pin(async move {
                if let Some(failure) = foreign {
                    return Err(failure);
                }
                if refused {
                    return Err(Failure::profile("the chat benchmark request failed: HTTP status client error (400 Bad Request)"));
                }
                Ok(ChatSample {
                    ttft_ms: 200.0,
                    total_ms: 5_300.0,
                    prompt_tokens: 1_000,
                    completion_tokens: 256,
                })
            })
        }

        fn embed(
            &self,
            _api_base: String,
            _model: String,
            _key: Option<DeploymentApiKey>,
        ) -> Pending<'_, Result<EmbedSample, Failure>> {
            let refused = *self.decide_only.lock().unwrap();
            Box::pin(async move {
                if refused {
                    return Err(Failure::profile("the embeddings benchmark request failed: HTTP status client error (400 Bad Request)"));
                }
                Ok(EmbedSample {
                    total_ms: 500.0,
                    tokens: 1_000,
                })
            })
        }

        fn decide(
            &self,
            _api_base: String,
            _model: String,
            _key: Option<DeploymentApiKey>,
        ) -> Pending<'_, Result<DecideSample, Failure>> {
            *self.decisions.lock().unwrap() += 1;
            let serves = *self.decide_only.lock().unwrap();
            let answered = *self.decide_answers.lock().unwrap();
            Box::pin(async move {
                if !serves {
                    return Err(Failure::profile("the decision benchmark request failed: HTTP status client error (404 Not Found)"));
                }
                Ok(DecideSample {
                    total_ms: 40.0,
                    asked: 2,
                    answered,
                })
            })
        }

        fn sleep(&self, ms: u64) -> Pending<'_, ()> {
            *self.now.lock().unwrap() += ms as i64;
            let pending = self.pending.lock().unwrap().take();
            let cancelling = self.starting.lock().unwrap().take();
            Box::pin(async move {
                if let Some(deployment) = pending {
                    self.come_up(deployment).await;
                }
                if let Some(id) = cancelling {
                    let said = cancel(self.db, self, &id, "cancelled by operator").await;
                    *self.cancel_said.lock().unwrap() = Some(said);
                }
            })
        }

        fn now_ms(&self) -> i64 {
            *self.now.lock().unwrap()
        }

        fn network(&self) -> Network {
            Network::default()
        }

        fn settled(&self, verification: String) -> Pending<'_, ()> {
            let skip = *self.skip_settle.lock().unwrap();
            Box::pin(async move {
                if !skip {
                    promotion::settled(self.db, &verification).await;
                }
            })
        }

        fn runs_changed(&self) -> Pending<'_, ()> {
            Box::pin(async {})
        }

        fn replay_settlements(&self) -> Pending<'_, ()> {
            Box::pin(async {})
        }
    }

    #[test]
    fn the_configured_context_is_recorded_and_an_unenforced_one_fails() {
        let omlx = |context: Option<u64>| {
            InferenceProfile {
            decide_wire: None,
            decide_measured_by: None,
            decide_supports_segments: None,
            decide_supports_images: None,
            decide_supports_post_context_adapters: None,
            engine: cairn_inference::Engine::Native(cairn_inference::Native {
                server: Server::Omlx,
                artifact: cairn_inference::Artifact {
                    url: "https://github.com/jundot/omlx/releases/download/v0.8.4/omlx-0.8.4-cp312-cp312-macosx_15_0_universal2.whl".into(),
                    version: "0.8.4".into(),
                    sha256: "0".repeat(64),
                    packaging: cairn_inference::Packaging::Wheel {
                        python: "3.12".into(),
                        resolved_before: "2026-11-23".into(),
                    },
                },
                program: "omlx".into(),
                args: vec!["serve".into()],
                env: BTreeMap::new(),
                context,
                disk_cache_bytes: None,
            }),
            ..crate::orchestrator::inference_control::tests::profile("inkling", 1)
        }
        };
        // The live case: budgeted at 131072, the endpoint serving its
        // native million. The configured value is recorded, never
        // overwritten, and the verification fails.
        let (context, unenforced) = served_context(&omlx(Some(131_072)), Some(1_048_576));
        assert_eq!(context, Some(131_072));
        assert_eq!(
            unenforced.as_deref(),
            Some("its configured context of 131072 tokens is not enforced: the endpoint reports a maximum of 1048576")
        );
        assert_eq!(
            served_context(&omlx(Some(131_072)), Some(131_072)),
            (Some(131_072), None)
        );
        assert_eq!(
            served_context(&omlx(Some(131_072)), None),
            (Some(131_072), None),
            "an endpoint that reports nothing says nothing"
        );
        assert_eq!(
            served_context(&omlx(None), Some(1_048_576)),
            (Some(1_048_576), None),
            "unconfigured: the endpoint's maximum is what is served"
        );
    }

    async fn seeded(name: &str) -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db(name).await;
        write_inventory(&db, &Authoring::Replace(PROFILE.into()))
            .await
            .unwrap();
        db
    }

    /// Make `profile` revision 1 of an open generation's draft on `box`. Its
    /// stored origin says nothing about a generation: the ownership row alone
    /// governs it.
    async fn own(db: &LocalDb, profile: &str) -> GenerationRow {
        use crate::orchestrator::inference_generate::promotion::tests::{generation, owned};
        let inventory = load_inventory(db).await.unwrap();
        let row = owned(&inventory.profiles[&InferenceProfileId::from(profile)], 1);
        db.execute(
            "INSERT INTO inference_generated_profiles
               (profile_id, generation_id, revision, profile_digest, surface_digest, active)
             VALUES (?1, ?2, ?3, ?4, ?5, 1)",
            params![
                row.profile.clone(),
                row.generation.clone(),
                row.revision,
                row.profile_digest.clone(),
                row.surface_digest.clone()
            ],
        )
        .await
        .unwrap();
        let generation = generation(&row, None);
        insert_generation(db, &generation).await.unwrap();
        generation
    }

    /// The operator confirms the profile Cairn rendered from generation
    /// `g`'s claimed verification of its current draft.
    async fn confirm(db: &LocalDb) {
        db.execute(
            "UPDATE inference_generations SET profile_artifact_id = 'artifact',
                    profile_revision = draft_revision,
                    profile_surface_digest = (SELECT surface_digest FROM inference_generated_profiles
                                               WHERE profile_id = draft_profile),
                    profile_verification_id = verification_id, profile_confirmed_at = 1
              WHERE id = 'g'",
            (),
        )
        .await
        .unwrap();
    }

    async fn edit(db: &LocalDb, profile: &str, from: &str, to: &str) -> Result<String, WriteError> {
        let yaml = crate::orchestrator::inference::profile_yaml(db, profile)
            .await
            .unwrap();
        assert!(yaml.contains(from), "{yaml}");
        save_profile(db, Some(profile), &yaml.replace(from, to)).await
    }

    #[tokio::test]
    async fn a_draft_is_verified_only_on_its_generations_pool() {
        let db = seeded("inference-verify-other-pool").await;
        own(&db, "embed").await;
        let why = begin(
            &db,
            "embed",
            &Pool::of_one("else"),
            &Network::default(),
            "operator",
            1,
        )
        .await
        .unwrap_err();
        assert!(why.contains("not else"), "{why}");
        assert!(load_verifications(&db).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_draft_is_claimed_once_held_while_it_runs_and_promoted_only_once_its_profile_is_confirmed(
    ) {
        let db = seeded("inference-verify-draft-claim").await;
        let generation = own(&db, "embed").await;
        let plan = begin(&db, "embed", &solo(), &Network::default(), "agent", 1)
            .await
            .unwrap();
        assert!(!plan.replayed);
        let bound = crate::orchestrator::inference_generate::get_generation(&db, &generation.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(bound.verification_id.as_deref(), Some(plan.id.as_str()));
        // A repeated start returns the one claim.
        let again = begin(&db, "embed", &solo(), &Network::default(), "agent", 2)
            .await
            .unwrap();
        assert!(again.replayed);
        assert_eq!(again.id, plan.id);
        assert_eq!(load_verifications(&db).await.unwrap().len(), 1);
        // Neither the draft nor its claim's deployment changes while it runs.
        let refused = edit(&db, "embed", "40960", "32768").await.unwrap_err();
        assert!(String::from(refused).contains(&format!("verification {} is running", plan.id)));
        let removed = crate::orchestrator::inference::delete_profile(&db, "embed").await;
        assert!(removed.is_err());

        let fake = Fake::new(&db);
        *fake.kv_tokens.lock().unwrap() = 262_144;
        assert_eq!(run(&db, &fake, &plan).await.unwrap(), Outcome::Passed);
        // The pass is a trial: it saves nothing, and its engine is kept for
        // the profile card, its verification pin released.
        assert_eq!(
            fake.calls()[1..],
            [
                "request verify-embed-box Qwen/Qwen3-Embedding-4B box trial:g".to_string(),
                format!("unpin verify-embed-box verify:{}", plan.id),
            ]
        );
        assert_eq!(
            promotion::load_owned(&db).await.unwrap()["embed"].promoted,
            None
        );
        assert!(Gate::load(&db)
            .await
            .unwrap()
            .unpromoted_profiles(&load_inventory(&db).await.unwrap())
            .contains("embed"));
        // Confirming the profile rendered from that pass promotes it.
        confirm(&db).await;
        assert_eq!(
            promotion::settle(&db, &plan.id).await.unwrap().as_deref(),
            Some("embed")
        );
        let owned = &promotion::load_owned(&db).await.unwrap()["embed"];
        assert_eq!(owned.promoted.as_deref(), Some(plan.id.as_str()));
        let gate = Gate::load(&db).await.unwrap();
        assert!(!gate
            .unpromoted_profiles(&load_inventory(&db).await.unwrap())
            .contains("embed"));

        // An edit loses the promotion for good: undoing it brings back the
        // content, not the pass.
        edit(&db, "embed", "40960", "32768").await.unwrap();
        edit(&db, "embed", "32768", "40960").await.unwrap();
        assert_eq!(
            promotion::load_owned(&db).await.unwrap()["embed"].promoted,
            None
        );
        let inventory = load_inventory(&db).await.unwrap();
        assert!(Gate::load(&db)
            .await
            .unwrap()
            .unpromoted_profiles(&inventory)
            .contains("embed"));
    }

    #[tokio::test]
    async fn a_failure_of_the_profile_spends_its_revision() {
        for (name, profile) in [("oom", "embed"), ("engine-error", "chat")] {
            let db = seeded(&format!("inference-verify-draft-spent-{name}")).await;
            own(&db, profile).await;
            let fake = Fake::new(&db);
            match name {
                "oom" => fake
                    .failures
                    .lock()
                    .unwrap()
                    .push(("out of memory".into(), FailureCause::Profile)),
                // The engine answers its chat benchmark with an error.
                _ => *fake.decide_only.lock().unwrap() = true,
            }
            let plan = begin(
                &db,
                profile,
                &solo(),
                &Network::default(),
                "agent",
                fake.now_ms(),
            )
            .await
            .unwrap();
            assert!(
                matches!(run(&db, &fake, &plan).await.unwrap(), Outcome::Failed(_)),
                "{name}"
            );
            let stored = load_verification(&db, &plan.id).await.unwrap().unwrap();
            assert_eq!(stored.cause, Some(FailureCause::Profile), "{name}");
            assert_eq!(
                promotion::load_owned(&db).await.unwrap()[profile].promoted,
                None
            );
            let why = begin(
                &db,
                profile,
                &solo(),
                &Network::default(),
                "agent",
                fake.now_ms(),
            )
            .await
            .unwrap_err();
            assert!(
                why.contains(&format!("already had its one verification, {}", plan.id))
                    && why.contains("write a revised draft"),
                "{name}: {why}"
            );
        }
    }

    #[tokio::test]
    async fn a_failure_outside_the_profile_leaves_its_revision_verifiable_again() {
        for (name, profile) in [
            ("pin-refused", "embed"),
            ("transfer", "embed"),
            ("foreign-server", "chat"),
            ("cancelled", "embed"),
        ] {
            let db = seeded(&format!("inference-verify-draft-infra-{name}")).await;
            let generation = own(&db, profile).await;
            let fake = roomy(&db);
            match name {
                "pin-refused" => {
                    *fake.refuse_pin.lock().unwrap() =
                        Some("pool box is pinned by the operator".into())
                }
                "transfer" => fake.failures.lock().unwrap().push((
                    "pinned file o/m@r/a on rank 0 could not be downloaded".into(),
                    FailureCause::Infrastructure,
                )),
                "foreign-server" => {
                    *fake.foreign_server.lock().unwrap() = Some(Failure::infrastructure(
                        "the chat benchmark request failed: HTTP status client error (401 Unauthorized)",
                    ))
                }
                _ => *fake.cancel_while_starting.lock().unwrap() = true,
            }
            let first = begin(
                &db,
                profile,
                &solo(),
                &Network::default(),
                "agent",
                fake.now_ms(),
            )
            .await
            .unwrap();
            assert_ne!(
                run(&db, &fake, &first).await.unwrap(),
                Outcome::Passed,
                "{name}"
            );
            let stored = load_verification(&db, &first.id).await.unwrap().unwrap();
            assert!(stored.infrastructure_failure(), "{name}: {stored:?}");

            *fake.refuse_pin.lock().unwrap() = None;
            *fake.cancel_while_starting.lock().unwrap() = false;
            let again = begin(
                &db,
                profile,
                &solo(),
                &Network::default(),
                "agent",
                fake.now_ms(),
            )
            .await
            .unwrap_or_else(|why| panic!("{name}: the same revision is verified again: {why}"));
            assert_ne!(again.id, first.id, "{name}: a fresh claim, not a replay");
            let row = crate::orchestrator::inference_generate::get_generation(&db, &generation.id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                (row.draft_revision, row.verification_id.as_deref()),
                (generation.draft_revision, Some(again.id.as_str())),
                "{name}: no new revision, and the claim moved to the new verification"
            );
            assert_eq!(
                run(&db, &fake, &again).await.unwrap(),
                Outcome::Passed,
                "{name}"
            );
        }
    }

    #[tokio::test]
    async fn a_generated_draft_that_does_not_fit_its_cache_fails_and_is_not_rewritten() {
        let db = seeded("inference-verify-draft-no-clamp").await;
        own(&db, "chat").await;
        let before =
            load_inventory(&db).await.unwrap().profiles[&InferenceProfileId::from("chat")].clone();
        let plan = begin(&db, "chat", &solo(), &Network::default(), "agent", 1)
            .await
            .unwrap();
        let fake = Fake::new(&db);
        let outcome = run(&db, &fake, &plan).await.unwrap();
        assert!(
            matches!(&outcome, Outcome::Failed(why) if why.contains("100000-token KV cache")),
            "{outcome:?}"
        );
        assert_eq!(
            load_inventory(&db).await.unwrap().profiles[&InferenceProfileId::from("chat")],
            before,
            "the claimed revision is not clamped in place"
        );
        assert_eq!(
            promotion::load_owned(&db).await.unwrap()["chat"].promoted,
            None
        );
    }

    #[tokio::test]
    async fn the_final_start_refuses_an_unpromoted_draft_and_starts_only_its_claim() {
        use crate::orchestrator::inference_control::tests::FakeHeads;
        use crate::orchestrator::inference_control::{launch, load_states, request};
        use cairn_inference::control::Request;

        let db = seeded("inference-verify-final-start").await;
        own(&db, "embed").await;
        // A deployment of the draft written by hand, as a stale one would be.
        write_inventory(
            &db,
            &Authoring::Patch {
                upsert: Some(
                    "deployments:\n  - {id: embed-box, profile: embed, machines: [box], head: box, apiPort: 8090, apiPath: /v1, healthPath: /v1/models}\n"
                        .into(),
                ),
                remove: Removals::default(),
            },
        )
        .await
        .unwrap();
        let heads = FakeHeads::default();
        heads.attach("box", 100, 0);
        request(&db, &heads, "embed-box", Request::Start, 1)
            .await
            .unwrap();
        launch(&db, &heads, &"embed-box".into(), 2).await.unwrap();
        assert!(heads.starts().is_empty(), "nothing was sent");
        let phase = &load_states(&db).await.unwrap()[&DeploymentId::from("embed-box")].phase;
        assert!(
            format!("{phase:?}").contains("no verification of it has passed"),
            "{phase:?}"
        );

        // The claim's own deployment starts.
        let plan = begin(&db, "embed", &solo(), &Network::default(), "agent", 3)
            .await
            .unwrap();
        request(&db, &heads, plan.deployment.as_str(), Request::Start, 4)
            .await
            .unwrap();
        launch(&db, &heads, &plan.deployment, 5).await.unwrap();
        assert_eq!(heads.starts(), vec![plan.deployment.to_string()]);
        // The stale one still does not, while the claim runs.
        request(&db, &heads, "embed-box", Request::Start, 6)
            .await
            .unwrap();
        launch(&db, &heads, &"embed-box".into(), 7).await.unwrap();
        assert_eq!(heads.starts(), vec![plan.deployment.to_string()]);
    }

    #[tokio::test]
    async fn a_pass_pins_records_its_measurements_and_unloads() {
        let db = seeded("inference-verify-pass").await;
        let fake = Fake::new(&db);
        let plan = begin(&db, "embed", &solo(), &Network::default(), "operator", 1)
            .await
            .unwrap();
        assert_eq!(plan.deployment.as_str(), "verify-embed-box");
        assert_eq!(run(&db, &fake, &plan).await.unwrap(), Outcome::Passed);
        let holder = format!("verify:{}", plan.id);
        assert_eq!(
            fake.calls(),
            vec![
                format!("pin verify-embed-box {holder}"),
                format!("unload verify-embed-box {holder}"),
            ]
        );
        let row = &load_verifications(&db).await.unwrap()[0];
        assert_eq!(row.outcome, "passed");
        assert_eq!(row.stage, "done");
        assert_eq!(row.pool, "box");
        assert_eq!(row.load_ms, Some(42_000));
        assert_eq!(
            row.timing.as_ref().and_then(|timing| timing.engine_load_ms),
            Some(10_000),
            "the verification keeps how its load divided"
        );
        assert_eq!(row.footprint.as_ref().unwrap()["box"], 9 << 30);
        assert_eq!(row.embed_tps, Some(2_000.0));
        assert_eq!(row.engine_version.as_deref(), Some("0.32.0"));
        assert!(!row.stale(&load_inventory(&db).await.unwrap()));
    }

    #[tokio::test]
    async fn a_decide_only_system_one_profile_is_benchmarked_with_decisions() {
        let db = seeded("inference-verify-systemone").await;
        let fake = Fake::new(&db);
        *fake.decide_only.lock().unwrap() = true;
        let plan = begin(&db, "decide", &solo(), &Network::default(), "operator", 1)
            .await
            .unwrap();
        assert_eq!(run(&db, &fake, &plan).await.unwrap(), Outcome::Passed);
        assert_eq!(
            *fake.decisions.lock().unwrap(),
            4,
            "one warm-up, then three samples"
        );
        let row = &load_verifications(&db).await.unwrap()[0];
        assert_eq!(
            (row.outcome.as_str(), row.stage.as_str()),
            ("passed", "done")
        );
        assert_eq!(row.decide_ms, Some(40));
        assert_eq!(
            (row.ttft_ms, row.decode_tps, row.embed_tps),
            (None, None, None)
        );

        let db = seeded("inference-verify-systemone-unanswered").await;
        let fake = Fake::new(&db);
        *fake.decide_only.lock().unwrap() = true;
        *fake.decide_answers.lock().unwrap() = 0;
        let plan = begin(&db, "decide", &solo(), &Network::default(), "operator", 1)
            .await
            .unwrap();
        assert!(matches!(
            run(&db, &fake, &plan).await.unwrap(),
            Outcome::Failed(why) if why.contains("answered none of its 2 questions")
        ));
        let row = &load_verifications(&db).await.unwrap()[0];
        assert_eq!(
            (row.outcome.as_str(), row.stage.as_str()),
            ("failed", "benchmark")
        );
    }

    #[tokio::test]
    async fn a_decide_only_chat_logprobs_profile_is_benchmarked_over_chat() {
        let db = seeded("inference-verify-logprobs").await;
        let fake = Fake::new(&db);
        let plan = begin(&db, "logprobs", &solo(), &Network::default(), "operator", 1)
            .await
            .unwrap();
        assert_eq!(run(&db, &fake, &plan).await.unwrap(), Outcome::Passed);
        assert_eq!(*fake.decisions.lock().unwrap(), 0);
        let row = &load_verifications(&db).await.unwrap()[0];
        assert_eq!(row.decode_tps, Some(50.0));
        assert_eq!(row.decide_ms, None);
    }

    #[test]
    fn the_decision_benchmark_counts_only_recognised_answers() {
        use cairn_models::wire::systemone::http;
        let questions = decide_questions();
        let body = http::build_body(
            "m",
            verify::decide_state().into(),
            &questions,
            &http::SystemOneOptions::default(),
        );
        let asked: Vec<&String> = body["questions"].as_object().unwrap().keys().collect();
        assert_eq!(asked, ["marks_a_path", "material"]);
        let reply = http::read(
            r#"{"answers": {
                "marks_a_path": {"type": "noul", "noul": 0.97},
                "material": {"type": "box"}
            }}"#,
        )
        .unwrap();
        assert_eq!(answered(&questions, &reply), 1);
        assert_eq!(
            answered(&questions, &http::read(r#"{"answers": {}}"#).unwrap()),
            0
        );
    }

    /// A verification a load started, planned on `box`.
    async fn load_plan(db: &LocalDb, profile: &str) -> Planned {
        Planned {
            then_keep: Some("operator".into()),
            ..begin(db, profile, &solo(), &Network::default(), "operator", 1)
                .await
                .unwrap()
        }
    }

    #[tokio::test]
    async fn a_load_s_pass_hands_the_pin_to_a_request_and_never_stops_it() {
        let db = seeded("inference-verify-keep").await;
        let fake = Fake::new(&db);
        let plan = load_plan(&db, "embed").await;
        assert_eq!(run(&db, &fake, &plan).await.unwrap(), Outcome::Passed);
        let holder = format!("verify:{}", plan.id);
        assert_eq!(
            fake.calls(),
            vec![
                format!("pin verify-embed-box {holder}"),
                "request verify-embed-box Qwen/Qwen3-Embedding-4B box operator".to_string(),
                format!("unpin verify-embed-box {holder}"),
            ],
            "the request is recorded while the pin holds it, and nothing unloads it"
        );
        assert!(matches!(
            phase(&db, &plan.deployment).await.unwrap(),
            Some(Phase::Healthy { .. })
        ));
        let row = &load_verifications(&db).await.unwrap()[0];
        assert_eq!(
            (row.outcome.as_str(), row.reason.as_deref()),
            ("passed", None)
        );
        assert_eq!(row.embed_tps, Some(2_000.0));
    }

    #[tokio::test]
    async fn a_load_s_failure_unloads_as_any_verification_does() {
        let db = seeded("inference-verify-keep-fail").await;
        let fake = Fake::new(&db);
        fake.failures.lock().unwrap().push((
            "CUDA driver version is insufficient for CUDA runtime version".into(),
            FailureCause::Profile,
        ));
        let plan = load_plan(&db, "chat").await;
        assert!(matches!(
            run(&db, &fake, &plan).await.unwrap(),
            Outcome::Failed(_)
        ));
        let holder = format!("verify:{}", plan.id);
        assert_eq!(
            fake.calls(),
            vec![
                format!("pin verify-chat-box {holder}"),
                format!("unload verify-chat-box {holder}"),
            ]
        );
        assert_eq!(load_verifications(&db).await.unwrap()[0].outcome, "failed");
    }

    #[tokio::test]
    async fn a_load_s_pass_placement_will_not_lease_is_unloaded_and_says_why() {
        let db = seeded("inference-verify-keep-refused").await;
        let fake = Fake::new(&db);
        *fake.refuse_request.lock().unwrap() = Some("verify-embed-box is in no pool".into());
        let plan = load_plan(&db, "embed").await;
        assert_eq!(run(&db, &fake, &plan).await.unwrap(), Outcome::Passed);
        assert_eq!(
            fake.calls().last().unwrap(),
            &format!("unload verify-embed-box verify:{}", plan.id)
        );
        let row = &load_verifications(&db).await.unwrap()[0];
        assert_eq!(
            row.reason.as_deref(),
            Some("passed; afterwards: it could not be kept loaded for operator: verify-embed-box is in no pool")
        );
    }

    #[tokio::test]
    async fn a_load_stops_at_the_first_pass_even_when_asked_for_every_profile() {
        let db = seeded("inference-verify-keep-first").await;
        let fake = Fake::new(&db);
        let results = verify_in_order(
            &db,
            &fake,
            vec!["embed".into(), "chat".into()],
            &solo(),
            "operator",
            true,
            Some("operator"),
            None,
        )
        .await
        .unwrap();
        assert_eq!(results.len(), 1, "{results:?}");
        assert_eq!(results[0].1, Outcome::Passed);
        assert!(fake.calls().iter().all(|call| !call.starts_with("unload")));
    }

    #[tokio::test]
    async fn a_pin_waits_for_this_runs_load_not_the_last_ones_failure() {
        let db = seeded("inference-verify-this-run").await;
        let fake = Fake::new(&db);
        fake.set(
            "verify-chat-box",
            Phase::Failed {
                at_ms: 5,
                reason: "an earlier run's failure".into(),
                was_healthy: false,
                cause: FailureCause::Profile,
            },
        )
        .await;
        let plan = begin(
            &db,
            "chat",
            &solo(),
            &Network::default(),
            "operator",
            fake.now_ms(),
        )
        .await
        .unwrap();
        assert_eq!(run(&db, &fake, &plan).await.unwrap(), Outcome::Passed);
    }

    #[tokio::test]
    async fn a_kv_failure_clamps_the_profile_and_the_revision_passes() {
        let db = seeded("inference-verify-clamp").await;
        let fake = Fake::new(&db);
        fake.failures.lock().unwrap().push((
            "ValueError: The model's max seq len (262144) is larger than the maximum number of tokens that can be stored in KV cache (120000).".into(),
            FailureCause::Profile,
        ));
        let results = verify_in_order(
            &db,
            &fake,
            vec!["chat".into()],
            &Pool::of_one("box"),
            "operator",
            false,
            None,
            None,
        )
        .await
        .unwrap();
        assert!(
            matches!(
                results[0].1,
                Outcome::Clamped {
                    context: 119_808,
                    ..
                }
            ),
            "{results:?}"
        );
        assert_eq!(results[1].1, Outcome::Passed);
        let inventory = load_inventory(&db).await.unwrap();
        let chat = &inventory.profiles[&InferenceProfileId::from("chat")];
        assert_eq!(
            verify::context_of(chat),
            Some(99_328),
            "the pass measured 100000 tokens of KV cache and clamped again"
        );
        let rows = load_verifications(&db).await.unwrap();
        let failed = rows.iter().find(|r| r.outcome == "failed").unwrap();
        assert_eq!(failed.stage, "start");
        assert!(failed.stale(&inventory), "the profile changed after it ran");
        let passed = rows.iter().find(|r| r.outcome == "passed").unwrap();
        assert!(
            !passed.stale(&inventory),
            "the pass measured the clamp it made"
        );
        assert_eq!(passed.decode_tps, Some(50.0));
        assert_eq!(passed.kv_tokens, Some(100_000));
    }

    #[tokio::test]
    async fn a_failure_is_recorded_and_the_deployment_unloaded() {
        let db = seeded("inference-verify-fail").await;
        let fake = Fake::new(&db);
        fake.failures.lock().unwrap().push((
            "CUDA driver version is insufficient for CUDA runtime version".into(),
            FailureCause::Profile,
        ));
        let plan = begin(&db, "chat", &solo(), &Network::default(), "operator", 1)
            .await
            .unwrap();
        let outcome = run(&db, &fake, &plan).await.unwrap();
        assert!(matches!(&outcome, Outcome::Failed(why) if why.contains("driver")));
        assert_eq!(
            fake.calls().last().unwrap(),
            &format!("unload verify-chat-box verify:{}", plan.id)
        );
        let row = &load_verifications(&db).await.unwrap()[0];
        assert_eq!(
            (row.outcome.as_str(), row.stage.as_str()),
            ("failed", "start")
        );
    }

    #[tokio::test]
    async fn a_refused_pin_fails_with_placements_reason_and_changes_nothing() {
        let db = seeded("inference-verify-refused").await;
        let fake = Fake::new(&db);
        *fake.refuse_pin.lock().unwrap() =
            Some("verify-embed-box cannot run: box is in no detected pool".into());
        let plan = begin(&db, "embed", &solo(), &Network::default(), "operator", 1)
            .await
            .unwrap();
        let outcome = run(&db, &fake, &plan).await.unwrap();
        assert_eq!(
            outcome,
            Outcome::Failed("verify-embed-box cannot run: box is in no detected pool".into())
        );
        assert_eq!(
            fake.calls(),
            vec![format!("pin verify-embed-box verify:{}", plan.id)],
            "nothing was acquired, so nothing is unloaded"
        );
    }

    #[tokio::test]
    async fn a_pool_pinned_by_someone_else_is_refused_and_boot_recovers_a_running_one() {
        let db = seeded("inference-verify-pinned").await;
        let old = DeploymentId::from("old");
        save_pin(
            &db,
            &old,
            &StoredPin {
                model: "chat/Model".into(),
                pin: Pin {
                    holder: "agent-7".into(),
                    at: 0,
                },
            },
        )
        .await
        .unwrap();
        let refusal = begin(&db, "chat", &solo(), &Network::default(), "operator", 1)
            .await
            .unwrap_err();
        assert!(
            refusal.contains("pinned by agent-7 (chat/Model)"),
            "{refusal}"
        );

        delete_pin(&db, &old).await.unwrap();
        let plan = begin(&db, "chat", &solo(), &Network::default(), "operator", 1)
            .await
            .unwrap();
        let fake = Fake::new(&db);
        assert_eq!(
            recover(fake.db, &fake).await.unwrap(),
            vec![plan.id.clone()]
        );
        let row = &load_verifications(&db).await.unwrap()[0];
        assert_eq!(row.reason.as_deref(), Some("orch restarted"));
        assert_eq!(
            fake.calls(),
            vec![format!("unload verify-chat-box verify:{}", plan.id)]
        );
    }

    #[tokio::test]
    async fn a_profile_that_cannot_render_fails_before_anything_is_stopped() {
        let db = seeded("inference-verify-render").await;
        let mut inventory = load_inventory(&db).await.unwrap();
        let mut linked = inventory.profiles[&InferenceProfileId::from("chat")].clone();
        if let cairn_inference::Engine::Container(container) = &mut linked.engine {
            container.args.push("{self.link}".into());
        }
        inventory.insert_profile(linked);
        write_inventory(&db, &Authoring::Replace(inventory.to_yaml()))
            .await
            .unwrap();
        let refusal = begin(&db, "chat", &solo(), &Network::default(), "operator", 1)
            .await
            .unwrap_err();
        assert!(
            refusal.contains("failed at render, before anything was stopped"),
            "{refusal}"
        );
        assert!(refusal.contains("no link address"), "{refusal}");
        let row = &load_verifications(&db).await.unwrap()[0];
        assert_eq!(
            (row.outcome.as_str(), row.stage.as_str()),
            ("failed", "render")
        );
    }

    /// An enrolled executor needs no machine record: its verification is
    /// planned at the address its connection came from. A machine neither
    /// recorded nor attached is refused before anything is written.
    #[tokio::test]
    async fn an_enrolled_executor_is_verified_where_it_connected_from() {
        let db = seeded("inference-verify-observed").await;
        let mut inventory = load_inventory(&db).await.unwrap();
        inventory.machines.clear();
        write_inventory(&db, &Authoring::Replace(inventory.to_yaml()))
            .await
            .unwrap();

        let refusal = begin(&db, "embed", &solo(), &Network::default(), "operator", 1)
            .await
            .unwrap_err();
        assert_eq!(
            refusal,
            "profile embed cannot be verified on pool box: box's address is unknown: no executor named box is attached and it has no machine record; enrol it as an executor or add a machine record"
        );
        assert!(load_verifications(&db).await.unwrap().is_empty());

        let observed = Network {
            connections: BTreeMap::from([("box".to_string(), "10.0.0.7".parse().unwrap())]),
            ..Network::default()
        };
        let plan = begin(&db, "embed", &solo(), &observed, "operator", 1)
            .await
            .unwrap();
        assert_eq!(
            plan.head.to_string(),
            "10.0.0.7 (observed from its connection)"
        );
    }

    #[tokio::test]
    async fn one_verification_holds_a_pool_at_a_time() {
        let db = seeded("inference-verify-one").await;
        let first = begin(&db, "chat", &solo(), &Network::default(), "operator", 1)
            .await
            .unwrap();
        let refusal = begin(&db, "embed", &solo(), &Network::default(), "operator", 2)
            .await
            .unwrap_err();
        assert_eq!(
            refusal,
            format!(
                "pool box is already being verified (verification {}); wait for it to finish",
                first.id
            )
        );
    }

    /// The live case: a verification still downloading its weights is
    /// cancelled. It ends cancelled with the reason and records nothing it
    /// did not measure, its deployment is unloaded and its pin gone, and the
    /// pool takes another verification at once. A second cancel is refused,
    /// naming how it ended.
    #[tokio::test]
    async fn a_verification_cancelled_mid_download_ends_and_frees_its_pool() {
        let db = seeded("inference-verify-cancel").await;
        let fake = Fake::new(&db);
        *fake.cancel_while_starting.lock().unwrap() = true;
        let plan = begin(&db, "embed", &solo(), &Network::default(), "operator", 1)
            .await
            .unwrap();
        assert_eq!(
            run(&db, &fake, &plan).await.unwrap(),
            Outcome::Cancelled("cancelled by operator".into())
        );
        let said = fake.cancel_said.lock().unwrap().clone().unwrap().unwrap();
        assert!(said.contains("so pool box is free"), "{said}");
        let holder = format!("verify:{}", plan.id);
        assert_eq!(
            fake.calls()[..2],
            [
                format!("pin verify-embed-box {holder}"),
                format!("unload verify-embed-box {holder}"),
            ],
            "the cancel itself unloads it"
        );
        let row = load_verification(&db, &plan.id).await.unwrap().unwrap();
        assert_eq!(
            (
                row.outcome.as_str(),
                row.stage.as_str(),
                row.reason.as_deref()
            ),
            ("cancelled", "start", Some("cancelled by operator"))
        );
        assert!(row.finished_at.is_some());
        assert_eq!((row.load_ms, row.embed_tps), (None, None));
        assert!(
            load_pins(&db).await.unwrap().is_empty(),
            "its lease is gone"
        );
        assert!(matches!(
            phase(&db, &plan.deployment).await.unwrap(),
            Some(Phase::Stopped { .. })
        ));

        let next = begin(
            &db,
            "chat",
            &solo(),
            &Network::default(),
            "operator",
            fake.now_ms(),
        )
        .await
        .unwrap();
        assert!(!next.replayed);
        assert_eq!(
            cancel(&db, &fake, &plan.id, "again").await.unwrap_err(),
            format!(
                "verification {} already ended cancelled; there is nothing to cancel",
                plan.id
            )
        );
    }

    /// Cancelling one verification of a sequence ends the sequence.
    #[tokio::test]
    async fn a_cancel_ends_a_sequence_of_verifications() {
        let db = seeded("inference-verify-cancel-sequence").await;
        let fake = Fake::new(&db);
        *fake.cancel_while_starting.lock().unwrap() = true;
        let results = verify_in_order(
            &db,
            &fake,
            vec!["embed".into(), "chat".into()],
            &solo(),
            "operator",
            true,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(results.len(), 1, "{results:?}");
        assert!(matches!(results[0].1, Outcome::Cancelled(_)));
    }

    fn orchestrator(db: LocalDb) -> crate::orchestrator::Orchestrator {
        use std::sync::Arc;
        let root = tempfile::tempdir().unwrap().keep();
        let state = Arc::new(cairn_core_base::db::DbState::new(
            Arc::new(db),
            Arc::new(
                cairn_core_base::storage::SearchIndex::open_or_create(root.join("search.db"))
                    .unwrap(),
            ),
        ));
        crate::orchestrator::Orchestrator::builder(
            state,
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
            root,
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    /// Cancelling a run whose generation's draft is mid-download cancels that
    /// verification through the live world: its pin is revoked, its row ends
    /// cancelled naming why, and the pool takes another verification.
    #[tokio::test]
    async fn cancelling_a_run_cancels_its_verification_and_frees_the_pool() {
        let orch = orchestrator(seeded("inference-verify-run-cancel").await);
        let db = orch.db.local.clone();
        own(&db, "embed").await;
        let run_id = wanted(&db).await;
        let plan = begin(&db, "embed", &solo(), &Network::default(), "agent", 1)
            .await
            .unwrap();
        // Placement pinned it for the verification and its start is fetching
        // weights.
        let fake = Fake::new(&db);
        fake.save_pin(plan.deployment.as_str(), &holder(&plan.id))
            .await;
        fake.set(
            plan.deployment.as_str(),
            Phase::Starting {
                since_ms: 2,
                requested_ms: 1,
            },
        )
        .await;
        let refusal = begin(&db, "chat", &solo(), &Network::default(), "operator", 3)
            .await
            .unwrap_err();
        assert!(refusal.contains("already being verified"), "{refusal}");

        crate::orchestrator::inference_run::cancel(&orch, run_id, "operator")
            .await
            .unwrap();
        let row = load_verification(&db, &plan.id).await.unwrap().unwrap();
        assert_eq!(
            (row.outcome.as_str(), row.reason.as_deref()),
            ("cancelled", Some("its generation g ended cancelled"))
        );
        assert!(
            load_pins(&db).await.unwrap().is_empty(),
            "its lease is gone"
        );
        assert!(
            begin(&db, "chat", &solo(), &Network::default(), "operator", 4)
                .await
                .is_ok()
        );
    }

    /// Who may cancel: its requester, the generation's bound agent, the
    /// requester of the run it verifies for, and the operator; nobody else.
    #[tokio::test]
    async fn only_its_requesters_and_the_operator_may_cancel_a_verification() {
        let db = seeded("inference-verify-may-cancel").await;
        own(&db, "embed").await;
        wanted(&db).await;
        let plan = begin(
            &db,
            "embed",
            &solo(),
            &Network::default(),
            "cairn://p/x/9/1/profiler",
            1,
        )
        .await
        .unwrap();
        let row = load_verification(&db, &plan.id).await.unwrap().unwrap();
        for (actor, may) in [
            ("cairn://p/x/9/1/profiler", true),
            ("cairn://p/x/1/1/agent", true),
            ("operator", true),
            ("cairn://p/x/2/1/builder", false),
        ] {
            assert_eq!(may_cancel(&db, &row, actor).await.unwrap(), may, "{actor}");
        }
    }

    #[test]
    fn candidates_take_imported_then_generated_more_precise_first() {
        let mut inventory = Inventory::from_yaml(PROFILE).unwrap();
        let mut generated = inventory.profiles[&InferenceProfileId::from("chat")].clone();
        generated.id = "chat-gen".into();
        generated.origin = ProfileOrigin::Generated {
            run: None,
            model_revision: "abc".into(),
            starting_template: Some("vllm-openai".into()),
            sources: vec![],
            answers: vec![],
        };
        inventory.insert_profile(generated);
        let mut imported = inventory.profiles[&InferenceProfileId::from("chat")].clone();
        imported.id = "chat-imp".into();
        imported.origin = ProfileOrigin::Imported {
            url: "u".into(),
            commit: "c".into(),
            compose: "c".into(),
            service: "s".into(),
        };
        inventory.insert_profile(imported);
        assert_eq!(
            candidates(&inventory, "chat/model", 1, Some(AcceleratorFamily::Nvidia)),
            vec![
                InferenceProfileId::from("chat-imp"),
                "chat".into(),
                "chat-gen".into()
            ]
        );
    }

    /// A fake whose engine reports a KV cache the served context fits in, as
    /// a generated draft needs to pass.
    fn roomy(db: &LocalDb) -> Fake<'_> {
        let fake = Fake::new(db);
        *fake.kv_tokens.lock().unwrap() = 300_000;
        fake
    }

    /// An operator's run wanting generation `g`'s draft loaded on `box`.
    async fn wanted(db: &LocalDb) -> i64 {
        db.query_one(
            "INSERT INTO inference_runs (model, pool_id, requested_by, generation_id, created_at, updated_at)
             VALUES ('Qwen/Qwen3-Embedding-4B', 'box', 'operator', 'g', 1, 1) RETURNING id",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap()
    }

    async fn deployments(db: &LocalDb) -> Vec<String> {
        load_inventory(db)
            .await
            .unwrap()
            .deployments
            .keys()
            .map(ToString::to_string)
            .collect()
    }

    #[tokio::test]
    async fn a_runs_draft_trial_runs_under_its_ordinary_id_and_is_kept_for_its_card() {
        let db = seeded("inference-verify-run-trial").await;
        own(&db, "embed").await;
        let run_id = wanted(&db).await;
        let fake = roomy(&db);
        let plan = begin(&db, "embed", &solo(), &Network::default(), "agent", 1)
            .await
            .unwrap();
        assert_eq!(
            plan.deployment.as_str(),
            "embed-box",
            "the claim chose the final ordinary id; nothing is renamed later"
        );
        assert_eq!(plan.run, Some(run_id));
        assert_eq!(
            plan.then_keep.as_deref(),
            Some("trial:g"),
            "kept for the card, not the run, until the profile is confirmed"
        );
        assert!(plan.created_deployment);
        assert_eq!(run(&db, &fake, &plan).await.unwrap(), Outcome::Passed);
        let holder = format!("verify:{}", plan.id);
        assert_eq!(
            fake.calls(),
            vec![
                format!("pin embed-box {holder}"),
                "request embed-box Qwen/Qwen3-Embedding-4B box trial:g".to_string(),
                format!("unpin embed-box {holder}"),
            ],
            "kept loaded under the ordinary id the run adopts once its profile is confirmed"
        );
        let owned = promotion::load_owned(&db).await.unwrap();
        assert_eq!(owned["embed"].promoted, None);
        let row = load_verification(&db, &plan.id).await.unwrap().unwrap();
        assert_eq!(
            (row.outcome.as_str(), row.reason.as_deref()),
            ("passed", None)
        );
        assert_eq!(row.generation_id.as_deref(), Some("g"));
        assert_eq!(row.run_id, Some(run_id));
        let bound: String = db
            .query_one(
                "SELECT verification_id FROM inference_runs WHERE id = ?1",
                params![run_id],
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(bound, plan.id);
        assert!(
            deployments(&db).await.contains(&"embed-box".to_string()),
            "the ordinary deployment stays for the load confirming its profile starts"
        );
    }

    #[tokio::test]
    async fn a_trial_no_run_wants_is_kept_for_its_card_under_its_verify_id() {
        let db = seeded("inference-verify-run-none").await;
        own(&db, "embed").await;
        let fake = roomy(&db);
        let plan = begin(&db, "embed", &solo(), &Network::default(), "agent", 1)
            .await
            .unwrap();
        assert_eq!(plan.deployment.as_str(), "verify-embed-box");
        assert_eq!(
            (plan.run, plan.then_keep.as_deref()),
            (None, Some("trial:g"))
        );
        assert_eq!(run(&db, &fake, &plan).await.unwrap(), Outcome::Passed);
        assert_eq!(
            fake.calls().last().unwrap(),
            &format!("unpin verify-embed-box verify:{}", plan.id)
        );
        assert!(!fake.calls().iter().any(|call| call.starts_with("unload")));
    }

    #[tokio::test]
    async fn a_trial_whose_draft_moved_on_before_its_pass_settled_is_unloaded() {
        let db = seeded("inference-verify-trial-moved").await;
        own(&db, "embed").await;
        let fake = roomy(&db);
        let plan = begin(&db, "embed", &solo(), &Network::default(), "agent", 1)
            .await
            .unwrap();
        // The generation ended while the trial ran: the gate no longer
        // admits it as the card's trial.
        db.execute(
            "UPDATE inference_generations SET state = 'cancelled' WHERE id = 'g'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(run(&db, &fake, &plan).await.unwrap(), Outcome::Passed);
        let calls = fake.calls();
        assert!(
            !calls.iter().any(|call| call.starts_with("request")),
            "{calls:?}"
        );
        assert_eq!(
            calls.last().unwrap(),
            &format!("unload verify-embed-box verify:{}", plan.id)
        );
    }

    #[tokio::test]
    async fn a_runs_failed_verification_removes_only_the_deployment_its_claim_wrote() {
        let db = seeded("inference-verify-run-fail").await;
        own(&db, "embed").await;
        wanted(&db).await;
        let fake = roomy(&db);
        fake.failures
            .lock()
            .unwrap()
            .push(("out of memory".into(), FailureCause::Profile));
        let plan = begin(&db, "embed", &solo(), &Network::default(), "agent", 1)
            .await
            .unwrap();
        assert!(matches!(
            run(&db, &fake, &plan).await.unwrap(),
            Outcome::Failed(_)
        ));
        assert!(fake.calls().last().unwrap().starts_with("unload embed-box"));
        assert!(!deployments(&db).await.contains(&"embed-box".to_string()));
    }

    #[tokio::test]
    async fn a_run_reuses_an_identical_deployment_and_leaves_it_on_failure() {
        let db = seeded("inference-verify-run-reuse").await;
        let inventory = load_inventory(&db).await.unwrap();
        let profile = inventory.profiles[&InferenceProfileId::from("embed")].clone();
        let mut records = Inventory::default();
        records.insert_deployment(
            deployment_on(&inventory, &profile, "embed-box".into(), &solo()).unwrap(),
        );
        write_inventory(
            &db,
            &Authoring::Patch {
                upsert: Some(records.to_yaml()),
                remove: Removals::default(),
            },
        )
        .await
        .unwrap();
        own(&db, "embed").await;
        wanted(&db).await;
        let fake = roomy(&db);
        fake.failures
            .lock()
            .unwrap()
            .push(("out of memory".into(), FailureCause::Profile));
        let plan = begin(&db, "embed", &solo(), &Network::default(), "agent", 1)
            .await
            .unwrap();
        assert!(!plan.created_deployment);
        run(&db, &fake, &plan).await.unwrap();
        assert!(deployments(&db).await.contains(&"embed-box".to_string()));
    }

    #[tokio::test]
    async fn a_run_refuses_to_overwrite_a_different_deployment_under_its_ordinary_id() {
        let db = seeded("inference-verify-run-conflict").await;
        let inventory = load_inventory(&db).await.unwrap();
        let profile = inventory.profiles[&InferenceProfileId::from("embed")].clone();
        let mut other = deployment_on(&inventory, &profile, "embed-box".into(), &solo()).unwrap();
        // Its port alone would not differ: a claim written again keeps it.
        other.api_path = "/v2".into();
        let mut records = Inventory::default();
        records.insert_deployment(other.clone());
        write_inventory(
            &db,
            &Authoring::Patch {
                upsert: Some(records.to_yaml()),
                remove: Removals::default(),
            },
        )
        .await
        .unwrap();
        own(&db, "embed").await;
        wanted(&db).await;
        let why = begin(&db, "embed", &solo(), &Network::default(), "agent", 1)
            .await
            .unwrap_err();
        assert!(why.contains("rather than overwritten"), "{why}");
        assert!(load_verifications(&db).await.unwrap().is_empty());
        assert_eq!(
            load_inventory(&db).await.unwrap().deployments[&DeploymentId::from("embed-box")],
            other
        );
    }

    #[tokio::test]
    async fn boot_unloads_a_draft_trial_whose_pin_a_crash_left_and_any_other() {
        let db = seeded("inference-verify-run-recover").await;
        own(&db, "embed").await;
        let run_id = wanted(&db).await;
        let plan = begin(&db, "embed", &solo(), &Network::default(), "agent", 1)
            .await
            .unwrap();
        run(&db, &roomy(&db), &plan).await.unwrap();
        // A crash that left the trial's pin holding the deployment: its pass
        // saved nothing, so it is unloaded rather than handed to the run.
        save_pin(
            &db,
            &DeploymentId::from("embed-box"),
            &StoredPin {
                model: "Qwen/Qwen3-Embedding-4B".into(),
                pin: Pin {
                    holder: format!("verify:{}", plan.id),
                    at: 0,
                },
            },
        )
        .await
        .unwrap();
        // And a non-run verification's leftover pin.
        save_pin(
            &db,
            &DeploymentId::from("old"),
            &StoredPin {
                model: "chat/Model".into(),
                pin: Pin {
                    holder: "verify:someone-else".into(),
                    at: 0,
                },
            },
        )
        .await
        .unwrap();
        let fake = roomy(&db);
        assert!(recover(&db, &fake).await.unwrap().is_empty());
        let holder = format!("verify:{}", plan.id);
        let calls = fake.calls();
        assert!(
            !calls.contains(&format!(
                "request embed-box Qwen/Qwen3-Embedding-4B box run:{run_id}"
            )),
            "{calls:?}"
        );
        assert!(
            calls.contains(&format!("unload embed-box {holder}")),
            "{calls:?}"
        );
        assert!(
            calls.contains(&"unload old verify:someone-else".to_string()),
            "{calls:?}"
        );
    }
}
