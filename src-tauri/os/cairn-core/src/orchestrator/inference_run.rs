//! One "run this model on this pool" action (cairn/7917).
//!
//! [`start`] is the one function behind the resource action
//! (`append cairn://inference/runs {model, pool}`) and the desktop's
//! `inference_run`. It records a durable run, at most one unfinished per
//! model and pool (a repeated start returns the same run), and then takes one
//! of two paths:
//!
//! - **Load.** A current, verified profile of the model fits the pool: a
//!   deployment of it here is requested as any load is, or, when the verified
//!   profile has no deployment here, its ordinary deployment
//!   (`<profile>-<pool>`) is written first. Fit, eligibility and freshness are
//!   the Inference page's own (`inference_overview::run_choice`).
//! - **Generate.** Otherwise a profile generation starts, exactly as Settings
//!   starts one, and the run is bound to it. Its draft's verification is a
//!   trial: it reads that binding when it claims its pool, and is released
//!   once it passes (`inference_verify`). The operator then confirms the
//!   profile Cairn renders from the pass, which saves it, and this run makes
//!   an ordinary load of it under the deployment id the claim chose.
//!
//! A run of a model that is unverified on the pool generates; it never quietly
//! verifies an imported profile on the operator's behalf.
//!
//! A run holds an ordinary request (`run:<id>`), never a pin: once ready, the
//! model's residency is placement's, as for any load.
//!
//! The run's stage is not stored. [`view`] reads it from the rows that own
//! each fact (the generation, its questions and profile, its verification,
//! the deployment's phase and the run's request), so it survives restart for
//! free. Only how a run ended is stored: `ready` once its request is ready
//! and its deployment healthy, or `failed` or `cancelled` with a one-line
//! reason. [`reconcile`] moves unfinished runs on: at startup, after a
//! verification settles or a generation ends, and on a short watch while any
//! run is unfinished. A verified generation whose handover a crash
//! interrupted gets its ordinary (cached) load here.
//!
//! A starting deployment reads as `downloading {bytes, total}` while its head
//! reports the weight-fetch step, and as `loading` before the head says
//! anything and once it reports any later step. The counts are the head's
//! (`inference_overview::DownloadProgress`), `null` while it has not reported
//! them; no stage or count is ever inferred from elapsed time or an
//! artifact's size.

use cairn_common::executor_protocol::StartStep;
use cairn_db::turso::params;
use cairn_inference::control::Phase;
use cairn_inference::{DeploymentId, InferenceProfileId};
use serde::Serialize;

use super::inference::{
    load_inventory, now_ms, write_inventory_held, Authoring, Removals, INVENTORY,
};
use super::inference_generate::{self as generate, GenerationRow, STARTING, VERIFIED};
use super::inference_overview::DownloadProgress;
use super::inference_verify::{
    deployment_on, identity_conflict, load_verification, ordinary_deployment_id, VerificationRow,
};
use super::Orchestrator;
use crate::fleet::models::requests::{Request, RequestState, Wait};
use crate::fleet::models::{self, store::load_pins};
use crate::fleet::pools::PoolKey;
use crate::storage::{LocalDb, RowExt};

/// Who a run's ordinary request is for.
pub fn requester(run: i64) -> String {
    format!("run:{run}")
}

/// One run as `inference_runs` keeps it. Its id is a short number, its
/// address `cairn://inference/runs/<id>`.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunRow {
    pub id: i64,
    pub model: String,
    pub pool: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    pub requested_by: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub generation_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub profile_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deployment_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verification_id: Option<String>,
    /// `ready`, `failed` or `cancelled` once it ended.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outcome: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<i64>,
    /// The build (a Hugging Face repository) the run was started with.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
}

const COLUMNS: &str = "id, model, pool_id, project_id, requested_by, generation_id, profile_id, \
     deployment_id, request_id, verification_id, outcome, reason, created_at, updated_at, finished_at, \
     source";

fn row_of(row: &cairn_db::turso::Row) -> crate::storage::DbResult<RunRow> {
    Ok(RunRow {
        id: row.i64(0)?,
        model: row.text(1)?,
        pool: row.text(2)?,
        project_id: row.opt_text(3)?,
        requested_by: row.text(4)?,
        generation_id: row.opt_text(5)?,
        profile_id: row.opt_text(6)?,
        deployment_id: row.opt_text(7)?,
        request_id: row.opt_i64(8)?,
        verification_id: row.opt_text(9)?,
        outcome: row.opt_text(10)?,
        reason: row.opt_text(11)?,
        created_at: row.i64(12)?,
        updated_at: row.i64(13)?,
        finished_at: row.opt_i64(14)?,
        source: row.opt_text(15)?,
    })
}

fn db_error(error: impl std::fmt::Display) -> String {
    format!("inference_runs: {error}")
}

/// Every run, newest first.
pub async fn list_runs(db: &LocalDb) -> Result<Vec<RunRow>, String> {
    db.query_all(
        format!("SELECT {COLUMNS} FROM inference_runs ORDER BY created_at DESC, id DESC"),
        (),
        row_of,
    )
    .await
    .map_err(db_error)
}

pub async fn get_run(db: &LocalDb, id: i64) -> Result<Option<RunRow>, String> {
    db.query_opt(
        format!("SELECT {COLUMNS} FROM inference_runs WHERE id = ?1"),
        params![id],
        row_of,
    )
    .await
    .map_err(db_error)
}

async fn unfinished(db: &LocalDb) -> Result<Vec<RunRow>, String> {
    db.query_all(
        format!("SELECT {COLUMNS} FROM inference_runs WHERE outcome IS NULL ORDER BY created_at"),
        (),
        row_of,
    )
    .await
    .map_err(db_error)
}

/// The unfinished run bound to generation `generation`: what a verification
/// of its draft is kept loaded for.
pub(crate) async fn active_for_generation(
    db: &LocalDb,
    generation: &str,
) -> Result<Option<i64>, String> {
    db.query_opt(
        "SELECT id FROM inference_runs WHERE generation_id = ?1 AND outcome IS NULL
          ORDER BY created_at DESC LIMIT 1",
        params![generation],
        |row| row.i64(0),
    )
    .await
    .map_err(db_error)
}

/// The run verification `row` was claimed for, or the newest run bound to its
/// generation.
pub(crate) async fn run_of_verification(
    db: &LocalDb,
    row: &VerificationRow,
) -> Result<Option<i64>, String> {
    if let Some(run) = row.run_id {
        return Ok(Some(run));
    }
    let Some(generation) = row.generation_id.as_deref() else {
        return Ok(None);
    };
    db.query_opt(
        "SELECT id FROM inference_runs WHERE generation_id = ?1 ORDER BY created_at DESC LIMIT 1",
        params![generation],
        |row| row.i64(0),
    )
    .await
    .map_err(db_error)
}

/// Record a run of `model` on `pool` unless one is unfinished; answers the
/// run and whether this call recorded it. Two starts that each read none
/// conflict on the partial unique index, and the later re-runs this and
/// finds the earlier.
async fn claim(
    db: &LocalDb,
    model: &str,
    pool: &str,
    project: Option<&str>,
    by: &str,
    now: i64,
    source: Option<&str>,
) -> Result<(RunRow, bool), String> {
    let candidate = RunRow {
        id: 0,
        model: model.to_string(),
        pool: pool.to_string(),
        project_id: project.map(str::to_string),
        requested_by: by.to_string(),
        generation_id: None,
        profile_id: None,
        deployment_id: None,
        request_id: None,
        verification_id: None,
        outcome: None,
        reason: None,
        created_at: now,
        updated_at: now,
        finished_at: None,
        source: source.map(str::to_string),
    };
    db.write(move |conn| {
        let candidate = candidate.clone();
        Box::pin(async move {
            let mut existing = conn
                .query(
                    &format!(
                        "SELECT {COLUMNS} FROM inference_runs
                          WHERE model = ?1 AND pool_id = ?2 AND outcome IS NULL LIMIT 1"
                    ),
                    params![candidate.model.clone(), candidate.pool.clone()],
                )
                .await?;
            if let Some(row) = existing.next().await? {
                return Ok((row_of(&row)?, false));
            }
            drop(existing);
            let mut inserted = conn
                .query(
                    "INSERT INTO inference_runs
                       (model, pool_id, project_id, requested_by, created_at, updated_at, source)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?5, ?6) RETURNING id",
                    params![
                        candidate.model.clone(),
                        candidate.pool.clone(),
                        candidate.project_id.clone(),
                        candidate.requested_by.clone(),
                        candidate.created_at,
                        candidate.source.clone()
                    ],
                )
                .await?;
            let id = match inserted.next().await? {
                Some(row) => row.i64(0)?,
                None => {
                    return Err(crate::storage::DbError::Row(
                        "the run's row was not inserted".into(),
                    ))
                }
            };
            Ok((RunRow { id, ..candidate }, true))
        })
    })
    .await
    .map_err(db_error)
}

/// What a run is bound to, each written once it is known.
#[derive(Debug, Default)]
struct Binding {
    generation: Option<String>,
    profile: Option<String>,
    deployment: Option<String>,
    request: Option<i64>,
}

async fn bind(db: &LocalDb, id: i64, binding: Binding) -> Result<(), String> {
    db.execute(
        "UPDATE inference_runs SET
            generation_id = COALESCE(?2, generation_id),
            profile_id = COALESCE(?3, profile_id),
            deployment_id = COALESCE(?4, deployment_id),
            request_id = COALESCE(?5, request_id),
            updated_at = ?6
          WHERE id = ?1 AND outcome IS NULL",
        params![
            id,
            binding.generation,
            binding.profile,
            binding.deployment,
            binding.request,
            now_ms()
        ],
    )
    .await
    .map(|_| ())
    .map_err(db_error)
}

/// End run `id` with `outcome` unless it already ended; whether this ended it.
async fn finish(
    db: &LocalDb,
    id: i64,
    outcome: &str,
    reason: Option<&str>,
) -> Result<bool, String> {
    let now = now_ms();
    db.execute(
        "UPDATE inference_runs SET outcome = ?2, reason = ?3, finished_at = ?4, updated_at = ?4
          WHERE id = ?1 AND outcome IS NULL",
        params![id, outcome, reason, now],
    )
    .await
    .map(|changed| changed > 0)
    .map_err(db_error)
}

// ---------------------------------------------------------------------------
// The stage
// ---------------------------------------------------------------------------

/// Where a run stands, as the page shows it.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum RunStage {
    /// Working out how to run it: a generation's agent researching or
    /// writing a draft, or the run about to choose.
    Choosing,
    /// The generation's agent asked the operator something.
    Question,
    /// The trial passed, and the profile Cairn rendered from it waits for the
    /// operator to confirm, which saves it. `job_id` is the generation's agent
    /// job, whose gated artifact the confirmation confirms.
    #[serde(rename_all = "camelCase")]
    Confirm { job_id: String },
    /// Its deployment's head reports fetching the pinned weights. The counts
    /// are the head's, unknown (`null`) until it reports them; `total` is
    /// also unknown when a file pins no size. They are never estimated.
    Downloading {
        bytes: Option<u64>,
        total: Option<u64>,
    },
    /// Its deployment is starting, or its request waits on placement.
    Loading,
    /// The verification is checking its health or benchmarking it.
    Checking,
    /// Its ordinary deployment is healthy under its request.
    Ready,
    /// It was cancelled: by the operator, or its request or generation was.
    Cancelled,
    /// It did not start, or its latest attempt failed while its generation
    /// is still open and trying again.
    #[serde(rename_all = "camelCase")]
    Failed {
        /// What broke, in one line.
        reason: String,
        /// The last line of the error output the engine or placement gave.
        #[serde(skip_serializing_if = "Option::is_none")]
        engine_error: Option<String>,
        /// Set while its generation is open with candidates left: Cairn is
        /// trying again.
        #[serde(skip_serializing_if = "Option::is_none")]
        retrying: Option<Retrying>,
    },
}

/// The attempt a generation is making after a failed one.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Retrying {
    pub attempt: i64,
    pub of: i64,
    /// The engine its newer draft runs, once it wrote one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub engine: Option<String>,
}

impl RunStage {
    /// A failure with nothing more known than `reason`.
    pub fn failed(reason: impl Into<String>) -> Self {
        Self::Failed {
            reason: reason.into(),
            engine_error: None,
            retrying: None,
        }
    }
}

/// The last non-empty line of `text`: an engine's error output ends with what
/// broke.
fn last_line(text: Option<&str>) -> Option<String> {
    text?
        .lines()
        .map(str::trim)
        .rfind(|line| !line.is_empty())
        .map(str::to_string)
}

/// A failure read from `text`: its first line, and its last when there is
/// more than one.
fn failure_of(text: &str) -> RunStage {
    let reason = text
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or(text)
        .to_string();
    let engine_error = last_line(Some(text)).filter(|last| *last != reason);
    RunStage::Failed {
        reason,
        engine_error,
        retrying: None,
    }
}

/// What a failed verification at `stage` broke, in one line.
fn attempt_failed(stage: &str) -> String {
    match stage {
        "health" => "It failed its health check".to_string(),
        "benchmark" => "It failed its benchmark".to_string(),
        _ => "It failed while loading".to_string(),
    }
}

/// Where to look for each part of a run.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunLinks {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub generation: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub issue: Option<String>,
    /// The generation's bound agent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub question: Option<String>,
    /// The profile artifact waiting for the operator to confirm.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub confirm: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verification: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deployment: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request: Option<i64>,
}

/// One run as the page and the resource read it.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunView {
    pub id: i64,
    pub model: String,
    pub pool: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    pub requested_by: String,
    pub stage: RunStage,
    /// What the stage is waiting on, in a few words, where that is known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    pub links: RunLinks,
    pub created_at: i64,
    pub updated_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<i64>,
    /// The build it was started with, which a retry runs again.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
}

/// A question a generation's agent still waits on.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Pending {
    pub id: String,
    pub segment: String,
}

/// Everything a run's stage is read from.
#[derive(Debug, Clone, Default)]
pub(crate) struct Facts {
    pub generation: Option<GenerationRow>,
    pub pending: Vec<Pending>,
    pub verification: Option<VerificationRow>,
    pub request: Option<(Request, Option<Wait>)>,
    pub phase: Option<Phase>,
    /// What the deployment's start is doing, as its head last reported.
    pub step: Option<StartStep>,
    /// How far that start has fetched its pinned files, as its head reported.
    pub download: Option<DownloadProgress>,
    /// The engine the generation's current draft runs.
    pub draft_engine: Option<String>,
    pub now: i64,
}

fn why_ended(generation: &GenerationRow) -> String {
    let why = generation
        .outcome
        .as_ref()
        .and_then(|outcome| outcome.get("why").or_else(|| outcome.get("reason")))
        .and_then(serde_json::Value::as_str);
    match why {
        Some(why) => format!(
            "generation {} ended {}: {why}",
            generation.id, generation.state
        ),
        None => format!("generation {} ended {}", generation.id, generation.state),
    }
}

/// Whether the deployment's head reports its start fetching the pinned
/// weights, and the stage that is: `downloading` then, else `loading`.
fn starting(facts: &Facts) -> (RunStage, bool) {
    let fetching = matches!(facts.phase, Some(Phase::Starting { .. }))
        && facts.step == Some(StartStep::Weights);
    if !fetching {
        return (RunStage::Loading, false);
    }
    (
        RunStage::Downloading {
            bytes: facts.download.map(|download| download.bytes),
            total: facts.download.and_then(|download| download.total),
        },
        true,
    )
}

const FETCHING: &str = "its deployment is fetching its weights";

/// Whether `generation`'s profile, rendered from `verification`'s pass,
/// waits for the operator to confirm it.
fn awaiting_confirmation(generation: &GenerationRow, verification: &VerificationRow) -> bool {
    generation.profile_artifact_id.is_some()
        && generation.profile_confirmed_at.is_none()
        && generation.profile_revision == Some(generation.draft_revision)
        && generation.profile_verification_id.as_deref() == Some(verification.id.as_str())
}

/// The stage `run` is at, read from `facts`, and what it waits on.
pub(crate) fn project(run: &RunRow, facts: &Facts) -> (RunStage, Option<String>) {
    match run.outcome.as_deref() {
        Some("ready") => return (RunStage::Ready, None),
        Some("cancelled") => return (RunStage::Cancelled, None),
        Some(_) => {
            return (
                failure_of(run.reason.as_deref().unwrap_or("it ended")),
                None,
            )
        }
        None => {}
    }
    let healthy = matches!(facts.phase, Some(Phase::Healthy { .. }));
    if let Some((request, wait)) = &facts.request {
        return match &request.state {
            RequestState::Ready { .. } if healthy => (RunStage::Ready, None),
            RequestState::Ready { .. } => {
                let (stage, fetching) = starting(facts);
                let detail = if fetching {
                    Some(FETCHING.to_string())
                } else {
                    facts
                        .phase
                        .as_ref()
                        .map(|phase| format!("its deployment is {}", phase.label()))
                };
                (stage, detail)
            }
            RequestState::Failed { reason, .. } => (failure_of(reason), None),
            RequestState::Cancelled { .. } => (RunStage::Cancelled, None),
            RequestState::Waiting => {
                let (stage, fetching) = starting(facts);
                let detail = match (wait, fetching) {
                    (Some(wait), true) => format!("{FETCHING} ({})", wait.describe(facts.now)),
                    (None, true) => FETCHING.to_string(),
                    (Some(wait), false) => wait.describe(facts.now),
                    (None, false) => "waiting for placement's next pass".to_string(),
                };
                (stage, Some(detail))
            }
        };
    }
    let Some(generation) = &facts.generation else {
        return (RunStage::Choosing, None);
    };
    if generation.state == STARTING {
        return (
            RunStage::Choosing,
            Some("its generation's agent is starting".to_string()),
        );
    }
    if generation.state == generate::CANCELLED {
        return (RunStage::Cancelled, None);
    }
    if !generation.is_open() && generation.state != VERIFIED {
        return (
            RunStage::Failed {
                reason: why_ended(generation),
                engine_error: facts
                    .verification
                    .as_ref()
                    .filter(|verification| verification.outcome == "failed")
                    .and_then(|verification| last_line(verification.reason.as_deref())),
                retrying: None,
            },
            None,
        );
    }
    if let Some(verification) = &facts.verification {
        match verification.outcome.as_str() {
            "running" => {
                return match verification.stage.as_str() {
                    "health" | "benchmark" => (
                        RunStage::Checking,
                        Some(format!(
                            "verification {} is at {}",
                            verification.id, verification.stage
                        )),
                    ),
                    _ => {
                        let (stage, fetching) = starting(facts);
                        let detail = match &facts.phase {
                            _ if fetching => FETCHING.to_string(),
                            Some(phase) => format!("its deployment is {}", phase.label()),
                            None => "waiting for placement to start it".to_string(),
                        };
                        (stage, Some(detail))
                    }
                }
            }
            "passed" if generation.is_open() => {
                return match awaiting_confirmation(generation, verification) {
                    true => (
                        RunStage::Confirm {
                            job_id: generation.job_id.clone(),
                        },
                        Some("its profile waits for you to confirm".to_string()),
                    ),
                    false => (
                        RunStage::Checking,
                        Some(
                            "verified; its agent is writing the profile for you to confirm"
                                .to_string(),
                        ),
                    ),
                }
            }
            _ => {}
        }
    }
    if generation.state == VERIFIED {
        return (
            RunStage::Loading,
            Some("verified; its ordinary load is being requested".to_string()),
        );
    }
    if !facts.pending.is_empty() {
        return (RunStage::Question, None);
    }
    // Its latest attempt failed and the generation is still open: what broke
    // shows until the next attempt is asked for or verified, beside what
    // Cairn is trying instead.
    if let Some(verification) = facts
        .verification
        .as_ref()
        .filter(|verification| verification.outcome == "failed" && generation.is_open())
    {
        let newer_draft = generation
            .draft_written_at
            .is_some_and(|at| at > verification.started_at);
        let retrying = (generation.attempts < generate::LAST_ATTEMPT).then(|| Retrying {
            attempt: generation.attempts + 1,
            of: generate::LAST_ATTEMPT,
            engine: facts.draft_engine.clone().filter(|_| newer_draft),
        });
        return (
            RunStage::Failed {
                reason: attempt_failed(&verification.stage),
                engine_error: last_line(verification.reason.as_deref()),
                retrying,
            },
            None,
        );
    }
    (RunStage::Choosing, None)
}

/// The questions job `job_id` still waits on, in the database its prompts
/// live in.
async fn pending_prompts(orch: &Orchestrator, job_id: &str) -> Vec<Pending> {
    if job_id.is_empty() {
        return Vec::new();
    }
    let Ok(owning) = crate::execution::routing::owning_db_for_job(&orch.db, job_id).await else {
        return Vec::new();
    };
    owning
        .query_all(
            "SELECT p.id, COALESCE(p.uri_segment, p.id) FROM prompts p JOIN runs r ON p.run_id = r.id
              WHERE r.job_id = ?1 AND p.response IS NULL AND p.withdrawn_at IS NULL
              ORDER BY p.created_at",
            params![job_id],
            |row| {
                Ok(Pending {
                    id: row.text(0)?,
                    segment: row.text(1)?,
                })
            },
        )
        .await
        .unwrap_or_default()
}

/// The request run `run` holds: the one bound to it, else the newest made for
/// it (a kept verification's handover records one before the run knows it).
async fn request_of(db: &LocalDb, run: &RunRow) -> Result<Option<Request>, String> {
    let requests = models::store::load_requests(db).await?;
    let mine = requester(run.id);
    Ok(match run.request_id {
        Some(id) => requests.into_iter().find(|request| request.id == id),
        None => requests
            .into_iter()
            .filter(|request| request.requester == mine)
            .max_by_key(|request| request.id),
    })
}

async fn facts(orch: &Orchestrator, run: &RunRow) -> Result<Facts, String> {
    let db = &orch.db.local;
    let generation = match &run.generation_id {
        Some(id) => generate::get_generation(db, id).await?,
        None => None,
    };
    let pending = match &generation {
        Some(generation) if generation.is_open() => pending_prompts(orch, &generation.job_id).await,
        _ => Vec::new(),
    };
    let verification = match &run.verification_id {
        Some(id) => load_verification(db, id).await?,
        None => None,
    };
    let request = match request_of(db, run).await? {
        Some(request) => {
            let wait = models::request_status(orch, request.id)
                .await
                .ok()
                .and_then(|status| status.wait);
            Some((request, wait))
        }
        None => None,
    };
    let deployment = request
        .as_ref()
        .map(|(request, _)| request.deployment.clone())
        .or_else(|| run.deployment_id.as_deref().map(DeploymentId::from))
        .or_else(|| {
            verification
                .as_ref()
                .map(|row| DeploymentId::from(row.deployment.as_str()))
        });
    let (phase, progress) = match deployment {
        Some(deployment) => (
            super::inference_control::load_states(db)
                .await?
                .get(&deployment)
                .map(|row| row.phase.clone()),
            super::inference_control::start_progress(db)
                .await?
                .get(&deployment)
                .copied(),
        ),
        None => (None, None),
    };
    let draft_engine = match generation
        .as_ref()
        .and_then(|generation| generation.draft_profile.as_deref())
    {
        Some(draft) => load_inventory(db)
            .await?
            .profiles
            .get(&InferenceProfileId::from(draft))
            .map(|profile| super::inference_overview::server_label(&profile.engine)),
        None => None,
    };
    Ok(Facts {
        generation,
        pending,
        verification,
        request,
        phase,
        step: progress.map(|progress| progress.step),
        download: progress.as_ref().map(DownloadProgress::of),
        draft_engine,
        now: crate::fleet::unix_time_ms() as i64,
    })
}

async fn links(orch: &Orchestrator, run: &RunRow, facts: &Facts) -> RunLinks {
    let mut links = RunLinks {
        profile: run.profile_id.clone(),
        request: facts
            .request
            .as_ref()
            .map(|(request, _)| request.id)
            .or(run.request_id),
        verification: facts
            .verification
            .as_ref()
            .map(|row| format!("cairn://inference/verifications/{}", row.id)),
        ..RunLinks::default()
    };
    let deployment = facts
        .request
        .as_ref()
        .map(|(request, _)| request.deployment.to_string())
        .or_else(|| run.deployment_id.clone())
        .or_else(|| {
            facts
                .verification
                .as_ref()
                .map(|row| row.deployment.clone())
        });
    links.deployment = deployment.map(|id| format!("cairn://inference/deployments/{id}"));
    if let Some(generation) = &facts.generation {
        links.generation = Some(format!("cairn://inference/generations/{}", generation.id));
        links.issue = generate::issue_uri(orch, generation).await;
        if !generation.node_uri.is_empty() {
            links.agent = Some(generation.node_uri.clone());
            let at = |pending: &Pending| {
                format!("{}/questions/{}", generation.node_uri, pending.segment)
            };
            links.question = facts.pending.first().map(at);
            let awaiting = facts
                .verification
                .as_ref()
                .is_some_and(|row| generation.is_open() && awaiting_confirmation(generation, row));
            if awaiting {
                links.confirm = Some(format!(
                    "{}/{}",
                    generation.node_uri,
                    generate::profile::PROFILE_ARTIFACT
                ));
            }
        }
        if links.profile.is_none() {
            links.profile = generation.draft_profile.clone();
        }
    }
    if let Some(profile) = links.profile.take() {
        links.profile = Some(format!("cairn://inference/profiles/{profile}"));
    }
    links
}

/// `run` as the page and the resource read it.
pub async fn view(orch: &Orchestrator, run: RunRow) -> Result<RunView, String> {
    let facts = facts(orch, &run).await?;
    let (stage, detail) = project(&run, &facts);
    let links = links(orch, &run, &facts).await;
    Ok(RunView {
        id: run.id,
        model: run.model,
        pool: run.pool,
        project_id: run.project_id,
        requested_by: run.requested_by,
        stage,
        detail,
        links,
        created_at: run.created_at,
        updated_at: run.updated_at,
        finished_at: run.finished_at,
        source: run.source,
    })
}

/// Every run, newest first, as the page reads them.
pub async fn views(orch: &Orchestrator) -> Result<Vec<RunView>, String> {
    let mut views = Vec::new();
    for run in list_runs(&orch.db.local).await? {
        views.push(view(orch, run).await?);
    }
    Ok(views)
}

// ---------------------------------------------------------------------------
// Starting a run
// ---------------------------------------------------------------------------

/// How a run of a model on a pool gets it loaded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RunChoice {
    /// A deployment of `profile` here is eligible: request it.
    Load { profile: String },
    /// `profile` is verified here and fits, with no deployment here: write
    /// its ordinary deployment, then request it.
    Materialize { profile: String },
    /// Nothing verified fits: generate a profile.
    Generate,
}

/// The registered model `model` names, by its real name in any case.
async fn registered_model(orch: &Orchestrator, model: &str) -> Result<String, String> {
    let inventory = load_inventory(&orch.db.local).await?;
    let wanted = model.trim();
    inventory
        .models
        .keys()
        .find(|name| name.as_str() == wanted)
        .or_else(|| {
            inventory
                .models
                .keys()
                .find(|name| name.eq_ignore_ascii_case(wanted))
        })
        .cloned()
        .ok_or_else(|| {
            format!("model {wanted} is not registered; append its Hugging Face repository to cairn://inference/models first")
        })
}

/// Run `model` on `pool` for `requested_by`: the one action behind the
/// resource and the desktop. A run that has to generate files its issue in
/// `project`, and is refused before anything is written without one, or when
/// nothing of the model fits the pool. With `source` (a build's repository),
/// only a verified profile with that build's weights loads as it is, and a
/// generation is asked to run that build. Answers the run, which a repeated
/// start for the same model and pool returns while it is unfinished.
pub async fn start(
    orch: &Orchestrator,
    model: &str,
    pool: &str,
    project: Option<&str>,
    requested_by: &str,
    source: Option<&str>,
) -> Result<RunView, String> {
    let model = registered_model(orch, model).await?;
    let detected = generate::resolve_pool(orch, pool)?;
    let pool_key = detected.key.clone();
    let project = project.map(str::trim).filter(|project| !project.is_empty());
    let source = source.map(str::trim).filter(|source| !source.is_empty());
    // A finished-in-fact run (ready, or its request failed) is ended first, so
    // this start rechecks health and eligibility rather than returning it.
    for run in unfinished(&orch.db.local).await? {
        if run.model == model && run.pool == pool_key.as_str() {
            reconcile_run(orch, &run).await?;
        }
    }
    let choice = super::inference_overview::run_choice(orch, &pool_key, &model, source).await?;
    if choice == RunChoice::Generate && project.is_none() {
        return Err(format!(
            "{model} has no verified profile that fits pool {pool_key}, so running it generates one as an issue in a project, and no project was named; start it from a project (the desktop passes the open one)"
        ));
    }
    if choice == RunChoice::Generate {
        if let Some(why) =
            super::inference_options::generate_refusal(orch, &model, pool_key.as_str(), source)
                .await
        {
            return Err(format!("{model} does not fit pool {pool_key}: {why}"));
        }
    }
    let (run, created) = claim(
        &orch.db.local,
        &model,
        pool_key.as_str(),
        project,
        requested_by,
        now_ms(),
        source,
    )
    .await?;
    if !created {
        return view(orch, run).await;
    }
    orch.notifier.emit_change("inference_runs");
    if let Err(why) = begin(orch, &run, &choice, &detected, project, source).await {
        finish(&orch.db.local, run.id, "failed", Some(&why)).await?;
        orch.notifier.emit_change("inference_runs");
        return Err(format!(
            "run {} of {model} on {pool_key} failed: {why}",
            run.id
        ));
    }
    orch.notifier.emit_change("inference_runs");
    let run = get_run(&orch.db.local, run.id)
        .await?
        .ok_or_else(|| format!("run {} is gone", run.id))?;
    view(orch, run).await
}

async fn begin(
    orch: &Orchestrator,
    run: &RunRow,
    choice: &RunChoice,
    pool: &crate::fleet::pools::Pool,
    project: Option<&str>,
    source: Option<&str>,
) -> Result<(), String> {
    match choice {
        RunChoice::Load { profile } => request(orch, run, profile).await,
        RunChoice::Materialize { profile } => {
            materialize(orch, profile, pool).await?;
            request(orch, run, profile).await
        }
        RunChoice::Generate => {
            let project = project.ok_or("no project to file the generation in")?;
            // The generation is bound to this run in the transaction that
            // records it, before its agent can start.
            generate::launch(
                orch,
                project,
                &run.model,
                run.pool.as_str(),
                None,
                Some(run.id),
                source,
            )
            .await
            .map(drop)
        }
    }
}

/// Cancel run `id` for `by`: its generation's agent is stopped and the
/// generation ends cancelled, a request still waiting is cancelled, and the
/// run ends `cancelled`. A request already answered ready has nothing left to
/// cancel: what it loaded stays under placement's ordinary rules, as any
/// load's does, and unloading it is its own act.
pub async fn cancel(orch: &Orchestrator, id: i64, by: &str) -> Result<String, String> {
    let db = &orch.db.local;
    let run = get_run(db, id)
        .await?
        .ok_or_else(|| format!("there is no run {id}"))?;
    if let Some(outcome) = &run.outcome {
        return Err(format!("run {id} already ended {outcome}"));
    }
    let facts = facts(orch, &run).await?;
    if let Some(generation) = facts.generation.as_ref().filter(|g| g.is_open()) {
        if let Err(error) = generate::cancel(orch, &generation.id).await {
            log::warn!("inference: cancelling run {id}'s generation failed: {error}");
        }
    }
    if let Some((request, _)) = facts
        .request
        .as_ref()
        .filter(|(request, _)| matches!(request.state, RequestState::Waiting))
    {
        if let Err(error) = models::cancel(orch, request.id, by).await {
            log::warn!("inference: cancelling run {id}'s request failed: {error}");
        }
    }
    finish(db, id, "cancelled", Some(&format!("cancelled by {by}"))).await?;
    orch.notifier.emit_change("inference_runs");
    Ok(format!(
        "Cancelled run {id} of {} on {}",
        run.model, run.pool
    ))
}

/// Held while a run's ordinary request is looked for and, if there is none,
/// made: start, the watch, settlement and boot all reconcile runs, and two of
/// them finding no request must not both make one.
static REQUESTING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Ask for `profile` on the run's pool, as an ordinary load does, and bind
/// the request; a waiting or ready request already made for the run (by an
/// earlier call, or a verification's handover) is the one bound instead.
async fn request(orch: &Orchestrator, run: &RunRow, profile: &str) -> Result<(), String> {
    ensure_request(&orch.db.local, run, profile, || async {
        models::request_profile(
            orch,
            &run.model,
            Some(profile),
            &requester(run.id),
            &PoolKey::from(run.pool.as_str()),
        )
        .await
        .map(|handle| (handle.id, handle.deployment.to_string()))
    })
    .await
}

/// [`request`], with `make` asking placement for the request.
async fn ensure_request<F, Fut>(
    db: &LocalDb,
    run: &RunRow,
    profile: &str,
    make: F,
) -> Result<(), String>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<(i64, String), String>>,
{
    let _held = REQUESTING.lock().await;
    let mine = requester(run.id);
    let existing = models::store::load_requests(db)
        .await?
        .into_iter()
        .filter(|request| {
            request.requester == mine
                && matches!(
                    request.state,
                    RequestState::Waiting | RequestState::Ready { .. }
                )
        })
        .max_by_key(|request| request.id);
    let (id, deployment) = match existing {
        Some(request) => (request.id, request.deployment.to_string()),
        None => make().await?,
    };
    bind(
        db,
        run.id,
        Binding {
            profile: Some(profile.to_string()),
            deployment: Some(deployment),
            request: Some(id),
            ..Binding::default()
        },
    )
    .await
}

/// Write verified `profile`'s ordinary deployment on `pool`, unless an
/// identical one is recorded; a different deployment under that id is
/// refused, never overwritten.
async fn materialize(
    orch: &Orchestrator,
    profile: &str,
    pool: &crate::fleet::pools::Pool,
) -> Result<(), String> {
    let db = &orch.db.local;
    let held = INVENTORY.lock().await;
    let inventory = load_inventory(db).await?;
    let record = inventory
        .profiles
        .get(&InferenceProfileId::from(profile))
        .ok_or_else(|| format!("profile {profile} is gone"))?;
    let deployment = deployment_on(record, ordinary_deployment_id(&record.id, &pool.key), pool)?;
    if let Some(conflict) = identity_conflict(&inventory, &deployment) {
        return Err(conflict);
    }
    if inventory.deployments.contains_key(&deployment.id) {
        return Ok(());
    }
    let mut records = cairn_inference::Inventory::default();
    records.insert_deployment(deployment);
    write_inventory_held(
        db,
        &Authoring::Patch {
            upsert: Some(records.to_yaml()),
            remove: Removals::default(),
        },
        &held,
    )
    .await?;
    drop(held);
    super::inference_catalog::invalidate(orch);
    Ok(())
}

// ---------------------------------------------------------------------------
// Moving runs on
// ---------------------------------------------------------------------------

/// Whether verification `id` still pins its deployment: its pass is being
/// handed over, and the run waits for that rather than asking again.
async fn handing_over(db: &LocalDb, verification: &str) -> Result<bool, String> {
    let holder = format!("verify:{verification}");
    Ok(load_pins(db)
        .await?
        .values()
        .any(|stored| stored.pin.holder == holder))
}

/// Move one unfinished run on from what its linked rows say now. Answers
/// whether it changed anything.
async fn reconcile_run(orch: &Orchestrator, run: &RunRow) -> Result<bool, String> {
    if run.outcome.is_some() {
        return Ok(false);
    }
    let db = &orch.db.local;
    let facts = facts(orch, run).await?;
    if let Some((request, _)) = &facts.request {
        let mut changed = false;
        if run.request_id != Some(request.id) {
            bind(
                db,
                run.id,
                Binding {
                    deployment: Some(request.deployment.to_string()),
                    request: Some(request.id),
                    ..Binding::default()
                },
            )
            .await?;
            changed = true;
        }
        return Ok(match (project(run, &facts).0, &request.state) {
            (RunStage::Ready, _) => finish(db, run.id, "ready", None).await?,
            (RunStage::Cancelled, _) => {
                finish(
                    db,
                    run.id,
                    "cancelled",
                    Some("its load request was cancelled"),
                )
                .await?
            }
            (_, RequestState::Failed { reason, .. }) => {
                finish(db, run.id, "failed", Some(reason)).await?
            }
            _ => changed,
        });
    }
    let Some(generation) = &facts.generation else {
        // A run that never chose (its start was interrupted) is ended once it
        // is clearly not still starting.
        if now_ms() - run.created_at > 120_000 {
            return finish(
                db,
                run.id,
                "failed",
                Some("it was interrupted before it chose how to load"),
            )
            .await;
        }
        return Ok(false);
    };
    if generation.state == VERIFIED {
        if let Some(verification) = &run.verification_id {
            if handing_over(db, verification).await? {
                return Ok(false);
            }
        }
        let Some(profile) = generation.draft_profile.clone() else {
            return finish(
                db,
                run.id,
                "failed",
                Some(&format!(
                    "generation {} verified no profile it kept",
                    generation.id
                )),
            )
            .await;
        };
        // The handover did not record a request (a crash, or placement would
        // not lease it): ask for the verified profile as any load does.
        if let Err(why) = request(orch, run, &profile).await {
            return finish(db, run.id, "failed", Some(&why)).await;
        }
        return Ok(true);
    }
    if !generation.is_open() && generation.state != STARTING {
        let outcome = if generation.state == generate::CANCELLED {
            "cancelled"
        } else {
            "failed"
        };
        return finish(db, run.id, outcome, Some(&why_ended(generation))).await;
    }
    Ok(false)
}

/// Move every unfinished run on.
pub async fn reconcile(orch: &Orchestrator) -> Result<(), String> {
    let mut changed = false;
    let mut failures = Vec::new();
    for run in unfinished(&orch.db.local).await? {
        match reconcile_run(orch, &run).await {
            Ok(moved) => changed |= moved,
            Err(error) => failures.push(format!("run {}: {error}", run.id)),
        }
    }
    if changed {
        orch.notifier.emit_change("inference_runs");
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures.join("; "))
    }
}

/// [`reconcile`] in the background, from a path that must not wait on it.
pub(crate) fn spawn_reconcile(orch: &Orchestrator) {
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        if let Err(error) = reconcile(&orch).await {
            log::warn!("inference: reconciling runs failed: {error}");
        }
    });
}

const WATCH_MS: u64 = 5_000;

/// While any run is unfinished, reconcile on a short interval: a request
/// turning ready under placement has no hook of its own.
pub fn spawn_watch(orch: Orchestrator) {
    cairn_common::task::spawn(async move {
        loop {
            tokio::time::sleep(std::time::Duration::from_millis(WATCH_MS)).await;
            match unfinished(&orch.db.local).await {
                Ok(runs) if runs.is_empty() => continue,
                Ok(_) => {}
                Err(error) => {
                    log::warn!("inference: reading unfinished runs failed: {error}");
                    continue;
                }
            }
            if let Err(error) = reconcile(&orch).await {
                log::warn!("inference: reconciling runs failed: {error}");
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::orchestrator::inference_generate::RUNNING;

    fn run() -> RunRow {
        RunRow {
            id: 1,
            model: "org/Model".into(),
            pool: "box".into(),
            project_id: Some("p".into()),
            requested_by: "operator".into(),
            generation_id: Some("g".into()),
            profile_id: None,
            deployment_id: None,
            request_id: None,
            verification_id: None,
            outcome: None,
            reason: None,
            created_at: 0,
            updated_at: 0,
            finished_at: None,
            source: None,
        }
    }

    fn generation(state: &str) -> GenerationRow {
        GenerationRow {
            id: "g".into(),
            project_id: "p".into(),
            issue_id: Some("i".into()),
            job_id: "job".into(),
            mode: "agent".into(),
            execution_id: Some("e".into()),
            attempts: 1,
            draft_revision: 1,
            draft_digest: None,
            profile_artifact_id: None,
            profile_revision: None,
            profile_surface_digest: None,
            profile_verification_id: None,
            profile_confirmed_at: None,
            verification_id: None,
            cleanup_pending: false,
            node_uri: "cairn://p/x/1/1/profiler".into(),
            model: "org/Model".into(),
            pool: "box".into(),
            state: state.into(),
            draft_profile: Some("d".into()),
            draft_written_at: None,
            hardware: BTreeMap::new(),
            outcome: None,
            started_at: 0,
            finished_at: None,
        }
    }

    fn verification(outcome: &str, stage: &str) -> VerificationRow {
        VerificationRow {
            id: "v".into(),
            profile: "d".into(),
            profile_digest: String::new(),
            pool: "box".into(),
            deployment: "d-box".into(),
            machines: vec!["box".into()],
            requested_by: "agent".into(),
            started_at: 0,
            finished_at: None,
            outcome: outcome.into(),
            stage: stage.into(),
            reason: None,
            load_ms: None,
            footprint: None,
            footprint_source: None,
            timing: None,
            context_tokens: None,
            endpoint_max_tokens: None,
            kv_tokens: None,
            ttft_ms: None,
            decode_tps: None,
            prefill_tps: None,
            embed_tps: None,
            decide_ms: None,
            engine_version: None,
            generation_id: Some("g".into()),
            run_id: Some(1),
            created_deployment: true,
        }
    }

    fn request(state: RequestState) -> Request {
        Request {
            id: 4,
            pool: "box".into(),
            deployment: "d-box".into(),
            model: "org/Model".into(),
            requester: requester(1),
            at: 0,
            state,
        }
    }

    fn pending(id: &str) -> Pending {
        Pending {
            id: id.into(),
            segment: "q-1".into(),
        }
    }

    fn stage(run: &RunRow, facts: Facts) -> RunStage {
        project(run, &facts).0
    }

    #[test]
    fn every_stage_is_read_from_the_rows_a_run_links() {
        let open = || Some(generation(RUNNING));
        let healthy = Some(Phase::Healthy {
            since_ms: 1,
            load_ms: Some(1),
        });
        let starting = Some(Phase::Starting {
            since_ms: 1,
            requested_ms: 1,
        });
        let mut bare = run();
        bare.generation_id = None;
        assert_eq!(stage(&bare, Facts::default()), RunStage::Choosing);
        assert_eq!(
            stage(
                &run(),
                Facts {
                    generation: open(),
                    ..Facts::default()
                }
            ),
            RunStage::Choosing
        );
        assert_eq!(
            stage(
                &run(),
                Facts {
                    generation: open(),
                    pending: vec![pending("other")],
                    ..Facts::default()
                }
            ),
            RunStage::Question
        );
        // A pass of an open generation's draft waits on its agent's profile,
        // then on the operator's confirmation of it; never on a load.
        assert_eq!(
            stage(
                &run(),
                Facts {
                    generation: open(),
                    verification: Some(verification("passed", "done")),
                    ..Facts::default()
                }
            ),
            RunStage::Checking
        );
        let mut shown = generation(RUNNING);
        shown.profile_artifact_id = Some("artifact".into());
        shown.profile_revision = Some(1);
        shown.profile_verification_id = Some("v".into());
        assert_eq!(
            stage(
                &run(),
                Facts {
                    generation: Some(shown.clone()),
                    verification: Some(verification("passed", "done")),
                    ..Facts::default()
                }
            ),
            RunStage::Confirm {
                job_id: "job".into()
            }
        );
        shown.draft_revision = 2;
        assert_eq!(
            stage(
                &run(),
                Facts {
                    generation: Some(shown),
                    verification: Some(verification("passed", "done")),
                    ..Facts::default()
                }
            ),
            RunStage::Checking,
            "a profile of an earlier revision is not the one to confirm"
        );
        assert_eq!(
            stage(
                &run(),
                Facts {
                    generation: open(),
                    verification: Some(verification("running", "start")),
                    phase: starting.clone(),
                    ..Facts::default()
                }
            ),
            RunStage::Loading,
            "a start its head has said nothing about is loading: no download is made up"
        );
        for checking in ["health", "benchmark"] {
            assert_eq!(
                stage(
                    &run(),
                    Facts {
                        generation: open(),
                        verification: Some(verification("running", checking)),
                        phase: healthy.clone(),
                        ..Facts::default()
                    }
                ),
                RunStage::Checking
            );
        }
        // A pass alone is not ready: the ordinary request is.
        assert_eq!(
            stage(
                &run(),
                Facts {
                    generation: Some(generation(VERIFIED)),
                    verification: Some(verification("passed", "done")),
                    phase: healthy.clone(),
                    ..Facts::default()
                }
            ),
            RunStage::Loading
        );
        assert_eq!(
            stage(
                &run(),
                Facts {
                    generation: Some(generation(VERIFIED)),
                    request: Some((request(RequestState::Waiting), None)),
                    phase: starting.clone(),
                    ..Facts::default()
                }
            ),
            RunStage::Loading
        );
        assert_eq!(
            stage(
                &run(),
                Facts {
                    request: Some((request(RequestState::Ready { at: 1 }), None)),
                    phase: starting,
                    ..Facts::default()
                }
            ),
            RunStage::Loading,
            "ready needs the deployment healthy too"
        );
        assert_eq!(
            stage(
                &run(),
                Facts {
                    request: Some((request(RequestState::Ready { at: 1 }), None)),
                    phase: healthy,
                    ..Facts::default()
                }
            ),
            RunStage::Ready
        );
        assert_eq!(
            stage(
                &run(),
                Facts {
                    request: Some((
                        request(RequestState::Failed {
                            at: 1,
                            reason: "no room".into()
                        }),
                        None
                    )),
                    ..Facts::default()
                }
            ),
            RunStage::failed("no room")
        );
        assert_eq!(
            stage(
                &run(),
                Facts {
                    request: Some((
                        request(RequestState::Failed {
                            at: 1,
                            reason: "the load failed\nTraceback\n  ...\nValueError: Unsupported model type: inkling2\n".into()
                        }),
                        None
                    )),
                    ..Facts::default()
                }
            ),
            RunStage::Failed {
                reason: "the load failed".into(),
                engine_error: Some("ValueError: Unsupported model type: inkling2".into()),
                retrying: None,
            },
            "a failed load says what broke and the engine's last error line"
        );
        assert_eq!(
            stage(
                &run(),
                Facts {
                    request: Some((request(RequestState::Cancelled { at: 1 }), None)),
                    ..Facts::default()
                }
            ),
            RunStage::Cancelled,
            "a cancelled request is not a failure"
        );
        let mut exhausted = generation("exhausted");
        exhausted.outcome = Some(serde_json::json!({"why": "its third candidate failed"}));
        assert_eq!(
            stage(
                &run(),
                Facts {
                    generation: Some(exhausted),
                    ..Facts::default()
                }
            ),
            RunStage::failed("generation g ended exhausted: its third candidate failed")
        );
        assert_eq!(
            stage(
                &run(),
                Facts {
                    generation: Some(generation(
                        crate::orchestrator::inference_generate::CANCELLED
                    )),
                    ..Facts::default()
                }
            ),
            RunStage::Cancelled
        );
        let mut ended = run();
        ended.outcome = Some("ready".into());
        assert_eq!(stage(&ended, Facts::default()), RunStage::Ready);
        ended.outcome = Some("cancelled".into());
        assert_eq!(
            stage(&ended, Facts::default()),
            RunStage::Cancelled,
            "a cancelled run is dropped by the page, never shown as failed"
        );
    }

    #[test]
    fn a_failed_attempt_shows_while_its_generation_tries_again_unless_the_operator_is_asked() {
        let mut failed = verification("failed", "start");
        failed.started_at = 10;
        failed.reason = Some(
            "oMLX exited while loading\nTraceback (most recent call last):\nValueError: Unsupported model type: inkling2\n"
                .into(),
        );
        let mut open = generation(RUNNING);
        open.attempts = 1;
        open.draft_written_at = Some(5);
        let facts = |open: &GenerationRow| Facts {
            generation: Some(open.clone()),
            verification: Some(failed.clone()),
            draft_engine: Some("oMLX".into()),
            ..Facts::default()
        };
        assert_eq!(
            stage(&run(), facts(&open)),
            RunStage::Failed {
                reason: "It failed while loading".into(),
                engine_error: Some("ValueError: Unsupported model type: inkling2".into()),
                retrying: Some(Retrying {
                    attempt: 2,
                    of: 3,
                    engine: None,
                }),
            },
            "the failed draft is no engine Cairn is trying instead"
        );
        open.draft_written_at = Some(20);
        let mut newer = facts(&open);
        newer.draft_engine = Some("llama.cpp".into());
        assert!(
            matches!(
                stage(&run(), newer),
                RunStage::Failed { retrying: Some(Retrying { engine: Some(engine), .. }), .. }
                    if engine == "llama.cpp"
            ),
            "a newer draft names what Cairn is trying instead"
        );
        let mut asked = facts(&open);
        asked.pending = vec![pending("question")];
        assert_eq!(
            stage(&run(), asked),
            RunStage::Question,
            "a question the operator can act on wins over the failure"
        );
        open.attempts = 3;
        assert!(
            matches!(
                stage(&run(), facts(&open)),
                RunStage::Failed { retrying: None, .. }
            ),
            "no candidates left: nothing is being retried"
        );
    }

    #[test]
    fn a_starting_deployment_downloads_while_its_head_fetches_weights_then_loads() {
        let starting = Some(Phase::Starting {
            since_ms: 1,
            requested_ms: 1,
        });
        let arms = || {
            [
                (
                    "a ready request whose deployment is not healthy",
                    Facts {
                        request: Some((request(RequestState::Ready { at: 1 }), None)),
                        phase: starting.clone(),
                        ..Facts::default()
                    },
                ),
                (
                    "a waiting request whose deployment is starting",
                    Facts {
                        generation: Some(generation(VERIFIED)),
                        request: Some((request(RequestState::Waiting), None)),
                        phase: starting.clone(),
                        ..Facts::default()
                    },
                ),
                (
                    "a verification starting its deployment",
                    Facts {
                        generation: Some(generation(RUNNING)),
                        verification: Some(verification("running", "start")),
                        phase: starting.clone(),
                        ..Facts::default()
                    },
                ),
            ]
        };
        let gib = 1 << 30;
        for (arm, facts) in arms() {
            let counted = Facts {
                step: Some(StartStep::Weights),
                download: Some(DownloadProgress {
                    bytes: 9 * gib,
                    total: Some(17 * gib),
                }),
                ..facts.clone()
            };
            let (said, detail) = project(&run(), &counted);
            assert_eq!(
                said,
                RunStage::Downloading {
                    bytes: Some(9 * gib),
                    total: Some(17 * gib),
                },
                "{arm}: the head's counts"
            );
            assert!(
                detail.is_some_and(|detail| detail.starts_with(FETCHING)),
                "{arm}: it says what it waits on"
            );

            let unsized_file = Facts {
                step: Some(StartStep::Weights),
                download: Some(DownloadProgress {
                    bytes: 9 * gib,
                    total: None,
                }),
                ..facts.clone()
            };
            assert_eq!(
                stage(&run(), unsized_file),
                RunStage::Downloading {
                    bytes: Some(9 * gib),
                    total: None,
                },
                "{arm}: a file that pins no size leaves the total unknown"
            );

            let uncounted = Facts {
                step: Some(StartStep::Weights),
                ..facts.clone()
            };
            assert_eq!(
                stage(&run(), uncounted),
                RunStage::Downloading {
                    bytes: None,
                    total: None,
                },
                "{arm}: counts the head has not reported stay unknown"
            );

            let loading = Facts {
                step: Some(StartStep::EngineLoad),
                download: Some(DownloadProgress {
                    bytes: 17 * gib,
                    total: Some(17 * gib),
                }),
                ..facts.clone()
            };
            assert_eq!(
                stage(&run(), loading),
                RunStage::Loading,
                "{arm}: the engine loading is loading"
            );
            assert_eq!(
                stage(&run(), facts),
                RunStage::Loading,
                "{arm}: a head that said nothing is not guessed to be downloading"
            );
        }
    }

    #[test]
    fn downloading_says_its_counts_are_unknown_rather_than_guessing_them() {
        let json = serde_json::to_value(RunStage::Downloading {
            bytes: None,
            total: None,
        })
        .unwrap();
        assert_eq!(
            json,
            serde_json::json!({"kind": "downloading", "bytes": null, "total": null})
        );
        assert_eq!(
            serde_json::to_value(RunStage::failed("x")).unwrap(),
            serde_json::json!({"kind": "failed", "reason": "x"})
        );
        assert_eq!(
            serde_json::to_value(RunStage::Failed {
                reason: "x".into(),
                engine_error: Some("y".into()),
                retrying: Some(Retrying {
                    attempt: 2,
                    of: 3,
                    engine: Some("llama.cpp".into()),
                }),
            })
            .unwrap(),
            serde_json::json!({"kind": "failed", "reason": "x", "engineError": "y",
                "retrying": {"attempt": 2, "of": 3, "engine": "llama.cpp"}})
        );
        assert_eq!(
            serde_json::to_value(RunStage::Cancelled).unwrap(),
            serde_json::json!({"kind": "cancelled"})
        );
    }

    #[tokio::test]
    async fn a_repeated_or_concurrent_start_returns_the_one_unfinished_run() {
        let db = crate::storage::migrated_test_db("inference-run-claim").await;
        let (a, b) = tokio::join!(
            claim(&db, "org/Model", "box", Some("p"), "operator", 1, None),
            claim(&db, "org/Model", "box", Some("p"), "operator", 1, None),
        );
        let (a, b) = (a.unwrap(), b.unwrap());
        assert_eq!(a.0.id, b.0.id);
        assert_eq!(
            [a.1, b.1].iter().filter(|created| **created).count(),
            1,
            "exactly one start records the run"
        );
        let (again, created) = claim(&db, "org/Model", "box", None, "agent", 2, None)
            .await
            .unwrap();
        assert_eq!((again.id, created), (a.0.id, false));
        // Another pool is another run.
        let (other, created) = claim(&db, "org/Model", "halo", None, "agent", 2, None)
            .await
            .unwrap();
        assert!(created && other.id != a.0.id);
        // Once it ended, a start records a new run, and the old one stays readable.
        assert!(finish(&db, a.0.id, "ready", None).await.unwrap());
        assert!(!finish(&db, a.0.id, "failed", Some("late")).await.unwrap());
        let (next, created) = claim(&db, "org/Model", "box", None, "operator", 3, None)
            .await
            .unwrap();
        assert!(created && next.id != a.0.id);
        let ended = get_run(&db, a.0.id).await.unwrap().unwrap();
        assert_eq!(ended.outcome.as_deref(), Some("ready"));
        // The build a run starts with is kept for its retry.
        let (built, _) = claim(
            &db,
            "org/Model",
            "halo2",
            None,
            "operator",
            4,
            Some("someone/Model-GGUF"),
        )
        .await
        .unwrap();
        assert_eq!(
            get_run(&db, built.id)
                .await
                .unwrap()
                .unwrap()
                .source
                .as_deref(),
            Some("someone/Model-GGUF")
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn cancel_ends_a_choosing_waiting_or_ready_run_cancelled() {
        let orch = crate::resources::references::test_orchestrator(
            crate::storage::migrated_test_db("inference-run-cancel").await,
        );
        let db = &orch.db.local;
        let request_for = |run: i64, pool: &'static str| async move {
            models::store::insert_request(
                db,
                &PoolKey::from(pool),
                &DeploymentId::from("d"),
                "org/Model",
                &requester(run),
                1,
            )
            .await
            .unwrap()
        };
        let state_of = |id: i64| async move {
            models::store::load_requests(db)
                .await
                .unwrap()
                .into_iter()
                .find(|request| request.id == id)
                .unwrap()
                .state
        };

        // Choosing: nothing bound yet.
        let (choosing, _) = claim(db, "org/Model", "box", None, "operator", now_ms(), None)
            .await
            .unwrap();
        cancel(&orch, choosing.id, "operator").await.unwrap();
        let ended = get_run(db, choosing.id).await.unwrap().unwrap();
        assert_eq!(ended.outcome.as_deref(), Some("cancelled"));
        assert_eq!(view(&orch, ended).await.unwrap().stage, RunStage::Cancelled);
        assert!(cancel(&orch, choosing.id, "operator")
            .await
            .unwrap_err()
            .contains("already ended"));

        // Waiting on placement: its request is cancelled with it.
        let (waiting, _) = claim(db, "org/Model", "halo", None, "operator", now_ms(), None)
            .await
            .unwrap();
        let request = request_for(waiting.id, "halo").await;
        cancel(&orch, waiting.id, "operator").await.unwrap();
        assert!(matches!(
            state_of(request).await,
            RequestState::Cancelled { .. }
        ));
        let ended = get_run(db, waiting.id).await.unwrap().unwrap();
        assert_eq!(view(&orch, ended).await.unwrap().stage, RunStage::Cancelled);

        // Ready: the answered request has nothing left to cancel.
        let (ready, _) = claim(db, "org/Model", "box", None, "operator", now_ms(), None)
            .await
            .unwrap();
        let request = request_for(ready.id, "box").await;
        models::store::settle(db, &[(request, RequestState::Ready { at: 2 })])
            .await
            .unwrap();
        cancel(&orch, ready.id, "operator").await.unwrap();
        assert!(matches!(
            state_of(request).await,
            RequestState::Ready { .. }
        ));
        let ended = get_run(db, ready.id).await.unwrap().unwrap();
        assert_eq!(ended.outcome.as_deref(), Some("cancelled"));
        assert_eq!(view(&orch, ended).await.unwrap().stage, RunStage::Cancelled);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn reconcilers_racing_for_a_runs_request_make_exactly_one() {
        let db = crate::storage::migrated_test_db("inference-run-one-request").await;
        let (run, _) = claim(&db, "org/Model", "box", None, "operator", 1, None)
            .await
            .unwrap();
        let made = std::sync::atomic::AtomicUsize::new(0);
        let make = || async {
            made.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            // Placement takes its time, as a real request's pass does.
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            let id = models::store::insert_request(
                &db,
                &PoolKey::from("box"),
                &DeploymentId::from("d-box"),
                "org/Model",
                &requester(run.id),
                1,
            )
            .await?;
            Ok((id, "d-box".to_string()))
        };
        let results =
            futures_util::future::join_all((0..4).map(|_| ensure_request(&db, &run, "d", make)))
                .await;
        assert!(results.iter().all(Result::is_ok), "{results:?}");
        assert_eq!(made.load(std::sync::atomic::Ordering::SeqCst), 1);
        let requests = models::store::load_requests(&db).await.unwrap();
        assert_eq!(requests.len(), 1, "{requests:?}");
        let bound = get_run(&db, run.id).await.unwrap().unwrap();
        assert_eq!(bound.request_id, Some(requests[0].id));
    }
}
