use std::collections::HashMap;
use std::sync::Arc;

use cairn_platform::stack::BoxFuture;

use super::candidates::{prepare, retirement_detail, without_retired, Merge};
use super::digest::MergeDigest;
use super::events::KIND_ISSUE;
use super::events::{
    due_events, mark_attempt_failed, mark_skipped, owed_projects, refusal_counts,
    requeue_unanswerable_events, PendingEvent, RefusalCounts,
};
use super::judge::{self, Sign};
use super::vectors::{tenet_embed_text, tenet_vectors_for, vector_db};
use super::{
    stable_id, CONFIDENCE_FLOOR, DIGEST_WAIT_SECS, EMBED_CHUNK, RETIRE_FLOOR, SWEEP_INTERVAL,
};
use crate::embeddings::{Corpus, Embed, EmbedFailure, Embedded, Lane, Purpose, VectorKey};
use crate::models::decision::{Decision, DecisionNode, MeasuredBy};
use crate::orchestrator::{DecisionFailure, Orchestrator};
use crate::tenets::{TenetFilter, TenetStatus, TenetView};
use cairn_core_base::services::EventEmitter;
use cairn_core_base::storage::{LocalDb, RowExt};

const DRAIN_BATCH: usize = 20;

pub const REFUSAL_WINDOW_SECS: i64 = 6 * 3600;
pub const REFUSAL_MIN: i64 = 3;
pub const REFUSAL_RATE: f64 = 0.1;
pub const REFUSAL_REPEAT_SECS: i64 = 3600;

pub trait EvidenceDeps: Send + Sync {
    fn this_device(&self) -> String;
    fn now(&self) -> i64;
    fn dbs<'a>(&'a self) -> BoxFuture<'a, Vec<Arc<LocalDb>>>;
    fn embed<'a>(
        &'a self,
        purpose: Purpose,
        texts: Vec<String>,
    ) -> BoxFuture<'a, Result<Embedded, EmbedFailure>>;
    fn embed_at<'a>(
        &'a self,
        generation: u64,
        purpose: Purpose,
        texts: Vec<String>,
    ) -> BoxFuture<'a, Result<Embedded, EmbedFailure>> {
        Box::pin(async move {
            let _ = generation;
            self.embed(purpose, texts).await
        })
    }
    fn embedding_generation(&self) -> u64 {
        0
    }
    fn guard_embeddings<'a>(
        &'a self,
        generation: u64,
    ) -> BoxFuture<'a, Result<Option<tokio::sync::OwnedMutexGuard<()>>, EmbedFailure>> {
        Box::pin(async move {
            let _ = generation;
            Ok(None)
        })
    }
    fn vector_key(&self) -> Option<VectorKey>;
    fn judge<'a>(
        &'a self,
        project_id: &'a str,
        decision: &'a DecisionNode,
        input: &'a str,
    ) -> BoxFuture<'a, Result<Decision, DecisionFailure>>;
    fn decision_inputs<'a>(&'a self, project_id: &'a str) -> BoxFuture<'a, Result<String, String>>;
    fn merge_digest<'a>(
        &'a self,
        project_id: &'a str,
        commit: &'a str,
        anchors: &'a std::collections::HashSet<String>,
    ) -> BoxFuture<'a, Result<Option<MergeDigest>, String>>;
    fn nudge(&self, job_id: &str);
    fn emitter(&self) -> &dyn EventEmitter;
}

struct OrchestratorDeps {
    orch: Orchestrator,
    embedder: Arc<dyn Embed>,
    device: String,
}

impl EvidenceDeps for OrchestratorDeps {
    fn this_device(&self) -> String {
        self.device.clone()
    }

    fn now(&self) -> i64 {
        self.orch.services.clock.now()
    }

    fn dbs<'a>(&'a self) -> BoxFuture<'a, Vec<Arc<LocalDb>>> {
        Box::pin(async move { self.orch.db.all_dbs().await })
    }

    fn embed<'a>(
        &'a self,
        purpose: Purpose,
        texts: Vec<String>,
    ) -> BoxFuture<'a, Result<Embedded, EmbedFailure>> {
        Box::pin(async move {
            self.embedder
                .embed(Lane::Background, Corpus::Resources, purpose, texts)
                .await
        })
    }

    fn embed_at<'a>(
        &'a self,
        generation: u64,
        purpose: Purpose,
        texts: Vec<String>,
    ) -> BoxFuture<'a, Result<Embedded, EmbedFailure>> {
        Box::pin(async move {
            self.embedder
                .embed_at(
                    generation,
                    Lane::Background,
                    Corpus::Resources,
                    purpose,
                    texts,
                )
                .await
        })
    }

    fn embedding_generation(&self) -> u64 {
        self.embedder.generation()
    }

    fn guard_embeddings<'a>(
        &'a self,
        generation: u64,
    ) -> BoxFuture<'a, Result<Option<tokio::sync::OwnedMutexGuard<()>>, EmbedFailure>> {
        Box::pin(async move { self.embedder.guard_generation(generation).await })
    }

    fn vector_key(&self) -> Option<VectorKey> {
        self.embedder.active(Corpus::Resources)
    }

    fn judge<'a>(
        &'a self,
        project_id: &'a str,
        decision: &'a DecisionNode,
        input: &'a str,
    ) -> BoxFuture<'a, Result<Decision, DecisionFailure>> {
        Box::pin(async move {
            self.orch
                .decide(Some(project_id), decision, input.to_string())
                .await
        })
    }

    fn decision_inputs<'a>(&'a self, project_id: &'a str) -> BoxFuture<'a, Result<String, String>> {
        Box::pin(async move {
            let orch = self.orch.clone();
            let project_id = project_id.to_string();
            tokio::task::spawn_blocking(move || orch.decision_inputs(Some(&project_id)))
                .await
                .map_err(|error| format!("the decision inputs read failed: {error}"))?
        })
    }

    fn merge_digest<'a>(
        &'a self,
        project_id: &'a str,
        commit: &'a str,
        anchors: &'a std::collections::HashSet<String>,
    ) -> BoxFuture<'a, Result<Option<MergeDigest>, String>> {
        Box::pin(async move {
            let store =
                crate::runs::branch::resolve_for_project_read(&self.orch, project_id, "main")
                    .await?;
            let objects = store.object_repository_path;
            let commit = commit.to_string();
            let anchors = anchors.clone();
            tokio::task::spawn_blocking(move || {
                super::digest::digest_at(&objects, &commit, &anchors)
            })
            .await
            .map_err(|error| format!("the merge digest read failed: {error}"))?
            .map(Some)
        })
    }

    fn nudge(&self, job_id: &str) {
        if let Err(error) = crate::messages::delivery::nudge_job_for_urgency(
            &self.orch,
            job_id,
            crate::messages::queued::DeliveryUrgency::Steer,
        ) {
            log::warn!("tenet contradiction for {job_id} is queued but the nudge failed: {error}");
        }
    }

    fn emitter(&self) -> &dyn EventEmitter {
        self.orch.services.emitter.as_ref()
    }
}

pub fn spawn(orch: Orchestrator) {
    let hint = orch.tenet_evidence_hint();
    cairn_common::task::spawn(async move {
        let anon = orch.anon_device_manager.clone();
        let device = match tokio::task::spawn_blocking(move || anon.device_id()).await {
            Ok(device) => device,
            Err(error) => {
                log::warn!("tenet evidence worker could not resolve this machine's id: {error}");
                return;
            }
        };
        let embedder = orch.embedder();
        let deps = OrchestratorDeps {
            orch,
            embedder,
            device,
        };
        requeue_unanswerable(&deps).await;
        let mut inputs = RefusalInputs::default();
        let mut refusals = RefusalWatch::default();
        let mut interval = tokio::time::interval(SWEEP_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = hint.notified() => {}
                _ = interval.tick() => {}
            }
            inputs.requeue_changed(&deps).await;
            drain_due(&deps).await;
            refusals.check(&deps).await;
            super::wake::recheck_contradictions(&deps).await;
        }
    });
}

#[derive(Debug, Clone, PartialEq)]
pub enum Processed {
    Skipped(&'static str),
    Unanswerable(String),
    Done(usize),
    Lost,
    Failed(String),
    Deferred(String),
}

pub async fn requeue_unanswerable(deps: &dyn EvidenceDeps) -> usize {
    let device = deps.this_device();
    let mut requeued = 0;
    for db in deps.dbs().await {
        match requeue_unanswerable_events(&db, &device, None).await {
            Ok(count) => requeued += count,
            Err(error) => {
                log::warn!("tenet evidence could not re-queue unanswerable events: {error}");
            }
        }
    }
    if requeued > 0 {
        log::info!("tenet evidence re-queued {requeued} event(s) skipped for want of a decision-capable model");
    }
    requeued
}

#[derive(Debug, Default)]
pub struct RefusalInputs {
    seen: HashMap<String, String>,
}

impl RefusalInputs {
    pub async fn requeue_changed(&mut self, deps: &dyn EvidenceDeps) -> usize {
        let device = deps.this_device();
        let mut owed = Vec::new();
        for db in deps.dbs().await {
            match owed_projects(&db, &device).await {
                Ok(projects) => owed.push((db, projects)),
                Err(error) => {
                    log::warn!("tenet evidence could not read the projects it owes: {error}");
                }
            }
        }
        let mut current: HashMap<String, String> = HashMap::new();
        for project in owed.iter().flat_map(|(_, projects)| projects) {
            if current.contains_key(project) {
                continue;
            }
            match deps.decision_inputs(project).await {
                Ok(inputs) => {
                    current.insert(project.clone(), inputs);
                }
                Err(error) => {
                    log::debug!(
                        "tenet evidence could not read {project}'s decision inputs: {error}"
                    );
                    if let Some(seen) = self.seen.get(project) {
                        current.insert(project.clone(), seen.clone());
                    }
                }
            }
        }
        let changed: Vec<String> = current
            .iter()
            .filter(|(project, inputs)| self.seen.get(*project).is_some_and(|seen| seen != *inputs))
            .map(|(project, _)| project.clone())
            .collect();
        let mut requeued = 0;
        for (db, projects) in &owed {
            for project in projects.iter().filter(|project| changed.contains(project)) {
                match requeue_unanswerable_events(db, &device, Some(project)).await {
                    Ok(count) => requeued += count,
                    Err(error) => {
                        log::warn!(
                            "tenet evidence could not re-queue {project}'s refused events: {error}"
                        );
                    }
                }
            }
        }
        if requeued > 0 {
            log::info!(
                "tenet evidence re-queued {requeued} refused event(s): the decision model or the model catalog changed"
            );
        }
        self.seen = current;
        requeued
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum RefusalSignal {
    Raised(RefusalCounts),
    Cleared,
}

#[derive(Debug, Default)]
pub struct RefusalWatch {
    raised: bool,
    warned_at: Option<i64>,
}

impl RefusalWatch {
    pub fn observe(&mut self, counts: RefusalCounts, now: i64) -> Option<RefusalSignal> {
        let over = counts.refused >= REFUSAL_MIN
            && counts.refused as f64 > REFUSAL_RATE * counts.judgeable as f64;
        if !over {
            self.warned_at = None;
            return std::mem::take(&mut self.raised).then_some(RefusalSignal::Cleared);
        }
        self.raised = true;
        if self
            .warned_at
            .is_some_and(|at| now - at < REFUSAL_REPEAT_SECS)
        {
            return None;
        }
        self.warned_at = Some(now);
        Some(RefusalSignal::Raised(counts))
    }

    pub async fn check(&mut self, deps: &dyn EvidenceDeps) -> Option<RefusalSignal> {
        let device = deps.this_device();
        let now = deps.now();
        let mut total = RefusalCounts::default();
        for db in deps.dbs().await {
            match refusal_counts(&db, &device, now - REFUSAL_WINDOW_SECS).await {
                Ok(counts) => {
                    total.refused += counts.refused;
                    total.judgeable += counts.judgeable;
                    total.latest = total.latest.or(counts.latest);
                }
                Err(error) => {
                    log::warn!("tenet evidence could not count its refusals: {error}");
                    return None;
                }
            }
        }
        let signal = self.observe(total, now);
        match &signal {
            Some(RefusalSignal::Raised(counts)) => log::warn!(
                "tenet evidence judge is dark: {} of {} judgeable event(s) in the last {} h were refused because nothing configured can answer the decision; they stay parked until the decision model or the catalog changes. Latest refusal: {}",
                counts.refused,
                counts.judgeable,
                REFUSAL_WINDOW_SECS / 3600,
                counts.latest.as_deref().unwrap_or("(none recorded)")
            ),
            Some(RefusalSignal::Cleared) => {
                log::info!("tenet evidence judge answers again: refusals are back under the alert rate");
            }
            None => {}
        }
        signal
    }
}

pub async fn drain_due(deps: &dyn EvidenceDeps) -> Vec<Processed> {
    let device = deps.this_device();
    let mut results = Vec::new();
    for db in deps.dbs().await {
        let events = match due_events(&db, &device, deps.now(), DRAIN_BATCH).await {
            Ok(events) => events,
            Err(error) => {
                log::warn!("tenet evidence sweep could not read due events: {error}");
                continue;
            }
        };
        for event in events {
            results.push(process(deps, &db, &event).await);
        }
    }
    results
}

pub async fn process(deps: &dyn EvidenceDeps, db: &LocalDb, event: &PendingEvent) -> Processed {
    let evaluation = evaluate(deps, db, event).await;
    let now = deps.now();
    let settled = match evaluation {
        Ok(Evaluation::Wait(reason)) => {
            log::debug!("tenet evidence for {} waits: {reason}", event.source_uri);
            return Processed::Deferred(reason);
        }
        Ok(Evaluation::Skip(reason)) => match mark_skipped(db, event, now, None).await {
            Ok(true) => Ok(Processed::Skipped(reason)),
            Ok(false) => Ok(Processed::Lost),
            Err(error) => Err(error.to_string()),
        },
        Ok(Evaluation::Unanswerable(refusal)) => {
            log::info!("tenet evidence for {} skipped: {refusal}", event.source_uri);
            match mark_skipped(db, event, now, Some(&refusal)).await {
                Ok(true) => Ok(Processed::Unanswerable(refusal)),
                Ok(false) => Ok(Processed::Lost),
                Err(error) => Err(error.to_string()),
            }
        }
        Ok(Evaluation::Judged { verdicts, model }) => store(db, event, &verdicts, &model, now)
            .await
            .map(|stored| match stored {
                Some(count) => Processed::Done(count),
                None => Processed::Lost,
            }),
        Err(Failure::Embedding(failure)) if failure.is_provider_outcome() => {
            log::debug!(
                "tenet evidence for {} waits for embedding: {failure}",
                event.source_uri
            );
            return Processed::Deferred(failure.to_string());
        }
        Err(failure) => Err(failure.to_string()),
    };
    match settled {
        Ok(processed) => {
            if matches!(processed, Processed::Done(count) if count > 0) {
                super::emit_evidence_changed(deps.emitter(), "insert");
            }
            processed
        }
        Err(error) => {
            log::warn!(
                "tenet evidence for {} failed (attempt {}): {error}",
                event.source_uri,
                event.attempts + 1
            );
            if let Err(mark) = mark_attempt_failed(db, event, now, &error).await {
                log::warn!("could not record the failed tenet evidence attempt: {mark}");
            }
            Processed::Failed(error)
        }
    }
}

enum Evaluation {
    Skip(&'static str),
    Wait(String),
    Unanswerable(String),
    Judged {
        verdicts: Vec<StoredVerdict>,
        model: String,
    },
}

#[derive(Clone)]
struct StoredVerdict {
    tenet_id: String,
    sign: Sign,
    probability: f64,
    measured_by: MeasuredBy,
    detail: Option<String>,
}

#[doc(hidden)]
pub enum Failure {
    Embedding(EmbedFailure),
    Other(String),
}

impl From<String> for Failure {
    fn from(error: String) -> Self {
        Self::Other(error)
    }
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Embedding(failure) => failure.fmt(f),
            Self::Other(error) => f.write_str(error),
        }
    }
}

pub(crate) enum MergeLookup {
    None,
    Wait(String),
    Found(Box<Merge>),
}

pub(crate) async fn merge_for(
    deps: &dyn EvidenceDeps,
    db: &LocalDb,
    event: &PendingEvent,
    anchors: &std::collections::HashSet<String>,
) -> Result<MergeLookup, String> {
    let Some(issue_id) = event
        .issue_id
        .as_deref()
        .filter(|_| event.source_kind == KIND_ISSUE)
    else {
        return Ok(MergeLookup::None);
    };
    let merged = db
        .query_all(
            "SELECT mr.merged_commit, mr.github_pr_url, mr.merged_at
             FROM merge_requests mr JOIN issues i ON i.id = mr.issue_id
             WHERE mr.issue_id = ?1 AND mr.status = 'merged' AND i.status = 'merged'
               AND (mr.issue_resolution_generation IS NULL
                    OR mr.issue_resolution_generation = i.resolution_generation)
             ORDER BY mr.merged_at DESC, mr.id DESC LIMIT 1",
            cairn_db::turso::params![issue_id],
            |row| Ok((row.opt_text(0)?, row.opt_text(1)?, row.opt_i64(2)?)),
        )
        .await
        .map_err(|error| format!("could not read the merge of {issue_id}: {error}"))?
        .pop();
    let Some((commit, pr_url, merged_at)) = merged else {
        return Ok(MergeLookup::None);
    };
    let waited = deps.now() - event.created_at;
    let unready = |reason: String| {
        if waited < DIGEST_WAIT_SECS {
            MergeLookup::Wait(reason)
        } else {
            log::info!(
                "tenet evidence for {} is judged on its prose: {reason}",
                event.source_uri
            );
            MergeLookup::None
        }
    };
    let Some(commit) = commit.filter(|commit| !commit.trim().is_empty()) else {
        return Ok(unready("the merged commit is not recorded yet".into()));
    };
    match deps.merge_digest(&event.project_id, &commit, anchors).await {
        Ok(Some(digest)) => Ok(MergeLookup::Found(Box::new(Merge {
            commit,
            pr_url,
            merged_at,
            digest,
        }))),
        Ok(None) => Ok(unready(format!("the store does not hold {commit}"))),
        Err(error) => Ok(unready(format!("the digest of {commit} failed: {error}"))),
    }
}

#[doc(hidden)]
pub async fn standing_retirements(
    db: &LocalDb,
    project_id: &str,
    as_of: Option<(i64, &str)>,
) -> Result<std::collections::HashSet<String>, String> {
    let ids = match as_of {
        None => {
            db.query_all(
                "SELECT DISTINCT tenet_id FROM tenet_evidence
                 WHERE project_id = ?1 AND sign = 'retires' AND dismissed_at IS NULL",
                cairn_db::turso::params![project_id],
                |row| row.text(0),
            )
            .await
        }
        Some((at, source)) => {
            db.query_all(
                "SELECT DISTINCT tenet_id FROM tenet_evidence
                 WHERE project_id = ?1 AND sign = 'retires' AND evaluated_at < ?2
                   AND source_uri <> ?3 AND (dismissed_at IS NULL OR dismissed_at >= ?2)",
                cairn_db::turso::params![project_id, at, source],
                |row| row.text(0),
            )
            .await
        }
    }
    .map_err(|error| format!("could not read the standing retirements: {error}"))?;
    Ok(ids.into_iter().collect())
}

async fn evaluate(
    deps: &dyn EvidenceDeps,
    db: &LocalDb,
    event: &PendingEvent,
) -> Result<Evaluation, Failure> {
    let approved = crate::tenets::list(
        db,
        &event.project_id,
        &TenetFilter {
            statuses: vec![TenetStatus::Approved],
            ..Default::default()
        },
    )
    .await?;
    let approved: Vec<TenetView> = approved
        .into_iter()
        .filter(|view| {
            view.row
                .answered_at
                .is_some_and(|at| at <= event.created_at)
        })
        .collect();
    let approved = without_retired(
        approved,
        &standing_retirements(db, &event.project_id, None).await?,
    );
    let Some(project_key) = approved.first().map(|view| view.project_key.clone()) else {
        return Ok(Evaluation::Skip("no approved tenets"));
    };
    let anchors = super::anchors::needles(&approved);
    let merge = match merge_for(deps, db, event, &anchors).await? {
        MergeLookup::None => None,
        MergeLookup::Wait(reason) => return Ok(Evaluation::Wait(reason)),
        MergeLookup::Found(merge) => Some(*merge),
    };
    let similarity = similarity(deps, db, &project_key, &approved, event, Store::Save).await?;
    let prepared = prepare(&event.text, &approved, &similarity, merge.as_ref());
    if prepared.candidates.is_empty() {
        return Ok(Evaluation::Skip("no tenet is near enough"));
    }

    let decision = match deps
        .judge(&event.project_id, &prepared.decision, &prepared.input)
        .await
    {
        Ok(decision) => decision,
        Err(DecisionFailure::Unanswerable(refusal)) => {
            return Ok(Evaluation::Unanswerable(refusal))
        }
        Err(DecisionFailure::Failed(error)) => return Err(Failure::Other(error)),
    };
    let verdicts = judge::parse(&decision, &prepared.views())
        .into_iter()
        .filter_map(|verdict| {
            let candidate = &prepared.candidates[verdict.candidate];
            let (floor, detail) = match (verdict.sign, merge.as_ref()) {
                (Sign::Neither, _) | (Sign::Retires, None) => return None,
                (Sign::Retires, Some(merge)) => (
                    RETIRE_FLOOR,
                    Some(retirement_detail(merge, candidate).to_string()),
                ),
                (Sign::Supports | Sign::Contradicts, _) => (CONFIDENCE_FLOOR, None),
            };
            let probability = verdict
                .probability
                .filter(|probability| *probability >= floor)?;
            Some(StoredVerdict {
                tenet_id: candidate.view.row.id.clone(),
                sign: verdict.sign,
                probability,
                measured_by: verdict.measured_by,
                detail,
            })
        })
        .collect();
    Ok(Evaluation::Judged {
        verdicts,
        model: decision.model,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum Store {
    Save,
    Discard,
}

#[doc(hidden)]
pub async fn similarity(
    deps: &dyn EvidenceDeps,
    db: &LocalDb,
    project_key: &str,
    approved: &[TenetView],
    event: &PendingEvent,
    store: Store,
) -> Result<HashMap<String, f32>, Failure> {
    let generation = deps.embedding_generation();
    let guard = deps
        .guard_embeddings(generation)
        .await
        .map_err(Failure::Embedding)?;
    let key = deps
        .vector_key()
        .ok_or(Failure::Embedding(EmbedFailure::Unconfigured))?;
    let vectors_db = vector_db(db);
    let mut vectors = tenet_vectors_for(vectors_db, project_key, &key, approved)
        .await
        .map_err(|error| format!("could not load tenet vectors: {error}"))?;
    drop(guard);
    let missing: Vec<&TenetView> = approved
        .iter()
        .filter(|view| !vectors.contains_key(&view.uri))
        .collect();
    for chunk in missing.chunks(EMBED_CHUNK) {
        let texts = chunk.iter().map(|view| tenet_embed_text(view)).collect();
        let embedded = deps
            .embed_at(generation, Purpose::Document, texts)
            .await
            .map_err(Failure::Embedding)?;
        let _guard = deps
            .guard_embeddings(generation)
            .await
            .map_err(Failure::Embedding)?;
        for (view, vector) in chunk.iter().zip(embedded.vectors) {
            if store == Store::Save {
                crate::embeddings::queries::upsert_resource_embedding_for_text_async(
                    vectors_db,
                    &view.uri,
                    &crate::embeddings::vector::to_bytes(&vector),
                    &embedded.model,
                    embedded.dims as i32,
                    &tenet_embed_text(view),
                )
                .await
                .map_err(|error| format!("could not save a tenet vector: {error}"))?;
            }
            vectors.insert(view.uri.clone(), vector);
        }
    }

    let query = deps
        .embed_at(generation, Purpose::Query, vec![event.text.clone()])
        .await
        .map_err(Failure::Embedding)?
        .vectors
        .pop()
        .unwrap_or_default();
    let _guard = deps
        .guard_embeddings(generation)
        .await
        .map_err(Failure::Embedding)?;
    let similarity: HashMap<String, f32> = approved
        .iter()
        .filter_map(|view| {
            let vector = vectors.get(&view.uri)?;
            (vector.len() == query.len()).then(|| {
                (
                    view.uri.clone(),
                    crate::embeddings::vector::cosine_similarity(vector, &query),
                )
            })
        })
        .collect();
    log::debug!(
        "tenet evidence for {}: best similarity {:?}",
        event.source_uri,
        similarity.values().copied().reduce(f32::max)
    );
    Ok(similarity)
}

pub async fn judgement(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    issue_id: &str,
    number: i64,
) -> Result<serde_json::Value, String> {
    let mut event = super::events::latest_issue_event(db, issue_id)
        .await
        .map_err(|error| format!("could not read the issue's evidence event: {error}"))?
        .ok_or_else(|| {
        "that issue has no tenet evidence event: it has not reached a terminal resolution since evidence began".to_string()
    })?;
    event.issue_id = Some(issue_id.to_string());
    let tenets = crate::tenets::list(
        db,
        project_id,
        &TenetFilter {
            statuses: vec![
                TenetStatus::Approved,
                TenetStatus::Superseded,
                TenetStatus::Retired,
            ],
            ..Default::default()
        },
    )
    .await?;
    let approved_then = super::candidates::approved_as_of(&tenets, event.created_at);
    let retired_then = standing_retirements(
        db,
        project_id,
        Some((event.created_at, event.source_uri.as_str())),
    )
    .await?;
    let approved = without_retired(approved_then.clone(), &retired_then);
    let project_key = approved_then
        .first()
        .map(|view| view.project_key.clone())
        .ok_or_else(|| "no tenet was approved when the event was written".to_string())?;
    let anon = orch.anon_device_manager.clone();
    let device = tokio::task::spawn_blocking(move || anon.device_id())
        .await
        .map_err(|error| format!("could not resolve this machine's id: {error}"))?;
    let deps = OrchestratorDeps {
        orch: orch.clone(),
        embedder: orch.embedder(),
        device,
    };
    let anchors = super::anchors::needles(&approved);
    let merge = match merge_for(&deps, db, &event, &anchors).await? {
        MergeLookup::Found(merge) => Some(*merge),
        MergeLookup::Wait(reason) => {
            return Ok(serde_json::json!({"source": event.source_uri, "waiting": reason}))
        }
        MergeLookup::None => None,
    };
    let similarity = similarity(&deps, db, &project_key, &approved, &event, Store::Discard)
        .await
        .map_err(|failure| failure.to_string())?;
    let prepared = prepare(&event.text, &approved, &similarity, merge.as_ref());
    let approved_tenet = approved_then.iter().find(|view| view.row.number == number);
    let tenet = approved.iter().find(|view| view.row.number == number);
    let mut ranked: Vec<f32> = similarity.values().copied().collect();
    ranked.sort_by(|a, b| b.total_cmp(a));
    let own = tenet.and_then(|view| similarity.get(&view.uri).copied());
    let candidate = prepared
        .candidates
        .iter()
        .find(|candidate| candidate.view.row.number == number);
    Ok(serde_json::json!({
        "source": event.source_uri,
        "eventCreatedAt": event.created_at,
        "tenet": {
            "number": number,
            "approvedThen": approved_tenet.is_some(),
            "retiredThen": approved_tenet.is_some_and(|view| retired_then.contains(&view.row.id)),
            "similarity": own,
            "similarityRank": own.map(|score| ranked.iter().filter(|other| **other > score).count() + 1),
            "candidate": candidate.is_some(),
            "reach": candidate.map(|candidate| candidate.reach),
        },
        "merge": merge.as_ref().map(|merge| serde_json::json!({
            "commit": merge.commit,
            "prUrl": merge.pr_url,
            "terms": merge.digest.terms(),
        })),
        "prepared": prepared.to_json(),
    }))
}

async fn store(
    db: &LocalDb,
    event: &PendingEvent,
    verdicts: &[StoredVerdict],
    model: &str,
    now: i64,
) -> Result<Option<usize>, String> {
    let evaluated_at = event.first_attempted_at.unwrap_or(now);
    let event = event.clone();
    let verdicts = verdicts.to_vec();
    let model = model.to_string();
    db.write(move |conn| {
        let event = event.clone();
        let verdicts = verdicts.clone();
        let model = model.clone();
        Box::pin(async move {
            let settled = conn
                .execute(
                    "UPDATE tenet_evidence_events SET state = 'done', evaluated_at = ?1
                     WHERE id = ?2 AND state = 'pending' AND owner_device_id = ?3",
                    cairn_db::turso::params![
                        evaluated_at,
                        event.id.as_str(),
                        event.owner_device_id.as_str()
                    ],
                )
                .await?;
            if settled == 0 {
                return Ok(None);
            }
            let mut stored = 0;
            for verdict in &verdicts {
                let tenet_id = &verdict.tenet_id;
                let still_approved = cairn_core_base::storage::query_opt_text_conn(
                    conn,
                    "SELECT id FROM tenets WHERE id = ?1 AND status = 'approved'",
                    cairn_db::turso::params![tenet_id.as_str()],
                )
                .await?
                .is_some();
                if !still_approved {
                    continue;
                }
                let id = stable_id(
                    "tenet-evidence",
                    &format!("{tenet_id}:{}", event.source_uri),
                );
                stored += conn
                    .execute(
                        "INSERT OR IGNORE INTO tenet_evidence
                             (id, project_id, tenet_id, event_id, source_uri, sign, confidence,
                              measured_by, model, owner_device_id, evaluated_at, detail)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
                        cairn_db::turso::params![
                            id,
                            event.project_id.as_str(),
                            tenet_id.as_str(),
                            event.id.as_str(),
                            event.source_uri.as_str(),
                            verdict.sign.as_str(),
                            verdict.probability,
                            verdict.measured_by.as_str(),
                            model.as_str(),
                            event.owner_device_id.as_str(),
                            evaluated_at,
                            verdict.detail.as_deref()
                        ],
                    )
                    .await? as usize;
            }
            Ok(Some(stored))
        })
    })
    .await
    .map_err(|error| format!("could not store tenet evidence: {error}"))
}
