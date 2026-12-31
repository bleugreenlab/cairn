use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_embeddings::{Corpus, EmbedFailure, Embedded, VectorKey};
use cairn_platform::stack::BoxFuture;
use cairn_tenets::evidence::vectors::{tenet_vectors_for, vector_db};
use cairn_tenets::launch::{self, Candidate};
use cairn_tenets::TenetView;
use tokio::time::Instant;

use crate::models::decision::{Decision, DecisionFailure, DecisionNode};
use crate::orchestrator::{JobOpening, OpeningVerdict, Orchestrator};

mod skills;
use skills::SkillLookup;
pub use skills::SkillText;

pub const LOOKUP_LIMIT: Duration = Duration::from_secs(12);

#[derive(Debug, Clone, PartialEq)]
pub enum Miss {
    Timeout,
    NotReady(String),
    Unavailable(String),
    Error(String),
}

impl Miss {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::NotReady(_) => "not_ready",
            Self::Unavailable(_) => "unavailable",
            Self::Error(_) => "error",
        }
    }

    fn detail(&self) -> Option<&str> {
        match self {
            Self::Timeout => None,
            Self::NotReady(why) | Self::Unavailable(why) | Self::Error(why) => Some(why),
        }
    }
}

impl From<EmbedFailure> for Miss {
    fn from(failure: EmbedFailure) -> Self {
        let said = failure.to_string();
        match failure {
            EmbedFailure::TimedOut(_) => Self::Timeout,
            EmbedFailure::NotReady(_) => Self::NotReady(said),
            EmbedFailure::Unconfigured | EmbedFailure::Paused { .. } => Self::Unavailable(said),
            EmbedFailure::Failed(_) | EmbedFailure::Rejected(_) | EmbedFailure::Superseded => {
                Self::Error(said)
            }
        }
    }
}

impl From<DecisionFailure> for Miss {
    fn from(failure: DecisionFailure) -> Self {
        match failure {
            DecisionFailure::Unanswerable(why) => Self::Unavailable(why),
            DecisionFailure::NotReady(why) => Self::NotReady(why),
            DecisionFailure::Failed(why) => Self::Error(why),
        }
    }
}

pub struct Bounded<T> {
    pub result: Result<T, Miss>,
    pub elapsed: Duration,
}

pub async fn bounded<T, F>(limit: Duration, work: impl FnOnce(Instant) -> F) -> Bounded<T>
where
    F: Future<Output = Result<T, Miss>>,
{
    let started = Instant::now();
    let deadline = started + limit;
    let result = match tokio::time::timeout_at(deadline, work(deadline)).await {
        Ok(Err(_)) if Instant::now() >= deadline => Err(Miss::Timeout),
        Ok(result) => result,
        Err(_) => Err(Miss::Timeout),
    };
    Bounded {
        result,
        elapsed: started.elapsed(),
    }
}

pub trait LaunchModels: Send + Sync {
    fn vector_key(&self) -> Option<VectorKey>;
    fn embed_query<'a>(
        &'a self,
        text: String,
        within: Duration,
    ) -> BoxFuture<'a, Result<Embedded, EmbedFailure>>;
    fn decide<'a>(
        &'a self,
        project_id: &'a str,
        decision: &'a DecisionNode,
        input: String,
        deadline: Instant,
    ) -> BoxFuture<'a, Result<Decision, DecisionFailure>>;
    fn on_demand_skills<'a>(
        &'a self,
        project_id: &'a str,
    ) -> BoxFuture<'a, Result<Vec<SkillText>, String>>;
}

impl LaunchModels for Orchestrator {
    fn vector_key(&self) -> Option<VectorKey> {
        self.embedder().active(Corpus::Resources)
    }

    fn embed_query<'a>(
        &'a self,
        text: String,
        within: Duration,
    ) -> BoxFuture<'a, Result<Embedded, EmbedFailure>> {
        Box::pin(async move {
            self.embedder()
                .embed_query(Corpus::Resources, text, within)
                .await
        })
    }

    fn decide<'a>(
        &'a self,
        project_id: &'a str,
        decision: &'a DecisionNode,
        input: String,
        deadline: Instant,
    ) -> BoxFuture<'a, Result<Decision, DecisionFailure>> {
        Box::pin(self.decide_configured_until(
            Some(project_id),
            decision,
            input,
            deadline.into_std(),
        ))
    }

    fn on_demand_skills<'a>(
        &'a self,
        project_id: &'a str,
    ) -> BoxFuture<'a, Result<Vec<SkillText>, String>> {
        let (orch, project_id) = (self.clone(), project_id.to_string());
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                use cairn_core_base::library_roots;
                let source = orch.project_source_context(&project_id)?;
                let policy = cairn_core_base::storage::run_db_blocking(|| {
                    library_roots::contextual_packages(
                        &orch.db.local,
                        &orch.config_dir,
                        Some(&source),
                    )
                })?;
                let roots = library_roots::roots(&orch.config_dir, Some(&source));
                let groups = cairn_config::skills::contextual_skill_groups(&roots, &policy)?;
                Ok(groups
                    .on_demand()
                    .map(|skill| SkillText {
                        id: skill.id.clone(),
                        description: skill.description.clone(),
                    })
                    .collect())
            })
            .await
            .map_err(|error| error.to_string())?
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct IssueText {
    title: String,
    description: String,
}

impl IssueText {
    pub(super) fn of_inputs(inputs: &[cairn_workflow::advancement::ResolvedInput]) -> Option<Self> {
        let issue = inputs
            .iter()
            .find(|input| input.artifact_type == "trigger_context")?
            .data
            .get("issue")?;
        let text = |key: &str| {
            issue
                .get(key)
                .and_then(|value| value.as_str())
                .unwrap_or_default()
                .to_string()
        };
        Some(Self {
            title: text("title"),
            description: text("description"),
        })
    }

    fn query(&self) -> String {
        launch::query_text(&self.title, &self.description)
    }

    fn hash(&self) -> String {
        cairn_embeddings::queries::resource_text_hash(&self.query())
    }
}

#[derive(Debug, Clone)]
struct OpeningIssue {
    job_id: String,
    project_id: String,
    issue_id: String,
    execution_id: String,
    text: IssueText,
}

#[derive(Debug, Clone, Default)]
struct Progress {
    query: Option<QueryVector>,
    project_key: Option<String>,
    candidates: Vec<Candidate>,
    candidate_count: usize,
    vector_count: usize,
    embedding_model: Option<String>,
    decision_model: Option<String>,
    reused: Option<(i64, i64)>,
}

#[derive(Debug, Clone)]
struct QueryVector {
    model: String,
    vector: Vec<f32>,
}

impl QueryVector {
    async fn embed(
        models: &dyn LaunchModels,
        text: &IssueText,
        key: &VectorKey,
        deadline: Instant,
    ) -> Result<Self, Miss> {
        let embedded = models
            .embed_query(
                text.query(),
                deadline.saturating_duration_since(Instant::now()),
            )
            .await?;
        if embedded.model != key.model {
            return Err(EmbedFailure::Superseded.into());
        }
        Ok(Self {
            model: embedded.model,
            vector: embedded.vectors.into_iter().next().unwrap_or_default(),
        })
    }
}

#[derive(Debug, Clone)]
struct TenetLookup {
    issue: OpeningIssue,
    outcome: &'static str,
    detail: Option<String>,
    elapsed_ms: i64,
    looked_up_at: i64,
    progress: Progress,
}

impl TenetLookup {
    fn section(&self) -> Option<String> {
        launch::render(
            self.progress.project_key.as_deref()?,
            &self.progress.candidates,
        )
    }

    fn outdated(&self) -> Self {
        let mut lookup = self.clone();
        lookup.outcome = "error";
        lookup.detail = Some("the issue changed after its tenets were looked up".into());
        for candidate in &mut lookup.progress.candidates {
            candidate.surfaced = false;
        }
        lookup
    }
}

#[derive(Clone)]
pub(super) struct Lookups {
    tenets: TenetLookup,
    skills: SkillLookup,
}

impl Lookups {
    pub(super) fn section(&self) -> Option<String> {
        let sections: Vec<String> = [self.tenets.section(), self.skills.section()]
            .into_iter()
            .flatten()
            .collect();
        (!sections.is_empty()).then(|| sections.join("\n\n"))
    }

    pub(super) async fn record_opened(&self, db: &LocalDb, run_id: &str) {
        record(db, &self.tenets, Some(run_id)).await;
        self.skills.record(db, Some(run_id)).await;
    }
}

#[derive(Default)]
pub struct LaunchContext {
    lookups: Option<Lookups>,
    opening: Option<JobOpening>,
}

impl LaunchContext {
    pub fn section(&self) -> Option<String> {
        self.lookups.as_ref()?.section()
    }

    pub fn for_opening(self, opening: JobOpening) -> Self {
        Self {
            opening: Some(opening),
            ..self
        }
    }

    pub(super) fn begin_preparing(&self) -> bool {
        self.opening.as_ref().is_none_or(JobOpening::prepare)
    }

    pub(super) fn verdict(&self) -> Arc<dyn Fn() -> OpeningVerdict + Send + Sync> {
        match &self.opening {
            Some(opening) => Arc::new(opening.verdict()),
            None => Arc::new(|| OpeningVerdict::Wanted),
        }
    }

    pub(super) fn lookups_for(&self, composed: Option<&IssueText>) -> Option<Lookups> {
        let lookups = self.lookups.as_ref()?;
        Some(if composed == Some(&lookups.tenets.issue.text) {
            lookups.clone()
        } else {
            Lookups {
                tenets: lookups.tenets.outdated(),
                skills: lookups.skills.outdated(),
            }
        })
    }
}

pub async fn gather(orch: &Orchestrator, db: &Arc<LocalDb>, job_id: &str) -> LaunchContext {
    gather_with(orch, db, job_id, orch.services.clock.now()).await
}

#[doc(hidden)]
pub async fn gather_with(
    models: &dyn LaunchModels,
    db: &Arc<LocalDb>,
    job_id: &str,
    now: i64,
) -> LaunchContext {
    let issue = match opening_issue(db, job_id).await {
        Ok(Some(issue)) => issue,
        Ok(None) => return LaunchContext::default(),
        Err(error) => {
            log::warn!("job {job_id} opens without relevant tenets or skills: {error}");
            return LaunchContext::default();
        }
    };
    let deadline = Instant::now() + LOOKUP_LIMIT;
    let mut progress = Progress::default();
    let looked_up = bounded(LOOKUP_LIMIT, |deadline| {
        relevant_tenets(models, db, &issue, deadline, &mut progress)
    })
    .await;
    let (outcome, detail) = match &looked_up.result {
        Ok(()) if progress.candidates.iter().any(|tenet| tenet.surfaced) => ("surfaced", None),
        Ok(()) => ("empty", None),
        Err(miss) => (miss.name(), miss.detail().map(str::to_string)),
    };
    let (elapsed_ms, looked_up_at) = progress.reused.unwrap_or((
        i64::try_from(looked_up.elapsed.as_millis()).unwrap_or(i64::MAX),
        now,
    ));
    log::info!("relevant tenets for job {job_id}: {outcome} in {elapsed_ms} ms");
    let tenets = TenetLookup {
        issue,
        outcome,
        detail,
        elapsed_ms,
        looked_up_at,
        progress,
    };
    record(db, &tenets, None).await;
    let skills = SkillLookup::run(
        models,
        db,
        tenets.issue.clone(),
        tenets.progress.query.as_ref(),
        deadline,
        now,
    )
    .await;
    skills.record(db, None).await;
    LaunchContext {
        lookups: Some(Lookups { tenets, skills }),
        opening: None,
    }
}

async fn opening_issue(db: &Arc<LocalDb>, job_id: &str) -> Result<Option<OpeningIssue>, String> {
    let job = super::load_job(db.clone(), job_id.to_string(), "Job not found").await?;
    if job.thread_id.is_some()
        || job.parent_job_id.is_some()
        || super::is_workflow_agent_config(job.agent_config_id.as_deref())
    {
        return Ok(None);
    }
    let (Some(issue_id), Some(execution_id), Some(node_id)) =
        (job.issue_id, job.execution_id, job.recipe_node_id)
    else {
        return Ok(None);
    };
    let snapshot = db
        .read(|conn| {
            let execution_id = execution_id.clone();
            Box::pin(async move {
                cairn_workflow::inputs::load_execution_snapshot_conn(conn, &execution_id).await
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    if !snapshot
        .is_some_and(|snapshot| cairn_workflow::inputs::opens_on_the_issue(&snapshot, &node_id))
    {
        return Ok(None);
    }
    let text = db
        .query_opt(
            "SELECT title, COALESCE(description, '') FROM issues WHERE id = ?1",
            (issue_id.clone(),),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(text.map(|(title, description)| OpeningIssue {
        job_id: job.id,
        project_id: job.project_id,
        issue_id,
        execution_id,
        text: IssueText { title, description },
    }))
}

async fn relevant_tenets(
    models: &dyn LaunchModels,
    db: &LocalDb,
    issue: &OpeningIssue,
    deadline: Instant,
    progress: &mut Progress,
) -> Result<(), Miss> {
    let tenets = launch::eligible(db, &issue.project_id)
        .await
        .map_err(Miss::Error)?;
    progress.candidate_count = tenets.len();
    let Some(project_key) = tenets.first().map(|view| view.project_key.clone()) else {
        return Ok(());
    };
    progress.project_key = Some(project_key.clone());
    if reuse_answer(db, issue, &tenets, progress)
        .await
        .map_err(|error| Miss::Error(error.to_string()))?
    {
        return Ok(());
    }
    let key = models
        .vector_key()
        .ok_or_else(|| Miss::from(EmbedFailure::Unconfigured))?;
    progress.embedding_model = Some(key.model.clone());
    let vectors = tenet_vectors_for(vector_db(db), &project_key, &key, &tenets)
        .await
        .map_err(|error| Miss::Error(error.to_string()))?;
    progress.vector_count = vectors.len();
    if vectors.is_empty() {
        return Err(Miss::Unavailable("no tenet has a current vector".into()));
    }
    let query = QueryVector::embed(models, &issue.text, &key, deadline).await?;
    progress.candidates = launch::shortlist(&tenets, &vectors, &query.vector);
    progress.query = Some(query);
    if progress.candidates.is_empty() {
        return Err(Miss::Unavailable(
            "no tenet vector has the query's width".into(),
        ));
    }
    let decision = models
        .decide(
            &issue.project_id,
            &DecisionNode {
                questions: launch::questions(&progress.candidates),
                models: None,
                thresholds: Default::default(),
            },
            launch::decision_input(&issue.text.title, &issue.text.description),
            deadline,
        )
        .await?;
    progress.decision_model = Some(decision.model.clone());
    launch::apply_scores(&mut progress.candidates, &decision).map_err(Miss::Error)
}

async fn reuse_answer(
    db: &LocalDb,
    issue: &OpeningIssue,
    tenets: &[TenetView],
    progress: &mut Progress,
) -> DbResult<bool> {
    let Some((elapsed_ms, looked_up_at, vectors, embedding_model, decision_model)) = db
        .query_opt(
            "SELECT elapsed_ms, looked_up_at, vector_count, embedding_model, decision_model
               FROM tenet_launch_lookups
              WHERE job_id = ?1 AND input_hash = ?2 AND outcome IN ('surfaced', 'empty')",
            (issue.job_id.clone(), issue.text.hash()),
            |row| {
                Ok((
                    row.i64(0)?,
                    row.i64(1)?,
                    row.i64(2)?,
                    row.opt_text(3)?,
                    row.opt_text(4)?,
                ))
            },
        )
        .await?
    else {
        return Ok(false);
    };
    let scored = db
        .query_all(
            "SELECT tenet_id, cosine, probability_yes FROM tenet_launch_candidates
              WHERE job_id = ?1 ORDER BY rank",
            (issue.job_id.clone(),),
            |row| Ok((row.text(0)?, row.f64(1)?, row.opt_f64(2)?)),
        )
        .await?;
    progress.candidates = scored
        .into_iter()
        .filter_map(|(tenet_id, cosine, probability_yes)| {
            let view = tenets.iter().find(|view| view.row.id == tenet_id)?;
            Some(Candidate {
                tenet_id,
                number: view.row.number,
                statement: view.row.statement.clone(),
                cosine,
                probability_yes,
                surfaced: false,
            })
        })
        .collect();
    launch::mark_surfaced(&mut progress.candidates);
    progress.vector_count = usize::try_from(vectors).unwrap_or_default();
    progress.embedding_model = embedding_model;
    progress.decision_model = decision_model;
    progress.reused = Some((elapsed_ms, looked_up_at));
    Ok(true)
}

async fn record(db: &LocalDb, lookup: &TenetLookup, run_id: Option<&str>) {
    if let Err(error) = write_record(db, lookup, run_id).await {
        log::warn!(
            "the tenet lookup of job {} was not recorded: {error}",
            lookup.issue.job_id
        );
    }
}

async fn write_record(db: &LocalDb, lookup: &TenetLookup, run_id: Option<&str>) -> DbResult<()> {
    let lookup = Arc::new(lookup.clone());
    let run_id = run_id.map(str::to_string);
    db.write(move |conn| {
        let (lookup, run_id) = (lookup.clone(), run_id.clone());
        Box::pin(async move {
            let (issue, progress) = (&lookup.issue, &lookup.progress);
            let job_id = issue.job_id.as_str();
            if run_id.is_none() {
                let mut opened = conn
                    .query(
                        "SELECT 1 FROM tenet_launch_lookups
                          WHERE job_id = ?1 AND run_id IS NOT NULL",
                        (job_id,),
                    )
                    .await?;
                if opened.next().await?.is_some() {
                    return Ok(());
                }
            }
            for table in ["tenet_launch_candidates", "tenet_launch_lookups"] {
                conn.execute(
                    format!("DELETE FROM {table} WHERE job_id = ?1").as_str(),
                    (job_id,),
                )
                .await?;
            }
            conn.execute(
                "INSERT INTO tenet_launch_lookups
                     (job_id, project_id, issue_id, execution_id, run_id, outcome, detail,
                      input_hash, embedding_model, decision_model, candidate_count,
                      vector_count, elapsed_ms, looked_up_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
                params![
                    job_id,
                    issue.project_id.as_str(),
                    issue.issue_id.as_str(),
                    issue.execution_id.as_str(),
                    run_id,
                    lookup.outcome,
                    lookup.detail.clone(),
                    issue.text.hash(),
                    progress.embedding_model.clone(),
                    progress.decision_model.clone(),
                    progress.candidate_count as i64,
                    progress.vector_count as i64,
                    lookup.elapsed_ms,
                    lookup.looked_up_at
                ],
            )
            .await?;
            for (rank, candidate) in progress.candidates.iter().enumerate() {
                conn.execute(
                    "INSERT INTO tenet_launch_candidates
                         (job_id, rank, tenet_id, tenet_number, cosine, probability_yes, surfaced)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    params![
                        job_id,
                        rank as i64 + 1,
                        candidate.tenet_id.as_str(),
                        candidate.number,
                        candidate.cosine,
                        candidate.probability_yes,
                        i64::from(candidate.surfaced)
                    ],
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
}
