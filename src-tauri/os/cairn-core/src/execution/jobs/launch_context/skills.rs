use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_embeddings::{EmbedFailure, VectorKey};
use cairn_tenets::launch::decision_input;
use tokio::time::Instant;

use super::{bounded, LaunchModels, Miss, OpeningIssue, QueryVector};
use crate::models::decision::{
    Decision, DecisionAnswer, DecisionNode, DecisionQuestion, QuestionKind,
};

const DECIDER: &str = "inference/openjev/OpenJev-1.1";
const SHORTLIST: usize = 20;
const SURFACE_FLOOR: f64 = 0.70;
const SURFACED_MAX: usize = 5;
const RRF_K: f64 = 60.0;
const BM25_K1: f64 = 1.2;
const BM25_B: f64 = 0.75;
const STOP_WORDS: &str = "the and for use when with this that from into any its are was not but you your how what where which than then also only or an of to in on is it be by as at if do so no";

const QUESTION: &str = "The input is an issue that an agent is about to start work on. Below is the description of a skill: a written guide the agent can open before starting. Does this skill cover a specialized procedure, craft bar, or domain workflow that this issue actually calls for, so reading it would materially improve how the agent executes the task? Answer no if it only shares broad vocabulary or applies to a different domain.";

#[derive(Debug, Clone, PartialEq)]
pub struct SkillText {
    pub id: String,
    pub description: String,
}

impl SkillText {
    fn uri(&self) -> String {
        cairn_uri::build_skill_uri(&self.id, &[])
    }
}

#[derive(Debug, Clone)]
struct Candidate {
    skill: SkillText,
    probability_yes: Option<f64>,
    surfaced: bool,
}

impl From<SkillText> for Candidate {
    fn from(skill: SkillText) -> Self {
        Self {
            skill,
            probability_yes: None,
            surfaced: false,
        }
    }
}

#[derive(Debug, Clone, Default)]
struct Progress {
    candidate_count: Option<usize>,
    shortlist_mode: Option<String>,
    candidates: Vec<Candidate>,
    embedding_model: Option<String>,
    decision_model: Option<String>,
    reused: Option<(i64, i64)>,
}

#[derive(Debug, Clone)]
pub(super) struct SkillLookup {
    issue: OpeningIssue,
    outcome: &'static str,
    detail: Option<String>,
    elapsed_ms: i64,
    looked_up_at: i64,
    progress: Progress,
}

impl SkillLookup {
    pub(super) async fn run(
        models: &dyn LaunchModels,
        db: &LocalDb,
        issue: OpeningIssue,
        query: Option<&QueryVector>,
        deadline: Instant,
        now: i64,
    ) -> Self {
        let left = deadline.saturating_duration_since(Instant::now());
        let mut progress = Progress::default();
        let (outcome, detail, elapsed) = if left.is_zero() {
            ("skipped_budget", None, left)
        } else {
            let looked_up = bounded(left, |deadline| {
                relevant_skills(models, db, &issue, query, deadline, &mut progress)
            })
            .await;
            let (outcome, detail) = match &looked_up.result {
                Ok(()) if progress.candidates.iter().any(|skill| skill.surfaced) => {
                    ("surfaced", None)
                }
                Ok(()) => ("empty", None),
                Err(miss) => (miss.name(), miss.detail().map(str::to_string)),
            };
            (outcome, detail, looked_up.elapsed)
        };
        let (elapsed_ms, looked_up_at) = progress
            .reused
            .unwrap_or((i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX), now));
        log::info!(
            "relevant skills for job {}: {outcome} in {elapsed_ms} ms",
            issue.job_id
        );
        Self {
            issue,
            outcome,
            detail,
            elapsed_ms,
            looked_up_at,
            progress,
        }
    }

    pub(super) fn section(&self) -> Option<String> {
        let mut shown: Vec<_> = self
            .progress
            .candidates
            .iter()
            .filter(|candidate| candidate.surfaced)
            .collect();
        shown.sort_by(|a, b| {
            b.probability_yes
                .unwrap_or_default()
                .total_cmp(&a.probability_yes.unwrap_or_default())
        });
        let lines: Vec<String> = shown
            .into_iter()
            .map(|candidate| {
                let description: Vec<_> = candidate.skill.description.split_whitespace().collect();
                format!("- `{}`: {}", candidate.skill.uri(), description.join(" "))
            })
            .collect();
        (!lines.is_empty()).then(|| {
            format!(
                "## Relevant Skills\n\nSpecialized guides that likely apply to this issue. Read a skill's address before starting the work it covers.\n\n{}",
                lines.join("\n")
            )
        })
    }

    pub(super) fn outdated(&self) -> Self {
        let mut lookup = self.clone();
        lookup.outcome = "error";
        lookup.detail = Some("the issue changed after its skills were looked up".into());
        for candidate in &mut lookup.progress.candidates {
            candidate.surfaced = false;
        }
        lookup
    }

    pub(super) async fn record(&self, db: &LocalDb, run_id: Option<&str>) {
        if let Err(error) = write_record(db, self, run_id).await {
            log::warn!(
                "the skill lookup of job {} was not recorded: {error}",
                self.issue.job_id
            );
        }
    }
}

async fn relevant_skills(
    models: &dyn LaunchModels,
    db: &LocalDb,
    issue: &OpeningIssue,
    query: Option<&QueryVector>,
    deadline: Instant,
    progress: &mut Progress,
) -> Result<(), Miss> {
    let pins = crate::execution::jobs::snapshots::job_prompt_pins(db, &issue.job_id)
        .await
        .map_err(Miss::Error)?;
    let mut skills = models
        .on_demand_skills(&issue.project_id)
        .await
        .map_err(Miss::Error)?;
    skills.retain(|skill| !pins.skills.iter().any(|(pin, _)| pin.name == skill.id));
    progress.candidate_count = Some(skills.len());
    if skills.is_empty() {
        return Ok(());
    }
    if reuse_answer(db, issue, &skills, progress)
        .await
        .map_err(|error| Miss::Error(error.to_string()))?
    {
        return Ok(());
    }
    if skills.len() > SHORTLIST {
        progress.shortlist_mode = Some("rrf_20".into());
        skills = shortlist(models, db, issue, query, deadline, skills, progress).await?;
    } else {
        progress.shortlist_mode = Some("all".into());
    }
    progress.candidates = skills.into_iter().map(Candidate::from).collect();
    let decider = cairn_config::allotment::AllotmentEntry::parse(DECIDER).map_err(Miss::Error)?;
    let decision = models
        .decide(
            &issue.project_id,
            &DecisionNode {
                questions: questions(&progress.candidates),
                models: Some(vec![decider]),
                thresholds: Default::default(),
            },
            decision_input(&issue.text.title, &issue.text.description),
            deadline,
        )
        .await?;
    progress.decision_model = Some(decision.model.clone());
    apply_scores(&mut progress.candidates, &decision).map_err(Miss::Error)
}

fn question_name(skill: &SkillText) -> String {
    format!("skill_{}", skill.id.replace('-', "_"))
}

fn questions(candidates: &[Candidate]) -> Vec<DecisionQuestion> {
    candidates
        .iter()
        .map(|Candidate { skill, .. }| DecisionQuestion {
            name: question_name(skill),
            instructions: format!("{QUESTION}\n\nSkill: {}: {}", skill.id, skill.description),
            kind: QuestionKind::Predicate,
            adapter: None,
        })
        .collect()
}

fn apply_scores(candidates: &mut [Candidate], decision: &Decision) -> Result<(), String> {
    let scores = candidates
        .iter()
        .map(
            |candidate| match decision.answer(&question_name(&candidate.skill)) {
                Some(DecisionAnswer::Predicate {
                    probability_yes, ..
                }) if (0.0..=1.0).contains(probability_yes) => Ok(*probability_yes),
                _ => Err(format!(
                    "the reply carried no usable probability for skill {}",
                    candidate.skill.id
                )),
            },
        )
        .collect::<Result<Vec<f64>, String>>()?;
    for (candidate, score) in candidates.iter_mut().zip(scores) {
        candidate.probability_yes = Some(score);
    }
    mark_surfaced(candidates);
    Ok(())
}

fn mark_surfaced(candidates: &mut [Candidate]) {
    let scores: Vec<f64> = candidates
        .iter()
        .map(|candidate| candidate.probability_yes.unwrap_or_default())
        .collect();
    for index in ranked(&scores).into_iter().take(SURFACED_MAX) {
        candidates[index].surfaced = scores[index] >= SURFACE_FLOOR;
    }
}

fn ranked(scores: &[f64]) -> Vec<usize> {
    let mut order: Vec<usize> = (0..scores.len()).collect();
    order.sort_by(|a, b| scores[*b].total_cmp(&scores[*a]));
    order
}

async fn shortlist(
    models: &dyn LaunchModels,
    db: &LocalDb,
    issue: &OpeningIssue,
    query: Option<&QueryVector>,
    deadline: Instant,
    skills: Vec<SkillText>,
    progress: &mut Progress,
) -> Result<Vec<SkillText>, Miss> {
    let key = models
        .vector_key()
        .ok_or_else(|| Miss::from(EmbedFailure::Unconfigured))?;
    progress.embedding_model = Some(key.model.clone());
    let vectors = skill_vectors(db, &key, &skills)
        .await
        .map_err(|error| Miss::Error(error.to_string()))?;
    let embedded;
    let query = match query.filter(|query| query.model == key.model) {
        Some(query) => query,
        None => {
            embedded = QueryVector::embed(models, &issue.text, &key, deadline).await?;
            &embedded
        }
    };
    let dense: Vec<(usize, f64)> = skills
        .iter()
        .enumerate()
        .filter_map(|(index, skill)| {
            let vector = vectors
                .get(&skill.uri())
                .filter(|vector| vector.len() == query.vector.len())?;
            Some((
                index,
                f64::from(cairn_embeddings::vector::cosine_similarity(
                    vector,
                    &query.vector,
                )),
            ))
        })
        .collect();
    let cosines: Vec<f64> = dense.iter().map(|(_, cosine)| *cosine).collect();
    let by_cosine: Vec<usize> = ranked(&cosines)
        .into_iter()
        .map(|position| dense[position].0)
        .collect();
    let mut fused = vec![0.0; skills.len()];
    for order in [by_cosine, ranked(&bm25(&issue.text.query(), &skills))] {
        for (position, index) in order.into_iter().enumerate() {
            fused[index] += 1.0 / (RRF_K + position as f64);
        }
    }
    Ok(ranked(&fused)
        .into_iter()
        .take(SHORTLIST)
        .map(|index| skills[index].clone())
        .collect())
}

async fn skill_vectors(
    db: &LocalDb,
    key: &VectorKey,
    skills: &[SkillText],
) -> DbResult<HashMap<String, Vec<f32>>> {
    let hashes: HashMap<String, String> = skills
        .iter()
        .map(|skill| {
            (
                skill.uri(),
                cairn_embeddings::queries::resource_text_hash(&skill.description),
            )
        })
        .collect();
    let stored = db
        .query_all(
            "SELECT uri, embedding, text_hash FROM resource_embeddings
              WHERE uri >= 'cairn://skills/' AND uri < 'cairn://skills0'
                AND model = ?1 AND dims > 0 AND (?2 IS NULL OR dims = ?2)",
            params![key.model.clone(), key.dims.map(i64::from)],
            |row| Ok((row.text(0)?, row.blob(1)?, row.opt_text(2)?)),
        )
        .await?;
    Ok(stored
        .into_iter()
        .filter(|(uri, _, hash)| hash.is_some() && hashes.get(uri) == hash.as_ref())
        .map(|(uri, bytes, _)| (uri, cairn_embeddings::vector::from_bytes(&bytes)))
        .collect())
}

fn terms(text: &str) -> Vec<String> {
    text.to_lowercase()
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|word| word.len() > 1 && !STOP_WORDS.split(' ').any(|stop| stop == *word))
        .map(|word| {
            ["ing", "ed", "es", "s"]
                .into_iter()
                .find_map(|suffix| word.strip_suffix(suffix))
                .unwrap_or(word)
                .to_string()
        })
        .collect()
}

fn bm25(query: &str, skills: &[SkillText]) -> Vec<f64> {
    let documents: Vec<Vec<String>> = skills
        .iter()
        .map(|skill| terms(&format!("{} {}", skill.id, skill.description)))
        .collect();
    let count = documents.len() as f64;
    let mean_length = documents.iter().map(Vec::len).sum::<usize>() as f64 / count;
    let mut scores = vec![0.0; documents.len()];
    for term in terms(query).into_iter().collect::<HashSet<_>>() {
        let frequencies: Vec<f64> = documents
            .iter()
            .map(|document| document.iter().filter(|word| **word == term).count() as f64)
            .collect();
        let containing = frequencies.iter().filter(|count| **count > 0.0).count() as f64;
        let idf = (1.0 + (count - containing + 0.5) / (containing + 0.5)).ln();
        for (index, frequency) in frequencies.into_iter().enumerate() {
            if frequency > 0.0 {
                let length = documents[index].len() as f64 / mean_length;
                scores[index] += idf * frequency * (BM25_K1 + 1.0)
                    / (frequency + BM25_K1 * (1.0 - BM25_B + BM25_B * length));
            }
        }
    }
    scores
}

async fn reuse_answer(
    db: &LocalDb,
    issue: &OpeningIssue,
    skills: &[SkillText],
    progress: &mut Progress,
) -> DbResult<bool> {
    let Some((elapsed_ms, looked_up_at, shortlist_mode, embedding_model, decision_model)) = db
        .query_opt(
            "SELECT elapsed_ms, looked_up_at, shortlist_mode, embedding_model, decision_model
               FROM skill_launch_lookups
              WHERE job_id = ?1 AND input_hash = ?2 AND shortlist_mode IS NOT NULL
                AND outcome IN ('surfaced', 'empty')",
            (issue.job_id.clone(), issue.text.hash()),
            |row| {
                Ok((
                    row.i64(0)?,
                    row.i64(1)?,
                    row.opt_text(2)?,
                    row.opt_text(3)?,
                    row.opt_text(4)?,
                ))
            },
        )
        .await?
    else {
        return Ok(false);
    };
    progress.candidates = db
        .query_all(
            "SELECT skill_id, probability_yes FROM skill_launch_candidates
              WHERE job_id = ?1 ORDER BY rank",
            (issue.job_id.clone(),),
            |row| Ok((row.text(0)?, row.opt_f64(1)?)),
        )
        .await?
        .into_iter()
        .filter_map(|(id, probability_yes)| {
            let skill = skills.iter().find(|skill| skill.id == id)?.clone();
            Some(Candidate {
                probability_yes,
                ..skill.into()
            })
        })
        .collect();
    mark_surfaced(&mut progress.candidates);
    progress.shortlist_mode = shortlist_mode;
    progress.embedding_model = embedding_model;
    progress.decision_model = decision_model;
    progress.reused = Some((elapsed_ms, looked_up_at));
    Ok(true)
}

async fn write_record(db: &LocalDb, lookup: &SkillLookup, run_id: Option<&str>) -> DbResult<()> {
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
                        "SELECT 1 FROM skill_launch_lookups
                          WHERE job_id = ?1 AND run_id IS NOT NULL",
                        (job_id,),
                    )
                    .await?;
                if opened.next().await?.is_some() {
                    return Ok(());
                }
            }
            for table in ["skill_launch_candidates", "skill_launch_lookups"] {
                conn.execute(
                    format!("DELETE FROM {table} WHERE job_id = ?1").as_str(),
                    (job_id,),
                )
                .await?;
            }
            conn.execute(
                "INSERT INTO skill_launch_lookups
                     (job_id, project_id, issue_id, execution_id, run_id, outcome, detail,
                      input_hash, embedding_model, decision_model, candidate_count,
                      shortlist_mode, elapsed_ms, looked_up_at)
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
                    progress.candidate_count.map(|count| count as i64),
                    progress.shortlist_mode.clone(),
                    lookup.elapsed_ms,
                    lookup.looked_up_at
                ],
            )
            .await?;
            for (rank, candidate) in progress.candidates.iter().enumerate() {
                conn.execute(
                    "INSERT INTO skill_launch_candidates
                         (job_id, rank, skill_id, probability_yes, surfaced)
                     VALUES (?1, ?2, ?3, ?4, ?5)",
                    params![
                        job_id,
                        rank as i64 + 1,
                        candidate.skill.id.as_str(),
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
