use std::collections::HashMap;

use cairn_core_base::storage::LocalDb;
use cairn_domain::decision::{Decision, DecisionAnswer, DecisionQuestion, QuestionKind};

use crate::evidence::candidates::without_retired;
use crate::evidence::worker::standing_retirements;
use crate::{tenet_uri, TenetFilter, TenetStatus, TenetView};

pub const SHORTLIST: usize = 10;
pub const SURFACE_FLOOR: f64 = 0.50;
pub const SURFACED_MAX: usize = 5;

const QUESTION: &str = "The input is an issue that an agent is about to start work on. Below is a tenet: a standing decision the project's operator approved. Does this tenet actually constrain, require, or rule out something in the work this issue asks for, so that an agent who had not read it could do the work wrongly? Answer yes only if following or breaking the tenet would change what is built, or how, for this issue. Answer no if the tenet only shares the issue's topic, component or vocabulary, or governs a different situation.";

#[derive(Debug, Clone, PartialEq)]
pub struct Candidate {
    pub tenet_id: String,
    pub number: i64,
    pub statement: String,
    pub cosine: f64,
    pub probability_yes: Option<f64>,
    pub surfaced: bool,
}

pub async fn eligible(db: &LocalDb, project_id: &str) -> Result<Vec<TenetView>, String> {
    let approved = crate::list(
        db,
        project_id,
        &TenetFilter {
            statuses: vec![TenetStatus::Approved],
            ..Default::default()
        },
    )
    .await?;
    let retired = standing_retirements(db, project_id, None).await?;
    Ok(without_retired(approved, &retired)
        .into_iter()
        .filter(|view| !view.row.structure.is_root)
        .collect())
}

pub fn query_text(title: &str, description: &str) -> String {
    format!("{title}\n\n{description}")
}

pub fn decision_input(title: &str, description: &str) -> String {
    format!("Issue about to be started: {title}\n\n{description}")
}

pub fn shortlist(
    tenets: &[TenetView],
    vectors: &HashMap<String, Vec<f32>>,
    query: &[f32],
) -> Vec<Candidate> {
    let mut ranked: Vec<Candidate> = tenets
        .iter()
        .filter_map(|view| {
            let vector = vectors
                .get(&view.uri)
                .filter(|vector| vector.len() == query.len())?;
            Some(Candidate {
                tenet_id: view.row.id.clone(),
                number: view.row.number,
                statement: view.row.statement.clone(),
                cosine: f64::from(cairn_embeddings::vector::cosine_similarity(vector, query)),
                probability_yes: None,
                surfaced: false,
            })
        })
        .collect();
    ranked.sort_by(|a, b| {
        b.cosine
            .total_cmp(&a.cosine)
            .then_with(|| a.number.cmp(&b.number))
    });
    ranked.truncate(SHORTLIST);
    ranked
}

fn question_name(candidate: &Candidate) -> String {
    format!("tenet_{}", candidate.number)
}

pub fn questions(candidates: &[Candidate]) -> Vec<DecisionQuestion> {
    candidates
        .iter()
        .map(|candidate| DecisionQuestion {
            name: question_name(candidate),
            instructions: format!("{QUESTION}\n\nTenet: {}", candidate.statement),
            kind: QuestionKind::Predicate,
            adapter: None,
        })
        .collect()
}

pub fn apply_scores(candidates: &mut [Candidate], decision: &Decision) -> Result<(), String> {
    let scores = candidates
        .iter()
        .map(
            |candidate| match decision.answer(&question_name(candidate)) {
                Some(DecisionAnswer::Predicate {
                    probability_yes, ..
                }) if (0.0..=1.0).contains(probability_yes) => Ok(*probability_yes),
                _ => Err(format!(
                    "the reply carried no usable probability for tenet #{}",
                    candidate.number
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

fn by_probability(candidates: &[Candidate]) -> Vec<(usize, f64)> {
    let mut ranked: Vec<(usize, f64)> = candidates
        .iter()
        .enumerate()
        .filter_map(|(index, candidate)| Some((index, candidate.probability_yes?)))
        .collect();
    ranked.sort_by(|a, b| b.1.total_cmp(&a.1));
    ranked
}

pub fn mark_surfaced(candidates: &mut [Candidate]) {
    let shown: Vec<usize> = by_probability(candidates)
        .into_iter()
        .filter(|(_, probability)| *probability >= SURFACE_FLOOR)
        .take(SURFACED_MAX)
        .map(|(index, _)| index)
        .collect();
    for (index, candidate) in candidates.iter_mut().enumerate() {
        candidate.surfaced = shown.contains(&index);
    }
}

pub fn render(project_key: &str, candidates: &[Candidate]) -> Option<String> {
    let lines: Vec<String> = by_probability(candidates)
        .into_iter()
        .map(|(index, _)| &candidates[index])
        .filter(|candidate| candidate.surfaced)
        .map(|candidate| {
            format!(
                "- #{} {} ({})",
                candidate.number,
                candidate
                    .statement
                    .split_whitespace()
                    .collect::<Vec<_>>()
                    .join(" "),
                tenet_uri(project_key, candidate.number)
            )
        })
        .collect();
    (!lines.is_empty()).then(|| {
        format!(
            "## Relevant Tenets\n\nApproved project decisions that likely constrain this issue. Read a tenet's address for its rationale.\n\n{}",
            lines.join("\n")
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_domain::decision::MeasuredBy;

    fn candidate(number: i64, probability_yes: Option<f64>) -> Candidate {
        Candidate {
            tenet_id: format!("t{number}"),
            number,
            statement: format!("Rule\n {number}."),
            cosine: 0.5,
            probability_yes,
            surfaced: false,
        }
    }

    #[test]
    fn the_floor_is_inclusive_and_the_cap_keeps_the_most_probable() {
        let mut candidates: Vec<Candidate> = [0.4999, 0.50, 0.9, 0.6, 0.8, 0.7, 0.55]
            .into_iter()
            .zip(1..)
            .map(|(probability, number)| candidate(number, Some(probability)))
            .collect();
        mark_surfaced(&mut candidates);
        let text = render("prj", &candidates).unwrap();
        assert_eq!(
            text.lines()
                .filter(|line| line.starts_with("- "))
                .collect::<Vec<_>>(),
            [
                "- #3 Rule 3. (cairn://p/prj/tenets/3)",
                "- #5 Rule 5. (cairn://p/prj/tenets/5)",
                "- #6 Rule 6. (cairn://p/prj/tenets/6)",
                "- #4 Rule 4. (cairn://p/prj/tenets/4)",
                "- #7 Rule 7. (cairn://p/prj/tenets/7)",
            ]
        );
        candidates.truncate(2);
        mark_surfaced(&mut candidates);
        assert_eq!(
            candidates.iter().map(|c| c.surfaced).collect::<Vec<_>>(),
            [false, true]
        );
    }

    #[test]
    fn nothing_surfaced_renders_no_section() {
        let mut candidates = vec![candidate(1, Some(0.4999)), candidate(2, None)];
        mark_surfaced(&mut candidates);
        assert_eq!(render("prj", &candidates), None);
        assert_eq!(render("prj", &[]), None);
    }

    #[test]
    fn one_unusable_answer_scores_nothing() {
        let predicate = |number: i64, probability_yes: f64| DecisionAnswer::Predicate {
            name: format!("tenet_{number}"),
            measured_by: MeasuredBy::Native,
            legal_mass: None,
            probability_yes,
        };
        for second in [None, Some(predicate(2, 1.5)), Some(predicate(2, f64::NAN))] {
            let mut candidates = vec![candidate(1, None), candidate(2, None)];
            let decision = Decision {
                provider: "p".into(),
                model: "m".into(),
                answers: std::iter::once(predicate(1, 0.9)).chain(second).collect(),
                prompt_tokens: None,
                usage: Default::default(),
            };
            let error = apply_scores(&mut candidates, &decision).unwrap_err();
            assert!(error.contains("#2"), "{error}");
            assert!(candidates
                .iter()
                .all(|c| c.probability_yes.is_none() && !c.surfaced));
        }
    }
}
