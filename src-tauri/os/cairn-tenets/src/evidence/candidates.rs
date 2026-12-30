use std::collections::{HashMap, HashSet};

use serde::Serialize;

use super::digest::{identifiers, words, MergeDigest, Term};
use super::judge;
use super::{
    utc_date, COMMON_TERM_MIN, COMMON_TERM_SHARE, DIGEST_CHARS, KNN_K, RETIRE_CANDIDATES_MAX,
    TERM_REACH, TERM_REACH_ALL,
};
use crate::{TenetStatus, TenetView};
use cairn_domain::decision::DecisionNode;

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Merge {
    pub commit: String,
    pub pr_url: Option<String>,
    pub merged_at: Option<i64>,
    pub digest: MergeDigest,
}

impl Merge {
    pub fn render(&self) -> String {
        let short: String = self.commit.chars().take(12).collect();
        let merged = self
            .merged_at
            .map(|at| format!(", merged {}", utc_date(at, "%Y-%m-%d %H:%M UTC")))
            .unwrap_or_default();
        format!(
            "Commit {short}{merged}.\n{}",
            self.digest.render(DIGEST_CHARS)
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Reach {
    Similarity,
    Retirement,
    Both,
}

#[derive(Debug, Clone)]
pub struct Candidate<'a> {
    pub view: &'a TenetView,
    pub similarity: Option<f32>,
    pub reach: Reach,
    pub matched: Vec<Term>,
}

#[derive(Debug, Clone)]
pub struct Prepared<'a> {
    pub candidates: Vec<Candidate<'a>>,
    pub offer_retires: bool,
    pub decision: DecisionNode,
    pub input: String,
}

impl<'a> Prepared<'a> {
    pub fn views(&self) -> Vec<&'a TenetView> {
        self.candidates
            .iter()
            .map(|candidate| candidate.view)
            .collect()
    }

    pub fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "offerRetires": self.offer_retires,
            "candidates": self.candidates.iter().map(|candidate| serde_json::json!({
                "number": candidate.view.row.number,
                "uri": candidate.view.uri,
                "similarity": candidate.similarity,
                "reach": candidate.reach,
                "matchedTerms": candidate.matched.iter().map(|term| term.text.as_str()).collect::<Vec<_>>(),
            })).collect::<Vec<_>>(),
            "input": self.input,
            "decision": self.decision,
        })
    }
}

pub fn prepare<'a>(
    event_text: &str,
    approved: &'a [TenetView],
    similarity: &HashMap<String, f32>,
    merge: Option<&Merge>,
) -> Prepared<'a> {
    let score = |view: &TenetView| {
        similarity
            .get(&view.uri)
            .copied()
            .filter(|score| score.is_finite())
    };
    let by_similarity = |a: &&TenetView, b: &&TenetView| {
        let (left, right) = (score(a), score(b));
        right
            .unwrap_or(f32::NEG_INFINITY)
            .partial_cmp(&left.unwrap_or(f32::NEG_INFINITY))
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(a.row.number.cmp(&b.row.number))
    };

    let mut nearest: Vec<&TenetView> = approved
        .iter()
        .filter(|view| score(view).is_some())
        .collect();
    nearest.sort_by(by_similarity);
    nearest.truncate(KNN_K);

    let terms: &[Term] = merge.map(|merge| merge.digest.terms()).unwrap_or(&[]);
    let named: HashMap<&str, Vec<(usize, bool)>> = approved
        .iter()
        .map(|view| (view.row.id.as_str(), names(terms, view)))
        .collect();
    let mut df = vec![0usize; terms.len()];
    for list in named.values() {
        for (index, _) in list {
            df[*index] += 1;
        }
    }
    let total = approved.len() as f64;
    let distinctive = |index: usize| {
        df[index] < COMMON_TERM_MIN || (df[index] as f64) <= COMMON_TERM_SHARE * total
    };
    let weight = |index: usize, in_statement: bool| -> f64 {
        let specificity = (1.0 + total / df[index] as f64).ln();
        let place = if in_statement { 2.0 } else { 1.0 };
        let source = if terms[index].deleted_files.is_empty() {
            1.0
        } else {
            2.0
        };
        place * source * specificity
    };
    let matched_terms = |view: &TenetView| -> Vec<(usize, bool)> {
        named
            .get(view.row.id.as_str())
            .map(|list| {
                list.iter()
                    .copied()
                    .filter(|(index, _)| distinctive(*index))
                    .collect()
            })
            .unwrap_or_default()
    };

    let retirement_score = |view: &TenetView| -> f64 {
        matched_terms(view)
            .into_iter()
            .map(|(index, in_statement)| weight(index, in_statement))
            .sum()
    };
    let by_evidence = |a: &&TenetView, b: &&TenetView| {
        retirement_score(b)
            .total_cmp(&retirement_score(a))
            .then_with(|| by_similarity(a, b))
    };

    let mut reachable: HashSet<&str> = HashSet::new();
    for index in (0..terms.len()).filter(|index| distinctive(*index)) {
        let mut naming: Vec<&TenetView> = approved
            .iter()
            .filter(|view| {
                named
                    .get(view.row.id.as_str())
                    .is_some_and(|list| list.iter().any(|(named, _)| *named == index))
            })
            .collect();
        if naming.len() > TERM_REACH_ALL {
            naming.sort_by(by_evidence);
            naming.truncate(TERM_REACH);
        }
        reachable.extend(naming.into_iter().map(|view| view.row.id.as_str()));
    }

    let mut retiring: Vec<(f64, &TenetView)> = approved
        .iter()
        .filter(|view| reachable.contains(view.row.id.as_str()))
        .filter_map(|view| {
            let score = retirement_score(view);
            (score > 0.0).then_some((score, view))
        })
        .collect();
    retiring.sort_by(|a, b| {
        b.0.partial_cmp(&a.0)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| by_similarity(&a.1, &b.1))
    });
    retiring.truncate(RETIRE_CANDIDATES_MAX);

    let mut candidates: Vec<Candidate<'a>> = nearest
        .iter()
        .map(|view| Candidate {
            view,
            similarity: score(view),
            reach: Reach::Similarity,
            matched: Vec::new(),
        })
        .collect();
    for (_, view) in retiring {
        match candidates
            .iter_mut()
            .find(|candidate| candidate.view.row.id == view.row.id)
        {
            Some(candidate) => candidate.reach = Reach::Both,
            None => candidates.push(Candidate {
                view,
                similarity: score(view),
                reach: Reach::Retirement,
                matched: Vec::new(),
            }),
        }
    }
    for candidate in &mut candidates {
        candidate.matched = matched_terms(candidate.view)
            .into_iter()
            .map(|(index, _)| terms[index].clone())
            .collect();
    }

    let offer_retires = merge.is_some();
    let views: Vec<&TenetView> = candidates.iter().map(|candidate| candidate.view).collect();
    let tree = merge.and_then(|merge| merge.digest.tree.as_ref());
    let codes: Vec<Option<String>> = candidates
        .iter()
        .map(|candidate| {
            let lines: Vec<String> = [
                removed_names(&candidate.matched),
                tree.and_then(|tree| tree.render_anchors(candidate.view)),
            ]
            .into_iter()
            .flatten()
            .collect();
            (!lines.is_empty()).then(|| lines.join("\n"))
        })
        .collect();
    let rendered = merge.map(Merge::render);
    Prepared {
        decision: judge::decision(&views, offer_retires, &codes),
        input: judge::judge_input(rendered.as_deref(), event_text),
        offer_retires,
        candidates,
    }
}

fn removed_names(matched: &[Term]) -> Option<String> {
    if matched.is_empty() {
        return None;
    }
    let named: Vec<String> = matched
        .iter()
        .map(|term| {
            let mut sources: Vec<String> = term
                .deleted_files
                .iter()
                .take(3)
                .map(|path| format!("deleted {path}"))
                .collect();
            if sources.is_empty() {
                sources.push("definition or key removed".to_string());
            }
            format!("{} ({})", term.text, sources.join(", "))
        })
        .collect();
    Some(format!(
        "Names this tenet uses that the merge removed: {}",
        named.join("; ")
    ))
}

fn names(terms: &[Term], view: &TenetView) -> Vec<(usize, bool)> {
    if terms.is_empty() {
        return Vec::new();
    }
    let rationale_text = view.row.rationale.as_deref().unwrap_or_default();
    let texts = [
        (words(&view.row.statement), identifiers(&view.row.statement)),
        (words(rationale_text), identifiers(rationale_text)),
    ];
    let mut out: Vec<(usize, bool)> = Vec::new();
    for in_statement in [true, false] {
        let (text_words, text_identifiers) = &texts[usize::from(!in_statement)];
        for (index, term) in terms.iter().enumerate() {
            let named = if term.deleted_files.is_empty() {
                term.removed_symbols
                    .iter()
                    .any(|symbol| text_identifiers.contains(symbol.as_str()))
            } else {
                term.found_in(text_words)
            };
            if named && !out.iter().any(|(known, _)| *known == index) {
                out.push((index, in_statement));
            }
        }
    }
    out
}

pub fn approved_as_of(tenets: &[TenetView], at: i64) -> Vec<TenetView> {
    let answered = |number: i64| {
        tenets
            .iter()
            .find(|view| view.row.number == number)
            .and_then(|view| view.row.answered_at)
    };
    tenets
        .iter()
        .filter(|view| view.row.answered_at.is_some_and(|answered| answered <= at))
        .filter(|view| match view.row.status {
            TenetStatus::Approved => true,
            TenetStatus::Superseded => view
                .superseded_by
                .and_then(answered)
                .is_some_and(|successor| successor > at),
            TenetStatus::Retired => view
                .retirement()
                .and_then(|retirement| retirement.answered_at)
                .is_some_and(|retired| retired > at),
            _ => false,
        })
        .map(|view| as_of(view, at))
        .collect()
}

fn as_of(view: &TenetView, at: i64) -> TenetView {
    let mut view = view.clone();
    let then = view
        .revisions
        .iter()
        .filter_map(|revision| Some((revision.in_force_from()?, revision)))
        .filter(|(from, _)| *from <= at)
        .max_by_key(|(from, revision)| (*from, revision.revision))
        .map(|(_, revision)| (revision.statement.clone(), revision.rationale.clone()));
    if let Some((statement, rationale)) = then {
        view.row.statement = statement;
        view.row.rationale = rationale;
    }
    view
}

pub fn without_retired(approved: Vec<TenetView>, retired: &HashSet<String>) -> Vec<TenetView> {
    approved
        .into_iter()
        .filter(|view| !retired.contains(&view.row.id))
        .collect()
}

pub fn retirement_detail(merge: &Merge, candidate: &Candidate<'_>) -> serde_json::Value {
    let digest = &merge.digest;
    let mut deleted: Vec<&super::digest::DeletedFile> = Vec::new();
    let mut symbols: Vec<&str> = Vec::new();
    for term in &candidate.matched {
        for path in &term.deleted_files {
            if let Some(file) = digest.deleted_files.iter().find(|file| &file.path == path) {
                if !deleted.contains(&file) {
                    deleted.push(file);
                }
            }
        }
        for symbol in &term.removed_symbols {
            if !symbols.contains(&symbol.as_str()) {
                symbols.push(symbol);
            }
        }
    }
    if candidate.matched.is_empty() {
        deleted.extend(digest.deleted_files.iter().take(5));
    }
    serde_json::json!({
        "merge_commit": merge.commit,
        "pr_url": merge.pr_url,
        "matched_terms": candidate.matched.iter().map(|term| term.text.as_str()).collect::<Vec<_>>(),
        "deleted_files": deleted.iter().map(|file| serde_json::json!({
            "path": file.path,
            "removed_lines": file.removed_lines,
        })).collect::<Vec<_>>(),
        "removed_symbols": symbols,
    })
}
