use std::collections::HashMap;
use std::io::Write;
use std::time::Instant;

use serde::{Deserialize, Serialize};

use crate::search::resource::issue_matches;
use cairn_core::internal::filing_receipt_testing::{
    query_text, select, Gate, QueryForm, DEPTH, MAX_SHOWN,
};
use cairn_db::storage::SearchIndex;

const UNBOUNDED_DEPTH: usize = 400;

#[derive(Debug, Deserialize)]
struct Case {
    id: String,
    project_id: String,
    project_key: String,
    origin_key: String,
    filed_at: i64,
    title: String,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    exclude_keys: Vec<String>,
    #[serde(default)]
    owner: Option<String>,
}

#[derive(Debug, Serialize)]
struct Found {
    uri: String,
    number: i64,
    matched: u64,
    covered: u32,
    rank: f64,
    created_at: i64,
}

#[derive(Debug, Serialize)]
struct Line<'a> {
    id: &'a str,
    form: &'static str,
    query: String,
    doc_freqs: Vec<u64>,
    num_docs: u64,
    millis: f64,
    found: Vec<Found>,
    owner_rank: Option<usize>,
    owner_rank_unbounded: Option<usize>,
    shown: HashMap<String, Vec<String>>,
}

pub(super) fn grid() -> Vec<(String, Gate)> {
    let mut gates = Vec::new();
    for rarity in [0.001, 0.01, 0.05] {
        for min_held in 1..=5u32 {
            for min_share in [0.0, 0.25, 0.5, 0.6, 0.75, 0.9] {
                for max_tied in [None, Some(MAX_SHOWN)] {
                    gates.push((
                        format!(
                            "r{rarity}_k{min_held}_s{min_share}_t{}",
                            max_tied.map_or("none".to_string(), |t: usize| t.to_string())
                        ),
                        Gate {
                            rarity,
                            min_held,
                            min_share,
                            max_tied,
                        },
                    ));
                }
            }
        }
    }
    gates
}

fn form_name(form: QueryForm) -> &'static str {
    match form {
        QueryForm::Title => "title",
        QueryForm::TitleAndFirstSentence => "title_sentence",
    }
}

#[tokio::test]
#[ignore = "replays a live index snapshot named by CAIRN_FILING_EVAL_INDEX"]
async fn live_filing_receipt_report() {
    let index_dir = std::env::var("CAIRN_FILING_EVAL_INDEX").expect("CAIRN_FILING_EVAL_INDEX");
    let cases_path = std::env::var("CAIRN_FILING_EVAL_CASES").expect("CAIRN_FILING_EVAL_CASES");
    let out_path = std::env::var("CAIRN_FILING_EVAL_OUT").expect("CAIRN_FILING_EVAL_OUT");
    let cases: Vec<Case> =
        serde_json::from_str(&std::fs::read_to_string(&cases_path).expect("cases"))
            .expect("cases parse");
    // WHY: Opening with schema upgrade can empty an older snapshot.
    let index = SearchIndex::open_for_serving(&index_dir).expect("index opens");
    let gates = grid();
    let mut out = std::fs::File::create(&out_path).expect("out file");
    for pass in 0..2 {
        for case in &cases {
            for form in [QueryForm::Title, QueryForm::TitleAndFirstSentence] {
                let query = query_text(form, &case.title, case.description.as_deref());
                let mut exclude = vec![case.origin_key.clone()];
                exclude.extend(case.exclude_keys.iter().cloned());
                let projects = [case.project_id.clone()];
                let until = Some(case.filed_at - 1);
                let started = Instant::now();
                let found = issue_matches(&index, &query, &projects, until, exclude.clone(), DEPTH)
                    .expect("issue matches");
                let millis = started.elapsed().as_secs_f64() * 1000.0;
                if pass == 0 {
                    continue;
                }
                let deep =
                    issue_matches(&index, &query, &projects, until, exclude, UNBOUNDED_DEPTH)
                        .expect("deep matches");
                let keys: Vec<String> = deep
                    .matches
                    .iter()
                    .map(|m| format!("issue:{}", m.issue_id))
                    .collect();
                let rows = index.document_metadata(&keys).await.expect("metadata");
                let number = |id: &str| -> Option<i64> {
                    rows.get(&format!("issue:{id}"))
                        .filter(|row| row.project_id == case.project_id)
                        .and_then(|row| row.issue)
                };
                let uri = |id: &str| -> Option<String> {
                    number(id).map(|n| format!("cairn://p/{}/{n}", case.project_key))
                };
                let rank_of = |matches: &[cairn_core::internal::search_port::IssueMatch]| {
                    case.owner.as_ref().and_then(|owner| {
                        matches
                            .iter()
                            .position(|m| uri(&m.issue_id).as_ref() == Some(owner))
                            .map(|p| p + 1)
                    })
                };
                let filing_text = format!(
                    "{}\n{}",
                    case.title,
                    case.description.as_deref().unwrap_or_default()
                );
                let shown = gates
                    .iter()
                    .map(|(key, gate)| {
                        let picked = select(&found, number, &filing_text, &case.project_key, *gate)
                            .into_iter()
                            .map(|(_, n)| format!("cairn://p/{}/{n}", case.project_key))
                            .collect();
                        (key.clone(), picked)
                    })
                    .collect();
                let line = Line {
                    id: &case.id,
                    form: form_name(form),
                    doc_freqs: found.terms.terms.iter().map(|t| t.doc_freq).collect(),
                    num_docs: found.terms.num_docs,
                    millis,
                    owner_rank: rank_of(&found.matches),
                    owner_rank_unbounded: rank_of(&deep.matches),
                    found: found
                        .matches
                        .iter()
                        .filter_map(|m| {
                            Some(Found {
                                uri: uri(&m.issue_id)?,
                                number: number(&m.issue_id)?,
                                matched: m.matched,
                                covered: m.covered,
                                rank: m.rank,
                                created_at: m.created_at,
                            })
                        })
                        .collect(),
                    query,
                    shown,
                };
                writeln!(out, "{}", serde_json::to_string(&line).expect("line"))
                    .expect("write line");
            }
        }
    }
}
