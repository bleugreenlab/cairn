//! Manual measurement harness for `bench/queue-placement`: the realistic cost
//! fixture's exact production decide inputs, and a replay of what the live
//! driver recorded through production `combine`.
//!
//! The live calls themselves cannot run here: a test orchestrator has no
//! provider credentials. `bench/queue-placement/measure.ts` sends these exact
//! requests through the `cairn://models/decide` door instead, which is
//! `decide_named`, not the deadline-bounded worker path.
use super::context::{hash, ContextSnapshot, ContextTenet};
use super::scorer::{combine, question, IssueText};
use crate::judgment::token_forecast::{answerer::fast_zdr_request, question as forecast};
use crate::orchestrator::DecideRequest;
use serde::Deserialize;
use serde_json::{json, Value};
use std::path::PathBuf;

#[derive(Deserialize)]
struct Owner {
    project_key: String,
    thread: String,
}
#[derive(Deserialize)]
struct Issue {
    id: String,
    title: String,
    description: String,
}
#[derive(Deserialize)]
struct Fixture {
    owner: Owner,
    direction: String,
    tenets: Vec<ContextTenet>,
    held: Vec<Issue>,
    new_filing: Issue,
}

/// Set by the operator running the measurement (the repository's
/// `bench/queue-placement`); an ignored harness is no lane's input.
fn bench_dir() -> PathBuf {
    PathBuf::from(
        std::env::var("QUEUE_PLACEMENT_BENCH")
            .expect("set QUEUE_PLACEMENT_BENCH to the bench/queue-placement directory"),
    )
}
fn load() -> (ContextSnapshot, Vec<IssueText>) {
    let fixture: Fixture =
        serde_json::from_str(&std::fs::read_to_string(bench_dir().join("fixture.json")).unwrap())
            .unwrap();
    let source = format!(
        "cairn://p/{}/{}/db/intent/1.current_intent",
        fixture.owner.project_key, fixture.owner.thread
    );
    let context = ContextSnapshot::new(source, fixture.direction, fixture.tenets);
    let issues = fixture
        .held
        .into_iter()
        .chain([fixture.new_filing])
        .map(|i| IssueText::new(i.id, i.title, i.description))
        .collect();
    (context, issues)
}
fn wire(request: DecideRequest) -> Value {
    json!({
        "model": request.model,
        "provider": request.provider,
        "input": request.input,
        "questions": request.questions,
        "requirements": request.requirements,
    })
}

/// Writes `out/inputs.json`: every ordered pair's production pairwise request
/// and the new filing's production forecast request.
#[test]
#[ignore = "measurement input export; see bench/queue-placement/README.md"]
fn export_production_inputs() {
    let (context, issues) = load();
    let mut pairs = serde_json::Map::new();
    for a in &issues {
        for b in &issues {
            if a.issue_id != b.issue_id {
                let request = fast_zdr_request(context.render(a, b), vec![question()]);
                pairs.insert(format!("{}|{}", a.issue_id, b.issue_id), wire(request));
            }
        }
    }
    let subject = issues.last().unwrap();
    let forecast = forecast::scrubbed_filing_text(&subject.title, &subject.description)
        .map(|text| {
            wire(fast_zdr_request(
                forecast::render_input(&text),
                forecast::decision_questions(),
            ))
        })
        .map_err(|refused| refused.to_string());
    let out = json!({
        "context_version": context.version,
        "direction_source": context.direction_source,
        "held": issues[..issues.len() - 1].iter().map(|i| &i.issue_id).collect::<Vec<_>>(),
        "new_filing": subject.issue_id,
        "text_hashes": issues.iter().map(|i| (i.issue_id.clone(), Value::String(i.text_hash.clone())))
            .collect::<serde_json::Map<_,_>>(),
        "pairs": pairs,
        "forecast": match forecast { Ok(r) => r, Err(e) => json!({"unavailable": e}) },
    });
    let dir = bench_dir().join("out");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("inputs.json"),
        serde_json::to_string_pretty(&out).unwrap(),
    )
    .unwrap();
}

/// Every recorded comparison was asked with today's production input and
/// resolves, through production `combine`, to the outcome the driver applied.
#[test]
#[ignore = "replays bench/queue-placement/results/comparisons.jsonl after a measurement"]
fn replay_recorded_outcomes() {
    let (context, issues) = load();
    let text = |id: &str| issues.iter().find(|i| i.issue_id == id).unwrap();
    let recorded = std::fs::read_to_string(bench_dir().join("results/comparisons.jsonl")).unwrap();
    let mut checked = 0;
    for line in recorded.lines().filter(|l| !l.trim().is_empty()) {
        let row: Value = serde_json::from_str(line).unwrap();
        let (a, b) = (
            text(row["a"].as_str().unwrap()),
            text(row["b"].as_str().unwrap()),
        );
        assert_eq!(
            row["forward_input_sha256"].as_str().unwrap(),
            hash(&context.render(a, b))
        );
        assert_eq!(
            row["reverse_input_sha256"].as_str().unwrap(),
            hash(&context.render(b, a))
        );
        let dist =
            |key: &str| -> Option<[f64; 3]> { serde_json::from_value(row[key].clone()).ok() };
        let expected = match (dist("forward"), dist("reverse")) {
            (Some(f), Some(r)) => {
                let (outcome, _, margin, _) = combine(f, r);
                let recorded_margin = row["margin"].as_f64().unwrap();
                assert!((margin - recorded_margin).abs() < 1e-9, "{line}");
                serde_json::to_value(outcome).unwrap()
            }
            _ => json!("unavailable"),
        };
        assert_eq!(row["outcome"], expected, "{line}");
        checked += 1;
    }
    assert!(checked > 0);
    println!("replayed {checked} comparisons through production combine");
}
