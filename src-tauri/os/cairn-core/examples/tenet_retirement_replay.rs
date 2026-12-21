//! Replay of retirement at merge: the evidence worker's own candidate choice
//! and judge input, over merges exported from a live instance.
//!
//! `scripts/tenet-retirement-replay.ts export` writes the fixture directory;
//! this reads it, builds each merge's digest with the worker's own
//! `digest_at` against a git repository holding the merged commits (its patch,
//! renames, and the merged tree's answer about removed names and tenet
//! anchors), runs `prepare` exactly as the worker would, and writes one JSON
//! line per merge to `prepared.jsonl`; `scripts/tenet-retirement-replay.ts
//! judge` then sends each decision to `cairn://models/decide`. No database is
//! opened.
//!
//! Merges are replayed in the order they were written, and a tenet judged
//! `retires` at or above `RETIRE_FLOOR` leaves the candidates of every later
//! merge, as `without_retired` takes it out of the worker's (no replayed
//! retirement is dismissed). Which tenets that removes depends on verdicts
//! this binary does not ask for, so each prepared decision carries a `key`
//! (a hash of its exact input and questions), a verdict counts only for the
//! key it answered, and the replay is run, judged and run again until the
//! judge has nothing left to ask.
//!
//! The fixture directory holds:
//! - `tenets.json`: the project's approved and superseded tenets (`number`,
//!   `thread`, `statement`, `rationale`, `status`, `answeredAt`,
//!   `supersededBy`);
//! - `events.jsonl`: one merged issue per line (`source`, `createdAt`, `text`,
//!   `commit`, `prUrl`, `mergedAt`, and `similarity`, each tenet number's
//!   cosine similarity to `text`);
//! - `verdicts.jsonl`, once judged: one answered decision per line (`key`,
//!   `answers`).
//!
//! `GIT_DIR` is a repository's object database root, such as the output of
//! `git rev-parse --path-format=absolute --git-common-dir` in a checkout
//! whose history holds the merges.
//!
//! Usage:
//!   cargo run --example tenet_retirement_replay --features internal-api \
//!     -- <FIXTURE_DIR> <GIT_DIR> [PROJECT_KEY=cairn]

use std::collections::{HashMap, HashSet};
use std::io::{BufRead, Write};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use cairn_core::tenets::evidence::anchors::anchors_of;
use cairn_core::tenets::evidence::candidates::{
    approved_as_of, prepare, retirement_detail, without_retired, Merge,
};
use cairn_core::tenets::evidence::digest::{digest_at, MergeDigest};
use cairn_core::tenets::evidence::RETIRE_FLOOR;
use cairn_core::tenets::{TenetOrigin, TenetRow, TenetStatus, TenetView, Verdict};
use serde::Deserialize;
use sha2::{Digest, Sha256};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FixtureTenet {
    id: String,
    number: i64,
    thread: String,
    statement: String,
    rationale: Option<String>,
    status: String,
    answered_at: Option<i64>,
    superseded_by: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FixtureEvent {
    source: String,
    created_at: i64,
    text: String,
    commit: Option<String>,
    pr_url: Option<String>,
    merged_at: Option<i64>,
    similarity: HashMap<String, f32>,
}

#[derive(Deserialize)]
struct Answer {
    name: String,
    pick: Option<String>,
    #[serde(default)]
    probabilities: Vec<OptionProbability>,
}

#[derive(Deserialize)]
struct OptionProbability {
    value: String,
    probability: f64,
}

#[derive(Deserialize)]
struct Answered {
    key: Option<String>,
    answers: Vec<Answer>,
}

fn view(project_key: &str, tenet: FixtureTenet) -> TenetView {
    let status = TenetStatus::parse(&tenet.status)
        .unwrap_or_else(|| panic!("tenet {} has status {}", tenet.number, tenet.status));
    TenetView {
        row: TenetRow {
            id: tenet.id,
            project_id: project_key.to_string(),
            number: tenet.number,
            proposing_thread_id: tenet.thread.clone(),
            slug: None,
            statement: tenet.statement,
            rationale: tenet.rationale,
            status,
            verdict: Some(Verdict::Yes),
            comment: None,
            answered_by: None,
            answer_appearance: None,
            answer_source: None,
            answered_at: tenet.answered_at,
            supersedes: Vec::new(),
            revision: 1,
            answered_revision: Some(1),
            origin: TenetOrigin::Standing,
            legacy: None,
            contradiction_alerted_at: None,
            proposer: serde_json::from_value(serde_json::json!({
                "kind": "agent",
                "node": format!("cairn://p/{project_key}/{}", tenet.thread),
                "run_id": null
            }))
            .expect("an agent principal"),
            created_at: 0,
            updated_at: 0,
            structure: Default::default(),
        },
        uri: cairn_core::tenets::tenet_uri(project_key, tenet.number),
        project_key: project_key.to_string(),
        proposing_thread: format!("{project_key}/{}", tenet.thread),
        proposing_thread_name: Some(tenet.thread),
        superseded_by: tenet.superseded_by,
        supersedes_added: Vec::new(),
        answerer_label: None,
        policy_label: String::new(),
        gates: Vec::new(),
        revisions: Vec::new(),
        rewording: None,
        evidence: Vec::new(),
        thread_your_calls: 0,
        tree: Default::default(),
    }
}

/// Each event's merge digest, by position, built in parallel: each is a
/// walk of the whole merged tree. The tree is asked about the anchors of
/// every tenet approved when the event was written, a superset of what the
/// worker asks once retired tenets leave, which changes no candidate.
fn digests(
    git_dir: &Path,
    events: &[FixtureEvent],
    views: &[TenetView],
) -> Vec<Option<MergeDigest>> {
    let anchors: HashMap<i64, Vec<String>> = views
        .iter()
        .map(|view| {
            let texts = anchors_of(view)
                .into_iter()
                .map(|anchor| anchor.text().to_string())
                .collect();
            (view.row.number, texts)
        })
        .collect();
    let slots: Vec<Mutex<Option<MergeDigest>>> = events.iter().map(|_| Mutex::new(None)).collect();
    let next = AtomicUsize::new(0);
    let failed = AtomicUsize::new(0);
    let workers = std::thread::available_parallelism()
        .map(|count| count.get())
        .unwrap_or(4)
        .min(16);
    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| loop {
                let index = next.fetch_add(1, Ordering::Relaxed);
                let Some(event) = events.get(index) else {
                    break;
                };
                let Some(commit) = &event.commit else {
                    continue;
                };
                let needles: HashSet<String> = approved_as_of(views, event.created_at)
                    .iter()
                    .flat_map(|view| anchors[&view.row.number].iter().cloned())
                    .collect();
                match digest_at(git_dir, commit, &needles) {
                    Ok(digest) => *slots[index].lock().unwrap() = Some(digest),
                    Err(error) => {
                        failed.fetch_add(1, Ordering::Relaxed);
                        eprintln!("{}: {error}", event.source);
                    }
                }
            });
        }
    });
    eprintln!("{} digest(s) failed", failed.load(Ordering::Relaxed));
    slots
        .into_iter()
        .map(|slot| slot.into_inner().unwrap())
        .collect()
}

/// The verdicts already given, by the key of the decision they answered.
fn verdicts(dir: &Path) -> HashMap<String, Vec<Answer>> {
    let Ok(file) = std::fs::File::open(dir.join("verdicts.jsonl")) else {
        return HashMap::new();
    };
    std::io::BufReader::new(file)
        .lines()
        .map(|line| line.expect("read verdicts.jsonl"))
        .filter(|line| !line.trim().is_empty())
        .filter_map(|line| {
            let answered: Answered = serde_json::from_str(&line).expect("parse a verdict");
            Some((answered.key?, answered.answers))
        })
        .collect()
}

/// Whether `answer` is a `retires` the worker would store.
fn stored_retirement(answer: &Answer) -> bool {
    answer.pick.as_deref() == Some("retires")
        && answer
            .probabilities
            .iter()
            .any(|option| option.value == "retires" && option.probability >= RETIRE_FLOOR)
}

fn main() {
    cairn_checkenv::install_checkout_identity(env!("CARGO_MANIFEST_DIR"));
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (Some(dir), Some(git_dir)) = (args.first().map(Path::new), args.get(1).map(Path::new))
    else {
        eprintln!("usage: tenet_retirement_replay <FIXTURE_DIR> <GIT_DIR> [PROJECT_KEY]");
        std::process::exit(1);
    };
    let key = args.get(2).cloned().unwrap_or_else(|| "cairn".to_string());

    let tenets: Vec<FixtureTenet> = serde_json::from_str(
        &std::fs::read_to_string(dir.join("tenets.json")).expect("read tenets.json"),
    )
    .expect("parse tenets.json");
    let views: Vec<TenetView> = tenets.into_iter().map(|tenet| view(&key, tenet)).collect();
    let answered = verdicts(dir);

    let events = std::fs::File::open(dir.join("events.jsonl")).expect("open events.jsonl");
    let mut events: Vec<FixtureEvent> = std::io::BufReader::new(events)
        .lines()
        .map(|line| line.expect("read events.jsonl"))
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(&line).expect("parse an event"))
        .collect();
    events.sort_by_key(|event| event.created_at);
    let mut digests = digests(git_dir, &events, &views);

    let mut out = std::fs::File::create(dir.join("prepared.jsonl")).expect("create prepared.jsonl");
    let mut retired: HashSet<String> = HashSet::new();
    let (mut with_digest, mut judged, mut unanswered) = (0, 0, 0);
    for (index, event) in events.iter().enumerate() {
        let approved = without_retired(approved_as_of(&views, event.created_at), &retired);
        let similarity: HashMap<String, f32> = event
            .similarity
            .iter()
            .filter_map(|(number, score)| {
                let number: i64 = number.parse().ok()?;
                Some((cairn_core::tenets::tenet_uri(&key, number), *score))
            })
            .collect();
        let merge = digests[index].take().map(|digest| Merge {
            commit: event.commit.clone().unwrap_or_default(),
            pr_url: event.pr_url.clone(),
            merged_at: event.merged_at,
            digest,
        });
        with_digest += usize::from(merge.is_some());
        let prepared = prepare(&event.text, &approved, &similarity, merge.as_ref());
        let decision_key = format!(
            "{:x}",
            Sha256::digest(format!(
                "{}\n{}",
                prepared.input,
                serde_json::to_string(&prepared.decision).expect("serialize a decision")
            ))
        );
        if !prepared.candidates.is_empty() {
            judged += 1;
            match answered.get(&decision_key) {
                Some(answers) => {
                    for answer in answers.iter().filter(|answer| stored_retirement(answer)) {
                        if let Some(candidate) = prepared.candidates.iter().find(|candidate| {
                            answer.name == format!("tenet-{}", candidate.view.row.number)
                        }) {
                            retired.insert(candidate.view.row.id.clone());
                        }
                    }
                }
                None => unanswered += 1,
            }
        }
        let details: Vec<serde_json::Value> = prepared
            .candidates
            .iter()
            .map(|candidate| {
                merge
                    .as_ref()
                    .map(|merge| retirement_detail(merge, candidate))
                    .unwrap_or(serde_json::Value::Null)
            })
            .collect();
        let record = serde_json::json!({
            "source": event.source,
            "key": decision_key,
            "createdAt": event.created_at,
            "mergedAt": event.merged_at,
            "commit": event.commit,
            "terms": merge.as_ref().map(|merge| merge.digest.terms()),
            "prepared": prepared.to_json(),
            "retirementDetails": details,
        });
        writeln!(out, "{record}").expect("write prepared.jsonl");
    }
    eprintln!(
        "{} merge(s): {with_digest} with a digest, {judged} with at least one candidate, {unanswered} not yet judged; {} tenet(s) retired along the way",
        events.len(),
        retired.len()
    );
}
