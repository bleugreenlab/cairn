use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Instant;

use cairn_core::projects::institutions::Institutions;
use cairn_db::storage::LocalDb;
use cairn_impact::{
    Corpus, Emphasis, ImpactGraph, ImpactRequest, QueryText, Weights, WordQuery, MAX_CONTEXT_FILES,
};
use cairn_resources::relevant::{
    document_uri, rank, share, shown, situation, Ranking, Scope, Situation,
};
use cairn_uri::{build_issue_uri, build_project_tenet_uri};
use serde::Deserialize;
use serde_json::{json, Value};

#[path = "relevant_replay/whole.rs"]
mod whole;

type Res<T> = Result<T, String>;

const PROJECT: &str = "cairn";
const PROJECT_ID: &str = "p";
const LIMIT: usize = 20;
const BATCH: usize = 400;
const STATEMENT: &str = "";

// WHY: (name, graph, sibling reads); each ablation drops one signal from the shipped ranking.
const ABLATIONS: &[(&str, f64, f64)] = &[("noGraph", 0.0, 1.0), ("noSiblings", 0.25, 0.0)];

#[derive(Deserialize)]
struct Touch {
    target: String,
}

#[derive(Deserialize)]
struct Sample {
    id: String,
    session: String,
    job: String,
    issue: Option<String>,
    parent: Option<String>,
    role: String,
    split: String,
    stratum: String,
    at: i64,
    texts: BTreeMap<String, String>,
    seen: BTreeSet<String>,
    future: Vec<String>,
    recent: Vec<Touch>,
    changed: Vec<String>,
}

fn rows(dir: &Path, name: &str) -> Res<Vec<Value>> {
    std::fs::read_to_string(dir.join(format!("{name}.jsonl")))
        .map_err(|error| format!("{name}: {error}"))?
        .lines()
        .map(|line| serde_json::from_str(line).map_err(|error| format!("{name}: {error}")))
        .collect()
}

fn quote(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

fn text<'a>(row: &'a Value, key: &str) -> &'a str {
    row[key].as_str().unwrap_or_default()
}

fn int(row: &Value, key: &str) -> i64 {
    row[key].as_i64().unwrap_or_default()
}

struct Event {
    at: i64,
    head: &'static str,
    body: String,
    rewords: bool,
}

fn event(at: i64, head: &'static str, body: String) -> Event {
    Event {
        at,
        head,
        body,
        rewords: false,
    }
}

fn rewording(at: i64, body: String) -> Event {
    Event {
        rewords: true,
        ..event(at, STATEMENT, body)
    }
}

struct Feed {
    events: Vec<Event>,
    next: usize,
}

impl Feed {
    fn load(dir: &Path) -> Res<(Self, String)> {
        let mut events = Vec::new();
        let mut setup = format!(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
               VALUES ('{PROJECT_ID}', 'default', 'P', '{PROJECT}', '', 'main', 1, 1);
             INSERT INTO threads (id, project_id, name, created_at, updated_at) VALUES ('t', '{PROJECT_ID}', 't', 1, 1);"
        );
        let mut known = HashSet::new();
        for row in rows(dir, "issues")? {
            let number = int(&row, "number");
            known.insert(number);
            setup.push_str(&format!(
                "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
                   VALUES ({}, 'later', {number}, '', 'active', 1, 1);
                 INSERT INTO jobs (id, issue_id, project_id, status, created_at, updated_at)
                   VALUES ('job-{number}', {}, '{PROJECT_ID}', 'complete', 1, 1);",
                quote(text(&row, "id")),
                quote(text(&row, "id")),
            ));
            events.push(event(
                int(&row, "created"),
                STATEMENT,
                format!(
                    "UPDATE issues SET project_id = '{PROJECT_ID}' WHERE id = {}",
                    quote(text(&row, "id"))
                ),
            ));
        }
        setup.insert_str(
            0,
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('later', 'default', 'Later', 'later', '', 1, 1);",
        );
        for row in rows(dir, "titles")? {
            events.push(rewording(
                int(&row, "at"),
                format!(
                    "UPDATE issues SET title = {} WHERE number = {}",
                    quote(text(&row, "title")),
                    int(&row, "number")
                ),
            ));
        }
        let mut revisions = BTreeMap::<i64, Vec<Value>>::new();
        for row in rows(dir, "revisions")? {
            revisions.entry(int(&row, "number")).or_default().push(row);
        }
        for row in rows(dir, "tenets")? {
            let (number, answered) = (int(&row, "number"), int(&row, "answered"));
            let wordings = revisions.remove(&number).unwrap_or_default();
            let Some(first) = wordings
                .iter()
                .rfind(|wording| int(wording, "at") <= answered)
                .or(wordings.first())
            else {
                continue;
            };
            for later in wordings
                .iter()
                .filter(|wording| int(wording, "at") > answered)
            {
                events.push(rewording(
                    int(later, "at"),
                    format!(
                        "UPDATE tenets SET statement = {}, rationale = {} WHERE id = 'tenet-{number}'",
                        quote(text(later, "statement")),
                        quote(text(later, "rationale")),
                    ),
                ));
            }
            events.push(event(
                answered,
                "INSERT INTO tenets (id, project_id, number, proposing_thread_id, statement, rationale, status, verdict, origin, answered_at, proposer_principal_json, created_at, updated_at) VALUES ",
                format!(
                    "('tenet-{number}', '{PROJECT_ID}', {number}, 't', {}, {}, 'approved', 'yes', 'standing', {answered}, '{{}}', 1, 1)",
                    quote(text(first, "statement")),
                    quote(text(first, "rationale")),
                ),
            ));
            if text(&row, "status") != "approved" {
                events.push(event(
                    int(&row, "updated").max(answered),
                    STATEMENT,
                    format!("DELETE FROM tenets WHERE id = 'tenet-{number}'"),
                ));
            }
        }
        for (index, row) in rows(dir, "changes")?.into_iter().enumerate() {
            let issue = int(&row, "issue");
            if known.contains(&issue) {
                events.push(event(
                    int(&row, "at"),
                    "INSERT INTO file_changes (id, job_id, file_path, status, created_at) VALUES ",
                    format!(
                        "('c{index}', 'job-{issue}', {}, 'modified', {})",
                        quote(text(&row, "path")),
                        int(&row, "at")
                    ),
                ));
            }
        }
        let mut jobs = BTreeSet::new();
        for (index, row) in rows(dir, "siblings")?.into_iter().enumerate() {
            let job = text(&row, "job");
            if jobs.insert(job.to_owned()) {
                setup.push_str(&format!(
                    "INSERT INTO jobs (id, issue_id, project_id, status, created_at, updated_at)
                       VALUES ({}, {}, '{PROJECT_ID}', 'complete', 1, 1);",
                    quote(job),
                    quote(text(&row, "issue")),
                ));
            }
            events.push(event(
                int(&row, "at"),
                "INSERT INTO job_file_activity (id, job_id, file_path, action, created_at) VALUES ",
                format!(
                    "('a{index}', {}, {}, 'read', {})",
                    quote(job),
                    quote(text(&row, "path")),
                    int(&row, "at")
                ),
            ));
        }
        events.sort_by_key(|event| event.at);
        Ok((Self { events, next: 0 }, setup))
    }

    async fn advance(&mut self, db: &LocalDb, before: i64) -> Res<bool> {
        let mut reworded = false;
        while self.next < self.events.len() && self.events[self.next].at < before {
            let end = self.events[self.next..]
                .iter()
                .take(BATCH)
                .take_while(|event| event.at < before)
                .count()
                + self.next;
            let mut script = String::new();
            for event in &self.events[self.next..end] {
                script.push_str(event.head);
                script.push_str(&event.body);
                script.push(';');
                reworded |= event.rewords;
            }
            db.execute_script(script)
                .await
                .map_err(|error| error.to_string())?;
            self.next = end;
        }
        Ok(reworded)
    }
}

fn commit_before(repo: &Path, tip: &str, at: i64) -> Res<String> {
    let out = Command::new("git")
        .current_dir(repo)
        .args([
            "rev-list",
            "-1",
            "--first-parent",
            &format!("--before={at}"),
            tip,
        ])
        .output()
        .map_err(|error| error.to_string())?;
    let commit = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if commit.len() == 40 {
        Ok(commit)
    } else {
        Err(format!("no commit before {at}"))
    }
}

async fn explore(
    db: &LocalDb,
    graph: &ImpactGraph,
    sample: &Sample,
    now: i64,
) -> Res<Option<Vec<String>>> {
    if sample.role == "thread" {
        return Ok(None);
    }
    let seeds: Vec<String> = sample
        .changed
        .iter()
        .filter(|path| graph.contains_code(path))
        .cloned()
        .collect();
    let mut files = graph
        .query(&ImpactRequest {
            changed_symbols: &[],
            symbols: &[],
            seeds: &seeds,
            branch: None,
            limit: LIMIT,
            visible: &|_| true,
        })?
        .files
        .into_iter()
        .map(|file| (file.path, file.score))
        .collect::<Vec<_>>();
    let baseline = files.first().map_or(1.0, |file| file.1.max(0.01));
    let owner = sample.parent.as_ref().unwrap_or(&sample.job);
    let keep = |path: &str| graph.contains_code(path) && !seeds.iter().any(|seed| seed == path);
    let mut siblings = BTreeSet::new();
    for read in cairn_db::living_impact::sibling_reads(db, owner, now, &keep)
        .await
        .map_err(|error| error.to_string())?
    {
        let gain = 0.15 * baseline * read.weight / (1.0 + read.weight);
        siblings.insert(read.path.clone());
        match files.iter_mut().find(|file| file.0 == read.path) {
            Some(file) => file.1 += gain,
            None => files.push((read.path, gain)),
        }
    }
    files.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    let reserved = siblings.len().min(LIMIT / 4);
    let (mut kept, mut plain) = (0, 0);
    files.retain(|file| {
        let sibling = siblings.contains(&file.0);
        if kept == LIMIT || (!sibling && plain == LIMIT - reserved) {
            return false;
        }
        kept += 1;
        plain += usize::from(!sibling);
        true
    });
    let mut unique = BTreeSet::new();
    let paths: Vec<String> = seeds
        .iter()
        .chain(files.iter().map(|file| &file.0))
        .filter(|path| unique.insert(path.as_str()))
        .take(MAX_CONTEXT_FILES)
        .cloned()
        .collect();
    let mut hits = BTreeMap::<String, f64>::new();
    let mut insert = |uri: String, score: f64| {
        let old = hits.entry(uri).or_insert(score);
        *old = old.max(score);
    };
    if !paths.is_empty() {
        for (index, path) in paths.iter().enumerate() {
            for row in cairn_db::file_history::recent_for_project(
                db,
                PROJECT_ID,
                path,
                now - 365 * 86_400,
                6,
            )
            .await
            .map_err(|error| error.to_string())?
            {
                let age = (now - row.created_at).max(0) as f64;
                insert(
                    build_issue_uri(PROJECT, row.issue_number),
                    3.0 / (1.0 + index as f64 / 8.0 + age / (90.0 * 86_400.0)),
                );
            }
        }
        let context = graph.context_terms(&paths, &[]);
        let terms = context.clone();
        let (postings, _) = cairn_tenets::fold_approved_passages(
            db,
            PROJECT_ID,
            BTreeMap::<String, (f64, bool, BTreeSet<String>)>::new(),
            move |postings, number, statement, rationale| {
                for hit in terms.matches(&format!("{statement}\n{rationale}")) {
                    let exact = hit.via == hit.from;
                    let (_, _, numbers) = postings.entry(hit.via.clone()).or_insert((
                        hit.weight,
                        exact,
                        BTreeSet::new(),
                    ));
                    if exact {
                        numbers.insert(number.to_string());
                        if numbers.len() > 30 {
                            numbers.pop_last();
                        }
                    } else if numbers.len() <= 12 {
                        numbers.insert(number.to_string());
                    }
                }
            },
        )
        .await
        .map_err(|error| error.to_string())?;
        for (weight, exact, numbers) in postings.into_values() {
            if exact || numbers.len() <= 12 {
                for number in numbers {
                    insert(build_project_tenet_uri(PROJECT, &number), weight);
                }
            }
        }
        for (path, hit) in graph.linked_documents(&context, &|_| true) {
            insert(document_uri(&path).1, hit.weight);
        }
    }
    let mut others: Vec<_> = hits.into_iter().collect();
    others.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    others.truncate(LIMIT);
    let listed: Vec<String> = files
        .into_iter()
        .map(|file| format!("file:{}", file.0))
        .chain(others.into_iter().map(|hit| hit.0))
        .collect();
    Ok((!listed.is_empty()).then_some(listed))
}

struct PlainWords {
    files: Corpus,
    documents: Corpus,
}

impl PlainWords {
    fn new(graph: &ImpactGraph) -> Self {
        let (mut files, mut documents) = (Corpus::default(), Corpus::default());
        for (path, words) in graph.indexed_words() {
            if cairn_impact::is_code(path) {
                files.add(&format!("file:{path}"), "", words);
            } else {
                documents.add(&document_uri(path).1, "", words);
            }
        }
        Self { files, documents }
    }
}

async fn plain(
    db: &LocalDb,
    words: &PlainWords,
    texts: &[QueryText],
    seen: &BTreeSet<String>,
) -> Res<Vec<String>> {
    let texts: Vec<_> = texts
        .iter()
        .map(|part| QueryText {
            text: part.text.clone(),
            emphasis: Emphasis::Nothing,
        })
        .collect();
    let query = WordQuery::new(&texts);
    let keep = |uri: &str| !seen.contains(uri);
    let mut others = words.documents.rank(&query, LIMIT, &keep);
    let (tenets, _) = cairn_tenets::fold_approved_passages(
        db,
        PROJECT_ID,
        Corpus::default(),
        |corpus, number, statement, rationale| {
            corpus.add(
                &build_project_tenet_uri(PROJECT, &number.to_string()),
                "",
                &format!("{statement}\n{rationale}"),
            )
        },
    )
    .await
    .map_err(|error| error.to_string())?;
    others.extend(tenets.rank(&query, LIMIT, &keep));
    let titles = db
        .query_all(
            "SELECT number, title FROM issues WHERE project_id = ?1",
            (PROJECT_ID.to_string(),),
            |row| {
                use cairn_db::storage::RowExt;
                Ok((row.i64(0)?, row.text(1)?))
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    let mut issues = Corpus::default();
    for (number, title) in titles {
        issues.add(&build_issue_uri(PROJECT, number as i32), "", &title);
    }
    others.extend(issues.rank(&query, LIMIT, &keep));
    others.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.key.cmp(&b.key)));
    let (files, others) = share(words.files.rank(&query, LIMIT, &keep), others, LIMIT);
    Ok(files.into_iter().chain(others).map(|hit| hit.key).collect())
}

fn situated(sample: &Sample, weights: Weights) -> Situation {
    let part = |name: &str| sample.texts.get(name).cloned().unwrap_or_default();
    let sources = situation::Sources {
        focus: String::new(),
        assignment: part("launch"),
        message: situation::trigger(&part("messageType"), &part("message")),
        todos: part("todos"),
        plan: part("plan"),
        working: part("working"),
    };
    let mut anchors: Vec<String> = Vec::new();
    for path in sample
        .recent
        .iter()
        .filter_map(|touch| touch.target.strip_prefix("file:"))
        .chain(sample.changed.iter().map(String::as_str))
    {
        if !anchors.iter().any(|anchor| anchor == path) {
            anchors.push(path.to_owned());
        }
    }
    Situation {
        weights,
        texts: sources.texts(),
        anchors,
        siblings_of: sample.issue.as_ref().map(|_| sample.job.clone()),
        seen: sample.seen.clone(),
        ..Situation::default()
    }
}

async fn run(repo: PathBuf, tip: String, data: PathBuf, out: PathBuf, split: String) -> Res<()> {
    let (mut feed, setup) = Feed::load(&data)?;
    let mut samples: Vec<Sample> = rows(&data, "samples")?
        .into_iter()
        .map(|row| serde_json::from_value(row).map_err(|error| error.to_string()))
        .collect::<Res<_>>()?;
    samples.retain(|sample| sample.split == split);
    samples.sort_by_key(|sample| sample.at);
    let dir = tempfile::tempdir().map_err(|error| error.to_string())?;
    let db = LocalDb::open_migrated_for_test(dir.path().join("replay.db"))
        .await
        .map_err(|error| error.to_string())?;
    db.execute_script(setup)
        .await
        .map_err(|error| error.to_string())?;
    for sample in &samples {
        db.execute_script(format!(
            "INSERT OR IGNORE INTO jobs (id, issue_id, project_id, status, created_at, updated_at)
               VALUES ({}, {}, '{PROJECT_ID}', 'running', 1, 1);",
            quote(&sample.job),
            sample.issue.as_deref().map_or("NULL".into(), quote),
        ))
        .await
        .map_err(|error| error.to_string())?;
    }
    let mut graph: Option<Arc<ImpactGraph>> = None;
    let mut words = None;
    let mut institutions = Institutions::default();
    let mut results = Vec::new();
    let total = samples.len();
    for (index, sample) in samples.iter().enumerate() {
        // WHY: an edited wording reaches the held words only when they are rebuilt.
        if feed.advance(&db, sample.at).await? {
            institutions = Institutions::default();
        }
        let commit = commit_before(&repo, &tip, sample.at)?;
        if graph.as_ref().is_none_or(|graph| graph.commit() != commit) {
            let next = match &graph {
                Some(graph) => graph
                    .update(&repo, &commit)
                    .or_else(|_| ImpactGraph::build(&repo, &commit))?,
                None => ImpactGraph::build(&repo, &commit)?,
            };
            words = Some(PlainWords::new(&next));
            graph = Some(Arc::new(next));
        }
        let graph = graph.as_ref().expect("a graph was just built");
        let known: HashSet<String> = graph
            .indexed_words()
            .map(|(path, _)| {
                if cairn_impact::is_code(path) {
                    format!("file:{path}")
                } else {
                    document_uri(path).1
                }
            })
            .collect();
        let future: Vec<&String> = sample
            .future
            .iter()
            .filter(|uri| uri.starts_with("cairn://p/") || known.contains(*uri))
            .collect();
        let situation = Arc::new(situated(sample, Weights::default()));
        let explored = explore(&db, graph, sample, sample.at).await?;
        let answered = explored.is_some();
        let explored = explored.unwrap_or_default();
        let plain = plain(
            &db,
            words.as_ref().expect("words follow the graph"),
            &situation.texts,
            &sample.seen,
        )
        .await?;
        let scope = Scope {
            db: &db,
            project: PROJECT,
            project_id: PROJECT_ID,
            graph,
            institutions: &institutions,
            visible: Arc::new(|_| true),
            now: sample.at,
        };
        let started = Instant::now();
        rank(&scope, situation.clone(), LIMIT).await?;
        let first = started.elapsed().as_secs_f64() * 1e3;
        let started = Instant::now();
        let ranking = rank(&scope, situation, LIMIT).await?;
        let elapsed = started.elapsed().as_secs_f64() * 1e3;
        let listed = |ranking: Ranking| {
            shown(ranking.files, ranking.others, LIMIT)
                .into_iter()
                .map(|item| item.uri)
                .collect::<Vec<_>>()
        };
        let unseen: Vec<&String> = explored
            .iter()
            .filter(|uri| !sample.seen.contains(*uri))
            .collect();
        let stages = ranking.stages_ms.clone();
        let mut arms = json!({
            "exploreUnseen": unseen,
            "explore": explored,
            "words": plain,
            "relevant": listed(ranking),
        });
        for (name, graph, sibling_reads) in ABLATIONS {
            let weights = Weights {
                graph: *graph,
                sibling_reads: *sibling_reads,
                ..Weights::default()
            };
            let ranking = rank(&scope, Arc::new(situated(sample, weights)), LIMIT).await?;
            arms[*name] = listed(ranking).into();
        }
        results.push(json!({
            "id": sample.id, "session": sample.session, "role": sample.role, "stratum": sample.stratum,
            "commit": commit, "future": future, "exploreAnswered": answered, "ms": elapsed, "firstMs": first,
            "stages": stages, "arms": arms,
        }));
        eprintln!("{}/{total} {} {elapsed:.1} ms", index + 1, sample.id);
    }
    let body: String = results.iter().map(|row| format!("{row}\n")).collect();
    std::fs::write(out, body).map_err(|error| error.to_string())
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    cairn_checkenv::install_checkout_identity(env!("CARGO_MANIFEST_DIR"));
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [repo, tip, data, out, split, mode @ ..] = args.as_slice() else {
        eprintln!("usage: relevant_replay GIT_DIR TIP DATA_DIR OUT.jsonl tune|held-out [whole]");
        std::process::exit(2);
    };
    let result = if mode.iter().any(|mode| mode == "whole") {
        whole::run(repo.as_ref(), tip, data.as_ref(), out.as_ref(), split).await
    } else {
        let (repo, tip, split) = (repo.into(), tip.clone(), split.clone());
        run(repo, tip, data.into(), out.into(), split).await
    };
    if let Err(error) = result {
        eprintln!("relevant_replay: {error}");
        std::process::exit(1);
    }
}
