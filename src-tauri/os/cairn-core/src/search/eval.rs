//! The lexical ranking's evaluation set.
//!
//! `bench/search-ranking/queries.json` holds real multi-word searches agents ran through
//! `cairn:@/search` and `cairn://search`, each with the hits its caller went
//! on to read or cite next (taken from `tool_invocations` and the transcript
//! events that followed the search). None is synthetic.
//!
//! Two runs read it. [`live_ranking_report`] ranks it against a snapshot of a
//! live index and prints the table a ranking change reports; it is ignored
//! unless pointed at one. Asked to, it also writes `corpus.json` there: a
//! skeleton of every document a measured ranking put near the top for some
//! query, in which each word no query uses is replaced by a filler that keeps
//! the document's length. The skeleton holds no prose, only where the
//! evaluation's own words fall, and
//! [`the_evaluation_set_keeps_its_top_three_accuracy`] ranks it on every run.

use std::collections::{HashMap, HashSet};
use std::time::Instant;

use serde::{Deserialize, Serialize};

use super::reads::SearchTiming;
use super::resource::{fuse, lexical, semantic_places, Fusion, Names, Place};
use super::{candidate_limit, semantic_applies};
use crate::embeddings::embedder::VectorKey;
use crate::embeddings::turn_index::{self, TurnIndex};
use crate::models::{SearchContentType, SearchFilters};
use crate::resource_support::paging::ReadLimits;
use crate::storage::LocalDb;
use cairn_db::storage::{SearchDocumentMeta, SearchIndex};

/// The page a model-facing ranked read returns by default.
const PAGE: usize = 20;

/// The word a skeleton puts in place of every word no query uses.
const FILLER: &str = "zz0";

/// Hits each measured ranking contributes to the skeleton per query.
const FIXTURE_DEPTH: usize = 40;

/// How deep the skeleton writer looks for a query's wanted documents.
const WANTED_DEPTH: usize = 400;

/// The shortest trailing word a skeleton keeps prefix matches for; a shorter
/// one would keep most of the vocabulary.
const MIN_PREFIX: usize = 4;

/// The share of the live corpus under which a query word keeps its place in
/// the skeleton; ten times the ranking's distinctive share, so the fixture
/// still holds words just common enough not to count.
const KEPT_SHARE: f64 = 0.01;

/// Filler-only documents the fixture adds, standing in for the rest of the
/// corpus so a word's rarity weighs roughly as it does live.
const BACKGROUND: usize = 20_000;

/// Wanted documents the committed ranking must put in the top three, of the
/// evaluation set's queries, on the skeleton corpus.
const TOP3_FLOOR: usize = 27;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct EvalQuery {
    query: String,
    /// A project key, or `workspace`.
    scope: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    since: Option<String>,
    /// What the caller read or cited next; any of them is a hit.
    wanted: Vec<String>,
    /// The source keys of the turn the search was asked from, which search
    /// leaves out of its results.
    #[serde(default)]
    asking: Vec<String>,
    /// When the search was run (RFC 3339). A document written later did not
    /// exist for its caller, so it takes no place in the ranking measured.
    asked: String,
    /// cairn/9029's cases: the document the query was taken from (the later
    /// duplicate whose title it is), which the searcher could not have found.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    query_origin: Option<String>,
}

impl EvalQuery {
    fn asked_secs(&self) -> i64 {
        chrono::DateTime::parse_from_rfc3339(&self.asked)
            .expect("asked is RFC 3339")
            .timestamp()
    }
}

/// Seconds, for a `created_at` stored in seconds or milliseconds.
fn secs(created_at: i64) -> i64 {
    if created_at > 1_000_000_000_000 {
        created_at / 1000
    } else {
        created_at
    }
}

/// Extra candidates read beyond a page, standing in for the places written
/// after a search that the measurement drops.
const LATER_MARGIN: usize = 30;

/// `bench/search-ranking/{name}`. The data stays out of the published crate:
/// its queries and addresses are a private workspace's, and cairn-core's tests
/// are never built where the crate is published.
fn data(name: &str) -> String {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../bench/search-ranking")
        .join(name);
    std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

fn eval_set() -> Vec<EvalQuery> {
    serde_json::from_str(&data("queries.json")).expect("queries.json parses")
}

/// The filters `query` was run with, at the depth a default page reads.
fn filters(query: &EvalQuery) -> SearchFilters {
    let content_types = query.kind.as_ref().map(|kinds| {
        kinds
            .split(',')
            .flat_map(|kind| SearchContentType::from_public_kinds(kind.trim()))
            .map(|content_type| content_type.to_string())
            .collect()
    });
    let since = query.since.as_ref().map(|since| {
        crate::clock::parse_time_bound(crate::clock::host(), "since", since, false)
            .expect("since parses")
    });
    let mut filters = SearchFilters {
        content_types,
        since,
        exclude_keys: query.asking.clone(),
        ..Default::default()
    };
    filters.limit = candidate_limit(&filters, Some(PAGE + 1 + LATER_MARGIN), ReadLimits::Paged);
    filters
}

/// The index's project restriction for a scope, with the workspace posts'
/// empty id as a project or workspace read includes it.
fn project_ids(names: &Names, scope: &str) -> Vec<String> {
    let mut ids: Vec<String> = names
        .projects
        .iter()
        .filter(|(_, key)| scope == "workspace" || key.as_str() == scope)
        .map(|(id, _)| id.clone())
        .collect();
    ids.push(String::new());
    ids
}

/// Each query's wanted rank on the first page (`None` past it) and how long
/// ranking it took.
async fn rank_all(
    index: &SearchIndex,
    names: &Names,
    set: &[EvalQuery],
) -> Vec<(Option<usize>, f64)> {
    let mut out = Vec::with_capacity(set.len());
    for query in set {
        let started = Instant::now();
        let ranked = lexical(
            index,
            names,
            &query.query,
            filters(query),
            &project_ids(names, &query.scope),
        )
        .await
        .expect("lexical search");
        let millis = started.elapsed().as_secs_f64() * 1000.0;
        let asked = query.asked_secs();
        let rank = ranked
            .dated()
            .filter(|(_, created_at)| secs(*created_at) <= asked)
            .take(PAGE)
            .position(|(uri, _)| query.wanted.iter().any(|wanted| wanted == uri))
            .map(|position| position + 1);
        out.push((rank, millis));
    }
    out
}

#[derive(Debug)]
struct Accuracy {
    queries: usize,
    top1: usize,
    top3: usize,
    top10: usize,
    mrr: f64,
}

fn accuracy(ranks: &[(Option<usize>, f64)]) -> Accuracy {
    let within = |k: usize| {
        ranks
            .iter()
            .filter(|(rank, _)| rank.is_some_and(|r| r <= k))
            .count()
    };
    Accuracy {
        queries: ranks.len(),
        top1: within(1),
        top3: within(3),
        top10: within(10),
        mrr: ranks
            .iter()
            .map(|(rank, _)| rank.map_or(0.0, |r| 1.0 / r as f64))
            .sum::<f64>()
            / ranks.len().max(1) as f64,
    }
}

fn report_row(label: &str, ranks: &[(Option<usize>, f64)]) -> String {
    let a = accuracy(ranks);
    let mut millis: Vec<f64> = ranks.iter().map(|(_, millis)| *millis).collect();
    millis.sort_by(f64::total_cmp);
    let at = |q: f64| millis[((millis.len() - 1) as f64 * q).round() as usize];
    format!(
        "| {label} | {}/{n} | {}/{n} | {}/{n} | {:.3} | {:.1} | {:.1} | {:.1} |",
        a.top1,
        a.top3,
        a.top10,
        a.mrr,
        at(0.5),
        at(0.95),
        at(1.0),
        n = a.queries,
    )
}

#[derive(Debug, Serialize, Deserialize)]
struct Corpus {
    background_words: usize,
    projects: HashMap<String, String>,
    threads: HashMap<String, String>,
    documents: Vec<FixtureDocument>,
}

#[derive(Debug, Serialize, Deserialize)]
struct FixtureDocument {
    key: String,
    kind: String,
    project_id: String,
    issue: Option<i64>,
    thread_id: Option<String>,
    job_id: Option<String>,
    node: Option<String>,
    turn: Option<i64>,
    role: String,
    uri_base: String,
    uri_tail: String,
    created_at: i64,
    /// The title and body as skeletons: kept words, and `~N` for a run of N
    /// filler words.
    title: String,
    body: String,
}

impl FixtureDocument {
    fn into_indexed(self) -> (SearchDocumentMeta, String) {
        (
            SearchDocumentMeta {
                key: self.key,
                kind: self.kind,
                project_id: self.project_id,
                issue: self.issue,
                thread_id: self.thread_id,
                job_id: self.job_id,
                node: self.node,
                turn: self.turn,
                role: self.role,
                title: expand(&self.title),
                uri_base: self.uri_base,
                uri_tail: self.uri_tail,
                authored_uri_tail: None,
                created_at: self.created_at,
                parties: Vec::new(),
            },
            expand(&self.body),
        )
    }
}

fn expand(skeleton: &str) -> String {
    skeleton
        .split(' ')
        .filter(|word| !word.is_empty())
        .flat_map(|word| match word.strip_prefix('~') {
            Some(run) => vec![FILLER; run.parse().expect("a filler run")],
            None => vec![word],
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// The words the skeleton keeps: every query word held by under
/// `KEPT_SHARE` of the live corpus, and the words a query's trailing word
/// begins (it matches as a prefix). A commoner word becomes filler: it would
/// fill the skeleton without moving a ranking that counts distinctive words.
struct Vocabulary {
    words: HashSet<String>,
    prefixes: Vec<String>,
}

impl Vocabulary {
    fn of(index: &SearchIndex, set: &[EvalQuery]) -> Self {
        let mut words = HashSet::new();
        let mut prefixes = Vec::new();
        for query in set {
            let terms = index.query_terms(&query.query, false).expect("terms");
            let kept = KEPT_SHARE * terms.num_docs as f64;
            for term in terms.terms {
                if !term.in_corpus || term.doc_freq as f64 >= kept {
                    continue;
                }
                if term.prefix && term.text.len() >= MIN_PREFIX {
                    prefixes.push(term.text.clone());
                }
                words.insert(term.text);
            }
        }
        Self { words, prefixes }
    }

    fn skeleton(&self, index: &SearchIndex, text: &str) -> String {
        let mut out: Vec<String> = Vec::new();
        let mut run = 0usize;
        for word in index.analyze(text).expect("analyze") {
            let kept = self.words.contains(&word)
                || self
                    .prefixes
                    .iter()
                    .any(|prefix| word.starts_with(prefix.as_str()));
            if kept {
                if run > 0 {
                    out.push(format!("~{run}"));
                    run = 0;
                }
                out.push(word);
            } else {
                run += 1;
            }
        }
        if run > 0 {
            out.push(format!("~{run}"));
        }
        out.join(" ")
    }
}

/// The keys of the documents the ranking puts near the top of each query, and
/// of every wanted document it finds at all.
async fn fixture_keys(index: &SearchIndex, names: &Names, set: &[EvalQuery]) -> Vec<String> {
    let mut keys: Vec<String> = Vec::new();
    let mut seen = HashSet::new();
    for query in set {
        let mut filters = filters(query);
        filters.limit = Some(WANTED_DEPTH);
        let hits = index
            .search_in_projects(
                &query.query,
                Some(filters),
                &project_ids(names, &query.scope),
            )
            .expect("search");
        let hit_keys: Vec<String> = hits.iter().map(|hit| hit.key.clone()).collect();
        let rows = index.document_metadata(&hit_keys).await.expect("metadata");
        for (position, key) in hit_keys.into_iter().enumerate() {
            let wanted = rows
                .get(&key)
                .and_then(|row| names.uri(row, None))
                .is_some_and(|uri| query.wanted.contains(&uri));
            if (position < FIXTURE_DEPTH || wanted) && seen.insert(key.clone()) {
                keys.push(key);
            }
        }
    }
    keys
}

async fn write_fixture(index: &SearchIndex, names: &Names, set: &[EvalQuery], out: &str) {
    let keys = fixture_keys(index, names, set).await;
    let rows = index.document_metadata(&keys).await.expect("metadata");
    let bodies = index.stored_documents(&keys, None).expect("bodies");
    let vocabulary = Vocabulary::of(index, set);
    let mut documents = Vec::new();
    let mut words = 0usize;
    for key in keys {
        let (Some(row), Some(stored)) = (rows.get(&key), bodies.get(&key)) else {
            continue;
        };
        words += index.analyze(&stored.body).expect("analyze").len();
        documents.push(FixtureDocument {
            key: row.key.clone(),
            kind: row.kind.clone(),
            project_id: row.project_id.clone(),
            issue: row.issue,
            thread_id: row.thread_id.clone(),
            job_id: row.job_id.clone(),
            node: row.node.clone(),
            turn: row.turn,
            role: row.role.clone(),
            uri_base: row.uri_base.clone(),
            uri_tail: row.uri_tail.clone(),
            created_at: row.created_at,
            title: vocabulary.skeleton(index, &row.title),
            body: vocabulary.skeleton(index, &stored.body),
        });
    }
    let used_projects: HashSet<&str> = documents.iter().map(|d| d.project_id.as_str()).collect();
    let used_threads: HashSet<&str> = documents
        .iter()
        .filter_map(|d| d.thread_id.as_deref())
        .collect();
    let corpus = Corpus {
        background_words: words / documents.len().max(1),
        projects: names
            .projects
            .iter()
            .filter(|(id, _)| used_projects.contains(id.as_str()))
            .map(|(id, key)| (id.clone(), key.clone()))
            .collect(),
        threads: names
            .threads
            .iter()
            .filter(|(id, _)| used_threads.contains(id.as_str()))
            .map(|(id, home)| (id.clone(), home.path()))
            .collect(),
        documents,
    };
    std::fs::write(
        out,
        serde_json::to_string(&corpus).expect("corpus serializes"),
    )
    .expect("corpus written");
}

/// cairn/9029's 119 cases (`needed.json`), searched as their searchers had
/// them: project scope, no kind filter (its mode P).
fn needed_set() -> Vec<EvalQuery> {
    let mut set: Vec<EvalQuery> =
        serde_json::from_str(&data("needed.json")).expect("needed.json parses");
    for case in &mut set {
        case.kind = None;
    }
    set
}

/// Query vectors embedded as queries with the turns' model, by query text.
#[derive(Deserialize)]
struct QueryVectors {
    model: String,
    dims: u32,
    vectors: HashMap<String, Vec<f32>>,
}

/// The wanted document's rank in `places` as the searcher saw them (only
/// places that existed when they asked, never the query's own origin nor
/// cairn/9029's records), within a page; and how many of the first ten are
/// chat turns. `loose` also takes a sub-document of the wanted address, or a
/// node's `/artifact` for its plan or report, as cairn/9029's scorer does.
fn reading(query: &EvalQuery, places: &[Place], loose: bool) -> (Option<usize>, usize) {
    let asked = query.asked_secs();
    let origin = query
        .query_origin
        .as_deref()
        .filter(|origin| !origin.ends_with("/chat"));
    let seen: Vec<&Place> = places
        .iter()
        .filter(|place| secs(place.created_at()) <= asked)
        .filter(|place| {
            origin.is_none_or(|origin| {
                place.uri() != origin && !place.uri().starts_with(&format!("{origin}/"))
            })
        })
        .filter(|place| {
            !place.uri().starts_with("cairn://p/cairn/9029/")
                && place.uri() != "cairn://p/cairn/9029"
        })
        .take(PAGE)
        .collect();
    let hit = |uri: &str| {
        query.wanted.iter().any(|wanted| {
            uri == wanted
                || (loose
                    && (uri.starts_with(&format!("{wanted}/"))
                        || wanted
                            .rsplit_once('/')
                            .is_some_and(|(node, _)| uri == format!("{node}/artifact"))))
        })
    };
    let rank = seen
        .iter()
        .position(|place| hit(place.uri()))
        .map(|position| position + 1);
    let chat = seen
        .iter()
        .take(10)
        .filter(|place| place.kind() == "chat_turn")
        .count();
    (rank, chat)
}

/// The rankings blended search is chosen between, by label.
fn rankings() -> Vec<(&'static str, Option<Fusion>)> {
    std::iter::once(("lexical", None))
        .chain(
            Fusion::ALL
                .into_iter()
                .map(|rule| (rule.label(), Some(rule))),
        )
        .collect()
}

/// One set ranked lexically and under every fusion rule against the resident
/// turn index; each ranking's readings, in [`rankings`] order, per query.
async fn rank_blended(
    db: &LocalDb,
    index: &SearchIndex,
    names: &Names,
    turns: &TurnIndex,
    vectors: &QueryVectors,
    set: &[EvalQuery],
    loose: bool,
) -> Vec<Vec<(Option<usize>, usize)>> {
    let mut out = Vec::with_capacity(set.len());
    for query in set {
        let filters = filters(query);
        let ids = project_ids(names, &query.scope);
        let (text, terms) = lexical(index, names, &query.query, filters.clone(), &ids)
            .await
            .expect("lexical search")
            .into_parts();
        let project = names
            .projects
            .iter()
            .find(|(_, key)| query.scope != "workspace" && **key == query.scope)
            .map(|(id, _)| id.clone());
        let meaning = match vectors.vectors.get(query.query.trim()) {
            Some(vector) if !text.is_empty() && semantic_applies(&filters) => {
                let scored = turns.top(vector, project.as_deref(), filters.limit);
                let mut timing = SearchTiming::starting_at(Instant::now());
                semantic_places(
                    db,
                    index,
                    names,
                    &terms,
                    scored,
                    &filters,
                    &ids,
                    &mut timing,
                )
                .await
            }
            _ => Vec::new(),
        };
        let counted = terms.counted_mask();
        out.push(
            rankings()
                .into_iter()
                .map(|(_, rule)| {
                    let places = match rule {
                        None => text.clone(),
                        Some(rule) => fuse(text.clone(), meaning.clone(), counted, rule),
                    };
                    reading(query, &places, loose)
                })
                .collect(),
        );
    }
    out
}

/// The blended table for one set: each ranking's top-k counts, MRR, and the
/// mean number of chat turns in the first ten.
fn print_blended(name: &str, set: &[EvalQuery], readings: &[Vec<(Option<usize>, usize)>]) {
    println!("\n{name} ({} queries)\n", set.len());
    println!(
        "| ranking | top 1 | top 3 | top 5 | top 10 | top 20 | MRR | chat turns in first 10 |"
    );
    println!("|---|---|---|---|---|---|---|---|");
    for (column, (label, _)) in rankings().into_iter().enumerate() {
        let ranks: Vec<Option<usize>> = readings.iter().map(|row| row[column].0).collect();
        let within = |k: usize| {
            ranks
                .iter()
                .filter(|rank| rank.is_some_and(|r| r <= k))
                .count()
        };
        let mrr = ranks
            .iter()
            .map(|rank| rank.map_or(0.0, |r| 1.0 / r as f64))
            .sum::<f64>()
            / ranks.len().max(1) as f64;
        let chat = readings.iter().map(|row| row[column].1).sum::<usize>() as f64
            / readings.len().max(1) as f64;
        println!(
            "| {label} | {} | {} | {} | {} | {} | {mrr:.3} | {chat:.1} |",
            within(1),
            within(3),
            within(5),
            within(10),
            within(20)
        );
    }
    // Every query whose wanted document the provisional rule moved down.
    for (query, row) in set.iter().zip(readings) {
        let (lexical, blended) = (row[0].0, row[1].0);
        if lexical.is_some_and(|l| blended.is_none_or(|b| b > l)) {
            println!(
                "down {} -> {} :: {}",
                lexical.map_or("-".into(), |r| r.to_string()),
                blended.map_or("-".into(), |r| r.to_string()),
                query.query.chars().take(90).collect::<String>()
            );
        }
    }
}

/// Blended search scored on a database clone: the resident turn index's
/// load and scan cost, then both sets under every ranking. The clone is
/// `CAIRN_MEASURE_DB` (the census window's `--kind search-eval` names it),
/// the query vectors `CAIRN_SEARCH_EVAL_QUERY_VECTORS`.
async fn blended_report(index: &SearchIndex, db_path: &str) {
    let db = LocalDb::open(std::path::PathBuf::from(db_path))
        .await
        .expect("the clone opens");
    let names = Names::load(&db).await.expect("names load");
    let vectors: QueryVectors = serde_json::from_str(
        &std::fs::read_to_string(
            std::env::var("CAIRN_SEARCH_EVAL_QUERY_VECTORS")
                .expect("CAIRN_SEARCH_EVAL_QUERY_VECTORS"),
        )
        .expect("query vectors"),
    )
    .expect("query vectors parse");
    let space = VectorKey {
        model: vectors.model.clone(),
        dims: Some(vectors.dims),
    };
    let started = Instant::now();
    let turns = turn_index::load(&db, &space, 0)
        .await
        .expect("the turn index loads");
    println!(
        "turn index: {} vectors of {} at {} dims, {} MiB, loaded in {} ms",
        turns.len(),
        space.model,
        vectors.dims,
        turns.vector_bytes() / (1024 * 1024),
        started.elapsed().as_millis()
    );
    let started = Instant::now();
    let rowids = turn_index::load_rowids(&db, &space).await.expect("rowids");
    println!(
        "membership check: {} rowids in {} ms",
        rowids.len(),
        started.elapsed().as_millis()
    );

    let (eval, needed) = (eval_set(), needed_set());
    for (label, scoped) in [("project", true), ("workspace", false)] {
        let mut millis: Vec<f64> = Vec::new();
        for query in eval.iter().chain(&needed) {
            let Some(vector) = vectors.vectors.get(query.query.trim()) else {
                continue;
            };
            let project = names
                .projects
                .iter()
                .find(|(_, key)| scoped && **key == query.scope)
                .map(|(id, _)| id.clone());
            let started = Instant::now();
            std::hint::black_box(turns.top(vector, project.as_deref(), Some(200)));
            millis.push(started.elapsed().as_secs_f64() * 1000.0);
        }
        millis.sort_by(f64::total_cmp);
        let at = |q: f64| millis[((millis.len() - 1) as f64 * q).round() as usize];
        println!(
            "scan at {label} scope: p50 {:.1} ms, p90 {:.1} ms over {}",
            at(0.5),
            at(0.9),
            millis.len()
        );
    }

    let readings = rank_blended(&db, index, &names, &turns, &vectors, &eval, false).await;
    print_blended("queries.json", &eval, &readings);
    let readings = rank_blended(&db, index, &names, &turns, &vectors, &needed, true).await;
    print_blended(
        "needed.json, as of each searcher's moment",
        &needed,
        &readings,
    );
}

#[derive(Deserialize)]
struct NamesFile {
    projects: HashMap<String, String>,
    threads: HashMap<String, String>,
}

/// The evaluation set ranked against a live index snapshot: the table a
/// ranking change reports, and each query's wanted rank and milliseconds. Run
/// it at two commits to compare rankings.
#[tokio::test]
#[ignore = "ranks a live index snapshot named by CAIRN_SEARCH_EVAL_INDEX and CAIRN_SEARCH_EVAL_NAMES"]
async fn live_ranking_report() {
    let index_dir = std::env::var("CAIRN_SEARCH_EVAL_INDEX").expect("CAIRN_SEARCH_EVAL_INDEX");
    // Given a database clone, the blended rankings are scored instead.
    if let Ok(db_path) = std::env::var("CAIRN_MEASURE_DB") {
        let index = SearchIndex::open_or_create(&index_dir).expect("index opens");
        blended_report(&index, &db_path).await;
        return;
    }
    let names_file: NamesFile = serde_json::from_str(
        &std::fs::read_to_string(std::env::var("CAIRN_SEARCH_EVAL_NAMES").expect("names"))
            .expect("names file"),
    )
    .expect("names parse");
    let names = Names {
        projects: names_file.projects,
        // The eval corpus predates child threads: every name is top-level.
        threads: names_file
            .threads
            .into_iter()
            .map(|(id, name)| (id, cairn_uri::ThreadHome::top(name)))
            .collect(),
    };
    let index = SearchIndex::open_or_create(&index_dir).expect("index opens");
    let set = eval_set();
    // One untimed pass warms the page cache, as a live index is warm.
    rank_all(&index, &names, &set).await;
    let ranks = rank_all(&index, &names, &set).await;
    println!("| ranking | hit 1 | top 3 | top 10 | MRR | p50 ms | p95 ms | max ms |");
    println!("|---|---|---|---|---|---|---|---|");
    println!("{}", report_row("this build", &ranks));
    for ((rank, millis), query) in ranks.iter().zip(&set) {
        let rank = rank.map_or("-".to_string(), |rank| rank.to_string());
        println!("{rank}({millis:.0}) :: {}", query.query);
    }
    if let Ok(out) = std::env::var("CAIRN_SEARCH_EVAL_FIXTURE_OUT") {
        write_fixture(&index, &names, &set, &out).await;
    }
}

async fn fixture_index() -> (tempfile::TempDir, SearchIndex, Names) {
    let corpus: Corpus = serde_json::from_str(&data("corpus.json")).expect("corpus.json parses");
    let dir = tempfile::tempdir().expect("tempdir");
    let index = SearchIndex::open_or_create(dir.path().join("index")).expect("index opens");
    let background_body = vec![FILLER; corpus.background_words].join(" ");
    index
        .load_fixture(
            corpus
                .documents
                .into_iter()
                .map(FixtureDocument::into_indexed)
                .collect(),
            BACKGROUND,
            &background_body,
        )
        .await
        .expect("fixture loads");
    let names = Names {
        projects: corpus.projects,
        threads: corpus
            .threads
            .into_iter()
            .map(|(id, name)| (id, cairn_uri::ThreadHome::top(name)))
            .collect(),
    };
    (dir, index, names)
}

#[tokio::test]
async fn the_evaluation_set_keeps_its_top_three_accuracy() {
    let (_dir, index, names) = fixture_index().await;
    let ranks = rank_all(&index, &names, &eval_set()).await;
    println!("{}", report_row("fixture", &ranks));
    let accuracy = accuracy(&ranks);
    assert!(
        accuracy.top3 >= TOP3_FLOOR,
        "top-3 accuracy fell to {}/{} (floor {TOP3_FLOOR}): {accuracy:?}",
        accuracy.top3,
        accuracy.queries
    );
}

/// The specimen's shape: `antigravity autooptimization yardstick` over a
/// note that holds the two real words once each, a chat turn saying
/// `yardstick` eight times, one saying `Antigravity` eight times, three
/// release reviews and a licensing tenet about Antigravity. `autooptimization`
/// is the searcher's own spelling and no document holds it.
async fn specimen_index(
    background: usize,
    background_body: &str,
) -> (tempfile::TempDir, SearchIndex) {
    let dir = tempfile::tempdir().expect("tempdir");
    let index = SearchIndex::open_or_create(dir.path().join("index")).expect("index opens");
    let doc = |key: &str, kind: &str, uri: &str, title: &str, body: String| {
        (
            SearchDocumentMeta {
                key: key.to_string(),
                kind: kind.to_string(),
                project_id: "p".to_string(),
                issue: None,
                thread_id: None,
                job_id: None,
                node: None,
                turn: None,
                role: String::new(),
                title: title.to_string(),
                uri_base: "absolute".to_string(),
                uri_tail: uri.to_string(),
                authored_uri_tail: None,
                created_at: 1_780_000_000,
                parties: Vec::new(),
            },
            body,
        )
    };
    let note = "cairn://p/cairn/hillclimbing/db/journal/50";
    let mut fixture = vec![
        doc(
            "thread_row:hillclimbing:journal:50",
            "thread_row",
            note,
            "journal",
            "The auto-optimization loop Antigravity ran needs a yardstick: a fixed task set \
             measured before and after each change, without compiling everything each time."
                .to_string(),
        ),
        doc(
            "event:yardstick-turn",
            "chat_turn",
            "cairn://p/cairn/general/chat",
            "assistant",
            "the yardstick ".repeat(8),
        ),
        doc(
            "event:terms-turn",
            "chat_turn",
            "cairn://p/cairn/providers/chat",
            "assistant",
            "Antigravity terms ".repeat(8),
        ),
        doc(
            "tenet:licensing",
            "tenet",
            "cairn://p/cairn/tenets/1472",
            "Antigravity licensing",
            "Antigravity may be driven only as its licence allows.".to_string(),
        ),
    ];
    for release in 1..=3 {
        fixture.push(doc(
            &format!("issue:release-{release}"),
            "issue",
            &format!("cairn://p/cairn/{release}"),
            "Antigravity CLI release review",
            format!("Review Antigravity release 1.{release} for breaking changes."),
        ));
    }
    index
        .load_fixture(fixture, background, background_body)
        .await
        .expect("fixture loads");
    (dir, index)
}

/// The specimen query puts the note first and says why.
async fn assert_the_note_ranks_first(index: &SearchIndex) {
    let note = "cairn://p/cairn/hillclimbing/db/journal/50";
    let names = Names::default();
    let ranked = lexical(
        index,
        &names,
        "antigravity autooptimization yardstick",
        SearchFilters {
            limit: Some(PAGE + 1),
            ..Default::default()
        },
        &["p".to_string()],
    )
    .await
    .expect("lexical search");
    let first: Vec<&str> = ranked.uris().take(3).collect();
    assert_eq!(first.first().copied(), Some(note), "{first:?}");
    assert_eq!(ranked.terms().dead(), ["autooptimization"]);
    assert_eq!(
        ranked.rule().as_deref(),
        Some("all of antigravity, yardstick first · no document contains: autooptimization")
    );
}

#[tokio::test]
async fn the_note_holding_both_words_outranks_repetition_of_either() {
    // A large corpus beside them, so the two words are as rare as they are live.
    let (_dir, index) = specimen_index(10_000, &vec![FILLER; 50].join(" ")).await;
    assert_the_note_ranks_first(&index).await;
}

/// A new install's corpus: a few hundred documents, where one in a thousand
/// is under one document and only the absolute floor makes a word count.
/// Filler every document holds still does not count.
#[tokio::test]
async fn a_corpus_of_a_few_hundred_documents_counts_its_rare_words_and_not_its_filler() {
    let filler = "when the run is done we read what of it was kept and the rest is not";
    let (_dir, index) = specimen_index(300, filler).await;
    assert_the_note_ranks_first(&index).await;
    let terms = index
        .query_terms("when the yardstick of antigravity", false)
        .expect("terms");
    assert!(terms.num_docs < 1000, "{}", terms.num_docs);
    assert_eq!(terms.counted(), ["yardstick", "antigravity"]);
}
