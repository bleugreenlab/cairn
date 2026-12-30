use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use serde::{Deserialize, Serialize};

use super::reads::SearchTiming;
use super::resource::{
    fuse, lexical, lexical_as_scored, owners_first, semantic_places, yield_tables, Fusion, Names,
    Place,
};
use super::{candidate_limit, semantic_applies};
use cairn_core::internal::resource_support::paging::ReadLimits;
use cairn_core::models::{SearchContentType, SearchFilters};
use cairn_core_base::storage::LocalDb;
use cairn_db::storage::{SearchDocumentMeta, SearchIndex};
use cairn_embeddings::embedder::VectorKey;
use cairn_embeddings::turn_index::{self, TurnIndex};

const PAGE: usize = 20;

const FILLER: &str = "zz0";

const FIXTURE_DEPTH: usize = 40;

const WANTED_DEPTH: usize = 400;

const MIN_PREFIX: usize = 4;

const KEPT_SHARE: f64 = 0.01;

const BACKGROUND: usize = 20_000;

const TOP3_FLOOR: usize = 27;

const TABLE_TOP5_FLOOR: usize = 20;

const CHAT_SLACK_SECS: i64 = 300;

const RANKED_LOW: [&str; 13] = [
    "dup-cairn-02",
    "dup-cairn-07",
    "dup-cairn-22",
    "dup-cairn-39",
    "dup-other-04",
    "incident-01",
    "incident-03",
    "incident-10",
    "recall-01",
    "recall-05",
    "recall-08",
    "recall-09",
    "covered-03",
];

#[derive(Debug, Clone, Serialize, Deserialize)]
struct EvalQuery {
    query: String,
    scope: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    since: Option<String>,
    wanted: Vec<String>,
    #[serde(default)]
    asking: Vec<String>,
    asked: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    query_origin: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    target_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    target_time: Option<i64>,
}

impl EvalQuery {
    fn asked_secs(&self) -> i64 {
        chrono::DateTime::parse_from_rfc3339(&self.asked)
            .expect("asked is RFC 3339")
            .timestamp()
    }
}

fn secs(created_at: i64) -> i64 {
    if created_at > 1_000_000_000_000 {
        created_at / 1000
    } else {
        created_at
    }
}

const LATER_MARGIN: usize = 30;

// WHY: Private workspace queries and addresses are fixtures outside the published crate.
fn data(name: &str) -> String {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../bench/search-ranking")
        .join(name);
    std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

fn eval_set() -> Vec<EvalQuery> {
    serde_json::from_str(&data("queries.json")).expect("queries.json parses")
}

fn filters(query: &EvalQuery) -> SearchFilters {
    let content_types = query.kind.as_ref().map(|kinds| {
        kinds
            .split(',')
            .flat_map(|kind| SearchContentType::from_public_kinds(kind.trim()))
            .map(|content_type| content_type.to_string())
            .collect()
    });
    let since = query.since.as_ref().map(|since| {
        cairn_core::internal::clock::parse_time_bound(
            cairn_core::internal::clock::host(),
            "since",
            since,
            false,
        )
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

fn outside_documents(names: &Names) -> Vec<(SearchDocumentMeta, String)> {
    let meta = |key: String, kind: &str, project_id: &str, title: String, uri: String| {
        SearchDocumentMeta {
            key,
            kind: kind.to_string(),
            project_id: project_id.to_string(),
            issue: None,
            thread_id: None,
            job_id: None,
            node: None,
            turn: None,
            role: String::new(),
            title,
            uri_base: "absolute".to_string(),
            uri_tail: uri,
            authored_uri_tail: None,
            created_at: 0,
            parties: Vec::new(),
        }
    };
    let mut documents: Vec<(SearchDocumentMeta, String)> = super::sources::help::documents()
        .into_iter()
        .map(|page| {
            let uri = if page.key.is_empty() {
                "cairn://help".to_string()
            } else {
                format!("cairn://help?kind={}", page.key)
            };
            (
                meta(format!("help::{}", page.key), "help", "", page.title, uri),
                page.body,
            )
        })
        .collect();
    let Some(cairn) = names
        .projects
        .iter()
        .find(|(_, key)| key.as_str() == "cairn")
        .map(|(id, _)| id.clone())
    else {
        return documents;
    };
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
    let root = root.canonicalize().expect("repository root");
    let ignored = std::fs::read(root.join(cairn_config::project_source::SEARCHIGNORE_REL_PATH))
        .ok()
        .and_then(|bytes| super::sources::files::searchignore(&bytes));
    for entry in ignore::WalkBuilder::new(&root)
        .hidden(false)
        .filter_entry(|entry| entry.file_name() != ".git")
        .build()
        .flatten()
    {
        if !entry.file_type().is_some_and(|kind| kind.is_file()) {
            continue;
        }
        let Ok(path) = entry.path().strip_prefix(&root) else {
            continue;
        };
        let path = path.to_string_lossy().replace('\\', "/");
        let Ok(bytes) = std::fs::read(entry.path()) else {
            continue;
        };
        if ignored.as_ref().is_some_and(|ignored| {
            ignored
                .matched_path_or_any_parents(&path, false)
                .is_ignore()
        }) || super::sources::files::default_exclusion(&path, bytes.len()).is_some()
        {
            continue;
        }
        let Some((body, _)) = super::sources::files::indexed_text(&bytes) else {
            continue;
        };
        documents.push((
            meta(
                format!("file:{cairn}:{path}"),
                "file",
                &cairn,
                path.clone(),
                format!("file:{path}?branch=main"),
            ),
            body,
        ));
    }
    documents
}

#[derive(Debug)]
struct Accuracy {
    queries: usize,
    top1: usize,
    top3: usize,
    top5: usize,
    top10: usize,
    top20: usize,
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
        top5: within(5),
        top10: within(10),
        top20: within(PAGE),
        mrr: ranks
            .iter()
            .map(|(rank, _)| rank.filter(|r| *r <= PAGE).map_or(0.0, |r| 1.0 / r as f64))
            .sum::<f64>()
            / ranks.len().max(1) as f64,
    }
}

const REPORT_HEADER: &str =
    "| ranking | n | top 1 | top 3 | top 5 | top 10 | top 20 | MRR | p50 ms | p95 ms | max ms |\n\
     |---|---|---|---|---|---|---|---|---|---|---|";

fn report_row(label: &str, ranks: &[(Option<usize>, f64)]) -> String {
    let a = accuracy(ranks);
    let mut millis: Vec<f64> = ranks.iter().map(|(_, millis)| *millis).collect();
    millis.sort_by(f64::total_cmp);
    let at = |q: f64| {
        millis
            .get(((millis.len().max(1) - 1) as f64 * q).round() as usize)
            .copied()
            .unwrap_or(0.0)
    };
    format!(
        "| {label} | {} | {} | {} | {} | {} | {} | {:.3} | {:.1} | {:.1} | {:.1} |",
        a.queries,
        a.top1,
        a.top3,
        a.top5,
        a.top10,
        a.top20,
        a.mrr,
        at(0.5),
        at(0.95),
        at(1.0),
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

fn needed_set() -> Vec<EvalQuery> {
    let mut set: Vec<EvalQuery> =
        serde_json::from_str(&data("needed.json")).expect("needed.json parses");
    for case in &mut set {
        case.kind = None;
    }
    set
}

#[derive(Deserialize)]
struct QueryVectors {
    model: String,
    dims: u32,
    vectors: HashMap<String, Vec<f32>>,
}

fn thread_chat(wanted: &str) -> Option<&str> {
    match wanted.rsplit_once("/turn/") {
        Some((chat, turn)) if chat.ends_with("/chat") && turn.parse::<u64>().is_ok() => Some(chat),
        _ => wanted.ends_with("/chat").then_some(wanted),
    }
}

fn reading(
    query: &EvalQuery,
    places: &[Place],
    loose: bool,
    depth: usize,
) -> (Option<usize>, usize) {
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
        .take(depth)
        .collect();
    let hit = |place: &Place| {
        let uri = place.uri();
        query.wanted.iter().any(|wanted| {
            if let (Some(chat), Some(target_time)) = (thread_chat(wanted), query.target_time) {
                return uri == wanted.as_str()
                    || ((uri == chat || uri.starts_with(&format!("{chat}/")))
                        && (secs(place.created_at()) - target_time).abs() <= CHAT_SLACK_SECS);
            }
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
        .position(|place| hit(place))
        .map(|position| position + 1);
    let chat = seen
        .iter()
        .take(10)
        .filter(|place| place.kind() == "chat_turn")
        .count();
    (rank, chat)
}

fn rankings() -> Vec<(&'static str, Option<Fusion>)> {
    std::iter::once(("lexical", None))
        .chain(
            Fusion::ALL
                .into_iter()
                .map(|rule| (rule.label(), Some(rule))),
        )
        .collect()
}

async fn rank_blended(
    db: &LocalDb,
    index: &SearchIndex,
    names: &Names,
    turns: &Arc<TurnIndex>,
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
                let query = Arc::new(vector.clone());
                let scored = turn_index::nearest(
                    db,
                    turns.clone(),
                    &query,
                    project.as_deref(),
                    filters.limit,
                )
                .await
                .expect("turns rank");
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
                    reading(query, &places, loose, PAGE)
                })
                .collect(),
        );
    }
    out
}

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
    println!("case ranks in ranking-table order (- = outside the scored page):");
    for (query, row) in set.iter().zip(readings) {
        let ranks = row
            .iter()
            .map(|(rank, _)| rank.map_or("-".into(), |r| r.to_string()))
            .collect::<Vec<_>>()
            .join("\t");
        println!(
            "{}\t{ranks}\t{}\t{}",
            query.id.as_deref().unwrap_or("-"),
            query.wanted.join(","),
            query.query.replace(['\n', '\r', '\t'], " ")
        );
    }
}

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
    let turns = Arc::new(
        turn_index::load(&db, &space, 0, turn_index::INDEX_BUDGET)
            .await
            .expect("the turn index loads"),
    );
    println!(
        "turn index: {} vectors of {} at {} dims, {} MiB, loaded in {} ms",
        turns.len(),
        space.model,
        vectors.dims,
        turns.resident_bytes() / (1024 * 1024),
        started.elapsed().as_millis()
    );
    let started = Instant::now();
    let rowids = turn_index::admitted(&db, &space, turn_index::INDEX_BUDGET)
        .await
        .expect("rowids")
        .rowids;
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
            let query = Arc::new(vector.clone());
            let started = Instant::now();
            std::hint::black_box(
                turn_index::nearest(&db, turns.clone(), &query, project.as_deref(), Some(200))
                    .await
                    .expect("turns rank"),
            );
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

fn reading_today(query: &EvalQuery, places: &[Place]) -> (Option<usize>, bool) {
    let listed: Vec<&str> = places
        .iter()
        .map(|place| place.uri())
        .filter(|uri| !uri.starts_with("cairn://p/cairn/9029/") && *uri != "cairn://p/cairn/9029")
        .collect();
    let owner = listed
        .iter()
        .position(|uri| query.wanted.iter().any(|wanted| wanted == uri));
    let below = owner
        .is_some_and(|owner| owner > 0 && query.query_origin.as_deref() == Some(listed[owner - 1]));
    (owner.map(|owner| owner + 1), below)
}

struct NeededRank {
    asof: Option<usize>,
    today: Option<(Option<usize>, bool)>,
    millis: f64,
}

fn bench_duplicates(set: &[EvalQuery]) -> HashMap<String, String> {
    set.iter()
        .filter(|query| query.source.as_deref() == Some("duplicate"))
        .filter_map(|query| Some((query.query_origin.clone()?, query.wanted.first()?.clone())))
        .collect()
}

async fn rank_needed(index: &SearchIndex, names: &Names, set: &[EvalQuery]) -> Vec<NeededRank> {
    let owners = bench_duplicates(set);
    let mut out = Vec::with_capacity(set.len());
    for query in set {
        let started = Instant::now();
        let (mut places, _) = lexical(
            index,
            names,
            &query.query,
            filters(query),
            &project_ids(names, &query.scope),
        )
        .await
        .expect("lexical search")
        .into_parts();
        owners_first(&mut places, &owners);
        let millis = started.elapsed().as_secs_f64() * 1000.0;
        out.push(NeededRank {
            asof: reading(query, &places, true, usize::MAX).0,
            today: (query.source.as_deref() == Some("duplicate"))
                .then(|| reading_today(query, &places)),
            millis,
        });
    }
    out
}

fn rank_label(rank: Option<usize>) -> String {
    rank.map_or("-".to_string(), |rank| rank.to_string())
}

fn print_needed(set: &[EvalQuery], readings: &[NeededRank]) {
    let ranks: Vec<(Option<usize>, f64)> = readings
        .iter()
        .map(|reading| (reading.asof, reading.millis))
        .collect();
    let rows = |keep: &dyn Fn(&EvalQuery) -> bool| -> Vec<(Option<usize>, f64)> {
        set.iter()
            .zip(&ranks)
            .filter(|(query, _)| keep(query))
            .map(|(_, rank)| *rank)
            .collect()
    };
    let record = |query: &EvalQuery| query.target_kind.as_deref() != Some("code");
    println!(
        "\nneeded.json, lexical, as of each searcher's moment ({} cases)\n",
        set.len()
    );
    println!("{REPORT_HEADER}");
    println!("{}", report_row("all cases", &rows(&|_| true)));
    println!("{}", report_row("record targets", &rows(&record)));
    let mut sources: Vec<&str> = set.iter().filter_map(|q| q.source.as_deref()).collect();
    sources.sort_unstable();
    sources.dedup();
    for source in sources {
        println!(
            "{}",
            report_row(
                &format!("source = {source}, records"),
                &rows(&|query| record(query) && query.source.as_deref() == Some(source)),
            )
        );
    }
    println!("\nranked-low cases (cairn/9029's adjudicated classing)\n");
    println!("| case | rank |\n|---|---|");
    for id in RANKED_LOW {
        let rank = set
            .iter()
            .zip(readings)
            .find(|(query, _)| query.id.as_deref() == Some(id))
            .and_then(|(_, reading)| reading.asof);
        println!("| {id} | {} |", rank_label(rank));
    }
    let today: Vec<(Option<usize>, bool)> = readings
        .iter()
        .filter_map(|reading| reading.today)
        .collect();
    println!(
        "\nduplicate cases read today, the later duplicate kept: owner first in {} of {}; \
         the duplicate directly above its owner in {}",
        today.iter().filter(|(rank, _)| *rank == Some(1)).count(),
        today.len(),
        today.iter().filter(|(_, below)| *below).count(),
    );
}

fn write_per_case(set: &[EvalQuery], readings: &[NeededRank], out: &str) {
    let mut tsv = String::from("id\tsource\ttarget_kind\trank\ttoday\n");
    for (query, reading) in set.iter().zip(readings) {
        tsv.push_str(&format!(
            "{}\t{}\t{}\t{}\t{}\n",
            query.id.as_deref().unwrap_or(""),
            query.source.as_deref().unwrap_or(""),
            query.target_kind.as_deref().unwrap_or(""),
            rank_label(reading.asof),
            reading
                .today
                .map_or(String::new(), |(rank, _)| rank_label(rank)),
        ));
    }
    std::fs::write(out, tsv).expect("per-case file written");
}

fn print_expansions(index: &SearchIndex, name: &str, set: &[EvalQuery]) {
    let mut words: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut identifiers: BTreeMap<String, (u64, u64, bool)> = BTreeMap::new();
    for query in set {
        let terms = index.query_terms(&query.query, false).expect("terms");
        for term in terms.terms {
            if !term.forms.is_empty() {
                words.insert(term.text, term.forms);
            }
        }
        for phrase in terms.phrases {
            identifiers.insert(
                phrase.text,
                (phrase.doc_freq, terms.num_docs, phrase.counted),
            );
        }
    }
    println!("\n{name}: {} words gained forms\n", words.len());
    for (word, forms) in &words {
        println!("- {word}: {}", forms.join(", "));
    }
    let counted = identifiers
        .values()
        .filter(|(_, _, counted)| *counted)
        .count();
    println!(
        "\n{name}: {} identifiers, {counted} counted, {} too common to count\n",
        identifiers.len(),
        identifiers.len() - counted
    );
    for (text, (doc_freq, num_docs, counted)) in &identifiers {
        println!(
            "- {text}: rarest word in {doc_freq} of {num_docs} documents{}",
            if *counted { "" } else { ", not counted" }
        );
    }
}

async fn form_only_places(
    index: &SearchIndex,
    names: &Names,
    query: &EvalQuery,
) -> Vec<(String, String, Vec<String>)> {
    let filters = filters(query);
    let ids = project_ids(names, &query.scope);
    let (places, terms) = lexical(index, names, &query.query, filters.clone(), &ids)
        .await
        .expect("lexical search")
        .into_parts();
    let expanded: Vec<(u64, &cairn_db::storage::QueryTerm)> = terms
        .terms
        .iter()
        .enumerate()
        .filter(|(_, term)| !term.forms.is_empty())
        .map(|(bit, term)| (1u64 << bit, term))
        .collect();
    if expanded.is_empty() {
        return Vec::new();
    }
    let asked = query.asked_secs();
    let top: Vec<&Place> = places
        .iter()
        .filter(|place| secs(place.created_at()) <= asked)
        .take(PAGE)
        .collect();
    let keys: Vec<String> = top
        .iter()
        .flat_map(|place| place.keys().iter().cloned())
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    let rows = index.document_metadata(&keys).await.expect("metadata");
    let bodies = index.stored_documents(&keys, None).expect("bodies");
    let fields_of: HashMap<&str, [Vec<String>; 2]> = keys
        .iter()
        .filter_map(|key| {
            let (row, stored) = (rows.get(key)?, bodies.get(key)?);
            Some((
                key.as_str(),
                [
                    index.analyze(&row.title).expect("analyze"),
                    index.analyze(&stored.body).expect("analyze"),
                ],
            ))
        })
        .collect();
    let mut out = Vec::new();
    for place in top {
        let fields: Vec<&Vec<String>> = place
            .keys()
            .iter()
            .filter_map(|key| fields_of.get(key.as_str()))
            .flatten()
            .collect();
        let holds = |form: &str| {
            let words: Vec<&str> = form.split(' ').collect();
            fields.iter().any(|field| {
                field
                    .windows(words.len())
                    .any(|window| window.iter().zip(&words).all(|(a, b)| a == b))
            })
        };
        for (bit, term) in &expanded {
            if place.matched() & bit == 0 || holds(&term.text) {
                continue;
            }
            let held: Vec<String> = term
                .forms
                .iter()
                .filter(|form| holds(form))
                .cloned()
                .collect();
            if !held.is_empty() {
                out.push((place.uri().to_string(), term.text.clone(), held));
            }
        }
    }
    out
}

#[derive(Deserialize)]
struct NamesFile {
    projects: HashMap<String, String>,
    threads: HashMap<String, String>,
}

impl NamesFile {
    fn into_names(self) -> Names {
        Names {
            projects: self.projects,
            threads: self
                .threads
                .into_iter()
                .map(|(id, path)| {
                    let home = match path.split_once('/') {
                        Some((parent, name)) => cairn_db::lineage::thread_home(
                            name.to_string(),
                            Some(parent.to_string()),
                        ),
                        None => cairn_db::lineage::thread_home(path, None),
                    };
                    (id, home)
                })
                .collect(),
        }
    }
}

#[tokio::test]
#[ignore = "ranks a live index snapshot named by CAIRN_SEARCH_EVAL_INDEX and CAIRN_SEARCH_EVAL_NAMES"]
async fn live_ranking_report() {
    let index_dir = std::env::var("CAIRN_SEARCH_EVAL_INDEX").expect("CAIRN_SEARCH_EVAL_INDEX");
    if let Ok(db_path) = std::env::var("CAIRN_MEASURE_DB") {
        let index = SearchIndex::open_for_serving(&index_dir).expect("index opens");
        blended_report(&index, &db_path).await;
        return;
    }
    let names_file: NamesFile = serde_json::from_str(
        &std::fs::read_to_string(std::env::var("CAIRN_SEARCH_EVAL_NAMES").expect("names"))
            .expect("names file"),
    )
    .expect("names parse");
    let names = names_file.into_names();
    let index = SearchIndex::open_for_serving(&index_dir).expect("index opens");
    let documents = index.query_terms("search", false).expect("terms").num_docs;
    assert!(
        documents > 0,
        "the snapshot at {index_dir} holds no documents"
    );
    let set = eval_set();
    rank_all(&index, &names, &set).await;
    let ranks = rank_all(&index, &names, &set).await;
    println!("queries.json, lexical ({} queries)\n", set.len());
    println!("{REPORT_HEADER}");
    println!("{}", report_row("this build", &ranks));
    for ((rank, millis), query) in ranks.iter().zip(&set) {
        println!("{}({millis:.0}) :: {}", rank_label(*rank), query.query);
    }

    let needed = needed_set();
    rank_needed(&index, &names, &needed).await;
    let needed_ranks = rank_needed(&index, &names, &needed).await;
    print_needed(&needed, &needed_ranks);
    if let Ok(out) = std::env::var("CAIRN_SEARCH_EVAL_PER_CASE") {
        write_per_case(&needed, &needed_ranks, &out);
    }

    print_expansions(&index, "queries.json", &set);
    print_expansions(&index, "needed.json", &needed);
    println!("\nqueries.json: first-page places holding a word only through another form\n");
    println!("| query | place | word | forms held |\n|---|---|---|---|");
    for query in &set {
        for (uri, word, held) in form_only_places(&index, &names, query).await {
            println!(
                "| {} | {uri} | {word} | {} |",
                query.query.chars().take(60).collect::<String>(),
                held.join(", ")
            );
        }
    }
    if let Ok(out) = std::env::var("CAIRN_SEARCH_EVAL_FIXTURE_OUT") {
        write_fixture(&index, &names, &set, &out).await;
    }
}

const STORED_TEXT_KINDS: [&str; 4] = ["question", "thread", "request", "notice"];

// WHY: A thread is dated by its last update and most requests postdate the evaluation
// queries, so the asked-at cutoff that keeps old kinds honest would hide the new ones.
async fn rank_with_stored_text(
    index: &SearchIndex,
    names: &Names,
    set: &[EvalQuery],
    cutoff: bool,
) -> (Vec<(Option<usize>, f64)>, Vec<[usize; 4]>) {
    let mut ranks = Vec::with_capacity(set.len());
    let mut composition = Vec::with_capacity(set.len());
    for query in set {
        let started = Instant::now();
        let (places, _) = lexical(
            index,
            names,
            &query.query,
            filters(query),
            &project_ids(names, &query.scope),
        )
        .await
        .expect("lexical search")
        .into_parts();
        let millis = started.elapsed().as_secs_f64() * 1000.0;
        let asked = query.asked_secs();
        let new_kind = |place: &Place| {
            STORED_TEXT_KINDS
                .iter()
                .position(|&kind| kind == place.kind())
        };
        let page: Vec<&Place> = places
            .iter()
            .filter(|place| {
                (!cutoff && new_kind(place).is_some()) || secs(place.created_at()) <= asked
            })
            .take(PAGE)
            .collect();
        let rank = page
            .iter()
            .position(|place| query.wanted.iter().any(|wanted| wanted == place.uri()))
            .map(|position| position + 1);
        let mut counts = [0; 4];
        for kind in page.iter().filter_map(|place| new_kind(place)) {
            counts[kind] += 1;
        }
        ranks.push((rank, millis));
        composition.push(counts);
    }
    (ranks, composition)
}

pub(super) async fn stored_text_ranking_report(index: &SearchIndex, db: &LocalDb) {
    let names = Names::load(db).await.unwrap();
    let as_asked = eval_set();
    let unfiltered: Vec<_> = as_asked
        .iter()
        .cloned()
        .map(|query| EvalQuery {
            kind: None,
            ..query
        })
        .collect();
    let sets = [
        ("unfiltered", &unfiltered, false),
        ("as asked", &as_asked, false),
        ("unfiltered, asked-at cutoff", &unfiltered, true),
    ];
    let kinds = [
        SearchContentType::Question,
        SearchContentType::Thread,
        SearchContentType::Request,
        SearchContentType::Notice,
    ];
    index
        .rebuild_hot_history_for_test(db, &kinds)
        .await
        .unwrap();
    let mut before = Vec::new();
    for (_, set, cutoff) in &sets {
        before.push(rank_with_stored_text(index, &names, set, *cutoff).await.0);
    }
    index.rebuild_hot_history_for_test(db, &[]).await.unwrap();

    println!("Both indexes exclude packed transcripts from the remote archive.");
    let metadata = index.metadata_db().await.unwrap();
    let mut documents = [0; 4];
    for (kind, count) in STORED_TEXT_KINDS.iter().zip(&mut documents) {
        *count = metadata
            .query_opt_i64(
                format!("SELECT count(*) FROM search_documents WHERE kind = '{kind}'"),
                (),
            )
            .await
            .unwrap()
            .unwrap_or(0);
        println!("| indexed, {kind} | {count} |");
    }

    let mut dropped = Vec::new();
    println!("{REPORT_HEADER}");
    let mut rows = Vec::new();
    for ((label, set, cutoff), before) in sets.iter().zip(&before) {
        let (after, composition) = rank_with_stored_text(index, &names, set, *cutoff).await;
        println!("{}", report_row(&format!("{label}, before"), before));
        println!("{}", report_row(&format!("{label}, after"), &after));
        if !cutoff && accuracy(&after).top3 < accuracy(before).top3 {
            dropped.push(*label);
        }
        let show = |rank: Option<usize>| rank.map_or_else(|| "-".to_string(), |r| r.to_string());
        for (((query, (was, _)), (now, _)), counts) in
            set.iter().zip(before).zip(&after).zip(composition)
        {
            rows.push(format!(
                "{label}: rank {} -> {}; question/thread/request/notice {counts:?} :: {}",
                show(*was),
                show(*now),
                query.query
            ));
        }
    }
    for row in rows {
        println!("{row}");
    }
    assert!(
        documents[..3].iter().all(|count| *count > 0),
        "the comparison needs questions, threads and requests in the index: {documents:?}"
    );
    assert!(
        dropped.is_empty(),
        "top-three accuracy dropped: {dropped:?}"
    );
}

async fn fixture_index() -> (tempfile::TempDir, SearchIndex, Names) {
    fixture_index_with(false, false).await
}

async fn fixture_index_with(
    outside: bool,
    tables: bool,
) -> (tempfile::TempDir, SearchIndex, Names) {
    let corpus: Corpus = serde_json::from_str(&data("corpus.json")).expect("corpus.json parses");
    let dir = tempfile::tempdir().expect("tempdir");
    let index = SearchIndex::open_or_create(dir.path().join("index")).expect("index opens");
    let background_body = vec![FILLER; corpus.background_words].join(" ");
    let names = Names {
        projects: corpus.projects,
        threads: corpus
            .threads
            .into_iter()
            .map(|(id, name)| (id, cairn_uri::ThreadHome::top(name)))
            .collect(),
    };
    let mut documents: Vec<(SearchDocumentMeta, String)> = corpus
        .documents
        .into_iter()
        .map(FixtureDocument::into_indexed)
        .collect();
    if outside {
        documents.extend(outside_documents(&names));
    }
    if tables {
        documents.extend(table_documents().await);
    }
    index
        .load_fixture(documents, BACKGROUND, &background_body)
        .await
        .expect("fixture loads");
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

#[tokio::test]
async fn the_record_list_keeps_its_floor_beside_documents_outside_the_database() {
    let (_dir, index, names) = fixture_index_with(true, true).await;
    let ranks = rank_all(&index, &names, &eval_set()).await;
    println!(
        "{}",
        report_row("fixture with files, help and tables", &ranks)
    );
    let accuracy = accuracy(&ranks);
    assert!(
        accuracy.top3 >= TOP3_FLOOR,
        "top-3 accuracy fell to {}/{} (floor {TOP3_FLOOR}): {accuracy:?}",
        accuracy.top3,
        accuracy.queries
    );

    let mut found = 0;
    for question in table_questions() {
        let places = outside_places(&index, &names, &question.query, &["db_table"]).await;
        found += usize::from(table_rank(&places, &question.table).is_some_and(|rank| rank <= 5));
    }
    assert!(
        found >= TABLE_TOP5_FLOOR,
        "{found} table questions answered in the top 5 (floor {TABLE_TOP5_FLOOR})"
    );
}

#[derive(Deserialize)]
struct TableQuestion {
    query: String,
    table: String,
}

fn table_questions() -> Vec<TableQuestion> {
    serde_json::from_str(&data("tables.json")).expect("tables.json parses")
}

async fn table_documents() -> Vec<(SearchDocumentMeta, String)> {
    let db = cairn_core_base::storage::migrated_test_db("search-eval-tables.db").await;
    super::sources::db_tables::documents(&db)
        .await
        .expect("table documents")
        .into_iter()
        .map(|document| {
            let meta = SearchDocumentMeta {
                key: format!("db_table::{}", document.key),
                kind: "db_table".to_string(),
                project_id: String::new(),
                issue: None,
                thread_id: None,
                job_id: None,
                node: None,
                turn: None,
                role: String::new(),
                title: document.title,
                uri_base: "absolute".to_string(),
                uri_tail: format!("cairn://db?table={}", document.key),
                authored_uri_tail: None,
                created_at: 0,
                parties: Vec::new(),
            };
            (meta, document.body)
        })
        .collect()
}

async fn outside_places(
    index: &SearchIndex,
    names: &Names,
    query: &str,
    kinds: &[&str],
) -> Vec<Place> {
    let cairn = names
        .projects
        .iter()
        .find(|(_, key)| key.as_str() == "cairn")
        .map(|(id, _)| id.clone());
    let filters = SearchFilters {
        content_types: Some(kinds.iter().map(|kind| kind.to_string()).collect()),
        file_project: cairn,
        limit: Some(PAGE + 5),
        ..Default::default()
    };
    lexical_as_scored(index, names, query, filters, &project_ids(names, "cairn"))
        .await
        .expect("outside search")
        .into_parts()
        .0
}

fn table_rank(places: &[Place], table: &str) -> Option<usize> {
    let uri = format!("cairn://db?table={table}");
    places
        .iter()
        .position(|place| place.uri() == uri)
        .map(|position| position + 1)
}

const OUTSIDE: [&str; 3] = ["help", "file", "db_table"];

#[tokio::test]
#[ignore = "a report over two whole fixture indexes, read by hand when table ranking changes"]
async fn table_ranking_report() {
    let (_base_dir, base, names) = fixture_index_with(true, false).await;
    let (_dir, index, _) = fixture_index_with(true, true).await;
    let questions = table_questions();
    let tokens =
        |text: &str| -> HashSet<String> { index.analyze(text).unwrap().into_iter().collect() };
    let disjoint = questions
        .iter()
        .filter(|question| tokens(&question.query).is_disjoint(&tokens(&question.table)))
        .count();
    println!(
        "{} questions, {disjoint} sharing no token with the table name",
        questions.len()
    );
    let mut only = Vec::new();
    let mut mixed: Vec<Vec<Option<usize>>> = vec![Vec::new(); 5];
    for question in &questions {
        let places = outside_places(&index, &names, &question.query, &["db_table"]).await;
        let alone = table_rank(&places, &question.table);
        only.push(alone);
        let mut row = Vec::new();
        for (by, ranks) in mixed.iter_mut().enumerate() {
            let places = outside_places(&index, &names, &question.query, &OUTSIDE).await;
            let rank = table_rank(&yield_tables(places, by), &question.table);
            ranks.push(rank);
            row.push(rank_label(rank));
        }
        println!(
            "{}\t{}\t{}\t{}",
            rank_label(alone),
            row.join("\t"),
            question.table,
            question.query
        );
    }
    let within = |ranks: &[Option<usize>], k: usize| {
        ranks
            .iter()
            .filter(|rank| rank.is_some_and(|rank| rank <= k))
            .count()
    };
    println!(
        "kind=db_table: top 5 {} top 20 {}",
        within(&only, 5),
        within(&only, PAGE)
    );
    for (by, ranks) in mixed.iter().enumerate() {
        println!(
            "yield {by}: top 5 {} top 20 {}",
            within(ranks, 5),
            within(ranks, PAGE)
        );
    }
    for (name, set) in [("queries.json", eval_set()), ("needed.json", needed_set())] {
        let mut changed = 0;
        let mut record_slots = 0;
        let mut record_tables = 0;
        let mut slots = [0usize; 2];
        let mut table_hits = [[0usize; 2]; 5];
        let mut worst = [0usize; 5];
        for query in &set {
            let ids = project_ids(&names, &query.scope);
            let before = lexical(&base, &names, &query.query, filters(query), &ids)
                .await
                .unwrap();
            let after = lexical(&index, &names, &query.query, filters(query), &ids)
                .await
                .unwrap();
            let uris: Vec<&str> = after.uris().take(PAGE).collect();
            changed += usize::from(before.uris().take(PAGE).collect::<Vec<_>>() != uris);
            record_slots += uris.len();
            record_tables += uris
                .iter()
                .filter(|uri| uri.starts_with("cairn://db?table="))
                .count();
            for by in 0..5 {
                let places = yield_tables(
                    outside_places(&index, &names, &query.query, &OUTSIDE).await,
                    by,
                );
                for (at, depth) in [5, PAGE].into_iter().enumerate() {
                    let page = &places[..depth.min(places.len())];
                    let tables = page
                        .iter()
                        .filter(|place| place.kind() == "db_table")
                        .count();
                    if by == 0 {
                        slots[at] += page.len();
                    }
                    table_hits[by][at] += tables;
                    if at == 0 {
                        worst[by] = worst[by].max(tables);
                    }
                }
            }
        }
        println!("{name}: {} queries, record lists changed {changed}, tables {record_tables}/{record_slots}", set.len());
        for (by, hits) in table_hits.iter().enumerate() {
            println!(
                "{name} yield {by}: section top 5 {}/{} (most in one query {}), outside top 20 {}/{}",
                hits[0], slots[0], worst[by], hits[1], slots[1]
            );
        }
    }
}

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
    let note = "cairn://p/cairn/t/hillclimbing/db/journal/50";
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
            "cairn://p/cairn/t/general/chat",
            "assistant",
            "the yardstick ".repeat(8),
        ),
        doc(
            "event:terms-turn",
            "chat_turn",
            "cairn://p/cairn/t/providers/chat",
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

async fn assert_the_note_ranks_first(index: &SearchIndex) {
    let note = "cairn://p/cairn/t/hillclimbing/db/journal/50";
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
        Some(
            "Ranked: all of antigravity, yardstick first; no document contains: autooptimization."
        )
    );
}

#[tokio::test]
async fn the_note_holding_both_words_outranks_repetition_of_either() {
    let (_dir, index) = specimen_index(10_000, &vec![FILLER; 50].join(" ")).await;
    assert_the_note_ranks_first(&index).await;
}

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
