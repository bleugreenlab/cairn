use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Instant;

use cairn_core::projects::institutions::Institutions;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_impact::{
    ChangedSymbol, ImpactGraph, ImpactedFile, QueryText, Reason, ReasonKind, RelevantRequest,
    SiblingRead, Weights, WordQuery,
};
use cairn_uri::{build_node_artifact_uri_named, build_skill_uri};
use serde::Serialize;

mod read;
pub mod situation;

pub(crate) use read::read_relevant;

const ISSUE_LOOKBACK: i64 = 365 * 86_400;
const HISTORY_PER_FILE: usize = 6;
const HISTORY_FILES: usize = 12;
const LINK_WEIGHT: f64 = 0.25;
const FOLLOW_UP_WEIGHT: f64 = 0.15;
const NAMED_BONUS: f64 = 1.0;
const PAIRED_FILES: usize = 3;
const CANDIDATES: usize = 60;
const MAX_REASONS: usize = 3;
const MAX_SYMBOLS: usize = 5;
const MAX_GENERAL_POSTINGS: usize = 12;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Files,
    Symbols,
    Issues,
    Tenets,
    Docs,
    Skills,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Item {
    pub kind: Kind,
    pub uri: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub score: f64,
    pub reasons: Vec<Reason>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub plan: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pull_request: Option<i64>,
}

#[derive(Default)]
pub struct Situation {
    pub weights: Weights,
    pub texts: Vec<QueryText>,
    pub anchors: Vec<String>,
    pub symbols: Vec<String>,
    pub changed_symbols: Vec<ChangedSymbol>,
    pub siblings_of: Option<String>,
    pub seen: BTreeSet<String>,
    pub kinds: Option<BTreeSet<Kind>>,
}

impl Situation {
    fn wants(&self, kind: Kind) -> bool {
        self.kinds
            .as_ref()
            .is_none_or(|kinds| kinds.contains(&kind))
    }

    fn seen_files(&self) -> BTreeSet<String> {
        self.seen
            .iter()
            .filter_map(|uri| uri.strip_prefix("file:"))
            .map(str::to_owned)
            .collect()
    }
}

pub struct Scope<'a> {
    pub db: &'a LocalDb,
    pub project: &'a str,
    pub project_id: &'a str,
    pub graph: &'a Arc<ImpactGraph>,
    pub institutions: &'a Institutions,
    pub visible: Arc<dyn Fn(&str) -> bool + Send + Sync>,
    pub now: i64,
}

#[derive(Debug, Default)]
pub struct Ranking {
    pub files: Vec<Item>,
    pub others: Vec<Item>,
    pub symbols: Vec<String>,
    pub paired: Vec<String>,
    pub tenets_partial: bool,
    pub stages_ms: Vec<(&'static str, f64)>,
}

fn item(kind: Kind, uri: String, score: f64, reasons: Vec<Reason>) -> Item {
    Item {
        kind,
        uri,
        title: None,
        score,
        reasons,
        plan: None,
        pull_request: None,
    }
}

fn order(items: &mut [Item]) {
    items.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.uri.cmp(&b.uri)));
}

pub fn share<T>(mut files: Vec<T>, mut others: Vec<T>, limit: usize) -> (Vec<T>, Vec<T>) {
    let other_slots = limit - (limit * 3).div_ceil(5);
    files.truncate(limit - others.len().min(other_slots));
    others.truncate(limit - files.len());
    (files, others)
}

pub fn shown(files: Vec<Item>, others: Vec<Item>, limit: usize) -> Vec<Item> {
    let (mut shown, mut others) = share(files, others, limit);
    others.sort_by_key(|item| item.kind);
    shown.extend(others);
    shown
}

pub fn document_uri(path: &str) -> (Kind, String) {
    match path
        .strip_prefix(cairn_impact::skill_path_prefix())
        .and_then(|rest| rest.split_once('/'))
    {
        Some((id, _)) => (Kind::Skills, build_skill_uri(id, &[])),
        None => (Kind::Docs, format!("file:{path}")),
    }
}

pub async fn rank(
    scope: &Scope<'_>,
    situation: Arc<Situation>,
    limit: usize,
) -> Result<Ranking, String> {
    let mut stages_ms = Vec::new();
    let mut started = Instant::now();
    let mut stage = |name| {
        stages_ms.push((name, started.elapsed().as_secs_f64() * 1e3));
        started = Instant::now();
    };
    let siblings = sibling_reads(scope, &situation).await?;
    stage("siblings");
    let institution = scope
        .institutions
        .current(scope.db, scope.project, scope.project_id)
        .await?;
    stage("institutions");
    let (mut found, tenets, issues) = {
        let (graph, visible) = (scope.graph.clone(), scope.visible.clone());
        let situation = situation.clone();
        let institution = institution.clone();
        tokio::task::spawn_blocking(move || {
            let seen = situation.seen_files();
            let found = graph.relevant(&RelevantRequest {
                weights: situation.weights,
                sibling_reads: &siblings,
                texts: &situation.texts,
                anchors: &situation.anchors,
                symbols: &situation.symbols,
                changed_symbols: &situation.changed_symbols,
                seen: &seen,
                limit: CANDIDATES,
                visible: visible.as_ref(),
            })?;
            let query = WordQuery::new(&situation.texts);
            let keep = |uri: &str| !situation.seen.contains(uri);
            let words = |kind, corpus: &cairn_impact::Corpus| {
                corpus
                    .rank(&query, CANDIDATES, &keep)
                    .into_iter()
                    .map(|hit| {
                        let reason = Reason {
                            kind: ReasonKind::Words,
                            from: None,
                            via: Some(hit.words.join(", ")),
                        };
                        (
                            hit.key.clone(),
                            item(kind, hit.key, hit.score, vec![reason]),
                        )
                    })
                    .collect::<BTreeMap<_, _>>()
            };
            let mut tenets = words(Kind::Tenets, &institution.tenets.corpus);
            let context = graph.context_terms(&found.context, &found.symbols);
            link_tenets(&mut tenets, &institution.tenets.terms, &context, &keep);
            let issues = words(Kind::Issues, &institution.issues);
            Ok::<_, String>((found, tenets, issues))
        })
        .await
        .map_err(|error| format!("The relevance task failed: {error}"))??
    };
    stage("words");
    let mut others: Vec<Item> = tenets.into_values().collect();
    others.extend(with_history(scope, &situation, issues, &found.context).await?);
    stage("history");
    others.extend(documents(std::mem::take(&mut found.documents)));
    let mentions = situation::mentions(&situation.texts, scope.project);
    for item in &mut others {
        if mentions.contains(&item.uri) {
            item.score += NAMED_BONUS;
            let named = Reason {
                kind: ReasonKind::Named,
                from: None,
                via: None,
            };
            item.reasons.insert(0, named);
        }
        item.reasons.truncate(MAX_REASONS);
    }
    others.retain(|item| situation.wants(item.kind) && !situation.seen.contains(&item.uri));
    order(&mut others);
    others.truncate(limit + CANDIDATES);
    let mut others = current(scope, others).await?;
    others.truncate(limit);
    stage("titles");
    let mut paired = found.context;
    paired.truncate(PAIRED_FILES);
    let mut files = Vec::new();
    if situation.wants(Kind::Files) {
        files = with_follow_ups(scope, &situation, found.files, &paired).await?;
        files.truncate(limit);
    }
    stage("follow-ups");
    let mut symbols = Vec::new();
    if situation.wants(Kind::Symbols) {
        symbols = found.referenced;
        symbols.truncate(limit.min(MAX_SYMBOLS));
    }
    Ok(Ranking {
        files,
        others,
        symbols,
        paired,
        tenets_partial: institution.tenets.partial,
        stages_ms,
    })
}

async fn sibling_reads(
    scope: &Scope<'_>,
    situation: &Situation,
) -> Result<Vec<SiblingRead>, String> {
    let Some(job) = &situation.siblings_of else {
        return Ok(Vec::new());
    };
    let keep = |path: &str| {
        (scope.visible)(path)
            && scope.graph.contains_code(path)
            && !situation.seen.contains(&format!("file:{path}"))
    };
    let mut readers = BTreeMap::<String, Option<String>>::new();
    let mut reads = Vec::new();
    for read in cairn_db::living_impact::sibling_reads(scope.db, job, scope.now, &keep)
        .await
        .map_err(|error| error.to_string())?
    {
        if !readers.contains_key(&read.job_id) {
            let uri = cairn_db::lineage::home_uri_for_job(scope.db, &read.job_id)
                .await
                .map_err(|error| error.to_string())?;
            readers.insert(read.job_id.clone(), uri);
        }
        reads.push(SiblingRead {
            reader: readers[&read.job_id].clone(),
            path: read.path,
            weight: read.weight,
        });
    }
    Ok(reads)
}

async fn with_follow_ups(
    scope: &Scope<'_>,
    situation: &Situation,
    files: Vec<ImpactedFile>,
    context: &[String],
) -> Result<Vec<Item>, String> {
    let mut found: BTreeMap<String, Item> = files
        .into_iter()
        .map(|file| {
            let uri = format!("file:{}", file.path);
            (
                uri.clone(),
                item(Kind::Files, uri, file.score, file.reasons),
            )
        })
        .collect();
    let edges =
        cairn_db::living_impact::ranked_adjacent(scope.db, scope.project_id, context, scope.now)
            .await
            .map_err(|error| error.to_string())?;
    let mut offered = BTreeSet::new();
    for edge in edges {
        let (from, path) = match (context.contains(&edge.left), context.contains(&edge.right)) {
            (true, false) => (edge.left, edge.right),
            (false, true) => (edge.right, edge.left),
            _ => continue,
        };
        let uri = format!("file:{path}");
        if situation.seen.contains(&uri)
            || !(scope.visible)(&path)
            || !scope.graph.contains_code(&path)
            || !offered.insert(uri.clone())
        {
            continue;
        }
        let file = found
            .entry(uri.clone())
            .or_insert_with(|| item(Kind::Files, uri, 0.0, Vec::new()));
        file.score += FOLLOW_UP_WEIGHT * edge.weight / (1.0 + edge.weight);
        file.reasons.truncate(MAX_REASONS - 1);
        file.reasons.push(Reason {
            kind: ReasonKind::GapFill,
            from: Some(from),
            via: None,
        });
    }
    let mut files: Vec<_> = found.into_values().collect();
    order(&mut files);
    Ok(files)
}

fn documents(found: Vec<ImpactedFile>) -> impl Iterator<Item = Item> {
    let mut skills = BTreeSet::new();
    found.into_iter().filter_map(move |document| {
        let (kind, uri) = document_uri(&document.path);
        (kind == Kind::Docs || skills.insert(uri.clone()))
            .then(|| item(kind, uri, document.score, document.reasons))
    })
}

fn link_tenets(
    found: &mut BTreeMap<String, Item>,
    terms: &cairn_impact::TermIndex,
    context: &cairn_impact::ContextTerms,
    keep: &dyn Fn(&str) -> bool,
) {
    let mut strongest = BTreeMap::<&str, &cairn_impact::ContextMatch>::new();
    for (hit, tenets) in terms.matches(context) {
        if hit.via != hit.from && tenets.len() > MAX_GENERAL_POSTINGS {
            continue;
        }
        for uri in tenets.iter().map(AsRef::as_ref).filter(|uri| keep(uri)) {
            if strongest.get(uri).is_none_or(|old| old.weight < hit.weight) {
                strongest.insert(uri, hit);
            }
        }
    }
    let best = strongest.values().map(|hit| hit.weight).fold(0.0, f64::max);
    for (uri, hit) in strongest {
        let tenet = found
            .entry(uri.to_owned())
            .or_insert_with(|| item(Kind::Tenets, uri.to_owned(), 0.0, Vec::new()));
        tenet.score += LINK_WEIGHT * hit.weight / best;
        tenet.reasons.push(Reason {
            kind: ReasonKind::Tenet,
            from: Some(hit.from.clone()),
            via: Some(hit.via.clone()),
        });
    }
}

async fn with_history(
    scope: &Scope<'_>,
    situation: &Situation,
    mut found: BTreeMap<String, Item>,
    context: &[String],
) -> Result<Vec<Item>, String> {
    let mut history = BTreeMap::new();
    if situation.wants(Kind::Issues) {
        for (rank, path) in context.iter().take(HISTORY_FILES).enumerate() {
            for row in cairn_db::file_history::recent_for_project(
                scope.db,
                scope.project_id,
                path,
                scope.now - ISSUE_LOOKBACK,
                HISTORY_PER_FILE,
            )
            .await
            .map_err(|error| error.to_string())?
            {
                let age = scope.now.saturating_sub(row.created_at).max(0) as f64;
                let score = 1.0 / (1.0 + rank as f64 / 8.0 + age / (90.0 * 86_400.0));
                let uri = cairn_uri::build_issue_uri(&row.project_key, row.issue_number);
                if history.get(&uri).is_none_or(|(old, _, _)| *old < score) {
                    history.insert(uri, (score, path.clone(), row));
                }
            }
        }
    }
    for (uri, (score, path, row)) in history {
        let issue = found
            .entry(uri.clone())
            .or_insert_with(|| item(Kind::Issues, uri, 0.0, Vec::new()));
        issue.score += LINK_WEIGHT * score;
        issue.pull_request = row.pr_number;
        issue.plan = row.plan_node.map(|(seq, node)| {
            build_node_artifact_uri_named(
                &row.project_key,
                row.issue_number,
                seq,
                &node,
                Some("plan"),
            )
        });
        issue.reasons.push(Reason {
            kind: ReasonKind::Issue,
            from: Some(path),
            via: None,
        });
    }
    Ok(found.into_values().collect())
}

async fn current(scope: &Scope<'_>, items: Vec<Item>) -> Result<Vec<Item>, String> {
    let mut titles = BTreeMap::new();
    for (kind, sql) in [
        (
            Kind::Tenets,
            "SELECT number, statement FROM tenets WHERE project_id = ?1 AND status = 'approved' AND number IN",
        ),
        (
            Kind::Issues,
            "SELECT number, title FROM issues WHERE project_id = ?1 AND number IN",
        ),
    ] {
        let numbers: Vec<String> = items
            .iter()
            .filter(|item| item.kind == kind)
            .filter_map(|item| item.uri.rsplit('/').next()?.parse::<i64>().ok())
            .map(|number| number.to_string())
            .collect();
        if numbers.is_empty() {
            continue;
        }
        let rows = scope
            .db
            .query_all(
                format!("{sql} ({})", numbers.join(", ")),
                (scope.project_id.to_owned(),),
                |row| Ok((row.i64(0)?, row.text(1)?)),
            )
            .await
            .map_err(|error| error.to_string())?;
        titles.extend(rows.into_iter().map(|(number, title)| ((kind, number), title)));
    }
    Ok(items
        .into_iter()
        .filter_map(|mut item| {
            if matches!(item.kind, Kind::Tenets | Kind::Issues) {
                let number = item.uri.rsplit('/').next()?.parse::<i64>().ok()?;
                item.title = Some(titles.remove(&(item.kind, number))?);
            }
            Some(item)
        })
        .collect())
}
